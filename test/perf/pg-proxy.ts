/**
 * A counting proxy for the Postgres wire protocol.
 *
 * The server under test connects to this proxy instead of Postgres. The proxy forwards
 * every byte unchanged and counts what the server asks for: statements (simple and
 * extended protocol), bytes in each direction, connections. That turns "how much work
 * does one request cause in Postgres" into an exact number that does not depend on how
 * fast the machine is, so it can be compared with a stored baseline.
 *
 * Only frontend messages are parsed, and only their one-byte type and four-byte length,
 * so the proxy works for ordinary sessions and for the replication stream alike. TLS
 * must be off between the server and the proxy (`sslmode=disable`), otherwise there is
 * nothing to read.
 */

import net from "node:net";

/** The two statements of the server's periodic catalog check, by how they begin. */
const CATALOG_CHECK = /^\s*SELECT (c\.oid::int8 AS oid, n\.nspname AS schema_name, c\.relname AS rel_name|p\.puballtables AS all_tables)/;

export interface PgCounts {
  /** Connections opened by the server. */
  connections: number;
  /**
   * Statements sent: simple queries (Q) plus executions of prepared statements (E), without
   * the periodic catalog check (see `catalogChecks`).
   */
  statements: number;
  /**
   * Statements of the server's periodic look at the catalog (its tables and its publication,
   * every few seconds whether or not anything happens). Counted apart: how many fall into a
   * measurement depends on how long it took, not on what the workload cost.
   */
  catalogChecks: number;
  /** Statements parsed (P). A hot path should reuse prepared statements or send none. */
  parses: number;
  /** Bytes the server sent to Postgres. */
  bytesToPg: number;
  /** Bytes Postgres sent back. */
  bytesFromPg: number;
}

export interface PgProxy {
  port: number;
  /** Connection string for the server under test. */
  url: string;
  counts(): PgCounts;
  /** Connections the server holds open right now. */
  open(): number;
  /** Most connections open at once since the last call. Resets to the current number. */
  takePeakOpen(): number;
  /** Text of every statement seen since the last call, for explaining a changed count. */
  drainStatements(): string[];
  close(): Promise<void>;
}

const SSL_REQUEST = 80877103;
const GSSENC_REQUEST = 80877104;
const CANCEL_REQUEST = 80877102;

export async function startPgProxy(upstreamUrl: string): Promise<PgProxy> {
  const upstream = new URL(upstreamUrl);
  const upstreamPort = Number(upstream.port || 5432);
  const totals: PgCounts = { connections: 0, statements: 0, catalogChecks: 0, parses: 0, bytesToPg: 0, bytesFromPg: 0 };
  let statements: string[] = [];
  const sockets = new Set<net.Socket>();
  let open = 0;
  let peakOpen = 0;

  const server = net.createServer((client) => {
    totals.connections++;
    open++;
    peakOpen = Math.max(peakOpen, open);
    let counted = true;
    const backend = net.createConnection({ host: upstream.hostname, port: upstreamPort });
    sockets.add(client);
    sockets.add(backend);
    // Frontend framing: the first packets (SSL request, startup) have no type byte.
    let startupDone = false;
    let pending: Buffer = Buffer.alloc(0);

    const inspect = (chunk: Buffer): void => {
      pending = pending.length ? Buffer.concat([pending, chunk]) : chunk;
      for (;;) {
        if (!startupDone) {
          if (pending.length < 8) return;
          const length = pending.readInt32BE(0);
          if (pending.length < length) return;
          const code = pending.readInt32BE(4);
          if (code !== SSL_REQUEST && code !== GSSENC_REQUEST && code !== CANCEL_REQUEST) startupDone = true;
          pending = pending.subarray(length);
          continue;
        }
        if (pending.length < 5) return;
        const type = pending[0]!;
        const length = pending.readInt32BE(1);
        if (pending.length < 1 + length) return;
        if (type === 0x51 /* Q */) {
          const text = pending.toString("utf8", 5, length).replace(/\0$/, "");
          if (CATALOG_CHECK.test(text)) totals.catalogChecks++;
          else totals.statements++;
          statements.push(text);
        } else if (type === 0x50 /* P */) {
          totals.parses++;
          const nameEnd = pending.indexOf(0, 5);
          const sqlEnd = pending.indexOf(0, nameEnd + 1);
          statements.push(pending.toString("utf8", nameEnd + 1, sqlEnd));
        } else if (type === 0x45 /* E */) {
          totals.statements++;
        }
        pending = pending.subarray(1 + length);
      }
    };

    client.on("data", (chunk) => {
      totals.bytesToPg += chunk.length;
      try {
        inspect(chunk);
      } catch {
        // A frame we cannot read must never break the session being proxied.
        pending = Buffer.alloc(0);
      }
      if (!backend.write(chunk)) client.pause();
    });
    backend.on("drain", () => client.resume());
    backend.on("data", (chunk) => {
      totals.bytesFromPg += chunk.length;
      if (!client.write(chunk)) backend.pause();
    });
    client.on("drain", () => backend.resume());
    const closeBoth = (): void => {
      if (counted) {
        counted = false;
        open--;
      }
      client.destroy();
      backend.destroy();
      sockets.delete(client);
      sockets.delete(backend);
    };
    client.on("close", closeBoth);
    backend.on("close", closeBoth);
    client.on("error", closeBoth);
    backend.on("error", closeBoth);
  });

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const port = (server.address() as net.AddressInfo).port;
  const url = new URL(upstreamUrl);
  url.hostname = "127.0.0.1";
  url.port = String(port);
  url.searchParams.set("sslmode", "disable");

  return {
    port,
    url: url.toString(),
    counts: () => ({ ...totals }),
    open: () => open,
    takePeakOpen: () => {
      const peak = peakOpen;
      peakOpen = open;
      return peak;
    },
    drainStatements: () => {
      const seen = statements;
      statements = [];
      return seen;
    },
    close: async () => {
      for (const sock of sockets) sock.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}
