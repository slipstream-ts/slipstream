/**
 * A TCP proxy in front of Postgres that can refuse replication connections while it
 * passes ordinary connections through untouched.
 *
 * That is the situation of issue #142: queries work, so every startup check passes,
 * and only the connection that asks for `replication=database` is turned away. Two
 * real causes look like this on the wire, and the gate can imitate either:
 *
 * - `"walsenders"`: every walsender is in use. Postgres answers
 *   `FATAL 53300 number of requested standby connections exceeds max_wal_senders`.
 * - `"pooler"`: `DATABASE_URL` points at a connection pooler. PgBouncer has long
 *   answered `FATAL 08P01 unsupported startup parameter: replication`.
 *
 * In both cases the server sends the error and closes the connection.
 */
import net from "node:net";

export type ReplicationRefusal = "walsenders" | "pooler";

const SSL_REQUEST_CODE = 80877103;
const GSSENC_REQUEST_CODE = 80877104;

function errorResponse(code: string, message: string): Buffer {
  const fields = Buffer.concat([
    Buffer.from(`SFATAL\0`, "latin1"),
    Buffer.from(`VFATAL\0`, "latin1"),
    Buffer.from(`C${code}\0`, "latin1"),
    Buffer.from(`M${message}\0`, "latin1"),
    Buffer.from([0]),
  ]);
  const head = Buffer.alloc(5);
  head.write("E", 0, "latin1");
  head.writeInt32BE(fields.length + 4, 1);
  return Buffer.concat([head, fields]);
}

const REFUSALS: Record<ReplicationRefusal, Buffer> = {
  walsenders: errorResponse(
    "53300",
    "number of requested standby connections exceeds max_wal_senders (currently 1)"
  ),
  pooler: errorResponse("08P01", "unsupported startup parameter: replication"),
};

export class PgReplicationGate {
  private readonly targetHost: string;
  private readonly targetPort: number;
  private readonly sockets = new Set<net.Socket>();
  private server: net.Server | null = null;
  private refusal: ReplicationRefusal | null = null;
  /** Replication connections turned away so far. */
  refused = 0;
  /** Replication connections passed through so far. */
  admitted = 0;

  constructor(targetHost: string, targetPort: number) {
    this.targetHost = targetHost;
    this.targetPort = targetPort;
  }

  /** From now on replication connections are refused the way `kind` does it. */
  refuse(kind: ReplicationRefusal): void {
    this.refusal = kind;
  }

  /** From now on replication connections reach Postgres. */
  admit(): void {
    this.refusal = null;
  }

  async listen(): Promise<number> {
    const server = net.createServer((client) => this.accept(client));
    this.server = server;
    await new Promise<void>((resolve) =>
      server.listen(0, "127.0.0.1", () => resolve())
    );
    return (server.address() as net.AddressInfo).port;
  }

  async close(): Promise<void> {
    for (const s of this.sockets) s.destroy();
    const server = this.server;
    this.server = null;
    if (server) await new Promise<void>((resolve) => server.close(() => resolve()));
  }

  private accept(client: net.Socket): void {
    this.sockets.add(client);
    client.on("error", () => {});
    client.on("close", () => this.sockets.delete(client));

    let pending = Buffer.alloc(0);
    const onData = (chunk: Buffer) => {
      pending = Buffer.concat([pending, chunk]);
      for (;;) {
        if (pending.length < 8) return;
        const length = pending.readInt32BE(0);
        const code = pending.readInt32BE(4);
        if (code === SSL_REQUEST_CODE || code === GSSENC_REQUEST_CODE) {
          // No encryption through the gate: it has to read the startup packet.
          client.write("N");
          pending = pending.subarray(8);
          continue;
        }
        if (pending.length < length) return;
        client.off("data", onData);
        const startup = pending.subarray(8, length).toString("latin1");
        const wantsReplication = /(^|\0)replication\0(database|true|on|yes|1)\0/.test(
          startup
        );
        if (wantsReplication && this.refusal) {
          this.refused++;
          client.end(REFUSALS[this.refusal]);
          return;
        }
        if (wantsReplication) this.admitted++;
        this.pipe(client, pending);
        return;
      }
    };
    client.on("data", onData);
  }

  private pipe(client: net.Socket, firstBytes: Buffer): void {
    const upstream = net.createConnection({
      host: this.targetHost,
      port: this.targetPort,
    });
    this.sockets.add(upstream);
    upstream.on("error", () => client.destroy());
    upstream.on("close", () => {
      this.sockets.delete(upstream);
      client.destroy();
    });
    client.on("close", () => upstream.destroy());
    upstream.write(firstBytes);
    client.pipe(upstream);
    upstream.pipe(client);
  }
}
