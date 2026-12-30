/**
 * While Postgres is out of reach, new work must be answered with 503 and Retry-After on
 * both `/v1/shape` and `/v1/query`, with a generic message (issue #82).
 *
 * Before the fix, a TLS failure on a new shape was a 400 with the TLS library's text, and
 * every connection failure on `/v1/query` was a 500 whose body was the driver error,
 * naming the database address (`connect ECONNREFUSED 10.0.0.5:5432`) or TLS settings.
 */

import assert from "node:assert/strict";
import net from "node:net";
import { duplexPair } from "node:stream";
import { after, before, describe, it } from "node:test";
import { startServer, type RunningSlipstreamServer } from "../src/http/server.ts";
import {
  PostgresConnectionError,
  PostgresQueryError,
  PostgresWireClient,
} from "../src/pg/wire.ts";
import type { RelationInfo } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const UNAVAILABLE = /temporarily unavailable/;

async function assertUnavailable(res: Response, secretText: string, label: string) {
  const body = await res.text();
  assert.equal(res.status, 503, `${label}: ${res.status} ${body}`);
  assert.equal(res.headers.get("retry-after"), "1", label);
  assert.match(body, UNAVAILABLE, label);
  assert.ok(!body.includes(secretText), `${label} leaked "${secretText}": ${body}`);
}

describe("connection failures are PostgresConnectionError", () => {
  it("wraps a refused TCP connection, keeping the code", async () => {
    const closed = net.createServer();
    await new Promise<void>((r) => closed.listen(0, "127.0.0.1", r));
    const port = (closed.address() as net.AddressInfo).port;
    await new Promise<void>((r) => closed.close(() => r()));

    const client = PostgresWireClient.fromUrl(`postgresql://u@127.0.0.1:${port}/db`);
    await assert.rejects(client.connect(), (err: unknown) => {
      assert.ok(err instanceof PostgresConnectionError, String(err));
      assert.equal(err.code, "ECONNREFUSED");
      assert.match(err.message, /^PostgreSQL connection failed: .*ECONNREFUSED/);
      return true;
    });
  });

  it("wraps a server that no longer offers TLS", async () => {
    const [clientSide, serverSide] = duplexPair();
    serverSide.once("data", () => serverSide.write(Buffer.from("N")));
    const client = PostgresWireClient.fromUrl(
      "postgresql://u@localhost:5432/db?sslmode=require",
      false,
      () => clientSide
    );
    await assert.rejects(client.connect(), (err: unknown) => {
      assert.ok(err instanceof PostgresConnectionError, String(err));
      assert.match(err.message, /refused SSL connection/);
      return true;
    });
    serverSide.destroy();
  });

  it("wraps a failed TLS handshake", async () => {
    const [clientSide, serverSide] = duplexPair();
    serverSide.once("data", () => {
      serverSide.write(Buffer.from("S"));
      serverSide.once("data", () => serverSide.write(Buffer.from("this is not TLS\r\n")));
    });
    const client = PostgresWireClient.fromUrl(
      "postgresql://u@localhost:5432/db?sslmode=require",
      false,
      () => clientSide
    );
    await assert.rejects(client.connect(), PostgresConnectionError);
    serverSide.destroy();
  });
});

// ---------------------------------------------------------------------------
// Both routes, with a snapshot provider that cannot reach the database
// ---------------------------------------------------------------------------

describe("both routes answer an unreachable database with 503", () => {
  const relation: RelationInfo = {
    oid: 8201,
    schema: "public",
    table: "items",
    replicaIdentity: "f",
    columns: [{ name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true }],
  };
  const address = "10.9.8.7:5432";
  const failures: Array<[string, () => Error]> = [
    ["connection refused", () => new PostgresConnectionError(Object.assign(new Error(`connect ECONNREFUSED ${address}`), { code: "ECONNREFUSED" }))],
    ["TLS handshake", () => new PostgresConnectionError(new Error(`self-signed certificate (${address})`))],
    ["no TLS", () => new PostgresConnectionError(new Error(`PostgreSQL server refused SSL connection (sslmode=verify-full) ${address}`))],
    // The same, after crossing the snapshot worker as a plain Error.
    ["through the snapshot worker", () => new Error(`PostgreSQL connection failed: getaddrinfo ENOTFOUND db.internal ${address}`)],
    ["wrong password", () => new PostgresQueryError({ C: "28P01", M: `password authentication failed (${address})` })],
  ];

  for (const [name, failure] of failures) {
    it(name, async () => {
      const server = await startServer({
        listenHttp: false,
        snapshotProvider: {
          getRelationInfo: async () => {
            throw failure();
          },
          queryTableSnapshot: async () => {
            throw failure();
          },
        },
      });
      try {
        await assertUnavailable(
          await server.handler(new Request("http://localhost/v1/shape?table=items&offset=-1")),
          address,
          `${name}: /v1/shape`
        );
        await assertUnavailable(
          await server.handler(
            new Request("http://localhost/v1/query?offset=-1&sql=select%20id%20from%20items")
          ),
          address,
          `${name}: /v1/query`
        );
      } finally {
        await server.stop();
      }
    });
  }

  it("still answers 400 for a mistake in the query", async () => {
    const server = await startServer({
      listenHttp: false,
      snapshotProvider: {
        getRelationInfo: async () => relation,
        queryTableSnapshot: async () => {
          throw new PostgresQueryError({ C: "42703", M: 'column "nope" does not exist' });
        },
      },
    });
    try {
      const res = await server.handler(
        new Request("http://localhost/v1/query?offset=-1&sql=select%20nope%20from%20items")
      );
      assert.equal(res.status, 400, await res.text());
    } finally {
      await server.stop();
    }
  });
});

// ---------------------------------------------------------------------------
// A real server whose database goes away behind a proxy
// ---------------------------------------------------------------------------

type ProxyMode = "forward" | "refuse" | "reset" | "nossl" | "badtls";

/** TCP proxy to the test Postgres that can stop forwarding in several ways. */
class OutageProxy {
  mode: ProxyMode = "forward";
  port = 0;
  private server: net.Server | null = null;
  private readonly open = new Set<net.Socket>();

  async start(port = 0): Promise<void> {
    const { hostname, port: pgPort } = new URL(LIVE_PG_URL);
    this.server = net.createServer((client) => {
      this.open.add(client);
      client.on("close", () => this.open.delete(client));
      client.on("error", () => {});
      if (this.mode === "reset") return void client.resetAndDestroy();
      if (this.mode === "forward") {
        const upstream = net.connect(Number(pgPort || 5432), hostname || "127.0.0.1");
        this.open.add(upstream);
        upstream.on("close", () => this.open.delete(upstream));
        upstream.on("error", () => client.destroy());
        client.on("error", () => upstream.destroy());
        client.pipe(upstream).pipe(client);
        return;
      }
      client.once("data", () => {
        if (this.mode === "nossl") client.write("N");
        else if (this.mode === "badtls") {
          client.write("S");
          client.once("data", () => client.end("this is not TLS\r\n"));
        }
      });
    });
    await new Promise<void>((r) => this.server!.listen(port, "127.0.0.1", r));
    this.port = (this.server.address() as net.AddressInfo).port;
  }

  /** Switches mode and drops every open connection, as a real outage would. */
  async set(mode: ProxyMode): Promise<void> {
    for (const s of this.open) s.destroy();
    this.open.clear();
    if (mode === "refuse") {
      await new Promise<void>((r) => this.server!.close(() => r()));
      this.server = null;
    } else if (!this.server) {
      await this.start(this.port);
    }
    this.mode = mode;
  }

  async stop(): Promise<void> {
    for (const s of this.open) s.destroy();
    if (this.server) await new Promise<void>((r) => this.server!.close(() => r()));
  }
}

/** Whether the test Postgres answers an SSLRequest with 'S'. */
async function postgresOffersTls(): Promise<boolean> {
  const { hostname, port } = new URL(LIVE_PG_URL);
  return new Promise((resolve) => {
    const sock = net.connect(Number(port || 5432), hostname || "127.0.0.1");
    sock.once("connect", () => sock.write(Buffer.from([0, 0, 0, 8, 4, 210, 22, 47])));
    sock.once("data", (b) => {
      resolve(b[0] === 0x53);
      sock.destroy();
    });
    sock.once("error", () => resolve(false));
  });
}

const pgAvailable = await probeLivePostgres();

describe("live Postgres outage behind a proxy", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36);
  const slotName = `outage_slot_${tag}`;
  const pubName = `outage_pub_${tag}`;
  const proxy = new OutageProxy();
  let tls = false;
  let admin: PostgresWireClient;
  let server: RunningSlipstreamServer;
  let tableCount = 0;

  before(async () => {
    tls = await postgresOffersTls();
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await proxy.start();
    const url = new URL(LIVE_PG_URL);
    url.host = `127.0.0.1:${proxy.port}`;
    if (tls) url.searchParams.set("sslmode", "require");
    server = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: url.toString(),
      slotName,
      publicationName: pubName,
    });
  });

  after(async () => {
    await proxy.set("forward").catch(() => {});
    await server?.stop().catch(() => {});
    await proxy.stop();
    if (admin) {
      for (let i = 0; i < tableCount; i++) {
        await admin.query(`DROP TABLE IF EXISTS "outage_${tag}_${i}"`).catch(() => {});
      }
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  async function freshTable(): Promise<string> {
    const name = `outage_${tag}_${tableCount++}`;
    await admin.query(`CREATE TABLE "${name}" (id int PRIMARY KEY); INSERT INTO "${name}" VALUES (1)`);
    return name;
  }

  it("answers new work with 503 in every kind of outage, then recovers", async (t) => {
    const modes: ProxyMode[] = tls ? ["refuse", "reset", "nossl", "badtls"] : ["refuse", "reset"];
    // Every server that `npm test` starts offers TLS, unless openssl is missing.
    if (!tls) t.diagnostic("the test Postgres does not offer TLS; TLS outages not covered");
    const proxyAddress = `127.0.0.1:${proxy.port}`;
    for (const mode of modes) {
      const table = await freshTable();
      await proxy.set(mode);
      try {
        await assertUnavailable(
          await fetch(`${server.url}/v1/shape?table=${table}&offset=-1`),
          proxyAddress,
          `${mode}: /v1/shape`
        );
        await assertUnavailable(
          await fetch(`${server.url}/v1/query?offset=-1&sql=${encodeURIComponent(`select id from ${table}`)}`),
          proxyAddress,
          `${mode}: /v1/query`
        );
      } finally {
        await proxy.set("forward");
      }
    }

    const table = await freshTable();
    const shape = await fetch(`${server.url}/v1/shape?table=${table}&offset=-1`);
    assert.equal(shape.status, 200, await shape.text());
    const query = await fetch(`${server.url}/v1/query?offset=-1&sql=${encodeURIComponent(`select id from ${table}`)}`);
    assert.equal(query.status, 200, await query.text());
  });
});
