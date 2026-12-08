import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { SHAPE_HANDLE_HEADER } from "../src/http/headers.ts";
import {
  startElectricServer,
  type RunningElectricServer,
} from "../src/http/server.ts";
import type { DashboardStats } from "../src/http/dashboard.ts";
import type { RelationInfo, SnapshotProvider } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const SECRET = "dash_secret_123";
const auth = { authorization: `Bearer ${SECRET}` };

const todosRel: RelationInfo = {
  oid: 5001,
  schema: "public",
  table: "todos",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "title", typeOid: 1043, typeName: "varchar", typeMod: 124, isKey: false },
    { name: "done", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
  ],
};

const snapshotProvider: SnapshotProvider = {
  async queryTableSnapshot() {
    return {
      relation: todosRel,
      lsn: 100n,
      rows: [
        { id: "1", title: "First", done: "false" },
        { id: "2", title: "Second", done: "true" },
        { id: "3", title: "Third", done: "false" },
      ],
    };
  },
};

describe("Built-in dashboard (/dashboard)", () => {
  let server: RunningElectricServer;
  let dir: string;

  before(async () => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), "electric-dash-"));
    server = await startElectricServer({
      port: 0,
      secret: SECRET,
      sqlitePath: path.join(dir, "shapes.sqlite"),
      livePollTimeoutMs: 400,
      snapshotProvider,
    });
  });

  after(async () => {
    await server.stop();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it("serves a self-contained HTML shell with strict security headers", async () => {
    const res = await fetch(`${server.url}/dashboard`);
    assert.equal(res.status, 200);
    assert.match(res.headers.get("content-type") ?? "", /text\/html/);
    assert.equal(res.headers.get("cache-control"), "no-store");
    assert.match(res.headers.get("content-security-policy") ?? "", /default-src 'none'/);
    const html = await res.text();
    assert.match(html, /<title>electric-ts dashboard<\/title>/);
    assert.doesNotMatch(html, /<script[^>]+src=|<link[^>]+href=/, "no external assets");
    assert.ok(!html.includes(SECRET));
  });

  it("requires the secret on every API route", async () => {
    assert.equal((await fetch(`${server.url}/dashboard/api/stats`)).status, 401);
    assert.equal(
      (await fetch(`${server.url}/dashboard/api/stats`, { headers: { authorization: "Bearer nope" } })).status,
      401
    );
    assert.equal(
      (await fetch(`${server.url}/dashboard/api/shapes/x`, { method: "DELETE" })).status,
      401
    );
    assert.equal((await fetch(`${server.url}/dashboard/api/stats?secret=${SECRET}`)).status, 200);
    assert.equal((await fetch(`${server.url}/dashboard/api/stats`, { headers: auth })).status, 200);
  });

  it("does not shadow the shape API or health check", async () => {
    assert.equal((await fetch(`${server.url}/v1/health`)).status, 200);
    assert.equal((await fetch(`${server.url}/dashboardx`)).status, 404);
  });

  it("reports runtime, storage and shape stats, and counts live clients", async () => {
    const initial = await fetch(`${server.url}/v1/shape?table=todos&offset=-1`, { headers: auth });
    assert.equal(initial.status, 200);
    const handle = initial.headers.get(SHAPE_HANDLE_HEADER)!;
    await initial.arrayBuffer();

    // Open a long-poll and check it is counted while in flight.
    const live = fetch(
      `${server.url}/v1/shape?table=todos&handle=${handle}&offset=0_inf&live=true`,
      { headers: auth }
    );
    await new Promise((r) => setTimeout(r, 100));

    const stats = (await (
      await fetch(`${server.url}/dashboard/api/stats`, { headers: auth })
    ).json()) as DashboardStats;

    assert.equal(stats.runtime.liveClients.longPoll, 1);
    assert.ok(stats.runtime.rssBytes > 0);
    assert.ok(stats.runtime.heapUsedBytes > 0);
    assert.ok((stats.runtime.openConnections ?? 0) >= 1);
    assert.equal(stats.storage.kind, "sqlite");
    assert.ok((stats.storage.fileBytes ?? 0) > 0);
    assert.equal(stats.replication.enabled, false);

    const row = stats.shapes.rows.find((s) => s.handle === handle);
    assert.ok(row, "shape listed");
    assert.equal(row.table, "public.todos");
    assert.equal(row.status, "active");
    assert.equal(row.rowCount, 3);
    assert.ok(row.logEntries >= 3);
    assert.ok((row.chunkCount ?? 0) >= 1);

    await (await live).arrayBuffer();
    await new Promise((r) => setTimeout(r, 20));
    assert.equal(server.dashboard!.collectStats().runtime.liveClients.longPoll, 0);
  });

  it("compacts and deletes a shape; clients holding the old handle must refetch", async () => {
    const initial = await fetch(`${server.url}/v1/shape?table=todos&offset=-1`, { headers: auth });
    const handle = initial.headers.get(SHAPE_HANDLE_HEADER)!;
    await initial.arrayBuffer();

    const compact = await fetch(`${server.url}/dashboard/api/shapes/${handle}/compact`, {
      method: "POST",
      headers: auth,
    });
    assert.equal(compact.status, 200);
    assert.equal(((await compact.json()) as { ok: boolean }).ok, true);

    const del = await fetch(`${server.url}/dashboard/api/shapes/${handle}`, {
      method: "DELETE",
      headers: auth,
    });
    assert.equal(del.status, 200);

    const stats = server.dashboard!.collectStats();
    assert.ok(!stats.shapes.rows.some((s) => s.handle === handle));

    const stale = await fetch(
      `${server.url}/v1/shape?table=todos&handle=${handle}&offset=0_0`,
      { headers: auth }
    );
    assert.equal(stale.status, 409);
    await stale.arrayBuffer();

    const missing = await fetch(`${server.url}/dashboard/api/shapes/${handle}`, {
      method: "DELETE",
      headers: auth,
    });
    assert.equal(missing.status, 404);
  });

  it("reports postgres as disabled without a DATABASE_URL", async () => {
    const res = await fetch(`${server.url}/dashboard/api/postgres`, { headers: auth });
    assert.deepEqual(await res.json(), { enabled: false });
  });
});

describe("Dashboard enablement", () => {
  it("is off by default without a secret, and on when explicitly enabled", async () => {
    const off = await startElectricServer({ listenHttp: false, snapshotProvider });
    try {
      assert.equal(off.dashboard, undefined);
      const res = await off.handler(new Request("http://x/dashboard/api/stats"));
      assert.equal(res.status, 404);
    } finally {
      await off.stop();
    }

    const on = await startElectricServer({
      listenHttp: false,
      snapshotProvider,
      dashboard: { basePath: "/_admin" },
    });
    try {
      const res = await on.handler(new Request("http://x/_admin/api/stats"));
      assert.equal(res.status, 200);
      const stats = (await res.json()) as DashboardStats;
      assert.equal(stats.storage.kind, "memory");
    } finally {
      await on.stop();
    }
  });

  it("can be disabled even when a secret is set", async () => {
    const s = await startElectricServer({
      listenHttp: false,
      secret: SECRET,
      dashboard: false,
      snapshotProvider,
    });
    try {
      assert.equal(s.dashboard, undefined);
    } finally {
      await s.stop();
    }
  });
});

const PG_URL = LIVE_PG_URL;

describe(
  "Dashboard against live Postgres",
  { skip: !(await probeLivePostgres()) },
  () => {
    const tag = Date.now().toString(36);
    const schema = `ets_dash_${tag}`;
    const slotName = `ets_dash_slot_${tag}`;
    const publicationName = `ets_dash_pub_${tag}`;
    let server: RunningElectricServer;
    let admin: import("../src/pg/wire.ts").PostgresWireClient;

    before(async () => {
      const { PostgresWireClient } = await import("../src/pg/wire.ts");
      admin = PostgresWireClient.fromUrl(PG_URL, false);
      await admin.connect();
      await admin.query(`CREATE SCHEMA "${schema}"; CREATE TABLE "${schema}".items (id INT PRIMARY KEY, name TEXT); INSERT INTO "${schema}".items VALUES (1, 'a'), (2, 'b');`);
      server = await startElectricServer({
        port: 0,
        databaseUrl: PG_URL,
        secret: SECRET,
        slotName,
        publicationName,
        livePollTimeoutMs: 300,
      });
    });

    after(async () => {
      await server?.stop();
      await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${publicationName}"`).catch(() => {});
      await admin.close().catch(() => {});
    });

    it("reports slot, publication and replica identity health", async () => {
      const shape = await fetch(
        `${server.url}/v1/shape?table=${schema}.items&offset=-1`,
        { headers: auth }
      );
      assert.equal(shape.status, 200);
      await shape.arrayBuffer();

      const stats = server.dashboard!.collectStats();
      assert.equal(stats.replication.enabled, true);
      assert.equal(stats.replication.connected, true);
      assert.equal(stats.replication.slotName, slotName);
      assert.equal(stats.shapes.rows[0]?.rowCount, 2);

      // Publication updates are async; poll until the table shows up.
      let pg: any;
      for (let i = 0; i < 40; i++) {
        const res = await fetch(`${server.url}/dashboard/api/postgres`, { headers: auth });
        pg = await res.json();
        if (pg.publication?.tables?.length) break;
        await new Promise((r) => setTimeout(r, 300));
      }
      assert.equal(pg.enabled, true);
      assert.equal(pg.slot.exists, true);
      assert.equal(pg.slot.name, slotName);
      assert.equal(typeof pg.slot.retainedBytes, "number");
      assert.equal(pg.publication.exists, true);
      assert.deepEqual(pg.publication.tables, [
        { table: `${schema}.items`, replicaIdentity: "full" },
      ]);
    });
  }
);

describe("Dashboard hardening", () => {
  it("destroys a Postgres connection that stalls before auth when the health query times out", async () => {
    const net = await import("node:net");
    const accepted: import("node:net").Socket[] = [];
    // Accepts TCP and swallows the startup/SSLRequest without answering.
    const stall = net.createServer((sock) => {
      accepted.push(sock);
      sock.on("data", () => {});
      sock.on("error", () => {});
    });
    await new Promise<void>((r) => stall.listen(0, "127.0.0.1", () => r()));
    const port = (stall.address() as import("node:net").AddressInfo).port;
    const { createDashboard } = await import("../src/http/dashboard.ts");
    const { ShapeManager } = await import("../src/engine/shape-manager.ts");
    const { MemoryShapeLogStore } = await import("../src/storage/memory.ts");
    const store = new MemoryShapeLogStore();
    const dash = createDashboard({
      shapeManager: new ShapeManager({ store, snapshotProvider }),
      store,
      databaseUrl: `postgresql://u:p@127.0.0.1:${port}/db?sslmode=prefer`,
      slotName: "s",
      publicationName: "p",
      pgHealthTimeoutMs: 150,
    });
    try {
      const res = await dash.handle(new Request("http://x/dashboard/api/postgres"));
      const body = (await res!.json()) as { error?: string };
      assert.match(body.error ?? "", /timed out/);
      await new Promise((r) => setTimeout(r, 50));
      assert.equal(accepted.length, 1);
      assert.ok(accepted[0]!.destroyed || accepted[0]!.readableEnded, "server side saw the client close");
    } finally {
      dash.close();
      for (const s of accepted) s.destroy();
      await new Promise<void>((r) => stall.close(() => r()));
    }
  });

  it("refuses to delete a shape whose initial snapshot is still being written", async () => {
    const s = await startElectricServer({
      listenHttp: false,
      secret: SECRET,
      snapshotProvider,
    });
    try {
      const res = await s.handler(
        new Request("http://x/v1/shape?table=todos&offset=-1", { headers: auth })
      );
      await res.arrayBuffer();
      const meta = s.store.getShapeMeta(res.headers.get(SHAPE_HANDLE_HEADER)!)!;
      // Persisted meta with no registered instance = creation in flight.
      s.store.initShape({ ...meta, handle: "in-flight-handle", shapeKey: "in-flight" });

      const stats = s.dashboard!.collectStats();
      assert.equal(stats.shapes.rows.find((r) => r.handle === "in-flight-handle")?.status, "unloaded");

      const del = await s.handler(
        new Request("http://x/dashboard/api/shapes/in-flight-handle", { method: "DELETE", headers: auth })
      );
      assert.equal(del.status, 409);
      assert.ok(s.store.getShapeMeta("in-flight-handle"), "storage left intact");
    } finally {
      await s.stop();
    }
  });
});

describe("Dashboard row-count throttling", () => {
  it("recounts a busy shape at most once per cooldown and caps counting per poll", async () => {
    const { createDashboard } = await import("../src/http/dashboard.ts");
    let offset = "1_0";
    let calls = 0;
    const handles = Array.from({ length: 50 }, (_, i) => `h${i}`);
    const store = {
      listHandles: () => handles,
      getShapeMeta: (h: string) => ({
        handle: h,
        definition: { schema: "public", table: "t", replica: "default" },
        latestOffset: offset,
        createdAtMs: 1,
      }),
      getEntryCount: () => 0,
      getLastAppliedLsn: () => 0n,
      getShapeStats: () => {
        calls++;
        const until = performance.now() + 2; // each count "costs" 2 ms
        while (performance.now() < until) {}
        return { rowCount: 7, chunkCount: 1 };
      },
    };
    const shapeManager = {
      peekShapeByHandle: () => ({ currentOffset: offset, isInvalidated: false, subqueryPlan: null }),
    };
    const dash = createDashboard({ store: store as any, shapeManager: shapeManager as any });
    try {
      dash.collectStats();
      assert.ok(calls < 10, `per-poll budget bounds counting (got ${calls} counts)`);
      // Later polls catch up on the uncounted shapes.
      for (let i = 0; i < 20 && calls < handles.length; i++) dash.collectStats();
      assert.equal(calls, handles.length);
      const counted = calls;

      // Offsets move on every poll, but the cooldown keeps cached counts.
      for (let i = 0; i < 5; i++) {
        offset = `${i + 2}_0`;
        dash.collectStats();
      }
      assert.equal(calls, counted);
      assert.ok(dash.collectStats().shapes.rows.every((r) => r.rowCount === 7 && r.countsAsOfMs));
    } finally {
      dash.close();
    }
  });
});
