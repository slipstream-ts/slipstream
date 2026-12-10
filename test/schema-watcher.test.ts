/**
 * Schema changes that Postgres never announces on the replication stream (#102): a
 * dropped table, and DDL that rewrites values without writing rows. `SchemaWatcher`
 * compares the catalog with what shapes and live queries were built on, at startup and on
 * a timer.
 *
 * The first suite is the one that matters for deploys: tables of every kind the engine
 * supports, with shapes and live queries on them, must never be dropped by the check when
 * nothing changed (a false positive would be a 409 storm every few seconds).
 */

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { startElectricServer, type RunningElectricServer } from "../src/http/server.ts";
import {
  CatalogReader,
  catalogQuery,
  compareWithCatalog,
  parseCatalogRows,
  SchemaWatcher,
  type CatalogRelation,
} from "../src/pg/schema-watcher.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import type { RelationInfo } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

const CHECK_MS = 100;

function rel(columns: Array<[string, number, number?]>, extra: Partial<RelationInfo> = {}): RelationInfo {
  return {
    oid: 4242,
    schema: "public",
    table: "t",
    replicaIdentity: "f",
    columns: columns.map(([name, typeOid, typeMod]) => ({
      name,
      typeOid,
      typeName: "x",
      typeMod: typeMod ?? -1,
      isKey: name === "id",
    })),
    ...extra,
  };
}

function cat(columns: Array<[string, number, number?]>, extra: Partial<CatalogRelation> = {}): CatalogRelation {
  return {
    oid: 4242,
    schema: "public",
    table: "t",
    columns: columns.map(([name, typeOid, typeMod]) => ({ name, typeOid, typeMod: typeMod ?? -1 })),
    ...extra,
  };
}

describe("compareWithCatalog", () => {
  const base: Array<[string, number, number?]> = [["id", 23], ["val", 25], ["n", 1700, 655366]];

  it("matches an unchanged table", () => {
    assert.equal(compareWithCatalog(rel(base), cat(base)), null);
  });

  it("reports a dropped table, a renamed table and a moved table as gone", () => {
    assert.equal(compareWithCatalog(rel(base), undefined)?.kind, "gone");
    assert.equal(compareWithCatalog(rel(base), cat(base, { table: "t2" }))?.kind, "gone");
    assert.equal(compareWithCatalog(rel(base), cat(base, { schema: "other" }))?.kind, "gone");
  });

  it("reports added, dropped, renamed, retyped, re-moded and reordered columns", () => {
    const cases: Array<Array<[string, number, number?]>> = [
      [...base, ["extra", 25]],
      [["id", 23], ["val", 25]],
      [["id", 23], ["label", 25], ["n", 1700, 655366]],
      [["id", 23], ["val", 25], ["n", 25]],
      [["id", 23], ["val", 25], ["n", 1700, 655370]],
      [["id", 23], ["n", 1700, 655366], ["val", 25]],
    ];
    for (const columns of cases) {
      assert.equal(compareWithCatalog(rel(base), cat(columns))?.kind, "columns", JSON.stringify(columns));
    }
  });

  it("parses the catalog query's rows", () => {
    const parsed = parseCatalogRows([
      { oid: "16400", schema_name: "s", rel_name: "t", columns: '[["id", 23, -1], ["v", 1043, 24]]' },
      { oid: "16401", schema_name: "s", rel_name: "empty", columns: "[]" },
    ]);
    assert.deepEqual(parsed.get(16400), {
      oid: 16400,
      schema: "s",
      table: "t",
      columns: [
        { name: "id", typeOid: 23, typeMod: -1 },
        { name: "v", typeOid: 1043, typeMod: 24 },
      ],
    });
    assert.deepEqual(parsed.get(16401)?.columns, []);
    assert.match(catalogQuery([16400, 16401]), /'\{16400,16401\}'::oid\[\]/);
  });
});

describe("SchemaWatcher", () => {
  it("sends no query when nothing is in use, and shares one check between concurrent callers", async () => {
    let reads = 0;
    let inUse: RelationInfo[] = [];
    const watcher = new SchemaWatcher({
      readCatalog: async () => {
        reads++;
        await sleep(20);
        return new Map();
      },
      relationsInUse: () => inUse,
      onStale: () => {},
      intervalMs: 0,
    });
    assert.deepEqual(await watcher.check(), { checkedTables: 0, stale: [] });
    assert.equal(reads, 0);
    inUse = [rel([["id", 23]])];
    const [a, b] = await Promise.all([watcher.check(), watcher.check()]);
    assert.equal(reads, 1);
    assert.equal(a, b);
    assert.equal(a.stale.length, 1);
  });

  it("does not report a relation that went out of use while the catalog was read", async () => {
    const old = rel([["id", 23]]);
    const replacement = rel([["id", 23], ["extra", 25]]);
    let inUse = [old];
    const reported: RelationInfo[] = [];
    const watcher = new SchemaWatcher({
      readCatalog: async () => {
        // A Relation message replaced the old instances meanwhile.
        inUse = [replacement];
        return new Map([[4242, cat([["id", 23], ["extra", 25]])]]);
      },
      relationsInUse: () => inUse,
      onStale: (stale) => reported.push(...stale.map((s) => s.relation)),
      intervalMs: 0,
    });
    assert.deepEqual((await watcher.check()).stale, []);
    assert.deepEqual(reported, []);
  });

  it("gives up on a stuck read and tries again on the next check", async () => {
    let calls = 0;
    let timeouts = 0;
    const watcher = new SchemaWatcher({
      readCatalog: async () => {
        calls++;
        if (calls === 1) await new Promise(() => {});
        return new Map([[4242, cat([["id", 23]])]]);
      },
      relationsInUse: () => [rel([["id", 23]])],
      onStale: () => assert.fail("nothing is stale"),
      intervalMs: 0,
      timeoutMs: 50,
      onTimeout: () => timeouts++,
    });
    await assert.rejects(watcher.check(), /timed out/);
    assert.equal(timeouts, 1);
    assert.deepEqual((await watcher.check()).stale, []);
  });
});

describe("CatalogReader", { skip: !pgAvailable }, () => {
  it("closes a connection that finishes opening after the check was abandoned", async () => {
    const target = new URL(LIVE_PG_URL);
    const sockets: net.Socket[] = [];
    // A slow network: the socket exists only 300 ms after the read starts, so `reset()`
    // during that time has nothing to close yet.
    const slowFactory = async () => {
      await sleep(300);
      const socket = net.connect(Number(target.port || 5432), target.hostname);
      sockets.push(socket);
      await new Promise<void>((resolve, reject) => {
        socket.once("connect", () => resolve());
        socket.once("error", reject);
      });
      return socket;
    };
    const reader = new CatalogReader(LIVE_PG_URL, slowFactory);
    try {
      const read = reader.read([1259]);
      await sleep(50);
      reader.reset();
      await assert.rejects(read, /abandoned/);
      await sleep(100);
      assert.equal(sockets.length, 1);
      assert.ok(sockets[0]!.destroyed, "the abandoned connection was left open");
      // The next check opens a fresh connection and works.
      const catalog = await reader.read([1259]);
      assert.equal(catalog.get(1259)?.table, "pg_class");
    } finally {
      await reader.close();
      for (const s of sockets) s.destroy();
    }
  });
});

interface Follow {
  path: string;
  handle: string;
  offset: string;
}

async function get(base: string, pathAndQuery: string): Promise<{ status: number; handle: string; offset: string; body: unknown }> {
  const res = await fetch(base + pathAndQuery);
  const text = await res.text();
  return {
    status: res.status,
    handle: res.headers.get("electric-handle") ?? "",
    offset: res.headers.get("electric-offset") ?? "",
    body: text ? JSON.parse(text) : null,
  };
}

/** Reads a definition until it is up to date and returns where the client stands. */
async function follow(base: string, p: string): Promise<Follow> {
  let res = await get(base, `${p}&offset=-1`);
  assert.equal(res.status, 200, `${p}: ${JSON.stringify(res.body)}`);
  let state = { path: p, handle: res.handle, offset: res.offset };
  for (let i = 0; i < 20; i++) {
    res = await get(base, `${p}&handle=${encodeURIComponent(state.handle)}&offset=${state.offset}`);
    assert.equal(res.status, 200, `${p}: ${res.status} ${JSON.stringify(res.body)}`);
    state = { ...state, offset: res.offset };
    const messages = res.body as Array<{ headers?: { control?: string } }>;
    if (messages.some((m) => m.headers?.control === "up-to-date")) return state;
  }
  throw new Error(`${p} never got up to date`);
}

async function statusOf(base: string, f: Follow): Promise<number> {
  return (await get(base, `${f.path}&handle=${encodeURIComponent(f.handle)}&offset=${f.offset}`)).status;
}

describe("Schema changes Postgres does not announce (#102)", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36) + Math.floor(Math.random() * 1e4).toString(36);
  const schema = `ets_schema_${tag}`;
  const slotName = `ets_schema_slot_${tag}`;
  const pubName = `ets_schema_pub_${tag}`;
  const dir = mkdtempSync(path.join(tmpdir(), "ets-schema-"));
  let admin: PostgresWireClient;
  let server: RunningElectricServer | undefined;

  const start = async () => {
    server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName: pubName,
      sqlitePath: path.join(dir, "shapes.sqlite"),
      ivmSqlitePath: path.join(dir, "ivm.sqlite"),
      livePollTimeoutMs: 300,
      schemaCheckIntervalMs: CHECK_MS,
    });
    return server.url;
  };
  const q = (sql: string) => admin.query(sql);
  const shape = (table: string, extra = "") => `/v1/shape?table=${schema}.${table}${extra}`;
  const live = (sql: string) => `/v1/query?sql=${encodeURIComponent(sql)}`;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await q(`CREATE SCHEMA "${schema}"`);
    await q(`SET search_path TO "${schema}"`);
    await q(`CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')`);
    await q(`CREATE DOMAIN posint AS int CHECK (VALUE > 0)`);
    await q(`CREATE TABLE plain (id int PRIMARY KEY, val text, n int, status text)`);
    await q(`INSERT INTO plain SELECT g, 'v' || g, g, CASE WHEN g % 2 = 0 THEN 'open' ELSE 'closed' END FROM generate_series(1, 6) g`);
    await q(`CREATE TABLE typed (
      id bigint PRIMARY KEY, name varchar(20), amount numeric(10,2), tags int[], feeling mood,
      qty posint, at timestamptz(3), doc jsonb, code char(4), dropped_later text,
      doubled int GENERATED ALWAYS AS (qty * 2) STORED)`);
    await q(`ALTER TABLE typed DROP COLUMN dropped_later`);
    await q(`INSERT INTO typed (id, name, amount, tags, feeling, qty, at, doc, code)
      VALUES (1, 'a', 1.5, '{1,2}', 'ok', 3, now(), '{"k": 1}', 'abcd'), (2, 'b', 2, '{}', 'sad', 1, now(), 'null', 'x')`);
    await q(`CREATE TABLE "Mixed Case" ("Id" int PRIMARY KEY, "Val" text)`);
    await q(`INSERT INTO "Mixed Case" VALUES (1, 'x')`);
    await q(`CREATE TABLE parts (id int, region text, payload text, PRIMARY KEY (id, region)) PARTITION BY LIST (region)`);
    await q(`CREATE TABLE parts_us PARTITION OF parts FOR VALUES IN ('us')`);
    await q(`CREATE TABLE parts_eu PARTITION OF parts FOR VALUES IN ('eu')`);
    await q(`INSERT INTO parts VALUES (1, 'us', 'p1'), (2, 'eu', 'p2')`);
    await q(`CREATE TABLE parent (id int PRIMARY KEY, active boolean)`);
    await q(`CREATE TABLE child (id int PRIMARY KEY, parent_id int, label text)`);
    await q(`INSERT INTO parent VALUES (1, true), (2, false); INSERT INTO child VALUES (1, 1, 'c1'), (2, 2, 'c2')`);
    await q(`CREATE TABLE dropme (id int PRIMARY KEY, secret text)`);
    await q(`INSERT INTO dropme VALUES (1, 'gone')`);
    await q(`CREATE TABLE quiet (id int PRIMARY KEY, val text)`);
    await q(`INSERT INTO quiet VALUES (1, 'v1'), (2, 'v2')`);
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await q(`SELECT pg_drop_replication_slot('${slotName}') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '${slotName}')`).catch(() => {});
    await q(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
    await q(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
    await admin?.close().catch(() => {});
    rmSync(dir, { recursive: true, force: true });
  });

  let unchanged: Follow[] = [];

  it("drops nothing when nothing changed, across many checks and a restart", async () => {
    const base = await start();
    const paths = [
      shape("plain"),
      shape("plain", "&columns=id,val"),
      shape("plain", `&where=${encodeURIComponent("status = 'open'")}`),
      shape("typed", "&columns=id,name,amount,tags,feeling,qty,at,doc,code"),
      shape(encodeURIComponent('"Mixed Case"')),
      shape("parts"),
      shape("parts_us"),
      shape("child", `&where=${encodeURIComponent(`parent_id IN (SELECT id FROM "${schema}".parent WHERE active)`)}`),
      live(`SELECT id, val FROM "${schema}".plain WHERE n > 2`),
      live(`SELECT id, name, amount, feeling FROM "${schema}".typed`),
      live(`SELECT c.id, c.label, p.active FROM "${schema}".child c JOIN "${schema}".parent p ON p.id = c.parent_id`),
      live(`SELECT region, count(*) AS n FROM "${schema}".parts GROUP BY region`),
    ];
    unchanged = [];
    for (const p of paths) unchanged.push(await follow(base, p));
    await sleep(CHECK_MS * 8);
    for (const f of unchanged) assert.equal(await statusOf(base, f), 200, `${f.path} was dropped although nothing changed`);

    await server!.stop();
    const again = await start();
    await sleep(CHECK_MS * 4);
    for (const f of unchanged) assert.equal(await statusOf(again, f), 200, `${f.path} was dropped at startup although nothing changed`);
  });

  it("drops shapes and live queries on a dropped table, and serves nothing from it afterwards", async () => {
    const base = server!.url;
    const s = await follow(base, shape("dropme"));
    const l = await follow(base, live(`SELECT id, secret FROM "${schema}".dropme`));
    await q(`DROP TABLE dropme`);
    await sleep(CHECK_MS * 5);
    assert.equal(await statusOf(base, s), 409);
    // The live query's SQL is checked again first, and its table no longer exists.
    assert.ok([400, 409].includes(await statusOf(base, l)));
    const fresh = await get(base, `${shape("dropme")}&offset=-1`);
    assert.equal(fresh.status, 400, JSON.stringify(fresh.body));
    assert.doesNotMatch(JSON.stringify(fresh.body), /gone/);
    const freshLive = await get(base, `${live(`SELECT id, secret FROM "${schema}".dropme`)}&offset=-1`);
    assert.notEqual(freshLive.status, 200);
    assert.doesNotMatch(JSON.stringify(freshLive.body), /gone/);
    // Unrelated shapes are untouched.
    for (const f of unchanged) assert.equal(await statusOf(base, f), 200, `${f.path} was dropped with another table`);
  });

  it("drops what was built on a table whose values changed without a write", async () => {
    const base = server!.url;
    const s = await follow(base, shape("quiet"));
    const cols = await follow(base, shape("quiet", "&columns=id,val"));
    const l = await follow(base, live(`SELECT * FROM "${schema}".quiet`));
    await q(`ALTER TABLE quiet ADD COLUMN extra text DEFAULT 'dflt'`);
    await sleep(CHECK_MS * 5);
    for (const f of [s, cols, l]) assert.equal(await statusOf(base, f), 409, f.path);
    const fresh = await get(base, `${shape("quiet")}&offset=-1`);
    assert.equal(fresh.status, 200);
    assert.match(JSON.stringify(fresh.body), /"extra":"dflt"/);
    // The new shape is built on the new columns, so the next check keeps it.
    const after = await follow(base, shape("quiet"));
    await sleep(CHECK_MS * 5);
    assert.equal(await statusOf(base, after), 200);
  });

  it("drops a stored shape at startup when its table changed while the server was down", async () => {
    let base = server!.url;
    const s = await follow(base, shape("quiet"));
    const keep = await follow(base, shape("plain"));
    await server!.stop();
    await q(`ALTER TABLE quiet ALTER COLUMN val TYPE varchar(10) USING upper(val)`);
    base = await start();
    assert.equal(await statusOf(base, s), 409);
    assert.equal(await statusOf(base, keep), 200);
    const fresh = await get(base, `${shape("quiet")}&offset=-1`);
    assert.match(JSON.stringify(fresh.body), /"val":"V1"/);
  });
});
