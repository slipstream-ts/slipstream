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
import { DatabaseSync } from "node:sqlite";
import { after, before, describe, it } from "node:test";
import { startServer, type RunningSlipstreamServer } from "../src/http/server.ts";
import {
  CatalogReader,
  catalogQuery,
  compareWithCatalog,
  parseCatalogRows,
  SchemaWatcher,
  addedPartitions,
  emptyPartitionsQuery,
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

  it("reports a column dropped and added back the same, by its number, unless a number is unknown", () => {
    const numbered = (n?: number) => (n === undefined ? {} : { attnum: n });
    const rel = (n?: number): RelationInfo => ({
      oid: 5, schema: "public", table: "t", replicaIdentity: "f",
      columns: [{ name: "extra", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, ...numbered(n) }],
    });
    const cat = (n?: number): CatalogRelation => ({
      oid: 5, schema: "public", table: "t",
      columns: [{ name: "extra", typeOid: 25, typeMod: -1, ...numbered(n) }],
    });
    assert.equal(compareWithCatalog(rel(3), cat(3)), null);
    assert.equal(compareWithCatalog(rel(3), cat(4))?.kind, "columns");
    assert.equal(compareWithCatalog(rel(), cat(4)), null);
    assert.equal(compareWithCatalog(rel(3), cat()), null);
  });

  it("numbers columns that relations share for each of them, without changing the shared ones", async () => {
    const first = rel(base);
    const second = { ...rel(base), columns: first.columns };
    const shared = first.columns;
    const catalog = cat(base);
    catalog.columns.forEach((c, i) => (c.attnum = i + 1));
    const saved: RelationInfo[] = [];
    let failures = 1;
    const watcher = new SchemaWatcher({
      readCatalog: async () => new Map([[4242, catalog]]),
      relationsInUse: () => [first, second],
      onStale: () => assert.fail("nothing is stale"),
      onColumnsNumbered: (relations) => {
        if (failures-- > 0) return false;
        saved.push(...relations);
      },
      intervalMs: 0,
    });
    await watcher.check();
    assert.deepEqual(saved, [], "the disk was full");
    await watcher.check();
    assert.deepEqual(saved, [first, second]);
    assert.deepEqual(first.columns.map((c) => c.attnum), [1, 2, 3]);
    assert.equal(second.columns, first.columns, "still shared");
    assert.ok(shared.every((c) => c.attnum === undefined));
    await watcher.check();
    assert.equal(saved.length, 2, "saved once");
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

describe("partitions in the catalog check (#111)", () => {
  const cols: Array<[string, number, number?]> = [["id", 23], ["region", 25]];
  const p = (oid: number) => ({ oid, schema: "public", table: `t_${oid}` });
  const root = (children: number[]) => rel(cols, { relkind: "p", children: children.map(p) });

  it("reports a partition detached or dropped, and nothing for the same partitions", () => {
    assert.equal(compareWithCatalog(root([1, 2]), cat(cols, { partitions: [p(1), p(2)] })), null);
    const stale = compareWithCatalog(root([1, 2]), cat(cols, { partitions: [p(2)] }));
    assert.equal(stale?.kind, "partitions");
    assert.deepEqual(stale?.removedPartitions, [p(1)]);
    assert.match(stale!.reason, /t_1/);
  });

  it("lists partitions that joined, leaving out accepted ones", () => {
    const catalog = cat(cols, { partitions: [p(1), p(2), p(3)] });
    assert.equal(compareWithCatalog(root([1]), catalog), null);
    assert.deepEqual(addedPartitions(root([1]), catalog), [p(2), p(3)]);
    assert.deepEqual(addedPartitions(root([1]), catalog, new Map([[2, p(2)]])), [p(3)]);
    // An accepted partition that leaves again is reported like one the relation was read with.
    const stale = compareWithCatalog(root([1]), cat(cols, { partitions: [p(1)] }), new Map([[2, p(2)]]));
    assert.equal(stale?.kind, "partitions");
    assert.deepEqual(stale?.removedPartitions, [p(2)]);
  });

  it("compares partitions only for a relation read as a partitioned table with partition OIDs", () => {
    const catalog = cat(cols, { partitions: [p(9)] });
    for (const r of [
      rel(cols),
      rel(cols, { relkind: "r" }),
      rel(cols, { relkind: "p" }),
      rel(cols, { relkind: "p", children: [{ schema: "public", table: "no_oid" }] }),
    ]) {
      assert.equal(compareWithCatalog(r, catalog), null);
      assert.deepEqual(addedPartitions(r, catalog), []);
    }
    // A catalog row without partitions (an older query, or not partitioned any more).
    assert.equal(compareWithCatalog(root([1]), cat(cols)), null);
  });

  it("parses partitions from the catalog query, and only for partitioned tables", () => {
    const parsed = parseCatalogRows([
      { oid: "1", schema_name: "s", rel_name: "root", columns: "[]", partitions: '[[16500, "s", "a"], [16501, "x", "b"]]' },
      { oid: "2", schema_name: "s", rel_name: "plain", columns: "[]", partitions: null },
    ]);
    assert.deepEqual(parsed.get(1)?.partitions, [
      { oid: 16500, schema: "s", table: "a" },
      { oid: 16501, schema: "x", table: "b" },
    ]);
    assert.equal(parsed.get(2)?.partitions, undefined);
    assert.match(catalogQuery([1]), /pg_inherits/);
    assert.match(emptyPartitionsQuery([16500, 16501]), /'\{16500,16501\}'::oid\[\]/);
    assert.match(emptyPartitionsQuery([16500]), /pg_relation_size/);
  });

  it("accepts a partition that joined empty, for good, and reports one that joined with rows", async () => {
    const r = root([1]);
    let catalog = cat(cols, { partitions: [p(1), p(2)] });
    let empty = new Set([2]);
    let sizeReads = 0;
    const reported: string[] = [];
    const adopted: Array<[RelationInfo, number[]]> = [];
    const watcher = new SchemaWatcher({
      readCatalog: async () => new Map([[4242, catalog]]),
      readEmptyPartitions: async (oids) => {
        sizeReads++;
        return new Set(oids.filter((o) => empty.has(o)));
      },
      relationsInUse: () => [r],
      onStale: (stale) => reported.push(...stale.map((s) => s.kind)),
      onPartitionsAccepted: (relation, added) => adopted.push([relation, added.map((x) => x.oid)]),
      intervalMs: 0,
    });
    assert.deepEqual((await watcher.check()).stale, []);
    assert.equal(sizeReads, 1);
    assert.deepEqual(adopted, [[r, [2]]]);
    // Once accepted, its later rows are replicated: it is not asked about again.
    empty = new Set();
    assert.deepEqual((await watcher.check()).stale, []);
    assert.equal(sizeReads, 1);
    // Another partition attached with rows.
    catalog = cat(cols, { partitions: [p(1), p(2), p(3)] });
    const result = await watcher.check();
    assert.equal(result.stale.length, 1);
    assert.equal(result.stale[0]!.kind, "partitions");
    assert.match(result.stale[0]!.reason, /t_3.*never replicated/);
    assert.deepEqual(reported, ["partitions"]);
  });

  it("reports an accepted partition that is detached or dropped later", async () => {
    const r = root([1]);
    let catalog = cat(cols, { partitions: [p(1), p(2)] });
    const watcher = new SchemaWatcher({
      readCatalog: async () => new Map([[4242, catalog]]),
      readEmptyPartitions: async (oids) => new Set(oids),
      relationsInUse: () => [r],
      onStale: () => {},
      intervalMs: 0,
    });
    assert.deepEqual((await watcher.check()).stale, []);
    catalog = cat(cols, { partitions: [p(1)] });
    const result = await watcher.check();
    assert.equal(result.stale[0]?.kind, "partitions");
    assert.deepEqual(result.stale[0]?.removedPartitions, [p(2)]);
  });

  it("gives up on a stuck size read within the check's deadline", async () => {
    const r = root([1]);
    let timeouts = 0;
    let stuck = true;
    const watcher = new SchemaWatcher({
      readCatalog: async () => {
        await sleep(30);
        return new Map([[4242, cat(cols, { partitions: [p(1), p(2)] })]]);
      },
      readEmptyPartitions: async (oids) => {
        if (stuck) await new Promise(() => {});
        return new Set(oids);
      },
      relationsInUse: () => [r],
      onStale: () => assert.fail("nothing is stale"),
      intervalMs: 0,
      timeoutMs: 80,
      onTimeout: () => timeouts++,
    });
    const started = Date.now();
    await assert.rejects(watcher.check(), /timed out/);
    assert.ok(Date.now() - started < 300, "the deadline was not shared with the size read");
    assert.equal(timeouts, 1);
    // The next check runs (the stuck one did not hold it) and accepts the empty partition.
    stuck = false;
    assert.deepEqual((await watcher.check()).stale, []);
  });

  it("counts every new partition as holding rows when the sizes cannot be read", async () => {
    for (const readEmptyPartitions of [undefined, async () => { throw new Error("lock timeout"); }]) {
      const r = root([1]);
      const watcher = new SchemaWatcher({
        readCatalog: async () => new Map([[4242, cat(cols, { partitions: [p(1), p(2)] })]]),
        readEmptyPartitions,
        relationsInUse: () => [r],
        onStale: () => {},
        intervalMs: 0,
      });
      assert.equal((await watcher.check()).stale[0]?.kind, "partitions");
    }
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
  let server: RunningSlipstreamServer | undefined;

  const start = async (schemaCheckIntervalMs = CHECK_MS) => {
    server = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName: pubName,
      sqlitePath: path.join(dir, "shapes.sqlite"),
      livePollTimeoutMs: 300,
      schemaCheckIntervalMs,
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

  for (const [name, ddl] of [
    ["key_change", "DROP CONSTRAINT key_change_pkey, ADD PRIMARY KEY (code)"],
    ["null_change", "ALTER COLUMN label SET NOT NULL"],
  ] as const) {
    it(`refreshes shapes and live queries after ${name} without a row write`, async () => {
      const base = server!.url;
      await q(`CREATE TABLE ${name} (id int PRIMARY KEY, code int NOT NULL, label text)`);
      await q(`INSERT INTO ${name} VALUES (1, 42, 'before')`);
      const s = await follow(base, shape(name));
      const l = await follow(base, live(`SELECT * FROM "${schema}".${name}`));
      const stream = await fetch(
        `${base}${s.path}&handle=${encodeURIComponent(s.handle)}&offset=${s.offset}&live=true&live_sse=true`,
        { signal: AbortSignal.timeout(5000) }
      );
      assert.match(stream.headers.get("content-type") ?? "", /text\/event-stream/);
      await q(`ALTER TABLE ${name} ${ddl}`);
      assert.match(await stream.text(), /"control":"must-refetch"/);
      for (const f of [s, l]) assert.equal(await statusOf(base, f), 409, f.path);
      const fresh = await fetch(base + shape(name) + "&offset=-1");
      assert.equal(fresh.status, 200);
      const columns = JSON.parse(fresh.headers.get("electric-schema")!);
      const rows = await fresh.json() as Array<{ key?: string }>;
      if (name === "key_change") {
        assert.equal(columns.code.pk_index, 0);
        assert.equal(columns.id.pk_index, undefined);
        assert.ok(rows[0]?.key?.endsWith('/"42"'));
      } else {
        assert.equal(columns.label.not_null, true);
      }
      await sleep(CHECK_MS * 3);
      assert.equal((await follow(base, shape(name))).handle, fresh.headers.get("electric-handle"));
    });
  }

  it("refreshes enum values when a label is renamed without writing rows", async () => {
    const base = server!.url;
    await q("CREATE TYPE priority AS ENUM ('low', 'high')");
    await q("CREATE TABLE tasks (id int PRIMARY KEY, level priority)");
    await q("INSERT INTO tasks VALUES (1, 'low')");
    const s = await follow(base, shape("tasks"));
    const l = await follow(base, live(`SELECT * FROM "${schema}".tasks`));
    await q("ALTER TYPE priority RENAME VALUE 'low' TO 'normal'");
    await sleep(CHECK_MS * 5);
    for (const f of [s, l]) {
      assert.equal(await statusOf(base, f), 409, f.path);
      const fresh = await get(base, f.path + "&offset=-1");
      assert.match(JSON.stringify(fresh.body), /"level":"normal"/);
    }
  });

  it("keeps what was built on the new columns when it drops what was built on the old ones", { timeout: 30_000 }, async () => {
    await q(`CREATE TABLE forms (id int PRIMARY KEY, val text)`);
    await q(`INSERT INTO forms VALUES (1, 'a'), (2, 'b')`);
    // Only the startup check runs: both shapes exist when the change is first seen.
    await server?.stop();
    let base = await start(600_000);
    const old = await follow(base, shape("forms"));
    const oldLive = await follow(base, live(`SELECT id, val FROM "${schema}".forms`));
    await q(`ALTER TABLE forms ADD COLUMN extra int`);
    const later = await follow(base, shape("forms", `&where=${encodeURIComponent("id > 0")}`));
    const laterLive = await follow(base, live(`SELECT id, val, extra FROM "${schema}".forms`));
    await server!.stop();
    base = await start();
    assert.equal(await statusOf(base, old), 409);
    assert.ok([400, 409].includes(await statusOf(base, oldLive)));
    await sleep(CHECK_MS * 5);
    assert.equal(await statusOf(base, later), 200, "the shape made on the new columns was dropped");
    assert.equal(await statusOf(base, laterLive), 200, "the live query made on the new columns was dropped");
  });

  it("checks stored enum arrays on restart and preserves unrelated handles", async () => {
    let base = server!.url;
    await q("CREATE TYPE color AS ENUM ('red', 'blue')");
    await q("CREATE TABLE colors (id int PRIMARY KEY, palette color[])");
    await q("INSERT INTO colors VALUES (1, '{red,blue}')");
    const s = await follow(base, shape("colors"));
    const keep = await follow(base, shape("plain"));
    await server!.stop();
    await q("ALTER TYPE color RENAME VALUE 'red' TO 'scarlet'");
    base = await start();
    assert.equal(await statusOf(base, s), 409);
    assert.equal(await statusOf(base, keep), 200);
    const fresh = await get(base, shape("colors") + "&offset=-1");
    assert.match(JSON.stringify(fresh.body), /scarlet/);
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

  it("drops what was built on a column that was dropped and added back the same", async () => {
    const base = server!.url;
    await q(`CREATE TABLE readd (id int PRIMARY KEY, val text, extra text)`);
    await q(`INSERT INTO readd VALUES (1, 'a', 'old'), (2, 'b', 'old')`);
    const s = await follow(base, shape("readd"));
    const l = await follow(base, live(`SELECT * FROM "${schema}".readd`));
    const j = await follow(base, live(`SELECT p.id, r.extra FROM "${schema}".plain p JOIN "${schema}".readd r ON r.id = p.id`));
    const keep = await follow(base, shape("plain"));
    await sleep(CHECK_MS * 5);
    for (const f of [s, l, j]) assert.equal(await statusOf(base, f), 200, f.path);
    await q(`BEGIN; ALTER TABLE readd DROP COLUMN extra; ALTER TABLE readd ADD COLUMN extra text DEFAULT 'new'; COMMIT`);
    await sleep(CHECK_MS * 5);
    for (const f of [s, l, j]) assert.equal(await statusOf(base, f), 409, f.path);
    assert.equal(await statusOf(base, keep), 200);
    // Replacements hold the new values and the new column number, so later checks keep them.
    for (const f of [s, l, j]) {
      const fresh = await get(base, `${f.path}&offset=-1`);
      assert.match(JSON.stringify(fresh.body), /"extra":"new"/);
      assert.doesNotMatch(JSON.stringify(fresh.body), /"extra":"old"/);
      const after = await follow(base, f.path);
      await sleep(CHECK_MS * 4);
      assert.equal(await statusOf(base, after), 200, `${f.path} was dropped again`);
    }
  });

  it("drops a stored shape and live query at startup when a column was replaced while down", async () => {
    let base = server!.url;
    const s = await follow(base, shape("readd"));
    const l = await follow(base, live(`SELECT * FROM "${schema}".readd`));
    const keep = await follow(base, shape("plain"));
    await server!.stop();
    await q(`ALTER TABLE readd DROP COLUMN extra; ALTER TABLE readd ADD COLUMN extra text DEFAULT 'newer'`);
    base = await start();
    for (const f of [s, l]) assert.equal(await statusOf(base, f), 409, f.path);
    assert.equal(await statusOf(base, keep), 200);
    assert.match(JSON.stringify((await get(base, `${s.path}&offset=-1`)).body), /"extra":"newer"/);
  });

  it("keeps stored relations without column numbers, and records the numbers for the next start", async () => {
    let base = server!.url;
    const paths = [shape("readd"), shape("parts"), live(`SELECT id, extra FROM "${schema}".readd`),
      live(`SELECT p.id, r.extra FROM "${schema}".plain p JOIN "${schema}".readd r ON r.id = p.id`),
      live(`SELECT p.id AS pid, r.extra FROM "${schema}".plain p JOIN "${schema}".readd r ON r.id = p.id`)];
    const followers = await Promise.all(paths.map((p) => follow(base, p)));
    await server!.stop();
    // What a server from before the column numbers left behind.
    let stripped = 0;
    for (const [table, column] of [["shapes", "relation_json"], ["ivm_query_state", "fences_json"]]) {
      const db = new DatabaseSync(path.join(dir, "shapes.sqlite"));
      // Only `exec` writes: on Bun a prepared statement keeps the file locked after `close`
      // until it is collected. Bun has no `db.function` either.
      try {
        db.exec(`
          UPDATE ${table} SET ${column} = replace(${column}, ',"attnum":', ',"was_attnum":')
          WHERE ${column} LIKE '%"attnum":%'
        `);
        stripped++;
      } catch (err) {
        if (!/no such table/.test(String(err))) throw err;
      }
      db.close();
    }
    assert.ok(stripped >= 2, `stripped ${stripped}`);
    base = await start();
    await sleep(CHECK_MS * 5);
    for (const f of followers) assert.equal(await statusOf(base, f), 200, f.path);
    // The two joins hold one object, the one of the rows they share.
    const readd = server!.liveQueryManager.relationsInUse().filter((r) => r.table === "readd");
    assert.equal(new Set(readd).size, readd.length - 1);
    // Joins the same table the same way, so it reads the rows stored for the first join.
    followers.push(await follow(base, live(`SELECT p.id, p.val, r.extra FROM "${schema}".plain p JOIN "${schema}".readd r ON r.id = p.id`)));
    await server!.stop();
    const fences = storedFences(path.join(dir, "shapes.sqlite"));
    assert.ok(fences.some((f) => f.handle.startsWith("__sjoin__")));
    for (const f of fences) assert.match(f.fences_json, /"attnum":/, f.handle);
    await q(`ALTER TABLE readd DROP COLUMN extra; ALTER TABLE readd ADD COLUMN extra text DEFAULT 'last'`);
    base = await start();
    for (const f of [followers[0]!, followers[2]!, followers[3]!, followers[4]!, followers[5]!]) assert.equal(await statusOf(base, f), 409, f.path);
    assert.equal(await statusOf(base, followers[1]!), 200);
  });

  it("keeps shapes on a partitioned table whose partitions number their columns differently", async () => {
    let base = server!.url;
    await q(`CREATE TABLE uneven (id int PRIMARY KEY, val text) PARTITION BY RANGE (id)`);
    await q(`CREATE TABLE uneven_1 (junk int, val text, id int NOT NULL, junk2 int)`);
    await q(`ALTER TABLE uneven_1 DROP COLUMN junk, DROP COLUMN junk2`);
    await q(`ALTER TABLE uneven ATTACH PARTITION uneven_1 FOR VALUES FROM (0) TO (100)`);
    await q(`INSERT INTO uneven VALUES (1, 'a')`);
    const f = await follow(base, shape("uneven"));
    const child = await follow(base, shape("uneven_1"));
    await q(`UPDATE uneven SET val = 'b'`);
    await sleep(CHECK_MS * 5);
    for (const x of [f, child]) assert.equal(await statusOf(base, x), 200, x.path);
    await server!.stop();
    base = await start();
    await sleep(CHECK_MS * 5);
    for (const x of [f, child]) assert.equal(await statusOf(base, x), 200, x.path);
  });
});

function storedFences(file: string): Array<{ handle: string; fences_json: string }> {
  const db = new DatabaseSync(file);
  try {
    return db.prepare("SELECT handle, fences_json FROM ivm_query_state").all() as ReturnType<typeof storedFences>;
  } finally {
    db.close();
    // Bun closes a database only once its statements are collected; until then it stays locked.
    (globalThis as { Bun?: { gc(sync: boolean): void } }).Bun?.gc(true);
  }
}

/** What a new client of this shape ends up with: the `id` of every row. */
async function idsOf(base: string, p: string): Promise<number[]> {
  const rows = new Map<string, number>();
  let res = await get(base, `${p}&offset=-1`);
  assert.equal(res.status, 200, `${p}: ${JSON.stringify(res.body)}`);
  for (let i = 0; i < 20; i++) {
    const messages = res.body as Array<{ key?: string; value?: { id?: string }; headers?: { control?: string; operation?: string } }>;
    for (const m of messages) {
      if (!m.key) continue;
      if (m.headers?.operation === "delete") rows.delete(m.key);
      else if (m.value?.id !== undefined) rows.set(m.key, Number(m.value.id));
    }
    if (messages.some((m) => m.headers?.control === "up-to-date")) return [...rows.values()].sort((a, b) => a - b);
    res = await get(base, `${p}&handle=${encodeURIComponent(res.handle)}&offset=${res.offset}`);
    assert.equal(res.status, 200, `${p}: ${JSON.stringify(res.body)}`);
  }
  throw new Error(`${p} never got up to date`);
}

describe("Partitions attached, detached or dropped (#111)", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36) + Math.floor(Math.random() * 1e4).toString(36);
  const schema = `ets_parts_${tag}`;
  const slotName = `ets_parts_slot_${tag}`;
  const pubName = `ets_parts_pub_${tag}`;
  const dir = mkdtempSync(path.join(tmpdir(), "ets-parts-"));
  let admin: PostgresWireClient;
  let server: RunningSlipstreamServer | undefined;

  const start = async () => {
    server = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName: pubName,
      sqlitePath: path.join(dir, "shapes.sqlite"),
      livePollTimeoutMs: 300,
      schemaCheckIntervalMs: CHECK_MS,
    });
    return server.url;
  };
  const q = (sql: string) => admin.query(sql);
  const shape = (table: string, extra = "") => `/v1/shape?table=${schema}.${table}${extra}`;
  const root = shape("grid");
  const filtered = shape("grid", `&where=${encodeURIComponent("val <> 'zzz'")}`);

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await q(`CREATE SCHEMA "${schema}"`);
    await q(`SET search_path TO "${schema}"`);
    await q(`CREATE TABLE grid (id int, region text, val text, PRIMARY KEY (id, region)) PARTITION BY LIST (region)`);
    await q(`CREATE TABLE grid_eu PARTITION OF grid FOR VALUES IN ('eu')`);
    await q(`CREATE TABLE grid_us PARTITION OF grid FOR VALUES IN ('us')`);
    // A second level: grid_ap is itself partitioned.
    await q(`CREATE TABLE grid_ap PARTITION OF grid FOR VALUES IN ('jp', 'kr') PARTITION BY LIST (region)`);
    await q(`CREATE TABLE grid_jp PARTITION OF grid_ap FOR VALUES IN ('jp')`);
    await q(`INSERT INTO grid VALUES (1, 'eu', 'a'), (2, 'us', 'b'), (3, 'jp', 'c')`);
    await q(`CREATE TABLE staged (id int, region text, val text, PRIMARY KEY (id, region))`);
    await q(`INSERT INTO staged VALUES (50, 'sa', 'already here')`);
    await q(`CREATE TABLE staged_kr (id int, region text, val text, PRIMARY KEY (id, region))`);
    await q(`INSERT INTO staged_kr VALUES (70, 'kr', 'deep')`);
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await q(`SELECT pg_drop_replication_slot('${slotName}') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '${slotName}')`).catch(() => {});
    await q(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
    await q(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
    await admin?.close().catch(() => {});
    rmSync(dir, { recursive: true, force: true });
  });

  let eu: Follow;

  it("keeps shapes when an empty partition is created, and its later rows arrive", async () => {
    const base = await start();
    const r = await follow(base, root);
    const l = await follow(base, `/v1/query?sql=${encodeURIComponent(`SELECT id, region FROM "${schema}".grid`)}`);
    eu = await follow(base, shape("grid_eu"));
    await q(`CREATE TABLE grid_as PARTITION OF grid FOR VALUES IN ('as')`);
    await sleep(CHECK_MS * 5);
    assert.equal(await statusOf(base, r), 200, "an empty new partition dropped the shape on the parent");
    // A live query needs a row deleted or updated in the partition whole, which only its
    // own registration on the publication gives (#118): it starts over, once.
    assert.equal(await statusOf(base, l), 409, "a live query kept a partition it never registered");

    await q(`INSERT INTO grid VALUES (4, 'as', 'd')`);
    await sleep(CHECK_MS * 5);
    assert.equal(await statusOf(base, r), 200, "the accepted partition was reported once it had rows");
    assert.deepEqual(await idsOf(base, root), [1, 2, 3, 4]);
    // The stored shape records the partition: after a restart its replicated rows are not
    // taken for rows that were never replicated.
    await server!.stop();
    const again = await start();
    assert.equal(await statusOf(again, r), 200, "the accepted partition was reported after a restart");
    // Only now let a live SQL query register the new child explicitly.
    const l2 = await follow(again, l.path);
    await server!.stop();
    const resumed = await start();
    assert.equal(await statusOf(resumed, l2), 200, "the live query did not survive restart");
    eu = await follow(resumed, shape("grid_eu"));
  });

  it("drops shapes on the parent when a table with rows is attached, at any level", async () => {
    const base = server!.url;
    const r = await follow(base, root);
    const f = await follow(base, filtered);
    await q(`ALTER TABLE grid ATTACH PARTITION staged FOR VALUES IN ('sa')`);
    await sleep(CHECK_MS * 5);
    assert.equal(await statusOf(base, r), 409);
    assert.equal(await statusOf(base, f), 409);
    assert.equal(await statusOf(base, eu), 200, "a shape on an untouched partition was dropped");
    assert.deepEqual(await idsOf(base, root), [1, 2, 3, 4, 50]);
    await q(`INSERT INTO grid VALUES (51, 'sa', 'new')`);
    await sleep(CHECK_MS * 3);
    assert.deepEqual(await idsOf(base, filtered), [1, 2, 3, 4, 50, 51]);

    const r2 = await follow(base, root);
    const mid = await follow(base, shape("grid_ap"));
    await q(`ALTER TABLE grid_ap ATTACH PARTITION staged_kr FOR VALUES IN ('kr')`);
    await sleep(CHECK_MS * 5);
    assert.equal(await statusOf(base, r2), 409, "a partition attached two levels down went unnoticed");
    assert.equal(await statusOf(base, mid), 409);
    assert.deepEqual(await idsOf(base, root), [1, 2, 3, 4, 50, 51, 70]);
  });

  it("drops shapes on the parent when a partition is detached, and stops routing its writes", async () => {
    const base = server!.url;
    const r = await follow(base, root);
    await q(`ALTER TABLE grid DETACH PARTITION grid_us`);
    await sleep(CHECK_MS * 5);
    assert.equal(await statusOf(base, r), 409);
    assert.equal(await statusOf(base, eu), 200);
    const r2 = await follow(base, root);
    await q(`INSERT INTO grid_us VALUES (60, 'us', 'on its own now'); INSERT INTO grid VALUES (61, 'eu', 'kept')`);
    await sleep(CHECK_MS * 3);
    assert.equal(await statusOf(base, r2), 200);
    assert.deepEqual(await idsOf(base, root), [1, 3, 4, 50, 51, 61, 70]);
  });

  it("drops shapes on the parent when a partition is dropped", async () => {
    const base = server!.url;
    const r = await follow(base, root);
    await q(`DROP TABLE grid_as`);
    await sleep(CHECK_MS * 5);
    assert.equal(await statusOf(base, r), 409);
    assert.deepEqual(await idsOf(base, root), [1, 3, 50, 51, 61, 70]);
  });

  it("drops a stored shape at startup when a partition was dropped while the server was down", async () => {
    let base = server!.url;
    const r = await follow(base, root);
    const keep = await follow(base, shape("grid_eu"));
    await server!.stop();
    await q(`DROP TABLE staged`);
    base = await start();
    assert.equal(await statusOf(base, r), 409);
    assert.equal(await statusOf(base, keep), 200);
    assert.deepEqual(await idsOf(base, root), [1, 3, 61, 70]);
  });
});
