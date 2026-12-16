/**
 * Clients behind a shared cache.
 *
 * The protocol is built to be served through a CDN: answers carry `cache-control`, the
 * first page of a shape may be kept for an hour and served stale for much longer, and
 * many clients are meant to share one answer. That only works when any mix of stored and
 * new answers still adds up to what Postgres holds. This file puts a shared cache that
 * follows RFC 9111 (`shared-cache.ts`) between the packaged client and a real server, and
 * checks that mix from outside:
 *
 * - clients that sync at once, page by page, and follow random transactions,
 * - clients that start later and are served pages stored before those transactions,
 * - the same after the server compacted the shapes (stored pages are from before it),
 * - a restart of the server, with writes while it is down,
 * - a shape that is replaced on the server (deleted, or its table truncated): the stored
 *   first page names a shape that is gone, for clients that were following and for
 *   clients that arrive afterwards,
 * - the cache does its work: clients that sync at once share the pages, and clients that
 *   follow by long polls share one request to the server per write,
 * - two tenants who ask for the same address never see each other's rows, while an
 *   answer that is the same for everyone is shared.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { clearShapeCaches, LiveQuery, Shape, ShapeStream, type ShapeStreamParams } from "../../src/client/index.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { asUser, Fixture } from "./fixtures.ts";
import { brief, knownGap, openAdmin, qs, request, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";
import type { Row } from "./mirror.ts";
import { SharedCache } from "./shared-cache.ts";
import { differenceOf, generator, statement, type Names } from "./walk.ts";

const pgAvailable = await probeLivePostgres();

const SEED = Number(process.env.SHARED_CACHE_SEED ?? 3);
const STEPS = Math.max(4, Number(process.env.SHARED_CACHE_STEPS ?? 10) || 10);
/** Clients of each definition that start at the same moment. */
const AT_ONCE = 5;
/** A live answer may be served for 5 s and stale for 5 more; a client then asks again. */
const PATIENCE_MS = 30_000;
/** Small pages, so that every first sync is several requests. */
const CHUNK_BYTES = "2000";

function asPostgresText(rows: readonly object[]): Row[] {
  return rows.map((row) => Object.fromEntries(Object.entries(row).map(([k, v]) => [k, v === true ? "t" : v === false ? "f" : v])) as Row);
}

interface Held {
  label: string;
  rows: () => Row[];
  error: () => Error | null;
  fatal: () => boolean;
  stop: () => void;
  truth: string;
}

interface Definition {
  label: string;
  truth: string;
  shape?: ShapeStreamParams;
  sql?: string;
}

interface Variant {
  title: string;
  env: Record<string, string>;
  /** Shapes follow by server-sent events (one stored stream for all) or by long polls. */
  liveSse: boolean;
  /** A wait after every step, so that stored answers pass their freshness. */
  pauseMs: number;
  steps: number;
  /** Stale answers must have been served for the run to mean anything. */
  expectStale: boolean;
}

const VARIANTS: Variant[] = [
  { title: "with the default ages, following by server-sent events", env: {}, liveSse: true, pauseMs: 0, steps: STEPS, expectStale: false },
  {
    title: "with answers that go stale within a second, following by long polls",
    env: { ELECTRIC_CACHE_MAX_AGE: "1", ELECTRIC_CACHE_STALE_AGE: "3" },
    liveSse: false,
    pauseMs: 1_300,
    steps: Math.max(4, Math.ceil(STEPS / 2)),
    expectStale: true,
  },
];

for (const variant of VARIANTS) describe(`clients behind a shared cache hold what Postgres holds, ${variant.title}`, { skip: !pgAvailable }, () => {
  const secret = `Sc_${uniqueTag()}_k9`;
  const env = { ELECTRIC_SECRET: secret, ELECTRIC_SHAPE_CHUNK_BYTES_THRESHOLD: CHUNK_BYTES, ...variant.env };
  let admin: PostgresWireClient;
  let server: TargetServer;
  let cache: SharedCache;
  let n: Names;
  let rand: () => number;
  let definitions: Definition[] = [];
  const clients: Held[] = [];
  let turn: Promise<unknown> = Promise.resolve();

  function ask(sql: string): Promise<Row[]> {
    const mine = turn.then(() => rowsOf(admin, sql) as Promise<Row[]>);
    turn = mine.catch(() => {});
    return mine;
  }

  function start(def: Definition, when: string): Held {
    const engineOf = (stream: unknown): { stoppedOnFatalError?: boolean } => (stream as { engine: { stoppedOnFatalError?: boolean } }).engine;
    let held: Held;
    if (def.shape) {
      const stream = new ShapeStream({ url: "http://127.0.0.1:1/v1/shape", params: def.shape, liveSse: variant.liveSse, secret, fetchClient: cache.fetch });
      const shape = new Shape(stream);
      held = { label: `${def.label}, started ${when}`, rows: () => asPostgresText(shape.currentRows), error: () => shape.error, fatal: () => engineOf(stream).stoppedOnFatalError === true, stop: () => stream.stop(), truth: def.truth };
    } else {
      const query = new LiveQuery({ url: "http://127.0.0.1:1/v1/query", sql: def.sql!, liveSse: false, secret, fetchClient: cache.fetch });
      held = { label: `${def.label}, started ${when}`, rows: () => asPostgresText(query.rows), error: () => query.error, fatal: () => engineOf(query.stream).stoppedOnFatalError === true, stop: () => query.close(), truth: def.truth };
    }
    clients.push(held);
    return held;
  }

  /** Waits until the clients hold what Postgres holds; returns what the others disagree about. */
  async function settle(which: Held[] = clients): Promise<string[]> {
    let pending = which;
    const last = new Map<Held, string>();
    for (const deadline = Date.now() + PATIENCE_MS; ; await sleep(60)) {
      const outcomes = await Promise.all(pending.map(async (c) => [c, differenceOf(c.rows(), await ask(c.truth))] as const));
      pending = outcomes.filter(([, d]) => d !== undefined).map(([c]) => c);
      for (const [c, d] of outcomes) if (d) last.set(c, d);
      if (!pending.length || Date.now() > deadline) break;
    }
    return pending.map((c) => `${c.label}: ${last.get(c)}${c.error() ? ` (the client's error: ${brief(String(c.error()!.message), 140)})` : ""}`);
  }

  async function transaction(): Promise<string> {
    const statements = Array.from({ length: 1 + Math.floor(rand() * 4) }, () => statement(rand, n));
    const rollback = rand() < 0.08;
    await ask("BEGIN");
    for (const sql of statements) await ask(sql);
    await ask(rollback ? "ROLLBACK" : "COMMIT");
    return `BEGIN; ${statements.join("; ")}; ${rollback ? "ROLLBACK" : "COMMIT"}`;
  }

  async function steps(count: number, name: string): Promise<string[]> {
    const wrong: string[] = [];
    for (let step = 1; step <= count && wrong.length < 3; step++) {
      const written: string[] = [];
      for (let k = step % 5 === 0 ? 5 : 1; k > 0; k--) written.push(await transaction());
      const left = await settle();
      if (left.length) wrong.push(`${name}, step ${step}: ${left.slice(0, 4).join(" | ")}. Written in that step: ${brief(written.join(" "), 300)}`);
      if (variant.pauseMs) await sleep(variant.pauseMs);
    }
    return wrong;
  }

  /** New clients of every definition; they are served whatever the cache holds. */
  async function lateClients(when: string): Promise<string[]> {
    return settle(definitions.map((def) => start(def, when)));
  }

  before(async () => {
    admin = await openAdmin();
    const tag = `${uniqueTag()}_sc`;
    n = { o: `walk_o_${tag}`, p: `walk_p_${tag}`, c: `walk_c_${tag}` };
    rand = generator(SEED);
    await admin.query(`CREATE TABLE "${n.o}" (id int PRIMARY KEY, plan text NOT NULL)`);
    await admin.query(`CREATE TABLE "${n.p}" (id int PRIMARY KEY, org_id int, active boolean NOT NULL, team int NOT NULL)`);
    await admin.query(`CREATE TABLE "${n.c}" (id int PRIMARY KEY, parent_id int, owner_id int, n int NOT NULL, label text NOT NULL DEFAULT 'l0')`);
    await admin.query(`INSERT INTO "${n.o}" SELECT g, CASE WHEN g % 2 = 0 THEN 'pro' ELSE 'free' END FROM generate_series(1, 4) g`);
    await admin.query(`INSERT INTO "${n.p}" SELECT g, CASE WHEN g % 5 = 0 THEN NULL ELSE 1 + g % 5 END, g % 3 <> 0, g % 3 FROM generate_series(1, 10) g`);
    await admin.query(`INSERT INTO "${n.c}" SELECT g, CASE WHEN g % 9 = 0 THEN NULL ELSE 1 + g % 14 END, 1 + g % 12, (g * 37) % 101, 'l' || (g % 5) FROM generate_series(1, 80) g`);
    server = await TargetServer.start({ env });
    cache = new SharedCache(() => server.port);
    definitions = [
      { label: "shape: a whole table", shape: { table: n.c }, truth: `SELECT * FROM "${n.c}"` },
      { label: "shape: a filter", shape: { table: n.c, where: "n > 30" }, truth: `SELECT * FROM "${n.c}" WHERE n > 30` },
      { label: "shape: a filter on another table", shape: { table: n.c, where: `parent_id IN (SELECT id FROM "${n.p}" WHERE active)` }, truth: `SELECT * FROM "${n.c}" WHERE parent_id IN (SELECT id FROM "${n.p}" WHERE active)` },
      { label: "live query: a join", sql: `SELECT c.id, c.n, c.label, p.team FROM "${n.c}" c JOIN "${n.p}" p ON p.id = c.parent_id`, truth: `SELECT c.id, c.n, c.label, p.team FROM "${n.c}" c JOIN "${n.p}" p ON p.id = c.parent_id` },
      { label: "live query: grouped counts", sql: `SELECT parent_id, count(*) AS k, sum(n) AS s FROM "${n.c}" GROUP BY parent_id`, truth: `SELECT parent_id, count(*) AS k, sum(n) AS s FROM "${n.c}" GROUP BY parent_id` },
    ];
  });

  after(async () => {
    for (const c of clients) c.stop();
    cache?.close();
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    if (n) await admin?.query(`DROP TABLE IF EXISTS "${n.c}", "${n.p}", "${n.o}"`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  it(`${AT_ONCE} clients of each definition that sync at once, and the origin is asked once for a page they share`, async (t) => {
    for (const def of definitions) for (let k = 1; k <= AT_ONCE; k++) start(def, `at once (${k})`);
    assert.deepEqual(await settle(), []);
    const asked = cache.originTotal() + cache.servedTotal() + cache.collapsed;
    t.diagnostic(`first sync of ${clients.length} clients: ${asked} requests, ${cache.originTotal()} reached the server, ${cache.servedTotal()} answered from the cache, ${cache.collapsed} waited for another client's request`);
    // Every page of the first sync is storable. With five clients of each definition the
    // server should see about a fifth of the requests; half leaves room for the live requests.
    assert.ok(cache.originTotal() <= asked / 2, `${cache.originTotal()} of ${asked} requests reached the server: the clients do not share answers`);
  });

  it(`through ${variant.steps} steps of random transactions`, async () => {
    assert.deepEqual(await steps(variant.steps, "random writes"), []);
  });

  it("clients that start later are served stored pages from before those transactions, and still end right", async (t) => {
    const before = cache.servedTotal();
    assert.deepEqual(await lateClients("after the writes"), []);
    t.diagnostic(`${cache.servedTotal() - before} answers to the late clients came from the cache`);
    assert.ok(cache.servedTotal() > before, "no stored answer was served to the late clients: this case tested nothing");
    assert.deepEqual(await steps(3, "with late clients"), []);
  });

  it("the same after the server compacted every shape: stored pages are from before the compaction", async (t) => {
    // Many versions of the same rows, so that there is something to fold.
    for (let k = 0; k < 250; k++) await ask(`UPDATE "${n.c}" SET n = (n + 7) % 101 WHERE id <= 30`);
    assert.deepEqual(await settle(), [], "after 250 rounds of updates");
    const compacted: string[] = [];
    for (const def of definitions) {
      const first = def.shape
        ? await request(server.port, `/v1/shape?${qs({ table: def.shape.table, ...(def.shape.where ? { where: def.shape.where } : {}), offset: "-1", secret })}`)
        : await request(server.port, `/v1/query?${qs({ sql: def.sql!, offset: "-1", secret })}`);
      const handle = first.headers["electric-handle"];
      assert.ok(handle, `${def.label}: no handle (${first.status})`);
      const res = await request(server.port, `/dashboard/api/shapes/${handle}/compact`, { method: "POST", headers: { Authorization: `Bearer ${secret}` } });
      compacted.push(`${def.label}: ${res.status} ${brief(res.body, 80)}`);
    }
    t.diagnostic(`compaction asked for: ${compacted.join("; ")}`);
    assert.deepEqual(await settle(), [], "the clients that were following");
    assert.deepEqual(await lateClients("after the compaction"), []);
    assert.deepEqual(await steps(3, "after the compaction"), []);
    assert.deepEqual(await lateClients("after the compaction and more writes"), []);
  });

  it("after a restart of the server with writes meanwhile (the cache keeps what it stored)", async () => {
    const down = server;
    await down.end("SIGTERM");
    const written = [await transaction(), await transaction()];
    server = await TargetServer.start({ env, resume: down });
    assert.deepEqual(await settle(), [], `written while stopped: ${brief(written.join(" "), 300)}`);
    assert.deepEqual(await lateClients("after the restart"), []);
    assert.deepEqual(await steps(3, "after the restart"), []);
  });

  it("no client gave up", (t) => {
    const gaveUp = clients.filter((c) => c.fatal()).map((c) => `${c.label}: ${brief(String(c.error()?.message), 160)}`);
    assert.deepEqual(gaveUp, []);
    const asked = cache.originTotal() + cache.servedTotal() + cache.collapsed;
    t.diagnostic(`${clients.length} clients in all: ${asked} requests, ${cache.originTotal()} reached the server, ${cache.servedTotal()} answered from the cache (${cache.stale} of them stale), ${cache.collapsed} waited for another client's request`);
    const kinds = new Map<string, number>();
    for (const address of cache.originLog) {
      const q = new URL(address, "http://x").searchParams;
      const kind = `${address.startsWith("/v1/query") ? "live query" : "shape"}, ${q.get("live_sse") ? "stream" : q.get("live") ? "long poll" : q.get("offset") === "-1" ? "first page" : "catching up"}`;
      kinds.set(kind, (kinds.get(kind) ?? 0) + 1);
    }
    t.diagnostic(`reached the server: ${[...kinds].sort((a, b) => b[1] - a[1]).map(([kind, count]) => `${count} ${kind}`).join("; ")}`);
    if (variant.expectStale) assert.ok(cache.stale > 0, "no stale answer was served: this run did not test what it is for");
  });
});

// ---------------------------------------------------------------------------
// The live load
// ---------------------------------------------------------------------------

describe("clients that follow by long polls through a shared cache share one request per write", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let server: TargetServer;
  const tables: string[] = [];
  const WRITES = 12;

  before(async () => {
    admin = await openAdmin();
    server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" } });
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    for (const t of tables) await admin?.query(`DROP TABLE IF EXISTS "${t}"`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  for (const kind of ["shape", "live query"] as const) it(`${kind}: 5 clients and 3 that joined later, ${WRITES} writes`, async (t) => {
    const table = `sc_live_${uniqueTag()}`;
    tables.push(table);
    await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, v int NOT NULL)`);
    await admin.query(`INSERT INTO "${table}" VALUES (1, 0)`);
    const cache = new SharedCache(() => server.port);
    const held: Array<() => Row[]> = [];
    const stops: Array<() => void> = [];
    const join = (): void => {
      if (kind === "shape") {
        const stream = new ShapeStream({ url: "http://127.0.0.1:1/v1/shape", params: { table }, liveSse: false, fetchClient: cache.fetch });
        const shape = new Shape(stream);
        stops.push(() => stream.stop());
        held.push(() => asPostgresText(shape.currentRows));
      } else {
        const query = new LiveQuery({ url: "http://127.0.0.1:1/v1/query", sql: `SELECT id, v FROM "${table}"`, liveSse: false, fetchClient: cache.fetch });
        stops.push(() => query.close());
        held.push(() => asPostgresText(query.rows));
      }
    };
    const everyoneHas = async (v: number): Promise<void> => {
      for (const deadline = Date.now() + 15_000; ; await sleep(25)) {
        if (held.every((rows) => rows().length === 1 && Number(rows()[0]!.v) === v)) return;
        assert.ok(Date.now() < deadline, `not every client holds v = ${v}: ${JSON.stringify(held.map((rows) => rows()[0]?.v))}`);
      }
    };
    try {
      let v = 0;
      for (let k = 0; k < 5; k++) join();
      await everyoneHas(v);
      for (let k = 0; k < 3; k++) {
        await admin.query(`UPDATE "${table}" SET v = ${++v}`);
        await everyoneHas(v);
        join();
        await everyoneHas(v);
      }
      await sleep(300);
      const before = cache.originLog.length;
      for (let k = 0; k < WRITES; k++) {
        await admin.query(`UPDATE "${table}" SET v = ${++v}`);
        await everyoneHas(v);
        // Every client has asked again before the next write.
        await sleep(150);
      }
      const reached = cache.originLog.length - before;
      t.diagnostic(`${held.length} clients, ${WRITES} writes: ${reached} requests reached the server (${(reached / WRITES).toFixed(1)} per write; without sharing it is ${held.length})`);
      // One per write when every client asks for the same address. Two leaves room for a
      // client that is a step behind; without sharing it is one per client.
      assert.ok(reached <= WRITES * 2, `${reached} requests reached the server for ${WRITES} writes and ${held.length} clients: the clients do not share live answers`);
    } finally {
      for (const stop of stops) stop();
      cache.close();
    }
  });
});

// ---------------------------------------------------------------------------
// A shape that is replaced on the server
// ---------------------------------------------------------------------------

/**
 * The first page of a shape may be stored for an hour (`s-maxage=3600`). When the shape is
 * replaced within that hour (deleted, its table truncated, a column added), the stored
 * page names a shape that no longer exists. A client that reads it continues with the old
 * handle and is told to start over (409). It then has to ask for the first page in a way
 * the cache has not stored, or it is handed the same old page again.
 *
 * The packaged client does that after a `must-refetch` that arrives inside a stream
 * (`expired_handle`), and not after a 409 answer (#302): it asks for plain `offset=-1`
 * again, at once, for as long as the old page is stored.
 */
const REFETCH_GAP = "#302: after a 409 the client asks for the stored first page again, without pause";

interface Replaced {
  title: string;
  kind: "shape" | "live query";
  liveSse: boolean;
  cause: "deleted" | "truncated" | "column added";
  /** The client under test: one that was following, or one that arrives afterwards and has never seen the shape. */
  who: "following" | "new, minutes later";
  gap?: boolean;
  /** The cache leaves these parameters out of its key, so the client cannot get past the stored page. */
  cacheIgnores?: string[];
}

const REPLACED: Replaced[] = [
  { title: "a shape followed by server-sent events, deleted", kind: "shape", liveSse: true, cause: "deleted", who: "following" },
  { title: "a shape followed by server-sent events, its table truncated", kind: "shape", liveSse: true, cause: "truncated", who: "following" },
  { title: "a shape followed by long polls, deleted", kind: "shape", liveSse: false, cause: "deleted", who: "following", gap: true },
  { title: "a shape followed by long polls, its table truncated", kind: "shape", liveSse: false, cause: "truncated", who: "following", gap: true },
  { title: "a new client of a deleted shape (server-sent events, the default)", kind: "shape", liveSse: true, cause: "deleted", who: "new, minutes later", gap: true },
  { title: "a new client of a shape whose table was truncated (server-sent events, the default)", kind: "shape", liveSse: true, cause: "truncated", who: "new, minutes later", gap: true },
  { title: "a deleted shape behind a cache that ignores the parameters a client adds to get past it", kind: "shape", liveSse: true, cause: "deleted", who: "new, minutes later", gap: true, cacheIgnores: ["expired_handle", "cache-buster"] },
  { title: "a live query followed by long polls, its table truncated", kind: "live query", liveSse: false, cause: "truncated", who: "following" },
  { title: "a live query followed by long polls, a column added to its table", kind: "live query", liveSse: false, cause: "column added", who: "following", gap: true },
  { title: "a live query followed by server-sent events, a column added to its table", kind: "live query", liveSse: true, cause: "column added", who: "following" },
  { title: "a new client of a live query after a column was added to its table", kind: "live query", liveSse: true, cause: "column added", who: "new, minutes later", gap: true },
];

describe("a client behind a shared cache starts over when its shape is replaced on the server", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let server: TargetServer;
  const tables: string[] = [];
  /** More requests for one address than any recovery needs: the client is going round in a circle. */
  const CIRCLE = 60;

  before(async () => {
    admin = await openAdmin();
    server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" } });
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    for (const t of tables) await admin?.query(`DROP TABLE IF EXISTS "${t}"`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  for (const c of REPLACED) it(`${c.title}: the client ${c.who === "following" ? "that was following" : "that arrives minutes later"} ${c.cacheIgnores ? "ends with Postgres' rows or gives up with an error" : "ends with Postgres' rows"}`, c.gap ? knownGap(REFETCH_GAP) : {}, async (t) => {
    const table = `sc_replaced_${uniqueTag()}`;
    tables.push(table);
    await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, v int NOT NULL)`);
    await admin.query(`INSERT INTO "${table}" SELECT g, 0 FROM generate_series(1, 5) g`);
    const truth = `SELECT id, v FROM "${table}"`;
    const cache = new SharedCache(() => server.port, { ignore: c.cacheIgnores });
    const stops: Array<() => void> = [];
    const errors: Array<() => Error | null> = [];
    const client = (): (() => Row[]) => {
      if (c.kind === "shape") {
        const stream = new ShapeStream({ url: "http://127.0.0.1:1/v1/shape", params: { table }, liveSse: c.liveSse, fetchClient: cache.fetch });
        const shape = new Shape(stream);
        stops.push(() => stream.stop());
        errors.push(() => shape.error);
        return () => asPostgresText(shape.currentRows);
      }
      const query = new LiveQuery({ url: "http://127.0.0.1:1/v1/query", sql: truth, liveSse: c.liveSse, fetchClient: cache.fetch });
      stops.push(() => query.close());
      errors.push(() => query.error);
      return () => asPostgresText(query.rows);
    };
    /** Waits until the client holds Postgres' rows, or goes round in a circle. */
    const settled = async (rows: () => Row[], since: Map<string, number>, patienceMs: number): Promise<{ difference: string | undefined; circle: string[] }> => {
      for (const deadline = Date.now() + patienceMs; ; await sleep(40)) {
        const difference = differenceOf(rows(), (await rowsOf(admin, truth)) as Row[]);
        const circle = [...cache.asked].map(([address, count]) => [address, count - (since.get(address) ?? 0)] as const).filter(([, count]) => count > CIRCLE).map(([address, count]) => `${count} requests for ${brief(address, 140)}`);
        if (!difference || circle.length || Date.now() > deadline) return { difference, circle };
      }
    };

    try {
      // A browser that has never seen this shape remembers no expired handle.
      clearShapeCaches();
      const first = client();
      assert.equal((await settled(first, new Map(), 15_000)).difference, undefined, "the first client did not sync");
      if (c.liveSse) {
        // "Following by server-sent events" means its stream is open. Between two streams
        // (one ends every minute) a client is told with a 409, as a long-polling one is.
        for (const deadline = Date.now() + 10_000; !cache.arriving.some((address) => address.includes("live_sse=true")); await sleep(20)) {
          assert.ok(Date.now() < deadline, "the first client did not open an event stream");
        }
      }

      if (c.cause === "deleted") {
        const res = await request(server.port, `/v1/shape?${qs({ table })}`, { method: "DELETE" });
        assert.ok(res.status < 300, `DELETE /v1/shape answered ${res.status} ${brief(res.body, 120)}`);
      } else if (c.cause === "column added") {
        // The server notices within its catalog check (every 5 s) and replaces what reads the table.
        await admin.query(`ALTER TABLE "${table}" ADD COLUMN extra text DEFAULT 'x'`);
        await sleep(6_500);
      } else {
        await admin.query(`TRUNCATE "${table}"`);
        await admin.query(`INSERT INTO "${table}" SELECT g, 5 FROM generate_series(3, 8) g`);
      }
      await admin.query(`INSERT INTO "${table}" VALUES (100, 1)`);

      let watched = first;
      if (c.who !== "following") {
        // Give the first client time to start over, then let the minute pass in which
        // the live answers and the 409 are stored. The first page stays stored for an hour.
        await settled(first, new Map(cache.asked), 5_000);
        cache.age(400_000);
        clearShapeCaches();
        watched = client();
      }
      const since = new Map(c.who === "following" ? [] : cache.asked);
      const before = cache.originTotal();
      if (c.cacheIgnores) {
        // No request gets past this cache. The client may not go round for ever: it holds
        // the right rows, or it tells the application and stops asking.
        const gaveUp = errors.at(-1)!;
        let asked = 0;
        const total = (): number => [...cache.asked.values()].reduce((a, b) => a + b, 0);
        const start = total();
        const right = async (): Promise<boolean> => !differenceOf(watched(), (await rowsOf(admin, truth)) as Row[]);
        for (const deadline = Date.now() + 15_000; Date.now() < deadline; await sleep(100)) {
          // Thousands of requests later it is not going to stop by itself.
          if (gaveUp() || (await right()) || total() - start > 5_000) break;
        }
        asked = total();
        await sleep(1_000);
        const more = total() - asked;
        t.diagnostic(gaveUp() ? `the client gave up after ${asked - start} requests: ${brief(gaveUp()!.message, 160)}` : (await right()) ? "the client got past the cache" : `the client is still asking after ${asked - start} requests`);
        assert.ok(more < CIRCLE, `the client made ${more} more requests in a second${gaveUp() ? ` after it reported "${brief(gaveUp()!.message, 100)}"` : ", holds the old shape and has reported no error"}`);
        assert.ok(gaveUp() || !differenceOf(watched(), (await rowsOf(admin, truth)) as Row[]), "the client neither holds Postgres' rows nor reported an error");
        return;
      }
      const { difference, circle } = await settled(watched, since, 15_000);
      t.diagnostic(`${cache.originTotal() - before} requests reached the server while the client started over`);
      assert.deepEqual(circle, [], "the client asks for the same addresses again and again");
      assert.equal(difference, undefined, "the client does not hold Postgres' rows");

      // And it follows the new shape from there.
      await admin.query(`UPDATE "${table}" SET v = v + 10 WHERE id = 100`);
      assert.equal((await settled(watched, new Map(cache.asked), 15_000)).difference, undefined, "a write after the client started over did not arrive");
    } finally {
      for (const stop of stops) stop();
      cache.close();
    }
  });
});

describe("a shared cache does not hand one tenant's rows to another", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let fx: Fixture;
  let server: TargetServer;
  let cache: SharedCache;
  let dir = "";

  async function through(target: string, headers: Record<string, string>): Promise<{ status: number; body: string; cacheControl: string }> {
    const res = await cache.fetch(`http://127.0.0.1:1${target}`, { headers });
    return { status: res.status, body: await res.text(), cacheControl: res.headers.get("cache-control") ?? "" };
  }

  before(async () => {
    admin = await openAdmin();
    fx = new Fixture();
    await fx.create(admin);
    dir = fs.mkdtempSync(path.join(os.tmpdir(), "shared-cache-"));
    server = await TargetServer.start({ env: { ELECTRIC_AUTH: fx.writeAuthFile(dir) } });
    cache = new SharedCache(() => server.port);
  });

  after(async () => {
    cache?.close();
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    await fx?.drop(admin).catch(() => {});
    if (dir) fs.rmSync(dir, { recursive: true, force: true });
    await admin?.close().catch(() => {});
  });

  for (const [what, target] of [
    ["a table scoped by a filter object", (f: Fixture) => `/v1/shape?${qs({ table: f.items, offset: "-1" })}`],
    ["a table scoped by a parameterised filter", (f: Fixture) => `/v1/shape?${qs({ table: f.docs, offset: "-1" })}`],
    ["a live query on a scoped table", (f: Fixture) => `/v1/query?${qs({ sql: `SELECT id, org, name FROM "${f.items}"`, offset: "-1" })}`],
  ] as Array<[string, (f: Fixture) => string]>) {
    it(`${what}: the second tenant to ask for an address gets its own rows, the anonymous caller none`, async () => {
      const address = target(fx);
      const direct = async (org: number): Promise<string> => (await request(server.port, address, { headers: asUser(org) })).body;
      const [own1, own2] = [await direct(1), await direct(2)];
      assert.notEqual(own1, own2, "the fixture gives both tenants the same answer: this case tests nothing");
      // Three rounds, so that anything stored in the first is served in the next.
      for (let round = 1; round <= 3; round++) {
        const first = await through(address, asUser(1));
        const second = await through(address, asUser(2));
        const nobody = await through(address, {});
        assert.equal(first.body, own1, `round ${round}: tenant 1 through the cache`);
        assert.equal(second.body, own2, `round ${round}: tenant 2 got ${second.body === own1 ? "tenant 1's answer" : "another answer than its own"} (cache-control of the stored answer: ${first.cacheControl})`);
        assert.ok(nobody.status === 401 || nobody.status === 403, `round ${round}: a caller who is not signed in got ${nobody.status} ${brief(nobody.body, 80)}`);
      }
    });
  }

  it("an answer that is the same for everyone is stored once and shared", async () => {
    const address = `/v1/shape?${qs({ table: fx.pub, offset: "-1" })}`;
    const before = cache.originTotal("/v1/shape");
    const a = await through(address, asUser(1));
    const b = await through(address, asUser(2));
    assert.equal(a.status, 200, a.body);
    assert.equal(b.body, a.body);
    const reached = cache.originTotal("/v1/shape") - before;
    assert.ok(reached >= 1 && reached <= 2, `${reached} requests reached the server`);
  });
});
