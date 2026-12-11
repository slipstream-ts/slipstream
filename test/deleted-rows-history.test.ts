/**
 * A row that leaves a shape or a live query leaves a `delete` in its log, and compaction
 * keeps it: a client that still holds the row needs it. On a table whose rows come and
 * go (a job queue), and for a live query whose rows have no key of their own (a join:
 * every update is a delete and an insert), those deletes are soon most of the log
 * (issue 155). Once a compacted log holds more entries beyond its rows than
 * max(autoCompactThreshold, rows), the shape or live query is started over: its log is
 * dropped, its followers get `409 must-refetch` once, and the next request builds a
 * fresh snapshot under a new handle.
 *
 * Starting over always comes with a new handle. Compaction can also drop the deletes
 * and keep the log (`purgeTombstones`); a client behind such a purge was answered 409
 * with the handle it held, which `@electric-sql/client` does not accept, and a new
 * client of a shape could not read past its first page (issue 157). The second suite
 * checks that a purge starts over under a new handle too.
 *
 * Compaction itself must not need memory in proportion to the log, or a long log ends
 * the server and ends it again at every start. The third suite checks that.
 *
 * The first three suites drive the engine in process with tables kept in memory. The
 * last one runs the real server against Postgres.
 */

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { Shape, ShapeStream } from "../src/client/shape-stream.ts";
import { startElectricServer, type RunningElectricServer } from "../src/http/server.ts";
import { formatOffset, type ShapeLogOffset } from "../src/offset.ts";
import type { PostgresWireClient } from "../src/pg/wire.ts";
import type { ShapeLogStore, StoredLogEntry } from "../src/storage/interface.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { RelationInfo, RowData, ShapeLogMessage, WalChange } from "../src/types.ts";
import { ChildServer, dropSlotAndPublication, freePort, pgConnect, waitUntil } from "./fault/harness.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const column = (name: string, typeName: "int4" | "text", isKey = false) => ({
  name,
  typeOid: typeName === "int4" ? 23 : 25,
  typeName,
  typeMod: -1,
  isKey,
  ...(isKey ? { pkIndex: 0, notNull: true } : {}),
});
const jobsRel: RelationInfo = {
  oid: 9101,
  schema: "public",
  table: "jobs",
  replicaIdentity: "f",
  columns: [column("id", "int4", true), column("kind", "text"), column("owner", "int4"), column("n", "int4")],
};
const ownersRel: RelationInfo = {
  oid: 9102,
  schema: "public",
  table: "owners",
  replicaIdentity: "f",
  columns: [column("id", "int4", true), column("name", "text")],
};

type Table = "jobs" | "owners";
type Target = { route: "/v1/shape" | "/v1/query"; params: Record<string, string>; rows: (w: Queue) => Map<string, RowData> };

/** The rows of `jobs` that stay. Rows that come and go have ids from 1000 up. */
const STAYING = 5;

const ALL_JOBS: Target = {
  route: "/v1/shape",
  params: { table: "jobs" },
  rows: (w) => new Map([...w.db.jobs.rows].map(([id, r]) => [id, { id: r.id, n: r.n }])),
};
/** Matches none of the rows that stay, and every row that comes and goes. */
const PASSING_JOBS: Target = {
  route: "/v1/shape",
  params: { table: "jobs", where: "kind = 'passing'" },
  rows: (w) => new Map([...w.db.jobs.rows].filter(([, r]) => r.kind === "passing").map(([id, r]) => [id, { id: r.id, n: r.n }])),
};
const LIVE_JOBS: Target = {
  route: "/v1/query",
  params: { sql: "SELECT id, kind, n FROM jobs" },
  rows: ALL_JOBS.rows,
};
/** Its rows have no key of their own, so an update is a delete and an insert. */
const LIVE_JOIN: Target = {
  route: "/v1/query",
  params: { sql: "SELECT j.id, j.n, o.name FROM jobs j JOIN owners o ON o.id = j.owner" },
  rows: ALL_JOBS.rows,
};

interface QueueConfig {
  autoCompactThreshold?: number;
  autoCompactKeepTail?: number;
  store?: ShapeLogStore;
  /** The server that ran before this one, on the same storage: its tables are taken over. */
  after?: Queue;
}

/** An in-process server over two tables kept in memory, written to as the WAL would. */
class Queue {
  server!: RunningElectricServer;
  lsn = 100n;
  nextId = 1000;
  readonly db: Record<Table, { rel: RelationInfo; rows: Map<string, RowData> }> = {
    jobs: { rel: jobsRel, rows: new Map() },
    owners: { rel: ownersRel, rows: new Map() },
  };
  private readonly clients: Array<{ shape: Shape; stream: ShapeStream }> = [];

  static async start(config: QueueConfig = {}): Promise<Queue> {
    const world = new Queue();
    world.db.owners.rows.set("1", { id: "1", name: "ann" });
    for (let i = 1; i <= STAYING; i++) {
      world.db.jobs.rows.set(String(i), { id: String(i), kind: "staying", owner: "1", n: "0" });
    }
    if (config.after) {
      world.lsn = config.after.lsn;
      world.nextId = config.after.nextId;
      for (const table of ["jobs", "owners"] as const) {
        world.db[table].rows.clear();
        for (const [id, row] of config.after.db[table].rows) world.db[table].rows.set(id, { ...row });
      }
    }
    world.server = await startElectricServer({
      listenHttp: false,
      livePollTimeoutMs: 100,
      autoCompactThreshold: config.autoCompactThreshold,
      autoCompactKeepTail: config.autoCompactKeepTail,
      ...(config.store ? { store: config.store } : {}),
      snapshotProvider: {
        getRelationInfo: async (_schema, table) => world.db[table as Table]?.rel ?? null,
        queryTableSnapshot: async (def) => {
          const entry = world.db[def.table as Table];
          return { relation: entry.rel, lsn: world.lsn, rows: [...entry.rows.values()].map((r) => ({ ...r })) };
        },
      },
    });
    return world;
  }

  async stop(): Promise<void> {
    for (const c of this.clients.splice(0)) {
      c.shape.unsubscribe();
      c.stream.stop();
    }
    await this.server.stop();
  }

  private async commit(changes: WalChange[]): Promise<void> {
    this.lsn += 10n;
    const tx = { xid: Number(this.lsn), lsn: this.lsn, commitTimestampUs: this.lsn * 1000n, changes };
    await this.server.shapeManager.applyTransaction(tx);
    await this.server.liveQueryManager.applyTransaction(tx);
  }

  /** `count` rows arrive in one transaction and leave in the next. */
  async comeAndGo(count: number): Promise<void> {
    const rows: RowData[] = [];
    for (let i = 0; i < count; i++) {
      rows.push({ id: String(this.nextId++), kind: "passing", owner: "1", n: "0" });
    }
    for (const row of rows) this.db.jobs.rows.set(String(row.id), row);
    await this.commit(rows.map((row) => ({ kind: "insert", relation: jobsRel, newRow: { ...row } })));
    for (const row of rows) this.db.jobs.rows.delete(String(row.id));
    await this.commit(rows.map((row) => ({ kind: "delete", relation: jobsRel, oldRow: { ...row }, keyRow: null })));
  }

  /** Adds 1 to `n` of every row that stays, in one transaction. */
  async bump(): Promise<void> {
    const changes: WalChange[] = [];
    for (const [id, oldRow] of this.db.jobs.rows) {
      const newRow = { ...oldRow, n: String(Number(oldRow.n) + 1) };
      this.db.jobs.rows.set(id, newRow);
      changes.push({
        kind: "update",
        relation: jobsRel,
        oldRow: { ...oldRow },
        keyRow: null,
        newRow: { ...newRow },
        unchangedToastColumns: new Set(),
      });
    }
    await this.commit(changes);
  }

  request(target: Target, extra: Record<string, string>): Promise<Response> {
    const params = new URLSearchParams({ ...target.params, ...extra });
    return this.server.handler(new Request(`http://localhost:3000${target.route}?${params}`));
  }

  /** A client that follows the shape or live query the way an application does. */
  follow(target: Target): { shape: Shape; handles: Set<string>; refetches: () => number } {
    // The client only knows the parameters of a shape. A live query's SQL goes in
    // the URL, which the client keeps, and the server ignores `table` for it.
    const { table, where, ...inUrl } = target.params;
    const stream = new ShapeStream({
      url: `http://localhost:3000${target.route}?${new URLSearchParams(inUrl)}`,
      params: { table: table ?? "jobs", ...(where ? { where } : {}) },
      fetchClient: (input, init) => this.server.handler(new Request(input, init)),
    });
    const shape = new Shape(stream);
    const handles = new Set<string>();
    let refetches = 0;
    stream.subscribe((messages: ShapeLogMessage[]) => {
      if (stream.shapeHandle) handles.add(stream.shapeHandle);
      for (const m of messages) {
        if ("control" in m.headers && m.headers.control === "must-refetch") refetches++;
      }
    });
    this.clients.push({ shape, stream });
    return { shape, handles, refetches: () => refetches };
  }

  /** Waits until the client holds exactly the rows the tables say it must. */
  async converges(client: { shape: Shape }, target: Target, step: string): Promise<void> {
    const mismatch = (): string => {
      const want = target.rows(this);
      const have = new Map(client.shape.currentRows.map((r) => [String(r.id), r]));
      for (const [id, row] of want) {
        const got = have.get(id);
        if (!got) return `missing ${id}`;
        if (String(got.n) !== String(row.n)) return `${id} has n = ${String(got.n)}, want ${String(row.n)}`;
      }
      for (const id of have.keys()) if (!want.has(id)) return `extra ${id}`;
      return "";
    };
    const deadline = Date.now() + 5000;
    while (mismatch() !== "") {
      if (Date.now() > deadline) assert.fail(`${step}: the client does not match the tables: ${mismatch()}`);
      await new Promise((r) => setTimeout(r, 10));
    }
  }

  /**
   * Reads from the start, as a client that arrives new, and returns the handle and the
   * number of messages about rows.
   */
  async download(target: Target): Promise<{ handle: string; messages: number }> {
    for (let attempt = 0; attempt < 5; attempt++) {
      let messages = 0;
      let offset = "-1";
      let handle: string | null = null;
      let refetch = false;
      for (let page = 0; page < 10_000; page++) {
        const res = await this.request(target, { offset, ...(handle ? { handle } : {}) });
        if (res.status === 409) {
          refetch = true;
          break;
        }
        assert.equal(res.status, 200);
        handle = res.headers.get("electric-handle");
        offset = res.headers.get("electric-offset")!;
        const body = (await res.json()) as ShapeLogMessage[];
        messages += body.filter((m) => !("control" in m.headers)).length;
        if (res.headers.has("electric-up-to-date")) return { handle: handle!, messages };
      }
      assert.ok(refetch, "the log never reported up-to-date");
    }
    assert.fail("the log was started over on every attempt to read it");
  }

  /**
   * Reads from the start as a client that arrives new and keeps the rows it is sent.
   * Every request must be answered 200: a log that sends its own new reader back to
   * the start can never be read.
   */
  async readFromStart(target: Target, what: string): Promise<{ handle: string; offset: string; rows: Map<string, RowData> }> {
    const byKey = new Map<string, RowData>();
    let offset = "-1";
    let handle = "";
    const answers: string[] = [];
    for (let page = 0; page < 1000; page++) {
      const res = await this.request(target, { offset, ...(handle ? { handle } : {}) });
      answers.push(`offset=${offset} -> ${res.status}`);
      assert.equal(res.status, 200, `${what}: ${answers.join(", ")}`);
      for (const m of (await res.json()) as ShapeLogMessage[]) {
        if ("control" in m.headers) continue;
        const change = m as { key: string; value: RowData; headers: { operation: string } };
        if (change.headers.operation === "delete") byKey.delete(change.key);
        else byKey.set(change.key, { ...byKey.get(change.key), ...change.value });
      }
      handle = res.headers.get("electric-handle")!;
      offset = res.headers.get("electric-offset")!;
      if (res.headers.has("electric-up-to-date")) {
        return { handle, offset, rows: new Map([...byKey.values()].map((row) => [String(row.id), row])) };
      }
    }
    assert.fail(`${what}: not up to date after 1000 pages`);
  }

  /** Fails unless `rows` are the rows the tables say the target holds. */
  matches(rows: Map<string, RowData>, target: Target, what: string): void {
    const want = target.rows(this);
    assert.deepEqual([...rows.keys()].sort(), [...want.keys()].sort(), `${what}: the rows`);
    for (const [id, row] of want) assert.equal(String(rows.get(id)!.n), String(row.n), `${what}: n of row ${id}`);
  }

  /** What the managers and the store still hold, to check that nothing is left behind. */
  get held(): { shapes: number; liveQueries: number; storedLogs: number } {
    const shapes = this.server.shapeManager as unknown as { byHandle: Map<string, unknown>; store: { listHandles(): string[] } };
    const live = this.server.liveQueryManager as unknown as { byHandle: Map<string, unknown> };
    return { shapes: shapes.byHandle.size, liveQueries: live.byHandle.size, storedLogs: shapes.store.listHandles().length };
  }
}

const THRESHOLD = 60;
const KEEP_TAIL = 10;
/**
 * The most a client that arrives new may read: a compacted log may hold `rows` and
 * max(threshold, rows) more entries plus the newest ones kept as written, and the next
 * compaction comes when the log has doubled.
 */
const mostMessages = (rows: number): number => 2 * (rows + Math.max(THRESHOLD, rows) + KEEP_TAIL) + 2;

describe("rows that come and go do not stay in a history for good (issue 155)", () => {
  for (const [name, target] of Object.entries({ "a shape on the table": ALL_JOBS, "a shape with a filter": PASSING_JOBS, "a live query on the table": LIVE_JOBS })) {
    it(`${name}: it is started over, its follower stays right, a new client reads a bounded log`, async () => {
      const world = await Queue.start({ autoCompactThreshold: THRESHOLD, autoCompactKeepTail: KEEP_TAIL });
      try {
        const follower = world.follow(target);
        await world.converges(follower, target, "first sync");
        const first = await world.download(target);
        const rows = target.rows(world).size;
        assert.equal(first.messages, rows);

        let longest = 0;
        for (let round = 1; round <= 60; round++) {
          await world.comeAndGo(4);
          await world.bump();
          await world.converges(follower, target, `round ${round}`);
          longest = Math.max(longest, (await world.download(target)).messages);
        }

        // 240 rows came and went. Before, each left a delete for good: a new client
        // read more than 240 messages for a handful of rows.
        assert.ok(longest <= mostMessages(rows), `a new client read ${longest} messages, more than ${mostMessages(rows)}`);
        const last = await world.download(target);
        assert.notEqual(last.handle, first.handle, "the handle never changed");
        assert.ok(follower.refetches() >= 1, "the follower was never told to refetch");
        // A refetch costs the follower the rows. It must not come more often than
        // once for every THRESHOLD entries it was sent.
        const written = 60 * (2 * 4 + rows);
        assert.ok(follower.refetches() <= Math.ceil(written / THRESHOLD), `${follower.refetches()} refetches for ${written} entries`);
        assert.equal(follower.handles.size, follower.refetches() + 1, "a handle changed without a refetch");
        const held = world.held;
        assert.deepEqual(
          { shapes: held.shapes, liveQueries: held.liveQueries, storedLogs: held.storedLogs },
          target.route === "/v1/shape" ? { shapes: 1, liveQueries: 0, storedLogs: 1 } : { shapes: 0, liveQueries: 1, storedLogs: 1 }
        );
      } finally {
        await world.stop();
      }
    });
  }

  it("a live query on a join: updates alone start it over, and its follower stays right", async () => {
    const world = await Queue.start({ autoCompactThreshold: THRESHOLD, autoCompactKeepTail: KEEP_TAIL });
    try {
      const follower = world.follow(LIVE_JOIN);
      await world.converges(follower, LIVE_JOIN, "first sync");
      const first = await world.download(LIVE_JOIN);
      assert.equal(first.messages, STAYING);
      let longest = 0;
      for (let round = 1; round <= 80; round++) {
        await world.bump();
        await world.converges(follower, LIVE_JOIN, `round ${round}`);
        longest = Math.max(longest, (await world.download(LIVE_JOIN)).messages);
      }
      assert.ok(longest <= mostMessages(STAYING), `a new client read ${longest} messages, more than ${mostMessages(STAYING)}`);
      assert.notEqual((await world.download(LIVE_JOIN)).handle, first.handle, "the handle never changed");
      assert.ok(follower.refetches() >= 1);
      assert.equal(follower.handles.size, follower.refetches() + 1, "a handle changed without a refetch");
    } finally {
      await world.stop();
    }
  });

  it("updates alone never start a shape or a live query on one table over", async () => {
    const world = await Queue.start({ autoCompactThreshold: THRESHOLD, autoCompactKeepTail: KEEP_TAIL });
    try {
      const targets = [ALL_JOBS, LIVE_JOBS];
      const followers = targets.map((t) => world.follow(t));
      for (const [i, t] of targets.entries()) await world.converges(followers[i]!, t, "first sync");
      const first = await Promise.all(targets.map((t) => world.download(t)));
      for (let round = 1; round <= 120; round++) await world.bump();
      for (const [i, t] of targets.entries()) {
        await world.converges(followers[i]!, t, "after the updates");
        const last = await world.download(t);
        assert.equal(last.handle, first[i]!.handle, `${t.route} was started over`);
        assert.ok(last.messages <= mostMessages(STAYING), `${t.route}: ${last.messages} messages`);
        assert.equal(followers[i]!.refetches(), 0);
      }
    } finally {
      await world.stop();
    }
  });

  it("deletes are kept while they are fewer than the allowance", async () => {
    const world = await Queue.start({ autoCompactThreshold: THRESHOLD, autoCompactKeepTail: KEEP_TAIL });
    try {
      const first = await world.download(ALL_JOBS);
      // 40 rows come and go: 40 deletes are kept, fewer than the 60 allowed. The
      // updates make the log long enough to be compacted several times.
      for (let round = 1; round <= 10; round++) await world.comeAndGo(4);
      for (let round = 1; round <= 60; round++) await world.bump();
      const last = await world.download(ALL_JOBS);
      assert.equal(last.handle, first.handle, "the shape was started over");
      assert.ok(last.messages >= STAYING + 40, "the deletes were not kept");
    } finally {
      await world.stop();
    }
  });

  it("the newest entries, kept as written, do not count: a tail longer than the threshold starts nothing over", async () => {
    const world = await Queue.start({ autoCompactThreshold: THRESHOLD, autoCompactKeepTail: 500 });
    try {
      const first = await Promise.all([ALL_JOBS, LIVE_JOBS].map((t) => world.download(t)));
      for (let round = 1; round <= 150; round++) await world.bump();
      const last = await Promise.all([ALL_JOBS, LIVE_JOBS].map((t) => world.download(t)));
      assert.deepEqual(last.map((l) => l.handle), first.map((f) => f.handle));
    } finally {
      await world.stop();
    }
  });

  it("a threshold of 0 turns it off, as it does compaction", async () => {
    const world = await Queue.start({ autoCompactThreshold: 0 });
    try {
      const first = await Promise.all([ALL_JOBS, LIVE_JOBS].map((t) => world.download(t)));
      for (let round = 1; round <= 60; round++) await world.comeAndGo(4);
      const last = await Promise.all([ALL_JOBS, LIVE_JOBS].map((t) => world.download(t)));
      assert.deepEqual(last.map((l) => l.handle), first.map((f) => f.handle));
      assert.deepEqual(last.map((l) => l.messages), [STAYING + 480, STAYING + 480]);
    } finally {
      await world.stop();
    }
  });

  it("on disk: the storage of a shape that was started over is given back", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "deleted-rows-"));
    const store = new SqliteShapeLogStore(path.join(dir, "shapes.sqlite"));
    const world = await Queue.start({ autoCompactThreshold: THRESHOLD, autoCompactKeepTail: KEEP_TAIL, store });
    try {
      const first = await world.download(ALL_JOBS);
      for (let round = 1; round <= 60; round++) await world.comeAndGo(4);
      // No client asked again, so the shape is gone and so is everything stored for it.
      assert.deepEqual(world.held, { shapes: 0, liveQueries: 0, storedLogs: 0 });
      assert.equal(store.getEntryCount(first.handle), 0);
      const last = await world.download(ALL_JOBS);
      assert.notEqual(last.handle, first.handle);
      assert.equal(last.messages, STAYING);
    } finally {
      await world.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

// ---------------------------------------------------------------------------
// A purge
// ---------------------------------------------------------------------------

const PURGE = { keepTailCount: 0, purgeTombstones: true } as const;

describe("a purge never answers 409 with the handle the client holds (issue 157)", () => {
  const cases = {
    "a shape": { target: ALL_JOBS, purge: (w: Queue): unknown => w.server.shapeManager.compactAll(PURGE) },
    "a live query": { target: LIVE_JOBS, purge: (w: Queue): unknown => w.server.liveQueryManager.compactAll(PURGE) },
  };
  for (const [name, { target, purge }] of Object.entries(cases)) {
    it(`${name}: a new client reads it, a client behind the purge is sent to another handle, a follower stays right`, async () => {
      // Nothing is compacted or started over unless the test asks for it.
      const world = await Queue.start({ autoCompactThreshold: 0 });
      try {
        const follower = world.follow(target);
        await world.converges(follower, target, "first sync");
        const behind = await world.readFromStart(target, "before the purge");
        await world.comeAndGo(3);
        await world.bump();
        await world.converges(follower, target, "before the purge");
        purge(world);

        const fresh = await world.readFromStart(target, "a new client after the purge");
        world.matches(fresh.rows, target, "a new client after the purge");

        // The client behind the purge holds no deleted row here, but it could: the
        // deletes it has not read are gone. It asks twice, as a client retries.
        for (const attempt of ["first", "second"]) {
          const res = await world.request(target, { offset: behind.offset, handle: behind.handle });
          assert.equal(res.status, 409, `${attempt} request behind the purge`);
          assert.notEqual(res.headers.get("electric-handle"), behind.handle, `${attempt} 409 names the handle the client holds`);
        }
        // @electric-sql/client starts over with the handle it was told to drop still
        // in the request, and gives up if an answer carries it.
        const startingOver: Array<Record<string, string>> = [{ handle: behind.handle }, { handle: behind.handle, expired_handle: behind.handle }];
        for (const extra of startingOver) {
          const res = await world.request(target, { offset: "-1", ...extra });
          assert.notEqual(res.headers.get("electric-handle"), behind.handle, "an answer to a client that starts over names the old handle");
        }
        const again = await world.readFromStart(target, "the client behind the purge, starting over");
        assert.notEqual(again.handle, behind.handle);
        world.matches(again.rows, target, "the client behind the purge, starting over");

        await world.comeAndGo(2);
        await world.bump();
        await world.converges(follower, target, "after the purge");
        assert.ok(!follower.handles.has(behind.handle) || follower.handles.size > 1, "the follower still reads the purged log");
        const last = await world.readFromStart(target, "a new client at the end");
        world.matches(last.rows, target, "a new client at the end");
        assert.notEqual(last.handle, behind.handle);
      } finally {
        await world.stop();
      }
    });
  }

  it("a shape purged by an earlier version is dropped at the next start", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "purged-shape-"));
    const file = path.join(dir, "shapes.sqlite");
    let world = await Queue.start({ autoCompactThreshold: 0, store: new SqliteShapeLogStore(file) });
    try {
      const behind = await world.readFromStart(ALL_JOBS, "before the purge");
      await world.comeAndGo(3);
      await world.bump();
      // What `compactAll` did before: the log is purged and the shape lives on.
      const manager = world.server.shapeManager as unknown as { byHandle: Map<string, { compact(o: typeof PURGE): unknown }> };
      manager.byHandle.get(behind.handle)!.compact(PURGE);
      const stuck = await world.request(ALL_JOBS, { offset: behind.offset, handle: behind.handle });
      assert.equal(stuck.status, 409);
      assert.equal(stuck.headers.get("electric-handle"), behind.handle, "the stored state this test is about");

      const before = world;
      await world.stop();
      world = await Queue.start({ autoCompactThreshold: 0, store: new SqliteShapeLogStore(file), after: before });
      assert.deepEqual(world.held, { shapes: 0, liveQueries: 0, storedLogs: 0 });
      const res = await world.request(ALL_JOBS, { offset: behind.offset, handle: behind.handle });
      assert.equal(res.status, 409);
      assert.notEqual(res.headers.get("electric-handle"), behind.handle);
      const fresh = await world.readFromStart(ALL_JOBS, "a new client after the restart");
      assert.notEqual(fresh.handle, behind.handle);
      world.matches(fresh.rows, ALL_JOBS, "a new client after the restart");
    } finally {
      await world.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

// ---------------------------------------------------------------------------
// Compaction on disk
// ---------------------------------------------------------------------------

const itemKey = (id: number): string => `"public"."items"/"${id}"`;

function change(tx: number, op: number, operation: "insert" | "update" | "delete", id: number, value: RowData): StoredLogEntry {
  const offset = formatOffset(BigInt(tx), op);
  return {
    txOffset: BigInt(tx),
    opOffset: op,
    offset,
    key: itemKey(id),
    operation,
    message: { key: itemKey(id), value: { id: String(id), ...value }, headers: { operation, relation: ["public", "items"] }, offset },
  };
}

function initItems(store: ShapeLogStore, handle: string): void {
  store.initShape({
    handle,
    shapeKey: "public.items",
    definition: { schema: "public", table: "items", replica: "default" },
    schema: { id: { type: "int4" }, v: { type: "text" }, w: { type: "text" } },
    snapshotLsn: 10n,
    chunkBytesThreshold: 2000,
    latestOffset: "0_0",
    minValidOffset: "-1",
    createdAtMs: 1,
  });
}

function readLog(store: ShapeLogStore, handle: string): ShapeLogMessage[] {
  const messages: ShapeLogMessage[] = [];
  let cursor = "-1";
  for (let guard = 0; guard < 100_000; guard++) {
    const res = store.readChunk(handle, cursor, 1000);
    messages.push(...res.entries);
    if (!res.hasMore) return messages;
    cursor = res.nextOffset;
  }
  throw new Error("the log did not end");
}

/**
 * A log that needs every part of the fold: a row changed hundreds of times, rows whose
 * insert and delete lie far apart with every other row in between, rows deleted and
 * inserted again, updates that each carry one column, and entries that share an offset
 * with an entry of another row.
 */
function awkwardLog(): StoredLogEntry[][] {
  const batches: StoredLogEntry[][] = [];
  const snapshot: StoredLogEntry[] = [];
  for (let id = 0; id < 30; id++) snapshot.push(change(0, id, "insert", id, { v: `s${id}`, w: "w0" }));
  batches.push(snapshot);
  for (let tx = 1; tx <= 300; tx++) {
    const entries: StoredLogEntry[] = [];
    let op = 0;
    // Row 0 changes in every transaction.
    entries.push(change(tx, op++, "update", 0, tx % 2 ? { v: `v${tx}` } : { w: `w${tx}` }));
    // Rows 1000.. arrive one a transaction and leave 150 transactions later.
    if (tx <= 150) entries.push(change(tx, op++, "insert", 1000 + tx, { v: "in", w: "w" }));
    else entries.push(change(tx, op++, "delete", 1000 + tx - 150, { v: "in", w: "w" }));
    // Rows 1..9 leave and come back.
    if (tx % 40 === 5) entries.push(change(tx, op++, "delete", 1 + (tx % 9), { v: "gone", w: "w0" }));
    if (tx % 40 === 25) entries.push(change(tx, op++, "insert", 1 + ((tx - 20) % 9), { v: `back${tx}`, w: "w1" }));
    // Two rows at one offset: the last change of a row that is folded, and the only
    // entry of a row that is not, in both orders.
    if (tx === 50) {
      entries.push(change(tx, op, "update", 10, { v: "last" }));
      entries.push(change(tx, op++, "insert", 500, { v: "lone", w: "w" }));
    }
    if (tx === 51) {
      entries.push(change(tx, op, "insert", 501, { v: "lone", w: "w" }));
      entries.push(change(tx, op++, "update", 11, { v: "last" }));
    }
    batches.push(entries);
  }
  return batches;
}

describe("SQLite compaction folds one row key at a time, from disk", () => {
  for (const purgeTombstones of [false, true]) {
    for (const keepTailCount of [0, 37]) {
      it(`serves what the memory store serves (keep the newest ${keepTailCount}, ${purgeTombstones ? "drop" : "keep"} deletes)`, () => {
        const stores = { memory: new MemoryShapeLogStore(), sqlite: new SqliteShapeLogStore(":memory:") };
        const logs: Record<string, ShapeLogMessage[][]> = { memory: [], sqlite: [] };
        const batches = awkwardLog();
        for (const [name, store] of Object.entries(stores)) {
          initItems(store, "h");
          const append = (entries: StoredLogEntry[]): void => {
            const copy = entries.map((e) => ({ ...e, message: JSON.parse(JSON.stringify(e.message)) as ShapeLogMessage }));
            store.appendBatch("h", copy, [], copy[copy.length - 1]!.offset as ShapeLogOffset);
          };
          for (const batch of batches.slice(0, 200)) append(batch);
          const first = store.compact("h", { keepTailCount, purgeTombstones });
          logs[name]!.push(readLog(store, "h"));
          // Compacting what is compacted changes nothing.
          const again = store.compact("h", { keepTailCount, purgeTombstones });
          assert.equal(again.removedEntries, 0, `${name}: a second compaction removed entries`);
          assert.equal(again.remainingEntries, first.remainingEntries);
          logs[name]!.push(readLog(store, "h"));
          // The rest of the log, on top of a compacted head.
          for (const batch of batches.slice(200)) append(batch);
          store.compact("h", { keepTailCount, purgeTombstones });
          logs[name]!.push(readLog(store, "h"));
        }
        assert.deepEqual(logs.sqlite, logs.memory);
        const last = logs.sqlite![2]!;
        // 30 rows of the snapshot, 2 lone rows, and a delete for each of the 150 rows
        // that left unless deletes are dropped. A row whose newest entries are kept
        // as written can have one more entry before them. Nothing else is left of
        // more than 900 entries.
        const most = 32 + 2 * keepTailCount + (purgeTombstones ? 0 : 150);
        assert.ok(last.length <= most, `${last.length} entries are left, more than ${most}`);
        const db = (stores.sqlite as unknown as { db: { prepare(sql: string): { get(): { n: number } } } }).db;
        for (const table of ["shape_compact_out", "shape_compact_drop"]) {
          assert.equal(Number(db.prepare(`SELECT COUNT(*) AS n FROM ${table}`).get().n), 0, `${table} was not emptied`);
        }
      });
    }
  }

  // Bun has no flag that limits the heap.
  it("needs no memory in proportion to the log: 60,000 changed rows are folded in a 40 MB heap", { skip: "bun" in process.versions }, () => {
    const dir = mkdtempSync(path.join(tmpdir(), "compact-heap-"));
    const script = path.join(dir, "compact.ts");
    const root = path.resolve(import.meta.dirname, "..");
    writeFileSync(
      script,
      `
      import { SqliteShapeLogStore } from ${JSON.stringify(path.join(root, "src/storage/sqlite.ts"))};
      const ROWS = 60_000;
      const store = new SqliteShapeLogStore(${JSON.stringify(path.join(dir, "log.sqlite"))}, { cacheSizeMb: 8 });
      store.initShape({ handle: "h", shapeKey: "public.items", definition: { schema: "public", table: "items", replica: "default" },
        schema: { id: { type: "int4" }, v: { type: "text" } }, snapshotLsn: 10n, latestOffset: "0_0", minValidOffset: "-1", createdAtMs: 1 });
      const key = (id) => '"public"."items"/"' + id + '"';
      const entry = (tx, op, operation, id, v) => {
        const offset = tx + "_" + op;
        return { txOffset: BigInt(tx), opOffset: op, offset, key: key(id), operation,
          message: { key: key(id), value: { id: String(id), v }, headers: { operation, relation: ["public", "items"] }, offset } };
      };
      // Every row is inserted, and then every row is updated: when the log is read in
      // its own order, no row is complete until all of them have been started.
      for (const [tx, operation] of [[1, "insert"], [2, "update"]]) {
        for (let from = 0; from < ROWS; from += 2000) {
          const batch = [];
          for (let id = from; id < from + 2000; id++) batch.push(entry(tx, id, operation, id, operation + " " + "x".repeat(400)));
          store.appendBatch("h", batch, [], batch[batch.length - 1].offset);
        }
      }
      const stats = store.compact("h", { keepTailCount: 100 });
      const page = store.readChunk("h", "-1", 102).entries;
      console.log(JSON.stringify({ remaining: stats.remainingEntries, removed: stats.removedEntries,
        sample: [page[0], page[100], page[101]].map((m) => [m.value.id, m.headers.operation, m.value.v.slice(0, 6)]) }));
      `
    );
    try {
      const run = spawnSync(process.execPath, ["--max-old-space-size=40", script], { encoding: "utf8", timeout: 120_000 });
      assert.equal(run.status, 0, `the compaction ended with ${run.signal ?? run.status}:\n${run.stderr.slice(-600)}`);
      const out = JSON.parse(run.stdout.trim().split("\n").pop()!) as { remaining: number; removed: number; sample: unknown[] };
      // All but the last 100 rows are one entry now, an insert with the updated value,
      // where their update was. The last 100 keep their insert, and their updates are
      // the newest entries, kept as written.
      assert.equal(out.remaining, 60_000 + 100);
      assert.equal(out.removed, 60_000 - 100);
      assert.deepEqual(out.sample, [
        ["59900", "insert", "insert"],
        ["0", "insert", "update"],
        ["1", "insert", "update"],
      ]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

// ---------------------------------------------------------------------------
// The real server against Postgres
// ---------------------------------------------------------------------------

const pgOk = await probeLivePostgres();

describe("rows that come and go, against Postgres", { skip: !pgOk }, () => {
  const tag = `${Date.now().toString(36)}${process.pid}`;
  const jobs = `del_jobs_${tag}`;
  const owners = `del_owners_${tag}`;
  const slot = `del_slot_${tag}`;
  const pub = `del_pub_${tag}`;
  const LIMIT = 300;
  const ROWS = 20;
  let dir: string;
  let admin: PostgresWireClient;
  let server: ChildServer;

  const targets: Record<string, { route: string; params: Record<string, string>; passingOnly?: boolean }> = {
    "the shape on the table": { route: "/v1/shape", params: { table: jobs } },
    "the shape with a filter": { route: "/v1/shape", params: { table: jobs, where: "kind = 'passing'" }, passingOnly: true },
    "the live query on the table": { route: "/v1/query", params: { sql: `SELECT id, kind, n FROM ${jobs}` } },
    "the live query on a join": { route: "/v1/query", params: { sql: `SELECT j.id, j.kind, j.n, o.name FROM ${jobs} j JOIN ${owners} o ON o.id = j.owner` } },
  };

  /** A client's place in a log and the rows it holds, by the key the server gave them. */
  class Reader {
    handle: string | null = null;
    offset = "-1";
    refetches = 0;
    readonly rows = new Map<string, RowData>();
    readonly handles = new Set<string>();
    readonly name: string;
    constructor(name: string) {
      this.name = name;
    }

    /** Reads until the server says it is up to date. Returns the messages about rows. */
    async catchUp(): Promise<number> {
      const { route, params } = targets[this.name]!;
      let messages = 0;
      for (let request = 0; request < 10_000; request++) {
        const query = new URLSearchParams({ ...params, offset: this.offset });
        if (this.handle) query.set("handle", this.handle);
        let res: Response;
        try {
          res = await fetch(`${server.url}${route}?${query}`);
        } catch {
          // The server is restarting.
          await new Promise((r) => setTimeout(r, 100));
          continue;
        }
        if (res.status === 503) {
          await res.arrayBuffer();
          await new Promise((r) => setTimeout(r, 100));
          continue;
        }
        if (res.status === 409) {
          await res.arrayBuffer();
          this.handle = res.headers.get("electric-handle");
          this.offset = "-1";
          this.rows.clear();
          this.refetches++;
          messages = 0;
          continue;
        }
        assert.equal(res.status, 200, `${this.name}: ${await res.clone().text()}`);
        this.handle = res.headers.get("electric-handle");
        this.handles.add(this.handle!);
        this.offset = res.headers.get("electric-offset")!;
        for (const m of (await res.json()) as ShapeLogMessage[]) {
          if (!("key" in m)) continue;
          messages++;
          if (m.headers.operation === "delete") this.rows.delete(m.key);
          else this.rows.set(m.key, { ...this.rows.get(m.key), ...m.value });
        }
        if (res.headers.has("electric-up-to-date")) return messages;
      }
      assert.fail(`${this.name}: never up to date`);
    }

    /** id -> n of the rows held. A row held twice shows as a different size. */
    held(): string {
      return JSON.stringify([...this.rows.values()].map((r) => `${String(r.id)}:${String(r.n)}`).sort());
    }
  }

  const inPostgres = async (passingOnly = false): Promise<string> => {
    const [res] = await admin.query(`SELECT id, n FROM ${jobs} ${passingOnly ? "WHERE kind = 'passing'" : ""}`);
    return JSON.stringify(res!.rows.map((r) => `${String(r.id)}:${String(r.n)}`).sort());
  };
  const converges = async (reader: Reader, step: string): Promise<void> => {
    const want = await inPostgres(targets[reader.name]!.passingOnly);
    try {
      await waitUntil(step, async () => (await reader.catchUp(), reader.held() === want), 20_000, 50);
    } catch {
      assert.fail(`${step}: ${reader.name} does not match Postgres\nholds ${reader.held()}\nwants ${want}`);
    }
  };

  before(async () => {
    dir = mkdtempSync(path.join(tmpdir(), "electric-deleted-rows-pg-"));
    admin = await pgConnect(LIVE_PG_URL);
    await admin.query(`CREATE TABLE ${owners} (id int PRIMARY KEY, name text NOT NULL)`);
    await admin.query(`INSERT INTO ${owners} VALUES (1, 'ann')`);
    await admin.query(`CREATE TABLE ${jobs} (id int PRIMARY KEY, kind text NOT NULL, owner int NOT NULL, n int NOT NULL)`);
    await admin.query(`INSERT INTO ${jobs} SELECT g, 'staying', 1, 0 FROM generate_series(1, ${ROWS}) g`);
    server = new ChildServer({
      port: await freePort(),
      databaseUrl: LIVE_PG_URL,
      sqlitePath: path.join(dir, "shapes.sqlite"),
      slotName: slot,
      publicationName: pub,
      env: { ELECTRIC_AUTO_COMPACT_THRESHOLD: String(LIMIT) },
    });
    await server.start();
  });

  after(async () => {
    await server?.kill("SIGKILL").catch(() => {});
    if (admin) {
      await dropSlotAndPublication(admin, slot, pub);
      await admin.query(`DROP TABLE IF EXISTS ${jobs}`).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS ${owners}`).catch(() => {});
      await admin.close().catch(() => {});
    }
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  it("followers of two shapes and two live queries match Postgres through a restart, and a new client reads a bounded log", async (t) => {
    const followers = Object.keys(targets).map((name) => new Reader(name));
    for (const f of followers) await converges(f, "first sync");
    const longest: Record<string, number> = Object.fromEntries(followers.map((f) => [f.name, 0]));

    const ROUNDS = 30;
    let nextId = 1000;
    for (let round = 1; round <= ROUNDS; round++) {
      // 60 rows arrive, the rows that stay change, the 60 rows leave: three commits.
      await admin.query(`INSERT INTO ${jobs} SELECT g, 'passing', 1, 0 FROM generate_series(${nextId}, ${nextId + 59}) g`);
      await admin.query(`UPDATE ${jobs} SET n = n + 1 WHERE kind = 'staying'`);
      if (round % 5 === 0) for (const f of followers) await converges(f, `round ${round}, with the rows that pass`);
      await admin.query(`DELETE FROM ${jobs} WHERE id >= ${nextId}`);
      nextId += 60;
      if (round === ROUNDS / 2) {
        await server.kill("SIGTERM");
        await server.start();
      }
      for (const f of followers) await converges(f, `round ${round}`);
      for (const name of Object.keys(targets)) {
        longest[name] = Math.max(longest[name]!, await new Reader(name).catchUp());
      }
    }

    t.diagnostic(
      `${ROUNDS * 60} rows came and went; ` +
        followers.map((f) => `${f.name}: ${f.refetches} refetches, longest log ${longest[f.name]}`).join("; ")
    );
    for (const f of followers) {
      // The shapes keep their newest 500 entries as written, the live queries 60. On
      // top of that a compacted log may hold the rows and LIMIT more, and the next
      // compaction comes when it has doubled. Before, the two shapes and the join
      // ended at more than 3,600 messages and the live query at more than 1,800.
      const tail = targets[f.name]!.route === "/v1/shape" ? 500 : 60;
      const most = 2 * (ROWS + LIMIT + tail) + 140;
      assert.ok(longest[f.name]! <= most, `${f.name}: a new client read ${longest[f.name]} messages, more than ${most}`);
      assert.ok(f.refetches >= 1, `${f.name} was never started over`);
      // Each round sends a follower at most 140 entries.
      assert.ok(f.refetches <= Math.ceil((ROUNDS * 140) / LIMIT), `${f.name}: ${f.refetches} refetches`);
      assert.equal(f.handles.size, f.refetches + 1, `${f.name}: a handle changed without a refetch`);
    }
  });
});
