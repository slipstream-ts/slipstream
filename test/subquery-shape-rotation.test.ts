/**
 * The log of a shape with a subquery filter is never compacted, so it has to be bounded
 * another way (issue 153): once it holds more entries beyond the shape's rows than
 * max(autoCompactThreshold, rows), the shape is started over. Its log is dropped, its
 * followers get `409 must-refetch` once, and the next request builds a fresh snapshot
 * under a new handle.
 *
 * The first suite drives the engine in process with a table kept in memory. The second
 * runs the real server against Postgres, with writers, moves and a restart.
 */

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { Shape, ShapeStream } from "../src/client/shape-stream.ts";
import { startElectricServer, type RunningElectricServer } from "../src/http/server.ts";
import type { PostgresWireClient } from "../src/pg/wire.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { RelationInfo, RowData, ShapeLogMessage, WalChange } from "../src/types.ts";
import {
  ChildServer,
  ShapeFollower,
  diffRows,
  dropSlotAndPublication,
  freePort,
  pgConnect,
  pgRowsById,
  waitUntil,
} from "./fault/harness.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const text = (name: string, isKey = false) => ({
  name,
  typeOid: 25,
  typeName: "text",
  typeMod: -1,
  isKey,
  ...(isKey ? { pkIndex: 0, notNull: true } : {}),
});
const orgsRel: RelationInfo = {
  oid: 9001,
  schema: "public",
  table: "orgs",
  replicaIdentity: "f",
  columns: [text("id", true), text("active")],
};
const tenantsRel: RelationInfo = {
  oid: 9002,
  schema: "public",
  table: "tenants",
  replicaIdentity: "f",
  columns: [text("id", true), text("org"), text("active"), text("note")],
};
const itemsRel: RelationInfo = {
  oid: 9003,
  schema: "public",
  table: "items",
  replicaIdentity: "f",
  columns: [text("id", true), text("tenant"), text("n")],
};

const BY_TENANT = "tenant IN (SELECT id FROM tenants WHERE active = 't')";
const BY_ORG =
  "tenant IN (SELECT id FROM tenants WHERE active = 't' AND org IN (SELECT id FROM orgs WHERE active = 't'))";

type Table = "orgs" | "tenants" | "items";
interface WorldConfig {
  autoCompactThreshold?: number;
  autoCompactKeepTail?: number;
  sqlitePath?: string;
}

/** An in-process server over three tables kept in memory, written to as the WAL would. */
class World {
  server!: RunningElectricServer;
  lsn = 100n;
  readonly db: Record<Table, { rel: RelationInfo; rows: Map<string, RowData> }> = {
    orgs: { rel: orgsRel, rows: new Map() },
    tenants: { rel: tenantsRel, rows: new Map() },
    items: { rel: itemsRel, rows: new Map() },
  };
  private readonly clients: Array<{ shape: Shape; stream: ShapeStream }> = [];

  static async start(config: WorldConfig = {}): Promise<World> {
    const world = new World();
    world.seed("orgs", { id: "o1", active: "t" });
    for (const id of ["a", "b"]) world.seed("tenants", { id, org: "o1", active: "t", note: "" });
    for (let i = 1; i <= 10; i++) world.seed("items", { id: `i${i}`, tenant: i % 2 ? "a" : "b", n: "0" });
    await world.boot(config);
    return world;
  }

  private seed(table: Table, row: RowData): void {
    this.db[table].rows.set(String(row.id), row);
  }

  async boot(config: WorldConfig): Promise<void> {
    this.server = await startElectricServer({
      listenHttp: false,
      livePollTimeoutMs: 100,
      autoCompactThreshold: config.autoCompactThreshold,
      autoCompactKeepTail: config.autoCompactKeepTail,
      ...(config.sqlitePath ? { store: new SqliteShapeLogStore(config.sqlitePath) } : {}),
      snapshotProvider: {
        queryTableSnapshot: async (def) => {
          const entry = this.db[def.table as Table];
          return { relation: entry.rel, lsn: this.lsn, rows: [...entry.rows.values()].map((r) => ({ ...r })) };
        },
      },
    });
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
    await this.server.shapeManager.applyTransaction({
      xid: Number(this.lsn),
      lsn: this.lsn,
      commitTimestampUs: this.lsn * 1000n,
      changes,
    });
  }

  async insert(table: Table, row: RowData): Promise<void> {
    this.db[table].rows.set(String(row.id), row);
    await this.commit([{ kind: "insert", relation: this.db[table].rel, newRow: { ...row } }]);
  }

  async update(table: Table, id: string, patch: RowData): Promise<void> {
    const oldRow = this.db[table].rows.get(id)!;
    const newRow = { ...oldRow, ...patch };
    this.db[table].rows.set(id, newRow);
    await this.commit([
      {
        kind: "update",
        relation: this.db[table].rel,
        oldRow: { ...oldRow },
        keyRow: null,
        newRow: { ...newRow },
        unchangedToastColumns: new Set(),
      },
    ]);
  }

  async delete(table: Table, id: string): Promise<void> {
    const oldRow = this.db[table].rows.get(id)!;
    this.db[table].rows.delete(id);
    await this.commit([{ kind: "delete", relation: this.db[table].rel, oldRow: { ...oldRow }, keyRow: null }]);
  }

  /** The items a shape with `where` must hold, worked out from the tables. */
  expected(where: string): Map<string, RowData> {
    const activeOrgs = new Set([...this.db.orgs.rows.values()].filter((o) => o.active === "t").map((o) => o.id));
    const tenants = [...this.db.tenants.rows.values()].filter(
      (t) => t.active === "t" && (where !== BY_ORG || activeOrgs.has(t.org))
    );
    const ids = new Set(tenants.map((t) => t.id));
    return new Map([...this.db.items.rows].filter(([, row]) => ids.has(row.tenant)));
  }

  /** A client that follows the shape the way an application does. */
  follow(where: string): { shape: Shape; stream: ShapeStream; handles: Set<string>; refetches: () => number } {
    const stream = new ShapeStream({
      url: "http://localhost:3000/v1/shape",
      params: { table: "items", where },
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
    return { shape, stream, handles, refetches: () => refetches };
  }

  /** Waits until the client holds exactly the rows the tables say it must. */
  async converges(client: { shape: Shape }, where: string, step: string): Promise<void> {
    const mismatch = (): string => {
      const want = this.expected(where);
      const have = new Map(client.shape.currentRows.map((r) => [String(r.id), r]));
      for (const [id, row] of want) {
        const got = have.get(id);
        if (!got) return `missing ${id}`;
        if (got.n !== row.n || got.tenant !== row.tenant) return `${id} is ${JSON.stringify(got)}, want ${JSON.stringify(row)}`;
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
   * Reads the shape from the start, as a client that arrives new, and returns the
   * messages about rows and moves (the markers that end a snapshot are not counted).
   */
  async download(where: string): Promise<{ handle: string; messages: ShapeLogMessage[] }> {
    for (let attempt = 0; attempt < 5; attempt++) {
      const messages: ShapeLogMessage[] = [];
      let offset = "-1";
      let handle: string | null = null;
      let refetch = false;
      for (let page = 0; page < 10_000; page++) {
        const params = new URLSearchParams({ table: "items", where, offset });
        if (handle) params.set("handle", handle);
        const res = await this.server.handler(new Request(`http://localhost:3000/v1/shape?${params}`));
        if (res.status === 409) {
          refetch = true;
          break;
        }
        assert.equal(res.status, 200);
        handle = res.headers.get("electric-handle");
        offset = res.headers.get("electric-offset")!;
        const body = (await res.json()) as ShapeLogMessage[];
        messages.push(...body.filter((m) => !("control" in m.headers)));
        if (res.headers.has("electric-up-to-date")) return { handle: handle!, messages };
      }
      assert.ok(refetch, "the shape never reported up-to-date");
    }
    assert.fail("the shape was started over on every attempt to read it");
  }

  /** What the manager and the store still hold, to check that nothing is left behind. */
  get internals(): { instances: number; dependents: number; storedHandles: number } {
    const manager = this.server.shapeManager as unknown as {
      byHandle: Map<string, unknown>;
      dependentChildren: Map<string, Set<unknown>>;
      store: { listHandles(): string[] };
    };
    let dependents = 0;
    for (const set of manager.dependentChildren.values()) dependents += set.size;
    return {
      instances: manager.byHandle.size,
      dependents,
      storedHandles: manager.store.listHandles().filter((h) => !h.startsWith("lq-")).length,
    };
  }
}

describe("the log of a shape with a subquery filter is bounded by starting the shape over (issue 153)", () => {
  it("a busy shape is started over, its follower refetches and stays right, a new client reads a bounded log", async () => {
    const THRESHOLD = 40;
    const world = await World.start({ autoCompactThreshold: THRESHOLD });
    try {
      const client = world.follow(BY_TENANT);
      await client.shape.rows;
      await world.converges(client, BY_TENANT, "first sync");
      const firstHandle = client.stream.shapeHandle!;

      let longest = 0;
      for (let round = 1; round <= 400; round++) {
        await world.update("items", `i${1 + (round % 10)}`, { n: String(round) });
        if (round % 7 === 0) {
          await world.converges(client, BY_TENANT, `after ${round} updates`);
          longest = Math.max(longest, (await world.download(BY_TENANT)).messages.length);
        }
      }
      await world.converges(client, BY_TENANT, "after every update");

      // 10 rows, so the shape may gain 40 entries beyond them before it is started over.
      assert.ok(longest <= 10 + THRESHOLD + 7, `a new client read ${longest} messages`);
      assert.ok(client.handles.size >= 5, `the shape was started over only ${client.handles.size - 1} times in 400 updates`);
      assert.ok(client.refetches() >= client.handles.size - 1, "each time the follower was told to refetch");
      assert.ok(
        client.refetches() <= 400 / THRESHOLD,
        `the follower was told to refetch ${client.refetches()} times, more than once per ${THRESHOLD} updates`
      );

      // The first handle is gone for good: a request for it is sent to the current shape.
      const stale = await world.server.handler(
        new Request(
          `http://localhost:3000/v1/shape?${new URLSearchParams({ table: "items", where: BY_TENANT, offset: "0_0", handle: firstHandle })}`
        )
      );
      assert.equal(stale.status, 409);
      assert.equal(stale.headers.get("electric-handle"), client.stream.shapeHandle);

      // Nothing is kept for the shapes that were replaced: the shape and its subquery's shape.
      assert.deepEqual(world.internals, { instances: 2, dependents: 1, storedHandles: 2 });
    } finally {
      await world.stop();
    }
  });

  it("a shape that only gains rows is not started over, however long its log gets", async () => {
    const world = await World.start({ autoCompactThreshold: 40 });
    try {
      const client = world.follow(BY_TENANT);
      await client.shape.rows;
      for (let i = 11; i <= 400; i++) await world.insert("items", { id: `i${i}`, tenant: "a", n: "0" });
      await world.converges(client, BY_TENANT, "after 390 inserts");
      assert.equal(client.handles.size, 1, "there is nothing to gain from a fresh snapshot of the same rows");
      assert.equal(client.refetches(), 0);

      // Its allowance grew with it: 400 rows may be followed by 400 more entries.
      for (let round = 1; round <= 390; round++) await world.update("items", `i${round}`, { n: "1" });
      await world.converges(client, BY_TENANT, "after 390 updates");
      assert.equal(client.handles.size, 1);
      for (let round = 1; round <= 30; round++) await world.update("items", `i${round}`, { n: "2" });
      await world.converges(client, BY_TENANT, "after 420 updates");
      assert.equal(client.handles.size, 2, "more than twice its rows: started over");
    } finally {
      await world.stop();
    }
  });

  it("rows that were deleted count as history", async () => {
    const world = await World.start({ autoCompactThreshold: 40 });
    try {
      const client = world.follow(BY_TENANT);
      await client.shape.rows;
      // Each round leaves two entries and no row.
      for (let i = 11; i <= 40; i++) {
        await world.insert("items", { id: `i${i}`, tenant: "a", n: "0" });
        await world.delete("items", `i${i}`);
      }
      await world.converges(client, BY_TENANT, "after 30 inserts and deletes");
      assert.equal(client.handles.size, 2, "30 rounds left 60 entries and no row: started over once");
      const fresh = await world.download(BY_TENANT);
      assert.ok(fresh.messages.length <= 10 + 40, `a new client read ${fresh.messages.length} messages`);
    } finally {
      await world.stop();
    }
  });

  it("rows that leave by a move-out or by deletes are noticed, whenever the rows were last counted", async () => {
    for (const leave of ["a move-out", "deletes"] as const) {
      const world = await World.start({ autoCompactThreshold: 10 });
      try {
        for (let i = 11; i <= 210; i++) await world.insert("items", { id: `i${i}`, tenant: "b", n: "0" });
        const client = world.follow(BY_TENANT);
        await client.shape.rows;
        // The rows are counted here, and the allowance is as large as the shape.
        await world.update("items", "i11", { n: "1" });
        await world.converges(client, BY_TENANT, "after one update");
        assert.equal(client.handles.size, 1);
        if (leave === "a move-out") {
          // One entry for the 205 items of tenant b.
          await world.update("tenants", "b", { active: "f" });
        } else {
          for (let i = 11; i <= 160; i++) await world.delete("items", `i${i}`);
        }
        await world.converges(client, BY_TENANT, `after ${leave}`);
        assert.ok(client.handles.size >= 2, `${leave}: the shape was not started over`);
        const rows = world.expected(BY_TENANT).size;
        const fresh = await world.download(BY_TENANT);
        assert.ok(fresh.messages.length <= 2 * Math.max(rows, 10) + 10, `${leave}: a new client read ${fresh.messages.length} messages for ${rows} rows`);
      } finally {
        await world.stop();
      }
    }
  });

  it("moves count too: a shape whose own table is never written is started over", async () => {
    const world = await World.start({ autoCompactThreshold: 40 });
    try {
      const client = world.follow(BY_TENANT);
      await client.shape.rows;
      // Tenant b switches off and on: a move-out event, then its five items move in again.
      for (let round = 1; round <= 30; round++) {
        await world.update("tenants", "b", { active: round % 2 ? "f" : "t" });
        await world.converges(client, BY_TENANT, `after ${round} switches`);
      }
      assert.ok(client.handles.size >= 2, "the shape was never started over");
      const fresh = await world.download(BY_TENANT);
      assert.ok(fresh.messages.length <= 10 + 40 + 7, `a new client read ${fresh.messages.length} messages`);
      assert.deepEqual(world.internals, { instances: 2, dependents: 1, storedHandles: 2 });
    } finally {
      await world.stop();
    }
  });

  it("a shape that other shapes filter by takes them with it", async () => {
    const world = await World.start({ autoCompactThreshold: 40 });
    try {
      // items by tenant, tenants by org: the tenants shape has a subquery filter itself.
      const client = world.follow(BY_ORG);
      await client.shape.rows;
      await world.converges(client, BY_ORG, "first sync");
      for (let round = 1; round <= 120; round++) {
        // Changes the tenants shape's log, not the rows of the items shape.
        await world.update("tenants", round % 2 ? "a" : "b", { note: String(round) });
        if (round % 10 === 0) {
          await world.update("items", "i1", { n: String(round) });
          await world.converges(client, BY_ORG, `after ${round} tenant updates`);
        }
      }
      assert.ok(client.handles.size >= 2, "the items shape was never started over with the tenants shape");

      // The new shapes are wired to each other: a move-out and a move-in still arrive.
      await world.update("orgs", "o1", { active: "f" });
      await world.converges(client, BY_ORG, "the org switched off");
      assert.equal(client.shape.currentRows.length, 0);
      await world.update("orgs", "o1", { active: "t" });
      await world.converges(client, BY_ORG, "the org switched on again");
      assert.equal(client.shape.currentRows.length, 10);
      // items, tenants and orgs shapes, and nothing of the ones they replaced.
      assert.deepEqual(world.internals, { instances: 3, dependents: 2, storedHandles: 3 });
    } finally {
      await world.stop();
    }
  });

  it("a threshold of 0 turns it off, as it does compaction", async () => {
    const world = await World.start({ autoCompactThreshold: 0 });
    try {
      const client = world.follow(BY_TENANT);
      await client.shape.rows;
      for (let round = 1; round <= 300; round++) await world.update("items", "i1", { n: String(round) });
      await world.converges(client, BY_TENANT, "after 300 updates");
      assert.equal(client.handles.size, 1);
      assert.equal((await world.download(BY_TENANT)).messages.length, 10 + 300);
    } finally {
      await world.stop();
    }
  });

  it("a plain shape is compacted as before and keeps its handle", async () => {
    const world = await World.start({ autoCompactThreshold: 40, autoCompactKeepTail: 5 });
    try {
      const plain = "tenant = 'a'";
      const first = await world.download(plain);
      for (let round = 1; round <= 300; round++) await world.update("items", "i1", { n: String(round) });
      const later = await world.download(plain);
      assert.equal(later.handle, first.handle);
      assert.ok(later.messages.length < 300, `a new client read ${later.messages.length} messages`);
    } finally {
      await world.stop();
    }
  });

  it("on disk: the old log is deleted, and a shape found over its allowance after a restart is started over", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "electric-rotation-"));
    const sqlitePath = path.join(dir, "shapes.sqlite");
    const logEntries = (): number => {
      const probe = new SqliteShapeLogStore(sqlitePath);
      try {
        return probe
          .listHandles()
          .filter((h) => !h.startsWith("lq-"))
          .reduce((sum, h) => sum + probe.getEntryCount(h), 0);
      } finally {
        probe.close();
      }
    };
    // Without a limit, 300 updates stay in the file.
    let world = await World.start({ autoCompactThreshold: 0, sqlitePath });
    try {
      const before = await world.download(BY_TENANT);
      for (let round = 1; round <= 300; round++) await world.update("items", "i1", { n: String(round) });
      assert.equal((await world.download(BY_TENANT)).handle, before.handle);
      await world.stop();
      assert.ok(logEntries() >= 300, `the file holds ${logEntries()} log entries`);

      // The same file under a limit: the first write finds the shape over it.
      const db = world.db;
      const lsn = world.lsn;
      world = new World();
      Object.assign(world.db, db);
      world.lsn = lsn;
      await world.boot({ autoCompactThreshold: 40, sqlitePath });
      const rehydrated = await world.download(BY_TENANT);
      assert.equal(rehydrated.handle, before.handle, "the restart alone keeps the shape and its handle");
      await world.update("items", "i2", { n: "1" });
      const fresh = await world.download(BY_TENANT);
      assert.notEqual(fresh.handle, before.handle);
      assert.equal(fresh.messages.length, 10);
      await world.stop();
      // The subquery's shape (two tenants) and the new items shape (ten items), with their markers.
      assert.ok(logEntries() <= 14, `the file still holds ${logEntries()} log entries`);
    } finally {
      await world.stop().catch(() => {});
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

const pgOk = await probeLivePostgres();

describe("subquery shapes started over under load (live Postgres)", { skip: !pgOk }, () => {
  const tag = `${Date.now().toString(36)}${process.pid}`;
  const items = `rot_items_${tag}`;
  const tenants = `rot_tenants_${tag}`;
  const slot = `rot_slot_${tag}`;
  const pub = `rot_pub_${tag}`;
  const where = `tenant IN (SELECT id FROM ${tenants} WHERE active)`;
  const ROWS = 200;
  const THRESHOLD = 300;
  let dir: string;
  let admin: PostgresWireClient;
  let server: ChildServer;

  const expected = async () => {
    const all = await pgRowsById(admin, items);
    const res = await admin.query(`SELECT id::text FROM ${tenants} WHERE active`);
    const active = new Set(res[0]!.rows.map((r) => r.id));
    return new Map([...all].filter(([, row]) => active.has(row.tenant ?? null)));
  };
  const converges = async (follower: ShapeFollower, step: string) => {
    let diff = "";
    try {
      await waitUntil(step, async () => (diff = diffRows(await expected(), follower.snapshotById())) === "", 20_000, 50);
    } catch {
      assert.fail(`${step}: the client does not match Postgres\n${diff}\nstats ${JSON.stringify(follower.stats)}`);
    }
  };
  /** Messages a client that arrives new has to read before it is up to date. */
  const newClientMessages = async (): Promise<number> => {
    for (let attempt = 0; attempt < 10; attempt++) {
      let offset = "-1";
      let handle: string | null = null;
      let count = 0;
      let done = false;
      for (let page = 0; page < 1000 && !done; page++) {
        const params = new URLSearchParams({ table: items, where, offset });
        if (handle) params.set("handle", handle);
        const res = await fetch(`${server.url}/v1/shape?${params}`);
        if (res.status === 409) break;
        assert.equal(res.status, 200, await res.clone().text());
        handle = res.headers.get("electric-handle");
        offset = res.headers.get("electric-offset")!;
        count += ((await res.json()) as unknown[]).length;
        done = res.headers.has("electric-up-to-date");
      }
      if (done) return count;
    }
    assert.fail("a new client was told to refetch ten times in a row");
  };

  before(async () => {
    dir = mkdtempSync(path.join(tmpdir(), "electric-rotation-pg-"));
    admin = await pgConnect(LIVE_PG_URL);
    await admin.query(`CREATE TABLE ${tenants} (id int PRIMARY KEY, active boolean NOT NULL)`);
    await admin.query(`INSERT INTO ${tenants} SELECT g, true FROM generate_series(0, 3) g`);
    await admin.query(`CREATE TABLE ${items} (id int PRIMARY KEY, tenant int NOT NULL, val text)`);
    await admin.query(`INSERT INTO ${items} SELECT g, g % 4, 'seed' FROM generate_series(1, ${ROWS}) g`);
    server = new ChildServer({
      port: await freePort(),
      databaseUrl: LIVE_PG_URL,
      sqlitePath: path.join(dir, "shapes.sqlite"),
      slotName: slot,
      publicationName: pub,
      env: { ELECTRIC_AUTO_COMPACT_THRESHOLD: String(THRESHOLD) },
    });
    await server.start();
  });

  after(async () => {
    await server?.kill("SIGKILL").catch(() => {});
    if (admin) {
      await dropSlotAndPublication(admin, slot, pub);
      await admin.query(`DROP TABLE IF EXISTS ${items}`).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS ${tenants}`).catch(() => {});
      await admin.close().catch(() => {});
    }
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  it("followers match Postgres through updates, moves and a restart, and a new client reads a bounded log", async (t) => {
    const followers = [0, 1, 2].map(() => new ShapeFollower(server.url, items, { where }).start());
    t.after(() => Promise.all(followers.map((f) => f.stop())));
    for (const f of followers) await waitUntil("initial sync", () => f.lastUpToDateAt > 0, 20_000);
    for (const f of followers) await converges(f, "initial sync");

    let written = 0;
    let longest = 0;
    const round = async (n: number): Promise<void> => {
      // Single-row commits, a commit over many rows, and tenants switching off and on.
      for (let i = 0; i < 40; i++) {
        await admin.query(`UPDATE ${items} SET val = 'r${n}-${i}' WHERE id = ${1 + ((n * 37 + i * 11) % ROWS)}`);
        written++;
      }
      await admin.query(`UPDATE ${items} SET val = 'bulk${n}' WHERE id % 3 = ${n % 3}`);
      written += Math.ceil(ROWS / 3);
      await admin.query(`UPDATE ${tenants} SET active = NOT active WHERE id = ${n % 4}`);
      if (n % 3 === 0) await admin.query(`INSERT INTO ${items} VALUES (${1000 + n}, ${n % 4}, 'new')`);
      if (n % 5 === 0) await admin.query(`DELETE FROM ${items} WHERE id = ${1000 + n - 5}`);
      for (const f of followers) await converges(f, `round ${n}`);
      longest = Math.max(longest, await newClientMessages());
    };

    for (let n = 1; n <= 12; n++) await round(n);
    await server.kill("SIGTERM");
    await admin.query(`UPDATE ${items} SET val = 'while down'`);
    await server.start();
    for (const f of followers) await converges(f, "changes made while the server was down");
    for (let n = 13; n <= 24; n++) await round(n);
    await admin.query(`UPDATE ${tenants} SET active = true`);
    for (const f of followers) await converges(f, "every tenant active");

    const refetches = followers.map((f) => f.stats.mustRefetch);
    t.diagnostic(`${written} row changes, refetches per follower ${refetches}, longest log read by a new client ${longest}`);
    assert.ok(written > 8 * THRESHOLD, `only ${written} row changes were written`);
    assert.ok(Math.min(...refetches) >= 3, `the shape was started over fewer than 3 times: refetches ${refetches}`);
    // A follower is told to refetch at most once per THRESHOLD entries it was sent.
    assert.ok(Math.max(...refetches) <= written / THRESHOLD + 2, `refetches ${refetches} for ${written} row changes`);
    // Rows, the allowance, and the one commit that crossed it (a bulk update or a move-in).
    assert.ok(longest <= ROWS + 20 + THRESHOLD + ROWS, `a new client read ${longest} messages`);
    for (const f of followers) {
      assert.equal(f.stats.silentHandleChanges, 0, "a handle changed without a 409");
      // The server answers 503 while it shuts down for the restart; nothing else may fail.
      assert.deepEqual(Object.keys(f.stats.httpErrors).filter((status) => status !== "503"), []);
    }
  });
});
