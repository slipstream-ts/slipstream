/**
 * Regression tests for shape TTL / LRU eviction (`shapeTtlMs`, `maxShapes`).
 *
 * Every test here failed before the fix that ships in the same commit.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import type { PublicationManager } from "../src/pg/publication-manager.ts";
import { createDashboard } from "../src/http/dashboard.ts";
import { startElectricServer } from "../src/http/server.ts";
import type { ShapeLogStore } from "../src/storage/interface.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type {
  RelationInfo,
  RowData,
  ShapeDefinition,
  SnapshotProvider,
} from "../src/types.ts";

function textCol(name: string, pkIndex?: number) {
  return {
    name,
    typeOid: 25,
    typeName: "text",
    typeMod: -1,
    isKey: pkIndex !== undefined,
    ...(pkIndex !== undefined ? { pkIndex, notNull: true } : {}),
  };
}

const usersRel: RelationInfo = {
  oid: 9301,
  schema: "public",
  table: "users",
  replicaIdentity: "f",
  columns: [textCol("id", 0), textCol("active")],
};

const tasksRel: RelationInfo = {
  oid: 9302,
  schema: "public",
  table: "tasks",
  replicaIdentity: "f",
  columns: [textCol("id", 0), textCol("user_id")],
};

const notesRel: RelationInfo = {
  oid: 9303,
  schema: "public",
  table: "notes",
  replicaIdentity: "f",
  columns: [textCol("id", 0), textCol("tenant")],
};

interface FakeDb {
  tables: Record<string, { rel: RelationInfo; rows: RowData[] }>;
  /** Table name -> promise the snapshot of that table waits for. */
  gates: Map<string, Promise<void>>;
  snapshotCount: number;
}

function createFakeDb(): FakeDb {
  return {
    tables: {
      users: {
        rel: usersRel,
        rows: [
          { id: "u1", active: "true" },
          { id: "u2", active: "false" },
        ],
      },
      tasks: {
        rel: tasksRel,
        rows: [
          { id: "t1", user_id: "u1" },
          { id: "t2", user_id: "u2" },
        ],
      },
      notes: {
        rel: notesRel,
        rows: [
          { id: "n1", tenant: "a" },
          { id: "n2", tenant: "b" },
          { id: "n3", tenant: "c" },
        ],
      },
    },
    gates: new Map(),
    snapshotCount: 0,
  };
}

function fakeProvider(db: FakeDb): SnapshotProvider {
  return {
    async queryTableSnapshot(def) {
      db.snapshotCount++;
      const gate = db.gates.get(def.table);
      if (gate) await gate;
      const entry = db.tables[def.table]!;
      return {
        relation: entry.rel,
        lsn: 10n,
        rows: entry.rows.map((r) => ({ ...r })),
      };
    },
  };
}

function createManager(opts: {
  shapeTtlMs?: number;
  maxShapes?: number;
  maxShapesGraceMs?: number;
  store?: ShapeLogStore;
  db?: FakeDb;
}) {
  const db = opts.db ?? createFakeDb();
  const store = opts.store ?? new MemoryShapeLogStore();
  const manager = new ShapeManager({
    store,
    shapeTtlMs: opts.shapeTtlMs,
    maxShapes: opts.maxShapes,
    // Off unless a test asks for it, so that each test isolates one eviction rule.
    maxShapesGraceMs: opts.maxShapesGraceMs ?? 0,
    snapshotProvider: fakeProvider(db),
  });
  return { manager, store, db };
}

const notesDef = (tenant: string): ShapeDefinition => ({
  schema: "public",
  table: "notes",
  replica: "default",
  where: `tenant = '${tenant}'`,
});

const tasksOfActiveUsersDef: ShapeDefinition = {
  schema: "public",
  table: "tasks",
  replica: "default",
  where: "user_id IN (SELECT id FROM users WHERE active = 'true')",
};

function isLive(manager: ShapeManager, handle: string): boolean {
  // Read the private map so that the check itself does not count as a use of the shape.
  const inst = (
    manager as unknown as { byHandle: Map<string, { isInvalidated: boolean }> }
  ).byHandle.get(handle);
  return Boolean(inst && !inst.isInvalidated);
}

function handlesForTable(store: ShapeLogStore, table: string): string[] {
  return store
    .listHandles()
    .filter((h) => store.getShapeMeta(h)?.definition.table === table);
}

describe("Shape eviction: sweep timer lifecycle", () => {
  it("stops the TTL sweep timer when a listening server is stopped", async () => {
    const db = createFakeDb();
    const server = await startElectricServer({
      port: 0,
      store: new MemoryShapeLogStore(),
      snapshotProvider: fakeProvider(db),
      shapeTtlMs: 4000, // sweeps every 1000 ms
    });

    let sweeps = 0;
    const original = server.shapeManager.evictStaleShapes.bind(server.shapeManager);
    server.shapeManager.evictStaleShapes = (nowMs?: number) => {
      sweeps++;
      return original(nowMs);
    };

    await server.stop();
    await new Promise((r) => setTimeout(r, 1300));
    assert.equal(sweeps, 0, "the sweep timer must not fire after stop()");
  });

  it("does not let a failing sweep escape the timer as an uncaught exception", async () => {
    const db = createFakeDb();
    const server = await startElectricServer({
      listenHttp: false,
      store: new MemoryShapeLogStore(),
      snapshotProvider: fakeProvider(db),
      shapeTtlMs: 4000, // sweeps every 1000 ms
    });

    const uncaught: unknown[] = [];
    const onUncaught = (err: unknown) => uncaught.push(err);
    process.on("uncaughtException", onUncaught);
    try {
      server.shapeManager.evictStaleShapes = () => {
        throw new Error("disk I/O error");
      };
      await new Promise((r) => setTimeout(r, 1300));
      assert.deepEqual(uncaught, []);
    } finally {
      process.off("uncaughtException", onUncaught);
      await server.stop();
    }
  });
});

describe("Shape eviction: maxShapes without a TTL", () => {
  // Found by Codex on PR #40: the grace window can leave the cache over `maxShapes`, and
  // with no TTL there was no sweep timer, so the excess stayed until the next shape was
  // created.
  it("sweeps the excess once the grace window has passed, without a new shape being created", async () => {
    const db = createFakeDb();
    const server = await startElectricServer({
      listenHttp: false,
      store: new MemoryShapeLogStore(),
      snapshotProvider: fakeProvider(db),
      maxShapes: 1,
      maxShapesGraceMs: 100,
    });
    try {
      const first = await server.shapeManager.getOrCreateShape({
        schema: "public",
        table: "notes",
        where: "tenant = 'a'",
        replica: "full",
      });
      const second = await server.shapeManager.getOrCreateShape({
        schema: "public",
        table: "notes",
        where: "tenant = 'b'",
        replica: "full",
      });
      assert.equal(first.isInvalidated, false, "both shapes are within the grace window");
      assert.equal(second.isInvalidated, false);

      // Both clients go away. Nothing else is created.
      await new Promise((r) => setTimeout(r, 1500));

      assert.equal(first.isInvalidated, true, "the older shape is evicted by the sweep");
      assert.equal(second.isInvalidated, false, "the cap still keeps the newest shape");
    } finally {
      await server.stop();
    }
  });
});

describe("Shape eviction: never evicts what is still in use", () => {
  it("does not evict the shape it has just created when every older shape is pinned", async () => {
    const { manager } = createManager({ maxShapes: 1 });

    const outer = await manager.getOrCreateShape(tasksOfActiveUsersDef);

    assert.equal(outer.isInvalidated, false, "the new shape must be usable");
    assert.ok(isLive(manager, outer.handle));
    assert.deepEqual(
      outer.readAfter("-1", 50)!.entries.map((e) => e.value.id),
      ["t1"]
    );
  });

  it("serves a new subquery shape over HTTP when maxShapes is smaller than its dependency chain", async () => {
    const db = createFakeDb();
    const server = await startElectricServer({
      listenHttp: false,
      store: new MemoryShapeLogStore(),
      snapshotProvider: fakeProvider(db),
      maxShapes: 1,
    });
    try {
      const url = new URL("http://localhost:3000/v1/shape");
      url.searchParams.set("table", "tasks");
      url.searchParams.set("where", tasksOfActiveUsersDef.where!);
      url.searchParams.set("offset", "-1");
      const res = await server.handler(new Request(url));
      assert.equal(res.status, 200);
      const body = (await res.json()) as Array<{ value?: { id: string } }>;
      assert.deepEqual(
        body.filter((m) => m.value).map((m) => m.value!.id),
        ["t1"]
      );
    } finally {
      await server.stop();
    }
  });

  it("keeps a subquery dependency alive while the shape that needs it is still taking its snapshot", async () => {
    const db = createFakeDb();
    let releaseTasks!: () => void;
    db.gates.set("tasks", new Promise<void>((r) => (releaseTasks = r)));
    // SQLite is the production store. (The in-memory store throws on a deleted handle, so
    // there the same race fails the request instead of leaving a shape that never updates.)
    const { manager, store } = createManager({
      maxShapes: 2,
      db,
      store: new SqliteShapeLogStore(":memory:"),
    });

    await manager.getOrCreateShape(notesDef("a"));

    // The dependency shape on `users` is created first; the `tasks` snapshot then blocks.
    const outerPromise = manager.getOrCreateShape(tasksOfActiveUsersDef);
    const deadline = Date.now() + 2000;
    while (handlesForTable(store, "users").length === 0) {
      assert.ok(Date.now() < deadline, "dependency shape was never created");
      await new Promise((r) => setTimeout(r, 5));
    }
    const [depHandle] = handlesForTable(store, "users");

    // Two more shapes push the cache over `maxShapes` twice while the snapshot is running.
    await manager.getOrCreateShape(notesDef("b"));
    await manager.getOrCreateShape(notesDef("c"));

    releaseTasks();
    const outer = await outerPromise;

    assert.ok(
      isLive(manager, depHandle!),
      "the dependency shape was evicted underneath the shape being created"
    );

    // The outer shape must still follow its dependency: activating u2 moves t2 in.
    db.tables.users!.rows[1]!.active = "true";
    await manager.applyTransaction({
      xid: 90,
      lsn: 20n,
      commitTimestampUs: 1000n,
      changes: [
        {
          kind: "update",
          relation: usersRel,
          oldRow: { id: "u2", active: "false" },
          keyRow: null,
          newRow: { id: "u2", active: "true" },
          unchangedToastColumns: new Set(),
        },
      ],
    });
    assert.equal(outer.isInvalidated, false);
    const ids = new Set(
      outer.readAfter("-1", 50)!.entries.map((e) => e.value.id)
    );
    assert.ok(ids.has("t2"), "the move-in for t2 never reached the outer shape");
  });

  it("does not TTL-evict a shape that a live request is waiting on", async () => {
    const { manager } = createManager({ shapeTtlMs: 60_000 });
    const watched = await manager.getOrCreateShape(notesDef("a"));
    const idle = await manager.getOrCreateShape(notesDef("b"));

    const abort = new AbortController();
    const wait = watched.waitForChanges(watched.currentOffset, 30_000, abort.signal);

    const t0 = Date.now();
    manager.touchShape(watched.handle, t0 - 120_000);
    manager.touchShape(idle.handle, t0 - 120_000);

    assert.deepEqual(manager.evictStaleShapes(t0), [idle.handle]);
    assert.equal(watched.isInvalidated, false);

    // The connection counted as use up to this sweep, so the shape is not dropped the
    // instant the request ends and before the client has had a chance to reconnect.
    abort.abort();
    assert.equal(await wait, "aborted");
    assert.deepEqual(manager.evictStaleShapes(t0 + 1000), []);
    assert.deepEqual(manager.evictStaleShapes(t0 + 61_000), [watched.handle]);
  });

  it("counts a live request as a use of the shape until the request ends", async () => {
    const { manager } = createManager({ shapeTtlMs: 60_000 });
    const shape = await manager.getOrCreateShape(notesDef("a"));

    // A long-poll that arrived two minutes ago and has only just returned.
    const abort = new AbortController();
    const wait = shape.waitForChanges(shape.currentOffset, 30_000, abort.signal);
    manager.touchShape(shape.handle, Date.now() - 120_000);
    abort.abort();
    assert.equal(await wait, "aborted");

    // The client is about to reconnect; the shape must not look two minutes idle.
    assert.deepEqual(manager.evictStaleShapes(), []);
    assert.equal(shape.isInvalidated, false);
  });

  it("does not LRU-evict shapes that live requests are waiting on", async () => {
    const { manager } = createManager({ maxShapes: 2 });
    const a = await manager.getOrCreateShape(notesDef("a"));
    const b = await manager.getOrCreateShape(notesDef("b"));

    const abort = new AbortController();
    const waits = [
      a.waitForChanges(a.currentOffset, 30_000, abort.signal),
      b.waitForChanges(b.currentOffset, 30_000, abort.signal),
    ];
    // Both long-polls arrived a minute ago and are still parked.
    manager.touchShape(a.handle, Date.now() - 60_000);
    manager.touchShape(b.handle, Date.now() - 60_000);

    const c = await manager.getOrCreateShape(notesDef("c"));
    assert.equal(a.isInvalidated, false, "a has a live request");
    assert.equal(b.isInvalidated, false, "b has a live request");
    assert.equal(c.isInvalidated, false, "c was just created");

    // Once the requests are gone the cap is enforced again. `a` and `b` were in use until
    // a moment ago, so the least recently used shape is now `c`.
    abort.abort();
    await Promise.all(waits);
    assert.deepEqual(manager.evictStaleShapes(Date.now() + 60_000), [c.handle]);
    assert.equal(a.isInvalidated, false);
    assert.equal(b.isInvalidated, false);
  });

  it("answers 409, not 500, when a shape is evicted before the request that created it has read it", async () => {
    const db = createFakeDb();
    const server = await startElectricServer({
      listenHttp: false,
      store: new MemoryShapeLogStore(),
      snapshotProvider: fakeProvider(db),
      shapeTtlMs: 60_000,
    });
    try {
      // Evict the new shape in the gap between its creation and the handler's first read.
      const manager = server.shapeManager;
      const getOrCreate = manager.getOrCreateShape.bind(manager);
      let evictedHandle: string | null = null;
      manager.getOrCreateShape = async (def) => {
        const shape = await getOrCreate(def);
        if (!evictedHandle) {
          manager.touchShape(shape.handle, Date.now() - 120_000);
          assert.deepEqual(manager.evictStaleShapes(), [shape.handle]);
          evictedHandle = shape.handle;
        }
        return shape;
      };

      const url = new URL("http://localhost:3000/v1/shape");
      url.searchParams.set("table", "notes");
      url.searchParams.set("offset", "-1");
      const res = await server.handler(new Request(url));

      assert.equal(res.status, 409);
      const replacement = res.headers.get("electric-handle");
      assert.ok(replacement && replacement !== evictedHandle);
      assert.ok(isLive(manager, replacement));
    } finally {
      await server.stop();
    }
  });

  it("does not LRU-evict a shape that was used a moment ago", async () => {
    const { manager } = createManager({ maxShapes: 1, maxShapesGraceMs: 5000 });
    const a = await manager.getOrCreateShape(notesDef("a"));
    const b = await manager.getOrCreateShape(notesDef("b"));

    // The client of `a` is between two requests; evicting `a` now would only make it
    // re-create the shape and evict `b` in turn.
    assert.equal(a.isInvalidated, false);
    assert.equal(b.isInvalidated, false);

    // Once `a` has sat unused for longer than the grace window the cap applies.
    manager.touchShape(b.handle, Date.now() + 6000);
    assert.deepEqual(manager.evictStaleShapes(Date.now() + 6000), [a.handle]);
    assert.equal(b.isInvalidated, false);
  });

  it("does not thrash when more shapes are being watched than maxShapes allows", async () => {
    const db = createFakeDb();
    const server = await startElectricServer({
      listenHttp: false,
      store: new MemoryShapeLogStore(),
      snapshotProvider: fakeProvider(db),
      maxShapes: 2,
      livePollTimeoutMs: 20_000,
    });

    let stopped = false;
    let refetches = 0;
    let requests = 0;
    const stopSignal = new AbortController();
    // A minimal client: initial sync, then long-poll; on 409 start over with the new handle.
    const runClient = async (tenant: string) => {
      let handle: string | null = null;
      let offset = "-1";
      while (!stopped) {
        // In-process requests never yield to the timer below while they keep getting 409.
        if (++requests > 300) break;
        const url = new URL("http://localhost:3000/v1/shape");
        url.searchParams.set("table", "notes");
        url.searchParams.set("where", `tenant = '${tenant}'`);
        url.searchParams.set("offset", offset);
        if (handle) url.searchParams.set("handle", handle);
        if (offset !== "-1") url.searchParams.set("live", "true");
        const res = await server.handler(
          new Request(url, { signal: stopSignal.signal })
        );
        await res.text();
        if (res.status === 409) {
          refetches++;
          handle = res.headers.get("electric-handle");
          offset = "-1";
          continue;
        }
        if (res.status !== 200) continue;
        handle = res.headers.get("electric-handle");
        offset = res.headers.get("electric-offset")!;
      }
    };

    try {
      const clients = ["a", "b", "c"].map(runClient);
      await new Promise((r) => setTimeout(r, 300));
      stopped = true;
      stopSignal.abort();
      await Promise.all(clients);

      // Three idle clients on three shapes need one snapshot each, whatever the cap is.
      assert.equal(
        db.snapshotCount,
        3,
        `${db.snapshotCount} snapshots and ${refetches} must-refetch responses for 3 idle clients`
      );
      assert.equal(refetches, 0);
    } finally {
      stopped = true;
      stopSignal.abort();
      await server.stop();
    }
  });
});

describe("Shape eviction: bookkeeping", () => {
  it("evicts a subquery dependency once the shapes that needed it are gone", async () => {
    const { manager, store } = createManager({ shapeTtlMs: 60_000 });
    const outer = await manager.getOrCreateShape(tasksOfActiveUsersDef);
    const [depHandle] = handlesForTable(store, "users");
    assert.ok(depHandle);

    const t0 = Date.now();
    manager.touchShape(depHandle, t0 - 120_000);
    manager.touchShape(outer.handle, t0 - 120_000);

    assert.deepEqual(manager.evictStaleShapes(t0), [outer.handle]);
    assert.deepEqual(
      manager.evictStaleShapes(t0),
      [depHandle],
      "the dependency stays pinned by a shape that no longer exists"
    );
    assert.deepEqual(store.listHandles(), []);
  });

  it("pins a dependency re-wired after a restart, and lets it go with its dependents", async () => {
    const first = createManager({ shapeTtlMs: 60_000 });
    const outer = await first.manager.getOrCreateShape(tasksOfActiveUsersDef);
    const [depHandle] = handlesForTable(first.store, "users");
    assert.ok(depHandle);

    // "Restart": a second manager rehydrates both shapes from the same store.
    const { manager, store } = createManager({
      shapeTtlMs: 60_000,
      store: first.store,
      db: first.db,
    });
    assert.ok(manager.getShapeByHandle(outer.handle), "the outer shape is rehydrated");

    const t0 = Date.now();
    manager.touchShape(depHandle, t0 - 120_000);
    assert.deepEqual(
      manager.evictStaleShapes(t0),
      [],
      "the rehydrated outer shape still needs its dependency"
    );

    manager.touchShape(depHandle, t0 - 120_000);
    manager.touchShape(outer.handle, t0 - 120_000);
    assert.deepEqual(manager.evictStaleShapes(t0), [outer.handle]);
    assert.deepEqual(manager.evictStaleShapes(t0), [depHandle]);
    assert.deepEqual(store.listHandles(), []);
  });

  it("evicts already-invalidated shapes before live ones when over maxShapes", async () => {
    const { manager } = createManager({ maxShapes: 2 });
    const live = await manager.getOrCreateShape(notesDef("a"));
    const doomed = await manager.getOrCreateShape({
      schema: "public",
      table: "users",
      replica: "default",
    });

    await manager.applyTransaction({
      xid: 91,
      lsn: 20n,
      commitTimestampUs: 1000n,
      changes: [
        {
          kind: "truncate",
          relations: [usersRel],
          cascade: false,
          restartIdentity: false,
        },
      ],
    });
    assert.equal(doomed.isInvalidated, true);

    const replacement = await manager.getOrCreateShape({
      schema: "public",
      table: "users",
      replica: "default",
    });

    assert.equal(replacement.isInvalidated, false);
    assert.equal(
      live.isInvalidated,
      false,
      "a live shape was evicted while a dead one still held a slot"
    );
  });

  it("counts a request that reuses an existing shape as a use of it", async () => {
    const { manager } = createManager({ maxShapes: 2 });
    const a = await manager.getOrCreateShape(notesDef("a"));
    const b = await manager.getOrCreateShape(notesDef("b"));

    // A new client arrives for `a` (no handle yet), then a third shape is created.
    assert.equal(await manager.getOrCreateShape(notesDef("a")), a);
    await manager.getOrCreateShape(notesDef("c"));

    assert.equal(a.isInvalidated, false, "the shape that was just requested was evicted");
    assert.equal(b.isInvalidated, true);
  });

  it("keeps a shape whose storage could not be deleted and carries on with the others", async () => {
    const store = new MemoryShapeLogStore();
    const realDelete = store.deleteShape.bind(store);
    let failuresLeft = 1;
    store.deleteShape = (handle: string) => {
      if (failuresLeft > 0) {
        failuresLeft--;
        throw new Error("database or disk is full");
      }
      realDelete(handle);
    };
    const errors: string[] = [];
    const db = createFakeDb();
    const manager = new ShapeManager({
      store,
      shapeTtlMs: 60_000,
      snapshotProvider: fakeProvider(db),
      onShapeError: (handle) => errors.push(handle),
    });

    const a = await manager.getOrCreateShape(notesDef("a"));
    const b = await manager.getOrCreateShape(notesDef("b"));
    const t0 = Date.now();
    manager.touchShape(a.handle, t0 - 120_000);
    manager.touchShape(b.handle, t0 - 120_000);

    let evicted: string[] = [];
    assert.doesNotThrow(() => {
      evicted = manager.evictStaleShapes(t0);
    });
    assert.deepEqual(evicted, [b.handle], "the sweep stopped at the first failure");

    // `a` still has its rows on disk, so it must keep serving them rather than be
    // half-deleted (gone from memory, back from the dead after a restart).
    assert.equal(a.isInvalidated, false);
    assert.ok(store.getShapeMeta(a.handle));
    assert.deepEqual(errors, [a.handle]);

    assert.deepEqual(manager.evictStaleShapes(t0), [a.handle]);
    assert.deepEqual(store.listHandles(), []);
  });

  it("does not unpublish a new shape's table when evicting another shape fails", async () => {
    const store = new MemoryShapeLogStore();
    const realDelete = store.deleteShape.bind(store);
    let failuresLeft = 1;
    store.deleteShape = (handle: string) => {
      if (failuresLeft > 0) {
        failuresLeft--;
        throw new Error("database or disk is full");
      }
      realDelete(handle);
    };
    const published = new Map<string, string>();
    const publicationManager = {
      async addShape(handle: string, rel: { table: string }) {
        published.set(handle, rel.table);
      },
      async removeShape(handle: string) {
        published.delete(handle);
      },
    } as unknown as PublicationManager;
    const db = createFakeDb();
    const manager = new ShapeManager({
      store,
      maxShapes: 1,
      maxShapesGraceMs: 0,
      publicationManager,
      snapshotProvider: {
        ...fakeProvider(db),
        async getRelationInfo(_schema, table) {
          return db.tables[table]!.rel;
        },
      },
    });

    const users = await manager.getOrCreateShape({
      schema: "public",
      table: "users",
      replica: "default",
    });
    // Creating `notes` pushes the cache over the cap; evicting `users` fails.
    const notes = await manager.getOrCreateShape({
      schema: "public",
      table: "notes",
      replica: "default",
    });

    assert.equal(notes.isInvalidated, false);
    assert.equal(users.isInvalidated, false, "its storage is still there");
    assert.deepEqual(
      Array.from(new Set(published.values())).sort(),
      ["notes", "users"],
      "a live shape's table was removed from the publication"
    );
  });

  it("removes an evicted shape's rows from the row-membership index", async () => {
    // The routing cleanup reads the shape's row keys from the store, and eviction now
    // deletes the storage first: the keys must be collected before that.
    for (const store of [
      new MemoryShapeLogStore(),
      new SqliteShapeLogStore(":memory:"),
    ]) {
      const { manager } = createManager({ shapeTtlMs: 60_000, store });
      const shape = await manager.getOrCreateShape(notesDef("a"));
      const routers = (
        manager as unknown as {
          tableRouters: Map<string, { rowMembership: Map<string, unknown> }>;
        }
      ).tableRouters;
      const membership = routers.get("public.notes")!.rowMembership;
      assert.equal(membership.size, 1, "the equality-routed shape tracks its row");

      const t0 = Date.now();
      manager.touchShape(shape.handle, t0 - 120_000);
      assert.deepEqual(manager.evictStaleShapes(t0), [shape.handle]);
      assert.equal(membership.size, 0, "the evicted shape is still in the index");
      assert.deepEqual(store.listHandles(), []);
    }
  });
});

describe("Shape eviction: the dashboard is not a client", () => {
  it("does not let dashboard polls keep an idle shape alive", async () => {
    const { manager, store } = createManager({ shapeTtlMs: 60_000 });
    const idle = await manager.getOrCreateShape(notesDef("a"));
    const dashboard = createDashboard({ shapeManager: manager, store });
    try {
      const t0 = Date.now();
      manager.touchShape(idle.handle, t0 - 120_000);

      dashboard.collectStats();
      const res = await dashboard.handle(new Request("http://x/dashboard/api/stats"));
      assert.equal(res?.status, 200);

      assert.deepEqual(
        manager.evictStaleShapes(t0),
        [idle.handle],
        "a stats poll counted as a use of every stored shape"
      );
    } finally {
      dashboard.close();
    }
  });

  it("does not let dashboard polls reorder the LRU", async () => {
    const { manager, store } = createManager({ maxShapes: 2 });
    const a = await manager.getOrCreateShape(notesDef("a"));
    const b = await manager.getOrCreateShape(notesDef("b"));
    // A client reads `a` again, so `b` is now the least recently used shape.
    manager.getShapeByHandle(a.handle);

    const dashboard = createDashboard({ shapeManager: manager, store });
    try {
      // The poll walks the store's handles in listing order (`a`, then `b`).
      dashboard.collectStats();
    } finally {
      dashboard.close();
    }

    await manager.getOrCreateShape(notesDef("c"));
    assert.equal(a.isInvalidated, false, "the shape a client just read was evicted");
    assert.equal(b.isInvalidated, true);
  });
});
