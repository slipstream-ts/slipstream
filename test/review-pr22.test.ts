/**
 * Regression tests for shape TTL / LRU eviction (`shapeTtlMs`, `maxShapes`).
 *
 * Every test here failed before the fix that ships in the same commit.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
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
  store?: ShapeLogStore;
  db?: FakeDb;
}) {
  const db = opts.db ?? createFakeDb();
  const store = opts.store ?? new MemoryShapeLogStore();
  const manager = new ShapeManager({
    store,
    shapeTtlMs: opts.shapeTtlMs,
    maxShapes: opts.maxShapes,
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

});
