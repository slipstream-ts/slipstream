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

});
