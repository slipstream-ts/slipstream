/** Queries whose tables are loaded in less usual ways: one table in a join, a dotted name, a failed restart. */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { LiveQueryManager } from "../src/live/live-query-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { RelationInfo, RowData, SnapshotProvider } from "../src/types.ts";

const relation = (oid: number, table: string): RelationInfo => ({
  oid, schema: "public", table, replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "v", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false, notNull: false },
  ],
});
const relations = ["a", "b", "c", "b.c"].map((table, i) => relation(9001 + i, table));
const find = (table: string) => relations.find((r) => r.table === table)!;

function provider(rows: Record<string, RowData[]>, streaming: boolean, fails = new Set<string>()): SnapshotProvider {
  const read = async (table: string) => {
    if (fails.has(table)) throw new Error(`cannot read ${table}`);
    return { relation: find(table), lsn: 10n, rows: rows[table] ?? [] };
  };
  return {
    getRelationInfo: async (_schema, table) => find(table),
    queryTableSnapshot: ({ table }) => read(table),
    ...(streaming && {
      async queryTableSnapshotStream({ table }, onBatch) {
        const { rows, ...meta } = await read(table);
        if (rows.length > 0) await onBatch(rows, meta);
        return meta;
      },
    }),
  };
}

describe("loading a query's tables", () => {
  for (const streaming of [true, false]) {
    const how = streaming ? "in batches" : "at once";

    it(`a join that reads one table follows its writes (${how})`, async () => {
      const store = new SqliteShapeLogStore(":memory:");
      const manager = new LiveQueryManager({ store, snapshotProvider: provider({ a: [{ id: 2, v: 5 }] }, streaming) });
      try {
        const { instance } = await manager.getOrCreateQuery({
          sql: "SELECT x.id, a.v FROM (SELECT 1 AS id UNION ALL SELECT 2 AS id) x JOIN a ON a.id = x.id",
        });
        assert.deepEqual(instance.getCurrentOrderedRows().map((r) => Number(r.v)), [5]);
        manager.applyTransaction({
          xid: 20, lsn: 20n, commitTimestampUs: 0n,
          changes: [{ kind: "insert", relation: find("a"), newRow: { id: 1, v: 11 } }],
        });
        assert.deepEqual(instance.getCurrentOrderedRows().map((r) => Number(r.v)).sort((x, y) => x - y), [5, 11]);
      } finally {
        manager.close();
        store.close();
      }
    });

    it(`a joined table with a dot in its name is not taken for another (${how})`, async () => {
      const store = new SqliteShapeLogStore(":memory:");
      const rows = { a: [{ id: 1, v: 0 }], b: [{ id: 1, v: 20 }], "b.c": [{ id: 1, v: 30 }] };
      const manager = new LiveQueryManager({ store, snapshotProvider: provider(rows, streaming) });
      try {
        const { instance } = await manager.getOrCreateQuery({ sql: 'SELECT a.id, x.v FROM a JOIN "b.c" x ON a.id = x.id' });
        assert.deepEqual(instance.getCurrentOrderedRows().map((r) => Number(r.v)), [30]);
      } finally {
        manager.close();
        store.close();
      }
    });
  }

  it("a restart that cannot load every table leaves no shared copy behind", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const rows: Record<string, RowData[]> = { a: [{ id: 1, v: 0 }], b: [{ id: 1, v: 10 }], c: [{ id: 1, v: 0 }] };
    const sql = "SELECT a.id, b.v, c.v AS cv FROM a JOIN b ON b.id = a.id JOIN c ON c.id = a.id";
    const first = new LiveQueryManager({ store, snapshotProvider: provider(rows, true) });
    const { instance } = await first.getOrCreateQuery({ sql });
    store.setShapeRebuilding!(instance.handle, true); // As a crash while it loads leaves it.

    const fails = new Set(["c"]);
    const manager = new LiveQueryManager({ store, snapshotProvider: provider(rows, true, fails), rehydrateMode: "persisted" });
    try {
      await manager.ensureRehydrated();
      assert.equal(manager.getByHandle(instance.handle), undefined);
      rows.b = [{ id: 1, v: 20 }];
      const next = await manager.getOrCreateQuery({ sql: "SELECT a.id, b.v FROM a JOIN b ON b.id = a.id" });
      assert.deepEqual(next.instance.getCurrentOrderedRows().map((r) => Number(r.v)), [20]);
    } finally {
      manager.close();
      store.close();
    }
  });

  it("a query loaded again at a restart leaves the shared copy of a stored one as it was", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const row = (v: number) => [{ id: 1, v }];
    const rows: Record<string, RowData[]> = { a: row(0), b: row(10), c: row(0) };
    const first = new LiveQueryManager({ store, snapshotProvider: provider(rows, true) });
    const older = await first.getOrCreateQuery({ sql: "SELECT a.id, b.v FROM a JOIN b ON b.id = a.id" });
    const stored = await first.getOrCreateQuery({ sql: "SELECT c.id, b.v FROM c JOIN b ON b.id = c.id" });
    store.setShapeRebuilding!(older.instance.handle, true);

    const manager = new LiveQueryManager({
      store, rehydrateMode: "persisted", snapshotProvider: provider(rows, true, new Set(["b"])),
    });
    try {
      await manager.ensureRehydrated();
      for (const { instance } of [older, stored]) {
        const back = manager.getByHandle(instance.handle);
        assert.deepEqual(back?.getCurrentOrderedRows().map((r) => Number(r.v)), [10]);
      }
    } finally {
      manager.close();
      store.close();
    }
  });

  it("a stored query that cannot be restored leaves the shared copies of the others", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const row = (v: number) => [{ id: 1, v }];
    const rows: Record<string, RowData[]> = { a: row(0), b: row(10), c: row(0), "b.c": row(0) };
    const first = new LiveQueryManager({ store, snapshotProvider: provider(rows, true) });
    const broken = await first.getOrCreateQuery({
      sql: "SELECT a.id, b.v, c.v AS cv FROM a JOIN b ON b.id = a.id JOIN c ON c.id = a.id",
    });
    const healthy = await first.getOrCreateQuery({ sql: 'SELECT d.id, b.v FROM "b.c" d JOIN b ON b.id = d.id' });
    const ofC = broken.instance.getSharedRightTables().get("public.c")!;
    first.getIvmStore().deleteQueryAll(ofC.sharedHandle); // As a crash during its removal leaves it.

    const manager = new LiveQueryManager({
      store, rehydrateMode: "persisted", snapshotProvider: provider(rows, true, new Set(["b", "c"])),
    });
    try {
      await manager.ensureRehydrated();
      assert.equal(manager.getByHandle(broken.instance.handle), undefined);
      const back = manager.getByHandle(healthy.instance.handle);
      assert.deepEqual(back?.getCurrentOrderedRows().map((r) => Number(r.v)), [10]);
    } finally {
      manager.close();
      store.close();
    }
  });

  it("restored queries do not expire while others still load", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const rows: Record<string, RowData[]> = { a: [{ id: 1, v: 1 }], b: [{ id: 1, v: 2 }] };
    const first = new LiveQueryManager({ store, snapshotProvider: provider(rows, true) });
    const slow = await first.getOrCreateQuery({ sql: "SELECT id, v FROM a" });
    const stored = await first.getOrCreateQuery({ sql: "SELECT id, v FROM b" });
    store.setShapeRebuilding!(slow.instance.handle, true);

    const { queryTableSnapshotStream: read, ...rest } = provider(rows, true);
    const manager = new LiveQueryManager({
      store, rehydrateMode: "persisted", abandonedQueryTtlMs: 200,
      snapshotProvider: {
        ...rest,
        async queryTableSnapshotStream(...args) {
          await new Promise((resolve) => setTimeout(resolve, 500));
          return read!(...args);
        },
      },
    });
    try {
      await manager.ensureRehydrated();
      for (const { instance } of [slow, stored]) assert.ok(manager.getByHandle(instance.handle));
    } finally {
      manager.close();
      store.close();
    }
  });
});
