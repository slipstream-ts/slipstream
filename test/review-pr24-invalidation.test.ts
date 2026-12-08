/**
 * Review of PR #24: a shape that was invalidated (TRUNCATE, ALTER TABLE ... RENAME,
 * a schema change, or a per-shape failure) must stay invalidated across a restart.
 */
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { RelationInfo, RowData, SnapshotProvider } from "../src/types.ts";

const itemsRel: RelationInfo = {
  oid: 3001,
  schema: "public",
  table: "items",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "label", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};
const def = { schema: "public", table: "items", replica: "default" as const };

function providerFor(table: { rows: RowData[] }): SnapshotProvider & { snapshots: number } {
  return {
    snapshots: 0,
    async queryTableSnapshot() {
      this.snapshots++;
      return { relation: itemsRel, lsn: 10n, rows: table.rows };
    },
  };
}

const cases: Array<[string, (manager: ShapeManager, table: { rows: RowData[] }) => void]> = [
  [
    "TRUNCATE",
    (manager, table) => {
      table.rows = [];
      manager.applyTransaction({
        xid: 7,
        lsn: 100n,
        commitTimestampUs: 0n,
        changes: [
          { kind: "truncate", relations: [itemsRel], cascade: false, restartIdentity: false },
        ],
      });
    },
  ],
  [
    "ALTER TABLE ... RENAME",
    (manager, table) => {
      table.rows = [];
      manager.handleSchemaChange({
        previous: itemsRel,
        current: { ...itemsRel, table: "items_renamed" },
      });
    },
  ],
];

describe("Invalidated shapes are not brought back by a restart", () => {
  for (const [name, invalidate] of cases) {
    it(`${name}: the stale shape is gone from the store`, async () => {
      const dir = mkdtempSync(path.join(tmpdir(), "pr24-invalidate-"));
      const file = path.join(dir, "shapes.sqlite");
      const table = { rows: [{ id: "1", label: "a" }, { id: "2", label: "b" }] as RowData[] };
      try {
        const store1 = new SqliteShapeLogStore(file);
        const manager1 = new ShapeManager({ store: store1, snapshotProvider: providerFor(table) });
        const stale = await manager1.getOrCreateShape(def);
        assert.equal(stale.readAfter("-1", 100)!.entries.length, 2);

        invalidate(manager1, table);
        assert.equal(stale.isInvalidated, true);
        assert.equal(stale.readChunkRaw("-1", 100), null, "an invalidated shape serves nothing");
        store1.close();

        const store2 = new SqliteShapeLogStore(file);
        try {
          const provider2 = providerFor(table);
          const manager2 = new ShapeManager({ store: store2, snapshotProvider: provider2 });
          assert.equal(
            manager2.getShapeByHandle(stale.handle),
            undefined,
            "the invalidated shape was rehydrated as a live shape"
          );
          const fresh = await manager2.getOrCreateShape(def);
          assert.notEqual(fresh.handle, stale.handle);
          assert.equal(provider2.snapshots, 1, "a new snapshot is taken");
          assert.deepEqual(
            fresh.readAfter("-1", 100)!.entries.map((e) => e.value.id),
            [],
            "rows from before the invalidation are served again"
          );
        } finally {
          store2.close();
        }
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });
  }
});

describe("Invalidation inside a WAL commit whose store transaction rolls back", () => {
  it("TRUNCATE: the stale shape is still gone from the store after the rollback", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "pr24-invalidate-rollback-"));
    const file = path.join(dir, "shapes.sqlite");
    const table = { rows: [{ id: "1", label: "a" }, { id: "2", label: "b" }] as RowData[] };
    try {
      const store1 = new SqliteShapeLogStore(file);
      const manager1 = new ShapeManager({ store: store1, snapshotProvider: providerFor(table) });
      const stale = await manager1.getOrCreateShape(def);

      // The TRUNCATE invalidates the shape and deletes its log inside the commit's
      // store transaction; then saving the replication position fails, so SQLite
      // rolls the whole transaction back, including that delete.
      const realSetLsn = store1.setLastAppliedLsn.bind(store1);
      store1.setLastAppliedLsn = () => {
        throw new Error("database or disk is full");
      };
      table.rows = [];
      assert.throws(
        () =>
          manager1.applyTransaction({
            xid: 7,
            lsn: 100n,
            commitTimestampUs: 0n,
            changes: [
              { kind: "truncate", relations: [itemsRel], cascade: false, restartIdentity: false },
            ],
          }),
        /database or disk is full/
      );
      store1.setLastAppliedLsn = realSetLsn;
      assert.equal(stale.isInvalidated, true);
      store1.close();

      const store2 = new SqliteShapeLogStore(file);
      try {
        const manager2 = new ShapeManager({ store: store2, snapshotProvider: providerFor(table) });
        assert.equal(
          manager2.getShapeByHandle(stale.handle),
          undefined,
          "the rollback restored the invalidated shape's log and it was rehydrated as live"
        );
      } finally {
        store2.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
