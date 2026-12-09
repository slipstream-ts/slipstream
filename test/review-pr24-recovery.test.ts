/**
 * Review of PR #24: crash recovery of persisted shapes.
 */
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { describe, it } from "node:test";
import { computeShapeKey } from "../src/engine/key.ts";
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

const allRows: RowData[] = [
  { id: "1", label: "a" },
  { id: "2", label: "b" },
  { id: "3", label: "c" },
  { id: "4", label: "d" },
];

const def = { schema: "public", table: "items", replica: "default" as const };

describe("A snapshot that was interrupted by a crash is not served as a complete shape", () => {
  it("re-snapshots after restart instead of rehydrating the partial snapshot", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "pr24-recovery-"));
    const file = path.join(dir, "shapes.sqlite");
    try {
      // First process: the snapshot stream stores its first batch, then the
      // process dies before `finalizeSnapshotStream()` runs.
      const store1 = new SqliteShapeLogStore(file);
      let firstBatchStored!: () => void;
      const stored = new Promise<void>((resolve) => (firstBatchStored = resolve));
      const hangingProvider: SnapshotProvider = {
        async queryTableSnapshot() {
          throw new Error("not used");
        },
        async queryTableSnapshotStream(_def, onRowsBatch) {
          await onRowsBatch(allRows.slice(0, 2), { relation: itemsRel, lsn: 10n });
          firstBatchStored();
          return new Promise(() => {}); // the process is killed here
        },
      };
      const manager1 = new ShapeManager({ store: store1, snapshotProvider: hangingProvider });
      void manager1.getOrCreateShape(def).catch(() => {});
      await stored;
      assert.equal(store1.listHandles().length, 1, "partial snapshot is on disk");
      store1.close();

      // Second process.
      let snapshots = 0;
      const provider: SnapshotProvider = {
        async queryTableSnapshot() {
          snapshots++;
          return { relation: itemsRel, lsn: 20n, rows: allRows };
        },
      };
      const store2 = new SqliteShapeLogStore(file);
      try {
        const manager2 = new ShapeManager({ store: store2, snapshotProvider: provider });
        const shape = await manager2.getOrCreateShape(def);
        const ids = shape.readAfter("-1", 100)!.entries.map((e) => e.value.id);
        assert.deepEqual(
          ids,
          ["1", "2", "3", "4"],
          "the shape served after restart is missing rows the crashed snapshot never stored"
        );
        assert.equal(snapshots, 1, "the interrupted snapshot is taken again");
        assert.equal(store2.listHandles().length, 1, "the partial shape was removed from disk");
      } finally {
        store2.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("keeps shapes stored before the snapshot_end_offset column existed", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "pr24-upgrade-"));
    const file = path.join(dir, "shapes.sqlite");
    try {
      // A database written by a build that predates the column.
      const legacy = new DatabaseSync(file);
      legacy.exec(`
        CREATE TABLE shapes (
          handle TEXT PRIMARY KEY,
          shape_key TEXT NOT NULL,
          definition_json TEXT NOT NULL,
          relation_json TEXT,
          schema_json TEXT NOT NULL,
          snapshot_lsn TEXT NOT NULL,
          latest_offset TEXT NOT NULL,
          min_valid_offset TEXT NOT NULL,
          created_at_ms INTEGER NOT NULL
        );
      `);
      legacy
        .prepare(`INSERT INTO shapes VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`)
        .run(
          "legacy-handle",
          computeShapeKey(def),
          JSON.stringify(def),
          JSON.stringify(itemsRel),
          JSON.stringify({ id: { type: "int4" }, label: { type: "text" } }),
          "10",
          "0_1",
          "-1",
          1
        );
      legacy.close();

      const store = new SqliteShapeLogStore(file);
      try {
        let snapshots = 0;
        const manager = new ShapeManager({
          store,
          snapshotProvider: {
            async queryTableSnapshot() {
              snapshots++;
              return { relation: itemsRel, lsn: 20n, rows: allRows };
            },
          },
        });
        const shape = await manager.getOrCreateShape(def);
        assert.equal(shape.handle, "legacy-handle", "the upgraded shape keeps its handle");
        assert.equal(snapshots, 0);
        assert.equal(store.getShapeMeta("legacy-handle")!.snapshotEndOffset, "0_1");
      } finally {
        store.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
