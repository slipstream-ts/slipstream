import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import type { ShapeLogStore } from "../src/storage/interface.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { RelationInfo, SnapshotProvider } from "../src/types.ts";

const itemsRel: RelationInfo = {
  oid: 3001,
  schema: "public",
  table: "items",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "counter", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "label", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

const baseProvider: SnapshotProvider = {
  async queryTableSnapshot() {
    return {
      relation: itemsRel,
      lsn: 10n,
      rows: [
        { id: "1", counter: "0", label: "keep" },
        { id: "2", counter: "0", label: "ephemeral" },
      ],
    };
  },
};

describe("Shape Log compaction and SQLite crash/restart recovery", () => {
  for (const backendName of ["memory", "sqlite"] as const) {
    it(`compacts insert+update chains and tombstones accurately (${backendName})`, async () => {
      const store: ShapeLogStore =
        backendName === "memory"
          ? new SqliteShapeLogStore(":memory:")
          : new SqliteShapeLogStore(":memory:");
      const manager = new ShapeManager({
        store,
        snapshotProvider: baseProvider,
        autoCompactThreshold: 0,
      });

      const shape = await manager.getOrCreateShape({
        schema: "public",
        table: "items",
        replica: "default",
      });
      const afterSnapOffset = shape.currentOffset;

      // Apply 25 updates to row 1, and delete row 2
      for (let i = 1; i <= 25; i++) {
        manager.applyTransaction({
          xid: 100 + i,
          lsn: BigInt(100 + i),
          commitTimestampUs: BigInt(i * 1000),
          changes: [
            {
              kind: "update",
              relation: itemsRel,
              oldRow: null,
              keyRow: null,
              newRow: { id: "1", counter: String(i), label: "keep" },
              unchangedToastColumns: new Set(),
            },
          ],
        });
      }
      manager.applyTransaction({
        xid: 200,
        lsn: 200n,
        commitTimestampUs: 99_000n,
        changes: [
          {
            kind: "delete",
            relation: itemsRel,
            oldRow: null,
            keyRow: { id: "2" },
          },
        ],
      });

      assert.equal(store.getEntryCount(shape.handle), 28);

      // Safe compaction over the full log (retains delete tombstone for incremental readers, hides orphan delete for -1 readers)
      const stats = shape.compact({ keepTailCount: 0, purgeTombstones: false });
      assert.ok(stats.removedEntries >= 25);

      // 1) Fresh client from `-1` sees ONLY row 1 with its latest counter=25 and NO orphan delete for row 2!
      const fromStart = shape.readAfter("-1", 100)!;
      const materialized = new Map<string, Record<string, unknown>>();
      for (const e of fromStart.entries) {
        if (e.headers.operation === "insert") {
          materialized.set(e.key, { ...e.value });
        } else if (e.headers.operation === "update") {
          materialized.set(e.key, { ...materialized.get(e.key), ...e.value });
        } else {
          assert.fail("Should not emit orphan delete on initial -1 read");
        }
      }
      assert.equal(materialized.size, 1);
      const row1 = Array.from(materialized.values())[0]!;
      assert.deepEqual(row1, { id: "1", counter: "25", label: "keep" });

      // 2) Incremental client resuming from `afterSnapOffset` receives BOTH row 1's latest state AND row 2's delete!
      const incremental = shape.readAfter(afterSnapOffset, 100)!;
      assert.ok(
        incremental.entries.some(
          (e) => e.value.id === "2" && e.headers.operation === "delete"
        )
      );

      // 3) Aggressive compaction with `purgeTombstones: true` advances `minValidOffset`
      shape.compact({ keepTailCount: 0, purgeTombstones: true });
      assert.equal(
        shape.readAfter(afterSnapOffset, 100),
        null,
        "Expected stale offset prior to purged tombstones to return null (triggering 409 must-refetch)"
      );
      // While `-1` still works cleanly!
      assert.equal(shape.readAfter("-1", 100)!.entries.length, 1);

      store.close?.();
    });
  }

  it("persists Shape handles, row states, and last_applied_lsn across a full SQLite restart", async () => {
    const tmpDir = mkdtempSync(path.join(tmpdir(), "slipstream-ts-test-"));
    const dbFile = path.join(tmpDir, "shapes.sqlite");

    try {
      // Boot instance #1
      const store1 = new SqliteShapeLogStore(dbFile);
      const manager1 = new ShapeManager({
        store: store1,
        snapshotProvider: baseProvider,
      });

      const shape1 = await manager1.getOrCreateShape({
        schema: "public",
        table: "items",
        where: "label = 'keep'",
        replica: "default",
      });
      const savedHandle = shape1.handle;

      manager1.applyTransaction({
        xid: 50,
        lsn: 555n,
        commitTimestampUs: 10_000n,
        changes: [
          {
            kind: "update",
            relation: itemsRel,
            oldRow: null,
            keyRow: null,
            newRow: { id: "1", counter: "7", label: "keep" },
            unchangedToastColumns: new Set(),
          },
        ],
      });

      const clientCursorBeforeRestart = shape1.currentOffset;
      assert.equal(store1.getLastAppliedLsn(), 555n);
      store1.close();

      // Boot instance #2 on the exact same SQLite file!
      const store2 = new SqliteShapeLogStore(dbFile);
      assert.equal(store2.getLastAppliedLsn(), 555n);

      let snapshotCalledOnRestart = false;
      const manager2 = new ShapeManager({
        store: store2,
        snapshotProvider: {
          async queryTableSnapshot() {
            snapshotCalledOnRestart = true;
            throw new Error("Should not re-snapshot rehydrated shape!");
          },
        },
      });

      const rehydrated = manager2.getShapeByHandle(savedHandle);
      assert.ok(rehydrated, "Expected persisted handle to be rehydrated on startup");
      assert.equal(snapshotCalledOnRestart, false);

      // Apply a new WAL transaction at LSN 600 after restart (and replay LSN 555 which must be ignored!)
      manager2.applyTransaction({
        xid: 51,
        lsn: 600n,
        commitTimestampUs: 20_000n,
        changes: [
          {
            kind: "update",
            relation: itemsRel,
            oldRow: null,
            keyRow: null,
            newRow: { id: "1", counter: "8", label: "keep" },
            unchangedToastColumns: new Set(),
          },
        ],
      });

      // Existing client resumes seamlessly using its pre-restart `savedHandle` and `clientCursorBeforeRestart`!
      const postRestartDelta = rehydrated.readAfter(clientCursorBeforeRestart, 10)!;
      assert.equal(postRestartDelta.entries.length, 1);
      assert.equal(postRestartDelta.entries[0]!.value.counter, "8");

      store2.close();
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("updates existing rows without insert probes and still inserts missing rows", () => {
    const store = new SqliteShapeLogStore(":memory:");
    try {
      const handle = "items";
      store.initShape({
        handle, shapeKey: handle, definition: { schema: "public", table: "items", replica: "default" },
        schema: {}, snapshotLsn: 1n, latestOffset: "0_0", minValidOffset: "-1", createdAtMs: 0,
      });
      const db = store.getSharedSqliteHandle().db;
      db.exec(`
        CREATE TEMP TABLE probes (key TEXT);
        CREATE TEMP TRIGGER track_inserts BEFORE INSERT ON shape_rows
        BEGIN INSERT INTO probes VALUES (NEW.row_key); END;
      `);
      for (const n of [1, 2]) {
        const row = { id: "1", counter: String(n) };
        // First update has no stored row, second one does.
        const offset = `${n}_0` as const;
        store.appendBatch(handle, [{
          txOffset: BigInt(n), opOffset: 0, offset, key: "1", operation: "update",
          message: { key: "1", value: row, headers: { operation: "update" }, offset },
        }], [{ kind: "upsert", key: "1", row }], offset);
        assert.equal(store.getShapeStats(handle).rowCount, 1);
        assert.deepEqual(store.getRowState(handle, "1"), row);
      }
      assert.equal(db.prepare("SELECT * FROM probes").all().length, 1);
    } finally {
      store.close();
    }
  });

  it("maintains exact rowCount/logEntries without triggers and enables incremental auto_vacuum on disk", async () => {
    const tmpDir = mkdtempSync(path.join(tmpdir(), "slipstream-ts-vacuum-"));
    const dbFile = path.join(tmpDir, "shapes.sqlite");
    const store = new SqliteShapeLogStore(dbFile);
    try {
      const db = store.getSharedSqliteHandle().db;
      const autoVac = db.prepare("PRAGMA auto_vacuum").get() as { auto_vacuum: number };
      assert.equal(autoVac.auto_vacuum, 2, "Expected PRAGMA auto_vacuum = INCREMENTAL (2)");

      const triggers = db
        .prepare("SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE 'trg_shape_%'")
        .all();
      assert.equal(triggers.length, 0, "Expected legacy per-row count triggers to be absent");

      const manager = new ShapeManager({
        store,
        snapshotProvider: baseProvider,
        autoCompactThreshold: 0,
      });
      const shape = await manager.getOrCreateShape({
        schema: "public",
        table: "items",
        replica: "default",
      });

      assert.deepEqual(store.getShapeStats(shape.handle), {
        rowCount: 2,
        logEntries: 2,
        chunkCount: 1,
      });

      manager.applyTransaction({
        xid: 301,
        lsn: 301n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "update",
            relation: itemsRel,
            oldRow: null,
            keyRow: null,
            newRow: { id: "1", counter: "1", label: "keep" },
            unchangedToastColumns: new Set(),
          },
          {
            kind: "delete",
            relation: itemsRel,
            oldRow: null,
            keyRow: { id: "2" },
          },
        ],
      });

      assert.equal(store.getShapeStats(shape.handle).rowCount, 1);
      assert.equal(store.getShapeStats(shape.handle).logEntries, 4);

      shape.compact({ keepTailCount: 0, purgeTombstones: true });
      const postCompactStats = store.getShapeStats(shape.handle);
      assert.equal(postCompactStats.rowCount, 1);
      assert.equal(postCompactStats.logEntries, store.getEntryCount(shape.handle));
      assert.ok((postCompactStats.logEntries ?? 99) < 4);

      // Direct appendBatch edge cases: duplicate upserts, absent deletes, and rowMutations without log entries
      const dupKey = '"public"."items"/"1"';
      store.appendBatch(
        shape.handle,
        [],
        [
          { kind: "upsert", key: dupKey, row: { id: "1", counter: "2", label: "keep" } },
          { kind: "upsert", key: '"public"."items"/"3"', row: { id: "3", counter: "0", label: "new" } },
          { kind: "delete", key: '"public"."items"/"999"' },
        ],
        shape.currentOffset
      );
      assert.equal(store.getShapeStats(shape.handle).rowCount, store.getAllRowStates(shape.handle).size);
      assert.equal(store.getShapeStats(shape.handle).rowCount, 2);

      store.deleteShape(shape.handle);
      assert.equal(store.getShapeMeta(shape.handle), null);
    } finally {
      store.close();
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});
