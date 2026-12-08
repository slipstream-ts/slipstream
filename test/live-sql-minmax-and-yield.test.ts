/**
 * Verification Suite for:
 * 1. `O(log U)` Sorted B-Tree `MIN(x)` & `MAX(x)` inside `SqliteAlgebraicGroupByOperator`
 *    (keeping `COUNT`/`SUM`/`AVG`/`MIN`/`MAX` on compact algebraic accumulators with zero
 *    `opReduce` full-group tuple storage, exact 64-bit `BigInt` & IEEE-754 ordering,
 *    duplicate multiplicity tracking, `FILTER (WHERE ...)`, global empty-table `NULL`s,
 *    and zero-resnapshot disk SQLite restart).
 * 2. Cooperative event-loop yielding (`setImmediate` between `snapshotBatchSize` chunks)
 *    with atomic in-flight WAL buffering so concurrent timers, HTTP/SSE requests, and live
 *    WAL transactions never stall or drop at the snapshot-to-live seam.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import {
  LiveQueryManager,
  MemoryShapeLogStore,
  SqliteShapeLogStore,
  type RelationInfo,
  type RowData,
  type SnapshotProvider,
} from "../src/index.ts";
import { canonicalValueKey } from "../src/live/sql-evaluator.ts";

const readingsRel: RelationInfo = {
  oid: 9601,
  schema: "public",
  table: "readings",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
    { name: "sensor_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "score", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "big_seq", typeOid: 20, typeName: "int8", typeMod: -1, isKey: false },
    { name: "label", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "active", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
  ],
};

describe("O(log U) B-Tree MIN/MAX & Cooperative Snapshot Event-Loop Yielding", () => {
  it("maintains O(log U) algebraic MIN/MAX alongside COUNT/SUM across duplicates, BigInts, NULLs, FILTER, and disk restarts", async () => {
    const tmpDir = fs.mkdtempSync(
      path.join(os.tmpdir(), "electric-ts-minmax-disk-")
    );
    const dbPath = path.join(tmpDir, "shapes.db");

    const initialRows: RowData[] = [
      {
        id: 1,
        sensor_id: 10,
        score: 5,
        big_seq: "99", // 2-digit bigint: numerically < 9007199254740994, lexicographically > "9007..."!
        label: "bravo",
        active: true,
      },
      {
        id: 2,
        sensor_id: 10,
        score: 5, // duplicate minimum!
        big_seq: "9007199254740995",
        label: "alpha",
        active: false,
      },
      {
        id: 3,
        sensor_id: 10,
        score: 20,
        big_seq: "9007199254740994",
        label: "charlie",
        active: true,
      },
      {
        id: 4,
        sensor_id: 10,
        score: null,
        big_seq: null,
        label: null,
        active: true,
      },
    ];

    let snapshotCalls = 0;
    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        return t === "readings" ? readingsRel : null;
      },
      async queryTableSnapshot() {
        snapshotCalls++;
        return { relation: readingsRel, lsn: 10n, rows: initialRows };
      },
    };

    const groupedSql = `
      SELECT
        sensor_id,
        COUNT(*) AS cnt,
        SUM(score) AS total_score,
        MIN(score) AS min_score,
        MAX(score) AS max_score,
        MIN(big_seq) FILTER (WHERE active) AS min_active_big,
        MAX(big_seq) AS max_big,
        MIN(label) AS min_label,
        MAX(label) AS max_label
      FROM readings
      GROUP BY sensor_id
    `;
    const globalSql = `SELECT COUNT(*) AS cnt, MIN(score) AS min_s, MAX(score) AS max_s FROM readings`;

    const store1 = new SqliteShapeLogStore(dbPath);
    const manager1 = new LiveQueryManager({
      store: store1,
      snapshotProvider,
    });

    let groupedHandle = "";
    try {
      const grouped = (await manager1.getOrCreateQuery({ sql: groupedSql }))
        .instance;
      const globalAgg = (await manager1.getOrCreateQuery({ sql: globalSql }))
        .instance;
      groupedHandle = grouped.handle;

      // Verify `ivm_group_acc` holds the compact algebraic accumulator row (proves algebraic operator was chosen over `opReduce`!)
      const accRow = manager1
        .getIvmStore()
        .getGroupAccumulator(grouped.handle, 1, `0|${canonicalValueKey([10])}`);
      assert.notEqual(accRow, null);

      assert.deepEqual(grouped.getCurrentOrderedRows(), [
        {
          sensor_id: 10,
          cnt: 4,
          total_score: 30,
          min_score: 5,
          max_score: 20,
          min_active_big: 99,
          max_big: "9007199254740995",
          min_label: "alpha",
          max_label: "charlie",
        },
      ]);
      assert.deepEqual(globalAgg.getCurrentOrderedRows(), [
        { cnt: 4, min_s: 5, max_s: 20 },
      ]);

      // 1. Delete id=2 (one of TWO copies of `score=5`, and the sole owner of `label='alpha'` & `big_seq=...995`):
      //    `min_score` MUST stay `5`, while `min_label` advances to `'bravo'` and `max_big` drops to `...994`!
      await manager1.applyTransaction({
        xid: 11,
        lsn: 11n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "delete",
            relation: readingsRel,
            oldRow: {
              id: 2,
              sensor_id: 10,
              score: 5,
              big_seq: "9007199254740995",
              label: "alpha",
              active: false,
            },
            keyRow: null,
          },
        ],
      });

      assert.deepEqual(grouped.getCurrentOrderedRows(), [
        {
          sensor_id: 10,
          cnt: 3,
          total_score: 25,
          min_score: 5,
          max_score: 20,
          min_active_big: 99,
          max_big: "9007199254740994",
          min_label: "bravo",
          max_label: "charlie",
        },
      ]);

      // 2. Update id=1 (`score: 5 -> 12`, `big_seq: 99 -> ...999`):
      //    Now the LAST copy of `score=5` is gone, so `min_score` promotes to `12`, and `min_active_big` promotes to `...994`!
      await manager1.applyTransaction({
        xid: 12,
        lsn: 12n,
        commitTimestampUs: 2000n,
        changes: [
          {
            kind: "update",
            relation: readingsRel,
            oldRow: {
              id: 1,
              sensor_id: 10,
              score: 5,
              big_seq: "99",
              label: "bravo",
              active: true,
            },
            keyRow: null,
            newRow: {
              id: 1,
              sensor_id: 10,
              score: 12,
              big_seq: "9007199254740999",
              label: "bravo",
              active: true,
            },
            unchangedToastColumns: new Set(),
          },
        ],
      });

      assert.deepEqual(grouped.getCurrentOrderedRows(), [
        {
          sensor_id: 10,
          cnt: 3,
          total_score: 32,
          min_score: 12,
          max_score: 20,
          min_active_big: "9007199254740994",
          max_big: "9007199254740999",
          min_label: "bravo",
          max_label: "charlie",
        },
      ]);
    } finally {
      manager1.close();
      store1.close();
    }

    // 3. Restart from disk SQLite with ZERO Postgres snapshot calls (`snapshotCalls` stays 2)
    //    and verify subsequent extremum deletes still re-seek the persisted B-tree accurately!
    const snapsBeforeRestart = snapshotCalls;
    const store2 = new SqliteShapeLogStore(dbPath);
    const manager2 = new LiveQueryManager({
      store: store2,
      snapshotProvider,
    });

    try {
      await manager2.ensureRehydrated();
      assert.equal(snapshotCalls, snapsBeforeRestart);
      const grouped2 = manager2.getByHandle(groupedHandle)!;
      assert.ok(grouped2);

      // Delete id=3 (`score=20`, `label='charlie'`) -> `max_score` drops to `12`, `max_label` drops to `'bravo'`!
      await manager2.applyTransaction({
        xid: 13,
        lsn: 13n,
        commitTimestampUs: 3000n,
        changes: [
          {
            kind: "delete",
            relation: readingsRel,
            oldRow: {
              id: 3,
              sensor_id: 10,
              score: 20,
              big_seq: "9007199254740994",
              label: "charlie",
              active: true,
            },
            keyRow: null,
          },
        ],
      });

      assert.deepEqual(grouped2.getCurrentOrderedRows(), [
        {
          sensor_id: 10,
          cnt: 2,
          total_score: 12,
          min_score: 12,
          max_score: 12,
          min_active_big: "9007199254740999",
          max_big: "9007199254740999",
          min_label: "bravo",
          max_label: "bravo",
        },
      ]);

      // Delete id=1 (leaving ONLY NULL row id=4!) -> all extrema become `null` while `cnt` is `1`!
      await manager2.applyTransaction({
        xid: 14,
        lsn: 14n,
        commitTimestampUs: 4000n,
        changes: [
          {
            kind: "delete",
            relation: readingsRel,
            oldRow: {
              id: 1,
              sensor_id: 10,
              score: 12,
              big_seq: "9007199254740999",
              label: "bravo",
              active: true,
            },
            keyRow: null,
          },
        ],
      });

      assert.deepEqual(grouped2.getCurrentOrderedRows(), [
        {
          sensor_id: 10,
          cnt: 1,
          total_score: null,
          min_score: null,
          max_score: null,
          min_active_big: null,
          max_big: null,
          min_label: null,
          max_label: null,
        },
      ]);

      // Delete final NULL row id=4 -> explicit `GROUP BY` emits `[]`, while global `SELECT COUNT(*), MIN, MAX` emits `[{ cnt: 0, min_s: null, max_s: null }]`!
      await manager2.applyTransaction({
        xid: 15,
        lsn: 15n,
        commitTimestampUs: 5000n,
        changes: [
          {
            kind: "delete",
            relation: readingsRel,
            oldRow: {
              id: 4,
              sensor_id: 10,
              score: null,
              big_seq: null,
              label: null,
              active: true,
            },
            keyRow: null,
          },
        ],
      });

      assert.deepEqual(grouped2.getCurrentOrderedRows(), []);
      const global2 = (await manager2.getOrCreateQuery({ sql: globalSql }))
        .instance;
      assert.deepEqual(global2.getCurrentOrderedRows(), [
        { cnt: 0, min_s: null, max_s: null },
      ]);
      assert.equal(snapshotCalls, snapsBeforeRestart);
    } finally {
      manager2.close();
      store2.close();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("yields to the event loop between snapshot batches while atomically buffering and replaying concurrent WAL commits", async () => {
    const TOTAL_ROWS = 20_000;
    const BATCH_SIZE = 1_000;
    const rows: RowData[] = Array.from({ length: TOTAL_ROWS }, (_, idx) => ({
      id: idx + 1,
      sensor_id: (idx % 10) + 1,
      score: 10,
      big_seq: String(idx + 1),
      label: "row",
      active: true,
    }));

    let batchesDelivered = 0;
    let immediateTicksDuringSnapshot = 0;
    let injectedMidSnapshotWal = false;

    let manager!: LiveQueryManager;

    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        return t === "readings" ? readingsRel : null;
      },
      async queryTableSnapshot() {
        return { relation: readingsRel, lsn: 100n, rows };
      },
      async queryTableSnapshotStream(_def, onRowsBatch, batchSize = BATCH_SIZE) {
        const meta = { relation: readingsRel, lsn: 100n };
        for (let i = 0; i < rows.length; i += batchSize) {
          batchesDelivered++;
          // Schedule an event-loop callback right before calling `onRowsBatch` so we can verify
          // `onRowsBatch` yields back to the event loop between batches!
          let tickRan = false;
          setImmediate(() => {
            tickRan = true;
            immediateTicksDuringSnapshot++;
          });

          await onRowsBatch(rows.slice(i, i + batchSize), meta);

          // Inject both a pre-snapshot duplicate WAL tx (`lsn=95 <= 100`) and a post-snapshot live
          // WAL tx (`lsn=105 > 100`) mid-stream after batch 5!
          if (batchesDelivered === 5 && !injectedMidSnapshotWal) {
            injectedMidSnapshotWal = true;
            assert.equal(tickRan, true);
            await manager.applyTransaction({
              xid: 95,
              lsn: 95n,
              commitTimestampUs: 1000n,
              changes: [
                {
                  kind: "insert",
                  relation: readingsRel,
                  newRow: {
                    id: 1,
                    sensor_id: 1,
                    score: 10,
                    big_seq: "1",
                    label: "dup-pre-snap",
                    active: true,
                  },
                },
              ],
            });
            await manager.applyTransaction({
              xid: 105,
              lsn: 105n,
              commitTimestampUs: 2000n,
              changes: [
                {
                  kind: "insert",
                  relation: readingsRel,
                  newRow: {
                    id: 99_999,
                    sensor_id: 1,
                    score: 777,
                    big_seq: "99999",
                    label: "mid-stream-live",
                    active: true,
                  },
                },
              ],
            });
          }
        }
        return meta;
      },
    };

    manager = new LiveQueryManager({
      store: new MemoryShapeLogStore(),
      snapshotProvider,
      snapshotBatchSize: BATCH_SIZE,
    });

    try {
      const { instance } = await manager.getOrCreateQuery({
        sql: `SELECT sensor_id, COUNT(*) AS cnt, SUM(score) AS total, MAX(score) AS max_s FROM readings WHERE sensor_id = 1 GROUP BY sensor_id`,
      });

      // 20 batches -> yielded 19 times to pending `setImmediate` callbacks during bootstrap!
      assert.equal(batchesDelivered, 20);
      assert.equal(immediateTicksDuringSnapshot >= 19, true);
      assert.equal(injectedMidSnapshotWal, true);

      // Sensor 1 had 2,000 snapshot rows (`score=10` each -> sum 20,000) + 1 post-snapshot WAL insert (`score=777`),
      // while the `lsn=95` pre-snapshot tx was cleanly deduplicated by `snapshotLsn=100`!
      assert.deepEqual(instance.getCurrentOrderedRows(), [
        {
          sensor_id: 1,
          cnt: 2_001,
          total: 20_777,
          max_s: 777,
        },
      ]);
    } finally {
      manager.close();
    }
  });
});
