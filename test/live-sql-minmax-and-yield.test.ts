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
  createLiveQueryHttpHandler,
  LiveQueryManager,
  PostgresWireClient,
  SnapshotWalBufferOverflowError,
  SqliteShapeLogStore,
  WorkerSnapshotProvider,
  type RelationInfo,
  type RowData,
  type SnapshotProvider,
} from "../src/index.ts";
import { canonicalValueKey } from "../src/live/sql-evaluator.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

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
      path.join(os.tmpdir(), "slipstream-ts-minmax-disk-")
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
      store: new SqliteShapeLogStore(":memory:"),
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

  it("preserves lexicographical MIN/MAX on TEXT mixed with timestamp-looking strings while ordering TIMESTAMPTZ chronologically", async () => {
    const eventsRel: RelationInfo = {
      oid: 9602,
      schema: "public",
      table: "events",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
        { name: "label", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        {
          name: "recorded_at",
          typeOid: 1184,
          typeName: "timestamptz",
          typeMod: -1,
          isKey: false,
        },
      ],
    };

    const manager = new LiveQueryManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider: {
        async getRelationInfo(_s, t) {
          return t === "events" ? eventsRel : null;
        },
        async queryTableSnapshot() {
          return {
            relation: eventsRel,
            lsn: 10n,
            rows: [
              {
                id: 1,
                label: "2026-01-01",
                recorded_at: "2026-01-01 10:00:00+02", // 08:00Z (earlier!)
              },
              {
                id: 2,
                label: "000",
                recorded_at: "2026-01-01 09:00:00+00", // 09:00Z (later!)
              },
            ],
          };
        },
      },
    });

    try {
      const { instance } = await manager.getOrCreateQuery({
        sql: `SELECT MIN(label) AS min_lbl, MAX(label) AS max_lbl, MIN(recorded_at) AS min_ts, MAX(recorded_at) AS max_ts FROM events`,
      });
      assert.deepEqual(instance.getCurrentOrderedRows(), [
        {
          min_lbl: "000",
          max_lbl: "2026-01-01",
          min_ts: "2026-01-01 10:00:00+02",
          max_ts: "2026-01-01 09:00:00+00",
        },
      ]);

      // Insert BC timestamp, sub-ms microsecond timestamp, `-infinity`, and `infinity`,
      // then retract `-infinity` and `infinity` to verify exact PostgreSQL chronological extrema transitions!
      await manager.applyTransaction({
        xid: 20,
        lsn: 20n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "insert",
            relation: eventsRel,
            newRow: {
              id: 3,
              label: "bc",
              recorded_at: "0044-03-15 00:00:00+00 BC",
            },
          },
          {
            kind: "insert",
            relation: eventsRel,
            newRow: {
              id: 4,
              label: "neg_inf",
              recorded_at: "-infinity",
            },
          },
          {
            kind: "insert",
            relation: eventsRel,
            newRow: {
              id: 5,
              label: "pos_inf",
              recorded_at: "infinity",
            },
          },
          {
            kind: "insert",
            relation: eventsRel,
            newRow: {
              id: 6,
              label: "sub_ms",
              recorded_at: "2026-01-01 10:00:00.000900+01", // 09:00:00.000900Z (> 09:00:00+00!)
            },
          },
          {
            kind: "insert",
            relation: eventsRel,
            newRow: {
              id: 7,
              label: "far_future_pg_date",
              recorded_at: "300000-01-01", // beyond JS Date ±275,760 AD range, strictly < infinity!
            },
          },
          {
            kind: "insert",
            relation: eventsRel,
            newRow: {
              id: 8,
              label: "pg_max_date",
              recorded_at: "5874897-12-31", // PostgreSQL max DATE (`5874897 AD`), strictly < infinity!
            },
          },
          {
            kind: "insert",
            relation: eventsRel,
            newRow: {
              id: 9,
              label: "pg_min_date",
              recorded_at: "4713-01-01 BC", // PostgreSQL min DATE (`4713 BC`), strictly > -infinity!
            },
          },
        ],
      });

      assert.deepEqual(instance.getCurrentOrderedRows(), [
        {
          min_lbl: "000",
          max_lbl: "sub_ms",
          min_ts: "-infinity",
          max_ts: "infinity",
        },
      ]);

      // Delete `-infinity` and `infinity` -> promotes `4713-01-01 BC` as MIN and `5874897-12-31` as MAX,
      // then delete `4713-01-01 BC` and `5874897-12-31` -> promotes `0044-03-15 00:00:00+00 BC` and `300000-01-01`!
      await manager.applyTransaction({
        xid: 21,
        lsn: 21n,
        commitTimestampUs: 2000n,
        changes: [
          {
            kind: "delete",
            relation: eventsRel,
            oldRow: {
              id: 4,
              label: "neg_inf",
              recorded_at: "-infinity",
            },
            keyRow: null,
          },
          {
            kind: "delete",
            relation: eventsRel,
            oldRow: {
              id: 5,
              label: "pos_inf",
              recorded_at: "infinity",
            },
            keyRow: null,
          },
        ],
      });

      assert.deepEqual(instance.getCurrentOrderedRows(), [
        {
          min_lbl: "000",
          max_lbl: "sub_ms",
          min_ts: "4713-01-01 BC",
          max_ts: "5874897-12-31",
        },
      ]);

      await manager.applyTransaction({
        xid: 22,
        lsn: 22n,
        commitTimestampUs: 3000n,
        changes: [
          {
            kind: "delete",
            relation: eventsRel,
            oldRow: {
              id: 9,
              label: "pg_min_date",
              recorded_at: "4713-01-01 BC",
            },
            keyRow: null,
          },
          {
            kind: "delete",
            relation: eventsRel,
            oldRow: {
              id: 8,
              label: "pg_max_date",
              recorded_at: "5874897-12-31",
            },
            keyRow: null,
          },
        ],
      });

      assert.deepEqual(instance.getCurrentOrderedRows(), [
        {
          min_lbl: "000",
          max_lbl: "sub_ms",
          min_ts: "0044-03-15 00:00:00+00 BC",
          max_ts: "300000-01-01",
        },
      ]);

      await manager.applyTransaction({
        xid: 23,
        lsn: 23n,
        commitTimestampUs: 4000n,
        changes: [
          {
            kind: "delete",
            relation: eventsRel,
            oldRow: {
              id: 7,
              label: "far_future_pg_date",
              recorded_at: "300000-01-01",
            },
            keyRow: null,
          },
        ],
      });

      assert.deepEqual(instance.getCurrentOrderedRows(), [
        {
          min_lbl: "000",
          max_lbl: "sub_ms",
          min_ts: "0044-03-15 00:00:00+00 BC",
          max_ts: "2026-01-01 10:00:00.000900+01",
        },
      ]);
    } finally {
      manager.close();
    }
  });

  it("reconciles legacy pre-upgrade opReduce MIN/MAX disk state on startup without corrupting accumulators or issuing 409s", async () => {
    const tmpDir = fs.mkdtempSync(
      path.join(os.tmpdir(), "slipstream-ts-minmax-upgrade-")
    );
    const dbPath = path.join(tmpDir, "shapes.db");
    const currentRows: RowData[] = [
      {
        id: 1,
        sensor_id: 10,
        score: 15,
        big_seq: "100",
        label: "a",
        active: true,
      },
      {
        id: 2,
        sensor_id: 10,
        score: 45,
        big_seq: "200",
        label: "b",
        active: true,
      },
    ];

    let snaps = 0;
    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        return t === "readings" ? readingsRel : null;
      },
      async queryTableSnapshot() {
        snaps++;
        return { relation: readingsRel, lsn: 20n, rows: currentRows };
      },
    };

    const sql = `SELECT sensor_id, COUNT(*) AS cnt, MIN(score) AS min_s, MAX(score) AS max_s FROM readings GROUP BY sensor_id`;

    const store1 = new SqliteShapeLogStore(dbPath);
    const manager1 = new LiveQueryManager({ store: store1, snapshotProvider });
    let origHandle = "";
    try {
      const { instance } = await manager1.getOrCreateQuery({ sql });
      origHandle = instance.handle;

      // Simulate a pre-upgrade disk database persisted under the old `opReduce` layout:
      // 1. Overwrite `ivm_query_state` WITHOUT `planSignature` (legacy array format)
      // 2. Wipe `ivm_group_acc` & `ivm_topk_entries` while leaving `ivm_output_entries` & `shape_rows` populated!
      const ivm = manager1.getIvmStore();
      const persisted = ivm.getQueryState(origHandle)!;
      assert.ok(persisted.planSignature);
      ivm.clearQueryOperatorScratch(origHandle);
      ivm.saveQueryState({
        handle: persisted.handle,
        queryKey: persisted.queryKey,
        executionMode: persisted.executionMode,
        lastAppliedLsn: persisted.lastAppliedLsn,
        fences: persisted.fences,
      });
    } finally {
      manager1.close();
      store1.close();
    }

    // Boot upgraded server: detects missing/incompatible `planSignature` for algebraic extrema,
    // reconciles cleanly from snapshot WITHOUT changing `origHandle` or breaking incremental updates!
    const snapsBeforeBoot = snaps;
    const store2 = new SqliteShapeLogStore(dbPath);
    const manager2 = new LiveQueryManager({ store: store2, snapshotProvider });
    try {
      await manager2.ensureRehydrated();
      assert.equal(snaps > snapsBeforeBoot, true);
      const upgraded = manager2.getByHandle(origHandle)!;
      assert.ok(upgraded);
      assert.ok(manager2.getIvmStore().getQueryState(origHandle)?.planSignature);

      // Apply a post-upgrade WAL delete of `score=15` -> `cnt` becomes `1` and `min_s` promotes to `45`!
      await manager2.applyTransaction({
        xid: 25,
        lsn: 25n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "delete",
            relation: readingsRel,
            oldRow: {
              id: 1,
              sensor_id: 10,
              score: 15,
              big_seq: "100",
              label: "a",
              active: true,
            },
            keyRow: null,
          },
        ],
      });

      assert.deepEqual(upgraded.getCurrentOrderedRows(), [
        { sensor_id: 10, cnt: 1, min_s: 45, max_s: 45 },
      ]);
    } finally {
      manager2.close();
      store2.close();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("rebuilds saved GROUP BY state from before char(n) keys lost their padding (#309)", async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "electric-ts-bpchar-upgrade-"));
    const dbPath = path.join(tmpDir, "shapes.db");
    const itemsRel: RelationInfo = {
      oid: 9611,
      schema: "public",
      table: "items",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
        { name: "ch", typeOid: 1042, typeName: "bpchar", typeMod: 7, isKey: false },
      ],
    };
    const rows: RowData[] = [
      { id: 1, ch: "a  " },
      { id: 2, ch: "a  " },
    ];
    let snaps = 0;
    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        return t === "items" ? itemsRel : null;
      },
      async queryTableSnapshot() {
        snaps++;
        return { relation: itemsRel, lsn: 20n, rows };
      },
    };
    const sql = "SELECT ch, count(*) AS n FROM items GROUP BY ch";

    const store1 = new SqliteShapeLogStore(dbPath);
    const manager1 = new LiveQueryManager({ store: store1, snapshotProvider });
    let handle = "";
    try {
      const { instance } = await manager1.getOrCreateQuery({ sql });
      handle = instance.handle;
      // Mark the saved state as written by the previous plan version, whose group keys kept
      // the padding.
      const ivm = manager1.getIvmStore();
      const persisted = ivm.getQueryState(handle)!;
      assert.match(persisted.planSignature ?? "", /^v6:/);
      ivm.saveQueryState({ ...persisted, planSignature: persisted.planSignature!.replace(/^v6:/, "v5:") });
    } finally {
      manager1.close();
      store1.close();
    }

    const snapsBefore = snaps;
    const store2 = new SqliteShapeLogStore(dbPath);
    const manager2 = new LiveQueryManager({ store: store2, snapshotProvider });
    try {
      await manager2.ensureRehydrated();
      // The old state is not reused: the query is rebuilt from a snapshot.
      assert.equal(snaps > snapsBefore, true);
      const upgraded = manager2.getByHandle(handle)!;
      assert.match(manager2.getIvmStore().getQueryState(handle)?.planSignature ?? "", /^v6:/);
      await manager2.applyTransaction({
        xid: 25,
        lsn: 25n,
        commitTimestampUs: 1000n,
        changes: [{ kind: "delete", relation: itemsRel, oldRow: { id: 1, ch: "a  " }, keyRow: null }],
      });
      assert.deepEqual(upgraded.getCurrentOrderedRows(), [{ ch: "a  ", n: 1 }]);
    } finally {
      manager2.close();
      store2.close();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("isolates a failing shared-join Phase-2 private snapshot from waiting WAL transactions", async () => {
    const usersRel: RelationInfo = {
      oid: 9603,
      schema: "public",
      table: "users",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
        { name: "name", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };
    const ordersRel: RelationInfo = {
      oid: 9604,
      schema: "public",
      table: "orders",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
        { name: "tenant_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
        { name: "user_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
      ],
    };

    let notifyOrdersEntered!: () => void;
    const ordersEntered = new Promise<void>((r) => {
      notifyOrdersEntered = r;
    });
    let rejectOrdersSnap!: (err: Error) => void;

    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        if (t === "users") return usersRel;
        if (t === "orders") return ordersRel;
        return null;
      },
      async queryTableSnapshot(def) {
        if (def.table === "users") {
          return {
            relation: usersRel,
            lsn: 10n,
            rows: [{ id: 1, name: "Alice" }],
          };
        }
        notifyOrdersEntered();
        await new Promise<void>((_res, rej) => {
          rejectOrdersSnap = rej;
        });
        return { relation: ordersRel, lsn: 10n, rows: [] };
      },
    };

    const manager = new LiveQueryManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider,
    });

    try {
      // 1. Healthy sibling query on `users`
      const healthy = (
        await manager.getOrCreateQuery({
          sql: `SELECT id, name FROM users`,
        })
      ).instance;

      // 2. Start a shared-join query (`orders JOIN users`) whose Phase-2 `orders` snapshot hangs & fails
      const failingCreate = manager.getOrCreateQuery({
        sql: `SELECT o.id, u.name FROM orders o JOIN users u ON o.user_id = u.id WHERE o.tenant_id = $1`,
        params: [1],
      });
      await ordersEntered;

      // 3. Apply a concurrent WAL transaction WHILE Phase-2 `orders` snapshot is STILL hung on network I/O!
      // `applyTransaction` must complete IMMEDIATELY (zero global/cross-table barrier) and update `healthy`!
      await manager.applyTransaction({
        xid: 50,
        lsn: 50n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "insert",
            relation: usersRel,
            newRow: { id: 2, name: "Bob" },
          },
        ],
      });

      assert.deepEqual(healthy.getCurrentOrderedRows(), [
        { id: 1, name: "Alice" },
        { id: 2, name: "Bob" },
      ]);

      // Reject the stalled `orders` snapshot -> `failingCreate` rejects cleanly without affecting `healthy`
      rejectOrdersSnap(new Error("simulated Postgres snapshot disconnect"));
      await assert.rejects(failingCreate, /simulated Postgres snapshot disconnect/);

      // 4. Now verify bilinear join consistency (`(A_batch1 + A_batch2 + ΔA) ⋈ (B_0 + ΔB)`) when WAL mutates
      // BOTH `users` (shared right table) and `orders` (private table) MID-STREAM between Batch 1 and Batch 2!
      let notifyBatch1Ingested!: () => void;
      const batch1Ingested = new Promise<void>((r) => {
        notifyBatch1Ingested = r;
      });
      let releaseBatch2!: () => void;
      const batch2Gate = new Promise<void>((r) => {
        releaseBatch2 = r;
      });

      const streamingManager = new LiveQueryManager({
        store: new SqliteShapeLogStore(":memory:"),
        snapshotBatchSize: 1,
        snapshotProvider: {
          async getRelationInfo(_s, t) {
            if (t === "users") return usersRel;
            if (t === "orders") return ordersRel;
            return null;
          },
          async queryTableSnapshot(def) {
            if (def.table === "users") {
              return {
                relation: usersRel,
                lsn: 10n,
                rows: [
                  { id: 1, name: "Alice" },
                  { id: 2, name: "Bob" },
                ],
              };
            }
            return { relation: ordersRel, lsn: 20n, rows: [] };
          },
          async queryTableSnapshotStream(def, onBatch) {
            if (def.table === "users") {
              const meta = { relation: usersRel, lsn: 10n };
              await onBatch(
                [
                  { id: 1, name: "Alice" },
                  { id: 2, name: "Bob" },
                ],
                meta
              );
              return meta;
            }
            const meta = { relation: ordersRel, lsn: 20n };
            // Batch 1 of `orders` (matches `user_id=1` Alice and `user_id=3` not-yet-inserted Charlie)
            await onBatch(
              [
                { id: 101, tenant_id: 7, user_id: 1 },
                { id: 102, tenant_id: 7, user_id: 3 },
              ],
              meta
            );
            notifyBatch1Ingested();
            await batch2Gate;
            // Batch 2 of `orders` (matches `user_id=2` Bob and `user_id=3` Charlie)
            await onBatch(
              [
                { id: 103, tenant_id: 7, user_id: 2 },
                { id: 104, tenant_id: 7, user_id: 3 },
              ],
              meta
            );
            return meta;
          },
        },
      });

      try {
        const siblingUsers = (
          await streamingManager.getOrCreateQuery({
            sql: `SELECT id, name FROM users ORDER BY id`,
          })
        ).instance;

        const joinCreate = streamingManager.getOrCreateQuery({
          sql: `SELECT o.id AS order_id, u.name FROM orders o JOIN users u ON o.user_id = u.id WHERE o.tenant_id = $1 ORDER BY o.id`,
          params: [7],
        });
        await batch1Ingested;

        // While `joinCreate` is paused between Batch 1 and Batch 2, apply a WAL tx mutating `users` AND `orders`!
        // Must complete IMMEDIATELY without waiting for `releaseBatch2()`!
        await streamingManager.applyTransaction({
          xid: 60,
          lsn: 60n,
          commitTimestampUs: 2000n,
          changes: [
            {
              kind: "update",
              relation: usersRel,
              oldRow: { id: 1, name: "Alice" },
              keyRow: null,
              newRow: { id: 1, name: "Alicia" },
              unchangedToastColumns: new Set(),
            },
            {
              kind: "insert",
              relation: usersRel,
              newRow: { id: 3, name: "Charlie" },
            },
            {
              kind: "insert",
              relation: ordersRel,
              newRow: { id: 105, tenant_id: 7, user_id: 3 },
            },
          ],
        });

        // `siblingUsers` updated immediately while `joinCreate` is still mid-snapshot!
        assert.deepEqual(siblingUsers.getCurrentOrderedRows(), [
          { id: 1, name: "Alicia" },
          { id: 2, name: "Bob" },
          { id: 3, name: "Charlie" },
        ]);

        releaseBatch2();
        const { instance: joined } = await joinCreate;
        assert.deepEqual(joined.getCurrentOrderedRows(), [
          { order_id: 101, name: "Alicia" },
          { order_id: 102, name: "Charlie" },
          { order_id: 103, name: "Bob" },
          { order_id: 104, name: "Charlie" },
          { order_id: 105, name: "Charlie" },
        ]);

        // 5. Verify in-flight circuit errors during `applyInFlightSharedJoinDeltas` (e.g. `100 / length(u.name)`
        // dividing by zero when `u.name` updates to `""` before the private stream finishes without another
        // nonempty batch) isolate the error from sibling WAL consumers AND fail the bootstrapping query!
        let notifyDivBatch1!: () => void;
        const divBatch1 = new Promise<void>((r) => {
          notifyDivBatch1 = r;
        });
        let finishDivStream!: () => void;
        const divStreamEndGate = new Promise<void>((r) => {
          finishDivStream = r;
        });

        const faultManager = new LiveQueryManager({
          store: new SqliteShapeLogStore(":memory:"),
          snapshotBatchSize: 1,
          snapshotProvider: {
            async getRelationInfo(_s, t) {
              if (t === "users") return usersRel;
              if (t === "orders") return ordersRel;
              return null;
            },
            async queryTableSnapshot(def) {
              if (def.table === "users") {
                return {
                  relation: usersRel,
                  lsn: 10n,
                  rows: [{ id: 1, name: "Alice" }],
                };
              }
              return { relation: ordersRel, lsn: 20n, rows: [] };
            },
            async queryTableSnapshotStream(def, onBatch) {
              if (def.table === "users") {
                const meta = { relation: usersRel, lsn: 10n };
                await onBatch([{ id: 1, name: "Alice" }], meta);
                return meta;
              }
              const meta = { relation: ordersRel, lsn: 20n };
              await onBatch([{ id: 201, tenant_id: 9, user_id: 1 }], meta);
              notifyDivBatch1();
              // Stream ends with NO second batch once `finishDivStream()` is released!
              await divStreamEndGate;
              return meta;
            },
          },
        });

        try {
          const healthySibling = (
            await faultManager.getOrCreateQuery({
              sql: `SELECT id, name FROM users ORDER BY id`,
            })
          ).instance;

          const throwingBootstrap = faultManager.getOrCreateQuery({
            sql: `SELECT o.id AS order_id, 100 / length(u.name) AS ratio FROM orders o JOIN users u ON o.user_id = u.id WHERE o.tenant_id = $1`,
            params: [9],
          });
          await divBatch1;

          // Shared-table WAL update sets `name: ""` -> triggers `division by zero` in `applyInFlightSharedJoinDeltas`,
          // while `applyTransaction` succeeds cleanly for `healthySibling`!
          await faultManager.applyTransaction({
            xid: 70,
            lsn: 70n,
            commitTimestampUs: 3000n,
            changes: [
              {
                kind: "update",
                relation: usersRel,
                oldRow: { id: 1, name: "Alice" },
                keyRow: null,
                newRow: { id: 1, name: "" },
                unchangedToastColumns: new Set(),
              },
            ],
          });
          assert.deepEqual(healthySibling.getCurrentOrderedRows(), [
            { id: 1, name: "" },
          ]);

          finishDivStream();
          await assert.rejects(throwingBootstrap, /division by zero/);

          // 6. Verify buffered WAL replay failure during a hibernated query's wake isolates & invalidates
          // the existing handle (`handleStale: true` on subsequent reconnect rather than returning stale state)!
          let allowWakeFinish!: () => void;
          let notifyWakeBatch1!: () => void;
          let gateWake = false;
          let wakeEntered!: Promise<void>;

          const wakeManager = new LiveQueryManager({
            store: new SqliteShapeLogStore(":memory:"),
            snapshotBatchSize: 1,
            snapshotProvider: {
              async getRelationInfo(_s, t) {
                return t === "readings" ? readingsRel : null;
              },
              async queryTableSnapshot() {
                return {
                  relation: readingsRel,
                  lsn: 10n,
                  rows: [
                    {
                      id: 1,
                      sensor_id: 1,
                      score: 10,
                      big_seq: "1",
                      label: "ok",
                      active: true,
                    },
                  ],
                };
              },
              async queryTableSnapshotStream(_def, onBatch) {
                const meta = { relation: readingsRel, lsn: 10n };
                await onBatch(
                  [
                    {
                      id: 1,
                      sensor_id: 1,
                      score: 10,
                      big_seq: "1",
                      label: "ok",
                      active: true,
                    },
                  ],
                  meta
                );
                if (gateWake) {
                  notifyWakeBatch1();
                  await new Promise<void>((r) => {
                    allowWakeFinish = r;
                  });
                }
                return meta;
              },
            },
          });

          try {
            const hibSql = `SELECT sensor_id, MIN(100 / score) AS min_ratio FROM readings GROUP BY sensor_id`;
            const { instance: hibInst } = await wakeManager.getOrCreateQuery({
              sql: hibSql,
            });
            const oldHandle = hibInst.handle;
            assert.deepEqual(hibInst.getCurrentOrderedRows(), [
              { sensor_id: 1, min_ratio: 10 },
            ]);
            assert.equal(wakeManager.hibernateQuery(oldHandle), true);

            gateWake = true;
            wakeEntered = new Promise<void>((r) => {
              notifyWakeBatch1 = r;
            });
            const wakingReq = wakeManager.getOrCreateQuery({
              sql: hibSql,
              handle: oldHandle,
            });
            await wakeEntered;

            // Buffer a WAL update setting `score: 0` while `hibInst` is mid-wake!
            await wakeManager.applyTransaction({
              xid: 80,
              lsn: 80n,
              commitTimestampUs: 4000n,
              changes: [
                {
                  kind: "update",
                  relation: readingsRel,
                  oldRow: {
                    id: 1,
                    sensor_id: 1,
                    score: 10,
                    big_seq: "1",
                    label: "ok",
                    active: true,
                  },
                  keyRow: null,
                  newRow: {
                    id: 1,
                    sensor_id: 1,
                    score: 0,
                    big_seq: "1",
                    label: "zero",
                    active: true,
                  },
                  unchangedToastColumns: new Set(),
                },
              ],
            });

            allowWakeFinish();
            await assert.rejects(wakingReq, /division by zero/);

            // `hibInst` must be invalidated & unregistered so it is NEVER served with stale `min_ratio: 10`!
            assert.equal(hibInst.isInvalidated(), true);
            assert.equal(wakeManager.getByHandle(oldHandle), undefined);
          } finally {
            wakeManager.close();
          }
        } finally {
          faultManager.close();
        }
      } finally {
        streamingManager.close();
      }
    } finally {
      manager.close();
    }
  });

  it("reconciles legacy pre-upgrade Top-K sort keys (including NaN float sort values) across SQLite restarts", async () => {
    const tmpDir = fs.mkdtempSync(
      path.join(os.tmpdir(), "slipstream-ts-topk-upgrade-")
    );
    const dbPath = path.join(tmpDir, "shapes.db");
    const floatsRel: RelationInfo = {
      oid: 9609,
      schema: "public",
      table: "float_scores",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
        {
          name: "val",
          typeOid: 701,
          typeName: "float8",
          typeMod: -1,
          isKey: false,
        },
      ],
    };

    const currentRows: RowData[] = [
      { id: 1, val: "NaN" },
      { id: 2, val: 100.5 },
      { id: 3, val: 25.0 },
    ];

    let snaps = 0;
    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        return t === "float_scores" ? floatsRel : null;
      },
      async queryTableSnapshot() {
        snaps++;
        return { relation: floatsRel, lsn: 30n, rows: currentRows };
      },
    };

    const sql = `SELECT id, val FROM float_scores ORDER BY val DESC LIMIT 2`;
    let origHandle = "";

    const store1 = new SqliteShapeLogStore(dbPath);
    const manager1 = new LiveQueryManager({ store: store1, snapshotProvider });
    try {
      const { instance } = await manager1.getOrCreateQuery({ sql });
      origHandle = instance.handle;
      assert.equal(instance.getCurrentOrderedRows().length, 2);
      assert.equal(instance.getCurrentOrderedRows()[0]?.id, 1);

      // Simulate legacy pre-upgrade persisted `ivm_topk_entries` with an incompatible sort key for `id=1 (NaN)`
      // and legacy `ivm_query_state` without `planSignature`:
      const ivm = manager1.getIvmStore();
      const persisted = ivm.getQueryState(origHandle)!;
      ivm.clearQueryOperatorScratch(origHandle);
      ivm.addTopKEntryEncoded(
        origHandle,
        1,
        "0",
        "01df000fffffffffffff000000", // legacy pre-upgrade +Infinity-mapped sort key
        "legacy_nan_hash",
        JSON.stringify([1, { __ivm_f__: "NaN" }]),
        1
      );
      ivm.saveQueryState({
        handle: persisted.handle,
        queryKey: persisted.queryKey,
        executionMode: persisted.executionMode,
        lastAppliedLsn: persisted.lastAppliedLsn,
        fences: persisted.fences,
      });
    } finally {
      manager1.close();
      store1.close();
    }

    // Boot upgraded server: detects `usesTopK` with legacy missing `planSignature`, rebuilds `ivm_topk_entries`
    // cleanly under `sk6`, and properly retracts `NaN` on subsequent WAL DELETE!
    const snapsBeforeBoot = snaps;
    const store2 = new SqliteShapeLogStore(dbPath);
    const manager2 = new LiveQueryManager({ store: store2, snapshotProvider });
    try {
      await manager2.ensureRehydrated();
      assert.equal(snaps > snapsBeforeBoot, true);
      const upgraded = manager2.getByHandle(origHandle)!;
      assert.ok(upgraded);
      assert.ok(
        manager2
          .getIvmStore()
          .getQueryState(origHandle)
          ?.planSignature?.includes("TK1:sk6")
      );

      await manager2.applyTransaction({
        xid: 35,
        lsn: 35n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "delete",
            relation: floatsRel,
            oldRow: { id: 1, val: "NaN" },
            keyRow: null,
          },
        ],
      });

      assert.deepEqual(upgraded.getCurrentOrderedRows(), [
        { id: 2, val: 100.5 },
        { id: 3, val: 25 },
      ]);
    } finally {
      manager2.close();
      store2.close();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("orders arbitrary-precision BigInt extrema beyond the signed int64 range exactly", async () => {
    const manager = new LiveQueryManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider: {
        async getRelationInfo(_s, t) {
          return t === "readings" ? readingsRel : null;
        },
        async queryTableSnapshot() {
          return {
            relation: readingsRel,
            lsn: 10n,
            rows: [
              {
                id: 1,
                sensor_id: 1,
                score: 1,
                big_seq: "9223372036854775807",
                label: "a",
                active: true,
              },
              {
                id: 2,
                sensor_id: 1,
                score: 2,
                big_seq: "9223372036854775807",
                label: "b",
                active: true,
              },
            ],
          };
        },
      },
    });

    try {
      const sql = `SELECT
        MIN(CASE WHEN id = 1 THEN 9223372036854775809 ELSE 9223372036854775810 END) AS pos_min,
        MAX(CASE WHEN id = 1 THEN 9223372036854775809 ELSE 9223372036854775810 END) AS pos_max,
        MIN(CASE WHEN id = 1 THEN -9223372036854775809 ELSE -9223372036854775810 END) AS neg_min,
        MAX(CASE WHEN id = 1 THEN -9223372036854775809 ELSE -9223372036854775810 END) AS neg_max
      FROM readings`;
      const { instance } = await manager.getOrCreateQuery({ sql });
      assert.deepEqual(instance.getCurrentOrderedRows(), [
        {
          pos_min: "9223372036854775809",
          pos_max: "9223372036854775810",
          neg_min: "-9223372036854775810",
          neg_max: "-9223372036854775809",
        },
      ]);

      // Delete row 2 -> `pos_max` demotes to `9223372036854775809` and `neg_min` promotes to `-9223372036854775809`!
      await manager.applyTransaction({
        xid: 15,
        lsn: 15n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "delete",
            relation: readingsRel,
            oldRow: {
              id: 2,
              sensor_id: 1,
              score: 2,
              big_seq: "9223372036854775807",
              label: "b",
              active: true,
            },
            keyRow: null,
          },
        ],
      });

      assert.deepEqual(instance.getCurrentOrderedRows(), [
        {
          pos_min: "9223372036854775809",
          pos_max: "9223372036854775809",
          neg_min: "-9223372036854775809",
          neg_max: "-9223372036854775809",
        },
      ]);
    } finally {
      manager.close();
    }
  });

  it("filters unrelated tables and non-matching pushed-down rows to 0 buffered WAL bytes during slow snapshots", async () => {
    const auditLogsRel: RelationInfo = {
      oid: 9701,
      schema: "public",
      table: "audit_logs",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
        { name: "payload", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };

    let releaseSnapshot!: () => void;
    const snapshotGate = new Promise<void>((res) => {
      releaseSnapshot = res;
    });
    let notifySnapshotStarted!: () => void;
    const snapshotStarted = new Promise<void>((res) => {
      notifySnapshotStarted = res;
    });

    const store = new SqliteShapeLogStore(":memory:");
    const manager = new LiveQueryManager({
      store,
      snapshotBatchSize: 2,
      snapshotProvider: {
        async getRelationInfo(_s, t) {
          if (t === "readings") return readingsRel;
          if (t === "audit_logs") return auditLogsRel;
          return null;
        },
        async queryTableSnapshotStream(_def, onRowsBatch) {
          notifySnapshotStarted();
          await snapshotGate;
          await onRowsBatch(
            [
              {
                id: 1,
                sensor_id: 7,
                score: 10,
                big_seq: "100",
                label: "init",
                active: true,
              },
            ],
            { relation: readingsRel, lsn: 100n }
          );
          return { relation: readingsRel, lsn: 100n };
        },
        async queryTableSnapshot() {
          throw new Error("expected streaming snapshot path");
        },
      },
    });

    try {
      const createPromise = manager.getOrCreateQuery({
        sql: "SELECT id, score FROM readings WHERE sensor_id = $1",
        params: [7],
      });
      await snapshotStarted;

      const bigBlob = "x".repeat(4096);
      // 1. 200 heavy transactions on an unrelated table -> 0 bytes buffered!
      for (let i = 1; i <= 200; i++) {
        await manager.applyTransaction({
          xid: 100 + i,
          lsn: BigInt(100 + i),
          commitTimestampUs: BigInt(1000 + i),
          changes: [
            {
              kind: "insert",
              relation: auditLogsRel,
              newRow: { id: i, payload: bigBlob },
            },
          ],
        });
      }
      // 2. 200 heavy transactions on the SAME table for a different `sensor_id` (999 !== 7) -> 0 bytes buffered!
      for (let i = 1; i <= 200; i++) {
        await manager.applyTransaction({
          xid: 500 + i,
          lsn: BigInt(500 + i),
          commitTimestampUs: BigInt(5000 + i),
          changes: [
            {
              kind: "insert",
              relation: readingsRel,
              newRow: {
                id: 10_000 + i,
                sensor_id: 999,
                score: i,
                big_seq: "1",
                label: bigBlob,
                active: true,
              },
            },
          ],
        });
      }

      assert.equal(manager.getInFlightWalBufferStats().activeBuffers, 1);
      assert.equal(manager.getInFlightWalBufferStats().totalBufferedBytes, 0);
      assert.equal(manager.getInFlightWalBufferStats().totalInMemoryBytes, 0);

      // 3. Matching change for `sensor_id = 7` IS buffered and replayed!
      await manager.applyTransaction({
        xid: 901,
        lsn: 901n,
        commitTimestampUs: 9000n,
        changes: [
          {
            kind: "insert",
            relation: readingsRel,
            newRow: {
              id: 2,
              sensor_id: 7,
              score: 55,
              big_seq: "200",
              label: "live",
              active: true,
            },
          },
        ],
      });
      assert.ok(manager.getInFlightWalBufferStats().totalBufferedBytes > 0);

      // Unrelated high-LSN transaction still advances `globalLastSeenLsn` monotonically in O(1)
      await manager.applyTransaction({
        xid: 950,
        lsn: 950n,
        commitTimestampUs: 9500n,
        changes: [
          {
            kind: "insert",
            relation: auditLogsRel,
            newRow: { id: 999, payload: "tail" },
          },
        ],
      });

      releaseSnapshot();
      const { instance } = await createPromise;
      assert.equal(manager.getInFlightWalBufferStats().activeBuffers, 0);
      assert.equal(manager.getInFlightWalBufferStats().totalBufferedBytes, 0);
      assert.equal(instance.getGlobalLastSeenLsn(), 950n);
      assert.deepEqual(instance.getCurrentOrderedRows(), [
        { id: 1, score: 10 },
        { id: 2, score: 55 },
      ]);
    } finally {
      manager.close();
    }
  });

  it("spills pending snapshot WAL to SQLite in O(1) V8 heap and replays in bounded pages", async () => {
    const tmpDir = fs.mkdtempSync(
      path.join(os.tmpdir(), "slipstream-ts-wal-spill-")
    );
    const dbPath = path.join(tmpDir, "shapes.db");

    let releaseSnapshot!: () => void;
    const snapshotGate = new Promise<void>((res) => {
      releaseSnapshot = res;
    });
    let notifySnapshotStarted!: () => void;
    const snapshotStarted = new Promise<void>((res) => {
      notifySnapshotStarted = res;
    });

      const toastedLabel = "kept-toast-".repeat(60);
      const store = new SqliteShapeLogStore(dbPath);
      const manager = new LiveQueryManager({
        store,
        snapshotWalSpillThresholdBytes: 1024,
        snapshotProvider: {
          async getRelationInfo(_s, t) {
            return t === "readings" ? readingsRel : null;
          },
          async queryTableSnapshotStream(_def, onRowsBatch) {
            notifySnapshotStarted();
            await snapshotGate;
            await onRowsBatch(
              [
                {
                  id: 1,
                  sensor_id: 1,
                  score: 100,
                  big_seq: "10",
                  label: toastedLabel,
                  active: true,
                },
              ],
              { relation: readingsRel, lsn: 50n }
            );
            return { relation: readingsRel, lsn: 50n };
          },
          async queryTableSnapshot() {
            throw new Error("expected streaming snapshot path");
          },
        },
      });

    try {
      const createPromise = manager.getOrCreateQuery({
        sql: "SELECT sensor_id, COUNT(*) AS cnt, MIN(score) AS min_s, MAX(score) AS max_s FROM readings GROUP BY sensor_id",
      });
      await snapshotStarted;

      // Push 160 matching transactions (> 128 replay page size) including TOAST updates and deletes
      for (let i = 2; i <= 161; i++) {
        await manager.applyTransaction({
          xid: 100 + i,
          lsn: BigInt(100 + i),
          commitTimestampUs: BigInt(1000 + i),
          changes: [
            {
              kind: "insert",
              relation: readingsRel,
              newRow: {
                id: i,
                sensor_id: 1,
                score: i * 10,
                big_seq: String(i),
                label: `row-${i}`,
                active: true,
              },
            },
          ],
        });
      }
      // Update row 1 with an unchanged TOAST column and delete row 161 (`score = 1610`)
      await manager.applyTransaction({
        xid: 300,
        lsn: 300n,
        commitTimestampUs: 3000n,
        changes: [
          {
            kind: "update",
            relation: readingsRel,
            oldRow: {
              id: 1,
              sensor_id: 1,
              score: 100,
              big_seq: "10",
              active: true,
            },
            keyRow: null,
            newRow: {
              id: 1,
              sensor_id: 1,
              score: 5,
              big_seq: "10",
              active: true,
            },
            unchangedToastColumns: new Set(["label"]),
          },
          {
            kind: "delete",
            relation: readingsRel,
            oldRow: {
              id: 161,
              sensor_id: 1,
              score: 1610,
              big_seq: "161",
              label: "row-161",
              active: true,
            },
            keyRow: null,
          },
        ],
      });

      const midStats = manager.getInFlightWalBufferStats();
      assert.equal(midStats.activeBuffers, 1);
      assert.equal(midStats.totalInMemoryBytes, 0);
      assert.ok(midStats.totalBufferedBytes > 1024);

      releaseSnapshot();
      const { instance } = await createPromise;
      const endStats = manager.getInFlightWalBufferStats();
      assert.equal(endStats.activeBuffers, 0);
      assert.equal(endStats.totalInMemoryBytes, 0);
      assert.equal(endStats.totalBufferedBytes, 0);

      // Rows 1..160 remain: row 1 updated to score=5, rows 2..160 have scores 20..1600
      assert.deepEqual(instance.getCurrentOrderedRows(), [
        { sensor_id: 1, cnt: 160, min_s: 5, max_s: 1600 },
      ]);
    } finally {
      manager.close();
      store.close();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("enforces maxSnapshotWalBufferBytes backpressure (HTTP 503) on stalled snapshots while keeping existing queries uninterrupted", async () => {
    let stallNextSnapshot = false;
    let releaseStalledBatch!: () => void;
    const stalledBatchGate = new Promise<void>((res) => {
      releaseStalledBatch = res;
    });
    let notifyStalledStarted!: () => void;
    const stalledStarted = new Promise<void>((res) => {
      notifyStalledStarted = res;
    });

    const store = new SqliteShapeLogStore(":memory:");
    const manager = new LiveQueryManager({
      store,
      snapshotBatchSize: 1,
      maxSnapshotWalBufferBytes: 4096,
      snapshotProvider: {
        async getRelationInfo(_s, t) {
          return t === "readings" ? readingsRel : null;
        },
        async queryTableSnapshotStream(_def, onRowsBatch) {
          if (!stallNextSnapshot) {
            await onRowsBatch(
              [
                {
                  id: 1,
                  sensor_id: 1,
                  score: 10,
                  big_seq: "1",
                  label: "ok",
                  active: true,
                },
              ],
              { relation: readingsRel, lsn: 10n }
            );
            return { relation: readingsRel, lsn: 10n };
          }
          await onRowsBatch(
            [
              {
                id: 1,
                sensor_id: 2,
                score: 20,
                big_seq: "1",
                label: "b1",
                active: true,
              },
            ],
            { relation: readingsRel, lsn: 10n }
          );
          notifyStalledStarted();
          await stalledBatchGate;
          await onRowsBatch(
            [
              {
                id: 2,
                sensor_id: 2,
                score: 30,
                big_seq: "2",
                label: "b2",
                active: true,
              },
            ],
            { relation: readingsRel, lsn: 10n }
          );
          return { relation: readingsRel, lsn: 10n };
        },
        async queryTableSnapshot() {
          throw new Error("expected streaming snapshot path");
        },
      },
    });
    const handler = createLiveQueryHttpHandler({ liveQueryManager: manager });

    try {
      // 1. Existing active query stays online and healthy throughout the overflow!
      const { instance: existingInst } = await manager.getOrCreateQuery({
        sql: "SELECT id, score FROM readings WHERE sensor_id = 1",
      });

      // 2. Start a stalled query bootstrap via HTTP `/v1/query`
      stallNextSnapshot = true;
      const httpPromise = handler(
        new Request(
          "http://localhost/v1/query?sql=" +
            encodeURIComponent(
              "SELECT id, score FROM readings WHERE sensor_id = 2"
            ) +
            "&offset=-1"
        )
      );
      await stalledStarted;

      // Flood matching WAL changes for `sensor_id = 2` past `maxSnapshotWalBufferBytes` (4096)
      // plus an update for `sensor_id = 1` to verify `existingInst` is completely unaffected!
      const bigLabel = "z".repeat(1200);
      for (let i = 10; i < 20; i++) {
        await manager.applyTransaction({
          xid: 100 + i,
          lsn: BigInt(100 + i),
          commitTimestampUs: BigInt(1000 + i),
          changes: [
            {
              kind: "insert",
              relation: readingsRel,
              newRow: {
                id: i,
                sensor_id: 2,
                score: i,
                big_seq: "1",
                label: bigLabel,
                active: true,
              },
            },
          ],
        });
      }

      // Overflow immediately purged buffered memory even BEFORE `releaseStalledBatch()`!
      assert.equal(manager.getInFlightWalBufferStats().totalBufferedBytes, 0);
      assert.equal(manager.getInFlightWalBufferStats().totalInMemoryBytes, 0);

      await manager.applyTransaction({
        xid: 250,
        lsn: 250n,
        commitTimestampUs: 2500n,
        changes: [
          {
            kind: "insert",
            relation: readingsRel,
            newRow: {
              id: 2,
              sensor_id: 1,
              score: 99,
              big_seq: "2",
              label: "healthy",
              active: true,
            },
          },
        ],
      });
      assert.deepEqual(existingInst.getCurrentOrderedRows(), [
        { id: 1, score: 10 },
        { id: 2, score: 99 },
      ]);

      releaseStalledBatch();
      const res = await httpPromise;
      assert.equal(res.status, 503);
      assert.equal(res.headers.get("retry-after"), "1");
      const body = (await res.json()) as { message: string };
      assert.match(body.message, /maxSnapshotWalBufferBytes/);
      assert.equal(manager.getInFlightWalBufferStats().activeBuffers, 0);

      // Direct manager API throws `SnapshotWalBufferOverflowError` cleanly, and once unstalled, retries succeed!
      stallNextSnapshot = false;
      const { instance: recovered } = await manager.getOrCreateQuery({
        sql: "SELECT id, score FROM readings WHERE sensor_id = 2",
      });
      assert.ok(recovered);
      assert.ok(new SnapshotWalBufferOverflowError("test") instanceof Error);
    } finally {
      manager.close();
    }
  });

  it("bounds WorkerSnapshotProvider batch delivery across setImmediate yields and aborts worker cursor early on callback error", async (t) => {
    if (!(await probeLivePostgres())) {
      t.skip("PostgreSQL not reachable");
      return;
    }
    const tbl = `ets_wk_flow_${Date.now().toString(36)}`;
    const admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    const workerProvider = new WorkerSnapshotProvider({
      databaseUrl: LIVE_PG_URL,
      poolSize: 1,
    });
    try {
      await admin.query(`
        CREATE TABLE public."${tbl}" (id int4 PRIMARY KEY, val text);
        INSERT INTO public."${tbl}" SELECT g, 'row-' || g FROM generate_series(1, 50) AS g;
      `);

      // 1. Cooperative `setImmediate` + delay on every batch of 2 rows (25 batches total)
      let deliveredRows = 0;
      await workerProvider.queryTableSnapshotStream(
        { schema: "public", table: tbl, replica: "full" },
        async (rows) => {
          await new Promise<void>((r) => setImmediate(r));
          await new Promise<void>((r) => setTimeout(r, 2));
          deliveredRows += rows.length;
        },
        2
      );
      assert.equal(deliveredRows, 50);

      // 2. Throwing `SnapshotWalBufferOverflowError` on batch 2 sends `streamAbort`,
      // stopping the worker well before fetching all 25 batches and preserving the error!
      let batchesSeenOnAbort = 0;
      await assert.rejects(
        () =>
          workerProvider.queryTableSnapshotStream(
            { schema: "public", table: tbl, replica: "full" },
            async () => {
              batchesSeenOnAbort++;
              await new Promise<void>((r) => setImmediate(r));
              if (batchesSeenOnAbort === 2) {
                throw new SnapshotWalBufferOverflowError("overflow on batch 2");
              }
            },
            2
          ),
        (err: unknown) =>
          err instanceof Error && err.message.includes("overflow on batch 2")
      );
      assert.ok(
        batchesSeenOnAbort <= 5,
        `expected streamAbort credit window to stop worker early (<= 5 batches), saw ${batchesSeenOnAbort}`
      );
    } finally {
      await workerProvider.close();
      await admin.query(`DROP TABLE IF EXISTS public."${tbl}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  it("caps concurrent pending snapshots with HTTP 503, routes WAL only to matching table buffers, and detaches overflowed buffers immediately", async () => {
    const otherRel: RelationInfo = {
      oid: 9699,
      schema: "public",
      table: "other_events",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
        { name: "payload", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };

    const releaseCallbacks: Array<() => void> = [];
    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        if (t === "readings") return readingsRel;
        if (t === "other_events") return otherRel;
        return null;
      },
      async queryTableSnapshot(def) {
        await new Promise<void>((resolve) => {
          releaseCallbacks.push(resolve);
        });
        return {
          relation: def.table === "other_events" ? otherRel : readingsRel,
          lsn: 10n,
          rows: [],
        };
      },
    };

    const manager = new LiveQueryManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider,
      maxConcurrentSnapshots: 2,
      // No waiting in line (#163): a 3rd snapshot is refused at once, which this test checks.
      snapshotQueueWaitMs: 0,
      maxSnapshotWalBufferBytes: 1500,
    });
    const handler = createLiveQueryHttpHandler({ liveQueryManager: manager });

    try {
      // Launch 2 distinct pending snapshots (`sensor_id = 1` and `sensor_id = 2`)
      const req1 = handler(
        new Request(
          "http://localhost/v1/query?sql=" +
            encodeURIComponent("SELECT id FROM readings WHERE sensor_id = 1") +
            "&format=rows"
        )
      );
      const req2 = handler(
        new Request(
          "http://localhost/v1/query?sql=" +
            encodeURIComponent("SELECT id FROM readings WHERE sensor_id = 2") +
            "&format=rows"
        )
      );

      // Wait until both snapshot queries are parked in flight
      while (releaseCallbacks.length < 2) {
        await new Promise<void>((r) => setTimeout(r, 5));
      }
      assert.equal(manager.getInFlightWalBufferStats().activeBuffers, 2);

      // Deduplicated request for an ALREADY in-flight query key (`sensor_id = 1`) coalesces without hitting 503
      const req1Dup = handler(
        new Request(
          "http://localhost/v1/query?sql=" +
            encodeURIComponent("SELECT id FROM readings WHERE sensor_id = 1") +
            "&format=rows"
        )
      );

      // 3rd distinct concurrent snapshot (`sensor_id = 3`) is rejected immediately with 503 Retry-After: 1
      const res3 = await handler(
        new Request(
          "http://localhost/v1/query?sql=" +
            encodeURIComponent("SELECT id FROM readings WHERE sensor_id = 3") +
            "&format=rows"
        )
      );
      assert.equal(res3.status, 503);
      assert.equal(res3.headers.get("retry-after"), "1");
      assert.equal(manager.getInFlightWalBufferStats().activeBuffers, 2);

      // Unrelated table WAL commits (`other_events`) buffer 0 bytes and do NOT overflow `readings` buffers
      for (let i = 1; i <= 20; i++) {
        await manager.applyTransaction({
          xid: 100 + i,
          lsn: BigInt(100 + i),
          commitTimestampUs: 1000n,
          changes: [
            {
              kind: "insert",
              relation: otherRel,
              newRow: { id: i, payload: "x".repeat(400) },
            },
          ],
        });
      }
      assert.equal(manager.getInFlightWalBufferStats().activeBuffers, 2);
      assert.equal(manager.getInFlightWalBufferStats().totalBufferedBytes, 0);

      // Overflowing buffer #1 (`sensor_id = 1`) detaches it from `inFlightWalBuffers` IMMEDIATELY
      // even BEFORE its stalled snapshot Promise resolves!
      await manager.applyTransaction({
        xid: 500,
        lsn: 500n,
        commitTimestampUs: 2000n,
        changes: [
          {
            kind: "insert",
            relation: readingsRel,
            newRow: {
              id: 99,
              sensor_id: 1,
              score: 10,
              big_seq: "1",
              label: "y".repeat(2000),
              active: true,
            },
          },
        ],
      });
      assert.equal(
        manager.getInFlightWalBufferStats().activeBuffers,
        1,
        "Overflowed buffer must unregister immediately before snapshot I/O settles"
      );

      // Release both parked snapshots: #1 (and its duplicate) return 503, #2 succeeds with 200 and LSN 500!
      while (releaseCallbacks.length > 0) {
        releaseCallbacks.shift()!();
      }
      const [res1, res1Dup, res2] = await Promise.all([req1, req1Dup, req2]);
      assert.equal(res1.status, 503);
      assert.equal(res1Dup.status, 503);
      assert.equal(res2.status, 200);
      assert.equal(manager.getInFlightWalBufferStats().activeBuffers, 0);
    } finally {
      while (releaseCallbacks.length > 0) {
        releaseCallbacks.shift()!();
      }
      manager.close();
    }
  });

  it("charges MIN/MAX extrema candidate writes against maxQueryWorkBudget across single and multi-batch snapshots", async () => {
    const rows: RowData[] = Array.from({ length: 200 }, (_, i) => ({
      id: i + 1,
      sensor_id: 1,
      score: i + 1,
      big_seq: String(i + 1),
      label: `val-${String(i).padStart(4, "0")}-${"x".repeat(1024)}`,
      active: true,
    }));

    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        return t === "readings" ? readingsRel : null;
      },
      async queryTableSnapshot() {
        return { relation: readingsRel, lsn: 10n, rows };
      },
      async queryTableSnapshotStream(_def, onRowsBatch, batchSize = 5) {
        const meta = { relation: readingsRel, lsn: 10n };
        for (let i = 0; i < rows.length; i += batchSize) {
          await onRowsBatch(rows.slice(i, i + batchSize), meta);
        }
        return meta;
      },
    };

    // Even with tiny 5-row batches (testing cumulative materialized extrema budget) and a 1-row summary output,
    // 250 MIN(...) expressions over 1 KiB values must trip `maxQueryWorkBudget` with HTTP 400 and leave 0 persisted handles!
    const manager = new LiveQueryManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider,
      snapshotBatchSize: 5,
      maxQueryWorkBudget: 50_000,
    });
    const handler = createLiveQueryHttpHandler({ liveQueryManager: manager });

    try {
      const exprs = Array.from(
        { length: 250 },
        (_, i) => `MIN(label || '${i}') AS m${i}`
      ).join(", ");
      const res = await handler(
        new Request("http://localhost/v1/query", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            sql: `SELECT ${exprs} FROM readings`,
            format: "rows",
          }),
        })
      );
      assert.equal(res.status, 400);
      const body = (await res.json()) as { message: string };
      assert.match(body.message, /budget/i);
      assert.equal(manager.listActiveHandles().length, 0);
    } finally {
      manager.close();
    }
  });
});
