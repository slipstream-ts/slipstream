/**
 * Disk & Write-Amplification Hardening Verification Suite for `/v1/query`:
 * 1. Automatic `ShapeLogStore` compaction (`autoCompactThreshold`, `autoCompactKeepTail`) with
 *    hysteresis & `minValidOffset` `409 must-refetch` enforcement after `purgeTombstones: true`
 * 2. Hard disk eviction (`abandonedQueryTtlMs` / `evictAbandonedQueries`) reclaiming `ShapeLogStore`
 *    logs & rows for abandoned queries while protecting active SSE/long-poll waiters
 * 3. Zero-duplicate `ivm_base_rows` elision on `REPLICA IDENTITY FULL` tables (preserving >=96-char
 *    TOAST-candidate rows and `O(1)` single-table `TRUNCATE` resets including global `COUNT(*)=0`)
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import {
  CHUNK_LAST_OFFSET_HEADER,
  LiveQueryManager,
  MemoryShapeLogStore,
  SHAPE_HANDLE_HEADER,
  SqliteShapeLogStore,
  startElectricServer,
  type RelationInfo,
  type RowData,
  type SnapshotProvider,
} from "../src/index.ts";
import { createLiveQuery } from "../src/client/index.ts";

const metricsRel: RelationInfo = {
  oid: 9501,
  schema: "public",
  table: "metrics",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
    { name: "org_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "hits", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "notes", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

describe("Live SQL Disk & Write-Amplification Hardening", () => {
  it("auto-compacts ShapeLogStore history with hysteresis and enforces 409 must-refetch on purged tombstone offsets", async () => {
    const tmpDir = fs.mkdtempSync(
      path.join(os.tmpdir(), "electric-ts-live-compact-")
    );
    const dbPath = path.join(tmpDir, "shapes.db");
    const store = new SqliteShapeLogStore(dbPath);

    let currentHits = 1;
    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        return t === "metrics" ? metricsRel : null;
      },
      async queryTableSnapshot() {
        return {
          relation: metricsRel,
          lsn: 10n,
          rows: [{ id: 1, org_id: 1, hits: currentHits, notes: "ok" }],
        };
      },
    };

    const server = await startElectricServer({
      port: 0,
      store,
      snapshotProvider,
      autoCompactThreshold: 40,
      autoCompactKeepTail: 8,
      sseTimeoutMs: 1_500,
      livePollTimeoutMs: 1_500,
    });

    try {
      const sql = `SELECT org_id, SUM(hits) AS total_hits FROM metrics WHERE org_id = $1 GROUP BY org_id`;
      const initRes = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent(sql)}&params=${encodeURIComponent("[1]")}&offset=-1`
      );
      assert.equal(initRes.status, 200);
      const handle = initRes.headers.get(SHAPE_HANDLE_HEADER)!;
      const snapOffset = initRes.headers.get(CHUNK_LAST_OFFSET_HEADER)!;

      // Apply 200 consecutive updates to the group aggregate:
      // Without auto-compaction, `shape_log` would grow to 202 entries; with `autoCompactThreshold: 40`,
      // it compacts automatically whenever crossing the hysteresis threshold!
      for (let i = 1; i <= 200; i++) {
        const prevHits = currentHits;
        currentHits = prevHits + 1;
        await server.liveQueryManager.applyTransaction({
          xid: 100 + i,
          lsn: BigInt(100 + i),
          commitTimestampUs: BigInt(1000 + i),
          changes: [
            {
              kind: "update",
              relation: metricsRel,
              oldRow: { id: 1, org_id: 1, hits: prevHits, notes: "ok" },
              keyRow: null,
              newRow: { id: 1, org_id: 1, hits: currentHits, notes: "ok" },
              unchangedToastColumns: new Set(),
            },
          ],
        });
      }

      const inst = server.liveQueryManager.getByHandle(handle)!;
      assert.equal(inst.getLogEntryCount() < 45, true);
      assert.deepEqual(inst.getCurrentOrderedRows(), [
        { org_id: 1, total_hits: 201 },
      ]);

      // Fresh `LiveQuery` client (`offset=-1`) syncs across chunk boundaries and materializes the exact latest value!
      const abort = new AbortController();
      const lq = createLiveQuery<{ org_id: number; total_hits: number }>({
        url: `${server.url}/v1/query`,
        sql,
        params: [1],
        signal: abort.signal,
      });
      try {
        const syncedRows = await lq.waitForUpToDate();
        assert.deepEqual(syncedRows, [{ org_id: 1, total_hits: 201 }]);
      } finally {
        abort.abort();
      }

      // Explicit `purgeTombstones: true` advances `minValidOffset`, returning 409 must-refetch to ancient offsets
      const caughtUpOffset = inst.getLatestOffset();
      server.liveQueryManager.compactQuery(handle, {
        keepTailCount: 3,
        purgeTombstones: true,
      });
      assert.notEqual(inst.getMinValidOffset(), "-1");

      // Caught-up tail client continues cleanly without 409
      const tailRes = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent(sql)}&params=${encodeURIComponent("[1]")}&handle=${handle}&offset=${caughtUpOffset}`
      );
      assert.equal(tailRes.status, 200);

      // Fresh / refetching `LiveQuery` client (`offset=-1`) AFTER `purgeTombstones: true` (both with tail and `keepTailCount: 0`)
      // completes initial sync pagination cleanly without entering any 409 refetch loop!
      for (const postPurgeKeepTail of [3, 0]) {
        if (postPurgeKeepTail === 0) {
          server.liveQueryManager.compactQuery(handle, {
            keepTailCount: 0,
            purgeTombstones: true,
          });
        }
        const abortFresh = new AbortController();
        const lqAfterPurge = createLiveQuery<{
          org_id: number;
          total_hits: number;
        }>({
          url: `${server.url}/v1/query`,
          sql,
          params: [1],
          subscribe: false,
          signal: abortFresh.signal,
        });
        try {
          const rowsAfterPurge = await lqAfterPurge.waitForUpToDate();
          assert.deepEqual(rowsAfterPurge, [{ org_id: 1, total_hits: 201 }]);
        } finally {
          abortFresh.abort();
        }
      }

      // A client behind the purge gets 409 must-refetch. The 409 names another handle (issue 157):
      // the query is started over, so this comes last.
      const staleRes = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent(sql)}&params=${encodeURIComponent("[1]")}&handle=${handle}&offset=${snapOffset}`
      );
      assert.equal(staleRes.status, 409);
      assert.notEqual(staleRes.headers.get("electric-handle"), handle);
    } finally {
      await server.stop();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("evicts abandoned queries completely from ShapeLogStore on disk while protecting active waiters and issuing 409 on late reconnect", async () => {
    const tmpDir = fs.mkdtempSync(
      path.join(os.tmpdir(), "electric-ts-live-evict-")
    );
    const dbPath = path.join(tmpDir, "shapes.db");
    const store = new SqliteShapeLogStore(dbPath);

    let pauseWakeSnapshot: (() => Promise<void>) | null = null;
    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        return t === "metrics" ? metricsRel : null;
      },
      async queryTableSnapshot() {
        if (pauseWakeSnapshot) {
          await pauseWakeSnapshot();
        }
        return {
          relation: metricsRel,
          lsn: 10n,
          rows: [
            { id: 1, org_id: 10, hits: 5, notes: "a" },
            { id: 2, org_id: 20, hits: 9, notes: "b" },
          ],
        };
      },
    };

    const server = await startElectricServer({
      port: 0,
      store,
      snapshotProvider,
      abandonedQueryTtlMs: 1_000,
      sseTimeoutMs: 1_500,
      livePollTimeoutMs: 1_500,
    });

    const abortActive = new AbortController();
    let activeWaitPromise: Promise<unknown> | null = null;

    try {
      const sql = `SELECT id, hits FROM metrics WHERE org_id = $1`;
      const qAbandoned = (
        await server.liveQueryManager.getOrCreateQuery({ sql, params: [10] })
      ).instance;
      const qWatched = (
        await server.liveQueryManager.getOrCreateQuery({ sql, params: [20] })
      ).instance;

      const abandonedHandle = qAbandoned.handle;
      const watchedHandle = qWatched.handle;

      // Attach a live waiter to `qWatched` so it must NEVER be evicted
      activeWaitPromise = qWatched.waitForChanges(
        qWatched.getLatestOffset(),
        5_000,
        abortActive.signal
      );

      assert.notEqual(store.getShapeMeta(abandonedHandle), null);
      assert.notEqual(store.getShapeMeta(watchedHandle), null);

      const evictedCount = server.liveQueryManager.evictAbandonedQueries(
        Date.now() + 5_000
      );
      assert.equal(evictedCount, 1);

      // Abandoned handle's disk rows & logs are 100% deleted; watched handle is untouched!
      assert.equal(store.getShapeMeta(abandonedHandle), null);
      assert.equal(store.getEntryCount(abandonedHandle), 0);
      assert.notEqual(store.getShapeMeta(watchedHandle), null);

      // Late client reconnecting with evicted `abandonedHandle` cleanly gets 409 must-refetch + fresh handle!
      const reconnectRes = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent(sql)}&params=${encodeURIComponent("[10]")}&handle=${abandonedHandle}&offset=0_0`
      );
      assert.equal(reconnectRes.status, 409);
      const freshHandle = reconnectRes.headers.get(SHAPE_HANDLE_HEADER);
      assert.ok(freshHandle && freshHandle !== abandonedHandle);

      // Verify in-flight wake protection: a hibernated DBSP query currently mid-wake (`inflightWakes`)
      // must NEVER be evicted underneath the reconnecting request when `evictAbandonedQueries` sweeps!
      const wakingSql = `SELECT org_id, SUM(hits) AS total FROM metrics WHERE org_id = $1 GROUP BY org_id`;
      const qHib = (
        await server.liveQueryManager.getOrCreateQuery({
          sql: wakingSql,
          params: [10],
        })
      ).instance;
      const hibHandle = qHib.handle;
      assert.equal(server.liveQueryManager.hibernateQuery(hibHandle), true);
      assert.equal(qHib.isHibernated(), true);

      let releaseBarrier!: () => void;
      let notifySnapshotEntered!: () => void;
      const snapshotEntered = new Promise<void>((r) => {
        notifySnapshotEntered = r;
      });
      pauseWakeSnapshot = () => {
        notifySnapshotEntered();
        return new Promise<void>((r) => {
          releaseBarrier = r;
        });
      };

      const wakeReqPromise = server.liveQueryManager.getOrCreateQuery({
        sql: wakingSql,
        params: [10],
        handle: hibHandle,
      });
      await snapshotEntered;

      // Sweep far in the future (`+60s`) while `hibHandle` is mid-wake (and `qWatched` still has its waiter;
      // note `freshHandle` from the 409 above has no waiter, so ONLY `freshHandle` should be evicted!)
      const sweptDuringWake = server.liveQueryManager.evictAbandonedQueries(
        Date.now() + 60_000
      );
      assert.equal(sweptDuringWake, 1);
      assert.notEqual(store.getShapeMeta(hibHandle), null);

      pauseWakeSnapshot = null;
      releaseBarrier();
      const wokeRes = await wakeReqPromise;
      assert.equal(wokeRes.handleStale, false);
      assert.equal(wokeRes.instance.handle, hibHandle);
      assert.deepEqual(wokeRes.instance.getCurrentOrderedRows(), [
        { org_id: 10, total: 5 },
      ]);
    } finally {
      abortActive.abort();
      await activeWaitPromise?.catch(() => {});
      await server.stop();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("elides ivm_base_rows disk storage for compact REPLICA IDENTITY FULL rows while preserving TOAST-sized rows and O(1) TRUNCATE", async () => {
    const longToastNote = "T".repeat(160); // >= 96 chars -> stored for unchangedToastColumns safety
    const initialRows: RowData[] = Array.from({ length: 200 }, (_, idx) => ({
      id: idx + 1,
      org_id: 1,
      hits: 10,
      notes: idx === 0 ? longToastNote : "short",
    }));

    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        return t === "metrics" ? metricsRel : null;
      },
      async queryTableSnapshot() {
        return { relation: metricsRel, lsn: 10n, rows: initialRows };
      },
    };

    const manager = new LiveQueryManager({
      store: new MemoryShapeLogStore(),
      snapshotProvider,
    });

    try {
      const grouped = (
        await manager.getOrCreateQuery({
          sql: `SELECT org_id, COUNT(*) AS cnt, SUM(hits) AS total, MAX(length(notes)) AS max_note_len FROM metrics GROUP BY org_id`,
        })
      ).instance;

      const globalCount = (
        await manager.getOrCreateQuery({
          sql: `SELECT COUNT(*) AS cnt FROM metrics`,
        })
      ).instance;

      assert.deepEqual(grouped.getCurrentOrderedRows(), [
        { org_id: 1, cnt: 200, total: 2000, max_note_len: 160 },
      ]);
      assert.deepEqual(globalCount.getCurrentOrderedRows(), [{ cnt: 200 }]);

      // Verify compact rows (id=2..200) were NOT written to `ivm_base_rows`, while TOAST candidate (id=1) WAS stored!
      const ivmStore = manager.getIvmStore();
      assert.notEqual(
        ivmStore.getBaseRow(grouped.handle, "public.metrics", "PK|D:1"),
        null
      );
      assert.equal(
        ivmStore.getBaseRow(grouped.handle, "public.metrics", "PK|D:2"),
        null
      );
      assert.equal(
        ivmStore.getBaseRow(globalCount.handle, "public.metrics", "PK|D:2"),
        null
      );

      // 1. Update id=1 with `unchangedToastColumns: Set(["notes"])` -> reconstructs 160-char TOAST note!
      await manager.applyTransaction({
        xid: 21,
        lsn: 21n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "update",
            relation: metricsRel,
            oldRow: { id: 1, org_id: 1, hits: 10 },
            keyRow: null,
            newRow: { id: 1, org_id: 1, hits: 25 },
            unchangedToastColumns: new Set(["notes"]),
          },
        ],
      });

      assert.deepEqual(grouped.getCurrentOrderedRows(), [
        { org_id: 1, cnt: 200, total: 2015, max_note_len: 160 },
      ]);

      // 2. O(1) single-table TRUNCATE resets both grouped (to `[]`) and global `COUNT(*)` (to `[{ cnt: 0 }]`) without `ivm_base_rows`!
      await manager.applyTransaction({
        xid: 22,
        lsn: 22n,
        commitTimestampUs: 2000n,
        changes: [
          {
            kind: "truncate",
            relations: [metricsRel],
            cascade: false,
            restartIdentity: false,
          },
        ],
      });

      assert.deepEqual(grouped.getCurrentOrderedRows(), []);
      assert.deepEqual(globalCount.getCurrentOrderedRows(), [{ cnt: 0 }]);

      // 3. Atomic TRUNCATE + post-truncate INSERT in one WAL transaction
      await manager.applyTransaction({
        xid: 23,
        lsn: 23n,
        commitTimestampUs: 3000n,
        changes: [
          {
            kind: "truncate",
            relations: [metricsRel],
            cascade: false,
            restartIdentity: false,
          },
          {
            kind: "insert",
            relation: metricsRel,
            newRow: { id: 500, org_id: 1, hits: 42, notes: "fresh" },
          },
        ],
      });

      assert.deepEqual(grouped.getCurrentOrderedRows(), [
        { org_id: 1, cnt: 1, total: 42, max_note_len: 5 },
      ]);
      assert.deepEqual(globalCount.getCurrentOrderedRows(), [{ cnt: 1 }]);
    } finally {
      manager.close();
    }
  });

  it("scales automatic compaction hysteresis geometrically with retained log cardinality (O(1) amortized cost)", async () => {
    const tmpDir = fs.mkdtempSync(
      path.join(os.tmpdir(), "electric-ts-live-geom-compact-")
    );
    const dbPath = path.join(tmpDir, "shapes.db");
    const store = new SqliteShapeLogStore(dbPath);

    let compactCalls = 0;
    const origCompact = store.compact.bind(store);
    store.compact = (handle, opts) => {
      compactCalls++;
      return origCompact(handle, opts);
    };

    // High-cardinality initial snapshot: 200 distinct rows (>> autoCompactThreshold = 40)
    const initialRows: RowData[] = [];
    for (let i = 1; i <= 200; i++) {
      initialRows.push({ id: i, org_id: 1, hits: i, notes: "seed" });
    }

    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        return t === "metrics" ? metricsRel : null;
      },
      async queryTableSnapshot() {
        return {
          relation: metricsRel,
          lsn: 10n,
          rows: initialRows,
        };
      },
    };

    const manager = new LiveQueryManager({
      store,
      snapshotProvider,
      autoCompactThreshold: 40,
      autoCompactKeepTail: 8,
    });

    try {
      const { instance } = await manager.getOrCreateQuery({
        sql: `SELECT id, hits FROM metrics WHERE org_id = 1`,
      });
      // Initial retained entries = 200 rows + 1 snapshot-end = 201.
      // Geometric hysteresis schedules the first compaction at 2 * 201 = 402 (not 201 + 40 = 241!).
      assert.equal(instance.getLogEntryCount(), 201);
      assert.equal(compactCalls, 0);

      // 150 updates -> 201 + 150 = 351 entries (< 402): ZERO compactions triggered!
      for (let i = 1; i <= 150; i++) {
        await manager.applyTransaction({
          xid: 100 + i,
          lsn: BigInt(100 + i),
          commitTimestampUs: BigInt(1000 + i),
          changes: [
            {
              kind: "update",
              relation: metricsRel,
              oldRow: { id: 1, org_id: 1, hits: i === 1 ? 1 : 1000 + i - 1, notes: "seed" },
              keyRow: null,
              newRow: { id: 1, org_id: 1, hits: 1000 + i, notes: "seed" },
              unchangedToastColumns: new Set(),
            },
          ],
        });
      }
      assert.equal(compactCalls, 0);

      // Next 51 updates reach 402 -> triggers EXACTLY ONE compaction (down to ~209 retained entries),
      // which schedules the next compaction at 2 * 209 = 418 (not 209 + 20 = 229!).
      for (let i = 151; i <= 201; i++) {
        await manager.applyTransaction({
          xid: 100 + i,
          lsn: BigInt(100 + i),
          commitTimestampUs: BigInt(1000 + i),
          changes: [
            {
              kind: "update",
              relation: metricsRel,
              oldRow: { id: 1, org_id: 1, hits: 1000 + i - 1, notes: "seed" },
              keyRow: null,
              newRow: { id: 1, org_id: 1, hits: 1000 + i, notes: "seed" },
              unchangedToastColumns: new Set(),
            },
          ],
        });
      }
      assert.equal(compactCalls, 1);
      const retainedAfterFirst = instance.getLogEntryCount();
      assert.equal(retainedAfterFirst <= 210, true);

      // Another 150 updates (well past the old fixed +20 step!) must trigger ZERO additional compactions!
      for (let i = 202; i <= 351; i++) {
        await manager.applyTransaction({
          xid: 100 + i,
          lsn: BigInt(100 + i),
          commitTimestampUs: BigInt(1000 + i),
          changes: [
            {
              kind: "update",
              relation: metricsRel,
              oldRow: { id: 1, org_id: 1, hits: 1000 + i - 1, notes: "seed" },
              keyRow: null,
              newRow: { id: 1, org_id: 1, hits: 1000 + i, notes: "seed" },
              unchangedToastColumns: new Set(),
            },
          ],
        });
      }
      assert.equal(compactCalls, 1);
    } finally {
      manager.close();
      store.close();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("recovers atomically across SQLite restarts if a process crashes mid-way through compact(..., { purgeTombstones: true })", async () => {
    for (const crashPoint of ["after-delete-target", "mid-target-batches"] as const) {
      const tmpDir = fs.mkdtempSync(
        path.join(os.tmpdir(), `electric-ts-purge-crash-${crashPoint}-`)
      );
      const dbPath = path.join(tmpDir, "shapes.db");

      // Multi-batch snapshot (> 2,000 rows so target rewrite spans multiple `appendBatch` commits)
      const initialRows: RowData[] = [];
      for (let i = 1; i <= 2100; i++) {
        initialRows.push({ id: i, org_id: 1, hits: i, notes: "seed" });
      }

      const snapshotProvider: SnapshotProvider = {
        async getRelationInfo(_s, t) {
          return t === "metrics" ? metricsRel : null;
        },
        async queryTableSnapshot() {
          return {
            relation: metricsRel,
            lsn: 10n,
            rows: initialRows,
          };
        },
      };

      const sql = `SELECT id, hits FROM metrics WHERE org_id = $1`;
      let handle = "";
      let ancientSnapOffset = "";
      let caughtUpTailOffset = "";

      // Generation 1: build 2,100-row query, apply WAL deletes + tail updates, then simulate crash mid-rewrite
      const store1 = new SqliteShapeLogStore(dbPath);
      const manager1 = new LiveQueryManager({
        store: store1,
        snapshotProvider,
        autoCompactThreshold: 0,
      });

      try {
        const created = await manager1.getOrCreateQuery({
          sql,
          params: [1],
        });
        handle = created.instance.handle;
        ancientSnapOffset = created.instance.getSnapshotEndOffset();

        // Delete row 1 (creates a tombstone in the head) and update rows 2 & 3 (retained tail)
        await manager1.applyTransaction({
          xid: 101,
          lsn: 101n,
          commitTimestampUs: 1001n,
          changes: [
            {
              kind: "delete",
              relation: metricsRel,
              oldRow: { id: 1, org_id: 1, hits: 1, notes: "seed" },
              keyRow: null,
            },
          ],
        });
        await manager1.applyTransaction({
          xid: 102,
          lsn: 102n,
          commitTimestampUs: 1002n,
          changes: [
            {
              kind: "update",
              relation: metricsRel,
              oldRow: { id: 2, org_id: 1, hits: 2, notes: "seed" },
              keyRow: null,
              newRow: { id: 2, org_id: 1, hits: 2222, notes: "seed" },
              unchangedToastColumns: new Set(),
            },
          ],
        });
        caughtUpTailOffset = created.instance.getLatestOffset();

        // Inject deterministic crash fault ONLY when rewriting the live `handle` (after staging committed)
        const origDelete = store1.deleteShape.bind(store1);
        const origAppend = store1.appendBatch.bind(store1);
        let targetAppends = 0;

        store1.deleteShape = (h) => {
          origDelete(h);
          if (crashPoint === "after-delete-target" && h === handle) {
            throw new Error("SIMULATED_SIGKILL_AFTER_DELETE_SHAPE");
          }
        };
        store1.appendBatch = (h, entries, muts, latest, opts) => {
          origAppend(h, entries, muts, latest, opts);
          if (crashPoint === "mid-target-batches" && h === handle) {
            targetAppends++;
            if (targetAppends === 1) {
              // First 2,000-row batch committed; remaining 99 rows, snapshot-end, shape_rows & tail NOT written!
              throw new Error("SIMULATED_SIGKILL_MID_APPEND_BATCH");
            }
          }
        };

        assert.throws(() => {
          manager1.compactQuery(handle, {
            keepTailCount: 1,
            purgeTombstones: true,
          });
        }, /SIMULATED_SIGKILL/);
      } finally {
        manager1.close();
        store1.close();
      }

      // Generation 2: restart server on the crashed `shapes.db` (with 0 Postgres snapshot queries needed!)
      const failingSnapshotProvider: SnapshotProvider = {
        async getRelationInfo(_s, t) {
          return t === "metrics" ? metricsRel : null;
        },
        async queryTableSnapshot() {
          throw new Error("Must recover directly from staged SQLite state without resnapshotting Postgres");
        },
      };

      const store2 = new SqliteShapeLogStore(dbPath);
      const server2 = await startElectricServer({
        port: 0,
        store: store2,
        snapshotProvider: failingSnapshotProvider,
        liveQueryRehydrateMode: "persisted",
        autoCompactThreshold: 0,
        sseTimeoutMs: 1_500,
        livePollTimeoutMs: 1_500,
      });

      try {
        await server2.liveQueryManager.ensureRehydrated();

        // Staging/commit journal handles are cleaned up and `handle` is 100% intact
        assert.deepEqual(store2.listHandles(), [handle]);
        const recovered = server2.liveQueryManager.getByHandle(handle)!;
        assert.ok(recovered);
        assert.equal(recovered.getCurrentOrderedRows().length, 2099);

        // Ancient pre-purge offset is still behind the purge (a request there starts the query
        // over under another handle, which needs Postgres); caught-up tail client gets 200 OK
        assert.equal(recovered.isOffsetBelowPurgedWatermark(ancientSnapOffset), true);

        const tailRes = await fetch(
          `${server2.url}/v1/query?sql=${encodeURIComponent(sql)}&params=${encodeURIComponent("[1]")}&handle=${handle}&offset=${caughtUpTailOffset}`
        );
        assert.equal(tailRes.status, 200);

        // Fresh client (`offset=-1`) syncs all 2,099 surviving rows with updated `id=2` and deleted `id=1`!
        const abort = new AbortController();
        const lq = createLiveQuery<{ id: number; hits: number }>({
          url: `${server2.url}/v1/query`,
          sql,
          params: [1],
          subscribe: false,
          signal: abort.signal,
        });
        try {
          const syncedRows = await lq.waitForUpToDate();
          assert.equal(syncedRows.length, 2099);
          assert.equal(
            syncedRows.some((r) => r.id === 1),
            false
          );
          const row2 = syncedRows.find((r) => r.id === 2);
          assert.deepEqual(row2, { id: 2, hits: 2222 });
        } finally {
          abort.abort();
        }
      } finally {
        await server2.stop();
        fs.rmSync(tmpDir, { recursive: true, force: true });
      }
    }
  });

  it("protects backpressured SSE drains from abandoned-query eviction and emits must-refetch if purgeTombstones advances past the SSE cursor", async () => {
    const initialRows: RowData[] = [];
    for (let i = 1; i <= 2500; i++) {
      initialRows.push({ id: i, org_id: 1, hits: i, notes: "seed" });
    }
    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        return t === "metrics" ? metricsRel : null;
      },
      async queryTableSnapshot() {
        return {
          relation: metricsRel,
          lsn: 10n,
          rows: initialRows,
        };
      },
    };

    const server = await startElectricServer({
      port: 0,
      listenHttp: false,
      snapshotProvider,
      autoCompactThreshold: 0,
      sseTimeoutMs: 5_000,
    });

    try {
      const sql = `SELECT id, hits FROM metrics WHERE org_id = 1`;
      const created = await server.liveQueryManager.getOrCreateQuery({ sql });
      const handle = created.instance.handle;

      // Add a delete + tail updates after initial snapshot so `purgeTombstones: true` advances watermark
      await server.liveQueryManager.applyTransaction({
        xid: 201,
        lsn: 201n,
        commitTimestampUs: 2001n,
        changes: [
          {
            kind: "delete",
            relation: metricsRel,
            oldRow: { id: 1, org_id: 1, hits: 1, notes: "seed" },
            keyRow: null,
          },
        ],
      });
      await server.liveQueryManager.applyTransaction({
        xid: 202,
        lsn: 202n,
        commitTimestampUs: 2002n,
        changes: [
          {
            kind: "update",
            relation: metricsRel,
            oldRow: { id: 2, org_id: 1, hits: 2, notes: "seed" },
            keyRow: null,
            newRow: { id: 2, org_id: 1, hits: 99, notes: "seed" },
            unchangedToastColumns: new Set(),
          },
        ],
      });

      // Open an SSE stream from `"0_0"` so it hits backpressure mid-drain (`2,500` items > `highWaterMark: 4 * 256`)
      const sseRes = await server.handler(
        new Request(
          `http://127.0.0.1:3000/v1/query?sql=${encodeURIComponent(sql)}&handle=${handle}&offset=0_0&live=true&live_sse=true`
        )
      );
      assert.equal(sseRes.status, 200);
      await new Promise((r) => setTimeout(r, 40));

      // 1. Active backpressured SSE stream must NOT be evicted or hibernated even with `ttlOverrideMs = 0`!
      assert.equal(created.instance.hasActiveConsumers(), true);
      assert.equal(
        server.liveQueryManager.evictAbandonedQueries(Date.now() + 60_000, 0),
        0
      );
      assert.equal(created.instance.isInvalidated(), false);

      // 2. Purge tombstones while SSE stream is paused mid-drain -> advances `minValidOffset` past `cursorOffset`
      server.liveQueryManager.compactQuery(handle, {
        keepTailCount: 1,
        purgeTombstones: true,
      });

      // Resume reading SSE stream -> must emit `must-refetch` and close cleanly!
      const reader = sseRes.body!.getReader();
      const decoder = new TextDecoder();
      let sseText = "";
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        sseText += decoder.decode(value, { stream: true });
      }
      assert.match(sseText, /"control":"must-refetch"/);
      assert.equal(created.instance.hasActiveConsumers(), false);
    } finally {
      await server.stop();
    }
  });

  it("preserves configured maxQueryWorkBudget across TRUNCATE circuit resets on REPLICA IDENTITY FULL tables", async () => {
    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        return t === "metrics" ? metricsRel : null;
      },
      async queryTableSnapshot() {
        return {
          relation: metricsRel,
          lsn: 10n,
          rows: [{ id: 1, org_id: 1, hits: 5, notes: "seed" }],
        };
      },
    };

    const isolatedErrors: Error[] = [];
    const manager = new LiveQueryManager({
      store: new MemoryShapeLogStore(),
      snapshotProvider,
      maxQueryWorkBudget: 4,
      onQueryError: (_h, err) => isolatedErrors.push(err),
    });

    try {
      // Stateful single-table `GROUP BY` over `metricsRel` (`replicaIdentity: "f"` -> elided base-row fence!)
      const { instance } = await manager.getOrCreateQuery({
        sql: `SELECT org_id, COUNT(*) AS cnt FROM metrics GROUP BY org_id`,
      });
      assert.deepEqual(instance.getCurrentOrderedRows(), [
        { org_id: 1, cnt: 1 },
      ]);

      // Apply TRUNCATE (recompiles the stateful single-table circuit via `resetSingleTableCircuitOnTruncate`)
      await manager.applyTransaction({
        xid: 11,
        lsn: 11n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "truncate",
            relations: [metricsRel],
            cascade: false,
            restartIdentity: false,
          },
        ],
      });
      assert.deepEqual(instance.getCurrentOrderedRows(), []);
      assert.equal(instance.isInvalidated(), false);

      // Insert 6 distinct groups in one tx (> `maxQueryWorkBudget: 4`) -> must trip the preserved budget!
      await manager.applyTransaction({
        xid: 12,
        lsn: 12n,
        commitTimestampUs: 2000n,
        changes: Array.from({ length: 6 }, (_, i) => ({
          kind: "insert" as const,
          relation: metricsRel,
          newRow: { id: i + 10, org_id: i + 10, hits: 1, notes: "post-trunc" },
        })),
      });

      assert.equal(
        instance.isInvalidated(),
        true,
        "Recompiled circuit after TRUNCATE must preserve custom maxQueryWorkBudget"
      );
      assert.equal(isolatedErrors.length, 1);
      assert.match(isolatedErrors[0]!.message, /budget|cardinality/i);
    } finally {
      manager.close();
    }
  });
});
