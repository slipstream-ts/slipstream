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
      server.liveQueryManager.compactQuery(handle, {
        keepTailCount: 3,
        purgeTombstones: true,
      });
      assert.notEqual(inst.getMinValidOffset(), "-1");

      const staleRes = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent(sql)}&params=${encodeURIComponent("[1]")}&handle=${handle}&offset=${snapOffset}`
      );
      assert.equal(staleRes.status, 409);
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

    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        return t === "metrics" ? metricsRel : null;
      },
      async queryTableSnapshot() {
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
});
