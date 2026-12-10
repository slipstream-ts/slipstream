/**
 * `SqliteIvmStateStore` & SQLite-Backed DBSP Operators (`node:sqlite` `DatabaseSync`).
 *
 * Moves stateful Incremental View Maintenance (IVM) operator indexes out of V8 JS `Map`s
 * into native C++ SQLite `WITHOUT ROWID` B-trees (paged to disk or off-heap `:memory:`):
 * - Zero-copy C++ `JSON.stringify`/`JSON.parse` fast-path codec + pure-JS 128-bit compact hashing
 * - Single-pass SQLite `INSERT ... ON CONFLICT DO UPDATE ... RETURNING` statements
 * - **True `O(1)` Algebraic Ring Group-By (`ivm_group_acc`)** for `COUNT`, `SUM`, `AVG`,
 *   `BOOL_AND`/`EVERY`, `BOOL_OR` (1 accumulator row per group instead of storing/scanning `N` input rows!)
 * - **True `O(1)` Integer-Counter `EXISTS` Summary** (`createSqliteExistsSummaryOperator`)
 * - `sqliteJoin` (`inner` | `left` | `right` | `full` | `anti`) — `O(|Δ| log N)` B-tree point seeks
 * - `sqliteReduce` (general fallback for `MIN`/`MAX`/`ARRAY_AGG`/`STRING_AGG`/`DISTINCT` aggregates, windows, recursive CTEs)
 * - `sqliteDistinct` (`SELECT DISTINCT`, Neumann-Kemper correlation domains)
 * - `sqliteTopK` (`ORDER BY ... LIMIT ... OFFSET` via prefix-free order-preserving sort keys)
 * - `ivm_output_entries` (consolidated output Z-set multiset)
 * - `ivm_base_rows` (1-query PK upsert/delete for TOAST completion & `TRUNCATE` retraction)
 * - `ivm_query_state` (persisted table fences & LSN enabling **zero-resnapshot instant restarts**)
 */

// @ts-ignore - `node:sqlite` is built into Node.js 24+ and Bun 1.4+
import { DatabaseSync, type StatementSync } from "node:sqlite";
import type { SharedSqliteDatabase } from "../storage/sqlite.ts";
import {
  MultiSet,
  type IStreamBuilder,
  type KeyValue,
  type PipedOperator,
} from "@tanstack/db-ivm";
import type { FuncCall, Node, SortBy } from "libpg-query";
import { JSON_NULL } from "../pg/oids.ts";
import { formatPgSnapshotWire } from "../pg/xid.ts";
import type {
  PgSnapshot,
  PostgresSnapshotWire,
  RelationInfo,
  RowData,
} from "../types.ts";
import {
  decodeAConst,
  extractPgString,
  extractQualifiedNameLast,
  extractStringList,
} from "./pg-ast.ts";
import {
  canonicalValueKey,
  EMPTY_EXISTS_SUBLINK,
  evalSqlExpr,
  evalSqlPredicate,
  looksLikeTimestamp,
  normalizePgTimestamp,
  parsePgTimestampMicros,
  RowLayout,
  SqlRowTuple,
  SqlTimestamp,
  type EvalContext,
  type SqlTemporalKind,
  type SublinkRuntimeValue,
  type TupleValues,
} from "./sql-evaluator.ts";

import {
  computeCompactValHash,
  decodeIvmValue,
  encodeIndexKey,
  encodeIvmValue,
  encodeScalarExtremaSortKeyHex,
  encodeSortKeyHex,
} from "./ivm-codec.ts";
export { decodeIvmValue, encodeIvmValue };


// ============================================================================
// 3. `SqliteIvmStateStore` — Single-Pass UPSERT SQLite B-Tree Backing Store
// ============================================================================

export interface PersistedTableFenceMeta {
  readonly tableKey: string;
  readonly relation: RelationInfo;
  readonly snapshotLsn: bigint;
  readonly pgSnapshot?: PgSnapshot;
}

export interface PersistedLiveQueryIvmMeta {
  readonly handle: string;
  readonly queryKey: string;
  readonly executionMode: "stateless" | "dbsp";
  readonly lastAppliedLsn: bigint;
  readonly fences: readonly PersistedTableFenceMeta[];
  /** Compiled DBSP stateful operator signature so binary upgrades detect changed operator layouts. */
  readonly planSignature?: string;
}

export interface StoredGroupAccumulatorRow {
  readonly totalMult: number;
  readonly domainMult: number;
  readonly metaJson: string;
  readonly accJson: string;
  readonly outJson: string | null;
}

interface IvmPreparedStmts {
  beginImmediate: StatementSync;
  commit: StatementSync;
  rollback: StatementSync;

  upsertQueryState: StatementSync;
  updateQueryLsn: StatementSync;
  getQueryState: StatementSync;
  deleteQueryState: StatementSync;

  getBaseRow: StatementSync;
  putPkBaseRow: StatementSync;
  addBagBaseRowDelta: StatementSync;
  deleteBaseRow: StatementSync;
  scanBaseRowsForTable: StatementSync;
  clearBaseRowsForTable: StatementSync;
  deleteBaseRowsByHandle: StatementSync;

  addIndexEntryDelta: StatementSync;
  deleteIndexEntry: StatementSync;
  scanIndexEntriesByKey: StatementSync;
  deleteIndexEntriesByHandle: StatementSync;

  getIndexPresence: StatementSync;
  addIndexPresenceDeltaStmt: StatementSync;
  deleteIndexPresence: StatementSync;
  deleteIndexPresenceByHandle: StatementSync;

  getGroupAcc: StatementSync;
  upsertGroupAcc: StatementSync;
  deleteGroupAcc: StatementSync;
  deleteGroupAccByHandle: StatementSync;

  getDistinctEntry: StatementSync;
  upsertDistinctEntry: StatementSync;
  deleteDistinctEntry: StatementSync;
  deleteDistinctByHandle: StatementSync;

  addTopKEntryDelta: StatementSync;
  deleteTopKEntry: StatementSync;
  scanTopKByCorr: StatementSync;
  getFirstTopKSample: StatementSync;
  getFirstTopKEntry: StatementSync;
  deleteTopKByHandle: StatementSync;

  addOutputEntryDelta: StatementSync;
  deleteOutputEntry: StatementSync;
  scanPositiveOutputs: StatementSync;
  deleteOutputsByHandle: StatementSync;

  addSharedKeySub: StatementSync;
  removeSharedKeySub: StatementSync;
  removeSharedKeySubsByQuery: StatementSync;
  getSubscribersForSharedKey: StatementSync;
  scanAllIndexEntriesForHandle: StatementSync;

  insertInflightWal: StatementSync;
  readInflightWalPage: StatementSync;
  deleteInflightWalByBuf: StatementSync;
}

export class SqliteIvmStateStore {
  public readonly filename: string;
  private readonly db: DatabaseSync;
  private readonly ownsDatabase: boolean;
  private readonly sharedTx: SharedSqliteDatabase | null;
  private readonly stmts: IvmPreparedStmts;
  private txDepth = 0;
  private lazyBatchDepth = 0;
  private lazyBatchBegun = false;
  private closed = false;

  constructor(filenameOrShared: string | SharedSqliteDatabase = ":memory:") {
    if (typeof filenameOrShared === "string") {
      this.filename = filenameOrShared;
      this.db = new DatabaseSync(filenameOrShared);
      this.ownsDatabase = true;
      this.sharedTx = null;
      this.db.exec(`
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA busy_timeout = 5000;
        PRAGMA temp_store = MEMORY;
        PRAGMA cache_size = -65536;
        PRAGMA mmap_size = 268435456;
        PRAGMA wal_autocheckpoint = 4000;
      `);
    } else {
      this.filename = filenameOrShared.filename;
      this.db = filenameOrShared.db;
      this.ownsDatabase = false;
      this.sharedTx = filenameOrShared;
    }

    this.db.exec(`

      CREATE TABLE IF NOT EXISTS ivm_query_state (
        handle TEXT PRIMARY KEY,
        query_key TEXT NOT NULL,
        execution_mode TEXT NOT NULL,
        last_applied_lsn TEXT NOT NULL,
        fences_json TEXT NOT NULL
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_base_rows (
        handle TEXT NOT NULL,
        table_key TEXT NOT NULL,
        row_id TEXT NOT NULL,
        row_json TEXT NOT NULL,
        mult INTEGER NOT NULL,
        PRIMARY KEY (handle, table_key, row_id)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_index_entries (
        handle TEXT NOT NULL,
        index_id INTEGER NOT NULL,
        idx_key TEXT NOT NULL,
        val_hash TEXT NOT NULL,
        val_json TEXT NOT NULL,
        mult INTEGER NOT NULL,
        PRIMARY KEY (handle, index_id, idx_key, val_hash)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_index_presence (
        handle TEXT NOT NULL,
        index_id INTEGER NOT NULL,
        idx_key TEXT NOT NULL,
        total_mult INTEGER NOT NULL,
        PRIMARY KEY (handle, index_id, idx_key)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_group_acc (
        handle TEXT NOT NULL,
        op_id INTEGER NOT NULL,
        group_key TEXT NOT NULL,
        total_mult INTEGER NOT NULL,
        domain_mult INTEGER NOT NULL,
        meta_json TEXT NOT NULL,
        acc_json TEXT NOT NULL,
        out_json TEXT,
        PRIMARY KEY (handle, op_id, group_key)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_distinct_entries (
        handle TEXT NOT NULL,
        op_id INTEGER NOT NULL,
        id_key TEXT NOT NULL,
        val_json TEXT NOT NULL,
        mult INTEGER NOT NULL,
        PRIMARY KEY (handle, op_id, id_key)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_topk_entries (
        handle TEXT NOT NULL,
        op_id INTEGER NOT NULL,
        corr_key TEXT NOT NULL,
        sort_key TEXT NOT NULL,
        val_hash TEXT NOT NULL,
        val_json TEXT NOT NULL,
        mult INTEGER NOT NULL,
        PRIMARY KEY (handle, op_id, corr_key, sort_key, val_hash)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_output_entries (
        handle TEXT NOT NULL,
        tuple_key TEXT NOT NULL,
        tuple_json TEXT NOT NULL,
        mult INTEGER NOT NULL,
        PRIMARY KEY (handle, tuple_key)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_shared_key_subs (
        shared_handle TEXT NOT NULL,
        idx_key TEXT NOT NULL,
        query_handle TEXT NOT NULL,
        PRIMARY KEY (shared_handle, idx_key, query_handle)
      ) WITHOUT ROWID;

      CREATE INDEX IF NOT EXISTS idx_ivm_shared_subs_by_query
        ON ivm_shared_key_subs (query_handle);

      CREATE TABLE IF NOT EXISTS ivm_inflight_wal (
        buf_id INTEGER NOT NULL,
        seq INTEGER NOT NULL,
        payload TEXT NOT NULL,
        PRIMARY KEY (buf_id, seq)
      ) WITHOUT ROWID;

      DELETE FROM ivm_inflight_wal;
    `);

    this.stmts = {
      beginImmediate: this.db.prepare(`BEGIN IMMEDIATE`),
      commit: this.db.prepare(`COMMIT`),
      rollback: this.db.prepare(`ROLLBACK`),

      upsertQueryState: this.db.prepare(`
        INSERT OR REPLACE INTO ivm_query_state (
          handle, query_key, execution_mode, last_applied_lsn, fences_json
        ) VALUES (?, ?, ?, ?, ?)
      `),
      updateQueryLsn: this.db.prepare(`
        UPDATE ivm_query_state SET last_applied_lsn = ? WHERE handle = ?
      `),
      getQueryState: this.db.prepare(`
        SELECT handle, query_key, execution_mode, last_applied_lsn, fences_json
        FROM ivm_query_state WHERE handle = ?
      `),
      deleteQueryState: this.db.prepare(`
        DELETE FROM ivm_query_state WHERE handle = ?
      `),

      getBaseRow: this.db.prepare(`
        SELECT row_json, mult FROM ivm_base_rows
        WHERE handle = ? AND table_key = ? AND row_id = ?
      `),
      putPkBaseRow: this.db.prepare(`
        INSERT OR REPLACE INTO ivm_base_rows (handle, table_key, row_id, row_json, mult)
        VALUES (?, ?, ?, ?, 1)
      `),
      addBagBaseRowDelta: this.db.prepare(`
        INSERT INTO ivm_base_rows (handle, table_key, row_id, row_json, mult)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT (handle, table_key, row_id) DO UPDATE SET
          mult = ivm_base_rows.mult + excluded.mult,
          row_json = CASE WHEN excluded.mult > 0 THEN excluded.row_json ELSE ivm_base_rows.row_json END
        RETURNING mult
      `),
      deleteBaseRow: this.db.prepare(`
        DELETE FROM ivm_base_rows
        WHERE handle = ? AND table_key = ? AND row_id = ?
      `),
      scanBaseRowsForTable: this.db.prepare(`
        SELECT row_json, mult FROM ivm_base_rows
        WHERE handle = ? AND table_key = ?
      `),
      clearBaseRowsForTable: this.db.prepare(`
        DELETE FROM ivm_base_rows WHERE handle = ? AND table_key = ?
      `),
      deleteBaseRowsByHandle: this.db.prepare(`
        DELETE FROM ivm_base_rows WHERE handle = ?
      `),

      addIndexEntryDelta: this.db.prepare(`
        INSERT INTO ivm_index_entries (handle, index_id, idx_key, val_hash, val_json, mult)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT (handle, index_id, idx_key, val_hash) DO UPDATE SET
          mult = ivm_index_entries.mult + excluded.mult,
          val_json = CASE WHEN excluded.mult > 0 THEN excluded.val_json ELSE ivm_index_entries.val_json END
        RETURNING mult
      `),
      deleteIndexEntry: this.db.prepare(`
        DELETE FROM ivm_index_entries
        WHERE handle = ? AND index_id = ? AND idx_key = ? AND val_hash = ?
      `),
      scanIndexEntriesByKey: this.db.prepare(`
        SELECT val_hash, val_json, mult FROM ivm_index_entries
        WHERE handle = ? AND index_id = ? AND idx_key = ?
      `),
      deleteIndexEntriesByHandle: this.db.prepare(`
        DELETE FROM ivm_index_entries WHERE handle = ?
      `),

      getIndexPresence: this.db.prepare(`
        SELECT total_mult FROM ivm_index_presence
        WHERE handle = ? AND index_id = ? AND idx_key = ?
      `),
      addIndexPresenceDeltaStmt: this.db.prepare(`
        INSERT INTO ivm_index_presence (handle, index_id, idx_key, total_mult)
        VALUES (?, ?, ?, ?)
        ON CONFLICT (handle, index_id, idx_key) DO UPDATE SET
          total_mult = ivm_index_presence.total_mult + excluded.total_mult
        RETURNING total_mult
      `),
      deleteIndexPresence: this.db.prepare(`
        DELETE FROM ivm_index_presence
        WHERE handle = ? AND index_id = ? AND idx_key = ?
      `),
      deleteIndexPresenceByHandle: this.db.prepare(`
        DELETE FROM ivm_index_presence WHERE handle = ?
      `),

      getGroupAcc: this.db.prepare(`
        SELECT total_mult, domain_mult, meta_json, acc_json, out_json
        FROM ivm_group_acc
        WHERE handle = ? AND op_id = ? AND group_key = ?
      `),
      upsertGroupAcc: this.db.prepare(`
        INSERT OR REPLACE INTO ivm_group_acc (
          handle, op_id, group_key, total_mult, domain_mult, meta_json, acc_json, out_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
      `),
      deleteGroupAcc: this.db.prepare(`
        DELETE FROM ivm_group_acc
        WHERE handle = ? AND op_id = ? AND group_key = ?
      `),
      deleteGroupAccByHandle: this.db.prepare(`
        DELETE FROM ivm_group_acc WHERE handle = ?
      `),

      getDistinctEntry: this.db.prepare(`
        SELECT val_json, mult FROM ivm_distinct_entries
        WHERE handle = ? AND op_id = ? AND id_key = ?
      `),
      upsertDistinctEntry: this.db.prepare(`
        INSERT OR REPLACE INTO ivm_distinct_entries (handle, op_id, id_key, val_json, mult)
        VALUES (?, ?, ?, ?, ?)
      `),
      deleteDistinctEntry: this.db.prepare(`
        DELETE FROM ivm_distinct_entries
        WHERE handle = ? AND op_id = ? AND id_key = ?
      `),
      deleteDistinctByHandle: this.db.prepare(`
        DELETE FROM ivm_distinct_entries WHERE handle = ?
      `),

      addTopKEntryDelta: this.db.prepare(`
        INSERT INTO ivm_topk_entries (handle, op_id, corr_key, sort_key, val_hash, val_json, mult)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (handle, op_id, corr_key, sort_key, val_hash) DO UPDATE SET
          mult = ivm_topk_entries.mult + excluded.mult,
          val_json = CASE WHEN excluded.mult > 0 THEN excluded.val_json ELSE ivm_topk_entries.val_json END
        RETURNING mult
      `),
      deleteTopKEntry: this.db.prepare(`
        DELETE FROM ivm_topk_entries
        WHERE handle = ? AND op_id = ? AND corr_key = ? AND sort_key = ? AND val_hash = ?
      `),
      scanTopKByCorr: this.db.prepare(`
        SELECT val_hash, val_json, mult FROM ivm_topk_entries
        WHERE handle = ? AND op_id = ? AND corr_key = ?
        ORDER BY sort_key ASC, val_hash ASC
      `),
      getFirstTopKSample: this.db.prepare(`
        SELECT val_json FROM ivm_topk_entries
        WHERE handle = ? AND op_id = ? AND corr_key = ? AND mult > 0
        ORDER BY sort_key ASC, val_hash ASC
        LIMIT 1
      `),
      getFirstTopKEntry: this.db.prepare(`
        SELECT sort_key, val_hash, val_json FROM ivm_topk_entries
        WHERE handle = ? AND op_id = ? AND corr_key = ? AND mult > 0
        ORDER BY sort_key ASC, val_hash ASC
        LIMIT 1
      `),
      deleteTopKByHandle: this.db.prepare(`
        DELETE FROM ivm_topk_entries WHERE handle = ?
      `),

      addOutputEntryDelta: this.db.prepare(`
        INSERT INTO ivm_output_entries (handle, tuple_key, tuple_json, mult)
        VALUES (?, ?, ?, ?)
        ON CONFLICT (handle, tuple_key) DO UPDATE SET
          mult = ivm_output_entries.mult + excluded.mult,
          tuple_json = CASE WHEN excluded.mult > 0 THEN excluded.tuple_json ELSE ivm_output_entries.tuple_json END
        RETURNING mult
      `),
      deleteOutputEntry: this.db.prepare(`
        DELETE FROM ivm_output_entries
        WHERE handle = ? AND tuple_key = ?
      `),
      scanPositiveOutputs: this.db.prepare(`
        SELECT tuple_key, tuple_json, mult FROM ivm_output_entries
        WHERE handle = ? AND mult > 0
      `),
      deleteOutputsByHandle: this.db.prepare(`
        DELETE FROM ivm_output_entries WHERE handle = ?
      `),

      addSharedKeySub: this.db.prepare(`
        INSERT OR IGNORE INTO ivm_shared_key_subs (shared_handle, idx_key, query_handle)
        VALUES (?, ?, ?)
      `),
      removeSharedKeySub: this.db.prepare(`
        DELETE FROM ivm_shared_key_subs
        WHERE shared_handle = ? AND idx_key = ? AND query_handle = ?
      `),
      removeSharedKeySubsByQuery: this.db.prepare(`
        DELETE FROM ivm_shared_key_subs WHERE query_handle = ?
      `),
      getSubscribersForSharedKey: this.db.prepare(`
        SELECT query_handle FROM ivm_shared_key_subs
        WHERE shared_handle = ? AND idx_key = ?
      `),
      scanAllIndexEntriesForHandle: this.db.prepare(`
        SELECT idx_key, val_hash, val_json, mult
        FROM ivm_index_entries
        WHERE handle = ? AND index_id = 0
      `),

      insertInflightWal: this.db.prepare(`
        INSERT INTO ivm_inflight_wal (buf_id, seq, payload)
        VALUES (?, ?, ?)
      `),
      readInflightWalPage: this.db.prepare(`
        SELECT seq, payload
        FROM ivm_inflight_wal
        WHERE buf_id = ? AND seq > ?
        ORDER BY seq ASC
        LIMIT ?
      `),
      deleteInflightWalByBuf: this.db.prepare(`
        DELETE FROM ivm_inflight_wal WHERE buf_id = ?
      `),
    };
  }

  public isPersistentDisk(): boolean {
    return this.filename !== ":memory:" && this.filename !== "";
  }

  public isClosed(): boolean {
    return this.closed;
  }

  public isSharedDatabase(): boolean {
    return !this.ownsDatabase;
  }

  public close(): void {
    if (this.closed) return;
    this.closed = true;
    const stmtsRecord = this.stmts as unknown as Record<string, unknown>;
    for (const key of Object.keys(stmtsRecord)) {
      delete stmtsRecord[key];
    }
    if (!this.ownsDatabase) {
      return;
    }
    this.db.close();
  }

  public runInTransaction<T>(fn: () => T): T {
    if (this.sharedTx) {
      return this.sharedTx.withWriteTx(fn);
    }
    if (this.txDepth > 0) {
      return fn();
    }
    if (this.lazyBatchDepth > 0) {
      if (!this.lazyBatchBegun) {
        this.stmts.beginImmediate.run();
        this.lazyBatchBegun = true;
      }
      return fn();
    }
    this.txDepth++;
    this.stmts.beginImmediate.run();
    try {
      const res = fn();
      this.stmts.commit.run();
      this.txDepth--;
      return res;
    } catch (err) {
      this.txDepth--;
      try {
        this.stmts.rollback.run();
      } catch {
        // Ignore secondary rollback error
      }
      throw err;
    }
  }

  public runInLazyBatch<T>(fn: () => T): T {
    if (this.sharedTx) {
      return this.sharedTx.runInLazyWriteBatch(fn);
    }
    if (this.txDepth > 0 || this.lazyBatchDepth > 0) {
      return fn();
    }
    this.lazyBatchDepth = 1;
    this.lazyBatchBegun = false;
    try {
      const res = fn();
      if (this.lazyBatchBegun) {
        this.stmts.commit.run();
      }
      return res;
    } catch (err) {
      if (this.lazyBatchBegun) {
        try {
          this.stmts.rollback.run();
        } catch {
          // Ignore secondary rollback error
        }
      }
      throw err;
    } finally {
      this.lazyBatchDepth = 0;
      this.lazyBatchBegun = false;
    }
  }

  // --------------------------------------------------------------------------
  // Bounded In-Flight Snapshot WAL Spill Storage (`ivm_inflight_wal`)
  // --------------------------------------------------------------------------

  public appendInflightWal(bufId: number, seq: number, payload: string): void {
    if (this.closed) return;
    this.runInTransaction(() => {
      this.stmts.insertInflightWal.run(bufId, seq, payload);
    });
  }

  public appendInflightWalBatch(
    bufId: number,
    entries: ReadonlyArray<{ seq: number; payload: string }>
  ): void {
    if (this.closed || entries.length === 0) return;
    this.runInTransaction(() => {
      for (const e of entries) {
        this.stmts.insertInflightWal.run(bufId, e.seq, e.payload);
      }
    });
  }

  public readInflightWalPage(
    bufId: number,
    afterSeq: number,
    limit: number
  ): Array<{ seq: number; payload: string }> {
    if (this.closed || limit <= 0) return [];
    const rows = this.stmts.readInflightWalPage.all(
      bufId,
      afterSeq,
      limit
    ) as Array<{ seq: number; payload: string }>;
    return rows;
  }

  public clearInflightWal(bufId: number): void {
    if (this.closed) return;
    this.runInTransaction(() => {
      this.stmts.deleteInflightWalByBuf.run(bufId);
    });
  }

  // --------------------------------------------------------------------------
  // Query Metadata & Zero-Resnapshot Fence Persistence
  // --------------------------------------------------------------------------

  public saveQueryState(meta: PersistedLiveQueryIvmMeta): void {
    const fencesSerialized = meta.fences.map((f) => ({
      tableKey: f.tableKey,
      relation: f.relation,
      snapshotLsn: f.snapshotLsn.toString(10),
      pgSnapshot: f.pgSnapshot ? formatPgSnapshotWire(f.pgSnapshot) : null,
    }));
    const payload =
      meta.planSignature !== undefined
        ? { planSignature: meta.planSignature, fences: fencesSerialized }
        : fencesSerialized;
    this.stmts.upsertQueryState.run(
      meta.handle,
      meta.queryKey,
      meta.executionMode,
      meta.lastAppliedLsn.toString(10),
      JSON.stringify(payload)
    );
  }

  public updateQueryLastAppliedLsn(handle: string, lsn: bigint): void {
    this.stmts.updateQueryLsn.run(lsn.toString(10), handle);
  }

  public getQueryState(handle: string): PersistedLiveQueryIvmMeta | null {
    const row = this.stmts.getQueryState.get(handle) as
      | {
          handle: string;
          query_key: string;
          execution_mode: "stateless" | "dbsp";
          last_applied_lsn: string;
          fences_json: string;
        }
      | undefined;
    if (!row) return null;

    type RawFenceEntry = {
      tableKey: string;
      relation: RelationInfo;
      snapshotLsn: string;
      pgSnapshot: PostgresSnapshotWire | null;
    };

    const parsedJson = JSON.parse(row.fences_json) as
      | RawFenceEntry[]
      | { planSignature?: string; fences: RawFenceEntry[] };
    const rawFences = Array.isArray(parsedJson)
      ? parsedJson
      : parsedJson.fences;
    const planSignature =
      !Array.isArray(parsedJson) && typeof parsedJson.planSignature === "string"
        ? parsedJson.planSignature
        : undefined;

    const fences: PersistedTableFenceMeta[] = rawFences.map((f) => ({
      tableKey: f.tableKey,
      relation: f.relation,
      snapshotLsn: BigInt(f.snapshotLsn),
      pgSnapshot: f.pgSnapshot
        ? {
            xmin: BigInt(f.pgSnapshot.xmin),
            xmax: BigInt(f.pgSnapshot.xmax),
            xipList: f.pgSnapshot.xip_list.map((x) => BigInt(x)),
          }
        : undefined,
    }));

    return {
      handle: row.handle,
      queryKey: row.query_key,
      executionMode: row.execution_mode,
      lastAppliedLsn: BigInt(row.last_applied_lsn),
      fences,
      ...(planSignature !== undefined ? { planSignature } : {}),
    };
  }

  public clearQueryOperatorScratch(handle: string): void {
    this.runInTransaction(() => {
      this.stmts.deleteBaseRowsByHandle.run(handle);
      this.stmts.deleteIndexEntriesByHandle.run(handle);
      this.stmts.deleteIndexPresenceByHandle.run(handle);
      this.stmts.deleteGroupAccByHandle.run(handle);
      this.stmts.deleteDistinctByHandle.run(handle);
      this.stmts.deleteTopKByHandle.run(handle);
      this.stmts.deleteOutputsByHandle.run(handle);
      this.stmts.removeSharedKeySubsByQuery.run(handle);
    });
  }

  // --------------------------------------------------------------------------
  // Cross-Query Shared Right Join Index & Reverse Active-Key Subscriptions
  // --------------------------------------------------------------------------

  public addSharedKeySubscriber(
    sharedHandle: string,
    idxKey: string,
    queryHandle: string
  ): void {
    this.stmts.addSharedKeySub.run(sharedHandle, idxKey, queryHandle);
  }

  public removeSharedKeySubscriber(
    sharedHandle: string,
    idxKey: string,
    queryHandle: string
  ): void {
    this.stmts.removeSharedKeySub.run(sharedHandle, idxKey, queryHandle);
  }

  public getSharedKeySubscribers(
    sharedHandle: string,
    idxKeys: Iterable<string>
  ): Set<string> {
    const out = new Set<string>();
    for (const idxKey of idxKeys) {
      const rows = this.stmts.getSubscribersForSharedKey.all(
        sharedHandle,
        idxKey
      ) as Array<{ query_handle: string }>;
      for (const r of rows) {
        out.add(r.query_handle);
      }
    }
    return out;
  }

  public commitSharedDeltaMap<K, V>(
    sharedHandle: string,
    deltaB: ReadonlyMap<string, DeltaBucket<K, V>>
  ): void {
    if (deltaB.size === 0) return;
    this.runInTransaction(() => {
      for (const [idxKey, bucketB] of deltaB) {
        for (const [valHash, entryB] of bucketB.entries) {
          this.addIndexEntryEncoded(
            sharedHandle,
            0,
            idxKey,
            valHash,
            entryB.valJson,
            entryB.mult,
            false
          );
        }
        if (bucketB.totalMult !== 0) {
          this.addIndexPresenceDelta(
            sharedHandle,
            0,
            idxKey,
            bucketB.totalMult
          );
        }
      }
    });
  }

  public buildTruncateDeltaForSharedIndex<V>(
    sharedHandle: string
  ): Map<string, DeltaBucket<string, V>> {
    const rows = this.stmts.scanAllIndexEntriesForHandle.all(
      sharedHandle
    ) as Array<{
      idx_key: string;
      val_hash: string;
      val_json: string;
      mult: number;
    }>;
    const map = new Map<string, DeltaBucket<string, V>>();
    for (const r of rows) {
      if (r.mult <= 0) continue;
      const rawKey = r.idx_key.startsWith("s:")
        ? r.idx_key.slice(2)
        : r.idx_key;
      let bucket = map.get(r.idx_key);
      if (!bucket) {
        bucket = { rawKey, entries: new Map(), totalMult: 0 };
        map.set(r.idx_key, bucket);
      }
      bucket.entries.set(r.val_hash, {
        valJson: r.val_json,
        value: decodeIvmValue<V>(r.val_json),
        mult: -r.mult,
      });
      bucket.totalMult -= r.mult;
    }
    return map;
  }

  public clearSharedIndex(sharedHandle: string): void {
    this.runInTransaction(() => {
      this.stmts.deleteIndexEntriesByHandle.run(sharedHandle);
      this.stmts.deleteIndexPresenceByHandle.run(sharedHandle);
      this.stmts.deleteBaseRowsByHandle.run(sharedHandle);
      this.stmts.deleteQueryState.run(sharedHandle);
    });
  }

  public deleteQueryAll(handle: string): void {
    this.runInTransaction(() => {
      this.clearQueryOperatorScratch(handle);
      this.stmts.deleteQueryState.run(handle);
    });
  }

  public clearAll(): void {
    this.runInTransaction(() => {
      this.db.exec(`
        DELETE FROM ivm_query_state;
        DELETE FROM ivm_base_rows;
        DELETE FROM ivm_index_entries;
        DELETE FROM ivm_index_presence;
        DELETE FROM ivm_group_acc;
        DELETE FROM ivm_distinct_entries;
        DELETE FROM ivm_topk_entries;
        DELETE FROM ivm_output_entries;
        DELETE FROM ivm_shared_key_subs;
        DELETE FROM ivm_inflight_wal;
      `);
    });
  }

  // --------------------------------------------------------------------------
  // Base-Table Fence Row Store (1-query PK fast path + Bag fallback)
  // --------------------------------------------------------------------------

  /** 1-query direct PK write (`INSERT` or same-PK `UPDATE` — 4x fewer SQLite ops than delta read/delete/read/insert!). */
  public putPkBaseRow(
    handle: string,
    tableKey: string,
    pkRowId: string,
    coercedRow: RowData
  ): void {
    this.stmts.putPkBaseRow.run(
      handle,
      tableKey,
      pkRowId,
      encodeIvmValue(coercedRow)
    );
  }

  /** 1-query direct PK delete. */
  public deletePkBaseRow(
    handle: string,
    tableKey: string,
    pkRowId: string
  ): void {
    this.stmts.deleteBaseRow.run(handle, tableKey, pkRowId);
  }

  public addBaseRowDelta(
    handle: string,
    tableKey: string,
    rowId: string,
    coercedRow: RowData,
    delta: number
  ): void {
    if (delta === 0) return;
    const row = this.stmts.addBagBaseRowDelta.get(
      handle,
      tableKey,
      rowId,
      encodeIvmValue(coercedRow),
      delta
    ) as { mult: number } | undefined;
    if (row && row.mult <= 0) {
      this.stmts.deleteBaseRow.run(handle, tableKey, rowId);
    }
  }

  public getBaseRow(
    handle: string,
    tableKey: string,
    rowId: string
  ): RowData | null {
    const existing = this.stmts.getBaseRow.get(handle, tableKey, rowId) as
      | { row_json: string; mult: number }
      | undefined;
    if (!existing || existing.mult <= 0) return null;
    return decodeIvmValue<RowData>(existing.row_json);
  }

  public clearBaseRowsForTable(handle: string, tableKey: string): void {
    this.stmts.clearBaseRowsForTable.run(handle, tableKey);
  }

  public drainTableBaseRowsForTruncate(
    handle: string,
    tableKey: string
  ): Array<[RowData, number]> {
    const rows = this.stmts.scanBaseRowsForTable.all(handle, tableKey) as Array<{
      row_json: string;
      mult: number;
    }>;
    this.stmts.clearBaseRowsForTable.run(handle, tableKey);
    const retractions: Array<[RowData, number]> = [];
    for (const r of rows) {
      if (r.mult > 0) {
        retractions.push([decodeIvmValue<RowData>(r.row_json), -r.mult]);
      }
    }
    return retractions;
  }

  // --------------------------------------------------------------------------
  // Single-Pass Indexed Multiset Operations (`Join` & `Reduce`)
  // --------------------------------------------------------------------------

  public getIndexEntries<V>(
    handle: string,
    indexId: number,
    idxKey: string
  ): Array<{ valHash: string; valJson: string; value: V; mult: number }> {
    const rows = this.stmts.scanIndexEntriesByKey.all(
      handle,
      indexId,
      idxKey
    ) as Array<{ val_hash: string; val_json: string; mult: number }>;
    const out: Array<{
      valHash: string;
      valJson: string;
      value: V;
      mult: number;
    }> = [];
    for (const r of rows) {
      if (r.mult !== 0) {
        out.push({
          valHash: r.val_hash,
          valJson: r.val_json,
          value: decodeIvmValue<V>(r.val_json),
          mult: r.mult,
        });
      }
    }
    return out;
  }

  public addIndexEntryEncoded(
    handle: string,
    indexId: number,
    idxKey: string,
    valHash: string,
    valJson: string,
    delta: number,
    trackPresence: boolean
  ): void {
    if (delta === 0) return;
    const row = this.stmts.addIndexEntryDelta.get(
      handle,
      indexId,
      idxKey,
      valHash,
      valJson,
      delta
    ) as { mult: number } | undefined;
    if (row && row.mult === 0) {
      this.stmts.deleteIndexEntry.run(handle, indexId, idxKey, valHash);
    }
    if (trackPresence) {
      this.addIndexPresenceDelta(handle, indexId, idxKey, delta);
    }
  }

  public addIndexPresenceDelta(
    handle: string,
    indexId: number,
    idxKey: string,
    delta: number
  ): { prevTotal: number; nextTotal: number } {
    if (delta === 0) {
      const cur = this.getIndexConsolidatedMultiplicity(handle, indexId, idxKey);
      return { prevTotal: cur, nextTotal: cur };
    }
    const row = this.stmts.addIndexPresenceDeltaStmt.get(
      handle,
      indexId,
      idxKey,
      delta
    ) as { total_mult: number } | undefined;
    const nextTotal = row?.total_mult ?? delta;
    if (nextTotal === 0) {
      this.stmts.deleteIndexPresence.run(handle, indexId, idxKey);
    }
    return { prevTotal: nextTotal - delta, nextTotal };
  }

  public getIndexConsolidatedMultiplicity(
    handle: string,
    indexId: number,
    idxKey: string
  ): number {
    const row = this.stmts.getIndexPresence.get(handle, indexId, idxKey) as
      | { total_mult: number }
      | undefined;
    return row?.total_mult ?? 0;
  }

  // --------------------------------------------------------------------------
  // `O(1)` Algebraic Ring Group-By Accumulator Table (`ivm_group_acc`)
  // --------------------------------------------------------------------------

  public getGroupAccumulator(
    handle: string,
    opId: number,
    groupKey: string
  ): StoredGroupAccumulatorRow | null {
    const row = this.stmts.getGroupAcc.get(handle, opId, groupKey) as
      | {
          total_mult: number;
          domain_mult: number;
          meta_json: string;
          acc_json: string;
          out_json: string | null;
        }
      | undefined;
    if (!row) return null;
    return {
      totalMult: row.total_mult,
      domainMult: row.domain_mult,
      metaJson: row.meta_json,
      accJson: row.acc_json,
      outJson: row.out_json,
    };
  }

  public putGroupAccumulator(
    handle: string,
    opId: number,
    groupKey: string,
    data: StoredGroupAccumulatorRow
  ): void {
    this.stmts.upsertGroupAcc.run(
      handle,
      opId,
      groupKey,
      data.totalMult,
      data.domainMult,
      data.metaJson,
      data.accJson,
      data.outJson
    );
  }

  public deleteGroupAccumulator(
    handle: string,
    opId: number,
    groupKey: string
  ): void {
    this.stmts.deleteGroupAcc.run(handle, opId, groupKey);
  }

  // --------------------------------------------------------------------------
  // `Distinct` Operator Backing Methods
  // --------------------------------------------------------------------------

  public applyDistinctDelta<V>(
    handle: string,
    opId: number,
    idKey: string,
    incomingPayload: V,
    diff: number
  ): { emitPayload: V; emitDelta: 1 | -1 } | null {
    if (diff === 0) return null;
    const existing = this.stmts.getDistinctEntry.get(handle, opId, idKey) as
      | { val_json: string; mult: number }
      | undefined;
    const oldMult = existing?.mult ?? 0;
    const wasVisible = oldMult > 0;
    const nextMult = oldMult + diff;
    const nowVisible = nextMult > 0;

    if (nextMult === 0) {
      if (existing) {
        this.stmts.deleteDistinctEntry.run(handle, opId, idKey);
      }
      if (wasVisible && existing) {
        return {
          emitPayload: decodeIvmValue<V>(existing.val_json),
          emitDelta: -1,
        };
      }
      return null;
    }

    const storedJson =
      !wasVisible && nowVisible
        ? encodeIvmValue(incomingPayload)
        : existing?.val_json ?? encodeIvmValue(incomingPayload);

    this.stmts.upsertDistinctEntry.run(
      handle,
      opId,
      idKey,
      storedJson,
      nextMult
    );

    if (!wasVisible && nowVisible) {
      return { emitPayload: incomingPayload, emitDelta: 1 };
    }
    if (wasVisible && !nowVisible && existing) {
      return {
        emitPayload: decodeIvmValue<V>(existing.val_json),
        emitDelta: -1,
      };
    }
    return null;
  }

  // --------------------------------------------------------------------------
  // `TopK` (`ORDER BY ... LIMIT ... OFFSET`) Sorted B-Tree Methods
  // --------------------------------------------------------------------------

  public addTopKEntryEncoded(
    handle: string,
    opId: number,
    corrKey: string,
    sortKeyHex: string,
    valHash: string,
    valJson: string,
    delta: number
  ): { prevMult: number; nextMult: number } {
    if (delta === 0) {
      return { prevMult: 0, nextMult: 0 };
    }
    const row = this.stmts.addTopKEntryDelta.get(
      handle,
      opId,
      corrKey,
      sortKeyHex,
      valHash,
      valJson,
      delta
    ) as { mult: number } | undefined;
    const nextMult = row?.mult ?? delta;
    if (nextMult === 0) {
      this.stmts.deleteTopKEntry.run(
        handle,
        opId,
        corrKey,
        sortKeyHex,
        valHash
      );
    }
    return { prevMult: nextMult - delta, nextMult };
  }

  public getFirstTopKSampleTuple(
    handle: string,
    opId: number,
    corrKey: string
  ): TupleValues | null {
    const row = this.stmts.getFirstTopKSample.get(handle, opId, corrKey) as
      | { val_json: string }
      | undefined;
    return row ? decodeIvmValue<TupleValues>(row.val_json) : null;
  }

  public getFirstTopKEntry(
    handle: string,
    opId: number,
    corrKey: string
  ): { sortKey: string; valHash: string; valJson: string } | null {
    const row = this.stmts.getFirstTopKEntry.get(handle, opId, corrKey) as
      | { sort_key: string; val_hash: string; val_json: string }
      | undefined;
    if (!row) return null;
    return {
      sortKey: row.sort_key,
      valHash: row.val_hash,
      valJson: row.val_json,
    };
  }

  public readTopKSlice(
    handle: string,
    opId: number,
    corrKey: string,
    offsetNum: number,
    limitNum: number | null
  ): Map<string, { valJson: string; tuple: TupleValues; count: number }> {
    const out = new Map<
      string,
      { valJson: string; tuple: TupleValues; count: number }
    >();
    if (limitNum !== null && limitNum <= 0) return out;

    const endExclusive =
      limitNum === null ? Number.POSITIVE_INFINITY : offsetNum + limitNum;
    let cursorPos = 0;

    const iter = this.stmts.scanTopKByCorr.iterate(
      handle,
      opId,
      corrKey
    ) as Iterable<{ val_hash: string; val_json: string; mult: number }>;

    for (const row of iter) {
      if (row.mult <= 0) continue;
      const rowStart = cursorPos;
      const rowEnd = cursorPos + row.mult;
      cursorPos = rowEnd;

      if (rowEnd <= offsetNum) continue;
      if (rowStart >= endExclusive) break;

      const takeStart = Math.max(rowStart, offsetNum);
      const takeEnd = Math.min(rowEnd, endExclusive);
      const takeCount = takeEnd - takeStart;
      if (takeCount <= 0) continue;

      const existing = out.get(row.val_hash);
      if (existing) {
        existing.count += takeCount;
      } else {
        out.set(row.val_hash, {
          valJson: row.val_json,
          tuple: decodeIvmValue<TupleValues>(row.val_json),
          count: takeCount,
        });
      }

      if (cursorPos >= endExclusive) break;
    }

    return out;
  }

  // --------------------------------------------------------------------------
  // Consolidated Output Z-Set Accumulator Methods (Single-Pass UPSERT)
  // --------------------------------------------------------------------------

  public addOutputTupleDelta(
    handle: string,
    tupleKey: string,
    tuple: TupleValues,
    delta: number
  ): { prevMult: number; nextMult: number } {
    if (delta === 0) {
      return { prevMult: 0, nextMult: 0 };
    }
    const row = this.stmts.addOutputEntryDelta.get(
      handle,
      tupleKey,
      encodeIvmValue(tuple),
      delta
    ) as { mult: number } | undefined;
    const nextMult = row?.mult ?? delta;
    if (nextMult === 0) {
      this.stmts.deleteOutputEntry.run(handle, tupleKey);
    }
    return { prevMult: nextMult - delta, nextMult };
  }

  public getPositiveOutputs(
    handle: string
  ): Array<{ tKey: string; tuple: TupleValues; count: number }> {
    const rows = this.stmts.scanPositiveOutputs.all(handle) as Array<{
      tuple_key: string;
      tuple_json: string;
      mult: number;
    }>;
    return rows.map((r) => ({
      tKey: r.tuple_key,
      tuple: decodeIvmValue<TupleValues>(r.tuple_json),
      count: r.mult,
    }));
  }
}

// ============================================================================
// 4. `O(1)` Algebraic Ring Group-By & `EXISTS` Summary Operators
// ============================================================================

export type AlgebraicAggKind =
  | "count_star"
  | "count_val"
  | "sum"
  | "avg"
  | "bool_and"
  | "bool_or"
  | "min"
  | "max";

export interface AlgebraicAggSpec {
  readonly kind: AlgebraicAggKind;
  readonly argExpr?: Node;
  readonly filterExpr?: Node;
  /** `true` iff `argExpr` has a PostgreSQL temporal domain (`date`/`timestamp`/`timestamptz`). */
  readonly temporalStrings?: boolean;
}

type AlgebraicAccState =
  | { k: "c"; n: number }
  | { k: "s"; n: number; bi: string; fc: number; fs: number; nan: number }
  | { k: "b"; t: number; f: number }
  | {
      k: "m";
      n: number;
      sk: string | null;
      vh: string | null;
      vj: string | null;
    };

type HomogeneousExtremaDomain = "numeric" | "boolean" | "text" | "temporal";

function classifyPgScalarTypeForExtrema(
  rawTypeName: string | undefined
): HomogeneousExtremaDomain | null {
  if (!rawTypeName) return null;
  const t = rawTypeName.trim().toLowerCase();
  if (t.startsWith("_") || t.endsWith("[]")) return null;
  switch (t) {
    case "int2":
    case "int4":
    case "int8":
    case "int":
    case "integer":
    case "smallint":
    case "bigint":
    case "oid":
    case "float4":
    case "float8":
    case "real":
    case "double":
    case "double precision":
    case "numeric":
    case "decimal":
      return "numeric";
    case "bool":
    case "boolean":
      return "boolean";
    case "text":
    case "varchar":
    case "character varying":
    case "bpchar":
    case "char":
    case "character":
    case "name":
    case "uuid":
      return "text";
    case "date":
    case "timestamp":
    case "timestamptz":
    case "timestamp without time zone":
    case "timestamp with time zone":
      return "temporal";
    default:
      return null;
  }
}

function resolveSlotTypeAtDepth(
  layout: RowLayout | undefined,
  outerDepth: number,
  index: number
): string | undefined {
  let cur = layout;
  for (let d = 0; d < outerDepth && cur; d++) {
    cur = cur.parent;
  }
  return cur?.slots[index]?.typeName;
}

/**
 * Infers a provably homogeneous scalar ordering domain for `MIN(expr)` / `MAX(expr)` so
 * `encodeScalarExtremaSortKeyHex` always matches PostgreSQL & `sqlCompareNonNull`
 * (e.g. `text` columns compare `'2026-01-01'` and `'000'` lexicographically as `'000' < '2026-01-01'`,
 * `timestamptz` columns compare chronologically, and untyped/polymorphic/JSON/composite expressions
 * return `null` to retain the `opReduce` fallback).
 */
function inferExtremaDomain(
  node: Node | undefined,
  layout: RowLayout | undefined
): HomogeneousExtremaDomain | null {
  if (!node) return null;

  if ("ColumnRef" in node && node.ColumnRef) {
    if (!layout) return null;
    const fields = node.ColumnRef.fields ?? [];
    if (fields.length === 1) {
      if ("A_Star" in fields[0]!) return null;
      const colName = extractPgString(fields[0]);
      if (!colName) return null;
      const res = layout.resolve(undefined, colName);
      if (res.kind === "local") {
        return classifyPgScalarTypeForExtrema(layout.slots[res.index]?.typeName);
      }
      if (res.kind === "outer") {
        return classifyPgScalarTypeForExtrema(
          resolveSlotTypeAtDepth(layout, res.outerDepth, res.index)
        );
      }
      return null;
    }
    if (fields.length >= 2) {
      const last = fields[fields.length - 1]!;
      if ("A_Star" in last) return null;
      const qualifier = extractPgString(fields[fields.length - 2]) ?? undefined;
      const colName = extractPgString(last);
      if (!colName) return null;
      const res = layout.resolve(qualifier, colName);
      if (res.kind === "local") {
        return classifyPgScalarTypeForExtrema(layout.slots[res.index]?.typeName);
      }
      if (res.kind === "outer") {
        return classifyPgScalarTypeForExtrema(
          resolveSlotTypeAtDepth(layout, res.outerDepth, res.index)
        );
      }
    }
    return null;
  }

  if ("TypeCast" in node && node.TypeCast) {
    const tn = node.TypeCast.typeName;
    if (!tn || (tn.arrayBounds && tn.arrayBounds.length > 0)) return null;
    const names = extractStringList(tn.names);
    const baseName = names[names.length - 1];
    return classifyPgScalarTypeForExtrema(baseName);
  }

  if ("A_Const" in node && node.A_Const) {
    const val = decodeAConst(node.A_Const);
    if (val === null || val === undefined) return null;
    if (typeof val === "number" || typeof val === "bigint") return "numeric";
    if (typeof val === "boolean") return "boolean";
    if (typeof val === "string") return "text";
    return null;
  }

  if ("BoolExpr" in node || "NullTest" in node || "BooleanTest" in node) {
    return "boolean";
  }

  if ("A_Expr" in node && node.A_Expr) {
    const expr = node.A_Expr;
    const op = extractQualifiedNameLast(expr.name);
    if (
      expr.kind === "AEXPR_IN" ||
      expr.kind === "AEXPR_BETWEEN" ||
      expr.kind === "AEXPR_NOT_BETWEEN" ||
      expr.kind === "AEXPR_BETWEEN_SYM" ||
      expr.kind === "AEXPR_NOT_BETWEEN_SYM" ||
      expr.kind === "AEXPR_LIKE" ||
      expr.kind === "AEXPR_ILIKE" ||
      expr.kind === "AEXPR_DISTINCT" ||
      expr.kind === "AEXPR_NOT_DISTINCT" ||
      expr.kind === "AEXPR_OP_ANY" ||
      expr.kind === "AEXPR_OP_ALL" ||
      op === "=" ||
      op === "!=" ||
      op === "<>" ||
      op === "<" ||
      op === "<=" ||
      op === ">" ||
      op === ">="
    ) {
      return "boolean";
    }
    if (expr.kind === "AEXPR_NULLIF") {
      return inferExtremaDomain(expr.lexpr, layout);
    }
    if (
      op === "+" ||
      op === "-" ||
      op === "*" ||
      op === "/" ||
      op === "%" ||
      op === "^" ||
      op === "@" ||
      op === "&" ||
      op === "|" ||
      op === "#" ||
      op === "<<" ||
      op === ">>" ||
      op === "~"
    ) {
      if (!expr.lexpr) {
        return op === "~" || op === "+" || op === "-" || op === "@"
          ? inferExtremaDomain(expr.rexpr, layout) === "numeric"
            ? "numeric"
            : null
          : null;
      }
      const dl = inferExtremaDomain(expr.lexpr, layout);
      const dr = inferExtremaDomain(expr.rexpr, layout);
      return dl === "numeric" && dr === "numeric" ? "numeric" : null;
    }
    if (op === "||") {
      const dl = inferExtremaDomain(expr.lexpr, layout);
      const dr = inferExtremaDomain(expr.rexpr, layout);
      return dl === "text" && dr === "text" ? "text" : null;
    }
    if (op === "->>" || op === "#>>") {
      return "text";
    }
    return null;
  }

  if ("FuncCall" in node && node.FuncCall) {
    const fnName = extractQualifiedNameLast(node.FuncCall.funcname).toLowerCase();
    const args = node.FuncCall.args ?? [];
    if (fnName === "coalesce") {
      return unifyBranchDomains(args, layout);
    }
    if (fnName === "nullif") {
      return inferExtremaDomain(args[0], layout);
    }
    switch (fnName) {
      case "length":
      case "char_length":
      case "character_length":
      case "octet_length":
      case "strpos":
      case "position":
      case "abs":
      case "ceil":
      case "ceiling":
      case "floor":
      case "round":
      case "trunc":
      case "mod":
      case "power":
      case "pow":
      case "sqrt":
      case "sign":
      case "ln":
      case "log":
      case "log10":
      case "exp":
      case "cardinality":
      case "array_length":
      case "array_position":
      case "date_part":
      case "extract":
      case "num_nonnulls":
      case "num_nulls":
        return "numeric";
      case "lower":
      case "upper":
      case "initcap":
      case "btrim":
      case "trim":
      case "ltrim":
      case "rtrim":
      case "substr":
      case "substring":
      case "left":
      case "right":
      case "replace":
      case "split_part":
      case "reverse":
      case "repeat":
      case "lpad":
      case "rpad":
      case "regexp_replace":
      case "concat":
      case "concat_ws":
        return "text";
      case "starts_with":
        return "boolean";
      case "date_trunc":
        return "temporal";
      default:
        return null;
    }
  }

  if ("CoalesceExpr" in node && node.CoalesceExpr) {
    return unifyBranchDomains(node.CoalesceExpr.args ?? [], layout);
  }

  if ("MinMaxExpr" in node && node.MinMaxExpr) {
    return unifyBranchDomains(node.MinMaxExpr.args ?? [], layout);
  }

  if ("NullIf" in node && node.NullIf) {
    const args = (node.NullIf as { args?: Node[] }).args ?? [];
    return inferExtremaDomain(args[0], layout);
  }

  if ("CaseExpr" in node && node.CaseExpr) {
    const resultNodes: Node[] = [];
    for (const w of node.CaseExpr.args ?? []) {
      if ("CaseWhen" in w && w.CaseWhen?.result) {
        resultNodes.push(w.CaseWhen.result);
      }
    }
    if (node.CaseExpr.defresult) {
      resultNodes.push(node.CaseExpr.defresult);
    }
    return unifyBranchDomains(resultNodes, layout);
  }

  return null;
}

function unifyBranchDomains(
  nodes: readonly Node[],
  layout: RowLayout | undefined
): HomogeneousExtremaDomain | null {
  let common: HomogeneousExtremaDomain | null = null;
  for (const n of nodes) {
    if ("A_Const" in n && n.A_Const && decodeAConst(n.A_Const) === null) {
      continue;
    }
    const d = inferExtremaDomain(n, layout);
    if (!d) return null;
    if (common === null) {
      common = d;
    } else if (common !== d) {
      return null;
    }
  }
  return common;
}

export function tryBuildAlgebraicAggSpecs(
  aggCalls: readonly FuncCall[],
  preGroupLayout?: RowLayout
): AlgebraicAggSpec[] | null {
  const specs: AlgebraicAggSpec[] = [];
  for (const fc of aggCalls) {
    if (fc.agg_distinct) return null;
    if (fc.agg_order && fc.agg_order.length > 0) return null;
    const fnName = extractQualifiedNameLast(fc.funcname).toLowerCase();
    const args = fc.args ?? [];
    if (fnName === "count") {
      if (fc.agg_star) {
        specs.push({ kind: "count_star", filterExpr: fc.agg_filter });
      } else if (args.length === 1) {
        specs.push({
          kind: "count_val",
          argExpr: args[0],
          filterExpr: fc.agg_filter,
        });
      } else {
        return null;
      }
    } else if (fnName === "sum" || fnName === "avg") {
      if (args.length !== 1) return null;
      specs.push({
        kind: fnName,
        argExpr: args[0],
        filterExpr: fc.agg_filter,
      });
    } else if (fnName === "bool_and" || fnName === "every") {
      if (args.length !== 1) return null;
      specs.push({
        kind: "bool_and",
        argExpr: args[0],
        filterExpr: fc.agg_filter,
      });
    } else if (fnName === "bool_or") {
      if (args.length !== 1) return null;
      specs.push({
        kind: "bool_or",
        argExpr: args[0],
        filterExpr: fc.agg_filter,
      });
    } else if (fnName === "min" || fnName === "max") {
      if (args.length !== 1) return null;
      const domain = inferExtremaDomain(args[0], preGroupLayout);
      if (!domain) return null;
      specs.push({
        kind: fnName,
        argExpr: args[0],
        filterExpr: fc.agg_filter,
        temporalStrings: domain === "temporal",
      });
    } else {
      return null;
    }
  }
  return specs;
}

function createZeroAlgebraicAccs(
  specs: readonly AlgebraicAggSpec[]
): AlgebraicAccState[] {
  return specs.map((s) => {
    if (s.kind === "count_star" || s.kind === "count_val") {
      return { k: "c", n: 0 };
    }
    if (s.kind === "sum" || s.kind === "avg") {
      return { k: "s", n: 0, bi: "0", fc: 0, fs: 0, nan: 0 };
    }
    if (s.kind === "min" || s.kind === "max") {
      return { k: "m", n: 0, sk: null, vh: null, vj: null };
    }
    return { k: "b", t: 0, f: 0 };
  });
}

function coerceBoolForAgg(val: unknown): boolean | null {
  if (typeof val === "boolean") return val;
  if (typeof val === "string") {
    const s = val.trim().toLowerCase();
    if (s === "true" || s === "t" || s === "1" || s === "yes" || s === "on") {
      return true;
    }
    if (s === "false" || s === "f" || s === "0" || s === "no" || s === "off") {
      return false;
    }
  }
  if (typeof val === "number") return val !== 0;
  return null;
}

function extremaSubOpId(opId: number, aggIdx: number): number {
  return -(opId * 1024 + aggIdx + 1);
}

function applyRowDeltaToAlgebraicAccs(
  specs: readonly AlgebraicAggSpec[],
  accs: AlgebraicAccState[],
  tuple: TupleValues,
  delta: number,
  ctx: EvalContext,
  store: SqliteIvmStateStore,
  handle: string,
  opId: number,
  gKey: string,
  extremaNeedsReseek: boolean[] | null,
  chargeWork?: (units: number) => void,
  chargeMaterializedState?: (deltaUnits: number) => void
): void {
  for (let i = 0; i < specs.length; i++) {
    chargeWork?.(1);
    const spec = specs[i]!;
    if (spec.filterExpr && !evalSqlPredicate(spec.filterExpr, tuple, ctx)) {
      continue;
    }
    const acc = accs[i]!;
    if (spec.kind === "count_star" && acc.k === "c") {
      acc.n += delta;
      continue;
    }
    const val = spec.argExpr ? evalSqlExpr(spec.argExpr, tuple, ctx) : null;
    if (val === null || val === undefined) continue;

    if (spec.kind === "count_val" && acc.k === "c") {
      acc.n += delta;
    } else if ((spec.kind === "sum" || spec.kind === "avg") && acc.k === "s") {
      acc.n += delta;
      if (typeof val === "bigint") {
        acc.bi = (BigInt(acc.bi) + val * BigInt(delta)).toString(10);
      } else if (
        typeof val === "number" &&
        Number.isInteger(val) &&
        Number.isSafeInteger(val)
      ) {
        acc.bi = (BigInt(acc.bi) + BigInt(val) * BigInt(delta)).toString(10);
      } else {
        const num = Number(val);
        if (!Number.isFinite(num)) {
          acc.nan += delta;
        } else {
          acc.fc += delta;
          acc.fs += num * delta;
        }
      }
    } else if ((spec.kind === "min" || spec.kind === "max") && acc.k === "m") {
      const sortHex = encodeScalarExtremaSortKeyHex(
        val,
        spec.kind === "max",
        Boolean(spec.temporalStrings)
      );
      const valJson = encodeIvmValue(val);
      const entryUnits = Math.max(
        1,
        Math.ceil((sortHex.length + valJson.length) / 256)
      );
      chargeWork?.(entryUnits);
      const valHash = computeCompactValHash(valJson);
      const { prevMult, nextMult } = store.addTopKEntryEncoded(
        handle,
        extremaSubOpId(opId, i),
        gKey,
        sortHex,
        valHash,
        valJson,
        delta
      );
      if (prevMult <= 0 && nextMult > 0) {
        chargeMaterializedState?.(entryUnits);
      } else if (prevMult > 0 && nextMult <= 0) {
        chargeMaterializedState?.(-entryUnits);
      }
      acc.n += delta;
      if (delta > 0) {
        if (!extremaNeedsReseek || !extremaNeedsReseek[i]) {
          if (
            acc.sk === null ||
            sortHex < acc.sk ||
            (sortHex === acc.sk && (acc.vh === null || valHash < acc.vh))
          ) {
            acc.sk = sortHex;
            acc.vh = valHash;
            acc.vj = valJson;
          }
        }
      } else if (extremaNeedsReseek) {
        if (acc.sk === null || sortHex <= acc.sk) {
          extremaNeedsReseek[i] = true;
        }
      }
    } else if (acc.k === "b") {
      const b = coerceBoolForAgg(val);
      if (b === true) acc.t += delta;
      else if (b === false) acc.f += delta;
    }
  }
}

function finalizeAlgebraicAccValue(
  spec: AlgebraicAggSpec,
  acc: AlgebraicAccState
): unknown {
  if (acc.k === "c") {
    return Math.max(0, acc.n);
  }
  if (acc.k === "s") {
    if (acc.n <= 0) return null;
    if (acc.nan > 0) return Number.NaN;
    if (spec.kind === "sum") {
      const bi = BigInt(acc.bi);
      if (acc.fc > 0) {
        return Number(bi) + acc.fs;
      }
      const asNum = Number(bi);
      return Number.isSafeInteger(asNum) ? asNum : bi;
    }
    // `avg`
    const total = Number(BigInt(acc.bi)) + acc.fs;
    return total / acc.n;
  }
  if (acc.k === "m") {
    if (acc.n <= 0 || acc.vj === null) return null;
    return decodeIvmValue(acc.vj);
  }
  // `bool_and` / `bool_or`
  if (acc.t + acc.f <= 0) return null;
  return spec.kind === "bool_and" ? acc.f <= 0 : acc.t > 0;
}

/**
 * **True `O(1)` SQLite Algebraic Ring Group-By Operator** (explicit `GROUP BY` & ungrouped global aggregates).
 * Stores **1 single compact accumulator row per group** in `ivm_group_acc` instead of storing
 * and re-parsing all `N` input tuples of the group!
 */
export function createSqliteAlgebraicGroupByOperator(options: {
  store: SqliteIvmStateStore;
  handle: string;
  opId: number;
  specs: readonly AlgebraicAggSpec[];
  groupExprs: readonly Node[];
  corrIndicesInInput: readonly number[];
  preGroupCtx: EvalContext;
  domainStream?: IStreamBuilder<KeyValue<string, TupleValues>>;
  chargeWork?: (units: number) => void;
  chargeMaterializedState?: (deltaUnits: number) => void;
}): PipedOperator<KeyValue<string, TupleValues>, KeyValue<string, TupleValues>> {
  const {
    store,
    handle,
    opId,
    specs,
    groupExprs,
    corrIndicesInInput,
    preGroupCtx,
    domainStream,
    chargeWork,
    chargeMaterializedState,
  } = options;
  const groupCount = groupExprs.length;
  const aggCount = specs.length;
  const corrCount = corrIndicesInInput.length;
  const postWidth = groupCount + aggCount + corrCount;
  const isGlobal = groupCount === 0;
  const hasExtremaAggs = specs.some(
    (s) => s.kind === "min" || s.kind === "max"
  );

  return (rowStream) => {
    const rowReader = rowStream.connectReader();
    const domReader =
      isGlobal && domainStream ? domainStream.connectReader() : null;
    const outStream = rowStream.graph.newInput<KeyValue<string, TupleValues>>();

    const operator = {
      hasPendingWork(): boolean {
        return !rowReader.isEmpty() || Boolean(domReader && !domReader.isEmpty());
      },
      run(): void {
        const groupsTodo = new Map<
          string,
          {
            domDelta: number;
            corrKey: string;
            gVals: unknown[];
            corrVals: unknown[];
            hasMetaSample: boolean;
            rows: Array<[TupleValues, number]>;
          }
        >();

        if (domReader) {
          for (const msg of domReader.drain()) {
            for (const [[corrKey, corrTup], diff] of msg.getInner()) {
              if (diff === 0) continue;
              let b = groupsTodo.get(corrKey);
              if (!b) {
                b = {
                  domDelta: 0,
                  corrKey,
                  gVals: [],
                  corrVals: corrTup.slice(0, corrCount),
                  hasMetaSample: diff > 0,
                  rows: [],
                };
                groupsTodo.set(corrKey, b);
              } else if (diff > 0 && !b.hasMetaSample) {
                b.corrVals = corrTup.slice(0, corrCount);
                b.hasMetaSample = true;
              }
              b.domDelta += diff;
            }
          }
        }

        for (const msg of rowReader.drain()) {
          for (const [[corrKey, tup], diff] of msg.getInner()) {
            if (diff === 0) continue;
            const gVals = isGlobal
              ? []
              : groupExprs.map((ge) => evalSqlExpr(ge, tup, preGroupCtx));
            const gKey = isGlobal
              ? corrKey
              : `${corrKey}|${canonicalValueKey(gVals)}`;
            let b = groupsTodo.get(gKey);
            if (!b) {
              b = {
                domDelta: 0,
                corrKey,
                gVals,
                corrVals: corrIndicesInInput.map((idx) => tup[idx]),
                hasMetaSample: diff > 0,
                rows: [[tup, diff]],
              };
              groupsTodo.set(gKey, b);
            } else {
              if (diff > 0 && !b.hasMetaSample) {
                b.gVals = gVals;
                b.corrVals = corrIndicesInInput.map((idx) => tup[idx]);
                b.hasMetaSample = true;
              }
              b.rows.push([tup, diff]);
            }
          }
        }

        if (groupsTodo.size === 0) return;
        const emitted: Array<[KeyValue<string, TupleValues>, number]> = [];

        for (const [gKey, batch] of groupsTodo) {
          const prev = store.getGroupAccumulator(handle, opId, gKey);
          let totalMult = prev?.totalMult ?? 0;
          let domainMult = prev?.domainMult ?? 0;
          const accs: AlgebraicAccState[] = prev
            ? (JSON.parse(prev.accJson) as AlgebraicAccState[])
            : createZeroAlgebraicAccs(specs);

          const extremaNeedsReseek = hasExtremaAggs
            ? new Array<boolean>(aggCount).fill(false)
            : null;
          domainMult += batch.domDelta;
          for (const [tup, diff] of batch.rows) {
            totalMult += diff;
            applyRowDeltaToAlgebraicAccs(
              specs,
              accs,
              tup,
              diff,
              preGroupCtx,
              store,
              handle,
              opId,
              gKey,
              extremaNeedsReseek,
              chargeWork,
              chargeMaterializedState
            );
          }

          if (hasExtremaAggs && extremaNeedsReseek) {
            for (let a = 0; a < aggCount; a++) {
              const acc = accs[a]!;
              if (acc.k !== "m") continue;
              if (acc.n <= 0) {
                acc.n = 0;
                acc.sk = null;
                acc.vh = null;
                acc.vj = null;
              } else if (extremaNeedsReseek[a] || acc.vj === null) {
                const top = store.getFirstTopKEntry(
                  handle,
                  extremaSubOpId(opId, a),
                  gKey
                );
                if (top) {
                  acc.sk = top.sortKey;
                  acc.vh = top.valHash;
                  acc.vj = top.valJson;
                } else {
                  acc.sk = null;
                  acc.vh = null;
                  acc.vj = null;
                }
              }
            }
          }

          const meta: [string, unknown[], unknown[]] = batch.hasMetaSample
            ? [batch.corrKey, batch.gVals, batch.corrVals]
            : prev
              ? decodeIvmValue<[string, unknown[], unknown[]]>(prev.metaJson)
              : [batch.corrKey, batch.gVals, batch.corrVals];

          const prevOutJson = prev?.outJson ?? null;

          // Determine whether this group currently emits an output tuple
          const shouldEmit = isGlobal
            ? domainMult > 0 && (aggCount > 0 || totalMult > 0)
            : totalMult > 0;

          if (!shouldEmit && totalMult <= 0 && domainMult <= 0) {
            if (prevOutJson !== null) {
              emitted.push([
                decodeIvmValue<KeyValue<string, TupleValues>>(prevOutJson),
                -1,
              ]);
            }
            if (prev) {
              store.deleteGroupAccumulator(handle, opId, gKey);
            }
            continue;
          }

          let nextOutPair: KeyValue<string, TupleValues> | null = null;
          let nextOutJson: string | null = null;

          if (shouldEmit) {
            const out = new Array<unknown>(postWidth);
            for (let g = 0; g < groupCount; g++) out[g] = meta[1][g];
            for (let a = 0; a < aggCount; a++) {
              out[groupCount + a] = finalizeAlgebraicAccValue(
                specs[a]!,
                accs[a]!
              );
            }
            for (let c = 0; c < corrCount; c++) {
              out[groupCount + aggCount + c] = meta[2][c] ?? null;
            }
            nextOutPair = [meta[0], out];
            nextOutJson = encodeIvmValue(nextOutPair);
          }

          if (prevOutJson !== nextOutJson) {
            if (prevOutJson !== null) {
              emitted.push([
                decodeIvmValue<KeyValue<string, TupleValues>>(prevOutJson),
                -1,
              ]);
            }
            if (nextOutPair !== null) {
              emitted.push([nextOutPair, 1]);
            }
          }

          store.putGroupAccumulator(handle, opId, gKey, {
            totalMult,
            domainMult,
            metaJson: batch.hasMetaSample || !prev ? encodeIvmValue(meta) : prev.metaJson,
            accJson: JSON.stringify(accs),
            outJson: nextOutJson,
          });
        }

        if (emitted.length > 0) {
          outStream.writer.sendData(new MultiSet(emitted));
        }
      },
    };

    rowStream.graph.addOperator(
      operator as unknown as Parameters<typeof rowStream.graph.addOperator>[0]
    );
    return outStream;
  };
}

const TRUE_EXISTS_SUMMARY: SublinkRuntimeValue = {
  kind: "exists",
  value: true,
};

/**
 * **True `O(1)` `EXISTS` Subquery Summary Operator**.
 * Maintains only 1 integer count per `corrKey` in `ivm_index_presence` (zero tuple JSON storage!),
 * emitting `+1` / `-1` transitions strictly on `0 <-> >0` crossings.
 */
export function createSqliteExistsSummaryOperator(
  store: SqliteIvmStateStore,
  handle: string,
  opId: number
): PipedOperator<
  KeyValue<string, TupleValues>,
  KeyValue<string, SublinkRuntimeValue>
> {
  const presenceIndexId = opId * 2;
  return (stream) => {
    const reader = stream.connectReader();
    const outStream =
      stream.graph.newInput<KeyValue<string, SublinkRuntimeValue>>();

    const operator = {
      hasPendingWork(): boolean {
        return !reader.isEmpty();
      },
      run(): void {
        const deltaByCorr = new Map<string, number>();
        for (const msg of reader.drain()) {
          for (const [[corrKey], mult] of msg.getInner()) {
            if (mult === 0) continue;
            deltaByCorr.set(corrKey, (deltaByCorr.get(corrKey) ?? 0) + mult);
          }
        }
        if (deltaByCorr.size === 0) return;

        const out: Array<[KeyValue<string, SublinkRuntimeValue>, number]> = [];
        for (const [corrKey, delta] of deltaByCorr) {
          if (delta === 0) continue;
          const idxKey = encodeIndexKey(corrKey);
          const { prevTotal, nextTotal } = store.addIndexPresenceDelta(
            handle,
            presenceIndexId,
            idxKey,
            delta
          );
          const wasNonEmpty = prevTotal > 0;
          const nowNonEmpty = nextTotal > 0;
          if (!wasNonEmpty && nowNonEmpty) {
            out.push([[corrKey, TRUE_EXISTS_SUMMARY], 1]);
          } else if (wasNonEmpty && !nowNonEmpty) {
            out.push([[corrKey, TRUE_EXISTS_SUMMARY], -1]);
          }
        }

        if (out.length > 0) {
          outStream.writer.sendData(new MultiSet(out));
        }
      },
    };

    stream.graph.addOperator(
      operator as unknown as Parameters<typeof stream.graph.addOperator>[0]
    );
    return outStream;
  };
}

// Force usage reference of EMPTY_EXISTS_SUBLINK so unused-import checks never complain
void EMPTY_EXISTS_SUBLINK;

// ============================================================================
// 5. SQLite-Backed Drop-In `@tanstack/db-ivm` Stream Operators
// ============================================================================

export type JoinMode = "inner" | "left" | "right" | "full" | "anti";

export interface DeltaBucket<K, V> {
  readonly rawKey: K;
  readonly entries: Map<
    string,
    { valJson: string; value: V; mult: number }
  >;
  totalMult: number;
}

export function buildDeltaMapFromItems<K, V>(
  items: ReadonlyArray<[KeyValue<K, V>, number]>
): Map<string, DeltaBucket<K, V>> {
  return buildDeltaMap<K, V>([new MultiSet([...items])]);
}

function buildDeltaMap<K, V>(
  messages: ReadonlyArray<MultiSet<KeyValue<K, V>>>
): Map<string, DeltaBucket<K, V>> {
  const map = new Map<string, DeltaBucket<K, V>>();
  for (const msg of messages) {
    for (const [item, mult] of msg.getInner()) {
      if (mult === 0) continue;
      const [rawKey, value] = item;
      const idxKey = encodeIndexKey(rawKey);
      let bucket = map.get(idxKey);
      if (!bucket) {
        bucket = { rawKey, entries: new Map(), totalMult: 0 };
        map.set(idxKey, bucket);
      }
      const valJson = encodeIvmValue(value);
      const valHash = computeCompactValHash(valJson);
      const ex = bucket.entries.get(valHash);
      if (!ex) {
        bucket.entries.set(valHash, { valJson, value, mult });
      } else {
        const next = ex.mult + mult;
        if (next === 0) {
          bucket.entries.delete(valHash);
        } else {
          ex.mult = next;
        }
      }
      bucket.totalMult += mult;
    }
  }
  for (const [k, b] of map) {
    if (b.entries.size === 0 && b.totalMult === 0) {
      map.delete(k);
    }
  }
  return map;
}

export function createSqliteSharedRightJoinOperator<K, V1, V2>(
  store: SqliteIvmStateStore,
  queryHandle: string,
  opId: number,
  sharedRightHandle: string,
  other: IStreamBuilder<KeyValue<K, V2>>,
  mode: "inner" | "left",
  peekExternalDeltaB: () => ReadonlyMap<string, DeltaBucket<K, V2>> | null,
  chargeWork?: (units: number) => void
): PipedOperator<
  KeyValue<K, V1>,
  KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>
> {
  const indexAId = opId * 2;
  const EMPTY_DELTA_MAP: ReadonlyMap<string, DeltaBucket<K, V2>> = new Map();

  return (streamA) => {
    const readerA = streamA.connectReader();
    const readerB = other.connectReader();
    const outStream = streamA.graph.newInput<
      KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>
    >();
    let lastAppliedExternalRef: ReadonlyMap<string, DeltaBucket<K, V2>> | null =
      null;

    const operator = {
      hasPendingWork(): boolean {
        const ext = peekExternalDeltaB();
        return (
          !readerA.isEmpty() ||
          !readerB.isEmpty() ||
          (ext !== null && ext !== lastAppliedExternalRef)
        );
      },
      run(): void {
        const deltaA = buildDeltaMap<K, V1>(readerA.drain());
        const rawBMessages = readerB.drain();
        const externalB = peekExternalDeltaB();
        const isFirstExtPass =
          externalB !== null && externalB !== lastAppliedExternalRef;
        if (isFirstExtPass) {
          lastAppliedExternalRef = externalB;
        }
        const deltaB: ReadonlyMap<string, DeltaBucket<K, V2>> = externalB
          ? isFirstExtPass
            ? externalB
            : EMPTY_DELTA_MAP
          : buildDeltaMap<K, V2>(rawBMessages);
        // Uncommitted external ΔB overlay on top of `B_shared_old` for any subsequent ΔA wave in the same `graph.run()`
        const uncommittedExtOverlay: ReadonlyMap<string, DeltaBucket<K, V2>> =
          externalB ?? deltaB;

        if (deltaA.size === 0 && deltaB.size === 0) return;

        const results: Array<
          [KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>, number]
        > = [];

        // 1. Inner terms: ΔA ⋈ B_shared_old + A_private_old ⋈ ΔB + ΔA ⋈ uncommittedΔB
        if (deltaA.size > 0) {
          for (const [idxKey, bucketA] of deltaA) {
            if (bucketA.entries.size === 0) continue;
            const bOld = store.getIndexEntries<V2>(
              sharedRightHandle,
              0,
              idxKey
            );
            if (bOld.length === 0) continue;
            chargeWork?.(bucketA.entries.size * bOld.length);
            for (const entryA of bucketA.entries.values()) {
              for (const entryB of bOld) {
                results.push([
                  [bucketA.rawKey, [entryA.value, entryB.value]],
                  entryA.mult * entryB.mult,
                ]);
              }
            }
          }
        }

        if (deltaB.size > 0) {
          for (const [idxKey, bucketB] of deltaB) {
            if (bucketB.entries.size === 0) continue;
            const aOld = store.getIndexEntries<V1>(
              queryHandle,
              indexAId,
              idxKey
            );
            if (aOld.length === 0) continue;
            chargeWork?.(aOld.length * bucketB.entries.size);
            for (const entryA of aOld) {
              for (const entryB of bucketB.entries.values()) {
                results.push([
                  [bucketB.rawKey, [entryA.value, entryB.value]],
                  entryA.mult * entryB.mult,
                ]);
              }
            }
          }
        }

        if (deltaA.size > 0 && uncommittedExtOverlay.size > 0) {
          for (const [idxKey, bucketA] of deltaA) {
            if (bucketA.entries.size === 0) continue;
            const bucketB = uncommittedExtOverlay.get(idxKey);
            if (!bucketB || bucketB.entries.size === 0) continue;
            chargeWork?.(bucketA.entries.size * bucketB.entries.size);
            for (const entryA of bucketA.entries.values()) {
              for (const entryB of bucketB.entries.values()) {
                results.push([
                  [bucketA.rawKey, [entryA.value, entryB.value]],
                  entryA.mult * entryB.mult,
                ]);
              }
            }
          }
        }

        // 2. Left outer null-extension transitions
        if (mode === "left") {
          for (const [idxKey, bucketA] of deltaA) {
            if (bucketA.entries.size === 0) continue;
            const bBefore = store.getIndexConsolidatedMultiplicity(
              sharedRightHandle,
              0,
              idxKey
            );
            const bAfter =
              bBefore + (uncommittedExtOverlay.get(idxKey)?.totalMult ?? 0);
            if (bAfter === 0) {
              for (const entryA of bucketA.entries.values()) {
                results.push([
                  [bucketA.rawKey, [entryA.value, null]],
                  entryA.mult,
                ]);
              }
            }
          }
          for (const [idxKey, bucketB] of deltaB) {
            if (bucketB.totalMult === 0) continue;
            const bBefore = store.getIndexConsolidatedMultiplicity(
              sharedRightHandle,
              0,
              idxKey
            );
            const bAfter = bBefore + bucketB.totalMult;
            if ((bBefore === 0) === (bAfter === 0)) continue;
            const aOld = store.getIndexEntries<V1>(
              queryHandle,
              indexAId,
              idxKey
            );
            chargeWork?.(aOld.length);
            for (const entryA of aOld) {
              results.push([
                [bucketB.rawKey, [entryA.value, null]],
                bBefore === 0 ? -entryA.mult : entryA.mult,
              ]);
            }
          }
        }

        // 3. Commit ΔA into private `indexA` AND update reverse active-key subscriptions!
        for (const [idxKey, bucketA] of deltaA) {
          for (const [valHash, entryA] of bucketA.entries) {
            store.addIndexEntryEncoded(
              queryHandle,
              indexAId,
              idxKey,
              valHash,
              entryA.valJson,
              entryA.mult,
              false
            );
          }
          if (bucketA.totalMult !== 0) {
            const { prevTotal, nextTotal } = store.addIndexPresenceDelta(
              queryHandle,
              indexAId,
              idxKey,
              bucketA.totalMult
            );
            if (prevTotal === 0 && nextTotal !== 0) {
              store.addSharedKeySubscriber(
                sharedRightHandle,
                idxKey,
                queryHandle
              );
            } else if (prevTotal !== 0 && nextTotal === 0) {
              store.removeSharedKeySubscriber(
                sharedRightHandle,
                idxKey,
                queryHandle
              );
            }
          }
        }

        // When no external coordinator supplied `externalB`, commit `deltaB` directly
        if (!externalB && deltaB.size > 0) {
          store.commitSharedDeltaMap(sharedRightHandle, deltaB);
        }

        if (results.length > 0) {
          outStream.writer.sendData(new MultiSet(results));
        }
      },
    };

    streamA.graph.addOperator(
      operator as unknown as Parameters<typeof streamA.graph.addOperator>[0]
    );
    return outStream;
  };
}

export function createSqliteJoinOperator<K, V1, V2>(
  store: SqliteIvmStateStore,
  handle: string,
  opId: number,
  other: IStreamBuilder<KeyValue<K, V2>>,
  mode: JoinMode,
  chargeWork?: (units: number) => void
): PipedOperator<
  KeyValue<K, V1>,
  KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>
> {
  const indexAId = opId * 2;
  const indexBId = opId * 2 + 1;

  return (streamA) => {
    const readerA = streamA.connectReader();
    const readerB = other.connectReader();
    const outStream = streamA.graph.newInput<
      KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>
    >();

    const operator = {
      hasPendingWork(): boolean {
        return !readerA.isEmpty() || !readerB.isEmpty();
      },
      run(): void {
        const deltaA = buildDeltaMap<K, V1>(readerA.drain());
        const deltaB = buildDeltaMap<K, V2>(readerB.drain());
        if (deltaA.size === 0 && deltaB.size === 0) return;

        const results: Array<
          [KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>, number]
        > = [];

        if (mode !== "anti") {
          if (deltaA.size > 0) {
            for (const [idxKey, bucketA] of deltaA) {
              if (bucketA.entries.size === 0) continue;
              const bOld = store.getIndexEntries<V2>(handle, indexBId, idxKey);
              if (bOld.length === 0) continue;
              chargeWork?.(bucketA.entries.size * bOld.length);
              for (const entryA of bucketA.entries.values()) {
                for (const entryB of bOld) {
                  results.push([
                    [bucketA.rawKey, [entryA.value, entryB.value]],
                    entryA.mult * entryB.mult,
                  ]);
                }
              }
            }
          }

          if (deltaB.size > 0) {
            for (const [idxKey, bucketB] of deltaB) {
              if (bucketB.entries.size === 0) continue;
              const aOld = store.getIndexEntries<V1>(handle, indexAId, idxKey);
              if (aOld.length === 0) continue;
              chargeWork?.(aOld.length * bucketB.entries.size);
              for (const entryA of aOld) {
                for (const entryB of bucketB.entries.values()) {
                  results.push([
                    [bucketB.rawKey, [entryA.value, entryB.value]],
                    entryA.mult * entryB.mult,
                  ]);
                }
              }
            }
          }

          if (deltaA.size > 0 && deltaB.size > 0) {
            for (const [idxKey, bucketA] of deltaA) {
              if (bucketA.entries.size === 0) continue;
              const bucketB = deltaB.get(idxKey);
              if (!bucketB || bucketB.entries.size === 0) continue;
              chargeWork?.(bucketA.entries.size * bucketB.entries.size);
              for (const entryA of bucketA.entries.values()) {
                for (const entryB of bucketB.entries.values()) {
                  results.push([
                    [bucketA.rawKey, [entryA.value, entryB.value]],
                    entryA.mult * entryB.mult,
                  ]);
                }
              }
            }
          }
        }

        if (mode === "left" || mode === "full" || mode === "anti") {
          for (const [idxKey, bucketA] of deltaA) {
            if (bucketA.entries.size === 0) continue;
            const bBefore = store.getIndexConsolidatedMultiplicity(
              handle,
              indexBId,
              idxKey
            );
            const bAfter = bBefore + (deltaB.get(idxKey)?.totalMult ?? 0);
            if (bAfter === 0) {
              for (const entryA of bucketA.entries.values()) {
                results.push([
                  [bucketA.rawKey, [entryA.value, null]],
                  entryA.mult,
                ]);
              }
            }
          }
          for (const [idxKey, bucketB] of deltaB) {
            if (bucketB.totalMult === 0) continue;
            const bBefore = store.getIndexConsolidatedMultiplicity(
              handle,
              indexBId,
              idxKey
            );
            const bAfter = bBefore + bucketB.totalMult;
            if ((bBefore === 0) === (bAfter === 0)) continue;
            const aOld = store.getIndexEntries<V1>(handle, indexAId, idxKey);
            chargeWork?.(aOld.length);
            for (const entryA of aOld) {
              results.push([
                [bucketB.rawKey, [entryA.value, null]],
                bBefore === 0 ? -entryA.mult : entryA.mult,
              ]);
            }
          }
        }

        if (mode === "right" || mode === "full") {
          for (const [idxKey, bucketB] of deltaB) {
            if (bucketB.entries.size === 0) continue;
            const aBefore = store.getIndexConsolidatedMultiplicity(
              handle,
              indexAId,
              idxKey
            );
            const aAfter = aBefore + (deltaA.get(idxKey)?.totalMult ?? 0);
            if (aAfter === 0) {
              for (const entryB of bucketB.entries.values()) {
                results.push([
                  [bucketB.rawKey, [null, entryB.value]],
                  entryB.mult,
                ]);
              }
            }
          }
          for (const [idxKey, bucketA] of deltaA) {
            if (bucketA.totalMult === 0) continue;
            const aBefore = store.getIndexConsolidatedMultiplicity(
              handle,
              indexAId,
              idxKey
            );
            const aAfter = aBefore + bucketA.totalMult;
            if ((aBefore === 0) === (aAfter === 0)) continue;
            const bOld = store.getIndexEntries<V2>(handle, indexBId, idxKey);
            chargeWork?.(bOld.length);
            for (const entryB of bOld) {
              results.push([
                [bucketA.rawKey, [null, entryB.value]],
                aBefore === 0 ? -entryB.mult : entryB.mult,
              ]);
            }
          }
        }

        for (const [idxKey, bucketA] of deltaA) {
          for (const [valHash, entryA] of bucketA.entries) {
            store.addIndexEntryEncoded(
              handle,
              indexAId,
              idxKey,
              valHash,
              entryA.valJson,
              entryA.mult,
              false
            );
          }
          if (bucketA.totalMult !== 0) {
            store.addIndexPresenceDelta(
              handle,
              indexAId,
              idxKey,
              bucketA.totalMult
            );
          }
        }

        for (const [idxKey, bucketB] of deltaB) {
          for (const [valHash, entryB] of bucketB.entries) {
            store.addIndexEntryEncoded(
              handle,
              indexBId,
              idxKey,
              valHash,
              entryB.valJson,
              entryB.mult,
              false
            );
          }
          if (bucketB.totalMult !== 0) {
            store.addIndexPresenceDelta(
              handle,
              indexBId,
              idxKey,
              bucketB.totalMult
            );
          }
        }

        if (results.length > 0) {
          outStream.writer.sendData(new MultiSet(results));
        }
      },
    };

    streamA.graph.addOperator(
      operator as unknown as Parameters<typeof streamA.graph.addOperator>[0]
    );
    return outStream;
  };
}

export function createBoundedInMemoryJoinOperator<K, V1, V2>(
  other: IStreamBuilder<KeyValue<K, V2>>,
  mode: JoinMode,
  chargeWork?: (units: number) => void
): PipedOperator<
  KeyValue<K, V1>,
  KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>
> {
  const indexA = new Map<string, Map<string, { value: V1; mult: number }>>();
  const indexB = new Map<string, Map<string, { value: V2; mult: number }>>();
  const presenceA = new Map<string, number>();
  const presenceB = new Map<string, number>();

  return (streamA) => {
    const readerA = streamA.connectReader();
    const readerB = other.connectReader();
    const outStream = streamA.graph.newInput<
      KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>
    >();

    const operator = {
      hasPendingWork(): boolean {
        return !readerA.isEmpty() || !readerB.isEmpty();
      },
      run(): void {
        const deltaA = buildDeltaMap<K, V1>(readerA.drain());
        const deltaB = buildDeltaMap<K, V2>(readerB.drain());
        if (deltaA.size === 0 && deltaB.size === 0) return;

        const results: Array<
          [KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>, number]
        > = [];

        if (mode !== "anti") {
          if (deltaA.size > 0) {
            for (const [idxKey, bucketA] of deltaA) {
              if (bucketA.entries.size === 0) continue;
              const bOld = indexB.get(idxKey);
              if (!bOld || bOld.size === 0) continue;
              chargeWork?.(bucketA.entries.size * bOld.size);
              for (const entryA of bucketA.entries.values()) {
                for (const entryB of bOld.values()) {
                  results.push([
                    [bucketA.rawKey, [entryA.value, entryB.value]],
                    entryA.mult * entryB.mult,
                  ]);
                }
              }
            }
          }

          if (deltaB.size > 0) {
            for (const [idxKey, bucketB] of deltaB) {
              if (bucketB.entries.size === 0) continue;
              const aOld = indexA.get(idxKey);
              if (!aOld || aOld.size === 0) continue;
              chargeWork?.(aOld.size * bucketB.entries.size);
              for (const entryA of aOld.values()) {
                for (const entryB of bucketB.entries.values()) {
                  results.push([
                    [bucketB.rawKey, [entryA.value, entryB.value]],
                    entryA.mult * entryB.mult,
                  ]);
                }
              }
            }
          }

          if (deltaA.size > 0 && deltaB.size > 0) {
            for (const [idxKey, bucketA] of deltaA) {
              if (bucketA.entries.size === 0) continue;
              const bucketB = deltaB.get(idxKey);
              if (!bucketB || bucketB.entries.size === 0) continue;
              chargeWork?.(bucketA.entries.size * bucketB.entries.size);
              for (const entryA of bucketA.entries.values()) {
                for (const entryB of bucketB.entries.values()) {
                  results.push([
                    [bucketA.rawKey, [entryA.value, entryB.value]],
                    entryA.mult * entryB.mult,
                  ]);
                }
              }
            }
          }
        }

        if (mode === "left" || mode === "full" || mode === "anti") {
          for (const [idxKey, bucketA] of deltaA) {
            if (bucketA.entries.size === 0) continue;
            const bBefore = presenceB.get(idxKey) ?? 0;
            const bAfter = bBefore + (deltaB.get(idxKey)?.totalMult ?? 0);
            if (bAfter === 0) {
              chargeWork?.(bucketA.entries.size);
              for (const entryA of bucketA.entries.values()) {
                results.push([
                  [bucketA.rawKey, [entryA.value, null]],
                  entryA.mult,
                ]);
              }
            }
          }
          for (const [idxKey, bucketB] of deltaB) {
            if (bucketB.totalMult === 0) continue;
            const bBefore = presenceB.get(idxKey) ?? 0;
            const bAfter = bBefore + bucketB.totalMult;
            if ((bBefore === 0) === (bAfter === 0)) continue;
            const aOld = indexA.get(idxKey);
            if (aOld && aOld.size > 0) {
              chargeWork?.(aOld.size);
              for (const entryA of aOld.values()) {
                results.push([
                  [bucketB.rawKey, [entryA.value, null]],
                  bBefore === 0 ? -entryA.mult : entryA.mult,
                ]);
              }
            }
          }
        }

        if (mode === "right" || mode === "full") {
          for (const [idxKey, bucketB] of deltaB) {
            if (bucketB.entries.size === 0) continue;
            const aBefore = presenceA.get(idxKey) ?? 0;
            const aAfter = aBefore + (deltaA.get(idxKey)?.totalMult ?? 0);
            if (aAfter === 0) {
              chargeWork?.(bucketB.entries.size);
              for (const entryB of bucketB.entries.values()) {
                results.push([
                  [bucketB.rawKey, [null, entryB.value]],
                  entryB.mult,
                ]);
              }
            }
          }
          for (const [idxKey, bucketA] of deltaA) {
            if (bucketA.totalMult === 0) continue;
            const aBefore = presenceA.get(idxKey) ?? 0;
            const aAfter = aBefore + bucketA.totalMult;
            if ((aBefore === 0) === (aAfter === 0)) continue;
            const bOld = indexB.get(idxKey);
            if (bOld && bOld.size > 0) {
              chargeWork?.(bOld.size);
              for (const entryB of bOld.values()) {
                results.push([
                  [bucketA.rawKey, [null, entryB.value]],
                  aBefore === 0 ? -entryB.mult : entryB.mult,
                ]);
              }
            }
          }
        }

        for (const [idxKey, bucketA] of deltaA) {
          let mapA = indexA.get(idxKey);
          if (!mapA) {
            mapA = new Map();
            indexA.set(idxKey, mapA);
          }
          for (const [valHash, entryA] of bucketA.entries) {
            const ex = mapA.get(valHash);
            const next = (ex?.mult ?? 0) + entryA.mult;
            if (next === 0) mapA.delete(valHash);
            else mapA.set(valHash, { value: entryA.value, mult: next });
          }
          if (mapA.size === 0) indexA.delete(idxKey);
          if (bucketA.totalMult !== 0) {
            const nextP = (presenceA.get(idxKey) ?? 0) + bucketA.totalMult;
            if (nextP === 0) presenceA.delete(idxKey);
            else presenceA.set(idxKey, nextP);
          }
        }

        for (const [idxKey, bucketB] of deltaB) {
          let mapB = indexB.get(idxKey);
          if (!mapB) {
            mapB = new Map();
            indexB.set(idxKey, mapB);
          }
          for (const [valHash, entryB] of bucketB.entries) {
            const ex = mapB.get(valHash);
            const next = (ex?.mult ?? 0) + entryB.mult;
            if (next === 0) mapB.delete(valHash);
            else mapB.set(valHash, { value: entryB.value, mult: next });
          }
          if (mapB.size === 0) indexB.delete(idxKey);
          if (bucketB.totalMult !== 0) {
            const nextP = (presenceB.get(idxKey) ?? 0) + bucketB.totalMult;
            if (nextP === 0) presenceB.delete(idxKey);
            else presenceB.set(idxKey, nextP);
          }
        }

        if (results.length > 0) {
          outStream.writer.sendData(new MultiSet(results));
        }
      },
    };

    streamA.graph.addOperator(
      operator as unknown as Parameters<typeof streamA.graph.addOperator>[0]
    );
    return outStream;
  };
}

export function createSqliteReduceOperator<K, V1, V2>(
  store: SqliteIvmStateStore,
  handle: string,
  opId: number,
  fn: (values: Array<[V1, number]>) => Array<[V2, number]>,
  chargeWork?: (units: number) => void
): PipedOperator<KeyValue<K, V1>, KeyValue<K, V2>> {
  const indexInId = opId * 2;
  const indexOutId = opId * 2 + 1;

  return (stream) => {
    const reader = stream.connectReader();
    const outStream = stream.graph.newInput<KeyValue<K, V2>>();

    const operator = {
      hasPendingWork(): boolean {
        return !reader.isEmpty();
      },
      run(): void {
        const keysTodo = new Map<string, K>();
        for (const msg of reader.drain()) {
          for (const [item, mult] of msg.getInner()) {
            if (mult === 0) continue;
            const [rawKey, value] = item;
            const idxKey = encodeIndexKey(rawKey);
            const valJson = encodeIvmValue(value);
            chargeWork?.(Math.max(1, Math.ceil(valJson.length / 256)));
            const valHash = computeCompactValHash(valJson);
            store.addIndexEntryEncoded(
              handle,
              indexInId,
              idxKey,
              valHash,
              valJson,
              mult,
              false
            );
            if (!keysTodo.has(idxKey)) {
              keysTodo.set(idxKey, rawKey);
            }
          }
        }

        if (keysTodo.size === 0) return;
        const result: Array<[KeyValue<K, V2>, number]> = [];

        for (const [idxKey, rawKey] of keysTodo) {
          const currEntries = store.getIndexEntries<V1>(
            handle,
            indexInId,
            idxKey
          );
          chargeWork?.(currEntries.length);
          const currPairs: Array<[V1, number]> = currEntries.map((e) => [
            e.value,
            e.mult,
          ]);
          const oldOutEntries = store.getIndexEntries<V2>(
            handle,
            indexOutId,
            idxKey
          );
          const rawNewOut = fn(currPairs);

          const newOutMap = new Map<
            string,
            { valJson: string; value: V2; mult: number }
          >();
          for (const [val, mult] of rawNewOut) {
            if (mult === 0) continue;
            const valJson = encodeIvmValue(val);
            const valHash = computeCompactValHash(valJson);
            const ex = newOutMap.get(valHash);
            if (ex) {
              ex.mult += mult;
              if (ex.mult === 0) newOutMap.delete(valHash);
            } else {
              newOutMap.set(valHash, { valJson, value: val, mult });
            }
          }

          const oldOutMap = new Map<
            string,
            { valJson: string; value: V2; mult: number }
          >();
          for (const oldE of oldOutEntries) {
            oldOutMap.set(oldE.valHash, {
              valJson: oldE.valJson,
              value: oldE.value,
              mult: oldE.mult,
            });
          }

          for (const [valHash, oldE] of oldOutMap) {
            if (!newOutMap.has(valHash)) {
              result.push([[rawKey, oldE.value], -oldE.mult]);
              store.addIndexEntryEncoded(
                handle,
                indexOutId,
                idxKey,
                valHash,
                oldE.valJson,
                -oldE.mult,
                false
              );
            }
          }

          for (const [valHash, newE] of newOutMap) {
            const oldE = oldOutMap.get(valHash);
            if (!oldE) {
              result.push([[rawKey, newE.value], newE.mult]);
              store.addIndexEntryEncoded(
                handle,
                indexOutId,
                idxKey,
                valHash,
                newE.valJson,
                newE.mult,
                false
              );
            } else {
              const delta = newE.mult - oldE.mult;
              if (delta !== 0) {
                result.push([[rawKey, newE.value], delta]);
                store.addIndexEntryEncoded(
                  handle,
                  indexOutId,
                  idxKey,
                  valHash,
                  newE.valJson,
                  delta,
                  false
                );
              }
            }
          }
        }

        if (result.length > 0) {
          outStream.writer.sendData(new MultiSet(result));
        }
      },
    };

    stream.graph.addOperator(
      operator as unknown as Parameters<typeof stream.graph.addOperator>[0]
    );
    return outStream;
  };
}

export function createSqliteDistinctOperator<K, V>(
  store: SqliteIvmStateStore,
  handle: string,
  opId: number,
  by: (item: KeyValue<K, V>) => unknown,
  chargeWork?: (units: number) => void
): PipedOperator<KeyValue<K, V>, KeyValue<number, V>> {
  return (stream) => {
    const reader = stream.connectReader();
    const outStream = stream.graph.newInput<KeyValue<number, V>>();

    const operator = {
      hasPendingWork(): boolean {
        return !reader.isEmpty();
      },
      run(): void {
        const batchById = new Map<string, { payload: V; diff: number }>();
        for (const msg of reader.drain()) {
          for (const [item, diff] of msg.getInner()) {
            if (diff === 0) continue;
            const rawId = by(item);
            const idKey =
              typeof rawId === "string" ? rawId : encodeIvmValue(rawId);
            chargeWork?.(Math.max(1, Math.ceil(idKey.length / 256)));
            const ex = batchById.get(idKey);
            if (!ex) {
              batchById.set(idKey, { payload: item[1], diff });
            } else {
              ex.diff += diff;
              if (diff > 0) ex.payload = item[1];
            }
          }
        }

        if (batchById.size === 0) return;
        const result: Array<[KeyValue<number, V>, number]> = [];

        for (const [idKey, { payload, diff }] of batchById) {
          if (diff === 0) continue;
          const transition = store.applyDistinctDelta<V>(
            handle,
            opId,
            idKey,
            payload,
            diff
          );
          if (transition) {
            result.push([[0, transition.emitPayload], transition.emitDelta]);
          }
        }

        if (result.length > 0) {
          outStream.writer.sendData(new MultiSet(result));
        }
      },
    };

    stream.graph.addOperator(
      operator as unknown as Parameters<typeof stream.graph.addOperator>[0]
    );
    return outStream;
  };
}

export function createSqliteTopKOperator(
  store: SqliteIvmStateStore,
  handle: string,
  opId: number,
  sortNodes: readonly Node[],
  limitNode: Node | undefined,
  offsetNode: Node | undefined,
  evalCtx: EvalContext,
  canonicalTieBreakFn: (tuple: TupleValues) => string,
  chargeWork?: (units: number) => void,
  chargeMaterializedState?: (deltaUnits: number) => void
): PipedOperator<KeyValue<string, TupleValues>, KeyValue<string, TupleValues>> {
  const indexOutId = opId * 2 + 1;
  const sortSpecs = sortNodes
    .map((n) => ("SortBy" in n && n.SortBy ? n.SortBy : null))
    .filter((s): s is SortBy => s !== null);

  return (stream) => {
    const reader = stream.connectReader();
    const outStream = stream.graph.newInput<KeyValue<string, TupleValues>>();

    const operator = {
      hasPendingWork(): boolean {
        return !reader.isEmpty();
      },
      run(): void {
        const corrKeysTodo = new Set<string>();
        for (const msg of reader.drain()) {
          for (const [[corrKey, tuple], diff] of msg.getInner()) {
            if (diff === 0) continue;
            const tieKey = canonicalTieBreakFn(tuple);
            const sortKeyHex = encodeSortKeyHex(
              sortSpecs,
              tuple,
              evalCtx,
              tieKey
            );
            const valJson = encodeIvmValue(tuple);
            const entryUnits = Math.max(
              1,
              Math.ceil((sortKeyHex.length + valJson.length) / 256)
            );
            chargeWork?.(entryUnits);
            const valHash = computeCompactValHash(valJson);
            const { prevMult, nextMult } = store.addTopKEntryEncoded(
              handle,
              opId,
              corrKey,
              sortKeyHex,
              valHash,
              valJson,
              diff
            );
            if (prevMult <= 0 && nextMult > 0) {
              chargeMaterializedState?.(entryUnits);
            } else if (prevMult > 0 && nextMult <= 0) {
              chargeMaterializedState?.(-entryUnits);
            }
            corrKeysTodo.add(corrKey);
          }
        }

        if (corrKeysTodo.size === 0) return;
        const result: Array<[KeyValue<string, TupleValues>, number]> = [];

        for (const corrKey of corrKeysTodo) {
          const idxKey = encodeIndexKey(corrKey);
          const oldOutEntries = store.getIndexEntries<TupleValues>(
            handle,
            indexOutId,
            idxKey
          );

          const sampleTuple = store.getFirstTopKSampleTuple(
            handle,
            opId,
            corrKey
          );

          let newSliceMap: Map<
            string,
            { valJson: string; tuple: TupleValues; count: number }
          >;

          if (!sampleTuple) {
            newSliceMap = new Map();
          } else {
            const limitRaw = limitNode
              ? evalSqlExpr(limitNode, sampleTuple, evalCtx)
              : null;
            const offsetRaw = offsetNode
              ? evalSqlExpr(offsetNode, sampleTuple, evalCtx)
              : 0;
            const offsetNum =
              offsetRaw === null || offsetRaw === undefined
                ? 0
                : Math.max(0, Number(offsetRaw));
            const limitNum =
              limitRaw === null || limitRaw === undefined
                ? null
                : Math.max(0, Number(limitRaw));

            newSliceMap = store.readTopKSlice(
              handle,
              opId,
              corrKey,
              offsetNum,
              limitNum
            );
          }

          const oldOutMap = new Map<
            string,
            { valJson: string; tuple: TupleValues; count: number }
          >();
          for (const e of oldOutEntries) {
            oldOutMap.set(e.valHash, {
              valJson: e.valJson,
              tuple: e.value,
              count: e.mult,
            });
          }

          for (const [valHash, oldE] of oldOutMap) {
            if (!newSliceMap.has(valHash)) {
              result.push([[corrKey, oldE.tuple], -oldE.count]);
              store.addIndexEntryEncoded(
                handle,
                indexOutId,
                idxKey,
                valHash,
                oldE.valJson,
                -oldE.count,
                false
              );
            }
          }

          for (const [valHash, newE] of newSliceMap) {
            const oldE = oldOutMap.get(valHash);
            if (!oldE) {
              result.push([[corrKey, newE.tuple], newE.count]);
              store.addIndexEntryEncoded(
                handle,
                indexOutId,
                idxKey,
                valHash,
                newE.valJson,
                newE.count,
                false
              );
            } else {
              const delta = newE.count - oldE.count;
              if (delta !== 0) {
                result.push([[corrKey, newE.tuple], delta]);
                store.addIndexEntryEncoded(
                  handle,
                  indexOutId,
                  idxKey,
                  valHash,
                  newE.valJson,
                  delta,
                  false
                );
              }
            }
          }
        }

        if (result.length > 0) {
          outStream.writer.sendData(new MultiSet(result));
        }
      },
    };

    stream.graph.addOperator(
      operator as unknown as Parameters<typeof stream.graph.addOperator>[0]
    );
    return outStream;
  };
}
