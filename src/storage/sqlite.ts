/**
 * Durable SQLite implementation of `ShapeLogStore` built on `node:sqlite`
 * (natively built into Node.js 22.5+/24+ and Bun 1.4+) with:
 * - Pre-compiled `StatementSync` prepared statements
 * - Write-through caches for `StoredShapeMeta`, chunk checkpoints, entry counts, and `lastAppliedLsn`
 * - Lazy `stmt.iterate()` cursor streaming (never materializing full multi-chunk logs in V8 RAM)
 * - Composite SQLite row-value index seeks `(tx_sort, op_offset) > (?, ?)` and `WITHOUT ROWID` tables
 */

// @ts-ignore - `node:sqlite` is built into Node.js 24+
import { DatabaseSync, type StatementSync } from "node:sqlite";
import { preparePrivateDatabaseFile } from "./private-file.ts";
import { SqliteTransactionLostError } from "./errors.ts";
import { IdleVacuum } from "./idle-vacuum.ts";
import {
  DEFAULT_CHUNK_BYTES_THRESHOLD,
  fitIntoChunk,
} from "../engine/log-chunker.ts";
import {
  compareOffsets,
  parseConcreteOffset,
  type ShapeLogOffset,
} from "../offset.ts";
import { formatPgSnapshotWire } from "../pg/xid.ts";
import {
  isChangeMessage,
  type ChangeMessage,
  type ChangeOperation,
  type PgSnapshot,
  type PostgresSnapshotWire,
  type RelationInfo,
  type RowData,
  type ShapeLogMessage,
} from "../types.ts";
import type {
  AppliedCommit,
  CompactionOptions,
  DatabaseIdentity,
  CompactionStats,
  ReadLogResult,
  ReadRawChunkResult,
  RowStateMutation,
  ShapeLogStore,
  StoredEntryOperation,
  StoredLogEntry,
  StoredShapeMeta,
} from "./interface.ts";

export function serializeStoredEntryJson(entry: StoredLogEntry): string {
  if (entry.rawJson !== undefined) return entry.rawJson;
  const json = JSON.stringify(entry.message);
  entry.rawJson = json;
  return json;
}

export function estimateEntryByteSize(entry: StoredLogEntry): number {
  if (entry.byteSize !== undefined) return entry.byteSize;
  const raw = serializeStoredEntryJson(entry);
  const bytes = Buffer.byteLength(raw, "utf8") + 1;
  entry.byteSize = bytes;
  return bytes;
}

export function pushUniqueCheckpoint(
  checkpoints: ShapeLogOffset[],
  offset: ShapeLogOffset
): void {
  const last = checkpoints[checkpoints.length - 1];
  if (!last) {
    checkpoints.push(offset);
    return;
  }
  const cmp = compareOffsets(offset, last);
  if (cmp > 0) {
    checkpoints.push(offset);
  } else if (cmp < 0) {
    if (!checkpoints.some((c) => compareOffsets(c, offset) === 0)) {
      checkpoints.push(offset);
      checkpoints.sort(compareOffsets);
    }
  }
}

export function findNextCheckpoint(
  checkpoints: ShapeLogOffset[],
  afterOffset: string
): ShapeLogOffset | null {
  if (checkpoints.length === 0) return null;
  if (afterOffset === "-1") {
    return checkpoints[0] ?? null;
  }
  let lo = 0;
  let hi = checkpoints.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (compareOffsets(checkpoints[mid]!, afterOffset) <= 0) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo < checkpoints.length ? checkpoints[lo]! : null;
}

/** The head entries of one row that a compaction without a purge keeps. */
interface KeptRowEntries {
  delete?: number;
  insert?: number;
  update?: { seq: number; message: ChangeMessage; json: string };
}

// An insert or delete replaces all previous values. Updates preserve the
// insert operation when the client has never seen this key.
function foldChange(
  previous: ChangeMessage | undefined,
  operation: ChangeOperation,
  message: ChangeMessage
): ChangeMessage {
  const merge = previous && operation === "update";
  const effective = merge && previous.headers.operation === "insert" ? "insert" : operation;
  const folded = {
    ...message,
    headers: { ...message.headers, operation: effective },
    value: merge ? { ...previous.value, ...message.value } : message.value,
  };
  if (effective !== "delete") delete folded.old_value;
  return folded;
}

const SQLITE_INF_OP = Number.MAX_SAFE_INTEGER;
/** `replication_meta` key of a shape's rebuilding mark; see `ShapeLogStore.setShapeRebuilding`. */
const REBUILDING_KEY_PREFIX = "rebuilding:";

function encodeSortableTx(txOffset: bigint): string {
  return txOffset.toString(10).padStart(20, "0");
}

function encodeSqliteOp(opOffset: number): number {
  return opOffset === Number.POSITIVE_INFINITY ? SQLITE_INF_OP : opOffset;
}

function compareEncodedCursor(
  aTxSort: string,
  aOp: number,
  bTxSort: string,
  bOp: number
): number {
  if (aTxSort < bTxSort) return -1;
  if (aTxSort > bTxSort) return 1;
  if (aOp < bOp) return -1;
  if (aOp > bOp) return 1;
  return 0;
}

function serializePgSnapshotJson(snap?: PgSnapshot): string | null {
  if (!snap) return null;
  return JSON.stringify(formatPgSnapshotWire(snap));
}

function deserializePgSnapshotJson(raw: unknown): PgSnapshot | undefined {
  if (!raw || typeof raw !== "string") return undefined;
  const parsed = JSON.parse(raw) as PostgresSnapshotWire;
  return {
    xmin: BigInt(parsed.xmin),
    xmax: BigInt(parsed.xmax),
    xipList: parsed.xip_list.map((x) => BigInt(x)),
  };
}

interface PreparedStmts {
  beginImmediate: StatementSync;
  commit: StatementSync;
  rollback: StatementSync;
  savepoint: StatementSync;
  releaseSavepoint: StatementSync;
  rollbackToSavepoint: StatementSync;
  getLsn: StatementSync;
  setLsn: StatementSync;
  getMetaValue: StatementSync;
  setMetaValue: StatementSync;
  deleteMetaValue: StatementSync;
  getPendingDependencyFlush: StatementSync;
  setPendingDependencyFlush: StatementSync;
  clearPendingDependencyFlush: StatementSync;
  upsertShape: StatementSync;
  getShape: StatementSync;
  listHandles: StatementSync;
  updateLatestOffset: StatementSync;
  updateLogCount: StatementSync;
  updateSnapEnd: StatementSync;
  updateMinValidOffset: StatementSync;
  insertLog: StatementSync;
  insertChunk: StatementSync;
  getCheckpoints: StatementSync;
  insertRowIgnore: StatementSync;
  updateRow: StatementSync;
  deleteRow: StatementSync;
  getRow: StatementSync;
  getAllRows: StatementSync;
  getRowKeys: StatementSync;
  countEntries: StatementSync;
  getRowCount: StatementSync;
  scanInitialChanges: StatementSync;
  scanAfterChanges: StatementSync;
  scanInitialRawChunk: StatementSync;
  scanAfterRawChunk: StatementSync;
  selectCompactBoundary: StatementSync;
  selectCompactCandidateKeys: StatementSync;
  scanHeadForCompact: StatementSync;
  scanLogSizesForChunks: StatementSync;
  updateLogBySeq: StatementSync;
  deleteLogBySeq: StatementSync;
  deleteChunksByHandle: StatementSync;
  deleteLogByHandle: StatementSync;
  deleteRowsByHandle: StatementSync;
  deleteShapeByHandle: StatementSync;
}

export interface SqliteStoreOptions {
  /** SQLite page cache per connection, in MB (default 64). */
  cacheSizeMb?: number;
  /**
   * Memory-mapped I/O window, in MB (default 256; 0 disables). Mapped pages are file
   * cache the kernel can drop, but they count towards RSS and some container limits.
   */
  mmapSizeMb?: number;
  /**
   * How long to wait for another process that still has this SQLite file open
   * (default 60000 ms). See the exclusive-lock note in the constructor.
   */
  lockTimeoutMs?: number;
}

/**
 * What the WAL file is cut back to once a checkpoint has emptied it: what 4000 pages
 * (`wal_autocheckpoint`) take. Without it the file keeps the size of the largest
 * transaction, such as a compaction, until the process stops.
 */
export const WAL_SIZE_LIMIT_BYTES = 16 * 1024 * 1024;

export interface SharedSqliteDatabase {
  readonly db: DatabaseSync;
  readonly filename: string;
  withWriteTx<T>(fn: () => T): T;
  runInLazyWriteBatch<T>(fn: () => T): T;
  isInWriteTx(): boolean;
  onClose?(fn: () => void): void;
  /** Tells the owner that rows were deleted, so their pages may go back to the disk. */
  scheduleVacuum?(): void;
}

/** Distinct JSON texts kept parsed for sharing before starting over. */
const MAX_SHARED_JSON = 1024;

export class SqliteShapeLogStore implements ShapeLogStore {
  public readonly filename: string;
  private readonly onDisk: boolean;
  private readonly db: DatabaseSync;
  private readonly stmts: PreparedStmts;
  private readonly metaCache = new Map<string, StoredShapeMeta>();
  private readonly checkpointsCache = new Map<string, ShapeLogOffset[]>();
  private readonly entryCounts = new Map<string, number>();
  private readonly sharedJson = new Map<string, unknown>();
  private readonly currentChunkBytes = new Map<string, number>();
  // One small incremental page per store, shared by followers of the same change.
  private lastRead?: {
    handle: string;
    afterOffset: string;
    limit: number;
    result: ReadRawChunkResult;
  };
  // Concurrent initial reads often share a large page. Keep only a weak
  // reference, so it can be reclaimed even when there are no further writes.
  private lastSnapshot?: WeakRef<{
    handle: string;
    limit: number;
    result: ReadRawChunkResult;
  }>;
  private cachedLastAppliedLsn: bigint | null = null;
  private writeTxDepth = 0;
  private lazyBatchDepth = 0;
  private lazyBatchBegun = false;
  private readonly closeCallbacks: Array<() => void> = [];
  private readonly vacuum: IdleVacuum | null;

  constructor(filename = ":memory:", options: SqliteStoreOptions = {}) {
    this.filename = filename;
    preparePrivateDatabaseFile(filename);
    this.db = new DatabaseSync(filename);
    const cacheKib = Math.round((options.cacheSizeMb ?? 64) * 1024);
    const mmapBytes = Math.round((options.mmapSizeMb ?? 256) * 1024 * 1024);
    const onDisk = filename !== ":memory:" && filename !== "";
    this.onDisk = onDisk;
    if (onDisk) {
      // One process owns the file at a time. In exclusive locking mode with WAL, the
      // first read takes an exclusive lock that is held until `close()` (or until the
      // process dies). During a rolling deploy on one machine, the new process waits
      // here until the old one has finished its graceful shutdown, so it never loads
      // shape state that the old process is still writing, and it only starts
      // replication after the old process has released the slot.
      const lockTimeoutMs = options.lockTimeoutMs ?? 60_000;
      this.db.exec(`
        PRAGMA locking_mode = EXCLUSIVE;
        PRAGMA busy_timeout = ${Math.max(0, Math.floor(lockTimeoutMs))};
      `);
      try {
        // Must precede `journal_mode = WAL`, which initializes page 1 on a brand-new DB.
        // Harmless no-op on existing DBs created with `auto_vacuum = NONE`.
        this.db.exec(`PRAGMA auto_vacuum = INCREMENTAL;`);
        this.db.exec(`PRAGMA journal_mode = WAL;`);
      } catch (err) {
        this.db.close();
        const msg = err instanceof Error ? err.message : String(err);
        if (/locked|busy/i.test(msg)) {
          throw new Error(
            `SQLite file "${filename}" is still in use by another slipstream-ts process ` +
              `(waited ${lockTimeoutMs} ms for it to stop)`
          );
        }
        throw err;
      }
    }
    this.db.exec(`
      PRAGMA journal_mode = WAL;
      PRAGMA synchronous = NORMAL;
      PRAGMA busy_timeout = 5000;
      PRAGMA temp_store = MEMORY;
      PRAGMA cache_size = -${cacheKib};
      PRAGMA mmap_size = ${mmapBytes};
      PRAGMA wal_autocheckpoint = 4000;
      PRAGMA journal_size_limit = ${WAL_SIZE_LIMIT_BYTES};

      CREATE TABLE IF NOT EXISTS replication_meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS shapes (
        handle TEXT PRIMARY KEY,
        shape_key TEXT NOT NULL,
        definition_json TEXT NOT NULL,
        relation_json TEXT,
        schema_json TEXT NOT NULL,
        snapshot_lsn TEXT NOT NULL,
        pg_snapshot_json TEXT,
        snapshot_end_offset TEXT,
        chunk_bytes_threshold INTEGER,
        current_chunk_bytes INTEGER NOT NULL DEFAULT 0,
        latest_offset TEXT NOT NULL,
        min_valid_offset TEXT NOT NULL,
        created_at_ms INTEGER NOT NULL,
        row_count INTEGER DEFAULT 0,
        log_count INTEGER DEFAULT 0
      );

      CREATE TABLE IF NOT EXISTS shape_log (
        seq INTEGER PRIMARY KEY,
        handle TEXT NOT NULL,
        tx_sort TEXT NOT NULL,
        op_offset INTEGER NOT NULL,
        offset_str TEXT NOT NULL,
        row_key TEXT NOT NULL,
        operation TEXT NOT NULL,
        message_json TEXT NOT NULL
      );

      CREATE INDEX IF NOT EXISTS idx_shape_log_cursor
        ON shape_log (handle, tx_sort, op_offset);

      CREATE TABLE IF NOT EXISTS shape_chunks (
        handle TEXT NOT NULL,
        tx_sort TEXT NOT NULL,
        op_offset INTEGER NOT NULL,
        offset_str TEXT NOT NULL,
        PRIMARY KEY (handle, offset_str)
      ) WITHOUT ROWID;

      CREATE INDEX IF NOT EXISTS idx_shape_chunks_order
        ON shape_chunks (handle, tx_sort, op_offset);

      -- Keep row_json out of the primary key index. With WITHOUT ROWID, a
      -- roughly 1 KiB row can already spill onto its own overflow page.
      CREATE TABLE IF NOT EXISTS shape_rows (
        handle TEXT NOT NULL,
        row_key TEXT NOT NULL,
        row_json TEXT NOT NULL,
        PRIMARY KEY (handle, row_key)
      );
    `);
    this.ensureSchemaMigrations();
    // Drop legacy per-row count triggers (row_count and log_count are updated in O(1)
    // once per batch/compaction instead of executing 2 UPDATE statements per inserted row).
    this.db.exec(`
      DROP TRIGGER IF EXISTS trg_shape_rows_insert;
      DROP TRIGGER IF EXISTS trg_shape_rows_delete;
      DROP TRIGGER IF EXISTS trg_shape_log_insert;
      DROP TRIGGER IF EXISTS trg_shape_log_delete;
    `);

    this.stmts = {
      beginImmediate: this.db.prepare(`BEGIN IMMEDIATE`),
      commit: this.db.prepare(`COMMIT`),
      rollback: this.db.prepare(`ROLLBACK`),
      savepoint: this.db.prepare(`SAVEPOINT nested_write`),
      releaseSavepoint: this.db.prepare(`RELEASE nested_write`),
      rollbackToSavepoint: this.db.prepare(`ROLLBACK TO nested_write`),
      getLsn: this.db.prepare(
        `SELECT value FROM replication_meta WHERE key = 'last_applied_lsn'`
      ),
      setLsn: this.db.prepare(
        `INSERT OR REPLACE INTO replication_meta (key, value) VALUES ('last_applied_lsn', ?)`
      ),
      getMetaValue: this.db.prepare(
        `SELECT value FROM replication_meta WHERE key = ?`
      ),
      setMetaValue: this.db.prepare(
        `INSERT OR REPLACE INTO replication_meta (key, value) VALUES (?, ?)`
      ),
      deleteMetaValue: this.db.prepare(
        `DELETE FROM replication_meta WHERE key = ?`
      ),
      getPendingDependencyFlush: this.db.prepare(
        `SELECT value FROM replication_meta WHERE key = 'pending_dependency_flush'`
      ),
      setPendingDependencyFlush: this.db.prepare(
        `INSERT OR REPLACE INTO replication_meta (key, value) VALUES ('pending_dependency_flush', ?)`
      ),
      clearPendingDependencyFlush: this.db.prepare(
        `DELETE FROM replication_meta WHERE key = 'pending_dependency_flush'`
      ),
      upsertShape: this.db.prepare(`
        INSERT OR REPLACE INTO shapes (
          handle, shape_key, definition_json, relation_json, schema_json,
          snapshot_lsn, pg_snapshot_json, snapshot_end_offset, chunk_bytes_threshold,
          latest_offset, min_valid_offset, created_at_ms, row_count, log_count
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0)
      `),
      getShape: this.db.prepare(`SELECT * FROM shapes WHERE handle = ?`),
      listHandles: this.db.prepare(
        `SELECT handle FROM shapes ORDER BY created_at_ms ASC`
      ),
      updateLatestOffset: this.db.prepare(`
        UPDATE shapes
        SET latest_offset = ?, current_chunk_bytes = ?,
            log_count = CASE WHEN log_count IS NOT NULL THEN MAX(0, log_count + ?) ELSE NULL END,
            row_count = CASE WHEN row_count IS NOT NULL THEN MAX(0, row_count + ?) ELSE NULL END
        WHERE handle = ?
      `),
      updateLogCount: this.db.prepare(`
        UPDATE shapes
        SET current_chunk_bytes = ?, log_count = CASE WHEN log_count IS NOT NULL THEN ? ELSE NULL END
        WHERE handle = ?
      `),
      updateSnapEnd: this.db.prepare(
        `UPDATE shapes SET snapshot_end_offset = ? WHERE handle = ?`
      ),
      updateMinValidOffset: this.db.prepare(
        `UPDATE shapes SET min_valid_offset = ? WHERE handle = ?`
      ),
      insertLog: this.db.prepare(`
        INSERT INTO shape_log (
          handle, tx_sort, op_offset, offset_str, row_key, operation, message_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
      `),
      insertChunk: this.db.prepare(`
        INSERT OR IGNORE INTO shape_chunks (handle, tx_sort, op_offset, offset_str)
        VALUES (?, ?, ?, ?)
      `),
      getCheckpoints: this.db.prepare(`
        SELECT offset_str FROM shape_chunks
        WHERE handle = ?
        ORDER BY tx_sort ASC, op_offset ASC
      `),
      insertRowIgnore: this.db.prepare(`
        INSERT OR IGNORE INTO shape_rows (handle, row_key, row_json)
        VALUES (?, ?, ?)
      `),
      updateRow: this.db.prepare(`
        UPDATE shape_rows SET row_json = ? WHERE handle = ? AND row_key = ?
      `),
      deleteRow: this.db.prepare(
        `DELETE FROM shape_rows WHERE handle = ? AND row_key = ?`
      ),
      getRow: this.db.prepare(
        `SELECT row_json FROM shape_rows WHERE handle = ? AND row_key = ?`
      ),
      getAllRows: this.db.prepare(
        `SELECT row_key, row_json FROM shape_rows WHERE handle = ?`
      ),
      getRowKeys: this.db.prepare(
        `SELECT row_key FROM shape_rows WHERE handle = ?`
      ),
      countEntries: this.db.prepare(
        `SELECT COUNT(*) AS cnt FROM shape_log WHERE handle = ?`
      ),
      getRowCount: this.db.prepare(
        `SELECT row_count, log_count FROM shapes WHERE handle = ?`
      ),
      scanInitialChanges: this.db.prepare(`
        SELECT row_key, operation, offset_str, message_json
        FROM shape_log
        WHERE handle = ?
        ORDER BY tx_sort ASC, op_offset ASC, seq ASC
      `),
      scanAfterChanges: this.db.prepare(`
        SELECT offset_str, message_json
        FROM shape_log
        WHERE handle = ?
          AND operation NOT IN ('control', 'event')
          AND (tx_sort, op_offset) > (?, ?)
        ORDER BY tx_sort ASC, op_offset ASC, seq ASC
        LIMIT ?
      `),
      scanInitialRawChunk: this.db.prepare(`
        SELECT tx_sort, op_offset, row_key, operation, offset_str, message_json
        FROM shape_log
        WHERE handle = ?
        ORDER BY tx_sort ASC, op_offset ASC, seq ASC
      `),
      scanAfterRawChunk: this.db.prepare(`
        SELECT tx_sort, op_offset, offset_str, message_json
        FROM shape_log
        WHERE handle = ?
          AND (tx_sort, op_offset) > (?, ?)
        ORDER BY tx_sort ASC, op_offset ASC, seq ASC
      `),
      // Compaction reads the log in offset order and never holds all of it in memory.
      selectCompactBoundary: this.db.prepare(`
        SELECT seq, tx_sort, op_offset, offset_str
        FROM shape_log
        WHERE handle = ?
        ORDER BY tx_sort ASC, op_offset ASC, seq ASC
        LIMIT 1 OFFSET ?
      `),
      // Keys whose head entries can change when compacted: more than one change, or a
      // lone update/delete. A lone insert is already in its compacted form.
      selectCompactCandidateKeys: this.db.prepare(`
        SELECT row_key, COUNT(*) AS cnt
        FROM shape_log
        WHERE handle = ?
          AND operation IN ('insert', 'update', 'delete')
          AND (tx_sort, op_offset, seq) <= (?, ?, ?)
        GROUP BY row_key
        HAVING COUNT(*) > 1 OR MAX(operation) = 'update' OR (? AND MAX(operation) = 'delete')
      `),
      scanHeadForCompact: this.db.prepare(`
        SELECT seq, row_key, operation, message_json
        FROM shape_log
        WHERE handle = ?
          AND operation IN ('insert', 'update', 'delete')
          AND (tx_sort, op_offset, seq) <= (?, ?, ?)
          AND (? OR row_key IN (SELECT value FROM json_each(?)))
        ORDER BY tx_sort ASC, op_offset ASC, seq ASC
      `),
      // Read encoded byte lengths without loading overflow pages for wide JSON.
      scanLogSizesForChunks: this.db.prepare(`
        SELECT tx_sort, op_offset, offset_str,
          octet_length(message_json) AS bytes
        FROM shape_log
        WHERE handle = ?
        ORDER BY tx_sort ASC, op_offset ASC, seq ASC
      `),
      updateLogBySeq: this.db.prepare(`
        UPDATE shape_log SET operation = ?, message_json = ? WHERE seq = ?
      `),
      deleteLogBySeq: this.db.prepare(`DELETE FROM shape_log WHERE seq = ?`),
      deleteChunksByHandle: this.db.prepare(
        `DELETE FROM shape_chunks WHERE handle = ?`
      ),
      deleteLogByHandle: this.db.prepare(
        `DELETE FROM shape_log WHERE handle = ?`
      ),
      deleteRowsByHandle: this.db.prepare(
        `DELETE FROM shape_rows WHERE handle = ?`
      ),
      deleteShapeByHandle: this.db.prepare(
        `DELETE FROM shapes WHERE handle = ?`
      ),
    };
    this.vacuum = onDisk ? new IdleVacuum(this.db) : null;
  }

  private ensureSchemaMigrations(): void {
    const cols = this.db
      .prepare(`PRAGMA table_info(shapes)`)
      .all() as Array<{ name: string }>;
    const names = new Set(cols.map((c) => c.name));
    if (!names.has("pg_snapshot_json")) {
      this.db.exec(`ALTER TABLE shapes ADD COLUMN pg_snapshot_json TEXT`);
    }
    if (!names.has("row_count")) {
      // Leave pre-existing rows NULL instead of running an expensive COUNT(*) migration on boot;
      // newly created shapes default to 0 and stay updated in O(1) via triggers.
      this.db.exec(`ALTER TABLE shapes ADD COLUMN row_count INTEGER`);
    }
    if (!names.has("log_count")) {
      this.db.exec(`ALTER TABLE shapes ADD COLUMN log_count INTEGER`);
    }
    if (!names.has("snapshot_end_offset")) {
      // Shapes stored before this column existed were all complete. Give them the
      // value the engine used to fall back to, so that NULL can mean "the initial
      // snapshot never finished" from here on. One transaction: a crash between
      // the two statements would otherwise leave every shape looking unfinished.
      this.db.exec(`BEGIN IMMEDIATE`);
      try {
        this.db.exec(`
          ALTER TABLE shapes ADD COLUMN snapshot_end_offset TEXT;
          UPDATE shapes SET snapshot_end_offset = latest_offset;
        `);
        this.db.exec(`COMMIT`);
      } catch (err) {
        this.db.exec(`ROLLBACK`);
        throw err;
      }
    }
    // Older stores started a fresh byte budget on every restart. Preserve
    // that once on upgrade, then persist the budget with each log change.
    if (!names.has("current_chunk_bytes")) {
      this.db.exec(`ALTER TABLE shapes ADD COLUMN current_chunk_bytes INTEGER NOT NULL DEFAULT 0`);
    }
    if (!names.has("chunk_bytes_threshold")) {
      this.db.exec(
        `ALTER TABLE shapes ADD COLUMN chunk_bytes_threshold INTEGER`
      );
    }
    // A rebuilding mark without a shape: the process stopped while a query whose rows
    // are only stored at the end of its first snapshot was loading. Nothing refers to it.
    this.db
      .prepare(
        `DELETE FROM replication_meta
          WHERE key LIKE ? AND substr(key, ?) NOT IN (SELECT handle FROM shapes)`
      )
      .run(`${REBUILDING_KEY_PREFIX}%`, REBUILDING_KEY_PREFIX.length + 1);
  }

  /**
   * Runs `fn` inside one SQLite write transaction. Every store write made inside `fn`
   * (`appendBatch`, `compact`, `deleteShape`, `setLastAppliedLsn`, ...) joins it, so a
   * whole WAL commit (all touched shapes plus the replication position) costs one
   * `BEGIN IMMEDIATE`/`COMMIT`. Writes inside nest as savepoints: a single failing
   * write rolls back only its own changes and the outer transaction still commits.
   * Whenever a transaction or savepoint rolls back, the write-through caches are
   * dropped so they are reloaded from what is actually on disk.
   */
  transaction<T>(fn: () => T): T {
    try {
      return this.withWriteTx(fn);
    } catch (err) {
      // Writes that succeeded inside `fn` already updated the write-through caches,
      // but SQLite just rolled them back (whole transaction or savepoint). Reload
      // from disk on next access.
      this.dropCaches();
      throw err;
    }
  }

  /**
   * Runs `fn` inside a lazy write batch: only starts `BEGIN IMMEDIATE` on the first
   * actual write inside `fn`, so no-op / filtered-out WAL transactions execute 0 SQLite tx ops.
   */
  runInLazyWriteBatch<T>(fn: () => T): T {
    if (this.writeTxDepth > 0 || this.lazyBatchDepth > 0) {
      return fn();
    }
    this.lazyBatchDepth = 1;
    this.lazyBatchBegun = false;
    try {
      const res = fn();
      if (this.lazyBatchBegun) {
        // See withWriteTx: a caught write failure can leave no transaction to commit.
        if (!this.db.isTransaction) throw new SqliteTransactionLostError();
        this.stmts.commit.run();
        this.writeTxDepth--;
      }
      return res;
    } catch (err) {
      if (this.lazyBatchBegun) {
        this.writeTxDepth--;
        try {
          this.stmts.rollback.run();
        } catch {
          // Ignore secondary rollback error
        }
        this.dropCaches();
      }
      throw err;
    } finally {
      this.lazyBatchDepth = 0;
      this.lazyBatchBegun = false;
    }
  }

  private withWriteTx<T>(fn: () => T): T {
    // This covers append, compaction, handle replacement and nested writes.
    this.lastRead = undefined;
    this.lastSnapshot = undefined;
    if (this.lazyBatchDepth > 0 && !this.lazyBatchBegun && this.writeTxDepth === 0) {
      this.stmts.beginImmediate.run();
      this.lazyBatchBegun = true;
      this.writeTxDepth++;
    }
    const nested = this.writeTxDepth > 0;
    // The enclosing transaction is gone (SQLite rolled it back after SQLITE_FULL or an I/O
    // error). A SAVEPOINT now would open a new transaction, and its RELEASE would commit
    // this write on its own, outside the unit it belongs to (#130).
    if (nested && !this.db.isTransaction) throw new SqliteTransactionLostError();
    if (nested) {
      this.stmts.savepoint.run();
    } else {
      this.stmts.beginImmediate.run();
    }
    this.writeTxDepth++;
    let result: T;
    try {
      result = fn();
    } catch (err) {
      this.writeTxDepth--;
      try {
        if (nested) {
          this.stmts.rollbackToSavepoint.run();
          this.stmts.releaseSavepoint.run();
        } else {
          this.stmts.rollback.run();
        }
      } catch (rollbackErr) {
        // After SQLITE_FULL, SQLITE_IOERR and a few others SQLite may already have rolled
        // back the whole transaction, savepoints included, so there is nothing left to
        // undo. Report the error that caused it, not "no such savepoint" (#130).
        if (this.db.isTransaction) throw rollbackErr;
      }
      throw err;
    }
    this.writeTxDepth--;
    // A write inside `fn` failed and SQLite undid the whole transaction, but the error was
    // caught (a per-query isolation, say). Everything after it ran outside the transaction;
    // fail the unit so the caller does not take it as stored (#130).
    if (!this.db.isTransaction) throw new SqliteTransactionLostError();
    if (nested) {
      this.stmts.releaseSavepoint.run();
    } else {
      try {
        this.stmts.commit.run();
      } catch (err) {
        try {
          this.stmts.rollback.run();
        } catch {
          // COMMIT failures can leave no open transaction to roll back.
        }
        throw err;
      }
    }
    return result;
  }

  private dropCaches(): void {
    this.metaCache.clear();
    this.checkpointsCache.clear();
    this.entryCounts.clear();
    this.currentChunkBytes.clear();
    this.cachedLastAppliedLsn = null;
  }

  getLastAppliedLsn(): bigint {
    if (this.cachedLastAppliedLsn !== null) {
      return this.cachedLastAppliedLsn;
    }
    const row = this.stmts.getLsn.get() as { value: string } | undefined;
    const val = row ? BigInt(row.value) : 0n;
    this.cachedLastAppliedLsn = val;
    return val;
  }

  setLastAppliedLsn(lsn: bigint, commit?: AppliedCommit): void {
    const prev = this.getLastAppliedLsn();
    if (lsn <= prev) return;
    if (!commit) {
      this.stmts.setLsn.run(lsn.toString(10));
      this.cachedLastAppliedLsn = lsn;
      return;
    }
    // Position and commit identity in one write, so they always describe each other.
    this.transaction(() => {
      this.stmts.setLsn.run(lsn.toString(10));
      this.stmts.setMetaValue.run(
        "last_applied_commit",
        JSON.stringify({
          lsn: commit.lsn.toString(10),
          commitRecordLsn: commit.commitRecordLsn.toString(10),
          xid: commit.xid,
          commitTimestampUs: commit.commitTimestampUs.toString(10),
        })
      );
    });
    this.cachedLastAppliedLsn = lsn;
  }

  getLastAppliedCommit(): AppliedCommit | null {
    const row = this.stmts.getMetaValue.get("last_applied_commit") as
      | { value: string }
      | undefined;
    if (!row) return null;
    try {
      const parsed = JSON.parse(row.value) as Record<string, unknown>;
      return {
        lsn: BigInt(parsed.lsn as string),
        commitRecordLsn: BigInt(parsed.commitRecordLsn as string),
        xid: Number(parsed.xid),
        commitTimestampUs: BigInt(parsed.commitTimestampUs as string),
      };
    } catch {
      return null;
    }
  }

  rewindLastAppliedLsn(lsn: bigint): void {
    this.transaction(() => {
      this.stmts.setLsn.run(lsn.toString(10));
      this.stmts.deleteMetaValue.run("last_applied_commit");
    });
    this.cachedLastAppliedLsn = lsn;
  }

  getDatabaseIdentity(): DatabaseIdentity | null {
    const row = this.stmts.getMetaValue.get("database_identity") as
      | { value: string }
      | undefined;
    if (!row) return null;
    try {
      const parsed = JSON.parse(row.value) as Record<string, unknown>;
      if (typeof parsed.systemId !== "string") return null;
      return { systemId: parsed.systemId, timeline: Number(parsed.timeline) };
    } catch {
      return null;
    }
  }

  setDatabaseIdentity(identity: DatabaseIdentity): void {
    this.stmts.setMetaValue.run(
      "database_identity",
      JSON.stringify({ systemId: identity.systemId, timeline: identity.timeline })
    );
  }

  getPendingDependencyFlush(): string[] {
    const row = this.stmts.getPendingDependencyFlush.get() as
      | { value: string }
      | undefined;
    if (!row) return [];
    try {
      const parsed: unknown = JSON.parse(row.value);
      return Array.isArray(parsed)
        ? parsed.filter((h): h is string => typeof h === "string")
        : [];
    } catch {
      return [];
    }
  }

  setPendingDependencyFlush(handles: string[]): void {
    if (handles.length === 0) {
      this.stmts.clearPendingDependencyFlush.run();
    } else {
      this.stmts.setPendingDependencyFlush.run(JSON.stringify(handles));
    }
  }

  setShapeRebuilding(handle: string, rebuilding: boolean): void {
    // Through `withWriteTx`, so that inside a store transaction or lazy batch the mark
    // commits or rolls back with the writes around it.
    this.withWriteTx(() => {
      if (rebuilding) {
        this.stmts.setMetaValue.run(REBUILDING_KEY_PREFIX + handle, "1");
      } else {
        this.stmts.deleteMetaValue.run(REBUILDING_KEY_PREFIX + handle);
      }
    });
  }

  isShapeRebuilding(handle: string): boolean {
    return this.stmts.getMetaValue.get(REBUILDING_KEY_PREFIX + handle) !== undefined;
  }

  initShape(meta: StoredShapeMeta): void {
    const cps: ShapeLogOffset[] = [];
    this.withWriteTx(() => {
      this.stmts.upsertShape.run(
        meta.handle,
        meta.shapeKey,
        JSON.stringify(meta.definition),
        meta.relation ? JSON.stringify(meta.relation) : null,
        JSON.stringify(meta.schema),
        meta.snapshotLsn.toString(10),
        serializePgSnapshotJson(meta.pgSnapshot),
        meta.snapshotEndOffset ?? null,
        meta.chunkBytesThreshold ?? null,
        meta.latestOffset,
        meta.minValidOffset,
        meta.createdAtMs
      );
      if (meta.snapshotEndOffset) {
        this.insertCheckpointDb(meta.handle, meta.snapshotEndOffset);
        cps.push(meta.snapshotEndOffset);
      }
    });
    const cachedMeta: StoredShapeMeta = { ...meta };
    this.metaCache.set(meta.handle, cachedMeta);
    this.currentChunkBytes.set(meta.handle, 0);
    this.entryCounts.set(meta.handle, 0);
    this.checkpointsCache.set(meta.handle, cps);
  }

  private insertCheckpointDb(handle: string, offset: ShapeLogOffset): void {
    const parsed = parseConcreteOffset(offset);
    if (!parsed) return;
    this.stmts.insertChunk.run(
      handle,
      encodeSortableTx(parsed.txOffset),
      encodeSqliteOp(parsed.opOffset),
      offset
    );
  }

  private getCheckpoints(handle: string): ShapeLogOffset[] {
    const cached = this.checkpointsCache.get(handle);
    if (cached) return cached;
    const rows = this.stmts.getCheckpoints.all(handle) as Array<{
      offset_str: string;
    }>;
    const list = rows.map((r) => r.offset_str as ShapeLogOffset);
    this.checkpointsCache.set(handle, list);
    return list;
  }

  /**
   * Parses JSON that many shapes store alike (every shape of a table has the same columns)
   * into one value they share, which must not be changed.
   */
  private parseShared<T>(json: string): T {
    let value = this.sharedJson.get(json);
    if (value === undefined) {
      value = JSON.parse(json) as unknown;
      // Old versions of altered tables: start over rather than keep them all.
      if (this.sharedJson.size >= MAX_SHARED_JSON) this.sharedJson.clear();
      this.sharedJson.set(json, value);
    }
    return value as T;
  }

  getShapeMeta(handle: string): StoredShapeMeta | null {
    const cached = this.metaCache.get(handle);
    if (cached) return cached;

    const row = this.stmts.getShape.get(handle) as
      | Record<string, unknown>
      | undefined;
    if (!row) return null;
    const meta: StoredShapeMeta = {
      handle: String(row.handle),
      shapeKey: String(row.shape_key),
      definition: JSON.parse(String(row.definition_json)),
      // The outer object is this shape's own: adopted partitions are set on it.
      relation: row.relation_json
        ? { ...this.parseShared<RelationInfo>(String(row.relation_json)) }
        : undefined,
      schema: this.parseShared<StoredShapeMeta["schema"]>(String(row.schema_json)),
      snapshotLsn: BigInt(String(row.snapshot_lsn)),
      pgSnapshot: deserializePgSnapshotJson(row.pg_snapshot_json),
      snapshotEndOffset: row.snapshot_end_offset
        ? (String(row.snapshot_end_offset) as ShapeLogOffset)
        : undefined,
      chunkBytesThreshold:
        row.chunk_bytes_threshold !== null &&
        row.chunk_bytes_threshold !== undefined
          ? Number(row.chunk_bytes_threshold)
          : undefined,
      latestOffset: String(row.latest_offset) as ShapeLogOffset,
      // Older purges could advance the floor within the initial snapshot.
      // Transaction zero contains no WAL deletes to invalidate a cursor.
      minValidOffset: String(row.min_valid_offset).startsWith("0_") ? "-1" : String(row.min_valid_offset),
      createdAtMs: Number(row.created_at_ms),
    };
    this.currentChunkBytes.set(handle, Number(row.current_chunk_bytes));
    this.metaCache.set(handle, meta);
    return meta;
  }

  setShapeRelation(handle: string, relation: RelationInfo): void {
    this.db
      .prepare(`UPDATE shapes SET relation_json = ? WHERE handle = ?`)
      .run(JSON.stringify(relation), handle);
    const cached = this.metaCache.get(handle);
    if (cached) this.metaCache.set(handle, { ...cached, relation });
  }

  listHandles(): string[] {
    const rows = this.stmts.listHandles.all() as Array<{ handle: string }>;
    return rows.map((r) => String(r.handle));
  }

  appendBatch(
    handle: string,
    entries: StoredLogEntry[],
    rowMutations: RowStateMutation[],
    latestOffset: ShapeLogOffset,
    options?: {
      forceChunkCheckpoint?: boolean;
      snapshotEndOffset?: ShapeLogOffset;
    }
  ): void {
    const meta = this.getShapeMeta(handle);
    if (!meta) {
      throw new Error(`Unknown shape handle "${handle}"`);
    }
    const threshold =
      meta.chunkBytesThreshold ?? DEFAULT_CHUNK_BYTES_THRESHOLD;
    let chunkBytes = this.currentChunkBytes.get(handle) ?? 0;
    const checkpoints = this.getCheckpoints(handle);
    const prevCount = this.getEntryCount(handle);

    const {
      insertLog,
      insertChunk,
      insertRowIgnore,
      updateRow,
      deleteRow,
      updateLatestOffset,
      updateSnapEnd,
    } = this.stmts;

    try {
      this.withWriteTx(() => {
        let lastTxOffset: bigint | null = null;
        let lastTxSort = "";

        for (const entry of entries) {
          const msgJson = serializeStoredEntryJson(entry);
          let txSort: string;
          if (lastTxOffset === entry.txOffset) {
            txSort = lastTxSort;
          } else {
            txSort = encodeSortableTx(entry.txOffset);
            lastTxOffset = entry.txOffset;
            lastTxSort = txSort;
          }
          const opCol = encodeSqliteOp(entry.opOffset);
          insertLog.run(
            handle,
            txSort,
            opCol,
            entry.offset,
            entry.key,
            entry.operation,
            msgJson
          );

          const byteSize =
            entry.byteSize ?? Buffer.byteLength(msgJson, "utf8") + 1;
          entry.byteSize = byteSize;
          const fit = fitIntoChunk(byteSize, chunkBytes, threshold);
          chunkBytes = fit.chunkBytesSize;
          if (fit.exceeded) {
            insertChunk.run(handle, txSort, opCol, entry.offset);
            pushUniqueCheckpoint(checkpoints, entry.offset);
          }
        }

        if (options?.snapshotEndOffset) {
          updateSnapEnd.run(options.snapshotEndOffset, handle);
          const p = parseConcreteOffset(options.snapshotEndOffset);
          if (p) {
            insertChunk.run(
              handle,
              encodeSortableTx(p.txOffset),
              encodeSqliteOp(p.opOffset),
              options.snapshotEndOffset
            );
            pushUniqueCheckpoint(checkpoints, options.snapshotEndOffset);
          }
          meta.snapshotEndOffset = options.snapshotEndOffset;
        }

        if (options?.forceChunkCheckpoint) {
          const cpOffset =
            entries.length > 0 ? entries[entries.length - 1]!.offset : latestOffset;
          const parsed = parseConcreteOffset(cpOffset);
          if (parsed) {
            insertChunk.run(
              handle,
              encodeSortableTx(parsed.txOffset),
              encodeSqliteOp(parsed.opOffset),
              cpOffset
            );
            pushUniqueCheckpoint(checkpoints, cpOffset);
          }
          chunkBytes = 0;
        }

        let rowDelta = 0;
        for (let i = 0; i < rowMutations.length; i++) {
          const mut = rowMutations[i]!;
          if (mut.kind === "upsert") {
            const rowJson = JSON.stringify(mut.row);
            // Live updates usually replace an existing row. Log entries and mutations
            // can differ, so use this only as a hint and still insert on a miss.
            if (
              entries[i]?.operation === "update" &&
              Number(updateRow.run(rowJson, handle, mut.key).changes) > 0
            ) continue;
            const inserted = insertRowIgnore.run(handle, mut.key, rowJson);
            if (Number(inserted.changes) > 0) {
              rowDelta += 1;
            } else {
              updateRow.run(rowJson, handle, mut.key);
            }
          } else {
            const deleted = deleteRow.run(handle, mut.key);
            rowDelta -= Number(deleted.changes);
          }
        }
        updateLatestOffset.run(latestOffset, chunkBytes, entries.length, rowDelta, handle);
      });

      meta.latestOffset = latestOffset;
      this.currentChunkBytes.set(handle, chunkBytes);
      this.entryCounts.set(handle, prevCount + entries.length);
    } catch (err) {
      this.checkpointsCache.delete(handle);
      throw err;
    }
  }

  readAfter(
    handle: string,
    afterOffset: string,
    limit: number
  ): ReadLogResult<ChangeMessage> {
    const meta = this.getShapeMeta(handle);
    if (!meta) {
      throw new Error(`Unknown shape handle "${handle}"`);
    }

    if (afterOffset === "-1") {
      const out: ChangeMessage[] = [];
      const seenInserted = new Set<string>();
      let lastReadOffset: ShapeLogOffset | null = null;
      let hasMore = false;

      const iter = this.stmts.scanInitialChanges.iterate(handle) as Iterable<{
        row_key: string;
        operation: string;
        offset_str: string;
        message_json: string;
      }>;

      for (const r of iter) {
        if (r.operation === "control" || r.operation === "event") {
          continue;
        }
        if (out.length < limit) {
          if (r.operation === "insert") {
            seenInserted.add(r.row_key);
          } else if (r.operation === "delete" && !seenInserted.has(r.row_key)) {
            continue;
          }
          const parsed = JSON.parse(r.message_json) as ShapeLogMessage;
          if (!isChangeMessage(parsed)) continue;
          out.push(parsed);
          lastReadOffset = r.offset_str as ShapeLogOffset;
        } else {
          if (r.operation === "delete" && !seenInserted.has(r.row_key)) {
            continue;
          }
          hasMore = true;
          break;
        }
      }

      return {
        entries: out,
        hasMore,
        nextOffset: lastReadOffset ?? meta.latestOffset,
      };
    }

    const parsed = parseConcreteOffset(afterOffset);
    if (!parsed) {
      throw new Error(`Invalid offset "${afterOffset}"`);
    }
    const txSort = encodeSortableTx(parsed.txOffset);
    const opCol = encodeSqliteOp(parsed.opOffset);

    const rows = this.stmts.scanAfterChanges.all(
      handle,
      txSort,
      opCol,
      limit + 1
    ) as Array<{
      offset_str: string;
      message_json: string;
    }>;

    const hasMore = rows.length > limit;
    const slice = hasMore ? rows.slice(0, limit) : rows;
    const entries = slice.map((r) => JSON.parse(r.message_json) as ChangeMessage);
    const nextOffset: ShapeLogOffset =
      slice.length > 0
        ? (slice[slice.length - 1]!.offset_str as ShapeLogOffset)
        : (afterOffset as ShapeLogOffset);

    return { entries, hasMore, nextOffset };
  }

  readChunk(
    handle: string,
    afterOffset: string,
    limit: number
  ): ReadLogResult<ShapeLogMessage> {
    const raw = this.readChunkRaw(handle, afterOffset, limit);
    return {
      entries: raw.rawJsonItems.map((j) => JSON.parse(j) as ShapeLogMessage),
      hasMore: raw.hasMore,
      nextOffset: raw.nextOffset,
      hitChunkBoundary: raw.hitChunkBoundary,
    };
  }

  readChunkRaw(
    handle: string,
    afterOffset: string,
    limit: number
  ): ReadRawChunkResult {
    const meta = this.getShapeMeta(handle);
    if (!meta) {
      throw new Error(`Unknown shape handle "${handle}"`);
    }

    const prev = this.lastRead;
    if (prev && prev.handle === handle && prev.afterOffset === afterOffset && prev.limit === limit) {
      return { ...prev.result, rawJsonItems: prev.result.rawJsonItems.slice() };
    }

    const checkpoints = this.getCheckpoints(handle);
    const ceilingCheckpoint = findNextCheckpoint(checkpoints, afterOffset);
    const parsedCeiling = ceilingCheckpoint
      ? parseConcreteOffset(ceilingCheckpoint)
      : null;
    const ceilTxSort = parsedCeiling
      ? encodeSortableTx(parsedCeiling.txOffset)
      : null;
    const ceilOpCol = parsedCeiling
      ? encodeSqliteOp(parsedCeiling.opOffset)
      : 0;

    if (afterOffset === "-1") {
      const page = this.lastSnapshot?.deref();
      if (page && page.handle === handle && page.limit === limit) {
        return { ...page.result, rawJsonItems: page.result.rawJsonItems.slice() };
      }
      const rawJsonItems: string[] = [];
      const seenInserted = new Set<string>();
      let lastReadOffset: ShapeLogOffset | null = null;
      let hitChunkBoundary = false;
      let sawCeilingRow = false;
      let hasMore = false;

      const iter = this.stmts.scanInitialRawChunk.iterate(handle) as Iterable<{
        tx_sort: string;
        op_offset: number;
        row_key: string;
        operation: string;
        offset_str: string;
        message_json: string;
      }>;

      for (const r of iter) {
        const cmpCeil =
          ceilTxSort !== null
            ? compareEncodedCursor(
                r.tx_sort,
                Number(r.op_offset),
                ceilTxSort,
                ceilOpCol
              )
            : -1;

        if (!hitChunkBoundary && rawJsonItems.length < limit) {
          if (ceilTxSort !== null && cmpCeil > 0) {
            hitChunkBoundary = true;
            if (r.operation === "delete" && !seenInserted.has(r.row_key)) {
              continue;
            }
            hasMore = true;
            break;
          }

          if (r.operation === "insert") {
            seenInserted.add(r.row_key);
          } else if (r.operation === "delete" && !seenInserted.has(r.row_key)) {
            continue;
          }

          rawJsonItems.push(r.message_json);
          lastReadOffset = r.offset_str as ShapeLogOffset;

          if (ceilTxSort !== null && cmpCeil === 0) {
            sawCeilingRow = true;
          }
          continue;
        }

        // Either `rawJsonItems.length === limit` or we need to verify if another entry shares `ceilingCheckpoint`
        if (r.operation === "delete" && !seenInserted.has(r.row_key)) {
          continue;
        }
        if (sawCeilingRow && ceilTxSort !== null && cmpCeil > 0) {
          hitChunkBoundary = true;
        }
        hasMore = true;
        break;
      }

      if (sawCeilingRow && !hasMore) {
        hitChunkBoundary = true;
      }

      const nextOffset: ShapeLogOffset =
        lastReadOffset ??
        (hitChunkBoundary && ceilingCheckpoint
          ? ceilingCheckpoint
          : (meta.snapshotEndOffset ?? meta.latestOffset));

      const result = { rawJsonItems, hasMore, nextOffset, hitChunkBoundary };
      if (rawJsonItems.length && !this.db.isTransaction) {
        // WeakRef keeps its target alive through this JS job. Reuse that
        // slot on misses so a synchronous scan cannot pin many large pages.
        const saved = { ...result, rawJsonItems: rawJsonItems.slice() };
        if (page) {
          page.handle = handle;
          page.limit = limit;
          page.result = saved;
        } else {
          this.lastSnapshot = new WeakRef({ handle, limit, result: saved });
        }
      }
      return result;
    }

    const parsed = parseConcreteOffset(afterOffset);
    if (!parsed) {
      throw new Error(`Invalid offset "${afterOffset}"`);
    }
    const txSort = encodeSortableTx(parsed.txOffset);
    const opCol = encodeSqliteOp(parsed.opOffset);

    const rawJsonItems: string[] = [];
    let lastReadOffset: ShapeLogOffset | null = null;
    let hitChunkBoundary = false;
    let sawCeilingRow = false;
    let hasMore = false;

    const iter = this.stmts.scanAfterRawChunk.iterate(
      handle,
      txSort,
      opCol
    ) as Iterable<{
      tx_sort: string;
      op_offset: number;
      offset_str: string;
      message_json: string;
    }>;

    for (const r of iter) {
      const cmpCeil =
        ceilTxSort !== null
          ? compareEncodedCursor(
              r.tx_sort,
              Number(r.op_offset),
              ceilTxSort,
              ceilOpCol
            )
          : -1;

      if (rawJsonItems.length < limit) {
        if (ceilTxSort !== null && cmpCeil > 0) {
          hitChunkBoundary = true;
          hasMore = true;
          break;
        }
        rawJsonItems.push(r.message_json);
        lastReadOffset = r.offset_str as ShapeLogOffset;
        if (ceilTxSort !== null && cmpCeil === 0) {
          sawCeilingRow = true;
        }
        continue;
      }

      if (sawCeilingRow && ceilTxSort !== null && cmpCeil > 0) {
        hitChunkBoundary = true;
      }
      hasMore = true;
      break;
    }

    if (sawCeilingRow && !hasMore) {
      hitChunkBoundary = true;
    }

    const nextOffset: ShapeLogOffset =
      lastReadOffset ??
      (hitChunkBoundary && ceilingCheckpoint
        ? ceilingCheckpoint
        : (afterOffset as ShapeLogOffset));

    const result = { rawJsonItems, hasMore, nextOffset, hitChunkBoundary };
    // Never retain speculative reads across rollback. Bound retained JSON to
    // 64K code units and keep the caller's mutable array out of the cache.
    if (
      rawJsonItems.length > 0 && rawJsonItems.length <= 256 &&
      afterOffset.length <= 64 &&
      rawJsonItems.reduce((size, item) => size + item.length, 0) <= 65536 &&
      !this.db.isTransaction
    ) {
      this.lastRead = {
        handle, afterOffset, limit,
        result: { ...result, rawJsonItems: rawJsonItems.slice() },
      };
    }
    return result;
  }

  getRowState(handle: string, rowKey: string): RowData | null {
    const row = this.stmts.getRow.get(handle, rowKey) as
      | { row_json: string }
      | undefined;
    return row ? (JSON.parse(row.row_json) as RowData) : null;
  }

  getAllRowStates(handle: string): ReadonlyMap<string, RowData> {
    const rows = this.stmts.getAllRows.all(handle) as Array<{
      row_key: string;
      row_json: string;
    }>;
    const map = new Map<string, RowData>();
    for (const r of rows) {
      map.set(r.row_key, JSON.parse(r.row_json) as RowData);
    }
    return map;
  }

  getRowKeys(handle: string): Iterable<string> {
    const rows = this.stmts.getRowKeys.all(handle) as Array<{ row_key: string }>;
    return rows.map((r) => r.row_key);
  }

  getEntryCount(handle: string): number {
    const cached = this.entryCounts.get(handle);
    if (cached !== undefined) return cached;
    // Kept with every write, so a restart does not count each shape's whole log. NULL in
    // a shape stored before the column existed.
    const stored = (this.stmts.getRowCount.get(handle) as { log_count: number | null } | undefined)
      ?.log_count;
    return stored == null ? this.countEntries(handle) : this.cacheEntryCount(handle, Number(stored));
  }

  private countEntries(handle: string): number {
    const row = this.stmts.countEntries.get(handle) as { cnt: number };
    return this.cacheEntryCount(handle, Number(row?.cnt ?? 0));
  }

  private cacheEntryCount(handle: string, count: number): number {
    this.entryCounts.set(handle, count);
    return count;
  }

  getShapeStats(handle: string): {
    rowCount: number | null;
    logEntries: number | null;
    chunkCount: number;
  } {
    const row = this.stmts.getRowCount.get(handle) as
      | { row_count: number | null; log_count: number | null }
      | undefined;
    const cachedLog = this.entryCounts.get(handle);
    return {
      rowCount: row && row.row_count !== null ? Number(row.row_count) : null,
      logEntries:
        cachedLog !== undefined
          ? cachedLog
          : row && row.log_count !== null
            ? Number(row.log_count)
            : null,
      chunkCount: this.getCheckpoints(handle).length,
    };
  }

  /**
   * Compacts every head entry (all but the newest `keepTailCount`).
   *
   * A client can resume from any offset in the head, so per row key this keeps the last
   * delete, the last insert after it, and one update merged from those after that insert,
   * each at its own offset. Folding the updates into the insert would move the insert past
   * clients that already read it, and they would get it twice. A client can still get a
   * delete for a row it never had, which clients ignore.
   *
   * `purgeTombstones` makes every offset in the head refetch, so it folds each row into a
   * single insert and drops deletes.
   *
   * Memory stays proportional to the rows that changed since the last compaction, not
   * to the size of the shape: SQL picks the keys whose entries can change, one
   * streaming pass loads only those, and chunk boundaries are recomputed from stored
   * byte lengths without parsing any JSON. A lone insert is already compacted and is
   * left where it is.
   */
  compact(handle: string, options: CompactionOptions = {}): CompactionStats {
    const keepTail = Math.max(0, options.keepTailCount ?? 0);
    const purgeTombstones = options.purgeTombstones ?? false;
    const meta = this.getShapeMeta(handle);
    const threshold =
      meta?.chunkBytesThreshold ?? DEFAULT_CHUNK_BYTES_THRESHOLD;

    // Counted, not taken from `log_count`: a version from before that column may have written
    // here, and a wrong count would fold entries that `keepTailCount` keeps.
    const total = this.countEntries(handle);
    const compactCount = total - keepTail;
    if (compactCount <= 1) {
      return { removedEntries: 0, remainingEntries: total };
    }

    // Last head entry, in log order. Entries can share an offset, so the head ends
    // at this exact row (by `seq`), not at its offset.
    const boundary = this.stmts.selectCompactBoundary.get(
      handle,
      compactCount - 1
    ) as { seq: number; tx_sort: string; op_offset: number; offset_str: string };
    const boundTx = boundary.tx_sort;
    const boundOp = Number(boundary.op_offset);
    const boundSeq = Number(boundary.seq);

    // Singleton inserts already have their final form, as do singleton
    // deletes unless this compaction explicitly purges tombstones.
    const pendingCounts = new Map<string, number>();
    let keyChars = 0;
    for (const r of this.stmts.selectCompactCandidateKeys.iterate(
      handle,
      boundTx,
      boundOp,
      boundSeq,
      purgeTombstones ? 1 : 0
    ) as Iterable<{ row_key: string; cnt: number }>) {
      pendingCounts.set(r.row_key, Number(r.cnt));
      keyChars += r.row_key.length + 3;
    }

    // With no entries to fold the log and its chunk boundaries are unchanged.
    // Explicit purges must still advance the minimum resumable offset.
    if (!purgeTombstones && pendingCounts.size === 0) {
      return { removedEntries: 0, remainingEntries: total };
    }

    // Fold as the cursor advances. Keep one value per unfinished key, even
    // when a single row has thousands of versions. Do not mutate the log
    // until the cursor closes. Survivors retain their exact seq.
    const candidateSeqs: number[] = [];
    // Surviving seqs, with their new content or null when it is unchanged.
    const compacted = new Map<number, { operation: StoredEntryOperation; json: string } | null>();
    if (pendingCounts.size > 0) {
      const open = new Map<string, ChangeMessage>();
      const openKept = new Map<string, KeptRowEntries>();
      // For sparse changes let SQLite skip unrelated JSON before it crosses
      // into JS. Bound the key list and keep dense folds on the plain scan.
      const sparse = pendingCounts.size * 8 < compactCount && keyChars <= 64 * 1024;
      for (const r of this.stmts.scanHeadForCompact.iterate(
        handle, boundTx, boundOp, boundSeq,
        sparse ? 0 : 1, sparse ? JSON.stringify([...pendingCounts.keys()]) : null
      ) as Iterable<{
        seq: number;
        row_key: string;
        operation: ChangeOperation;
        message_json: string;
      }>) {
        const remaining = pendingCounts.get(r.row_key);
        if (remaining === undefined) continue;
        const seq = Number(r.seq);
        candidateSeqs.push(seq);
        if (!purgeTombstones) {
          let kept = openKept.get(r.row_key);
          if (!kept) openKept.set(r.row_key, (kept = {}));
          if (r.operation === "update") {
            const message = foldChange(kept.update?.message, "update", JSON.parse(r.message_json));
            kept.update = { seq, message, json: r.message_json };
          } else {
            kept.update = undefined;
            kept.insert = undefined;
            kept[r.operation] = seq;
          }
          if (remaining > 1) {
            pendingCounts.set(r.row_key, remaining - 1);
            continue;
          }
          openKept.delete(r.row_key);
          pendingCounts.delete(r.row_key);
          if (kept.delete !== undefined) compacted.set(kept.delete, null);
          if (kept.insert !== undefined) compacted.set(kept.insert, null);
          if (kept.update) {
            const json = JSON.stringify(kept.update.message);
            compacted.set(
              kept.update.seq,
              json === kept.update.json ? null : { operation: "update", json }
            );
          }
          continue;
        }
        const message = foldChange(open.get(r.row_key), r.operation, JSON.parse(r.message_json));
        if (remaining > 1) {
          open.set(r.row_key, message);
          pendingCounts.set(r.row_key, remaining - 1);
          continue;
        }
        open.delete(r.row_key);
        pendingCounts.delete(r.row_key);
        const operation = message.headers.operation;
        if (operation === "delete") continue;
        compacted.set(seq, { operation, json: JSON.stringify(message) });
      }
    }
    pendingCounts.clear();
    const snapEnd = meta?.snapshotEndOffset;
    const parsedSnapEnd = snapEnd ? parseConcreteOffset(snapEnd) : null;
    const snapTx = parsedSnapEnd ? encodeSortableTx(parsedSnapEnd.txOffset) : null;
    const snapOp = parsedSnapEnd ? encodeSqliteOp(parsedSnapEnd.opOffset) : 0;

    const nextCheckpoints: ShapeLogOffset[] = [];
    let currentBytes = 0;
    const newHeadCount = compactCount - candidateSeqs.length + compacted.size;

    let updatedMinValid: ShapeLogOffset | undefined;
    try {
      this.withWriteTx(() => {
        // Keep the survivor at its original seq, including its order relative
        // to snapshot-end and any tail entries sharing the same offset.
        for (const seq of candidateSeqs) {
          const entry = compacted.get(seq);
          if (entry) this.stmts.updateLogBySeq.run(entry.operation, entry.json, seq);
          else if (entry === undefined) this.stmts.deleteLogBySeq.run(seq);
        }
        this.stmts.deleteChunksByHandle.run(handle);

        // Recompute chunk boundaries over the new log from stored byte lengths.
        let position = 0;
        for (const r of this.stmts.scanLogSizesForChunks.iterate(
          handle
        ) as Iterable<{
          tx_sort: string;
          op_offset: number;
          offset_str: string;
          bytes: number;
        }>) {
          const inHead = position++ < newHeadCount;
          const fit = fitIntoChunk(Number(r.bytes) + 1, currentBytes, threshold);
          currentBytes = fit.chunkBytesSize;
          if (fit.exceeded) {
            pushUniqueCheckpoint(nextCheckpoints, r.offset_str as ShapeLogOffset);
          }
          if (
            inHead &&
            snapEnd &&
            snapTx !== null &&
            compareEncodedCursor(r.tx_sort, Number(r.op_offset), snapTx, snapOp) === 0
          ) {
            pushUniqueCheckpoint(nextCheckpoints, snapEnd);
            currentBytes = 0;
          }
        }
        if (snapEnd) {
          pushUniqueCheckpoint(nextCheckpoints, snapEnd);
        }

        for (const cp of nextCheckpoints) {
          this.insertCheckpointDb(handle, cp);
        }

        if (purgeTombstones && !boundary.offset_str.startsWith("0_")) {
          // Never move backwards: an earlier purge may have reached further into
          // the log, and clients behind that point still miss the deletes it
          // removed.
          const minValid = boundary.offset_str as ShapeLogOffset;
          const current = meta?.minValidOffset ?? "-1";
          if (current === "-1" || compareOffsets(minValid, current) > 0) {
            this.stmts.updateMinValidOffset.run(minValid, handle);
            updatedMinValid = minValid;
          }
        }
        this.stmts.updateLogCount.run(
          currentBytes,
          total - candidateSeqs.length + compacted.size,
          handle
        );
      });
      if (meta && updatedMinValid) {
        meta.minValidOffset = updatedMinValid;
      }
      this.checkpointsCache.set(handle, nextCheckpoints);
      this.currentChunkBytes.set(handle, currentBytes);
    } catch (err) {
      this.checkpointsCache.delete(handle);
      throw err;
    }

    const remainingEntries = total - candidateSeqs.length + compacted.size;
    const removedEntries = total - remainingEntries;
    this.entryCounts.set(handle, remainingEntries);
    if (removedEntries > 0) {
      this.vacuum?.schedule();
    }
    return {
      removedEntries,
      remainingEntries,
    };
  }

  deleteShape(handle: string): void {
    this.withWriteTx(() => {
      this.stmts.deleteLogByHandle.run(handle);
      this.stmts.deleteChunksByHandle.run(handle);
      this.stmts.deleteRowsByHandle.run(handle);
      this.stmts.deleteShapeByHandle.run(handle);
      this.stmts.deleteMetaValue.run(REBUILDING_KEY_PREFIX + handle);
    });
    this.metaCache.delete(handle);
    this.checkpointsCache.delete(handle);
    this.entryCounts.delete(handle);
    this.currentChunkBytes.delete(handle);
    this.vacuum?.schedule();
  }

  /**
   * Exposes this store's underlying `DatabaseSync` and re-entrant transaction runner so
   * `SqliteIvmStateStore` can store `ivm_*` tables in the exact same SQLite file & WAL
   * (1 page cache, 1 mmap window, 1 exclusive lock, and atomic cross-table commits).
   */
  getSharedSqliteHandle(): SharedSqliteDatabase {
    return {
      db: this.db,
      filename: this.filename,
      withWriteTx: <T>(fn: () => T) => this.transaction(fn),
      runInLazyWriteBatch: <T>(fn: () => T) => this.runInLazyWriteBatch(fn),
      isInWriteTx: () => this.writeTxDepth > 0,
      onClose: (fn: () => void) => {
        this.closeCallbacks.push(fn);
      },
      scheduleVacuum: () => this.vacuum?.schedule(),
    };
  }

  /**
   * Flushes the SQLite WAL into the main database file and closes it, so the next
   * process opens a clean file without replaying a large WAL.
   */
  close(): void {
    this.vacuum?.close();
    if (!this.db.isOpen) return;
    const bunGlobal = (
      globalThis as unknown as { Bun?: { gc?: (sync?: boolean) => void } }
    ).Bun;
    try {
      // Bun defers SQLite close while a shared caller retains a prepared statement.
      // A database opened EXCLUSIVE before entering WAL ignores locking_mode=NORMAL
      // until it leaves WAL. Checkpoint first, then re-enter WAL in NORMAL mode.
      this.db.exec(
        bunGlobal && this.onDisk
          ? `PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode=DELETE; PRAGMA locking_mode=NORMAL; PRAGMA journal_mode=WAL;`
          : `PRAGMA locking_mode = NORMAL; SELECT 1 FROM sqlite_schema LIMIT 1; PRAGMA wal_checkpoint(TRUNCATE);`
      );
    } catch {
      // Another connection may hold a read lock; SQLite checkpoints on next open.
    }
    for (const cb of this.closeCallbacks) {
      try {
        cb();
      } catch {
        // Best-effort cleanup of shared statement holders (e.g. SqliteIvmStateStore on Bun).
      }
    }
    this.closeCallbacks.length = 0;
    // Bun has no StatementSync.finalize(). Drop our references before collection.
    const stmtsRecord = this.stmts as unknown as Record<string, unknown>;
    for (const key of Object.keys(stmtsRecord)) {
      delete stmtsRecord[key];
    }
    this.db.close();
    bunGlobal?.gc?.(true);
  }
}
