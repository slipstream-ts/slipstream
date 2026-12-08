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
import { readFileSync } from "node:fs";
import os from "node:os";
import {
  DEFAULT_CHUNK_BYTES_THRESHOLD,
  fitIntoChunk,
} from "../engine/log-chunker.ts";
import {
  compareNumericOffsets,
  compareOffsets,
  parseConcreteOffset,
  type ShapeLogOffset,
} from "../offset.ts";
import { formatPgSnapshotWire } from "../pg/xid.ts";
import {
  isChangeMessage,
  type ChangeMessage,
  type PgSnapshot,
  type PostgresSnapshotWire,
  type RelationInfo,
  type RowData,
  type ShapeLogMessage,
} from "../types.ts";
import type {
  CompactionOptions,
  CompactionStats,
  ReadLogResult,
  ReadRawChunkResult,
  RowStateMutation,
  ShapeLogStore,
  ShapeStorageStats,
  StoredEntryOperation,
  StoredLogEntry,
  StoredShapeMeta,
} from "./interface.ts";
import {
  compactEntrySlice,
  estimateEntryByteSize,
  findNextCheckpoint,
  pushUniqueCheckpoint,
  serializeStoredEntryJson,
} from "./memory.ts";

const SQLITE_INF_OP = Number.MAX_SAFE_INTEGER;

function encodeSortableTx(txOffset: bigint): string {
  return txOffset.toString(10).padStart(20, "0");
}

function encodeSqliteOp(opOffset: number): number {
  return opOffset === Number.POSITIVE_INFINITY ? SQLITE_INF_OP : opOffset;
}

function decodeSqliteOp(opCol: number, offsetStr: string): number {
  return offsetStr.endsWith("_inf") || opCol >= SQLITE_INF_OP
    ? Number.POSITIVE_INFINITY
    : opCol;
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
  upsertShape: StatementSync;
  getShape: StatementSync;
  listHandles: StatementSync;
  updateLatestOffset: StatementSync;
  updateSnapEnd: StatementSync;
  updateMinValidOffset: StatementSync;
  insertLog: StatementSync;
  insertChunk: StatementSync;
  getCheckpoints: StatementSync;
  upsertRow: StatementSync;
  deleteRow: StatementSync;
  getRow: StatementSync;
  getAllRows: StatementSync;
  getRowKeys: StatementSync;
  countEntries: StatementSync;
  scanInitialChanges: StatementSync;
  scanAfterChanges: StatementSync;
  scanInitialRawChunk: StatementSync;
  scanAfterRawChunk: StatementSync;
  selectCompactBoundary: StatementSync;
  selectCompactCandidateKeys: StatementSync;
  scanHeadForCompact: StatementSync;
  scanLogSizesForChunks: StatementSync;
  deleteLogBySeq: StatementSync;
  deleteChunksByHandle: StatementSync;
  deleteLogByHandle: StatementSync;
  deleteRowsByHandle: StatementSync;
  deleteShapeByHandle: StatementSync;
}

export interface SqliteStoreOptions {
  /** SQLite page cache size in KiB (default: auto-scaled ~5% of container/host RAM, clamped 8–128 MiB, or `ELECTRIC_SQLITE_CACHE_KB`) */
  cacheSizeKb?: number;
  /** SQLite mmap size in bytes (default: auto-scaled ~15% of container/host RAM, clamped 32–512 MiB, or `ELECTRIC_SQLITE_MMAP_BYTES`; 0 disables) */
  mmapSizeBytes?: number;
  /** WAL autocheckpoint threshold in pages (default: 1000 ≈ 4 MiB) */
  walAutocheckpointPages?: number;
  /** Max journal/WAL size retained after checkpoint in bytes (default: 33554432 = 32 MiB) */
  journalSizeLimitBytes?: number;
  /** SQLite page cache per connection, in MB. Used when `cacheSizeKb` is not set. */
  cacheSizeMb?: number;
  /**
   * Memory-mapped I/O window, in MB (0 disables). Used when `mmapSizeBytes` is not set.
   * Mapped pages are file cache the kernel can drop, but they count towards RSS and
   * some container limits.
   */
  mmapSizeMb?: number;
  /**
   * How long to wait for another process that still has this SQLite file open
   * (default 60000 ms). See the exclusive-lock note in the constructor.
   */
  lockTimeoutMs?: number;
  /**
   * A database file created before `auto_vacuum = INCREMENTAL` existed keeps
   * auto_vacuum = NONE until it is rebuilt with a one-time `VACUUM` when the store
   * opens. That rebuild blocks startup and needs about twice the file's size in
   * free disk space, so it only runs for files up to this many bytes (default:
   * 256 MiB, or `ELECTRIC_SQLITE_AUTO_VACUUM_MIGRATE_MAX_MB`; 0 never converts).
   */
  autoVacuumMigrateMaxBytes?: number;
  /** Delay between a delete or compaction and the first disk-reclaim slice, in ms (default: 5000) */
  reclaimDelayMs?: number;
  /** Delay between follow-up reclaim slices while freed pages remain, in ms (default: 1000) */
  reclaimIntervalMs?: number;
}

/** Pages returned to the OS per reclaim slice (512 pages = 2 MiB at the default page size). */
const RECLAIM_SLICE_PAGES = 512;

/**
 * Detects effective available RAM, respecting Linux cgroup v2/v1 container limits
 * when running inside Docker/Railway/Render so we don't size off the host machine.
 */
export function detectAvailableMemoryBytes(): number {
  const hostMem = os.totalmem();
  // The runtime resolves the process's own cgroup (v1 or v2, including nested
  // ones such as a systemd unit with MemoryMax= or an orchestrator's child
  // cgroup). The fixed root paths below only see a limit set on the root of the
  // cgroup namespace. It returns 0 (or a huge number) when there is no limit.
  const constrained = (
    process as unknown as { constrainedMemory?: () => number }
  ).constrainedMemory?.();
  if (
    typeof constrained === "number" &&
    Number.isFinite(constrained) &&
    constrained > 0 &&
    constrained < hostMem
  ) {
    return constrained;
  }
  for (const cgroupPath of [
    "/sys/fs/cgroup/memory.max",
    "/sys/fs/cgroup/memory/memory.limit_in_bytes",
  ]) {
    try {
      const raw = readFileSync(cgroupPath, "utf8").trim();
      if (!raw || raw === "max") continue;
      const limit = Number(raw);
      if (Number.isFinite(limit) && limit > 0 && limit < hostMem) {
        return limit;
      }
    } catch {
      // Not Linux or cgroup file unavailable
    }
  }
  return hostMem;
}

export function computeDefaultSqliteMemoryBudget(totalMemBytes: number): {
  cacheSizeKb: number;
  mmapSizeBytes: number;
} {
  const MiB = 1024 * 1024;
  const cacheBytes = Math.min(
    128 * MiB,
    Math.max(8 * MiB, Math.floor(totalMemBytes * 0.05))
  );
  const mmapBytes = Math.min(
    512 * MiB,
    Math.max(32 * MiB, Math.floor(totalMemBytes * 0.15))
  );
  return {
    cacheSizeKb: Math.floor(cacheBytes / 1024),
    mmapSizeBytes: mmapBytes,
  };
}

/**
 * Reads a whole, non-negative number from the environment. Anything else is an
 * error: `Number.parseInt` would read "64MB" as 64, which silently turns a 64 MiB
 * cache into 64 KiB.
 */
function parseNonNegativeIntEnv(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === "") return fallback;
  const trimmed = raw.trim();
  const parsed = Number(trimmed);
  if (!/^\d+$/.test(trimmed) || !Number.isSafeInteger(parsed)) {
    throw new Error(
      `${name} must be a non-negative whole number without a unit suffix, got "${raw}"`
    );
  }
  return parsed;
}

const INT32_MAX = 2_147_483_647;

/**
 * Validates a number before it is interpolated into a PRAGMA statement. Negative,
 * non-finite or oversized values otherwise become SQL syntax errors
 * (`cache_size = --5` starts a comment) or are silently read as 0 by SQLite.
 */
function pragmaInt(name: string, value: number, max: number): number {
  if (!Number.isFinite(value) || value < 0 || value > max) {
    throw new RangeError(
      `SQLite option ${name} must be a number between 0 and ${max}, got ${value}`
    );
  }
  return Math.floor(value);
}

export class SqliteShapeLogStore implements ShapeLogStore {
  private readonly db: DatabaseSync;
  private readonly stmts: PreparedStmts;
  private readonly metaCache = new Map<string, StoredShapeMeta>();
  private readonly checkpointsCache = new Map<string, ShapeLogOffset[]>();
  private readonly entryCounts = new Map<string, number>();
  private readonly currentChunkBytes = new Map<string, number>();
  private cachedLastAppliedLsn: bigint | null = null;
  private readonly isFileBacked: boolean;
  private reclaimTimer: ReturnType<typeof setTimeout> | null = null;
  private writeTxDepth = 0;
  /** False when the file is still auto_vacuum = NONE, so freed pages cannot be returned to the OS. */
  private readonly incrementalAutoVacuum: boolean;
  private readonly reclaimDelayMs: number;
  private readonly reclaimIntervalMs: number;

  constructor(filename = ":memory:", options: SqliteStoreOptions = {}) {
    this.isFileBacked = filename !== ":memory:" && !filename.startsWith("file::memory:");
    const autoBudget = computeDefaultSqliteMemoryBudget(
      detectAvailableMemoryBytes()
    );
    // Explicit sizes win: KiB/bytes first, then MB (the server fills those from
    // ELECTRIC_SQLITE_CACHE_MB / ELECTRIC_SQLITE_MMAP_MB). Otherwise the KB/bytes
    // environment variables apply, then a budget scaled to the machine's memory.
    const cacheSizeKb = pragmaInt(
      options.cacheSizeKb !== undefined ? "cacheSizeKb" : "cacheSizeMb",
      options.cacheSizeKb ??
        (options.cacheSizeMb !== undefined
          ? Math.round(options.cacheSizeMb * 1024)
          : parseNonNegativeIntEnv(
              "ELECTRIC_SQLITE_CACHE_KB",
              autoBudget.cacheSizeKb
            )),
      INT32_MAX
    );
    const mmapSizeBytes = pragmaInt(
      options.mmapSizeBytes !== undefined ? "mmapSizeBytes" : "mmapSizeMb",
      options.mmapSizeBytes ??
        (options.mmapSizeMb !== undefined
          ? Math.round(options.mmapSizeMb * 1024 * 1024)
          : parseNonNegativeIntEnv(
              "ELECTRIC_SQLITE_MMAP_BYTES",
              autoBudget.mmapSizeBytes
            )),
      Number.MAX_SAFE_INTEGER
    );
    const walAutocheckpointPages = pragmaInt(
      "walAutocheckpointPages",
      options.walAutocheckpointPages ??
        parseNonNegativeIntEnv("ELECTRIC_SQLITE_WAL_AUTOCHECKPOINT", 1000),
      INT32_MAX
    );
    const journalSizeLimitBytes = pragmaInt(
      "journalSizeLimitBytes",
      options.journalSizeLimitBytes ??
        parseNonNegativeIntEnv("ELECTRIC_SQLITE_JOURNAL_SIZE_LIMIT", 33_554_432),
      Number.MAX_SAFE_INTEGER
    );

    const autoVacuumMigrateMaxBytes =
      options.autoVacuumMigrateMaxBytes ??
      parseNonNegativeIntEnv("ELECTRIC_SQLITE_AUTO_VACUUM_MIGRATE_MAX_MB", 256) *
        1024 *
        1024;
    this.reclaimDelayMs = Math.max(0, options.reclaimDelayMs ?? 5000);
    this.reclaimIntervalMs = Math.max(0, options.reclaimIntervalMs ?? 1000);

    this.db = new DatabaseSync(filename);
    const onDisk = filename !== ":memory:" && filename !== "";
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
        // auto_vacuum only takes effect if it is set before the database file is
        // initialised, which switching a new file to WAL does.
        this.db.exec(`
          PRAGMA auto_vacuum = INCREMENTAL;
          PRAGMA journal_mode = WAL;
        `);
      } catch (err) {
        this.db.close();
        const msg = err instanceof Error ? err.message : String(err);
        if (/locked|busy/i.test(msg)) {
          throw new Error(
            `SQLite file "${filename}" is still in use by another electric-ts process ` +
              `(waited ${lockTimeoutMs} ms for it to stop)`
          );
        }
        throw err;
      }
    }
    this.db.exec(`
      PRAGMA auto_vacuum = INCREMENTAL;
      PRAGMA journal_mode = WAL;
      PRAGMA synchronous = NORMAL;
      PRAGMA busy_timeout = 5000;
      PRAGMA temp_store = MEMORY;
      PRAGMA cache_size = -${cacheSizeKb};
      PRAGMA mmap_size = ${mmapSizeBytes};
      PRAGMA wal_autocheckpoint = ${walAutocheckpointPages};
      PRAGMA journal_size_limit = ${journalSizeLimitBytes};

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
        latest_offset TEXT NOT NULL,
        min_valid_offset TEXT NOT NULL,
        created_at_ms INTEGER NOT NULL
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

      CREATE TABLE IF NOT EXISTS shape_rows (
        handle TEXT NOT NULL,
        row_key TEXT NOT NULL,
        row_json TEXT NOT NULL,
        PRIMARY KEY (handle, row_key)
      ) WITHOUT ROWID;
    `);
    this.ensureSchemaMigrations();
    this.incrementalAutoVacuum = this.ensureIncrementalAutoVacuum(
      filename,
      autoVacuumMigrateMaxBytes
    );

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
      upsertShape: this.db.prepare(`
        INSERT OR REPLACE INTO shapes (
          handle, shape_key, definition_json, relation_json, schema_json,
          snapshot_lsn, pg_snapshot_json, snapshot_end_offset, chunk_bytes_threshold,
          latest_offset, min_valid_offset, created_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `),
      getShape: this.db.prepare(`SELECT * FROM shapes WHERE handle = ?`),
      listHandles: this.db.prepare(
        `SELECT handle FROM shapes ORDER BY created_at_ms ASC`
      ),
      updateLatestOffset: this.db.prepare(
        `UPDATE shapes SET latest_offset = ? WHERE handle = ?`
      ),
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
      upsertRow: this.db.prepare(`
        INSERT OR REPLACE INTO shape_rows (handle, row_key, row_json)
        VALUES (?, ?, ?)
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
      scanInitialChanges: this.db.prepare(`
        SELECT row_key, operation, offset_str, message_json
        FROM shape_log
        WHERE handle = ?
        ORDER BY tx_sort ASC, op_offset ASC
      `),
      scanAfterChanges: this.db.prepare(`
        SELECT offset_str, message_json
        FROM shape_log
        WHERE handle = ?
          AND operation NOT IN ('control', 'event')
          AND (tx_sort, op_offset) > (?, ?)
        ORDER BY tx_sort ASC, op_offset ASC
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
        SELECT tx_sort, op_offset, offset_str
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
          AND (tx_sort, op_offset) <= (?, ?)
        GROUP BY row_key
        HAVING COUNT(*) > 1 OR SUM(operation <> 'insert') > 0
      `),
      scanHeadForCompact: this.db.prepare(`
        SELECT seq, tx_sort, op_offset, offset_str, row_key, operation, message_json
        FROM shape_log
        WHERE handle = ?
          AND operation IN ('insert', 'update', 'delete')
          AND (tx_sort, op_offset) <= (?, ?)
        ORDER BY tx_sort ASC, op_offset ASC, seq ASC
      `),
      scanLogSizesForChunks: this.db.prepare(`
        SELECT tx_sort, op_offset, offset_str,
          length(CAST(message_json AS BLOB)) AS bytes
        FROM shape_log
        WHERE handle = ?
        ORDER BY tx_sort ASC, op_offset ASC, seq ASC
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
  }

  /**
   * `PRAGMA auto_vacuum = INCREMENTAL` only takes effect on a file that has no
   * tables yet. On a database created by an earlier version it is silently ignored,
   * and `PRAGMA incremental_vacuum` then never frees a page. Such a file is rebuilt
   * once with `VACUUM` (atomic: if the process dies or the disk fills up, the file
   * is unchanged and the next start tries again). Returns whether the database is
   * in incremental auto_vacuum mode afterwards.
   */
  private ensureIncrementalAutoVacuum(
    filename: string,
    migrateMaxBytes: number
  ): boolean {
    if (!this.isFileBacked) return true;
    const mode = () =>
      Number(
        (
          this.db.prepare(`PRAGMA auto_vacuum`).get() as
            | { auto_vacuum: number | bigint }
            | undefined
        )?.auto_vacuum ?? 0
      );
    if (mode() === 2) return true;

    const pragmaNumber = (name: string) =>
      Number(
        Object.values(
          (this.db.prepare(`PRAGMA ${name}`).get() as Record<string, unknown>) ??
            {}
        )[0] ?? 0
      );
    const sizeBytes = pragmaNumber("page_count") * pragmaNumber("page_size");
    if (migrateMaxBytes <= 0) return false;
    if (sizeBytes > migrateMaxBytes) {
      const sizeMb = Math.ceil(sizeBytes / (1024 * 1024));
      console.warn(
        `[electric-ts] SQLite file "${filename}" (${sizeMb} MiB) was created before ` +
          `incremental auto_vacuum was enabled, so space freed by deleted shapes is ` +
          `reused but never returned to the OS. To convert it once at startup, set ` +
          `ELECTRIC_SQLITE_AUTO_VACUUM_MIGRATE_MAX_MB=${sizeMb} (blocks startup and ` +
          `needs about ${2 * sizeMb} MiB of free disk).`
      );
      return false;
    }

    try {
      // temp_store = MEMORY would make VACUUM hold a full copy of the database in
      // RAM, so build the copy in a temporary file instead.
      this.db.exec(`
        PRAGMA temp_store = FILE;
        PRAGMA auto_vacuum = INCREMENTAL;
        VACUUM;
      `);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      console.warn(
        `[electric-ts] Could not convert SQLite file "${filename}" to incremental ` +
          `auto_vacuum (${msg}). The database is unchanged; disk space freed by ` +
          `deleted shapes will not be returned to the OS.`
      );
    } finally {
      this.db.exec(`PRAGMA temp_store = MEMORY;`);
    }
    try {
      // VACUUM writes the whole database through the WAL: fold it back right away.
      this.db.exec(`PRAGMA wal_checkpoint(TRUNCATE);`);
    } catch {
      // Best-effort
    }
    return mode() === 2;
  }

  private ensureSchemaMigrations(): void {
    const cols = this.db
      .prepare(`PRAGMA table_info(shapes)`)
      .all() as Array<{ name: string }>;
    const names = new Set(cols.map((c) => c.name));
    if (!names.has("pg_snapshot_json")) {
      this.db.exec(`ALTER TABLE shapes ADD COLUMN pg_snapshot_json TEXT`);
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
    if (!names.has("chunk_bytes_threshold")) {
      this.db.exec(
        `ALTER TABLE shapes ADD COLUMN chunk_bytes_threshold INTEGER`
      );
    }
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

  private withWriteTx<T>(fn: () => T): T {
    const nested = this.writeTxDepth > 0;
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
      if (nested) {
        this.stmts.rollbackToSavepoint.run();
        this.stmts.releaseSavepoint.run();
      } else {
        this.stmts.rollback.run();
      }
      throw err;
    }
    this.writeTxDepth--;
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

  setLastAppliedLsn(lsn: bigint): void {
    const prev = this.getLastAppliedLsn();
    if (lsn > prev) {
      this.stmts.setLsn.run(lsn.toString(10));
      this.cachedLastAppliedLsn = lsn;
    }
  }

  initShape(meta: StoredShapeMeta): void {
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
    const cachedMeta: StoredShapeMeta = { ...meta };
    this.metaCache.set(meta.handle, cachedMeta);
    this.currentChunkBytes.set(meta.handle, 0);
    this.entryCounts.set(meta.handle, 0);
    const cps: ShapeLogOffset[] = [];
    if (meta.snapshotEndOffset) {
      this.insertCheckpointDb(meta.handle, meta.snapshotEndOffset);
      cps.push(meta.snapshotEndOffset);
    }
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
      relation: row.relation_json
        ? (JSON.parse(String(row.relation_json)) as RelationInfo)
        : undefined,
      schema: JSON.parse(String(row.schema_json)),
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
      minValidOffset: String(row.min_valid_offset),
      createdAtMs: Number(row.created_at_ms),
    };
    this.metaCache.set(handle, meta);
    return meta;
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
      upsertRow,
      deleteRow,
      updateLatestOffset,
      updateSnapEnd,
    } = this.stmts;

    try {
      this.withWriteTx(() => {
        for (const entry of entries) {
          const msgJson = serializeStoredEntryJson(entry);
          const txSort = encodeSortableTx(entry.txOffset);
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

        for (const mut of rowMutations) {
          if (mut.kind === "upsert") {
            upsertRow.run(handle, mut.key, JSON.stringify(mut.row));
          } else {
            deleteRow.run(handle, mut.key);
          }
        }
        updateLatestOffset.run(latestOffset, handle);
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

      return {
        rawJsonItems,
        hasMore,
        nextOffset,
        hitChunkBoundary,
      };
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

    return { rawJsonItems, hasMore, nextOffset, hitChunkBoundary };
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
    const row = this.stmts.countEntries.get(handle) as { cnt: number };
    const count = Number(row?.cnt ?? 0);
    this.entryCounts.set(handle, count);
    return count;
  }

  private countRowsStmt: StatementSync | null = null;

  /** Diagnostics only (dashboard): indexed `COUNT(*)` over the `(handle, row_key)` primary key. */
  getShapeStats(handle: string): ShapeStorageStats {
    this.countRowsStmt ??= this.db.prepare(
      `SELECT COUNT(*) AS cnt FROM shape_rows WHERE handle = ?`
    );
    const row = this.countRowsStmt.get(handle) as { cnt: number } | undefined;
    return {
      rowCount: Number(row?.cnt ?? 0),
      chunkCount: this.getCheckpoints(handle).length,
    };
  }

  /**
   * Folds every head entry (all but the newest `keepTailCount`) into one entry per row key.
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

    const total = Number(
      (this.stmts.countEntries.get(handle) as { cnt: number }).cnt
    );
    const compactCount = total - keepTail;
    if (compactCount <= 1) {
      this.entryCounts.set(handle, total);
      return { removedEntries: 0, remainingEntries: total };
    }

    // Last head entry, in log order.
    const boundary = this.stmts.selectCompactBoundary.get(
      handle,
      compactCount - 1
    ) as { tx_sort: string; op_offset: number; offset_str: string };
    const boundTx = boundary.tx_sort;
    const boundOp = Number(boundary.op_offset);

    // Head entry count per key whose entries can change.
    const pendingCounts = new Map<string, number>();
    for (const r of this.stmts.selectCompactCandidateKeys.iterate(
      handle,
      boundTx,
      boundOp
    ) as Iterable<{ row_key: string; cnt: number }>) {
      pendingCounts.set(r.row_key, Number(r.cnt));
    }

    // One pass over the head in log order. A key is folded as soon as its last head
    // entry is read, so only keys still in progress are held as parsed objects.
    const candidateSeqs: number[] = [];
    const compacted: Array<{
      txSort: string;
      opCol: number;
      offset: ShapeLogOffset;
      key: string;
      operation: StoredEntryOperation;
      json: string;
    }> = [];
    if (pendingCounts.size > 0) {
      const open = new Map<string, StoredLogEntry[]>();
      for (const r of this.stmts.scanHeadForCompact.iterate(
        handle,
        boundTx,
        boundOp
      ) as Iterable<{
        seq: number;
        tx_sort: string;
        op_offset: number;
        offset_str: string;
        row_key: string;
        operation: StoredEntryOperation;
        message_json: string;
      }>) {
        const expected = pendingCounts.get(r.row_key);
        if (expected === undefined) continue;
        candidateSeqs.push(Number(r.seq));
        let entries = open.get(r.row_key);
        if (!entries) {
          entries = [];
          open.set(r.row_key, entries);
        }
        entries.push({
          txOffset: BigInt(r.tx_sort),
          opOffset: decodeSqliteOp(Number(r.op_offset), r.offset_str),
          offset: r.offset_str as ShapeLogOffset,
          key: r.row_key,
          operation: r.operation,
          message: JSON.parse(r.message_json) as ShapeLogMessage,
        });
        if (entries.length < expected) continue;
        open.delete(r.row_key);
        pendingCounts.delete(r.row_key);
        for (const survivor of compactEntrySlice(entries, purgeTombstones)) {
          compacted.push({
            txSort: encodeSortableTx(survivor.txOffset),
            opCol: encodeSqliteOp(survivor.opOffset),
            offset: survivor.offset,
            key: survivor.key,
            operation: survivor.operation,
            json: serializeStoredEntryJson(survivor),
          });
        }
      }
    }
    pendingCounts.clear();

    const snapEnd = meta?.snapshotEndOffset;
    const parsedSnapEnd = snapEnd ? parseConcreteOffset(snapEnd) : null;
    const snapTx = parsedSnapEnd ? encodeSortableTx(parsedSnapEnd.txOffset) : null;
    const snapOp = parsedSnapEnd ? encodeSqliteOp(parsedSnapEnd.opOffset) : 0;

    const nextCheckpoints: ShapeLogOffset[] = [];
    let currentBytes = 0;

    let updatedMinValid: ShapeLogOffset | undefined;
    try {
      this.withWriteTx(() => {
        for (const seq of candidateSeqs) {
          this.stmts.deleteLogBySeq.run(seq);
        }
        this.stmts.deleteChunksByHandle.run(handle);

        for (const entry of compacted) {
          this.stmts.insertLog.run(
            handle,
            entry.txSort,
            entry.opCol,
            entry.offset,
            entry.key,
            entry.operation,
            entry.json
          );
        }

        // Recompute chunk boundaries over the new log from stored byte lengths.
        for (const r of this.stmts.scanLogSizesForChunks.iterate(
          handle
        ) as Iterable<{
          tx_sort: string;
          op_offset: number;
          offset_str: string;
          bytes: number;
        }>) {
          const fit = fitIntoChunk(Number(r.bytes) + 1, currentBytes, threshold);
          currentBytes = fit.chunkBytesSize;
          if (fit.exceeded) {
            pushUniqueCheckpoint(nextCheckpoints, r.offset_str as ShapeLogOffset);
          }
          const opCol = Number(r.op_offset);
          if (
            snapEnd &&
            snapTx !== null &&
            compareEncodedCursor(r.tx_sort, opCol, boundTx, boundOp) <= 0 &&
            compareEncodedCursor(r.tx_sort, opCol, snapTx, snapOp) === 0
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

        if (purgeTombstones) {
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

    const remainingEntries = total - candidateSeqs.length + compacted.length;
    this.entryCounts.set(handle, remainingEntries);
    if (remainingEntries < total) {
      // Compaction frees pages just like deleteShape does.
      this.scheduleDiskReclaim();
    }
    return {
      removedEntries: total - remainingEntries,
      remainingEntries,
    };
  }

  deleteShape(handle: string): void {
    this.withWriteTx(() => {
      this.stmts.deleteLogByHandle.run(handle);
      this.stmts.deleteChunksByHandle.run(handle);
      this.stmts.deleteRowsByHandle.run(handle);
      this.stmts.deleteShapeByHandle.run(handle);
    });
    this.metaCache.delete(handle);
    this.checkpointsCache.delete(handle);
    this.entryCounts.delete(handle);
    this.currentChunkBytes.delete(handle);
    this.scheduleDiskReclaim();
  }

  /**
   * Returns freed pages to the OS in bounded slices so no single timer tick stalls
   * the event loop. One slice is at most `RECLAIM_SLICE_PAGES`; while freed pages
   * remain and the last slice made progress, the next slice is scheduled, so a
   * large deleted shape is reclaimed completely rather than only its first 2 MiB.
   */
  private scheduleDiskReclaim(delayMs = this.reclaimDelayMs): void {
    if (!this.isFileBacked || this.reclaimTimer) return;
    this.reclaimTimer = setTimeout(() => {
      this.reclaimTimer = null;
      if (!this.db.isOpen) return;
      if (this.writeTxDepth > 0) {
        // `incremental_vacuum` and `wal_checkpoint` cannot run inside a write
        // transaction. Write transactions are synchronous, so a timer never fires
        // inside one; if that ever changes, wait instead of failing.
        this.scheduleDiskReclaim(this.reclaimIntervalMs);
        return;
      }
      let before: number;
      let after: number;
      try {
        before = this.freelistPageCount();
        if (before === 0) return;
        this.reclaimDiskSpace(RECLAIM_SLICE_PAGES, "PASSIVE");
        after = this.freelistPageCount();
      } catch {
        // The database was closed or is busy: the next delete/compaction retries.
        return;
      }
      // Stop when nothing is left, or when the slice freed nothing (for example a
      // database that is not in incremental auto_vacuum mode) so it cannot spin.
      if (after > 0 && after < before) {
        this.scheduleDiskReclaim(this.reclaimIntervalMs);
      }
    }, delayMs);
    this.reclaimTimer.unref?.();
  }

  // Prepared once and dropped in `close()`: on Bun a statement is only finalized
  // when it is garbage collected, and a live one keeps the file lock.
  private freelistCountStmt: StatementSync | null = null;

  private freelistPageCount(): number {
    this.freelistCountStmt ??= this.db.prepare(`PRAGMA freelist_count`);
    const row = this.freelistCountStmt.get() as
      | { freelist_count: number | bigint }
      | undefined;
    return Number(row?.freelist_count ?? 0);
  }

  /**
   * Reclaims freed SQLite pages via incremental vacuum and checkpoints the WAL file
   * so deleted/compacted shapes shrink disk usage without stalling the hot path.
   */
  reclaimDiskSpace(
    maxPages = 512,
    checkpointMode: "PASSIVE" | "TRUNCATE" = "TRUNCATE"
  ): void {
    if (!this.isFileBacked) return;
    try {
      const pages = Math.max(0, Math.floor(maxPages));
      if (this.incrementalAutoVacuum) {
        this.db.exec(
          pages > 0
            ? `PRAGMA incremental_vacuum(${pages});`
            : `PRAGMA incremental_vacuum;`
        );
      }
      this.db.exec(`PRAGMA wal_checkpoint(${checkpointMode});`);
    } catch {
      // Best-effort: skip if another reader currently holds a WAL lock
    }
  }

  /**
   * Flushes the SQLite WAL into the main database file and closes it, so the next
   * process opens a clean file without replaying a large WAL.
   */
  close(): void {
    if (!this.db.isOpen) return;
    if (this.reclaimTimer) {
      clearTimeout(this.reclaimTimer);
      this.reclaimTimer = null;
    }
    // Reclaim freed pages, then fold the WAL into the main file so the next process
    // opens a clean database.
    this.reclaimDiskSpace(512, "TRUNCATE");
    // Bun's `node:sqlite` (`StatementSync`) has no `.finalize()` method and only
    // calls `sqlite3_finalize` when GC collects each statement while `db.close()`
    // uses `sqlite3_close_v2`. Clearing `this.stmts` references and running a sync
    // GC on Bun ensures `EXCLUSIVE` file locks release immediately on `close()`.
    const stmtsRecord = this.stmts as unknown as Record<string, unknown>;
    for (const key of Object.keys(stmtsRecord)) {
      delete stmtsRecord[key];
    }
    this.countRowsStmt = null;
    this.freelistCountStmt = null;
    this.db.close();
    const bunGlobal = (
      globalThis as unknown as { Bun?: { gc?: (sync?: boolean) => void } }
    ).Bun;
    bunGlobal?.gc?.(true);
  }
}
