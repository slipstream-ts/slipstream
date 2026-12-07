/**
 * Durable SQLite implementation of `ShapeLogStore` built natively on `bun:sqlite`
 * (when running on Bun) or `node:sqlite` (when running on Node.js 22.5+/24+) with:
 * - Pre-compiled prepared statements
 * - Write-through caches for `StoredShapeMeta`, chunk checkpoints, entry counts, and `lastAppliedLsn`
 * - Lazy `stmt.iterate()` cursor streaming (never materializing full multi-chunk logs in RAM)
 * - Composite SQLite row-value index seeks `(tx_sort, op_offset) > (?, ?)` and `WITHOUT ROWID` tables
 */

import {
  DEFAULT_CHUNK_BYTES_THRESHOLD,
  fitIntoChunk,
} from "../engine/log-chunker.ts";
import {
  compareNumericOffsets,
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

interface SqliteStatementLike {
  run(...params: unknown[]): unknown;
  get(...params: unknown[]): unknown;
  all(...params: unknown[]): unknown[];
  iterate(...params: unknown[]): IterableIterator<unknown>;
  finalize?(): void;
}

interface SqliteDatabaseLike {
  exec(sql: string): unknown;
  prepare(sql: string): SqliteStatementLike;
  close(): void;
}

type SqliteDriver = {
  kind: "bun" | "node";
  open(filename: string): SqliteDatabaseLike;
};

async function loadSqliteDriver(): Promise<SqliteDriver> {
  if ("Bun" in globalThis) {
    // @ts-ignore - `bun:sqlite` is built into Bun
    const { Database } = (await import("bun:sqlite")) as {
      Database: new (filename: string) => SqliteDatabaseLike;
    };
    return {
      kind: "bun",
      open(filename: string): SqliteDatabaseLike {
        const raw = new Database(filename);
        // `bun:sqlite` keeps the database (and its WAL/SHM file handles) open
        // while any prepared statement is unfinalized, so track them and
        // finalize all of them before closing.
        const openStatements = new Set<SqliteStatementLike>();
        return {
          exec: (sql: string) => raw.exec(sql),
          close: () => {
            for (const stmt of openStatements) stmt.finalize?.();
            openStatements.clear();
            raw.close();
          },
          prepare(sql: string): SqliteStatementLike {
            const stmt = raw.prepare(sql);
            openStatements.add(stmt);
            return {
              run: (...params: unknown[]) => stmt.run(...params),
              get: (...params: unknown[]) => stmt.get(...params),
              all: (...params: unknown[]) => stmt.all(...params),
              // In `bun:sqlite`, breaking early out of `stmt.iterate()` leaves the
              // underlying cursor un-reset (throwing SQLITE_MISUSE on next bind).
              // Use a short-lived statement finalized in `finally` so early breaks
              // always clean up safely.
              *iterate(...params: unknown[]): IterableIterator<unknown> {
                const cursorStmt = raw.prepare(sql);
                try {
                  for (const row of cursorStmt.iterate(...params)) {
                    yield row;
                  }
                } finally {
                  cursorStmt.finalize?.();
                }
              },
            };
          },
        };
      },
    };
  }

  // @ts-ignore - `node:sqlite` is built into Node.js 24+
  const { DatabaseSync } = (await import("node:sqlite")) as {
    DatabaseSync: new (filename: string) => SqliteDatabaseLike;
  };
  return {
    kind: "node",
    open(filename: string): SqliteDatabaseLike {
      return new DatabaseSync(filename);
    },
  };
}

const sqliteDriver = await loadSqliteDriver();

export type SqliteRuntimeDriver = "bun" | "node";
export const ACTIVE_SQLITE_DRIVER: SqliteRuntimeDriver = sqliteDriver.kind;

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
  beginImmediate: SqliteStatementLike;
  commit: SqliteStatementLike;
  rollback: SqliteStatementLike;
  getLsn: SqliteStatementLike;
  setLsn: SqliteStatementLike;
  upsertShape: SqliteStatementLike;
  getShape: SqliteStatementLike;
  listHandles: SqliteStatementLike;
  updateLatestOffset: SqliteStatementLike;
  updateSnapEnd: SqliteStatementLike;
  updateMinValidOffset: SqliteStatementLike;
  insertLog: SqliteStatementLike;
  insertChunk: SqliteStatementLike;
  getCheckpoints: SqliteStatementLike;
  upsertRow: SqliteStatementLike;
  deleteRow: SqliteStatementLike;
  getRow: SqliteStatementLike;
  getAllRows: SqliteStatementLike;
  getRowKeys: SqliteStatementLike;
  countEntries: SqliteStatementLike;
  scanInitialChanges: SqliteStatementLike;
  scanAfterChanges: SqliteStatementLike;
  scanInitialRawChunk: SqliteStatementLike;
  scanAfterRawChunk: SqliteStatementLike;
  selectAllLogForCompact: SqliteStatementLike;
  deleteLogUpToSeq: SqliteStatementLike;
  deleteChunksByHandle: SqliteStatementLike;
  deleteLogByHandle: SqliteStatementLike;
  deleteRowsByHandle: SqliteStatementLike;
  deleteShapeByHandle: SqliteStatementLike;
}

export class SqliteShapeLogStore implements ShapeLogStore {
  private readonly db: SqliteDatabaseLike;
  private readonly stmts: PreparedStmts;
  private readonly metaCache = new Map<string, StoredShapeMeta>();
  private readonly checkpointsCache = new Map<string, ShapeLogOffset[]>();
  private readonly entryCounts = new Map<string, number>();
  private readonly currentChunkBytes = new Map<string, number>();
  private cachedLastAppliedLsn: bigint | null = null;

  constructor(filename = ":memory:") {
    this.db = sqliteDriver.open(filename);
    this.db.exec(`
      PRAGMA journal_mode = WAL;
      PRAGMA synchronous = NORMAL;
      PRAGMA busy_timeout = 5000;
      PRAGMA temp_store = MEMORY;
      PRAGMA cache_size = -65536;
      PRAGMA mmap_size = 268435456;
      PRAGMA wal_autocheckpoint = 4000;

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

    this.stmts = {
      beginImmediate: this.db.prepare(`BEGIN IMMEDIATE`),
      commit: this.db.prepare(`COMMIT`),
      rollback: this.db.prepare(`ROLLBACK`),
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
      selectAllLogForCompact: this.db.prepare(`
        SELECT seq, tx_sort, op_offset, offset_str, row_key, operation, message_json
        FROM shape_log
        WHERE handle = ?
        ORDER BY tx_sort ASC, op_offset ASC
      `),
      deleteLogUpToSeq: this.db.prepare(
        `DELETE FROM shape_log WHERE handle = ? AND seq <= ?`
      ),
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

  private ensureSchemaMigrations(): void {
    const cols = this.db
      .prepare(`PRAGMA table_info(shapes)`)
      .all() as Array<{ name: string }>;
    const names = new Set(cols.map((c) => c.name));
    if (!names.has("pg_snapshot_json")) {
      this.db.exec(`ALTER TABLE shapes ADD COLUMN pg_snapshot_json TEXT`);
    }
    if (!names.has("snapshot_end_offset")) {
      this.db.exec(`ALTER TABLE shapes ADD COLUMN snapshot_end_offset TEXT`);
    }
    if (!names.has("chunk_bytes_threshold")) {
      this.db.exec(
        `ALTER TABLE shapes ADD COLUMN chunk_bytes_threshold INTEGER`
      );
    }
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
      beginImmediate,
      commit,
      rollback,
      insertLog,
      insertChunk,
      upsertRow,
      deleteRow,
      updateLatestOffset,
      updateSnapEnd,
    } = this.stmts;

    beginImmediate.run();
    try {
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
      commit.run();

      meta.latestOffset = latestOffset;
      this.currentChunkBytes.set(handle, chunkBytes);
      this.entryCounts.set(handle, prevCount + entries.length);
    } catch (err) {
      rollback.run();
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

  compact(handle: string, options: CompactionOptions = {}): CompactionStats {
    const keepTail = Math.max(0, options.keepTailCount ?? 0);
    const purgeTombstones = options.purgeTombstones ?? false;
    const meta = this.getShapeMeta(handle);
    const threshold =
      meta?.chunkBytesThreshold ?? DEFAULT_CHUNK_BYTES_THRESHOLD;

    const allRows = this.stmts.selectAllLogForCompact.all(handle) as Array<{
      seq: number;
      tx_sort: string;
      op_offset: number;
      offset_str: string;
      row_key: string;
      operation: StoredEntryOperation;
      message_json: string;
    }>;

    const total = allRows.length;
    const compactCount = total - keepTail;
    if (compactCount <= 1) {
      this.entryCounts.set(handle, total);
      return { removedEntries: 0, remainingEntries: total };
    }

    const headRows = allRows.slice(0, compactCount);
    const tailRows = allRows.slice(compactCount);
    const maxHeadSeq = headRows[headRows.length - 1]!.seq;
    const headEntries: StoredLogEntry[] = headRows.map((r) => ({
      txOffset: BigInt(r.tx_sort),
      opOffset: decodeSqliteOp(Number(r.op_offset), r.offset_str),
      offset: r.offset_str as ShapeLogOffset,
      key: r.row_key,
      operation: r.operation,
      message: JSON.parse(r.message_json) as ShapeLogMessage,
    }));

    const compacted = compactEntrySlice(headEntries, purgeTombstones);

    const nextCheckpoints: ShapeLogOffset[] = [];
    let currentBytes = 0;
    const snapEnd = meta?.snapshotEndOffset;
    const parsedSnapEnd = snapEnd ? parseConcreteOffset(snapEnd) : null;

    for (const entry of compacted) {
      const fit = fitIntoChunk(
        estimateEntryByteSize(entry),
        currentBytes,
        threshold
      );
      currentBytes = fit.chunkBytesSize;
      if (fit.exceeded) {
        pushUniqueCheckpoint(nextCheckpoints, entry.offset);
      }
      if (
        snapEnd &&
        parsedSnapEnd &&
        compareNumericOffsets(
          entry.txOffset,
          entry.opOffset,
          parsedSnapEnd.txOffset,
          parsedSnapEnd.opOffset
        ) === 0
      ) {
        pushUniqueCheckpoint(nextCheckpoints, snapEnd);
        currentBytes = 0;
      }
    }
    for (const r of tailRows) {
      const entryOffset = r.offset_str as ShapeLogOffset;
      const fit = fitIntoChunk(
        Buffer.byteLength(r.message_json, "utf8") + 1,
        currentBytes,
        threshold
      );
      currentBytes = fit.chunkBytesSize;
      if (fit.exceeded) {
        pushUniqueCheckpoint(nextCheckpoints, entryOffset);
      }
    }
    if (snapEnd) {
      pushUniqueCheckpoint(nextCheckpoints, snapEnd);
    }

    this.stmts.beginImmediate.run();
    try {
      this.stmts.deleteLogUpToSeq.run(handle, maxHeadSeq);
      this.stmts.deleteChunksByHandle.run(handle);

      for (const entry of compacted) {
        this.stmts.insertLog.run(
          handle,
          encodeSortableTx(entry.txOffset),
          encodeSqliteOp(entry.opOffset),
          entry.offset,
          entry.key,
          entry.operation,
          serializeStoredEntryJson(entry)
        );
      }

      for (const cp of nextCheckpoints) {
        this.insertCheckpointDb(handle, cp);
      }

      if (purgeTombstones && headEntries.length > 0) {
        const minValid = headEntries[headEntries.length - 1]!.offset;
        this.stmts.updateMinValidOffset.run(minValid, handle);
        if (meta) {
          meta.minValidOffset = minValid;
        }
      }

      this.stmts.commit.run();
      this.checkpointsCache.set(handle, nextCheckpoints);
      this.currentChunkBytes.set(handle, currentBytes);
    } catch (err) {
      this.stmts.rollback.run();
      this.checkpointsCache.delete(handle);
      throw err;
    }

    const remainingEntries = compacted.length + (total - compactCount);
    this.entryCounts.set(handle, remainingEntries);
    return {
      removedEntries: total - remainingEntries,
      remainingEntries,
    };
  }

  deleteShape(handle: string): void {
    this.stmts.beginImmediate.run();
    try {
      this.stmts.deleteLogByHandle.run(handle);
      this.stmts.deleteChunksByHandle.run(handle);
      this.stmts.deleteRowsByHandle.run(handle);
      this.stmts.deleteShapeByHandle.run(handle);
      this.stmts.commit.run();
      this.metaCache.delete(handle);
      this.checkpointsCache.delete(handle);
      this.entryCounts.delete(handle);
      this.currentChunkBytes.delete(handle);
    } catch (err) {
      this.stmts.rollback.run();
      throw err;
    }
  }

  close(): void {
    this.db.close();
  }
}
