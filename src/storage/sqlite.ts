/**
 * Durable SQLite implementation of `ShapeLogStore` built on `node:sqlite`
 * (natively built into Node.js 22.5+/24+ and Bun 1.4+) with byte-size chunking.
 */

// @ts-ignore - `node:sqlite` is built into Node.js 24+
import { DatabaseSync } from "node:sqlite";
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

export class SqliteShapeLogStore implements ShapeLogStore {
  private readonly db: DatabaseSync;
  private readonly currentChunkBytes = new Map<string, number>();

  constructor(filename = ":memory:") {
    this.db = new DatabaseSync(filename);
    this.db.exec(`
      PRAGMA journal_mode = WAL;
      PRAGMA synchronous = NORMAL;

      CREATE TABLE IF NOT EXISTS replication_meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      );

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
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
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
      );

      CREATE INDEX IF NOT EXISTS idx_shape_chunks_order
        ON shape_chunks (handle, tx_sort, op_offset);

      CREATE TABLE IF NOT EXISTS shape_rows (
        handle TEXT NOT NULL,
        row_key TEXT NOT NULL,
        row_json TEXT NOT NULL,
        PRIMARY KEY (handle, row_key)
      );
    `);
    this.ensureSchemaMigrations();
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
    const row = this.db
      .prepare(
        `SELECT value FROM replication_meta WHERE key = 'last_applied_lsn'`
      )
      .get() as { value: string } | undefined;
    return row ? BigInt(row.value) : 0n;
  }

  setLastAppliedLsn(lsn: bigint): void {
    const prev = this.getLastAppliedLsn();
    if (lsn > prev) {
      this.db
        .prepare(
          `INSERT OR REPLACE INTO replication_meta (key, value) VALUES ('last_applied_lsn', ?)`
        )
        .run(lsn.toString(10));
    }
  }

  initShape(meta: StoredShapeMeta): void {
    const stmt = this.db.prepare(`
      INSERT OR REPLACE INTO shapes (
        handle, shape_key, definition_json, relation_json, schema_json,
        snapshot_lsn, pg_snapshot_json, snapshot_end_offset, chunk_bytes_threshold,
        latest_offset, min_valid_offset, created_at_ms
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `);
    stmt.run(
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
    this.currentChunkBytes.set(meta.handle, 0);
    if (meta.snapshotEndOffset) {
      this.insertCheckpoint(meta.handle, meta.snapshotEndOffset);
    }
  }

  private insertCheckpoint(handle: string, offset: ShapeLogOffset): void {
    const parsed = parseConcreteOffset(offset);
    if (!parsed) return;
    this.db
      .prepare(
        `INSERT OR IGNORE INTO shape_chunks (handle, tx_sort, op_offset, offset_str)
         VALUES (?, ?, ?, ?)`
      )
      .run(
        handle,
        encodeSortableTx(parsed.txOffset),
        encodeSqliteOp(parsed.opOffset),
        offset
      );
  }

  private getCheckpoints(handle: string): ShapeLogOffset[] {
    const rows = this.db
      .prepare(
        `SELECT offset_str FROM shape_chunks
         WHERE handle = ?
         ORDER BY tx_sort ASC, op_offset ASC`
      )
      .all(handle) as Array<{ offset_str: string }>;
    return rows.map((r) => r.offset_str as ShapeLogOffset);
  }

  getShapeMeta(handle: string): StoredShapeMeta | null {
    const row = this.db
      .prepare(`SELECT * FROM shapes WHERE handle = ?`)
      .get(handle) as Record<string, unknown> | undefined;
    if (!row) return null;
    return {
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
  }

  listHandles(): string[] {
    const rows = this.db
      .prepare(`SELECT handle FROM shapes ORDER BY created_at_ms ASC`)
      .all() as Array<{ handle: string }>;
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
    const threshold =
      meta?.chunkBytesThreshold ?? DEFAULT_CHUNK_BYTES_THRESHOLD;
    let chunkBytes = this.currentChunkBytes.get(handle) ?? 0;

    const insertLog = this.db.prepare(`
      INSERT INTO shape_log (
        handle, tx_sort, op_offset, offset_str, row_key, operation, message_json
      ) VALUES (?, ?, ?, ?, ?, ?, ?)
    `);
    const insertChunk = this.db.prepare(`
      INSERT OR IGNORE INTO shape_chunks (handle, tx_sort, op_offset, offset_str)
      VALUES (?, ?, ?, ?)
    `);
    const upsertRow = this.db.prepare(`
      INSERT OR REPLACE INTO shape_rows (handle, row_key, row_json)
      VALUES (?, ?, ?)
    `);
    const deleteRow = this.db.prepare(`
      DELETE FROM shape_rows WHERE handle = ? AND row_key = ?
    `);
    const updateMeta = this.db.prepare(`
      UPDATE shapes SET latest_offset = ? WHERE handle = ?
    `);
    const updateSnapEnd = options?.snapshotEndOffset
      ? this.db.prepare(`
          UPDATE shapes SET snapshot_end_offset = ? WHERE handle = ?
        `)
      : null;

    this.db.exec("BEGIN IMMEDIATE");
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

        const byteSize = entry.byteSize ?? Buffer.byteLength(msgJson, "utf8") + 1;
        entry.byteSize = byteSize;
        const fit = fitIntoChunk(byteSize, chunkBytes, threshold);
        chunkBytes = fit.chunkBytesSize;
        if (fit.exceeded) {
          insertChunk.run(handle, txSort, opCol, entry.offset);
        }
      }

      if (options?.snapshotEndOffset && updateSnapEnd) {
        updateSnapEnd.run(options.snapshotEndOffset, handle);
        const p = parseConcreteOffset(options.snapshotEndOffset);
        if (p) {
          insertChunk.run(
            handle,
            encodeSortableTx(p.txOffset),
            encodeSqliteOp(p.opOffset),
            options.snapshotEndOffset
          );
        }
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
      updateMeta.run(latestOffset, handle);
      this.db.exec("COMMIT");
      this.currentChunkBytes.set(handle, chunkBytes);
    } catch (err) {
      this.db.exec("ROLLBACK");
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
      const rows = this.db
        .prepare(
          `SELECT row_key, operation, offset_str, message_json
           FROM shape_log
           WHERE handle = ?
           ORDER BY tx_sort ASC, op_offset ASC`
        )
        .all(handle) as Array<{
        row_key: string;
        operation: string;
        offset_str: string;
        message_json: string;
      }>;

      const out: ChangeMessage[] = [];
      const seenInserted = new Set<string>();
      let idx = 0;
      let lastReadOffset: ShapeLogOffset | null = null;

      while (idx < rows.length && out.length < limit) {
        const r = rows[idx++]!;
        if (r.operation === "control" || r.operation === "event") {
          continue;
        }
        if (r.operation === "insert") {
          seenInserted.add(r.row_key);
        } else if (r.operation === "delete" && !seenInserted.has(r.row_key)) {
          continue;
        }
        const parsed = JSON.parse(r.message_json) as ShapeLogMessage;
        if (!isChangeMessage(parsed)) continue;
        out.push(parsed);
        lastReadOffset = r.offset_str as ShapeLogOffset;
      }

      let moreIdx = idx;
      while (moreIdx < rows.length) {
        const r = rows[moreIdx]!;
        if (r.operation === "control" || r.operation === "event") {
          moreIdx++;
          continue;
        }
        if (r.operation === "delete" && !seenInserted.has(r.row_key)) {
          moreIdx++;
          continue;
        }
        break;
      }

      return {
        entries: out,
        hasMore: moreIdx < rows.length,
        nextOffset: lastReadOffset ?? meta.latestOffset,
      };
    }

    const parsed = parseConcreteOffset(afterOffset);
    if (!parsed) {
      throw new Error(`Invalid offset "${afterOffset}"`);
    }
    const txSort = encodeSortableTx(parsed.txOffset);
    const opCol = encodeSqliteOp(parsed.opOffset);

    const rows = this.db
      .prepare(
        `SELECT offset_str, message_json
         FROM shape_log
         WHERE handle = ?
           AND operation NOT IN ('control', 'event')
           AND (tx_sort > ? OR (tx_sort = ? AND op_offset > ?))
         ORDER BY tx_sort ASC, op_offset ASC
         LIMIT ?`
      )
      .all(handle, txSort, txSort, opCol, limit + 1) as Array<{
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
    const meta = this.getShapeMeta(handle);
    if (!meta) {
      throw new Error(`Unknown shape handle "${handle}"`);
    }

    const checkpoints = this.getCheckpoints(handle);
    const ceilingCheckpoint = findNextCheckpoint(checkpoints, afterOffset);

    if (afterOffset === "-1") {
      const rows = this.db
        .prepare(
          `SELECT row_key, operation, offset_str, message_json
           FROM shape_log
           WHERE handle = ?
           ORDER BY tx_sort ASC, op_offset ASC, seq ASC`
        )
        .all(handle) as Array<{
        row_key: string;
        operation: string;
        offset_str: string;
        message_json: string;
      }>;

      const out: ShapeLogMessage[] = [];
      const seenInserted = new Set<string>();
      let idx = 0;
      let lastReadOffset: ShapeLogOffset | null = null;
      let hitChunkBoundary = false;

      while (idx < rows.length && out.length < limit) {
        const r = rows[idx]!;
        const entryOffset = r.offset_str as ShapeLogOffset;
        if (
          ceilingCheckpoint &&
          compareOffsets(entryOffset, ceilingCheckpoint) > 0
        ) {
          hitChunkBoundary = true;
          break;
        }
        idx++;

        if (r.operation === "insert") {
          seenInserted.add(r.row_key);
        } else if (r.operation === "delete" && !seenInserted.has(r.row_key)) {
          continue;
        }
        out.push(JSON.parse(r.message_json) as ShapeLogMessage);
        lastReadOffset = entryOffset;

        if (
          ceilingCheckpoint &&
          compareOffsets(entryOffset, ceilingCheckpoint) === 0 &&
          (idx >= rows.length ||
            compareOffsets(
              rows[idx]!.offset_str as ShapeLogOffset,
              ceilingCheckpoint
            ) > 0)
        ) {
          hitChunkBoundary = true;
          break;
        }
      }

      let moreIdx = idx;
      while (
        moreIdx < rows.length &&
        rows[moreIdx]!.operation === "delete" &&
        !seenInserted.has(rows[moreIdx]!.row_key)
      ) {
        moreIdx++;
      }

      const nextOffset: ShapeLogOffset =
        lastReadOffset ??
        (hitChunkBoundary && ceilingCheckpoint
          ? ceilingCheckpoint
          : (meta.snapshotEndOffset ?? meta.latestOffset));

      return {
        entries: out,
        hasMore: moreIdx < rows.length,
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

    const rows = this.db
      .prepare(
        `SELECT offset_str, message_json
         FROM shape_log
         WHERE handle = ?
           AND (tx_sort > ? OR (tx_sort = ? AND op_offset > ?))
         ORDER BY tx_sort ASC, op_offset ASC, seq ASC
         LIMIT ?`
      )
      .all(handle, txSort, txSort, opCol, limit + 1) as Array<{
      offset_str: string;
      message_json: string;
    }>;

    const out: ShapeLogMessage[] = [];
    let idx = 0;
    let lastReadOffset: ShapeLogOffset | null = null;
    let hitChunkBoundary = false;

    while (idx < rows.length && out.length < limit) {
      const r = rows[idx]!;
      const entryOffset = r.offset_str as ShapeLogOffset;
      if (
        ceilingCheckpoint &&
        compareOffsets(entryOffset, ceilingCheckpoint) > 0
      ) {
        hitChunkBoundary = true;
        break;
      }
      idx++;
      out.push(JSON.parse(r.message_json) as ShapeLogMessage);
      lastReadOffset = entryOffset;
      if (
        ceilingCheckpoint &&
        compareOffsets(entryOffset, ceilingCheckpoint) === 0 &&
        (idx >= rows.length ||
          compareOffsets(
            rows[idx]!.offset_str as ShapeLogOffset,
            ceilingCheckpoint
          ) > 0)
      ) {
        hitChunkBoundary = true;
        break;
      }
    }

    const hasMore = idx < rows.length;
    const nextOffset: ShapeLogOffset =
      lastReadOffset ??
      (hitChunkBoundary && ceilingCheckpoint
        ? ceilingCheckpoint
        : (afterOffset as ShapeLogOffset));

    return { entries: out, hasMore, nextOffset, hitChunkBoundary };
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

    if (afterOffset === "-1") {
      const rows = this.db
        .prepare(
          `SELECT row_key, operation, offset_str, message_json
           FROM shape_log
           WHERE handle = ?
           ORDER BY tx_sort ASC, op_offset ASC, seq ASC`
        )
        .all(handle) as Array<{
        row_key: string;
        operation: string;
        offset_str: string;
        message_json: string;
      }>;

      const rawJsonItems: string[] = [];
      const seenInserted = new Set<string>();
      let idx = 0;
      let lastReadOffset: ShapeLogOffset | null = null;
      let hitChunkBoundary = false;

      while (idx < rows.length && rawJsonItems.length < limit) {
        const r = rows[idx]!;
        const entryOffset = r.offset_str as ShapeLogOffset;
        if (
          ceilingCheckpoint &&
          compareOffsets(entryOffset, ceilingCheckpoint) > 0
        ) {
          hitChunkBoundary = true;
          break;
        }
        idx++;

        if (r.operation === "insert") {
          seenInserted.add(r.row_key);
        } else if (r.operation === "delete" && !seenInserted.has(r.row_key)) {
          continue;
        }
        rawJsonItems.push(r.message_json);
        lastReadOffset = entryOffset;

        if (
          ceilingCheckpoint &&
          compareOffsets(entryOffset, ceilingCheckpoint) === 0 &&
          (idx >= rows.length ||
            compareOffsets(
              rows[idx]!.offset_str as ShapeLogOffset,
              ceilingCheckpoint
            ) > 0)
        ) {
          hitChunkBoundary = true;
          break;
        }
      }

      let moreIdx = idx;
      while (
        moreIdx < rows.length &&
        rows[moreIdx]!.operation === "delete" &&
        !seenInserted.has(rows[moreIdx]!.row_key)
      ) {
        moreIdx++;
      }

      const nextOffset: ShapeLogOffset =
        lastReadOffset ??
        (hitChunkBoundary && ceilingCheckpoint
          ? ceilingCheckpoint
          : (meta.snapshotEndOffset ?? meta.latestOffset));

      return {
        rawJsonItems,
        hasMore: moreIdx < rows.length,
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

    const rows = this.db
      .prepare(
        `SELECT offset_str, message_json
         FROM shape_log
         WHERE handle = ?
           AND (tx_sort > ? OR (tx_sort = ? AND op_offset > ?))
         ORDER BY tx_sort ASC, op_offset ASC, seq ASC
         LIMIT ?`
      )
      .all(handle, txSort, txSort, opCol, limit + 1) as Array<{
      offset_str: string;
      message_json: string;
    }>;

    const rawJsonItems: string[] = [];
    let idx = 0;
    let lastReadOffset: ShapeLogOffset | null = null;
    let hitChunkBoundary = false;

    while (idx < rows.length && rawJsonItems.length < limit) {
      const r = rows[idx]!;
      const entryOffset = r.offset_str as ShapeLogOffset;
      if (
        ceilingCheckpoint &&
        compareOffsets(entryOffset, ceilingCheckpoint) > 0
      ) {
        hitChunkBoundary = true;
        break;
      }
      idx++;
      rawJsonItems.push(r.message_json);
      lastReadOffset = entryOffset;
      if (
        ceilingCheckpoint &&
        compareOffsets(entryOffset, ceilingCheckpoint) === 0 &&
        (idx >= rows.length ||
          compareOffsets(
            rows[idx]!.offset_str as ShapeLogOffset,
            ceilingCheckpoint
          ) > 0)
      ) {
        hitChunkBoundary = true;
        break;
      }
    }

    const hasMore = idx < rows.length;
    const nextOffset: ShapeLogOffset =
      lastReadOffset ??
      (hitChunkBoundary && ceilingCheckpoint
        ? ceilingCheckpoint
        : (afterOffset as ShapeLogOffset));

    return { rawJsonItems, hasMore, nextOffset, hitChunkBoundary };
  }

  getRowState(handle: string, rowKey: string): RowData | null {
    const row = this.db
      .prepare(
        `SELECT row_json FROM shape_rows WHERE handle = ? AND row_key = ?`
      )
      .get(handle, rowKey) as { row_json: string } | undefined;
    return row ? (JSON.parse(row.row_json) as RowData) : null;
  }

  getAllRowStates(handle: string): Map<string, RowData> {
    const rows = this.db
      .prepare(`SELECT row_key, row_json FROM shape_rows WHERE handle = ?`)
      .all(handle) as Array<{ row_key: string; row_json: string }>;
    const map = new Map<string, RowData>();
    for (const r of rows) {
      map.set(r.row_key, JSON.parse(r.row_json) as RowData);
    }
    return map;
  }

  getEntryCount(handle: string): number {
    const row = this.db
      .prepare(`SELECT COUNT(*) AS cnt FROM shape_log WHERE handle = ?`)
      .get(handle) as { cnt: number };
    return Number(row?.cnt ?? 0);
  }

  compact(handle: string, options: CompactionOptions = {}): CompactionStats {
    const keepTail = Math.max(0, options.keepTailCount ?? 0);
    const purgeTombstones = options.purgeTombstones ?? false;
    const meta = this.getShapeMeta(handle);
    const threshold =
      meta?.chunkBytesThreshold ?? DEFAULT_CHUNK_BYTES_THRESHOLD;

    const allRows = this.db
      .prepare(
        `SELECT seq, tx_sort, op_offset, offset_str, row_key, operation, message_json
         FROM shape_log
         WHERE handle = ?
         ORDER BY tx_sort ASC, op_offset ASC`
      )
      .all(handle) as Array<{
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

    // Recompute chunk checkpoints across compacted head + tail
    const nextCheckpoints: ShapeLogOffset[] = [];
    let currentBytes = 0;
    const snapEnd = meta?.snapshotEndOffset;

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
      if (snapEnd && compareOffsets(entry.offset, snapEnd) === 0) {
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

    this.db.exec("BEGIN IMMEDIATE");
    try {
      this.db
        .prepare(`DELETE FROM shape_log WHERE handle = ? AND seq <= ?`)
        .run(handle, maxHeadSeq);
      this.db
        .prepare(`DELETE FROM shape_chunks WHERE handle = ?`)
        .run(handle);

      const insertLog = this.db.prepare(`
        INSERT INTO shape_log (
          handle, tx_sort, op_offset, offset_str, row_key, operation, message_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
      `);
      for (const entry of compacted) {
        insertLog.run(
          handle,
          encodeSortableTx(entry.txOffset),
          encodeSqliteOp(entry.opOffset),
          entry.offset,
          entry.key,
          entry.operation,
          JSON.stringify(entry.message)
        );
      }

      const insertChunk = this.db.prepare(`
        INSERT OR IGNORE INTO shape_chunks (handle, tx_sort, op_offset, offset_str)
        VALUES (?, ?, ?, ?)
      `);
      for (const cp of nextCheckpoints) {
        const p = parseConcreteOffset(cp);
        if (p) {
          insertChunk.run(
            handle,
            encodeSortableTx(p.txOffset),
            encodeSqliteOp(p.opOffset),
            cp
          );
        }
      }

      if (purgeTombstones && headEntries.length > 0) {
        const minValid = headEntries[headEntries.length - 1]!.offset;
        this.db
          .prepare(`UPDATE shapes SET min_valid_offset = ? WHERE handle = ?`)
          .run(minValid, handle);
      }

      this.db.exec("COMMIT");
      this.currentChunkBytes.set(handle, currentBytes);
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }

    const remainingEntries = compacted.length + (total - compactCount);
    return {
      removedEntries: total - remainingEntries,
      remainingEntries,
    };
  }

  deleteShape(handle: string): void {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      this.db.prepare(`DELETE FROM shape_log WHERE handle = ?`).run(handle);
      this.db.prepare(`DELETE FROM shape_chunks WHERE handle = ?`).run(handle);
      this.db.prepare(`DELETE FROM shape_rows WHERE handle = ?`).run(handle);
      this.db.prepare(`DELETE FROM shapes WHERE handle = ?`).run(handle);
      this.db.exec("COMMIT");
      this.currentChunkBytes.delete(handle);
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  close(): void {
    this.db.close();
  }
}
