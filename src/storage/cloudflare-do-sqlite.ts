/**
 * Cloudflare Durable Object SQLite (`ctx.storage.sql`) implementation of `ShapeLogStore`.
 *
 * Uses Durable Objects' native synchronous SQLite storage (`sql.exec(...)` and
 * `ctx.storage.transactionSync(...)`) with zero external packages and zero volume setup.
 */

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

export interface DurableObjectSqlCursor {
  toArray(): Array<Record<string, unknown>>;
}

export interface DurableObjectSqlStorage {
  exec(query: string, ...bindings: unknown[]): DurableObjectSqlCursor;
}

export interface DurableObjectStorageLike {
  readonly sql: DurableObjectSqlStorage;
  transactionSync<T>(closure: () => T): T;
}

const DO_SQLITE_INF_OP = Number.MAX_SAFE_INTEGER;
const utf8Encoder = new TextEncoder();

function encodeSortableTx(txOffset: bigint): string {
  return txOffset.toString(10).padStart(20, "0");
}

function encodeSqliteOp(opOffset: number): number {
  return opOffset === Number.POSITIVE_INFINITY ? DO_SQLITE_INF_OP : opOffset;
}

function decodeSqliteOp(opCol: number, offsetStr: string): number {
  return offsetStr.endsWith("_inf") || opCol >= DO_SQLITE_INF_OP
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

export class DurableObjectSqliteShapeLogStore implements ShapeLogStore {
  private readonly storage: DurableObjectStorageLike;
  private readonly currentChunkBytes = new Map<string, number>();

  constructor(storage: DurableObjectStorageLike) {
    this.storage = storage;
  }

  /**
   * Initializes SQLite tables inside `ctx.blockConcurrencyWhile(...)`.
   */
  initializeSchema(): void {
    this.storage.sql.exec(`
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
  }

  getLastAppliedLsn(): bigint {
    const rows = this.storage.sql
      .exec(`SELECT value FROM replication_meta WHERE key = 'last_applied_lsn'`)
      .toArray();
    const row = rows[0];
    return row?.value ? BigInt(String(row.value)) : 0n;
  }

  setLastAppliedLsn(lsn: bigint): void {
    const prev = this.getLastAppliedLsn();
    if (lsn > prev) {
      this.storage.sql.exec(
        `INSERT OR REPLACE INTO replication_meta (key, value) VALUES ('last_applied_lsn', ?)`,
        lsn.toString(10)
      );
    }
  }

  initShape(meta: StoredShapeMeta): void {
    this.storage.transactionSync(() => {
      this.storage.sql.exec(
        `INSERT OR REPLACE INTO shapes (
          handle, shape_key, definition_json, relation_json, schema_json,
          snapshot_lsn, pg_snapshot_json, snapshot_end_offset, chunk_bytes_threshold,
          latest_offset, min_valid_offset, created_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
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
    });
  }

  private insertCheckpoint(handle: string, offset: ShapeLogOffset): void {
    const parsed = parseConcreteOffset(offset);
    if (!parsed) return;
    this.storage.sql.exec(
      `INSERT OR IGNORE INTO shape_chunks (handle, tx_sort, op_offset, offset_str)
       VALUES (?, ?, ?, ?)`,
      handle,
      encodeSortableTx(parsed.txOffset),
      encodeSqliteOp(parsed.opOffset),
      offset
    );
  }

  private getCheckpoints(handle: string): ShapeLogOffset[] {
    const rows = this.storage.sql
      .exec(
        `SELECT offset_str FROM shape_chunks
         WHERE handle = ?
         ORDER BY tx_sort ASC, op_offset ASC`,
        handle
      )
      .toArray();
    return rows.map((r) => String(r.offset_str) as ShapeLogOffset);
  }

  getShapeMeta(handle: string): StoredShapeMeta | null {
    const row = this.storage.sql
      .exec(`SELECT * FROM shapes WHERE handle = ?`, handle)
      .toArray()[0];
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
    return this.storage.sql
      .exec(`SELECT handle FROM shapes ORDER BY created_at_ms ASC`)
      .toArray()
      .map((r) => String(r.handle));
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

    this.storage.transactionSync(() => {
      for (const entry of entries) {
        const msgJson = serializeStoredEntryJson(entry);
        const txSort = encodeSortableTx(entry.txOffset);
        const opCol = encodeSqliteOp(entry.opOffset);
        this.storage.sql.exec(
          `INSERT INTO shape_log (
            handle, tx_sort, op_offset, offset_str, row_key, operation, message_json
          ) VALUES (?, ?, ?, ?, ?, ?, ?)`,
          handle,
          txSort,
          opCol,
          entry.offset,
          entry.key,
          entry.operation,
          msgJson
        );

        const byteSize =
          entry.byteSize ?? utf8Encoder.encode(msgJson).byteLength + 1;
        entry.byteSize = byteSize;
        const fit = fitIntoChunk(byteSize, chunkBytes, threshold);
        chunkBytes = fit.chunkBytesSize;
        if (fit.exceeded) {
          this.storage.sql.exec(
            `INSERT OR IGNORE INTO shape_chunks (handle, tx_sort, op_offset, offset_str)
             VALUES (?, ?, ?, ?)`,
            handle,
            txSort,
            opCol,
            entry.offset
          );
        }
      }

      if (options?.snapshotEndOffset) {
        this.storage.sql.exec(
          `UPDATE shapes SET snapshot_end_offset = ? WHERE handle = ?`,
          options.snapshotEndOffset,
          handle
        );
        this.insertCheckpoint(handle, options.snapshotEndOffset);
      }

      if (options?.forceChunkCheckpoint) {
        const cpOffset =
          entries.length > 0 ? entries[entries.length - 1]!.offset : latestOffset;
        this.insertCheckpoint(handle, cpOffset);
        chunkBytes = 0;
      }

      for (const mut of rowMutations) {
        if (mut.kind === "upsert") {
          this.storage.sql.exec(
            `INSERT OR REPLACE INTO shape_rows (handle, row_key, row_json)
             VALUES (?, ?, ?)`,
            handle,
            mut.key,
            JSON.stringify(mut.row)
          );
        } else {
          this.storage.sql.exec(
            `DELETE FROM shape_rows WHERE handle = ? AND row_key = ?`,
            handle,
            mut.key
          );
        }
      }

      this.storage.sql.exec(
        `UPDATE shapes SET latest_offset = ? WHERE handle = ?`,
        latestOffset,
        handle
      );
    });

    this.currentChunkBytes.set(handle, chunkBytes);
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
      const rows = this.storage.sql
        .exec(
          `SELECT row_key, operation, offset_str, message_json
           FROM shape_log
           WHERE handle = ?
           ORDER BY tx_sort ASC, op_offset ASC`,
          handle
        )
        .toArray();

      const out: ChangeMessage[] = [];
      const seenInserted = new Set<string>();
      let idx = 0;
      let lastReadOffset: ShapeLogOffset | null = null;

      while (idx < rows.length && out.length < limit) {
        const r = rows[idx++]!;
        const op = String(r.operation);
        const rk = String(r.row_key);
        if (op === "control" || op === "event") continue;
        if (op === "insert") {
          seenInserted.add(rk);
        } else if (op === "delete" && !seenInserted.has(rk)) {
          continue;
        }
        const parsed = JSON.parse(String(r.message_json)) as ShapeLogMessage;
        if (!isChangeMessage(parsed)) continue;
        out.push(parsed);
        lastReadOffset = String(r.offset_str) as ShapeLogOffset;
      }

      let moreIdx = idx;
      while (moreIdx < rows.length) {
        const r = rows[moreIdx]!;
        const op = String(r.operation);
        if (op === "control" || op === "event") {
          moreIdx++;
          continue;
        }
        if (op === "delete" && !seenInserted.has(String(r.row_key))) {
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

    const rows = this.storage.sql
      .exec(
        `SELECT offset_str, message_json
         FROM shape_log
         WHERE handle = ?
           AND operation NOT IN ('control', 'event')
           AND (tx_sort > ? OR (tx_sort = ? AND op_offset > ?))
         ORDER BY tx_sort ASC, op_offset ASC
         LIMIT ?`,
        handle,
        txSort,
        txSort,
        opCol,
        limit + 1
      )
      .toArray();

    const hasMore = rows.length > limit;
    const slice = hasMore ? rows.slice(0, limit) : rows;
    const entries = slice.map(
      (r) => JSON.parse(String(r.message_json)) as ChangeMessage
    );
    const nextOffset: ShapeLogOffset =
      slice.length > 0
        ? (String(slice[slice.length - 1]!.offset_str) as ShapeLogOffset)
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

    if (afterOffset === "-1") {
      const rows = this.storage.sql
        .exec(
          `SELECT row_key, operation, offset_str, message_json
           FROM shape_log
           WHERE handle = ?
           ORDER BY tx_sort ASC, op_offset ASC, seq ASC`,
          handle
        )
        .toArray();

      const rawJsonItems: string[] = [];
      const seenInserted = new Set<string>();
      let idx = 0;
      let lastReadOffset: ShapeLogOffset | null = null;
      let hitChunkBoundary = false;

      while (idx < rows.length && rawJsonItems.length < limit) {
        const r = rows[idx]!;
        const entryOffset = String(r.offset_str) as ShapeLogOffset;
        if (
          ceilingCheckpoint &&
          compareOffsets(entryOffset, ceilingCheckpoint) > 0
        ) {
          hitChunkBoundary = true;
          break;
        }
        idx++;

        const op = String(r.operation);
        const rk = String(r.row_key);
        if (op === "insert") {
          seenInserted.add(rk);
        } else if (op === "delete" && !seenInserted.has(rk)) {
          continue;
        }
        rawJsonItems.push(String(r.message_json));
        lastReadOffset = entryOffset;

        if (
          ceilingCheckpoint &&
          compareOffsets(entryOffset, ceilingCheckpoint) === 0 &&
          (idx >= rows.length ||
            compareOffsets(
              String(rows[idx]!.offset_str) as ShapeLogOffset,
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
        String(rows[moreIdx]!.operation) === "delete" &&
        !seenInserted.has(String(rows[moreIdx]!.row_key))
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

    const rows = this.storage.sql
      .exec(
        `SELECT offset_str, message_json
         FROM shape_log
         WHERE handle = ?
           AND (tx_sort > ? OR (tx_sort = ? AND op_offset > ?))
         ORDER BY tx_sort ASC, op_offset ASC, seq ASC
         LIMIT ?`,
        handle,
        txSort,
        txSort,
        opCol,
        limit + 1
      )
      .toArray();

    const rawJsonItems: string[] = [];
    let idx = 0;
    let lastReadOffset: ShapeLogOffset | null = null;
    let hitChunkBoundary = false;

    while (idx < rows.length && rawJsonItems.length < limit) {
      const r = rows[idx]!;
      const entryOffset = String(r.offset_str) as ShapeLogOffset;
      if (
        ceilingCheckpoint &&
        compareOffsets(entryOffset, ceilingCheckpoint) > 0
      ) {
        hitChunkBoundary = true;
        break;
      }
      idx++;
      rawJsonItems.push(String(r.message_json));
      lastReadOffset = entryOffset;
      if (
        ceilingCheckpoint &&
        compareOffsets(entryOffset, ceilingCheckpoint) === 0 &&
        (idx >= rows.length ||
          compareOffsets(
            String(rows[idx]!.offset_str) as ShapeLogOffset,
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
    const row = this.storage.sql
      .exec(
        `SELECT row_json FROM shape_rows WHERE handle = ? AND row_key = ?`,
        handle,
        rowKey
      )
      .toArray()[0];
    return row?.row_json ? (JSON.parse(String(row.row_json)) as RowData) : null;
  }

  getAllRowStates(handle: string): Map<string, RowData> {
    const rows = this.storage.sql
      .exec(`SELECT row_key, row_json FROM shape_rows WHERE handle = ?`, handle)
      .toArray();
    const map = new Map<string, RowData>();
    for (const r of rows) {
      map.set(String(r.row_key), JSON.parse(String(r.row_json)) as RowData);
    }
    return map;
  }

  getEntryCount(handle: string): number {
    const row = this.storage.sql
      .exec(`SELECT COUNT(*) AS cnt FROM shape_log WHERE handle = ?`, handle)
      .toArray()[0];
    return Number(row?.cnt ?? 0);
  }

  compact(handle: string, options: CompactionOptions = {}): CompactionStats {
    const keepTail = Math.max(0, options.keepTailCount ?? 0);
    const purgeTombstones = options.purgeTombstones ?? false;
    const meta = this.getShapeMeta(handle);
    const threshold =
      meta?.chunkBytesThreshold ?? DEFAULT_CHUNK_BYTES_THRESHOLD;

    const allRows = this.storage.sql
      .exec(
        `SELECT seq, tx_sort, op_offset, offset_str, row_key, operation, message_json
         FROM shape_log
         WHERE handle = ?
         ORDER BY tx_sort ASC, op_offset ASC`,
        handle
      )
      .toArray();

    const total = allRows.length;
    const compactCount = total - keepTail;
    if (compactCount <= 1) {
      return { removedEntries: 0, remainingEntries: total };
    }

    const headRows = allRows.slice(0, compactCount);
    const tailRows = allRows.slice(compactCount);
    const maxHeadSeq = Number(headRows[headRows.length - 1]!.seq);
    const headEntries: StoredLogEntry[] = headRows.map((r) => ({
      txOffset: BigInt(String(r.tx_sort)),
      opOffset: decodeSqliteOp(Number(r.op_offset), String(r.offset_str)),
      offset: String(r.offset_str) as ShapeLogOffset,
      key: String(r.row_key),
      operation: String(r.operation) as StoredEntryOperation,
      message: JSON.parse(String(r.message_json)) as ShapeLogMessage,
    }));

    const compacted = compactEntrySlice(headEntries, purgeTombstones);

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
      const entryOffset = String(r.offset_str) as ShapeLogOffset;
      const fit = fitIntoChunk(
        utf8Encoder.encode(String(r.message_json)).byteLength + 1,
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

    this.storage.transactionSync(() => {
      this.storage.sql.exec(
        `DELETE FROM shape_log WHERE handle = ? AND seq <= ?`,
        handle,
        maxHeadSeq
      );
      this.storage.sql.exec(
        `DELETE FROM shape_chunks WHERE handle = ?`,
        handle
      );

      for (const entry of compacted) {
        this.storage.sql.exec(
          `INSERT INTO shape_log (
            handle, tx_sort, op_offset, offset_str, row_key, operation, message_json
          ) VALUES (?, ?, ?, ?, ?, ?, ?)`,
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
        this.insertCheckpoint(handle, cp);
      }

      if (purgeTombstones && headEntries.length > 0) {
        const minValid = headEntries[headEntries.length - 1]!.offset;
        this.storage.sql.exec(
          `UPDATE shapes SET min_valid_offset = ? WHERE handle = ?`,
          minValid,
          handle
        );
      }
    });

    this.currentChunkBytes.set(handle, currentBytes);
    const remainingEntries = compacted.length + (total - compactCount);
    return {
      removedEntries: total - remainingEntries,
      remainingEntries,
    };
  }

  deleteShape(handle: string): void {
    this.storage.transactionSync(() => {
      this.storage.sql.exec(`DELETE FROM shape_log WHERE handle = ?`, handle);
      this.storage.sql.exec(`DELETE FROM shape_chunks WHERE handle = ?`, handle);
      this.storage.sql.exec(`DELETE FROM shape_rows WHERE handle = ?`, handle);
      this.storage.sql.exec(`DELETE FROM shapes WHERE handle = ?`, handle);
    });
    this.currentChunkBytes.delete(handle);
  }
}
