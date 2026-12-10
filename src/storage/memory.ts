/**
 * High-speed in-memory implementation of `ShapeLogStore` with byte-size chunking
 * and zero-regex numeric `(txOffset, opOffset)` cursor & checkpoint scanning.
 */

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
import {
  isChangeMessage,
  type ChangeMessage,
  type RowData,
  type ShapeLogMessage,
} from "../types.ts";
import type {
  CompactionOptions,
  CompactionStats,
  MoveInCoverage,
  ReadLogResult,
  ReadRawChunkResult,
  RowStateMutation,
  ShapeLogStore,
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

interface MemoryShapeBucket {
  meta: StoredShapeMeta;
  entries: StoredLogEntry[];
  rows: Map<string, RowData>;
  chunkCheckpoints: ShapeLogOffset[];
  currentChunkBytes: number;
}

function findEntryStartIndex(
  entries: StoredLogEntry[],
  afterOffset: string
): number {
  if (afterOffset === "-1") return 0;
  const parsed = parseConcreteOffset(afterOffset);
  if (!parsed) {
    throw new Error(`Invalid offset "${afterOffset}"`);
  }
  const { txOffset, opOffset } = parsed;
  let lo = 0;
  let hi = entries.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    const e = entries[mid]!;
    if (compareNumericOffsets(e.txOffset, e.opOffset, txOffset, opOffset) <= 0) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

export class MemoryShapeLogStore implements ShapeLogStore {
  private readonly buckets = new Map<string, MemoryShapeBucket>();
  private lastAppliedLsn = 0n;

  getLastAppliedLsn(): bigint {
    return this.lastAppliedLsn;
  }

  setLastAppliedLsn(lsn: bigint): void {
    if (lsn > this.lastAppliedLsn) {
      this.lastAppliedLsn = lsn;
    }
  }

  private pendingDependencyFlush: string[] = [];
  private readonly moveInCoverage = new Map<string, MoveInCoverage[]>();

  getPendingDependencyFlush(): string[] {
    return [...this.pendingDependencyFlush];
  }

  setPendingDependencyFlush(handles: string[]): void {
    this.pendingDependencyFlush = [...handles];
  }

  getMoveInCoverage(handle: string): MoveInCoverage[] {
    return (this.moveInCoverage.get(handle) ?? []).map((c) => ({
      pgSnapshot: c.pgSnapshot,
      keys: [...c.keys],
    }));
  }

  setMoveInCoverage(handle: string, coverage: MoveInCoverage[]): void {
    if (coverage.length === 0) {
      this.moveInCoverage.delete(handle);
    } else {
      this.moveInCoverage.set(
        handle,
        coverage.map((c) => ({ pgSnapshot: c.pgSnapshot, keys: [...c.keys] }))
      );
    }
  }

  initShape(meta: StoredShapeMeta): void {
    const initialCheckpoints: ShapeLogOffset[] = [];
    if (meta.snapshotEndOffset) {
      initialCheckpoints.push(meta.snapshotEndOffset);
    }
    this.buckets.set(meta.handle, {
      meta: { ...meta },
      entries: [],
      rows: new Map(),
      chunkCheckpoints: initialCheckpoints,
      currentChunkBytes: 0,
    });
  }

  getShapeMeta(handle: string): StoredShapeMeta | null {
    const b = this.buckets.get(handle);
    return b ? { ...b.meta } : null;
  }

  listHandles(): string[] {
    return Array.from(this.buckets.keys());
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
    const bucket = this.requireBucket(handle);
    const threshold =
      bucket.meta.chunkBytesThreshold ?? DEFAULT_CHUNK_BYTES_THRESHOLD;

    for (const entry of entries) {
      bucket.entries.push(entry);
      const byteSize = estimateEntryByteSize(entry);
      const fit = fitIntoChunk(byteSize, bucket.currentChunkBytes, threshold);
      bucket.currentChunkBytes = fit.chunkBytesSize;
      if (fit.exceeded) {
        pushUniqueCheckpoint(bucket.chunkCheckpoints, entry.offset);
      }
    }

    if (options?.snapshotEndOffset !== undefined) {
      bucket.meta.snapshotEndOffset = options.snapshotEndOffset;
      pushUniqueCheckpoint(bucket.chunkCheckpoints, options.snapshotEndOffset);
    }

    if (options?.forceChunkCheckpoint) {
      const checkpointOffset =
        entries.length > 0 ? entries[entries.length - 1]!.offset : latestOffset;
      pushUniqueCheckpoint(bucket.chunkCheckpoints, checkpointOffset);
      bucket.currentChunkBytes = 0;
    }

    for (const mut of rowMutations) {
      if (mut.kind === "upsert") {
        bucket.rows.set(mut.key, { ...mut.row });
      } else {
        bucket.rows.delete(mut.key);
      }
    }
    bucket.meta.latestOffset = latestOffset;
  }

  readAfter(
    handle: string,
    afterOffset: string,
    limit: number
  ): ReadLogResult<ChangeMessage> {
    const bucket = this.requireBucket(handle);
    const isInitial = afterOffset === "-1";
    const startIdx = findEntryStartIndex(bucket.entries, afterOffset);

    const out: ChangeMessage[] = [];
    const seenInsertedKeys = isInitial ? new Set<string>() : null;
    let idx = startIdx;
    let lastReadOffset: ShapeLogOffset | null = null;

    while (idx < bucket.entries.length && out.length < limit) {
      const entry = bucket.entries[idx++]!;
      if (!isChangeMessage(entry.message)) {
        continue;
      }
      if (isInitial) {
        if (entry.operation === "insert") {
          seenInsertedKeys!.add(entry.key);
        } else if (
          entry.operation === "delete" &&
          !seenInsertedKeys!.has(entry.key)
        ) {
          continue;
        }
      }
      out.push(entry.message);
      lastReadOffset = entry.offset;
    }

    let moreIdx = idx;
    while (moreIdx < bucket.entries.length) {
      const next = bucket.entries[moreIdx]!;
      if (!isChangeMessage(next.message)) {
        moreIdx++;
        continue;
      }
      if (
        isInitial &&
        next.operation === "delete" &&
        !seenInsertedKeys!.has(next.key)
      ) {
        moreIdx++;
        continue;
      }
      break;
    }

    const hasMore = moreIdx < bucket.entries.length;
    const nextOffset: ShapeLogOffset =
      lastReadOffset ??
      (isInitial
        ? bucket.meta.latestOffset
        : (afterOffset as ShapeLogOffset));

    return { entries: out, hasMore, nextOffset };
  }

  readChunk(
    handle: string,
    afterOffset: string,
    limit: number
  ): ReadLogResult<ShapeLogMessage> {
    return this.scanChunkInternal(
      handle,
      afterOffset,
      limit,
      (e) => e.message
    );
  }

  readChunkRaw(
    handle: string,
    afterOffset: string,
    limit: number
  ): ReadRawChunkResult {
    const res = this.scanChunkInternal(
      handle,
      afterOffset,
      limit,
      serializeStoredEntryJson
    );
    return {
      rawJsonItems: res.entries,
      hasMore: res.hasMore,
      nextOffset: res.nextOffset,
      hitChunkBoundary: res.hitChunkBoundary,
    };
  }

  private scanChunkInternal<T>(
    handle: string,
    afterOffset: string,
    limit: number,
    mapper: (entry: StoredLogEntry) => T
  ): {
    entries: T[];
    hasMore: boolean;
    nextOffset: ShapeLogOffset;
    hitChunkBoundary: boolean;
  } {
    const bucket = this.requireBucket(handle);
    const isInitial = afterOffset === "-1";
    const ceilingCheckpoint = findNextCheckpoint(
      bucket.chunkCheckpoints,
      afterOffset
    );
    const parsedCeiling = ceilingCheckpoint
      ? parseConcreteOffset(ceilingCheckpoint)
      : null;
    const startIdx = findEntryStartIndex(bucket.entries, afterOffset);

    const out: T[] = [];
    const seenInsertedKeys = isInitial ? new Set<string>() : null;
    let idx = startIdx;
    let lastReadOffset: ShapeLogOffset | null = null;
    let hitChunkBoundary = false;

    while (idx < bucket.entries.length && out.length < limit) {
      const entry = bucket.entries[idx]!;
      if (
        parsedCeiling &&
        compareNumericOffsets(
          entry.txOffset,
          entry.opOffset,
          parsedCeiling.txOffset,
          parsedCeiling.opOffset
        ) > 0
      ) {
        hitChunkBoundary = true;
        break;
      }
      idx++;

      if (isInitial) {
        if (entry.operation === "insert") {
          seenInsertedKeys!.add(entry.key);
        } else if (
          entry.operation === "delete" &&
          !seenInsertedKeys!.has(entry.key)
        ) {
          continue;
        }
      }
      out.push(mapper(entry));
      lastReadOffset = entry.offset;

      if (
        parsedCeiling &&
        entry.txOffset === parsedCeiling.txOffset &&
        entry.opOffset === parsedCeiling.opOffset &&
        (idx >= bucket.entries.length ||
          compareNumericOffsets(
            bucket.entries[idx]!.txOffset,
            bucket.entries[idx]!.opOffset,
            parsedCeiling.txOffset,
            parsedCeiling.opOffset
          ) > 0)
      ) {
        hitChunkBoundary = true;
        break;
      }
    }

    let moreIdx = idx;
    if (isInitial) {
      while (
        moreIdx < bucket.entries.length &&
        bucket.entries[moreIdx]!.operation === "delete" &&
        !seenInsertedKeys!.has(bucket.entries[moreIdx]!.key)
      ) {
        moreIdx++;
      }
    }

    const hasMore = moreIdx < bucket.entries.length;
    const nextOffset: ShapeLogOffset =
      lastReadOffset ??
      (hitChunkBoundary && ceilingCheckpoint
        ? ceilingCheckpoint
        : isInitial
          ? (bucket.meta.snapshotEndOffset ?? bucket.meta.latestOffset)
          : (afterOffset as ShapeLogOffset));

    return { entries: out, hasMore, nextOffset, hitChunkBoundary };
  }

  getRowState(handle: string, rowKey: string): RowData | null {
    const bucket = this.buckets.get(handle);
    return bucket?.rows.get(rowKey) ?? null;
  }

  getAllRowStates(handle: string): ReadonlyMap<string, RowData> {
    return this.requireBucket(handle).rows;
  }

  getRowKeys(handle: string): Iterable<string> {
    return this.requireBucket(handle).rows.keys();
  }

  getEntryCount(handle: string): number {
    return this.buckets.get(handle)?.entries.length ?? 0;
  }

  compact(handle: string, options: CompactionOptions = {}): CompactionStats {
    const bucket = this.requireBucket(handle);
    const keepTail = Math.max(0, options.keepTailCount ?? 0);
    const purgeTombstones = options.purgeTombstones ?? false;

    const total = bucket.entries.length;
    const compactCount = total - keepTail;
    if (compactCount <= 1) {
      return { removedEntries: 0, remainingEntries: total };
    }

    const head = bucket.entries.slice(0, compactCount);
    const tail = bucket.entries.slice(compactCount);

    const compactedHead = compactEntrySlice(head, purgeTombstones);
    if (purgeTombstones && head.length > 0) {
      // Never move backwards: an earlier purge may have reached further into the
      // log, and clients behind that point still miss the deletes it removed.
      const minValid = head[head.length - 1]!.offset;
      if (
        bucket.meta.minValidOffset === "-1" ||
        compareOffsets(minValid, bucket.meta.minValidOffset) > 0
      ) {
        bucket.meta.minValidOffset = minValid;
      }
    }

    bucket.entries = [...compactedHead, ...tail];
    recomputeCheckpoints(bucket);

    return {
      removedEntries: total - bucket.entries.length,
      remainingEntries: bucket.entries.length,
    };
  }

  deleteShape(handle: string): void {
    this.buckets.delete(handle);
    this.moveInCoverage.delete(handle);
  }

  private requireBucket(handle: string): MemoryShapeBucket {
    const b = this.buckets.get(handle);
    if (!b) {
      throw new Error(`Unknown shape handle "${handle}"`);
    }
    return b;
  }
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

function recomputeCheckpoints(bucket: MemoryShapeBucket): void {
  const threshold =
    bucket.meta.chunkBytesThreshold ?? DEFAULT_CHUNK_BYTES_THRESHOLD;
  const nextCheckpoints: ShapeLogOffset[] = [];
  let currentBytes = 0;
  const snapEnd = bucket.meta.snapshotEndOffset;
  const parsedSnapEnd = snapEnd ? parseConcreteOffset(snapEnd) : null;

  for (const entry of bucket.entries) {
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
      entry.txOffset === parsedSnapEnd.txOffset &&
      entry.opOffset === parsedSnapEnd.opOffset
    ) {
      pushUniqueCheckpoint(nextCheckpoints, snapEnd);
      currentBytes = 0;
    }
  }
  if (snapEnd) {
    pushUniqueCheckpoint(nextCheckpoints, snapEnd);
  }
  bucket.chunkCheckpoints = nextCheckpoints;
  bucket.currentChunkBytes = currentBytes;
}

/**
 * Shared deterministic log compaction reducer over an ordered slice of `StoredLogEntry` items.
 */
export function compactEntrySlice(
  head: StoredLogEntry[],
  purgeTombstones: boolean
): StoredLogEntry[] {
  interface KeyAccumulator {
    firstOp: "insert" | "update" | "delete";
    lastOp: "insert" | "update" | "delete";
    mergedValue: RowData;
    latestEntry: StoredLogEntry;
  }

  const byKey = new Map<string, KeyAccumulator>();
  const passthroughEntries: StoredLogEntry[] = [];
  // Position of each entry in `head`, so entries sharing an offset (the last
  // snapshot row and the `snapshot-end` control) keep their original order.
  const position = new Map<StoredLogEntry, number>();
  head.forEach((entry, i) => position.set(entry, i));
  const order = new Map<StoredLogEntry, number>();

  for (const entry of head) {
    if (
      entry.operation === "control" ||
      entry.operation === "event" ||
      !isChangeMessage(entry.message)
    ) {
      passthroughEntries.push(entry);
      continue;
    }

    const msg = entry.message;
    const existing = byKey.get(entry.key);
    if (!existing) {
      byKey.set(entry.key, {
        firstOp: entry.operation,
        lastOp: entry.operation,
        mergedValue: { ...msg.value },
        latestEntry: entry,
      });
      continue;
    }

    if (entry.operation === "insert") {
      existing.lastOp = "insert";
      existing.mergedValue = { ...msg.value };
      existing.latestEntry = entry;
    } else if (entry.operation === "update") {
      existing.lastOp = existing.lastOp === "insert" ? "insert" : "update";
      existing.mergedValue = {
        ...existing.mergedValue,
        ...msg.value,
      };
      existing.latestEntry = entry;
    } else {
      existing.lastOp = "delete";
      existing.mergedValue = { ...msg.value };
      existing.latestEntry = entry;
    }
  }

  const survivors: StoredLogEntry[] = [...passthroughEntries];
  for (const e of passthroughEntries) order.set(e, position.get(e)!);
  for (const acc of byKey.values()) {
    const latestMsg = acc.latestEntry.message as ChangeMessage;
    if (acc.lastOp === "delete") {
      if (purgeTombstones) {
        continue;
      }
      const survivor: StoredLogEntry = {
        ...acc.latestEntry,
        operation: "delete",
        rawJson: undefined,
        byteSize: undefined,
        message: {
          ...latestMsg,
          headers: {
            ...latestMsg.headers,
            operation: "delete",
          },
        },
      };
      order.set(survivor, position.get(acc.latestEntry)!);
      survivors.push(survivor);
    } else {
      const effectiveOp = acc.lastOp;
      const compactedMsg: ChangeMessage = {
        ...latestMsg,
        value: acc.mergedValue,
        headers: {
          ...latestMsg.headers,
          operation: effectiveOp,
        },
      };
      delete compactedMsg.old_value;
      const survivor: StoredLogEntry = {
        ...acc.latestEntry,
        operation: effectiveOp,
        rawJson: undefined,
        byteSize: undefined,
        message: compactedMsg,
      };
      order.set(survivor, position.get(acc.latestEntry)!);
      survivors.push(survivor);
    }
  }

  survivors.sort(
    (a, b) =>
      compareNumericOffsets(a.txOffset, a.opOffset, b.txOffset, b.opOffset) ||
      order.get(a)! - order.get(b)!
  );
  return survivors;
}
