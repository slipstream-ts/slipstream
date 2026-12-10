/**
 * Shared storage serialization, chunk-checkpoint, and log-compaction helpers
 * used by both `SqliteShapeLogStore` and `MemoryShapeLogStore`.
 */

import {
  compareNumericOffsets,
  compareOffsets,
  type ShapeLogOffset,
} from "../offset.ts";
import {
  isChangeMessage,
  type ChangeMessage,
  type RowData,
} from "../types.ts";
import type { StoredLogEntry } from "./interface.ts";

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
