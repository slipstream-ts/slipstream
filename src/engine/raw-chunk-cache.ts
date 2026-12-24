/**
 * Lets every request that asks for the same part of one shape's log share a single
 * read of it, for as long as any of them still holds the result.
 *
 * Without it each connection reads its own copy: thirty clients that fetch the same
 * 10 MB chunk and are slow to take it cost thirty copies and thirty synchronous
 * SQLite scans. With it they cost one of each. The same applies to the long-poll
 * clients of a shape that all wake up for the same new rows.
 *
 * The rows are held weakly, so the cache itself keeps nothing alive: they live exactly
 * as long as a response that is still being sent refers to them. What is shared is the
 * `rawJsonItems` array, which is the part a response holds on to and must not change.
 *
 * The owner must call `clear()` on every change to the stored log (append,
 * compaction), otherwise a later request would be answered from the old log.
 */

import type { ReadRawChunkResult } from "../storage/interface.ts";
import { LARGE_READ_BYTES, rawItemsSize } from "./read-gate.ts";

/** Entries kept per shape before dead and then oldest ones are dropped. */
const MAX_ENTRIES = 64;

interface Entry {
  /** The rows. A response keeps this array, not the result object around it. */
  items: WeakRef<string[]>;
  /** The rest of the result. */
  rest: Omit<ReadRawChunkResult, "rawJsonItems">;
}

export class RawChunkCache {
  private readonly entries = new Map<string, Entry>();
  private largeReadSeen = false;

  /** True once a read of this shape returned more than `LARGE_READ_BYTES`. */
  get sawLargeRead(): boolean {
    return this.largeReadSeen;
  }

  read(
    afterOffset: string,
    limit: number,
    load: () => ReadRawChunkResult
  ): ReadRawChunkResult {
    const key = `${limit}:${afterOffset}`;
    const entry = this.entries.get(key);
    const items = entry?.items.deref();
    if (entry && items) return { ...entry.rest, rawJsonItems: items };

    const result = load();
    // An empty read is cheap and is what every idle long-poll does: not worth an entry.
    if (result.rawJsonItems.length > 0) {
      this.entries.delete(key);
      const { rawJsonItems, ...rest } = result;
      this.entries.set(key, { items: new WeakRef(rawJsonItems), rest });
      if (this.entries.size > MAX_ENTRIES) this.prune();
      if (
        !this.largeReadSeen &&
        rawItemsSize(result.rawJsonItems) > LARGE_READ_BYTES
      ) {
        this.largeReadSeen = true;
      }
    }
    return result;
  }

  /** Forgets everything. Call on every change to the shape's stored log. */
  clear(): void {
    if (this.entries.size > 0) this.entries.clear();
  }

  get size(): number {
    return this.entries.size;
  }

  private prune(): void {
    for (const [key, entry] of this.entries) {
      if (entry.items.deref() === undefined) this.entries.delete(key);
    }
    // A Map iterates in insertion order, so the first keys are the oldest.
    for (const key of this.entries.keys()) {
      if (this.entries.size <= MAX_ENTRIES) break;
      this.entries.delete(key);
    }
  }
}
