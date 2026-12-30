/**
 * Shared O(1) equality-partitioned WAL routing index (`col -> valKey -> Set<T>`)
 * with highest-selectivity column picking, used by both `ShapeManager` and `LiveQueryManager`.
 */

export interface IndexedEqualityEntry {
  readonly col: string;
  /** Every value under which the item is registered. */
  readonly vals: readonly string[];
}

/**
 * Picks the equality predicate `(col, vals)` with the smallest existing value buckets
 * (and highest distinct-value cardinality as tiebreaker) and registers `item` under it.
 */
export function registerEqualityRoute<T>(
  equalityIndex: Map<string, Map<string, Set<T>>>,
  candidates: Iterable<readonly [string, readonly string[]]>,
  item: T
): IndexedEqualityEntry | null {
  let best: IndexedEqualityEntry | null = null;
  let bestBucketSize = Number.POSITIVE_INFINITY;
  let bestColDistinct = -1;

  for (const [col, vals] of candidates) {
    const cb = equalityIndex.get(col);
    let size = 0;
    for (const val of vals) size += cb?.get(val)?.size ?? 0;
    const distinct = cb?.size ?? 0;
    if (size < bestBucketSize || (size === bestBucketSize && distinct > bestColDistinct)) {
      best = { col, vals };
      bestBucketSize = size;
      bestColDistinct = distinct;
    }
  }

  if (!best) return null;

  let colBucket = equalityIndex.get(best.col);
  if (!colBucket) {
    colBucket = new Map();
    equalityIndex.set(best.col, colBucket);
  }
  for (const val of best.vals) {
    let set = colBucket.get(val);
    if (!set) {
      set = new Set();
      colBucket.set(val, set);
    }
    set.add(item);
  }
  return best;
}

/**
 * Removes `item` from its registered `(col, vals)` buckets and prunes empty maps/sets.
 */
export function unregisterEqualityRoute<T>(
  equalityIndex: Map<string, Map<string, Set<T>>>,
  entry: IndexedEqualityEntry,
  item: T
): void {
  const colBucket = equalityIndex.get(entry.col);
  if (!colBucket) return;
  for (const val of entry.vals) {
    const set = colBucket.get(val);
    if (!set) continue;
    set.delete(item);
    if (set.size === 0) colBucket.delete(val);
  }
  if (colBucket.size === 0) equalityIndex.delete(entry.col);
}
