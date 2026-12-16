/**
 * Shared O(1) equality-partitioned WAL routing index (`col -> valKey -> Set<T>`)
 * with highest-selectivity column picking, used by both `ShapeManager` and `LiveQueryManager`.
 */

export interface IndexedEqualityEntry {
  readonly col: string;
  readonly val: string;
}

/**
 * Picks the equality predicate `(col, val)` with the smallest existing value bucket
 * (and highest distinct-value cardinality as tiebreaker) and registers `item` under it.
 */
export function registerEqualityRoute<T>(
  equalityIndex: Map<string, Map<string, Set<T>>>,
  candidates: Iterable<readonly [string, string]>,
  item: T
): IndexedEqualityEntry | null {
  let bestCol = "";
  let bestVal = "";
  let bestValBucketSize = Number.POSITIVE_INFINITY;
  let bestColDistinct = -1;
  let found = false;

  for (const [col, val] of candidates) {
    found = true;
    const cb = equalityIndex.get(col);
    const vbSize = cb?.get(val)?.size ?? 0;
    const distinct = cb?.size ?? 0;
    if (
      vbSize < bestValBucketSize ||
      (vbSize === bestValBucketSize && distinct > bestColDistinct)
    ) {
      bestCol = col;
      bestVal = val;
      bestValBucketSize = vbSize;
      bestColDistinct = distinct;
    }
  }

  if (!found) return null;

  let colBucket = equalityIndex.get(bestCol);
  if (!colBucket) {
    colBucket = new Map();
    equalityIndex.set(bestCol, colBucket);
  }
  let set = colBucket.get(bestVal);
  if (!set) {
    set = new Set();
    colBucket.set(bestVal, set);
  }
  set.add(item);
  return { col: bestCol, val: bestVal };
}

/**
 * Removes `item` from its registered `(col, val)` bucket and prunes empty maps/sets.
 */
export function unregisterEqualityRoute<T>(
  equalityIndex: Map<string, Map<string, Set<T>>>,
  entry: IndexedEqualityEntry,
  item: T
): void {
  const colBucket = equalityIndex.get(entry.col);
  if (!colBucket) return;
  const set = colBucket.get(entry.val);
  if (set) {
    set.delete(item);
    if (set.size === 0) colBucket.delete(entry.val);
  }
  if (colBucket.size === 0) equalityIndex.delete(entry.col);
}
