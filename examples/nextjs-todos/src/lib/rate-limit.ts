export const MAX_TITLE_LENGTH = 200;
export const MAX_TODOS_PER_LIST = 100;
export const MAX_DELETE_BATCH = 100;

export const WRITE_LIMIT_PER_LIST = { limit: 40, windowMs: 60_000 } as const;
export const WRITE_LIMIT_PER_IP = { limit: 80, windowMs: 60_000 } as const;
export const RESET_LIMIT_PER_LIST = { limit: 5, windowMs: 60_000 } as const;

const MAX_BUCKETS = 10_000;

interface RateBucket {
  timestamps: number[];
}

const buckets = new Map<string, RateBucket>();

function pruneBuckets(now: number, maxWindowMs: number): void {
  for (const [key, bucket] of buckets) {
    const fresh = bucket.timestamps.filter((t) => now - t < maxWindowMs);
    if (fresh.length === 0) {
      buckets.delete(key);
    } else {
      bucket.timestamps = fresh;
    }
    if (buckets.size <= Math.floor(MAX_BUCKETS * 0.8)) {
      return;
    }
  }
  while (buckets.size >= MAX_BUCKETS) {
    const oldestKey = buckets.keys().next().value;
    if (oldestKey === undefined) break;
    buckets.delete(oldestKey);
  }
}

export function checkRateLimit(
  key: string,
  limit: number,
  windowMs: number
): { allowed: boolean; retryAfterSec: number } {
  const now = Date.now();
  let bucket = buckets.get(key);
  if (!bucket) {
    if (buckets.size >= MAX_BUCKETS) {
      pruneBuckets(now, windowMs);
    }
    bucket = { timestamps: [] };
    buckets.set(key, bucket);
  } else {
    // Refresh insertion order for rough LRU eviction
    buckets.delete(key);
    buckets.set(key, bucket);
  }

  const cutoff = now - windowMs;
  while (bucket.timestamps.length > 0 && bucket.timestamps[0]! <= cutoff) {
    bucket.timestamps.shift();
  }

  if (bucket.timestamps.length >= limit) {
    const oldest = bucket.timestamps[0]!;
    const retryAfterSec = Math.max(1, Math.ceil((oldest + windowMs - now) / 1000));
    return { allowed: false, retryAfterSec };
  }

  bucket.timestamps.push(now);
  return { allowed: true, retryAfterSec: 0 };
}

export function resetRateLimiterForTests(): void {
  buckets.clear();
}
