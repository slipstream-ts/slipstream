/**
 * Commits the server has received but queries cannot see yet.
 *
 * Postgres writes and flushes a commit record, then (with synchronous replication)
 * waits for the standby, and only then marks the transaction as finished for
 * snapshots. Logical decoding sends the commit as soon as it is flushed. So for a
 * moment (microseconds normally, a standby round trip with synchronous replication,
 * without limit while the standby is down) the server has already applied a commit
 * that a new `REPEATABLE READ` snapshot still lists as in progress.
 *
 * A shape or live query that takes its first read in that moment would lose the
 * commit: the read does not contain it, and it arrived before the read began, so it
 * is not among the changes buffered during the read either. The same holds for any
 * other query made in reaction to a delivered commit (`queryRows`, subsets).
 *
 * The gate remembers the xid of every commit the server has received until some
 * snapshot shows it as finished. A new snapshot must show all of them as finished;
 * if it does not, the snapshot is taken again after a short wait
 * (`PostgresSnapshotProvider.beginVisibleTableSnapshot`), and the request fails with
 * `CommitNotVisibleError` (HTTP 503, `Retry-After`) when the commit stays invisible
 * past the limit.
 */

import type { PgSnapshot } from "../types.ts";
import { compareXid } from "./xid.ts";

/** Default limit for how long one snapshot waits for replicated commits to become visible. */
export const DEFAULT_COMMIT_VISIBILITY_WAIT_MS = 5_000;

/** The wait used for a while after one snapshot has already waited the whole limit. */
const SHORT_WAIT_MS = 250;

/** Above this many unconfirmed xids the gate asks Postgres for a snapshot to prune them. */
const PROBE_THRESHOLD = 1_024;
const PROBE_MIN_INTERVAL_MS = 1_000;

/**
 * Hard limit on remembered xids (reached only when no snapshot or probe succeeded for
 * that many commits). The oldest half is then replaced by one number, see `floorXid`.
 */
const MAX_TRACKED_XIDS = 65_536;

/**
 * A replicated commit stayed invisible to queries for the whole wait. Postgres is most
 * likely waiting for a synchronous standby that does not answer. Retryable.
 */
export class CommitNotVisibleError extends Error {
  readonly statusCode = 503;

  constructor(message?: string) {
    super(
      message ??
        "A committed transaction has been replicated but is not visible to queries yet " +
          "(Postgres may be waiting for a synchronous standby); retry shortly"
    );
    this.name = "CommitNotVisibleError";
  }
}

/** What a snapshot has to show before it may be used. Plain data: it crosses to worker threads. */
export interface SnapshotVisibilityRequirement {
  /** Xids (32-bit, as replication delivers them) the snapshot must show as finished. */
  mustSeeXids: number[];
  /**
   * When set, the snapshot must also show every xid up to and including this one as
   * finished (`xmin` past it). Stands in for xids the gate had to stop tracking one by one.
   */
  floorXid?: number;
  /** How long to keep retaking the snapshot before giving up. */
  maxWaitMs: number;
}

const low32 = (xid: bigint): number => Number(xid & 0xffffffffn);

/**
 * `isVisibleInSnapshot` for 32-bit xids, without BigInt arithmetic: this runs for every
 * remembered xid on every snapshot. `(a - b) | 0` is the signed distance modulo 2^32,
 * the comparison Postgres itself uses for xids.
 */
export function finishedIn(snapshot: PgSnapshot): {
  (xid: number): boolean;
  /** True when every xid up to and including `xid` is finished. */
  allUpTo(xid: number): boolean;
} {
  const xmin = low32(snapshot.xmin);
  const xmax = low32(snapshot.xmax);
  const inProgress = new Set(snapshot.xipList.map(low32));
  const finished = (xid: number): boolean => {
    if (((xid - xmin) | 0) < 0) return true;
    if (((xid - xmax) | 0) >= 0) return false;
    return !inProgress.has(xid);
  };
  finished.allUpTo = (xid: number): boolean => ((xid - xmin) | 0) < 0;
  return finished;
}

/**
 * Returns the requirement reduced to what `snapshot` does not satisfy, or `undefined`
 * when the snapshot shows everything required as finished.
 */
export function unmetVisibility(
  required: SnapshotVisibilityRequirement,
  snapshot: PgSnapshot
): SnapshotVisibilityRequirement | undefined {
  const finished = finishedIn(snapshot);
  const floorUnmet =
    required.floorXid !== undefined && !finished.allUpTo(required.floorXid);
  let missing: number[] | undefined;
  for (const xid of required.mustSeeXids) {
    if (!finished(xid)) (missing ??= []).push(xid);
  }
  if (!missing && !floorUnmet) return undefined;
  return {
    mustSeeXids: missing ?? [],
    ...(floorUnmet ? { floorXid: required.floorXid } : {}),
    maxWaitMs: required.maxWaitMs,
  };
}

export class CommitVisibilityGate {
  /** Received commits no snapshot has shown as finished yet, oldest first. */
  private readonly unconfirmed = new Set<number>();
  private floorXid: number | undefined;
  private shortWaitUntil = 0;
  private probing = false;
  private lastProbeAt = 0;
  private readonly maxWaitMs: number;

  /**
   * Fetches a current snapshot from Postgres, used only to forget xids when commits
   * arrive for a long time without any snapshot being taken. Set by the provider.
   */
  probe?: () => Promise<PgSnapshot | undefined>;

  constructor(maxWaitMs?: number) {
    this.maxWaitMs =
      maxWaitMs !== undefined && Number.isFinite(maxWaitMs) && maxWaitMs >= 0
        ? maxWaitMs
        : DEFAULT_COMMIT_VISIBILITY_WAIT_MS;
  }

  get unconfirmedCount(): number {
    return this.unconfirmed.size;
  }

  /** Call when the server receives a commit from replication, before anything applies it. */
  noteCommit(xid: number): void {
    if (!(xid > 0)) return;
    this.unconfirmed.add(xid);
    if (this.unconfirmed.size <= PROBE_THRESHOLD) return;
    this.maybeProbe();
    if (this.unconfirmed.size > MAX_TRACKED_XIDS) this.collapseOldest();
  }

  /**
   * What a snapshot taken from now on must show. Read it after the caller has started
   * buffering replicated commits and before Postgres takes the snapshot: commits noted
   * later are in the caller's buffer, commits noted earlier are covered here.
   *
   * `alwaysFullWait` is for reads whose failure costs more than a retry (`queryRows`:
   * a caller that reads rows in reaction to a delivered commit usually has to start a
   * shape over when the read fails), so they never take the shortened wait that follows
   * a timeout (see `noteTimeout`).
   */
  requirement(alwaysFullWait = false): SnapshotVisibilityRequirement | undefined {
    if (this.unconfirmed.size === 0 && this.floorXid === undefined) return undefined;
    return {
      mustSeeXids: [...this.unconfirmed],
      ...(this.floorXid !== undefined ? { floorXid: this.floorXid } : {}),
      maxWaitMs:
        !alwaysFullWait && Date.now() < this.shortWaitUntil
          ? Math.min(this.maxWaitMs, SHORT_WAIT_MS)
          : this.maxWaitMs,
    };
  }

  /** Forgets every xid. Only right when queries are known to see all commits so far. */
  clear(): void {
    this.unconfirmed.clear();
    this.floorXid = undefined;
  }

  /** Forgets every xid `snapshot` shows as finished. A finished transaction stays finished. */
  confirm(snapshot: PgSnapshot): void {
    if (this.unconfirmed.size === 0 && this.floorXid === undefined) return;
    const finished = finishedIn(snapshot);
    for (const xid of this.unconfirmed) {
      if (finished(xid)) this.unconfirmed.delete(xid);
    }
    if (this.floorXid !== undefined && finished.allUpTo(this.floorXid)) {
      this.floorXid = undefined;
    }
  }

  /**
   * A snapshot gave up after waiting `waitedLimitMs` (the `maxWaitMs` of the requirement
   * it was given). When that was the full limit, later snapshots give up after a short
   * wait until the limit has passed once more, so a standby outage does not hold a
   * database connection for the full limit on every request. A short wait that runs out
   * changes nothing, whenever it ends: once the time is up the next snapshot waits the
   * full limit again, so a standby that is merely slow is not refused for good.
   */
  noteTimeout(waitedLimitMs: number): void {
    if (waitedLimitMs < this.maxWaitMs) return;
    this.shortWaitUntil = Date.now() + this.maxWaitMs;
  }

  private maybeProbe(): void {
    const probe = this.probe;
    if (!probe || this.probing) return;
    const now = Date.now();
    if (now - this.lastProbeAt < PROBE_MIN_INTERVAL_MS) return;
    this.probing = true;
    this.lastProbeAt = now;
    probe()
      .then((snapshot) => {
        if (snapshot) this.confirm(snapshot);
      })
      .catch(() => {
        // The next commit past the interval tries again.
      })
      .finally(() => {
        this.probing = false;
      });
  }

  /**
   * Replaces the oldest half of the remembered xids by the newest xid among them.
   * Requiring a snapshot's `xmin` to be past that xid is stricter than requiring each
   * one to be finished (an unrelated long transaction also holds `xmin` back), so this
   * can refuse a snapshot that would have been fine but never accepts a wrong one.
   */
  private collapseOldest(): void {
    let floor = this.floorXid;
    let remaining = this.unconfirmed.size >> 1;
    for (const xid of this.unconfirmed) {
      if (remaining-- <= 0) break;
      if (floor === undefined || compareXid(xid, floor) > 0) floor = xid;
      this.unconfirmed.delete(xid);
    }
    this.floorXid = floor;
  }
}
