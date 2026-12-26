/**
 * The log position a subset snapshot answer names (`electric-offset`), issue #159.
 *
 * Clients in on-demand sync (`log=changes_only` plus subset requests; TanStack's
 * `on-demand` mode on `@electric-sql/client`) take the offset of every subset answer as
 * their new position in the log, in the order the answers arrive. The rows they hold
 * plus the log after that position must hold every change: a change may arrive twice
 * (clients absorb that), never not at all. Three rules keep it so:
 *
 * 1. The tip is read before the query takes its snapshot. A change that commits after the
 *    snapshot reaches the log after that tip. Read after the query, a commit in between
 *    was in neither the snapshot nor the log after the answer.
 * 2. A request that names a position of its own (a client that already follows the log)
 *    is answered with that position. The client may hold rows of other subsets that it
 *    has only brought up to that position; the tip would move it past their changes.
 *    Changes in that stretch to rows of this snapshot are older than the snapshot and
 *    arrive again in log order, so those rows still end where Postgres is.
 * 3. A request with no position (`offset=now` or `-1`, a client that has not read the log
 *    yet) is answered with the lowest tip of the position-less subset queries on the same
 *    shape that are running or ended in the last `windowMs`. A new client sends several
 *    such requests at once and keeps the offset of whichever answer arrives last; if that
 *    answer's tip were read after another answer's snapshot, the client would skip the
 *    changes to that snapshot's rows in between. Going back is always safe for a client
 *    with no position: it only reads up to `windowMs` more of the log.
 */

import { compareOffsets, parseConcreteOffset, type ShapeLogOffset } from "../offset.ts";

/** How long a position-less query's tip still lowers other answers on its shape. */
export const SUBSET_ANSWER_WINDOW_MS = 10_000;

/** Above this many shapes with entries, expired ones are swept out. */
const SWEEP_ABOVE_SHAPES = 256;
/** A sweep visits every shape, so requests must not each pay for one. */
const SWEEP_INTERVAL_MS = 1_000;

interface ShapeEntries {
  running: Map<number, ShapeLogOffset>;
  /**
   * Ended queries, oldest first, kept as a sliding-window minimum: an entry whose tip is
   * not lower than a later one's can never be the minimum again and is dropped, so the
   * tips rise from front to back and the first entry is the lowest.
   */
  ended: Array<{ tip: ShapeLogOffset; at: number }>;
}

function minOffset(a: ShapeLogOffset, b: ShapeLogOffset): ShapeLogOffset {
  return compareOffsets(a, b) <= 0 ? a : b;
}

export class SubsetAnswerOffsets {
  private readonly byHandle = new Map<string, ShapeEntries>();
  private nextId = 1;
  private sweptAt = -Infinity;
  private readonly windowMs: number;
  private readonly now: () => number;

  constructor(options: { windowMs?: number; now?: () => number } = {}) {
    this.windowMs = options.windowMs ?? SUBSET_ANSWER_WINDOW_MS;
    this.now = options.now ?? Date.now;
  }

  /**
   * Call before the subset query, with the shape's tip read at that moment. Returns the
   * offset to answer with and `end`, which must be called once the query is over
   * (answered or failed).
   */
  begin(
    handle: string,
    requestOffset: string,
    tipBeforeQuery: ShapeLogOffset
  ): { offset: ShapeLogOffset; end: () => void } {
    const concrete =
      requestOffset !== "now" && requestOffset !== "-1" && parseConcreteOffset(requestOffset);
    if (concrete) {
      // Rule 2; a position past the tip is not one this log gave out.
      const offset =
        compareOffsets(requestOffset, tipBeforeQuery) <= 0
          ? (requestOffset as ShapeLogOffset)
          : tipBeforeQuery;
      return { offset, end: () => {} };
    }

    // Rule 3.
    const now = this.now();
    // A clock set back must not stop sweeping until it catches up.
    if (
      this.byHandle.size > SWEEP_ABOVE_SHAPES &&
      Math.abs(now - this.sweptAt) >= SWEEP_INTERVAL_MS
    ) {
      this.sweptAt = now;
      this.sweep(now);
    }
    let entries = this.byHandle.get(handle);
    if (!entries) {
      entries = { running: new Map(), ended: [] };
      this.byHandle.set(handle, entries);
    }
    this.expire(entries, now);
    let offset = tipBeforeQuery;
    for (const tip of entries.running.values()) offset = minOffset(offset, tip);
    if (entries.ended.length > 0) offset = minOffset(offset, entries.ended[0]!.tip);

    const id = this.nextId++;
    entries.running.set(id, tipBeforeQuery);
    let done = false;
    const end = () => {
      if (done) return;
      done = true;
      const current = this.byHandle.get(handle);
      if (!current) return;
      current.running.delete(id);
      const ended = current.ended;
      while (ended.length > 0 && compareOffsets(ended[ended.length - 1]!.tip, tipBeforeQuery) >= 0) {
        ended.pop();
      }
      ended.push({ tip: tipBeforeQuery, at: this.now() });
    };
    return { offset, end };
  }

  /** Number of shapes with entries (tests). */
  get trackedShapes(): number {
    return this.byHandle.size;
  }

  private expire(entries: ShapeEntries, now: number): void {
    const cutoff = now - this.windowMs;
    let keep = 0;
    while (keep < entries.ended.length && entries.ended[keep]!.at < cutoff) keep++;
    if (keep > 0) entries.ended.splice(0, keep);
  }

  private sweep(now: number): void {
    for (const [handle, entries] of this.byHandle) {
      this.expire(entries, now);
      if (entries.running.size === 0 && entries.ended.length === 0) {
        this.byHandle.delete(handle);
      }
    }
  }
}
