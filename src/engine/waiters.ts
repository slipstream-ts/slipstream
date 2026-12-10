/**
 * Shared long-poll / SSE waiter registry and monotonic transaction-offset tracker
 * used by both `ShapeInstance` (`src/engine/shape-instance.ts`) and
 * `LiveQueryInstance` (`src/live/live-query-instance.ts`).
 */

import { compareOffsets, type ShapeLogOffset } from "../offset.ts";

export type WaitResult = "changes" | "timeout" | "invalidated" | "aborted";

interface LiveWaiter {
  afterOffset: string;
  resolve: (result: WaitResult) => void;
}

export class WaiterRegistry {
  private readonly waiters = new Set<LiveWaiter>();

  get size(): number {
    return this.waiters.size;
  }

  waitForChanges(opts: {
    afterOffset: string;
    latestOffset: ShapeLogOffset;
    invalidated: boolean;
    timeoutMs: number;
    signal?: AbortSignal;
    onSettle?: () => void;
  }): Promise<WaitResult> {
    if (opts.invalidated) return Promise.resolve("invalidated");
    if (opts.signal?.aborted) return Promise.resolve("aborted");
    if (
      opts.afterOffset !== "-1" &&
      opts.afterOffset !== "now" &&
      compareOffsets(opts.latestOffset, opts.afterOffset) > 0
    ) {
      return Promise.resolve("changes");
    }

    return new Promise<WaitResult>((resolve) => {
      let settled = false;
      const finish = (result: WaitResult) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        opts.signal?.removeEventListener("abort", onAbort);
        this.waiters.delete(waiter);
        opts.onSettle?.();
        resolve(result);
      };

      const waiter: LiveWaiter = {
        afterOffset:
          opts.afterOffset === "now" ? opts.latestOffset : opts.afterOffset,
        resolve: finish,
      };

      const onAbort = () => finish("aborted");
      const timer = setTimeout(() => finish("timeout"), opts.timeoutMs);
      timer.unref?.();

      opts.signal?.addEventListener("abort", onAbort, { once: true });
      this.waiters.add(waiter);
    });
  }

  notifyChanges(latestOffset: ShapeLogOffset): void {
    for (const w of Array.from(this.waiters)) {
      if (
        w.afterOffset === "-1" ||
        compareOffsets(latestOffset, w.afterOffset) > 0
      ) {
        w.resolve("changes");
      }
    }
  }

  releaseAll(reason: "timeout" | "invalidated"): void {
    for (const w of Array.from(this.waiters)) {
      w.resolve(reason);
    }
    if (reason === "invalidated") {
      this.waiters.clear();
    }
  }
}

/**
 * Ensures synthetic transaction offsets stay strictly monotonic even when a
 * WAL transaction's LSN is <= the last emitted tx offset (e.g. after restarts
 * or synthetic move-in/move-out emissions).
 */
export function computeNextMonotonicTxOffset(
  lsn: bigint,
  lastEmittedTxOffset: bigint
): bigint {
  const base = lsn > 0n ? lsn : lastEmittedTxOffset + 1n;
  return base > lastEmittedTxOffset ? base : lastEmittedTxOffset + 1n;
}
