import { setTimeout as sleep } from "node:timers/promises";
import { isVisibleInSnapshot } from "../pg/xid.ts";
import type { SnapshotProvider } from "../types.ts";
import { jsonPlan } from "./sync-protocol.ts";

export type WriteBarrier = (xid: number, signal: AbortSignal) => Promise<boolean>;

// Only requests already waiting when the sample starts may share it. A later
// request's write may have committed after the statement snapshot.
export function createWriteBarrier(
  sample: NonNullable<SnapshotProvider["readProgress"]>,
  applied: () => bigint,
  requestPosition: () => void,
  generation: () => number | undefined
): WriteBarrier {
  let batch: ReturnType<typeof sample> | undefined;
  let lastRequest = -Infinity;
  return async (xid, signal) => {
    const epoch = generation();
    if (epoch === undefined || signal.aborted) return false;
    batch ??= Promise.resolve().then(() => {
      batch = undefined;
      return sample();
    });
    const { lsn, pgSnapshot } = await batch;
    if (!isVisibleInSnapshot(xid, pgSnapshot)) return false;
    while (applied() < lsn) {
      if (generation() !== epoch) return false;
      // Keepalive positions are saved at most once per second. Coalesce
      // requests and retry if the first reply was inside that interval.
      const now = performance.now();
      if (now - lastRequest >= 1000) {
        lastRequest = now;
        requestPosition();
      }
      await sleep(25, undefined, { signal });
    }
    return !signal.aborted && generation() === epoch;
  };
}

// Called only after the normal route has authorized and resolved the view.
// Return its tip, never a global LSN or another subscriber's transaction IDs.
export async function confirmWrite(
  barrier: WriteBarrier | undefined,
  raw: string,
  handle: string | undefined,
  tip: () => string | undefined,
  signal: AbortSignal
) {
  const xid = Number(raw);
  if (!handle || !/^\d+$/.test(raw) || xid < 1 || xid > 0xffffffff) {
    return jsonPlan({ message: "Expected a handle and a 32-bit transaction ID" }, 400, false);
  }
  if (!barrier) return jsonPlan({ message: "Confirmation unavailable" }, 503, false);
  const deadline = AbortSignal.any([signal, AbortSignal.timeout(10_000)]);
  try {
    if (await barrier(xid, deadline)) {
      const offset = tip();
      if (offset && !deadline.aborted) return jsonPlan({ handle, offset, txid: xid }, 200, false);
    }
  } catch {
    // A lost connection or a stalled replica provides no evidence.
  }
  return jsonPlan({ message: "Write not confirmed" }, 503, false);
}
