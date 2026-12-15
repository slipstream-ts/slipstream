import { randomUUID } from "node:crypto";
import type { PgSnapshot } from "../types.ts";
import { formatPgSnapshotWire } from "../pg/xid.ts";

export type ReadProgress = () => { id: string; json: string } | undefined;
type Sample = { pgSnapshot: PgSnapshot; lsn: bigint };

// A snapshot describes visibility, not commit order. Never expose it before
// replication has applied the WAL through the position sampled after it.
export function transactionProgress(
  sample: () => Promise<Sample>,
  applied: () => bigint,
  requestPosition: () => void
): ReadProgress {
  let pending: Sample | undefined;
  let reading = false;
  let nextRead = 0;
  let current: ReturnType<ReadProgress>;
  return () => {
    if (pending && applied() >= pending.lsn) {
      const json = JSON.stringify({ headers: { control: "snapshot-end", ...formatPgSnapshotWire(pending.pgSnapshot) } });
      if (current?.json !== json) current = { id: randomUUID(), json };
      pending = undefined;
    }
    // One outstanding sample across both routes, regardless of subscriber count.
    if (!pending && !reading && Date.now() >= nextRead) {
      reading = true;
      nextRead = Date.now() + 1500;
      void sample().then(result => {
        pending = result;
        // A write with no published rows may otherwise wait for a 10s keepalive.
        if (applied() < result.lsn) requestPosition();
      }).catch(() => { /* No evidence on failure. A later poll can retry. */ })
        .finally(() => { reading = false; });
    }
    return current;
  };
}
