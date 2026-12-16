/**
 * How the rest of the server steers the replication loop: a reset that restarts it from a
 * fresh slot (every shape and live query starting over), and its reconnect backoff.
 */

import type { PostgresWireClient } from "./wire.ts";

export const MIN_REPLICATION_BACKOFF_MS = 200;
export const MAX_REPLICATION_BACKOFF_MS = 10_000;
/** A stream up at least this long counts as healthy, and its next failure retries fast. */
export const STABLE_REPLICATION_MS = 10_000;

/**
 * Lets the rest of the server make the replication loop start over from a fresh slot,
 * dropping every shape and live query (clients get 409 and refetch).
 */
export interface ReplicationControl {
  /** Why the next connection must recreate the slot, or null. */
  forceReset: string | null;
  /** The connection the loop is using now, closed to interrupt it. */
  client: PostgresWireClient | null;
  /** Ends the loop's wait between attempts early. */
  wake: (() => void) | null;
  /**
   * A reset was asked for since the current attempt started: the loop retries at once
   * (once). A reset attempt that itself fails waits like any other failure.
   */
  woken: boolean;
  /** Counts reset requests, so an attempt clears only the request it carried out. */
  requests: number;
}

export function newReplicationControl(): ReplicationControl {
  return { forceReset: null, client: null, wake: null, woken: false, requests: 0 };
}

export function requestReplicationReset(control: ReplicationControl, reason: string): void {
  control.forceReset = reason;
  control.woken = true;
  control.requests++;
  const client = control.client;
  if (client) void client.close().catch(() => {});
  control.wake?.();
}

/** `publication "<name>" does not exist`, from pgoutput, for our publication. */
export function isPublicationMissingError(message: string, publicationName: string): boolean {
  const m = /publication "((?:[^"]|"")*)" does not exist/.exec(message);
  return m !== null && m[1]!.replace(/""/g, '"') === publicationName;
}

export function sleepOrWake(ms: number, signal: AbortSignal, control: ReplicationControl): Promise<void> {
  if (signal.aborted || ms <= 0 || control.woken) return Promise.resolve();
  return new Promise((resolve) => {
    const done = () => {
      clearTimeout(timer);
      signal.removeEventListener("abort", done);
      if (control.wake === done) control.wake = null;
      resolve();
    };
    const timer = setTimeout(done, ms);
    if (typeof timer === "object" && "unref" in timer) timer.unref();
    signal.addEventListener("abort", done, { once: true });
    control.wake = done;
  });
}
