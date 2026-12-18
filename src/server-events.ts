import type { MemorySample, Pressure } from "./live/memory-pressure.ts";

type PressureDetails = {
  previousLevel: Pressure;
  level: Pressure;
  queryCount: number;
  rssBytes: number;
  heapUsedBytes: number;
  memorySource?: MemorySample["source"];
  /** System headroom from the admission sample, when available. */
  availableMemoryBytes?: number;
  availableDiskBytes?: number;
};

type EventData =
  | ({ type: "memory_pressure" } & PressureDetails)
  | ({ type: "disk_pressure" } & PressureDetails)
  | { type: "replication_disconnected" }
  | { type: "replication_reconnected"; downtimeMs: number }
  | { type: "replication_lag"; level: "high" | "normal"; lagBytes: number }
  | { type: "storage_error"; source: "replication" | "request" | "maintenance" }
  | { type: "snapshot_failed"; target: "shape" | "query"; reason: "storage" | "wal_buffer" | "snapshot" };

/** Server notifications are JSON-safe and never include raw errors or SQL. */
export type SlipstreamEvent = EventData & { timestamp: string };
export type EventHook = (event: SlipstreamEvent) => unknown;

const MiB = 1024 * 1024;

export function createEventReporter(hook: EventHook) {
  let pending = 0;
  let disconnectedAt: number | undefined;
  let behind = false;
  let lastStorageError = -Infinity;
  let lastSnapshotFailure = -Infinity;

  // Bound work even when a webhook never settles. Application errors can
  // include webhook credentials, so only log the event type.
  function emit(data: EventData) {
    if (pending >= 8) return;
    pending++;
    const event = { ...data, timestamp: new Date().toISOString() };
    setImmediate(async () => {
      try {
        await hook(event);
      } catch {
        console.warn(`Slipstream onEvent failed for ${event.type}`);
      } finally {
        pending--;
      }
    });
  }

  return {
    pressure(
      type: "memory_pressure" | "disk_pressure",
      previousLevel: Pressure,
      level: Pressure,
      queryCount: number,
      availableDiskBytes?: number,
      sample?: MemorySample
    ) {
      if (previousLevel === level) return;
      const { rss, heapUsed } = process.memoryUsage();
      emit({
        type, previousLevel, level, queryCount, availableDiskBytes,
        rssBytes: rss, heapUsedBytes: heapUsed,
        memorySource: sample?.source, availableMemoryBytes: sample?.availableMemoryBytes,
      });
    },
    disconnected() {
      if (disconnectedAt !== undefined) return;
      disconnectedAt = performance.now();
      emit({ type: "replication_disconnected" });
    },
    reconnected() {
      if (disconnectedAt === undefined) return;
      const downtimeMs = Math.round(performance.now() - disconnectedAt);
      disconnectedAt = undefined;
      emit({ type: "replication_reconnected", downtimeMs });
    },
    lag(lagBytes: number) {
      if (behind ? lagBytes > 16 * MiB : lagBytes < 64 * MiB) return;
      behind = !behind;
      emit({ type: "replication_lag", level: behind ? "high" : "normal", lagBytes });
    },
    storageError(source: "replication" | "request" | "maintenance") {
      const now = performance.now();
      const first = now - lastStorageError >= 10_000;
      lastStorageError = now;
      if (first) emit({ type: "storage_error", source });
    },
    snapshotFailed(target: "shape" | "query", reason: "storage" | "wal_buffer" | "snapshot") {
      const now = performance.now();
      if (now - lastSnapshotFailure < 10_000) return;
      lastSnapshotFailure = now;
      emit({ type: "snapshot_failed", target, reason });
    },
  };
}
