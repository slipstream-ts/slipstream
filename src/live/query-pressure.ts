import { readFileSync, statfsSync } from "node:fs";
import { totalmem } from "node:os";
import { getHeapStatistics } from "node:v8";

const MiB = 1024 * 1024;
export type Pressure = "normal" | "high" | "critical";

function pressure(free: number, reserve: number, stop = reserve / 2): Pressure {
  return free <= stop ? "critical" : free <= reserve ? "high" : "normal";
}

// Bun's heap limit grows with the heap. Only V8 gives us a fixed ceiling.
export function memoryPressure(): Pressure {
  const constrained = process.constrainedMemory?.();
  const limit = Math.min(constrained || Infinity, totalmem());
  const reserve = Math.min(limit * 0.35, 512 * MiB);
  let free = process.availableMemory?.() ?? Infinity;
  // On Darwin Bun reports free pages only, excluding reclaimable cache.
  // Avoid refusing tiny servers just because the OS filled its cache.
  if (process.versions.bun && process.platform === "darwin") {
    free = Math.max(free, limit - process.memoryUsage.rss());
  }
  // libuv subtracts memory.current, which includes reclaimable file cache.
  // Only use stats for our own limit (the mount may show an ancestor).
  if (free <= reserve && constrained && process.platform === "linux") {
    try {
      if (Number(readFileSync("/sys/fs/cgroup/memory.max", "utf8")) === constrained) {
        const stat = readFileSync("/sys/fs/cgroup/memory.stat", "utf8");
        free += Number(/^inactive_file (\d+)$/m.exec(stat)?.[1] ?? 0);
      }
    } catch {
      // cgroup v1 or restricted mount. Keep the runtime's conservative reading.
    }
  }
  const system = pressure(free, reserve, Math.min(limit * 0.25, 384 * MiB));
  if (system === "critical" || process.versions.bun) return system;
  const { heap_size_limit, used_heap_size } = getHeapStatistics();
  const heap = pressure(heap_size_limit - used_heap_size, heap_size_limit * 0.3, heap_size_limit * 0.2);
  return heap === "normal" ? system : heap;
}

export function diskSample(files: readonly string[]): { level: Pressure; availableDiskBytes?: number } {
  let level: Pressure = "normal";
  let availableDiskBytes: number | undefined;
  for (const file of files) {
    try {
      const { blocks, bsize, bavail } = statfsSync(file);
      if (!blocks || !bsize) continue;
      const free = bavail * bsize;
      const current = pressure(free, Math.min(blocks * bsize * 0.05, 512 * MiB));
      if (current === "critical") return { level: current, availableDiskBytes: free };
      if (level === "normal" || current === "high") {
        if (current !== level || free < (availableDiskBytes ?? Infinity)) availableDiskBytes = free;
        level = current;
      }
    } catch {
      // A failed probe is not evidence that it's safe to discard query state.
    }
  }
  return { level, availableDiskBytes };
}

/** A change in resource pressure, including recovery to normal. */
export interface SlipstreamEvent {
  type: "memory_pressure" | "disk_pressure";
  previousLevel: Pressure;
  level: Pressure;
  timestamp: string;
  queryCount: number;
  rssBytes: number;
  heapUsedBytes: number;
  /** Runtime estimate, before adjusting for reclaimable container cache. */
  availableMemoryBytes?: number;
  /** Free bytes on the most constrained SQLite filesystem, when known. */
  availableDiskBytes?: number;
}

export type EventHook = (event: SlipstreamEvent) => unknown;

// Best effort. Bound outstanding calls even if the application never settles
// its promises. Never include application errors (e.g. webhook URLs) in logs.
export function createPressureReporter(hook: EventHook) {
  let pending = 0;
  return (
    type: SlipstreamEvent["type"], previousLevel: Pressure, level: Pressure,
    queryCount: number, availableDiskBytes?: number
  ) => {
    if (previousLevel === level || pending >= 8) return;
    const { rss, heapUsed } = process.memoryUsage();
    const event: SlipstreamEvent = {
      type, previousLevel, level, queryCount,
      timestamp: new Date().toISOString(),
      rssBytes: rss, heapUsedBytes: heapUsed,
      availableMemoryBytes: process.availableMemory?.(),
      availableDiskBytes,
    };
    pending++;
    setImmediate(async () => {
      try {
        await hook(event);
      } catch {
        console.warn(`Slipstream onEvent failed for ${type}`);
      } finally {
        pending--;
      }
    });
  };
}
