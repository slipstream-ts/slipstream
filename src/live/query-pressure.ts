import { statfsSync } from "node:fs";
import type { Pressure } from "./memory-pressure.ts";

const MiB = 1024 * 1024;
function pressure(free: number, reserve: number, stop = reserve / 2): Pressure {
  return free <= stop ? "critical" : free <= reserve ? "high" : "normal";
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
