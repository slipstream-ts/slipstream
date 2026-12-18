import { statfsSync } from "node:fs";
import type { Pressure } from "./memory-pressure.ts";

const MiB = 1024 * 1024;
function pressure(free: number, reserve: number, stop = reserve / 2): Pressure {
  return free <= stop ? "critical" : free <= reserve ? "high" : "normal";
}

export function diskPressure(files: readonly string[]): Pressure {
  let level: Pressure = "normal";
  for (const file of files) {
    try {
      const { blocks, bsize, bavail } = statfsSync(file);
      if (!blocks || !bsize) continue;
      const current = pressure(bavail * bsize, Math.min(blocks * bsize * 0.05, 512 * MiB));
      if (current === "critical") return current;
      if (current === "high") level = current;
    } catch {
      // A failed probe is not evidence that it's safe to discard query state.
    }
  }
  return level;
}
