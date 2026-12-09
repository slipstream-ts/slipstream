/** Runs one scenario sample in a fresh child process (see worker.ts). */

import { spawn } from "node:child_process";
import path from "node:path";
import { BENCH_DIR, type SampleMetrics } from "./lib.ts";

export async function runSample(name: string, src: string, isQuick: boolean): Promise<SampleMetrics> {
  const workerArgs = ["--expose-gc", path.join(BENCH_DIR, "worker.ts"), name, src];
  if (isQuick) workerArgs.push("--quick");
  // Bun doesn't take --expose-gc; it exposes Bun.gc instead.
  const isBun = typeof (globalThis as { Bun?: unknown }).Bun !== "undefined";
  const child = spawn(process.execPath, isBun ? workerArgs.slice(1) : workerArgs, {
    stdio: ["ignore", "pipe", "inherit"],
  });
  let out = "";
  child.stdout.on("data", (d) => (out += d));
  const code: number = await new Promise((r) => child.on("exit", (c) => r(c ?? 1)));
  const line = out.split("\n").find((l) => l.startsWith("@@BENCH@@"));
  if (code !== 0 || !line) throw new Error(`scenario ${name} failed (exit ${code})`);
  return JSON.parse(line.slice("@@BENCH@@".length)) as SampleMetrics;
}

