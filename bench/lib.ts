/**
 * Shared benchmark plumbing: result types, statistics, environment fingerprint.
 *
 * Every scenario runs in a fresh process per sample (see run.ts / worker.ts) so JIT and GC
 * state don't leak between samples, and can be pointed at any checkout's `src/` with `--src`
 * so the same benchmark code measures a base branch and a head branch (see ab.ts).
 */

import { execSync } from "node:child_process";
import os from "node:os";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

export const BENCH_DIR = path.dirname(fileURLToPath(import.meta.url));
export const REPO_ROOT = path.resolve(BENCH_DIR, "..");

export type Better = "higher" | "lower";

export interface Metric {
  value: number;
  unit: string;
  better: Better;
}

/** One sample of one scenario: metric name -> value. */
export type SampleMetrics = Record<string, Metric>;

export interface MetricSummary {
  unit: string;
  better: Better;
  samples: number[];
  median: number;
  min: number;
  max: number;
  mean: number;
  /** relative median absolute deviation, a robust noise estimate (0.02 = ±2%) */
  rmad: number;
}

export interface ScenarioResult {
  scenario: string;
  needsPg: boolean;
  skipped?: string;
  metrics: Record<string, MetricSummary>;
}

export interface BenchReport {
  version: 1;
  createdAt: string;
  label: string;
  env: EnvFingerprint;
  options: { samples: number; quick: boolean; src: string };
  results: ScenarioResult[];
}

export interface EnvFingerprint {
  runtime: string;
  runtimeVersion: string;
  platform: string;
  arch: string;
  cpuModel: string;
  cpus: number;
  totalMemMb: number;
  hostname: string;
  gitSha: string | null;
  gitDirty: boolean | null;
  postgres: string | null;
}

export function median(xs: number[]): number {
  const s = [...xs].sort((a, b) => a - b);
  const m = s.length >> 1;
  return s.length % 2 ? s[m]! : (s[m - 1]! + s[m]!) / 2;
}

export function percentile(xs: number[], p: number): number {
  if (xs.length === 0) return NaN;
  const s = [...xs].sort((a, b) => a - b);
  const idx = Math.min(s.length - 1, Math.max(0, Math.ceil((p / 100) * s.length) - 1));
  return s[idx]!;
}

export function summarize(samples: Metric[]): MetricSummary {
  const values = samples.map((m) => m.value);
  const med = median(values);
  const mad = median(values.map((v) => Math.abs(v - med)));
  return {
    unit: samples[0]!.unit,
    better: samples[0]!.better,
    samples: values,
    median: med,
    min: Math.min(...values),
    max: Math.max(...values),
    mean: values.reduce((a, b) => a + b, 0) / values.length,
    rmad: med === 0 ? 0 : mad / Math.abs(med),
  };
}

function tryExec(cmd: string, cwd: string): string | null {
  try {
    return execSync(cmd, { cwd, stdio: ["ignore", "pipe", "ignore"] }).toString().trim();
  } catch {
    return null;
  }
}

export function envFingerprint(srcDir: string, postgres: string | null): EnvFingerprint {
  const cpus = os.cpus();
  const isBun = typeof (globalThis as { Bun?: unknown }).Bun !== "undefined";
  return {
    runtime: isBun ? "bun" : "node",
    runtimeVersion: isBun ? String((globalThis as { Bun?: { version: string } }).Bun?.version) : process.version,
    platform: process.platform,
    arch: process.arch,
    cpuModel: cpus[0]?.model ?? "unknown",
    cpus: cpus.length,
    totalMemMb: Math.round(os.totalmem() / 1024 / 1024),
    hostname: os.hostname(),
    gitSha: tryExec("git rev-parse --short HEAD", srcDir),
    gitDirty: (() => {
      const s = tryExec("git status --porcelain -- src", srcDir);
      return s === null ? null : s.length > 0;
    })(),
    postgres,
  };
}

/** Loads slipstream-ts from a checkout's src/ directory (default: this repo). */
export async function loadElectric(srcDir: string): Promise<typeof import("../src/index.ts")> {
  return import(pathToFileURL(path.join(srcDir, "index.ts")).href);
}

export function fmt(n: number): string {
  if (!Number.isFinite(n)) return String(n);
  const abs = Math.abs(n);
  if (abs >= 1e6) return `${(n / 1e6).toFixed(2)}M`;
  if (abs >= 1e4) return `${(n / 1e3).toFixed(1)}k`;
  if (abs >= 100) return n.toFixed(0);
  if (abs >= 1) return n.toFixed(2);
  return n.toPrecision(3);
}

export function markdownTable(report: BenchReport): string {
  const lines = [
    `**${report.label}** · ${report.env.runtime} ${report.env.runtimeVersion} · ${report.env.cpuModel} ×${report.env.cpus} · ${report.env.totalMemMb} MB · git ${report.env.gitSha ?? "?"}${report.env.gitDirty ? "+dirty" : ""} · ${report.options.samples} samples`,
    "",
    "| scenario | metric | median | ± noise | min | max |",
    "| --- | --- | ---: | ---: | ---: | ---: |",
  ];
  for (const r of report.results) {
    if (r.skipped) {
      lines.push(`| ${r.scenario} | _skipped: ${r.skipped}_ | | | | |`);
      continue;
    }
    for (const [name, m] of Object.entries(r.metrics)) {
      lines.push(
        `| ${r.scenario} | ${name} (${m.unit}, ${m.better === "higher" ? "↑" : "↓"}) | ${fmt(m.median)} | ${(m.rmad * 100).toFixed(1)}% | ${fmt(m.min)} | ${fmt(m.max)} |`
      );
    }
  }
  return lines.join("\n");
}
