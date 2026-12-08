/**
 * Compare two benchmark reports.
 *
 *   node bench/compare.ts base.json head.json [--threshold 0.05] [--fail-on-regression] [--md out.md]
 *
 * A metric counts as changed only when the median moved by more than max(threshold, 3 × the
 * combined noise of both runs) and the sample ranges don't overlap. That keeps a noisy shared
 * runner from flagging random jitter while still catching real regressions.
 */

import { readFileSync, writeFileSync } from "node:fs";
import { parseArgs } from "node:util";
import { fmt, type BenchReport, type MetricSummary } from "./lib.ts";

const { values: args, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    threshold: { type: "string", default: "0.05" },
    "fail-on-regression": { type: "boolean", default: false },
    md: { type: "string" },
  },
});

if (positionals.length !== 2) {
  console.error("usage: compare.ts <base.json> <head.json> [--threshold 0.05] [--fail-on-regression] [--md out.md]");
  process.exit(2);
}

const base = JSON.parse(readFileSync(positionals[0]!, "utf8")) as BenchReport;
const head = JSON.parse(readFileSync(positionals[1]!, "utf8")) as BenchReport;
const threshold = Number(args.threshold);

export type Verdict = "improved" | "regressed" | "same" | "new" | "gone";

export function judge(b: MetricSummary | undefined, h: MetricSummary | undefined, thr: number): { verdict: Verdict; delta: number } {
  if (!b && h) return { verdict: "new", delta: NaN };
  if (b && !h) return { verdict: "gone", delta: NaN };
  const bm = b!.median;
  const hm = h!.median;
  // From a zero baseline any change is unbounded (e.g. 0ms -> 10ms latency), not "+0%".
  const delta = bm === 0 ? (hm === 0 ? 0 : Math.sign(hm) * Infinity) : (hm - bm) / Math.abs(bm);
  const noise = 3 * Math.hypot(b!.rmad, h!.rmad);
  const overlap = h!.min <= b!.max && b!.min <= h!.max;
  if (Math.abs(delta) <= Math.max(thr, noise) || overlap) return { verdict: "same", delta };
  const better = h!.better === "higher" ? delta > 0 : delta < 0;
  return { verdict: better ? "improved" : "regressed", delta };
}

const icon: Record<Verdict, string> = { improved: "🟢", regressed: "🔴", same: "⚪", new: "🆕", gone: "➖" };

const envWarn: string[] = [];
for (const k of ["runtime", "runtimeVersion", "cpuModel", "cpus", "hostname"] as const) {
  if (base.env[k] !== head.env[k]) envWarn.push(`${k}: ${base.env[k]} → ${head.env[k]}`);
}

const lines: string[] = [
  `### Benchmark: ${base.label} (${base.env.gitSha ?? "?"}) → ${head.label} (${head.env.gitSha ?? "?"})`,
  "",
  envWarn.length
    ? `> ⚠️ Different environments, numbers are not directly comparable: ${envWarn.join("; ")}`
    : `> Same machine: ${head.env.cpuModel} ×${head.env.cpus}, ${head.env.runtime} ${head.env.runtimeVersion}. Threshold ${(threshold * 100).toFixed(0)}% or 3× noise.`,
  "",
  "| | scenario | metric | base | head | Δ |",
  "| --- | --- | --- | ---: | ---: | ---: |",
];

let regressions = 0;
const scenarios = new Set([...base.results.map((r) => r.scenario), ...head.results.map((r) => r.scenario)]);
for (const sc of scenarios) {
  const br = base.results.find((r) => r.scenario === sc);
  const hr = head.results.find((r) => r.scenario === sc);
  if (br?.skipped || hr?.skipped) {
    lines.push(`| ⏭️ | ${sc} | skipped (${br?.skipped ?? hr?.skipped}) | | | |`);
    continue;
  }
  const names = new Set([...Object.keys(br?.metrics ?? {}), ...Object.keys(hr?.metrics ?? {})]);
  for (const name of names) {
    const b = br?.metrics[name];
    const h = hr?.metrics[name];
    const { verdict, delta } = judge(b, h, threshold);
    if (verdict === "regressed") regressions++;
    const unit = (h ?? b)!.unit;
    lines.push(
      `| ${icon[verdict]} | ${sc} | ${name} (${unit}) | ${b ? fmt(b.median) : "-"} | ${h ? fmt(h.median) : "-"} | ${Number.isNaN(delta) ? "" : !Number.isFinite(delta) ? (delta > 0 ? "+∞" : "-∞") : `${delta >= 0 ? "+" : ""}${(delta * 100).toFixed(1)}%`} |`
    );
  }
}
lines.push("", regressions ? `**${regressions} regression(s).**` : "No regressions beyond noise.");

const md = lines.join("\n");
console.log(md);
if (args.md) writeFileSync(args.md, md + "\n");
if (args["fail-on-regression"] && regressions > 0) process.exit(1);
