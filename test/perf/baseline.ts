/**
 * Stored baselines for the performance gate.
 *
 * `baselines.json` holds, for every metric, the value measured when it was last
 * accepted. A test passes a fresh measurement to `gate()`:
 *
 * - `exact` metrics are counts (statements sent to Postgres). They are the same on
 *   every machine, so any increase fails.
 * - `budget` metrics are CPU time, memory and disk. They fail only when they exceed
 *   the baseline by more than the metric's tolerance.
 *
 * Times are not comparable between machines, so they are first converted to what they
 * would be on the machine that recorded the baselines: `calibrate()` times a fixed piece
 * of work here, and the ratio to the stored reference time scales every `machine: true`
 * metric. A runner half as fast measures twice the milliseconds and reports the same
 * number.
 *
 * `npm run perf:update` rewrites the file. The change shows up in the pull request
 * diff, where a reviewer can see that a cost went up and decide whether it is worth it.
 */

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import type { TestContext } from "node:test";

export type MetricKind = "exact" | "budget";

export interface Baseline {
  value: number;
  unit: string;
  kind: MetricKind;
  /** Budget metrics only: allowed excess over `value`, as a fraction (0.5 = 50%). */
  tolerance?: number;
  /** What the number means, for whoever reads the diff. */
  note?: string;
}

const FILE = path.join(import.meta.dirname, "baselines.json");
const REFERENCE = "_calibration";
/**
 * PERF_UPDATE=1 replaces the stored values with this run's. PERF_UPDATE=min keeps the
 * lower of the stored and the measured value for budget metrics, so that a few passes
 * converge on the least disturbed run.
 */
const UPDATE = process.env.PERF_UPDATE === "1" ? "replace" : process.env.PERF_UPDATE === "min" ? "min" : undefined;
/** PERF_REPORT=<file> appends a Markdown table of every metric (CI job summary). */
const REPORT = process.env.PERF_REPORT;

function load(): Record<string, Baseline> {
  try {
    return JSON.parse(fs.readFileSync(FILE, "utf8")) as Record<string, Baseline>;
  } catch {
    return {};
  }
}

/**
 * Marks a test for a cost that is known to be too high and not fixed yet. It runs on
 * every build and is reported as `todo`; PERF_STRICT=1 turns it into a failure.
 */
export function knownGap(reason: string): { todo?: string } {
  return process.env.PERF_STRICT === "1" ? {} : { todo: reason };
}

/**
 * Fails the test when `ok` is false. With `gap`, a measure that is known to be too high and
 * has an issue, the test is reported as `todo` with that reason instead (a failure again
 * under PERF_STRICT=1). The checks after it in the same test do not run either way.
 */
function check(t: TestContext, ok: boolean, message: string, gap: string | undefined): void {
  if (!ok && gap && process.env.PERF_STRICT !== "1") t.todo(gap);
  assert.ok(ok, message);
}

const measured = new Map<string, Baseline>();
const rows: string[] = [];
let machineFactor = 1;
let calibrationMs: number | undefined;

/** Best of three runs of calibrate.ts: its CPU time, or its time by the clock. */
function calibrationRun(by: "cpu" | "clock" = "cpu"): number {
  let best = Infinity;
  for (let i = 0; i < 3; i++) {
    const run = spawnSync(process.execPath, [path.join(import.meta.dirname, "calibrate.ts")], { encoding: "utf8" });
    if (run.status !== 0) throw new Error(`calibration failed: ${run.stderr}`);
    const { cpuMs, wallMs } = JSON.parse(run.stdout) as { cpuMs: number; wallMs: number };
    best = Math.min(best, by === "cpu" ? cpuMs : Math.max(cpuMs, wallMs));
  }
  return best;
}

/**
 * Times the fixed workload in calibrate.ts on this machine (best of three) and sets the
 * factor that converts local milliseconds into reference-machine milliseconds.
 * Call once in a `before` hook.
 */
export function calibrate(): void {
  if (calibrationMs !== undefined) return;
  calibrationMs = calibrationRun();
  const reference = load()[REFERENCE]?.value;
  machineFactor = reference ? reference / calibrationMs : 1;
}

/**
 * A time that is over its limit is judged once more at the speed the machine has right
 * now. A shared CI runner can be far slower for the length of one test file than it was
 * when the file started (other jobs on the same host). Then the server not only takes
 * longer for the same work, it also does more work: a starved test harness reads later,
 * so the server batches less, and a restart has a longer backlog to replay. So the
 * second look goes by the clock: how long the calibration workload takes now, waiting
 * for a core included. The workload does not depend on the server, so a real regression
 * is over the limit at either speed.
 */
function atCurrentSpeed(t: TestContext, name: string, raw: number, value: number, max: number): number {
  if (value <= max || calibrationMs === undefined) return value;
  const reference = load()[REFERENCE]?.value;
  if (!reference) return value;
  // At most twice as slow as at the start: the server and the harness may still be busy
  // themselves when this runs, and a runner slower than that deserves a failed run.
  const now = Math.min(calibrationRun("clock"), calibrationMs * 2);
  if (now <= calibrationMs) return value;
  const rescaled = roundTo3(raw * (reference / now));
  t.diagnostic(
    `${name}: ${value} is over the limit of ${roundTo3(max)}, but the machine now takes ${roundTo3(now)} ms for the calibration workload (${roundTo3(calibrationMs)} ms of CPU when this file started); at that speed the value is ${rescaled}`
  );
  return rescaled;
}

export interface GateOptions {
  unit: string;
  kind: MetricKind;
  tolerance?: number;
  note?: string;
  /** The value is a time: convert it to reference-machine time before comparing. */
  machine?: boolean;
  /** This measure is known to be over its limit: the issue that tracks it. See `check`. */
  gap?: string;
}

/** Compares a measurement with its stored baseline; fails the test when it got worse. */
export function gate(t: TestContext, name: string, raw: number, opts: GateOptions): void {
  if (opts.machine) assert.ok(calibrationMs !== undefined, "call calibrate() before gating a time");
  let value = opts.kind === "exact" ? raw : roundTo3(opts.machine ? raw * machineFactor : raw);
  const baseline = load()[name];
  const keep = UPDATE === "min" && baseline && opts.kind === "budget" && baseline.value <= value;
  measured.set(name, {
    value: keep ? baseline.value : value,
    unit: opts.unit,
    kind: opts.kind,
    ...(opts.tolerance !== undefined ? { tolerance: opts.tolerance } : {}),
    ...(opts.note ? { note: opts.note } : {}),
  });
  const max = baseline ? (opts.kind === "exact" ? baseline.value : baseline.value * (1 + (opts.tolerance ?? 0.5))) : undefined;
  if (opts.machine && opts.kind === "budget" && max !== undefined && !UPDATE) value = atCurrentSpeed(t, name, raw, value, max);
  const verdict = !baseline ? "new" : value > max! ? "worse" : opts.kind === "exact" && value < baseline.value ? "better" : "ok";
  rows.push(`| \`${name}\` | ${value} ${opts.unit} | ${baseline ? baseline.value : "none"} | ${max === undefined ? "" : roundTo3(max)} | ${verdict} |`);
  t.diagnostic(`${name} = ${value} ${opts.unit}${baseline ? ` (baseline ${baseline.value}, limit ${roundTo3(max!)})` : " (no baseline)"}`);
  if (UPDATE) return;
  assert.ok(baseline, `no baseline for ${name} (measured ${value} ${opts.unit}); run \`npm run perf:update\` and commit test/perf/baselines.json`);
  if (verdict === "better") {
    t.diagnostic(`${name} improved from ${baseline.value} to ${value}; lock it in with \`npm run perf:update\``);
  }
  check(
    t,
    value <= max!,
    opts.kind === "exact"
      ? `${name} went from ${baseline.value} to ${value} ${opts.unit}. If that is intended, run \`npm run perf:update\` and commit the new baseline.`
      : `${name} is ${value} ${opts.unit}, more than ${Math.round((opts.tolerance ?? 0.5) * 100)}% over its baseline of ${baseline.value}. If that is intended, run \`npm run perf:update\` and commit the new baseline.`,
    opts.gap
  );
}

/** Fails when a value exceeds a fixed limit that does not depend on a stored baseline. */
export function limit(
  t: TestContext,
  name: string,
  raw: number,
  max: number,
  unit: string,
  /**
   * `recheck`: when over the limit, look again at the speed the machine has now (see
   * `atCurrentSpeed`). For CPU times and for how long a whole piece of work takes; not
   * for the longest wait of a single request, which is what a stall limit is about.
   */
  opts: { machine?: boolean; recheck?: boolean; gap?: string } = {}
): void {
  if (opts.machine) assert.ok(calibrationMs !== undefined, "call calibrate() before limiting a time");
  let value = roundTo3(opts.machine ? raw * machineFactor : raw);
  if (opts.machine && opts.recheck) value = atCurrentSpeed(t, name, raw, value, max);
  rows.push(`| \`${name}\` | ${value} ${unit} | | ${max} | ${value <= max ? "ok" : "worse"} |`);
  t.diagnostic(`${name} = ${value} ${unit} (limit ${max})`);
  check(t, value <= max, `${name} is ${value} ${unit}, over the limit of ${max}`, opts.gap);
}

/**
 * Whether a time would fail `gate(..., { kind: "budget", tolerance, machine: true })`, before
 * any re-check. For a test that measures again when a busy runner disturbed its first run.
 */
export function overBudget(name: string, raw: number, tolerance = 0.5): boolean {
  const baseline = load()[name];
  return baseline !== undefined && !UPDATE && roundTo3(raw * machineFactor) > baseline.value * (1 + tolerance);
}

/** Whether a time would be over a `limit(..., { machine: true })` of `max`, before any re-check. */
export function overLimit(raw: number, max: number): boolean {
  return roundTo3(raw * machineFactor) > max;
}

function roundTo3(value: number): number {
  if (value === 0 || !Number.isFinite(value)) return value;
  const digits = Math.max(0, 2 - Math.floor(Math.log10(Math.abs(value))));
  return Number(value.toFixed(Math.min(digits, 6)));
}

/** Call once per test file, in an `after` hook: writes baselines (update mode) and the report. */
export function flush(): void {
  if (UPDATE && measured.size) {
    const merged = { ...load() };
    for (const [name, baseline] of measured) merged[name] = baseline;
    // The reference is set once. Later updates, on any machine, are scaled to it.
    if (calibrationMs !== undefined && !merged[REFERENCE]) {
      merged[REFERENCE] = {
        value: roundTo3(calibrationMs),
        unit: "ms",
        kind: "budget",
        note: "CPU time of test/perf/calibrate.ts on the machine that recorded these baselines; times below are in that machine's milliseconds",
      };
    }
    const sorted = Object.fromEntries(Object.entries(merged).sort(([a], [b]) => a.localeCompare(b)));
    fs.writeFileSync(FILE, `${JSON.stringify(sorted, null, 2)}\n`);
  }
  if (REPORT && rows.length) {
    const header = `| Metric | Measured | Baseline | Limit | |\n| --- | --- | --- | --- | --- |\n`;
    const note = calibrationMs === undefined ? "" : `\nThis machine runs the calibration workload in ${roundTo3(calibrationMs)} ms; times are scaled by ${roundTo3(machineFactor)}.\n`;
    fs.appendFileSync(REPORT, `${header}${rows.join("\n")}\n${note}\n`);
    // A file with two suites calls this twice: each call reports only its own rows.
    rows.length = 0;
  }
}
