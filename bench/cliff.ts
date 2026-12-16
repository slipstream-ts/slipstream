/**
 * Automated "Find-the-Cliff" capacity ceiling runner (`bench/cliff.ts`).
 *
 * Ramps one load axis step-by-step until an SLO breaks (sync p99, Postgres WAL lag growth,
 * RSS cap, anomalies, or non-convergence) and emits a single scalar hill-climb ceiling:
 *
 *   npm run bench:cliff -- --axis write                     # max sustainable tx/s & rows/s
 *   npm run bench:cliff -- --axis shapes --max-rss-mb 420   # max active shapes in 512MB box
 *   npm run bench:cliff -- --axis clients --transport sse   # max concurrent live clients
 *   npm run bench:cliff -- --axis write --target-url http://127.0.0.1:3002 --label elixir
 *
 * Designed for autonomous hill-climbing and head-to-head parity comparisons against
 * upstream Elixir Electric (`bench/parity.ts`).
 */

import { mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { parseHeaderList, type SloThresholds, type TransportMode } from "./eval-lib.ts";
import { REPO_ROOT, envFingerprint } from "./lib.ts";
import { runLoad, type LoadReport } from "./load.ts";
import { closePg, pgVersion } from "./pg-support.ts";

export type CliffAxis = "write" | "shapes" | "clients";

export interface CliffOptions {
  axis: CliffAxis;
  steps: number[];
  stepDurationS: number;
  baseShapes: number;
  baseClients: number;
  baseRate: number;
  rowsPerTx: number;
  seedRows: number;
  transport: TransportMode;
  whereMode?: "eq" | "range";
  srcDir?: string;
  targetUrl?: string;
  slotName?: string;
  headers?: Record<string, string>;
  label?: string;
  slo: SloThresholds;
  /** Save detailed measurements and apply optional suite-specific checks before advancing. */
  checkStep?: (report: LoadReport) => string[];
  quiet?: boolean;
  skipCleanupClosePg?: boolean;
}

export interface CliffStepResult {
  stepValue: number;
  passed: boolean;
  sloFailures: string[];
  achievedTxPerSec: number;
  achievedRowsPerSec: number;
  initialSyncMs: number;
  syncP50Ms: number;
  syncP99Ms: number;
  e2eP99Ms: number;
  walLagPeakMb: number;
  walLagGrowthMbPerMin: number;
  rssPeakMb: number;
  anonRssEndMb: number;
  kbPerUnit: number;
  anomalies: LoadReport["results"]["anomalies"];
}

export interface CliffReport {
  version: 1;
  createdAt: string;
  label: string;
  axis: CliffAxis;
  unit: string;
  transport: TransportMode;
  targetUrl: string | null;
  slo: SloThresholds;
  maxPassingStep: number;
  firstFailingStep: number | null;
  steps: CliffStepResult[];
}

export const DEFAULT_STEPS: Record<CliffAxis, number[]> = {
  write: [50, 100, 200, 400, 800, 1600],
  shapes: [500, 1000, 2500, 5000, 10000, 25000],
  clients: [250, 500, 1000, 2500, 5000, 10000],
};

const AXIS_UNIT: Record<CliffAxis, string> = {
  write: "tx/s",
  shapes: "shapes",
  clients: "clients",
};

export async function runCliff(opts: CliffOptions): Promise<CliffReport> {
  const results: CliffStepResult[] = [];
  let maxPassingStep = 0;
  let firstFailingStep: number | null = null;

  const log = (msg: string) => {
    if (!opts.quiet) console.error(`[cliff:${opts.axis}] ${msg}`);
  };

  try {
    for (const stepVal of opts.steps) {
      const shapes = opts.axis === "shapes" ? stepVal : opts.baseShapes;
      const clients =
        opts.axis === "clients"
          ? stepVal
          : opts.axis === "shapes"
            ? Math.min(stepVal, opts.baseClients)
            : opts.baseClients;
      const rate = opts.axis === "write" ? stepVal : opts.baseRate;
      const seedRows = Math.max(opts.seedRows, shapes * 2);

      log(
        `running step ${stepVal} ${AXIS_UNIT[opts.axis]} (shapes=${shapes} clients=${clients} rate=${rate} transport=${opts.transport} duration=${opts.stepDurationS}s)`
      );

      let loadReport: LoadReport;
      try {
        loadReport = await runLoad({
          shapes,
          clients,
          rate,
          rowsPerTx: opts.rowsPerTx,
          seedRows,
          durationS: opts.stepDurationS,
          transport: opts.transport,
          whereMode: opts.whereMode,
          srcDir: opts.srcDir,
          targetUrl: opts.targetUrl,
          slotName: opts.slotName,
          headers: opts.headers,
          label: `${opts.label ?? "local"}:${opts.axis}=${stepVal}`,
          slo: opts.slo,
          quiet: true,
          skipCleanupClosePg: true,
        });
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        results.push({
          stepValue: stepVal,
          passed: false,
          sloFailures: [`step crashed: ${msg}`],
          achievedTxPerSec: 0,
          achievedRowsPerSec: 0,
          initialSyncMs: NaN,
          syncP50Ms: NaN,
          syncP99Ms: NaN,
          e2eP99Ms: NaN,
          walLagPeakMb: NaN,
          walLagGrowthMbPerMin: NaN,
          rssPeakMb: NaN,
          anonRssEndMb: NaN,
          kbPerUnit: NaN,
          anomalies: {
            duplicateInserts: 0,
            orphanChanges: 0,
            mustRefetch: 0,
            silentHandleChanges: 0,
            networkErrors: 1,
            httpErrors: {},
          },
        });
        firstFailingStep = stepVal;
        log(`FAIL (crash) at ${stepVal} ${AXIS_UNIT[opts.axis]}: ${msg}`);
        break;
      }

      const r = loadReport.results;
      const sloFailures = [...r.sloFailures, ...(opts.checkStep?.(loadReport) ?? [])];
      const passed = sloFailures.length === 0;
      const memRefMb = Number.isFinite(r.rssMb.anonEnd) ? r.rssMb.anonEnd : r.rssMb.peak;
      const kbPerUnit =
        opts.axis === "shapes" || opts.axis === "clients"
          ? (memRefMb * 1024) / Math.max(1, stepVal)
          : NaN;

      results.push({
        stepValue: stepVal,
        passed,
        sloFailures,
        achievedTxPerSec: r.achievedTxPerSec,
        achievedRowsPerSec: r.achievedRowsPerSec,
        initialSyncMs: r.initialSyncMs,
        syncP50Ms: r.latencyMs.p50,
        syncP99Ms: r.latencyMs.p99,
        e2eP99Ms: r.e2eScheduledLatencyMs.p99,
        walLagPeakMb: r.walLagMb.peak,
        walLagGrowthMbPerMin: r.walLagMb.growthMbPerMinSecondHalf,
        rssPeakMb: r.rssMb.peak,
        anonRssEndMb: r.rssMb.anonEnd,
        kbPerUnit,
        anomalies: r.anomalies,
      });

      if (passed) {
        maxPassingStep = stepVal;
        log(
          `PASS ${stepVal} ${AXIS_UNIT[opts.axis]} — syncP99=${r.latencyMs.p99.toFixed(0)}ms walPeak=${Number.isFinite(r.walLagMb.peak) ? r.walLagMb.peak.toFixed(1) : "n/a"}MB rssPeak=${Number.isFinite(r.rssMb.peak) ? r.rssMb.peak.toFixed(0) : "n/a"}MB`
        );
      } else {
        firstFailingStep = stepVal;
        log(`CLIFF HIT at ${stepVal} ${AXIS_UNIT[opts.axis]}: ${sloFailures.join("; ")}`);
        break;
      }
    }
  } finally {
    if (!opts.skipCleanupClosePg) {
      await closePg().catch(() => {});
    }
  }

  return {
    version: 1,
    createdAt: new Date().toISOString(),
    label: opts.label ?? (opts.targetUrl ? `remote(${opts.targetUrl})` : "local"),
    axis: opts.axis,
    unit: AXIS_UNIT[opts.axis],
    transport: opts.transport,
    targetUrl: opts.targetUrl ?? null,
    slo: opts.slo,
    maxPassingStep,
    firstFailingStep,
    steps: results,
  };
}

export function formatCliffMarkdown(report: CliffReport): string {
  const f = (n: number, d = 0) => (Number.isFinite(n) ? n.toFixed(d) : "n/a");
  const lines = [
    `## Cliff Eval (${report.label}) — axis=\`${report.axis}\` (${report.transport})`,
    "",
    `**Highest passing step:** \`${report.maxPassingStep} ${report.unit}\`` +
      (report.firstFailingStep !== null ? ` (cliff hit at \`${report.firstFailingStep} ${report.unit}\`)` : " (passed all configured steps)"),
    "",
    `| step (${report.unit}) | status | tx/s | init sync | sync p50 | sync p99 | WAL peak | RSS peak | failure reason |`,
    `| ---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |`,
  ];
  for (const s of report.steps) {
    lines.push(
      `| ${s.stepValue} | ${s.passed ? "PASS" : "FAIL"} | ${f(s.achievedTxPerSec, 1)} | ${f(s.initialSyncMs)} ms | ${f(s.syncP50Ms)} ms | ${f(s.syncP99Ms)} ms | ${f(s.walLagPeakMb, 1)} MB | ${f(s.rssPeakMb)} MB | ${s.sloFailures.join("; ") || "-"} |`
    );
  }
  return lines.join("\n");
}

async function main(): Promise<void> {
  const { values: a } = parseArgs({
    options: {
      axis: { type: "string", default: "write" },
      steps: { type: "string" },
      "step-duration": { type: "string", default: "30" },
      shapes: { type: "string", default: "500" },
      clients: { type: "string", default: "500" },
      rate: { type: "string", default: "50" },
      "rows-per-tx": { type: "string", default: "3" },
      "seed-rows": { type: "string", default: "10000" },
      transport: { type: "string", default: "h1" },
      "where-mode": { type: "string", default: "eq" },
      src: { type: "string" },
      "target-url": { type: "string" },
      slot: { type: "string" },
      header: { type: "string", multiple: true },
      label: { type: "string" },
      out: { type: "string" },
      "max-p99-ms": { type: "string", default: "500" },
      "max-wal-lag-mb": { type: "string", default: "64" },
      "max-wal-lag-growth-mb-per-min": { type: "string", default: "5" },
      "max-rss-mb": { type: "string", default: "420" },
      "min-rate-ratio": { type: "string", default: "0.8" },
    },
  });

  const axis = a.axis as CliffAxis;
  if (axis !== "write" && axis !== "shapes" && axis !== "clients") {
    throw new Error(`Invalid --axis "${a.axis}" (expected write, shapes, or clients)`);
  }
  const transport = a.transport as TransportMode;
  if (transport !== "h1" && transport !== "h2" && transport !== "sse") {
    throw new Error(`Invalid --transport "${a.transport}" (expected h1, h2, or sse)`);
  }

  const pgv = await pgVersion();
  if (!pgv) throw new Error("bench/cliff.ts needs Postgres (DATABASE_URL / npm run test:setup)");

  const steps = a.steps
    ? a.steps.split(",").map((s) => Number(s.trim())).filter((n) => Number.isFinite(n) && n > 0)
    : DEFAULT_STEPS[axis];

  const report = await runCliff({
    axis,
    steps,
    stepDurationS: Number(a["step-duration"]),
    baseShapes: Number(a.shapes),
    baseClients: Number(a.clients),
    baseRate: Number(a.rate),
    rowsPerTx: Number(a["rows-per-tx"]),
    seedRows: Number(a["seed-rows"]),
    transport,
    whereMode: a["where-mode"] === "range" ? "range" : "eq",
    srcDir: a.src,
    targetUrl: a["target-url"],
    slotName: a.slot,
    headers: parseHeaderList(a.header),
    label: a.label,
    slo: {
      maxP99Ms: Number(a["max-p99-ms"]),
      maxWalLagMb: Number(a["max-wal-lag-mb"]),
      maxWalLagGrowthMbPerMin: Number(a["max-wal-lag-growth-mb-per-min"]),
      maxRssMb: a["target-url"] ? undefined : Number(a["max-rss-mb"]),
      minAchievedRateRatio: Number(a["min-rate-ratio"]),
    },
  });

  console.log(formatCliffMarkdown(report));
  if (a.out) {
    const full = {
      ...report,
      env: envFingerprint(path.resolve(a.src ?? path.join(REPO_ROOT, "src")), pgv),
    };
    mkdirSync(path.dirname(path.resolve(a.out)), { recursive: true });
    writeFileSync(a.out, JSON.stringify(full, null, 2));
  }
}

const isEntrypoint =
  process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isEntrypoint) {
  void main();
}
