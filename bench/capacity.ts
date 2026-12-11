import { appendFileSync, mkdirSync, writeFileSync } from "node:fs";
import { runCliff } from "./cliff.ts";
import type { LoadReport } from "./load.ts";

export function evidenceFailures({ config, results, timeline }: LoadReport): string[] {
  const errors = [];
  const { networkErrors, httpErrors } = results.anomalies;
  if (networkErrors || Object.keys(httpErrors).length) errors.push("network or HTTP errors");
  if (results.notConvergedClients) errors.push("final row mismatch");
  if (timeline.length < config.durationS * 0.8 ||
      timeline.some(p => !p.slotActive || !Number.isFinite(p.walLagMb)) ||
      !Number.isFinite(results.walLagMb.growthMbPerMinSecondHalf)) {
    errors.push("incomplete WAL sampling");
  }
  if (timeline.some(p => p.activeSse !== config.clients)) errors.push("missing SSE streams");
  return errors;
}

export function capacitySteps(axis: "clients" | "write", memory: 256 | 512, explore: boolean) {
  if (axis === "write") {
    return explore ? [50, 100, 200, 400, 800, 1600, 2400, 3200] : [50, 100, 200, 400, 800, 1600];
  }
  if (explore) return [100, 250, 500, 1000, 2500, 5000];
  return memory === 512 ? [100, 250, 500, 1000, 2500] : [100, 250, 500];
}

async function main() {
  const axis = process.argv[2];
  if (axis !== "clients" && axis !== "write") throw new Error("Expected clients or write");
  const memory = Number(process.env.CAPACITY_MIB);
  if (memory !== 512 && memory !== 256) throw new Error("Expected CAPACITY_MIB=512 or 256");
  const explore = process.env.EXPLORE === "true";
  const steps = capacitySteps(axis, memory, explore);
  const reports: LoadReport[] = [];
  mkdirSync("bench-results", { recursive: true });
  const save = (name: string, data: unknown) =>
    writeFileSync(`bench-results/${name}.json`, JSON.stringify(data, null, 2));
  const report = await runCliff({
    axis, steps, stepDurationS: 30, baseShapes: 100, baseClients: 200, baseRate: 50,
    rowsPerTx: 3, seedRows: 10000, transport: "sse", whereMode: "eq",
    targetUrl: "http://127.0.0.1:3001", slotName: "electric_ts_slot_parity",
    label: `${memory} MiB / 1 vCPU`,
    slo: { maxP99Ms: 500, maxWalLagMb: 64, maxWalLagGrowthMbPerMin: 1, minAchievedRateRatio: 0.95 },
    checkStep(load) {
      save(`step-${axis === "clients" ? load.config.clients : load.config.rate}`, load);
      reports.push(load);
      return evidenceFailures(load);
    },
  });
  const unit = axis === "clients" ? "SSE subscriptions" : "target tx/s";
  save("capacity", {
    ...report, unit, explore, plannedSteps: steps, memoryMiB: memory, cpus: 1,
    sha: process.env.GITHUB_SHA, run: process.env.GITHUB_RUN_ID, attempt: process.env.GITHUB_RUN_ATTEMPT,
  });
  const lines = [
    `## ${report.label} · ${unit}`,
    "100 tenant equality shapes, 10k seed rows, 3 statements/tx, 30 s per step. Postgres and load generator outside the cap.",
    "",
    `Highest passing step **${report.maxPassingStep || "none"} ${unit}**. First failed step **${report.firstFailingStep ?? "none (all passed)"}**. No hard maximum inferred.`,
    "",
    "| SSE subscriptions | target tx/s | committed tx/s | sync p50 / p99 ms | scheduled p99 ms | converged | WAL peak MiB / slope MiB/min | anomalies | result |",
    "|---:|---:|---:|---:|---:|---|---:|---|---|",
  ];
  for (const [i, step] of report.steps.entries()) {
    const load = reports[i];
    const reason = step.sloFailures.join(", ").replace(/[|\n]/g, " ") || "PASS";
    if (!load) {
      lines.push("", `Step ${step.stepValue} failed to run. ${reason}`);
      continue;
    }
    const { config: c, results: r } = load;
    lines.push(`| ${c.clients} | ${c.rate} | ${step.achievedTxPerSec.toFixed(1)} | ${step.syncP50Ms} / ${step.syncP99Ms} | ${step.e2eP99Ms} | ${r.converged ? "yes" : "no"} | ${step.walLagPeakMb.toFixed(3)} / ${step.walLagGrowthMbPerMin.toFixed(3)} | ${JSON.stringify(r.anomalies)} | ${reason} |`);
  }
  const summary = lines.join("\n") + "\n";
  console.log(summary);
  writeFileSync("bench-results/summary.md", summary);
  if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, summary);
  if (!report.maxPassingStep || reports.length !== report.steps.length ||
      (!explore && report.firstFailingStep !== null)) process.exitCode = 1;
}

if (import.meta.main) await main();
