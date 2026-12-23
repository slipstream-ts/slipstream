/**
 * Head-to-head Parity Shootout (`bench/parity.ts`):
 * Runs the exact same open-loop load or cliff workload against `slipstream-ts` and
 * upstream Elixir Electric (`electricsql/electric:latest`) under identical 512MB / 1 vCPU
 * limits (see `bench/docker-compose.parity.yml`), printing a side-by-side ratio scorecard.
 *
 * Usage:
 *   docker compose -f bench/docker-compose.parity.yml up -d --build
 *   DATABASE_URL="postgresql://postgres:password@127.0.0.1:5432/electric" \
 *     npm run bench:parity -- \
 *       --ts-url http://127.0.0.1:3001 \
 *       --elixir-url http://127.0.0.1:3002 \
 *       --out bench-results/parity.json
 */

import { mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import { parseArgs } from "node:util";
import { runCliff, type CliffAxis, type CliffReport } from "./cliff.ts";
import { parseHeaderList, type TransportMode } from "./eval-lib.ts";
import { REPO_ROOT, envFingerprint } from "./lib.ts";
import { runLoad, type LoadReport } from "./load.ts";
import { closePg, pgVersion } from "./pg-support.ts";

interface TargetSpec {
  name: string;
  url: string;
  slot?: string;
}

function fmtRatio(tsVal: number, elixirVal: number, better: "higher" | "lower"): string {
  if (!Number.isFinite(tsVal) || !Number.isFinite(elixirVal) || elixirVal === 0) return "n/a";
  const r = tsVal / elixirVal;
  const tag =
    better === "higher"
      ? r >= 1.05
        ? "faster"
        : r <= 0.95
          ? "slower"
          : "parity"
      : r <= 0.95
        ? "faster"
        : r >= 1.05
          ? "slower"
          : "parity";
  return `${r.toFixed(2)}× (${tag})`;
}

async function main(): Promise<void> {
  const { values: a } = parseArgs({
    options: {
      mode: { type: "string", default: "load" },
      axis: { type: "string", default: "write" },
      steps: { type: "string" },
      "ts-url": { type: "string", default: "http://127.0.0.1:3001" },
      "ts-slot": { type: "string", default: "slipstream_slot_parity" },
      "elixir-url": { type: "string", default: "http://127.0.0.1:3002" },
      "elixir-slot": { type: "string", default: "electric_slot_parity" },
      "bun-url": { type: "string" },
      "bun-slot": { type: "string", default: "electric_bun_slot_parity" },
      shapes: { type: "string", default: "200" },
      clients: { type: "string", default: "400" },
      rate: { type: "string", default: "100" },
      "rows-per-tx": { type: "string", default: "3" },
      "seed-rows": { type: "string", default: "20000" },
      duration: { type: "string", default: "45" },
      transport: { type: "string", default: "h1" },
      "where-mode": { type: "string", default: "eq" },
      only: { type: "string", default: "all" },
      header: { type: "string", multiple: true },
      "max-p99-ms": { type: "string", default: "500" },
      out: { type: "string" },
    },
  });

  const pgv = await pgVersion();
  if (!pgv) throw new Error("bench/parity.ts needs Postgres (DATABASE_URL)");

  const transport = a.transport as TransportMode;
  const whereMode = a["where-mode"] === "range" ? "range" : "eq";
  const headers = parseHeaderList(a.header);
  const allTargets: TargetSpec[] = [
    { name: "slipstream-ts", url: a["ts-url"], slot: a["ts-slot"] },
    { name: "elixir-electric", url: a["elixir-url"], slot: a["elixir-slot"] },
  ];
  if (a["bun-url"]) {
    allTargets.splice(1, 0, { name: "slipstream-ts (bun)", url: a["bun-url"], slot: a["bun-slot"] });
  }
  const targets =
    a.only === "ts"
      ? allTargets.filter((t) => t.name === "slipstream-ts")
      : a.only === "elixir"
        ? allTargets.filter((t) => t.name === "elixir-electric")
        : allTargets;

  for (const t of targets) {
    const res = await fetch(`${t.url.replace(/\/+$/, "")}/v1/health`).catch(() => null);
    if (!res || res.status !== 200) {
      throw new Error(
        `Target "${t.name}" at ${t.url}/v1/health is not healthy (got ${res?.status ?? "unreachable"}). Start bench/docker-compose.parity.yml first.`
      );
    }
  }

  try {
    if (a.mode === "cliff") {
      const axis = a.axis as CliffAxis;
      const steps = a.steps
        ? a.steps.split(",").map((s) => Number(s.trim())).filter((n) => Number.isFinite(n) && n > 0)
        : axis === "write"
          ? [50, 100, 200, 400, 800]
          : axis === "shapes"
            ? [500, 1000, 2500, 5000]
            : [250, 500, 1000, 2500];

      const reports: Record<string, CliffReport> = {};
      for (const t of targets) {
        console.error(`\n=== Parity Cliff (${axis}): ${t.name} (${t.url}) ===`);
        reports[t.name] = await runCliff({
          axis,
          steps,
          stepDurationS: Number(a.duration),
          baseShapes: Number(a.shapes),
          baseClients: Number(a.clients),
          baseRate: Number(a.rate),
          rowsPerTx: Number(a["rows-per-tx"]),
          seedRows: Number(a["seed-rows"]),
          transport,
          whereMode,
          targetUrl: t.url,
          slotName: t.slot,
          headers,
          label: t.name,
          slo: {
            maxP99Ms: Number(a["max-p99-ms"]),
            maxWalLagMb: 64,
            maxWalLagGrowthMbPerMin: 5,
            minAchievedRateRatio: 0.8,
          },
          skipCleanupClosePg: true,
        });
      }

      const tsR = reports["slipstream-ts"];
      const elR = reports["elixir-electric"];
      const unit = (tsR ?? elR)!.unit;
      console.log(
        [
          `## Parity Cliff Scorecard (axis=\`${axis}\`, transport=\`${transport}\`, where=\`${whereMode}\`)`,
          "",
          `| target | max passing (${unit}) | first failing | ratio vs Elixir |`,
          `| --- | ---: | ---: | ---: |`,
          ...targets.map((t) => {
            const r = reports[t.name]!;
            const ratio =
              t.name === "elixir-electric" || !elR
                ? t.name === "elixir-electric"
                  ? "1.00× (baseline)"
                  : "n/a"
                : fmtRatio(r.maxPassingStep, elR.maxPassingStep, "higher");
            return `| ${t.name} | ${r.maxPassingStep} | ${r.firstFailingStep ?? "-"} | ${ratio} |`;
          }),
        ].join("\n")
      );

      if (a.out) {
        mkdirSync(path.dirname(path.resolve(a.out)), { recursive: true });
        writeFileSync(
          a.out,
          JSON.stringify(
            { version: 1, mode: "cliff", createdAt: new Date().toISOString(), env: envFingerprint(path.join(REPO_ROOT, "src"), pgv), reports },
            null,
            2
          )
        );
      }
      return;
    }

    const reports: Record<string, LoadReport> = {};
    for (const t of targets) {
      console.error(`\n=== Parity Load: ${t.name} (${t.url}) ===`);
      reports[t.name] = await runLoad({
        shapes: Number(a.shapes),
        clients: Number(a.clients),
        rate: Number(a.rate),
        rowsPerTx: Number(a["rows-per-tx"]),
        seedRows: Number(a["seed-rows"]),
        durationS: Number(a.duration),
        transport,
        whereMode,
        targetUrl: t.url,
        slotName: t.slot,
        headers,
        label: t.name,
        skipCleanupClosePg: true,
      });
    }

    const ts = reports["slipstream-ts"]?.results;
    const el = reports["elixir-electric"]?.results;
    const f = (n: number, d = 1) => (Number.isFinite(n) ? n.toFixed(d) : "n/a");
    if (ts && el) {
      console.log(
        [
          `## Head-to-Head Parity Scorecard: \`slipstream-ts\` vs. Elixir Electric`,
          `Workload: ${a.shapes} shapes · ${a.clients} clients (${transport}, where=${whereMode}) · ${a.rate} tx/s × ${a["rows-per-tx"]} rows · ${a.duration}s`,
          "",
          `| metric | slipstream-ts | elixir-electric | ratio (ts / elixir) |`,
          `| --- | ---: | ---: | ---: |`,
          `| initial sync (ms, ↓) | ${f(ts.initialSyncMs, 0)} | ${f(el.initialSyncMs, 0)} | ${fmtRatio(ts.initialSyncMs, el.initialSyncMs, "lower")} |`,
          `| achieved tx/s (↑) | ${f(ts.achievedTxPerSec, 1)} | ${f(el.achievedTxPerSec, 1)} | ${fmtRatio(ts.achievedTxPerSec, el.achievedTxPerSec, "higher")} |`,
          `| delivered changes/s (↑) | ${f(ts.deliveredChangesPerSec, 0)} | ${f(el.deliveredChangesPerSec, 0)} | ${fmtRatio(ts.deliveredChangesPerSec, el.deliveredChangesPerSec, "higher")} |`,
          `| sync p50 latency (ms, ↓) | ${f(ts.latencyMs.p50, 0)} | ${f(el.latencyMs.p50, 0)} | ${fmtRatio(ts.latencyMs.p50, el.latencyMs.p50, "lower")} |`,
          `| sync p99 latency (ms, ↓) | ${f(ts.latencyMs.p99, 0)} | ${f(el.latencyMs.p99, 0)} | ${fmtRatio(ts.latencyMs.p99, el.latencyMs.p99, "lower")} |`,
          `| E2E scheduled p99 (ms, ↓) | ${f(ts.e2eScheduledLatencyMs.p99, 0)} | ${f(el.e2eScheduledLatencyMs.p99, 0)} | ${fmtRatio(ts.e2eScheduledLatencyMs.p99, el.e2eScheduledLatencyMs.p99, "lower")} |`,
          `| WAL lag peak (MB, ↓) | ${f(ts.walLagMb.peak, 2)} | ${f(el.walLagMb.peak, 2)} | ${fmtRatio(ts.walLagMb.peak, el.walLagMb.peak, "lower")} |`,
          `| converged | ${ts.converged ? "yes" : "NO"} | ${el.converged ? "yes" : "NO"} | - |`,
          `| refetches / dupes / orphans | ${ts.anomalies.mustRefetch}/${ts.anomalies.duplicateInserts}/${ts.anomalies.orphanChanges} | ${el.anomalies.mustRefetch}/${el.anomalies.duplicateInserts}/${el.anomalies.orphanChanges} | - |`,
        ].join("\n")
      );
    } else {
      const onlyName = targets[0]!.name;
      const r = reports[onlyName]!.results;
      console.log(
        `[${onlyName}] initSync=${f(r.initialSyncMs, 0)}ms tx/s=${f(r.achievedTxPerSec, 1)} syncP50=${f(r.latencyMs.p50, 0)}ms syncP99=${f(r.latencyMs.p99, 0)}ms walPeak=${f(r.walLagMb.peak, 2)}MB converged=${r.converged} anomalies=${JSON.stringify(r.anomalies)}`
      );
    }

    if (a.out) {
      mkdirSync(path.dirname(path.resolve(a.out)), { recursive: true });
      writeFileSync(
        a.out,
        JSON.stringify(
          { version: 1, mode: "load", createdAt: new Date().toISOString(), env: envFingerprint(path.join(REPO_ROOT, "src"), pgv), reports },
          null,
          2
        )
      );
    }
  } finally {
    await closePg().catch(() => {});
  }
}

void main();
