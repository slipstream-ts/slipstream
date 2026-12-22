/**
 * Benchmark runner.
 *
 *   npm run bench                                # all scenarios, 5 samples each
 *   npm run bench -- --quick                     # smaller workloads, 3 samples (CI smoke)
 *   npm run bench -- --filter wal --samples 9    # regex filter on scenario names
 *   npm run bench -- --out bench-results/head.json --label head
 *   npm run bench -- --src ../other-checkout/src # measure another checkout with this bench code
 *   npm run bench -- --list
 *
 * Each sample runs in a fresh process. Scenarios that need Postgres are skipped (with a
 * warning) unless it is reachable; set SLIPSTREAM_TEST_REQUIRE_PG=1 to fail instead.
 * Writes JSON (--out) and prints a markdown table; compare reports with bench/compare.ts.
 */

import { mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import { parseArgs } from "node:util";
import {
  REPO_ROOT,
  envFingerprint,
  markdownTable,
  summarize,
  type BenchReport,
  type Metric,
  type ScenarioResult,
} from "./lib.ts";
import { runSample } from "./sample.ts";
import { closePg, pgVersion } from "./pg-support.ts";
import { SCENARIOS } from "./scenarios.ts";

const { values: args } = parseArgs({
  options: {
    filter: { type: "string" },
    samples: { type: "string" },
    quick: { type: "boolean", default: false },
    out: { type: "string" },
    label: { type: "string" },
    src: { type: "string" },
    list: { type: "boolean", default: false },
  },
});

if (args.list) {
  for (const s of SCENARIOS) console.log(`${s.name.padEnd(22)} ${s.needsPg ? "[pg] " : "     "}${s.description}`);
  process.exit(0);
}

const srcDir = path.resolve(args.src ?? path.join(REPO_ROOT, "src"));
const quick = args.quick ?? false;
const samples = Number(args.samples ?? (quick ? 3 : 5));
const filter = args.filter ? new RegExp(args.filter) : null;
const selected = SCENARIOS.filter((s) => !filter || filter.test(s.name));

async function main(): Promise<void> {
  const pg = await pgVersion();
  await closePg();
  if (!pg && selected.some((s) => s.needsPg)) {
    const msg = "Postgres is not reachable; Postgres scenarios will be SKIPPED (set DATABASE_URL / run `npm run test:setup`).";
    if (process.env.SLIPSTREAM_TEST_REQUIRE_PG === "1" || process.env.SLIPSTREAM_TEST_REQUIRE_PG === "true") throw new Error(msg);
    console.warn(`⚠️  ${msg}`);
  }

  const results: ScenarioResult[] = [];
  for (const s of selected) {
    if (s.needsPg && !pg) {
      results.push({ scenario: s.name, needsPg: true, skipped: "Postgres unreachable", metrics: {} });
      continue;
    }
    process.stderr.write(`▶ ${s.name} `);
    const perMetric = new Map<string, Metric[]>();
    // one discarded warm-up sample warms the OS page cache / Postgres buffers
    await runSample(s.name, srcDir, true);
    for (let i = 0; i < samples; i++) {
      const m = await runSample(s.name, srcDir, quick);
      for (const [k, v] of Object.entries(m)) perMetric.set(k, [...(perMetric.get(k) ?? []), v]);
      process.stderr.write(".");
    }
    process.stderr.write("\n");
    results.push({
      scenario: s.name,
      needsPg: s.needsPg,
      metrics: Object.fromEntries([...perMetric].map(([k, v]) => [k, summarize(v)])),
    });
  }

  const report: BenchReport = {
    version: 1,
    createdAt: new Date().toISOString(),
    label: args.label ?? path.basename(path.dirname(srcDir)),
    env: envFingerprint(srcDir, pg),
    options: { samples, quick, src: srcDir },
    results,
  };
  if (args.out) {
    mkdirSync(path.dirname(path.resolve(args.out)), { recursive: true });
    writeFileSync(args.out, JSON.stringify(report, null, 2));
    console.error(`wrote ${args.out}`);
  }
  console.log(markdownTable(report));
}

await main();
