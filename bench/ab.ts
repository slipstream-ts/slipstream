/**
 * A/B benchmark of two git revisions on the same machine, interleaved to cancel drift.
 *
 *   node bench/ab.ts --base origin/main [--head HEAD] [--filter wal] [--samples 5] [--quick]
 *                    [--out-dir bench-results] [--fail-on-regression]
 *
 * Checks both revisions out into temporary worktrees, then runs THIS checkout's benchmark code
 * against each revision's src/ alternately (A B A B ...), so both sides see the same machine
 * state. Writes base.json, head.json and compare.md into --out-dir and prints the comparison.
 * Use it for before/after numbers in PRs (e.g. #5 SQLite batching: --filter wal).
 */

import { execFileSync, spawnSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, rmSync, symlinkSync, unlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { parseArgs } from "node:util";
import { BENCH_DIR, REPO_ROOT, envFingerprint, summarize, type BenchReport, type Metric, type ScenarioResult } from "./lib.ts";
import { closePg, pgVersion } from "./pg-support.ts";
import { runSample } from "./sample.ts";
import { SCENARIOS } from "./scenarios.ts";

const { values: args } = parseArgs({
  options: {
    base: { type: "string", default: "origin/main" },
    head: { type: "string", default: "HEAD" },
    filter: { type: "string" },
    samples: { type: "string" },
    quick: { type: "boolean", default: false },
    "out-dir": { type: "string", default: "bench-results" },
    threshold: { type: "string", default: "0.05" },
    "fail-on-regression": { type: "boolean", default: false },
  },
});

const quick = args.quick ?? false;
const samples = Number(args.samples ?? (quick ? 3 : 5));
const filter = args.filter ? new RegExp(args.filter) : null;
const git = (...a: string[]) => execFileSync("git", a, { cwd: REPO_ROOT }).toString().trim();

const tmp = mkdtempSync(path.join(tmpdir(), "electric-ab-"));
const sides = [
  { label: "base", rev: args.base!, dir: path.join(tmp, "base") },
  { label: "head", rev: args.head!, dir: path.join(tmp, "head") },
];

try {
  const repoNodeModules = path.join(REPO_ROOT, "node_modules");
  for (const s of sides) {
    const sha = git("rev-parse", "--short", s.rev);
    git("worktree", "add", "--detach", s.dir, s.rev);
    const sideNodeModules = path.join(s.dir, "node_modules");
    if (existsSync(repoNodeModules) && !existsSync(sideNodeModules)) {
      symlinkSync(repoNodeModules, sideNodeModules, "dir");
    }
    s.label = `${s.label} ${s.rev}@${sha}`;
  }
  const pg = await pgVersion();
  await closePg();
  const wanted = SCENARIOS.filter((s) => !filter || filter.test(s.name));
  const needPg = wanted.filter((s) => s.needsPg);
  if (!pg && needPg.length > 0) {
    const msg = `Postgres is not reachable; skipping ${needPg.map((s) => s.name).join(", ")} (set DATABASE_URL / run \`npm run test:setup\`).`;
    if (process.env.SLIPSTREAM_TEST_REQUIRE_PG === "1" || process.env.SLIPSTREAM_TEST_REQUIRE_PG === "true") throw new Error(msg);
    console.warn(`⚠️  ${msg}`);
  }
  const selected = wanted.filter((s) => pg || !s.needsPg);
  if (selected.length === 0) throw new Error("no benchmark scenarios left to run");
  const collected = sides.map(() => new Map<string, Map<string, Metric[]>>());

  for (const sc of selected) {
    process.stderr.write(`▶ ${sc.name} `);
    for (const s of sides) await runSample(sc.name, path.join(s.dir, "src"), true); // warm-up
    for (let i = 0; i < samples; i++) {
      // alternate order each round: ABBA... so neither side always runs "second"
      const order = i % 2 === 0 ? [0, 1] : [1, 0];
      for (const idx of order) {
        const m = await runSample(sc.name, path.join(sides[idx]!.dir, "src"), quick);
        const byMetric = collected[idx]!.get(sc.name) ?? new Map<string, Metric[]>();
        for (const [k, v] of Object.entries(m)) byMetric.set(k, [...(byMetric.get(k) ?? []), v]);
        collected[idx]!.set(sc.name, byMetric);
        process.stderr.write(idx === 0 ? "a" : "b");
      }
    }
    process.stderr.write("\n");
  }

  mkdirSync(args["out-dir"]!, { recursive: true });
  const files: string[] = [];
  sides.forEach((s, idx) => {
    const results: ScenarioResult[] = selected.map((sc) => ({
      scenario: sc.name,
      needsPg: sc.needsPg,
      metrics: Object.fromEntries([...(collected[idx]!.get(sc.name) ?? new Map())].map(([k, v]) => [k, summarize(v)])),
    }));
    const report: BenchReport = {
      version: 1,
      createdAt: new Date().toISOString(),
      label: s.label,
      env: envFingerprint(s.dir, pg),
      options: { samples, quick, src: path.join(s.dir, "src") },
      results,
    };
    const file = path.join(args["out-dir"]!, `${idx === 0 ? "base" : "head"}.json`);
    writeFileSync(file, JSON.stringify(report, null, 2));
    files.push(file);
  });

  const cmp = spawnSync(
    process.execPath,
    [
      path.join(BENCH_DIR, "compare.ts"),
      files[0]!,
      files[1]!,
      "--threshold",
      args.threshold!,
      "--md",
      path.join(args["out-dir"]!, "compare.md"),
      ...(args["fail-on-regression"] ? ["--fail-on-regression"] : []),
    ],
    { stdio: "inherit" }
  );
  process.exitCode = cmp.status ?? 1;
} finally {
  for (const s of sides) {
    try {
      unlinkSync(path.join(s.dir, "node_modules"));
    } catch {
      // ignore if absent
    }
    try {
      git("worktree", "remove", "--force", s.dir);
    } catch {
      // already gone
    }
  }
  rmSync(tmp, { recursive: true, force: true });
}
