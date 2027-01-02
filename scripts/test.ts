#!/usr/bin/env node
/**
 * Runs the test suites in parallel, each worker against its own throwaway Postgres.
 *
 *   node scripts/test.ts                    # every test file, on Node
 *   node scripts/test.ts --bun              # every test file, on Bun
 *   node scripts/test.ts --fast             # only the quick files (Bun when installed)
 *   node scripts/test.ts where offset       # files whose name contains a word
 *
 *   --workers=N        test files at once (default: 1.5 per CPU, at most 8)
 *   --repeat=N         run the selected files N times, to look for flaky tests
 *   --no-skips         fail when any test did not run (Node only)
 *   --update-timings   save how long each file took to test/timings.json
 *
 * Every live Postgres test runs: a server that cannot be reached fails the run.
 */

import { spawn, spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { startTestPostgres } from "./test-postgres.ts";

const ROOT = path.resolve(import.meta.dirname, "..");
const TIMINGS = path.join(ROOT, "test", "timings.json");
const COMPILE_CACHE = pathToFileURL(path.join(ROOT, "scripts", "test-compile-cache.ts")).href;
/** Files at or over this are left out of `--fast`. */
const FAST_LIMIT_MS = 2_000;
/** A file with no recorded time is assumed to take this long. */
const UNKNOWN_MS = 1_000;

const { values: flags, positionals: words } = parseArgs({
  allowPositionals: true,
  options: {
    bun: { type: "boolean", default: false },
    node: { type: "boolean", default: false },
    fast: { type: "boolean", default: false },
    workers: { type: "string" },
    repeat: { type: "string", default: "1" },
    "no-skips": { type: "boolean", default: false },
    "update-timings": { type: "boolean", default: false },
  },
});

function count(name: string, value: string): number {
  const n = Number(value);
  if (!Number.isInteger(n) || n < 1) throw new Error(`--${name} must be a whole number of at least 1`);
  return n;
}

// The file format is Bun's own, so that `bun test --timings` can read it too.
const timings: Record<string, number> = JSON.parse(fs.readFileSync(TIMINGS, "utf8")).files;
const msOf = (file: string) => timings[file] ?? UNKNOWN_MS;

const all = fs
  .readdirSync(path.join(ROOT, "test"))
  .filter((name) => name.endsWith(".test.ts"))
  .map((name) => `test/${name}`);
const selected = all
  .filter((file) => !words.length || words.some((word) => file.includes(word.replace(/^\.\//, ""))))
  .filter((file) => !flags.fast || msOf(file) < FAST_LIMIT_MS)
  .sort((a, b) => msOf(b) - msOf(a));
if (!selected.length) {
  console.error(`No test file matches ${words.join(", ") || "the options"}.`);
  process.exit(1);
}

const hasBun = () => spawnSync("bun", ["--version"], { stdio: "ignore" }).status === 0;
const useBun = flags.bun || (flags.fast && !flags.node && hasBun());
const repeat = count("repeat", flags.repeat);
const workers = Math.min(
  selected.length * (useBun ? 1 : repeat),
  flags.workers ? count("workers", flags.workers) : Math.min(8, Math.ceil(os.availableParallelism() * 1.5))
);

const env: NodeJS.ProcessEnv = {
  ...process.env,
  SLIPSTREAM_TEST_REQUIRE_PG: "1",
  // Safe here: the servers are private to this run, and each serves one test file at a time.
  SLIPSTREAM_TEST_ALTER_SYSTEM: "1",
};
delete env.SLIPSTREAM_TEST_UNPRIV_DATABASE_URL;

/** Runs one file and returns its output and its totals. */
async function runNodeFile(file: string, url: string) {
  const started = Date.now();
  const child = spawn(process.execPath, ["--import", COMPILE_CACHE, "--test", "--test-reporter=tap", file], {
    cwd: ROOT,
    env: { ...env, DATABASE_URL: url },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  child.stdout.on("data", (chunk) => (output += chunk));
  child.stderr.on("data", (chunk) => (output += chunk));
  const code = await new Promise<number | null>((resolve) => child.on("close", resolve));
  // A suite skipped as a whole is not in the totals, so name everything that did not run.
  const skipped = [...output.matchAll(/^ *ok \d+ - (.*) # (?:SKIP|TODO)(.*)$/gm)].map((m) => `${m[1]}${m[2]}`);
  const total = (name: string) => Number(output.match(new RegExp(`^# ${name} (\\d+)$`, "m"))?.[1] ?? 0);
  // Node counts a file that never registers a test as one passing test, named after the file.
  const empty = output.split("\n").some((line) => /^ok \d+ - /.test(line) && line.endsWith(` - ${file}`));
  return { file, output, ms: Date.now() - started, ok: code === 0 && total("tests") > 0 && !empty, pass: total("pass"), fail: total("fail"), skipped };
}

/** The failing leaf tests in a TAP report, with their details but not the passing ones. */
function failures(tap: string): string {
  const lines = tap.split("\n");
  const blocks: string[] = [];
  for (let i = 0; i < lines.length; i++) {
    const indent = /^( *)not ok /.exec(lines[i]!)?.[1];
    if (indent === undefined) continue;
    let end = i + 1;
    while (end < lines.length && lines[end] !== `${indent}  ...`) end++;
    const block = lines.slice(i, end).map((line) => line.slice(indent.length));
    if (!block.some((line) => line.includes("failureType: 'subtestsFailed'"))) blocks.push(block.join("\n"));
    i = end;
  }
  // No failed test: the file crashed, or never ran one. Its last output is the best clue.
  return blocks.join("\n") || lines.slice(-60).join("\n");
}

async function runNode(urls: string[]): Promise<{ ok: boolean; times: Record<string, number> }> {
  const queue = Array.from({ length: repeat }, () => selected).flat();
  const failed: string[] = [];
  const times: Record<string, number> = {};
  const totals = { pass: 0, fail: 0 };
  const skipped = new Set<string>();
  await Promise.all(
    urls.map(async (url) => {
      for (let file = queue.shift(); file; file = queue.shift()) {
        const result = await runNodeFile(file, url);
        times[file] = result.ms;
        totals.pass += result.pass;
        totals.fail += result.fail;
        for (const name of result.skipped) skipped.add(`${file}: ${name}`);
        if (result.ok) continue;
        failed.push(file);
        console.log(`\n✖ ${file}\n${failures(result.output)}`);
      }
    })
  );
  console.log(`\nNode: ${totals.pass} passed, ${totals.fail} failed, ${skipped.size} skipped in ${selected.length} files`);
  for (const name of skipped) console.log(`  skipped ${name}`);
  if (failed.length) console.log(`Run again: npm test -- ${[...new Set(failed)].join(" ")}`);
  return { ok: failed.length === 0 && !(flags["no-skips"] && skipped.size), times };
}

async function runBun(urls: string[]): Promise<{ ok: boolean }> {
  const args = ["test", `--parallel=${urls.length}`, "--preload", "./test/worker-postgres.ts", `--timings=${TIMINGS}`];
  if (repeat > 1) args.push(`--rerun-each=${repeat}`);
  if (!process.env.CI) args.push("--only-failures");
  args.push(...selected.map((file) => `./${file}`));
  const child = spawn("bun", args, {
    cwd: ROOT,
    env: { ...env, SLIPSTREAM_TEST_PG_URLS: urls.join(",") },
    stdio: "inherit",
  });
  const code = await new Promise<number | null>((resolve, reject) => {
    child.on("error", reject);
    child.on("close", resolve);
  });
  return { ok: code === 0 };
}

const started = Date.now();
const postgres = await startTestPostgres(workers);
process.on("exit", () => postgres.stop());
for (const signal of ["SIGINT", "SIGTERM"] as const) process.on(signal, () => process.exit(130));

const result = useBun ? await runBun(postgres.urls) : await runNode(postgres.urls);
if (flags["update-timings"] && "times" in result) {
  const next = { ...timings, ...(result.times as Record<string, number>) };
  const files = Object.fromEntries(all.sort().filter((file) => next[file]).map((file) => [file, next[file]]));
  fs.writeFileSync(TIMINGS, JSON.stringify({ version: 1, files }, null, 2) + "\n");
}
console.log(`${result.ok ? "✔" : "✖"} ${((Date.now() - started) / 1000).toFixed(1)} s, ${workers} at a time`);
process.exit(result.ok ? 0 : 1);
