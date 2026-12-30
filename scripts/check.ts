#!/usr/bin/env node
/**
 * Everything the required CI check runs, in one command: `npm run check`. Quick checks run
 * first and at the same time; the test suites follow one after the other, because each one
 * uses every CPU.
 */

import { spawn } from "node:child_process";
import path from "node:path";

const ROOT = path.resolve(import.meta.dirname, "..");
const started = performance.now();

function run(name: string, command: string, args: string[], show = false): Promise<boolean> {
  const from = performance.now();
  return new Promise((resolve) => {
    const child = spawn(command, args, { cwd: ROOT, stdio: ["ignore", show ? "inherit" : "pipe", show ? "inherit" : "pipe"] });
    let output = "";
    child.stdout?.on("data", (chunk) => (output += chunk));
    child.stderr?.on("data", (chunk) => (output += chunk));
    const done = (ok: boolean) => {
      console.log(`${ok ? "✔" : "✖"} ${name} (${((performance.now() - from) / 1000).toFixed(1)} s)`);
      if (!ok && output) console.log(output);
      resolve(ok);
    };
    child.on("error", (err) => ((output += err.message), done(false)));
    child.on("close", (code) => done(code === 0));
  });
}

const node = process.execPath;
const quick = await Promise.all([
  run("Types", "npm", ["run", "-s", "typecheck"]),
  run("Dashboard bundle is up to date", node, ["scripts/build-dashboard.ts", "--check"]),
  run("Real server, end to end", node, ["scripts/smoke.ts"]),
]);
const ok =
  quick.every(Boolean) &&
  (await run("Node tests", node, ["scripts/test.ts", "--no-skips"], true)) &&
  (await run("Bun tests", node, ["scripts/test.ts", "--bun"], true));

console.log(`\n${ok ? "✔ All checks passed" : "✖ Checks failed"} in ${((performance.now() - started) / 1000).toFixed(0)} s`);
process.exit(ok ? 0 : 1);
