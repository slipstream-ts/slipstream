#!/usr/bin/env node
/**
 * Asks whether the tests would notice a bug. Makes small deliberate mistakes in the source,
 * one at a time (`<` for `<=`, `&&` for `||`, a condition reversed, a call removed), and runs
 * the quick tests that import the file. A mistake that no test notices "survived".
 *
 *   npm run mutate                        # the lines this branch changes in src/
 *   npm run mutate -- src/offset.ts       # one file or more
 *   --max=N       mistakes to try, spread evenly over the lines (default 24, about a minute)
 *   --base=REF    what the branch is compared with (default the nearest main branch)
 *   --slow        use every test that imports the file, not only the quick ones
 *
 * Works on copies in the temporary directory, never on your checkout. A survivor is a place to
 * look, not proof of a gap: some mistakes change nothing that can be observed.
 */

import { execFileSync, spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { parseArgs } from "node:util";
import { startTestPostgres } from "./test-postgres.ts";

const ROOT = path.resolve(import.meta.dirname, "..");
const QUICK_MS = 2_000;
/** Most tests to try on one mistake. The closest ones, by import distance, come first. */
const MAX_TEST_FILES = 25;
const TIMEOUT_MS = 60_000;

const { values: flags, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    max: { type: "string", default: "24" },
    base: { type: "string" },
    slow: { type: "boolean", default: false },
  },
});

interface Mutant {
  file: string;
  line: number;
  start: number;
  end: number;
  replacement: string;
}

const REGEX_AFTER_CHAR = /^$|[(,=:[!&|?{};+\-*%<>~^]/;
const REGEX_AFTER_WORD = /^(return|typeof|case|in|of|await|yield|void)$/;

/** `source` with comments, strings and regular expressions blanked, at the same offsets. */
function codeOnly(source: string): string {
  const out = source.split("");
  const blank = (from: number, to: number) => {
    for (let i = from; i < to; i++) if (out[i] !== "\n") out[i] = " ";
  };
  /** Reads a literal that starts at `from` and returns the offset after it. */
  const literal = (from: number): number => {
    const quote = source[from]!;
    let inClass = false;
    let i = from + 1;
    for (; source[i] !== quote || inClass; i++) {
      if (i >= source.length) throw new Error(`No end found for the literal at offset ${from}.`);
      if (source[i] === "\\") i++;
      else if (quote === "`" && source.startsWith("${", i)) i = code(i + 2, true);
      else if (quote === "/" && source[i] === "[") inClass = true;
      else if (quote === "/" && source[i] === "]") inClass = false;
    }
    return i + 1;
  };
  /** Reads code up to the end, or up to the `}` that closes a template's `${`. */
  const code = (from: number, inTemplate: boolean): number => {
    let depth = 0;
    // The last character and word of code tell a regular expression from a division.
    let previous = "";
    let word = "";
    let i = from;
    while (i < source.length) {
      const char = source[i]!;
      const start = i;
      if (source.startsWith("//", i) || source.startsWith("/*", i)) {
        const line = source[i + 1] === "/";
        const end = source.indexOf(line ? "\n" : "*/", i + 2);
        i = end < 0 ? source.length : line ? end : end + 2;
        blank(start, i);
        continue;
      }
      const isRegex = char === "/" && (REGEX_AFTER_CHAR.test(previous) || REGEX_AFTER_WORD.test(word));
      if (isRegex || char === '"' || char === "'" || char === "`") {
        // Code inside a template is blanked with it: fewer mistakes to try, never a wrong one.
        i = literal(i);
        blank(start, i);
        previous = '"';
        word = "";
        continue;
      }
      if (char === "{") depth++;
      else if (char === "}" && depth-- === 0 && inTemplate) return i;
      if (/\w/.test(char)) word = /\w/.test(source[i - 1] ?? "") ? word + char : char;
      else if (!/\s/.test(char)) word = "";
      // `items[i]! / 2`: a `!` after a value asserts, it does not negate.
      const asserts = char === "!" && /[\w)\]]/.test(source[i - 1] ?? "");
      if (!/\s/.test(char) && !asserts) previous = char;
      i++;
    }
    return i;
  };
  code(0, false);
  return out.join("");
}

const SWAPS: [RegExp, (match: string) => string][] = [
  [/ (===|!==) /g, (m) => (m === " === " ? " !== " : " === ")],
  [/ (<=|>=|<|>) (?=[\w(-])/g, (m) => ({ " < ": " <= ", " <= ": " < ", " > ": " >= ", " >= ": " > " })[m]!],
  [/ (&&|\|\|) /g, (m) => (m === " && " ? " || " : " && ")],
  [/ [+-] (?=[\w(])/g, (m) => (m === " + " ? " - " : " + ")],
  [/\b(true|false)\b/g, (m) => (m === "true" ? "false" : "true")],
  // A statement that is only a call: `this.pending.delete(key);`
  [/(?<=\n)[ \t]+(?:await )?(?:this\.)?[\w.]+\([^;\n]*\);(?=\n)/g, () => ";"],
];

function mutantsOf(file: string, lines: Set<number> | undefined): Mutant[] {
  const code = codeOnly(fs.readFileSync(path.join(ROOT, file), "utf8"));
  const lineAt = (offset: number) => code.slice(0, offset).split("\n").length;
  const found: Mutant[] = [];
  for (const [pattern, change] of SWAPS) {
    for (const match of code.matchAll(pattern)) {
      const line = lineAt(match.index + 1);
      const text = code.split("\n", line).at(-1)!;
      // `<` and `true` in types are not decisions.
      if (/^\s*((export )?(import|type|interface|declare)\b|\| )/.test(text) || (lines && !lines.has(line))) continue;
      if (/\bsuper\(/.test(match[0])) continue;
      found.push({ file, line, start: match.index, end: match.index + match[0].length, replacement: change(match[0]) });
    }
  }
  return found.sort((a, b) => a.start - b.start);
}

function git(...args: string[]): string {
  return execFileSync("git", args, { cwd: ROOT, encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] });
}

/** The main branch that this one is closest to: a remote that nobody fetches stays far behind. */
function defaultBase(): string {
  const distances = ["origin/main", "github/main", "upstream/main", "main"].flatMap((ref) => {
    try {
      return [{ ref, commits: Number(git("rev-list", "--count", `${ref}..HEAD`)) }];
    } catch {
      return [];
    }
  });
  const nearest = distances.sort((a, b) => a.commits - b.commits)[0];
  if (!nearest) throw new Error("No main branch to compare with. Pass --base=REF.");
  return nearest.ref;
}

/** Lines changed since the branch left `base`, uncommitted changes included. */
function changedLines(base: string): Map<string, Set<number>> {
  const from = git("merge-base", base, "HEAD").trim();
  const changed = new Map<string, Set<number>>();
  let current: Set<number> | undefined;
  for (const line of git("diff", "-U0", "--no-color", from, "--", "src").split("\n")) {
    if (line.startsWith("+++ ")) {
      const file = line.slice(6);
      current = /\.ts$/.test(file) && !file.includes(".generated.") && line !== "+++ /dev/null" ? new Set() : undefined;
      if (current) changed.set(file, current);
    }
    const hunk = /^@@ -\S+ \+(\d+)(?:,(\d+))? @@/.exec(line);
    if (hunk && current) for (let i = 0; i < Number(hunk[2] ?? 1); i++) current.add(Number(hunk[1]) + i);
  }
  return changed;
}

/** Steps from each test file to the source files it imports, directly or not. */
function importDistances(): Map<string, Map<string, number>> {
  const importsOf = new Map<string, string[]>();
  const read = (file: string): string[] => {
    let list = importsOf.get(file);
    if (!list) {
      const source = fs.readFileSync(path.join(ROOT, file), "utf8");
      list = [...source.matchAll(/(?:from|import\(|new URL\()\s*"(\.[^"]+\.tsx?)"/g)]
        .map((match) => path.join(path.dirname(file), match[1]!))
        .filter((target) => fs.existsSync(path.join(ROOT, target)));
      importsOf.set(file, list);
    }
    return list;
  };
  const result = new Map<string, Map<string, number>>();
  for (const name of fs.readdirSync(path.join(ROOT, "test")).filter((name) => name.endsWith(".test.ts"))) {
    const distances = new Map<string, number>([[`test/${name}`, 0]]);
    for (const [file, distance] of distances) {
      for (const target of read(file)) if (!distances.has(target)) distances.set(target, distance + 1);
    }
    result.set(`test/${name}`, distances);
  }
  return result;
}

const timings: Record<string, number> = JSON.parse(
  fs.readFileSync(path.join(ROOT, "test", "timings.json"), "utf8")
).files;
const distances = importDistances();
function testsFor(file: string): string[] {
  return [...distances]
    .filter(([test, reach]) => reach.has(file) && (flags.slow || (timings[test] ?? 0) < QUICK_MS))
    .sort(([a, toA], [b, toB]) => toA.get(file)! - toB.get(file)! || (timings[a] ?? 0) - (timings[b] ?? 0))
    .slice(0, flags.slow ? Infinity : MAX_TEST_FILES)
    .map(([test]) => test);
}

/** Some mistakes never get as far as a test: `npm run typecheck` rejects them. */
function typesPass(copy: string): Promise<boolean> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [path.join(ROOT, "node_modules/typescript/bin/tsc"), "--noEmit"], {
      cwd: copy,
      stdio: "ignore",
    });
    child.on("error", reject);
    child.on("close", (code) => resolve(code === 0));
  });
}

/** Runs the tests in a copy. Stops at the first failure. */
function testsPass(copy: string, tests: string[], url: string): Promise<boolean> {
  return new Promise((resolve, reject) => {
    const child = spawn("bun", ["test", "--bail", "--isolate", ...tests.map((test) => `./${test}`)], {
      cwd: copy,
      env: { ...process.env, DATABASE_URL: url, SLIPSTREAM_TEST_REQUIRE_PG: "1" },
      stdio: "ignore",
    });
    // A mistake that makes the tests hang is noticed too.
    const timer = setTimeout(() => child.kill("SIGKILL"), TIMEOUT_MS);
    child.on("error", reject);
    child.on("close", (code) => {
      clearTimeout(timer);
      resolve(code === 0);
    });
  });
}

const targets: Map<string, Set<number> | undefined> = positionals.length
  ? new Map(positionals.map((file) => [path.relative(ROOT, path.resolve(file)), undefined]))
  : changedLines(flags.base ?? defaultBase());
const found = [...targets].flatMap(([file, lines]) => mutantsOf(file, lines));
const max = Math.max(1, Number(flags.max));
const mutants = found.length <= max ? found : Array.from({ length: max }, (_, i) => found[Math.floor((i * found.length) / max)]!);
if (!mutants.length) {
  console.log("Nothing to try: no changed line in src/ has a decision or a call to break.");
  process.exit(0);
}
const untested = [...new Set(mutants.map((mutant) => mutant.file))].filter((file) => !testsFor(file).length);
for (const file of untested) console.log(`No ${flags.slow ? "" : "quick "}test imports ${file}.`);

const started = Date.now();
const workers = Math.min(mutants.length, os.availableParallelism());
const root = fs.mkdtempSync(path.join(os.tmpdir(), "slipstream-mutate-"));
const postgres = await startTestPostgres(workers);
process.on("exit", () => {
  postgres.stop();
  fs.rmSync(root, { recursive: true, force: true });
});
for (const signal of ["SIGINT", "SIGTERM"] as const) process.on(signal, () => process.exit(130));

const queue = mutants.filter((mutant) => !untested.includes(mutant.file));
const survivors: Mutant[] = [];
const brokenBefore = new Set<string>();
const checked = new Map<string, Promise<boolean>>();
let done = 0;
await Promise.all(
  postgres.urls.map(async (url, index) => {
    const copy = path.join(root, String(index));
    fs.mkdirSync(copy);
    for (const name of ["src", "test", "scripts", "bench", "package.json", "tsconfig.json", "tsconfig.package.json"]) {
      fs.cpSync(path.join(ROOT, name), path.join(copy, name), { recursive: true });
    }
    fs.symlinkSync(path.join(ROOT, "node_modules"), path.join(copy, "node_modules"), "junction");
    for (let mutant = queue.shift(); mutant; mutant = queue.shift()) {
      const tests = testsFor(mutant.file);
      // The tests must pass without a mistake, or every mistake would look noticed.
      let baseline = checked.get(mutant.file);
      if (!baseline) checked.set(mutant.file, (baseline = testsPass(copy, tests, url)));
      if (!(await baseline)) {
        brokenBefore.add(mutant.file);
        continue;
      }
      const target = path.join(copy, mutant.file);
      const original = fs.readFileSync(target, "utf8");
      fs.writeFileSync(target, original.slice(0, mutant.start) + mutant.replacement + original.slice(mutant.end));
      if ((await testsPass(copy, tests, url)) && (await typesPass(copy))) survivors.push(mutant);
      fs.writeFileSync(target, original);
      done++;
    }
  })
);

for (const file of brokenBefore) console.log(`The tests for ${file} fail without any mistake. Fix them first.`);
survivors.sort((a, b) => a.file.localeCompare(b.file) || a.start - b.start);
for (const { file, line, start, end, replacement } of survivors) {
  const source = fs.readFileSync(path.join(ROOT, file), "utf8");
  const lineStart = source.lastIndexOf("\n", start) + 1;
  const lineEnd = source.indexOf("\n", end);
  console.log(`\n${file}:${line} survived`);
  console.log(`  - ${source.slice(lineStart, lineEnd).trim()}`);
  console.log(`  + ${(source.slice(lineStart, start) + replacement + source.slice(end, lineEnd)).trim()}`);
}
console.log(
  `\nTests and types noticed ${done - survivors.length} of ${done} mistakes in ${((Date.now() - started) / 1000).toFixed(0)} s` +
    (found.length > mutants.length ? ` (tried ${mutants.length} of ${found.length} possible; raise --max for more)` : "")
);
process.exit(brokenBefore.size ? 1 : 0);
