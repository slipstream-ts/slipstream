/**
 * One `/v1/query` request cannot hang the server or exhaust its memory (#70).
 *
 * Live SQL is evaluated synchronously on the event loop every client shares. These tests
 * send requests that used to hold that loop for good (backtracking regular expressions),
 * allocate gigabytes (`repeat`, `lpad`, `string_agg`) or take seconds to plan, and check that each is refused with a 400 quickly while `/v1/health` keeps answering.
 *
 * The regular-expression engine replacing `RegExp` is also checked against answers
 * PostgreSQL 16 gives for the same inputs.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import {
  startServer,
  type RelationInfo,
  type RowData,
  type RunningSlipstreamServer,
  type SnapshotProvider,
} from "../src/index.ts";
import { LiveSqlValidationError } from "../src/live/pg-ast.ts";
import { PgNumeric } from "../src/where/numeric.ts";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import {
  cachedRegexBytesForTesting,
  reachableDfaStatesForTesting,
  regexReplace,
  regexTest,
} from "../src/live/safe-regex.ts";
import {
  approxValueBytes,
  chargeBuiltValue,
  chargeEvalSteps,
  DEFAULT_LIVE_EVAL_LIMITS,
  LiveQueryLimitError,
  runWithEvalLimits,
  withAmbientLiveEvalLimits,
} from "../src/live/eval-limits.ts";

describe("live SQL regular expressions never backtrack", () => {
  const a40b = `${"a".repeat(40)}b`;

  it("answers patterns that hang a backtracking engine in linear time", () => {
    const started = performance.now();
    assert.equal(regexTest(a40b, "^(a+)+$", false), false);
    assert.equal(regexTest(a40b, "^(a|aa)+$", true), false);
    assert.equal(regexTest(`${"a".repeat(20_000)}!`, "^([a-zA-Z0-9]+)*$", false), false);
    assert.equal(regexTest("a".repeat(5_000), ".*.*.*.*.*.*.*.*x", false), false);
    assert.equal(regexReplace(a40b, "(a+)+$", "x", ""), a40b);
    assert.equal(regexReplace(`${"a".repeat(2_000)}b`, "(a|a)*c", "x", "g"), `${"a".repeat(2_000)}b`);
    const elapsed = performance.now() - started;
    assert.ok(elapsed < 1_000, `took ${Math.round(elapsed)} ms`);
  });

  it("matches what PostgreSQL answers", () => {
    // [subject, pattern, ~, ~*] as PostgreSQL 16 evaluates them.
    const cases: Array<[string, string, boolean, boolean]> = [
      ["abc", "b", true, true],
      ["abc", "^b", false, false],
      ["ABC", "abc", false, true],
      ["hello world", "\\yworld", true, true],
      ["helloworld", "\\yworld", false, false],
      ["foo bar", "\\mbar\\M", true, true],
      ["a\nb", "^b", false, false],
      ["a\nb", "a.b", true, true],
      ["x1", "[[:digit:]]$", true, true],
      ["X", "[[:lower:]]", false, true],
      ["aaa", "^a{2,3}$", true, true],
      ["aaaa", "^a{2,3}$", false, false],
      ["a{b", "a{b", true, true],
      ["😀", "^.$", true, true],
      ["", "^$", true, true],
    ];
    for (const [s, p, cs, ci] of cases) {
      assert.equal(regexTest(s, p, false), cs, `${JSON.stringify(s)} ~ '${p}'`);
      assert.equal(regexTest(s, p, true), ci, `${JSON.stringify(s)} ~* '${p}'`);
    }
  });

  it("replaces the leftmost-longest match and expands \\1 and \\& like PostgreSQL", () => {
    // Expected values are PostgreSQL 16's.
    assert.equal(regexReplace("ab", "a|ab", "<\\&>", ""), "<ab>");
    assert.equal(regexReplace("aaa", "a*?", "X", "g"), "XaXaXaX");
    assert.equal(regexReplace("aaa", "^|a", "<\\&>", ""), "<a>aa");
    assert.equal(regexReplace("hello world", "(\\w+) (\\w+)", "\\2 \\1", ""), "world hello");
    assert.equal(regexReplace("Hello", "h", "j", "i"), "jello");
    assert.equal(regexReplace("a.b.c", ".", "-", "gq"), "a-b-c");
    assert.equal(regexReplace("one\ntwo", "^t", "T", "n"), "one\nTwo");
    assert.equal(regexReplace("one\ntwo", "^t", "T", ""), "one\ntwo");
    assert.equal(regexReplace("abc", "b", "\\\\", ""), "a\\c");
    assert.equal(regexReplace("abc", "b", "$1", ""), "a$1c");
  });

  it("refuses what cannot run in linear time with a 400 error", () => {
    for (const [pattern, message] of [
      ["(a)\\1", /back-references/],
      ["a(?=b)", /lookahead/],
      ["(?<=a)b", /lookahead/],
      ["a{256}", /repetition/],
      ["((((a{200}){200}){200}){200})", /too complex/],
      ["(a", /parentheses/],
      ["[a", /brackets/],
      ["a**", /quantifier/],
    ] as const) {
      assert.throws(() => regexTest("a", pattern, false), (err: unknown) => {
        assert.ok(err instanceof LiveSqlValidationError, String(err));
        assert.match(err.message, message);
        return true;
      });
    }
    assert.throws(() => regexReplace("a", "a", "b", "x"), LiveSqlValidationError);
    assert.throws(() => regexReplace("a", "a", "b", "z"), /invalid regular expression option/);
  });

  it("charges a global replacement for the bytes it builds, not once per match", () => {
    const n = 50_000;
    const out = runWithEvalLimits(DEFAULT_LIVE_EVAL_LIMITS, () =>
      regexReplace("a".repeat(n), "a", "b", "g")
    );
    assert.equal(out, "b".repeat(n));
    // The final size is still capped as one value.
    assert.throws(
      () =>
        runWithEvalLimits({ maxEvalMs: 0, maxValueBytes: 1024, maxBuiltBytes: 0 }, () =>
          regexReplace("a".repeat(600), "a", "bb", "g")
        ),
      (err: unknown) => err instanceof LiveQueryLimitError && err.limit === "maxValueBytes"
    );
  });

  it("never gives built bytes back within a slice", () => {
    assert.throws(
      () =>
        runWithEvalLimits({ maxEvalMs: 0, maxValueBytes: 0, maxBuiltBytes: 100 }, () => {
          chargeBuiltValue(80, "first");
          chargeBuiltValue(-80, "a negative size");
          chargeBuiltValue(80, "second");
        }),
      (err: unknown) => err instanceof LiveQueryLimitError && err.limit === "maxBuiltBytes"
    );
  });

  it("records at most nine groups, so many groups cannot exhaust memory", () => {
    const started = performance.now();
    const rssBefore = process.memoryUsage().rss;
    const out = runWithEvalLimits(DEFAULT_LIVE_EVAL_LIMITS, () =>
      regexReplace("a", "(a?)".repeat(3000), "<\\1>", "")
    );
    assert.equal(out, "<a>");
    // Every thread used to copy all 3,000 groups' slots: about 250 MB here.
    const grewMb = (process.memoryUsage().rss - rssBefore) / 1e6;
    assert.ok(grewMb < 100, `RSS grew ${grewMb.toFixed(0)} MB`);
    assert.equal(regexReplace("abcdefghijk", "(a)(b)(c)(d)(e)(f)(g)(h)(i)(j)(k)", "\\9\\1", ""), "ia");
    assert.ok(performance.now() - started < 1_000);
  });

  it("compiles repetitions of empty expressions without expanding them", () => {
    const started = performance.now();
    const bomb = "(?:(?:(?:(?:a{0}){255}){255}){255}){255}";
    assert.equal(runWithEvalLimits(DEFAULT_LIVE_EVAL_LIMITS, () => regexTest("", bomb, false)), true);
    assert.equal(regexReplace("xy", `x${bomb}y`, "z", ""), "z");
    assert.ok(performance.now() - started < 1_000);
  });

  it("reads \\0 as the start of an octal escape, like PostgreSQL", () => {
    // Answers from PostgreSQL 16.
    assert.equal(regexReplace("a\nb", "\\012", "X", "g"), "aXb");
    assert.equal(regexReplace("a!b", "\\041", "X", ""), "aXb");
    assert.equal(regexReplace("a!b", "\\0411", "X", ""), "a!b");
    assert.equal(regexReplace("a!1b", "\\0411", "X", ""), "aXb");
    assert.equal(regexReplace("a8", "\\08", "X", ""), "a8");
    assert.equal(regexTest("a", "\\08", false), false);
  });

  it("refuses class names that exist only on the object prototype", () => {
    for (const name of ["toString", "__proto__", "constructor", "hasOwnProperty"]) {
      for (const run of [() => regexTest("a", `[[:${name}:]]`, false), () => regexReplace("a", `[[:${name}:]]`, "b", "")]) {
        assert.throws(run, (err: unknown) => err instanceof LiveSqlValidationError && /invalid character class/.test(err.message), name);
      }
    }
  });

  it("checks a character against a long bracket expression in one search, not one scan per item", () => {
    // 100,000 repeats of [:alpha:] fit in one value, and each new character used to test
    // every repeat: 400 emoji took seconds without reaching the deadline.
    const posix = `[${"[:alpha:]".repeat(100_000)}]`;
    const emoji = Array.from({ length: 400 }, (_, i) => String.fromCodePoint(0x1f300 + i)).join("");
    const started = performance.now();
    assert.equal(runWithEvalLimits(DEFAULT_LIVE_EVAL_LIMITS, () => regexTest(emoji, posix, false)), false);
    assert.ok(performance.now() - started < DEFAULT_LIVE_EVAL_LIMITS.maxEvalMs, `${performance.now() - started} ms`);
    // Overlapping, unsorted and repeated items keep their meaning once merged.
    assert.ok(regexTest("d", "^[x-za-cb-e]$", false));
    assert.ok(regexTest("f", "^[a-cd-fz]$", false));
    assert.equal(regexTest("g", "^[a-cd-fz]$", false), false);
    assert.equal(regexTest("y", "^[a-cb-ez]$", false), false);
    assert.ok(regexTest("Y", "^[a-cb-ey]$", true));
    assert.equal(regexTest("d", "^[^x-za-cb-e]$", false), false);
    assert.ok(regexTest("7", "^[[:alpha:][:alpha:]0-9]$", false));
  });

  it("folds case in bracket expressions the way PostgreSQL does, not in the subject", () => {
    // [subject, pattern, s ~* pattern] from PostgreSQL 16 (UTF8). Each pattern character
    // brings its own lower and upper case; the subject is compared as written.
    const cases: Array<[string, string, boolean]> = [
      ["ς", "[σ]", false],
      ["ς", "σ", false],
      ["σ", "[ς]", false],
      ["σ", "ς", false],
      ["Σ", "[ς]", true],
      ["ς", "[Σ]", false],
      ["ς", "[^σ]", true],
      ["K", "[k]", true],
      ["k", "[K]", true],
      ["ſ", "[s]", false],
      ["s", "[ſ]", false],
      ["ſ", "s", false],
      ["a", "[[:upper:]]", true],
      ["A", "[[:lower:]]", true],
      ["1", "[[:upper:]]", false],
      ["a", "[^[:upper:]]", false],
      ["Σ", "[α-ω]", true],
      ["ς", "[α-ω]", true],
      ["Σ", "[ς-ς]", true],
      ["k", "[J-L]", true],
      ["ǅ", "ǆ", false],
      ["ǅ", "Ǆ", false],
      ["ǆ", "ǅ", true],
      ["Ǆ", "ǅ", true],
    ];
    for (const [s, p, ci] of cases) assert.equal(regexTest(s, p, true), ci, `${s} ~* '${p}'`);
    assert.equal(regexReplace("ςσΣ", "[σ]", "x", "gi"), "ςxx");
    assert.equal(regexReplace("ςσΣ", "ς", "x", "gi"), "xσx");
    assert.equal(regexReplace("ſsS", "[s]", "x", "gi"), "ſxx");
    // Folding a class that spans all of Unicode is charged like any other work.
    const wide = Array.from({ length: 40_000 }, (_, i) => `[\\x00-\\U0010FFFF]${"x".repeat(i % 3)}`).join("|");
    assert.throws(
      () => runWithEvalLimits(DEFAULT_LIVE_EVAL_LIMITS, () => regexTest("x", wide, true)),
      (err: unknown) => err instanceof LiveQueryLimitError,
    );
  });

  it("bounds Unicode transitions even when every DFA state already exists", () => {
    const pattern = "^.{200}.{190}$";
    assert.ok(regexTest("a".repeat(390), pattern, false));
    const before = cachedRegexBytesForTesting().bytes;
    for (let i = 0; i < 256; i++) {
      assert.ok(regexTest(String.fromCodePoint(0x4e00 + i).repeat(390), pattern, false));
    }
    assert.ok(cachedRegexBytesForTesting().bytes - before <= 4 * 1024 * 1024);
    assert.equal(regexTest("字".repeat(389), pattern, false), false);
  });

  it("keeps compiled patterns and their DFAs within one shared memory budget", () => {
    // Each pattern below builds a DFA of about 1,300 large states on this subject. The
    // cache used to keep every one of them after its query was gone (8 MB each).
    const collect = (): void => {
      const bun = (globalThis as { Bun?: { gc(sync: boolean): void } }).Bun;
      if (bun) return bun.gc(true);
      setFlagsFromString("--expose-gc");
      (runInNewContext("gc") as () => void)();
    };
    let seed = 1;
    const rnd = () => (seed = (seed * 1103515245 + 12345) & 0x7fffffff) / 0x7fffffff;
    const subject = Array.from({ length: 1401 }, () => (rnd() < 0.5 ? "a" : "b")).join("");
    collect();
    const heapBefore = process.memoryUsage().heapUsed;
    for (let p = 0; p < 16; p++) {
      const branches: string[] = [];
      for (let k = 0; branches.join("|").length < 2400; k++) branches.push(`a[ab]{11}z${p}x${k}`);
      runWithEvalLimits(DEFAULT_LIVE_EVAL_LIMITS, () =>
        regexTest(subject, `(?:${branches.join("|")})`, false)
      );
      const { bytes, max } = cachedRegexBytesForTesting();
      assert.ok(bytes <= max, `regex cache counts ${bytes} bytes, over ${max}`);
    }
    collect();
    const grewMb = (process.memoryUsage().heapUsed - heapBefore) / 1e6;
    assert.ok(grewMb < 60, `regex cache kept ${grewMb.toFixed(0)} MB`);
  });

  it("checks the size of an expanded replacement before building it", () => {
    assert.throws(
      () =>
        runWithEvalLimits(DEFAULT_LIVE_EVAL_LIMITS, () =>
          regexReplace("a".repeat(100_000), "a+", "\\&".repeat(10_000), "")
        ),
      (err: unknown) => err instanceof LiveQueryLimitError && err.limit === "maxValueBytes"
    );
  });

  it("checks a global replacement against what it builds, not the input it has yet to replace", () => {
    const limits = { maxEvalMs: 0, maxValueBytes: 6, maxBuiltBytes: 0 };
    // The first match grows by three characters, the five later ones are removed.
    assert.equal(
      runWithEvalLimits(limits, () => regexReplace("abbbbb", "(a)|b", "\\1\\1\\1\\1", "g")),
      "aaaa"
    );
    // A result over the cap is still refused.
    assert.throws(
      () => runWithEvalLimits(limits, () => regexReplace("abbbbb", "(a)|b", "\\1\\1\\1\\1\\1\\1\\1", "g")),
      (err: unknown) => err instanceof LiveQueryLimitError && err.limit === "maxValueBytes"
    );
  });

  it("bounds a quadratic global replacement in time even outside a request (WAL path)", () => {
    const limits = { ...DEFAULT_LIVE_EVAL_LIMITS, maxEvalMs: 100 };
    const started = performance.now();
    assert.throws(
      () =>
        withAmbientLiveEvalLimits(limits, () =>
          regexReplace("a".repeat(20_000), "a|a*b", "X", "g")
        ),
      (err: unknown) => err instanceof LiveQueryLimitError && err.limit === "maxEvalMs"
    );
    assert.ok(performance.now() - started < 1_000);
    // Short inputs are unaffected.
    assert.equal(regexReplace("aab", "a|a*b", "X", "g"), "X");
    assert.equal(regexReplace("aaa", "a|a*b", "X", "g"), "XXX");
  });

  it("keeps the cached DFA bounded across many different inputs", () => {
    // Needs about 2^13 DFA states, more than the cache holds.
    const pattern = "[ab]*a[ab]{12}$";
    let seed = 1;
    const rand = () => (seed = (seed * 1103515245 + 12345) & 0x7fffffff);
    for (let k = 0; k < 4; k++) {
      let s = "";
      for (let i = 0; i < 20_000; i++) s += (rand() >> 16) & 1 ? "a" : "b";
      regexTest(`${s}c`, pattern, false);
      assert.ok(
        reachableDfaStatesForTesting(pattern) <= 2_000,
        `reachable DFA states after input ${k + 1}: ${reachableDfaStatesForTesting(pattern)}`
      );
    }
    // Still answers correctly after the cache has been reset.
    assert.equal(regexTest(`${"b".repeat(30)}a${"b".repeat(12)}`, pattern, false), true);
    assert.equal(regexTest(`${"b".repeat(30)}a${"b".repeat(11)}`, pattern, false), false);
  });
});

describe("live SQL evaluation limits", () => {
  it("stops a synchronous slice at its deadline", () => {
    const started = performance.now();
    assert.throws(
      () =>
        runWithEvalLimits({ maxEvalMs: 50, maxValueBytes: 0, maxBuiltBytes: 0 }, () => {
          for (;;) chargeEvalSteps(64);
        }),
      (err: unknown) => err instanceof LiveQueryLimitError && err.limit === "maxEvalMs"
    );
    assert.ok(performance.now() - started < 500);
  });

  it("refuses an oversized value before building it, and caps what one slice builds", () => {
    const limits = { maxEvalMs: 0, maxValueBytes: 1024, maxBuiltBytes: 4096 };
    runWithEvalLimits(limits, () => chargeBuiltValue(1024, "repeat()"));
    assert.throws(
      () => runWithEvalLimits(limits, () => chargeBuiltValue(1025, "repeat()")),
      /repeat\(\) would build a value of 1025 bytes; the limit is 1 KiB/
    );
    assert.throws(
      () =>
        runWithEvalLimits(limits, () => {
          for (let i = 0; i < 5; i++) chargeBuiltValue(1000, "repeat()");
        }),
      (err: unknown) => err instanceof LiveQueryLimitError && err.limit === "maxBuiltBytes"
    );
  });

  it("scopes the value cap used for WAL changes to the caller's limits", () => {
    const big = { ...DEFAULT_LIVE_EVAL_LIMITS, maxValueBytes: 2 * 1024 * 1024 };
    const small = { ...DEFAULT_LIVE_EVAL_LIMITS, maxValueBytes: 1024 };
    const size = 1_500_000;
    withAmbientLiveEvalLimits(big, () => chargeBuiltValue(size, "repeat()"));
    assert.throws(
      () => withAmbientLiveEvalLimits(small, () => chargeBuiltValue(size, "repeat()")),
      (err: unknown) => err instanceof LiveQueryLimitError && err.limit === "maxValueBytes"
    );
    // Neither scope leaks: outside both, the defaults apply again.
    assert.throws(() => chargeBuiltValue(size, "repeat()"), LiveQueryLimitError);
    withAmbientLiveEvalLimits(big, () => chargeBuiltValue(size, "repeat()"));
  });
});

function inMemoryUsers(): SnapshotProvider {
  const users: RelationInfo = {
    oid: 7001,
    schema: "public",
    table: "users",
    replicaIdentity: "f",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
      { name: "name", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    ],
  };
  const rows: RowData[] = [
    { id: 1, name: "Alice" },
    { id: 2, name: "Bob" },
    { id: 3, name: "Cara" },
  ];
  // Stored values over the limit for built values: an array of 1.2 MB and a text of 1.1 MB.
  const docs: RelationInfo = {
    oid: 7002,
    schema: "public",
    table: "docs",
    replicaIdentity: "f",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
      { name: "parts", typeOid: 1009, typeName: "text", typeMod: -1, isKey: false, dimensions: 1 },
      { name: "body", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      { name: "doc", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false },
      { name: "list", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false },
    ],
  };
  const docRows: RowData[] = [
    {
      id: 1,
      parts: ["x".repeat(600_000), "y".repeat(600_000)],
      body: "z".repeat(1_100_000),
      // jsonb documents of 1.2 MB: an object with one large member, and an array of two.
      doc: JSON.stringify({ drop: 1, keep: "k".repeat(1_200_000) }),
      list: JSON.stringify(["x".repeat(600_000), "y".repeat(600_000), "small"]),
    },
  ];
  return {
    getRelationInfo: async (_schema, table) => (table === "users" ? users : table === "docs" ? docs : null),
    queryTableSnapshot: async (def) => {
      if (def.table === "users") return { relation: users, lsn: 10n, rows: [...rows] };
      if (def.table === "docs") return { relation: docs, lsn: 10n, rows: [...docRows] };
      throw new Error(`Relation "${def.schema}.${def.table}" does not exist`);
    },
  };
}

describe("the size of an exact number is the size of its digits", () => {
  it("counts a decimal that was computed like one that was read", () => {
    const read = PgNumeric.parse("9".repeat(60_000))!;
    const computed = read.add(PgNumeric.parse("0")!);
    assert.ok(approxValueBytes(read) >= 60_000);
    // A computed decimal holds its digits in one BigInt, not as text.
    assert.ok(approxValueBytes(computed) >= 60_000, String(approxValueBytes(computed)));
    assert.ok(approxValueBytes([computed, { a: computed }]) >= 120_000);
    assert.ok(approxValueBytes(PgNumeric.parse("1.50")!.add(PgNumeric.parse("1")!)) < 64);
  });

  it("counts the zeros a small decimal prints after its decimal point", () => {
    // One digit of coefficient, a thousand digits of text.
    const read = PgNumeric.parse("1e-1000")!;
    const computed = read.add(PgNumeric.parse("0")!);
    assert.equal(computed.toString().length, 1002);
    assert.ok(approxValueBytes(read) >= 1000, String(approxValueBytes(read)));
    assert.ok(approxValueBytes(computed) >= 1000, String(approxValueBytes(computed)));
    assert.ok(approxValueBytes(PgNumeric.parse(`0.${"0".repeat(999)}1`)!) >= 1000);
    assert.ok(approxValueBytes([computed, { a: computed }]) >= 2000);
    // A product adds the scales: 2,000 zeros from two factors of one digit each.
    assert.ok(approxValueBytes(read.mul(read)) >= 2000);
    assert.ok(approxValueBytes(PgNumeric.parse("0.05")!) < 64);
  });

  it("counts a wide integer inside a document by its digits, and an int8 as before", () => {
    assert.equal(approxValueBytes(9007199254740993n), 16);
    assert.ok(approxValueBytes(10n ** 50_000n) >= 50_000);
    assert.ok(approxValueBytes(-(10n ** 50_000n)) >= 50_000);
  });
});

describe("one /v1/query request cannot take the server down", () => {
  let server: RunningSlipstreamServer;

  before(async () => {
    server = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider: inMemoryUsers(),
    });
  });

  after(async () => {
    await server?.stop();
  });

  async function query(sql: string): Promise<{ status: number; body: string }> {
    const res = await fetch(`${server.url}/v1/query?offset=-1`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ sql }),
    });
    return { status: res.status, body: await res.text() };
  }

  /** Sends `sql` while polling `/v1/health`; returns the answer and the slowest health check. */
  async function underWatch(sql: string) {
    let worstHealthMs = 0;
    let watching = true;
    const watcher = (async () => {
      while (watching) {
        const t = performance.now();
        await fetch(`${server.url}/v1/health`).then((r) => r.text());
        worstHealthMs = Math.max(worstHealthMs, performance.now() - t);
        await new Promise((r) => setTimeout(r, 20));
      }
    })();
    const started = performance.now();
    const res = await query(sql);
    const answerMs = performance.now() - started;
    watching = false;
    await watcher;
    return { ...res, answerMs, worstHealthMs };
  }

  it("still answers ordinary queries, regular expressions included", async () => {
    const res = await query("select id, regexp_replace(name, '^(.)', '[\\1]') as tag from users where name ~* '^[ab]' order by id");
    assert.equal(res.status, 200, res.body);
    const rows = JSON.parse(res.body)
      .filter((m: { value?: unknown }) => m.value)
      .map((m: { value: { id: number; tag: string } }) => m.value);
    assert.deepEqual(
      rows.sort((x: { id: number }, y: { id: number }) => x.id - y.id),
      [
        { id: 1, tag: "[A]lice" },
        { id: 2, tag: "[B]ob" },
      ]
    );
  });

  it("charges concat_ws only for the separators it inserts", async () => {
    const res = await query("select concat_ws(repeat('x', 1048576), 'a') as v");
    assert.equal(res.status, 200, res.body);
    assert.ok(res.body.includes('"v":"a"'), res.body);
  });

  it("charges jsonb || only for the members the merged object keeps", async () => {
    // Both objects hold a 600 kB member under the same key; the result holds one of them.
    const res = await query(
      "select length((jsonb_build_object('a', repeat('x', 600000)) || jsonb_build_object('a', repeat('y', 600000)))->>'a') as n"
    );
    assert.equal(res.status, 200, res.body);
    assert.ok(res.body.includes('"n":600000'), res.body);
  });

  it("answers || of arrays, bytea and JSON text under the limit", async () => {
    const res = await query(
      "select array_length(ARRAY[repeat('x', 400000)] || ARRAY[repeat('y', 400000)], 1) as a, " +
        "length(repeat('x', 200000)::bytea || repeat('y', 200000)::bytea) as b, " +
        "length(to_json(repeat('x', 400000)) || repeat('y', 400000)) as j"
    );
    assert.equal(res.status, 200, res.body);
    assert.ok(res.body.includes('"a":2') && res.body.includes('"b":400000') && res.body.includes('"j":800002'), res.body);
  });

  it("answers a NULL array beside a stored array or element under the limit", async () => {
    const res = await query(
      "select array_length(parts[1:1] || NULL::text[], 1) as a, array_length(NULL::text[] || parts[2:2], 1) as b, " +
        "array_length(NULL::text[] || left(body, 500000), 1) as c, array_length(ARRAY[parts[1], 'k'], 1) as d from docs"
    );
    assert.equal(res.status, 200, res.body);
    assert.ok(res.body.includes('"a":1') && res.body.includes('"b":1') && res.body.includes('"c":1') && res.body.includes('"d":2'), res.body);
  });

  it("answers jsonb - a name or an index when what is left is under the limit", async () => {
    const res = await query(
      "select (doc - 'keep')::text as a, length((list - 0)::text) as b, length((list - 9)::text) as c, " +
        "length((doc - 'absent')::text) > 1200000 as d from docs"
    );
    assert.equal(res.status, 200, res.body);
    assert.ok(res.body.includes('"a":"{\\"drop\\": 1}"') && res.body.includes('"b":600013') && res.body.includes('"c":1200017') && res.body.includes('"d":true'), res.body);
  });

  it("returns the string unchanged from replace() with an empty search string, like PostgreSQL", async () => {
    const res = await query("select replace('abc', '', 'x') as a, replace('', '', 'y') as b");
    assert.equal(res.status, 200, res.body);
    assert.ok(res.body.includes('"a":"abc"') && res.body.includes('"b":""'), res.body);
  });

  it("pads by code point and charges the actual string length", async () => {
    const res = await query("select lpad('x', 4, '🙂a') as l, rpad('🙂', 4, 'ab') as r, lpad('🙂x', 1) as t");
    assert.equal(res.status, 200, res.body);
    assert.ok(res.body.includes('"l":"🙂a🙂x"') && res.body.includes('"r":"🙂aba"') && res.body.includes('"t":"🙂"'), res.body);
    const over = await query("select length(rpad('', 524289, '🙂')) as n");
    assert.equal(over.status, 400, over.body);
    assert.match(over.body, /SLIPSTREAM_LIVE_MAX_VALUE_BYTES/);
  });

  it("charges lpad and rpad for what they return when the fill is empty", async () => {
    const res = await query("select lpad('a', 1048577, '') as l, rpad('a', 1048577, '') as r");
    assert.equal(res.status, 200, res.body);
    assert.ok(res.body.includes('"l":"a"') && res.body.includes('"r":"a"'), res.body);
  });

  const a40b = `${"a".repeat(40)}b`;
  /** A RegExp: refused with a 400 whose message matches. "answered": a 200, in time. */
  const bombs: Array<[name: string, sql: string, expect: RegExp | "answered"]> = [
    ["regex with nested quantifiers", `select 1 as x where '${a40b}' ~ '^(a+)+$'`, "answered"],
    ["regexp_replace with nested quantifiers", `select regexp_replace('${a40b}', '(a+)+$', 'x') as x`, "answered"],
    ["regex back-reference", `select 1 as x where 'aa' ~ '(a)\\1'`, /back-references/],
    ["repeat() to 100 MB", "select length(repeat(repeat('a', 10000), 10000)) as n", /repeat\(\) would build/],
    ["lpad() to 200 million characters", "select length(lpad('', 200000000, 'a')) as n", /lpad\(\) would build/],
    ["string_agg over 100,000 rows", "select string_agg(repeat('x', 1000), ',') as s from generate_series(1, 100000) g", /SLIPSTREAM_LIVE_MAX_/],
    ["array_agg over 100,000 rows", "select array_agg(repeat('x', 1000)) as s from generate_series(1, 100000) g", /SLIPSTREAM_LIVE_MAX_/],
    ["array_agg of computed 60,000-digit decimals", "select array_agg(n + 0) as s from (select repeat('9', 60000)::numeric as n from generate_series(1, 20) g) q", /array_agg\(\) would build/],
    ["array_agg of 1,100 decimals of 1,000 zeros each", "select array_agg(1e-1000 + 0) as s from generate_series(1, 1100) g", /array_agg\(\) would build/],
    ["jsonb_agg of 1,100 decimals of 1,000 zeros each", "select jsonb_agg(n * 1) as s from (select 1e-1000::numeric as n from generate_series(1, 1100) g) q", /jsonb_agg\(\) would build/],
    ["string_agg of 1,100 decimals of 1,000 zeros each", "select length(string_agg((1e-1000 + g)::text, ',')) as n from generate_series(1, 1100) g", /string_agg\(\) would build/],
    ["jsonb_agg of computed 60,000-digit decimals", "select jsonb_agg(n * 1) as s from (select repeat('9', 60000)::numeric as n from generate_series(1, 20) g) q", /jsonb_agg\(\) would build/],
    ["recursive CTE doubling a string", "with recursive t(s) as (select 'a' union all select s || s from t) select length(s) as n from t", /would build|SLIPSTREAM_LIVE_MAX_|budget/],
    // Every form of || is charged before it builds: arrays, bytea and the text of a JSON value.
    ["array || array of two 600 kB strings", "select array_length(ARRAY[repeat('x', 600000)] || ARRAY[repeat('y', 600000)], 1) as n", /the \|\| operator would build/],
    ["array || a 600 kB element", "select array_length(ARRAY[repeat('x', 600000)] || repeat('y', 600000), 1) as n", /the \|\| operator would build/],
    ["a 600 kB element || array", "select array_length(repeat('y', 600000) || ARRAY[repeat('x', 600000)], 1) as n", /the \|\| operator would build/],
    ["bytea || bytea of 300 kB each", "select length(repeat('x', 300000)::bytea || repeat('y', 300000)::bytea) as n", /the \|\| operator would build/],
    ["the text of a json value || 600 kB of text", "select length(to_json(repeat('x', 600000)) || repeat('y', 600000)) as n", /the \|\| operator would build/],
    ["recursive CTE doubling an array", "with recursive t(a) as (select ARRAY[repeat('a', 1000)] union all select a || a from t) select array_length(a, 1) as n from t", /would build|SLIPSTREAM_LIVE_MAX_|budget/],
    // A NULL array beside an array or an element adds nothing, and the result is still a new array.
    ["a stored 1.2 MB array || a NULL array", "select array_length(parts || NULL::text[], 1) as n from docs", /the \|\| operator would build/],
    ["a NULL array || a stored 1.2 MB array", "select array_length(NULL::text[] || parts, 1) as n from docs", /the \|\| operator would build/],
    ["a NULL array || a stored 1.1 MB element", "select array_length(NULL::text[] || body, 1) as n from docs", /the \|\| operator would build/],
    ["a stored 1.1 MB element || a NULL array", "select array_length(body || NULL::text[], 1) as n from docs", /the \|\| operator would build/],
    // What jsonb - text, text[] or integer leaves is a new value too.
    ["a stored 1.2 MB jsonb object - a small member", "select length((doc - 'drop')::text) as n from docs", /the - operator would build/],
    ["a stored 1.2 MB jsonb object - an array of names", "select length((doc - ARRAY['drop', 'other'])::text) as n from docs", /the - operator would build/],
    ["a stored 1.2 MB jsonb array - a small string", "select length((list - 'small')::text) as n from docs", /the - operator would build/],
    ["a stored 1.2 MB jsonb array - its last element", "select length((list - 2)::text) as n from docs", /the - operator would build/],
    ["jsonb_build_array of a stored 1.1 MB text", "select length(jsonb_build_array(body)::text) as n from docs", /would build/],
    ["jsonb_build_object of a stored 1.1 MB text", "select length(jsonb_build_object('k', body)::text) as n from docs", /would build/],
    ["ARRAY[] of two 600 kB strings", "select array_length(ARRAY[repeat('x', 600000), repeat('y', 600000)], 1) as n", /ARRAY\[\] would build/],
    ["recursive CTE nesting an array in itself", "with recursive t(n, a) as (select 1, ARRAY['a'] union all select n + 1, ARRAY[a, a] from t where n < 40) select max(n) as n from t", /would build|SLIPSTREAM_LIVE_MAX_|budget|array dimensions/],
    ["LIKE with many wildcards over 100,000 rows", `select count(*) as n from generate_series(1, 100000) g where repeat('a', 2000) like '${"%a".repeat(12)}%b'`, /SLIPSTREAM_LIVE_MAX_/],
    ["window over 100,000 rows", "select g, sum(g) over (order by g) as s from generate_series(1, 100000) g", /SLIPSTREAM_LIVE_MAX_EVAL_MS/],
    ["a 100,000-item IN list", `select id from users where id in (${Array.from({ length: 100000 }, (_, i) => i).join(",")})`, /SLIPSTREAM_LIVE_MAX_SQL_BYTES/],
    ["20,000 output columns", `select ${Array.from({ length: 20000 }, (_, i) => `1 as c${i}`).join(", ")}`, /at most 1664 entries|parse nodes/],
  ];

  for (const [name, sql, expect] of bombs) {
    it(`survives ${name} and keeps serving`, async () => {
      const res = await underWatch(sql);
      if (expect === "answered") {
        // A pattern bomb is simply answered (no match), in linear time.
        assert.equal(res.status, 200, res.body);
      } else {
        assert.equal(res.status, 400, res.body);
        assert.match(JSON.parse(res.body).message, expect);
      }
      assert.ok(res.answerMs < 3_000, `answered after ${Math.round(res.answerMs)} ms`);
      assert.ok(res.worstHealthMs < 1_500, `health checks waited ${Math.round(res.worstHealthMs)} ms`);
    });
  }

  it("is still healthy afterwards", async () => {
    const res = await fetch(`${server.url}/v1/health`);
    assert.equal(res.status, 200);
    const again = await query("select count(*) as n from users");
    assert.equal(again.status, 200, again.body);
  });
});
