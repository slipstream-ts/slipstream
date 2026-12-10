/**
 * Regressions for WHERE-clause bugs found by the fuzzers in test/fuzz/.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { startElectricServer } from "../src/http/server.ts";
import type { RelationInfo } from "../src/types.ts";
import { compileWhereClause, matchSqlLike } from "../src/where/evaluator.ts";
import { SqlSyntaxError } from "../src/where/lexer.ts";

const rel: RelationInfo = {
  oid: 9191,
  schema: "public",
  table: "items",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "t", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

describe("WHERE regressions found by fuzzing", () => {
  it("rejects unsupported functions at compile time instead of throwing per row", () => {
    assert.throws(() => compileWhereClause("left(t, 1) = 'a'"), SqlSyntaxError);
    assert.throws(() => compileWhereClause("md5(t) = 'x'"), SqlSyntaxError);
    // supported ones still compile, case-insensitively
    compileWhereClause("Lower(t) = 'a' AND coalesce(t, '') <> '' AND length(t) > 0");
  });

  it("a shape request with an unsupported function is a 400, not a server crash", async () => {
    const server = await startElectricServer({
      listenHttp: false,
      snapshotProvider: {
        async queryTableSnapshot() {
          return { relation: rel, lsn: 1n, rows: [{ id: "1", t: "abc" }] };
        },
      },
    });
    try {
      const res = await server.handler(
        new Request(`${server.url}/v1/shape?table=items&offset=-1&where=${encodeURIComponent("left(t, 1) = 'a'")}`)
      );
      assert.equal(res.status, 400);
      assert.match(await res.text(), /unsupported function/i);
    } finally {
      await server.stop();
    }
  });

  it("length() counts characters, not UTF-16 code units", () => {
    const f = compileWhereClause("length(t) = 2");
    assert.equal(f.evaluate({ id: "1", t: "a🙂" }, rel), true);
  });

  it("trim() stays linear on a long run of inner spaces", () => {
    const t = `  a${" ".repeat(200_000)}b  `;
    const filter = compileWhereClause("length(trim(t)) = 200002");
    const startedAt = performance.now();
    assert.equal(filter.evaluate({ id: "1", t }, rel), true);
    // The regex this replaced took over a second for 40,000 spaces.
    assert.ok(performance.now() - startedAt < 250);
  });

  it("trim() strips spaces only, like Postgres", () => {
    assert.equal(compileWhereClause("trim(t) = 'a'").evaluate({ id: "1", t: "  a " }, rel), true);
    assert.equal(compileWhereClause("trim(t) = 'a'").evaluate({ id: "1", t: "\ta" }, rel), false);
  });

  it("LIKE _ matches one character even when it is an emoji", () => {
    assert.equal(compileWhereClause("t LIKE 'a_'").evaluate({ id: "1", t: "a🙂" }, rel), true);
    assert.equal(compileWhereClause("t LIKE 'a__'").evaluate({ id: "1", t: "a🙂" }, rel), false);
    assert.equal(compileWhereClause("t LIKE '%__'").evaluate({ id: "1", t: "🙂" }, rel), false);
    assert.equal(compileWhereClause("t ILIKE 'A_'").evaluate({ id: "1", t: "a🙂" }, rel), true);
  });

  it("ILIKE does not apply full Unicode case folding (Postgres treats ſ and s as different)", () => {
    assert.equal(compileWhereClause("t ILIKE 's'").evaluate({ id: "1", t: "ſ" }, rel), false);
    // ILIKE compares lower() of both sides, and the Kelvin sign lowercases to k (checked against
    // Postgres 16 under libc and ICU; only a "C" ctype leaves it alone).
    assert.equal(compileWhereClause("t ILIKE 'k'").evaluate({ id: "1", t: "\u212A" }, rel), true);
    assert.equal(compileWhereClause("t ILIKE 'S'").evaluate({ id: "1", t: "s" }, rel), true);
  });

  it("LIKE patterns with thousands of wildcards match without building a giant regex", () => {
    // Each `_` used to expand to ~136 regex characters: 8,000 of them overflowed V8's
    // regex compiler, and the megabyte-long pattern ended up in the error message.
    for (const n of [8_000, 60_000]) {
      const filter = compileWhereClause(`t LIKE '${"_".repeat(n)}'`);
      assert.equal(filter.evaluate({ id: "1", t: "x".repeat(n) }, rel), true);
      assert.equal(filter.evaluate({ id: "1", t: "x".repeat(n - 1) }, rel), false);
    }
    // The classic backtracking pattern stays fast too.
    const started = performance.now();
    const many = compileWhereClause(`t LIKE '${"%a".repeat(30)}%b'`);
    assert.equal(many.evaluate({ id: "1", t: "a".repeat(5_000) }, rel), false);
    assert.ok(performance.now() - started < 2_000);
  });

  it("LIKE does not go quadratic when a long literal after % mismatches late", () => {
    // A matcher that retries the literal at every position needs n * n comparisons here:
    // with n = 20,000 that is seconds per row. Each case below is linear, or n * n / 32.
    const n = 20_000;
    const as = "a".repeat(n);
    const cases: Array<[input: string, pattern: string, expected: boolean]> = [
      [`${as}b`, `%${"a".repeat(n - 1)}cb`, false],
      [`${as}b`, `%${as}b`, true],
      [as, `%${"a".repeat(n / 2)}b%`, false],
      [`${as}b${as}`, `%${"a".repeat(n / 2)}b%`, true],
      [as, `%${"a_".repeat(n / 4)}b%`, false],
      [`${as}b`, `%${"a_".repeat(n / 4)}b%`, true],
      [as, `${"%a".repeat(n / 2)}%b`, false],
    ];
    const started = performance.now();
    for (const [input, pattern, expected] of cases) {
      assert.equal(matchSqlLike(input, pattern, false), expected);
    }
    assert.ok(performance.now() - started < 2_000, `took ${performance.now() - started} ms`);
  });

  it("LIKE segments between % may not overlap or run into the anchored ends", () => {
    assert.equal(matchSqlLike("aba", "%ab%ba%", false), false);
    assert.equal(matchSqlLike("abba", "%ab%ba%", false), true);
    assert.equal(matchSqlLike("aba", "ab%ba", false), false);
    assert.equal(matchSqlLike("abba", "ab%ba", false), true);
    assert.equal(matchSqlLike("aXa", "%a_%_a%", false), false);
    assert.equal(matchSqlLike("aXYa", "%a_%_a%", false), true);
    assert.equal(matchSqlLike("ab", "a%b%b", false), false);
    assert.equal(matchSqlLike("", "%", false), true);
    assert.equal(matchSqlLike("", "", false), true);
    assert.equal(matchSqlLike("a", "", false), false);
    assert.equal(matchSqlLike("", "_", false), false);
    assert.equal(matchSqlLike("%", "\\%", false), true);
    assert.equal(matchSqlLike("a", "\\%", false), false);
  });

  it("LIKE agrees with a straightforward reference matcher on random patterns", () => {
    // Reference: the textbook dynamic programme over (pattern, input), by code point.
    const fold = (ch: string) => {
      if (ch.length !== 1) return ch;
      const upper = ch.toUpperCase();
      if (upper.length !== 1) return ch;
      return ch.charCodeAt(0) >= 128 && upper.charCodeAt(0) < 128 ? ch : upper;
    };
    const reference = (input: string, pattern: string, ci: boolean): boolean => {
      const s = Array.from(input);
      const p = Array.from(pattern);
      const tokens: Array<{ kind: "lit" | "one" | "run"; ch?: string }> = [];
      for (let i = 0; i < p.length; i++) {
        if (p[i] === "\\" && i + 1 < p.length) tokens.push({ kind: "lit", ch: p[++i] });
        else if (p[i] === "%") tokens.push({ kind: "run" });
        else if (p[i] === "_") tokens.push({ kind: "one" });
        else tokens.push({ kind: "lit", ch: p[i] });
      }
      let row = new Array<boolean>(s.length + 1).fill(false);
      row[0] = true;
      for (const tok of tokens) {
        const next = new Array<boolean>(s.length + 1).fill(false);
        if (tok.kind === "run") {
          let seen = false;
          for (let j = 0; j <= s.length; j++) {
            seen ||= row[j]!;
            next[j] = seen;
          }
        } else {
          for (let j = 1; j <= s.length; j++) {
            const same =
              tok.kind === "one" ||
              (ci ? fold(tok.ch!) === fold(s[j - 1]!) : tok.ch === s[j - 1]);
            next[j] = row[j - 1]! && same;
          }
        }
        row = next;
      }
      return row[s.length]!;
    };

    // Deterministic generator, so a failure reproduces.
    let seed = 0x2f6e2b1;
    const rand = (n: number) => {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      return seed % n;
    };
    const alphabet = ["a", "b", "A", "🙂", "é", "ſ"];
    const randomText = (len: number) =>
      Array.from({ length: len }, () => alphabet[rand(alphabet.length)]!).join("");

    let matched = 0;
    for (let round = 0; round < 6_000; round++) {
      // Lengths cross the 32 and 64 element word boundaries of the wildcard automaton.
      const text = randomText(rand(round % 5 === 0 ? 140 : 12));
      let pattern: string;
      if (rand(3) === 0) {
        pattern = Array.from({ length: rand(10) }, () => {
          const r = rand(10);
          if (r < 2) return "%";
          if (r < 4) return "_";
          if (r === 4) return rand(2) ? "\\_" : "\\%";
          return alphabet[rand(alphabet.length)]!;
        }).join("");
      } else {
        // Derived from the text, so that most patterns nearly match: blank out characters,
        // cut pieces out behind a %, and sometimes break one character.
        const chars = Array.from(text);
        const wildcardRate = 2 + rand(8);
        pattern = "";
        for (let i = 0; i < chars.length; i++) {
          const r = rand(40);
          if (r === 0) {
            pattern += "%";
            i += rand(4);
          } else if (r === 1) {
            pattern += "%";
            i--;
          } else if (r === 2 && rand(4) === 0) {
            pattern += "b";
          } else if (rand(wildcardRate) === 0) {
            pattern += "_";
          } else {
            pattern += chars[i];
          }
        }
        if (rand(6) === 0) pattern += "%";
      }
      for (const ci of [false, true]) {
        const expected = reference(text, pattern, ci);
        if (expected) matched++;
        assert.equal(
          matchSqlLike(text, pattern, ci),
          expected,
          `${JSON.stringify(text)} ${ci ? "ILIKE" : "LIKE"} ${JSON.stringify(pattern)}`
        );
      }
    }
    // The generator has to exercise both outcomes to mean anything.
    assert.ok(matched > 1_500, `only ${matched} matches`);
  });
});
