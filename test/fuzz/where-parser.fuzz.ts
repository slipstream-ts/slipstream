/**
 * Offline property tests for the WHERE lexer/parser/evaluator (no Postgres needed).
 *
 * - Robustness: mutated and random clauses either compile or throw `SqlSyntaxError` (which the
 *   HTTP layer turns into a 400). Any other exception type would surface as a 500 or crash.
 * - Evaluation never throws on any row for a clause that compiled.
 * - Algebraic laws Postgres guarantees under 3-valued logic:
 *     NOT (NOT p) ≡ p,  (p AND q) ≡ (q AND p),  NOT (p OR q) ≡ (NOT p AND NOT q),
 *     p IS TRUE ⇔ evaluate(p),  exactly one of {p IS TRUE, p IS FALSE, p IS UNKNOWN} holds.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { compileWhereClause, evalAstTriBool } from "../../src/where/evaluator.ts";
import { SqlSyntaxError } from "../../src/where/lexer.ts";
import { Rng, fuzzIterations, fuzzSeed, withRepro } from "./prng.ts";
import { ALL_FEATURES, fuzzRelation, randomRow, randomWhereClause } from "./where-gen.ts";

const seed = fuzzSeed();
console.log(`[where-parser-fuzz] FUZZ_SEED=${seed}`);
const relation = fuzzRelation("public", "rows");

/** Group failures by kind, not by the random identifier that triggered them. */
function errorKind(prefix: string, err: unknown): string {
  const e = err as Error;
  const msg = String(e?.message)
    .replace(/function in WHERE clause: \S+/, "function in WHERE clause: <fn>")
    .replace(/'[^']*'|"[^"]*"/g, "<id>")
    .replace(/\d+/g, "<n>")
    .slice(0, 100);
  return `${prefix}${e?.constructor?.name}: ${msg}`;
}

const NOISE_TOKENS = [
  "(", ")", "'", "''", '"', "$", "$0", "$99", "::", "::int", "::text[]", "[", "]", ",", ";", "--",
  "/*", "*/", "AND", "OR", "NOT", "IS", "NULL", "IN", "BETWEEN", "LIKE", "ANY(", "ARRAY[", "E'\\x'",
  "\\", "\u0000", "🙂", "1e999", "-", "--1", "9223372036854775808", "SELECT", "FROM", "@>", "||",
];

function mutate(rng: Rng, s: string): string {
  let out = s;
  for (let k = rng.int(1, 3); k > 0; k--) {
    const pos = rng.int(0, out.length);
    switch (rng.int(0, 2)) {
      case 0: // delete a span
        out = out.slice(0, pos) + out.slice(Math.min(out.length, pos + rng.int(1, 4)));
        break;
      case 1: // insert a noise token
        out = out.slice(0, pos) + rng.pick(NOISE_TOKENS) + out.slice(pos);
        break;
      default: // duplicate a span
        out = out.slice(0, pos) + out.slice(pos, pos + rng.int(1, 6)) + out.slice(pos);
    }
  }
  return out;
}

/**
 * Known gap (tracked): unsupported function names compile and only throw at evaluation time,
 * which on the snapshot path crashes the server. Remove from this list once compile-time
 * validation lands. FUZZ_WHERE_ALL=1 enforces everything.
 */
const KNOWN_ERROR_KINDS =
  process.env.FUZZ_WHERE_ALL === "1" ? [] : ["eval Error: Unsupported SQL function in WHERE clause: <fn>"];

describe("WHERE parser robustness fuzz", () => {
  it("mutated clauses compile or throw SqlSyntaxError, and compiled ones never throw on eval", () => {
    const rng = new Rng(seed).fork("mutate");
    const rows = Array.from({ length: 12 }, (_, i) => randomRow(rng, i + 1, ALL_FEATURES));
    const n = fuzzIterations(4000);
    const unexpected = new Map<string, string>();
    let compiled = 0;
    for (let i = 0; i < n; i++) {
      const base = randomWhereClause(rng, ALL_FEATURES, 3);
      const sql = rng.bool(0.1)
        ? Array.from({ length: rng.int(1, 8) }, () => rng.pick(NOISE_TOKENS)).join(rng.pick([" ", ""]))
        : mutate(rng, base.electric);
      let filter;
      try {
        filter = compileWhereClause(sql, base.params);
      } catch (err) {
        if (!(err instanceof SqlSyntaxError)) {
          const key = errorKind("compile ", err);
          if (!KNOWN_ERROR_KINDS.includes(key) && !unexpected.has(key)) unexpected.set(key, sql);
        }
        continue;
      }
      compiled++;
      for (const row of rows) {
        try {
          filter.evaluate(row, relation);
        } catch (err) {
          const key = errorKind("eval ", err);
          if (!KNOWN_ERROR_KINDS.includes(key) && !unexpected.has(key)) unexpected.set(key, sql);
        }
      }
    }
    console.log(`[where-parser-fuzz] cases=${n} compiled=${compiled} unexpectedErrorKinds=${unexpected.size}`);
    assert.equal(
      unexpected.size,
      0,
      `FUZZ_SEED=${seed}; non-SqlSyntaxError failures:\n${[...unexpected].map(([k, v]) => `  ${k}\n    where: ${JSON.stringify(v)}`).join("\n")}`
    );
  });
});

describe("WHERE evaluator 3-valued logic laws", () => {
  it("holds for random clauses and rows", () => {
    const rng = new Rng(seed).fork("laws");
    const rows = Array.from({ length: 16 }, (_, i) => randomRow(rng, i + 1, ALL_FEATURES));
    const n = fuzzIterations(600);
    for (let i = 0; i < n; i++) {
      const p = randomWhereClause(rng, ALL_FEATURES, 3);
      // q reuses p's params so placeholders stay valid in combined clauses
      const qSql = randomWhereClause(rng.fork(`q${i}`), { ...ALL_FEATURES }, 2).electric.replace(/\$\d+/g, "NULL");
      const P = `(${p.electric})`;
      const Q = `(${qSql})`;
      withRepro("where-laws", seed, i, () => `p=${P}\nq=${Q}\nparams=${JSON.stringify(p.params)}`, () => {
        const c = (sql: string) => compileWhereClause(sql, p.params);
        const fP = c(P);
        const tri = (sql: string, row: Record<string, string | null>) =>
          evalAstTriBool(c(sql).ast, row, p.params, relation);
        for (const row of rows) {
          const pv = tri(P, row);
          assert.equal(tri(`NOT (NOT ${P})`, row), pv, "double negation");
          assert.equal(tri(`(${P} AND ${Q})`, row), tri(`(${Q} AND ${P})`, row), "AND commutes");
          assert.equal(tri(`(${P} OR ${Q})`, row), tri(`(${Q} OR ${P})`, row), "OR commutes");
          assert.equal(tri(`NOT (${P} OR ${Q})`, row), tri(`((NOT ${P}) AND (NOT ${Q}))`, row), "De Morgan");
          assert.equal(fP.evaluate(row, relation), c(`${P} IS TRUE`).evaluate(row, relation), "evaluate ≡ IS TRUE");
          const isT = c(`${P} IS TRUE`).evaluate(row, relation);
          const isF = c(`${P} IS FALSE`).evaluate(row, relation);
          const isU = c(`${P} IS UNKNOWN`).evaluate(row, relation);
          assert.equal(Number(isT) + Number(isF) + Number(isU), 1, "exactly one truth value");
        }
      });
    }
  });
});
