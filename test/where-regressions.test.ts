/**
 * Regressions for WHERE-clause bugs found by the fuzzers in test/fuzz/.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { startElectricServer } from "../src/http/server.ts";
import type { RelationInfo } from "../src/types.ts";
import { compileWhereClause } from "../src/where/evaluator.ts";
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
    assert.equal(compileWhereClause("t ILIKE 'k'").evaluate({ id: "1", t: "\u212A" }, rel), false);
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
});
