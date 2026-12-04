/**
 * Ported directly from upstream ElectricSQL:
 * - `packages/sync-service/test/electric/replication/eval/runner_test.exs`
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import type { RelationInfo } from "../src/types.ts";
import { compileWhereClause } from "../src/where/evaluator.ts";

const evalRel: RelationInfo = {
  oid: 9500,
  schema: "public",
  table: "eval_tbl",
  replicaIdentity: "d",
  columns: [
    { name: "test", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "foo", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "bar", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "x", typeOid: 1007, typeName: "int4", typeMod: -1, dimensions: 1, isKey: false },
    { name: "y", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "value", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "num_val", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "divisor", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "dt", typeOid: 1082, typeName: "date", typeMod: -1, isKey: false },
  ],
};

describe("Upstream Port: Electric.Replication.Eval.RunnerTest (runner_test.exs)", () => {
  it("evaluates constant casts, OR/IN with NULLs, nested ARRAY[...] literals, and array || concatenation", () => {
    assert.equal(compileWhereClause("1::boolean").evaluate({}, evalRel), true);
    assert.equal(compileWhereClause("0::boolean").evaluate({}, evalRel), false);

    const orExpr = compileWhereClause("foo = 1 OR bar = 1");
    assert.equal(orExpr.evaluate({ foo: "1", bar: null }, evalRel), true);
    assert.equal(orExpr.evaluate({ foo: null, bar: "1" }, evalRel), true);
    assert.equal(orExpr.evaluate({ foo: "2", bar: null }, evalRel), false);
    assert.equal(orExpr.evaluate({ foo: null, bar: "2" }, evalRel), false);

    assert.equal(compileWhereClause("1 IN (NULL, 1)").evaluate({}, evalRel), true);
    assert.equal(compileWhereClause("2 IN (1, NULL)").evaluate({}, evalRel), false);
    assert.equal(compileWhereClause("NULL IN (NULL, 1)").evaluate({}, evalRel), false);

    assert.equal(
      compileWhereClause("x @> ARRAY[y]").evaluate(
        { x: "{1,2}", y: "1" },
        evalRel
      ),
      true
    );
    assert.equal(
      compileWhereClause("x @> ARRAY[y]").evaluate(
        { x: null, y: "1" },
        evalRel
      ),
      false
    );
    assert.equal(
      compileWhereClause("(ARRAY[1] || ARRAY[2]) = x").evaluate(
        { x: "{1,2}" },
        evalRel
      ),
      true
    );
  });

  it("supports lazy short-circuiting COALESCE, GREATEST, LEAST, typed date literals, CONCAT, and function-style ILIKE()", () => {
    // COALESCE short-circuits `1 / divisor` when `num_val` or an earlier fallback is non-null!
    const coalesceExpr = compileWhereClause(
      `coalesce("num_val", 1, 1 / "divisor") = 1`
    );
    assert.equal(
      coalesceExpr.evaluate({ num_val: null, divisor: "0" }, evalRel),
      true
    );

    const greatestExpr = compileWhereClause(
      `greatest("num_val", 2, 3, NULL::int4) = 4`
    );
    assert.equal(greatestExpr.evaluate({ num_val: "4" }, evalRel), true);
    assert.equal(greatestExpr.evaluate({ num_val: null }, evalRel), false);

    const leastDateExpr = compileWhereClause(
      `least("dt", date '2024-01-02', NULL::date) = '2024-01-01'`
    );
    assert.equal(leastDateExpr.evaluate({ dt: "2024-01-01" }, evalRel), true);
    assert.equal(leastDateExpr.evaluate({ dt: null }, evalRel), false);

    const ilikeConcatExpr = compileWhereClause(
      `ilike(concat('%', "value", '%'), '%foo%')`
    );
    assert.equal(ilikeConcatExpr.evaluate({ value: "FOO" }, evalRel), true);
    assert.equal(ilikeConcatExpr.evaluate({ value: "bar" }, evalRel), false);

    // `'a' || NULL::text || 'b'` evaluates to NULL (strict), whereas `concat('a', NULL::text, 'b')` = 'ab'
    assert.equal(
      compileWhereClause(`('a' || NULL::text || 'b') = 'ab'`).evaluate({}, evalRel),
      false
    );
    assert.equal(
      compileWhereClause(`concat('a', NULL::text, 'b') = 'ab'`).evaluate({}, evalRel),
      true
    );
  });
});
