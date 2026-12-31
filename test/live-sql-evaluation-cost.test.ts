/** Live SQL evaluation whose cost used to grow with the query's constants or window size. */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { parseLiveSelect } from "../src/live/pg-ast.ts";
import {
  evalSqlExpr,
  evaluateAggregateCall,
  evaluateWindowCallForPartition,
  RowLayout,
} from "../src/live/sql-evaluator.ts";

/** Evaluates `expr` over one row whose column `x`, of the given type, is `value`. */
const evaluator = async (expr: string, typeName = "int4"): Promise<(value: unknown) => unknown> => {
  const { stmt } = await parseLiveSelect(`SELECT ${expr} AS v FROM t`);
  const target = stmt.targetList![0] as { ResTarget: { val: Parameters<typeof evalSqlExpr>[0] } };
  const layout = new RowLayout([{ tableAlias: "t", name: "x", index: 0, typeName }]);
  return (value) => evalSqlExpr(target.ResTarget.val, [value], { layout, params: [] });
};

describe("live SQL evaluation cost", () => {
  it("a long IN list of constants costs the same per row as a short one", async () => {
    const list = (n: number) => Array.from({ length: n }, (_, k) => k + 10).join(", ");
    const cost = async (n: number): Promise<number> => {
      const evaluate = await evaluator(`x IN (${list(n)})`);
      let best = Infinity;
      for (let round = 0; round < 5; round++) {
        const started = performance.now();
        for (let k = 0; k < 500; k++) evaluate(5);
        best = Math.min(best, performance.now() - started);
      }
      return best;
    };
    // Item by item, the long list costs about 400 times as much.
    assert.ok((await cost(4000)) < 20 * (await cost(10)));
  });

  it("a long IN list keeps NULL, bigint, float and mixed-type semantics", async () => {
    const numbers = await evaluator("x IN (1, 2, 3, 4, 5, 6, 7, 8.5, 9007199254740991)");
    assert.equal(numbers(3), true);
    assert.equal(numbers(3n), true);
    assert.equal(numbers(8.5), true);
    assert.equal(numbers("3"), true);
    assert.equal(numbers(9007199254740991n), true);
    assert.equal(numbers(9007199254740992n), false);
    assert.equal(numbers(NaN), false);
    assert.equal(numbers(null), null);
    const withNull = await evaluator("x NOT IN (1, 2, 3, 4, 5, 6, 7, NULL)");
    assert.equal(withNull(3), false);
    assert.equal(withNull(9), null);
    const text = await evaluator("x IN ('1', '2', '3', '4', '5', '6', '7', 'a')", "text");
    assert.equal(text("a"), true);
    assert.equal(text("01"), false);
    assert.equal(text(1), true);
    const mixed = await evaluator("x IN (1, '2', 3, 4, 5, 6, 7, 8)");
    assert.equal(mixed(2), true);
  });

  it("parses a timestamp constant once, not once per row", async () => {
    const evaluate = await evaluator(
      "x > '2024-01-01' AND x < '2025-01-01 00:00:00+00'::timestamptz",
      "timestamptz"
    );
    let parses = 0;
    const exec = RegExp.prototype.exec;
    RegExp.prototype.exec = function (text) {
      if (text === "2024-01-01" || text === "2025-01-01 00:00:00+00") parses++;
      return exec.call(this, text);
    };
    try {
      for (let k = 0; k < 100; k++) {
        assert.equal(evaluate(`2024-05-15 10:20:${10 + (k % 50)}+00`), true);
      }
    } finally {
      RegExp.prototype.exec = exec;
    }
    assert.ok(parses <= 2, `parsed ${parses} times`);
    assert.equal(evaluate("2023-12-31 23:59:59+00"), false);
    assert.equal(evaluate(null), null);
    assert.throws(await evaluator("x::timestamptz > '2024-01-01'").then((f) => () => f("no")), /invalid input syntax/);
  });

  describe("window aggregates over a frame that only grows", () => {
    type Call = Parameters<typeof evaluateAggregateCall>[0];
    const layout = new RowLayout([
      { tableAlias: "t", name: "k", index: 0, typeName: "int4" },
      { tableAlias: "t", name: "x", index: 1, typeName: "text" },
    ]);
    const ctx = { layout, params: [] };
    const windowCall = async (expr: string): Promise<Call> => {
      const { stmt } = await parseLiveSelect(`SELECT ${expr} FROM t`);
      return (stmt.targetList![0] as { ResTarget: { val: { FuncCall: Call } } }).ResTarget.val.FuncCall;
    };

    it("equals the aggregate over each row's own frame, to the last bit", async () => {
      const columns: Record<string, unknown[]> = {
        integers: [3, null, -1, 9007199254740991, 5, 5, 2, null, 7],
        bigints: [9007199254740993n, 1n, null, -9223372036854775808n, 2, 3n, 3n, 4n, 5n],
        floats: [0.1, 0.2, 0.3, null, 1e17, -1e17, 0.7, NaN, 1],
        integersThenFloats: [1, 2n, 3, 0.1, 0.2, 5, null, 1e-9, 4],
        booleans: [null, true, true, false, null, true, false, true, true],
        texts: ["b", "a", null, "c", "10", "9", "", "z", "a"],
        nulls: [null, null, null, null, null, null, null, null, null],
      };
      const keys = [1, 1, 2, 3, 3, 3, 4, 5, 5];
      const lastPeer = [1, 1, 2, 5, 5, 5, 6, 8, 8];
      const frames: [string, (i: number) => number][] = [
        ["ORDER BY k", (i) => lastPeer[i]!],
        ["", () => 8],
        ["ORDER BY k ROWS UNBOUNDED PRECEDING", (i) => i],
        ["ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", (i) => i],
        ["ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", (i) => lastPeer[i]!],
        ["ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", () => 8],
        ["ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING", (i) => Math.min(8, i + 1)],
      ];
      const aggregates = ["count(*)", "count(x)", "count(DISTINCT x)", "min(x)", "max(x)"];
      for (const [name, values] of Object.entries(columns)) {
        const tuples = values.map((value, i) => [keys[i], value]);
        const extra =
          name === "booleans" ? ["bool_and(x)", "bool_or(x)", "every(x)"] : name === "texts" ? [] : ["sum(x)", "avg(x)"];
        for (const aggregate of [...aggregates, ...extra]) {
          for (const filter of ["", " FILTER (WHERE k <> 1)"]) {
            for (const [frame, end] of frames) {
              const call = await windowCall(`${aggregate}${filter} OVER (${frame})`);
              const expected = tuples.map((_, i) =>
                evaluateAggregateCall(
                  { ...call, over: undefined },
                  tuples.slice(0, end(i) + 1).map((tuple) => ({ tuple, multiplicity: 1 })),
                  ctx
                )
              );
              assert.deepStrictEqual(
                evaluateWindowCallForPartition(call, call.over!, tuples, ctx),
                expected,
                `${aggregate}${filter} OVER (${frame}) on ${name}`
              );
            }
          }
        }
      }
    });

    it("takes time in proportion to the partition, not to its square", async () => {
      const call = await windowCall("sum(x) OVER (ORDER BY k)");
      const tuples = Array.from({ length: 16_000 }, (_, k) => [k, k]);
      const started = performance.now();
      const out = evaluateWindowCallForPartition(call, call.over!, tuples, ctx);
      const elapsed = performance.now() - started;
      // A sum of integers is a bigint, as in Postgres.
      assert.equal(out[15_999], 127_992_000n);
      // Was over 5 seconds; now a few milliseconds.
      assert.ok(elapsed < 1000, `${elapsed} ms`);
    });
  });
});
