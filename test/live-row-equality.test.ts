import assert from "node:assert/strict";
import { it } from "node:test";
import { canonicalValueKey, shallowEqualRows } from "../src/live/sql-evaluator.ts";
import { JSON_NULL } from "../src/pg/oids.ts";

it("preserves canonical SQL equality when comparing live rows", () => {
  const values = [
    null, undefined, JSON_NULL, true, false, 0, -0, NaN, 1, 1n, "1",
    "", "x".repeat(8192), "a\nb", "a\\nb", [1, null], [1n, null],
    { a: 1, b: 2 }, { b: 2, a: 1n }, new Date(0), new Date(1),
  ];
  for (const a of values) {
    for (const b of values) {
      assert.equal(
        shallowEqualRows({ id: "1", value: a }, { value: b, id: "1" }),
        canonicalValueKey(a) === canonicalValueKey(b)
      );
    }
  }
  assert.equal(shallowEqualRows({ id: "1" }, { id: "1", extra: null }), false);
});
