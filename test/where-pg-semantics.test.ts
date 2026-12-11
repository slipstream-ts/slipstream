/**
 * The WHERE evaluator must select exactly the rows Postgres selects (issue #17). These cover
 * the number, text-ordering and collation divergences found by test/fuzz/where-differential.
 *
 * The live section checks the catalog collation lookup and the 400 for text ordering under a
 * non-"C" collation against a real Postgres.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { startElectricServer, type RunningElectricServer } from "../src/http/server.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import type { PgCollationInfo, RelationInfo, RowData } from "../src/types.ts";
import { compileWhereClause } from "../src/where/evaluator.ts";
import {
  buildMoveOutPatterns,
  compileSubqueryPlan,
  computeRowSubqueryMetadata,
  doesTagMatchPattern,
  makeSubqueryValueHash,
} from "../src/engine/subquery-tags.ts";
import { PgNumeric, compareCodePoints, formatPgFloat } from "../src/where/numeric.ts";
import { toFloatValue } from "../src/where/typing.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const C: PgCollationInfo = { name: "C", byteOrder: true, asciiCase: true, deterministic: true };
const EN_US: PgCollationInfo = {
  name: "en_US.utf8",
  byteOrder: false,
  asciiCase: false,
  deterministic: true,
};

function relation(textCollation: PgCollationInfo = C, dbDefault: PgCollationInfo = C): RelationInfo {
  const col = (name: string, typeOid: number, typeName: string) => ({
    name,
    typeOid,
    typeName,
    typeMod: -1,
    isKey: name === "id",
    ...(name === "id" ? { pkIndex: 0 } : {}),
  });
  return {
    oid: 7001,
    schema: "public",
    table: "t",
    replicaIdentity: "f",
    defaultCollation: dbDefault,
    columns: [
      col("id", 23, "int4"),
      col("i", 23, "int4"),
      col("b", 20, "int8"),
      col("f", 701, "float8"),
      col("r", 700, "float4"),
      col("n", 1700, "numeric"),
      { ...col("t", 25, "text"), collation: textCollation },
      col("u", 2950, "uuid"),
      col("ts", 1114, "timestamp"),
      { ...col("status", 99999, "mood"), isBuiltinType: false, isEnum: true },
      { ...col("price", 99998, "price"), isBuiltinType: false }, // a domain over numeric
    ],
  };
}

const rel = relation();

function matches(where: string, row: RowData, params?: Record<string, string>, r = rel): boolean {
  return compileWhereClause(where, params).evaluate({ id: "1", ...row }, r);
}

describe("WHERE evaluator: Postgres number semantics (#17)", () => {
  it("integer / truncates toward zero and % is the integer remainder", () => {
    assert.equal(matches("i / 2 = 1", { i: "3" }), true);
    assert.equal(matches("i / 2 = -1", { i: "-3" }), true);
    assert.equal(matches("i % 3 = -1", { i: "-7" }), true);
    assert.equal(matches("3 / 2 = 1", {}), true);
    assert.equal(matches("(i / 2) * 2 = i", { i: "5" }), false);
    // a numeric operand makes it numeric division
    assert.equal(matches("i / 2.0 = 1.5", { i: "3" }), true);
    // a float operand makes it float division
    assert.equal(matches("i / f = 1.5", { i: "3", f: "2" }), true);
  });

  it("int8 stays exact past 2^53", () => {
    assert.equal(matches("b % 2 = 1", { b: "9007199254740993" }), true);
    assert.equal(matches("b = 9007199254740992", { b: "9007199254740993" }), false);
    assert.equal(matches("b > $1", { b: "9007199254740993" }, { "1": "9007199254740992" }), true);
    assert.equal(matches("b + 1 = 9007199254740994", { b: "9007199254740993" }), true);
    assert.equal(matches("i * 4000000000 = 12000000000000000", { i: "3000000" }), true);
  });

  it("numeric arithmetic is exact decimal", () => {
    assert.equal(matches("n * n = 0.01", { n: "0.10" }), true);
    assert.equal(matches("n + 0.2 = 0.3", { n: "0.1" }), true);
    assert.equal(matches("n = 1000000000000000000001", { n: "1000000000000000000001" }), true);
    assert.equal(matches("n > 1000000000000000000000", { n: "1000000000000000000001" }), true);
    assert.equal(matches("n % 2 = 1", { n: "1000000000000000000001" }), true);
    // numeric compared with float8 is compared as float8: 0.010 vs 0.010000000000000002
    assert.equal(matches("n * n >= f * f", { n: "0.10", f: "0.1" }), false);
  });

  it("numeric division uses Postgres' result scale", () => {
    // 1/3 has 20 digits in Postgres (select_div_scale)
    assert.equal(matches("(n / 3)::text = '0.33333333333333333333'", { n: "1" }), true);
    assert.equal(matches("(n / 7)::text = '1.4285714285714286'", { n: "10" }), true);
    assert.equal(matches("n / 3 * 3 = 1", { n: "1" }), false);
    assert.equal(PgNumeric.parse("2")!.div(PgNumeric.parse("3")!)!.toString(), "0.66666666666666666667");
    assert.equal(PgNumeric.parse("1.50")!.mul(PgNumeric.parse("2")!)!.toString(), "3.00");
    assert.equal(PgNumeric.parse("-7.5")!.mod(PgNumeric.parse("2")!)!.toString(), "-1.5");
  });

  it("NaN equals NaN and sorts above everything, for float and numeric", () => {
    assert.equal(matches("f = f", { f: "NaN" }), true);
    assert.equal(matches("f > 1e300", { f: "NaN" }), true);
    assert.equal(matches("-3 >= f", { f: "NaN" }), false);
    assert.equal(matches("f >= f - f", { f: "-Infinity" }), false);
    assert.equal(matches("f > 'Infinity'", { f: "NaN" }), true);
    assert.equal(matches("n > 'Infinity'", { n: "NaN" }), true);
    assert.equal(matches("n = 'NaN'", { n: "NaN" }), true);
    assert.equal(matches("greatest(f, 1) = f", { f: "NaN" }), true);
  });

  it("float4 values compare as float4, then widen to float8", () => {
    assert.equal(matches("r = 0.1", { r: "0.1" }), false); // float4 0.1 != float8 0.1
    assert.equal(matches("r = '0.1'", { r: "0.1" }), true); // the literal is read as float4
  });

  it("casts round like Postgres", () => {
    assert.equal(matches("f::int = 2", { f: "2.5" }), true); // half to even
    assert.equal(matches("f::int = 4", { f: "3.5" }), true);
    assert.equal(matches("n::int = 3", { n: "2.5" }), true); // half away from zero
    assert.equal(matches("n::int = -3", { n: "-2.5" }), true);
    assert.equal(matches("f::numeric = 0.1", { f: "0.1" }), true);
  });

  it("number-to-text matches Postgres output", () => {
    assert.equal(matches("'x' || n = 'x1.50'", { n: "1.50" }), true);
    assert.equal(matches("f::text = '1e+15'", { f: "1e+15" }), true);
    assert.equal(matches("f::text = '1e-05'", { f: "0.00001" }), true);
    assert.equal(formatPgFloat(123456789012345), "123456789012345");
    assert.equal(formatPgFloat(0.0001), "0.0001");
    assert.equal(formatPgFloat(-0), "-0");
    assert.equal(formatPgFloat(Math.fround(0.1), true), "0.1");
  });
});

describe("WHERE evaluator: result types of functions and IN lists (#27 review)", () => {
  it("NULLIF returns its first argument promoted to the comparison type", () => {
    assert.equal(matches("nullif(i, 0.5) / 2 = 1.5", { i: "3" }), true);
    assert.equal(matches("nullif(i, 3) IS NULL", { i: "3" }), true);
  });

  it("greatest/least/coalesce return the common type", () => {
    assert.equal(matches("greatest(n, f)::text = '2.5'", { n: "2.50", f: "0" }), true);
    assert.equal(matches("least(n, f)::text = '0'", { n: "2.50", f: "0" }), true);
    assert.equal(matches("greatest(i, n)::text = '5'", { i: "5", n: "2.50" }), true);
    assert.equal(matches("coalesce(i, 0.5) / 2 = 1.5", { i: "3" }), true);
  });

  it("IN items that reference a column are compared on their own", () => {
    // int8 vs int stays exact even though f (float8) is in the same list
    assert.equal(matches("b IN (9007199254740992, f)", { b: "9007199254740993", f: "0" }), false);
    assert.equal(matches("b NOT IN (9007199254740992, f)", { b: "9007199254740993", f: "0" }), true);
    assert.equal(matches("b IN (9007199254740993, f)", { b: "9007199254740993", f: "0" }), true);
  });

  it("real stays real in coalesce/greatest/least and multi-item IN lists (second review)", () => {
    assert.equal(matches("coalesce(r, 0.1)::text = '0.1'", { r: "0.1" }), true);
    assert.equal(matches("greatest(r, 0.1)::text = '0.1'", { r: "0.1" }), true);
    assert.equal(matches("least(r, 1)::text = '0.1'", { r: "0.1" }), true);
    assert.equal(matches("nullif(r, 0.2)::text = '0.1'", { r: "0.1" }), true);
    // one constant item is a plain `=` (real vs numeric compares as float8); two make an array
    assert.equal(matches("r IN (0.1)", { r: "0.1" }), false);
    assert.equal(matches("r IN (0.1, 0.2)", { r: "0.1" }), true);
    assert.equal(matches("r = ANY(ARRAY[0.1, 0.2])", { r: "0.1" }), false);
    assert.equal(matches("r = ANY(ARRAY[r, 0.2])", { r: "0.1" }), true);
  });

  it("-9223372036854775808 is an int8 literal (second review)", () => {
    assert.equal(matches("-9223372036854775808 / 3 = -3074457345618258602", {}), true);
    assert.equal(matches("-(9223372036854775808) / 3 = -3074457345618258602", {}), true);
    assert.equal(matches("b = -9223372036854775808", { b: "-9223372036854775808" }), true);
  });

  it("numeric subquery keys match the dependency's printed scale or the trimmed value", () => {
    const f = compileWhereClause("n IN (SELECT n FROM child)");
    const run = (n: string, keys: string[]) =>
      f.evaluate({ id: "1", n }, rel, new Map([[0, new Set(keys)]]));
    assert.equal(run("1.50", ["v:1.5"]), true);
    assert.equal(run("1.50", ["v:1.50"]), true);
    assert.equal(run("1.50", ["v:1.6"]), false);
  });

  it("float subquery keys use Postgres float output (third review)", () => {
    const run = (where: string, row: RowData, keys: string[]) =>
      compileWhereClause(where).evaluate({ id: "1", ...row }, rel, new Map([[0, new Set(keys)]]));
    assert.equal(run("r IN (SELECT r FROM child)", { r: "0.1" }, ["v:0.1"]), true);
    assert.equal(run("f IN (SELECT f FROM child)", { f: "1e+15" }, ["v:1e+15"]), true);
    assert.equal(run("(r, i) IN (SELECT r, i FROM child)", { r: "0.1", i: "2" }, ['["v:0.1","v:2"]']), true);
    assert.equal(run("r IN (SELECT r FROM child)", { r: "0.2" }, ["v:0.1"]), false);
  });

  it("numeric array casts keep exact elements (third review)", () => {
    assert.equal(matches("n = ANY('{9007199254740993}'::numeric[])", { n: "9007199254740993" }), true);
    assert.equal(matches("n = ANY('{9007199254740992}'::numeric[])", { n: "9007199254740993" }), false);
    assert.equal(matches("n = ANY(ARRAY[1.50, 2]::numeric[])", { n: "1.5" }), true);
    assert.equal(matches("r = ANY('{0.1}'::float4[])", { r: "0.1" }), true);
  });

  it("array casts, containment and unary plus (fourth review)", () => {
    assert.equal(matches("ARRAY[0.1]::float4[] = '{0.1}'::float4[]", {}), true);
    assert.equal(matches("ARRAY[0.1]::float8[] = '{0.1}'::float8[]", {}), true);
    assert.equal(matches("'{1.50}'::numeric[] @> '{1.5}'::numeric[]", {}), true);
    assert.equal(matches("'{1.5}'::numeric[] <@ ARRAY[1.50, 2]::numeric[]", {}), true);
    assert.equal(matches("'{1.5}'::numeric[] @> '{1.6}'::numeric[]", {}), false);
    assert.equal(matches("+'3' / i = 1.5", { i: "2" }), true);
    assert.equal(matches("+$1 / i = 1.5", { i: "2" }, { "1": "3" }), true);
  });

  it("array elements take the common or cast element type (fifth review)", () => {
    assert.equal(matches("ARRAY[r]::numeric[] = '{0.1}'::numeric[]", { r: "0.1" }), true);
    assert.equal(matches("ARRAY[r, 0.1] = ARRAY[r, r]", { r: "0.1" }), true);
    assert.equal(matches("ARRAY[f, 0.1] = ARRAY[f, f]", { f: "0.1" }), true);
    assert.equal(matches("ARRAY[i, 1.5] = ARRAY[1, 1.50]", { i: "1" }), true);
    assert.equal(matches("ARRAY[i]::int8[] = ARRAY[1]", { i: "1" }), true);
  });

  it("subquery keys also match a dependency of another number type (fifth review)", () => {
    const run = (where: string, row: RowData, keys: string[]) =>
      compileWhereClause(where).evaluate({ id: "1", ...row }, rel, new Map([[0, new Set(keys)]]));
    assert.equal(run("f IN (SELECT b FROM child)", { f: "1e+15" }, ["v:1000000000000000"]), true);
    assert.equal(run("f IN (SELECT f FROM child)", { f: "1e+15" }, ["v:1e+15"]), true);
    assert.equal(run("f IN (SELECT n FROM child)", { f: "0.5" }, ["v:0.5"]), true);
    assert.equal(
      run("(f, n) IN (SELECT b, n FROM child)", { f: "1e+15", n: "1.50" }, ['["v:1000000000000000","v:1.5"]']),
      true
    );
    assert.equal(run("f IN (SELECT b FROM child)", { f: "1e+15" }, ["v:1000000000000001"]), false);
  });

  it("wide composite keys are checked without a combination limit (sixth review)", () => {
    const cols = Array.from({ length: 10 }, () => "r");
    const where = `(${cols.join(", ")}) IN (SELECT ${cols.join(", ")} FROM child)`;
    const key = (v: string) => JSON.stringify(cols.map(() => `v:${v}`));
    const f = compileWhereClause(where);
    const run = (keys: string[]) => f.evaluate({ id: "1", r: "0.1" }, rel, new Map([[0, new Set(keys)]]));
    assert.equal(run([key("0.1")]), true);
    assert.equal(run([key("0.2")]), false);
  });

  it("array-valued expressions keep their element type (sixth review)", () => {
    assert.equal(matches("(ARRAY[r] || ARRAY[r])::numeric[] = '{0.1,0.1}'::numeric[]", { r: "0.1" }), true);
    assert.equal(matches("(ARRAY[r] || r)::numeric[] = '{0.1,0.1}'::numeric[]", { r: "0.1" }), true);
    assert.equal(matches("coalesce(ARRAY[r], ARRAY[r])::numeric[] = '{0.1}'::numeric[]", { r: "0.1" }), true);
  });

  it("float to numeric rounds exact ties to even, and coalesce converts array results (seventh review)", () => {
    assert.equal(PgNumeric.fromFloat4(123456.5).toString(), "123456");
    assert.equal(PgNumeric.fromFloat4(123457.5).toString(), "123458");
    assert.equal(PgNumeric.fromFloat8(123456789012344.5).toString(), "123456789012344");
    assert.equal(PgNumeric.fromFloat8(-123456789012344.5).toString(), "-123456789012344");
    assert.equal(matches("r::numeric > r", { r: "123456.5" }), false);
    assert.equal(matches("coalesce(ARRAY[0.1], ARRAY[r]) = ARRAY[r]", { r: "0.1" }), true);
  });

  it("array concat, greatest/least and boolean || (eighth review)", () => {
    assert.equal(matches("(ARRAY[0.1] || ARRAY[r]) = ARRAY[r, r]", { r: "0.1" }), true);
    assert.equal(matches("(0.1 || ARRAY[r]) = ARRAY[r, r]", { r: "0.1" }), true);
    assert.equal(matches("(ARRAY[i] || 0.5) = ARRAY[1.0, 0.50]", { i: "1" }), true);
    assert.equal(matches("least(ARRAY[0.1], ARRAY[r]) = ARRAY[r]", { r: "0.1" }), true);
    assert.equal(matches("greatest(ARRAY[0.1], ARRAY[r]) = ARRAY[r]", { r: "0.1" }), true);
    assert.equal(matches("(true || '') = 'true'", {}), true);
    assert.equal(matches("('' || false) = 'false'", {}), true);
    assert.equal(matches("concat(true, '') = 't'", {}), true);
    assert.equal(matches("(n || 'x') = '1.50x'", { n: "1.50" }), true);
  });

  it("an untyped literal next to an array is read in the array's element type (ninth review)", () => {
    const arrays: RelationInfo = {
      ...rel,
      columns: [
        ...rel.columns,
        { name: "rs", typeOid: 1021, typeName: "float4", typeMod: -1, isKey: false, dimensions: 1 },
        { name: "xs", typeOid: 1007, typeName: "int4", typeMod: -1, isKey: false, dimensions: 1 },
        { name: "tags", typeOid: 1009, typeName: "text", typeMod: -1, isKey: false, dimensions: 1 },
      ],
    };
    const row = { r: "0.1", rs: "{0.1,NULL}", xs: "{1,2}", tags: "{a,NULL}" };
    const yes = (where: string, params?: Record<string, string>) =>
      assert.equal(matches(where, row, params, arrays), true, where);
    const no = (where: string) => assert.equal(matches(where, row, undefined, arrays), false, where);
    yes("ARRAY[r] = '{0.1}'");
    yes("'{0.1}' = ARRAY[r]");
    no("ARRAY[r] <> '{0.1}'");
    yes("ARRAY[r] = $1", { "1": "{1e-1}" });
    yes("rs = '{0.1,NULL}'");
    yes("rs = '{0.1, null}'");
    no("rs IS DISTINCT FROM '{0.1,NULL}'");
    yes("rs @> '{0.1}'");
    yes("'{0.1}' <@ rs");
    yes("rs && '{0.1}'");
    yes("rs > '{0.05,1}'");
    yes("rs IN ('{0.2}', '{0.1,NULL}')");
    no("rs NOT IN ('{0.1,NULL}')");
    yes("rs BETWEEN '{0.05}' AND '{0.2}'");
    yes("nullif(rs, '{0.1,NULL}') IS NULL");
    yes("coalesce(NULL, '{0.1}', rs) = ARRAY[r]");
    yes("greatest(rs, '{0.05}') = rs");
    yes("rs || '{0.1}' = '{0.1,NULL,0.1}'");
    yes("'{0.1}' || rs = '{0.1,0.1,NULL}'");
    yes("ARRAY[ARRAY[r]] = '{{0.1}}'");
    yes("xs || '{3}' = '{1,2,3}'");
    yes("tags || '{b}' = '{a,NULL,b}'");
    yes("tags || 'b'::text = '{a,NULL,b}'");
    yes("tags = '{a,null}'");
    no("tags = '{a,\"null\"}'");
    // A real[] next to a float8[] literal still differs: 0.1::real is not 0.1::float8.
    no("ARRAY[r, f] = '{0.1,0.1}'");
  });

  it("arrays order element by element with NULL last, and containment skips NULL (ninth review)", () => {
    assert.equal(matches("ARRAY[i] < '{3}'", { i: "10" }), false);
    assert.equal(matches("ARRAY[i] > '{3}'", { i: "10" }), true);
    assert.equal(matches("ARRAY[r] < '{-2}'", { r: "-2.26" }), true);
    assert.equal(matches("ARRAY[r] >= '{0.1}'", { r: null }), true);
    assert.equal(matches("ARRAY[r, r] < '{NULL, 100}'", { r: "0.1" }), true);
    assert.equal(matches("ARRAY[i] < ARRAY[i, i]", { i: "1" }), true);
    assert.equal(matches("ARRAY[i] <@ '{NULL}'", { i: null }), false);
    assert.equal(matches("'{NULL, 3}' @> ARRAY[b]", { b: null }), false);
    assert.equal(matches("'{NULL, 3}' @> ARRAY[b]", { b: "3" }), true);
  });

  it("float8 to numeric keeps 15 significant digits for whole numbers too (fuzz seed 8)", () => {
    assert.equal(matches("(f + 3)::numeric = 1000000000000000", { f: "1e+15" }), true);
    assert.equal(matches("f = ((-2) - (i - f))::numeric", { f: "1e+15", i: "-5" }), true);
    assert.equal(matches("(f + 3)::numeric = 1003", { f: "1000" }), true);
    assert.equal(matches("(r * 3)::numeric = 3e7", { r: "1e+07" }), true);
  });

  it("row constructors compare field by field with unknown for NULL (tenth review)", () => {
    const tri = (where: string, row: RowData) =>
      matches(`(${where}) IS NULL`, row) ? null : matches(where, row);
    const row = { i: "1", b: null, r: "0.1", n: "1.50", t: "x" };
    assert.equal(tri("(i, b) > (1, 2)", row), null);
    assert.equal(tri("(i, b) > (0, 2)", row), true);
    assert.equal(tri("(i, b) >= (2, 2)", row), false);
    assert.equal(tri("(i, b) = (1, 2)", row), null);
    assert.equal(tri("(i, b) = (2, NULL)", row), false);
    assert.equal(tri("(i, b) <> (2, NULL)", row), true);
    assert.equal(tri("(i, b) <> (1, NULL)", row), null);
    assert.equal(tri("(i, i) < (1, 3)", row), true);
    assert.equal(tri("(i, i) <= (1, 1)", row), true);
    assert.equal(tri("(i, i) < (1, 1)", row), false);
    assert.equal(tri("(i, b) IS NOT DISTINCT FROM (1, NULL)", row), true);
    assert.equal(tri("(i, b) IS DISTINCT FROM (1, 2)", row), true);
    assert.equal(tri("(i, b) IN ((1, 2))", row), null);
    assert.equal(tri("(i, b) NOT IN ((1, 2))", row), null);
    assert.equal(tri("(i, b) NOT IN ((2, 2))", row), true);
    assert.equal(tri("(i, i) IN ((2, 2), (1, 1))", row), true);
    // each field pair has its own type: real = numeric compares as float8
    assert.equal(tri("(i, r) = (1, 0.1)", row), false);
    assert.equal(tri("(i, n) = (1, 1.5)", row), true);
    assert.equal(tri("(i, t) < (1, 'y')", row), true);
    // arrays keep array ordering: NULL sorts last instead of making the result unknown
    assert.equal(tri("ARRAY[i, b] > ARRAY[1, 2]", row), true);
  });

  it("row comparisons on text check each field's collation (tenth review)", () => {
    const icu = relation(EN_US);
    assert.equal(compileWhereClause("(i, t) < (1, 'y')").collationProblems(icu).length, 1);
    assert.equal(compileWhereClause("(i, t) = (1, 'y')").collationProblems(icu).length, 0);
    assert.equal(compileWhereClause("(i, t) < (1, 'y')").collationProblems(rel).length, 0);
  });

  it("casting an array to text[] casts each element (tenth review)", () => {
    assert.equal(matches("ARRAY[r]::text[] = ARRAY['0.1']", { r: "0.1" }), true);
    assert.equal(matches("ARRAY[r]::text[] = '{0.1}'", { r: "0.1" }), true);
    assert.equal(matches("ARRAY[n, 2]::text[] = '{1.50,2}'", { n: "1.50" }), true);
    assert.equal(matches("ARRAY[f]::text[] = '{1e+15}'", { f: "1e+15" }), true);
    assert.equal(matches("ARRAY[i = 1]::text[] = '{true}'", { i: "1" }), true);
    assert.equal(matches("ARRAY[t]::text[] = '{x}'", { t: "x" }), true);
  });

  it("BETWEEN SYMMETRIC accepts the bounds in either order (reported by the docs probe)", () => {
    assert.equal(matches("t BETWEEN SYMMETRIC 'z' AND 'a'", { t: "m" }), true);
    assert.equal(matches("t BETWEEN 'z' AND 'a'", { t: "m" }), false);
    assert.equal(matches("t BETWEEN ASYMMETRIC 'z' AND 'a'", { t: "m" }), false);
    assert.equal(matches("t NOT BETWEEN SYMMETRIC 'z' AND 'a'", { t: "m" }), false);
    assert.equal(matches("i between symmetric 5 and 1", { i: "3" }), true);
    assert.equal(matches("i NOT BETWEEN SYMMETRIC 5 AND 1", { i: "7" }), true);
    assert.equal(matches("(i NOT BETWEEN SYMMETRIC 5 AND 1) IS NULL", { i: null }), true);
    assert.equal(matches("n BETWEEN SYMMETRIC i AND 0", { n: "0.5", i: "1" }), true);
  });

  it("subquery membership compares in the type Postgres resolves for the pair (eleventh review)", () => {
    const run = (where: string, row: RowData, keys: string[], types: string[]) => {
      const f = compileWhereClause(where, { "1": "1.5" });
      f.subqueries[0]!.columnTypes = types;
      return f.evaluate({ id: "1", ...row }, rel, new Map([[0, new Set(keys)]]));
    };
    // real 1e-05 is 0.000009999999747378752 as float8, not the float8 1e-05
    assert.equal(run("r IN (SELECT x FROM child)", { r: "1e-05" }, ["v:1e-05"], ["float8"]), false);
    assert.equal(run("r NOT IN (SELECT x FROM child)", { r: "1e-05" }, ["v:1e-05"], ["float8"]), true);
    assert.equal(run("r IN (SELECT x FROM child)", { r: "1e-05" }, ["v:1e-05"], ["float4"]), true);
    assert.equal(run("r IN (SELECT x FROM child)", { r: "1e-05" }, ["v:9.999999747378752e-06"], ["float8"]), true);
    assert.equal(run("r IN (SELECT x FROM child)", { r: "0.5" }, ["v:0.50"], ["numeric"]), true);
    assert.equal(run("r IN (SELECT x FROM child)", { r: "0.1" }, ["v:0.1"], ["numeric"]), false);
    assert.equal(run("f IN (SELECT x FROM child)", { f: "0.1" }, ["v:0.1"], ["float4"]), false);
    assert.equal(run("f IN (SELECT x FROM child)", { f: "0" }, ["v:-0"], ["float8"]), true);
    assert.equal(run("f IN (SELECT x FROM child)", { f: "9.007199254740992e+15" }, ["v:9007199254740993"], ["int8"]), true);
    assert.equal(run("i IN (SELECT x FROM child)", { i: "16777217" }, ["v:1.6777216e+07"], ["float4"]), false);
    // numeric ignores trailing zeros in both directions
    assert.equal(run("n IN (SELECT x FROM child)", { n: "1.5" }, ["v:1.50"], ["numeric"]), true);
    assert.equal(run("n IN (SELECT x FROM child)", { n: "1.500" }, ["v:1.5"], ["numeric"]), true);
    assert.equal(run("i IN (SELECT x FROM child)", { i: "1" }, ["v:1.0"], ["numeric"]), true);
    assert.equal(run("$1 IN (SELECT x FROM child)", {}, ["v:1.50"], ["numeric"]), true);
    assert.equal(run("i IN (SELECT x FROM child)", { i: "1" }, ["v:1"], ["int4"]), true);
    assert.equal(run("t IN (SELECT x FROM child)", { t: "1.50" }, ["v:1.5"], ["text"]), false);
    assert.equal(
      run("(i, r) IN (SELECT x, y FROM child)", { i: "1", r: "1e-05" }, ['["v:1","v:1e-05"]'], ["int4", "float4"]),
      true
    );
    assert.equal(
      run("(i, r) IN (SELECT x, y FROM child)", { i: "1", r: "1e-05" }, ['["v:1","v:1e-05"]'], ["int4", "float8"]),
      false
    );
    assert.equal(
      run("(i, n) IN (SELECT x, y FROM child)", { i: "1", n: "1.5" }, ['["v:1","v:1.50"]'], ["int4", "numeric"]),
      true
    );
  });

  it("row values in BETWEEN keep row comparison semantics (eleventh review)", () => {
    const row = { i: "1", b: null };
    assert.equal(matches("(i, b) BETWEEN (1, 2) AND (3, 4)", row), false);
    assert.equal(matches("((i, b) BETWEEN (1, 2) AND (3, 4)) IS NULL", row), true);
    assert.equal(matches("((i, b) NOT BETWEEN (1, 2) AND (3, 4)) IS NULL", row), true);
    assert.equal(matches("(i, b) BETWEEN (0, 2) AND (3, 4)", row), true);
    assert.equal(matches("(i, b) NOT BETWEEN (2, 2) AND (3, 4)", row), true);
    assert.equal(matches("(i, b) BETWEEN SYMMETRIC (3, 4) AND (0, 2)", row), true);
  });

  it("jsonb containment matches JSON null, SQL array containment does not (eleventh review)", () => {
    const withJson: RelationInfo = {
      ...rel,
      columns: [
        ...rel.columns,
        { name: "j", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false },
        { name: "tags", typeOid: 1009, typeName: "text", typeMod: -1, isKey: false, dimensions: 1 },
      ],
    };
    const m = (where: string, row: RowData) => matches(where, row, undefined, withJson);
    assert.equal(m("j @> '[null]'::jsonb", { j: "[null]" }), true);
    assert.equal(m("'[1, null]'::jsonb <@ j", { j: "[null, 1, 2]" }), true);
    assert.equal(m(`j @> '{"a":[null]}'::jsonb`, { j: '{"a":[null],"b":1}' }), true);
    assert.equal(m(`j @> '{"a":[1]}'::jsonb`, { j: '{"a":[null]}' }), false);
    assert.equal(m("tags @> '{NULL}'", { tags: "{a,NULL}" }), false);
    assert.equal(m("tags @> '{a}'", { tags: "{a,NULL}" }), true);
  });

  it("jsonb arrays are not ordered as SQL arrays (twelfth review)", () => {
    const withJson: RelationInfo = {
      ...rel,
      columns: [
        ...rel.columns,
        { name: "j", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false },
        { name: "nums", typeOid: 1007, typeName: "int4", typeMod: -1, isKey: false, dimensions: 1 },
      ],
    };
    const m = (where: string, row: RowData) => matches(where, row, undefined, withJson);
    // jsonb values are compared from their text (src/where/jsonb.ts), never as SQL arrays, and
    // ordering them is refused when the shape is created: a JSON null sorts before a number,
    // while a NULL element of a SQL array sorts after every other value.
    const refused = (where: string) => compileWhereClause(where).typeProblems(withJson);
    for (const where of [
      "j < '[1]'::jsonb",
      "j >= '[1]'::jsonb",
      "j BETWEEN '[null]'::jsonb AND '[1]'::jsonb",
      "greatest(j, '[1]'::jsonb) = '[1]'::jsonb",
      "(j, i) < ('[1]'::jsonb, 0)",
    ]) {
      assert.match(refused(where)[0] ?? "", /orders jsonb values/, where);
    }
    assert.equal(m("j = '[null]'::jsonb", { j: "[null]" }), true);
    assert.equal(m("j = '[1]'::jsonb", { j: "[null]" }), false);
    assert.equal(m("nums < ARRAY[1]", { nums: "{NULL}" }), false);
    assert.equal(m("nums > '{1}'", { nums: "{NULL}" }), true);
    assert.equal(m("(nums, i) < (ARRAY[1], 0)", { nums: "{NULL}", i: "5" }), false);
  });

  it("btrim with a character list (reported by the docs probe)", () => {
    assert.equal(matches("btrim(t, 'a') = 'bc'", { t: "abca" }), true);
    assert.equal(matches("trim(t, 'ca') = 'b'", { t: "abca" }), true);
    assert.equal(matches("btrim(t, '') = 'abc'", { t: "abc" }), true);
    assert.equal(matches("btrim(t, 'é🙂') = 'x'", { t: "🙂éxé" }), true);
    assert.equal(matches("btrim(t, NULL) IS NULL", { t: "abc" }), true);
    assert.equal(matches("btrim(t) = 'a\tb'", { t: " a\tb " }), true);
  });

  it("wide composite keys use a per-position index (seventh review)", () => {
    const cols = Array.from({ length: 10 }, () => "r");
    const f = compileWhereClause(`(${cols.join(", ")}) IN (SELECT ${cols.join(", ")} FROM child)`);
    const keys = new Set<string>();
    for (let i = 0; i < 20000; i++) keys.add(JSON.stringify(cols.map((_, j) => `v:${j === 0 ? i : 0.1}`)));
    const deps = new Map([[0, keys]]);
    const started = performance.now();
    for (let i = 0; i < 200; i++) assert.equal(f.evaluate({ id: "1", r: "0.3" }, rel, deps), false);
    assert.equal(f.evaluate({ id: "1", r: "0.1" }, rel, new Map([[0, new Set([...keys, JSON.stringify(cols.map(() => "v:0.1"))])]])), true);
    assert.ok(performance.now() - started < 2000);
  });
});

describe("WHERE evaluator: text under the C collation (#17)", () => {
  it("orders by code point, not UTF-16 code unit", () => {
    // U+FF71 < U+1F642 by code point; JS `<` says the opposite
    assert.equal(compareCodePoints("ｱ", "🙂"), -1);
    assert.equal(matches("t < $1", { t: "ｱ" }, { "1": "🙂" }), true);
  });

  it("lower()/upper()/ILIKE only fold ASCII under a C ctype", () => {
    assert.equal(matches("lower(t) = 'é'", { t: "É" }), false);
    assert.equal(matches("upper(t) = 'ÉA'", { t: "éa" }), false);
    assert.equal(matches("t ILIKE 'é'", { t: "É" }), false);
    assert.equal(matches("t ILIKE 'A'", { t: "a" }), true);
    const en = relation(EN_US);
    assert.equal(matches("lower(t) = 'é'", { t: "É" }, undefined, en), true);
  });
});

describe("Shapes that depend on a non-C collation are rejected (#17)", () => {
  it("flags text ordering under a non-C collation, but not equality", () => {
    const en = relation(EN_US);
    assert.equal(compileWhereClause("t < 'b'").collationProblems(en).length, 1);
    assert.match(compileWhereClause("t BETWEEN 'a' AND 'b'").collationProblems(en)[0]!, /COLLATE "C"/);
    assert.equal(compileWhereClause("greatest(t, 'x') = 'x'").collationProblems(en).length, 1);
    assert.deepEqual(compileWhereClause("t = 'b' AND t IN ('a') AND t LIKE 'a%'").collationProblems(en), []);
    assert.deepEqual(compileWhereClause("i < 3 AND f > 1").collationProblems(en), []);
    assert.deepEqual(compileWhereClause("t < 'b'").collationProblems(rel), []);
    // two literals compare under the database default
    const p = { "1": "a" };
    assert.equal(compileWhereClause("$1 < 'b'", p).collationProblems(relation(C, EN_US)).length, 1);
    assert.deepEqual(compileWhereClause("t < $1", p).collationProblems(relation(C, EN_US)), []);
  });

  it("flags any text comparison under a nondeterministic collation", () => {
    const ci = relation({ name: "ci", byteOrder: false, asciiCase: false, deterministic: false });
    assert.equal(compileWhereClause("t = 'a'").collationProblems(ci).length, 1);
    assert.equal(compileWhereClause("t IN ('a', 'b')").collationProblems(ci).length, 1);
  });
});

describe("Equality routing keys use the stored text form (#17)", () => {
  const eq = (where: string, params?: Record<string, string>) =>
    Object.fromEntries(compileWhereClause(where, params).extractStaticEqualities(rel));

  it("canonicalizes integers, bools and uuids, and skips types without a canonical form", () => {
    assert.deepEqual(eq("i = '05'"), { i: "5" });
    assert.deepEqual(eq("b = $1", { "1": "+9007199254740993" }), { b: "9007199254740993" });
    assert.deepEqual(eq("u = 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'"), {
      u: "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
    });
    assert.deepEqual(eq("t = 'Hello'"), { t: "Hello" });
    // the row side maps the text "t"/"f" to "true"/"false"; the key must match it
    assert.deepEqual(eq("t = 't'"), { t: "true" });
    assert.deepEqual(eq("status = 'f'"), { status: "false" });
    assert.deepEqual(eq("status = 'happy'"), { status: "happy" }); // enum: printed as written
    // A domain over numeric prints 1.5 for a row that equals 1.50 (tenth review).
    assert.deepEqual(eq("price = 1.50"), {});
    assert.deepEqual(eq("price = '1.50'"), {});
    assert.deepEqual(eq("n = 1.5"), {}); // stored as 1.50 would be missed
    assert.deepEqual(eq("f = 1"), {});
    assert.deepEqual(eq("ts = '2024-01-01'"), {});
    assert.deepEqual(eq("i = 1.5"), {});
    assert.deepEqual(eq("i::text = '5'"), {});
  });

  it("routes only when the column is compared in its own type (second review)", () => {
    // b is compared as float8 here, so both ...992 and ...993 match: no single key
    assert.deepEqual(eq("b = 9007199254740993e0::float8"), {});
    assert.equal(matches("b = 9007199254740993e0::float8", { b: "9007199254740992" }), true);
    assert.deepEqual(eq("b = '9007199254740993'::int8"), { b: "9007199254740993" });
    assert.deepEqual(eq("i = 5.0"), { i: "5" }); // int vs numeric is exact
    assert.deepEqual(eq("i = 5::text::int"), { i: "5" });
    assert.deepEqual(eq("t = 5::text"), { t: "5" });
  });
});

const pgOk = await probeLivePostgres();

describe("Collation lookup against live Postgres (#17)", { skip: !pgOk }, () => {
  const tag = Date.now().toString(36);
  const schema = `ets_coll_${tag}`;
  const slotName = `ets_coll_slot_${tag}`;
  const pubName = `ets_coll_pub_${tag}`;
  let admin: PostgresWireClient;
  let electric: RunningElectricServer;
  let icu = false;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    const [res] = await admin.query(
      "SELECT count(*) AS n FROM pg_collation WHERE collname = 'en-US-x-icu'"
    );
    icu = res!.rows[0]!.n !== "0";
    await admin.query(`CREATE SCHEMA "${schema}"`);
    await admin.query(
      `CREATE TABLE "${schema}".items (id int PRIMARY KEY, c text COLLATE "C", n numeric, ${
        icu ? `x text COLLATE "en-US-x-icu"` : "x text"
      })`
    );
    await admin.query(
      `INSERT INTO "${schema}".items VALUES (1, 'a', 1.50, 'a'), (2, 'B', 0.10, 'B')`
    );
    electric = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName: pubName,
      livePollTimeoutMs: 300,
    });
  });

  after(async () => {
    await electric?.stop();
    await admin?.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
    await admin?.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
    await admin?.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  const request = (where: string) =>
    fetch(
      `${electric.url}/v1/shape?table=${encodeURIComponent(`${schema}.items`)}&offset=-1&where=${encodeURIComponent(where)}`
    );

  it("serves text ordering on a COLLATE \"C\" column", async () => {
    const res = await request("c < 'a'");
    assert.equal(res.status, 200);
    const rows = ((await res.json()) as Array<{ value?: { id: string } }>).filter((m) => m.value);
    assert.deepEqual(rows.map((m) => m.value!.id), ["2"]); // 'B' < 'a' in C
  });

  it("serves exact numeric comparisons", async () => {
    const res = await request("n * n = 0.01");
    assert.equal(res.status, 200);
    const rows = ((await res.json()) as Array<{ value?: { id: string } }>).filter((m) => m.value);
    assert.deepEqual(rows.map((m) => m.value!.id), ["2"]);
  });

  it("rejects numeric constants with exponents beyond the supported range with a 400 (second security review)", async () => {
    // Postgres reads these; the evaluator does not, so the shape is refused instead of served.
    for (const where of ["n < 1e1001", "n < '1e1001'", "n < '1e100000'::numeric"]) {
      const res = await request(where);
      assert.equal(res.status, 400, where);
      await res.arrayBuffer();
    }
    const withParam = await fetch(
      `${electric.url}/v1/shape?table=${encodeURIComponent(`${schema}.items`)}&offset=-1&where=${encodeURIComponent("n < $1")}&params[1]=1e100000`
    );
    assert.equal(withParam.status, 400);
    const body = (await withParam.json()) as { errors: { where: string[] } };
    assert.match(body.errors.where[0]!, /numeric constant "1e100000" is out of range/);
    // the elements of an array constant read as numerics have the same limit (sixteenth review)
    for (const where of ["n = ANY('{1e1001}')", "n = ANY('{1, 1e1001}'::numeric[])"]) {
      const res = await request(where);
      assert.equal(res.status, 400, where);
      const errors = ((await res.json()) as { errors: { where: string[] } }).errors.where;
      assert.match(errors[0]!, /numeric constant "1e1001" is out of range/);
    }
    // so does a constant compared as a numeric in a field of a row comparison, an argument of
    // greatest()/coalesce() (seventeenth review)
    for (const where of [
      "(n, id) = ('1e1001', 1)",
      "(n, id) IN (('1.5', 1), ('1e1001', 2))",
      "(id, n) <= (1, '1e1001')",
      "greatest(n, '1e1001') = n",
    ]) {
      const res = await request(where);
      assert.equal(res.status, 400, where);
      const errors = ((await res.json()) as { errors: { where: string[] } }).errors.where;
      assert.match(errors[0]!, /numeric constant "1e1001" is out of range/, where);
    }
    // the largest supported exponent, and the same text on a text column, are served
    for (const where of [
      "n < 1e1000",
      "c = '1e100000'",
      "n = ANY('{1e1000}')",
      "c = ANY('{1e1001}')",
      "(n, id) = ('1e1000', 1)",
      "(c, id) = ('1e1001', 1)",
    ]) {
      const res = await request(where);
      assert.equal(res.status, 200, where);
      await res.arrayBuffer();
    }
  });

  it("rejects text ordering on a linguistic collation with a 400", async (t) => {
    if (!icu) {
      t.skip("Postgres was built without ICU");
      return;
    }
    const res = await request("x < 'b'");
    assert.equal(res.status, 400);
    const body = (await res.json()) as { errors: { where: string[] } };
    assert.match(body.errors.where[0]!, /collation "en-US-x-icu"/);
    // equality is collation-independent for deterministic collations
    assert.equal((await request("x = 'b'")).status, 200);
  });

  it("refuses ordering comparisons on jsonb with a 400 and serves equality (eighteenth review)", async () => {
    await admin.query(`CREATE TABLE "${schema}".docs (id int PRIMARY KEY, j jsonb, js jsonb[])`);
    await admin.query(
      `INSERT INTO "${schema}".docs VALUES (1, '[null]', '{"[null]"}'), (2, '2', '{"2"}'), (3, '[1, 2]', '{"[1, 2]"}')`
    );
    const docs = (where: string) =>
      fetch(
        `${electric.url}/v1/shape?table=${encodeURIComponent(`${schema}.docs`)}&offset=-1&where=${encodeURIComponent(where)}`
      );
    // Postgres: [null] < [1] (true), 2 < [1] (true), [1, 2] < [1] (false). The evaluator does
    // not order jsonb values, so it must not answer.
    for (const where of [
      "j < '[1]'::jsonb",
      "j < ANY(ARRAY['[1]'::jsonb])",
      "j > ALL(ARRAY['[1]'::jsonb])",
      "js <= ARRAY['[1]'::jsonb]",
      "j BETWEEN '[null]'::jsonb AND '[1]'::jsonb",
      "greatest(j, '[1]'::jsonb) = j",
      "(j, id) < ('[1]'::jsonb, 5)",
    ]) {
      const res = await docs(where);
      assert.equal(res.status, 400, where);
      const errors = ((await res.json()) as { errors: { where: string[] } }).errors.where;
      assert.match(errors[0]!, /on jsonb is not supported/, where);
    }
    for (const [where, ids] of [
      ["j = '[null]'::jsonb", ["1"]],
      ["j = ANY(ARRAY['2'::jsonb, '[1, 2]'::jsonb])", ["2", "3"]],
      ["j != ALL(ARRAY['2'::jsonb, '[1, 2]'::jsonb])", ["1"]],
      ["js = ARRAY['[null]'::jsonb]", ["1"]],
      ["j @> '[1]'::jsonb", ["3"]],
    ] as Array<[string, string[]]>) {
      const res = await docs(where);
      assert.equal(res.status, 200, where);
      const rows = ((await res.json()) as Array<{ value?: { id: string } }>).filter((m) => m.value);
      assert.deepEqual(rows.map((m) => m.value!.id).sort(), ids, where);
      const [pg] = await admin.query(`SELECT id FROM "${schema}".docs WHERE ${where} ORDER BY id`);
      assert.deepEqual(pg!.rows.map((r) => String(r.id)), ids, `${where} (Postgres)`);
    }
  });

  it("reads a text column cast to numeric as Postgres does, beyond the limit for constants (nineteenth review)", async () => {
    await admin.query(`CREATE TABLE "${schema}".gauges (id int PRIMARY KEY, t text, n numeric)`);
    await admin.query(
      `INSERT INTO "${schema}".gauges VALUES
        (1, '1e1001', '1e1001'), (2, '-2.5e2000', '1'), (3, '1e-1001', '1e-1001'), (4, '7', '7'), (5, NULL, '1')`
    );
    const gauges = (where: string) =>
      fetch(
        `${electric.url}/v1/shape?table=${encodeURIComponent(`${schema}.gauges`)}&offset=-1&where=${encodeURIComponent(where)}`
      );
    for (const where of [
      "t::numeric = n",
      "t::numeric IS NULL",
      "t::numeric > 0",
      "t::numeric < n",
      "t::numeric * 2 > n",
      "n > 0 AND n < 1",
    ]) {
      const res = await gauges(where);
      assert.equal(res.status, 200, where);
      const rows = ((await res.json()) as Array<{ value?: { id: string } }>).filter((m) => m.value);
      const [pg] = await admin.query(`SELECT id FROM "${schema}".gauges WHERE ${where} ORDER BY id`);
      assert.deepEqual(
        rows.map((m) => m.value!.id).sort(),
        pg!.rows.map((r) => String(r.id)),
        where
      );
    }
    // The limit is on constants of the where clause, and it is still there.
    assert.equal((await gauges("t::numeric = '1e1001'")).status, 400);
  });

  it("reads column text passed through functions as a number the way Postgres does (twentieth review)", async () => {
    await admin.query(`CREATE TABLE "${schema}".dials (id int PRIMARY KEY, t text, v text, n numeric)`);
    await admin.query(
      `INSERT INTO "${schema}".dials VALUES
        (1, '1E1001', '0', '1e1001'), (2, ' 1e1500 ', NULL, '1'), (3, NULL, '1e1002', '1'),
        (4, '7', '7', '7'), (5, '0.5', '3', '3'), (6, '-2.5e2000', '1', '1')`
    );
    const dials = (where: string) =>
      fetch(
        `${electric.url}/v1/shape?table=${encodeURIComponent(`${schema}.dials`)}&offset=-1&where=${encodeURIComponent(where)}`
      );
    for (const where of [
      "lower(t)::numeric IS NULL",
      "lower(t)::numeric = n",
      "trim(t)::numeric > 0",
      "coalesce(t, '0')::numeric > 0",
      "coalesce(t, v)::numeric > n",
      "nullif(t, '7')::numeric > 1",
      "coalesce(nullif(trim(t), ''), '0')::numeric >= n",
      "(t || v)::numeric > 0",
      "n = ANY(ARRAY[lower(t), v]::numeric[])",
    ]) {
      const res = await dials(where);
      assert.equal(res.status, 200, where);
      const rows = ((await res.json()) as Array<{ value?: { id: string } }>).filter((m) => m.value);
      const [pg] = await admin.query(`SELECT id FROM "${schema}".dials WHERE ${where} ORDER BY id`);
      assert.deepEqual(
        rows.map((m) => m.value!.id).sort(),
        pg!.rows.map((r) => String(r.id)),
        where
      );
    }
    // A constant that can be the value of the cast is held to the limit for constants.
    assert.equal((await dials("coalesce(t, '1e1001')::numeric > 0")).status, 400);
  });

  it("matches a subquery on numeric columns whose values print differently (eleventh review)", async () => {
    await admin.query(`CREATE TABLE "${schema}".rates (id int PRIMARY KEY, x numeric)`);
    await admin.query(`CREATE TABLE "${schema}".orders (id int PRIMARY KEY, n numeric)`);
    await admin.query(`INSERT INTO "${schema}".rates VALUES (1, 1.50)`);
    const url = `${electric.url}/v1/shape?table=${encodeURIComponent(`${schema}.orders`)}&where=${encodeURIComponent(
      `n IN (SELECT x FROM "${schema}".rates)`
    )}`;
    const first = await fetch(`${url}&offset=-1`);
    assert.equal(first.status, 200, await first.clone().text());
    assert.deepEqual(((await first.json()) as Array<{ value?: unknown }>).filter((m) => m.value), []);
    const handle = first.headers.get("electric-handle")!;
    let offset = first.headers.get("electric-offset")!;
    // 1.5 equals the dependency's 1.50; 2.5 is not in it.
    await admin.query(`INSERT INTO "${schema}".orders VALUES (1, 1.5), (2, 2.5)`);
    const ids: string[] = [];
    const deadline = Date.now() + 10_000;
    while (ids.length === 0 && Date.now() < deadline) {
      const res = await fetch(`${url}&handle=${handle}&offset=${offset}&live=true`);
      assert.ok(res.status === 200 || res.status === 204, `status ${res.status}`);
      offset = res.headers.get("electric-offset") ?? offset;
      if (res.status !== 200) continue;
      const body = (await res.json()) as Array<{ value?: { id: string } }>;
      ids.push(...body.filter((m) => m.value).map((m) => m.value!.id));
    }
    assert.deepEqual(ids, ["1"]);
  });

  it("follows a cast on the subquery's SELECT column (fifteenth review)", async () => {
    await admin.query(`CREATE TABLE "${schema}".reals (id int PRIMARY KEY, r real)`);
    await admin.query(`CREATE TABLE "${schema}".readings (id int PRIMARY KEY, f float8)`);
    await admin.query(`INSERT INTO "${schema}".reals VALUES (1, 1e-05)`);
    const url = `${electric.url}/v1/shape?table=${encodeURIComponent(`${schema}.readings`)}&where=${encodeURIComponent(
      `f IN (SELECT r::float8 FROM "${schema}".reals)`
    )}`;
    const first = await fetch(`${url}&offset=-1`);
    assert.equal(first.status, 200, await first.clone().text());
    assert.deepEqual(((await first.json()) as Array<{ value?: unknown }>).filter((m) => m.value), []);
    const handle = first.headers.get("electric-handle")!;
    let offset = first.headers.get("electric-offset")!;
    // The real 1e-05 widened to float8 is 9.999999747378752e-06, not the float8 1e-05.
    await admin.query(`INSERT INTO "${schema}".readings VALUES (1, 1e-05), (2, 9.999999747378752e-06)`);
    const [expected] = await admin.query(
      `SELECT id FROM "${schema}".readings WHERE f IN (SELECT r::float8 FROM "${schema}".reals)`
    );
    assert.deepEqual(expected!.rows.map((row) => row.id), ["2"]);
    const ids: string[] = [];
    const deadline = Date.now() + 10_000;
    while (ids.length === 0 && Date.now() < deadline) {
      const res = await fetch(`${url}&handle=${handle}&offset=${offset}&live=true`);
      assert.ok(res.status === 200 || res.status === 204, `status ${res.status}`);
      offset = res.headers.get("electric-offset") ?? offset;
      if (res.status !== 200) continue;
      const body = (await res.json()) as Array<{ value?: { id: string } }>;
      ids.push(...body.filter((m) => m.value).map((m) => m.value!.id));
    }
    assert.deepEqual(ids, ["2"]);
  });

  it("moves a row out when the dependency value it equals is printed differently (sixteenth review)", async () => {
    await admin.query(`CREATE TABLE "${schema}".fees (id int PRIMARY KEY, x numeric)`);
    await admin.query(`CREATE TABLE "${schema}".bills (id int PRIMARY KEY, n numeric)`);
    await admin.query(`INSERT INTO "${schema}".fees VALUES (1, 1.50), (2, 1.5)`);
    const url = `${electric.url}/v1/shape?table=${encodeURIComponent(`${schema}.bills`)}&where=${encodeURIComponent(
      `n IN (SELECT x FROM "${schema}".fees)`
    )}`;
    const first = await fetch(`${url}&offset=-1`);
    assert.equal(first.status, 200, await first.clone().text());
    await first.arrayBuffer();
    const handle = first.headers.get("electric-handle")!;
    let offset = first.headers.get("electric-offset")!;
    type Msg = {
      value?: { id: string };
      headers: { tags?: string[]; event?: string; patterns?: Array<{ pos: number; value: string }> };
    };
    const poll = async (until: (m: Msg) => boolean, ms = 10_000): Promise<Msg[]> => {
      const seen: Msg[] = [];
      const deadline = Date.now() + ms;
      while (!seen.some(until) && Date.now() < deadline) {
        const res = await fetch(`${url}&handle=${handle}&offset=${offset}&live=true`);
        assert.ok(res.status === 200 || res.status === 204, `status ${res.status}`);
        offset = res.headers.get("electric-offset") ?? offset;
        if (res.status === 200) seen.push(...((await res.json()) as Msg[]));
      }
      return seen;
    };
    // 1.500 equals both dependency values, which print as 1.50 and 1.5.
    await admin.query(`INSERT INTO "${schema}".bills VALUES (1, 1.500)`);
    const inserted = (await poll((m) => m.value?.id === "1")).find((m) => m.value?.id === "1");
    assert.ok(inserted, "the row is delivered");
    const tags = inserted.headers.tags ?? [];
    assert.equal(tags.length, 1);
    // One of the two equal dependency values goes: the row still matches, nothing moves out.
    await admin.query(`DELETE FROM "${schema}".fees WHERE id = 1`);
    await admin.query(`INSERT INTO "${schema}".bills VALUES (2, 7)`); // a marker that is filtered out
    const quiet = await poll((m) => m.headers.event === "move-out", 1_500);
    assert.deepEqual(quiet.filter((m) => m.headers.event === "move-out"), []);
    // The last one goes: the move-out pattern must be the tag the row was given.
    await admin.query(`DELETE FROM "${schema}".fees WHERE id = 2`);
    const moved = (await poll((m) => m.headers.event === "move-out")).find((m) => m.headers.event === "move-out");
    assert.ok(moved, "a move-out is delivered");
    assert.ok(
      moved.headers.patterns!.some((p) => tags[0]!.split("/")[p.pos] === p.value),
      `no pattern ${JSON.stringify(moved.headers.patterns)} matches the row's tag ${tags[0]}`
    );
    const [left] = await admin.query(
      `SELECT id FROM "${schema}".bills WHERE n IN (SELECT x FROM "${schema}".fees)`
    );
    assert.deepEqual(left!.rows, []);
  });

  it("delivers inserts for equality on a domain over numeric and on an enum (tenth review)", async () => {
    await admin.query(`CREATE DOMAIN "${schema}".price AS numeric`);
    await admin.query(`CREATE TYPE "${schema}".mood AS ENUM ('sad', 'ok')`);
    await admin.query(
      `CREATE TABLE "${schema}".priced (id int PRIMARY KEY, p "${schema}".price, m "${schema}".mood)`
    );
    const base = (where: string) =>
      `${electric.url}/v1/shape?table=${encodeURIComponent(`${schema}.priced`)}&where=${encodeURIComponent(where)}`;
    const open = async (where: string) => {
      const res = await fetch(`${base(where)}&offset=-1`);
      assert.equal(res.status, 200);
      const rows = ((await res.json()) as Array<{ value?: { id: string } }>).filter((m) => m.value);
      assert.deepEqual(rows, []);
      return { where, handle: res.headers.get("electric-handle")!, offset: res.headers.get("electric-offset")! };
    };
    // 1.5 is printed for a row that equals 1.50, so this shape can't be routed by its text.
    const byPrice = await open("p = 1.50");
    const byMood = await open("m = 'ok'");
    await admin.query(`INSERT INTO "${schema}".priced VALUES (1, 1.5, 'ok'), (2, 2.5, 'sad')`);
    for (const shape of [byPrice, byMood]) {
      const ids: string[] = [];
      let offset = shape.offset;
      const deadline = Date.now() + 10_000;
      while (ids.length === 0 && Date.now() < deadline) {
        const res = await fetch(`${base(shape.where)}&handle=${shape.handle}&offset=${offset}&live=true`);
        assert.ok(res.status === 200 || res.status === 204, `status ${res.status}`);
        offset = res.headers.get("electric-offset") ?? offset;
        if (res.status !== 200) continue;
        const body = (await res.json()) as Array<{ value?: { id: string } }>;
        ids.push(...body.filter((m) => m.value).map((m) => m.value!.id));
      }
      assert.deepEqual(ids, ["1"], shape.where);
    }
  });
});

// Declared after the live-Postgres probe above: building 150k keys blocks the event loop long
// enough to time that probe out if this runs while it is pending.
describe("WHERE evaluator: large dependency sets (#27 review)", () => {
  it("wide composite keys with long posting lists do not overflow the stack (eighth review)", () => {
    const cols = Array.from({ length: 9 }, () => "r");
    const f = compileWhereClause(`(${cols.join(", ")}) IN (SELECT ${cols.join(", ")} FROM child)`);
    const keys = new Set<string>();
    for (let i = 0; i < 150000; i++) keys.add(JSON.stringify(cols.map((_, j) => `v:${j === 8 ? i : 0.1}`)));
    assert.equal(f.evaluate({ id: "1", r: "0.1" }, rel, new Map([[0, keys]])), false);
    keys.add(JSON.stringify(cols.map(() => "v:0.1")));
    assert.equal(f.evaluate({ id: "1", r: "0.1" }, rel, new Map([[0, new Set(keys)]])), true);
  });
});

describe("The cost of a where clause stays in proportion to its length (#27, second security review)", () => {
  const problems = (where: string, params?: Record<string, string>) =>
    compileWhereClause(where, params).collationProblems(rel);

  it("BETWEEN SYMMETRIC evaluates its operands once, however deeply it is nested", () => {
    // Written out as (x BETWEEN a AND b) OR (x BETWEEN b AND a), every level doubled the tree.
    let where = "i";
    for (let depth = 0; depth < 40; depth++) where = `(${where} BETWEEN SYMMETRIC 5 AND 1)::int`;
    const f = compileWhereClause(`${where} = 1`);
    assert.deepEqual(f.collationProblems(rel), []);
    assert.equal(f.evaluate({ id: "1", i: "3" }, rel), true);
    assert.equal(f.evaluate({ id: "1", i: "7" }, rel), false);
  });

  it("BETWEEN SYMMETRIC keeps Postgres' three-valued result", () => {
    assert.equal(matches("i BETWEEN SYMMETRIC 5 AND 1", { i: "3" }), true);
    assert.equal(matches("i BETWEEN SYMMETRIC 1 AND 5", { i: "3" }), true);
    assert.equal(matches("i BETWEEN SYMMETRIC 5 AND 1", { i: "7" }), false);
    assert.equal(matches("i NOT BETWEEN SYMMETRIC 5 AND 1", { i: "3" }), false);
    assert.equal(matches("i NOT BETWEEN SYMMETRIC 5 AND 1", { i: "7" }), true);
    // one bound unknown: the result is unknown whichever way round, so neither form matches
    assert.equal(matches("i BETWEEN SYMMETRIC b AND 1", { i: "3", b: null }), false);
    assert.equal(matches("i NOT BETWEEN SYMMETRIC b AND 1", { i: "3", b: null }), false);
    assert.equal(matches("(i BETWEEN SYMMETRIC b AND 1) IS NULL", { i: "3", b: null }), true);
    // rows: decided by the first field, so the unknown second field does not matter
    assert.equal(matches("(i, b) BETWEEN SYMMETRIC (5, 1) AND (1, 1)", { i: "3", b: "1" }), true);
    assert.equal(matches("(i, b) BETWEEN SYMMETRIC (5, 1) AND (1, 1)", { i: "3", b: null }), true);
    assert.equal(matches("((i, b) BETWEEN SYMMETRIC (3, 1) AND (1, 1)) IS NULL", { i: "3", b: null }), true);
    assert.equal(matches("(i, b) BETWEEN SYMMETRIC (5, 1) AND (4, 1)", { i: "3", b: "1" }), false);
    // numeric bounds in either order
    assert.equal(matches("n BETWEEN SYMMETRIC 2.50 AND 0.5", { n: "1.5" }), true);
  });

  it("refuses numeric constants whose exponent the evaluator does not read", () => {
    assert.throws(() => compileWhereClause("n < 1e1001"), /numeric constant "1e1001" is out of range/);
    assert.throws(() => compileWhereClause("n < 1e-100000"), /out of range/);
    assert.match(problems("n < '1e1001'")[0]!, /numeric constant "1e1001" is out of range/);
    assert.match(problems("n = $1", { "1": "1e100000" })[0]!, /out of range/);
    assert.match(problems("n + $1::numeric > 0", { "1": "1e100000" })[0]!, /out of range/);
    assert.match(problems("n IN (1, '1e5000')")[0]!, /out of range/);
    assert.match(problems("n BETWEEN 0 AND '1e5000'")[0]!, /out of range/);
    // not a number where it is used
    assert.deepEqual(problems("t = '1e100000'"), []);
    // the largest exponent that is read
    assert.deepEqual(problems("n < 1e1000 AND n > -1e1000 AND n <> '1e-1000'"), []);
    assert.equal(matches("n < 1e1000", { n: "5" }), true);
    assert.equal(matches("n > 1e-1000", { n: "0" }), false);
  });

  it("a constant cast to numeric is read once per filter, not once per row", () => {
    // Two filters from the same text keep their own parameter.
    const low = compileWhereClause("n < $1::numeric OR n = '7.50'::numeric", { "1": "1e3" });
    const high = compileWhereClause("n < $1::numeric OR n = '7.50'::numeric", { "1": "1e-3" });
    for (let pass = 0; pass < 3; pass++) {
      assert.equal(low.evaluate({ id: "1", n: "999.9" }, rel), true);
      assert.equal(low.evaluate({ id: "1", n: "1000" }, rel), false);
      assert.equal(high.evaluate({ id: "1", n: "999.9" }, rel), false);
      assert.equal(high.evaluate({ id: "1", n: "0.0001" }, rel), true);
      assert.equal(high.evaluate({ id: "1", n: "7.5" }, rel), true);
      assert.equal(high.evaluate({ id: "1", n: "7.5" }), true); // without relation metadata
    }
    assert.equal(matches("n = $1::numeric", { n: "5" }, { "1": "abc" }), false);
  });

  it("limits the exponents of one where clause in total", () => {
    // n * 1e1000 * 1e1000 * ... built a number of 100,000 digits for every row.
    assert.deepEqual(problems(`n${" * 1e1000".repeat(4)} > 0`), []);
    assert.equal(matches(`n${" * 1e1000".repeat(4)} > 1e999`, { n: "2" }), true);
    assert.match(problems(`n${" * 1e1000".repeat(5)} > 0`)[0]!, /exponents .* add up to 5000: at most 4000/);
    assert.match(problems(`n${" * $1::numeric".repeat(5)} > 0`, { "1": "1e1000" })[0]!, /add up to 5000/);
    assert.match(problems(`n${" / greatest(n, '1e-1000')".repeat(5)} > 0`)[0]!, /add up to 5000/);
  });

  it("numeric results that overflow in Postgres are unknown instead of growing without bound", () => {
    const big = PgNumeric.parse("1e1000")!;
    let v: PgNumeric | null = big;
    for (let k = 0; k < 130 && v; k++) v = v.mul(big); // 1e131000: still a numeric in Postgres
    assert.ok(v);
    assert.ok(v.mul(PgNumeric.parse("1e71")!)); // 1e131071, the largest power of ten Postgres holds
    assert.equal(v.mul(big), null); // 1e132000: "value overflows numeric format"
    assert.equal(v.div(PgNumeric.parse("1e-1000")!), null);
    assert.equal(matches(`n${" * 1e1000".repeat(4)} * n * n > 0`, { n: `1${"0".repeat(70000)}` }), false);
  });

  it("division of very large numbers picks the scale Postgres picks", () => {
    const zeros = (head: string, count: number) => head + "0".repeat(count);
    const scale = (a: string, b: string) => PgNumeric.parse(a)!.div(PgNumeric.parse(b)!)!.scale;
    // expected values are scale(a / b) from Postgres 16
    assert.equal(scale(zeros("1", 300), "7"), 0);
    assert.equal(scale("7", zeros("1", 300)), 316);
    assert.equal(scale("1.5", zeros("3", 1100)), 1000);
    assert.equal(scale(zeros("9", 100), zeros("3", 85)), 4);
    assert.equal(scale(zeros("9", 100), zeros("3", 84)), 0);
    assert.equal(scale(zeros("9", 100), zeros("3", 80)), 0);
    const tiny = PgNumeric.parse("0.0000000000000001")!;
    let v = PgNumeric.parse("12345.678")!;
    for (let k = 0; k < 3; k++) v = v.div(tiny)!;
    assert.equal(v.toString(), `12345678${"0".repeat(45)}.${"0".repeat(16)}`);
    // a long chain is a few milliseconds of work, not a fifth of a second
    for (let k = 3; k < 800; k++) v = v.div(tiny)!;
    assert.equal(v.scale, 16);
    assert.equal(v.toString().length, 5 + 800 * 16 + 1 + 16);
  });
});

describe("WHERE evaluator: fifteenth review of #27", () => {
  it("subquery membership follows a number cast on the SELECT target", () => {
    // The dependency keeps the raw text of its column; the cast is applied before comparing.
    // Expected values are from Postgres 16 with child rows (1e-05, 1.5, 2.5, 7) and
    // (0.1, 0.1, 0.1, 8) for (r real, n numeric, f float8, i int).
    const run = (where: string, row: RowData, keys: string[], types: string[]) => {
      const f = compileWhereClause(where, { "1": "2" });
      f.subqueries[0]!.columnTypes = types;
      return f.evaluate({ id: "1", ...row }, rel, new Map([[0, new Set(keys)]]));
    };
    const reals = ["v:1e-05", "v:0.1"];
    const numerics = ["v:1.5", "v:0.1"];
    const floats = ["v:2.5", "v:0.1"];
    const ints = ["v:7", "v:8"];
    // real widened to float8 is not the float8 that prints the same
    assert.equal(run("f IN (SELECT r::float8 FROM child)", { f: "1e-05" }, reals, ["float4"]), false);
    assert.equal(run("f NOT IN (SELECT r::float8 FROM child)", { f: "1e-05" }, reals, ["float4"]), true);
    assert.equal(run("f IN (SELECT r::float8 FROM child)", { f: "9.999999747378752e-06" }, reals, ["float4"]), true);
    // numeric -> int rounds half away from zero, float8 -> int8 rounds half to even
    assert.equal(run("i IN (SELECT n::int FROM child)", { i: "2" }, numerics, ["numeric"]), true);
    assert.equal(run("i IN (SELECT n::int FROM child)", { i: "1" }, numerics, ["numeric"]), false);
    assert.equal(run("i IN (SELECT n::int FROM child)", { i: "0" }, numerics, ["numeric"]), true);
    assert.equal(run("$1 IN (SELECT n::int8 FROM child)", {}, numerics, ["numeric"]), true);
    assert.equal(run("b IN (SELECT f::int8 FROM child)", { b: "2" }, floats, ["float8"]), true);
    assert.equal(run("b IN (SELECT f::int8 FROM child)", { b: "3" }, floats, ["float8"]), false);
    assert.equal(run("b IN (SELECT f::int8 FROM child)", { b: "0" }, floats, ["float8"]), true);
    // real -> numeric keeps six digits; numeric ignores trailing zeros
    assert.equal(run("n IN (SELECT r::numeric FROM child)", { n: "0.1" }, reals, ["float4"]), true);
    assert.equal(run("n IN (SELECT r::numeric FROM child)", { n: "0.10" }, reals, ["float4"]), true);
    assert.equal(run("n IN (SELECT r::numeric FROM child)", { n: "0.00001" }, reals, ["float4"]), true);
    assert.equal(run("f IN (SELECT n::float8 FROM child)", { f: "0.1" }, numerics, ["numeric"]), true);
    assert.equal(run("f IN (SELECT n::float8 FROM child)", { f: "1.5" }, numerics, ["numeric"]), true);
    // float8 narrowed to real equals the real; without the cast the real is widened instead
    assert.equal(run("r IN (SELECT f::real FROM child)", { r: "0.1" }, floats, ["float8"]), true);
    assert.equal(run("r IN (SELECT f FROM child)", { r: "0.1" }, floats, ["float8"]), false);
    assert.equal(run("r IN (SELECT f::real FROM child)", { r: "2.5" }, floats, ["float8"]), true);
    assert.equal(run("n IN (SELECT i::numeric FROM child)", { n: "7.0" }, ints, ["int4"]), true);
    assert.equal(run("n IN (SELECT i::numeric FROM child)", { n: "7.5" }, ints, ["int4"]), false);
    assert.equal(run("f IN (SELECT i::float4 FROM child)", { f: "7" }, ints, ["int4"]), true);
    assert.equal(run("f IN (SELECT f::float4 FROM child)", { f: "0.1" }, floats, ["float8"]), false);
    assert.equal(run("f IN (SELECT f::float4 FROM child)", { f: "0.10000000149011612" }, floats, ["float8"]), true);
    // several columns, one with a cast
    const pairs = ['["v:1.5","v:2.5"]', '["v:0.1","v:0.1"]'];
    assert.equal(run("(i, f) IN (SELECT n::int, f FROM child)", { i: "2", f: "0.1" }, pairs, ["numeric", "float8"]), false);
    assert.equal(run("(i, f) IN (SELECT n::int, f FROM child)", { i: "2", f: "2.5" }, pairs, ["numeric", "float8"]), true);
    // a cast to text is matched by the column's text, as before
    assert.equal(run("t IN (SELECT i::text FROM child)", { t: "7" }, ints, ["int4"]), true);
    assert.equal(run("t IN (SELECT i::text FROM child)", { t: "9" }, ints, ["int4"]), false);
  });
});

describe("WHERE evaluator: fourteenth review of #27", () => {
  it("reads an untyped array constant inside a row as the array it is compared with", () => {
    const withArray: RelationInfo = {
      ...rel,
      columns: [
        ...rel.columns,
        { name: "rs", typeOid: 1021, typeName: "float4", typeMod: -1, isKey: false, dimensions: 1 },
      ],
    };
    const m = (where: string, row: RowData, params?: Record<string, string>) =>
      matches(where, { rs: "{0.1}", i: "1", r: "0.1", ...row }, params, withArray);
    // '{0.1}' is a real[] here, so its element is the real 0.1 and not the float8 0.1
    assert.equal(m("rs = '{0.1}'", {}), true);
    assert.equal(m("(rs, i) = ('{0.1}', 1)", {}), true);
    assert.equal(m("(rs, i) <> ('{0.1}', 1)", {}), false);
    assert.equal(m("(rs, i) = ($1, 1)", {}, { "1": "{0.1}" }), true);
    assert.equal(m("(rs, i) IN (('{0.2}', 1), ('{0.1}', 1))", {}), true);
    assert.equal(m("(rs, i) NOT IN (('{0.1}', 1))", {}), false);
    assert.equal(m("(rs, i) IS NOT DISTINCT FROM ('{0.1}', 1)", {}), true);
    assert.equal(m("(rs, i) IS DISTINCT FROM ('{0.1}', 1)", {}), false);
    assert.equal(m("(rs, i) < ('{0.2}', 1)", {}), true);
    assert.equal(m("(rs, i) <= ('{0.1}', 1)", {}), true);
    assert.equal(m("(rs, i) BETWEEN ('{0.1}', 0) AND ('{0.1}', 2)", {}), true);
    assert.equal(m("(i, rs) = (1, '{0.1}')", {}), true);
    // scalars keep their own rule: an untyped constant is a real, a numeric constant is not
    assert.equal(m("(r, i) = ('0.1', 1)", {}), true);
    assert.equal(m("(r, i) = (0.1, 1)", {}), false);
  });

  it("negating an integer or numeric zero gives 0, only floats have -0", () => {
    const zero = { i: "0", b: "0", f: "0", r: "0", n: "0" };
    assert.equal(matches("(-i)::text = '0'", zero), true);
    assert.equal(matches("((-i) || '') = '0'", zero), true);
    assert.equal(matches("concat(-i) = '0'", zero), true);
    assert.equal(matches("(-b)::text = '0'", zero), true);
    assert.equal(matches("(-i)::float8::text = '0'", zero), true);
    assert.equal(matches("(-n)::text = '0'", zero), true);
    assert.equal(matches("(-(i::numeric))::text = '0'", zero), true);
    assert.equal(matches("(-f)::text = '-0'", zero), true);
    assert.equal(matches("(-r)::text = '-0'", zero), true);
    assert.equal(matches("(-(i::float8))::text = '-0'", zero), true);
    assert.equal(matches("(-i)::text = '-3'", { i: "3" }), true);
  });

  it("prints floats with the digits Postgres chooses", () => {
    // Postgres never prints a decimal that is exactly half-way to the next float, although
    // it would read back by round-half-even. Expected values are from Postgres 16.
    assert.equal(formatPgFloat(1e23), "9.999999999999999e+22");
    assert.equal(formatPgFloat(8.41e21), "8.409999999999999e+21");
    assert.equal(formatPgFloat(-5e22), "-4.9999999999999996e+22");
    assert.equal(formatPgFloat(9007199254740992), "9.007199254740992e+15");
    assert.equal(formatPgFloat(1e22), "1e+22");
    assert.equal(formatPgFloat(127874944, true), "1.27874944e+08");
    // two candidates equally close: the even digit
    assert.equal(formatPgFloat(3735678.25, true), "3.7356782e+06");
    assert.equal(formatPgFloat(363975.125, true), "363975.12");
    assert.equal(formatPgFloat(Math.fround(0.1), true), "0.1");
    assert.equal(formatPgFloat(16777216, true), "1.6777216e+07");
    assert.equal(formatPgFloat(-2.5, true), "-2.5");
    assert.equal(matches("f::text = '9.999999999999999e+22'", { f: "9.999999999999999e+22" }), true);
    assert.equal(matches("(r || '') = '363975.12'", { r: "363975.12" }), true);
  });

  it("rounds decimal text, numerics and integers to real in one step", () => {
    // 7.038531e-26 is just below the point half-way between two reals. Its double is that
    // point, and rounding the double again went up to the even neighbour. This is the example
    // in Postgres' float4in.
    assert.equal(toFloatValue("7.038531e-26", true), 7.038530691851209e-26);
    assert.equal(toFloatValue("-7.038531e-26", true), -7.038530691851209e-26);
    assert.equal(toFloatValue(PgNumeric.parse("7.038531e-26"), true), 7.038530691851209e-26);
    assert.equal(matches("'7.038531e-26'::real > 7.038531e-26", {}), false);
    assert.equal(matches("n::real > 7.038531e-26", { n: "0.00000000000000000000000007038531" }), false);
    assert.equal(matches("r < 7.038531e-26", { r: "7.038531e-26" }), true);
    assert.equal(matches("r = '7.038531e-26'", { r: "7.038531e-26" }), true);
    // and it prints as the shortest text that reads back as the same real
    assert.equal(formatPgFloat(7.038530691851209e-26, true), "7.038531e-26");
    assert.equal(matches("r::text = '7.038531e-26'", { r: "7.038531e-26" }), true);
    // the same for the elements of a real[] column
    const withArray: RelationInfo = {
      ...rel,
      columns: [
        ...rel.columns,
        { name: "rs", typeOid: 1021, typeName: "float4", typeMod: -1, isKey: false, dimensions: 1 },
      ],
    };
    assert.equal(matches("7.038531e-26 > ALL(rs)", { rs: "{7.038531e-26}" }, undefined, withArray), true);
    assert.equal(matches("rs = '{7.038531e-26}'", { rs: "{7.038531e-26}" }, undefined, withArray), true);
    // either side of 1 + 2^-24 and of 1 + 3 * 2^-24: both are 1.0000001 as a real
    assert.equal(toFloatValue("1.0000000596046448", true), Math.fround(1.0000001));
    assert.equal(toFloatValue("1.0000000596046447", true), 1);
    assert.equal(toFloatValue("1.0000001788139343", true), Math.fround(1.0000001));
    assert.equal(toFloatValue("1.0000001788139344", true), Math.fround(1.0000002));
    assert.equal(matches("r = 1.0000000596046448::real", { r: "1.0000001" }), true);
    // exactly half-way: ties go to the even neighbour, as before
    assert.equal(toFloatValue("1.000000059604644775390625", true), 1);
    assert.equal(toFloatValue("16777217", true), 16777216);
    // int8 -> real: 2^60 + 2^36 is half-way between two reals, one more must round up
    assert.equal(toFloatValue((1n << 60n) + (1n << 36n), true), 2 ** 60);
    assert.equal(toFloatValue((1n << 60n) + (1n << 36n) + 1n, true), 2 ** 60 + 2 ** 37);
    assert.equal(toFloatValue(-((1n << 60n) + (1n << 36n) + 1n), true), -(2 ** 60 + 2 ** 37));
    // the ends of the range
    assert.equal(formatPgFloat(Math.fround(1.4e-45), true), "1e-45");
    assert.equal(formatPgFloat(3.4028234663852886e38, true), "3.4028235e+38");
    assert.equal(toFloatValue("0.7006492321624086e-45", true), Math.fround(1.4e-45));
    assert.equal(toFloatValue("3.4028235e38", true), 3.4028234663852886e38);
    assert.equal(toFloatValue("Infinity", true), Infinity);
    assert.ok(Number.isNaN(toFloatValue("NaN", true)));
  });
});

describe("WHERE evaluator: sixteenth review of #27", () => {
  it("move-out patterns are made from the key the rows were tagged with", () => {
    const STACK = "stack";
    const HANDLE = "dep-handle";
    const setup = (where: string, types: string[]) => {
      const filter = compileWhereClause(where);
      filter.subqueries[0]!.columnTypes = types;
      const plan = compileSubqueryPlan(filter.ast, STACK);
      const tagOf = (row: RowData, keys: string[]): string | undefined =>
        computeRowSubqueryMetadata({
          plan,
          row: { id: "1", ...row },
          relation: rel,
          subqueryValues: new Map([[0, new Set(keys)]]),
          depHandles: new Map([[0, HANDLE]]),
        }).tags[0];
      const patterns = (removed: string[], remaining: string[]) =>
        buildMoveOutPatterns({
          plan,
          dependencyIndex: 0,
          depHandle: HANDLE,
          removedNamespacedValues: removed,
          relation: rel,
          remainingNamespacedValues: new Set(remaining),
        });
      return { tagOf, patterns };
    };
    const movesOut = (
      where: string,
      types: string[],
      row: RowData,
      depKey: string
    ): boolean => {
      const { tagOf, patterns } = setup(where, types);
      const tag = tagOf(row, [depKey]);
      assert.ok(tag, `${where}: the row is tagged`);
      return patterns([depKey], []).some((p) => doesTagMatchPattern(tag, p));
    };

    // numeric: 1.5 and 1.50 are one value
    assert.equal(movesOut("n IN (SELECT x FROM child)", ["numeric"], { n: "1.5" }, "v:1.50"), true);
    assert.equal(movesOut("n IN (SELECT x FROM child)", ["numeric"], { n: "1.500" }, "v:1.5"), true);
    assert.equal(movesOut("i IN (SELECT x FROM child)", ["numeric"], { i: "1" }, "v:1.0"), true);
    // a real next to a float8 is compared as the float8 it widens to
    assert.equal(
      movesOut("r IN (SELECT x FROM child)", ["float8"], { r: "1e-05" }, "v:9.999999747378752e-06"),
      true
    );
    assert.equal(movesOut("f IN (SELECT x FROM child)", ["float8"], { f: "0" }, "v:-0"), true);
    assert.equal(
      movesOut("f IN (SELECT x FROM child)", ["int8"], { f: "9.007199254740992e+15" }, "v:9007199254740993"),
      true
    );
    // a cast on the SELECT target is applied to the dependency value first
    assert.equal(
      movesOut("f IN (SELECT x::float8 FROM child)", ["float4"], { f: "9.999999747378752e-06" }, "v:1e-05"),
      true
    );
    assert.equal(movesOut("i IN (SELECT x::int FROM child)", ["numeric"], { i: "2" }, "v:1.5"), true);
    // composite keys, with one number column
    assert.equal(
      movesOut("(i, n) IN (SELECT x, y FROM child)", ["int4", "numeric"], { i: "1", n: "1.5" }, '["v:1","v:1.50"]'),
      true
    );
    assert.equal(
      movesOut("(t, n) IN (SELECT x, y FROM child)", ["text", "numeric"], { t: "a", n: "2" }, '["v:a","v:2.00"]'),
      true
    );

    // Two dependency values that are equal: the row stays until the last one is gone.
    const both = setup("n IN (SELECT x FROM child)", ["numeric"]);
    const tag = both.tagOf({ n: "1.500" }, ["v:1.5", "v:1.50"])!;
    assert.deepEqual(both.patterns(["v:1.50"], ["v:1.5"]), []);
    assert.deepEqual(both.patterns(["v:1.5"], ["v:1.50"]), []);
    assert.equal(both.patterns(["v:1.5"], ["v:2"]).some((p) => doesTagMatchPattern(tag, p)), true);
    assert.equal(both.patterns(["v:1.5", "v:1.50"], []).some((p) => doesTagMatchPattern(tag, p)), true);
    // a different value does not move the row out
    assert.equal(both.patterns(["v:2.50"], ["v:1.5"]).some((p) => doesTagMatchPattern(tag, p)), false);
    // rows tagged before tags had this form (by the dependency's own text) are still found
    assert.ok(
      both.patterns(["v:1.50"], []).some((p) => p.value === makeSubqueryValueHash(STACK, HANDLE, "v:1.50"))
    );

    // Keys compared by their text are tagged and moved out as before.
    for (const [where, types, row, key] of [
      ["t IN (SELECT x FROM child)", ["text"], { t: "1.50" }, "v:1.50"],
      ["i IN (SELECT x FROM child)", ["int4"], { i: "7" }, "v:7"],
      ["b IN (SELECT x FROM child)", ["int8"], { b: "9007199254740993" }, "v:9007199254740993"],
      ["(i, t) IN (SELECT x, y FROM child)", ["int4", "text"], { i: "7", t: "a" }, '["v:7","v:a"]'],
    ] as Array<[string, string[], RowData, string]>) {
      const s = setup(where, types);
      const hash = makeSubqueryValueHash(STACK, HANDLE, key);
      assert.equal(s.tagOf(row, [key]), hash, where);
      assert.deepEqual(s.patterns([key], []), [{ pos: 0, value: hash }], where);
    }
    // and so is a shape whose dependency column types are not known yet
    const untyped = compileWhereClause("n IN (SELECT x FROM child)");
    const untypedPlan = compileSubqueryPlan(untyped.ast, STACK);
    assert.deepEqual(
      buildMoveOutPatterns({
        plan: untypedPlan,
        dependencyIndex: 0,
        depHandle: HANDLE,
        removedNamespacedValues: ["v:1.50"],
      }),
      [{ pos: 0, value: makeSubqueryValueHash(STACK, HANDLE, "v:1.50") }]
    );
  });

  it("a numeric array constant with an exponent beyond the supported range is refused", () => {
    const withArrays: RelationInfo = {
      ...rel,
      columns: [
        ...rel.columns,
        { name: "ns", typeOid: 1231, typeName: "numeric", typeMod: -1, isKey: false, dimensions: 1 },
        { name: "fs", typeOid: 1022, typeName: "float8", typeMod: -1, isKey: false, dimensions: 1 },
        { name: "tags", typeOid: 1009, typeName: "text", typeMod: -1, isKey: false, dimensions: 1 },
      ],
    };
    const problems = (where: string, params?: Record<string, string>) =>
      compileWhereClause(where, params).collationProblems(withArrays);
    for (const [where, params] of [
      ["n = ANY('{1e1001}'::numeric[])"],
      ["n = ANY('{1e1001}')"],
      ["n = ANY('{1, \"1e1001\"}'::decimal[])"],
      ["n = ANY($1::numeric[])", { "1": "{1e1001}" }],
      ["n = ALL($1)", { "1": "{1, 1e-1001}" }],
      ["ns = '{1e1001}'"],
      ["ns = $1", { "1": "{1e1001}" }],
      ["ns @> '{{1},{1e1001}}'"],
      ["ns && '{1e1001}'"],
      ["ns IN ('{1}', '{1e1001}')"],
      ["ns BETWEEN '{1}' AND '{1e1001}'"],
      ["ns IS DISTINCT FROM '{1e1001}'"],
      ["ns || '{1e1001}' = ns"],
      ["coalesce(ns, '{1e1001}') = ns"],
      ["(ns, i) = ('{1e1001}', 1)"],
      ["(ns, i) IN (('{1e1001}', 1))"],
      ["ns = ARRAY['1e1001']::numeric[]"],
    ] as Array<[string, Record<string, string>?]>) {
      const found = problems(where, params);
      assert.equal(found.length, 1, where);
      assert.match(found[0]!, /numeric constant "1e-?1001" is out of range/, where);
    }
    // In range, not numeric, or not an array of numbers: served.
    for (const where of [
      "n = ANY('{1e1000, 2e-1000}')",
      "ns = '{1e1000}'",
      "f = ANY('{1e300}')",
      "fs = '{1e300}'",
      "t = ANY('{1e1001}')",
      "tags && '{1e1001}'",
      "tags = '{1e1001}'::text[]",
    ]) {
      assert.deepEqual(problems(where), [], where);
    }
    const big = `1${"0".repeat(1000)}`;
    assert.equal(matches("n = ANY('{1e1000}')", { n: big }, undefined, withArrays), true);
    assert.equal(matches("ns = '{1e1000}'", { ns: `{${big}}` }, undefined, withArrays), true);
    // The array is read for every row, so its exponents count toward the total of the clause.
    const many = Array.from({ length: 5 }, (_, i) => `${i + 1}e1000`).join(",");
    assert.match(problems(`n = ANY('{${many}}')`)[0]!, /add up to 5000/);
    assert.deepEqual(problems(`t = ANY('{${many}}')`), []);
    assert.deepEqual(problems("n = ANY('{1e1000,2e1000,3e1000,4e1000}')"), []);
  });

  it("a JSON null is a value, not SQL NULL", () => {
    const withJson: RelationInfo = {
      ...rel,
      columns: [
        ...rel.columns,
        { name: "j", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false },
        { name: "js", typeOid: 3807, typeName: "jsonb", typeMod: -1, isKey: false, dimensions: 1 },
      ],
    };
    const m = (where: string, row: RowData) => matches(where, row, undefined, withJson);
    const N = { j: "null", i: "1" };
    // Expected values are what Postgres 16 returns (unknown counts as not selected).
    for (const [where, expected] of [
      ["(j, i) = ('null'::jsonb, 1)", true],
      ["(j, i) <> ('null'::jsonb, 1)", false],
      ["(j, i) IN (('1'::jsonb, 1), ('null'::jsonb, 1))", true],
      ["(j, i) NOT IN (('null'::jsonb, 1))", false],
      ["(j, i) IS NOT DISTINCT FROM ('null'::jsonb, 1)", true],
      ["(j, i) IS DISTINCT FROM ('null'::jsonb, 1)", false],
      ["(j, i) < ('1'::jsonb, 1)", true],
      ["(j, i) <= ('null'::jsonb, 1)", true],
      ["j = 'null'::jsonb", true],
      ["j <> 'null'::jsonb", false],
      ["j IS NULL", false],
      ["j IS NOT NULL", true],
      ["j IN ('1'::jsonb, 'null'::jsonb)", true],
      ["j NOT IN ('1'::jsonb)", true],
      ["j <> '1'::jsonb", true],
      ["j = '{}'::jsonb", false],
      ["j = '[]'::jsonb", false],
      ["j IS DISTINCT FROM '1'::jsonb", true],
      ["j IS NOT DISTINCT FROM 'null'::jsonb", true],
      ["j BETWEEN 'null'::jsonb AND '1'::jsonb", true],
      ["nullif(j, 'null'::jsonb) IS NULL", true],
      ["nullif(j, '1'::jsonb) IS NULL", false],
      ["coalesce(j, '1'::jsonb) = 'null'::jsonb", true],
      ["j::text = 'null'", true],
      ["j::text || 'x' = 'nullx'", true],
      // jsonb orders null before everything except an empty array. Shapes with an ordering
      // comparison on jsonb are refused since the eighteenth review (the rest of the jsonb
      // order is not implemented); these keep a JSON null from being read as SQL NULL there.
      ["j < '1'::jsonb", true],
      ["j < '\"a\"'::jsonb", true],
      ["j < 'false'::jsonb", true],
      ["j < '{}'::jsonb", true],
      ["j < '[1]'::jsonb", true],
      ["j < '[]'::jsonb", false],
      ["j > '[]'::jsonb", true],
      // containment
      ["j @> 'null'::jsonb", true],
      ["j <@ '[1, null]'::jsonb", true],
      ["j @> '[null]'::jsonb", false],
      ["'[null]'::jsonb @> j", true],
      ["'[1]'::jsonb @> j", false],
      ["'[[null]]'::jsonb @> j", false],
      ["'{\"a\":1}'::jsonb @> j", false],
      ["j @> '{}'::jsonb", false],
    ] as Array<[string, boolean]>) {
      // With typed WHERE values (#39) ordering jsonb is refused when the shape is created,
      // so those clauses are never evaluated; the rest must still give Postgres's answer.
      const ordersJsonb = / (<|<=|>|>=|BETWEEN) /.test(where) && !where.includes("@>") && !where.includes("<@");
      const refused = compileWhereClause(where).typeProblems(withJson);
      if (ordersJsonb) assert.match(refused[0] ?? "", /orders jsonb values/, where);
      else {
        assert.deepEqual(refused, [], where);
        assert.equal(m(where, N), expected, where);
      }
    }
    // SQL NULL is still NULL
    assert.equal(m("j IS NULL", { j: null }), true);
    assert.equal(m("j = 'null'::jsonb", { j: null }), false);
    assert.equal(m("(j, i) = ('null'::jsonb, 1)", { j: null, i: "1" }), false);
    assert.equal(m("(j, i) IS NOT DISTINCT FROM ('null'::jsonb, 1)", { j: null, i: "1" }), false);
    assert.equal(m("coalesce(j, 'null'::jsonb) = 'null'::jsonb", { j: null }), true);
    // and other JSON values are not a JSON null
    assert.equal(m("j = 'null'::jsonb", { j: "[null]" }), false);
    assert.equal(m("j = 'null'::jsonb", { j: '"null"' }), false);
    assert.equal(m("j = 'null'::jsonb", { j: "0" }), false);
    assert.equal(m("j = 'null'::jsonb", { j: "false" }), false);
    assert.equal(m("j = '[null]'::jsonb", { j: "[null]" }), true);
    assert.equal(m(`j @> '{"a": null}'::jsonb`, { j: '{"a": null, "b": 1}' }), true);
    // elements of a jsonb[]: a JSON null element is not a NULL element
    assert.equal(m("js @> ARRAY['null'::jsonb]", { js: '{"null"}' }), true);
    assert.equal(m("js = ARRAY['null'::jsonb]", { js: '{"null"}' }), true);
    assert.equal(m("js = ARRAY['null'::jsonb]", { js: "{NULL}" }), false);
    assert.equal(m("'null'::jsonb = ANY(js)", { js: '{"null","1"}' }), true);
    assert.equal(m("'null'::jsonb = ANY(js)", { js: '{NULL,"1"}' }), false);
  });
});

describe("WHERE evaluator: seventeenth review of #27", () => {
  const problems = (where: string, params?: Record<string, string>) =>
    compileWhereClause(where, params).collationProblems(rel);
  const refused = (cases: Array<[string, Record<string, string>?]>) => {
    for (const [where, params] of cases) {
      const found = problems(where, params);
      assert.equal(found.length, 1, where);
      assert.match(found[0]!, /numeric constant "1e-?1001" is out of range/, where);
    }
  };

  it("a numeric constant beyond the supported exponent in a row comparison field is refused", () => {
    // Postgres compares rows field by field, each pair in its own type: with n = 10^1001,
    // (n, i) = ('1e1001', 1) is true there. The evaluator can't read the constant, so the
    // shape is refused instead of silently missing the row.
    refused([
      ["(n, i) = ('1e1001', 1)"],
      ["('1e1001', 1) = (n, i)"],
      ["(i, n) != (1, '1e-1001')"],
      ["(n, i) = ($1, 1)", { "1": "1e1001" }],
      ["(n, i) < ('1e1001', 1)"],
      ["(n, i) >= ($1, $2)", { "1": "1e1001", "2": "1" }],
      ["(n, i) IN (('1e1001', 1))"],
      ["(n, i) IN (('1', 1), ('2', 2), ($1, 3))", { "1": "1e1001" }],
      ["(n, i) NOT IN (('1e1001', 1))"],
      ["(n, i) BETWEEN ('1', 1) AND ('1e1001', 1)"],
      ["(n, i) BETWEEN ('1e1001', 1) AND ('2', 1)"],
      ["(n, i) IS DISTINCT FROM ('1e1001', 1)"],
      ["(n, i) IS NOT DISTINCT FROM ('1e1001', 1)"],
      ["(n + 1, i) = ('1e1001', 1)"],
      ["(i, (n, i)) = (1, ('1e1001', 1))"],
      ["NOT ((n, i) = ('1e1001', 1)) OR i = 2"],
    ]);
    // In range, or a field that is not compared as a numeric: served.
    for (const where of [
      "(n, i) = ('1e1000', 1)",
      "(t, i) = ('1e1001', 1)",
      "(n, t) = ('1e1000', '1e1001')",
      "(n, t) IN (('1', '1e1001'), ('2', '1e5000'))",
      "(f, i) = ('1e300', 1)",
    ]) {
      assert.deepEqual(problems(where), [], where);
    }
    const big = `1${"0".repeat(1000)}`;
    assert.equal(matches("(n, i) = ('1e1000', 1)", { n: big, i: 1 }), true);
    assert.equal(matches("(n, i) = ('1e1000', 1)", { n: big, i: 2 }), false);
    assert.equal(matches("(n, i) IN (('1', 1), ('1e1000', 1))", { n: big, i: 1 }), true);
    // The fields count toward the total of the clause like any other constant.
    const five = Array.from({ length: 5 }, (_, i) => `(n, i) = ('1e1000', ${i})`).join(" OR ");
    assert.match(problems(five)[0]!, /add up to 5000/);
  });

  it("the same constant as an argument of greatest, least, coalesce or nullif is refused", () => {
    refused([
      ["greatest(n, '1e1001') = n"],
      ["least(n, '1e1001') = n"],
      ["least(i, 2.5, '1e1001') = n"],
      ["coalesce(n, '1e1001') = n"],
      ["n = coalesce($1, n)", { "1": "1e1001" }],
      ["nullif(n, '1e1001') IS NULL"],
      ["nullif('1e1001', n) IS NULL"],
      ["(coalesce(n, '1e1001'), i) = (n, 1)"],
      // a cast to text leaves the constant as it is
      ["n = '1e1001'::text::numeric"],
      ["n = $1::text::numeric", { "1": "1e1001" }],
      ["n = '1e1001'::varchar::text::numeric"],
    ]);
    for (const where of [
      "greatest(n, '1e1000') = n",
      "coalesce(t, '1e1001') = 'x'",
      "greatest(t, '1e1001') = 'x'",
      "nullif(t, '1e1001') IS NULL",
      "greatest(f, '1e300') = f",
      "t = '1e1001'::text",
      "n::text = '1e1001'::text",
    ]) {
      assert.deepEqual(problems(where), [], where);
    }
    const big = `1${"0".repeat(1000)}`;
    assert.equal(matches("greatest(n, '1e1000') = n", { n: big }), true);
    assert.equal(matches("nullif(n, '1e1000') IS NULL", { n: big }), true);
    assert.equal(matches("n = '1e1000'::text::numeric", { n: big }), true);
  });
});

describe("WHERE evaluator: eighteenth review of #27", () => {
  const withJson: RelationInfo = {
    ...rel,
    columns: [
      ...rel.columns,
      { name: "j", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false },
      { name: "js", typeOid: 3807, typeName: "jsonb", typeMod: -1, isKey: false, dimensions: 1 },
    ],
  };
  const problems = (where: string, params?: Record<string, string>) =>
    compileWhereClause(where, params).collationProblems(withJson);

  it("an ordering comparison on jsonb is refused", () => {
    // Postgres orders jsonb by rules of its own: [null] < [1], 2 < [1], [3] < [1, 2]. The
    // evaluator has no jsonb ordering (inside ANY/ALL it even used the SQL array rules, where
    // NULL sorts last), so these shapes are refused instead of selecting other rows.
    for (const [where, params] of [
      ["j < '[1]'::jsonb"],
      ["'[1]'::jsonb >= j"],
      ["j <= $1", { "1": "[1]" }],
      ["j < ANY(ARRAY['[1]'::jsonb])"],
      ["j > ALL(ARRAY['[1]'::jsonb])"],
      ["j >= ANY('{\"[1]\"}'::jsonb[])"],
      ["'[1]'::jsonb < ANY(js)"],
      ["j <= ALL(js)"],
      ["js < ARRAY['[1]'::jsonb]"],
      ["js >= '{}'"],
      ["j BETWEEN '[null]'::jsonb AND '[1]'::jsonb"],
      ["'[1]'::jsonb BETWEEN j AND j"],
      ["j NOT BETWEEN SYMMETRIC '1'::jsonb AND '2'::jsonb"],
      ["js BETWEEN ARRAY['1'::jsonb] AND ARRAY['2'::jsonb]"],
      ["greatest(j, '[1]'::jsonb) = j"],
      ["least('[1]'::jsonb, j) = j"],
      ["greatest(js, ARRAY['1'::jsonb]) = js"],
      ["(j, i) < ('[1]'::jsonb, 1)"],
      ["(i, j) >= (1, '[1]'::jsonb)"],
      ["(js, i) <= (ARRAY['1'::jsonb], 1)"],
      ["(i, j) BETWEEN (1, '1'::jsonb) AND (2, '2'::jsonb)"],
      ["coalesce(j, '1'::jsonb) < '2'::jsonb"],
      ["i = 1 OR NOT (j > '1'::jsonb)"],
    ] as Array<[string, Record<string, string>?]>) {
      const found = problems(where, params);
      assert.equal(found.length, 1, where);
      assert.match(found[0]!, /on jsonb is not supported/, where);
    }
  });

  it("equality and containment on jsonb are served and match Postgres", () => {
    // Expected values are what Postgres 16 returns for j = '[null]', js = '{"[null]","2"}'.
    const row = { j: "[null]", js: '{"[null]","2"}', i: "1" };
    for (const [where, expected] of [
      ["j = '[null]'::jsonb", true],
      ["j != '[1]'::jsonb", true],
      ["j = ANY(ARRAY['[1]'::jsonb, '[null]'::jsonb])", true],
      ["j = ANY(ARRAY['[1]'::jsonb])", false],
      ["j != ALL(ARRAY['[1]'::jsonb, '2'::jsonb])", true],
      ["j != ANY(ARRAY['[null]'::jsonb])", false],
      ["j = ANY(js)", true],
      ["'2'::jsonb = ANY(js)", true],
      ["'[1]'::jsonb != ALL(js)", true],
      ["j IN ('[1]'::jsonb, '[null]'::jsonb)", true],
      ["j IS NOT DISTINCT FROM '[null]'::jsonb", true],
      ["js = ARRAY['[null]'::jsonb, '2'::jsonb]", true],
      ["js != ARRAY['[null]'::jsonb]", true],
      ["(j, i) = ('[null]'::jsonb, 1)", true],
      ["(js, i) != (ARRAY['[null]'::jsonb], 1)", true],
      ["nullif(j, '[null]'::jsonb) IS NULL", true],
      ["j @> '[null]'::jsonb", true],
      ["j <@ '[1, null]'::jsonb", true],
      // text and numbers taken out of a jsonb value are ordered as usual
      ["j::text < '[z'", true],
      ["i < 2 AND j = '[null]'::jsonb", true],
    ] as Array<[string, boolean]>) {
      assert.deepEqual(problems(where), [], where);
      assert.equal(matches(where, row, undefined, withJson), expected, where);
    }
  });
});

describe("WHERE evaluator: nineteenth review of #27", () => {
  const withTexts: RelationInfo = {
    ...rel,
    columns: [
      ...rel.columns,
      { name: "tx", typeOid: 1009, typeName: "text", typeMod: -1, isKey: false, dimensions: 1 },
    ],
  };
  const m = (where: string, row: RowData) => matches(where, row, undefined, withTexts);
  const zeros = (count: number) => "0".repeat(count);

  it("the exponent limit for constants does not apply to a text column cast to numeric", () => {
    // Expected values are what Postgres 16 returns. The text is row data: Postgres reads it up
    // to the limits of its numeric format, and so must the filter, or a valid shape would
    // drop the row (t::numeric = n) or admit it (t::numeric IS NULL).
    const big = `1${zeros(1001)}`;
    const row = { t: "1e1001", n: big, tx: '{"1e1001",2}' };
    for (const [where, expected] of [
      ["t::numeric IS NULL", false],
      ["t::numeric = n", true],
      ["t::numeric > 0", true],
      ["t::text::numeric = n", true],
      ["t::numeric + 1 > n", true],
      ["t::numeric BETWEEN n AND n", true],
      ["(t::numeric, i) = (n, 1)", true],
      ["n = ANY(tx::numeric[])", true],
      ["tx::numeric[] = ARRAY[n, 2]", true],
    ] as Array<[string, boolean]>) {
      assert.deepEqual(compileWhereClause(where).collationProblems(withTexts), [], where);
      assert.equal(m(where, { ...row, i: "1" }), expected, where);
    }
    // The largest and smallest values of the numeric format.
    assert.equal(m("t::numeric = n", { t: "1e131071", n: `1${zeros(131071)}` }), true);
    assert.equal(m("t::numeric = n", { t: "9999e131068", n: `9999${zeros(131068)}` }), true);
    assert.equal(m("t::numeric = n", { t: "1e-16383", n: `0.${zeros(16382)}1` }), true);
    assert.equal(m("t::numeric = n", { t: "-2.5e2000", n: `-25${zeros(1999)}` }), true);
    assert.equal(m("t::numeric = 0", { t: "0e500000" }), true);
    // Beyond them Postgres raises an error for the row; the filter does not select it.
    for (const t of ["1e131072", "10000e131068", "1e-16384", "1.5e-16383", "0e-20000", "1e99999999999"]) {
      assert.equal(m("t::numeric > 0 OR t::numeric <= 0", { t }), false, t);
    }
    // A constant is still limited, and refused when the shape is created.
    for (const where of ["n = '1e1001'", "t::numeric = '1e1001'", "t::numeric = $1"]) {
      const found = compileWhereClause(where, { "1": "1e1001" }).collationProblems(withTexts);
      assert.match(found[0]!, /numeric constant "1e1001" is out of range/, where);
    }
  });

  it("numerics with more than 1000 digits after the decimal point are exact", () => {
    // Postgres keeps up to 16383 of them, on input and in a product.
    const tiny = `0.${zeros(1000)}4`;
    assert.equal(m("n > 0", { n: tiny }), true);
    assert.equal(m("n = 0", { n: tiny }), false);
    assert.equal(m("n < f::numeric", { n: tiny, f: "1e-300" }), true);
    assert.equal(m("n::text = t", { n: tiny, t: tiny }), true);
    assert.equal(m("t::numeric = n", { t: "4e-1001", n: tiny }), true);
    // 0.111...(600 digits) squared has 1200 digits, all kept
    const a = `0.${"1".repeat(600)}`;
    const square = `0.${(BigInt("1".repeat(600)) ** 2n).toString().padStart(1200, "0")}`;
    assert.equal(m("(n * n)::text = t", { n: a, t: square }), true);
    assert.equal(m("n * n = t::numeric", { n: a, t: square }), true);
    assert.equal(m("n * n = t::numeric", { n: a, t: `${square.slice(0, 1002)}` }), false);
    assert.equal(m("n * 2 > n", { n: tiny }), true);
    // ...and a product is rounded to 16383 digits, away from zero on a tie
    const b = `0.${"7".repeat(9000)}`;
    assert.equal(m("length((n * n)::text) = 16385", { n: b }), true);
    // Postgres: right((n * n)::text, 12) is 395061728395 (the digit after it is a 0)
    assert.equal(m("(n * n)::text LIKE '%395061728395'", { n: b }), true);
  });
});

describe("WHERE evaluator: twentieth review of #27", () => {
  const withTexts: RelationInfo = {
    ...rel,
    columns: [
      ...rel.columns,
      { name: "v", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, collation: C },
      { name: "tx", typeOid: 1009, typeName: "text", typeMod: -1, isKey: false, dimensions: 1 },
    ],
  };
  const m = (where: string, row: RowData) => matches(where, row, undefined, withTexts);
  const problems = (where: string, params?: Record<string, string>) =>
    compileWhereClause(where, params).collationProblems(withTexts);
  const big = `1${"0".repeat(1001)}`;

  it("column text passed through functions is read as a number without the limit for constants", () => {
    // Expected values are what Postgres 16 returns. lower(t), coalesce(t, '0') and t || v are
    // still row data: no part of the number comes from the where clause.
    const row = { t: "1E1001", v: "1e1002", n: big, tx: '{"1e1001"}', i: "1" };
    for (const [where, expected] of [
      ["lower(t)::numeric IS NULL", false],
      ["lower(t)::numeric = n", true],
      ["upper(t)::numeric > 0", true],
      ["trim(t)::numeric = n", true],
      ["btrim(t, 'x')::numeric = n", true],
      ["lower(t)::text::numeric = n", true],
      ["coalesce(t, '0')::numeric IS NULL", false],
      ["coalesce(t, '0')::numeric = n", true],
      ["coalesce(t, v, '7')::numeric = n", true],
      ["nullif(t, '')::numeric > 0", true],
      ["nullif(t, v)::numeric = n", true],
      ["least(t, '5')::numeric = n", true],
      ["coalesce(nullif(trim(t), ''), '0')::numeric = n", true],
      ["lower(v)::numeric > lower(t)::numeric", true],
      ["lower(t)::numeric + 1 > n", true],
      ["(lower(t)::numeric, i) = (n, 1)", true],
      ["n = ANY(ARRAY[lower(t)]::numeric[])", true],
      ["ARRAY[t, '5']::numeric[] = ARRAY[n, 5]", true],
      ["ARRAY[coalesce(t, '0')]::numeric[] = ARRAY[n]", true],
      ["coalesce(tx, '{}')::numeric[] = ARRAY[n]", true],
      ["nullif(tx, '{}')::numeric[] = ARRAY[n]", true],
      ["(tx || t)::numeric[] = ARRAY[n, n]", true],
    ] as Array<[string, boolean]>) {
      assert.deepEqual(problems(where), [], where);
      assert.equal(m(where, row), expected, where);
    }
    // The other argument is used when the column is NULL.
    assert.equal(m("coalesce(t, '7')::numeric = 7", { t: null }), true);
    assert.equal(m("coalesce(t, v)::numeric > n", { t: null, v: "1e1002", n: big }), true);
    // Column texts joined to one number.
    assert.equal(m("(t || v)::numeric = n", { t: "1E10", v: "01", n: big }), true);
    assert.equal(m("concat(lower(t), v)::numeric = n", { t: "1E10", v: "01", n: big }), true);
    // Beyond the numeric format Postgres raises an error for the row; it is not selected.
    assert.equal(m("lower(t)::numeric > 0 OR lower(t)::numeric <= 0", { t: "1E131072" }), false);
    assert.equal(m("lower(t)::numeric = n", { t: "1E131071", n: `1${"0".repeat(131071)}` }), true);
  });

  it("a constant that can be the value of a numeric cast is held to the limit for constants", () => {
    for (const [where, params] of [
      ["coalesce(t, '1e1001')::numeric > 0"],
      ["coalesce(t, $1)::numeric > 0", { "1": "1e1001" }],
      ["coalesce('1e1001', t)::numeric > 0"],
      ["least(t, '1e1001')::numeric > 0"],
      ["greatest(lower(t), '1e1001')::numeric > 0"],
      ["nullif('1e1001', t)::numeric > 0"],
      ["lower('1E1001')::numeric > 0"],
      ["trim(' 1e1001 ')::numeric > 0"],
      ["upper($1)::numeric > 0", { "1": "1e1001" }],
      ["ARRAY[coalesce(t, '1e1001')]::numeric[] = ARRAY[n]"],
      ["coalesce(tx, '{1e1001}')::numeric[] = ARRAY[n]"],
    ] as Array<[string, Record<string, string>?]>) {
      const found = problems(where, params);
      assert.equal(found.length, 1, where);
      assert.match(found[0]!, /is out of range: where clauses support exponents up to 1000/, where);
    }
    // Not read as a number, or within the limit: served.
    for (const where of [
      "coalesce(t, '1e1001') = '1e1001'",
      "lower(t) = '1e1001'",
      "(t || 'e1001') = '1e1001'",
      "nullif(t, '1e1001')::numeric > 0",
      "coalesce(t, '1e1000')::numeric > 0",
      "coalesce(tx, '{1e1000}')::numeric[] = ARRAY[n]",
    ]) {
      assert.deepEqual(problems(where), [], where);
    }
    assert.equal(m("coalesce(t, '1e1000')::numeric = n", { t: null, n: `1${"0".repeat(1000)}` }), true);
    assert.equal(m("nullif(t, '1e1001')::numeric IS NULL", { t: "1e1001" }), true);
    // Text joined with a constant is read as before.
    assert.equal(m("('0' || t)::numeric = 5", { t: "5" }), true);
    assert.equal(m("(t || '')::numeric = n", { t: "1e1000", n: `1${"0".repeat(1000)}` }), true);
  });
});
