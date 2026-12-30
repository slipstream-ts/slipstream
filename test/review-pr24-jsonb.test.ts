/**
 * Review of PR #24: jsonb equality must follow Postgres (`jsonb = jsonb`), where
 * values inside a document are never coerced across JSON types.
 * Expected results were taken from PostgreSQL 16 (`select a::jsonb = b::jsonb`).
 */
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { compileWhereClause, sqlEquals } from "../src/where/evaluator.ts";
import { evaluateSubsetInMemory } from "../src/where/subset.ts";
import type { RelationInfo } from "../src/types.ts";

const relation: RelationInfo = {
  oid: 1,
  schema: "public",
  table: "docs",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "j", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false, dimensions: 0 },
  ],
} as RelationInfo;

// [column value, literal, Postgres result of `column = literal::jsonb`]
const cases: Array<[string, string, boolean]> = [
  [`{"a":1}`, `{"a":1}`, true],
  [`{"a":1}`, `{"a":1.0}`, true],
  [`{"b":2,"a":1}`, `{"a":1,"b":2}`, true],
  [`{"a":"x","b":[true,null,{"c":[]}]}`, `{"b":[true,null,{"c":[]}],"a":"x"}`, true],
  [`{"a":1}`, `{"a":"1"}`, false],
  [`{"a":true}`, `{"a":"true"}`, false],
  [`{"a":true}`, `{"a":1}`, false],
  [`{"a":false}`, `{"a":0}`, false],
  [`{"a":null}`, `{"a":"null"}`, false],
  [`{"a":[1,2]}`, `{"a":[1,"2"]}`, false],
  [`{"a":[1,2]}`, `{"a":"{1,2}"}`, false],
  [`{"a":{"b":1}}`, `{"a":{"b":"1"}}`, false],
  [`{"a":"x","b":[true,null,{"c":[]}]}`, `{"a":"x","b":[true,null,{"c":{}}]}`, false],
  [`{"a":1}`, `true`, false],
  [`{"a":1}`, `"[object Object]"`, false],
];

describe("jsonb object equality matches Postgres", () => {
  it("sqlEquals does not coerce values nested inside JSON objects", () => {
    for (const [a, b, expected] of cases) {
      assert.equal(
        sqlEquals(JSON.parse(a), JSON.parse(b)),
        expected,
        `${a} = ${b} should be ${expected}`
      );
      assert.equal(
        sqlEquals(JSON.parse(b), JSON.parse(a)),
        expected,
        `${b} = ${a} should be ${expected}`
      );
    }
  });

  it("WHERE j = '...'::jsonb, <>, IN and IS DISTINCT FROM agree with Postgres", () => {
    for (const [a, b, expected] of cases) {
      const row = { id: 1, j: a };
      const lit = b.replace(/'/g, "''");
      assert.equal(
        compileWhereClause(`j = '${lit}'::jsonb`).evaluate(row, relation),
        expected,
        `j = ${b} with j = ${a}`
      );
      assert.equal(
        compileWhereClause(`j <> '${lit}'::jsonb`).evaluate(row, relation),
        !expected,
        `j <> ${b} with j = ${a}`
      );
      assert.equal(
        compileWhereClause(`j IN ('{"zz":0}'::jsonb, '${lit}'::jsonb)`).evaluate(row, relation),
        expected,
        `j IN (..., ${b}) with j = ${a}`
      );
      assert.equal(
        compileWhereClause(`j IS DISTINCT FROM '${lit}'::jsonb`).evaluate(row, relation),
        !expected,
        `j IS DISTINCT FROM ${b} with j = ${a}`
      );
    }
  });
});

it("orders JSONB subset pages by value and keeps SQL null separate", () => {
  // SELECT j FROM unnest(...::jsonb[]) j ORDER BY j on PostgreSQL 17.
  const ordered = [
    '[]', 'null', '"a"', '2', '10', 'false', 'true', '[2]', '[10]', '[[]]',
    '[2,3]', '{}', '{"v":2}', '{"v":10}', '{"v":1,"aa":4}', null,
  ];
  const rows = ordered.map((j, id) => ({ id, j })).reverse();
  const sorted = evaluateSubsetInMemory(rows, relation, { orderBy: "j" });
  assert.deepEqual(sorted.map(row => row.j), ordered);
  const page = evaluateSubsetInMemory(rows, relation, {
    orderBy: "j DESC NULLS LAST", offset: 1, limit: 2,
  });
  assert.deepEqual(page.map(row => row.j), ['{"v":10}', '{"v":2}']);
});

it("compares objects of one size by their keys in Postgres storage order", () => {
  // Shorter keys (in UTF-8 bytes) come first, whatever order the text has them in.
  // SELECT j FROM unnest(...::jsonb[]) j ORDER BY j on PostgreSQL 17, C collation.
  const ordered = [
    '{"a": 1, "aa": 1}', '{"b": 0, "a": 1}', '{"a": 2, "b": 0}',
    '{"b": 1, "d": 1}', '{"aa": 1, "c": 1}', '{"é": 1, "z": 1}',
  ];
  const rows = ordered.map((j, id) => ({ id, j })).reverse();
  const sorted = evaluateSubsetInMemory(rows, relation, { orderBy: "j" });
  assert.deepEqual(sorted.map(row => row.j), ordered);
});
