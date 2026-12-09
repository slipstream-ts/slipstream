/**
 * Review of PR #24: jsonb equality must follow Postgres (`jsonb = jsonb`), where
 * values inside a document are never coerced across JSON types.
 * Expected results were taken from PostgreSQL 16 (`select a::jsonb = b::jsonb`).
 */
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { compileWhereClause, sqlEquals } from "../src/where/evaluator.ts";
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
