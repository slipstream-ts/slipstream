/**
 * Text arrays, subqueries and case-insensitive collations under collations the evaluator
 * doesn't model (issue #143). Plain text columns are covered in where-collation tests; these
 * forms used to slip past the collation check and be compared byte by byte.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { compileWhereClause } from "../src/where/evaluator.ts";
import { checkUnmodelledColumnUses } from "../src/live/column-types.ts";
import { LiveSqlValidationError, parseLiveSelect } from "../src/live/pg-ast.ts";
import type { PgCollationInfo, RelationColumn, RelationInfo } from "../src/types.ts";

const EN: PgCollationInfo = {
  name: "en_US.utf8",
  byteOrder: false,
  asciiCase: false,
  caseRules: "simple",
  deterministic: true,
  databaseDefault: true,
};
const C: PgCollationInfo = { ...EN, name: "C", byteOrder: true, caseRules: "ascii" };
/** en_US named on a column, not inherited from the database. */
const { databaseDefault: _, ...EN_COLUMN } = EN;
const ND: PgCollationInfo = {
  name: "nd_ci",
  byteOrder: false,
  asciiCase: false,
  caseRules: "full",
  deterministic: false,
};

const col = (name: string, typeName: string, extra: Partial<RelationColumn> = {}): RelationColumn => ({
  name,
  typeOid: 0,
  typeName,
  typeMod: -1,
  isKey: false,
  ...extra,
});

function relation(dbDefault: PgCollationInfo): RelationInfo {
  return {
    oid: 4143,
    schema: "public",
    table: "t",
    replicaIdentity: "f",
    catalogVersion: 4,
    defaultCollation: dbDefault,
    columns: [
      col("id", "int4", { isKey: true, pkIndex: 0, notNull: true }),
      col("c", "text", { collation: dbDefault }),
      col("arr", "text", { dimensions: 1, collation: dbDefault }),
      col("al", "text", { dimensions: 1, collation: EN_COLUMN }),
      col("ac", "text", { dimensions: 1, collation: C }),
      col("nd", "text", { collation: ND }),
      col("ndarr", "text", { dimensions: 1, collation: ND }),
      col("n", "int4"),
    ],
  };
}

const problems = (where: string, rel: RelationInfo) => {
  const compiled = compileWhereClause(where);
  return [...compiled.collationProblems(rel), ...compiled.typeProblems(rel)];
};

describe("shape filters on text arrays under a language collation", () => {
  const rel = relation(EN);

  it("refuse ordering, which compares the elements by language rules", () => {
    for (const where of [
      "arr > ARRAY['u2']",
      "arr <= '{u6}'",
      "arr BETWEEN ARRAY['U2'] AND ARRAY['u6']",
      "ARRAY[c] > ARRAY['u2']",
      "greatest(arr, ARRAY['U5']) = ARRAY['U5']",
    ]) {
      assert.notDeepEqual(problems(where, rel), [], where);
    }
  });

  it("allow equality and containment, which are exact in a deterministic collation", () => {
    for (const where of ["arr = ARRAY['u2']", "arr @> ARRAY['u2']", "arr && '{U2}'", "arr IN ('{a}', '{b}')"]) {
      assert.deepEqual(problems(where, rel), [], where);
    }
  });

  it("follow the array column's own collation in a byte-order database", () => {
    const c = relation(C);
    assert.notDeepEqual(problems("al < ARRAY['U5']", c), []);
    assert.deepEqual(problems("ac < ARRAY['U5']", c), []);
    assert.deepEqual(problems("arr < ARRAY['U5']", c), []);
  });
});

describe("shape filters on a case-insensitive (nondeterministic) collation", () => {
  const rel = relation(C);

  it("refuse IN (SELECT ...) on such a column", () => {
    assert.notDeepEqual(problems("nd IN (SELECT pn FROM p WHERE pid < 5)", rel), []);
    assert.deepEqual(problems("c IN (SELECT pn FROM p WHERE pid < 5)", rel), []);
  });

  it("refuse comparing text arrays under it", () => {
    for (const where of ["ndarr = ARRAY['U2']", "ndarr @> ARRAY['U2']", "ndarr IS DISTINCT FROM '{a}'"]) {
      assert.notDeepEqual(problems(where, rel), [], where);
    }
  });
});

describe("live queries over a column with a case-insensitive collation", () => {
  const rel = relation(C);
  const check = async (sql: string) => {
    const parsed = await parseLiveSelect(sql, "public");
    checkUnmodelledColumnUses(parsed.stmt, [rel]);
  };

  it("allow selecting it and testing it for NULL", async () => {
    await check("SELECT id, nd FROM t");
    await check("SELECT id FROM t WHERE nd IS NOT NULL");
    await check("SELECT id FROM t WHERE c = 'U2'");
  });

  it("refuse comparing, grouping and deduplicating it", async () => {
    for (const sql of [
      "SELECT id FROM t WHERE nd = 'U2'",
      "SELECT id FROM t WHERE nd IN ('U2', 'u4')",
      "SELECT count(DISTINCT nd) AS n FROM t",
      "SELECT count(*) AS n FROM t GROUP BY nd",
      "SELECT DISTINCT nd FROM t",
      "SELECT id FROM t WHERE nd::text = 'U2'",
    ]) {
      await assert.rejects(check(sql), LiveSqlValidationError, sql);
    }
  });
});
