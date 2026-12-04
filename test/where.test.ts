import assert from "node:assert/strict";
import { describe, it } from "node:test";
import type { RelationInfo } from "../src/types.ts";
import { compileWhereClause } from "../src/where/evaluator.ts";
import { SqlSyntaxError } from "../src/where/lexer.ts";

const sampleRel: RelationInfo = {
  oid: 1001,
  schema: "public",
  table: "orders",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "tenant_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "amount", typeOid: 701, typeName: "float8", typeMod: -1, isKey: false },
    { name: "paid", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
    { name: "tags", typeOid: 1009, typeName: "text", typeMod: -1, isKey: false, dimensions: 1 },
    { name: "meta", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false },
    { name: "notes", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

describe("SQL WHERE lexer, AST parser, and 3-valued evaluator", () => {
  it("evaluates comparisons, boolean precedence, arithmetic, and parameters", () => {
    const filter = compileWhereClause(
      "tenant_id = $1 AND (amount * 2 >= 100 OR paid = true)",
      { 1: "acme" }
    );

    assert.equal(
      filter.evaluate(
        { id: "1", tenant_id: "acme", amount: "60", paid: "false" },
        sampleRel
      ),
      true
    );
    assert.equal(
      filter.evaluate(
        { id: "2", tenant_id: "acme", amount: "10", paid: "t" },
        sampleRel
      ),
      true
    );
    assert.equal(
      filter.evaluate(
        { id: "3", tenant_id: "acme", amount: "10", paid: "false" },
        sampleRel
      ),
      false
    );
    assert.equal(
      filter.evaluate(
        { id: "4", tenant_id: "other", amount: "500", paid: "true" },
        sampleRel
      ),
      false
    );
  });

  it("implements strict PostgreSQL 3-valued NULL boolean semantics", () => {
    // `NULL = NULL` is UNKNOWN -> falsy at top-level, AND `NOT (NULL = NULL)` is ALSO UNKNOWN -> falsy!
    const eqNull = compileWhereClause("notes = NULL");
    const notEqNull = compileWhereClause("NOT (notes = NULL)");
    const isNull = compileWhereClause("notes IS NULL");
    const isNotDistinct = compileWhereClause("notes IS NOT DISTINCT FROM $1", {
      1: null,
    });
    const isDistinct = compileWhereClause("notes IS DISTINCT FROM 'vip'");

    const rowWithNull = { id: "1", notes: null };
    assert.equal(eqNull.evaluate(rowWithNull, sampleRel), false);
    assert.equal(notEqNull.evaluate(rowWithNull, sampleRel), false);
    assert.equal(isNull.evaluate(rowWithNull, sampleRel), true);
    assert.equal(isNotDistinct.evaluate(rowWithNull, sampleRel), true);
    assert.equal(isDistinct.evaluate(rowWithNull, sampleRel), true);

    // `x NOT IN ('a', NULL)` must evaluate to UNKNOWN (false) when x = 'b', matching SQL!
    const notInWithNull = compileWhereClause("tenant_id NOT IN ('a', NULL)");
    assert.equal(
      notInWithNull.evaluate({ tenant_id: "b" }, sampleRel),
      false
    );
    // `TRUE OR NULL` === TRUE
    const trueOrNull = compileWhereClause("paid = true OR notes = 'x'");
    assert.equal(
      trueOrNull.evaluate({ paid: "true", notes: null }, sampleRel),
      true
    );
  });

  it("supports LIKE, ILIKE, BETWEEN, = ANY($1), @> JSONB/array containment, casts, and SQL functions", () => {
    const likeFilter = compileWhereClause(
      "notes ILIKE '%urgent%' AND amount BETWEEN 10 AND 50"
    );
    assert.equal(
      likeFilter.evaluate({ notes: "Super URGENT order", amount: "25" }, sampleRel),
      true
    );
    assert.equal(
      likeFilter.evaluate({ notes: "Super URGENT order", amount: "99" }, sampleRel),
      false
    );

    const anyFilter = compileWhereClause("id = ANY($1)", { 1: [2, 4, 6] });
    assert.equal(anyFilter.evaluate({ id: "4" }, sampleRel), true);
    assert.equal(anyFilter.evaluate({ id: "5" }, sampleRel), false);

    const jsonContains = compileWhereClause(
      `meta @> '{"tier":"pro"}'::jsonb AND tags && ARRAY['priority','vip']`
    );
    assert.equal(
      jsonContains.evaluate(
        {
          meta: '{"tier":"pro","region":"us"}',
          tags: "{standard,vip}",
        },
        sampleRel
      ),
      true
    );
    assert.equal(
      jsonContains.evaluate(
        {
          meta: '{"tier":"free"}',
          tags: "{standard,vip}",
        },
        sampleRel
      ),
      false
    );

    const fnFilter = compileWhereClause(
      "LOWER(COALESCE(notes, 'none')) = 'hello'"
    );
    assert.equal(fnFilter.evaluate({ notes: "HeLLo" }, sampleRel), true);
    assert.equal(fnFilter.evaluate({ notes: null }, sampleRel), false);
  });

  it("extracts conjunctive static equalities for O(1) shape routing", () => {
    const compiled = compileWhereClause(
      "tenant_id = $1 AND paid = true AND amount > 20",
      { 1: "org_99" }
    );
    const eq = compiled.extractStaticEqualities();
    assert.equal(eq.get("tenant_id"), "org_99");
    assert.equal(eq.get("paid"), "true");
    assert.equal(eq.has("amount"), false);
  });

  it("throws descriptive SqlSyntaxError on malformed SQL", () => {
    assert.throws(
      () => compileWhereClause("tenant_id = 'unterminated"),
      SqlSyntaxError
    );
    assert.throws(
      () => compileWhereClause("tenant_id = AND"),
      SqlSyntaxError
    );
  });
});
