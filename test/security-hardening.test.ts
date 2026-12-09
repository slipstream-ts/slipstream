import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { startElectricServer } from "../src/http/server.ts";
import { compileWhereClause, matchSqlLike } from "../src/where/evaluator.ts";
import { parseWhereClause } from "../src/where/parser.ts";
import { SqlSyntaxError } from "../src/where/lexer.ts";
import type { RelationInfo } from "../src/types.ts";

const itemsRel: RelationInfo = {
  oid: 9301,
  schema: "public",
  table: "items",
  replicaIdentity: "d",
  columns: [
    {
      name: "id",
      typeOid: 23,
      typeName: "int4",
      typeMod: -1,
      isKey: true,
      pkIndex: 0,
      notNull: true,
    },
    {
      name: "name",
      typeOid: 25,
      typeName: "text",
      typeMod: -1,
      isKey: false,
    },
  ],
};

describe("Security hardening", () => {
  it("evaluates pathological LIKE patterns in linear time (no ReDoS)", () => {
    const input = "a".repeat(200) + "b";
    const pattern = "%a".repeat(30) + "%c";
    const longSuffix = "a".repeat(4_000) + "b";
    const start = performance.now();
    assert.equal(matchSqlLike(input, pattern, false), false);
    assert.equal(matchSqlLike(longSuffix, `%${longSuffix}`, false), true);
    assert.equal(matchSqlLike("a".repeat(8_000), `%${longSuffix}`, false), false);
    assert.equal(matchSqlLike("a".repeat(8_000), `%${longSuffix}%`, false), false);
    const elapsedMs = performance.now() - start;
    assert.ok(
      elapsedMs < 50,
      `Expected linear-time LIKE evaluation (<50ms), took ${elapsedMs.toFixed(1)}ms`
    );

    assert.equal(matchSqlLike("hello_world", "hello\\_world", false), true);
    assert.equal(matchSqlLike("helloXworld", "hello\\_world", false), false);
    assert.equal(matchSqlLike("Hello World", "hello%", true), true);
    assert.equal(matchSqlLike("😀", "_", false), true);
    assert.equal(matchSqlLike("😀", "__", false), false);
    assert.equal(matchSqlLike("ſ", "s", true), false);
  });

  it("rejects oversized POST request bodies with 413 Payload Too Large", async () => {
    const server = await startElectricServer({
      port: 0,
      secret: "test_secret",
      snapshotProvider: {
        async queryTableSnapshot() {
          return { relation: itemsRel, lsn: 100n, rows: [] };
        },
      },
    });

    try {
      const oversizedBody = "a".repeat(1024 * 1024 + 64);
      const res = await fetch(`${server.url}/v1/shape?table=items&offset=-1`, {
        method: "POST",
        headers: {
          authorization: "Bearer test_secret",
          "content-type": "application/json",
        },
        body: oversizedBody,
      });
      assert.equal(res.status, 413);
    } finally {
      await server.stop();
    }
  });

  it("rejects deeply nested WHERE expressions with SqlSyntaxError instead of stack overflow", () => {
    const deepParens = "(".repeat(200) + "id = 1" + ")".repeat(200);
    assert.throws(() => parseWhereClause(deepParens), SqlSyntaxError);

    const deepNot = "NOT ".repeat(200) + "true";
    assert.throws(() => parseWhereClause(deepNot), SqlSyntaxError);

    const deepUnaryMinus = "id = " + "- ".repeat(200) + "1";
    assert.throws(() => parseWhereClause(deepUnaryMinus), SqlSyntaxError);

    // Loop-parsed postfix and left-associative chains are also bounded by MAX_AST_DEPTH (512)
    const chains: Record<string, string> = {
      "cast chain": "id" + "::int4".repeat(1500) + " > 0",
      "IS NULL chain": "id" + " IS NULL".repeat(1500),
      "OR chain": "id = 1" + " OR id = 1".repeat(1500),
      "AND chain": "id = 1" + " AND id = 1".repeat(1500),
      "arithmetic chain": "id" + " + 1".repeat(1500) + " > 0",
      "concat chain": "name" + " || 'x'".repeat(1500) + " = 'y'",
      "LIKE chain": "name" + " LIKE 'a'".repeat(1500),
      "IN chain": "id" + " IN (1)".repeat(1500),
      "BETWEEN chain": "id" + " BETWEEN 0 AND 5".repeat(1500),
    };
    for (const [label, where] of Object.entries(chains)) {
      assert.throws(() => parseWhereClause(where), SqlSyntaxError, label);
    }

    // Reasonable multi-hundred OR / AND chains still compile and evaluate
    const or400 = compileWhereClause(
      Array.from({ length: 400 }, (_, i) => `id = ${i}`).join(" OR ")
    );
    assert.equal(or400.evaluate({ id: "399", name: "a" }, itemsRel), true);
    assert.equal(or400.evaluate({ id: "400", name: "a" }, itemsRel), false);
  });
});
