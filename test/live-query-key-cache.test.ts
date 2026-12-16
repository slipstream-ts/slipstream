/**
 * `normalizeSqlForQueryKey` remembers the texts it has lexed (every long-poll and every
 * reconnect computes its query's key, and lexing through WebAssembly costs far more
 * than the lookup). The cache must never change a key.
 */

import assert from "node:assert/strict";
import { before, describe, it } from "node:test";
import { computeLiveQueryKey } from "../src/live/live-query-manager.ts";
import { ensurePgParserLoaded, normalizeSqlForQueryKey } from "../src/live/pg-ast.ts";

describe("live query keys with the normalization cache", () => {
  before(async () => {
    await ensurePgParserLoaded();
  });

  it("gives the same key on a repeat request as on the first", () => {
    const sql = "SELECT id, amount FROM orders WHERE tenant = $1";
    const first = computeLiveQueryKey(sql, ["7"]);
    assert.equal(computeLiveQueryKey(sql, ["7"]), first);
    assert.equal(computeLiveQueryKey(`  ${sql}\n`, ["7"]), first);
  });

  it("still coalesces comment and whitespace variants, and still separates different queries", () => {
    const base = computeLiveQueryKey("SELECT 1");
    assert.equal(computeLiveQueryKey("SELECT 1 /* nonce a */"), base);
    assert.equal(computeLiveQueryKey("SELECT   1 -- nonce b"), base);
    assert.notEqual(computeLiveQueryKey("SELECT 2"), base);
    assert.notEqual(computeLiveQueryKey("SELECT 1", ["x"]), base);
  });

  it("keeps keys right after older entries have been evicted", () => {
    const sqls = Array.from({ length: 600 }, (_, i) => `SELECT id FROM t WHERE n = ${i}`);
    const keys = sqls.map((sql) => computeLiveQueryKey(sql));
    assert.equal(new Set(keys).size, sqls.length);
    // The first ones were pushed out of the 256-entry cache and are lexed again.
    sqls.forEach((sql, i) => assert.equal(computeLiveQueryKey(sql), keys[i]));
  });

  it("normalizes texts too long to cache the same way every time", () => {
    const long = `SELECT id FROM t WHERE ${Array.from({ length: 400 }, (_, i) => `c${i} = ${i}`).join(" AND ")}`;
    assert.ok(long.length > 4 * 1024);
    const once = normalizeSqlForQueryKey(long);
    assert.equal(normalizeSqlForQueryKey(`${long} /* nonce */`), once);
  });
});
