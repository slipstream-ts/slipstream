/**
 * Live SQL answers (`/v1/query`) that used to differ from PostgreSQL 17, or that used to
 * stall the server. Every expected value was read from PostgreSQL with the same rows.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import {
  startServer,
  type RelationInfo,
  type RowData,
  type RunningSlipstreamServer,
} from "../src/index.ts";
import { parseLiveSelect } from "../src/live/pg-ast.ts";
import {
  evalSqlExpr,
  evaluateAggregateCall,
  evaluateWindowCallForPartition,
  RowLayout,
} from "../src/live/sql-evaluator.ts";

const column = (name: string, typeOid: number, typeName: string, isKey = false) => ({
  name,
  typeOid,
  typeName,
  typeMod: -1,
  isKey,
});

const tables: Record<string, { relation: RelationInfo; rows: RowData[] }> = {
  t: {
    relation: {
      oid: 7001,
      schema: "public",
      table: "t",
      replicaIdentity: "f",
      columns: [
        column("id", 23, "int4", true),
        column("i", 23, "int4"),
        column("s", 25, "text"),
        { ...column("a", 1007, "int4"), dimensions: 1 },
        column("jb", 3802, "jsonb"),
        column("ts", 1184, "timestamptz"),
      ],
    },
    rows: [
      { id: 1, i: 5, s: "a,b", a: "{1,2}", jb: "[1, null]", ts: "2024-05-15 10:20:30+00" },
      { id: 2, i: null, s: "12x", a: "{1,NULL}", jb: '{"a": 1}', ts: "2023-12-31 00:00:00+00" },
      { id: 3, i: 1, s: null, a: "{}", jb: null, ts: null },
      { id: 4, i: 4, s: "", a: null, jb: "[2]", ts: "2024-01-01 00:00:00+00" },
      { id: 5, i: 1, s: "zz", a: "{NULL}", jb: "[null]", ts: "2024-01-01 00:00:00.000001+00" },
    ],
  },
  u: {
    relation: {
      oid: 7002,
      schema: "public",
      table: "u",
      replicaIdentity: "f",
      columns: [column("id", 23, "int4", true), column("tid", 23, "int4")],
    },
    rows: [
      { id: 1, tid: 1 },
      { id: 2, tid: 1 },
      { id: 3, tid: 4 },
    ],
  },
};

/** Evaluates `expr` over one row whose column `x`, of the given type, is `value`. */
const evaluator = async (expr: string, typeName = "int4"): Promise<(value: unknown) => unknown> => {
  const { stmt } = await parseLiveSelect(`SELECT ${expr} AS v FROM t`);
  const target = stmt.targetList![0] as { ResTarget: { val: Parameters<typeof evalSqlExpr>[0] } };
  const layout = new RowLayout([{ tableAlias: "t", name: "x", index: 0, typeName }]);
  return (value) => evalSqlExpr(target.ResTarget.val, [value], { layout, params: [] });
};

describe("live SQL gives PostgreSQL's answer", () => {
  let server: RunningSlipstreamServer;

  before(async () => {
    server = await startServer({
      port: 0,
      snapshotProvider: {
        getRelationInfo: async (_schema, table) => tables[table]?.relation ?? null,
        queryTableSnapshot: async (def) => ({ ...tables[def.table]!, lsn: 50n }),
      },
    });
  });
  after(async () => {
    await server.stop();
  });

  const ask = async (sql: string): Promise<{ status: number; body: unknown }> => {
    const url = new URL("/v1/query", server.url);
    url.search = new URLSearchParams({ sql, offset: "-1" }).toString();
    const res = await fetch(url);
    return { status: res.status, body: await res.json() };
  };
  /** The rows of the answer as arrays of column values, in no particular order. */
  const rows = async (sql: string): Promise<unknown[][]> => {
    const { status, body } = await ask(sql);
    assert.equal(status, 200, `${sql}: ${JSON.stringify(body)}`);
    return (body as { value?: RowData }[])
      .filter((m) => m.value)
      .map((m) => Object.values(m.value!))
      .sort((x, y) => (JSON.stringify(x) < JSON.stringify(y) ? -1 : 1));
  };
  /** The single column of the rows that satisfy a condition on `t`. */
  const ids = async (where: string): Promise<unknown[]> =>
    (await rows(`SELECT id FROM t WHERE ${where}`)).map((r) => Number(r[0]));
  const refused = async (sql: string, reason: RegExp): Promise<void> => {
    const { status, body } = await ask(sql);
    assert.equal(status, 400, `${sql}: ${JSON.stringify(body)}`);
    assert.match(JSON.stringify(body), reason);
  };

  it("ntile: any bucket count is bounded work, NULL gives NULL, zero is refused", async () => {
    const started = performance.now();
    assert.deepEqual(await rows("SELECT id, ntile(2000000000) OVER (ORDER BY id) AS b FROM t"), [
      [1, 1], [2, 2], [3, 3], [4, 4], [5, 5],
    ]);
    assert.ok(performance.now() - started < 1000);
    assert.deepEqual((await rows("SELECT id, ntile(2) OVER (ORDER BY id) AS b FROM t")).map((r) => Number(r[1])), [1, 1, 1, 2, 2]);
    assert.deepEqual((await rows("SELECT id, ntile(NULL) OVER (ORDER BY id) AS b FROM t")).map((r) => r[1]), [null, null, null, null, null]);
    await refused("SELECT id, ntile(0) OVER (ORDER BY id) AS b FROM t", /argument of ntile must be greater than zero/);
  });

  it("bigint shifts keep 64 bits and products stay within numeric's range", async () => {
    const one = async (expr: string): Promise<string> =>
      String((await rows(`SELECT id, ${expr} AS v FROM t WHERE id = 1`))[0]![1]);
    assert.equal(await one("1::bigint << 1000000000"), "1");
    assert.equal(await one("1::bigint << 1000000000::bigint"), "1");
    assert.equal(await one("1::bigint << 40"), String(2 ** 40));
    assert.equal(await one("1::bigint << 63"), "-9223372036854775808");
    assert.equal(await one("(-8)::bigint >> 1"), "-4");
    assert.equal(await one("4294967296::bigint >> 65"), "2147483648");
    let squares = "SELECT id, 9007199254740993 AS v FROM t";
    for (let k = 0; k < 24; k++) squares = `SELECT id, v * v AS v FROM (${squares}) q${k}`;
    await refused(squares, /overflow/);
  });

  it("BETWEEN SYMMETRIC with a NULL bound is unknown, never false", async () => {
    assert.deepEqual(await ids("i NOT BETWEEN SYMMETRIC NULL AND 3"), []);
    assert.deepEqual(await ids("i NOT BETWEEN SYMMETRIC 3 AND NULL"), []);
    assert.deepEqual(await ids("(i BETWEEN SYMMETRIC NULL AND 3) IS NULL"), [1, 2, 3, 4, 5]);
    assert.deepEqual(await ids("i BETWEEN SYMMETRIC 4 AND 1"), [3, 4, 5]);
    assert.deepEqual(await ids("i NOT BETWEEN SYMMETRIC 4 AND 1"), [1]);
    assert.deepEqual(await ids("i NOT BETWEEN NULL AND 3"), [1, 4]);
  });

  it("a NULL array element equals nothing in @>, <@ and &&", async () => {
    assert.deepEqual(await ids("a @> ARRAY[NULL]::int[]"), []);
    assert.deepEqual(await ids("a @> '{1,NULL}'::int[]"), []);
    assert.deepEqual(await ids("a && ARRAY[NULL]::int[]"), []);
    assert.deepEqual(await ids("a && ARRAY[NULL, 1]"), [1, 2]);
    assert.deepEqual(await ids("a <@ a"), [1, 3]);
    assert.deepEqual(await ids("a <@ ARRAY[1, 2, NULL]"), [1, 3]);
    assert.deepEqual(await ids("a @> '{}'::int[]"), [1, 2, 3, 5]);
    // jsonb null does equal jsonb null.
    assert.deepEqual(await ids("jb @> '[null]'::jsonb"), [1, 5]);
  });

  it("FETCH FIRST ... WITH TIES is refused, not answered as a plain LIMIT", async () => {
    await refused("SELECT id FROM t ORDER BY i FETCH FIRST 1 ROWS WITH TIES", /WITH TIES/);
    await refused("SELECT id FROM (SELECT id FROM t ORDER BY i FETCH FIRST 1 ROWS WITH TIES) q", /WITH TIES/);
    await refused("(SELECT id FROM t) UNION (SELECT id FROM u) ORDER BY id FETCH FIRST 1 ROWS WITH TIES", /WITH TIES/);
    assert.deepEqual(await rows("SELECT id FROM t ORDER BY id FETCH FIRST 1 ROWS ONLY"), [[1]]);
  });

  it("t.* is refused as a value, and still works as a target and in count()", async () => {
    const join = "FROM t LEFT JOIN u ON u.tid = t.id";
    await refused(`SELECT count(u.*) ${join}`, /whole row/);
    await refused(`SELECT t.id ${join} WHERE u.* IS NULL`, /whole row/);
    await refused(`SELECT t.id, to_jsonb(u.*) AS j ${join}`, /whole row/);
    await refused(`SELECT t.id, json_agg(u.*) AS j ${join} GROUP BY t.id`, /whole row/);
    await refused("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE t.* IS NULL)", /whole row/);
    await refused("SELECT count(t.*) FROM u RIGHT JOIN (u x FULL JOIN t ON true) ON true", /whole row/);
    assert.deepEqual(await rows(`SELECT count(t.*) AS c ${join}`), [[6]]);
    assert.deepEqual(await rows("SELECT count(u.*) AS c FROM t JOIN u ON u.tid = t.id"), [[3]]);
    assert.deepEqual(await rows(`SELECT u.* ${join} WHERE t.id = 4`), [[3, 4]]);
    assert.deepEqual(await ids("EXISTS (SELECT u.* FROM u WHERE u.tid = t.id)"), [1, 4]);
  });

  it("substring with a pattern is refused; split_part with no delimiter does not split", async () => {
    await refused("SELECT id, substring(s from '[a-z]+') AS v FROM t", /pattern/);
    await refused("SELECT id, substring(s from '12') AS v FROM t", /pattern/);
    await refused("SELECT id, substring(s, s) AS v FROM t", /pattern/);
    assert.deepEqual(await rows("SELECT id, substring(s from 2 for 1) AS v FROM t WHERE id < 4"), [
      [1, ","],
      [2, "2"],
      [3, null],
    ]);
    const parts = async (expr: string) =>
      (await rows(`SELECT ${expr} AS v FROM t WHERE id = 1`))[0]![0];
    assert.equal(await parts("split_part(s, '', 1)"), "a,b");
    assert.equal(await parts("split_part(s, '', -1)"), "a,b");
    assert.equal(await parts("split_part(s, '', 2)"), "");
    assert.equal(await parts("split_part(s, ',', 2)"), "b");
  });

  it("DISTINCT in a collecting aggregate keeps one NULL and sorts", async () => {
    const one = async (expr: string) => (await rows(`SELECT ${expr} AS v FROM t`))[0]![0];
    assert.deepEqual(await one("array_agg(DISTINCT i)"), [1, 4, 5, null]);
    assert.deepEqual(await one("jsonb_agg(DISTINCT i)"), [1, 4, 5, null]);
    assert.deepEqual(await one("array_agg(DISTINCT i ORDER BY i DESC)"), [null, 5, 4, 1]);
    assert.deepEqual(await one("array_agg(DISTINCT i) FILTER (WHERE id < 3)"), [5, null]);
    assert.equal(await one("string_agg(DISTINCT i::text, '-')"), "1-4-5");
    assert.equal(await one("count(DISTINCT i)"), 3);
    assert.equal(await one("sum(DISTINCT i)"), 10);
  });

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
      assert.equal(out[15_999], 127_992_000);
      // Was over 5 seconds; now a few milliseconds.
      assert.ok(elapsed < 1000, `${elapsed} ms`);
    });
  });

  it("to_jsonb(t.*) and json_agg(t.*) work for a table no outer join can leave out", async () => {
    const x = { id: 1, tid: 1 };
    const y = { id: 2, tid: 1 };
    const z = { id: 3, tid: 4 };
    const col = async (sql: string) => (await rows(sql)).map((r) => r[0]);
    assert.deepEqual(await col("SELECT to_jsonb(u.*) AS j FROM u"), [x, y, z]);
    assert.deepEqual(await col("SELECT to_json(u.*) AS j FROM t JOIN u ON u.tid = t.id"), [x, y, z]);
    assert.deepEqual(await col("SELECT to_jsonb(u.*) AS j FROM t, u WHERE u.tid = t.id AND t.id = 4"), [z]);
    assert.deepEqual(await col("SELECT json_agg(u.* ORDER BY u.id DESC) AS j FROM u"), [[z, y, x]]);
    assert.deepEqual(await col("SELECT jsonb_agg(u.*) FILTER (WHERE id > 2) AS j FROM u"), [[z]]);
    assert.deepEqual(await col("SELECT json_agg(u.*) AS j FROM u WHERE id > 9"), [null]);
    assert.deepEqual(await col("SELECT jsonb_build_object('id', id, 'row', u.*) AS j FROM u WHERE id = 3"), [
      { id: 3, row: z },
    ]);
    assert.deepEqual(await col("SELECT json_agg(json_build_array(u.*)) AS j FROM u WHERE id = 3"), [[[z]]]);
    // The side of an outer join that is always there, on the left and on the right.
    assert.deepEqual(await col("SELECT to_jsonb(u.*) AS j FROM u LEFT JOIN t ON t.id = u.tid + 9"), [x, y, z]);
    assert.deepEqual(await col("SELECT to_jsonb(u.*) AS j FROM t RIGHT JOIN u ON t.id = u.tid + 9"), [x, y, z]);
    // A derived table's row exists even when all its columns are NULL.
    assert.deepEqual(
      await col("SELECT to_jsonb(q.*) AS j FROM (SELECT u.id FROM t LEFT JOIN u ON u.tid = t.id WHERE t.id = 2) q"),
      [{ id: null }]
    );
    assert.deepEqual(
      await col("SELECT to_jsonb(q.*) AS j FROM (SELECT id, tid FROM u WHERE id = 3) q(a, b)"),
      [{ a: 3, b: 4 }]
    );
    assert.deepEqual(
      await rows("SELECT t.id, (SELECT jsonb_agg(u.* ORDER BY u.id) FROM u WHERE u.tid = t.id) AS j FROM t WHERE t.id < 3"),
      [[1, [x, y]], [2, null]]
    );
  });

  it("to_jsonb(t.*) is refused where an outer join can leave the table out", async () => {
    for (const from of [
      "t LEFT JOIN u ON u.tid = t.id",
      "u RIGHT JOIN t ON u.tid = t.id",
      "t FULL JOIN u ON u.tid = t.id",
      "u FULL JOIN t ON u.tid = t.id",
      "t LEFT JOIN (t t2 JOIN u ON u.tid = t2.id) ON t2.id = t.id",
      "t LEFT JOIN (SELECT id FROM u) u ON u.id = t.id",
    ]) {
      for (const expr of ["to_json(u.*)", "to_jsonb(u.*)", "json_agg(u.*)", "jsonb_agg(u.*)", "count(u.*)", "json_build_object('u', u.*)"]) {
        await refused(`SELECT ${expr} AS j FROM ${from}`, /whole row/);
      }
    }
    await refused("SELECT id FROM u WHERE u.* IS NULL", /whole row/);
    await refused("SELECT id FROM u WHERE u.* IS NOT NULL", /whole row/);
    await refused("SELECT id FROM u WHERE u.* = u.*", /whole row/);
    await refused("SELECT jsonb_agg(DISTINCT u.*) AS j FROM u", /whole row/);
    await refused("SELECT to_jsonb(p.*) AS j FROM u AS p(a, b)", /whole row/);
    assert.deepEqual(await rows("SELECT count(p.*) AS c FROM u AS p(a, b)"), [[3]]);
  });
});
