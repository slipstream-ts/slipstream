/**
 * Live SQL (`/v1/query`) that is refused because it would be answered differently from
 * PostgreSQL 17, and the forms next to it that keep working.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import {
  startServer,
  type RelationInfo,
  type RowData,
  type RunningSlipstreamServer,
} from "../src/index.ts";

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

describe("live SQL refuses what it cannot answer as PostgreSQL does", () => {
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
