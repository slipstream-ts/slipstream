/**
 * A cast to a type the database does not have is a 400, as it is an error in Postgres (#360).
 *
 * - `/v1/query` and shapes with a subquery answered 200: the evaluator passes a value through a
 *   cast to a type it doesn't know, and those casts never reached Postgres.
 * - The type check let `js = nosuch'...'` on a jsonb[] column through to the evaluator, which
 *   read the value as an array literal and threw (parser fuzz, seed 2263407480).
 * - A numeric constant that is not a plain JS number (`1e999`, `1.5 + 1`) cast to a type whose
 *   constants Postgres converts made shape creation throw a TypeError (seed 2372580355).
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { PostgresWireClient, startServer, type RunningSlipstreamServer } from "../src/index.ts";
import { checkTypesExist, uncommonTypeNames } from "../src/live/cast-types.ts";
import { LiveSqlValidationError, parseLiveSelect } from "../src/live/pg-ast.ts";
import type { PgCanonicalizeRequest, RelationColumn, RelationInfo } from "../src/types.ts";
import { resolveWhereConstants } from "../src/where/constants.ts";
import { compileWhereClause } from "../src/where/evaluator.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const names = async (sql: string) => uncommonTypeNames((await parseLiveSelect(sql)).stmt);

describe("uncommonTypeNames", () => {
  it("leaves out the built-in types in every spelling the parser reads", async () => {
    assert.deepEqual(
      await names(
        `SELECT a::int, a::integer[], a::double precision, a::decimal(4,2), a::character varying(3),
                a::char, a::"char", a::timestamp with time zone, date '2020-01-01', a::pg_catalog.text,
                CAST(a AS boolean), interval '1 day'
         FROM t`
      ),
      []
    );
  });

  it("finds a type wherever a query can name one, quoted as written", async () => {
    assert.deepEqual(
      await names(
        `WITH c AS (SELECT a::in_cte FROM t)
         SELECT x::in_target, count(*) FILTER (WHERE a::in_filter IS NULL)
         FROM c JOIN u ON c.a = u.a::in_join
         WHERE b = in_literal'x' AND a IN (SELECT CAST(a AS in_sublink[]) FROM v)
         GROUP BY x::in_group HAVING max(a)::in_having = 1
         ORDER BY x::"In ""Order""", x::other.qualified, x::public.text, x::"Text"`
      ).then((all) => all.sort()),
      [
        `"In ""Order"""`, `"Text"`, `"in_cte"`, `"in_filter"`, `"in_group"`, `"in_having"`,
        `"in_join"`, `"in_literal"`, `"in_sublink"`, `"in_target"`, `"other"."qualified"`,
        `"public"."text"`,
      ].sort()
    );
  });

  it("asks Postgres for one type at a time and stops at the first that is missing", async () => {
    const asked: string[] = [];
    const canonicalizeValues = async (reqs: readonly PgCanonicalizeRequest[]) =>
      reqs.map((r) => {
        asked.push(r.value);
        return r.value === `"citext"`
          ? { ok: true as const, text: "citext" }
          : { ok: false as const, error: `type ${r.value} does not exist` };
      });
    const { stmt } = await parseLiveSelect("SELECT a::citext, a::one, a::two, a::text FROM t");
    await assert.rejects(checkTypesExist(stmt, { canonicalizeValues }), (err: Error) => {
      assert.ok(err instanceof LiveSqlValidationError);
      assert.match(err.message, /type "one" does not exist/);
      return true;
    });
    assert.deepEqual(asked, [`"citext"`, `"one"`]);
    await checkTypesExist(stmt, {});
  });
});

describe("casts in where clauses, without Postgres", () => {
  const col = (name: string, typeName: string, extra: Partial<RelationColumn> = {}) =>
    ({ name, typeName, typeOid: 0, isPk: name === "id", notNull: false, ...extra }) as RelationColumn;
  const relation = {
    oid: 1,
    schema: "public",
    table: "t",
    columns: [
      col("id", "int4"),
      col("j", "jsonb"),
      col("js", "jsonb", { dimensions: 1 }),
      col("ds", "date", { dimensions: 1 }),
      col("tags", "text", { dimensions: 1 }),
      col("tm", "time"),
    ],
  } as unknown as RelationInfo;
  const problems = (where: string) => compileWhereClause(where, {}).typeProblems(relation);

  it("refuses an array of jsonb, dates, ... next to a typed value that is not an array", () => {
    for (const where of [
      `js = nosuch'{"true","}'`,
      `js <> '{}'::nosuch`,
      `js IN ('{}', '{}'::nosuch)`,
      `js IS DISTINCT FROM lower('{}')`,
      `(id, js) = (1, '{}'::nosuch)`,
      `ds = '{2020-01-01}'::text`,
      `ds BETWEEN '{}' AND '{}'::nosuch`,
    ]) {
      assert.match(problems(where)[0] ?? "", /\[\] and a value that is not an array/, where);
    }
    for (const where of [
      `js = '{"{\\"a\\": 1}"}'`,
      `js = '{}'::jsonb[]`,
      `js = NULL`,
      `ds IN ('{2020-01-01}', ARRAY['2020-01-02']::date[])`,
      `tags = '{a}'`,
    ]) {
      assert.deepEqual(problems(where), [], where);
    }
  });

  it("sends a numeric constant to Postgres as the number it prints", async () => {
    const sent = async (where: string) => {
      const requests: PgCanonicalizeRequest[] = [];
      await resolveWhereConstants(compileWhereClause(where, {}), relation, async (reqs) => {
        requests.push(...reqs);
        return reqs.map((r) => ({ ok: true as const, text: r.value }));
      });
      return requests.map((r) => `${r.value} from ${r.from ?? "text"}`);
    };
    assert.deepEqual(await sent("j = (1.50 + 1)::jsonb"), ["2.50 from numeric"]);
    assert.deepEqual(await sent("js = ARRAY[1.5 + 1, 2]::jsonb[]"), ["{2.5,2} from numeric"]);
    assert.deepEqual(await sent("tm = 1e999::timetz"), [`1${"0".repeat(999)} from numeric`]);
  });
});

const pgAvailable = await probeLivePostgres();

describe("live Postgres: a cast to a type that does not exist is a 400 (#360)", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36);
  const table = `ct_items_${tag}`;
  const other = `ct_other_${tag}`;
  const mood = `ct_mood_${tag}`;
  const slotName = `ct_slot_${tag}`;
  const pubName = `ct_pub_${tag}`;
  let admin: PostgresWireClient;
  let server: RunningSlipstreamServer;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(
      `CREATE TYPE "${mood}" AS ENUM ('happy', 'sad');
       CREATE TABLE "${table}" (id int PRIMARY KEY, t text, tm time, j jsonb, js jsonb[], ip inet);
       INSERT INTO "${table}" VALUES (1, 'happy', '10:00', '2.5', '{"1"}', '10.0.0.1');
       CREATE TABLE "${other}" (id int PRIMARY KEY, t text);
       INSERT INTO "${other}" VALUES (1, 'happy')`
    );
    server = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName: pubName,
    });
  });

  after(async () => {
    await server?.stop();
    if (admin) {
      await admin.query(`DROP TABLE IF EXISTS "${table}", "${other}"`).catch(() => {});
      await admin.query(`DROP TYPE IF EXISTS "${mood}"`).catch(() => {});
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  const get = async (path: string, params: Record<string, string>) => {
    const url = new URL(`${server.url}${path}`);
    url.searchParams.set("offset", "-1");
    for (const [k, v] of Object.entries(params)) url.searchParams.set(k, v);
    const res = await fetch(url);
    const text = await res.text();
    return { status: res.status, text, rows: text.split('"operation":"insert"').length - 1 };
  };
  const query = (sql: string) => get("/v1/query", { sql });
  const shape = (where: string) => get("/v1/shape", { table, where });
  const published = async () =>
    (await admin.query(`SELECT tablename FROM pg_publication_tables WHERE pubname = '${pubName}'`))[0]?.rows ?? [];

  it("refuses the query with Postgres' message, and publishes nothing for it", async () => {
    for (const sql of [
      `SELECT id FROM "${table}" WHERE t = 'x'::nosuch`,
      `SELECT id FROM "${table}" WHERE t = nosuch'x'`,
      `SELECT id FROM "${table}" WHERE t = ANY('{x}'::nosuch[])`,
      `SELECT t::nosuch FROM "${table}"`,
      `SELECT count(*) FROM "${table}" GROUP BY t::nosuch`,
      `SELECT id FROM "${table}" ORDER BY t::nosuch LIMIT 1`,
      `SELECT a.id FROM "${table}" a JOIN "${other}" b ON a.t = b.t::nosuch`,
      `SELECT id FROM "${table}" WHERE t IN (SELECT t::nosuch FROM "${other}")`,
    ]) {
      const res = await query(sql);
      assert.equal(res.status, 400, `${sql}: ${res.text}`);
      assert.match(res.text, /type \\"nosuch(\[\])?\\" does not exist/, sql);
    }
    const noSchema = await query(`SELECT t::noschema_${tag}.x FROM "${table}"`);
    assert.equal(noSchema.status, 400, noSchema.text);
    assert.deepEqual(await published(), []);
  });

  it("refuses the shape, with and without a subquery", async () => {
    for (const where of [
      `t = 'x'::nosuch`,
      `id IN (SELECT id FROM "${other}" WHERE t = 'x'::nosuch)`,
      `id IN (SELECT id::nosuch FROM "${other}")`,
      `t = 'x'::nosuch AND id IN (SELECT id FROM "${other}")`,
    ]) {
      const res = await shape(where);
      assert.equal(res.status, 400, `${where}: ${res.text}`);
      assert.match(res.text, /type \\"nosuch\\" does not exist/, where);
    }
    for (const where of [`js = nosuch'{"true","}'`, `tm = 1e999::timetz`, `j = (1.5 + 1)::jsonb`]) {
      const res = await shape(where);
      assert.equal(res.status, 400, `${where}: ${res.text}`);
    }
  });

  it("still serves casts to types that exist, user-defined ones included", async () => {
    for (const [sql, rows] of [
      [`SELECT id FROM "${table}" WHERE ip = '10.0.0.1'::inet`, 1],
      [`SELECT t::"${mood}" FROM "${table}"`, 1],
      [`SELECT t::public."${mood}" FROM "${table}"`, 1],
      [`SELECT id FROM "${table}" WHERE t = 'happy'::varchar(10)`, 1],
    ] as const) {
      const res = await query(sql);
      assert.equal(res.status, 200, `${sql}: ${res.text}`);
      assert.equal(res.rows, rows, sql);
    }
    for (const where of [
      `ip = '10.0.0.1'::inet AND id IN (SELECT id FROM "${other}")`,
      `js = '{"1"}'::jsonb[]`,
    ]) {
      const res = await shape(where);
      assert.equal(res.status, 200, `${where}: ${res.text}`);
      assert.equal(res.rows, 1, where);
    }
  });
});
