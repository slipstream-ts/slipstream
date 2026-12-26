/**
 * A live query may only call functions the engine implements, and it is told so when it is
 * created (issue #375). The evaluator meets a call when a row reaches it, so a function it
 * lacks used to pass in a COALESCE or CASE branch no row took: `/v1/query` answered
 * `coalesce(i, div(7, 2.0)) / 2` with 2 where Postgres, which gives the branch its type,
 * answers 2.5, and the first row that did reach such a call broke the query.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import {
  PostgresWireClient,
  startServer,
  type RunningSlipstreamServer,
} from "../src/index.ts";
import {
  AGGREGATE_FUNCTION_NAMES,
  SCALAR_FUNCTION_NAMES,
  SET_RETURNING_FUNCTION_NAMES,
  WINDOW_ONLY_FUNCTION_NAMES,
} from "../src/live/function-names.ts";
import {
  ensurePgParserLoaded,
  LiveSqlValidationError,
  parseLiveSelectSync,
} from "../src/live/pg-ast.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

/** One call of every scalar function, over the row `W_ROW`. All results are cast to text. */
const SCALAR_CALLS: Record<string, string> = {
  concat: `concat(t, i, NULL)`,
  concat_ws: `concat_ws('-', t, NULL, i)`,
  json_build_object: `json_build_object('a', i) ->> 'a'`,
  jsonb_build_object: `jsonb_build_object('a', i) ->> 'a'`,
  json_build_array: `json_build_array(i, t) ->> 1`,
  jsonb_build_array: `jsonb_build_array(i, t) ->> 1`,
  num_nonnulls: `num_nonnulls(i, NULL, t)`,
  num_nulls: `num_nulls(i, NULL, t)`,
  lower: `lower(t)`,
  upper: `upper(t)`,
  initcap: `initcap(t)`,
  length: `length(t)`,
  char_length: `char_length(t)`,
  character_length: `character_length(t)`,
  octet_length: `octet_length(t)`,
  btrim: `btrim(t, 'a')`,
  ltrim: `ltrim(t, 'a')`,
  rtrim: `rtrim(t, 'C')`,
  substr: `substr(t, 2, 3)`,
  substring: `substring(t FROM 2 FOR 3)`,
  left: `left(t, 2)`,
  right: `right(t, 2)`,
  replace: `replace(t, 'b', 'x')`,
  split_part: `split_part(t, ' ', 2)`,
  strpos: `strpos(t, 'C')`,
  position: `position('C' IN t)`,
  starts_with: `starts_with(t, 'ab')`,
  reverse: `reverse(t)`,
  repeat: `repeat(t, 2)`,
  lpad: `lpad(t, 8, '*')`,
  rpad: `rpad(t, 8, '*')`,
  regexp_replace: `regexp_replace(t, 'b+', 'x')`,
  abs: `abs(-i)`,
  ceil: `ceil(f)`,
  ceiling: `ceiling(f)`,
  floor: `floor(f)`,
  round: `round(4.0::float8 + f)`,
  trunc: `trunc(f)`,
  mod: `mod(i, 3)`,
  power: `power(i::float8, 2)`,
  pow: `pow(i::float8, 2)`,
  sqrt: `sqrt(16::float8)`,
  sign: `sign(f)`,
  ln: `ln(1::float8)`,
  log: `log(100::float8)`,
  log10: `log10(100::float8)`,
  exp: `exp(0::float8)`,
  cardinality: `cardinality(a)`,
  array_length: `array_length(a, 1)`,
  array_position: `array_position(a, 8)`,
  to_json: `to_json(i)`,
  to_jsonb: `to_jsonb(i)`,
  date_part: `date_part('year', d)`,
  extract: `extract(month FROM d)`,
  date_trunc: `extract(day FROM date_trunc('month', d))`,
};
/** Names Postgres knows as syntax only (`COALESCE(...)`, `NULLIF(...)`, `TRIM(...)`). */
const SYNTAX_ONLY = ["coalesce", "nullif", "trim"];

const refusal = (sql: string): string | null => {
  try {
    parseLiveSelectSync(sql);
    return null;
  } catch (err) {
    assert.ok(err instanceof LiveSqlValidationError, `${sql}: ${String(err)}`);
    assert.equal(err.statusCode, 400);
    return err.message;
  }
};

describe("live queries call only functions the engine implements (#375)", () => {
  before(() => ensurePgParserLoaded());

  it("refuses an unknown function in every clause, whether or not a row reaches it", () => {
    const call = `coalesce(1, gcd(w.i, 2))`;
    for (const sql of [
      `SELECT ${call} FROM w`,
      `SELECT CASE WHEN true THEN 1 ELSE gcd(w.i, 2) END FROM w`,
      `SELECT CASE gcd(w.i, 2) WHEN 1 THEN 1 END FROM w`,
      `SELECT ARRAY[${call}], ROW(${call}) FROM w`,
      `SELECT (${call})::text FROM w`,
      `SELECT lower(gcd(w.i, 2)::text) FROM w`,
      `SELECT id FROM w WHERE true OR gcd(w.i, 2) = 1`,
      `SELECT id FROM w WHERE id IN (1, ${call})`,
      `SELECT DISTINCT ON (${call}) id FROM w`,
      `SELECT w.id FROM w JOIN w v ON v.id = w.id AND ${call} = 1`,
      `SELECT count(*) FROM w GROUP BY ${call}`,
      `SELECT count(*) FROM w HAVING ${call} = 1`,
      `SELECT count(*) FILTER (WHERE ${call} = 1) FROM w`,
      `SELECT sum(${call}) FROM w`,
      `SELECT string_agg(t, ',' ORDER BY ${call}) FROM w`,
      `SELECT sum(i) OVER (PARTITION BY ${call}) FROM w`,
      `SELECT sum(i) OVER win FROM w WINDOW win AS (ORDER BY ${call})`,
      `SELECT id FROM w ORDER BY ${call}`,
      `SELECT id FROM w ORDER BY id LIMIT coalesce(1, gcd(4, 2))`,
      `SELECT id FROM w ORDER BY id OFFSET coalesce(1, gcd(4, 2))`,
      `SELECT x FROM (VALUES (1), (gcd(4, 2))) v(x)`,
      `WITH c AS (SELECT ${call} AS x FROM w) SELECT x FROM c`,
      `SELECT x FROM (SELECT ${call} AS x FROM w) q`,
      `SELECT id FROM w UNION ALL SELECT ${call} FROM w`,
      `SELECT (SELECT ${call}) FROM w`,
      `SELECT id FROM w WHERE EXISTS (SELECT 1 FROM w v WHERE v.id = ${call})`,
      `SELECT id FROM w WHERE gcd(w.i, 2) IN (SELECT id FROM w)`,
      `SELECT g FROM w, generate_series(1, ${call}) g`,
      `SELECT g FROM w CROSS JOIN LATERAL (SELECT ${call} AS g) q`,
    ]) {
      assert.equal(refusal(sql), `Unsupported SQL function "gcd()"`, sql);
    }
  });

  it("refuses a function in a place where the engine cannot compute it", () => {
    const cases: Array<[string, string]> = [
      [`SELECT stddev(i) FROM w`, `Unsupported SQL function "stddev()"`],
      [`SELECT regr_count(i, id) OVER () FROM w`, `Unsupported window function "regr_count()"`],
      [`SELECT lower(t) OVER () FROM w`, `Unsupported window function "lower()"`],
      [`SELECT coalesce(i, rank()) FROM w`, `window function rank requires an OVER clause`],
      [`SELECT unnest(a) FROM w`, `Unsupported SQL function "unnest()"`],
      [`SELECT x FROM regexp_split_to_table('a', 'b') x`, `Unsupported set-returning function "regexp_split_to_table()"`],
      [`SELECT x FROM lower('A') x`, `Unsupported set-returning function "lower()"`],
      [`SELECT x FROM ROWS FROM (generate_series(1, 2), nosuch(1)) s(x, y)`, `Unsupported set-returning function "nosuch()"`],
    ];
    for (const [sql, message] of cases) assert.equal(refusal(sql), message, sql);
  });

  it("takes a name as Postgres resolves it", () => {
    assert.equal(refusal(`SELECT pg_catalog.lower(t), LOWER(t), Lower(t) FROM w`), null);
    assert.equal(refusal(`SELECT x FROM pg_catalog.generate_series(1, 2) x`), null);
    assert.equal(refusal(`SELECT public.lower(t) FROM w`), `Unsupported SQL function "public.lower()"`);
    assert.equal(refusal(`SELECT public.count(t) FROM w`), `Unsupported SQL function "public.count()"`);
    assert.equal(refusal(`SELECT "Lower"(t) FROM w`), `Unsupported SQL function "Lower()"`);
  });

  it("still names a volatile function as such, wherever it stands", () => {
    for (const sql of [
      `SELECT coalesce(i, random()) FROM w`,
      `SELECT coalesce(d, pg_catalog.now()) FROM w`,
      `SELECT x FROM random() x`,
    ]) {
      assert.match(refusal(sql) ?? "", /^Volatile\/non-deterministic function/, sql);
    }
  });

  it("has a call for every scalar function in the comparison with Postgres below", () => {
    assert.deepEqual(
      [...Object.keys(SCALAR_CALLS), ...SYNTAX_ONLY].sort(),
      [...SCALAR_FUNCTION_NAMES].sort()
    );
  });
});

const pgAvailable = await probeLivePostgres();

describe("live Postgres: function checks on /v1/query (#375)", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36);
  const table = `lqf_w_${tag}`;
  const empty = `lqf_e_${tag}`;
  const slotName = `lqf_slot_${tag}`;
  const pubName = `lqf_pub_${tag}`;
  let admin: PostgresWireClient;
  let server: RunningSlipstreamServer;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(
      `CREATE TABLE "${table}" (id int PRIMARY KEY, i int, f float8, t text, d timestamp, a int[]);
       CREATE TABLE "${empty}" (id int PRIMARY KEY, i int);
       INSERT INTO "${table}" VALUES (1, 5, 2.25, 'ab bC', '2024-03-05 06:07:08', '{7,8}')`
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
      await admin.query(`DROP TABLE IF EXISTS "${table}", "${empty}"`).catch(() => {});
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  const pgRows = async (sql: string): Promise<Array<Record<string, unknown>>> => {
    const results = await admin.query(sql);
    return results[results.length - 1]!.rows as Array<Record<string, unknown>>;
  };
  const query = async (sql: string) => {
    const url = new URL(`${server.url}/v1/query`);
    url.searchParams.set("sql", sql);
    url.searchParams.set("offset", "-1");
    const res = await fetch(url);
    return { status: res.status, body: await res.text(), cache: res.headers.get("cache-control") };
  };

  it("answers 400 when the query is created, whatever the rows are", async () => {
    for (const sql of [
      `SELECT id, coalesce(i, div(7, 2.0)) / 2 AS x FROM "${table}"`,
      `SELECT id, CASE WHEN i > 0 THEN i ELSE lcm(i, 2) END AS x FROM "${table}"`,
      `SELECT id FROM "${table}" WHERE i = 5 OR width_bucket(i, 0, 10, 5) = 1`,
      `SELECT id, scale(NULL::numeric) AS x FROM "${table}"`,
      `SELECT id, gcd(i, 2) AS x FROM "${empty}"`,
    ]) {
      // Postgres runs all of them: the refusal is the engine's, not a syntax error.
      await admin.query(sql);
      const res = await query(sql);
      assert.equal(res.status, 400, `${sql}: ${res.body}`);
      assert.match((JSON.parse(res.body) as { message: string }).message, /^Unsupported SQL function/);
      assert.equal(res.cache, "no-store", sql);
    }
  });

  it("computes every scalar function it accepts as Postgres does", async () => {
    const names = Object.keys(SCALAR_CALLS);
    const sql = `SELECT id, ${names.map((n) => `(${SCALAR_CALLS[n]})::text AS "${n}"`).join(", ")} FROM "${table}"`;
    const [expected] = await pgRows(sql);
    const res = await query(sql);
    assert.equal(res.status, 200, res.body);
    const messages = JSON.parse(res.body) as Array<{ value?: Record<string, unknown> }>;
    const got = messages.find((m) => m.value)!.value!;
    for (const n of names) assert.equal(String(got[n]), String(expected![n]), `${n}: ${SCALAR_CALLS[n]}`);
  });

  it("refuses every other function of the Postgres catalog", async () => {
    await ensurePgParserLoaded();
    const rows = await pgRows(
      `SELECT DISTINCT proname FROM pg_proc WHERE pronamespace = 'pg_catalog'::regnamespace`
    );
    assert.ok(rows.length > 2000, `only ${rows.length} functions`);
    const accepted = new Set<string>();
    for (const { proname } of rows) {
      const name = String(proname);
      if (refusal(`SELECT coalesce(1, "${name}"(1)) FROM w`) === null) accepted.add(name);
    }
    const known = [...SCALAR_FUNCTION_NAMES, ...AGGREGATE_FUNCTION_NAMES].filter((n) => !SYNTAX_ONLY.includes(n));
    assert.deepEqual([...accepted].sort(), known.sort());
    // The lists name nothing Postgres does not have.
    const all = new Set(rows.map((r) => String(r.proname)));
    for (const n of [...WINDOW_ONLY_FUNCTION_NAMES, ...SET_RETURNING_FUNCTION_NAMES]) assert.ok(all.has(n), n);
  });
});
