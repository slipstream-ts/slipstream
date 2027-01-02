/**
 * A live query treats two values as equal when Postgres does.
 *
 * Postgres compares values, not their spelling: `1.0` and `1.00`, `1 day` and `24 hours`,
 * `0` and `-0`, `{"a":1,"b":2}` and `{"b":2,"a":1}`, one moment written in two time zones,
 * a bigint and a numeric that hold the same number. GROUP BY, DISTINCT, UNION, joins,
 * IN (SELECT ...), window partitions and ORDER BY all depend on that. A live query that
 * compared the text instead would split one group into several, drop rows from a join, or
 * let a row through a NOT IN block list.
 *
 * Two sets of queries on `/v1/query`, each compared with Postgres at the first answer,
 * after inserts, updates and deletes that move rows between groups, and for a new client:
 *
 * - one table whose rows hold equal values written differently, a column per type, and
 *   20 kinds of query per column;
 * - two tables joined and compared on columns of different types (int and numeric, bigint
 *   and float8, date and timestamp, text and varchar, ...), 6 kinds of query per pair
 *   (5 when both sides are text: their order belongs to the collation tests).
 *
 * Every query returns only ids, counts and booleans, so the comparison does not depend on
 * how a value is printed. A refusal with a 4xx status counts as an answer.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { knownGap, openAdmin, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { ShapeMirror } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

const ISSUE = "(#108)";
const GAPS = {
  interval: `a live query groups, joins and orders intervals by their text, so 1 day and 24 hours are two values ${ISSUE}`,
  big: `a live query does not compare a bigint with a numeric or a float8 as Postgres does past 2^53 ${ISSUE}`,
  scale: `a numeric cast to text loses its scale in a live query, so 1.0 matches the text 1 ${ISSUE}`,
  time: `a timestamp cast to a time of day matches nothing in a live query ${ISSUE}`,
  union: `a UNION of a numeric and a real column keeps values apart that Postgres merges ${ISSUE}`,
};
type Why = keyof typeof GAPS;

type Admin = Awaited<ReturnType<typeof openAdmin>>;
type Check = { title: string; sql: string; gap?: Why };

/** Columns of the first table: equal values written differently, rows 1 to 3 and rows 4 and 5. */
const COLUMNS: Array<[name: string, type: string, gap?: Why]> = [
  ["n", "numeric"],
  ["iv", "interval", "interval"],
  ["f", "float8"],
  ["j", "jsonb"],
  ["na", "numeric[]"],
  ["r", "real"],
  ["tz", "timestamptz"],
  ["u", "uuid"],
  ["tx", "text"],
];
/** Postgres has no max() and min() for these. */
const NO_EXTREMES = new Set(["j", "u"]);

const SAME_ROWS = [
  `1.0, '1 day', 0, '{"a":1,"b":2}', '{1.0}', 0.1, '2024-01-01 00:00+00', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'a'`,
  `1.00, '24 hours', '-0', '{"b":2,"a":1}', '{1.00}', 0.1, '2024-01-01 01:00+01', 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11', 'a'`,
  `1, '1440 minutes', 0, '{"a":1.0,"b":2}', '{1}', 0.1, '2023-12-31 19:00-05', '{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}', 'a'`,
  `2, '1 month', 'NaN', '[1]', '{2}', 0.5, '2024-02-01 00:00+00', 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12', 'b'`,
  `2.0, '30 days', 'NaN', '[1.0]', '{2.0}', 0.5, '2024-02-01 00:00+00', 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12', 'b'`,
  `NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL`,
  `NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL`,
];
/** Writes that add a row to a group, move rows between groups, and empty a row. */
const SAME_WRITES = [
  `INSERT INTO {g} VALUES (8, 1.000, '1 day 00:00:00', 0, '{"b":2.00,"a":1}', '{1.000}', 0.1, '2024-01-01 09:00+09', 'a0eebc999c0b4ef8bb6d6bb9bd380a11', 'a'), (9, 3, '3 days', 3, '3', '{3}', 3, '2024-03-01 00:00+00', 'c0eebc99-9c0b-4ef8-bb6d-6bb9bd380a13', 'c')`,
  `UPDATE {g} SET n = 1.0000, iv = '86400 seconds', f = '-0', j = '{"a":1,"b":2.0}', na = '{1.0000}', r = 0.1, tz = '2023-12-31 16:00-08', u = 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11', tx = 'a' WHERE id = 4`,
  `UPDATE {g} SET n = 2.00, iv = '720 hours', f = 'NaN', j = '[1.00]', na = '{2.00}', r = 0.5, tz = '2024-02-01 01:00+01', u = 'B0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A12', tx = 'b' WHERE id = 6`,
  `DELETE FROM {g} WHERE id = 3`,
  `UPDATE {g} SET n = NULL, iv = NULL, f = NULL, j = NULL, na = NULL, r = NULL, tz = NULL, u = NULL, tx = NULL WHERE id = 9`,
];

function sameChecks(): Check[] {
  const checks: Check[] = [];
  for (const [c, , gap] of COLUMNS) {
    const queries = [
      `SELECT count(*) AS c FROM {g} GROUP BY ${c}`,
      `SELECT count(*) AS c FROM {g} GROUP BY ${c} HAVING count(*) > 1`,
      `SELECT count(DISTINCT ${c}) AS c FROM {g}`,
      `SELECT count(*) AS c FROM (SELECT DISTINCT ${c} FROM {g}) s`,
      `SELECT count(*) AS c FROM (SELECT ${c} FROM {g} UNION SELECT ${c} FROM {g}) s`,
      `SELECT a.id AS x, b.id AS y FROM {g} a JOIN {g} b ON a.${c} = b.${c}`,
      `SELECT a.id AS x, b.id AS y FROM {g} a JOIN {g} b USING (${c})`,
      `SELECT a.id AS x, b.id AS y FROM {g} a LEFT JOIN {g} b ON a.${c} = b.${c} AND a.id <> b.id`,
      `SELECT id FROM {g} WHERE ${c} IN (SELECT ${c} FROM {g} WHERE id = 1)`,
      `SELECT id FROM {g} WHERE ${c} NOT IN (SELECT ${c} FROM {g} WHERE id = 1)`,
      `SELECT id FROM {g} a WHERE EXISTS (SELECT 1 FROM {g} b WHERE b.${c} = a.${c} AND b.id <> a.id)`,
      `SELECT id FROM {g} WHERE ${c} = (SELECT ${c} FROM {g} WHERE id = 2)`,
      `SELECT id, ${c} IS NOT DISTINCT FROM (SELECT ${c} FROM {g} WHERE id = 2) AS e FROM {g}`,
      `SELECT id, nullif(${c}, (SELECT ${c} FROM {g} WHERE id = 2)) IS NULL AS e FROM {g}`,
      `SELECT id, count(*) OVER (PARTITION BY ${c}) AS c FROM {g}`,
      `SELECT id, dense_rank() OVER (ORDER BY ${c}) AS c FROM {g}`,
      `SELECT id FROM {g} ORDER BY ${c} DESC NULLS LAST, id LIMIT 2`,
      `SELECT a.id AS x, count(b.id) AS c FROM {g} a LEFT JOIN {g} b ON b.${c} = a.${c} GROUP BY a.id`,
    ];
    if (!NO_EXTREMES.has(c)) {
      queries.push(`SELECT id FROM {g} WHERE ${c} = (SELECT max(${c}) FROM {g})`, `SELECT id FROM {g} WHERE ${c} = (SELECT min(${c}) FROM {g})`);
    }
    for (const sql of queries) checks.push({ title: sql.replaceAll("{g}", "g"), sql, gap });
  }
  return checks;
}

/** Columns of the two tables that are compared across types. */
const MIXED_DDL = `(id int PRIMARY KEY, i int, bg bigint, n numeric, f float8, r real, d date, ts timestamp, tz timestamptz, tx text, vc varchar(40), tm time, u uuid, s2 smallint)`;
const MIXED_ROWS = [
  `1, 1, 1.0, 1, 1, '2024-01-01', '2024-01-01 00:00:00', '2024-01-01 00:00:00+00', '1', '1', '00:00', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 1`,
  `2, 9007199254740993, 9007199254740993, 9007199254740992, 0.5, '2024-03-10', '2024-03-10 02:30:00', '2024-03-10 02:30:00+00', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'abc', '02:30', 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12', 2`,
  `3, 3, 0.1, 0.1, 0.1, '2024-06-15', '2024-06-15 12:00:00', '2024-06-15 12:00:00+00', '0.1', 'x ', '12:00', NULL, 3`,
  `-4, -4, -4.50, -4.5, -4.5, '1999-12-31', '1999-12-31 23:59:59.999999', '1999-12-31 23:59:59.999999+00', '2024-01-01', '2024-01-01', '23:59:59.999999', NULL, -4`,
  `NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL`,
  `0, 0, 0.00, '-0', 0, '2024-01-02', '2024-01-01 12:00:00', '2024-01-01 19:00:00-05', '01', ' 1', '12:00', NULL, 0`,
];
const MIXED_WRITES = [
  `INSERT INTO {b} VALUES (7, 3, 3, 3.000, 3, 3, '2024-06-15', '2024-06-15 00:00:00', '2024-06-15 00:00:00+00', '3', '3', '00:00', NULL, 3)`,
  `UPDATE {a} SET i = 0, bg = 0, n = 0.0, f = 0, r = 0, s2 = 0, tx = '0', vc = '0' WHERE id = 4`,
  `DELETE FROM {b} WHERE id = 1`,
];

/** Two expressions of different types, and the kinds of query (1 to 6 below) that differ today. */
const PAIRS: Array<[left: string, right: string, gaps?: Partial<Record<number, Why>>]> = [
  ["i", "n"],
  ["i", "f"],
  ["i", "bg"],
  ["i", "s2"],
  ["bg", "n", { 1: "big", 2: "big", 3: "big", 4: "big", 6: "big" }],
  ["bg", "f", { 1: "big", 2: "big", 3: "big", 4: "big", 6: "big" }],
  ["n", "f"],
  ["n", "r", { 6: "union" }],
  ["r", "f"],
  ["d", "ts"],
  ["d", "tz"],
  ["ts", "tz"],
  ["tx", "vc"],
  ["u::text", "tx"],
  ["d::text", "tx"],
  ["n::text", "tx", { 1: "scale", 2: "scale", 3: "scale", 6: "scale" }],
  ["i::text", "tx"],
  ["tm", "ts::time", { 1: "time", 2: "time", 3: "time", 6: "time" }],
  ["ts::date", "d"],
];

/**
 * Left sides that are text. The order of two texts depends on the database's collation, which
 * `collations.security.ts` covers, so these pairs are compared for equality only.
 */
const TEXT_LEFT = new Set(["tx", "u::text", "d::text", "n::text", "i::text"]);

/** `ts::time` of alias `q` is `(q.ts)::time`. */
function qualified(alias: string, expr: string): string {
  const [column, cast] = expr.split("::");
  return cast === undefined ? `${alias}.${column}` : `(${alias}.${column})::${cast}`;
}

function mixedChecks(): Check[] {
  const checks: Check[] = [];
  for (const [x, y, gaps] of PAIRS) {
    const bare = y.split("::")[0]!;
    const queries = [
      `SELECT p.id AS x, q.id AS y FROM {a} p JOIN {b} q ON ${qualified("p", x)} = ${qualified("q", y)}`,
      `SELECT id FROM {a} WHERE ${x} IN (SELECT ${y} FROM {b})`,
      `SELECT id FROM {a} WHERE ${x} NOT IN (SELECT ${y} FROM {b} WHERE ${bare} IS NOT NULL)`,
      `SELECT id, ${x} = (SELECT ${y} FROM {b} WHERE id = 2) AS e FROM {a}`,
      `SELECT id, ${x} < (SELECT ${y} FROM {b} WHERE id = 3) AS e FROM {a}`,
      `SELECT count(*) AS c FROM (SELECT ${x} AS v FROM {a} UNION SELECT ${y} FROM {b}) s`,
    ];
    for (const [k, sql] of queries.entries()) {
      if (k === 4 && TEXT_LEFT.has(x)) continue;
      checks.push({ title: sql.replaceAll("{a}", "a").replaceAll("{b}", "b"), sql, gap: gaps?.[k + 1] });
    }
  }
  return checks;
}

/** A row as text: only ids, counts and booleans are selected, so this does not depend on how values are printed. */
function canonical(row: Record<string, unknown>): string {
  return Object.keys(row)
    .sort()
    .map((key) => {
      const value = row[key];
      return `${key}=${value === null || value === undefined ? "null" : value === true ? "t" : value === false ? "f" : String(value)}`;
    })
    .join(",");
}

function difference(got: string[], want: string[]): string | undefined {
  if (JSON.stringify(got) === JSON.stringify(want)) return undefined;
  const missing = want.filter((row) => !got.includes(row));
  const extra = got.filter((row) => !want.includes(row));
  return `Postgres has ${want.length} rows, the live query ${got.length}; missing [${missing.slice(0, 4).join(" ; ")}], not in Postgres [${extra.slice(0, 4).join(" ; ")}]`;
}

describe("live queries: values that are equal in Postgres are equal in a live query", { skip: pgAvailable ? false : "needs Postgres" }, () => {
  const tag = uniqueTag();
  const names: Record<string, string> = { "{g}": `eqg_${tag}`, "{a}": `eqa_${tag}`, "{b}": `eqb_${tag}` };
  const named = (sql: string): string => sql.replace(/\{[gab]\}/g, (key) => `"${names[key]!}"`);
  const sets: Array<{ name: string; checks: Check[]; writes: string[] }> = [
    { name: "equal values written differently", checks: sameChecks(), writes: SAME_WRITES },
    { name: "equal values of different types", checks: mixedChecks(), writes: MIXED_WRITES },
  ];
  const problems = new Map<Check, string[]>();
  const ran = new Set<Check>();
  let admin: Admin;
  let server: TargetServer;
  const port = (): number => server.port;

  /** The rows Postgres gives for the query. */
  async function truth(check: Check): Promise<string[]> {
    const rows = await rowsOf(admin, `SELECT row_to_json(q)::text AS r FROM (${named(check.sql)}) q`);
    return rows.map((row) => canonical(JSON.parse(String(row.r)) as Record<string, unknown>)).sort();
  }

  const held = (mirror: ShapeMirror): string[] => [...mirror.rows.values()].map((row) => canonical(row as Record<string, unknown>)).sort();

  /** Follows the query until it holds what Postgres has, for at most `waitMs`, and records what differs. */
  async function compare(check: Check, mirror: ShapeMirror, stage: string, waitMs: number): Promise<void> {
    const want = await truth(check);
    const deadline = Date.now() + waitMs;
    for (;;) {
      await mirror.catchUp();
      if (mirror.refused) break;
      if (difference(held(mirror), want) === undefined || Date.now() > deadline) break;
      await sleep(150);
    }
    const found = problems.get(check)!;
    if (mirror.refused) {
      // A refusal is an answer; a server error is not.
      if (!mirror.refused.startsWith("4")) found.push(`${stage}: ${mirror.refused}`);
      return;
    }
    const differs = difference(held(mirror), want);
    if (differs) found.push(`${stage}: ${differs}`);
  }

  before(async () => {
    if (!pgAvailable) return;
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${names["{g}"]}" (id int PRIMARY KEY, ${COLUMNS.map(([name, type]) => `${name} ${type}`).join(", ")})`);
    await admin.query(`INSERT INTO "${names["{g}"]}" VALUES ${SAME_ROWS.map((row, k) => `(${k + 1}, ${row})`).join(", ")}`);
    for (const key of ["{a}", "{b}"]) {
      await admin.query(`CREATE TABLE "${names[key]}" ${MIXED_DDL}`);
      await admin.query(`INSERT INTO "${names[key]}" VALUES ${MIXED_ROWS.map((row, k) => `(${k + 1}, ${row})`).join(", ")}`);
    }
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });

    for (const set of sets) {
      const followers = new Map<Check, ShapeMirror>();
      for (const check of set.checks) {
        problems.set(check, []);
        const mirror = new ShapeMirror(port, { sql: named(check.sql) }, "/v1/query");
        await compare(check, mirror, "first answer", 0);
        followers.set(check, mirror);
      }
      for (const write of set.writes) await admin.query(named(write));
      for (const check of set.checks) {
        // A query that is expected to differ gets a short wait, so that a strict run stays short.
        await compare(check, followers.get(check)!, "after the writes", check.gap ? 1_000 : 15_000);
        await compare(check, new ShapeMirror(port, { sql: named(check.sql) }, "/v1/query"), "for a new client", 0);
        ran.add(check);
      }
    }
  });

  after(async () => {
    if (!pgAvailable) return;
    await server?.dropReplicationObjects(admin).catch(() => {});
    await server?.stop().catch(() => {});
    await admin.query(`DROP TABLE IF EXISTS "${names["{g}"]}", "${names["{a}"]}", "${names["{b}"]}"`).catch(() => {});
    await admin.close();
  });

  for (const set of sets) {
    describe(set.name, () => {
      for (const check of set.checks) {
        it(check.title, check.gap ? knownGap(GAPS[check.gap]) : {}, () => {
          assert.ok(ran.has(check), "the comparison did not run");
          const found = problems.get(check)!;
          assert.equal(found.length, 0, found.join("; "));
        });
      }
    });
  }

  it("the server is ready at the end", async () => {
    assert.ok(server.alive(), "the server process ended");
    const health = await server.health();
    assert.ok(health.ok, "the server does not say it is ready");
  });
});
