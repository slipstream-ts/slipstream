/**
 * Query structures in live queries give the rows Postgres gives.
 *
 * `live-sql-walk.security.ts` drives about forty query structures with a random walk of
 * writes. This file is wider and fixed: 121 structures on two small tables (LATERAL in
 * several forms, window functions with frames and named windows, grouping sets, ordered
 * and distinct aggregates, set operations with ALL, VALUES lists, generate_series and
 * recursive CTEs as row sources, row comparisons, ANY / ALL / SOME, every kind of join,
 * top-N with ties and offsets).
 *
 * Each query is compared with Postgres at the first answer, after inserts, updates and
 * deletes on both tables, and for a new client. A refusal with a 4xx status counts as an
 * answer: a structure the server cannot evaluate must be refused, not answered wrongly.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { knownGap, openAdmin, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { ShapeMirror } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

const ISSUE = "(#316)";
const GAPS = {
  source: `a join whose first relation reads no table (a VALUES list, generate_series, a CTE or derived table of constants) matches no row of the joined table until another query has joined that table ${ISSUE}`,
  window: `OVER w with a WINDOW clause is computed over all rows as one partition ${ISSUE}`,
  frame: `a RANGE frame with an offset and a GROUPS frame are computed as ROWS frames ${ISSUE}`,
  lateral: `LATERAL (SELECT DISTINCT ...) returns no rows ${ISSUE}`,
};
type Why = keyof typeof GAPS;

type Admin = Awaited<ReturnType<typeof openAdmin>>;

/**
 * `{p}` is the parent table (id, org, name, active), `{c}` the child table (id, pid, n, label, tags).
 * `{x}` is a copy of the child table that only the joins starting from a row source read:
 * their answer on main depends on which other queries the server has seen on the table (#316).
 */
const QUERIES: Array<[sql: string, gap?: Why]> = [
  // LATERAL.
  [`SELECT p.id, k.label FROM {p} p JOIN LATERAL (SELECT DISTINCT label FROM {c} c WHERE c.pid = p.id) k ON true`, "lateral"],
  [`SELECT p.id, k.id AS kid FROM {p} p LEFT JOIN LATERAL (SELECT id FROM {c} c WHERE c.pid = p.id ORDER BY n DESC, id LIMIT 2) k ON true`],
  [`SELECT p.id, k.s FROM {p} p CROSS JOIN LATERAL (SELECT sum(n) AS s FROM {c} c WHERE c.pid = p.id) k`],
  [`SELECT p.id, k.cnt FROM {p} p, LATERAL (SELECT count(*) AS cnt FROM {c} c WHERE c.pid = p.id AND c.n > p.org) k`],
  [`SELECT t.tag, count(*) AS c FROM {c} c CROSS JOIN LATERAL unnest(c.tags) AS t(tag) GROUP BY t.tag`],
  [`SELECT p.id, k.label FROM {p} p JOIN LATERAL (SELECT label FROM {c} c WHERE c.pid = p.id GROUP BY label) k ON true`],
  [`SELECT p.id, k.label FROM {p} p JOIN LATERAL (SELECT label FROM {c} c WHERE c.pid = p.id) k ON true`],
  [`SELECT p.id, k.label FROM {p} p LEFT JOIN LATERAL (SELECT DISTINCT label FROM {c} c WHERE c.pid = p.id) k ON true`, "lateral"],
  [`SELECT p.id, k.label FROM {p} p, LATERAL (SELECT DISTINCT label FROM {c} c WHERE c.pid = p.id) k`, "lateral"],
  [`SELECT p.id, k.label, k.n FROM {p} p JOIN LATERAL (SELECT DISTINCT ON (label) label, n FROM {c} c WHERE c.pid = p.id ORDER BY label, n) k ON true`],
  [`SELECT p.id, k.c FROM {p} p JOIN LATERAL (SELECT count(DISTINCT label) AS c FROM {c} c WHERE c.pid = p.id) k ON true`],
  [`SELECT p.id, k.label FROM {p} p JOIN LATERAL (SELECT label FROM {c} c WHERE c.pid = p.id UNION SELECT 'x') k ON true`],
  // Window functions.
  [`SELECT id, sum(n) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS s FROM {c}`],
  [`SELECT id, lag(n) OVER (PARTITION BY label ORDER BY id) AS v FROM {c}`],
  [`SELECT id, lead(n, 2, -1) OVER (ORDER BY id) AS v FROM {c}`],
  [`SELECT id, first_value(id) OVER (PARTITION BY label ORDER BY n DESC, id) AS v FROM {c}`],
  [`SELECT id, last_value(id) OVER (PARTITION BY label ORDER BY n, id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS v FROM {c}`],
  [`SELECT id, row_number() OVER (PARTITION BY pid ORDER BY n, id) AS v FROM {c}`],
  [`SELECT id, rank() OVER (ORDER BY n) AS v FROM {c}`],
  [`SELECT id, ntile(4) OVER (ORDER BY id) AS v FROM {c}`],
  [`SELECT id, nth_value(id, 2) OVER w AS v FROM {c} WINDOW w AS (PARTITION BY label ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)`, "window"],
  [`SELECT id, count(*) FILTER (WHERE n > 10) OVER (PARTITION BY label) AS v FROM {c}`],
  [`SELECT id, sum(n) OVER (PARTITION BY label ORDER BY id RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS v FROM {c}`],
  [`SELECT id, nth_value(id, 2) OVER (PARTITION BY label ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS v FROM {c}`],
  [`SELECT id, nth_value(id, 2) OVER (PARTITION BY label ORDER BY id) AS v FROM {c}`],
  [`SELECT id, count(*) OVER w AS v FROM {c} WINDOW w AS (PARTITION BY label)`, "window"],
  [`SELECT id, row_number() OVER w AS v, sum(n) OVER w AS s FROM {c} WINDOW w AS (PARTITION BY label ORDER BY id)`, "window"],
  [`SELECT id, sum(n) OVER (w ORDER BY id) AS s FROM {c} WINDOW w AS (PARTITION BY label)`],
  [`SELECT id, last_value(id) OVER (PARTITION BY label ORDER BY id) AS v FROM {c}`],
  [`SELECT id, first_value(id) OVER (ORDER BY n DESC, id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS v FROM {c}`],
  [`SELECT id, sum(n) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS v FROM {c}`],
  [`SELECT id, count(*) OVER (ORDER BY n RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS v FROM {c}`, "frame"],
  [`SELECT id, count(*) OVER (ORDER BY n GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) AS v FROM {c}`, "frame"],
  [`SELECT id, sum(n) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) AS v FROM {c}`],
  [`SELECT id, percent_rank() OVER (ORDER BY n) > 0.5 AS v, cume_dist() OVER (ORDER BY n) > 0.5 AS w FROM {c}`],
  [`SELECT id, max(n) OVER (PARTITION BY label ORDER BY id) AS v, min(n) OVER (PARTITION BY pid) AS w FROM {c}`],
  [`SELECT id, lag(n, 1, 0) OVER (ORDER BY id) - n AS v FROM {c}`],
  // Grouping and aggregates.
  [`SELECT label, pid, count(*) AS c FROM {c} GROUP BY GROUPING SETS ((label), (pid), ())`],
  [`SELECT label, pid, sum(n) AS s FROM {c} GROUP BY ROLLUP (label, pid)`],
  [`SELECT label, pid, count(*) AS c FROM {c} GROUP BY CUBE (label, pid)`],
  [`SELECT label, array_agg(id ORDER BY id) AS ids FROM {c} GROUP BY label`],
  [`SELECT label, json_agg(id ORDER BY id) AS ids FROM {c} GROUP BY label`],
  [`SELECT label, jsonb_object_agg(id, n)::text AS o FROM {c} WHERE id < 6 GROUP BY label`],
  [`SELECT label, bool_and(n > 3) AS a, bool_or(n > 20) AS o, every(pid IS NOT NULL) AS e FROM {c} GROUP BY label`],
  [`SELECT label, percentile_disc(0.5) WITHIN GROUP (ORDER BY n) AS m FROM {c} GROUP BY label`],
  [`SELECT label, mode() WITHIN GROUP (ORDER BY pid) AS m FROM {c} GROUP BY label`],
  [`SELECT label, count(DISTINCT pid) AS d, sum(DISTINCT n) AS s FROM {c} GROUP BY label`],
  [`SELECT label, min(n) AS lo, max(n) AS hi, round(avg(n))::int AS av FROM {c} GROUP BY label`],
  [`SELECT label, string_agg(DISTINCT 'p' || pid, '|' ORDER BY 'p' || pid) AS s FROM {c} GROUP BY label`],
  [`SELECT v.x, count(c.id) AS c FROM (VALUES (1), (2), (3), (99)) AS v(x) LEFT JOIN {x} c ON c.pid = v.x GROUP BY v.x`, "source"],
  [`WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < 5) SELECT r.x, count(c.id) AS c FROM r LEFT JOIN {x} c ON c.pid = r.x GROUP BY r.x`, "source"],
  [`WITH s AS (SELECT pid, sum(n) AS t FROM {c} GROUP BY pid) SELECT a.pid, b.pid AS other FROM s a JOIN s b ON a.t = b.t AND a.pid < b.pid`],
  [`WITH s AS MATERIALIZED (SELECT label, count(*) AS c FROM {c} GROUP BY label) SELECT label FROM s WHERE c = (SELECT max(c) FROM s)`],
  [`SELECT g.x, count(c.id) AS c FROM generate_series(1, 5) AS g(x) LEFT JOIN {x} c ON c.pid = g.x GROUP BY g.x`, "source"],
  [`SELECT n % 5 AS k, count(*) AS c FROM {c} GROUP BY 1`],
  [`SELECT count(*) AS c, sum(n) AS s FROM {c} HAVING count(*) > 5`],
  [`SELECT CASE WHEN n > 11 THEN 'hi' ELSE 'lo' END AS k, count(*) AS c FROM {c} GROUP BY CASE WHEN n > 11 THEN 'hi' ELSE 'lo' END`],
  [`SELECT DISTINCT label, pid IS NULL AS orphan FROM {c}`],
  [`SELECT DISTINCT ON (pid) pid, id FROM {c} ORDER BY pid NULLS FIRST, n DESC, id`],
  [`SELECT p.id, count(c.id) AS c FROM {p} p LEFT JOIN {c} c ON c.pid = p.id AND c.n > 10 GROUP BY p.id HAVING count(c.id) <> 1`],
  [`SELECT p.org, c.label, count(*) AS c FROM {p} p JOIN {c} c ON c.pid = p.id GROUP BY p.org, c.label`],
  [`SELECT id FROM {c} WHERE pid IN (SELECT id FROM {p} WHERE org IN (SELECT org FROM {p} WHERE active GROUP BY org HAVING count(*) > 1))`],
  [`SELECT id, n BETWEEN SYMMETRIC 15 AND 5 AS e, n IS DISTINCT FROM pid AS d FROM {c}`],
  [`SELECT x.label, x.c FROM (SELECT label, count(*) AS c FROM {c} GROUP BY label) x JOIN (SELECT max(c) AS m FROM (SELECT count(*) AS c FROM {c} GROUP BY label) y) z ON x.c = z.m`],
  [`SELECT p.id, (SELECT count(*) FROM (SELECT DISTINCT label FROM {c} c WHERE c.pid = p.id) s) AS k FROM {p} p`],
  [`SELECT id FROM {p} p WHERE 'l1' IN (SELECT DISTINCT label FROM {c} c WHERE c.pid = p.id)`],
  [`SELECT v.x, count(c.id) AS c FROM {c} c RIGHT JOIN (VALUES (1), (2), (3), (99)) AS v(x) ON c.pid = v.x GROUP BY v.x`],
  [`SELECT v.x, count(*) AS c FROM (VALUES (1), (2), (3), (99)) AS v(x) JOIN {x} c ON c.pid = v.x GROUP BY v.x`, "source"],
  [`SELECT g.x, count(c.id) AS c FROM generate_series(1, 5) AS g(x) JOIN {x} c ON c.pid = g.x GROUP BY g.x`, "source"],
  [`SELECT q.id, count(c.id) AS c FROM (SELECT id FROM {p}) q LEFT JOIN {c} c ON c.pid = q.id GROUP BY q.id`],
  [`SELECT q.x, count(c.id) AS c FROM (SELECT 1 AS x UNION ALL SELECT 2) q LEFT JOIN {x} c ON c.pid = q.x GROUP BY q.x`, "source"],
  [`WITH v(x) AS (VALUES (1), (2)) SELECT v.x, count(c.id) AS c FROM v LEFT JOIN {x} c ON c.pid = v.x GROUP BY v.x`, "source"],
  [`SELECT v.x, v.t, count(c.id) AS c FROM (VALUES (1, 'l1'), (2, 'l2')) AS v(x, t) LEFT JOIN {x} c ON c.label = v.t GROUP BY v.x, v.t`, "source"],
  // Set operations and row sources.
  [`SELECT pid FROM {c} INTERSECT ALL SELECT id FROM {p}`],
  [`SELECT pid FROM {c} EXCEPT ALL SELECT id FROM {p} WHERE active`],
  [`SELECT pid FROM {c} WHERE n > 10 UNION ALL SELECT id FROM {p} WHERE active`],
  [`(SELECT id FROM {c} ORDER BY n DESC, id LIMIT 3) UNION ALL (SELECT id FROM {c} ORDER BY n, id LIMIT 3)`],
  [`SELECT id FROM {p} EXCEPT (SELECT pid FROM {c} WHERE n > 5 INTERSECT SELECT pid FROM {c} WHERE n < 15)`],
  [`SELECT c.id, t.tag FROM {c} c, unnest(c.tags) AS t(tag) WHERE c.id < 6`],
  [`SELECT c.id, t.tag, t.ord FROM {c} c, unnest(c.tags) WITH ORDINALITY AS t(tag, ord) WHERE c.id < 4`],
  [`SELECT id FROM {c} ORDER BY n DESC FETCH FIRST 3 ROWS WITH TIES`],
  [`SELECT id FROM {c} TABLESAMPLE BERNOULLI (100)`],
  [`TABLE {p}`],
  [`SELECT v.x, c.id FROM (VALUES (1), (2), (3), (99)) AS v(x) JOIN {x} c ON c.pid = v.x`, "source"],
  [`SELECT v.x, c.id FROM (VALUES (1), (2), (3), (99)) AS v(x) LEFT JOIN {x} c ON c.pid = v.x`, "source"],
  [`SELECT v.x, c.id FROM {c} c JOIN (VALUES (1), (2), (3), (99)) AS v(x) ON c.pid = v.x`],
  [`SELECT v.x, c.id FROM {c} c RIGHT JOIN (VALUES (1), (2), (3), (99)) AS v(x) ON c.pid = v.x`],
  [`SELECT v.x, (SELECT count(*) FROM {c} c WHERE c.pid = v.x) AS c FROM (VALUES (1), (2), (3), (99)) AS v(x)`],
  [`SELECT g.x, c.id FROM generate_series(1, 5) AS g(x) LEFT JOIN {x} c ON c.pid = g.x`, "source"],
  [`SELECT g.x, c.id FROM generate_series(1, 5) AS g(x) JOIN {x} c ON c.pid = g.x`, "source"],
  [`SELECT id FROM {c} WHERE pid IN (VALUES (1), (2))`],
  [`SELECT id FROM {c} WHERE pid IN (SELECT x FROM generate_series(1, 2) x)`],
  [`SELECT id FROM {c} c WHERE EXISTS (SELECT 1 FROM (VALUES (1), (2)) v(x) WHERE v.x = c.pid)`],
  // Joins, subqueries and the rest.
  [`SELECT id, (SELECT c.id FROM {c} c WHERE c.pid = p.id ORDER BY c.n DESC, c.id LIMIT 1) AS top FROM {p} p`],
  [`SELECT id, (SELECT count(*) FROM {c} c WHERE c.pid = p.id) AS kids, (SELECT max(n) FROM {c} c WHERE c.pid = p.id) AS hi FROM {p} p`],
  [`SELECT id FROM {c} WHERE (pid, label) IN (SELECT id, 'l' || org FROM {p})`],
  [`SELECT id FROM {c} WHERE (pid, n) < (3, 10)`],
  [`SELECT id FROM {c} WHERE (pid, n) = (2, 14) OR ROW(pid, label) = ROW(3, 'l2')`],
  [`SELECT id FROM {c} WHERE n > ALL (SELECT org FROM {p})`],
  [`SELECT id FROM {c} WHERE n < ANY (SELECT id FROM {p} WHERE active)`],
  [`SELECT id FROM {c} WHERE n = SOME (SELECT id * 2 FROM {p})`],
  [`SELECT id FROM {p} p WHERE NOT EXISTS (SELECT 1 FROM {c} c WHERE c.pid = p.id AND c.n > 15)`],
  [`SELECT p.id, c.id AS cid FROM {p} p CROSS JOIN {c} c WHERE c.n = p.id`],
  [`SELECT a.id, b.id AS other FROM {c} a JOIN {c} b ON a.n = b.n AND a.id < b.id`],
  [`SELECT id, pid FROM {c} NATURAL JOIN (SELECT id AS pid, org FROM {p}) q`],
  [`SELECT id FROM {c} ORDER BY n, id OFFSET 5 LIMIT 4`],
  [`SELECT id FROM {c} ORDER BY label DESC, n NULLS FIRST, id LIMIT 5`],
  [`SELECT p.id, c.id AS cid FROM {p} p FULL JOIN {c} c ON c.pid = p.id AND p.active`],
  [`SELECT p.id, c.id AS cid FROM {p} p RIGHT JOIN {c} c ON c.pid = p.id WHERE p.id IS NULL`],
  [`SELECT id FROM {c} WHERE label = ANY (ARRAY(SELECT 'l' || org FROM {p} WHERE active))`],
  [`SELECT id, tags && ARRAY['t0'] AS a, tags @> ARRAY['t1','t0'] AS b, 't2' = ANY(tags) AS d FROM {c}`],
  [`SELECT id, coalesce((SELECT name FROM {p} p WHERE p.id = c.pid), 'none') AS pname FROM {c} c`],
  [`SELECT id, EXISTS (SELECT 1 FROM {p} p WHERE p.id = c.pid AND p.active) AS e FROM {c} c`],
  [`SELECT id, pid IN (SELECT id FROM {p} WHERE NOT active) AS e FROM {c}`],
  [`SELECT id, greatest(n, pid, 5) AS g, least(n, pid) AS l, nullif(n, pid) AS z FROM {c}`],
  [`SELECT id FROM {c} c WHERE n > (SELECT avg(n) FROM {c} d WHERE d.label = c.label)`],
  [`SELECT id FROM {c} c WHERE 2 <= (SELECT count(*) FROM {c} d WHERE d.pid = c.pid AND d.id <> c.id)`],
  [`SELECT id FROM {c} WHERE id < 5 FOR UPDATE`],
  [`SELECT id FROM ONLY {c} WHERE id < 5`],
  [`SELECT * FROM {p} p JOIN {c} c USING (id)`],
  [`SELECT c.*, p.name FROM {c} c JOIN {p} p ON p.id = c.pid WHERE c.id < 5`],
];

const WRITES = [
  `INSERT INTO {c} VALUES (31, 2, 22, 'l1', '{t9}'), (32, NULL, 0, 'l9', '{}'), (33, 8, 14, 'l2', NULL)`,
  `UPDATE {c} SET n = n + 7, label = 'l0' WHERE id % 5 = 0`,
  `UPDATE {c} SET pid = 3 WHERE id IN (7, 14)`,
  `DELETE FROM {c} WHERE id IN (2, 11, 23)`,
  `UPDATE {p} SET active = NOT active, org = 2 WHERE id IN (1, 4)`,
  `INSERT INTO {p} VALUES (9, 0, 'p9', true)`,
  `DELETE FROM {p} WHERE id = 6`,
];

/** A row as text. Arrays and documents are written as JSON, so both sides print them the same way. */
function canonical(row: Record<string, unknown>): string {
  return Object.keys(row)
    .sort()
    .map((key) => {
      const value = row[key];
      const text =
        value === null || value === undefined ? "null" : value === true ? "t" : value === false ? "f" : typeof value === "object" ? JSON.stringify(value) : String(value);
      return `${key}=${text}`;
    })
    .join(",");
}

function difference(got: string[], want: string[]): string | undefined {
  if (JSON.stringify(got) === JSON.stringify(want)) return undefined;
  const missing = want.filter((row) => !got.includes(row));
  const extra = got.filter((row) => !want.includes(row));
  return `Postgres has ${want.length} rows, the live query ${got.length}; missing [${missing.slice(0, 3).join(" ; ")}], not in Postgres [${extra.slice(0, 3).join(" ; ")}]`;
}

describe("live queries: query structures give the rows Postgres gives", { skip: pgAvailable ? false : "needs Postgres" }, () => {
  const tag = uniqueTag();
  const parent = `lsp_${tag}`;
  const child = `lsc_${tag}`;
  const copy = `lsx_${tag}`;
  const named = (sql: string): string => sql.replaceAll("{p}", `"${parent}"`).replaceAll("{c}", `"${child}"`).replaceAll("{x}", `"${copy}"`);
  const problems = new Map<number, string[]>();
  const ran = new Set<number>();
  let admin: Admin;
  let server: TargetServer;
  const port = (): number => server.port;

  /** The rows Postgres gives, or undefined when Postgres refuses the query. */
  async function truth(sql: string): Promise<string[] | undefined> {
    try {
      const rows = await rowsOf(admin, `SELECT row_to_json(q)::text AS r FROM (${named(sql)}) q`);
      return rows.map((row) => canonical(JSON.parse(String(row.r)) as Record<string, unknown>)).sort();
    } catch {
      return undefined;
    }
  }

  const held = (mirror: ShapeMirror): string[] => [...mirror.rows.values()].map((row) => canonical(row as Record<string, unknown>)).sort();

  /** Follows the query until it holds what Postgres has, for at most `waitMs`, and records what differs. */
  async function compare(k: number, mirror: ShapeMirror, stage: string, waitMs: number): Promise<void> {
    const want = await truth(QUERIES[k]![0]);
    const found = problems.get(k)!;
    const deadline = Date.now() + waitMs;
    for (;;) {
      await mirror.catchUp();
      if (mirror.refused || want === undefined) break;
      if (difference(held(mirror), want) === undefined || Date.now() > deadline) break;
      await sleep(150);
    }
    if (mirror.refused) {
      // A refusal is an answer; a server error is not.
      if (!mirror.refused.startsWith("4")) found.push(`${stage}: ${mirror.refused}`);
      return;
    }
    if (want === undefined) {
      found.push(`${stage}: Postgres refuses this query and the live query answers ${mirror.rows.size} rows`);
      return;
    }
    const differs = difference(held(mirror), want);
    if (differs) found.push(`${stage}: ${differs}`);
  }

  before(async () => {
    if (!pgAvailable) return;
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${parent}" (id int PRIMARY KEY, org int, name text, active bool)`);
    await admin.query(`CREATE TABLE "${child}" (id int PRIMARY KEY, pid int, n int, label text, tags text[])`);
    await admin.query(`INSERT INTO "${parent}" SELECT g, g % 3, 'p' || g, g % 4 <> 0 FROM generate_series(1, 8) g`);
    await admin.query(
      `INSERT INTO "${child}" SELECT g, CASE WHEN g % 7 = 0 THEN NULL ELSE 1 + g % 9 END, (g * 37) % 23, 'l' || (g % 4), ARRAY['t' || (g % 3), 't' || (g % 2)] FROM generate_series(1, 30) g`
    );
    await admin.query(`CREATE TABLE "${copy}" (LIKE "${child}" INCLUDING ALL)`);
    await admin.query(`INSERT INTO "${copy}" SELECT * FROM "${child}"`);
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });

    const followers: ShapeMirror[] = [];
    for (const [k, [sql]] of QUERIES.entries()) {
      problems.set(k, []);
      const mirror = new ShapeMirror(port, { sql: named(sql) }, "/v1/query");
      await compare(k, mirror, "first answer", 0);
      followers.push(mirror);
    }
    for (const write of WRITES) {
      await admin.query(named(write));
      if (write.includes("{c}")) await admin.query(named(write.replaceAll("{c}", "{x}")));
    }
    for (const [k, [sql, gap]] of QUERIES.entries()) {
      // A query that is expected to differ gets a short wait, so that a strict run stays short.
      await compare(k, followers[k]!, "after the writes", gap ? 1_000 : 15_000);
      await compare(k, new ShapeMirror(port, { sql: named(sql) }, "/v1/query"), "for a new client", 0);
      ran.add(k);
    }
  });

  after(async () => {
    if (!pgAvailable) return;
    await server?.dropReplicationObjects(admin).catch(() => {});
    await server?.stop().catch(() => {});
    await admin.query(`DROP TABLE IF EXISTS "${parent}", "${child}", "${copy}"`).catch(() => {});
    await admin.close();
  });

  for (const [k, [sql, gap]] of QUERIES.entries()) {
    it(sql.replaceAll("{p}", "p").replaceAll("{c}", "c").replaceAll("{x}", "c"), gap ? knownGap(GAPS[gap]) : {}, () => {
      assert.ok(ran.has(k), "the comparison did not run");
      const found = problems.get(k)!;
      assert.equal(found.length, 0, found.join("; "));
    });
  }

  it("the server is ready at the end", async () => {
    assert.ok(server.alive(), "the server process ended");
    const health = await server.health();
    assert.ok(health.ok, "the server does not say it is ready");
  });
});
