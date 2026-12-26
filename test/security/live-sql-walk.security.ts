/**
 * Live SQL queries, walked at random.
 *
 * `/v1/query` keeps the answer of a SQL query up to date as the tables change. The
 * other suites check a handful of queries against fixed lists of writes. This one takes
 * the forms the server accepts (inner, left, right and full joins, three tables, a
 * self join, joins on OR and on an inequality, grouping with HAVING and FILTER,
 * DISTINCT and DISTINCT ON, top-N with and without an offset, EXISTS and NOT EXISTS,
 * scalar and correlated subqueries, UNION, EXCEPT and INTERSECT, a CTE, a derived
 * table, a window function, LATERAL, string_agg) and drives them with the same seeded
 * random transactions as `subquery-walk.security.ts`: see `walk.ts`.
 *
 * After every step a client that follows each query must hold exactly the rows
 * Postgres returns for the same SQL, and at every checkpoint so must a client that
 * starts from nothing. Values are integers and short ASCII text on purpose: how other
 * types are printed is the subject of `live-sql-values.security.ts`.
 *
 *   LIVE_SQL_WALK_SEEDS=7 LIVE_SQL_WALK_STEPS=400 node --test test/security/live-sql-walk.security.ts
 *
 * replays seed 7 for 400 steps. A failure names the step and prints what it wrote.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { openAdmin } from "./harness.ts";
import { Walks, type Def, type Followed, type Names } from "./walk.ts";

const pgAvailable = await probeLivePostgres();

const SEEDS = (process.env.LIVE_SQL_WALK_SEEDS ?? "1,2").split(",").map((s) => Number(s.trim())).filter((n) => Number.isInteger(n) && n > 0);
const STEPS = Math.max(20, Number(process.env.LIVE_SQL_WALK_STEPS ?? 100) || 100);

/** `{o}`, `{p}`, `{c}` stand for the tables. */
const QUERIES: Array<[string, string]> = [
  ["a filter", `SELECT id, n FROM {c} WHERE n > 50`],
  ["an inner join", `SELECT c.id, c.n, p.team FROM {c} c JOIN {p} p ON p.id = c.parent_id`],
  ["a left join", `SELECT c.id, p.team FROM {c} c LEFT JOIN {p} p ON p.id = c.parent_id`],
  ["a right join", `SELECT p.id, c.id AS cid FROM {c} c RIGHT JOIN {p} p ON p.id = c.parent_id`],
  ["a full join", `SELECT p.id, c.id AS cid FROM {c} c FULL JOIN {p} p ON p.id = c.parent_id`],
  ["three tables joined", `SELECT c.id, o.plan FROM {c} c JOIN {p} p ON p.id = c.parent_id JOIN {o} o ON o.id = p.org_id`],
  ["three tables left joined", `SELECT c.id, o.plan FROM {c} c LEFT JOIN {p} p ON p.id = c.parent_id LEFT JOIN {o} o ON o.id = p.org_id`],
  ["a self join", `SELECT a.id, b.id AS other FROM {c} a JOIN {c} b ON b.parent_id = a.id`],
  ["a join written with a comma", `SELECT c.id FROM {c} c, {p} p WHERE p.id = c.parent_id AND p.team = 1`],
  ["a join on either of two columns", `SELECT c.id, p.id AS pid, p.team FROM {c} c JOIN {p} p ON p.id = c.parent_id OR p.id = c.owner_id`],
  ["a join on an inequality", `SELECT c.id, p.id AS pid FROM {c} c JOIN {p} p ON c.n > p.id * 8`],
  ["grouping with count, sum, min and max", `SELECT parent_id, count(*) AS cnt, sum(n) AS total, min(n) AS lo, max(n) AS hi FROM {c} GROUP BY parent_id`],
  ["grouping with HAVING", `SELECT parent_id, count(*) AS cnt FROM {c} GROUP BY parent_id HAVING count(*) > 3`],
  ["grouping over a left join", `SELECT p.team, count(c.id) AS cnt FROM {p} p LEFT JOIN {c} c ON c.parent_id = p.id GROUP BY p.team`],
  ["an aggregate with FILTER", `SELECT label, count(*) FILTER (WHERE n > 50) AS high FROM {c} GROUP BY label`],
  ["one count", `SELECT count(*) AS cnt FROM {c}`],
  ["count(DISTINCT)", `SELECT count(DISTINCT parent_id) AS cnt FROM {c}`],
  ["string_agg in order", `SELECT label, string_agg(id::text, ',' ORDER BY id) AS ids FROM {c} GROUP BY label`],
  ["DISTINCT", `SELECT DISTINCT parent_id FROM {c}`],
  ["DISTINCT ON", `SELECT DISTINCT ON (label) label, id, n FROM {c} ORDER BY label, n DESC, id`],
  ["the five largest", `SELECT id, n FROM {c} ORDER BY n DESC, id LIMIT 5`],
  ["five after the first three", `SELECT id, n FROM {c} ORDER BY n, id LIMIT 5 OFFSET 3`],
  ["the three largest of one label", `SELECT id, n FROM {c} WHERE label = 'l1' ORDER BY n DESC, id LIMIT 3`],
  ["the two largest groups", `SELECT label, count(*) AS cnt FROM {c} GROUP BY label ORDER BY cnt DESC, label LIMIT 2`],
  ["IN a subquery", `SELECT id FROM {c} WHERE parent_id IN (SELECT id FROM {p} WHERE active)`],
  ["NOT IN a subquery", `SELECT id FROM {c} WHERE parent_id NOT IN (SELECT id FROM {p} WHERE active)`],
  ["EXISTS", `SELECT id FROM {c} c WHERE EXISTS (SELECT 1 FROM {p} p WHERE p.id = c.parent_id AND p.active)`],
  ["NOT EXISTS", `SELECT id FROM {c} c WHERE NOT EXISTS (SELECT 1 FROM {p} p WHERE p.id = c.parent_id)`],
  ["a subquery in the select list", `SELECT id, (SELECT team FROM {p} p WHERE p.id = c.parent_id) AS team FROM {c} c`],
  ["a count per row from a subquery", `SELECT p.id, (SELECT count(*) FROM {c} c WHERE c.parent_id = p.id) AS kids FROM {p} p`],
  ["a comparison with an aggregate of the whole table", `SELECT id FROM {c} WHERE n > (SELECT avg(n) FROM {c})`],
  ["UNION", `SELECT id FROM {p} UNION SELECT parent_id FROM {c}`],
  ["UNION ALL", `SELECT id FROM {p} UNION ALL SELECT parent_id FROM {c}`],
  ["EXCEPT", `SELECT id FROM {p} EXCEPT SELECT parent_id FROM {c}`],
  ["INTERSECT", `SELECT id FROM {p} INTERSECT SELECT parent_id FROM {c}`],
  ["a CTE", `WITH act AS (SELECT id FROM {p} WHERE active) SELECT c.id FROM {c} c JOIN act ON act.id = c.parent_id`],
  ["a derived table", `SELECT x.parent_id, x.cnt FROM (SELECT parent_id, count(*) AS cnt FROM {c} GROUP BY parent_id) x WHERE x.cnt > 2`],
  ["CASE and coalesce", `SELECT id, n, CASE WHEN n > 50 THEN 'high' ELSE 'low' END AS band, coalesce(parent_id, 0) AS pid FROM {c}`],
  ["a window function", `SELECT id, row_number() OVER (PARTITION BY label ORDER BY n, id) AS rn FROM {c}`],
  ["LATERAL, the largest child of each parent", `SELECT p.id, k.id AS kid FROM {p} p JOIN LATERAL (SELECT id FROM {c} c WHERE c.parent_id = p.id ORDER BY n DESC, id LIMIT 1) k ON true`],
];

const DEFS: Def[] = QUERIES.map(([label, text]) => {
  const sql = (n: Names): string => text.replaceAll("{o}", `"${n.o}"`).replaceAll("{p}", `"${n.p}"`).replaceAll("{c}", `"${n.c}"`);
  return { label, route: "/v1/query", params: (n) => ({ sql: sql(n) }), truth: sql };
});

describe("live SQL queries keep to what Postgres returns through random transactions", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let run: Walks | undefined;
  let setupError: string | undefined;

  before(async () => {
    try {
      admin = await openAdmin();
      run = new Walks(admin, DEFS, STEPS);
      await run.start();
      for (const seed of SEEDS) await run.walk(seed);
    } catch (err) {
      setupError = String((err as Error).stack ?? err);
    }
  });

  after(async () => {
    await run?.stop();
    await admin?.close().catch(() => {});
  });

  for (const seed of SEEDS) {
    for (const def of DEFS) {
      const mine = (): Followed => {
        assert.equal(setupError, undefined);
        const f = run?.walks.get(seed)?.find((x) => x.def === def);
        assert.ok(f, "this walk did not start");
        assert.equal(run?.reached.get(seed), STEPS, "the walk did not reach its end");
        return f;
      };
      it(`seed ${seed}, ${def.label}: a client that follows holds what Postgres returns after each of ${STEPS} steps`, (ctx) => {
        const f = mine();
        ctx.diagnostic(`${f.refetches} refetches, ${f.repeatedInserts} inserts for rows already held`);
        assert.deepEqual(f.wrong, []);
      });
      it(`seed ${seed}, ${def.label}: a client that starts from nothing reads what Postgres returns at every checkpoint`, () => {
        assert.deepEqual(mine().wrongFromNothing, []);
      });
    }
  }
});
