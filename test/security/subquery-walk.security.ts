/**
 * Filters with subqueries, walked at random.
 *
 * A shape whose filter looks into another table is the hardest thing this server
 * keeps right: a write to that other table moves rows in and out of the shape without
 * touching them. The other suites check one subquery form and a fixed list of writes.
 * This one takes every form the server accepts (IN, NOT IN, a subquery inside a
 * subquery, two subqueries joined by AND and by OR, a pair of columns, a subquery that
 * returns NULLs and repeats, one on the shape's own table, one with a parameter) and
 * drives them with seeded random transactions over three tables: organisations,
 * parents and children. Each transaction has one to four statements, anywhere in the
 * three tables: flips, re-parenting, deletes, inserts, primary key changes, bulk
 * updates, and now and then a rollback. Every sixth step is six transactions back to
 * back, so that the server is still working out which rows moved in when the next
 * commit arrives. Halfway through each walk the server is stopped and started again
 * while a step is written.
 *
 * After every step a client that follows each shape must hold exactly the rows
 * Postgres returns for the same filter, and at every checkpoint so must a client that
 * starts from nothing. The walk is a pure function of its seed:
 *
 *   SUBQUERY_WALK_SEEDS=7 SUBQUERY_WALK_STEPS=400 node --test test/security/subquery-walk.security.ts
 *
 * replays seed 7 for 400 steps. A failure names the step and prints what it wrote.
 *
 * The walks found one thing, which has its own scenario at the end of the file: a row
 * whose primary key changes in the commit after it moved in is sent twice as an insert.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { TargetServer, knownGap, openAdmin, rowsOf, sleep, uniqueTag } from "./harness.ts";
import { ShapeMirror, type Row } from "./mirror.ts";
import { PATIENCE_MS, Walks, differenceOf, type Def, type Followed, type Names } from "./walk.ts";

const pgAvailable = await probeLivePostgres();

const SEEDS = (process.env.SUBQUERY_WALK_SEEDS ?? "1,2,3").split(",").map((s) => Number(s.trim())).filter((n) => Number.isInteger(n) && n > 0);
const STEPS = Math.max(20, Number(process.env.SUBQUERY_WALK_STEPS ?? 100) || 100);
const OWN_TABLE_GAP = "a subquery on the shape's own table reads its columns from the outer row: other rows than Postgres from the first sync on (#161)";


/** A shape on the children with this filter (`{o}`, `{p}`, `{c}` stand for the tables). */
function children(label: string, where: string, params: Record<string, string> = {}): Def {
  const fill = (n: Names, text: string): string => text.replaceAll("{o}", `"${n.o}"`).replaceAll("{p}", `"${n.p}"`).replaceAll("{c}", `"${n.c}"`);
  return {
    label,
    params: (n) => ({ table: n.c, where: fill(n, where), ...params }),
    truth: (n) => {
      let sql = fill(n, where);
      for (const [key, value] of Object.entries(params)) sql = sql.replaceAll(`$${/\[(\d+)\]/.exec(key)![1]}`, value);
      return `SELECT * FROM "${n.c}" WHERE ${sql}`;
    },
  };
}

const DEFS: Def[] = [
  children("IN", `parent_id IN (SELECT id FROM {p} WHERE active)`),
  children("NOT IN", `parent_id NOT IN (SELECT id FROM {p} WHERE active)`),
  children("NOT ( IN )", `NOT (parent_id IN (SELECT id FROM {p} WHERE team = 1))`),
  children("IN, and a plain condition", `parent_id IN (SELECT id FROM {p} WHERE active) AND n > 30`),
  children("IN, or a plain condition", `parent_id IN (SELECT id FROM {p} WHERE active) OR n > 70`),
  children("two subqueries joined by AND", `parent_id IN (SELECT id FROM {p} WHERE active) AND owner_id IN (SELECT id FROM {p} WHERE team = 1)`),
  children("two subqueries joined by OR", `parent_id IN (SELECT id FROM {p} WHERE active) OR owner_id IN (SELECT id FROM {p} WHERE team = 1)`),
  children("a subquery inside a subquery", `parent_id IN (SELECT id FROM {p} WHERE org_id IN (SELECT id FROM {o} WHERE plan = 'pro'))`),
  children("a subquery inside a subquery, and a condition beside it", `parent_id IN (SELECT id FROM {p} WHERE org_id IN (SELECT id FROM {o} WHERE plan = 'pro') AND active)`),
  children("NOT IN inside IN", `parent_id IN (SELECT id FROM {p} WHERE org_id NOT IN (SELECT id FROM {o} WHERE plan = 'pro'))`),
  children("a subquery that returns NULLs and repeats", `parent_id IN (SELECT org_id FROM {p} WHERE active)`),
  children("NOT IN a subquery that can return NULL", `parent_id NOT IN (SELECT org_id FROM {p} WHERE team = 2)`),
  children("a pair of columns", `(parent_id, owner_id) IN (SELECT id, org_id FROM {p})`),
  { ...children("a subquery on the shape's own table", `id IN (SELECT parent_id FROM {c} WHERE n > 60)`), gap: OWN_TABLE_GAP },
  children("a subquery with a parameter", `parent_id IN (SELECT id FROM {p} WHERE team = $1)`, { "params[1]": "1" }),
  {
    label: "a shape on the parents, filtered by their organisation",
    params: (n) => ({ table: n.p, where: `org_id IN (SELECT id FROM "${n.o}" WHERE plan = 'pro')`, columns: "id,org_id,team" }),
    truth: (n) => `SELECT id, org_id, team FROM "${n.p}" WHERE org_id IN (SELECT id FROM "${n.o}" WHERE plan = 'pro')`,
  },
  ...(
    [
      ["live query: IN", (n: Names) => `SELECT id, parent_id, n FROM "${n.c}" WHERE parent_id IN (SELECT id FROM "${n.p}" WHERE active)`],
      ["live query: a subquery inside a subquery", (n: Names) => `SELECT id, n FROM "${n.c}" WHERE parent_id IN (SELECT id FROM "${n.p}" WHERE org_id IN (SELECT id FROM "${n.o}" WHERE plan = 'pro'))`],
      ["live query: a count per parent of a pro organisation", (n: Names) => `SELECT parent_id, count(*) AS cnt FROM "${n.c}" WHERE parent_id IN (SELECT id FROM "${n.p}" WHERE org_id IN (SELECT id FROM "${n.o}" WHERE plan = 'pro')) GROUP BY parent_id`],
    ] as Array<[string, (n: Names) => string]>
  ).map(([label, sql]): Def => ({ label, route: "/v1/query", params: (n) => ({ sql: sql(n) }), truth: sql })),
];

describe("filters with subqueries keep to what Postgres returns through random transactions", { skip: !pgAvailable }, () => {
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
      const rowsGap = def.gap ? knownGap(def.gap) : {};
      it(`seed ${seed}, ${def.label}: a client that follows holds what Postgres returns after each of ${STEPS} steps`, rowsGap, (ctx) => {
        const f = mine();
        ctx.diagnostic(`${f.refetches} refetches, ${f.repeatedInserts} inserts for rows already held`);
        assert.deepEqual(f.wrong, []);
      });
      it(`seed ${seed}, ${def.label}: a client that starts from nothing reads what Postgres returns at every checkpoint`, rowsGap, () => {
        assert.deepEqual(mine().wrongFromNothing, []);
      });
      // Sent twice before the single-engine rewrite when a key changed right after a move-in (#151).
      it(`seed ${seed}, ${def.label}: a client that follows is never sent an insert for a row it already holds`, () => {
        assert.deepEqual(mine().repeatedAt, []);
      });
      it(`seed ${seed}, ${def.label}: the restart halfway does not make its client start over`, () => {
        assert.equal(mine().refetchesAcrossRestart, 0);
      });
    }
  }
});

describe("a child's primary key changes in the commit after its parent starts to match", { skip: !pgAvailable }, () => {
  const ROUNDS = 20;
  const tag = uniqueTag();
  const p = `keymove_p_${tag}`;
  const c = `keymove_c_${tag}`;
  let admin: PostgresWireClient;
  let server: TargetServer;
  let setupError: string | undefined;
  let difference: string | undefined;
  const twice: string[] = [];

  before(async () => {
    try {
      admin = await openAdmin();
      await admin.query(`CREATE TABLE "${p}" (id int PRIMARY KEY, active boolean NOT NULL)`);
      await admin.query(`CREATE TABLE "${c}" (id int PRIMARY KEY, parent_id int, n int NOT NULL)`);
      await admin.query(`INSERT INTO "${p}" SELECT g, false FROM generate_series(1, ${ROUNDS}) g`);
      await admin.query(`INSERT INTO "${c}" SELECT g, g, g FROM generate_series(1, ${ROUNDS}) g`);
      server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" } });
      const where = `parent_id IN (SELECT id FROM "${p}" WHERE active)`;
      const mirror = new ShapeMirror(() => server.port, { table: c, where });
      await mirror.catchUp();
      for (let i = 1; i <= ROUNDS; i++) {
        const before = mirror.repeatedInserts.length;
        // Both commits in one round trip, so that the second is there when the server asks Postgres who moved in.
        await admin.query(`BEGIN; UPDATE "${p}" SET active = true WHERE id = ${i}; COMMIT; BEGIN; UPDATE "${c}" SET id = ${1000 + i} WHERE id = ${i}; COMMIT`);
        for (const deadline = Date.now() + PATIENCE_MS; Date.now() < deadline; await sleep(25)) {
          await mirror.catchUp();
          if (mirror.rows.size === i && [...mirror.rows.values()].some((row) => String(row.id) === String(1000 + i))) break;
        }
        // The second copy, when there is one, comes with the replicated change, a moment after the move-in.
        await sleep(80);
        await mirror.catchUp();
        if (mirror.repeatedInserts.length > before) twice.push(`round ${i}: ${mirror.repeatedInserts[before]}`);
      }
      difference = mirror.refused ?? differenceOf(mirror.rows.values(), (await rowsOf(admin, `SELECT * FROM "${c}" WHERE ${where}`)) as Row[]);
    } catch (err) {
      setupError = String((err as Error).stack ?? err);
    }
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    await admin?.query(`DROP TABLE IF EXISTS "${c}", "${p}"`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  it(`after ${ROUNDS} rounds the client holds the rows Postgres returns`, () => {
    assert.equal(setupError, undefined);
    assert.equal(difference, undefined);
  });

  it("each child is sent once", () => {
    assert.equal(setupError, undefined);
    assert.deepEqual(twice, []);
  });
});
