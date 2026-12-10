/**
 * What the live SQL path (`/v1/query`) costs: first answer for a filter, a join and an
 * aggregate, a repeat of each, and keeping all three up to date while rows change.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { calibrate, flush, gate, knownGap, limit } from "./baseline.ts";
import { followUntil, PerfTarget, syncShape, tableName, type Cost, type LogCursor } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const QUERY = "/v1/query";
const ORDERS = 10_000;
const CUSTOMERS = 500;

describe("live query costs", { skip: !pgAvailable }, () => {
  let target: PerfTarget;
  const orders = tableName("orders");
  const customers = tableName("customers");
  const queries = {
    filter: `select id, amount, status from ${orders} where amount >= 900`,
    join: `select o.id, o.amount, c.name from ${orders} o join ${customers} c on c.id = o.customer_id where c.region = 'r1'`,
    aggregate: `select status, count(*) as n, sum(amount) as total from ${orders} group by status`,
  };
  const expectedRows = { filter: ORDERS / 10, join: ORDERS / 10, aggregate: 4 };
  const cursors: Partial<Record<keyof typeof queries, LogCursor>> = {};
  let live: Cost | undefined;

  before(async () => {
    calibrate();
    target = await PerfTarget.start();
    await target.admin.query(`
      CREATE TABLE "${customers}" (id int PRIMARY KEY, name text NOT NULL, region text NOT NULL);
      INSERT INTO "${customers}" SELECT g, 'customer ' || g, 'r' || (g % 10) FROM generate_series(1, ${CUSTOMERS}) g;
      CREATE TABLE "${orders}" (id int PRIMARY KEY, customer_id int NOT NULL, amount int NOT NULL, status text NOT NULL);
      INSERT INTO "${orders}"
        SELECT g, 1 + g % ${CUSTOMERS}, g % 1000, (ARRAY['new','paid','shipped','done'])[1 + g % 4]
        FROM generate_series(1, ${ORDERS}) g;
    `);
    // The first query of a process pays for loading and optimising the SQL parser.
    // That one-time cost has its own test in test/security/resource.security.ts.
    const warm = await target.get(QUERY, { offset: "-1", sql: "select 1 as x" });
    assert.equal(warm.status, 200, warm.body);
  });

  after(async () => {
    flush();
    await target?.admin.query(`DROP TABLE IF EXISTS "${orders}", "${customers}" CASCADE`).catch(() => {});
    await target?.stop();
  });

  for (const name of ["filter", "join", "aggregate"] as const) {
    it(`first answer for a ${name} over ${ORDERS.toLocaleString("en-US")} rows`, async (t) => {
      const { result, cost } = await target.measure(() => syncShape(target, { sql: queries[name] }, QUERY));
      cursors[name] = result;
      assert.equal(result.rows, expectedRows[name]);
      gate(t, `query.${name}.first.statements`, cost.statements, { unit: "statements", kind: "exact" });
      gate(t, `query.${name}.first.cpu_ms`, cost.cpuMs, { unit: "ms", kind: "budget", tolerance: 1, machine: true });
      gate(t, `query.${name}.first.peak_rss_mb`, cost.peakRssMb, { unit: "MB", kind: "budget", tolerance: 2 });
      limit(t, `query.${name}.first.worst_stall_ms`, cost.worstStallMs, 500, "ms", { machine: true });
    });
  }

  it("the same three queries again are answered without Postgres", async (t) => {
    const rounds = 25;
    const { cost } = await target.measure(async () => {
      for (let round = 0; round < rounds; round++) {
        for (const name of ["filter", "join", "aggregate"] as const) {
          const again = await syncShape(target, { sql: queries[name] }, QUERY);
          assert.equal(again.rows, expectedRows[name]);
        }
      }
    });
    gate(t, "query.repeat.statements", cost.statements, { unit: "statements", kind: "exact" });
    gate(t, "query.repeat.cpu_ms_per_round", cost.cpuMs / rounds, { unit: "ms", kind: "budget", tolerance: 1, machine: true, note: "all three queries read once from offset -1" });
  });

  it("1,000 inserted rows keep all three queries up to date without touching Postgres", async (t) => {
    const txs = 1_000;
    let id = ORDERS;
    const { cost } = await target.measure(async () => {
      // Every row matches the filter, joins a customer in region r1 and changes one group.
      for (let i = 0; i < txs; i++) {
        id++;
        await target.admin.query(`INSERT INTO "${orders}" VALUES (${id}, 1, 950, 'paid')`);
      }
      id++;
      await target.admin.query(`INSERT INTO "${orders}" VALUES (${id}, 1, 999, 'sentinel')`);
      await Promise.all([
        followUntil(target, { sql: queries.filter }, cursors.filter!, (m) => m?.value?.id !== undefined && String(m.value.id) === String(id), QUERY),
        followUntil(target, { sql: queries.join }, cursors.join!, (m) => m?.value?.id !== undefined && String(m.value.id) === String(id), QUERY),
        followUntil(target, { sql: queries.aggregate }, cursors.aggregate!, (m) => m?.value?.status === "sentinel", QUERY),
      ]);
    });
    gate(t, "query.live.statements", cost.statements, { unit: "statements", kind: "exact", note: "incremental maintenance must not go back to Postgres" });
    gate(t, "query.live.cpu_ms_per_1k_changes", (cost.cpuMs / txs) * 1000, { unit: "ms", kind: "budget", tolerance: 1.5, machine: true, note: "one inserted row, three live queries" });
    live = cost;
  });

  it(
    "keeping live queries up to date does not make other requests wait",
    knownGap("applying 1,000 changes to three live queries holds the event loop for 300 to 800 ms (#79)"),
    (t) => {
      assert.ok(live, "the live measurement did not run");
      limit(t, "query.live.worst_stall_ms", live.worstStallMs, 150, "ms", { machine: true });
    }
  );
});
