/**
 * What the live SQL path (`/v1/query`) costs: first answer for a filter, a join and an
 * aggregate, a repeat of each, and keeping all three up to date while rows change.
 */

import assert from "node:assert/strict";
import http from "node:http";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { sleep } from "../security/harness.ts";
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

/**
 * A client following one live query: reads it from the start, then long-polls, and starts
 * over when the server answers 409 must-refetch.
 */
class QueryFollower {
  refetches = 0;
  /** True once the first answer is complete and the client is long-polling. */
  live = false;
  /** Rows received while long-polling. */
  delivered = 0;
  private stopped = false;
  private readonly done: Promise<void>;

  constructor(port: number, agent: http.Agent, sql: string) {
    this.done = this.run(port, agent, sql);
  }

  private get(port: number, agent: http.Agent, params: Record<string, string>): Promise<{ status: number; headers: http.IncomingHttpHeaders; body: string }> {
    return new Promise((resolve) => {
      const failed = () => resolve({ status: 0, headers: {}, body: "" });
      const req = http.get({ host: "127.0.0.1", port, path: `${QUERY}?${new URLSearchParams(params)}`, agent }, (res) => {
        const chunks: Buffer[] = [];
        res.on("data", (chunk: Buffer) => chunks.push(chunk));
        res.on("end", () => resolve({ status: res.statusCode ?? 0, headers: res.headers, body: Buffer.concat(chunks).toString() }));
        res.on("error", failed);
      });
      req.on("error", failed);
    });
  }

  private async run(port: number, agent: http.Agent, sql: string): Promise<void> {
    let handle = "";
    let offset = "-1";
    let cursor = "";
    while (!this.stopped) {
      const res = await this.get(port, agent, {
        sql,
        offset,
        ...(handle ? { handle } : {}),
        ...(this.live ? { live: "true", ...(cursor ? { cursor } : {}) } : {}),
      });
      if (res.status === 409) {
        this.refetches++;
        handle = "";
        offset = "-1";
        cursor = "";
        this.live = false;
        continue;
      }
      if (res.status !== 200 && res.status !== 204) {
        // 503 with Retry-After is how the server asks a client to come back later.
        await sleep(200);
        continue;
      }
      handle = String(res.headers["electric-handle"] ?? handle);
      offset = String(res.headers["electric-offset"] ?? offset);
      cursor = String(res.headers["electric-cursor"] ?? cursor);
      if (this.live && res.status === 200 && res.body.includes('"value"')) this.delivered++;
      if ("electric-up-to-date" in res.headers) this.live = true;
    }
  }

  async stop(): Promise<void> {
    this.stopped = true;
    await Promise.race([this.done, sleep(2_000)]);
  }
}

describe("many live queries at once", { skip: !pgAvailable }, () => {
  // The server is told to keep at most 512 live queries. 450 clients fit; 150 more do not.
  const RESIDENTS = 450;
  const NEWCOMERS = 150;
  let target: PerfTarget;
  const table = tableName("lqmany");
  const agent = new http.Agent({ keepAlive: true, maxSockets: Infinity });
  const followers: QueryFollower[] = [];
  const sqlFor = (k: number) => `select id, v from ${table} where tenant = ${k}`;

  before(async () => {
    target = await PerfTarget.start({ SLIPSTREAM_INSECURE: "true", SLIPSTREAM_LIVE_MAX_QUERIES: "512" });
    await target.admin.query(`
      CREATE TABLE "${table}" (id int PRIMARY KEY, tenant int NOT NULL, v text);
      INSERT INTO "${table}" SELECT g, g % ${RESIDENTS + NEWCOMERS}, md5(g::text) FROM generate_series(1, ${(RESIDENTS + NEWCOMERS) * 5}) g;
    `);
  });

  after(async () => {
    flush();
    await Promise.all(followers.map((follower) => follower.stop()));
    agent.destroy();
    await target?.admin.query(`DROP TABLE IF EXISTS "${table}" CASCADE`).catch(() => {});
    await target?.stop();
  });

  it(
    "a live query that a client is following is not taken away to make room for another",
    async (t) => {
      for (let k = 0; k < RESIDENTS; k++) followers.push(new QueryFollower(target.port, agent, sqlFor(k)));
      const deadline = Date.now() + 60_000;
      while (followers.some((follower) => !follower.live)) {
        assert.ok(Date.now() < deadline, "the first 450 live queries were not all answered within 60 s");
        await sleep(100);
      }
      const residents = followers.slice();
      assert.equal(residents.reduce((sum, follower) => sum + follower.refetches, 0), 0, "a client was told to refetch before the limit was reached");

      // 150 more clients arrive, each with a query of its own. They may be served or asked
      // to come back later; the 450 that are already following must not notice.
      for (let k = RESIDENTS; k < RESIDENTS + NEWCOMERS; k++) followers.push(new QueryFollower(target.port, agent, sqlFor(k)));
      // The newcomers that find a place are answered first (a snapshot each); a slow machine
      // takes a while over that. The measurement starts once Postgres has been left alone for
      // two seconds. A server that never leaves it alone is measured after 30 s all the same.
      await sleep(3_000);
      for (let seen = target.proxy.counts().statements, quietSince = Date.now(), until = Date.now() + 30_000; Date.now() < until && Date.now() - quietSince < 2_000; ) {
        await sleep(100);
        const now = target.proxy.counts().statements;
        if (now !== seen) [seen, quietSince] = [now, Date.now()];
      }
      const admitted = followers.slice(RESIDENTS).filter((follower) => follower.live).length;
      const statementsBefore = target.proxy.counts().statements;
      const seconds = 6;
      let writes = 0;
      for (const until = Date.now() + seconds * 1000; Date.now() < until; ) {
        // Each write changes rows of ten of the first 450 queries.
        await target.admin.query(`UPDATE "${table}" SET v = 'w${++writes}' WHERE tenant < ${RESIDENTS} AND tenant % 45 = ${writes % 45}`);
        await sleep(100);
      }
      await sleep(500);
      const refetches = residents.reduce((sum, follower) => sum + follower.refetches, 0);
      const delivered = residents.reduce((sum, follower) => sum + follower.delivered, 0);
      const statementsPerSecond = (target.proxy.counts().statements - statementsBefore) / seconds;
      t.diagnostic(`${admitted} of the ${NEWCOMERS} newcomers found a place`);
      t.diagnostic(`${writes} writes to ten queries each: ${delivered} deliveries, ${refetches} refetches among the first ${RESIDENTS} clients, ${statementsPerSecond.toFixed(0)} Postgres statements a second`);
      limit(t, "query.many.resident_refetches", refetches, 0, "refetches");
      // Keeping live queries current costs Postgres nothing. The clients over the limit take
      // turns at the few free places, a new snapshot of seven statements each time; that has
      // to stay a trickle.
      limit(t, "query.many.statements_per_second", statementsPerSecond, 20, "statements");
      assert.ok(delivered >= writes * 10 * 0.9, `only ${delivered} of ${writes * 10} changes reached the client following that query`);
    }
  );
});
