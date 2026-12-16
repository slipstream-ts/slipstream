/**
 * How many connections the server holds to Postgres.
 *
 * Connections are the scarcest thing a small Postgres has: 100 by default, 25 on some
 * managed plans, shared with the application the database belongs to. A sync server that
 * opens one per waiting client, or one per new shape, takes the application down the
 * first time a few hundred browser tabs open at once. So a flood of new work has to queue
 * inside the server, on a handful of connections, and every client still has to get an
 * answer or be told when to come back.
 *
 * The count is taken by the proxy between the server and Postgres, so it is exactly the
 * server's own connections, replication included.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { openAdmin, sleep } from "../security/harness.ts";
import { calibrate, flush, knownGap, limit } from "./baseline.ts";
import { BURST_GAP, PerfTarget, tableName, TOO_MANY_AT_ONCE } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

/** The most connections the server may hold, whatever is asked of it. Measured: 6 or 7. */
const MOST = 12;
const CLIENTS = 300;

describe("connections to Postgres under a flood of new work", { skip: !pgAvailable }, () => {
  let target: PerfTarget;
  const table = tableName("conns");
  /** Most connections seen open during any flood. */
  let highest = 0;
  let shapesRefusedForGood: number | undefined;

  function peak(): number {
    const seen = target.proxy.takePeakOpen();
    highest = Math.max(highest, seen);
    return seen;
  }

  /**
   * Sends one request per client at once. A client told to come back (503 with
   * Retry-After) waits that long and asks again. Returns the answers that were neither.
   *
   * A 400 that names the limit on snapshots in flight is counted on its own
   * (`refusedForGood`) and asked again after a second, so that the measures after it are
   * of the same work: a real client stops on a 400 (#163).
   */
  async function flood(pathFor: (i: number) => [string, Record<string, string>]): Promise<{ unexpected: string[]; turnedAway: number; refusedForGood: number; ms: number }> {
    const unexpected: string[] = [];
    let turnedAway = 0;
    let refusedForGood = 0;
    const started = performance.now();
    await Promise.all(
      Array.from({ length: CLIENTS }, async (_, i) => {
        const [path, params] = pathFor(i);
        let refused = false;
        for (const deadline = Date.now() + 60_000; ; ) {
          const res = await target.get(path, params, 60_000);
          if (res.status === 200) return;
          if (res.status === 400 && TOO_MANY_AT_ONCE.test(res.body) && Date.now() < deadline) {
            if (!refused) refusedForGood++;
            refused = true;
            await sleep(1_000);
            continue;
          }
          const wait = Number(res.headers["retry-after"]);
          if (res.status !== 503 || !Number.isFinite(wait) || Date.now() > deadline) {
            unexpected.push(`${res.status} ${res.body.slice(0, 160)}`);
            return;
          }
          turnedAway++;
          await sleep(wait * 1000);
        }
      })
    );
    return { unexpected, turnedAway, refusedForGood, ms: performance.now() - started };
  }

  before(async () => {
    calibrate();
    target = await PerfTarget.start();
    await target.admin.query(
      `CREATE TABLE "${table}" (id bigint PRIMARY KEY, tenant int NOT NULL, val text);
       INSERT INTO "${table}" SELECT g, g % ${CLIENTS}, repeat('x', 100) FROM generate_series(1, 30000) g`
    );
    // One shape, so the table is being replicated before the floods start.
    assert.equal((await target.get("/v1/shape", { table, where: "tenant = -1", offset: "-1" })).status, 200);
    await target.settle();
    target.proxy.takePeakOpen();
  });

  after(async () => {
    await target?.stop();
    const admin = await openAdmin();
    await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
    await admin.close().catch(() => {});
    flush();
  });

  it(`${CLIENTS} new shapes at once are built on a handful of connections`, async (t) => {
    const result = await flood((i) => ["/v1/shape", { table, where: `tenant = ${i}`, offset: "-1" }]);
    assert.deepEqual(result.unexpected.slice(0, 3), [], `${result.unexpected.length} of ${CLIENTS} clients got neither their data nor a time to retry`);
    limit(t, "pg_connections.new_shapes.peak_open", peak(), MOST, "connections");
    limit(t, "pg_connections.new_shapes.ms_until_all_served", result.ms, 30_000, "ms", { machine: true });
    shapesRefusedForGood = result.refusedForGood;
  });

  it(`none of those ${CLIENTS} clients is answered with an error it will not retry`, knownGap(BURST_GAP), () => {
    assert.equal(shapesRefusedForGood, 0, `${shapesRefusedForGood} of ${CLIENTS} clients got a 400 for a valid new shape`);
  });

  it(`${CLIENTS} new live queries at once are built on a handful of connections`, async (t) => {
    const result = await flood((i) => ["/v1/query", { sql: `SELECT id, val FROM "${table}" WHERE tenant = ${i}`, offset: "-1" }]);
    assert.deepEqual(result.unexpected.slice(0, 3), [], `${result.unexpected.length} of ${CLIENTS} clients got neither their answer nor a time to retry`);
    t.diagnostic(`${result.turnedAway} answers were "retry in a second"`);
    limit(t, "pg_connections.new_live_queries.peak_open", peak(), MOST, "connections");
    limit(t, "pg_connections.new_live_queries.ms_until_all_served", result.ms, 30_000, "ms", { machine: true });
  });

  it(`${CLIENTS} waiting clients hold no connection each`, async (t) => {
    // Every shape from the first test now has a client parked on a long-poll.
    const offsets = await Promise.all(
      Array.from({ length: CLIENTS }, async (_, i) => {
        const res = await target.get("/v1/shape", { table, where: `tenant = ${i}`, offset: "-1" });
        return { i, handle: res.headers["electric-handle"]!, offset: res.headers["electric-offset"]! };
      })
    );
    target.proxy.takePeakOpen();
    const parked = offsets.map(({ i, handle, offset }) => target.get("/v1/shape", { table, where: `tenant = ${i}`, handle, offset, live: "true" }, 30_000));
    await sleep(1_000);
    limit(t, "pg_connections.waiting_clients.open", target.proxy.open(), MOST, "connections");
    // One write for every client: all of them are answered, still without more connections.
    await target.admin.query(`UPDATE "${table}" SET val = 'changed' WHERE id <= ${CLIENTS}`);
    const answers = await Promise.all(parked);
    assert.deepEqual([...new Set(answers.map((a) => a.status))], [200]);
    limit(t, "pg_connections.waiting_clients.peak_open", peak(), MOST, "connections");
  });

  it("no connection is left behind when the work is done", async (t) => {
    await target.settle();
    await sleep(500);
    const open = target.proxy.open();
    limit(t, "pg_connections.idle_after_flood.open", open, MOST, "connections");
    assert.ok(open <= highest, `${open} connections are open after the floods, more than the ${highest} that were open during them`);
  });
});
