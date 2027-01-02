/**
 * How costs grow. Each test runs the same workload at two sizes and gates the ratio of
 * the server's CPU time, so the result does not depend on how fast the machine is and
 * needs no stored baseline. A ratio near the size ratio means linear; a ratio near 1
 * means the cost does not depend on that size at all.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { flush, limit } from "./baseline.ts";
import { followShape, followUntil, PerfTarget, syncShape, tableName, type LogCursor } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

describe("how costs grow", { skip: !pgAvailable }, () => {
  let target: PerfTarget;
  const tables: string[] = [];

  before(async () => {
    target = await PerfTarget.start();
    const warm = await target.get("/v1/query", { offset: "-1", sql: "select 1 as x" });
    assert.equal(warm.status, 200, warm.body);
  });

  after(async () => {
    flush();
    if (tables.length) await target?.admin.query(`DROP TABLE IF EXISTS ${tables.map((t) => `"${t}"`).join(", ")} CASCADE`).catch(() => {});
    await target?.stop();
  });

  async function itemsTable(rows: number, tenants = 50): Promise<string> {
    const table = tableName("grow");
    tables.push(table);
    await target.admin.query(`
      CREATE TABLE "${table}" (id int PRIMARY KEY, tenant int NOT NULL, payload text NOT NULL);
      INSERT INTO "${table}"
        SELECT g, g % ${tenants}, md5(g::text) || md5((g + 1)::text) || md5((g + 2)::text)
        FROM generate_series(1, ${rows}) g;
    `);
    return table;
  }

  const synced = new Map<number, { table: string; cursor: LogCursor }>();

  it("first sync: 4x the rows costs at most 6x the CPU", async (t) => {
    const cpu: number[] = [];
    for (const rows of [10_000, 40_000]) {
      const table = await itemsTable(rows);
      const { result, cost } = await target.measure(() => syncShape(target, { table }), { watchHealth: false });
      assert.equal(result.rows, rows);
      synced.set(rows, { table, cursor: result });
      cpu.push(cost.cpuMs);
    }
    t.diagnostic(`cpu: ${cpu[0]} ms for 10,000 rows, ${cpu[1]} ms for 40,000 rows`);
    limit(t, "scaling.first_sync.cpu_ratio_4x_rows", cpu[1]! / cpu[0]!, 6, "x");
  });

  it("reading the newest 200 changes does not depend on how long the log is", async (t) => {
    const cpu: number[] = [];
    for (const rows of [10_000, 40_000]) {
      const { table, cursor } = synced.get(rows)!;
      const from = { ...cursor };
      const values = Array.from({ length: 200 }, (_, i) => `(${rows + 1 + i}, 0, 'tail')`).join(",");
      await target.admin.query(`INSERT INTO "${table}" VALUES ${values}`);
      await followShape(target, { table }, cursor, 200);
      const { cost } = await target.measure(
        async () => {
          for (let i = 0; i < 300; i++) {
            const res = await target.get("/v1/shape", { table, offset: from.offset, handle: from.handle });
            assert.equal(res.status, 200);
          }
        },
        { watchHealth: false }
      );
      cpu.push(cost.cpuMs);
    }
    t.diagnostic(`cpu for 300 catch-up reads: ${cpu[0]} ms after 10,000 rows, ${cpu[1]} ms after 40,000 rows`);
    limit(t, "scaling.catch_up.cpu_ratio_4x_log", cpu[1]! / cpu[0]!, 1.6, "x");
  });

  it("updating the same rows over and over does not grow the disk or a new client's first sync", async (t) => {
    // 200 rows, each updated 300 times: 60,000 changes to a data set that never gets bigger.
    // Log compaction has to keep up with that while the server is busy, or a small disk fills
    // and every new client downloads the whole history.
    const rows = 200;
    const rounds = 75;
    const table = tableName("churn");
    tables.push(table);
    await target.admin.query(`
      CREATE TABLE "${table}" (id int PRIMARY KEY, n int NOT NULL, payload text NOT NULL);
      INSERT INTO "${table}" SELECT g, 0, md5(g::text) || md5((g + 1)::text) FROM generate_series(1, ${rows}) g;
    `);
    const follower = await syncShape(target, { table });
    const disk: number[] = [];
    const cpu: number[] = [];
    let n = 0;
    for (let phase = 0; phase < 4; phase++) {
      const { cost } = await target.measure(
        async () => {
          for (let round = 0; round < rounds; round++) await target.admin.query(`UPDATE "${table}" SET n = ${++n}`);
          await followUntil(target, { table }, follower, (message) => Number(message?.value?.n) === n);
        },
        { watchHealth: false }
      );
      disk.push(cost.diskBytes);
      cpu.push(cost.cpuMs);
    }
    const fresh = await syncShape(target, { table });
    const changes = rows * rounds * 4;
    t.diagnostic(
      `disk growth per 15,000 changes: ${disk.map((bytes) => `${(bytes / 1e6).toFixed(1)} MB`).join(", ")}; ` +
        `a new client reads ${fresh.rows} messages (${Math.round(fresh.bytes / 1000)} kB) after ${changes} changes`
    );
    limit(t, "scaling.churn.disk_growth_later_vs_first", (disk[1]! + disk[2]! + disk[3]!) / disk[0]!, 1, "x");
    limit(t, "scaling.churn.cpu_ratio_last_vs_first", cpu[3]! / cpu[0]!, 2, "x");
    limit(t, "scaling.churn.first_sync_messages_per_change", fresh.rows / changes, 0.25, "x");
  });

  it("WAL ingest: 16x the shapes that do not match a change costs at most 2x the CPU", async (t) => {
    const table = await itemsTable(1_000, 200);
    let nextId = 100_000;
    const cursors: LogCursor[] = [];
    const shapes = async (from: number, to: number): Promise<void> => {
      for (let tenant = from; tenant < to; tenant++) cursors[tenant] = await syncShape(target, { table, where: `tenant = ${tenant}` });
    };
    // Each transaction inserts one row for each of tenants 0 to 9, whatever else is watching.
    const burst = async (): Promise<number> => {
      const txs = 400;
      const { cost } = await target.measure(
        async () => {
          for (let i = 0; i < txs; i++) {
            const values = Array.from({ length: 10 }, (_, tenant) => `(${nextId++}, ${tenant}, 'burst-${"x".repeat(80)}')`).join(",");
            await target.admin.query(`INSERT INTO "${table}" VALUES ${values}`);
          }
          await followShape(target, { table, where: "tenant = 0" }, cursors[0]!, txs);
        },
        { watchHealth: false }
      );
      return cost.cpuMs;
    };
    await shapes(0, 10);
    const few = await burst();
    await shapes(10, 160);
    const many = await burst();
    t.diagnostic(`cpu for 4,000 changes: ${few} ms with 10 shapes, ${many} ms with 160 shapes`);
    limit(t, "scaling.wal_ingest.cpu_ratio_16x_shapes", many / few, 2, "x");
  });

  it("live query upkeep: 16x the table costs at most 2x the CPU per change", async (t) => {
    const cpu: number[] = [];
    for (const rows of [2_000, 32_000]) {
      const orders = tableName("grow_orders");
      tables.push(orders);
      await target.admin.query(`
        CREATE TABLE "${orders}" (id int PRIMARY KEY, customer_id int NOT NULL, amount int NOT NULL, status text NOT NULL);
        INSERT INTO "${orders}"
          SELECT g, 1 + g % 500, g % 1000, (ARRAY['new','paid','shipped','done'])[1 + g % 4]
          FROM generate_series(1, ${rows}) g;
      `);
      const filter = `select id, amount from ${orders} where amount >= 900`;
      const aggregate = `select status, count(*) as n, sum(amount) as total from ${orders} group by status`;
      const filterCursor = await syncShape(target, { sql: filter }, "/v1/query");
      const aggregateCursor = await syncShape(target, { sql: aggregate }, "/v1/query");
      const txs = 600;
      let id = 1_000_000;
      const { cost } = await target.measure(
        async () => {
          for (let i = 0; i < txs; i++) await target.admin.query(`INSERT INTO "${orders}" VALUES (${++id}, 1, 950, 'paid')`);
          await target.admin.query(`INSERT INTO "${orders}" VALUES (${++id}, 1, 999, 'sentinel')`);
          await Promise.all([
            followUntil(target, { sql: filter }, filterCursor, (m) => m?.value?.id !== undefined && String(m.value.id) === String(id), "/v1/query"),
            followUntil(target, { sql: aggregate }, aggregateCursor, (m) => m?.value?.status === "sentinel", "/v1/query"),
          ]);
        },
        { watchHealth: false }
      );
      cpu.push(cost.cpuMs);
    }
    t.diagnostic(`cpu for 600 changes: ${cpu[0]} ms on 2,000 rows, ${cpu[1]} ms on 32,000 rows`);
    limit(t, "scaling.live_query.cpu_ratio_16x_table", cpu[1]! / cpu[0]!, 2, "x");
  });

  // Last in the file: it restarts the server.
  it("1,000 shapes on one table: the last costs what the first did, and a restart does not depend on their number", async (t) => {
    // One shape per user is the common way to use a sync engine, so the number of shapes is
    // the size that grows fastest in production. Creating one must not get slower as they
    // pile up, each must stay small in memory, and a restart must not touch Postgres once
    // per shape or make clients start over.
    const shapes = 1_000;
    const table = tableName("many");
    tables.push(table);
    await target.admin.query(`
      CREATE TABLE "${table}" (id int PRIMARY KEY, tenant int NOT NULL, v text);
      INSERT INTO "${table}" SELECT g, g % ${shapes}, md5(g::text) FROM generate_series(1, ${shapes * 10}) g;
    `);
    const cursors: LogCursor[] = [await syncShape(target, { table, where: "tenant = 0" })];
    const cpuPerShape: number[] = [];
    let rssMb = 0;
    for (const upTo of [250, 500, 1_000]) {
      const from = cursors.length;
      const { cost } = await target.measure(
        async () => {
          for (let k = from; k < upTo; k++) cursors.push(await syncShape(target, { table, where: `tenant = ${k}` }));
        },
        { watchHealth: false }
      );
      cpuPerShape.push(cost.cpuMs / (upTo - from));
      rssMb += cost.rssMb;
    }
    t.diagnostic(`cpu per shape: ${cpuPerShape.map((ms) => ms.toFixed(2)).join(", ")} ms (first 250, next 250, last 500)`);
    limit(t, "scaling.many_shapes.cpu_ratio_last_vs_first", cpuPerShape[2]! / cpuPerShape[0]!, 1.5, "x");
    limit(t, "scaling.many_shapes.rss_kb_per_shape", (rssMb * 1024) / shapes, 250, "kB");

    const statementsBefore = target.proxy.counts().statements;
    const { startMs } = await target.restart("SIGKILL");
    const statements = target.proxy.counts().statements - statementsBefore;
    // A client of an early, a middle and a late shape picks up where it was: no 409.
    for (const k of [1, 499, 999]) {
      const cursor = cursors[k]!;
      const res = await target.get("/v1/shape", { table, where: `tenant = ${k}`, offset: cursor.offset, handle: cursor.handle });
      assert.equal(res.status, 200, `shape ${k} after the restart: ${res.status} ${res.body.slice(0, 200)}`);
    }
    t.diagnostic(`restart with ${shapes} shapes: healthy after ${Math.round(startMs)} ms, ${statements} Postgres statements`);
    limit(t, "scaling.many_shapes.restart_statements", statements, 15, "statements");
    limit(t, "scaling.many_shapes.restart_ms", startMs, 3_000, "ms");
  });
});
