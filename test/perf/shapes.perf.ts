/**
 * What the shape path costs: first sync, repeat sync, many shapes, WAL ingest, live fan-out.
 *
 * Counts (statements sent to Postgres) are exact and gate hard. CPU, memory and disk
 * are compared with the stored baseline with a tolerance. See README.md.
 */

import assert from "node:assert/strict";
import net from "node:net";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { sleep } from "../security/harness.ts";
import { calibrate, flush, gate, knownGap, limit, overBudget } from "./baseline.ts";
import { followShape, PerfTarget, syncShape, tableName, type Cost, type ShapeCursor } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const ROWS = 20_000;
const TENANTS = 50;
/** Longest another request may wait while a workload runs (reference-machine ms). */
const STALL_LIMIT_MS = 500;
/** Where the known stalls should end up once ingest and snapshots yield. */
const STALL_TARGET_MS = 150;

describe("shape path costs", { skip: !pgAvailable }, () => {
  let target: PerfTarget;
  const table = tableName("items");
  let nextId = ROWS + 1;
  let all: ShapeCursor;
  let firstSync: Cost | undefined;
  let ingest: Cost | undefined;

  before(async () => {
    calibrate();
    target = await PerfTarget.start();
    await target.admin.query(`
      CREATE TABLE "${table}" (id int PRIMARY KEY, tenant int NOT NULL, payload text NOT NULL);
      INSERT INTO "${table}"
        SELECT g, g % ${TENANTS}, md5(g::text) || md5((g + 1)::text) || md5((g + 2)::text)
        FROM generate_series(1, ${ROWS}) g;
    `);
  });

  after(async () => {
    flush();
    await target?.admin.query(`DROP TABLE IF EXISTS "${table}" CASCADE`).catch(() => {});
    await target?.stop();
  });

  /** Commits `txs` transactions of `rowsPerTx` inserts each. */
  async function write(txs: number, rowsPerTx: number): Promise<void> {
    for (let i = 0; i < txs; i++) {
      const values: string[] = [];
      for (let r = 0; r < rowsPerTx; r++) {
        const id = nextId++;
        values.push(`(${id}, ${id % TENANTS}, 'live-${id}-${"x".repeat(80)}')`);
      }
      await target.admin.query(`INSERT INTO "${table}" VALUES ${values.join(",")}`);
    }
  }

  it(`first sync of a ${ROWS.toLocaleString("en-US")}-row table`, async (t) => {
    const { result, cost } = await target.measure(() => syncShape(target, { table }));
    all = result;
    firstSync = cost;
    assert.equal(all.rows, ROWS);
    gate(t, "shape.first_sync.statements", cost.statements, { unit: "statements", kind: "exact", note: "Postgres statements to create one shape and snapshot it" });
    gate(t, "shape.first_sync.cpu_ms_per_1k_rows", (cost.cpuMs / ROWS) * 1000, { unit: "ms", kind: "budget", tolerance: 1, machine: true });
    gate(t, "shape.first_sync.response_bytes_per_row", all.bytes / ROWS, { unit: "bytes", kind: "budget", tolerance: 0.05 });
    gate(t, "shape.first_sync.disk_bytes_per_row", cost.diskBytes / ROWS, { unit: "bytes", kind: "budget", tolerance: 0.15 });
    gate(t, "shape.first_sync.peak_rss_mb", cost.peakRssMb, { unit: "MB", kind: "budget", tolerance: 0.6 });
  });

  it(
    "a first sync does not make other requests wait",
    knownGap("a 20,000-row first sync holds the event loop for 150 to 300 ms: snapshot handling (#79) and the synchronous read of the first chunk (#85)"),
    (t) => {
      assert.ok(firstSync, "the first-sync measurement did not run");
      limit(t, "shape.first_sync.worst_stall_ms", firstSync.worstStallMs, STALL_TARGET_MS, "ms", { machine: true });
    }
  );

  it("second sync of the same shape is served from the log, without Postgres", async (t) => {
    const rounds = 5;
    const { cost } = await target.measure(async () => {
      for (let round = 0; round < rounds; round++) {
        const again = await syncShape(target, { table });
        assert.equal(again.rows, ROWS);
      }
    });
    gate(t, "shape.repeat_sync.statements", cost.statements, { unit: "statements", kind: "exact" });
    gate(t, "shape.repeat_sync.cpu_ms_per_1k_rows", (cost.cpuMs / (ROWS * rounds)) * 1000, { unit: "ms", kind: "budget", tolerance: 1, machine: true });
    limit(t, "shape.repeat_sync.worst_stall_ms", cost.worstStallMs, STALL_LIMIT_MS, "ms", { machine: true });
  });

  it(`${TENANTS} filtered shapes on the same table`, async (t) => {
    const { cost } = await target.measure(async () => {
      for (let tenant = 0; tenant < TENANTS; tenant++) {
        const cursor = await syncShape(target, { table, where: `tenant = ${tenant}` });
        assert.equal(cursor.rows, ROWS / TENANTS);
      }
    });
    gate(t, "shape.filtered.statements_per_shape", cost.statements / TENANTS, { unit: "statements", kind: "exact", note: "a second shape on a known table must not repeat publication setup" });
    gate(t, "shape.filtered.cpu_ms_per_shape", cost.cpuMs / TENANTS, { unit: "ms", kind: "budget", tolerance: 1, machine: true });
    // Resident memory after 50 small shapes moves by several megabytes with garbage-collection
    // timing alone (172 kB a shape on one machine, 414 kB on another, same code), so this is a
    // fixed ceiling that catches a shape costing megabytes, not a baseline.
    // Last check of this test: with a gap, the checks after it would not run.
    limit(t, "shape.filtered.rss_kb_per_shape", (cost.rssMb * 1024) / TENANTS, 1000, "kB", {
      gap: "since the single-engine rewrite a filtered shape takes two to three times the memory: 487 to 1,001 kB in three runs, where it was 170 to 480 (#173)",
    });
  });

  it(`2,000 transactions of 5 rows flow to ${TENANTS + 1} shapes without touching Postgres`, async (t) => {
    const txs = 2_000;
    const rowsPerTx = 5;
    const { cost } = await target.measure(async () => {
      const writer = write(txs, rowsPerTx);
      await followShape(target, { table }, all, txs * rowsPerTx);
      await writer;
    });
    ingest = cost;
    gate(t, "wal.ingest.statements", cost.statements, { unit: "statements", kind: "exact", note: "changes arrive on the replication stream; ingest must not query" });
    gate(t, "wal.ingest.cpu_ms_per_1k_changes", (cost.cpuMs / (txs * rowsPerTx)) * 1000, { unit: "ms", kind: "budget", tolerance: 1, machine: true });
    gate(t, "wal.ingest.disk_bytes_per_change", cost.diskBytes / (txs * rowsPerTx), { unit: "bytes", kind: "budget", tolerance: 0.3, note: "each change is stored for the unfiltered shape and for one tenant shape" });
  });

  it(
    "a burst of writes does not make other requests wait",
    knownGap("WAL ingest does not yield to the event loop: 2,000 small transactions across 51 shapes block every request for about a second (#79)"),
    (t) => {
      assert.ok(ingest, "the ingest measurement did not run");
      limit(t, "wal.ingest.worst_stall_ms", ingest.worstStallMs, STALL_TARGET_MS, "ms", { machine: true });
    }
  );

  it("200 live clients each receive every change", async (t) => {
    const clients = 200;
    // 30,000 deliveries: about half a second of server CPU, enough to measure in 10 ms ticks.
    const txs = 150;
    const perThousand = (c: Cost): number => (c.cpuMs / (clients * txs)) * 1000;
    // Up to three rounds, the cheapest one counts. On a busy runner the 200 readers of this
    // process are starved, each long-poll then carries fewer changes, and the server spends
    // up to twice the CPU for the same deliveries (seen twice in CI at 23.8 and 24.9 ms against
    // 12 to 16 in the runs around them, with no change to the server). A real regression is
    // over the budget in every round.
    let cost: Cost | undefined;
    for (let round = 1; round <= 3; round++) {
      const cursors: ShapeCursor[] = Array.from({ length: clients }, () => ({ ...all }));
      const measured = await target.measure(async () => {
        const followers = cursors.map((cursor) => followShape(target, { table }, cursor, txs));
        await sleep(300);
        await write(txs, 1);
        await Promise.all(followers);
      });
      all.offset = cursors[0]!.offset;
      all.rows = cursors[0]!.rows;
      if (!cost || perThousand(measured.cost) < perThousand(cost)) cost = measured.cost;
      if (!overBudget("live.fanout.cpu_ms_per_1k_deliveries", perThousand(cost), 1)) break;
      t.diagnostic(`round ${round}: ${perThousand(measured.cost).toFixed(1)} ms of CPU per 1,000 deliveries on this machine, over the budget${round < 3 ? "; measuring again" : ""}`);
    }
    assert.ok(cost);
    gate(t, "live.fanout.statements", cost.statements, { unit: "statements", kind: "exact" });
    gate(t, "live.fanout.cpu_ms_per_1k_deliveries", perThousand(cost), { unit: "ms", kind: "budget", tolerance: 1, machine: true });
    limit(t, "live.fanout.worst_stall_ms", cost.worstStallMs, STALL_LIMIT_MS, "ms", { machine: true });
  });

  it("1,000 parked long-polls cost little memory and no CPU", async (t) => {
    const clients = 1_000;
    const sockets: net.Socket[] = [];
    const query = new URLSearchParams({ table, offset: all.offset, handle: all.handle, live: "true" }).toString();
    const { cost } = await target.measure(async () => {
      await Promise.all(
        Array.from({ length: clients }, () =>
          new Promise<void>((resolve, reject) => {
            const sock = net.createConnection({ host: "127.0.0.1", port: target.port }, () => {
              sock.write(`GET /v1/shape?${query} HTTP/1.1\r\nHost: perf\r\n\r\n`, () => resolve());
            });
            sock.on("error", reject);
            sockets.push(sock);
          })
        )
      );
      await sleep(500);
    });
    // Five one-second windows, and the median of them: work left over from accepting 1,000
    // connections (garbage collection, a SQLite checkpoint) lands in one or two windows, while
    // a cost per parked client, such as a timer each, shows in every one.
    const windows: number[] = [];
    let parkedStatements = 0;
    for (let i = 0; i < 5; i++) {
      const { cost: parked } = await target.measure(() => sleep(1_000), { watchHealth: false, settle: false });
      windows.push(parked.cpuMs);
      parkedStatements += parked.statements;
    }
    windows.sort((a, b) => a - b);
    for (const sock of sockets) sock.destroy();
    limit(t, "live.parked.rss_kb_per_client", (cost.rssMb * 1024) / clients, 50, "kB");
    gate(t, "live.parked.statements", cost.statements + parkedStatements, { unit: "statements", kind: "exact" });
    limit(t, "live.parked.cpu_ms_per_second_idle", windows[2]!, 50, "ms", { machine: true, recheck: true });
  });

  it("an idle server asks Postgres for nothing but its periodic look at the catalog", async (t) => {
    // The server looks at its tables and its publication every few seconds, to notice what
    // Postgres does not announce (a dropped table, a changed publication). That costs the
    // customer's database two statements a look, whatever the number of shapes; nothing
    // else may run while nothing happens, and the look must not become more frequent.
    const seconds = 12;
    const { cost } = await target.measure(() => sleep(seconds * 1000), { watchHealth: false });
    t.diagnostic(`${cost.catalogChecks} catalog statements and ${cost.statements} others in ${seconds} s with ${TENANTS + 1} shapes`);
    gate(t, "idle.statements", cost.statements, { unit: "statements", kind: "exact", note: `in ${seconds} s with ${TENANTS + 1} shapes and no client` });
    limit(t, "idle.catalog_statements_per_minute", (cost.catalogChecks * 60) / seconds, 40, "statements");
  });
});
