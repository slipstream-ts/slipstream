/**
 * One very large transaction: a backfill, a migration, a bulk delete.
 *
 * Postgres sends a transaction to a logical replication client only once it has
 * committed, all of it, and sends it again after a restart until the client confirms it.
 * So what the server does with a transaction of a million rows decides whether a small
 * machine survives a routine `UPDATE` on a big table: if it keeps every change in memory
 * until the commit arrives, memory grows with the transaction, and a transaction that does
 * not fit ends the process, on every restart, for good.
 *
 * The table here has one small shape. Most of the tests write rows that no shape wants,
 * which is the common case (a bulk write elsewhere in a table somebody syncs a slice of)
 * and the one where holding the transaction in memory buys nothing.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { openAdmin, request, sleep, TargetServer, uniqueTag } from "../security/harness.ts";
import { calibrate, flush, gate, knownGap, limit } from "./baseline.ts";
import { followShape, PerfTarget, syncShape, tableName, type LogCursor } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const BUFFERED = "the server keeps every change of a transaction in memory until its commit arrives, whether or not a shape wants the row (#98)";
const ONE_APPLY = "a transaction is applied to the store in one go, so a large one holds every other request until it is done (#98, and #79 for many small ones)";

/** Memory the process cannot give back by dropping file pages: heap, buffers, stacks. MiB. */
function anonMb(pid: number | undefined): number {
  if (!pid) return 0;
  try {
    const match = /RssAnon:\s+(\d+) kB/.exec(fs.readFileSync(`/proc/${pid}/status`, "utf8"));
    return match ? Number(match[1]) / 1024 : 0;
  } catch {
    return 0;
  }
}

describe("one very large transaction", { skip: !pgAvailable }, () => {
  let target: PerfTarget;
  const table = tableName("bigtx");
  const wanted = { table, where: "tenant = 7" };
  let cursor: LogCursor;
  let nextId = 1_000_000;
  let markers = 0;

  /**
   * Inserts `rows` rows in one transaction, then one more row the shape wants, and waits
   * until the shape's client has everything. Reports what that cost and the highest
   * anonymous memory seen on the way.
   */
  async function bulkInsert(rows: number, tenant: string, expected: number): Promise<{ cost: Awaited<ReturnType<PerfTarget["measure"]>>["cost"]; peakAnonMb: number }> {
    const from = nextId;
    nextId += rows;
    await target.settle();
    const before = anonMb(target.server.pid);
    let peak = before;
    let watching = true;
    const watcher = (async () => {
      while (watching) {
        peak = Math.max(peak, anonMb(target.server.pid));
        await sleep(10);
      }
    })();
    try {
      const { cost } = await target.measure(async () => {
        await target.admin.query(
          `INSERT INTO "${table}" SELECT g, ${tenant}, repeat('x', 150), g FROM generate_series(${from + 1}, ${from + rows}) g`
        );
        await target.admin.query(`INSERT INTO "${table}" VALUES (${-++markers}, 7, 'marker', 0)`);
        await followShape(target, wanted, cursor, expected + 1);
      });
      return { cost, peakAnonMb: peak - before };
    } finally {
      watching = false;
      await watcher;
    }
  }

  before(async () => {
    calibrate();
    target = await PerfTarget.start();
    await target.admin.query(
      `CREATE TABLE "${table}" (id bigint PRIMARY KEY, tenant int NOT NULL, val text, n int);
       INSERT INTO "${table}" SELECT g, g % 40, 'seed' || g, g FROM generate_series(1, 1000) g`
    );
    cursor = await syncShape(target, wanted);
    // Warm the path, so the first measured transaction does not pay for compilation.
    await bulkInsert(2_000, "99", 0);
  });

  after(async () => {
    await target?.stop();
    const admin = await openAdmin();
    await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
    await admin.close().catch(() => {});
    flush();
  });

  let unwanted: { cost: Awaited<ReturnType<PerfTarget["measure"]>>["cost"]; peakAnonMb: number } | undefined;

  it("300,000 rows that no shape wants are skipped cheaply and without Postgres", async (t) => {
    const rows = 300_000;
    unwanted = await bulkInsert(rows, "99", 0);
    gate(t, "large_tx.unwanted.statements", unwanted.cost.statements, { unit: "statements", kind: "exact", note: "Postgres statements while 300,000 rows that no shape wants pass through" });
    gate(t, "large_tx.unwanted.cpu_ms_per_1k_rows", (unwanted.cost.cpuMs / rows) * 1000, {
      unit: "ms",
      kind: "budget",
      tolerance: 1,
      machine: true,
      note: "server CPU per 1,000 rows of a transaction that no shape wants",
    });
    // Only the one wanted row and the new replication position belong on disk.
    limit(t, "large_tx.unwanted.disk_bytes", unwanted.cost.diskBytes, 1_000_000, "bytes");
    limit(t, "large_tx.unwanted.worst_stall_ms", unwanted.cost.worstStallMs, 500, "ms", { machine: true });
  });

  it("300,000 rows that no shape wants do not cost memory in proportion", knownGap(BUFFERED), (t) => {
    assert.ok(unwanted, "the transaction was not written");
    // The rows are about 50 MB in Postgres. Looking at each change once needs none of it kept.
    limit(t, "large_tx.unwanted.peak_anon_mb", unwanted.peakAnonMb, 48, "MiB");
  });

  let allWanted: { cost: Awaited<ReturnType<PerfTarget["measure"]>>["cost"]; peakAnonMb: number } | undefined;

  it("100,000 rows that a shape wants arrive, at a known cost", async (t) => {
    const rows = 100_000;
    allWanted = await bulkInsert(rows, "7", rows);
    gate(t, "large_tx.wanted.cpu_ms_per_1k_rows", (allWanted.cost.cpuMs / rows) * 1000, {
      unit: "ms",
      kind: "budget",
      tolerance: 1,
      machine: true,
      note: "server CPU per 1,000 rows of one transaction, every row wanted by one shape and delivered to one client",
    });
    gate(t, "large_tx.wanted.disk_bytes_per_row", allWanted.cost.diskBytes / rows, {
      unit: "bytes",
      kind: "budget",
      tolerance: 1,
      note: "growth of the storage directory per row of about 170 bytes (log entry plus the write-ahead file)",
    });
  });

  it("a large transaction that a shape wants does not make other requests wait", knownGap(ONE_APPLY), (t) => {
    assert.ok(allWanted, "the transaction was not written");
    limit(t, "large_tx.wanted.worst_stall_ms", allWanted.cost.worstStallMs, 150, "ms", { machine: true });
  });
});

describe("a transaction larger than the server's memory", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  const table = `perf_poison_${uniqueTag()}`;
  const streamId = uniqueTag();
  let server: TargetServer | undefined;

  before(async () => {
    admin = await openAdmin();
    await admin.query(
      `CREATE TABLE "${table}" (id bigint PRIMARY KEY, tenant int NOT NULL, val text, n int);
       INSERT INTO "${table}" SELECT g, g % 40, 'seed' || g, g FROM generate_series(1, 1000) g`
    );
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
    await admin.close().catch(() => {});
  });

  it(
    "does not end the server, and does not end it again after every restart",
    knownGap(`${BUFFERED.replace("(#98)", "")}: a transaction that does not fit ends the process, and Postgres sends it again after each restart (#98)`),
    async () => {
      // A small machine: 256 MiB of heap. The transaction is 1.5 million rows, about 250 MB
      // in Postgres, none of them wanted by the one shape.
      const options = { env: { SLIPSTREAM_INSECURE: "true" }, nodeArgs: ["--max-old-space-size=256"], streamId };
      server = await TargetServer.start(options);
      const shape = `/v1/shape?table=${table}&where=${encodeURIComponent("tenant = 7")}`;
      const first = await request(server.port, `${shape}&offset=-1`);
      assert.equal(first.status, 200);
      const handle = first.headers["electric-handle"];
      const offset = first.headers["electric-offset"];

      await admin.query(`INSERT INTO "${table}" SELECT g, 99, repeat('x', 150), g FROM generate_series(2000001, 3500000) g`);
      await admin.query(`INSERT INTO "${table}" VALUES (-1, 7, 'after the large transaction', 0)`);

      // The row written after the large transaction has to reach the client. Give the
      // server one restart: an operator's supervisor would do the same.
      const deaths: string[] = [];
      const deadline = Date.now() + 60_000;
      let delivered = false;
      while (!delivered && Date.now() < deadline) {
        if (!server.alive()) {
          const reason = /FATAL ERROR:[^\n]*/.exec(server.logs())?.[0] ?? "no reason logged";
          deaths.push(reason);
          assert.ok(
            deaths.length < 2,
            `the server ended ${deaths.length} times on the same transaction (${reason}); it comes back, answers requests for a few seconds with data that no longer advances, and ends again`
          );
          server = await TargetServer.start({ ...options, resume: server });
          continue;
        }
        const res = await request(server.port, `${shape}&handle=${handle}&offset=${offset}&live=true`, { timeoutMs: 3_000 }).catch(() => undefined);
        delivered = res?.status === 200 && res.body.includes("after the large transaction");
        if (!delivered) await sleep(100);
      }
      assert.ok(delivered, "a row committed after the large transaction did not reach the client within a minute");
      assert.equal(deaths.length, 0, `the server ended on the transaction: ${deaths[0]}`);
    }
  );
});
