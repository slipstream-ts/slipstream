import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  BenchFollower,
  LatencyTracker,
  evaluateStepSlo,
  runOpenLoop,
  slopePerMin,
} from "../bench/eval-lib.ts";
import { capacitySteps, evidenceFailures } from "../bench/capacity.ts";
import type { LoadReport } from "../bench/load.ts";
import { runCdnCollapseEval } from "../bench/edge-evals.ts";
import { startElectricServer } from "../src/http/server.ts";
import type { RelationInfo } from "../src/types.ts";

const itemsRel: RelationInfo = {
  oid: 99101,
  schema: "public",
  table: "eval_items",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "val", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

describe("Performance Edge Eval Library (eval-lib & edge-evals)", () => {
  it("schedules open-loop arrivals without Coordinated Omission when one worker stalls", async () => {
    const start = Date.now();
    const res = await runOpenLoop({
      ratePerSec: 100,
      durationMs: 250,
      concurrency: 4,
      task: async (seq) => {
        // Stall job #1 for 120ms; other workers must keep draining scheduled jobs on clock
        if (seq === 1) await new Promise((r) => setTimeout(r, 120));
      },
    });
    const elapsed = Date.now() - start;
    assert.ok(elapsed < 1000);
    assert.ok(res.scheduled >= 18, `expected >= 18 scheduled arrivals, got ${res.scheduled}`);
    assert.equal(res.completed, res.scheduled);
    assert.equal(res.errors, 0);
    assert.ok(res.taskLatency.max >= 100, `expected max latency >= 100ms, got ${res.taskLatency.max}`);
  });

  it("keeps progress latency separate from the full-run reservoir", () => {
    const lt = new LatencyTracker(2, 3);
    for (const ms of [1000, 900, 800, 700, 1, 2, 3]) lt.record(ms);
    assert.equal(lt.recentPercentile(99), 3);
    assert.equal(lt.recentPercentile(50), 2);
    assert.equal(lt.summarize().max, 1000);
    assert.equal(lt.summarize().samples, 7);
  });

  it("computes exact latency percentiles, linear slopes, and SLO saturation failures", () => {
    const lt = new LatencyTracker(1000);
    for (let i = 1; i <= 100; i++) lt.record(i);
    const s = lt.summarize();
    assert.equal(s.p50, 50);
    assert.equal(s.p95, 95);
    assert.equal(s.p99, 99);
    assert.equal(s.max, 100);
    assert.equal(s.samples, 100);

    // Growing WAL lag slope: +2 MB every 10s = +12 MB/min
    const slope = slopePerMin([
      { t: 0, v: 0 },
      { t: 10_000, v: 2 },
      { t: 20_000, v: 4 },
      { t: 30_000, v: 6 },
    ]);
    assert.ok(Math.abs(slope - 12) < 0.01, `expected slope ~12 MB/min, got ${slope}`);

    const failures = evaluateStepSlo(
      {
        targetRateTxPerSec: 200,
        achievedTxPerSec: 195,
        writeErrors: 0,
        syncP99Ms: 650,
        latencySamples: 1000,
        converged: true,
        notConvergedClients: 0,
        anomalies: { duplicateInserts: 0, orphanChanges: 0, mustRefetch: 1 },
        walLagPeakMb: 70,
        walLagGrowthMbPerMin: 12,
        rssPeakMb: 450,
        durationS: 30,
      },
      {
        maxP99Ms: 500,
        maxWalLagMb: 64,
        maxWalLagGrowthMbPerMin: 5,
        maxRssMb: 420,
      }
    );
    assert.ok(failures.some((f) => f.includes("sync p99")));
    assert.ok(failures.some((f) => f.includes("protocol anomalies")));
    assert.ok(failures.some((f) => f.includes("WAL lag peak")));
    assert.ok(failures.some((f) => f.includes("WAL lag growing")));
    assert.ok(failures.some((f) => f.includes("peak RSS")));
  });

  it("keeps each weekly ramp as the prefix of the corresponding manual probe", () => {
    for (const memory of [256, 512] as const) {
      for (const axis of ["clients", "write"] as const) {
        const weekly = capacitySteps(axis, memory, false);
        const probe = capacitySteps(axis, memory, true);
        assert.ok(probe.length > weekly.length);
        assert.deepEqual(probe.slice(0, weekly.length), weekly);
      }
    }
  });

  it("requires sampled SSE connections, active WAL coverage and clean transport for capacity", () => {
    const load = {
      config: { clients: 100, durationS: 30 },
      timeline: Array.from({ length: 29 }, (_, i) => ({
        t: (i + 1) * 1000, activeSse: 100, slotActive: true, walLagMb: 0,
      })),
      results: {
        anomalies: { networkErrors: 0, httpErrors: {} },
        notConvergedClients: 0,
        walLagMb: { growthMbPerMinSecondHalf: 0 },
      },
    } as LoadReport;
    assert.deepEqual(evidenceFailures(load), []);
    load.timeline[5]!.activeSse--;
    load.timeline[7]!.slotActive = false;
    load.results.anomalies.httpErrors[503] = 1;
    assert.deepEqual(evidenceFailures(load), [
      "network or HTTP errors", "incomplete WAL sampling", "missing SSE streams",
    ]);
    load.timeline = [];
    load.results.anomalies.httpErrors = {};
    assert.deepEqual(evidenceFailures(load), ["incomplete WAL sampling"]);
  });

  it("BenchFollower syncs live mutations across h1 long-poll and sse and forwards electric-cursor", async () => {
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      livePollTimeoutMs: 400,
      sseHeartbeatIntervalMs: 200,
      snapshotProvider: {
        async queryTableSnapshot() {
          return {
            relation: itemsRel,
            lsn: 10n,
            rows: [
              { id: "1", val: "seed-1" },
              { id: "2", val: "seed-2" },
            ],
          };
        },
      },
    });

    const fH1 = new BenchFollower(server.url, "eval_items", {}, { transport: "h1" }).start();
    const fSse = new BenchFollower(server.url, "eval_items", {}, { transport: "sse" }).start();

    try {
      const deadline = Date.now() + 5000;
      while (fH1.firstUpToDateAt === 0 || !fSse.sseConnected) {
        if (Date.now() > deadline) throw new Error("initial sync timeout");
        await new Promise((r) => setTimeout(r, 20));
      }

      assert.equal(fH1.rows.size, 2);
      assert.equal(fSse.rows.size, 2);

      // Push live WAL insert + update
      server.shapeManager.applyTransaction({
        xid: 200,
        lsn: 20n,
        commitTimestampUs: 2000n,
        changes: [
          { kind: "insert", relation: itemsRel, newRow: { id: "3", val: "live-3" } },
          {
            kind: "update",
            relation: itemsRel,
            oldRow: { id: "1", val: "seed-1" },
            keyRow: null,
            newRow: { id: "1", val: "updated-1" },
            unchangedToastColumns: new Set(),
          },
        ],
      });

      const liveDeadline = Date.now() + 5000;
      while (fH1.rows.size < 3 || fSse.rows.size < 3) {
        if (Date.now() > liveDeadline) throw new Error("live mutation delivery timeout");
        await new Promise((r) => setTimeout(r, 20));
      }

      assert.equal(fH1.snapshotById().get("1")?.val, "updated-1");
      assert.equal(fSse.snapshotById().get("1")?.val, "updated-1");
      assert.equal(fH1.snapshotById().get("3")?.val, "live-3");
      assert.equal(fSse.snapshotById().get("3")?.val, "live-3");
      assert.ok(fH1.cursor !== null, "h1 follower should capture and forward electric-cursor");
      assert.equal(fH1.stats.duplicateInserts, 0);
      assert.equal(fSse.stats.duplicateInserts, 0);
    } finally {
      await fH1.stop();
      await fSse.stop();
      await server.stop();
      assert.equal(fSse.sseConnected, false);
    }
  });

  it("runCdnCollapseEval achieves >85% cache collapse on clean shared shapes and detects Authorization header bypass", async () => {
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      cacheMaxAge: 60,
      cacheStaleAge: 120,
      livePollTimeoutMs: 500,
      snapshotProvider: {
        async queryTableSnapshot() {
          return {
            relation: itemsRel,
            lsn: 10n,
            rows: Array.from({ length: 10 }, (_, i) => ({ id: String(i + 1), val: `row-${i + 1}` })),
          };
        },
      },
    });

    try {
      let lsn = 20n;
      let nextId = 100;
      const result = await runCdnCollapseEval({
        originUrl: server.url,
        table: "eval_items",
        clients: 25,
        durationS: 2,
        onWriteTick: async () => {
          lsn += 10n;
          nextId++;
          server.shapeManager.applyTransaction({
            xid: Number(lsn),
            lsn,
            commitTimestampUs: lsn * 100n,
            changes: [{ kind: "insert", relation: itemsRel, newRow: { id: String(nextId), val: `v-${nextId}` } }],
          });
        },
      });

      assert.equal(result.passed, true, `expected clean CDN collapse pass, got ${JSON.stringify(result.cleanPass)}`);
      assert.ok(
        result.cleanPass.cacheHitRatio >= 0.85,
        `expected >=85% cache hit ratio on clean requests, got ${result.cleanPass.cacheHitRatio}`
      );
      assert.ok(
        result.cleanPass.originCollapseRatio >= 5,
        `expected >=5x origin collapse ratio with 25 clients, got ${result.cleanPass.originCollapseRatio}`
      );
      // Authorization header must trigger BYPASS (0% HIT), proving the auth+CDN trap
      assert.equal(result.authHeaderPass.cacheStatus.HIT ?? 0, 0);
      assert.ok((result.authHeaderPass.cacheStatus.BYPASS ?? 0) > 0);
    } finally {
      await server.stop();
    }
  });
});
