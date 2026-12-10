/**
 * Tests for Adaptive Disk & Memory Resource Guard, SQLite Disk Reclamation,
 * Unified `/v1/shape` + `/v1/query` LRU Eviction, Critical-Pressure Admission
 * Shedding (`503 Retry-After: 5`), and HMAC-Signed Alert Webhooks.
 */

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
// @ts-ignore - built-in node:sqlite
import { DatabaseSync } from "node:sqlite";
import { describe, it } from "node:test";
import {
  AlertWebhookDispatcher,
  computeAdaptiveSqliteLimits,
  ResourceGuard,
  signWebhookPayload,
  SqliteShapeLogStore,
  startElectricServer,
  validateWebhookUrl,
  type DiskStatsSample,
  type RelationInfo,
  type ResourceAlertEvent,
  type RowData,
  type SnapshotProvider,
} from "../src/index.ts";

const MIB = 1024 * 1024;

function makeInMemoryProvider() {
  const todosRel: RelationInfo = {
    oid: 9001,
    schema: "public",
    table: "todos",
    replicaIdentity: "f",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
      { name: "org_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
      { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    ],
  };

  const rows: RowData[] = [
    { id: 1, org_id: 1, title: "alpha" },
    { id: 2, org_id: 2, title: "beta" },
    { id: 3, org_id: 3, title: "gamma" },
  ];

  const snapshotProvider: SnapshotProvider = {
    getRelationInfo: async (_schema, table) =>
      table === "todos" ? todosRel : null,
    queryTableSnapshot: async (def) => {
      if (def.table === "todos") {
        return { relation: todosRel, lsn: 100n, rows: [...rows] };
      }
      throw new Error(`Relation "${def.schema}.${def.table}" does not exist`);
    },
  };

  return { snapshotProvider, todosRel };
}

describe("Adaptive Disk & Memory Resource Guard + Alert Webhooks", () => {
  it("auto-scales SQLite cache_size & mmap_size by container memory without hamstringing larger hosts", () => {
    const tiny = computeAdaptiveSqliteLimits(512 * MIB);
    assert.equal(tiny.cacheSizeMb, 16);
    assert.equal(tiny.mmapSizeMb, 32);

    const medium = computeAdaptiveSqliteLimits(1024 * MIB);
    assert.equal(medium.cacheSizeMb, 32);
    assert.equal(medium.mmapSizeMb, 128);

    const large = computeAdaptiveSqliteLimits(4096 * MIB);
    assert.equal(large.cacheSizeMb, 64);
    assert.equal(large.mmapSizeMb, 256);
  });

  it("enables incremental auto_vacuum and physically shrinks on-disk SQLite when shapes are deleted", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "ets-reclaim-"));
    const dbPath = path.join(dir, "shapes.sqlite");
    const store = new SqliteShapeLogStore(dbPath);
    try {
      const handle = "shape-big-1";
      store.initShape({
        handle,
        shapeKey: "public.todos",
        definition: { schema: "public", table: "todos", replica: "default" },
        schema: { id: { type: "int4" }, payload: { type: "text" } },
        snapshotLsn: 10n,
        latestOffset: "0_0",
        minValidOffset: "-1",
        createdAtMs: Date.now(),
      });

      const bigPayload = "x".repeat(4000);
      const entries = [];
      for (let i = 1; i <= 250; i++) {
        const off = `10_${i}` as const;
        entries.push({
          txOffset: 10n,
          opOffset: i,
          offset: off,
          key: `"public"."todos"/"${i}"`,
          operation: "insert" as const,
          message: {
            key: `"public"."todos"/"${i}"`,
            value: { id: String(i), payload: bigPayload },
            headers: {
              operation: "insert" as const,
              relation: ["public", "todos"] as [string, string],
            },
            offset: off,
          },
        });
      }
      store.appendBatch(handle, entries, [], "10_250");
      store.checkpointWal("TRUNCATE");
      const sizeBeforeDelete = statSync(dbPath).size;
      assert.ok(sizeBeforeDelete > 500_000, `Expected >500KB DB, got ${sizeBeforeDelete}`);

      store.deleteShape(handle);
      store.reclaimDiskSpace({ maxPages: 0, checkpointMode: "TRUNCATE" });
      const sizeAfterReclaim = statSync(dbPath).size;
      assert.ok(
        sizeAfterReclaim < sizeBeforeDelete * 0.5,
        `Expected DB to shrink >50%: before=${sizeBeforeDelete}, after=${sizeAfterReclaim}`
      );
    } finally {
      store.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("scales free-space floors proportionally on small volumes / maxDiskBytes budgets", () => {
    const guard = new ResourceGuard({
      maxDiskBytes: 100 * MIB,
      diskStatsProvider: () => ({
        fsTotalBytes: 10 * 1024 * MIB,
        fsFreeBytes: 9 * 1024 * MIB,
        sqliteBytes: 10 * MIB, // 10% of 100 MiB cap -> healthy despite <256 MiB budget free!
      }),
    });
    const snap = guard.sampleDiskUsage()!;
    assert.equal(guard.classifyPressure(snap), "healthy");
  });

  it("executes graduated disk pressure tiers (soft -> high LRU eviction -> critical 503 shedding -> recovery) across /v1/shape and /v1/query", async () => {
    const { snapshotProvider } = makeInMemoryProvider();
    let diskSample: DiskStatsSample = {
      fsTotalBytes: 1000 * MIB,
      fsFreeBytes: 600 * MIB, // 40% used -> healthy
      sqliteBytes: 10 * MIB,
    };
    const events: ResourceAlertEvent[] = [];

    const server = await startElectricServer({
      listenHttp: false,
      snapshotProvider,
      diskCheckIntervalMs: 0,
      diskStatsProvider: () => diskSample,
      onResourceEvent: (ev) => {
        events.push(ev);
      },
    });

    try {
      // Seed 2 shapes and 1 live query
      const s1 = await server.handler(
        new Request("http://localhost/v1/shape?table=todos&where=org_id=1&offset=-1")
      );
      assert.equal(s1.status, 200);
      const s1Handle = s1.headers.get("electric-handle")!;

      await new Promise((r) => setTimeout(r, 5));
      const q1 = await server.handler(
        new Request(
          `http://localhost/v1/query?sql=${encodeURIComponent("SELECT id, title FROM todos WHERE org_id = 1")}&offset=-1`
        )
      );
      assert.equal(q1.status, 200);
      const q1Handle = q1.headers.get("electric-handle")!;

      await new Promise((r) => setTimeout(r, 5));
      const s2 = await server.handler(
        new Request("http://localhost/v1/shape?table=todos&where=org_id=2&offset=-1")
      );
      assert.equal(s2.status, 200);
      const s2Handle = s2.headers.get("electric-handle")!;

      // Healthy check: zero evictions, zero events
      const healthyRes = server.resourceGuard.checkNow();
      assert.equal(healthyRes.level, "healthy");
      assert.equal(healthyRes.evictedShapes, 0);
      assert.equal(healthyRes.evictedQueries, 0);
      assert.equal(events.length, 0);

      // Soft pressure (82% used): fires soft alert, no evictions
      diskSample = {
        fsTotalBytes: 1000 * MIB,
        fsFreeBytes: 180 * MIB,
        sqliteBytes: 50 * MIB,
      };
      const softRes = server.resourceGuard.checkNow();
      assert.equal(softRes.level, "soft");
      assert.equal(softRes.evictedShapes, 0);
      assert.equal(softRes.evictedQueries, 0);
      assert.equal(events[events.length - 1]?.type, "disk.pressure.soft");

      // High pressure (90% used): unified LRU evicts oldest idle shape/query first
      let highEvictions = 0;
      const origEvict = server.shapeManager.evictShapeByHandle.bind(server.shapeManager);
      server.shapeManager.evictShapeByHandle = (h: string) => {
        const ok = origEvict(h);
        if (ok) {
          highEvictions++;
          // Simulate freeing enough disk after 1 eviction to drop back to healthy
          diskSample = {
            fsTotalBytes: 1000 * MIB,
            fsFreeBytes: 300 * MIB,
            sqliteBytes: 20 * MIB,
          };
        }
        return ok;
      };

      diskSample = {
        fsTotalBytes: 1000 * MIB,
        fsFreeBytes: 100 * MIB, // 90% used -> high
        sqliteBytes: 80 * MIB,
      };
      const highRes = server.resourceGuard.checkNow();
      assert.equal(highEvictions, 1);
      assert.equal(highRes.evictedShapes, 1);
      // Oldest handle (`s1Handle`) was evicted, while newer `q1Handle` and `s2Handle` remain
      assert.equal(server.shapeManager.getShapeByHandle(s1Handle), undefined);
      assert.ok(server.liveQueryManager.getQueryByHandle(q1Handle));
      assert.ok(server.shapeManager.getShapeByHandle(s2Handle));
      assert.equal(highRes.level, "healthy");
      assert.equal(events[events.length - 1]?.type, "disk.pressure.recovered");

      // Critical pressure (97% used, no disk relief): sheds brand-new shapes & queries with 503 Retry-After: 5
      server.shapeManager.evictShapeByHandle = origEvict;
      diskSample = {
        fsTotalBytes: 1000 * MIB,
        fsFreeBytes: 30 * MIB, // 97% used -> critical
        sqliteBytes: 120 * MIB,
      };
      const critRes = server.resourceGuard.checkNow();
      assert.equal(critRes.level, "critical");
      assert.equal(server.resourceGuard.isRejectingNewResources, true);
      assert.equal(events[events.length - 1]?.type, "disk.pressure.critical");

      const newShapeUnderCrit = await server.handler(
        new Request("http://localhost/v1/shape?table=todos&where=org_id=3&offset=-1")
      );
      assert.equal(newShapeUnderCrit.status, 503);
      assert.equal(newShapeUnderCrit.headers.get("retry-after"), "5");

      // Reconnecting with a stale/evicted handle under critical pressure must ALSO get 503 (not recreate)
      const staleShapeUnderCrit = await server.handler(
        new Request(
          `http://localhost/v1/shape?table=todos&where=org_id=1&handle=${s1Handle}&offset=0_0`
        )
      );
      assert.equal(staleShapeUnderCrit.status, 503);
      assert.equal(staleShapeUnderCrit.headers.get("retry-after"), "5");

      const newQueryUnderCrit = await server.handler(
        new Request(
          `http://localhost/v1/query?sql=${encodeURIComponent("SELECT id FROM todos WHERE org_id = 3")}&offset=-1`
        )
      );
      assert.equal(newQueryUnderCrit.status, 503);
      assert.equal(newQueryUnderCrit.headers.get("retry-after"), "5");

      // Passing an unrelated handle for a different SQL query under critical pressure must ALSO get 503
      const mismatchedQueryUnderCrit = await server.handler(
        new Request(
          `http://localhost/v1/query?sql=${encodeURIComponent("SELECT id FROM todos WHERE org_id = 3")}&handle=${q1Handle}&offset=0_0`
        )
      );
      assert.equal(mismatchedQueryUnderCrit.status, 503);
      assert.equal(mismatchedQueryUnderCrit.headers.get("retry-after"), "5");

      // Disk recovers -> admission opens again and fires recovered alert
      diskSample = {
        fsTotalBytes: 1000 * MIB,
        fsFreeBytes: 500 * MIB,
        sqliteBytes: 10 * MIB,
      };
      const recRes = server.resourceGuard.checkNow();
      assert.equal(recRes.level, "healthy");
      assert.equal(server.resourceGuard.isRejectingNewResources, false);
      assert.equal(events[events.length - 1]?.type, "disk.pressure.recovered");

      const shapeAfterRecovery = await server.handler(
        new Request("http://localhost/v1/shape?table=todos&where=org_id=3&offset=-1")
      );
      assert.equal(shapeAfterRecovery.status, 200);
    } finally {
      await server.stop();
    }
  });

  it("delivers HMAC-SHA256 signed alert webhooks with retry, cooldown deduplication, and URL validation", async () => {
    assert.throws(() => validateWebhookUrl("not-a-url"), /Invalid alert webhook URL/);
    assert.throws(() => validateWebhookUrl("file:///etc/passwd"), /http: or https:/);

    const received: Array<{
      eventHeader: string | null;
      sigHeader: string | null;
      body: string;
    }> = [];
    let callCount = 0;

    const secret = "whsec_test_super_secret";
    const dispatcher = new AlertWebhookDispatcher({
      url: "https://hooks.example.com/electric-alerts",
      secret,
      cooldownMs: 60_000,
      fetchClient: (async (_input, init) => {
        callCount++;
        // Fail first attempt with 500 to verify automatic retry
        if (callCount === 1) {
          return new Response("temporary error", { status: 500 });
        }
        const headers = new Headers(init?.headers);
        received.push({
          eventHeader: headers.get("x-electric-event"),
          sigHeader: headers.get("x-electric-signature-256"),
          body: String(init?.body ?? ""),
        });
        return new Response("ok", { status: 200 });
      }) as typeof fetch,
    });

    const sampleDisk = {
      fsTotalBytes: 1000 * MIB,
      fsFreeBytes: 100 * MIB,
      fsUsedRatio: 0.9,
      sqliteBytes: 50 * MIB,
      maxDiskBytes: null,
      effectiveTotalBytes: 1000 * MIB,
      effectiveFreeBytes: 100 * MIB,
      effectiveUsedRatio: 0.9,
    };

    dispatcher.dispatch({
      type: "disk.pressure.high",
      timestamp: new Date().toISOString(),
      level: "high",
      previousLevel: "soft",
      disk: sampleDisk,
    });
    await dispatcher.flush();

    assert.equal(callCount, 2); // 1 failed 500 + 1 retry succeeded
    assert.equal(received.length, 1);
    assert.equal(received[0]!.eventHeader, "disk.pressure.high");
    assert.equal(
      received[0]!.sigHeader,
      signWebhookPayload(received[0]!.body, secret)
    );

    // Repeated `disk.eviction` within cooldown window is deduplicated
    dispatcher.dispatch({
      type: "disk.eviction",
      timestamp: new Date().toISOString(),
      level: "high",
      previousLevel: "high",
      disk: sampleDisk,
      evictedShapes: 2,
    });
    dispatcher.dispatch({
      type: "disk.eviction",
      timestamp: new Date().toISOString(),
      level: "high",
      previousLevel: "high",
      disk: sampleDisk,
      evictedShapes: 3,
    });
    await dispatcher.flush();
    assert.equal(received.length, 2);
    assert.equal(received[1]!.eventHeader, "disk.eviction");
  });

  it("enforces optional static maxShapes LRU cap cleanly", async () => {
    const { snapshotProvider } = makeInMemoryProvider();
    const server = await startElectricServer({
      listenHttp: false,
      snapshotProvider,
      maxShapes: 2,
      diskCheckIntervalMs: 0,
    });
    try {
      const r1 = await server.handler(
        new Request("http://localhost/v1/shape?table=todos&where=org_id=1&offset=-1")
      );
      const h1 = r1.headers.get("electric-handle")!;
      await new Promise((r) => setTimeout(r, 5));
      const r2 = await server.handler(
        new Request("http://localhost/v1/shape?table=todos&where=org_id=2&offset=-1")
      );
      const h2 = r2.headers.get("electric-handle")!;
      await new Promise((r) => setTimeout(r, 5));
      const r3 = await server.handler(
        new Request("http://localhost/v1/shape?table=todos&where=org_id=3&offset=-1")
      );
      const h3 = r3.headers.get("electric-handle")!;

      const res = server.resourceGuard.checkNow();
      assert.equal(res.evictedShapes, 1);
      assert.equal(server.shapeManager.getShapeByHandle(h1), undefined);
      assert.ok(server.shapeManager.getShapeByHandle(h2));
      assert.ok(server.shapeManager.getShapeByHandle(h3));
    } finally {
      await server.stop();
    }
  });

  it("migrates legacy auto_vacuum=NONE SQLite databases to INCREMENTAL on open", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "ets-legacy-av-"));
    const dbPath = path.join(dir, "legacy.sqlite");
    try {
      // Simulate a pre-existing DB created with auto_vacuum = NONE (0)
      {
        const legacy = new DatabaseSync(dbPath);
        legacy.exec(`
          PRAGMA auto_vacuum = NONE;
          PRAGMA journal_mode = WAL;
          CREATE TABLE dummy (id INTEGER PRIMARY KEY);
        `);
        const before = legacy.prepare("PRAGMA auto_vacuum").get() as {
          auto_vacuum: number;
        };
        assert.equal(Number(before.auto_vacuum), 0);
        legacy.close();
      }
      (globalThis as unknown as { Bun?: { gc?: (sync?: boolean) => void } }).Bun?.gc?.(true);

      // Reopen via SqliteShapeLogStore -> should auto-migrate to INCREMENTAL (2)
      const store = new SqliteShapeLogStore(dbPath, { lockTimeoutMs: 2000 });
      store.close();

      const verify = new DatabaseSync(dbPath);
      const after = verify.prepare("PRAGMA auto_vacuum").get() as {
        auto_vacuum: number;
      };
      assert.equal(Number(after.auto_vacuum), 2);
      verify.close();
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("truncates stale WAL files to relieve disk pressure before evicting active handles", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "ets-wal-trunc-"));
    const dbPath = path.join(dir, "shapes.sqlite");
    const { snapshotProvider } = makeInMemoryProvider();
    const server = await startElectricServer({
      listenHttp: false,
      sqlitePath: dbPath,
      snapshotProvider,
      maxDiskMb: 1, // 1 MiB budget
      diskCheckIntervalMs: 0,
    });
    try {
      const r1 = await server.handler(
        new Request("http://localhost/v1/shape?table=todos&where=org_id=1&offset=-1")
      );
      assert.equal(r1.status, 200);
      const h1 = r1.headers.get("electric-handle")!;

      // Write a large batch into a throwaway handle, then delete it WITHOUT truncating WAL
      // so the physical `-wal` file alone pushes SQLite footprint past 1 MiB.
      const tempHandle = "temp-wal-bloat";
      server.store.initShape({
        handle: tempHandle,
        shapeKey: "public.bloat",
        definition: { schema: "public", table: "todos", replica: "default" },
        schema: { id: { type: "int4" }, payload: { type: "text" } },
        snapshotLsn: 10n,
        latestOffset: "0_0",
        minValidOffset: "-1",
        createdAtMs: Date.now(),
      });
      const big = "y".repeat(4000);
      const entries = Array.from({ length: 300 }, (_, idx) => {
        const i = idx + 1;
        const off = `10_${i}` as const;
        return {
          txOffset: 10n,
          opOffset: i,
          offset: off,
          key: `"public"."todos"/"${i}"`,
          operation: "insert" as const,
          message: {
            key: `"public"."todos"/"${i}"`,
            value: { id: String(i), payload: big },
            headers: {
              operation: "insert" as const,
              relation: ["public", "todos"] as [string, string],
            },
            offset: off,
          },
        };
      });
      server.store.appendBatch(tempHandle, entries, [], "10_300");
      server.store.deleteShape(tempHandle);

      const beforeSnap = server.resourceGuard.sampleDiskUsage()!;
      assert.ok(
        beforeSnap.sqliteBytes > 1 * MIB,
        `Expected >1 MiB WAL bloat, got ${beforeSnap.sqliteBytes}`
      );

      // Guard should truncate WAL & reclaim freed pages BEFORE evicting `h1`!
      const res = server.resourceGuard.checkNow();
      assert.equal(res.evictedShapes, 0);
      assert.equal(res.level, "healthy");
      assert.ok(server.shapeManager.getShapeByHandle(h1));
    } finally {
      await server.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("preserves rehydrated shapes across restarts when shapeTtlSeconds is configured", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "ets-ttl-restart-"));
    const dbPath = path.join(dir, "shapes.sqlite");
    const { snapshotProvider } = makeInMemoryProvider();

    const s1 = await startElectricServer({
      listenHttp: false,
      sqlitePath: dbPath,
      snapshotProvider,
      shapeTtlSeconds: 86_400, // 1 day
      diskCheckIntervalMs: 0,
    });
    let handle: string;
    try {
      const r1 = await s1.handler(
        new Request("http://localhost/v1/shape?table=todos&where=org_id=1&offset=-1")
      );
      assert.equal(r1.status, 200);
      handle = r1.headers.get("electric-handle")!;
    } finally {
      await s1.stop();
    }

    const s2 = await startElectricServer({
      listenHttp: false,
      sqlitePath: dbPath,
      snapshotProvider,
      shapeTtlSeconds: 86_400, // 1 day
      diskCheckIntervalMs: 0,
    });
    try {
      // Immediate maintenance sweep after restart must NOT evict rehydrated shapes
      const res = s2.resourceGuard.checkNow();
      assert.equal(res.evictedShapes, 0);
      assert.ok(s2.shapeManager.getShapeByHandle(handle));
    } finally {
      await s2.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
