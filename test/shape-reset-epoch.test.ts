import assert from "node:assert/strict";
import net from "node:net";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { recreateReplicationSlot } from "../src/pg/replication-slot.ts";
import { WorkerSnapshotProvider } from "../src/pg/snapshot-worker.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { RelationInfo, SnapshotProvider } from "../src/types.ts";

const rel: RelationInfo = {
  oid: 4001,
  schema: "public",
  table: "items",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "label", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

describe("resetAllShapes and in-flight snapshots", () => {
  it("retakes a snapshot that was in flight when the shapes were reset", async () => {
    let calls = 0;
    let markFirstStarted!: () => void;
    const firstStarted = new Promise<void>((r) => (markFirstStarted = r));
    let releaseFirst!: () => void;
    const firstGate = new Promise<void>((r) => (releaseFirst = r));
    const provider: SnapshotProvider = {
      async queryTableSnapshot() {
        calls++;
        if (calls === 1) {
          markFirstStarted();
          await firstGate;
          return { relation: rel, lsn: 10n, rows: [{ id: "1", label: "stale" }] };
        }
        return { relation: rel, lsn: 20n, rows: [{ id: "1", label: "fresh" }] };
      },
    };
    const store = new MemoryShapeLogStore();
    const manager = new ShapeManager({ store, snapshotProvider: provider });

    const pending = manager.getOrCreateShape({ schema: "public", table: "items", replica: "default" });
    await firstStarted;
    manager.resetAllShapes();
    releaseFirst();
    const shape = await pending;

    assert.equal(calls, 2, "the stale snapshot is discarded and retaken");
    assert.equal(store.listHandles().length, 1, "only the fresh shape is stored");
    assert.deepEqual(store.listHandles(), [shape.handle]);
    const log = JSON.stringify([...store.getAllRowStates(shape.handle).values()]);
    assert.match(log, /fresh/);
    assert.doesNotMatch(log, /stale/);
  });

  for (const backend of ["memory", "sqlite"] as const) {
    it(`retakes a streamed snapshot reset between batches (${backend})`, async () => {
      let calls = 0;
      let releaseSecond!: () => void;
      const secondGate = new Promise<void>((r) => (releaseSecond = r));
      let firstBatchDone!: () => void;
      const firstBatch = new Promise<void>((r) => (firstBatchDone = r));
      const provider: SnapshotProvider = {
        async queryTableSnapshot() {
          throw new Error("unused");
        },
        async queryTableSnapshotStream(_def, onBatch) {
          calls++;
          const meta = { relation: rel, lsn: calls === 1 ? 10n : 20n };
          const label = calls === 1 ? "stale" : "fresh";
          await onBatch([{ id: "1", label }], meta);
          if (calls === 1) {
            firstBatchDone();
            await secondGate;
          }
          await onBatch([{ id: "2", label }], meta);
          return meta;
        },
      };
      const store =
        backend === "memory" ? new MemoryShapeLogStore() : new SqliteShapeLogStore(":memory:");
      const manager = new ShapeManager({ store, snapshotProvider: provider });

      const pending = manager.getOrCreateShape({ schema: "public", table: "items", replica: "default" });
      await firstBatch;
      manager.resetAllShapes();
      releaseSecond();
      const shape = await pending;

      assert.equal(calls, 2);
      assert.deepEqual(store.listHandles(), [shape.handle]);
      const rows = JSON.stringify([...store.getAllRowStates(shape.handle).values()]);
      assert.match(rows, /fresh/);
      assert.doesNotMatch(rows, /stale/);

      // The abandoned attempt must not stay in the routing index.
      const routers = (manager.liveQueryManager as any).tableRouters as Map<string, any>;
      for (const bucket of routers.values()) {
        assert.deepEqual([...bucket.all].map((i: any) => i.handle), [shape.handle]);
      }
    });
  }

  it("escapes embedded double quotes in replication slot identifiers during recreateReplicationSlot", async () => {
    const executed: string[] = [];
    const fakeClient = {
      async query(sql: string) {
        executed.push(sql.trim());
        if (sql.includes("FROM pg_replication_slots")) {
          return [{ rows: [{ wal_status: "lost", confirmed_flush_lsn: "0/10" }] }];
        }
        if (sql.startsWith("CREATE_REPLICATION_SLOT")) {
          return [{ rows: [{ consistent_point: "0/20" }] }];
        }
        return [{ rows: [] }];
      },
    } as unknown as PostgresWireClient;

    const lsn = await recreateReplicationSlot(fakeClient, 'slot"with"quotes');
    assert.equal(lsn, 0x20n);
    assert.equal(
      executed.some((q) => q === 'DROP_REPLICATION_SLOT "slot""with""quotes"'),
      true
    );
    assert.equal(
      executed.some(
        (q) =>
          q ===
          'CREATE_REPLICATION_SLOT "slot""with""quotes" LOGICAL pgoutput NOEXPORT_SNAPSHOT'
      ),
      true
    );
  });
});

const PG_URL =
  process.env.DATABASE_URL ?? "postgresql://postgres:password@127.0.0.1:5432/electric";
const pgAvailable = await new Promise<boolean>((resolve) => {
  const sock = net.createConnection({ host: "127.0.0.1", port: 5432 });
  const done = (ok: boolean) => {
    sock.destroy();
    resolve(ok);
  };
  sock.setTimeout(600, () => done(false));
  sock.once("connect", () => done(true));
  sock.once("error", () => done(false));
});

describe("WorkerSnapshotProvider batch failures", { skip: !pgAvailable }, () => {
  it("rejects the snapshot call without an unhandled rejection", async () => {
    const table = `reset_epoch_worker_${Date.now().toString(36)}`;
    const admin = PostgresWireClient.fromUrl(PG_URL, false);
    await admin.connect();
    const unhandled: unknown[] = [];
    const onUnhandled = (err: unknown) => unhandled.push(err);
    process.on("unhandledRejection", onUnhandled);
    const provider = new WorkerSnapshotProvider({ databaseUrl: PG_URL, poolSize: 1 });
    try {
      await admin.query(
        `CREATE TABLE public.${table} (id INT PRIMARY KEY, label TEXT NOT NULL);
         INSERT INTO public.${table} SELECT g, 'row-' || g FROM generate_series(1, 5000) g;`
      );
      let batches = 0;
      await assert.rejects(
        provider.queryTableSnapshotStream(
          { schema: "public", table, replica: "default" },
          async () => {
            batches++;
            if (batches === 2) throw new Error("superseded");
          },
          10
        ),
        /superseded/
      );
      await new Promise((r) => setTimeout(r, 50));
      assert.deepEqual(unhandled, []);
    } finally {
      process.off("unhandledRejection", onUnhandled);
      await provider.close();
      await admin.query(`DROP TABLE IF EXISTS public.${table}`).catch(() => {});
      await admin.close();
    }
  });
});
