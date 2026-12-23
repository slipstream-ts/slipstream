import assert from "node:assert/strict";
import net from "node:net";
import { describe, it } from "node:test";
import { WorkerSnapshotProvider } from "../src/pg/snapshot-worker.ts";

const PG_URL =
  process.env.DATABASE_URL ??
  "postgresql://postgres:password@127.0.0.1:5432/electric";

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

describe("snapshot worker pool", { skip: !pgAvailable }, () => {
  it("stops idle workers and starts a new one for the next request", async () => {
    const provider = new WorkerSnapshotProvider({
      databaseUrl: PG_URL,
      poolSize: 1,
      idleTimeoutMs: 100,
    });
    const workerCount = () =>
      (provider as unknown as { slots: unknown[] }).slots.length;
    try {
      assert.equal(await provider.getRelationInfo("pg_catalog", "pg_class_nope"), null);
      assert.equal(workerCount(), 1);

      const deadline = Date.now() + 5_000;
      while (workerCount() > 0 && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 25));
      }
      assert.equal(workerCount(), 0, "idle worker was not stopped");

      assert.equal(await provider.getRelationInfo("pg_catalog", "pg_class_nope"), null);
      assert.equal(workerCount(), 1);
    } finally {
      await provider.close();
    }
  });
});

it("captures the WAL insert bound alongside worker snapshot visibility", { skip: !pgAvailable }, async () => {
  const provider = new WorkerSnapshotProvider({ databaseUrl: PG_URL, poolSize: 1 });
  try {
    const snap = await provider.queryTableSnapshot({
      schema: "pg_catalog", table: "pg_class", where: "oid = 1259", replica: "default",
    });
    assert.equal(snap.rows.length, 1);
    assert.ok(snap.pgSnapshot?.walInsertLsn);
    assert.ok(snap.pgSnapshot.walInsertLsn >= snap.lsn);
    const horizon = await provider.getRestoreHorizon();
    assert.ok(horizon.lsn >= snap.pgSnapshot.walInsertLsn);
    assert.ok(horizon.xid >= snap.pgSnapshot.xmax);
  } finally {
    await provider.close();
  }
});
