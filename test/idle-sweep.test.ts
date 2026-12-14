import assert from "node:assert/strict";
import { it } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { SqliteShapeLogStore, startElectricServer, type RelationInfo } from "../src/index.ts";

const relation: RelationInfo = {
  schema: "public", table: "items", oid: 9001, replicaIdentity: "f",
  columns: [{ name: "id", typeName: "text", typeOid: 25, typeMod: -1, isKey: true }],
};

it("yields during expiry and protects a stream opened between slices", async () => {
  const store = new SqliteShapeLogStore(":memory:");
  const server = await startElectricServer({
    listenHttp: false, store, abandonedQueryTtlMs: 50,
    snapshotProvider: {
      async getRelationInfo() { return relation; },
      async queryTableSnapshot() { return { relation, lsn: 10n, rows: [] }; },
    },
  });
  try {
    const held = [];
    for (let i = 0; i < 80; i++) {
      const shape = await server.shapeManager.getOrCreateShape({
        schema: "public", table: "items", where: "id = '" + i + "'", replica: "default",
      });
      const inst = server.liveQueryManager.getByHandle(shape.handle)!;
      inst.beginActiveStream();
      held.push(inst);
    }
    const last = held.at(-1)!;
    let deleted = 0;
    let countBeforeYield = 0;
    const remove = store.deleteShape.bind(store);
    store.deleteShape = (handle) => {
      remove(handle);
      if (++deleted === 1) {
        setImmediate(() => {
          countBeforeYield = deleted;
          last.beginActiveStream();
        });
      }
    };
    for (const inst of held) inst.endActiveStream();
    for (let i = 0; i < 100 && deleted < 79; i++) await delay(10);
    assert.ok(countBeforeYield > 0 && countBeforeYield <= 32);
    assert.equal(deleted, 79);
    assert.deepEqual(store.listHandles(), [last.handle]);
    last.endActiveStream();
    assert.equal(server.liveQueryManager.evictAbandonedQueries(Date.now() + 500), 1);
  } finally {
    await server.stop();
  }
});

it("expires surplus history but keeps a larger live snapshot and protects active clients", async () => {
  const store = new SqliteShapeLogStore(":memory:");
  const rows = Array.from({ length: 20 }, (_, i) => ({ id: String(i) }));
  const server = await startElectricServer({
    listenHttp: false, store, abandonedQueryTtlMs: 60_000, expireMinExcessEntries: 10,
    snapshotProvider: {
      async getRelationInfo() { return relation; },
      async queryTableSnapshot() { return { relation, lsn: 10n, rows }; },
    },
  });
  try {
    const manager = server.liveQueryManager;
    const definition = { schema: "public", table: "items", replica: "default" } as const;
    const stable = await server.shapeManager.getOrCreateShape({ ...definition, where: "id <> '0'" });
    const busy = await server.shapeManager.getOrCreateShape({ ...definition, where: "id = '0'" });
    const inst = manager.getByHandle(busy.handle)!;
    const future = Date.now() + 90_000;
    assert.ok(store.getEntryCount(stable.handle) > 10);
    assert.equal(manager.evictAbandonedQueries(future), 0);
    inst.beginActiveStream();
    for (let xid = 11; xid <= 20; xid++) {
      const row = { id: "0" };
      await server.shapeManager.applyTransaction({
        xid, lsn: BigInt(xid), commitTimestampUs: 1n,
        changes: [xid % 2 ? { kind: "delete", relation, oldRow: row, keyRow: null }
          : { kind: "insert", relation, newRow: row }],
      });
    }
    assert.equal(manager.evictAbandonedQueries(future), 0);
    inst.endActiveStream();
    assert.equal(manager.evictAbandonedQueries(), 0);
    const stats = store.getShapeStats.bind(store);
    store.getShapeStats = (handle) => ({ ...stats(handle), rowCount: null });
    assert.equal(manager.evictAbandonedQueries(future), 0);
    store.getShapeStats = stats;
    assert.equal(manager.evictAbandonedQueries(future), 1);
    assert.deepEqual(store.listHandles(), [stable.handle]);
    const replacement = await server.shapeManager.getOrCreateShape({ ...definition, where: "id = '0'" });
    assert.notEqual(replacement.handle, busy.handle);
  } finally {
    await server.stop();
  }
});
