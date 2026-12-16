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
