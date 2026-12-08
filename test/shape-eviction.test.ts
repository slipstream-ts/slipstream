import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
import type { RelationInfo } from "../src/types.ts";

const itemsRel: RelationInfo = {
  oid: 9201,
  schema: "public",
  table: "items",
  replicaIdentity: "d",
  columns: [
    {
      name: "id",
      typeOid: 23,
      typeName: "int4",
      typeMod: -1,
      isKey: true,
      pkIndex: 0,
      notNull: true,
    },
    {
      name: "tenant",
      typeOid: 25,
      typeName: "text",
      typeMod: -1,
      isKey: false,
    },
  ],
};

function createManager(opts: { shapeTtlMs?: number; maxShapes?: number }) {
  const store = new MemoryShapeLogStore();
  return new ShapeManager({
    store,
    shapeTtlMs: opts.shapeTtlMs,
    maxShapes: opts.maxShapes,
    snapshotProvider: {
      async queryTableSnapshot() {
        return {
          relation: itemsRel,
          lsn: 100n,
          rows: [
            { id: "1", tenant: "a" },
            { id: "2", tenant: "b" },
            { id: "3", tenant: "c" },
          ],
        };
      },
    },
  });
}

describe("Shape TTL & LRU eviction", () => {
  it("evicts least-recently-used shapes when maxShapes is exceeded", async () => {
    const manager = createManager({ maxShapes: 2 });

    const sA = await manager.getOrCreateShape({
      schema: "public",
      table: "items",
      replica: "default",
      where: "tenant = 'a'",
    });
    const sB = await manager.getOrCreateShape({
      schema: "public",
      table: "items",
      replica: "default",
      where: "tenant = 'b'",
    });

    // Touch sA so sB becomes the least-recently-used shape
    assert.ok(manager.getShapeByHandle(sA.handle));

    const sC = await manager.getOrCreateShape({
      schema: "public",
      table: "items",
      replica: "default",
      where: "tenant = 'c'",
    });

    assert.ok(manager.getShapeByHandle(sA.handle), "recently used sA should remain");
    assert.equal(manager.getShapeByHandle(sB.handle), undefined, "LRU sB should be evicted");
    assert.ok(manager.getShapeByHandle(sC.handle), "newly created sC should remain");
  });

  it("evicts shapes whose last access exceeds shapeTtlMs", async () => {
    const manager = createManager({ shapeTtlMs: 60_000 });

    const sA = await manager.getOrCreateShape({
      schema: "public",
      table: "items",
      replica: "default",
      where: "tenant = 'a'",
    });
    const sB = await manager.getOrCreateShape({
      schema: "public",
      table: "items",
      replica: "default",
      where: "tenant = 'b'",
    });

    const t0 = Date.now();
    manager.touchShape(sA.handle, t0 - 120_000); // 2m old -> stale
    manager.touchShape(sB.handle, t0 - 10_000); // 10s old -> fresh

    const evicted = manager.evictStaleShapes(t0);
    assert.deepEqual(evicted, [sA.handle]);
    assert.equal(manager.getShapeByHandle(sA.handle), undefined);
    assert.ok(manager.getShapeByHandle(sB.handle));
  });

  const shapeFor = (manager: ShapeManager, tenant: string) =>
    manager.getOrCreateShape({
      schema: "public",
      table: "items",
      replica: "default",
      where: `tenant = '${tenant}'`,
    });

  it("does not TTL-evict a quiet shape while a client waits in a live request", async () => {
    const manager = createManager({ shapeTtlMs: 60_000 });
    const sA = await shapeFor(manager, "a");
    const sB = await shapeFor(manager, "b");

    // A client long-polls sA; nothing changes, so no new request touches the shape.
    const client = new AbortController();
    const waiting = sA.waitForChanges(sA.currentOffset, 2_000, client.signal);

    const t0 = Date.now();
    manager.touchShape(sA.handle, t0 - 120_000);
    manager.touchShape(sB.handle, t0 - 120_000);
    assert.deepEqual(manager.evictStaleShapes(t0), [sB.handle], "only the shape nobody waits on goes");
    assert.equal(sA.isInvalidated, false);

    // The waiting client counted as a use at t0, so the TTL runs from there.
    assert.deepEqual(manager.evictStaleShapes(t0 + 30_000), []);

    // Once the client is gone and the TTL has passed again, the shape is evicted.
    client.abort();
    assert.equal(await waiting, "aborted");
    assert.deepEqual(manager.evictStaleShapes(t0 + 30_000 + 61_000), [sA.handle]);
  });

  it("evicts shapes nobody waits on before shapes with waiting clients when over maxShapes", async () => {
    const manager = createManager({ maxShapes: 2 });
    const sA = await shapeFor(manager, "a"); // least recently used, but a client waits on it
    const sB = await shapeFor(manager, "b");
    const client = new AbortController();
    const waiting = sA.waitForChanges(sA.currentOffset, 2_000, client.signal);

    const sC = await shapeFor(manager, "c");
    assert.equal(sA.isInvalidated, false, "the shape with a waiting client stays");
    assert.equal(manager.getShapeByHandle(sB.handle), undefined, "the idle shape is evicted instead");
    assert.ok(manager.getShapeByHandle(sC.handle));

    client.abort();
    await waiting;
  });

  it("keeps maxShapes a hard limit when every shape has a waiting client", async () => {
    const manager = createManager({ maxShapes: 2 });
    const clients = new AbortController();
    const sA = await shapeFor(manager, "a");
    const waitA = sA.waitForChanges(sA.currentOffset, 2_000, clients.signal);
    const sB = await shapeFor(manager, "b");
    const waitB = sB.waitForChanges(sB.currentOffset, 2_000, clients.signal);

    const sC = await shapeFor(manager, "c");
    assert.equal(await waitA, "invalidated", "the least recently used shape is evicted and its client told");
    assert.equal(sB.isInvalidated, false);
    assert.ok(manager.getShapeByHandle(sC.handle));

    clients.abort();
    await waitB;
  });
});
