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
    // These tests create and evict shapes within the same millisecond.
    maxShapesGraceMs: 0,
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
});
