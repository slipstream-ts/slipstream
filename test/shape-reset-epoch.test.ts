import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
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
    let releaseFirst!: () => void;
    const firstGate = new Promise<void>((r) => (releaseFirst = r));
    const provider: SnapshotProvider = {
      async queryTableSnapshot() {
        calls++;
        if (calls === 1) {
          await firstGate;
          return { relation: rel, lsn: 10n, rows: [{ id: "1", label: "stale" }] };
        }
        return { relation: rel, lsn: 20n, rows: [{ id: "1", label: "fresh" }] };
      },
    };
    const store = new MemoryShapeLogStore();
    const manager = new ShapeManager({ store, snapshotProvider: provider });

    const pending = manager.getOrCreateShape({ schema: "public", table: "items", replica: "default" });
    await new Promise((r) => setImmediate(r));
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
});
