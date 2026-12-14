import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { SnapshotProvider } from "../src/types.ts";

const definition = { schema: "public", table: "items", replica: "default" } as const;
const snapshotProvider: SnapshotProvider = {
  async queryTableSnapshot() {
    return {
      relation: {
        schema: "public", table: "items", oid: 55, replicaIdentity: "f",
        columns: [{ name: "id", typeName: "int4", typeOid: 23, typeMod: -1, isKey: true, pkIndex: 0 }],
      },
      lsn: 10n,
      rows: [{ id: "1" }, { id: "2" }, { id: "3" }],
    };
  },
};

it("keeps the first snapshot page resumable after a snapshot-only purge and restart", async () => {
  const dir = mkdtempSync(join(tmpdir(), "snapshot-only-"));
  const file = join(dir, "db");
  let store = new SqliteShapeLogStore(file);
  try {
    const shape = await new ShapeManager({ store, snapshotProvider }).getOrCreateShape(definition);
    shape.compact({ purgeTombstones: true, keepTailCount: 0 });
    assert.equal(store.getShapeMeta(shape.handle)!.minValidOffset, "-1");

    for (const legacy of [false, true]) {
      if (legacy) {
        store.getSharedSqliteHandle().db.exec("UPDATE shapes SET min_valid_offset = '0_2'");
      }
      store.close();
      store = new SqliteShapeLogStore(file);
      const manager = new ShapeManager({ store, snapshotProvider });
      const live = manager.liveQueryManager.getByHandle(shape.handle)!;
      let cursor = "-1";
      for (const id of ["1", "2", "3"]) {
        const page = live.readChunkRaw(cursor, 1);
        assert.ok(page, `rejected snapshot cursor ${cursor}`);
        assert.equal(JSON.parse(page.rawJsonItems[0]!).value.id, id);
        cursor = page.nextOffset;
      }
    }
  } finally {
    store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

for (const scenario of ["restart", "rollback", "lazy rollback", "compact and restart"]) {
  it(`keeps the open chunk's byte budget after ${scenario}`, () => {
    const dir = mkdtempSync(join(tmpdir(), "chunk-budget-"));
    const file = join(dir, "db");
    let store = new SqliteShapeLogStore(file);
    const handle = "items";
    function append(n: number) {
      const offset = `${n}_0` as const;
      const key = String(n);
      store.appendBatch(handle, [{
        txOffset: BigInt(n), opOffset: 0, offset, key, operation: "insert",
        message: { offset, key, headers: { operation: "insert" }, value: { id: key } },
      }], [], offset);
    }
    try {
      // Two of these entries reach the threshold. Three leave one in the open chunk.
      store.initShape({
        handle, shapeKey: handle, definition, schema: {}, snapshotLsn: 0n, latestOffset: "0_0",
        minValidOffset: "-1", createdAtMs: 0, chunkBytesThreshold: 130,
      });
      append(1);
      append(2);
      append(3);
      if (scenario.endsWith("restart")) {
        if (scenario === "compact and restart") store.compact(handle);
        store.close();
        store = new SqliteShapeLogStore(file);
      } else {
        const undo = () => { append(4); throw new Error("undo"); };
        assert.throws(() => scenario === "rollback"
          ? store.transaction(undo)
          : store.runInLazyWriteBatch(undo), /undo/);
      }
      append(4);
      append(5);
      const page = store.readChunkRaw(handle, "2_0", 20);
      assert.equal(page.nextOffset, "4_0");
      assert.equal(page.rawJsonItems.length, 2);
    } finally {
      store.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });
}
