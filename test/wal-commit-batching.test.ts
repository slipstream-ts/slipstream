import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type {
  CommittedTransaction,
  RelationInfo,
  SnapshotProvider,
} from "../src/types.ts";

const itemsRel: RelationInfo = {
  oid: 4001,
  schema: "public",
  table: "items",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "tenant", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

const provider: SnapshotProvider = {
  async queryTableSnapshot() {
    return { relation: itemsRel, lsn: 10n, rows: [] };
  },
};

function txTouchingTenants(lsn: bigint, tenants: string[]): CommittedTransaction {
  return {
    xid: Number(lsn),
    lsn,
    commitTimestampUs: lsn,
    changes: tenants.map((tenant, i) => ({
      kind: "insert" as const,
      relation: itemsRel,
      newRow: { id: String(Number(lsn) * 100 + i), tenant },
    })),
  };
}

async function withDb(fn: (dbFile: string) => Promise<void>) {
  const dir = mkdtempSync(path.join(tmpdir(), "slipstream-ts-batch-"));
  try {
    await fn(path.join(dir, "shapes.sqlite"));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

async function bootShapes(store: SqliteShapeLogStore, onShapeError?: (h: string) => void) {
  const manager = new ShapeManager({
    store,
    snapshotProvider: provider,
    autoCompactThreshold: 0,
    onShapeError,
  });
  const a = await manager.getOrCreateShape({
    schema: "public",
    table: "items",
    where: "tenant = 'a'",
    replica: "default",
  });
  const b = await manager.getOrCreateShape({
    schema: "public",
    table: "items",
    where: "tenant = 'b'",
    replica: "default",
  });
  return { manager, a, b };
}

describe("one SQLite transaction per WAL commit", () => {
  it("writes every touched shape and the replication position in a single BEGIN/COMMIT", async () => {
    await withDb(async (dbFile) => {
      const store = new SqliteShapeLogStore(dbFile);
      const { manager } = await bootShapes(store);

      const stmts = (store as unknown as { stmts: Record<string, { run: () => unknown }> }).stmts;
      let begins = 0;
      const origBegin = stmts.beginImmediate!.run.bind(stmts.beginImmediate);
      stmts.beginImmediate!.run = () => {
        begins++;
        return origBegin();
      };

      manager.applyTransaction(txTouchingTenants(100n, ["a", "b", "a"]));
      assert.equal(begins, 1, "expected exactly one write transaction for the WAL commit");
      assert.equal(store.getLastAppliedLsn(), 100n);
      store.close();
    });
  });

  it("isolates one failing shape without losing sibling writes or the LSN", async () => {
    await withDb(async (dbFile) => {
      const store = new SqliteShapeLogStore(dbFile);
      const errored: string[] = [];
      const { manager, a, b } = await bootShapes(store, (h) => errored.push(h));

      const origAppend = store.appendBatch.bind(store);
      store.appendBatch = (handle, ...rest) => {
        origAppend(handle, ...rest);
        if (handle === b.handle) {
          throw new Error("simulated write failure after rows were written");
        }
      };
      manager.applyTransaction(txTouchingTenants(200n, ["a", "b"]));
      assert.deepEqual(errored, [b.handle]);
      // The rolled-back savepoint must not leave stale write-through cache values.
      assert.equal(store.getEntryCount(b.handle), 0);
      assert.equal(store.getEntryCount(a.handle), 1);
      store.close();

      const reopened = new SqliteShapeLogStore(dbFile);
      assert.equal(reopened.getLastAppliedLsn(), 200n);
      assert.equal(reopened.getEntryCount(a.handle), 1);
      assert.equal(
        reopened.getEntryCount(b.handle),
        0,
        "the failing shape's partial write must be rolled back"
      );
      reopened.close();
    });
  });

  it("persists nothing from a WAL commit whose transaction fails as a whole", async () => {
    await withDb(async (dbFile) => {
      const store = new SqliteShapeLogStore(dbFile);
      const { manager, a, b } = await bootShapes(store);
      manager.applyTransaction(txTouchingTenants(300n, ["a"]));

      store.setLastAppliedLsn = () => {
        throw new Error("simulated failure saving the replication position");
      };
      assert.throws(() =>
        manager.applyTransaction(txTouchingTenants(400n, ["a", "b"]))
      );
      // Their in-memory state moved ahead of disk, so clients must resync.
      assert.ok(a.isInvalidated);
      assert.ok(b.isInvalidated);
      assert.equal(store.getLastAppliedLsn(), 300n);
      store.close();

      const reopened = new SqliteShapeLogStore(dbFile);
      assert.equal(reopened.getLastAppliedLsn(), 300n);
      // The invalidated shapes are also gone from disk. Postgres resends the commit
      // on the reconnect, but it is no longer routed to them, so logs left here
      // would be rehydrated on the next start without that commit.
      assert.deepEqual(
        reopened.listHandles().filter((h) => h === a.handle || h === b.handle),
        []
      );
      assert.equal(reopened.getEntryCount(a.handle), 0);
      assert.equal(reopened.getEntryCount(b.handle), 0);
      reopened.close();
    });
  });
});
