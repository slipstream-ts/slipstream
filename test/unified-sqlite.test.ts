/**
 * Tests verifying that `SqliteShapeLogStore` and `SqliteIvmStateStore` share a single
 * `DatabaseSync` / SQLite file (`shapes.sqlite`) with zero `.ivm` sidecar, re-entrant
 * atomic cross-table transactions, and zero-409 restart continuity.
 */

import assert from "node:assert/strict";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import {
  SqliteShapeLogStore,
  startElectricServer,
  type RelationInfo,
  type RowData,
  type SnapshotProvider,
} from "../src/index.ts";

function makeProvider() {
  const todosRel: RelationInfo = {
    oid: 7001,
    schema: "public",
    table: "todos",
    replicaIdentity: "f",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
      { name: "org_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
      { name: "points", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    ],
  };

  const rows: RowData[] = [
    { id: 1, org_id: 10, points: 5 },
    { id: 2, org_id: 10, points: 7 },
    { id: 3, org_id: 20, points: 3 },
  ];

  const snapshotProvider: SnapshotProvider = {
    getRelationInfo: async (_schema, table) =>
      table === "todos" ? todosRel : null,
    queryTableSnapshot: async (def) => {
      if (def.table === "todos") {
        return { relation: todosRel, lsn: 50n, rows: [...rows] };
      }
      throw new Error(`Unknown table ${def.table}`);
    },
  };

  return { snapshotProvider, todosRel };
}

describe("Unified single-SQLite database (ShapeLogStore + SqliteIvmStateStore)", () => {
  it("stores shapes and stateful IVM tables in one SQLite file with no .ivm sidecar and rehydrates cleanly across restarts", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "ets-unified-sqlite-"));
    const dbPath = path.join(dir, "shapes.sqlite");
    const { snapshotProvider } = makeProvider();

    const sql =
      "SELECT org_id, SUM(points) AS total_points FROM todos GROUP BY org_id ORDER BY org_id ASC";

    let shapeHandle: string;
    let queryHandle: string;
    let queryOffset: string;

    const s1 = await startElectricServer({
      listenHttp: false,
      sqlitePath: dbPath,
      liveQueryRehydrateMode: "persisted",
      snapshotProvider,
      diskCheckIntervalMs: 0,
    });
    try {
      assert.equal(s1.liveQueryManager.getIvmStore().isSharedDatabase(), true);
      assert.equal(s1.liveQueryManager.getIvmStore().filename, dbPath);

      const shapeRes = await s1.handler(
        new Request("http://localhost/v1/shape?table=todos&offset=-1")
      );
      assert.equal(shapeRes.status, 200);
      shapeHandle = shapeRes.headers.get("electric-handle")!;

      const queryRes = await s1.handler(
        new Request(
          `http://localhost/v1/query?sql=${encodeURIComponent(sql)}&offset=-1`
        )
      );
      assert.equal(queryRes.status, 200);
      queryHandle = queryRes.headers.get("electric-handle")!;
      queryOffset = queryRes.headers.get("electric-offset")!;

      // Confirm NO `.ivm` sidecar file was created
      assert.equal(existsSync(dbPath), true);
      assert.equal(existsSync(`${dbPath}.ivm`), false);
      assert.equal(existsSync(`${dbPath}.ivm-wal`), false);
    } finally {
      await s1.stop();
    }

    // Restart over the exact same single SQLite file -> both shape and stateful IVM query rehydrate cleanly!
    const s2 = await startElectricServer({
      listenHttp: false,
      sqlitePath: dbPath,
      liveQueryRehydrateMode: "persisted",
      snapshotProvider,
      diskCheckIntervalMs: 0,
    });
    try {
      assert.equal(s2.liveQueryManager.getIvmStore().isSharedDatabase(), true);
      assert.equal(existsSync(`${dbPath}.ivm`), false);

      const resumeShape = await s2.handler(
        new Request(
          `http://localhost/v1/shape?table=todos&handle=${shapeHandle}&offset=0_0`
        )
      );
      assert.equal(resumeShape.status, 200);

      const resumeQuery = await s2.handler(
        new Request(
          `http://localhost/v1/query?sql=${encodeURIComponent(sql)}&handle=${queryHandle}&offset=${queryOffset}`
        )
      );
      assert.equal(resumeQuery.status, 200);
      assert.equal(resumeQuery.headers.get("electric-handle"), queryHandle);
    } finally {
      await s2.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("shares a re-entrant atomic transaction across shape_log and ivm_* tables on rollback", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "ets-unified-tx-"));
    const dbPath = path.join(dir, "shapes.sqlite");
    const { snapshotProvider } = makeProvider();

    const server = await startElectricServer({
      listenHttp: false,
      sqlitePath: dbPath,
      snapshotProvider,
      diskCheckIntervalMs: 0,
    });
    try {
      const ivmStore = server.liveQueryManager.getIvmStore();
      // Nested `ivmStore.runInTransaction` wrapping `store.initShape` + an error must
      // NOT throw "cannot start a transaction within a transaction" and must roll back BOTH!
      assert.throws(() => {
        ivmStore.runInTransaction(() => {
          server.store.initShape({
            handle: "tx-rollback-handle",
            shapeKey: "public.rollback_test",
            definition: { schema: "public", table: "todos", replica: "default" },
            schema: { id: { type: "int4" } },
            snapshotLsn: 1n,
            latestOffset: "0_0",
            minValidOffset: "-1",
            createdAtMs: Date.now(),
          });
          throw new Error("simulated crash mid-tx");
        });
      }, /simulated crash mid-tx/);

      // Shape metadata must have been rolled back atomically!
      assert.equal(server.store.getShapeMeta("tx-rollback-handle"), null);
    } finally {
      await server.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("keeps runInLazyBatch truly lazy on no-ops and atomically rolls back writes on error", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "ets-unified-lazy-"));
    const dbPath = path.join(dir, "shapes.sqlite");
    const { snapshotProvider } = makeProvider();

    const server = await startElectricServer({
      listenHttp: false,
      sqlitePath: dbPath,
      snapshotProvider,
      diskCheckIntervalMs: 0,
    });
    try {
      const ivmStore = server.liveQueryManager.getIvmStore();
      assert.ok(server.store instanceof SqliteShapeLogStore);
      const shared = server.store.getSharedSqliteHandle();

      // 1. No-op lazy batch must NOT start a SQLite write transaction.
      let inTxDuringNoop = true;
      ivmStore.runInLazyBatch(() => {
        inTxDuringNoop = shared.isInWriteTx();
      });
      assert.equal(inTxDuringNoop, false);
      assert.equal(shared.isInWriteTx(), false);

      // 2. First write inside lazy batch starts a transaction, and a subsequent error rolls back everything.
      let inTxAfterWrite = false;
      assert.throws(() => {
        ivmStore.runInLazyBatch(() => {
          server.store.initShape({
            handle: "lazy-rollback-handle",
            shapeKey: "public.lazy_rollback",
            definition: { schema: "public", table: "todos", replica: "default" },
            schema: { id: { type: "int4" } },
            snapshotLsn: 1n,
            latestOffset: "0_0",
            minValidOffset: "-1",
            createdAtMs: Date.now(),
          });
          inTxAfterWrite = shared.isInWriteTx();
          throw new Error("simulated crash in lazy batch");
        });
      }, /simulated crash in lazy batch/);

      assert.equal(inTxAfterWrite, true);
      assert.equal(shared.isInWriteTx(), false);
      assert.equal(server.store.getShapeMeta("lazy-rollback-handle"), null);
    } finally {
      await server.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
