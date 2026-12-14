import assert from "node:assert/strict";
import { it } from "node:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PgOutputTransactionAssembler } from "../src/pg/ingestor.ts";
import { encodePgOutputMessage as encode } from "../src/pg/pgoutput.ts";
import { startElectricServer } from "../src/http/server.ts";
import type { RelationInfo } from "../src/types.ts";

function relation(table: string, oid = 1): RelationInfo {
  return { schema: "public", table, oid, replicaIdentity: "d",
    columns: [{ name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true }] };
}
const begin = encode({ tag: "begin", xid: 47, finalLsn: 20n, commitTimestampUs: 42n });
const end = encode({ tag: "commit", commitLsn: 20n, endLsn: 21n, flags: 0, commitTimestampUs: 42n });
const row = (relationOid: number) => encode({ tag: "insert", relationOid, newTuple: [{kind: "text", value: "1"}] });
const shape = (table: string) => ({ schema: "public", table, replica: "default" as const });
const oversized = { xid: 47, lsn: 21n, commitRecordLsn: 20n, commitTimestampUs: 42n,
  changes: [], refetchTables: new Set(["public.items"]) };

it("retains all table names across overflow and resumes normal commits", async () => {
  for (const limit of [undefined, 500]) {
    const a = new PgOutputTransactionAssembler({ maxTransactionBytes: limit });
    for (let i = 1; i <= 4; i++) a.seedRelation(relation("t" + i, i));
    await a.pushBinaryFrame(begin);
    for (let i = 1; i <= 3; i++) await a.pushBinaryFrame(row(i));
    await a.pushBinaryFrame(encode({ tag: "truncate", relationOids: [4], cascade: false, restartIdentity: false, options: 0 }));
    assert.equal(a.hasOpenTransaction(), true);
    const tx = await a.pushBinaryFrame(end);
    assert.equal(tx?.changes.length, limit ? 0 : 4);
    assert.deepEqual(tx?.refetchTables, limit ? new Set(["public.t1","public.t2","public.t3","public.t4"]) : undefined);
    assert.equal(tx?.commitRecordLsn, 20n);
    await a.pushBinaryFrame(begin);
    await a.pushBinaryFrame(row(1));
    const next = await a.pushBinaryFrame(end);
    assert.equal(next?.changes.length, 1);
    assert.equal(next?.refetchTables, undefined);
  }
});

it("rolls back failed position writes and retires only affected handles on replay", async () => {
  const dir = mkdtempSync(join(tmpdir(), "tx-budget-"));
  const start = () => startElectricServer({ listenHttp: false, sqlitePath: join(dir,"test.db"),
    liveQueryRehydrateMode: "persisted", snapshotProvider: {
      async queryTableSnapshot(def) {
        return { relation: relation(def.table, def.table === "items" ? 1 : 2), lsn: 10n, rows: [] };
      },
    } });
  let s = await start();
  try {
    const old = await s.shapeManager.getOrCreateShape(shape("items"));
    const quiet = await s.shapeManager.getOrCreateShape(shape("quiet"));
    const { instance } = await s.liveQueryManager.getOrCreateQuery({ sql: "SELECT count(*) AS n FROM items" });
    const save = s.store.setLastAppliedLsn.bind(s.store);
    const previous = s.store.getLastAppliedLsn();
    s.store.setLastAppliedLsn = () => { throw new Error("position write failed"); };
    assert.throws(() => s.liveQueryManager.applyTransaction(oversized), /position write failed/);
    assert.equal(old.isInvalidated, false);
    assert.equal(instance.isInvalidated(), false);
    assert.ok(s.store.getShapeMeta(old.handle));
    assert.equal(s.store.getLastAppliedLsn(), previous);
    s.store.setLastAppliedLsn = save;
    s.liveQueryManager.applyTransaction(oversized);
    assert.ok(old.isInvalidated && instance.isInvalidated());
    assert.equal(quiet.isInvalidated, false);
    await s.stop();
    s = await start();
    assert.equal(s.store.getLastAppliedCommit?.()?.xid, 47);
    assert.equal(s.store.getLastAppliedLsn(), 21n);
    assert.ok(s.shapeManager.getShapeByHandle(quiet.handle));
    assert.equal(s.store.getShapeMeta(old.handle), null);
    assert.equal(s.store.getShapeMeta(instance.handle), null);
    assert.notEqual((await s.shapeManager.getOrCreateShape(shape("items"))).handle, old.handle);
  } finally {
    await s.stop();
    rmSync(dir, { recursive: true, force: true });
  }
});

it("does not publish an in-flight snapshot that missed a commit", async () => {
  let unblock!: () => void, started!: () => void;
  const wait = new Promise<void>(r => { unblock = r; });
  const loading = new Promise<void>(r => { started = r; });
  const s = await startElectricServer({ listenHttp: false, snapshotProvider: {
    async queryTableSnapshot() {
      started();
      await wait;
      return { relation: relation("items"), lsn: 10n, rows: [] };
    },
  } });
  try {
    const pending = s.shapeManager.getOrCreateShape(shape("items"));
    await loading;
    s.liveQueryManager.applyTransaction(oversized);
    unblock();
    await assert.rejects(pending, /maxTransactionBytes/);
    assert.deepEqual(s.store.listHandles(), []);
  } finally {
    unblock();
    await s.stop();
  }
});

for (const separate of [false, true]) {
  it(`rebuilds a shared join after overflow (separate IVM store: ${separate})`, async () => {
    const left = relation("orders", 2);
    const right = relation("items");
    left.columns.push({ ...left.columns[0]!, name: "tenant", isKey: false });
    right.columns.push({ ...right.columns[0]!, name: "order_id", isKey: false });
    let snapshots = 0;
    const s = await startElectricServer({ listenHttp: false, ivmSqlitePath: separate ? ":memory:" : undefined, snapshotProvider: {
      async getRelationInfo(schema, table) { return table === "orders" ? left : right; },
      async queryTableSnapshot(def) {
        if (def.table === "orders") return { relation: left, lsn: 10n, rows: [{ id: 1, tenant: 1 }] };
        snapshots++;
        return { relation: right, lsn: 10n, rows: snapshots === 1 ? [] : [{ id: 2, order_id: 1 }] };
      },
    } });
    try {
      const query = (tenant: number) => s.liveQueryManager.getOrCreateQuery({
        sql: "SELECT o.id, COUNT(i.id) AS n FROM orders o LEFT JOIN items i ON i.order_id = o.id WHERE o.tenant = $1 GROUP BY o.id",
        params: [tenant],
      });
      const a = await query(1);
      const b = await query(2);
      assert.ok(a.instance.getSharedRightTables().has("public.items"));
      assert.equal(snapshots, 1);
      const shared = a.instance.getSharedRightTables().get("public.items")!.sharedHandle;
      const ivm = s.liveQueryManager.getIvmStore();
      assert.ok(ivm.getQueryState(shared));
      const save = s.store.setLastAppliedLsn.bind(s.store);
      s.store.setLastAppliedLsn = () => { throw new Error("position write failed"); };
      assert.throws(() => s.liveQueryManager.applyTransaction(oversized), /position write failed/);
      assert.ok(ivm.getQueryState(shared));
      s.store.setLastAppliedLsn = save;
      s.liveQueryManager.applyTransaction(oversized);
      assert.equal(ivm.getQueryState(shared), null);
      assert.ok(a.instance.isInvalidated() && b.instance.isInvalidated());
      const c = await query(1);
      assert.equal(snapshots, 2);
      assert.equal(Number(c.instance.getCurrentOrderedRows()[0]?.n), 1);
    } finally {
      await s.stop();
    }
  });
}
