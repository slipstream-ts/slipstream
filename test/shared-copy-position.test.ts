/** A query must never send a row that matched at no point in time, whatever its tables' snapshots saw. */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { LiveQueryManager } from "../src/live/live-query-manager.ts";
import { SqliteIvmStateStore } from "../src/live/sqlite-ivm-store.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { CommittedTransaction, RelationInfo, RowData, SnapshotProvider } from "../src/types.ts";

const relation = (oid: number, table: string): RelationInfo => ({
  oid, schema: "public", table, replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "v", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false, notNull: false },
  ],
});
const relations = { a: relation(9001, "a"), b: relation(9002, "b"), c: relation(9003, "c") };
type Table = keyof typeof relations;

/** The database: `rows` as of `lsn`. */
const provider = (db: { lsn: bigint; rows: Record<Table, RowData[]> }): SnapshotProvider => ({
  getRelationInfo: async (_schema, table) => relations[table as Table],
  queryTableSnapshot: async ({ table }) => ({ relation: relations[table as Table], lsn: db.lsn, rows: db.rows[table as Table] }),
});

/** One transaction that deletes b's row and adds a's: `a JOIN b` is empty before and after it. */
const swap: CommittedTransaction = {
  xid: 20, lsn: 20n, commitTimestampUs: 0n,
  changes: [
    { kind: "delete", relation: relations.b, keyRow: null, oldRow: { id: 1, v: 10 } },
    { kind: "insert", relation: relations.a, newRow: { id: 1, v: 0 } },
  ],
};
const before = () => ({ lsn: 10n, rows: { a: [], b: [{ id: 1, v: 10 }], c: [{ id: 1, v: 0 }] } as Record<Table, RowData[]> });
const after = { lsn: 20n, rows: { a: [{ id: 1, v: 0 }], b: [], c: [{ id: 1, v: 0 }] } as Record<Table, RowData[]> };
const ofA = "SELECT a.id, b.v FROM a JOIN b ON b.id = a.id";
const ofC = "SELECT c.id, b.v FROM c JOIN b ON b.id = c.id";

/** Every operation a client that reads from the start is sent. */
function sent(store: SqliteShapeLogStore, handle: string): string[] {
  const out: string[] = [];
  let offset = "-1";
  for (let i = 0; i < 20; i++) {
    const chunk = store.readChunkRaw(handle, offset, 100);
    for (const raw of chunk.rawJsonItems) {
      const op = JSON.parse(raw).headers.operation;
      if (op) out.push(op);
    }
    if (chunk.nextOffset === offset) break;
    offset = chunk.nextOffset;
  }
  return out;
}

const waits = { replicationCatchUpWaitMs: 5_000 };
const diskFull = () => Object.assign(new Error("database or disk is full"), { errcode: 13 });
const settle = () => new Promise((resolve) => setTimeout(resolve, 20));

/** Asks for `sql`, and applies `txs` once the query has taken its snapshots. */
async function askWhile(manager: LiveQueryManager, sql: string, act: () => void, handle?: string) {
  let answered = false;
  const asked = manager.getOrCreateQuery({ sql, ...(handle ? { handle } : {}) }).finally(() => { answered = true; });
  await settle();
  assert.equal(answered, false, "answered before its tables were at one point in time");
  act();
  return (await asked).instance;
}

describe("a query whose tables were read at different points in time", () => {
  for (const order of [[ofA, ofC], [ofC, ofA]]) {
    const which = order[0] === ofA ? "older" : "newer";
    /** `ofC` can be restored as it was; `ofA` was still loading when the server stopped. */
    const restart = async (options: object) => {
      const store = new SqliteShapeLogStore(":memory:");
      const first = new LiveQueryManager({ store, snapshotProvider: provider(before()) });
      const handles = new Map<string, string>();
      for (const sql of order) handles.set(sql, (await first.getOrCreateQuery({ sql })).instance.handle);
      store.setShapeRebuilding!(handles.get(ofA)!, true);
      const manager = new LiveQueryManager({ store, rehydrateMode: "persisted", snapshotProvider: provider(after), ...options });
      await manager.ensureRehydrated();
      return { store, manager, handles };
    };

    it(`loaded again after a restart (${which} of two)`, async () => {
      const { store, manager, handles } = await restart(waits);
      const again = await askWhile(manager, ofA, () => manager.applyTransaction(swap), handles.get(ofA));
      assert.equal(again.handle, handles.get(ofA));
      for (const sql of order) {
        assert.deepEqual(manager.getByHandle(handles.get(sql)!)?.getCurrentOrderedRows(), [], sql);
      }
      assert.deepEqual(sent(store, again.handle), []);
      assert.equal(store.isShapeRebuilding!(again.handle), false);
      manager.close();
    });

    it(`does not replace the copy a restored query uses (${which} of two, no stream)`, async () => {
      const { manager, handles } = await restart({});
      manager.applyTransaction(swap);
      for (const sql of order) {
        assert.deepEqual(manager.getByHandle(handles.get(sql)!)?.getCurrentOrderedRows(), [], sql);
      }
      manager.close();
    });
  }

  for (const how of ["new", "waking"] as const) {
    it(`${how}, shared copy behind`, async () => {
      const store = new SqliteShapeLogStore(":memory:");
      const db = before();
      const manager = new LiveQueryManager({ store, snapshotProvider: provider(db), ...waits });
      manager.noteReplicatedPosition(10n);
      await manager.getOrCreateQuery({ sql: ofC });
      if (how === "waking") manager.hibernateQuery((await manager.getOrCreateQuery({ sql: ofA })).instance.handle);
      Object.assign(db, after); // Committed in Postgres, not replicated yet.
      const instance = await askWhile(manager, ofA, () => manager.applyTransaction(swap));
      assert.deepEqual(instance.getCurrentOrderedRows(), []);
      assert.deepEqual(sent(store, instance.handle), []);
      // And it goes on from there.
      manager.applyTransaction({
        xid: 21, lsn: 21n, commitTimestampUs: 0n,
        changes: [{ kind: "insert", relation: relations.b, newRow: { id: 1, v: 11 } }],
      });
      assert.deepEqual(instance.getCurrentOrderedRows(), [{ id: 1, v: 11 }]);
      assert.deepEqual(sent(store, instance.handle), ["insert"]);
      manager.close();
    });
  }

  // The other way round: a is read before the commit, and b's copy takes it while a loads.
  it("shared copy ahead", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    let manager!: LiveQueryManager;
    const base = provider({ lsn: 10n, rows: { a: [{ id: 1, v: 0 }], b: [], c: [] } });
    let done = false;
    manager = new LiveQueryManager({ store, ...waits, snapshotProvider: {
      ...base,
      queryTableSnapshot: async (def) => {
        const snap = await base.queryTableSnapshot(def);
        if (def.table === "a" && !done) {
          done = true;
          manager.applyTransaction({
            xid: 20, lsn: 20n, commitTimestampUs: 0n,
            changes: [
              { kind: "delete", relation: relations.a, keyRow: null, oldRow: { id: 1, v: 0 } },
              { kind: "insert", relation: relations.b, newRow: { id: 1, v: 10 } },
            ],
          });
        }
        return snap;
      },
    } });
    manager.noteReplicatedPosition(10n);
    const { instance } = await manager.getOrCreateQuery({ sql: ofA });
    assert.deepEqual(instance.getCurrentOrderedRows(), []);
    assert.deepEqual(sent(store, instance.handle), []);
    manager.close();
  });

  it("reads tables that are not shared in one snapshot, and does not wait for replication", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const db = before();
    db.lsn = 20n;
    const asked: string[][] = [];
    const manager = new LiveQueryManager({ store, ...waits, snapshotProvider: {
      ...provider(db),
      queryTableSnapshot: async () => assert.fail("read on its own"),
      queryTablesSnapshotStream: async (tables, onRows) => {
        asked.push(tables.map(({ def }) => def.table));
        const metas = tables.map(({ def }) => ({ relation: relations[def.table as Table], lsn: 20n }));
        for (const [i, { def }] of tables.entries()) await onRows(i, db.rows[def.table as Table], metas[i]!);
        return metas;
      },
    } });
    const { instance } = await manager.getOrCreateQuery({ sql: "SELECT c.id, b.v FROM c JOIN b ON b.v > c.v" });
    assert.deepEqual(asked, [["c", "b"]]);
    assert.deepEqual(instance.getCurrentOrderedRows(), [{ id: 1, v: 10 }]);
    manager.close();
  });

  it("is answered on an idle database, once a keepalive reaches its snapshots", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new LiveQueryManager({ store, snapshotProvider: provider(before()), ...waits });
    const instance = await askWhile(manager, ofC, () => manager.noteReplicatedPosition(10n));
    assert.deepEqual(instance.getCurrentOrderedRows(), [{ id: 1, v: 10 }]);
    manager.close();
  });

  it("fails with a retryable error when replication does not catch up, and leaves nothing", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new LiveQueryManager({ store, snapshotProvider: provider(before()), replicationCatchUpWaitMs: 30 });
    await assert.rejects(manager.getOrCreateQuery({ sql: ofC }), (err: { statusCode?: number }) => err.statusCode === 503);
    assert.deepEqual(store.listHandles(), []);
    assert.equal(manager.getInFlightWalBufferStats().activeBuffers, 0);
    manager.noteReplicatedPosition(10n);
    assert.equal((await manager.getOrCreateQuery({ sql: ofC })).instance.getCurrentOrderedRows().length, 1);
    manager.close();
  });

  it("a query on one table does not wait", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new LiveQueryManager({ store, snapshotProvider: provider(before()), replicationCatchUpWaitMs: 30 });
    assert.equal((await manager.getOrCreateQuery({ sql: "SELECT id, v FROM b" })).instance.getCurrentOrderedRows().length, 1);
    manager.close();
  });

  it("survives a stop while it waits", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const db = before();
    const first = new LiveQueryManager({ store, snapshotProvider: provider(db), ...waits });
    first.noteReplicatedPosition(10n);
    const { handle } = (await first.getOrCreateQuery({ sql: ofA })).instance;
    first.hibernateQuery(handle);
    Object.assign(db, after);
    const cut = assert.rejects(first.getOrCreateQuery({ sql: ofA }));
    await settle();
    assert.equal(store.isShapeRebuilding!(handle), true);
    first.close();
    await cut;
    const second = new LiveQueryManager({ store, rehydrateMode: "persisted", snapshotProvider: provider(after), ...waits });
    await second.ensureRehydrated();
    const instance = await askWhile(second, ofA, () => second.applyTransaction(swap), handle);
    assert.equal(instance.handle, handle);
    assert.deepEqual(sent(store, handle), []);
    second.close();
  });

  /** What clients read of the log, control messages included. */
  const headers = (store: SqliteShapeLogStore, handle: string) => {
    const out: Array<Record<string, unknown>> = [];
    for (let offset = "-1", i = 0; i < 200; i++) {
      const chunk = store.readChunkRaw(handle, offset, 100);
      out.push(...chunk.rawJsonItems.map((raw) => JSON.parse(raw).headers));
      if (chunk.nextOffset === offset) break;
      offset = chunk.nextOffset;
    }
    return out;
  };
  const insert = (table: Table, id: number, lsn: bigint): CommittedTransaction => ({
    xid: Number(lsn), lsn, commitTimestampUs: 0n,
    changes: [{ kind: "insert", relation: relations[table], newRow: { id, v: 5 } }],
  });

  for (const how of ["new", "waking"] as const) {
    it(`gives a commit from after the snapshot an entry of its own (${how} query)`, async () => {
      const store = new SqliteShapeLogStore(":memory:");
      const db = before();
      db.rows.b = [];
      const manager = new LiveQueryManager({ store, snapshotProvider: provider(db), ...waits });
      manager.noteReplicatedPosition(10n);
      const wake = how === "waking" ? (await manager.getOrCreateQuery({ sql: ofC })).instance.handle : undefined;
      if (wake) manager.hibernateQuery(wake);
      db.lsn = 30n; // c is read here; the insert into b arrives after b was read.
      const instance = await askWhile(manager, ofC, () => {
        manager.applyTransaction({ ...insert("b", 1, 31n) });
      }, wake);
      assert.deepEqual(instance.getCurrentOrderedRows(), [{ id: 1, v: 5 }]);
      const named = headers(store, instance.handle).filter((h) => h.txids);
      assert.deepEqual(named.map((h) => [h.operation, h.lsn, h.txids]), [["insert", "31", [31]]]);
      manager.close();
    });
  }

  /** A server that stops with `sql` asleep, and the one that follows it. */
  const restartAsleep = async (sql: string, snapshotProvider: SnapshotProvider, shape = false, options = {}) => {
    const store = new SqliteShapeLogStore(":memory:");
    const first = new LiveQueryManager({ store, snapshotProvider });
    const { instance } = shape
      ? { instance: await first.getOrCreateShape({ schema: "public", table: "c", where: sql, replica: "default" }).then((r) => ("instance" in r ? r.instance : r)) }
      : await first.getOrCreateQuery({ sql });
    const { handle } = instance;
    assert.equal(first.hibernateQuery(handle), true);
    first.close();
    store.setLastAppliedLsn(10n);
    const manager = new LiveQueryManager({ store, rehydrateMode: "persisted", snapshotProvider, replicationCatchUpWaitMs: 200, ...options });
    await manager.ensureRehydrated();
    return { store, manager, handle };
  };

  it("keeps a stored query when the provider cannot describe tables, and waits for it all the same", async () => {
    const db = before();
    const { getRelationInfo: _, ...bare } = provider(db);
    const { manager, handle } = await restartAsleep(ofC, bare);
    db.lsn = 50n;
    await assert.rejects(manager.getOrCreateQuery({ sql: ofC, handle }), (err: { statusCode?: number }) => err.statusCode === 503);
    manager.noteReplicatedPosition(50n);
    const { instance } = await manager.getOrCreateQuery({ sql: ofC, handle });
    assert.equal(instance.handle, handle);
    assert.deepEqual(instance.getCurrentOrderedRows(), [{ id: 1, v: 10 }]);
    manager.close();
  });

  it("gives such a commit to clients that skip the snapshot, and to shapes without snapshot details", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const db = before();
    db.rows.b = [];
    const manager = new LiveQueryManager({ store, snapshotProvider: provider(db), ...waits });
    const asked = manager.getOrCreateShape({ schema: "public", table: "c", where: "id IN (SELECT id FROM b)", replica: "default" });
    await settle();
    manager.applyTransaction(insert("b", 1, 31n));
    const got = await asked;
    const instance = "instance" in got ? got.instance : got;
    assert.equal(instance.getCurrentOrderedRows().length, 1);
    const rest = store.readChunkRaw(instance.handle, instance.getInitialSnapshotEndOffset(), 100);
    assert.deepEqual(rest.rawJsonItems.map((raw) => JSON.parse(raw).headers.txids), [[31]]);
    manager.close();
  });

  it("does not bring back a query that is deleted while it wakes", async () => {
    const db = before();
    const { store, manager, handle } = await restartAsleep(ofC, provider(db));
    db.lsn = 50n;
    const asked = manager.getOrCreateQuery({ sql: ofC, handle }).catch((err) => err);
    await settle();
    manager.deleteQuery(handle);
    manager.noteReplicatedPosition(50n);
    await asked;
    assert.equal(manager.getByHandle(handle), undefined);
    assert.equal(store.getShapeMeta(handle), null);
    manager.close();
  });

  it("does not hand writes to queries restored asleep", async () => {
    const { manager, handle } = await restartAsleep(ofC, provider(before()));
    const instance = manager.getByHandle(handle)!;
    let calls = 0;
    instance.applyTransaction = () => { calls++; };
    manager.applyTransaction(insert("b", 99, 20n));
    manager.applyTransaction(insert("c", 99, 21n));
    assert.equal(calls, 0);
    manager.close();
  });

  it("gives up on a load whose writes outgrow the buffer, and answers 503", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const db = before();
    const manager = new LiveQueryManager({ store, snapshotProvider: provider(db), ...waits, maxSnapshotWalBufferBytes: 1024 });
    manager.noteReplicatedPosition(10n);
    await manager.getOrCreateQuery({ sql: ofC });
    db.lsn = 900n;
    const asked = assert.rejects(manager.getOrCreateQuery({ sql: ofA }), (err: { statusCode?: number; message: string }) =>
      err.statusCode === 503 && /exceeded maxSnapshotWalBufferBytes/.test(err.message));
    await settle();
    for (let i = 0; i < 100; i++) manager.applyTransaction(insert("b", 1000 + i, BigInt(1000 + i)));
    await asked;
    assert.equal(manager.getInFlightWalBufferStats().totalBufferedBytes, 0);
    manager.close();
  });

  it("keeps a stored query on one shared table, which is loaded before replication starts", async () => {
    const db = before();
    const sql = "SELECT b.id FROM (SELECT 1 AS i) x JOIN b ON b.id = x.i";
    const base = provider(db);
    const { manager, handle } = await restartAsleep(sql, {
      ...base,
      queryTableSnapshot: async (def) => ({ ...(await base.queryTableSnapshot(def)), lsn: 20n }),
    });
    assert.ok(manager.getByHandle(handle));
    manager.close();
  });

  it("does not hand a query that was restored asleep every write to its shared table", async () => {
    const { manager, handle } = await restartAsleep(ofC, provider(before()));
    const { instance } = await manager.getOrCreateQuery({ sql: ofC, handle });
    assert.equal(instance.handle, handle);
    let calls = 0;
    const apply = instance.applyTransaction.bind(instance);
    instance.applyTransaction = (...args) => { calls++; apply(...args); };
    manager.applyTransaction(insert("b", 99, 20n));
    assert.equal(calls, 0);
    manager.applyTransaction(insert("c", 99, 21n));
    assert.equal(calls, 1);
    assert.equal(instance.getCurrentOrderedRows().length, 2);
    manager.close();
  });

  it("keeps a shape restored asleep when an old truncate is sent again", async () => {
    const { manager, handle } = await restartAsleep("id IN (SELECT id FROM b)", provider(before()), true);
    manager.applyTransaction({
      xid: 11, lsn: 11n, commitTimestampUs: 0n, changes: [{ kind: "truncate", relations: [relations.b], cascade: false, restartIdentity: false }],
    });
    assert.ok(manager.getByHandle(handle));
    manager.close();
  });

  it("holds nothing after a wake that failed", async () => {
    const db = before();
    const { manager, handle } = await restartAsleep(ofC, provider(db));
    db.lsn = 50n;
    await assert.rejects(manager.getOrCreateQuery({ sql: ofC, handle }), (err: { statusCode?: number }) => err.statusCode === 503);
    const inst = manager.getByHandle(handle)!;
    assert.equal(inst.isHibernated(), true);
    assert.equal(inst.getSharedRightTables().size, 0);
    manager.noteReplicatedPosition(50n);
    assert.equal((await manager.getOrCreateQuery({ sql: ofC, handle })).instance.getCurrentOrderedRows().length, 1);
    manager.close();
  });

  /** Opens `sql`, with `act` run after its own table was read and before its rows are taken in. */
  const loadWhile = async (sql: string, options: object, act: (manager: LiveQueryManager) => void) => {
    const store = new SqliteShapeLogStore(":memory:");
    const db = before();
    let manager!: LiveQueryManager;
    let armed = false;
    const base = provider(db);
    manager = new LiveQueryManager({ store, ...waits, ...options, snapshotProvider: {
      ...base,
      queryTableSnapshot: async (def) => {
        const snap = await base.queryTableSnapshot(def);
        if (armed && def.table === "c") act(manager);
        return snap;
      },
    } });
    manager.noteReplicatedPosition(10n);
    await manager.getOrCreateQuery({ sql: "SELECT a.id, b.v FROM a JOIN b ON b.id = a.id" });
    armed = true;
    return { store, manager, asked: manager.getOrCreateQuery({ sql }) };
  };
  const update = (v: number, lsn: bigint, old: number): CommittedTransaction => ({
    xid: Number(lsn), lsn, commitTimestampUs: 0n,
    changes: [{
      kind: "update", relation: relations.b, keyRow: null, oldRow: { id: 1, v: old }, newRow: { id: 1, v },
      unchangedToastColumns: new Set(),
    }],
  });

  it("never runs an operator on a value from after the snapshot", async () => {
    // Added and taken off again, 1e16 takes the 0.5 along.
    const { store, manager, asked } = await loadWhile(
      "SELECT c.id, SUM(b.v::float8 / 20) AS s, SUM(100 / b.v) AS q FROM c JOIN b ON b.id = c.id GROUP BY c.id", {},
      (m) => { m.applyTransaction(update(0, 20n, 10)); m.applyTransaction(update(5, 21n, 0)); }
    );
    // The commit in between divides by zero: the query fails for that, not its load for a mix.
    await asked.then(() => assert.fail("divided by zero"), (err) => assert.match(String(err), /division by zero/));
    assert.equal(manager.getInFlightWalBufferStats().activeBuffers, 0);
    // The shared copy is not affected.
    const { instance } = await manager.getOrCreateQuery({ sql: "SELECT a.id, b.v FROM a JOIN b ON b.id = a.id" });
    manager.applyTransaction({ xid: 22, lsn: 22n, commitTimestampUs: 0n, changes: [{ kind: "insert", relation: relations.a, newRow: { id: 1, v: 0 } }] });
    assert.deepEqual(instance.getCurrentOrderedRows(), [{ id: 1, v: 5 }]);
    assert.ok(store.listHandles().length === 1);
    manager.close();
  });

  it("keeps a sum exact when a large value comes in while it loads", async () => {
    const { store, manager, asked } = await loadWhile(
      "SELECT c.id, SUM(CASE WHEN b.v = 11 THEN 1e16::float8 ELSE 0.5::float8 END) AS s FROM c JOIN b ON b.id = c.id GROUP BY c.id", {},
      (m) => m.applyTransaction(update(11, 20n, 10))
    );
    const { handle } = (await asked).instance;
    const values = store.readChunkRaw(handle, "-1", 100).rawJsonItems.map((raw) => JSON.parse(raw).value).filter(Boolean);
    assert.equal(Number(values[0].s), 0.5);
    manager.close();
  });

  for (const spill of [false, true]) {
    it(`gives each of 2,000 commits its entry, more than the log keeps otherwise (${spill ? "on disk" : "in memory"})`, async () => {
      const { store, manager, asked } = await loadWhile(
        ofC, { autoCompactThreshold: 100, ...(spill ? { snapshotWalSpillThresholdBytes: 1 } : {}) },
        (m) => { for (let i = 0; i < 2000; i++) m.applyTransaction(update(11 + i, BigInt(20 + i), 10 + i)); }
      );
      const { instance } = await asked;
      const ids = headers(store, instance.handle).flatMap((h) => (h.txids as number[] | undefined) ?? []);
      assert.deepEqual([...new Set(ids)], Array.from({ length: 2000 }, (_, i) => 20 + i));
      assert.deepEqual(instance.getCurrentOrderedRows(), [{ id: 1, v: 2010 }]);
      manager.close();
    });
  }

  it("takes a truncate of the shared table while it loads", async () => {
    const { manager, asked } = await loadWhile(ofC, {}, (m) => m.applyTransaction({
      xid: 20, lsn: 20n, commitTimestampUs: 0n,
      changes: [
        { kind: "truncate", relations: [relations.b], cascade: false, restartIdentity: false },
        { kind: "insert", relation: relations.b, newRow: { id: 1, v: 77 } },
      ],
    }));
    assert.deepEqual((await asked).instance.getCurrentOrderedRows(), [{ id: 1, v: 77 }]);
    manager.close();
  });

  it("leaves nothing in the private index once it has caught up", async () => {
    const { store, manager, asked } = await loadWhile(ofC, {}, (m) => m.applyTransaction(update(11, 20n, 10)));
    const { handle } = (await asked).instance;
    const db = (store as unknown as { db: { prepare(sql: string): { get(...a: unknown[]): { n: number } } } }).db;
    assert.equal(db.prepare("SELECT count(*) AS n FROM ivm_index_entries WHERE handle = ? AND index_id < 0").get(handle).n, 0);
    manager.close();
  });

  it("joins constants with a shared table as of the snapshot", async () => {
    const sql = "SELECT a.id, t.v FROM (SELECT 1 AS i) x JOIN b t ON t.id = x.i JOIN a ON a.id > x.i - 1";
    for (const warm of [true, false]) {
      const db = before();
      const store = new SqliteShapeLogStore(":memory:");
      const manager = new LiveQueryManager({ store, snapshotProvider: provider(db), ...waits });
      manager.noteReplicatedPosition(10n);
      if (warm) await manager.getOrCreateQuery({ sql: ofC });
      db.rows = after.rows;
      if (warm) db.lsn = 20n;
      else db.rows = { ...after.rows, b: [{ id: 1, v: 10 }] };
      const instance = warm
        ? await askWhile(manager, sql, () => manager.applyTransaction(swap))
        : (await manager.getOrCreateQuery({ sql })).instance;
      assert.deepEqual(instance.getCurrentOrderedRows(), warm ? [] : [{ id: 1, v: 10 }]);
      assert.deepEqual(sent(store, instance.handle), warm ? [] : ["insert"]);
      manager.close();
    }
  });

  it("without a wait for replication, takes in a commit the snapshot shows before it publishes", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const db = before();
    let late = false;
    const manager = new LiveQueryManager({ store, snapshotProvider: {
      ...provider(db),
      queryTablesSnapshotStream: async (tables, onRows) => {
        const table = tables[0]!.def.table as Table;
        const metas = [{ relation: relations[table], lsn: late ? 20n : 10n }];
        await onRows(0, (late ? after : db).rows[table], metas[0]!);
        if (late) manager.applyTransaction(swap);
        return metas;
      },
    } });
    manager.applyTransaction(insert("c", 5, 10n));
    await manager.getOrCreateQuery({ sql: ofC });
    late = true;
    const { instance } = await manager.getOrCreateQuery({ sql: ofA });
    assert.deepEqual(sent(store, instance.handle), []);
    manager.close();
  });

  for (const [how, drop] of Object.entries({
    deleted: (m: LiveQueryManager, handle: string) => { m.deleteQuery(handle); },
    reset: (m: LiveQueryManager) => { m.resetAllQueries(50n); },
  })) {
    for (const wait of [0, 20]) {
      it(`leaves nothing of a query that is ${how} ${wait ? "while its tables are read" : "as it starts to wake"}`, async () => {
        const db = before();
        const { store, manager, handle } = await restartAsleep(ofC, provider(db));
        db.lsn = 50n;
        manager.noteReplicatedPosition(11n);
        if (wait) await settle();
        drop(manager, handle);
        await new Promise((resolve) => setTimeout(resolve, 300));
        manager.noteReplicatedPosition(60n);
        await settle();
        assert.equal(store.getShapeMeta(handle), null);
        const { db: sqlite } = store as unknown as { db: { prepare(sql: string): { get(...a: unknown[]): { n: number } } } };
        for (const table of ["ivm_index_entries", "ivm_index_presence"]) {
          assert.equal(sqlite.prepare(`SELECT count(*) AS n FROM ${table} WHERE handle = ?`).get(handle).n, 0, table);
        }
        const { activeSharedJoins, tableRouters } = manager as unknown as {
          activeSharedJoins: Map<string, { refHandles: Set<string> }>; tableRouters: Map<string, unknown>;
        };
        for (const entry of activeSharedJoins.values()) assert.ok(!entry.refHandles.has(handle));
        assert.equal(tableRouters.size, 0);
        manager.close();
      });
    }
  }

  it("loads a stored query as soon as replication runs, also when nothing was written since", async () => {
    const { manager, handle } = await restartAsleep(ofC, provider(before()));
    manager.noteReplicatedPosition(10n);
    await settle();
    assert.equal(manager.getByHandle(handle)!.isHibernated(), false);
    manager.close();
  });

  it("ignores rows of a read that was given up when the load is tried again", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const db = before();
    let broken = false;
    const manager = new LiveQueryManager({ store, ...waits, snapshotProvider: {
      ...provider(db),
      queryTablesSnapshotStream: async (tables, onRows) => {
        const metas = tables.map(() => ({ relation: relations.c, lsn: db.lsn }));
        const batch = onRows(0, db.rows.c, metas[0]!);
        if (broken) {
          broken = false;
          Promise.resolve(batch).catch(() => {});
          throw new Error("Snapshot worker failed: exited");
        }
        await batch;
        return metas;
      },
    } });
    manager.noteReplicatedPosition(10n);
    const { handle } = (await manager.getOrCreateQuery({ sql: ofC })).instance;
    manager.hibernateQuery(handle);
    db.lsn = 30n;
    broken = true;
    await assert.rejects(manager.getOrCreateQuery({ sql: ofC, handle }));
    const instance = await askWhile(manager, ofC, () => manager.noteReplicatedPosition(30n), handle);
    assert.deepEqual(instance.getCurrentOrderedRows(), [{ id: 1, v: 10 }]);
    assert.deepEqual(sent(store, handle), ["insert"]);
    manager.close();
  });

  for (const streams of [true, false]) {
    it(`joins constants with one table (${streams ? "streamed" : "read whole"})`, async () => {
      const db = before();
      const base = provider(db);
      const store = new SqliteShapeLogStore(":memory:");
      const manager = new LiveQueryManager({ store, ...waits, snapshotProvider: {
        ...base,
        ...(streams ? {
          queryTableSnapshotStream: async (def, onRows) => {
            const { rows, ...meta } = await base.queryTableSnapshot(def);
            await onRows(rows, meta);
            return meta;
          },
        } satisfies Partial<SnapshotProvider> : {}),
      } });
      manager.noteReplicatedPosition(10n);
      await manager.getOrCreateQuery({ sql: ofC }); // b has a shared copy
      const outer = (await manager.getOrCreateQuery({ sql: "SELECT x.i, b.v FROM (SELECT 2 AS i) x LEFT JOIN b ON b.id = x.i" })).instance;
      const inner = (await manager.getOrCreateQuery({ sql: "SELECT x.i, b.v FROM (SELECT 1 AS i) x JOIN b ON b.id = x.i" })).instance;
      const cte = (await manager.getOrCreateQuery({ sql: "WITH x AS (SELECT 1 AS i) SELECT x.i, b.v FROM x JOIN b ON b.id = x.i" })).instance;
      const both = (await manager.getOrCreateQuery({ sql: "WITH x AS (SELECT 1 AS i) SELECT c.id, b.v FROM x JOIN b ON b.id = x.i JOIN c ON c.id = x.i" })).instance;
      assert.deepEqual(outer.getCurrentOrderedRows(), [{ i: 2, v: null }]);
      assert.deepEqual(cte.getCurrentOrderedRows(), [{ i: 1, v: 10 }]);
      assert.deepEqual(both.getCurrentOrderedRows(), [{ id: 1, v: 10 }]);
      assert.deepEqual(inner.getCurrentOrderedRows(), [{ i: 1, v: 10 }]);
      manager.applyTransaction(insert("b", 2, 11n));
      manager.applyTransaction(update(12, 12n, 10));
      assert.deepEqual(outer.getCurrentOrderedRows(), [{ i: 2, v: 5 }]);
      assert.deepEqual(inner.getCurrentOrderedRows(), [{ i: 1, v: 12 }]);
      assert.deepEqual(cte.getCurrentOrderedRows(), [{ i: 1, v: 12 }]);
      assert.deepEqual(both.getCurrentOrderedRows(), [{ id: 1, v: 12 }]);
      manager.close();
    });
  }

  for (const others of [0, 1]) {
    it(`a load that is given up keeps no shared copy${others ? ", unless another query waits for it" : ""}`, async () => {
      const store = new SqliteShapeLogStore(":memory:");
      const base = provider(before());
      let read!: () => void;
      let reads = 0;
      const reading = new Promise<void>((resolve) => { read = resolve; });
      const manager = new LiveQueryManager({ store, ...waits, maxSnapshotWalBufferBytes: 1024, snapshotProvider: {
        ...base,
        queryTableSnapshot: async (def) => {
          if (def.table === "b" && reads++ === 0) await reading;
          return base.queryTableSnapshot(def);
        },
      } });
      manager.noteReplicatedPosition(10n);
      const failed = assert.rejects(manager.getOrCreateQuery({ sql: ofA }), /exceeded/);
      await settle();
      const other = others ? manager.getOrCreateQuery({ sql: ofC }) : undefined;
      await settle();
      for (let i = 0; i < 40; i++) manager.applyTransaction(insert("a", 100 + i, BigInt(11 + i)));
      read();
      await failed;
      if (other) assert.deepEqual((await other).instance.getCurrentOrderedRows(), [{ id: 1, v: 10 }]);
      const { activeSharedJoins } = manager as unknown as { activeSharedJoins: Map<string, { refHandles: Set<string> }> };
      assert.deepEqual([...activeSharedJoins.values()].map((entry) => entry.refHandles.size), others ? [1] : []);
      manager.close();
    });
  }

  it("does not buffer what the snapshot shows while a busy shared table catches up", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const db = before();
    const manager = new LiveQueryManager({ store, snapshotProvider: provider(db), ...waits, maxSnapshotWalBufferBytes: 4096 });
    manager.noteReplicatedPosition(10n);
    await manager.getOrCreateQuery({ sql: ofC });
    db.lsn = 2000n;
    const instance = await askWhile(manager, ofA, () => {
      for (let i = 11; i <= 2000; i++) manager.applyTransaction(insert("b", i, BigInt(i)));
    });
    assert.deepEqual(instance.getCurrentOrderedRows(), []);
    manager.close();
  });

  it("lines up all tables of a query that starts from constants", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const db = before();
    const manager = new LiveQueryManager({ store, snapshotProvider: provider(db), ...waits });
    manager.noteReplicatedPosition(10n);
    await manager.getOrCreateQuery({ sql: ofC });
    Object.assign(db, after);
    const instance = await askWhile(
      manager, "SELECT a.id, b.v FROM (SELECT 1 AS i) x JOIN b ON b.id = x.i JOIN a ON a.id = x.i",
      () => manager.applyTransaction(swap)
    );
    assert.deepEqual(sent(store, instance.handle), []);
    manager.close();
  });

  it("without a wait for replication, later rows do not meet what a late commit deleted", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const db = before();
    db.rows.b.push({ id: 2, v: 5 });
    const manager = new LiveQueryManager({ store, snapshotProvider: {
      ...provider(db),
      queryTablesSnapshotStream: async (tables, onRows) => {
        const metas = tables.map(({ def }) => ({ relation: relations[def.table as Table], lsn: 20n }));
        await onRows(0, [{ id: 2, v: 0 }], metas[0]!);
        manager.applyTransaction(swap);
        await onRows(0, [{ id: 1, v: 0 }], metas[0]!);
        return metas;
      },
    } });
    const { instance } = await manager.getOrCreateQuery({
      sql: "SELECT a.v, SUM(CASE WHEN b.v = 10 THEN 1e16::float8 ELSE 0.5::float8 END) AS s, SUM(1 / (b.v - 10)) AS q FROM a JOIN b ON b.id = a.id GROUP BY a.v",
    });
    assert.equal(Number(instance.getCurrentOrderedRows()[0]!.s), 0.5);
    manager.close();
  });

  it("holds constants to the evaluation limits, and leaves nothing of a load that fails on them", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new LiveQueryManager({ store, snapshotProvider: provider(before()), ...waits, evalLimits: { maxBuiltBytes: 100 } });
    manager.noteReplicatedPosition(10n);
    await manager.getOrCreateQuery({ sql: ofC });
    const from = "FROM (SELECT 1 AS i UNION ALL SELECT 2) x JOIN b ON b.id = x.i LEFT JOIN a ON a.id = x.i";
    await assert.rejects(
      manager.getOrCreateQuery({ sql: `SELECT y.s, a.v FROM (SELECT repeat('a', 79 + i) AS s, i FROM (SELECT 1 AS i UNION ALL SELECT 2) z) y JOIN b ON b.id = y.i LEFT JOIN a ON a.id = y.i` }),
      /MAX_BUILT_BYTES/
    );
    for (let i = 0; i < 3; i++) await assert.rejects(manager.getOrCreateQuery({ sql: `SELECT 1 / (x.i - x.i) AS q, a.v ${from}` }), /division by zero/);
    const { inFlightLoads } = manager as unknown as { inFlightLoads: Map<string, unknown> };
    assert.equal(inFlightLoads.size, 0);
    assert.equal(manager.getInFlightWalBufferStats().activeBuffers, 0);
    manager.close();
  });

  for (const when of ["while it loads", "afterwards"]) {
    it(`joins no row with one that the same commit deletes, ${when}`, async () => {
      const store = new SqliteShapeLogStore(":memory:");
      const base = provider({ lsn: 10n, rows: { a: [{ id: 2, v: 0 }], b: [{ id: 1, v: 10 }, { id: 2, v: 9 }], c: [] } });
      let armed = false;
      const manager: LiveQueryManager = new LiveQueryManager({ store, ...waits, snapshotProvider: {
        ...base,
        queryTableSnapshot: async (def) => {
          const snap = await base.queryTableSnapshot(def);
          if (armed && def.table === "a") manager.applyTransaction(swap);
          return snap;
        },
      } });
      manager.noteReplicatedPosition(10n);
      await manager.getOrCreateQuery({ sql: ofC });
      armed = when === "while it loads";
      const sums = "SUM(CASE WHEN b.v = 10 THEN 1e16::float8 ELSE 0.5::float8 END) AS s, SUM(10 / (10 - b.v)) AS q";
      const open = [];
      // A shared copy, two private indexes, and the null rows of an outer join.
      for (const from of ["a JOIN b ON b.id = a.id", "b JOIN a ON b.id = a.id", "a LEFT JOIN b ON b.id = a.id AND a.v < 5"]) {
        open.push((await manager.getOrCreateQuery({ sql: `SELECT a.v, ${sums} FROM ${from} WHERE b.v IS NOT NULL GROUP BY a.v` })).instance);
        if (armed) break;
      }
      if (!armed) manager.applyTransaction(swap);
      for (const instance of open) {
        assert.deepEqual(instance.getCurrentOrderedRows().map((r) => [Number(r.s), Number(r.q)]), [[0.5, 10]]);
        assert.deepEqual(sent(store, instance.handle), ["insert"]);
      }
      manager.close();
    });
  }

  it("counts a query as unused after a restart until a client asks, though it is loaded", async () => {
    const { manager, handle } = await restartAsleep(ofC, provider(before()));
    manager.noteReplicatedPosition(10n);
    await settle();
    const instance = manager.getByHandle(handle)!;
    assert.equal(instance.isHibernated(), false);
    assert.equal(instance.awaitingReconnect, true);
    await manager.getOrCreateQuery({ sql: ofC, handle });
    assert.equal(instance.awaitingReconnect, false);
    manager.close();
  });

  it("loads no query by itself that is over maxActiveQueries", async () => {
    const { manager, handle } = await restartAsleep(ofC, provider(before()), false, { maxActiveQueries: 1 });
    const other = (await manager.getOrCreateQuery({ sql: "SELECT id FROM a" })).instance;
    manager.noteReplicatedPosition(10n);
    await settle();
    assert.equal(other.isHibernated(), false);
    assert.equal(manager.getByHandle(handle)!.isHibernated(), true);
    assert.equal((await manager.getOrCreateQuery({ sql: ofC, handle })).instance.getCurrentOrderedRows().length, 1);
    manager.close();
  });

  it("adds up what a commit on both sides of a join leaves in the order it always did", async () => {
    for (const from of ["a JOIN b ON b.id = a.v", "a FULL JOIN b ON b.id = a.v"]) {
      const store = new SqliteShapeLogStore(":memory:");
      const manager = new LiveQueryManager({ store, snapshotProvider: provider({ lsn: 10n, rows: {
        a: [{ id: 1, v: 1 }, { id: 2, v: 2 }], b: [{ id: 1, v: 0 }, { id: 2, v: 9 }], c: [],
      } }) });
      const { instance } = await manager.getOrCreateQuery({
        sql: `SELECT SUM(CASE b.v WHEN 9 THEN 1e16::float8 WHEN 1 THEN 0.25::float8 ELSE 0::float8 END) AS s FROM ${from}`,
      });
      // 1e16 has to go before 0.25 comes twice, though that is for another key.
      manager.applyTransaction({ xid: 20, lsn: 20n, commitTimestampUs: 0n, changes: [
        { kind: "insert", relation: relations.a, newRow: { id: 3, v: 1 } },
        { kind: "delete", relation: relations.b, keyRow: null, oldRow: { id: 2, v: 9 } },
        { kind: "update", relation: relations.b, keyRow: null, oldRow: { id: 1, v: 0 }, newRow: { id: 1, v: 1 }, unchangedToastColumns: new Set() },
      ] });
      assert.equal(Number(instance.getCurrentOrderedRows()[0]!.s), 0.5, from);
      manager.close();
    }
  });

  for (const broken of [false, true]) {
    it(`puts a query it loaded by itself back to sleep when clients opened others meanwhile${broken ? ", if the disk lets it" : ""}`, async () => {
      let open!: () => void;
      let reading!: () => void;
      let armed = false;
      const gate = new Promise<void>((resolve) => { open = resolve; });
      const started = new Promise<void>((resolve) => { reading = resolve; });
      const base = provider(before());
      const reported: string[] = [];
      const { manager, store, handle } = await restartAsleep(ofC, {
        ...base,
        queryTableSnapshot: async (def) => {
          if (armed && def.table === "c") { reading(); await gate; }
          return base.queryTableSnapshot(def);
        },
      }, false, { maxActiveQueries: 1 });
      Object.assign(manager, { events: { storageError: (source: string) => reported.push(source) } });
      const internals = manager as unknown as { wakeRestoredQueries(): Promise<void> };
      const wake = internals.wakeRestoredQueries.bind(manager);
      let woken: Promise<void> | undefined;
      internals.wakeRestoredQueries = () => (woken ??= wake());
      armed = true;
      manager.noteReplicatedPosition(10n);
      await started;
      const other = (await manager.getOrCreateQuery({ sql: "SELECT id FROM a" })).instance;
      const instance = manager.getByHandle(handle)!;
      if (broken) {
        const { db } = store as unknown as { db: { exec(sql: string): void } };
        const hibernate = instance.hibernate.bind(instance);
        instance.hibernate = () => {
          db.exec("CREATE TEMP TRIGGER full BEFORE DELETE ON ivm_index_entries BEGIN SELECT RAISE(ABORT, 'full'); END");
          try { return hibernate(); } catch { throw diskFull(); } finally { db.exec("DROP TRIGGER full"); }
        };
      }
      open();
      await woken;
      assert.deepEqual(manager.listActiveHandles().sort(), (broken ? [other.handle, handle] : [other.handle]).sort());
      assert.deepEqual(reported, broken ? ["maintenance"] : []);
      assert.equal((await manager.getOrCreateQuery({ sql: ofC, handle })).instance.getCurrentOrderedRows().length, 1);
      manager.applyTransaction(insert("c", 99, 20n));
      manager.applyTransaction(insert("b", 99, 21n));
      assert.equal(manager.getByHandle(handle)!.getCurrentOrderedRows().length, 2);
      manager.close();
    });
  }

  it("gives up on a load when the commits since its snapshot take too long to apply", async () => {
    const rows = { a: Array.from({ length: 100 }, (_, i) => ({ id: i, v: 1 })), b: [{ id: 1, v: 0 }], c: [{ id: 1, v: 0 }] };
    const base = provider({ lsn: 10n, rows });
    let commits = 0;
    let lsn = 20;
    const store = new SqliteShapeLogStore(":memory:");
    const manager: LiveQueryManager = new LiveQueryManager({ store, ...waits, snapshotProvider: {
      ...base,
      queryTableSnapshot: async (def) => {
        const snap = await base.queryTableSnapshot(def);
        for (; def.table === "a" && commits > 0; commits--, lsn++) {
          manager.applyTransaction({ xid: lsn, lsn: BigInt(lsn), commitTimestampUs: 0n, changes: [{
            kind: "update", relation: relations.b, keyRow: null, oldRow: { id: 1, v: lsn - 20 }, newRow: { id: 1, v: lsn - 19 }, unchangedToastColumns: new Set(),
          }] });
        }
        return snap;
      },
    } });
    manager.noteReplicatedPosition(10n);
    await manager.getOrCreateQuery({ sql: ofC });
    const sql = "SELECT SUM(b.v) AS n FROM a JOIN b ON b.id = a.v";
    Object.assign(manager, { maxReplayMs: -1 }); // Any time at all is too long.
    commits = 2;
    await assert.rejects(manager.getOrCreateQuery({ sql }), (err: { statusCode?: number; message: string }) =>
      err.statusCode === 503 && /Too many changes to the query's rows/.test(err.message));
    rows.b = [{ id: 1, v: 2 }];
    commits = 1; // But one commit always gets through.
    const { instance } = await manager.getOrCreateQuery({ sql });
    assert.equal(Number(instance.getCurrentOrderedRows()[0]!.n), 300);
    assert.equal(manager.getInFlightWalBufferStats().totalBufferedBytes, 0);
    manager.close();
  });

  for (const how of ["by a client", "by itself after a restart"]) {
    for (const why of ["the commits since its snapshot take too long", "SQLite cannot write"]) {
      it(`keeps a query woken ${how} when ${why}`, async () => {
        const db = before();
        db.rows.a = [{ id: 1, v: 0 }];
        const base = provider(db);
        let act = () => {};
        const snapshots: SnapshotProvider = {
          ...base,
          queryTableSnapshot: async (def) => {
            const snap = await base.queryTableSnapshot(def);
            if (def.table === "a") act();
            return snap;
          },
        };
        // Ordered, so that what it publishes when it wakes is stored too.
        const sql = "SELECT a.id, a.v, b.v AS b FROM a LEFT JOIN b ON b.id = a.id ORDER BY a.id";
        let manager: LiveQueryManager;
        let store: SqliteShapeLogStore;
        let handle: string;
        if (how === "by a client") {
          store = new SqliteShapeLogStore(":memory:");
          manager = new LiveQueryManager({ store, ...waits, snapshotProvider: snapshots });
          manager.noteReplicatedPosition(10n);
          await manager.getOrCreateQuery({ sql: ofC });
          handle = (await manager.getOrCreateQuery({ sql })).instance.handle;
          assert.equal(manager.hibernateQuery(handle), true);
        } else {
          ({ manager, store, handle } = await restartAsleep(sql, snapshots));
        }
        const stored = store.readChunkRaw(handle, "-1", 100).rawJsonItems.join();
        const offset = store.getShapeMeta(handle)!.latestOffset;
        db.rows.a = [{ id: 1, v: 5 }];
        act = () => {
          act = () => {};
          for (const [xid, v] of [[20, 11], [21, 12]] as const) {
            manager.applyTransaction({ xid, lsn: BigInt(xid), commitTimestampUs: 0n, changes: [{
              kind: "update", relation: relations.b, keyRow: null, oldRow: { id: 1, v: v - 1 }, newRow: { id: 1, v }, unchangedToastColumns: new Set(),
            }] });
          }
          db.lsn = 21n;
          db.rows.b = [{ id: 1, v: 12 }];
        };
        const instance = manager.getByHandle(handle)!;
        const { applyTransaction } = instance;
        if (why === "SQLite cannot write") {
          instance.applyTransaction = (tx, ...rest) => {
            if (tx.xid === 21) throw diskFull();
            applyTransaction.call(instance, tx, ...rest);
          };
        } else {
          Object.assign(manager, { maxReplayMs: -1 });
        }
        if (how === "by a client") {
          await assert.rejects(manager.getOrCreateQuery({ sql, handle }), /disk is full|Too many changes/);
        } else {
          manager.noteReplicatedPosition(10n);
          await settle();
        }
        assert.equal(manager.getByHandle(handle), instance);
        assert.equal(instance.isHibernated(), true);
        assert.equal(store.isShapeRebuilding!(handle), true);
        assert.equal(store.getShapeMeta(handle)!.latestOffset, offset);
        assert.equal(instance.getLatestOffset(), offset);
        assert.equal(store.readChunkRaw(handle, "-1", 100).rawJsonItems.join(), stored);

        instance.applyTransaction = applyTransaction;
        manager.noteReplicatedPosition(21n);
        assert.equal((await manager.getOrCreateQuery({ sql, handle })).instance, instance);
        assert.deepEqual(instance.getCurrentOrderedRows(), [{ id: 1, v: 5, b: 12 }]);
        assert.equal(store.isShapeRebuilding!(handle), false);
        Object.assign(manager, { maxReplayMs: 500 });
        manager.applyTransaction({ xid: 30, lsn: 30n, commitTimestampUs: 0n, changes: [{
          kind: "update", relation: relations.b, keyRow: null, oldRow: { id: 1, v: 12 }, newRow: { id: 1, v: 13 }, unchangedToastColumns: new Set(),
        }] });
        assert.deepEqual(instance.getCurrentOrderedRows(), [{ id: 1, v: 5, b: 13 }]);
        manager.close();
      });
    }
  }

  for (const streamed of [true, false]) {
    it(`drops a query of one table that fails on a commit while it wakes${streamed ? ", read as a stream" : ""}`, async () => {
      const db = before();
      const base = provider(db);
      const failed: string[] = [];
      let act = () => {};
      const manager = new LiveQueryManager({
        store: new SqliteShapeLogStore(":memory:"),
        onQueryError: (handle) => failed.push(handle),
        snapshotProvider: {
          ...base,
          queryTableSnapshot: async (def) => {
            const snap = await base.queryTableSnapshot(def);
            act();
            return snap;
          },
          ...(streamed ? {
            queryTableSnapshotStream: async (def, onRows) => {
              const snap = await base.queryTableSnapshot(def);
              await onRows(snap.rows, snap);
              act();
              return snap;
            },
          } : {}),
        },
      });
      const sql = "SELECT SUM(v) AS n FROM b";
      const { instance } = await manager.getOrCreateQuery({ sql });
      assert.equal(manager.hibernateQuery(instance.handle), true);
      act = () => {
        act = () => {};
        manager.applyTransaction(insert("b", 2, 20n));
        instance.applyTransaction = () => { throw new Error("broken"); };
      };
      await assert.rejects(manager.getOrCreateQuery({ sql, handle: instance.handle }), /broken/);
      assert.equal(manager.getByHandle(instance.handle), undefined);
      assert.deepEqual(failed, [instance.handle]);
      manager.close();
    });
  }

  it("keeps a sleeping query when SQLite cannot write while it wakes", async () => {
    const base = provider(before());
    let act: (() => void) | undefined;
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new LiveQueryManager({ store, ...waits, snapshotProvider: {
      ...base,
      queryTableSnapshotStream: async (def, onRows) => {
        const snap = await base.queryTableSnapshot(def);
        await onRows(snap.rows, snap);
        if (def.table === "c") act?.();
        return snap;
      },
    } });
    manager.noteReplicatedPosition(10n);
    await manager.getOrCreateQuery({ sql: "SELECT a.id, b.v FROM a LEFT JOIN b ON b.id = a.id" });
    const { instance } = await manager.getOrCreateQuery({ sql: ofC });
    assert.equal(manager.hibernateQuery(instance.handle), true);
    act = () => {
      act = undefined;
      const { moveSharedView } = instance;
      instance.moveSharedView = () => { instance.moveSharedView = moveSharedView; throw diskFull(); };
      manager.applyTransaction(insert("b", 99, 20n));
    };
    const asked = { sql: ofC, handle: instance.handle };
    await assert.rejects(manager.getOrCreateQuery(asked), /disk is full/);
    assert.equal(act, undefined);
    const again = await manager.getOrCreateQuery(asked);
    assert.equal(again.instance, instance);
    assert.deepEqual(instance.getCurrentOrderedRows(), [{ id: 1, v: 10 }]);
    manager.applyTransaction(insert("c", 99, 21n));
    assert.equal(instance.getCurrentOrderedRows().length, 2);
    manager.close();
  });

  it("reads a shared table back in the order it had, so that sums come out the same", async () => {
    // Three of the four rows are deleted, during the load and after it.
    const values = ["-0.5", "1e16", "1.5", "0.5"];
    const sql = `SELECT SUM(CASE b.id ${values.map((v, i) => `WHEN ${i + 1} THEN (${v})::float8`).join(" ")} END) AS s FROM a JOIN b ON b.v = a.v`;
    const rows: Record<Table, RowData[]> = { a: [{ id: 1, v: 7 }], b: values.map((_, i) => ({ id: i + 1, v: 7 })), c: [{ id: 1, v: 7 }] };
    for (const gone of [[1, 2, 4], [2, 1, 4], [4, 2, 1], [1, 2, 3], [3, 2, 4]]) {
      const results: unknown[][] = [];
      for (const during of [true, false]) {
        const store = new SqliteShapeLogStore(":memory:");
        const base = provider({ lsn: 10n, rows });
        const act = () => manager.applyTransaction({ xid: 20, lsn: 20n, commitTimestampUs: 0n, changes: gone.map((id) => (
          { kind: "delete" as const, relation: relations.b, keyRow: null, oldRow: { id, v: 7 } })) });
        let armed = false;
        const manager: LiveQueryManager = new LiveQueryManager({ store, ...waits, snapshotProvider: {
          ...base,
          queryTableSnapshot: async (def) => {
            const snap = await base.queryTableSnapshot(def);
            if (armed && def.table === "a") act();
            return snap;
          },
        } });
        manager.noteReplicatedPosition(10n);
        await manager.getOrCreateQuery({ sql: "SELECT c.id, b.id AS b FROM c JOIN b ON b.v = c.v" });
        armed = during;
        const { instance } = await manager.getOrCreateQuery({ sql });
        if (!during) act();
        results.push(store.readChunkRaw(instance.handle, "-1", 100).rawJsonItems.map((raw) => JSON.parse(raw).value?.s).filter((v) => v !== undefined));
        manager.close();
      }
      assert.deepEqual(results[0], results[1], `rows ${gone} deleted`);
    }
  });

  it("reads a rewound index in the order of the index, whatever characters its rows have", () => {
    const store = new SqliteShapeLogStore(":memory:");
    const ivm = new SqliteIvmStateStore(store.getSharedSqliteHandle());
    // JavaScript sorts the emoji before U+FF5E, SQLite after it.
    const all = ["a", "\u{1F600}", "\uFF5E", "z", "é"].map((text) => JSON.stringify([text]));
    for (const json of all) ivm.addIndexEntryEncoded("before", 0, "k", json, json, 1, false);
    for (const json of all.slice(0, 2)) ivm.addIndexEntryEncoded("now", 0, "k", json, json, 1, false);
    ivm.addIndexEntryEncoded("now", 0, "k", '["new"]', '["new"]', 1, false);
    for (const json of all.slice(2)) ivm.addIndexEntryEncoded("query", 5, "k", json, json, 1, false);
    ivm.addIndexEntryEncoded("query", 5, "k", '["new"]', '["new"]', -1, false);
    assert.deepEqual(
      ivm.getIndexEntries("now", 0, "k", { handle: "query", indexId: 5 }),
      ivm.getIndexEntries("before", 0, "k")
    );
    store.close();
  });
});
