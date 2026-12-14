import { it } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { startElectricServer } from "../src/http/server.ts";
import { TransactionSpill } from "../src/pg/spill.ts";
import { PgOutputTransactionAssembler } from "../src/pg/ingestor.ts";
import { encodePgOutputMessage as encode } from "../src/pg/pgoutput.ts";
import type { CommittedTransaction, RelationInfo, WalChange } from "../src/types.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";

const relation: RelationInfo = {
  schema: "public",
  table: "items",
  oid: 1,
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
    { name: "body", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};
const def = { schema: "public", table: "items", replica: "default" as const };
const tx: CommittedTransaction = {
  xid: 47,
  commitRecordLsn: 20n,
  lsn: 21n,
  commitTimestampUs: 42n,
  changes: [],
  refetchTables: new Set(["public.items"]),
};
const row = (id: number, body = "v") => ({ id: String(id), body });
const insert = (id: number): WalChange => ({ kind: "insert", relation, newRow: row(id) });
const key = (id: number) => `"public"."items"/"${id}"`;
const start = (sqlitePath = ":memory:") =>
  startElectricServer({
    listenHttp: false,
    liveQueryRehydrateMode: "persisted",
    sqlitePath,
    snapshotProvider: {
      async queryTableSnapshot() {
        return { relation, lsn: 10n, rows: [row(0)] };
      },
    },
  });

it("spills the entire prefix, keeps the previous snapshot readable and publishes once", async () => {
  const s = await start();
  try {
    const shape = await s.shapeManager.getOrCreateShape(def);
    const filtered = await s.shapeManager.getOrCreateShape({ ...def, where: "id < 4" });
    const manager = s.liveQueryManager;
    const store = s.store as SqliteShapeLogStore;
    const before = store.getShapeStats(shape.handle);
    let ran = false;
    const a = new PgOutputTransactionAssembler({
      maxTransactionBytes: 1024,
      spillTransactions: true,
      async onTransaction(t, spill) {
        assert.ok(spill);
        const applying = manager.applySpilledTransaction(t, spill);
        const fresh = s.shapeManager.getOrCreateShape({ ...def, where: "id > 5000" });
        await new Promise<void>((resolve) => setImmediate(resolve));
        assert.deepEqual(store.getShapeStats(shape.handle), before);
        assert.equal(store.getRowState(shape.handle, key(1)), null);
        assert.equal(store.getAllRowStates(shape.handle).size, 1);
        assert.equal(store.readAfter(shape.handle, "0_inf", 10).entries.length, 0);
        assert.equal(store.readChunkRaw(shape.handle, "0_inf", 10).rawJsonItems.length, 0);
        assert.equal(store.compact(shape.handle).removedEntries, 0);
        assert.equal(store.getLastAppliedLsn() < t.lsn, true);
        await applying;
        await fresh;
        await manager.applySpilledTransaction(t, spill);
        ran = true;
      },
    });
    a.seedRelation(relation);
    await a.pushBinaryFrame(
      encode({ tag: "begin", xid: 47, finalLsn: 20n, commitTimestampUs: 42n })
    );
    for (let i = 1; i <= 1536; i++) {
      await a.pushBinaryFrame(
        encode({
          tag: "insert",
          relationOid: 1,
          newTuple: [
            { kind: "text", value: String(i) },
            { kind: "text", value: "v" },
          ],
        })
      );
    }
    await a.pushBinaryFrame(
      encode({ tag: "commit", commitLsn: 20n, endLsn: 21n, flags: 0, commitTimestampUs: 42n })
    );
    assert.ok(ran);
    for (const [handle, n] of [
      [shape.handle, 1536],
      [filtered.handle, 3],
    ] as const) {
      const entries = store.readAfter(handle, "0_inf", 2000).entries;
      assert.equal(entries.length, n);
      assert.equal(entries.filter((e) => e.headers.last).length, 1);
      assert.equal(entries.at(-1)?.offset, `21_${n - 1}`);
      assert.equal(store.getShapeStats(handle).rowCount, n + 1);
    }
  } finally {
    await s.stop();
  }
});

it("restores every row on a position failure, then replays mixed changes exactly like the normal path", async () => {
  const dir = mkdtempSync(join(tmpdir(), "staged-"));
  const file = join(dir, "db");
  let s = await start(file);
  const reference = await start();
  const spill = new TransactionSpill();
  try {
    const shape = await s.shapeManager.getOrCreateShape(def);
    const other = await reference.shapeManager.getOrCreateShape(def);
    const changes: WalChange[] = [
      {
        kind: "update",
        relation,
        oldRow: row(0),
        keyRow: null,
        newRow: row(5000),
        unchangedToastColumns: new Set(),
      },
      ...Array.from({ length: 1100 }, (_, i) => insert(i + 1)),
      {
        kind: "update",
        relation,
        oldRow: row(1),
        keyRow: null,
        newRow: { id: "1" },
        unchangedToastColumns: new Set(["body"]),
      },
      { kind: "delete", relation, oldRow: row(2), keyRow: null },
      {
        kind: "update",
        relation,
        oldRow: row(3),
        keyRow: null,
        newRow: row(3, "changed"),
        unchangedToastColumns: new Set(),
      },
    ];
    for (const c of changes) assert.ok(spill.append(c));
    reference.liveQueryManager.applyTransaction({ ...tx, refetchTables: undefined, changes });
    const store = s.store;
    const prev = store.getLastAppliedLsn();
    const save = store.setLastAppliedLsn.bind(store);
    store.setLastAppliedLsn = (...args) => {
      save(...args);
      throw Error("position failed");
    };
    await assert.rejects(s.liveQueryManager.applySpilledTransaction(tx, spill), /position failed/);
    assert.equal(store.getLastAppliedLsn(), prev);
    assert.deepEqual([...store.getAllRowStates(shape.handle).values()], [row(0)]);
    assert.equal(store.readAfter(shape.handle, "0_inf", 2000).entries.length, 0);
    store.setLastAppliedLsn = save;
    await s.liveQueryManager.applySpilledTransaction(tx, spill);
    await s.stop();
    s = await start(file);
    assert.ok(s.shapeManager.getShapeByHandle(shape.handle));
    assert.deepEqual(
      s.store.readAfter(shape.handle, "0_inf", 2000),
      reference.store.readAfter(other.handle, "0_inf", 2000)
    );
    assert.deepEqual(
      s.store.getAllRowStates(shape.handle),
      reference.store.getAllRowStates(other.handle)
    );
  } finally {
    spill.close();
    await s.stop();
    await reference.stop();
    rmSync(dir, { recursive: true, force: true });
  }
});

it("cancels between batches, without advancing the cursor or retaining staging locks", async () => {
  const s = await start();
  const spill = new TransactionSpill();
  try {
    const shape = await s.shapeManager.getOrCreateShape(def);
    const prev = s.store.getLastAppliedLsn();
    for (let i = 1; i <= 1200; i++) spill.append(insert(i));
    const ac = new AbortController();
    const applying = s.liveQueryManager.applySpilledTransaction(tx, spill, ac.signal);
    ac.abort();
    await assert.rejects(applying, /abort/i);
    assert.equal(s.store.getLastAppliedLsn(), prev);
    assert.deepEqual([...s.store.getAllRowStates(shape.handle).values()], [row(0)]);
    await s.liveQueryManager.applySpilledTransaction(tx, spill);
    assert.equal(s.store.getAllRowStates(shape.handle).size, 1201);
  } finally {
    spill.close();
    await s.stop();
  }
});

it("reopens a store interrupted before publication with no pending log or row changes", async () => {
  const dir = mkdtempSync(join(tmpdir(), "staged-reopen-"));
  try {
    const file = join(dir, "store.sqlite");
    const s = await start(file);
    const shape = await s.shapeManager.getOrCreateShape(def);
    const handle = shape.handle;
    await s.stop();
    const w = new SqliteShapeLogStore(file);
    const original = w.getShapeStats(handle);
    const old = w.getLastAppliedLsn();
    const pending = w.beginPending(handle, 21n, false);
    const message = {
      key: key(0),
      value: row(0, "updated"),
      headers: { operation: "update" as const },
      offset: "21_0" as const,
    };
    w.appendBatch(
      handle,
      [{ txOffset: 21n, opOffset: 0, offset: "21_0", key: key(0), operation: "update", message }],
      [
        { kind: "upsert", key: key(0), row: row(0, "updated") },
        { kind: "upsert", key: key(1), row: row(1) },
      ],
      "21_0",
      { pending }
    );
    assert.deepEqual(w.getRowState(handle, key(0)), row(0));
    assert.equal(w.getRowState(handle, key(1)), null);
    w.close();
    const restored = new SqliteShapeLogStore(file);
    try {
      assert.deepEqual(restored.getShapeStats(handle), original);
      assert.equal(restored.getLastAppliedLsn(), old);
      assert.deepEqual([...restored.getAllRowStates(handle).values()], [row(0)]);
      assert.equal(restored.readAfter(handle, "0_inf", 10).entries.length, 0);
    } finally {
      restored.close();
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

it("falls back as one unit when truncation follows a spilled prefix", async () => {
  let commits = 0;
  const a = new PgOutputTransactionAssembler({
    maxTransactionBytes: 1,
    spillTransactions: true,
    onTransaction(t, spill) {
      commits++;
      assert.equal(spill, undefined);
      assert.deepEqual(t.changes, []);
      assert.deepEqual(t.refetchTables, new Set(["public.items", "public.other"]));
    },
  });
  a.seedRelation(relation);
  a.seedRelation({ ...relation, oid: 2, table: "other" });
  await a.pushBinaryFrame(encode({ tag: "begin", xid: 47, finalLsn: 20n, commitTimestampUs: 42n }));
  await a.pushBinaryFrame(
    encode({
      tag: "insert",
      relationOid: 1,
      newTuple: [
        { kind: "text", value: "1" },
        { kind: "text", value: "a" },
      ],
    })
  );
  await a.pushBinaryFrame(
    encode({
      tag: "truncate",
      relationOids: [2],
      cascade: false,
      restartIdentity: false,
      options: 0,
    })
  );
  await a.pushBinaryFrame(
    encode({ tag: "commit", commitLsn: 20n, endLsn: 21n, flags: 0, commitTimestampUs: 42n })
  );
  assert.equal(commits, 1);
});

it("isolates a failed evaluation and continues healthy subscriptions", async () => {
  const s = await start();
  const spill = new TransactionSpill();
  try {
    const ok = await s.shapeManager.getOrCreateShape(def);
    const broken = await s.shapeManager.getOrCreateShape({ ...def, where: "id > 0" });
    const inst = s.liveQueryManager.getByHandle(broken.handle)!;
    Object.defineProperty(inst, "evaluateStatelessRow", {
      value() {
        throw Error("broken filter");
      },
    });
    for (let i = 1; i <= 600; i++) spill.append(insert(i));
    await s.liveQueryManager.applySpilledTransaction(tx, spill);
    assert.ok(broken.isInvalidated);
    assert.equal(s.store.getShapeMeta(broken.handle), null);
    assert.equal(s.store.getAllRowStates(ok.handle).size, 601);
    assert.equal(s.store.getLastAppliedLsn(), tx.lsn);
  } finally {
    spill.close();
    await s.stop();
  }
});
