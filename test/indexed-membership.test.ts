import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { it } from "node:test";
import { computeShapeKey } from "../src/engine/key.ts";
import { LiveQueryManager } from "../src/live/live-query-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { RelationInfo, RowData, SnapshotProvider, WalChange } from "../src/types.ts";

function relation(oid: number, table: string, name: string): RelationInfo {
  return {
    oid, schema: "public", table, replicaIdentity: "f",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
      { name, typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    ],
  };
}
const children = relation(1, "children", "parent_id");
const parents = relation(2, "parents", "owner");
const where = "parent_id IN (SELECT id FROM parents WHERE owner = 1)";
const sql = `SELECT id FROM children WHERE ${where}`;
const provider: SnapshotProvider = {
  async queryTableSnapshot({ table }) {
    return table === "children"
      ? { relation: children, lsn: 10n, rows: [
          { id: "1", parent_id: "10" }, { id: "2", parent_id: "10" },
          { id: "3", parent_id: "20" }, { id: "4", parent_id: null },
        ] }
      : { relation: parents, lsn: 10n, rows: [
          { id: "10", owner: "1" }, { id: "20", owner: "2" },
        ] };
  },
};

it("indexes positive IN by membership key and matches the general evaluator across mixed commits", async () => {
  const store = new SqliteShapeLogStore(":memory:");
  const manager = new LiveQueryManager({ store, snapshotProvider: provider });
  try {
    const { instance } = await manager.getOrCreateQuery({ sql });
    const { instance: reference } = await manager.getOrCreateQuery({ sql: sql + " OR false" });
    const signature = (handle: string) => manager.getIvmStore().getQueryState(handle)?.planSignature;
    assert.match(signature(instance.handle)!, /D1;SJ2:inner/);
    assert.doesNotMatch(signature(reference.handle)!, /D1;SJ2/);
    const check = (ids: number[]) => {
      assert.deepEqual(instance.getCurrentOrderedRows(), ids.map(id => ({ id })));
      assert.deepEqual(instance.getCurrentOrderedRows(), reference.getCurrentOrderedRows());
    };
    check([1, 2]);
    const update = (relation: RelationInfo, oldRow: RowData, newRow: RowData): WalChange => ({
      kind: "update", relation, oldRow, newRow, keyRow: null, unchangedToastColumns: new Set(),
    });
    manager.applyTransaction({
      xid: 11, lsn: 11n, commitTimestampUs: 11n,
      changes: [
        update(parents, { id: "10", owner: "1" }, { id: "10", owner: "2" }),
        update(parents, { id: "20", owner: "2" }, { id: "20", owner: "1" }),
        update(children, { id: "2", parent_id: "10" }, { id: "2", parent_id: "20" }),
        update(children, { id: "4", parent_id: null }, { id: "4", parent_id: "20" }),
      ],
    });
    check([2, 3, 4]);
    manager.applyTransaction({
      xid: 12, lsn: 12n, commitTimestampUs: 12n,
      changes: [{ kind: "delete", relation: parents, oldRow: { id: "20", owner: "1" }, keyRow: null }],
    });
    check([]);
  } finally {
    manager.close();
    store.close();
  }
});

it("shares one child index across owners and retains it when one shape leaves", async () => {
  const store = new SqliteShapeLogStore(":memory:");
  let snapshots = 0;
  const manager = new LiveQueryManager({
    store,
    snapshotProvider: {
      async queryTableSnapshot(def) {
        if (def.table === "children") snapshots++;
        return provider.queryTableSnapshot(def);
      },
    },
  });
  try {
    const def = { schema: "public", table: "children", replica: "default" } as const;
    const { instance: first } = await manager.getOrCreateShape({ ...def, where });
    const { instance: second } = await manager.getOrCreateShape({ ...def, where: where.replace("= 1", "= 2") });
    assert.equal(snapshots, 1);
    const ids = (handle: string) => [...store.getAllRowStates(handle).values()].map(row => row.id).sort();
    manager.applyTransaction({
      xid: 11, lsn: 11n, commitTimestampUs: 11n,
      changes: [{
        kind: "update", relation: children, keyRow: null, unchangedToastColumns: new Set(),
        oldRow: { id: "2", parent_id: "10" }, newRow: { id: "2", parent_id: "20" },
      }],
    });
    assert.deepEqual(ids(first.handle), ["1"]);
    assert.deepEqual(ids(second.handle), ["2", "3"]);
    assert.ok(manager.deleteShape({ handle: first.handle }));
    manager.applyTransaction({
      xid: 12, lsn: 12n, commitTimestampUs: 12n,
      changes: [{ kind: "insert", relation: children, newRow: { id: "5", parent_id: "20" } }],
    });
    assert.deepEqual(ids(second.handle), ["2", "3", "5"]);
  } finally {
    manager.close();
    store.close();
  }
});

it("keeps both updates when two children swap matching parents in one commit", async () => {
  const store = new SqliteShapeLogStore(":memory:");
  const manager = new LiveQueryManager({ store, snapshotProvider: provider });
  try {
    const { instance } = await manager.getOrCreateShape({
      schema: "public", table: "children", replica: "default",
      where: "parent_id IN (SELECT id FROM parents)",
    });
    const offset = store.getShapeMeta(instance.handle)!.latestOffset;
    const move = (id: string, from: string, to: string): WalChange => ({
      kind: "update", relation: children, keyRow: null, unchangedToastColumns: new Set(),
      oldRow: { id, parent_id: from }, newRow: { id, parent_id: to },
    });
    manager.applyTransaction({
      xid: 11, lsn: 11n, commitTimestampUs: 11n,
      changes: [move("1", "10", "20"), move("3", "20", "10")],
    });
    const edits = store.readChunk(instance.handle, offset, 10).entries;
    assert.equal(edits.length, 2);
    assert.ok(edits.every(e => "value" in e && e.headers.operation === "update"));
    const rows = [...store.getAllRowStates(instance.handle).values()];
    assert.deepEqual(rows.map(r => r.parent_id), ["20", "10", "10"]);
  } finally {
    manager.close();
    store.close();
  }
});

it("leaves negation, correlation, non-key projections and other operators on the general path", async () => {
  const store = new SqliteShapeLogStore(":memory:");
  const manager = new LiveQueryManager({ store, snapshotProvider: provider });
  try {
    for (const predicate of [
      "NOT (" + where + ")",
      "id > 0 AND (" + where + " OR id = 4)",
      where + " AND id IN (SELECT id FROM parents)",
      "parent_id IN (SELECT owner FROM parents)",
      "parent_id > ANY (SELECT id FROM parents)",
      "parent_id IN (SELECT id FROM parents WHERE parents.owner = children.id)",
    ]) {
      const { instance } = await manager.getOrCreateQuery({ sql: "SELECT id FROM children WHERE " + predicate });
      const plan = manager.getIvmStore().getQueryState(instance.handle)!.planSignature!;
      assert.doesNotMatch(plan, /D1;SJ2/, predicate);
    }
  } finally {
    manager.close();
    store.close();
  }
});

const restoreCases = [where, `${where} AND id > 0`].flatMap(predicate =>
  ["indexed", "legacy", "unsigned"].map(version => ({ predicate, version }))
);
for (const { predicate, version } of restoreCases) {
  it(`restores ${version} ${predicate} without a snapshot or handle change`, async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "indexed-membership-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));
    const file = join(dir, "state.db");
    const def = { schema: "public", table: "children", where: predicate, replica: "default" } as const;
    const store = new SqliteShapeLogStore(file);
    const manager = new LiveQueryManager({ store, snapshotProvider: provider });
    let handle: string;
    try {
      // OR false produces the old summary and left join. Store the equivalent
      // IN predicate over those B-trees to simulate the previous release.
      const { instance } = await manager.getOrCreateShape(
        version === "indexed" ? def : { ...def, where: predicate + " OR false" }
      );
      handle = instance.handle;
      const ivm = manager.getIvmStore();
      const state = ivm.getQueryState(handle)!;
      if (version !== "indexed") {
        assert.equal(state.planSignature, "v5:R1;J2:left");
        const queryKey = computeShapeKey(def);
        store.getSharedSqliteHandle().db.prepare(
          "UPDATE shapes SET definition_json = ?, shape_key = ? WHERE handle = ?"
        ).run(JSON.stringify(def), queryKey, handle);
        ivm.saveQueryState({ ...state, queryKey, planSignature: version === "legacy" ? state.planSignature : undefined });
      }
    } finally {
      manager.close();
      store.close();
    }
    const reopened = new SqliteShapeLogStore(file);
    const next = new LiveQueryManager({
      store: reopened,
      snapshotProvider: { async queryTableSnapshot() { throw new Error("unexpected snapshot"); } },
    });
    try {
      await next.ensureRehydrated();
      assert.equal((await next.getOrCreateShape(def)).instance.handle, handle);
      assert.equal(next.getIvmStore().getQueryState(handle)?.planSignature?.split("__sjoin__")[0],
        version === "indexed" ? "v5:D1;SJ2:inner:" : "v5:R1;J2:left");
      assert.equal(reopened.getAllRowStates(handle).size, 2);
      next.applyTransaction({
        xid: 12, lsn: 12n, commitTimestampUs: 12n,
        changes: [{ kind: "delete", relation: parents, oldRow: { id: "10", owner: "1" }, keyRow: null }],
      });
      assert.ok(next.getByHandle(handle));
      assert.equal(reopened.getAllRowStates(handle).size, 0);
    } finally {
      next.close();
      reopened.close();
    }
  });
}

it("partitions membership by parent owner across moves, restart and key-only deletes", async (t) => {
  const dir = mkdtempSync(join(tmpdir(), "membership-owner-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const file = join(dir, "state.db");
  const def = { schema: "public", table: "children", replica: "default", where } as const;
  const store = new SqliteShapeLogStore(file);
  const manager = new LiveQueryManager({
    store,
    snapshotProvider: {
      async getRelationInfo(_schema, table) { return table === "parents" ? parents : children; },
      async queryTableSnapshot(snapshot) {
        if (snapshot.table === "parents") assert.match(snapshot.where!, /"owner"/);
        return provider.queryTableSnapshot(snapshot);
      },
    },
  });
  let handle: string;
  try {
    handle = (await manager.getOrCreateShape(def)).instance.handle;
    const ivm = manager.getIvmStore();
    assert.ok(ivm.getBaseRow(handle, "public.parents", "PK|D:10"));
    assert.equal(ivm.getBaseRow(handle, "public.parents", "PK|D:20"), null);
    manager.applyTransaction({
      xid: 11, lsn: 11n, commitTimestampUs: 11n,
      changes: [
        { kind: "update", relation: parents, oldRow: { id: "10", owner: "1" },
          newRow: { id: "10", owner: "2" }, keyRow: null, unchangedToastColumns: new Set() },
        { kind: "update", relation: parents, oldRow: { id: "20", owner: "2" },
          newRow: { id: "20", owner: "1" }, keyRow: null, unchangedToastColumns: new Set() },
      ],
    });
    assert.equal(ivm.getBaseRow(handle, "public.parents", "PK|D:10"), null);
    assert.ok(ivm.getBaseRow(handle, "public.parents", "PK|D:20"));
    assert.deepEqual([...store.getAllRowStates(handle).values()].map(r => r.id), ["3"]);
  } finally {
    manager.close();
    store.close();
  }
  const reopened = new SqliteShapeLogStore(file);
  const next = new LiveQueryManager({
    store: reopened,
    snapshotProvider: { async queryTableSnapshot() { throw new Error("unexpected snapshot"); } },
  });
  try {
    await next.ensureRehydrated();
    assert.equal((await next.getOrCreateShape(def)).instance.handle, handle);
    next.applyTransaction({
      xid: 12, lsn: 12n, commitTimestampUs: 12n,
      changes: [
        { kind: "delete", relation: parents, keyRow: { id: "10" }, oldRow: null },
        { kind: "delete", relation: parents, keyRow: { id: "20" }, oldRow: null },
      ],
    });
    assert.ok(next.getByHandle(handle));
    assert.equal(reopened.getAllRowStates(handle).size, 0);
  } finally {
    next.close();
    reopened.close();
  }
});

const noteColumn = { name: "note", typeName: "text", typeOid: 25, typeMod: -1, isKey: false };

it("keeps parent rows when a move could need an unchanged TOAST column", async () => {
  // Without REPLICA IDENTITY FULL the WAL does not carry the whole old row, so an unchanged
  // TOAST value of a row that moves in can only come from a stored copy: every parent is kept.
  const withNote: RelationInfo = { ...parents, replicaIdentity: "d", columns: [...parents.columns, noteColumn] };
  const store = new SqliteShapeLogStore(":memory:");
  const note = "x".repeat(3000);
  const manager = new LiveQueryManager({
    store,
    snapshotProvider: {
      async getRelationInfo(_schema, table) { return table === "parents" ? withNote : children; },
      async queryTableSnapshot(snapshot) {
        if (snapshot.table !== "parents") return provider.queryTableSnapshot(snapshot);
        assert.equal(snapshot.where, undefined);
        return { relation: withNote, lsn: 10n, rows: [{ id: "10", owner: "2", note }] };
      },
    },
  });
  try {
    const { instance } = await manager.getOrCreateShape({
      schema: "public", table: "children", replica: "default",
      where: "parent_id IN (SELECT id FROM parents WHERE owner = 1 AND note IS NOT NULL)",
    });
    assert.equal(store.getAllRowStates(instance.handle).size, 0);
    manager.applyTransaction({
      xid: 11, lsn: 11n, commitTimestampUs: 11n,
      changes: [{ kind: "update", relation: withNote, oldRow: { id: "10", owner: "2" },
        newRow: { id: "10", owner: "1" }, keyRow: null, unchangedToastColumns: new Set(["note"]) }],
    });
    assert.equal(store.getAllRowStates(instance.handle).size, 2);
  } finally {
    manager.close();
    store.close();
  }
});

it("partitions TOAST-capable parents by owner under REPLICA IDENTITY FULL", async (t) => {
  // Postgres logs the whole old row under REPLICA IDENTITY FULL, unchanged TOAST values
  // included, and the ingestor copies them into the new row. A parent of another owner is
  // therefore not kept, and still moves in complete.
  const withNote: RelationInfo = { ...parents, columns: [...parents.columns, noteColumn] };
  const keep = "keep" + "x".repeat(3000);
  const drop = "drop" + "x".repeat(3000);
  const dir = mkdtempSync(join(tmpdir(), "membership-toast-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const file = join(dir, "state.db");
  const def = {
    schema: "public", table: "children", replica: "default",
    where: "parent_id IN (SELECT id FROM parents WHERE owner = 1 AND note LIKE 'keep%')",
  } as const;
  const ids = (s: SqliteShapeLogStore, handle: string) =>
    [...s.getAllRowStates(handle).values()].map(r => r.id).sort();
  // What the ingestor hands over for `UPDATE parents SET owner = .. WHERE id = ..`.
  const move = (id: string, from: string, to: string, note: string): WalChange => ({
    kind: "update", relation: withNote, oldRow: { id, owner: from, note },
    newRow: { id, owner: to, note }, keyRow: null, unchangedToastColumns: new Set(["note"]),
  });
  const store = new SqliteShapeLogStore(file);
  const manager = new LiveQueryManager({
    store,
    snapshotProvider: {
      async getRelationInfo(_schema, table) { return table === "parents" ? withNote : children; },
      async queryTableSnapshot(snapshot) {
        if (snapshot.table !== "parents") return provider.queryTableSnapshot(snapshot);
        assert.match(snapshot.where!, /"owner"/);
        return { relation: withNote, lsn: 10n, rows: [{ id: "10", owner: "1", note: keep }] };
      },
    },
  });
  let handle: string;
  try {
    handle = (await manager.getOrCreateShape(def)).instance.handle;
    const ivm = manager.getIvmStore();
    assert.deepEqual(ids(store, handle), ["1", "2"]);
    assert.equal(ivm.getBaseRow(handle, "public.parents", "PK|D:20"), null);
    // Parent 20 moves in with its note untouched, parent 10 moves out.
    manager.applyTransaction({
      xid: 11, lsn: 11n, commitTimestampUs: 11n,
      changes: [move("20", "2", "1", keep), move("10", "1", "2", keep)],
    });
    assert.deepEqual(ids(store, handle), ["3"]);
    assert.equal((ivm.getBaseRow(handle, "public.parents", "PK|D:20") as RowData).note, keep);
    assert.equal(ivm.getBaseRow(handle, "public.parents", "PK|D:10"), null);
    // A parent of another owner changes without moving: not kept, nothing sent.
    manager.applyTransaction({
      xid: 12, lsn: 12n, commitTimestampUs: 12n,
      changes: [{ kind: "update", relation: withNote, oldRow: { id: "10", owner: "2", note: keep },
        newRow: { id: "10", owner: "2", note: drop }, keyRow: null, unchangedToastColumns: new Set() }],
    });
    assert.equal(ivm.getBaseRow(handle, "public.parents", "PK|D:10"), null);
    assert.deepEqual(ids(store, handle), ["3"]);
    // It moves back in with the note the subquery refuses: its children stay out.
    manager.applyTransaction({
      xid: 13, lsn: 13n, commitTimestampUs: 13n, changes: [move("10", "2", "1", drop)],
    });
    assert.deepEqual(ids(store, handle), ["3"]);
    // The note alone changes: now its children come in.
    manager.applyTransaction({
      xid: 14, lsn: 14n, commitTimestampUs: 14n,
      changes: [{ kind: "update", relation: withNote, oldRow: { id: "10", owner: "1", note: drop },
        newRow: { id: "10", owner: "1", note: keep }, keyRow: null, unchangedToastColumns: new Set() }],
    });
    assert.deepEqual(ids(store, handle), ["1", "2", "3"]);
  } finally {
    manager.close();
    store.close();
  }
  const reopened = new SqliteShapeLogStore(file);
  const next = new LiveQueryManager({
    store: reopened,
    snapshotProvider: { async queryTableSnapshot() { throw new Error("unexpected snapshot"); } },
  });
  try {
    await next.ensureRehydrated();
    assert.equal((await next.getOrCreateShape(def)).instance.handle, handle);
    next.applyTransaction({
      xid: 15, lsn: 15n, commitTimestampUs: 15n,
      changes: [move("20", "1", "2", keep), move("10", "1", "3", keep)],
    });
    assert.ok(next.getByHandle(handle));
    assert.deepEqual(ids(reopened, handle), []);
  } finally {
    next.close();
    reopened.close();
  }
});

// An inherited property such as constructor must never count as a WAL value.
it("starts the shape over when a parent moves in and its unchanged TOAST value is unknown", async () => {
  // A table that lost REPLICA IDENTITY FULL after the shape was planned: the WAL has no old
  // row, and the parent was never kept. The value cannot be known, so the shape must not
  // go on with a row that has a hole in it.
  const withNote: RelationInfo = { ...parents, columns: [...parents.columns, { ...noteColumn, name: "constructor" }] };
  const store = new SqliteShapeLogStore(":memory:");
  const errors: string[] = [];
  const manager = new LiveQueryManager({
    store,
    onQueryError: (_handle, error) => errors.push(error.message),
    snapshotProvider: {
      async getRelationInfo(_schema, table) { return table === "parents" ? withNote : children; },
      async queryTableSnapshot(snapshot) {
        if (snapshot.table !== "parents") return provider.queryTableSnapshot(snapshot);
        return { relation: withNote, lsn: 10n, rows: [] };
      },
    },
  });
  try {
    const { instance } = await manager.getOrCreateShape({
      schema: "public", table: "children", replica: "default",
      where: "parent_id IN (SELECT id FROM parents WHERE owner = 1 AND constructor IS NOT NULL)",
    });
    manager.applyTransaction({
      xid: 11, lsn: 11n, commitTimestampUs: 11n,
      changes: [{ kind: "update", relation: withNote, oldRow: null,
        newRow: { id: "10", owner: "1" }, keyRow: null, unchangedToastColumns: new Set(["constructor"]) }],
    });
    assert.equal(manager.getByHandle(instance.handle), undefined);
    assert.equal(errors.length, 1);
    assert.match(errors[0]!, /unchanged TOAST value/);
  } finally {
    manager.close();
    store.close();
  }
});

it("starts the shape over when a key change moves a parent in with only its old key known", async () => {
  // The same lost identity, but the update also changes the primary key, so the WAL carries
  // the old key and nothing else. The columns the key row lacks must not be read as NULL.
  const withNote: RelationInfo = { ...parents, columns: [...parents.columns, { ...noteColumn, name: "constructor" }] };
  const store = new SqliteShapeLogStore(":memory:");
  const errors: string[] = [];
  const manager = new LiveQueryManager({
    store,
    onQueryError: (_handle, error) => errors.push(error.message),
    snapshotProvider: {
      async getRelationInfo(_schema, table) { return table === "parents" ? withNote : children; },
      async queryTableSnapshot(snapshot) {
        if (snapshot.table !== "parents") return provider.queryTableSnapshot(snapshot);
        return { relation: withNote, lsn: 10n, rows: [] };
      },
    },
  });
  try {
    const { instance } = await manager.getOrCreateShape({
      schema: "public", table: "children", replica: "default",
      where: "parent_id IN (SELECT id FROM parents WHERE owner = 1 AND constructor IS NULL)",
    });
    manager.applyTransaction({
      xid: 11, lsn: 11n, commitTimestampUs: 11n,
      changes: [{ kind: "update", relation: withNote, oldRow: null, keyRow: { id: "10" },
        newRow: { id: "11", owner: "1" }, unchangedToastColumns: new Set(["constructor"]) }],
    });
    assert.equal(manager.getByHandle(instance.handle), undefined);
    assert.equal(errors.length, 1);
    assert.match(errors[0]!, /unchanged TOAST value/);
  } finally {
    manager.close();
    store.close();
  }
});

it("filters indexed matches after parent moves and child edits in the same commit", async () => {
  const store = new SqliteShapeLogStore(":memory:");
  const manager = new LiveQueryManager({ store, snapshotProvider: provider });
  try {
    const query = `SELECT id FROM children WHERE id > 1 AND (${where} AND id < 5)`;
    const { instance } = await manager.getOrCreateQuery({ sql: query });
    const { instance: reference } = await manager.getOrCreateQuery({ sql: query + " OR false" });
    assert.match(manager.getIvmStore().getQueryState(instance.handle)!.planSignature!, /D1;SJ2:inner/);
    const check = (ids: number[]) => {
      assert.deepEqual(instance.getCurrentOrderedRows(), ids.map(id => ({ id })));
      assert.deepEqual(instance.getCurrentOrderedRows(), reference.getCurrentOrderedRows());
    };
    check([2]);
    const update = (relation: RelationInfo, oldRow: RowData, newRow: RowData): WalChange => ({
      kind: "update", relation, oldRow, newRow, keyRow: null, unchangedToastColumns: new Set(),
    });
    manager.applyTransaction({
      xid: 11, lsn: 11n, commitTimestampUs: 1n,
      changes: [
        update(parents, { id: "20", owner: "2" }, { id: "20", owner: "1" }),
        update(children, { id: "4", parent_id: null }, { id: "4", parent_id: "20" }),
        update(children, { id: "2", parent_id: "10" }, { id: "5", parent_id: "10" }),
      ],
    });
    check([3, 4]);
  } finally {
    manager.close();
    store.close();
  }
});
