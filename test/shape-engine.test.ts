import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type {
  CommittedTransaction,
  RelationInfo,
  RowData,
  ShapeDefinition,
  SnapshotProvider,
  TableSnapshot,
} from "../src/types.ts";

const tasksRel: RelationInfo = {
  oid: 9001,
  schema: "public",
  table: "tasks",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "project_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "secret_notes", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

function makeSnapshotProvider(
  initialRows: RowData[],
  lsn = 100n,
  delayMs = 0
): { provider: SnapshotProvider; getCallCount: () => number } {
  let calls = 0;
  return {
    getCallCount: () => calls,
    provider: {
      async queryTableSnapshot(_def: ShapeDefinition): Promise<TableSnapshot> {
        calls++;
        if (delayMs > 0) {
          await new Promise((r) => setTimeout(r, delayMs));
        }
        return {
          relation: tasksRel,
          lsn,
          rows: initialRows.map((r) => ({ ...r })),
        };
      },
    },
  };
}

describe("ShapeEngine: snapshots, move-in/out, replica modes, and projections", () => {
  it("coalesces concurrent snapshot requests and deduplicates WAL at the snapshot LSN seam", async () => {
    const { provider, getCallCount } = makeSnapshotProvider(
      [{ id: "1", project_id: "p1", title: "Initial", secret_notes: "s1" }],
      100n,
      40
    );
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new ShapeManager({ store, snapshotProvider: provider });

    const def: ShapeDefinition = {
      schema: "public",
      table: "tasks",
      where: "project_id = 'p1'",
      replica: "default",
    };

    // Launch 10 concurrent getOrCreateShape calls
    const pendingPromises = Array.from({ length: 10 }, () =>
      manager.getOrCreateShape(def)
    );

    // While snapshot (at LSN 100) is in flight, inject:
    // 1) An already-included commit at LSN 90 (MUST be skipped!)
    // 2) A brand-new commit at LSN 110 (MUST be replayed onto the shape!)
    // Wait for the snapshot query itself to start: a commit applied before it would be
    // visible to a real snapshot, which the mock's fixed LSN 100 does not model. A fixed
    // 10 ms sleep lost that race on a busy machine.
    while (getCallCount() === 0) await new Promise((r) => setImmediate(r));
    manager.applyTransaction({
      xid: 1,
      lsn: 90n,
      commitTimestampUs: 1000n,
      changes: [
        {
          kind: "insert",
          relation: tasksRel,
          newRow: { id: "1", project_id: "p1", title: "Initial", secret_notes: "s1" },
        },
      ],
    });
    manager.applyTransaction({
      xid: 2,
      lsn: 110n,
      commitTimestampUs: 2000n,
      changes: [
        {
          kind: "insert",
          relation: tasksRel,
          newRow: { id: "2", project_id: "p1", title: "In-flight WAL row", secret_notes: "s2" },
        },
      ],
    });

    const shapes = await Promise.all(pendingPromises);
    assert.equal(getCallCount(), 1, "Expected exactly 1 Postgres snapshot query");
    assert.equal(new Set(shapes.map((s) => s.handle)).size, 1);

    const read = shapes[0]!.readAfter("-1", 100);
    assert.ok(read);
    assert.equal(read.entries.length, 2);
    assert.equal(read.entries[0]!.value.id, "1");
    assert.equal(read.entries[1]!.value.id, "2");
  });

  it("converts UPDATEs entering or leaving a WHERE filter into INSERT and DELETE (even with REPLICA IDENTITY DEFAULT)", async () => {
    const { provider } = makeSnapshotProvider(
      [{ id: "10", project_id: "p1", title: "Task Ten", secret_notes: "n" }],
      50n
    );
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new ShapeManager({ store, snapshotProvider: provider });

    const shapeP1 = await manager.getOrCreateShape({
      schema: "public",
      table: "tasks",
      where: "project_id = $1",
      params: { 1: "p1" },
      replica: "default",
    });
    const shapeP2 = await manager.getOrCreateShape({
      schema: "public",
      table: "tasks",
      where: "project_id = $1",
      params: { 1: "p2" },
      replica: "default",
    });

    const p1SnapOffset = shapeP1.currentOffset;
    const p2SnapOffset = shapeP2.currentOffset;

    // Move row 10 from project 'p1' -> 'p2' WITHOUT oldRow (`REPLICA IDENTITY DEFAULT`!)
    const moveTx: CommittedTransaction = {
      xid: 10,
      lsn: 200n,
      commitTimestampUs: 5000n,
      changes: [
        {
          kind: "update",
          relation: tasksRel,
          oldRow: null,
          keyRow: null,
          newRow: {
            id: "10",
            project_id: "p2",
            title: "Task Ten Moved",
            secret_notes: "n",
          },
          unchangedToastColumns: new Set(),
        },
      ],
    };
    manager.applyTransaction(moveTx);

    const p1Delta = shapeP1.readAfter(p1SnapOffset, 10)!;
    assert.equal(p1Delta.entries.length, 1);
    assert.equal(p1Delta.entries[0]!.headers.operation, "delete");
    assert.deepEqual(p1Delta.entries[0]!.value, { id: "10" });

    const p2Delta = shapeP2.readAfter(p2SnapOffset, 10)!;
    assert.equal(p2Delta.entries.length, 1);
    assert.equal(p2Delta.entries[0]!.headers.operation, "insert");
    assert.equal(p2Delta.entries[0]!.value.title, "Task Ten Moved");
  });

  it("enforces column projection, suppresses updates to unselected columns, and supports replica=full old_value", async () => {
    const { provider } = makeSnapshotProvider(
      [{ id: "5", project_id: "p1", title: "Original", secret_notes: "top_secret" }],
      10n
    );
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new ShapeManager({ store, snapshotProvider: provider });

    // Request `id` + `title` (`secret_notes` must never leak!)
    const projectedShape = await manager.getOrCreateShape({
      schema: "public",
      table: "tasks",
      columns: ["id", "title"],
      replica: "default",
    });

    const fullReplicaShape = await manager.getOrCreateShape({
      schema: "public",
      table: "tasks",
      replica: "full",
    });

    const initialProjected = projectedShape.readAfter("-1", 10)!;
    assert.deepEqual(initialProjected.entries[0]!.value, {
      id: "5",
      title: "Original",
    });
    assert.equal("secret_notes" in initialProjected.entries[0]!.value, false);

    const baseProjOffset = projectedShape.currentOffset;
    const baseFullOffset = fullReplicaShape.currentOffset;

    // Update ONLY `secret_notes` -> projectedShape should emit 0 messages!
    manager.applyTransaction({
      xid: 20,
      lsn: 30n,
      commitTimestampUs: 1000n,
      changes: [
        {
          kind: "update",
          relation: tasksRel,
          oldRow: null,
          keyRow: null,
          newRow: {
            id: "5",
            project_id: "p1",
            title: "Original",
            secret_notes: "rotated_secret",
          },
          unchangedToastColumns: new Set(),
        },
      ],
    });

    assert.equal(projectedShape.readAfter(baseProjOffset, 10)!.entries.length, 0);

    const fullUpd1 = fullReplicaShape.readAfter(baseFullOffset, 10)!;
    assert.equal(fullUpd1.entries.length, 1);
    assert.deepEqual(fullUpd1.entries[0]!.old_value, {
      secret_notes: "top_secret",
    });
    assert.equal(fullUpd1.entries[0]!.value.title, "Original");

    // Now update `title` -> projectedShape emits only `{ id: '5', title: 'Renamed' }`
    manager.applyTransaction({
      xid: 21,
      lsn: 40n,
      commitTimestampUs: 2000n,
      changes: [
        {
          kind: "update",
          relation: tasksRel,
          oldRow: null,
          keyRow: null,
          newRow: {
            id: "5",
            project_id: "p1",
            title: "Renamed",
            secret_notes: "rotated_secret",
          },
          unchangedToastColumns: new Set(),
        },
      ],
    });

    const projUpd = projectedShape.readAfter(baseProjOffset, 10)!;
    assert.equal(projUpd.entries.length, 1);
    assert.deepEqual(projUpd.entries[0]!.value, { id: "5", title: "Renamed" });
  });

  it("handles Primary Key updates (oldKey !== newKey) as delete + insert", async () => {
    const { provider } = makeSnapshotProvider(
      [{ id: "1", project_id: "p1", title: "Row One", secret_notes: "x" }],
      10n
    );
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new ShapeManager({ store, snapshotProvider: provider });
    const shape = await manager.getOrCreateShape({
      schema: "public",
      table: "tasks",
      replica: "default",
    });
    const snapOffset = shape.currentOffset;

    manager.applyTransaction({
      xid: 30,
      lsn: 50n,
      commitTimestampUs: 3000n,
      changes: [
        {
          kind: "update",
          relation: tasksRel,
          oldRow: null,
          keyRow: { id: "1" },
          newRow: { id: "99", project_id: "p1", title: "Row Ninety-Nine", secret_notes: "x" },
          unchangedToastColumns: new Set(),
        },
      ],
    });

    const delta = shape.readAfter(snapOffset, 10)!;
    assert.equal(delta.entries.length, 2);
    assert.equal(delta.entries[0]!.headers.operation, "delete");
    assert.deepEqual(delta.entries[0]!.value, { id: "1" });
    assert.equal(delta.entries[1]!.headers.operation, "insert");
    assert.equal(delta.entries[1]!.value.id, "99");
  });
});

it("loads one before-image across edits, a delete and key reuse in one commit", async () => {
  const original = { id: "1", project_id: "p", title: "original", secret_notes: "x" };
  const store = new SqliteShapeLogStore(":memory:");
  const manager = new ShapeManager({ store, snapshotProvider: makeSnapshotProvider([original]).provider });
  try {
    const shape = await manager.getOrCreateShape({ schema: "public", table: "tasks", replica: "full" });
    const offset = shape.currentOffset;
    const read = store.getRowState.bind(store);
    let reads = 0;
    store.getRowState = (handle, key) => {
      reads++;
      return read(handle, key);
    };
    const edited = { ...original, title: "edited" };
    const final = { ...original, title: "replacement" };
    manager.applyTransaction({
      xid: 110, lsn: 110n, commitTimestampUs: 110n,
      changes: [
        { kind: "update", relation: tasksRel, oldRow: original, keyRow: null, newRow: edited, unchangedToastColumns: new Set() },
        { kind: "delete", relation: tasksRel, oldRow: edited, keyRow: null },
        { kind: "insert", relation: tasksRel, newRow: final },
      ],
    });
    assert.equal(reads, 1);
    const { entries } = shape.readAfter(offset, 10)!;
    assert.equal(entries.length, 1);
    assert.deepEqual(entries[0]!.old_value, { title: "original" });
    assert.deepEqual(entries[0]!.value, final);
  } finally {
    manager.close();
    store.close();
  }
});

it("projects the final change after a filtered row leaves and returns in one commit", async () => {
  const original = { id: "7", project_id: "p", title: "first", secret_notes: "hidden" };
  const outside = { ...original, project_id: "q", title: "temporary" };
  const final = { ...original, title: "last", secret_notes: "changed" };
  const store = new SqliteShapeLogStore(":memory:");
  const manager = new ShapeManager({ store, snapshotProvider: makeSnapshotProvider([original]).provider });
  try {
    const shape = await manager.getOrCreateShape({
      schema: "public", table: "tasks", replica: "full",
      columns: ["id", "title"], where: "project_id = 'p'",
    });
    const offset = shape.currentOffset;
    manager.applyTransaction({
      xid: 123, lsn: 123n, commitTimestampUs: 123n,
      changes: [
        { kind: "update", relation: tasksRel, oldRow: original, newRow: outside, keyRow: null, unchangedToastColumns: new Set() },
        { kind: "update", relation: tasksRel, oldRow: outside, newRow: final, keyRow: null, unchangedToastColumns: new Set() },
      ],
    });
    const { entries } = shape.readAfter(offset, 10)!;
    assert.equal(entries.length, 1);
    assert.deepEqual(entries[0]!.value, { id: "7", title: "last" });
    assert.deepEqual(entries[0]!.old_value, { title: "first" });
    assert.deepEqual([...store.getAllRowStates(shape.handle).values()], [final]);
  } finally {
    manager.close();
    store.close();
  }
});

it("keeps full rows private when a projected shape catches up after hibernation", async () => {
  const row = (id: string, title: string, secret_notes: string) =>
    ({ id, project_id: "p", title, secret_notes });
  const rows = [row("1", "first", "a"), row("2", "same", "b"), row("3", "leaving", "c")];
  const store = new SqliteShapeLogStore(":memory:");
  const manager = new ShapeManager({ store, snapshotProvider: makeSnapshotProvider(rows).provider });
  try {
    const def: ShapeDefinition = {
      schema: "public", table: "tasks", replica: "full", columns: ["id", "title"],
    };
    const shape = await manager.getOrCreateShape(def);
    const offset = shape.currentOffset;
    assert(manager.liveQueryManager.hibernateQuery(shape.handle));
    const before = rows[0]!;
    rows.splice(0, rows.length, row("1", "last", "d"), row("2", "same", "e"), row("4", "new", "f"));
    manager.applyTransaction({
      xid: 123, lsn: 123n, commitTimestampUs: 123n,
      changes: [{ kind: "update", relation: tasksRel, oldRow: before, newRow: rows[0]!, keyRow: null, unchangedToastColumns: new Set() }],
    });
    const resumed = await manager.getOrCreateShape(def);
    assert.equal(resumed.handle, shape.handle);
    const { entries } = resumed.readAfter(offset, 10)!;
    assert.deepEqual(entries.map(e => e.value.id).sort(), ["1", "3", "4"]);
    for (const entry of entries) {
      for (const value of [entry.value, entry.old_value]) {
        if (value) assert(Object.keys(value).every(k => k === "id" || k === "title"));
      }
    }
    assert.deepEqual([...store.getAllRowStates(shape.handle).values()].sort((a, b) =>
      Number(a.id) - Number(b.id)), rows);

    const caughtUp = resumed.currentOffset;
    assert(manager.liveQueryManager.hibernateQuery(resumed.handle));
    const previous = rows[0]!;
    rows[0] = { ...previous, secret_notes: "only hidden changed" };
    manager.applyTransaction({
      xid: 124, lsn: 124n, commitTimestampUs: 124n,
      changes: [{ kind: "update", relation: tasksRel, oldRow: previous, newRow: rows[0]!, keyRow: null, unchangedToastColumns: new Set() }],
    });
    const again = await manager.getOrCreateShape(def);
    assert.equal(again.currentOffset, caughtUp);
    assert.deepEqual([...store.getAllRowStates(again.handle).values()].sort((a, b) =>
      Number(a.id) - Number(b.id)), rows);
  } finally {
    manager.close();
    store.close();
  }
});

it("binds identical filter syntax separately across project moves and projections", async () => {
  const a = { id: "1", project_id: "a", title: "A", secret_notes: "one" };
  const b = { id: "2", project_id: "b", title: "B", secret_notes: "two" };
  const store = new SqliteShapeLogStore(":memory:");
  const { provider } = makeSnapshotProvider([a, b]);
  const manager = new ShapeManager({ store, snapshotProvider: provider });
  try {
    const open = (project: string, columns: string[]) => manager.getOrCreateShape({
      schema: "public", table: "tasks", replica: "default", columns,
      where: "project_id = $1", params: { "1": project },
    });
    const first = await open("a", ["id", "title"]);
    const second = await open("b", ["id", "project_id"]);
    assert.notEqual(first.handle, second.handle);
    const offsetA = first.currentOffset;
    const offsetB = second.currentOffset;
    assert.deepEqual([...store.getAllRowStates(first.handle).values()], [a]);
    assert.deepEqual([...store.getAllRowStates(second.handle).values()], [b]);
    await manager.applyTransaction({
      xid: 101, lsn: 101n, commitTimestampUs: 1n,
      changes: [{
        kind: "update", relation: tasksRel, oldRow: a, newRow: { ...a, project_id: "b" },
        keyRow: null, unchangedToastColumns: new Set(),
      }],
    });
    const left = first.readAfter(offsetA, 10)!.entries;
    const joined = second.readAfter(offsetB, 10)!.entries;
    assert.deepEqual(left.map(m => m.headers.operation), ["delete"]);
    assert.deepEqual(joined.map(m => m.headers.operation), ["insert"]);
    assert.deepEqual(joined[0]!.value, { id: "1", project_id: "b" });
  } finally {
    manager.liveQueryManager.close();
    store.close();
  }
});
