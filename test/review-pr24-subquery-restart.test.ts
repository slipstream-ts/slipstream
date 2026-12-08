/**
 * PR #24 review: restart recovery of subquery shapes.
 *
 * `rehydratePersistedShapes()` restores a shape's log, but not the two things a
 * subquery shape needs to keep working: the dependency value set its WHERE clause
 * is evaluated against, and the listener that turns a change on the dependency
 * table into a move-in or move-out. After a restart the shape kept its handle and
 * kept answering 200, but evaluated `IN (SELECT ...)` against an empty set and
 * never moved a row again.
 */
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type {
  RelationInfo,
  RowData,
  ShapeDefinition,
  ShapeLogMessage,
  SnapshotProvider,
} from "../src/types.ts";

const parentsRel: RelationInfo = {
  oid: 4001,
  schema: "public",
  table: "parents",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "active", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
  ],
};
const childrenRel: RelationInfo = {
  oid: 4002,
  schema: "public",
  table: "children",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "parent_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
  ],
};

interface Db {
  parents: RowData[];
  children: RowData[];
}

/** Answers each snapshot the way Postgres would for the two shapes in this test. */
function providerFor(db: Db): SnapshotProvider & { snapshots: string[] } {
  return {
    snapshots: [],
    async queryTableSnapshot(def: ShapeDefinition) {
      this.snapshots.push(def.table);
      if (def.table === "parents") {
        return {
          relation: parentsRel,
          lsn: 10n,
          rows: db.parents.filter((p) => p.active === "t"),
        };
      }
      const active = new Set(
        db.parents.filter((p) => p.active === "t").map((p) => p.id)
      );
      return {
        relation: childrenRel,
        lsn: 10n,
        rows: db.children.filter((c) => active.has(c.parent_id)),
      };
    },
  };
}

const outerDef: ShapeDefinition = {
  schema: "public",
  table: "children",
  where: "parent_id IN (SELECT id FROM parents WHERE active = true)",
  replica: "default",
};

/** Every message in the shape log, read page by page the way a client would. */
function allMessages(manager: ShapeManager, handle: string): ShapeLogMessage[] {
  const shape = manager.getShapeByHandle(handle);
  assert.ok(shape, "the shape is known to the manager");
  const out: ShapeLogMessage[] = [];
  let offset = "-1";
  for (let page = 0; page < 100; page++) {
    const chunk = shape.readChunk(offset, 1000);
    assert.ok(chunk, "the shape is readable");
    out.push(...chunk.entries);
    if (!chunk.hasMore || chunk.entries.length === 0) break;
    offset = chunk.nextOffset;
  }
  return out;
}

function ids(manager: ShapeManager, handle: string): string[] {
  const live = new Map<string, boolean>();
  for (const m of allMessages(manager, handle)) {
    const op = (m.headers as { operation?: string }).operation;
    if (!op) continue;
    live.set(String((m as { value: RowData }).value.id), op !== "delete");
  }
  return [...live].filter(([, alive]) => alive).map(([id]) => id).sort();
}

describe("A subquery shape keeps working after a restart", () => {
  it("still evaluates IN (SELECT ...) against the dependency rows", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "pr24-subquery-"));
    const file = path.join(dir, "shapes.sqlite");
    const db: Db = {
      parents: [
        { id: "1", active: "t" },
        { id: "2", active: "f" },
      ],
      children: [
        { id: "10", parent_id: "1" },
        { id: "20", parent_id: "2" },
      ],
    };
    try {
      const store1 = new SqliteShapeLogStore(file);
      const manager1 = new ShapeManager({ store: store1, snapshotProvider: providerFor(db) });
      const outer = await manager1.getOrCreateShape(outerDef);
      assert.deepEqual(ids(manager1, outer.handle), ["10"]);
      store1.close();

      const store2 = new SqliteShapeLogStore(file);
      try {
        const provider2 = providerFor(db);
        const manager2 = new ShapeManager({ store: store2, snapshotProvider: provider2 });

        // A new child of the active parent belongs to the shape.
        await manager2.applyTransaction({
          xid: 50,
          lsn: 200n,
          commitTimestampUs: 0n,
          changes: [
            {
              kind: "insert",
              relation: childrenRel,
              newRow: { id: "11", parent_id: "1" },
            },
          ],
        });

        const after = manager2.getActiveShapeByDefinition(outerDef);
        assert.ok(after, "the shape (or its replacement) is active after the restart");
        if (after.handle === outer.handle) {
          // The shape survived the restart, so it must have seen the insert.
          assert.deepEqual(
            ids(manager2, after.handle),
            ["10", "11"],
            "child 11 of active parent 1 is missing from the rehydrated shape"
          );
        } else {
          // Or it was replaced: then the old handle must say so.
          const old = manager2.getShapeByHandle(outer.handle);
          assert.ok(!old || old.isInvalidated);
          return;
        }

        // Parent 2 becomes active: its child moves into the shape.
        db.children.push({ id: "11", parent_id: "1" });
        db.parents[1] = { id: "2", active: "t" };
        await manager2.applyTransaction({
          xid: 51,
          lsn: 300n,
          commitTimestampUs: 0n,
          changes: [
            {
              kind: "update",
              relation: parentsRel,
              oldRow: { id: "2", active: "f" },
              keyRow: null,
              unchangedToastColumns: new Set<string>(),
              newRow: { id: "2", active: "t" },
            },
          ],
        });
        assert.deepEqual(
          ids(manager2, after.handle),
          ["10", "11", "20"],
          "child 20 did not move in when parent 2 became active"
        );

        // Parent 1 is deactivated: the shape tells clients to drop its children.
        db.parents[0] = { id: "1", active: "f" };
        await manager2.applyTransaction({
          xid: 52,
          lsn: 400n,
          commitTimestampUs: 0n,
          changes: [
            {
              kind: "update",
              relation: parentsRel,
              oldRow: { id: "1", active: "t" },
              keyRow: null,
              unchangedToastColumns: new Set<string>(),
              newRow: { id: "1", active: "f" },
            },
          ],
        });
        const events = allMessages(manager2, after.handle)
          .map((m) => (m.headers as { event?: string }).event)
          .filter((e) => e !== undefined);
        assert.deepEqual(events, ["move-out"], "no move-out after parent 1 was deactivated");
      } finally {
        store2.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("is dropped when its dependency shape did not survive", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "pr24-subquery-"));
    const file = path.join(dir, "shapes.sqlite");
    const db: Db = {
      parents: [{ id: "1", active: "t" }],
      children: [{ id: "10", parent_id: "1" }],
    };
    try {
      const store1 = new SqliteShapeLogStore(file);
      const manager1 = new ShapeManager({ store: store1, snapshotProvider: providerFor(db) });
      const outer = await manager1.getOrCreateShape(outerDef);
      const dep = manager1.getActiveShapeByDefinition({
        schema: "public",
        table: "parents",
        where: "active = true",
        replica: "full",
      });
      assert.ok(dep, "the dependency shape exists");
      store1.deleteShape(dep.handle);
      store1.close();

      const store2 = new SqliteShapeLogStore(file);
      try {
        const manager2 = new ShapeManager({ store: store2, snapshotProvider: providerFor(db) });
        assert.equal(
          manager2.getShapeByHandle(outer.handle),
          undefined,
          "a subquery shape without its dependency shape must not be served"
        );
        assert.deepEqual(store2.listHandles(), []);
      } finally {
        store2.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
