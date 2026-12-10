import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import type { ShapeLogStore } from "../src/storage/interface.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type {
  CommittedTransaction,
  RelationInfo,
  SnapshotProvider,
} from "../src/types.ts";

const rel: RelationInfo = {
  oid: 4001,
  schema: "public",
  table: "big_items",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "bucket", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "label", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

function provider(rowCount: number): SnapshotProvider {
  const rows = Array.from({ length: rowCount }, (_, i) => ({
    id: String(i + 1),
    bucket: String(i % 10),
    label: `row ${i + 1}`,
  }));
  return {
    async queryTableSnapshot() {
      return { relation: rel, lsn: 10n, rows };
    },
  };
}

let nextLsn = 100n;
function updateTx(ids: number[], label: string): CommittedTransaction {
  const lsn = nextLsn++;
  return {
    xid: Number(lsn),
    lsn,
    commitTimestampUs: lsn * 1000n,
    changes: ids.map((id) => ({
      kind: "update" as const,
      relation: rel,
      oldRow: null,
      keyRow: null,
      newRow: { id: String(id), bucket: String((id - 1) % 10), label },
      unchangedToastColumns: new Set<string>(),
    })),
  };
}

function readAll(store: ShapeLogStore, handle: string): Map<string, unknown> {
  const state = new Map<string, unknown>();
  let cursor = "-1";
  for (;;) {
    const chunk = store.readChunk(handle, cursor, 100_000);
    for (const m of chunk.entries) {
      if (!("key" in m)) continue;
      if (m.headers.operation === "delete") state.delete(m.key);
      else state.set(m.key, { ...(state.get(m.key) as object), ...m.value });
    }
    if (!chunk.hasMore) break;
    cursor = chunk.nextOffset;
  }
  return state;
}

describe("auto-compaction on shapes larger than the threshold", () => {
  it("compacts only after the log has doubled, not on every transaction", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new ShapeManager({
      store,
      snapshotProvider: provider(300),
      autoCompactThreshold: 100,
      autoCompactKeepTail: 10,
    });
    const shape = await manager.getOrCreateShape({
      schema: "public",
      table: "big_items",
      replica: "default",
    });

    let compactions = 0;
    const realCompact = shape.compact.bind(shape);
    shape.compact = (opts) => {
      compactions++;
      return realCompact(opts);
    };

    // 300 live rows > threshold. 200 one-row transactions.
    for (let i = 0; i < 200; i++) {
      manager.applyTransaction(updateTx([(i % 300) + 1], `v${i}`));
    }

    // Old behaviour compacted on all 200 transactions.
    assert.ok(compactions >= 1, `expected at least one compaction, got ${compactions}`);
    assert.ok(compactions <= 3, `expected at most 3 compactions, got ${compactions}`);
    assert.equal(readAll(store, shape.handle).size, 300);
    // Auto-compaction runs inside applyTransaction. If it ever fails there (for example
    // by opening a nested SQLite transaction), the shape is isolated with a 409.
    assert.equal(shape.isInvalidated, false, "auto-compaction invalidated the shape");
  });
});

describe("SQLite compaction matches the memory store across repeated rounds", () => {
  it("keeps every row and the latest values after several compactions", async () => {
    const stores = {
      memory: new MemoryShapeLogStore(),
      sqlite: new SqliteShapeLogStore(":memory:"),
    };
    const results: Record<string, Map<string, unknown>> = {};

    for (const [name, store] of Object.entries(stores)) {
      nextLsn = 100n;
      const manager = new ShapeManager({
        store,
        snapshotProvider: provider(50),
        autoCompactThreshold: 0,
      });
      const shape = await manager.getOrCreateShape({
        schema: "public",
        table: "big_items",
        replica: "default",
      });
      for (let round = 0; round < 4; round++) {
        for (let i = 0; i < 20; i++) {
          manager.applyTransaction(updateTx([((round * 7 + i) % 50) + 1], `r${round}-${i}`));
        }
        // A tail that straddles rows re-inserted by the previous round.
        shape.compact({ keepTailCount: 5 });
      }
      results[name] = readAll(store, shape.handle);
      assert.equal(results[name]!.size, 50, `${name} lost rows`);
    }

    assert.deepEqual(results.sqlite, results.memory);
  });
});

describe("row membership routing", () => {
  it("does not track rows of unfiltered shapes", async () => {
    const store = new MemoryShapeLogStore();
    const manager = new ShapeManager({ store, snapshotProvider: provider(20) });
    const shape = await manager.getOrCreateShape({
      schema: "public",
      table: "big_items",
      replica: "default",
    });
    assert.equal(shape.onRowMembershipChange, undefined);
  });

  it("still moves a row out of an equality shape when the update has no old row", async () => {
    const store = new MemoryShapeLogStore();
    const manager = new ShapeManager({ store, snapshotProvider: provider(20) });
    const shape = await manager.getOrCreateShape({
      schema: "public",
      table: "big_items",
      replica: "default",
      where: "bucket = 3",
    });
    assert.ok(shape.onRowMembershipChange);
    const before = readAll(store, shape.handle);
    assert.ok(before.has(`"public"."big_items"/"4"`));

    // Row 4 moves from bucket 3 to bucket 9; REPLICA IDENTITY DEFAULT sends no old row.
    manager.applyTransaction({
      xid: 900,
      lsn: 900n,
      commitTimestampUs: 900_000n,
      changes: [
        {
          kind: "update",
          relation: rel,
          oldRow: null,
          keyRow: null,
          newRow: { id: "4", bucket: "9", label: "moved" },
          unchangedToastColumns: new Set(),
        },
      ],
    });
    const after = readAll(store, shape.handle);
    assert.ok(!after.has(`"public"."big_items"/"4"`));
  });

  it("tracks rows for an equality only the typed extraction recognises", async () => {
    const store = new MemoryShapeLogStore();
    const manager = new ShapeManager({ store, snapshotProvider: provider(20) });
    const shape = await manager.getOrCreateShape({
      schema: "public",
      table: "big_items",
      replica: "default",
      where: "bucket = 1 + 2",
    });
    assert.ok(readAll(store, shape.handle).has(`"public"."big_items"/"4"`));

    manager.applyTransaction({
      xid: 901,
      lsn: 901n,
      commitTimestampUs: 901_000n,
      changes: [
        {
          kind: "update",
          relation: rel,
          oldRow: null,
          keyRow: null,
          newRow: { id: "4", bucket: "9", label: "moved" },
          unchangedToastColumns: new Set(),
        },
      ],
    });
    assert.ok(!readAll(store, shape.handle).has(`"public"."big_items"/"4"`));
  });

  it("stops tracking rows once a filtered shape turns out to be complex", async () => {
    const store = new MemoryShapeLogStore();
    const manager = new ShapeManager({ store, snapshotProvider: provider(20) });
    const shape = await manager.getOrCreateShape({
      schema: "public",
      table: "big_items",
      replica: "default",
      where: "bucket > 3",
    });
    assert.equal(shape.onRowMembershipChange, undefined);
    assert.equal(membershipSize(manager), 0);
  });

  it("leaves no row memberships behind when a shape's write fails", async () => {
    const store = new MemoryShapeLogStore();
    const manager = new ShapeManager({ store, snapshotProvider: provider(20) });
    const shape = await manager.getOrCreateShape({
      schema: "public",
      table: "big_items",
      replica: "default",
      where: "bucket = 3",
    });
    assert.ok(membershipSize(manager) > 0);

    const appendBatch = store.appendBatch.bind(store);
    store.appendBatch = () => {
      throw new Error("disk full");
    };
    manager.applyTransaction({
      xid: 902,
      lsn: 902n,
      commitTimestampUs: 902_000n,
      changes: [
        {
          kind: "insert",
          relation: rel,
          newRow: { id: "500", bucket: "3", label: "new" },
        },
      ],
    } as CommittedTransaction);
    store.appendBatch = appendBatch;

    assert.ok(shape.isInvalidated);
    assert.equal(membershipSize(manager), 0);
  });

  it("leaves no row memberships behind when the whole WAL commit rolls back", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new ShapeManager({ store, snapshotProvider: provider(20) });
    const shape = await manager.getOrCreateShape({
      schema: "public",
      table: "big_items",
      replica: "default",
      where: "bucket = 3",
    });
    const setLsn = store.setLastAppliedLsn.bind(store);
    store.setLastAppliedLsn = () => {
      throw new Error("disk full");
    };
    assert.throws(() =>
      manager.applyTransaction({
        xid: 903,
        lsn: 903n,
        commitTimestampUs: 903_000n,
        changes: [
          {
            kind: "insert",
            relation: rel,
            newRow: { id: "501", bucket: "3", label: "new" },
          },
        ],
      } as CommittedTransaction)
    );
    store.setLastAppliedLsn = setLsn;

    assert.ok(shape.isInvalidated);
    assert.equal(membershipSize(manager), 0);
  });

  it("leaves no row memberships behind when a rollback invalidates a subquery shape through its dependency", async () => {
    const teamsRel: RelationInfo = {
      oid: 4002,
      schema: "public",
      table: "teams",
      replicaIdentity: "d",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
      ],
    };
    const items = provider(20);
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new ShapeManager({
      store,
      snapshotProvider: {
        async queryTableSnapshot(def, ...rest: unknown[]) {
          if (def.table === "teams") {
            return { relation: teamsRel, lsn: 10n, rows: [{ id: "501" }] };
          }
          return (items.queryTableSnapshot as any)(def, ...rest);
        },
      },
    });
    const shape = await manager.getOrCreateShape({
      schema: "public",
      table: "big_items",
      replica: "default",
      where: "bucket = 3 AND id IN (SELECT id FROM teams)",
    });
    const setLsn = store.setLastAppliedLsn.bind(store);
    store.setLastAppliedLsn = () => {
      throw new Error("disk full");
    };
    assert.throws(() =>
      manager.applyTransaction({
        xid: 904,
        lsn: 904n,
        commitTimestampUs: 904_000n,
        changes: [
          { kind: "insert", relation: teamsRel, newRow: { id: "502" } },
          {
            kind: "insert",
            relation: rel,
            newRow: { id: "501", bucket: "3", label: "new" },
          },
        ],
      } as CommittedTransaction)
    );
    store.setLastAppliedLsn = setLsn;

    assert.ok(shape.isInvalidated);
    assert.equal(membershipSize(manager), 0);
  });
});

function membershipSize(manager: ShapeManager): number {
  let size = 0;
  const routers = (manager as any).tableRouters as Map<string, any>;
  for (const bucket of routers.values()) size += bucket.rowMembership.size;
  return size;
}
