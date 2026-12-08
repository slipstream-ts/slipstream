/**
 * Review of PR #24: a shape whose constructor rejects the WHERE clause must not
 * leave state behind in the ShapeManager.
 */
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
import type { CommittedTransaction, RelationInfo, SnapshotProvider } from "../src/types.ts";

const rel = (oid: number, table: string): RelationInfo => ({
  oid,
  schema: "public",
  table,
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "label", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
});
const itemsRel = rel(3001, "items");
const otherRel = rel(3002, "other");

const provider: SnapshotProvider = {
  async queryTableSnapshot(def) {
    return {
      relation: def.table === "other" ? otherRel : itemsRel,
      lsn: 10n,
      rows: [{ id: "1", label: "a" }],
    };
  },
};

function walBufferSizes(manager: ShapeManager): number[] {
  const buffers = (manager as unknown as {
    inFlightWalBuffers: Set<CommittedTransaction[]>;
  }).inFlightWalBuffers;
  return [...buffers].map((b) => b.length);
}

describe("Rejected shape definitions leave nothing behind", () => {
  // 2^9 = 512 disjuncts, over the 256 cap that compileSubqueryPlan now enforces.
  const tooWide =
    Array.from({ length: 9 }, (_, i) => `(id = ${i} OR label = 'x${i}')`).join(" AND ") +
    " AND id IN (SELECT id FROM other)";

  for (const [name, where] of [
    ["DNF cap", tooWide],
    ["non-column subquery operand", "lower(label) IN (SELECT label FROM other)"],
  ] as const) {
    it(`${name}: no WAL buffer keeps collecting transactions after the 400`, async () => {
      const store = new MemoryShapeLogStore();
      const manager = new ShapeManager({ store, snapshotProvider: provider });
      for (let i = 0; i < 3; i++) {
        await assert.rejects(
          manager.getOrCreateShape({ schema: "public", table: "items", where, replica: "default" })
        );
      }
      for (let lsn = 100n; lsn < 110n; lsn++) {
        manager.applyTransaction({
          xid: Number(lsn),
          lsn,
          commitTimestampUs: 0n,
          changes: [{ kind: "insert", relation: itemsRel, newRow: { id: String(lsn), label: "n" } }],
        });
      }
      assert.deepEqual(
        walBufferSizes(manager),
        [],
        "each rejected request left a WAL buffer that retains every later transaction"
      );
      assert.deepEqual(
        store.listHandles(),
        [],
        "the request was rejected, so no dependency shape should have been created for it"
      );
    });
  }
});
