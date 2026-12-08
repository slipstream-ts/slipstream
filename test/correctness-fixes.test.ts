import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ShapeValidationError } from "../src/engine/key.ts";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import {
  applyTypeModifierToSchema,
  pgArrayParser,
  resolvePgTypeOid,
} from "../src/pg/oids.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
import { compactEntrySlice } from "../src/storage/memory.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import { sqlEquals } from "../src/where/evaluator.ts";
import type { ChangeMessage } from "../src/types.ts";

describe("Correctness fixes", () => {
  it("SqliteShapeLogStore.compact() preserves tail entries across repeated compactions", () => {
    const store = new SqliteShapeLogStore(":memory:");
    try {
      const handle = "shape-compact-tail";
      store.initShape({
        handle,
        shapeKey: "public.items",
        definition: { schema: "public", table: "items", replica: "default" },
        schema: { id: { type: "int4" }, v: { type: "text" } },
        snapshotLsn: 10n,
        latestOffset: "0_0",
        minValidOffset: "-1",
        createdAtMs: Date.now(),
      });

      const mkEntry = (tx: bigint, op: number, id: string, v: string) => ({
        offset: `${tx}_${op}` as `${number}_${number}`,
        txOffset: tx,
        opOffset: op,
        key: `"public"."items"/"${id}"`,
        operation: "insert" as const,
        message: {
          headers: { operation: "insert" as const },
          key: `"public"."items"/"${id}"`,
          offset: `${tx}_${op}` as `${number}_${number}`,
          value: { id, v },
        },
        rowValue: { id, v },
      });

      // Insert 4 rows, compact with keepTailCount=2, then insert 2 more and compact again
      store.appendBatch(
        handle,
        [
          mkEntry(1n, 0, "1", "a"),
          mkEntry(2n, 0, "2", "b"),
          mkEntry(3n, 0, "3", "c"),
          mkEntry(4n, 0, "4", "d"),
        ],
        [],
        "4_0"
      );
      store.compact(handle, { keepTailCount: 2, purgeTombstones: false });

      store.appendBatch(
        handle,
        [mkEntry(5n, 0, "5", "e"), mkEntry(6n, 0, "6", "f")],
        [],
        "6_0"
      );
      store.compact(handle, { keepTailCount: 2, purgeTombstones: false });

      const all = store.readAfter(handle, "-1", 100);
      const ids = all.entries.map((e) => (e as ChangeMessage).value.id);
      assert.deepEqual(ids, ["1", "2", "3", "4", "5", "6"]);
    } finally {
      store.close();
    }
  });

  it("compactEntrySlice() emits insert (not update) for delete -> insert -> update", () => {
    const key = `"public"."items"/"1"`;
    const entries = [
      {
        offset: "1_0" as const,
        txOffset: 1n,
        opOffset: 0,
        key,
        operation: "delete" as const,
        message: {
          headers: { operation: "delete" as const },
          key,
          offset: "1_0" as const,
          value: { id: "1", v: "old" },
        },
      },
      {
        offset: "2_0" as const,
        txOffset: 2n,
        opOffset: 0,
        key,
        operation: "insert" as const,
        message: {
          headers: { operation: "insert" as const },
          key,
          offset: "2_0" as const,
          value: { id: "1", v: "recreated" },
        },
      },
      {
        offset: "3_0" as const,
        txOffset: 3n,
        opOffset: 0,
        key,
        operation: "update" as const,
        message: {
          headers: { operation: "update" as const },
          key,
          offset: "3_0" as const,
          value: { id: "1", v: "updated" },
        },
      },
    ];

    const compacted = compactEntrySlice(entries, false);
    assert.equal(compacted.length, 1);
    assert.equal(compacted[0]!.operation, "insert");
    assert.equal((compacted[0]!.message as ChangeMessage).headers.operation, "insert");
    assert.deepEqual((compacted[0]!.message as ChangeMessage).value, {
      id: "1",
      v: "updated",
    });
  });

  it("evaluates JSONB object equality structurally instead of String(obj) === String(obj)", () => {
    assert.equal(sqlEquals({ a: 1, nested: { x: true } }, { a: 1, nested: { x: true } }), true);
    assert.equal(sqlEquals({ a: 1 }, { b: 2 }), false);
    assert.equal(sqlEquals({ a: 1 }, { a: 1, b: 2 }), false);
  });

  it("handles timestamp(0) precision, explicit array bounds, and underscore scalar custom types in oids.ts", () => {
    const schema: { type: string; precision?: number } = { type: "timestamptz" };
    applyTypeModifierToSchema(schema, "timestamptz", 0);
    assert.equal(schema.precision, 0);

    assert.deepEqual(pgArrayParser("[1:2]={a,b}"), ["a", "b"]);
    assert.deepEqual(pgArrayParser("[0:1][1:2]={{1,2},{3,4}}"), [
      ["1", "2"],
      ["3", "4"],
    ]);

    const customTypes = new Map([[99999, { name: "_status", isArray: false }]]);
    const resolved = resolvePgTypeOid(99999, customTypes);
    assert.equal(resolved.typeName, "_status");
    assert.equal(resolved.dimensions, 0);
  });

  it("rejects excessive subquery DNF expansion with ShapeValidationError (400) without leaking inFlightWalBuffers or publication refs", async () => {
    let addShapeCalls = 0;
    const manager = new ShapeManager({
      store: new MemoryShapeLogStore(),
      publicationManager: {
        async addShape() {
          addShapeCalls++;
        },
        async removeShape() {},
      } as never,
      snapshotProvider: {
        async queryTableSnapshot(def) {
          return {
            relation: {
              oid: def.table === "inner_t" ? 9101 : 9102,
              schema: "public",
              table: def.table,
              replicaIdentity: "f",
              columns: [
                { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
              ],
            },
            lsn: 10n,
            rows: [],
          };
        },
        async getRelationInfo(_schema, table) {
          return {
            oid: table === "inner_t" ? 9101 : 9102,
            schema: "public",
            table,
            replicaIdentity: "f",
            columns: [
              { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
            ],
          };
        },
      },
    });

    // 9 AND-joined OR pairs = 2^9 = 512 > 256 disjuncts
    const clauses = Array.from({ length: 9 }, (_, i) => `(id = ${i * 2} OR id = ${i * 2 + 1})`);
    const where = `${clauses.join(" AND ")} AND id IN (SELECT id FROM inner_t)`;

    await assert.rejects(
      () =>
        manager.getOrCreateShape({
          schema: "public",
          table: "outer_t",
          where,
          replica: "default",
        }),
      (err: unknown) =>
        err instanceof ShapeValidationError &&
        err.message.includes("exceeded maximum of 256 disjuncts")
    );

    assert.equal(addShapeCalls, 0);
    assert.equal(
      (manager as unknown as { inFlightWalBuffers: Set<unknown> }).inFlightWalBuffers.size,
      0
    );
  });
});
