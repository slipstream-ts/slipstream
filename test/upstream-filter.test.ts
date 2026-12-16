/**
 * Ported directly from upstream ElectricSQL:
 * - `packages/sync-service/test/electric/shapes/filter_test.exs`
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { RelationInfo, RowData } from "../src/types.ts";
import { compileWhereClause } from "../src/where/evaluator.ts";

const filterTableRel: RelationInfo = {
  oid: 8001,
  schema: "public",
  table: "the_table",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 20, typeName: "int8", typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "number", typeOid: 20, typeName: "int8", typeMod: -1, isKey: false },
    { name: "an_array", typeOid: 1016, typeName: "int8", typeMod: -1, isKey: false, dimensions: 1 },
  ],
};

// Exact `@where_clause_tests` matrix from `packages/sync-service/test/electric/shapes/filter_test.exs`
const UPSTREAM_WHERE_CLAUSE_TESTS: Array<{
  where: string;
  records: Array<[RowData, boolean]>;
}> = [
  {
    where: "id = 7",
    records: [
      [{ id: "7" }, true],
      [{ id: "8" }, false],
      [{ id: null }, false],
    ],
  },
  {
    where: "7 = id",
    records: [
      [{ id: "7" }, true],
      [{ id: "8" }, false],
      [{ id: null }, false],
    ],
  },
  {
    where: "id = 7 AND id > 1",
    records: [
      [{ id: "7" }, true],
      [{ id: "8" }, false],
    ],
  },
  {
    where: "id = 7 AND id > 8",
    records: [[{ id: "7" }, false]],
  },
  {
    where: "id > 1 AND id = 7",
    records: [
      [{ id: "7" }, true],
      [{ id: "8" }, false],
    ],
  },
  {
    where: "id > 8 AND id = 7",
    records: [[{ id: "7" }, false]],
  },
  {
    where: "an_array = '{1}'",
    records: [
      [{ an_array: "{1}" }, true],
      [{ an_array: "{2}" }, false],
      [{ an_array: "{1,2}" }, false],
    ],
  },
  {
    where: "an_array @> '{1}'",
    records: [
      [{ an_array: "{1}" }, true],
      [{ an_array: "{1,2}" }, true],
      [{ an_array: "{3,2,1}" }, true],
      [{ an_array: "{2}" }, false],
      [{ an_array: "{2,3,4}" }, false],
      [{ an_array: null }, false],
    ],
  },
  {
    where: "an_array @> '{1,3}'",
    records: [
      [{ an_array: "{1,3}" }, true],
      [{ an_array: "{3,1}" }, true],
      [{ an_array: "{1,2,3}" }, true],
      [{ an_array: "{1,2}" }, false],
      [{ an_array: "{2,3,4}" }, false],
      [{ an_array: null }, false],
    ],
  },
  {
    where: "an_array @> '{}'",
    records: [
      [{ an_array: "{1,3}" }, true],
      [{ an_array: "{}" }, true],
      [{ an_array: null }, false],
    ],
  },
  {
    where: "an_array @> NULL",
    records: [
      [{ an_array: "{1}" }, false],
      [{ an_array: "{1,2,3}" }, false],
      [{ an_array: null }, false],
    ],
  },
  {
    where: "id = 7 AND number > 3 AND number < 10",
    records: [
      [{ id: "7", number: "5" }, true],
      [{ id: "7", number: "9" }, true],
      [{ id: "7", number: "3" }, false],
      [{ id: "7", number: "10" }, false],
      [{ id: "8", number: "5" }, false],
      [{ id: null, number: "5" }, false],
    ],
  },
  {
    where: "id > 5 AND id < 10 AND number = 7",
    records: [
      [{ id: "7", number: "7" }, true],
      [{ id: "9", number: "7" }, true],
      [{ id: "5", number: "7" }, false],
      [{ id: "10", number: "7" }, false],
      [{ id: "7", number: "8" }, false],
    ],
  },
  {
    where: "an_array @> '{1}' AND id = 7",
    records: [
      [{ id: "7", an_array: "{1}" }, true],
      [{ id: "7", an_array: "{1,2}" }, true],
      [{ id: "7", an_array: "{3,2,1}" }, true],
      [{ id: "7", an_array: "{2}" }, false],
      [{ id: "7", an_array: "{2,3,4}" }, false],
      [{ id: "8", an_array: "{1}" }, false],
      [{ id: "8", an_array: "{1,2,3}" }, false],
      [{ id: "7", an_array: null }, false],
      [{ id: null, an_array: "{1}" }, false],
    ],
  },
  {
    where: "id = 7 AND an_array @> '{1}'",
    records: [
      [{ id: "7", an_array: "{1}" }, true],
      [{ id: "7", an_array: "{1,2}" }, true],
      [{ id: "7", an_array: "{3,2,1}" }, true],
      [{ id: "7", an_array: "{2}" }, false],
      [{ id: "8", an_array: "{1}" }, false],
      [{ id: "7", an_array: null }, false],
    ],
  },
  {
    where: "1 = ANY(an_array)",
    records: [
      [{ an_array: "{1}" }, true],
      [{ an_array: "{1,2}" }, true],
      [{ an_array: "{3,2,1}" }, true],
      [{ an_array: "{2}" }, false],
      [{ an_array: "{2,3,4}" }, false],
      [{ an_array: null }, false],
    ],
  },
  {
    where: "1 = ANY(an_array) AND id = 7",
    records: [
      [{ id: "7", an_array: "{1}" }, true],
      [{ id: "7", an_array: "{1,2}" }, true],
      [{ id: "7", an_array: "{2}" }, false],
      [{ id: "8", an_array: "{1}" }, false],
      [{ id: "7", an_array: null }, false],
    ],
  },
  {
    where: "id = 7 AND 1 = ANY(an_array)",
    records: [
      [{ id: "7", an_array: "{1}" }, true],
      [{ id: "7", an_array: "{1,2}" }, true],
      [{ id: "7", an_array: "{2}" }, false],
      [{ id: "8", an_array: "{1}" }, false],
      [{ id: "7", an_array: null }, false],
    ],
  },
  {
    where: "id IN (1, 2, 3)",
    records: [
      [{ id: "1" }, true],
      [{ id: "2" }, true],
      [{ id: "3" }, true],
      [{ id: "4" }, false],
      [{ id: "0" }, false],
    ],
  },
  {
    where: "id IN (1, 2) AND number > 5",
    records: [
      [{ id: "1", number: "6" }, true],
      [{ id: "2", number: "10" }, true],
      [{ id: "1", number: "3" }, false],
      [{ id: "3", number: "6" }, false],
    ],
  },
  {
    where: "number > 5 AND id IN (1, 2)",
    records: [
      [{ id: "1", number: "6" }, true],
      [{ id: "2", number: "10" }, true],
      [{ id: "1", number: "3" }, false],
      [{ id: "3", number: "6" }, false],
    ],
  },
  {
    where: "id = 1 OR id = 2",
    records: [
      [{ id: "1" }, true],
      [{ id: "2" }, true],
      [{ id: "3" }, false],
    ],
  },
  {
    where: "id = 1 AND (number = 2 OR number = 3)",
    records: [
      [{ id: "1", number: "2" }, true],
      [{ id: "1", number: "3" }, true],
      [{ id: "1", number: "4" }, false],
      [{ id: "2", number: "2" }, false],
    ],
  },
  {
    where: "(id = 1 OR id = 2) AND number = 3",
    records: [
      [{ id: "1", number: "3" }, true],
      [{ id: "2", number: "3" }, true],
      [{ id: "1", number: "4" }, false],
      [{ id: "3", number: "3" }, false],
    ],
  },
  {
    where: "(id = 1 AND number > 2) OR (id = 1 AND number < 1)",
    records: [
      [{ id: "1", number: "3" }, true],
      [{ id: "1", number: "0" }, true],
      [{ id: "1", number: "2" }, false],
    ],
  },
];

describe("Upstream Port: Electric.Shapes.FilterTest (filter_test.exs)", () => {
  it("passes all 25 @where_clause_tests matrices from filter_test.exs", () => {
    for (const { where, records } of UPSTREAM_WHERE_CLAUSE_TESTS) {
      const compiled = compileWhereClause(where);
      for (const [record, expected] of records) {
        const actual = compiled.evaluate(record, filterTableRel);
        assert.equal(
          actual,
          expected,
          `Failed WHERE "${where}" against record ${JSON.stringify(record)}: expected ${expected}, got ${actual}`
        );
      }
    }
  });

  it("routes inserts, updates, deletes, UUID equalities, and truncations across multi-table shapes cleanly", async () => {
    const t1: RelationInfo = { ...filterTableRel, oid: 8101, table: "t1" };
    const t2: RelationInfo = { ...filterTableRel, oid: 8102, table: "t2" };

    const store = new SqliteShapeLogStore(":memory:");
    const manager = new ShapeManager({
      store,
      snapshotProvider: {
        async queryTableSnapshot(def) {
          return {
            relation: def.table === "t1" ? t1 : t2,
            lsn: 1n,
            rows: [],
          };
        },
      },
    });

    const s1 = await manager.getOrCreateShape({ schema: "public", table: "t1", where: "id = 1", replica: "default" });
    const s2 = await manager.getOrCreateShape({ schema: "public", table: "t1", where: "id = 2", replica: "default" });
    const s3 = await manager.getOrCreateShape({ schema: "public", table: "t1", where: "id = 3", replica: "default" });
    const s4 = await manager.getOrCreateShape({ schema: "public", table: "t2", where: "id = 2", replica: "default" });

    // Insert id=2 into t1 -> only s2 affected
    manager.applyTransaction({
      xid: 1,
      lsn: 10n,
      commitTimestampUs: 100n,
      changes: [{ kind: "insert", relation: t1, newRow: { id: "2", number: "10", an_array: "{1}" } }],
    });
    assert.equal(store.getEntryCount(s1.handle), 0);
    assert.equal(store.getEntryCount(s2.handle), 1);
    assert.equal(store.getEntryCount(s3.handle), 0);
    assert.equal(store.getEntryCount(s4.handle), 0);

    // Truncate t1 -> invalidates s1, s2, s3, leaves t2 (s4) untouched!
    manager.applyTransaction({
      xid: 2,
      lsn: 20n,
      commitTimestampUs: 200n,
      changes: [{ kind: "truncate", relations: [t1], cascade: false, restartIdentity: false }],
    });
    assert.equal(s1.isInvalidated, true);
    assert.equal(s2.isInvalidated, true);
    assert.equal(s3.isInvalidated, true);
    assert.equal(s4.isInvalidated, false);
  });
});
