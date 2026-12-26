/** `PartitionRegistry` with partitions of partitions: a table has several tables above it. */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { PartitionRegistry } from "../src/engine/partitions.ts";
import type { RelationInfo } from "../src/types.ts";

const ref = (oid: number, table: string) => ({ oid, schema: "public", table });
const top = ref(1, "top");
const middle = ref(2, "middle");
const leaf = ref(3, "leaf");
const rel = (self: typeof top, more: Partial<RelationInfo>): RelationInfo => ({
  ...self,
  replicaIdentity: "f",
  relkind: "p",
  columns: [],
  ...more,
});
const topRel = rel(top, { children: [middle, leaf] });
const middleRel = rel(middle, { parent: top, ancestors: [top], children: [leaf] });
const leafRel = rel(leaf, { relkind: "r", parent: top, ancestors: [middle, top] });

function routed(registry: PartitionRegistry): string[] {
  return registry
    .expandDmlChange({ kind: "insert", relation: leafRel, newRow: { id: "1" } })
    .map((c) => c.relation.table)
    .sort();
}

describe("PartitionRegistry with several levels", () => {
  it("routes a write to every level once, in whatever order the tables are read", () => {
    for (const order of [
      [topRel, middleRel, leafRel],
      [leafRel, middleRel, topRel],
      [middleRel, topRel],
      [middleRel, leafRel, topRel, middleRel],
    ]) {
      const registry = new PartitionRegistry();
      for (const r of order) assert.deepEqual([...registry.registerRelation(r).detachedRoots], []);
      assert.deepEqual(routed(registry), ["leaf", "middle", "top"]);
    }
  });

  it("stops at the levels a partition left, and names them", () => {
    const registry = new PartitionRegistry();
    for (const r of [topRel, middleRel, leafRel]) registry.registerRelation(r);
    // Moved from the middle table to the top one.
    const moved = registry.registerRelation({ ...leafRel, ancestors: [top] });
    assert.deepEqual([...moved.detachedRoots], ["public.middle"]);
    assert.deepEqual(routed(registry), ["leaf", "top"]);
    // Detached altogether.
    const gone = registry.registerRelation({ ...leafRel, parent: undefined, ancestors: undefined });
    assert.deepEqual([...gone.detachedRoots], ["public.top"]);
    assert.deepEqual(routed(registry), ["leaf"]);
    assert.equal(registry.isTrackedHierarchyOid(leaf.oid), true);
  });

  it("keeps the other levels when one table is dropped", () => {
    const registry = new PartitionRegistry();
    for (const r of [topRel, middleRel, leafRel]) registry.registerRelation(r);
    registry.evictRelation(top);
    assert.deepEqual(routed(registry), ["leaf", "middle"]);
    const dropped = registry.evictRelation(leaf);
    assert.deepEqual([...dropped.detachedRoots], ["public.middle"]);
    assert.deepEqual(routed(registry), ["leaf"]);
  });

  it("keeps the middle level for a relation stored by a version that only knew the topmost table", () => {
    const registry = new PartitionRegistry();
    for (const r of [topRel, middleRel]) registry.registerRelation(r);
    const { detachedRoots } = registry.registerRelation({ ...leafRel, ancestors: undefined });
    assert.deepEqual([...detachedRoots], []);
    assert.deepEqual(routed(registry), ["leaf", "middle", "top"]);
  });
});
