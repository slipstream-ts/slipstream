/**
 * Partitioned PostgreSQL Table Tracker (`partitions.ts`).
 *
 * Mirrors `Electric.Shapes.Partitions` (`partitions.ex`):
 * - Tracks partitioned root <-> child partition hierarchies (single-level & multi-level)
 * - Routes child partition DML (`insert`, `update`, `delete`) to shapes on the parent root table
 *   (rewriting `relation` to the root table for root shapes while preserving child relation for partition shapes)
 * - Expands `TRUNCATE` bidirectionally:
 *   - Truncating a child partition invalidates shapes on that partition AND shapes on its root table
 *     (leaving sibling partition shapes untouched)
 *   - Truncating a root table invalidates shapes on the root AND all descendant child partitions
 */

import type { RelationInfo, WalChange } from "../types.ts";

export class PartitionRegistry {
  /** `"childSchema.childTable"` -> `"rootSchema.rootTable"` */
  private readonly partitionToRoot = new Map<string, string>();
  /** `"rootSchema.rootTable"` -> `Set<"childSchema.childTable">` */
  private readonly rootToPartitions = new Map<string, Set<string>>();
  /** `"rootSchema.rootTable"` -> `RelationInfo` */
  private readonly rootRelations = new Map<string, RelationInfo>();
  /** Known inspected OIDs so we don't re-query catalog on every Relation frame */
  private readonly knownOids = new Set<number>();

  hasInspectedOid(oid: number): boolean {
    return this.knownOids.has(oid);
  }

  registerRelation(relation: RelationInfo): void {
    this.knownOids.add(relation.oid);
    const selfKey = `${relation.schema}.${relation.table}`;

    if (relation.relkind === "p" || (relation.children && relation.children.length > 0)) {
      this.rootRelations.set(selfKey, relation);
      let set = this.rootToPartitions.get(selfKey);
      if (!set) {
        set = new Set();
        this.rootToPartitions.set(selfKey, set);
      }
      if (relation.children) {
        for (const child of relation.children) {
          const childKey = `${child.schema}.${child.table}`;
          set.add(childKey);
          this.partitionToRoot.set(childKey, selfKey);
          if (child.oid) {
            this.knownOids.add(child.oid);
          }
        }
      }
    }

    if (relation.parent) {
      const rootKey = `${relation.parent.schema}.${relation.parent.table}`;
      this.partitionToRoot.set(selfKey, rootKey);
      let set = this.rootToPartitions.get(rootKey);
      if (!set) {
        set = new Set();
        this.rootToPartitions.set(rootKey, set);
      }
      set.add(selfKey);
    }
  }

  getRootForPartition(partitionTableKey: string): string | undefined {
    return this.partitionToRoot.get(partitionTableKey);
  }

  getRootRelation(rootTableKey: string): RelationInfo | undefined {
    return this.rootRelations.get(rootTableKey);
  }

  getPartitionsForRoot(rootTableKey: string): ReadonlySet<string> | undefined {
    return this.rootToPartitions.get(rootTableKey);
  }

  hasAnyPartitions(): boolean {
    return this.partitionToRoot.size > 0 || this.rootToPartitions.size > 0;
  }

  /**
   * Expands a DML change on a child partition into an additional synthetic change
   * targeting the parent root table (if a root is registered).
   */
  expandDmlChange(
    change: Exclude<WalChange, { kind: "truncate" }>
  ): Array<Exclude<WalChange, { kind: "truncate" }>> {
    const selfKey = `${change.relation.schema}.${change.relation.table}`;
    const rootKey = this.partitionToRoot.get(selfKey);
    if (!rootKey) {
      return [change];
    }

    const [rootSchema, rootTable] = splitTableKey(rootKey);
    const rootRel: RelationInfo =
      this.rootRelations.get(rootKey) ?? {
        ...change.relation,
        schema: rootSchema,
        table: rootTable,
      };

    const rootChange: Exclude<WalChange, { kind: "truncate" }> = {
      ...change,
      relation: rootRel,
    };
    return [change, rootChange];
  }

  /**
   * Expands truncated table keys bidirectionally:
   * - If a child partition is truncated -> adds its root table
   * - If a root table is truncated -> adds all its child partitions
   */
  expandTruncatedTables(truncatedKeys: Iterable<string>): Set<string> {
    const out = new Set<string>();
    for (const key of truncatedKeys) {
      out.add(key);
      const root = this.partitionToRoot.get(key);
      if (root) {
        out.add(root);
      }
      const children = this.rootToPartitions.get(key);
      if (children) {
        for (const child of children) {
          out.add(child);
        }
      }
    }
    return out;
  }
}

function splitTableKey(key: string): [string, string] {
  const dot = key.indexOf(".");
  if (dot === -1) return ["public", key];
  return [key.slice(0, dot), key.slice(dot + 1)];
}
