/**
 * Partitioned PostgreSQL Table Tracker (`partitions.ts`).
 *
 * Mirrors `Electric.Shapes.Partitions` (`partitions.ex`):
 * - Tracks partitioned root <-> child partition hierarchies (single-level & multi-level)
 * - Routes child partition DML (`insert`, `update`, `delete`) to shapes on every table above it
 *   (rewriting `relation` to that table while preserving child relation for partition shapes)
 * - Expands `TRUNCATE` bidirectionally:
 *   - Truncating a child partition invalidates shapes on that partition AND shapes on its root table
 *     (leaving sibling partition shapes untouched)
 *   - Truncating a root table invalidates shapes on the root AND all descendant child partitions
 */

import type { RelationInfo, WalChange } from "../types.ts";

export class PartitionRegistry {
  /** `"childSchema.childTable"` -> the partitioned tables above it, at every level */
  private readonly partitionToRoots = new Map<string, Set<string>>();
  /** `"rootSchema.rootTable"` -> every `"childSchema.childTable"` below it, at any depth */
  private readonly rootToPartitions = new Map<string, Set<string>>();
  /** `"rootSchema.rootTable"` -> `RelationInfo` */
  private readonly rootRelations = new Map<string, RelationInfo>();
  /** Known inspected OIDs so we don't re-query catalog on unrelated regular tables */
  private readonly knownOids = new Set<number>();
  /** OID -> `"schema.table"` for tracked partition children & roots so relcache updates detect detach/drop */
  private readonly trackedHierarchyOids = new Map<number, string>();

  hasInspectedOid(oid: number): boolean {
    return this.knownOids.has(oid);
  }

  isTrackedHierarchyOid(oid: number): boolean {
    return this.trackedHierarchyOids.has(oid);
  }

  /**
   * Registers or refreshes a relation's partition hierarchy metadata.
   * When `relation.relkind` is present (authoritative catalog introspection), any stale
   * parent/child mappings for detached or vanished partitions are evicted (#4583).
   */
  registerRelation(relation: RelationInfo): { detachedRoots: Set<string> } {
    const detachedRoots = new Set<string>();
    this.knownOids.add(relation.oid);
    const selfKey = `${relation.schema}.${relation.table}`;
    const isAuthoritativeCatalog = relation.relkind !== undefined;

    // If this OID was previously tracked under a different `schema.table` name, evict old key
    const prevKeyForOid = this.trackedHierarchyOids.get(relation.oid);
    if (prevKeyForOid && prevKeyForOid !== selfKey) {
      this.unlinkFromAll(prevKeyForOid, detachedRoots);
    }

    if (
      relation.relkind === "p" ||
      (relation.children && relation.children.length > 0)
    ) {
      this.rootRelations.set(selfKey, relation);
      this.trackedHierarchyOids.set(relation.oid, selfKey);
      let set = this.rootToPartitions.get(selfKey);
      if (!set) {
        set = new Set();
        this.rootToPartitions.set(selfKey, set);
      }
      if (relation.children) {
        const currentChildKeys = new Set<string>();
        for (const child of relation.children) {
          const childKey = `${child.schema}.${child.table}`;
          currentChildKeys.add(childKey);
          this.link(childKey, selfKey);
          if (child.oid !== undefined) {
            this.knownOids.add(child.oid);
            this.trackedHierarchyOids.set(child.oid, childKey);
          }
        }
        if (isAuthoritativeCatalog) {
          for (const existingChildKey of Array.from(set)) {
            if (!currentChildKeys.has(existingChildKey)) {
              this.unlink(existingChildKey, selfKey);
              detachedRoots.add(selfKey);
            }
          }
        }
      }
    }

    const ancestors = relation.ancestors ?? (relation.parent ? [relation.parent] : []);
    // A relation stored before `ancestors` existed names only the topmost table. That does
    // not say that the partition left the tables in between.
    const namesEveryAncestor = relation.ancestors !== undefined || !relation.parent;
    const wasPartition = this.partitionToRoots.has(selfKey);
    if (isAuthoritativeCatalog && namesEveryAncestor) {
      const current = new Set(ancestors.map((a) => `${a.schema}.${a.table}`));
      for (const rootKey of this.getAncestors(selfKey)) {
        if (current.has(rootKey)) continue;
        this.unlink(selfKey, rootKey);
        detachedRoots.add(rootKey);
      }
    }
    for (const ancestor of ancestors) {
      const rootKey = `${ancestor.schema}.${ancestor.table}`;
      this.link(selfKey, rootKey);
      if (ancestor.oid !== undefined) {
        this.trackedHierarchyOids.set(ancestor.oid, rootKey);
      }
    }
    // Also once detached, so that the Relation frame after an `ATTACH PARTITION` makes the
    // server read the catalog again.
    if (wasPartition || ancestors.length > 0) {
      this.trackedHierarchyOids.set(relation.oid, selfKey);
    }

    return { detachedRoots };
  }

  /**
   * Evicts a vanished/dropped relation by OID and/or `schema.table` (#4583).
   */
  evictRelation(target: {
    oid?: number;
    schema?: string;
    table?: string;
  }): { detachedRoots: Set<string> } {
    const detachedRoots = new Set<string>();
    const keysToEvict = new Set<string>();

    if (target.oid !== undefined) {
      this.knownOids.delete(target.oid);
      const trackedKey = this.trackedHierarchyOids.get(target.oid);
      if (trackedKey) {
        keysToEvict.add(trackedKey);
        this.trackedHierarchyOids.delete(target.oid);
      }
    }
    if (target.schema && target.table) {
      keysToEvict.add(`${target.schema}.${target.table}`);
    }

    for (const key of keysToEvict) {
      this.unlinkFromAll(key, detachedRoots);
      const children = this.rootToPartitions.get(key);
      if (children) {
        for (const childKey of [...children]) this.unlink(childKey, key);
        this.rootToPartitions.delete(key);
        this.rootRelations.delete(key);
        detachedRoots.add(key);
      }
    }

    return { detachedRoots };
  }

  /** Routes these partitions' changes to `rootKey` too. */
  addPartitions(rootKey: string, added: Iterable<{ oid: number; schema: string; table: string }>): void {
    for (const { oid, schema, table } of added) {
      const key = `${schema}.${table}`;
      this.link(key, rootKey);
      this.trackedHierarchyOids.set(oid, key);
    }
  }

  private link(childKey: string, rootKey: string): void {
    let roots = this.partitionToRoots.get(childKey);
    if (!roots) this.partitionToRoots.set(childKey, (roots = new Set()));
    roots.add(rootKey);
    let children = this.rootToPartitions.get(rootKey);
    if (!children) this.rootToPartitions.set(rootKey, (children = new Set()));
    children.add(childKey);
  }

  private unlink(childKey: string, rootKey: string): void {
    this.rootToPartitions.get(rootKey)?.delete(childKey);
    const roots = this.partitionToRoots.get(childKey);
    if (roots?.delete(rootKey) && roots.size === 0) this.partitionToRoots.delete(childKey);
  }

  private unlinkFromAll(childKey: string, detachedRoots: Set<string>): void {
    for (const rootKey of this.getAncestors(childKey)) {
      this.unlink(childKey, rootKey);
      detachedRoots.add(rootKey);
    }
  }

  /** The known partitioned tables above this one, at every level. */
  getAncestors(partitionTableKey: string): string[] {
    return [...(this.partitionToRoots.get(partitionTableKey) ?? [])];
  }

  getRootRelation(rootTableKey: string): RelationInfo | undefined {
    return this.rootRelations.get(rootTableKey);
  }

  hasAnyPartitions(): boolean {
    return (
      this.partitionToRoots.size > 0 ||
      this.rootToPartitions.size > 0 ||
      this.rootRelations.size > 0 ||
      this.trackedHierarchyOids.size > 0
    );
  }

  /**
   * Expands a DML change on a child partition into one more change for every known
   * partitioned table above it.
   */
  expandDmlChange(
    change: Exclude<WalChange, { kind: "truncate" }>
  ): Array<Exclude<WalChange, { kind: "truncate" }>> {
    const expanded = [change];
    const roots = this.partitionToRoots.get(`${change.relation.schema}.${change.relation.table}`);
    for (const rootKey of roots ?? []) {
      const [schema, table] = splitTableKey(rootKey);
      const relation = this.rootRelations.get(rootKey) ?? { ...change.relation, schema, table };
      expanded.push({ ...change, relation });
    }
    return expanded;
  }

  // A parent catalog lists all descendants, even when another query also
  // tracks an intermediate parent. Only fully emptied tables get a truncate.
  // Callers that need to distinguish partial truncation receive those parents
  // separately. Otherwise keep the public API's union of affected tables.
  expandTruncatedTables(truncatedKeys: Iterable<string>, partial?: Set<string>): Set<string> {
    const keys = new Set(truncatedKeys);
    const full = new Set(keys);
    for (const key of keys) {
      for (const child of this.rootToPartitions.get(key) ?? []) full.add(child);
    }
    for (const [parent, children] of this.rootToPartitions) {
      if (full.has(parent)) continue;
      const [small, large] = children.size < keys.size ? [children, keys] : [keys, children];
      for (const key of small) {
        if (large.has(key)) {
          (partial ?? full).add(parent);
          break;
        }
      }
    }
    return full;
  }
}

function splitTableKey(key: string): [string, string] {
  const dot = key.indexOf(".");
  if (dot === -1) return ["public", key];
  return [key.slice(0, dot), key.slice(dot + 1)];
}
