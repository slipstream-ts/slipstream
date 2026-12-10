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

import type { RelationInfo, RowData, WalChange } from "../types.ts";

export class PartitionRegistry {
  /** `"childSchema.childTable"` -> `"rootSchema.rootTable"` */
  private readonly partitionToRoot = new Map<string, string>();
  /** `"rootSchema.rootTable"` -> `Set<"childSchema.childTable">` */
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
      const prevRoot = this.partitionToRoot.get(prevKeyForOid);
      if (prevRoot) {
        this.partitionToRoot.delete(prevKeyForOid);
        this.rootToPartitions.get(prevRoot)?.delete(prevKeyForOid);
        detachedRoots.add(prevRoot);
      }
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
          set.add(childKey);
          this.partitionToRoot.set(childKey, selfKey);
          if (child.oid !== undefined) {
            this.knownOids.add(child.oid);
            this.trackedHierarchyOids.set(child.oid, childKey);
          }
        }
        if (isAuthoritativeCatalog) {
          for (const existingChildKey of Array.from(set)) {
            if (!currentChildKeys.has(existingChildKey)) {
              set.delete(existingChildKey);
              if (this.partitionToRoot.get(existingChildKey) === selfKey) {
                this.partitionToRoot.delete(existingChildKey);
              }
              detachedRoots.add(selfKey);
            }
          }
        }
      }
    }

    if (relation.parent) {
      const rootKey = `${relation.parent.schema}.${relation.parent.table}`;
      const oldRoot = this.partitionToRoot.get(selfKey);
      if (oldRoot && oldRoot !== rootKey) {
        this.rootToPartitions.get(oldRoot)?.delete(selfKey);
        detachedRoots.add(oldRoot);
      }
      this.partitionToRoot.set(selfKey, rootKey);
      this.trackedHierarchyOids.set(relation.oid, selfKey);
      if (relation.parent.oid !== undefined) {
        this.trackedHierarchyOids.set(relation.parent.oid, rootKey);
      }
      let set = this.rootToPartitions.get(rootKey);
      if (!set) {
        set = new Set();
        this.rootToPartitions.set(rootKey, set);
      }
      set.add(selfKey);
    } else if (isAuthoritativeCatalog) {
      // Authoritative catalog confirms `relation` has no parent (e.g. `ALTER TABLE ... DETACH PARTITION`).
      // Retain `relation.oid` in `trackedHierarchyOids` if it was previously part of a hierarchy so a
      // subsequent `ATTACH PARTITION` Relation frame remains eligible for catalog re-inspection.
      const oldRoot = this.partitionToRoot.get(selfKey);
      if (oldRoot) {
        this.partitionToRoot.delete(selfKey);
        this.rootToPartitions.get(oldRoot)?.delete(selfKey);
        detachedRoots.add(oldRoot);
        this.trackedHierarchyOids.set(relation.oid, selfKey);
      }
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
      const oldRoot = this.partitionToRoot.get(key);
      if (oldRoot) {
        this.partitionToRoot.delete(key);
        this.rootToPartitions.get(oldRoot)?.delete(key);
        detachedRoots.add(oldRoot);
      }
      const children = this.rootToPartitions.get(key);
      if (children) {
        for (const childKey of children) {
          if (this.partitionToRoot.get(childKey) === key) {
            this.partitionToRoot.delete(childKey);
          }
        }
        this.rootToPartitions.delete(key);
        this.rootRelations.delete(key);
        detachedRoots.add(key);
      }
    }

    return { detachedRoots };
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
    return (
      this.partitionToRoot.size > 0 ||
      this.rootToPartitions.size > 0 ||
      this.rootRelations.size > 0 ||
      this.trackedHierarchyOids.size > 0
    );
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

    const rootChange = projectChangeOntoRoot(change, rootRel);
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

/**
 * Column names of the root that a child's rows must be cut down to, or null when the child
 * has no column the root lacks (every partition: they share the root's columns). A table
 * that inherits from another can add columns of its own, and `SELECT * FROM root` does not
 * show them, so neither may a shape on the root (#112).
 */
const projectionCache = new WeakMap<RelationInfo, WeakMap<RelationInfo, Set<string> | null>>();

function rootProjection(child: RelationInfo, root: RelationInfo): Set<string> | null {
  let byRoot = projectionCache.get(child);
  if (!byRoot) {
    byRoot = new WeakMap();
    projectionCache.set(child, byRoot);
  }
  let names = byRoot.get(root);
  if (names === undefined) {
    const rootNames = new Set(root.columns.map((c) => c.name));
    names = child.columns.some((c) => !rootNames.has(c.name)) ? rootNames : null;
    byRoot.set(root, names);
  }
  return names;
}

function pick(row: RowData, names: Set<string>): RowData {
  const out: RowData = {};
  for (const name of Object.keys(row)) {
    if (names.has(name)) out[name] = row[name];
  }
  return out;
}

export function projectChangeOntoRoot(
  change: Exclude<WalChange, { kind: "truncate" }>,
  rootRel: RelationInfo
): Exclude<WalChange, { kind: "truncate" }> {
  const names = rootProjection(change.relation, rootRel);
  if (!names) return { ...change, relation: rootRel };
  switch (change.kind) {
    case "insert":
      return { kind: "insert", relation: rootRel, newRow: pick(change.newRow, names) };
    case "update":
      return {
        kind: "update",
        relation: rootRel,
        newRow: pick(change.newRow, names),
        oldRow: change.oldRow ? pick(change.oldRow, names) : null,
        keyRow: change.keyRow ? pick(change.keyRow, names) : null,
        unchangedToastColumns: new Set(
          [...change.unchangedToastColumns].filter((c) => names.has(c))
        ),
      };
    case "delete":
      return {
        kind: "delete",
        relation: rootRel,
        oldRow: change.oldRow ? pick(change.oldRow, names) : null,
        keyRow: change.keyRow ? pick(change.keyRow, names) : null,
      };
  }
}
