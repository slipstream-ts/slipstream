/**
 * `ShapeManager`: Coordinates all active Shape instances, deduplicates concurrent
 * snapshot creation, manages `PublicationManager` table registration, routes partitioned
 * table DML & `TRUNCATE`s, orchestrates multi-level subquery Shape dependencies,
 * and routes incoming WAL transactions in O(1) via equality indexing.
 */

import { randomUUID } from "node:crypto";
import {
  relationsHaveSameShape,
  type PgOutputTransactionAssembler,
  type SchemaChangeEvent,
} from "../pg/ingestor.ts";
import type { PublicationManager } from "../pg/publication-manager.ts";
import { buildOrderedParamList, rewriteSqlPlaceholders } from "../pg/wire.ts";
import type { CompactionOptions, ShapeLogStore } from "../storage/interface.ts";
import type {
  CommittedTransaction,
  PgSnapshot,
  RelationColumn,
  RelationInfo,
  RowData,
  ShapeDefinition,
  SnapshotProvider,
  SubsetParams,
  SubsetSnapshotResult,
  WalChange,
  WalChangeSource,
} from "../types.ts";
import {
  WhereConstantError,
  resolveWhereConstants,
  restoreWhereConstants,
} from "../where/constants.ts";
import {
  canonicalIndexString,
  compileWhereClause,
  type CompiledWhereFilter,
} from "../where/evaluator.ts";
import { tokenizeWhereClause } from "../where/lexer.ts";
import {
  evaluateSubsetInMemory,
  normalizeAndValidateSubset,
} from "../where/subset.ts";
import { ShapeValidationError, buildRowKey, computeShapeKey } from "./key.ts";
import { PartitionRegistry } from "./partitions.ts";
import {
  ShapeInstance,
  type ShapeTransactionRun,
} from "./shape-instance.ts";
import { compileSubqueryPlan } from "./subquery-tags.ts";

interface ShapeRoutingMeta {
  eq?: { col: string; val: string };
}

/**
 * Shapes holding a row. Almost every row sits in at most one shape per table,
 * so a lone shape is stored directly and a Set is only made for the second.
 */
type RowMembers = ShapeInstance | Set<ShapeInstance>;

interface TableRoutingBucket {
  boundInstances: Set<ShapeInstance>;
  unfiltered: Set<ShapeInstance>;
  complexFiltered: Set<ShapeInstance>;
  equalityIndex: Map<string, Map<string, Set<ShapeInstance>>>;
  rowMembership: Map<string, RowMembers>;
}

/**
 * WAL commits that arrive while a new shape's snapshot is being taken. They are
 * replayed onto the shape once the snapshot is in, unless the snapshot already
 * contains them.
 */
interface InFlightWalBuffer {
  txs: CommittedTransaction[];
  /**
   * Commits whose changes could not be kept here (too large for memory, see
   * `ApplyTransactionOptions`). If the snapshot does not contain one of them, the
   * shape would miss it, so the snapshot is taken again.
   */
  unbuffered: Array<{ xid: number; lsn: bigint }>;
}

/** A shape being created: the buffer for its WAL commits and the tables it reads. */
interface InFlightCreation {
  buffer: InFlightWalBuffer;
  /** `null` when the tables are not known in advance (no catalog lookup available). */
  tables: string[] | null;
  registered: boolean;
}

export interface ApplyTransactionOptions {
  /**
   * The transaction's changes in bounded pieces, in WAL order, when they are not
   * in `tx.changes` (a transaction too large to hold in memory, #98). The pieces
   * are applied inside the same single store transaction as `tx.changes` would be.
   */
  source?: WalChangeSource;
  /**
   * Shapes that wanted changes of this transaction which could not be kept at all
   * (no room in memory and none on disk). They are invalidated (`409 must-refetch`)
   * in the same store transaction that saves the replication position.
   */
  invalidateShapes?: Iterable<ShapeInstance>;
}

export interface ShapeManagerOptions {
  store: ShapeLogStore;
  snapshotProvider: SnapshotProvider;
  publicationManager?: PublicationManager;
  /** When true, caller (`startElectricServer`) explicitly awaits `restorePublication()` instead of fire-and-forget constructor restore. */
  deferPublicationRestore?: boolean;
  chunkBytesThreshold?: number;
  snapshotBatchSize?: number;
  stackId?: string;
  autoCompactThreshold?: number;
  autoCompactKeepTail?: number;
  /**
   * How many changes of one transaction are routed and applied per piece (default
   * 1000). Memory used while applying a transaction grows with the piece, not with
   * the transaction.
   */
  applyChunkChanges?: number;
  onShapeError?: (handle: string, error: Error) => void;
}

export class ShapeManager {
  private readonly store: ShapeLogStore;
  private readonly snapshotProvider: SnapshotProvider;
  private readonly publicationManager?: PublicationManager;
  private readonly chunkBytesThreshold?: number;
  private readonly snapshotBatchSize: number;
  private readonly stackId: string;
  private readonly autoCompactThreshold: number;
  private readonly autoCompactKeepTail: number;
  private readonly applyChunkChanges: number;
  private readonly onShapeError?: (handle: string, error: Error) => void;

  public readonly partitions = new PartitionRegistry();

  private readonly byHandle = new Map<string, ShapeInstance>();
  private readonly activeByShapeKey = new Map<string, ShapeInstance>();
  private readonly inFlightByShapeKey = new Map<string, Promise<ShapeInstance>>();
  /**
   * Bumped by `resetAllShapes()`. A snapshot that started under an older epoch may
   * predate the replication stream's new starting point, so it is thrown away.
   */
  private resetEpoch = 0;
  private readonly tableRouters = new Map<string, TableRoutingBucket>();
  private readonly shapeRoutingMeta = new WeakMap<
    ShapeInstance,
    ShapeRoutingMeta
  >();
  private readonly knownRelations = new Map<string, RelationInfo>();
  private readonly dependencyUnsubscribers = new Map<string, Array<() => void>>();
  private readonly dependentChildren = new Map<string, Set<ShapeInstance>>();
  /** Dependency shape handle -> number of commits whose move-ins/outs are still being applied. */
  private readonly pendingDependencyFlushes = new Map<string, number>();
  private markedDependencyFlushes: string[] = [];
  private readonly subqueryMoveQueues = new WeakMap<
    ShapeInstance,
    Promise<void>
  >();
  private activeAssembler: PgOutputTransactionAssembler | null = null;
  private globalLastProcessedLsn = 0n;

  private readonly inFlightWalBuffers = new Set<InFlightWalBuffer>();
  /** Tables of shapes being created -> how many creations read each. */
  private readonly inFlightCreationTables = new Map<string, number>();
  private inFlightCreationsOnUnknownTables = 0;
  /**
   * Set while a transaction is being received through the WAL intake (#98):
   * the tables on which it has already let a change go because nothing wanted it,
   * and what to run once the transaction has been applied or abandoned.
   */
  private intake: {
    droppedTables: Set<string>;
    settled: Array<() => void>;
    /** Shapes whose creation finished while the transaction was arriving. */
    created: ShapeInstance[];
  } | null = null;
  /** Entry count of each shape right after its last auto-compaction. */
  private readonly compactedEntryCounts = new WeakMap<ShapeInstance, number>();

  constructor(options: ShapeManagerOptions) {
    this.store = options.store;
    this.snapshotProvider = options.snapshotProvider;
    this.publicationManager = options.publicationManager;
    this.chunkBytesThreshold = options.chunkBytesThreshold;
    this.snapshotBatchSize = options.snapshotBatchSize ?? 2000;
    this.stackId = options.stackId ?? "electric-ts";
    this.autoCompactThreshold = options.autoCompactThreshold ?? 10_000;
    this.autoCompactKeepTail = options.autoCompactKeepTail ?? 500;
    this.applyChunkChanges = Math.max(
      1,
      Math.floor(options.applyChunkChanges ?? 1000)
    );
    this.onShapeError = options.onShapeError;
    this.globalLastProcessedLsn = this.store.getLastAppliedLsn();
    this.rehydratePersistedShapes(Boolean(options.deferPublicationRestore));
  }

  private draining = false;

  /** True once `drainLiveRequests()` has been called during shutdown. */
  get isDraining(): boolean {
    return this.draining;
  }

  /**
   * Starts draining live requests: every pending long-poll answers at once with the
   * client's current offset, open SSE streams end with an `up-to-date` message, and
   * live requests that arrive later answer without waiting. Clients then reconnect
   * (to this or the next instance) at their last offset.
   */
  drainLiveRequests(): void {
    this.draining = true;
    for (const shape of this.byHandle.values()) {
      shape.releaseWaiters();
    }
  }

  attachAssembler(assembler: PgOutputTransactionAssembler): void {
    this.activeAssembler = assembler;
    for (const rel of this.knownRelations.values()) {
      assembler.seedRelation(rel);
    }
  }

  getKnownRelations(): RelationInfo[] {
    return Array.from(this.knownRelations.values());
  }

  getGlobalLastSeenLsnString(fallbackShapeLsn: bigint): string {
    const best =
      this.globalLastProcessedLsn > fallbackShapeLsn
        ? this.globalLastProcessedLsn
        : fallbackShapeLsn;
    return best.toString(10);
  }

  private recordKnownRelation(
    rel: RelationInfo,
    invalidateDetached = true
  ): Set<string> {
    const existingAsmRel = this.activeAssembler?.getRelation(rel.oid);
    const effectiveRel = existingAsmRel
      ? mergeWalRelationWithCatalog(existingAsmRel, rel)
      : rel;
    this.knownRelations.set(
      `${effectiveRel.schema}.${effectiveRel.table}`,
      effectiveRel
    );
    const { detachedRoots } = this.partitions.registerRelation(effectiveRel);
    this.activeAssembler?.seedRelation(effectiveRel);
    if (invalidateDetached) {
      for (const rootKey of detachedRoots) {
        this.invalidateTableShapes(rootKey);
      }
    }
    return detachedRoots;
  }

  /**
   * Invoked when `pgoutput` emits a `Relation` frame (e.g. for a newly attached or
   * freshly detached/dropped partition after a PostgreSQL relcache invalidation).
   */
  async handleObservedRelation(rel: RelationInfo): Promise<void> {
    const shouldInspect =
      !this.partitions.hasInspectedOid(rel.oid) ||
      this.partitions.isTrackedHierarchyOid(rel.oid);
    if (!shouldInspect) {
      return;
    }
    if (
      this.partitions.hasAnyPartitions() &&
      this.snapshotProvider.getRelationInfoByOid
    ) {
      try {
        const fullRel = await this.snapshotProvider.getRelationInfoByOid(
          rel.oid
        );
        if (fullRel) {
          const walRel = this.activeAssembler?.getRelation(rel.oid) ?? rel;
          this.recordKnownRelation(mergeWalRelationWithCatalog(walRel, fullRel));
        } else if (this.partitions.isTrackedHierarchyOid(rel.oid)) {
          const { detachedRoots } = this.partitions.evictRelation({
            oid: rel.oid,
            schema: rel.schema,
            table: rel.table,
          });
          for (const rootKey of detachedRoots) {
            this.invalidateTableShapes(rootKey);
          }
        }
      } catch {
        // Ignore transient catalog lookup errors
      }
    }
  }

  /**
   * Re-registers shapes rehydrated from storage with the `PublicationManager` after a
   * restart. Without this, the manager only knows about shapes created since boot,
   * and its next publication update drops every rehydrated shape's table from the
   * publication, which silently stops WAL for those shapes.
   *
   * A rehydrated shape whose table is already missing from the publication may have
   * missed changes (pgoutput skips rows for tables outside the publication at decode
   * time), so it is invalidated: clients get `409 must-refetch` and resync.
   */
  async restorePublication(
    preloadedTables?: ReadonlyArray<{
      oid: number;
      schema: string;
      table: string;
    }>
  ): Promise<void> {
    const pm = this.publicationManager;
    if (!pm) return;
    const shapes = Array.from(this.byHandle.values()).filter(
      (s) => !s.isInvalidated
    );
    if (shapes.length === 0) return;

    const rawTables = preloadedTables ?? (await pm.getPublicationTables());
    const publishedByName = new Map(
      rawTables.map((t) => [`${t.schema}.${t.table}`, t])
    );
    const entries: Array<{
      handle: string;
      relations: Array<{ oid: number; schema: string; table: string }>;
    }> = [];
    for (const shape of shapes) {
      if (shape.isInvalidated) continue;
      const rel = shape.currentRelation;
      const pubTable = publishedByName.get(`${rel.schema}.${rel.table}`);
      const oidMismatch =
        pubTable !== undefined &&
        rel.oid > 0 &&
        pubTable.oid > 0 &&
        pubTable.oid !== rel.oid;
      if (!pubTable || oidMismatch) {
        this.invalidateShapeInstance(
          shape,
          `${Date.now()}-${randomUUID().slice(0, 12)}`
        );
        // Delete it from storage too, so a later restart (after the table is back in
        // the publication) can't rehydrate the stale handle as valid.
        this.store.deleteShape(shape.handle);
        continue;
      }
      entries.push({
        handle: shape.handle,
        relations: [{ oid: rel.oid, schema: rel.schema, table: rel.table }],
      });
      for (const child of rel.children ?? []) {
        if (child.oid !== undefined) {
          entries.push({
            handle: `${shape.handle}:part:${child.schema}.${child.table}`,
            relations: [
              { oid: child.oid, schema: child.schema, table: child.table },
            ],
          });
        }
      }
    }
    await pm.restoreShapes(entries);
  }

  private rehydratePersistedShapes(deferPublicationRestore = false): void {
    const restoredInstances: ShapeInstance[] = [];

    for (const handle of this.store.listHandles()) {
      if (handle.startsWith("lq-")) continue;
      const meta = this.store.getShapeMeta(handle);
      if (!meta || !meta.relation) continue;

      // The filter's constants were put in Postgres's canonical form when the shape was
      // created, and that form was stored with it. A shape this can't be redone for (created
      // before constants were canonicalized, or using something no longer supported) would
      // select different rows than Postgres, so it is dropped: its clients get a 409 and
      // re-create it against the database.
      let whereFilter: CompiledWhereFilter | null = null;
      if (meta.definition.where) {
        const restored = this.restoreWhereFilter(meta.definition, meta.relation);
        if ("reason" in restored) {
          this.onShapeError?.(
            handle,
            new Error(`Dropping persisted shape ${handle}: ${restored.reason}`)
          );
          this.store.deleteShape(handle);
          continue;
        }
        whereFilter = restored.filter;
      }

      this.recordKnownRelation(meta.relation, false);

      const instance = new ShapeInstance({
        handle: meta.handle,
        shapeKey: meta.shapeKey,
        definition: meta.definition,
        store: this.store,
        chunkBytesThreshold:
          meta.chunkBytesThreshold ?? this.chunkBytesThreshold,
        stackId: this.stackId,
        whereFilter,
      });

      const tableKey = `${meta.definition.schema}.${meta.definition.table}`;
      const bucket = this.ensureTableBucket(tableKey);

      this.bindRowMembershipCallback(bucket, instance);

      if (instance.rehydrateFromStore(meta.relation)) {
        if (instance.lastSeenLsn > this.globalLastProcessedLsn) {
          this.globalLastProcessedLsn = instance.lastSeenLsn;
        }
        this.registerShapeRouting(bucket, instance);
        this.byHandle.set(handle, instance);
        this.activeByShapeKey.set(meta.shapeKey, instance);
        restoredInstances.push(instance);
      } else {
        // Incomplete snapshot left over from a crash — clean it up so next request re-snapshots cleanly
        this.unregisterShapeRouting(tableKey, bucket, instance);
        this.store.deleteShape(handle);
      }
    }

    // Second pass: re-seed subquery dependency value sets & live projection subscribers,
    // evicting any outer subquery shape whose inner dependency shape is missing from storage (#4493)
    // or whose dependency had an unfinished move-in/move-out when the server stopped.
    const wiredHandles = new Set<string>();
    const failedHandles = new Set<string>();
    const interruptedDependencyHandles = new Set<string>(
      this.store.getPendingDependencyFlush?.() ?? []
    );

    const evictOrphanedRehydratedShape = (inst: ShapeInstance): void => {
      failedHandles.add(inst.handle);
      const tk = `${inst.definition.schema}.${inst.definition.table}`;
      const b = this.tableRouters.get(tk);
      if (b) {
        this.unregisterShapeRouting(tk, b, inst);
      }
      this.byHandle.delete(inst.handle);
      if (this.activeByShapeKey.get(inst.shapeKey) === inst) {
        this.activeByShapeKey.delete(inst.shapeKey);
      }
      const unsubs = this.dependencyUnsubscribers.get(inst.handle);
      if (unsubs) {
        for (const fn of unsubs) fn();
        this.dependencyUnsubscribers.delete(inst.handle);
      }
      this.store.deleteShape(inst.handle);
    };

    const ensureRehydratedDependencies = (
      inst: ShapeInstance,
      visiting: Set<string>
    ): boolean => {
      if (!inst.whereFilter || inst.whereFilter.subqueries.length === 0) {
        return true;
      }
      if (wiredHandles.has(inst.handle)) {
        return true;
      }
      if (failedHandles.has(inst.handle) || visiting.has(inst.handle)) {
        return false;
      }

      visiting.add(inst.handle);
      const depShapes: Array<{
        depIndex: number;
        columns: string[];
        shape: ShapeInstance;
      }> = [];

      for (let idx = 0; idx < inst.whereFilter.subqueries.length; idx++) {
        const sub = inst.whereFilter.subqueries[idx]!;
        const depSchema = sub.schema ?? inst.definition.schema;
        const { where: depWhere, params: depParams } =
          remapSubqueryWhereAndParams(
            sub.whereSql,
            inst.definition.params,
            sub.alias,
            depSchema,
            sub.table
          );
        const depDef: ShapeDefinition = {
          schema: depSchema,
          table: sub.table,
          where: depWhere,
          ...(depParams ? { params: depParams } : {}),
          replica: "full",
        };
        const depShape = this.activeByShapeKey.get(computeShapeKey(depDef));
        if (
          !depShape ||
          interruptedDependencyHandles.has(depShape.handle) ||
          !ensureRehydratedDependencies(depShape, visiting)
        ) {
          visiting.delete(inst.handle);
          evictOrphanedRehydratedShape(inst);
          return false;
        }
        depShapes.push({
          depIndex: idx,
          columns: sub.columns,
          shape: depShape,
        });
      }

      visiting.delete(inst.handle);

      for (const dep of depShapes) {
        const initialSet = dep.shape.computeProjectedValueSet(dep.columns);
        inst.setSubqueryDependencyState(
          dep.depIndex,
          dep.shape.handle,
          initialSet,
          dep.shape.currentRelation
        );
      }
      this.wireSubqueryDependencySubscribers(inst, depShapes);
      wiredHandles.add(inst.handle);
      return true;
    };

    for (const inst of restoredInstances) {
      if (!failedHandles.has(inst.handle)) {
        ensureRehydratedDependencies(inst, new Set());
      }
    }
    if (interruptedDependencyHandles.size > 0) {
      this.store.setPendingDependencyFlush?.([]);
    }

    // Re-register surviving restored shapes with PublicationManager so reference counts persist across restarts
    if (this.publicationManager && !deferPublicationRestore) {
      const pubEntries: Array<{
        handle: string;
        relations: Array<{ oid: number; schema: string; table: string }>;
      }> = [];
      for (const inst of restoredInstances) {
        if (failedHandles.has(inst.handle)) continue;
        const rel = inst.currentRelation;
        if (!rel) continue;
        pubEntries.push({
          handle: inst.handle,
          relations: [{ oid: rel.oid, schema: rel.schema, table: rel.table }],
        });
        if (rel.children && rel.children.length > 0) {
          for (const child of rel.children) {
            if (child.oid !== undefined) {
              pubEntries.push({
                handle: `${inst.handle}:part:${child.schema}.${child.table}`,
                relations: [
                  { oid: child.oid, schema: child.schema, table: child.table },
                ],
              });
            }
          }
        }
      }
      if (pubEntries.length > 0) {
        void this.publicationManager.restoreShapes(pubEntries).catch(() => {});
      }
    }
  }

  private wireSubqueryDependencySubscribers(
    instance: ShapeInstance,
    depShapes: Array<{
      depIndex: number;
      columns: string[];
      shape: ShapeInstance;
    }>,
    seededSets?: ReadonlyMap<number, ReadonlySet<string>>
  ): Array<() => void> {
    const unsubs: Array<() => void> = [];
    for (const dep of depShapes) {
      let depChildren = this.dependentChildren.get(dep.shape.handle);
      if (!depChildren) {
        depChildren = new Set();
        this.dependentChildren.set(dep.shape.handle, depChildren);
      }
      depChildren.add(instance);

      let latestLiveSet: ReadonlySet<string> = new Set(
        instance.getSubqueryValuesMap().get(dep.depIndex) ?? []
      );
      const valueEpochs = new Map<string, number>();
      const pendingEpochRefs = new Map<string, number>();

      const unsub = dep.shape.subscribeProjectedValues(
        dep.columns,
        (added, removed, txContext, currentSet) => {
          latestLiveSet = currentSet;
          if (instance.isInvalidated) return;

          const polarity =
            instance.subqueryPlan?.dependencyPolarities.get(dep.depIndex) ??
            "positive";

          const hasMoveOut =
            (polarity === "positive" && removed.size > 0) ||
            (polarity === "negated" && added.size > 0);
          const hasMoveIn =
            (polarity === "positive" && added.size > 0) ||
            (polarity === "negated" && removed.size > 0);

          // Bump epochs for any key currently watched by an in-flight/queued move-in so
          // concurrent revocations/regrants invalidate stale queries without retaining idle keys.
          for (const v of added) {
            if (valueEpochs.has(v)) {
              valueEpochs.set(v, valueEpochs.get(v)! + 1);
            }
          }
          for (const v of removed) {
            if (valueEpochs.has(v)) {
              valueEpochs.set(v, valueEpochs.get(v)! + 1);
            }
          }

          const moveInCandidateEpochs = new Map<string, number>();
          if (hasMoveIn) {
            const moveInKeys = polarity === "positive" ? added : removed;
            for (const v of moveInKeys) {
              if (!valueEpochs.has(v)) {
                valueEpochs.set(v, 1);
              }
              pendingEpochRefs.set(v, (pendingEpochRefs.get(v) ?? 0) + 1);
              moveInCandidateEpochs.set(v, valueEpochs.get(v)!);
            }
          }

          // Execute move-out revocations immediately (without waiting behind an in-flight move-in
          // query) so nested subquery hierarchies (e.g. messages -> rooms -> orgs) evict revoked
          // rows and propagate downstream projection removals before concurrent WAL arrives (#4861).
          let moveOutPromise: Promise<void> | undefined;
          if (hasMoveOut) {
            moveOutPromise = (async () => {
              if (instance.isInvalidated) return;
              try {
                if (polarity === "positive") {
                  const safeOutSet = new Set(
                    instance.getSubqueryValuesMap().get(dep.depIndex) ?? []
                  );
                  for (const r of removed) safeOutSet.delete(r);
                  for (const v of Array.from(safeOutSet)) {
                    if (!latestLiveSet.has(v)) safeOutSet.delete(v);
                  }
                  await instance.applySubqueryMoveOut({
                    dependencyIndex: dep.depIndex,
                    depHandle: dep.shape.handle,
                    polarity: "positive",
                    changedValues: removed,
                    updatedDependencySet: safeOutSet,
                    txContext,
                  });
                } else {
                  const safeBlockSet = new Set(
                    instance.getSubqueryValuesMap().get(dep.depIndex) ?? []
                  );
                  for (const a of added) safeBlockSet.add(a);
                  for (const v of latestLiveSet) safeBlockSet.add(v);
                  await instance.applySubqueryMoveOut({
                    dependencyIndex: dep.depIndex,
                    depHandle: dep.shape.handle,
                    polarity: "negated",
                    changedValues: added,
                    updatedDependencySet: safeBlockSet,
                    txContext,
                  });
                }
              } catch (err) {
                this.isolateShapeError(instance, err);
              }
            })();
          }

          if (!hasMoveIn) {
            return moveOutPromise;
          }

          const moveInPromise = this.enqueueSubqueryMove(instance, async () => {
            try {
              if (moveOutPromise) {
                await moveOutPromise;
              }
              if (instance.isInvalidated) return;
              if (polarity === "positive") {
                const stillAdded = new Set<string>();
                for (const [v, expectedEpoch] of moveInCandidateEpochs) {
                  if (
                    latestLiveSet.has(v) &&
                    valueEpochs.get(v) === expectedEpoch
                  ) {
                    stillAdded.add(v);
                  }
                }
                if (stillAdded.size === 0) return;

                const moveInData = await this.queryMoveInCandidates(
                  instance,
                  dep.depIndex,
                  stillAdded
                );
                if (instance.isInvalidated) return;

                // Re-check cached projection set & epoch after async Postgres query so values
                // revoked while the query was in flight are never delivered or re-enabled (#4861).
                const postQueryAuthorized = new Set<string>();
                for (const v of stillAdded) {
                  if (
                    latestLiveSet.has(v) &&
                    valueEpochs.get(v) === moveInCandidateEpochs.get(v)
                  ) {
                    postQueryAuthorized.add(v);
                  }
                }
                if (postQueryAuthorized.size === 0) return;

                const nextActiveSet = new Set(
                  instance.getSubqueryValuesMap().get(dep.depIndex) ?? []
                );
                for (const v of postQueryAuthorized) {
                  nextActiveSet.add(v);
                }
                for (const v of Array.from(nextActiveSet)) {
                  if (!latestLiveSet.has(v)) nextActiveSet.delete(v);
                }

                await instance.applySubqueryMoveIn({
                  dependencyIndex: dep.depIndex,
                  updatedDependencySet: nextActiveSet,
                  candidateRows: moveInData.rows,
                  pgSnapshot: moveInData.pgSnapshot,
                  txContext,
                });
              } else {
                // Negated (`NOT IN`)
                const stillRemoved = new Set<string>();
                for (const [v, expectedEpoch] of moveInCandidateEpochs) {
                  if (
                    !latestLiveSet.has(v) &&
                    valueEpochs.get(v) === expectedEpoch
                  ) {
                    stillRemoved.add(v);
                  }
                }
                if (stillRemoved.size === 0) return;

                const moveInData = await this.queryMoveInCandidates(
                  instance,
                  dep.depIndex,
                  stillRemoved,
                  true
                );
                if (instance.isInvalidated) return;

                const postQueryUnblocked = new Set<string>();
                for (const v of stillRemoved) {
                  if (
                    !latestLiveSet.has(v) &&
                    valueEpochs.get(v) === moveInCandidateEpochs.get(v)
                  ) {
                    postQueryUnblocked.add(v);
                  }
                }
                if (postQueryUnblocked.size === 0) return;

                const nextBlockSet = new Set(
                  instance.getSubqueryValuesMap().get(dep.depIndex) ?? []
                );
                for (const v of postQueryUnblocked) {
                  nextBlockSet.delete(v);
                }
                for (const v of latestLiveSet) {
                  nextBlockSet.add(v);
                }

                await instance.applySubqueryMoveIn({
                  dependencyIndex: dep.depIndex,
                  updatedDependencySet: nextBlockSet,
                  candidateRows: moveInData.rows,
                  pgSnapshot: moveInData.pgSnapshot,
                  txContext,
                });
              }
            } catch (err) {
              this.isolateShapeError(instance, err);
            } finally {
              for (const v of moveInCandidateEpochs.keys()) {
                const remaining = (pendingEpochRefs.get(v) ?? 1) - 1;
                if (remaining <= 0) {
                  pendingEpochRefs.delete(v);
                  valueEpochs.delete(v);
                } else {
                  pendingEpochRefs.set(v, remaining);
                }
              }
            }
          });

          return moveOutPromise
            ? Promise.all([moveOutPromise, moveInPromise]).then(() => {})
            : moveInPromise;
        },
        seededSets?.has(dep.depIndex)
          ? { seededSet: seededSets.get(dep.depIndex) }
          : undefined
      );
      unsubs.push(unsub);
    }
    this.dependencyUnsubscribers.set(instance.handle, unsubs);
    return unsubs;
  }

  private restoreWhereFilter(
    def: ShapeDefinition,
    relation: RelationInfo
  ): { filter: CompiledWhereFilter } | { reason: string } {
    try {
      const compiled = compileWhereClause(def.where!, def.params);
      const problems = compiled.typeProblems(relation, { restored: true });
      if (problems.length > 0) return { reason: problems[0]! };
      const { filter, unresolved } = restoreWhereConstants(
        compiled,
        relation,
        def.whereConstants
      );
      if (unresolved > 0) {
        return {
          reason:
            "its where clause has a date/time, interval or similar constant whose Postgres form was not stored",
        };
      }
      return { filter };
    } catch (err) {
      return { reason: err instanceof Error ? err.message : String(err) };
    }
  }

  /**
   * Checks `filter` against the table's catalog metadata and puts its constants in Postgres's
   * canonical form. Throws `ShapeValidationError` (400) for anything the evaluator could not
   * evaluate the way Postgres does.
   */
  private async prepareWhereFilter(
    filter: CompiledWhereFilter,
    relation: RelationInfo
  ): Promise<{ filter: CompiledWhereFilter; constants: Record<string, string | null> }> {
    const known = new Set(relation.columns.map((c) => c.name));
    for (const col of filter.referencedColumns) {
      if (!known.has(col)) {
        throw new ShapeValidationError(
          "where",
          `Column "${col}" does not exist on table "${relation.schema}"."${relation.table}"`
        );
      }
    }
    // A clause whose rows depend on a collation the evaluator can't reproduce would silently
    // diverge from Postgres (#17).
    const collationProblems = filter.collationProblems(relation);
    if (collationProblems.length > 0) {
      throw new ShapeValidationError("where", collationProblems);
    }
    const typeProblems = filter.typeProblems(relation);
    if (typeProblems.length > 0) {
      throw new ShapeValidationError("where", typeProblems);
    }
    const provider = this.snapshotProvider;
    try {
      const resolved = await resolveWhereConstants(
        filter,
        relation,
        provider.canonicalizeValues ? (reqs) => provider.canonicalizeValues!(reqs) : undefined
      );
      if (resolved.unresolved > 0) {
        // Only a snapshot provider without `canonicalizeValues` gets here. Evaluating the
        // constant as written would select other rows than the snapshot query does.
        throw new ShapeValidationError(
          "where",
          "The where clause compares a date/time, interval, uuid, enum, bytea or jsonb value with a constant that Postgres has to convert, and this server's snapshot provider can't ask it to (it has no canonicalizeValues)."
        );
      }
      return resolved;
    } catch (err) {
      if (err instanceof WhereConstantError) {
        throw new ShapeValidationError("where", err.reasons);
      }
      throw err;
    }
  }

  private ensureRoutingMeta(instance: ShapeInstance): ShapeRoutingMeta {
    let meta = this.shapeRoutingMeta.get(instance);
    if (!meta) {
      meta = {};
      this.shapeRoutingMeta.set(instance, meta);
    }
    return meta;
  }

  private bindRowMembershipCallback(
    bucket: TableRoutingBucket,
    instance: ShapeInstance
  ): void {
    bucket.boundInstances.add(instance);
    // Row membership only matters for shapes routed through the equality index:
    // an UPDATE that moves a row out of `col = val` may carry no old value for
    // `col`, so the row key is the only way to find the shape. Unfiltered shapes
    // see every change on their table anyway, so tracking their rows would cost
    // a key string per row for nothing. Whether a filtered shape uses the
    // equality index is only known once its relation is (`registerShapeRouting`),
    // so every filtered shape is tracked until then.
    if (!instance.whereFilter) {
      instance.onRowMembershipChange = undefined;
      return;
    }
    this.ensureRoutingMeta(instance);
    instance.onRowMembershipChange = (rowKey, isMember, inst) => {
      if (isMember) {
        addRowMember(bucket.rowMembership, rowKey, inst);
      } else {
        removeRowMember(bucket.rowMembership, rowKey, inst);
      }
    };
  }

  getShapeByHandle(handle: string): ShapeInstance | undefined {
    return this.byHandle.get(handle);
  }

  getActiveShapeByDefinition(def: ShapeDefinition): ShapeInstance | undefined {
    const key = computeShapeKey(def);
    const inst = this.activeByShapeKey.get(key);
    return inst && !inst.isInvalidated ? inst : undefined;
  }

  /**
   * Executes a structured subset snapshot against `shape`'s base definition.
   */
  async querySubsetSnapshot(
    shape: ShapeInstance,
    rawSubset: SubsetParams
  ): Promise<{ subset: SubsetParams; result: SubsetSnapshotResult }> {
    const subset = normalizeAndValidateSubset(rawSubset, shape.currentRelation);

    if (this.snapshotProvider.querySubsetSnapshot) {
      const result = await this.snapshotProvider.querySubsetSnapshot(
        shape.definition,
        subset,
        shape.currentRelation
      );
      return { subset, result };
    }

    // Fallback for in-memory mock SnapshotProviders
    const tableSnap = await this.snapshotProvider.queryTableSnapshot(
      shape.definition
    );
    const baseRows = shape.whereFilter
      ? tableSnap.rows.filter((r) =>
          shape.whereFilter!.evaluate(
            r,
            shape.currentRelation,
            shape.getSubqueryValuesMap()
          )
        )
      : tableSnap.rows;

    const rows = evaluateSubsetInMemory(baseRows, shape.currentRelation, subset);
    return {
      subset,
      result: {
        relation: shape.currentRelation,
        lsn: tableSnap.lsn,
        pgSnapshot: tableSnap.pgSnapshot ?? {
          xmin: 0n,
          xmax: 0n,
          xipList: [],
        },
        rows,
      },
    };
  }

  /**
   * Returns an existing active `ShapeInstance` for `def` or creates and snapshots a new one.
   */
  async getOrCreateShape(def: ShapeDefinition): Promise<ShapeInstance> {
    const shapeKey = computeShapeKey(def);
    const existing = this.activeByShapeKey.get(shapeKey);
    if (existing && !existing.isInvalidated) {
      return existing;
    }

    const inflight = this.inFlightByShapeKey.get(shapeKey);
    if (inflight) {
      return inflight;
    }

    const creationPromise = this.createShapeAcrossResets(shapeKey, def);
    this.inFlightByShapeKey.set(shapeKey, creationPromise);
    try {
      return await creationPromise;
    } finally {
      this.inFlightByShapeKey.delete(shapeKey);
    }
  }

  /** Retries creation when `resetAllShapes()` ran while the snapshot was in flight. */
  private async createShapeAcrossResets(
    shapeKey: string,
    def: ShapeDefinition
  ): Promise<ShapeInstance> {
    for (let attempt = 0; ; attempt++) {
      const epoch = this.resetEpoch;
      try {
        return await this.createShapeInternal(shapeKey, def);
      } catch (err) {
        // A reset mid-snapshot can also surface as a store error (its backing
        // record was deleted), so any failure across a reset is retried.
        const superseded =
          err instanceof SnapshotSupersededError || epoch !== this.resetEpoch;
        if (!superseded || attempt >= 3) throw err;
      }
    }
  }

  private async createShapeInternal(
    shapeKey: string,
    def: ShapeDefinition
  ): Promise<ShapeInstance> {
    const epoch = this.resetEpoch;
    const handle = `${Date.now()}-${randomUUID().slice(0, 12)}`;

    // 1. Validate & compile WHERE clause + subquery DNF plan upfront (before creating dependencies,
    // touching publications, or registering an in-flight WAL buffer)
    const parsedFilter = def.where
      ? compileWhereClause(def.where, def.params)
      : null;
    if (parsedFilter && parsedFilter.subqueries.length > 0) {
      compileSubqueryPlan(parsedFilter.ast, this.stackId);
    }

    // Read the relation and settle the clause against it (collation and type checks, constants
    // put in Postgres's canonical form) before anything else exists for this shape.
    let preFetchedRel: RelationInfo | null = null;
    let whereFilter = parsedFilter;
    let storedDef = def;
    if (
      this.snapshotProvider.getRelationInfo &&
      (this.publicationManager || parsedFilter)
    ) {
      preFetchedRel = await this.snapshotProvider.getRelationInfo(
        def.schema,
        def.table
      );
      if (!preFetchedRel) {
        throw new Error(
          `Relation "${def.schema}"."${def.table}" does not exist`
        );
      }
      if (parsedFilter) {
        const prepared = await this.prepareWhereFilter(parsedFilter, preFetchedRel);
        whereFilter = prepared.filter;
        if (Object.keys(prepared.constants).length > 0) {
          storedDef = { ...def, whereConstants: prepared.constants };
        }
      }
    }
    const instance = new ShapeInstance({
      handle,
      shapeKey,
      definition: storedDef,
      store: this.store,
      chunkBytesThreshold: this.chunkBytesThreshold,
      stackId: this.stackId,
      whereFilter,
    });

    const depShapes: Array<{
      depIndex: number;
      columns: string[];
      shape: ShapeInstance;
    }> = [];

    if (parsedFilter && parsedFilter.subqueries.length > 0) {
      for (let idx = 0; idx < parsedFilter.subqueries.length; idx++) {
        const sub = parsedFilter.subqueries[idx]!;
        const depSchema = sub.schema ?? def.schema;
        const { where: depWhere, params: depParams } =
          remapSubqueryWhereAndParams(
            sub.whereSql,
            def.params,
            sub.alias,
            depSchema,
            sub.table
          );
        const depDef: ShapeDefinition = {
          schema: depSchema,
          table: sub.table,
          where: depWhere,
          ...(depParams ? { params: depParams } : {}),
          replica: "full",
        };
        const depShape = await this.getOrCreateShape(depDef);
        const validDepCols = new Set(
          depShape.currentRelation.columns.map((c) => c.name)
        );
        for (const col of sub.columns) {
          if (!validDepCols.has(col)) {
            throw new ShapeValidationError(
              "where",
              `Column "${col}" does not exist on table "${depShape.currentRelation.schema}"."${depShape.currentRelation.table}"`
            );
          }
        }
        if (depShape.whereFilter) {
          for (const col of depShape.whereFilter.referencedColumns) {
            if (!validDepCols.has(col)) {
              throw new ShapeValidationError(
                "where",
                `Column "${col}" does not exist on table "${depShape.currentRelation.schema}"."${depShape.currentRelation.table}"`
              );
            }
          }
        }
        depShapes.push({
          depIndex: idx,
          columns: sub.columns,
          shape: depShape,
        });
      }
    }

    const addedPubHandles: string[] = [];
    const walBuffer: InFlightWalBuffer = { txs: [], unbuffered: [] };
    const tableKey = `${def.schema}.${def.table}`;
    const creation: InFlightCreation = {
      buffer: walBuffer,
      tables: preFetchedRel
        ? [
            tableKey,
            ...(preFetchedRel.children ?? []).map(
              (child) => `${child.schema}.${child.table}`
            ),
          ]
        : null,
      registered: false,
    };
    let bucket: TableRoutingBucket | null = null;
    const unsubs: Array<() => void> = [];

    try {
      // 2. Ensure PostgreSQL PUBLICATION + REPLICA IDENTITY FULL BEFORE taking snapshot!
      if (this.publicationManager && preFetchedRel) {
        await this.publicationManager.addShape(handle, {
          schema: preFetchedRel.schema,
          table: preFetchedRel.table,
          oid: preFetchedRel.oid,
        });
        addedPubHandles.push(handle);
        if (preFetchedRel.children && preFetchedRel.children.length > 0) {
          for (const child of preFetchedRel.children) {
            if (child.oid !== undefined) {
              const childHandle = `${handle}:part:${child.schema}.${child.table}`;
              await this.publicationManager.addShape(childHandle, {
                schema: child.schema,
                table: child.table,
                oid: child.oid,
              });
              addedPubHandles.push(childHandle);
            }
          }
        }
      }

      // From here on every WAL commit reaches this shape, through the buffer until
      // the snapshot is in and through routing afterwards. If a transaction is
      // being received right now and has already let changes on this table go,
      // this waits until that transaction is done (see `registerInFlightCreation`).
      const registering = this.registerInFlightCreation(creation);
      if (registering) await registering;

      // Seed subquery dependency sets prior to snapshot initialization
      const seededSets = new Map<number, Set<string>>();
      for (const dep of depShapes) {
        const initialSet = dep.shape.computeProjectedValueSet(dep.columns);
        seededSets.set(dep.depIndex, initialSet);
        instance.setSubqueryDependencyState(
          dep.depIndex,
          dep.shape.handle,
          initialSet,
          dep.shape.currentRelation
        );
      }

      if (epoch !== this.resetEpoch) throw new SnapshotSupersededError();

      if (this.snapshotProvider.queryTableSnapshotStream) {
        let beganStream = false;
        const meta = await this.snapshotProvider.queryTableSnapshotStream(
          def,
          async (batchRows, batchMeta) => {
            if (epoch !== this.resetEpoch) throw new SnapshotSupersededError();
            if (!beganStream) {
              beganStream = true;
              this.recordKnownRelation(batchMeta.relation);
              if (batchMeta.lsn > this.globalLastProcessedLsn) {
                this.globalLastProcessedLsn = batchMeta.lsn;
              }
              if (this.publicationManager && !preFetchedRel) {
                await this.publicationManager.addShape(handle, {
                  schema: batchMeta.relation.schema,
                  table: batchMeta.relation.table,
                  oid: batchMeta.relation.oid,
                });
              }
              bucket = this.ensureTableBucket(tableKey);
              this.bindRowMembershipCallback(bucket, instance);
              instance.beginSnapshotStream(batchMeta);
            }
            instance.appendSnapshotRowsBatch(batchRows);
          },
          this.snapshotBatchSize,
          preFetchedRel ?? undefined
        );

        if (!beganStream) {
          this.recordKnownRelation(meta.relation);
          if (meta.lsn > this.globalLastProcessedLsn) {
            this.globalLastProcessedLsn = meta.lsn;
          }
          if (this.publicationManager && !preFetchedRel) {
            await this.publicationManager.addShape(handle, {
              schema: meta.relation.schema,
              table: meta.relation.table,
              oid: meta.relation.oid,
            });
          }
          bucket = this.ensureTableBucket(tableKey);
          this.bindRowMembershipCallback(bucket, instance);
          instance.beginSnapshotStream(meta);
        }
        instance.finalizeSnapshotStream();
      } else {
        const snapshot = await this.snapshotProvider.queryTableSnapshot(def);
        this.recordKnownRelation(snapshot.relation);
        if (snapshot.lsn > this.globalLastProcessedLsn) {
          this.globalLastProcessedLsn = snapshot.lsn;
        }

        if (this.publicationManager && !preFetchedRel) {
          await this.publicationManager.addShape(handle, {
            schema: snapshot.relation.schema,
            table: snapshot.relation.table,
            oid: snapshot.relation.oid,
          });
        }

        bucket = this.ensureTableBucket(tableKey);
        this.bindRowMembershipCallback(bucket, instance);
        instance.seedFromSnapshot(snapshot);
      }

      // Wire live projection listeners from dependency Shapes -> outer `instance`
      if (depShapes.length > 0) {
        if (depShapes.some((dep) => dep.shape.isInvalidated)) {
          instance.invalidate(null);
          throw new SnapshotSupersededError();
        }
        unsubs.push(
          ...this.wireSubqueryDependencySubscribers(instance, depShapes, seededSets)
        );
      }

      // Replay any WAL commits that arrived while the snapshot query was executing.
      // Nothing awaits between the snapshot and the routing registration below, so the
      // buffer is complete and the shape receives every later commit live, in order.
      for (const missed of walBuffer.unbuffered) {
        if (!instance.coversTransaction(missed)) {
          throw new SnapshotSupersededError();
        }
      }
      for (const bufferedTx of walBuffer.txs) {
        const expandedChanges: WalChange[] = [];
        for (const ch of bufferedTx.changes) {
          if (ch.kind === "truncate") {
            expandedChanges.push(ch);
          } else {
            expandedChanges.push(...this.partitions.expandDmlChange(ch));
          }
        }
        instance.applyChanges(bufferedTx, expandedChanges);
      }

      if (epoch !== this.resetEpoch) {
        throw new SnapshotSupersededError();
      }

      bucket = bucket ?? this.ensureTableBucket(tableKey);
      this.registerShapeRouting(bucket, instance);
      this.unregisterInFlightCreation(creation);
      this.intake?.created.push(instance);

      if (depShapes.length > 0) {
        for (const dep of depShapes) {
          if (dep.shape.isInvalidated || instance.isInvalidated) break;
          await dep.shape.flushSeededProjectionSubscribers({
            lsn: this.globalLastProcessedLsn,
            xid: 0,
          });
        }

        if (epoch !== this.resetEpoch) {
          throw new SnapshotSupersededError();
        }
        if (depShapes.some((dep) => dep.shape.isInvalidated)) {
          instance.invalidate(null);
          throw new SnapshotSupersededError();
        }
        if (instance.isInvalidated) {
          throw new SnapshotSupersededError();
        }
      }

      this.byHandle.set(handle, instance);
      this.activeByShapeKey.set(shapeKey, instance);

      return instance;
    } catch (err) {
      this.discardUnregisteredShape(tableKey, instance, bucket ?? undefined, unsubs);
      try {
        this.store.deleteShape(handle);
      } catch {
        // best effort: the record may already be gone
      }
      if (this.publicationManager) {
        if (!addedPubHandles.includes(handle)) {
          addedPubHandles.push(handle);
        }
        for (const h of addedPubHandles) {
          await this.publicationManager.removeShape(h).catch(() => {});
        }
      }
      throw err;
    } finally {
      this.unregisterInFlightCreation(creation);
    }
  }

  /**
   * Makes a shape that is being created visible to the WAL path: commits are kept
   * in its buffer, and the intake keeps every change on its tables.
   *
   * The intake lets a change go as soon as nothing wants it, before the commit
   * arrives. A shape that starts to exist in the middle of a transaction could
   * therefore be handed the rest of that transaction without its beginning. So
   * when the transaction being received has already let changes on one of this
   * shape's tables go, registration waits until that transaction has been applied
   * (or abandoned). It then happens inside the intake's own completion step,
   * before the next transaction can begin, and the returned promise resolves.
   * Otherwise it happens at once and nothing is returned.
   */
  private registerInFlightCreation(
    creation: InFlightCreation
  ): Promise<void> | undefined {
    const register = (): void => {
      creation.registered = true;
      this.inFlightWalBuffers.add(creation.buffer);
      if (creation.tables) {
        for (const key of creation.tables) {
          this.inFlightCreationTables.set(
            key,
            (this.inFlightCreationTables.get(key) ?? 0) + 1
          );
        }
      } else {
        this.inFlightCreationsOnUnknownTables++;
      }
    };
    const intake = this.intake;
    const mustWait =
      intake !== null &&
      intake.droppedTables.size > 0 &&
      (creation.tables === null ||
        creation.tables.some((key) => {
          if (intake.droppedTables.has(key)) return true;
          const root = this.partitions.rootKeyOf(key);
          return root !== undefined && intake.droppedTables.has(root);
        }));
    if (!mustWait) {
      register();
      return undefined;
    }
    return new Promise<void>((resolve) => {
      intake.settled.push(() => {
        register();
        resolve();
      });
    });
  }

  private unregisterInFlightCreation(creation: InFlightCreation): void {
    if (!creation.registered) return;
    creation.registered = false;
    this.inFlightWalBuffers.delete(creation.buffer);
    if (creation.tables) {
      for (const key of creation.tables) {
        const left = (this.inFlightCreationTables.get(key) ?? 1) - 1;
        if (left <= 0) {
          this.inFlightCreationTables.delete(key);
        } else {
          this.inFlightCreationTables.set(key, left);
        }
      }
    } else {
      this.inFlightCreationsOnUnknownTables = Math.max(
        0,
        this.inFlightCreationsOnUnknownTables - 1
      );
    }
  }

  // ---------------------------------------------------------------------------
  // WAL intake: deciding, while a transaction is still arriving, which of its
  // changes any shape will need (#98).
  // ---------------------------------------------------------------------------

  /** A transaction starts to arrive. Ends the previous one if it never committed. */
  beginTransactionIntake(): void {
    this.endTransactionIntake();
    this.intake = { droppedTables: new Set(), settled: [], created: [] };
  }

  /**
   * The transaction that was arriving has been applied, or its stream ended before
   * the commit (Postgres then sends all of it again). Shape creations that waited
   * for it register now, before the next transaction can begin.
   */
  endTransactionIntake(): void {
    const intake = this.intake;
    if (!intake) return;
    this.intake = null;
    for (const settle of intake.settled) {
      settle();
    }
  }

  /**
   * False when no shape reads this table (or the partitioned table it belongs to)
   * and none is being created on it: its changes need not even be decoded.
   */
  wantsRelation(rel: { schema: string; table: string }): boolean {
    if (this.inFlightCreationsOnUnknownTables > 0) return true;
    const key = `${rel.schema}.${rel.table}`;
    if (this.tableRouters.has(key) || this.inFlightCreationTables.has(key)) {
      return true;
    }
    const root = this.partitions.rootKeyOf(key);
    if (
      root !== undefined &&
      (this.tableRouters.has(root) || this.inFlightCreationTables.has(root))
    ) {
      return true;
    }
    if (this.intake) {
      this.intake.droppedTables.add(key);
      if (root !== undefined) this.intake.droppedTables.add(root);
    }
    return false;
  }

  /**
   * False only when applying this change would do nothing for every shape, and no
   * shape that is being created could need it. The answer comes from the same
   * routing (`collectCandidateShapes`) that `applyTransaction` uses, narrowed by
   * `ShapeInstance.wantsChange` for shapes whose filter the routing cannot index.
   *
   * With `wanting`, every shape that wants the change is added to it (used when a
   * transaction's changes cannot be kept and those shapes have to be dropped).
   */
  wantsChange(change: WalChange, wanting?: Set<ShapeInstance>): boolean {
    if (change.kind === "truncate") {
      return true;
    }
    let wanted = this.inFlightCreationsOnUnknownTables > 0;
    if (wanted && !wanting) return true;

    const expanded = this.partitions.hasAnyPartitions()
      ? this.partitions.expandDmlChange(change)
      : [change];
    for (const piece of expanded) {
      const tableKey = `${piece.relation.schema}.${piece.relation.table}`;
      if (this.inFlightCreationTables.has(tableKey)) {
        if (!wanting) return true;
        wanted = true;
      }
      const bucket = this.tableRouters.get(tableKey);
      if (!bucket) continue;

      for (const shape of this.collectCandidateShapes(bucket, piece)) {
        if (shape.isInvalidated) continue;
        if (bucket.complexFiltered.has(shape) && !shape.wantsChange(piece)) {
          continue;
        }
        if (!wanting) return true;
        wanted = true;
        wanting.add(shape);
      }

      // Without the full old row (replica identity not FULL) an update or delete
      // cannot be matched against the equality index, and the row may have entered
      // a shape earlier in this same transaction. Keep it for every indexed shape.
      if (piece.kind !== "insert" && piece.oldRow === null) {
        for (const valMap of bucket.equalityIndex.values()) {
          for (const set of valMap.values()) {
            for (const shape of set) {
              if (shape.isInvalidated) continue;
              if (!wanting) return true;
              wanted = true;
              wanting.add(shape);
            }
          }
        }
      }
    }

    if (!wanted && this.intake) {
      for (const piece of expanded) {
        this.intake.droppedTables.add(
          `${piece.relation.schema}.${piece.relation.table}`
        );
      }
    }
    return wanted;
  }

  /**
   * Undoes what a failed creation already wired up (row memberships from snapshot
   * batches, dependency subscriptions) so the abandoned instance is not retained.
   */
  private discardUnregisteredShape(
    tableKey: string,
    instance: ShapeInstance,
    bucket: TableRoutingBucket | undefined,
    unsubs: Array<() => void>
  ): void {
    if (bucket) this.unregisterShapeRouting(tableKey, bucket, instance, true);
    this.shapeRoutingMeta.delete(instance);
    for (const unsub of unsubs) unsub();
    const registeredUnsubs = this.dependencyUnsubscribers.get(instance.handle);
    if (registeredUnsubs) {
      for (const unsub of registeredUnsubs) unsub();
      this.dependencyUnsubscribers.delete(instance.handle);
    }
    for (const [depHandle, children] of this.dependentChildren) {
      children.delete(instance);
      if (children.size === 0) {
        this.dependentChildren.delete(depHandle);
      }
    }
  }

  private async queryMoveInCandidates(
    instance: ShapeInstance,
    depIndex: number,
    changedNamespacedValues: Set<string>,
    isNegated = false
  ): Promise<{ rows: RowData[]; pgSnapshot?: PgSnapshot }> {
    const def = instance.definition;
    if (!this.snapshotProvider.queryRows) {
      const snap = await this.snapshotProvider.queryTableSnapshot(def);
      return { rows: snap.rows, pgSnapshot: snap.pgSnapshot };
    }

    const baseParams = def.where
      ? buildOrderedParamList(def.params, def.where)
      : [];

    // Push down single-column `= ANY($N)` filter when safe (single positive position, non-OR)
    const plan = instance.subqueryPlan;
    const matchingPositions =
      plan?.subqueryPositions.filter((sp) => sp.dependencyIndex === depIndex) ??
      [];

    if (
      !isNegated &&
      plan &&
      plan.disjuncts.length === 1 &&
      matchingPositions.length === 1 &&
      !matchingPositions[0]!.isCompositeTuple
    ) {
      const colName = matchingPositions[0]!.columns[0]!;
      const rawScalars: string[] = [];
      for (const ns of changedNamespacedValues) {
        if (ns.startsWith("v:")) {
          rawScalars.push(ns.slice(2));
        }
      }
      if (rawScalars.length === 0) {
        return { rows: [] };
      }
      const nextParamIdx = baseParams.length + 1;
      const quotedCol = `"${colName.replace(/"/g, '""')}"`;
      const whereSql = def.where
        ? `(${def.where}\n) AND ${quotedCol} = ANY($${nextParamIdx})`
        : `${quotedCol} = ANY($${nextParamIdx})`;
      const res = await this.snapshotProvider.queryRows(
        def.schema,
        def.table,
        whereSql,
        [...baseParams, rawScalars]
      );
      return { rows: res.rows, pgSnapshot: res.pgSnapshot };
    }

    const res = await this.snapshotProvider.queryRows(
      def.schema,
      def.table,
      def.where,
      baseParams
    );
    return { rows: res.rows, pgSnapshot: res.pgSnapshot };
  }

  /**
   * Routes a committed WAL transaction across all matching Shapes in O(1) per equality key.
   * Synchronous WAL mutations execute immediately before returning a Promise if subquery
   * move-in snapshots require async Postgres queries.
   *
   * The changes are routed and applied in pieces of `applyChunkChanges` (or the
   * pieces `options.source` hands out), all inside one store transaction, so what
   * is held in memory while applying does not grow with the transaction (#98).
   */
  applyTransaction(
    tx: CommittedTransaction,
    options?: ApplyTransactionOptions
  ): void | Promise<void> {
    const source = options?.source;
    const invalidateShapes = options?.invalidateShapes;
    if (source || invalidateShapes) {
      // The changes are not (all) in `tx.changes`, so they cannot be kept for the
      // shapes being created: those take their snapshot again unless it has them.
      for (const buf of this.inFlightWalBuffers) {
        buf.unbuffered.push({ xid: tx.xid, lsn: tx.lsn });
      }
    } else {
      for (const buf of this.inFlightWalBuffers) {
        buf.txs.push(tx);
      }
    }

    if (tx.lsn > this.globalLastProcessedLsn) {
      this.globalLastProcessedLsn = tx.lsn;
    }

    if (tx.changes.length === 0 && !source && !invalidateShapes) {
      if (tx.lsn > 0n) {
        this.store.setLastAppliedLsn(tx.lsn);
      }
      return;
    }

    const pieces: Iterable<WalChange[]> = source
      ? source.chunks()
      : sliceChanges(tx.changes, this.applyChunkChanges);

    // Every shape write for this WAL commit and the saved replication position go
    // into one store transaction, so a crash can never persist one without the other.
    const touched: ShapeInstance[] = [];
    let mutatedDependencyShapes: ShapeInstance[];
    if (this.store.transaction) {
      const invalidatedInTx: string[] = [];
      this.invalidatedInStoreTx = invalidatedInTx;
      try {
        mutatedDependencyShapes = this.store.transaction(() =>
          this.applyTransactionWrites(tx, pieces, touched, invalidateShapes)
        );
        this.invalidatedInStoreTx = null;
      } catch (err) {
        this.invalidatedInStoreTx = null;
        this.clearPendingDependencyFlush(this.takeMarkedDependencyFlushes());
        // Nothing from this WAL commit reached disk, but the touched shapes already
        // changed their in-memory state (offsets, row membership, routing). Their
        // state can't be trusted, so send their clients `409 must-refetch`. The error
        // propagates, the LSN is not acknowledged, and Postgres resends the commit.
        for (const shape of touched) {
          // The rollback removed their new rows from the store, so the row index
          // is cleaned by a scan.
          this.invalidateShapeInstance(
            shape,
            `${Date.now()}-${randomUUID().slice(0, 12)}`,
            true
          );
        }
        // Shapes invalidated inside the transaction (TRUNCATE, an isolated shape
        // error) stay invalidated in memory, but the rollback restored their stored
        // logs. Delete those again, or the next start rehydrates them as live.
        for (const handle of invalidatedInTx) {
          this.dropStoredShape(handle);
        }
        throw err;
      }
    } else {
      mutatedDependencyShapes = this.applyTransactionWrites(
        tx,
        pieces,
        touched,
        invalidateShapes
      );
    }

    const markedFlushes = this.takeMarkedDependencyFlushes();
    if (mutatedDependencyShapes.length > 0) {
      const txContext = { lsn: tx.lsn, xid: tx.xid };
      return this.flushDependencyProjections(
        mutatedDependencyShapes,
        txContext
      ).finally(() => this.clearPendingDependencyFlush(markedFlushes));
    }
  }

  private applyTransactionWrites(
    tx: CommittedTransaction,
    pieces: Iterable<WalChange[]>,
    touched: ShapeInstance[],
    invalidateShapes?: Iterable<ShapeInstance>
  ): ShapeInstance[] {
    // One run per shape for the whole transaction. `null`: the transaction is not
    // for that shape (its snapshot has it already), or the shape failed part-way.
    const runs = new Map<ShapeInstance, ShapeTransactionRun | null>();
    const rawTruncatedTables = new Set<string>();
    const mutatedDependencyShapes: ShapeInstance[] = [];

    const afterShapeApplied = (
      shape: ShapeInstance,
      run: ShapeTransactionRun
    ): void => {
      if (run.didMutateRows && shape.hasProjectionSubscribers) {
        mutatedDependencyShapes.push(shape);
      }
      this.maybeAutoCompact(shape);
    };

    // Shapes that cannot be given all of their changes are dropped before anything
    // is applied, so none of them is written a part of the transaction first.
    if (invalidateShapes) {
      const lost = new Set(invalidateShapes);
      // A shape whose creation finished while the transaction was arriving was not
      // a shape yet when its changes were let go. Its snapshot normally contains
      // the transaction; when it does not, it is dropped as well.
      for (const shape of this.intake?.created ?? []) {
        if (!shape.coversTransaction(tx)) lost.add(shape);
      }
      for (const shape of lost) {
        if (shape.isInvalidated) continue;
        this.invalidateShapeInstance(
          shape,
          `${Date.now()}-${randomUUID().slice(0, 12)}`
        );
      }
    }

    const iterator = pieces[Symbol.iterator]();
    let next = iterator.next();
    while (!next.done) {
      const piece = next.value;
      // Looking one piece ahead tells the shapes in this piece whether it is the
      // transaction's last, so a transaction that fits one piece is written with
      // one store call per shape.
      next = iterator.next();
      const isLastPiece = next.done === true;

      const hasPartitions = this.partitions.hasAnyPartitions();
      const perShapeChanges = new Map<ShapeInstance, WalChange[]>();
      for (const rawChange of piece) {
        if (rawChange.kind === "truncate") {
          for (const rel of rawChange.relations) {
            rawTruncatedTables.add(`${rel.schema}.${rel.table}`);
          }
          continue;
        }

        const expandedChanges = hasPartitions
          ? this.partitions.expandDmlChange(rawChange)
          : [rawChange];
        for (const change of expandedChanges) {
          const tableKey = `${change.relation.schema}.${change.relation.table}`;
          const bucket = this.tableRouters.get(tableKey);
          if (!bucket) continue;

          const candidates = this.collectCandidateShapes(bucket, change);
          for (const shape of candidates) {
            if (shape.isInvalidated) continue;
            let list = perShapeChanges.get(shape);
            if (!list) {
              list = [];
              perShapeChanges.set(shape, list);
            }
            list.push(change);
          }
        }
      }

      for (const [shape, changes] of perShapeChanges) {
        if (shape.isInvalidated) continue;
        let run = runs.get(shape);
        if (run === undefined) {
          touched.push(shape);
          try {
            run = shape.beginTransaction(tx);
          } catch (err) {
            this.isolateShapeError(shape, err);
            run = null;
          }
          runs.set(shape, run);
        }
        if (!run) continue;
        const activeRun = run;
        try {
          // Nested store transaction (a savepoint): if this shape fails part-way, only
          // its own writes are undone and sibling shapes still commit.
          if (this.store.transaction) {
            this.store.transaction(() =>
              shape.applyChangesInRun(activeRun, changes, isLastPiece)
            );
          } else {
            shape.applyChangesInRun(activeRun, changes, isLastPiece);
          }
          if (isLastPiece) {
            afterShapeApplied(shape, activeRun);
          }
        } catch (err) {
          // Per-shape fault isolation: isolate a failing shape via `409 must-refetch`
          // without crashing the WAL replication loop or affecting sibling shapes.
          // What earlier pieces wrote for it is deleted with the shape.
          runs.set(shape, null);
          this.isolateShapeError(shape, err);
        }
      }
    }

    // Shapes whose last changes were in an earlier piece still hold back their
    // final log entry.
    for (const [shape, run] of runs) {
      if (!run || run.finished || shape.isInvalidated) continue;
      try {
        if (this.store.transaction) {
          this.store.transaction(() => shape.finishTransaction(run));
        } else {
          shape.finishTransaction(run);
        }
        afterShapeApplied(shape, run);
      } catch (err) {
        this.isolateShapeError(shape, err);
      }
    }

    if (rawTruncatedTables.size > 0) {
      const expandedTruncates = this.partitions.hasAnyPartitions()
        ? this.partitions.expandTruncatedTables(rawTruncatedTables)
        : rawTruncatedTables;
      for (const tableKey of expandedTruncates) {
        this.invalidateTableShapes(tableKey);
      }
    }

    if (tx.lsn > 0n) {
      this.store.setLastAppliedLsn(tx.lsn);
    }

    this.markPendingDependencyFlush(mutatedDependencyShapes);

    return mutatedDependencyShapes;
  }

  /**
   * Records, in the same store transaction as the WAL commit, which dependency shapes
   * now owe their subquery shapes a move-in or move-out. See `rehydratePersistedShapes`.
   */
  private markPendingDependencyFlush(shapes: ShapeInstance[]): void {
    if (!this.store.setPendingDependencyFlush) return;
    let changed = false;
    for (const shape of shapes) {
      if (!shape.hasPendingProjectionChanges) continue;
      this.pendingDependencyFlushes.set(
        shape.handle,
        (this.pendingDependencyFlushes.get(shape.handle) ?? 0) + 1
      );
      this.markedDependencyFlushes.push(shape.handle);
      changed = true;
    }
    if (changed) {
      this.store.setPendingDependencyFlush([
        ...this.pendingDependencyFlushes.keys(),
      ]);
    }
  }

  /** Takes the handles `markPendingDependencyFlush` recorded for the current commit. */
  private takeMarkedDependencyFlushes(): string[] {
    const marked = this.markedDependencyFlushes;
    this.markedDependencyFlushes = [];
    return marked;
  }

  private clearPendingDependencyFlush(handles: string[]): void {
    if (handles.length === 0 || !this.store.setPendingDependencyFlush) return;
    for (const handle of handles) {
      const remaining = (this.pendingDependencyFlushes.get(handle) ?? 1) - 1;
      if (remaining <= 0) {
        this.pendingDependencyFlushes.delete(handle);
      } else {
        this.pendingDependencyFlushes.set(handle, remaining);
      }
    }
    try {
      this.store.setPendingDependencyFlush([
        ...this.pendingDependencyFlushes.keys(),
      ]);
    } catch {
      // A marker left behind only costs the dependent shapes one resync at the next start.
    }
  }

  private enqueueSubqueryMove(
    instance: ShapeInstance,
    task: () => Promise<void>
  ): Promise<void> {
    const prev = this.subqueryMoveQueues.get(instance) ?? Promise.resolve();
    const next = prev.then(task, task);
    this.subqueryMoveQueues.set(instance, next);
    return next;
  }

  /**
   * Compacts a shape's log once it has grown by at least
   * max(autoCompactThreshold, its size after the last compaction).
   *
   * Comparing the raw entry count with the threshold is not enough: a shape
   * with more live rows than the threshold can never compact below it, so it
   * would rewrite its whole log on every transaction. Doubling keeps the
   * amortised cost per appended entry constant.
   */
  private maybeAutoCompact(shape: ShapeInstance): void {
    if (this.autoCompactThreshold <= 0 || shape.subqueryPlan) return;
    const total = shape.totalEntryCount;
    if (total <= this.autoCompactThreshold) return;
    const baseline = this.compactedEntryCounts.get(shape) ?? 0;
    if (total - baseline <= Math.max(this.autoCompactThreshold, baseline)) return;
    const stats = shape.compact({ keepTailCount: this.autoCompactKeepTail });
    this.compactedEntryCounts.set(shape, stats.remainingEntries);
  }

  private async flushDependencyProjections(
    shapes: ShapeInstance[],
    txContext: { lsn: bigint; xid: number }
  ): Promise<void> {
    for (const s of shapes) {
      try {
        await s.flushProjectionNotifications(txContext);
      } catch (err) {
        this.isolateShapeError(s, err);
      }
    }
  }

  private isolateShapeError(shape: ShapeInstance, err: unknown): void {
    const error = err instanceof Error ? err : new Error(String(err));
    try {
      this.onShapeError?.(shape.handle, error);
    } catch {
      // Never let an error hook crash the replication loop
    }
    const replacementHandle = `${Date.now()}-${randomUUID().slice(0, 12)}`;
    try {
      // The failed write may have been rolled back, so the store can't list the
      // rows this shape added to the membership index.
      this.invalidateShapeInstance(shape, replacementHandle, true);
    } catch {
      shape.invalidate(replacementHandle);
    }
  }

  handleSchemaChange(event: SchemaChangeEvent): void {
    const currKey = `${event.current.schema}.${event.current.table}`;
    const tables = [currKey];
    if (event.previous) {
      const prevKey = `${event.previous.schema}.${event.previous.table}`;
      if (prevKey !== currKey) {
        tables.push(prevKey);
        if (this.knownRelations.get(prevKey)?.oid === event.previous.oid) {
          this.knownRelations.delete(prevKey);
        }
      }
    }
    this.knownRelations.set(currKey, event.current);
    const expanded = this.partitions.expandTruncatedTables(tables);
    if (event.previous && event.previous.oid !== event.current.oid) {
      const { detachedRoots } = this.partitions.evictRelation({
        oid: event.previous.oid,
        schema: event.previous.schema,
        table: event.previous.table,
      });
      for (const rootKey of detachedRoots) {
        expanded.add(rootKey);
      }
    }
    for (const tk of expanded) {
      this.invalidateTableShapes(tk);
    }
  }

  /**
   * While a WAL commit's store transaction is open: handles of shapes invalidated
   * inside it. Their stored logs must be deleted again if the transaction rolls back.
   */
  private invalidatedInStoreTx: string[] | null = null;

  /**
   * Invalidates every shape on the given tables. The PublicationManager calls this
   * (through `onRemoveShapesForRelations`) when it finds that a published table was
   * dropped or renamed, or could not be added to the publication: no more changes
   * will arrive for those shapes, so they must not keep serving their old rows.
   */
  invalidateShapesForRelations(
    relations: Iterable<{ oid?: number; schema: string; table: string }>
  ): void {
    const relList = Array.from(relations);
    const tables = relList.map((rel) => `${rel.schema}.${rel.table}`);
    const expanded = this.partitions.expandTruncatedTables(tables);
    for (const rel of relList) {
      const { detachedRoots } = this.partitions.evictRelation(rel);
      for (const rootKey of detachedRoots) {
        expanded.add(rootKey);
      }
    }
    for (const tk of expanded) {
      this.invalidateTableShapes(tk);
    }
  }

  deleteShape(target: { handle?: string; definition?: ShapeDefinition }): boolean {
    let instance: ShapeInstance | undefined;
    if (target.handle) {
      instance = this.byHandle.get(target.handle);
    } else if (target.definition) {
      const key = computeShapeKey(target.definition);
      instance = this.activeByShapeKey.get(key);
    }
    if (!instance) return false;

    this.invalidateShapeInstance(instance, null);
    this.byHandle.delete(instance.handle);
    this.store.deleteShape(instance.handle);
    return true;
  }

  /**
   * Drops every shape, in memory and in the store. Live and future requests for the
   * old handles get `409 must-refetch`, and clients start over with a new snapshot.
   * Used when the replication stream can no longer continue from where the stored
   * shape logs stopped (lost, dropped or recreated slot). Call it only once the
   * new stream position is fixed: snapshots still in flight are discarded and
   * retaken, so every shape created afterwards starts after that position.
   */
  resetAllShapes(newBaselineLsn?: bigint): number {
    this.resetEpoch++;
    if (newBaselineLsn !== undefined) {
      this.globalLastProcessedLsn = newBaselineLsn;
    }
    const activeShapes = Array.from(this.byHandle.values()).filter(
      (shape) => !shape.isInvalidated
    );
    for (const shape of activeShapes) {
      if (!shape.isInvalidated) {
        this.invalidateShapeInstance(shape, null);
      }
    }
    this.pendingDependencyFlushes.clear();
    this.markedDependencyFlushes = [];
    try {
      this.store.setPendingDependencyFlush?.([]);
    } catch {
      // best effort
    }
    // Includes shapes that failed to rehydrate and were never loaded.
    for (const handle of this.store.listHandles()) {
      if (handle.startsWith("lq-")) continue;
      this.store.deleteShape(handle);
    }
    return activeShapes.length;
  }

  compactAll(options?: CompactionOptions): void {
    for (const shape of Array.from(this.activeByShapeKey.values())) {
      if (!shape.isInvalidated && !shape.subqueryPlan) {
        try {
          shape.compact(options);
        } catch (err) {
          this.isolateShapeError(shape, err);
        }
      }
    }
  }

  private invalidateTableShapes(tableKey: string): void {
    const bucket = this.tableRouters.get(tableKey);
    if (!bucket) return;

    const allShapes = new Set<ShapeInstance>([
      ...bucket.unfiltered,
      ...bucket.complexFiltered,
    ]);
    for (const valMap of bucket.equalityIndex.values()) {
      for (const set of valMap.values()) {
        for (const s of set) allShapes.add(s);
      }
    }

    for (const shape of allShapes) {
      const nextReplacementHandle = `${Date.now()}-${randomUUID().slice(0, 12)}`;
      this.invalidateShapeInstance(shape, nextReplacementHandle);
    }
  }

  private invalidateShapeInstance(
    shape: ShapeInstance,
    replacementHandle: string | null,
    scanAllRows = false
  ): void {
    if (shape.isInvalidated) return;

    const tableKey = `${shape.definition.schema}.${shape.definition.table}`;
    const bucket = this.tableRouters.get(tableKey);
    if (bucket) {
      this.unregisterShapeRouting(tableKey, bucket, shape, scanAllRows);
    }
    if (this.activeByShapeKey.get(shape.shapeKey) === shape) {
      this.activeByShapeKey.delete(shape.shapeKey);
    }

    const unsubs = this.dependencyUnsubscribers.get(shape.handle);
    if (unsubs) {
      for (const fn of unsubs) fn();
      this.dependencyUnsubscribers.delete(shape.handle);
    }

    if (this.publicationManager) {
      void this.publicationManager.removeShape(shape.handle).catch(() => {});
      const children = shape.currentRelation?.children;
      if (children) {
        for (const child of children) {
          void this.publicationManager
            .removeShape(`${shape.handle}:part:${child.schema}.${child.table}`)
            .catch(() => {});
        }
      }
    }

    shape.invalidate(replacementHandle);

    // Drop the stored log as well. The instance stays in `byHandle` so requests for
    // the old handle get `409 must-refetch`, but a log left in the store would be
    // rehydrated as a live shape on the next start and serve the stale rows again.
    this.invalidatedInStoreTx?.push(shape.handle);
    this.dropStoredShape(shape.handle);

    // Cascade invalidation to any outer subquery shapes depending on `shape`
    const dependents = this.dependentChildren.get(shape.handle);
    if (dependents) {
      this.dependentChildren.delete(shape.handle);
      for (const parentShape of dependents) {
        if (!parentShape.isInvalidated) {
          const nextParentReplacement = `${Date.now()}-${randomUUID().slice(0, 12)}`;
          this.invalidateShapeInstance(parentShape, nextParentReplacement, scanAllRows);
        }
      }
    }
  }

  /** Deletes a shape's stored log; a storage failure is reported, never thrown. */
  private dropStoredShape(handle: string): void {
    try {
      this.store.deleteShape(handle);
    } catch (err) {
      try {
        this.onShapeError?.(
          handle,
          err instanceof Error ? err : new Error(String(err))
        );
      } catch {
        // Never let an error hook interrupt invalidation
      }
    }
  }

  private ensureTableBucket(tableKey: string): TableRoutingBucket {
    let bucket = this.tableRouters.get(tableKey);
    if (!bucket) {
      bucket = {
        boundInstances: new Set(),
        unfiltered: new Set(),
        complexFiltered: new Set(),
        equalityIndex: new Map(),
        rowMembership: new Map(),
      };
      this.tableRouters.set(tableKey, bucket);
    }
    return bucket;
  }

  private registerShapeRouting(
    bucket: TableRoutingBucket,
    instance: ShapeInstance
  ): void {
    const meta = this.ensureRoutingMeta(instance);
    if (!instance.whereFilter) {
      bucket.unfiltered.add(instance);
      return;
    }

    const eqMap = instance.whereFilter.extractStaticEqualities(
      instance.currentRelation
    );
    if (eqMap.size === 0) {
      bucket.complexFiltered.add(instance);
      // Complex-filtered shapes see every change on the table, so the rows
      // tracked while the snapshot loaded are not needed.
      this.dropRowMembership(bucket, instance, false);
      return;
    }

    // Pick the equality predicate with the smallest existing bucket size (highest selectivity)
    let bestCol = "";
    let bestVal = "";
    let bestValBucketSize = Number.POSITIVE_INFINITY;
    let bestColDistinct = -1;

    for (const [col, val] of eqMap) {
      const cb = bucket.equalityIndex.get(col);
      const vbSize = cb?.get(val)?.size ?? 0;
      const distinct = cb?.size ?? 0;
      if (
        vbSize < bestValBucketSize ||
        (vbSize === bestValBucketSize && distinct > bestColDistinct)
      ) {
        bestCol = col;
        bestVal = val;
        bestValBucketSize = vbSize;
        bestColDistinct = distinct;
      }
    }

    let colBucket = bucket.equalityIndex.get(bestCol);
    if (!colBucket) {
      colBucket = new Map();
      bucket.equalityIndex.set(bestCol, colBucket);
    }
    let set = colBucket.get(bestVal);
    if (!set) {
      set = new Set();
      colBucket.set(bestVal, set);
    }
    set.add(instance);
    meta.eq = { col: bestCol, val: bestVal };
  }

  private unregisterShapeRouting(
    tableKey: string,
    bucket: TableRoutingBucket,
    instance: ShapeInstance,
    scanAllRows = false
  ): void {
    const tracksRows = instance.onRowMembershipChange !== undefined;
    bucket.boundInstances.delete(instance);
    bucket.unfiltered.delete(instance);
    bucket.complexFiltered.delete(instance);

    const meta = this.shapeRoutingMeta.get(instance);
    if (meta?.eq) {
      const colBucket = bucket.equalityIndex.get(meta.eq.col);
      if (colBucket) {
        const set = colBucket.get(meta.eq.val);
        if (set) {
          set.delete(instance);
          if (set.size === 0) colBucket.delete(meta.eq.val);
        }
        if (colBucket.size === 0) bucket.equalityIndex.delete(meta.eq.col);
      }
      meta.eq = undefined;
    }

    if (tracksRows) this.dropRowMembership(bucket, instance, scanAllRows);

    if (
      bucket.boundInstances.size === 0 &&
      bucket.unfiltered.size === 0 &&
      bucket.complexFiltered.size === 0 &&
      bucket.equalityIndex.size === 0 &&
      bucket.rowMembership.size === 0 &&
      this.tableRouters.get(tableKey) === bucket
    ) {
      this.tableRouters.delete(tableKey);
    }
  }

  /**
   * Stops tracking `instance`'s rows and removes them from the membership index.
   * The store normally holds exactly the rows the shape added. When its writes
   * may be missing there (rolled back, or already deleted), `scanAllRows` walks
   * the whole index instead: rare, and bounded by the table's tracked rows.
   */
  private dropRowMembership(
    bucket: TableRoutingBucket,
    instance: ShapeInstance,
    scanAllRows: boolean
  ): void {
    if (!instance.onRowMembershipChange) return;
    instance.onRowMembershipChange = undefined;
    const keys = scanAllRows
      ? Array.from(bucket.rowMembership.keys())
      : this.store.getRowKeys
        ? this.store.getRowKeys(instance.handle)
        : this.store.getAllRowStates(instance.handle).keys();
    for (const rowKey of keys) {
      removeRowMember(bucket.rowMembership, rowKey, instance);
    }
  }

  private collectCandidateShapes(
    bucket: TableRoutingBucket,
    change: Exclude<WalChange, { kind: "truncate" }>
  ): Set<ShapeInstance> {
    const out = new Set<ShapeInstance>();
    for (const s of bucket.unfiltered) out.add(s);
    for (const s of bucket.complexFiltered) out.add(s);

    const matchRowInEqIndex = (row: RowData | null) => {
      if (!row || bucket.equalityIndex.size === 0) return;
      for (const [col, valMap] of bucket.equalityIndex) {
        const raw = row[col];
        if (raw === null || raw === undefined) continue;
        const set = valMap.get(canonicalIndexString(raw));
        if (set) {
          for (const s of set) out.add(s);
        }
      }
    };

    const matchByRowMembership = (rel: RelationInfo, row: RowData | null) => {
      if (!row) return;
      const rootRel =
        this.knownRelations.get(`${rel.schema}.${rel.table}`) ?? rel;
      const key = buildRowKey(rootRel, row);
      const members = bucket.rowMembership.get(key);
      if (members instanceof Set) {
        for (const s of members) out.add(s);
      } else if (members) {
        out.add(members);
      }
    };

    if (change.kind === "insert") {
      matchRowInEqIndex(change.newRow);
    } else if (change.kind === "update") {
      matchRowInEqIndex(change.newRow);
      matchRowInEqIndex(change.oldRow);
      matchByRowMembership(
        change.relation,
        change.oldRow ?? change.keyRow ?? change.newRow
      );
    } else if (change.kind === "delete") {
      matchRowInEqIndex(change.oldRow);
      matchByRowMembership(change.relation, change.oldRow ?? change.keyRow);
    }

    return out;
  }
}

/**
 * Cuts a transaction's changes into pieces of at most `size`. A transaction that
 * fits one piece is handed out as it is, without a copy.
 */
function* sliceChanges(
  changes: WalChange[],
  size: number
): Generator<WalChange[]> {
  if (changes.length <= size) {
    if (changes.length > 0) yield changes;
    return;
  }
  for (let start = 0; start < changes.length; start += size) {
    yield changes.slice(start, start + size);
  }
}

function addRowMember(
  index: Map<string, RowMembers>,
  rowKey: string,
  shape: ShapeInstance
): void {
  const members = index.get(rowKey);
  if (members === undefined) {
    index.set(rowKey, shape);
  } else if (members instanceof Set) {
    members.add(shape);
  } else if (members !== shape) {
    index.set(rowKey, new Set([members, shape]));
  }
}

function removeRowMember(
  index: Map<string, RowMembers>,
  rowKey: string,
  shape: ShapeInstance
): void {
  const members = index.get(rowKey);
  if (members === undefined) return;
  if (members instanceof Set) {
    members.delete(shape);
    if (members.size === 1) {
      index.set(rowKey, members.values().next().value!);
    } else if (members.size === 0) {
      index.delete(rowKey);
    }
  } else if (members === shape) {
    index.delete(rowKey);
  }
}

function quoteIdent(ident: string): string {
  return `"${ident.replace(/"/g, '""')}"`;
}

/** A snapshot was taken before `resetAllShapes()` and can no longer be trusted. */
class SnapshotSupersededError extends Error {
  constructor() {
    super("shape snapshot superseded by a replication reset");
  }
}

/**
 * Extracts and renumbers `$N` placeholders referenced inside a subquery `WHERE` clause
 * into a dense `1..K` parameter map (and rebinds any outer subquery `alias.` qualifier
 * to `"schema"."table".`) so dependency `ShapeDefinition`s carry valid standalone SQL
 * and bound parameters for snapshot queries, in-memory evaluation, and live WAL scoping.
 */
export function remapSubqueryWhereAndParams(
  whereSql: string | undefined,
  outerParams?: Record<string, unknown>,
  alias?: string,
  schema?: string,
  table?: string
): { where?: string; params?: Record<string, unknown> } {
  if (!whereSql) {
    return { where: whereSql };
  }

  let sqlToRemap = whereSql;
  let rewroteAlias = false;
  if (
    alias !== undefined &&
    schema !== undefined &&
    table !== undefined &&
    whereSql.includes(alias)
  ) {
    try {
      const tokens = tokenizeWhereClause(whereSql);
      const tableQual = `${quoteIdent(schema)}.${quoteIdent(table)}`;
      const nestedSelectDepths: number[] = [];
      let parenDepth = 0;
      let aliasOut = "";
      let cursor = 0;
      for (let i = 0; i < tokens.length; i++) {
        const tok = tokens[i]!;
        if (tok.type === "LPAREN") {
          parenDepth++;
          if (
            tokens[i + 1]?.type === "KEYWORD" &&
            tokens[i + 1]?.value === "SELECT"
          ) {
            nestedSelectDepths.push(parenDepth);
          }
          continue;
        }
        if (tok.type === "RPAREN") {
          if (
            nestedSelectDepths.length > 0 &&
            nestedSelectDepths[nestedSelectDepths.length - 1] === parenDepth
          ) {
            nestedSelectDepths.pop();
          }
          if (parenDepth > 0) parenDepth--;
          continue;
        }
        if (
          nestedSelectDepths.length === 0 &&
          (tok.type === "IDENT" || tok.type === "QUOTED_IDENT") &&
          tok.value === alias &&
          tokens[i + 1]?.type === "DOT" &&
          tokens[i - 1]?.type !== "DOT" &&
          tokens[i - 1]?.type !== "CAST"
        ) {
          aliasOut += whereSql.slice(cursor, tok.position) + tableQual;
          cursor = tok.endPosition;
          rewroteAlias = true;
        }
      }
      if (rewroteAlias) {
        sqlToRemap = aliasOut + whereSql.slice(cursor);
      }
    } catch {
      // Raw SQL expressions outside the WHERE lexer subset fall through to rewriteSqlPlaceholders
    }
  }

  const indexMap = new Map<number, number>();
  const remappedParams: Record<string, unknown> = {};
  let nextIdx = 1;

  const out = rewriteSqlPlaceholders(sqlToRemap, (oldNum) => {
    let newNum = indexMap.get(oldNum);
    if (newNum === undefined) {
      newNum = nextIdx++;
      indexMap.set(oldNum, newNum);
      const bound = outerParams
        ? String(oldNum) in outerParams
          ? outerParams[String(oldNum)]
          : `$${oldNum}` in outerParams
            ? outerParams[`$${oldNum}`]
            : null
        : null;
      remappedParams[String(newNum)] = bound ?? null;
    }
    return `$${newNum}`;
  });

  if (!rewroteAlias && indexMap.size === 0) {
    return { where: whereSql };
  }
  return {
    where: indexMap.size > 0 ? out : sqlToRemap,
    ...(indexMap.size > 0 ? { params: remappedParams } : {}),
  };
}

function hasTruePrimaryKey(rel: RelationInfo): boolean {
  return (
    rel.columns.some((c) => c.isKey) &&
    (rel.columns.length === 1 || !rel.columns.every((c) => c.isKey))
  );
}

/**
 * Refreshes partition hierarchy metadata (`relkind`, `parent`, `children`) and unchanged
 * column attributes from `catalogRel` without overwriting `walRel`'s active WAL decoding
 * layout (`schema`, `table`, and `columns` order/count/types) when replication lags behind DDL.
 */
function mergeWalRelationWithCatalog(
  walRel: RelationInfo,
  catalogRel: RelationInfo
): RelationInfo {
  if (relationsHaveSameShape(walRel, catalogRel)) {
    return {
      ...catalogRel,
      replicaIdentity: walRel.replicaIdentity || catalogRel.replicaIdentity,
    };
  }

  const walHasTruePk = hasTruePrimaryKey(walRel);
  const catalogKeyCols = catalogRel.columns.filter((c) => c.isKey);
  const canAdoptCatalogPk =
    !walHasTruePk &&
    walRel.replicaIdentity === "f" &&
    catalogKeyCols.length > 0 &&
    catalogKeyCols.every((kc) =>
      walRel.columns.some(
        (wc) => wc.name === kc.name && wc.typeOid === kc.typeOid
      )
    );

  const columns: RelationColumn[] = walRel.columns.map((wc) => {
    const fc = catalogRel.columns.find(
      (c) =>
        c.name === wc.name &&
        c.typeOid === wc.typeOid &&
        c.typeMod === wc.typeMod
    );
    const keyMatch = canAdoptCatalogPk
      ? catalogRel.columns.find(
          (c) => c.name === wc.name && c.typeOid === wc.typeOid
        )
      : undefined;
    const isKey = canAdoptCatalogPk ? (keyMatch?.isKey ?? false) : wc.isKey;
    const pkIndex = canAdoptCatalogPk
      ? isKey
        ? keyMatch?.pkIndex
        : undefined
      : wc.pkIndex;

    if (!fc) {
      const col: RelationColumn = { ...wc, isKey };
      if (pkIndex !== undefined) {
        col.pkIndex = pkIndex;
      } else {
        delete col.pkIndex;
      }
      return col;
    }

    const col: RelationColumn = {
      ...fc,
      name: wc.name,
      typeOid: wc.typeOid,
      typeMod: wc.typeMod,
      typeName:
        fc.typeName && fc.typeName !== "text" ? fc.typeName : wc.typeName,
      dimensions: Math.max(wc.dimensions ?? 0, fc.dimensions ?? 0),
      isKey,
    };
    if (pkIndex !== undefined) {
      col.pkIndex = pkIndex;
    } else {
      delete col.pkIndex;
    }
    return col;
  });

  return {
    ...walRel,
    relkind: catalogRel.relkind,
    parent: catalogRel.parent,
    children: catalogRel.children,
    columns,
  };
}
