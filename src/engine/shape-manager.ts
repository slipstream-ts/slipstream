/**
 * `ShapeManager`: Coordinates all active Shape instances, deduplicates concurrent
 * snapshot creation, manages `PublicationManager` table registration, routes partitioned
 * table DML & `TRUNCATE`s, orchestrates multi-level subquery Shape dependencies,
 * and routes incoming WAL transactions in O(1) via equality indexing.
 */

import { randomUUID } from "node:crypto";
import type { PgOutputTransactionAssembler, SchemaChangeEvent } from "../pg/ingestor.ts";
import type { PublicationManager } from "../pg/publication-manager.ts";
import { buildOrderedParamList } from "../pg/wire.ts";
import type { CompactionOptions, ShapeLogStore } from "../storage/interface.ts";
import type {
  CommittedTransaction,
  PgSnapshot,
  RelationInfo,
  RowData,
  ShapeDefinition,
  SnapshotProvider,
  SubsetParams,
  SubsetSnapshotResult,
  WalChange,
} from "../types.ts";
import {
  canonicalIndexString,
  compileWhereClause,
} from "../where/evaluator.ts";
import {
  evaluateSubsetInMemory,
  normalizeAndValidateSubset,
} from "../where/subset.ts";
import { ShapeValidationError, buildRowKey, computeShapeKey } from "./key.ts";
import { PartitionRegistry } from "./partitions.ts";
import { ShapeInstance } from "./shape-instance.ts";

interface ShapeRoutingMeta {
  eq?: { col: string; val: string };
}

/**
 * Shapes holding a row. Almost every row sits in at most one shape per table,
 * so a lone shape is stored directly and a Set is only made for the second.
 */
type RowMembers = ShapeInstance | Set<ShapeInstance>;

interface TableRoutingBucket {
  unfiltered: Set<ShapeInstance>;
  complexFiltered: Set<ShapeInstance>;
  equalityIndex: Map<string, Map<string, Set<ShapeInstance>>>;
  rowMembership: Map<string, RowMembers>;
}

export interface ShapeManagerOptions {
  store: ShapeLogStore;
  snapshotProvider: SnapshotProvider;
  publicationManager?: PublicationManager;
  chunkBytesThreshold?: number;
  snapshotBatchSize?: number;
  stackId?: string;
  autoCompactThreshold?: number;
  autoCompactKeepTail?: number;
  /** Evict shapes unused for at least this many milliseconds (optional; disabled when unset or <= 0) */
  shapeTtlMs?: number;
  /** Maximum number of active shapes to retain; oldest unused shapes are evicted LRU (optional; disabled when unset or <= 0) */
  maxShapes?: number;
  /**
   * `maxShapes` never evicts a shape that was used within this many milliseconds (default
   * 5000). A client is always between two requests for the shape it is syncing; evicting a
   * shape in that gap makes the client re-create it, which evicts the next one in turn.
   * During such a burst the cache runs over `maxShapes` instead.
   */
  maxShapesGraceMs?: number;
  onShapeError?: (handle: string, error: Error) => void;
  /**
   * When true, the constructor does not re-register rehydrated shapes with the
   * publication; the caller awaits `restorePublication()` instead.
   */
  deferPublicationRestore?: boolean;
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
  private readonly shapeTtlMs: number;
  private readonly maxShapes: number;
  private readonly maxShapesGraceMs: number;
  private readonly onShapeError?: (handle: string, error: Error) => void;
  private readonly deferPublicationRestore: boolean;

  public readonly partitions = new PartitionRegistry();

  private readonly byHandle = new Map<string, ShapeInstance>();
  private readonly activeByShapeKey = new Map<string, ShapeInstance>();
  private readonly lastAccessedAt = new Map<string, number>();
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
  private readonly subqueryMoveQueues = new WeakMap<
    ShapeInstance,
    Promise<void>
  >();
  // Dependency shapes of shapes that are still being created. They are not in
  // `dependentChildren` until the outer snapshot has finished, so they are pinned here
  // (dependency handle -> number of creations, and shapeKey of the creation -> its pins).
  private readonly creationPinCounts = new Map<string, number>();
  private readonly creationPinsByShapeKey = new Map<string, string[]>();
  private activeAssembler: PgOutputTransactionAssembler | null = null;
  private globalLastProcessedLsn = 0n;

  private readonly inFlightWalBuffers = new Set<CommittedTransaction[]>();
  /** Entry count of each shape right after its last auto-compaction. */
  private readonly compactedEntryCounts = new WeakMap<ShapeInstance, number>();

  constructor(options: ShapeManagerOptions) {
    this.store = options.store;
    this.snapshotProvider = options.snapshotProvider;
    this.publicationManager = options.publicationManager;
    this.deferPublicationRestore = options.deferPublicationRestore === true;
    this.chunkBytesThreshold = options.chunkBytesThreshold;
    this.snapshotBatchSize = options.snapshotBatchSize ?? 2000;
    this.stackId = options.stackId ?? "electric-ts";
    this.autoCompactThreshold = options.autoCompactThreshold ?? 10_000;
    this.autoCompactKeepTail = options.autoCompactKeepTail ?? 500;
    this.shapeTtlMs = options.shapeTtlMs ?? 0;
    this.maxShapes = options.maxShapes ?? 0;
    this.maxShapesGraceMs = Math.max(0, options.maxShapesGraceMs ?? 5000);
    this.onShapeError = options.onShapeError;
    this.globalLastProcessedLsn = this.store.getLastAppliedLsn();
    this.rehydratePersistedShapes();
  }

  private draining = false;

  /**
   * While a WAL commit's store transaction is open: handles of shapes invalidated
   * inside it. Their stored logs must be deleted again if the transaction rolls back.
   */
  private invalidatedInStoreTx: string[] | null = null;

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
    this.knownRelations.set(`${rel.schema}.${rel.table}`, rel);
    const { detachedRoots } = this.partitions.registerRelation(rel);
    this.activeAssembler?.seedRelation(rel);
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
          this.recordKnownRelation(fullRel);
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
  async restorePublication(): Promise<void> {
    const pm = this.publicationManager;
    if (!pm) return;
    const shapes = Array.from(this.byHandle.values()).filter(
      (s) => !s.isInvalidated
    );
    if (shapes.length === 0) return;

    const published = new Set(
      (await pm.getPublicationTables()).map((t) => `${t.schema}.${t.table}`)
    );
    const entries: Array<{
      handle: string;
      relations: Array<{ oid: number; schema: string; table: string }>;
    }> = [];
    for (const shape of shapes) {
      const rel = shape.currentRelation;
      if (!published.has(`${rel.schema}.${rel.table}`)) {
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

  private rehydratePersistedShapes(): void {
    const restoredInstances: ShapeInstance[] = [];

    for (const handle of this.store.listHandles()) {
      const meta = this.store.getShapeMeta(handle);
      if (!meta || !meta.relation) continue;

      this.recordKnownRelation(meta.relation, false);

      const instance = new ShapeInstance({
        handle: meta.handle,
        shapeKey: meta.shapeKey,
        definition: meta.definition,
        store: this.store,
        chunkBytesThreshold:
          meta.chunkBytesThreshold ?? this.chunkBytesThreshold,
        stackId: this.stackId,
      });

      const tableKey = `${meta.definition.schema}.${meta.definition.table}`;
      const bucket = this.ensureTableBucket(tableKey);

      this.bindRowMembershipCallback(bucket, instance);

      if (instance.rehydrateFromStore(meta.relation)) {
        this.registerShapeRouting(bucket, instance);
        this.byHandle.set(handle, instance);
        this.activeByShapeKey.set(meta.shapeKey, instance);
        this.touchShape(handle);
        restoredInstances.push(instance);
      } else {
        // Incomplete snapshot left over from a crash — clean it up so next request re-snapshots cleanly
        this.store.deleteShape(handle);
      }
    }

    // Second pass: re-seed subquery dependency value sets & live projection subscribers,
    // evicting any outer subquery shape whose inner dependency shape is missing from storage (#4493).
    const wiredHandles = new Set<string>();
    const failedHandles = new Set<string>();

    const evictOrphanedRehydratedShape = (inst: ShapeInstance): void => {
      failedHandles.add(inst.handle);
      const tk = `${inst.definition.schema}.${inst.definition.table}`;
      // Also drops the row-membership index, routing metadata and LRU entry that the
      // first pass set up (#19, #22).
      this.discardUnregisteredShape(inst, this.tableRouters.get(tk));
      this.byHandle.delete(inst.handle);
      this.lastAccessedAt.delete(inst.handle);
      if (this.activeByShapeKey.get(inst.shapeKey) === inst) {
        this.activeByShapeKey.delete(inst.shapeKey);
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
        const depDef: ShapeDefinition = {
          schema: sub.schema ?? inst.definition.schema,
          table: sub.table,
          where: sub.whereSql,
          replica: "full",
        };
        const depShape = this.activeByShapeKey.get(computeShapeKey(depDef));
        if (!depShape || !ensureRehydratedDependencies(depShape, visiting)) {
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
          initialSet
        );
      }
      this.wireRehydratedSubquerySubscribers(inst, depShapes);
      wiredHandles.add(inst.handle);
      return true;
    };

    for (const inst of restoredInstances) {
      if (!failedHandles.has(inst.handle)) {
        ensureRehydratedDependencies(inst, new Set());
      }
    }

    // Re-register surviving restored shapes with PublicationManager so reference counts persist across restarts.
    // The server defers this to `restorePublication()`, which it awaits before replication
    // starts and which first invalidates shapes whose table dropped out of the publication.
    if (this.publicationManager && !this.deferPublicationRestore) {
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

  private wireRehydratedSubquerySubscribers(
    instance: ShapeInstance,
    depShapes: Array<{
      depIndex: number;
      columns: string[];
      shape: ShapeInstance;
    }>
  ): void {
    const unsubs: Array<() => void> = [];
    for (const dep of depShapes) {
      let depChildren = this.dependentChildren.get(dep.shape.handle);
      if (!depChildren) {
        depChildren = new Set();
        this.dependentChildren.set(dep.shape.handle, depChildren);
      }
      depChildren.add(instance);

      const unsub = dep.shape.subscribeProjectedValues(
        dep.columns,
        async (added, removed, txContext, currentSet) => {
          if (instance.isInvalidated) return;
          try {
            const polarity =
              instance.subqueryPlan?.dependencyPolarities.get(dep.depIndex) ??
              "positive";
            const updatedSet = new Set(currentSet);

            if (polarity === "positive") {
              if (removed.size > 0) {
                await instance.applySubqueryMoveOut({
                  dependencyIndex: dep.depIndex,
                  depHandle: dep.shape.handle,
                  polarity: "positive",
                  changedValues: removed,
                  updatedDependencySet: updatedSet,
                  txContext,
                });
              }
              if (added.size > 0) {
                const moveInData = await this.queryMoveInCandidates(
                  instance,
                  dep.depIndex,
                  added
                );
                await instance.applySubqueryMoveIn({
                  dependencyIndex: dep.depIndex,
                  updatedDependencySet: updatedSet,
                  candidateRows: moveInData.rows,
                  pgSnapshot: moveInData.pgSnapshot,
                  txContext,
                });
              }
            } else {
              if (added.size > 0) {
                await instance.applySubqueryMoveOut({
                  dependencyIndex: dep.depIndex,
                  depHandle: dep.shape.handle,
                  polarity: "negated",
                  changedValues: added,
                  updatedDependencySet: updatedSet,
                  txContext,
                });
              }
              if (removed.size > 0) {
                const moveInData = await this.queryMoveInCandidates(
                  instance,
                  dep.depIndex,
                  removed,
                  true
                );
                await instance.applySubqueryMoveIn({
                  dependencyIndex: dep.depIndex,
                  updatedDependencySet: updatedSet,
                  candidateRows: moveInData.rows,
                  pgSnapshot: moveInData.pgSnapshot,
                  txContext,
                });
              }
            }
          } catch (err) {
            this.isolateShapeError(instance, err);
          }
        }
      );
      unsubs.push(unsub);
    }
    this.dependencyUnsubscribers.set(instance.handle, unsubs);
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
    // A long-poll or SSE wait is a use of the shape for as long as it lasts, not only when
    // the request arrived, so the end of the wait refreshes the shape's last access.
    instance.onLiveWaitSettled = (inst) => this.touchShape(inst.handle);
    // Row membership only matters for shapes routed through the equality index:
    // an UPDATE that moves a row out of `col = val` may carry no old value for
    // `col`, so the row key is the only way to find the shape. Unfiltered and
    // complex-filtered shapes see every change on their table anyway, so
    // tracking their rows would cost a Set and a key string per row for nothing.
    if (!usesEqualityRouting(instance)) {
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

  touchShape(handle: string, nowMs = Date.now()): void {
    if (!this.byHandle.has(handle)) return;
    this.lastAccessedAt.delete(handle);
    this.lastAccessedAt.set(handle, nowMs);
  }

  getShapeByHandle(handle: string): ShapeInstance | undefined {
    const inst = this.byHandle.get(handle);
    if (inst) {
      this.touchShape(handle);
    }
    return inst;
  }

  /**
   * Like `getShapeByHandle()`, but does not count as a use of the shape for TTL/LRU
   * eviction. For diagnostics and operator actions (the dashboard), never for a client
   * request.
   */
  peekShapeByHandle(handle: string): ShapeInstance | undefined {
    return this.byHandle.get(handle);
  }

  getActiveShapeByDefinition(def: ShapeDefinition): ShapeInstance | undefined {
    const key = computeShapeKey(def);
    const inst = this.activeByShapeKey.get(key);
    if (inst && !inst.isInvalidated) {
      this.touchShape(inst.handle);
      return inst;
    }
    return undefined;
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
      this.touchShape(existing.handle);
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
      this.releaseCreationPins(shapeKey);
    }
  }

  private pinDependencyForCreation(shapeKey: string, depHandle: string): void {
    let pins = this.creationPinsByShapeKey.get(shapeKey);
    if (!pins) {
      pins = [];
      this.creationPinsByShapeKey.set(shapeKey, pins);
    }
    pins.push(depHandle);
    this.creationPinCounts.set(
      depHandle,
      (this.creationPinCounts.get(depHandle) ?? 0) + 1
    );
  }

  private releaseCreationPins(shapeKey: string): void {
    const pins = this.creationPinsByShapeKey.get(shapeKey);
    if (!pins) return;
    this.creationPinsByShapeKey.delete(shapeKey);
    for (const depHandle of pins) {
      const left = (this.creationPinCounts.get(depHandle) ?? 1) - 1;
      if (left > 0) {
        this.creationPinCounts.set(depHandle, left);
      } else {
        this.creationPinCounts.delete(depHandle);
      }
    }
  }

  /**
   * Retries creation when `resetAllShapes()` ran, or a subquery dependency shape was
   * invalidated, while the snapshot was in flight.
   */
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
    const instance = new ShapeInstance({
      handle,
      shapeKey,
      definition: def,
      store: this.store,
      chunkBytesThreshold: this.chunkBytesThreshold,
      stackId: this.stackId,
      whereFilter: parsedFilter,
    });

    const depShapes: Array<{
      depIndex: number;
      columns: string[];
      shape: ShapeInstance;
      seededSet?: Set<string>;
    }> = [];

    if (parsedFilter && parsedFilter.subqueries.length > 0) {
      for (let idx = 0; idx < parsedFilter.subqueries.length; idx++) {
        const sub = parsedFilter.subqueries[idx]!;
        const { where: depWhere, params: depParams } =
          remapSubqueryWhereAndParams(sub.whereSql, def.params);
        const depDef: ShapeDefinition = {
          schema: sub.schema ?? def.schema,
          table: sub.table,
          where: depWhere,
          ...(depParams ? { params: depParams } : {}),
          replica: "full",
        };
        const depShape = await this.getOrCreateShape(depDef);
        // Keep the dependency out of TTL/LRU eviction while this shape takes its snapshot.
        this.pinDependencyForCreation(shapeKey, depShape.handle);
        depShapes.push({
          depIndex: idx,
          columns: sub.columns,
          shape: depShape,
        });
      }
    }

    const addedPubHandles: string[] = [];
    const walBuffer: CommittedTransaction[] = [];
    const tableKey = `${def.schema}.${def.table}`;
    const bucket = this.ensureTableBucket(tableKey);

    try {
      // 2. Ensure PostgreSQL PUBLICATION + REPLICA IDENTITY FULL BEFORE taking snapshot!
      let preFetchedRel: RelationInfo | null = null;
      if (this.publicationManager && this.snapshotProvider.getRelationInfo) {
        preFetchedRel = await this.snapshotProvider.getRelationInfo(
          def.schema,
          def.table
        );
        if (!preFetchedRel) {
          throw new Error(
            `Relation "${def.schema}"."${def.table}" does not exist`
          );
        }
        // Reject before touching the publication: a clause whose rows depend on a collation the
        // evaluator can't reproduce would silently diverge from Postgres (#17).
        const collationProblems = parsedFilter?.collationProblems(preFetchedRel) ?? [];
        if (collationProblems.length > 0) {
          throw new ShapeValidationError("where", collationProblems);
        }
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

      this.inFlightWalBuffers.add(walBuffer);

      // Seed subquery dependency sets prior to snapshot initialization
      for (const dep of depShapes) {
        const initialSet = dep.shape.computeProjectedValueSet(dep.columns);
        dep.seededSet = initialSet;
        instance.setSubqueryDependencyState(
          dep.depIndex,
          dep.shape.handle,
          initialSet
        );
      }

      this.bindRowMembershipCallback(bucket, instance);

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

        instance.seedFromSnapshot(snapshot);
      }

      // Wire live projection listeners from dependency Shapes -> outer `instance`
      if (depShapes.length > 0) {
        // A dependency shape invalidated during the snapshot (TRUNCATE, schema change,
        // error) could not cascade to `instance`, which was not registered as its
        // dependent yet, and a dead dependency never notifies again. The shape must not
        // go live bound to it: discard it and build it again on fresh dependency
        // shapes (`createShapeAcrossResets` retries, the catch block below cleans up).
        // Checked before subscribing as well: invalidation drops the dependency's stored
        // log, so a dead dependency cannot even be read for its current value set.
        const discardIfDependencyDied = (): void => {
          if (!depShapes.some((dep) => dep.shape.isInvalidated)) return;
          // Stops move-ins that are still queued for the discarded instance.
          instance.invalidate(null);
          throw new SnapshotSupersededError(
            "a subquery dependency shape was invalidated"
          );
        };
        discardIfDependencyDied();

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
            { seededSet: dep.seededSet }
          );
          unsubs.push(unsub);
        }
        this.dependencyUnsubscribers.set(handle, unsubs);
      }

      // Replay any WAL commits that arrived while the snapshot query was executing.
      // Nothing awaits between the snapshot and the routing registration below, so the
      // buffer is complete and the shape receives every later commit live, in order.
      for (const bufferedTx of walBuffer) {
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
        this.store.deleteShape(handle);
        throw new SnapshotSupersededError();
      }

      this.registerShapeRouting(bucket, instance);
      this.inFlightWalBuffers.delete(walBuffer);

      if (depShapes.length > 0) {
        // The dependency sets were read before the snapshot query, and the subscriptions
        // only started after it. Dependency rows that changed in between were applied to
        // the dependency shape but never reached `instance`: its snapshot rows were
        // filtered against the old set, and no later notification would repeat the
        // change. Deliver that difference now through the ordinary handler above
        // (immediate move-outs, queued and epoch-checked move-ins).
        //
        // This runs after the buffered commits were replayed and with the shape already
        // routed, like any other late dependency notification. The catch-up entries are
        // written at the newest processed LSN; written before the replay, they put the
        // shape's offset past the buffered commits, which were then skipped as duplicates.
        // The shape is not reachable by clients yet (no handle or shape-key lookup).
        for (const dep of depShapes) {
          if (dep.shape.isInvalidated || instance.isInvalidated) break;
          await dep.shape.flushSeededProjectionSubscribers({
            lsn: this.globalLastProcessedLsn,
            xid: 0,
          });
        }

        // The catch-up awaits, so a reset, a dead dependency, a TRUNCATE of the outer
        // table or a failed move-in can end the shape while it runs: build it again.
        if (epoch !== this.resetEpoch) {
          throw new SnapshotSupersededError();
        }
        if (depShapes.some((dep) => dep.shape.isInvalidated)) {
          instance.invalidate(null);
          throw new SnapshotSupersededError(
            "a subquery dependency shape was invalidated"
          );
        }
        if (instance.isInvalidated) {
          throw new SnapshotSupersededError(
            `the shape on "${def.schema}"."${def.table}" was invalidated while catching up with its subquery dependencies`
          );
        }
      }

      this.byHandle.set(handle, instance);
      this.activeByShapeKey.set(shapeKey, instance);
      this.touchShape(handle);
      if (this.maxShapes > 0 && this.byHandle.size > this.maxShapes) {
        this.evictStaleShapes(Date.now(), handle);
      }

      return instance;
    } catch (err) {
      this.discardUnregisteredShape(instance, bucket);
      try {
        this.store.deleteShape(handle);
      } catch {
        // best effort: a reset may already have removed the record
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
      this.inFlightWalBuffers.delete(walBuffer);
    }
  }

  /**
   * Undoes what a failed creation already wired up (row memberships from snapshot
   * batches, dependency subscriptions) so the abandoned instance is not retained.
   */
  private discardUnregisteredShape(
    instance: ShapeInstance,
    bucket: TableRoutingBucket | undefined
  ): void {
    instance.onRowMembershipChange = undefined;
    if (bucket) this.unregisterShapeRouting(bucket, instance);
    this.shapeRoutingMeta.delete(instance);
    const unsubs = this.dependencyUnsubscribers.get(instance.handle);
    if (unsubs) {
      for (const unsub of unsubs) unsub();
      this.dependencyUnsubscribers.delete(instance.handle);
    }
    for (const children of this.dependentChildren.values()) {
      children.delete(instance);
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
   */
  applyTransaction(tx: CommittedTransaction): void | Promise<void> {
    for (const buf of this.inFlightWalBuffers) {
      buf.push(tx);
    }

    if (tx.lsn > this.globalLastProcessedLsn) {
      this.globalLastProcessedLsn = tx.lsn;
    }

    if (tx.changes.length === 0) {
      if (tx.lsn > 0n) {
        this.store.setLastAppliedLsn(tx.lsn);
      }
      return;
    }

    // Every shape write for this WAL commit and the saved replication position go
    // into one store transaction, so a crash can never persist one without the other.
    const touched: ShapeInstance[] = [];
    let mutatedDependencyShapes: ShapeInstance[];
    if (this.store.transaction) {
      const invalidatedInTx: string[] = [];
      this.invalidatedInStoreTx = invalidatedInTx;
      try {
        mutatedDependencyShapes = this.store.transaction(() =>
          this.applyTransactionWrites(tx, touched)
        );
        this.invalidatedInStoreTx = null;
      } catch (err) {
        this.invalidatedInStoreTx = null;
        // Nothing from this WAL commit reached disk, but the touched shapes already
        // changed their in-memory state (offsets, row membership, routing). Their
        // state can't be trusted, so send their clients `409 must-refetch`. The error
        // propagates, the LSN is not acknowledged, and Postgres resends the commit.
        for (const shape of touched) {
          this.invalidateShapeInstance(
            shape,
            `${Date.now()}-${randomUUID().slice(0, 12)}`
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
      mutatedDependencyShapes = this.applyTransactionWrites(tx, touched);
    }

    if (mutatedDependencyShapes.length > 0) {
      const txContext = { lsn: tx.lsn, xid: tx.xid };
      return this.flushDependencyProjections(mutatedDependencyShapes, txContext);
    }
  }

  private applyTransactionWrites(
    tx: CommittedTransaction,
    touched: ShapeInstance[]
  ): ShapeInstance[] {
    const perShapeChanges = new Map<ShapeInstance, WalChange[]>();
    const rawTruncatedTables = new Set<string>();
    const hasPartitions = this.partitions.hasAnyPartitions();

    for (const rawChange of tx.changes) {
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

    const mutatedDependencyShapes: ShapeInstance[] = [];

    for (const [shape, changes] of perShapeChanges) {
      touched.push(shape);
      try {
        // Nested store transaction (a savepoint): if this shape fails part-way, only
        // its own writes are undone and sibling shapes still commit.
        const { didMutateRows } = this.store.transaction
          ? this.store.transaction(() => shape.applyChanges(tx, changes))
          : shape.applyChanges(tx, changes);
        if (didMutateRows && shape.hasProjectionSubscribers) {
          mutatedDependencyShapes.push(shape);
        }
        this.maybeAutoCompact(shape);
      } catch (err) {
        // Per-shape fault isolation: isolate a failing shape via `409 must-refetch`
        // without crashing the WAL replication loop or affecting sibling shapes.
        this.isolateShapeError(shape, err);
      }
    }

    if (rawTruncatedTables.size > 0) {
      const expandedTruncates = hasPartitions
        ? this.partitions.expandTruncatedTables(rawTruncatedTables)
        : rawTruncatedTables;
      for (const tableKey of expandedTruncates) {
        this.invalidateTableShapes(tableKey);
      }
    }

    if (tx.lsn > 0n) {
      this.store.setLastAppliedLsn(tx.lsn);
    }

    return mutatedDependencyShapes;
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
    // An invalidated shape has no stored log left to compact.
    if (shape.isInvalidated) return;
    const total = shape.totalEntryCount;
    if (total <= this.autoCompactThreshold) return;
    const baseline = this.compactedEntryCounts.get(shape) ?? 0;
    if (total - baseline <= Math.max(this.autoCompactThreshold, baseline)) return;
    const stats = shape.compact({ keepTailCount: this.autoCompactKeepTail });
    this.compactedEntryCounts.set(shape, stats.remainingEntries);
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
      this.invalidateShapeInstance(shape, replacementHandle);
    } catch {
      shape.invalidate(replacementHandle);
    }
  }

  handleSchemaChange(event: SchemaChangeEvent): void {
    const tables = [`${event.current.schema}.${event.current.table}`];
    if (event.previous) {
      const prevKey = `${event.previous.schema}.${event.previous.table}`;
      if (prevKey !== tables[0]) {
        tables.push(prevKey);
      }
    }
    const expanded = this.partitions.expandTruncatedTables(tables);
    for (const tk of expanded) {
      this.invalidateTableShapes(tk);
    }
  }

  /**
   * Invalidates every shape on the given tables. The PublicationManager calls this
   * (through `onRemoveShapesForRelations`) when it finds that a published table was
   * dropped or renamed, or could not be added to the publication: no more changes
   * will arrive for those shapes, so they must not keep serving their old rows.
   */
  invalidateShapesForRelations(
    relations: Iterable<{ schema: string; table: string }>
  ): void {
    const tables: string[] = [];
    for (const rel of relations) {
      tables.push(`${rel.schema}.${rel.table}`);
    }
    for (const tk of this.partitions.expandTruncatedTables(tables)) {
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

    // Storage first: if this throws (disk full, I/O error) the shape is left fully intact.
    // The other order leaves it gone from memory but still on disk, and the next restart
    // would rehydrate it under its old handle without the changes it missed.
    // Unregistering the shape's routing reads its row keys from the store (#19), so they
    // are collected before the store forgets them.
    const routedRowKeys = instance.isInvalidated
      ? undefined
      : this.routedRowKeys(instance);
    this.store.deleteShape(instance.handle);
    this.invalidateShapeInstance(instance, null, routedRowKeys);
    this.byHandle.delete(instance.handle);
    this.lastAccessedAt.delete(instance.handle);
    return true;
  }

  /**
   * Evicts shapes that have exceeded `shapeTtlMs` or exceed `maxShapes` (LRU order).
   * Shapes currently referenced as subquery dependencies by active child shapes are skipped,
   * and so are shapes that a live request is waiting on.
   * `keepHandle` is never evicted: it is the shape whose creation triggered this pass, which
   * is about to be handed to the request that asked for it. `maxShapes` is therefore a soft
   * cap: when nothing else can be evicted, or everything else was used within
   * `maxShapesGraceMs`, the cache temporarily holds more.
   */
  evictStaleShapes(nowMs = Date.now(), keepHandle?: string): string[] {
    const evicted: string[] = [];
    if (this.shapeTtlMs <= 0 && this.maxShapes <= 0) {
      return evicted;
    }

    // One shape whose storage cannot be deleted must not abort the pass (or, from the sweep
    // timer, the process). It stays in service and a later pass tries again.
    const evict = (handle: string): void => {
      try {
        if (this.deleteShape({ handle })) {
          evicted.push(handle);
        }
      } catch (err) {
        try {
          this.onShapeError?.(
            handle,
            err instanceof Error ? err : new Error(String(err))
          );
        } catch {
          // Never let an error hook break the eviction pass
        }
      }
    };

    const canEvict = (handle: string): boolean => {
      if (handle === keepHandle) return false;
      if (this.creationPinCounts.has(handle)) return false;
      // A shape with a parked long-poll or SSE request is in use right now. Evicting it would
      // 409 that client, which re-creates the shape at once (a new snapshot) and, at the cap,
      // evicts the next watched shape in turn. The connection counts as a use up to this pass.
      if (this.byHandle.get(handle)?.hasLiveWaiters) {
        this.touchShape(handle, nowMs);
        return false;
      }
      const children = this.dependentChildren.get(handle);
      if (!children) return true;
      // A shape that was evicted or invalidated no longer needs its dependencies.
      for (const child of children) {
        if (child.isInvalidated) children.delete(child);
      }
      if (children.size > 0) return false;
      this.dependentChildren.delete(handle);
      return true;
    };

    if (this.shapeTtlMs > 0) {
      for (const [handle, lastAccess] of Array.from(this.lastAccessedAt.entries())) {
        if (nowMs - lastAccess < this.shapeTtlMs) break;
        if (!canEvict(handle)) continue;
        evict(handle);
      }
    }

    if (this.maxShapes > 0 && this.byHandle.size > this.maxShapes) {
      // Shapes that were already invalidated (TRUNCATE, schema change, isolated error) stay
      // in `byHandle` and count towards the cap but serve nothing: drop them before any
      // live shape, wherever they sit in LRU order.
      for (const [handle, instance] of Array.from(this.byHandle.entries())) {
        if (this.byHandle.size <= this.maxShapes) break;
        if (!instance.isInvalidated || handle === keepHandle) continue;
        evict(handle);
      }
      for (const [handle, lastAccess] of Array.from(this.lastAccessedAt.entries())) {
        if (this.byHandle.size <= this.maxShapes) break;
        if (nowMs - lastAccess < this.maxShapesGraceMs) continue;
        if (!canEvict(handle)) continue;
        evict(handle);
      }
    }

    return evicted;
  }

  /**
   * Drops every shape, in memory and in the store. Live and future requests for the
   * old handles get `409 must-refetch`, and clients start over with a new snapshot.
   * Used when the replication stream can no longer continue from where the stored
   * shape logs stopped (lost, dropped or recreated slot). Call it only once the
   * new stream position is fixed: snapshots still in flight are discarded and
   * retaken, so every shape created afterwards starts after that position.
   */
  resetAllShapes(): number {
    this.resetEpoch++;
    let count = 0;
    for (const shape of Array.from(this.byHandle.values())) {
      if (!shape.isInvalidated) {
        this.invalidateShapeInstance(shape, null);
        count++;
      }
    }
    // Includes shapes that failed to rehydrate and were never loaded.
    for (const handle of this.store.listHandles()) {
      this.store.deleteShape(handle);
    }
    return count;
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
    routedRowKeys?: Iterable<string>
  ): void {
    if (shape.isInvalidated) return;

    const tableKey = `${shape.definition.schema}.${shape.definition.table}`;
    const bucket = this.tableRouters.get(tableKey);
    if (bucket) {
      this.unregisterShapeRouting(bucket, shape, routedRowKeys);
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
          this.invalidateShapeInstance(parentShape, nextParentReplacement);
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

  /**
   * The row keys `instance` added to its table's membership index (none for shapes that
   * are not routed through the equality index). Materialized, so the result stays valid
   * after the shape's storage is deleted.
   */
  private routedRowKeys(instance: ShapeInstance): string[] {
    if (!instance.onRowMembershipChange) return [];
    // The store holds exactly the rows this shape added to the membership index.
    return Array.from(
      this.store.getRowKeys
        ? this.store.getRowKeys(instance.handle)
        : this.store.getAllRowStates(instance.handle).keys()
    );
  }

  private unregisterShapeRouting(
    bucket: TableRoutingBucket,
    instance: ShapeInstance,
    routedRowKeys?: Iterable<string>
  ): void {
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

    if (instance.onRowMembershipChange) {
      // The store holds exactly the rows this shape added to the membership index.
      const keys =
        routedRowKeys ??
        (this.store.getRowKeys
          ? this.store.getRowKeys(instance.handle)
          : this.store.getAllRowStates(instance.handle).keys());
      for (const rowKey of keys) {
        removeRowMember(bucket.rowMembership, rowKey, instance);
      }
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

function usesEqualityRouting(instance: ShapeInstance): boolean {
  return (
    instance.whereFilter !== null &&
    instance.whereFilter.extractStaticEqualities().size > 0
  );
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

/**
 * A snapshot can no longer be trusted: it was taken before `resetAllShapes()`, or a
 * subquery dependency shape it was filtered against was invalidated while it ran.
 */
class SnapshotSupersededError extends Error {
  constructor(reason = "a replication reset") {
    super(`shape snapshot superseded by ${reason}`);
  }
}

/**
 * Extracts and renumbers `$N` placeholders referenced inside a subquery `WHERE` clause
 * into a dense `1..K` parameter map so:
 * 1. PostgreSQL Extended Query `Parse` never encounters unused leading `$1` holes (`42P18`)
 * 2. Dependency `ShapeDefinition`s carry their bound parameter values for live WAL & key scoping
 * 3. Unparameterized inner subqueries omit `params` and deduplicate across outer shapes
 */
export function remapSubqueryWhereAndParams(
  whereSql: string | undefined,
  outerParams?: Record<string, unknown>
): { where?: string; params?: Record<string, unknown> } {
  if (!whereSql) {
    return { where: whereSql };
  }

  const indexMap = new Map<number, number>();
  const remappedParams: Record<string, unknown> = {};
  let nextIdx = 1;
  let out = "";
  let i = 0;

  while (i < whereSql.length) {
    const ch = whereSql[i]!;

    // Single-quoted string literal (`'...'` with `''` escape)
    if (ch === "'") {
      out += ch;
      i++;
      while (i < whereSql.length) {
        const c = whereSql[i]!;
        out += c;
        i++;
        if (c === "'") {
          if (whereSql[i] === "'") {
            out += "'";
            i++;
          } else {
            break;
          }
        }
      }
      continue;
    }

    // Double-quoted identifier (`"..."` with `""` escape)
    if (ch === '"') {
      out += ch;
      i++;
      while (i < whereSql.length) {
        const c = whereSql[i]!;
        out += c;
        i++;
        if (c === '"') {
          if (whereSql[i] === '"') {
            out += '"';
            i++;
          } else {
            break;
          }
        }
      }
      continue;
    }

    // Line comment (`-- ...\n`)
    if (ch === "-" && whereSql[i + 1] === "-") {
      while (i < whereSql.length && whereSql[i] !== "\n") {
        out += whereSql[i]!;
        i++;
      }
      continue;
    }

    // Block comment (`/* ... */`)
    if (ch === "/" && whereSql[i + 1] === "*") {
      out += "/*";
      i += 2;
      while (i < whereSql.length) {
        if (whereSql[i] === "*" && whereSql[i + 1] === "/") {
          out += "*/";
          i += 2;
          break;
        }
        out += whereSql[i]!;
        i++;
      }
      continue;
    }

    // Positional parameter `$1`, `$2`, ...
    if (ch === "$" && i + 1 < whereSql.length && /\d/.test(whereSql[i + 1]!)) {
      let j = i + 1;
      while (j < whereSql.length && /\d/.test(whereSql[j]!)) j++;
      const oldNum = Number(whereSql.slice(i + 1, j));
      if (oldNum >= 1) {
        let newNum = indexMap.get(oldNum);
        if (newNum === undefined) {
          newNum = nextIdx++;
          indexMap.set(oldNum, newNum);
          remappedParams[String(newNum)] = outerParams
            ? (outerParams[String(oldNum)] ?? null)
            : null;
        }
        out += `$${newNum}`;
        i = j;
        continue;
      }
    }

    out += ch;
    i++;
  }

  if (indexMap.size === 0) {
    return { where: whereSql };
  }
  return { where: out, params: remappedParams };
}
