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
import { buildRowKey, computeShapeKey } from "./key.ts";
import { PartitionRegistry } from "./partitions.ts";
import { ShapeInstance } from "./shape-instance.ts";

interface ShapeRoutingMeta {
  eq?: { col: string; val: string };
  rowKeys: Set<string>;
}

interface TableRoutingBucket {
  unfiltered: Set<ShapeInstance>;
  complexFiltered: Set<ShapeInstance>;
  equalityIndex: Map<string, Map<string, Set<ShapeInstance>>>;
  rowMembership: Map<string, Set<ShapeInstance>>;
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
  private readonly onShapeError?: (handle: string, error: Error) => void;

  public readonly partitions = new PartitionRegistry();

  private readonly byHandle = new Map<string, ShapeInstance>();
  private readonly activeByShapeKey = new Map<string, ShapeInstance>();
  private readonly inFlightByShapeKey = new Map<string, Promise<ShapeInstance>>();
  private readonly tableRouters = new Map<string, TableRoutingBucket>();
  private readonly shapeRoutingMeta = new WeakMap<
    ShapeInstance,
    ShapeRoutingMeta
  >();
  private readonly knownRelations = new Map<string, RelationInfo>();
  private readonly dependencyUnsubscribers = new Map<string, Array<() => void>>();
  private readonly dependentChildren = new Map<string, Set<ShapeInstance>>();
  private activeAssembler: PgOutputTransactionAssembler | null = null;
  private globalLastProcessedLsn = 0n;

  private readonly inFlightWalBuffers = new Set<CommittedTransaction[]>();

  constructor(options: ShapeManagerOptions) {
    this.store = options.store;
    this.snapshotProvider = options.snapshotProvider;
    this.publicationManager = options.publicationManager;
    this.chunkBytesThreshold = options.chunkBytesThreshold;
    this.snapshotBatchSize = options.snapshotBatchSize ?? 2000;
    this.stackId = options.stackId ?? "electric-ts";
    this.autoCompactThreshold = options.autoCompactThreshold ?? 10_000;
    this.autoCompactKeepTail = options.autoCompactKeepTail ?? 500;
    this.onShapeError = options.onShapeError;
    this.globalLastProcessedLsn = this.store.getLastAppliedLsn();
    this.rehydratePersistedShapes();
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

  private recordKnownRelation(rel: RelationInfo): void {
    this.knownRelations.set(`${rel.schema}.${rel.table}`, rel);
    this.partitions.registerRelation(rel);
    this.activeAssembler?.seedRelation(rel);
  }

  /**
   * Invoked when `pgoutput` emits a `Relation` frame (e.g. for a newly attached partition).
   */
  async handleObservedRelation(rel: RelationInfo): Promise<void> {
    if (this.partitions.hasInspectedOid(rel.oid)) {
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
        }
      } catch {
        // Ignore transient catalog lookup errors
      }
    }
  }

  private rehydratePersistedShapes(): void {
    const restoredInstances: ShapeInstance[] = [];

    for (const handle of this.store.listHandles()) {
      const meta = this.store.getShapeMeta(handle);
      if (!meta || !meta.relation) continue;

      this.recordKnownRelation(meta.relation);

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
        restoredInstances.push(instance);
      }
    }

    // Second pass: re-seed subquery dependency value sets & live projection subscribers,
    // evicting any outer subquery shape whose inner dependency shape is missing from storage (#4493).
    const wiredHandles = new Set<string>();
    const failedHandles = new Set<string>();

    const evictOrphanedRehydratedShape = (inst: ShapeInstance): void => {
      failedHandles.add(inst.handle);
      const tk = `${inst.definition.schema}.${inst.definition.table}`;
      const b = this.tableRouters.get(tk);
      if (b) {
        this.unregisterShapeRouting(b, inst);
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

    // Re-register surviving restored shapes with PublicationManager so reference counts persist across restarts
    if (this.publicationManager) {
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
      meta = { rowKeys: new Set() };
      this.shapeRoutingMeta.set(instance, meta);
    }
    return meta;
  }

  private bindRowMembershipCallback(
    bucket: TableRoutingBucket,
    instance: ShapeInstance
  ): void {
    const meta = this.ensureRoutingMeta(instance);
    instance.onRowMembershipChange = (rowKey, isMember, inst) => {
      let set = bucket.rowMembership.get(rowKey);
      if (isMember) {
        meta.rowKeys.add(rowKey);
        if (!set) {
          set = new Set();
          bucket.rowMembership.set(rowKey, set);
        }
        set.add(inst);
      } else {
        meta.rowKeys.delete(rowKey);
        if (set) {
          set.delete(inst);
          if (set.size === 0) {
            bucket.rowMembership.delete(rowKey);
          }
        }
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

    const creationPromise = this.createShapeInternal(shapeKey, def);
    this.inFlightByShapeKey.set(shapeKey, creationPromise);
    try {
      return await creationPromise;
    } finally {
      this.inFlightByShapeKey.delete(shapeKey);
    }
  }

  private async createShapeInternal(
    shapeKey: string,
    def: ShapeDefinition
  ): Promise<ShapeInstance> {
    const handle = `${Date.now()}-${randomUUID().slice(0, 12)}`;

    // 1. Initialize any subquery dependency Shapes first so their value sets & handles are ready
    const parsedFilter = def.where
      ? compileWhereClause(def.where, def.params)
      : null;

    const depShapes: Array<{
      depIndex: number;
      columns: string[];
      shape: ShapeInstance;
    }> = [];

    if (parsedFilter && parsedFilter.subqueries.length > 0) {
      for (let idx = 0; idx < parsedFilter.subqueries.length; idx++) {
        const sub = parsedFilter.subqueries[idx]!;
        const depDef: ShapeDefinition = {
          schema: sub.schema ?? def.schema,
          table: sub.table,
          where: sub.whereSql,
          replica: "full",
        };
        const depShape = await this.getOrCreateShape(depDef);
        depShapes.push({
          depIndex: idx,
          columns: sub.columns,
          shape: depShape,
        });
      }
    }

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
      await this.publicationManager.addShape(handle, {
        schema: preFetchedRel.schema,
        table: preFetchedRel.table,
        oid: preFetchedRel.oid,
      });
      if (preFetchedRel.children && preFetchedRel.children.length > 0) {
        for (const child of preFetchedRel.children) {
          if (child.oid !== undefined) {
            await this.publicationManager.addShape(
              `${handle}:part:${child.schema}.${child.table}`,
              {
                schema: child.schema,
                table: child.table,
                oid: child.oid,
              }
            );
          }
        }
      }
    }

    const walBuffer: CommittedTransaction[] = [];
    this.inFlightWalBuffers.add(walBuffer);

    try {
      const instance = new ShapeInstance({
        handle,
        shapeKey,
        definition: def,
        store: this.store,
        chunkBytesThreshold: this.chunkBytesThreshold,
        stackId: this.stackId,
        whereFilter: parsedFilter,
      });

      // Seed subquery dependency sets prior to snapshot initialization
      for (const dep of depShapes) {
        const initialSet = dep.shape.computeProjectedValueSet(dep.columns);
        instance.setSubqueryDependencyState(
          dep.depIndex,
          dep.shape.handle,
          initialSet
        );
      }

      const tableKey = `${def.schema}.${def.table}`;
      const bucket = this.ensureTableBucket(tableKey);
      this.bindRowMembershipCallback(bucket, instance);

      if (this.snapshotProvider.queryTableSnapshotStream) {
        let beganStream = false;
        const meta = await this.snapshotProvider.queryTableSnapshotStream(
          def,
          async (batchRows, batchMeta) => {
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
                  // Negated (`NOT IN`)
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
        this.dependencyUnsubscribers.set(handle, unsubs);
      }

      // Replay any WAL commits that arrived while the snapshot query was executing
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

      this.registerShapeRouting(bucket, instance);
      this.byHandle.set(handle, instance);
      this.activeByShapeKey.set(shapeKey, instance);

      return instance;
    } catch (err) {
      if (this.publicationManager) {
        await this.publicationManager.removeShape(handle).catch(() => {});
      }
      throw err;
    } finally {
      this.inFlightWalBuffers.delete(walBuffer);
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
        ? `(${def.where}) AND ${quotedCol} = ANY($${nextParamIdx})`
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
      try {
        const { didMutateRows } = shape.applyChanges(tx, changes);
        if (didMutateRows && shape.hasProjectionSubscribers) {
          mutatedDependencyShapes.push(shape);
        }
        if (
          this.autoCompactThreshold > 0 &&
          !shape.subqueryPlan &&
          shape.totalEntryCount > this.autoCompactThreshold
        ) {
          shape.compact({ keepTailCount: this.autoCompactKeepTail });
        }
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

    if (mutatedDependencyShapes.length > 0) {
      const txContext = { lsn: tx.lsn, xid: tx.xid };
      return this.flushDependencyProjections(mutatedDependencyShapes, txContext);
    }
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
    const tableKey = `${event.current.schema}.${event.current.table}`;
    const expanded = this.partitions.expandTruncatedTables([tableKey]);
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
    this.store.deleteShape(instance.handle);
    return true;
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
    replacementHandle: string | null
  ): void {
    if (shape.isInvalidated) return;

    const tableKey = `${shape.definition.schema}.${shape.definition.table}`;
    const bucket = this.tableRouters.get(tableKey);
    if (bucket) {
      this.unregisterShapeRouting(bucket, shape);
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

    const eqMap = instance.whereFilter.extractStaticEqualities();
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

  private unregisterShapeRouting(
    bucket: TableRoutingBucket,
    instance: ShapeInstance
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

    if (meta) {
      for (const rowKey of meta.rowKeys) {
        const set = bucket.rowMembership.get(rowKey);
        if (set) {
          set.delete(instance);
          if (set.size === 0) bucket.rowMembership.delete(rowKey);
        }
      }
      meta.rowKeys.clear();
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
      if (members) {
        for (const s of members) out.add(s);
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
