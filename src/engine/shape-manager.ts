/**
 * Thin `ShapeManager` compatibility facade backed by the single `LiveQueryManager` engine.
 *
 * All `/v1/shape` subscriptions execute directly on `LiveQueryManager` + `LiveQueryInstance`
 * via `createLiveQueryShapeBackend` (`src/live/shape-adapter.ts`).
 */

import { LiveQueryManager } from "../live/live-query-manager.ts";
import {
  createLiveQueryShapeBackend,
  type LiveQueryShapeFacade,
  type ShapeHandleView,
} from "../live/shape-adapter.ts";
import type {
  PgOutputTransactionAssembler,
  SchemaChangeEvent,
} from "../pg/ingestor.ts";
import type { PublicationManager } from "../pg/publication-manager.ts";
import type { CompactionOptions, ShapeLogStore } from "../storage/interface.ts";
import type {
  CommittedTransaction,
  RelationInfo,
  ShapeDefinition,
  SnapshotProvider,
  SubsetParams,
  SubsetSnapshotResult,
} from "../types.ts";

export interface ShapeManagerOptions {
  store: ShapeLogStore;
  snapshotProvider: SnapshotProvider;
  publicationManager?: PublicationManager;
  deferPublicationRestore?: boolean;
  chunkBytesThreshold?: number;
  snapshotBatchSize?: number;
  stackId?: string;
  autoCompactThreshold?: number;
  autoCompactKeepTail?: number;
  onShapeError?: (handle: string, error: Error) => void;
}

export class ShapeManager implements LiveQueryShapeFacade {
  public readonly liveQueryManager: LiveQueryManager;
  private readonly facade: LiveQueryShapeFacade;

  constructor(options: ShapeManagerOptions) {
    this.liveQueryManager = new LiveQueryManager({
      store: options.store,
      snapshotProvider: options.snapshotProvider,
      publicationManager: options.publicationManager,
      deferPublicationRestore: options.deferPublicationRestore,
      chunkBytesThreshold: options.chunkBytesThreshold,
      snapshotBatchSize: options.snapshotBatchSize,
      autoCompactThreshold: options.autoCompactThreshold,
      autoCompactKeepTail: options.autoCompactKeepTail,
      onQueryError: options.onShapeError,
    });
    this.facade = createLiveQueryShapeBackend(this.liveQueryManager);
    this.liveQueryManager.rehydratePersistedShapesSync();
  }

  public get isDraining(): boolean {
    return this.facade.isDraining;
  }

  public get partitions() {
    return this.liveQueryManager.partitions;
  }

  public getShapeByHandle(handle: string): ShapeHandleView | undefined {
    return this.facade.getShapeByHandle(handle);
  }

  public getActiveShapeByDefinition(
    def: ShapeDefinition
  ): ShapeHandleView | undefined {
    return this.facade.getActiveShapeByDefinition(def);
  }

  public getOrCreateShape(def: ShapeDefinition): Promise<ShapeHandleView> {
    return this.facade.getOrCreateShape(def);
  }

  public async ensureShapeAwake(shape: ShapeHandleView): Promise<void> {
    await this.facade.ensureShapeAwake?.(shape);
  }

  public holdForBacklog(): Promise<void> | null {
    return this.liveQueryManager.holdForBacklog();
  }

  public querySubsetSnapshot(
    shape: ShapeHandleView,
    rawSubset: SubsetParams
  ): Promise<{ result: SubsetSnapshotResult; subset: SubsetParams }> {
    return this.facade.querySubsetSnapshot(shape, rawSubset);
  }

  public deleteShape(opts: {
    handle?: string;
    definition?: ShapeDefinition;
  }): boolean {
    return this.facade.deleteShape(opts);
  }

  public getGlobalLastSeenLsnString(minLsn?: bigint): string {
    return this.facade.getGlobalLastSeenLsnString(minLsn);
  }

  public getAppliedLsnString(): string {
    return this.facade.getAppliedLsnString();
  }

  public applyTransaction(tx: CommittedTransaction): void {
    return this.facade.applyTransaction(tx);
  }

  public drainLiveRequests(): void {
    this.facade.drainLiveRequests();
  }

  public resetAllShapes(newBaselineLsn?: bigint): number {
    return this.facade.resetAllShapes(newBaselineLsn);
  }

  public compactAll(options?: CompactionOptions): number {
    return this.facade.compactAll(options);
  }

  public handleSchemaChange(evt: SchemaChangeEvent): void {
    this.facade.handleSchemaChange(evt);
  }

  public handleObservedRelation(rel: RelationInfo): Promise<void> {
    return this.facade.handleObservedRelation(rel);
  }

  public invalidateShapesForRelations(
    relations: ReadonlyArray<{ oid?: number; schema: string; table: string }>
  ): void {
    this.facade.invalidateShapesForRelations(relations);
  }

  public getKnownRelations(): RelationInfo[] {
    return this.liveQueryManager.getKnownRelations();
  }

  public attachAssembler(assembler: PgOutputTransactionAssembler): void {
    this.liveQueryManager.attachAssembler(assembler);
  }

  public async restorePublication(
    preloadedTables?: ReadonlyArray<{
      oid: number;
      schema: string;
      table: string;
    }>
  ): Promise<void> {
    await this.liveQueryManager.ensureRehydrated();
    await this.liveQueryManager.restorePublication(preloadedTables);
  }

  public listHandles(): string[] {
    return this.liveQueryManager.listAllHandles();
  }

  public close(): void {
    this.facade.close();
  }
}
