/**
 * Unified Sync Engine coordinating both `/v1/shape` subscriptions and `/v1/query`
 * arbitrary live SQL subscriptions through ONE replication, publication, schema-change,
 * slot-reset, and graceful-drain lifecycle.
 */

import type { LiveQueryManager } from "../live/live-query-manager.ts";
import type { PgOutputTransactionAssembler, SchemaChangeEvent } from "../pg/ingestor.ts";
import type { CommittedTransaction, RelationInfo } from "../types.ts";
import type { ShapeManager } from "./shape-manager.ts";

export class UnifiedSyncEngine {
  public readonly shapes: ShapeManager;
  public readonly liveQueries: LiveQueryManager;

  constructor(shapes: ShapeManager, liveQueries: LiveQueryManager) {
    this.shapes = shapes;
    this.liveQueries = liveQueries;
  }

  public get isDraining(): boolean {
    return this.shapes.isDraining || this.liveQueries.isDraining;
  }

  public getKnownRelations(): RelationInfo[] {
    return [
      ...this.shapes.getKnownRelations(),
      ...this.liveQueries.getKnownRelations(),
    ];
  }

  public attachAssembler(assembler: PgOutputTransactionAssembler): void {
    this.shapes.attachAssembler(assembler);
    this.liveQueries.attachAssembler(assembler);
  }

  public async handleObservedRelation(rel: RelationInfo): Promise<void> {
    await this.shapes.handleObservedRelation(rel);
    this.liveQueries.handleObservedRelation(rel);
  }

  public async applyTransaction(tx: CommittedTransaction): Promise<void> {
    await this.shapes.applyTransaction(tx);
    await this.liveQueries.applyTransaction(tx);
  }

  public handleSchemaChange(evt: SchemaChangeEvent): void {
    this.shapes.handleSchemaChange(evt);
    this.liveQueries.handleSchemaChange(evt);
  }

  public invalidateForRelations(
    relations: ReadonlyArray<{ oid?: number; schema: string; table: string }>
  ): void {
    this.shapes.invalidateShapesForRelations(relations);
    this.liveQueries.invalidateQueriesForRelations(relations);
  }

  public resetAll(consistentPoint: bigint): number {
    return (
      this.shapes.resetAllShapes(consistentPoint) +
      this.liveQueries.resetAllQueries(consistentPoint)
    );
  }

  public async restorePublication(): Promise<void> {
    await this.shapes.restorePublication();
    await this.liveQueries.restorePublication();
  }

  public drainLiveRequests(): void {
    this.shapes.drainLiveRequests();
    this.liveQueries.drainLiveRequests();
  }

  public close(): void {
    this.liveQueries.close();
  }
}
