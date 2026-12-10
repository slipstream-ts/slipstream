/**
 * Pluggable Shape Log storage interface supporting in-memory and Node.js SQLite (`node:sqlite`) backends.
 */

import type { ShapeLogOffset } from "../offset.ts";
import type {
  ChangeMessage,
  PgSnapshot,
  RelationInfo,
  RowData,
  ShapeDefinition,
  ShapeLogMessage,
  ShapeSchema,
} from "../types.ts";

export interface StoredShapeMeta {
  handle: string;
  shapeKey: string;
  definition: ShapeDefinition;
  relation?: RelationInfo;
  schema: ShapeSchema;
  snapshotLsn: bigint;
  pgSnapshot?: PgSnapshot;
  snapshotEndOffset?: ShapeLogOffset;
  chunkBytesThreshold?: number;
  latestOffset: ShapeLogOffset;
  minValidOffset: string; // "-1" unless tombstones were purged past an offset
  createdAtMs: number;
}

export interface MoveInCoverage {
  pgSnapshot: PgSnapshot;
  keys: string[];
}

export type StoredEntryOperation =
  | "insert"
  | "update"
  | "delete"
  | "control"
  | "event";

export interface StoredLogEntry {
  txOffset: bigint;
  opOffset: number;
  offset: ShapeLogOffset;
  key: string;
  operation: StoredEntryOperation;
  message: ShapeLogMessage;
  rawJson?: string;
  byteSize?: number;
}

export type RowStateMutation =
  | { kind: "upsert"; key: string; row: RowData }
  | { kind: "delete"; key: string };

export interface ReadLogResult<TMessage extends ShapeLogMessage = ChangeMessage> {
  entries: TMessage[];
  hasMore: boolean;
  nextOffset: ShapeLogOffset;
  hitChunkBoundary?: boolean;
}

export interface ReadRawChunkResult {
  rawJsonItems: string[];
  hasMore: boolean;
  nextOffset: ShapeLogOffset;
  hitChunkBoundary?: boolean;
}

export interface CompactionOptions {
  keepTailCount?: number;
  purgeTombstones?: boolean;
}

export interface CompactionStats {
  removedEntries: number;
  remainingEntries: number;
}

export interface ShapeLogStore {
  initShape(meta: StoredShapeMeta): void;
  getShapeMeta(handle: string): StoredShapeMeta | null;
  listHandles(): string[];

  /**
   * Runs `fn` as one atomic write unit. Stores that support it (SQLite) group every
   * write made inside `fn` into a single transaction; writes inside still fail and
   * roll back individually. Stores without it run `fn` directly.
   */
  transaction?<T>(fn: () => T): T;

  getLastAppliedLsn(): bigint;
  setLastAppliedLsn(lsn: bigint): void;

  /**
   * Handles of dependency shapes whose projected values changed in a stored WAL commit
   * while the resulting move-ins and move-outs may not have reached the subquery shapes
   * that depend on them yet. Written in the same store transaction as the commit and
   * cleared once the move is applied, so a restart can tell that it stopped in between.
   * An empty list clears the marker.
   */
  getPendingDependencyFlush?(): string[];
  setPendingDependencyFlush?(handles: string[]): void;

  /**
   * Rows that recent subquery move-ins already delivered to a shape, each with the Postgres
   * snapshot its query ran in. The WAL for transactions visible in that snapshot can arrive
   * after the move-in (replication lag) and must not deliver those rows again, also after a
   * restart or handover to another instance. An empty list clears the record.
   */
  getMoveInCoverage?(handle: string): MoveInCoverage[];
  setMoveInCoverage?(handle: string, coverage: MoveInCoverage[]): void;

  appendBatch(
    handle: string,
    entries: StoredLogEntry[],
    rowMutations: RowStateMutation[],
    latestOffset: ShapeLogOffset,
    options?: {
      forceChunkCheckpoint?: boolean;
      snapshotEndOffset?: ShapeLogOffset;
    }
  ): void;

  /**
   * Reads up to `limit` `ChangeMessage` entries strictly after `afterOffset` (`"-1"` reads from start).
   */
  readAfter(
    handle: string,
    afterOffset: string,
    limit: number
  ): ReadLogResult<ChangeMessage>;

  /**
   * Reads up to `limit` log messages (`ChangeMessage | ControlMessage | EventMessage`) strictly after
   * `afterOffset`, stopping at the next byte-size / snapshot chunk boundary when reached first.
   */
  readChunk(
    handle: string,
    afterOffset: string,
    limit: number
  ): ReadLogResult<ShapeLogMessage>;

  /**
   * Zero-copy pre-serialized variant of `readChunk`: returns raw UTF-8 JSON strings per log item
   * without `JSON.parse` / `JSON.stringify` round-trips when serving HTTP responses.
   */
  readChunkRaw(
    handle: string,
    afterOffset: string,
    limit: number
  ): ReadRawChunkResult;

  getRowState(handle: string, rowKey: string): RowData | null;
  getAllRowStates(handle: string): ReadonlyMap<string, RowData>;
  getRowKeys?(handle: string): Iterable<string>;

  getEntryCount(handle: string): number;

  compact(handle: string, options?: CompactionOptions): CompactionStats;

  deleteShape(handle: string): void;
  close?(): void;
}
