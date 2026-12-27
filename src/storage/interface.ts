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
import type { SharedSqliteDatabase } from "./sqlite.ts";

/** Identifies one applied WAL commit; see `CommittedTransaction`. */
export interface AppliedCommit {
  /** End of the commit record: the saved position. */
  lsn: bigint;
  /** Start of the commit record. */
  commitRecordLsn: bigint;
  xid: number;
  commitTimestampUs: bigint;
}

/** `IDENTIFY_SYSTEM`'s cluster identifier and timeline. */
export interface DatabaseIdentity {
  systemId: string;
  timeline: number;
}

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
  /** The database, for live query state that commits and rolls back with the log. */
  getSharedSqliteHandle(): SharedSqliteDatabase;
  /**
   * Replaces the relation stored with a shape, for a change that does not touch its rows
   * (a partition that joined its table empty). A store without it keeps the old relation.
   */
  setShapeRelation?(handle: string, relation: RelationInfo): void;

  /**
   * Runs `fn` as one atomic write unit. Stores that support it (SQLite) group every
   * write made inside `fn` into a single transaction; writes inside still fail and
   * roll back individually. Stores without it run `fn` directly.
   */
  transaction?<T>(fn: () => T): T;

  getLastAppliedLsn(): bigint;
  /**
   * Moves the saved replication position forward (never back). `commit` names the WAL
   * commit that ends at `lsn`; it is saved in the same write, so a restart can check
   * that the database still has that very commit (`database-history.ts`).
   */
  setLastAppliedLsn(lsn: bigint, commit?: AppliedCommit): void;

  /** The commit last passed to `setLastAppliedLsn`, or null if none was recorded. */
  getLastAppliedCommit?(): AppliedCommit | null;

  /**
   * Sets the saved position to exactly `lsn`, also backwards, and forgets the last
   * applied commit. Only for a fresh start after every shape and live query was dropped
   * (new slot, restored database), when the new slot starts below the old position.
   */
  rewindLastAppliedLsn?(lsn: bigint): void;

  /** The Postgres cluster and timeline the saved position belongs to. */
  getDatabaseIdentity?(): DatabaseIdentity | null;
  setDatabaseIdentity?(identity: DatabaseIdentity): void;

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
   * Marks a shape or live query whose stored state cannot be trusted by a restart yet:
   * it is being loaded from a snapshot, and the commits that arrived meanwhile are held
   * in memory. Those commits are behind the saved replication position, so Postgres will
   * not send them again. The mark is set before the snapshot starts and removed in the
   * store transaction that applies the held commits; a restart that finds it rebuilds the
   * state from a new snapshot instead of reusing it (issue 297). `deleteShape` removes it.
   * A store without these methods does not survive a restart.
   */
  setShapeRebuilding?(handle: string, rebuilding: boolean): void;
  isShapeRebuilding?(handle: string): boolean;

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

  /** Optional O(1) per-handle row, log entry, and chunk counts for observability dashboards. */
  getShapeStats?(handle: string): {
    rowCount: number | null;
    logEntries: number | null;
    chunkCount: number;
  };

  compact(handle: string, options?: CompactionOptions): CompactionStats;

  deleteShape(handle: string): void;
  close?(): void;
}
