/**
 * `ShapeInstance`: Manages the lifecycle, initial snapshot, `xmin`/`xmax`/`xip_list`
 * transaction visibility filtering, byte-size chunking, WAL delta application,
 * `UPDATE` move-in / move-out transitions, subquery `tags` / `removed_tags` / `active_conditions`,
 * column projection, `replica` modes, and live waiter notifications for a single Shape handle.
 */

import { randomInt } from "node:crypto";
import {
  compareOffsets,
  formatOffset,
  parseConcreteOffset,
  type ShapeLogOffset,
} from "../offset.ts";
import { formatPgSnapshotWire, isVisibleInSnapshot, toXid8 } from "../pg/xid.ts";
import type {
  CompactionOptions,
  CompactionStats,
  ReadLogResult,
  ReadRawChunkResult,
  RowStateMutation,
  ShapeLogStore,
  StoredLogEntry,
} from "../storage/interface.ts";
import type {
  ChangeMessage,
  CommittedTransaction,
  ControlMessage,
  EventMessage,
  PgSnapshot,
  RelationInfo,
  RowData,
  ShapeDefinition,
  ShapeSchema,
  TableSnapshot,
  WalChange,
} from "../types.ts";
import {
  compileWhereClause,
  encodeSubqueryTupleKey,
  type CompiledWhereFilter,
} from "../where/evaluator.ts";
import {
  buildRowKey,
  buildShapeSchema,
  getEffectiveKeyColumns,
  resolveProjectedColumns,
  ShapeValidationError,
} from "./key.ts";
import {
  buildMoveOutPatterns,
  compileSubqueryPlan,
  computeRowSubqueryMetadata,
  type CompiledSubqueryPlan,
} from "./subquery-tags.ts";

export type WaitResult = "changes" | "invalidated" | "timeout" | "aborted";

interface LiveWaiter {
  afterOffset: string;
  resolve: (res: WaitResult) => void;
}

export interface SubqueryProjectionSubscriber {
  columns: string[];
  byRowKey: Map<string, string>;
  valueCounts: Map<string, number>;
  activeSet: Set<string>;
  pendingAdded: Set<string>;
  pendingRemoved: Set<string>;
  /**
   * True while the subscriber was registered with a `seededSet` and has not yet been
   * told what changed between that seed and the moment it subscribed.
   */
  catchUpPending: boolean;
  /**
   * `currentSet` is the subscriber's live `activeSet` (not a defensive copy):
   * `ShapeManager.wireSubqueryDependencySubscribers` holds a reference to it as
   * `latestLiveSet` so concurrent sibling move-ins see revocations immediately.
   */
  onChange: (
    added: Set<string>,
    removed: Set<string>,
    txContext: { lsn: bigint; xid: number },
    currentSet: ReadonlySet<string>
  ) => void | Promise<void>;
}

function shallowArrayEquals<T>(
  a: readonly T[] | undefined,
  b: readonly T[] | undefined
): boolean {
  if (a === b) return true;
  if (!a || !b || a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

export class ShapeInstance {
  public readonly handle: string;
  public readonly shapeKey: string;
  public readonly definition: ShapeDefinition;
  public readonly whereFilter: CompiledWhereFilter | null;
  public readonly subqueryPlan: CompiledSubqueryPlan | null;
  public readonly chunkBytesThreshold?: number;
  public readonly stackId: string;

  private relation!: RelationInfo;
  private relationTuple: [string, string] = ["public", ""];
  private projectedColumns: Set<string> | null = null;
  private schema!: ShapeSchema;
  private schemaJson = "{}";
  private snapshotLsn = 0n;
  private pgSnapshot?: PgSnapshot;
  private snapshotEndOffset: ShapeLogOffset = "0_0";
  private snapshotOpIdx = 0;
  private latestOffset: ShapeLogOffset = "0_0";
  private minValidOffset = "-1";
  private entryCount = 0;
  private globalLastSeenLsn = 0n;
  private syntheticTxCounter = 1n;
  private initialized = false;
  private invalidated = false;
  private replacementHandle: string | null = null;
  private readonly waiters = new Set<LiveWaiter>();

  private readonly subqueryValues = new Map<number, Set<string>>();
  private readonly subqueryHandles = new Map<number, string>();
  private readonly projectionSubscribers = new Set<SubqueryProjectionSubscriber>();
  private readonly activeMoveInSnapshots: Array<{
    pgSnapshot: PgSnapshot;
    keys: Set<string>;
  }> = [];

  public onRowMembershipChange?: (
    rowKey: string,
    member: boolean,
    instance: ShapeInstance
  ) => void;

  private readonly store: ShapeLogStore;

  constructor(options: {
    handle: string;
    shapeKey: string;
    definition: ShapeDefinition;
    store: ShapeLogStore;
    chunkBytesThreshold?: number;
    stackId?: string;
    whereFilter?: CompiledWhereFilter | null;
  }) {
    this.handle = options.handle;
    this.shapeKey = options.shapeKey;
    this.definition = options.definition;
    this.store = options.store;
    this.chunkBytesThreshold = options.chunkBytesThreshold;
    this.stackId = options.stackId ?? "electric-ts";
    this.whereFilter =
      options.whereFilter !== undefined
        ? options.whereFilter
        : options.definition.where
          ? compileWhereClause(options.definition.where, options.definition.params)
          : null;
    this.subqueryPlan =
      this.whereFilter && this.whereFilter.subqueries.length > 0
        ? compileSubqueryPlan(this.whereFilter.ast, this.stackId)
        : null;
  }

  get isInitialized(): boolean {
    return this.initialized;
  }

  get isInvalidated(): boolean {
    return this.invalidated;
  }

  get nextHandleAfterInvalidation(): string | null {
    return this.replacementHandle;
  }

  get currentOffset(): ShapeLogOffset {
    return this.latestOffset;
  }

  get initialSnapshotEndOffset(): ShapeLogOffset {
    return this.snapshotEndOffset;
  }

  get currentPgSnapshot(): PgSnapshot | undefined {
    return this.pgSnapshot;
  }

  get currentSchema(): ShapeSchema {
    return this.schema;
  }

  get currentSchemaJson(): string {
    return this.schemaJson;
  }

  get totalEntryCount(): number {
    return this.entryCount;
  }

  get hasProjectionSubscribers(): boolean {
    return this.projectionSubscribers.size > 0;
  }

  get currentRelation(): RelationInfo {
    return this.relation;
  }

  /**
   * True when a subscriber's projected value set differs from what it was last told,
   * i.e. the next `flushProjectionNotifications` will send a move-in or move-out.
   */
  get hasPendingProjectionChanges(): boolean {
    for (const sub of this.projectionSubscribers) {
      if (sub.pendingAdded.size > 0 || sub.pendingRemoved.size > 0) {
        return true;
      }
    }
    return false;
  }

  get lastSeenLsn(): bigint {
    return this.globalLastSeenLsn;
  }

  get lastSeenLsnString(): string {
    return this.globalLastSeenLsn.toString(10);
  }

  setSubqueryDependencyState(
    depIndex: number,
    depHandle: string,
    values: Set<string>,
    depRelation?: RelationInfo
  ): void {
    this.subqueryHandles.set(depIndex, depHandle);
    this.subqueryValues.set(depIndex, new Set(values));
    // The filter compares its side with the dependency column in the type Postgres resolves
    // for the pair, so it needs the dependency column types.
    const spec = this.whereFilter?.subqueries[depIndex];
    if (spec && depRelation) {
      spec.columnTypes = spec.columns.map((name) => {
        const col = depRelation.columns.find((c) => c.name === name);
        return col && (col.dimensions ?? 0) === 0 ? col.typeName : undefined;
      });
    }
  }

  getSubqueryValuesMap(): ReadonlyMap<number, ReadonlySet<string>> {
    return this.subqueryValues;
  }

  /**
   * Computes projected key strings (`encodeSubqueryTupleKey`) across all current rows in this Shape.
   */
  computeProjectedValueSet(columns: string[]): Set<string> {
    const out = new Set<string>();
    const rows = this.store.getAllRowStates(this.handle);
    for (const row of rows.values()) {
      const vals = columns.map((c) => row[c]);
      out.add(encodeSubqueryTupleKey(vals));
    }
    return out;
  }

  /**
   * `options.seededSet` is the value set the subscriber already acted on, read earlier
   * with `computeProjectedValueSet`. Rows may have changed since then, so the
   * difference is owed to the subscriber: `flushSeededProjectionSubscribers` (or the
   * next ordinary notification) delivers it. Without `seededSet` the subscriber is
   * assumed to know the current set.
   */
  subscribeProjectedValues(
    columns: string[],
    onChange: SubqueryProjectionSubscriber["onChange"],
    options?: { seededSet?: ReadonlySet<string> }
  ): () => void {
    const byRowKey = new Map<string, string>();
    const valueCounts = new Map<string, number>();
    const activeSet = new Set<string>();
    const rows = this.store.getAllRowStates(this.handle);
    for (const [rk, row] of rows) {
      const tupleKey = encodeSubqueryTupleKey(columns.map((c) => row[c]));
      byRowKey.set(rk, tupleKey);
      const prev = valueCounts.get(tupleKey) ?? 0;
      valueCounts.set(tupleKey, prev + 1);
      if (prev === 0) activeSet.add(tupleKey);
    }

    const pendingAdded = new Set<string>();
    const pendingRemoved = new Set<string>();
    const seededSet = options?.seededSet;
    if (seededSet !== undefined) {
      for (const v of activeSet) {
        if (!seededSet.has(v)) pendingAdded.add(v);
      }
      for (const v of seededSet) {
        if (!activeSet.has(v)) pendingRemoved.add(v);
      }
    }

    const sub: SubqueryProjectionSubscriber = {
      columns,
      byRowKey,
      valueCounts,
      activeSet,
      pendingAdded,
      pendingRemoved,
      catchUpPending: seededSet !== undefined,
      onChange,
    };
    this.projectionSubscribers.add(sub);
    return () => {
      this.projectionSubscribers.delete(sub);
    };
  }

  private clearSubscriberPendingDeltas(): void {
    for (const sub of this.projectionSubscribers) {
      sub.pendingAdded.clear();
      sub.pendingRemoved.clear();
      sub.catchUpPending = false;
    }
  }

  private applyRowMutationsToSubscribers(
    rowMutations: RowStateMutation[]
  ): void {
    if (this.projectionSubscribers.size === 0 || rowMutations.length === 0) {
      return;
    }
    for (const sub of this.projectionSubscribers) {
      for (const mut of rowMutations) {
        if (mut.kind === "upsert") {
          const nextTuple = encodeSubqueryTupleKey(
            sub.columns.map((c) => mut.row[c])
          );
          const prevTuple = sub.byRowKey.get(mut.key);
          if (prevTuple === nextTuple) continue;

          if (prevTuple !== undefined) {
            const c = (sub.valueCounts.get(prevTuple) ?? 1) - 1;
            if (c <= 0) {
              sub.valueCounts.delete(prevTuple);
              sub.activeSet.delete(prevTuple);
              if (!sub.pendingAdded.delete(prevTuple)) {
                sub.pendingRemoved.add(prevTuple);
              }
            } else {
              sub.valueCounts.set(prevTuple, c);
            }
          }
          sub.byRowKey.set(mut.key, nextTuple);
          const nextCount = (sub.valueCounts.get(nextTuple) ?? 0) + 1;
          sub.valueCounts.set(nextTuple, nextCount);
          if (nextCount === 1) {
            sub.activeSet.add(nextTuple);
            if (!sub.pendingRemoved.delete(nextTuple)) {
              sub.pendingAdded.add(nextTuple);
            }
          }
        } else {
          const prevTuple = sub.byRowKey.get(mut.key);
          if (prevTuple !== undefined) {
            sub.byRowKey.delete(mut.key);
            const c = (sub.valueCounts.get(prevTuple) ?? 1) - 1;
            if (c <= 0) {
              sub.valueCounts.delete(prevTuple);
              sub.activeSet.delete(prevTuple);
              if (!sub.pendingAdded.delete(prevTuple)) {
                sub.pendingRemoved.add(prevTuple);
              }
            } else {
              sub.valueCounts.set(prevTuple, c);
            }
          }
        }
      }
    }
  }

  private async notifyProjectionSubscribers(
    txContext: { lsn: bigint; xid: number },
    onlyCatchUp = false
  ): Promise<void> {
    if (this.projectionSubscribers.size === 0) return;
    for (const sub of Array.from(this.projectionSubscribers)) {
      if (onlyCatchUp && !sub.catchUpPending) continue;
      sub.catchUpPending = false;
      if (sub.pendingAdded.size === 0 && sub.pendingRemoved.size === 0) {
        continue;
      }
      const added = sub.pendingAdded;
      const removed = sub.pendingRemoved;
      sub.pendingAdded = new Set();
      sub.pendingRemoved = new Set();
      await sub.onChange(added, removed, txContext, sub.activeSet);
    }
  }

  /**
   * Delivers only the changes owed to subscribers registered with a `seededSet`.
   * Already-caught-up subscribers on the same dependency shape are untouched.
   */
  async flushSeededProjectionSubscribers(txContext: {
    lsn: bigint;
    xid: number;
  }): Promise<void> {
    await this.notifyProjectionSubscribers(txContext, true);
  }

  /**
   * Initializes this Shape Log from a consistent Postgres `TableSnapshot`.
   */
  seedFromSnapshot(snapshot: TableSnapshot): void {
    this.beginSnapshotStream({
      relation: snapshot.relation,
      lsn: snapshot.lsn,
      pgSnapshot: snapshot.pgSnapshot,
    });
    this.appendSnapshotRowsBatch(snapshot.rows);
    this.finalizeSnapshotStream();
  }

  /**
   * Begins streaming an initial `TableSnapshot` in bounded row batches so large tables
   * never buffer all rows simultaneously in V8 memory.
   */
  beginSnapshotStream(meta: {
    relation: RelationInfo;
    lsn: bigint;
    pgSnapshot?: PgSnapshot;
  }): void {
    if (this.whereFilter) {
      const validCols = new Set(meta.relation.columns.map((c) => c.name));
      for (const refCol of this.whereFilter.referencedColumns) {
        if (!validCols.has(refCol)) {
          throw new ShapeValidationError(
            "where",
            `Column "${refCol}" does not exist on table "${meta.relation.schema}"."${meta.relation.table}"`
          );
        }
      }
      const collationProblems = this.whereFilter.collationProblems(meta.relation);
      if (collationProblems.length > 0) {
        throw new ShapeValidationError("where", collationProblems);
      }
      const typeProblems = this.whereFilter.typeProblems(meta.relation);
      if (typeProblems.length > 0) {
        throw new ShapeValidationError("where", typeProblems);
      }
    }

    this.relation = meta.relation;
    this.relationTuple = [meta.relation.schema, meta.relation.table];
    this.projectedColumns = resolveProjectedColumns(
      meta.relation,
      this.definition.columns
    );
    this.schema = buildShapeSchema(meta.relation, this.projectedColumns);
    this.schemaJson = JSON.stringify(this.schema);
    this.snapshotLsn = meta.lsn;
    this.pgSnapshot = meta.pgSnapshot;
    this.globalLastSeenLsn = meta.lsn;
    this.snapshotOpIdx = 0;
    this.snapshotEndOffset = "0_0";
    this.latestOffset = "0_0";
    this.minValidOffset = "-1";
    this.entryCount = 0;

    this.store.initShape({
      handle: this.handle,
      shapeKey: this.shapeKey,
      definition: this.definition,
      relation: this.relation,
      schema: this.schema,
      snapshotLsn: this.snapshotLsn,
      pgSnapshot: this.pgSnapshot,
      chunkBytesThreshold: this.chunkBytesThreshold,
      latestOffset: "0_0",
      minValidOffset: "-1",
      createdAtMs: Date.now(),
    });
  }

  /**
   * Appends a bounded batch of rows to an in-progress initial snapshot stream.
   */
  appendSnapshotRowsBatch(rows: RowData[]): void {
    if (rows.length === 0) return;

    const entries: StoredLogEntry[] = [];
    const rowMutations: RowStateMutation[] = [];
    const countsCopies = this.countsCopies();
    const seen = new Map<string, RowData>();

    for (const fullRow of rows) {
      if (
        this.whereFilter &&
        !this.whereFilter.evaluate(fullRow, this.relation, this.subqueryValues)
      ) {
        continue;
      }
      const key = buildRowKey(this.relation, fullRow);
      if (countsCopies) {
        // A second copy of a row in a table without a key: the client already has it.
        // Count it, so deleting one copy does not remove the row while another exists.
        const prior = seen.has(key)
          ? seen.get(key)!
          : this.store.getRowState(this.handle, key);
        if (prior) {
          const counted = withCopies(prior, copiesOf(prior) + 1);
          seen.set(key, counted);
          rowMutations.push({ kind: "upsert", key, row: counted });
          continue;
        }
        seen.set(key, fullRow);
      }
      const opIdx = this.snapshotOpIdx++;
      const offset = formatOffset(0n, opIdx);
      const projectedValue = this.projectRow(fullRow);

      const message: ChangeMessage = {
        key,
        value: projectedValue,
        headers: {
          operation: "insert",
          relation: this.relationTuple,
        },
        offset,
      };
      this.attachSubqueryInsertHeaders(message, fullRow);

      entries.push({
        txOffset: 0n,
        opOffset: opIdx,
        offset,
        key,
        operation: "insert",
        message,
      });
      rowMutations.push({ kind: "upsert", key, row: fullRow });
      this.onRowMembershipChange?.(key, true, this);
    }

    if (entries.length > 0) {
      const batchLatest = entries[entries.length - 1]!.offset;
      this.latestOffset = batchLatest;
      this.entryCount += entries.length;
      this.store.appendBatch(
        this.handle,
        entries,
        rowMutations,
        batchLatest
      );
      this.applyRowMutationsToSubscribers(rowMutations);
    } else if (rowMutations.length > 0) {
      // Only more copies of rows an earlier batch delivered: no entry, just their count.
      this.store.appendBatch(this.handle, [], rowMutations, this.latestOffset);
    }
  }

  /**
   * Finalizes an initial snapshot stream, emitting `snapshot-end` and sealing the snapshot chunk checkpoint.
   */
  finalizeSnapshotStream(): void {
    const finalEntries: StoredLogEntry[] = [];
    const endOpIdx = Math.max(0, this.snapshotOpIdx - 1);
    const endOffset = formatOffset(0n, endOpIdx);

    if (this.pgSnapshot) {
      const snapWire = formatPgSnapshotWire(this.pgSnapshot);
      const snapEndMsg: ControlMessage = {
        headers: {
          control: "snapshot-end",
          ...snapWire,
        },
        offset: endOffset,
      };
      finalEntries.push({
        txOffset: 0n,
        opOffset: endOpIdx,
        offset: endOffset,
        key: "__control:snapshot-end",
        operation: "control",
        message: snapEndMsg,
      });
    }

    const initialLatestOffset: ShapeLogOffset =
      this.snapshotOpIdx > 0 || finalEntries.length > 0 ? endOffset : "0_0";
    this.snapshotEndOffset = initialLatestOffset;
    this.latestOffset = initialLatestOffset;
    this.entryCount += finalEntries.length;

    this.store.appendBatch(
      this.handle,
      finalEntries,
      [],
      initialLatestOffset,
      {
        forceChunkCheckpoint: true,
        snapshotEndOffset: initialLatestOffset,
      }
    );

    this.initialized = true;
  }

  /**
   * Rehydrates an already-persisted ShapeInstance from `ShapeLogStore`.
   */
  rehydrateFromStore(relation: RelationInfo): boolean {
    const meta = this.store.getShapeMeta(this.handle);
    // `snapshotEndOffset` is only written by `finalizeSnapshotStream()`. Without it
    // the process died while the initial snapshot was still streaming, and the
    // stored rows are only a prefix of the table.
    if (!meta || !meta.snapshotEndOffset) return false;
    this.relation = relation;
    this.relationTuple = [relation.schema, relation.table];
    this.projectedColumns = resolveProjectedColumns(
      relation,
      this.definition.columns
    );
    this.schema = meta.schema;
    this.schemaJson = JSON.stringify(meta.schema);
    this.snapshotLsn = meta.snapshotLsn;
    this.pgSnapshot = meta.pgSnapshot;
    this.snapshotEndOffset = meta.snapshotEndOffset;
    const parsedLatest = parseConcreteOffset(meta.latestOffset);
    this.globalLastSeenLsn =
      parsedLatest && parsedLatest.txOffset > meta.snapshotLsn
        ? parsedLatest.txOffset
        : meta.snapshotLsn;
    this.latestOffset = meta.latestOffset;
    this.minValidOffset = meta.minValidOffset;
    this.entryCount = this.store.getEntryCount(this.handle);
    this.initialized = true;

    if (this.onRowMembershipChange) {
      const keys = this.store.getRowKeys
        ? this.store.getRowKeys(this.handle)
        : this.store.getAllRowStates(this.handle).keys();
      for (const rowKey of keys) {
        this.onRowMembershipChange(rowKey, true, this);
      }
    }
    return true;
  }

  advanceGlobalLsn(lsn: bigint): void {
    if (lsn > this.globalLastSeenLsn) {
      this.globalLastSeenLsn = lsn;
    }
  }

  private nextMonotonicTxOffset(candidateLsn: bigint): bigint {
    const parsedLatest = parseConcreteOffset(this.latestOffset);
    const minTx = parsedLatest ? parsedLatest.txOffset : 0n;
    if (candidateLsn > minTx && candidateLsn > 0n) {
      return candidateLsn;
    }
    if (minTx > 0n) {
      return minTx + 1n;
    }
    const base =
      (this.snapshotLsn > 0n ? this.snapshotLsn : 0n) +
      1n +
      this.syntheticTxCounter++;
    return base;
  }

  /**
   * Applies relevant changes from a committed Postgres WAL transaction.
   * Uses `pgSnapshot` (`xmin`/`xmax`/`xip_list`) when available, falling back to `lsn <= snapshotLsn`.
   */
  applyChanges(
    tx: CommittedTransaction,
    changes: WalChange[],
    startingOpIndex = 0
  ): { nextOpIndex: number; didMutateRows: boolean } {
    if (this.invalidated || !this.initialized) {
      return { nextOpIndex: startingOpIndex, didMutateRows: false };
    }

    if (this.pgSnapshot && tx.xid > 0) {
      if (isVisibleInSnapshot(tx.xid, this.pgSnapshot)) {
        return { nextOpIndex: startingOpIndex, didMutateRows: false };
      }
    } else if (tx.lsn > 0n && tx.lsn <= this.snapshotLsn) {
      return { nextOpIndex: startingOpIndex, didMutateRows: false };
    }

    // Guard against duplicate WAL replay on crash/restart recovery: if this shape
    // already persisted changes at or past `tx.lsn`, skip re-applying it.
    // Ignore legacy synthetic wall-clock offsets (>= 1e15) so upgraded shapes never drop real WAL txs.
    if (tx.lsn > 0n) {
      const parsedLatest = parseConcreteOffset(this.latestOffset);
      if (
        parsedLatest &&
        parsedLatest.txOffset > 0n &&
        parsedLatest.txOffset < 1_000_000_000_000_000n &&
        tx.lsn <= parsedLatest.txOffset
      ) {
        return { nextOpIndex: startingOpIndex, didMutateRows: false };
      }
    }

    if (tx.lsn > this.globalLastSeenLsn) {
      this.globalLastSeenLsn = tx.lsn;
    }

    const txOffset = this.nextMonotonicTxOffset(tx.lsn);
    const entries: StoredLogEntry[] = [];
    const rowMutations: RowStateMutation[] = [];
    const batchRowOverlay = new Map<string, RowData | null>();
    let opIdx = startingOpIndex;

    const getEffectiveRow = (key: string): RowData | null => {
      if (batchRowOverlay.has(key)) {
        return batchRowOverlay.get(key) ?? null;
      }
      return this.store.getRowState(this.handle, key);
    };

    // Always use catalog-inspected `this.relation` for PK & type dimensions
    const rel = this.relation;
    const relTuple = this.relationTuple;
    const txIds = tx.xid ? [tx.xid] : [];
    const txLsnStr = txOffset.toString(10);
    const countsCopies = this.countsCopies();
    const replayedKeys = new Set<string>();

    for (const change of changes) {
      if (change.kind === "truncate") {
        continue;
      }

      if (
        change.relation.schema !== this.definition.schema ||
        change.relation.table !== this.definition.table
      ) {
        continue;
      }

      if (countsCopies) {
        opIdx = this.applyKeylessChange(change, {
          lsn: tx.lsn,
          replayedKeys,
          rel,
          relTuple,
          txIds,
          txLsnStr,
          txOffset,
          opIdx,
          entries,
          rowMutations,
          batchRowOverlay,
          getEffectiveRow,
        });
        continue;
      }

      if (change.kind === "insert") {
        const matches = this.whereFilter
          ? this.whereFilter.evaluate(change.newRow, rel, this.subqueryValues)
          : true;
        if (!matches) continue;

        const key = buildRowKey(rel, change.newRow);
        if (this.isCoveredByMoveInSnapshot(key, tx.xid)) {
          continue;
        }
        const pos = opIdx++;
        const offset = formatOffset(txOffset, pos);
        const msg: ChangeMessage = {
          key,
          value: this.projectRow(change.newRow),
          headers: {
            operation: "insert",
            relation: relTuple,
            txids: txIds,
            lsn: txLsnStr,
            op_position: pos,
          },
          offset,
        };
        this.attachSubqueryInsertHeaders(msg, change.newRow);

        entries.push({
          txOffset,
          opOffset: pos,
          offset,
          key,
          operation: "insert",
          message: msg,
        });
        batchRowOverlay.set(key, { ...change.newRow });
        rowMutations.push({ kind: "upsert", key, row: change.newRow });
        this.onRowMembershipChange?.(key, true, this);
      } else if (change.kind === "delete") {
        const identitySource = change.oldRow ?? change.keyRow;
        if (!identitySource) continue;

        const key = buildRowKey(rel, identitySource);
        if (this.isCoveredByMoveInSnapshot(key, tx.xid)) {
          continue;
        }
        const priorRow = getEffectiveRow(key);
        const wasInShape =
          priorRow !== null ||
          (!this.subqueryPlan &&
            change.oldRow !== null &&
            (this.whereFilter
              ? this.whereFilter.evaluate(
                  change.oldRow,
                  rel,
                  this.subqueryValues
                )
              : true));

        if (!wasInShape) continue;
        this.evictMoveInTrackedKey(key);

        const pos = opIdx++;
        const offset = formatOffset(txOffset, pos);
        const sourceForDelete = priorRow ?? change.oldRow ?? identitySource;
        const deleteValue =
          this.definition.replica === "full"
            ? this.projectRow(sourceForDelete)
            : this.extractKeyValues(rel, sourceForDelete);

        const msg: ChangeMessage = {
          key,
          value: deleteValue,
          headers: {
            operation: "delete",
            relation: relTuple,
            txids: txIds,
            lsn: txLsnStr,
            op_position: pos,
          },
          offset,
        };
        if (this.subqueryPlan) {
          const oldMeta = computeRowSubqueryMetadata({
            plan: this.subqueryPlan,
            row: sourceForDelete,
            relation: rel,
            params: this.definition.params,
            subqueryValues: this.subqueryValues,
            depHandles: this.subqueryHandles,
          });
          if (oldMeta.tags.length > 0) {
            msg.headers.tags = oldMeta.tags;
          }
        }

        entries.push({
          txOffset,
          opOffset: pos,
          offset,
          key,
          operation: "delete",
          message: msg,
        });
        batchRowOverlay.set(key, null);
        rowMutations.push({ kind: "delete", key });
        this.onRowMembershipChange?.(key, false, this);
      } else if (change.kind === "update") {
        const newKey = buildRowKey(rel, change.newRow);
        const oldIdentity = change.oldRow ?? change.keyRow;
        const oldKey = oldIdentity ? buildRowKey(rel, oldIdentity) : newKey;

        if (oldKey !== newKey) {
          const priorOldRow = getEffectiveRow(oldKey);
          if (priorOldRow !== null) {
            const delPos = opIdx++;
            const delOffset = formatOffset(txOffset, delPos);
            const delVal =
              this.definition.replica === "full"
                ? this.projectRow(priorOldRow)
                : this.extractKeyValues(rel, priorOldRow);
            const delMsg: ChangeMessage = {
              key: oldKey,
              value: delVal,
              headers: {
                operation: "delete",
                relation: [rel.schema, rel.table],
                key_change_to: newKey,
                txids: tx.xid ? [tx.xid] : [],
                lsn: txOffset.toString(10),
                op_position: delPos,
              },
              offset: delOffset,
            };
            this.attachSubqueryInsertHeaders(delMsg, priorOldRow);
            entries.push({
              txOffset,
              opOffset: delPos,
              offset: delOffset,
              key: oldKey,
              operation: "delete",
              message: delMsg,
            });
            batchRowOverlay.set(oldKey, null);
            rowMutations.push({ kind: "delete", key: oldKey });
            this.onRowMembershipChange?.(oldKey, false, this);
          }

          const fullMovedRow: RowData = {
            ...(priorOldRow ?? {}),
            ...(change.oldRow ?? {}),
            ...change.newRow,
          };
          const matchesNew = this.whereFilter
            ? this.whereFilter.evaluate(fullMovedRow, rel, this.subqueryValues)
            : true;
          if (matchesNew) {
            const insPos = opIdx++;
            const insOffset = formatOffset(txOffset, insPos);
            const insMsg: ChangeMessage = {
              key: newKey,
              value: this.projectRow(fullMovedRow),
              headers: {
                operation: "insert",
                relation: [rel.schema, rel.table],
                key_change_from: oldKey,
                txids: tx.xid ? [tx.xid] : [],
                lsn: txOffset.toString(10),
                op_position: insPos,
              },
              offset: insOffset,
            };
            this.attachSubqueryInsertHeaders(insMsg, fullMovedRow);
            entries.push({
              txOffset,
              opOffset: insPos,
              offset: insOffset,
              key: newKey,
              operation: "insert",
              message: insMsg,
            });
            batchRowOverlay.set(newKey, fullMovedRow);
            rowMutations.push({ kind: "upsert", key: newKey, row: fullMovedRow });
            this.onRowMembershipChange?.(newKey, true, this);
          }
          continue;
        }

        // Standard same-PK UPDATE
        if (this.isCoveredByMoveInSnapshot(newKey, tx.xid)) {
          continue;
        }
        const priorRow = getEffectiveRow(newKey);
        const baselineOld: RowData | null = priorRow ?? change.oldRow;
        const fullNewRow: RowData = {
          ...(baselineOld ?? {}),
          ...change.newRow,
        };

        const wasInShape =
          priorRow !== null ||
          (!this.subqueryPlan &&
            priorRow === null &&
            change.oldRow !== null &&
            (this.whereFilter
              ? this.whereFilter.evaluate(
                  change.oldRow,
                  rel,
                  this.subqueryValues
                )
              : true));

        const isInShape = this.whereFilter
          ? this.whereFilter.evaluate(fullNewRow, rel, this.subqueryValues)
          : true;

        if (!wasInShape && !isInShape) {
          continue;
        }

        if (!wasInShape && isInShape) {
          const pos = opIdx++;
          const offset = formatOffset(txOffset, pos);
          const insMsg: ChangeMessage = {
            key: newKey,
            value: this.projectRow(fullNewRow),
            headers: {
              operation: "insert",
              relation: [rel.schema, rel.table],
              txids: tx.xid ? [tx.xid] : [],
              lsn: txOffset.toString(10),
              op_position: pos,
            },
            offset,
          };
          this.attachSubqueryInsertHeaders(insMsg, fullNewRow);
          entries.push({
            txOffset,
            opOffset: pos,
            offset,
            key: newKey,
            operation: "insert",
            message: insMsg,
          });
          batchRowOverlay.set(newKey, fullNewRow);
          rowMutations.push({ kind: "upsert", key: newKey, row: fullNewRow });
          this.onRowMembershipChange?.(newKey, true, this);
          continue;
        }

        if (wasInShape && !isInShape) {
          const pos = opIdx++;
          const offset = formatOffset(txOffset, pos);
          const delValue =
            this.definition.replica === "full" && baselineOld
              ? this.projectRow(baselineOld)
              : this.extractKeyValues(rel, baselineOld ?? fullNewRow);
          const delMsg: ChangeMessage = {
            key: newKey,
            value: delValue,
            headers: {
              operation: "delete",
              relation: [rel.schema, rel.table],
              txids: tx.xid ? [tx.xid] : [],
              lsn: txOffset.toString(10),
              op_position: pos,
            },
            offset,
          };
          if (baselineOld) {
            this.attachSubqueryInsertHeaders(delMsg, baselineOld);
          }
          entries.push({
            txOffset,
            opOffset: pos,
            offset,
            key: newKey,
            operation: "delete",
            message: delMsg,
          });
          batchRowOverlay.set(newKey, null);
          rowMutations.push({ kind: "delete", key: newKey });
          this.onRowMembershipChange?.(newKey, false, this);
          continue;
        }

        // In-Shape UPDATE (`wasInShape && isInShape`)
        const { updatePayload, oldValues, hasProjectedChange } =
          this.buildUpdatePayload(rel, baselineOld, fullNewRow, change.newRow);

        batchRowOverlay.set(newKey, fullNewRow);
        rowMutations.push({ kind: "upsert", key: newKey, row: fullNewRow });

        let subqueryTagsChanged = false;
        let newTags: string[] | undefined;
        let removedTags: string[] | undefined;
        let activeConditions: boolean[] | undefined;

        if (this.subqueryPlan) {
          const newMeta = computeRowSubqueryMetadata({
            plan: this.subqueryPlan,
            row: fullNewRow,
            relation: rel,
            params: this.definition.params,
            subqueryValues: this.subqueryValues,
            depHandles: this.subqueryHandles,
          });
          newTags = newMeta.tags;
          activeConditions = newMeta.activeConditions;

          if (baselineOld) {
            const oldMeta = computeRowSubqueryMetadata({
              plan: this.subqueryPlan,
              row: baselineOld,
              relation: rel,
              params: this.definition.params,
              subqueryValues: this.subqueryValues,
              depHandles: this.subqueryHandles,
            });
            const removed = oldMeta.tags.filter((t) => !newMeta.tags.includes(t));
            if (removed.length > 0) {
              removedTags = removed;
              subqueryTagsChanged = true;
            }
            if (
              !shallowArrayEquals(oldMeta.tags, newMeta.tags) ||
              !shallowArrayEquals(
                oldMeta.activeConditions,
                newMeta.activeConditions
              )
            ) {
              subqueryTagsChanged = true;
            }
          }
        }

        if (!hasProjectedChange && !subqueryTagsChanged) {
          continue;
        }

        const pos = opIdx++;
        const offset = formatOffset(txOffset, pos);
        const effectivePayload =
          Object.keys(updatePayload).length > 0
            ? updatePayload
            : this.extractKeyValues(rel, fullNewRow);

        const msg: ChangeMessage = {
          key: newKey,
          value: effectivePayload,
          headers: {
            operation: "update",
            relation: relTuple,
            txids: txIds,
            lsn: txLsnStr,
            op_position: pos,
          },
          offset,
        };
        if (newTags) {
          msg.headers.tags = newTags;
        }
        if (removedTags && removedTags.length > 0) {
          msg.headers.removed_tags = removedTags;
        }
        if (activeConditions) {
          msg.headers.active_conditions = activeConditions;
        }
        if (
          this.definition.replica === "full" &&
          oldValues &&
          Object.keys(oldValues).length > 0
        ) {
          msg.old_value = oldValues;
        }

        entries.push({
          txOffset,
          opOffset: pos,
          offset,
          key: newKey,
          operation: "update",
          message: msg,
        });
      }
    }

    const didMutateRows = rowMutations.length > 0;
    if (entries.length > 0 || rowMutations.length > 0) {
      if (entries.length > 0) {
        const lastEntry = entries[entries.length - 1]!;
        const lastMsg = lastEntry.message;
        if ("key" in lastMsg) {
          lastMsg.headers.last = true;
          lastEntry.rawJson = undefined;
          lastEntry.byteSize = undefined;
        }
        this.latestOffset = lastEntry.offset;
      }
      this.entryCount += entries.length;
      this.store.appendBatch(
        this.handle,
        entries,
        rowMutations,
        this.latestOffset
      );
      if (rowMutations.length > 0) {
        this.applyRowMutationsToSubscribers(rowMutations);
      }
      if (entries.length > 0) {
        this.notifyChanges();
      }
    }

    return { nextOpIndex: opIdx, didMutateRows };
  }

  /**
   * Flushes projection subscribers after `applyChanges` / `applySubqueryMove*`.
   */
  async flushProjectionNotifications(txContext: {
    lsn: bigint;
    xid: number;
  }): Promise<void> {
    await this.notifyProjectionSubscribers(txContext);
  }

  /**
   * Handles removal of values from a positive subquery dependency (`event: "move-out"`),
   * or addition of values to a negated `NOT IN` subquery dependency (synthetic `delete`s).
   */
  async applySubqueryMoveOut(options: {
    dependencyIndex: number;
    depHandle: string;
    polarity: "positive" | "negated";
    changedValues: Set<string>;
    updatedDependencySet: Set<string>;
    txContext: { lsn: bigint; xid: number };
  }): Promise<void> {
    if (this.invalidated || !this.initialized || !this.subqueryPlan) return;

    const {
      dependencyIndex,
      depHandle,
      polarity,
      changedValues,
      updatedDependencySet,
      txContext,
    } = options;

    this.subqueryValues.set(dependencyIndex, new Set(updatedDependencySet));
    if (txContext.lsn > this.globalLastSeenLsn) {
      this.globalLastSeenLsn = txContext.lsn;
    }

    const txOffset = this.nextMonotonicTxOffset(txContext.lsn);
    const entries: StoredLogEntry[] = [];
    const rowMutations: RowStateMutation[] = [];
    let opIdx = 0;

    if (polarity === "positive") {
      const patterns = buildMoveOutPatterns({
        plan: this.subqueryPlan,
        dependencyIndex,
        depHandle,
        removedNamespacedValues: changedValues,
        relation: this.relation,
        remainingNamespacedValues: this.subqueryValues.get(dependencyIndex),
      });

      if (patterns.length > 0) {
        const pos = opIdx++;
        const offset = formatOffset(txOffset, pos);
        const evtMsg: EventMessage = {
          headers: {
            event: "move-out",
            patterns,
            ...(txContext.xid ? { txids: [txContext.xid] } : {}),
            lsn: txOffset.toString(10),
          },
          offset,
        };
        entries.push({
          txOffset,
          opOffset: pos,
          offset,
          key: "__event:move-out",
          operation: "event",
          message: evtMsg,
        });
      }

      // Update tracked row state and emit active_conditions updates for multi-disjunct (OR) shapes
      const allRows = this.store.getAllRowStates(this.handle);
      for (const [key, fullRow] of allRows) {
        const stillMatches = this.whereFilter
          ? this.whereFilter.evaluate(
              fullRow,
              this.relation,
              this.subqueryValues
            )
          : true;
        if (!stillMatches) {
          rowMutations.push({ kind: "delete", key });
          this.evictMoveInTrackedKey(key);
          this.onRowMembershipChange?.(key, false, this);
        } else if (this.subqueryPlan.disjuncts.length > 1) {
          const meta = computeRowSubqueryMetadata({
            plan: this.subqueryPlan,
            row: fullRow,
            relation: this.relation,
            params: this.definition.params,
            subqueryValues: this.subqueryValues,
            depHandles: this.subqueryHandles,
          });
          const pos = opIdx++;
          const offset = formatOffset(txOffset, pos);
          const updMsg: ChangeMessage = {
            key,
            value: this.projectRow(fullRow),
            headers: {
              operation: "update",
              relation: [this.relation.schema, this.relation.table],
              tags: meta.tags,
              ...(meta.activeConditions
                ? { active_conditions: meta.activeConditions }
                : {}),
              ...(txContext.xid ? { txids: [txContext.xid] } : {}),
              lsn: txOffset.toString(10),
              op_position: pos,
            },
            offset,
          };
          entries.push({
            txOffset,
            opOffset: pos,
            offset,
            key,
            operation: "update",
            message: updMsg,
          });
        }
      }
    } else {
      // Negated polarity (`NOT IN`): inner value added -> matching outer rows leave the shape with `delete`
      const allRows = this.store.getAllRowStates(this.handle);
      for (const [key, fullRow] of allRows) {
        const stillMatches = this.whereFilter
          ? this.whereFilter.evaluate(
              fullRow,
              this.relation,
              this.subqueryValues
            )
          : true;
        if (!stillMatches) {
          const pos = opIdx++;
          const offset = formatOffset(txOffset, pos);
          const delValue =
            this.definition.replica === "full"
              ? this.projectRow(fullRow)
              : this.extractKeyValues(this.relation, fullRow);
          const delMsg: ChangeMessage = {
            key,
            value: delValue,
            headers: {
              operation: "delete",
              relation: [this.relation.schema, this.relation.table],
              ...(txContext.xid ? { txids: [txContext.xid] } : {}),
              lsn: txOffset.toString(10),
              op_position: pos,
            },
            offset,
          };
          entries.push({
            txOffset,
            opOffset: pos,
            offset,
            key,
            operation: "delete",
            message: delMsg,
          });
          rowMutations.push({ kind: "delete", key });
          this.evictMoveInTrackedKey(key);
          this.onRowMembershipChange?.(key, false, this);
        }
      }
    }

    if (entries.length > 0 || rowMutations.length > 0) {
      if (entries.length > 0) {
        this.latestOffset = entries[entries.length - 1]!.offset;
      }
      this.entryCount += entries.length;
      this.store.appendBatch(
        this.handle,
        entries,
        rowMutations,
        this.latestOffset
      );
      if (entries.length > 0) {
        this.notifyChanges();
      }
      if (rowMutations.length > 0) {
        this.applyRowMutationsToSubscribers(rowMutations);
        await this.notifyProjectionSubscribers(txContext);
      }
    }
  }

  /**
   * Injects newly matching outer rows queried during a subquery `:move_in` transition.
   */
  async applySubqueryMoveIn(options: {
    dependencyIndex: number;
    updatedDependencySet: Set<string>;
    candidateRows: RowData[];
    pgSnapshot?: PgSnapshot;
    txContext: { lsn: bigint; xid: number };
  }): Promise<void> {
    if (this.invalidated || !this.initialized || !this.subqueryPlan) return;

    const {
      dependencyIndex,
      updatedDependencySet,
      candidateRows,
      pgSnapshot,
      txContext,
    } = options;

    this.subqueryValues.set(dependencyIndex, new Set(updatedDependencySet));
    if (txContext.lsn > this.globalLastSeenLsn) {
      this.globalLastSeenLsn = txContext.lsn;
    }

    const txOffset = this.nextMonotonicTxOffset(txContext.lsn);
    const entries: StoredLogEntry[] = [];
    const rowMutations: RowStateMutation[] = [];
    const movedKeys = new Set<string>();
    const snapshotMark = pgSnapshot ? randomInt(1, 0x7fffffff) : undefined;
    let opIdx = 0;

    for (const fullRow of candidateRows) {
      if (
        this.whereFilter &&
        !this.whereFilter.evaluate(fullRow, this.relation, this.subqueryValues)
      ) {
        continue;
      }

      const key = buildRowKey(this.relation, fullRow);
      movedKeys.add(key);
      const existing = this.store.getRowState(this.handle, key);

      if (existing !== null) {
        // Row was already in shape (e.g. via another OR disjunct) -> update its tags & active_conditions!
        const meta = computeRowSubqueryMetadata({
          plan: this.subqueryPlan,
          row: fullRow,
          relation: this.relation,
          params: this.definition.params,
          subqueryValues: this.subqueryValues,
          depHandles: this.subqueryHandles,
        });
        // The stored row may sit under another subquery value (it changed in Postgres
        // and this move-in query saw it before, or instead of, its own WAL update).
        // Tell the client which tags the row lost, or it keeps them and the row
        // survives the move-out of the value it now belongs to.
        const removedTags = computeRowSubqueryMetadata({
          plan: this.subqueryPlan,
          row: existing,
          relation: this.relation,
          params: this.definition.params,
          subqueryValues: this.subqueryValues,
          depHandles: this.subqueryHandles,
        }).tags.filter((t) => !meta.tags.includes(t));
        const pos = opIdx++;
        const offset = formatOffset(txOffset, pos);
        const updMsg: ChangeMessage = {
          key,
          value: this.projectRow(fullRow),
          headers: {
            operation: "update",
            relation: [this.relation.schema, this.relation.table],
            tags: meta.tags,
            ...(removedTags.length > 0 ? { removed_tags: removedTags } : {}),
            ...(meta.activeConditions
              ? { active_conditions: meta.activeConditions }
              : {}),
            ...(snapshotMark !== undefined
              ? { snapshot_mark: snapshotMark }
              : {}),
            is_move_in: true,
            lsn: txOffset.toString(10),
            op_position: pos,
          },
          offset,
        };
        entries.push({
          txOffset,
          opOffset: pos,
          offset,
          key,
          operation: "update",
          message: updMsg,
        });
        rowMutations.push({ kind: "upsert", key, row: fullRow });
        continue;
      }

      const pos = opIdx++;
      const offset = formatOffset(txOffset, pos);
      const insMsg: ChangeMessage = {
        key,
        value: this.projectRow(fullRow),
        headers: {
          operation: "insert",
          relation: [this.relation.schema, this.relation.table],
          ...(snapshotMark !== undefined ? { snapshot_mark: snapshotMark } : {}),
          is_move_in: true,
          lsn: txOffset.toString(10),
          op_position: pos,
        },
        offset,
      };
      this.attachSubqueryInsertHeaders(insMsg, fullRow);

      entries.push({
        txOffset,
        opOffset: pos,
        offset,
        key,
        operation: "insert",
        message: insMsg,
      });
      rowMutations.push({ kind: "upsert", key, row: fullRow });
      this.onRowMembershipChange?.(key, true, this);
    }

    if (pgSnapshot && movedKeys.size > 0) {
      this.activeMoveInSnapshots.push({ pgSnapshot, keys: movedKeys });
      if (this.activeMoveInSnapshots.length > 32) {
        this.activeMoveInSnapshots.shift();
      }
    }

    if (pgSnapshot && entries.length > 0) {
      const pos = opIdx++;
      const endOffset = formatOffset(txOffset, pos);
      const snapEnd: ControlMessage = {
        headers: {
          control: "snapshot-end",
          ...formatPgSnapshotWire(pgSnapshot),
          ...(snapshotMark !== undefined ? { snapshot_mark: snapshotMark } : {}),
        },
        offset: endOffset,
      };
      entries.push({
        txOffset,
        opOffset: pos,
        offset: endOffset,
        key: "__control:snapshot-end",
        operation: "control",
        message: snapEnd,
      });
    }

    if (entries.length > 0 || rowMutations.length > 0) {
      if (entries.length > 0) {
        this.latestOffset = entries[entries.length - 1]!.offset;
      }
      this.entryCount += entries.length;
      this.store.appendBatch(
        this.handle,
        entries,
        rowMutations,
        this.latestOffset
      );
      if (entries.length > 0) {
        this.notifyChanges();
      }
      if (rowMutations.length > 0) {
        this.applyRowMutationsToSubscribers(rowMutations);
        await this.notifyProjectionSubscribers(txContext);
      }
    }
  }

  private attachSubqueryInsertHeaders(msg: ChangeMessage, fullRow: RowData): void {
    if (!this.subqueryPlan) return;
    const meta = computeRowSubqueryMetadata({
      plan: this.subqueryPlan,
      row: fullRow,
      relation: this.relation,
      params: this.definition.params,
      subqueryValues: this.subqueryValues,
      depHandles: this.subqueryHandles,
    });
    if (
      meta.tags.length > 0 ||
      this.subqueryPlan.positiveSubqueryPositions.length > 0
    ) {
      msg.headers.tags = meta.tags;
    }
    if (meta.activeConditions) {
      msg.headers.active_conditions = meta.activeConditions;
    }
  }

  /**
   * Reads log entries strictly after `afterOffset`.
   * Returns `null` if the shape was invalidated (its stored log is gone) or if
   * `afterOffset` was invalidated by tombstone compaction (`must-refetch`).
   */
  readAfter(afterOffset: string, limit: number): ReadLogResult<ChangeMessage> | null {
    if (!this.initialized || this.invalidated) return null;
    if (
      afterOffset !== "-1" &&
      this.minValidOffset !== "-1" &&
      compareOffsets(afterOffset, this.minValidOffset) < 0
    ) {
      return null;
    }
    return this.store.readAfter(this.handle, afterOffset, limit);
  }

  readChunk(
    afterOffset: string,
    limit: number
  ): ReadLogResult<import("../types.ts").ShapeLogMessage> | null {
    if (!this.initialized || this.invalidated) return null;
    if (
      afterOffset !== "-1" &&
      this.minValidOffset !== "-1" &&
      compareOffsets(afterOffset, this.minValidOffset) < 0
    ) {
      return null;
    }
    return this.store.readChunk(this.handle, afterOffset, limit);
  }

  readChunkRaw(
    afterOffset: string,
    limit: number
  ): ReadRawChunkResult | null {
    if (!this.initialized || this.invalidated) return null;
    if (
      afterOffset !== "-1" &&
      this.minValidOffset !== "-1" &&
      compareOffsets(afterOffset, this.minValidOffset) < 0
    ) {
      return null;
    }
    return this.store.readChunkRaw(this.handle, afterOffset, limit);
  }

  /**
   * Projects a row using this shape's column selection.
   */
  projectExternalRow(row: RowData): RowData {
    return this.projectRow(row);
  }

  waitForChanges(
    afterOffset: string,
    timeoutMs: number,
    signal?: AbortSignal
  ): Promise<WaitResult> {
    if (this.invalidated) {
      return Promise.resolve("invalidated");
    }
    if (
      afterOffset !== "-1" &&
      compareOffsets(this.latestOffset, afterOffset) > 0
    ) {
      return Promise.resolve("changes");
    }
    if (signal?.aborted) {
      return Promise.resolve("aborted");
    }

    return new Promise<WaitResult>((resolve) => {
      let settled = false;
      const finish = (result: WaitResult) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        signal?.removeEventListener("abort", onAbort);
        this.waiters.delete(waiter);
        resolve(result);
      };

      const waiter: LiveWaiter = {
        afterOffset,
        resolve: finish,
      };

      const onAbort = () => finish("aborted");
      const timer = setTimeout(() => finish("timeout"), timeoutMs);

      signal?.addEventListener("abort", onAbort, { once: true });
      this.waiters.add(waiter);
    });
  }

  /**
   * Wakes every pending live request with `"timeout"` so it answers now with the
   * client's current offset (used to drain connections on shutdown).
   */
  releaseWaiters(): void {
    for (const w of Array.from(this.waiters)) {
      w.resolve("timeout");
    }
  }

  private isCoveredByMoveInSnapshot(key: string, xid: number): boolean {
    if (xid <= 0 || this.activeMoveInSnapshots.length === 0) return false;
    for (const entry of this.activeMoveInSnapshots) {
      if (
        entry.keys.has(key) &&
        isVisibleInSnapshot(toXid8(xid, entry.pgSnapshot.xmax), entry.pgSnapshot)
      ) {
        return true;
      }
    }
    return false;
  }

  private evictMoveInTrackedKey(key: string): void {
    if (this.activeMoveInSnapshots.length === 0) return;
    for (let i = this.activeMoveInSnapshots.length - 1; i >= 0; i--) {
      const entry = this.activeMoveInSnapshots[i]!;
      entry.keys.delete(key);
      if (entry.keys.size === 0) {
        this.activeMoveInSnapshots.splice(i, 1);
      }
    }
  }

  invalidate(replacementHandle: string | null = null): void {
    this.invalidated = true;
    this.replacementHandle = replacementHandle;
    this.activeMoveInSnapshots.length = 0;
    this.clearSubscriberPendingDeltas();
    for (const w of Array.from(this.waiters)) {
      w.resolve("invalidated");
    }
    this.waiters.clear();
  }

  compact(options?: CompactionOptions): CompactionStats {
    const stats = this.store.compact(this.handle, options);
    this.entryCount = stats.remainingEntries;
    if (options?.purgeTombstones) {
      this.minValidOffset =
        this.store.getShapeMeta(this.handle)?.minValidOffset ??
        this.minValidOffset;
    }
    return stats;
  }

  private notifyChanges(): void {
    for (const w of Array.from(this.waiters)) {
      if (
        w.afterOffset === "-1" ||
        compareOffsets(this.latestOffset, w.afterOffset) > 0
      ) {
        w.resolve("changes");
      }
    }
  }

  private projectRow(row: RowData): RowData {
    if (!this.projectedColumns) {
      return plainRow(row);
    }
    const out: RowData = {};
    for (const col of this.projectedColumns) {
      if (col in row) {
        out[col] = row[col];
      }
    }
    return out;
  }

  /**
   * Whether this shape counts copies of equal rows. A table without a key identifies a row
   * by its values, so two equal rows are one row to a client; the shape must keep it until
   * Postgres has none left (#112). Subquery shapes keep the older behaviour: their move-in
   * and move-out paths do not count copies.
   */
  private countsCopies(): boolean {
    return (
      !this.subqueryPlan &&
      this.relation !== undefined &&
      this.relation.columns.length > 0 &&
      !this.relation.columns.some((c) => c.isKey)
    );
  }

  /**
   * Applies one change to a shape on a table without a key. The row state of a key keeps
   * how many equal rows Postgres has (in the `COPIES` field, absent for one). Only the first
   * copy reaches clients as an insert, and only the last as a delete.
   */
  private applyKeylessChange(
    change: Exclude<WalChange, { kind: "truncate" }>,
    ctx: {
      lsn: bigint;
      /** Keys this commit already changed before a restart (see `alreadyApplied`). */
      replayedKeys: Set<string>;
      rel: RelationInfo;
      relTuple: [string, string];
      txIds: number[];
      txLsnStr: string;
      txOffset: bigint;
      opIdx: number;
      entries: StoredLogEntry[];
      rowMutations: RowStateMutation[];
      batchRowOverlay: Map<string, RowData | null>;
      getEffectiveRow: (key: string) => RowData | null;
    }
  ): number {
    const { rel } = ctx;
    let opIdx = ctx.opIdx;
    const matches = (row: RowData) =>
      this.whereFilter
        ? this.whereFilter.evaluate(row, rel, this.subqueryValues)
        : true;
    /**
     * A commit that only changes copy counts writes no log entry, so the shape's offset
     * does not show it was applied, and a restart can deliver it again. Each counted row
     * keeps the position of the last commit that changed it; a commit at or before that
     * position has been applied to this key already.
     */
    const alreadyApplied = (key: string): boolean => {
      if (ctx.lsn <= 0n) return false;
      if (ctx.replayedKeys.has(key)) return true;
      if (ctx.batchRowOverlay.has(key)) return false;
      const stored = this.store.getRowState(this.handle, key);
      const at = stored?.[APPLIED_AT];
      if (typeof at === "string" && BigInt(at) >= ctx.lsn) {
        ctx.replayedKeys.add(key);
        return true;
      }
      return false;
    };
    const put = (key: string, row: RowData | null) => {
      if (row && ctx.lsn > 0n) row = { ...row, [APPLIED_AT]: ctx.lsn.toString(10) };
      ctx.batchRowOverlay.set(key, row);
      ctx.rowMutations.push(
        row ? { kind: "upsert", key, row } : { kind: "delete", key }
      );
    };
    const emit = (
      key: string,
      operation: "insert" | "delete",
      value: RowData
    ) => {
      const pos = opIdx++;
      const offset = formatOffset(ctx.txOffset, pos);
      const msg: ChangeMessage = {
        key,
        value,
        headers: {
          operation,
          relation: ctx.relTuple,
          txids: ctx.txIds,
          lsn: ctx.txLsnStr,
          op_position: pos,
        },
        offset,
      };
      ctx.entries.push({
        txOffset: ctx.txOffset,
        opOffset: pos,
        offset,
        key,
        operation,
        message: msg,
      });
    };
    /** One more copy of `row` under `key`; a client hears of the first only. */
    const addCopy = (key: string, row: RowData) => {
      if (alreadyApplied(key)) return;
      const prior = ctx.getEffectiveRow(key);
      if (prior) {
        put(key, withCopies(prior, copiesOf(prior) + 1));
        return;
      }
      emit(key, "insert", this.projectRow(row));
      put(key, plainRow(row));
      this.onRowMembershipChange?.(key, true, this);
    };
    /** One copy fewer under `key`; a client hears of the last only. */
    const removeCopy = (key: string, prior: RowData) => {
      if (alreadyApplied(key)) return;
      const copies = copiesOf(prior);
      if (copies > 1) {
        put(key, withCopies(prior, copies - 1));
        return;
      }
      emit(
        key,
        "delete",
        this.definition.replica === "full"
          ? this.projectRow(prior)
          : this.extractKeyValues(rel, prior)
      );
      put(key, null);
      this.onRowMembershipChange?.(key, false, this);
    };

    if (change.kind === "insert") {
      if (matches(change.newRow)) {
        addCopy(buildRowKey(rel, change.newRow), change.newRow);
      }
      return opIdx;
    }

    const oldIdentity = change.oldRow ?? change.keyRow;
    const oldKey = oldIdentity ? buildRowKey(rel, oldIdentity) : null;
    const priorOld = oldKey ? ctx.getEffectiveRow(oldKey) : null;

    if (change.kind === "delete") {
      if (oldKey && priorOld) removeCopy(oldKey, priorOld);
      return opIdx;
    }

    // An update: one copy leaves its old values and one arrives at the new ones. Columns
    // Postgres did not resend (unchanged TOAST values) keep their old values.
    const base = plainRow(priorOld ?? change.oldRow ?? {});
    const fullNew: RowData = { ...base, ...change.newRow };
    const newKey = buildRowKey(rel, fullNew);
    if (oldKey === newKey) return opIdx;
    if (oldKey && priorOld) removeCopy(oldKey, priorOld);
    if (matches(fullNew)) addCopy(newKey, fullNew);
    return opIdx;
  }

  private extractKeyValues(rel: RelationInfo, row: RowData): RowData {
    const out: RowData = {};
    for (const col of getEffectiveKeyColumns(rel)) {
      out[col.name] = row[col.name] ?? null;
    }
    return out;
  }

  private buildUpdatePayload(
    rel: RelationInfo,
    baselineOld: RowData | null,
    fullNewRow: RowData,
    deltaNewRow: RowData
  ): {
    updatePayload: RowData;
    oldValues: RowData | null;
    hasProjectedChange: boolean;
  } {
    const keyColNames = new Set(getEffectiveKeyColumns(rel).map((c) => c.name));
    const candidateCols = this.projectedColumns
      ? Array.from(this.projectedColumns)
      : rel.columns.map((c) => c.name);

    const changedCols: string[] = [];
    const oldValues: RowData = {};

    for (const colName of candidateCols) {
      if (!(colName in deltaNewRow)) continue;
      if (baselineOld && colName in baselineOld) {
        if (baselineOld[colName] !== fullNewRow[colName]) {
          changedCols.push(colName);
          oldValues[colName] = baselineOld[colName];
        }
      } else {
        changedCols.push(colName);
      }
    }

    if (changedCols.length === 0 && baselineOld !== null) {
      return { updatePayload: {}, oldValues: null, hasProjectedChange: false };
    }

    if (this.definition.replica === "full") {
      return {
        updatePayload: this.projectRow(fullNewRow),
        oldValues,
        hasProjectedChange: true,
      };
    }

    const payload: RowData = {};
    for (const pk of keyColNames) {
      payload[pk] = fullNewRow[pk] ?? null;
    }
    for (const changed of changedCols) {
      payload[changed] = fullNewRow[changed];
    }

    return {
      updatePayload: payload,
      oldValues: null,
      hasProjectedChange: true,
    };
  }
}

/**
 * Row-state field holding how many equal rows a table without a key has under one key,
 * when more than one. Postgres identifiers cannot contain NUL, so no column has this name.
 */
const COPIES = "\u0000copies";

function copiesOf(row: RowData): number {
  const n = row[COPIES];
  return typeof n === "number" && n > 1 ? n : 1;
}

/** Row-state field: the commit position that last changed a counted row (decimal LSN). */
const APPLIED_AT = "\u0000applied_at";

/** `row` without the bookkeeping fields above. */
function plainRow(row: RowData): RowData {
  const out: RowData = { ...row };
  delete out[COPIES];
  delete out[APPLIED_AT];
  return out;
}

function withCopies(row: RowData, copies: number): RowData {
  const out: RowData = { ...row };
  if (copies > 1) out[COPIES] = copies;
  else delete out[COPIES];
  return out;
}
