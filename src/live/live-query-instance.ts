/**
 * `LiveQueryInstance`: Low-RAM Arbitrary SQL Live Query Runtime.
 *
 * Execution Modes:
 * 1. **Stateless Linear Mode (`"stateless"`)**:
 *    Single-table PK-preserving `SELECT ... FROM tbl WHERE ...` queries execute in `O(1)` V8 RAM
 *    with **0 base-table rows, 0 DBSP operator indexes, and 0 cached output maps in V8 heap**.
 * 2. **SQLite-Backed DBSP Mode (`"dbsp"`)**:
 *    Arbitrary multi-table joins, correlated subqueries, CTEs, aggregations, windows, `DISTINCT`,
 *    set operations, and `ORDER BY ... LIMIT ... OFFSET` maintain all stateful operator indexes in
 *    `SqliteIvmStateStore` (`node:sqlite` `WITHOUT ROWID` C++ B-trees), filter snapshots & WAL at
 *    the gate via `TablePushdownPredicate`, and diff outputs in `O(|Δout|)` via `ShapeLogStore`.
 *
 * Lifecycle & Persistence:
 * - Streaming batch snapshot ingestion (`2,000`-row portal batches -> `O(batchSize)` peak V8 RAM)
 * - **Zero-resnapshot instant server restarts** via persisted `SqliteIvmStateStore` B-trees & fences
 * - **Idle query hibernation** (`hibernate()` releases compiled V8 closures & SQLite scratch tables,
 *   tracking WAL dirtiness with a 1-bit flag and waking seamlessly without `409 must-refetch` storms)
 */

import {
  compareOffsets,
  formatOffset,
  LAST_SNAPSHOT_OFFSET,
  parseConcreteOffset,
  type ShapeLogOffset,
} from "../offset.ts";
import { MessageParser } from "../pg/oids.ts";
import { getOwn, hasOwn, setOwn } from "../own-keys.ts";
import { formatPgSnapshotWire, isMissingFrom } from "../pg/xid.ts";
import type {
  CompactionOptions,
  CompactionStats,
  ReadLogResult,
  ReadRawChunkResult,
  RowStateMutation,
  ShapeLogStore,
  StoredLogEntry,
  StoredShapeMeta,
} from "../storage/interface.ts";
import {
  isChangeMessage,
  type ChangeMessage,
  type CommittedTransaction,
  type ControlMessage,
  type PgSnapshot,
  type QualifiedTable,
  type RelationInfo,
  type RowData,
  type ShapeDefinition,
  type ShapeLogMessage,
  type ShapeSchema,
  type WalChange,
} from "../types.ts";
import type { WaitResult } from "../engine/waiters.ts";
import {
  chargeEvalSteps,
  DEFAULT_LIVE_EVAL_LIMITS,
  runWithEvalLimits,
  withAmbientLiveEvalLimits,
  type LiveEvalLimits,
} from "./eval-limits.ts";
import { parseLiveSelectSync, type ParsedLiveSelect } from "./pg-ast.ts";
import {
  compileTableRowGate,
  tryCompileStatelessLinearQuery,
  type CompiledRowGate,
  type StatelessLinearPlan,
  type TablePushdownPredicate,
} from "./predicate-pushdown.ts";
import {
  compileLiveSql,
  SHAPE_TEXT,
  type CompiledColumnMeta,
  type CompiledLiveSqlCircuit,
  type ExternalSharedDeltaMap,
  type LiveCircuitAccounting,
  type IncrementalChangeOp,
  type SharedRightTableDescriptor,
  type TableSchemaCatalog,
} from "./sql-compiler.ts";
import { canonicalValueKey, rowValueKey, shallowEqualRows } from "./sql-evaluator.ts";
import {
  coerceLiveValue,
  PgNumeric,
  relationNeedsWireText,
  SqlFloat,
  SqlInterval,
  SqlTimestamp,
} from "./sql-values.ts";
import {
  SqliteIvmStateStore,
  type PersistedLiveQueryIvmMeta,
  type PersistedTableFenceMeta,
} from "./sqlite-ivm-store.ts";

import {
  buildShapeSchema,
  getEffectiveKeyColumns,
  ShapeValidationError,
} from "../engine/key.ts";
import { WaiterRegistry } from "../engine/waiters.ts";
import {
  computeElectricShapeRowKey,
  computeReplicaUpdatePayload,
  formatElectricWireValue,
  formatRowForElectricWire,
  projectWireRow,
  type ShapeWireConfig,
} from "./shape-adapter.ts";

// Plain shapes already have a typed filter and wire key/projection rules.
// They need no SQL evaluator or retained SELECT tree after plan selection.
type LinearPlan = StatelessLinearPlan | {
  readonly shape: ShapeWireConfig;
  readonly planSignature?: undefined;
  readonly tableKey: string;
  readonly columns: readonly CompiledColumnMeta[];
};

// Carry the full row through the entire wake. The wire projection alone
// cannot supply omitted columns for a later partial update.
export type StatelessRehydrateOp =
  | { operation: "insert" | "update"; key: string; value: RowData; oldValue?: RowData; storedRow: RowData }
  | { operation: "state"; key: string; storedRow: RowData };

export interface TableSnapshotMeta {
  readonly relation: RelationInfo;
  readonly lsn: bigint;
  readonly pgSnapshot?: PgSnapshot;
}

/** In-memory state of a query from before a WAL apply, to put back if its store transaction rolls back. */
export interface LiveQueryRollbackPoint {
  /** Each positional diff replaces the entire rank map, so this reference is stable. */
  positions?: Map<string, number>;
  globalLastSeenLsn: bigint;
  circuit: CompiledLiveSqlCircuit | null;
  accounting?: LiveCircuitAccounting;
  /** Log positions; an apply moves them as it writes entries or compacts. */
  latestOffset: ShapeLogOffset;
  snapshotEndOffset: ShapeLogOffset;
  minValidOffset: string;
  nextAutoCompactAt: number;
}

/**
 * Per-transaction lazily coerced view of a `WalChange` shared across all subscribed
 * `LiveQueryInstance`s so `coerceBaseRow` runs at most **once** per WAL row instead of `O(Q)` times!
 */
export interface PreCoercedChangeCache {
  coercedNew?: RowData;
  coercedOld?: RowData;
  coercedKey?: RowData;
}

export function getCoercedNewRow(
  change: Extract<WalChange, { kind: "insert" | "update" }>,
  relation: RelationInfo,
  cache?: PreCoercedChangeCache
): RowData {
  if (cache) {
    if (!cache.coercedNew) {
      cache.coercedNew = coerceBaseRow(change.newRow, relation);
    }
    return cache.coercedNew;
  }
  return coerceBaseRow(change.newRow, relation);
}

export function getCoercedOldRow(
  change: Extract<WalChange, { kind: "update" | "delete" }>,
  relation: RelationInfo,
  cache?: PreCoercedChangeCache
): RowData | null {
  if (!change.oldRow) return null;
  if (cache) {
    if (!cache.coercedOld) {
      cache.coercedOld = coerceBaseRow(change.oldRow, relation);
    }
    return cache.coercedOld;
  }
  return coerceBaseRow(change.oldRow, relation);
}

export function getCoercedKeyRow(
  change: Extract<WalChange, { kind: "update" | "delete" }>,
  relation: RelationInfo,
  cache?: PreCoercedChangeCache
): RowData | null {
  if (!change.keyRow) return null;
  if (cache) {
    if (!cache.coercedKey) {
      cache.coercedKey = coerceBaseRow(change.keyRow, relation);
    }
    return cache.coercedKey;
  }
  return coerceBaseRow(change.keyRow, relation);
}

interface TableFence {
  readonly tableKey: string;
  readonly relation: RelationInfo;
  readonly snapshotLsn: bigint;
  readonly pgSnapshot?: PgSnapshot;
  readonly pkColumns: readonly string[];
  readonly rowGate: CompiledRowGate | null;
  /**
   * When `true` (single-table DBSP query over a `REPLICA IDENTITY FULL` table), compact rows
   * with no TOAST-eligible varlena values skip `ivm_base_rows` disk storage completely.
   * Keyless shapes also skip it because old tuples arrive in full and there is no PK
   * for a fallback lookup. Multi-table shapes still need rows for retractions.
   */
  readonly elideCompactBaseRows: boolean;
}

/**
 * PostgreSQL's minimum configurable `toast_tuple_target` is `128` bytes (`reloptions.c`).
 * Any row whose string / JSON / array values are all `< 96` characters is guaranteed never
 * to contain an externally TOASTed attribute (`unchangedToastColumns`) in `pgoutput`.
 */
export function rowMayContainToastedValues(coercedRow: RowData): boolean {
  for (const val of Object.values(coercedRow)) {
    if (val === null || val === undefined) continue;
    const t = typeof val;
    if (t === "number" || t === "boolean" || t === "bigint") continue;
    if (t === "string") {
      if ((val as string).length >= 96) return true;
      continue;
    }
    // float4/float8, date/timestamp and interval values have a fixed width in Postgres: they
    // are never TOASTed, whatever class holds them here.
    if (val instanceof SqlFloat || val instanceof SqlTimestamp || val instanceof SqlInterval) {
      continue;
    }
    // numeric is a varlena: only a short one is certain to arrive in every change.
    if (val instanceof PgNumeric) {
      if (val.exactDouble() !== undefined || val.toString().length < 96) continue;
      return true;
    }
    return true;
  }
  return false;
}

const statelessJsonWireDecoder = new MessageParser({
  // Only decode JSON string scalars stored in wire form; keep safe integers/strings untouched
  int2: (v) => v,
  int4: (v) => v,
  int8: (v) => v,
  float4: (v) => v,
  float8: (v) => v,
  bool: (v) => v,
});
const STREAM_FLUSH_BATCH_SIZE = 2000;
export const REWRITE_STAGING_PREFIX = "__lq_rewrite__:";
export const REWRITE_COMMIT_PREFIX = "__lq_commit__:";

function writeRebasedShapeToHandle(
  store: ShapeLogStore,
  handle: string,
  baseMeta: StoredShapeMeta,
  snapshotDataEntries: readonly StoredLogEntry[],
  snapEndEntry: StoredLogEntry,
  tailEntries: readonly StoredLogEntry[],
  currentRows: readonly RowStateMutation[]
): void {
  const newSnapshotEndOffset = snapEndEntry.offset;
  store.deleteShape(handle);
  store.initShape({
    ...baseMeta,
    handle,
    snapshotEndOffset: newSnapshotEndOffset,
    latestOffset: newSnapshotEndOffset,
  });

  let idx = 0;
  while (idx + STREAM_FLUSH_BATCH_SIZE <= snapshotDataEntries.length) {
    const slice = snapshotDataEntries.slice(
      idx,
      idx + STREAM_FLUSH_BATCH_SIZE
    );
    store.appendBatch(handle, slice, [], newSnapshotEndOffset);
    idx += STREAM_FLUSH_BATCH_SIZE;
  }

  const finalSnapBatch = snapshotDataEntries.slice(idx);
  finalSnapBatch.push(snapEndEntry);
  store.appendBatch(
    handle,
    finalSnapBatch,
    [...currentRows],
    newSnapshotEndOffset,
    {
      forceChunkCheckpoint: true,
      snapshotEndOffset: newSnapshotEndOffset,
    }
  );

  if (tailEntries.length > 0) {
    const newLatestOffset = tailEntries[tailEntries.length - 1]!.offset;
    store.appendBatch(handle, [...tailEntries], [], newLatestOffset);
  }
}

/**
 * Recovers any interrupted `rebaseSnapshotAfterPurge` 2-phase rewrites on startup:
 * - If `__lq_commit__:<handle>` is present, `__lq_rewrite__:<handle>` holds the complete, verified
 *   rebased snapshot + row states + tail deltas; replay it atomically into `<handle>` before cleanup.
 * - Any remaining `__lq_rewrite__:<handle>` without `__lq_commit__:<handle>` crashed before the
 *   target `<handle>` was modified (or after commit cleanup), so discard the staging handle safely.
 */
export function recoverInterruptedSnapshotRewrites(store: ShapeLogStore): void {
  const initialHandles = store.listHandles();
  for (const commitHandle of initialHandles) {
    if (!commitHandle.startsWith(REWRITE_COMMIT_PREFIX)) continue;
    const targetHandle = commitHandle.slice(REWRITE_COMMIT_PREFIX.length);
    const stagingHandle = REWRITE_STAGING_PREFIX + targetHandle;
    const stagingMeta = store.getShapeMeta(stagingHandle);
    if (!stagingMeta) {
      store.deleteShape(commitHandle);
      continue;
    }

    const snapEnd = stagingMeta.snapshotEndOffset ?? LAST_SNAPSHOT_OFFSET;
    const parsedSnapEnd = parseConcreteOffset(snapEnd);
    const rebaseTx = parsedSnapEnd ? parsedSnapEnd.txOffset : 0n;

    const allMsgs: ShapeLogMessage[] = [];
    let cursor = "-1";
    while (true) {
      const res = store.readChunk(stagingHandle, cursor, 100_000);
      for (const m of res.entries) allMsgs.push(m);
      if (!res.hasMore && !res.hitChunkBoundary) break;
      if (res.nextOffset === cursor) break;
      cursor = res.nextOffset;
    }

    const snapshotDataEntries: StoredLogEntry[] = [];
    const tailEntries: StoredLogEntry[] = [];
    let snapEndEntry: StoredLogEntry | null = null;
    let lastSnapOpIdx = -1;

    for (const m of allMsgs) {
      if (isChangeMessage(m)) {
        const parsed = parseConcreteOffset(m.offset);
        if (!parsed) continue;
        const rawJson = JSON.stringify(m);
        const entry: StoredLogEntry = {
          txOffset: parsed.txOffset,
          opOffset: parsed.opOffset,
          offset: m.offset,
          key: m.key,
          operation: m.headers.operation,
          message: m,
          rawJson,
          byteSize: Buffer.byteLength(rawJson, "utf8"),
        };
        if (parsed.txOffset <= rebaseTx) {
          snapshotDataEntries.push(entry);
          if (
            Number.isFinite(parsed.opOffset) &&
            parsed.opOffset > lastSnapOpIdx
          ) {
            lastSnapOpIdx = parsed.opOffset;
          }
        } else {
          tailEntries.push(entry);
        }
      } else {
        const parsedCtrl = m.offset ? parseConcreteOffset(m.offset) : null;
        const ctrlOpIdx =
          lastSnapOpIdx >= 0
            ? lastSnapOpIdx + 1
            : parsedCtrl && Number.isFinite(parsedCtrl.opOffset)
              ? parsedCtrl.opOffset
              : 0;
        const rawJson = JSON.stringify(m);
        snapEndEntry = {
          txOffset: rebaseTx,
          opOffset: ctrlOpIdx,
          offset: snapEnd,
          key: "__control:snapshot-end",
          operation: "control",
          message: m,
          rawJson,
          byteSize: Buffer.byteLength(rawJson, "utf8"),
        };
      }
    }

    if (!snapEndEntry) {
      const fallbackCtrl: ControlMessage = {
        headers: {
          control: "snapshot-end",
          xmin: "0", xmax: "0", xip_list: [],
          database_lsn: String(stagingMeta.snapshotLsn),
        },
        offset: formatOffset(rebaseTx, Math.max(0, lastSnapOpIdx)),
      };
      const rawJson = JSON.stringify(fallbackCtrl);
      snapEndEntry = {
        txOffset: rebaseTx,
        opOffset: Math.max(0, lastSnapOpIdx + 1),
        offset: snapEnd,
        key: "__control:snapshot-end",
        operation: "control",
        message: fallbackCtrl,
        rawJson,
        byteSize: Buffer.byteLength(rawJson, "utf8"),
      };
    }

    const currentRows: RowStateMutation[] = [
      ...store.getAllRowStates(stagingHandle).entries(),
    ].map(([key, row]) => ({ kind: "upsert" as const, key, row }));

    writeRebasedShapeToHandle(
      store,
      targetHandle,
      stagingMeta,
      snapshotDataEntries,
      snapEndEntry,
      tailEntries,
      currentRows
    );

    store.deleteShape(commitHandle);
    store.deleteShape(stagingHandle);
  }

  for (const h of store.listHandles()) {
    if (h.startsWith(REWRITE_STAGING_PREFIX)) {
      store.deleteShape(h);
    }
  }
}
const EMPTY_SHARED_RIGHT_TABLES: ReadonlyMap<
  string,
  SharedRightTableDescriptor
> = new Map();

export const SORT_KEY_SUFFIX = ":sort-keys-v1";

/** A query serves at least this many times as long as its snapshot took before it is started over. */
const SERVE_PER_SNAPSHOT_TIME = 20;

export class LiveQueryInstance {
  private positions?: Map<string, number>;

  private get positionalOrder(): boolean {
    return !!this.circuit?.hasOrderBy && !this.queryKey.endsWith(SORT_KEY_SUFFIX);
  }

  public readonly handle: string;
  public readonly queryKey: string;
  public readonly sql: string;
  public readonly params: readonly unknown[];
  public readonly defaultSchema: string;
  public readonly baseTables: readonly QualifiedTable[];
  public readonly chunkBytesThreshold?: number;
  public readonly maxQueryWorkBudget?: number;
  /** Time and size limits for each synchronous evaluation slice (#70). */
  public readonly evalLimits: LiveEvalLimits;
  private readonly autoCompactThreshold: number;
  private readonly autoCompactKeepTail: number;
  private nextAutoCompactAt = 0;
  /** Set by an automatic compaction that could not bring the history back to the rows (#155). */
  private historyOutgrown = false;
  private readonly createdAt = performance.now();
  /** Before this, starting over would cost Postgres more than the history costs clients. */
  private keepUntil = 0;
  public readonly shapeConfig?: ShapeWireConfig;

  private readonly store: ShapeLogStore;
  private readonly ivmStore: SqliteIvmStateStore;
  private readonly enableSharedRightJoin: boolean;
  private readonly pushdownByTable: ReadonlyMap<string, TablePushdownPredicate>;
  private parsedSelect: ParsedLiveSelect | null = null;

  private executionMode: "stateless" | "dbsp" = "dbsp";
  private statelessPlan: LinearPlan | null = null;
  private circuit: CompiledLiveSqlCircuit | null = null;
  private columns: readonly CompiledColumnMeta[] = [];
  private schema: ShapeSchema = {};
  private schemaJson = "{}";

  private readonly tableFences = new Map<string, TableFence>();

  // Streaming init scratch counters (cleared once `completeStreamingInit` finishes)
  private streamingOpIdx = 0;
  private streamingMaxSnapLsn = 0n;
  private streamingIsRehydrate = false;

  private snapshotEndOffset: ShapeLogOffset = "0_0";
  private latestOffset: ShapeLogOffset = "0_0";
  private minValidOffset = "-1";
  private globalLastSeenLsn = 0n;
  private syntheticTxCounter = 1n;
  private initialized = false;
  private invalidated = false;
  private hibernated = false;
  private dirtyWhileHibernated = false;
  private lastAccessedAtMs = Date.now();
  private readonly waiters = new WaiterRegistry();

  constructor(options: {
    handle: string;
    queryKey: string;
    sql: string;
    params: readonly unknown[];
    defaultSchema?: string;
    baseTables: readonly QualifiedTable[];
    store: ShapeLogStore;
    ivmStore: SqliteIvmStateStore;
    enableSharedRightJoin?: boolean;
    parsedSelect?: ParsedLiveSelect;
    pushdownByTable?: ReadonlyMap<string, TablePushdownPredicate>;
    chunkBytesThreshold?: number;
    autoCompactThreshold?: number;
    autoCompactKeepTail?: number;
    maxQueryWorkBudget?: number;
    shapeConfig?: ShapeWireConfig;
    evalLimits?: LiveEvalLimits;
  }) {
    this.handle = options.handle;
    this.queryKey = options.queryKey;
    this.sql = options.sql;
    this.params = options.params;
    this.defaultSchema = options.defaultSchema ?? "public";
    this.baseTables = options.baseTables;
    this.shapeConfig = options.shapeConfig;
    this.store = options.store;
    this.ivmStore = options.ivmStore;
    this.enableSharedRightJoin = Boolean(options.enableSharedRightJoin);
    this.parsedSelect = options.parsedSelect ?? null;
    this.pushdownByTable = options.pushdownByTable ?? new Map();
    this.chunkBytesThreshold = options.chunkBytesThreshold;
    this.autoCompactThreshold = Math.max(0, options.autoCompactThreshold ?? 0);
    this.autoCompactKeepTail = Math.max(
      0,
      options.autoCompactKeepTail ??
        Math.max(1, Math.floor(this.autoCompactThreshold / 5))
    );
    this.nextAutoCompactAt = this.autoCompactThreshold;
    this.maxQueryWorkBudget = options.maxQueryWorkBudget;
    this.evalLimits = options.evalLimits ?? DEFAULT_LIVE_EVAL_LIMITS;
  }

  public isInitialized(): boolean {
    return this.initialized;
  }

  public isInvalidated(): boolean {
    return this.invalidated;
  }

  /** The relation each base table was read with when its snapshot was taken. */
  public getTableRelations(): RelationInfo[] {
    return Array.from(this.tableFences.values(), (fence) => fence.relation);
  }

  /**
   * `relation` (one of this query's fences, changed in place) now lists partitions that
   * joined it empty (`SchemaWatcher`): save the fences again, at the position already
   * saved, so a restart compares the table with them included. Returns whether this query
   * reads `relation`.
   */
  public saveAdoptedPartitions(relation: RelationInfo): boolean {
    return this.saveFenceRelation(relation);
  }

  /** Holds `relation` in place of this query's own copy of the same table's. */
  public adoptRelation(tableKey: string, relation: RelationInfo): void {
    const fence = this.tableFences.get(tableKey);
    if (fence) this.tableFences.set(tableKey, { ...fence, relation });
  }

  /** `relation` (one of this query's fences) was changed in place: save it wherever it is stored. */
  public saveRelation(relation: RelationInfo): void {
    this.saveFenceRelation(relation);
    if (this.shapeConfig && this.getPrimaryRelation() === relation) {
      this.store.setShapeRelation?.(this.handle, relation);
    }
  }

  private saveFenceRelation(relation: RelationInfo): boolean {
    const keys = new Set<string>();
    for (const fence of this.tableFences.values()) {
      if (fence.relation === relation) keys.add(fence.tableKey);
    }
    if (keys.size === 0) return false;
    // Nothing saved yet: the first save writes the fences, partitions included.
    const saved = this.ivmStore.getQueryState(this.handle);
    if (saved) {
      this.ivmStore.saveQueryState({
        ...saved,
        fences: saved.fences.map((f) => (keys.has(f.tableKey) ? { ...f, relation } : f)),
      });
    }
    return true;
  }

  public isHibernated(): boolean {
    return this.hibernated;
  }

  public isDirtyWhileHibernated(): boolean {
    return this.dirtyWhileHibernated;
  }

  public getExecutionMode(): "stateless" | "dbsp" {
    return this.executionMode;
  }

  public getPrimaryRelation(): RelationInfo | undefined {
    if (this.shapeConfig) {
      return this.tableFences.get(
        `${this.shapeConfig.schema}.${this.shapeConfig.table}`
      )?.relation;
    }
    return this.tableFences.values().next().value?.relation;
  }

  public getCurrentPgSnapshot(): PgSnapshot | undefined {
    if (this.shapeConfig) {
      return this.tableFences.get(
        `${this.shapeConfig.schema}.${this.shapeConfig.table}`
      )?.pgSnapshot;
    }
    return this.tableFences.values().next().value?.pgSnapshot;
  }

  // A materialized query can include several table snapshots. Never claim
  // visibility beyond a known common fence. Older changes can safely replay.
  public querySnapshotWire() {
    const snapshot = this.tableFences.size === 1 ? this.getCurrentPgSnapshot() : undefined;
    return formatPgSnapshotWire(snapshot ?? { xmin: 0n, xmax: 0n, xipList: [] });
  }

  public getInitialSnapshotEndOffset(): ShapeLogOffset {
    return this.snapshotEndOffset;
  }

  public getShapeDefinition(): ShapeDefinition | undefined {
    return this.shapeConfig?.definition;
  }

  public shouldInvalidateOnTruncate(tx: CommittedTransaction): boolean {
    // Not loaded since the restart: its snapshot shows the truncate, or it is replayed after
    // it. Either way the difference is sent as deletes, as for any write while it was down.
    if (!this.shapeConfig || this.restoredAsleep) return false;
    for (const change of tx.changes) {
      if (change.kind !== "truncate") continue;
      for (const rel of change.relations) {
        const fence = this.tableFences.get(`${rel.schema}.${rel.table}`);
        if (fence && this.shouldApplyTxToFence(tx, fence)) {
          return true;
        }
      }
    }
    return false;
  }

  private getHeaderRelation(): [string, string] {
    return this.shapeConfig
      ? [this.shapeConfig.schema, this.shapeConfig.table]
      : [this.defaultSchema, "__live_sql__"];
  }

  private isKeylessShapeTable(rel: RelationInfo): boolean {
    return this.shapeConfig?.schema === rel.schema && this.shapeConfig.table === rel.table &&
      !rel.columns.some(c => c.isKey);
  }

  private circuitRelation(rel: RelationInfo): RelationInfo {
    if (!this.isKeylessShapeTable(rel)) return rel;
    const text = {
      name: SHAPE_TEXT, typeName: "text", dimensions: 1, typeOid: 1009,
      typeMod: -1, isKey: false, pkIndex: -1, notNull: true,
    };
    return { ...rel, columns: [...rel.columns, text] };
  }

  private circuitRow(fence: TableFence, row: RowData, raw: RowData): RowData {
    const rel = fence.relation;
    if (fence.pkColumns.length || !this.isKeylessShapeTable(rel)) return row;
    // The coerced row may be shared by other subscriptions on this WAL change.
    const text = rel.columns.map(col => {
      const v = getOwn(raw, col.name);
      return v === null || typeof v === "string" ? v : formatElectricWireValue(getOwn(row, col.name), col);
    });
    return { ...row, [SHAPE_TEXT]: text };
  }

  /**
   * Whether the rows of the shape's own table are sent from the text Postgres gave, kept beside
   * the circuit, and not from the values the circuit holds (see `relationNeedsWireText`). A
   * keyless table carries that text through the circuit instead (`SHAPE_TEXT`).
   */
  private keepsPrimaryRawWireRows(rel: RelationInfo): boolean {
    return relationNeedsWireText(rel) && !this.isKeylessShapeTable(rel);
  }

  private recordPrimaryRawWireRow(
    rel: RelationInfo,
    coercedRow: RowData,
    rawRow: RowData
  ): void {
    if (!this.shapeConfig || this.executionMode !== "dbsp") return;
    if (
      rel.schema !== this.shapeConfig.schema ||
      rel.table !== this.shapeConfig.table
    ) {
      return;
    }
    if (!this.keepsPrimaryRawWireRows(rel)) return;
    // Key by the coerced tentative wire key so lookup succeeds even when a `numeric`
    // column is part of the PK.
    const lookupKey = computeElectricShapeRowKey(
      rel,
      formatRowForElectricWire(coercedRow, rel)
    );
    this.ivmStore.putPkBaseRow(this.handle, "__shape_raw__", lookupKey, rawRow);
  }

  private deletePrimaryRawWireRow(
    rel: RelationInfo,
    coercedRow: RowData
  ): void {
    if (!this.shapeConfig || this.executionMode !== "dbsp") return;
    if (
      rel.schema !== this.shapeConfig.schema ||
      rel.table !== this.shapeConfig.table
    ) {
      return;
    }
    if (!this.keepsPrimaryRawWireRows(rel)) return;
    const lookupKey = computeElectricShapeRowKey(
      rel,
      formatRowForElectricWire(coercedRow, rel)
    );
    this.ivmStore.deletePkBaseRow(this.handle, "__shape_raw__", lookupKey);
  }

  private lookupPrimaryRawWireRow(
    primaryRel: RelationInfo,
    wireKey: string
  ): RowData | null {
    if (!this.shapeConfig || this.executionMode !== "dbsp") return null;
    if (!this.keepsPrimaryRawWireRows(primaryRel)) return null;
    return this.ivmStore.getBaseRow(this.handle, "__shape_raw__", wireKey);
  }

  /**
   * Whether an update of the shape's own table only wrote a value another way (`{"a": 1}` as
   * `{"a":1}`, `{1,2}` as `[2:3]={1,2}`). The circuit's row is then the one it had, so the
   * circuit reports no change, while the text the shape sends for the row is another.
   */
  private primaryRowRewrittenAsEqual(
    rel: RelationInfo,
    rawOld: RowData | null | undefined,
    rawNew: RowData,
    coercedOld: RowData,
    coercedNew: RowData
  ): boolean {
    if (!this.shapeConfig || !rawOld) return false;
    if (
      rel.schema !== this.shapeConfig.schema ||
      rel.table !== this.shapeConfig.table ||
      !this.keepsPrimaryRawWireRows(rel)
    ) {
      return false;
    }
    let textChanged = false;
    for (const col of rel.columns) {
      const before = rawOld[col.name];
      const after = rawNew[col.name];
      if (before === after) continue;
      if (before == null || after == null || String(before) !== String(after)) {
        textChanged = true;
        break;
      }
    }
    if (!textChanged) return false;
    for (const col of rel.columns) {
      if (rowValueKey(coercedOld[col.name]) !== rowValueKey(coercedNew[col.name])) {
        return false;
      }
    }
    return true;
  }

  /**
   * Adds an update for each row of the shape whose text was rewritten while the circuit saw no
   * change (see `primaryRowRewrittenAsEqual`), unless the circuit reports the row for another
   * reason in the same transaction or the row is not in the shape.
   */
  private withRewrittenRowUpdates(
    ops: IncrementalChangeOp[],
    rewrittenRows: readonly RowData[]
  ): IncrementalChangeOp[] {
    const primaryRel = this.shapeConfig ? this.getPrimaryRelation() : undefined;
    if (!this.shapeConfig || !primaryRel || rewrittenRows.length === 0) return ops;
    const keyOf = (row: RowData): string =>
      computeElectricShapeRowKey(
        primaryRel,
        formatRowForElectricWire(row, primaryRel, undefined, null, true)
      );
    const reported = new Set<string>();
    for (const op of ops) {
      reported.add(keyOf(op.value));
      if (op.oldValue) reported.add(keyOf(op.oldValue));
    }
    let out = ops;
    for (const coercedRow of rewrittenRows) {
      const lookupKey = computeElectricShapeRowKey(
        primaryRel,
        formatRowForElectricWire(coercedRow, primaryRel)
      );
      if (reported.has(lookupKey)) continue;
      reported.add(lookupKey);
      const raw = this.lookupPrimaryRawWireRow(primaryRel, lookupKey);
      if (!raw) continue;
      const sent = this.store.getRowState(this.handle, computeElectricShapeRowKey(primaryRel, raw));
      if (!sent) continue;
      // Only what the shape sends counts: a rewritten column outside its column list is no change.
      let visible = false;
      for (const col in sent) {
        const now = raw[col];
        if ((sent[col] ?? null) !== (now == null ? null : String(now))) {
          visible = true;
          break;
        }
      }
      if (!visible) continue;
      if (out === ops) out = [...ops];
      out.push({ operation: "update", key: lookupKey, value: coercedRow, oldValue: coercedRow });
    }
    return out;
  }

  // A transaction can touch a key repeatedly. Keep full rows in the overlay
  // and project only the initial and final values that reach the wire diff.
  private projectStatelessRow(row: RowData, fence: TableFence): RowData {
    return this.shapeConfig
      ? projectWireRow(row, fence.relation, this.shapeConfig.projectedColumns)
      : row;
  }

  // The old key is already known. A membership check needs neither a
  // second copy of the full row nor another encoding of its primary key.
  private matchesStatelessRow(
    raw: RowData, coerced: RowData, fence: TableFence, plan: LinearPlan
  ): boolean {
    return "shape" in plan
      ? (plan.shape.whereFilter?.evaluate(raw, fence.relation) ?? true)
      : !!plan.evaluateBaseRow(coerced);
  }

  private evaluateStatelessRow(
    rawRow: RowData,
    coercedRow: RowData,
    fence: TableFence,
    plan: LinearPlan
  ): { key: string; fullRow: RowData } | null {
    if ("shape" in plan) {
      if (!this.matchesStatelessRow(rawRow, coercedRow, fence, plan)) return null;
      const fullRow: RowData = { ...rawRow };
      return {
        key: computeElectricShapeRowKey(fence.relation, fullRow),
        fullRow,
      };
    }
    const evaluated = plan.evaluateBaseRow(coercedRow);
    return evaluated
      ? { key: evaluated.key, fullRow: evaluated.row }
      : null;
  }

  private computeStatelessKeyFromPartialRow(
    rawPartial: RowData,
    coercedPartial: RowData,
    fence: TableFence,
    plan: LinearPlan
  ): string | null {
    if ("shape" in plan) {
      return computeElectricShapeRowKey(fence.relation, rawPartial);
    }
    return plan.computeKeyFromPartialBaseRow(coercedPartial);
  }

  public getSharedRightTables(): ReadonlyMap<
    string,
    SharedRightTableDescriptor
  > {
    if (!this.enableSharedRightJoin || !this.circuit) {
      return EMPTY_SHARED_RIGHT_TABLES;
    }
    return this.circuit.sharedRightTables;
  }

  public refreshTableFencesMeta(
    metas: ReadonlyMap<string, TableSnapshotMeta>
  ): void {
    let maxLsn = 0n;
    for (const [tKey, m] of metas) {
      if (m.lsn > maxLsn) maxLsn = m.lsn;
      const existing = this.tableFences.get(tKey);
      if (existing) {
        this.tableFences.set(tKey, {
          ...existing,
          relation: m.relation,
          snapshotLsn: m.lsn,
          pgSnapshot: m.pgSnapshot,
        });
      }
    }
    if (maxLsn > this.streamingMaxSnapLsn) {
      this.streamingMaxSnapLsn = maxLsn;
    }
  }

  /**
   * While this query loads, its join operators read each shared table through a private
   * index holding what takes the shared copy back to the query's snapshot: the copy itself
   * serves other queries and keeps moving. Empty once the query has caught up.
   */
  private readonly rewindIndexes = new Map<string, number>();

  /** Fixes that view, after `goBack` has moved it with `moveSharedView`, and starts the operators. */
  public startOnSharedTables(goBack?: () => void): void {
    for (const { sharedHandle } of this.getSharedRightTables().values()) {
      // Operators count their indexes up from zero.
      this.rewindIndexes.set(sharedHandle, -1 - this.rewindIndexes.size);
    }
    goBack?.();
    runWithEvalLimits(this.evalLimits, () => this.circuit?.start());
  }

  /**
   * Takes shared changes into the state of a query that has not published yet: a commit that
   * the snapshot shows, but replication had not delivered when the view was fixed.
   */
  public foldSharedChanges(deltas: ExternalSharedDeltaMap): void {
    // Operators read the shared tables from before the changes they are given.
    this.moveSharedView(deltas, -1);
    withAmbientLiveEvalLimits(this.evalLimits, () =>
      this.circuit?.pushTableDeltas(new Map(), deltas)
    );
    this.moveSharedView(deltas, 1);
  }

  /** Moves this query's view of its shared tables by `deltas`, forwards or back. */
  public moveSharedView(deltas: ExternalSharedDeltaMap, sign: 1 | -1): void {
    for (const [sharedHandle, delta] of deltas) {
      const indexId = this.rewindIndexes.get(sharedHandle);
      if (indexId === undefined) continue;
      this.ivmStore.commitSharedDeltaMap(sharedHandle, delta, { handle: this.handle, indexId, sign });
    }
  }

  /**
   * Runs `replay`, which applies the commits that arrived while the query loaded. No
   * client has read their entries yet, so none may be folded away until it is done.
   */
  public catchUp(replay: () => void): void {
    if (this.autoCompactThreshold <= 0) {
      replay();
    } else {
      const due = this.nextAutoCompactAt;
      const count = this.store.getEntryCount(this.handle);
      this.nextAutoCompactAt = Infinity;
      replay();
      const now = this.store.getEntryCount(this.handle);
      this.nextAutoCompactAt = now > count ? Math.max(due, now + this.autoCompactKeepTail) : due;
    }
    this.rewindIndexes.clear();
  }

  /** Stored, but not loaded since the restart (`restoreAsleep`). */
  private restoredAsleep = false;

  public isRestoredAsleep(): boolean {
    return this.restoredAsleep;
  }

  /**
   * `publish` ends the load of a stored query, in one store transaction. If it fails nothing
   * of it is stored, and the query is asleep as before: the next wake reads its tables again.
   */
  public wakeOrStayAsleep(publish: () => void): void {
    const { hibernated, restoredAsleep } = this;
    const point = this.captureRollbackPoint();
    try {
      this.store.transaction(publish);
    } catch (err) {
      this.circuit = point.circuit;
      this.discardRolledBackApply(point);
      this.hibernated = hibernated;
      this.dirtyWhileHibernated = true;
      this.restoredAsleep = restoredAsleep;
      throw err;
    }
  }

  /** After a load that failed: asleep as before, holding nothing. */
  public releaseFailedWake(): void {
    this.circuit = null;
    this.positions = undefined;
    this.statelessPlan = null;
    this.rewindIndexes.clear();
  }

  private activeStreamCount = 0;

  public hasActiveWaiters(): boolean {
    return this.waiters.size > 0;
  }

  public hasActiveConsumers(): boolean {
    return this.waiters.size > 0 || this.activeStreamCount > 0;
  }

  public beginActiveStream(): void {
    this.activeStreamCount++;
    this.touch();
  }

  public endActiveStream(): void {
    this.activeStreamCount = Math.max(0, this.activeStreamCount - 1);
    this.touch();
  }

  public isOffsetBelowPurgedWatermark(offset: string): boolean {
    return (
      offset !== "-1" &&
      offset !== "now" &&
      this.minValidOffset !== "-1" &&
      compareOffsets(offset, this.minValidOffset) < 0
    );
  }

  /**
   * How long until this query is to be started over, `null` when it is not. It is once an
   * automatic compaction has left more history beyond three entries per
   * row than there are rows (and than `autoCompactThreshold`). Compaction folds the changes of
   * a row that is still there, but a row that left stays in the log as a delete for
   * good, so a small table that many rows pass through grows without bound (#155). The
   * manager starts such a query over under a new handle: followers get `409
   * must-refetch` and read the rows again, which is by then less than the history.
   *
   * Not before the query has served for a while compared to how long its snapshot took:
   * a busy query that reads a large table (a count, say) could outgrow its few rows
   * while the snapshot is still being taken, and would start over again and again.
   */
  public msUntilStartOver(): number | null {
    // Rows may have come back since the compaction that set the flag.
    if (!this.historyOutgrown || this.invalidated) return null;
    if (!this.outgrowsRows(this.store.getEntryCount(this.handle))) return null;
    return Math.max(0, Math.ceil(this.keepUntil - performance.now()));
  }

  /** Rows the store holds for this query, or `null` when the store keeps no count. */
  private storedRowCount(): number | null {
    return this.store.getShapeStats?.(this.handle).rowCount ?? null;
  }

  private outgrowsRows(remainingEntries: number): boolean {
    const rows = this.storedRowCount();
    // Without a row count there is nothing to compare with: keep the handle.
    if (rows === null) return false;
    // Compaction can leave a row that is still there a delete, an insert and an update.
    return (
      remainingEntries - this.autoCompactKeepTail - 3 * rows >
      Math.max(this.autoCompactThreshold, rows)
    );
  }

  public getActiveWaiterCount(): number {
    return this.waiters.size;
  }

  public getLastAccessedAtMs(): number {
    return this.lastAccessedAtMs;
  }

  /** Restored handles get a short reconnect window until their first request. */
  public awaitingReconnect = false;

  public touch(nowMs = Date.now()): void {
    this.awaitingReconnect = false;
    this.lastAccessedAtMs = nowMs;
  }

  public getSchema(): ShapeSchema {
    return this.schema;
  }

  public getSchemaJson(): string {
    return this.schemaJson;
  }

  public getLatestOffset(): ShapeLogOffset {
    return this.latestOffset;
  }

  public getSnapshotEndOffset(): ShapeLogOffset {
    return this.snapshotEndOffset;
  }

  public getMinValidOffset(): string {
    return this.minValidOffset;
  }

  public getLogEntryCount(): number {
    return this.store.getEntryCount(this.handle);
  }

  /**
   * Compacts historical `ShapeLogStore` entries for this query handle, preserving `keepTailCount`
   * recent deltas so active polling clients continue without `409` resets.
   */
  public compact(options?: CompactionOptions): CompactionStats {
    const prevTotal = this.store.getEntryCount(this.handle);
    const keepTailCount = options?.keepTailCount ?? this.autoCompactKeepTail;
    let stats = this.store.compact(this.handle, {
      keepTailCount,
      purgeTombstones: options?.purgeTombstones,
    });
    if (options?.purgeTombstones) {
      stats = this.rebaseSnapshotAfterPurge(prevTotal, stats);
    }
    if (this.autoCompactThreshold > 0) {
      this.nextAutoCompactAt = this.computeNextAutoCompactAt(
        stats.remainingEntries,
        keepTailCount
      );
    }
    return stats;
  }

  /**
   * When `compact(..., { purgeTombstones: true })` advances `minValidOffset` past the original
   * `0_inf` snapshot boundary, rebases the compacted head snapshot onto `(rebaseTx, maxOp+1 .. inf)`
   * and sets `minValidOffset` to the first rebased snapshot offset (`rebaseTx_(maxOp+1)` or `rebaseTx_inf`).
   *
   * That guarantees:
   * 1. Every historical pre-compaction offset `<= rebaseTx_maxOp` is `< minValidOffset` -> `409 must-refetch`.
   * 2. Every retained tail offset (`txOffset > rebaseTx`) is `> minValidOffset` -> uninterrupted incremental polling.
   * 3. Every fresh / refetching `offset=-1` initial sync paginates across chunk boundaries `>= minValidOffset`
   *    with zero `409` refetch loops (even under small `chunkBytesThreshold` / `defaultPageSize`).
   */
  private rebaseSnapshotAfterPurge(
    prevTotal: number,
    baseStats: CompactionStats
  ): CompactionStats {
    const meta = this.store.getShapeMeta(this.handle);
    if (!meta || meta.minValidOffset === "-1") {
      return baseStats;
    }

    const parsedMin = parseConcreteOffset(meta.minValidOffset);
    if (!parsedMin) {
      this.minValidOffset = meta.minValidOffset;
      return baseStats;
    }

    if (parsedMin.txOffset === 0n) {
      // Only initial snapshot entries (`0_0 .. 0_inf`) were in the compacted head — zero post-snapshot
      // WAL tombstones could have been purged, so keep `minValidOffset` aligned with `this.minValidOffset`.
      return baseStats;
    }

    if (!Number.isFinite(parsedMin.opOffset)) {
      // Already rebased at `<rebaseTx>_inf` with zero intervening WAL transactions in the head
      this.minValidOffset = meta.minValidOffset;
      return baseStats;
    }

    const rebaseTx = parsedMin.txOffset;
    const allMsgs: ShapeLogMessage[] = [];
    let cursor = "-1";
    while (true) {
      const res = this.store.readChunk(this.handle, cursor, 100_000);
      for (const m of res.entries) allMsgs.push(m);
      if (!res.hasMore && !res.hitChunkBoundary) break;
      if (res.nextOffset === cursor) break;
      cursor = res.nextOffset;
    }

    const headAcc = new Map<
      string,
      { value: RowData; sortKey?: string; rank?: number }
    >();
    const tailEntries: StoredLogEntry[] = [];
    let maxOpInRebaseTx = parsedMin.opOffset;

    for (const m of allMsgs) {
      if (!isChangeMessage(m)) continue;
      const parsed = m.offset ? parseConcreteOffset(m.offset) : null;
      if (!parsed || parsed.txOffset <= rebaseTx) {
        if (
          parsed &&
          parsed.txOffset === rebaseTx &&
          Number.isFinite(parsed.opOffset) &&
          parsed.opOffset > maxOpInRebaseTx
        ) {
          maxOpInRebaseTx = parsed.opOffset;
        }
        const op = m.headers.operation;
        if (op === "insert") {
          headAcc.set(m.key, {
            value: { ...m.value },
            sortKey: m.headers.sort_key,
            rank: m.headers.op_position,
          });
        } else if (op === "update") {
          const prev = headAcc.get(m.key);
          headAcc.set(m.key, {
            value: prev ? { ...prev.value, ...m.value } : { ...m.value },
            sortKey: m.headers.sort_key ?? prev?.sortKey,
            rank: m.headers.op_position ?? prev?.rank,
          });
        } else if (op === "delete") {
          headAcc.delete(m.key);
        }
      } else {
        const rawJson = JSON.stringify(m);
        tailEntries.push({
          txOffset: parsed.txOffset,
          opOffset: parsed.opOffset,
          offset: m.offset,
          key: m.key,
          operation: m.headers.operation,
          message: m,
          rawJson,
          byteSize: Buffer.byteLength(rawJson, "utf8"),
        });
      }
    }

    const baseOpStart = maxOpInRebaseTx + 1;
    const newSnapshotEndOffset = `${rebaseTx}_inf` as ShapeLogOffset;
    const newMinValidOffset: ShapeLogOffset =
      headAcc.size > 0
        ? formatOffset(rebaseTx, baseOpStart)
        : newSnapshotEndOffset;

    const currentRows: RowStateMutation[] = [
      ...this.store.getAllRowStates(this.handle).entries(),
    ].map(([key, row]) => ({ kind: "upsert" as const, key, row }));

    const snapshotDataEntries: StoredLogEntry[] = [];
    let opIdx = baseOpStart;
    for (const [rowKey, item] of headAcc) {
      const offset = formatOffset(rebaseTx, opIdx);
      const msg: ChangeMessage = {
        key: rowKey,
        value: item.value,
        headers: {
          operation: "insert",
          relation: this.getHeaderRelation(),
          // A log written before #304 can still hold positions; once a row has a sort
          // key, the position it had is stale and is dropped.
          ...(item.sortKey !== undefined
            ? { sort_key: item.sortKey }
            : item.rank !== undefined
              ? { op_position: item.rank }
              : {}),
        },
        offset,
      };
      const rawJson = JSON.stringify(msg);
      snapshotDataEntries.push({
        txOffset: rebaseTx,
        opOffset: opIdx,
        offset,
        key: rowKey,
        operation: "insert",
        message: msg,
        rawJson,
        byteSize: Buffer.byteLength(rawJson, "utf8"),
      });
      opIdx++;
    }

    const snapEndControlOffset = formatOffset(
      rebaseTx,
      headAcc.size > 0 ? opIdx - 1 : baseOpStart
    );
    const snapEndControl: ControlMessage = {
      headers: {
        control: "snapshot-end",
        ...this.querySnapshotWire(),
        database_lsn: String(this.globalLastSeenLsn),
      },
      offset: snapEndControlOffset,
    };
    const snapEndJson = JSON.stringify(snapEndControl);
    const snapEndEntry: StoredLogEntry = {
      txOffset: rebaseTx,
      opOffset: opIdx,
      offset: newSnapshotEndOffset,
      key: "__control:snapshot-end",
      operation: "control",
      message: snapEndControl,
      rawJson: snapEndJson,
      byteSize: Buffer.byteLength(snapEndJson, "utf8"),
    };

    const newLatestOffset =
      tailEntries.length > 0
        ? tailEntries[tailEntries.length - 1]!.offset
        : newSnapshotEndOffset;

    const targetMeta: StoredShapeMeta = {
      ...meta,
      snapshotEndOffset: newSnapshotEndOffset,
      latestOffset: newSnapshotEndOffset,
      minValidOffset: newMinValidOffset,
    };

    // Crash-safe 2-phase write-ahead staging:
    // 1. Write the complete rebased snapshot + row states + tail deltas into `stagingHandle` first
    //    (leaving `this.handle` 100% untouched if a crash occurs during staging).
    // 2. Write `commitHandle` marker proving `stagingHandle` is 100% durable.
    // 3. Replace `this.handle` and remove `commitHandle` -> `stagingHandle`.
    const stagingHandle = REWRITE_STAGING_PREFIX + this.handle;
    const commitHandle = REWRITE_COMMIT_PREFIX + this.handle;

    writeRebasedShapeToHandle(
      this.store,
      stagingHandle,
      targetMeta,
      snapshotDataEntries,
      snapEndEntry,
      tailEntries,
      currentRows
    );
    this.store.initShape({
      ...targetMeta,
      handle: commitHandle,
      latestOffset: newLatestOffset,
    });
    writeRebasedShapeToHandle(
      this.store,
      this.handle,
      targetMeta,
      snapshotDataEntries,
      snapEndEntry,
      tailEntries,
      currentRows
    );
    this.store.deleteShape(commitHandle);
    this.store.deleteShape(stagingHandle);

    this.snapshotEndOffset = newSnapshotEndOffset;
    this.latestOffset = newLatestOffset;
    this.minValidOffset = newMinValidOffset;

    const remainingEntries = this.store.getEntryCount(this.handle);
    return {
      removedEntries: Math.max(0, prevTotal - remainingEntries),
      remainingEntries,
    };
  }

  public getGlobalLastSeenLsn(): bigint {
    return this.globalLastSeenLsn;
  }

  /**
   * The store transaction that held this query's last WAL apply rolled back (#130), and
   * Postgres will send that commit again. SQLite put back the rows and the operator
   * state; put back what lives only in memory, so the resent commit is applied as new.
   */
  public discardRolledBackApply(point: LiveQueryRollbackPoint): void {
    this.positions = point.positions;
    this.globalLastSeenLsn = point.globalLastSeenLsn;
    // The log entries are gone: a waiter at the last stored offset must wait again, not
    // be told of changes that it can never read.
    this.latestOffset = point.latestOffset;
    this.snapshotEndOffset = point.snapshotEndOffset;
    this.minValidOffset = point.minValidOffset;
    this.nextAutoCompactAt = point.nextAutoCompactAt;
    // The compaction that measured the history was rolled back with the rest.
    this.historyOutgrown = false;
    if (this.circuit !== point.circuit) {
      // Rebuilt during the apply: no state from before to go back to.
      throw new Error("live query circuit changed in a rolled-back WAL apply");
    }
    if (this.circuit && point.accounting) {
      this.circuit.restoreAccounting(point.accounting);
    }
  }

  /** What `discardRolledBackApply` puts back; taken before a WAL apply. */
  public captureRollbackPoint(): LiveQueryRollbackPoint {
    return {
      globalLastSeenLsn: this.globalLastSeenLsn,
      circuit: this.circuit,
      accounting: this.circuit?.saveAccounting(),
      positions: this.positions,
      latestOffset: this.latestOffset,
      snapshotEndOffset: this.snapshotEndOffset,
      minValidOffset: this.minValidOffset,
      nextAutoCompactAt: this.nextAutoCompactAt,
    };
  }

  public advanceGlobalLastSeenLsn(lsn: bigint): void {
    if (lsn > this.globalLastSeenLsn) {
      this.globalLastSeenLsn = lsn;
    }
  }

  public getColumns(): readonly CompiledColumnMeta[] {
    return this.columns;
  }

  public getCurrentOrderedRows(): RowData[] {
    this.touch();
    if (this.executionMode === "stateless" && this.statelessPlan) {
      const plan = this.statelessPlan;
      const hasJsonCol = this.columns.some(
        (c) => c.typeName === "json" || c.typeName === "jsonb"
      );
      const allRows = this.store.getAllRowStates(this.handle);
      const decorated = [...allRows.values()].map((rawRow) => {
        const row = hasJsonCol
          ? (statelessJsonWireDecoder.transformRow(rawRow, this.schema) as RowData)
          : rawRow;
        return {
          tKey: "shape" in plan
            ? canonicalValueKey(plan.columns.map((c) => getOwn(row, c.name)))
            : plan.computeOutputTupleKey(row),
          row,
        };
      });
      decorated.sort((a, b) =>
        a.tKey < b.tKey ? -1 : a.tKey > b.tKey ? 1 : 0
      );
      return decorated.map((d) => d.row);
    }
    return this.circuit ? this.circuit.getOrderedRows() : [];
  }

  // ==========================================================================
  // Streaming & Batch Initialization / Rehydration
  // ==========================================================================

  /**
   * Begins a low-RAM streaming snapshot initialization (or rehydration) across
   * base tables so rows can arrive in bounded `2,000`-row portal batches without
   * materializing entire tables in V8 RAM.
   */
  public beginStreamingInit(
    tableMetas: ReadonlyMap<string, TableSnapshotMeta>,
    options?: { isRehydrate?: boolean }
  ): void {
    runWithEvalLimits(this.evalLimits, () =>
      this.beginStreamingInitGuarded(tableMetas, options)
    );
  }

  private beginStreamingInitGuarded(
    tableMetas: ReadonlyMap<string, TableSnapshotMeta>,
    options?: { isRehydrate?: boolean }
  ): void {
    const isRehydrate = Boolean(options?.isRehydrate);
    this.streamingIsRehydrate = isRehydrate;
    this.streamingOpIdx = 0;
    this.streamingMaxSnapLsn = 0n;
    this.rewindIndexes.clear();
    this.ivmStore.clearQueryOperatorScratch(this.handle);

    const catalog = this.buildCatalogAndFences(tableMetas);
    if (this.shapeConfig?.whereFilter) {
      const primaryRel = this.getPrimaryRelation();
      if (primaryRel) {
        const collationProblems =
          this.shapeConfig.whereFilter.collationProblems(primaryRel);
        if (collationProblems.length > 0) {
          throw new ShapeValidationError("where", collationProblems);
        }
        const typeProblems =
          this.shapeConfig.whereFilter.typeProblems(primaryRel);
        if (typeProblems.length > 0) {
          throw new ShapeValidationError("where", typeProblems);
        }
      }
    }
    for (const fence of this.tableFences.values()) {
      if (fence.snapshotLsn > this.streamingMaxSnapLsn) {
        this.streamingMaxSnapLsn = fence.snapshotLsn;
      }
    }

    const linearPlan = this.compileLinearPlan(catalog);
    if (linearPlan) {
      this.executionMode = "stateless";
      this.statelessPlan = linearPlan;
      this.circuit = null;
      this.columns = linearPlan.columns;
    } else {
      this.executionMode = "dbsp";
      this.statelessPlan = null;
      this.circuit = compileLiveSql({
        sql: this.sql,
        params: this.params,
        catalog,
        defaultSchema: this.defaultSchema,
        maxQueryWorkBudget: this.maxQueryWorkBudget,
        exactOutputValues: this.shapeConfig !== undefined,
        ivmState: {
          store: this.ivmStore,
          handle: this.handle,
          rehydrateExistingState: false,
          enableSharedRightJoin: this.enableSharedRightJoin,
          startLater: true,
          rewindIndexId: (sharedHandle) => this.rewindIndexes.get(sharedHandle),
          pushdowns: this.pushdownByTable,
        },
      });
      if (this.circuit.sharedRightTables.size === 0) this.circuit.start();
      this.columns = this.circuit.columns;
    }

    this.buildOutputSchema();

    if (!isRehydrate && this.executionMode === "stateless") {
      // Initialize `ShapeLogStore` metadata immediately so snapshot batches stream directly to disk!
      this.snapshotEndOffset = this.shapeConfig ? "0_0" : LAST_SNAPSHOT_OFFSET;
      this.latestOffset = this.shapeConfig ? "0_0" : LAST_SNAPSHOT_OFFSET;
      this.store.initShape({
        handle: this.handle,
        shapeKey: this.queryKey,
        definition: this.buildSyntheticShapeDefinition(),
        ...(this.shapeConfig ? { relation: this.getPrimaryRelation() } : {}),
        schema: this.schema,
        snapshotLsn: this.streamingMaxSnapLsn,
        ...(this.shapeConfig ? {} : { snapshotEndOffset: this.snapshotEndOffset }),
        chunkBytesThreshold: this.chunkBytesThreshold,
        latestOffset: this.latestOffset,
        minValidOffset: "-1",
        createdAtMs: Date.now(),
      });
    }
  }

  /**
   * Processes a single bounded batch of snapshot rows for `tableKey`.
   * Peak V8 RAM is strictly `O(rawRows.length)`.
   */
  public ingestSnapshotRowsBatch(
    tableKey: string,
    rawRows: readonly RowData[],
    seenRehydrateStatelessKeys?: Set<string>
  ): Array<StatelessRehydrateOp> {
    return runWithEvalLimits(this.evalLimits, () =>
      this.ingestSnapshotRowsBatchGuarded(tableKey, rawRows, seenRehydrateStatelessKeys)
    );
  }

  private ingestSnapshotRowsBatchGuarded(
    tableKey: string,
    rawRows: readonly RowData[],
    seenRehydrateStatelessKeys?: Set<string>
  ): Array<StatelessRehydrateOp> {
    if (rawRows.length === 0) return [];
    const fence = this.tableFences.get(tableKey);
    if (!fence) return [];

    if (this.executionMode === "stateless" && this.statelessPlan) {
      const plan = this.statelessPlan;
      if (!this.streamingIsRehydrate) {
        const entries: StoredLogEntry[] = [];
        const mutations: RowStateMutation[] = [];

        const skipCoerce = this.shapeConfig !== undefined && !fence.rowGate;
        for (const rawRow of rawRows) {
          const coerced = skipCoerce
            ? rawRow
            : coerceBaseRow(rawRow, fence.relation);
          if (fence.rowGate && !fence.rowGate(coerced)) continue;
          const evaluated = this.evaluateStatelessRow(rawRow, coerced, fence, plan);
          if (!evaluated) continue;

          const offset = formatOffset(0n, this.streamingOpIdx);
          const msg: ChangeMessage = {
            key: evaluated.key,
            value: this.projectStatelessRow(evaluated.fullRow, fence),
            headers: {
              operation: "insert",
              relation: this.getHeaderRelation(),
            },
            offset,
          };
          const rawJson = JSON.stringify(msg);
          entries.push({
            txOffset: 0n,
            opOffset: this.streamingOpIdx,
            offset,
            key: evaluated.key,
            operation: "insert",
            message: msg,
            rawJson,
            byteSize: Buffer.byteLength(rawJson, "utf8"),
          });
          mutations.push({
            kind: "upsert",
            key: evaluated.key,
            row: evaluated.fullRow,
          });
          this.streamingOpIdx++;
        }

        if (entries.length > 0) {
          this.store.appendBatch(
            this.handle,
            entries,
            mutations,
            this.shapeConfig
              ? entries[entries.length - 1]!.offset
              : LAST_SNAPSHOT_OFFSET
          );
        }
        return [];
      }

      // Stateless streaming rehydration diff against `this.store.getRowState(handle, key)`
      const rehydrateOps: Array<StatelessRehydrateOp> = [];
      for (const rawRow of rawRows) {
        const coerced = coerceBaseRow(rawRow, fence.relation);
        if (fence.rowGate && !fence.rowGate(coerced)) continue;
        const evaluated = this.evaluateStatelessRow(rawRow, coerced, fence, plan);
        if (!evaluated) continue;
        seenRehydrateStatelessKeys?.add(evaluated.key);
        const prev = this.store.getRowState(this.handle, evaluated.key);
        const prevProj = prev && this.projectStatelessRow(prev, fence);
        const value = this.projectStatelessRow(evaluated.fullRow, fence);
        const key = evaluated.key;
        const storedRow = this.shapeConfig?.projectedColumns ? evaluated.fullRow : value;
        if (!prevProj) {
          rehydrateOps.push({ operation: "insert", key, value, storedRow });
        } else if (!shallowEqualRows(prevProj, value)) {
          rehydrateOps.push({ operation: "update", key, value, oldValue: prevProj, storedRow });
        } else if (this.shapeConfig?.projectedColumns && prev && !shallowEqualRows(prev, storedRow)) {
          rehydrateOps.push({ operation: "state", key, storedRow });
        }
      }
      return rehydrateOps;
    }

    // Stateful SQLite-backed DBSP batch ingestion
    const circuit = this.circuit;
    if (!circuit) return [];
    if (this.enableSharedRightJoin && circuit.sharedRightTables.has(tableKey)) {
      // Shared right join tables are populated directly under `sharedHandle` by `LiveQueryManager`!
      return [];
    }

    this.ivmStore.runInTransaction(() => {
      const gatedBatch: Array<[RowData, number]> = [];
      for (const rawRow of rawRows) {
        const coerced = coerceBaseRow(rawRow, fence.relation);
        if (fence.rowGate && !fence.rowGate(coerced)) continue;
        const input = this.circuitRow(fence, coerced, rawRow);
        this.putOrAddBaseRow(fence, input, 1);
        this.recordPrimaryRawWireRow(fence.relation, coerced, rawRow);
        gatedBatch.push([input, 1]);
      }
      if (gatedBatch.length > 0) {
        circuit.pushTableDeltas(new Map([[tableKey, gatedBatch]]));
      }
    });
    return [];
  }

  /**
   * Finalizes streaming snapshot initialization, writing `snapshot-end` and persisting
   * IVM table fences into `SqliteIvmStateStore` for zero-resnapshot restarts.
   */
  public completeStreamingInit(): void {
    runWithEvalLimits(this.evalLimits, () => this.completeStreamingInitGuarded());
  }

  private completeStreamingInitGuarded(): void {
    const maxSnapLsn = this.streamingMaxSnapLsn;
    this.globalLastSeenLsn = maxSnapLsn;

    if (this.executionMode === "stateless") {
      const snapEndOp = Math.max(0, this.streamingOpIdx - 1);
      const snapEndOffset = formatOffset(0n, snapEndOp);
      if (this.shapeConfig) {
        const primaryPgSnap = this.getCurrentPgSnapshot();
        const finalEntries: StoredLogEntry[] = [];
        if (primaryPgSnap) {
          const snapEndControl: ControlMessage = {
            headers: {
              control: "snapshot-end",
              ...formatPgSnapshotWire(primaryPgSnap),
            },
            offset: snapEndOffset,
          };
          const snapEndJson = JSON.stringify(snapEndControl);
          finalEntries.push({
            txOffset: 0n,
            opOffset: snapEndOp,
            offset: snapEndOffset,
            key: "__control:snapshot-end",
            operation: "control",
            message: snapEndControl,
            rawJson: snapEndJson,
            byteSize: Buffer.byteLength(snapEndJson, "utf8"),
          });
        }
        const initialLatestOffset: ShapeLogOffset =
          this.streamingOpIdx > 0 || finalEntries.length > 0
            ? snapEndOffset
            : "0_0";
        this.snapshotEndOffset = initialLatestOffset;
        this.latestOffset = initialLatestOffset;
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
      } else {
        const snapEndControl: ControlMessage = {
          headers: {
            control: "snapshot-end",
            ...this.querySnapshotWire(),
            database_lsn: String(maxSnapLsn),
          },
          offset: snapEndOffset,
        };
        const snapEndJson = JSON.stringify(snapEndControl);
        this.store.appendBatch(
          this.handle,
          [
            {
              txOffset: 0n,
              opOffset: this.streamingOpIdx,
              offset: LAST_SNAPSHOT_OFFSET,
              key: "__control:snapshot-end",
              operation: "control",
              message: snapEndControl,
              rawJson: snapEndJson,
              byteSize: Buffer.byteLength(snapEndJson, "utf8"),
            },
          ],
          [],
          LAST_SNAPSHOT_OFFSET,
          {
            forceChunkCheckpoint: true,
            snapshotEndOffset: LAST_SNAPSHOT_OFFSET,
          }
        );
      }
    } else if (this.circuit) {
      const keyedMap = this.circuit.getKeyedOutput();
      this.positions = this.positionalOrder ? new Map() : undefined;

      this.snapshotEndOffset = this.shapeConfig ? "0_0" : LAST_SNAPSHOT_OFFSET;
      this.latestOffset = this.shapeConfig ? "0_0" : LAST_SNAPSHOT_OFFSET;

      this.store.initShape({
        handle: this.handle,
        shapeKey: this.queryKey,
        definition: this.buildSyntheticShapeDefinition(),
        ...(this.shapeConfig ? { relation: this.getPrimaryRelation() } : {}),
        schema: this.schema,
        snapshotLsn: maxSnapLsn,
        ...(this.shapeConfig ? {} : { snapshotEndOffset: this.snapshotEndOffset }),
        chunkBytesThreshold: this.chunkBytesThreshold,
        latestOffset: this.latestOffset,
        minValidOffset: "-1",
        createdAtMs: Date.now(),
      });

      let entries: StoredLogEntry[] = [];
      let mutations: RowStateMutation[] = [];
      let opIdx = 0;

      for (const [rawRowKey, rawRowOut] of keyedMap) {
        const rawRowVal = rawRowOut.row;
        this.positions?.set(rawRowKey, opIdx);
        const sortKey = this.positions ? undefined : rawRowOut.sortKey;
        const primaryRel = this.shapeConfig ? this.getPrimaryRelation() : undefined;
        let rowKey = rawRowKey;
        let rowVal = rawRowVal;
        if (this.shapeConfig && primaryRel) {
          const tentativeFullWire = formatRowForElectricWire(
            rawRowVal,
            primaryRel,
            undefined,
            null,
            true
          );
          const lookupKey = computeElectricShapeRowKey(primaryRel, tentativeFullWire);
          const rawOverride = this.lookupPrimaryRawWireRow(primaryRel, lookupKey);
          const fullWire = rawOverride
            ? formatRowForElectricWire(
                rawRowVal,
                primaryRel,
                undefined,
                rawOverride,
                true
              )
            : tentativeFullWire;
          rowKey = computeElectricShapeRowKey(primaryRel, fullWire);
          rowVal = projectWireRow(
            fullWire,
            primaryRel,
            this.shapeConfig.projectedColumns
          );
        }
        const offset = formatOffset(0n, opIdx);
        const msg: ChangeMessage = {
          key: rowKey,
          value: rowVal,
          headers: {
            operation: "insert",
            relation: this.getHeaderRelation(),
            ...(this.positions ? { op_position: opIdx } : {}),
            ...(sortKey !== undefined ? { sort_key: sortKey } : {}),
          },
          offset,
        };
        const rawJson = JSON.stringify(msg);
        // Serialising and storing the result runs in this same synchronous slice.
        chargeEvalSteps(32 + (rawJson.length >>> 3));
        entries.push({
          txOffset: 0n,
          opOffset: opIdx,
          offset,
          key: rowKey,
          operation: "insert",
          message: msg,
          rawJson,
          byteSize: Buffer.byteLength(rawJson, "utf8"),
        });
        mutations.push({ kind: "upsert", key: rowKey, row: rowVal });
        opIdx++;

        if (entries.length >= STREAM_FLUSH_BATCH_SIZE) {
          this.store.appendBatch(
            this.handle,
            entries,
            mutations,
            this.shapeConfig
              ? entries[entries.length - 1]!.offset
              : LAST_SNAPSHOT_OFFSET
          );
          entries = [];
          mutations = [];
        }
      }

      const snapEndOp = Math.max(0, opIdx - 1);
      const snapEndOffset = formatOffset(0n, snapEndOp);
      if (this.shapeConfig) {
        const primaryPgSnap = this.getCurrentPgSnapshot();
        if (primaryPgSnap) {
          const snapEndControl: ControlMessage = {
            headers: {
              control: "snapshot-end",
              ...formatPgSnapshotWire(primaryPgSnap),
            },
            offset: snapEndOffset,
          };
          const snapEndJson = JSON.stringify(snapEndControl);
          entries.push({
            txOffset: 0n,
            opOffset: snapEndOp,
            offset: snapEndOffset,
            key: "__control:snapshot-end",
            operation: "control",
            message: snapEndControl,
            rawJson: snapEndJson,
            byteSize: Buffer.byteLength(snapEndJson, "utf8"),
          });
        }
        const initialLatestOffset: ShapeLogOffset =
          opIdx > 0 || entries.length > 0 ? snapEndOffset : "0_0";
        this.snapshotEndOffset = initialLatestOffset;
        this.latestOffset = initialLatestOffset;
        this.store.appendBatch(
          this.handle,
          entries,
          mutations,
          initialLatestOffset,
          {
            forceChunkCheckpoint: true,
            snapshotEndOffset: initialLatestOffset,
          }
        );
      } else {
        const snapEndControl: ControlMessage = {
          headers: {
            control: "snapshot-end",
            ...this.querySnapshotWire(),
            database_lsn: String(maxSnapLsn),
          },
          offset: snapEndOffset,
        };
        const snapEndJson = JSON.stringify(snapEndControl);
        entries.push({
          txOffset: 0n,
          opOffset: opIdx,
          offset: LAST_SNAPSHOT_OFFSET,
          key: "__control:snapshot-end",
          operation: "control",
          message: snapEndControl,
          rawJson: snapEndJson,
          byteSize: Buffer.byteLength(snapEndJson, "utf8"),
        });

        this.store.appendBatch(
          this.handle,
          entries,
          mutations,
          LAST_SNAPSHOT_OFFSET,
          {
            forceChunkCheckpoint: true,
            snapshotEndOffset: LAST_SNAPSHOT_OFFSET,
          }
        );
      }
    }

    this.persistQueryMetaToIvmStore(maxSnapLsn);
    this.refreshAutoCompactBaseline(true);
    const now = performance.now();
    this.keepUntil = now + (now - this.createdAt) * SERVE_PER_SNAPSHOT_TIME;
    this.hibernated = false;
    this.dirtyWhileHibernated = false;
    this.initialized = true;
    this.touch();
  }

  /**
   * **Zero-Resnapshot Instant Restart**:
   * Reattaches directly to persisted SQLite operator B-trees (`SqliteIvmStateStore`)
   * and `SqliteShapeLogStore` without querying PostgreSQL snapshots at all!
   */
  public rehydrateFromPersistedIvmState(
    persisted: PersistedLiveQueryIvmMeta
  ): boolean {
    const meta = this.store.getShapeMeta(this.handle);
    if (!meta) return false;

    const tableMetas = new Map<string, TableSnapshotMeta>();
    for (const f of persisted.fences) {
      tableMetas.set(f.tableKey, {
        relation: f.relation,
        lsn: f.snapshotLsn,
        pgSnapshot: f.pgSnapshot,
      });
    }

    const catalog = this.buildCatalogAndFences(tableMetas);
    if (persisted.executionMode === "stateless") {
      const linearPlan = this.compileLinearPlan(catalog);
      if (!linearPlan) return false;
      // Rows stored under another version of the row keys cannot be matched by the keys this
      // build computes (a later DELETE would miss them): reconcile against a snapshot instead.
      if (persisted.planSignature !== linearPlan.planSignature) return false;
      this.executionMode = "stateless";
      this.statelessPlan = linearPlan;
      this.circuit = null;
      this.columns = linearPlan.columns;
    } else {
      this.executionMode = "dbsp";
      this.statelessPlan = null;
      const compiledCircuit = compileLiveSql({
        sql: this.sql,
        params: this.params,
        catalog,
        defaultSchema: this.defaultSchema,
        maxQueryWorkBudget: this.maxQueryWorkBudget,
        exactOutputValues: this.shapeConfig !== undefined,
        ivmState: {
          store: this.ivmStore,
          handle: this.handle,
          rehydrateExistingState: true,
          persistedPlanSignature: persisted.planSignature,
          enableSharedRightJoin: this.enableSharedRightJoin,
          pushdowns: this.pushdownByTable,
        },
      });
      // Unsigned operator state predates typed keys and must be reconciled.
      const planCompatible = persisted.planSignature ===
        this.persistedPlanSignature(compiledCircuit.planSignature);
      if (!planCompatible) {
        this.circuit = null;
        return false;
      }
      this.circuit = compiledCircuit;
      if (this.positionalOrder) {
        this.positions = new Map();
        for (const key of compiledCircuit.getKeyedOutput().keys()) this.positions.set(key, this.positions.size);
      }
      this.columns = this.circuit.columns;
    }

    this.buildOutputSchema();
    this.snapshotEndOffset = meta.snapshotEndOffset ?? LAST_SNAPSHOT_OFFSET;
    this.latestOffset = meta.latestOffset;
    this.minValidOffset = meta.minValidOffset;
    const storeLsn = this.store.getLastAppliedLsn();
    let maxLsn =
      persisted.lastAppliedLsn > meta.snapshotLsn
        ? persisted.lastAppliedLsn
        : meta.snapshotLsn;
    if (storeLsn > maxLsn) maxLsn = storeLsn;
    this.globalLastSeenLsn = maxLsn;
    this.hibernated = false;
    this.dirtyWhileHibernated = false;
    this.initialized = true;
    this.completePendingPurgeRebaseIfNeeded();
    this.refreshAutoCompactBaseline();
    this.touch();
    return true;
  }

  /**
   * Synchronously rehydrates a single-table `/v1/shape` instance directly from
   * persisted `ShapeMeta` in `ShapeLogStore` without re-snapshotting Postgres.
   */
  public rehydrateFromShapeMeta(
    meta: import("../storage/interface.ts").StoredShapeMeta
  ): boolean {
    if (!this.shapeConfig || !meta.relation) return false;
    const rel = meta.relation;
    const tKey = `${rel.schema}.${rel.table}`;
    const pkColumns = rel.columns.filter((c) => c.isKey).map((c) => c.name);
    this.tableFences.clear();
    this.tableFences.set(tKey, {
      tableKey: tKey,
      relation: rel,
      pkColumns,
      snapshotLsn: meta.snapshotLsn,
      pgSnapshot: meta.pgSnapshot,
      rowGate: null,
      elideCompactBaseRows: false,
    });
    this.executionMode = "stateless";
    this.circuit = null;
    this.columns = rel.columns.map((c) => ({
      name: c.name,
      typeName: (c.dimensions ?? 0) > 0 ? `${c.typeName}[]` : c.typeName,
    }));
    this.statelessPlan = { shape: this.shapeConfig, tableKey: tKey, columns: this.columns };
    this.buildOutputSchema();
    this.snapshotEndOffset = meta.snapshotEndOffset ?? meta.latestOffset;
    this.latestOffset = meta.latestOffset;
    this.minValidOffset = meta.minValidOffset;
    const storeLsn = this.store.getLastAppliedLsn();
    this.globalLastSeenLsn =
      storeLsn > meta.snapshotLsn ? storeLsn : meta.snapshotLsn;
    this.hibernated = false;
    this.dirtyWhileHibernated = false;
    this.initialized = true;
    this.completePendingPurgeRebaseIfNeeded();
    this.refreshAutoCompactBaseline();
    this.touch();
    return true;
  }

  /**
   * Takes up a stored query that has to be loaded again, without loading it: it is
   * registered asleep, and loads as any other wake does once replication runs.
   */
  public restoreAsleep(relations: readonly RelationInfo[]): boolean {
    const meta = this.store.getShapeMeta(this.handle);
    if (!meta) return false;
    this.buildCatalogAndFences(new Map(
      relations.map((relation) => [`${relation.schema}.${relation.table}`, { relation, lsn: 0n }])
    ));
    this.executionMode = "dbsp";
    this.snapshotEndOffset = meta.snapshotEndOffset ?? LAST_SNAPSHOT_OFFSET;
    this.latestOffset = meta.latestOffset;
    this.minValidOffset = meta.minValidOffset;
    const storeLsn = this.store.getLastAppliedLsn();
    this.globalLastSeenLsn = storeLsn > meta.snapshotLsn ? storeLsn : meta.snapshotLsn;
    this.hibernated = true;
    this.dirtyWhileHibernated = true;
    this.restoredAsleep = true;
    this.initialized = true;
    this.touch();
    return true;
  }

  /**
   * Rehydrates an existing persisted `LiveQueryInstance` (e.g. after hibernation wake
   * or snapshot-only restart without a WAL slot) by streaming fresh base-table snapshots
   * and diffing against `ShapeLogStore`'s persisted `shape_rows` without changing `handle`!
   */
  public completeStreamingRehydrate(
    statelessUpsertOps: ReadonlyArray<StatelessRehydrateOp>,
    seenStatelessKeys: ReadonlySet<string>
  ): void {
    const meta = this.store.getShapeMeta(this.handle);
    // Deleted while it loaded. Publishing would store it again.
    if (!meta) throw new Error("The stored query is gone");

    const maxSnapLsn =
      this.streamingMaxSnapLsn > meta.snapshotLsn
        ? this.streamingMaxSnapLsn
        : meta.snapshotLsn;

    this.snapshotEndOffset = meta.snapshotEndOffset ?? LAST_SNAPSHOT_OFFSET;
    this.latestOffset = meta.latestOffset;
    this.minValidOffset = meta.minValidOffset;
    this.globalLastSeenLsn = maxSnapLsn;
    this.restoredAsleep = false;

    const parsedLatest = parseConcreteOffset(this.latestOffset);
    const catchupTxOffset =
      parsedLatest && parsedLatest.txOffset >= maxSnapLsn
        ? parsedLatest.txOffset + 1n
        : maxSnapLsn > 0n
          ? maxSnapLsn
          : 1n;

    this.hibernated = false;
    this.dirtyWhileHibernated = false;
    this.initialized = true;

    if (this.executionMode === "stateless") {
      const pendingOps: Array<IncrementalChangeOp & { storedRow?: RowData }> = [];
      const silent: RowStateMutation[] = [];
      const relation = this.getPrimaryRelation();
      if (this.shapeConfig?.projectedColumns && !relation) {
        throw new Error("Cannot project snapshot changes without a primary relation");
      }
      const existingKeys = this.store.getRowKeys
        ? this.store.getRowKeys(this.handle)
        : this.store.getAllRowStates(this.handle).keys();
      for (const oldKey of existingKeys) {
        if (!seenStatelessKeys.has(oldKey)) {
          const oldVal = this.store.getRowState(this.handle, oldKey);
          if (oldVal) {
            pendingOps.push({
              operation: "delete",
              key: oldKey,
              value: this.shapeConfig && relation
                ? projectWireRow(oldVal, relation, this.shapeConfig.projectedColumns)
                : oldVal,
            });
          }
        }
      }
      for (const op of statelessUpsertOps) {
        if (op.operation === "state") {
          silent.push({ kind: "upsert", key: op.key, row: op.storedRow });
        } else {
          pendingOps.push(op);
        }
      }

      this.appendPendingChangeOps(pendingOps, catchupTxOffset, undefined, undefined, silent);
    } else {
      // Full reconciliation against `store.getAllRowStates(handle)`. The circuit was
      // rebuilt, so nothing says which rows kept their place: an ordered query sends
      // every kept row its sort key again.
      this.emitFullReconciledDiffBatch(catchupTxOffset, undefined, undefined, true);
    }

    this.persistQueryMetaToIvmStore(this.globalLastSeenLsn);
    this.completePendingPurgeRebaseIfNeeded();
    this.refreshAutoCompactBaseline();
    // Not `touch()`: nobody may have asked for it, see `awaitingReconnect`.
    this.lastAccessedAtMs = Date.now();
  }

  // ==========================================================================
  // Idle Query Hibernation & Zero-`409` Wake
  // ==========================================================================

  /**
   * Hibernates an idle query (when `waiters.size === 0`), releasing its compiled V8
   * closures/circuits AND freeing its `SqliteIvmStateStore` scratch operator B-trees
   * while preserving its `ShapeLogStore` handle, offsets, and `shape_rows`.
   */
  public hibernate(): boolean {
    if (
      !this.initialized ||
      this.invalidated ||
      this.hibernated ||
      this.waiters.size > 0
    ) {
      return false;
    }
    // Keep the live plan intact if SQLite cannot write under disk pressure.
    this.ivmStore.deleteQueryAll(this.handle);
    this.circuit = null;
    this.positions = undefined;
    this.statelessPlan = null;
    this.hibernated = true;
    this.dirtyWhileHibernated = false;
    return true;
  }

  /**
   * Fast-path wake for a hibernated `"stateless"` query whose base table received
   * zero WAL mutations while hibernated (`0` Postgres queries needed!).
   */
  public tryWakeCleanStatelessHibernation(): boolean {
    if (!this.hibernated || this.invalidated) return false;
    if (this.executionMode !== "stateless" || this.dirtyWhileHibernated) {
      return false;
    }
    if (this.tableFences.size === 0) return false;

    // A clean shape already passed the compiler's eligibility checks.
    const shape = this.shapeConfig;
    this.statelessPlan = shape
      ? { shape, tableKey: `${shape.schema}.${shape.table}`, columns: this.columns }
      : this.compileLinearPlan({
          getRelation: (schema, table) =>
            this.tableFences.get(`${schema}.${table}`)?.relation,
        });
    if (!this.statelessPlan) return false;

    this.hibernated = false;
    this.dirtyWhileHibernated = false;
    this.persistQueryMetaToIvmStore(this.globalLastSeenLsn);
    this.touch();
    return true;
  }

  // ==========================================================================
  // Real-Time PostgreSQL WAL Ingestion
  // ==========================================================================

  public applyTransaction(
    tx: CommittedTransaction,
    coercedCache?: WeakMap<WalChange, PreCoercedChangeCache>,
    externalSharedDeltas?: ExternalSharedDeltaMap
  ): void {
    if (!this.initialized || this.invalidated) return;
    withAmbientLiveEvalLimits(this.evalLimits, () =>
      this.applyTransactionScoped(tx, coercedCache, externalSharedDeltas)
    );
  }

  private applyTransactionScoped(
    tx: CommittedTransaction,
    coercedCache?: WeakMap<WalChange, PreCoercedChangeCache>,
    externalSharedDeltas?: ExternalSharedDeltaMap
  ): void {

    if (tx.lsn > this.globalLastSeenLsn) {
      this.globalLastSeenLsn = tx.lsn;
    }

    // Hibernated queries skip WAL CPU & disk I/O completely, marking a 1-bit dirty flag!
    if (this.hibernated) {
      for (const change of tx.changes) {
        if (change.kind === "truncate") {
          for (const rel of change.relations) {
            const fence = this.tableFences.get(`${rel.schema}.${rel.table}`);
            if (fence && this.shouldApplyTxToFence(tx, fence)) {
              this.dirtyWhileHibernated = true;
              return;
            }
          }
        } else {
          const rel = change.relation;
          const fence = this.tableFences.get(`${rel.schema}.${rel.table}`);
          if (fence && this.shouldApplyTxToFence(tx, fence)) {
            this.dirtyWhileHibernated = true;
            return;
          }
        }
      }
      return;
    }

    if (this.executionMode === "stateless" && this.statelessPlan) {
      this.applyStatelessLinearTransaction(tx, this.statelessPlan, coercedCache);
      return;
    }

    if (!this.circuit) return;
    const circuit = this.circuit;
    const sharedRightTables = this.enableSharedRightJoin
      ? circuit.sharedRightTables
      : EMPTY_SHARED_RIGHT_TABLES;

    let hasRelevantSharedDelta = false;
    if (externalSharedDeltas && sharedRightTables.size > 0) {
      for (const desc of sharedRightTables.values()) {
        const extMap = externalSharedDeltas.get(desc.sharedHandle);
        if (extMap && extMap.size > 0) {
          hasRelevantSharedDelta = true;
          break;
        }
      }
    }

    // Pre-gate pure JS fast check (reusing shared `coercedCache` so rows coerce once across all queries!)
    const relevantChanges: WalChange[] = [];
    for (const change of tx.changes) {
      if (change.kind === "truncate") {
        if (
          change.relations.some((rel) => {
            const tKey = `${rel.schema}.${rel.table}`;
            if (sharedRightTables.has(tKey)) return false;
            const fence = this.tableFences.get(tKey);
            return Boolean(fence && this.shouldApplyTxToFence(tx, fence));
          })
        ) {
          relevantChanges.push(change);
        }
        continue;
      }

      const rel = change.relation;
      const tKey = `${rel.schema}.${rel.table}`;
      if (sharedRightTables.has(tKey)) continue;
      const fence = this.tableFences.get(tKey);
      if (!fence || !this.shouldApplyTxToFence(tx, fence)) continue;

      const cCache = coercedCache?.get(change);
      if (fence.rowGate) {
        if (change.kind === "insert") {
          const coercedNew = getCoercedNewRow(change, fence.relation, cCache);
          if (!fence.rowGate(coercedNew)) continue;
        } else if (change.kind === "delete" && change.oldRow) {
          const coercedOld = getCoercedOldRow(change, fence.relation, cCache)!;
          if (!fence.rowGate(coercedOld)) continue;
        } else if (
          change.kind === "update" &&
          change.oldRow &&
          change.unchangedToastColumns.size === 0
        ) {
          const coercedOld = getCoercedOldRow(change, fence.relation, cCache)!;
          const coercedNew = getCoercedNewRow(change, fence.relation, cCache);
          if (!fence.rowGate(coercedOld) && !fence.rowGate(coercedNew)) {
            continue;
          }
        }
      }

      relevantChanges.push(change);
    }

    if (relevantChanges.length === 0 && !hasRelevantSharedDelta) return;

    this.ivmStore.runInTransaction(() => {
      const deltasByTable = new Map<string, Array<[RowData, number]>>();
      let activeCircuit = circuit;
      let sawFullCircuitTruncateReset = false;
      const rewrittenRows: RowData[] = [];

      for (const change of relevantChanges) {
        if (change.kind === "truncate") {
          for (const rel of change.relations) {
            const tKey = `${rel.schema}.${rel.table}`;
            if (sharedRightTables.has(tKey)) continue;
            const fence = this.tableFences.get(tKey);
            if (!fence || !this.shouldApplyTxToFence(tx, fence)) continue;
            if (fence.elideCompactBaseRows && this.baseTables.length === 1) {
              deltasByTable.delete(tKey);
              activeCircuit = this.resetSingleTableCircuitOnTruncate(fence);
              sawFullCircuitTruncateReset = true;
              continue;
            }
            const retractions = this.ivmStore.drainTableBaseRowsForTruncate(
              this.handle,
              tKey
            );
            if (retractions.length > 0) {
              const list = getOrCreateDeltaList(deltasByTable, tKey);
              for (const r of retractions) list.push(r);
            }
          }
          continue;
        }

        const rel = change.relation;
        const tKey = `${rel.schema}.${rel.table}`;
        const fence = this.tableFences.get(tKey);
        if (!fence || !this.shouldApplyTxToFence(tx, fence)) continue;
        const cCache = coercedCache?.get(change);

        if (change.kind === "insert") {
          const coercedNew = getCoercedNewRow(change, fence.relation, cCache);
          if (fence.rowGate && !fence.rowGate(coercedNew)) continue;
          const input = this.circuitRow(fence, coercedNew, change.newRow);
          this.putOrAddBaseRow(fence, input, 1);
          this.recordPrimaryRawWireRow(fence.relation, coercedNew, change.newRow);
          getOrCreateDeltaList(deltasByTable, tKey).push([input, 1]);
        } else if (change.kind === "delete") {
          const rawOld = change.oldRow ?? change.keyRow;
          if (!rawOld) continue;
          const { row: resolvedOld, wasStored } = change.oldRow
            ? {
                row: getCoercedOldRow(change, fence.relation, cCache)!,
                wasStored: false,
              }
            : this.resolveStoredOldRow(fence, rawOld, cCache);
          if (!wasStored && fence.rowGate && !fence.rowGate(resolvedOld)) {
            continue;
          }
          const input = this.circuitRow(fence, resolvedOld, rawOld);
          this.removeOrSubtractBaseRow(fence, input);
          this.deletePrimaryRawWireRow(fence.relation, resolvedOld);
          getOrCreateDeltaList(deltasByTable, tKey).push([input, -1]);
        } else if (change.kind === "update") {
          const rawOld = change.oldRow ?? change.keyRow;
          let resolvedOld: RowData | null = null;
          let oldPassedGate = false;
          // A partition planned with FULL needs the old tuple even for a move
          // out. A key alone cannot tell us which owner must retract the row.
          if (fence.rowGate && fence.relation.replicaIdentity === "f" && !change.oldRow) {
            throw new Error(`Missing old row for "${tKey}" (REPLICA IDENTITY FULL is required)`);
          }
          // The ingestor copies unchanged values from FULL tuples. Prefer
          // complete WAL images over a potentially pre-partition SQLite row.
          // The stored row can also be another one: see the note on deferrable keys in
          // `applyStatelessLinearTransaction`.
          let needsToast = change.unchangedToastColumns.size > 0;
          if (needsToast && change.oldRow) {
            needsToast = false;
            for (const col of change.unchangedToastColumns) {
              if (getOwn(change.oldRow, col) === undefined || getOwn(change.newRow, col) === undefined) {
                needsToast = true;
                break;
              }
            }
          }
          let oldWasStored = false;

          // DEFAULT omits both old tuples on same-key updates. An ungated
          // table that retains its rows can look up the previous value by PK.
          if (!rawOld && !fence.rowGate && !fence.elideCompactBaseRows && fence.pkColumns.length) {
            const old = this.resolveStoredOldRow(fence, change.newRow);
            if (old.wasStored) {
              resolvedOld = old.row;
              oldPassedGate = true;
            }
          } else if (rawOld) {
            if (change.oldRow && !needsToast) {
              resolvedOld = getCoercedOldRow(change, fence.relation, cCache)!;
              oldPassedGate = !fence.rowGate || fence.rowGate(resolvedOld);
            } else {
              const res = this.resolveStoredOldRow(fence, rawOld, cCache);
              resolvedOld = res.row;
              oldWasStored = res.wasStored;
              oldPassedGate =
                res.wasStored || !fence.rowGate || fence.rowGate(resolvedOld);
            }
          }

          let effectiveRawNew = change.newRow;
          let coercedNew: RowData;
          if (needsToast && resolvedOld) {
            const mergedRawNew: RowData = { ...change.newRow };
            for (const toastCol of change.unchangedToastColumns) {
              if (getOwn(mergedRawNew, toastCol) === undefined) {
                // Coercion turns absent values into null. Check the raw tuple
                // before evaluating the predicate, including on a move out.
                if (fence.rowGate && !oldWasStored && getOwn(rawOld!, toastCol) === undefined) {
                  throw new Error(`Missing unchanged TOAST value for "${tKey}" (REPLICA IDENTITY FULL is required)`);
                }
                // Preserve the original spelling when FULL supplies the old tuple.
                const original = rawOld && getOwn(rawOld, toastCol);
                setOwn(mergedRawNew, toastCol, original ?? getOwn(resolvedOld, toastCol));
              }
            }
            effectiveRawNew = mergedRawNew;
            coercedNew = coerceBaseRow(mergedRawNew, fence.relation);
          } else {
            coercedNew = getCoercedNewRow(change, fence.relation, cCache);
          }

          const newPassedGate = !fence.rowGate || fence.rowGate(coercedNew);

          if (!oldPassedGate && !newPassedGate) {
            continue;
          }

          if (resolvedOld && oldPassedGate) {
            this.deletePrimaryRawWireRow(fence.relation, resolvedOld);
          }
          if (newPassedGate) {
            this.recordPrimaryRawWireRow(
              fence.relation,
              coercedNew,
              effectiveRawNew
            );
          }
          if (
            resolvedOld &&
            oldPassedGate &&
            newPassedGate &&
            this.primaryRowRewrittenAsEqual(
              fence.relation,
              change.oldRow,
              effectiveRawNew,
              resolvedOld,
              coercedNew
            )
          ) {
            rewrittenRows.push(coercedNew);
          }

          const list = getOrCreateDeltaList(deltasByTable, tKey);
          if (fence.pkColumns.length > 0 && oldPassedGate && newPassedGate && resolvedOld) {
            const oldStored =
              !fence.elideCompactBaseRows || rowMayContainToastedValues(resolvedOld);
            const newNeedsStore =
              !fence.elideCompactBaseRows || rowMayContainToastedValues(coercedNew);

            if (oldStored || newNeedsStore) {
              const oldId = this.computeBaseRowIdentity(fence, resolvedOld);
              const newId = this.computeBaseRowIdentity(fence, coercedNew);
              if (oldId === newId) {
                if (newNeedsStore) {
                  this.ivmStore.putPkBaseRow(
                    this.handle,
                    fence.tableKey,
                    newId,
                    coercedNew
                  );
                } else if (oldStored) {
                  this.ivmStore.deletePkBaseRow(
                    this.handle,
                    fence.tableKey,
                    oldId
                  );
                }
              } else {
                if (oldStored) {
                  this.ivmStore.deletePkBaseRow(
                    this.handle,
                    fence.tableKey,
                    oldId
                  );
                }
                if (newNeedsStore) {
                  this.ivmStore.putPkBaseRow(
                    this.handle,
                    fence.tableKey,
                    newId,
                    coercedNew
                  );
                }
              }
            }
            list.push([resolvedOld, -1]);
            list.push([coercedNew, 1]);
          } else {
            if (oldPassedGate && resolvedOld) {
              resolvedOld = this.circuitRow(fence, resolvedOld, rawOld ?? resolvedOld);
              this.removeOrSubtractBaseRow(fence, resolvedOld);
              list.push([resolvedOld, -1]);
            }
            if (newPassedGate) {
              coercedNew = this.circuitRow(fence, coercedNew, effectiveRawNew);
              this.putOrAddBaseRow(fence, coercedNew, 1);
              list.push([coercedNew, 1]);
            }
          }
        }
      }

      if (
        deltasByTable.size === 0 &&
        !hasRelevantSharedDelta &&
        !sawFullCircuitTruncateReset
      ) {
        return;
      }

      if (deltasByTable.size > 0 || hasRelevantSharedDelta) {
        activeCircuit.pushTableDeltas(deltasByTable, externalSharedDeltas);
      }
      const txOffset = this.nextMonotonicTxOffset(tx.lsn);

      if (sawFullCircuitTruncateReset) {
        this.emitFullReconciledDiffBatch(txOffset, tx.xid, tx.lsn, true);
        return;
      }

      // Fast `O(|Δout|)` incremental output diff via point lookups on `ShapeLogStore`!
      const incrementalOps = activeCircuit.tryConsumeIncrementalOps(
        (key) => this.store.getRowState(this.handle, key) ?? undefined
      );
      if (incrementalOps !== null && (!this.positionalOrder || incrementalOps.length === 0)) {
        this.appendPendingChangeOps(
          this.withRewrittenRowUpdates(incrementalOps, rewrittenRows),
          txOffset,
          tx.xid,
          tx.lsn
        );
      } else {
        this.emitFullReconciledDiffBatch(txOffset, tx.xid, tx.lsn);
      }
    });
  }

  private applyStatelessLinearTransaction(
    tx: CommittedTransaction,
    plan: LinearPlan,
    coercedCache?: WeakMap<WalChange, PreCoercedChangeCache>
  ): void {
    const fence = this.tableFences.get(plan.tableKey);
    if (!fence || !this.shouldApplyTxToFence(tx, fence)) return;

    const txOverlay = new Map<string, {
      before: RowData | undefined;
      current: RowData | null;
      /** Other rows that hold this key for the moment; see `arriveRow`. */
      others?: RowData[];
    }>();

    const getEffectiveRow = (key: string): RowData | undefined => {
      const entry = txOverlay.get(key);
      if (entry) return entry.current ?? undefined;
      const row = this.store.getRowState(this.handle, key);
      if (row) txOverlay.set(key, { before: row, current: row });
      return row ?? undefined;
    };

    const setEffectiveRow = (key: string, current: RowData | null): void => {
      const entry = txOverlay.get(key);
      if (entry) {
        entry.current = current;
        if (current === null) entry.others = undefined;
      } else txOverlay.set(key, { before: this.store.getRowState(this.handle, key) ?? undefined, current });
    };

    // A DEFERRABLE primary key is checked at commit (or after the statement), so inside a
    // transaction two rows can hold one key: `SET id = id + 1` moves row 1 onto key 2 before
    // row 2 leaves it. Row 2 leaving must then not take row 1 with it. Such a key cannot be
    // a replica identity, so these changes always carry the complete old row, which says
    // which of the rows is meant.
    const hasPk = fence.pkColumns.length > 0;

    /** Puts a row on a key it did not hold before. */
    const arriveRow = (key: string, row: RowData): void => {
      const entry = txOverlay.get(key);
      const held = entry ? entry.current : (this.store.getRowState(this.handle, key) ?? null);
      if (entry) entry.current = row;
      else txOverlay.set(key, { before: held ?? undefined, current: row });
      if (hasPk && held) (txOverlay.get(key)!.others ??= []).push(held);
    };

    /**
     * Takes the row `oldRow` describes off a key this transaction already changed. False
     * when that row was not in the result, so the row that holds the key now is another.
     */
    const departRow = (key: string, oldRow: RowData, coercedOld: RowData): boolean => {
      const entry = txOverlay.get(key)!;
      const leaving = this.evaluateStatelessRow(oldRow, coercedOld, fence, plan);
      if (!leaving) return false;
      const others = entry.others;
      if (!others?.length) {
        if (entry.current === null) return false;
        entry.current = null;
      } else if (shallowEqualRows(entry.current!, leaving.fullRow)) {
        entry.current = others.pop()!;
      } else {
        // The row that was there first may be stored in another form, so it is the default.
        const at = others.findIndex((row) => shallowEqualRows(row, leaving.fullRow));
        others.splice(Math.max(0, at), 1);
      }
      return true;
    };

    let touchedTable = false;

    const keyChangeToByKey = new Map<string, string>();
    const keyChangeFromByKey = new Map<string, string>();

    for (const change of tx.changes) {
      if (change.kind === "truncate") {
        const matchesTable = change.relations.some(
          (r) => `${r.schema}.${r.table}` === plan.tableKey
        );
        if (!matchesTable) continue;
        touchedTable = true;
        const currentKeys = this.store.getRowKeys
          ? this.store.getRowKeys(this.handle)
          : this.store.getAllRowStates(this.handle).keys();
        for (const existingKey of currentKeys) {
          setEffectiveRow(existingKey, null);
        }
        for (const key of txOverlay.keys()) setEffectiveRow(key, null);
        continue;
      }

      const rel = change.relation;
      if (`${rel.schema}.${rel.table}` !== plan.tableKey) continue;
      touchedTable = true;
      const cCache = coercedCache?.get(change);

      const skipCoerce = this.shapeConfig !== undefined;
      if (change.kind === "insert") {
        const coercedNew = skipCoerce
          ? change.newRow
          : getCoercedNewRow(change, fence.relation, cCache);
        const evaluated = this.evaluateStatelessRow(
          change.newRow,
          coercedNew,
          fence,
          plan
        );
        if (evaluated) arriveRow(evaluated.key, evaluated.fullRow);
      } else if (change.kind === "delete") {
        const rawOld = change.oldRow ?? change.keyRow;
        if (!rawOld) continue;
        const coercedOld = skipCoerce
          ? rawOld
          : change.oldRow
            ? getCoercedOldRow(change, fence.relation, cCache)
            : getCoercedKeyRow(change, fence.relation, cCache);
        if (!coercedOld) continue;
        const oldKey = this.computeStatelessKeyFromPartialRow(
          rawOld,
          coercedOld,
          fence,
          plan
        );
        if (!oldKey) continue;
        if (change.oldRow && !txOverlay.has(oldKey)) {
          if (!this.matchesStatelessRow(change.oldRow, coercedOld, fence, plan)) {
            continue;
          }
        }
        if (hasPk && change.oldRow && txOverlay.has(oldKey)) {
          departRow(oldKey, change.oldRow, coercedOld);
        } else if (getEffectiveRow(oldKey) !== undefined) {
          setEffectiveRow(oldKey, null);
        }
      } else if (change.kind === "update") {
        // Only simple SQL projections with a complete before image. Shapes
        // retain unprojected fields to reconstruct later partial WAL updates.
        if (!("shape" in plan) && plan.inputColumns && change.oldRow &&
            !change.unchangedToastColumns.size) {
          const old = change.oldRow;
          if (plan.inputColumns.every(c => old[c] !== undefined &&
              Object.is(old[c], change.newRow[c]) && Object.hasOwn(old, c) &&
              Object.hasOwn(change.newRow, c))) continue;
        }
        let oldKey: string | null = null;
        let hasOldKey = false;
        let coercedOldRow: RowData | undefined;
        let oldMatched: boolean | undefined;
        let precomputedNewEvaluated:
          | { key: string; fullRow: RowData }
          | null
          | undefined;

        if (change.oldRow && change.unchangedToastColumns.size === 0) {
          const coercedOld = skipCoerce
            ? change.oldRow
            : getCoercedOldRow(change, fence.relation, cCache)!;
          coercedOldRow = coercedOld;
          oldKey = this.computeStatelessKeyFromPartialRow(
            change.oldRow,
            coercedOld,
            fence,
            plan
          );
          hasOldKey = true;
          if (!oldKey || !txOverlay.has(oldKey)) {
            oldMatched = this.matchesStatelessRow(
              change.oldRow,
              coercedOld,
              fence,
              plan
            );
            const coercedNew = skipCoerce
              ? change.newRow
              : getCoercedNewRow(change, fence.relation, cCache);
            precomputedNewEvaluated = this.evaluateStatelessRow(
              change.newRow,
              coercedNew,
              fence,
              plan
            );
            if (!oldMatched && !precomputedNewEvaluated) continue;
          }
        }

        if (!hasOldKey) {
          const rawOld = change.oldRow ?? change.keyRow;
          // Under REPLICA IDENTITY DEFAULT when the PK did not change, PG omits both
          // `oldRow` and `keyRow`, so the previous row's key is the same PK as `newRow`.
          const keySourceRaw = rawOld ?? change.newRow;
          const keySourceCoerced = skipCoerce
            ? keySourceRaw
            : change.oldRow
              ? getCoercedOldRow(change, fence.relation, cCache)!
              : change.keyRow
                ? getCoercedKeyRow(change, fence.relation, cCache)!
                : getCoercedNewRow(change, fence.relation, cCache);
          if (change.oldRow) coercedOldRow = keySourceCoerced;
          oldKey = this.computeStatelessKeyFromPartialRow(
            keySourceRaw,
            keySourceCoerced,
            fence,
            plan
          );
        }
        const seenInTx = oldKey !== null && txOverlay.has(oldKey);
        const prevEffective = oldKey ? getEffectiveRow(oldKey) : undefined;

        let newEvaluated: { key: string; fullRow: RowData } | null;
        if (precomputedNewEvaluated !== undefined) {
          newEvaluated = precomputedNewEvaluated;
        } else {
          let effectiveRawNew = change.newRow;
          let coercedNew: RowData;
          if (change.unchangedToastColumns.size > 0) {
            const mergedRawNew: RowData = { ...change.newRow };
            for (const toastCol of change.unchangedToastColumns) {
              if (getOwn(mergedRawNew, toastCol) === undefined) {
                const fromOld = change.oldRow ? getOwn(change.oldRow, toastCol) : undefined;
                const fromPrev = prevEffective ? getOwn(prevEffective, toastCol) : undefined;
                if (fromOld !== undefined) {
                  setOwn(mergedRawNew, toastCol, fromOld);
                } else if (fromPrev !== undefined) {
                  setOwn(mergedRawNew, toastCol, fromPrev);
                }
              }
            }
            effectiveRawNew = mergedRawNew;
            coercedNew = skipCoerce
              ? mergedRawNew
              : coerceBaseRow(mergedRawNew, fence.relation);
          } else {
            coercedNew = skipCoerce
              ? change.newRow
              : getCoercedNewRow(change, fence.relation, cCache);
          }
          newEvaluated = this.evaluateStatelessRow(
            effectiveRawNew,
            coercedNew,
            fence,
            plan
          );
        }

        const sameKey = newEvaluated?.key === oldKey;
        // With one row on the key, an update in place just replaces it. A row that did not
        // match is never the one held, also when this is the first change on its key: a
        // filtered-out row can have arrived here without a trace.
        const identify = hasPk && prevEffective !== undefined && coercedOldRow !== undefined &&
          ((seenInTx && (!sameKey || !!txOverlay.get(oldKey!)!.others?.length)) ||
            !(oldMatched ?? this.matchesStatelessRow(change.oldRow!, coercedOldRow, fence, plan)));
        if (oldKey && prevEffective !== undefined) {
          let left = true;
          if (identify) left = departRow(oldKey, change.oldRow!, coercedOldRow!);
          else if (!sameKey) setEffectiveRow(oldKey, null);
          if (left && newEvaluated && !sameKey) {
            keyChangeToByKey.set(oldKey, newEvaluated.key);
            keyChangeFromByKey.set(newEvaluated.key, oldKey);
          }
        }
        if (newEvaluated) {
          if (sameKey && !identify) setEffectiveRow(newEvaluated.key, newEvaluated.fullRow);
          else arriveRow(newEvaluated.key, newEvaluated.fullRow);
        }
      }
    }

    if (!touchedTable || txOverlay.size === 0) return;

    const ops: Array<
      IncrementalChangeOp & {
        keyChangeTo?: string;
        keyChangeFrom?: string;
        storedRow?: RowData;
      }
    > = [];
    const silentFullRowMutations: RowStateMutation[] = [];

    for (const [key, { before: beforeVal, current: finalVal }] of txOverlay) {
      if (beforeVal === undefined && finalVal !== null) {
        ops.push({
          operation: "insert",
          key,
          value: this.projectStatelessRow(finalVal, fence),
          storedRow: finalVal,
          ...(keyChangeFromByKey.has(key)
            ? { keyChangeFrom: keyChangeFromByKey.get(key) }
            : {}),
        });
      } else if (beforeVal !== undefined && finalVal === null) {
        ops.push({
          operation: "delete",
          key,
          value: this.projectStatelessRow(beforeVal, fence),
          ...(keyChangeToByKey.has(key)
            ? { keyChangeTo: keyChangeToByKey.get(key) }
            : {}),
        });
      } else if (beforeVal !== undefined && finalVal !== null) {
        const beforeProj = this.projectStatelessRow(beforeVal, fence);
        const finalProj = this.projectStatelessRow(finalVal, fence);
        if (!shallowEqualRows(beforeProj, finalProj)) {
          ops.push({
            operation: "update",
            key,
            value: finalProj,
            oldValue: beforeProj,
            storedRow: finalVal,
          });
        } else if (!shallowEqualRows(beforeVal, finalVal)) {
          // Only unprojected columns changed (e.g. a TOAST-able filter column);
          // keep `shape_rows` fresh without emitting a redundant wire update.
          silentFullRowMutations.push({ kind: "upsert", key, row: finalVal });
        }
      }
    }

    if (ops.length === 0) {
      if (silentFullRowMutations.length > 0) {
        this.store.appendBatch(this.handle, [], silentFullRowMutations, this.latestOffset);
      }
      return;
    }
    const txOffset = this.nextMonotonicTxOffset(tx.lsn);
    this.appendPendingChangeOps(ops, txOffset, tx.xid, tx.lsn, silentFullRowMutations);
  }

  public invalidate(): void {
    if (this.invalidated) return;
    this.invalidated = true;
    this.circuit = null;
    this.positions = undefined;
    this.statelessPlan = null;
    try {
      this.ivmStore.deleteQueryAll(this.handle);
    } catch {
      // Ignore secondary cleanup error
    }
    this.waiters.releaseAll("invalidated");
  }

  /**
   * Resolves every pending long-poll / SSE waiter as `"timeout"` without invalidating
   * the query, so in-flight live requests end cleanly at their current offset during
   * graceful shutdown (`drainLiveRequests()`).
   */
  public releaseWaiters(): void {
    this.waiters.releaseAll("timeout");
  }

  public readChunk(
    afterOffset: string,
    limit: number
  ): ReadLogResult<ShapeLogMessage> {
    this.touch();
    return this.store.readChunk(this.handle, afterOffset, limit);
  }

  public readChunkRaw(afterOffset: string, limit: number): ReadRawChunkResult | null {
    if (!this.initialized || this.invalidated) return null;
    if (this.isOffsetBelowPurgedWatermark(afterOffset)) return null;
    this.touch();
    // A follower reconnecting at the log tip cannot have a later row to read.
    if (afterOffset === this.latestOffset) {
      return { rawJsonItems: [], hasMore: false, nextOffset: this.latestOffset, hitChunkBoundary: false };
    }
    const chunk = this.store.readChunkRaw(this.handle, afterOffset, limit);
    // Old SQL logs stored only database_lsn. Repair the control on its way
    // out without rewriting history or claiming any transaction was visible.
    if (chunk && !this.shapeConfig && chunk.nextOffset === this.snapshotEndOffset) {
      // A snapshot forces a chunk boundary immediately after the control.
      const last = chunk.rawJsonItems.at(-1);
      const control = last && JSON.parse(last);
      if (control?.headers?.control === "snapshot-end" && control.headers.xmin === undefined) {
        Object.assign(control.headers, { xmin: "0", xmax: "0", xip_list: [] });
        return { ...chunk, rawJsonItems: chunk.rawJsonItems.with(-1, JSON.stringify(control)) };
      }
    }
    return chunk;
  }

  public readAfter(
    afterOffset: string,
    limit: number
  ): import("../storage/interface.ts").ReadLogResult<ChangeMessage> | null {
    if (!this.initialized || this.invalidated) return null;
    if (this.isOffsetBelowPurgedWatermark(afterOffset)) return null;
    this.touch();
    return this.store.readAfter(this.handle, afterOffset, limit);
  }

  public waitForChanges(
    afterOffset: string,
    timeoutMs: number,
    signal?: AbortSignal
  ): Promise<WaitResult> {
    this.touch();
    return this.waiters.waitForChanges({
      afterOffset,
      latestOffset: this.latestOffset,
      invalidated: this.invalidated,
      timeoutMs,
      signal,
      onSettle: () => this.touch(),
    });
  }

  // ==========================================================================
  // Internal Helpers
  // ==========================================================================

  private compileLinearPlan(catalog: TableSchemaCatalog): LinearPlan | null {
    // Keep the SQL compiler's eligibility checks, including PK and subquery handling.
    const plan = tryCompileStatelessLinearQuery({
      parsed: this.ensureParsedSelect(),
      params: this.params,
      catalog,
      defaultSchema: this.defaultSchema,
      filterEvaluatedByCaller: this.shapeConfig !== undefined,
    });
    if (!plan || !this.shapeConfig) return plan;
    this.parsedSelect = null;
    return { shape: this.shapeConfig, tableKey: plan.tableKey, columns: plan.columns };
  }

  private ensureParsedSelect(): ParsedLiveSelect {
    if (!this.parsedSelect) {
      this.parsedSelect = parseLiveSelectSync(this.sql, this.defaultSchema);
    }
    return this.parsedSelect;
  }

  private buildSyntheticShapeDefinition(): ShapeDefinition {
    if (this.shapeConfig?.definition) {
      return this.shapeConfig.definition;
    }
    return {
      schema: this.defaultSchema,
      table: "__live_sql__",
      where: this.sql,
      params: this.encodeParamsRecord(),
      replica: "full",
    };
  }

  private buildCatalogAndFences(
    tableMetas: ReadonlyMap<string, TableSnapshotMeta>
  ): TableSchemaCatalog {
    this.tableFences.clear();
    const relMap = new Map<string, RelationInfo>();

    for (const qt of this.baseTables) {
      const tKey = `${qt.schema}.${qt.table}`;
      const meta = tableMetas.get(tKey);
      if (!meta) {
        throw new Error(`Missing initial snapshot metadata for table "${tKey}"`);
      }
      relMap.set(tKey, this.circuitRelation(meta.relation));
      const pkColumns = meta.relation.columns
        .filter((c) => c.isKey)
        .map((c) => c.name);
      const pushdown = this.pushdownByTable.get(tKey);
      const rowGate = this.shapeConfig?.whereFilter
        ? null
        : compileTableRowGate(pushdown, meta.relation, this.params);
      this.tableFences.set(tKey, {
        tableKey: tKey,
        relation: meta.relation,
        snapshotLsn: meta.lsn,
        pgSnapshot: meta.pgSnapshot,
        pkColumns,
        rowGate,
        elideCompactBaseRows:
          this.baseTables.length === 1 &&
          meta.relation.replicaIdentity === "f",
      });
    }

    return {
      getRelation(schema: string, table: string): RelationInfo | undefined {
        return relMap.get(`${schema}.${table}`);
      },
    };
  }

  private persistQueryMetaToIvmStore(lsn: bigint): void {
    const fences: PersistedTableFenceMeta[] = [];
    for (const fence of this.tableFences.values()) {
      fences.push({
        tableKey: fence.tableKey,
        relation: fence.relation,
        snapshotLsn: fence.snapshotLsn,
        pgSnapshot: fence.pgSnapshot,
      });
    }
    this.ivmStore.saveQueryState({
      handle: this.handle,
      queryKey: this.queryKey,
      executionMode: this.executionMode,
      lastAppliedLsn: lsn,
      fences,
      ...(this.circuit
        ? { planSignature: this.persistedPlanSignature(this.circuit.planSignature) }
        : this.statelessPlan
          ? { planSignature: this.statelessPlan.planSignature }
          : {}),
    });
  }

  /**
   * The plan signature saved with the operator state. A shape whose subquery reads the
   * shape's own table gets a suffix: before issue 161 was fixed its snapshot was filtered by
   * the shape's whole WHERE, so the saved state of such a shape holds too few rows. The new
   * suffix makes a restart rebuild it from a fresh snapshot (and send the corrections) instead
   * of keeping that state.
   */
  private persistedPlanSignature(planSignature: string): string {
    if (!this.shapeConfig) return planSignature;
    let signature = planSignature;
    if (
      this.baseTables.length === 1 &&
      this.ensureParsedSelect().physicalRangeVars.length > 1
    ) {
      signature += ";shape-self-subquery-snapshot:2";
    }
    // Before issue 318 was fixed, a shape on a table without a primary key stored rows under
    // keys printed from Postgres's text, while deletes named them by the engine's print.
    // The suffix makes a restart rebuild such a shape and send the corrections.
    const primary = this.getPrimaryRelation();
    if (primary && this.isKeylessShapeTable(primary)) {
      signature += ";shape-keyless-keys:5";
    }
    return signature;
  }

  private computeBaseRowIdentity(fence: TableFence, row: RowData): string {
    if (fence.pkColumns.length > 0) {
      let k = "PK";
      for (const pk of fence.pkColumns) {
        k += `|${canonicalValueKey(getOwn(row, pk))}`;
      }
      return k;
    }
    if (row[SHAPE_TEXT]) return canonicalValueKey(row[SHAPE_TEXT]);
    let k = "FULL";
    for (const col of fence.relation.columns) {
      k += `|${canonicalValueKey(getOwn(row, col.name))}`;
    }
    return k;
  }

  private resetSingleTableCircuitOnTruncate(
    fence: TableFence
  ): CompiledLiveSqlCircuit {
    const rel = fence.relation;
    const catalog: TableSchemaCatalog = {
      getRelation(schema, table) {
        return `${schema}.${table}` === fence.tableKey ? rel : undefined;
      },
    };
    this.ivmStore.clearQueryOperatorScratch(this.handle);
    const freshCircuit = compileLiveSql({
      sql: this.sql,
      params: this.params,
      catalog,
      defaultSchema: this.defaultSchema,
      maxQueryWorkBudget: this.maxQueryWorkBudget,
      exactOutputValues: this.shapeConfig !== undefined,
      ivmState: {
        store: this.ivmStore,
        handle: this.handle,
        rehydrateExistingState: false,
        enableSharedRightJoin: this.enableSharedRightJoin,
        pushdowns: this.pushdownByTable,
      },
    });
    this.circuit = freshCircuit;
    return freshCircuit;
  }

  private computeNextAutoCompactAt(
    retainedEntries: number,
    keepTailCount = this.autoCompactKeepTail
  ): number {
    // Geometric (2x) hysteresis relative to `retainedEntries` guarantees `O(1)` amortized
    // compaction cost per write even on high-cardinality snapshots/queries (never re-scanning
    // a 100k-row retained head after only 2.5k new deltas).
    const step = Math.max(
      keepTailCount,
      Math.floor(this.autoCompactThreshold / 2),
      this.shapeConfig ? Math.floor(retainedEntries / 2) : retainedEntries,
      1
    );
    return Math.max(this.autoCompactThreshold, retainedEntries + step);
  }

  private completePendingPurgeRebaseIfNeeded(): void {
    if (this.minValidOffset === "-1") return;
    const parsedMin = parseConcreteOffset(this.minValidOffset);
    if (
      parsedMin &&
      parsedMin.txOffset > 0n &&
      Number.isFinite(parsedMin.opOffset) &&
      compareOffsets(this.snapshotEndOffset, this.minValidOffset) < 0
    ) {
      const count = this.store.getEntryCount(this.handle);
      this.rebaseSnapshotAfterPurge(count, {
        removedEntries: 0,
        remainingEntries: count,
      });
    }
  }

  /**
   * Sets when the next automatic compaction runs. A fresh snapshot counts its entries: one
   * per row, nothing to fold. A restored or woken query counts its rows instead, so that a
   * log holding far more than its rows (written before #155 was fixed, or while the query
   * slept) is compacted, and measured, at its next write rather than after it doubled.
   */
  private refreshAutoCompactBaseline(freshSnapshot = false): void {
    if (this.autoCompactThreshold <= 0) return;
    const count = this.store.getEntryCount(this.handle);
    const rows = freshSnapshot ? null : this.storedRowCount();
    this.nextAutoCompactAt = this.computeNextAutoCompactAt(
      rows === null ? count : Math.min(count, rows)
    );
  }

  private putOrAddBaseRow(
    fence: TableFence,
    coercedRow: RowData,
    delta: number
  ): void {
    if (
      fence.elideCompactBaseRows &&
      (coercedRow[SHAPE_TEXT] || !rowMayContainToastedValues(coercedRow))
    ) {
      return;
    }
    const id = this.computeBaseRowIdentity(fence, coercedRow);
    if (fence.pkColumns.length > 0 && delta === 1) {
      this.ivmStore.putPkBaseRow(this.handle, fence.tableKey, id, coercedRow);
      return;
    }
    this.ivmStore.addBaseRowDelta(
      this.handle,
      fence.tableKey,
      id,
      coercedRow,
      delta
    );
  }

  private removeOrSubtractBaseRow(
    fence: TableFence,
    coercedRow: RowData
  ): void {
    if (
      fence.elideCompactBaseRows &&
      (coercedRow[SHAPE_TEXT] || !rowMayContainToastedValues(coercedRow))
    ) {
      return;
    }
    const id = this.computeBaseRowIdentity(fence, coercedRow);
    if (fence.pkColumns.length > 0) {
      this.ivmStore.deletePkBaseRow(this.handle, fence.tableKey, id);
      return;
    }
    this.ivmStore.addBaseRowDelta(
      this.handle,
      fence.tableKey,
      id,
      coercedRow,
      -1
    );
  }

  private resolveStoredOldRow(
    fence: TableFence,
    rawOld: RowData,
    cache?: PreCoercedChangeCache
  ): { row: RowData; wasStored: boolean } {
    const coercedPartial =
      cache?.coercedOld ??
      cache?.coercedKey ??
      coerceBaseRow(rawOld, fence.relation);
    if (fence.pkColumns.length > 0) {
      const id = this.computeBaseRowIdentity(fence, coercedPartial);
      const stored = this.ivmStore.getBaseRow(this.handle, fence.tableKey, id);
      if (stored) {
        return { row: stored, wasStored: true };
      }
    }
    return { row: coercedPartial, wasStored: false };
  }

  private shouldApplyTxToFence(tx: CommittedTransaction, fence: TableFence): boolean {
    return isMissingFrom(tx, { lsn: fence.snapshotLsn, pgSnapshot: fence.pgSnapshot });
  }

  private buildOutputSchema(): void {
    if (this.shapeConfig) {
      const primaryRel = this.getPrimaryRelation();
      if (primaryRel) {
        this.schema = buildShapeSchema(
          primaryRel,
          this.shapeConfig.projectedColumns
            ? new Set(this.shapeConfig.projectedColumns)
            : null
        );
        this.schemaJson = JSON.stringify(this.schema);
        return;
      }
    }
    const schema: ShapeSchema = {};
    for (const col of this.columns) {
      const rawType = col.typeName || "text";
      if (rawType.endsWith("[]")) {
        setOwn(schema, col.name, { type: rawType.slice(0, -2) || "text", dims: 1 });
      } else {
        setOwn(schema, col.name, { type: rawType });
      }
    }
    this.schema = schema;
    this.schemaJson = JSON.stringify(schema);
  }

  private encodeParamsRecord(): Record<string, unknown> | undefined {
    if (!this.params || this.params.length === 0) return undefined;
    const out: Record<string, unknown> = {};
    this.params.forEach((v, idx) => {
      out[String(idx + 1)] = typeof v === "bigint" ? v.toString(10) : v;
    });
    return out;
  }

  private nextMonotonicTxOffset(lsn: bigint): bigint {
    const parsedLatest = parseConcreteOffset(this.latestOffset);
    let txOffset = lsn > 0n ? lsn : this.syntheticTxCounter++;
    if (parsedLatest && txOffset <= parsedLatest.txOffset) {
      txOffset = parsedLatest.txOffset + 1n;
    }
    return txOffset;
  }

  /**
   * Compares the whole result with the stored rows. `O(rows)`: for a rebuilt circuit and
   * for the steps whose incremental diff the circuit refused, not for every change.
   *
   * With a top-level `ORDER BY`, a kept row is sent again when its sort key may have
   * changed, also when its columns did not: when `resendSortKeys` is set (the circuit
   * was rebuilt, nothing is known about the rows' earlier places), or when the row's
   * tuple entered the result in this step (`KeyedOutputRow.entered`).
   */
  private emitFullReconciledDiffBatch(
    txOffset: bigint,
    xid?: number,
    lsn?: bigint,
    resendSortKeys = false
  ): void {
    if (!this.circuit) return;
    const nextRows = this.circuit.getKeyedOutput();
    const positions = this.positionalOrder ? new Map<string, number>() : undefined;
    const prevRows = this.store.getAllRowStates(this.handle);

    const pendingOps: Array<{
      operation: "insert" | "update" | "delete";
      key: string;
      value: RowData;
      oldValue?: RowData;
      sortKey?: string;
      position?: number;
    }> = [];

    for (const [oldKey, oldVal] of prevRows) {
      if (!nextRows.has(oldKey)) {
        pendingOps.push({
          operation: "delete",
          key: oldKey,
          value: oldVal,
        });
      }
    }

    for (const [newKey, next] of nextRows) {
      const newVal = next.row;
      const position = positions?.size;
      if (positions) positions.set(newKey, positions.size);
      const sortKey = positions ? undefined : next.sortKey;
      const oldVal = prevRows.get(newKey);
      if (oldVal === undefined) {
        pendingOps.push({
          operation: "insert",
          key: newKey,
          value: newVal,
          position,
          sortKey,
        });
      } else {
        const mayHaveMoved =
          position !== undefined
            ? this.positions?.get(newKey) !== position
            : sortKey !== undefined && (resendSortKeys || next.entered === true);
        if (mayHaveMoved || !shallowEqualRows(oldVal, newVal)) {
          pendingOps.push({
            operation: "update",
            key: newKey,
            value: newVal,
            oldValue: oldVal,
            position,
            sortKey,
          });
        }
      }
    }

    this.appendPendingChangeOps(pendingOps, txOffset, xid, lsn);
    this.positions = positions;
  }

  private appendPendingChangeOps(
    pendingOps: ReadonlyArray<{
      operation: "insert" | "update" | "delete";
      key: string;
      value: RowData;
      oldValue?: RowData;
      sortKey?: string;
      position?: number;
      keyChangeTo?: string;
      keyChangeFrom?: string;
      storedRow?: RowData;
    }>,
    txOffset: bigint,
    xid?: number,
    lsn?: bigint,
    silent?: RowStateMutation[]
  ): void {
    if (pendingOps.length === 0) {
      if (silent?.length) this.store.appendBatch(this.handle, [], silent, this.latestOffset);
      return;
    }

    const entries: StoredLogEntry[] = [];
    const mutations: RowStateMutation[] = [];
    let lastOffset = this.latestOffset;

    const primaryRel = this.shapeConfig ? this.getPrimaryRelation() : undefined;
    const headerRelation = this.getHeaderRelation();

    // In DBSP mode for `/v1/shape`, coalesce same-PK `delete` + `insert` pairs
    // within a single transaction into an in-place `update` (matching Electric v1).
    let effectiveOps = pendingOps;
    if (
      this.shapeConfig &&
      primaryRel &&
      this.executionMode === "dbsp" &&
      pendingOps.length > 1
    ) {
      const byWireKey = new Map<
        string,
        { index: number; op: (typeof pendingOps)[number] }
      >();
      const merged: Array<(typeof pendingOps)[number] | null> = [];
      for (const op of pendingOps) {
        const wVal = formatRowForElectricWire(
          op.value,
          primaryRel,
          this.shapeConfig.projectedColumns
        );
        const wKey = computeElectricShapeRowKey(primaryRel, wVal);
        const prev = byWireKey.get(wKey);
        // These are net tuple deltas, not WAL order. A join can emit the
        // new tuple before the old one when moving a row between buckets.
        if (prev && (
          (prev.op.operation === "delete" && op.operation === "insert") ||
          (prev.op.operation === "insert" && op.operation === "delete")
        )) {
          const [removed, added] = op.operation === "insert" ? [prev.op, op] : [op, prev.op];
          merged[prev.index] = null;
          merged.push({ ...added, operation: "update", oldValue: removed.value });
          byWireKey.delete(wKey);
        } else {
          byWireKey.set(wKey, { index: merged.length, op });
          merged.push(op);
        }
      }
      effectiveOps = merged.filter(
        (x): x is (typeof pendingOps)[number] => x !== null
      );
    }

    // What each op sends is worked out first: an update that changes nothing the shape sends is
    // left out, and the messages that remain are numbered without a gap.
    const resolved: Array<{
      op: (typeof pendingOps)[number];
      wireKey: string;
      wireValue: RowData;
      wireOldValue: RowData | undefined;
      storedRowValue: RowData;
      unchanged?: true;
    }> = [];
    for (const op of effectiveOps) {
      let wireKey = op.key;
      let wireValue = op.value;
      let wireOldValue = op.oldValue;
      let storedRowValue = op.storedRow ?? op.value;

      if (this.shapeConfig && primaryRel) {
        if (this.executionMode === "dbsp") {
          const tentativeFullWire = formatRowForElectricWire(
            op.value,
            primaryRel,
            undefined,
            null,
            true
          );
          const lookupKey = computeElectricShapeRowKey(primaryRel, tentativeFullWire);
          const rawOverride =
            op.operation === "delete"
              ? this.store.getRowState(this.handle, lookupKey)
              : this.lookupPrimaryRawWireRow(primaryRel, lookupKey);
          const fullWire = rawOverride
            ? formatRowForElectricWire(
                op.value,
                primaryRel,
                undefined,
                rawOverride,
                true
              )
            : tentativeFullWire;
          wireKey = computeElectricShapeRowKey(primaryRel, fullWire);
          wireValue = projectWireRow(
            fullWire,
            primaryRel,
            this.shapeConfig.projectedColumns
          );
          storedRowValue = wireValue;
          if (op.oldValue) {
            const prevStored = this.store.getRowState(this.handle, wireKey);
            wireOldValue = formatRowForElectricWire(
              op.oldValue,
              primaryRel,
              this.shapeConfig.projectedColumns,
              prevStored,
              true
            );
          }
        }
        if (op.operation === "update" && wireOldValue) {
          const payload = computeReplicaUpdatePayload(
            wireOldValue,
            wireValue,
            primaryRel,
            this.shapeConfig.replica
          );
          if (!payload) {
            // Only columns outside the shape's column list changed (the circuit follows whole
            // rows, so it reports the row). To the client the row is the one it holds: nothing
            // is sent, as for a shape without a subquery.
            resolved.push({ op, wireKey, wireValue, wireOldValue, storedRowValue, unchanged: true });
            continue;
          }
          wireValue = payload.value;
          wireOldValue = payload.oldValue;
        } else if (
          op.operation === "delete" &&
          this.shapeConfig.replica === "default"
        ) {
          const pkCols = getEffectiveKeyColumns(primaryRel);
          const pkOnly: RowData = {};
          for (const col of pkCols) {
            if (hasOwn(wireValue, col.name)) setOwn(pkOnly, col.name, wireValue[col.name]);
          }
          wireValue = pkOnly;
        }
      }
      resolved.push({ op, wireKey, wireValue, wireOldValue, storedRowValue });
    }

    let sentCount = 0;
    for (const r of resolved) if (!r.unchanged) sentCount++;
    let i = 0;
    for (const { op, wireKey, wireValue, wireOldValue, storedRowValue, unchanged } of resolved) {
      if (unchanged) {
        // The row state is written in its place among the others, so a later op on the same
        // key still has the last word.
        mutations.push({ kind: "upsert", key: wireKey, row: storedRowValue });
        continue;
      }
      const opOffset = i++;
      const isLast = opOffset === sentCount - 1;
      const offset = formatOffset(txOffset, opOffset);
      lastOffset = offset;

      const msg: ChangeMessage = {
        key: wireKey,
        value: wireValue,
        ...(wireOldValue ? { old_value: wireOldValue } : {}),
        headers: {
          operation: op.operation,
          relation: headerRelation,
          ...(xid !== undefined ? { txids: [xid] } : {}),
          ...(lsn !== undefined && lsn > 0n ? { lsn: String(lsn) } : {}),
          ...(op.position !== undefined ? { op_position: op.position } : {}),
          ...(op.sortKey !== undefined ? { sort_key: op.sortKey } : {}),
          ...(op.keyChangeTo ? { key_change_to: op.keyChangeTo } : {}),
          ...(op.keyChangeFrom ? { key_change_from: op.keyChangeFrom } : {}),
          ...(isLast ? { last: true } : {}),
        },
        offset,
      };
      const rawJson = JSON.stringify(msg);
      entries.push({
        txOffset,
        opOffset,
        offset,
        key: wireKey,
        operation: op.operation,
        message: msg,
        rawJson,
        byteSize: Buffer.byteLength(rawJson, "utf8"),
      });

      if (op.operation === "delete") {
        mutations.push({ kind: "delete", key: wireKey });
      } else {
        mutations.push({ kind: "upsert", key: wireKey, row: storedRowValue });
      }
    }

    if (silent) {
      for (const mutation of silent) mutations.push(mutation);
    }
    if (entries.length === 0) {
      if (mutations.length > 0) {
        this.store.appendBatch(this.handle, [], mutations, this.latestOffset);
      }
      return;
    }
    this.latestOffset = lastOffset;
    this.store.appendBatch(this.handle, entries, mutations, this.latestOffset);

    if (
      this.autoCompactThreshold > 0 &&
      this.store.getEntryCount(this.handle) >= this.nextAutoCompactAt
    ) {
      const stats = this.compact();
      this.historyOutgrown = this.outgrowsRows(stats.remainingEntries);
    }

    this.waiters.notifyChanges(this.latestOffset);
  }
}

/**
 * A base table row as the evaluator's typed values: exact numerics, real floats, dates and
 * intervals, so that every expression over them computes what Postgres computes.
 */
export function coerceBaseRow(raw: RowData, relation: RelationInfo): RowData {
  const out: RowData = {};
  for (const col of relation.columns) {
    const val = getOwn(raw, col.name);
    setOwn(out, col.name, coerceLiveValue(val, col.typeName, col.dimensions ?? 0));
  }
  return out;
}

function getOrCreateDeltaList(
  map: Map<string, Array<[RowData, number]>>,
  key: string
): Array<[RowData, number]> {
  let list = map.get(key);
  if (!list) {
    list = [];
    map.set(key, list);
  }
  return list;
}
