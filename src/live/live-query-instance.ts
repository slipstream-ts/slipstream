/**
 * `LiveQueryInstance`: Manages a single compiled Arbitrary SQL IVM circuit,
 * per-table `pg_current_snapshot()` xid visibility fencing, base-table state
 * (for TOAST column completion & real-time `TRUNCATE` retractions), diffing
 * output Z-sets into `ShapeLogStore` `insert` / `update` / `delete` entries,
 * zero-downtime restart rehydration, and live long-poll / SSE waiter notifications.
 */

import {
  compareOffsets,
  formatOffset,
  LAST_SNAPSHOT_OFFSET,
  parseConcreteOffset,
  type ShapeLogOffset,
} from "../offset.ts";
import { coerceTypedValue } from "../pg/oids.ts";
import { isVisibleInSnapshot } from "../pg/xid.ts";
import type {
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
  PgSnapshot,
  QualifiedTable,
  RelationInfo,
  RowData,
  ShapeDefinition,
  ShapeLogMessage,
  ShapeSchema,
  TableSnapshot,
} from "../types.ts";
import type { WaitResult } from "../engine/shape-instance.ts";
import { canonicalValueKey } from "./sql-evaluator.ts";
import {
  compileLiveSql,
  type CompiledLiveSqlCircuit,
  type TableSchemaCatalog,
} from "./sql-compiler.ts";

interface LiveWaiter {
  afterOffset: string;
  resolve: (res: WaitResult) => void;
}

interface TableFence {
  readonly relation: RelationInfo;
  readonly snapshotLsn: bigint;
  readonly pgSnapshot?: PgSnapshot;
  /** Coerced base-table multiset keyed by canonical row identity (or PK) for TOAST merge & TRUNCATE retraction. */
  readonly rowsByIdentity: Map<string, { row: RowData; count: number }>;
  readonly pkColumns: readonly string[];
}

export class LiveQueryInstance {
  public readonly handle: string;
  public readonly queryKey: string;
  public readonly sql: string;
  public readonly params: readonly unknown[];
  public readonly defaultSchema: string;
  public readonly baseTables: readonly QualifiedTable[];
  public readonly chunkBytesThreshold?: number;

  private readonly store: ShapeLogStore;
  private circuit!: CompiledLiveSqlCircuit;
  private schema: ShapeSchema = {};
  private schemaJson = "{}";
  private readonly tableFences = new Map<string, TableFence>();
  private currentOutputRows = new Map<string, RowData>();
  private currentOutputRanks = new Map<string, number>();

  private snapshotEndOffset: ShapeLogOffset = "0_0";
  private latestOffset: ShapeLogOffset = "0_0";
  private minValidOffset = "-1";
  private globalLastSeenLsn = 0n;
  private syntheticTxCounter = 1n;
  private initialized = false;
  private invalidated = false;
  private replacementHandle: string | null = null;
  private readonly waiters = new Set<LiveWaiter>();

  constructor(options: {
    handle: string;
    queryKey: string;
    sql: string;
    params: readonly unknown[];
    defaultSchema?: string;
    baseTables: readonly QualifiedTable[];
    store: ShapeLogStore;
    chunkBytesThreshold?: number;
  }) {
    this.handle = options.handle;
    this.queryKey = options.queryKey;
    this.sql = options.sql;
    this.params = options.params;
    this.defaultSchema = options.defaultSchema ?? "public";
    this.baseTables = options.baseTables;
    this.store = options.store;
    this.chunkBytesThreshold = options.chunkBytesThreshold;
  }

  public isInitialized(): boolean {
    return this.initialized;
  }

  public isInvalidated(): boolean {
    return this.invalidated;
  }

  public getReplacementHandle(): string | null {
    return this.replacementHandle;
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

  public getGlobalLastSeenLsn(): bigint {
    return this.globalLastSeenLsn;
  }

  public getCurrentOrderedRows(): RowData[] {
    return this.circuit ? this.circuit.getOrderedRows() : [];
  }

  public getColumns() {
    return this.circuit ? this.circuit.columns : [];
  }

  /**
   * Initializes a brand-new Live Query from base-table snapshots and writes its
   * initial snapshot log (`0_0 .. 0_n` + `snapshot-end`) to `ShapeLogStore`.
   */
  public initializeFromSnapshots(
    snapshots: ReadonlyMap<string, TableSnapshot>
  ): void {
    const catalog = this.buildCatalogAndSeedBaseState(snapshots);
    this.circuit = compileLiveSql({
      sql: this.sql,
      params: this.params,
      catalog,
      defaultSchema: this.defaultSchema,
    });

    // Push initial base-table snapshots into the D2 circuit
    const initialDeltas = new Map<string, Array<[RowData, number]>>();
    let maxSnapLsn = 0n;
    for (const [tableKey, fence] of this.tableFences) {
      if (fence.snapshotLsn > maxSnapLsn) {
        maxSnapLsn = fence.snapshotLsn;
      }
      const list: Array<[RowData, number]> = [];
      for (const entry of fence.rowsByIdentity.values()) {
        if (entry.count > 0) {
          list.push([entry.row, entry.count]);
        }
      }
      if (list.length > 0) {
        initialDeltas.set(tableKey, list);
      }
    }
    if (initialDeltas.size > 0) {
      this.circuit.pushTableDeltas(initialDeltas);
    }

    this.globalLastSeenLsn = maxSnapLsn;
    this.buildOutputSchema();

    const keyedMap = this.circuit.getKeyedRowMap();
    this.currentOutputRows = keyedMap;
    this.currentOutputRanks = computeRankMap(keyedMap, this.circuit.hasOrderBy);

    const syntheticDef: ShapeDefinition = {
      schema: this.defaultSchema,
      table: "__live_sql__",
      where: this.sql,
      params: this.encodeParamsRecord(),
      replica: "full",
    };

    const entries: StoredLogEntry[] = [];
    const mutations: RowStateMutation[] = [];
    let opIdx = 0;

    for (const [rowKey, rowVal] of keyedMap) {
      const rank = this.currentOutputRanks.get(rowKey);
      const offset = formatOffset(0n, opIdx);
      const msg: ChangeMessage = {
        key: rowKey,
        value: rowVal,
        headers: {
          operation: "insert",
          relation: [this.defaultSchema, "__live_sql__"],
          ...(rank !== undefined ? { op_position: rank } : {}),
        },
        offset,
      };
      const rawJson = JSON.stringify(msg);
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
    }

    // `snapshot-end` aligns at `Math.max(0, opIdx - 1)` per AGENTS.md protocol invariant!
    const snapEndOp = Math.max(0, opIdx - 1);
    const snapEndOffset = formatOffset(0n, snapEndOp);
    const snapEndControl: ControlMessage = {
      headers: {
        control: "snapshot-end",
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

    this.snapshotEndOffset = LAST_SNAPSHOT_OFFSET;
    this.latestOffset = LAST_SNAPSHOT_OFFSET;

    this.store.initShape({
      handle: this.handle,
      shapeKey: this.queryKey,
      definition: syntheticDef,
      schema: this.schema,
      snapshotLsn: maxSnapLsn,
      snapshotEndOffset: this.snapshotEndOffset,
      chunkBytesThreshold: this.chunkBytesThreshold,
      latestOffset: this.latestOffset,
      minValidOffset: "-1",
      createdAtMs: Date.now(),
    });

    this.store.appendBatch(
      this.handle,
      entries,
      mutations,
      this.latestOffset,
      {
        forceChunkCheckpoint: true,
        snapshotEndOffset: this.snapshotEndOffset,
      }
    );

    this.initialized = true;
  }

  /**
   * Rehydrates an existing persisted `LiveQueryInstance` from `ShapeLogStore` + fresh base snapshots
   * across server restarts without changing `handle` or invalidating connected clients!
   */
  public rehydrateFromStoreAndSnapshots(
    snapshots: ReadonlyMap<string, TableSnapshot>
  ): void {
    const meta = this.store.getShapeMeta(this.handle);
    if (!meta) {
      this.initializeFromSnapshots(snapshots);
      return;
    }

    const catalog = this.buildCatalogAndSeedBaseState(snapshots);
    this.circuit = compileLiveSql({
      sql: this.sql,
      params: this.params,
      catalog,
      defaultSchema: this.defaultSchema,
    });

    const initialDeltas = new Map<string, Array<[RowData, number]>>();
    let maxSnapLsn = meta.snapshotLsn;
    for (const [tableKey, fence] of this.tableFences) {
      if (fence.snapshotLsn > maxSnapLsn) maxSnapLsn = fence.snapshotLsn;
      const list: Array<[RowData, number]> = [];
      for (const entry of fence.rowsByIdentity.values()) {
        if (entry.count > 0) list.push([entry.row, entry.count]);
      }
      if (list.length > 0) initialDeltas.set(tableKey, list);
    }
    if (initialDeltas.size > 0) {
      this.circuit.pushTableDeltas(initialDeltas);
    }

    this.buildOutputSchema();
    this.snapshotEndOffset = meta.snapshotEndOffset ?? LAST_SNAPSHOT_OFFSET;
    this.latestOffset = meta.latestOffset;
    this.minValidOffset = meta.minValidOffset;
    this.globalLastSeenLsn = maxSnapLsn;

    // Reconcile persisted `rowStates` with current `circuit` output in case DB changed during downtime
    const persistedRows = this.store.getAllRowStates(this.handle);
    this.currentOutputRows = new Map(persistedRows);
    this.currentOutputRanks = new Map();

    const parsedLatest = parseConcreteOffset(this.latestOffset);
    const catchupTxOffset =
      parsedLatest && parsedLatest.txOffset >= maxSnapLsn
        ? parsedLatest.txOffset + 1n
        : maxSnapLsn > 0n
          ? maxSnapLsn
          : 1n;

    this.initialized = true;
    this.emitDiffBatch(catchupTxOffset, undefined);
  }

  /**
   * Applies an atomic `CommittedTransaction` from the PostgreSQL WAL stream.
   */
  public applyTransaction(tx: CommittedTransaction): void {
    if (!this.initialized || this.invalidated) return;

    if (tx.lsn > this.globalLastSeenLsn) {
      this.globalLastSeenLsn = tx.lsn;
    }

    const deltasByTable = new Map<string, Array<[RowData, number]>>();

    for (const change of tx.changes) {
      if (change.kind === "truncate") {
        for (const rel of change.relations) {
          const tKey = `${rel.schema}.${rel.table}`;
          const fence = this.tableFences.get(tKey);
          if (!fence || !this.shouldApplyTxToFence(tx, fence)) continue;
          const list = getOrCreateDeltaList(deltasByTable, tKey);
          for (const entry of fence.rowsByIdentity.values()) {
            if (entry.count > 0) {
              list.push([entry.row, -entry.count]);
            }
          }
          fence.rowsByIdentity.clear();
        }
        continue;
      }

      const rel = change.relation;
      const tKey = `${rel.schema}.${rel.table}`;
      const fence = this.tableFences.get(tKey);
      if (!fence || !this.shouldApplyTxToFence(tx, fence)) continue;

      const list = getOrCreateDeltaList(deltasByTable, tKey);

      if (change.kind === "insert") {
        const coercedNew = coerceBaseRow(change.newRow, fence.relation);
        this.recordBaseRowDelta(fence, coercedNew, 1);
        list.push([coercedNew, 1]);
      } else if (change.kind === "delete") {
        const rawOld = change.oldRow ?? change.keyRow;
        if (!rawOld) continue;
        const resolvedOld = this.resolveStoredOldRow(fence, rawOld);
        this.recordBaseRowDelta(fence, resolvedOld, -1);
        list.push([resolvedOld, -1]);
      } else if (change.kind === "update") {
        const rawOld = change.oldRow ?? change.keyRow;
        let resolvedOld: RowData | null = null;
        if (rawOld) {
          resolvedOld = this.resolveStoredOldRow(fence, rawOld);
          this.recordBaseRowDelta(fence, resolvedOld, -1);
          list.push([resolvedOld, -1]);
        }

        // Fill in any unchanged TOAST columns from `resolvedOld` before coercing `newRow`!
        let mergedRawNew = change.newRow;
        if (change.unchangedToastColumns.size > 0 && resolvedOld) {
          mergedRawNew = { ...change.newRow };
          for (const toastCol of change.unchangedToastColumns) {
            if (mergedRawNew[toastCol] === undefined) {
              mergedRawNew[toastCol] = resolvedOld[toastCol];
            }
          }
        }
        const coercedNew = coerceBaseRow(mergedRawNew, fence.relation);
        this.recordBaseRowDelta(fence, coercedNew, 1);
        list.push([coercedNew, 1]);
      }
    }

    if (deltasByTable.size === 0) return;

    this.circuit.pushTableDeltas(deltasByTable);

    const parsedLatest = parseConcreteOffset(this.latestOffset);
    let txOffset = tx.lsn > 0n ? tx.lsn : this.syntheticTxCounter++;
    if (parsedLatest && txOffset <= parsedLatest.txOffset) {
      txOffset = parsedLatest.txOffset + 1n;
    }

    this.emitDiffBatch(txOffset, tx.xid, tx.lsn);
  }

  public invalidate(replacementHandle?: string): void {
    if (this.invalidated) return;
    this.invalidated = true;
    this.replacementHandle = replacementHandle ?? null;
    for (const w of this.waiters) {
      w.resolve("invalidated");
    }
    this.waiters.clear();
  }

  public readChunk(
    afterOffset: string,
    limit: number
  ): ReadLogResult<ShapeLogMessage> {
    return this.store.readChunk(this.handle, afterOffset, limit);
  }

  public readChunkRaw(afterOffset: string, limit: number): ReadRawChunkResult {
    return this.store.readChunkRaw(this.handle, afterOffset, limit);
  }

  public waitForChanges(
    afterOffset: string,
    timeoutMs: number,
    signal?: AbortSignal
  ): Promise<WaitResult> {
    if (this.invalidated) return Promise.resolve("invalidated");
    if (signal?.aborted) return Promise.resolve("aborted");
    if (
      afterOffset !== "now" &&
      compareOffsets(afterOffset, this.latestOffset) < 0
    ) {
      return Promise.resolve("changes");
    }

    return new Promise<WaitResult>((resolve) => {
      let settled = false;
      const finish = (res: WaitResult) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        signal?.removeEventListener("abort", onAbort);
        this.waiters.delete(waiter);
        resolve(res);
      };

      const waiter: LiveWaiter = {
        afterOffset: afterOffset === "now" ? this.latestOffset : afterOffset,
        resolve: finish,
      };

      const onAbort = () => finish("aborted");
      const timer = setTimeout(() => finish("timeout"), timeoutMs);
      timer.unref?.();

      if (signal) {
        signal.addEventListener("abort", onAbort, { once: true });
      }
      this.waiters.add(waiter);
    });
  }

  // ==========================================================================
  // Internal Helpers
  // ==========================================================================

  private buildCatalogAndSeedBaseState(
    snapshots: ReadonlyMap<string, TableSnapshot>
  ): TableSchemaCatalog {
    this.tableFences.clear();
    const relMap = new Map<string, RelationInfo>();

    for (const qt of this.baseTables) {
      const tKey = `${qt.schema}.${qt.table}`;
      const snap = snapshots.get(tKey);
      if (!snap) {
        throw new Error(`Missing initial snapshot for table "${tKey}"`);
      }
      relMap.set(tKey, snap.relation);
      const pkColumns = snap.relation.columns
        .filter((c) => c.isKey)
        .map((c) => c.name);
      const rowsByIdentity = new Map<string, { row: RowData; count: number }>();
      const fence: TableFence = {
        relation: snap.relation,
        snapshotLsn: snap.lsn,
        pgSnapshot: snap.pgSnapshot,
        rowsByIdentity,
        pkColumns,
      };
      for (const rawRow of snap.rows) {
        const coerced = coerceBaseRow(rawRow, snap.relation);
        this.recordBaseRowDelta(fence, coerced, 1);
      }
      this.tableFences.set(tKey, fence);
    }

    return {
      getRelation(schema: string, table: string): RelationInfo | undefined {
        return relMap.get(`${schema}.${table}`);
      },
    };
  }

  private computeBaseRowIdentity(fence: TableFence, row: RowData): string {
    if (fence.pkColumns.length > 0) {
      let k = "PK";
      for (const pk of fence.pkColumns) {
        k += `|${canonicalValueKey(row[pk])}`;
      }
      return k;
    }
    let k = "FULL";
    for (const col of fence.relation.columns) {
      k += `|${canonicalValueKey(row[col.name])}`;
    }
    return k;
  }

  private recordBaseRowDelta(
    fence: TableFence,
    coercedRow: RowData,
    delta: number
  ): void {
    const id = this.computeBaseRowIdentity(fence, coercedRow);
    const existing = fence.rowsByIdentity.get(id);
    if (!existing) {
      if (delta > 0) {
        fence.rowsByIdentity.set(id, { row: coercedRow, count: delta });
      }
    } else {
      const next = existing.count + delta;
      if (next <= 0) {
        fence.rowsByIdentity.delete(id);
      } else {
        existing.row = coercedRow;
        existing.count = next;
      }
    }
  }

  private resolveStoredOldRow(fence: TableFence, rawOld: RowData): RowData {
    const coercedPartial = coerceBaseRow(rawOld, fence.relation);
    if (fence.pkColumns.length > 0) {
      const id = this.computeBaseRowIdentity(fence, coercedPartial);
      const stored = fence.rowsByIdentity.get(id);
      if (stored) {
        return stored.row;
      }
    }
    return coercedPartial;
  }

  private shouldApplyTxToFence(
    tx: CommittedTransaction,
    fence: TableFence
  ): boolean {
    if (fence.pgSnapshot && tx.xid > 0) {
      return !isVisibleInSnapshot(tx.xid, fence.pgSnapshot);
    }
    if (fence.snapshotLsn > 0n && tx.lsn > 0n) {
      return tx.lsn > fence.snapshotLsn;
    }
    return true;
  }

  private buildOutputSchema(): void {
    const schema: ShapeSchema = {};
    for (const col of this.circuit.columns) {
      schema[col.name] = { type: col.typeName || "text" };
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

  private emitDiffBatch(
    txOffset: bigint,
    xid?: number,
    lsn?: bigint
  ): void {
    const nextRows = this.circuit.getKeyedRowMap();
    const nextRanks = computeRankMap(nextRows, this.circuit.hasOrderBy);
    const prevRows = this.currentOutputRows;
    const prevRanks = this.currentOutputRanks;

    const pendingOps: Array<{
      operation: "insert" | "update" | "delete";
      key: string;
      value: RowData;
      oldValue?: RowData;
      rank?: number;
    }> = [];

    // 1. Deletions
    for (const [oldKey, oldVal] of prevRows) {
      if (!nextRows.has(oldKey)) {
        pendingOps.push({
          operation: "delete",
          key: oldKey,
          value: oldVal,
        });
      }
    }

    // 2. Insertions & Updates
    for (const [newKey, newVal] of nextRows) {
      const rank = nextRanks.get(newKey);
      const oldVal = prevRows.get(newKey);
      if (oldVal === undefined) {
        pendingOps.push({
          operation: "insert",
          key: newKey,
          value: newVal,
          rank,
        });
      } else {
        const oldRank = prevRanks.get(newKey);
        if (!shallowEqualRowObjects(oldVal, newVal) || oldRank !== rank) {
          pendingOps.push({
            operation: "update",
            key: newKey,
            value: newVal,
            oldValue: oldVal,
            rank,
          });
        }
      }
    }

    this.currentOutputRows = nextRows;
    this.currentOutputRanks = nextRanks;

    if (pendingOps.length === 0) return;

    const entries: StoredLogEntry[] = [];
    const mutations: RowStateMutation[] = [];
    let lastOffset = this.latestOffset;

    for (let i = 0; i < pendingOps.length; i++) {
      const op = pendingOps[i]!;
      const isLast = i === pendingOps.length - 1;
      const offset = formatOffset(txOffset, i);
      lastOffset = offset;

      const msg: ChangeMessage = {
        key: op.key,
        value: op.value,
        ...(op.oldValue ? { old_value: op.oldValue } : {}),
        headers: {
          operation: op.operation,
          relation: [this.defaultSchema, "__live_sql__"],
          ...(xid !== undefined ? { txids: [xid] } : {}),
          ...(lsn !== undefined && lsn > 0n ? { lsn: String(lsn) } : {}),
          ...(op.rank !== undefined ? { op_position: op.rank } : {}),
          ...(isLast ? { last: true } : {}),
        },
        offset,
      };
      const rawJson = JSON.stringify(msg);
      entries.push({
        txOffset,
        opOffset: i,
        offset,
        key: op.key,
        operation: op.operation,
        message: msg,
        rawJson,
        byteSize: Buffer.byteLength(rawJson, "utf8"),
      });

      if (op.operation === "delete") {
        mutations.push({ kind: "delete", key: op.key });
      } else {
        mutations.push({ kind: "upsert", key: op.key, row: op.value });
      }
    }

    this.latestOffset = lastOffset;
    this.store.appendBatch(this.handle, entries, mutations, this.latestOffset);

    for (const waiter of this.waiters) {
      if (compareOffsets(waiter.afterOffset, this.latestOffset) < 0) {
        waiter.resolve("changes");
      }
    }
  }
}

function coerceBaseRow(raw: RowData, relation: RelationInfo): RowData {
  const out: RowData = {};
  for (const col of relation.columns) {
    const val = raw[col.name];
    out[col.name] = coerceTypedValue(val, col.typeName, col.dimensions ?? 0);
  }
  return out;
}

function computeRankMap(
  keyedMap: ReadonlyMap<string, RowData>,
  hasOrderBy: boolean
): Map<string, number> {
  const ranks = new Map<string, number>();
  if (!hasOrderBy) return ranks;
  let r = 0;
  for (const key of keyedMap.keys()) {
    ranks.set(key, r++);
  }
  return ranks;
}

function shallowEqualRowObjects(a: RowData, b: RowData): boolean {
  const aKeys = Object.keys(a);
  const bKeys = Object.keys(b);
  if (aKeys.length !== bKeys.length) return false;
  for (const k of aKeys) {
    if (canonicalValueKey(a[k]) !== canonicalValueKey(b[k])) return false;
  }
  return true;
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
