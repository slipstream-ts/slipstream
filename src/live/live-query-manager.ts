/**
 * `LiveQueryManager`: Low-RAM Arbitrary Live SQL Lifecycle & WAL Orchestrator.
 *
 * Capabilities:
 * - Query deduplication (`computeLiveQueryKey`)
 * - Sound base-table `WHERE` / `ON` predicate pushdown into PostgreSQL initial snapshots
 * - Streaming cursor snapshot ingestion (`queryTableSnapshotStream` in `2,000`-row batches)
 * - SQLite-backed DBSP operator state (`SqliteIvmStateStore`) & stateless `O(1)`-RAM linear mode
 * - **Zero-resnapshot instant server restarts** when paired with disk SQLite + WAL replication
 * - **Idle query hibernation** (`idleQueryTtlMs` & `maxActiveQueries` LRU hibernation) with
 *   transparent zero-`409` wake on client reconnect
 * - Per-query fault isolation (`isolateQueryError` -> `409 must-refetch`)
 */

import { createHash, randomUUID } from "node:crypto";
// @ts-ignore - `node:sqlite` is built into Node.js 24+ and Bun 1.4+
import type { DatabaseSync } from "node:sqlite";
import type { KeyValue } from "@tanstack/db-ivm";
import { notSyncableMessage } from "../engine/key.ts";
import { projectChangeOntoRoot } from "../engine/partitions.ts";
import { coerceTypedValue } from "../pg/oids.ts";
import { isVisibleInSnapshot } from "../pg/xid.ts";
import type {
  PgOutputTransactionAssembler,
  SchemaChangeEvent,
} from "../pg/ingestor.ts";
import type {
  PublicationManager,
  PublishedRelation,
} from "../pg/publication-manager.ts";
import type { SharedSqliteDatabase } from "../storage/sqlite.ts";
import type {
  CompactionOptions,
  CompactionStats,
  ShapeLogStore,
} from "../storage/interface.ts";
import type {
  CommittedTransaction,
  PgSnapshot,
  QualifiedTable,
  RelationInfo,
  RowData,
  ShapeDefinition,
  SnapshotProvider,
  TableSnapshot,
  WalChange,
} from "../types.ts";
import {
  coerceBaseRow,
  getCoercedKeyRow,
  getCoercedNewRow,
  getCoercedOldRow,
  LiveQueryInstance,
  recoverInterruptedSnapshotRewrites,
  rowMayContainToastedValues,
  type PreCoercedChangeCache,
  type TableSnapshotMeta,
} from "./live-query-instance.ts";
import {
  ensurePgParserLoaded,
  LiveSqlValidationError,
  normalizeSqlForQueryKey,
  parseLiveSelect,
  type ParsedLiveSelect,
} from "./pg-ast.ts";
import {
  compileTableRowGate,
  extractTablePushdownPredicates,
  type CompiledRowGate,
  type TablePushdownPredicate,
} from "./predicate-pushdown.ts";
import type { SharedRightTableDescriptor } from "./sql-compiler.ts";
import {
  canonicalValueKey,
  findColumnIndex,
  type TupleValues,
} from "./sql-evaluator.ts";
import {
  buildDeltaMapFromItems,
  decodeIvmValue,
  encodeIvmValue,
  SqliteIvmStateStore,
  type DeltaBucket,
} from "./sqlite-ivm-store.ts";

export class SnapshotWalBufferOverflowError extends Error {
  public readonly statusCode = 503;
  constructor(message: string) {
    super(message);
    this.name = "SnapshotWalBufferOverflowError";
  }
}

function normalizeQueryParamForKey(value: unknown): unknown {
  if (typeof value === "bigint") return { __bigint__: value.toString(10) };
  if (value instanceof Date) return value.toISOString();
  if (Array.isArray(value)) return value.map(normalizeQueryParamForKey);
  if (value !== null && typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const k of Object.keys(value as Record<string, unknown>).sort()) {
      out[k] = normalizeQueryParamForKey((value as Record<string, unknown>)[k]);
    }
    return out;
  }
  return value;
}

export class LiveQueryQuotaExceededError extends Error {
  public readonly statusCode = 503;

  constructor(message: string) {
    super(message);
    this.name = "LiveQueryQuotaExceededError";
  }
}

function computeLegacyRawLiveQueryKey(
  sql: string,
  params: readonly unknown[] = [],
  defaultSchema = "public"
): string {
  const canonical = JSON.stringify({
    schema: defaultSchema,
    sql: sql.trim(),
    params: params.map(normalizeQueryParamForKey),
  });
  const digest = createHash("sha256")
    .update(canonical)
    .digest("hex")
    .slice(0, 24);
  return `liveq:${digest}`;
}

/**
 * Computes a canonical deduplication key for `(sql, params, defaultSchema)` so
 * concurrent clients authorized for the same query share one IVM circuit and log,
 * stripping SQL comments and whitespace differences (`SELECT 1 /* nonce *\/` -> `SELECT 1`).
 */
export function computeLiveQueryKey(
  sql: string,
  params: readonly unknown[] = [],
  defaultSchema = "public"
): string {
  const canonical = JSON.stringify({
    schema: defaultSchema,
    sql: normalizeSqlForQueryKey(sql),
    params: params.map(normalizeQueryParamForKey),
  });
  const digest = createHash("sha256")
    .update(canonical)
    .digest("hex")
    .slice(0, 24);
  return `liveq:${digest}`;
}

export interface LiveQueryManagerOptions {
  store: ShapeLogStore;
  snapshotProvider: SnapshotProvider;
  publicationManager?: PublicationManager;
  /** Defer `restorePublication()` during startup so `startElectricServer` can coordinate with `ShapeManager`. */
  deferPublicationRestore?: boolean;
  /** Optional explicit `SqliteIvmStateStore` instance for DBSP operator B-trees. */
  ivmStore?: SqliteIvmStateStore;
  /** Optional disk file path for `SqliteIvmStateStore` (defaults to `<storeDb>.ivm` on disk or `:memory:`). */
  ivmSqlitePath?: string;
  /**
   * How persisted queries rehydrate on startup:
   * - `"persisted"` (default on disk IVM store): Zero-resnapshot instant restart from persisted SQLite B-trees!
   * - `"resnapshot"`: Re-queries base snapshots and reconciles diffs against `ShapeLogStore` (useful when running without a persistent WAL replication slot).
   */
  rehydrateMode?: "persisted" | "resnapshot";
  /** Portal batch size for streaming initial Postgres snapshots (default: `2000`). */
  snapshotBatchSize?: number;
  /** Automatically hibernate idle queries (with `0` active SSE/long-poll waiters) after this duration (ms). */
  idleQueryTtlMs?: number;
  /**
   * Optional hard eviction TTL (ms) for abandoned idle/hibernated queries with `0` active waiters:
   * deletes both IVM state AND `ShapeLogStore` disk log/rows to prevent unbounded disk accumulation.
   */
  abandonedQueryTtlMs?: number;
  /** Maximum number of concurrently awake queries in memory; least-recently-accessed idle queries hibernate when exceeded. */
  maxActiveQueries?: number;
  /**
   * Automatically compact `ShapeLogStore` delta history when a query's log entry count reaches
   * this threshold (default: `5000`; set `0` to disable automatic compaction).
   */
  autoCompactThreshold?: number;
  /** Number of recent tail log entries preserved intact during automatic compaction (default: `1000`). */
  autoCompactKeepTail?: number;
  /**
   * Maximum pending WAL bytes buffered per in-flight snapshot initialization before aborting the
   * stalled snapshot with `SnapshotWalBufferOverflowError` (503) to protect process memory
   * (default: `32 MiB` on disk IVM store, `8 MiB` on `:memory:` IVM store).
   */
  maxSnapshotWalBufferBytes?: number;
  /**
   * Maximum aggregate pending WAL bytes buffered across all concurrent in-flight snapshots combined
   * (default: `128 MiB` on disk IVM store, `32 MiB` on `:memory:` IVM store).
   */
  maxTotalSnapshotWalBufferBytes?: number;
  /**
   * Per-buffer V8 heap threshold before spilling pending snapshot WAL transactions into
   * `SqliteIvmStateStore` (`ivm_inflight_wal`) (default: `64 KiB` on disk IVM store).
   */
  snapshotWalSpillThresholdBytes?: number;
  /**
   * Maximum number of concurrent in-flight snapshot initializations/wakes before rejecting bursts
   * with `SnapshotWalBufferOverflowError` (HTTP 503 `Retry-After: 1`) (default: `64`).
   */
  maxConcurrentSnapshots?: number;
  /**
   * Hard global cap on total persisted live query handles in memory and SQLite (`byHandle` + `ShapeLogStore` + `SqliteIvmStateStore`).
   * Oldest idle queries are automatically deleted before creating new handles; if all slots have active live consumers, returns HTTP 503 (default: `4096`; `0` disables).
   */
  maxPersistedQueries?: number;
  /**
   * Hard per-tenant/principal cap on persisted live query handles (`principalId`), preventing one tenant from filling shared memory/disk or evicting other tenants (default: `512`; `0` disables).
   */
  maxPersistedQueriesPerPrincipal?: number;
  /** Per-step and materialized output tuple work budget for stateful DBSP queries (default: `500_000`). */
  maxQueryWorkBudget?: number;
  defaultSchema?: string;
  chunkBytesThreshold?: number;
  onQueryError?: (handle: string, error: Error) => void;
}

export interface SubscribeLiveQueryRequest {
  sql: string;
  params?: readonly unknown[];
  handle?: string;
  principalId?: string;
}

export interface SubscribeLiveQueryResult {
  instance: LiveQueryInstance;
  handleStale: boolean;
}

const LIVE_HANDLE_PREFIX = "lq-";
const DEFAULT_SNAPSHOT_BATCH_SIZE = 2000;
const DEFAULT_LIVE_AUTO_COMPACT_THRESHOLD = 5000;
const DEFAULT_LIVE_AUTO_COMPACT_KEEP_TAIL = 1000;
const DEFAULT_SNAPSHOT_WAL_SPILL_BYTES = 64 * 1024;
const GLOBAL_IN_MEMORY_WAL_SPILL_CAP_BYTES = 2 * 1024 * 1024;
const DEFAULT_DISK_MAX_SNAPSHOT_WAL_BYTES = 32 * 1024 * 1024;
const DEFAULT_MEM_MAX_SNAPSHOT_WAL_BYTES = 8 * 1024 * 1024;
const DEFAULT_DISK_MAX_TOTAL_SNAPSHOT_WAL_BYTES = 128 * 1024 * 1024;
const DEFAULT_MEM_MAX_TOTAL_SNAPSHOT_WAL_BYTES = 32 * 1024 * 1024;
const DEFAULT_MAX_CONCURRENT_SNAPSHOTS = 64;
const INFLIGHT_WAL_REPLAY_PAGE_SIZE = 128;
const DEFAULT_MAX_PERSISTED_QUERIES = 4096;
const DEFAULT_MAX_PERSISTED_QUERIES_PER_PRINCIPAL = 512;

/** PostgreSQL types where SQL `=` matches `canonicalValueKey(coerceTypedValue(v))` 1:1 (no trailing-space/scale quirks). */
const EXACT_EQUALITY_PARTITION_TYPES = new Set([
  "int2",
  "int4",
  "int8",
  "oid",
  "bool",
  "text",
  "varchar",
  "uuid",
  "name",
]);

interface LiveTableRouter {
  /** Queries referencing this table without an exact equality partition predicate. */
  readonly unpartitioned: Set<LiveQueryInstance>;
  /** `exactColName` -> `canonicalValueKey(coercedVal)` -> `Set<LiveQueryInstance>` */
  readonly equalityIndex: Map<string, Map<string, Set<LiveQueryInstance>>>;
  /** Every query referencing this table (for `TRUNCATE` and `ALTER TABLE`). */
  readonly all: Set<LiveQueryInstance>;
}

interface SharedRightJoinEntry {
  readonly sharedHandle: string;
  readonly tableKey: string;
  relation: RelationInfo;
  snapshotLsn: bigint;
  pgSnapshot?: PgSnapshot;
  lastAppliedLsn: bigint;
  readonly pkColumns: readonly string[];
  readonly rowGate: CompiledRowGate | null;
  readonly descriptor: SharedRightTableDescriptor;
  readonly refHandles: Set<string>;
}

function yieldToEventLoop(): Promise<void> {
  return new Promise((resolve) => {
    if (typeof setImmediate === "function") {
      setImmediate(resolve);
    } else {
      setTimeout(resolve, 0);
    }
  });
}

function estimateValueBytes(val: unknown, depth = 0): number {
  if (val === null || val === undefined) return 8;
  const t = typeof val;
  if (t === "string") return 32 + (val as string).length * 2;
  if (t === "number" || t === "boolean" || t === "bigint") return 24;
  if (val instanceof Uint8Array) return 48 + val.byteLength;
  if (val instanceof Date) return 32;
  if (depth > 3) return 64;
  if (Array.isArray(val)) {
    const sampleLen = Math.min(val.length, 32);
    let sum = 0;
    for (let i = 0; i < sampleLen; i++) {
      sum += estimateValueBytes(val[i], depth + 1);
    }
    if (sampleLen > 0 && val.length > sampleLen) {
      sum = Math.ceil(sum * (val.length / sampleLen));
    }
    return 48 + sum;
  }
  if (t === "object") {
    const rec = val as Record<string, unknown>;
    const keys = Object.keys(rec);
    let sum = 64;
    for (let i = 0; i < keys.length; i++) {
      const k = keys[i]!;
      sum += 16 + k.length * 2 + estimateValueBytes(rec[k], depth + 1);
    }
    return sum;
  }
  return 32;
}

function estimateRowDataBytes(row: RowData | null): number {
  if (!row) return 8;
  return estimateValueBytes(row, 0);
}

function estimateWalChangeBytes(change: WalChange): number {
  if (change.kind === "insert") {
    return 96 + estimateRowDataBytes(change.newRow);
  }
  if (change.kind === "delete") {
    return (
      96 +
      estimateRowDataBytes(change.oldRow) +
      estimateRowDataBytes(change.keyRow)
    );
  }
  if (change.kind === "update") {
    return (
      128 +
      estimateRowDataBytes(change.oldRow) +
      estimateRowDataBytes(change.keyRow) +
      estimateRowDataBytes(change.newRow) +
      change.unchangedToastColumns.size * 24
    );
  }
  return 64 + change.relations.length * 48;
}

function estimateFilteredTxBytes(tx: CommittedTransaction): number {
  let bytes = 96;
  for (let i = 0; i < tx.changes.length; i++) {
    bytes += estimateWalChangeBytes(tx.changes[i]!);
  }
  return bytes;
}

function getOrCreateCoercedCacheEntry(
  coercedCache: WeakMap<WalChange, PreCoercedChangeCache> | undefined,
  change: WalChange
): PreCoercedChangeCache | undefined {
  if (!coercedCache) return undefined;
  let entry = coercedCache.get(change);
  if (!entry) {
    entry = {};
    coercedCache.set(change, entry);
  }
  return entry;
}

interface WalBufferCoordinator {
  readonly ivmStore: SqliteIvmStateStore;
  readonly activeBuffers: Map<number, BoundedSnapshotWalBuffer>;
  readonly maxBufferBytes: number;
  readonly maxTotalBytes: number;
  readonly spillThresholdBytes: number;
  readonly canSpill: boolean;
  totalInMemoryBytes: number;
  totalBufferedBytes: number;
}

type SerializedSpillChange =
  | ["i", number, RowData]
  | ["d", number, RowData | null, RowData | null]
  | ["u", number, RowData | null, RowData | null, RowData, string[]]
  | ["t", number[], boolean, boolean];

interface SerializedSpillTx {
  x: number;
  l: string;
  t: string;
  c: SerializedSpillChange[];
}

/**
 * Table- & predicate-filtered, memory-bounded WAL buffer for an in-flight snapshot initialization:
 * - Drops all WAL changes to unrelated tables in `O(1)` (`0` bytes allocated).
 * - Soundly drops `insert` / `delete(oldRow)` / `update(oldRow, 0 toast)` changes rejected by
 *   pushed-down base-table `WHERE` predicates (`0` bytes buffered for other tenants on the same table).
 * - Keeps a tiny hot window in V8 memory and spills larger streams into `SqliteIvmStateStore`
 *   (`ivm_inflight_wal`), replaying in `128`-tx pages so V8 heap stays `O(1)`.
 * - Enforces per-buffer and manager-wide hard caps (`SnapshotWalBufferOverflowError` -> HTTP 503),
 *   immediately freeing buffered storage if a stalled snapshot falls too far behind replication.
 */
class BoundedSnapshotWalBuffer {
  public readonly bufId: number;
  private readonly coordinator: WalBufferCoordinator;
  private readonly relevantTables: Set<string>;
  private readonly pushdowns?: ReadonlyMap<string, TablePushdownPredicate>;
  private readonly params: readonly unknown[];
  private readonly onExcludeTable?: (
    buf: BoundedSnapshotWalBuffer,
    tableKey: string
  ) => void;
  private readonly onUnregister?: (buf: BoundedSnapshotWalBuffer) => void;
  private readonly gateCacheByRelRef = new WeakMap<
    RelationInfo,
    CompiledRowGate | null
  >();

  private inMemory: Array<{ tx: CommittedTransaction; bytes: number }> = [];
  private inMemoryBytes = 0;
  public totalBufferedBytes = 0;
  private bufferedTxCount = 0;
  private maxSeenLsn = 0n;
  private spilled = false;
  private nextSeq = 0;
  private overflowError: SnapshotWalBufferOverflowError | null = null;
  private disposed = false;

  private readonly relTable: RelationInfo[] = [];
  private readonly relIndexByRef = new WeakMap<RelationInfo, number>();
  private readonly relIndexBySig = new Map<string, number>();

  constructor(options: {
    bufId: number;
    coordinator: WalBufferCoordinator;
    relevantTables: Iterable<string>;
    pushdowns?: ReadonlyMap<string, TablePushdownPredicate>;
    params?: readonly unknown[];
    onExcludeTable?: (buf: BoundedSnapshotWalBuffer, tableKey: string) => void;
    onUnregister?: (buf: BoundedSnapshotWalBuffer) => void;
  }) {
    this.bufId = options.bufId;
    this.coordinator = options.coordinator;
    this.relevantTables = new Set(options.relevantTables);
    this.pushdowns = options.pushdowns;
    this.params = options.params ?? [];
    this.onExcludeTable = options.onExcludeTable;
    this.onUnregister = options.onUnregister;
  }

  public getRelevantTables(): ReadonlySet<string> {
    return this.relevantTables;
  }

  public getMaxSeenLsn(): bigint {
    return this.maxSeenLsn;
  }

  public noteSeenLsn(lsn: bigint): void {
    if (lsn > this.maxSeenLsn) {
      this.maxSeenLsn = lsn;
    }
  }

  public isOverflowed(): boolean {
    return this.overflowError !== null;
  }

  public getInMemoryBytes(): number {
    return this.inMemoryBytes;
  }

  public hasEntries(): boolean {
    return this.bufferedTxCount > 0;
  }

  public excludeTables(tables: Iterable<string>): void {
    for (const t of tables) {
      if (this.relevantTables.delete(t)) {
        this.onExcludeTable?.(this, t);
      }
    }
  }

  public throwIfOverflowed(): void {
    if (this.overflowError) {
      throw this.overflowError;
    }
  }

  public seedFrom(source: BoundedSnapshotWalBuffer): void {
    source.throwIfOverflowed();
    if (source.maxSeenLsn > this.maxSeenLsn) {
      this.maxSeenLsn = source.maxSeenLsn;
    }
    source.forEachTransaction((tx) => {
      this.push(tx);
    });
    this.throwIfOverflowed();
  }

  public push(
    tx: CommittedTransaction,
    coercedCache?: WeakMap<WalChange, PreCoercedChangeCache>
  ): void {
    if (tx.lsn > this.maxSeenLsn) {
      this.maxSeenLsn = tx.lsn;
    }
    if (
      this.overflowError !== null ||
      this.disposed ||
      this.relevantTables.size === 0 ||
      tx.changes.length === 0
    ) {
      return;
    }

    const filteredTx = this.filterTransaction(tx, coercedCache);
    if (!filteredTx) return;

    const estBytes = estimateFilteredTxBytes(filteredTx);
    const maxBufferBytes = this.coordinator.maxBufferBytes;
    const maxTotalBytes = this.coordinator.maxTotalBytes;

    if (this.totalBufferedBytes + estBytes > maxBufferBytes) {
      this.triggerOverflow(
        `Live query snapshot pending WAL buffer exceeded maxSnapshotWalBufferBytes (${maxBufferBytes} bytes)`
      );
      return;
    }

    while (this.coordinator.totalBufferedBytes + estBytes > maxTotalBytes) {
      let largestVictim: BoundedSnapshotWalBuffer | null = null;
      for (const cand of this.coordinator.activeBuffers.values()) {
        if (cand === this || cand.overflowError !== null || cand.disposed) {
          continue;
        }
        if (
          cand.totalBufferedBytes > this.totalBufferedBytes + estBytes &&
          (!largestVictim ||
            cand.totalBufferedBytes > largestVictim.totalBufferedBytes)
        ) {
          largestVictim = cand;
        }
      }
      if (!largestVictim) break;
      largestVictim.triggerOverflow(
        `Live query snapshot pending WAL buffer evicted to stay within maxTotalSnapshotWalBufferBytes (${maxTotalBytes} bytes)`
      );
    }

    if (this.coordinator.totalBufferedBytes + estBytes > maxTotalBytes) {
      this.triggerOverflow(
        `Live query snapshot pending WAL buffer exceeded maxTotalSnapshotWalBufferBytes (${maxTotalBytes} bytes)`
      );
      return;
    }

    const shouldSpill =
      this.coordinator.canSpill &&
      (this.spilled ||
        this.inMemoryBytes + estBytes > this.coordinator.spillThresholdBytes ||
        (this.coordinator.ivmStore.isPersistentDisk() &&
          this.coordinator.totalInMemoryBytes + estBytes >
            GLOBAL_IN_MEMORY_WAL_SPILL_CAP_BYTES));

    if (shouldSpill) {
      if (!this.spilled && !this.flushInMemoryToStore()) {
        return;
      }
      const payload = this.encodeTxForSpill(filteredTx);
      const payloadBytes = Buffer.byteLength(payload, "utf8");
      if (
        this.totalBufferedBytes + payloadBytes > maxBufferBytes ||
        this.coordinator.totalBufferedBytes + payloadBytes > maxTotalBytes
      ) {
        this.triggerOverflow(
          `Live query snapshot pending WAL buffer exceeded maxSnapshotWalBufferBytes (${maxBufferBytes} bytes)`
        );
        return;
      }
      try {
        this.coordinator.ivmStore.appendInflightWal(
          this.bufId,
          ++this.nextSeq,
          payload
        );
      } catch (err) {
        this.triggerOverflow(
          `Failed to spill snapshot pending WAL to SQLite: ${err instanceof Error ? err.message : String(err)}`
        );
        return;
      }
      this.totalBufferedBytes += payloadBytes;
      this.coordinator.totalBufferedBytes += payloadBytes;
      this.bufferedTxCount++;
      return;
    }

    this.inMemory.push({ tx: filteredTx, bytes: estBytes });
    this.inMemoryBytes += estBytes;
    this.totalBufferedBytes += estBytes;
    this.coordinator.totalInMemoryBytes += estBytes;
    this.coordinator.totalBufferedBytes += estBytes;
    this.bufferedTxCount++;
  }

  public forEachTransaction(fn: (tx: CommittedTransaction) => void): void {
    this.throwIfOverflowed();
    if (this.bufferedTxCount === 0) return;

    if (!this.spilled) {
      for (let i = 0; i < this.inMemory.length; i++) {
        fn(this.inMemory[i]!.tx);
      }
      return;
    }

    let cursorSeq = 0;
    while (true) {
      const page = this.coordinator.ivmStore.readInflightWalPage(
        this.bufId,
        cursorSeq,
        INFLIGHT_WAL_REPLAY_PAGE_SIZE
      );
      if (page.length === 0) break;
      for (let i = 0; i < page.length; i++) {
        const row = page[i]!;
        cursorSeq = row.seq;
        fn(this.decodeTxFromSpill(row.payload));
      }
      if (page.length < INFLIGHT_WAL_REPLAY_PAGE_SIZE) break;
    }
  }

  public triggerOverflow(message: string): void {
    if (!this.overflowError) {
      this.overflowError = new SnapshotWalBufferOverflowError(message);
    }
    this.onUnregister?.(this);
    this.releaseStorage();
  }

  public dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.onUnregister?.(this);
    this.coordinator.activeBuffers.delete(this.bufId);
    this.releaseStorage();
  }

  private releaseStorage(): void {
    if (this.inMemoryBytes > 0) {
      this.coordinator.totalInMemoryBytes = Math.max(
        0,
        this.coordinator.totalInMemoryBytes - this.inMemoryBytes
      );
      this.inMemoryBytes = 0;
    }
    if (this.totalBufferedBytes > 0) {
      this.coordinator.totalBufferedBytes = Math.max(
        0,
        this.coordinator.totalBufferedBytes - this.totalBufferedBytes
      );
      this.totalBufferedBytes = 0;
    }
    this.inMemory.length = 0;
    this.bufferedTxCount = 0;
    this.relTable.length = 0;
    this.relIndexBySig.clear();
    if (this.spilled) {
      this.spilled = false;
      try {
        this.coordinator.ivmStore.clearInflightWal(this.bufId);
      } catch {
        // Ignore secondary cleanup error if store is already closed
      }
    }
  }

  private flushInMemoryToStore(): boolean {
    const entries: Array<{ seq: number; payload: string }> = [];
    let diskBytes = 0;
    for (let i = 0; i < this.inMemory.length; i++) {
      const payload = this.encodeTxForSpill(this.inMemory[i]!.tx);
      diskBytes += Buffer.byteLength(payload, "utf8");
      entries.push({ seq: ++this.nextSeq, payload });
    }
    const deltaTotal = diskBytes - this.inMemoryBytes;
    if (
      this.totalBufferedBytes + deltaTotal > this.coordinator.maxBufferBytes ||
      this.coordinator.totalBufferedBytes + deltaTotal >
        this.coordinator.maxTotalBytes
    ) {
      this.triggerOverflow(
        `Live query snapshot pending WAL buffer exceeded maxSnapshotWalBufferBytes (${this.coordinator.maxBufferBytes} bytes)`
      );
      return false;
    }
    try {
      if (entries.length > 0) {
        this.coordinator.ivmStore.appendInflightWalBatch(this.bufId, entries);
      }
    } catch (err) {
      this.triggerOverflow(
        `Failed to spill snapshot pending WAL to SQLite: ${err instanceof Error ? err.message : String(err)}`
      );
      return false;
    }
    this.coordinator.totalInMemoryBytes = Math.max(
      0,
      this.coordinator.totalInMemoryBytes - this.inMemoryBytes
    );
    this.coordinator.totalBufferedBytes = Math.max(
      0,
      this.coordinator.totalBufferedBytes + deltaTotal
    );
    this.totalBufferedBytes = Math.max(0, this.totalBufferedBytes + deltaTotal);
    this.inMemoryBytes = 0;
    this.inMemory.length = 0;
    this.spilled = true;
    return true;
  }

  private getRowGate(
    tableKey: string,
    relation: RelationInfo
  ): CompiledRowGate | null {
    if (!this.pushdowns) return null;
    if (this.gateCacheByRelRef.has(relation)) {
      return this.gateCacheByRelRef.get(relation) ?? null;
    }
    const pushdown = this.pushdowns.get(tableKey);
    let gate: CompiledRowGate | null = null;
    if (pushdown && pushdown.astConjuncts.length > 0) {
      try {
        gate = compileTableRowGate(pushdown, relation, this.params);
      } catch {
        gate = null;
      }
    }
    this.gateCacheByRelRef.set(relation, gate);
    return gate;
  }

  private safeEvalGate(gate: CompiledRowGate, row: RowData): boolean {
    try {
      return gate(row);
    } catch {
      return true;
    }
  }

  private filterTransaction(
    tx: CommittedTransaction,
    coercedCache?: WeakMap<WalChange, PreCoercedChangeCache>
  ): CommittedTransaction | null {
    let hasTableMatch = false;
    for (let i = 0; i < tx.changes.length; i++) {
      const c = tx.changes[i]!;
      if (c.kind === "truncate") {
        for (let j = 0; j < c.relations.length; j++) {
          const r = c.relations[j]!;
          if (this.relevantTables.has(`${r.schema}.${r.table}`)) {
            hasTableMatch = true;
            break;
          }
        }
      } else if (
        this.relevantTables.has(`${c.relation.schema}.${c.relation.table}`)
      ) {
        hasTableMatch = true;
      }
      if (hasTableMatch) break;
    }
    if (!hasTableMatch) return null;

    const filteredChanges: WalChange[] = [];
    let sawAcceptedOnTable: Set<string> | null = null;

    for (let i = 0; i < tx.changes.length; i++) {
      const c = tx.changes[i]!;
      if (c.kind === "truncate") {
        const matchingRels = c.relations.filter((r) =>
          this.relevantTables.has(`${r.schema}.${r.table}`)
        );
        if (matchingRels.length === 0) continue;
        if (!sawAcceptedOnTable) sawAcceptedOnTable = new Set();
        for (const r of matchingRels) {
          sawAcceptedOnTable.add(`${r.schema}.${r.table}`);
        }
        filteredChanges.push(
          matchingRels.length === c.relations.length
            ? c
            : { ...c, relations: matchingRels }
        );
        continue;
      }

      const tKey = `${c.relation.schema}.${c.relation.table}`;
      if (!this.relevantTables.has(tKey)) continue;

      const gate = this.getRowGate(tKey, c.relation);
      if (gate !== null) {
        if (c.kind === "insert") {
          const cache = getOrCreateCoercedCacheEntry(coercedCache, c);
          const coercedNew = getCoercedNewRow(c, c.relation, cache);
          if (!this.safeEvalGate(gate, coercedNew)) continue;
        } else if (!sawAcceptedOnTable?.has(tKey)) {
          if (c.kind === "delete" && c.oldRow) {
            const cache = getOrCreateCoercedCacheEntry(coercedCache, c);
            const coercedOld = getCoercedOldRow(c, c.relation, cache)!;
            if (!this.safeEvalGate(gate, coercedOld)) continue;
          } else if (
            c.kind === "update" &&
            c.oldRow &&
            c.unchangedToastColumns.size === 0
          ) {
            const cache = getOrCreateCoercedCacheEntry(coercedCache, c);
            const coercedOld = getCoercedOldRow(c, c.relation, cache)!;
            const coercedNew = getCoercedNewRow(c, c.relation, cache);
            if (
              !this.safeEvalGate(gate, coercedOld) &&
              !this.safeEvalGate(gate, coercedNew)
            ) {
              continue;
            }
          }
        }
      }

      if (!sawAcceptedOnTable) sawAcceptedOnTable = new Set();
      sawAcceptedOnTable.add(tKey);
      filteredChanges.push(c);
    }

    if (filteredChanges.length === 0) return null;
    if (filteredChanges.length === tx.changes.length) return tx;
    return {
      xid: tx.xid,
      lsn: tx.lsn,
      commitTimestampUs: tx.commitTimestampUs,
      changes: filteredChanges,
    };
  }

  private internRelation(rel: RelationInfo): number {
    const byRef = this.relIndexByRef.get(rel);
    if (byRef !== undefined) return byRef;
    let sig = `${rel.oid}:${rel.schema}.${rel.table}:${rel.replicaIdentity}:`;
    for (let i = 0; i < rel.columns.length; i++) {
      const col = rel.columns[i]!;
      sig += `${col.name}:${col.typeOid}:${col.isKey ? 1 : 0};`;
    }
    const bySig = this.relIndexBySig.get(sig);
    if (bySig !== undefined) {
      this.relIndexByRef.set(rel, bySig);
      return bySig;
    }
    const idx = this.relTable.length;
    this.relTable.push(rel);
    this.relIndexByRef.set(rel, idx);
    this.relIndexBySig.set(sig, idx);
    return idx;
  }

  private encodeTxForSpill(tx: CommittedTransaction): string {
    const encodedChanges: SerializedSpillChange[] = new Array(
      tx.changes.length
    );
    for (let i = 0; i < tx.changes.length; i++) {
      const c = tx.changes[i]!;
      if (c.kind === "insert") {
        encodedChanges[i] = ["i", this.internRelation(c.relation), c.newRow];
      } else if (c.kind === "delete") {
        encodedChanges[i] = [
          "d",
          this.internRelation(c.relation),
          c.oldRow,
          c.keyRow,
        ];
      } else if (c.kind === "update") {
        encodedChanges[i] = [
          "u",
          this.internRelation(c.relation),
          c.oldRow,
          c.keyRow,
          c.newRow,
          [...c.unchangedToastColumns],
        ];
      } else {
        encodedChanges[i] = [
          "t",
          c.relations.map((r) => this.internRelation(r)),
          c.cascade,
          c.restartIdentity,
        ];
      }
    }
    const payload: SerializedSpillTx = {
      x: tx.xid,
      l: tx.lsn.toString(10),
      t: tx.commitTimestampUs.toString(10),
      c: encodedChanges,
    };
    return encodeIvmValue(payload);
  }

  private decodeTxFromSpill(json: string): CommittedTransaction {
    const parsed = decodeIvmValue<SerializedSpillTx>(json);
    const changes: WalChange[] = new Array(parsed.c.length);
    for (let i = 0; i < parsed.c.length; i++) {
      const item = parsed.c[i]!;
      if (item[0] === "i") {
        changes[i] = {
          kind: "insert",
          relation: this.relTable[item[1]]!,
          newRow: item[2],
        };
      } else if (item[0] === "d") {
        changes[i] = {
          kind: "delete",
          relation: this.relTable[item[1]]!,
          oldRow: item[2],
          keyRow: item[3],
        };
      } else if (item[0] === "u") {
        changes[i] = {
          kind: "update",
          relation: this.relTable[item[1]]!,
          oldRow: item[2],
          keyRow: item[3],
          newRow: item[4],
          unchangedToastColumns: new Set(item[5]),
        };
      } else {
        changes[i] = {
          kind: "truncate",
          relations: item[1].map((idx) => this.relTable[idx]!),
          cascade: item[2],
          restartIdentity: item[3],
        };
      }
    }
    return {
      xid: parsed.x,
      lsn: BigInt(parsed.l),
      commitTimestampUs: BigInt(parsed.t),
      changes,
    };
  }
}

class LiveQuerySnapshotSupersededError extends Error {
  constructor() {
    super("Live query snapshot superseded by replication slot reset");
  }
}

/**
 * Whether a table joined (`grown`) or left (`shrunk`) the tree below a tracked table
 * between two catalog reads of it.
 */
function hierarchyChange(
  before: RelationInfo,
  after: RelationInfo
): "grown" | "shrunk" | null {
  const was = new Set((before.children ?? []).map((c) => `${c.schema}.${c.table}`));
  const now = new Set((after.children ?? []).map((c) => `${c.schema}.${c.table}`));
  for (const k of now) if (!was.has(k)) return "grown";
  for (const k of was) if (!now.has(k)) return "shrunk";
  return null;
}

function hierarchyChangeReason(key: string, change: "grown" | "shrunk"): string {
  return change === "grown"
    ? `A table joined referenced table "${key}" (a new partition or child)`
    : `A table left referenced table "${key}" (a detached or dropped partition or child)`;
}

export class LiveQueryManager {
  private readonly store: ShapeLogStore;
  private readonly ivmStore: SqliteIvmStateStore;
  private readonly ownsIvmStore: boolean;
  private readonly deferPublicationRestore: boolean;
  private readonly rehydrateMode: "persisted" | "resnapshot";
  private readonly snapshotBatchSize: number;
  private readonly idleQueryTtlMs?: number;
  private readonly abandonedQueryTtlMs?: number;
  private readonly maxActiveQueries?: number;
  private readonly autoCompactThreshold: number;
  private readonly autoCompactKeepTail: number;
  private readonly maxConcurrentSnapshots: number;
  private readonly maxPersistedQueries: number;
  private readonly maxPersistedQueriesPerPrincipal: number;
  private readonly maxQueryWorkBudget?: number;
  private readonly snapshotProvider: SnapshotProvider;
  private readonly publicationManager?: PublicationManager;
  private readonly defaultSchema: string;
  private readonly chunkBytesThreshold?: number;
  private readonly onQueryError?: (handle: string, error: Error) => void;

  private readonly byHandle = new Map<string, LiveQueryInstance>();
  private readonly byQueryKey = new Map<string, LiveQueryInstance>();
  private readonly pushdownsByHandle = new Map<
    string,
    ReadonlyMap<string, TablePushdownPredicate>
  >();
  private readonly inflightCreates = new Map<
    string,
    Promise<LiveQueryInstance>
  >();
  private readonly inflightWakes = new Map<string, Promise<void>>();
  /** Table `"schema.table"` -> `O(1)` equality partition router + unpartitioned fallback! */
  private readonly tableRouters = new Map<string, LiveTableRouter>();
  /**
   * Tables live queries read whose rows are stored in other tables: partitioned tables and
   * tables others inherit from (`"schema.table"` -> catalog relation listing every table
   * below it). Postgres replicates a row under the table it is stored in (a partition, a
   * child), never under the table a query names, so `applyTransaction` copies each such
   * change onto every table here above it (#118).
   */
  private readonly hierarchyRoots = new Map<string, RelationInfo>();
  /** `"schema.table"` of a partition or child table -> the tracked tables above it. */
  private readonly rootsByChild = new Map<string, Set<string>>();
  /**
   * Live queries being created that read a tracked table but have no WAL buffer yet (they
   * are still registering with the publication): they keep it tracked meanwhile.
   */
  private readonly hierarchyPendingUsers = new Map<string, number>();
  /**
   * Counts the times live queries on a table were dropped because the table changed under
   * them; a query being created starts over when it moves before its WAL buffer exists.
   */
  private readonly tableDropGeneration = new Map<string, number>();
  private readonly instanceTableEqBinding = new Map<
    string,
    Map<string, { col: string; valKey: string }>
  >();
  /** Cross-query shared parameter-free right-hand equijoin B-trees (`sharedHandle -> entry`). */
  private readonly activeSharedJoins = new Map<string, SharedRightJoinEntry>();
  private readonly sharedJoinsByTable = new Map<
    string,
    Set<SharedRightJoinEntry>
  >();
  private readonly inflightSharedJoinInits = new Map<
    string,
    Promise<SharedRightJoinEntry>
  >();
  private readonly instanceSharedHandles = new Map<string, Set<string>>();
  private nextWalBufferId = 1;
  private readonly inFlightWalBuffers = new Map<
    number,
    BoundedSnapshotWalBuffer
  >();
  private readonly inFlightWalBuffersByTable = new Map<
    string,
    Set<BoundedSnapshotWalBuffer>
  >();
  private readonly walBufferCoordinator: WalBufferCoordinator;
  /**
   * Queries currently streaming Phase-2 private-table snapshot batches against an already-populated
   * `SharedRightJoinEntry`. Concurrent WAL commits on the shared right-hand table push `A_partial ⋈ ΔB`
   * directly into these circuits in `O(1)` without blocking WAL ingestion on snapshot network I/O!
   */
  private readonly inFlightPhase2ByHandle = new Map<
    string,
    { inst: LiveQueryInstance; error: Error | null }
  >();
  private readonly ownerByHandle = new Map<string, string>();
  private readonly handlesByPrincipal = new Map<string, Set<string>>();
  private readonly inflightCreatesByPrincipal = new Map<string, number>();
  private readonly knownRelations = new Map<number, RelationInfo>();
  private readonly knownRelationsByName = new Map<string, RelationInfo>();
  private readonly pendingPublicationRels = new Map<
    string,
    { rels: PublishedRelation[]; fromPersistedIvm: boolean }
  >();
  private assembler: PgOutputTransactionAssembler | null = null;
  private globalLastSeenLsn = 0n;
  private resetEpoch = 0;
  private draining = false;
  private rehydratedPromise: Promise<void> | null = null;
  private idleSweepTimer: ReturnType<typeof setInterval> | null = null;
  private closed = false;

  constructor(options: LiveQueryManagerOptions) {
    this.store = options.store;
    this.deferPublicationRestore = Boolean(options.deferPublicationRestore);
    if (options.ivmStore) {
      this.ivmStore = options.ivmStore;
      this.ownsIvmStore = false;
    } else if (options.ivmSqlitePath) {
      this.ivmStore = new SqliteIvmStateStore(options.ivmSqlitePath);
      this.ownsIvmStore = true;
    } else {
      const maybeShared = (
        options.store as unknown as {
          getSharedSqliteHandle?: () => SharedSqliteDatabase;
        }
      ).getSharedSqliteHandle?.();
      if (maybeShared) {
        this.ivmStore = new SqliteIvmStateStore(maybeShared);
        this.ownsIvmStore = true;
      } else {
        this.ivmStore = new SqliteIvmStateStore(":memory:");
        this.ownsIvmStore = true;
      }
    }
    this.rehydrateMode =
      options.rehydrateMode ??
      (this.ivmStore.isPersistentDisk() ? "persisted" : "resnapshot");
    this.snapshotBatchSize =
      options.snapshotBatchSize ?? DEFAULT_SNAPSHOT_BATCH_SIZE;
    this.idleQueryTtlMs = options.idleQueryTtlMs;
    this.abandonedQueryTtlMs = options.abandonedQueryTtlMs;
    this.maxActiveQueries = options.maxActiveQueries;
    this.autoCompactThreshold =
      options.autoCompactThreshold ?? DEFAULT_LIVE_AUTO_COMPACT_THRESHOLD;
    this.autoCompactKeepTail =
      options.autoCompactKeepTail ??
      (this.autoCompactThreshold > 0
        ? Math.min(
            DEFAULT_LIVE_AUTO_COMPACT_KEEP_TAIL,
            Math.max(1, Math.floor(this.autoCompactThreshold / 5))
          )
        : 0);
    this.maxConcurrentSnapshots =
      options.maxConcurrentSnapshots ?? DEFAULT_MAX_CONCURRENT_SNAPSHOTS;
    this.maxPersistedQueries =
      options.maxPersistedQueries ?? DEFAULT_MAX_PERSISTED_QUERIES;
    this.maxPersistedQueriesPerPrincipal =
      options.maxPersistedQueriesPerPrincipal ??
      DEFAULT_MAX_PERSISTED_QUERIES_PER_PRINCIPAL;
    this.maxQueryWorkBudget = options.maxQueryWorkBudget;
    this.snapshotProvider = options.snapshotProvider;
    this.publicationManager = options.publicationManager;
    this.defaultSchema = options.defaultSchema ?? "public";
    this.chunkBytesThreshold = options.chunkBytesThreshold;
    this.onQueryError = options.onQueryError;
    const isDiskIvm = this.ivmStore.isPersistentDisk();
    const maxBufferBytes =
      options.maxSnapshotWalBufferBytes ??
      (isDiskIvm
        ? DEFAULT_DISK_MAX_SNAPSHOT_WAL_BYTES
        : DEFAULT_MEM_MAX_SNAPSHOT_WAL_BYTES);
    const maxTotalBytes =
      options.maxTotalSnapshotWalBufferBytes ??
      Math.max(
        maxBufferBytes,
        isDiskIvm
          ? DEFAULT_DISK_MAX_TOTAL_SNAPSHOT_WAL_BYTES
          : DEFAULT_MEM_MAX_TOTAL_SNAPSHOT_WAL_BYTES
      );
    this.walBufferCoordinator = {
      ivmStore: this.ivmStore,
      activeBuffers: this.inFlightWalBuffers,
      maxBufferBytes,
      maxTotalBytes,
      spillThresholdBytes:
        options.snapshotWalSpillThresholdBytes ??
        DEFAULT_SNAPSHOT_WAL_SPILL_BYTES,
      canSpill:
        isDiskIvm || options.snapshotWalSpillThresholdBytes !== undefined,
      totalInMemoryBytes: 0,
      totalBufferedBytes: 0,
    };
    recoverInterruptedSnapshotRewrites(this.store);
    this.globalLastSeenLsn = this.store.getLastAppliedLsn();

    const activeTtls = [this.idleQueryTtlMs, this.abandonedQueryTtlMs].filter(
      (t): t is number => t !== undefined && t > 0
    );
    if (activeTtls.length > 0) {
      const minTtl = Math.min(...activeTtls);
      const intervalMs = Math.max(50, Math.min(30_000, Math.floor(minTtl / 2)));
      this.idleSweepTimer = setInterval(() => {
        if (this.abandonedQueryTtlMs !== undefined && this.abandonedQueryTtlMs > 0) {
          this.evictAbandonedQueries();
        }
        if (this.idleQueryTtlMs !== undefined && this.idleQueryTtlMs > 0) {
          this.hibernateIdleQueries();
        }
      }, intervalMs);
      this.idleSweepTimer.unref?.();
    }
  }

  public getIvmStore(): SqliteIvmStateStore {
    return this.ivmStore;
  }

  public getPushdownPredicates(
    handle: string
  ): ReadonlyMap<string, TablePushdownPredicate> | undefined {
    return this.pushdownsByHandle.get(handle);
  }

  public getInFlightWalBufferStats(): {
    activeBuffers: number;
    totalInMemoryBytes: number;
    totalBufferedBytes: number;
  } {
    return {
      activeBuffers: this.inFlightWalBuffers.size,
      totalInMemoryBytes: this.walBufferCoordinator.totalInMemoryBytes,
      totalBufferedBytes: this.walBufferCoordinator.totalBufferedBytes,
    };
  }

  private registerInFlightWalBuffer(buf: BoundedSnapshotWalBuffer): void {
    this.inFlightWalBuffers.set(buf.bufId, buf);
    for (const tKey of buf.getRelevantTables()) {
      let bucket = this.inFlightWalBuffersByTable.get(tKey);
      if (!bucket) {
        bucket = new Set();
        this.inFlightWalBuffersByTable.set(tKey, bucket);
      }
      bucket.add(buf);
    }
  }

  private detachWalBufferFromTable(
    buf: BoundedSnapshotWalBuffer,
    tKey: string
  ): void {
    const bucket = this.inFlightWalBuffersByTable.get(tKey);
    if (bucket) {
      bucket.delete(buf);
      if (bucket.size === 0) {
        this.inFlightWalBuffersByTable.delete(tKey);
      }
    }
  }

  private unregisterInFlightWalBuffer(buf: BoundedSnapshotWalBuffer): void {
    if (!this.inFlightWalBuffers.has(buf.bufId)) return;
    if (!buf.isOverflowed()) {
      buf.noteSeenLsn(this.globalLastSeenLsn);
    }
    this.inFlightWalBuffers.delete(buf.bufId);
    for (const tKey of buf.getRelevantTables()) {
      this.detachWalBufferFromTable(buf, tKey);
    }
  }

  private createInFlightWalBuffer(
    relevantTables: Iterable<string>,
    pushdowns?: ReadonlyMap<string, TablePushdownPredicate>,
    params?: readonly unknown[],
    register = true
  ): BoundedSnapshotWalBuffer {
    const bufId = this.nextWalBufferId++;
    const buf = new BoundedSnapshotWalBuffer({
      bufId,
      coordinator: this.walBufferCoordinator,
      relevantTables,
      pushdowns,
      params,
      onExcludeTable: (b, tKey) => this.detachWalBufferFromTable(b, tKey),
      onUnregister: (b) => this.unregisterInFlightWalBuffer(b),
    });
    if (register) {
      this.registerInFlightWalBuffer(buf);
    }
    return buf;
  }

  public get isDraining(): boolean {
    return this.draining;
  }

  /**
   * Marks the manager as draining and wakes all active long-poll / SSE waiters so
   * in-flight live requests close cleanly at their current offset during `server.stop()`.
   */
  public drainLiveRequests(): void {
    this.draining = true;
    for (const inst of this.byHandle.values()) {
      inst.releaseWaiters();
    }
  }

  public close(): void {
    this.closed = true;
    if (this.idleSweepTimer) {
      clearInterval(this.idleSweepTimer);
      this.idleSweepTimer = null;
    }
    for (const buf of [...this.inFlightWalBuffers.values()]) {
      buf.dispose();
    }
    if (this.ownsIvmStore) {
      this.ivmStore.close();
    }
  }

  /**
   * Rehydrates any persisted `lq-*` live queries from `ShapeLogStore` / `SqliteIvmStateStore` on startup.
   */
  public async ensureRehydrated(): Promise<void> {
    if (!this.rehydratedPromise) {
      this.rehydratedPromise = this.rehydratePersistedQueries().catch((err) => {
        this.rehydratedPromise = null;
        throw err;
      });
    }
    await this.rehydratedPromise;
  }

  /**
   * Re-registers rehydrated live queries on `PublicationManager` and invalidates/drops
   * any zero-resnapshot persisted query whose table left the publication or changed OID
   * while the server was down.
   */
  public async restorePublication(
    preloadedTables?: ReadonlyArray<{
      oid: number;
      schema: string;
      table: string;
    }>
  ): Promise<void> {
    const pm = this.publicationManager;
    if (!pm || this.pendingPublicationRels.size === 0) return;

    const rawTables =
      preloadedTables ??
      (typeof pm.getPublicationTables === "function"
        ? await pm.getPublicationTables()
        : null);
    const publishedByName = rawTables
      ? new Map(rawTables.map((t) => [`${t.schema}.${t.table}`, t]))
      : null;

    const toAdd: Array<Promise<void>> = [];
    for (const [handle, pending] of [...this.pendingPublicationRels.entries()]) {
      const inst = this.byHandle.get(handle);
      if (!inst || inst.isInvalidated()) {
        this.pendingPublicationRels.delete(handle);
        continue;
      }

      if (publishedByName && pending.fromPersistedIvm) {
        const missingOrRecreated = pending.rels.some((rel) => {
          const pub = publishedByName.get(`${rel.schema}.${rel.table}`);
          if (!pub) return true;
          return rel.oid > 0 && pub.oid > 0 && pub.oid !== rel.oid;
        });
        if (missingOrRecreated) {
          this.pendingPublicationRels.delete(handle);
          this.unregisterInstance(inst);
          inst.invalidate();
          this.store.deleteShape(handle);
          continue;
        }
      }

      toAdd.push(
        pm.addShape(handle, pending.rels).then(() => {
          this.pendingPublicationRels.delete(handle);
        })
      );
    }

    if (toAdd.length > 0) {
      await Promise.all(toAdd);
    }
  }

  public getGlobalLastSeenLsn(): bigint {
    const storeLsn = this.store.getLastAppliedLsn();
    return storeLsn > this.globalLastSeenLsn ? storeLsn : this.globalLastSeenLsn;
  }

  public getByHandle(handle: string): LiveQueryInstance | undefined {
    return this.byHandle.get(handle);
  }

  public listActiveHandles(): string[] {
    return [...this.byHandle.values()]
      .filter((inst) => !inst.isHibernated() && !inst.isInvalidated())
      .map((inst) => inst.handle);
  }

  public listHibernatedHandles(): string[] {
    return [...this.byHandle.values()]
      .filter((inst) => inst.isHibernated() && !inst.isInvalidated())
      .map((inst) => inst.handle);
  }

  public listAllHandles(): string[] {
    return [...this.byHandle.keys()];
  }

  /**
   * Hibernates a specific idle query handle (returns `false` if active waiters are attached).
   */
  public hibernateQuery(handle: string): boolean {
    const inst = this.byHandle.get(handle);
    if (!inst) return false;
    return this.hibernateInstanceInternal(inst);
  }

  /**
   * Hibernates all queries with `0` active waiters that haven't been accessed within `idleQueryTtlMs`
   * (or immediately if `idleQueryTtlMs` is omitted / `0` when invoked manually with `nowMs`).
   */
  public hibernateIdleQueries(nowMs = Date.now()): number {
    if (this.closed) return 0;
    const ttl = this.idleQueryTtlMs ?? 0;
    let count = 0;
    for (const inst of this.byHandle.values()) {
      if (
        inst.isHibernated() ||
        inst.isInvalidated() ||
        inst.hasActiveConsumers() ||
        this.inflightWakes.has(inst.handle)
      ) {
        continue;
      }
      if (nowMs - inst.getLastAccessedAtMs() >= ttl) {
        if (this.hibernateInstanceInternal(inst)) {
          count++;
        }
      }
    }
    return count;
  }

  /**
   * Permanently evicts abandoned queries (with `0` active waiters) that haven't been accessed
   * within `abandonedQueryTtlMs` (or `ttlOverrideMs`), deleting both IVM B-trees and `ShapeLogStore`
   * disk logs/rows. Reconnecting clients cleanly receive `409 must-refetch` with a fresh handle.
   */
  public evictAbandonedQueries(
    nowMs = Date.now(),
    ttlOverrideMs?: number
  ): number {
    if (this.closed) return 0;
    const ttl = ttlOverrideMs ?? this.abandonedQueryTtlMs;
    if (ttl === undefined || ttl < 0) return 0;
    let evicted = 0;
    for (const inst of [...this.byHandle.values()]) {
      if (
        inst.isInvalidated() ||
        inst.hasActiveConsumers() ||
        this.inflightWakes.has(inst.handle)
      ) {
        continue;
      }
      if (nowMs - inst.getLastAccessedAtMs() >= ttl) {
        this.unregisterInstance(inst);
        inst.invalidate();
        this.store.deleteShape(inst.handle);
        evicted++;
      }
    }
    return evicted;
  }

  /**
   * Compacts `ShapeLogStore` delta history for a single live query handle.
   */
  public compactQuery(
    handle: string,
    options?: CompactionOptions
  ): CompactionStats | null {
    const inst = this.byHandle.get(handle);
    if (!inst || inst.isInvalidated()) return null;
    return inst.compact(options);
  }

  /**
   * Compacts `ShapeLogStore` delta history across all non-invalidated live queries.
   */
  public compactAll(options?: CompactionOptions): number {
    let totalRemoved = 0;
    for (const inst of this.byHandle.values()) {
      if (inst.isInvalidated()) continue;
      try {
        const stats = inst.compact(options);
        totalRemoved += stats.removedEntries;
      } catch (err) {
        this.isolateQueryError(
          inst,
          err instanceof Error ? err : new Error(String(err))
        );
      }
    }
    return totalRemoved;
  }

  /**
   * Resolves or creates a shared `LiveQueryInstance` for `(sql, params)`.
   * Transparently wakes hibernated instances without changing `handle` or emitting `409`!
   */
  public async getOrCreateQuery(
    req: SubscribeLiveQueryRequest
  ): Promise<SubscribeLiveQueryResult> {
    await this.ensureRehydrated();
    await ensurePgParserLoaded();

    const params = req.params ?? [];
    const queryKey = computeLiveQueryKey(req.sql, params, this.defaultSchema);

    if (req.handle) {
      const existingByHandle = this.byHandle.get(req.handle);
      if (
        existingByHandle &&
        !existingByHandle.isInvalidated() &&
        (existingByHandle.queryKey === queryKey ||
          existingByHandle.queryKey ===
            computeLegacyRawLiveQueryKey(req.sql, params, this.defaultSchema))
      ) {
        existingByHandle.touch();
        if (existingByHandle.isHibernated()) {
          await this.wakeHibernatedInstance(existingByHandle);
          existingByHandle.touch();
        }
        this.bindPrincipalToHandle(existingByHandle.handle, req.principalId);
        this.enforceMaxActiveQueries(existingByHandle.handle);
        return { instance: existingByHandle, handleStale: false };
      }
      // Handle was invalidated, deleted, or belongs to a different query -> create/get fresh & flag 409!
      const fresh = await this.ensureInstanceForKey(
        queryKey,
        req.sql,
        params,
        req.principalId
      );
      fresh.touch();
      this.bindPrincipalToHandle(fresh.handle, req.principalId);
      this.enforceMaxActiveQueries(fresh.handle);
      return { instance: fresh, handleStale: true };
    }

    const active = this.byQueryKey.get(queryKey);
    if (active && !active.isInvalidated()) {
      active.touch();
      if (active.isHibernated()) {
        await this.wakeHibernatedInstance(active);
        active.touch();
      }
      this.bindPrincipalToHandle(active.handle, req.principalId);
      this.enforceMaxActiveQueries(active.handle);
      return { instance: active, handleStale: false };
    }

    const created = await this.ensureInstanceForKey(
      queryKey,
      req.sql,
      params,
      req.principalId
    );
    created.touch();
    this.bindPrincipalToHandle(created.handle, req.principalId);
    this.enforceMaxActiveQueries(created.handle);
    return { instance: created, handleStale: false };
  }

  public async deleteQuery(handle: string): Promise<boolean> {
    const inst = this.byHandle.get(handle);
    if (!inst) return false;
    this.hardEvictInstance(inst);
    return true;
  }

  /**
   * Applies an atomic committed WAL transaction across only the `LiveQueryInstance`s
   * matching `O(1)` equality partition buckets, `O(1)` reverse shared-join key subscribers,
   * or unpartitioned fallbacks — coercing each WAL row at most **once** per transaction
   * and isolating per-query errors.
   */
  public async applyTransaction(rawTx: CommittedTransaction): Promise<void> {
    if (rawTx.lsn > this.globalLastSeenLsn) {
      this.globalLastSeenLsn = rawTx.lsn;
    }
    const { tx, truncatedRoots } = this.expandHierarchyChanges(rawTx);
    if (truncatedRoots) this.invalidateTruncatedRoots(truncatedRoots);

    const coercedCache = new WeakMap<WalChange, PreCoercedChangeCache>();
    const affected = new Set<LiveQueryInstance>();
    const affectedInFlightPhase2 = new Set<{
      inst: LiveQueryInstance;
      error: Error | null;
    }>();
    const failing: Array<{ inst: LiveQueryInstance; err: Error }> = [];

    this.ivmStore.runInLazyBatch(() => {
      if (this.inFlightWalBuffersByTable.size > 0 && tx.changes.length > 0) {
        const matchingWalBuffers = new Set<BoundedSnapshotWalBuffer>();
        for (const change of tx.changes) {
          if (change.kind === "truncate") {
            for (const rel of change.relations) {
              const bucket = this.inFlightWalBuffersByTable.get(
                `${rel.schema}.${rel.table}`
              );
              if (bucket) {
                for (const buf of bucket) matchingWalBuffers.add(buf);
              }
            }
          } else {
            const bucket = this.inFlightWalBuffersByTable.get(
              `${change.relation.schema}.${change.relation.table}`
            );
            if (bucket) {
              for (const buf of bucket) matchingWalBuffers.add(buf);
            }
          }
        }
        for (const buf of matchingWalBuffers) {
          buf.push(tx, coercedCache);
        }
      }

      // 1. Cross-Query Shared Right Join Pass:
      // Build `deltaB` ONCE per shared right join (updating `(sharedHandle)` base rows),
      // look up ONLY the tenant handles whose private `indexA` currently holds a matching join key,
      // and hold `(sharedHandle, 0)` at `B_old` until all `affected` instances finish `graph.run()`!
      const externalSharedDeltas = new Map<
        string,
        Map<string, DeltaBucket<string, [string, TupleValues]>>
      >();
      const touchedSharedEntries = new Set<SharedRightJoinEntry>();

      if (this.sharedJoinsByTable.size > 0) {
        for (const change of tx.changes) {
          if (change.kind === "truncate") {
            for (const rel of change.relations) {
              const entries = this.sharedJoinsByTable.get(
                `${rel.schema}.${rel.table}`
              );
              if (entries) {
                for (const e of entries) touchedSharedEntries.add(e);
              }
            }
          } else {
            const entries = this.sharedJoinsByTable.get(
              `${change.relation.schema}.${change.relation.table}`
            );
            if (entries) {
              let cacheEntry = coercedCache.get(change);
              if (!cacheEntry) {
                cacheEntry = {};
                coercedCache.set(change, cacheEntry);
              }
              for (const e of entries) touchedSharedEntries.add(e);
            }
          }
        }
      }

      const activeSharedEntriesForTx: SharedRightJoinEntry[] = [];
      for (const entry of touchedSharedEntries) {
        if (!this.shouldApplyTxToSharedEntry(tx, entry)) continue;
        activeSharedEntriesForTx.push(entry);
        const deltaB = this.buildSharedJoinDeltaForTx(entry, tx, coercedCache);
        if (deltaB.size > 0) {
          externalSharedDeltas.set(entry.sharedHandle, deltaB);
          const subHandles = this.ivmStore.getSharedKeySubscribers(
            entry.sharedHandle,
            deltaB.keys()
          );
          for (const qh of subHandles) {
            if (!entry.refHandles.has(qh)) continue;
            const inFlightState = this.inFlightPhase2ByHandle.get(qh);
            if (
              inFlightState &&
              inFlightState.error === null &&
              !inFlightState.inst.isInvalidated()
            ) {
              affectedInFlightPhase2.add(inFlightState);
              continue;
            }
            const subInst = this.byHandle.get(qh);
            if (
              subInst &&
              !subInst.isInvalidated() &&
              !subInst.isHibernated()
            ) {
              affected.add(subInst);
            }
          }
        }
      }

      // 2. Private / Partitioned Base-Table Router Pass:
      for (const change of tx.changes) {
        if (change.kind === "truncate") {
          for (const rel of change.relations) {
            const tKey = `${rel.schema}.${rel.table}`;
            const router = this.tableRouters.get(tKey);
            if (router) {
              for (const inst of router.all) {
                if (!inst.getSharedRightTables().has(tKey)) {
                  affected.add(inst);
                }
              }
            }
          }
          continue;
        }

        const rel = change.relation;
        const router = this.tableRouters.get(`${rel.schema}.${rel.table}`);
        if (!router) continue;
        for (const inst of router.all) {
          if (inst.isHibernated() && !inst.isDirtyWhileHibernated()) {
            affected.add(inst);
          }
        }
        if (router.unpartitioned.size === 0 && router.equalityIndex.size === 0) {
          continue;
        }

        let cacheEntry = coercedCache.get(change);
        if (!cacheEntry) {
          cacheEntry = {};
          coercedCache.set(change, cacheEntry);
        }

        for (const inst of router.unpartitioned) {
          affected.add(inst);
        }

        if (router.equalityIndex.size > 0) {
          this.collectPartitionedCandidates(
            router,
            change,
            rel,
            cacheEntry,
            affected
          );
        }
      }

      // 3. Execute ONLY the `affected` query circuits while `(sharedHandle, 0)` still holds `B_old`,
      //    then commit `externalSharedDeltas` ONCE in `finally`!
      try {
        const sharedDeltasArg =
          externalSharedDeltas.size > 0 ? externalSharedDeltas : undefined;
        for (const inst of affected) {
          if (inst.isInvalidated()) continue;
          try {
            inst.applyTransaction(tx, coercedCache, sharedDeltasArg);
          } catch (err) {
            failing.push({
              inst,
              err: err instanceof Error ? err : new Error(String(err)),
            });
          }
        }
        if (sharedDeltasArg && affectedInFlightPhase2.size > 0) {
          for (const state of affectedInFlightPhase2) {
            if (state.error !== null || state.inst.isInvalidated()) continue;
            try {
              state.inst.applyInFlightSharedJoinDeltas(
                tx.lsn,
                sharedDeltasArg
              );
            } catch (err) {
              state.error =
                err instanceof Error ? err : new Error(String(err));
            }
          }
        }
      } finally {
        for (const [sharedHandle, deltaB] of externalSharedDeltas) {
          this.ivmStore.commitSharedDeltaMap(sharedHandle, deltaB);
        }
        if (tx.lsn > 0n) {
          for (const entry of activeSharedEntriesForTx) {
            if (tx.lsn > entry.lastAppliedLsn) {
              entry.lastAppliedLsn = tx.lsn;
            }
            this.ivmStore.updateQueryLastAppliedLsn(
              entry.sharedHandle,
              entry.lastAppliedLsn
            );
          }
        }
      }
    });

    for (const { inst, err } of failing) {
      this.isolateQueryError(inst, err);
    }
  }

  private collectPartitionedCandidates(
    router: LiveTableRouter,
    change: Exclude<WalChange, { kind: "truncate" }>,
    rel: RelationInfo,
    cacheEntry: PreCoercedChangeCache,
    out: Set<LiveQueryInstance>
  ): void {
    const addMatchesFromRow = (row: RowData | null): void => {
      if (!row) return;
      for (const [col, valMap] of router.equalityIndex) {
        const v = row[col];
        if (v === null || v === undefined) continue;
        const set = valMap.get(canonicalValueKey(v));
        if (set) {
          for (const inst of set) out.add(inst);
        }
      }
    };

    if (change.kind === "insert") {
      addMatchesFromRow(getCoercedNewRow(change, rel, cacheEntry));
      return;
    }

    if (change.kind === "update") {
      addMatchesFromRow(getCoercedNewRow(change, rel, cacheEntry));
      if (change.oldRow) {
        const coercedOld = getCoercedOldRow(change, rel, cacheEntry)!;
        for (const [col, valMap] of router.equalityIndex) {
          if (change.unchangedToastColumns.has(col)) {
            // Unchanged TOAST column already matched via `coercedNew` or broadcast
            for (const set of valMap.values()) {
              for (const inst of set) out.add(inst);
            }
            continue;
          }
          const v = coercedOld[col];
          if (v === null || v === undefined) continue;
          const set = valMap.get(canonicalValueKey(v));
          if (set) {
            for (const inst of set) out.add(inst);
          }
        }
      } else {
        // `REPLICA IDENTITY DEFAULT` fallback when `oldRow` wasn't sent:
        // Note: `coerceBaseRow` normalizes missing columns to `null`, so check `change.keyRow[col] !== undefined`!
        const rawKey = change.keyRow;
        const coercedKey = getCoercedKeyRow(change, rel, cacheEntry);
        for (const [col, valMap] of router.equalityIndex) {
          if (rawKey && rawKey[col] !== undefined && coercedKey) {
            const v = coercedKey[col];
            if (v !== null && v !== undefined) {
              const set = valMap.get(canonicalValueKey(v));
              if (set) {
                for (const inst of set) out.add(inst);
              }
            }
          } else {
            for (const set of valMap.values()) {
              for (const inst of set) out.add(inst);
            }
          }
        }
      }
      return;
    }

    // `delete`
    if (change.oldRow) {
      addMatchesFromRow(getCoercedOldRow(change, rel, cacheEntry));
    } else {
      const rawKey = change.keyRow;
      const coercedKey = getCoercedKeyRow(change, rel, cacheEntry);
      for (const [col, valMap] of router.equalityIndex) {
        if (rawKey && rawKey[col] !== undefined && coercedKey) {
          const v = coercedKey[col];
          if (v !== null && v !== undefined) {
            const set = valMap.get(canonicalValueKey(v));
            if (set) {
              for (const inst of set) out.add(inst);
            }
          }
        } else {
          for (const set of valMap.values()) {
            for (const inst of set) out.add(inst);
          }
        }
      }
    }
  }

  /**
   * Invalidates live queries referencing tables removed from the publication
   * (invoked by `PublicationManager` via `onRemoveShapesForRelations`).
   */
  public invalidateQueriesForRelations(
    relations: Iterable<{ oid?: number; schema: string; table: string }>
  ): void {
    for (const rel of relations) {
      const tKey = `${rel.schema}.${rel.table}`;
      const router = this.tableRouters.get(tKey);
      if (!router) continue;
      for (const inst of [...router.all]) {
        this.isolateQueryError(
          inst,
          new Error(`Referenced table "${tKey}" was removed from publication`)
        );
      }
    }
  }

  /**
   * Drops every live query in memory, `ShapeLogStore` (`lq-*`), and `SqliteIvmStateStore`
   * when the PostgreSQL replication slot was lost, dropped, or recreated with an LSN gap,
   * so `/v1/query` clients receive `409 must-refetch` and resync cleanly.
   */
  public resetAllQueries(newBaselineLsn?: bigint): number {
    this.resetEpoch++;
    if (newBaselineLsn !== undefined) {
      this.globalLastSeenLsn = newBaselineLsn;
    }
    const activeQueries = [...this.byHandle.values()].filter(
      (inst) => !inst.isInvalidated()
    );
    for (const inst of activeQueries) {
      this.unregisterInstance(inst);
      inst.invalidate();
    }
    for (const state of this.inFlightPhase2ByHandle.values()) {
      state.error = new LiveQuerySnapshotSupersededError();
    }
    this.inFlightPhase2ByHandle.clear();
    for (const buf of [...this.inFlightWalBuffers.values()]) {
      buf.dispose();
    }
    this.inFlightWalBuffers.clear();
    this.inFlightWalBuffersByTable.clear();
    this.byHandle.clear();
    this.byQueryKey.clear();
    this.pushdownsByHandle.clear();
    this.pendingPublicationRels.clear();
    this.tableRouters.clear();
    this.instanceTableEqBinding.clear();
    this.activeSharedJoins.clear();
    this.sharedJoinsByTable.clear();
    this.instanceSharedHandles.clear();
    this.ownerByHandle.clear();
    this.handlesByPrincipal.clear();
    this.inflightCreatesByPrincipal.clear();
    for (const handle of this.store.listHandles()) {
      if (handle.startsWith(LIVE_HANDLE_PREFIX)) {
        this.store.deleteShape(handle);
      }
    }
    this.ivmStore.clearAll();
    return activeQueries.length;
  }

  /**
   * Invalidates live queries referencing a table whose schema changed (`ALTER TABLE`).
   */
  public handleSchemaChange(evt: SchemaChangeEvent): void {
    const tKey = `${evt.current.schema}.${evt.current.table}`;
    // A column change on a partitioned table reaches the stream as one on each partition.
    const keys = [tKey, ...(this.rootsByChild.get(tKey) ?? [])];
    for (const key of keys) {
      const router = this.tableRouters.get(key);
      if (!router) continue;
      for (const inst of [...router.all]) {
        this.isolateQueryError(
          inst,
          new Error(`Schema changed on referenced table "${key}"`)
        );
      }
    }
  }

  public async handleObservedRelation(rel: RelationInfo): Promise<void> {
    this.recordKnownRelation(rel);
    await this.refreshHierarchiesOnRelation(rel);
  }

  // ==========================================================================
  // Partitioned tables and table inheritance (#118)
  // ==========================================================================

  /**
   * Starts (or refreshes) routing the changes of the tables below `rel` to it, when `rel`
   * is a partitioned table or has tables that inherit from it. Only catalog relations
   * (`relkind` set) are trusted: a `Relation` frame from the stream carries the children
   * a relation was seeded with, which can be out of date.
   */
  private trackHierarchy(rel: RelationInfo): void {
    if (rel.relkind === undefined) return;
    const key = `${rel.schema}.${rel.table}`;
    const previous = this.hierarchyRoots.get(key);
    const hasChildren = (rel.children?.length ?? 0) > 0;
    if (!hasChildren && rel.relkind !== "p") {
      if (this.hierarchyRoots.delete(key)) this.rebuildHierarchyIndex();
    } else {
      this.hierarchyRoots.set(key, rel);
      this.rebuildHierarchyIndex();
    }
    // The live queries already on this table were built on `previous`: when a table joined
    // or left the tree since, they are stale (see `refreshHierarchiesOnRelation`).
    const change = previous ? hierarchyChange(previous, rel) : null;
    if (change) this.dropQueriesOnTable(key, hierarchyChangeReason(key, change));
  }

  private rebuildHierarchyIndex(): void {
    this.rootsByChild.clear();
    for (const [rootKey, root] of this.hierarchyRoots) {
      for (const child of root.children ?? []) {
        const childKey = `${child.schema}.${child.table}`;
        if (childKey === rootKey) continue;
        let roots = this.rootsByChild.get(childKey);
        if (!roots) {
          roots = new Set();
          this.rootsByChild.set(childKey, roots);
        }
        roots.add(rootKey);
      }
    }
  }

  /**
   * Whether a live query being served or loading reads the table `key`, including as the
   * shared right-hand side of a join whose query is still loading its own tables.
   */
  private isTableInUse(key: string): boolean {
    return (
      (this.tableRouters.get(key)?.all.size ?? 0) > 0 ||
      (this.inFlightWalBuffersByTable.get(key)?.size ?? 0) > 0 ||
      (this.sharedJoinsByTable.get(key)?.size ?? 0) > 0 ||
      (this.hierarchyPendingUsers.get(key) ?? 0) > 0
    );
  }

  /**
   * A `Relation` frame arrives before the first change of a table in each replication
   * session, and again after the table's definition changed: the first write to a
   * partition created or attached since, or to one detached from its parent (or attached
   * again). Re-reads the tracked tables from the catalog then, so their changes go where
   * they belong now. Every frame counts, because a table outside any tracked tree today
   * can be attached to one tomorrow; frames are rare (once per table per session and
   * after DDL). Tables no live query reads any more stop being tracked.
   *
   * A table that joined a tracked tree since its live queries were built was never
   * registered with them on `PublicationManager`, so it lacks `REPLICA IDENTITY FULL` and
   * its deletes and updates can arrive without the old row. Those live queries are
   * dropped (409, clients refetch and the new query registers it); loading ones retry.
   * The same happens when a table left a tracked tree: the rows it gave the parent's
   * live queries are no longer the parent's, and nothing else would take them out.
   */
  private async refreshHierarchiesOnRelation(_rel: RelationInfo): Promise<void> {
    if (this.hierarchyRoots.size === 0) return;
    const provider = this.snapshotProvider;
    let changed = false;
    const grown: string[] = [];
    const shrunk: string[] = [];
    for (const [key, root] of [...this.hierarchyRoots]) {
      if (!this.isTableInUse(key)) {
        this.hierarchyRoots.delete(key);
        changed = true;
        continue;
      }
      let fresh: RelationInfo | null = null;
      try {
        fresh = provider.getRelationInfoByOid
          ? await provider.getRelationInfoByOid(root.oid)
          : provider.getRelationInfo
            ? await provider.getRelationInfo(root.schema, root.table)
            : null;
      } catch {
        // Keep the routing we have; the next relation frame tries again.
        continue;
      }
      // A dropped or renamed table is the schema watcher's to report.
      if (
        !fresh ||
        fresh.oid !== root.oid ||
        `${fresh.schema}.${fresh.table}` !== key
      ) {
        continue;
      }
      const change = hierarchyChange(root, fresh);
      if (change === "grown") grown.push(key);
      else if (change === "shrunk") shrunk.push(key);
      this.hierarchyRoots.set(key, fresh);
      changed = true;
    }
    if (changed) this.rebuildHierarchyIndex();
    for (const key of grown) {
      this.dropQueriesOnTable(key, hierarchyChangeReason(key, "grown"));
    }
    // A detached or dropped child takes its rows out of the parent, and later writes to
    // it no longer belong to the parent: live queries built on its rows are stale.
    for (const key of shrunk) {
      this.dropQueriesOnTable(key, hierarchyChangeReason(key, "shrunk"));
    }
  }

  /**
   * Copies each change written to a partition or child table onto every tracked table
   * above it (cut down to that table's columns), so live queries that name the parent see
   * it. A truncated partition cannot be replayed on the parent (which of its rows came
   * from that partition is not known), so the parents are returned to be re-read instead.
   */
  private expandHierarchyChanges(tx: CommittedTransaction): {
    tx: CommittedTransaction;
    truncatedRoots: Set<string> | null;
  } {
    if (this.rootsByChild.size === 0) return { tx, truncatedRoots: null };
    let out: WalChange[] | null = null;
    let truncatedRoots: Set<string> | null = null;
    const changes = tx.changes;
    for (let i = 0; i < changes.length; i++) {
      const change = changes[i]!;
      if (change.kind === "truncate") {
        for (const rel of change.relations) {
          const roots = this.rootsByChild.get(`${rel.schema}.${rel.table}`);
          if (!roots) continue;
          truncatedRoots ??= new Set();
          for (const r of roots) truncatedRoots.add(r);
        }
        out?.push(change);
        continue;
      }
      const roots = this.rootsByChild.get(
        `${change.relation.schema}.${change.relation.table}`
      );
      if (!roots) {
        out?.push(change);
        continue;
      }
      out ??= changes.slice(0, i);
      out.push(change);
      for (const rootKey of roots) {
        const root = this.hierarchyRoots.get(rootKey);
        if (root) out.push(projectChangeOntoRoot(change, root));
      }
    }
    return {
      tx: out ? { ...tx, changes: out } : tx,
      truncatedRoots,
    };
  }

  /**
   * Live queries on a table one of whose partitions (or children) was truncated are
   * dropped, so clients refetch (`409`), and loading ones are asked to retry (`503`).
   */
  private invalidateTruncatedRoots(roots: Set<string>): void {
    for (const key of roots) {
      this.dropQueriesOnTable(
        key,
        `A table below referenced table "${key}" was truncated`
      );
    }
  }

  /** Drops the live queries reading `key` (409) and makes loading ones retry (503). */
  private dropQueriesOnTable(key: string, reason: string): void {
    this.tableDropGeneration.set(key, (this.tableDropGeneration.get(key) ?? 0) + 1);
    const router = this.tableRouters.get(key);
    if (router) {
      for (const inst of [...router.all]) {
        this.isolateQueryError(inst, new Error(reason));
      }
    }
    const loading = this.inFlightWalBuffersByTable.get(key);
    if (loading) {
      for (const buf of [...loading]) {
        buf.triggerOverflow(`${reason} while the live query was loading`);
      }
    }
    const shared = this.sharedJoinsByTable.get(key);
    if (shared) {
      for (const entry of [...shared]) {
        for (const handle of [...entry.refHandles]) {
          const state = this.inFlightPhase2ByHandle.get(handle);
          if (state && state.error === null) {
            state.error = new SnapshotWalBufferOverflowError(
              `${reason} while the live query was loading`
            );
          }
        }
      }
    }
  }

  /**
   * What to register on `PublicationManager` for these tables: each table, and every table
   * below a partitioned or inherited one. Registering the children themselves makes the
   * publication manager give them `REPLICA IDENTITY FULL` (a deleted row in a child must
   * arrive whole to be removed from the parent's results) and, with `ADD TABLE ONLY`, is
   * what publishes an inherited child at all.
   */
  private publicationRelsFor(
    rels: Iterable<RelationInfo>
  ): PublishedRelation[] {
    const out: PublishedRelation[] = [];
    const seen = new Set<string>();
    const add = (r: PublishedRelation) => {
      const k = `${r.schema}.${r.table}`;
      if (seen.has(k)) return;
      seen.add(k);
      out.push(r);
    };
    for (const rel of rels) {
      add({ oid: rel.oid, schema: rel.schema, table: rel.table });
      for (const child of rel.children ?? []) {
        if (child.oid === undefined) continue;
        add({ oid: child.oid, schema: child.schema, table: child.table });
      }
    }
    return out;
  }

  public getKnownRelations(): RelationInfo[] {
    return [...this.knownRelations.values()];
  }

  public attachAssembler(assembler: PgOutputTransactionAssembler): void {
    this.assembler = assembler;
    for (const rel of this.knownRelations.values()) {
      assembler.seedRelation(rel);
    }
  }

  private recordKnownRelation(rel: RelationInfo): void {
    this.knownRelations.set(rel.oid, rel);
    this.knownRelationsByName.set(`${rel.schema}.${rel.table}`, rel);
    this.assembler?.seedRelation(rel);
  }

  // ==========================================================================
  // Internal Lifecycle, Streaming Snapshot Pushdown & Fault Isolation
  // ==========================================================================

  private enforceMaxActiveQueries(exemptHandle?: string): void {
    if (this.maxActiveQueries === undefined || this.maxActiveQueries <= 0) {
      return;
    }

    const awake: LiveQueryInstance[] = [];
    for (const inst of this.byHandle.values()) {
      if (!inst.isHibernated() && !inst.isInvalidated()) {
        awake.push(inst);
      }
    }
    if (awake.length <= this.maxActiveQueries) return;

    // Sort idle candidates oldest-accessed first
    const hibernateCandidates = awake
      .filter(
        (inst) =>
          inst.handle !== exemptHandle &&
          !inst.hasActiveConsumers() &&
          !this.inflightWakes.has(inst.handle)
      )
      .sort((a, b) => a.getLastAccessedAtMs() - b.getLastAccessedAtMs());

    let excess = awake.length - this.maxActiveQueries;
    for (const cand of hibernateCandidates) {
      if (excess <= 0) break;
      if (this.hibernateInstanceInternal(cand)) {
        excess--;
      }
    }
  }

  private hibernateInstanceInternal(inst: LiveQueryInstance): boolean {
    const ok = inst.hibernate();
    if (ok) {
      this.detachSharedJoinsForHandle(inst.handle);
    }
    return ok;
  }

  private async wakeHibernatedInstance(inst: LiveQueryInstance): Promise<void> {
    if (!inst.isHibernated() || inst.isInvalidated()) return;
    inst.touch();

    // Instant 0-query wake for clean stateless queries!
    if (inst.tryWakeCleanStatelessHibernation()) {
      return;
    }

    const existingWake = this.inflightWakes.get(inst.handle);
    if (existingWake) {
      await existingWake;
      return;
    }

    if (
      this.maxConcurrentSnapshots > 0 &&
      this.inflightCreates.size + this.inflightWakes.size >=
        this.maxConcurrentSnapshots
    ) {
      throw new SnapshotWalBufferOverflowError(
        `Too many concurrent live query snapshots in flight (maxConcurrentSnapshots=${this.maxConcurrentSnapshots})`
      );
    }

    const wakePromise = (async () => {
      const parsed = await parseLiveSelect(inst.sql, inst.defaultSchema);
      const pushdowns =
        this.pushdownsByHandle.get(inst.handle) ??
        extractTablePushdownPredicates({
          parsed,
          params: inst.params,
          defaultSchema: inst.defaultSchema,
          knownRelations: this.knownRelationsByName,
        });
      this.pushdownsByHandle.set(inst.handle, pushdowns);

      const walBuf = this.createInFlightWalBuffer(
        parsed.baseTables.map((qt) => `${qt.schema}.${qt.table}`),
        pushdowns,
        inst.params
      );
      try {
        try {
          await this.streamSnapshotsIntoInstance(
            inst,
            parsed,
            pushdowns,
            true,
            walBuf
          );
          this.attachSharedJoinsForInstance(inst);
        } catch (err) {
          if (err instanceof LiveSqlValidationError) {
            this.isolateQueryError(inst, err);
          } else {
            this.detachSharedJoinsForHandle(inst.handle);
            this.ivmStore.deleteQueryAll(inst.handle);
          }
          throw err;
        } finally {
          this.unregisterInFlightWalBuffer(walBuf);
        }
        this.replayBufferedWalOnInstance(inst, walBuf);
      } finally {
        walBuf.dispose();
      }
    })().finally(() => {
      this.inflightWakes.delete(inst.handle);
    });

    this.inflightWakes.set(inst.handle, wakePromise);
    await wakePromise;
  }

  private isolateQueryError(inst: LiveQueryInstance, error: Error): void {
    this.unregisterInstance(inst);
    inst.invalidate();
    try {
      this.store.deleteShape(inst.handle);
    } catch {
      // Ignore secondary storage cleanup errors
    }
    this.onQueryError?.(inst.handle, error);
  }

  private isInstanceIdleForEviction(inst: LiveQueryInstance): boolean {
    if (this.inflightWakes.has(inst.handle)) return false;
    const maybeConsumers = (
      inst as unknown as { hasActiveConsumers?: () => boolean }
    ).hasActiveConsumers;
    if (typeof maybeConsumers === "function") {
      return !maybeConsumers.call(inst);
    }
    return !inst.hasActiveWaiters();
  }

  private hardEvictInstance(inst: LiveQueryInstance): void {
    this.unregisterInstance(inst);
    inst.invalidate();
    this.ivmStore.deleteQueryAll(inst.handle);
    try {
      this.store.deleteShape(inst.handle);
    } catch {
      // Ignore secondary cleanup error
    }
  }

  private bindPrincipalToHandle(handle: string, principalId?: string): void {
    if (!principalId || !this.byHandle.has(handle)) return;
    if (this.ownerByHandle.has(handle)) return;
    this.ownerByHandle.set(handle, principalId);

    let hSet = this.handlesByPrincipal.get(principalId);
    if (!hSet) {
      hSet = new Set();
      this.handlesByPrincipal.set(principalId, hSet);
    }
    hSet.add(handle);
  }

  private unbindPrincipalsForHandle(handle: string): void {
    const pid = this.ownerByHandle.get(handle);
    if (!pid) return;
    this.ownerByHandle.delete(handle);
    const hSet = this.handlesByPrincipal.get(pid);
    if (hSet) {
      hSet.delete(handle);
      if (hSet.size === 0) {
        this.handlesByPrincipal.delete(pid);
      }
    }
  }

  private enforcePersistentQueryQuotasBeforeCreate(principalId?: string): void {
    // 1. Per-principal persistent-query quota (`maxPersistedQueriesPerPrincipal`)
    if (principalId && this.maxPersistedQueriesPerPrincipal > 0) {
      const inflightForPrincipal =
        this.inflightCreatesByPrincipal.get(principalId) ?? 0;
      while (
        (this.handlesByPrincipal.get(principalId)?.size ?? 0) +
          inflightForPrincipal >=
        this.maxPersistedQueriesPerPrincipal
      ) {
        const ownedHandles = this.handlesByPrincipal.get(principalId);
        let oldestVictim: LiveQueryInstance | null = null;
        if (ownedHandles) {
          for (const h of ownedHandles) {
            const cand = this.byHandle.get(h);
            if (
              cand &&
              !cand.isInvalidated() &&
              this.isInstanceIdleForEviction(cand) &&
              (!oldestVictim ||
                cand.getLastAccessedAtMs() < oldestVictim.getLastAccessedAtMs())
            ) {
              oldestVictim = cand;
            }
          }
        }
        if (!oldestVictim) {
          throw new LiveQueryQuotaExceededError(
            `Per-tenant live query quota exceeded (maxPersistedQueriesPerPrincipal=${this.maxPersistedQueriesPerPrincipal})`
          );
        }
        this.hardEvictInstance(oldestVictim);
      }
    }

    // 2. Global persistent-query quota (`maxPersistedQueries`), evicting caller's own idle handles first
    if (this.maxPersistedQueries > 0) {
      while (
        this.byHandle.size + this.inflightCreates.size >=
        this.maxPersistedQueries
      ) {
        let oldestSelfVictim: LiveQueryInstance | null = null;
        let oldestGlobalVictim: LiveQueryInstance | null = null;
        for (const cand of this.byHandle.values()) {
          if (cand.isInvalidated() || !this.isInstanceIdleForEviction(cand)) {
            continue;
          }
          if (
            principalId &&
            this.ownerByHandle.get(cand.handle) === principalId &&
            (!oldestSelfVictim ||
              cand.getLastAccessedAtMs() <
                oldestSelfVictim.getLastAccessedAtMs())
          ) {
            oldestSelfVictim = cand;
          }
          if (
            !oldestGlobalVictim ||
            cand.getLastAccessedAtMs() <
              oldestGlobalVictim.getLastAccessedAtMs()
          ) {
            oldestGlobalVictim = cand;
          }
        }
        const victim = oldestSelfVictim ?? oldestGlobalVictim;
        if (!victim) {
          throw new LiveQueryQuotaExceededError(
            `Global live query quota exceeded (maxPersistedQueries=${this.maxPersistedQueries})`
          );
        }
        this.hardEvictInstance(victim);
      }
    }
  }

  private async ensureInstanceForKey(
    queryKey: string,
    sql: string,
    params: readonly unknown[],
    principalId?: string
  ): Promise<LiveQueryInstance> {
    const existing = this.byQueryKey.get(queryKey);
    if (existing && !existing.isInvalidated()) {
      existing.touch();
      if (existing.isHibernated()) {
        await this.wakeHibernatedInstance(existing);
        existing.touch();
      }
      return existing;
    }

    const inflight = this.inflightCreates.get(queryKey);
    if (inflight) return inflight;

    if (
      this.maxConcurrentSnapshots > 0 &&
      this.inflightCreates.size + this.inflightWakes.size >=
        this.maxConcurrentSnapshots
    ) {
      throw new SnapshotWalBufferOverflowError(
        `Too many concurrent live query snapshots in flight (maxConcurrentSnapshots=${this.maxConcurrentSnapshots})`
      );
    }

    this.enforcePersistentQueryQuotasBeforeCreate(principalId);

    if (principalId) {
      this.inflightCreatesByPrincipal.set(
        principalId,
        (this.inflightCreatesByPrincipal.get(principalId) ?? 0) + 1
      );
    }

    const promise = this.createInstanceAcrossResets(queryKey, sql, params)
      .then((inst) => {
        this.bindPrincipalToHandle(inst.handle, principalId);
        return inst;
      })
      .finally(() => {
        this.inflightCreates.delete(queryKey);
        if (principalId) {
          const next =
            (this.inflightCreatesByPrincipal.get(principalId) ?? 1) - 1;
          if (next <= 0) {
            this.inflightCreatesByPrincipal.delete(principalId);
          } else {
            this.inflightCreatesByPrincipal.set(principalId, next);
          }
        }
      });
    this.inflightCreates.set(queryKey, promise);
    return promise;
  }

  private async createInstanceAcrossResets(
    queryKey: string,
    sql: string,
    params: readonly unknown[]
  ): Promise<LiveQueryInstance> {
    for (let attempt = 0; ; attempt++) {
      const epoch = this.resetEpoch;
      try {
        return await this.createInstanceInternal(queryKey, sql, params, epoch);
      } catch (err) {
        const superseded =
          err instanceof LiveQuerySnapshotSupersededError ||
          epoch !== this.resetEpoch;
        if (!superseded || attempt >= 3) throw err;
      }
    }
  }

  private async createInstanceInternal(
    queryKey: string,
    sql: string,
    params: readonly unknown[],
    expectedEpoch = this.resetEpoch
  ): Promise<LiveQueryInstance> {
    const pending: string[] = [];
    try {
      return await this.createInstanceTracked(
        queryKey,
        sql,
        params,
        expectedEpoch,
        pending
      );
    } finally {
      for (const key of pending) {
        const n = (this.hierarchyPendingUsers.get(key) ?? 1) - 1;
        if (n <= 0) this.hierarchyPendingUsers.delete(key);
        else this.hierarchyPendingUsers.set(key, n);
      }
    }
  }

  /**
   * `createInstanceInternal`'s work. Each table it starts tracking is pushed on `pending`
   * (and counted in `hierarchyPendingUsers`) until the caller is done.
   */
  private async createInstanceTracked(
    queryKey: string,
    sql: string,
    params: readonly unknown[],
    expectedEpoch: number,
    pending: string[]
  ): Promise<LiveQueryInstance> {
    const parsed = await parseLiveSelect(sql, this.defaultSchema);
    const handle = `${LIVE_HANDLE_PREFIX}${Date.now()}-${randomUUID().slice(0, 8)}`;

    // Pre-fetch relation metadata when `getRelationInfo` is available so:
    // 1. Tables register on `PublicationManager` (`REPLICA IDENTITY FULL`) BEFORE snapshots run, AND
    // 2. Unqualified columns in multi-table joins can resolve unambiguously for `WHERE` pushdown!
    let publishedPreSnapshot = false;
    const dropGenerationAtStart = new Map<string, number>();
    if (parsed.baseTables.length > 0 && this.snapshotProvider.getRelationInfo) {
      const preRels: RelationInfo[] = [];
      for (const qt of parsed.baseTables) {
        const rel = await this.snapshotProvider.getRelationInfo(
          qt.schema,
          qt.table
        );
        if (rel) {
          // Postgres refuses to publish these, and a 500 would blame the server (#112).
          const notSyncable = notSyncableMessage(rel);
          if (notSyncable) throw new LiveSqlValidationError(notSyncable);
          this.recordKnownRelation(rel);
          // Before the snapshot starts, so changes written meanwhile reach it (#118).
          this.trackHierarchy(rel);
          const key = `${rel.schema}.${rel.table}`;
          if (!dropGenerationAtStart.has(key)) {
            dropGenerationAtStart.set(key, this.tableDropGeneration.get(key) ?? 0);
            this.hierarchyPendingUsers.set(
              key,
              (this.hierarchyPendingUsers.get(key) ?? 0) + 1
            );
            pending.push(key);
          }
          preRels.push(rel);
        }
      }
      if (
        this.publicationManager &&
        preRels.length === parsed.baseTables.length
      ) {
        await this.publicationManager.addShape(
          handle,
          this.publicationRelsFor(preRels)
        );
        publishedPreSnapshot = true;
      }
    }

    const pushdowns = extractTablePushdownPredicates({
      parsed,
      params,
      defaultSchema: this.defaultSchema,
      knownRelations: this.knownRelationsByName,
    });
    this.pushdownsByHandle.set(handle, pushdowns);

    const inst = new LiveQueryInstance({
      handle,
      queryKey,
      sql: parsed.sql,
      params,
      defaultSchema: this.defaultSchema,
      baseTables: parsed.baseTables,
      store: this.store,
      ivmStore: this.ivmStore,
      enableSharedRightJoin: true,
      parsedSelect: parsed,
      pushdownByTable: pushdowns,
      chunkBytesThreshold: this.chunkBytesThreshold,
      autoCompactThreshold: this.autoCompactThreshold,
      autoCompactKeepTail: this.autoCompactKeepTail,
      maxQueryWorkBudget: this.maxQueryWorkBudget,
    });

    const walBuf = this.createInFlightWalBuffer(
      parsed.baseTables.map((qt) => `${qt.schema}.${qt.table}`),
      pushdowns,
      params
    );

    try {
      try {
        // A table this query read changed (a partition joined or left) before its WAL
        // buffer could see the drop: what it read and registered may be out of date.
        for (const [key, gen] of dropGenerationAtStart) {
          if ((this.tableDropGeneration.get(key) ?? 0) !== gen) {
            throw new LiveQuerySnapshotSupersededError();
          }
        }
        await this.streamSnapshotsIntoInstance(
          inst,
          parsed,
          pushdowns,
          false,
          walBuf,
          async (metas) => {
            if (
              this.publicationManager &&
              parsed.baseTables.length > 0 &&
              !publishedPreSnapshot
            ) {
              const snapRels: RelationInfo[] = [...metas.values()].map(
                (m) => {
                  const notSyncable = notSyncableMessage(m.relation);
                  if (notSyncable) throw new LiveSqlValidationError(notSyncable);
                  return m.relation;
                }
              );
              await this.publicationManager.addShape(
                handle,
                this.publicationRelsFor(snapRels)
              );
            }
          }
        );
      } catch (err) {
        this.unregisterInFlightWalBuffer(walBuf);
        this.detachSharedJoinsForHandle(handle);
        this.pushdownsByHandle.delete(handle);
        this.ivmStore.deleteQueryAll(handle);
        try {
          this.store.deleteShape(handle);
        } catch {
          // Best-effort cleanup
        }
        if (this.publicationManager && parsed.baseTables.length > 0) {
          await this.publicationManager.removeShape(handle).catch(() => {});
        }
        throw err;
      }

      this.unregisterInFlightWalBuffer(walBuf);
      try {
        this.replayBufferedWalOnInstance(inst, walBuf);
      } catch (err) {
        this.detachSharedJoinsForHandle(handle);
        this.pushdownsByHandle.delete(handle);
        this.ivmStore.deleteQueryAll(handle);
        try {
          this.store.deleteShape(handle);
        } catch {
          // Best-effort cleanup
        }
        if (this.publicationManager && parsed.baseTables.length > 0) {
          await this.publicationManager.removeShape(handle).catch(() => {});
        }
        throw err;
      }
      if (expectedEpoch !== this.resetEpoch) {
        this.detachSharedJoinsForHandle(handle);
        this.pushdownsByHandle.delete(handle);
        this.ivmStore.deleteQueryAll(handle);
        try {
          this.store.deleteShape(handle);
        } catch {
          // Best-effort cleanup
        }
        if (this.publicationManager && parsed.baseTables.length > 0) {
          await this.publicationManager.removeShape(handle).catch(() => {});
        }
        throw new LiveQuerySnapshotSupersededError();
      }
      this.registerInstance(inst);
      return inst;
    } finally {
      walBuf.dispose();
    }
  }

  /**
   * Streams initial table snapshots (with pushed-down `where` + `params`) into `inst`
   * in bounded `snapshotBatchSize` batches so large base tables never materialize in V8 RAM!
   */
  private async streamSnapshotsIntoInstance(
    inst: LiveQueryInstance,
    parsed: ParsedLiveSelect,
    pushdowns: ReadonlyMap<string, TablePushdownPredicate>,
    isRehydrate: boolean,
    preSnapshotWalBuf?: BoundedSnapshotWalBuffer,
    beforeComplete?: (
      metas: ReadonlyMap<string, TableSnapshotMeta>
    ) => Promise<void>
  ): Promise<Map<string, TableSnapshotMeta>> {
    const metas = new Map<string, TableSnapshotMeta>();

    if (parsed.baseTables.length === 0) {
      inst.beginStreamingInit(metas, { isRehydrate });
      await beforeComplete?.(metas);
      preSnapshotWalBuf?.throwIfOverflowed();
      if (isRehydrate) {
        inst.completeStreamingRehydrate([], new Set());
      } else {
        inst.completeStreamingInit();
      }
      return metas;
    }

    // When `queryTableSnapshotStream` is available (real Postgres / Worker pool) AND we
    // already know `RelationInfo` for all tables, we can begin streaming immediately with
    // zero intermediate buffering! Otherwise we collect the first batch/meta per table, call
    // `beginStreamingInit`, and stream all remaining batches straight through.
    const canStreamDirect =
      typeof this.snapshotProvider.queryTableSnapshotStream === "function" &&
      parsed.baseTables.every((qt) =>
        this.knownRelationsByName.has(`${qt.schema}.${qt.table}`)
      );

    const seenStatelessKeys = new Set<string>();
    const statelessRehydrateOps: Array<{
      operation: "insert" | "update";
      key: string;
      value: RowData;
      oldValue?: RowData;
    }> = [];

    if (canStreamDirect && this.snapshotProvider.queryTableSnapshotStream) {
      // Seed provisional relation metadata; exact LSN / pgSnapshot per table updates as streams run!
      // Wait: fences need each table's actual snapshot LSN/pgSnapshot BEFORE WAL ingestion starts,
      // and `inst` isn't registered in `this.byTable` (or is mid-wake) until streaming finishes!
      // Let's stream table-by-table into staged SQLite / buffered metas? Even cleaner:
      // capture `(meta, batches)` via streaming cursor if multi-table, OR for single-table (and known relations)
      // open stream, call `beginStreamingInit` on first `onRowsBatch` callback!
    }

    if (
      parsed.baseTables.length === 1 &&
      typeof this.snapshotProvider.queryTableSnapshotStream === "function"
    ) {
      const qt = parsed.baseTables[0]!;
      const tKey = `${qt.schema}.${qt.table}`;
      const push = pushdowns.get(tKey);
      const def: ShapeDefinition = {
        schema: qt.schema,
        table: qt.table,
        ...(push?.whereSql ? { where: push.whereSql } : {}),
        ...(push?.whereParams ? { params: push.whereParams } : {}),
        replica: "full",
      };

      let began = false;
      let batchCount = 0;
      const finalMeta = await this.snapshotProvider.queryTableSnapshotStream(
        def,
        async (batchRows, batchMeta) => {
          if (batchCount++ > 0) {
            await yieldToEventLoop();
          }
          preSnapshotWalBuf?.throwIfOverflowed();
          this.recordKnownRelation(batchMeta.relation);
          if (batchMeta.lsn > this.globalLastSeenLsn) {
            this.globalLastSeenLsn = batchMeta.lsn;
          }
          if (!began) {
            began = true;
            metas.set(tKey, batchMeta);
            inst.beginStreamingInit(metas, { isRehydrate });
          }
          const ops = inst.ingestSnapshotRowsBatch(
            tKey,
            batchRows,
            seenStatelessKeys
          );
          for (const op of ops) statelessRehydrateOps.push(op);
        },
        this.snapshotBatchSize,
        this.knownRelationsByName.get(tKey)
      );

      preSnapshotWalBuf?.throwIfOverflowed();
      this.recordKnownRelation(finalMeta.relation);
      if (finalMeta.lsn > this.globalLastSeenLsn) {
        this.globalLastSeenLsn = finalMeta.lsn;
      }
      if (!began) {
        metas.set(tKey, finalMeta);
        inst.beginStreamingInit(metas, { isRehydrate });
      }

      await beforeComplete?.(metas);
      preSnapshotWalBuf?.throwIfOverflowed();
      if (isRehydrate) {
        inst.completeStreamingRehydrate(statelessRehydrateOps, seenStatelessKeys);
      } else {
        inst.completeStreamingInit();
      }
      return metas;
    }

    // Multi-table query when `knownRelationsByName` already has all `RelationInfo`s:
    // Compile the circuit up front so any parameter-free `SharedRightJoin` table reuses the
    // existing cross-query shared SQLite B-tree with ZERO Postgres snapshot queries!
    if (
      parsed.baseTables.every((qt) =>
        this.knownRelationsByName.has(`${qt.schema}.${qt.table}`)
      )
    ) {
      for (const qt of parsed.baseTables) {
        const tKey = `${qt.schema}.${qt.table}`;
        metas.set(tKey, {
          relation: this.knownRelationsByName.get(tKey)!,
          lsn: 0n,
        });
      }
      inst.beginStreamingInit(metas, { isRehydrate });
      const sharedDescs = inst.getSharedRightTables();
      if (sharedDescs.size > 0) {
        preSnapshotWalBuf?.excludeTables(sharedDescs.keys());
      }

      // Phase 1: Ensure any shared right-hand equijoin tables are populated FIRST!
      for (const [tKey, desc] of sharedDescs) {
        const sharedEntry = await this.ensureSharedRightJoinPopulated(
          desc,
          pushdowns.get(tKey)
        );
        this.bindHandleToSharedJoin(inst.handle, sharedEntry);
        metas.set(tKey, {
          relation: sharedEntry.relation,
          lsn:
            sharedEntry.lastAppliedLsn > sharedEntry.snapshotLsn
              ? sharedEntry.lastAppliedLsn
              : sharedEntry.snapshotLsn,
          pgSnapshot: sharedEntry.pgSnapshot,
        });
      }

      const phase2State =
        sharedDescs.size > 0
          ? { inst, error: null as Error | null }
          : null;

      // Phase 2: Stream ONLY `inst`'s private/partitioned tables (`!sharedDescs.has(tKey)`)!
      const runPhase2 = async (): Promise<void> => {
        for (const qt of parsed.baseTables) {
          if (phase2State?.error) throw phase2State.error;
          const tKey = `${qt.schema}.${qt.table}`;
          if (sharedDescs.has(tKey)) continue;
          const push = pushdowns.get(tKey);
          const def: ShapeDefinition = {
            schema: qt.schema,
            table: qt.table,
            ...(push?.whereSql ? { where: push.whereSql } : {}),
            ...(push?.whereParams ? { params: push.whereParams } : {}),
            replica: "full",
          };

          if (typeof this.snapshotProvider.queryTableSnapshotStream === "function") {
            let batchCount = 0;
            const tableMeta = await this.snapshotProvider.queryTableSnapshotStream(
              def,
              async (batchRows, batchMeta) => {
                if (batchCount++ > 0) {
                  await yieldToEventLoop();
                }
                if (phase2State?.error) throw phase2State.error;
                preSnapshotWalBuf?.throwIfOverflowed();
                metas.set(tKey, batchMeta);
                const ops = inst.ingestSnapshotRowsBatch(
                  tKey,
                  batchRows,
                  seenStatelessKeys
                );
                for (const op of ops) statelessRehydrateOps.push(op);
              },
              this.snapshotBatchSize,
              this.knownRelationsByName.get(tKey)
            );
            if (phase2State?.error) throw phase2State.error;
            preSnapshotWalBuf?.throwIfOverflowed();
            metas.set(tKey, tableMeta);
            this.recordKnownRelation(tableMeta.relation);
            if (tableMeta.lsn > this.globalLastSeenLsn) {
              this.globalLastSeenLsn = tableMeta.lsn;
            }
          } else {
            const snap = await this.snapshotProvider.queryTableSnapshot(def);
            if (phase2State?.error) throw phase2State.error;
            preSnapshotWalBuf?.throwIfOverflowed();
            this.recordKnownRelation(snap.relation);
            if (snap.lsn > this.globalLastSeenLsn) {
              this.globalLastSeenLsn = snap.lsn;
            }
            metas.set(tKey, {
              relation: snap.relation,
              lsn: snap.lsn,
              pgSnapshot: snap.pgSnapshot,
            });
            for (let i = 0; i < snap.rows.length; i += this.snapshotBatchSize) {
              if (i > 0) {
                await yieldToEventLoop();
              }
              if (phase2State?.error) throw phase2State.error;
              preSnapshotWalBuf?.throwIfOverflowed();
              const ops = inst.ingestSnapshotRowsBatch(
                tKey,
                snap.rows.slice(i, i + this.snapshotBatchSize),
                seenStatelessKeys
              );
              for (const op of ops) statelessRehydrateOps.push(op);
            }
          }
        }
      };

      if (phase2State) {
        this.inFlightPhase2ByHandle.set(inst.handle, phase2State);
        let phase2Completed = false;
        try {
          await runPhase2();
          if (phase2State.error) throw phase2State.error;
          preSnapshotWalBuf?.throwIfOverflowed();
          await beforeComplete?.(metas);
          if (phase2State.error) throw phase2State.error;
          preSnapshotWalBuf?.throwIfOverflowed();
          phase2Completed = true;
        } finally {
          this.inFlightPhase2ByHandle.delete(inst.handle);
          if (!phase2Completed) {
            this.detachSharedJoinsForHandle(inst.handle);
            this.ivmStore.deleteQueryAll(inst.handle);
            if (
              phase2State.error &&
              this.byHandle.get(inst.handle) === inst
            ) {
              this.isolateQueryError(inst, phase2State.error);
            }
          }
        }
        for (const [tKey, desc] of sharedDescs) {
          const entry = this.activeSharedJoins.get(desc.sharedHandle);
          if (entry) {
            metas.set(tKey, {
              relation: entry.relation,
              lsn:
                entry.lastAppliedLsn > entry.snapshotLsn
                  ? entry.lastAppliedLsn
                  : entry.snapshotLsn,
              pgSnapshot: entry.pgSnapshot,
            });
          }
        }
      } else {
        await runPhase2();
        preSnapshotWalBuf?.throwIfOverflowed();
        await beforeComplete?.(metas);
        preSnapshotWalBuf?.throwIfOverflowed();
      }

      // Refresh exact per-table snapshot fences (`snapshotLsn` & `pgSnapshot`) captured from each stream
      inst.refreshTableFencesMeta(metas);

      if (isRehydrate) {
        inst.completeStreamingRehydrate(statelessRehydrateOps, seenStatelessKeys);
      } else {
        inst.completeStreamingInit();
      }
      return metas;
    }

    // Fallback for first-ever query on a custom/mock `SnapshotProvider` without `getRelationInfo`
    const snapshots = await Promise.all(
      parsed.baseTables.map(async (qt) => {
        const tKey = `${qt.schema}.${qt.table}`;
        const push = pushdowns.get(tKey);
        const def: ShapeDefinition = {
          schema: qt.schema,
          table: qt.table,
          ...(push?.whereSql ? { where: push.whereSql } : {}),
          ...(push?.whereParams ? { params: push.whereParams } : {}),
          replica: "full",
        };
        const snap = await this.snapshotProvider.queryTableSnapshot(def);
        this.recordKnownRelation(snap.relation);
        if (snap.lsn > this.globalLastSeenLsn) {
          this.globalLastSeenLsn = snap.lsn;
        }
        metas.set(tKey, {
          relation: snap.relation,
          lsn: snap.lsn,
          pgSnapshot: snap.pgSnapshot,
        });
        return [tKey, snap] as const;
      })
    );

    preSnapshotWalBuf?.throwIfOverflowed();
    inst.beginStreamingInit(metas, { isRehydrate });
    const sharedDescs = inst.getSharedRightTables();

    // Phase 1: Populate any shared right-hand equijoin tables FIRST
    for (const [tKey, snap] of snapshots) {
      const desc = sharedDescs.get(tKey);
      if (!desc) continue;
      const sharedEntry = await this.populateSharedRightJoinFromLoadedSnapshot(
        desc,
        pushdowns.get(tKey),
        snap,
        preSnapshotWalBuf
      );
      this.bindHandleToSharedJoin(inst.handle, sharedEntry);
      metas.set(tKey, {
        relation: sharedEntry.relation,
        lsn:
          sharedEntry.lastAppliedLsn > sharedEntry.snapshotLsn
            ? sharedEntry.lastAppliedLsn
            : sharedEntry.snapshotLsn,
        pgSnapshot: sharedEntry.pgSnapshot,
      });
    }
    if (sharedDescs.size > 0) {
      preSnapshotWalBuf?.excludeTables(sharedDescs.keys());
    }

    const fallbackPhase2State =
      sharedDescs.size > 0
        ? { inst, error: null as Error | null }
        : null;

    // Phase 2: Ingest private tables (`!sharedDescs.has(tKey)`)
    const runFallbackPhase2 = async (): Promise<void> => {
      for (const [tKey, snap] of snapshots) {
        if (fallbackPhase2State?.error) throw fallbackPhase2State.error;
        if (sharedDescs.has(tKey)) continue;
        for (let i = 0; i < snap.rows.length; i += this.snapshotBatchSize) {
          if (i > 0) {
            await yieldToEventLoop();
          }
          if (fallbackPhase2State?.error) throw fallbackPhase2State.error;
          preSnapshotWalBuf?.throwIfOverflowed();
          const ops = inst.ingestSnapshotRowsBatch(
            tKey,
            snap.rows.slice(i, i + this.snapshotBatchSize),
            seenStatelessKeys
          );
          for (const op of ops) statelessRehydrateOps.push(op);
        }
      }
    };

    if (fallbackPhase2State) {
      this.inFlightPhase2ByHandle.set(inst.handle, fallbackPhase2State);
      let phase2Completed = false;
      try {
        await runFallbackPhase2();
        if (fallbackPhase2State.error) throw fallbackPhase2State.error;
        preSnapshotWalBuf?.throwIfOverflowed();
        await beforeComplete?.(metas);
        if (fallbackPhase2State.error) throw fallbackPhase2State.error;
        preSnapshotWalBuf?.throwIfOverflowed();
        phase2Completed = true;
      } finally {
        this.inFlightPhase2ByHandle.delete(inst.handle);
        if (!phase2Completed) {
          this.detachSharedJoinsForHandle(inst.handle);
          this.ivmStore.deleteQueryAll(inst.handle);
          if (
            fallbackPhase2State.error &&
            this.byHandle.get(inst.handle) === inst
          ) {
            this.isolateQueryError(inst, fallbackPhase2State.error);
          }
        }
      }
      for (const [tKey, desc] of sharedDescs) {
        const entry = this.activeSharedJoins.get(desc.sharedHandle);
        if (entry) {
          metas.set(tKey, {
            relation: entry.relation,
            lsn:
              entry.lastAppliedLsn > entry.snapshotLsn
                ? entry.lastAppliedLsn
                : entry.snapshotLsn,
            pgSnapshot: entry.pgSnapshot,
          });
        }
      }
    } else {
      await runFallbackPhase2();
      preSnapshotWalBuf?.throwIfOverflowed();
      await beforeComplete?.(metas);
      preSnapshotWalBuf?.throwIfOverflowed();
    }

    inst.refreshTableFencesMeta(metas);

    if (isRehydrate) {
      inst.completeStreamingRehydrate(statelessRehydrateOps, seenStatelessKeys);
    } else {
      inst.completeStreamingInit();
    }
    return metas;
  }

  // ==========================================================================
  // Cross-Query Shared Right Join Coordinator
  // ==========================================================================

  private bindHandleToSharedJoin(
    queryHandle: string,
    entry: SharedRightJoinEntry
  ): void {
    entry.refHandles.add(queryHandle);
    let set = this.instanceSharedHandles.get(queryHandle);
    if (!set) {
      set = new Set();
      this.instanceSharedHandles.set(queryHandle, set);
    }
    set.add(entry.sharedHandle);
  }

  private attachSharedJoinsForInstance(inst: LiveQueryInstance): void {
    for (const desc of inst.getSharedRightTables().values()) {
      const entry = this.activeSharedJoins.get(desc.sharedHandle);
      if (entry) {
        this.bindHandleToSharedJoin(inst.handle, entry);
      }
    }
  }

  private detachSharedJoinsForHandle(queryHandle: string): void {
    const sharedHandles = this.instanceSharedHandles.get(queryHandle);
    if (!sharedHandles) return;
    this.instanceSharedHandles.delete(queryHandle);
    for (const sh of sharedHandles) {
      const entry = this.activeSharedJoins.get(sh);
      if (!entry) continue;
      entry.refHandles.delete(queryHandle);
      if (entry.refHandles.size === 0) {
        this.activeSharedJoins.delete(sh);
        const byTable = this.sharedJoinsByTable.get(entry.tableKey);
        if (byTable) {
          byTable.delete(entry);
          if (byTable.size === 0) {
            this.sharedJoinsByTable.delete(entry.tableKey);
          }
        }
        this.ivmStore.clearSharedIndex(sh);
      }
    }
  }

  private registerSharedJoinEntry(entry: SharedRightJoinEntry): void {
    this.activeSharedJoins.set(entry.sharedHandle, entry);
    let set = this.sharedJoinsByTable.get(entry.tableKey);
    if (!set) {
      set = new Set();
      this.sharedJoinsByTable.set(entry.tableKey, set);
    }
    set.add(entry);
  }

  private persistSharedJoinMeta(entry: SharedRightJoinEntry): void {
    this.ivmStore.saveQueryState({
      handle: entry.sharedHandle,
      queryKey: "__shared_join__",
      executionMode: "dbsp",
      lastAppliedLsn: entry.lastAppliedLsn,
      fences: [
        {
          tableKey: entry.tableKey,
          relation: entry.relation,
          snapshotLsn: entry.snapshotLsn,
          pgSnapshot: entry.pgSnapshot,
        },
      ],
    });
  }

  private async ensureSharedRightJoinPopulated(
    desc: SharedRightTableDescriptor,
    pushdown: TablePushdownPredicate | undefined
  ): Promise<SharedRightJoinEntry> {
    const existing = this.activeSharedJoins.get(desc.sharedHandle);
    if (existing) return existing;

    const inflight = this.inflightSharedJoinInits.get(desc.sharedHandle);
    if (inflight) return inflight;

    const initPromise = (async (): Promise<SharedRightJoinEntry> => {
      const again = this.activeSharedJoins.get(desc.sharedHandle);
      if (again) return again;

      this.ivmStore.clearSharedIndex(desc.sharedHandle);
      const [schema, table] = desc.tableKey.split(".") as [string, string];
      const def: ShapeDefinition = {
        schema,
        table,
        ...(pushdown?.whereSql ? { where: pushdown.whereSql } : {}),
        replica: "full",
      };

      const entry: SharedRightJoinEntry = {
        sharedHandle: desc.sharedHandle,
        tableKey: desc.tableKey,
        relation: desc.relation,
        snapshotLsn: 0n,
        pgSnapshot: undefined,
        lastAppliedLsn: 0n,
        pkColumns: desc.relation.columns
          .filter((c) => c.isKey)
          .map((c) => c.name),
        rowGate: compileTableRowGate(pushdown, desc.relation, []),
        descriptor: desc,
        refHandles: new Set(),
      };

      const pushdownMap = pushdown
        ? new Map([[desc.tableKey, pushdown]])
        : undefined;
      const walBuf = this.createInFlightWalBuffer(
        [desc.tableKey],
        pushdownMap,
        []
      );

      try {
        try {
          if (typeof this.snapshotProvider.queryTableSnapshotStream === "function") {
            let batchCount = 0;
            const finalMeta = await this.snapshotProvider.queryTableSnapshotStream(
              def,
              async (batchRows, batchMeta) => {
                if (batchCount++ > 0) {
                  await yieldToEventLoop();
                }
                walBuf.throwIfOverflowed();
                entry.relation = batchMeta.relation;
                entry.snapshotLsn = batchMeta.lsn;
                entry.pgSnapshot = batchMeta.pgSnapshot;
                this.ingestSharedJoinSnapshotBatch(entry, batchRows);
              },
              this.snapshotBatchSize,
              this.knownRelationsByName.get(desc.tableKey) ?? desc.relation
            );
            walBuf.throwIfOverflowed();
            entry.relation = finalMeta.relation;
            entry.snapshotLsn = finalMeta.lsn;
            entry.pgSnapshot = finalMeta.pgSnapshot;
          } else {
            const snap = await this.snapshotProvider.queryTableSnapshot(def);
            walBuf.throwIfOverflowed();
            entry.relation = snap.relation;
            entry.snapshotLsn = snap.lsn;
            entry.pgSnapshot = snap.pgSnapshot;
            for (let i = 0; i < snap.rows.length; i += this.snapshotBatchSize) {
              if (i > 0) {
                await yieldToEventLoop();
              }
              walBuf.throwIfOverflowed();
              this.ingestSharedJoinSnapshotBatch(
                entry,
                snap.rows.slice(i, i + this.snapshotBatchSize)
              );
            }
          }
        } catch (err) {
          this.ivmStore.clearSharedIndex(desc.sharedHandle);
          throw err;
        } finally {
          this.unregisterInFlightWalBuffer(walBuf);
        }

        entry.lastAppliedLsn = entry.snapshotLsn;
        try {
          this.replayBufferedWalOnSharedEntry(entry, walBuf);
        } catch (err) {
          this.ivmStore.clearSharedIndex(desc.sharedHandle);
          throw err;
        }
      } finally {
        walBuf.dispose();
      }
      this.recordKnownRelation(entry.relation);
      if (entry.lastAppliedLsn > this.globalLastSeenLsn) {
        this.globalLastSeenLsn = entry.lastAppliedLsn;
      }
      this.persistSharedJoinMeta(entry);
      this.registerSharedJoinEntry(entry);
      return entry;
    })().finally(() => {
      this.inflightSharedJoinInits.delete(desc.sharedHandle);
    });

    this.inflightSharedJoinInits.set(desc.sharedHandle, initPromise);
    return initPromise;
  }

  private async populateSharedRightJoinFromLoadedSnapshot(
    desc: SharedRightTableDescriptor,
    pushdown: TablePushdownPredicate | undefined,
    snap: TableSnapshot,
    preSnapshotWalBuf?: BoundedSnapshotWalBuffer
  ): Promise<SharedRightJoinEntry> {
    const existing = this.activeSharedJoins.get(desc.sharedHandle);
    if (existing) return existing;

    const inflight = this.inflightSharedJoinInits.get(desc.sharedHandle);
    if (inflight) return inflight;

    const initPromise = (async (): Promise<SharedRightJoinEntry> => {
      const again = this.activeSharedJoins.get(desc.sharedHandle);
      if (again) return again;

      const pushdownMap = pushdown
        ? new Map([[desc.tableKey, pushdown]])
        : undefined;
      const walBuf = this.createInFlightWalBuffer(
        [desc.tableKey],
        pushdownMap,
        [],
        false
      );

      try {
        if (preSnapshotWalBuf) {
          walBuf.seedFrom(preSnapshotWalBuf);
        }
        this.registerInFlightWalBuffer(walBuf);

        this.ivmStore.clearSharedIndex(desc.sharedHandle);
        const entry: SharedRightJoinEntry = {
          sharedHandle: desc.sharedHandle,
          tableKey: desc.tableKey,
          relation: snap.relation,
          snapshotLsn: snap.lsn,
          pgSnapshot: snap.pgSnapshot,
          lastAppliedLsn: snap.lsn,
          pkColumns: snap.relation.columns
            .filter((c) => c.isKey)
            .map((c) => c.name),
          rowGate: compileTableRowGate(pushdown, snap.relation, []),
          descriptor: desc,
          refHandles: new Set(),
        };

        try {
          for (let i = 0; i < snap.rows.length; i += this.snapshotBatchSize) {
            if (i > 0) {
              await yieldToEventLoop();
            }
            walBuf.throwIfOverflowed();
            this.ingestSharedJoinSnapshotBatch(
              entry,
              snap.rows.slice(i, i + this.snapshotBatchSize)
            );
          }
        } catch (err) {
          this.ivmStore.clearSharedIndex(desc.sharedHandle);
          throw err;
        } finally {
          this.unregisterInFlightWalBuffer(walBuf);
        }

        try {
          this.replayBufferedWalOnSharedEntry(entry, walBuf);
        } catch (err) {
          this.ivmStore.clearSharedIndex(desc.sharedHandle);
          throw err;
        }
        this.persistSharedJoinMeta(entry);
        this.registerSharedJoinEntry(entry);
        return entry;
      } finally {
        walBuf.dispose();
      }
    })().finally(() => {
      this.inflightSharedJoinInits.delete(desc.sharedHandle);
    });

    this.inflightSharedJoinInits.set(desc.sharedHandle, initPromise);
    return initPromise;
  }

  private replayBufferedWalOnSharedEntry(
    entry: SharedRightJoinEntry,
    walBuf: BoundedSnapshotWalBuffer
  ): void {
    walBuf.throwIfOverflowed();
    if (walBuf.hasEntries()) {
      this.ivmStore.runInLazyBatch(() => {
        walBuf.forEachTransaction((tx) => {
          if (!this.shouldApplyTxToSharedEntry(tx, entry)) return;
          const deltaB = this.buildSharedJoinDeltaForTx(
            entry,
            tx,
            new WeakMap()
          );
          if (deltaB.size > 0) {
            this.ivmStore.commitSharedDeltaMap(entry.sharedHandle, deltaB);
          }
          if (tx.lsn > entry.lastAppliedLsn) {
            entry.lastAppliedLsn = tx.lsn;
          }
        });
      });
    }
    if (walBuf.getMaxSeenLsn() > entry.lastAppliedLsn) {
      entry.lastAppliedLsn = walBuf.getMaxSeenLsn();
    }
  }

  private replayBufferedWalOnInstance(
    inst: LiveQueryInstance,
    walBuf: BoundedSnapshotWalBuffer
  ): void {
    walBuf.throwIfOverflowed();
    if (!walBuf.hasEntries()) {
      inst.advanceGlobalLastSeenLsn(walBuf.getMaxSeenLsn());
      return;
    }
    const sharedDescs = inst.getSharedRightTables();
    try {
      this.ivmStore.runInLazyBatch(() => {
        walBuf.forEachTransaction((tx) => {
          if (sharedDescs.size > 0) {
            const privateChanges = tx.changes.filter((c) => {
              if (c.kind === "truncate") {
                return c.relations.some(
                  (r) => !sharedDescs.has(`${r.schema}.${r.table}`)
                );
              }
              return !sharedDescs.has(
                `${c.relation.schema}.${c.relation.table}`
              );
            });
            if (privateChanges.length === 0) return;
            inst.applyTransaction({ ...tx, changes: privateChanges });
          } else {
            inst.applyTransaction(tx);
          }
        });
      });
      inst.advanceGlobalLastSeenLsn(walBuf.getMaxSeenLsn());
    } catch (err) {
      const error = err instanceof Error ? err : new Error(String(err));
      if (this.byHandle.get(inst.handle) === inst) {
        this.isolateQueryError(inst, error);
      } else {
        this.detachSharedJoinsForHandle(inst.handle);
        this.pushdownsByHandle.delete(inst.handle);
        inst.invalidate();
        try {
          this.store.deleteShape(inst.handle);
        } catch {
          // Ignore secondary storage cleanup errors
        }
      }
      throw error;
    }
  }

  private ingestSharedJoinSnapshotBatch(
    entry: SharedRightJoinEntry,
    rawRows: readonly RowData[]
  ): void {
    if (rawRows.length === 0) return;
    this.ivmStore.runInTransaction(() => {
      const items: Array<
        [KeyValue<string, [string, TupleValues]>, number]
      > = [];
      for (const rawRow of rawRows) {
        const coerced = coerceBaseRow(rawRow, entry.relation);
        if (entry.rowGate && !entry.rowGate(coerced)) continue;
        this.putOrAddSharedBaseRow(entry, coerced, 1);
        const joinItem = entry.descriptor.mapCoercedRowToJoinItem(coerced);
        if (joinItem) {
          items.push([joinItem, 1]);
        }
      }
      if (items.length > 0) {
        const deltaB = buildDeltaMapFromItems(items);
        this.ivmStore.commitSharedDeltaMap(entry.sharedHandle, deltaB);
      }
    });
  }

  private tryRestoreSharedJoinsFromDisk(
    inst: LiveQueryInstance,
    pushdowns: ReadonlyMap<string, TablePushdownPredicate>
  ): boolean {
    const sharedDescs = inst.getSharedRightTables();
    if (sharedDescs.size === 0) return true;

    const restoredEntries: SharedRightJoinEntry[] = [];
    for (const [tKey, desc] of sharedDescs) {
      const existing = this.activeSharedJoins.get(desc.sharedHandle);
      if (existing) {
        restoredEntries.push(existing);
        continue;
      }
      const persisted = this.ivmStore.getQueryState(desc.sharedHandle);
      if (!persisted || persisted.fences.length === 0) {
        return false;
      }
      const f = persisted.fences[0]!;
      const entry: SharedRightJoinEntry = {
        sharedHandle: desc.sharedHandle,
        tableKey: tKey,
        relation: f.relation,
        snapshotLsn: f.snapshotLsn,
        pgSnapshot: f.pgSnapshot,
        lastAppliedLsn:
          persisted.lastAppliedLsn > f.snapshotLsn
            ? persisted.lastAppliedLsn
            : f.snapshotLsn,
        pkColumns: f.relation.columns
          .filter((c) => c.isKey)
          .map((c) => c.name),
        rowGate: compileTableRowGate(pushdowns.get(tKey), f.relation, []),
        descriptor: desc,
        refHandles: new Set(),
      };
      this.registerSharedJoinEntry(entry);
      restoredEntries.push(entry);
    }

    for (const entry of restoredEntries) {
      this.bindHandleToSharedJoin(inst.handle, entry);
    }
    return true;
  }

  private shouldApplyTxToSharedEntry(
    tx: CommittedTransaction,
    entry: SharedRightJoinEntry
  ): boolean {
    if (entry.pgSnapshot && tx.xid > 0) {
      return !isVisibleInSnapshot(tx.xid, entry.pgSnapshot);
    }
    const fenceLsn =
      entry.lastAppliedLsn > entry.snapshotLsn
        ? entry.lastAppliedLsn
        : entry.snapshotLsn;
    if (fenceLsn > 0n && tx.lsn > 0n) {
      return tx.lsn > fenceLsn;
    }
    return true;
  }

  private computeSharedBaseRowIdentity(
    entry: SharedRightJoinEntry,
    row: RowData
  ): string {
    if (entry.pkColumns.length > 0) {
      let k = "PK";
      for (const pk of entry.pkColumns) {
        k += `|${canonicalValueKey(row[pk])}`;
      }
      return k;
    }
    let k = "FULL";
    for (const col of entry.relation.columns) {
      k += `|${canonicalValueKey(row[col.name])}`;
    }
    return k;
  }

  private putOrAddSharedBaseRow(
    entry: SharedRightJoinEntry,
    coercedRow: RowData,
    delta: number
  ): void {
    if (
      entry.relation.replicaIdentity === "f" &&
      !rowMayContainToastedValues(coercedRow)
    ) {
      return;
    }
    const id = this.computeSharedBaseRowIdentity(entry, coercedRow);
    if (entry.pkColumns.length > 0 && delta === 1) {
      this.ivmStore.putPkBaseRow(
        entry.sharedHandle,
        entry.tableKey,
        id,
        coercedRow
      );
      return;
    }
    this.ivmStore.addBaseRowDelta(
      entry.sharedHandle,
      entry.tableKey,
      id,
      coercedRow,
      delta
    );
  }

  private removeOrSubtractSharedBaseRow(
    entry: SharedRightJoinEntry,
    coercedRow: RowData
  ): void {
    if (
      entry.relation.replicaIdentity === "f" &&
      !rowMayContainToastedValues(coercedRow)
    ) {
      return;
    }
    const id = this.computeSharedBaseRowIdentity(entry, coercedRow);
    if (entry.pkColumns.length > 0) {
      this.ivmStore.deletePkBaseRow(entry.sharedHandle, entry.tableKey, id);
      return;
    }
    this.ivmStore.addBaseRowDelta(
      entry.sharedHandle,
      entry.tableKey,
      id,
      coercedRow,
      -1
    );
  }

  private resolveStoredSharedOldRow(
    entry: SharedRightJoinEntry,
    rawOld: RowData,
    cache?: PreCoercedChangeCache
  ): { row: RowData; wasStored: boolean } {
    const coercedPartial =
      cache?.coercedOld ??
      cache?.coercedKey ??
      coerceBaseRow(rawOld, entry.relation);
    if (entry.pkColumns.length > 0) {
      const id = this.computeSharedBaseRowIdentity(entry, coercedPartial);
      const stored = this.ivmStore.getBaseRow(
        entry.sharedHandle,
        entry.tableKey,
        id
      );
      if (stored) {
        return { row: stored, wasStored: true };
      }
    }
    return { row: coercedPartial, wasStored: false };
  }

  private buildSharedJoinDeltaForTx(
    entry: SharedRightJoinEntry,
    tx: CommittedTransaction,
    coercedCache: WeakMap<WalChange, PreCoercedChangeCache>
  ): Map<string, DeltaBucket<string, [string, TupleValues]>> {
    const items: Array<
      [KeyValue<string, [string, TupleValues]>, number]
    > = [];
    let truncated = false;
    let baseTruncateMap: Map<
      string,
      DeltaBucket<string, [string, TupleValues]>
    > | null = null;

    for (const change of tx.changes) {
      if (change.kind === "truncate") {
        const matches = change.relations.some(
          (r) => `${r.schema}.${r.table}` === entry.tableKey
        );
        if (!matches) continue;
        if (!truncated) {
          truncated = true;
          baseTruncateMap = this.ivmStore.buildTruncateDeltaForSharedIndex<
            [string, TupleValues]
          >(entry.sharedHandle);
        }
        items.length = 0;
        this.ivmStore.clearBaseRowsForTable(
          entry.sharedHandle,
          entry.tableKey
        );
        continue;
      }

      if (
        `${change.relation.schema}.${change.relation.table}` !== entry.tableKey
      ) {
        continue;
      }

      const cCache = coercedCache.get(change);

      if (change.kind === "insert") {
        const coercedNew = getCoercedNewRow(change, entry.relation, cCache);
        if (entry.rowGate && !entry.rowGate(coercedNew)) continue;
        this.putOrAddSharedBaseRow(entry, coercedNew, 1);
        const joinItem = entry.descriptor.mapCoercedRowToJoinItem(coercedNew);
        if (joinItem) items.push([joinItem, 1]);
      } else if (change.kind === "delete") {
        const rawOld = change.oldRow ?? change.keyRow;
        if (!rawOld) continue;
        const { row: resolvedOld, wasStored } = change.oldRow
          ? {
              row: getCoercedOldRow(change, entry.relation, cCache)!,
              wasStored: false,
            }
          : this.resolveStoredSharedOldRow(entry, rawOld, cCache);
        if (!wasStored && entry.rowGate && !entry.rowGate(resolvedOld)) {
          continue;
        }
        this.removeOrSubtractSharedBaseRow(entry, resolvedOld);
        const joinItem = entry.descriptor.mapCoercedRowToJoinItem(resolvedOld);
        if (joinItem) items.push([joinItem, -1]);
      } else if (change.kind === "update") {
        const rawOld = change.oldRow ?? change.keyRow;
        let resolvedOld: RowData | null = null;
        let oldPassedGate = false;

        if (rawOld) {
          if (change.oldRow && change.unchangedToastColumns.size === 0) {
            resolvedOld = getCoercedOldRow(change, entry.relation, cCache)!;
            oldPassedGate = !entry.rowGate || entry.rowGate(resolvedOld);
          } else {
            const res = this.resolveStoredSharedOldRow(entry, rawOld, cCache);
            resolvedOld = res.row;
            oldPassedGate =
              res.wasStored || !entry.rowGate || entry.rowGate(resolvedOld);
          }
        }

        let coercedNew: RowData;
        if (change.unchangedToastColumns.size > 0 && resolvedOld) {
          const mergedRawNew: RowData = { ...change.newRow };
          for (const toastCol of change.unchangedToastColumns) {
            if (mergedRawNew[toastCol] === undefined) {
              mergedRawNew[toastCol] = resolvedOld[toastCol];
            }
          }
          coercedNew = coerceBaseRow(mergedRawNew, entry.relation);
        } else {
          coercedNew = getCoercedNewRow(change, entry.relation, cCache);
        }

        const newPassedGate = !entry.rowGate || entry.rowGate(coercedNew);
        if (!oldPassedGate && !newPassedGate) continue;

        if (
          entry.pkColumns.length > 0 &&
          oldPassedGate &&
          newPassedGate &&
          resolvedOld
        ) {
          const elideCompact = entry.relation.replicaIdentity === "f";
          const oldStored =
            !elideCompact || rowMayContainToastedValues(resolvedOld);
          const newNeedsStore =
            !elideCompact || rowMayContainToastedValues(coercedNew);

          if (oldStored || newNeedsStore) {
            const oldId = this.computeSharedBaseRowIdentity(entry, resolvedOld);
            const newId = this.computeSharedBaseRowIdentity(entry, coercedNew);
            if (oldId === newId) {
              if (newNeedsStore) {
                this.ivmStore.putPkBaseRow(
                  entry.sharedHandle,
                  entry.tableKey,
                  newId,
                  coercedNew
                );
              } else if (oldStored) {
                this.ivmStore.deletePkBaseRow(
                  entry.sharedHandle,
                  entry.tableKey,
                  oldId
                );
              }
            } else {
              if (oldStored) {
                this.ivmStore.deletePkBaseRow(
                  entry.sharedHandle,
                  entry.tableKey,
                  oldId
                );
              }
              if (newNeedsStore) {
                this.ivmStore.putPkBaseRow(
                  entry.sharedHandle,
                  entry.tableKey,
                  newId,
                  coercedNew
                );
              }
            }
          }
          const oldJoinItem =
            entry.descriptor.mapCoercedRowToJoinItem(resolvedOld);
          if (oldJoinItem) items.push([oldJoinItem, -1]);
          const newJoinItem =
            entry.descriptor.mapCoercedRowToJoinItem(coercedNew);
          if (newJoinItem) items.push([newJoinItem, 1]);
        } else {
          if (oldPassedGate && resolvedOld) {
            this.removeOrSubtractSharedBaseRow(entry, resolvedOld);
            const oldJoinItem =
              entry.descriptor.mapCoercedRowToJoinItem(resolvedOld);
            if (oldJoinItem) items.push([oldJoinItem, -1]);
          }
          if (newPassedGate) {
            this.putOrAddSharedBaseRow(entry, coercedNew, 1);
            const newJoinItem =
              entry.descriptor.mapCoercedRowToJoinItem(coercedNew);
            if (newJoinItem) items.push([newJoinItem, 1]);
          }
        }
      }
    }

    if (!baseTruncateMap) {
      return items.length > 0 ? buildDeltaMapFromItems(items) : new Map();
    }
    if (items.length === 0) {
      return baseTruncateMap;
    }
    // Merge post-truncate inserts into `baseTruncateMap`
    const postMap = buildDeltaMapFromItems(items);
    for (const [idxKey, postB] of postMap) {
      const existingB = baseTruncateMap.get(idxKey);
      if (!existingB) {
        baseTruncateMap.set(idxKey, postB);
      } else {
        for (const [valHash, pe] of postB.entries) {
          const ee = existingB.entries.get(valHash);
          if (!ee) {
            existingB.entries.set(valHash, pe);
          } else {
            const nextM = ee.mult + pe.mult;
            if (nextM === 0) existingB.entries.delete(valHash);
            else ee.mult = nextM;
          }
        }
        existingB.totalMult += postB.totalMult;
        if (existingB.entries.size === 0 && existingB.totalMult === 0) {
          baseTruncateMap.delete(idxKey);
        }
      }
    }
    return baseTruncateMap;
  }

  private registerInstance(inst: LiveQueryInstance): void {
    this.byHandle.set(inst.handle, inst);
    this.byQueryKey.set(inst.queryKey, inst);
    this.attachSharedJoinsForInstance(inst);
    // Restored queries learn their tables here (#118). A table already tracked keeps the
    // relation it has, which may be fresher than the one this query was built on.
    for (const rel of inst.getTableRelations()) {
      if (!this.hierarchyRoots.has(`${rel.schema}.${rel.table}`)) {
        this.trackHierarchy(rel);
      }
    }

    const sharedTables = inst.getSharedRightTables();
    const pushdowns = this.pushdownsByHandle.get(inst.handle);
    const eqBindingsForHandle = new Map<
      string,
      { col: string; valKey: string }
    >();

    for (const qt of inst.baseTables) {
      const tKey = `${qt.schema}.${qt.table}`;
      let router = this.tableRouters.get(tKey);
      if (!router) {
        router = {
          unpartitioned: new Set(),
          equalityIndex: new Map(),
          all: new Set(),
        };
        this.tableRouters.set(tKey, router);
      }
      router.all.add(inst);

      // Shared right-hand equijoin tables route WAL mutations in `O(1)` via `ivm_shared_key_subs`!
      if (sharedTables.has(tKey)) {
        continue;
      }

      const rel = this.knownRelationsByName.get(tKey);
      const push = pushdowns?.get(tKey);
      let bestCol: string | null = null;
      let bestValKey: string | null = null;
      let bestBucketSize = Number.POSITIVE_INFINITY;
      let bestColDistinct = -1;

      if (rel && push && push.equalityCandidates.length > 0) {
        for (const cand of push.equalityCandidates) {
          const colInfo = rel.columns[findColumnIndex(rel.columns, cand.column)];
          if (!colInfo || (colInfo.dimensions ?? 0) > 0) continue;
          const tName = colInfo.typeName.toLowerCase();
          if (!EXACT_EQUALITY_PARTITION_TYPES.has(tName)) continue;

          const coercedVal = coerceTypedValue(cand.rawValue, colInfo.typeName, 0);
          if (coercedVal === null || coercedVal === undefined) continue;
          if (typeof coercedVal === "number" && !Number.isFinite(coercedVal)) {
            continue;
          }
          if (
            (tName === "int2" ||
              tName === "int4" ||
              tName === "oid") &&
            typeof coercedVal === "number" &&
            !Number.isInteger(coercedVal)
          ) {
            continue;
          }

          const valKey = canonicalValueKey(coercedVal);
          const colMap = router.equalityIndex.get(colInfo.name);
          const bSize = colMap?.get(valKey)?.size ?? 0;
          const distinct = colMap?.size ?? 0;
          if (
            bSize < bestBucketSize ||
            (bSize === bestBucketSize && distinct > bestColDistinct)
          ) {
            bestCol = colInfo.name;
            bestValKey = valKey;
            bestBucketSize = bSize;
            bestColDistinct = distinct;
          }
        }
      }

      if (bestCol !== null && bestValKey !== null) {
        let colMap = router.equalityIndex.get(bestCol);
        if (!colMap) {
          colMap = new Map();
          router.equalityIndex.set(bestCol, colMap);
        }
        let set = colMap.get(bestValKey);
        if (!set) {
          set = new Set();
          colMap.set(bestValKey, set);
        }
        set.add(inst);
        eqBindingsForHandle.set(tKey, { col: bestCol, valKey: bestValKey });
      } else {
        router.unpartitioned.add(inst);
      }
    }

    if (eqBindingsForHandle.size > 0) {
      this.instanceTableEqBinding.set(inst.handle, eqBindingsForHandle);
    }
  }

  private unregisterInstance(inst: LiveQueryInstance): void {
    this.byHandle.delete(inst.handle);
    this.pushdownsByHandle.delete(inst.handle);
    this.unbindPrincipalsForHandle(inst.handle);
    if (this.byQueryKey.get(inst.queryKey) === inst) {
      this.byQueryKey.delete(inst.queryKey);
    }
    this.detachSharedJoinsForHandle(inst.handle);

    const eqBindings = this.instanceTableEqBinding.get(inst.handle);
    this.instanceTableEqBinding.delete(inst.handle);

    for (const qt of inst.baseTables) {
      const tKey = `${qt.schema}.${qt.table}`;
      const router = this.tableRouters.get(tKey);
      if (!router) continue;
      router.all.delete(inst);
      router.unpartitioned.delete(inst);

      const binding = eqBindings?.get(tKey);
      if (binding) {
        const colMap = router.equalityIndex.get(binding.col);
        if (colMap) {
          const set = colMap.get(binding.valKey);
          if (set) {
            set.delete(inst);
            if (set.size === 0) colMap.delete(binding.valKey);
          }
          if (colMap.size === 0) router.equalityIndex.delete(binding.col);
        }
      }

      if (router.all.size === 0) {
        this.tableRouters.delete(tKey);
      }
    }
    if (this.publicationManager && inst.baseTables.length > 0) {
      void this.publicationManager.removeShape(inst.handle).catch(() => {});
    }
  }

  private async rehydratePersistedQueries(): Promise<void> {
    recoverInterruptedSnapshotRewrites(this.store);
    const handles = this.store.listHandles();
    let liveHandles = handles.filter((h) => h.startsWith(LIVE_HANDLE_PREFIX));
    if (liveHandles.length === 0) return;

    if (
      this.maxPersistedQueries > 0 &&
      liveHandles.length > this.maxPersistedQueries
    ) {
      // Keep the newest `maxPersistedQueries` handles and purge older excess handles from disk
      const excessCount = liveHandles.length - this.maxPersistedQueries;
      const toPurge = liveHandles.slice(0, excessCount);
      liveHandles = liveHandles.slice(excessCount);
      for (const h of toPurge) {
        this.ivmStore.deleteQueryAll(h);
        this.store.deleteShape(h);
      }
    }

    await ensurePgParserLoaded();

    for (const handle of liveHandles) {
      const meta = this.store.getShapeMeta(handle);
      if (
        !meta ||
        meta.definition.table !== "__live_sql__" ||
        !meta.definition.where
      ) {
        continue;
      }
      try {
        const sql = meta.definition.where;
        const params = decodeParamsRecord(meta.definition.params);
        const schema = meta.definition.schema || this.defaultSchema;
        const parsed = await parseLiveSelect(sql, schema);

        // Fast Path: Zero-Resnapshot Instant Restart from persisted `SqliteIvmStateStore`!
        const persistedIvm =
          this.rehydrateMode === "persisted"
            ? this.ivmStore.getQueryState(handle)
            : null;

        if (persistedIvm && persistedIvm.queryKey === meta.shapeKey) {
          for (const f of persistedIvm.fences) {
            this.recordKnownRelation(f.relation);
          }
          const pushdowns = extractTablePushdownPredicates({
            parsed,
            params,
            defaultSchema: schema,
            knownRelations: this.knownRelationsByName,
          });
          this.pushdownsByHandle.set(handle, pushdowns);

          const inst = new LiveQueryInstance({
            handle,
            queryKey: meta.shapeKey,
            sql: parsed.sql,
            params,
            defaultSchema: schema,
            baseTables: parsed.baseTables,
            store: this.store,
            ivmStore: this.ivmStore,
            enableSharedRightJoin: true,
            parsedSelect: parsed,
            pushdownByTable: pushdowns,
            chunkBytesThreshold:
              meta.chunkBytesThreshold ?? this.chunkBytesThreshold,
            autoCompactThreshold: this.autoCompactThreshold,
            autoCompactKeepTail: this.autoCompactKeepTail,
            maxQueryWorkBudget: this.maxQueryWorkBudget,
          });

          if (
            inst.rehydrateFromPersistedIvmState(persistedIvm) &&
            this.tryRestoreSharedJoinsFromDisk(inst, pushdowns)
          ) {
            this.registerInstance(inst);
            if (this.publicationManager && persistedIvm.fences.length > 0) {
              const snapRels = this.publicationRelsFor(
                persistedIvm.fences.map((f) => f.relation)
              );
              this.pendingPublicationRels.set(handle, {
                rels: snapRels,
                fromPersistedIvm: true,
              });
            }
            continue;
          }
        }

        // Fallback: Streaming pushed-down snapshot reconciliation against `ShapeLogStore`
        const pushdowns = extractTablePushdownPredicates({
          parsed,
          params,
          defaultSchema: schema,
          knownRelations: this.knownRelationsByName,
        });
        this.pushdownsByHandle.set(handle, pushdowns);

        const inst = new LiveQueryInstance({
          handle,
          queryKey: meta.shapeKey,
          sql: parsed.sql,
          params,
          defaultSchema: schema,
          baseTables: parsed.baseTables,
          store: this.store,
          ivmStore: this.ivmStore,
          enableSharedRightJoin: true,
          parsedSelect: parsed,
          pushdownByTable: pushdowns,
          chunkBytesThreshold:
            meta.chunkBytesThreshold ?? this.chunkBytesThreshold,
          autoCompactThreshold: this.autoCompactThreshold,
          autoCompactKeepTail: this.autoCompactKeepTail,
          maxQueryWorkBudget: this.maxQueryWorkBudget,
        });

        const walBuf = this.createInFlightWalBuffer(
          parsed.baseTables.map((qt) => `${qt.schema}.${qt.table}`),
          pushdowns,
          params
        );
        try {
          let metas: Map<string, TableSnapshotMeta>;
          try {
            metas = await this.streamSnapshotsIntoInstance(
              inst,
              parsed,
              pushdowns,
              true,
              walBuf,
              async (streamedMetas) => {
                if (
                  !this.deferPublicationRestore &&
                  this.publicationManager &&
                  parsed.baseTables.length > 0
                ) {
                  const snapRels = this.publicationRelsFor(
                    [...streamedMetas.values()].map((m) => m.relation)
                  );
                  await this.publicationManager.addShape(handle, snapRels);
                }
              }
            );
          } finally {
            this.unregisterInFlightWalBuffer(walBuf);
          }
          this.replayBufferedWalOnInstance(inst, walBuf);
          this.registerInstance(inst);
          if (
            this.deferPublicationRestore &&
            this.publicationManager &&
            parsed.baseTables.length > 0
          ) {
            const snapRels = this.publicationRelsFor(
              [...metas.values()].map((m) => m.relation)
            );
            this.pendingPublicationRels.set(handle, {
              rels: snapRels,
              fromPersistedIvm: false,
            });
          }
        } finally {
          walBuf.dispose();
        }
      } catch (err) {
        this.pendingPublicationRels.delete(handle);
        this.pushdownsByHandle.delete(handle);
        this.ivmStore.deleteQueryAll(handle);
        this.store.deleteShape(handle);
        this.onQueryError?.(
          handle,
          err instanceof Error ? err : new Error(String(err))
        );
      }
    }

    if (!this.deferPublicationRestore && this.publicationManager) {
      await this.restorePublication();
    }
  }
}

function decodeParamsRecord(
  rec: Record<string, unknown> | undefined
): unknown[] {
  if (!rec) return [];
  const indices = Object.keys(rec)
    .map((k) => Number(k))
    .filter((n) => Number.isInteger(n) && n >= 1);
  if (indices.length === 0) return [];
  const maxIdx = Math.max(...indices);
  const out = new Array<unknown>(maxIdx).fill(null);
  for (let i = 1; i <= maxIdx; i++) {
    const v = rec[String(i)];
    out[i - 1] = v === undefined ? null : v;
  }
  return out;
}
