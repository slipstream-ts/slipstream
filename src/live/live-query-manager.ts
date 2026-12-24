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

import { createEventReporter, type EventHook } from "../server-events.ts";
import { memorySample, refreshDarwinPressure, watchMemory, type MemorySample, type Pressure } from "./memory-pressure.ts";
import { diskSample } from "./query-pressure.ts";
import { createHash, randomUUID } from "node:crypto";
// @ts-ignore - `node:sqlite` is built into Node.js 24+ and Bun 1.4+
import type { DatabaseSync } from "node:sqlite";
import type { KeyValue } from "@tanstack/db-ivm";
import { computeShapeKey } from "../engine/key.ts";
import { PartitionRegistry } from "../engine/partitions.ts";
import { isStorageWriteError } from "../storage/errors.ts";
import {
  registerEqualityRoute,
  unregisterEqualityRoute,
  type IndexedEqualityEntry,
} from "../engine/table-router.ts";
import { coerceTypedValue } from "../pg/oids.ts";
import { getOwn, setOwn } from "../own-keys.ts";
import {
  compileShapeDefinitionToSql,
  prepareShapeWhereFilter,
  type ShapeWireConfig,
} from "./shape-adapter.ts";
import { ShapeValidationError, notSyncableMessage } from "../engine/key.ts";
import { findShapeSubqueryProblems } from "./shape-subquery-checks.ts";
import { restoreWhereConstants } from "../where/constants.ts";
import { canonicalizeUuid } from "../where/pgtypes.ts";
import {
  compileWhereClause,
  type CompiledWhereFilter,
} from "../where/evaluator.ts";
import {
  evaluateSubsetInMemory,
  normalizeAndValidateSubset,
} from "../where/subset.ts";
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
  AppliedCommit,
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
  getCoercedNewRow,
  getCoercedOldRow,
  LiveQueryInstance,
  SORT_KEY_SUFFIX,
  recoverInterruptedSnapshotRewrites,
  rowMayContainToastedValues,
  type LiveQueryRollbackPoint,
  type StatelessRehydrateOp,
  type PreCoercedChangeCache,
  type TableSnapshotMeta,
} from "./live-query-instance.ts";
import {
  resolveLiveEvalLimits,
  withAmbientLiveEvalLimits,
  type LiveEvalLimits,
} from "./eval-limits.ts";
import {
  ensurePgParserLoaded,
  LiveSqlValidationError,
  normalizeSqlForQueryKey,
  parseLiveSelect,
  parseLiveSelectSync,
  type ParsedLiveSelect,
} from "./pg-ast.ts";
import {
  compileTableRowGate,
  extractTablePushdownPredicates,
  snapshotProjection,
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

class RestoreHorizonError extends Error {}

export class SnapshotWalBufferOverflowError extends Error {
  public readonly statusCode = 503;
  constructor(message: string) {
    super(message);
    this.name = "SnapshotWalBufferOverflowError";
  }
}

/** A request waiting in line for a snapshot slot (#163). */
interface SnapshotSlotWaiter {
  grant(): void;
  refuse(err: Error): void;
}

function normalizeQueryParamForKey(value: unknown): unknown {
  if (typeof value === "bigint") return { __bigint__: value.toString(10) };
  if (value instanceof Date) return value.toISOString();
  if (Array.isArray(value)) return value.map(normalizeQueryParamForKey);
  if (value !== null && typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const k of Object.keys(value as Record<string, unknown>).sort()) {
      setOwn(out, k, normalizeQueryParamForKey((value as Record<string, unknown>)[k]));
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
  onEvent?: EventHook;
  store: ShapeLogStore;
  snapshotProvider: SnapshotProvider;
  publicationManager?: PublicationManager;
  /** Defer `restorePublication()` during startup so `startServer` can coordinate with `ShapeManager`. */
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
   * Maximum number of concurrent in-flight snapshot initializations/wakes (default: `64`; `0`
   * disables). Further ones wait in line for a free slot (see `snapshotQueueWaitMs`).
   */
  maxConcurrentSnapshots?: number;
  /**
   * How long a new query or wake waits in line for a snapshot slot before it is refused with
   * `SnapshotWalBufferOverflowError` (HTTP 503 `Retry-After: 1`) (default: `10000` ms; `0`
   * refuses at once, as before #163).
   */
  snapshotQueueWaitMs?: number;
  /**
   * Most requests that may wait in line for a snapshot slot at once; more are refused with
   * HTTP 503 `Retry-After: 1` (default: `16 * maxConcurrentSnapshots`).
   */
  maxQueuedSnapshots?: number;
  /**
   * Hard global cap on total persisted live query handles in memory and SQLite (`byHandle` + `ShapeLogStore` + `SqliteIvmStateStore`).
   * When full, the least recently used query that is not in use (see `queryInUseGraceMs`) is deleted to make room;
   * if every query is in use, the new one is refused with HTTP 503 (default: automatic pressure checks; `0` disables the count cap).
   */
  maxPersistedQueries?: number;
  /**
   * Hard per-tenant/principal cap on persisted live query handles (`principalId`), preventing one tenant from filling shared memory/disk or evicting other tenants (default: `512`; `0` disables).
   * Requests without a `principalId` (the HTTP handler leaves it out for a shared `SLIPSTREAM_SECRET` and for servers without auth) only count towards `maxPersistedQueries`.
   */
  maxPersistedQueriesPerPrincipal?: number;
  /**
   * How long after a client's last request a query still counts as in use (default: `60_000`).
   * A query with a parked long-poll or open SSE stream is always in use. Queries in use are never
   * deleted to make room under `maxPersistedQueries` / `maxPersistedQueriesPerPrincipal`, so a client
   * that follows a query is not sent `409 must-refetch` in the moment between two long-polls (#90).
   * `0` restores the old rule (only a parked request protects a query).
   */
  queryInUseGraceMs?: number;
  /** Per-step and materialized output tuple work budget for stateful DBSP queries (default: `500_000`). */
  maxQueryWorkBudget?: number;
  /**
   * Time and size limits for evaluating one query (#70). Fields left out come from
   * `SLIPSTREAM_LIVE_MAX_EVAL_MS`, `SLIPSTREAM_LIVE_MAX_VALUE_BYTES` and
   * `SLIPSTREAM_LIVE_MAX_BUILT_BYTES` (defaults 500 ms, 1 MiB, 64 MiB).
   */
  evalLimits?: Partial<LiveEvalLimits>;
  defaultSchema?: string;
  chunkBytesThreshold?: number;
  onQueryError?: (handle: string, error: Error) => void;
}

export interface SubscribeLiveQueryRequest {
  /** The consumer supports incremental order keys and may read the order values. */
  sortKeys?: boolean;
  sql: string;
  params?: readonly unknown[];
  handle?: string;
  principalId?: string;
  /** Optional default schema for unqualified table references (e.g. a shape's own schema). */
  defaultSchema?: string;
  /** Optional Electric `/v1/shape` wire compatibility mode (`"schema"."table"/"pk"` keys, `replica=default|full`). */
  shapeConfig?: ShapeWireConfig;
  /** Optional explicit dedup key (e.g. `computeShapeKey(def)` for `/v1/shape`). */
  customQueryKey?: string;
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
const DEFAULT_SNAPSHOT_QUEUE_WAIT_MS = 10_000;
const DEFAULT_QUEUED_SNAPSHOTS_PER_SLOT = 16;
const INFLIGHT_WAL_REPLAY_PAGE_SIZE = 128;
const DEFAULT_MAX_PERSISTED_QUERIES_PER_PRINCIPAL = 512;
const DEFAULT_QUERY_IN_USE_GRACE_MS = 60_000;
/** At most one log line per kind of limit event in this window. */
const QUERY_LIMIT_LOG_INTERVAL_MS = 10_000;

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
  /** Hibernated queries with operator state on this table, not yet marked dirty. */
  readonly cleanHibernated: Set<LiveQueryInstance>;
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

/**
 * What is known about the transaction that is arriving through the WAL intake
 * (#98): which of its changes were kept, which were let go, and who wanted them.
 * Table keys are the tables changes are routed to, so a change to a partition
 * counts for the partition and for its partitioned parent.
 */
interface LiveTxIntakeState {
  /** More was wanted than fits in memory: nothing but TRUNCATEs is kept any more. */
  overflowed: boolean;
  /** Tables with a kept change. */
  wantedTables: Set<string>;
  /** Tables with a change that was let go, wanted or not. */
  droppedTables: Set<string>;
  /** Tables whose change was let go while no parent table was known for them. */
  droppedWithoutRoot: Set<string>;
  /** Tables with a change that could not be decoded (#308): nobody could be asked about it. */
  unreadableTables: Set<string>;
  /** Tables where something took every change (snapshot in flight, shared join, unpartitioned or hibernated query). */
  tableWideTables: Set<string>;
  /** Partitioned queries whose partition a change fell into. */
  partitionedQueries: Set<LiveQueryInstance>;
  /**
   * Queries registered while the transaction was arriving. Changes that came
   * before were not routed to them, so what they wanted of it is not known.
   */
  newcomers: Set<LiveQueryInstance>;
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

export class LiveQueryManager {
  private readonly store: ShapeLogStore;
  private readonly ivmStore: SqliteIvmStateStore;
  private readonly ownsIvmStore: boolean;
  /**
   * Whether the operator state rolls back with the shape log's store transaction. Only
   * then can a WAL commit that failed to store keep the queries it reached (#130).
   */
  private readonly ivmRollsBackWithStore: boolean;
  private readonly deferPublicationRestore: boolean;
  private readonly rehydrateMode: "persisted" | "resnapshot";
  private readonly snapshotBatchSize: number;
  private readonly idleQueryTtlMs?: number;
  private readonly abandonedQueryTtlMs?: number;
  private readonly maxActiveQueries?: number;
  private readonly autoCompactThreshold: number;
  private readonly autoCompactKeepTail: number;
  private readonly maxConcurrentSnapshots: number;
  private readonly snapshotQueueWaitMs: number;
  private readonly maxQueuedSnapshots: number;
  /**
   * Requests waiting for a snapshot slot, first come first served (#163). A burst larger than
   * `maxConcurrentSnapshots` (a deploy, a reconnect storm) waits here instead of being refused.
   */
  private readonly snapshotSlotWaiters: SnapshotSlotWaiter[] = [];
  /** Slots handed to a waiter that has not resumed yet; they count as taken. */
  private snapshotSlotsHanded = 0;
  /** Creations and wakes waiting in line, shared by every request for the same query. */
  private readonly queuedCreates = new Map<string, Promise<LiveQueryInstance>>();
  private readonly queuedWakes = new Map<string, Promise<void>>();
  private readonly maxPersistedQueries: number;
  /** @internal Shared by the HTTP and replication paths. */
  readonly events?: ReturnType<typeof createEventReporter>;
  private readonly diskFiles: string[];
  private stopWatchingMemory?: () => void;
  private pressureTimer?: ReturnType<typeof setInterval>;
  private disk: Pressure = "normal";
  private memory: Pressure = "normal";
  private createsUntilSample = 0;
  private diskVictims = 0;
  private compactionAttempted = new WeakSet<LiveQueryInstance>();
  private readonly retryCleanupAt = new WeakMap<LiveQueryInstance, number>();
  private readonly maxPersistedQueriesPerPrincipal: number;
  private readonly queryInUseGraceMs: number;
  private readonly queryLimitLog = new Map<
    string,
    { lastLoggedAtMs: number; suppressed: number }
  >();
  private readonly maxQueryWorkBudget?: number;
  private readonly evalLimits: LiveEvalLimits;
  private readonly snapshotProvider: SnapshotProvider;
  private readonly publicationManager?: PublicationManager;
  private readonly defaultSchema: string;
  private readonly chunkBytesThreshold?: number;
  private readonly onQueryError?: (handle: string, error: Error) => void;

  private readonly pendingRelations = new Map<string, Promise<RelationInfo | null>>();
  // The validation read can also supply publication and snapshot metadata for
  // this exact creation attempt. Never reuse it after queueing or a reset.
  private readonly validatedRelations = new WeakMap<ShapeWireConfig, { epoch: number; relation: RelationInfo }>();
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
  private readonly instanceTableEqBinding = new Map<
    string,
    Map<string, IndexedEqualityEntry>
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
  public readonly partitions = new PartitionRegistry();
  private readonly pendingPublicationRels = new Map<
    string,
    { rels: PublishedRelation[]; fromPersistedIvm: boolean }
  >();
  private assembler: PgOutputTransactionAssembler | null = null;
  private globalLastSeenLsn = 0n;
  private resetEpoch = 0;
  /**
   * Set while a transaction is being received through the WAL intake (#98).
   * See `beginTransactionIntake`.
   */
  private intake: LiveTxIntakeState | null = null;
  private draining = false;
  private rehydratedPromise: Promise<void> | null = null;
  private idleSweepPending = false;
  private idleSweepTimer: ReturnType<typeof setInterval> | null = null;
  private closed = false;

  constructor(options: LiveQueryManagerOptions) {
    this.store = options.store;
    if (options.onEvent) this.events = createEventReporter(options.onEvent);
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
    const logFile = (options.store as { filename?: string }).filename;
    this.diskFiles = [...new Set([logFile, this.ivmStore.filename])]
      .filter((f): f is string => !!f && f !== ":memory:");
    this.ivmRollsBackWithStore = this.ivmStore.sharesTransactionsWith(
      (
        options.store as unknown as {
          getSharedSqliteHandle?: () => SharedSqliteDatabase;
        }
      ).getSharedSqliteHandle?.()
    );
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
    this.snapshotQueueWaitMs = Math.max(
      0,
      options.snapshotQueueWaitMs ?? DEFAULT_SNAPSHOT_QUEUE_WAIT_MS
    );
    this.maxQueuedSnapshots = Math.max(
      0,
      options.maxQueuedSnapshots ??
        this.maxConcurrentSnapshots * DEFAULT_QUEUED_SNAPSHOTS_PER_SLOT
    );
    this.maxPersistedQueries = options.maxPersistedQueries ?? 0;
    this.maxPersistedQueriesPerPrincipal =
      options.maxPersistedQueriesPerPrincipal ??
      DEFAULT_MAX_PERSISTED_QUERIES_PER_PRINCIPAL;
    this.queryInUseGraceMs = Math.max(
      0,
      options.queryInUseGraceMs ?? DEFAULT_QUERY_IN_USE_GRACE_MS
    );
    this.maxQueryWorkBudget = options.maxQueryWorkBudget;
    this.evalLimits = resolveLiveEvalLimits(options.evalLimits);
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
      this.idleSweepTimer = setInterval(() => this.scheduleIdleSweep(), intervalMs);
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
    // The WAL intake lets a change go as soon as nothing wants it, before its
    // commit arrives. A snapshot that starts to listen on a table in the middle of
    // a transaction which has already let changes on that table go would be handed
    // the rest of the transaction without its beginning, and could not tell. Its
    // own snapshot usually contains that transaction (Postgres sends a transaction
    // after it committed), but not always (#126), so the buffer is failed now: the
    // request answers 503 and the client's retry starts after that transaction.
    const intake = this.intake;
    if (intake && intake.droppedTables.size > 0) {
      for (const tKey of buf.getRelevantTables()) {
        let missed = intake.droppedTables.has(tKey);
        if (!missed) {
          const parts = this.partitions.getPartitionsForRoot(tKey);
          if (parts) {
            for (const part of parts) {
              if (intake.droppedTables.has(part)) {
                missed = true;
                break;
              }
            }
          }
        }
        if (missed) {
          buf.triggerOverflow(
            `A large transaction on "${tKey}" is being received; retry once it has been applied`
          );
          return;
        }
      }
    }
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
    clearInterval(this.pressureTimer);
    this.stopWatchingMemory?.();
    this.rejectSnapshotSlotWaiters();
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
      this.rehydratedPromise = this.rehydratePersistedQueries().then(
        () => this.sweepOrphanedIvmState()
      ).catch((err) => {
        this.rehydratedPromise = null;
        throw err;
      });
    }
    await this.rehydratedPromise;
    if (!this.pressureTimer && !this.closed) {
      const sample = diskSample(this.diskFiles);
      this.updatePressure(memorySample(), sample.level, sample.availableDiskBytes);
      // Embedded users can close the shared SQLite store independently.
      const ref = new WeakRef(this);
      const stop = watchMemory(() => {
        const manager = ref.deref();
        if (manager && !manager.closed && !manager.ivmStore.isClosed()) manager.updatePressure(memorySample(), manager.disk);
      });
      this.stopWatchingMemory = stop;
      const timer = setInterval(() => {
        const manager = ref.deref();
        if (!manager || manager.ivmStore.isClosed()) {
          stop();
          clearInterval(timer);
          return;
        }
        const probe = refreshDarwinPressure();
        if (probe) void probe.then(() => {
          if (!manager.closed && !manager.ivmStore.isClosed()) manager.samplePressure();
        });
        else manager.samplePressure();
      }, 1000);
      timer.unref?.();
      this.pressureTimer = timer;
    }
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

    const toRestore: Array<{
      handle: string;
      relations: PublishedRelation[];
    }> = [];
    const toAdd: Array<Promise<void>> = [];
    for (const [handle, pending] of [...this.pendingPublicationRels.entries()]) {
      const inst = this.byHandle.get(handle);
      if (!inst || inst.isInvalidated()) {
        this.pendingPublicationRels.delete(handle);
        continue;
      }

      if (publishedByName) {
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

      if (typeof pm.restoreShapes === "function") {
        toRestore.push({ handle, relations: pending.rels });
      } else {
        toAdd.push(
          pm.addShape(handle, pending.rels).then(() => {
            this.pendingPublicationRels.delete(handle);
          })
        );
      }
    }

    if (toRestore.length > 0 && typeof pm.restoreShapes === "function") {
      await pm.restoreShapes(toRestore);
      for (const entry of toRestore) {
        this.pendingPublicationRels.delete(entry.handle);
      }
    }
    if (toAdd.length > 0) {
      await Promise.all(toAdd);
    }
  }

  public getGlobalLastSeenLsn(): bigint {
    const storeLsn = this.store.getLastAppliedLsn();
    return storeLsn > this.globalLastSeenLsn ? storeLsn : this.globalLastSeenLsn;
  }

  /**
   * The position up to which every commit is in the stored logs. `getGlobalLastSeenLsn`
   * can be ahead of it: a new shape's snapshot raises that one to the snapshot's LSN
   * while commits before it are still to be applied to the other shapes.
   */
  public getAppliedLsn(): bigint {
    return this.store.getLastAppliedLsn();
  }

  public getByHandle(handle: string): LiveQueryInstance | undefined {
    return this.byHandle.get(handle);
  }

  public getByQueryKey(key: string): LiveQueryInstance | undefined {
    return this.byQueryKey.get(key);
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

  // Walk the map in place. Cap the pass at its original size so a steady
  // stream of new handles cannot extend it forever. Each SQLite operation
  // is synchronous, so the time budget is checked between handles.
  private scheduleIdleSweep(): void {
    if (this.idleSweepPending || this.closed || this.draining) return;
    this.idleSweepPending = true;
    const now = Date.now();
    const expire = (this.abandonedQueryTtlMs ?? 0) > 0 ? this.abandonedQueryTtlMs! : Infinity;
    const idle = (this.idleQueryTtlMs ?? 0) > 0 ? this.idleQueryTtlMs! : Infinity;
    const instances = this.byHandle.values();
    let remaining = this.byHandle.size;
    const run = () => {
      if (this.closed || this.draining) return;
      const deadline = performance.now() + 4;
      let budget = 32;
      while (remaining > 0) {
        const next = instances.next();
        if (next.done) break;
        remaining--;
        const inst = next.value;
        try {
          const age = now - inst.getLastAccessedAtMs();
          if (age >= expire) {
            this.retireIdleInstance(inst, true);
          } else if (age >= idle) {
            this.retireIdleInstance(inst, false);
          }
        } catch (err) {
          console.warn("Idle query cleanup failed", err);
        }
        if (remaining > 0 && (--budget === 0 || performance.now() >= deadline)) {
          setImmediate(run).unref();
          return;
        }
      }
      this.idleSweepPending = false;
    };
    run();
  }

  private retireIdleInstance(inst: LiveQueryInstance, evict: boolean): boolean {
    if (inst.isInvalidated() || inst.hasActiveConsumers() || this.inflightWakes.has(inst.handle)) {
      return false;
    }
    if (!evict) return !inst.isHibernated() && this.hibernateInstanceInternal(inst);
    // If SQLite is full, keep routing WAL to any handle still on disk.
    this.store.deleteShape(inst.handle);
    this.unregisterInstance(inst);
    inst.invalidate();
    return true;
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
      if (nowMs - inst.getLastAccessedAtMs() >= ttl && this.retireIdleInstance(inst, false)) {
        count++;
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
    for (const inst of this.byHandle.values()) {
      if (nowMs - inst.getLastAccessedAtMs() >= ttl && this.retireIdleInstance(inst, true)) {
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
        if (isStorageWriteError(err)) {
          this.events?.storageError("maintenance");
          // No room to compact. A plain compaction is one store transaction, so the
          // query is as it was. A purge then rewrites the query's log in several
          // commits, and one may have failed part way: rebuild that query.
          if (options?.purgeTombstones) {
            this.isolateQueryError(
              inst,
              err instanceof Error ? err : new Error(String(err))
            );
          }
          // Stop here and try the rest again next time.
          return totalRemoved;
        }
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
    const effectiveSchema = req.defaultSchema ?? this.defaultSchema;
    let queryKey = req.customQueryKey ?? computeLiveQueryKey(req.sql, params, effectiveSchema);
    // Different ordering formats cannot share a replay log. Keep the existing
    // handle for a capable client resuming a positional stream. Do not parse
    // SQL on each poll of an already materialized sort-key query.
    if (req.sortKeys && !req.customQueryKey && /\border\b/i.test(req.sql) &&
        !(req.handle && this.byHandle.get(req.handle)?.queryKey === queryKey)) {
      const orderedKey = queryKey + SORT_KEY_SUFFIX;
      if (this.byQueryKey.has(orderedKey) || parseLiveSelectSync(req.sql, effectiveSchema).stmt.sortClause?.length) {
        queryKey = orderedKey;
      }
    }

    if (req.handle) {
      const existingByHandle = this.byHandle.get(req.handle);
      const endpointMatches =
        existingByHandle !== undefined &&
        Boolean(existingByHandle.getShapeDefinition()) === Boolean(req.shapeConfig);
      if (
        existingByHandle &&
        endpointMatches &&
        !existingByHandle.isInvalidated() &&
        (existingByHandle.queryKey === queryKey ||
          existingByHandle.queryKey ===
            computeLegacyRawLiveQueryKey(req.sql, params, effectiveSchema))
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
        req.principalId,
        req.shapeConfig,
        effectiveSchema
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
      req.principalId,
      req.shapeConfig,
      effectiveSchema
    );
    created.touch();
    this.bindPrincipalToHandle(created.handle, req.principalId);
    this.enforceMaxActiveQueries(created.handle);
    return { instance: created, handleStale: false };
  }

  /**
   * Ensures `inst` is awake (rehydrating its IVM state and replaying any missed WAL
   * if hibernated) and updates its last-accessed timestamp.
   */
  public async wakeIfHibernated(inst: LiveQueryInstance): Promise<void> {
    if (inst.isInvalidated()) return;
    inst.touch();
    if (inst.isHibernated()) {
      await this.wakeHibernatedInstance(inst);
      inst.touch();
    }
    this.enforceMaxActiveQueries(inst.handle);
  }

  // Share only the catalog read. Filters, authorization and admission stay per
  // request. A post-queue check must never join a pre-queue validation read.
  private readRelation(schema: string, table: string, stage: "validate" | "publish") {
    const key = JSON.stringify([stage, schema, table]);
    const pending = this.pendingRelations.get(key);
    if (pending) return pending;
    const read = this.snapshotProvider.getRelationInfo!(schema, table).finally(() => {
      if (this.pendingRelations.get(key) === read) this.pendingRelations.delete(key);
    });
    this.pendingRelations.set(key, read);
    return read;
  }

  /**
   * Resolves or creates a `/v1/shape` subscription directly on the unified `LiveQueryManager`
   * engine by compiling `def` into `SELECT <cols> FROM "schema"."table" [WHERE <where>]`
   * with Electric wire compatibility (`"schema"."table"/"pk"` keys, `replica`, `electric-schema`).
   */
  public async getOrCreateShape(
    def: ShapeDefinition,
    opts?: {
      handle?: string;
      principalId?: string;
      whereFilter?: ShapeWireConfig["whereFilter"];
    }
  ): Promise<SubscribeLiveQueryResult> {
    const shapeKey = computeShapeKey(def);
    const existing = this.byQueryKey.get(shapeKey);
    if (existing && !existing.isInvalidated()) {
      await this.wakeIfHibernated(existing);
      return { instance: existing, handleStale: false };
    }

    let whereFilter = opts?.whereFilter;
    if (def.where && !whereFilter) {
      try {
        whereFilter = compileWhereClause(def.where, def.params);
      } catch (err) {
        if (err instanceof ShapeValidationError) throw err;
        throw new ShapeValidationError(
          "where",
          err instanceof Error ? err.message : String(err)
        );
      }
    }
    await this.ensureRehydrated();
    await ensurePgParserLoaded();
    const epoch = this.resetEpoch;
    let storedDef = def;
    let relation: RelationInfo | null = null;
    if (this.snapshotProvider.getRelationInfo) {
      relation = await this.readRelation(def.schema, def.table, "validate");
      if (!relation) {
        throw new Error(`Relation "${def.schema}"."${def.table}" does not exist`);
      }
      // Postgres refuses to publish these tables, and its refusal would surface later as an
      // error from the publication; say why up front instead (#112).
      const notSyncable = notSyncableMessage(relation);
      if (notSyncable) throw new ShapeValidationError("table", notSyncable);
      if (def.where && whereFilter) {
        const prepared = await prepareShapeWhereFilter(whereFilter, relation, this.snapshotProvider);
        whereFilter = prepared.filter;
        if (whereFilter.subqueries.length > 0) {
          // The subqueries are evaluated by the circuit, not by Postgres (issue 162).
          const problems = await findShapeSubqueryProblems(
            whereFilter.ast,
            relation,
            def.schema,
            this.snapshotProvider.getRelationInfo.bind(this.snapshotProvider)
          );
          if (problems.length > 0) throw new ShapeValidationError("where", problems);
        }
        if (Object.keys(prepared.constants).length > 0) {
          storedDef = { ...def, whereConstants: prepared.constants };
        }
      }
    }
    if (whereFilter?.subqueries.length) whereFilter = undefined;

    const { sql, params } = compileShapeDefinitionToSql(storedDef);
    const shapeConfig: ShapeWireConfig = {
      schema: storedDef.schema,
      table: storedDef.table,
      replica: storedDef.replica,
      projectedColumns: storedDef.columns,
      whereFilter,
      definition: storedDef,
    };
    // Canonicalization and subquery checks can await further catalog reads.
    // Only plain shapes that needed no such work use the one-shot handoff.
    if (relation && (!def.where || whereFilter) && !storedDef.whereConstants) {
      this.validatedRelations.set(shapeConfig, { epoch, relation });
    }
    try {
      return await this.getOrCreateQuery({
        sql,
        params,
        handle: opts?.handle,
        principalId: opts?.principalId,
        defaultSchema: storedDef.schema,
        shapeConfig,
        customQueryKey: shapeKey,
      });
    } catch (err) {
      if (
        !(err instanceof ShapeValidationError) &&
        err instanceof Error &&
        // "Come back later" refusals (503) are never a problem with the request (#163).
        (err as { statusCode?: number }).statusCode !== 503 &&
        /column|unknown|correlated|subquery|does not exist/i.test(err.message) &&
        !/relation .* does not exist/i.test(err.message)
      ) {
        throw new ShapeValidationError("where", err.message);
      }
      throw err;
    }
  }

  /**
   * Executes a structured subset snapshot (`GET subset__*` / `POST /v1/shape`) for a
   * shape instance backed by `LiveQueryManager`.
   */
  public async querySubsetSnapshot(
    instance: LiveQueryInstance,
    def: ShapeDefinition,
    rawSubset: import("../types.ts").SubsetParams
  ): Promise<{
    result: import("../types.ts").SubsetSnapshotResult;
    subset: import("../types.ts").SubsetParams;
  }> {
    const subset = normalizeAndValidateSubset(rawSubset);
    const relation = instance.getPrimaryRelation();
    if (this.snapshotProvider.querySubsetSnapshot) {
      const result = await this.snapshotProvider.querySubsetSnapshot(
        def,
        subset,
        relation
      );
      return { result, subset };
    }
    const resolvedRelation: RelationInfo = relation ?? {
      oid: 0,
      schema: def.schema,
      table: def.table,
      replicaIdentity: "d",
      columns: [],
    };
    const allRows = [...this.store.getAllRowStates(instance.handle).values()];
    const filtered = evaluateSubsetInMemory(allRows, resolvedRelation, subset);
    return {
      subset,
      result: {
        relation: resolvedRelation,
        lsn: instance.getGlobalLastSeenLsn(),
        pgSnapshot: instance.getCurrentPgSnapshot() ?? {
          xmin: 0n,
          xmax: 0n,
          xipList: [],
        },
        rows: filtered,
      },
    };
  }

  public deleteShape(opts: {
    handle?: string;
    definition?: ShapeDefinition;
  }): boolean {
    if (opts.handle) {
      const inst = this.byHandle.get(opts.handle);
      if (inst && inst.getShapeDefinition() !== undefined) {
        this.hardEvictInstance(inst);
        return true;
      }
    }
    if (opts.definition) {
      const key = computeShapeKey(opts.definition);
      const inst = this.byQueryKey.get(key);
      if (inst && inst.getShapeDefinition() !== undefined) {
        this.hardEvictInstance(inst);
        return true;
      }
    }
    return false;
  }

  public async deleteQuery(handle: string): Promise<boolean> {
    const inst = this.byHandle.get(handle);
    if (!inst || inst.getShapeDefinition() !== undefined) return false;
    this.hardEvictInstance(inst);
    return true;
  }

  /**
   * Applies an atomic committed WAL transaction across only the `LiveQueryInstance`s
   * matching `O(1)` equality partition buckets, `O(1)` reverse shared-join key subscribers,
   * or unpartitioned fallbacks — coercing each WAL row at most **once** per transaction
   * and isolating per-query errors.
   */
  public applyTransaction(rawTx: CommittedTransaction): void {
    // Expand child partition DML to subscribed parent partitioned tables so both
    // `/v1/shape` and `/v1/query` receive writes from partitioned tables seamlessly.
    let expandedChanges: WalChange[] | null = null;
    for (let i = 0; i < rawTx.changes.length; i++) {
      const change = rawTx.changes[i]!;
      if (change.kind === "truncate") {
        const expandedKeys = this.partitions.expandTruncatedTables(
          change.relations.map((r) => `${r.schema}.${r.table}`)
        );
        if (expandedKeys.size > change.relations.length) {
          const existingKeys = new Set(
            change.relations.map((r) => `${r.schema}.${r.table}`)
          );
          const extraRels = [...change.relations];
          for (const key of expandedKeys) {
            if (existingKeys.has(key)) continue;
            const known = this.knownRelationsByName.get(key);
            if (known) {
              extraRels.push(known);
            } else {
              const dot = key.indexOf(".");
              const schema = dot >= 0 ? key.slice(0, dot) : this.defaultSchema;
              const table = dot >= 0 ? key.slice(dot + 1) : key;
              extraRels.push({
                oid: 0,
                schema,
                table,
                replicaIdentity: "d",
                columns: [],
              });
            }
          }
          if (!expandedChanges) {
            expandedChanges = rawTx.changes.slice(0, i);
          }
          expandedChanges.push({ ...change, relations: extraRels });
        } else if (expandedChanges) {
          expandedChanges.push(change);
        }
        continue;
      }
      const extras = this.partitions.expandDmlChange(change);
      if (extras.length > 1) {
        if (!expandedChanges) {
          expandedChanges = rawTx.changes.slice(0, i);
        }
        for (const e of extras) expandedChanges.push(e);
      } else if (expandedChanges) {
        expandedChanges.push(change);
      }
    }
    const tx: CommittedTransaction = expandedChanges
      ? { ...rawTx, changes: expandedChanges }
      : rawTx;

    // Kept to put back if the store transaction rolls back: Postgres then sends this
    // commit again, and nothing may claim it was seen or applied before that.
    const prevGlobalLastSeenLsn = this.globalLastSeenLsn;
    if (tx.lsn > this.globalLastSeenLsn) {
      this.globalLastSeenLsn = tx.lsn;
    }

    const coercedCache = new WeakMap<WalChange, PreCoercedChangeCache>();
    const affected = new Set<LiveQueryInstance>();
    /** Each query this commit reached, with its in-memory state from before. */
    const appliedInstances = new Map<LiveQueryInstance, LiveQueryRollbackPoint>();
    // Snapshots in flight get this commit only once it is stored: one that rolls back
    // is sent again, and buffering it twice would replay it twice (#130).
    const matchingWalBuffers = new Set<BoundedSnapshotWalBuffer>();
    const prevSharedEntryLsns = new Map<{ lastAppliedLsn: bigint }, bigint>();
    const affectedInFlightPhase2 = new Set<{
      inst: LiveQueryInstance;
      error: Error | null;
    }>();
    const failing: Array<{ inst: LiveQueryInstance; err: Error }> = [];
    /** Shared joins this commit wrote to, to rebuild if their state cannot roll back. */
    let sharedEntriesWritten: readonly SharedRightJoinEntry[] = [];
    /**
     * Shared joins whose rows this commit could not be evaluated for (a division by zero in
     * a pushed-down condition, a value the evaluator cannot read). Their queries are dropped
     * (409 for their followers) and the commit is applied for everyone else (#321).
     */
    const failedSharedEntries = new Map<SharedRightJoinEntry, Error>();
    let failedSharedHandles: Set<string> | undefined;
    /** Every shared join this commit reached, failed or not. */
    const sharedEntriesReached: SharedRightJoinEntry[] = [];

    const truncatedInstances: LiveQueryInstance[] = [];
    const runBody = () => {
      this.ivmStore.runInLazyBatch(() => {
      if (this.inFlightWalBuffersByTable.size > 0 && tx.changes.length > 0) {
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
              getOrCreateCoercedCacheEntry(coercedCache, change);
              for (const e of entries) touchedSharedEntries.add(e);
            }
          }
        }
      }

      for (const entry of touchedSharedEntries) {
        if (!this.shouldApplyTxToSharedEntry(tx, entry)) continue;
        sharedEntriesReached.push(entry);
        let deltaB: Map<string, DeltaBucket<string, [string, TupleValues]>>;
        try {
          deltaB = this.buildSharedJoinDeltaForTx(entry, tx, coercedCache);
        } catch (err) {
          if (isStorageWriteError(err)) throw err;
          // The row gate or the join key of this shared table failed on a row of this
          // commit. That is the fault of the queries reading it, not of the commit: an
          // error leaving here would end the replication stream, Postgres would send the
          // same commit again, and no table would advance again (#321).
          const error = err instanceof Error ? err : new Error(String(err));
          failedSharedEntries.set(entry, error);
          failedSharedHandles ??= new Set();
          for (const qh of entry.refHandles) {
            failedSharedHandles.add(qh);
            const inFlightState = this.inFlightPhase2ByHandle.get(qh);
            if (inFlightState && inFlightState.error === null) {
              inFlightState.error = error;
            }
          }
          continue;
        }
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
      // Keep ordered slices only for exact single-table routes. If a commit needs
      // a broadcast or fans out too widely, discard ALL slices and use the original tx.
      let slices = tx.changes.length > 1
        ? new Map<LiveQueryInstance, WalChange[]>()
        : undefined;
      let remaining = 65_536;
      const route = (inst: LiveQueryInstance, change: WalChange) => {
        affected.add(inst);
        if (!slices || inst.getExecutionMode() !== "stateless" || inst.isHibernated()) return;
        const changes = slices.get(inst);
        // An update can move a row between two values of the same query.
        if (changes?.at(-1) === change) return;
        if (--remaining < 0) {
          slices = undefined;
          return;
        }
        if (changes) changes.push(change);
        else slices.set(inst, [change]);
      };
      for (const change of tx.changes) {
        if (change.kind === "truncate") {
          slices = undefined;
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
        if (router.cleanHibernated.size > 0) {
          for (const inst of router.cleanHibernated) {
            if (inst.isHibernated() && !inst.isDirtyWhileHibernated()) {
              affected.add(inst);
            }
          }
          router.cleanHibernated.clear();
        }
        if (router.unpartitioned.size === 0 && router.equalityIndex.size === 0) {
          continue;
        }

        getOrCreateCoercedCacheEntry(coercedCache, change);

        for (const inst of router.unpartitioned) {
          affected.add(inst);
        }

        if (router.equalityIndex.size > 0) {
          if (change.kind !== "insert" && !change.oldRow) {
            slices = undefined;
          } else if (slices && change.kind === "update" && change.unchangedToastColumns.size) {
            // An omitted payload does not obscure either tenant. Fall back
            // only when a routing column itself is missing from the update.
            for (const column of change.unchangedToastColumns) {
              if (router.equalityIndex.has(column)) {
                slices = undefined;
                break;
              }
            }
          }
          this.collectPartitionedCandidates(router, change, route);
        }
      }

      // 3. Execute ONLY the `affected` query circuits while `(sharedHandle, 0)` still holds `B_old`,
      //    then commit `externalSharedDeltas` ONCE after them.
      // Only an error that fails the whole commit gets out of this loop (a storage error).
      // Nothing more is written then: SQLite may already have rolled the transaction back,
      // and a write now would run, and stay, outside it (#130).
      {
        const sharedDeltasArg =
          externalSharedDeltas.size > 0 ? externalSharedDeltas : undefined;
        for (const inst of affected) {
          if (inst.isInvalidated()) continue;
          // Its shared join failed above: it is dropped below, with the join's partly
          // written state, so it must not read that state now.
          if (failedSharedHandles?.has(inst.handle)) continue;
          const changes = slices?.get(inst);
          const routedTx = changes ? { ...tx, changes } : tx;
          if (inst.shouldInvalidateOnTruncate(routedTx)) {
            truncatedInstances.push(inst);
            this.hardEvictInstance(inst);
            continue;
          }
          if (!appliedInstances.has(inst)) {
            appliedInstances.set(inst, inst.captureRollbackPoint());
          }
          try {
            inst.applyTransaction(routedTx, coercedCache, sharedDeltasArg);
          } catch (err) {
            if (isStorageWriteError(err)) throw err;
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
      }
      {
        // Entries came from a Set. Only a failed filter needs a shorter list.
        sharedEntriesWritten = failedSharedEntries.size === 0
          ? sharedEntriesReached
          : sharedEntriesReached.filter(entry => !failedSharedEntries.has(entry));
        for (const [sharedHandle, deltaB] of externalSharedDeltas) {
          this.ivmStore.commitSharedDeltaMap(sharedHandle, deltaB);
        }
        if (tx.lsn > 0n) {
          for (const entry of sharedEntriesWritten) {
            if (tx.lsn > entry.lastAppliedLsn) {
              if (!prevSharedEntryLsns.has(entry)) {
                prevSharedEntryLsns.set(entry, entry.lastAppliedLsn);
              }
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
      for (const [entry, err] of failedSharedEntries) {
        this.dropFailedSharedJoin(entry, err);
      }

      if (tx.lsn > 0n) {
        const commit: AppliedCommit | undefined =
          tx.commitRecordLsn !== undefined && tx.commitRecordLsn > 0n
            ? {
                lsn: tx.lsn,
                commitRecordLsn: tx.commitRecordLsn,
                xid: tx.xid,
                commitTimestampUs: tx.commitTimestampUs,
              }
            : undefined;
        this.store.setLastAppliedLsn(tx.lsn, commit);
      }
    };

    try {
      // WAL evaluation runs outside a guarded slice; apply this manager's value caps.
      withAmbientLiveEvalLimits(this.evalLimits, () => {
        if (this.store.transaction) {
          this.store.transaction(runBody);
        } else {
          runBody();
        }
      });
    } catch (err) {
      // Restore in-memory shared-join replay fences so a rolled-back transaction is
      // never skipped when Postgres resends it after recovery.
      for (const [entry, prevLsn] of prevSharedEntryLsns) {
        entry.lastAppliedLsn = prevLsn;
      }
      this.globalLastSeenLsn = prevGlobalLastSeenLsn;
      // Clean up shapes that were already evicted in memory for TRUNCATE so a
      // rolled-back SQLite transaction cannot rehydrate them as live on restart.
      for (const inst of truncatedInstances) {
        try {
          this.store.deleteShape(inst.handle);
        } catch {
          // Best-effort cleanup
        }
      }
      // The store failing to write (volume full, I/O error) is not the queries' fault,
      // and SQLite rolled back the whole transaction. Fail the WAL commit instead:
      // nothing of it is stored, the LSN is not acknowledged, and Postgres resends it (#130).
      if (isStorageWriteError(err) && !this.ivmRollsBackWithStore) {
        // The operator state is in its own database, which committed on its own: the
        // queries this commit reached would count it again when it is resent. Rebuild
        // them, and the shared joins it wrote to, from a fresh snapshot instead.
        const error = err instanceof Error ? err : new Error(String(err));
        const toDrop = new Set<LiveQueryInstance>(affected);
        for (const entry of sharedEntriesWritten) {
          for (const qh of entry.refHandles) {
            const sub = this.byHandle.get(qh);
            if (sub) toDrop.add(sub);
          }
        }
        for (const inst of toDrop) {
          if (!inst.isInvalidated()) this.isolateQueryError(inst, error);
        }
        for (const state of affectedInFlightPhase2) {
          if (state.error === null) state.error = error;
        }
        throw err;
      }
      if (isStorageWriteError(err)) {
        // SQLite put back the rows and operator state; put back what it does not hold.
        for (const [inst, point] of appliedInstances) {
          if (inst.isInvalidated()) continue;
          try {
            inst.discardRolledBackApply(point);
          } catch (resyncErr) {
            this.isolateQueryError(
              inst,
              resyncErr instanceof Error ? resyncErr : new Error(String(resyncErr))
            );
          }
        }
        // A query whose snapshot is still loading took this commit's shared-join changes
        // in memory. Fail that snapshot (503, the client retries) rather than keep them.
        const storageErr = err instanceof Error ? err : new Error(String(err));
        for (const state of affectedInFlightPhase2) {
          if (state.error === null) state.error = storageErr;
        }
        throw err;
      }
      const error = err instanceof Error ? err : new Error(String(err));
      // If the outer SQLite transaction rolled back, invalidate all affected shapes so
      // in-memory state never diverges from SQLite.
      for (const inst of affected) {
        if (!inst.isInvalidated()) {
          this.isolateQueryError(inst, error);
        }
      }
      // The same for the shared joins this commit reached. Postgres sends the commit again;
      // if a shared join is what failed and it were kept, the commit would fail the same
      // way every time and no table would advance (#321).
      for (const entry of sharedEntriesReached) {
        try {
          this.dropFailedSharedJoin(entry, failedSharedEntries.get(entry) ?? error);
        } catch {
          // Its queries are dropped on the next attempt.
        }
      }
      throw err;
    }

    for (const buf of matchingWalBuffers) {
      buf.push(tx, coercedCache);
    }
  }

  // ---------------------------------------------------------------------------
  // WAL intake: deciding, while a transaction is still arriving, which of its
  // changes any query will need, so that the rest is never held (#98).
  // ---------------------------------------------------------------------------

  /** A transaction starts to arrive. Forgets the previous one if it never committed. */
  public beginTransactionIntake(): void {
    this.intake = {
      overflowed: false,
      wantedTables: new Set(),
      droppedTables: new Set(),
      droppedWithoutRoot: new Set(),
      unreadableTables: new Set(),
      tableWideTables: new Set(),
      partitionedQueries: new Set(),
      newcomers: new Set(),
    };
  }

  /** The stream ended before the transaction's commit: Postgres sends it again. */
  public abandonTransactionIntake(): void {
    this.intake = null;
  }

  /**
   * False when no query, shared join or snapshot in flight reads this table (or,
   * for a partition, its partitioned parent): its changes need not even be decoded.
   */
  public wantsRelation(rel: { schema: string; table: string }): boolean {
    const tKey = `${rel.schema}.${rel.table}`;
    if (this.isTableRead(tKey)) return true;
    const rootKey = this.partitions.getRootForPartition(tKey);
    if (rootKey !== undefined && this.isTableRead(rootKey)) return true;
    this.noteDropped(tKey, rootKey);
    return false;
  }

  private isTableRead(tKey: string): boolean {
    return (
      this.tableRouters.has(tKey) ||
      this.sharedJoinsByTable.has(tKey) ||
      this.inFlightWalBuffersByTable.has(tKey)
    );
  }

  private noteDropped(tKey: string, rootKey: string | undefined): void {
    const intake = this.intake;
    if (!intake) return;
    intake.droppedTables.add(tKey);
    if (rootKey !== undefined) intake.droppedTables.add(rootKey);
    else intake.droppedWithoutRoot.add(tKey);
  }

  /**
   * False only when `applyTransaction` would route this change to nothing. Mirrors
   * its passes: a change to a partition also counts for the partitioned parent;
   * snapshots in flight and shared joins take every change on their table; so do
   * queries that are not partitioned on it and hibernated queries not yet marked
   * dirty; partitioned queries take what the equality index gives them
   * (`collectPartitionedCandidates`).
   *
   * While a transaction is being received this also notes who wanted its changes,
   * for `commitTransactionIntake`.
   */
  public wantsChange(change: WalChange): boolean {
    if (change.kind === "truncate") {
      return true;
    }
    const intake = this.intake;
    const rel = change.relation;
    const tKey = `${rel.schema}.${rel.table}`;
    let wanted = this.isChangeRoutedOn(tKey, change, intake);
    const rootKey = this.partitions.getRootForPartition(tKey);
    if (rootKey !== undefined) {
      const expanded = this.partitions.expandDmlChange(change);
      for (let i = 1; i < expanded.length; i++) {
        if (this.isChangeRoutedOn(rootKey, expanded[i]!, intake)) wanted = true;
      }
    }
    if (intake) {
      if (wanted && !intake.overflowed) {
        intake.wantedTables.add(tKey);
        if (rootKey !== undefined) intake.wantedTables.add(rootKey);
      } else {
        // Once nothing is kept any more, a wanted change is let go like any other.
        this.noteDropped(tKey, rootKey);
      }
    }
    return wanted;
  }

  private isChangeRoutedOn(
    tKey: string,
    change: Exclude<WalChange, { kind: "truncate" }>,
    intake: LiveTxIntakeState | null
  ): boolean {
    let tableWide =
      this.inFlightWalBuffersByTable.has(tKey) ||
      this.sharedJoinsByTable.has(tKey);
    let partitioned = false;
    const router = this.tableRouters.get(tKey);
    if (router) {
      if (router.unpartitioned.size > 0 || router.cleanHibernated.size > 0) {
        tableWide = true;
      }
      // With something table-wide the answer is known, but who else wanted the
      // change still matters if the transaction turns out too large to keep.
      if (router.equalityIndex.size > 0 && (intake !== null || !tableWide)) {
        this.collectPartitionedCandidates(router, change, (inst) => {
          partitioned = true;
          intake?.partitionedQueries.add(inst);
        });
      }
    }
    if (tableWide) intake?.tableWideTables.add(tKey);
    return tableWide || partitioned;
  }

  /**
   * The intake stops keeping this transaction's changes (more were wanted than fit
   * in memory). From here on a snapshot that starts to listen on one of the tables
   * involved fails like one on a table whose changes were let go, and the commit
   * gives up everything that wanted a change (`commitTransactionIntake`).
   */
  public noteIntakeOverflow(): void {
    const intake = this.intake;
    if (!intake || intake.overflowed) return;
    intake.overflowed = true;
    for (const tKey of intake.wantedTables) intake.droppedTables.add(tKey);
  }

  /**
   * A change to this table arrived with a value too large to decode (#308), so
   * it could not be routed and is gone. Everything that reads the table, or the
   * partitioned parent it belongs to, is given up at the commit, whatever its
   * filter: the row may have been one of theirs. Until then a snapshot that
   * starts to listen on the table is refused like on any table with a change
   * that was let go.
   */
  public noteUnreadableChange(rel: { schema: string; table: string }): void {
    const intake = this.intake;
    if (!intake) return;
    const tKey = `${rel.schema}.${rel.table}`;
    const rootKey = this.partitions.getRootForPartition(tKey);
    intake.unreadableTables.add(tKey);
    if (rootKey !== undefined) intake.unreadableTables.add(rootKey);
    this.noteDropped(tKey, rootKey);
  }

  /**
   * Applies the transaction that arrived through the intake. `tx.changes` holds
   * the changes that were kept, in WAL order.
   *
   * When more was wanted than fits in memory (`noteIntakeOverflow`), only the
   * TRUNCATEs were kept. A query is maintained from the complete change set of
   * each transaction, so one that wanted a change of this transaction cannot go
   * on: it is dropped (`409 must-refetch`; the client's new copy comes from
   * Postgres and contains the transaction), a hibernated one is marked to be
   * rebuilt when it wakes, and snapshots in flight on those tables fail with 503
   * and are retried. Queries that wanted none of it stay as they are, and the
   * process never holds more than the budget. Returns how many queries were
   * dropped.
   */
  public commitTransactionIntake(tx: CommittedTransaction): number {
    const intake = this.intake;
    let dropped = 0;
    try {
      if (intake) {
        // A partition whose parent became known only after one of its changes was
        // let go: the parent's readers were not asked about that change.
        const lateRoots = new Set<string>();
        for (const tKey of intake.droppedWithoutRoot) {
          const rootKey = this.partitions.getRootForPartition(tKey);
          if (rootKey !== undefined && this.isTableRead(rootKey)) {
            lateRoots.add(rootKey);
          }
        }
        // Tables with a change nobody could be asked about.
        const wholeTables = new Set<string>(lateRoots);
        for (const tKey of intake.unreadableTables) wholeTables.add(tKey);
        if (intake.overflowed || wholeTables.size > 0) {
          // Before the commit is applied and outside its store transaction: each
          // query is deleted for good on its own, so a commit that then fails to
          // store (and is sent again) cannot bring one back with rows it missed.
          dropped = this.giveUpTransactionReaders(tx, intake, wholeTables);
        }
      }
      this.applyTransaction(tx);
    } finally {
      // Only now: until the commit is stored, a snapshot that starts to listen on
      // a table with changes that were let go must still be refused.
      this.intake = null;
    }
    return dropped;
  }

  private giveUpTransactionReaders(
    tx: CommittedTransaction,
    intake: LiveTxIntakeState,
    wholeTables: ReadonlySet<string>
  ): number {
    let dropped = 0;
    const reason = new Error(
      intake.overflowed
        ? `Transaction ${tx.xid} changed more rows that this query reads than fit in memory (SLIPSTREAM_MAX_TX_MEMORY_MB)`
        : `Transaction ${tx.xid} changed a row of a table this query reads that could not be read`
    );
    const giveUp = (inst: LiveQueryInstance) => {
      if (inst.isInvalidated() || this.byHandle.get(inst.handle) !== inst) return;
      if (inst.isHibernated()) {
        // Nothing of it is in memory: its rows are read again when it wakes.
        inst.markDirtyWhileHibernated();
        this.removeFromCleanHibernated(inst);
        return;
      }
      this.isolateQueryError(inst, reason);
      dropped++;
    };
    const tables = new Set<string>(wholeTables);
    if (intake.overflowed) {
      for (const tKey of intake.tableWideTables) tables.add(tKey);
    }
    for (const tKey of tables) {
      for (const buf of [...(this.inFlightWalBuffersByTable.get(tKey) ?? [])]) {
        buf.triggerOverflow(
          `A transaction on "${tKey}" was too large to keep for a snapshot in flight; retry`
        );
      }
      for (const entry of [...(this.sharedJoinsByTable.get(tKey) ?? [])]) {
        this.dropSharedJoinEntry(entry, giveUp);
      }
      const router = this.tableRouters.get(tKey);
      if (!router) continue;
      for (const inst of [...router.all]) {
        // A query partitioned on this table depends only on its own partition,
        // provided it saw every change of the transaction go by.
        if (
          !wholeTables.has(tKey) &&
          !inst.isHibernated() &&
          this.instanceTableEqBinding.get(inst.handle)?.has(tKey) &&
          !intake.partitionedQueries.has(inst) &&
          !intake.newcomers.has(inst)
        ) {
          continue;
        }
        giveUp(inst);
      }
    }
    if (intake.overflowed) {
      for (const inst of intake.partitionedQueries) giveUp(inst);
    }
    return dropped;
  }

  /**
   * Removes a shared right-hand join table whose rows can no longer be trusted,
   * together with the queries that read it. Queries still loading against it fail
   * and are created again.
   */
  private dropSharedJoinEntry(
    entry: SharedRightJoinEntry,
    giveUp: (inst: LiveQueryInstance) => void
  ): void {
    for (const qh of [...entry.refHandles]) {
      const inFlight = this.inFlightPhase2ByHandle.get(qh);
      if (inFlight && inFlight.error === null) {
        inFlight.error = new LiveQuerySnapshotSupersededError();
      }
      const inst = this.byHandle.get(qh);
      if (inst) giveUp(inst);
      this.instanceSharedHandles.get(qh)?.delete(entry.sharedHandle);
    }
    entry.refHandles.clear();
    if (this.activeSharedJoins.get(entry.sharedHandle) === entry) {
      this.activeSharedJoins.delete(entry.sharedHandle);
      this.ivmStore.clearSharedIndex(entry.sharedHandle);
    }
    const byTable = this.sharedJoinsByTable.get(entry.tableKey);
    if (byTable) {
      byTable.delete(entry);
      if (byTable.size === 0) {
        this.sharedJoinsByTable.delete(entry.tableKey);
      }
    }
  }

  private collectPartitionedCandidates(
    router: LiveTableRouter,
    change: Exclude<WalChange, { kind: "truncate" }>,
    route: (inst: LiveQueryInstance, change: WalChange) => void
  ): void {
    const next = change.kind === "delete" ? null : change.newRow;
    const prev = change.kind === "insert" ? null : change.oldRow ?? change.keyRow;

    // Only routing columns decide which queries receive a row. In particular,
    // avoid parsing JSON and arrays for writes to unsubscribed tenants.
    for (const { name: col, typeName, dimensions } of change.relation.columns) {
      const buckets = router.equalityIndex.get(col);
      if (!buckets) continue;
      // Coercion turns absent keys into null, so test the raw key here.
      if (change.kind !== "insert" && (change.oldRow
        ? change.kind === "update" && change.unchangedToastColumns.has(col)
        : (change.keyRow ? getOwn(change.keyRow, col) : undefined) === undefined)) {
        for (const bucket of buckets.values()) {
          for (const inst of bucket) route(inst, change);
        }
        continue;
      }
      const after = next && coerceTypedValue(getOwn(next, col), typeName, dimensions);
      const before = prev && coerceTypedValue(getOwn(prev, col), typeName, dimensions);
      const to = after == null ? undefined : buckets.get(canonicalValueKey(after));
      const from = before == null || before === after ? undefined : buckets.get(canonicalValueKey(before));
      if (to) for (const inst of to) route(inst, change);
      if (from && from !== to) for (const inst of from) route(inst, change);
    }
  }

  /**
   * Invalidates live queries referencing tables removed from the publication
   * (invoked by `PublicationManager` via `onRemoveShapesForRelations`).
   */
  public invalidateQueriesForRelations(
    relations: Iterable<{ oid?: number; schema: string; table: string }>
  ): void {
    this.pendingRelations.clear();
    const keysToInvalidate = new Set<string>();
    for (const rel of relations) {
      keysToInvalidate.add(`${rel.schema}.${rel.table}`);
      const { detachedRoots } = this.partitions.evictRelation(rel);
      for (const rootKey of detachedRoots) {
        keysToInvalidate.add(rootKey);
      }
    }
    for (const tKey of keysToInvalidate) {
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
  public resetAllShapes(newBaselineLsn?: bigint): number {
    this.resetEpoch++;
    this.pendingRelations.clear();
    if (newBaselineLsn !== undefined && newBaselineLsn > this.globalLastSeenLsn) {
      this.globalLastSeenLsn = newBaselineLsn;
    }
    const activeShapes = [...this.byHandle.values()].filter(
      (inst) => !inst.isInvalidated() && inst.getShapeDefinition() !== undefined
    );
    for (const inst of activeShapes) {
      this.hardEvictInstance(inst);
    }
    for (const state of this.inFlightPhase2ByHandle.values()) {
      state.error = new LiveQuerySnapshotSupersededError();
    }
    this.inFlightPhase2ByHandle.clear();
    return activeShapes.length;
  }

  public resetAllQueries(newBaselineLsn?: bigint): number {
    this.resetEpoch++;
    this.pendingRelations.clear();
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
   * The relations the live queries being served were built on, for `SchemaWatcher` to
   * compare with the catalog now. Queries still taking their snapshot are left out.
   */
  public relationsInUse(): RelationInfo[] {
    const out: RelationInfo[] = [];
    for (const inst of this.byHandle.values()) {
      if (inst.isInvalidated() || !inst.isInitialized()) continue;
      for (const rel of inst.getTableRelations()) out.push(rel);
    }
    return out;
  }

  /**
   * Partitions that joined a partitioned table empty since the live queries on it were
   * built (`SchemaWatcher`): nothing was missed, so they become part of the relation those
   * queries were built on, in memory and in the store, and a restart does not take their
   * replicated rows for rows that were never replicated.
   */
  public adoptEmptyPartitions(
    relation: RelationInfo,
    added: Array<{ oid: number; schema: string; table: string }>
  ): void {
    const users = [...this.byHandle.values()].filter(
      (inst) => !inst.isInvalidated() && inst.getTableRelations().includes(relation)
    );
    if (users.length === 0) return;
    const children = [...(relation.children ?? [])];
    for (const p of added) {
      if (!children.some((c) => c.oid === p.oid)) {
        children.push({ oid: p.oid, schema: p.schema, table: p.table });
      }
    }
    // The object every fence on it holds (and maybe shapes too), so it is changed in place.
    relation.children = children;
    for (const inst of users) {
      try {
        inst.saveAdoptedPartitions(relation);
      } catch {
        // Not saved: the next start may drop this query (409) for nothing, never keep bad rows.
      }
    }
  }

  /**
   * `relations` (objects the live queries' fences hold) were changed in place by
   * `SchemaWatcher`: save them with every query built on them, for the next start to
   * compare. Shared joins too: a later query on one takes its relation from there. Returns
   * false on a storage failure, for the watcher to try again.
   */
  public saveRelations(relations: Iterable<RelationInfo>): boolean {
    const changed = new Set(relations);
    const save = () => {
      for (const inst of this.byHandle.values()) {
        if (inst.isInvalidated()) continue;
        for (const rel of new Set(inst.getTableRelations())) {
          if (changed.has(rel)) inst.saveRelation(rel);
        }
      }
      for (const { relation, sharedHandle } of this.activeSharedJoins.values()) {
        const saved = changed.has(relation) && this.ivmStore.getQueryState(sharedHandle);
        if (!saved) continue;
        this.ivmStore.saveQueryState({
          ...saved,
          fences: saved.fences.map((f) => ({ ...f, relation })),
        });
      }
    };
    try {
      const saveAll = () => this.ivmStore.runInTransaction(save);
      if (this.store.transaction) this.store.transaction(saveAll);
      else saveAll();
      return true;
    } catch {
      return false; // Replication reports storage failures.
    }
  }

  /**
   * Invalidates the live queries built on one of `relations` (the objects `relationsInUse`
   * gave out, compared by identity) because the table no longer looks like that
   * (`SchemaWatcher`). Queries on the same table built after the change hold another
   * relation, already in its new form, and are kept.
   */
  public invalidateQueriesBuiltOn(relations: Iterable<RelationInfo>): void {
    const stale = new Set(relations);
    if (stale.size === 0) return;
    this.pendingRelations.clear();
    for (const inst of [...this.byHandle.values()]) {
      if (inst.isInvalidated()) continue;
      const rel = inst.getTableRelations().find((r) => stale.has(r));
      if (!rel) continue;
      this.isolateQueryError(
        inst,
        new Error(`Schema changed on referenced table "${rel.schema}.${rel.table}"`)
      );
    }
    // Forget the old form, or replacements would be built on it and dropped again on every
    // check until the next write to the table describes it anew. A query that stays holds
    // the current form: keep that one, which a replay after a crash needs as the table's
    // form from before it (`ReplayRelationGuard`).
    const current = new Map(this.relationsInUse().map((r) => [r.oid, r]));
    for (const { oid, schema, table } of stale) {
      const name = `${schema}.${table}`;
      // The name may belong to another table by now.
      if (this.knownRelationsByName.get(name)?.oid === oid) this.knownRelationsByName.delete(name);
      this.knownRelations.delete(oid);
      const keep = current.get(oid);
      if (keep) {
        this.knownRelations.set(oid, keep);
        this.knownRelationsByName.set(`${keep.schema}.${keep.table}`, keep);
      }
    }
  }

  /**
   * Invalidates live queries referencing a table whose schema changed (`ALTER TABLE`).
   */
  public handleSchemaChange(evt: SchemaChangeEvent): void {
    this.pendingRelations.clear();
    const keys = new Set<string>([
      `${evt.current.schema}.${evt.current.table}`,
    ]);
    if (evt.previous) {
      keys.add(`${evt.previous.schema}.${evt.previous.table}`);
    }
    for (const key of [...keys]) {
      const root = this.partitions.getRootForPartition(key);
      if (root) keys.add(root);
    }
    for (const tKey of keys) {
      const router = this.tableRouters.get(tKey);
      if (!router) continue;
      for (const inst of [...router.all]) {
        this.isolateQueryError(
          inst,
          new Error(`Schema changed on referenced table "${tKey}"`)
        );
      }
    }
  }

  public async handleObservedRelation(rel: RelationInfo): Promise<void> {
    const shouldInspect =
      !this.partitions.hasInspectedOid(rel.oid) ||
      this.partitions.isTrackedHierarchyOid(rel.oid);
    this.recordKnownRelation(rel);
    if (!shouldInspect) return;
    if (
      this.partitions.hasAnyPartitions() &&
      this.snapshotProvider.getRelationInfoByOid
    ) {
      try {
        const fullRel = await this.snapshotProvider.getRelationInfoByOid(
          rel.oid
        );
        if (fullRel) {
          const walRel = this.assembler?.getRelation(rel.oid) ?? rel;
          const merged: RelationInfo = {
            ...walRel,
            relkind: fullRel.relkind,
            parent: fullRel.parent,
            children: fullRel.children,
          };
          const { detachedRoots } = this.partitions.registerRelation(merged);
          this.knownRelations.set(merged.oid, merged);
          this.knownRelationsByName.set(`${merged.schema}.${merged.table}`, merged);
          this.assembler?.seedRelation(merged);
          for (const rootKey of detachedRoots) {
            const dot = rootKey.indexOf(".");
            const schema = dot >= 0 ? rootKey.slice(0, dot) : this.defaultSchema;
            const table = dot >= 0 ? rootKey.slice(dot + 1) : rootKey;
            this.invalidateQueriesForRelations([{ schema, table }]);
          }
        } else if (this.partitions.isTrackedHierarchyOid(rel.oid)) {
          const { detachedRoots } = this.partitions.evictRelation({
            oid: rel.oid,
            schema: rel.schema,
            table: rel.table,
          });
          for (const rootKey of detachedRoots) {
            const dot = rootKey.indexOf(".");
            const schema = dot >= 0 ? rootKey.slice(0, dot) : this.defaultSchema;
            const table = dot >= 0 ? rootKey.slice(dot + 1) : rootKey;
            this.invalidateQueriesForRelations([{ schema, table }]);
          }
        }
      } catch {
        // Ignore transient catalog lookup errors during WAL ingestion
      }
    }
  }

  public getKnownRelations(): RelationInfo[] {
    return [...this.knownRelations.values()];
  }

  /**
   * Null when live readers should answer now. While the replication stream has a
   * backlog, a promise to wait for first, so that waiting clients are answered once per
   * window instead of once per transaction (see `BacklogPacer`).
   */
  public holdForBacklog(): Promise<void> | null {
    return this.assembler?.backlog.hold() ?? null;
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
    const { detachedRoots } = this.partitions.registerRelation(rel);
    this.assembler?.seedRelation(rel);
    for (const rootKey of detachedRoots) {
      const dot = rootKey.indexOf(".");
      const schema = dot >= 0 ? rootKey.slice(0, dot) : this.defaultSchema;
      const table = dot >= 0 ? rootKey.slice(dot + 1) : rootKey;
      this.invalidateQueriesForRelations([{ schema, table }]);
    }
  }

  // ==========================================================================
  // Internal Lifecycle, Streaming Snapshot Pushdown & Fault Isolation
  // ==========================================================================

  private enforceMaxActiveQueries(exemptHandle?: string): void {
    if (
      this.maxActiveQueries === undefined ||
      this.maxActiveQueries <= 0 ||
      this.byHandle.size <= this.maxActiveQueries
    ) {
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

  private addToCleanHibernated(inst: LiveQueryInstance): void {
    // A stateless query stays in its router while it sleeps, so only a commit routed to it
    // marks it dirty. Marking it for any write to the table would cost it a new snapshot.
    if (inst.getExecutionMode() === "stateless") return;
    if (!inst.isHibernated() || inst.isDirtyWhileHibernated()) return;
    for (const qt of inst.baseTables) {
      const router = this.tableRouters.get(`${qt.schema}.${qt.table}`);
      router?.cleanHibernated.add(inst);
    }
  }

  private removeFromCleanHibernated(inst: LiveQueryInstance): void {
    for (const qt of inst.baseTables) {
      const router = this.tableRouters.get(`${qt.schema}.${qt.table}`);
      router?.cleanHibernated.delete(inst);
    }
  }

  private hibernateInstanceInternal(inst: LiveQueryInstance): boolean {
    const ok = inst.hibernate();
    if (ok) {
      this.detachSharedJoinsForHandle(inst.handle);
      this.addToCleanHibernated(inst);
    }
    return ok;
  }

  private async wakeHibernatedInstance(inst: LiveQueryInstance): Promise<void> {
    if (!inst.isHibernated() || inst.isInvalidated()) return;
    inst.touch();

    // Instant 0-query wake for clean stateless queries!
    if (inst.tryWakeCleanStatelessHibernation()) {
      this.removeFromCleanHibernated(inst);
      return;
    }

    await this.wakeWithSnapshotSlot(inst, false);
    this.removeFromCleanHibernated(inst);
  }

  /**
   * Wakes `inst`, sharing a wake already running or waiting in line. `handed` is true when a
   * snapshot slot has just been handed to this call by `handOutSnapshotSlots` (#163).
   */
  private async wakeWithSnapshotSlot(
    inst: LiveQueryInstance,
    handed: boolean
  ): Promise<void> {
    const existingWake = this.inflightWakes.get(inst.handle);
    if (existingWake) {
      if (handed) this.returnSnapshotSlot();
      await existingWake;
      return;
    }
    if (!inst.isHibernated() || inst.isInvalidated()) {
      if (handed) this.returnSnapshotSlot();
      return;
    }
    if (!handed) {
      const queued = this.queuedWakes.get(inst.handle);
      if (queued) return queued;
      if (!this.hasFreeSnapshotSlot()) {
        // Every slot is taken: wait in line, once for every request waking this query.
        const shared = this.waitForSnapshotSlot().then(() =>
          this.wakeWithSnapshotSlot(inst, true)
        );
        this.queuedWakes.set(inst.handle, shared);
        const forget = () => {
          if (this.queuedWakes.get(inst.handle) === shared) {
            this.queuedWakes.delete(inst.handle);
          }
        };
        shared.then(forget, forget);
        return shared;
      }
    }
    // From here to `inflightWakes.set` nothing awaits, so the slot handed over is taken at once.
    if (handed) this.snapshotSlotsHanded--;

    const wakePromise = (async () => {
      const parsed = await this.parseSubscription(inst.sql, inst.defaultSchema, inst.shapeConfig);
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
      this.handOutSnapshotSlots();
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

  /**
   * Whether `inst` may be deleted to make room for a new query. A query is in use, and kept, while
   * a request is parked on it, while it is waking, and for `queryInUseGraceMs` after a client last
   * asked for it. Without the grace window a query that a client follows counts as idle in the
   * moment between two long-polls, and deleting it then costs that client a 409 and a refetch, and
   * Postgres a snapshot, only to make room for another client (#90).
   */
  private isInstanceIdleForEviction(
    inst: LiveQueryInstance,
    nowMs: number
  ): boolean {
    if (this.inflightWakes.has(inst.handle) || this.queuedWakes.has(inst.handle)) return false;
    const grace = inst.awaitingReconnect
      ? Math.min(10_000, this.queryInUseGraceMs)
      : this.queryInUseGraceMs;
    if (nowMs - inst.getLastAccessedAtMs() < grace) {
      return false;
    }
    const maybeConsumers = (
      inst as unknown as { hasActiveConsumers?: () => boolean }
    ).hasActiveConsumers;
    if (typeof maybeConsumers === "function") {
      return !maybeConsumers.call(inst);
    }
    return !inst.hasActiveWaiters();
  }

  /** Logs a limit event at most once per `QUERY_LIMIT_LOG_INTERVAL_MS` per kind, counting the rest. */
  private logQueryLimitEvent(
    kind: "refused" | "evicted",
    fields: Record<string, unknown>
  ): void {
    const nowMs = Date.now();
    let entry = this.queryLimitLog.get(kind);
    if (!entry) {
      entry = { lastLoggedAtMs: -Infinity, suppressed: 0 };
      this.queryLimitLog.set(kind, entry);
    }
    if (nowMs - entry.lastLoggedAtMs < QUERY_LIMIT_LOG_INTERVAL_MS) {
      entry.suppressed++;
      return;
    }
    const line = {
      level: kind === "refused" ? "warn" : "info",
      msg:
        kind === "refused"
          ? "live query limit reached: every query is in use, so a new one was refused with 503"
          : "live query limit reached: deleted the least recently used query that no client is following",
      ...fields,
      ...(entry.suppressed > 0
        ? { sinceLastLog: entry.suppressed + 1 }
        : {}),
      queryInUseGraceMs: this.queryInUseGraceMs,
    };
    entry.lastLoggedAtMs = nowMs;
    entry.suppressed = 0;
    if (kind === "refused") {
      console.warn(JSON.stringify(line));
    } else {
      console.log(JSON.stringify(line));
    }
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

  private samplePressure(): void {
    const disk = diskSample(this.diskFiles);
    this.checkPressure(memorySample(), disk.level, disk.availableDiskBytes);
  }

  private updatePressure(input: MemorySample | Pressure, disk: Pressure, availableDiskBytes?: number): void {
    const sample = typeof input === "string" ? undefined : input;
    let memory = typeof input === "string" ? input : input.level;
    // After a refusal wait for a healthy sample before admitting another burst.
    if (this.memory === "critical" && memory === "high") memory = "critical";
    this.events?.pressure("memory_pressure", this.memory, memory, this.byHandle.size, undefined, sample);
    this.events?.pressure("disk_pressure", this.disk, disk, this.byHandle.size, availableDiskBytes, sample);
    if (disk === "normal" && this.disk !== "normal") {
      this.diskVictims = 0;
      this.compactionAttempted = new WeakSet();
    }
    this.memory = memory;
    this.disk = disk;
    this.createsUntilSample = 16;
  }

  // At most one maintenance operation per tick. Keep scans off the request path.
  private checkPressure(input: MemorySample | Pressure, disk: Pressure, availableDiskBytes?: number): void {
    if (this.closed || this.draining) return;
    this.updatePressure(input, disk, availableDiskBytes);
    const memory = this.memory;
    if (disk === "normal" && memory === "normal") return;

    const now = Date.now();
    let oldest: LiveQueryInstance | undefined;
    let action: "hibernate" | "compact" | "evict" | undefined;
    for (const inst of this.byHandle.values()) {
      if (inst.isInvalidated() || !this.isInstanceIdleForEviction(inst, now)) continue;
      if (oldest && inst.getLastAccessedAtMs() >= oldest.getLastAccessedAtMs()) continue;
      if ((this.retryCleanupAt.get(inst) ?? 0) > now) continue;
      if (disk !== "normal" && !this.compactionAttempted.has(inst)) {
        action = "compact";
      } else if (disk === "critical" && this.diskVictims < 8 &&
                 now - inst.getLastAccessedAtMs() >= 3_600_000) {
        action = "evict";
      } else if (memory !== "normal" && !inst.isHibernated()) {
        action = "hibernate";
      } else {
        continue;
      }
      oldest = inst;
    }
    if (!oldest) return;
    try {
      if (action === "compact") {
        this.compactionAttempted.add(oldest);
        if (oldest.getLogEntryCount() > this.autoCompactKeepTail) oldest.compact();
      } else if (action === "evict") {
        // SQLite can reuse pages without shrinking the file. Never chase a
        // low filesystem reading by deleting the entire store.
        if (this.retireIdleInstance(oldest, true)) {
          this.diskVictims++;
          this.logQueryLimitEvent("evicted", {
            limit: "disk",
            idleForMs: now - oldest.getLastAccessedAtMs(),
          });
        }
      } else {
        this.retireIdleInstance(oldest, false);
      }
    } catch (err) {
      // A failing SQLite write must not starve every other idle query.
      if (isStorageWriteError(err)) this.events?.storageError("maintenance");
      this.retryCleanupAt.set(oldest, now + 60_000);
      console.warn("Idle query pressure cleanup failed", err);
    }
  }

  private enforcePersistentQueryQuotasBeforeCreate(principalId?: string): void {
    const nowMs = Date.now();
    // Timers can lag behind a burst of small snapshots.
    if (this.memory !== "critical" && --this.createsUntilSample <= 0) {
      this.updatePressure(memorySample(), this.disk);
    }
    if (this.memory === "critical" || this.disk === "critical") {
      const resource = this.memory === "critical" ? "memory" : "disk";
      this.logQueryLimitEvent("refused", {
        limit: resource,
        msg: `Low ${resource} headroom, refused a new query with 503`,
      });
      throw new LiveQueryQuotaExceededError(`Low ${resource} headroom. Retry later.`);
    }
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
              this.isInstanceIdleForEviction(cand, nowMs) &&
              (!oldestVictim ||
                cand.getLastAccessedAtMs() < oldestVictim.getLastAccessedAtMs())
            ) {
              oldestVictim = cand;
            }
          }
        }
        if (!oldestVictim) {
          this.logQueryLimitEvent("refused", {
            limit: "SLIPSTREAM_LIVE_MAX_QUERIES_PER_IDENTITY",
            maxPersistedQueriesPerPrincipal: this.maxPersistedQueriesPerPrincipal,
          });
          throw new LiveQueryQuotaExceededError(
            `Live query limit reached: this caller already has ${this.maxPersistedQueriesPerPrincipal} live queries in use (maxPersistedQueriesPerPrincipal, SLIPSTREAM_LIVE_MAX_QUERIES_PER_IDENTITY). Retry later.`
          );
        }
        this.logQueryLimitEvent("evicted", {
          limit: "SLIPSTREAM_LIVE_MAX_QUERIES_PER_IDENTITY",
          maxPersistedQueriesPerPrincipal: this.maxPersistedQueriesPerPrincipal,
          idleForMs: nowMs - oldestVictim.getLastAccessedAtMs(),
        });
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
          if (
            cand.isInvalidated() ||
            !this.isInstanceIdleForEviction(cand, nowMs)
          ) {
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
          this.logQueryLimitEvent("refused", {
            limit: "SLIPSTREAM_LIVE_MAX_QUERIES",
            maxPersistedQueries: this.maxPersistedQueries,
          });
          throw new LiveQueryQuotaExceededError(
            `Live query limit reached: all ${this.maxPersistedQueries} live queries are in use (maxPersistedQueries, SLIPSTREAM_LIVE_MAX_QUERIES). Retry later.`
          );
        }
        this.logQueryLimitEvent("evicted", {
          limit: "SLIPSTREAM_LIVE_MAX_QUERIES",
          maxPersistedQueries: this.maxPersistedQueries,
          idleForMs: nowMs - victim.getLastAccessedAtMs(),
        });
        this.hardEvictInstance(victim);
      }
    }
  }

  private snapshotSlotsInUse(): number {
    return (
      this.inflightCreates.size +
      this.inflightWakes.size +
      this.snapshotSlotsHanded
    );
  }

  /** True when a new snapshot may start now without jumping the line. */
  private hasFreeSnapshotSlot(): boolean {
    if (this.maxConcurrentSnapshots <= 0) return true;
    return (
      this.snapshotSlotWaiters.length === 0 &&
      this.snapshotSlotsInUse() < this.maxConcurrentSnapshots
    );
  }

  /**
   * Waits until a snapshot slot is handed to this caller (counted in `snapshotSlotsHanded`
   * until the caller takes it or gives it back). Refuses with `SnapshotWalBufferOverflowError`
   * (HTTP 503 `Retry-After: 1`) when the line is full or the wait runs out (#163).
   */
  private waitForSnapshotSlot(): Promise<void> {
    const refusal = () =>
      new SnapshotWalBufferOverflowError(
        `Too many concurrent live query snapshots in flight (maxConcurrentSnapshots=${this.maxConcurrentSnapshots})`
      );
    if (
      this.closed ||
      this.snapshotQueueWaitMs <= 0 ||
      this.snapshotSlotWaiters.length >= this.maxQueuedSnapshots
    ) {
      return Promise.reject(refusal());
    }
    return new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        const at = this.snapshotSlotWaiters.indexOf(waiter);
        if (at >= 0) this.snapshotSlotWaiters.splice(at, 1);
        reject(refusal());
      }, this.snapshotQueueWaitMs);
      timer.unref?.();
      const waiter: SnapshotSlotWaiter = {
        grant: () => {
          clearTimeout(timer);
          resolve();
        },
        refuse: (err) => {
          clearTimeout(timer);
          reject(err);
        },
      };
      this.snapshotSlotWaiters.push(waiter);
    });
  }

  /** Gives back a slot that was handed over but not used, and passes it on. */
  private returnSnapshotSlot(): void {
    this.snapshotSlotsHanded--;
    this.handOutSnapshotSlots();
  }

  /** Hands free snapshot slots to waiting requests, oldest first. */
  private handOutSnapshotSlots(): void {
    while (
      this.snapshotSlotWaiters.length > 0 &&
      (this.maxConcurrentSnapshots <= 0 ||
        this.snapshotSlotsInUse() < this.maxConcurrentSnapshots)
    ) {
      const waiter = this.snapshotSlotWaiters.shift()!;
      this.snapshotSlotsHanded++;
      waiter.grant();
    }
  }

  private rejectSnapshotSlotWaiters(): void {
    const waiters = this.snapshotSlotWaiters.splice(0);
    for (const waiter of waiters) {
      waiter.refuse(new SnapshotWalBufferOverflowError("Live query manager closed"));
    }
  }

  private async ensureInstanceForKey(
    queryKey: string,
    sql: string,
    params: readonly unknown[],
    principalId?: string,
    shapeConfig?: ShapeWireConfig,
    defaultSchema?: string
  ): Promise<LiveQueryInstance> {
    return this.ensureInstanceWithSnapshotSlot(
      queryKey,
      sql,
      params,
      false,
      principalId,
      shapeConfig,
      defaultSchema
    );
  }

  /**
   * `ensureInstanceForKey`, where `handed` is true when a snapshot slot has just been handed
   * to this call by `handOutSnapshotSlots` (#163).
   */
  private async ensureInstanceWithSnapshotSlot(
    queryKey: string,
    sql: string,
    params: readonly unknown[],
    handed: boolean,
    principalId?: string,
    shapeConfig?: ShapeWireConfig,
    defaultSchema?: string
  ): Promise<LiveQueryInstance> {
    const existing = this.byQueryKey.get(queryKey);
    if (existing && !existing.isInvalidated()) {
      if (handed) this.returnSnapshotSlot();
      existing.touch();
      if (existing.isHibernated()) {
        await this.wakeHibernatedInstance(existing);
        existing.touch();
      }
      return existing;
    }

    const inflight = this.inflightCreates.get(queryKey);
    if (inflight) {
      if (handed) this.returnSnapshotSlot();
      return inflight;
    }

    if (!handed) {
      // Requests for a query already waiting in line share its turn and its creation.
      const queued = this.queuedCreates.get(queryKey);
      if (queued) return queued;
      if (!this.hasFreeSnapshotSlot()) {
        // Every slot is taken: wait in line (#163).
        if (shapeConfig) this.validatedRelations.delete(shapeConfig);
        const shared = this.waitForSnapshotSlot().then(() =>
          this.ensureInstanceWithSnapshotSlot(
            queryKey,
            sql,
            params,
            true,
            principalId,
            shapeConfig,
            defaultSchema
          )
        );
        this.queuedCreates.set(queryKey, shared);
        const forget = () => {
          if (this.queuedCreates.get(queryKey) === shared) {
            this.queuedCreates.delete(queryKey);
          }
        };
        shared.then(forget, forget);
        return shared;
      }
    }
    // From here to `inflightCreates.set` nothing awaits, so the slot handed over is taken at once.
    if (handed) this.snapshotSlotsHanded--;

    try {
      this.enforcePersistentQueryQuotasBeforeCreate(principalId);
    } catch (err) {
      this.handOutSnapshotSlots();
      throw err;
    }

    if (principalId) {
      this.inflightCreatesByPrincipal.set(
        principalId,
        (this.inflightCreatesByPrincipal.get(principalId) ?? 0) + 1
      );
    }

    const promise = this.createInstanceAcrossResets(
      queryKey,
      sql,
      params,
      shapeConfig,
      defaultSchema
    )
      .then((inst) => {
        this.bindPrincipalToHandle(inst.handle, principalId);
        return inst;
      })
      .finally(() => {
        this.inflightCreates.delete(queryKey);
        this.handOutSnapshotSlots();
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
    params: readonly unknown[],
    shapeConfig?: ShapeWireConfig,
    defaultSchema?: string
  ): Promise<LiveQueryInstance> {
    for (let attempt = 0; ; attempt++) {
      const epoch = this.resetEpoch;
      try {
        return await this.createInstanceInternal(
          queryKey,
          sql,
          params,
          epoch,
          shapeConfig,
          defaultSchema
        );
      } catch (err) {
        const superseded =
          err instanceof LiveQuerySnapshotSupersededError ||
          epoch !== this.resetEpoch;
        if (!superseded || attempt >= 3) throw err;
      }
    }
  }

  // A run of tenant shapes typically differs only in its bound values.
  // Keep one small syntax tree per manager. All binding, catalog checks,
  // pushdowns and execution state are still created for each subscription.
  private lastShapeSyntax?: { schema: string; parsed: ParsedLiveSelect };

  private async parseSubscription(sql: string, schema: string, shape?: ShapeWireConfig) {
    if (!shape?.whereFilter || !shape.definition?.params || sql.length > 4096) {
      return parseLiveSelect(sql, schema);
    }
    const last = this.lastShapeSyntax;
    if (last?.schema === schema && last.parsed.sql === sql) return last.parsed;
    const parsed = await parseLiveSelect(sql, schema);
    this.lastShapeSyntax = { schema, parsed };
    return parsed;
  }

  private async createInstanceInternal(
    queryKey: string,
    sql: string,
    params: readonly unknown[],
    expectedEpoch = this.resetEpoch,
    shapeConfig?: ShapeWireConfig,
    defaultSchema?: string
  ): Promise<LiveQueryInstance> {
    const effectiveSchema = defaultSchema ?? this.defaultSchema;
    const parsed = await this.parseSubscription(sql, effectiveSchema, shapeConfig);
    const handle = `${LIVE_HANDLE_PREFIX}${Date.now()}-${randomUUID().slice(0, 8)}`;

    // Pre-fetch relation metadata when `getRelationInfo` is available so:
    // 1. Tables register on `PublicationManager` (`REPLICA IDENTITY FULL`) BEFORE snapshots run, AND
    // 2. Unqualified columns in multi-table joins can resolve unambiguously for `WHERE` pushdown!
    let publishedPreSnapshot = false;
    if (parsed.baseTables.length > 0 && this.snapshotProvider.getRelationInfo) {
      const preRels: PublishedRelation[] = [];
      const validated = shapeConfig && this.validatedRelations.get(shapeConfig);
      if (shapeConfig) this.validatedRelations.delete(shapeConfig);
      for (const qt of parsed.baseTables) {
        const rel = validated?.epoch === expectedEpoch &&
          validated.relation.schema === qt.schema && validated.relation.table === qt.table
          ? validated.relation
          : await this.readRelation(qt.schema, qt.table, "publish");
        const notSyncable = rel && notSyncableMessage(rel);
        if (notSyncable) throw new LiveSqlValidationError(notSyncable);
        if (rel) {
          this.recordKnownRelation(rel);
          preRels.push({ oid: rel.oid, schema: rel.schema, table: rel.table });
        }
      }
      if (
        this.publicationManager &&
        preRels.length === parsed.baseTables.length
      ) {
        await this.publicationManager.addShape(handle, preRels);
        publishedPreSnapshot = true;
      }
    }

    const pushdowns = extractTablePushdownPredicates({
      parsed,
      params,
      defaultSchema: effectiveSchema,
      knownRelations: this.knownRelationsByName,
    });
    this.pushdownsByHandle.set(handle, pushdowns);

    const inst = new LiveQueryInstance({
      handle,
      queryKey,
      sql: parsed.sql,
      params,
      defaultSchema: effectiveSchema,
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
      shapeConfig,
      evalLimits: this.evalLimits,
    });

    const walBuf = this.createInFlightWalBuffer(
      parsed.baseTables.map((qt) => `${qt.schema}.${qt.table}`),
      pushdowns,
      params
    );

    try {
      try {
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
              const snapRels: PublishedRelation[] = [...metas.values()].map(
                (m) => ({
                  oid: m.relation.oid,
                  schema: m.relation.schema,
                  table: m.relation.table,
                })
              );
              await this.publicationManager.addShape(handle, snapRels);
            }
          }
        );
        this.throwIfSupersededSince(expectedEpoch);
        this.unregisterInFlightWalBuffer(walBuf);
        this.replayBufferedWalOnInstance(inst, walBuf);
        this.throwIfSupersededSince(expectedEpoch);
      } catch (err) {
        if (this.events && expectedEpoch === this.resetEpoch &&
            !(err instanceof LiveQuerySnapshotSupersededError)) {
          this.events.snapshotFailed(
            shapeConfig ? "shape" : "query",
            isStorageWriteError(err) ? "storage" :
              err instanceof SnapshotWalBufferOverflowError ? "wal_buffer" : "snapshot"
          );
        }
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
    // Read before anything waits: the caller created `preSnapshotWalBuf` in this same turn.
    const epoch = this.resetEpoch;
    // From here until `replayBufferedWalOnInstance` has run, what is stored for this query
    // is not the whole truth: see `ShapeLogStore.setShapeRebuilding`.
    this.store.setShapeRebuilding?.(inst.handle, true);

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
    const statelessRehydrateOps: Array<StatelessRehydrateOp> = [];

    if (canStreamDirect && this.snapshotProvider.queryTableSnapshotStream) {
      // Seed provisional relation metadata; exact LSN / pgSnapshot per table updates as streams run!
      // Wait: fences need each table's actual snapshot LSN/pgSnapshot BEFORE WAL ingestion starts,
      // and `inst` isn't registered in `this.byTable` (or is mid-wake) until streaming finishes!
      // Let's stream table-by-table into staged SQLite / buffered metas? Even cleaner:
      // capture `(meta, batches)` via streaming cursor if multi-table, OR for single-table (and known relations)
      // open stream, call `beginStreamingInit` on first `onRowsBatch` callback!
    }

    const shapeDef = inst.getShapeDefinition();
    const snapshotDefForTable = (qt: { schema: string; table: string }): ShapeDefinition => {
      // The shape's whole WHERE may filter the snapshot only when the table is read once.
      // A subquery on the shape's own table (`id IN (SELECT parent_id FROM t ...)`) reads the
      // same table again, and the subquery's scan must see every row, not only the rows the
      // outer filter keeps (issue 161).
      if (
        shapeDef &&
        parsed.baseTables.length === 1 &&
        parsed.physicalRangeVars.length === 1
      ) {
        return {
          schema: qt.schema,
          table: qt.table,
          ...(shapeDef.where ? { where: shapeDef.where } : {}),
          ...(shapeDef.params ? { params: shapeDef.params } : {}),
          replica: "full",
        };
      }
      const push = pushdowns.get(`${qt.schema}.${qt.table}`);
      const snapshotColumns = !shapeDef && parsed.baseTables.length === 1
        ? snapshotProjection(parsed) : undefined;
      return {
        ...(snapshotColumns ? { snapshotColumns } : {}),
        schema: qt.schema,
        table: qt.table,
        ...(push?.whereSql ? { where: push.whereSql } : {}),
        ...(push?.whereParams ? { params: push.whereParams } : {}),
        replica: "full",
      };
    };

    if (
      parsed.baseTables.length === 1 &&
      typeof this.snapshotProvider.queryTableSnapshotStream === "function"
    ) {
      const qt = parsed.baseTables[0]!;
      const tKey = `${qt.schema}.${qt.table}`;
      const def = snapshotDefForTable(qt);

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
          const def = snapshotDefForTable(qt);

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
        const def = snapshotDefForTable(qt);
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
        preSnapshotWalBuf,
        epoch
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
        this.unregisterSharedJoin(entry);
        this.ivmStore.clearSharedIndex(sh);
      }
    }
  }

  /**
   * `resetAllQueries` or `resetAllShapes` ran since `epoch` was read. A reset of all
   * queries disposed the buffer that held the commits arriving during a snapshot (a
   * disposed buffer does not throw) and deleted what the snapshot had stored so far, so
   * whatever that snapshot was building has missed commits and must not be registered:
   * another query could pick it up before its creator notices (issue 297).
   */
  private throwIfSupersededSince(epoch: number): void {
    if (epoch !== this.resetEpoch) {
      throw new LiveQuerySnapshotSupersededError();
    }
  }

  /**
   * Retires a shared join whose state can no longer be trusted (a row of a commit could not
   * be evaluated for it, so only part of that commit is in it) and drops every query that
   * reads it: their followers get `409 must-refetch`, and a new request loads the table
   * again, where Postgres answers for the condition itself.
   */
  private dropFailedSharedJoin(entry: SharedRightJoinEntry, error: Error): void {
    const handles = [...entry.refHandles];
    // Retire the entry first, so that nothing binds to it while its queries are dropped.
    this.unregisterSharedJoin(entry);
    entry.refHandles.clear();
    for (const qh of handles) {
      const bound = this.instanceSharedHandles.get(qh);
      if (bound) {
        bound.delete(entry.sharedHandle);
        if (bound.size === 0) this.instanceSharedHandles.delete(qh);
      }
    }
    for (const qh of handles) {
      const inFlightState = this.inFlightPhase2ByHandle.get(qh);
      if (inFlightState && inFlightState.error === null) {
        inFlightState.error = error;
      }
      const inst = this.byHandle.get(qh);
      if (inst && !inst.isInvalidated()) this.isolateQueryError(inst, error);
    }
    this.ivmStore.clearSharedIndex(entry.sharedHandle);
  }

  private unregisterSharedJoin(entry: SharedRightJoinEntry): void {
    if (this.activeSharedJoins.get(entry.sharedHandle) === entry) {
      this.activeSharedJoins.delete(entry.sharedHandle);
    }
    const byTable = this.sharedJoinsByTable.get(entry.tableKey);
    if (byTable) {
      byTable.delete(entry);
      if (byTable.size === 0) this.sharedJoinsByTable.delete(entry.tableKey);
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

      const epoch = this.resetEpoch;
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
                this.throwIfSupersededSince(epoch);
                entry.relation = batchMeta.relation;
                entry.snapshotLsn = batchMeta.lsn;
                entry.pgSnapshot = batchMeta.pgSnapshot;
                this.ingestSharedJoinSnapshotBatch(entry, batchRows);
              },
              this.snapshotBatchSize,
              this.knownRelationsByName.get(desc.tableKey) ?? desc.relation
            );
            walBuf.throwIfOverflowed();
            this.throwIfSupersededSince(epoch);
            entry.relation = finalMeta.relation;
            entry.snapshotLsn = finalMeta.lsn;
            entry.pgSnapshot = finalMeta.pgSnapshot;
          } else {
            const snap = await this.snapshotProvider.queryTableSnapshot(def);
            walBuf.throwIfOverflowed();
            this.throwIfSupersededSince(epoch);
            entry.relation = snap.relation;
            entry.snapshotLsn = snap.lsn;
            entry.pgSnapshot = snap.pgSnapshot;
            for (let i = 0; i < snap.rows.length; i += this.snapshotBatchSize) {
              if (i > 0) {
                await yieldToEventLoop();
              }
              walBuf.throwIfOverflowed();
              this.throwIfSupersededSince(epoch);
              this.ingestSharedJoinSnapshotBatch(
                entry,
                snap.rows.slice(i, i + this.snapshotBatchSize)
              );
            }
          }
          // Nothing below waits, so from here to `registerSharedJoinEntry` no reset can
          // come in between.
          this.throwIfSupersededSince(epoch);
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
    preSnapshotWalBuf: BoundedSnapshotWalBuffer | undefined,
    /** `resetEpoch` from before `snap` was read. */
    epoch: number
  ): Promise<SharedRightJoinEntry> {
    const existing = this.activeSharedJoins.get(desc.sharedHandle);
    if (existing) return existing;

    const inflight = this.inflightSharedJoinInits.get(desc.sharedHandle);
    if (inflight) return inflight;

    const initPromise = (async (): Promise<SharedRightJoinEntry> => {
      const again = this.activeSharedJoins.get(desc.sharedHandle);
      if (again) return again;
      this.throwIfSupersededSince(epoch);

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
            this.throwIfSupersededSince(epoch);
            this.ingestSharedJoinSnapshotBatch(
              entry,
              snap.rows.slice(i, i + this.snapshotBatchSize)
            );
          }
          // Nothing below waits: no reset can come in before `registerSharedJoinEntry`.
          this.throwIfSupersededSince(epoch);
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
    const sharedDescs = inst.getSharedRightTables();
    // The buffered commits are behind the saved replication position, so Postgres will
    // not send them again: what is stored for this query only becomes usable for a
    // restart in the store transaction that also holds them. Until that transaction
    // commits the query keeps its rebuilding mark (issue 297).
    const replay = () => {
      if (walBuf.hasEntries()) {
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
      }
      this.store.setShapeRebuilding?.(inst.handle, false);
    };
    try {
      if (this.store.transaction) {
        this.store.transaction(replay);
      } else {
        replay();
      }
      inst.advanceGlobalLastSeenLsn(walBuf.getMaxSeenLsn());
    } catch (err) {
      // Also for a storage failure (#130): these transactions were buffered while the
      // snapshot ran and Postgres will not send them again, so a query that keeps running
      // without them is missing changes for good. Drop it (409 for its followers); the
      // error still reaches the caller, which answers a storage failure with 503.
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
    withAmbientLiveEvalLimits(this.evalLimits, () => this.ivmStore.runInTransaction(() => {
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
    }));
  }

  private restoreHorizon?: { lsn: bigint; xid: bigint };

  private async readRestorableState(handle: string) {
    const state = this.ivmStore.getQueryState(handle);
    if (!state?.needsWalBound) return state;
    if (!this.snapshotProvider.getRestoreHorizon) return null;

    // A later upper bound works too, provided the old snapshot can still
    // classify every commit up to it without ambiguity in the 32-bit XID.
    try {
      this.restoreHorizon ??= await this.snapshotProvider.getRestoreHorizon();
      const { lsn, xid } = this.restoreHorizon;
      for (const fence of state.fences) {
        const snap = fence.pgSnapshot;
        if (!snap || snap.walInsertLsn !== undefined) continue;
        if (lsn < fence.snapshotLsn || xid < snap.xmax || xid - snap.xmin >= 0x80000000n) {
          return null;
        }
        snap.walInsertLsn = lsn;
      }
      this.ivmStore.saveQueryState(state);
      return state;
    } catch (cause) {
      throw new RestoreHorizonError("Could not upgrade persisted WAL bounds", { cause });
    }
  }

  private async tryRestoreSharedJoinsFromDisk(
    inst: LiveQueryInstance,
    pushdowns: ReadonlyMap<string, TablePushdownPredicate>
  ): Promise<boolean> {
    const sharedDescs = inst.getSharedRightTables();
    if (sharedDescs.size === 0) return true;

    const restoredEntries: SharedRightJoinEntry[] = [];
    for (const [tKey, desc] of sharedDescs) {
      const existing = this.activeSharedJoins.get(desc.sharedHandle);
      if (existing) {
        restoredEntries.push(existing);
        continue;
      }
      const persisted = await this.readRestorableState(desc.sharedHandle);
      if (!persisted || persisted.fences.length === 0) {
        return false;
      }
      const f = persisted.fences[0]!;
      const entry: SharedRightJoinEntry = {
        sharedHandle: desc.sharedHandle,
        tableKey: tKey,
        // The query's own object, as when both are new: `SchemaWatcher` compares and
        // numbers the relations queries hold, and must reach this one with them.
        relation:
          inst.getTableRelations().find((r) => `${r.schema}.${r.table}` === tKey) ?? f.relation,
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
      // One object for the join and every query on it, as when they are new: the join must
      // not be left with a copy that no query holds once the first of them is gone.
      inst.adoptRelation(entry.tableKey, entry.relation);
      this.bindHandleToSharedJoin(inst.handle, entry);
    }
    return true;
  }

  private shouldApplyTxToSharedEntry(
    tx: CommittedTransaction,
    entry: SharedRightJoinEntry
  ): boolean {
    if (entry.pgSnapshot && tx.xid > 0) {
      return !isVisibleInSnapshot(tx.xid, entry.pgSnapshot, tx.lsn);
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
        k += `|${canonicalValueKey(getOwn(row, pk))}`;
      }
      return k;
    }
    let k = "FULL";
    for (const col of entry.relation.columns) {
      k += `|${canonicalValueKey(getOwn(row, col.name))}`;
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
        // As in `LiveQueryInstance`: a complete old row says which row is meant, where the
        // stored one can be another that holds the key for the moment.
        let needsToast = false;
        for (const col of change.unchangedToastColumns) {
          if (
            !change.oldRow ||
            getOwn(change.oldRow, col) === undefined ||
            getOwn(change.newRow, col) === undefined
          ) {
            needsToast = true;
            break;
          }
        }

        if (rawOld) {
          if (change.oldRow && !needsToast) {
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
        if (needsToast && resolvedOld) {
          const mergedRawNew: RowData = { ...change.newRow };
          for (const toastCol of change.unchangedToastColumns) {
            if (getOwn(mergedRawNew, toastCol) === undefined) {
              setOwn(mergedRawNew, toastCol, getOwn(resolvedOld, toastCol));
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
    this.intake?.newcomers.add(inst);
    this.byQueryKey.set(inst.queryKey, inst);
    this.attachSharedJoinsForInstance(inst);

    const sharedTables = inst.getSharedRightTables();
    const pushdowns = this.pushdownsByHandle.get(inst.handle);
    const eqBindingsForHandle = new Map<string, IndexedEqualityEntry>();

    for (const qt of inst.baseTables) {
      const tKey = `${qt.schema}.${qt.table}`;
      let router = this.tableRouters.get(tKey);
      if (!router) {
        router = {
          unpartitioned: new Set(),
          equalityIndex: new Map(),
          all: new Set(),
          cleanHibernated: new Set(),
        };
        this.tableRouters.set(tKey, router);
      }
      router.all.add(inst);
      if (inst.isHibernated() && !inst.isDirtyWhileHibernated()) {
        router.cleanHibernated.add(inst);
      }

      // Shared right-hand equijoin tables route WAL mutations in `O(1)` via `ivm_shared_key_subs`!
      if (sharedTables.has(tKey)) {
        continue;
      }

      const rel = this.knownRelationsByName.get(tKey);
      const push = pushdowns?.get(tKey);
      // A plain shape routes by its own filter, which holds the constants as Postgres prints
      // them and is there after a restart too. Everything else routes by its pushdowns.
      const filter = inst.shapeConfig?.whereFilter;
      const equalities: Iterable<readonly [string, readonly unknown[]]> = !rel
        ? []
        : filter
          ? filter.extractStaticRoutes(rel)
          : (push?.equalityCandidates ?? []).map(c => [c.column, [c.rawValue]] as const);
      const candidates: Array<[string, string[]]> = [];

      for (const [column, rawValues] of equalities) {
        const colInfo = rel!.columns[findColumnIndex(rel!.columns, column)];
        if (!colInfo || (colInfo.dimensions ?? 0) > 0) continue;
        const tName = colInfo.typeName.toLowerCase();
        if (!EXACT_EQUALITY_PARTITION_TYPES.has(tName)) continue;
        const keys: string[] = [];
        for (const rawValue of rawValues) {
          // Rows hold a uuid in one spelling, a query may use another.
          const value = tName === "uuid" ? canonicalizeUuid(String(rawValue)) : rawValue;
          const coercedVal = coerceTypedValue(value, colInfo.typeName, 0);
          if (coercedVal === null || coercedVal === undefined) break;
          if (typeof coercedVal === "number" && !Number.isFinite(coercedVal)) break;
          if (
            (tName === "int2" || tName === "int4" || tName === "oid") &&
            typeof coercedVal === "number" &&
            !Number.isInteger(coercedVal)
          ) {
            break;
          }
          keys.push(canonicalValueKey(coercedVal));
        }
        if (keys.length === rawValues.length) candidates.push([colInfo.name, keys]);
      }

      const indexed = registerEqualityRoute(
        router.equalityIndex,
        candidates,
        inst
      );
      if (indexed) {
        eqBindingsForHandle.set(tKey, indexed);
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
      router.cleanHibernated.delete(inst);

      const binding = eqBindings?.get(tKey);
      if (binding) {
        unregisterEqualityRoute(router.equalityIndex, binding, inst);
      }

      if (router.all.size === 0) {
        this.tableRouters.delete(tKey);
      }
    }
    if (this.publicationManager && inst.baseTables.length > 0) {
      void this.publicationManager.removeShape(inst.handle).catch(() => {});
    }
  }

  /**
   * Synchronously rehydrates persisted single-table `/v1/shape` handles whose
   * `RelationInfo` is stored in `ShapeMeta` (zero Postgres re-snapshot).
   */
  public rehydratePersistedShapesSync(): void {
    recoverInterruptedSnapshotRewrites(this.store);
    const handles = this.store.listHandles();
    for (const handle of handles) {
      if (this.byHandle.has(handle)) continue;
      const meta = this.store.getShapeMeta(handle);
      if (!meta || meta.definition.table === "__live_sql__" || !meta.relation) {
        continue;
      }
      if (!meta.snapshotEndOffset) {
        this.store.deleteShape(handle);
        continue;
      }
      if (this.store.isShapeRebuilding?.(handle)) {
        // Its rows miss commits that were held in memory when the process stopped
        // (issue 297). `rehydratePersistedQueries` rebuilds it from a new snapshot.
        continue;
      }
      try {
        let whereFilter: CompiledWhereFilter | undefined;
        if (meta.definition.where) {
          const cw = compileWhereClause(
            meta.definition.where,
            meta.definition.params
          );
          if (cw.subqueries.length > 0) {
            // Multi-table subquery shapes rehydrate via async DBSP IVM path
            continue;
          }
          const collationProblems = cw.collationProblems(meta.relation);
          const typeProblems = cw.typeProblems(meta.relation);
          if (collationProblems.length > 0 || typeProblems.length > 0) {
            this.store.deleteShape(handle);
            this.onQueryError?.(
              handle,
              new ShapeValidationError("where", [
                ...collationProblems,
                ...typeProblems,
              ])
            );
            continue;
          }
          const restored = restoreWhereConstants(
            cw,
            meta.relation,
            meta.definition.whereConstants
          );
          if (restored.unresolved > 0) {
            this.store.deleteShape(handle);
            this.onQueryError?.(
              handle,
              new ShapeValidationError(
                "where",
                "Dropping persisted shape: unresolved WHERE constants"
              )
            );
            continue;
          }
          whereFilter = restored.filter;
        }

        const compiled = compileShapeDefinitionToSql(meta.definition);
        const shapeConfig: ShapeWireConfig = {
          schema: meta.definition.schema,
          table: meta.definition.table,
          replica: meta.definition.replica,
          projectedColumns: meta.definition.columns,
          whereFilter,
          definition: meta.definition,
        };
        this.recordKnownRelation(meta.relation);

        const inst = new LiveQueryInstance({
          handle,
          queryKey: meta.shapeKey,
          sql: compiled.sql,
          params: compiled.params,
          defaultSchema: meta.definition.schema || this.defaultSchema,
          baseTables: [
            { schema: meta.relation.schema, table: meta.relation.table },
          ],
          store: this.store,
          ivmStore: this.ivmStore,
          enableSharedRightJoin: false,
          chunkBytesThreshold:
            meta.chunkBytesThreshold ?? this.chunkBytesThreshold,
          autoCompactThreshold: this.autoCompactThreshold,
          autoCompactKeepTail: this.autoCompactKeepTail,
          maxQueryWorkBudget: this.maxQueryWorkBudget,
          shapeConfig,
        });

        if (inst.rehydrateFromShapeMeta(meta)) {
          inst.awaitingReconnect = true;
          this.registerInstance(inst);
          const instLsn = inst.getGlobalLastSeenLsn();
          if (instLsn > this.globalLastSeenLsn) {
            this.globalLastSeenLsn = instLsn;
          }
          if (this.publicationManager) {
            this.pendingPublicationRels.set(handle, {
              rels: [
                {
                  oid: meta.relation.oid,
                  schema: meta.relation.schema,
                  table: meta.relation.table,
                },
              ],
              fromPersistedIvm: true,
            });
          }
        }
      } catch (err) {
        this.store.deleteShape(handle);
        this.onQueryError?.(
          handle,
          err instanceof Error ? err : new Error(String(err))
        );
      }
    }
  }

  /**
   * `findShapeSubqueryProblems` for a restored shape. Relations come from the saved fences
   * first, then from Postgres; a subquery whose relation can't be read now is not checked
   * (a restart during a database outage must not drop shapes).
   */
  private async restoredShapeSubqueryProblems(
    def: ShapeDefinition,
    savedRelation: RelationInfo | undefined,
    fenceRelations: readonly RelationInfo[]
  ): Promise<string[]> {
    if (!def.where) return [];
    let filter: CompiledWhereFilter;
    try {
      filter = compileWhereClause(def.where, def.params);
    } catch {
      return [];
    }
    if (filter.subqueries.length === 0) return [];
    const lookup = async (schema: string, table: string) => {
      const saved = fenceRelations.find(
        (r) => r.schema === schema && r.table === table
      );
      if (saved) return saved;
      if (
        savedRelation &&
        savedRelation.schema === schema &&
        savedRelation.table === table
      ) {
        return savedRelation;
      }
      const known = this.knownRelationsByName.get(`${schema}.${table}`);
      if (known) return known;
      if (!this.snapshotProvider.getRelationInfo) return undefined;
      try {
        return await this.snapshotProvider.getRelationInfo(schema, table);
      } catch {
        return undefined;
      }
    };
    const primary = await lookup(def.schema, def.table);
    if (!primary) return [];
    return findShapeSubqueryProblems(filter.ast, primary, def.schema, lookup);
  }

  /**
   * Deletes operator rows that no query owns. A query's rows are committed batch by batch
   * while its snapshot loads, before its shape is stored, so a crash in between leaves rows
   * that nothing refers to, and each crash more of them.
   *
   * Runs once, at the end of rehydration: the stored queries and their shared joins are
   * registered by then, and new queries wait for rehydration, so none is loading yet.
   */
  private async sweepOrphanedIvmState(): Promise<void> {
    if (this.closed || this.ivmStore.isClosed() || !this.ivmStore.isPersistentDisk()) return;
    const stored = new Set(this.store.listHandles());
    for (const handle of this.ivmStore.listStoredHandles()) {
      if (
        stored.has(handle) ||
        this.byHandle.has(handle) ||
        this.activeSharedJoins.has(handle) ||
        this.inflightSharedJoinInits.has(handle)
      ) {
        continue;
      }
      try {
        this.ivmStore.deleteQueryAll(handle);
      } catch (err) {
        // No room to delete. The rows do no harm but take space: the next start tries again.
        if (isStorageWriteError(err)) return;
        throw err;
      }
      await yieldToEventLoop();
      if (this.closed || this.ivmStore.isClosed()) return;
    }
  }

  private async rehydratePersistedQueries(): Promise<void> {
    await refreshDarwinPressure();
    recoverInterruptedSnapshotRewrites(this.store);
    const handles = this.store.listHandles();
    let liveHandles = handles.filter((h) => !this.byHandle.has(h));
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

    let restoreCount = 0;
    for (const handle of liveHandles) {
      // Never advance the WAL cursor with only part of the store registered.
      // Fail before the per-query catch so a transient shortage deletes nothing.
      if (restoreCount++ % 16 === 0 && memorySample().level === "critical") {
        throw new Error("Insufficient memory to restore live queries safely");
      }
      const meta = this.store.getShapeMeta(handle);
      if (!meta) continue;
      const isLiveSql = meta.definition.table === "__live_sql__";
      if (isLiveSql && !meta.definition.where) continue;
      try {
        let sql: string;
        let params: unknown[];
        let schema: string;
        let shapeConfig: ShapeWireConfig | undefined;
        if (isLiveSql) {
          sql = meta.definition.where!;
          params = decodeParamsRecord(meta.definition.params);
          schema = meta.definition.schema || this.defaultSchema;
        } else {
          const compiled = compileShapeDefinitionToSql(meta.definition);
          sql = compiled.sql;
          params = compiled.params;
          schema = meta.definition.schema || this.defaultSchema;
          let whereFilter: import("../where/evaluator.ts").CompiledWhereFilter | undefined;
          if (meta.definition.where) {
            const cw = compileWhereClause(
              meta.definition.where,
              meta.definition.params
            );
            if (cw.subqueries.length === 0) {
              whereFilter = cw;
            }
          }
          if (whereFilter && meta.definition.whereConstants) {
            const primaryRel =
              meta.relation ??
              this.knownRelationsByName.get(
                `${meta.definition.schema}.${meta.definition.table}`
              ) ??
              (this.snapshotProvider.getRelationInfo
                ? await this.snapshotProvider.getRelationInfo(
                    meta.definition.schema,
                    meta.definition.table
                  )
                : null);
            if (primaryRel) {
              this.recordKnownRelation(primaryRel);
              const restored = restoreWhereConstants(
                whereFilter,
                primaryRel,
                meta.definition.whereConstants
              );
              if (restored.unresolved > 0) {
                this.ivmStore.deleteQueryAll(handle);
                this.store.deleteShape(handle);
                continue;
              }
              whereFilter = restored.filter;
            }
          }
          shapeConfig = {
            schema: meta.definition.schema,
            table: meta.definition.table,
            replica: meta.definition.replica,
            projectedColumns: meta.definition.columns,
            whereFilter,
            definition: meta.definition,
          };
        }
        const parsed = await this.parseSubscription(sql, schema, shapeConfig);

        // Fast Path: Zero-Resnapshot Instant Restart from persisted `SqliteIvmStateStore`!
        // Not for a query that was still loading when the process stopped: commits held
        // for it in memory are gone, and behind the saved position (issue 297). It is
        // rebuilt below from a new snapshot, under the same handle.
        const persistedIvm =
          this.rehydrateMode === "persisted" &&
          !this.store.isShapeRebuilding?.(handle)
            ? await this.readRestorableState(handle)
            : null;

        // Shapes saved before issue 162 was fixed may have subquery conditions the circuit
        // can't evaluate the way Postgres does: drop them so their clients refetch (and get
        // the 400 a new request gets).
        if (!isLiveSql && meta.definition.where) {
          const problems = await this.restoredShapeSubqueryProblems(
            meta.definition,
            meta.relation,
            persistedIvm?.fences.map((f) => f.relation) ?? []
          );
          if (problems.length > 0) {
            this.ivmStore.deleteQueryAll(handle);
            this.store.deleteShape(handle);
            this.onQueryError?.(handle, new ShapeValidationError("where", problems));
            continue;
          }
        }

        const canRestore = persistedIvm && persistedIvm.queryKey === meta.shapeKey;
        if (canRestore) {
          for (const f of persistedIvm.fences) {
            this.recordKnownRelation(f.relation);
          }
          if (shapeConfig?.whereFilter && meta.definition.whereConstants) {
            const primaryRel = persistedIvm.fences.find(
              (f) =>
                f.relation.schema === shapeConfig!.schema &&
                f.relation.table === shapeConfig!.table
            )?.relation;
            if (primaryRel) {
              const restored = restoreWhereConstants(
                shapeConfig.whereFilter,
                primaryRel,
                meta.definition.whereConstants
              );
              shapeConfig = { ...shapeConfig, whereFilter: restored.filter };
            }
          }
        }

        const pushdowns = extractTablePushdownPredicates({
          parsed,
          params,
          defaultSchema: schema,
          knownRelations: this.knownRelationsByName,
        });
        this.pushdownsByHandle.set(handle, pushdowns);

        const createInstance = () => new LiveQueryInstance({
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
          shapeConfig,
          evalLimits: this.evalLimits,
        });

        if (canRestore) {
          const inst = createInstance();
          if (
            inst.rehydrateFromPersistedIvmState(persistedIvm) &&
            await this.tryRestoreSharedJoinsFromDisk(inst, pushdowns)
          ) {
            inst.awaitingReconnect = true;
            this.registerInstance(inst);
            const instLsn = inst.getGlobalLastSeenLsn();
            if (instLsn > this.globalLastSeenLsn) {
              this.globalLastSeenLsn = instLsn;
            }
            if (this.publicationManager && persistedIvm.fences.length > 0) {
              const snapRels: PublishedRelation[] = persistedIvm.fences.map(
                (f) => ({
                  oid: f.relation.oid,
                  schema: f.relation.schema,
                  table: f.relation.table,
                })
              );
              this.pendingPublicationRels.set(handle, {
                rels: snapRels,
                fromPersistedIvm: true,
              });
            }
            continue;
          }
        }

        // A failed restore may have populated part of the circuit. Reconcile
        // the fallback snapshot with a fresh instance and the same predicates.
        const inst = createInstance();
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
                  const snapRels: PublishedRelation[] = [
                    ...streamedMetas.values(),
                  ].map((m) => ({
                    oid: m.relation.oid,
                    schema: m.relation.schema,
                    table: m.relation.table,
                  }));
                  await this.publicationManager.addShape(handle, snapRels);
                }
              }
            );
          } finally {
            this.unregisterInFlightWalBuffer(walBuf);
          }
          this.replayBufferedWalOnInstance(inst, walBuf);
          inst.awaitingReconnect = true;
          this.registerInstance(inst);
          const instLsn = inst.getGlobalLastSeenLsn();
          if (instLsn > this.globalLastSeenLsn) {
            this.globalLastSeenLsn = instLsn;
          }
          if (
            this.deferPublicationRestore &&
            this.publicationManager &&
            parsed.baseTables.length > 0
          ) {
            const snapRels: PublishedRelation[] = [...metas.values()].map(
              (m) => ({
                oid: m.relation.oid,
                schema: m.relation.schema,
                table: m.relation.table,
              })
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
        // A failed upgrade probe is retryable. Never discard the stored shape.
        if (err instanceof RestoreHorizonError) throw err;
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
