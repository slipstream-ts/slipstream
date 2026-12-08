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
import type {
  PgOutputTransactionAssembler,
  SchemaChangeEvent,
} from "../pg/ingestor.ts";
import type {
  PublicationManager,
  PublishedRelation,
} from "../pg/publication-manager.ts";
import type { ShapeLogStore } from "../storage/interface.ts";
import type {
  CommittedTransaction,
  QualifiedTable,
  RelationInfo,
  RowData,
  ShapeDefinition,
  SnapshotProvider,
} from "../types.ts";
import {
  LiveQueryInstance,
  type TableSnapshotMeta,
} from "./live-query-instance.ts";
import {
  ensurePgParserLoaded,
  parseLiveSelect,
  type ParsedLiveSelect,
} from "./pg-ast.ts";
import {
  extractTablePushdownPredicates,
  type TablePushdownPredicate,
} from "./predicate-pushdown.ts";
import { SqliteIvmStateStore } from "./sqlite-ivm-store.ts";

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

/**
 * Computes a canonical deduplication key for `(sql, params, defaultSchema)` so
 * concurrent clients authorized for the same query share one IVM circuit and log.
 */
export function computeLiveQueryKey(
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

export interface LiveQueryManagerOptions {
  store: ShapeLogStore;
  snapshotProvider: SnapshotProvider;
  publicationManager?: PublicationManager;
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
  /** Maximum number of concurrently awake queries in memory; least-recently-accessed idle queries hibernate when exceeded. */
  maxActiveQueries?: number;
  defaultSchema?: string;
  chunkBytesThreshold?: number;
  onQueryError?: (handle: string, error: Error) => void;
}

export interface SubscribeLiveQueryRequest {
  sql: string;
  params?: readonly unknown[];
  handle?: string;
}

export interface SubscribeLiveQueryResult {
  instance: LiveQueryInstance;
  handleStale: boolean;
}

const LIVE_HANDLE_PREFIX = "lq-";
const DEFAULT_SNAPSHOT_BATCH_SIZE = 2000;

function detectCompanionIvmSqlitePath(store: ShapeLogStore): string {
  const maybeDb = (store as unknown as { db?: DatabaseSync }).db;
  if (maybeDb && typeof maybeDb.prepare === "function") {
    try {
      const list = maybeDb.prepare("PRAGMA database_list").all() as Array<{
        name?: string;
        file?: string;
      }>;
      const mainFile = list.find((entry) => entry.name === "main")?.file;
      if (mainFile && mainFile.length > 0 && mainFile !== ":memory:") {
        return `${mainFile}.ivm`;
      }
    } catch {
      // Fallback to `:memory:`
    }
  }
  return ":memory:";
}

export class LiveQueryManager {
  private readonly store: ShapeLogStore;
  private readonly ivmStore: SqliteIvmStateStore;
  private readonly ownsIvmStore: boolean;
  private readonly rehydrateMode: "persisted" | "resnapshot";
  private readonly snapshotBatchSize: number;
  private readonly idleQueryTtlMs?: number;
  private readonly maxActiveQueries?: number;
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
  /** Table `"schema.table"` -> Set of subscribed `LiveQueryInstance`s for O(1) WAL routing! */
  private readonly byTable = new Map<string, Set<LiveQueryInstance>>();
  private readonly knownRelations = new Map<number, RelationInfo>();
  private readonly knownRelationsByName = new Map<string, RelationInfo>();
  private assembler: PgOutputTransactionAssembler | null = null;
  private globalLastSeenLsn = 0n;
  private rehydratedPromise: Promise<void> | null = null;
  private idleSweepTimer: ReturnType<typeof setInterval> | null = null;

  constructor(options: LiveQueryManagerOptions) {
    this.store = options.store;
    if (options.ivmStore) {
      this.ivmStore = options.ivmStore;
      this.ownsIvmStore = false;
    } else {
      const resolvedPath =
        options.ivmSqlitePath ?? detectCompanionIvmSqlitePath(options.store);
      this.ivmStore = new SqliteIvmStateStore(resolvedPath);
      this.ownsIvmStore = true;
    }
    this.rehydrateMode =
      options.rehydrateMode ??
      (this.ivmStore.isPersistentDisk() ? "persisted" : "resnapshot");
    this.snapshotBatchSize =
      options.snapshotBatchSize ?? DEFAULT_SNAPSHOT_BATCH_SIZE;
    this.idleQueryTtlMs = options.idleQueryTtlMs;
    this.maxActiveQueries = options.maxActiveQueries;
    this.snapshotProvider = options.snapshotProvider;
    this.publicationManager = options.publicationManager;
    this.defaultSchema = options.defaultSchema ?? "public";
    this.chunkBytesThreshold = options.chunkBytesThreshold;
    this.onQueryError = options.onQueryError;
    this.globalLastSeenLsn = this.store.getLastAppliedLsn();

    if (this.idleQueryTtlMs !== undefined && this.idleQueryTtlMs > 0) {
      const intervalMs = Math.max(50, Math.min(30_000, Math.floor(this.idleQueryTtlMs / 2)));
      this.idleSweepTimer = setInterval(() => {
        this.hibernateIdleQueries();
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

  public close(): void {
    if (this.idleSweepTimer) {
      clearInterval(this.idleSweepTimer);
      this.idleSweepTimer = null;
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
      this.rehydratedPromise = this.rehydratePersistedQueries();
    }
    await this.rehydratedPromise;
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
    return inst.hibernate();
  }

  /**
   * Hibernates all queries with `0` active waiters that haven't been accessed within `idleQueryTtlMs`
   * (or immediately if `idleQueryTtlMs` is omitted / `0` when invoked manually with `nowMs`).
   */
  public hibernateIdleQueries(nowMs = Date.now()): number {
    const ttl = this.idleQueryTtlMs ?? 0;
    let count = 0;
    for (const inst of this.byHandle.values()) {
      if (inst.isHibernated() || inst.isInvalidated() || inst.hasActiveWaiters()) {
        continue;
      }
      if (nowMs - inst.getLastAccessedAtMs() >= ttl) {
        if (inst.hibernate()) {
          count++;
        }
      }
    }
    return count;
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
        existingByHandle.queryKey === queryKey
      ) {
        if (existingByHandle.isHibernated()) {
          await this.wakeHibernatedInstance(existingByHandle);
        }
        existingByHandle.touch();
        this.enforceMaxActiveQueries(existingByHandle.handle);
        return { instance: existingByHandle, handleStale: false };
      }
      // Handle was invalidated, deleted, or belongs to a different query -> create/get fresh & flag 409!
      const fresh = await this.ensureInstanceForKey(queryKey, req.sql, params);
      fresh.touch();
      this.enforceMaxActiveQueries(fresh.handle);
      return { instance: fresh, handleStale: true };
    }

    const active = this.byQueryKey.get(queryKey);
    if (active && !active.isInvalidated()) {
      if (active.isHibernated()) {
        await this.wakeHibernatedInstance(active);
      }
      active.touch();
      this.enforceMaxActiveQueries(active.handle);
      return { instance: active, handleStale: false };
    }

    const created = await this.ensureInstanceForKey(queryKey, req.sql, params);
    created.touch();
    this.enforceMaxActiveQueries(created.handle);
    return { instance: created, handleStale: false };
  }

  public async deleteQuery(handle: string): Promise<boolean> {
    const inst = this.byHandle.get(handle);
    if (!inst) return false;
    this.unregisterInstance(inst);
    inst.invalidate();
    this.store.deleteShape(handle);
    return true;
  }

  /**
   * Applies an atomic committed WAL transaction across only the `LiveQueryInstance`s
   * whose base tables were touched in `tx.changes`, isolating per-query errors so
   * one failing query never crashes the replication loop.
   */
  public async applyTransaction(tx: CommittedTransaction): Promise<void> {
    if (tx.lsn > this.globalLastSeenLsn) {
      this.globalLastSeenLsn = tx.lsn;
    }

    const affected = new Set<LiveQueryInstance>();
    for (const change of tx.changes) {
      if (change.kind === "truncate") {
        for (const rel of change.relations) {
          const set = this.byTable.get(`${rel.schema}.${rel.table}`);
          if (set) {
            for (const inst of set) affected.add(inst);
          }
        }
      } else {
        const rel = change.relation;
        const set = this.byTable.get(`${rel.schema}.${rel.table}`);
        if (set) {
          for (const inst of set) affected.add(inst);
        }
      }
    }

    if (affected.size === 0) return;

    const failing: Array<{ inst: LiveQueryInstance; err: Error }> = [];
    this.ivmStore.runInLazyBatch(() => {
      for (const inst of affected) {
        if (inst.isInvalidated()) continue;
        try {
          inst.applyTransaction(tx);
        } catch (err) {
          failing.push({
            inst,
            err: err instanceof Error ? err : new Error(String(err)),
          });
        }
      }
    });

    for (const { inst, err } of failing) {
      this.isolateQueryError(inst, err);
    }
  }

  /**
   * Invalidates live queries referencing a table whose schema changed (`ALTER TABLE`).
   */
  public handleSchemaChange(evt: SchemaChangeEvent): void {
    const tKey = `${evt.current.schema}.${evt.current.table}`;
    const set = this.byTable.get(tKey);
    if (!set) return;
    for (const inst of [...set]) {
      this.isolateQueryError(
        inst,
        new Error(`Schema changed on referenced table "${tKey}"`)
      );
    }
  }

  public handleObservedRelation(rel: RelationInfo): void {
    this.recordKnownRelation(rel);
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
        (inst) => inst.handle !== exemptHandle && !inst.hasActiveWaiters()
      )
      .sort((a, b) => a.getLastAccessedAtMs() - b.getLastAccessedAtMs());

    let excess = awake.length - this.maxActiveQueries;
    for (const cand of hibernateCandidates) {
      if (excess <= 0) break;
      if (cand.hibernate()) {
        excess--;
      }
    }
  }

  private async wakeHibernatedInstance(inst: LiveQueryInstance): Promise<void> {
    if (!inst.isHibernated() || inst.isInvalidated()) return;

    // Instant 0-query wake for clean stateless queries!
    if (inst.tryWakeCleanStatelessHibernation()) {
      return;
    }

    const existingWake = this.inflightWakes.get(inst.handle);
    if (existingWake) {
      await existingWake;
      return;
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

      await this.streamSnapshotsIntoInstance(inst, parsed, pushdowns, true);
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

  private async ensureInstanceForKey(
    queryKey: string,
    sql: string,
    params: readonly unknown[]
  ): Promise<LiveQueryInstance> {
    const existing = this.byQueryKey.get(queryKey);
    if (existing && !existing.isInvalidated()) {
      if (existing.isHibernated()) {
        await this.wakeHibernatedInstance(existing);
      }
      return existing;
    }

    const inflight = this.inflightCreates.get(queryKey);
    if (inflight) return inflight;

    const promise = this.createInstanceInternal(queryKey, sql, params).finally(
      () => {
        this.inflightCreates.delete(queryKey);
      }
    );
    this.inflightCreates.set(queryKey, promise);
    return promise;
  }

  private async createInstanceInternal(
    queryKey: string,
    sql: string,
    params: readonly unknown[]
  ): Promise<LiveQueryInstance> {
    const parsed = await parseLiveSelect(sql, this.defaultSchema);
    const handle = `${LIVE_HANDLE_PREFIX}${Date.now()}-${randomUUID().slice(0, 8)}`;

    // Pre-fetch relation metadata when `getRelationInfo` is available so:
    // 1. Tables register on `PublicationManager` (`REPLICA IDENTITY FULL`) BEFORE snapshots run, AND
    // 2. Unqualified columns in multi-table joins can resolve unambiguously for `WHERE` pushdown!
    let publishedPreSnapshot = false;
    if (parsed.baseTables.length > 0 && this.snapshotProvider.getRelationInfo) {
      const preRels: PublishedRelation[] = [];
      for (const qt of parsed.baseTables) {
        const rel = await this.snapshotProvider.getRelationInfo(
          qt.schema,
          qt.table
        );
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
      parsedSelect: parsed,
      pushdownByTable: pushdowns,
      chunkBytesThreshold: this.chunkBytesThreshold,
    });

    try {
      const metas = await this.streamSnapshotsIntoInstance(
        inst,
        parsed,
        pushdowns,
        false
      );

      if (
        this.publicationManager &&
        parsed.baseTables.length > 0 &&
        !publishedPreSnapshot
      ) {
        const snapRels: PublishedRelation[] = [...metas.values()].map((m) => ({
          oid: m.relation.oid,
          schema: m.relation.schema,
          table: m.relation.table,
        }));
        await this.publicationManager.addShape(handle, snapRels);
      }
    } catch (err) {
      this.pushdownsByHandle.delete(handle);
      this.ivmStore.deleteQueryAll(handle);
      if (this.publicationManager && parsed.baseTables.length > 0) {
        await this.publicationManager.removeShape(handle).catch(() => {});
      }
      throw err;
    }

    this.registerInstance(inst);
    return inst;
  }

  /**
   * Streams initial table snapshots (with pushed-down `where` + `params`) into `inst`
   * in bounded `snapshotBatchSize` batches so large base tables never materialize in V8 RAM!
   */
  private async streamSnapshotsIntoInstance(
    inst: LiveQueryInstance,
    parsed: ParsedLiveSelect,
    pushdowns: ReadonlyMap<string, TablePushdownPredicate>,
    isRehydrate: boolean
  ): Promise<Map<string, TableSnapshotMeta>> {
    const metas = new Map<string, TableSnapshotMeta>();

    if (parsed.baseTables.length === 0) {
      inst.beginStreamingInit(metas, { isRehydrate });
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
      const finalMeta = await this.snapshotProvider.queryTableSnapshotStream(
        def,
        (batchRows, batchMeta) => {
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

      this.recordKnownRelation(finalMeta.relation);
      if (finalMeta.lsn > this.globalLastSeenLsn) {
        this.globalLastSeenLsn = finalMeta.lsn;
      }
      if (!began) {
        metas.set(tKey, finalMeta);
        inst.beginStreamingInit(metas, { isRehydrate });
      }

      if (isRehydrate) {
        inst.completeStreamingRehydrate(statelessRehydrateOps, seenStatelessKeys);
      } else {
        inst.completeStreamingInit();
      }
      return metas;
    }

    // Multi-table query or non-streaming mock `SnapshotProvider`:
    // If `queryTableSnapshotStream` + `knownRelationsByName` has all `RelationInfo`s,
    // we can `beginStreamingInit` immediately and stream each table sequentially in 2,000-row batches
    // (peak V8 RAM = 1 batch of 2,000 rows!), updating each table's exact `snapshotLsn`/`pgSnapshot`!
    if (
      typeof this.snapshotProvider.queryTableSnapshotStream === "function" &&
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

      for (const qt of parsed.baseTables) {
        const tKey = `${qt.schema}.${qt.table}`;
        const push = pushdowns.get(tKey);
        const def: ShapeDefinition = {
          schema: qt.schema,
          table: qt.table,
          ...(push?.whereSql ? { where: push.whereSql } : {}),
          ...(push?.whereParams ? { params: push.whereParams } : {}),
          replica: "full",
        };
        const tableMeta = await this.snapshotProvider.queryTableSnapshotStream(
          def,
          (batchRows, batchMeta) => {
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
        metas.set(tKey, tableMeta);
        this.recordKnownRelation(tableMeta.relation);
        if (tableMeta.lsn > this.globalLastSeenLsn) {
          this.globalLastSeenLsn = tableMeta.lsn;
        }
      }

      // Refresh exact per-table snapshot fences (`snapshotLsn` & `pgSnapshot`) captured from each stream
      this.refreshInstanceFencesAfterMultiStream(inst, metas);

      if (isRehydrate) {
        inst.completeStreamingRehydrate(statelessRehydrateOps, seenStatelessKeys);
      } else {
        inst.completeStreamingInit();
      }
      return metas;
    }

    // Fallback for custom/mock `SnapshotProvider` without `queryTableSnapshotStream` or `getRelationInfo`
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

    inst.beginStreamingInit(metas, { isRehydrate });
    for (const [tKey, snap] of snapshots) {
      for (let i = 0; i < snap.rows.length; i += this.snapshotBatchSize) {
        const ops = inst.ingestSnapshotRowsBatch(
          tKey,
          snap.rows.slice(i, i + this.snapshotBatchSize),
          seenStatelessKeys
        );
        for (const op of ops) statelessRehydrateOps.push(op);
      }
    }

    if (isRehydrate) {
      inst.completeStreamingRehydrate(statelessRehydrateOps, seenStatelessKeys);
    } else {
      inst.completeStreamingInit();
    }
    return metas;
  }

  private refreshInstanceFencesAfterMultiStream(
    inst: LiveQueryInstance,
    metas: ReadonlyMap<string, TableSnapshotMeta>
  ): void {
    // Patch exact `snapshotLsn` and `pgSnapshot` captured per streamed table before WAL traffic attaches
    const internal = inst as unknown as {
      tableFences: Map<
        string,
        {
          tableKey: string;
          relation: RelationInfo;
          snapshotLsn: bigint;
          pgSnapshot?: import("../types.ts").PgSnapshot;
          pkColumns: readonly string[];
          rowGate: import("./predicate-pushdown.ts").CompiledRowGate | null;
        }
      >;
      streamingMaxSnapLsn: bigint;
    };
    let maxLsn = 0n;
    for (const [tKey, m] of metas) {
      if (m.lsn > maxLsn) maxLsn = m.lsn;
      const existing = internal.tableFences.get(tKey);
      if (existing) {
        internal.tableFences.set(tKey, {
          ...existing,
          relation: m.relation,
          snapshotLsn: m.lsn,
          pgSnapshot: m.pgSnapshot,
        });
      }
    }
    internal.streamingMaxSnapLsn = maxLsn;
  }

  private registerInstance(inst: LiveQueryInstance): void {
    this.byHandle.set(inst.handle, inst);
    this.byQueryKey.set(inst.queryKey, inst);
    for (const qt of inst.baseTables) {
      const tKey = `${qt.schema}.${qt.table}`;
      let set = this.byTable.get(tKey);
      if (!set) {
        set = new Set();
        this.byTable.set(tKey, set);
      }
      set.add(inst);
    }
  }

  private unregisterInstance(inst: LiveQueryInstance): void {
    this.byHandle.delete(inst.handle);
    this.pushdownsByHandle.delete(inst.handle);
    if (this.byQueryKey.get(inst.queryKey) === inst) {
      this.byQueryKey.delete(inst.queryKey);
    }
    for (const qt of inst.baseTables) {
      const tKey = `${qt.schema}.${qt.table}`;
      const set = this.byTable.get(tKey);
      if (set) {
        set.delete(inst);
        if (set.size === 0) this.byTable.delete(tKey);
      }
    }
    if (this.publicationManager && inst.baseTables.length > 0) {
      void this.publicationManager.removeShape(inst.handle).catch(() => {});
    }
  }

  private async rehydratePersistedQueries(): Promise<void> {
    const handles = this.store.listHandles();
    const liveHandles = handles.filter((h) => h.startsWith(LIVE_HANDLE_PREFIX));
    if (liveHandles.length === 0) return;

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
            parsedSelect: parsed,
            pushdownByTable: pushdowns,
            chunkBytesThreshold:
              meta.chunkBytesThreshold ?? this.chunkBytesThreshold,
          });

          if (inst.rehydrateFromPersistedIvmState(persistedIvm)) {
            if (this.publicationManager && persistedIvm.fences.length > 0) {
              const snapRels: PublishedRelation[] = persistedIvm.fences.map(
                (f) => ({
                  oid: f.relation.oid,
                  schema: f.relation.schema,
                  table: f.relation.table,
                })
              );
              await this.publicationManager.addShape(handle, snapRels);
            }
            this.registerInstance(inst);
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
          parsedSelect: parsed,
          pushdownByTable: pushdowns,
          chunkBytesThreshold:
            meta.chunkBytesThreshold ?? this.chunkBytesThreshold,
        });

        const metas = await this.streamSnapshotsIntoInstance(
          inst,
          parsed,
          pushdowns,
          true
        );

        if (this.publicationManager && parsed.baseTables.length > 0) {
          const snapRels: PublishedRelation[] = [...metas.values()].map(
            (m) => ({
              oid: m.relation.oid,
              schema: m.relation.schema,
              table: m.relation.table,
            })
          );
          await this.publicationManager.addShape(handle, snapRels);
        }

        this.registerInstance(inst);
      } catch (err) {
        this.pushdownsByHandle.delete(handle);
        this.ivmStore.deleteQueryAll(handle);
        this.store.deleteShape(handle);
        this.onQueryError?.(
          handle,
          err instanceof Error ? err : new Error(String(err))
        );
      }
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
