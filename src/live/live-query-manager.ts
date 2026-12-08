/**
 * `LiveQueryManager`: Deduplicates, snapshots, persists, and fans out PostgreSQL WAL
 * `CommittedTransaction`s across active Arbitrary Live SQL IVM queries with per-query
 * fault isolation (`isolateQueryError` -> `409 must-refetch`).
 */

import { createHash, randomUUID } from "node:crypto";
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
  SnapshotProvider,
  TableSnapshot,
} from "../types.ts";
import { LiveQueryInstance } from "./live-query-instance.ts";
import { ensurePgParserLoaded, parseLiveSelect } from "./pg-ast.ts";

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
  const digest = createHash("sha256").update(canonical).digest("hex").slice(0, 24);
  return `liveq:${digest}`;
}

export interface LiveQueryManagerOptions {
  store: ShapeLogStore;
  snapshotProvider: SnapshotProvider;
  publicationManager?: PublicationManager;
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

export class LiveQueryManager {
  private readonly store: ShapeLogStore;
  private readonly snapshotProvider: SnapshotProvider;
  private readonly publicationManager?: PublicationManager;
  private readonly defaultSchema: string;
  private readonly chunkBytesThreshold?: number;
  private readonly onQueryError?: (handle: string, error: Error) => void;

  private readonly byHandle = new Map<string, LiveQueryInstance>();
  private readonly byQueryKey = new Map<string, LiveQueryInstance>();
  private readonly inflightCreates = new Map<string, Promise<LiveQueryInstance>>();
  /** Table `"schema.table"` -> Set of subscribed `LiveQueryInstance`s for O(1) WAL routing! */
  private readonly byTable = new Map<string, Set<LiveQueryInstance>>();
  private readonly knownRelations = new Map<number, RelationInfo>();
  private assembler: PgOutputTransactionAssembler | null = null;
  private globalLastSeenLsn = 0n;
  private rehydratedPromise: Promise<void> | null = null;

  constructor(options: LiveQueryManagerOptions) {
    this.store = options.store;
    this.snapshotProvider = options.snapshotProvider;
    this.publicationManager = options.publicationManager;
    this.defaultSchema = options.defaultSchema ?? "public";
    this.chunkBytesThreshold = options.chunkBytesThreshold;
    this.onQueryError = options.onQueryError;
    this.globalLastSeenLsn = this.store.getLastAppliedLsn();
  }

  /**
   * Rehydrates any persisted `lq-*` live queries from `ShapeLogStore` on server startup.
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
    return [...this.byHandle.keys()];
  }

  /**
   * Resolves or creates a shared `LiveQueryInstance` for `(sql, params)`.
   * If `req.handle` was supplied by a resuming client and no longer matches an active
   * valid instance, returns `{ instance: freshInstance, handleStale: true }` so the
   * HTTP layer responds with `409 must-refetch`.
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
        return { instance: existingByHandle, handleStale: false };
      }
      // Handle was invalidated, deleted, or belongs to a different query -> create/get fresh & flag 409!
      const fresh = await this.ensureInstanceForKey(queryKey, req.sql, params);
      return { instance: fresh, handleStale: true };
    }

    const active = this.byQueryKey.get(queryKey);
    if (active && !active.isInvalidated()) {
      return { instance: active, handleStale: false };
    }

    const created = await this.ensureInstanceForKey(queryKey, req.sql, params);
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

    for (const inst of affected) {
      if (inst.isInvalidated()) continue;
      try {
        inst.applyTransaction(tx);
      } catch (err) {
        this.isolateQueryError(
          inst,
          err instanceof Error ? err : new Error(String(err))
        );
      }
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
    this.assembler?.seedRelation(rel);
  }

  // ==========================================================================
  // Internal Lifecycle & Fault Isolation
  // ==========================================================================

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

    // Pre-register referenced tables on the Postgres publication (`REPLICA IDENTITY FULL`)
    // before capturing snapshots when `getRelationInfo` is available on `snapshotProvider`!
    let publishedPreSnapshot = false;
    if (this.publicationManager && parsed.baseTables.length > 0 && this.snapshotProvider.getRelationInfo) {
      const preRels: PublishedRelation[] = [];
      for (const qt of parsed.baseTables) {
        const rel = await this.snapshotProvider.getRelationInfo(qt.schema, qt.table);
        if (rel) {
          this.recordKnownRelation(rel);
          preRels.push({ oid: rel.oid, schema: rel.schema, table: rel.table });
        }
      }
      if (preRels.length === parsed.baseTables.length) {
        await this.publicationManager.addShape(handle, preRels);
        publishedPreSnapshot = true;
      }
    }

    const snapshots = await this.fetchBaseSnapshots(parsed.baseTables);
    for (const snap of snapshots.values()) {
      this.recordKnownRelation(snap.relation);
      if (snap.lsn > this.globalLastSeenLsn) {
        this.globalLastSeenLsn = snap.lsn;
      }
    }

    if (this.publicationManager && parsed.baseTables.length > 0 && !publishedPreSnapshot) {
      const snapRels: PublishedRelation[] = [...snapshots.values()].map((s) => ({
        oid: s.relation.oid,
        schema: s.relation.schema,
        table: s.relation.table,
      }));
      await this.publicationManager.addShape(handle, snapRels);
    }

    const inst = new LiveQueryInstance({
      handle,
      queryKey,
      sql: parsed.sql,
      params,
      defaultSchema: this.defaultSchema,
      baseTables: parsed.baseTables,
      store: this.store,
      chunkBytesThreshold: this.chunkBytesThreshold,
    });

    try {
      inst.initializeFromSnapshots(snapshots);
    } catch (err) {
      if (this.publicationManager && parsed.baseTables.length > 0) {
        await this.publicationManager.removeShape(handle).catch(() => {});
      }
      throw err;
    }

    this.registerInstance(inst);
    return inst;
  }

  private async fetchBaseSnapshots(
    baseTables: readonly QualifiedTable[]
  ): Promise<Map<string, TableSnapshot>> {
    const out = new Map<string, TableSnapshot>();
    await Promise.all(
      baseTables.map(async (qt) => {
        const tKey = `${qt.schema}.${qt.table}`;
        const snap = await this.snapshotProvider.queryTableSnapshot({
          schema: qt.schema,
          table: qt.table,
          replica: "full",
        });
        out.set(tKey, snap);
      })
    );
    return out;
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
      if (!meta || meta.definition.table !== "__live_sql__" || !meta.definition.where) {
        continue;
      }
      try {
        const sql = meta.definition.where;
        const params = decodeParamsRecord(meta.definition.params);
        const parsed = await parseLiveSelect(sql, meta.definition.schema || this.defaultSchema);

        const snapshots = await this.fetchBaseSnapshots(parsed.baseTables);
        for (const snap of snapshots.values()) {
          this.recordKnownRelation(snap.relation);
        }
        if (this.publicationManager && parsed.baseTables.length > 0) {
          const snapRels: PublishedRelation[] = [...snapshots.values()].map(
            (s) => ({
              oid: s.relation.oid,
              schema: s.relation.schema,
              table: s.relation.table,
            })
          );
          await this.publicationManager.addShape(handle, snapRels);
        }
        const inst = new LiveQueryInstance({
          handle,
          queryKey: meta.shapeKey,
          sql: parsed.sql,
          params,
          defaultSchema: meta.definition.schema || this.defaultSchema,
          baseTables: parsed.baseTables,
          store: this.store,
          chunkBytesThreshold: meta.chunkBytesThreshold ?? this.chunkBytesThreshold,
        });
        inst.rehydrateFromStoreAndSnapshots(snapshots);
        this.registerInstance(inst);
      } catch (err) {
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
