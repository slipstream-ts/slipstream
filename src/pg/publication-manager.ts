/**
 * Automatic PostgreSQL `PUBLICATION` and `REPLICA IDENTITY FULL` manager.
 *
 * Aligned 1:1 with `Electric.Replication.PublicationManager`,
 * `Electric.Replication.PublicationManager.Configurator`,
 * `Electric.Replication.PublicationManager.RelationTracker`, and
 * `Electric.Postgres.Configuration`.
 */

import {
  PostgresQueryError,
  PostgresWireClient,
  type PgQueryResult,
  type PgTransportStream,
} from "./wire.ts";

export interface PublishedRelation {
  oid: number;
  schema: string;
  table: string;
}

export type DbConfigErrorType =
  | "publication_missing"
  | "publication_missing_operations"
  | "relation_missing_from_publication"
  | "misconfigured_replica_identity"
  | "schema_changed"
  | "does_not_publish_generated_columns"
  | "table_lock_timeout"
  | "unsupported_table";

export class DbConfigurationError extends Error {
  public readonly type: DbConfigErrorType;
  /**
   * Set for `table_lock_timeout`: how long to wait before asking again. The table could
   * not be changed because another session holds a conflicting lock on it; it is a
   * "retry later", not a problem with the request.
   */
  public readonly retryAfterMs?: number;

  constructor(type: DbConfigErrorType, message: string, retryAfterMs?: number) {
    super(message);
    this.name = "DbConfigurationError";
    this.type = type;
    if (retryAfterMs !== undefined) this.retryAfterMs = retryAfterMs;
  }
}

/** Default `lock_timeout` for the statements that change a table (publication, replica identity). */
export const DEFAULT_PUBLICATION_LOCK_TIMEOUT_MS = 1_000;
/** First wait after a lock timeout before the same table is tried again; doubles per timeout. */
export const DEFAULT_PUBLICATION_LOCK_BACKOFF_MS = 2_000;
/** Longest wait between two tries on the same table. */
export const DEFAULT_PUBLICATION_LOCK_BACKOFF_MAX_MS = 30_000;
/** A table that has not timed out for this long starts its backoff from the beginning again. */
const LOCK_BACKOFF_RESET_MS = 5 * 60_000;

/** True when Postgres gave up waiting for a lock (`55P03 lock_not_available`). */
export function isLockTimeoutError(err: unknown): boolean {
  if (err instanceof PostgresQueryError) return err.code === "55P03";
  return err instanceof Error && /^Postgres query error \(55P03\)/.test(err.message);
}

export interface PublicationStatus {
  canAlterPublication: boolean;
  publishesAllOperations: boolean;
  publishesGeneratedColumns: boolean;
}

export interface PublicationManagerOptions {
  databaseUrl?: string;
  pgStreamFactory?: () => PgTransportStream | Promise<PgTransportStream>;
  publicationName: string;
  manualTablePublishing?: boolean;
  updateDebounceTimeoutMs?: number;
  role?: string;
  /**
   * `lock_timeout` for the transaction that adds a table to the publication or sets its
   * replica identity (default 1000 ms; 0 waits forever, as Postgres does by default).
   * Postgres queues every later request for the table behind a waiting lock request, so
   * while the server waits, the application's own queries on that table wait too.
   */
  lockTimeoutMs?: number;
  /** First wait before a table whose lock timed out is tried again (default 2000 ms, doubling). */
  lockBackoffMs?: number;
  /** Longest wait between tries on a table whose lock keeps timing out (default 30000 ms). */
  lockBackoffMaxMs?: number;
  onAlterPublication?: (sql: string) => void;
  onAlterTable?: (sql: string) => void;
  onConfigureCast?: (relations: PublishedRelation[]) => void;
  onConnectionSubsystemRestart?: () => void | Promise<void>;
  onRemoveShapesForRelations?: (
    relations: PublishedRelation[]
  ) => void | Promise<void>;
  overrideAddTableToPublication?: (
    publicationName: string,
    rel: PublishedRelation
  ) => Promise<void>;
}

interface PendingWaiter {
  handle: string;
  relKeys: string[];
  selectsGeneratedColumns: boolean;
  removedBeforeUpdate: boolean;
  resolve: () => void;
  reject: (err: Error) => void;
}

function quoteIdent(ident: string): string {
  return `"${ident.replace(/"/g, '""')}"`;
}

function quoteLiteral(val: string): string {
  return `'${val.replace(/'/g, "''")}'`;
}

function formatSqlRelation(schema: string, table: string): string {
  return `${quoteIdent(schema)}.${quoteIdent(table)}`;
}

function relKey(rel: PublishedRelation): string {
  return `${rel.oid}:${rel.schema}.${rel.table}`;
}

/**
 * The shape a registration belongs to: ShapeManager registers a parent table's children
 * as `<handle>:part:<schema>.<table>`.
 */
function baseHandle(handle: string): string {
  const i = handle.indexOf(":part:");
  return i === -1 ? handle : handle.slice(0, i);
}

/** Parses the `inherited_by` column: a JSON array of `[oid, schema, table]`. */
function parseInheritedBy(raw: string | null | undefined): PublishedRelation[] {
  if (!raw) return [];
  try {
    const parsed: unknown = JSON.parse(raw);
    if (!Array.isArray(parsed)) return [];
    const out: PublishedRelation[] = [];
    for (const item of parsed) {
      if (
        Array.isArray(item) &&
        item.length === 3 &&
        typeof item[1] === "string" &&
        typeof item[2] === "string"
      ) {
        out.push({ oid: Number(item[0]), schema: item[1], table: item[2] });
      }
    }
    return out;
  } catch {
    return [];
  }
}

function nonNegative(value: number | undefined, fallback: number): number {
  return value !== undefined && Number.isFinite(value) && value >= 0
    ? value
    : fallback;
}

export class PublicationManager {
  public readonly publicationName: string;
  private readonly databaseUrl?: string;
  private readonly pgStreamFactory?: () => PgTransportStream | Promise<PgTransportStream>;
  private readonly manualTablePublishing: boolean;
  private readonly updateDebounceTimeoutMs: number;
  private readonly options: PublicationManagerOptions;

  // Map<shapeHandle, Map<relKey, PublishedRelation>>
  private readonly handleRelations = new Map<
    string,
    Map<string, PublishedRelation>
  >();
  // Map<relKey, { rel: PublishedRelation; handles: Set<string> }>
  private readonly relationRefs = new Map<
    string,
    { rel: PublishedRelation; handles: Set<string> }
  >();
  // Set of relKeys confirmed configured in PG
  private readonly committedRelKeys = new Set<string>();
  // Tables that others inherit from (not partitions), as of the last pass, by relKey.
  private readonly inheritedByCache = new Map<string, PublishedRelation[]>();

  private pendingWaiters: PendingWaiter[] = [];
  private debounceTimer: ReturnType<typeof setTimeout> | null = null;
  private microtaskScheduled = false;
  private microtaskGeneration = 0;
  private flushInFlight: Promise<void> | null = null;
  private needsAnotherPass = false;
  private restorePromise: Promise<void> = Promise.resolve();
  private closed = false;

  private readonly lockTimeoutMs: number;
  private readonly lockBackoffMs: number;
  private readonly lockBackoffMaxMs: number;
  /**
   * Tables whose last change timed out waiting for a lock, by relKey. Until `retryAt`
   * the table is not asked for its lock again: new shapes on it get `table_lock_timeout`
   * (503 with Retry-After) at once, without a statement that would queue the
   * application's queries behind it again.
   */
  private readonly lockBackoff = new Map<
    string,
    { retryAt: number; failures: number; lastFailureAt: number }
  >();
  /** Retries a postponed `DROP TABLE` from the publication once its backoff ends. */
  private lockRetryTimer: ReturnType<typeof setTimeout> | null = null;

  constructor(options: PublicationManagerOptions) {
    this.publicationName = options.publicationName;
    this.databaseUrl = options.databaseUrl;
    this.pgStreamFactory = options.pgStreamFactory;
    this.manualTablePublishing = options.manualTablePublishing ?? false;
    this.updateDebounceTimeoutMs = options.updateDebounceTimeoutMs ?? 0;
    this.options = options;
    this.lockTimeoutMs = nonNegative(
      options.lockTimeoutMs,
      DEFAULT_PUBLICATION_LOCK_TIMEOUT_MS
    );
    this.lockBackoffMs = nonNegative(
      options.lockBackoffMs,
      DEFAULT_PUBLICATION_LOCK_BACKOFF_MS
    );
    this.lockBackoffMaxMs = Math.max(
      this.lockBackoffMs,
      nonNegative(options.lockBackoffMaxMs, DEFAULT_PUBLICATION_LOCK_BACKOFF_MAX_MS)
    );
  }

  /**
   * Ensures the publication exists in PostgreSQL (`CREATE PUBLICATION "<name>"`).
   */
  async ensurePublicationExists(): Promise<{
    created: boolean;
    canAlter: boolean;
  }> {
    if (!this.databaseUrl) {
      return { created: false, canAlter: true };
    }
    return this.withClient(async (client) => {
      const verRes = await client.query(
        "SELECT current_setting('server_version_num')::int AS ver"
      );
      const pgVer = Number(verRes[0]?.rows[0]?.ver ?? "170000");
      let createSql = `CREATE PUBLICATION ${quoteIdent(this.publicationName)}`;
      if (pgVer >= 180_000) {
        createSql += " WITH (publish_generated_columns = stored)";
      }
      try {
        await client.query(createSql);
        return { created: true, canAlter: true };
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        if (msg.includes("42710") || msg.toLowerCase().includes("already exists")) {
          return { created: false, canAlter: true };
        }
        if (msg.includes("42501") || msg.toLowerCase().includes("permission denied")) {
          const status = await this.queryPublicationStatus(client);
          if (!status) {
            throw new DbConfigurationError(
              "publication_missing",
              `Publication ${quoteIdent(this.publicationName)} not found in the database`
            );
          }
          if (!status.publishesAllOperations) {
            throw new DbConfigurationError(
              "publication_missing_operations",
              `Publication ${quoteIdent(this.publicationName)} does not publish all required operations: INSERT, UPDATE, DELETE, TRUNCATE`
            );
          }
          return { created: false, canAlter: false };
        }
        throw err;
      }
    });
  }

  /**
   * Restores persisted shapes on startup and configures the publication if needed.
   */
  restoreShapes(
    entries: Array<{ handle: string; relations: PublishedRelation[] }>
  ): Promise<void> {
    if (entries.length === 0) {
      this.restorePromise = Promise.resolve();
      return this.restorePromise;
    }
    const p = Promise.all(
      entries.map((e) => this.addShape(e.handle, e.relations))
    ).then(() => {});
    this.restorePromise = p;
    return p;
  }

  waitForRestore(): Promise<void> {
    return this.restorePromise;
  }

  /**
   * Registers a shape's required table(s) with the publication and ensures
   * `ALTER PUBLICATION ... ADD TABLE` and `ALTER TABLE ... REPLICA IDENTITY FULL`
   * have completed before resolving.
   */
  async addShape(
    shapeHandle: string,
    relationsInput: PublishedRelation | PublishedRelation[],
    opts?: { selectsGeneratedColumns?: boolean }
  ): Promise<void> {
    if (!this.databaseUrl) return;
    // No flush runs after close(), so a waiter queued now would never settle.
    if (this.closed) {
      throw new Error("PublicationManager closed");
    }

    const relations = Array.isArray(relationsInput)
      ? relationsInput
      : [relationsInput];
    if (relations.length === 0) return;

    // Ignore subsequent shapes for the exact same handle if already committed
    const existingHandleMap = this.handleRelations.get(shapeHandle);
    if (existingHandleMap) {
      const allCommitted = Array.from(existingHandleMap.keys()).every((k) =>
        this.committedRelKeys.has(k)
      );
      if (
        allCommitted &&
        !this.flushScheduled &&
        !this.debounceTimer &&
        !this.microtaskScheduled &&
        !this.flushInFlight &&
        !opts?.selectsGeneratedColumns
      ) {
        return;
      }
    }

    let handleMap = existingHandleMap;
    if (!handleMap) {
      handleMap = new Map();
      this.handleRelations.set(shapeHandle, handleMap);
    }

    const keys: string[] = [];
    let allAlreadyCommitted = !opts?.selectsGeneratedColumns;

    for (const rel of relations) {
      const k = relKey(rel);
      keys.push(k);
      handleMap.set(k, rel);

      let entry = this.relationRefs.get(k);
      if (!entry) {
        entry = { rel, handles: new Set() };
        this.relationRefs.set(k, entry);
      }
      entry.handles.add(shapeHandle);

      if (!this.committedRelKeys.has(k)) {
        allAlreadyCommitted = false;
      }
      if (this.inheritedByCache.has(k)) {
        // Whether this registration brings the table's children is decided in a pass.
        allAlreadyCommitted = false;
      }
    }

    // Fast path: every relation is already committed in the publication and no pending flush is reconfiguring it
    if (
      allAlreadyCommitted &&
      !this.flushScheduled &&
      !this.debounceTimer &&
      !this.microtaskScheduled &&
      !this.flushInFlight
    ) {
      return;
    }

    return new Promise<void>((resolve, reject) => {
      this.pendingWaiters.push({
        handle: shapeHandle,
        relKeys: keys,
        selectsGeneratedColumns: opts?.selectsGeneratedColumns ?? false,
        removedBeforeUpdate: false,
        resolve,
        reject,
      });
      this.scheduleFlush();
    });
  }

  /**
   * Unregisters a shape handle; if it was the last shape referencing a table,
   * drops that table from the publication (`ALTER PUBLICATION ... DROP TABLE`).
   */
  async removeShape(shapeHandle: string): Promise<void> {
    if (!this.databaseUrl) return;

    const existing = this.handleRelations.get(shapeHandle);
    if (!existing) return;
    this.handleRelations.delete(shapeHandle);

    // If any addShape waiters for this handle haven't started executing yet, reject them
    let invalidatedPending = false;
    for (const w of this.pendingWaiters) {
      if (w.handle === shapeHandle) {
        w.removedBeforeUpdate = true;
        invalidatedPending = true;
      }
    }

    let droppedAnyRelation = false;
    for (const k of existing.keys()) {
      const ref = this.relationRefs.get(k);
      if (ref) {
        ref.handles.delete(shapeHandle);
        if (ref.handles.size === 0) {
          this.relationRefs.delete(k);
          if (this.committedRelKeys.has(k)) {
            droppedAnyRelation = true;
          }
        }
      }
    }

    if (invalidatedPending && !droppedAnyRelation && this.relationRefs.size === 0) {
      // Cancel pending add waiter immediately without issuing unnecessary ALTER PUBLICATION
      const remaining: PendingWaiter[] = [];
      for (const w of this.pendingWaiters) {
        if (w.removedBeforeUpdate) {
          w.reject(new Error("Shape removed before updating publication"));
        } else {
          remaining.push(w);
        }
      }
      this.pendingWaiters = remaining;
      if (this.pendingWaiters.length === 0) {
        if (this.debounceTimer) {
          clearTimeout(this.debounceTimer);
          this.debounceTimer = null;
        }
        if (this.microtaskScheduled) {
          this.microtaskScheduled = false;
          this.microtaskGeneration++;
        }
        this.flushScheduled = false;
      }
      return;
    }

    if (!droppedAnyRelation) {
      return;
    }

    return new Promise<void>((resolve, reject) => {
      this.pendingWaiters.push({
        handle: shapeHandle,
        relKeys: [],
        selectsGeneratedColumns: false,
        removedBeforeUpdate: false,
        resolve,
        reject,
      });
      this.scheduleFlush();
    });
  }

  /**
   * Returns direct publication member tables from `pg_publication_rel`
   * (without expanding partitioned tables into child partitions).
   */
  async getPublicationTables(): Promise<
    Array<{ oid: number; schema: string; table: string; replicaIdentity: string }>
  > {
    if (!this.databaseUrl) return [];
    return this.withClient((client) => this.queryPublicationTables(client));
  }

  private flushScheduled = false;

  async close(): Promise<void> {
    this.closed = true;
    this.flushScheduled = false;
    if (this.lockRetryTimer) {
      clearTimeout(this.lockRetryTimer);
      this.lockRetryTimer = null;
    }
    if (this.debounceTimer) {
      clearTimeout(this.debounceTimer);
      this.debounceTimer = null;
    }
    if (this.microtaskScheduled) {
      this.microtaskScheduled = false;
      this.microtaskGeneration++;
    }
    const waiters = this.pendingWaiters.splice(0, this.pendingWaiters.length);
    for (const w of waiters) {
      w.reject(new Error("PublicationManager closed"));
    }
    if (this.flushInFlight) {
      await this.flushInFlight.catch(() => {});
    }
  }

  private scheduleFlush(): void {
    if (this.closed) return;
    if (this.flushInFlight) {
      this.needsAnotherPass = true;
      return;
    }
    if (this.flushScheduled || this.debounceTimer || this.microtaskScheduled) {
      return;
    }
    this.flushScheduled = true;

    const gen = ++this.microtaskGeneration;
    const run = () => {
      if (!this.flushScheduled || this.microtaskGeneration !== gen) return;
      this.debounceTimer = null;
      this.microtaskScheduled = false;
      this.flushScheduled = false;
      if (this.closed) return;
      this.flushInFlight = this.executeFlushPass().finally(() => {
        this.flushInFlight = null;
        if (!this.closed && (this.needsAnotherPass || this.pendingWaiters.length > 0)) {
          this.needsAnotherPass = false;
          this.scheduleFlush();
        }
      });
    };

    if (this.updateDebounceTimeoutMs <= 0) {
      this.microtaskScheduled = true;
      queueMicrotask(run);
    } else {
      this.debounceTimer = setTimeout(run, this.updateDebounceTimeoutMs);
    }
  }

  private async executeFlushPass(): Promise<void> {
    const batchWaiters = this.pendingWaiters.splice(0, this.pendingWaiters.length);
    const activeWaiters: PendingWaiter[] = [];
    for (const w of batchWaiters) {
      if (w.removedBeforeUpdate) {
        w.reject(new Error("Shape removed before updating publication"));
      } else {
        activeWaiters.push(w);
      }
    }

    const desiredMap = new Map<string, PublishedRelation>();
    for (const [k, v] of this.relationRefs.entries()) {
      desiredMap.set(k, v.rel);
    }
    for (const k of this.inheritedByCache.keys()) {
      if (!desiredMap.has(k)) this.inheritedByCache.delete(k);
    }

    this.options.onConfigureCast?.(Array.from(desiredMap.values()));

    try {
      await this.withClient(async (client) => {
        const status = await this.queryPublicationStatus(client);
        if (!status) {
          const err = new DbConfigurationError(
            "publication_missing",
            `Publication ${quoteIdent(this.publicationName)} not found in the database`
          );
          if (!this.manualTablePublishing) {
            await this.options.onConnectionSubsystemRestart?.();
          }
          throw err;
        }

        if (!status.publishesAllOperations) {
          const err = new DbConfigurationError(
            "publication_missing_operations",
            `Publication ${quoteIdent(this.publicationName)} does not publish all required operations: INSERT, UPDATE, DELETE, TRUNCATE`
          );
          if (!this.manualTablePublishing) {
            await this.options.onConnectionSubsystemRestart?.();
          }
          throw err;
        }

        for (const w of activeWaiters) {
          if (w.selectsGeneratedColumns && !status.publishesGeneratedColumns) {
            throw new DbConfigurationError(
              "does_not_publish_generated_columns",
              `Publication ${quoteIdent(this.publicationName)} does not publish generated columns`
            );
          }
        }

        // 1. Batch-check all desired relations (existence, rename, and current relreplident) in 1 query
        const toInvalidate = new Map<string, PublishedRelation>();
        const replIdentByKey = new Map<string, string>();
        // Tables that inherit from a desired table (not partitions), by the parent's key.
        const inheritedByKey = new Map<string, PublishedRelation[]>();
        // Tables the server must not publish: doing so could make the application's own
        // UPDATE or DELETE fail, or leave shapes missing rows they should have (#110).
        const toRefuse = new Map<
          string,
          { rel: PublishedRelation; error: DbConfigurationError }
        >();
        // Registrations refused on their own, while the table stays for the others.
        const perHandleErrors = new Map<string, Error>();
        // Inheritance parents left for the next pass: every registration still on them
        // arrived after this pass began, and is judged with its own waiter.
        const toDefer = new Set<string>();
        if (desiredMap.size > 0) {
          const uniqueOids = new Set<number>();
          for (const r of desiredMap.values()) {
            if (!Number.isInteger(r.oid) || r.oid < 0 || r.oid > 0xffff_ffff) {
              throw new Error(`Invalid PostgreSQL relation OID: ${String(r.oid)}`);
            }
            uniqueOids.add(r.oid);
          }
          const oidList = Array.from(uniqueOids).join(", ");
          // Besides existence and replica identity, read what decides whether publishing
          // the table could make the application's own UPDATE and DELETE fail (#110):
          // its kind, whether it has a primary key, and the tables that inherit from it
          // (not partitions: a partitioned table publishes its partitions by itself).
          const checkRes = await this.execSql(
            client,
            `SELECT pc.oid AS oid, pn.nspname AS schema, pc.relname AS table, pc.relreplident AS replident,
                    pc.relkind AS relkind,
                    EXISTS (SELECT 1 FROM pg_index pi WHERE pi.indrelid = pc.oid AND pi.indisprimary) AS has_pk,
                    COALESCE((
                      SELECT json_agg(json_build_array(ch.oid, chn.nspname, ch.relname) ORDER BY ch.oid)
                      FROM pg_inherits inh
                      JOIN pg_class ch ON ch.oid = inh.inhrelid
                      JOIN pg_namespace chn ON chn.oid = ch.relnamespace
                      WHERE inh.inhparent = pc.oid AND NOT ch.relispartition
                    ), '[]') AS inherited_by
             FROM pg_class pc
             JOIN pg_namespace pn ON pn.oid = pc.relnamespace
             WHERE pc.oid IN (${oidList})`
          );
          // Read after the query: registrations can arrive while it runs.
          // Tables each shape registered, its `:part:` registrations included.
          const coverage = new Map<string, Set<string>>();
          for (const [h, rels] of this.handleRelations.entries()) {
            const base = baseHandle(h);
            let set = coverage.get(base);
            if (!set) coverage.set(base, (set = new Set()));
            for (const k of rels.keys()) set.add(k);
          }
          // Registrations made after this pass began wait for the next one, where their
          // own waiter is active. Judging them here would make them look like existing
          // consumers and refuse the table for the shapes that brought its children.
          const nextPassHandles = new Set(this.pendingWaiters.map((w) => w.handle));
          for (const w of activeWaiters) nextPassHandles.delete(w.handle);
          const byOid = new Map<
            number,
            {
              schema: string;
              table: string;
              replident: string;
              relkind?: string;
              hasPk: boolean;
              inheritedBy: PublishedRelation[];
            }
          >();
          for (const row of checkRes[0]?.rows ?? []) {
            byOid.set(Number(row.oid ?? "0"), {
              schema: row.schema ?? "",
              table: row.table ?? "",
              replident: row.replident ?? "d",
              ...(row.relkind ? { relkind: row.relkind } : {}),
              hasPk: row.has_pk === "t" || row.has_pk === "true",
              inheritedBy: parseInheritedBy(row.inherited_by),
            });
          }
          for (const [k, rel] of desiredMap.entries()) {
            const found = byOid.get(rel.oid);
            if (!found || found.schema !== rel.schema || found.table !== rel.table) {
              toInvalidate.set(k, rel);
            } else {
              replIdentByKey.set(k, found.replident);
              if (found.inheritedBy.length > 0) {
                inheritedByKey.set(k, found.inheritedBy);
                this.inheritedByCache.set(k, found.inheritedBy);
              } else {
                this.inheritedByCache.delete(k);
              }
              let refusal = this.unsupportedTableError(rel, found.relkind, found.hasPk, []);
              if (!refusal && found.inheritedBy.length > 0) {
                // Each registration of the parent must bring its children itself (as
                // ShapeManager does with `<handle>:part:` registrations). A child that
                // another shape registered does not make this one right: its rows would
                // not reach it (a live query on the parent, say).
                const handles = Array.from(this.relationRefs.get(k)?.handles ?? []).filter(
                  (h) => !nextPassHandles.has(h)
                );
                if (handles.length === 0) {
                  // Only next-pass registrations are left: leave the table as it is.
                  toDefer.add(k);
                  inheritedByKey.delete(k);
                }
                const uncoveredBy = new Map<string, PublishedRelation[]>();
                for (const h of handles) {
                  const covered = coverage.get(baseHandle(h));
                  const missing = found.inheritedBy.filter(
                    (child) => !covered?.has(relKey(child))
                  );
                  if (missing.length > 0) uncoveredBy.set(h, missing);
                }
                if (uncoveredBy.size > 0) {
                  const missing = uncoveredBy.values().next().value!;
                  const error = this.unsupportedTableError(rel, found.relkind, true, missing)!;
                  const onlyNewHandles = Array.from(uncoveredBy.keys()).every((h) =>
                    activeWaiters.some((w) => w.handle === h)
                  );
                  if (uncoveredBy.size < handles.length && onlyNewHandles) {
                    // Only the registrations that asked in this pass are wrong: refuse
                    // them, and keep serving the shapes that brought the children.
                    for (const h of uncoveredBy.keys()) {
                      perHandleErrors.set(h, error);
                      this.evictHandle(h);
                    }
                  } else {
                    refusal = error;
                  }
                }
              }
              if (refusal) toRefuse.set(k, { rel, error: refusal });
            }
          }
        }

        // 2. Inspect current publication tables via pg_publication_rel
        const pubTables = await this.queryPublicationTables(client);
        const pubByKey = new Map<
          string,
          { oid: number; schema: string; table: string; replicaIdentity: string }
        >();
        for (const pt of pubTables) {
          pubByKey.set(`${pt.oid}:${pt.schema}.${pt.table}`, pt);
        }

        const toAdd = new Map<string, PublishedRelation>();
        const toConfigureReplica = new Map<string, PublishedRelation>();
        const toPreserve = new Set<string>();
        const toDrop: PublishedRelation[] = [];

        for (const [k, rel] of desiredMap.entries()) {
          if (toInvalidate.has(k) || toRefuse.has(k)) continue;
          if (toDefer.has(k) && !pubByKey.has(k)) continue;
          const inPub = pubByKey.get(k);
          if (!inPub) {
            toAdd.set(k, rel);
            const repl = replIdentByKey.get(k) ?? "d";
            if (repl !== "f") {
              toConfigureReplica.set(k, rel);
            }
          } else if (inPub.replicaIdentity !== "f") {
            toConfigureReplica.set(k, rel);
          } else {
            toPreserve.add(k);
            this.committedRelKeys.add(k);
          }
        }

        for (const [k, pt] of pubByKey.entries()) {
          if (!desiredMap.has(k) || toRefuse.has(k)) {
            toDrop.push({ oid: pt.oid, schema: pt.schema, table: pt.table });
          }
        }

        const perRelationErrors = new Map<string, Error>();
        const failedRelations: PublishedRelation[] = [];

        for (const [k, rel] of toInvalidate.entries()) {
          const sqlName = quoteIdent(formatSqlRelation(rel.schema, rel.table));
          perRelationErrors.set(
            k,
            new DbConfigurationError(
              "schema_changed",
              `Database table ${sqlName} has been dropped or renamed`
            )
          );
          failedRelations.push(rel);
          this.evictFailedRelation(k, perRelationErrors.get(k)!);
        }

        for (const [k, { rel, error }] of toRefuse.entries()) {
          perRelationErrors.set(k, error);
          failedRelations.push(rel);
          this.evictFailedRelation(k, error);
        }

        const canUpdate =
          status.canAlterPublication && !this.manualTablePublishing;

        if (!canUpdate) {
          for (const [k, rel] of toAdd.entries()) {
            const sqlName = quoteIdent(formatSqlRelation(rel.schema, rel.table));
            const tail = this.manualTablePublishing
              ? "the ELECTRIC_MANUAL_TABLE_PUBLISHING setting prevents Electric from adding it"
              : "Electric lacks privileges to add it";
            perRelationErrors.set(
              k,
              new DbConfigurationError(
                "relation_missing_from_publication",
                `Database table ${sqlName} is missing from the publication ${quoteIdent(
                  this.publicationName
                )} and ${tail}`
              )
            );
            failedRelations.push(rel);
            this.evictFailedRelation(k, perRelationErrors.get(k)!);
          }
          for (const [k, rel] of toConfigureReplica.entries()) {
            if (toAdd.has(k)) continue;
            const sqlName = quoteIdent(formatSqlRelation(rel.schema, rel.table));
            perRelationErrors.set(
              k,
              new DbConfigurationError(
                "misconfigured_replica_identity",
                `Database table ${sqlName} does not have its replica identity set to FULL`
              )
            );
            failedRelations.push(rel);
            this.evictFailedRelation(k, perRelationErrors.get(k)!);
          }
        } else {
          // Sort all relation actions deterministically by oid/name to prevent lock-order deadlocks
          type ActionItem = {
            kind: "add_and_configure" | "add" | "configure" | "drop";
            key: string;
            rel: PublishedRelation;
          };
          const actions: ActionItem[] = [];

          for (const [k, rel] of toAdd.entries()) {
            actions.push({
              kind: toConfigureReplica.has(k) ? "add_and_configure" : "add",
              key: k,
              rel,
            });
          }
          for (const [k, rel] of toConfigureReplica.entries()) {
            if (!toAdd.has(k)) {
              actions.push({ kind: "configure", key: k, rel });
            }
          }
          for (const rel of toDrop) {
            actions.push({ kind: "drop", key: relKey(rel), rel });
          }

          actions.sort((a, b) => a.key.localeCompare(b.key));

          for (const action of actions) {
            if (action.kind !== "drop" && !this.relationRefs.has(action.key)) {
              // Every shape that wanted this table was given up earlier in this pass
              // (one of its other tables failed): nothing to configure it for.
              continue;
            }
            // A table whose lock timed out a moment ago is not asked again until its
            // backoff ends: the request alone would queue the application's queries.
            const backoffError = this.lockBackoffError(action.key, action.rel);
            if (backoffError) {
              if (action.kind === "drop") {
                // Still published and still committed: a new shape on it is served as is.
                this.scheduleLockRetry(action.key);
              } else {
                perRelationErrors.set(action.key, backoffError);
                failedRelations.push(action.rel);
                this.evictFailedRelation(action.key, backoffError);
              }
              continue;
            }
            try {
              await this.executeRelationAction(client, action.kind, action.rel);
              this.lockBackoff.delete(action.key);
              if (action.kind === "drop") {
                this.committedRelKeys.delete(action.key);
              } else {
                this.committedRelKeys.add(action.key);
              }
            } catch (err) {
              let error = err instanceof Error ? err : new Error(String(err));
              if (isLockTimeoutError(err)) {
                // The transaction was rolled back: Postgres is exactly as before it.
                error = this.recordLockTimeout(action.key, action.rel, action.kind);
                if (action.kind === "drop") {
                  this.scheduleLockRetry(action.key);
                  continue;
                }
              }
              perRelationErrors.set(action.key, error);
              if (action.kind !== "drop") {
                failedRelations.push(action.rel);
                this.evictFailedRelation(action.key, error);
              }
            }
          }
        }

        // A table that others inherit from is only right while every one of them is
        // published with it (each with its replica identity). One that could not be
        // configured in this pass takes the parent down with it, until nothing changes.
        for (let changed = true; changed; ) {
          changed = false;
          for (const [k, children] of inheritedByKey.entries()) {
            if (!this.relationRefs.has(k)) continue;
            const missing = children.find((child) => !this.committedRelKeys.has(relKey(child)));
            if (!missing) continue;
            const rel = desiredMap.get(k)!;
            const error =
              perRelationErrors.get(relKey(missing)) ??
              this.unsupportedTableError(rel, undefined, true, [missing])!;
            const wasPublished = this.committedRelKeys.has(k) || pubByKey.has(k);
            perRelationErrors.set(k, error);
            failedRelations.push(rel);
            this.evictFailedRelation(k, error);
            // Leave the publication on the next pass, as any other table no shape needs.
            if (wasPublished) this.needsAnotherPass = true;
            changed = true;
          }
        }

        if (failedRelations.length > 0) {
          await this.options.onRemoveShapesForRelations?.(failedRelations);
        }

        // Settle waiters per-relation so healthy tables succeed even when another table failed
        for (const w of activeWaiters) {
          let firstErr: Error | null = perHandleErrors.get(w.handle) ?? null;
          for (const k of firstErr ? [] : w.relKeys) {
            const err = perRelationErrors.get(k);
            if (err) {
              firstErr = err;
              break;
            }
          }
          if (!firstErr) {
            // Only a table that is in the publication (and FULL) by now is ready. One
            // given up during this pass, or never configured, must not report success.
            const missing = w.relKeys.find((k) => !this.committedRelKeys.has(k));
            if (missing !== undefined) {
              firstErr =
                this.lockBackoffError(missing) ??
                new Error("Shape removed before updating publication");
            }
          }
          if (firstErr) {
            w.reject(firstErr);
          } else {
            w.resolve();
          }
        }
      });
    } catch (globalErr) {
      const error =
        globalErr instanceof Error ? globalErr : new Error(String(globalErr));
      for (const w of activeWaiters) {
        w.reject(error);
      }
    }
  }

  /**
   * Refuses a table whose publication could make the application's own statements fail
   * (#110), or null when it can be published. Postgres refuses an UPDATE or DELETE on a
   * published table that has no replica identity (55000), and these tables would have one:
   *
   * - A partitioned table without a primary key. Postgres publishes every partition of a
   *   published partitioned table, including partitions created later, and a new partition
   *   gets no replica identity of its own (the server only sets one on the partitions that
   *   exist when it configures the table). With a primary key, each partition has it.
   * - A table that other tables inherit from, while those tables are not registered with
   *   it. The parent's rows include theirs, so serving it without them would be wrong, and
   *   publishing them unconfigured would break the application's writes to them.
   */
  private unsupportedTableError(
    rel: PublishedRelation,
    relkind: string | undefined,
    hasPk: boolean,
    unregisteredChildren: PublishedRelation[]
  ): DbConfigurationError | null {
    const name = formatSqlRelation(rel.schema, rel.table);
    if (relkind === "p" && !hasPk) {
      return new DbConfigurationError(
        "unsupported_table",
        `Table ${name} is partitioned and has no primary key, so it cannot be synced: Postgres publishes every partition of it, partitions created later would have no replica identity, and Postgres would then refuse UPDATE and DELETE on them. Add a primary key to ${name}, or sync its partitions one by one.`
      );
    }
    if (unregisteredChildren.length > 0) {
      const names = unregisteredChildren
        .slice(0, 5)
        .map((c) => formatSqlRelation(c.schema, c.table))
        .join(", ");
      const more = unregisteredChildren.length > 5 ? `, and ${unregisteredChildren.length - 5} more` : "";
      return new DbConfigurationError(
        "unsupported_table",
        `Table ${name} cannot be synced: other tables inherit from it (${names}${more}) and their rows cannot be synced with it. Sync each table on its own.`
      );
    }
    return null;
  }

  /**
   * Forgets a table that could not be configured, with every shape handle that needed it.
   * Those handles also release their other tables (so a table only they used leaves the
   * publication on the next pass), and waiters queued for the next pass on this table
   * are rejected now: by then nothing would be left to configure it for, and they must
   * not resolve as if it were published.
   */
  private evictFailedRelation(key: string, error: Error): void {
    this.committedRelKeys.delete(key);
    const ref = this.relationRefs.get(key);
    this.relationRefs.delete(key);
    if (ref) {
      for (const h of ref.handles) {
        const rels = this.handleRelations.get(h);
        this.handleRelations.delete(h);
        for (const other of rels?.keys() ?? []) {
          if (other === key) continue;
          const otherRef = this.relationRefs.get(other);
          if (!otherRef) continue;
          otherRef.handles.delete(h);
          if (otherRef.handles.size === 0) {
            this.relationRefs.delete(other);
            if (this.committedRelKeys.has(other)) this.needsAnotherPass = true;
          }
        }
      }
    }
    if (this.pendingWaiters.some((w) => w.relKeys.includes(key))) {
      const remaining: PendingWaiter[] = [];
      for (const w of this.pendingWaiters) {
        if (w.relKeys.includes(key)) {
          w.reject(error);
        } else {
          remaining.push(w);
        }
      }
      this.pendingWaiters = remaining;
    }
  }

  /** Forgets one registration; a table no other registration needs leaves on a later pass. */
  private evictHandle(handle: string): void {
    const rels = this.handleRelations.get(handle);
    this.handleRelations.delete(handle);
    for (const k of rels?.keys() ?? []) {
      const ref = this.relationRefs.get(k);
      if (!ref) continue;
      ref.handles.delete(handle);
      if (ref.handles.size === 0) {
        this.relationRefs.delete(k);
        if (this.committedRelKeys.has(k)) this.needsAnotherPass = true;
      }
    }
  }

  /** The error for a table still in its lock backoff, or null when it may be tried now. */
  private lockBackoffError(
    key: string,
    rel?: PublishedRelation
  ): DbConfigurationError | null {
    const entry = this.lockBackoff.get(key);
    if (!entry) return null;
    const now = Date.now();
    if (entry.retryAt <= now) {
      if (now - entry.lastFailureAt > LOCK_BACKOFF_RESET_MS) {
        this.lockBackoff.delete(key);
      }
      return null;
    }
    return this.lockTimeoutError(key, rel, entry.retryAt - now);
  }

  private recordLockTimeout(
    key: string,
    rel: PublishedRelation,
    kind: "add_and_configure" | "add" | "configure" | "drop"
  ): DbConfigurationError {
    const now = Date.now();
    const prev = this.lockBackoff.get(key);
    const failures =
      prev && now - prev.lastFailureAt <= LOCK_BACKOFF_RESET_MS
        ? Math.min(prev.failures + 1, 32)
        : 1;
    const waitMs = Math.min(
      this.lockBackoffMaxMs,
      this.lockBackoffMs * 2 ** (failures - 1)
    );
    this.lockBackoff.set(key, {
      retryAt: now + waitMs,
      failures,
      lastFailureAt: now,
    });
    console.warn(
      JSON.stringify({
        level: "warn",
        msg:
          kind === "drop"
            ? "table is locked by another session; removing it from the publication is postponed"
            : "table is locked by another session; adding it to the publication is postponed",
        table: `${rel.schema}.${rel.table}`,
        lockTimeoutMs: this.lockTimeoutMs,
        retryInMs: waitMs,
        consecutiveTimeouts: failures,
      })
    );
    return this.lockTimeoutError(key, rel, waitMs);
  }

  private lockTimeoutError(
    key: string,
    rel: PublishedRelation | undefined,
    retryAfterMs: number
  ): DbConfigurationError {
    const name = rel
      ? formatSqlRelation(rel.schema, rel.table)
      : key.slice(key.indexOf(":") + 1);
    const seconds = Math.max(1, Math.ceil(retryAfterMs / 1000));
    return new DbConfigurationError(
      "table_lock_timeout",
      `Table ${name} is in use by another database session that holds a conflicting lock, so it cannot be prepared for sync yet; retry in ${seconds} s`,
      retryAfterMs
    );
  }

  /** Runs another pass once `key`'s backoff ends (for a postponed drop, which no request retries). */
  private scheduleLockRetry(key: string): void {
    if (this.closed) return;
    const entry = this.lockBackoff.get(key);
    const delayMs = Math.max(50, (entry?.retryAt ?? Date.now()) - Date.now() + 10);
    if (this.lockRetryTimer) return;
    this.lockRetryTimer = setTimeout(() => {
      this.lockRetryTimer = null;
      this.scheduleFlush();
    }, delayMs);
    this.lockRetryTimer.unref?.();
  }

  private async executeRelationAction(
    client: PostgresWireClient,
    kind: "add_and_configure" | "add" | "configure" | "drop",
    rel: PublishedRelation
  ): Promise<void> {
    const sqlTable = formatSqlRelation(rel.schema, rel.table);

    if (
      (kind === "add" || kind === "add_and_configure") &&
      this.options.overrideAddTableToPublication
    ) {
      await this.options.overrideAddTableToPublication(this.publicationName, rel);
      if (kind === "add_and_configure") {
        await this.execSetReplicaIdentityFull(client, sqlTable);
      }
      return;
    }

    await this.execSql(client, "BEGIN");
    try {
      if (this.lockTimeoutMs > 0) {
        // Postgres queues every later lock request on the table behind a waiting one, so
        // while this transaction waits the application's own queries on the table wait
        // too. Give up quickly instead; the caller backs off and the client retries.
        await this.execSql(
          client,
          `SET LOCAL lock_timeout = '${Math.ceil(this.lockTimeoutMs)}ms'`
        );
      }
      if (kind !== "drop") {
        // Take the strongest lock this transaction needs on the table up front, so it
        // waits (and can time out) once, not once per statement. SHARE ROW EXCLUSIVE
        // covers ALTER PUBLICATION (SHARE UPDATE EXCLUSIVE) and the SHARE lock below;
        // REPLICA IDENTITY needs ACCESS EXCLUSIVE. Writers already running finish first.
        const mode = kind === "add" ? "SHARE ROW EXCLUSIVE" : "ACCESS EXCLUSIVE";
        await this.execSql(client, `LOCK TABLE ONLY ${sqlTable} IN ${mode} MODE`);
      }
      if (kind === "add" || kind === "add_and_configure") {
        const added = await this.execAlterPublicationTable(
          client,
          "ADD",
          sqlTable
        );
        if (added === "ok") {
          // Close the logical decoding visibility gap for in-flight writers (`LOCK TABLE ... IN SHARE MODE`)
          await this.execSql(client, `LOCK TABLE ${sqlTable} IN SHARE MODE`);
        }
      }

      if (kind === "configure" || kind === "add_and_configure") {
        await this.execSetReplicaIdentityFull(client, sqlTable);
      }

      if (kind === "drop") {
        await this.execAlterPublicationTable(client, "DROP", sqlTable);
      }

      await this.execSql(client, "COMMIT");
    } catch (err) {
      await client.query("ROLLBACK").catch(() => {});
      throw err;
    }
  }

  private async execAlterPublicationTable(
    client: PostgresWireClient,
    op: "ADD" | "DROP",
    sqlTable: string
  ): Promise<"ok" | "noop"> {
    // ONLY: without it Postgres also adds (or drops) every table that inherits from this
    // one, published with whatever replica identity it has (#110). Partitions are not
    // affected: a published partitioned table publishes them either way.
    const sql = `ALTER PUBLICATION ${quoteIdent(this.publicationName)} ${op} TABLE ONLY ${sqlTable}`;
    this.options.onAlterPublication?.(sql);

    await this.execSql(client, "SAVEPOINT before_publication");
    try {
      await this.execSql(client, sql);
      await this.execSql(client, "RELEASE SAVEPOINT before_publication");
      return "ok";
    } catch (err) {
      await this.execSql(client, "ROLLBACK TO SAVEPOINT before_publication").catch(() => {});
      await this.execSql(client, "RELEASE SAVEPOINT before_publication").catch(() => {});
      const msg = err instanceof Error ? err.message : String(err);
      if (op === "ADD" && (msg.includes("42710") || msg.toLowerCase().includes("already member"))) {
        return "noop";
      }
      if (op === "DROP" && (msg.includes("42704") || msg.toLowerCase().includes("not part of"))) {
        return "noop";
      }
      throw err;
    }
  }

  private async execSetReplicaIdentityFull(
    client: PostgresWireClient,
    sqlTable: string
  ): Promise<void> {
    const sql = `ALTER TABLE ${sqlTable} REPLICA IDENTITY FULL`;
    this.options.onAlterTable?.(sql);

    await this.execSql(client, "SAVEPOINT before_replica");
    try {
      await this.execSql(client, sql);
      await this.execSql(client, "RELEASE SAVEPOINT before_replica");
    } catch (err) {
      await this.execSql(client, "ROLLBACK TO SAVEPOINT before_replica").catch(() => {});
      await this.execSql(client, "RELEASE SAVEPOINT before_replica").catch(() => {});
      throw err;
    }
  }

  private async queryPublicationStatus(
    client: PostgresWireClient
  ): Promise<PublicationStatus | null> {
    const sql = `
      SELECT
        (pg_get_userbyid(p.pubowner) = current_role
          OR COALESCE((SELECT rolsuper FROM pg_roles WHERE rolname = current_user), false)) AS can_alter_publication,
        (p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate) AS publishes_all_operations,
        CASE WHEN current_setting('server_version_num')::int >= 180000
          THEN (to_jsonb(p) ->> 'pubgencols') = 's'
          ELSE FALSE
        END AS publishes_generated_columns
      FROM pg_publication p
      WHERE p.pubname = ${quoteLiteral(this.publicationName)}
    `;
    const res = await this.execSql(client, sql);
    const row = res[0]?.rows[0];
    if (!row) return null;
    return {
      canAlterPublication:
        row.can_alter_publication === "t" || row.can_alter_publication === "true",
      publishesAllOperations:
        row.publishes_all_operations === "t" ||
        row.publishes_all_operations === "true",
      publishesGeneratedColumns:
        row.publishes_generated_columns === "t" ||
        row.publishes_generated_columns === "true",
    };
  }

  private async queryPublicationTables(
    client: PostgresWireClient
  ): Promise<
    Array<{ oid: number; schema: string; table: string; replicaIdentity: string }>
  > {
    const sql = `
      SELECT
        pc.oid AS oid,
        pn.nspname AS schema,
        pc.relname AS table,
        pc.relreplident AS replident
      FROM pg_publication_rel ppr
      JOIN pg_publication pp ON ppr.prpubid = pp.oid
      JOIN pg_class pc ON pc.oid = ppr.prrelid
      JOIN pg_namespace pn ON pc.relnamespace = pn.oid
      WHERE pp.pubname = ${quoteLiteral(this.publicationName)}
      ORDER BY pn.nspname, pc.relname
    `;
    const res = await this.execSql(client, sql);
    return (res[0]?.rows ?? []).map((r) => ({
      oid: Number(r.oid ?? "0"),
      schema: r.schema ?? "public",
      table: r.table ?? "",
      replicaIdentity: r.replident ?? "d",
    }));
  }

  private async execSql(
    client: PostgresWireClient,
    sql: string
  ): Promise<PgQueryResult[]> {
    return client.query(sql);
  }

  private async withClient<T>(
    fn: (client: PostgresWireClient) => Promise<T>
  ): Promise<T> {
    const client = PostgresWireClient.fromUrl(
      this.databaseUrl!,
      false,
      this.pgStreamFactory
    );
    await client.connect();
    try {
      if (this.options.role) {
        await client.query(`SET ROLE ${quoteIdent(this.options.role)}`);
      }
      return await fn(client);
    } finally {
      await client.close();
    }
  }
}
