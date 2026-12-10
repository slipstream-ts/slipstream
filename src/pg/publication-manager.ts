/**
 * Automatic PostgreSQL `PUBLICATION` and `REPLICA IDENTITY FULL` manager.
 *
 * Aligned 1:1 with `Electric.Replication.PublicationManager`,
 * `Electric.Replication.PublicationManager.Configurator`,
 * `Electric.Replication.PublicationManager.RelationTracker`, and
 * `Electric.Postgres.Configuration`.
 */

import {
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
  | "table_lock_timeout";

export class DbConfigurationError extends Error {
  public readonly type: DbConfigErrorType;

  constructor(type: DbConfigErrorType, message: string) {
    super(message);
    this.name = "DbConfigurationError";
    this.type = type;
  }
}

export interface PublicationStatus {
  canAlterPublication: boolean;
  publishesAllOperations: boolean;
  publishesGeneratedColumns: boolean;
}

/** What `verifyPublication()` found wrong with one table the publication must carry. */
export type PublishedRelationProblem = "not_member" | "filtered" | "replica_identity";

/** The publication as `verifyPublication()` reads it. */
export interface PublicationInspection {
  /** The publication does not exist under our name (dropped or renamed). */
  missing: boolean;
  /** It does not publish all of INSERT, UPDATE, DELETE and TRUNCATE. */
  missingOperations: boolean;
  /** `FOR ALL TABLES`: every table is a member and none can carry a filter. */
  allTables: boolean;
  /** Tables that are not carried the way shapes need them, with the current replica identity. */
  relations: Array<{
    rel: PublishedRelation;
    problems: PublishedRelationProblem[];
    replicaIdentity: string;
  }>;
}

/** What `verifyPublication()` found and did. */
export interface PublicationRepair {
  /** The publication did not exist under our name when it was checked. */
  missing: boolean;
  /** The publication was missing and has been created again with its tables. */
  recreated: boolean;
  /** One line per problem found. Empty when the publication is as it should be. */
  problems: string[];
  /** Problems that are still there: repair is off, not allowed, or failed. */
  unrepaired: string[];
  /**
   * Tables whose changes may have been lost or altered while the problem stood: what was
   * built on them must start over. (All of them when the publication was recreated.)
   */
  stale: PublishedRelation[];
}

export interface PublicationManagerOptions {
  databaseUrl?: string;
  pgStreamFactory?: () => PgTransportStream | Promise<PgTransportStream>;
  publicationName: string;
  manualTablePublishing?: boolean;
  updateDebounceTimeoutMs?: number;
  role?: string;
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

  private pendingWaiters: PendingWaiter[] = [];
  private debounceTimer: ReturnType<typeof setTimeout> | null = null;
  private microtaskScheduled = false;
  private microtaskGeneration = 0;
  private flushInFlight: Promise<void> | null = null;
  private needsAnotherPass = false;
  private restorePromise: Promise<void> = Promise.resolve();
  private closed = false;
  /** Serialises flush passes with `verifyPublication()`: both change the publication. */
  private exclusiveTail: Promise<unknown> = Promise.resolve();

  constructor(options: PublicationManagerOptions) {
    this.publicationName = options.publicationName;
    this.databaseUrl = options.databaseUrl;
    this.pgStreamFactory = options.pgStreamFactory;
    this.manualTablePublishing = options.manualTablePublishing ?? false;
    this.updateDebounceTimeoutMs = options.updateDebounceTimeoutMs ?? 0;
    this.options = options;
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
      this.flushInFlight = this.exclusive(() => this.executeFlushPass()).finally(() => {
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
        if (desiredMap.size > 0) {
          const uniqueOids = new Set<number>();
          for (const r of desiredMap.values()) {
            if (!Number.isInteger(r.oid) || r.oid < 0 || r.oid > 0xffff_ffff) {
              throw new Error(`Invalid PostgreSQL relation OID: ${String(r.oid)}`);
            }
            uniqueOids.add(r.oid);
          }
          const oidList = Array.from(uniqueOids).join(", ");
          const checkRes = await this.execSql(
            client,
            `SELECT pc.oid AS oid, pn.nspname AS schema, pc.relname AS table, pc.relreplident AS replident
             FROM pg_class pc
             JOIN pg_namespace pn ON pn.oid = pc.relnamespace
             WHERE pc.oid IN (${oidList})`
          );
          const byOid = new Map<
            number,
            { schema: string; table: string; replident: string }
          >();
          for (const row of checkRes[0]?.rows ?? []) {
            byOid.set(Number(row.oid ?? "0"), {
              schema: row.schema ?? "",
              table: row.table ?? "",
              replident: row.replident ?? "d",
            });
          }
          for (const [k, rel] of desiredMap.entries()) {
            const found = byOid.get(rel.oid);
            if (!found || found.schema !== rel.schema || found.table !== rel.table) {
              toInvalidate.set(k, rel);
            } else {
              replIdentByKey.set(k, found.replident);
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
          if (toInvalidate.has(k)) continue;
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
          if (!desiredMap.has(k)) {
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
          this.evictFailedRelation(k);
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
            this.evictFailedRelation(k);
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
            this.evictFailedRelation(k);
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
            try {
              await this.executeRelationAction(client, action.kind, action.rel);
              if (action.kind === "drop") {
                this.committedRelKeys.delete(action.key);
              } else {
                this.committedRelKeys.add(action.key);
              }
            } catch (err) {
              const error = err instanceof Error ? err : new Error(String(err));
              perRelationErrors.set(action.key, error);
              if (action.kind !== "drop") {
                failedRelations.push(action.rel);
                this.evictFailedRelation(action.key);
              }
            }
          }
        }

        if (failedRelations.length > 0) {
          await this.options.onRemoveShapesForRelations?.(failedRelations);
        }

        // Settle waiters per-relation so healthy tables succeed even when another table failed
        for (const w of activeWaiters) {
          let firstErr: Error | null = null;
          for (const k of w.relKeys) {
            const err = perRelationErrors.get(k);
            if (err) {
              firstErr = err;
              break;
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
   * Checks that the publication still carries every table the server serves from, the way
   * it was set up: it exists under our name, publishes INSERT, UPDATE, DELETE and
   * TRUNCATE, each table is a member without a row filter or column list, and each has
   * REPLICA IDENTITY FULL. Postgres announces none of these changes on the replication
   * stream, and each one makes it send less than the server expects.
   *
   * Whatever is wrong is put right (unless table publishing is manual or the role may not
   * alter the publication), and the result names the tables whose changes may have been
   * lost meanwhile. The caller must drop what was built on them; when the publication had
   * to be created again, the replication slot must start over too, because Postgres 17 and
   * older cannot decode changes written while it was missing (and 18 skips them).
   *
   * `read` runs the read-only check (one round trip) on a connection the caller keeps
   * open; a connection is opened only to repair. Runs exclusively with flush passes.
   */
  async verifyPublication(
    read?: (sql: string) => Promise<PgQueryResult[]>
  ): Promise<PublicationRepair> {
    const nothing: PublicationRepair = { missing: false, recreated: false, problems: [], unrepaired: [], stale: [] };
    if (!this.databaseUrl || this.closed) return nothing;
    return this.exclusive(async () => {
      if (this.closed) return nothing;
      // Only tables a finished flush put in the publication: the others are on their way
      // in, and the flush that adds them checks them itself.
      const carried: PublishedRelation[] = [];
      for (const [k, ref] of this.relationRefs) {
        if (this.committedRelKeys.has(k)) carried.push(ref.rel);
      }
      const sql = publicationCheckQuery(
        this.publicationName,
        carried.map((r) => r.oid)
      );
      const results = read
        ? await read(sql)
        : await this.withClient((client) => client.query(sql));
      const found = inspectPublication(results, carried);
      const problems = describePublicationProblems(found, this.publicationName);
      if (problems.length === 0) return nothing;

      const repair: PublicationRepair = { missing: found.missing, recreated: false, problems, unrepaired: [], stale: [] };
      if (found.missing) {
        repair.stale = this.allRelations();
      } else {
        const stale = new Map<string, PublishedRelation>();
        if (found.missingOperations) {
          for (const rel of this.allRelations()) stale.set(relKey(rel), rel);
        }
        for (const r of found.relations) stale.set(relKey(r.rel), r.rel);
        repair.stale = [...stale.values()];
      }

      if (this.manualTablePublishing) {
        repair.unrepaired = [
          ...problems.map((p) => `${p} (ELECTRIC_MANUAL_TABLE_PUBLISHING is set)`),
        ];
        return repair;
      }

      await this.withClient(async (client) => {
        // A table some long transaction holds must not stall the repair (and every flush
        // queued behind it): give up after a while and try again on the next check.
        await client.query("SET lock_timeout = '10s'");
        if (found.missing) {
          await this.recreatePublication(client, carried, repair);
          return;
        }
        const status = await this.queryPublicationStatus(client);
        if (!status) {
          repair.unrepaired.push(`publication ${quoteIdent(this.publicationName)} disappeared during the repair`);
          return;
        }
        if (!status.canAlterPublication) {
          repair.unrepaired.push(
            ...problems.map((p) => `${p} (the server's role does not own the publication)`)
          );
          return;
        }
        if (found.missingOperations) {
          try {
            const alter = `ALTER PUBLICATION ${quoteIdent(this.publicationName)} SET (publish = 'insert, update, delete, truncate')`;
            this.options.onAlterPublication?.(alter);
            await client.query(alter);
          } catch (err) {
            repair.unrepaired.push(`publish operations: ${errorText(err)}`);
          }
        }
        for (const { rel, problems: relProblems, replicaIdentity } of found.relations) {
          const sqlTable = formatSqlRelation(rel.schema, rel.table);
          try {
            if (found.allTables) {
              if (relProblems.includes("replica_identity")) {
                await this.executeRelationAction(client, "configure", rel);
              }
            } else if (relProblems.includes("filtered")) {
              await this.execSql(client, "BEGIN");
              try {
                await this.execAlterPublicationTable(client, "DROP", sqlTable);
                await this.execAlterPublicationTable(client, "ADD", sqlTable);
                await this.execSql(client, `LOCK TABLE ${sqlTable} IN SHARE MODE`);
                if (replicaIdentity !== "f") {
                  await this.execSetReplicaIdentityFull(client, sqlTable);
                }
                await this.execSql(client, "COMMIT");
              } catch (err) {
                await client.query("ROLLBACK").catch(() => {});
                throw err;
              }
            } else if (relProblems.includes("not_member")) {
              await this.executeRelationAction(
                client,
                replicaIdentity === "f" ? "add" : "add_and_configure",
                rel
              );
            } else {
              await this.executeRelationAction(client, "configure", rel);
            }
          } catch (err) {
            // Not carried as it should be: a new shape on it goes through a flush again.
            this.committedRelKeys.delete(relKey(rel));
            repair.unrepaired.push(`${sqlTable}: ${errorText(err)}`);
          }
        }
      });
      return repair;
    });
  }

  /** Creates the missing publication again and puts back every table it carried. */
  private async recreatePublication(
    client: PostgresWireClient,
    carried: PublishedRelation[],
    repair: PublicationRepair
  ): Promise<void> {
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
    } catch (err) {
      const msg = errorText(err);
      if (!msg.includes("42710") && !msg.toLowerCase().includes("already exists")) {
        repair.unrepaired.push(`publication ${quoteIdent(this.publicationName)} could not be created: ${msg}`);
        return;
      }
    }
    repair.recreated = true;
    const replIdent = new Map<number, string>();
    if (carried.length > 0) {
      const res = await client.query(
        `SELECT oid::int8 AS oid, relreplident AS replident FROM pg_class WHERE oid IN (${carried
          .map((r) => r.oid)
          .join(", ")})`
      );
      for (const row of res[0]?.rows ?? []) replIdent.set(Number(row.oid), row.replident ?? "d");
    }
    for (const rel of carried) {
      const current = replIdent.get(rel.oid);
      if (current === undefined) continue; // dropped: the schema check takes care of it
      try {
        await this.executeRelationAction(client, current === "f" ? "add" : "add_and_configure", rel);
      } catch (err) {
        this.committedRelKeys.delete(relKey(rel));
        repair.unrepaired.push(`${formatSqlRelation(rel.schema, rel.table)}: ${errorText(err)}`);
      }
    }
  }

  private allRelations(): PublishedRelation[] {
    return [...this.relationRefs.values()].map((ref) => ref.rel);
  }

  /** Runs `fn` after every earlier flush pass or verification has finished. */
  private exclusive<T>(fn: () => Promise<T>): Promise<T> {
    const run = this.exclusiveTail.then(fn, fn);
    this.exclusiveTail = run.catch(() => {});
    return run;
  }

  private evictFailedRelation(key: string): void {
    this.committedRelKeys.delete(key);
    const ref = this.relationRefs.get(key);
    if (ref) {
      for (const h of ref.handles) {
        this.handleRelations.delete(h);
      }
      this.relationRefs.delete(key);
    }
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
    const sql = `ALTER PUBLICATION ${quoteIdent(this.publicationName)} ${op} TABLE ${sqlTable}`;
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

function errorText(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

/**
 * The read-only check behind `verifyPublication()`: the publication's own settings, then
 * (when there are tables) each table's membership, row filter or column list, and replica
 * identity. `prqual` (row filters) and `prattrs` (column lists) are read through `to_jsonb`
 * so that the query also runs on Postgres versions that do not have them.
 */
export function publicationCheckQuery(publicationName: string, oids: readonly number[]): string {
  for (const oid of oids) {
    if (!Number.isInteger(oid) || oid < 0 || oid > 0xffff_ffff) {
      throw new Error(`Invalid PostgreSQL relation OID: ${String(oid)}`);
    }
  }
  const pub = quoteLiteral(publicationName);
  let sql = `SELECT p.puballtables AS all_tables,
       (p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate) AS all_operations
     FROM pg_publication p WHERE p.pubname = ${pub}`;
  if (oids.length > 0) {
    sql += `;
    SELECT c.oid::int8 AS oid, n.nspname AS schema, c.relname AS table,
       c.relreplident AS replident,
       (r.prrelid IS NOT NULL) AS member,
       ((to_jsonb(r) ->> 'prqual') IS NOT NULL OR (to_jsonb(r) ->> 'prattrs') IS NOT NULL) AS filtered
     FROM pg_class c
     JOIN pg_namespace n ON n.oid = c.relnamespace
     LEFT JOIN pg_publication_rel r ON r.prrelid = c.oid
       AND r.prpubid = (SELECT oid FROM pg_publication WHERE pubname = ${pub})
     WHERE c.oid IN (${[...new Set(oids)].join(", ")})`;
  }
  return sql;
}

function isTrue(v: string | null | undefined): boolean {
  return v === "t" || v === "true";
}

/**
 * Compares the rows of `publicationCheckQuery` with the tables the publication must carry.
 * A table that no longer exists, or exists under another name, is left out: the schema
 * check drops what was built on it.
 */
export function inspectPublication(
  results: PgQueryResult[],
  carried: readonly PublishedRelation[]
): PublicationInspection {
  const selects = results.filter((r) => r.commandTag.startsWith("SELECT"));
  const pubRow = selects[0]?.rows[0];
  if (!pubRow) {
    return { missing: true, missingOperations: false, allTables: false, relations: [] };
  }
  const allTables = isTrue(pubRow.all_tables);
  const byOid = new Map<number, Record<string, string | null>>();
  for (const row of selects[1]?.rows ?? []) byOid.set(Number(row.oid), row);
  const relations: PublicationInspection["relations"] = [];
  for (const rel of carried) {
    const row = byOid.get(rel.oid);
    if (!row || row.schema !== rel.schema || row.table !== rel.table) continue;
    const problems: PublishedRelationProblem[] = [];
    if (!allTables && !isTrue(row.member)) problems.push("not_member");
    if (!allTables && isTrue(row.member) && isTrue(row.filtered)) problems.push("filtered");
    const replicaIdentity = row.replident ?? "d";
    if (replicaIdentity !== "f") problems.push("replica_identity");
    if (problems.length > 0) relations.push({ rel, problems, replicaIdentity });
  }
  return {
    missing: false,
    missingOperations: !isTrue(pubRow.all_operations),
    allTables,
    relations,
  };
}

/** One readable line per problem, for the log. */
export function describePublicationProblems(
  found: PublicationInspection,
  publicationName: string
): string[] {
  const pub = quoteIdent(publicationName);
  if (found.missing) return [`publication ${pub} does not exist (dropped or renamed)`];
  const lines: string[] = [];
  if (found.missingOperations) {
    lines.push(`publication ${pub} no longer publishes all of INSERT, UPDATE, DELETE and TRUNCATE`);
  }
  for (const { rel, problems } of found.relations) {
    const table = formatSqlRelation(rel.schema, rel.table);
    for (const p of problems) {
      if (p === "not_member") lines.push(`${table} was taken out of publication ${pub}`);
      if (p === "filtered") lines.push(`${table} has a row filter or column list in publication ${pub}`);
      if (p === "replica_identity") lines.push(`${table} no longer has REPLICA IDENTITY FULL`);
    }
  }
  return lines;
}
