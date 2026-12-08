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
  // Bumped to cancel a flush that is already queued (#30): a queued run with an older
  // generation returns without doing anything.
  private microtaskGeneration = 0;
  private flushInFlight: Promise<void> | null = null;
  // True while a zero-debounce flush is queued as a microtask, so that every
  // addShape() in the same tick (e.g. restoring N shapes at startup) shares
  // one flush pass instead of each opening its own connection.
  private flushQueued = false;
  private needsAnotherPass = false;
  private restorePromise: Promise<void> = Promise.resolve();
  private closed = false;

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
      if (allCommitted && !this.flushPending() && !opts?.selectsGeneratedColumns) {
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
    if (allAlreadyCommitted && !this.flushPending()) {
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
        if (this.flushQueued) {
          this.flushQueued = false;
          this.microtaskGeneration++;
        }
        // The cancelled flush will never run, so nothing else clears this flag (#24).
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
    if (this.flushQueued) {
      this.flushQueued = false;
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

  private flushPending(): boolean {
    return this.debounceTimer !== null || this.flushQueued || this.flushInFlight !== null;
  }

  private scheduleFlush(): void {
    if (this.closed) return;
    if (this.flushInFlight) {
      this.needsAnotherPass = true;
      return;
    }
    // #24, #15 and #30 each guard the same-tick double flush; one queued-flush flag covers all three.
    if (this.flushScheduled || this.debounceTimer || this.flushQueued) {
      return;
    }
    this.flushScheduled = true;

    const gen = ++this.microtaskGeneration;
    const run = () => {
      if (this.microtaskGeneration !== gen) return;
      this.debounceTimer = null;
      this.flushScheduled = false;
      this.flushQueued = false;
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
      this.flushQueued = true;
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
          const oidList = Array.from(desiredMap.values())
            .map((r) => Math.floor(r.oid))
            .join(", ");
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
