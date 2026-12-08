/**
 * Registry and WAL router for join shapes.
 *
 * Join shapes live beside ordinary shapes: they share the replication stream and the publication,
 * but keep their logs in their own store and are created through `/v1/join`.
 *
 * With a store on disk, join shapes outlive the process. The next process plans each stored
 * shape again and reconciles it with one full query (`JoinShape.recover`), so clients keep their
 * handles and offsets across a restart.
 */

import { randomUUID } from "node:crypto";
import { extname } from "node:path";
import { ShapeValidationError } from "../engine/key.ts";
import type { ShapeInstance } from "../engine/shape-instance.ts";
import type { ShapeManager } from "../engine/shape-manager.ts";
import type { SchemaChangeEvent } from "../pg/ingestor.ts";
import { DbConfigurationError, type PublicationManager } from "../pg/publication-manager.ts";
import { PostgresQueryError } from "../pg/wire.ts";
import { isVisibleInSnapshot } from "../pg/xid.ts";
import type { ShapeLogStore, StoredShapeMeta } from "../storage/interface.ts";
import { SqliteShapeLogStore } from "../storage/sqlite.ts";
import type {
  CommittedTransaction,
  PgSnapshot,
  RelationInfo,
  ReplicaMode,
  ShapeDefinition,
  SnapshotProvider,
  WalChange,
} from "../types.ts";
import {
  JoinShape,
  JoinShapeInterrupted,
  joinRegistryKey,
  type JoinShapeDefinition,
  type JoinShapeHost,
  type JoinShapeSource,
} from "./join-shape.ts";
import { JoinPlan, tableKeyOf, type JoinTableCatalog } from "./plan.ts";
import { isPermanentQueryError, type JoinQueryRunner } from "./runner.ts";
import { JoinQueryError, parseJoinQuery, type JoinTableRef } from "./sql.ts";

export interface JoinShapeManagerOptions {
  runner: JoinQueryRunner;
  /** Used for catalog lookups, so join shapes describe columns exactly as ordinary shapes do. */
  snapshotProvider: SnapshotProvider;
  publicationManager?: PublicationManager;
  /** Log store for join shapes. Defaults to a SQLite store at `storePath`. */
  store?: ShapeLogStore;
  /** SQLite file for join shapes. Omitted or `:memory:` keeps them in memory. */
  storePath?: string;
  /**
   * Whether the store outlives this process, so shapes are kept at shutdown and picked up again
   * at start. Defaults to true for a `storePath` on disk and false otherwise.
   */
  persistent?: boolean;
  chunkBytesThreshold?: number;
  snapshotBatchSize?: number;
  stackId?: string;
  autoCompactThreshold?: number;
  autoCompactKeepTail?: number;
  /** Upper bound on live join shapes. Further distinct queries are refused. */
  maxShapes?: number;
  /** Upper bound on the rows of one join shape. Default 1,000,000. 0 means no limit. */
  maxRowsPerShape?: number;
  /**
   * How many changed rows and affected root rows a shape follows one by one. When a change
   * reaches further, the shape is compared against one full run of its query instead.
   * Default 50,000.
   */
  maxAffectedRoots?: number;
  onShapeError?: (handle: string, error: Error) => void;
}

type DmlChange = Exclude<WalChange, { kind: "truncate" }>;

/**
 * How many delivered transactions are remembered before Postgres is asked which of them
 * queries can see by now, and the most that are ever kept (reached only while that question
 * cannot be asked, for example with no connection left for queries).
 */
const CONFIRM_XIDS_AT = 4096;

/** Bounds of the request-text cache: entries, and characters over all of them. */
const MAX_REMEMBERED_REQUESTS = 2048;
const MAX_REMEMBERED_REQUEST_CHARS = 4 * 1024 * 1024;

const MAX_UNCONFIRMED_XIDS = 65_536;

/**
 * Where join shapes are stored for a server whose ordinary shapes live in `sqlitePath`: a file
 * of their own next to it, because the main store hands every shape it holds to `ShapeManager`.
 */
export function joinStorePathFor(sqlitePath: string | undefined): string {
  if (!sqlitePath || sqlitePath === ":memory:" || sqlitePath.startsWith("file:")) {
    return ":memory:";
  }
  const ext = extname(sqlitePath);
  return ext ? `${sqlitePath.slice(0, -ext.length)}.joins${ext}` : `${sqlitePath}.joins`;
}

function requestKey(
  sql: string,
  params: Record<string, unknown> | undefined,
  replica: ReplicaMode
): string {
  const sorted: Record<string, unknown> = {};
  for (const key of Object.keys(params ?? {}).sort()) sorted[key] = params![key];
  return `${replica}\u0000${sql}\u0000${JSON.stringify(sorted)}`;
}

/** Compares a table as the catalog described it with how the replication stream describes it. */
function sameLayout(
  planned: RelationInfo,
  generated: ReadonlySet<string>,
  observed: RelationInfo
): boolean {
  if (planned.schema !== observed.schema || planned.table !== observed.table) return false;
  const plannedColumns = planned.columns;
  let observedColumns = observed.columns;
  if (plannedColumns.length !== observedColumns.length) {
    // Generated columns are normally not replicated, so the stream does not list them.
    const withoutGenerated = plannedColumns.filter((c) => !generated.has(c.name));
    if (withoutGenerated.length !== observedColumns.length) return false;
    observedColumns = plannedColumns.map(
      (c) => observedColumns.find((o) => o.name === c.name) ?? c
    );
  }
  for (let i = 0; i < plannedColumns.length; i++) {
    const a = plannedColumns[i]!;
    const b = observedColumns[i]!;
    if (a.name !== b.name || a.typeOid !== b.typeOid || a.typeMod !== b.typeMod) return false;
  }
  return true;
}

/** The same check between two catalog reads, where the OID and the primary key are known too. */
function sameCatalogLayout(
  planned: RelationInfo,
  generated: ReadonlySet<string>,
  current: RelationInfo
): boolean {
  if (planned.oid !== current.oid || !sameLayout(planned, generated, current)) return false;
  const key = (rel: RelationInfo): string =>
    rel.columns
      .filter((c) => c.pkIndex !== undefined)
      .sort((a, b) => a.pkIndex! - b.pkIndex!)
      .map((c) => c.name)
      .join("\u0000");
  return key(planned) === key(current);
}

export class JoinShapeManager {
  readonly store: ShapeLogStore;
  private readonly runner: JoinQueryRunner;
  private readonly snapshotProvider: SnapshotProvider;
  private readonly publicationManager?: PublicationManager;
  private readonly maxShapes: number;
  private readonly onShapeError?: (handle: string, error: Error) => void;
  private readonly host: JoinShapeHost;
  private readonly ownsStore: boolean;
  private readonly persistent: boolean;

  /**
   * Transactions the replication stream delivered that no join query is known to include yet,
   * oldest first. See `JoinShapeHost.unconfirmedXids`. Almost always empty or a handful: every
   * join query reports its snapshot, and a transaction is visible within moments of its commit.
   */
  private unconfirmed: number[] = [];
  private confirmAt = CONFIRM_XIDS_AT;
  private confirming = false;

  private readonly byHandle = new Map<string, JoinShape>();
  private readonly active = new Map<string, JoinShape>();
  private readonly inFlight = new Map<string, Promise<JoinShape>>();
  /** Shapes being created or live, by table, so WAL changes reach them from the first moment. */
  private readonly byTable = new Map<string, Set<JoinShape>>();
  /** The same shapes by table OID, to notice a table that was altered or renamed. */
  private readonly byOid = new Map<number, Set<JoinShape>>();
  /** Request text -> shape, so a repeat request skips parsing and the catalog. */
  private readonly byRequest = new Map<string, JoinShape>();
  private readonly requestKeysByShape = new Map<JoinShape, Set<string>>();
  private requestChars = 0;
  /** Requests of recently invalidated shapes, so a waiting client can be given the new handle. */
  private readonly retired = new Map<string, JoinShapeSource & { replica: ReplicaMode }>();
  /** Stored shapes that are still being reconciled, by registry key and by handle. */
  private readonly recoveringByKey = new Map<string, Promise<void>>();
  private readonly recoveringByHandle = new Map<string, Promise<void>>();
  private recovered: Promise<void> = Promise.resolve();
  private lastTxLsn = 0n;
  private closed = false;

  constructor(options: JoinShapeManagerOptions) {
    this.runner = options.runner;
    this.snapshotProvider = options.snapshotProvider;
    this.publicationManager = options.publicationManager;
    this.ownsStore = !options.store;
    const storePath = options.storePath ?? ":memory:";
    this.store = options.store ?? new SqliteShapeLogStore(storePath);
    this.persistent = options.persistent ?? (!options.store && storePath !== ":memory:");
    this.maxShapes = options.maxShapes ?? 1000;
    this.onShapeError = options.onShapeError;
    this.host = {
      runner: this.runner,
      store: this.store,
      snapshotBatchSize: options.snapshotBatchSize ?? 2000,
      chunkBytesThreshold: options.chunkBytesThreshold,
      stackId: options.stackId,
      autoCompactThreshold: options.autoCompactThreshold ?? 10_000,
      autoCompactKeepTail: options.autoCompactKeepTail ?? 500,
      retryDelayMs: 200,
      maxRows: options.maxRowsPerShape ?? 1_000_000,
      maxAffectedRoots: Math.max(1, options.maxAffectedRoots ?? 50_000),
      unconfirmedXids: () => this.unconfirmed.slice(),
      confirmSnapshot: (snapshot) => this.confirmSnapshot(snapshot),
      latestTransactionLsn: () => this.lastTxLsn,
      fail: (shape, error) => this.failShape(shape, error),
    };
    this.startRecovery();
  }

  get shapeCount(): number {
    return this.active.size;
  }

  /** Resolves once every shape found in the store at start is live again or was given up. */
  whenRecovered(): Promise<void> {
    return this.recovered;
  }

  /** Resolves once the stored shape with this handle, if any, is live again or was given up. */
  async whenHandleReady(handle: string): Promise<void> {
    await this.recoveringByHandle.get(handle);
  }

  /**
   * Picks up the shapes an earlier process left in the store. They are reconciled one at a
   * time in the background. Requests for a shape wait for its turn, new shapes are not held up.
   */
  private startRecovery(): void {
    const stored: StoredShapeMeta[] = [];
    for (const handle of this.store.listHandles()) {
      const meta = this.store.getShapeMeta(handle);
      const def = meta?.definition as Partial<JoinShapeDefinition> | undefined;
      if (!meta || typeof def?.joinQuery !== "string" || meta.snapshotEndOffset === undefined) {
        // A first snapshot that never finished, or something this version did not write.
        try {
          this.store.deleteShape(handle);
        } catch {
          // Nothing to clean up
        }
        continue;
      }
      stored.push(meta);
    }
    // One shape per query. Should the store ever hold two, the newer one is kept.
    stored.sort((a, b) => b.createdAtMs - a.createdAtMs);
    const keys = new Set<string>();
    for (let i = 0; i < stored.length; i++) {
      const meta = stored[i]!;
      if (!keys.has(meta.shapeKey)) {
        keys.add(meta.shapeKey);
        continue;
      }
      stored.splice(i--, 1);
      try {
        this.store.deleteShape(meta.handle);
      } catch {
        // Nothing to clean up
      }
    }
    if (stored.length === 0) return;

    // Claim the tables of every stored shape before the publication is first updated. An update
    // drops tables no shape has claimed, and a table that leaves the publication loses changes.
    // (Reconciling covers such a gap for the shape being recovered, not for one already live.)
    if (this.publicationManager) {
      for (const meta of stored) {
        const tables = (meta.definition as JoinShapeDefinition).joinTables;
        if (!Array.isArray(tables) || tables.length === 0) continue;
        void this.publicationManager.addShape(meta.handle, tables).catch(() => {});
      }
    }

    let chain: Promise<void> = Promise.resolve();
    for (const meta of stored) {
      const done = chain
        .then(() => this.recoverOne(meta))
        .catch((err) => this.reportErrorFor(meta.handle, err))
        .then(() => {
          this.recoveringByKey.delete(meta.shapeKey);
          this.recoveringByHandle.delete(meta.handle);
        });
      this.recoveringByKey.set(meta.shapeKey, done);
      this.recoveringByHandle.set(meta.handle, done);
      chain = done;
    }
    this.recovered = chain;
  }

  private async recoverOne(meta: StoredShapeMeta): Promise<void> {
    const def = meta.definition as JoinShapeDefinition;
    const source: JoinShapeSource = { sql: def.joinQuery, params: def.joinParams };

    for (let attempt = 0; ; attempt++) {
      if (this.closed) return;
      let shape: JoinShape | undefined;
      try {
        const plan = await this.plan(source.sql, source.params);
        if (
          plan.virtualTable !== def.table ||
          JSON.stringify(plan.virtualRelation.columns) !== JSON.stringify(meta.relation?.columns)
        ) {
          throw new JoinQueryError(
            "The tables of this join query changed while the server was stopped"
          );
        }
        shape = new JoinShape({
          plan,
          replica: def.replica,
          handle: meta.handle,
          host: this.host,
          source,
        });
        await this.attach(shape);
        await shape.recover();
        if (this.closed) {
          this.unroute(shape);
          shape.stop();
          return;
        }
        this.byHandle.set(meta.handle, shape);
        this.active.set(shape.registryKey, shape);
        return;
      } catch (err) {
        if (shape) {
          this.unroute(shape);
          shape.stop();
        }
        // Shutting down mid-recovery leaves the stored shape for the next process. A shape
        // retired meanwhile (a TRUNCATE, say) is already gone and is built anew on request.
        if (this.closed || shape?.isInvalidated) return;
        const permanent =
          err instanceof JoinQueryError ||
          err instanceof DbConfigurationError ||
          isPermanentQueryError(err);
        if (!permanent && attempt < 6) {
          // The table changed under the plan, or Postgres is not reachable yet.
          await new Promise((r) =>
            setTimeout(r, Math.min(this.host.retryDelayMs * 2 ** attempt, 5_000))
          );
          continue;
        }
        // Clients holding the handle get 409 and sync again, as they did before shapes were
        // stored.
        try {
          this.store.deleteShape(meta.handle);
        } catch {
          // Already gone
        }
        void this.publicationManager?.removeShape(meta.handle).catch(() => {});
        this.reportErrorFor(meta.handle, err);
        return;
      }
    }
  }

  listShapes(): JoinShape[] {
    return Array.from(this.active.values());
  }

  /** Returns the live shape for a query, creating and snapshotting it on first use. */
  async prepare(
    sql: string,
    params: Record<string, unknown> | undefined,
    replica: ReplicaMode
  ): Promise<JoinShape> {
    if (this.closed) throw new Error("Join shape manager is closed");
    const reqKey = requestKey(sql, params, replica);
    const cached = this.byRequest.get(reqKey);
    if (cached && !cached.isInvalidated) return cached;

    const plan = await this.plan(sql, params);
    const key = joinRegistryKey(plan.virtualTable, replica);
    // A shape stored by an earlier process is served under its old handle once it is reconciled.
    await this.recoveringByKey.get(key);
    if (this.closed) throw new Error("Join shape manager is closed");

    const existing = this.active.get(key);
    if (existing && !existing.isInvalidated) {
      this.rememberRequest(reqKey, existing);
      return existing;
    }

    let creation = this.inFlight.get(key);
    if (!creation) {
      if (
        this.active.size + this.inFlight.size + this.recoveringByKey.size >=
        this.maxShapes
      ) {
        throw new JoinQueryError(
          `Too many live join shapes (limit ${this.maxShapes}). Delete unused ones or raise the limit`
        );
      }
      creation = this.create(plan, replica, { sql, params });
      this.inFlight.set(key, creation);
      creation.then(
        () => this.inFlight.delete(key),
        () => this.inFlight.delete(key)
      );
    }
    const shape = await creation;
    this.rememberRequest(reqKey, shape);
    return shape;
  }

  /** Finds the live shape for a query without creating one. */
  async find(
    sql: string,
    params: Record<string, unknown> | undefined,
    replica: ReplicaMode
  ): Promise<JoinShape | undefined> {
    const cached = this.byRequest.get(requestKey(sql, params, replica));
    if (cached && !cached.isInvalidated) return cached;
    const plan = await this.plan(sql, params);
    const key = joinRegistryKey(plan.virtualTable, replica);
    await this.recoveringByKey.get(key);
    const shape = this.active.get(key);
    return shape && !shape.isInvalidated ? shape : undefined;
  }

  getByHandle(handle: string): JoinShape | undefined {
    return this.byHandle.get(handle);
  }

  /**
   * Remembers which shape a request text led to. Many spellings can lead to one shape, and each
   * is kept with its full text, so the oldest are dropped once there are too many or they are
   * too long together. A dropped spelling is planned again when it comes back.
   */
  private rememberRequest(reqKey: string, shape: JoinShape): void {
    this.forgetRequest(reqKey);
    this.byRequest.set(reqKey, shape);
    this.requestChars += reqKey.length;
    let keys = this.requestKeysByShape.get(shape);
    if (!keys) {
      keys = new Set();
      this.requestKeysByShape.set(shape, keys);
    }
    keys.add(reqKey);

    while (
      this.byRequest.size > MAX_REMEMBERED_REQUESTS ||
      this.requestChars > MAX_REMEMBERED_REQUEST_CHARS
    ) {
      const oldest = this.byRequest.keys().next().value;
      if (oldest === undefined || oldest === reqKey) break;
      this.forgetRequest(oldest);
    }
  }

  private forgetRequest(reqKey: string): void {
    const shape = this.byRequest.get(reqKey);
    if (!shape) return;
    this.byRequest.delete(reqKey);
    this.requestChars -= reqKey.length;
    const keys = this.requestKeysByShape.get(shape);
    if (keys?.delete(reqKey) && keys.size === 0) this.requestKeysByShape.delete(shape);
  }

  private async loadRelation(ref: JoinTableRef): Promise<RelationInfo> {
    if (!this.snapshotProvider.getRelationInfo) {
      throw new Error("Join shapes need a snapshot provider with catalog access");
    }
    const schema = ref.schema ?? "public";
    const relation = await this.snapshotProvider.getRelationInfo(schema, ref.table);
    if (!relation) {
      throw new JoinQueryError(
        `Table "${schema}"."${ref.table}" does not exist. If the name contains capitals or special characters you must quote it`
      );
    }
    return relation;
  }

  private async plan(
    sql: string,
    params: Record<string, unknown> | undefined
  ): Promise<JoinPlan> {
    const ast = parseJoinQuery(sql);
    const refs = [ast.from, ...ast.joins.map((j) => j.ref)];
    const relations = await Promise.all(refs.map((ref) => this.loadRelation(ref)));

    const oids = Array.from(new Set(relations.map((r) => r.oid)));
    const { typeRows, parentRows } = await this.runner.read(async (session) => ({
      typeRows: await session.query({
        sql:
          "SELECT a.attrelid::text AS rel, a.attname AS name, " +
          "pg_catalog.format_type(a.atttypid, a.atttypmod) AS type, " +
          "(a.attgenerated <> '') AS generated, " +
          // Set only where the column's collation is not the one its type has by default.
          "CASE WHEN a.attcollation <> 0 AND a.attcollation <> t.typcollation THEN " +
          "pg_catalog.quote_ident(n.nspname) || '.' || pg_catalog.quote_ident(c.collname) " +
          "END AS collation " +
          "FROM pg_catalog.pg_attribute a " +
          "JOIN pg_catalog.pg_type t ON t.oid = a.atttypid " +
          "LEFT JOIN pg_catalog.pg_collation c ON c.oid = a.attcollation " +
          "LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.collnamespace " +
          "WHERE a.attrelid = ANY(CAST($1 AS oid[])) AND a.attnum > 0 AND NOT a.attisdropped",
        params: [oids.map(String)],
      }),
      // Tables that others inherit from. (Partitioned tables are refused by their kind.)
      parentRows: await session.query({
        sql:
          "SELECT DISTINCT i.inhparent::text AS rel FROM pg_catalog.pg_inherits i " +
          "WHERE i.inhparent = ANY(CAST($1 AS oid[]))",
        params: [oids.map(String)],
      }),
    }));
    const typesByOid = new Map<string, Map<string, string>>();
    const generatedByOid = new Map<string, Set<string>>();
    const collationsByOid = new Map<string, Map<string, string>>();
    for (const row of typeRows) {
      if (!row.rel || !row.name || !row.type) continue;
      if (row.collation) {
        let collations = collationsByOid.get(row.rel);
        if (!collations) {
          collations = new Map();
          collationsByOid.set(row.rel, collations);
        }
        collations.set(row.name, row.collation);
      }
      if (row.generated === "t" || row.generated === "true") {
        let generated = generatedByOid.get(row.rel);
        if (!generated) {
          generated = new Set();
          generatedByOid.set(row.rel, generated);
        }
        generated.add(row.name);
      }
      let types = typesByOid.get(row.rel);
      if (!types) {
        types = new Map();
        typesByOid.set(row.rel, types);
      }
      types.set(row.name, row.type);
    }

    const parents = new Set(parentRows.map((row) => row.rel));

    const catalogs: JoinTableCatalog[] = relations.map((relation) => ({
      relation,
      sqlTypes: typesByOid.get(String(relation.oid)) ?? new Map(),
      generatedColumns: generatedByOid.get(String(relation.oid)),
      collations: collationsByOid.get(String(relation.oid)),
      hasChildren: parents.has(String(relation.oid)),
    }));
    return new JoinPlan(ast, catalogs, params);
  }

  private async create(
    plan: JoinPlan,
    replica: ReplicaMode,
    source: JoinShapeSource
  ): Promise<JoinShape> {
    // A TRUNCATE or schema change can land while the first snapshot runs. The snapshot may or
    // may not have seen it, so the half-built shape is dropped and built again.
    for (let attempt = 0; ; attempt++) {
      try {
        const current = attempt === 0 ? plan : await this.plan(source.sql, source.params);
        return await this.createOnce(current, replica, source);
      } catch (err) {
        if (!(err instanceof JoinShapeInterrupted) || attempt >= 2) throw err;
      }
    }
  }

  private async createOnce(
    plan: JoinPlan,
    replica: ReplicaMode,
    source: JoinShapeSource
  ): Promise<JoinShape> {
    const handle = `${Date.now()}-${randomUUID().slice(0, 12)}`;
    const shape = new JoinShape({ plan, replica, handle, host: this.host, source });

    try {
      await this.attach(shape);
      await shape.initialize();
    } catch (err) {
      this.unroute(shape);
      try {
        this.store.deleteShape(handle);
      } catch {
        // The shape may not have reached the store yet
      }
      void this.publicationManager?.removeShape(handle).catch(() => {});
      if (err instanceof PostgresQueryError && isPermanentQueryError(err)) {
        // Postgres rejected the query itself, for example an operator that does not exist for
        // the column types. That is a problem with the request.
        throw new JoinQueryError(err.message.replace(/^Postgres query error/, "Postgres rejected the query"));
      }
      throw err;
    }

    if (this.closed) {
      this.unroute(shape);
      this.store.deleteShape(handle);
      throw new Error("Join shape manager is closed");
    }

    this.byHandle.set(handle, shape);
    this.active.set(shape.registryKey, shape);
    this.retired.delete(shape.registryKey);
    return shape;
  }

  /**
   * Connects a shape to the replication stream before its full query runs: WAL changes are
   * routed to it, its tables are in the publication with full old rows, and the tables still
   * look as they did when the query was planned.
   */
  private async attach(shape: JoinShape): Promise<void> {
    const plan = shape.plan;

    // Route first, so nothing that commits from here on is missed, including a change to a
    // table's layout: either the catalog check below sees it or its relation message arrives
    // through `handleObservedRelation`.
    for (const tableKey of plan.tableKeys) {
      let shapes = this.byTable.get(tableKey);
      if (!shapes) {
        shapes = new Set();
        this.byTable.set(tableKey, shapes);
      }
      shapes.add(shape);
    }
    for (const alias of plan.aliases) {
      let shapes = this.byOid.get(alias.relation.oid);
      if (!shapes) {
        shapes = new Set();
        this.byOid.set(alias.relation.oid, shapes);
      }
      shapes.add(shape);
    }

    if (this.publicationManager) {
      await this.publicationManager.addShape(shape.handle, shape.definition.joinTables);
    }

    for (const tableKey of plan.tableKeys) {
      const alias = plan.aliases.find((a) => a.tableKey === tableKey)!;
      let current: RelationInfo;
      try {
        current = await this.loadRelation({
          schema: alias.schema,
          table: alias.table,
          alias: alias.name,
        });
      } catch (err) {
        // Dropped since the query was planned. Planning again reports it properly.
        if (err instanceof JoinQueryError) throw new JoinShapeInterrupted();
        throw err;
      }
      if (!sameCatalogLayout(alias.relation, alias.generatedColumns, current)) {
        throw new JoinShapeInterrupted();
      }
      if (current.replicaIdentity !== "f") {
        throw new JoinQueryError(
          `Table "${alias.schema}"."${alias.table}" must have REPLICA IDENTITY FULL to be used in a join query`
        );
      }
    }
    if (shape.isInvalidated) throw new JoinShapeInterrupted();
  }

  private unroute(shape: JoinShape): void {
    for (const tableKey of shape.plan.tableKeys) {
      const shapes = this.byTable.get(tableKey);
      if (!shapes) continue;
      shapes.delete(shape);
      if (shapes.size === 0) this.byTable.delete(tableKey);
    }
    for (const alias of shape.plan.aliases) {
      const shapes = this.byOid.get(alias.relation.oid);
      if (!shapes) continue;
      shapes.delete(shape);
      if (shapes.size === 0) this.byOid.delete(alias.relation.oid);
    }
  }

  /** Forgets the delivered transactions a query under `snapshot` sees. They stay visible. */
  private confirmSnapshot(snapshot: PgSnapshot): void {
    const list = this.unconfirmed;
    let kept = 0;
    for (const xid of list) {
      if (!isVisibleInSnapshot(xid, snapshot)) list[kept++] = xid;
    }
    list.length = kept;
  }

  /**
   * Asks Postgres for a snapshot when no join query has reported one for a while (no join shape
   * is being maintained, or none is touched by what is written), so the list stays short.
   */
  private confirmDelivered(): void {
    if (this.confirming) return;
    this.confirming = true;
    void this.runner
      .read(async (session) => this.confirmSnapshot(session.pgSnapshot))
      .catch(() => {
        // Tried again once more transactions have arrived.
      })
      .finally(() => {
        this.confirming = false;
        const list = this.unconfirmed;
        if (list.length > MAX_UNCONFIRMED_XIDS) list.splice(0, list.length - MAX_UNCONFIRMED_XIDS);
        this.confirmAt = Math.max(CONFIRM_XIDS_AT, list.length + CONFIRM_XIDS_AT / 4);
      });
  }

  /** Routes one committed transaction. Never awaits: the shapes do their Postgres work later. */
  applyTransaction(tx: CommittedTransaction): void {
    if (this.closed) return;
    if (tx.lsn > this.lastTxLsn) this.lastTxLsn = tx.lsn;
    // Remembered even with no join shape yet: the first snapshot of the next one has to include
    // what was delivered just before it started listening.
    if (tx.xid > 0) {
      this.unconfirmed.push(tx.xid);
      if (this.unconfirmed.length >= this.confirmAt) this.confirmDelivered();
    }
    if (this.byTable.size === 0) return;

    const perShape = new Map<JoinShape, DmlChange[]>();
    const truncated = new Set<JoinShape>();

    for (const change of tx.changes) {
      if (change.kind === "truncate") {
        for (const rel of change.relations) {
          for (const shape of this.byTable.get(tableKeyOf(rel.schema, rel.table)) ?? []) {
            truncated.add(shape);
          }
        }
        continue;
      }
      const shapes = this.byTable.get(
        tableKeyOf(change.relation.schema, change.relation.table)
      );
      if (!shapes) continue;
      for (const shape of shapes) {
        let list = perShape.get(shape);
        if (!list) {
          list = [];
          perShape.set(shape, list);
        }
        list.push(change);
      }
    }

    for (const shape of truncated) {
      perShape.delete(shape);
      try {
        this.invalidate(shape, true);
      } catch (err) {
        this.reportError(shape, err);
      }
    }

    for (const [shape, changes] of perShape) {
      try {
        shape.noteTransaction(tx, changes);
      } catch (err) {
        this.failShape(shape, err instanceof Error ? err : new Error(String(err)));
      }
    }

    for (const shape of this.active.values()) {
      shape.observeLsn(tx.lsn);
    }
  }

  /**
   * Called for every relation description in the replication stream. Postgres sends one before
   * the first change to a table and again after the table is altered. A shape planned against a
   * different layout or name is rebuilt, since its statements and column types may be wrong.
   */
  handleObservedRelation(observed: RelationInfo): void {
    const shapes = this.byOid.get(observed.oid);
    if (!shapes) return;
    for (const shape of Array.from(shapes)) {
      const planned = shape.plan.aliases.find((a) => a.relation.oid === observed.oid);
      if (planned && sameLayout(planned.relation, planned.generatedColumns, observed)) continue;
      try {
        this.invalidate(shape, true);
      } catch (err) {
        this.reportError(shape, err);
      }
    }
  }

  handleSchemaChange(event: SchemaChangeEvent): void {
    const keys = new Set([
      tableKeyOf(event.previous.schema, event.previous.table),
      tableKeyOf(event.current.schema, event.current.table),
    ]);
    for (const key of keys) {
      for (const shape of Array.from(this.byTable.get(key) ?? [])) {
        this.invalidate(shape, true);
      }
    }
  }

  private reportError(shape: JoinShape, error: unknown): void {
    this.reportErrorFor(shape.handle, error);
  }

  private reportErrorFor(handle: string, error: unknown): void {
    try {
      this.onShapeError?.(handle, error instanceof Error ? error : new Error(String(error)));
    } catch {
      // An error hook must never break routing
    }
  }

  /** One broken join shape becomes a 409 for its clients. The replication loop is not affected. */
  private failShape(shape: JoinShape, error: Error): void {
    // During shutdown queries are cut off. With a store that outlives the process that is no
    // reason to give a shape up: the next process reconciles it.
    if (this.closed && this.persistent) return;
    this.reportError(shape, error);
    try {
      this.invalidate(shape, true);
    } catch (err) {
      this.reportError(shape, err);
    }
  }

  /**
   * Retires a shape: its clients get 409 must-refetch. With `rebuildable`, the request is
   * remembered for a minute so the first client to come back gets the new shape's handle.
   */
  private invalidate(shape: JoinShape, rebuildable: boolean): void {
    if (shape.isInvalidated) return;
    if (this.closed && this.persistent) return;
    this.unroute(shape);
    if (this.active.get(shape.registryKey) === shape) {
      this.active.delete(shape.registryKey);
    }
    for (const reqKey of Array.from(this.requestKeysByShape.get(shape) ?? [])) {
      this.forgetRequest(reqKey);
    }
    this.requestKeysByShape.delete(shape);

    if (rebuildable && !this.closed) {
      this.retired.set(shape.registryKey, { ...shape.source, replica: shape.replica });
    } else {
      this.retired.delete(shape.registryKey);
    }
    shape.instance.invalidate(null);
    shape.abandon(new Error("Join shape was invalidated"));
    void this.publicationManager?.removeShape(shape.handle).catch(() => {});
    try {
      this.store.deleteShape(shape.handle);
    } catch {
      // Best effort
    }
    // Keep the handle known for a while so clients holding it get a clean 409.
    const timer = setTimeout(() => {
      if (this.byHandle.get(shape.handle) === shape) this.byHandle.delete(shape.handle);
      if (!this.active.has(shape.registryKey)) this.retired.delete(shape.registryKey);
    }, 60_000);
    timer.unref?.();
  }

  deleteShape(shape: JoinShape): void {
    this.invalidate(shape, false);
    this.byHandle.delete(shape.handle);
  }

  /** Resolves once every live join shape reflects all transactions committed at or before `lsn`. */
  async whenSettled(lsn: bigint): Promise<void> {
    await this.recovered;
    // A shape that is invalidated while waiting has nothing left to settle.
    await Promise.allSettled(this.listShapes().map((shape) => shape.whenSettled(lsn)));
  }

  /**
   * The part of `ShapeManager` the HTTP handler uses, backed by join shapes. Passing this to
   * `createElectricHttpHandler` serves join shapes with the stock Electric protocol code.
   */
  asShapeManager(): ShapeManager {
    const byDefinition = (def: ShapeDefinition): JoinShape | undefined => {
      const shape = this.active.get(joinRegistryKey(def.table, def.replica));
      return shape && !shape.isInvalidated ? shape : undefined;
    };

    const facade = {
      getShapeByHandle: (handle: string): ShapeInstance | undefined =>
        this.byHandle.get(handle)?.instance,
      getActiveShapeByDefinition: (def: ShapeDefinition): ShapeInstance | undefined =>
        byDefinition(def)?.instance,
      getOrCreateShape: async (def: ShapeDefinition): Promise<ShapeInstance> => {
        const shape = byDefinition(def);
        if (shape) return shape.instance;
        // The HTTP layer prepares the shape before delegating, so this is a shape that was
        // invalidated while a request was in flight. Rebuild it from the request that made it,
        // so the client's 409 carries the new handle.
        const recipe = this.retired.get(joinRegistryKey(def.table, def.replica));
        if (!recipe) {
          throw new ShapeValidationError(
            "query",
            "The join shape is no longer available. Request it again"
          );
        }
        try {
          return (await this.prepare(recipe.sql, recipe.params, recipe.replica)).instance;
        } catch (err) {
          throw new ShapeValidationError(
            "query",
            err instanceof Error ? err.message : "The join shape could not be rebuilt"
          );
        }
      },
      getGlobalLastSeenLsnString: (fallbackShapeLsn: bigint): string =>
        fallbackShapeLsn.toString(10),
      deleteShape: (target: { handle?: string; definition?: ShapeDefinition }): boolean => {
        const shape = target.handle
          ? this.byHandle.get(target.handle)
          : target.definition
            ? byDefinition(target.definition)
            : undefined;
        if (!shape) return false;
        this.deleteShape(shape);
        return true;
      },
      querySubsetSnapshot: async (): Promise<never> => {
        throw new ShapeValidationError(
          "subset",
          "Subset snapshots are not supported for join shapes"
        );
      },
      isDraining: false,
    };
    return facade as unknown as ShapeManager;
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    for (const shape of this.listShapes()) {
      if (this.persistent) {
        // Keep everything: the next process continues the shape under the same handle.
        this.unroute(shape);
        shape.stop();
      } else {
        this.invalidate(shape, false);
      }
    }
    await this.runner.close().catch(() => {});
    // A recovery in flight ends once its query is cut off. It must not outlive the store.
    await this.recovered.catch(() => {});
    if (this.ownsStore) {
      try {
        this.store.close?.();
      } catch {
        // Already closed
      }
    }
  }
}
