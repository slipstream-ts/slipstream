/**
 * Notices schema changes that Postgres never announces on the replication stream.
 *
 * `pgoutput` describes a table (its `Relation` message) only in front of the next change
 * to that table. Two kinds of DDL therefore reach the server late or never:
 *
 * - `DROP TABLE` is never announced. Shapes and live queries on the table would keep
 *   serving its rows, deleted in Postgres, to followers and to new clients.
 * - DDL that rewrites values without writing rows (`ADD COLUMN ... DEFAULT`,
 *   `ALTER COLUMN ... TYPE ... USING`) is announced only with the next write to the
 *   table, which on a quiet table can be weeks away.
 *
 * The watcher reads the catalog for every table that a shape or live query was built on,
 * in one query, and reports each relation that no longer matches: the OID is gone (dropped,
 * or dropped and recreated under the same name), the table has another name or schema, or
 * its columns differ in name, order, type or type modifier. The caller drops what was built
 * on it, so clients get `409 must-refetch` and start over from what Postgres holds now.
 *
 * It runs once at startup, before requests are served (a change made while the server was
 * down), and then every `intervalMs`, which bounds how long either kind of change can go
 * unnoticed. An event trigger would be exact, but it needs a superuser, which managed
 * Postgres services do not give.
 *
 * Not detected, because the catalog looks the same afterwards: a column dropped and added
 * back with the same name and type in the last position, `ALTER COLUMN ... TYPE` to the
 * same type with a `USING` expression, and renamed enum labels. The next write to the table
 * still announces the first two.
 */

import { relationsHaveSameShape } from "./ingestor.ts";
import { PostgresWireClient, type PgTransportStream } from "./wire.ts";
import type { RelationInfo } from "../types.ts";

/** A table as the catalog describes it now. */
export interface CatalogRelation {
  oid: number;
  schema: string;
  table: string;
  columns: Array<{ name: string; typeOid: number; typeMod: number }>;
}

export interface StaleRelation {
  /** The relation shapes or live queries were built on. */
  relation: RelationInfo;
  /**
   * `gone`: no table has this OID any more, or it has another name (dropped, recreated,
   * renamed or moved). `columns`: same table, different columns.
   */
  kind: "gone" | "columns";
  /** One line for the log. */
  reason: string;
}

export interface SchemaCheckResult {
  /** Distinct table OIDs looked up (0 when nothing is in use, and no query is sent). */
  checkedTables: number;
  stale: StaleRelation[];
}

export interface SchemaWatcherOptions {
  /** Reads the catalog for these OIDs. Missing OIDs are tables that no longer exist. */
  readCatalog: (oids: number[]) => Promise<Map<number, CatalogRelation>>;
  /** The relations shapes and live queries are serving from right now. */
  relationsInUse: () => Iterable<RelationInfo>;
  /** Drops what was built on stale relations. Called only when there are some. */
  onStale: (stale: StaleRelation[]) => void;
  /** Time between checks. 0 or less: only explicit `check()` calls. */
  intervalMs: number;
  /** A check that takes longer is abandoned (and its connection closed). Default 30 s. */
  timeoutMs?: number;
  /** Called when a check is abandoned, to drop whatever the stuck read holds. */
  onTimeout?: () => void;
  log?: (entry: Record<string, unknown>) => void;
}

/** Why `rel` no longer describes the table it was read from, or null when it still does. */
export function compareWithCatalog(
  rel: RelationInfo,
  catalog: CatalogRelation | undefined
): StaleRelation | null {
  const name = `"${rel.schema}"."${rel.table}"`;
  if (!catalog) {
    return { relation: rel, kind: "gone", reason: `table ${name} (oid ${rel.oid}) was dropped` };
  }
  if (catalog.schema !== rel.schema || catalog.table !== rel.table) {
    return {
      relation: rel,
      kind: "gone",
      reason: `table ${name} (oid ${rel.oid}) is now "${catalog.schema}"."${catalog.table}"`,
    };
  }
  const current: RelationInfo = {
    oid: catalog.oid,
    schema: catalog.schema,
    table: catalog.table,
    replicaIdentity: rel.replicaIdentity,
    columns: catalog.columns.map((c) => ({ ...c, typeName: "", isKey: false })),
  };
  if (!relationsHaveSameShape(rel, current)) {
    const was = rel.columns.map((c) => `${c.name}:${c.typeOid}/${c.typeMod}`).join(",");
    const now = catalog.columns.map((c) => `${c.name}:${c.typeOid}/${c.typeMod}`).join(",");
    return {
      relation: rel,
      kind: "columns",
      reason: `the columns of ${name} changed from (${was}) to (${now})`,
    };
  }
  return null;
}

export class SchemaWatcher {
  private readonly options: SchemaWatcherOptions;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private inFlight: Promise<SchemaCheckResult> | null = null;
  private stopped = false;
  private failing = false;

  constructor(options: SchemaWatcherOptions) {
    this.options = options;
  }

  /** Starts the periodic check. The first one runs after `intervalMs`. */
  start(): void {
    if (this.stopped || this.options.intervalMs <= 0) return;
    this.schedule();
  }

  stop(): void {
    this.stopped = true;
    if (this.timer) clearTimeout(this.timer);
    this.timer = null;
  }

  /**
   * Compares every relation in use with the catalog and reports the stale ones to
   * `onStale`. Concurrent calls share one check. Rejects when the catalog cannot be read.
   */
  check(): Promise<SchemaCheckResult> {
    if (!this.inFlight) {
      this.inFlight = this.runCheck().finally(() => {
        this.inFlight = null;
      });
    }
    return this.inFlight;
  }

  private schedule(): void {
    if (this.stopped) return;
    this.timer = setTimeout(() => {
      this.timer = null;
      this.check()
        .then(
          () => {
            if (this.failing) {
              this.failing = false;
              this.options.log?.({ level: "info", msg: "schema check succeeded again" });
            }
          },
          (err) => {
            // Log the first failure of a run only: a database that is down fails every check.
            if (!this.failing) {
              this.failing = true;
              this.options.log?.({
                level: "warn",
                msg: "schema check failed; will retry",
                error: err instanceof Error ? err.message : String(err),
              });
            }
          }
        )
        .finally(() => this.schedule());
    }, this.options.intervalMs);
    if (typeof this.timer === "object" && "unref" in this.timer) this.timer.unref();
  }

  private async runCheck(): Promise<SchemaCheckResult> {
    const relations = [...this.options.relationsInUse()];
    const checked = new Set(
      relations.map((r) => r.oid).filter((oid) => Number.isInteger(oid) && oid > 0 && oid <= 0xffff_ffff)
    );
    const oids = [...checked];
    if (oids.length === 0) return { checkedTables: 0, stale: [] };

    const timeoutMs = this.options.timeoutMs ?? 30_000;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const catalog = await Promise.race([
      this.options.readCatalog(oids),
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => {
          this.options.onTimeout?.();
          reject(new Error(`schema check timed out after ${timeoutMs} ms`));
        }, timeoutMs);
      }),
    ]).finally(() => clearTimeout(timer));

    // Only relations still in use once the catalog is read: a replication `Relation` message
    // may have dropped the old instances meanwhile, and their replacements (built on the new
    // columns) must not be dropped again. Relations created after the read are compared on
    // the next check.
    const stillInUse = new Set(this.options.relationsInUse());
    const stale: StaleRelation[] = [];
    const seen = new Set<RelationInfo>();
    for (const rel of relations) {
      if (!stillInUse.has(rel)) continue;
      if (seen.has(rel)) continue;
      seen.add(rel);
      if (!checked.has(rel.oid)) continue;
      const problem = compareWithCatalog(rel, catalog.get(rel.oid));
      if (problem) stale.push(problem);
    }
    if (stale.length > 0 && !this.stopped) {
      const logged = new Set<string>();
      for (const s of stale) {
        if (logged.has(s.reason)) continue;
        logged.add(s.reason);
        this.options.log?.({
          level: "warn",
          msg: "schema changed without a replication message; dropping what was built on the table",
          table: `${s.relation.schema}.${s.relation.table}`,
          reason: s.reason,
        });
      }
      this.options.onStale(stale);
    }
    return { checkedTables: oids.length, stale };
  }
}

/**
 * One query for all OIDs: each table's name and its live columns in `attnum` order, read
 * the same way the snapshot reads them (`attnum > 0 AND NOT attisdropped`).
 */
export function catalogQuery(oids: readonly number[]): string {
  const list = oids.map((o) => String(Math.floor(o))).join(",");
  return `SELECT c.oid::int8 AS oid, n.nspname AS schema_name, c.relname AS rel_name,
  COALESCE((SELECT json_agg(json_build_array(a.attname, a.atttypid::int8, a.atttypmod) ORDER BY a.attnum)
    FROM pg_catalog.pg_attribute a
    WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped), '[]'::json)::text AS columns
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE c.oid = ANY('{${list}}'::oid[])`;
}

export function parseCatalogRows(
  rows: ReadonlyArray<Record<string, string | null>>
): Map<number, CatalogRelation> {
  const out = new Map<number, CatalogRelation>();
  for (const row of rows) {
    const oid = Number(row.oid);
    const cols = JSON.parse(row.columns ?? "[]") as Array<[string, number, number]>;
    out.set(oid, {
      oid,
      schema: row.schema_name ?? "",
      table: row.rel_name ?? "",
      columns: cols.map(([name, typeOid, typeMod]) => ({
        name,
        typeOid: Number(typeOid),
        typeMod: Number(typeMod),
      })),
    });
  }
  return out;
}

/**
 * Reads the catalog over one connection that is kept open between checks (a check every
 * few seconds should not cost a new backend and a TLS handshake each time). A failed or
 * abandoned connection is replaced on the next check.
 */
export class CatalogReader {
  private client: PostgresWireClient | null = null;
  private readonly databaseUrl: string;
  private readonly streamFactory?: () => PgTransportStream | Promise<PgTransportStream>;

  constructor(
    databaseUrl: string,
    streamFactory?: () => PgTransportStream | Promise<PgTransportStream>
  ) {
    this.databaseUrl = databaseUrl;
    this.streamFactory = streamFactory;
  }

  async read(oids: number[]): Promise<Map<number, CatalogRelation>> {
    let client = this.client;
    try {
      if (!client || !client.isConnected) {
        await client?.close().catch(() => {});
        client = PostgresWireClient.fromUrl(this.databaseUrl, false, this.streamFactory);
        this.client = client;
        await client.connect();
        // Abandoned (timed out or closed) while connecting: the socket did not exist yet
        // when `reset()` or `close()` ran, so close it here instead of leaking it.
        if (this.client !== client) throw new Error("catalog connection abandoned");
      }
      client.ref();
      const res = await client.query(catalogQuery(oids));
      client.unref();
      if (this.client !== client) throw new Error("catalog connection abandoned");
      return parseCatalogRows(res[0]?.rows ?? []);
    } catch (err) {
      if (this.client === client) this.client = null;
      await client?.close().catch(() => {});
      throw err;
    }
  }

  /** Abandons the connection (a timed-out query is still running on it). */
  reset(): void {
    const client = this.client;
    this.client = null;
    void client?.close().catch(() => {});
  }

  async close(): Promise<void> {
    const client = this.client;
    this.client = null;
    await client?.close().catch(() => {});
  }
}

/** What `startSchemaWatcher` needs from `ShapeManager`. */
export interface ShapeSchemaTarget {
  relationsInUse(): Iterable<RelationInfo>;
  invalidateShapesForRelations(relations: Iterable<{ oid?: number; schema: string; table: string }>): void;
  invalidateShapesForChangedColumns(relations: Iterable<{ schema: string; table: string }>): void;
}

/** What `startSchemaWatcher` needs from `LiveQueryManager`. */
export interface LiveQuerySchemaTarget {
  relationsInUse(): Iterable<RelationInfo>;
  invalidateQueriesForRelations(relations: Iterable<{ oid?: number; schema: string; table: string }>): void;
  handleSchemaChange(evt: { previous: RelationInfo; current: RelationInfo }): void;
}

export interface RunningSchemaWatcher {
  watcher: SchemaWatcher;
  stop(): Promise<void>;
}

/**
 * Wires a `SchemaWatcher` to the shape and live query managers, runs the startup check
 * (a failure is logged, and the periodic check tries again), then starts the timer.
 */
export async function startSchemaWatcher(options: {
  databaseUrl: string;
  pgStreamFactory?: () => PgTransportStream | Promise<PgTransportStream>;
  intervalMs: number;
  shapes: ShapeSchemaTarget;
  liveQueries: LiveQuerySchemaTarget;
  log?: (entry: Record<string, unknown>) => void;
}): Promise<RunningSchemaWatcher> {
  const reader = new CatalogReader(options.databaseUrl, options.pgStreamFactory);
  const log = options.log ?? ((entry) => console.error(JSON.stringify(entry)));
  const watcher = new SchemaWatcher({
    readCatalog: (oids) => reader.read(oids),
    relationsInUse: function* () {
      yield* options.shapes.relationsInUse();
      yield* options.liveQueries.relationsInUse();
    },
    onStale: (stale) => {
      const gone = stale.filter((s) => s.kind === "gone").map((s) => s.relation);
      const changed = stale.filter((s) => s.kind === "columns").map((s) => s.relation);
      if (gone.length > 0) {
        options.shapes.invalidateShapesForRelations(gone);
        options.liveQueries.invalidateQueriesForRelations(gone);
      }
      if (changed.length > 0) {
        options.shapes.invalidateShapesForChangedColumns(changed);
        for (const rel of changed) {
          options.liveQueries.handleSchemaChange({ previous: rel, current: rel });
        }
      }
    },
    intervalMs: options.intervalMs,
    onTimeout: () => reader.reset(),
    log,
  });
  try {
    await watcher.check();
  } catch (err) {
    log({
      level: "warn",
      msg: "startup schema check failed; will retry",
      error: err instanceof Error ? err.message : String(err),
    });
  }
  watcher.start();
  return {
    watcher,
    async stop() {
      watcher.stop();
      await reader.close();
    },
  };
}
