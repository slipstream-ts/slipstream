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
 * its columns differ in name, order, type, modifier, key membership, nullability, enum
 * labels or number (`attnum`: a column dropped and added back looks the same but gets a new
 * number, and its old values are gone). The caller drops what was built on it, so clients get `409 must-refetch` and
 * start over from what Postgres holds now.
 *
 * It runs once at startup, before requests are served (a change made while the server was
 * down), and then every `intervalMs`, which bounds how long either kind of change can go
 * unnoticed. An event trigger would be exact, but it needs a superuser, which managed
 * Postgres services do not give.
 *
 * For a partitioned table it also compares the set of partitions (at every level) with the
 * one the shape was built on. A partition attached with rows brings rows that were never
 * replicated, and a partition detached or dropped takes its rows away without a replicated
 * delete, so either one drops what was built on the parent. A partition that joins empty
 * (`CREATE TABLE ... PARTITION OF`, partitions created ahead of time) changes nothing that
 * was served: its later rows are replicated like any other, so it is accepted without a 409.
 *
 * It also reports a table that row-level security applies to for the server's role, such as
 * one where `ENABLE ROW LEVEL SECURITY` ran after shapes were built on it (#114). Logical
 * replication ignores row-level security, so its changes would keep reaching clients in
 * full; dropping what was built on it sends clients back to a first sync, which is refused.
 *
 * A relation whose column numbers are unknown (stored before they were recorded, or read
 * from a replication message, which leaves them out) takes the catalog's at its first check
 * and is not reported: a column replaced before that check goes unnoticed.
 * That includes a shape made while running on the relation of a replication message, for a
 * column replaced between its snapshot and the next check.
 *
 * Not detected, because the catalog looks the same afterwards: `ALTER COLUMN ... TYPE` to
 * the same type with a `USING` expression, or reordering the same primary-key columns.
 */

import { sameWireColumn } from "./ingestor.ts";
import { PostgresWireClient, type PgTransportStream } from "./wire.ts";
import type { RelationInfo } from "../types.ts";

/** A table as the catalog describes it now. */
export interface CatalogRelation {
  oid: number;
  schema: string;
  table: string;
  columns: Array<{
    name: string;
    typeOid: number;
    typeMod: number;
    notNull?: boolean;
    isKey?: boolean;
    enumLabels?: string[];
    attnum?: number;
  }>;
  /** For a partitioned table: every partition below it, at every level. */
  partitions?: Array<{ oid: number; schema: string; table: string }>;
  /**
   * Row-level security applies to the server's role on this table
   * (`row_security_active`): its first sync would be filtered and its replicated changes
   * would not (#114).
   */
  rowSecurity?: boolean;
}

export interface StaleRelation {
  /** The relation shapes or live queries were built on. */
  relation: RelationInfo;
  /**
   * `gone`: no table has this OID any more, or it has another name (dropped, recreated,
   * renamed or moved). `columns`: same table, different columns. `partitions`: a
   * partitioned table that lost a partition, or gained one that holds rows.
   * `row-security`: row-level security applies to the server's role on the table now.
   */
  kind: "gone" | "columns" | "partitions" | "row-security";
  /** One line for the log. */
  reason: string;
  /** `partitions` only: the partitions in the catalog now. */
  partitions?: Array<{ oid: number; schema: string; table: string }>;
  /** `partitions` only: the partitions the relation had that are no longer below it. */
  removedPartitions?: Array<{ oid: number; schema: string; table: string }>;
}

/** A partition of a partitioned table, as the catalog names it. */
export interface PartitionRef {
  oid: number;
  schema: string;
  table: string;
}

/** Partitions that joined a partitioned table since its relation was read. */
export interface AddedPartitions {
  relation: RelationInfo;
  added: Array<{ oid: number; schema: string; table: string }>;
}

export interface SchemaCheckResult {
  /** Distinct table OIDs looked up (0 when nothing is in use, and no query is sent). */
  checkedTables: number;
  stale: StaleRelation[];
}

export interface SchemaWatcherOptions {
  /** Reads the catalog for these OIDs. Missing OIDs are tables that no longer exist. */
  readCatalog: (oids: number[]) => Promise<Map<number, CatalogRelation>>;
  /**
   * The OIDs among these partitions that hold no data at all (an empty main fork). Asked
   * only when a partitioned table gained partitions. Without it, or when it fails, every
   * new partition counts as holding rows.
   */
  readEmptyPartitions?: (oids: number[]) => Promise<Set<number>>;
  /** The relations shapes and live queries are serving from right now. */
  relationsInUse: () => Iterable<RelationInfo>;
  /** Drops what was built on stale relations. Called only when there are some. */
  onStale: (stale: StaleRelation[]) => void;
  /**
   * Partitions that joined `relation`'s table empty and were accepted, so that what was
   * built on it can record them (and a restart does not report them).
   */
  onPartitionsAccepted?: (relation: RelationInfo, added: PartitionRef[]) => void;
  /**
   * These relations had columns without a number and now hold the catalog's, so that what
   * was built on them can save it (and a restart can tell a replaced column). Called again
   * on the next check when it returns false.
   */
  onColumnsNumbered?: (relations: RelationInfo[]) => boolean | void;
  /**
   * Runs after the tables are compared, in the same check and under the same deadline:
   * verifies (and repairs) the publication the tables are replicated through.
   */
  checkPublication?: () => Promise<void>;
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
  catalog: CatalogRelation | undefined,
  acceptedPartitions?: ReadonlyMap<number, PartitionRef>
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
  if (catalog.rowSecurity) {
    return {
      relation: rel,
      kind: "row-security",
      reason: `row-level security now applies to the server's role on ${name}`,
    };
  }
  if (rel.columns.length !== catalog.columns.length) {
    return {
      relation: rel,
      kind: "columns",
      reason: `column count of ${name} changed from ${rel.columns.length} to ${catalog.columns.length}`,
    };
  }
  for (let i = 0; i < rel.columns.length; i++) {
    const col = rel.columns[i]!;
    const now = catalog.columns[i]!;
    if (!sameWireColumn(col, now)) {
      return {
        relation: rel,
        kind: "columns",
        reason: `column ${i + 1} of ${name} changed from ${col.name}:${col.typeOid}/${col.typeMod} to ${now.name}:${now.typeOid}/${now.typeMod}`,
      };
    }
    if (col.attnum !== undefined && now.attnum !== undefined && col.attnum !== now.attnum) {
      return {
        relation: rel,
        kind: "columns",
        reason: `column ${col.name} of ${name} was dropped and added again`,
      };
    }
    // Only compare fields that were available when the snapshot was taken.
    const labels = now.enumLabels;
    if (
      (col.notNull !== undefined && now.notNull !== undefined && col.notNull !== now.notNull) ||
      (now.isKey !== undefined && col.isKey !== now.isKey) ||
      (col.enumLabels && labels && (
        col.enumLabels.length !== labels.length ||
        col.enumLabels.some((label, j) => label !== labels[j])
      ))
    ) {
      return {
        relation: rel,
        kind: "columns",
        reason: `key membership, nullability or enum labels changed for ${name}.${col.name}`,
      };
    }
  }
  return removedPartitions(rel, catalog, acceptedPartitions);
}

/**
 * Gives `rel`'s columns the catalog's numbers where they have none. Returns whether any did.
 * The columns are copied: stored shapes of one table share them (`numbered` keeps it so),
 * and each shape whose columns change must be saved.
 */
function numberColumns(
  rel: RelationInfo,
  catalog: CatalogRelation,
  numbered: Map<RelationInfo["columns"], RelationInfo["columns"]>
): boolean {
  if (!rel.columns.some((c, i) => c.attnum === undefined && catalog.columns[i]?.attnum !== undefined)) {
    return false;
  }
  let columns = numbered.get(rel.columns);
  if (!columns) {
    columns = rel.columns.map((c, i) => {
      const attnum = c.attnum ?? catalog.columns[i]?.attnum;
      return attnum === undefined ? c : { ...c, attnum };
    });
    numbered.set(rel.columns, columns);
  }
  rel.columns = columns;
  return true;
}

/**
 * The partitions `rel` was built on, by OID, plus those accepted since (they joined empty,
 * and their rows have been replicated into the shapes since); null when they are not to
 * be compared.
 */
function partitionsBuiltOn(
  rel: RelationInfo,
  catalog: CatalogRelation,
  accepted: ReadonlyMap<number, PartitionRef> | undefined
): Map<number, PartitionRef> | null {
  // Only a relation read as a partitioned table whose partitions all carry an OID.
  if (rel.relkind !== "p" || !rel.children || !catalog.partitions) return null;
  const out = new Map<number, { oid: number; schema: string; table: string }>();
  for (const child of rel.children) {
    if (child.oid === undefined) return null;
    out.set(child.oid, { oid: child.oid, schema: child.schema, table: child.table });
  }
  for (const [oid, p] of accepted ?? []) out.set(oid, p);
  return out;
}

/** A partition detached from `rel`'s table, or dropped, since `rel` was read. */
function removedPartitions(
  rel: RelationInfo,
  catalog: CatalogRelation,
  accepted: ReadonlyMap<number, PartitionRef> | undefined
): StaleRelation | null {
  const before = partitionsBuiltOn(rel, catalog, accepted);
  if (!before) return null;
  const now = new Set(catalog.partitions!.map((p) => p.oid));
  const removed = [...before.values()].filter((p) => !now.has(p.oid));
  if (removed.length === 0) return null;
  const names = removed.map((p) => `"${p.schema}"."${p.table}"`).join(", ");
  return {
    relation: rel,
    kind: "partitions",
    reason: `partition ${names} of "${rel.schema}"."${rel.table}" was detached or dropped`,
    partitions: catalog.partitions,
    removedPartitions: removed,
  };
}

/**
 * Partitions that joined `rel`'s table since `rel` was read, leaving out those already
 * accepted. Whether they make `rel` stale depends on whether they hold rows.
 */
export function addedPartitions(
  rel: RelationInfo,
  catalog: CatalogRelation | undefined,
  accepted?: ReadonlyMap<number, PartitionRef>
): PartitionRef[] {
  if (!catalog) return [];
  const before = partitionsBuiltOn(rel, catalog, accepted);
  if (!before) return [];
  return catalog.partitions!.filter((p) => !before.has(p.oid));
}

class CheckTimeoutError extends Error {}

export class SchemaWatcher {
  private readonly options: SchemaWatcherOptions;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private inFlight: Promise<SchemaCheckResult> | null = null;
  private stopped = false;
  private failing = false;
  /**
   * Partitions found empty when they joined a partitioned table after its relation was
   * read: nothing was missed, so they are not reported again once they get rows.
   */
  /** Relations whose column numbers are not saved yet. */
  private readonly unsaved = new Set<RelationInfo>();
  private readonly acceptedPartitions = new WeakMap<RelationInfo, Map<number, PartitionRef>>();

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
    // One deadline for every read of the check: a connection that stops answering must not
    // hold the check (and, at startup, the server) forever.
    const timeoutMs = this.options.timeoutMs ?? 30_000;
    const deadline = Date.now() + timeoutMs;
    const bounded = <T>(read: Promise<T>): Promise<T> => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      return Promise.race([
        read,
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            this.options.onTimeout?.();
            reject(new CheckTimeoutError(`schema check timed out after ${timeoutMs} ms`));
          }, Math.max(0, deadline - Date.now()));
        }),
      ]).finally(() => clearTimeout(timer));
    };
    const result = await this.checkTables(bounded);
    if (this.options.checkPublication && !this.stopped) {
      await bounded(this.options.checkPublication());
    }
    return result;
  }

  private async checkTables(
    bounded: <T>(read: Promise<T>) => Promise<T>
  ): Promise<SchemaCheckResult> {
    const relations = [...this.options.relationsInUse()];
    const checked = new Set(
      relations.map((r) => r.oid).filter((oid) => Number.isInteger(oid) && oid > 0 && oid <= 0xffff_ffff)
    );
    const oids = [...checked];
    if (oids.length === 0) return { checkedTables: 0, stale: [] };

    const catalog = await bounded(this.options.readCatalog(oids));

    // Only relations still in use once the catalog is read: a replication `Relation` message
    // may have dropped the old instances meanwhile, and their replacements (built on the new
    // columns) must not be dropped again. Relations created after the read are compared on
    // the next check.
    const stillInUse = new Set(this.options.relationsInUse());
    const stale: StaleRelation[] = [];
    const grown: AddedPartitions[] = [];
    const sharedColumns = new Map<RelationInfo["columns"], RelationInfo["columns"]>();
    const seen = new Set<RelationInfo>();
    for (const rel of relations) {
      if (!stillInUse.has(rel)) continue;
      if (seen.has(rel)) continue;
      seen.add(rel);
      if (!checked.has(rel.oid)) continue;
      const accepted = this.acceptedPartitions.get(rel);
      const problem = compareWithCatalog(rel, catalog.get(rel.oid), accepted);
      if (problem) {
        stale.push(problem);
        continue;
      }
      if (numberColumns(rel, catalog.get(rel.oid)!, sharedColumns)) this.unsaved.add(rel);
      const added = addedPartitions(rel, catalog.get(rel.oid), accepted);
      if (added.length > 0) grown.push({ relation: rel, added });
    }
    for (const rel of this.unsaved) if (!stillInUse.has(rel)) this.unsaved.delete(rel);
    if (this.unsaved.size > 0 && this.options.onColumnsNumbered?.([...this.unsaved]) !== false) {
      this.unsaved.clear();
    }
    if (grown.length > 0) {
      const late = await this.sortAddedPartitions(grown, catalog, bounded);
      // The sizes were read after the in-use check: look again, for the same reason.
      const inUseNow = new Set(this.options.relationsInUse());
      stale.push(...late.filter((s) => inUseNow.has(s.relation)));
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

  /**
   * Sorts partitions that joined since a relation was read. One that holds no data brought
   * no rows with it and is accepted; one that holds data (attached with rows, or written
   * since) makes the relation stale. When the sizes cannot be read, every one counts as
   * holding data.
   */
  private async sortAddedPartitions(
    grown: AddedPartitions[],
    catalog: Map<number, CatalogRelation>,
    bounded: <T>(read: Promise<T>) => Promise<T>
  ): Promise<StaleRelation[]> {
    const oids = [...new Set(grown.flatMap((g) => g.added.map((p) => p.oid)))];
    let empty = new Set<number>();
    if (this.options.readEmptyPartitions) {
      try {
        empty = await bounded(this.options.readEmptyPartitions(oids));
      } catch (err) {
        // A stuck connection fails the whole check (it is retried on a fresh one). Any
        // other failure, such as a lock timeout, counts every new partition as holding rows.
        if (err instanceof CheckTimeoutError) throw err;
        empty = new Set();
      }
    }
    const stale: StaleRelation[] = [];
    for (const { relation, added } of grown) {
      const withRows = added.filter((p) => !empty.has(p.oid));
      if (withRows.length === 0) {
        let accepted = this.acceptedPartitions.get(relation);
        if (!accepted) {
          accepted = new Map();
          this.acceptedPartitions.set(relation, accepted);
        }
        for (const p of added) accepted.set(p.oid, p);
        this.options.onPartitionsAccepted?.(relation, added);
        continue;
      }
      const names = withRows.map((p) => `"${p.schema}"."${p.table}"`).join(", ");
      stale.push({
        relation,
        kind: "partitions",
        reason: `partition ${names} joined "${relation.schema}"."${relation.table}" holding rows that were never replicated`,
        partitions: catalog.get(relation.oid)?.partitions ?? [],
        removedPartitions: [],
      });
    }
    return stale;
  }
}

/**
 * One query for all OIDs: each table's name and its live columns in `attnum` order, read
 * the same way the snapshot reads them (`attnum > 0 AND NOT attisdropped`), and for a
 * partitioned table every partition below it. It reads catalogs only and takes no lock on
 * the tables.
 */
export function catalogQuery(oids: readonly number[]): string {
  const list = oids.map((o) => String(Math.floor(o))).join(",");
  return `SELECT c.oid::int8 AS oid, n.nspname AS schema_name, c.relname AS rel_name,
  pg_catalog.row_security_active(c.oid) AS row_security,
  COALESCE((SELECT json_agg(json_build_array(
      a.attname, a.atttypid::int8, a.atttypmod, a.attnotnull,
      COALESCE(a.attnum = ANY(pk.indkey), false),
      CASE WHEN t.typtype = 'e' OR t.typcategory = 'A' THEN (
        SELECT json_agg(e.enumlabel ORDER BY e.enumsortorder)
        FROM pg_catalog.pg_enum e
        WHERE e.enumtypid = CASE WHEN t.typcategory = 'A' THEN t.typelem ELSE t.oid END
      ) END,
      a.attnum
    ) ORDER BY a.attnum)
    FROM pg_catalog.pg_attribute a
    JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
    WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped), '[]'::json)::text AS columns,
  CASE WHEN c.relkind = 'p' THEN COALESCE((
    WITH RECURSIVE tree(oid) AS (
      SELECT i.inhrelid FROM pg_catalog.pg_inherits i WHERE i.inhparent = c.oid
      UNION SELECT i.inhrelid FROM pg_catalog.pg_inherits i JOIN tree t ON i.inhparent = t.oid
    )
    SELECT json_agg(json_build_array(pc.oid::int8, pn.nspname, pc.relname) ORDER BY pc.oid)
    FROM tree JOIN pg_catalog.pg_class pc ON pc.oid = tree.oid
    JOIN pg_catalog.pg_namespace pn ON pn.oid = pc.relnamespace), '[]'::json)::text END AS partitions
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_catalog.pg_index pk ON pk.indrelid = c.oid AND pk.indisprimary
WHERE c.oid = ANY('{${list}}'::oid[])`;
}

export function parseCatalogRows(
  rows: ReadonlyArray<Record<string, string | null>>
): Map<number, CatalogRelation> {
  const out = new Map<number, CatalogRelation>();
  for (const row of rows) {
    const oid = Number(row.oid);
    const cols = JSON.parse(row.columns ?? "[]") as Array<
      [string, number, number, boolean, boolean, string[] | null, number?]
    >;
    const entry: CatalogRelation = {
      oid,
      schema: row.schema_name ?? "",
      table: row.rel_name ?? "",
      columns: cols.map(([name, typeOid, typeMod, notNull, isKey, enumLabels, attnum]) => ({
        name,
        typeOid: Number(typeOid),
        typeMod: Number(typeMod),
        ...(notNull !== undefined && { notNull, isKey }),
        ...(enumLabels && { enumLabels }),
        ...(attnum != null && { attnum: Number(attnum) }),
      })),
    };
    if (row.row_security === "t" || row.row_security === "true") entry.rowSecurity = true;
    if (row.partitions != null) {
      const parts = JSON.parse(row.partitions) as Array<[number, string, string]>;
      entry.partitions = parts.map(([poid, schema, table]) => ({ oid: Number(poid), schema, table }));
    }
    out.set(oid, entry);
  }
  return out;
}

/**
 * The partitions among `oids` whose main fork is empty: a table created empty has none, a
 * table that ever held a row has at least one page. Partitioned tables and foreign tables
 * hold no data of their own and count as empty (their own partitions are asked about
 * separately). `pg_relation_size` takes a brief share lock on each table, so this runs only
 * when partitions joined, and gives up after `lock_timeout` behind a conflicting lock.
 */
export function emptyPartitionsQuery(oids: readonly number[]): string {
  const list = oids.map((o) => String(Math.floor(o))).join(",");
  return `SET lock_timeout = '2s';
SELECT c.oid::int8 AS oid FROM pg_catalog.pg_class c
WHERE c.oid = ANY('{${list}}'::oid[])
  AND (c.relkind NOT IN ('r', 'm', 't') OR pg_catalog.pg_relation_size(c.oid) = 0);
RESET lock_timeout`;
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
    const res = await this.run(catalogQuery(oids));
    return parseCatalogRows(res[0]?.rows ?? []);
  }

  async readEmptyPartitions(oids: number[]): Promise<Set<number>> {
    const res = await this.run(emptyPartitionsQuery(oids));
    const rows = res.find((r) => r.commandTag.startsWith("SELECT"))?.rows ?? [];
    return new Set(rows.map((r) => Number(r.oid)));
  }

  /** Runs any read-only query on the check's connection. */
  query(sql: string): Promise<Awaited<ReturnType<PostgresWireClient["query"]>>> {
    return this.run(sql);
  }

  private async run(sql: string): Promise<Awaited<ReturnType<PostgresWireClient["query"]>>> {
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
      const res = await client.query(sql);
      client.unref();
      if (this.client !== client) throw new Error("catalog connection abandoned");
      return res;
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
  invalidateShapesForChangedPartitions(
    changes: Iterable<{ relation: RelationInfo; removed: Array<{ oid: number; schema: string; table: string }> }>
  ): void;
  adoptEmptyPartitions(relation: RelationInfo, added: PartitionRef[]): void;
}

/** What `startSchemaWatcher` needs from `LiveQueryManager`. */
export interface LiveQuerySchemaTarget {
  relationsInUse(): Iterable<RelationInfo>;
  invalidateQueriesForRelations(relations: Iterable<{ oid?: number; schema: string; table: string }>): void;
  handleSchemaChange(evt: { previous: RelationInfo; current: RelationInfo }): void;
  /** Drops only the queries built on these relation objects; `handleSchemaChange` otherwise. */
  invalidateQueriesBuiltOn?(relations: Iterable<RelationInfo>): void;
  adoptEmptyPartitions?(relation: RelationInfo, added: PartitionRef[]): void;
  /** Saves relations changed in place (`onColumnsNumbered`). */
  saveRelations?(relations: Iterable<RelationInfo>): boolean;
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
  shapes?: ShapeSchemaTarget;
  liveQueries: LiveQuerySchemaTarget;
  /** Verifies the publication on each check, reading through the check's connection. */
  checkPublication?: (
    read: (sql: string) => Promise<Awaited<ReturnType<PostgresWireClient["query"]>>>
  ) => Promise<void>;
  log?: (entry: Record<string, unknown>) => void;
}): Promise<RunningSchemaWatcher> {
  const reader = new CatalogReader(options.databaseUrl, options.pgStreamFactory);
  const log = options.log ?? ((entry) => console.error(JSON.stringify(entry)));
  const watcher = new SchemaWatcher({
    readCatalog: (oids) => reader.read(oids),
    readEmptyPartitions: (oids) => reader.readEmptyPartitions(oids),
    relationsInUse: function* () {
      if (options.shapes) yield* options.shapes.relationsInUse();
      yield* options.liveQueries.relationsInUse();
    },
    onStale: (stale) => {
      const gone = stale.filter((s) => s.kind === "gone").map((s) => s.relation);
      // Row-level security on a synced table: the table still exists (its place in a
      // partition hierarchy is kept), but what was built on it is dropped, so clients start
      // over and their new first sync is refused (#114).
      const secured = stale.filter((s) => s.kind === "row-security").map((s) => s.relation);
      if (secured.length > 0) {
        options.shapes?.invalidateShapesForChangedColumns(secured);
        options.liveQueries.invalidateQueriesForRelations(secured);
      }
      const changed = stale.filter((s) => s.kind === "columns").map((s) => s.relation);
      const regrouped = stale.filter((s) => s.kind === "partitions");
      if (gone.length > 0) {
        options.shapes?.invalidateShapesForRelations(gone);
        options.liveQueries.invalidateQueriesForRelations(gone);
      }
      // Only what was built on the old form: a query made on the same table after the
      // change holds the new form and stays.
      const dropBuiltOn = (relations: RelationInfo[]) => {
        if (options.liveQueries.invalidateQueriesBuiltOn) {
          options.liveQueries.invalidateQueriesBuiltOn(relations);
        } else {
          for (const rel of relations) {
            options.liveQueries.handleSchemaChange({ previous: rel, current: rel });
          }
        }
      };
      if (changed.length > 0) {
        options.shapes?.invalidateShapesForChangedColumns(changed);
        dropBuiltOn(changed);
      }
      if (regrouped.length > 0) {
        options.shapes?.invalidateShapesForChangedPartitions(
          regrouped.map((s) => ({ relation: s.relation, removed: s.removedPartitions ?? [] }))
        );
        dropBuiltOn(regrouped.map((s) => s.relation));
      }
    },
    onPartitionsAccepted: (relation, added) => {
      options.shapes?.adoptEmptyPartitions(relation, added);
      options.liveQueries.adoptEmptyPartitions?.(relation, added);
    },
    onColumnsNumbered: (relations) => options.liveQueries.saveRelations?.(relations),
    checkPublication: options.checkPublication
      ? () => options.checkPublication!((sql) => reader.query(sql))
      : undefined,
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
