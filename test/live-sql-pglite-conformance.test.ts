/**
 * Ground-Truth PostgreSQL Conformance Test Suite for Arbitrary Live SQL & IVM.
 *
 * Uses real PostgreSQL (`@electric-sql/pglite` WASM Postgres engine) as both:
 * 1. The system of record capturing exact row-level `INSERT` / `UPDATE` / `DELETE` / `TRUNCATE`
 *    (including `ON UPDATE/DELETE CASCADE` and multi-table `WITH` transactions) into
 *    `CommittedTransaction` batches, and
 * 2. The ground-truth SQL oracle: after initial snapshot AND after every single mutation
 *    transaction, asserts that BOTH the IVM circuit output AND a client materializing only
 *    the `ShapeLogStore` `insert`/`update`/`delete` log stream match real PostgreSQL's
 *    `SELECT` output 100%!
 *
 * Ports and expands test suites from:
 * - `sraoss/pg_ivm` (`sql/pg_ivm.sql` and `sql/outer_join.sql`) — PLUS all queries `pg_ivm`
 *   rejected (`UNION`/`INTERSECT`/`EXCEPT`, `ORDER BY ... LIMIT ... OFFSET`, `HAVING`,
 *   window functions `OVER (...)`, `DISTINCT ON`, `COUNT(DISTINCT)`, `FILTER (WHERE ...)`,
 *   expressions over aggregates, correlated scalar subqueries, `NOT IN` with `NULL`s,
 *   `ANY`/`ALL` subqueries, `LATERAL`, `WITH RECURSIVE` CTEs, and `VALUES`)
 * - `electric-sql/electric-circuits` (`conformance-subquery-scenarios.test.ts`)
 * - Randomized differential property-based fuzz testing against PostgreSQL
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { PGlite } from "@electric-sql/pglite";
import {
  canonicalValueKey,
  isChangeMessage,
  LiveQueryInstance,
  LiveQueryManager,
  SqliteShapeLogStore,
  MessageParser,
  type CommittedTransaction,
  type RelationColumn,
  type RelationInfo,
  type RowData,
  type ShapeDefinition,
  type SnapshotProvider,
  type TableSnapshot,
  type WalChange,
} from "../src/index.ts";

interface TrackedSubscription {
  readonly label: string;
  readonly sql: string;
  readonly params: readonly unknown[];
  readonly ordered: boolean;
  readonly instance: LiveQueryInstance;
  readonly clientMap: Map<string, { row: RowData; sortKey?: string }>;
  lastReadOffset: string;
}

class PgliteIvmOracleHarness {
  public readonly db: PGlite;
  public readonly store: SqliteShapeLogStore;
  public readonly manager: LiveQueryManager;
  private readonly relations = new Map<string, RelationInfo>();
  private readonly subs: TrackedSubscription[] = [];
  private lsn = 100n;
  private xid = 10;

  private constructor(db: PGlite) {
    this.db = db;
    this.store = new SqliteShapeLogStore(":memory:");

    const snapshotProvider: SnapshotProvider = {
      getRelationInfo: async (schema, table) => {
        return this.loadRelationInfo(schema, table);
      },
      queryTableSnapshot: async (def: ShapeDefinition): Promise<TableSnapshot> => {
        const rel = await this.loadRelationInfo(def.schema, def.table);
        const res = await this.db.query<RowData>(
          `SELECT * FROM "${def.schema}"."${def.table}"`
        );
        return {
          relation: rel,
          lsn: this.lsn,
          rows: res.rows,
        };
      },
    };

    this.manager = new LiveQueryManager({
      store: this.store,
      snapshotProvider,
    });
  }

  public static async create(): Promise<PgliteIvmOracleHarness> {
    const db = new PGlite();
    await db.exec(`
      CREATE TABLE _ivm_cdc_log (
        seq bigserial PRIMARY KEY,
        schemaname text NOT NULL,
        tablename text NOT NULL,
        op text NOT NULL,
        old_data jsonb,
        new_data jsonb
      );

      CREATE OR REPLACE FUNCTION _ivm_cdc_row_trg() RETURNS trigger AS $$
      BEGIN
        IF (TG_OP = 'INSERT') THEN
          INSERT INTO _ivm_cdc_log (schemaname, tablename, op, new_data)
          VALUES (TG_TABLE_SCHEMA, TG_TABLE_NAME, 'I', to_jsonb(NEW));
          RETURN NEW;
        ELSIF (TG_OP = 'UPDATE') THEN
          INSERT INTO _ivm_cdc_log (schemaname, tablename, op, old_data, new_data)
          VALUES (TG_TABLE_SCHEMA, TG_TABLE_NAME, 'U', to_jsonb(OLD), to_jsonb(NEW));
          RETURN NEW;
        ELSIF (TG_OP = 'DELETE') THEN
          INSERT INTO _ivm_cdc_log (schemaname, tablename, op, old_data)
          VALUES (TG_TABLE_SCHEMA, TG_TABLE_NAME, 'D', to_jsonb(OLD));
          RETURN OLD;
        END IF;
        RETURN NULL;
      END;
      $$ LANGUAGE plpgsql;

      CREATE OR REPLACE FUNCTION _ivm_cdc_trunc_trg() RETURNS trigger AS $$
      BEGIN
        INSERT INTO _ivm_cdc_log (schemaname, tablename, op)
        VALUES (TG_TABLE_SCHEMA, TG_TABLE_NAME, 'T');
        RETURN NULL;
      END;
      $$ LANGUAGE plpgsql;
    `);
    return new PgliteIvmOracleHarness(db);
  }

  public async close(): Promise<void> {
    await this.db.close();
  }

  /**
   * Executes DDL (`CREATE TABLE ...`) and attaches CDC triggers to all user tables in `public`.
   */
  public async setupSchema(ddlSql: string): Promise<void> {
    await this.db.exec(ddlSql);
    const tbls = await this.db.query<{ schemaname: string; tablename: string }>(`
      SELECT schemaname, tablename
      FROM pg_tables
      WHERE schemaname NOT IN ('pg_catalog', 'information_schema')
        AND tablename <> '_ivm_cdc_log'
    `);
    for (const { schemaname, tablename } of tbls.rows) {
      const key = `${schemaname}.${tablename}`;
      if (this.relations.has(key)) continue;
      await this.loadRelationInfo(schemaname, tablename);
      await this.db.exec(`
        DROP TRIGGER IF EXISTS _ivm_row_trg ON "${schemaname}"."${tablename}";
        CREATE TRIGGER _ivm_row_trg
          AFTER INSERT OR UPDATE OR DELETE ON "${schemaname}"."${tablename}"
          FOR EACH ROW EXECUTE FUNCTION _ivm_cdc_row_trg();
        DROP TRIGGER IF EXISTS _ivm_trunc_trg ON "${schemaname}"."${tablename}";
        CREATE TRIGGER _ivm_trunc_trg
          AFTER TRUNCATE ON "${schemaname}"."${tablename}"
          FOR EACH STATEMENT EXECUTE FUNCTION _ivm_cdc_trunc_trg();
      `);
    }
    // Clear any initial seed rows executed inside `setupSchema` from `_ivm_cdc_log`
    await this.db.exec(`TRUNCATE _ivm_cdc_log`);
  }

  private async loadRelationInfo(
    schema: string,
    table: string
  ): Promise<RelationInfo> {
    const key = `${schema}.${table}`;
    const cached = this.relations.get(key);
    if (cached) return cached;

    const oidRes = await this.db.query<{ oid: number }>(
      `SELECT c.oid::int AS oid
       FROM pg_class c
       JOIN pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname = $1 AND c.relname = $2`,
      [schema, table]
    );
    const oid = oidRes.rows[0]?.oid ?? Math.floor(Math.random() * 100_000) + 1000;

    const colsRes = await this.db.query<{
      attname: string;
      atttypid: number;
      typname: string;
      attndims: number;
      attnotnull: boolean;
      is_pk: boolean;
    }>(
      `SELECT
         a.attname,
         a.atttypid::int AS atttypid,
         CASE WHEN t.typtype = 'e' THEN 'text'
              WHEN t.typcategory = 'A' THEN COALESCE(et.typname, 'text')
              ELSE t.typname END AS typname,
         CASE WHEN t.typcategory = 'A' THEN GREATEST(1, a.attndims) ELSE 0 END::int AS attndims,
         a.attnotnull,
         EXISTS (
           SELECT 1 FROM pg_index i
           WHERE i.indrelid = a.attrelid AND i.indisprimary AND a.attnum = ANY(i.indkey)
         ) AS is_pk
       FROM pg_attribute a
       JOIN pg_type t ON t.oid = a.atttypid
       LEFT JOIN pg_type et ON et.oid = t.typelem
       WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped
       ORDER BY a.attnum`,
      [oid]
    );

    const columns: RelationColumn[] = colsRes.rows.map((r) => ({
      name: r.attname,
      typeOid: r.atttypid,
      typeName: r.typname,
      typeMod: -1,
      isKey: r.is_pk,
      notNull: r.attnotnull,
      dimensions: r.attndims,
    }));

    const rel: RelationInfo = {
      oid,
      schema,
      table,
      replicaIdentity: "f",
      columns,
    };
    this.relations.set(key, rel);
    return rel;
  }

  /**
   * Subscribes a Live SQL query, drains its initial `ShapeLogStore` snapshot into a simulated
   * client state map, and immediately asserts 100% parity with real PostgreSQL (`PGlite`).
   */
  public async subscribe(
    sql: string,
    options?: {
      params?: readonly unknown[];
      ordered?: boolean;
      label?: string;
    }
  ): Promise<TrackedSubscription> {
    const params = options?.params ?? [];
    const { instance } = await this.manager.getOrCreateQuery({ sql, params, sortKeys: true });
    const sub: TrackedSubscription = {
      label: options?.label ?? sql,
      sql,
      params,
      ordered: options?.ordered ?? false,
      instance,
      clientMap: new Map(),
      lastReadOffset: "-1",
    };
    this.drainLogIntoClient(sub);
    this.subs.push(sub);
    await this.assertSubscriptionMatchesPostgres(sub, "initial snapshot");
    return sub;
  }

  /**
   * Executes one or more SQL DML statements (`INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `WITH ...`)
   * as an atomic transaction in `PGlite`, replays the captured WAL delta into `LiveQueryManager`,
   * drains the HTTP log deltas into every subscribed client, and asserts every subscription
   * matches real PostgreSQL!
   */
  public async mutateAndVerify(dmlSql: string): Promise<void> {
    await this.db.exec(`TRUNCATE _ivm_cdc_log`);
    await this.db.exec(dmlSql);

    const cdcRes = await this.db.query<{
      schemaname: string;
      tablename: string;
      op: string;
      old_data: RowData | null;
      new_data: RowData | null;
    }>(`SELECT schemaname, tablename, op, old_data, new_data FROM _ivm_cdc_log ORDER BY seq ASC`);
    await this.db.exec(`TRUNCATE _ivm_cdc_log`);

    const changes: WalChange[] = [];
    for (const row of cdcRes.rows) {
      const rel = await this.loadRelationInfo(row.schemaname, row.tablename);
      if (row.op === "I" && row.new_data) {
        changes.push({
          kind: "insert",
          relation: rel,
          newRow: row.new_data,
        });
      } else if (row.op === "U" && row.new_data) {
        changes.push({
          kind: "update",
          relation: rel,
          oldRow: row.old_data,
          keyRow: row.old_data,
          newRow: row.new_data,
          unchangedToastColumns: new Set(),
        });
      } else if (row.op === "D" && row.old_data) {
        changes.push({
          kind: "delete",
          relation: rel,
          oldRow: row.old_data,
          keyRow: row.old_data,
        });
      } else if (row.op === "T") {
        changes.push({
          kind: "truncate",
          relations: [rel],
          cascade: false,
          restartIdentity: false,
        });
      }
    }

    if (changes.length > 0) {
      this.lsn += 10n;
      this.xid += 1;
      const tx: CommittedTransaction = {
        xid: this.xid,
        lsn: this.lsn,
        commitTimestampUs: BigInt(Date.now()) * 1000n,
        changes,
      };
      await this.manager.applyTransaction(tx);
    }

    for (const sub of this.subs) {
      this.drainLogIntoClient(sub);
      await this.assertSubscriptionMatchesPostgres(sub, `after DML: ${dmlSql.trim()}`);
    }
  }

  private drainLogIntoClient(sub: TrackedSubscription): void {
    const parser = new MessageParser();
    const schema = sub.instance.getSchema();
    while (true) {
      const chunk = sub.instance.readChunk(sub.lastReadOffset, 10_000);
      if (chunk.entries.length === 0) break;
      sub.lastReadOffset = chunk.nextOffset;
      for (const msg of chunk.entries) {
        if (!isChangeMessage(msg)) continue;
        const op = msg.headers.operation;
        const sortKey = msg.headers.sort_key;
        const decodedVal = parser.transformRow(msg.value, schema) as RowData;
        if (op === "delete") {
          sub.clientMap.delete(msg.key);
        } else if (op === "insert") {
          sub.clientMap.set(msg.key, { row: decodedVal, sortKey });
        } else if (op === "update") {
          const prev = sub.clientMap.get(msg.key);
          sub.clientMap.set(msg.key, {
            row: prev ? { ...prev.row, ...decodedVal } : decodedVal,
            sortKey: sortKey ?? prev?.sortKey,
          });
        }
      }
      if (!chunk.hasMore) break;
    }
  }

  private async assertSubscriptionMatchesPostgres(
    sub: TrackedSubscription,
    stepDesc: string
  ): Promise<void> {
    const pgRes = await this.db.query<RowData>(sub.sql, [...sub.params]);
    const expectedRows = pgRes.rows.map(normalizeRowForComparison);
    const engineRows = sub.instance
      .getCurrentOrderedRows()
      .map(normalizeRowForComparison);

    const clientEntries = [...sub.clientMap.entries()];
    if (sub.ordered) {
      // What a client does: order by `sort_key` (code units), then by message key.
      for (const [key, v] of clientEntries) {
        assert.equal(
          typeof v.sortKey,
          "string",
          `[${sub.label}] row ${key} of an ordered query has no sort_key (${stepDesc})`
        );
      }
      clientEntries.sort(([ka, a], [kb, b]) =>
        a.sortKey! < b.sortKey!
          ? -1
          : a.sortKey! > b.sortKey!
            ? 1
            : ka < kb
              ? -1
              : ka > kb
                ? 1
                : 0
      );
    }
    const clientRows = clientEntries.map(([, v]) =>
      normalizeRowForComparison(v.row)
    );

    if (sub.ordered) {
      assert.deepEqual(
        engineRows,
        expectedRows,
        `[${sub.label}] Engine ordered rows diverged from Postgres (${stepDesc})`
      );
      assert.deepEqual(
        clientRows,
        expectedRows,
        `[${sub.label}] Stream-materialized ordered rows diverged from Postgres (${stepDesc})`
      );
    } else {
      assert.deepEqual(
        sortRowsCanonical(engineRows),
        sortRowsCanonical(expectedRows),
        `[${sub.label}] Engine multiset diverged from Postgres (${stepDesc})`
      );
      assert.deepEqual(
        sortRowsCanonical(clientRows),
        sortRowsCanonical(expectedRows),
        `[${sub.label}] Stream-materialized multiset diverged from Postgres (${stepDesc})`
      );
    }
  }
}

function normalizeRowForComparison(row: RowData): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const k of Object.keys(row).sort()) {
    out[k] = normalizeScalarForComparison(row[k]);
  }
  return out;
}

function normalizeScalarForComparison(v: unknown): unknown {
  if (v === null || v === undefined) return null;
  if (typeof v === "bigint") {
    const n = Number(v);
    return Number.isSafeInteger(n) ? n : v.toString(10);
  }
  if (typeof v === "string" && /^-?\d+(?:\.\d+)?$/.test(v.trim())) {
    // PGlite returns `numeric` / `int8` (`COUNT`, `SUM`, `AVG`) as decimal strings (e.g. `"25.0000000000000000"`).
    const n = Number(v);
    if (!Number.isNaN(n) && Number.isFinite(n)) {
      return Math.abs(n) < 1e-12 ? 0 : Number(n.toPrecision(12));
    }
  }
  if (typeof v === "number") {
    if (!Number.isFinite(v)) return v;
    return Math.abs(v) < 1e-12 ? 0 : Number(v.toPrecision(12));
  }
  if (v instanceof Date) {
    return v.toISOString();
  }
  if (Array.isArray(v)) {
    return v.map(normalizeScalarForComparison);
  }
  if (typeof v === "object") {
    return normalizeRowForComparison(v as RowData);
  }
  return v;
}

function sortRowsCanonical(
  rows: Array<Record<string, unknown>>
): Array<Record<string, unknown>> {
  return [...rows].sort((a, b) => {
    const ka = canonicalValueKey(a);
    const kb = canonicalValueKey(b);
    return ka < kb ? -1 : ka > kb ? 1 : 0;
  });
}

// ============================================================================
// 1. Ported `sraoss/pg_ivm` Core SQL IVM Suite (`sql/pg_ivm.sql`)
// ============================================================================

describe("Live SQL IVM vs Real Postgres (PGlite): pg_ivm core suite", () => {
  it("maintains INNER JOIN USING, DISTINCT vs bag duplicates, GROUP BY aggregates, global empty-table aggregates, and TRUNCATE", async () => {
    const h = await PgliteIvmOracleHarness.create();
    try {
      await h.setupSchema(`
        CREATE TABLE mv_base_a (i int, j int);
        CREATE TABLE mv_base_b (i int, k int);
        INSERT INTO mv_base_a VALUES (1,10), (2,20), (3,30), (4,40), (5,50);
        INSERT INTO mv_base_b VALUES (1,101), (2,102), (3,103), (4,104);
      `);

      await h.subscribe(
        "SELECT i, j, k FROM mv_base_a a INNER JOIN mv_base_b b USING(i)",
        { label: "inner_join_using" }
      );
      await h.subscribe("SELECT j FROM mv_base_a", { label: "bag_duplicates" });
      await h.subscribe("SELECT DISTINCT j FROM mv_base_a", {
        label: "distinct_j",
      });
      await h.subscribe(
        "SELECT i, SUM(j) AS s, COUNT(i) AS ci, COUNT(*) AS cstar, AVG(j) AS av, MIN(j) AS mn, MAX(j) AS mx FROM mv_base_a GROUP BY i",
        { label: "grouped_agg" }
      );
      await h.subscribe(
        "SELECT SUM(j) AS sum, COUNT(j) AS count, AVG(j) AS avg, MIN(j) AS min_j, MAX(j) AS max_j FROM mv_base_a",
        { label: "global_agg_no_group" }
      );

      // Join move-in, update, delete
      await h.mutateAndVerify("INSERT INTO mv_base_b VALUES (5, 105)");
      await h.mutateAndVerify("UPDATE mv_base_a SET j = 0 WHERE i = 1");
      await h.mutateAndVerify("DELETE FROM mv_base_b WHERE (i, k) = (5, 105)");

      // Duplicate insert & partial delete (bag vs DISTINCT + MIN/MAX extremum removal!)
      await h.mutateAndVerify("INSERT INTO mv_base_a VALUES (6, 20), (2, 100), (2, 5)");
      await h.mutateAndVerify("UPDATE mv_base_a SET j = 200 WHERE (i, j) = (2, 100)");
      await h.mutateAndVerify("DELETE FROM mv_base_a WHERE (i, j) = (2, 20)");
      await h.mutateAndVerify("DELETE FROM mv_base_a WHERE (i, j) = (2, 5)");
      await h.mutateAndVerify("DELETE FROM mv_base_a WHERE (i, j) = (2, 200)");

      // NULL group keys & MIN/MAX runner-up transitions under NULL group
      await h.mutateAndVerify(
        "INSERT INTO mv_base_a VALUES (NULL, 1), (NULL, 3), (NULL, 5)"
      );
      await h.mutateAndVerify("DELETE FROM mv_base_a WHERE i IS NULL AND j = 1");
      await h.mutateAndVerify("DELETE FROM mv_base_a WHERE i IS NULL AND j = 5");

      // TRUNCATE base tables — global aggregate MUST emit 1 row `{ sum: null, count: 0, avg: null }`!
      await h.mutateAndVerify("TRUNCATE mv_base_b");
      await h.mutateAndVerify("TRUNCATE mv_base_a");

      // Repopulate after TRUNCATE
      await h.mutateAndVerify("INSERT INTO mv_base_a VALUES (10, 500)");
      await h.mutateAndVerify("INSERT INTO mv_base_b VALUES (10, 999)");
    } finally {
      await h.close();
    }
  });

  it("maintains self-joins, simultaneous multi-table CTE DML transactions, and FK ON UPDATE/DELETE CASCADE", async () => {
    const h = await PgliteIvmOracleHarness.create();
    try {
      await h.setupSchema(`
        CREATE TABLE base_t (i int, v int);
        INSERT INTO base_t VALUES (1, 10), (2, 20), (3, 30);

        CREATE TABLE base_r (i int, v int);
        CREATE TABLE base_s (i int, v int);
        INSERT INTO base_r VALUES (1, 10), (2, 20), (3, 30);
        INSERT INTO base_s VALUES (1, 100), (2, 200), (3, 300);

        CREATE TABLE ri1 (i int PRIMARY KEY);
        CREATE TABLE ri2 (i int PRIMARY KEY REFERENCES ri1(i) ON UPDATE CASCADE ON DELETE CASCADE, v int);
        INSERT INTO ri1 VALUES (1), (2), (3);
        INSERT INTO ri2 VALUES (1, 10), (2, 20), (3, 30);
      `);

      await h.subscribe(
        "SELECT t1.v AS v1, t2.v AS v2 FROM base_t AS t1 JOIN base_t AS t2 ON t1.i = t2.i",
        { label: "self_join" }
      );
      await h.subscribe(
        "WITH t AS (SELECT * FROM base_t) SELECT t1.v AS v1, t2.v AS v2 FROM t AS t1 JOIN t AS t2 ON t1.i = t2.i",
        { label: "multiply_referenced_cte_self_join" }
      );
      await h.subscribe(
        "SELECT r.v AS rv, s.v AS sv FROM base_r AS r JOIN base_s AS s USING(i)",
        { label: "simultaneous_multi_table" }
      );
      await h.subscribe(
        "SELECT ri1.i AS i1, ri2.i AS i2, ri2.v FROM ri1 JOIN ri2 USING(i)",
        { label: "fk_cascade" }
      );

      await h.mutateAndVerify("INSERT INTO base_t VALUES (4, 40)");
      await h.mutateAndVerify("DELETE FROM base_t WHERE i = 1");
      await h.mutateAndVerify("UPDATE base_t SET v = v * 10 WHERE i = 2");

      // Multi-op CTE DML on self-joined table in 1 atomic transaction (pg_ivm.sql line 216)
      await h.mutateAndVerify(`
        WITH
          ins_t1 AS (INSERT INTO base_t VALUES (5, 50) RETURNING 1),
          ins_t2 AS (INSERT INTO base_t VALUES (6, 60) RETURNING 1),
          upd_t  AS (UPDATE base_t SET v = v + 100 RETURNING 1),
          dlt_t  AS (DELETE FROM base_t WHERE i IN (4, 5) RETURNING 1)
        SELECT 1
      `);

      // Simultaneous changes across both sides of a join in 1 transaction (pg_ivm.sql line 241)
      await h.mutateAndVerify(`
        WITH
          ins_r  AS (INSERT INTO base_r VALUES (1, 11) RETURNING 1),
          ins_r2 AS (INSERT INTO base_r VALUES (3, 33) RETURNING 1),
          ins_s  AS (INSERT INTO base_s VALUES (2, 222) RETURNING 1),
          upd_r  AS (UPDATE base_r SET v = v + 1000 WHERE i = 2 RETURNING 1),
          dlt_s  AS (DELETE FROM base_s WHERE i = 3 RETURNING 1)
        SELECT 1
      `);

      // Foreign-key ON UPDATE CASCADE & ON DELETE CASCADE
      await h.mutateAndVerify("UPDATE ri1 SET i = 10 WHERE i = 1");
      await h.mutateAndVerify("DELETE FROM ri1 WHERE i = 2");
    } finally {
      await h.close();
    }
  });
});

// ============================================================================
// 2. Arbitrary Subqueries & Queries `pg_ivm` Disallowed (Correlated Scalar,
//    EXISTS in OR/CASE, NOT IN with NULLs, ANY/ALL, LATERAL, WITH RECURSIVE,
//    Window Functions, Set Ops, DISTINCT ON, HAVING, ORDER BY + LIMIT/OFFSET)
// ============================================================================

describe("Live SQL IVM vs Real Postgres (PGlite): arbitrary subqueries & advanced SQL beyond pg_ivm", () => {
  it("maintains correlated & uncorrelated EXISTS, OR EXISTS, CASE EXISTS, nested EXISTS, NOT IN with NULLs, ANY/ALL, and composite tuple IN", async () => {
    const h = await PgliteIvmOracleHarness.create();
    try {
      await h.setupSchema(`
        CREATE TABLE mv_base_a (i int, j int);
        CREATE TABLE mv_base_b (i int, k int);
        INSERT INTO mv_base_a VALUES (1, 10), (2, 20), (3, 30), (4, 40), (NULL, 99);
        INSERT INTO mv_base_b VALUES (1, 101), (1, 111), (3, 103);
      `);

      await h.subscribe(
        "SELECT a.i, a.j FROM mv_base_a a WHERE EXISTS (SELECT 1 FROM mv_base_b b WHERE a.i = b.i)",
        { label: "exists_basic" }
      );
      await h.subscribe(
        "SELECT a.j FROM mv_base_a a WHERE EXISTS (SELECT 1 FROM mv_base_b b WHERE a.i = b.i)",
        { label: "exists_unprojected_corr_col" }
      );
      await h.subscribe(
        "SELECT a.i, a.j FROM mv_base_a a WHERE EXISTS (SELECT 1 FROM mv_base_b b WHERE a.i = b.i) OR a.i > 2",
        { label: "exists_under_or" }
      );
      await h.subscribe(
        "SELECT * FROM mv_base_a a WHERE CASE EXISTS (SELECT 1 FROM mv_base_b b WHERE a.i = b.i) WHEN true THEN false ELSE true END",
        { label: "case_exists_anti" }
      );
      await h.subscribe(
        "SELECT EXISTS (SELECT 1 FROM mv_base_b WHERE k > 500) AS has_big, a.i FROM mv_base_a a",
        { label: "uncorrelated_exists_in_select" }
      );
      await h.subscribe(
        "SELECT i, j FROM mv_base_a WHERE i NOT IN (SELECT i FROM mv_base_b WHERE k < 200)",
        { label: "not_in_with_null_semantics" }
      );
      await h.subscribe(
        "SELECT i, j FROM mv_base_a WHERE j > ALL (SELECT k - 90 FROM mv_base_b WHERE i IS NOT NULL)",
        { label: "quantified_gt_all" }
      );
      await h.subscribe(
        "SELECT i, j FROM mv_base_a WHERE (i, j) IN (SELECT i, k - 91 FROM mv_base_b)",
        { label: "composite_tuple_in_subquery" }
      );

      await h.mutateAndVerify("INSERT INTO mv_base_b VALUES (2, 111), (6, 600)");
      // Inject a NULL into mv_base_b.i -> in SQL, `i NOT IN (SELECT i FROM mv_base_b ...)` MUST immediately become empty!
      await h.mutateAndVerify("INSERT INTO mv_base_b VALUES (NULL, 150)");
      // Remove the NULL from mv_base_b.i -> `NOT IN` rows MUST immediately reappear!
      await h.mutateAndVerify("DELETE FROM mv_base_b WHERE i IS NULL");

      await h.mutateAndVerify("UPDATE mv_base_a SET i = 2 WHERE j = 40");
      await h.mutateAndVerify("DELETE FROM mv_base_b WHERE i = 1");
      await h.mutateAndVerify("TRUNCATE mv_base_b");
    } finally {
      await h.close();
    }
  });

  it("maintains correlated scalar subqueries (including Kim's COUNT(*)=0 empty-group case), non-equi correlations, and LATERAL joins", async () => {
    const h = await PgliteIvmOracleHarness.create();
    try {
      await h.setupSchema(`
        CREATE TABLE departments (id int PRIMARY KEY, name text, budget int);
        CREATE TABLE employees (id int PRIMARY KEY, dept_id int, name text, salary int);
        INSERT INTO departments VALUES (1, 'Eng', 300), (2, 'Sales', 150), (3, 'Legal', 100);
        INSERT INTO employees VALUES
          (10, 1, 'Alice', 120),
          (11, 1, 'Bob', 100),
          (12, 2, 'Cara', 90);
      `);

      // Correlated scalar subqueries in SELECT (COUNT(*) must be 0, SUM must be NULL for Legal dept 3!)
      await h.subscribe(
        `SELECT
           d.id,
           d.name,
           (SELECT COUNT(*) FROM employees e WHERE e.dept_id = d.id) AS headcount,
           (SELECT SUM(e.salary) FROM employees e WHERE e.dept_id = d.id) AS payroll,
           (SELECT MAX(e.salary) FROM employees e WHERE e.dept_id = d.id) AS top_salary
         FROM departments d`,
        { label: "correlated_scalar_select_kims_count" }
      );

      // Correlated scalar AVG in WHERE: employees earning strictly above their department average
      await h.subscribe(
        `SELECT e.id, e.name, e.salary
         FROM employees e
         WHERE e.salary > (SELECT AVG(e2.salary) FROM employees e2 WHERE e2.dept_id = e.dept_id)`,
        { label: "above_dept_avg_correlated_where" }
      );

      // Non-equi correlated subquery: departments that have at least one employee earning >= 40% of dept budget
      await h.subscribe(
        `SELECT d.id, d.name
         FROM departments d
         WHERE EXISTS (
           SELECT 1 FROM employees e
           WHERE e.dept_id = d.id AND e.salary * 10 >= d.budget * 4
         )`,
        { label: "non_equi_correlated_exists" }
      );

      // LEFT JOIN LATERAL top-1 highest paid employee per department
      await h.subscribe(
        `SELECT d.id AS dept_id, d.name AS dept_name, top_emp.name AS top_earner, top_emp.salary
         FROM departments d
         LEFT JOIN LATERAL (
           SELECT e.name, e.salary
           FROM employees e
           WHERE e.dept_id = d.id
           ORDER BY e.salary DESC, e.id ASC
           LIMIT 1
         ) top_emp ON true`,
        { label: "left_join_lateral_top1" }
      );

      // Empty-FROM LATERAL (`pg_ivm.sql` line 707)
      await h.subscribe(
        `SELECT d.id, calc.half_budget
         FROM departments d, LATERAL (SELECT d.budget / 2 AS half_budget) calc`,
        { label: "empty_from_lateral" }
      );

      await h.mutateAndVerify("INSERT INTO employees VALUES (13, 3, 'Dan', 110)");
      await h.mutateAndVerify("INSERT INTO employees VALUES (14, 2, 'Eve', 130)");
      await h.mutateAndVerify("UPDATE employees SET salary = 140 WHERE id = 11");
      await h.mutateAndVerify("DELETE FROM employees WHERE dept_id = 1");
      await h.mutateAndVerify("UPDATE departments SET budget = 500 WHERE id = 2");
    } finally {
      await h.close();
    }
  });

  it("maintains WITH RECURSIVE hierarchies, Window Functions (OVER), Set Operations (UNION/INTERSECT/EXCEPT), DISTINCT ON, HAVING, FILTER, and ORDER BY LIMIT/OFFSET", async () => {
    const h = await PgliteIvmOracleHarness.create();
    try {
      await h.setupSchema(`
        CREATE TABLE folders (id int PRIMARY KEY, parent_id int, name text);
        INSERT INTO folders VALUES
          (1, NULL, 'root'),
          (2, 1, 'docs'),
          (3, 2, 'specs'),
          (4, NULL, 'other'),
          (5, 4, 'orphan_child');

        CREATE TABLE sales_a (region text, rep text, amount int);
        CREATE TABLE sales_b (region text, rep text, amount int);
        INSERT INTO sales_a VALUES
          ('west', 'alice', 100),
          ('west', 'bob', 250),
          ('west', 'cara', 250),
          ('east', 'dan', 180),
          ('east', 'erin', 90);
        INSERT INTO sales_b VALUES
          ('west', 'alice', 100),
          ('east', 'erin', 90),
          ('south', 'frank', 300);
      `);

      // 1. WITH RECURSIVE folder subtree under `id = 1`
      await h.subscribe(
        `WITH RECURSIVE tree AS (
           SELECT id, parent_id, name, 0 AS depth FROM folders WHERE id = 1
           UNION ALL
           SELECT f.id, f.parent_id, f.name, t.depth + 1
           FROM folders f
           JOIN tree t ON f.parent_id = t.id
         )
         SELECT id, name, depth FROM tree`,
        { label: "with_recursive_tree" }
      );

      // 2. Window Functions: ROW_NUMBER, RANK, DENSE_RANK, LAG, and running SUM OVER (PARTITION BY ... ORDER BY ...)
      await h.subscribe(
        `SELECT
           region,
           rep,
           amount,
           ROW_NUMBER() OVER (PARTITION BY region ORDER BY amount DESC, rep ASC) AS rn,
           RANK() OVER (PARTITION BY region ORDER BY amount DESC) AS rnk,
           DENSE_RANK() OVER (PARTITION BY region ORDER BY amount DESC) AS drnk,
           LAG(rep, 1, 'none') OVER (PARTITION BY region ORDER BY amount DESC, rep ASC) AS prev_rep,
           SUM(amount) OVER (PARTITION BY region ORDER BY amount DESC, rep ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_total
         FROM sales_a`,
        { label: "window_functions" }
      );

      // 3. DISTINCT ON + ORDER BY
      await h.subscribe(
        `SELECT DISTINCT ON (region) region, rep, amount
         FROM sales_a
         ORDER BY region ASC, amount DESC, rep ASC`,
        { label: "distinct_on_top_rep_per_region", ordered: true }
      );

      // 4. HAVING + FILTER (WHERE ...) + COUNT(DISTINCT) + expressions over aggregates
      await h.subscribe(
        `SELECT
           region,
           COUNT(*) FILTER (WHERE amount >= 150) AS big_deals,
           COUNT(DISTINCT amount) AS distinct_amounts,
           SUM(amount) * 2 AS double_sum
         FROM sales_a
         GROUP BY region
         HAVING SUM(amount) > 200`,
        { label: "having_filter_distinct_agg" }
      );

      // 5. Set Operations: UNION, UNION ALL, INTERSECT, EXCEPT
      await h.subscribe(
        "SELECT region, rep FROM sales_a UNION SELECT region, rep FROM sales_b",
        { label: "setop_union" }
      );
      await h.subscribe(
        "SELECT region, rep FROM sales_a UNION ALL SELECT region, rep FROM sales_b",
        { label: "setop_union_all" }
      );
      await h.subscribe(
        "SELECT region, rep FROM sales_a INTERSECT SELECT region, rep FROM sales_b",
        { label: "setop_intersect" }
      );
      await h.subscribe(
        "SELECT region, rep FROM sales_a EXCEPT SELECT region, rep FROM sales_b",
        { label: "setop_except" }
      );

      // 6. Ordered Top-K Pagination (`ORDER BY ... LIMIT 3 OFFSET 1`)
      await h.subscribe(
        "SELECT region, rep, amount FROM sales_a ORDER BY amount DESC, rep ASC LIMIT 3 OFFSET 1",
        { label: "top_k_limit_offset", ordered: true }
      );

      // Mutate recursive hierarchy: attach `other` (4) under `docs` (2) -> brings 4 and 5 into subtree!
      await h.mutateAndVerify("UPDATE folders SET parent_id = 2 WHERE id = 4");
      // Detach `docs` (2) -> drops 2, 3, 4, 5 from subtree!
      await h.mutateAndVerify("UPDATE folders SET parent_id = NULL WHERE id = 2");

      // Mutate sales_a & sales_b to exercise window rankings, DISTINCT ON flips, HAVING threshold crossings, set ops, and Top-K move-in/out!
      await h.mutateAndVerify("INSERT INTO sales_a VALUES ('east', 'gina', 400)");
      await h.mutateAndVerify("UPDATE sales_a SET amount = 50 WHERE rep = 'bob'");
      await h.mutateAndVerify("DELETE FROM sales_b WHERE rep = 'alice'");
      await h.mutateAndVerify("INSERT INTO sales_b VALUES ('east', 'dan', 180)");
      await h.mutateAndVerify("DELETE FROM sales_a WHERE region = 'east'");
    } finally {
      await h.close();
    }
  });
});

// ============================================================================
// 3. Ported `sraoss/pg_ivm` 3-Way Outer Join Matrix (`sql/outer_join.sql`)
// ============================================================================

describe("Live SQL IVM vs Real Postgres (PGlite): pg_ivm 3-way outer join matrix", () => {
  it("maintains FULL+FULL, FULL+LEFT, FULL+RIGHT, DISTINCT outer joins, NULL keys, bag duplicates, non-equi residual ON clauses, and TRUNCATE", async () => {
    const h = await PgliteIvmOracleHarness.create();
    try {
      await h.setupSchema(`
        CREATE TABLE base_r (i int);
        CREATE TABLE base_s (i int, j int);
        CREATE TABLE base_t (j int);
        INSERT INTO base_r VALUES (1), (2), (3), (3), (NULL);
        INSERT INTO base_s VALUES (2, 1), (2, 2), (3, 1), (4, 1), (4, 2), (NULL, 2);
        INSERT INTO base_t VALUES (2), (3), (3), (NULL);
      `);

      await h.subscribe(
        "SELECT r.i AS ri, s.i AS si, s.j AS sj, t.j AS tj FROM base_r r FULL JOIN base_s s ON r.i = s.i FULL JOIN base_t t ON s.j = t.j",
        { label: "3way_full_full" }
      );
      await h.subscribe(
        "SELECT DISTINCT r.i AS ri, s.i AS si, s.j AS sj, t.j AS tj FROM base_r r FULL JOIN base_s s ON r.i = s.i FULL JOIN base_t t ON s.j = t.j",
        { label: "3way_full_full_distinct" }
      );
      await h.subscribe(
        "SELECT r.i AS ri, s.i AS si, s.j AS sj, t.j AS tj FROM base_r r FULL JOIN base_s s ON r.i = s.i LEFT JOIN base_t t ON s.j = t.j",
        { label: "3way_full_left" }
      );
      await h.subscribe(
        "SELECT r.i AS ri, s.i AS si, s.j AS sj, t.j AS tj FROM base_r r FULL JOIN base_s s ON r.i = s.i RIGHT JOIN base_t t ON s.j = t.j",
        { label: "3way_full_right" }
      );
      // Outer join with residual non-equi ON predicate (`s.j > 1`)!
      await h.subscribe(
        "SELECT r.i AS ri, s.i AS si, s.j AS sj FROM base_r r LEFT JOIN base_s s ON r.i = s.i AND s.j > 1",
        { label: "left_join_residual_non_equi_on" }
      );
      await h.subscribe(
        "SELECT r.i AS ri, s.i AS si, s.j AS sj FROM base_r r FULL JOIN base_s s ON r.i = s.i AND s.j > 1",
        { label: "full_join_residual_non_equi_on" }
      );

      await h.mutateAndVerify("INSERT INTO base_r VALUES (1), (4), (5)");
      await h.mutateAndVerify("INSERT INTO base_s VALUES (1, 3), (2, 3)");
      await h.mutateAndVerify("INSERT INTO base_t VALUES (1), (4)");
      await h.mutateAndVerify("DELETE FROM base_r WHERE i = 3");
      await h.mutateAndVerify("DELETE FROM base_s WHERE i = 2");
      await h.mutateAndVerify("DELETE FROM base_t WHERE j = 3");
      await h.mutateAndVerify("TRUNCATE base_s");
      await h.mutateAndVerify("INSERT INTO base_s VALUES (1, 2), (5, 4)");
      await h.mutateAndVerify("TRUNCATE base_r");
    } finally {
      await h.close();
    }
  });
});

// ============================================================================
// 4. Ported `electric-circuits` Conformance Scenarios & Differential Fuzz Test
// ============================================================================

describe("Live SQL IVM vs Real Postgres (PGlite): electric-circuits conformance & random fuzz", () => {
  it("passes electric-circuits depth-3 subquery chains, sibling filter masking, and diamond multi-path re-parenting", async () => {
    const h = await PgliteIvmOracleHarness.create();
    try {
      await h.setupSchema(`
        CREATE TABLE l1 (id int PRIMARY KEY, active bool);
        CREATE TABLE l2 (id int PRIMARY KEY, l1_id int);
        CREATE TABLE l3 (id int PRIMARY KEY, l2_id int);
        CREATE TABLE l4 (id int PRIMARY KEY, l3_id int, status text);

        INSERT INTO l1 VALUES (1, false), (2, true);
        INSERT INTO l2 VALUES (1, 1), (2, 2);
        INSERT INTO l3 VALUES (1, 1), (2, 2);
        INSERT INTO l4 VALUES (1, 1, 'published'), (2, 2, 'published');

        CREATE TABLE organizations (id int PRIMARY KEY);
        CREATE TABLE org_tags (id int PRIMARY KEY, org_id int, tag text);
        CREATE TABLE teams (id int PRIMARY KEY, org_id int);
        CREATE TABLE projects (id int PRIMARY KEY, team_id int);
        CREATE TABLE tasks (id int PRIMARY KEY, project_id int, title text);

        INSERT INTO organizations VALUES (1), (2);
        INSERT INTO org_tags VALUES (1, 1, 'premium'), (2, 2, 'premium');
        INSERT INTO teams VALUES (10, 1), (20, 2);
        INSERT INTO projects VALUES (100, 10), (200, 20);
        INSERT INTO tasks VALUES (1000, 100, 'Ship IVM');
      `);

      // Depth-3 chain + sibling `status = 'published'` condition
      await h.subscribe(
        `SELECT id, l3_id, status FROM l4
         WHERE status = 'published'
           AND l3_id IN (
             SELECT id FROM l3 WHERE l2_id IN (
               SELECT id FROM l2 WHERE l1_id IN (
                 SELECT id FROM l1 WHERE active = true
               )
             )
           )`,
        { label: "depth_3_chain_with_sibling" }
      );

      // Diamond multi-path query expressed both via nested IN and 4-table JOIN DISTINCT
      await h.subscribe(
        `SELECT DISTINCT t.id, t.title
         FROM tasks t
         JOIN projects p ON p.id = t.project_id
         JOIN teams tm ON tm.id = p.team_id
         JOIN organizations o ON o.id = tm.org_id
         JOIN org_tags ot ON ot.org_id = o.id
         WHERE ot.tag = 'premium'`,
        { label: "diamond_4way_join" }
      );

      // Activate root l1=1 -> l4=1 moves in
      await h.mutateAndVerify("UPDATE l1 SET active = true WHERE id = 1");
      // Move l4=1 to draft while parent stays active -> sibling condition must evict l4=1
      await h.mutateAndVerify("UPDATE l4 SET status = 'draft' WHERE id = 1");
      await h.mutateAndVerify("UPDATE l4 SET status = 'published' WHERE id = 1");
      // Deactivate l1=2 -> l4=2 leaves; re-parent l3=1 to inactive l2=2 -> l4=1 leaves
      await h.mutateAndVerify("UPDATE l1 SET active = false WHERE id = 2");
      await h.mutateAndVerify("UPDATE l3 SET l2_id = 2 WHERE id = 1");

      // Re-parent team 10 from premium org 1 to premium org 2 and drop org 1's premium tag in same tx -> task 1000 stays!
      await h.mutateAndVerify(`
        UPDATE teams SET org_id = 2 WHERE id = 10;
        DELETE FROM org_tags WHERE org_id = 1;
      `);
      // Drop org 2's premium tag -> task 1000 leaves
      await h.mutateAndVerify("DELETE FROM org_tags WHERE org_id = 2");
    } finally {
      await h.close();
    }
  });

  it("converges identically to Postgres across 40 deterministic pseudo-random multi-table fuzz transactions", async () => {
    const h = await PgliteIvmOracleHarness.create();
    try {
      await h.setupSchema(`
        CREATE TABLE users (id int PRIMARY KEY, org_id int, tier text);
        CREATE TABLE orders (id int PRIMARY KEY, user_id int, amount int, status text);
        INSERT INTO users VALUES (1, 10, 'pro'), (2, 10, 'free'), (3, 20, 'pro');
        INSERT INTO orders VALUES (1, 1, 50, 'paid'), (2, 1, 30, 'open'), (3, 2, 100, 'paid');
      `);

      await h.subscribe(
        `SELECT u.id, u.org_id, u.tier, COALESCE(SUM(o.amount), 0) AS total_spent, COUNT(o.id) AS order_cnt
         FROM users u
         LEFT JOIN orders o ON o.user_id = u.id AND o.status = 'paid'
         GROUP BY u.id, u.org_id, u.tier
         ORDER BY total_spent DESC, u.id ASC
         LIMIT 5`,
        { label: "fuzz_left_join_group_limit", ordered: true }
      );

      await h.subscribe(
        `SELECT o.id, o.amount
         FROM orders o
         WHERE EXISTS (
           SELECT 1 FROM users u WHERE u.id = o.user_id AND u.tier = 'pro'
         )
         AND o.amount >= (SELECT COALESCE(AVG(o2.amount), 0) FROM orders o2 WHERE o2.user_id = o.user_id)`,
        { label: "fuzz_correlated_exists_and_avg" }
      );

      // Deterministic PRNG (mulberry32) so failures are 100% reproducible
      let seed = 0xdeadbeef;
      const rand = () => {
        seed |= 0;
        seed = (seed + 0x6d2b79f5) | 0;
        let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
        t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
        return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
      };

      let nextUserId = 4;
      let nextOrderId = 4;
      const tiers = ["free", "pro", "enterprise"];
      const statuses = ["open", "paid", "refunded"];

      for (let step = 0; step < 40; step++) {
        const r = rand();
        if (r < 0.25) {
          const uid = nextUserId++;
          const org = Math.floor(rand() * 3 + 1) * 10;
          const tier = tiers[Math.floor(rand() * tiers.length)]!;
          await h.mutateAndVerify(
            `INSERT INTO users VALUES (${uid}, ${org}, '${tier}')`
          );
        } else if (r < 0.55) {
          const oid = nextOrderId++;
          const uid = Math.floor(rand() * Math.max(1, nextUserId - 1)) + 1;
          const amt = Math.floor(rand() * 200) + 5;
          const st = statuses[Math.floor(rand() * statuses.length)]!;
          await h.mutateAndVerify(
            `INSERT INTO orders VALUES (${oid}, ${uid}, ${amt}, '${st}')`
          );
        } else if (r < 0.8) {
          const oid = Math.floor(rand() * Math.max(1, nextOrderId - 1)) + 1;
          const amt = Math.floor(rand() * 250) + 1;
          const st = statuses[Math.floor(rand() * statuses.length)]!;
          await h.mutateAndVerify(
            `UPDATE orders SET amount = ${amt}, status = '${st}' WHERE id = ${oid}`
          );
        } else if (r < 0.92) {
          const uid = Math.floor(rand() * Math.max(1, nextUserId - 1)) + 1;
          const tier = tiers[Math.floor(rand() * tiers.length)]!;
          await h.mutateAndVerify(
            `UPDATE users SET tier = '${tier}' WHERE id = ${uid}`
          );
        } else {
          const oid = Math.floor(rand() * Math.max(1, nextOrderId - 1)) + 1;
          await h.mutateAndVerify(`DELETE FROM orders WHERE id = ${oid}`);
        }
      }
    } finally {
      await h.close();
    }
  });

  it("matches Postgres on equivalent timestamptz instants across timezone offsets, microsecond precision, window peer groups, and ::text casts", async () => {
    const h = await PgliteIvmOracleHarness.create();
    try {
      await h.setupSchema(`
        CREATE TABLE ts_events (
          id int PRIMARY KEY,
          occurred_at timestamptz NOT NULL,
          raw_label text NOT NULL
        );
        INSERT INTO ts_events VALUES
          (1, '2026-01-01 00:00:00+00', '2026-01-01 00:00:00+00'),
          (2, '2026-01-01 00:00:01+00', '2025-12-31 19:00:00-05'),
          (3, '2026-01-01 00:00:02+00', '2026-01-01 00:00:00+00');
      `);

      await h.subscribe(
        `SELECT
           '2026-01-01 00:00:00+00'::timestamptz = '2025-12-31 19:00:00-05'::timestamptz AS tz_eq,
           '2026-01-01 00:00:00+00'::text = '2025-12-31 19:00:00-05'::text AS txt_eq,
           '2026-01-01 00:00:00.000100+00'::timestamptz < '2026-01-01 00:00:00.000200+00'::timestamptz AS micro_lt`,
        { label: "timestamptz_vs_text_scalars" }
      );

      await h.subscribe(
        `SELECT id
         FROM ts_events
         WHERE occurred_at = '2025-12-31 19:00:00-05'
         ORDER BY id ASC`,
        { label: "timestamptz_col_cross_tz_predicate", ordered: true }
      );

      await h.subscribe(
        `SELECT label, RANK() OVER (ORDER BY ts ASC) AS rnk
         FROM (
           VALUES
             ('utc', '2026-01-01 00:00:00+00'::timestamptz),
             ('est', '2025-12-31 19:00:00-05'::timestamptz),
             ('later_micro', '2026-01-01 00:00:00.000100+00'::timestamptz)
         ) AS v(label, ts)
         ORDER BY rnk ASC, label ASC`,
        { label: "timestamptz_window_peers", ordered: true }
      );

      await h.mutateAndVerify(
        `INSERT INTO ts_events VALUES (4, '2025-12-31 19:00:00-05', 'inserted_est')`
      );

      // JSON null cast (`'null'::jsonb IS NULL` -> false), `VALUES ... ORDER BY ... LIMIT`, and `WINDOW ... EXCLUDE`
      await h.subscribe(
        `SELECT
           ('null'::jsonb IS NULL) AS jnull_is_sql_null,
           ('null'::jsonb = 'null'::jsonb) AS jnull_eq,
           (SELECT x FROM (VALUES (1), (3), (2) ORDER BY 1 DESC LIMIT 1 OFFSET 1) AS v(x)) AS second_val`,
        { label: "json_null_cast_and_values_order_limit" }
      );

      await h.subscribe(
        `SELECT
           k,
           COUNT(*) OVER (ORDER BY grp RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS ex_cur,
           COUNT(*) OVER (ORDER BY grp RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP) AS ex_grp,
           COUNT(*) OVER (ORDER BY grp RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES) AS ex_ties
         FROM (VALUES (1, 'a'), (2, 'a'), (3, 'b')) AS t(k, grp)
         ORDER BY k ASC`,
        { label: "window_frame_exclusions", ordered: true }
      );

      // JSON null extraction (`->` / `#>` vs `->>` / `#>>` vs missing keys) and Unicode code-point string slicing
      await h.subscribe(
        `SELECT
           (('{"a":null}'::jsonb -> 'a') IS NULL) AS arrow_jnull_is_null,
           (('{"a":null}'::jsonb ->> 'a') IS NULL) AS arrow_text_jnull_is_null,
           (('{"a":null}'::jsonb -> 'missing') IS NULL) AS arrow_missing_is_null,
           (('{"a":[null]}'::jsonb #> '{a,0}') IS NULL) AS path_jnull_is_null,
           (('{"a":[null]}'::jsonb #>> '{a,0}') IS NULL) AS path_text_jnull_is_null,
           left('😀x', 1) AS left_emoji,
           right('😀x', 1) AS right_emoji,
           substring('😀x', 2, 1) AS sub_after_emoji,
           position('x' IN '😀x') AS pos_after_emoji`,
        { label: "json_null_extract_and_unicode_strings" }
      );
    } finally {
      await h.close();
    }
  });
});
