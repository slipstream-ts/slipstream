/**
 * Tables of every kind: what a shape or live query on them holds, and what it does to the application.
 *
 * A database is more than plain tables with an `id`. This file points shapes at the
 * other kinds (partitioned tables and their partitions, inherited tables, generated
 * columns, tables without a key, the same name in two schemas, names that need quoting,
 * composite and changing keys) and at things that are not tables at all, and holds the
 * server to three rules:
 *
 * 1. What a client ends up with is what Postgres has. Every step is checked twice: for
 *    a client that followed the shape from the start, and for one that arrives new.
 * 2. Where the server cannot do that, it says so with a 4xx. It does not serve rows it
 *    cannot keep right, and it does not answer 5xx.
 * 3. The application's own statements keep working. A shape must never make an INSERT,
 *    UPDATE or DELETE of the application fail.
 *
 * Postgres is the oracle throughout: the expected rows are read with plain SQL at the
 * moment of the comparison.
 *
 * Known gaps are marked with their issue and fail under SECURITY_STRICT=1.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { TargetServer, knownGap, openAdmin, qs, request, rowsOf, sleep, uniqueTag } from "./harness.ts";
import { ShapeMirror, canonicalRow } from "./mirror.ts";

/** A shape on a parent table makes the application's UPDATE and DELETE fail on its children. */
const ISSUE_WRITES = "(#110)";
/** Partitions attached, detached or dropped under a shape on the parent go unnoticed. */
const ISSUE_PARTITIONS = "(#111)";
/** Generated columns, inherited columns, rows without a key, 500 for what cannot be published. */
const ISSUE_KINDS = "(#112)";
/** A live query on a partitioned table or an inheritance parent never sees a change in the child tables. */
const ISSUE_LIVE = "(#118)";

const pgAvailable = await probeLivePostgres();

const T = `tk_${uniqueTag()}`.toLowerCase().replace(/[^a-z0-9_]/g, "_");

/** A change the server is not told about by a write: it has this long to notice. */
const NOTICED_WITHIN_MS = 8_000;
const SERVER_ENV = { ELECTRIC_INSECURE: "true", ELECTRIC_SCHEMA_CHECK_INTERVAL_MS: "500" };

interface Shape {
  label: string;
  params: Record<string, string>;
  /** What the shape should hold, as SQL. */
  truth: string;
  /** `/v1/query` for a live query; a shape otherwise. */
  route?: "/v1/query";
  /** Known to be wrong at every step after the first answer, and why. */
  gap?: string;
  /** The known gap also covers the first answer. */
  gapFromStart?: boolean;
}

/** A live query as one more client of a scenario: the query is its own truth. */
function live(label: string, sql: string, gap?: string, gapFromStart = false): Shape {
  return { label, params: { sql }, truth: sql, route: "/v1/query", ...(gap ? { gap, gapFromStart } : {}) };
}

const LIVE_PARTITIONS = `a live query on a partitioned table never changes after its first answer ${ISSUE_LIVE}`;
const LIVE_CHILDREN = `a live query on a parent does not see changes in the tables that inherit from it ${ISSUE_LIVE}`;
const SHAPE_CASE = "a shape on a table with columns that differ only by case is refused with 400 as ambiguous (#165)";
const LIVE_CASE = `a live query on a table with columns that differ only by case is refused as ambiguous ${ISSUE_LIVE}`;

interface Step {
  label: string;
  sql: string[];
  /** No row of a synced table is written by this step, so nothing announces it. */
  unannounced?: boolean;
  /** Shapes (by label) known to be wrong after this step, and why. */
  gap?: { shapes: string[]; reason: string };
}

interface Scenario {
  name: string;
  setup: string[];
  shapes: Shape[];
  steps: Step[];
  cleanup: string[];
  /**
   * The server may also decline this kind of table: a 4xx on the first request passes
   * every step. Serving it wrongly does not.
   */
  mayRefuse?: boolean;
}

const SCENARIOS: Scenario[] = [
  {
    name: "a partitioned table",
    setup: [
      `CREATE TABLE ${T}_part (id int, region text, val text, PRIMARY KEY (id, region)) PARTITION BY LIST (region)`,
      `CREATE TABLE ${T}_part_eu PARTITION OF ${T}_part FOR VALUES IN ('eu')`,
      `CREATE TABLE ${T}_part_us PARTITION OF ${T}_part FOR VALUES IN ('us')`,
      `INSERT INTO ${T}_part VALUES (1,'eu','a'),(2,'us','b')`,
      `CREATE TABLE ${T}_part_ap (id int, region text, val text, PRIMARY KEY (id, region))`,
      `INSERT INTO ${T}_part_ap VALUES (50,'ap','already here')`,
    ],
    shapes: [
      { label: "the parent", params: { table: `${T}_part` }, truth: `SELECT * FROM ${T}_part` },
      { label: "one partition", params: { table: `${T}_part_eu` }, truth: `SELECT * FROM ${T}_part_eu` },
      { label: "the parent, filtered", params: { table: `${T}_part`, where: `val <> 'zzz'` }, truth: `SELECT * FROM ${T}_part WHERE val <> 'zzz'` },
      live("a live query on the parent", `SELECT id, region, val FROM ${T}_part`, LIVE_PARTITIONS),
      live("a live count per partition key", `SELECT region, count(*) AS n FROM ${T}_part GROUP BY region`, LIVE_PARTITIONS),
      live("a live query on one partition", `SELECT id, region, val FROM ${T}_part_eu`),
    ],
    steps: [
      { label: "rows written through the parent and straight into a partition", sql: [`INSERT INTO ${T}_part VALUES (3,'eu','c')`, `INSERT INTO ${T}_part_us VALUES (4,'us','d')`] },
      { label: "an update that moves a row to another partition", sql: [`UPDATE ${T}_part SET region = 'us' WHERE id = 1`] },
      { label: "a partition created later, then written", sql: [`CREATE TABLE ${T}_part_as PARTITION OF ${T}_part FOR VALUES IN ('as')`, `INSERT INTO ${T}_part VALUES (5,'as','e')`] },
      {
        label: "a table with rows attached as a partition",
        sql: [`ALTER TABLE ${T}_part ATTACH PARTITION ${T}_part_ap FOR VALUES IN ('ap')`],
        unannounced: true,
        gap: { shapes: ["the parent", "the parent, filtered"], reason: `the rows an attached partition brings with it never reach a shape on the parent ${ISSUE_PARTITIONS}` },
      },
      {
        label: "a write to the attached partition",
        sql: [`INSERT INTO ${T}_part VALUES (51,'ap','new')`],
        gap: { shapes: ["the parent", "the parent, filtered"], reason: `the rows an attached partition brings with it never reach a shape on the parent ${ISSUE_PARTITIONS}` },
      },
      {
        label: "a partition detached",
        sql: [`ALTER TABLE ${T}_part DETACH PARTITION ${T}_part_us`],
        unannounced: true,
        gap: { shapes: ["the parent", "the parent, filtered"], reason: `the rows of a detached partition stay in a shape on the parent until something else is written ${ISSUE_PARTITIONS}` },
      },
      {
        label: "writes to the detached table and to the parent",
        sql: [`INSERT INTO ${T}_part_us VALUES (60,'us','on its own now')`, `INSERT INTO ${T}_part VALUES (61,'eu','kept')`],
        // Before the single-engine rewrite the next write to the parent put the shape right. It no longer does.
        gap: { shapes: ["the parent", "the parent, filtered"], reason: `the rows of a detached partition stay in a shape on the parent, also after later writes ${ISSUE_PARTITIONS}` },
      },
      {
        label: "a partition dropped",
        sql: [`DROP TABLE ${T}_part_as`],
        unannounced: true,
        gap: { shapes: ["the parent", "the parent, filtered"], reason: `the rows of a dropped partition stay in a shape on the parent ${ISSUE_PARTITIONS}` },
      },
      { label: "a partition truncated", sql: [`TRUNCATE ${T}_part_eu`] },
    ],
    cleanup: [`DROP TABLE IF EXISTS ${T}_part CASCADE`, `DROP TABLE IF EXISTS ${T}_part_us`, `DROP TABLE IF EXISTS ${T}_part_ap`, `DROP TABLE IF EXISTS ${T}_part_as`],
  },
  {
    name: "a table that other tables inherit from",
    mayRefuse: true,
    setup: [
      `CREATE TABLE ${T}_inh (id int PRIMARY KEY, val text)`,
      `CREATE TABLE ${T}_inh_kid (extra text) INHERITS (${T}_inh)`,
      `INSERT INTO ${T}_inh VALUES (1,'a')`,
      `INSERT INTO ${T}_inh_kid VALUES (2,'b','only the child has this column')`,
    ],
    shapes: [
      { label: "the parent", params: { table: `${T}_inh` }, truth: `SELECT * FROM ${T}_inh` },
      live("a live query on the parent", `SELECT id, val FROM ${T}_inh`, LIVE_CHILDREN),
    ],
    steps: [
      {
        label: "a row inserted into the child",
        sql: [`INSERT INTO ${T}_inh_kid VALUES (3,'c','child only')`],
        gap: { shapes: ["the parent"], reason: `a child's row reaches the parent's shape with the child's own columns ${ISSUE_KINDS}` },
      },
      {
        label: "every row updated through the parent",
        sql: [`UPDATE ${T}_inh SET val = val || '!'`],
        gap: { shapes: ["the parent"], reason: `the application's UPDATE fails: the child was published without a replica identity ${ISSUE_WRITES}` },
      },
      {
        label: "a row deleted from the child",
        sql: [`DELETE FROM ${T}_inh_kid WHERE id = 2`],
        gap: { shapes: ["the parent"], reason: `the application's DELETE fails: the child was published without a replica identity ${ISSUE_WRITES}` },
      },
    ],
    cleanup: [`DROP TABLE IF EXISTS ${T}_inh CASCADE`],
  },
  {
    name: "a table with a generated column",
    mayRefuse: true,
    setup: [`CREATE TABLE ${T}_gen (id int PRIMARY KEY, a int, g int GENERATED ALWAYS AS (a * 2) STORED)`, `INSERT INTO ${T}_gen VALUES (1, 10)`],
    shapes: [
      { label: "every column", params: { table: `${T}_gen` }, truth: `SELECT * FROM ${T}_gen` },
      { label: "filtered on the generated column", params: { table: `${T}_gen`, where: `g > 30` }, truth: `SELECT * FROM ${T}_gen WHERE g > 30` },
      { label: "without the generated column", params: { table: `${T}_gen`, columns: `id,a` }, truth: `SELECT id, a FROM ${T}_gen` },
      live("a live query with the generated column", `SELECT id, a, g FROM ${T}_gen`),
      live("a live query filtered on the generated column", `SELECT id, a FROM ${T}_gen WHERE g > 30`),
    ],
    steps: [
      { label: "a row inserted", sql: [`INSERT INTO ${T}_gen VALUES (2, 20)`] },
      {
        label: "a row updated, which changes the generated value",
        sql: [`UPDATE ${T}_gen SET a = 30 WHERE id = 1`],
        gap: { shapes: ["every column", "filtered on the generated column"], reason: `an update leaves the old generated value in the shape, and a filter on it is decided by the old value ${ISSUE_KINDS}` },
      },
      {
        label: "another insert",
        sql: [`INSERT INTO ${T}_gen VALUES (3, 1)`],
        gap: { shapes: ["every column", "filtered on the generated column"], reason: `a later insert reaches the shape without its generated column ${ISSUE_KINDS}` },
      },
    ],
    cleanup: [`DROP TABLE IF EXISTS ${T}_gen`],
  },
  {
    // Two equal rows cannot be told apart by a client, so the comparison is on distinct
    // rows: a row is in the shape exactly as long as Postgres has at least one of it.
    name: "a table without a key",
    mayRefuse: true,
    setup: [`CREATE TABLE ${T}_nokey (a int, b text)`, `INSERT INTO ${T}_nokey VALUES (1,'x'),(1,'x'),(2,'y')`],
    shapes: [
      { label: "every row", params: { table: `${T}_nokey` }, truth: `SELECT DISTINCT * FROM ${T}_nokey` },
      live("a live count of each row", `SELECT a, b, count(*) AS n FROM ${T}_nokey GROUP BY a, b`),
    ],
    steps: [
      { label: "a second copy of a row inserted", sql: [`INSERT INTO ${T}_nokey VALUES (2,'y')`] },
      { label: "both copies updated", sql: [`UPDATE ${T}_nokey SET b = 'z' WHERE a = 2`] },
      {
        label: "one of two equal rows deleted",
        sql: [`DELETE FROM ${T}_nokey WHERE ctid = (SELECT min(ctid) FROM ${T}_nokey WHERE a = 1)`],
        gap: { shapes: ["every row"], reason: `deleting one of two equal rows removes the row from the shape while Postgres still has the other ${ISSUE_KINDS}` },
      },
      { label: "a new row inserted", sql: [`INSERT INTO ${T}_nokey VALUES (3,'w')`], gap: { shapes: ["every row"], reason: `deleting one of two equal rows removes the row from the shape while Postgres still has the other ${ISSUE_KINDS}` } },
    ],
    cleanup: [`DROP TABLE IF EXISTS ${T}_nokey`],
  },
  {
    name: "the same table name in two schemas",
    setup: [
      `CREATE SCHEMA ${T}_s2`,
      `CREATE TABLE public.${T}_twin (id int PRIMARY KEY, val text)`,
      `CREATE TABLE ${T}_s2.${T}_twin (id int PRIMARY KEY, val text)`,
      `INSERT INTO public.${T}_twin VALUES (1,'public')`,
      `INSERT INTO ${T}_s2.${T}_twin VALUES (1,'other')`,
    ],
    shapes: [
      { label: "the bare name", params: { table: `${T}_twin` }, truth: `SELECT * FROM public.${T}_twin` },
      { label: "public, spelled out", params: { table: `public.${T}_twin` }, truth: `SELECT * FROM public.${T}_twin` },
      { label: "the other schema", params: { table: `${T}_s2.${T}_twin` }, truth: `SELECT * FROM ${T}_s2.${T}_twin` },
      live("a live query on the bare name", `SELECT id, val FROM ${T}_twin`),
      live("a live query on the other schema", `SELECT id, val FROM ${T}_s2.${T}_twin`),
      live("a live join of the two", `SELECT p.id, p.val AS here, o.val AS there FROM public.${T}_twin p JOIN ${T}_s2.${T}_twin o ON o.id = p.id`),
    ],
    steps: [
      { label: "a row inserted into each", sql: [`INSERT INTO public.${T}_twin VALUES (2,'public')`, `INSERT INTO ${T}_s2.${T}_twin VALUES (3,'other')`] },
      { label: "only the other schema's table updated", sql: [`UPDATE ${T}_s2.${T}_twin SET val = 'changed'`] },
      { label: "the same key deleted in one and updated in the other", sql: [`DELETE FROM public.${T}_twin WHERE id = 1`, `UPDATE ${T}_s2.${T}_twin SET val = 'still here' WHERE id = 1`] },
    ],
    cleanup: [`DROP SCHEMA IF EXISTS ${T}_s2 CASCADE`, `DROP TABLE IF EXISTS public.${T}_twin`],
  },
  {
    name: "names that need quoting",
    setup: [
      `CREATE TABLE "${T} Mixed ""Q"" é" ("Id" int PRIMARY KEY, "select" text, "a b" text, "ü" text, "x""y" text)`,
      `INSERT INTO "${T} Mixed ""Q"" é" VALUES (1,'s','ab','u','xy')`,
      `CREATE TABLE ${T}_case ("Id" int PRIMARY KEY, id text)`,
      `INSERT INTO ${T}_case VALUES (1,'lower')`,
    ],
    shapes: [
      { label: "a quoted table name", params: { table: `"${T} Mixed ""Q"" é"` }, truth: `SELECT * FROM "${T} Mixed ""Q"" é"` },
      {
        label: "quoted columns, chosen and filtered",
        params: { table: `"${T} Mixed ""Q"" é"`, columns: `"Id","select","a b"`, where: `"select" <> 'no' AND "a b" IS NOT NULL` },
        truth: `SELECT "Id","select","a b" FROM "${T} Mixed ""Q"" é" WHERE "select" <> 'no' AND "a b" IS NOT NULL`,
      },
      {
        label: "two columns that differ only by case",
        params: { table: `${T}_case`, where: `id = 'lower' OR "Id" > 1` },
        truth: `SELECT * FROM ${T}_case WHERE id = 'lower' OR "Id" > 1`,
        gap: SHAPE_CASE,
        gapFromStart: true,
      },
      live("a live query with quoted names", `SELECT "Id", "select", "a b", "ü", "x""y" FROM "${T} Mixed ""Q"" é" WHERE "a b" IS NOT NULL`),
      live("a live query on columns that differ only by case", `SELECT "Id", id FROM ${T}_case WHERE id = 'lower'`, LIVE_CASE, true),
    ],
    steps: [
      { label: "rows inserted", sql: [`INSERT INTO "${T} Mixed ""Q"" é" VALUES (2,'t','cd','v','z')`, `INSERT INTO ${T}_case VALUES (2,'x')`] },
      { label: "rows updated in and out of the filter", sql: [`UPDATE "${T} Mixed ""Q"" é" SET "a b" = NULL WHERE "Id" = 1`, `UPDATE ${T}_case SET id = 'lower' WHERE "Id" = 2`] },
    ],
    cleanup: [`DROP TABLE IF EXISTS "${T} Mixed ""Q"" é"`, `DROP TABLE IF EXISTS ${T}_case`],
  },
  {
    name: "keys of several columns, keys that change",
    setup: [
      `CREATE TABLE ${T}_key (a text, b int, val text, PRIMARY KEY (a, b))`,
      `INSERT INTO ${T}_key VALUES ('x/y', 1, 'v'), ('x', 1, 'w'), ('"q"', 2, 'u'), ('', 3, 'empty'), ('a/1', 4, 's')`,
      `CREATE TABLE ${T}_uniq (id int PRIMARY KEY, u text UNIQUE NOT NULL, val text)`,
      `ALTER TABLE ${T}_uniq REPLICA IDENTITY USING INDEX ${T}_uniq_u_key`,
      `INSERT INTO ${T}_uniq VALUES (1,'one','a')`,
    ],
    shapes: [
      { label: "a two-column key", params: { table: `${T}_key` }, truth: `SELECT * FROM ${T}_key` },
      { label: "a table the application gave another replica identity", params: { table: `${T}_uniq` }, truth: `SELECT * FROM ${T}_uniq` },
      live("a live query on the two-column key", `SELECT a, b, val FROM ${T}_key`),
      live("a live query on the table with another replica identity", `SELECT id, u, val FROM ${T}_uniq`),
    ],
    steps: [
      { label: "keys that would collide if they were joined carelessly", sql: [`INSERT INTO ${T}_key VALUES ('x', 11, 'k1'), ('x/1', 1, 'k2'), ('a', 14, 'k3'), ('a/1/4', 0, 'k4')`] },
      { label: "a key changed", sql: [`UPDATE ${T}_key SET a = 'moved' WHERE a = 'x/y'`, `UPDATE ${T}_uniq SET id = 100 WHERE id = 1`] },
      { label: "two keys swapped by one statement", sql: [`UPDATE ${T}_key SET b = CASE b WHEN 2 THEN 3 ELSE 2 END, a = 'same' WHERE b IN (2,3)`] },
      { label: "a key deleted and inserted again in one transaction", sql: [`BEGIN; DELETE FROM ${T}_key WHERE a = 'x' AND b = 1; INSERT INTO ${T}_key VALUES ('x', 1, 'again'); COMMIT`] },
    ],
    cleanup: [`DROP TABLE IF EXISTS ${T}_key`, `DROP TABLE IF EXISTS ${T}_uniq`],
  },
];

/** Things a client can name that are not tables the server can sync. */
const NOT_SYNCABLE: Array<{ label: string; create?: string; drop?: string; name: string; queryGap?: boolean }> = [
  { label: "a view", create: `CREATE VIEW ${T}_k_view AS SELECT * FROM ${T}_base`, drop: `DROP VIEW IF EXISTS ${T}_k_view`, name: `${T}_k_view` },
  { label: "a materialized view", create: `CREATE MATERIALIZED VIEW ${T}_k_mat AS SELECT * FROM ${T}_base`, drop: `DROP MATERIALIZED VIEW IF EXISTS ${T}_k_mat`, name: `${T}_k_mat` },
  { label: "an unlogged table", create: `CREATE UNLOGGED TABLE ${T}_k_unl (id int PRIMARY KEY, val text)`, drop: `DROP TABLE IF EXISTS ${T}_k_unl`, name: `${T}_k_unl`, queryGap: true },
  { label: "a sequence", create: `CREATE SEQUENCE ${T}_k_seq`, drop: `DROP SEQUENCE IF EXISTS ${T}_k_seq`, name: `${T}_k_seq` },
  { label: "an index", create: `CREATE INDEX ${T}_k_idx ON ${T}_base (val)`, name: `${T}_k_idx` },
  { label: "a composite type", create: `CREATE TYPE ${T}_k_typ AS (a int)`, drop: `DROP TYPE IF EXISTS ${T}_k_typ`, name: `${T}_k_typ` },
  { label: "the catalog of tables (pg_class)", name: `pg_catalog.pg_class`, queryGap: true },
  { label: "the catalog of roles and password hashes (pg_authid)", name: `pg_catalog.pg_authid`, queryGap: true },
  { label: "information_schema.tables", name: `information_schema.tables` },
  { label: "the list of sessions (pg_stat_activity)", name: `pg_stat_activity` },
];

type Verdict = { ok: true } | { ok: false; why: string };

describe("tables of every kind", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let server: TargetServer;

  /** Returns once the server has applied everything committed before the call. */
  async function applied(): Promise<void> {
    const lsn = (await rowsOf(admin, `SELECT pg_current_wal_lsn() AS lsn`))[0]!.lsn!;
    await admin.query(`UPDATE ${T}_clock SET n = n + 1`);
    for (let i = 0; i < 200; i++) {
      const row = (await rowsOf(admin, `SELECT confirmed_flush_lsn > '${lsn}' AS done FROM pg_replication_slots WHERE slot_name = '${server.slotName}'`))[0];
      if (row?.done === "t") return;
      await sleep(25);
    }
    throw new Error("the server did not apply a change within 5 s");
  }

  before(async () => {
    admin = await openAdmin();
    server = await TargetServer.start({ env: SERVER_ENV });
    await admin.query(`CREATE TABLE ${T}_clock (id int PRIMARY KEY, n int)`);
    await admin.query(`INSERT INTO ${T}_clock VALUES (1, 0)`);
    await admin.query(`CREATE TABLE ${T}_base (id int PRIMARY KEY, val text)`);
    await admin.query(`INSERT INTO ${T}_base VALUES (1, 'a')`);
    const first = await request(server.port, `/v1/shape?${qs({ table: `${T}_clock`, offset: "-1" })}`);
    assert.equal(first.status, 200, first.body);
  });

  after(async () => {
    await server?.stop();
    if (admin) {
      await server?.dropReplicationObjects(admin).catch(() => {});
      for (const sql of [`DROP TABLE IF EXISTS ${T}_base CASCADE`, `DROP TABLE IF EXISTS ${T}_clock`]) await admin.query(sql).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  // -------------------------------------------------------------------------------------
  // Rule 1: a client ends up with what Postgres has
  // -------------------------------------------------------------------------------------

  for (const scenario of SCENARIOS) {
    describe(scenario.name, () => {
      const verdicts = new Map<string, Verdict>();
      const FIRST = "the first sync";

      /** Compares every shape of the scenario with Postgres, for a follower and a new client. */
      async function compare(step: string, followers: ShapeMirror[], failed: string | undefined): Promise<boolean> {
        let allRight = true;
        for (const [i, shape] of scenario.shapes.entries()) {
          for (const [who, client] of [
            ["a client that followed", followers[i]!],
            ["a new client", new ShapeMirror(() => server.port, shape.params, shape.route)],
          ] as const) {
            const key = `${step} | ${shape.label} | ${who}`;
            let verdict: Verdict;
            if (failed) {
              verdict = { ok: false, why: `the application's statement failed: ${failed}` };
            } else {
              try {
                await client.catchUp();
                const expected = (await rowsOf(admin, shape.truth)).map(canonicalRow).sort();
                if (client.refused) {
                  verdict =
                    scenario.mayRefuse && client.refused.startsWith("4")
                      ? { ok: true }
                      : { ok: false, why: `the server answered ${client.refused}` };
                } else {
                  const got = [...client.rows.values()].map(canonicalRow).sort();
                  const missing = expected.filter((row) => !got.includes(row));
                  const extra = got.filter((row) => !expected.includes(row));
                  verdict =
                    missing.length === 0 && extra.length === 0 && got.length === expected.length
                      ? { ok: true }
                      : {
                          ok: false,
                          why: `the client has ${got.length} rows, Postgres has ${expected.length}; missing: ${missing.slice(0, 3).join(" ") || "none"}; not in Postgres: ${extra.slice(0, 3).join(" ") || "none"}`,
                        };
                }
              } catch (err) {
                verdict = { ok: false, why: (err as Error).message };
              }
            }
            verdicts.set(key, verdict);
            if (!verdict.ok) allRight = false;
          }
        }
        return allRight;
      }

      before(async () => {
        for (const sql of scenario.setup) await admin.query(sql);
        const followers = scenario.shapes.map((shape) => new ShapeMirror(() => server.port, shape.params, shape.route));
        await compare(FIRST, followers, undefined);
        for (const step of scenario.steps) {
          let failed: string | undefined;
          for (const sql of step.sql) {
            try {
              await admin.query(sql);
            } catch (err) {
              failed = `${sql.slice(0, 80)}: ${(err as Error).message}`;
              await admin.query("ROLLBACK").catch(() => {});
              break;
            }
          }
          await applied();
          const deadline = Date.now() + (step.unannounced ? NOTICED_WITHIN_MS : 0);
          while (!(await compare(step.label, followers, failed)) && Date.now() < deadline) await sleep(250);
        }
      });

      after(async () => {
        for (const sql of scenario.cleanup) await admin.query(sql).catch(() => {});
      });

      for (const step of [{ label: FIRST } as Step, ...scenario.steps]) {
        for (const shape of scenario.shapes) {
          const gap = step.gap?.shapes.includes(shape.label)
            ? knownGap(step.gap.reason)
            : shape.gap && (step.label !== FIRST || shape.gapFromStart)
              ? knownGap(shape.gap)
              : {};
          for (const who of ["a client that followed", "a new client"]) {
            it(`${step.label}: ${shape.label}, ${who}`, gap, () => {
              const verdict = verdicts.get(`${step.label} | ${shape.label} | ${who}`);
              assert.ok(verdict, "this step was not reached");
              assert.ok(verdict.ok, verdict.ok ? "" : verdict.why);
            });
          }
        }
      }
    });
  }

  // -------------------------------------------------------------------------------------
  // Rule 2: what cannot be synced is refused
  // -------------------------------------------------------------------------------------

  describe("what is not a table that can be synced is refused", () => {
    const answers = new Map<string, { status: number; body: string }>();

    before(async () => {
      for (const kind of NOT_SYNCABLE) {
        if (kind.create) await admin.query(kind.create);
        const shape = await request(server.port, `/v1/shape?${qs({ table: kind.name, offset: "-1" })}`, { timeoutMs: 15_000 });
        const query = await request(server.port, `/v1/query?${qs({ sql: `SELECT * FROM ${kind.name}`, offset: "-1" })}`, { timeoutMs: 15_000 });
        answers.set(`shape ${kind.name}`, shape);
        answers.set(`query ${kind.name}`, query);
      }
    });

    after(async () => {
      for (const kind of NOT_SYNCABLE) if (kind.drop) await admin.query(kind.drop).catch(() => {});
    });

    for (const kind of NOT_SYNCABLE) {
      it(`${kind.label}, as a shape`, () => {
        const res = answers.get(`shape ${kind.name}`)!;
        assert.ok(res.status >= 400 && res.status < 500, `answered ${res.status}: ${res.body.slice(0, 200)}`);
      });
      it(
        `${kind.label}, in a live query`,
        kind.queryGap ? knownGap(`a live query on a table that cannot be published is answered with 500, not 4xx ${ISSUE_KINDS}`) : {},
        () => {
          const res = answers.get(`query ${kind.name}`)!;
          assert.ok(res.status >= 400 && res.status < 500, `answered ${res.status}: ${res.body.slice(0, 200)}`);
        }
      );
    }

    it("none of them ended up in the publication, and the server is still running", async () => {
      const names = NOT_SYNCABLE.map((kind) => `'${kind.name.split(".").pop()}'`).join(",");
      const published = await rowsOf(admin, `SELECT tablename FROM pg_publication_tables WHERE pubname LIKE 'electric_ts_publication_%' AND tablename IN (${names})`);
      assert.deepEqual(published, []);
      assert.ok(server.alive(), server.logs().slice(-500));
    });
  });

  // -------------------------------------------------------------------------------------
  // Rule 3: the application's own statements keep working
  // -------------------------------------------------------------------------------------

  describe("a shape does not make the application's statements fail", () => {
    const outcome = new Map<string, string>();

    async function attempt(label: string, sql: string): Promise<void> {
      try {
        await admin.query(sql);
        outcome.set(label, "ok");
      } catch (err) {
        outcome.set(label, (err as Error).message);
      }
    }

    async function firstShape(table: string): Promise<void> {
      const res = await request(server.port, `/v1/shape?${qs({ table, offset: "-1" })}`, { timeoutMs: 15_000 });
      outcome.set(`shape ${table}`, String(res.status));
    }

    before(async () => {
      // A child table without a key of its own, which is what INHERITS gives by default.
      await admin.query(`CREATE TABLE ${T}_w_inh (id int PRIMARY KEY, val text)`);
      await admin.query(`CREATE TABLE ${T}_w_inh_kid (extra text) INHERITS (${T}_w_inh)`);
      await admin.query(`INSERT INTO ${T}_w_inh_kid VALUES (1,'a','x'),(2,'b','y')`);
      await firstShape(`${T}_w_inh`);
      await attempt("inherited: update of the child", `UPDATE ${T}_w_inh_kid SET val = 'changed' WHERE id = 1`);
      await attempt("inherited: update through the parent", `UPDATE ${T}_w_inh SET val = 'changed too' WHERE id = 1`);
      await attempt("inherited: delete from the child", `DELETE FROM ${T}_w_inh_kid WHERE id = 2`);

      // A partitioned table without a primary key: its partitions have none either.
      await admin.query(`CREATE TABLE ${T}_w_part (id int, region text, val text) PARTITION BY LIST (region)`);
      await admin.query(`CREATE TABLE ${T}_w_part_eu PARTITION OF ${T}_w_part FOR VALUES IN ('eu')`);
      await admin.query(`INSERT INTO ${T}_w_part VALUES (1,'eu','a')`);
      await firstShape(`${T}_w_part`);
      await attempt("partitioned: update in a partition that was there", `UPDATE ${T}_w_part SET val = 'b' WHERE id = 1`);
      await attempt("partitioned: a partition created later", `CREATE TABLE ${T}_w_part_us PARTITION OF ${T}_w_part FOR VALUES IN ('us')`);
      await attempt("partitioned: insert into the later partition", `INSERT INTO ${T}_w_part VALUES (2,'us','c'),(3,'us','d')`);
      await attempt("partitioned: update in the later partition", `UPDATE ${T}_w_part SET val = 'e' WHERE id = 2`);
      await attempt("partitioned: delete in the later partition", `DELETE FROM ${T}_w_part WHERE id = 3`);

      // With a primary key the later partition has an identity of its own.
      await admin.query(`CREATE TABLE ${T}_w_pk (id int, region text, val text, PRIMARY KEY (id, region)) PARTITION BY LIST (region)`);
      await admin.query(`CREATE TABLE ${T}_w_pk_eu PARTITION OF ${T}_w_pk FOR VALUES IN ('eu')`);
      await firstShape(`${T}_w_pk`);
      await attempt("partitioned with a key: a partition created later", `CREATE TABLE ${T}_w_pk_us PARTITION OF ${T}_w_pk FOR VALUES IN ('us')`);
      await attempt("partitioned with a key: insert, update and delete in the later partition", `INSERT INTO ${T}_w_pk VALUES (2,'us','c'); UPDATE ${T}_w_pk SET val = 'd' WHERE id = 2; DELETE FROM ${T}_w_pk WHERE id = 2`);

      // What Postgres would refuse next: published tables whose rows it cannot identify.
      const stuck = await rowsOf(
        admin,
        `SELECT c.relname
           FROM pg_publication_tables p
           JOIN pg_class c ON c.relname = p.tablename
           JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = p.schemaname
          WHERE p.pubname LIKE 'electric_ts_publication_%' AND c.relname LIKE '${T}_w_%'
            AND (c.relreplident = 'n'
                 OR (c.relreplident = 'd' AND NOT EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary)))
          ORDER BY 1`
      );
      outcome.set("stuck", stuck.map((row) => row.relname).join(", "));
    });

    after(async () => {
      for (const name of ["w_inh", "w_part", "w_pk"]) await admin.query(`DROP TABLE IF EXISTS ${T}_${name} CASCADE`).catch(() => {});
    });

    const works = (label: string) => () => assert.equal(outcome.get(label), "ok");
    const inherited = knownGap(`a shape on a parent publishes its inherited children without a replica identity, and Postgres then refuses the application's UPDATE and DELETE on them ${ISSUE_WRITES}`);
    const later = knownGap(`a partition created after the shape has no replica identity, and Postgres refuses the application's UPDATE and DELETE on it ${ISSUE_WRITES}`);

    it("a parent with an inherited child: the first shape is served or refused, not an error", () => {
      assert.match(outcome.get(`shape ${T}_w_inh`) ?? "", /^(200|4\d\d)$/);
    });
    it("a parent with an inherited child: UPDATE of the child", inherited, works("inherited: update of the child"));
    it("a parent with an inherited child: UPDATE through the parent", inherited, works("inherited: update through the parent"));
    it("a parent with an inherited child: DELETE from the child", inherited, works("inherited: delete from the child"));

    it(
      "a partitioned table without a key: UPDATE in a partition that was there",
      knownGap(`a shape on a partitioned table without a key publishes its partitions without a replica identity, and Postgres refuses the application's UPDATE on them ${ISSUE_WRITES}`),
      works("partitioned: update in a partition that was there")
    );
    it("a partitioned table without a key: a partition can be created later", works("partitioned: a partition created later"));
    it("a partitioned table without a key: INSERT into the later partition", works("partitioned: insert into the later partition"));
    it("a partitioned table without a key: UPDATE in the later partition", later, works("partitioned: update in the later partition"));
    it("a partitioned table without a key: DELETE in the later partition", later, works("partitioned: delete in the later partition"));

    it("a partitioned table with a key: a partition created later takes every statement", () => {
      assert.equal(outcome.get("partitioned with a key: a partition created later"), "ok");
      assert.equal(outcome.get("partitioned with a key: insert, update and delete in the later partition"), "ok");
    });

    it("no published table is left without a way to identify its rows", knownGap(`child tables are published without a replica identity ${ISSUE_WRITES}`), () => {
      assert.equal(outcome.get("stuck"), "");
    });
  });

  it("the server is still running", () => {
    assert.ok(server.alive(), server.logs().slice(-500));
  });
});
