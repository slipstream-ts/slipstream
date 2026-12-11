/**
 * Shapes with a subquery filter select what Postgres selects, or are refused:
 * - issue 161: a subquery on the shape's own table (`id IN (SELECT parent_id FROM t ...)`)
 *   reads every row of the table, not only the rows the outer filter keeps;
 * - issue 162: text conditions inside a subquery, and the membership test itself, are refused
 *   with 400 where the server can't compare the way Postgres does (an ordering under a
 *   language collation, a nondeterministic collation, two citext values), and still served
 *   where it can.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import {
  PostgresWireClient,
  startElectricServer,
  type RunningElectricServer,
} from "../src/index.ts";
import { findShapeSubqueryProblems } from "../src/live/shape-subquery-checks.ts";
import { parseWhereClauseWithSubqueries } from "../src/where/parser.ts";
import type { PgCollationInfo, RelationInfo } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();

const BYTE: PgCollationInfo = { name: "C", byteOrder: true, asciiCase: true, deterministic: true };
const ICU_EN: PgCollationInfo = { name: "en-x-icu", byteOrder: false, asciiCase: false, deterministic: true };
const ND: PgCollationInfo = { name: "nd_ci", byteOrder: false, asciiCase: false, deterministic: false };

function rel(table: string, columns: Array<[string, string, PgCollationInfo?, boolean?]>): RelationInfo {
  return {
    oid: 1,
    schema: "public",
    table,
    replicaIdentity: "f",
    defaultCollation: BYTE,
    columns: columns.map(([name, typeName, collation, domain], i) => ({
      name,
      typeOid: 0,
      typeName,
      typeMod: -1,
      isKey: i === 0,
      isBuiltinType: !domain && typeName !== "citext",
      ...(collation ? { collation } : {}),
    })),
  };
}

const CHILDREN = rel("c", [["id", "int4"], ["pid", "int4"], ["name", "text", BYTE], ["ci", "citext", BYTE], ["nd", "text", ND]]);
const PARENTS = rel("p", [
  ["id", "int4"],
  ["code", "text", BYTE],
  ["en", "text", ICU_EN],
  ["nd", "text", ND],
  ["ci", "citext", BYTE],
  ["dom", "my_code", ICU_EN, true],
  ["active", "bool"],
]);

async function problems(where: string): Promise<string[]> {
  const { ast } = parseWhereClauseWithSubqueries(where);
  return findShapeSubqueryProblems(ast, CHILDREN, "public", async (_s, t) =>
    t === "c" ? CHILDREN : t === "p" ? PARENTS : null
  );
}

describe("subquery conditions the server can't compare the way Postgres does (issue 162)", () => {
  for (const where of [
    `pid IN (SELECT id FROM p WHERE en > 'b')`,
    `pid IN (SELECT id FROM p WHERE en BETWEEN 'a' AND 'b')`,
    `pid IN (SELECT id FROM p WHERE dom < 'b')`,
    `pid IN (SELECT id FROM p WHERE nd = 'X')`,
    `pid IN (SELECT id FROM p WHERE ci = 'X')`,
    `pid IN (SELECT id FROM p WHERE ci IN ('X', 'y'))`,
    `pid IN (SELECT id FROM p WHERE coalesce(ci, '') = 'X')`,
    `pid IN (SELECT id FROM p WHERE 'X' = ci)`,
    `pid IN (SELECT id FROM p WHERE ci = $1)`,
    `pid IN (SELECT id FROM p WHERE ci LIKE 'x%')`,
    `pid IN (SELECT id FROM p WHERE ci = ANY('{x}'))`,
    `pid IN (SELECT id FROM p WHERE ci BETWEEN 'a' AND 'b')`,
    `pid IN (SELECT id FROM p WHERE ci IS DISTINCT FROM 'a')`,
    `pid IN (SELECT id FROM p WHERE ci = ci::citext)`,
    `ci IN (SELECT ci FROM p WHERE active)`,
    `ci NOT IN (SELECT ci FROM p WHERE active)`,
    `nd IN (SELECT code FROM p)`,
    `name IN (SELECT nd FROM p)`,
    `pid IN (SELECT id FROM p WHERE id IN (SELECT pid FROM c WHERE ci = 'x'))`,
    `pid IN (SELECT id FROM p WHERE active AND (code = 'a' OR en >= 'b'))`,
    `pid IN (SELECT id FROM p WHERE coalesce(ci, ci) = 'X')`,
    `pid IN (SELECT id FROM p WHERE ARRAY[ci, 'y'] @> '{x}')`,
    // Conditions next to the subquery are evaluated by the server too.
    `ci <> 'x' AND pid IN (SELECT id FROM p)`,
    `ci = $1 OR pid IN (SELECT id FROM p)`,
    `coalesce(ci, '') = 'x' AND pid IN (SELECT id FROM p)`,
    `pid IN (SELECT id FROM p) AND ci LIKE 'a%'`,
    `nullif(ci, 'alice') IS NULL AND pid IN (SELECT id FROM p)`,
    `pid IN (SELECT id FROM p WHERE greatest(ci, 'b') IS NOT NULL)`,
    `pid IN (SELECT id FROM p WHERE least(ci, ci) IS NOT NULL)`,
    `pid IN (SELECT id FROM p WHERE ci IN ('X', 'y'::citext))`,
    `pid IN (SELECT id FROM p WHERE ci IN ('X', 'y'::bpchar))`,
    `ci NOT IN ('alice', name) AND pid IN (SELECT id FROM p)`,
    `pid IN (SELECT id FROM p WHERE ci IN ('X', code))`,
    `ci::citext NOT IN (SELECT ci FROM p WHERE id = 2)`,
    `ci NOT IN (SELECT ci::citext FROM p WHERE id = 2)`,
    `name::citext IN (SELECT ci FROM p)`,
    `coalesce(ci, '') IN (SELECT ci FROM p)`,
    `'x' IN (SELECT ci FROM p)`,
    `'u2' NOT IN (SELECT nd::text FROM p WHERE id = 2)`,
    `name IN (SELECT nd::varchar FROM p)`,
    `nd::text IN (SELECT code FROM p)`,
    `(ci, id) <> ('alice', 1) AND pid IN (SELECT id FROM p)`,
    `(ci, id) IN (('alice', 1), ('bob', 2)) AND pid IN (SELECT id FROM p)`,
    `pid IN (SELECT id FROM p WHERE (id, ci) IS DISTINCT FROM (1, 'x'))`,
  ]) {
    it(`refuses ${where}`, async () => {
      assert.notDeepEqual(await problems(where), []);
    });
  }

  for (const where of [
    `pid IN (SELECT id FROM p WHERE code > 'b')`,
    `pid IN (SELECT id FROM p WHERE en = 'b')`,
    `pid IN (SELECT id FROM p WHERE ci IS NOT NULL)`,
    `pid IN (SELECT id FROM p WHERE ci::text = 'X')`,
    `pid IN (SELECT id FROM p WHERE lower(ci::text) = 'x')`,
    `pid IN (SELECT id FROM p WHERE ci = code)`,
    `pid IN (SELECT id FROM p WHERE code = ci)`,
    `pid IN (SELECT id FROM p WHERE ci = ANY(ARRAY['x']))`,
    `pid IN (SELECT id FROM p WHERE ci IN (code))`,
    `name IN (SELECT ci FROM p)`,
    `ci IN (SELECT code FROM p)`,
    `ci IN (SELECT ci::text FROM p)`,
    `name IN (SELECT en FROM p WHERE active)`,
    `pid IN (SELECT id FROM p WHERE id IN (SELECT pid FROM c WHERE name > 'x'))`,
    // Postgres resolves these to text (the preferred string type), compared case-sensitively.
    `pid IN (SELECT id FROM p WHERE coalesce(ci, code) = 'X')`,
    `pid IN (SELECT id FROM p WHERE nullif(ci, code) = 'X')`,
    `pid IN (SELECT id FROM p WHERE greatest(code, ci) = 'X')`,
    `pid IN (SELECT id FROM p WHERE ARRAY[ci, code] @> '{x}')`,
    `ci::text <> 'x' AND pid IN (SELECT id FROM p)`,
    `ci IS NULL AND pid IN (SELECT id FROM p)`,
    `name = ci AND pid IN (SELECT id FROM p)`,
    `pid IN (SELECT id FROM p WHERE ci IN ('X', 'y'::text))`,
    `pid IN (SELECT id FROM p WHERE code IN (ci, 'X'))`,
    `nullif(ci, name) IS NULL AND pid IN (SELECT id FROM p)`,
    `pid IN (SELECT id FROM p WHERE ci IN (code, 'x'::text))`,
    `ci::text IN (SELECT ci FROM p)`,
    `pid IN (SELECT id FROM p WHERE ci IN ('X', 'y'::text, code))`,
    `'x'::text IN (SELECT ci FROM p)`,
    `name IN (SELECT nd::int4 FROM p)`,
    `(ci::text, id) <> ('alice', 1) AND pid IN (SELECT id FROM p)`,
    `(name, id) IN (('a', 1), ('b', 2)) AND pid IN (SELECT id FROM p)`,
  ]) {
    it(`serves ${where}`, async () => {
      assert.deepEqual(await problems(where), []);
    });
  }
});

describe("subquery shapes against Postgres (issues 161 and 162)", { skip: !pgAvailable }, () => {
  const tag = `${Date.now().toString(36)}_sq`;
  const S = `ets_${tag}`;
  let admin: PostgresWireClient;
  let server: RunningElectricServer;
  let hasCitext = false;

  const shapeUrl = (table: string, where: string, extra = "") =>
    `${server.url}/v1/shape?table=${encodeURIComponent(`${S}.${table}`)}&where=${encodeURIComponent(where)}${extra}`;

  async function pgIds(table: string, where: string): Promise<number[]> {
    const res = await admin.query(`SELECT id FROM "${S}".${table} WHERE ${where}`);
    return (res[0]?.rows ?? []).map((r) => Number(r.id)).sort((a, b) => a - b);
  }

  /** A client that applies a shape's messages to a map of rows. */
  class Client {
    rows = new Map<string, Record<string, unknown>>();
    handle?: string;
    offset = "-1";
    readonly table: string;
    readonly where: string;
    constructor(table: string, where: string) {
      this.table = table;
      this.where = where;
    }
    ids(): number[] {
      return [...this.rows.values()].map((r) => Number(r.id)).sort((a, b) => a - b);
    }
    private async request(live: boolean): Promise<boolean> {
      const res = await fetch(
        shapeUrl(this.table, this.where, `&offset=${this.offset}${this.handle ? `&handle=${this.handle}` : ""}${live ? "&live=true" : ""}`)
      );
      assert.equal(res.status, 200, await res.clone().text());
      this.handle = res.headers.get("electric-handle")!;
      this.offset = res.headers.get("electric-offset")!;
      let upToDate = false;
      for (const m of (await res.json()) as Array<{ key: string; value?: Record<string, unknown>; headers: Record<string, string> }>) {
        if (m.headers.operation === "insert") this.rows.set(m.key, { ...m.value });
        else if (m.headers.operation === "update") this.rows.set(m.key, { ...this.rows.get(m.key), ...m.value });
        else if (m.headers.operation === "delete") this.rows.delete(m.key);
        if (m.headers.control === "up-to-date") upToDate = true;
      }
      return upToDate;
    }
    async sync(): Promise<void> {
      if (this.offset === "-1") {
        while (!(await this.request(false)));
        return;
      }
      while (!(await this.request(false)));
    }
    async catchUp(expected: number[]): Promise<void> {
      const deadline = Date.now() + 8000;
      while (Date.now() < deadline) {
        await this.request(true);
        if (JSON.stringify(this.ids()) === JSON.stringify(expected)) return;
      }
      assert.deepEqual(this.ids(), expected);
    }
  }

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    hasCitext =
      ((await admin.query(`SELECT 1 FROM pg_available_extensions WHERE name = 'citext'`))[0]?.rows.length ?? 0) > 0;
    if (hasCitext) await admin.query(`CREATE EXTENSION IF NOT EXISTS citext`);
    await admin.query(`
      CREATE SCHEMA "${S}";
      CREATE COLLATION "${S}".nd_ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
      CREATE TABLE "${S}".t (id int PRIMARY KEY, parent_id int, n int);
      INSERT INTO "${S}".t VALUES (1, NULL, 10), (2, 1, 70), (3, 1, 10), (4, 3, 90), (5, 5, 80), (6, 2, 5);
      CREATE TABLE "${S}".p (id int PRIMARY KEY, code text COLLATE "C", en text COLLATE "en-x-icu", nd text COLLATE "${S}".nd_ci);
      INSERT INTO "${S}".p VALUES (1, 'a', 'a', 'U2'), (2, 'B', 'B', 'u2'), (3, 'c', 'c', 'x');
      CREATE TABLE "${S}".c (id int PRIMARY KEY, pid int, name text COLLATE "C");
      INSERT INTO "${S}".c VALUES (10, 1, 'u2'), (11, 2, 'U2'), (12, 3, 'z');
    `);
    if (hasCitext) {
      await admin.query(`
        CREATE TABLE "${S}".cp (id int PRIMARY KEY, ci citext, active bool);
        INSERT INTO "${S}".cp VALUES (1, 'Alice', true), (2, 'bob', false);
        CREATE TABLE "${S}".cc (id int PRIMARY KEY, ci citext);
        INSERT INTO "${S}".cc VALUES (1, 'alice'), (2, 'ALICE'), (3, 'Bob');
      `);
    }
    server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName: `ets_slot_${tag}`,
      publicationName: `ets_pub_${tag}`,
      livePollTimeoutMs: 300,
    });
  });

  after(async () => {
    await server?.stop();
    if (admin) {
      await admin.query(`DROP SCHEMA IF EXISTS "${S}" CASCADE`).catch(() => {});
      await admin.query(`SELECT pg_drop_replication_slot('ets_slot_${tag}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "ets_pub_${tag}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  const SELF = [
    `id IN (SELECT parent_id FROM ${"{S}"}.t WHERE n > 60)`,
    `id IN (SELECT parent_id FROM ${"{S}"}.t)`,
    `parent_id IN (SELECT id FROM ${"{S}"}.t WHERE n > 60)`,
    `id NOT IN (SELECT parent_id FROM ${"{S}"}.t WHERE n > 60 AND parent_id IS NOT NULL)`,
    `id IN (SELECT x.parent_id FROM ${"{S}"}.t x WHERE x.n > 60) AND n < 50`,
  ];

  it("a subquery on the shape's own table selects what Postgres selects, at the first sync and after changes (161)", async () => {
    const wheres = SELF.map((w) => w.replaceAll("{S}", `"${S}"`));
    const clients = wheres.map((w) => new Client("t", w));
    for (const [i, c] of clients.entries()) {
      await c.sync();
      assert.deepEqual(c.ids(), await pgIds("t", wheres[i]!), wheres[i]);
    }
    for (const change of [
      `UPDATE "${S}".t SET n = 61 WHERE id = 6`,
      `UPDATE "${S}".t SET n = 1 WHERE id = 4`,
      `INSERT INTO "${S}".t VALUES (7, 6, 99)`,
      `DELETE FROM "${S}".t WHERE id = 2`,
      `UPDATE "${S}".t SET parent_id = 4 WHERE id = 7`,
    ]) {
      await admin.query(change);
      for (const [i, c] of clients.entries()) {
        await c.catchUp(await pgIds("t", wheres[i]!));
      }
    }
    for (const w of wheres) {
      const fresh = new Client("t", w);
      await fresh.sync();
      assert.deepEqual(fresh.ids(), await pgIds("t", w), w);
    }
  });

  it("refuses subquery conditions that need a collation or citext, and serves the ones that don't (162)", async () => {
    const refused = [
      `id IN (SELECT id FROM "${S}".p WHERE en > 'b')`,
      `id IN (SELECT id FROM "${S}".p WHERE nd = 'u2')`,
      `name IN (SELECT nd FROM "${S}".p)`,
      `'u2' NOT IN (SELECT nd::text FROM "${S}".p WHERE id = 2)`,
    ];
    if (hasCitext) {
      refused.push(
        `ci IN (SELECT ci FROM "${S}".cp WHERE active)`,
        `ci NOT IN (SELECT ci FROM "${S}".cp WHERE active)`,
        // The condition next to the subquery is evaluated by the server, here also for the
        // first snapshot (the subquery reads the shape's own table).
        `ci <> 'alice' AND id IN (SELECT id FROM "${S}".cc)`,
        `ci = 'alice' AND id IN (SELECT id FROM "${S}".cp)`,
        `nullif(ci, 'alice') IS NULL AND id IN (SELECT id FROM "${S}".cc)`,
        `ci::citext NOT IN (SELECT ci FROM "${S}".cc WHERE id = 1)`,
        `(ci, id) <> ('alice', 2) AND id IN (SELECT id FROM "${S}".cc)`
      );
    }
    for (const w of refused) {
      const table = w.startsWith("ci") || w.startsWith("(ci") ? "cc" : w.startsWith("name") ? "c" : "p";
      const res = await fetch(shapeUrl(table, w, "&offset=-1"));
      assert.equal(res.status, 400, `${w}: ${await res.text()}`);
    }

    const served: Array<[string, string]> = [
      ["c", `pid IN (SELECT id FROM "${S}".p WHERE code > 'B')`],
      ["c", `pid IN (SELECT id FROM "${S}".p WHERE en = 'B')`],
    ];
    if (hasCitext) {
      served.push(["cc", `ci::text IN (SELECT ci::text FROM "${S}".cp WHERE active)`]);
      served.push(["cc", `id IN (SELECT id FROM "${S}".cp WHERE ci IS NOT NULL)`]);
      served.push(["cc", `id IN (SELECT id FROM "${S}".cp WHERE ci = 'Alice'::text)`]);
      served.push(["cc", `id IN (SELECT id FROM "${S}".cp WHERE ci = 'alice'::text)`]);
      served.push(["cc", `id IN (SELECT id FROM "${S}".cp WHERE coalesce(ci, ''::text) = 'Alice')`]);
      served.push(["cc", `ci::text = 'alice' AND id IN (SELECT id FROM "${S}".cc)`]);
      served.push(["cc", `id IN (SELECT id FROM "${S}".cp WHERE ci IN ('alice', 'x'::text))`]);
      served.push(["cc", `id IN (SELECT id FROM "${S}".cp WHERE ci IN ('Alice', 'x'::text))`]);
    }
    for (const [table, w] of served) {
      const c = new Client(table, w);
      await c.sync();
      assert.deepEqual(c.ids(), await pgIds(table, w), w);
    }
  });
});
