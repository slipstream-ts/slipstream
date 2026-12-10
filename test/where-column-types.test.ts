/**
 * Filters on columns of types the evaluator has no full model for (issue #141).
 *
 * citext compares case-insensitively, as the extension does; domains are evaluated as their
 * base type; types whose values are equal exactly when Postgres prints them alike (inet,
 * macaddr, ranges, pg_lsn, money, ...) support = and IN with constants put in printed form;
 * every other use of such a column answers 400 rather than selecting other rows than Postgres.
 * Live queries refuse anything but selecting such a column, IS [NOT] NULL and a cast to text.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { compileWhereClause } from "../src/where/evaluator.ts";
import { resolveWhereConstants, restoreWhereConstants } from "../src/where/constants.ts";
import { checkUnmodelledColumnUses } from "../src/live/column-types.ts";
import { LiveSqlValidationError, parseLiveSelect } from "../src/live/pg-ast.ts";
import { PostgresSnapshotProvider, PostgresWireClient } from "../src/pg/wire.ts";
import type { PgCollationInfo, RelationColumn, RelationInfo, RowData } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgOk = await probeLivePostgres();

const LIBC: PgCollationInfo = {
  name: "en_US.utf8",
  byteOrder: false,
  asciiCase: false,
  caseRules: "simple",
  deterministic: true,
  databaseDefault: true,
};
const C_DEFAULT: PgCollationInfo = {
  name: "C.UTF-8",
  byteOrder: true,
  asciiCase: false,
  caseRules: "simple",
  deterministic: true,
  databaseDefault: true,
};

const col = (name: string, typeName: string, extra: Partial<RelationColumn> = {}): RelationColumn => ({
  name,
  typeOid: 0,
  typeName,
  typeMod: -1,
  isKey: false,
  ...extra,
});

function relation(dbDefault: PgCollationInfo | null = C_DEFAULT, catalogVersion = 4): RelationInfo {
  return {
    oid: 4141,
    schema: "public",
    table: "t",
    replicaIdentity: "f",
    catalogVersion,
    ...(dbDefault ? { defaultCollation: dbDefault } : {}),
    columns: [
      col("id", "int4", { isKey: true, pkIndex: 0, notNull: true }),
      col("ci", "citext", { isBuiltinType: false, typeSchema: "public", ...(dbDefault ? { collation: dbDefault } : {}) }),
      col("arr_ci", "citext", { isBuiltinType: false, typeSchema: "public", dimensions: 1, ...(dbDefault ? { collation: dbDefault } : {}) }),
      col("s", "text", { ...(dbDefault ? { collation: dbDefault } : {}) }),
      col("r4", "int4range", { isBuiltinType: true }),
      col("mac", "macaddr", { isBuiltinType: true }),
      col("addr", "inet", { isBuiltinType: true }),
      col("hs", "hstore", { isBuiltinType: false, typeSchema: "public" }),
      col("cu", "cube", { isBuiltinType: false, typeSchema: "public" }),
      col("pr", "pair", { isBuiltinType: false, typeSchema: "public", isComposite: true }),
      col("m2", "money2", { isBuiltinType: false, typeSchema: "public", baseTypeName: "numeric" }),
      col("em", "email", { isBuiltinType: false, typeSchema: "public", baseTypeName: "citext", ...(dbDefault ? { collation: dbDefault } : {}) }),
    ],
  };
}

const problemsOf = (where: string, rel = relation()) => compileWhereClause(where).typeProblems(rel);

async function select(where: string, rows: RowData[], rel = relation()): Promise<string[]> {
  assert.deepEqual(problemsOf(where, rel), [], `refused: ${where}`);
  const { filter } = await resolveWhereConstants(compileWhereClause(where), rel);
  assert.deepEqual(filter.typeProblems(rel), [], `refused once resolved: ${where}`);
  return rows.filter((row) => filter.evaluate(row, rel)).map((row) => String(row.id));
}

const ROWS: RowData[] = [
  { id: "1", ci: "Alice", arr_ci: "{Foo,bar}", s: "Alice", em: "U1@Example.com", m2: "3.50" },
  { id: "2", ci: "alice", arr_ci: "{foo}", s: "alice", em: "u1@example.com", m2: "10.25" },
  { id: "3", ci: "ALICE", arr_ci: "{baz}", s: "ALICE", em: "x@y", m2: "1.00" },
  { id: "4", ci: "bob", arr_ci: null, s: "bob", em: null, m2: null },
  { id: "5", ci: null, arr_ci: "{}", s: null, em: "B@x", m2: "3.5" },
];

describe("shape filters on citext", () => {
  it("compare case-insensitively with constants", async () => {
    assert.deepEqual(await select("ci = 'alice'", ROWS), ["1", "2", "3"]);
    assert.deepEqual(await select("ci = 'ALICE'", ROWS), ["1", "2", "3"]);
    assert.deepEqual(await select("ci <> 'alice'", ROWS), ["4"]);
    assert.deepEqual(await select("ci IN ('ALICE', 'Bob')", ROWS), ["1", "2", "3", "4"]);
    assert.deepEqual(await select("ci NOT IN ('ALICE')", ROWS), ["4"]);
    assert.deepEqual(await select("ci IS DISTINCT FROM 'ALICE'", ROWS), ["4", "5"]);
    assert.deepEqual(await select("ci BETWEEN 'A' AND 'B'", ROWS), ["1", "2", "3"]);
    assert.deepEqual(await select("ci > 'B'", ROWS), ["4"]);
    assert.deepEqual(await select("ci = ANY('{ALICE}')", ROWS), ["1", "2", "3"]);
    assert.deepEqual(await select("ci = 'alice'::citext", ROWS), ["1", "2", "3"]);
  });

  it("compare with parameters", async () => {
    const rel = relation();
    const filter = (await resolveWhereConstants(compileWhereClause("ci = $1", { "1": "ALICE" }), rel)).filter;
    assert.deepEqual(ROWS.filter((r) => filter.evaluate(r, rel)).map((r) => r.id), ["1", "2", "3"]);
  });

  it("LIKE on citext ignores case", async () => {
    assert.deepEqual(await select("ci LIKE 'al%'", ROWS), ["1", "2", "3"]);
    assert.deepEqual(await select("ci NOT LIKE 'A%'", ROWS), ["4"]);
    assert.deepEqual(await select("ci ILIKE 'AL%'", ROWS), ["1", "2", "3"]);
  });

  it("compare as text next to a typed text value, as Postgres resolves citext = text", async () => {
    assert.deepEqual(await select("ci::text = 'Alice'", ROWS), ["1"]);
    assert.deepEqual(await select("ci = s", ROWS), ["1", "2", "3", "4"]);
    assert.deepEqual(await select("ci = ANY(ARRAY['ALICE'])", ROWS), ["3"]);
    assert.deepEqual(await select("lower(ci) = 'alice'", ROWS), ["1", "2", "3"]);
    assert.deepEqual(await select("ci || 'x' = 'alicex'", ROWS), ["2"]);
  });

  it("citext[] compares its elements case-insensitively", async () => {
    assert.deepEqual(await select("arr_ci = '{FOO,BAR}'", ROWS), ["1"]);
    assert.deepEqual(await select("arr_ci @> '{FOO}'", ROWS), ["1", "2"]);
    assert.deepEqual(await select("arr_ci @> ARRAY['FOO']::citext[]", ROWS), ["1", "2"]);
    assert.deepEqual(await select("arr_ci && '{BAZ,qux}'", ROWS), ["3"]);
    assert.deepEqual(await select("'FOO' = ANY(arr_ci)", ROWS), ["1", "2"]);
  });

  it("a domain over citext is citext", async () => {
    assert.deepEqual(await select("em = 'u1@EXAMPLE.com'", ROWS), ["1", "2"]);
  });

  it("follows the database's case rules (here a libc locale: one letter to one)", async () => {
    const rows: RowData[] = [
      { id: "1", ci: "STRASSE" },
      { id: "2", ci: "straße" },
      { id: "3", ci: "İ" },
    ];
    assert.deepEqual(await select("ci = 'strasse'", rows), ["1"]);
    assert.deepEqual(await select("ci = 'STRAẞE'", rows), ["2"]);
    assert.deepEqual(await select("ci = 'i'", rows), ["3"]);
  });

  it("refuses the uses it can't evaluate", () => {
    for (const where of [
      "ci % 'alise'",
      "coalesce(ci, 'x') = 'alice'",
      "ci IN (SELECT s FROM other)",
      "ci IN ('a', 'b'::text)",
      "ci + 1 = 2",
      "arr_ci < '{a}'",
      "arr_ci @> ARRAY['a']",
    ]) {
      assert.notDeepEqual(problemsOf(where), [], where);
    }
  });

  it("refuses case-insensitive comparison when the database's case rules are unknown", () => {
    assert.notDeepEqual(problemsOf("ci = 'alice'", relation(null)), []);
    // ... but text semantics need none.
    assert.deepEqual(problemsOf("ci::text = 'alice'", relation(null)), []);
  });

  it("orders citext only under a collation that orders by code point", () => {
    const rel = relation(LIBC);
    const filter = compileWhereClause("ci > 'B'");
    assert.notDeepEqual([...filter.collationProblems(rel), ...filter.typeProblems(rel)], []);
  });
});

describe("shape filters on domains", () => {
  it("evaluate a domain as its base type", async () => {
    assert.deepEqual(await select("m2 = 3.5", ROWS), ["1", "5"]);
    assert.deepEqual(await select("m2 > 3", ROWS), ["1", "2", "5"]);
    assert.deepEqual(await select("m2 + 1 = 11.25", ROWS), ["2"]);
  });
});

describe("shape filters on types compared by their printed text", () => {
  const canonicalize = async (reqs: readonly { value: string; type: string; output?: boolean }[]) =>
    reqs.map((r) => {
      assert.equal(r.output, true, "asks for the printed form, not the cast to text");
      if (r.type === "macaddr") return { ok: true as const, text: r.value.toLowerCase().replaceAll("-", ":") };
      if (r.type === "int4range") return { ok: true as const, text: r.value === "[3,7]" ? "[3,8)" : r.value };
      return { ok: true as const, text: r.value };
    });

  it("compare with constants in Postgres's printed form", async () => {
    const rel = relation();
    const rows: RowData[] = [
      { id: "1", mac: "08:00:2b:01:02:03", r4: "[3,8)" },
      { id: "2", mac: "08:00:2b:01:02:04", r4: "[1,6)" },
    ];
    for (const [where, want] of [
      ["mac = '08-00-2B-01-02-03'", ["1"]],
      ["mac <> '08-00-2B-01-02-03'", ["2"]],
      ["mac IN ('08-00-2B-01-02-04', '00:00:00:00:00:00')", ["2"]],
      ["r4 = '[3,7]'", ["1"]],
      ["r4 IS DISTINCT FROM '[3,7]'", ["2"]],
    ] as const) {
      assert.deepEqual(problemsOf(where, rel), [], where);
      const { filter } = await resolveWhereConstants(compileWhereClause(where), rel, canonicalize);
      assert.deepEqual(rows.filter((r) => filter.evaluate(r, rel)).map((r) => r.id), want, where);
    }
  });

  it("refuses ordering, containment, functions and casts", () => {
    for (const where of [
      "r4 @> 4",
      "r4 && '[3,4)'",
      "lower(r4) = 3",
      "r4 < '[4,5)'",
      "mac > '08:00:2b:01:02:05'",
      "addr < '10.0.10.0/24'",
      "addr::text = '10.0.0.1/32'",
      "addr = '10.0.3.0/24'::cidr",
      "s::inet = '10.0.0.1'",
      "hs @> 'a=>3'",
      "cu = '(3,2,3)'",
      "pr IS NULL",
      "pr IS NOT NULL",
      "r4",
      "r4 = r4 OR mac = '1'::text",
    ]) {
      assert.notDeepEqual(problemsOf(where), [], where);
    }
  });

  it("allows IS [NOT] NULL, IS DISTINCT FROM NULL and casts to text", () => {
    for (const where of ["r4 IS NULL", "hs IS NOT NULL", "cu IS NULL", "pr IS DISTINCT FROM NULL", "r4::text = '[3,8)'", "hs = 'a=>3'", "addr = '10.0.0.1'"]) {
      assert.deepEqual(problemsOf(where), [], where);
    }
  });
});

describe("shapes stored before catalog version 4", () => {
  it("are dropped when their clause filters on a type whose evaluation changed", () => {
    // Metadata saved before version 4 has no domain base types.
    const v4 = relation(C_DEFAULT, 3);
    const old = { ...v4, columns: v4.columns.map(({ baseTypeName: _, ...c }) => c) };
    for (const where of ["ci = 'alice'", "r4 = '[3,8)'", "m2 = 3.5", "ci::text = 'x'"]) {
      const problems = compileWhereClause(where).typeProblems(old, { restored: true });
      assert.ok(problems.some((p) => /evaluated differently/.test(p)), where);
    }
    for (const where of ["ci IS NULL", "s = 'x'"]) {
      const problems = compileWhereClause(where).typeProblems(old, { restored: true });
      assert.ok(!problems.some((p) => /evaluated differently/.test(p)), where);
    }
    assert.deepEqual(compileWhereClause("ci = 'alice'").typeProblems(relation(), { restored: true }), []);
  });

  it("restore citext comparisons the same way", () => {
    const rel = relation();
    const { filter } = restoreWhereConstants(compileWhereClause("ci = 'ALICE'"), rel, {});
    assert.deepEqual(ROWS.filter((r) => filter.evaluate(r, rel)).map((r) => r.id), ["1", "2", "3"]);
  });
});

describe("live queries over unmodelled column types", () => {
  const rel = relation();
  const check = async (sql: string) => {
    const parsed = await parseLiveSelect(sql, "public");
    checkUnmodelledColumnUses(parsed.stmt, [rel]);
  };

  it("allow selecting such a column, IS [NOT] NULL and a cast to text", async () => {
    for (const sql of [
      "SELECT id, ci, r4, mac, hs FROM t",
      "SELECT * FROM t",
      "SELECT id FROM t WHERE ci IS NULL",
      "SELECT ci::text AS c FROM t",
      "SELECT id FROM t WHERE ci::text = 'Alice'",
      "SELECT id FROM t WHERE m2 = 3.5",
    ]) {
      await check(sql);
    }
  });

  it("refuse comparing, grouping, deduplicating, ordering and computing with it", async () => {
    for (const sql of [
      "SELECT id FROM t WHERE ci = 'alice'",
      "SELECT ci, count(*) FROM t GROUP BY ci",
      "SELECT count(DISTINCT ci) FROM t",
      "SELECT DISTINCT ci FROM t",
      "SELECT id FROM t WHERE r4 @> 4",
      "SELECT id FROM t WHERE mac = '08-00-2B-01-02-03'",
      "SELECT addr::text FROM t",
      "SELECT id, ci FROM t ORDER BY ci",
      "SELECT lower(ci) FROM t",
      "SELECT ci FROM t UNION SELECT ci FROM t",
      "SELECT x.ci FROM (SELECT ci FROM t) x WHERE x.ci = 'a'",
    ]) {
      await assert.rejects(check(sql), LiveSqlValidationError, sql);
    }
  });
});

describe("column types against live Postgres", { skip: !pgOk }, () => {
  const table = `col_types_${process.pid}`;
  let admin: PostgresWireClient;
  let provider: PostgresSnapshotProvider;
  const created: string[] = [];

  const FILTERS = [
    "ci = 'alice'", "ci = 'ALICE'", "ci <> 'alice'", "ci IN ('ALICE', 'bob')", "ci NOT IN ('ALICE')",
    "ci IS DISTINCT FROM 'ALICE'", "ci = ANY(ARRAY['ALICE'])", "ci = ANY('{ALICE}')", "ci LIKE 'al%'", "ci NOT LIKE 'a%'",
    "ci ILIKE 'AL%'", "ci::text = 'Alice'", "lower(ci) = 'alice'", "ci = em", "ci = s", "ci BETWEEN 'A' AND 'B'", "ci > 'b'",
    "arr_ci = '{foo,BAR}'", "arr_ci @> ARRAY['foo']::citext[]", "arr_ci && ARRAY['FOO']::citext[]", "'FOO' = ANY(arr_ci)",
    "em = 'U1@EXAMPLE.COM'", "m2 = 3.5", "m2 > pi", "pi + 1 = 5", "m2 IN (3.50, 10.5)",
    "r4 = '[3,7]'", "r4 = '[3,8)'", "r4 <> '[3,8)'", "r4 @> 4", "r4 IS NULL",
    "mac = '08-00-2B-01-02-03'", "mac = '08002b:010203'", "mac IN ('08:00:2B:01:02:04')",
    "addr = '10.0.0.1/32'", "addr = '10.0.3.0/24'", "addr IN ('10.0.0.1')", "addr < '10.0.10.0/24'",
    "lsn = '0/3a'", "lsn = '0/03A'", "lsn > '0/9A'", "mon = '3.25'", "mon = 3.25::money", "mon > '3'",
    "hs = 'B=>\"x y\", a=>3'", "hs @> 'a=>3'", "tsr = '[2026-01-04 01:00+01, 2026-02-01 00:00+00)'",
    "pr IS NULL", "pr IS DISTINCT FROM NULL", "vb = '101'", "vb < B'11'",
  ];
  /** Filters that must be evaluated, not refused. */
  const MODELLED = [
    "ci = 'alice'", "ci IN ('ALICE', 'bob')", "ci LIKE 'al%'", "arr_ci @> ARRAY['foo']::citext[]", "'FOO' = ANY(arr_ci)",
    "em = 'U1@EXAMPLE.COM'", "m2 = 3.5", "m2 > pi", "r4 = '[3,7]'", "mac = '08-00-2B-01-02-03'", "addr = '10.0.0.1/32'",
    "lsn = '0/3a'", "mon = '3.25'", "hs = 'B=>\"x y\", a=>3'", "tsr = '[2026-01-04 01:00+01, 2026-02-01 00:00+00)'",
  ];

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    const [have] = await admin.query("SELECT extname FROM pg_extension");
    const present = new Set(have!.rows.map((r) => r.extname));
    for (const ext of ["citext", "hstore"]) {
      if (present.has(ext)) continue;
      await admin.query(`CREATE EXTENSION ${ext}`);
      created.push(ext);
    }
    await admin.query(`
      CREATE DOMAIN ${table}_m2 AS numeric(10,2);
      CREATE DOMAIN ${table}_pi AS int CHECK (VALUE > 0);
      CREATE DOMAIN ${table}_em AS citext;
      CREATE TYPE ${table}_pair AS (a int, b text);
      CREATE TABLE ${table} (id int PRIMARY KEY, ci citext, arr_ci citext[], em ${table}_em, s text, m2 ${table}_m2, pi ${table}_pi,
        r4 int4range, mac macaddr, addr inet, lsn pg_lsn, mon money, hs hstore, tsr tstzrange, pr ${table}_pair, vb varbit);
      INSERT INTO ${table} VALUES
        (1, 'Alice', '{Foo,bar}', 'U1@Example.com', 'Alice', 3.50, 4, '[3,8)', '08:00:2b:01:02:03', '10.0.0.1', '0/3A', 3.25, 'a=>3, B=>"x y"', '[2026-01-04 00:00+00, 2026-02-01 00:00+00)', ROW(1, 'x'), B'101'),
        (2, 'alice', '{foo}', 'u1@example.com', 'alice', 10.25, 3, '[1,6)', '08:00:2b:01:02:04', '10.0.3.0/24', '0/10A', 10, 'a=>4', 'empty', ROW(NULL, NULL), B'11'),
        (3, 'bob', NULL, 'x@y', 'BOB', 1, 9, NULL, NULL, '10.0.9.0/24', '0/9B', NULL, NULL, NULL, NULL, B'0'),
        (4, NULL, '{}', NULL, NULL, NULL, NULL, 'empty', '08:00:2b:ff:ff:ff', NULL, NULL, 0, '', NULL, ROW(2, NULL), NULL)`);
    provider = new PostgresSnapshotProvider(LIVE_PG_URL);
  });

  after(async () => {
    await provider?.close().catch(() => {});
    await admin?.query(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
    for (const t of ["m2", "pi", "em", "pair"]) {
      await admin?.query(`DROP ${t === "pair" ? "TYPE" : "DOMAIN"} IF EXISTS ${table}_${t}`).catch(() => {});
    }
    for (const ext of created.reverse()) await admin?.query(`DROP EXTENSION IF EXISTS ${ext}`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  it("each filter selects the rows Postgres selects, or is refused", async () => {
    const { relation: rel, rows } = await provider.queryRows("public", table);
    assert.equal(rel.columns.find((c) => c.name === "m2")?.baseTypeName, "numeric");
    assert.equal(rel.columns.find((c) => c.name === "em")?.baseTypeName, "citext");
    assert.equal(rel.columns.find((c) => c.name === "pr")?.isComposite, true);
    const mismatches: string[] = [];
    const refused: string[] = [];
    for (const where of FILTERS) {
      const compiled = compileWhereClause(where);
      const problems = [...compiled.collationProblems(rel), ...compiled.typeProblems(rel)];
      if (problems.length > 0) {
        refused.push(where);
        continue;
      }
      const { filter } = await resolveWhereConstants(compiled, rel, (reqs) => provider.canonicalizeValues(reqs));
      // The shape checks the resolved filter again before its snapshot.
      const again = [...filter.collationProblems(rel), ...filter.typeProblems(rel)];
      if (again.length > 0) {
        mismatches.push(`${where}: refused once its constants were resolved: ${again.join("; ")}`);
        continue;
      }
      const got = rows.filter((row) => filter.evaluate(row, rel)).map((row) => String(row.id)).sort();
      const [res] = await admin.query(`SELECT id FROM ${table} WHERE ${where}`);
      const want = res!.rows.map((r) => String(r.id)).sort();
      if (JSON.stringify(got) !== JSON.stringify(want)) {
        mismatches.push(`${where}: Postgres ${JSON.stringify(want)}, evaluator ${JSON.stringify(got)}`);
      }
    }
    assert.deepEqual(mismatches, []);
    // Ordering citext needs a byte-order collation: under another database default it is refused.
    const expectRefused = refused.filter((w) => MODELLED.includes(w));
    assert.deepEqual(expectRefused, []);
  });
});
