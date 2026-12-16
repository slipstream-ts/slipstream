/**
 * Columns of types the server has no model for.
 *
 * Postgres has far more types than numbers, text and dates: case-insensitive text
 * (`citext`), ranges, network addresses, money, key-value stores (`hstore`), label paths
 * (`ltree`), log positions, user-defined domains and composites. Applications filter on
 * them like on any other column: `email = '...'` on a citext column is how most
 * applications look up a user.
 *
 * Delivering such a value is easy: the server passes on the text Postgres prints. A
 * filter is another matter. Postgres evaluates the `where` clause for the first sync, the
 * server evaluates it itself for every later change, and the two must agree on every
 * row. For a type the server knows nothing about, comparing the printed text is right
 * only by coincidence: `'Alice' = 'alice'` is true for citext, `'[3,7]'` and `'[3,8)'`
 * are the same range, `0/10A` is a later log position than `0/9A`, and `10.0.10.0` is a
 * higher address than `10.0.9.0`.
 *
 * The rule is the one every filter suite here has: a client holds exactly the rows
 * `SELECT ... WHERE <filter>` returns in Postgres (at first sync, after changes, and as a
 * new client after the changes), or the filter is refused with a 400 from the start.
 * What must not happen is a shape that quietly holds other rows, or none.
 *
 * Two neighbours of the filter are covered as well: a subquery that joins on such a
 * column, and a primary key of such a type (the server builds row keys from it).
 *
 * Extensions the database does not have yet are created for the run and dropped again.
 * Known gaps are marked with their issue and fail under SECURITY_STRICT=1. Live queries
 * deliver arrays as JSON arrays by design, so the array column is left out there.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { TargetServer, knownGap, openAdmin, rowsOf, sleep, uniqueTag } from "./harness.ts";
import { ShapeMirror, canonicalRow } from "./mirror.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";

const pgAvailable = await probeLivePostgres();

/**
 * Whether the test database sorts text by language rules (`en_US.UTF-8`, an ICU locale)
 * instead of by bytes. The Postgres container image does; a `C` or `C.UTF-8` database
 * does not. One filter below orders a domain over text, and its answer depends on it.
 */
let linguisticDatabase = false;
if (pgAvailable) {
  const probe = await openAdmin();
  try {
    const db = (await rowsOf(probe, `SELECT datcollate, datlocprovider FROM pg_database WHERE datname = current_database()`))[0];
    linguisticDatabase = db?.datlocprovider === "i" || (db?.datlocprovider === "c" && !/^(C|POSIX)(\.utf-?8)?$/i.test(String(db?.datcollate)));
  } finally {
    await probe.close();
  }
}

const ISSUE = "(#141)";
const GAP = `a filter on a column type the server does not model is compared as text and selects other rows than Postgres ${ISSUE}`;
const LIVE_GAP = `a live query compares a column type the server does not model as text ${ISSUE}`;
const LIVE_VALUES_GAP = "a live query orders and adds up pg_lsn, inet, money and enum values as text (#108)";
const COLLATION_GAP = "a filter that orders a text domain is compared byte by byte where Postgres uses language rules (#143)";
/** Filters that differ from Postgres only in a database that sorts text by language rules, with their phases. */
const KNOWN_WRONG_LINGUISTIC = new Map<string, string>([[`em > 'U2'`, "23"]]);

const TAG = uniqueTag().toLowerCase().replace(/[^a-z0-9_]/g, "_");
const S = `ct_${TAG}`;
const T = `${S}.t`;
const P = `${S}.parents`;
const C = `${S}.children`;
const EXTENSIONS = ["citext", "hstore", "ltree", "cube", "pg_trgm"];

const PHASES = ["first sync", "a client that followed along, after changes", "a new client, after changes"] as const;
type Phase = (typeof PHASES)[number];

/** One row. Several columns have more than one spelling of the same value across rows. */
function rowSql(i: number): string {
  const two = String(i).padStart(2, "0");
  return `(${i}, '${i % 2 ? "Alice" : "alice"}', 'a=>${i}, B=>"x y"', 'Top.Science.N${i}', 'U${i}@Example.com', ${i}.50, ${i},
    ROW(${i}, 'p${i}'), '${["sad", "ok", "happy"][i % 3]}', '[${i},${i + 5})', '[2026-01-0${(i % 9) + 1} 00:00+00, 2026-02-01 00:00+00)',
    '{[${i},${i + 2}), [100,200)}', '(${i}, 2, 3)', '{Foo,bar}', '10.0.${i}.0/24', '08:00:2b:01:02:${two}', B'1010', B'10${i % 2}',
    'a fat cat', '<a>${i}</a>', '(${i},2)', ${i}.25, ${i}, 'nm${i}', 'c', '$.a[*]', '0/${i}A')`;
}

const COLUMNS = `
  id int PRIMARY KEY,
  ci citext, hs hstore, lt ltree,
  em ${S}.email, m2 ${S}.money2, pi ${S}.posint,
  pr ${S}.pair, md ${S}.mood,
  r4 int4range, tsr tstzrange, mr int4multirange,
  cu cube, arr_ci citext[], inet_c inet, mac macaddr, bits bit(4), vb varbit, tsv tsvector, x xml, pt point,
  mon money, o oid, n name, c "char", jp jsonpath, lsn pg_lsn`;

/** Row 5 takes the values of row 3 in other spellings; row 3 moves far away; row 1 goes. */
const CHANGES = [
  `INSERT INTO ${T} VALUES ${[7, 8, 9].map(rowSql).join(", ")}`,
  `UPDATE ${T} SET ci = 'ALICE', em = 'u1@example.COM', m2 = 3.5, pi = 4, md = 'ok', hs = 'a=>3', lt = 'Top.Science.N3', r4 = '[3,7]',
     pr = ROW(3, 'p3'), arr_ci = '{FOO}', inet_c = '10.0.3.0/24', mac = '08-00-2B-01-02-03', vb = B'101', mon = 3.25, o = 3, n = 'nm3',
     lsn = '0/3a', pt = '(3,2)', cu = '(3,2,3)', mr = '{[150,151)}' WHERE id = 5`,
  `UPDATE ${T} SET ci = 'bob', em = 'x@y', m2 = 99, pi = 99, md = 'sad', hs = 'z=>1', lt = 'Other', r4 = 'empty', pr = ROW(99, 'z'),
     arr_ci = '{z}', inet_c = '192.168.0.0/16', mac = '08:00:2b:ff:ff:ff', vb = B'0', mon = 99, o = 99, n = 'zz', lsn = '0/FF', pt = '(9,9)',
     cu = '(9)', mr = '{}', tsv = 'dog' WHERE id = 3`,
  `DELETE FROM ${T} WHERE id = 1`,
  // The subquery tables: parents switch on and off in another spelling, children arrive in a third.
  `UPDATE ${P} SET active = true WHERE pci = 'bob'`,
  `UPDATE ${P} SET active = false WHERE pci = 'ALICE'`,
  `INSERT INTO ${C} VALUES (6, 'CaRoL', 3, '10.0.0.3/32', 'f'), (7, 'ALICE', 2, '10.0.0.2', 'g')`,
  `UPDATE ${P} SET pnum = 1.0, pinet = '10.0.0.4' WHERE pci = 'carol'`,
];

/**
 * Primary keys of these types: three rows, then one is updated, one changes its key,
 * one is deleted and the freed key is used again.
 */
const KEYS: Array<{ type: string; name: string; keys: [string, string, string]; movedTo: string }> = [
  { type: "citext", name: "k_citext", keys: ["'Alice'", "'bob'", "'Carol'"], movedTo: "'ALICE2'" },
  { type: "ltree", name: "k_ltree", keys: ["'a.b'", "'a.c'", "'b'"], movedTo: "'z.z'" },
  { type: "int4range", name: "k_int4range", keys: ["'[1,3)'", "'[3,8)'", "'empty'"], movedTo: "'[9,10]'" },
  { type: "tstzrange", name: "k_tstzrange", keys: ["'[2026-01-01 00:00+00, 2026-01-02 00:00+00)'", "'[2026-01-02 00:00+00, 2026-01-03 00:00+00)'", "'empty'"], movedTo: "'[2027-01-01 00:00+00,)'" },
  { type: "money", name: "k_money", keys: ["'1.5'", "'2.25'", "'10'"], movedTo: "'99.99'" },
  { type: "pg_lsn", name: "k_pg_lsn", keys: ["'0/1A'", "'0/9A'", "'0/10A'"], movedTo: "'1/0'" },
  { type: "macaddr", name: "k_macaddr", keys: ["'08:00:2b:01:02:03'", "'08:00:2b:01:02:04'", "'ff:ff:ff:ff:ff:ff'"], movedTo: "'00-00-00-00-00-01'" },
  { type: "hstore", name: "k_hstore", keys: ["'a=>1'", "'a=>2'", "'b=>1, a=>1'"], movedTo: "'z=>9'" },
  { type: "cube", name: "k_cube", keys: ["'(1,2)'", "'(1,3)'", "'(2)'"], movedTo: "'(9,9,9)'" },
  { type: `${S}.mood`, name: "k_enum", keys: ["'sad'", "'ok'", "'happy'"], movedTo: "'meh'" },
  { type: `${S}.email`, name: "k_domain", keys: ["'a@x'", "'b@x'", "'C@x'"], movedTo: "'d@x'" },
  { type: "bit(4)", name: "k_bit", keys: ["B'0001'", "B'0010'", "B'1111'"], movedTo: "B'1000'" },
  { type: "name", name: "k_name", keys: ["'a'", "'b'", "'C'"], movedTo: "'d'" },
  { type: "oid", name: "k_oid", keys: ["1", "2", "30"], movedTo: "400" },
];

const FAMILIES: Array<{ family: string; table?: string; filters: string[] }> = [
  {
    family: "citext (case-insensitive text)",
    filters: [
      `ci = 'alice'`, `ci = 'ALICE'`, `ci = 'Alice'`, `ci <> 'alice'`, `ci IN ('ALICE', 'bob')`, `ci NOT IN ('ALICE')`, `ci IS DISTINCT FROM 'ALICE'`,
      `ci = ANY(ARRAY['ALICE'])`, `ci > 'B'`, `ci < 'b'`, `ci BETWEEN 'A' AND 'B'`, `ci LIKE 'al%'`, `ci LIKE 'A%'`, `ci NOT LIKE 'a%'`, `ci ILIKE 'AL%'`,
      `ci ~ '^a'`, `lower(ci) = 'alice'`, `upper(ci) = 'ALICE'`, `ci::text = 'Alice'`, `ci || 'x' = 'alicex'`, `length(ci) = 5`, `ci = em`,
      `ci % 'alise'`, `similarity(ci, 'alice') > 0.5`,
    ],
  },
  {
    family: "citext[]",
    filters: [`arr_ci = '{Foo,bar}'`, `arr_ci = '{foo,BAR}'`, `arr_ci @> ARRAY['foo']::citext[]`, `arr_ci && ARRAY['FOO']::citext[]`, `'FOO' = ANY(arr_ci)`],
  },
  {
    family: "domains",
    filters: [
      `em = 'U1@Example.com'`, `em = 'u1@example.com'`, `em LIKE 'U%'`, `em > 'U2'`, `lower(em) = 'u1@example.com'`, `upper(em) = 'U1@EXAMPLE.COM'`,
      `m2 > 2`, `m2 < 10`, `m2 = 3.5`, `m2 = 3.50`, `m2 = 10.5`, `m2 BETWEEN 3 AND 11`, `m2 IN (3.50, 10.5)`, `m2::text = '3.50'`, `m2 > pi`,
      `pi > 3`, `pi < 10`, `pi = 4`, `pi + 1 = 5`, `pi BETWEEN 3 AND 11`, `pi IN (3, 10)`, `pi * 2 > 19`,
    ],
  },
  { family: "enum", filters: [`md = 'ok'`, `md > 'sad'`, `md < 'happy'`, `md >= 'ok'`, `md IN ('ok', 'happy')`, `md::text > 'ok'`] },
  {
    family: "hstore",
    filters: [`hs ? 'a'`, `hs -> 'a' = '3'`, `hs @> 'a=>3'`, `hs = 'a=>3, B=>"x y"'`, `hs = 'B=>"x y", a=>3'`, `hs IS NOT NULL`],
  },
  {
    family: "ltree",
    filters: [`lt ~ '*.Science.*'`, `lt <@ 'Top.Science'`, `lt = 'Top.Science.N3'`, `lt < 'Top.Science.N2'`, `lt > 'Top.Science.N10'`, `nlevel(lt) = 3`],
  },
  {
    family: "ranges",
    filters: [
      `r4 @> 4`, `r4 && '[3,4)'`, `lower(r4) = 3`, `r4 = '[3,8)'`, `r4 = '[3,7]'`, `r4 <> '[3,8)'`, `r4 < '[4,5)'`, `isempty(r4)`, `r4 IS NOT NULL`,
      `tsr @> '2026-01-05 00:00+00'::timestamptz`, `tsr = '[2026-01-04 00:00+00, 2026-02-01 00:00+00)'`, `tsr = '[2026-01-04 01:00+01, 2026-02-01 00:00+00)'`,
      `mr @> 150`, `mr = '{[3,5), [100,200)}'`, `mr = '{[100,200), [3,5)}'`,
    ],
  },
  { family: "composite", filters: [`(pr).a = 3`, `pr IS NOT NULL`, `pr IS NULL`, `pr IS DISTINCT FROM NULL`] },
  {
    family: "network addresses",
    filters: [
      `inet_c = '10.0.3.0/24'`, `inet_c = '10.0.3.0/24'::cidr`, `inet_c < '10.0.10.0/24'`, `inet_c > '10.0.9.0/24'`, `inet_c >> '10.0.3.5'`, `inet_c <<= '10.0.0.0/16'`,
      `host(inet_c) = '10.0.3.0'`, `mac = '08:00:2b:01:02:03'`, `mac = '08-00-2B-01-02-03'`, `mac = '08002b:010203'`, `mac > '08:00:2b:01:02:05'`,
    ],
  },
  { family: "bit strings", filters: [`bits = B'1010'`, `bits = '1010'`, `bits < B'1011'`, `vb = B'101'`, `vb = '101'`, `vb < B'11'`] },
  { family: "text search, xml, jsonpath, point", filters: [`tsv @@ 'cat'`, `tsv @@ to_tsquery('fat & cat')`, `tsv IS NOT NULL`, `x IS NOT NULL`, `jp IS NOT NULL`, `pt IS NOT NULL`, `pt ~= '(3,2)'`] },
  { family: "money", filters: [`mon > '3'`, `mon < '10'`, `mon = '3.25'`, `mon = '$3.25'`, `mon = 3.25::money`] },
  {
    family: "oid, name, \"char\"",
    filters: [`o = 3`, `o = '03'`, `o > 9`, `o < 10`, `o IN (3, 10)`, `n = 'nm3'`, `n = 'nm10'`, `n < 'nm2'`, `n > 'NM'`, `n LIKE 'nm1%'`, `c = 'c'`, `c < 'd'`],
  },
  { family: "pg_lsn", filters: [`lsn = '0/3A'`, `lsn = '0/3a'`, `lsn = '0/03A'`, `lsn > '0/3A'`, `lsn > '0/9A'`, `lsn < '0/10A'`] },
  { family: "cube", filters: [`cu = '(3,2,3)'`, `cu = '(3, 2, 3)'`, `cu = '3,2,3'`] },
  {
    family: "a subquery that joins on such a column",
    table: C,
    filters: [
      `ci IN (SELECT pci FROM ${P} WHERE active)`,
      `ci NOT IN (SELECT pci FROM ${P} WHERE active)`,
      `num IN (SELECT pnum FROM ${P} WHERE active)`,
      `addr IN (SELECT pinet FROM ${P} WHERE active)`,
    ],
  },
];

/**
 * Filters that select other rows than Postgres today, with the phases in which they do
 * (1 first sync, 2 a follower after changes, 3 a new client after changes). Kept as a
 * list so that a filter that starts to fail is noticed, and so that each one can be struck
 * off when fixed.
 */
const KNOWN_WRONG = new Map<string, string>([
  [`ci IN (SELECT pci FROM ${P} WHERE active)`, "123"],
  // Wrong from the first sync on since the server evaluates the subquery itself (#162).
  [`ci NOT IN (SELECT pci FROM ${P} WHERE active)`, "123"],
  [`ci = 'alice'`, "123"],
  [`ci = 'ALICE'`, "123"],
  [`ci = 'Alice'`, "123"],
  [`ci <> 'alice'`, "23"],
  [`ci IN ('ALICE', 'bob')`, "123"],
  [`ci NOT IN ('ALICE')`, "23"],
  [`ci IS DISTINCT FROM 'ALICE'`, "23"],
  [`ci > 'B'`, "23"],
  [`ci BETWEEN 'A' AND 'B'`, "123"],
  [`ci LIKE 'al%'`, "123"],
  [`ci LIKE 'A%'`, "123"],
  [`ci NOT LIKE 'a%'`, "23"],
  [`ci % 'alise'`, "23"],
  [`arr_ci = '{foo,BAR}'`, "123"],
  [`arr_ci @> ARRAY['foo']::citext[]`, "123"],
  [`arr_ci && ARRAY['FOO']::citext[]`, "123"],
  [`'FOO' = ANY(arr_ci)`, "123"],
  [`m2 > pi`, "23"],
  [`hs @> 'a=>3'`, "123"],
  [`hs = 'a=>3, B=>"x y"'`, "1"],
  [`hs = 'B=>"x y", a=>3'`, "1"],
  [`lt <@ 'Top.Science'`, "123"],
  [`r4 @> 4`, "123"],
  [`r4 && '[3,4)'`, "123"],
  [`lower(r4) = 3`, "123"],
  [`r4 = '[3,7]'`, "123"],
  [`r4 < '[4,5)'`, "23"],
  [`tsr @> '2026-01-05 00:00+00'::timestamptz`, "123"],
  [`tsr = '[2026-01-04 00:00+00, 2026-02-01 00:00+00)'`, "123"],
  [`tsr = '[2026-01-04 01:00+01, 2026-02-01 00:00+00)'`, "123"],
  [`mr @> 150`, "123"],
  [`mr = '{[3,5), [100,200)}'`, "1"],
  [`mr = '{[100,200), [3,5)}'`, "1"],
  [`inet_c < '10.0.10.0/24'`, "123"],
  [`inet_c > '10.0.9.0/24'`, "123"],
  [`mac = '08-00-2B-01-02-03'`, "123"],
  [`mac = '08002b:010203'`, "123"],
  [`mon > '3'`, "123"],
  [`mon < '10'`, "23"],
  [`mon = '3.25'`, "123"],
  [`mon = 3.25::money`, "123"],
  [`lsn = '0/3a'`, "123"],
  [`lsn = '0/03A'`, "123"],
  [`lsn > '0/3A'`, "123"],
  [`lsn > '0/9A'`, "123"],
  [`lsn < '0/10A'`, "123"],
  [`cu = '(3,2,3)'`, "123"],
  [`cu = '3,2,3'`, "123"],
]);

const LIVE_QUERIES: Array<{ sql: string; gap?: string }> = [
  { sql: `SELECT id, ci, em, m2, md, mon, lsn, inet_c, mac FROM ${T}` },
  { sql: `SELECT id, hs, lt, r4, tsr, mr, pr, cu FROM ${T}` },
  { sql: `SELECT id FROM ${T} WHERE ci = 'alice'`, gap: LIVE_GAP },
  { sql: `SELECT ci, count(*) AS c FROM ${T} GROUP BY ci`, gap: LIVE_GAP },
  { sql: `SELECT count(DISTINCT ci) AS c FROM ${T}`, gap: LIVE_GAP },
  { sql: `SELECT id FROM ${T} WHERE em = 'U2@Example.com'` },
  { sql: `SELECT id FROM ${T} WHERE m2 = 3.5` },
  { sql: `SELECT id FROM ${T} WHERE r4 @> 4`, gap: LIVE_GAP },
  { sql: `SELECT id FROM ${T} WHERE r4 = '[3,7]'`, gap: LIVE_GAP },
  { sql: `SELECT id FROM ${T} WHERE lsn > '0/9A'`, gap: LIVE_VALUES_GAP },
  { sql: `SELECT max(lsn) AS m FROM ${T}`, gap: LIVE_VALUES_GAP },
  { sql: `SELECT id FROM ${T} WHERE inet_c < '10.0.10.0/24'`, gap: LIVE_VALUES_GAP },
  { sql: `SELECT min(inet_c) AS m FROM ${T}`, gap: LIVE_VALUES_GAP },
  { sql: `SELECT id FROM ${T} WHERE mon > '3'`, gap: LIVE_VALUES_GAP },
  { sql: `SELECT sum(mon) AS s FROM ${T}`, gap: LIVE_VALUES_GAP },
  { sql: `SELECT id FROM ${T} WHERE mac = '08-00-2B-01-02-03'`, gap: LIVE_GAP },
  { sql: `SELECT id FROM ${T} WHERE md > 'sad'`, gap: LIVE_VALUES_GAP },
  { sql: `SELECT md, count(*) AS c FROM ${T} GROUP BY md` },
];

/** What a client holds compared with Postgres: undefined when equal. */
function difference(got: string[], want: string[]): string | undefined {
  const a = [...got].sort();
  const b = [...want].sort();
  if (a.length === b.length && a.every((row, i) => row === b[i])) return undefined;
  const id = (row: string): string => (/\["id","(\d+)"\]/.exec(row)?.[1] ?? row.slice(0, 60));
  return `Postgres selects ${b.length} rows (${b.map(id).join(",")}), the client holds ${a.length} (${a.map(id).join(",")})`;
}

describe("columns of types the server has no model for", { skip: !pgAvailable && "no live Postgres" }, () => {
  let admin: PostgresWireClient;
  let server: TargetServer;
  let setupError: string | undefined;
  const createdExtensions: string[] = [];
  /** "<filter> | <phase>" to what differs, "refused" when declined from the start, or undefined when right. */
  const verdicts = new Map<string, string | undefined>();
  const refused = new Map<string, string>();
  const values = new Map<Phase, string | undefined>();
  const live = new Map<string, { first: string | undefined; later: string | undefined; refused?: string }>();
  /** "<key table> | shape or live | first or later" to what differs. */
  const keyVerdicts = new Map<string, string | undefined>();

  const truth = async (sql: string): Promise<string[]> => (await rowsOf(admin, sql)).map(canonicalRow);
  const held = (mirror: ShapeMirror): string[] => [...mirror.rows.values()].map(canonicalRow);

  before(async () => {
    admin = await openAdmin();
    try {
      const have = new Set((await rowsOf(admin, `SELECT extname FROM pg_extension`)).map((r) => r.extname));
      for (const ext of EXTENSIONS) {
        if (have.has(ext)) continue;
        await admin.query(`CREATE EXTENSION ${ext}`);
        createdExtensions.push(ext);
      }
      await admin.query(`
        CREATE SCHEMA ${S};
        CREATE DOMAIN ${S}.email AS text CHECK (VALUE ~ '@');
        CREATE DOMAIN ${S}.money2 AS numeric(10,2);
        CREATE DOMAIN ${S}.posint AS int CHECK (VALUE > 0);
        CREATE TYPE ${S}.pair AS (a int, b text);
        CREATE TYPE ${S}.mood AS ENUM ('sad', 'ok', 'happy', 'meh');
        CREATE TABLE ${T} (${COLUMNS});
        ALTER TABLE ${T} REPLICA IDENTITY FULL;
        INSERT INTO ${T} VALUES ${[1, 2, 3, 4, 5, 6, 10, 11, 12].map(rowSql).join(", ")};
        CREATE TABLE ${P} (pci citext PRIMARY KEY, pnum numeric(10,2), pinet inet, active boolean);
        CREATE TABLE ${C} (id int PRIMARY KEY, ci citext, num int, addr inet, note text);
        INSERT INTO ${P} VALUES ('alice', 1.00, '10.0.0.1', true), ('Bob', 2.00, '10.0.0.2/32', false), ('CAROL', 3.50, '10.0.0.3', true);
        INSERT INTO ${C} VALUES (1, 'Alice', 1, '10.0.0.1/32', 'a'), (2, 'alice', 2, '10.0.0.2', 'b'), (3, 'BOB', 3, '10.0.0.3', 'c'),
          (4, 'carol', 1, '10.0.0.4', 'd'), (5, 'dave', 2, '10.0.0.1', 'e')`);
      for (const { type, name, keys } of KEYS) {
        await admin.query(`CREATE TABLE ${S}.${name} (k ${type} PRIMARY KEY, n int, note text);
          INSERT INTO ${S}.${name} VALUES ${keys.map((key, i) => `(${key}, ${i}, 'n${i}')`).join(", ")}`);
      }
      server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" } });
      const port = (): number => server.port;

      const all = new ShapeMirror(port, { table: T });
      await all.catchUp();
      values.set(PHASES[0], all.refused ?? difference(held(all), await truth(`SELECT * FROM ${T}`)));

      const tableOf = new Map(FAMILIES.flatMap((f) => f.filters.map((where) => [where, f.table ?? T] as const)));
      const followers = new Map<string, ShapeMirror>();
      for (const [where, table] of tableOf) {
        const want = await truth(`SELECT * FROM ${table} WHERE ${where}`);
        const mirror = new ShapeMirror(port, { table, where });
        await mirror.catchUp().catch((err: unknown) => {
          mirror.refused = `no answer: ${String(err).slice(0, 120)}`;
        });
        if (mirror.refused) {
          refused.set(where, mirror.refused);
          continue;
        }
        followers.set(where, mirror);
        verdicts.set(`${where} | ${PHASES[0]}`, difference(held(mirror), want));
      }
      const liveFollowers = new Map<string, ShapeMirror>();
      for (const { sql } of LIVE_QUERIES) {
        const mirror = new ShapeMirror(port, { sql }, "/v1/query");
        await mirror.catchUp().catch((err: unknown) => {
          mirror.refused = `no answer: ${String(err).slice(0, 120)}`;
        });
        if (mirror.refused) {
          live.set(sql, { first: undefined, later: undefined, refused: mirror.refused });
          continue;
        }
        liveFollowers.set(sql, mirror);
        live.set(sql, { first: difference(held(mirror), await truth(sql)), later: undefined });
      }

      const keyFollowers = new Map<string, { shape: ShapeMirror; query: ShapeMirror }>();
      for (const { name } of KEYS) {
        const shape = new ShapeMirror(port, { table: `${S}.${name}` });
        const query = new ShapeMirror(port, { sql: `SELECT n, note FROM ${S}.${name}` }, "/v1/query");
        for (const [kind, mirror, sql] of [["shape", shape, `SELECT * FROM ${S}.${name}`], ["live", query, `SELECT n, note FROM ${S}.${name}`]] as const) {
          await mirror.catchUp().catch((err: unknown) => {
            mirror.refused = `no answer: ${String(err).slice(0, 120)}`;
          });
          keyVerdicts.set(`${name} | ${kind} | first`, mirror.refused ?? difference(held(mirror), await truth(sql)));
        }
        keyFollowers.set(name, { shape, query });
      }

      for (const change of CHANGES) await admin.query(change);
      for (const { name, keys, movedTo } of KEYS) {
        await admin.query(`UPDATE ${S}.${name} SET note = 'upd' WHERE k = ${keys[0]}`);
        await admin.query(`UPDATE ${S}.${name} SET k = ${movedTo}, n = 77 WHERE k = ${keys[1]}`);
        await admin.query(`DELETE FROM ${S}.${name} WHERE k = ${keys[2]}`);
        await admin.query(`INSERT INTO ${S}.${name} VALUES (${keys[1]}, 55, 'reused')`);
      }
      await admin.query(`UPDATE ${T} SET id = id WHERE id = 2`);
      const lsn = (await rowsOf(admin, `SELECT pg_current_wal_lsn()::text AS lsn`))[0]?.lsn;
      for (const deadline = Date.now() + 10_000; ; await sleep(50)) {
        const done = (await rowsOf(admin, `SELECT (confirmed_flush_lsn >= '${lsn}')::text AS ok FROM pg_replication_slots WHERE slot_name = '${server.slotName}'`))[0]?.ok;
        if (done === "true") break;
        if (Date.now() > deadline) throw new Error("the server did not confirm the changes within 10 s");
      }

      await all.catchUp();
      values.set(PHASES[1], all.refused ?? difference(held(all), await truth(`SELECT * FROM ${T}`)));
      const fresh = new ShapeMirror(port, { table: T });
      await fresh.catchUp();
      values.set(PHASES[2], fresh.refused ?? difference(held(fresh), await truth(`SELECT * FROM ${T}`)));

      for (const [name, { shape, query }] of keyFollowers) {
        for (const [kind, mirror, sql] of [["shape", shape, `SELECT * FROM ${S}.${name}`], ["live", query, `SELECT n, note FROM ${S}.${name}`]] as const) {
          if (mirror.refused) continue;
          await mirror.catchUp().catch((err: unknown) => {
            mirror.refused = `no answer: ${String(err).slice(0, 120)}`;
          });
          keyVerdicts.set(`${name} | ${kind} | later`, mirror.refused ?? difference(held(mirror), await truth(sql)));
        }
      }

      for (const [where, mirror] of followers) {
        const table = tableOf.get(where) ?? T;
        const want = await truth(`SELECT * FROM ${table} WHERE ${where}`);
        await mirror.catchUp().catch((err: unknown) => {
          mirror.refused = `no answer: ${String(err).slice(0, 120)}`;
        });
        verdicts.set(`${where} | ${PHASES[1]}`, mirror.refused ? `refused later: ${mirror.refused}` : difference(held(mirror), want));
        const newcomer = new ShapeMirror(port, { table, where });
        await newcomer.catchUp().catch((err: unknown) => {
          newcomer.refused = `no answer: ${String(err).slice(0, 120)}`;
        });
        verdicts.set(`${where} | ${PHASES[2]}`, newcomer.refused ? `refused later: ${newcomer.refused}` : difference(held(newcomer), want));
      }
      for (const [sql, mirror] of liveFollowers) {
        await mirror.catchUp().catch((err: unknown) => {
          mirror.refused = `no answer: ${String(err).slice(0, 120)}`;
        });
        live.get(sql)!.later = mirror.refused ? `refused later: ${mirror.refused}` : difference(held(mirror), await truth(sql));
      }
    } catch (err) {
      setupError = String((err as Error)?.stack ?? err).slice(0, 600);
    }
  });

  after(async () => {
    await server?.stop().catch(() => {});
    if (server) await server.dropReplicationObjects(admin).catch(() => {});
    await admin.query(`DROP SCHEMA IF EXISTS ${S} CASCADE`).catch(() => {});
    for (const ext of createdExtensions.reverse()) await admin.query(`DROP EXTENSION IF EXISTS ${ext}`).catch(() => {});
    await admin.close();
  });

  describe("a shape without a filter delivers every value as Postgres prints it", () => {
    for (const phase of PHASES) {
      it(phase, () => {
        assert.equal(setupError, undefined, "the scenario could not be set up");
        assert.ok(values.has(phase), "not checked");
        assert.equal(values.get(phase), undefined);
      });
    }
  });

  for (const { family, filters } of FAMILIES) {
    describe(`filters on ${family}`, () => {
      for (const where of filters) {
        describe(where.replaceAll(`${S}.`, ""), () => {
          for (const phase of PHASES) {
            const n = String(PHASES.indexOf(phase) + 1);
            const gap = KNOWN_WRONG.get(where)?.includes(n) ? knownGap(GAP) : linguisticDatabase && KNOWN_WRONG_LINGUISTIC.get(where)?.includes(n) ? knownGap(COLLATION_GAP) : {};
            it(phase, gap, () => {
              assert.equal(setupError, undefined, "the scenario could not be set up");
              const declined = refused.get(where);
              if (declined !== undefined) {
                // Declining is a correct answer, as long as it is a clean 400.
                assert.match(declined, /^400 /, `refused, but not with a 400: ${declined}`);
                return;
              }
              const key = `${where} | ${phase}`;
              assert.ok(verdicts.has(key), "the filter was not checked");
              assert.equal(verdicts.get(key), undefined);
            });
          }
        });
      }
    });
  }

  describe("a primary key of such a type", () => {
    for (const { type, name } of KEYS) {
      describe(type.replace(`${S}.`, "") + (name === "k_enum" ? " (enum)" : name === "k_domain" ? " (domain over text)" : ""), () => {
        for (const kind of ["shape", "live"] as const) {
          for (const when of ["first", "later"] as const) {
            const label = `${kind === "shape" ? "a shape" : "a live query"} holds what Postgres holds ${when === "first" ? "at first sync" : "after an update, a key change, a delete and a reused key"}`;
            it(label, () => {
              assert.equal(setupError, undefined, "the scenario could not be set up");
              const key = `${name} | ${kind} | ${when}`;
              assert.ok(keyVerdicts.has(key), "not checked");
              assert.equal(keyVerdicts.get(key), undefined);
            });
          }
        }
      });
    }
  });

  describe("live queries over the same columns", () => {
    for (const { sql, gap } of LIVE_QUERIES) {
      const name = sql.replace(`${S}.`, "");
      for (const when of ["first answer", "after changes"] as const) {
        it(`${name}: ${when}`, gap ? knownGap(gap) : {}, () => {
          assert.equal(setupError, undefined, "the scenario could not be set up");
          const seen = live.get(sql);
          assert.ok(seen, "the query was not checked");
          if (seen.refused !== undefined) {
            assert.match(seen.refused, /^400 /, `refused, but not with a 400: ${seen.refused}`);
            return;
          }
          assert.equal(when === "first answer" ? seen.first : seen.later, undefined);
        });
      }
    }
  });

  const serverErrors = (): Array<readonly [string, string]> =>
    [...refused, ...[...live].map(([sql, seen]) => [sql, seen.refused ?? ""] as const)].filter(([, answer]) => /^5\d\d /.test(answer));
  /** Since the single-engine rewrite this live query is answered with 500 (`invalid input syntax for type json`). */
  const KNOWN_500 = `SELECT id FROM ${T} WHERE r4 @> 4`;

  it("no filter and no query was answered with a server error", () => {
    assert.equal(setupError, undefined, "the scenario could not be set up");
    assert.deepEqual(serverErrors().filter(([sql]) => sql !== KNOWN_500), []);
  });

  it("a live query that asks whether a range contains a number is not answered with a server error", knownGap(`a live query with \`range @> number\` is answered with 500 instead of 400 or the rows ${ISSUE}`), () => {
    assert.equal(setupError, undefined, "the scenario could not be set up");
    assert.deepEqual(serverErrors().filter(([sql]) => sql === KNOWN_500), []);
  });
});
