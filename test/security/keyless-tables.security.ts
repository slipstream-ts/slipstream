/**
 * Tables without a primary key.
 *
 * Postgres lets a table have no primary key, and a shape on such a table identifies a row
 * by all of its column values. That only works if the server writes a value the same way
 * every time: when the insert says `1.50` and the delete says `1.5`, the delete names a
 * row no client holds, the row stays in the shape for good, and every new client is sent a
 * row that no longer exists.
 *
 * For each column type below there are two tables with the same rows: one with a primary
 * key and one without. Two checks per type on the table without a key:
 *
 * - rows: a plain shape and a shape with a subquery hold exactly the rows Postgres has,
 *   after rows that came with the first sync and rows that came later were deleted and
 *   updated, for a client that followed and for a new client;
 * - values: the plain shape sends each value in the same form as the shape on the table
 *   with a primary key.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { knownGap, openAdmin, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { ShapeMirror } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

const ISSUE = "(#318)";
const ROWS_GAP = `on a table without a primary key the delete names the row with its value in another form than the insert, so deleted and updated rows stay ${ISSUE}`;
const VALUES_GAP = `on a table without a primary key the shape sends this type's values in another form than on a table with one ${ISSUE}`;

type Admin = Awaited<ReturnType<typeof openAdmin>>;

/** Column type ("{mood}" is an enum made for the run), sample values as SQL, and which of the two checks differ today. */
const TYPES: Array<[type: string, values: string[], gaps?: { rows?: boolean; values?: boolean }]> = [
  ["int", ["-2147483648", "7"]],
  ["bigint", ["9007199254740993", "-9223372036854775808"]],
  ["numeric", ["1.50", "12345678901234567890.123456789", "'NaN'", "0.000", "1e30", "-0.10", "7"], { rows: true }],
  ["numeric(10,2)", ["19.90", "100", "-0.01"], { rows: true }],
  ["real", ["0.1", "1e10", "'NaN'", "-0"], { values: true }],
  ["float8", ["0.1", "1e300", "'-Infinity'", "1.2345678901234568e+20"], { values: true }],
  ["money", ["'12.50'", "'-1'"]],
  ["text", ["''", "'a b'", "'ünï 😀'", "'\"quoted\"/slash'", "'1.50'"]],
  ["varchar(5)", ["'a'", "'a  '"]],
  ["char(3)", ["'a'", "'abc'"]],
  ["bool", ["true", "false"]],
  ["date", ["'2024-02-29'", "'0001-01-01'"]],
  ["timestamp", ["'2024-06-01 12:30:45.5'", "'1999-12-31 23:59:59.999999'"]],
  ["timestamptz", ["'2024-06-01 12:30:45.123456+02'", "'2024-01-01 00:00:00+00'"]],
  ["time", ["'16:05'", "'01:00:00.25'"]],
  ["interval", ["'1 day'", "'24 hours'", "'1 mon 2 days 03:04:05.5'"]],
  ["uuid", ["'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'", "'00000000-0000-0000-0000-000000000000'"]],
  ["bytea", ["'\\x41ff'", "'\\x'"]],
  ["json", [`'{"b": 2,  "a": 1}'`, `'{"a":1,"b":2}'`, `'[1, 2.50, "x"]'`, `'"s"'`, `'null'`, `'9007199254740993'`], { rows: true, values: true }],
  ["jsonb", [`'{"b": 2,  "a": 1}'`, `'[1, 2.50, "x"]'`, `'9007199254740993'`], { values: true }],
  ["int[]", ["'{1,2,NULL}'", "'{}'", "'{{1,2},{3,4}}'"], { values: true }],
  ["text[]", [`'{a,NULL,"b c","x,y"}'`, "'{}'"]],
  ["numeric[]", ["'{1.50,2.0}'"], { values: true }],
  ["bool[]", ["'{t,f,NULL}'"], { values: true }],
  ["{mood}", ["'sad'", "'happy'"]],
  ["inet", ["'10.0.0.1'", "'10.0.0.0/8'"]],
  ["bit(4)", ["B'1010'"]],
];

describe("tables without a primary key", { skip: pgAvailable ? false : "needs Postgres" }, () => {
  const tag = uniqueTag();
  const mood = `kmood_${tag}`;
  const other = `ko_${tag}`;
  const keyed = (k: number): string => `kp_${tag}_${k}`;
  const keyless = (k: number): string => `kn_${tag}_${k}`;
  const subquery = (): string => `n IN (SELECT id FROM "${other}")`;
  const rowProblems = new Map<number, string[]>();
  const valueProblems = new Map<number, string[]>();
  const ran = new Set<number>();
  let admin: Admin;
  let server: TargetServer;
  const port = (): number => server.port;

  /** The `n` of every row a client holds, in order; a row held twice is listed twice. */
  const held = (mirror: ShapeMirror): string =>
    mirror.refused ??
    [...mirror.rows.values()]
      .map((row) => Number((row as { n: unknown }).n))
      .sort((a, b) => a - b)
      .join(",");

  /** `n` to the value as sent. Rows of a keyless table are told apart by `n`, which every row has once. */
  function valuesOf(mirror: ShapeMirror): Map<string, string> {
    const values = new Map<string, string>();
    for (const row of mirror.rows.values()) {
      const { n, c } = row as { n: unknown; c: unknown };
      values.set(String(n), JSON.stringify(c));
    }
    return values;
  }

  async function wanted(k: number): Promise<string> {
    const rows = await rowsOf(admin, `SELECT n::text AS n FROM "${keyless(k)}" t ORDER BY t.n`);
    return rows.map((row) => row.n).join(",");
  }

  /** Follows a shape until it holds the rows Postgres has, for at most `waitMs`. */
  async function settle(mirror: ShapeMirror, want: string, waitMs: number): Promise<void> {
    const deadline = Date.now() + waitMs;
    for (;;) {
      await mirror.catchUp();
      if (mirror.refused || held(mirror) === want || Date.now() > deadline) return;
      await sleep(200);
    }
  }

  function compareRows(k: number, mirror: ShapeMirror, want: string, reader: string): void {
    const got = held(mirror);
    if (got !== want) rowProblems.get(k)!.push(`${reader} holds rows [${got}], Postgres has [${want}]`);
  }

  function compareValues(k: number, reference: ShapeMirror, mirror: ShapeMirror, stage: string): void {
    if (reference.refused || mirror.refused) {
      valueProblems.get(k)!.push(`${stage}: refused (${reference.refused ?? "with a key accepted"}; ${mirror.refused ?? "without a key accepted"})`);
      return;
    }
    const want = valuesOf(reference);
    for (const [n, value] of valuesOf(mirror)) {
      const theirs = want.get(n);
      if (theirs !== undefined && theirs !== value) {
        valueProblems.get(k)!.push(`${stage}: row ${n} is ${theirs} with a primary key and ${value} without`);
        return;
      }
    }
  }

  before(async () => {
    if (!pgAvailable) return;
    admin = await openAdmin();
    await admin.query(`CREATE TYPE "${mood}" AS ENUM ('sad', 'ok', 'happy')`);
    await admin.query(`CREATE TABLE "${other}" (id int PRIMARY KEY)`);
    await admin.query(`INSERT INTO "${other}" SELECT g FROM generate_series(1, 1000) g`);
    for (const [k, [type, values]] of TYPES.entries()) {
      const column = type.replace("{mood}", `"${mood}"`);
      await admin.query(`CREATE TABLE "${keyed(k)}" (n int PRIMARY KEY, c ${column})`);
      await admin.query(`CREATE TABLE "${keyless(k)}" (n int, c ${column})`);
      // Each value twice: rows 1.. are deleted later, rows 301.. are updated later.
      const rows = `${values.flatMap((value, i) => [`(${i + 1}, ${value})`, `(${i + 301}, ${value})`]).join(", ")}, (999, NULL)`;
      for (const table of [keyed(k), keyless(k)]) await admin.query(`INSERT INTO "${table}" VALUES ${rows}`);
    }
    server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" } });

    const followers: Array<{ reference: ShapeMirror; plain: ShapeMirror; withSubquery: ShapeMirror }> = [];
    for (const [k] of TYPES.entries()) {
      rowProblems.set(k, []);
      valueProblems.set(k, []);
      const want = await wanted(k);
      const reference = new ShapeMirror(port, { table: keyed(k) }, "/v1/shape");
      const plain = new ShapeMirror(port, { table: keyless(k) }, "/v1/shape");
      const withSubquery = new ShapeMirror(port, { table: keyless(k), where: subquery() }, "/v1/shape");
      await settle(reference, want, 15_000);
      await settle(plain, want, 15_000);
      await settle(withSubquery, want, 15_000);
      compareRows(k, plain, want, "at first sync, the plain shape");
      compareRows(k, withSubquery, want, "at first sync, the shape with a subquery");
      compareValues(k, reference, plain, "at first sync");
      followers.push({ reference, plain, withSubquery });
    }
    for (const [k] of TYPES.entries()) {
      for (const table of [keyed(k), keyless(k)]) {
        // Rows of the first sync are deleted; copies arrive, some are deleted again; rows of the first sync are updated.
        await admin.query(`DELETE FROM "${table}" WHERE n < 100`);
        await admin.query(`INSERT INTO "${table}" SELECT n - 200, c FROM "${table}" WHERE n BETWEEN 301 AND 400`);
        await admin.query(`DELETE FROM "${table}" WHERE n BETWEEN 101 AND 200`);
        await admin.query(`INSERT INTO "${table}" SELECT n - 100, c FROM "${table}" WHERE n BETWEEN 301 AND 400`);
        await admin.query(`UPDATE "${table}" SET n = n + 100 WHERE n BETWEEN 301 AND 400`);
      }
    }
    for (const [k, [, , gaps]] of TYPES.entries()) {
      const want = await wanted(k);
      const { reference, plain, withSubquery } = followers[k]!;
      // A type that is expected to differ gets a short wait, so that a strict run stays short.
      const waitMs = gaps?.rows ? 1_500 : 15_000;
      await settle(reference, want, 15_000);
      await settle(plain, want, waitMs);
      await settle(withSubquery, want, waitMs);
      compareRows(k, plain, want, "after the writes, the plain shape");
      compareRows(k, withSubquery, want, "after the writes, the shape with a subquery");
      compareValues(k, reference, plain, "after the writes");
      const freshPlain = new ShapeMirror(port, { table: keyless(k) }, "/v1/shape");
      const freshSubquery = new ShapeMirror(port, { table: keyless(k), where: subquery() }, "/v1/shape");
      await settle(freshPlain, want, 0);
      await settle(freshSubquery, want, 0);
      compareRows(k, freshPlain, want, "a new client of the plain shape");
      compareRows(k, freshSubquery, want, "a new client of the shape with a subquery");
      ran.add(k);
    }
  });

  after(async () => {
    if (!pgAvailable) return;
    await server?.dropReplicationObjects(admin).catch(() => {});
    await server?.stop().catch(() => {});
    for (const [k] of TYPES.entries()) await admin.query(`DROP TABLE IF EXISTS "${keyed(k)}", "${keyless(k)}"`).catch(() => {});
    await admin.query(`DROP TABLE IF EXISTS "${other}"`).catch(() => {});
    await admin.query(`DROP TYPE IF EXISTS "${mood}"`).catch(() => {});
    await admin.close();
  });

  for (const [k, [type, , gaps]] of TYPES.entries()) {
    const name = type.replace("{mood}", "an enum");
    it(`${name}: deleted and updated rows leave the shape`, gaps?.rows ? knownGap(ROWS_GAP) : {}, () => {
      assert.ok(ran.has(k), "the comparison did not run");
      const found = rowProblems.get(k)!;
      assert.equal(found.length, 0, found.join("; "));
    });
    it(`${name}: values are sent as on a table with a primary key`, gaps?.values ? knownGap(VALUES_GAP) : {}, () => {
      assert.ok(ran.has(k), "the comparison did not run");
      const found = valueProblems.get(k)!;
      assert.equal(found.length, 0, found.join("; "));
    });
  }

  it("the server is ready at the end", async () => {
    assert.ok(server.alive(), "the server process ended");
    const health = await server.health();
    assert.ok(health.ok, "the server does not say it is ready");
  });
});
