/**
 * Primary keys that are easy to confuse.
 *
 * A client finds a row by its key, and so does the server: in its log, when it compacts,
 * when a live query's answer changes. If two different rows of a table ever get the same
 * key, one of them silently replaces the other in every client. This file fills tables
 * with keys chosen to collide under a careless encoding and checks that each row stays
 * its own row through updates, deletes, a key that changes hands, and a restart.
 *
 * Part one: text keys, alone and as a two-column key, whose parts look alike once they
 * are joined with the separators the key format uses (a slash, a double quote), with
 * empty parts, spaces, escapes, line breaks and letters that differ only in case or
 * composition.
 *
 * Part two: one table per key type with values that differ in ways a JavaScript value
 * can lose: integers past 2^53, decimals past 17 digits, microseconds, arrays whose text
 * forms differ only in quoting, bytea, jsonb.
 *
 * Shapes are compared row by row with Postgres. Live queries and shapes whose filter has
 * a subquery are compared by which rows they hold (the columns `n` and `note`, unique per
 * row), because how those print a decimal, a timestamp or an array is the subject of
 * `live-sql-values.security.ts` and `shape-values.security.ts`.
 *
 * Known gaps are marked with their issue and fail under SECURITY_STRICT=1.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { TargetServer, knownGap, openAdmin, rowsOf, sleep, uniqueTag } from "./harness.ts";
import { ShapeMirror, canonicalRow } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

/** Live queries hold decimals as doubles, so two keys that are the same double are one row to them. */
const DECIMAL_KEY_GAP = "a live query drops a row when two decimal keys are the same double (#108)";
/**
 * A shape with a subquery holds a decimal key as a double too: two keys that are the same
 * double are sent as one row, and a delete names the key as JavaScript prints the double
 * (`1e+30`, `1` for `1.0`), which is a row no client holds.
 */
const DECIMAL_SUBQUERY_GAP =
  "a shape with a subquery sends two decimal keys that are the same double as one row and never removes a deleted row whose key a double prints differently (#108)";

const TAG = uniqueTag().toLowerCase().replace(/[^a-z0-9_]/g, "_");
const P = `rk_${TAG}`;
const ENV = { SLIPSTREAM_INSECURE: "true" };

const PHASES = [
  "the first sync",
  "every row updated in one statement",
  "rows updated and deleted one key at a time",
  "a key changes hands and the old key is used again, in one transaction",
  "a restart, then every row updated",
] as const;
type Phase = (typeof PHASES)[number];

/** A table under test: its key columns and the keys of its rows, as SQL literals per column. */
interface KeyTable {
  name: string;
  label: string;
  columns: string;
  keyColumns: string[];
  keys: string[][];
  /** The key as a shape delivers it, where that differs from `SELECT`'s text. */
  shapeKey?: string;
  /** Live queries are a known gap for this table. */
  liveGap?: string;
  /** Shapes with a subquery are a known gap for this table. */
  subqueryGap?: string;
}

/** A string as a SQL literal. None of the values here contains `$k$`. */
function lit(value: string): string {
  return `$k$${value}$k$`;
}

function keyIs(table: KeyTable, key: string[]): string {
  return table.keyColumns.map((column, i) => `${column} = ${key[i]}`).join(" AND ");
}

/** Waits until the server has confirmed everything written so far, then a moment for clients. */
async function applied(admin: PostgresWireClient, server: TargetServer): Promise<boolean> {
  const [{ lsn }] = (await rowsOf(admin, "SELECT pg_current_wal_lsn()::text AS lsn")) as [{ lsn: string }];
  for (let i = 0; i < 200; i++) {
    const [row] = await rowsOf(
      admin,
      `SELECT (confirmed_flush_lsn >= '${lsn}'::pg_lsn)::text AS ok FROM pg_replication_slots WHERE slot_name = '${server.slotName}'`
    );
    if (row?.ok === "true") {
      await sleep(300);
      return true;
    }
    await sleep(50);
  }
  return false;
}

async function createAndFill(admin: PostgresWireClient, table: KeyTable): Promise<void> {
  await admin.query(
    `CREATE TABLE ${table.name} (${table.columns}, n int NOT NULL, note text, PRIMARY KEY (${table.keyColumns.join(", ")}))`
  );
  for (const [i, key] of table.keys.entries()) {
    await admin.query(`INSERT INTO ${table.name} VALUES (${key.join(", ")}, ${i + 1}, 'first')`);
  }
}

/** The writes of one phase. Every statement is its own transaction unless it says otherwise. */
async function write(admin: PostgresWireClient, table: KeyTable, phase: Phase): Promise<void> {
  const t = table.name;
  if (phase === "every row updated in one statement") {
    await admin.query(`UPDATE ${t} SET note = 'all updated'`);
  } else if (phase === "rows updated and deleted one key at a time") {
    for (const [i, key] of table.keys.entries()) {
      if (i % 3 === 0) await admin.query(`UPDATE ${t} SET n = n + 100, note = 'one updated' WHERE ${keyIs(table, key)}`);
      if (i % 3 === 1) await admin.query(`DELETE FROM ${t} WHERE ${keyIs(table, key)}`);
    }
  } else if (phase === "a key changes hands and the old key is used again, in one transaction") {
    // The row at i - 1 takes the key that was deleted at i, and a new row takes the key it left.
    for (const [i, freed] of table.keys.entries()) {
      if (i % 3 !== 1) continue;
      const holder = table.keys[i - 1]!;
      const moveTo = table.keyColumns.map((column, c) => `${column} = ${freed[c]}`).join(", ");
      await admin.query(
        `BEGIN; UPDATE ${t} SET ${moveTo}, note = 'moved' WHERE ${keyIs(table, holder)}; INSERT INTO ${t} VALUES (${holder.join(", ")}, ${700 + i}, 'took the old key'); COMMIT`
      );
    }
  } else if (phase === "a restart, then every row updated") {
    await admin.query(`UPDATE ${t} SET n = n + 7`);
  }
}

interface Follower {
  shape: ShapeMirror;
  subquery: ShapeMirror;
  live: ShapeMirror;
}

/** A filter with a subquery that every row passes: `n` stays below 2000 in every phase. */
function passesAll(ids: string): string {
  return `n IN (SELECT id FROM ${ids})`;
}

function liveSql(table: KeyTable): string {
  return `SELECT ${table.keyColumns.join(", ")}, n, note FROM ${table.name}`;
}

async function read(mirror: ShapeMirror): Promise<string | undefined> {
  try {
    await mirror.catchUp();
  } catch (err) {
    return `no answer: ${String(err).slice(0, 120)}`;
  }
  return mirror.refused ? `refused: ${mirror.refused.slice(0, 160)}` : undefined;
}

function compare(want: string[], got: string[]): string | undefined {
  const wanted = new Set(want);
  const held = new Set(got);
  const missing = want.filter((row) => !held.has(row));
  const extra = got.filter((row) => !wanted.has(row));
  if (missing.length === 0 && extra.length === 0 && want.length === got.length) return undefined;
  return `Postgres has ${want.length} rows, the client ${got.length}; missing ${missing.slice(0, 2).join(" ").slice(0, 160)}; not in Postgres ${extra.slice(0, 2).join(" ").slice(0, 160)}`;
}

async function shapeDifference(admin: PostgresWireClient, table: KeyTable, mirror: ShapeMirror): Promise<string | undefined> {
  const failed = await read(mirror);
  if (failed) return failed;
  const keys = table.shapeKey ?? table.keyColumns.join(", ");
  const want = (await rowsOf(admin, `SELECT ${keys}, n, note FROM ${table.name}`)).map(canonicalRow);
  return compare(want, [...mirror.rows.values()].map(canonicalRow));
}

/**
 * Which rows a reader holds, by the columns `n` and `note`. Used for live queries and for
 * shapes with a subquery: how those print a key's value is the subject of
 * `live-sql-values.security.ts` and `shape-values.security.ts`.
 */
async function liveDifference(admin: PostgresWireClient, table: KeyTable, mirror: ShapeMirror): Promise<string | undefined> {
  const failed = await read(mirror);
  if (failed) return failed;
  const which = (row: Record<string, unknown>): string => `${row.n} ${row.note}`;
  const want = (await rowsOf(admin, `SELECT n, note FROM ${table.name}`)).map(which);
  return compare(want, [...mirror.rows.values()].map(which));
}

/** Runs every phase against one server and records, per table and phase, what differed. */
function suite(title: string, tables: KeyTable[]): void {
  describe(title, { skip: !pgAvailable }, () => {
    let admin: PostgresWireClient;
    let server: TargetServer | undefined;
    let setupError: string | undefined;
    const ids = `${tables[0]!.name}_ids`;
    const shapes = new Map<string, string | undefined>();
    const subqueries = new Map<string, string | undefined>();
    const lives = new Map<string, string | undefined>();
    const repeated = new Map<string, number>();

    before(async () => {
      admin = await openAdmin();
      try {
        await admin.query("SET intervalstyle = iso_8601");
        await admin.query("SET TimeZone = 'UTC'");
        for (const table of tables) await createAndFill(admin, table);
        await admin.query(`CREATE TABLE ${ids} (id int PRIMARY KEY)`);
        await admin.query(`INSERT INTO ${ids} SELECT g FROM generate_series(1, 2000) g`);
        server = await TargetServer.start({ env: ENV });
        const port = (): number => server!.port;
        const followers = new Map<string, Follower>();
        for (const table of tables) {
          followers.set(table.name, {
            shape: new ShapeMirror(port, { table: table.name }),
            subquery: new ShapeMirror(port, { table: table.name, where: passesAll(ids) }),
            live: new ShapeMirror(port, { sql: liveSql(table) }, "/v1/query"),
          });
        }
        for (const phase of PHASES) {
          if (phase === "a restart, then every row updated") {
            await server.end("SIGTERM");
            server = await TargetServer.start({ env: ENV, resume: server });
          }
          for (const table of tables) await write(admin, table, phase);
          if (phase !== "the first sync") await applied(admin, server);
          for (const table of tables) {
            const id = `${table.name} ${phase}`;
            const follower = followers.get(table.name)!;
            let shape = await shapeDifference(admin, table, follower.shape);
            let subquery = await liveDifference(admin, table, follower.subquery);
            let live = await liveDifference(admin, table, follower.live);
            if (shape) shape = `a client that followed: ${shape}`;
            if (subquery) subquery = `a client that followed: ${subquery}`;
            if (live) live = `a client that followed: ${live}`;
            if (phase !== "the first sync") {
              const freshShape = await shapeDifference(admin, table, new ShapeMirror(port, { table: table.name }));
              const freshSubquery = await liveDifference(
                admin,
                table,
                new ShapeMirror(port, { table: table.name, where: passesAll(ids) })
              );
              if (!subquery && freshSubquery) subquery = `a new client: ${freshSubquery}`;
              const freshLive = await liveDifference(
                admin,
                table,
                new ShapeMirror(port, { sql: liveSql(table) }, "/v1/query")
              );
              if (!shape && freshShape) shape = `a new client: ${freshShape}`;
              if (!live && freshLive) live = `a new client: ${freshLive}`;
            }
            shapes.set(id, shape);
            subqueries.set(id, subquery);
            lives.set(id, live);
          }
        }
        for (const table of tables) repeated.set(table.name, followers.get(table.name)!.shape.repeatedInserts.length);
      } catch (err) {
        setupError = String(err).slice(0, 400);
      }
    });

    after(async () => {
      if (server?.alive()) await server.stop();
      await server?.dropReplicationObjects(admin).catch(() => {});
      for (const table of tables) await admin.query(`DROP TABLE IF EXISTS ${table.name}`).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS ${ids}`).catch(() => {});
      await admin.close();
    });

    it("every phase ran", () => {
      assert.equal(setupError, undefined);
    });

    for (const table of tables) {
      for (const phase of PHASES) {
        const id = `${table.name} ${phase}`;
        it(`${table.label}, a shape: ${phase}`, () => {
          assert.ok(shapes.has(id), `not reached: ${setupError}`);
          assert.equal(shapes.get(id), undefined);
        });
        it(`${table.label}, a shape with a subquery: ${phase}`, table.subqueryGap ? knownGap(table.subqueryGap) : {}, () => {
          assert.ok(subqueries.has(id), `not reached: ${setupError}`);
          assert.equal(subqueries.get(id), undefined);
        });
        it(`${table.label}, a live query: ${phase}`, table.liveGap ? knownGap(table.liveGap) : {}, () => {
          assert.ok(lives.has(id), `not reached: ${setupError}`);
          assert.equal(lives.get(id), undefined);
        });
      }
      it(`${table.label}: a client that followed was never sent a row it held as a new row`, () => {
        assert.equal(repeated.get(table.name), 0);
      });
    }
  });
}

// ---------------------------------------------------------------------------------------
// Part one: text keys that look alike once their parts are joined
// ---------------------------------------------------------------------------------------

const SLASH = "/";
const QUOTE = '"';
const BACKSLASH = "\\";

const PAIRS: Array<[string, string]> = [
  ["a", "b"],
  [`a${SLASH}b`, ""],
  ["", `a${SLASH}b`],
  [`a${QUOTE}${SLASH}${QUOTE}b`, "c"],
  ["a", `b${QUOTE}${SLASH}${QUOTE}c`],
  [`a${QUOTE}`, `${QUOTE}b`],
  [`a${SLASH}`, `${SLASH}b`],
  [`a${SLASH}${SLASH}b`, "c"],
  ["a", `${SLASH}b${SLASH}c`],
  [`a${SLASH}`, "b"],
  ["a", `${SLASH}b`],
  [`a${BACKSLASH}`, "b"],
  ["a", `${BACKSLASH}b`],
  [`${QUOTE}a${QUOTE}`, `${QUOTE}b${QUOTE}`],
  ["a%2Fb", "c"],
  ["a", "b%2Fc"],
  ["%22a", "b"],
  ["a\nb", "c"],
  ["a", "b\nc"],
  ["a\tb", "c"],
  ["a b", "c"],
  ["a", " b"],
  [" a", "b"],
  ["a ", "b"],
  ["ａ", "b"],
  ["á", "b"],
  ["á", "b"],
  ["A", "b"],
  ["a", "B"],
  ["null", "b"],
  ["NULL", "b"],
  ["", ""],
  [" ", ""],
  ["", " "],
  ["1", "2"],
  [`1${SLASH}2`, "3"],
  ["1", `2${SLASH}3`],
  [`${SLASH}${SLASH}`, SLASH],
  [SLASH, `${SLASH}${SLASH}`],
  [`${QUOTE}${QUOTE}`, QUOTE],
  [QUOTE, `${QUOTE}${QUOTE}`],
];

/** Every part on its own, and every pair joined the two ways a key format might join it. */
const SINGLES = [
  ...new Set(PAIRS.flatMap(([a, b]) => [a, b, `${a}${SLASH}${b}`, `${QUOTE}${a}${QUOTE}${SLASH}${QUOTE}${b}${QUOTE}`])),
];

suite("text keys that look alike once their parts are joined", [
  {
    name: `${P}_two`,
    label: "a two-column text key",
    columns: "k1 text, k2 text",
    keyColumns: ["k1", "k2"],
    keys: PAIRS.map(([a, b]) => [lit(a), lit(b)]),
  },
  {
    name: `${P}_one`,
    label: "a one-column text key",
    columns: "k text",
    keyColumns: ["k"],
    keys: SINGLES.map((k) => [lit(k)]),
  },
]);

// ---------------------------------------------------------------------------------------
// Part two: key types with values a JavaScript value can lose
// ---------------------------------------------------------------------------------------

const TYPED: Array<{ type: string; values: string[]; shapeKey?: string; liveGap?: string; subqueryGap?: string }> = [
  {
    type: "bigint",
    values: [
      "9007199254740992",
      "9007199254740993",
      "9007199254740991",
      "-9007199254740993",
      "9223372036854775807",
      "-9223372036854775808",
      "0",
      "1",
    ],
  },
  {
    type: "numeric",
    values: [
      "0.1",
      "0.10000000000000000001",
      "1e-30",
      "1e30",
      "100000000000000000000000000000.1",
      "123456789012345678901234567890",
      "123456789012345678901234567891",
      "NaN",
      "0",
      "1.50",
      "100.00",
    ],
    liveGap: DECIMAL_KEY_GAP,
    subqueryGap: DECIMAL_SUBQUERY_GAP,
  },
  {
    type: "float8",
    values: ["0.1", "0.30000000000000004", "0.3", "1e308", "NaN", "Infinity", "-Infinity", "5e-324", "0"],
  },
  {
    type: "timestamptz",
    values: [
      "2026-01-01 00:00:00.000001+00",
      "2026-01-01 00:00:00.000002+00",
      "2026-01-01 00:00:00+00",
      "infinity",
      "-infinity",
      "2026-01-01 00:00:00.001+00",
    ],
  },
  { type: "time", values: ["00:00:00.000001", "00:00:00.000002", "24:00:00", "00:00:00"] },
  { type: "bytea", values: ["\\x", "\\x00", "\\x0000", "\\x2f", "\\x22", "\\xff", "\\x222f22"] },
  {
    type: "text[]",
    values: [
      "{a,b}",
      '{"a,b"}',
      "{}",
      '{""}',
      "{NULL}",
      '{"NULL"}',
      "{a,NULL}",
      "{{a,b}}",
      "{{a},{b}}",
      '{"a/b"}',
      '{"a","/b"}',
    ],
  },
  { type: "int[]", values: ["{1,2}", "{12}", "{1,NULL}", "{}", "{{1,2}}", "{{1},{2}}"] },
  {
    type: "uuid",
    values: [
      "00000000-0000-0000-0000-000000000000",
      "ffffffff-ffff-ffff-ffff-ffffffffffff",
      "00000000-0000-0000-0000-000000000001",
    ],
  },
  { type: "char(3)", values: ["a", "a b", "", "ab"] },
  // A shape delivers a boolean as true or false, SELECT prints t or f.
  { type: "boolean", values: ["true", "false"], shapeKey: "CASE WHEN k THEN 'true' ELSE 'false' END AS k" },
  {
    type: "jsonb",
    values: ['{"a":1}', '{"a":"1"}', "[1]", '"1"', "1", "null", '{"a":null}', "{}", '{"a":[1,2]}', '{"a":"/"}'],
  },
  { type: "interval", values: ["1 day", "25 hours", "1 mon", "31 days", "00:00:00.000001", "-1 day"] },
  { type: "date", values: ["infinity", "-infinity", "2026-01-01", "0044-03-15 BC"] },
  { type: "inet", values: ["10.0.0.1", "10.0.0.1/24", "::1", "10.0.0.0/8"] },
];

suite(
  "keys of types whose values a JavaScript value can lose",
  TYPED.map((typed, i) => ({
    name: `${P}_t${i}`,
    label: `a ${typed.type} key`,
    columns: `k ${typed.type}`,
    keyColumns: ["k"],
    keys: typed.values.map((value) => [lit(value)]),
    shapeKey: typed.shapeKey,
    liveGap: typed.liveGap,
    subqueryGap: typed.subqueryGap,
  }))
);
