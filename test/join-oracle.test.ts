/**
 * Join shapes against Postgres as the oracle.
 *
 * Random transactions (inserts, updates including primary key moves, deletes, rollbacks) run
 * against five small tables while a set of join shapes is live. After each batch every shape must
 * hold exactly the rows Postgres returns for its query, both in its stored state and in the log a
 * client would replay from the start.
 *
 * Every few rounds the server is stopped and started again, with more writes while it is down
 * and sometimes with work still pending. The shapes must come back under the same handles, and a
 * client that kept its offset must end up with the same rows as one that starts over.
 *
 * On even seeds the server follows at most four changed or affected rows one by one, so most
 * rounds mix ordinary passes with the fallback that compares a shape against its full query.
 *
 * JOIN_FUZZ_SEED picks the random sequence (printed on failure), JOIN_FUZZ_ROUNDS its length,
 * JOIN_FUZZ_RESTART_EVERY how often the server restarts (0 for never), JOIN_FUZZ_MAX_AFFECTED
 * the server's `maxAffectedRoots`.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { Shape, ShapeStream } from "../src/client/shape-stream.ts";
import type { RowData } from "../src/types.ts";
import {
  canonicalRows,
  startJoinHarness,
  waitFor,
  type JoinHarness,
  type JoinLog,
} from "./join-harness.ts";
import { probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();
const SEED = Number(process.env.JOIN_FUZZ_SEED ?? (Date.now() & 0x7fffffff));
const ROUNDS = Number(process.env.JOIN_FUZZ_ROUNDS ?? 60);
const RESTART_EVERY = Number(process.env.JOIN_FUZZ_RESTART_EVERY ?? 15);
const MAX_AFFECTED = Number(process.env.JOIN_FUZZ_MAX_AFFECTED ?? (SEED % 2 === 0 ? 4 : 50_000));

function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

interface FuzzQuery {
  name: string;
  sql: (s: string) => string;
  params?: Record<string, string>;
  /** The columns the query selects. Key columns the server adds are not compared. */
  columns: string[];
}

const QUERIES: FuzzQuery[] = [
  {
    name: "inner join",
    sql: (s) => `SELECT a.id, a.v, b.id AS bid, b.v AS bv FROM ${s}.a a JOIN ${s}.b b ON b.a_id = a.id`,
    columns: ["id", "v", "bid", "bv"],
  },
  {
    name: "left join with added key column",
    sql: (s) => `SELECT a.id, a.v, a.flag, b.v AS bv FROM ${s}.a a LEFT JOIN ${s}.b b ON b.a_id = a.id`,
    columns: ["id", "v", "flag", "bv"],
  },
  {
    name: "anti-join",
    sql: (s) => `SELECT a.id, a.k FROM ${s}.a a LEFT JOIN ${s}.b b ON b.a_id = a.id AND b.k IS NOT NULL WHERE b.id IS NULL`,
    columns: ["id", "k"],
  },
  {
    name: "three tables, composite key, filter on the root",
    sql: (s) =>
      `SELECT a.id, b.id AS bid, c.n, c.v FROM ${s}.a a JOIN ${s}.b b ON b.a_id = a.id ` +
      `LEFT JOIN ${s}.c c ON c.b_id = b.id AND c.n > 1 WHERE a.flag`,
    columns: ["id", "bid", "n", "v"],
  },
  {
    name: "non-equi join on numeric and text key",
    sql: (s) => `SELECT a.id, d.code, d.w FROM ${s}.a a JOIN ${s}.d d ON d.k <= a.k AND d.w < 5`,
    columns: ["id", "code", "w"],
  },
  {
    name: "self-join",
    sql: (s) => `SELECT x.id, y.id AS other, y.v FROM ${s}.a x JOIN ${s}.a y ON y.k = x.k AND y.id <> x.id`,
    columns: ["id", "other", "v"],
  },
  {
    name: "parameter in WHERE on a joined table",
    sql: (s) => `SELECT b.id, b.v, a.v AS av FROM ${s}.b b JOIN ${s}.a a ON a.id = b.a_id WHERE a.k = $1 OR b.k = $2`,
    params: { "1": "2", "2": "0" },
    columns: ["id", "v", "av"],
  },
  {
    name: "left join chain with a filter over the null-extended side",
    sql: (s) =>
      `SELECT a.id, b.id AS bid, d.code FROM ${s}.a a LEFT JOIN ${s}.b b ON b.a_id = a.id ` +
      `LEFT JOIN ${s}.d d ON d.k = b.k WHERE coalesce(d.w, 0) < 4 AND a.v <> 'z'`,
    columns: ["id", "bid", "code"],
  },
  {
    name: "ON that reads only the other table",
    sql: (s) => `SELECT d.code, a.id FROM ${s}.d d JOIN ${s}.a a ON d.k > 1 WHERE a.id < 4`,
    columns: ["code", "id"],
  },
  {
    name: "composite-key root",
    sql: (s) => `SELECT c.b_id, c.n, c.v, b.v AS bv, a.v AS av FROM ${s}.c c JOIN ${s}.b b ON b.id = c.b_id LEFT JOIN ${s}.a a ON a.id = b.a_id`,
    columns: ["b_id", "n", "v", "bv", "av"],
  },
  {
    name: "timestamp and numeric key root",
    sql: (s) => `SELECT e.ts, e.n, e.v, a.id AS aid FROM ${s}.e e LEFT JOIN ${s}.a a ON a.k = e.n AND a.flag`,
    columns: ["ts", "n", "v", "aid"],
  },
  {
    name: "star over one table",
    sql: (s) => `SELECT b.*, d.code, d.w FROM ${s}.b b JOIN ${s}.d d ON d.k = b.k`,
    columns: ["id", "a_id", "k", "v", "code", "w"],
  },
];

describe("Join shapes: random transactions with Postgres as the oracle", { skip: !pgAvailable }, () => {
  let h: JoinHarness;
  let s: string;
  const rnd = mulberry32(SEED);
  const pick = <T>(items: readonly T[]): T => items[Math.floor(rnd() * items.length)]!;
  const int = (min: number, max: number): number => min + Math.floor(rnd() * (max - min + 1));
  const lit = (v: string | number | boolean | null): string =>
    v === null ? "NULL" : typeof v === "string" ? `'${v.replace(/'/g, "''")}'` : String(v);

  const K = [0, 1, 2, 3, null] as const;
  const V = ["x", "y", "z", "w", "it's", "ünï", ""] as const;
  const CODES = ["p", "q", "r", "s", "t", "Q r"] as const;
  const W = ["1", "1.50", "2.25", "4", "7.125", "10"] as const;
  const TS = ["2026-01-01 00:00:00+00", "2026-01-01 03:00:00+02", "2026-06-15 12:30:00.5+00", "2026-06-15 08:30:00-04"] as const;
  const N = ["0", "1", "1.0", "2", "3.50"] as const;
  const aId = () => int(1, 9);
  const bId = () => int(1, 12);

  function statement(): string {
    const table = pick(["a", "a", "b", "b", "b", "c", "c", "d", "e"]);
    const op = pick(["insert", "insert", "update", "update", "update", "delete"]);
    const t = `${s}.${table}`;
    if (table === "a") {
      if (op === "insert") {
        return `INSERT INTO ${t} VALUES (${aId()}, ${lit(pick(K))}, ${lit(pick(V))}, ${lit(rnd() < 0.6)}) ON CONFLICT DO NOTHING`;
      }
      if (op === "delete") {
        return rnd() < 0.8 ? `DELETE FROM ${t} WHERE id = ${aId()}` : `DELETE FROM ${t} WHERE k = ${int(0, 3)}`;
      }
      const from = aId();
      const to = aId();
      return pick([
        `UPDATE ${t} SET v = ${lit(pick(V))} WHERE id = ${from}`,
        `UPDATE ${t} SET k = ${lit(pick(K))} WHERE id = ${from}`,
        `UPDATE ${t} SET flag = NOT flag WHERE id = ${from}`,
        `UPDATE ${t} SET v = v WHERE id = ${from}`,
        `UPDATE ${t} SET k = k + 1 WHERE k < 2`,
        `UPDATE ${t} SET id = ${to} WHERE id = ${from} AND NOT EXISTS (SELECT 1 FROM ${t} WHERE id = ${to})`,
      ]);
    }
    if (table === "b") {
      const aRef = () => (rnd() < 0.15 ? null : aId());
      if (op === "insert") {
        return `INSERT INTO ${t} VALUES (${bId()}, ${lit(aRef())}, ${lit(pick(K))}, ${lit(pick(V))}) ON CONFLICT DO NOTHING`;
      }
      if (op === "delete") {
        return rnd() < 0.8 ? `DELETE FROM ${t} WHERE id = ${bId()}` : `DELETE FROM ${t} WHERE a_id = ${aId()}`;
      }
      const from = bId();
      const to = bId();
      return pick([
        `UPDATE ${t} SET a_id = ${lit(aRef())} WHERE id = ${from}`,
        `UPDATE ${t} SET k = ${lit(pick(K))} WHERE id = ${from}`,
        `UPDATE ${t} SET v = ${lit(pick(V))} WHERE id = ${from}`,
        `UPDATE ${t} SET a_id = ${aId()} WHERE a_id = ${aId()}`,
        `UPDATE ${t} SET id = ${to} WHERE id = ${from} AND NOT EXISTS (SELECT 1 FROM ${t} WHERE id = ${to})`,
      ]);
    }
    if (table === "c") {
      const key = () => `(${bId()}, ${int(1, 3)})`;
      if (op === "insert") {
        return `INSERT INTO ${t} VALUES (${bId()}, ${int(1, 3)}, ${lit(pick(V))}) ON CONFLICT DO NOTHING`;
      }
      if (op === "delete") return `DELETE FROM ${t} WHERE (b_id, n) = ${key()}`;
      const to = `(${bId()}, ${int(1, 3)})`;
      return pick([
        `UPDATE ${t} SET v = ${lit(pick(V))} WHERE (b_id, n) = ${key()}`,
        `UPDATE ${t} SET v = ${lit(pick(V))} WHERE b_id = ${bId()}`,
        `UPDATE ${t} SET (b_id, n) = ${to} WHERE (b_id, n) = ${key()} AND NOT EXISTS (SELECT 1 FROM ${t} WHERE (b_id, n) = ${to})`,
      ]);
    }
    if (table === "d") {
      if (op === "insert") {
        return `INSERT INTO ${t} VALUES (${lit(pick(CODES))}, ${lit(pick(K))}, ${pick(W)}) ON CONFLICT DO NOTHING`;
      }
      if (op === "delete") return `DELETE FROM ${t} WHERE code = ${lit(pick(CODES))}`;
      const to = pick(CODES);
      return pick([
        `UPDATE ${t} SET k = ${lit(pick(K))} WHERE code = ${lit(pick(CODES))}`,
        `UPDATE ${t} SET w = ${pick(W)} WHERE code = ${lit(pick(CODES))}`,
        `UPDATE ${t} SET code = ${lit(to)} WHERE code = ${lit(pick(CODES))} AND NOT EXISTS (SELECT 1 FROM ${t} WHERE code = ${lit(to)})`,
      ]);
    }
    const key = () => `(ts, n) = (${lit(pick(TS))}::timestamptz, ${pick(N)})`;
    if (op === "insert") {
      return `INSERT INTO ${t} VALUES (${lit(pick(TS))}, ${pick(N)}, ${lit(pick(V))}) ON CONFLICT DO NOTHING`;
    }
    if (op === "delete") return `DELETE FROM ${t} WHERE ${key()}`;
    return pick([
      `UPDATE ${t} SET v = ${lit(pick(V))} WHERE ${key()}`,
      `UPDATE ${t} SET n = n + 1 WHERE ${key()} AND NOT EXISTS (SELECT 1 FROM ${t} x WHERE x.ts = ${t}.ts AND x.n = ${t}.n + 1)`,
    ]);
  }

  function transaction(): string {
    const statements = Array.from({ length: int(1, 6) }, statement);
    return `BEGIN; ${statements.join("; ")}; ${rnd() < 0.1 ? "ROLLBACK" : "COMMIT"};`;
  }

  /** What Postgres returns for the query right now, in the text form the shape log uses. */
  async function oracle(q: FuzzQuery, boolColumns: Set<string>): Promise<RowData[]> {
    let sql = q.sql(s);
    for (const [n, value] of Object.entries(q.params ?? {})) {
      sql = sql.replaceAll(`$${n}`, lit(value));
    }
    return (await h.rows(sql)).map((row) => {
      const out: RowData = {};
      for (const column of q.columns) {
        const v = row[column] ?? null;
        out[column] = v !== null && boolColumns.has(column) ? (v === "t" ? "true" : "false") : v;
      }
      return out;
    });
  }

  const handles = new Map<string, string>();
  /** Per query, a client that never starts over: it continues from the offset it last saw. */
  const followers = new Map<string, JoinLog>();

  async function check(q: FuzzQuery, context: string): Promise<void> {
    const extra: Record<string, string> = {};
    for (const [n, value] of Object.entries(q.params ?? {})) extra[`params[${n}]`] = value;
    const log = await h.readLog(q.sql(s), extra);
    const known = handles.get(q.name);
    if (known) assert.equal(log.handle, known, `${q.name}: the shape was rebuilt (${context})`);
    else handles.set(q.name, log.handle);

    const boolColumns = new Set(
      Object.entries(log.schema).filter(([, c]) => c.type === "bool").map(([name]) => name)
    );
    const expected = canonicalRows(await oracle(q, boolColumns), q.columns);
    const replayed = canonicalRows(log.rows.values(), q.columns);
    const stored = canonicalRows(
      h.electric.joinManager!.getByHandle(log.handle)!.currentRows(),
      q.columns
    );
    const label = `${q.name} (${context})`;
    const follower = await h.readLog(q.sql(s), extra, followers.get(q.name));
    followers.set(q.name, follower);
    assert.equal(follower.handle, log.handle, `the follower was sent elsewhere: ${label}`);
    assert.deepEqual(
      canonicalRows(follower.rows.values(), q.columns),
      expected,
      `a client that kept its offset differs from Postgres: ${label}`
    );
    assert.deepEqual(replayed, expected, `log replay differs from Postgres: ${label}`);
    assert.deepEqual(stored, expected, `stored rows differ from Postgres: ${label}`);
    assert.equal(log.rows.size, expected.length, `duplicate or missing keys: ${label}`);
  }

  before(async () => {
    h = await startJoinHarness(
      "jfz",
      {},
      { persist: true, joins: { maxAffectedRoots: MAX_AFFECTED } }
    );
    s = `"${h.schema}"`;
    await h.exec(`
      CREATE TABLE ${s}.a (id int PRIMARY KEY, k int, v text, flag boolean NOT NULL DEFAULT true);
      CREATE TABLE ${s}.b (id int PRIMARY KEY, a_id int, k int, v text);
      CREATE TABLE ${s}.c (b_id int, n int, v text, PRIMARY KEY (b_id, n));
      CREATE TABLE ${s}.d (code text PRIMARY KEY, k int, w numeric);
      CREATE TABLE ${s}.e (ts timestamptz, n numeric, v text, PRIMARY KEY (ts, n));
    `);
  });

  after(async () => {
    await h?.stop();
  });

  it(`keeps ${QUERIES.length} join shapes equal to Postgres over ${ROUNDS} rounds (seed ${SEED})`, async () => {
    // Some data before any shape exists.
    for (let i = 0; i < 12; i++) await h.exec(transaction());

    const early = QUERIES.filter((_, i) => i % 2 === 0);
    const late = QUERIES.filter((_, i) => i % 2 === 1);
    for (const q of early) await check(q, "initial snapshot");

    const abort = new AbortController();
    const clients = [QUERIES[1]!, QUERIES[3]!].map((q) => ({
      q,
      shape: new Shape<RowData>(
        new ShapeStream({
          url: `${h.electric.url}/v1/join`,
          params: { query: q.sql(s), params: q.params },
          signal: abort.signal,
        })
      ),
    }));

    let lastTransactions: string[] = [];
    try {
      for (let round = 0; round < ROUNDS; round++) {
        lastTransactions = Array.from({ length: int(1, 4) }, transaction);

        if (round === 4) {
          // The other half of the shapes take their first snapshot while writes are in flight.
          const writing = (async () => {
            for (const tx of lastTransactions) await h.exec(tx);
            for (let i = 0; i < 10; i++) await h.exec(transaction());
          })();
          await Promise.all([writing, ...late.map((q) => h.readLog(q.sql(s), paramsOf(q)))]);
        } else {
          for (const tx of lastTransactions) await h.exec(tx);
        }

        if (RESTART_EVERY > 0 && round > 4 && round % RESTART_EVERY === RESTART_EVERY - 1) {
          // Stop right behind the writes above, so some of them may not be applied yet, and
          // write more while nothing is listening.
          lastTransactions.push("-- restart --");
          await h.restart(async () => {
            const offline = Array.from({ length: int(0, 3) }, transaction);
            lastTransactions.push(...offline);
            for (const tx of offline) await h.exec(tx);
          });
        }

        // Let some rounds pile up, so shapes also catch up over several batches at once.
        if (round !== ROUNDS - 1 && round > 4 && rnd() < 0.25) continue;
        await h.settle();
        for (const q of round >= 4 ? QUERIES : early) await check(q, `round ${round}`);
      }

      for (const { q, shape } of clients) {
        const boolColumns = new Set(["flag"]);
        const expected = canonicalRows(await oracle(q, boolColumns), q.columns);
        let actual: string[] = [];
        const asText = (rows: RowData[]) =>
          canonicalRows(
            rows.map((row) =>
              Object.fromEntries(
                Object.entries(row).map(([k, v]) => [k, v === null ? null : String(v)])
              )
            ),
            q.columns
          );
        await waitFor(() => {
          actual = asText(shape.currentRows);
          return JSON.stringify(actual) === JSON.stringify(expected);
        }, `the live client of "${q.name}" to converge`).catch(() => {
          assert.deepEqual(actual, expected, `live client differs from Postgres: ${q.name}`);
        });
      }
      assert.deepEqual(
        h.shapeErrors.map((e) => e.message),
        [],
        "no join shape reported an error"
      );
    } catch (err) {
      console.error(
        `\nJoin oracle test failed. Reproduce with JOIN_FUZZ_SEED=${SEED} JOIN_FUZZ_ROUNDS=${ROUNDS} JOIN_FUZZ_MAX_AFFECTED=${MAX_AFFECTED}\n` +
          `Last transactions:\n  ${lastTransactions.join("\n  ")}\n`
      );
      throw err;
    } finally {
      abort.abort();
    }
  });
});

function paramsOf(q: FuzzQuery): Record<string, string> {
  const extra: Record<string, string> = {};
  for (const [n, value] of Object.entries(q.params ?? {})) extra[`params[${n}]`] = value;
  return extra;
}
