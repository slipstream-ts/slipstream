/**
 * Differential fuzzing of the WHERE evaluator against real Postgres.
 *
 * Generates random typed rows + random WHERE clauses, asks Postgres which rows match
 * (`SELECT id FROM t WHERE <clause>`), and asserts `compileWhereClause().evaluate()` picks
 * exactly the same rows. Postgres is the oracle, so any mismatch is a real sync bug: a client
 * would see rows Postgres says don't belong in its shape (or miss rows that do).
 *
 * Clauses Postgres rejects (type errors, overflow) are skipped and counted; clauses Postgres
 * accepts but electric-ts fails to parse are reported as failures.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { PostgresWireClient } from "../../src/pg/wire.ts";
import { compileWhereClause } from "../../src/where/evaluator.ts";
import { LIVE_PG_URL, probeLivePostgres } from "../live-pg.ts";
import { Rng, fuzzIterations, fuzzSeed } from "./prng.ts";
import {
  ALL_FEATURES,
  FUZZ_TABLE_COLUMNS,
  fuzzRelation,
  randomRow,
  randomWhereClause,
  rowInsertSql,
  type GenFeatures,
} from "./where-gen.ts";

const pgOk = await probeLivePostgres();

const FUZZ_DB = "electric_fuzz_c";

/**
 * Comparisons between two literals/params (e.g. `'_' > $1`) use the DATABASE's default
 * collation, not the column's. Official postgres images default to en_US.utf8, where JS
 * code-unit order disagrees (tracked in #17), so run the oracle in a dedicated database with
 * the "C" collation. Column collation can still be varied with FUZZ_TEXT_COLLATION.
 */
async function cCollationDatabaseUrl(): Promise<string> {
  const admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
  await admin.connect();
  try {
    const [res] = await admin.query(`SELECT 1 FROM pg_database WHERE datname = '${FUZZ_DB}'`);
    if (res!.rows.length === 0) {
      await admin
        .query(`CREATE DATABASE ${FUZZ_DB} TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C'`)
        .catch((err: Error) => {
          if (!/already exists/.test(err.message)) throw err; // a concurrent run created it
        });
    }
  } finally {
    await admin.close().catch(() => {});
  }
  const url = new URL(LIVE_PG_URL);
  url.pathname = `/${FUZZ_DB}`;
  return url.toString();
}

/**
 * Operator families with known, tracked divergences from Postgres. Set FUZZ_WHERE_ALL=1 to
 * include them (e.g. when working on the evaluator). Empty since #17 was fixed; add a flag
 * here (with an issue link) if a new divergence has to be parked.
 */
export const KNOWN_DIVERGENCES: Partial<GenFeatures> = {};

/** FUZZ_WHERE_ENABLE=unicodeText,hugeIntegers turns individual known divergences back on. */
const enabled = new Set((process.env.FUZZ_WHERE_ENABLE ?? "").split(",").filter(Boolean));
const features: GenFeatures =
  process.env.FUZZ_WHERE_ALL === "1"
    ? ALL_FEATURES
    : {
        ...ALL_FEATURES,
        ...Object.fromEntries(Object.entries(KNOWN_DIVERGENCES).filter(([k]) => !enabled.has(k))),
      };

describe("WHERE evaluator differential fuzz vs Postgres", { skip: !pgOk }, () => {
  const seed = fuzzSeed();
  const rng = new Rng(seed);
  const schema = `fuzz_${Date.now().toString(36)}_${process.pid}`;
  const table = `"${schema}"."rows"`;
  let pg: PostgresWireClient;
  const rows: Record<string, string | null>[] = [];

  before(async () => {
    console.log(`[where-differential] FUZZ_SEED=${seed}`);
    pg = PostgresWireClient.fromUrl(await cCollationDatabaseUrl(), false);
    await pg.connect();
    await pg.query(`CREATE SCHEMA "${schema}"`);
    await pg.query(
      `CREATE TABLE ${table} (${FUZZ_TABLE_COLUMNS.map((c) => `"${c.name}" ${c.sql}`).join(", ")})`
    );
    const dataRng = rng.fork("rows");
    const n = 60;
    const inserts: string[] = [];
    for (let id = 1; id <= n; id++) {
      const row = randomRow(dataRng, id, features);
      inserts.push(rowInsertSql(table, row));
    }
    await pg.query(inserts.join(";\n"));
    // Read rows back in Postgres text format, which is what pgoutput delivers to the evaluator.
    const [res] = await pg.query(`SELECT * FROM ${table} ORDER BY id`);
    rows.push(...res!.rows);
  });

  after(async () => {
    await pg?.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
    await pg?.close().catch(() => {});
  });

  it("matches Postgres row selection for random WHERE clauses", async () => {
    const relation = fuzzRelation(schema, "rows");
    const iterations = fuzzIterations(400);
    const clauseRng = rng.fork("clauses");
    let compared = 0;
    let pgRejected = 0;
    let collationRejected = 0;
    const failures: string[] = [];

    for (let i = 0; i < iterations && failures.length < 10; i++) {
      const clause = randomWhereClause(clauseRng, features, 4);
      let expected: Set<string>;
      try {
        const [res] = await pg.query(`SELECT id FROM ${table} WHERE ${clause.pg} ORDER BY id`);
        expected = new Set(res!.rows.map((r) => r.id!));
      } catch {
        pgRejected++;
        continue;
      }
      compared++;
      let actual: Set<string>;
      try {
        const filter = compileWhereClause(clause.electric, clause.params);
        // Shapes whose result depends on a collation the evaluator can't reproduce are
        // rejected with a 400 at creation, so they never get evaluated.
        if (filter.collationProblems(relation).length > 0) {
          collationRejected++;
          compared--;
          continue;
        }
        actual = new Set(rows.filter((row) => filter.evaluate(row, relation)).map((r) => r.id!));
      } catch (err) {
        failures.push(
          `#${i} electric-ts threw where Postgres accepted:\n  where: ${clause.electric}\n  params: ${JSON.stringify(clause.params)}\n  error: ${(err as Error).message}`
        );
        continue;
      }
      const missing = [...expected].filter((id) => !actual.has(id));
      const extra = [...actual].filter((id) => !expected.has(id));
      if (missing.length || extra.length) {
        const sample = rows.find((r) => r.id === (missing[0] ?? extra[0]));
        failures.push(
          `#${i} selection mismatch:\n  where: ${clause.electric}\n  params: ${JSON.stringify(clause.params)}\n  missing (PG matched, electric-ts did not): ${missing.join(",") || "-"}\n  extra (electric-ts matched, PG did not): ${extra.join(",") || "-"}\n  sample row: ${JSON.stringify(sample)}`
        );
      }
    }

    console.log(
      `[where-differential] compared=${compared} pgRejected=${pgRejected} collationRejected=${collationRejected} failures=${failures.length}`
    );
    assert.ok(compared > iterations * 0.3, `too few comparable clauses (${compared}/${iterations}); generator is producing mostly invalid SQL`);
    assert.equal(failures.length, 0, `FUZZ_SEED=${seed}\n${failures.join("\n\n")}`);
  });
});
