/**
 * Differential fuzzing of the WHERE evaluator against real Postgres.
 *
 * Generates random typed rows + random WHERE clauses, asks Postgres which rows match
 * (`SELECT id FROM t WHERE <clause>`), and asserts `compileWhereClause().evaluate()` picks
 * exactly the same rows. Postgres is the oracle, so any mismatch is a real sync bug: a client
 * would see rows Postgres says don't belong in its shape (or miss rows that do).
 *
 * Clauses Postgres rejects (type errors, overflow) are skipped and counted; clauses Postgres
 * accepts but slipstream-ts fails to parse are reported as failures.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { PostgresSnapshotProvider, PostgresWireClient, buildOrderedParamList } from "../../src/pg/wire.ts";
import { resolveWhereConstants } from "../../src/where/constants.ts";
import { compileWhereClause } from "../../src/where/evaluator.ts";
import { LIVE_PG_URL, probeLivePostgres } from "../live-pg.ts";
import { Rng, fuzzIterations, fuzzSeed } from "./prng.ts";
import {
  ALL_FEATURES,
  FUZZ_ENUM,
  fuzzRelation,
  fuzzTableDdl,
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

/**
 * Clauses Postgres runs and slipstream-ts refuses with a 400 on purpose (documented limits). The
 * generator produces few of them; any other refusal of a clause Postgres accepts is a failure.
 */
const KNOWN_UNSUPPORTED = [
  // @>, <@ and && match elements by their text, and an interval has several (P1D = PT24H)
  /on interval\[\] values is not supported/,
  // Postgres types a parameter once, from its first use; one used as two types is refused
  /^Parameter \$\d+ is used as /,
];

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
  let provider: PostgresSnapshotProvider;
  const rows: Record<string, string | null>[] = [];

  before(async () => {
    console.log(`[where-differential] FUZZ_SEED=${seed}`);
    const url = await cCollationDatabaseUrl();
    pg = PostgresWireClient.fromUrl(url, false);
    await pg.connect();
    // Rows must be read as the snapshot and replication connections deliver them (ISO dates,
    // UTC, iso_8601 intervals, hex bytea); the session defaults print intervals differently.
    await pg.applyDisplaySettings();
    // What shape creation uses to put constants in Postgres's output form.
    provider = new PostgresSnapshotProvider(url);
    await pg.query(`CREATE SCHEMA "${schema}"`);
    for (const statement of fuzzTableDdl(schema, "rows")) await pg.query(statement);
    // Lets a clause name the enum type without its schema: 'ok'::fuzz_mood.
    await pg.query(`SET search_path TO "${schema}", public`);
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
    await provider?.close().catch(() => {});
  });

  it("reads the enum's declared order from the catalog", async () => {
    const live = await provider.getRelationInfo(schema, "rows");
    const fixture = fuzzRelation(schema, "rows");
    for (const name of ["m", "ms"]) {
      const col = live!.columns.find((c) => c.name === name)!;
      const expected = fixture.columns.find((c) => c.name === name)!;
      assert.deepEqual(col.enumLabels, [...FUZZ_ENUM.labels]);
      assert.equal(col.typeSchema, schema);
      assert.equal(col.typeName, expected.typeName);
      assert.equal(col.dimensions ?? 0, expected.dimensions ?? 0);
    }
  });

  it("matches Postgres row selection for random WHERE clauses", async () => {
    const relation = fuzzRelation(schema, "rows");
    const iterations = fuzzIterations(400);
    const clauseRng = rng.fork("clauses");
    let compared = 0;
    let pgRejected = 0;
    let collationRejected = 0;
    let unsupportedRejected = 0;
    let boundCompared = 0;
    const failures: string[] = [];
    const canonicalize = provider.canonicalizeValues.bind(provider);

    for (let i = 0; i < iterations && failures.length < 10; i++) {
      const clause = randomWhereClause(clauseRng, features, 4);
      let expected: Set<string>;
      try {
        const sql = `SELECT id FROM ${table} WHERE ${clause.pg} ORDER BY id`;
        // A clause that uses a parameter twice is run with its parameters bound, as the
        // snapshot query is: Postgres types the parameter once, which literals would hide.
        const [res] = clause.bound
          ? await pg.queryParams(sql, buildOrderedParamList(clause.params, clause.pg))
          : await pg.query(sql);
        expected = new Set(res!.rows.map((r) => r.id!));
      } catch {
        pgRejected++;
        continue;
      }
      compared++;
      let actual: Set<string>;
      try {
        const compiled = compileWhereClause(clause.electric, clause.params);
        // Shapes whose result depends on a collation the evaluator can't reproduce are
        // rejected with a 400 at creation, so they never get evaluated.
        if (compiled.collationProblems(relation).length > 0) {
          collationRejected++;
          compared--;
          continue;
        }
        // The generator stays on the supported surface, so a clause refused for its types
        // (also a 400 at creation) is one Postgres runs and slipstream-ts wrongly turns down.
        const typeProblems = compiled.typeProblems(relation);
        if (typeProblems.length > 0) {
          if (typeProblems.every((p) => KNOWN_UNSUPPORTED.some((re) => re.test(p)))) {
            unsupportedRejected++;
            compared--;
            continue;
          }
          throw new Error(`rejected with 400: ${typeProblems[0]}`);
        }
        // As at shape creation: constants compared with date/time, interval, uuid, enum and
        // bytea values are put in Postgres's output form, by Postgres.
        const { filter, unresolved } = await resolveWhereConstants(compiled, relation, canonicalize);
        assert.equal(unresolved, 0, "every constant must be resolved once Postgres was asked");
        actual = new Set(rows.filter((row) => filter.evaluate(row, relation)).map((r) => r.id!));
        if (clause.bound) boundCompared++;
      } catch (err) {
        failures.push(
          `#${i} slipstream-ts threw where Postgres accepted:\n  where: ${clause.electric}\n  params: ${JSON.stringify(clause.params)}\n  error: ${(err as Error).message}`
        );
        continue;
      }
      const missing = [...expected].filter((id) => !actual.has(id));
      const extra = [...actual].filter((id) => !expected.has(id));
      if (missing.length || extra.length) {
        const sample = rows.find((r) => r.id === (missing[0] ?? extra[0]));
        failures.push(
          `#${i} selection mismatch:\n  where: ${clause.electric}\n  params: ${JSON.stringify(clause.params)}\n  missing (PG matched, slipstream-ts did not): ${missing.join(",") || "-"}\n  extra (slipstream-ts matched, PG did not): ${extra.join(",") || "-"}\n  sample row: ${JSON.stringify(sample)}`
        );
      }
    }

    console.log(
      `[where-differential] compared=${compared} pgRejected=${pgRejected} collationRejected=${collationRejected} unsupportedRejected=${unsupportedRejected} boundParams=${boundCompared} failures=${failures.length}`
    );
    assert.ok(compared > iterations * 0.3, `too few comparable clauses (${compared}/${iterations}); generator is producing mostly invalid SQL`);
    assert.equal(failures.length, 0, `FUZZ_SEED=${seed}\n${failures.join("\n\n")}`);
  });
});
