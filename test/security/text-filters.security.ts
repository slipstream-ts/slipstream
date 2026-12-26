/**
 * Shape filters on text beyond ASCII.
 *
 * A shape's `where` clause decides which rows a client may hold, and applications use it
 * to scope data: `lower(email) = '...'`, `name ILIKE '...'`, `upper(country) = '...'`.
 * Postgres evaluates the clause for the first sync; the server evaluates it itself for
 * every later change. The two must agree on every row, or a shape's content depends on
 * when a row was written: a row that was filtered out at first sync appears after an
 * update that does not change it, and disappears again on a refetch.
 *
 * Case mapping is where they can disagree. Postgres with a libc locale (the default of
 * nearly every installation) maps one character to one character: `upper('straße')` is
 * `STRAßE`, `lower('İ')` is `i`, `lower('Σ')` is `σ` wherever it stands. Full Unicode
 * case mapping, which JavaScript's `toUpperCase` and an ICU database apply, answers
 * `STRASSE`, `i̇` (with a combining dot) and a final `ς`. A length-changing mapping also
 * changes what `_` and `length()` see.
 *
 * The oracle is Postgres itself: after the first sync, after the same texts arrived as
 * new rows, and after every old row took another text, each client must hold exactly
 * the rows `SELECT ... WHERE <filter>` returns in the database the server runs against.
 * Refusing a filter with a 4xx is always a correct answer.
 *
 * Known gaps are marked with their issue and fail under SECURITY_STRICT=1.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { TargetServer, knownGap, openAdmin, rowsOf, sleep, uniqueTag } from "./harness.ts";
import { ShapeMirror } from "./mirror.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";

const pgAvailable = await probeLivePostgres();

const ISSUE = "(#119)";
const CASE_GAP = `the server maps case with full Unicode rules where the database maps one character to one, so the filter selects other rows than Postgres ${ISSUE}`;

const TEXTS = [
  "straße", "STRASSE", "😀 emoji", "İstanbul", "istanbul", "ISTANBUL", "ıstanbul", "ﬁ", "FI", "école", "école", "ÉCOLE", "ÅNGSTRÖM", "ångström",
  "ΣΊΣΥΦΟΣ", "σίσυφος", "ǆ", "ǅ", "ŉ", "a b", "A😀B", "日本語", "ｆｕｌｌ", "ＦＵＬＬ", "ǰ", "ß", "o'neil", "100%", "under_score",
];

const PHASES = ["first sync", "follower after the same texts arrived as changes", "new client after the changes"] as const;
type Phase = (typeof PHASES)[number];

interface Filter {
  where: string;
  /** The phases in which the filter is known to select other rows than Postgres. */
  gap?: readonly Phase[];
}

const ALWAYS = PHASES;
/** Postgres filters the first sync, so only rows the server wrongly lets in later differ. */
const LATER = PHASES.slice(1);

const FILTERS: Filter[] = [
  // Case mapping that changes the number of characters, or depends on position.
  { where: "upper(s) = 'STRASSE'", gap: LATER },
  { where: "upper(s) = 'STRAßE'", gap: ALWAYS },
  { where: "upper(s) = 'FI'", gap: LATER },
  { where: "upper(s) = 'ŉ'", gap: ALWAYS },
  { where: "lower(s) = 'istanbul'", gap: ALWAYS },
  { where: "lower(s) = 'σίσυφος'", gap: LATER },
  { where: "lower(s) = 'σίσυφοσ'", gap: ALWAYS },
  { where: "s ILIKE 'istanbul'", gap: ALWAYS },
  { where: "s ILIKE 'ISTANBUL'", gap: ALWAYS },
  { where: "s ILIKE 'İSTANBUL'", gap: ALWAYS },
  { where: "s ILIKE 'σίσυφος'", gap: LATER },
  { where: "upper(s) = lower(s)", gap: ALWAYS },
  { where: "lower(upper(s)) = s", gap: ALWAYS },
  // One-to-one case mapping, in any script.
  { where: "upper(s) = 'ÉCOLE'" },
  { where: "upper(s) = 'ISTANBUL'" },
  { where: "upper(s) = 'İSTANBUL'" },
  { where: "upper(s) = 'ÅNGSTRÖM'" },
  { where: "upper(s) = 'ΣΊΣΥΦΟΣ'" },
  { where: "upper(s) = 'Ǆ'" },
  { where: "upper(s) = 'ＦＵＬＬ'" },
  { where: "lower(s) = 'straße'" },
  { where: "lower(s) = 'strasse'" },
  { where: "lower(s) = 'école'" },
  { where: "lower(s) = 'ångström'" },
  { where: "lower(s) = 'ǆ'" },
  { where: "lower(s) = 'ｆｕｌｌ'" },
  { where: "s ILIKE 'STRASSE'" },
  { where: "s ILIKE 'STRAßE'" },
  { where: "s ILIKE 'ångström'" },
  { where: "s ILIKE 'ÉCOLE'" },
  { where: "s ILIKE 'fi'" },
  { where: "s ILIKE 'ǆ'" },
  { where: "s ILIKE 'full'" },
  { where: "s ILIKE 'ｆｕｌｌ'" },
  // One character is one character, whatever it takes to store.
  { where: "s LIKE '_ emoji'" },
  { where: "s LIKE 'A_B'" },
  { where: "s LIKE '_cole'" },
  { where: "s LIKE '__cole'" },
  { where: "s LIKE 'stra_e'" },
  { where: "s LIKE '___'" },
  { where: "s LIKE '_'" },
  { where: "s NOT LIKE '_%'" },
  { where: "s LIKE '100\\%'" },
  { where: "s LIKE 'under\\_score'" },
  { where: "s LIKE 'under_score'" },
  { where: "length(s) = 1" },
  { where: "length(s) = 3" },
  { where: "length(s) = 7" },
  { where: "char_length(s) = 3" },
  // Equality is by bytes: a composed and a decomposed é are different texts.
  { where: "s = 'école'" },
  { where: "s IN ('ß', 'ǰ', 'o''neil')" },
  { where: "s || 'x' = 'ßx'" },
  { where: "trim(s) = 'a b'" },
  { where: "btrim(s, '😀') = ' emoji'" },
  // Functions and operators the server may decline; if it answers, the answer must be Postgres'.
  { where: "s ~* '^istanbul$'" },
  { where: "s SIMILAR TO '_'" },
  { where: "initcap(s) = 'École'" },
  { where: "left(s, 1) = '😀'" },
  { where: "octet_length(s) = 4" },
];

const quoted = (text: string): string => `'${text.replaceAll("'", "''")}'`;

describe("shape filters on text beyond ASCII select the rows Postgres selects", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let server: TargetServer;
  const table = `tf_${uniqueTag().toLowerCase()}`;
  /** Per filter and phase: undefined when right or refused with a 4xx, else what differs. */
  const verdicts = new Map<string, string | undefined>();
  /** Per filter: the phases in which the server refused it. */
  const refusals = new Map<string, Phase[]>();
  let startedOver: string[] = [];

  const mirror = (f: Filter): ShapeMirror => new ShapeMirror(() => server.port, { table, where: f.where });

  async function settle(mirrors: Map<Filter, ShapeMirror>): Promise<void> {
    const all = [...mirrors.values()];
    // In batches: the server builds a limited number of new shapes at a time.
    for (let i = 0; i < all.length; i += 12) await Promise.all(all.slice(i, i + 12).map((m) => m.catchUp()));
  }

  async function judge(phase: Phase, mirrors: Map<Filter, ShapeMirror>): Promise<void> {
    for (const [f, m] of mirrors) {
      const key = `${f.where} | ${phase}`;
      if (m.refused) {
        refusals.set(f.where, [...(refusals.get(f.where) ?? []), phase]);
        verdicts.set(key, /^4\d\d /.test(m.refused) ? undefined : `refused with ${m.refused}`);
        continue;
      }
      let truth: Record<string, string | null>[];
      try {
        truth = await rowsOf(admin, `SELECT id::text AS id, s FROM "${table}" WHERE ${f.where} ORDER BY id`);
      } catch (err) {
        verdicts.set(key, `Postgres rejects the filter (${String(err).slice(0, 120)}) and the server answered it`);
        continue;
      }
      const want = new Map(truth.map((r) => [r.id!, r.s!]));
      const got = new Map([...m.rows.values()].map((r) => [String(r.id), String(r.s)]));
      const missing = [...want].filter(([id, s]) => got.get(id) !== s).map(([id, s]) => `${id} ${JSON.stringify(s)}`);
      const extra = [...got].filter(([id]) => !want.has(id)).map(([id, s]) => `${id} ${JSON.stringify(s)}`);
      verdicts.set(
        key,
        missing.length || extra.length
          ? `${missing.length ? `the client lacks ${missing.slice(0, 4).join(", ")}` : ""}${missing.length && extra.length ? "; " : ""}${
              extra.length ? `the client holds ${extra.slice(0, 4).join(", ")}, which Postgres does not select` : ""
            }`
          : undefined
      );
    }
  }

  /** Waits until the server has stored everything committed so far. */
  async function applied(): Promise<void> {
    const lsn = (await rowsOf(admin, `SELECT pg_current_wal_lsn() AS lsn`))[0]!.lsn!;
    for (const deadline = Date.now() + 20_000; Date.now() < deadline; ) {
      const rows = await rowsOf(admin, `SELECT confirmed_flush_lsn >= '${lsn}'::pg_lsn AS past FROM pg_replication_slots WHERE slot_name = '${server.slotName}'`);
      if (rows[0]?.past === "t") return sleep(300);
      await sleep(50);
    }
    throw new Error("the server did not apply the changes within 20 s");
  }

  before(async () => {
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, s text)`);
    await admin.query(`INSERT INTO "${table}" VALUES ${TEXTS.map((text, k) => `(${k}, ${quoted(text)})`).join(", ")}`);
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });

    const followers = new Map(FILTERS.map((f) => [f, mirror(f)]));
    await settle(followers);
    await judge(PHASES[0], followers);

    // The same texts again as new rows, then every old row takes its neighbour's text: each text now
    // reaches each filter as an insert and as an update, evaluated by the server alone.
    await admin.query(`BEGIN; INSERT INTO "${table}" VALUES ${TEXTS.map((text, k) => `(${1000 + k}, ${quoted(text)})`).join(", ")}; COMMIT;`);
    await admin.query(`BEGIN; ${TEXTS.map((_, k) => `UPDATE "${table}" SET s = ${quoted(TEXTS[(k + 1) % TEXTS.length]!)} WHERE id = ${k};`).join(" ")} COMMIT;`);
    await applied();
    await settle(followers);
    await judge(PHASES[1], followers);
    startedOver = [...followers].filter(([, m]) => m.refetches > 0).map(([f]) => f.where);

    const fresh = new Map(FILTERS.map((f) => [f, mirror(f)]));
    await settle(fresh);
    await judge(PHASES[2], fresh);
  });

  after(async () => {
    await server?.stop().catch(() => {});
    if (admin) {
      await server?.dropReplicationObjects(admin).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  for (const f of FILTERS) {
    describe(`where ${f.where}`, () => {
      for (const phase of PHASES) {
        it(phase, f.gap?.includes(phase) ? knownGap(CASE_GAP) : {}, () => {
          const key = `${f.where} | ${phase}`;
          assert.ok(verdicts.has(key), "the filter was not run");
          assert.equal(verdicts.get(key), undefined);
        });
      }
    });
  }

  it("a filter is refused in every phase or in none", () => {
    const sometimes = [...refusals].filter(([, phases]) => phases.length !== PHASES.length).map(([where, phases]) => `${where}: refused only in ${phases.join(", ")}`);
    assert.deepEqual(sometimes, []);
  });

  it("the server is still running and made no client start over", () => {
    assert.ok(server.alive(), `the server ended: ${server.logs().slice(-400)}`);
    assert.deepEqual(startedOver, []);
  });
});
