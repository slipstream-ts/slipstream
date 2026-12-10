/**
 * lower(), upper() and ILIKE in shape filters follow the case rules of the database's
 * collation provider (issues #116 and #119): one character to one under libc and builtin
 * "C.UTF-8", full Unicode rules under ICU and builtin "PG_UNICODE_FAST", ASCII only under a "C"
 * ctype. ILIKE is LIKE on the lower() of both sides, as in Postgres.
 *
 * The live section compares every filter with Postgres for each collation the server has.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import {
  MULTI_CHAR_UPPER,
  caseLanguageOf,
  pgInitcap,
  caseRulesOf,
  pgLower,
  pgUpper,
} from "../src/where/case-mapping.ts";
import { compileWhereClause, matchSqlLike } from "../src/where/evaluator.ts";
import {
  PostgresSnapshotProvider,
  PostgresWireClient,
  collationFromCatalog,
  databaseCollationFromCatalog,
} from "../src/pg/wire.ts";
import type { PgCollationInfo, RelationInfo } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const coll = (caseRules: PgCollationInfo["caseRules"], caseLanguage?: string): PgCollationInfo => ({
  name: `${caseRules}${caseLanguage ? `-${caseLanguage}` : ""}`,
  byteOrder: caseRules === "ascii",
  asciiCase: caseRules === "ascii",
  caseRules,
  ...(caseLanguage ? { caseLanguage } : {}),
  deterministic: true,
});
const ASCII = coll("ascii");
const LIBC = coll("simple");
const LIBC_TR = coll("simple", "tr");
const ICU = coll("full");
const ICU_TR = coll("full", "tr");

function relation(textCollation: PgCollationInfo | undefined, dbDefault: PgCollationInfo | undefined, catalogVersion = 3): RelationInfo {
  return {
    oid: 4119,
    schema: "public",
    table: "items",
    replicaIdentity: "f",
    catalogVersion,
    ...(dbDefault ? { defaultCollation: dbDefault } : {}),
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
      { name: "s", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, ...(textCollation ? { collation: textCollation } : {}) },
      { name: "j", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false },
    ],
  };
}

const matches = (where: string, s: string, rel: RelationInfo, j: string | null = null) =>
  compileWhereClause(where).evaluate({ id: "1", s, j }, rel);

describe("case mapping rules", () => {
  it("knows every character whose full uppercase mapping is longer than one character", () => {
    // If a JavaScript engine update adds one, MULTI_CHAR_UPPER must list it too.
    const found: string[] = [];
    for (let cp = 0; cp <= 0x10ffff; cp++) {
      if (cp >= 0xd800 && cp <= 0xdfff) continue;
      const ch = String.fromCodePoint(cp);
      const upper = ch.toUpperCase();
      if ([...upper].length > 1) found.push(`U+${cp.toString(16)}`);
      assert.equal(MULTI_CHAR_UPPER.test(ch), [...upper].length > 1, `U+${cp.toString(16)}`);
    }
    assert.equal(found.length, 102);
  });

  it("maps one character to one under libc and with full rules under ICU", () => {
    const cases: [string, "upper" | "lower", Record<string, string>][] = [
      ["straße", "upper", { ascii: "STRAßE", simple: "STRAßE", full: "STRASSE" }],
      ["ﬁ", "upper", { ascii: "ﬁ", simple: "ﬁ", full: "FI" }],
      ["ŉ", "upper", { ascii: "ŉ", simple: "ŉ", full: "ʼN" }],
      ["ǰ", "upper", { ascii: "ǰ", simple: "ǰ", full: "J̌" }],
      ["ᾳ", "upper", { ascii: "ᾳ", simple: "ᾼ", full: "ΑΙ" }],
      ["école", "upper", { ascii: "éCOLE", simple: "ÉCOLE", full: "ÉCOLE" }],
      ["İstanbul", "lower", { ascii: "İstanbul", simple: "istanbul", full: "i̇stanbul" }],
      ["ΣΊΣΥΦΟΣ", "lower", { ascii: "ΣΊΣΥΦΟΣ", simple: "σίσυφοσ", full: "σίσυφος" }],
      ["Ǆ", "lower", { ascii: "Ǆ", simple: "ǆ", full: "ǆ" }],
      ["K", "lower", { ascii: "K", simple: "k", full: "k" }],
    ];
    for (const [text, fn, want] of cases) {
      for (const c of [ASCII, LIBC, ICU]) {
        const got = fn === "upper" ? pgUpper(text, c) : pgLower(text, c);
        assert.equal(got, want[c.caseRules!], `${fn}('${text}') under ${c.caseRules}`);
      }
    }
  });

  it("applies the Turkish and Azeri dotted and dotless i", () => {
    assert.equal(pgUpper("istanbul", LIBC_TR), "İSTANBUL");
    assert.equal(pgLower("ISTANBUL", LIBC_TR), "ıstanbul");
    assert.equal(pgUpper("istanbul", ICU_TR), "İSTANBUL");
    assert.equal(pgLower("ISTANBUL", ICU_TR), "ıstanbul");
    assert.equal(pgLower("İ", ICU_TR), "i");
    assert.equal(pgUpper("istanbul", LIBC), "ISTANBUL");
  });

  it("capitalizes words the way Postgres' initcap() does under libc and C, and declines ICU", () => {
    // Accented letters and digits continue a word; ² does not. Combining Latin letters do from
    // glibc 2.41 on (Unicode 16), which is what Node's tables give.
    assert.equal(pgInitcap("éa ça_va o'neil", LIBC), "Éa Ça_Va O'Neil");
    assert.equal(pgInitcap("x²y straße ǆ", LIBC), "X²Y Straße Ǆ");
    assert.equal(pgInitcap("a\u0363b", LIBC), "A\u0363b");
    assert.equal(pgInitcap("istanbul", LIBC_TR), "İstanbul");
    // Under a "C" ctype only ASCII letters and digits continue a word.
    assert.equal(pgInitcap("éa ça_va", ASCII), "éA çA_Va");
    assert.equal(pgInitcap("word", ICU), undefined);
  });

  it("reads the rules from the catalog", () => {
    const db = (fields: Record<string, string>) => databaseCollationFromCatalog(JSON.stringify(fields))!;
    assert.deepEqual(
      [
        db({ datlocprovider: "c", datcollate: "en_US.UTF-8", datctype: "en_US.UTF-8" }),
        db({ datlocprovider: "c", datcollate: "C", datctype: "C" }),
        db({ datlocprovider: "c", datcollate: "C.UTF-8", datctype: "C.UTF-8" }),
        db({ datlocprovider: "c", datcollate: "tr_TR.UTF-8", datctype: "tr_TR.UTF-8" }),
        db({ datlocprovider: "i", datcollate: "en_US.UTF-8", datctype: "en_US.UTF-8", daticulocale: "en-US" }),
        db({ datlocprovider: "i", datcollate: "C", datctype: "C", datlocale: "az-Latn-AZ" }),
        db({ datlocprovider: "b", datcollate: "C", datctype: "C", datlocale: "C" }),
        db({ datlocprovider: "b", datcollate: "C.UTF-8", datctype: "C.UTF-8", datlocale: "C.UTF-8" }),
        db({ datlocprovider: "b", datcollate: "C.UTF-8", datctype: "C.UTF-8", datlocale: "PG_UNICODE_FAST" }),
      ].map((c) => [c.caseRules, c.caseLanguage]),
      [
        ["simple", undefined],
        ["ascii", undefined],
        ["simple", undefined],
        ["simple", "tr"],
        ["full", undefined],
        ["full", "az"],
        ["ascii", undefined],
        ["simple", undefined],
        ["full", undefined],
      ]
    );
    const icuTr = collationFromCatalog(
      JSON.stringify({ collname: "tr-TR-x-icu", collprovider: "i", colliculocale: "tr-TR", collisdeterministic: true }),
      undefined
    )!;
    assert.deepEqual([icuTr.caseRules, icuTr.caseLanguage], ["full", "tr"]);
    assert.equal(collationFromCatalog(JSON.stringify({ collname: "C", collprovider: "c" }), undefined)!.caseRules, "ascii");
    // glibc has no Lithuanian case rules; ICU does.
    assert.equal(caseLanguageOf("lt_LT.UTF-8", "libc"), undefined);
    assert.equal(caseLanguageOf("lt-LT", "icu"), "lt");
    // Stored before the rules were recorded: read as libc, or ASCII under a "C" ctype.
    assert.equal(caseRulesOf({ name: "x", byteOrder: false, asciiCase: false, deterministic: true }), "simple");
    assert.equal(caseRulesOf({ name: "C", byteOrder: true, asciiCase: true, deterministic: true }), "ascii");
  });
});

describe("shape filters with lower(), upper() and ILIKE", () => {
  it("select what Postgres selects under libc (#119)", () => {
    const rel = relation(LIBC, LIBC);
    assert.equal(matches("upper(s) = 'STRASSE'", "straße", rel), false);
    assert.equal(matches("upper(s) = 'STRAßE'", "straße", rel), true);
    assert.equal(matches("upper(s) = 'FI'", "ﬁ", rel), false);
    assert.equal(matches("lower(s) = 'istanbul'", "İstanbul", rel), true);
    assert.equal(matches("lower(s) = 'σίσυφοσ'", "ΣΊΣΥΦΟΣ", rel), true);
    assert.equal(matches("lower(s) = 'σίσυφος'", "ΣΊΣΥΦΟΣ", rel), false);
    assert.equal(matches("s ILIKE 'istanbul'", "İstanbul", rel), true);
    assert.equal(matches("s ILIKE 'İSTANBUL'", "istanbul", rel), true);
    assert.equal(matches("s ILIKE 'σίσυφος'", "ΣΊΣΥΦΟΣ", rel), false);
    assert.equal(matches("upper(s) = lower(s)", "ß", rel), true);
    // ILIKE lowers both sides, it does not uppercase them: ı and I, ς and σ stay apart.
    assert.equal(matches("s ILIKE 'istanbul'", "ıstanbul", rel), false);
    assert.equal(matches("s ILIKE 'ς'", "σ", rel), false);
    assert.equal(matches("s ILIKE 'k'", "K", rel), true);
    assert.equal(matches("s ILIKE 'ſ'", "s", rel), false);
  });

  it("select what Postgres selects under ICU", () => {
    const rel = relation(ICU, ICU);
    assert.equal(matches("upper(s) = 'STRASSE'", "straße", rel), true);
    assert.equal(matches("lower(s) = 'istanbul'", "İstanbul", rel), false);
    assert.equal(matches("s ILIKE 'σίσυφος'", "ΣΊΣΥΦΟΣ", rel), true);
    // lower('İ') is two characters, so '_' does not cover it.
    assert.equal(matches("s ILIKE '_stanbul'", "İstanbul", rel), false);
    assert.equal(matches("s ILIKE '__stanbul'", "İstanbul", rel), true);
    assert.equal(matches("ILIKE(s, '__stanbul')", "İstanbul", rel), true);
  });

  it("use the database default for a cast to text or a literal (#116)", () => {
    // The fuzz case: upper('"é"') is '"é"' under a "C" ctype, so it lies BETWEEN '"é"' and '2...'.
    const rel = relation(ASCII, ASCII);
    assert.equal(matches(`upper(j::text) BETWEEN j::text AND '23:59'`, "", rel, '"é"'), true);
    assert.equal(matches(`upper('é') = s`, "é", rel), true);
    assert.equal(matches(`j::text ILIKE '"É"'`, "", rel, '"é"'), false);
    const icuDb = relation(ASCII, ICU);
    assert.equal(matches(`upper(j::text) = '"STRASSE"'`, "", icuDb, '"straße"'), true);
    assert.equal(matches(`upper(s) = 'STRASSE'`, "straße", icuDb), false);
  });

  it("keep the exported LIKE matcher's ILIKE on libc rules by default", () => {
    assert.equal(matchSqlLike("İstanbul", "istanbul", true), true);
    assert.equal(matchSqlLike("İstanbul", "istanbul", true, ICU), false);
    assert.equal(matchSqlLike("Hello", "hello", false), false);
  });

  it("drop a restored shape whose case rules were not recorded", () => {
    const legacy: PgCollationInfo = { name: "en_US.UTF-8", byteOrder: false, asciiCase: false, deterministic: true };
    const restored = (where: string, rel: RelationInfo) =>
      compileWhereClause(where).typeProblems(rel, { restored: true });
    for (const where of ["upper(s) = 'A'", "s ILIKE 'a'", "ILIKE(s, 'a')", "id = 1 OR lower(j::text) = 'a'"]) {
      assert.equal(restored(where, relation(legacy, legacy, 2)).length, 1, where);
      assert.match(restored(where, relation(legacy, legacy, 2))[0]!, /before the collation.s case rules were recorded/);
      // Recorded rules, a "C" ctype, or a new shape: nothing to drop.
      assert.deepEqual(restored(where, relation(LIBC, LIBC, 3)), [], where);
      assert.deepEqual(compileWhereClause(where).typeProblems(relation(legacy, legacy, 2)), [], where);
    }
    const c: PgCollationInfo = { name: "C", byteOrder: true, asciiCase: true, deterministic: true };
    assert.deepEqual(restored("upper(s) = 'A'", relation(c, c, 2)), []);
    assert.deepEqual(restored("s LIKE 'a' AND s = 'b'", relation(legacy, legacy, 2)), []);
  });

  it("refuse row comparisons by BETWEEN under a linguistic collation", () => {
    const rel = relation(ICU, ICU);
    const problems = compileWhereClause("(s, id) BETWEEN ('a', 1) AND ('b', 2)").collationProblems(rel);
    assert.equal(problems.length, 1);
    assert.match(problems[0]!, /BETWEEN on text uses collation/);
    assert.deepEqual(compileWhereClause("(s, id) BETWEEN ('a', 1) AND ('b', 2)").collationProblems(relation(ASCII, ASCII)), []);
  });
});

const pgOk = await probeLivePostgres();

describe("case mapping against live Postgres", { skip: !pgOk }, () => {
  const table = `case_map_${Date.now().toString(36)}`;
  let admin: PostgresWireClient;
  let provider: PostgresSnapshotProvider;
  /** Column name -> collation, for each collation this server has. */
  const columns = new Map<string, string>();

  const TEXTS = [
    "straße", "STRASSE", "İstanbul", "istanbul", "ISTANBUL", "ıstanbul", "ﬁ", "FI", "école", "ÉCOLE", "ΣΊΣΥΦΟΣ",
    "σίσυφος", "σίσυφοσ", "ǅ", "ǆ", "ŉ", "ǰ", "ß", "ᾳ", "ᾼ", "K", "k", "ſ", "s", "😀 emoji", "a_b", "日本語",
  ];
  const FILTERS = [
    "upper(%c) = 'STRASSE'", "upper(%c) = 'STRAßE'", "upper(%c) = 'FI'", "upper(%c) = 'ŉ'", "upper(%c) = 'ᾼ'",
    "lower(%c) = 'istanbul'", "lower(%c) = 'i̇stanbul'", "lower(%c) = 'ıstanbul'", "lower(%c) = 'σίσυφος'",
    "lower(%c) = 'σίσυφοσ'", "%c ILIKE 'istanbul'", "%c ILIKE 'İSTANBUL'", "%c ILIKE '_stanbul'",
    "%c ILIKE '__stanbul'", "%c ILIKE 'σίσυφος'", "%c ILIKE 'k'", "%c ILIKE 's'", "%c ILIKE 'ǅ'",
    "upper(%c) = lower(%c)", "lower(upper(%c)) = %c", "upper(%c || '') = 'STRASSE'", "%c ILIKE 'ß'",
  ];

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    const [res] = await admin.query(
      `SELECT collname FROM pg_collation WHERE collname IN ('C', 'C.utf8', 'C.UTF-8', 'en_US.utf8', 'en_US', 'tr_TR.utf8', 'en-US-x-icu', 'tr-TR-x-icu', 'lt-LT-x-icu', 'und-x-icu', 'pg_c_utf8', 'pg_unicode_fast') AND collencoding IN (-1, 6)`
    );
    res!.rows.forEach((r, i) => columns.set(`s${i}`, r.collname!));
    const defs = [...columns].map(([col, name]) => `${col} text COLLATE "${name}"`);
    await admin.query(`CREATE TABLE ${table} (id int PRIMARY KEY${defs.map((d) => `, ${d}`).join("")})`);
    const cols = [...columns.keys()];
    await admin.query(
      `INSERT INTO ${table} VALUES ${TEXTS.map((t, i) => `(${i}${cols.map(() => `, '${t}'`).join("")})`).join(", ")}`
    );
    provider = new PostgresSnapshotProvider(LIVE_PG_URL);
  });

  after(async () => {
    await provider?.close().catch(() => {});
    await admin?.query(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  it("selects the rows Postgres selects under every collation the server has", async () => {
    assert.ok(columns.has("s0"), "the server has at least the C collation");
    const rel = (await provider.getRelationInfo("public", table))!;
    const rows = TEXTS.map((t, i) => Object.fromEntries([["id", String(i)], ...[...columns.keys()].map((c) => [c, t])]));
    const mismatches: string[] = [];
    for (const [col, name] of columns) {
      for (const template of FILTERS) {
        const where = template.replaceAll("%c", col);
        const [res] = await admin.query(`SELECT id FROM ${table} WHERE ${where} ORDER BY id`);
        const want = res!.rows.map((r) => TEXTS[Number(r.id)]);
        const filter = compileWhereClause(where);
        const got = rows.filter((row) => filter.evaluate(row, rel)).map((row) => TEXTS[Number(row.id)]);
        if (JSON.stringify(got) !== JSON.stringify(want)) {
          mismatches.push(`${where} (${name}): Postgres ${JSON.stringify(want)}, evaluator ${JSON.stringify(got)}`);
        }
      }
    }
    assert.deepEqual(mismatches, []);
  });
});
