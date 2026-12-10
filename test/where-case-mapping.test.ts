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
import { caseUpgradeCheck, charClassRegex, divergentChars } from "../src/where/case-upgrade.ts";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { ShapeLogStore } from "../src/storage/interface.ts";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  PostgresSnapshotProvider,
  PostgresWireClient,
  collationFromCatalog,
  databaseCollationFromCatalog,
} from "../src/pg/wire.ts";
import type { PgCollationInfo, RelationInfo, RowData, SnapshotProvider } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

// Probed before the CPU-heavy tests below run, which would hold up its connection check.
const pgOk = await probeLivePostgres();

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

  it("capitalizes words the way the builtin provider does (Postgres 17 formatting.c)", () => {
    const BUILTIN: PgCollationInfo = { ...LIBC, name: "C.UTF-8", builtinProvider: true };
    // Only ASCII digits continue a word: '١' (Arabic-Indic one) ends it, so 'a' starts one.
    assert.equal(pgInitcap("x١a", BUILTIN), "X١A");
    assert.equal(pgInitcap("x١a", LIBC), "X١a");
    assert.equal(pgInitcap("x1a éa ça_va", BUILTIN), "X1a Éa Ça_Va");
    // A word starts with an uppercase letter (not titlecase): 'ǆ' becomes 'Ǆ'.
    assert.equal(pgInitcap("ǆa x²y", BUILTIN), "Ǆa X²Y");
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
    // Text without a collation of its own was mapped by JavaScript's full rules even in a "C"
    // database; it now follows the database's ASCII rules.
    assert.equal(restored(`upper(j::text) = '"É"'`, relation(c, c, 2)).length, 1);
    assert.deepEqual(restored("s LIKE 'a' AND s = 'b'", relation(legacy, legacy, 2)), []);
    // The old evaluator let a condition's collation reach the text around it: with c under the
    // database's (unrecorded) rules and s under "C", concat(c = 'x', s) was mapped by c's rules,
    // though s's ASCII rules now apply. The shape must go to the startup check.
    const reversed: RelationInfo = {
      ...relation(c, legacy, 2),
      columns: [...relation(c, legacy, 2).columns, { name: "c", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, collation: legacy }],
    };
    assert.equal(restored(`upper(concat(c = 'x', s)) = 'TSTRASSE'`, reversed).length, 1);
    assert.equal(restored(`concat(c = 'x', s) ILIKE 'tstrasse'`, reversed).length, 1);
    assert.deepEqual(restored(`upper(s) = 'A'`, reversed), []);
  });

  it("refuse row comparisons by BETWEEN under a linguistic collation", () => {
    const rel = relation(ICU, ICU);
    const problems = compileWhereClause("(s, id) BETWEEN ('a', 1) AND ('b', 2)").collationProblems(rel);
    assert.equal(problems.length, 1);
    assert.match(problems[0]!, /BETWEEN on text uses collation/);
    assert.deepEqual(compileWhereClause("(s, id) BETWEEN ('a', 1) AND ('b', 2)").collationProblems(relation(ASCII, ASCII)), []);
  });
});

describe("shapes stored before the case rules were recorded", () => {
  const legacy: PgCollationInfo = { name: "en_US.UTF-8", byteOrder: false, asciiCase: false, deterministic: true };
  const legacyRel = relation(legacy, legacy, 2);

  /** How the evaluator folded a character for ILIKE before catalog version 3. */
  const legacyFold = (ch: string) => {
    if (ch.length !== 1) return ch;
    const up = ch.toUpperCase();
    if (up.length !== 1 || (ch.charCodeAt(0) >= 128 && up.charCodeAt(0) < 128)) return ch;
    return up;
  };
  const TRICKY = [..."aAkKsSiIzZéÉßẞİıΣσςſKÅÅΩωǅǄǆﬀŉΐ\u0345ΙΘϑ"].concat(["𐐀", "𐐨"]);
  const strings: string[] = [];
  for (const a of TRICKY) {
    strings.push(a);
    for (const b of TRICKY) strings.push(a + b);
  }
  const clean = (s: string, d: ReadonlySet<string>) => ![...s].some((c) => d.has(c));

  it("lists the characters on which the old and new rules can differ", () => {
    assert.deepEqual([...divergentChars("lower", LIBC)!].sort(), ["Σ", "İ"].sort());
    assert.equal(divergentChars("lower", ICU)!.size, 0);
    assert.equal(divergentChars("upper", ICU)!.size, 0);
    assert.ok(divergentChars("upper", LIBC)!.has("ß"));
    assert.ok(divergentChars("ilike", LIBC)!.has("\u212a"), "Kelvin sign");
    for (const op of ["lower", "upper", "ilike"] as const) {
      for (const c of [LIBC, ICU, ASCII]) {
        assert.ok(![...divergentChars(op, c)!].some((ch) => ch.charCodeAt(0) < 128), `${op} ${c.name}: no ASCII`);
      }
      assert.equal(divergentChars(op, LIBC_TR), null, "language rules are not worked out");
      assert.equal(divergentChars(op, legacy), null, "rules not recorded");
    }
  });

  it("gives the same results as before on text without those characters", () => {
    for (const c of [LIBC, ICU]) {
      const dl = divergentChars("lower", c)!;
      const du = divergentChars("upper", c)!;
      const di = divergentChars("ilike", c)!;
      for (const s of strings) {
        if (clean(s, dl)) assert.equal(pgLower(s, c), s.toLowerCase(), `lower ${c.name} ${s}`);
        if (clean(s, du)) assert.equal(pgUpper(s, c), s.toUpperCase(), `upper ${c.name} ${s}`);
      }
      // ILIKE without wildcards is equality of the folded texts.
      const before = (a: string, b: string) => [...a].map(legacyFold).join() === [...b].map(legacyFold).join();
      const now = (a: string, b: string) => pgLower(a, c) === pgLower(b, c);
      for (const a of strings) {
        if (!clean(a, di)) continue;
        for (const b of strings) {
          if (clean(b, di)) assert.equal(now(a, b), before(a, b), `ILIKE ${c.name} ${a} ${b}`);
        }
      }
    }
  });

  it("says which columns to check, or that a clause can't be kept", () => {
    const check = (where: string, rel: RelationInfo, params?: Record<string, string>) =>
      caseUpgradeCheck(compileWhereClause(where, params).ast, rel, (i) => params?.[String(i)] ?? null);
    const libc = relation(LIBC, LIBC);
    const lower = check("lower(s) = 'abc' AND id > 1", libc);
    assert.equal(lower.kind, "check");
    assert.deepEqual(lower.kind === "check" && [...lower.columns], ["s"]);
    assert.deepEqual(check("lower(s) = $1", relation(ICU, ICU), { "1": "abc" }), { kind: "same" });
    assert.equal(check("upper(j::text) = 'A'", libc).kind, "check");
    assert.equal(check("s ILIKE $1", libc, { "1": "\u212a%" }).kind, "differs");
    assert.equal(check("lower(s) = lower('ΣΑΣ')", libc).kind, "differs");
    assert.equal(check("lower(s) = 'abc'", relation(LIBC_TR, LIBC_TR)).kind, "differs");
    assert.deepEqual(check("s LIKE 'a%'", libc), { kind: "same" });
    // upper('οσ') is 'ΟΣ', whose lower() changed: the column alone can't show it.
    assert.equal(check("lower(upper(s)) = 'ος'", libc).kind, "differs");
    assert.equal(check("upper(s) ILIKE 'x'", libc).kind, "differs");
    assert.equal(check("upper(s) = 'X' AND lower(s) = 'x'", libc).kind, "check");
    assert.equal(charClassRegex(new Set(["İ", "]", "-"])), "[\\-\\]İ]");
    // A cast to text in a "C" database: the old evaluator gave it JavaScript's rules, the new
    // one ASCII rules, so any row holding a non-ASCII letter may have changed.
    const cStored: PgCollationInfo = { name: "C", byteOrder: true, asciiCase: true, deterministic: true };
    const castCheck = caseUpgradeCheck(
      compileWhereClause(`upper(j::text) = '"É"'`).ast,
      relation(ASCII, ASCII),
      () => null,
      relation(cStored, cStored, 2)
    );
    assert.equal(castCheck.kind, "check");
    // The old evaluator let a condition's collation reach the text around it: in an ICU database
    // concat(c = 'x', s) mapped case by c's ASCII rules, now by s's ICU rules.
    const mixed: RelationInfo = {
      ...relation(ICU, ICU),
      columns: [...relation(ICU, ICU).columns, { name: "c", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, collation: cStored }],
    };
    const mixedStored: RelationInfo = { ...mixed, catalogVersion: 2 };
    const condCheck = caseUpgradeCheck(
      compileWhereClause(`upper(concat(c = 'x', s)) = 'TSTRASSE'`).ast,
      mixed,
      () => null,
      mixedStored
    );
    assert.equal(condCheck.kind, "check");
    assert.ok(condCheck.kind === "check" && condCheck.chars.has("ß") && condCheck.columns.has("s"));
    assert.ok(castCheck.kind === "check" && castCheck.chars.has("é") && castCheck.columns.has("j"));
    assert.deepEqual(
      caseUpgradeCheck(compileWhereClause("upper(s) = 'A'").ast, relation(ASCII, ASCII), () => null, relation(cStored, cStored, 2)),
      { kind: "same" }
    );
  });

  const snapshotOf = (rel: RelationInfo, rows: RowData[] = []): SnapshotProvider => ({
    async queryTableSnapshot() {
      return { relation: rel, lsn: 10n, rows };
    },
  });

  async function storedShape(where: string, store: ShapeLogStore = new MemoryShapeLogStore(), rel: RelationInfo = legacyRel) {
    const manager = new ShapeManager({ store, snapshotProvider: snapshotOf(rel, [{ id: "1", s: "abc", j: null }]) });
    const shape = await manager.getOrCreateShape({ schema: "public", table: "items", where, replica: "default" });
    return { store, handle: shape.handle };
  }

  function restart(store: ShapeLogStore, fresh: RelationInfo, rowsWithChars: RowData[], probeFailures: Error[] = []) {
    const queries: Array<{ where?: string; params?: unknown[] }> = [];
    const errors: string[] = [];
    const manager = new ShapeManager({
      store,
      deferPublicationRestore: true,
      onShapeError: (_h, err) => errors.push(err.message),
      snapshotProvider: {
        async queryTableSnapshot() {
          throw new Error("a kept shape is not snapshotted again");
        },
        async getRelationInfo() {
          return fresh;
        },
        async queryRows(_schema, _table, where, params) {
          queries.push({ where, params });
          const failure = probeFailures.shift();
          if (failure) throw failure;
          return { relation: fresh, lsn: 10n, pgSnapshot: { xmin: 1n, xmax: 1n, xipList: [] }, rows: rowsWithChars };
        },
      },
    });
    return { manager, queries, errors };
  }

  it("keeps the handle when no row holds a character whose rules changed", async () => {
    const { store, handle } = await storedShape("lower(s) = 'abc'");
    const { manager, queries, errors } = restart(store, relation(LIBC, LIBC, 3), []);
    await manager.restorePublication();
    const shape = manager.getShapeByHandle(handle);
    assert.ok(shape && !shape.isInvalidated, "kept under its handle");
    assert.deepEqual(errors, []);
    assert.equal(queries.length, 1);
    assert.equal(queries[0]!.where, `("s"::text ~ $1) LIMIT 1`);
    assert.deepEqual(queries[0]!.params, [charClassRegex(new Set(["İ", "Σ"]))]);
    assert.equal(shape.currentRelation.catalogVersion, 3);
    assert.equal(store.getShapeMeta(handle)!.relation!.catalogVersion, 3, "the fresh metadata is stored");
    manager.applyTransaction({
      xid: 20,
      lsn: 20n,
      commitTimestampUs: 20n,
      changes: [
        { kind: "insert", relation: shape.currentRelation, newRow: { id: "2", s: "ABC", j: null } },
        // libc: lower('İBC') is 'ibc'.
        { kind: "insert", relation: shape.currentRelation, newRow: { id: "3", s: "\u0130BC", j: null } },
      ],
    });
    assert.deepEqual(shape.readAfter("-1", 10)!.entries.map((e) => e.value.id), ["1", "2"]);

    // The next restart has nothing left to check.
    const again = restart(store, relation(LIBC, LIBC, 3), []);
    await again.manager.restorePublication();
    assert.equal(again.queries.length, 0);
    assert.ok(again.manager.getShapeByHandle(handle) && !again.manager.getShapeByHandle(handle)!.isInvalidated);
  });

  it("leaves the check to startup's retry when Postgres can't be reached, and drops on a refused query", async () => {
    const { store, handle } = await storedShape("lower(s) = 'abc'");
    const reset = Object.assign(new Error("read ECONNRESET"), { code: "ECONNRESET" });
    const { manager, queries, errors } = restart(store, relation(LIBC, LIBC, 3), [], [reset]);
    await assert.rejects(manager.restorePublication(), /ECONNRESET/);
    assert.ok(!manager.getShapeByHandle(handle)!.isInvalidated, "nothing dropped yet");
    assert.ok(store.getShapeMeta(handle), "its log is kept");
    await manager.restorePublication();
    assert.equal(queries.length, 2, "checked again on the retry");
    assert.ok(!manager.getShapeByHandle(handle)!.isInvalidated);
    assert.deepEqual(errors, []);

    const other = await storedShape("upper(s) = 'ABC'");
    const refused = new Error("Postgres query error (42501): permission denied for table items");
    const again = restart(other.store, relation(LIBC, LIBC, 3), [], [refused]);
    await again.manager.restorePublication();
    assert.ok(again.manager.getShapeByHandle(other.handle)?.isInvalidated);
    assert.match(again.errors[0]!, /checking its rows failed: .*permission denied/);
  });

  it("keeps the handle without asking Postgres when the rules are the same", async () => {
    const { store, handle } = await storedShape("upper(s) = 'ABC' OR s ILIKE 'x%'");
    const icu = relation(ICU, ICU, 3);
    const { manager, queries } = restart(store, icu, []);
    await manager.restorePublication();
    // upper() is the same under ICU; ILIKE is not (the Kelvin sign), so Postgres is asked.
    assert.equal(queries.length, 1);
    assert.ok(manager.getShapeByHandle(handle) && !manager.getShapeByHandle(handle)!.isInvalidated);

    const second = await storedShape("upper(s) = 'ABC'");
    const r = restart(second.store, icu, []);
    await r.manager.restorePublication();
    assert.equal(r.queries.length, 0);
    assert.ok(r.manager.getShapeByHandle(second.handle) && !r.manager.getShapeByHandle(second.handle)!.isInvalidated);
  });

  it("removes a kept row whose text changed while the server was down", async () => {
    // Before: upper('straße') was 'STRASSE', so the row is in the stored shape. It became 'xyz'
    // while the server was down, so Postgres has no such character left and the shape is kept.
    const store = new MemoryShapeLogStore();
    const manager1 = new ShapeManager({
      store,
      snapshotProvider: snapshotOf(relation(ICU, ICU, 3), [{ id: "9", s: "straße", j: null }]),
    });
    const stored = await manager1.getOrCreateShape({
      schema: "public",
      table: "items",
      where: "upper(s) = 'STRASSE'",
      replica: "default",
    });
    // Stored as an older version did: metadata without the case rules.
    store.setShapeRelation(stored.handle, legacyRel);
    const { manager } = restart(store, relation(LIBC, LIBC, 3), []);
    await manager.restorePublication();
    const shape = manager.getShapeByHandle(stored.handle)!;
    assert.ok(!shape.isInvalidated);
    // Replaying the change: the row is a member, so it leaves the shape.
    manager.applyTransaction({
      xid: 30,
      lsn: 30n,
      commitTimestampUs: 30n,
      changes: [
        {
          kind: "update",
          relation: shape.currentRelation,
          oldRow: null,
          keyRow: { id: "9" },
          newRow: { id: "9", s: "xyz", j: null },
          unchangedToastColumns: new Set(),
        },
      ],
    });
    const ops = shape.readAfter("-1", 10)!.entries.map((e) => `${e.headers.operation}:${e.key}`);
    assert.deepEqual(ops.slice(-1), [`delete:"public"."items"/"9"`]);
  });

  it("checks a cast to text in a \"C\" database, which used JavaScript's rules before", async () => {
    const cLegacy: PgCollationInfo = { name: "C", byteOrder: true, asciiCase: true, deterministic: true };
    const where = `upper(j::text) = '"ABC"'`;
    const kept = await storedShape(where, undefined, relation(cLegacy, cLegacy, 2));
    const first = restart(kept.store, relation(ASCII, ASCII, 3), []);
    await first.manager.restorePublication();
    assert.equal(first.queries.length, 1);
    assert.match(first.queries[0]!.where!, /^\("j"::text ~ \$1\) LIMIT 1$/);
    assert.ok(!first.manager.getShapeByHandle(kept.handle)!.isInvalidated, "kept under its handle");

    const dropped = await storedShape(where, undefined, relation(cLegacy, cLegacy, 2));
    const second = restart(dropped.store, relation(ASCII, ASCII, 3), [{ id: "9", s: null, j: '"é"' }]);
    await second.manager.restorePublication();
    assert.ok(second.manager.getShapeByHandle(dropped.handle)?.isInvalidated, "clients get 409 must-refetch");
  });

  it("drops the shape when a row holds such a character", async () => {
    const { store, handle } = await storedShape("upper(s) = 'STRASSE'");
    const { manager, errors } = restart(store, relation(LIBC, LIBC, 3), [{ id: "9", s: "straße", j: null }]);
    await manager.restorePublication();
    assert.ok(manager.getShapeByHandle(handle)?.isInvalidated, "clients get 409 must-refetch");
    assert.equal(store.getShapeMeta(handle), null);
    assert.equal(errors.length, 1);
    assert.match(errors[0]!, /Dropping persisted shape .*a row holds text/);
  });

  it("stores the fresh metadata in SQLite for the next start", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "case-upgrade-"));
    try {
      const file = path.join(dir, "shapes.db");
      const store1 = new SqliteShapeLogStore(file);
      const { handle } = await storedShape("lower(s) = 'abc'", store1);
      const { manager } = restart(store1, relation(LIBC, LIBC, 3), []);
      await manager.restorePublication();
      store1.close();
      const store2 = new SqliteShapeLogStore(file);
      assert.equal(store2.getShapeMeta(handle)!.relation!.catalogVersion, 3);
      const again = restart(store2, relation(LIBC, LIBC, 3), []);
      await again.manager.restorePublication();
      assert.equal(again.queries.length, 0);
      assert.ok(again.manager.getShapeByHandle(handle) && !again.manager.getShapeByHandle(handle)!.isInvalidated);
      store2.close();
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("drops the shape when the table's columns changed while the server was down", async () => {
    const { store, handle } = await storedShape("lower(s) = 'abc'");
    const fresh = relation(LIBC, LIBC, 3);
    fresh.columns.push({ name: "extra", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, collation: LIBC });
    const { manager, queries, errors } = restart(store, fresh, []);
    await manager.restorePublication();
    assert.ok(manager.getShapeByHandle(handle)?.isInvalidated);
    assert.equal(queries.length, 0);
    assert.match(errors[0]!, /columns changed/);
  });

  it("drops the shape at once outside coordinated startup", async () => {
    const { store, handle } = await storedShape("lower(s) = 'abc'");
    const errors: string[] = [];
    const manager = new ShapeManager({
      store,
      snapshotProvider: snapshotOf(relation(LIBC, LIBC, 3)),
      onShapeError: (_h, err) => errors.push(err.message),
    });
    assert.equal(manager.getShapeByHandle(handle), undefined);
    assert.match(errors[0]!, /before the collation's case rules were recorded/);
  });
});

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
  // With a column of the database's default collation, the other column's collation decides.
  const MIXED = [
    "upper(d || %c) = 'STRASSESTRASSE'", "upper(%c || d) = 'STRASSESTRASSE'", "lower(d || %c) = 'istanbulistanbul'",
    "d || %c ILIKE 'İSTANBUL%'", "upper(COALESCE(d, %c)) = 'FI'", "upper(%c) = upper(d)",
  ];

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    const [res] = await admin.query(
      `SELECT collname FROM pg_collation WHERE collname IN ('C', 'C.utf8', 'C.UTF-8', 'en_US.utf8', 'en_US', 'tr_TR.utf8', 'en-US-x-icu', 'tr-TR-x-icu', 'lt-LT-x-icu', 'und-x-icu', 'pg_c_utf8', 'pg_unicode_fast') AND collencoding IN (-1, 6)`
    );
    res!.rows.forEach((r, i) => columns.set(`s${i}`, r.collname!));
    const defs = [...columns].map(([col, name]) => `${col} text COLLATE "${name}"`);
    // `d` has the database's default collation.
    await admin.query(`CREATE TABLE ${table} (id int PRIMARY KEY, d text${defs.map((d) => `, ${d}`).join("")})`);
    const cols = ["d", ...columns.keys()];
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
    const rows = TEXTS.map((t, i) => Object.fromEntries([["id", String(i)], ["d", t], ...[...columns.keys()].map((c) => [c, t])]));
    const mismatches: string[] = [];
    for (const [col, name] of columns) {
      for (const template of [...FILTERS, ...MIXED]) {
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

  it("finds the rows that hold a character whose rules changed, as the restart check asks", async () => {
    const rel = (await provider.getRelationInfo("public", table))!;
    const mismatches: string[] = [];
    let checked = 0;
    for (const [col, name] of columns) {
      for (const where of [`lower(${col}) = 'x'`, `upper(${col}) = 'X'`, `${col} ILIKE 'x'`]) {
        const check = caseUpgradeCheck(compileWhereClause(where).ast, rel, () => null);
        if (check.kind !== "check") continue;
        checked++;
        const { rows } = await provider.queryRows("public", table, `(${col}::text ~ $1)`, [charClassRegex(check.chars)]);
        const got = rows.map((r) => TEXTS[Number(r.id)]).sort();
        const want = TEXTS.filter((t) => [...t].some((c) => check.chars.has(c))).sort();
        if (JSON.stringify(got) !== JSON.stringify(want)) {
          mismatches.push(`${where} (${name}): Postgres ${JSON.stringify(got)}, expected ${JSON.stringify(want)}`);
        }
      }
    }
    assert.ok(checked > 0);
    assert.deepEqual(mismatches, []);
  });
});
