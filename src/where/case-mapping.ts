/**
 * lower() and upper() the way Postgres applies them under each collation provider.
 *
 * - "ascii": a "C" / "POSIX" ctype, and the builtin "C" locale. Only A-Z and a-z change.
 * - "simple": libc locales (en_US.UTF-8, C.UTF-8, ...) and the builtin "C.UTF-8" locale.
 *   One character maps to one character (towupper/towlower, or Unicode's simple mappings):
 *   upper('ß') is 'ß', upper('ﬁ') is 'ﬁ', lower('İ') is 'i', and a final 'Σ' lowers to 'σ'.
 * - "full": ICU locales and the builtin "PG_UNICODE_FAST" locale (Postgres 18). Unicode's full
 *   mappings, which can change the length of the text: upper('ß') is 'SS', lower('İ') is
 *   'i̇', and a final 'Σ' lowers to 'ς'. ICU also applies the rules of the locale's
 *   language (Turkish and Azeri dotted and dotless i, Lithuanian dots), builtin does not.
 *
 * A libc Turkish or Azeri locale maps i to İ and I to ı, one to one.
 *
 * ILIKE is LIKE on the lower() of both sides, under the same rules (Postgres' like.c does exactly
 * that for every multibyte database encoding).
 *
 * The tables are JavaScript's (V8's ICU), so characters newer than the database's own Unicode
 * tables may still map differently. That only concerns letters added to Unicode recently.
 */

import type { PgCollationInfo } from "../types.ts";
import { asciiLower, asciiUpper } from "./numeric.ts";

export type CaseRules = "ascii" | "simple" | "full";

/** Languages whose case rules differ from the default ones (in libc, only tr and az). */
const LOCALE_CASE_LANGUAGES = new Set(["tr", "az", "lt"]);

/**
 * The language of a locale name whose case rules differ from the default ones, if any:
 * "tr_TR.UTF-8", "tr-TR", "tr" and "az-Latn-AZ" all give their language.
 */
export function caseLanguageOf(locale: string | undefined, provider: "libc" | "icu"): string | undefined {
  if (!locale) return undefined;
  const lang = locale.split(/[-_.@]/, 1)[0]!.toLowerCase();
  if (!LOCALE_CASE_LANGUAGES.has(lang)) return undefined;
  // glibc has no Lithuanian case rules (only ICU applies its combining dot rules).
  if (provider === "libc" && lang === "lt") return undefined;
  return lang;
}

/**
 * Which rules apply. Collation info recorded before the rules were (catalog version 2 and
 * earlier) has only `asciiCase`; it is read as libc, the default provider of nearly every
 * database. Restored shapes whose case mapping depends on it are checked against fresh metadata
 * instead, see case-upgrade.ts.
 */
export function caseRulesOf(collation: PgCollationInfo | undefined): CaseRules {
  if (!collation) return "simple";
  if (collation.caseRules) return collation.caseRules;
  return collation.asciiCase ? "ascii" : "simple";
}

export function pgLower(s: string, collation: PgCollationInfo | undefined): string {
  switch (caseRulesOf(collation)) {
    case "ascii":
      return asciiLower(s);
    case "full": {
      const lang = collation?.caseLanguage;
      return lang ? s.toLocaleLowerCase(lang) : s.toLowerCase();
    }
    case "simple":
      return simpleLower(s, collation?.caseLanguage);
  }
}

export function pgUpper(s: string, collation: PgCollationInfo | undefined): string {
  switch (caseRulesOf(collation)) {
    case "ascii":
      return asciiUpper(s);
    case "full": {
      const lang = collation?.caseLanguage;
      return lang ? s.toLocaleUpperCase(lang) : s.toUpperCase();
    }
    case "simple":
      return simpleUpper(s, collation?.caseLanguage);
  }
}

// ---------------------------------------------------------------------------------------------
// Simple (one-to-one) mappings

/**
 * Characters whose full uppercase mapping is more than one character (SpecialCasing.txt's
 * unconditional entries). Everything else uppercases to the same character under both rules.
 * A test checks this list against the running JavaScript engine.
 */
export const MULTI_CHAR_UPPER =
  /[ßŉǰΐΰևẖ-ẚὐὒὔὖᾀ-ᾯᾲ-ᾴᾶᾷᾼῂ-ῄῆῇῌῒΐῖῗῢ-ῤῦῧῲ-ῴῶῷῼﬀ-ﬆﬓ-ﬗ]/;

/**
 * Of those, the ones whose simple uppercase mapping (UnicodeData.txt) is another character:
 * Greek small letters with ypogegrammeni map to the capital letter with prosgegrammeni.
 * The others stay as they are.
 */
function simpleUpperOfMultiChar(cp: number): number {
  if (
    (cp >= 0x1f80 && cp <= 0x1f87) ||
    (cp >= 0x1f90 && cp <= 0x1f97) ||
    (cp >= 0x1fa0 && cp <= 0x1fa7)
  ) {
    return cp + 8;
  }
  if (cp === 0x1fb3 || cp === 0x1fc3 || cp === 0x1ff3) return cp + 9;
  return cp;
}

const MULTI_CHAR_UPPER_GLOBAL = new RegExp(MULTI_CHAR_UPPER.source, "g");

/** Characters whose lowercase mapping differs between the simple and the full rules. */
const FULL_LOWER_SPECIAL = /[\u0130\u03a3]/;

function simpleUpper(s: string, lang: string | undefined): string {
  // libc tr_TR / az_AZ: towupper('i') is 'İ'; 'ı' uppercases to 'I' everywhere.
  if (lang === "tr" || lang === "az") s = s.replace(/i/g, "\u0130");
  if (!MULTI_CHAR_UPPER.test(s)) return s.toUpperCase();
  let out = "";
  let last = 0;
  for (const m of s.matchAll(MULTI_CHAR_UPPER_GLOBAL)) {
    // Every character in the list is a single UTF-16 code unit, and uppercasing has no
    // context-dependent rule, so the text in between can be uppercased piece by piece.
    out += s.slice(last, m.index).toUpperCase();
    out += String.fromCharCode(simpleUpperOfMultiChar(m[0].charCodeAt(0)));
    last = m.index + 1;
  }
  return out + s.slice(last).toUpperCase();
}

function simpleLower(s: string, lang: string | undefined): string {
  // libc tr_TR / az_AZ: towlower('I') is 'ı'.
  if (lang === "tr" || lang === "az") s = s.replace(/I/g, "\u0131");
  if (!FULL_LOWER_SPECIAL.test(s)) return s.toLowerCase();
  // 'İ' lowercases to 'i' (not 'i' + combining dot above) and 'Σ' to 'σ' wherever it stands
  // (no final 'ς'). Final sigma is the only context-dependent rule, so replacing it first
  // leaves the rest to toLowerCase.
  return s.replace(/\u0130/g, "i").replace(/\u03a3/g, "\u03c3").toLowerCase();
}

// ---------------------------------------------------------------------------------------------
// initcap()

/**
 * What glibc's iswalnum() accepts in a UTF-8 locale: Unicode's Alphabetic and decimal digits.
 * This uses Node's Unicode tables, so it matches glibc 2.41 and later (Unicode 16). Older glibc
 * differs only for characters that became Alphabetic in Unicode 16, such as the combining Latin
 * small letters U+0363-U+036F (glibc 2.39 does not count them; checked against Postgres 16 and
 * 17 for every code point).
 */
const LIBC_ALNUM = /[\p{Alphabetic}\p{Nd}]/u;
const ASCII_ALNUM = /[A-Za-z0-9]/;
/** pg_u_isalnum(c, posix = true), as the builtin provider's initcap() uses it. */
const BUILTIN_ALNUM = /[\p{Alphabetic}0-9]/u;

/**
 * initcap() the way Postgres runs it under "ascii" and "simple" rules: each character is
 * uppercased when the character before it is not a letter or digit, and lowercased when it is
 * (Postgres' own loop over towupper/towlower/iswalnum; under a "C" ctype only ASCII letters and
 * digits count). Checked against Postgres 16 for every code point.
 *
 * Under "full" rules Postgres hands the text to ICU's u_strToTitle, whose word boundaries
 * depend on the ICU version, so this returns undefined: the caller refuses the expression.
 */
export function pgInitcap(s: string, collation: PgCollationInfo | undefined): string | undefined {
  const rules = caseRulesOf(collation);
  if (rules === "full") return undefined;
  if (rules === "simple" && collation?.builtinProvider) {
    // Postgres' builtin provider (formatting.c initcap_wbnext + unicode_strtitle): a word
    // boundary falls wherever pg_u_isalnum() of the original characters changes; a character
    // at a boundary is uppercased, every other one lowercased.
    let out = "";
    let prev: boolean | undefined;
    for (const ch of s) {
      const cur = BUILTIN_ALNUM.test(ch);
      out += prev === undefined || cur !== prev ? pgUpper(ch, collation) : pgLower(ch, collation);
      prev = cur;
    }
    return out;
  }
  const alnum = (ch: string) =>
    rules === "ascii" ? ASCII_ALNUM.test(ch) : LIBC_ALNUM.test(ch);
  let out = "";
  let wasAlnum = false;
  for (const ch of s) {
    const mapped = wasAlnum ? pgLower(ch, collation) : pgUpper(ch, collation);
    out += mapped;
    wasAlnum = alnum(mapped);
  }
  return out;
}
