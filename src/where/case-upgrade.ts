/**
 * Shapes stored before relation catalog version 3 ran lower(), upper() and ILIKE with
 * JavaScript's rules, whatever the collation:
 *
 * - lower() and upper(): `String.prototype.toLowerCase` / `toUpperCase` (full Unicode rules,
 *   no language rules), or ASCII only under a "C" ctype;
 * - ILIKE: each character folded to its one-character uppercase (`legacyFoldLikeChar`).
 *
 * Now they follow the collation (see case-mapping.ts). The two only disagree on text holding a
 * few characters, such as 'ß', 'İ', a final 'Σ' or the Kelvin sign. On restart, such a shape is
 * kept under its handle when none of the text its case-mapped expressions read holds one of
 * those characters: then every row's result is the same under both rules, so the rows the shape
 * holds are the ones Postgres selects. `caseUpgradeCheck` says which characters and which
 * columns to look at; the shape manager asks Postgres whether any row has them.
 */

import type { PgCollationInfo, RelationColumn, RelationInfo } from "../types.ts";
import type { WhereAst } from "./parser.ts";
import { nodeInfo } from "./typing.ts";
import { pgLower, pgUpper } from "./case-mapping.ts";
import { asciiLower, asciiUpper } from "./numeric.ts";

type CaseOp = "lower" | "upper" | "ilike";

/** How ILIKE folded one character before catalog version 3 (simple uppercase, kept if it is
 * more than one character or turns a non-ASCII letter into an ASCII one). */
function legacyFoldLikeChar(ch: string): string {
  if (ch.length !== 1) return ch;
  const upper = ch.toUpperCase();
  if (upper.length !== 1) return ch;
  if (ch.charCodeAt(0) >= 128 && upper.charCodeAt(0) < 128) return ch;
  return upper;
}

let casedChars: string[] | undefined;

/**
 * The characters JavaScript's lowercase or uppercase mapping changes (about 2,800). Every rule
 * here, old and new, is built on those mappings, so any other character maps to itself under
 * all of them.
 */
function allChars(): string[] {
  if (casedChars) return casedChars;
  const out: string[] = [];
  for (let cp = 0; cp <= 0x10ffff; cp++) {
    if (cp >= 0xd800 && cp <= 0xdfff) continue;
    const c = String.fromCodePoint(cp);
    if (c.toLowerCase() !== c || c.toUpperCase() !== c) out.push(c);
  }
  return (casedChars = out);
}

function codePoints(s: string): number {
  let n = 0;
  for (const _ of s) n++;
  return n;
}

const divergentCache = new Map<string, ReadonlySet<string> | null>();

/**
 * The characters on which `op` under `collation` can give another result than before catalog
 * version 3: text without any of them gives the same result under both rules. For ILIKE, a
 * character pair that compared equal under one rule and not the other has at least one member
 * in the set (the non-ASCII one, so plain ASCII text never matches). Null when the set can't be
 * worked out (language rules, rules not recorded) or is too large to be a useful check.
 */
export function divergentChars(
  op: CaseOp,
  collation: PgCollationInfo | undefined,
  /**
   * Whether the old evaluator mapped ASCII letters only. It looked at the expression's own
   * collation (a column's), never the database default: text without one (a cast, a literal)
   * got JavaScript's full rules even in a "C" database.
   */
  legacyAscii: boolean = collation?.asciiCase === true
): ReadonlySet<string> | null {
  if (!collation || collation.caseLanguage) return null;
  if (collation.caseRules === undefined && !collation.asciiCase) return null;
  const key = `${op}:${collation.caseRules ?? ""}:${collation.asciiCase ? 1 : 0}:${legacyAscii ? 1 : 0}`;
  if (divergentCache.has(key)) return divergentCache.get(key)!;
  const set =
    op === "ilike" ? ilikeDivergent(collation, legacyAscii) : mappingDivergent(op, collation, legacyAscii);
  const result = set.size > 4096 ? null : set;
  divergentCache.set(key, result);
  return result;
}

function mappingDivergent(op: "lower" | "upper", collation: PgCollationInfo, legacyAscii: boolean): Set<string> {
  // Before: ASCII only under a "C" ctype, JavaScript's full rules otherwise.
  const legacy = legacyAscii
    ? op === "lower"
      ? asciiLower
      : asciiUpper
    : op === "lower"
      ? (s: string) => s.toLowerCase()
      : (s: string) => s.toUpperCase();
  const now = op === "lower" ? (s: string) => pgLower(s, collation) : (s: string) => pgUpper(s, collation);
  const out = new Set<string>();
  for (const c of allChars()) {
    if (c.charCodeAt(0) < 128) continue; // ASCII maps the same under every rule
    // "A" + c catches the one context rule: a final sigma.
    if (legacy(c) !== now(c) || legacy("A" + c) !== now("A" + c)) out.add(c);
  }
  return out;
}

function ilikeDivergent(collation: PgCollationInfo, legacyAscii: boolean): Set<string> {
  const out = new Set<string>();
  const oldKey = new Map<string, string>();
  const newKey = new Map<string, string>();
  const legacyKey = (c: string) => (legacyAscii ? asciiUpperChar(c) : legacyFoldLikeChar(c));
  const add = (c: string) => {
    if (oldKey.has(c) || out.has(c)) return;
    const n = pgLower(c, collation);
    // A character whose lowercase is several (or that lowercases differently after a letter)
    // changes the text's length or depends on its neighbours: always look for it.
    if (codePoints(n) !== 1 || pgLower("A" + c, collation) !== "a" + n) {
      if (c.charCodeAt(0) >= 128) out.add(c);
      return;
    }
    oldKey.set(c, legacyKey(c));
    newKey.set(c, n);
  };
  for (const c of allChars()) {
    const o = legacyKey(c);
    const n = pgLower(c, collation);
    if (o === c && n === c) continue;
    add(c);
    if (codePoints(o) === 1) add(o);
    if (codePoints(n) === 1) add(n);
  }
  const cover = (keyA: Map<string, string>, keyB: Map<string, string>) => {
    const classes = new Map<string, string[]>();
    for (const [c, k] of keyA) {
      let list = classes.get(k);
      if (!list) classes.set(k, (list = []));
      list.push(c);
    }
    for (const members of classes.values()) {
      if (members.length < 2) continue;
      const parts = new Map<string, string[]>();
      for (const c of members) {
        const k = keyB.get(c)!;
        let list = parts.get(k);
        if (!list) parts.set(k, (list = []));
        list.push(c);
      }
      if (parts.size < 2) continue;
      // Pairs from different parts compare equal under one rule and not the other. Every part
      // but one goes in the set; keep out the one with ASCII letters (ASCII pairs agree).
      const all = [...parts.values()];
      let keep = all.find((p) => p.some((c) => c.charCodeAt(0) < 128));
      if (!keep) keep = all.reduce((a, b) => (b.length > a.length ? b : a));
      for (const part of all) if (part !== keep) for (const c of part) out.add(c);
    }
  };
  cover(oldKey, newKey);
  cover(newKey, oldKey);
  return out;
}

function asciiUpperChar(c: string): string {
  const code = c.charCodeAt(0);
  return c.length === 1 && code >= 97 && code <= 122 ? String.fromCharCode(code - 32) : c;
}

export type CaseUpgradeCheck =
  | { kind: "same" }
  | { kind: "check"; chars: ReadonlySet<string>; columns: ReadonlySet<string> }
  | { kind: "differs"; reason: string };

/**
 * For a clause restored from before catalog version 3, checked against fresh relation metadata:
 * "same" when its results can't have changed, "check" when they are the same unless one of
 * `columns` (as text) holds one of `chars`, "differs" when that can't be shown.
 */
export function caseUpgradeCheck(
  ast: WhereAst,
  relation: RelationInfo,
  resolveParam: (index: number) => unknown,
  /** The metadata the shape was stored with: the collations the old evaluator saw. */
  stored: RelationInfo = relation
): CaseUpgradeCheck {
  const colMap = new Map<string, RelationColumn>(relation.columns.map((c) => [c.name, c]));
  const storedColMap =
    stored === relation ? colMap : new Map<string, RelationColumn>(stored.columns.map((c) => [c.name, c]));
  const chars = new Set<string>();
  const columns = new Set<string>();
  let differs: string | undefined;

  const collationOf = (node: WhereAst) => nodeInfo(node, colMap).collation ?? relation.defaultCollation;

  // Gathers the columns and constant text `node` reads. False for anything else: a subquery,
  // or another lower() or upper(), whose output can hold characters its input does not
  // (upper('σ') is 'Σ').
  const sources = (node: WhereAst, cols: Set<string>, texts: string[]): boolean => {
    switch (node.kind) {
      case "column":
        cols.add(node.name);
        return true;
      case "literal":
        if (typeof node.value === "string") texts.push(node.value);
        return true;
      case "param": {
        const v = resolveParam(node.index);
        if (v !== null && v !== undefined) texts.push(typeof v === "string" ? v : JSON.stringify(v));
        return true;
      }
      case "const":
        texts.push(typeof node.value === "string" ? node.value : JSON.stringify(node.value));
        return true;
      case "unary":
      case "is":
      case "cast":
        return sources(node.expr, cols, texts);
      case "binary":
      case "is_distinct":
        return sources(node.left, cols, texts) && sources(node.right, cols, texts);
      case "call":
        if (node.fnName === "LOWER" || node.fnName === "UPPER") return false;
        return node.args.every((a) => sources(a, cols, texts));
      case "like":
        return sources(node.expr, cols, texts) && sources(node.pattern, cols, texts);
      case "row_tuple":
      case "array":
        return node.elements.every((e) => sources(e, cols, texts));
      case "between":
        return sources(node.expr, cols, texts) && sources(node.low, cols, texts) && sources(node.high, cols, texts);
      case "in":
        return sources(node.expr, cols, texts) && node.list.every((i) => sources(i, cols, texts));
      default:
        return false;
    }
  };

  const holdsCondition = (node: WhereAst): boolean => {
    if (nodeInfo(node, storedColMap).type === "bool") return true;
    for (const value of Object.values(node)) {
      for (const item of Array.isArray(value) ? value : [value]) {
        if (item && typeof item === "object" && "kind" in item && holdsCondition(item as WhereAst)) return true;
      }
    }
    return false;
  };

  const caseNode = (node: WhereAst, op: CaseOp, operands: WhereAst[]) => {
    const legacyAscii = nodeInfo(node, storedColMap).collation?.asciiCase === true;
    let set = divergentChars(op, collationOf(node), legacyAscii);
    // The old evaluator also let a condition's collation reach the text around it
    // (concat(c = 'x', s) took c's); conditions no longer do. Its rules can't be told apart
    // then, so check the characters on which either old rule differs from the new one.
    if (set && operands.some(holdsCondition)) {
      const other = divergentChars(op, collationOf(node), !legacyAscii);
      set = other ? new Set([...set, ...other]) : null;
    }
    if (!set) {
      differs = `its where clause uses ${op === "ilike" ? "ILIKE" : op} under a collation with language case rules`;
      return;
    }
    if (set.size === 0) return;
    const cols = new Set<string>();
    const texts: string[] = [];
    if (!operands.every((o) => sources(o, cols, texts))) {
      differs = `its where clause applies ${op === "ilike" ? "ILIKE" : op} to a subquery or to another case mapping`;
      return;
    }
    for (const t of texts) {
      for (const ch of t) {
        if (set.has(ch)) {
          differs = `its where clause applies ${op === "ilike" ? "ILIKE" : op} to text whose case rules changed`;
          return;
        }
      }
    }
    for (const c of set) chars.add(c);
    for (const c of cols) columns.add(c);
  };

  const visit = (node: WhereAst): void => {
    if (differs) return;
    switch (node.kind) {
      case "call":
        if (node.fnName === "LOWER" || node.fnName === "UPPER") {
          caseNode(node, node.fnName === "LOWER" ? "lower" : "upper", node.args);
        } else if (node.fnName === "ILIKE") {
          caseNode(node, "ilike", node.args);
        }
        for (const arg of node.args) visit(arg);
        return;
      case "like":
        if (node.caseInsensitive) caseNode(node, "ilike", [node.expr, node.pattern]);
        visit(node.expr);
        visit(node.pattern);
        return;
      case "row_tuple":
      case "array":
        for (const el of node.elements) visit(el);
        return;
      case "unary":
      case "is":
      case "cast":
      case "in_subquery":
        visit(node.expr);
        return;
      case "binary":
      case "is_distinct":
      case "quantified":
        visit(node.left);
        visit(node.right);
        return;
      case "between":
        visit(node.expr);
        visit(node.low);
        visit(node.high);
        return;
      case "in":
        visit(node.expr);
        for (const item of node.list) visit(item);
        return;
      default:
        return;
    }
  };
  visit(ast);
  if (differs) return { kind: "differs", reason: differs };
  if (columns.size === 0 || chars.size === 0) return { kind: "same" };
  return { kind: "check", chars, columns };
}

/** A Postgres regular expression (`~`) matching any one of `chars`. */
export function charClassRegex(chars: ReadonlySet<string>): string {
  let body = "";
  for (const c of [...chars].sort()) {
    // Inside a bracket expression only these are special.
    body += c === "\\" || c === "]" || c === "[" || c === "^" || c === "-" ? `\\${c}` : c;
  }
  return `[${body}]`;
}
