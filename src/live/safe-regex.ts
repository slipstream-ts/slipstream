/**
 * Regular expressions for live SQL (`~`, `~*`, `!~`, `!~*`, `regexp_replace`) that run in
 * time linear in the input, whatever the pattern.
 *
 * Client patterns used to go to `new RegExp`, a backtracking engine: about forty
 * characters of input against `^(a+)+$` never finish, and they hold the event loop the
 * whole server shares (#70). This module compiles the pattern to a small instruction
 * program and runs it as a Pike VM (Thompson NFA simulation with capture slots): every
 * input character is looked at once per live program state, so the cost is
 * O(input x program) and every step is charged to the request's evaluation budget.
 *
 * Syntax follows PostgreSQL's advanced regular expressions (ARE) where it can be done
 * without backtracking: literals and escapes (`\d \s \w \D \S \W`, `\y \Y \m \M \A \Z`,
 * `\n \t \r \f \v \a \e \xHH \uHHHH \UHHHHHHHH \cX`), bracket expressions with ranges and
 * `[:class:]`, `.`, `^`, `$`, groups `(...)` and `(?:...)`, alternation and the
 * quantifiers `* + ? {m} {m,} {m,n}` with their non-greedy forms. Bounds are limited to
 * 255, as in PostgreSQL. Back-references and lookaround cannot run in linear time and are
 * refused with a 400, as are the `b`, `e` and `x` flags.
 *
 * The match `regexp_replace` replaces follows PostgreSQL's rule: the leftmost match, and
 * of those the longest, or the shortest when the RE is non-greedy. Which text each
 * parenthesised group captures inside that match follows the usual NFA priority, which
 * can differ from PostgreSQL for groups that may match empty inside a repeat.
 */

import { LiveSqlValidationError } from "./pg-ast.ts";
import {
  chargeBuiltValue,
  chargeEvalSteps,
  checkValueSize,
  runInEvalSlice,
} from "./eval-limits.ts";

/** Most instructions one compiled pattern may have (bounded repeats are expanded). */
const MAX_PROGRAM_SIZE = 50_000;
/** Most AST nodes compiled for one pattern (repetitions compile their body once per copy). */
const MAX_COMPILE_VISITS = 200_000;
/** Highest group whose span is recorded: a replacement can only name `\1`..`\9`. */
const MAX_RECORDED_GROUP = 9;
/** Largest `{m,n}` bound, PostgreSQL's `RE_DUP_MAX`. */
const MAX_REPEAT_BOUND = 255;
/** Deepest group nesting the parser accepts. */
const MAX_NESTING = 250;

// ---------------------------------------------------------------------------
// Flags
// ---------------------------------------------------------------------------

export interface RegexFlags {
  caseInsensitive: boolean;
  /** `.` and negated brackets do not match a newline (`n`, `m`, `p`). */
  dotExcludesNewline: boolean;
  /** `^` and `$` also match at line breaks (`n`, `m`, `w`). */
  lineAnchors: boolean;
  /** The whole pattern is a literal string (`q`). */
  literal: boolean;
  global: boolean;
}

/** Parses a PostgreSQL regular-expression flags string (`regexp_replace`'s 4th argument). */
function parseRegexFlags(raw: string): RegexFlags {
  const flags: RegexFlags = {
    caseInsensitive: false,
    dotExcludesNewline: false,
    lineAnchors: false,
    literal: false,
    global: false,
  };
  for (const ch of raw) {
    switch (ch) {
      case "g":
        flags.global = true;
        break;
      case "i":
        flags.caseInsensitive = true;
        break;
      case "c":
        flags.caseInsensitive = false;
        break;
      case "n":
      case "m":
        flags.dotExcludesNewline = true;
        flags.lineAnchors = true;
        break;
      case "s":
        flags.dotExcludesNewline = false;
        flags.lineAnchors = false;
        break;
      case "p":
        flags.dotExcludesNewline = true;
        flags.lineAnchors = false;
        break;
      case "w":
        flags.dotExcludesNewline = false;
        flags.lineAnchors = true;
        break;
      case "q":
        flags.literal = true;
        break;
      case "t":
        break;
      case "b":
      case "e":
      case "x":
        throw new LiveSqlValidationError(
          `regular expression option "${ch}" is not supported in live queries`
        );
      default:
        throw new LiveSqlValidationError(`invalid regular expression option: "${ch}"`);
    }
  }
  return flags;
}

// ---------------------------------------------------------------------------
// Character tests
// ---------------------------------------------------------------------------

type CharTest = (cp: number) => boolean;

const isDigit: CharTest = (cp) => cp >= 0x30 && cp <= 0x39;
const SPACE_RE = /^\s$/u;
const isSpace: CharTest = (cp) =>
  cp === 0x20 || (cp >= 0x09 && cp <= 0x0d) || (cp > 0x7f && SPACE_RE.test(String.fromCodePoint(cp)));
const WORD_RE = /^[\p{L}\p{N}_]$/u;
const isWord: CharTest = (cp) =>
  (cp >= 0x61 && cp <= 0x7a) ||
  (cp >= 0x41 && cp <= 0x5a) ||
  (cp >= 0x30 && cp <= 0x39) ||
  cp === 0x5f ||
  (cp > 0x7f && WORD_RE.test(String.fromCodePoint(cp)));

function unicodeTest(re: RegExp): CharTest {
  return (cp) => re.test(String.fromCodePoint(cp));
}

const POSIX_CLASSES: Record<string, CharTest> = {
  alpha: unicodeTest(/^\p{L}$/u),
  digit: isDigit,
  alnum: unicodeTest(/^[\p{L}\p{N}]$/u),
  upper: unicodeTest(/^\p{Lu}$/u),
  lower: unicodeTest(/^\p{Ll}$/u),
  space: isSpace,
  blank: (cp) => cp === 0x20 || cp === 0x09,
  punct: unicodeTest(/^[\p{P}\p{S}]$/u),
  xdigit: (cp) => isDigit(cp) || (cp >= 0x41 && cp <= 0x46) || (cp >= 0x61 && cp <= 0x66),
  cntrl: unicodeTest(/^\p{Cc}$/u),
  graph: unicodeTest(/^[^\p{Z}\p{C}]$/u),
  print: unicodeTest(/^[^\p{C}]$/u),
  word: isWord,
};

const caseVariantCache = new Map<number, number[]>();

/** `cp` and its simple lower- and upper-case forms. */
function caseVariants(cp: number): number[] {
  if (cp < 0x80) {
    if (cp >= 0x41 && cp <= 0x5a) return [cp, cp + 32];
    if (cp >= 0x61 && cp <= 0x7a) return [cp, cp - 32];
    return [cp];
  }
  let cached = caseVariantCache.get(cp);
  if (!cached) {
    cached = computeCaseVariants(cp);
    if (caseVariantCache.size > 4096) caseVariantCache.clear();
    caseVariantCache.set(cp, cached);
  }
  return cached;
}

function computeCaseVariants(cp: number): number[] {
  const s = String.fromCodePoint(cp);
  const out = [cp];
  for (const v of [s.toLowerCase(), s.toUpperCase()]) {
    const vcp = v.codePointAt(0)!;
    if (v.length === String.fromCodePoint(vcp).length && !out.includes(vcp)) out.push(vcp);
  }
  return out;
}

interface CharClass {
  negated: boolean;
  /** Inclusive [lo, hi] pairs. */
  ranges: number[];
  tests: CharTest[];
}

/**
 * Sorts and merges a class's ranges and drops repeated tests, so one membership check costs
 * a binary search plus at most one call per distinct test, however long the bracket
 * expression is (`[[:alpha:][:alpha:]...]` would otherwise scan every repeat per character).
 */
function normalizeClass(cls: CharClass): CharClass {
  const pairs: Array<[number, number]> = [];
  for (let i = 0; i < cls.ranges.length; i += 2) pairs.push([cls.ranges[i]!, cls.ranges[i + 1]!]);
  pairs.sort((x, y) => x[0] - y[0]);
  const ranges: number[] = [];
  for (const [lo, hi] of pairs) {
    const last = ranges.length - 1;
    if (last > 0 && lo <= ranges[last]! + 1) {
      if (hi > ranges[last]!) ranges[last] = hi;
    } else {
      ranges.push(lo, hi);
    }
  }
  return { negated: cls.negated, ranges, tests: [...new Set(cls.tests)] };
}

let casedCodePoints: number[] | undefined;

/**
 * Every code point whose simple lower- or upper-case form is another single code point,
 * ascending. Unicode has no cased letters above U+1FFFF. Built once for wide
 * case-insensitive ranges.
 */
function casedCodePointList(): number[] {
  if (!casedCodePoints) {
    casedCodePoints = [];
    for (let cp = 0; cp <= 0x1ffff; cp++) {
      if (cp >= 0xd800 && cp <= 0xdfff) continue;
      if (computeCaseVariants(cp).length > 1) casedCodePoints.push(cp);
    }
  }
  return casedCodePoints;
}

/**
 * A bracket expression under `~*`, as PostgreSQL builds it: each member brings its own
 * lower- and upper-case forms (`[σ]` also matches `Σ` but not `ς`, while `[ς]` matches
 * `Σ`), and `[:upper:]` or `[:lower:]` mean `[:alpha:]`. The subject character is then
 * compared as it is. One difference is kept on purpose: PostgreSQL leaves a title-case
 * letter such as `ǅ` out of its own set (`'ǅ' ~* 'ǅ'` is false there); here it matches itself.
 */
function foldClass(cls: CharClass): CharClass {
  const ranges = cls.ranges.slice();
  function addVariants(cp: number) {
    for (const v of caseVariants(cp)) if (v !== cp) ranges.push(v, v);
  }
  for (let i = 0; i < cls.ranges.length; i += 2) {
    const lo = cls.ranges[i]!;
    const hi = cls.ranges[i + 1]!;
    // Common ranges like [a-z] need no Unicode-wide lookup table.
    if (hi - lo < 128) {
      for (let cp = lo; cp <= hi; cp++) addVariants(cp);
      chargeEvalSteps(hi - lo + 1);
      continue;
    }
    const cased = casedCodePointList();
    // First cased code point >= lo.
    let a = 0;
    let b = cased.length;
    while (a < b) {
      const mid = (a + b) >> 1;
      if (cased[mid]! < lo) a = mid + 1;
      else b = mid;
    }
    let j = a;
    for (; j < cased.length && cased[j]! <= hi; j++) addVariants(cased[j]!);
    // Up to a few thousand per range, and a pattern can hold many classes.
    chargeEvalSteps(j - a + 1);
  }
  const tests = cls.tests.map((t) => (t === POSIX_CLASSES.upper || t === POSIX_CLASSES.lower ? POSIX_CLASSES.alpha! : t));
  return normalizeClass({ negated: cls.negated, ranges, tests });
}

/** Membership in a class built by `normalizeClass` (sorted, disjoint ranges). */
function classHas(cls: CharClass, cp: number): boolean {
  const r = cls.ranges;
  let lo = 0;
  let hi = (r.length >> 1) - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    if (cp < r[mid * 2]!) hi = mid - 1;
    else if (cp > r[mid * 2 + 1]!) lo = mid + 1;
    else return true;
  }
  for (const t of cls.tests) if (t(cp)) return true;
  return false;
}

// ---------------------------------------------------------------------------
// Parser: pattern -> AST
// ---------------------------------------------------------------------------

type Ast =
  | { t: "empty" }
  | { t: "char"; cp: number }
  | { t: "any" }
  | { t: "class"; cls: CharClass }
  | { t: "assert"; kind: number }
  | { t: "group"; index: number; body: Ast }
  | { t: "cat"; items: Ast[] }
  | { t: "alt"; items: Ast[] }
  | { t: "repeat"; body: Ast; min: number; max: number; greedy: boolean; fixed: boolean };

const ASSERT_BOL = 0;
const ASSERT_EOL = 1;
const ASSERT_WORD_BOUNDARY = 2;
const ASSERT_NOT_WORD_BOUNDARY = 3;
const ASSERT_WORD_START = 4;
const ASSERT_WORD_END = 5;
const ASSERT_TEXT_START = 6;
const ASSERT_TEXT_END = 7;

function invalid(message: string): never {
  throw new LiveSqlValidationError(`invalid regular expression: ${message}`);
}

class Parser {
  private readonly cps: number[];
  private pos = 0;
  private depth = 0;
  groupCount = 0;

  constructor(pattern: string) {
    this.cps = Array.from(pattern, (c) => c.codePointAt(0)!);
  }

  parse(): Ast {
    const ast = this.parseAlt();
    if (this.pos < this.cps.length) invalid("parentheses () not balanced");
    return ast;
  }

  private peek(offset = 0): number {
    return this.cps[this.pos + offset] ?? -1;
  }

  private parseAlt(): Ast {
    const items = [this.parseCat()];
    while (this.peek() === 0x7c /* | */) {
      this.pos++;
      items.push(this.parseCat());
    }
    return items.length === 1 ? items[0]! : { t: "alt", items };
  }

  private parseCat(): Ast {
    const items: Ast[] = [];
    for (;;) {
      const c = this.peek();
      if (c === -1 || c === 0x7c || c === 0x29 /* ) */) break;
      let atom = this.parseAtom();
      atom = this.parseQuantifiers(atom);
      items.push(atom);
    }
    if (items.length === 0) return { t: "empty" };
    return items.length === 1 ? items[0]! : { t: "cat", items };
  }

  private parseQuantifiers(atom: Ast): Ast {
    let quantified = false;
    for (;;) {
      const c = this.peek();
      let min: number;
      let max: number;
      let fixed = false;
      if (c === 0x2a /* * */) {
        min = 0;
        max = Infinity;
        this.pos++;
      } else if (c === 0x2b /* + */) {
        min = 1;
        max = Infinity;
        this.pos++;
      } else if (c === 0x3f /* ? */) {
        min = 0;
        max = 1;
        this.pos++;
      } else if (c === 0x7b /* { */ && isDigit(this.peek(1))) {
        this.pos++;
        min = this.readInt();
        max = min;
        fixed = true;
        if (this.peek() === 0x2c /* , */) {
          fixed = false;
          this.pos++;
          max = isDigit(this.peek()) ? this.readInt() : Infinity;
        }
        if (this.peek() !== 0x7d /* } */) invalid("invalid repetition count(s)");
        this.pos++;
        if (min > MAX_REPEAT_BOUND || (max !== Infinity && max > MAX_REPEAT_BOUND) || max < min) {
          invalid("invalid repetition count(s)");
        }
      } else {
        return atom;
      }
      if (quantified) invalid("quantifier operand invalid");
      if (atom.t === "assert" || atom.t === "empty") invalid("quantifier operand invalid");
      let greedy = true;
      if (this.peek() === 0x3f /* ? */) {
        greedy = false;
        this.pos++;
      }
      atom = { t: "repeat", body: atom, min, max, greedy, fixed };
      quantified = true;
    }
  }

  private readInt(): number {
    let n = 0;
    let digits = 0;
    while (isDigit(this.peek())) {
      n = n * 10 + (this.peek() - 0x30);
      this.pos++;
      if (++digits > 6) invalid("invalid repetition count(s)");
    }
    return n;
  }

  private parseAtom(): Ast {
    const c = this.cps[this.pos++]!;
    switch (c) {
      case 0x28 /* ( */: {
        if (++this.depth > MAX_NESTING) {
          throw new LiveSqlValidationError("regular expression is too complex (nested too deeply)");
        }
        let index = -1;
        if (this.peek() === 0x3f /* ? */) {
          if (this.peek(1) === 0x3a /* : */) {
            this.pos += 2;
          } else if (this.peek(1) === 0x3d || this.peek(1) === 0x21 || this.peek(1) === 0x3c) {
            throw new LiveSqlValidationError(
              "lookahead and lookbehind constraints are not supported in live queries"
            );
          } else {
            invalid("invalid embedded option");
          }
        } else {
          index = ++this.groupCount;
        }
        const body = this.parseAlt();
        if (this.peek() !== 0x29) invalid("parentheses () not balanced");
        this.pos++;
        this.depth--;
        return index < 0 ? body : { t: "group", index, body };
      }
      case 0x29 /* ) */:
        return invalid("parentheses () not balanced");
      case 0x2a:
      case 0x2b:
      case 0x3f:
        return invalid("quantifier operand invalid");
      case 0x7b /* { */:
        if (isDigit(this.peek())) invalid("quantifier operand invalid");
        return { t: "char", cp: c };
      case 0x2e /* . */:
        return { t: "any" };
      case 0x5e /* ^ */:
        return { t: "assert", kind: ASSERT_BOL };
      case 0x24 /* $ */:
        return { t: "assert", kind: ASSERT_EOL };
      case 0x5b /* [ */:
        return { t: "class", cls: this.parseBracket() };
      case 0x5c /* \ */:
        return this.parseEscape();
      default:
        return { t: "char", cp: c };
    }
  }

  private parseEscape(): Ast {
    const c = this.cps[this.pos++];
    if (c === undefined) invalid("invalid escape \\ sequence");
    const ch = String.fromCodePoint(c);
    switch (ch) {
      case "d":
        return { t: "class", cls: { negated: false, ranges: [], tests: [isDigit] } };
      case "D":
        return { t: "class", cls: { negated: true, ranges: [], tests: [isDigit] } };
      case "s":
        return { t: "class", cls: { negated: false, ranges: [], tests: [isSpace] } };
      case "S":
        return { t: "class", cls: { negated: true, ranges: [], tests: [isSpace] } };
      case "w":
        return { t: "class", cls: { negated: false, ranges: [], tests: [isWord] } };
      case "W":
        return { t: "class", cls: { negated: true, ranges: [], tests: [isWord] } };
      case "y":
        return { t: "assert", kind: ASSERT_WORD_BOUNDARY };
      case "Y":
        return { t: "assert", kind: ASSERT_NOT_WORD_BOUNDARY };
      case "m":
        return { t: "assert", kind: ASSERT_WORD_START };
      case "M":
        return { t: "assert", kind: ASSERT_WORD_END };
      case "A":
        return { t: "assert", kind: ASSERT_TEXT_START };
      case "Z":
        return { t: "assert", kind: ASSERT_TEXT_END };
      default: {
        if (c >= 0x31 && c <= 0x39) {
          throw new LiveSqlValidationError(
            "back-references in regular expressions are not supported in live queries"
          );
        }
        return { t: "char", cp: this.escapedChar(c) };
      }
    }
  }

  /** The character an escape stands for (after the backslash and `c` were consumed). */
  private escapedChar(c: number): number {
    switch (String.fromCodePoint(c)) {
      case "a":
        return 0x07;
      case "b":
        return 0x08;
      case "B":
        return 0x5c;
      case "e":
        return 0x1b;
      case "f":
        return 0x0c;
      case "n":
        return 0x0a;
      case "r":
        return 0x0d;
      case "t":
        return 0x09;
      case "v":
        return 0x0b;
      case "0": {
        // `\0` starts an octal escape of up to three digits, the zero included (`\012` is a
        // newline, `\0411` is "!1"), as in PostgreSQL's lexer.
        let n = 0;
        for (let digits = 1; digits < 3; digits++) {
          const d = this.peek();
          if (d < 0x30 || d > 0x37) break;
          n = n * 8 + (d - 0x30);
          this.pos++;
        }
        return n;
      }
      case "c": {
        const x = this.cps[this.pos++];
        if (x === undefined) invalid("invalid escape \\ sequence");
        return x & 0x1f;
      }
      case "x":
        return this.readHex(1, 8);
      case "u":
        return this.readHex(4, 4);
      case "U":
        return this.readHex(8, 8);
      default:
        // Any other letter or digit is an escape PostgreSQL does not define.
        if ((c >= 0x30 && c <= 0x39) || (c >= 0x41 && c <= 0x5a) || (c >= 0x61 && c <= 0x7a)) {
          invalid("invalid escape \\ sequence");
        }
        return c;
    }
  }

  private readHex(minDigits: number, maxDigits: number): number {
    let n = 0;
    let digits = 0;
    while (digits < maxDigits) {
      const d = this.peek();
      const v = d >= 0x30 && d <= 0x39 ? d - 0x30 : d >= 0x41 && d <= 0x46 ? d - 55 : d >= 0x61 && d <= 0x66 ? d - 87 : -1;
      if (v < 0) break;
      n = n * 16 + v;
      this.pos++;
      digits++;
    }
    if (digits < minDigits || n > 0x10ffff) invalid("invalid escape \\ sequence");
    return n;
  }

  private parseBracket(): CharClass {
    const cls: CharClass = { negated: false, ranges: [], tests: [] };
    if (this.peek() === 0x5e /* ^ */) {
      cls.negated = true;
      this.pos++;
    }
    let first = true;
    for (;;) {
      const c = this.peek();
      if (c === -1) invalid("brackets [] not balanced");
      if (c === 0x5d /* ] */ && !first) {
        this.pos++;
        return normalizeClass(cls);
      }
      first = false;
      // [:class:], [.x.], [=x=]
      if (c === 0x5b && (this.peek(1) === 0x3a || this.peek(1) === 0x2e || this.peek(1) === 0x3d)) {
        const kind = this.peek(1);
        const start = this.pos + 2;
        let end = start;
        while (end + 1 < this.cps.length && !(this.cps[end] === kind && this.cps[end + 1] === 0x5d)) end++;
        if (end + 1 >= this.cps.length) invalid("brackets [] not balanced");
        const name = String.fromCodePoint(...this.cps.slice(start, end));
        this.pos = end + 2;
        if (kind === 0x3a) {
          // Own names only: `toString` or `__proto__` must not resolve through the prototype.
          const test = Object.hasOwn(POSIX_CLASSES, name) ? POSIX_CLASSES[name] : undefined;
          if (!test) invalid("invalid character class");
          cls.tests.push(test);
          continue;
        }
        // Collating element or equivalence class: only single characters are supported.
        const cps = Array.from(name, (s) => s.codePointAt(0)!);
        if (cps.length !== 1) invalid("invalid collating element");
        this.addRangeOrChar(cls, cps[0]!);
        continue;
      }
      this.pos++;
      let lo = c;
      if (c === 0x5c /* \ */) {
        const e = this.cps[this.pos++];
        if (e === undefined) invalid("brackets [] not balanced");
        const ch = String.fromCodePoint(e);
        if (ch === "d" || ch === "s" || ch === "w") {
          cls.tests.push(ch === "d" ? isDigit : ch === "s" ? isSpace : isWord);
          continue;
        }
        if (ch === "D" || ch === "S" || ch === "W") invalid("invalid escape \\ sequence");
        lo = this.escapedChar(e);
      }
      this.addRangeOrChar(cls, lo);
    }
  }

  private addRangeOrChar(cls: CharClass, lo: number): void {
    if (this.peek() === 0x2d /* - */ && this.peek(1) !== 0x5d && this.peek(1) !== -1) {
      this.pos++;
      let hi = this.cps[this.pos++]!;
      if (hi === 0x5c) {
        const e = this.cps[this.pos++];
        if (e === undefined) invalid("brackets [] not balanced");
        hi = this.escapedChar(e);
      }
      if (hi < lo) invalid("invalid character range");
      cls.ranges.push(lo, hi);
    } else {
      cls.ranges.push(lo, lo);
    }
  }
}

/**
 * PostgreSQL's greediness of a whole RE (docs, "Regular Expression Matching Rules"):
 * `true` prefers the longest match at the leftmost position, `false` the shortest,
 * `null` has no preference (treated as greedy).
 */
function greediness(ast: Ast): boolean | null {
  switch (ast.t) {
    case "alt":
      return true;
    case "group":
      return greediness(ast.body);
    case "cat":
      for (const item of ast.items) {
        const g = greediness(item);
        if (g !== null) return g;
      }
      return null;
    case "repeat":
      return ast.fixed ? greediness(ast.body) : ast.greedy;
    default:
      return null;
  }
}

// ---------------------------------------------------------------------------
// Compiler: AST -> program
// ---------------------------------------------------------------------------

const OP_CHAR = 0;
const OP_ANY = 1;
const OP_CLASS = 2;
const OP_SPLIT = 3; // prefer a, then b
const OP_JMP = 4;
const OP_SAVE = 5;
const OP_ASSERT = 6;
const OP_MATCH = 7;

interface Program {
  op: number[];
  a: number[];
  b: number[];
  classes: CharClass[];
  /** Number of capture slots (2 per group, group 0 is the whole match). */
  slots: number;
  flags: RegexFlags;
  /** Among matches at the leftmost position, take the shortest (else the longest). */
  shortest: boolean;
  /** Lazily built DFA for yes/no matching, see {@link dfaTest}. */
  dfa: DfaCache | null;
  /** Whether the program is in {@link programCache}, so its bytes count toward the shared budget. */
  cached: boolean;
}

class Compiler {
  readonly op: number[] = [];
  readonly a: number[] = [];
  readonly b: number[] = [];
  readonly classes: CharClass[] = [];

  private readonly flags: RegexFlags;
  private visits = 0;
  private readonly classIds = new Map<CharClass, number>();

  constructor(flags: RegexFlags) {
    this.flags = flags;
  }

  emit(op: number, a = 0, b = 0): number {
    if (this.op.length >= MAX_PROGRAM_SIZE) {
      throw new LiveSqlValidationError("regular expression is too complex");
    }
    this.op.push(op);
    this.a.push(a);
    this.b.push(b);
    chargeEvalSteps(1);
    return this.op.length - 1;
  }

  compile(ast: Ast): void {
    // Repetitions that emit nothing (`(?:a{0}){255}`) do not grow the program, so count
    // visits too: nested ones would otherwise multiply into billions of them.
    if (++this.visits > MAX_COMPILE_VISITS) {
      throw new LiveSqlValidationError("regular expression is too complex");
    }
    if ((this.visits & 1023) === 0) chargeEvalSteps(1024);
    switch (ast.t) {
      case "empty":
        return;
      case "char": {
        if (this.flags.caseInsensitive) {
          const variants = caseVariants(ast.cp);
          if (variants.length > 1) {
            const ranges: number[] = [];
            for (const v of variants) ranges.push(v, v);
            this.classes.push(normalizeClass({ negated: false, ranges, tests: [] }));
            this.emit(OP_CLASS, this.classes.length - 1);
            return;
          }
        }
        this.emit(OP_CHAR, ast.cp);
        return;
      }
      case "any":
        this.emit(OP_ANY);
        return;
      case "class": {
        // A repeated class needs one table entry and one cache charge.
        let id = this.classIds.get(ast.cls);
        if (id === undefined) {
          id = this.classes.length;
          this.classes.push(this.flags.caseInsensitive ? foldClass(ast.cls) : ast.cls);
          this.classIds.set(ast.cls, id);
        }
        this.emit(OP_CLASS, id);
        return;
      }
      case "assert":
        this.emit(OP_ASSERT, ast.kind);
        return;
      case "group":
        // Only groups a replacement can name (\1..\9) are recorded, so a thread's
        // capture vector stays small however many groups the pattern has.
        if (ast.index > MAX_RECORDED_GROUP) {
          this.compile(ast.body);
          return;
        }
        this.emit(OP_SAVE, ast.index * 2);
        this.compile(ast.body);
        this.emit(OP_SAVE, ast.index * 2 + 1);
        return;
      case "cat":
        for (const item of ast.items) this.compile(item);
        return;
      case "alt": {
        const jumps: number[] = [];
        for (let i = 0; i < ast.items.length; i++) {
          if (i < ast.items.length - 1) {
            const split = this.emit(OP_SPLIT);
            this.a[split] = split + 1;
            this.compile(ast.items[i]!);
            jumps.push(this.emit(OP_JMP));
            this.b[split] = this.op.length;
          } else {
            this.compile(ast.items[i]!);
          }
        }
        for (const j of jumps) this.a[j] = this.op.length;
        return;
      }
      case "repeat":
        this.compileRepeat(ast.body, ast.min, ast.max, ast.greedy);
        return;
    }
  }

  private split(at: number, body: number, out: number, greedy: boolean): void {
    this.a[at] = greedy ? body : out;
    this.b[at] = greedy ? out : body;
  }

  private compileRepeat(body: Ast, min: number, max: number, greedy: boolean): void {
    // A body that emits no instructions matches only the empty string, and so does any
    // repetition of it.
    if (max === 0 || emitsNothing(body)) return;
    for (let i = 0; i < min; i++) this.compile(body);
    if (max === Infinity) {
      // L: split(body, out); body; jmp L
      const loop = this.emit(OP_SPLIT);
      this.compile(body);
      this.emit(OP_JMP, loop);
      this.split(loop, loop + 1, this.op.length, greedy);
      return;
    }
    // (max - min) optional copies, each nested in the previous one.
    const splits: number[] = [];
    for (let i = min; i < max; i++) {
      const s = this.emit(OP_SPLIT);
      splits.push(s);
      this.compile(body);
    }
    const out = this.op.length;
    for (const s of splits) this.split(s, s + 1, out, greedy);
  }
}

/** Whether compiling `ast` emits no instructions (it then matches only the empty string). */
function emitsNothing(ast: Ast): boolean {
  switch (ast.t) {
    case "empty":
      return true;
    case "group":
      return ast.index > MAX_RECORDED_GROUP && emitsNothing(ast.body);
    case "cat":
      return ast.items.every(emitsNothing);
    case "repeat":
      return ast.max === 0 || emitsNothing(ast.body);
    default:
      return false;
  }
}

const programCache = new Map<string, Program>();
const PROGRAM_CACHE_MAX = 256;
/**
 * Bytes that cached programs and their DFAs may keep between requests, all patterns
 * together. Each DFA grows with the subjects it reads, so a count of programs or of
 * states alone does not bound memory (#70): many distinct patterns would each keep a
 * large DFA after their queries are gone.
 */
const MAX_CACHED_REGEX_BYTES = 32 * 1024 * 1024;
/** Bytes one DFA may grow to before it starts over (with {@link MAX_DFA_STATES}). */
const MAX_DFA_BYTES = 4 * 1024 * 1024;
let cachedRegexBytes = 0;

/** Rough size of a compiled program, as retained in the cache. */
function programBytes(prog: Program): number {
  let n = 256 + prog.op.length * 28;
  for (const cls of prog.classes) n += 64 + cls.ranges.length * 8 + cls.tests.length * 16;
  return n;
}

function clearProgramCache(): void {
  for (const prog of programCache.values()) prog.cached = false;
  programCache.clear();
  cachedRegexBytes = 0;
}

/** Adds `bytes` retained by `prog` to the shared budget, emptying the cache past it. */
function chargeCachedRegexBytes(prog: Program, bytes: number): void {
  if (!prog.cached) return;
  cachedRegexBytes += bytes;
  if (cachedRegexBytes > MAX_CACHED_REGEX_BYTES) clearProgramCache();
}

/** Test hook: bytes the regex cache currently counts toward its shared budget. */
export function cachedRegexBytesForTesting(): { bytes: number; max: number; programs: number } {
  return { bytes: cachedRegexBytes, max: MAX_CACHED_REGEX_BYTES, programs: programCache.size };
}

function escapeLiteral(pattern: string): Ast {
  const items: Ast[] = Array.from(pattern, (c) => ({ t: "char", cp: c.codePointAt(0)! }) as Ast);
  return items.length === 0 ? { t: "empty" } : items.length === 1 ? items[0]! : { t: "cat", items };
}

function compileProgram(pattern: string, flags: RegexFlags): Program {
  const key = `${flags.caseInsensitive ? 1 : 0}${flags.dotExcludesNewline ? 1 : 0}${flags.lineAnchors ? 1 : 0}${flags.literal ? 1 : 0}:${pattern}`;
  const cached = programCache.get(key);
  if (cached) return cached;

  let ast: Ast;
  let groups = 0;
  if (flags.literal) {
    ast = escapeLiteral(pattern);
  } else {
    const parser = new Parser(pattern);
    ast = parser.parse();
    groups = parser.groupCount;
  }
  const c = new Compiler(flags);
  c.compile({ t: "group", index: 0, body: ast });
  c.emit(OP_MATCH);
  const program: Program = {
    op: c.op,
    a: c.a,
    b: c.b,
    classes: c.classes,
    slots: (Math.min(groups, MAX_RECORDED_GROUP) + 1) * 2,
    flags,
    shortest: greediness(ast) === false,
    dfa: null,
    cached: false,
  };
  const bytes = programBytes(program);
  if (pattern.length <= 4096 && bytes <= MAX_CACHED_REGEX_BYTES / 8) {
    if (
      programCache.size >= PROGRAM_CACHE_MAX ||
      cachedRegexBytes + bytes > MAX_CACHED_REGEX_BYTES
    ) {
      clearProgramCache();
    }
    programCache.set(key, program);
    program.cached = true;
    cachedRegexBytes += bytes;
  }
  return program;
}

// ---------------------------------------------------------------------------
// Pike VM
// ---------------------------------------------------------------------------

/** Code point at UTF-16 index `i`, or -1 past the end. */
function cpAt(s: string, i: number): number {
  return i < s.length ? s.codePointAt(i)! : -1;
}

/** Code point that ends just before UTF-16 index `i`, or -1 at the start. */
function cpBefore(s: string, i: number): number {
  if (i <= 0) return -1;
  const lo = s.charCodeAt(i - 1);
  if (lo >= 0xdc00 && lo <= 0xdfff && i >= 2) {
    const hi = s.charCodeAt(i - 2);
    if (hi >= 0xd800 && hi <= 0xdbff) return s.codePointAt(i - 2)!;
  }
  return lo;
}

function matchesChar(prog: Program, pc: number, cp: number): boolean {
  switch (prog.op[pc]) {
    case OP_CHAR:
      return prog.a[pc] === cp;
    case OP_ANY:
      return !(prog.flags.dotExcludesNewline && cp === 0x0a);
    case OP_CLASS: {
      const cls = prog.classes[prog.a[pc]!]!;
      if (cls.negated && prog.flags.dotExcludesNewline && cp === 0x0a) return false;
      // Case-insensitive classes were folded when compiled (`foldClass`): the subject
      // character is compared as it is, as PostgreSQL does.
      const hit = classHas(cls, cp);
      return cls.negated ? !hit : hit;
    }
    default:
      return false;
  }
}

interface ThreadList {
  pcs: number[];
  caps: Int32Array[];
}

/**
 * Finds the match of `prog` in `s` (leftmost, then longest or shortest as the RE
 * prefers), starting the search at UTF-16 index `from`. Returns the capture slots (UTF-16 indexes, -1 for a group that did not take
 * part), or null.
 */
function pikeSearch(prog: Program, s: string, from: number): Int32Array | null {
  const n = prog.op.length;
  const mark = new Int32Array(n).fill(-1);
  let generation = 0;
  let clist: ThreadList = { pcs: [], caps: [] };
  let nlist: ThreadList = { pcs: [], caps: [] };
  let matched: Int32Array | null = null;
  const stackPc: number[] = [];
  const stackCaps: Int32Array[] = [];
  let steps = 0;

  // Adds `pc` and everything reachable from it without consuming input, in priority order.
  const addThread = (list: ThreadList, pc0: number, caps0: Int32Array, i: number): void => {
    stackPc.push(pc0);
    stackCaps.push(caps0);
    while (stackPc.length > 0) {
      const pc = stackPc.pop()!;
      let caps = stackCaps.pop()!;
      if (mark[pc] === generation) continue;
      mark[pc] = generation;
      if (++steps >= 1024) {
        chargeEvalSteps(steps);
        steps = 0;
      }
      switch (prog.op[pc]) {
        case OP_JMP:
          stackPc.push(prog.a[pc]!);
          stackCaps.push(caps);
          break;
        case OP_SPLIT:
          stackPc.push(prog.b[pc]!, prog.a[pc]!);
          stackCaps.push(caps, caps);
          break;
        case OP_SAVE: {
          const slot = prog.a[pc]!;
          caps = caps.slice();
          caps[slot] = i;
          stackPc.push(pc + 1);
          stackCaps.push(caps);
          break;
        }
        case OP_ASSERT:
          if (assertionHoldsCtx(prog.a[pc]!, ctxBits(cpBefore(s, i)), ctxBits(cpAt(s, i)), prog.flags)) {
            stackPc.push(pc + 1);
            stackCaps.push(caps);
          }
          break;
        default:
          list.pcs.push(pc);
          list.caps.push(caps);
      }
    }
  };

  const freshCaps = (): Int32Array => new Int32Array(prog.slots).fill(-1);

  let i = from;
  for (;;) {
    if (matched === null) {
      // A new attempt starting here, behind every thread already queued for this
      // position (they started earlier, so they have priority). `generation` is still
      // the one those threads were queued under, so states they reached are skipped.
      addThread(clist, 0, freshCaps(), i);
    }
    const cp = cpAt(s, i);
    if (clist.pcs.length === 0 && (matched !== null || cp < 0)) break;
    const next = cp > 0xffff ? i + 2 : i + 1;
    generation++;
    nlist.pcs.length = 0;
    nlist.caps.length = 0;
    for (let t = 0; t < clist.pcs.length; t++) {
      const pc = clist.pcs[t]!;
      const caps = clist.caps[t]!;
      if (prog.op[pc] === OP_MATCH) {
        // PostgreSQL takes the leftmost match, then the longest (or, for a non-greedy
        // RE, the shortest) one starting there. A later step's match is longer.
        if (
          matched === null ||
          caps[0]! < matched[0]! ||
          (!prog.shortest && caps[0] === matched[0] && caps[1]! > matched[1]!)
        ) {
          matched = caps;
        }
        continue;
      }
      // Once a match is known, only threads that started at or before it can still win.
      if (matched !== null && (caps[0]! > matched[0]! || (prog.shortest && caps[0] === matched[0]))) {
        continue;
      }
      if (cp >= 0 && matchesChar(prog, pc, cp)) {
        addThread(nlist, pc + 1, caps, next);
      }
    }
    steps += clist.pcs.length;
    if (steps >= 1024) {
      chargeEvalSteps(steps);
      steps = 0;
    }
    if (cp < 0) break;
    const swap = clist;
    clist = nlist;
    nlist = swap;
    i = next;
  }
  chargeEvalSteps(steps);
  return matched;
}

// ---------------------------------------------------------------------------
// Lazy DFA (yes/no matching)
// ---------------------------------------------------------------------------
//
// `~` only needs to know whether there is a match, which is the common case (a WHERE
// filter over every row). The Pike VM above walks every live NFA state for every input
// character; this caches each set of states it reaches as a DFA state, so after warm-up
// a character costs one table lookup. States are built on demand and the cache is
// bounded, so the worst case is the Pike VM's: O(input x program) per string.
//
// Assertions (`^ $ \y \m ...`) depend on the characters around a position. A DFA state
// therefore holds the NFA states *before* their empty-width closure plus what kind of
// character came before; the closure is taken when the next character is known.

/** Context bits of the character before a position (or START), and after it (or END). */
const CTX_EDGE = 1; // start of text (before) or end of text (after)
const CTX_NEWLINE = 2;
const CTX_WORD = 4;

function ctxBits(cp: number): number {
  if (cp < 0) return CTX_EDGE;
  if (cp === 0x0a) return CTX_NEWLINE;
  return isWord(cp) ? CTX_WORD : 0;
}

interface DfaState {
  /** Sorted NFA program counters, before empty-width closure. */
  readonly pcs: Int32Array;
  readonly before: number;
  /** Transitions for ASCII input; `undefined` = not built yet. */
  ascii: (DfaState | undefined)[];
  other: Map<number, DfaState>;
  /** Accepts when the text ends here; `undefined` = not computed yet. */
  acceptsAtEnd: boolean | undefined;
}

/** Transition result meaning "a match was found while reading this character". */
const ACCEPT: DfaState = {
  pcs: new Int32Array(0),
  before: 0,
  ascii: [],
  other: new Map(),
  acceptsAtEnd: true,
};

interface DfaCache {
  states: Map<string, DfaState>;
  start: DfaState;
  mark: Int32Array;
  generation: number;
  /** Rough bytes held by the states and transitions, see {@link MAX_DFA_BYTES}. */
  bytes: number;
  /** Bytes of the start state, kept across resets. */
  startBytes: number;
}

/** Rough size of one DFA state: its key, program counters and ASCII transition table. */
function dfaStateBytes(key: string, pcs: number[]): number {
  // Keys are ASCII, so V8 stores them one byte per character.
  return 1300 + key.length + pcs.length * 4;
}

/** Rough size of one non-ASCII transition. */
const DFA_OTHER_EDGE_BYTES = 48;

const MAX_DFA_STATES = 2_000;

function newDfaCache(prog: Program): DfaCache {
  const cache: DfaCache = {
    states: new Map(),
    start: undefined as unknown as DfaState,
    mark: new Int32Array(prog.op.length).fill(-1),
    generation: 0,
    bytes: 0,
    startBytes: 0,
  };
  chargeCachedRegexBytes(prog, prog.op.length * 4);
  cache.start = internDfaState(prog, cache, [], CTX_EDGE);
  cache.startBytes = cache.bytes;
  return cache;
}

// Only the start state and the map retain the graph between calls. Drop
// those edges instead of allocating fresh transition tables for every state.
function resetDfaCache(prog: Program, cache: DfaCache): void {
  if (prog.cached) cachedRegexBytes -= cache.bytes - cache.startBytes;
  cache.bytes = cache.startBytes;
  const start = cache.start;
  start.ascii.fill(undefined);
  start.other.clear();
  cache.states.clear();
  cache.states.set(`${start.before}:${start.pcs.join(",")}`, start);
}

/** Test hook: states reachable from the start state of `pattern`'s cached DFA. */
export function reachableDfaStatesForTesting(pattern: string, caseInsensitive = false): number {
  const prog = compileProgram(pattern, {
    caseInsensitive,
    dotExcludesNewline: false,
    lineAnchors: false,
    literal: false,
    global: false,
  });
  const cache = prog.dfa;
  if (cache === null) return 0;
  const seen = new Set<DfaState>();
  const stack = [cache.start];
  while (stack.length > 0) {
    const state = stack.pop()!;
    if (seen.has(state) || state === ACCEPT) continue;
    seen.add(state);
    for (const next of state.ascii) if (next !== undefined) stack.push(next);
    for (const next of state.other.values()) stack.push(next);
  }
  return seen.size;
}

function internDfaState(prog: Program, cache: DfaCache, pcs: number[], before: number): DfaState {
  const key = `${before}:${pcs.join(",")}`;
  let state = cache.states.get(key);
  if (!state) {
    const bytes = dfaStateBytes(key, pcs);
    if (cache.states.size >= MAX_DFA_STATES || cache.bytes + bytes > MAX_DFA_BYTES) {
      resetDfaCache(prog, cache);
    }
    state = {
      pcs: Int32Array.from(pcs),
      before,
      ascii: new Array(128),
      other: new Map(),
      acceptsAtEnd: undefined,
    };
    cache.states.set(key, state);
    cache.bytes += bytes;
    chargeCachedRegexBytes(prog, bytes);
    chargeEvalSteps(prog.op.length);
  }
  return state;
}

function assertionHoldsCtx(kind: number, before: number, after: number, flags: RegexFlags): boolean {
  switch (kind) {
    case ASSERT_BOL:
      return before === CTX_EDGE || (flags.lineAnchors && before === CTX_NEWLINE);
    case ASSERT_EOL:
      return after === CTX_EDGE || (flags.lineAnchors && after === CTX_NEWLINE);
    case ASSERT_TEXT_START:
      return before === CTX_EDGE;
    case ASSERT_TEXT_END:
      return after === CTX_EDGE;
    default: {
      const w1 = before === CTX_WORD;
      const w2 = after === CTX_WORD;
      if (kind === ASSERT_WORD_BOUNDARY) return w1 !== w2;
      if (kind === ASSERT_NOT_WORD_BOUNDARY) return w1 === w2;
      if (kind === ASSERT_WORD_START) return !w1 && w2;
      return w1 && !w2;
    }
  }
}

/**
 * Empty-width closure of `state` (plus a fresh start at this position, which makes the
 * search unanchored), given the character after the position. Returns the consuming
 * states reached, or null when MATCH is reachable.
 */
function dfaClosure(prog: Program, cache: DfaCache, state: DfaState, after: number): number[] | null {
  const gen = ++cache.generation;
  const mark = cache.mark;
  const out: number[] = [];
  const stack: number[] = [0];
  for (let i = state.pcs.length - 1; i >= 0; i--) stack.push(state.pcs[i]!);
  while (stack.length > 0) {
    const pc = stack.pop()!;
    if (mark[pc] === gen) continue;
    mark[pc] = gen;
    switch (prog.op[pc]) {
      case OP_JMP:
        stack.push(prog.a[pc]!);
        break;
      case OP_SPLIT:
        stack.push(prog.b[pc]!, prog.a[pc]!);
        break;
      case OP_SAVE:
        stack.push(pc + 1);
        break;
      case OP_ASSERT:
        if (assertionHoldsCtx(prog.a[pc]!, state.before, after, prog.flags)) stack.push(pc + 1);
        break;
      case OP_MATCH:
        return null;
      default:
        out.push(pc);
    }
  }
  chargeEvalSteps(out.length + 1);
  return out;
}

function dfaStep(prog: Program, cache: DfaCache, state: DfaState, cp: number): DfaState {
  const closure = dfaClosure(prog, cache, state, ctxBits(cp));
  if (closure === null) return ACCEPT;
  const next: number[] = [];
  for (const pc of closure) {
    if (matchesChar(prog, pc, cp)) next.push(pc + 1);
  }
  next.sort((x, y) => x - y);
  return internDfaState(prog, cache, next, ctxBits(cp));
}

/** Whether `prog` matches anywhere in `s`. */
function dfaTest(prog: Program, s: string): boolean {
  let cache = prog.dfa;
  if (cache === null) {
    cache = newDfaCache(prog);
    prog.dfa = cache;
  }
  let state = cache.start;
  const len = s.length;
  let i = 0;
  let steps = 0;
  while (i < len) {
    let cp = s.charCodeAt(i);
    let next: DfaState | undefined;
    if (cp < 0x80) {
      next = state.ascii[cp];
      if (next === undefined) {
        next = dfaStep(prog, cache, state, cp);
        state.ascii[cp] = next;
      }
      i++;
    } else {
      cp = s.codePointAt(i)!;
      next = state.other.get(cp);
      if (next === undefined) {
        next = dfaStep(prog, cache, state, cp);
        // A new edge can reuse an existing state without going through its size check.
        if (state.other.size < 256 && cache.bytes + DFA_OTHER_EDGE_BYTES <= MAX_DFA_BYTES) {
          state.other.set(cp, next);
          cache.bytes += DFA_OTHER_EDGE_BYTES;
          chargeCachedRegexBytes(prog, DFA_OTHER_EDGE_BYTES);
        }
      }
      i += cp > 0xffff ? 2 : 1;
    }
    if (next === ACCEPT) {
      chargeEvalSteps(steps);
      return true;
    }
    state = next;
    if (++steps >= 4096) {
      chargeEvalSteps(steps);
      steps = 0;
    }
  }
  chargeEvalSteps(steps);
  if (state.acceptsAtEnd === undefined) {
    state.acceptsAtEnd = dfaClosure(prog, cache, state, CTX_EDGE) === null;
  }
  return state.acceptsAtEnd;
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/** `s ~ pattern` (and `~*` with `caseInsensitive`). */
export function regexTest(s: string, pattern: string, caseInsensitive: boolean): boolean {
  return runInEvalSlice(() => regexTestUnsliced(s, pattern, caseInsensitive));
}

function regexTestUnsliced(s: string, pattern: string, caseInsensitive: boolean): boolean {
  const flags: RegexFlags = {
    caseInsensitive,
    dotExcludesNewline: false,
    lineAnchors: false,
    literal: false,
    global: false,
  };
  const prog = compileProgram(pattern, flags);
  return dfaTest(prog, s);
}

/** PostgreSQL `regexp_replace(source, pattern, replacement [, flags])`. */
export function regexReplace(s: string, pattern: string, replacement: string, flagsRaw: string): string {
  // Leftmost-longest search restarts after every match and may scan the rest of the
  // input each time (`a|a*b` over "aaaa..."), which is quadratic; bound it in time even
  // on the WAL path.
  return runInEvalSlice(() => regexReplaceUnsliced(s, pattern, replacement, flagsRaw));
}

function regexReplaceUnsliced(
  s: string,
  pattern: string,
  replacement: string,
  flagsRaw: string
): string {
  const flags = parseRegexFlags(flagsRaw);
  const prog = compileProgram(pattern, flags);
  // Most rows usually do not match; the DFA answers that much faster than the VM.
  if (!dfaTest(prog, s)) return s;
  const parts = parseReplacement(replacement);
  const out: string[] = [];
  let outLen = 0;
  let copiedTo = 0;
  let from = 0;
  while (from <= s.length) {
    const caps = pikeSearch(prog, s, from);
    if (caps === null) break;
    const start = caps[0]!;
    const end = caps[1]!;
    // The result so far must fit in one value (checked before the piece is built; later
    // matches may shrink the rest, so the tail is checked once at the end). Only the new
    // piece counts as newly built.
    const pieceLen = start - copiedTo + expandedLength(parts, caps);
    checkValueSize(outLen + pieceLen, "regexp_replace()");
    chargeBuiltValue(pieceLen, "regexp_replace()");
    const piece = s.slice(copiedTo, start) + expandReplacement(parts, s, caps);
    outLen += piece.length;
    out.push(piece);
    copiedTo = end;
    if (!flags.global) break;
    if (end === start) {
      // An empty match: step over one character so the search moves on.
      if (end >= s.length) break;
      const cp = s.codePointAt(end)!;
      from = end + (cp > 0xffff ? 2 : 1);
    } else {
      from = end;
    }
  }
  const tail = s.slice(copiedTo);
  chargeBuiltValue(outLen + tail.length, "regexp_replace()");
  out.push(tail);
  return out.join("");
}

/**
 * Splits a replacement string into literal text and group references (`\1`..`\9`, with
 * `\&` as group 0), as PostgreSQL reads it. `\\` is a literal backslash.
 */
function parseReplacement(replacement: string): (string | number)[] {
  if (!replacement.includes("\\")) return [replacement];
  const parts: (string | number)[] = [];
  let lit = "";
  for (let i = 0; i < replacement.length; i++) {
    const ch = replacement[i]!;
    if (ch !== "\\" || i + 1 >= replacement.length) {
      lit += ch;
      continue;
    }
    const nx = replacement[i + 1]!;
    if ((nx >= "1" && nx <= "9") || nx === "&") {
      if (lit) parts.push(lit);
      lit = "";
      parts.push(nx === "&" ? 0 : nx.charCodeAt(0) - 0x30);
      i++;
    } else if (nx === "\\") {
      lit += "\\";
      i++;
    } else {
      lit += "\\";
    }
  }
  if (lit) parts.push(lit);
  return parts;
}

function groupSpan(caps: Int32Array, g: number): [number, number] | null {
  const so = caps[g * 2];
  const eo = caps[g * 2 + 1];
  return so !== undefined && eo !== undefined && so >= 0 && eo >= 0 ? [so, eo] : null;
}

/** Length of the expanded replacement, computed without building it. */
function expandedLength(parts: (string | number)[], caps: Int32Array): number {
  let n = 0;
  for (const part of parts) {
    if (typeof part === "string") n += part.length;
    else {
      const span = groupSpan(caps, part);
      if (span) n += span[1] - span[0];
    }
  }
  return n;
}

function expandReplacement(parts: (string | number)[], s: string, caps: Int32Array): string {
  let out = "";
  for (const part of parts) {
    if (typeof part === "string") out += part;
    else {
      const span = groupSpan(caps, part);
      if (span) out += s.slice(span[0], span[1]);
    }
  }
  return out;
}
