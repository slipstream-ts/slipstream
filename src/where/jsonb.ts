/**
 * jsonb equality and containment (`=`, `@>`, `<@`), as Postgres evaluates them.
 *
 * The evaluator holds a jsonb value as the text Postgres prints for it, so `j::text` is exact.
 * That text is not one-per-value in the way a date's is (numbers keep their scale: 1 and 1.0
 * are equal jsonb values with different texts), so comparisons decode it here. Numbers are
 * compared as numeric, never as doubles: 9007199254740993 is not 9007199254740992.
 *
 * Ordering (`<`, `>`, ...) is not implemented: the jsonb btree order has historical quirks that
 * aren't worth reproducing, so those clauses are refused when the shape is created.
 */

import { PgNumeric } from "./numeric.ts";

export type PgJson = null | boolean | string | PgNumeric | PgJson[] | Map<string, PgJson>;

const NUMBER_RE = /-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/y;
const WHITESPACE = new Set([0x20, 0x09, 0x0a, 0x0d]);

class JsonReader {
  private pos = 0;
  private readonly text: string;

  constructor(text: string) {
    this.text = text;
  }

  parse(): PgJson {
    const value = this.value();
    this.skipSpace();
    if (this.pos !== this.text.length) this.fail();
    return value;
  }

  private fail(): never {
    throw new Error(`invalid input syntax for type json at position ${this.pos}`);
  }

  private skipSpace(): void {
    while (WHITESPACE.has(this.text.charCodeAt(this.pos))) this.pos++;
  }

  private value(): PgJson {
    this.skipSpace();
    const text = this.text;
    const c = text.charCodeAt(this.pos);
    if (c === 0x7b /* { */) return this.object();
    if (c === 0x5b /* [ */) return this.array();
    if (c === 0x22 /* " */) return this.string();
    if (text.startsWith("true", this.pos)) return this.word(4, true);
    if (text.startsWith("false", this.pos)) return this.word(5, false);
    if (text.startsWith("null", this.pos)) return this.word(4, null);
    NUMBER_RE.lastIndex = this.pos;
    const m = NUMBER_RE.exec(text);
    if (!m) this.fail();
    this.pos += m[0].length;
    const n = PgNumeric.parse(m[0]);
    if (n === null) this.fail();
    return n;
  }

  private word<T extends PgJson>(length: number, value: T): T {
    this.pos += length;
    return value;
  }

  private string(): string {
    const text = this.text;
    const start = this.pos;
    let i = start + 1;
    let escaped = false;
    for (; ; i++) {
      if (i >= text.length) this.fail();
      const c = text.charCodeAt(i);
      if (c === 0x5c /* \ */) {
        escaped = true;
        i++;
      } else if (c === 0x22) {
        break;
      }
    }
    this.pos = i + 1;
    if (!escaped) {
      // Control characters must be escaped in JSON; JSON.parse checks that for the other path.
      const raw = text.slice(start + 1, i);
      // eslint-disable-next-line no-control-regex
      if (/[\u0000-\u001f]/.test(raw)) this.fail();
      return raw;
    }
    try {
      return JSON.parse(text.slice(start, i + 1)) as string;
    } catch {
      this.pos = start;
      this.fail();
    }
  }

  private array(): PgJson[] {
    this.pos++;
    const out: PgJson[] = [];
    this.skipSpace();
    if (this.text.charCodeAt(this.pos) === 0x5d /* ] */) {
      this.pos++;
      return out;
    }
    for (;;) {
      out.push(this.value());
      this.skipSpace();
      const c = this.text.charCodeAt(this.pos++);
      if (c === 0x5d) return out;
      if (c !== 0x2c /* , */) {
        this.pos--;
        this.fail();
      }
    }
  }

  private object(): Map<string, PgJson> {
    this.pos++;
    const out = new Map<string, PgJson>();
    this.skipSpace();
    if (this.text.charCodeAt(this.pos) === 0x7d /* } */) {
      this.pos++;
      return out;
    }
    for (;;) {
      this.skipSpace();
      if (this.text.charCodeAt(this.pos) !== 0x22) this.fail();
      const key = this.string();
      this.skipSpace();
      if (this.text.charCodeAt(this.pos++) !== 0x3a /* : */) {
        this.pos--;
        this.fail();
      }
      // jsonb keeps the last of duplicate keys
      out.set(key, this.value());
      this.skipSpace();
      const c = this.text.charCodeAt(this.pos++);
      if (c === 0x7d) return out;
      if (c !== 0x2c) {
        this.pos--;
        this.fail();
      }
    }
  }
}

/** Decodes jsonb text. Throws where Postgres would reject the input. */
export function parsePgJsonb(text: string): PgJson {
  try {
    return new JsonReader(text).parse();
  } catch (err) {
    if (err instanceof RangeError) {
      // Nesting deeper than the JS stack: fail the shape rather than answer wrongly.
      throw new Error("jsonb value is nested too deeply to evaluate in a where clause");
    }
    throw err;
  }
}

/** Small documents repeat (constants, enum-like values); large ones are not worth holding. */
const MEMO_MAX_TEXT = 512;
const MEMO_LIMIT = 1024;
const memo = new Map<string, PgJson>();

function decode(text: string): PgJson {
  if (text.length > MEMO_MAX_TEXT) return parsePgJsonb(text);
  let v = memo.get(text);
  if (v === undefined && !memo.has(text)) {
    v = parsePgJsonb(text);
    if (memo.size >= MEMO_LIMIT) memo.clear();
    memo.set(text, v);
  }
  return v as PgJson;
}

function isContainer(v: PgJson): v is PgJson[] | Map<string, PgJson> {
  return Array.isArray(v) || v instanceof Map;
}

/** equalsJsonbScalarValue: same scalar type and same value (numbers as numeric). */
function scalarEquals(a: PgJson, b: PgJson): boolean {
  if (a instanceof PgNumeric) return b instanceof PgNumeric && a.compare(b) === 0;
  return a === b;
}

function jsonEquals(a: PgJson, b: PgJson): boolean {
  if (Array.isArray(a)) {
    if (!Array.isArray(b) || a.length !== b.length) return false;
    for (let i = 0; i < a.length; i++) {
      if (!jsonEquals(a[i]!, b[i]!)) return false;
    }
    return true;
  }
  if (a instanceof Map) {
    if (!(b instanceof Map) || a.size !== b.size) return false;
    for (const [k, v] of a) {
      const other = b.get(k);
      if (other === undefined || !jsonEquals(v, other)) return false;
    }
    return true;
  }
  return !isContainer(b) && scalarEquals(a, b);
}

/** JsonbDeepContains for two containers. */
function deepContains(container: PgJson[] | Map<string, PgJson>, subset: PgJson[] | Map<string, PgJson>): boolean {
  if (Array.isArray(container)) {
    if (!Array.isArray(subset)) return false;
    for (const wanted of subset) {
      if (isContainer(wanted)) {
        // An object matches an object element, an array an array element, at any position.
        if (!container.some((el) => isContainer(el) && deepContains(el, wanted))) return false;
      } else if (!container.some((el) => !isContainer(el) && scalarEquals(el, wanted))) {
        return false;
      }
    }
    return true;
  }
  if (!(subset instanceof Map)) return false;
  for (const [key, wanted] of subset) {
    const have = container.get(key);
    if (have === undefined) return false;
    if (isContainer(wanted)) {
      if (!isContainer(have) || !deepContains(have, wanted)) return false;
    } else if (isContainer(have) || !scalarEquals(have, wanted)) {
      return false;
    }
  }
  return true;
}

/** `a = b` for two jsonb texts. */
export function pgJsonbEquals(a: string, b: string): boolean {
  return a === b || jsonEquals(decode(a), decode(b));
}

/** `container @> subset` for two jsonb texts. */
export function pgJsonbContains(container: string, subset: string): boolean {
  const c = decode(container);
  const s = decode(subset);
  const cIsContainer = isContainer(c);
  const sIsContainer = isContainer(s);
  if (cIsContainer && sIsContainer) return deepContains(c, s);
  // A scalar contains only an equal scalar; an array (not an object) contains a scalar that
  // is one of its elements. That exception exists at the top level only.
  if (!cIsContainer) return !sIsContainer && scalarEquals(c, s);
  return Array.isArray(c) && c.some((el) => !isContainer(el) && scalarEquals(el, s));
}
