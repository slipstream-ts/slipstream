/**
 * jsonb equality and containment (`=`, `@>`, `<@`), as Postgres evaluates them.
 *
 * The evaluator holds a jsonb value as the text Postgres prints for it, so `j::text` is exact.
 * That text is not one-per-value in the way a date's is (numbers keep their scale: 1 and 1.0
 * are equal jsonb values with different texts), so comparisons decode it here. Numbers are
 * compared as numeric, never as doubles: 9007199254740993 is not 9007199254740992.
 *
 * WHERE inequalities remain unsupported. Materialized subset sorting uses the comparator below.
 */

import { PgNumeric, compareCodePoints } from "./numeric.ts";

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

// Postgres compares objects in storage order (shorter UTF-8 keys first),
// then compares key/value pairs lexically. Empty top-level arrays precede
// scalars because Postgres stores a top-level scalar as a one-item array.
export function jsonbSortKey(raw: unknown): PgJson {
  // Prepare object storage order once per row, outside Array.sort.
  return prepare(decode(typeof raw === "string" ? raw : JSON.stringify(raw)));
}

function prepare(value: PgJson): PgJson {
  if (Array.isArray(value)) return value.map(prepare);
  if (!(value instanceof Map)) return value;
  const ordered = new Map<string, PgJson>();
  for (const key of [...value.keys()].sort(storageOrder)) {
    ordered.set(key, prepare(value.get(key)!));
  }
  return ordered;
}

function jsonbRank(value: PgJson, root: boolean): number {
  if (Array.isArray(value)) return root && !value.length ? -1 : 4;
  if (value === null) return 0;
  if (typeof value === "string") return 1;
  if (value instanceof PgNumeric) return 2;
  if (typeof value === "boolean") return 3;
  return 5;
}

function storageOrder(a: string, b: string): number {
  return Buffer.byteLength(a) - Buffer.byteLength(b) || compareCodePoints(a, b);
}

export function compareJsonb(a: PgJson, b: PgJson, root = true): number {
  if (a === b) return 0;
  const rank = jsonbRank(a, root) - jsonbRank(b, root);
  if (rank) return rank;
  if (typeof a === "string" && typeof b === "string") return compareCodePoints(a, b);
  if (a instanceof PgNumeric && b instanceof PgNumeric) return a.compare(b);
  if (Array.isArray(a) && Array.isArray(b)) {
    if (a.length !== b.length) return a.length - b.length;
    for (let i = 0; i < a.length; i++) {
      const cmp = compareJsonb(a[i]!, b[i]!, false);
      if (cmp) return cmp;
    }
    return 0;
  }
  if (a instanceof Map && b instanceof Map) {
    if (a.size !== b.size) return a.size - b.size;
    const right = b.entries();
    for (const [x, value] of a) {
      const [y, other] = right.next().value!;
      const cmp = compareCodePoints(x, y) || compareJsonb(value, other, false);
      if (cmp) return cmp;
    }
    return 0;
  }
  return Number(a) - Number(b);
}
