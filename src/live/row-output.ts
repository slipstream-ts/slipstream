/** Keep stateless and incremental queries on the same row keys and wire values. */
import { JSON_NULL } from "../pg/oids.ts";
import { setOwn } from "../own-keys.ts";
import {
  canonicalValueKey,
  rowValueKey,
  SqlRowTuple,
  SqlTimestamp,
  type TupleValues,
} from "./sql-evaluator.ts";
import { PgNumeric, SqlFloat, SqlInterval, isUnreadableJsonText, sqlValueToJson } from "./sql-values.ts";

/** Deterministic 64-bit FNV-1a hex for stable live row keys. */
export function hashLiveRowKeyShort(s: string): string {
  let h1 = 0x811c9dc5;
  let h2 = 0x01000193;
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    h1 ^= c;
    h1 = Math.imul(h1, 0x01000193);
    h2 ^= c + (i & 0xff);
    h2 = Math.imul(h2, 0x85ebca6b);
  }
  return (
    (h1 >>> 0).toString(16).padStart(8, "0") +
    (h2 >>> 0).toString(16).padStart(8, "0")
  );
}

/**
 * With `exact`, numbers and JSON documents are left as the evaluator holds them: the caller
 * writes their text itself. A sync shape does, so that it sends `1.50` and
 * `{"id":9007199254740993}` as Postgres holds them, not a double's digits.
 */
export function normalizeOutputValue(
  val: unknown,
  isScalarJsonCol: boolean | "json" = false,
  forWire = false,
  exact = false
): unknown {
  if (val === null || val === undefined) return null;
  if (val === JSON_NULL) {
    return forWire && isScalarJsonCol ? "null" : null;
  }
  if (val instanceof SqlTimestamp) {
    return forWire && isScalarJsonCol ? JSON.stringify(val.raw) : val.raw;
  }
  if (forWire && isScalarJsonCol && typeof val === "string") {
    // A json value the engine could not read (it holds a number no numeric can hold) is
    // still the text Postgres sent: it goes out as it came.
    if (isScalarJsonCol === "json" && isUnreadableJsonText(val)) return val;
    return JSON.stringify(val);
  }
  if (exact) {
    if (typeof val !== "object" || val instanceof Date) return val;
    if (isScalarJsonCol) return val;
    if (Array.isArray(val)) {
      // An element that is a JSON null stays one: an array prints it as "null", not NULL.
      return val.map((el) => (el === JSON_NULL ? el : normalizeOutputValue(el, false, false, true)));
    }
    return val;
  }
  if (val instanceof SqlRowTuple) {
    return val.elements.map((el) => normalizeOutputValue(el, false, false));
  }
  if (
    typeof val === "bigint" ||
    typeof val === "number" ||
    val instanceof PgNumeric ||
    val instanceof SqlFloat ||
    val instanceof SqlInterval
  ) {
    // Exact numbers travel as JSON numbers while a double holds them, otherwise as text.
    return sqlValueToJson(val);
  }
  if (Array.isArray(val)) {
    return val.map((el) => normalizeOutputValue(el, false, false));
  }
  if (typeof val === "object" && !(val instanceof Date)) {
    const rec = val as Record<string, unknown>;
    let mutated = false;
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(rec)) {
      const norm = normalizeOutputValue(v, false, false);
      if (norm !== v) mutated = true;
      setOwn(out, k, norm);
    }
    return mutated ? out : val;
  }
  return val;
}

/**
 * The key of a tuple as a row: equal for two tuples only when every value also prints the
 * same (see `rowValueKey`). Use it where tuples are counted or tracked as rows, and
 * `canonicalTupleKey` where they are compared as SQL values.
 */
export function rowIdentityKey(tuple: TupleValues): string {
  let out = "[";
  for (let i = 0; i < tuple.length; i++) {
    if (i > 0) out += ",";
    out += rowValueKey(tuple[i]);
  }
  out += "]";
  return out;
}

export function canonicalTupleKey(tuple: TupleValues): string {
  let out = "[";
  for (let i = 0; i < tuple.length; i++) {
    if (i > 0) out += ",";
    out += canonicalValueKey(tuple[i]);
  }
  out += "]";
  return out;
}
