/** Keep stateless and incremental queries on the same row keys and wire values. */
import { JSON_NULL } from "../pg/oids.ts";
import { setOwn } from "../own-keys.ts";
import { canonicalValueKey, SqlRowTuple, SqlTimestamp, type TupleValues } from "./sql-evaluator.ts";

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

export function normalizeOutputValue(
  val: unknown,
  isScalarJsonCol = false,
  forWire = false
): unknown {
  if (val === null || val === undefined) return null;
  if (val === JSON_NULL) {
    return forWire && isScalarJsonCol ? "null" : null;
  }
  if (val instanceof SqlTimestamp) {
    return forWire && isScalarJsonCol ? JSON.stringify(val.raw) : val.raw;
  }
  if (forWire && isScalarJsonCol && typeof val === "string") {
    return JSON.stringify(val);
  }
  if (val instanceof SqlRowTuple) {
    return val.elements.map((el) => normalizeOutputValue(el, false, false));
  }
  if (typeof val === "bigint") {
    const asNum = Number(val);
    return Number.isSafeInteger(asNum) ? asNum : val.toString(10);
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

export function canonicalTupleKey(tuple: TupleValues): string {
  let out = "[";
  for (let i = 0; i < tuple.length; i++) {
    if (i > 0) out += ",";
    out += canonicalValueKey(tuple[i]);
  }
  out += "]";
  return out;
}
