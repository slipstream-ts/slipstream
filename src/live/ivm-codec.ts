/**
 * Tagged JSON IVM codec, pure-JS 128-bit compact hashing, and prefix-free
 * order-preserving binary/hex sort-key encoder for SQLite B-tree IVM indexes.
 * Extracted from `src/live/sqlite-ivm-store.ts`.
 */

import type { SortBy } from "libpg-query";
import { JSON_NULL } from "../pg/oids.ts";
import {
  canonicalValueKey,
  evalSqlExpr,
  looksLikeTimestamp,
  normalizePgTimestamp,
  parsePgTimestampMicros,
  SqlRowTuple,
  SqlTimestamp,
  type EvalContext,
  type SqlTemporalKind,
  type TupleValues,
} from "./sql-evaluator.ts";

// ============================================================================
// 1. Zero-Copy Fast-Path IVM Codec & Pure-JS 128-Bit Compact Hashing
// ============================================================================

/**
 * Checks without allocating whether `val` can be serialized directly by native C++
 * `JSON.stringify(val)` with 100% canonical determinism and type fidelity.
 */
function needsTaggedEncoding(val: unknown): boolean {
  if (val === null) return false;
  const t = typeof val;
  if (t === "boolean" || t === "string") return false;
  if (t === "number") return !Number.isFinite(val as number);
  if (t !== "object") return true; // `bigint`, `undefined`, `symbol`, `function`

  if (Array.isArray(val)) {
    for (let i = 0; i < val.length; i++) {
      if (needsTaggedEncoding(val[i])) return true;
    }
    return false;
  }

  if (Object.getPrototypeOf(val) !== Object.prototype) {
    return true; // `Date`, `SqlRowTuple`, `Set`, etc.
  }

  const rec = val as Record<string, unknown>;
  const keys = Object.keys(rec);
  for (let i = 0; i < keys.length; i++) {
    const k = keys[i]!;
    if (k === "$ivm") return true;
    if (i > 0 && keys[i - 1]! > k) return true; // Unsorted keys need canonical sorting
    if (needsTaggedEncoding(rec[k])) return true;
  }
  return false;
}

function toTaggedJsonValue(val: unknown): unknown {
  if (val === null) return null;
  if (val === JSON_NULL) return { $ivm: "jn" };
  if (val === undefined) return { $ivm: "u" };
  if (typeof val === "boolean" || typeof val === "string") return val;
  if (typeof val === "number") {
    if (Number.isNaN(val)) return { $ivm: "num", v: "NaN" };
    if (val === Number.POSITIVE_INFINITY) return { $ivm: "num", v: "Inf" };
    if (val === Number.NEGATIVE_INFINITY) return { $ivm: "num", v: "-Inf" };
    return Object.is(val, -0) ? 0 : val;
  }
  if (typeof val === "bigint") {
    return { $ivm: "bi", v: val.toString(10) };
  }
  if (val instanceof Date) {
    const t = val.getTime();
    return { $ivm: "dt", v: Number.isNaN(t) ? "NaN" : t };
  }
  if (val instanceof Uint8Array) {
    const isBuf = typeof Buffer !== "undefined" && Buffer.isBuffer(val);
    const b64 = Buffer.from(val.buffer, val.byteOffset, val.byteLength).toString(
      "base64"
    );
    return { $ivm: isBuf ? "buf" : "u8", v: b64 };
  }
  if (val instanceof SqlTimestamp) {
    return {
      $ivm: "ts",
      raw: val.raw,
      m: val.micros.toString(10),
      k: val.kind,
    };
  }
  if (val instanceof SqlRowTuple) {
    return { $ivm: "rt", e: val.elements.map(toTaggedJsonValue) };
  }
  if (val instanceof Set) {
    const encodedElems = [...val].map((item) => ({
      raw: toTaggedJsonValue(item),
      sort: canonicalValueKey(item),
    }));
    encodedElems.sort((a, b) =>
      a.sort < b.sort ? -1 : a.sort > b.sort ? 1 : 0
    );
    return { $ivm: "set", e: encodedElems.map((x) => x.raw) };
  }
  if (Array.isArray(val)) {
    return val.map(toTaggedJsonValue);
  }
  if (typeof val === "object") {
    const rec = val as Record<string, unknown>;
    const sortedKeys = Object.keys(rec).sort();
    const out: Record<string, unknown> = {};
    for (const k of sortedKeys) {
      out[k] = toTaggedJsonValue(rec[k]);
    }
    if ("$ivm" in rec) {
      return { $ivm: "esc", o: out };
    }
    return out;
  }
  return String(val);
}

function fromTaggedJsonValue(raw: unknown): unknown {
  if (raw === null || typeof raw !== "object") return raw;
  if (Array.isArray(raw)) {
    return raw.map(fromTaggedJsonValue);
  }
  const rec = raw as Record<string, unknown>;
  if (typeof rec.$ivm === "string") {
    switch (rec.$ivm) {
      case "u":
        return undefined;
      case "jn":
        return JSON_NULL;
      case "bi":
        return BigInt(rec.v as string);
      case "num":
        if (rec.v === "NaN") return Number.NaN;
        if (rec.v === "Inf") return Number.POSITIVE_INFINITY;
        return Number.NEGATIVE_INFINITY;
      case "dt":
        return new Date(rec.v === "NaN" ? Number.NaN : (rec.v as number));
      case "buf":
        return Buffer.from((rec.v as string) ?? "", "base64");
      case "u8": {
        const b = Buffer.from((rec.v as string) ?? "", "base64");
        return new Uint8Array(b.buffer, b.byteOffset, b.byteLength);
      }
      case "ts":
        return new SqlTimestamp(
          String(rec.raw ?? ""),
          BigInt(String(rec.m ?? "0")),
          (rec.k as SqlTemporalKind | undefined) ?? "timestamptz"
        );
      case "rt":
        return new SqlRowTuple(
          Array.isArray(rec.e) ? rec.e.map(fromTaggedJsonValue) : []
        );
      case "set":
        return new Set(
          Array.isArray(rec.e) ? rec.e.map(fromTaggedJsonValue) : []
        );
      case "esc": {
        const inner = (rec.o ?? {}) as Record<string, unknown>;
        const out: Record<string, unknown> = {};
        for (const [k, v] of Object.entries(inner)) {
          out[k] = fromTaggedJsonValue(v);
        }
        return out;
      }
    }
  }
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(rec)) {
    out[k] = fromTaggedJsonValue(v);
  }
  return out;
}

export function encodeIvmValue(val: unknown): string {
  if (!needsTaggedEncoding(val)) {
    return JSON.stringify(val);
  }
  return JSON.stringify(toTaggedJsonValue(val));
}

export function decodeIvmValue<T = unknown>(json: string): T {
  if (!json.includes('"$ivm"')) {
    return JSON.parse(json) as T;
  }
  return fromTaggedJsonValue(JSON.parse(json)) as T;
}

/**
 * Pure-JS 128-bit 4-lane Murmur/FNV hash for large encoded tuples (> 128 chars),
 * avoiding OpenSSL `crypto.createHash` C++ context allocations on the hot path.
 */
export function computeCompactValHash(encodedJson: string): string {
  const len = encodedJson.length;
  if (len <= 128) {
    return encodedJson;
  }
  let h1 = 0x811c9dc5 ^ len;
  let h2 = 0x9e3779b9 ^ len;
  let h3 = 0x85ebca6b ^ len;
  let h4 = 0xc2b2ae35 ^ len;
  for (let i = 0; i < len; i++) {
    const c = encodedJson.charCodeAt(i);
    h1 = Math.imul(h1 ^ c, 0x01000193);
    h2 = Math.imul(h2 ^ (c + i), 0x85ebca6b);
    h3 = Math.imul(h3 ^ (c << 3), 0xc2b2ae35);
    h4 = Math.imul(h4 ^ (c ^ (i * 31)), 0x27d4eb2f);
  }
  h1 ^= h1 >>> 16;
  h2 ^= h2 >>> 15;
  h3 ^= h3 >>> 13;
  h4 ^= h4 >>> 16;
  return (
    "H:" +
    (h1 >>> 0).toString(36) +
    "_" +
    (h2 >>> 0).toString(36) +
    "_" +
    (h3 >>> 0).toString(36) +
    "_" +
    (h4 >>> 0).toString(36) +
    "_" +
    len.toString(36)
  );
}

export function encodeIndexKey(key: unknown): string {
  if (typeof key === "string") return `s:${key}`;
  if (typeof key === "number") {
    return `n:${Object.is(key, -0) ? 0 : key}`;
  }
  return `k:${encodeIvmValue(key)}`;
}

// ============================================================================
// 2. Prefix-Free Order-Preserving Sort Key Encoder (Hex String for SQLite B-Tree)
// ============================================================================

const FLOAT_BUF = new ArrayBuffer(8);
const FLOAT_VIEW = new DataView(FLOAT_BUF);
const FLOAT_BYTES = new Uint8Array(FLOAT_BUF);

function pushOrderPreservingFloat64(out: number[], num: number): void {
  if (Number.isNaN(num)) {
    // PostgreSQL IEEE-754 float ordering places `NaN > +Infinity` (`0xfff0...`)
    out.push(0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff);
    return;
  }
  const normalized = num === 0 ? 0 : num;
  FLOAT_VIEW.setFloat64(0, normalized, false); // big-endian
  if ((FLOAT_BYTES[0]! & 0x80) !== 0) {
    for (let i = 0; i < 8; i++) out.push(FLOAT_BYTES[i]! ^ 0xff);
  } else {
    out.push(FLOAT_BYTES[0]! ^ 0x80);
    for (let i = 1; i < 8; i++) out.push(FLOAT_BYTES[i]!);
  }
}

function encodePositiveRealAtLeastOne(
  out: number[],
  intPart: bigint,
  fracPart: number
): void {
  const magBytes: number[] = [];
  let rem = intPart;
  while (rem > 0n) {
    magBytes.push(Number(rem & 0xffn));
    rem >>= 8n;
  }
  magBytes.reverse();
  const len = magBytes.length;
  if (len < 0xff) {
    out.push(len);
  } else {
    out.push(
      0xff,
      (len >>> 24) & 0xff,
      (len >>> 16) & 0xff,
      (len >>> 8) & 0xff,
      len & 0xff
    );
  }
  for (let i = 0; i < len; i++) {
    out.push(magBytes[i]!);
  }
  pushOrderPreservingFloat64(out, fracPart);
}

/**
 * Prefix-free arbitrary-precision `(number | bigint)` real-line encoder matching
 * `compareNumbersOrBigInts` across `-Infinity`, arbitrary-width negative `BigInt`s
 * (`< -2^63`), floats `<= -1`, sub-unit floats `(-1, 1)`, floats `>= 1`,
 * arbitrary-width positive `BigInt`s (`> 2^63`), `+Infinity`, and `NaN`.
 */
function pushOrderPreservingNumericValue(
  out: number[],
  val: number | bigint
): void {
  if (typeof val === "number") {
    if (Number.isNaN(val)) {
      out.push(0x05);
      return;
    }
    if (val === Number.POSITIVE_INFINITY) {
      out.push(0x04);
      return;
    }
    if (val === Number.NEGATIVE_INFINITY) {
      out.push(0x00);
      return;
    }
    if (val > -1 && val < 1) {
      out.push(0x02);
      pushOrderPreservingFloat64(out, val);
      return;
    }
    if (val >= 1) {
      const trunc = Math.trunc(val);
      out.push(0x03);
      encodePositiveRealAtLeastOne(out, BigInt(trunc), val - trunc);
      return;
    }
    const absVal = -val;
    const absTrunc = Math.trunc(absVal);
    out.push(0x01);
    const mag: number[] = [];
    encodePositiveRealAtLeastOne(mag, BigInt(absTrunc), absVal - absTrunc);
    for (let i = 0; i < mag.length; i++) {
      out.push(mag[i]! ^ 0xff);
    }
    return;
  }

  if (val === 0n) {
    out.push(0x02);
    pushOrderPreservingFloat64(out, 0);
    return;
  }
  if (val >= 1n) {
    out.push(0x03);
    encodePositiveRealAtLeastOne(out, val, 0);
    return;
  }
  out.push(0x01);
  const mag: number[] = [];
  encodePositiveRealAtLeastOne(mag, -val, 0);
  for (let i = 0; i < mag.length; i++) {
    out.push(mag[i]! ^ 0xff);
  }
}

function pushOrderPreservingUtf16(out: number[], str: string): void {
  for (let i = 0; i < str.length; i++) {
    const u = str.charCodeAt(i);
    if (u === 0) {
      out.push(0x00, 0x00, 0x01);
    } else {
      out.push((u >> 8) & 0xff, u & 0xff);
    }
  }
  out.push(0x00, 0x00, 0x00);
}

type TemporalEncodingMode = "none" | "iso-heuristic" | "pg-temporal";

const PG_TEMPORAL_BIAS_72 = 1n << 71n;
const PG_TEMPORAL_MIN_72 = -PG_TEMPORAL_BIAS_72;
const PG_TEMPORAL_MAX_72 = PG_TEMPORAL_BIAS_72 - 1n;

/**
 * Exact proleptic Gregorian days since `1970-01-01` (Howard Hinnant's civil-to-days algorithm),
 * covering PostgreSQL's entire `4713 BC .. 5874897 AD` `date` and `timestamp`/`timestamptz` range
 * without JavaScript `Date` (`±275,760 AD`) overflow or floating-point precision loss.
 */
function prolepticGregorianDaysFromEpoch(
  year: bigint,
  month: bigint,
  day: bigint
): bigint {
  const y = month <= 2n ? year - 1n : year;
  const era = y >= 0n ? y / 400n : (y - 399n) / 400n;
  const yoe = y - era * 400n; // [0, 399]
  const mAdj = month > 2n ? month - 3n : month + 9n; // [0, 11] (Mar=0 .. Feb=11)
  const doy = (153n * mAdj + 2n) / 5n + day - 1n; // [0, 365]
  const doe = yoe * 365n + yoe / 4n - yoe / 100n + doy; // [0, 146096]
  return era * 146097n + doe - 719468n;
}

function pushOrderPreservingTemporalMicros72(
  out: number[],
  utcMicros: bigint
): void {
  const clamped =
    utcMicros < PG_TEMPORAL_MIN_72
      ? PG_TEMPORAL_MIN_72
      : utcMicros > PG_TEMPORAL_MAX_72
        ? PG_TEMPORAL_MAX_72
        : utcMicros;
  const biased = clamped + PG_TEMPORAL_BIAS_72;
  for (let shift = 64n; shift >= 0n; shift -= 8n) {
    out.push(Number((biased >> shift) & 0xffn));
  }
}

function parsePgTemporalEpochMicros(raw: string): bigint | null {
  const s = raw.trim();
  const m =
    /^(\d{1,8})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(Z|[+-]\d{2}(?::?\d{2}(?::?\d{2})?)?)?)?(?:\s+(BC|AD))?$/i.exec(
      s
    );
  if (!m) return null;

  const rawYear = BigInt(m[1]!);
  const monthNum = Number(m[2]);
  const dayNum = Number(m[3]);
  if (monthNum < 1 || monthNum > 12 || dayNum < 1 || dayNum > 31) return null;

  const hh = m[4] !== undefined ? BigInt(m[4]) : 0n;
  const mm = m[5] !== undefined ? BigInt(m[5]) : 0n;
  const ss = m[6] !== undefined ? BigInt(m[6]) : 0n;
  const frac6 = (m[7] ?? "").padEnd(6, "0").slice(0, 6);
  const fracMicros = BigInt(frac6);
  const era = m[9]?.toUpperCase();
  if (era === "BC" && rawYear <= 0n) return null;
  const astroYear = era === "BC" ? 1n - rawYear : rawYear;

  const days = prolepticGregorianDaysFromEpoch(
    astroYear,
    BigInt(monthNum),
    BigInt(dayNum)
  );
  let utcMicros =
    days * 86_400_000_000n +
    (hh * 3600n + mm * 60n + ss) * 1_000_000n +
    fracMicros;

  const tz = m[8];
  if (tz && tz !== "Z" && tz !== "z") {
    const sign = tz[0] === "-" ? -1n : 1n;
    const digits = tz.slice(1).replace(/:/g, "");
    const tzH = BigInt(digits.slice(0, 2) || "0");
    const tzM = BigInt(digits.slice(2, 4) || "0");
    const tzS = BigInt(digits.slice(4, 6) || "0");
    utcMicros -= sign * ((tzH * 3600n + tzM * 60n + tzS) * 1_000_000n);
  }

  return utcMicros;
}

function encodeNonNullValuePrefixFree(
  out: number[],
  val: unknown,
  temporalMode: TemporalEncodingMode = "iso-heuristic"
): void {
  if (typeof val === "boolean") {
    out.push(0x10, val ? 0x01 : 0x00);
    return;
  }
  if (typeof val === "number" || typeof val === "bigint") {
    out.push(0x20);
    pushOrderPreservingNumericValue(out, val);
    return;
  }
  if (val instanceof SqlTimestamp) {
    const lower = val.raw.trim().toLowerCase();
    if (lower === "-infinity") {
      out.push(0x28, 0x00);
      pushOrderPreservingUtf16(out, "");
      return;
    }
    if (lower === "infinity" || lower === "+infinity") {
      out.push(0x28, 0x02);
      pushOrderPreservingUtf16(out, "");
      return;
    }
    out.push(0x28, 0x01);
    pushOrderPreservingTemporalMicros72(out, val.micros);
    pushOrderPreservingUtf16(out, "");
    return;
  }
  if (val instanceof Date) {
    const ms = val.getTime();
    if (Number.isNaN(ms)) {
      out.push(0x28, 0x03);
      pushOrderPreservingUtf16(out, "");
      return;
    }
    out.push(0x28, 0x01);
    pushOrderPreservingTemporalMicros72(out, BigInt(Math.trunc(ms)) * 1000n);
    pushOrderPreservingUtf16(out, "");
    return;
  }
  if (typeof val === "string") {
    if (temporalMode === "pg-temporal") {
      const lower = val.trim().toLowerCase();
      if (lower === "-infinity") {
        out.push(0x28, 0x00);
        pushOrderPreservingUtf16(out, "");
        return;
      }
      if (lower === "infinity" || lower === "+infinity") {
        out.push(0x28, 0x02);
        pushOrderPreservingUtf16(out, "");
        return;
      }
      const utcMicros =
        parsePgTemporalEpochMicros(val) ?? parsePgTimestampMicros(val)?.micros ?? null;
      if (utcMicros !== null) {
        out.push(0x28, 0x01);
        pushOrderPreservingTemporalMicros72(out, utcMicros);
        pushOrderPreservingUtf16(out, "");
        return;
      }
    }
    out.push(0x30);
    pushOrderPreservingUtf16(out, val);
    return;
  }
  if (val instanceof SqlRowTuple) {
    out.push(0x38);
    for (const el of val.elements) {
      out.push(0x01);
      if (el === null || el === undefined) {
        out.push(0x02);
      } else {
        out.push(0x01);
        encodeNonNullValuePrefixFree(out, el, temporalMode);
      }
    }
    out.push(0x00);
    return;
  }
  if (Array.isArray(val)) {
    out.push(0x40);
    for (const el of val) {
      out.push(0x01);
      if (el === null || el === undefined) {
        out.push(0x02);
      } else {
        out.push(0x01);
        encodeNonNullValuePrefixFree(out, el, temporalMode);
      }
    }
    out.push(0x00);
    return;
  }
  out.push(0x50);
  pushOrderPreservingUtf16(out, canonicalValueKey(val));
}

const HEX_TABLE: string[] = Array.from({ length: 256 }, (_, i) =>
  i.toString(16).padStart(2, "0")
);

function bytesToHex(bytes: readonly number[]): string {
  let s = "";
  for (let i = 0; i < bytes.length; i++) {
    s += HEX_TABLE[bytes[i]!]!;
  }
  return s;
}

export function encodeSortKeyHex(
  sortSpecs: readonly SortBy[],
  tuple: TupleValues,
  ctx: EvalContext,
  canonicalTieBreakKey: string
): string {
  const out: number[] = [];

  for (const s of sortSpecs) {
    const dir: "asc" | "desc" =
      s.sortby_dir === "SORTBY_DESC" ? "desc" : "asc";
    const effectiveNulls: "first" | "last" =
      s.sortby_nulls === "SORTBY_NULLS_FIRST"
        ? "first"
        : s.sortby_nulls === "SORTBY_NULLS_LAST"
          ? "last"
          : dir === "asc"
            ? "last"
            : "first";

    const v = evalSqlExpr(s.node, tuple, ctx);
    if (v === null || v === undefined) {
      out.push(effectiveNulls === "first" ? 0x00 : 0x02);
      continue;
    }

    out.push(0x01);
    const compBytes: number[] = [];
    encodeNonNullValuePrefixFree(compBytes, v);
    if (dir === "desc") {
      for (let i = 0; i < compBytes.length; i++) {
        out.push(compBytes[i]! ^ 0xff);
      }
    } else {
      for (let i = 0; i < compBytes.length; i++) {
        out.push(compBytes[i]!);
      }
    }
  }

  pushOrderPreservingUtf16(out, canonicalTieBreakKey);
  return bytesToHex(out);
}

/**
 * Prefix-free order-preserving sort key for a single non-null scalar value,
 * enabling `O(log U)` `MIN(x)` (`isDesc=false`) and `MAX(x)` (`isDesc=true`)
 * lookups in SQLite's `WITHOUT ROWID` `ivm_topk_entries` B-tree.
 */
export function encodeScalarExtremaSortKeyHex(
  val: unknown,
  isDesc: boolean,
  temporalStrings = false
): string {
  const compBytes: number[] = [];
  encodeNonNullValuePrefixFree(
    compBytes,
    val,
    temporalStrings ? "pg-temporal" : "none"
  );
  if (isDesc) {
    for (let i = 0; i < compBytes.length; i++) {
      compBytes[i] = compBytes[i]! ^ 0xff;
    }
  }
  return bytesToHex(compBytes);
}
