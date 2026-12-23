/**
 * `SqliteIvmStateStore` & SQLite-Backed DBSP Operators (`node:sqlite` `DatabaseSync`).
 *
 * Moves stateful Incremental View Maintenance (IVM) operator indexes out of V8 JS `Map`s
 * into native C++ SQLite `WITHOUT ROWID` B-trees (paged to disk or off-heap `:memory:`):
 * - Zero-copy C++ `JSON.stringify`/`JSON.parse` fast-path codec + pure-JS 128-bit compact hashing
 * - Counts read first and then written with `INSERT ... ON CONFLICT DO UPDATE`. Not `RETURNING`:
 *   it makes SQLite open a statement journal, and closing one inside a savepoint walks the whole
 *   in-memory savepoint journal, so each row would cost more the more the commit has written
 * - **True `O(1)` Algebraic Ring Group-By (`ivm_group_acc`)** for `COUNT`, `SUM`, `AVG`,
 *   `BOOL_AND`/`EVERY`, `BOOL_OR` (1 accumulator row per group instead of storing/scanning `N` input rows!)
 * - **True `O(1)` Integer-Counter `EXISTS` Summary** (`createSqliteExistsSummaryOperator`)
 * - `sqliteJoin` (`inner` | `left` | `right` | `full` | `anti`) — `O(|Δ| log N)` B-tree point seeks
 * - `sqliteReduce` (general fallback for `MIN`/`MAX`/`ARRAY_AGG`/`STRING_AGG`/`DISTINCT` aggregates, windows, recursive CTEs)
 * - `sqliteDistinct` (`SELECT DISTINCT`, Neumann-Kemper correlation domains)
 * - `sqliteTopK` (`ORDER BY ... LIMIT ... OFFSET` via prefix-free order-preserving sort keys)
 * - `ivm_output_entries` (consolidated output Z-set multiset)
 * - `ivm_base_rows` (1-query PK upsert/delete for TOAST completion & `TRUNCATE` retraction)
 * - `ivm_query_state` (persisted table fences & LSN enabling **zero-resnapshot instant restarts**)
 */

// @ts-ignore - `node:sqlite` is built into Node.js 24+ and Bun 1.4+
import { DatabaseSync, type StatementSync } from "node:sqlite";
import type { SharedSqliteDatabase } from "../storage/sqlite.ts";
import { preparePrivateDatabaseFile } from "../storage/private-file.ts";
import {
  MultiSet,
  type IStreamBuilder,
  type KeyValue,
  type PipedOperator,
} from "@tanstack/db-ivm";
import type { FuncCall, Node, SortBy } from "libpg-query";
import { JSON_NULL } from "../pg/oids.ts";
import { hasOwn, setOwn } from "../own-keys.ts";
import { formatPgSnapshotWire } from "../pg/xid.ts";
import { chargeEvalSteps } from "./eval-limits.ts";
import type {
  PgSnapshot,
  PostgresSnapshotWire,
  RelationInfo,
  RowData,
} from "../types.ts";
import {
  decodeAConst,
  extractPgString,
  extractQualifiedNameLast,
  extractStringList,
} from "./pg-ast.ts";
import {
  canonicalValueKey,
  EMPTY_EXISTS_SUBLINK,
  evalSqlExpr,
  evalOutputExpr,
  padShapeOf,
  extremaKeepsPadding,
  stringKindOf,
  arrayStringKind,
  evalSqlPredicate,
  looksLikeTimestamp,
  normalizePgTimestamp,
  parsePgTimestampMicros,
  RowLayout,
  SqlRowTuple,
  SqlTimestamp,
  type EvalContext,
  type SqlTemporalKind,
  type SublinkRuntimeValue,
  type TupleValues,
} from "./sql-evaluator.ts";

// ============================================================================
// 1. Zero-Copy Fast-Path IVM Codec & Pure-JS 128-Bit Compact Hashing
// ============================================================================

/**
 * Checks without allocating whether `val` can be serialized directly by native C++
 * `JSON.stringify(val)` with 100% canonical determinism and type fidelity.
 */
function needsTaggedEncoding(val: unknown, canonicalKeys = true): boolean {
  if (val === null) return false;
  const t = typeof val;
  if (t === "boolean" || t === "string") return false;
  if (t === "number") return !Number.isFinite(val as number);
  if (t !== "object") return true; // `bigint`, `undefined`, `symbol`, `function`

  if (Array.isArray(val)) {
    for (let i = 0; i < val.length; i++) {
      if (needsTaggedEncoding(val[i], canonicalKeys)) return true;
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
    if (canonicalKeys && i > 0 && keys[i - 1]! > k) return true; // Unsorted keys need canonical sorting
    if (needsTaggedEncoding(rec[k], canonicalKeys)) return true;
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
    return { $ivm: "rt", e: val.elements.map(toTaggedJsonValue), fields: val.bpcharFields };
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
      setOwn(out, k, toTaggedJsonValue(rec[k]));
    }
    if (hasOwn(rec, "$ivm")) {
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
          Array.isArray(rec.e) ? rec.e.map(fromTaggedJsonValue) : [],
          rec.fields as number[] | undefined
        );
      case "set":
        return new Set(
          Array.isArray(rec.e) ? rec.e.map(fromTaggedJsonValue) : []
        );
      case "esc": {
        const inner = (rec.o ?? {}) as Record<string, unknown>;
        const out: Record<string, unknown> = {};
        for (const [k, v] of Object.entries(inner)) {
          setOwn(out, k, fromTaggedJsonValue(v));
        }
        return out;
      }
    }
  }
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(rec)) {
    setOwn(out, k, fromTaggedJsonValue(v));
  }
  return out;
}

export function encodeIvmValue(val: unknown, canonicalKeys = true): string {
  if (!needsTaggedEncoding(val, canonicalKeys)) {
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

function encodeIndexKey(key: unknown): string {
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

export function encodeNonNullValuePrefixFree(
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

function sortKeyPrefix(
  sortSpecs: readonly SortBy[],
  tuple: TupleValues,
  ctx: EvalContext
): number[] {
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

  return out;
}

export function encodeSortKeyHex(
  sortSpecs: readonly SortBy[],
  tuple: TupleValues,
  ctx: EvalContext,
  canonicalTieBreakKey: string
): string {
  const out = sortKeyPrefix(sortSpecs, tuple, ctx);
  pushOrderPreservingUtf16(out, canonicalTieBreakKey);
  return bytesToHex(out);
}

/** SQLite compares BLOBs bytewise. The final field needs no terminator:
 * a strict prefix already sorts first. Encode UTF-16 units individually so
 * supplementary characters retain JS ordering relative to high BMP values.
 */
export function encodeTopKKey(
  sortSpecs: readonly SortBy[],
  tuple: TupleValues,
  ctx: EvalContext,
  tie: string
): { key: Uint8Array; logicalLength: number } {
  const out = sortKeyPrefix(sortSpecs, tuple, ctx);
  // Keep work and state budgets identical to the original hex representation,
  // including its three-byte terminator and extra escape byte for each NUL.
  let logicalLength = (out.length + 3) * 2;
  for (let i = 0; i < tie.length; i++) {
    const u = tie.charCodeAt(i);
    logicalLength += u === 0 ? 6 : 4;
    if (u < 0x80) out.push(u);
    else if (u < 0x800) out.push(0xc0 | (u >> 6), 0x80 | (u & 63));
    else out.push(0xe0 | (u >> 12), 0x80 | ((u >> 6) & 63), 0x80 | (u & 63));
  }
  return { key: Uint8Array.from(out), logicalLength };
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

// ============================================================================
// 3. `SqliteIvmStateStore` — Single-Pass UPSERT SQLite B-Tree Backing Store
// ============================================================================

export interface PersistedTableFenceMeta {
  readonly tableKey: string;
  readonly relation: RelationInfo;
  readonly snapshotLsn: bigint;
  readonly pgSnapshot?: PgSnapshot;
}

export interface PersistedLiveQueryIvmMeta {
  readonly needsWalBound?: boolean;
  readonly handle: string;
  readonly queryKey: string;
  readonly executionMode: "stateless" | "dbsp";
  readonly lastAppliedLsn: bigint;
  readonly fences: readonly PersistedTableFenceMeta[];
  /** Compiled DBSP stateful operator signature so binary upgrades detect changed operator layouts. */
  readonly planSignature?: string;
}

export interface StoredGroupAccumulatorRow {
  readonly totalMult: number;
  readonly domainMult: number;
  readonly metaJson: string;
  readonly accJson: string;
  readonly outJson: string | null;
}

interface IvmPreparedStmts {
  beginImmediate: StatementSync;
  commit: StatementSync;
  rollback: StatementSync;

  upsertQueryState: StatementSync;
  updateQueryLsn: StatementSync;
  getQueryState: StatementSync;
  deleteQueryState: StatementSync;

  getBaseRow: StatementSync;
  putPkBaseRow: StatementSync;
  getBaseRowMult: StatementSync;
  addBagBaseRowDelta: StatementSync;
  deleteBaseRow: StatementSync;
  scanBaseRowsForTable: StatementSync;
  clearBaseRowsForTable: StatementSync;
  deleteBaseRowsByHandle: StatementSync;

  getIndexEntryMult: StatementSync;
  addIndexEntryDelta: StatementSync;
  deleteIndexEntry: StatementSync;
  scanIndexEntriesByKey: StatementSync;
  deleteIndexEntriesByHandle: StatementSync;

  getIndexPresence: StatementSync;
  addIndexPresenceDeltaStmt: StatementSync;
  deleteIndexPresence: StatementSync;
  deleteIndexPresenceByHandle: StatementSync;

  getGroupAcc: StatementSync;
  upsertGroupAcc: StatementSync;
  deleteGroupAcc: StatementSync;
  deleteGroupAccByHandle: StatementSync;

  getDistinctEntry: StatementSync;
  upsertDistinctEntry: StatementSync;
  deleteDistinctEntry: StatementSync;
  deleteDistinctByHandle: StatementSync;

  addPrintFormDelta: StatementSync;
  deletePrintForm: StatementSync;
  getPrintForm: StatementSync;
  getFirstPrintForm: StatementSync;
  deletePrintFormsOfEntry: StatementSync;
  deletePrintFormsByHandle: StatementSync;

  getTopKEntryMult: StatementSync;
  addTopKEntryDelta: StatementSync;
  deleteTopKEntry: StatementSync;
  scanTopKByCorr: StatementSync;
  getFirstTopKSample: StatementSync;
  getFirstTopKEntry: StatementSync;
  deleteTopKByHandle: StatementSync;

  getOutputEntryMult: StatementSync;
  addOutputEntryDelta: StatementSync;
  deleteOutputEntry: StatementSync;
  scanPositiveOutputs: StatementSync;
  deleteOutputsByHandle: StatementSync;

  addSharedKeySub: StatementSync;
  removeSharedKeySub: StatementSync;
  removeSharedKeySubsByQuery: StatementSync;
  getSubscribersForSharedKey: StatementSync;
  scanAllIndexEntriesForHandle: StatementSync;

  insertInflightWal: StatementSync;
  readInflightWalPage: StatementSync;
  deleteInflightWalByBuf: StatementSync;
}

/** Each table that holds rows of a query or shared join, and an indexed column with its handle. */
export const HANDLE_COLUMNS: ReadonlyArray<readonly [table: string, column: string]> = [
  ["ivm_query_state", "handle"],
  ["ivm_base_rows", "handle"],
  ["ivm_index_entries", "handle"],
  ["ivm_index_presence", "handle"],
  ["ivm_group_acc", "handle"],
  ["ivm_distinct_entries", "handle"],
  ["ivm_topk_entries", "handle"],
  ["ivm_output_entries", "handle"],
  ["ivm_shared_key_subs", "query_handle"],
];

export function nextHandleSql(table: string, column: string): string {
  return `SELECT ${column} AS handle FROM ${table} WHERE ${column} > ? ORDER BY ${column} LIMIT 1`;
}

export interface SqliteIvmStoreOptions {
  /** SQLite page cache in MB for standalone IVM databases (default 16). */
  cacheSizeMb?: number;
  /** SQLite mmap window in MB for standalone on-disk IVM databases (default 64; 0 for :memory:). */
  mmapSizeMb?: number;
}

function readMult(row: unknown): number {
  return (row as { mult: number } | undefined)?.mult ?? 0;
}

export class SqliteIvmStateStore {
  public readonly filename: string;
  private readonly db: DatabaseSync;
  private readonly ownsDatabase: boolean;
  private readonly sharedTx: SharedSqliteDatabase | null;
  private readonly stmts: IvmPreparedStmts;
  private txDepth = 0;
  private lazyBatchDepth = 0;
  private lazyBatchBegun = false;
  private closed = false;

  constructor(
    filenameOrShared: string | SharedSqliteDatabase = ":memory:",
    options: SqliteIvmStoreOptions = {}
  ) {
    if (typeof filenameOrShared === "string") {
      this.filename = filenameOrShared;
      preparePrivateDatabaseFile(filenameOrShared);
      this.db = new DatabaseSync(filenameOrShared);
      this.ownsDatabase = true;
      this.sharedTx = null;
      const onDisk = filenameOrShared !== ":memory:" && filenameOrShared !== "";
      const cacheKib = Math.round((options.cacheSizeMb ?? 16) * 1024);
      const mmapBytes = onDisk
        ? Math.round((options.mmapSizeMb ?? 64) * 1024 * 1024)
        : 0;
      if (onDisk) {
        this.db.exec(`PRAGMA auto_vacuum = INCREMENTAL;`);
      }
      this.db.exec(`
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA busy_timeout = 5000;
        PRAGMA temp_store = MEMORY;
        PRAGMA cache_size = -${cacheKib};
        PRAGMA mmap_size = ${mmapBytes};
        PRAGMA wal_autocheckpoint = 4000;
      `);
    } else {
      this.filename = filenameOrShared.filename;
      this.db = filenameOrShared.db;
      this.ownsDatabase = false;
      this.sharedTx = filenameOrShared;
      filenameOrShared.onClose?.(() => {
        const stmtsRecord = this.stmts as unknown as Record<string, unknown>;
        for (const key of Object.keys(stmtsRecord)) {
          delete stmtsRecord[key];
        }
        this.closed = true;
      });
    }

    this.db.exec(`

      CREATE TABLE IF NOT EXISTS ivm_query_state (
        handle TEXT PRIMARY KEY,
        query_key TEXT NOT NULL,
        execution_mode TEXT NOT NULL,
        last_applied_lsn TEXT NOT NULL,
        fences_json TEXT NOT NULL
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_base_rows (
        handle TEXT NOT NULL,
        table_key TEXT NOT NULL,
        row_id TEXT NOT NULL,
        row_json TEXT NOT NULL,
        mult INTEGER NOT NULL,
        PRIMARY KEY (handle, table_key, row_id)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_index_entries (
        handle TEXT NOT NULL,
        index_id INTEGER NOT NULL,
        idx_key TEXT NOT NULL,
        val_hash TEXT NOT NULL,
        val_json TEXT NOT NULL,
        mult INTEGER NOT NULL,
        PRIMARY KEY (handle, index_id, idx_key, val_hash)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_index_presence (
        handle TEXT NOT NULL,
        index_id INTEGER NOT NULL,
        idx_key TEXT NOT NULL,
        total_mult INTEGER NOT NULL,
        PRIMARY KEY (handle, index_id, idx_key)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_group_acc (
        handle TEXT NOT NULL,
        op_id INTEGER NOT NULL,
        group_key TEXT NOT NULL,
        total_mult INTEGER NOT NULL,
        domain_mult INTEGER NOT NULL,
        meta_json TEXT NOT NULL,
        acc_json TEXT NOT NULL,
        out_json TEXT,
        PRIMARY KEY (handle, op_id, group_key)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_distinct_entries (
        handle TEXT NOT NULL,
        op_id INTEGER NOT NULL,
        id_key TEXT NOT NULL,
        val_json TEXT NOT NULL,
        mult INTEGER NOT NULL,
        PRIMARY KEY (handle, op_id, id_key)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_print_forms (
        handle TEXT NOT NULL,
        op_id INTEGER NOT NULL,
        entry_key TEXT NOT NULL,
        form_key TEXT NOT NULL,
        form_json TEXT NOT NULL,
        mult INTEGER NOT NULL,
        seq INTEGER NOT NULL,
        PRIMARY KEY (handle, op_id, entry_key, form_key)
      ) WITHOUT ROWID;

      CREATE INDEX IF NOT EXISTS idx_ivm_print_forms_seq
        ON ivm_print_forms (handle, op_id, entry_key, seq);

      CREATE TABLE IF NOT EXISTS ivm_topk_entries (
        handle TEXT NOT NULL,
        op_id INTEGER NOT NULL,
        corr_key TEXT NOT NULL,
        sort_key BLOB NOT NULL,
        val_hash TEXT NOT NULL,
        val_json TEXT NOT NULL,
        mult INTEGER NOT NULL,
        PRIMARY KEY (handle, op_id, corr_key, sort_key, val_hash)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_output_entries (
        handle TEXT NOT NULL,
        tuple_key TEXT NOT NULL,
        tuple_json TEXT NOT NULL,
        mult INTEGER NOT NULL,
        PRIMARY KEY (handle, tuple_key)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_shared_key_subs (
        shared_handle TEXT NOT NULL,
        idx_key TEXT NOT NULL,
        query_handle TEXT NOT NULL,
        PRIMARY KEY (shared_handle, idx_key, query_handle)
      ) WITHOUT ROWID;

      CREATE INDEX IF NOT EXISTS idx_ivm_shared_subs_by_query
        ON ivm_shared_key_subs (query_handle);

      CREATE TABLE IF NOT EXISTS ivm_inflight_wal (
        buf_id INTEGER NOT NULL,
        seq INTEGER NOT NULL,
        payload TEXT NOT NULL,
        PRIMARY KEY (buf_id, seq)
      ) WITHOUT ROWID;

      DELETE FROM ivm_inflight_wal;
    `);

    this.stmts = {
      beginImmediate: this.db.prepare(`BEGIN IMMEDIATE`),
      commit: this.db.prepare(`COMMIT`),
      rollback: this.db.prepare(`ROLLBACK`),

      upsertQueryState: this.db.prepare(`
        INSERT OR REPLACE INTO ivm_query_state (
          handle, query_key, execution_mode, last_applied_lsn, fences_json
        ) VALUES (?, ?, ?, ?, ?)
      `),
      updateQueryLsn: this.db.prepare(`
        UPDATE ivm_query_state SET last_applied_lsn = ? WHERE handle = ?
      `),
      getQueryState: this.db.prepare(`
        SELECT handle, query_key, execution_mode, last_applied_lsn, fences_json
        FROM ivm_query_state WHERE handle = ?
      `),
      deleteQueryState: this.db.prepare(`
        DELETE FROM ivm_query_state WHERE handle = ?
      `),

      getBaseRow: this.db.prepare(`
        SELECT row_json, mult FROM ivm_base_rows
        WHERE handle = ? AND table_key = ? AND row_id = ?
      `),
      putPkBaseRow: this.db.prepare(`
        INSERT OR REPLACE INTO ivm_base_rows (handle, table_key, row_id, row_json, mult)
        VALUES (?, ?, ?, ?, 1)
      `),
      getBaseRowMult: this.db.prepare(`
        SELECT mult FROM ivm_base_rows
        WHERE handle = ? AND table_key = ? AND row_id = ?
      `),
      addBagBaseRowDelta: this.db.prepare(`
        INSERT INTO ivm_base_rows (handle, table_key, row_id, row_json, mult)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT (handle, table_key, row_id) DO UPDATE SET
          mult = ivm_base_rows.mult + excluded.mult,
          row_json = CASE WHEN excluded.mult > 0 THEN excluded.row_json ELSE ivm_base_rows.row_json END
      `),
      deleteBaseRow: this.db.prepare(`
        DELETE FROM ivm_base_rows
        WHERE handle = ? AND table_key = ? AND row_id = ?
      `),
      scanBaseRowsForTable: this.db.prepare(`
        SELECT row_json, mult FROM ivm_base_rows
        WHERE handle = ? AND table_key = ?
      `),
      clearBaseRowsForTable: this.db.prepare(`
        DELETE FROM ivm_base_rows WHERE handle = ? AND table_key = ?
      `),
      deleteBaseRowsByHandle: this.db.prepare(`
        DELETE FROM ivm_base_rows WHERE handle = ?
      `),

      getIndexEntryMult: this.db.prepare(`
        SELECT mult FROM ivm_index_entries
        WHERE handle = ? AND index_id = ? AND idx_key = ? AND val_hash = ?
      `),
      addIndexEntryDelta: this.db.prepare(`
        INSERT INTO ivm_index_entries (handle, index_id, idx_key, val_hash, val_json, mult)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT (handle, index_id, idx_key, val_hash) DO UPDATE SET
          mult = ivm_index_entries.mult + excluded.mult,
          val_json = CASE WHEN excluded.mult > 0 THEN excluded.val_json ELSE ivm_index_entries.val_json END
      `),
      deleteIndexEntry: this.db.prepare(`
        DELETE FROM ivm_index_entries
        WHERE handle = ? AND index_id = ? AND idx_key = ? AND val_hash = ?
      `),
      scanIndexEntriesByKey: this.db.prepare(`
        SELECT val_hash, val_json, mult FROM ivm_index_entries
        WHERE handle = ? AND index_id = ? AND idx_key = ?
      `),
      deleteIndexEntriesByHandle: this.db.prepare(`
        DELETE FROM ivm_index_entries WHERE handle = ?
      `),

      getIndexPresence: this.db.prepare(`
        SELECT total_mult FROM ivm_index_presence
        WHERE handle = ? AND index_id = ? AND idx_key = ?
      `),
      addIndexPresenceDeltaStmt: this.db.prepare(`
        INSERT INTO ivm_index_presence (handle, index_id, idx_key, total_mult)
        VALUES (?, ?, ?, ?)
        ON CONFLICT (handle, index_id, idx_key) DO UPDATE SET
          total_mult = ivm_index_presence.total_mult + excluded.total_mult
      `),
      deleteIndexPresence: this.db.prepare(`
        DELETE FROM ivm_index_presence
        WHERE handle = ? AND index_id = ? AND idx_key = ?
      `),
      deleteIndexPresenceByHandle: this.db.prepare(`
        DELETE FROM ivm_index_presence WHERE handle = ?
      `),

      getGroupAcc: this.db.prepare(`
        SELECT total_mult, domain_mult, meta_json, acc_json, out_json
        FROM ivm_group_acc
        WHERE handle = ? AND op_id = ? AND group_key = ?
      `),
      upsertGroupAcc: this.db.prepare(`
        INSERT OR REPLACE INTO ivm_group_acc (
          handle, op_id, group_key, total_mult, domain_mult, meta_json, acc_json, out_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
      `),
      deleteGroupAcc: this.db.prepare(`
        DELETE FROM ivm_group_acc
        WHERE handle = ? AND op_id = ? AND group_key = ?
      `),
      deleteGroupAccByHandle: this.db.prepare(`
        DELETE FROM ivm_group_acc WHERE handle = ?
      `),

      getDistinctEntry: this.db.prepare(`
        SELECT val_json, mult FROM ivm_distinct_entries
        WHERE handle = ? AND op_id = ? AND id_key = ?
      `),
      upsertDistinctEntry: this.db.prepare(`
        INSERT OR REPLACE INTO ivm_distinct_entries (handle, op_id, id_key, val_json, mult)
        VALUES (?, ?, ?, ?, ?)
      `),
      deleteDistinctEntry: this.db.prepare(`
        DELETE FROM ivm_distinct_entries
        WHERE handle = ? AND op_id = ? AND id_key = ?
      `),
      deleteDistinctByHandle: this.db.prepare(`
        DELETE FROM ivm_distinct_entries WHERE handle = ?
      `),

      addPrintFormDelta: this.db.prepare(`
        INSERT INTO ivm_print_forms (handle, op_id, entry_key, form_key, form_json, mult, seq)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (handle, op_id, entry_key, form_key) DO UPDATE SET
          mult = ivm_print_forms.mult + excluded.mult
        RETURNING mult
      `),
      deletePrintForm: this.db.prepare(`
        DELETE FROM ivm_print_forms
        WHERE handle = ? AND op_id = ? AND entry_key = ? AND form_key = ?
      `),
      getPrintForm: this.db.prepare(`
        SELECT form_json, mult FROM ivm_print_forms
        WHERE handle = ? AND op_id = ? AND entry_key = ? AND form_key = ?
      `),
      getFirstPrintForm: this.db.prepare(`
        SELECT form_key, form_json FROM ivm_print_forms
        WHERE handle = ? AND op_id = ? AND entry_key = ? AND mult > 0
        ORDER BY seq LIMIT 1
      `),
      deletePrintFormsOfEntry: this.db.prepare(`
        DELETE FROM ivm_print_forms WHERE handle = ? AND op_id = ? AND entry_key = ?
      `),
      deletePrintFormsByHandle: this.db.prepare(`
        DELETE FROM ivm_print_forms WHERE handle = ?
      `),

      getTopKEntryMult: this.db.prepare(`
        SELECT mult FROM ivm_topk_entries
        WHERE handle = ? AND op_id = ? AND corr_key = ? AND sort_key = ? AND val_hash = ?
      `),
      addTopKEntryDelta: this.db.prepare(`
        INSERT INTO ivm_topk_entries (handle, op_id, corr_key, sort_key, val_hash, val_json, mult)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (handle, op_id, corr_key, sort_key, val_hash) DO UPDATE SET
          mult = ivm_topk_entries.mult + excluded.mult,
          val_json = CASE WHEN excluded.mult > 0 THEN excluded.val_json ELSE ivm_topk_entries.val_json END
      `),
      deleteTopKEntry: this.db.prepare(`
        DELETE FROM ivm_topk_entries
        WHERE handle = ? AND op_id = ? AND corr_key = ? AND sort_key = ? AND val_hash = ?
      `),
      scanTopKByCorr: this.db.prepare(`
        SELECT val_hash, val_json, mult FROM ivm_topk_entries
        WHERE handle = ? AND op_id = ? AND corr_key = ?
        ORDER BY sort_key ASC, val_hash ASC
      `),
      getFirstTopKSample: this.db.prepare(`
        SELECT val_json FROM ivm_topk_entries
        WHERE handle = ? AND op_id = ? AND corr_key = ? AND mult > 0
        ORDER BY sort_key ASC, val_hash ASC
        LIMIT 1
      `),
      getFirstTopKEntry: this.db.prepare(`
        SELECT sort_key, val_hash, val_json FROM ivm_topk_entries
        WHERE handle = ? AND op_id = ? AND corr_key = ? AND mult > 0
        ORDER BY sort_key ASC, val_hash ASC
        LIMIT 1
      `),
      deleteTopKByHandle: this.db.prepare(`
        DELETE FROM ivm_topk_entries WHERE handle = ?
      `),

      getOutputEntryMult: this.db.prepare(`
        SELECT mult FROM ivm_output_entries
        WHERE handle = ? AND tuple_key = ?
      `),
      addOutputEntryDelta: this.db.prepare(`
        INSERT INTO ivm_output_entries (handle, tuple_key, tuple_json, mult)
        VALUES (?, ?, ?, ?)
        ON CONFLICT (handle, tuple_key) DO UPDATE SET
          mult = ivm_output_entries.mult + excluded.mult,
          tuple_json = CASE WHEN excluded.mult > 0 THEN excluded.tuple_json ELSE ivm_output_entries.tuple_json END
      `),
      deleteOutputEntry: this.db.prepare(`
        DELETE FROM ivm_output_entries
        WHERE handle = ? AND tuple_key = ?
      `),
      scanPositiveOutputs: this.db.prepare(`
        SELECT tuple_key, tuple_json, mult FROM ivm_output_entries
        WHERE handle = ? AND mult > 0
      `),
      deleteOutputsByHandle: this.db.prepare(`
        DELETE FROM ivm_output_entries WHERE handle = ?
      `),

      addSharedKeySub: this.db.prepare(`
        INSERT OR IGNORE INTO ivm_shared_key_subs (shared_handle, idx_key, query_handle)
        VALUES (?, ?, ?)
      `),
      removeSharedKeySub: this.db.prepare(`
        DELETE FROM ivm_shared_key_subs
        WHERE shared_handle = ? AND idx_key = ? AND query_handle = ?
      `),
      removeSharedKeySubsByQuery: this.db.prepare(`
        DELETE FROM ivm_shared_key_subs WHERE query_handle = ?
      `),
      getSubscribersForSharedKey: this.db.prepare(`
        SELECT query_handle FROM ivm_shared_key_subs
        WHERE shared_handle = ? AND idx_key = ?
      `),
      scanAllIndexEntriesForHandle: this.db.prepare(`
        SELECT idx_key, val_hash, val_json, mult
        FROM ivm_index_entries
        WHERE handle = ? AND index_id = 0
      `),

      insertInflightWal: this.db.prepare(`
        INSERT INTO ivm_inflight_wal (buf_id, seq, payload)
        VALUES (?, ?, ?)
      `),
      readInflightWalPage: this.db.prepare(`
        SELECT seq, payload
        FROM ivm_inflight_wal
        WHERE buf_id = ? AND seq > ?
        ORDER BY seq ASC
        LIMIT ?
      `),
      deleteInflightWalByBuf: this.db.prepare(`
        DELETE FROM ivm_inflight_wal WHERE buf_id = ?
      `),
    };
  }

  /**
   * Whether this store writes inside `shared`'s transactions, so that a rollback of the
   * shape log also rolls back the operator state.
   */
  public sharesTransactionsWith(shared: SharedSqliteDatabase | undefined): boolean {
    return this.sharedTx !== null && shared !== undefined && shared.db === this.db;
  }

  public isPersistentDisk(): boolean {
    return this.filename !== ":memory:" && this.filename !== "";
  }

  public isClosed(): boolean {
    return this.closed;
  }

  public isSharedDatabase(): boolean {
    return !this.ownsDatabase;
  }

  public close(): void {
    if (this.closed) return;
    this.closed = true;
    const stmtsRecord = this.stmts as unknown as Record<string, unknown>;
    for (const key of Object.keys(stmtsRecord)) {
      delete stmtsRecord[key];
    }
    if (!this.ownsDatabase) {
      return;
    }
    this.db.close();
  }

  public runInTransaction<T>(fn: () => T): T {
    if (this.sharedTx) {
      return this.sharedTx.withWriteTx(fn);
    }
    if (this.txDepth > 0) {
      return fn();
    }
    if (this.lazyBatchDepth > 0) {
      if (!this.lazyBatchBegun) {
        this.stmts.beginImmediate.run();
        this.lazyBatchBegun = true;
      }
      return fn();
    }
    this.txDepth++;
    this.stmts.beginImmediate.run();
    try {
      const res = fn();
      this.stmts.commit.run();
      this.txDepth--;
      return res;
    } catch (err) {
      this.txDepth--;
      try {
        this.stmts.rollback.run();
      } catch {
        // Ignore secondary rollback error
      }
      throw err;
    }
  }

  public runInLazyBatch<T>(fn: () => T): T {
    if (this.sharedTx) {
      return this.sharedTx.runInLazyWriteBatch(fn);
    }
    if (this.txDepth > 0 || this.lazyBatchDepth > 0) {
      return fn();
    }
    this.lazyBatchDepth = 1;
    this.lazyBatchBegun = false;
    try {
      const res = fn();
      if (this.lazyBatchBegun) {
        this.stmts.commit.run();
      }
      return res;
    } catch (err) {
      if (this.lazyBatchBegun) {
        try {
          this.stmts.rollback.run();
        } catch {
          // Ignore secondary rollback error
        }
      }
      throw err;
    } finally {
      this.lazyBatchDepth = 0;
      this.lazyBatchBegun = false;
    }
  }

  // --------------------------------------------------------------------------
  // Bounded In-Flight Snapshot WAL Spill Storage (`ivm_inflight_wal`)
  // --------------------------------------------------------------------------

  public appendInflightWal(bufId: number, seq: number, payload: string): void {
    if (this.closed) return;
    this.runInTransaction(() => {
      this.stmts.insertInflightWal.run(bufId, seq, payload);
    });
  }

  public appendInflightWalBatch(
    bufId: number,
    entries: ReadonlyArray<{ seq: number; payload: string }>
  ): void {
    if (this.closed || entries.length === 0) return;
    this.runInTransaction(() => {
      for (const e of entries) {
        this.stmts.insertInflightWal.run(bufId, e.seq, e.payload);
      }
    });
  }

  public readInflightWalPage(
    bufId: number,
    afterSeq: number,
    limit: number
  ): Array<{ seq: number; payload: string }> {
    if (this.closed || limit <= 0) return [];
    const rows = this.stmts.readInflightWalPage.all(
      bufId,
      afterSeq,
      limit
    ) as Array<{ seq: number; payload: string }>;
    return rows;
  }

  public clearInflightWal(bufId: number): void {
    if (this.closed) return;
    this.runInTransaction(() => {
      this.stmts.deleteInflightWalByBuf.run(bufId);
    });
  }

  // --------------------------------------------------------------------------
  // Query Metadata & Zero-Resnapshot Fence Persistence
  // --------------------------------------------------------------------------

  public saveQueryState(meta: PersistedLiveQueryIvmMeta): void {
    const fencesSerialized = meta.fences.map((f) => ({
      tableKey: f.tableKey,
      relation: f.relation,
      snapshotLsn: f.snapshotLsn.toString(10),
      pgSnapshot: f.pgSnapshot ? formatPgSnapshotWire(f.pgSnapshot) : null,
      // Explicit null distinguishes custom providers without a bound from legacy files.
      walInsertLsn: f.pgSnapshot?.walInsertLsn?.toString(10) ?? null,
    }));
    const payload =
      meta.planSignature !== undefined
        ? { planSignature: meta.planSignature, fences: fencesSerialized }
        : fencesSerialized;
    this.stmts.upsertQueryState.run(
      meta.handle,
      meta.queryKey,
      meta.executionMode,
      meta.lastAppliedLsn.toString(10),
      JSON.stringify(payload)
    );
  }

  public updateQueryLastAppliedLsn(handle: string, lsn: bigint): void {
    this.stmts.updateQueryLsn.run(lsn.toString(10), handle);
  }

  public getQueryState(handle: string): PersistedLiveQueryIvmMeta | null {
    const row = this.stmts.getQueryState.get(handle) as
      | {
          handle: string;
          query_key: string;
          execution_mode: "stateless" | "dbsp";
          last_applied_lsn: string;
          fences_json: string;
        }
      | undefined;
    if (!row) return null;

    type RawFenceEntry = {
      tableKey: string;
      relation: RelationInfo;
      snapshotLsn: string;
      pgSnapshot: PostgresSnapshotWire | null;
      walInsertLsn?: string | null;
    };

    const parsedJson = JSON.parse(row.fences_json) as
      | RawFenceEntry[]
      | { planSignature?: string; fences: RawFenceEntry[] };
    const rawFences = Array.isArray(parsedJson)
      ? parsedJson
      : parsedJson.fences;
    const planSignature =
      !Array.isArray(parsedJson) && typeof parsedJson.planSignature === "string"
        ? parsedJson.planSignature
        : undefined;

    const fences: PersistedTableFenceMeta[] = rawFences.map((f) => ({
      tableKey: f.tableKey,
      relation: f.relation,
      snapshotLsn: BigInt(f.snapshotLsn),
      pgSnapshot: f.pgSnapshot
        ? {
            xmin: BigInt(f.pgSnapshot.xmin),
            xmax: BigInt(f.pgSnapshot.xmax),
            xipList: f.pgSnapshot.xip_list.map((x) => BigInt(x)),
            ...(f.walInsertLsn ? { walInsertLsn: BigInt(f.walInsertLsn) } : {}),
          }
        : undefined,
    }));

    return {
      needsWalBound: rawFences.some(f => f.pgSnapshot && f.walInsertLsn === undefined),
      handle: row.handle,
      queryKey: row.query_key,
      executionMode: row.execution_mode,
      lastAppliedLsn: BigInt(row.last_applied_lsn),
      fences,
      ...(planSignature !== undefined ? { planSignature } : {}),
    };
  }

  public clearQueryOperatorScratch(handle: string): void {
    this.runInTransaction(() => {
      this.stmts.deleteBaseRowsByHandle.run(handle);
      this.stmts.deleteIndexEntriesByHandle.run(handle);
      this.stmts.deleteIndexPresenceByHandle.run(handle);
      this.stmts.deleteGroupAccByHandle.run(handle);
      this.stmts.deleteDistinctByHandle.run(handle);
      this.stmts.deletePrintFormsByHandle.run(handle);
      this.stmts.deleteTopKByHandle.run(handle);
      this.stmts.deleteOutputsByHandle.run(handle);
      this.stmts.removeSharedKeySubsByQuery.run(handle);
    });
  }

  // --------------------------------------------------------------------------
  // Cross-Query Shared Right Join Index & Reverse Active-Key Subscriptions
  // --------------------------------------------------------------------------

  public addSharedKeySubscriber(
    sharedHandle: string,
    idxKey: string,
    queryHandle: string
  ): void {
    this.stmts.addSharedKeySub.run(sharedHandle, idxKey, queryHandle);
  }

  public removeSharedKeySubscriber(
    sharedHandle: string,
    idxKey: string,
    queryHandle: string
  ): void {
    this.stmts.removeSharedKeySub.run(sharedHandle, idxKey, queryHandle);
  }

  public getSharedKeySubscribers(
    sharedHandle: string,
    idxKeys: Iterable<string>
  ): Set<string> {
    const out = new Set<string>();
    for (const idxKey of idxKeys) {
      const rows = this.stmts.getSubscribersForSharedKey.all(
        sharedHandle,
        idxKey
      ) as Array<{ query_handle: string }>;
      for (const r of rows) {
        out.add(r.query_handle);
      }
    }
    return out;
  }

  public commitSharedDeltaMap<K, V>(
    sharedHandle: string,
    deltaB: ReadonlyMap<string, DeltaBucket<K, V>>
  ): void {
    if (deltaB.size === 0) return;
    this.runInTransaction(() => {
      for (const [idxKey, bucketB] of deltaB) {
        for (const [valHash, entryB] of bucketB.entries) {
          this.addIndexEntryEncoded(
            sharedHandle,
            0,
            idxKey,
            valHash,
            entryB.valJson,
            entryB.mult,
            false
          );
        }
        if (bucketB.totalMult !== 0) {
          this.addIndexPresenceDelta(
            sharedHandle,
            0,
            idxKey,
            bucketB.totalMult
          );
        }
      }
    });
  }

  public buildTruncateDeltaForSharedIndex<V>(
    sharedHandle: string
  ): Map<string, DeltaBucket<string, V>> {
    const rows = this.stmts.scanAllIndexEntriesForHandle.all(
      sharedHandle
    ) as Array<{
      idx_key: string;
      val_hash: string;
      val_json: string;
      mult: number;
    }>;
    const map = new Map<string, DeltaBucket<string, V>>();
    for (const r of rows) {
      if (r.mult <= 0) continue;
      const rawKey = r.idx_key.startsWith("s:")
        ? r.idx_key.slice(2)
        : r.idx_key;
      let bucket = map.get(r.idx_key);
      if (!bucket) {
        bucket = { rawKey, entries: new Map(), totalMult: 0 };
        map.set(r.idx_key, bucket);
      }
      bucket.entries.set(r.val_hash, {
        valJson: r.val_json,
        value: decodeIvmValue<V>(r.val_json),
        mult: -r.mult,
      });
      bucket.totalMult -= r.mult;
    }
    return map;
  }

  public clearSharedIndex(sharedHandle: string): void {
    this.runInTransaction(() => {
      this.stmts.deleteIndexEntriesByHandle.run(sharedHandle);
      this.stmts.deleteIndexPresenceByHandle.run(sharedHandle);
      this.stmts.deleteBaseRowsByHandle.run(sharedHandle);
      this.stmts.deleteQueryState.run(sharedHandle);
    });
  }

  public deleteQueryAll(handle: string): void {
    this.runInTransaction(() => {
      this.clearQueryOperatorScratch(handle);
      this.stmts.deleteQueryState.run(handle);
    });
  }

  /**
   * Every handle that owns rows here: queries, and shared joins (which have no stored
   * shape). Seeks from one handle to the next in each table's key, so the cost follows
   * the number of handles, not of rows.
   */
  public listStoredHandles(): Set<string> {
    const handles = new Set<string>();
    for (const [table, column] of HANDLE_COLUMNS) {
      const next = this.db.prepare(nextHandleSql(table, column));
      let row = next.get("") as { handle: string } | undefined;
      while (row) {
        handles.add(row.handle);
        row = next.get(row.handle) as { handle: string } | undefined;
      }
    }
    return handles;
  }

  public clearAll(): void {
    this.runInTransaction(() => {
      this.db.exec(`
        DELETE FROM ivm_query_state;
        DELETE FROM ivm_base_rows;
        DELETE FROM ivm_index_entries;
        DELETE FROM ivm_index_presence;
        DELETE FROM ivm_group_acc;
        DELETE FROM ivm_distinct_entries;
        DELETE FROM ivm_print_forms;
        DELETE FROM ivm_topk_entries;
        DELETE FROM ivm_output_entries;
        DELETE FROM ivm_shared_key_subs;
        DELETE FROM ivm_inflight_wal;
      `);
    });
  }

  // --------------------------------------------------------------------------
  // Base-Table Fence Row Store (1-query PK fast path + Bag fallback)
  // --------------------------------------------------------------------------

  /** 1-query direct PK write (`INSERT` or same-PK `UPDATE` — 4x fewer SQLite ops than delta read/delete/read/insert!). */
  public putPkBaseRow(
    handle: string,
    tableKey: string,
    pkRowId: string,
    coercedRow: RowData
  ): void {
    this.stmts.putPkBaseRow.run(
      handle,
      tableKey,
      pkRowId,
      encodeIvmValue(coercedRow, false)
    );
  }

  /** 1-query direct PK delete. */
  public deletePkBaseRow(
    handle: string,
    tableKey: string,
    pkRowId: string
  ): void {
    this.stmts.deleteBaseRow.run(handle, tableKey, pkRowId);
  }

  public addBaseRowDelta(
    handle: string,
    tableKey: string,
    rowId: string,
    coercedRow: RowData,
    delta: number
  ): void {
    if (delta === 0) return;
    const prev = readMult(this.stmts.getBaseRowMult.get(handle, tableKey, rowId));
    if (prev + delta <= 0) {
      this.stmts.deleteBaseRow.run(handle, tableKey, rowId);
    } else {
      this.stmts.addBagBaseRowDelta.run(
        handle, tableKey, rowId, encodeIvmValue(coercedRow, false), delta
      );
    }
  }

  public getBaseRow(
    handle: string,
    tableKey: string,
    rowId: string
  ): RowData | null {
    const existing = this.stmts.getBaseRow.get(handle, tableKey, rowId) as
      | { row_json: string; mult: number }
      | undefined;
    if (!existing || existing.mult <= 0) return null;
    return decodeIvmValue<RowData>(existing.row_json);
  }

  public clearBaseRowsForTable(handle: string, tableKey: string): void {
    this.stmts.clearBaseRowsForTable.run(handle, tableKey);
  }

  public drainTableBaseRowsForTruncate(
    handle: string,
    tableKey: string
  ): Array<[RowData, number]> {
    const rows = this.stmts.scanBaseRowsForTable.all(handle, tableKey) as Array<{
      row_json: string;
      mult: number;
    }>;
    this.stmts.clearBaseRowsForTable.run(handle, tableKey);
    const retractions: Array<[RowData, number]> = [];
    for (const r of rows) {
      if (r.mult > 0) {
        retractions.push([decodeIvmValue<RowData>(r.row_json), -r.mult]);
      }
    }
    return retractions;
  }

  // --------------------------------------------------------------------------
  // Single-Pass Indexed Multiset Operations (`Join` & `Reduce`)
  // --------------------------------------------------------------------------

  public getIndexEntries<V>(
    handle: string,
    indexId: number,
    idxKey: string
  ): Array<{ valHash: string; valJson: string; value: V; mult: number }> {
    const rows = this.stmts.scanIndexEntriesByKey.all(
      handle,
      indexId,
      idxKey
    ) as Array<{ val_hash: string; val_json: string; mult: number }>;
    const out: Array<{
      valHash: string;
      valJson: string;
      value: V;
      mult: number;
    }> = [];
    for (const r of rows) {
      if (r.mult !== 0) {
        out.push({
          valHash: r.val_hash,
          valJson: r.val_json,
          value: decodeIvmValue<V>(r.val_json),
          mult: r.mult,
        });
      }
    }
    return out;
  }

  public addIndexEntryEncoded(
    handle: string,
    indexId: number,
    idxKey: string,
    valHash: string,
    valJson: string,
    delta: number,
    trackPresence: boolean
  ): void {
    if (delta === 0) return;
    chargeEvalSteps(16);
    const prev = readMult(this.stmts.getIndexEntryMult.get(handle, indexId, idxKey, valHash));
    if (prev + delta === 0) {
      this.stmts.deleteIndexEntry.run(handle, indexId, idxKey, valHash);
    } else {
      this.stmts.addIndexEntryDelta.run(handle, indexId, idxKey, valHash, valJson, delta);
    }
    if (trackPresence) {
      this.addIndexPresenceDelta(handle, indexId, idxKey, delta);
    }
  }

  public addIndexPresenceDelta(
    handle: string,
    indexId: number,
    idxKey: string,
    delta: number
  ): { prevTotal: number; nextTotal: number } {
    const prevTotal = this.getIndexConsolidatedMultiplicity(handle, indexId, idxKey);
    const nextTotal = prevTotal + delta;
    if (delta === 0) return { prevTotal, nextTotal };
    if (nextTotal === 0) {
      this.stmts.deleteIndexPresence.run(handle, indexId, idxKey);
    } else {
      this.stmts.addIndexPresenceDeltaStmt.run(handle, indexId, idxKey, delta);
    }
    return { prevTotal, nextTotal };
  }

  public getIndexConsolidatedMultiplicity(
    handle: string,
    indexId: number,
    idxKey: string
  ): number {
    const row = this.stmts.getIndexPresence.get(handle, indexId, idxKey) as
      | { total_mult: number }
      | undefined;
    return row?.total_mult ?? 0;
  }

  // --------------------------------------------------------------------------
  // `O(1)` Algebraic Ring Group-By Accumulator Table (`ivm_group_acc`)
  // --------------------------------------------------------------------------

  public getGroupAccumulator(
    handle: string,
    opId: number,
    groupKey: string
  ): StoredGroupAccumulatorRow | null {
    const row = this.stmts.getGroupAcc.get(handle, opId, groupKey) as
      | {
          total_mult: number;
          domain_mult: number;
          meta_json: string;
          acc_json: string;
          out_json: string | null;
        }
      | undefined;
    if (!row) return null;
    return {
      totalMult: row.total_mult,
      domainMult: row.domain_mult,
      metaJson: row.meta_json,
      accJson: row.acc_json,
      outJson: row.out_json,
    };
  }

  public putGroupAccumulator(
    handle: string,
    opId: number,
    groupKey: string,
    data: StoredGroupAccumulatorRow
  ): void {
    this.stmts.upsertGroupAcc.run(
      handle,
      opId,
      groupKey,
      data.totalMult,
      data.domainMult,
      data.metaJson,
      data.accJson,
      data.outJson
    );
  }

  public deleteGroupAccumulator(
    handle: string,
    opId: number,
    groupKey: string
  ): void {
    this.stmts.deleteGroupAcc.run(handle, opId, groupKey);
  }

  // --------------------------------------------------------------------------
  // `Distinct` Operator Backing Methods
  // --------------------------------------------------------------------------

  public applyDistinctDelta<V>(
    handle: string,
    opId: number,
    idKey: string,
    incomingPayload: V,
    diff: number
  ): { emitPayload: V; emitDelta: 1 | -1 } | null {
    if (diff === 0) return null;
    const existing = this.stmts.getDistinctEntry.get(handle, opId, idKey) as
      | { val_json: string; mult: number }
      | undefined;
    const oldMult = existing?.mult ?? 0;
    const wasVisible = oldMult > 0;
    const nextMult = oldMult + diff;
    const nowVisible = nextMult > 0;

    if (nextMult === 0) {
      if (existing) {
        this.stmts.deleteDistinctEntry.run(handle, opId, idKey);
      }
      if (wasVisible && existing) {
        return {
          emitPayload: decodeIvmValue<V>(existing.val_json),
          emitDelta: -1,
        };
      }
      return null;
    }

    const storedJson =
      !wasVisible && nowVisible
        ? encodeIvmValue(incomingPayload)
        : existing?.val_json ?? encodeIvmValue(incomingPayload);

    this.stmts.upsertDistinctEntry.run(
      handle,
      opId,
      idKey,
      storedJson,
      nextMult
    );

    if (!wasVisible && nowVisible) {
      return { emitPayload: incomingPayload, emitDelta: 1 };
    }
    if (wasVisible && !nowVisible && existing) {
      return {
        emitPayload: decodeIvmValue<V>(existing.val_json),
        emitDelta: -1,
      };
    }
    return null;
  }

  // --------------------------------------------------------------------------
  // Printed forms of equal keys (char(n) values differing only in padding, #309)
  // --------------------------------------------------------------------------

  /**
   * Adds `diff` rows to one printed form of an entry (a DISTINCT key or a group), one indexed
   * row per form, so a delta touches only its own forms however many an entry has. Charges
   * a form's row to the materialized state while it is stored.
   */
  /**
   * Orders printed forms by when they were first stored (a form that replaces the shown one
   * is the oldest left, as Postgres keeps the first row it saw); seeded from the clock so it
   * keeps growing across restarts.
   */
  private printFormSeq = Date.now() * 1000;

  public addPrintForm(
    handle: string,
    opId: number,
    entryKey: string,
    formKey: string,
    formJson: string,
    diff: number,
    chargeMaterializedState?: (deltaUnits: number) => void
  ): void {
    if (diff === 0) return;
    const row = this.stmts.addPrintFormDelta.get(handle, opId, entryKey, formKey, formJson, diff, this.printFormSeq++) as
      | { mult: number }
      | undefined;
    const next = row?.mult ?? diff;
    const units = Math.max(1, Math.ceil((entryKey.length + formKey.length + formJson.length) / 256));
    if (next === diff) chargeMaterializedState?.(units);
    if (next === 0) {
      this.stmts.deletePrintForm.run(handle, opId, entryKey, formKey);
      chargeMaterializedState?.(-units);
    }
  }

  /** A printed form's payload while it has rows. */
  public getPrintForm(handle: string, opId: number, entryKey: string, formKey: string): string | undefined {
    const row = this.stmts.getPrintForm.get(handle, opId, entryKey, formKey) as
      | { form_json: string; mult: number }
      | undefined;
    return row && row.mult > 0 ? row.form_json : undefined;
  }

  /** The printed form of an entry stored first among those that have rows. */
  public firstPrintForm(handle: string, opId: number, entryKey: string): { formKey: string; formJson: string } | undefined {
    const row = this.stmts.getFirstPrintForm.get(handle, opId, entryKey) as
      | { form_key: string; form_json: string }
      | undefined;
    return row ? { formKey: row.form_key, formJson: row.form_json } : undefined;
  }

  public deletePrintForms(handle: string, opId: number, entryKey: string): void {
    this.stmts.deletePrintFormsOfEntry.run(handle, opId, entryKey);
  }

  /**
   * `applyDistinctDelta` for a key whose payloads can print differently (char(n) values that
   * differ only in padding, #309): counts each printed form (`repKey`) with one payload, and
   * when the shown form loses its last row, retracts it and shows a surviving form.
   * The entry holds the shown form's key; the forms are rows of `ivm_print_forms`.
   */
  public applyDistinctRepDelta<V>(
    handle: string,
    opId: number,
    idKey: string,
    repKey: string,
    incomingPayload: V,
    diff: number,
    chargeMaterializedState?: (deltaUnits: number) => void
  ): Array<[V, 1 | -1]> {
    if (diff === 0) return [];
    const existing = this.stmts.getDistinctEntry.get(handle, opId, idKey) as
      | { val_json: string; mult: number }
      | undefined;
    const prevShown = existing ? (JSON.parse(existing.val_json) as string | null) : null;
    const oldMult = existing?.mult ?? 0;
    const oldShownJson = oldMult > 0 && prevShown !== null ? this.getPrintForm(handle, opId, idKey, prevShown) : undefined;
    this.addPrintForm(handle, opId, idKey, repKey, encodeIvmValue(incomingPayload), diff, chargeMaterializedState);
    const nextMult = oldMult + diff;
    let shown: { formKey: string; formJson: string } | undefined;
    if (nextMult > 0) {
      const kept = prevShown !== null ? this.getPrintForm(handle, opId, idKey, prevShown) : undefined;
      shown = kept !== undefined ? { formKey: prevShown!, formJson: kept } : this.firstPrintForm(handle, opId, idKey);
    }
    // With no rows the entry shows nothing; its forms' counts stay in their own rows.
    if (nextMult === 0) {
      if (existing) this.stmts.deleteDistinctEntry.run(handle, opId, idKey);
    } else {
      this.stmts.upsertDistinctEntry.run(handle, opId, idKey, JSON.stringify(shown?.formKey ?? null), nextMult);
    }
    const newShownJson = shown?.formJson;
    if (oldShownJson === newShownJson) return [];
    const out: Array<[V, 1 | -1]> = [];
    if (oldShownJson !== undefined) out.push([decodeIvmValue<V>(oldShownJson), -1]);
    if (newShownJson !== undefined) out.push([decodeIvmValue<V>(newShownJson), 1]);
    return out;
  }

  // --------------------------------------------------------------------------
  // `TopK` (`ORDER BY ... LIMIT ... OFFSET`) Sorted B-Tree Methods
  // --------------------------------------------------------------------------

  public addTopKEntryEncoded(
    handle: string,
    opId: number,
    corrKey: string,
    sortKey: string | Uint8Array,
    valHash: string,
    valJson: string,
    delta: number
  ): { prevMult: number; nextMult: number } {
    if (delta === 0) {
      return { prevMult: 0, nextMult: 0 };
    }
    const prevMult = readMult(
      this.stmts.getTopKEntryMult.get(handle, opId, corrKey, sortKey, valHash)
    );
    const nextMult = prevMult + delta;
    if (nextMult === 0) {
      this.stmts.deleteTopKEntry.run(handle, opId, corrKey, sortKey, valHash);
    } else {
      this.stmts.addTopKEntryDelta.run(handle, opId, corrKey, sortKey, valHash, valJson, delta);
    }
    return { prevMult, nextMult };
  }

  public getFirstTopKSampleTuple(
    handle: string,
    opId: number,
    corrKey: string
  ): TupleValues | null {
    const row = this.stmts.getFirstTopKSample.get(handle, opId, corrKey) as
      | { val_json: string }
      | undefined;
    return row ? decodeIvmValue<TupleValues>(row.val_json) : null;
  }

  public getFirstTopKEntry(
    handle: string,
    opId: number,
    corrKey: string
  ): { sortKey: string; valHash: string; valJson: string } | null {
    const row = this.stmts.getFirstTopKEntry.get(handle, opId, corrKey) as
      | { sort_key: string | Uint8Array; val_hash: string; val_json: string }
      | undefined;
    if (!row) return null;
    return {
      sortKey: typeof row.sort_key === "string"
        ? row.sort_key
        : Buffer.from(row.sort_key).toString("hex"),
      valHash: row.val_hash,
      valJson: row.val_json,
    };
  }

  public readTopKSlice(
    handle: string,
    opId: number,
    corrKey: string,
    offsetNum: number,
    limitNum: number | null
  ): OutputSlice<TupleValues> {
    const out: OutputSlice<TupleValues> = new Map();
    if (limitNum !== null && limitNum <= 0) return out;

    const endExclusive =
      limitNum === null ? Number.POSITIVE_INFINITY : offsetNum + limitNum;
    let cursorPos = 0;

    const iter = this.stmts.scanTopKByCorr.iterate(
      handle,
      opId,
      corrKey
    ) as Iterable<{ val_hash: string; val_json: string; mult: number }>;

    for (const row of iter) {
      if (row.mult <= 0) continue;
      const rowStart = cursorPos;
      const rowEnd = cursorPos + row.mult;
      cursorPos = rowEnd;

      if (rowEnd <= offsetNum) continue;
      if (rowStart >= endExclusive) break;

      const takeStart = Math.max(rowStart, offsetNum);
      const takeEnd = Math.min(rowEnd, endExclusive);
      const takeCount = takeEnd - takeStart;
      if (takeCount <= 0) continue;

      const existing = out.get(row.val_hash);
      if (existing) {
        existing.count += takeCount;
      } else {
        out.set(row.val_hash, {
          valJson: row.val_json,
          tuple: decodeIvmValue<TupleValues>(row.val_json),
          count: takeCount,
        });
      }

      if (cursorPos >= endExclusive) break;
    }

    return out;
  }

  // --------------------------------------------------------------------------
  // Consolidated Output Z-Set Accumulator Methods (Single-Pass UPSERT)
  // --------------------------------------------------------------------------

  public addOutputTupleDelta(
    handle: string,
    tupleKey: string,
    tuple: TupleValues,
    delta: number
  ): { prevMult: number; nextMult: number } {
    if (delta === 0) {
      return { prevMult: 0, nextMult: 0 };
    }
    const prevMult = readMult(this.stmts.getOutputEntryMult.get(handle, tupleKey));
    const nextMult = prevMult + delta;
    if (nextMult === 0) {
      this.stmts.deleteOutputEntry.run(handle, tupleKey);
    } else {
      this.stmts.addOutputEntryDelta.run(handle, tupleKey, encodeIvmValue(tuple), delta);
    }
    return { prevMult, nextMult };
  }

  public getPositiveOutputs(
    handle: string
  ): Array<{ tKey: string; tuple: TupleValues; count: number }> {
    const rows = this.stmts.scanPositiveOutputs.all(handle) as Array<{
      tuple_key: string;
      tuple_json: string;
      mult: number;
    }>;
    return rows.map((r) => ({
      tKey: r.tuple_key,
      tuple: decodeIvmValue<TupleValues>(r.tuple_json),
      count: r.mult,
    }));
  }
}

// ============================================================================
// 4. `O(1)` Algebraic Ring Group-By & `EXISTS` Summary Operators
// ============================================================================

export type AlgebraicAggKind =
  | "count_star"
  | "count_val"
  | "sum"
  | "avg"
  | "bool_and"
  | "bool_or"
  | "min"
  | "max";

export interface AlgebraicAggSpec {
  readonly kind: AlgebraicAggKind;
  readonly argExpr?: Node;
  readonly filterExpr?: Node;
  /** `true` iff `argExpr` has a PostgreSQL temporal domain (`date`/`timestamp`/`timestamptz`). */
  readonly temporalStrings?: boolean;
}

type AlgebraicAccState =
  | { k: "c"; n: number }
  | { k: "s"; n: number; bi: string; fc: number; fs: number; nan: number }
  | { k: "b"; t: number; f: number }
  | {
      k: "m";
      n: number;
      sk: string | null;
      vh: string | null;
      vj: string | null;
    };

type HomogeneousExtremaDomain = "numeric" | "boolean" | "text" | "temporal";

function classifyPgScalarTypeForExtrema(
  rawTypeName: string | undefined
): HomogeneousExtremaDomain | null {
  if (!rawTypeName) return null;
  const t = rawTypeName.trim().toLowerCase();
  if (t.startsWith("_") || t.endsWith("[]")) return null;
  switch (t) {
    case "int2":
    case "int4":
    case "int8":
    case "int":
    case "integer":
    case "smallint":
    case "bigint":
    case "oid":
    case "float4":
    case "float8":
    case "real":
    case "double":
    case "double precision":
    case "numeric":
    case "decimal":
      return "numeric";
    case "bool":
    case "boolean":
      return "boolean";
    case "text":
    case "varchar":
    case "character varying":
    case "bpchar":
    case "char":
    case "character":
    case "name":
    case "uuid":
      return "text";
    case "date":
    case "timestamp":
    case "timestamptz":
    case "timestamp without time zone":
    case "timestamp with time zone":
      return "temporal";
    default:
      return null;
  }
}

function resolveSlotTypeAtDepth(
  layout: RowLayout | undefined,
  outerDepth: number,
  index: number
): string | undefined {
  let cur = layout;
  for (let d = 0; d < outerDepth && cur; d++) {
    cur = cur.parent;
  }
  return cur?.slots[index]?.typeName;
}

/**
 * Infers a provably homogeneous scalar ordering domain for `MIN(expr)` / `MAX(expr)` so
 * `encodeScalarExtremaSortKeyHex` always matches PostgreSQL & `sqlCompareNonNull`
 * (e.g. `text` columns compare `'2026-01-01'` and `'000'` lexicographically as `'000' < '2026-01-01'`,
 * `timestamptz` columns compare chronologically, and untyped/polymorphic/JSON/composite expressions
 * return `null` to retain the `opReduce` fallback).
 */
function inferExtremaDomain(
  node: Node | undefined,
  layout: RowLayout | undefined
): HomogeneousExtremaDomain | null {
  if (!node) return null;

  if ("ColumnRef" in node && node.ColumnRef) {
    if (!layout) return null;
    const fields = node.ColumnRef.fields ?? [];
    if (fields.length === 1) {
      if ("A_Star" in fields[0]!) return null;
      const colName = extractPgString(fields[0]);
      if (!colName) return null;
      const res = layout.resolve(undefined, colName);
      if (res.kind === "local") {
        return classifyPgScalarTypeForExtrema(layout.slots[res.index]?.typeName);
      }
      if (res.kind === "outer") {
        return classifyPgScalarTypeForExtrema(
          resolveSlotTypeAtDepth(layout, res.outerDepth, res.index)
        );
      }
      return null;
    }
    if (fields.length >= 2) {
      const last = fields[fields.length - 1]!;
      if ("A_Star" in last) return null;
      const qualifier = extractPgString(fields[fields.length - 2]) ?? undefined;
      const colName = extractPgString(last);
      if (!colName) return null;
      const res = layout.resolve(qualifier, colName);
      if (res.kind === "local") {
        return classifyPgScalarTypeForExtrema(layout.slots[res.index]?.typeName);
      }
      if (res.kind === "outer") {
        return classifyPgScalarTypeForExtrema(
          resolveSlotTypeAtDepth(layout, res.outerDepth, res.index)
        );
      }
    }
    return null;
  }

  if ("TypeCast" in node && node.TypeCast) {
    const tn = node.TypeCast.typeName;
    if (!tn || (tn.arrayBounds && tn.arrayBounds.length > 0)) return null;
    const names = extractStringList(tn.names);
    const baseName = names[names.length - 1];
    return classifyPgScalarTypeForExtrema(baseName);
  }

  if ("A_Const" in node && node.A_Const) {
    const val = decodeAConst(node.A_Const);
    if (val === null || val === undefined) return null;
    if (typeof val === "number" || typeof val === "bigint") return "numeric";
    if (typeof val === "boolean") return "boolean";
    if (typeof val === "string") return "text";
    return null;
  }

  if ("BoolExpr" in node || "NullTest" in node || "BooleanTest" in node) {
    return "boolean";
  }

  if ("A_Expr" in node && node.A_Expr) {
    const expr = node.A_Expr;
    const op = extractQualifiedNameLast(expr.name);
    if (
      expr.kind === "AEXPR_IN" ||
      expr.kind === "AEXPR_BETWEEN" ||
      expr.kind === "AEXPR_NOT_BETWEEN" ||
      expr.kind === "AEXPR_BETWEEN_SYM" ||
      expr.kind === "AEXPR_NOT_BETWEEN_SYM" ||
      expr.kind === "AEXPR_LIKE" ||
      expr.kind === "AEXPR_ILIKE" ||
      expr.kind === "AEXPR_DISTINCT" ||
      expr.kind === "AEXPR_NOT_DISTINCT" ||
      expr.kind === "AEXPR_OP_ANY" ||
      expr.kind === "AEXPR_OP_ALL" ||
      op === "=" ||
      op === "!=" ||
      op === "<>" ||
      op === "<" ||
      op === "<=" ||
      op === ">" ||
      op === ">="
    ) {
      return "boolean";
    }
    if (expr.kind === "AEXPR_NULLIF") {
      return inferExtremaDomain(expr.lexpr, layout);
    }
    if (
      op === "+" ||
      op === "-" ||
      op === "*" ||
      op === "/" ||
      op === "%" ||
      op === "^" ||
      op === "@" ||
      op === "&" ||
      op === "|" ||
      op === "#" ||
      op === "<<" ||
      op === ">>" ||
      op === "~"
    ) {
      if (!expr.lexpr) {
        return op === "~" || op === "+" || op === "-" || op === "@"
          ? inferExtremaDomain(expr.rexpr, layout) === "numeric"
            ? "numeric"
            : null
          : null;
      }
      const dl = inferExtremaDomain(expr.lexpr, layout);
      const dr = inferExtremaDomain(expr.rexpr, layout);
      return dl === "numeric" && dr === "numeric" ? "numeric" : null;
    }
    if (op === "||") {
      const dl = inferExtremaDomain(expr.lexpr, layout);
      const dr = inferExtremaDomain(expr.rexpr, layout);
      return dl === "text" && dr === "text" ? "text" : null;
    }
    if (op === "->>" || op === "#>>") {
      return "text";
    }
    return null;
  }

  if ("FuncCall" in node && node.FuncCall) {
    const fnName = extractQualifiedNameLast(node.FuncCall.funcname).toLowerCase();
    const args = node.FuncCall.args ?? [];
    if (fnName === "coalesce") {
      return unifyBranchDomains(args, layout);
    }
    if (fnName === "nullif") {
      return inferExtremaDomain(args[0], layout);
    }
    switch (fnName) {
      case "length":
      case "char_length":
      case "character_length":
      case "octet_length":
      case "strpos":
      case "position":
      case "abs":
      case "ceil":
      case "ceiling":
      case "floor":
      case "round":
      case "trunc":
      case "mod":
      case "power":
      case "pow":
      case "sqrt":
      case "sign":
      case "ln":
      case "log":
      case "log10":
      case "exp":
      case "cardinality":
      case "array_length":
      case "array_position":
      case "date_part":
      case "extract":
      case "num_nonnulls":
      case "num_nulls":
        return "numeric";
      case "lower":
      case "upper":
      case "initcap":
      case "btrim":
      case "trim":
      case "ltrim":
      case "rtrim":
      case "substr":
      case "substring":
      case "left":
      case "right":
      case "replace":
      case "split_part":
      case "reverse":
      case "repeat":
      case "lpad":
      case "rpad":
      case "regexp_replace":
      case "concat":
      case "concat_ws":
        return "text";
      case "starts_with":
        return "boolean";
      case "date_trunc":
        return "temporal";
      default:
        return null;
    }
  }

  if ("CoalesceExpr" in node && node.CoalesceExpr) {
    return unifyBranchDomains(node.CoalesceExpr.args ?? [], layout);
  }

  if ("MinMaxExpr" in node && node.MinMaxExpr) {
    return unifyBranchDomains(node.MinMaxExpr.args ?? [], layout);
  }

  if ("NullIf" in node && node.NullIf) {
    const args = (node.NullIf as { args?: Node[] }).args ?? [];
    return inferExtremaDomain(args[0], layout);
  }

  if ("CaseExpr" in node && node.CaseExpr) {
    const resultNodes: Node[] = [];
    for (const w of node.CaseExpr.args ?? []) {
      if ("CaseWhen" in w && w.CaseWhen?.result) {
        resultNodes.push(w.CaseWhen.result);
      }
    }
    if (node.CaseExpr.defresult) {
      resultNodes.push(node.CaseExpr.defresult);
    }
    return unifyBranchDomains(resultNodes, layout);
  }

  return null;
}

function unifyBranchDomains(
  nodes: readonly Node[],
  layout: RowLayout | undefined
): HomogeneousExtremaDomain | null {
  let common: HomogeneousExtremaDomain | null = null;
  for (const n of nodes) {
    if ("A_Const" in n && n.A_Const && decodeAConst(n.A_Const) === null) {
      continue;
    }
    const d = inferExtremaDomain(n, layout);
    if (!d) return null;
    if (common === null) {
      common = d;
    } else if (common !== d) {
      return null;
    }
  }
  return common;
}

export function tryBuildAlgebraicAggSpecs(
  aggCalls: readonly FuncCall[],
  preGroupLayout?: RowLayout
): AlgebraicAggSpec[] | null {
  const specs: AlgebraicAggSpec[] = [];
  for (const fc of aggCalls) {
    if (fc.agg_distinct) return null;
    if (fc.agg_order && fc.agg_order.length > 0) return null;
    const fnName = extractQualifiedNameLast(fc.funcname).toLowerCase();
    const args = fc.args ?? [];
    if (fnName === "count") {
      if (fc.agg_star) {
        specs.push({ kind: "count_star", filterExpr: fc.agg_filter });
      } else if (args.length === 1) {
        specs.push({
          kind: "count_val",
          argExpr: args[0],
          filterExpr: fc.agg_filter,
        });
      } else {
        return null;
      }
    } else if (fnName === "sum" || fnName === "avg") {
      if (args.length !== 1) return null;
      specs.push({
        kind: fnName,
        argExpr: args[0],
        filterExpr: fc.agg_filter,
      });
    } else if (fnName === "bool_and" || fnName === "every") {
      if (args.length !== 1) return null;
      specs.push({
        kind: "bool_and",
        argExpr: args[0],
        filterExpr: fc.agg_filter,
      });
    } else if (fnName === "bool_or") {
      if (args.length !== 1) return null;
      specs.push({
        kind: "bool_or",
        argExpr: args[0],
        filterExpr: fc.agg_filter,
      });
    } else if (fnName === "min" || fnName === "max") {
      if (args.length !== 1) return null;
      const domain = inferExtremaDomain(args[0], preGroupLayout);
      if (!domain) return null;
      specs.push({
        kind: fnName,
        argExpr: args[0],
        filterExpr: fc.agg_filter,
        temporalStrings: domain === "temporal",
      });
    } else {
      return null;
    }
  }
  return specs;
}

function createZeroAlgebraicAccs(
  specs: readonly AlgebraicAggSpec[]
): AlgebraicAccState[] {
  return specs.map((s) => {
    if (s.kind === "count_star" || s.kind === "count_val") {
      return { k: "c", n: 0 };
    }
    if (s.kind === "sum" || s.kind === "avg") {
      return { k: "s", n: 0, bi: "0", fc: 0, fs: 0, nan: 0 };
    }
    if (s.kind === "min" || s.kind === "max") {
      return { k: "m", n: 0, sk: null, vh: null, vj: null };
    }
    return { k: "b", t: 0, f: 0 };
  });
}

function coerceBoolForAgg(val: unknown): boolean | null {
  if (typeof val === "boolean") return val;
  if (typeof val === "string") {
    const s = val.trim().toLowerCase();
    if (s === "true" || s === "t" || s === "1" || s === "yes" || s === "on") {
      return true;
    }
    if (s === "false" || s === "f" || s === "0" || s === "no" || s === "off") {
      return false;
    }
  }
  if (typeof val === "number") return val !== 0;
  return null;
}

function extremaSubOpId(opId: number, aggIdx: number): number {
  return -(opId * 1024 + aggIdx + 1);
}

function applyRowDeltaToAlgebraicAccs(
  specs: readonly AlgebraicAggSpec[],
  accs: AlgebraicAccState[],
  tuple: TupleValues,
  delta: number,
  ctx: EvalContext,
  store: SqliteIvmStateStore,
  handle: string,
  opId: number,
  gKey: string,
  extremaNeedsReseek: boolean[] | null,
  chargeWork?: (units: number) => void,
  chargeMaterializedState?: (deltaUnits: number) => void
): void {
  for (let i = 0; i < specs.length; i++) {
    chargeWork?.(1);
    const spec = specs[i]!;
    if (spec.filterExpr && !evalSqlPredicate(spec.filterExpr, tuple, ctx)) {
      continue;
    }
    const acc = accs[i]!;
    if (spec.kind === "count_star" && acc.k === "c") {
      acc.n += delta;
      continue;
    }
    const val = spec.argExpr ? evalSqlExpr(spec.argExpr, tuple, ctx) : null;
    if (val === null || val === undefined) continue;

    if (spec.kind === "count_val" && acc.k === "c") {
      acc.n += delta;
    } else if ((spec.kind === "sum" || spec.kind === "avg") && acc.k === "s") {
      acc.n += delta;
      if (typeof val === "bigint") {
        acc.bi = (BigInt(acc.bi) + val * BigInt(delta)).toString(10);
      } else if (
        typeof val === "number" &&
        Number.isInteger(val) &&
        Number.isSafeInteger(val)
      ) {
        acc.bi = (BigInt(acc.bi) + BigInt(val) * BigInt(delta)).toString(10);
      } else {
        const num = Number(val);
        if (!Number.isFinite(num)) {
          acc.nan += delta;
        } else {
          acc.fc += delta;
          acc.fs += num * delta;
        }
      }
    } else if ((spec.kind === "min" || spec.kind === "max") && acc.k === "m") {
      const sortHex = encodeScalarExtremaSortKeyHex(
        val,
        spec.kind === "max",
        Boolean(spec.temporalStrings)
      );
      // The sort key of a char(n) value has no padding; the value is kept as it is (#309).
      const valJson = encodeIvmValue(
        extremaKeepsPadding(spec.argExpr, ctx)
          ? evalOutputExpr(spec.argExpr, tuple, ctx)
          : val
      );
      const entryUnits = Math.max(
        1,
        Math.ceil((sortHex.length + valJson.length) / 256)
      );
      chargeWork?.(entryUnits);
      const valHash = computeCompactValHash(valJson);
      const { prevMult, nextMult } = store.addTopKEntryEncoded(
        handle,
        extremaSubOpId(opId, i),
        gKey,
        sortHex,
        valHash,
        valJson,
        delta
      );
      if (prevMult <= 0 && nextMult > 0) {
        chargeMaterializedState?.(entryUnits);
      } else if (prevMult > 0 && nextMult <= 0) {
        chargeMaterializedState?.(-entryUnits);
      }
      acc.n += delta;
      if (delta > 0) {
        if (!extremaNeedsReseek || !extremaNeedsReseek[i]) {
          if (
            acc.sk === null ||
            sortHex < acc.sk ||
            (sortHex === acc.sk && (acc.vh === null || valHash < acc.vh))
          ) {
            acc.sk = sortHex;
            acc.vh = valHash;
            acc.vj = valJson;
          }
        }
      } else if (extremaNeedsReseek) {
        if (acc.sk === null || sortHex <= acc.sk) {
          extremaNeedsReseek[i] = true;
        }
      }
    } else if (acc.k === "b") {
      const b = coerceBoolForAgg(val);
      if (b === true) acc.t += delta;
      else if (b === false) acc.f += delta;
    }
  }
}

function finalizeAlgebraicAccValue(
  spec: AlgebraicAggSpec,
  acc: AlgebraicAccState
): unknown {
  if (acc.k === "c") {
    return Math.max(0, acc.n);
  }
  if (acc.k === "s") {
    if (acc.n <= 0) return null;
    if (acc.nan > 0) return Number.NaN;
    if (spec.kind === "sum") {
      const bi = BigInt(acc.bi);
      if (acc.fc > 0) {
        return Number(bi) + acc.fs;
      }
      const asNum = Number(bi);
      return Number.isSafeInteger(asNum) ? asNum : bi;
    }
    // `avg`
    const total = Number(BigInt(acc.bi)) + acc.fs;
    return total / acc.n;
  }
  if (acc.k === "m") {
    if (acc.n <= 0 || acc.vj === null) return null;
    return decodeIvmValue(acc.vj);
  }
  // `bool_and` / `bool_or`
  if (acc.t + acc.f <= 0) return null;
  return spec.kind === "bool_and" ? acc.f <= 0 : acc.t > 0;
}

/**
 * A group's metadata: correlation key, key values as sent, correlation values; with char(n)
 * keys also the key of the printed form sent (the forms are rows of `ivm_print_forms`).
 */
type GroupMeta = [string, unknown[], unknown[], (string | null)?];

/**
 * **True `O(1)` SQLite Algebraic Ring Group-By Operator** (explicit `GROUP BY` & ungrouped global aggregates).
 * Stores **1 single compact accumulator row per group** in `ivm_group_acc` instead of storing
 * and re-parsing all `N` input tuples of the group!
 */
export function createSqliteAlgebraicGroupByOperator(options: {
  store: SqliteIvmStateStore;
  handle: string;
  opId: number;
  specs: readonly AlgebraicAggSpec[];
  groupExprs: readonly Node[];
  corrIndicesInInput: readonly number[];
  preGroupCtx: EvalContext;
  domainStream?: IStreamBuilder<KeyValue<string, TupleValues>>;
  chargeWork?: (units: number) => void;
  chargeMaterializedState?: (deltaUnits: number) => void;
}): PipedOperator<KeyValue<string, TupleValues>, KeyValue<string, TupleValues>> {
  const {
    store,
    handle,
    opId,
    specs,
    groupExprs,
    corrIndicesInInput,
    preGroupCtx,
    domainStream,
    chargeWork,
    chargeMaterializedState,
  } = options;
  const groupCount = groupExprs.length;
  const paddedGroups = groupExprs.map(
    (ge) =>
      stringKindOf(ge, preGroupCtx) === "bpchar" ||
      arrayStringKind(ge, preGroupCtx) === "bpchar" ||
      padShapeOf(ge, preGroupCtx) === "record"
  );
  const hasPaddedGroups = paddedGroups.some(Boolean);
  const aggCount = specs.length;
  const corrCount = corrIndicesInInput.length;
  const postWidth = groupCount + aggCount + corrCount;
  const isGlobal = groupCount === 0;
  const hasExtremaAggs = specs.some(
    (s) => s.kind === "min" || s.kind === "max"
  );

  return (rowStream) => {
    const rowReader = rowStream.connectReader();
    const domReader =
      isGlobal && domainStream ? domainStream.connectReader() : null;
    const outStream = rowStream.graph.newInput<KeyValue<string, TupleValues>>();

    const operator = {
      hasPendingWork(): boolean {
        return !rowReader.isEmpty() || Boolean(domReader && !domReader.isEmpty());
      },
      run(): void {
        const groupsTodo = new Map<
          string,
          {
            domDelta: number;
            corrKey: string;
            gVals: unknown[];
            corrVals: unknown[];
            hasMetaSample: boolean;
            rows: Array<[TupleValues, number]>;
            /** char(n) keys as printed, with their row counts in this batch (#309). */
            reps: Map<string, { gVals: unknown[]; n: number }>;
          }
        >();

        if (domReader) {
          for (const msg of domReader.drain()) {
            for (const [[corrKey, corrTup], diff] of msg.getInner()) {
              if (diff === 0) continue;
              let b = groupsTodo.get(corrKey);
              if (!b) {
                b = {
                  domDelta: 0,
                  corrKey,
                  gVals: [],
                  corrVals: corrTup.slice(0, corrCount),
                  hasMetaSample: diff > 0,
                  rows: [],
                  reps: new Map(),
                };
                groupsTodo.set(corrKey, b);
              } else if (diff > 0 && !b.hasMetaSample) {
                b.corrVals = corrTup.slice(0, corrCount);
                b.hasMetaSample = true;
              }
              b.domDelta += diff;
            }
          }
        }

        for (const msg of rowReader.drain()) {
          for (const [[corrKey, tup], diff] of msg.getInner()) {
            if (diff === 0) continue;
            // Groups are keyed by the compared values; a char(n) key is kept as Postgres
            // prints it, with its padding (#309).
            const keyVals = isGlobal
              ? []
              : groupExprs.map((ge) => evalSqlExpr(ge, tup, preGroupCtx));
            const gVals = paddedGroups.some(Boolean)
              ? keyVals.map((v, i) => (paddedGroups[i] ? evalOutputExpr(groupExprs[i], tup, preGroupCtx) : v))
              : keyVals;
            const gKey = isGlobal
              ? corrKey
              : `${corrKey}|${canonicalValueKey(keyVals)}`;
            let b = groupsTodo.get(gKey);
            if (!b) {
              b = {
                domDelta: 0,
                corrKey,
                gVals,
                corrVals: corrIndicesInInput.map((idx) => tup[idx]),
                hasMetaSample: diff > 0,
                rows: [[tup, diff]],
                reps: new Map(),
              };
              groupsTodo.set(gKey, b);
            } else {
              if (diff > 0 && !b.hasMetaSample) {
                b.gVals = gVals;
                b.corrVals = corrIndicesInInput.map((idx) => tup[idx]);
                b.hasMetaSample = true;
              }
              b.rows.push([tup, diff]);
            }
            if (hasPaddedGroups) {
              const rk = canonicalValueKey(gVals);
              const r = b.reps.get(rk);
              if (r) r.n += diff;
              else b.reps.set(rk, { gVals, n: diff });
            }
          }
        }

        if (groupsTodo.size === 0) return;
        const emitted: Array<[KeyValue<string, TupleValues>, number]> = [];

        for (const [gKey, batch] of groupsTodo) {
          const prev = store.getGroupAccumulator(handle, opId, gKey);
          let totalMult = prev?.totalMult ?? 0;
          let domainMult = prev?.domainMult ?? 0;
          const accs: AlgebraicAccState[] = prev
            ? (JSON.parse(prev.accJson) as AlgebraicAccState[])
            : createZeroAlgebraicAccs(specs);

          const extremaNeedsReseek = hasExtremaAggs
            ? new Array<boolean>(aggCount).fill(false)
            : null;
          domainMult += batch.domDelta;
          for (const [tup, diff] of batch.rows) {
            totalMult += diff;
            applyRowDeltaToAlgebraicAccs(
              specs,
              accs,
              tup,
              diff,
              preGroupCtx,
              store,
              handle,
              opId,
              gKey,
              extremaNeedsReseek,
              chargeWork,
              chargeMaterializedState
            );
          }

          if (hasExtremaAggs && extremaNeedsReseek) {
            for (let a = 0; a < aggCount; a++) {
              const acc = accs[a]!;
              if (acc.k !== "m") continue;
              if (acc.n <= 0) {
                acc.n = 0;
                acc.sk = null;
                acc.vh = null;
                acc.vj = null;
              } else if (extremaNeedsReseek[a] || acc.vj === null) {
                const top = store.getFirstTopKEntry(
                  handle,
                  extremaSubOpId(opId, a),
                  gKey
                );
                if (top) {
                  acc.sk = top.sortKey;
                  acc.vh = top.valHash;
                  acc.vj = top.valJson;
                } else {
                  acc.sk = null;
                  acc.vh = null;
                  acc.vj = null;
                }
              }
            }
          }

          let meta: GroupMeta = batch.hasMetaSample
            ? [batch.corrKey, batch.gVals, batch.corrVals]
            : prev
              ? decodeIvmValue<GroupMeta>(prev.metaJson)
              : [batch.corrKey, batch.gVals, batch.corrVals];
          if (hasPaddedGroups) {
            // Equal char(n) keys printed differently share the group: it is sent as one of the
            // rows still in it prints it, the one sent so far while it stays. Each printed form
            // is its own indexed row, so a delta reads and writes only the forms it touches.
            const prevMeta = prev ? decodeIvmValue<GroupMeta>(prev.metaJson) : undefined;
            for (const [k, d] of batch.reps) {
              const formJson = encodeIvmValue(d.gVals);
              chargeWork?.(Math.max(1, Math.ceil((k.length + formJson.length) / 256)));
              store.addPrintForm(handle, opId, gKey, k, formJson, d.n, chargeMaterializedState);
            }
            const shownKey = prevMeta?.[3] ?? undefined;
            const keptJson = shownKey !== undefined ? store.getPrintForm(handle, opId, gKey, shownKey) : undefined;
            const shown =
              keptJson !== undefined ? { formKey: shownKey!, formJson: keptJson } : store.firstPrintForm(handle, opId, gKey);
            meta = [
              meta[0],
              shown !== undefined ? decodeIvmValue<unknown[]>(shown.formJson) : meta[1],
              meta[2],
              shown?.formKey ?? null,
            ];
          }

          const prevOutJson = prev?.outJson ?? null;

          // Determine whether this group currently emits an output tuple
          const shouldEmit = isGlobal
            ? domainMult > 0 && (aggCount > 0 || totalMult > 0)
            : totalMult > 0;

          if (!shouldEmit && totalMult <= 0 && domainMult <= 0) {
            if (prevOutJson !== null) {
              emitted.push([
                decodeIvmValue<KeyValue<string, TupleValues>>(prevOutJson),
                -1,
              ]);
            }
            if (prev) {
              store.deleteGroupAccumulator(handle, opId, gKey);
            }
            if (hasPaddedGroups) store.deletePrintForms(handle, opId, gKey);
            continue;
          }

          let nextOutPair: KeyValue<string, TupleValues> | null = null;
          let nextOutJson: string | null = null;

          if (shouldEmit) {
            const out = new Array<unknown>(postWidth);
            for (let g = 0; g < groupCount; g++) out[g] = meta[1][g];
            for (let a = 0; a < aggCount; a++) {
              out[groupCount + a] = finalizeAlgebraicAccValue(
                specs[a]!,
                accs[a]!
              );
            }
            for (let c = 0; c < corrCount; c++) {
              out[groupCount + aggCount + c] = meta[2][c] ?? null;
            }
            nextOutPair = [meta[0], out];
            nextOutJson = encodeIvmValue(nextOutPair);
          }

          if (prevOutJson !== nextOutJson) {
            if (prevOutJson !== null) {
              emitted.push([
                decodeIvmValue<KeyValue<string, TupleValues>>(prevOutJson),
                -1,
              ]);
            }
            if (nextOutPair !== null) {
              emitted.push([nextOutPair, 1]);
            }
          }

          store.putGroupAccumulator(handle, opId, gKey, {
            totalMult,
            domainMult,
            metaJson: hasPaddedGroups || batch.hasMetaSample || !prev ? encodeIvmValue(meta) : prev.metaJson,
            accJson: JSON.stringify(accs),
            outJson: nextOutJson,
          });
        }

        if (emitted.length > 0) {
          outStream.writer.sendData(new MultiSet(emitted));
        }
      },
    };

    rowStream.graph.addOperator(
      operator as unknown as Parameters<typeof rowStream.graph.addOperator>[0]
    );
    return outStream;
  };
}

const TRUE_EXISTS_SUMMARY: SublinkRuntimeValue = {
  kind: "exists",
  value: true,
};

/**
 * **True `O(1)` `EXISTS` Subquery Summary Operator**.
 * Maintains only 1 integer count per `corrKey` in `ivm_index_presence` (zero tuple JSON storage!),
 * emitting `+1` / `-1` transitions strictly on `0 <-> >0` crossings.
 */
export function createSqliteExistsSummaryOperator(
  store: SqliteIvmStateStore,
  handle: string,
  opId: number
): PipedOperator<
  KeyValue<string, TupleValues>,
  KeyValue<string, SublinkRuntimeValue>
> {
  const presenceIndexId = opId * 2;
  return (stream) => {
    const reader = stream.connectReader();
    const outStream =
      stream.graph.newInput<KeyValue<string, SublinkRuntimeValue>>();

    const operator = {
      hasPendingWork(): boolean {
        return !reader.isEmpty();
      },
      run(): void {
        const deltaByCorr = new Map<string, number>();
        for (const msg of reader.drain()) {
          for (const [[corrKey], mult] of msg.getInner()) {
            if (mult === 0) continue;
            deltaByCorr.set(corrKey, (deltaByCorr.get(corrKey) ?? 0) + mult);
          }
        }
        if (deltaByCorr.size === 0) return;

        const out: Array<[KeyValue<string, SublinkRuntimeValue>, number]> = [];
        for (const [corrKey, delta] of deltaByCorr) {
          if (delta === 0) continue;
          const idxKey = encodeIndexKey(corrKey);
          const { prevTotal, nextTotal } = store.addIndexPresenceDelta(
            handle,
            presenceIndexId,
            idxKey,
            delta
          );
          const wasNonEmpty = prevTotal > 0;
          const nowNonEmpty = nextTotal > 0;
          if (!wasNonEmpty && nowNonEmpty) {
            out.push([[corrKey, TRUE_EXISTS_SUMMARY], 1]);
          } else if (wasNonEmpty && !nowNonEmpty) {
            out.push([[corrKey, TRUE_EXISTS_SUMMARY], -1]);
          }
        }

        if (out.length > 0) {
          outStream.writer.sendData(new MultiSet(out));
        }
      },
    };

    stream.graph.addOperator(
      operator as unknown as Parameters<typeof stream.graph.addOperator>[0]
    );
    return outStream;
  };
}

// Force usage reference of EMPTY_EXISTS_SUBLINK so unused-import checks never complain
void EMPTY_EXISTS_SUBLINK;

// ============================================================================
// 5. SQLite-Backed Drop-In `@tanstack/db-ivm` Stream Operators
// ============================================================================

export type JoinMode = "inner" | "left" | "right" | "full" | "anti";

export interface DeltaBucket<K, V> {
  readonly rawKey: K;
  readonly entries: Map<
    string,
    { valJson: string; value: V; mult: number }
  >;
  totalMult: number;
}

export function buildDeltaMapFromItems<K, V>(
  items: ReadonlyArray<[KeyValue<K, V>, number]>
): Map<string, DeltaBucket<K, V>> {
  return buildDeltaMap<K, V>([new MultiSet([...items])]);
}

function buildDeltaMap<K, V>(
  messages: ReadonlyArray<MultiSet<KeyValue<K, V>>>
): Map<string, DeltaBucket<K, V>> {
  const map = new Map<string, DeltaBucket<K, V>>();
  for (const msg of messages) {
    for (const [item, mult] of msg.getInner()) {
      if (mult === 0) continue;
      // Join and reduce state is built here, inside the query's evaluation slice (#70).
      chargeEvalSteps(8);
      const [rawKey, value] = item;
      const idxKey = encodeIndexKey(rawKey);
      let bucket = map.get(idxKey);
      if (!bucket) {
        bucket = { rawKey, entries: new Map(), totalMult: 0 };
        map.set(idxKey, bucket);
      }
      const valJson = encodeIvmValue(value);
      const valHash = computeCompactValHash(valJson);
      const ex = bucket.entries.get(valHash);
      if (!ex) {
        bucket.entries.set(valHash, { valJson, value, mult });
      } else {
        const next = ex.mult + mult;
        if (next === 0) {
          bucket.entries.delete(valHash);
        } else {
          ex.mult = next;
        }
      }
      bucket.totalMult += mult;
    }
  }
  for (const [k, b] of map) {
    if (b.entries.size === 0 && b.totalMult === 0) {
      map.delete(k);
    }
  }
  return map;
}

/** The change on each side joins the other side's changes exactly once.
 * Shared joins supply their uncommitted overlay, including earlier waves. */
function appendJoinCrossTerm<K, A, B>(
  left: ReadonlyMap<string, DeltaBucket<K, A>>,
  right: ReadonlyMap<string, DeltaBucket<K, B>>,
  results: Array<[KeyValue<K, [A, B] | [A, null] | [null, B]>, number]>,
  chargeWork?: (units: number) => void
): void {
  if (!right.size) return;
  for (const [key, a] of left) {
    if (!a.entries.size) continue;
    const b = right.get(key);
    if (!b?.entries.size) continue;
    chargeWork?.(a.entries.size * b.entries.size);
    for (const x of a.entries.values()) {
      for (const y of b.entries.values()) {
        results.push([[a.rawKey, [x.value, y.value]], x.mult * y.mult]);
      }
    }
  }
}

export function createSqliteSharedRightJoinOperator<K, V1, V2>(
  store: SqliteIvmStateStore,
  queryHandle: string,
  opId: number,
  sharedRightHandle: string,
  other: IStreamBuilder<KeyValue<K, V2>>,
  mode: "inner" | "left",
  peekExternalDeltaB: () => ReadonlyMap<string, DeltaBucket<K, V2>> | null,
  chargeWork?: (units: number) => void
): PipedOperator<
  KeyValue<K, V1>,
  KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>
> {
  const indexAId = opId * 2;
  const EMPTY_DELTA_MAP: ReadonlyMap<string, DeltaBucket<K, V2>> = new Map();

  return (streamA) => {
    const readerA = streamA.connectReader();
    const readerB = other.connectReader();
    const outStream = streamA.graph.newInput<
      KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>
    >();
    let lastAppliedExternalRef: ReadonlyMap<string, DeltaBucket<K, V2>> | null =
      null;

    const operator = {
      hasPendingWork(): boolean {
        const ext = peekExternalDeltaB();
        return (
          !readerA.isEmpty() ||
          !readerB.isEmpty() ||
          (ext !== null && ext !== lastAppliedExternalRef)
        );
      },
      run(): void {
        const deltaA = buildDeltaMap<K, V1>(readerA.drain());
        const rawBMessages = readerB.drain();
        const externalB = peekExternalDeltaB();
        const isFirstExtPass =
          externalB !== null && externalB !== lastAppliedExternalRef;
        if (isFirstExtPass) {
          lastAppliedExternalRef = externalB;
        }
        const deltaB: ReadonlyMap<string, DeltaBucket<K, V2>> = externalB
          ? isFirstExtPass
            ? externalB
            : EMPTY_DELTA_MAP
          : buildDeltaMap<K, V2>(rawBMessages);
        // Uncommitted external ΔB overlay on top of `B_shared_old` for any subsequent ΔA wave in the same `graph.run()`
        const uncommittedExtOverlay: ReadonlyMap<string, DeltaBucket<K, V2>> =
          externalB ?? deltaB;

        if (deltaA.size === 0 && deltaB.size === 0) return;

        const results: Array<
          [KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>, number]
        > = [];

        // 1. Inner terms: ΔA ⋈ B_shared_old + A_private_old ⋈ ΔB + ΔA ⋈ uncommittedΔB
        if (deltaA.size > 0) {
          for (const [idxKey, bucketA] of deltaA) {
            if (bucketA.entries.size === 0) continue;
            const bOld = store.getIndexEntries<V2>(
              sharedRightHandle,
              0,
              idxKey
            );
            if (bOld.length === 0) continue;
            chargeWork?.(bucketA.entries.size * bOld.length);
            for (const entryA of bucketA.entries.values()) {
              for (const entryB of bOld) {
                results.push([
                  [bucketA.rawKey, [entryA.value, entryB.value]],
                  entryA.mult * entryB.mult,
                ]);
              }
            }
          }
        }

        if (deltaB.size > 0) {
          for (const [idxKey, bucketB] of deltaB) {
            if (bucketB.entries.size === 0) continue;
            const aOld = store.getIndexEntries<V1>(
              queryHandle,
              indexAId,
              idxKey
            );
            if (aOld.length === 0) continue;
            chargeWork?.(aOld.length * bucketB.entries.size);
            for (const entryA of aOld) {
              for (const entryB of bucketB.entries.values()) {
                results.push([
                  [bucketB.rawKey, [entryA.value, entryB.value]],
                  entryA.mult * entryB.mult,
                ]);
              }
            }
          }
        }

        appendJoinCrossTerm(deltaA, uncommittedExtOverlay, results, chargeWork);

        // 2. Left outer null-extension transitions
        if (mode === "left") {
          for (const [idxKey, bucketA] of deltaA) {
            if (bucketA.entries.size === 0) continue;
            const bBefore = store.getIndexConsolidatedMultiplicity(
              sharedRightHandle,
              0,
              idxKey
            );
            const bAfter =
              bBefore + (uncommittedExtOverlay.get(idxKey)?.totalMult ?? 0);
            if (bAfter === 0) {
              for (const entryA of bucketA.entries.values()) {
                results.push([
                  [bucketA.rawKey, [entryA.value, null]],
                  entryA.mult,
                ]);
              }
            }
          }
          for (const [idxKey, bucketB] of deltaB) {
            if (bucketB.totalMult === 0) continue;
            const bBefore = store.getIndexConsolidatedMultiplicity(
              sharedRightHandle,
              0,
              idxKey
            );
            const bAfter = bBefore + bucketB.totalMult;
            if ((bBefore === 0) === (bAfter === 0)) continue;
            const aOld = store.getIndexEntries<V1>(
              queryHandle,
              indexAId,
              idxKey
            );
            chargeWork?.(aOld.length);
            for (const entryA of aOld) {
              results.push([
                [bucketB.rawKey, [entryA.value, null]],
                bBefore === 0 ? -entryA.mult : entryA.mult,
              ]);
            }
          }
        }

        // 3. Commit ΔA into private `indexA` AND update reverse active-key subscriptions!
        for (const [idxKey, bucketA] of deltaA) {
          for (const [valHash, entryA] of bucketA.entries) {
            store.addIndexEntryEncoded(
              queryHandle,
              indexAId,
              idxKey,
              valHash,
              entryA.valJson,
              entryA.mult,
              false
            );
          }
          if (bucketA.totalMult !== 0) {
            const { prevTotal, nextTotal } = store.addIndexPresenceDelta(
              queryHandle,
              indexAId,
              idxKey,
              bucketA.totalMult
            );
            if (prevTotal === 0 && nextTotal !== 0) {
              store.addSharedKeySubscriber(
                sharedRightHandle,
                idxKey,
                queryHandle
              );
            } else if (prevTotal !== 0 && nextTotal === 0) {
              store.removeSharedKeySubscriber(
                sharedRightHandle,
                idxKey,
                queryHandle
              );
            }
          }
        }

        // When no external coordinator supplied `externalB`, commit `deltaB` directly
        if (!externalB && deltaB.size > 0) {
          store.commitSharedDeltaMap(sharedRightHandle, deltaB);
        }

        if (results.length > 0) {
          outStream.writer.sendData(new MultiSet(results));
        }
      },
    };

    streamA.graph.addOperator(
      operator as unknown as Parameters<typeof streamA.graph.addOperator>[0]
    );
    return outStream;
  };
}

export function createSqliteJoinOperator<K, V1, V2>(
  store: SqliteIvmStateStore,
  handle: string,
  opId: number,
  other: IStreamBuilder<KeyValue<K, V2>>,
  mode: JoinMode,
  chargeWork?: (units: number) => void
): PipedOperator<
  KeyValue<K, V1>,
  KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>
> {
  const indexAId = opId * 2;
  const indexBId = opId * 2 + 1;

  return (streamA) => {
    const readerA = streamA.connectReader();
    const readerB = other.connectReader();
    const outStream = streamA.graph.newInput<
      KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>
    >();

    const operator = {
      hasPendingWork(): boolean {
        return !readerA.isEmpty() || !readerB.isEmpty();
      },
      run(): void {
        const deltaA = buildDeltaMap<K, V1>(readerA.drain());
        const deltaB = buildDeltaMap<K, V2>(readerB.drain());
        if (deltaA.size === 0 && deltaB.size === 0) return;

        const results: Array<
          [KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>, number]
        > = [];

        if (mode !== "anti") {
          if (deltaA.size > 0) {
            for (const [idxKey, bucketA] of deltaA) {
              if (bucketA.entries.size === 0) continue;
              const bOld = store.getIndexEntries<V2>(handle, indexBId, idxKey);
              if (bOld.length === 0) continue;
              chargeWork?.(bucketA.entries.size * bOld.length);
              for (const entryA of bucketA.entries.values()) {
                for (const entryB of bOld) {
                  results.push([
                    [bucketA.rawKey, [entryA.value, entryB.value]],
                    entryA.mult * entryB.mult,
                  ]);
                }
              }
            }
          }

          if (deltaB.size > 0) {
            for (const [idxKey, bucketB] of deltaB) {
              if (bucketB.entries.size === 0) continue;
              const aOld = store.getIndexEntries<V1>(handle, indexAId, idxKey);
              if (aOld.length === 0) continue;
              chargeWork?.(aOld.length * bucketB.entries.size);
              for (const entryA of aOld) {
                for (const entryB of bucketB.entries.values()) {
                  results.push([
                    [bucketB.rawKey, [entryA.value, entryB.value]],
                    entryA.mult * entryB.mult,
                  ]);
                }
              }
            }
          }

          appendJoinCrossTerm(deltaA, deltaB, results, chargeWork);
        }

        if (mode === "left" || mode === "full" || mode === "anti") {
          for (const [idxKey, bucketA] of deltaA) {
            if (bucketA.entries.size === 0) continue;
            const bBefore = store.getIndexConsolidatedMultiplicity(
              handle,
              indexBId,
              idxKey
            );
            const bAfter = bBefore + (deltaB.get(idxKey)?.totalMult ?? 0);
            if (bAfter === 0) {
              for (const entryA of bucketA.entries.values()) {
                results.push([
                  [bucketA.rawKey, [entryA.value, null]],
                  entryA.mult,
                ]);
              }
            }
          }
          for (const [idxKey, bucketB] of deltaB) {
            if (bucketB.totalMult === 0) continue;
            const bBefore = store.getIndexConsolidatedMultiplicity(
              handle,
              indexBId,
              idxKey
            );
            const bAfter = bBefore + bucketB.totalMult;
            if ((bBefore === 0) === (bAfter === 0)) continue;
            const aOld = store.getIndexEntries<V1>(handle, indexAId, idxKey);
            chargeWork?.(aOld.length);
            for (const entryA of aOld) {
              results.push([
                [bucketB.rawKey, [entryA.value, null]],
                bBefore === 0 ? -entryA.mult : entryA.mult,
              ]);
            }
          }
        }

        if (mode === "right" || mode === "full") {
          for (const [idxKey, bucketB] of deltaB) {
            if (bucketB.entries.size === 0) continue;
            const aBefore = store.getIndexConsolidatedMultiplicity(
              handle,
              indexAId,
              idxKey
            );
            const aAfter = aBefore + (deltaA.get(idxKey)?.totalMult ?? 0);
            if (aAfter === 0) {
              for (const entryB of bucketB.entries.values()) {
                results.push([
                  [bucketB.rawKey, [null, entryB.value]],
                  entryB.mult,
                ]);
              }
            }
          }
          for (const [idxKey, bucketA] of deltaA) {
            if (bucketA.totalMult === 0) continue;
            const aBefore = store.getIndexConsolidatedMultiplicity(
              handle,
              indexAId,
              idxKey
            );
            const aAfter = aBefore + bucketA.totalMult;
            if ((aBefore === 0) === (aAfter === 0)) continue;
            const bOld = store.getIndexEntries<V2>(handle, indexBId, idxKey);
            chargeWork?.(bOld.length);
            for (const entryB of bOld) {
              results.push([
                [bucketA.rawKey, [null, entryB.value]],
                aBefore === 0 ? -entryB.mult : entryB.mult,
              ]);
            }
          }
        }

        for (const [idxKey, bucketA] of deltaA) {
          for (const [valHash, entryA] of bucketA.entries) {
            store.addIndexEntryEncoded(
              handle,
              indexAId,
              idxKey,
              valHash,
              entryA.valJson,
              entryA.mult,
              false
            );
          }
          if (bucketA.totalMult !== 0) {
            store.addIndexPresenceDelta(
              handle,
              indexAId,
              idxKey,
              bucketA.totalMult
            );
          }
        }

        for (const [idxKey, bucketB] of deltaB) {
          for (const [valHash, entryB] of bucketB.entries) {
            store.addIndexEntryEncoded(
              handle,
              indexBId,
              idxKey,
              valHash,
              entryB.valJson,
              entryB.mult,
              false
            );
          }
          if (bucketB.totalMult !== 0) {
            store.addIndexPresenceDelta(
              handle,
              indexBId,
              idxKey,
              bucketB.totalMult
            );
          }
        }

        if (results.length > 0) {
          outStream.writer.sendData(new MultiSet(results));
        }
      },
    };

    streamA.graph.addOperator(
      operator as unknown as Parameters<typeof streamA.graph.addOperator>[0]
    );
    return outStream;
  };
}

export function createBoundedInMemoryJoinOperator<K, V1, V2>(
  other: IStreamBuilder<KeyValue<K, V2>>,
  mode: JoinMode,
  chargeWork?: (units: number) => void
): PipedOperator<
  KeyValue<K, V1>,
  KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>
> {
  const indexA = new Map<string, Map<string, { value: V1; mult: number }>>();
  const indexB = new Map<string, Map<string, { value: V2; mult: number }>>();
  const presenceA = new Map<string, number>();
  const presenceB = new Map<string, number>();

  return (streamA) => {
    const readerA = streamA.connectReader();
    const readerB = other.connectReader();
    const outStream = streamA.graph.newInput<
      KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>
    >();

    const operator = {
      hasPendingWork(): boolean {
        return !readerA.isEmpty() || !readerB.isEmpty();
      },
      run(): void {
        const deltaA = buildDeltaMap<K, V1>(readerA.drain());
        const deltaB = buildDeltaMap<K, V2>(readerB.drain());
        if (deltaA.size === 0 && deltaB.size === 0) return;

        const results: Array<
          [KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>, number]
        > = [];

        if (mode !== "anti") {
          if (deltaA.size > 0) {
            for (const [idxKey, bucketA] of deltaA) {
              if (bucketA.entries.size === 0) continue;
              const bOld = indexB.get(idxKey);
              if (!bOld || bOld.size === 0) continue;
              chargeWork?.(bucketA.entries.size * bOld.size);
              for (const entryA of bucketA.entries.values()) {
                for (const entryB of bOld.values()) {
                  results.push([
                    [bucketA.rawKey, [entryA.value, entryB.value]],
                    entryA.mult * entryB.mult,
                  ]);
                }
              }
            }
          }

          if (deltaB.size > 0) {
            for (const [idxKey, bucketB] of deltaB) {
              if (bucketB.entries.size === 0) continue;
              const aOld = indexA.get(idxKey);
              if (!aOld || aOld.size === 0) continue;
              chargeWork?.(aOld.size * bucketB.entries.size);
              for (const entryA of aOld.values()) {
                for (const entryB of bucketB.entries.values()) {
                  results.push([
                    [bucketB.rawKey, [entryA.value, entryB.value]],
                    entryA.mult * entryB.mult,
                  ]);
                }
              }
            }
          }

          appendJoinCrossTerm(deltaA, deltaB, results, chargeWork);
        }

        if (mode === "left" || mode === "full" || mode === "anti") {
          for (const [idxKey, bucketA] of deltaA) {
            if (bucketA.entries.size === 0) continue;
            const bBefore = presenceB.get(idxKey) ?? 0;
            const bAfter = bBefore + (deltaB.get(idxKey)?.totalMult ?? 0);
            if (bAfter === 0) {
              chargeWork?.(bucketA.entries.size);
              for (const entryA of bucketA.entries.values()) {
                results.push([
                  [bucketA.rawKey, [entryA.value, null]],
                  entryA.mult,
                ]);
              }
            }
          }
          for (const [idxKey, bucketB] of deltaB) {
            if (bucketB.totalMult === 0) continue;
            const bBefore = presenceB.get(idxKey) ?? 0;
            const bAfter = bBefore + bucketB.totalMult;
            if ((bBefore === 0) === (bAfter === 0)) continue;
            const aOld = indexA.get(idxKey);
            if (aOld && aOld.size > 0) {
              chargeWork?.(aOld.size);
              for (const entryA of aOld.values()) {
                results.push([
                  [bucketB.rawKey, [entryA.value, null]],
                  bBefore === 0 ? -entryA.mult : entryA.mult,
                ]);
              }
            }
          }
        }

        if (mode === "right" || mode === "full") {
          for (const [idxKey, bucketB] of deltaB) {
            if (bucketB.entries.size === 0) continue;
            const aBefore = presenceA.get(idxKey) ?? 0;
            const aAfter = aBefore + (deltaA.get(idxKey)?.totalMult ?? 0);
            if (aAfter === 0) {
              chargeWork?.(bucketB.entries.size);
              for (const entryB of bucketB.entries.values()) {
                results.push([
                  [bucketB.rawKey, [null, entryB.value]],
                  entryB.mult,
                ]);
              }
            }
          }
          for (const [idxKey, bucketA] of deltaA) {
            if (bucketA.totalMult === 0) continue;
            const aBefore = presenceA.get(idxKey) ?? 0;
            const aAfter = aBefore + bucketA.totalMult;
            if ((aBefore === 0) === (aAfter === 0)) continue;
            const bOld = indexB.get(idxKey);
            if (bOld && bOld.size > 0) {
              chargeWork?.(bOld.size);
              for (const entryB of bOld.values()) {
                results.push([
                  [bucketA.rawKey, [null, entryB.value]],
                  aBefore === 0 ? -entryB.mult : entryB.mult,
                ]);
              }
            }
          }
        }

        for (const [idxKey, bucketA] of deltaA) {
          let mapA = indexA.get(idxKey);
          if (!mapA) {
            mapA = new Map();
            indexA.set(idxKey, mapA);
          }
          for (const [valHash, entryA] of bucketA.entries) {
            const ex = mapA.get(valHash);
            const next = (ex?.mult ?? 0) + entryA.mult;
            if (next === 0) mapA.delete(valHash);
            else mapA.set(valHash, { value: entryA.value, mult: next });
          }
          if (mapA.size === 0) indexA.delete(idxKey);
          if (bucketA.totalMult !== 0) {
            const nextP = (presenceA.get(idxKey) ?? 0) + bucketA.totalMult;
            if (nextP === 0) presenceA.delete(idxKey);
            else presenceA.set(idxKey, nextP);
          }
        }

        for (const [idxKey, bucketB] of deltaB) {
          let mapB = indexB.get(idxKey);
          if (!mapB) {
            mapB = new Map();
            indexB.set(idxKey, mapB);
          }
          for (const [valHash, entryB] of bucketB.entries) {
            const ex = mapB.get(valHash);
            const next = (ex?.mult ?? 0) + entryB.mult;
            if (next === 0) mapB.delete(valHash);
            else mapB.set(valHash, { value: entryB.value, mult: next });
          }
          if (mapB.size === 0) indexB.delete(idxKey);
          if (bucketB.totalMult !== 0) {
            const nextP = (presenceB.get(idxKey) ?? 0) + bucketB.totalMult;
            if (nextP === 0) presenceB.delete(idxKey);
            else presenceB.set(idxKey, nextP);
          }
        }

        if (results.length > 0) {
          outStream.writer.sendData(new MultiSet(results));
        }
      },
    };

    streamA.graph.addOperator(
      operator as unknown as Parameters<typeof streamA.graph.addOperator>[0]
    );
    return outStream;
  };
}

type OutputSlice<V> = Map<string, { valJson: string; tuple: V; count: number }>;

/** Reduce and Top-K both replace a multiset for one key. Emit removals
 * before additions, preserving the order of each input and skipping zero deltas. */
function applyOutputDiff<K, V>(
  store: SqliteIvmStateStore,
  handle: string,
  indexId: number,
  idxKey: string,
  rawKey: K,
  previous: Array<{ valHash: string; valJson: string; value: V; mult: number }>,
  next: OutputSlice<V>,
  result: Array<[KeyValue<K, V>, number]>
): void {
  const counts = new Map<string, number>();
  for (const { valHash, valJson, value, mult } of previous) {
    if (next.has(valHash)) {
      counts.set(valHash, mult);
    } else {
      result.push([[rawKey, value], -mult]);
      store.addIndexEntryEncoded(handle, indexId, idxKey, valHash, valJson, -mult, false);
    }
  }
  for (const [hash, entry] of next) {
    const delta = entry.count - (counts.get(hash) ?? 0);
    if (delta === 0) continue;
    result.push([[rawKey, entry.tuple], delta]);
    store.addIndexEntryEncoded(handle, indexId, idxKey, hash, entry.valJson, delta, false);
  }
}

export function createSqliteReduceOperator<K, V1, V2>(
  store: SqliteIvmStateStore,
  handle: string,
  opId: number,
  fn: (values: Array<[V1, number]>) => Array<[V2, number]>,
  chargeWork?: (units: number) => void
): PipedOperator<KeyValue<K, V1>, KeyValue<K, V2>> {
  const indexInId = opId * 2;
  const indexOutId = opId * 2 + 1;

  return (stream) => {
    const reader = stream.connectReader();
    const outStream = stream.graph.newInput<KeyValue<K, V2>>();

    const operator = {
      hasPendingWork(): boolean {
        return !reader.isEmpty();
      },
      run(): void {
        const keysTodo = new Map<string, K>();
        for (const msg of reader.drain()) {
          for (const [item, mult] of msg.getInner()) {
            if (mult === 0) continue;
            const [rawKey, value] = item;
            const idxKey = encodeIndexKey(rawKey);
            const valJson = encodeIvmValue(value);
            chargeWork?.(Math.max(1, Math.ceil(valJson.length / 256)));
            const valHash = computeCompactValHash(valJson);
            store.addIndexEntryEncoded(
              handle,
              indexInId,
              idxKey,
              valHash,
              valJson,
              mult,
              false
            );
            if (!keysTodo.has(idxKey)) {
              keysTodo.set(idxKey, rawKey);
            }
          }
        }

        if (keysTodo.size === 0) return;
        const result: Array<[KeyValue<K, V2>, number]> = [];

        for (const [idxKey, rawKey] of keysTodo) {
          const currEntries = store.getIndexEntries<V1>(
            handle,
            indexInId,
            idxKey
          );
          chargeWork?.(currEntries.length);
          const currPairs: Array<[V1, number]> = currEntries.map((e) => [
            e.value,
            e.mult,
          ]);
          const oldOutEntries = store.getIndexEntries<V2>(
            handle,
            indexOutId,
            idxKey
          );
          const rawNewOut = fn(currPairs);

          const newOutMap: OutputSlice<V2> = new Map();
          for (const [val, mult] of rawNewOut) {
            if (mult === 0) continue;
            const valJson = encodeIvmValue(val);
            const valHash = computeCompactValHash(valJson);
            const ex = newOutMap.get(valHash);
            if (ex) {
              ex.count += mult;
              if (ex.count === 0) newOutMap.delete(valHash);
            } else {
              newOutMap.set(valHash, { valJson, tuple: val, count: mult });
            }
          }

          applyOutputDiff(store, handle, indexOutId, idxKey, rawKey, oldOutEntries, newOutMap, result);
        }

        if (result.length > 0) {
          outStream.writer.sendData(new MultiSet(result));
        }
      },
    };

    stream.graph.addOperator(
      operator as unknown as Parameters<typeof stream.graph.addOperator>[0]
    );
    return outStream;
  };
}

export function createSqliteDistinctOperator<K, V>(
  store: SqliteIvmStateStore,
  handle: string,
  opId: number,
  by: (item: KeyValue<K, V>) => unknown,
  chargeWork?: (units: number) => void,
  rep?: (payload: V) => string,
  chargeMaterializedState?: (deltaUnits: number) => void
): PipedOperator<KeyValue<K, V>, KeyValue<number, V>> {
  if (rep) return createSqliteRepDistinctOperator(store, handle, opId, by, rep, chargeWork, chargeMaterializedState);
  return (stream) => {
    const reader = stream.connectReader();
    const outStream = stream.graph.newInput<KeyValue<number, V>>();

    const operator = {
      hasPendingWork(): boolean {
        return !reader.isEmpty();
      },
      run(): void {
        const batchById = new Map<string, { payload: V; diff: number }>();
        for (const msg of reader.drain()) {
          for (const [item, diff] of msg.getInner()) {
            if (diff === 0) continue;
            const rawId = by(item);
            const idKey =
              typeof rawId === "string" ? rawId : encodeIvmValue(rawId);
            chargeWork?.(Math.max(1, Math.ceil(idKey.length / 256)));
            const ex = batchById.get(idKey);
            if (!ex) {
              batchById.set(idKey, { payload: item[1], diff });
            } else {
              ex.diff += diff;
              if (diff > 0) ex.payload = item[1];
            }
          }
        }

        if (batchById.size === 0) return;
        const result: Array<[KeyValue<number, V>, number]> = [];

        for (const [idKey, { payload, diff }] of batchById) {
          if (diff === 0) continue;
          const transition = store.applyDistinctDelta<V>(
            handle,
            opId,
            idKey,
            payload,
            diff
          );
          if (transition) {
            result.push([[0, transition.emitPayload], transition.emitDelta]);
          }
        }

        if (result.length > 0) {
          outStream.writer.sendData(new MultiSet(result));
        }
      },
    };

    stream.graph.addOperator(
      operator as unknown as Parameters<typeof stream.graph.addOperator>[0]
    );
    return outStream;
  };
}

/**
 * DISTINCT whose equal keys can print differently (char(n) values differing only in padding):
 * keeps a count per printed form so the output follows a surviving form when the shown one's
 * rows are deleted (#309).
 */
function createSqliteRepDistinctOperator<K, V>(
  store: SqliteIvmStateStore,
  handle: string,
  opId: number,
  by: (item: KeyValue<K, V>) => unknown,
  rep: (payload: V) => string,
  chargeWork?: (units: number) => void,
  chargeMaterializedState?: (deltaUnits: number) => void
): PipedOperator<KeyValue<K, V>, KeyValue<number, V>> {
  return (stream) => {
    const reader = stream.connectReader();
    const outStream = stream.graph.newInput<KeyValue<number, V>>();
    const operator = {
      hasPendingWork(): boolean {
        return !reader.isEmpty();
      },
      run(): void {
        const batch = new Map<string, Map<string, { payload: V; diff: number }>>();
        for (const msg of reader.drain()) {
          for (const [item, diff] of msg.getInner()) {
            if (diff === 0) continue;
            const rawId = by(item);
            const idKey = typeof rawId === "string" ? rawId : encodeIvmValue(rawId);
            const repKey = rep(item[1]);
            chargeWork?.(Math.max(1, Math.ceil((idKey.length + repKey.length) / 256)));
            let forms = batch.get(idKey);
            if (!forms) batch.set(idKey, (forms = new Map()));
            const ex = forms.get(repKey);
            if (!ex) forms.set(repKey, { payload: item[1], diff });
            else {
              ex.diff += diff;
              if (diff > 0) ex.payload = item[1];
            }
          }
        }
        const net = new Map<string, { payload: V; diff: number; key: string }>();
        for (const [idKey, forms] of batch) {
          // Additions first, so a form replacing a deleted one in the same batch is shown.
          const ordered = [...forms].sort((a, b) => b[1].diff - a[1].diff);
          for (const [repKey, { payload, diff }] of ordered) {
            if (diff === 0) continue;
            for (const [p, d] of store.applyDistinctRepDelta<V>(handle, opId, idKey, repKey, payload, diff, chargeMaterializedState)) {
              const k = encodeIvmValue(p);
              const e = net.get(k);
              if (e) e.diff += d;
              else net.set(k, { payload: p, diff: d, key: k });
            }
          }
        }
        const result: Array<[KeyValue<number, V>, number]> = [];
        for (const { payload, diff } of net.values()) if (diff !== 0) result.push([[0, payload], diff]);
        if (result.length > 0) outStream.writer.sendData(new MultiSet(result));
      },
    };
    stream.graph.addOperator(
      operator as unknown as Parameters<typeof stream.graph.addOperator>[0]
    );
    return outStream;
  };
}

export function createSqliteTopKOperator(
  store: SqliteIvmStateStore,
  handle: string,
  opId: number,
  sortNodes: readonly Node[],
  limitNode: Node | undefined,
  offsetNode: Node | undefined,
  evalCtx: EvalContext,
  canonicalTieBreakFn: (tuple: TupleValues) => string,
  chargeWork?: (units: number) => void,
  chargeMaterializedState?: (deltaUnits: number) => void
): PipedOperator<KeyValue<string, TupleValues>, KeyValue<string, TupleValues>> {
  const indexOutId = opId * 2 + 1;
  const sortSpecs = sortNodes
    .map((n) => ("SortBy" in n && n.SortBy ? n.SortBy : null))
    .filter((s): s is SortBy => s !== null);

  return (stream) => {
    const reader = stream.connectReader();
    const outStream = stream.graph.newInput<KeyValue<string, TupleValues>>();

    const operator = {
      hasPendingWork(): boolean {
        return !reader.isEmpty();
      },
      run(): void {
        const corrKeysTodo = new Set<string>();
        for (const msg of reader.drain()) {
          for (const [[corrKey, tuple], diff] of msg.getInner()) {
            if (diff === 0) continue;
            const tieKey = canonicalTieBreakFn(tuple);
            const { key, logicalLength } = encodeTopKKey(
              sortSpecs,
              tuple,
              evalCtx,
              tieKey
            );
            const valJson = encodeIvmValue(tuple);
            const entryUnits = Math.max(
              1,
              Math.ceil((logicalLength + valJson.length) / 256)
            );
            chargeWork?.(entryUnits);
            const valHash = computeCompactValHash(valJson);
            const { prevMult, nextMult } = store.addTopKEntryEncoded(
              handle,
              opId,
              corrKey,
              key,
              valHash,
              valJson,
              diff
            );
            if (prevMult <= 0 && nextMult > 0) {
              chargeMaterializedState?.(entryUnits);
            } else if (prevMult > 0 && nextMult <= 0) {
              chargeMaterializedState?.(-entryUnits);
            }
            corrKeysTodo.add(corrKey);
          }
        }

        if (corrKeysTodo.size === 0) return;
        const result: Array<[KeyValue<string, TupleValues>, number]> = [];

        for (const corrKey of corrKeysTodo) {
          const idxKey = encodeIndexKey(corrKey);
          const oldOutEntries = store.getIndexEntries<TupleValues>(
            handle,
            indexOutId,
            idxKey
          );

          const sampleTuple = store.getFirstTopKSampleTuple(
            handle,
            opId,
            corrKey
          );

          let newSliceMap: OutputSlice<TupleValues>;

          if (!sampleTuple) {
            newSliceMap = new Map();
          } else {
            const limitRaw = limitNode
              ? evalSqlExpr(limitNode, sampleTuple, evalCtx)
              : null;
            const offsetRaw = offsetNode
              ? evalSqlExpr(offsetNode, sampleTuple, evalCtx)
              : 0;
            const offsetNum =
              offsetRaw === null || offsetRaw === undefined
                ? 0
                : Math.max(0, Number(offsetRaw));
            const limitNum =
              limitRaw === null || limitRaw === undefined
                ? null
                : Math.max(0, Number(limitRaw));

            newSliceMap = store.readTopKSlice(
              handle,
              opId,
              corrKey,
              offsetNum,
              limitNum
            );
          }

          applyOutputDiff(store, handle, indexOutId, idxKey, corrKey, oldOutEntries, newSliceMap, result);
        }

        if (result.length > 0) {
          outStream.writer.sendData(new MultiSet(result));
        }
      },
    };

    stream.graph.addOperator(
      operator as unknown as Parameters<typeof stream.graph.addOperator>[0]
    );
    return outStream;
  };
}
