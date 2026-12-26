/**
 * Scoped Row Layout & PostgreSQL Expression, Cast, 3-Valued Logic, Aggregate,
 * and Window Function Evaluator over `libpg-query` AST nodes.
 */

import { createHash } from "node:crypto";
import type {
  A_Expr,
  FuncCall,
  Node,
  SortBy,
  SubLink,
  TypeName,
  WindowDef,
} from "libpg-query";
import type { RowData } from "../types.ts";
import { JSON_NULL, pgArrayParser } from "../pg/oids.ts";
import { getOwn, setOwn } from "../own-keys.ts";
import {
  codePointLength,
  matchSqlLike,
  trimChars,
  trimSpaces,
} from "../where/evaluator.ts";
import { pgJsonbContains } from "../where/jsonb.ts";
import { parsePgInteger, PgNumeric, roundHalfEven } from "../where/numeric.ts";
import { approxValueBytes, chargeBuiltValue, chargeEvalSteps } from "./eval-limits.ts";
import { regexReplace, regexTest } from "./safe-regex.ts";
import {
  decodeAConst,
  extractPgString,
  extractQualifiedNameLast,
  extractStringList,
  LiveSqlValidationError,
} from "./pg-ast.ts";

export type TupleValues = readonly unknown[];

/** Wrapper distinguishing a SQL `ROW(a, b)` composite tuple from a SQL `ARRAY[a, b]`. */
export class SqlRowTuple {
  public readonly elements: readonly unknown[];
  constructor(elements: readonly unknown[]) {
    this.elements = elements;
  }
}

export type SqlTemporalKind = "date" | "timestamp" | "timestamptz";

/**
 * Type-aware PostgreSQL temporal value (`date`, `timestamp`, `timestamptz`) retaining
 * both the original display string and 64-bit microsecond instant for exact equality,
 * ordering, hashing, and window peer detection.
 */
export class SqlTimestamp {
  public readonly raw: string;
  public readonly micros: bigint;
  public readonly kind: SqlTemporalKind;

  constructor(raw: string, micros: bigint, kind: SqlTemporalKind = "timestamptz") {
    this.raw = raw;
    this.micros = micros;
    this.kind = kind;
  }

  public toString(): string {
    return this.raw;
  }

  public toJSON(): string {
    return this.raw;
  }
}

export interface ColumnSlot {
  /** Table or range alias in current FROM scope ("" for anonymous/merged USING columns). */
  readonly tableAlias: string;
  /** Column name. */
  readonly name: string;
  /** Position inside `TupleValues`. */
  readonly index: number;
  /** Optional PostgreSQL column type name (`int4`, `text`, `bool`, etc.). */
  readonly typeName?: string;
  /** Hidden from `SELECT *` expansion (e.g. superseded USING/NATURAL raw side or synthetic internal slot). */
  readonly hiddenFromStar?: boolean;
  /** Only resolvable via `tableAlias.name`, skipped during unqualified column lookup. */
  readonly qualifiedOnly?: boolean;
  /**
   * An input column that a `USING`/`NATURAL` join merged: an unqualified name means the merged
   * column, so this one is reachable only qualified. Marked by slot, not by name, so it holds
   * when the `USING` name differs from the column's by case (#165) and through later joins.
   */
  readonly usingMerged?: boolean;
  /** Synthetic internal slot (correlation / sublink / precomputed agg) hidden from unqualified column resolution. */
  readonly internal?: boolean;
}

export type ColumnResolution =
  | { kind: "local"; index: number; typeName?: string }
  | {
      kind: "outer";
      outerDepth: number;
      index: number;
      key: string;
      typeName?: string;
    }
  | { kind: "ambiguous"; description: string }
  | { kind: "missing"; description: string };

function pushIndex(map: Map<string, number[]>, key: string, index: number): void {
  const list = map.get(key);
  if (list) list.push(index);
  else map.set(key, [index]);
}

/**
 * Index of the column `name` in `columns`: the one spelled exactly so, else the only one
 * that differs from it by case alone, else -1.
 */
export function findColumnIndex(
  columns: ReadonlyArray<{ name: string }>,
  name: string
): number {
  const exact = columns.findIndex((c) => c.name === name);
  if (exact >= 0) return exact;
  const lower = name.toLowerCase();
  let found = -1;
  for (let i = 0; i < columns.length; i++) {
    if (columns[i]!.name.toLowerCase() !== lower) continue;
    if (found >= 0) return -1;
    found = i;
  }
  return found;
}

/** Column positions by name. `RowLayout`s with the same columns share one. */
interface LayoutNames {
  readonly byQualified: ReadonlyMap<string, number[]>;
  readonly byUnqualified: ReadonlyMap<string, number[]>;
  /**
   * The same, keyed by the exact column name. Postgres has already folded unquoted names
   * to lower case, so `"Id"` and `id` are different columns: an exact match wins over one
   * that only differs by case (#118).
   */
  readonly byQualifiedExact: ReadonlyMap<string, number[]>;
  readonly byUnqualifiedExact: ReadonlyMap<string, number[]>;
}

/**
 * Every live query keeps several layouts over the same few tables, and these maps were
 * almost half of its heap. Held weakly: they go away with the last layout that uses them.
 */
const sharedLayoutNames = new Map<string, WeakRef<LayoutNames>>();
const droppedLayoutNames = new FinalizationRegistry<string>((key) => {
  if (!sharedLayoutNames.get(key)?.deref()) sharedLayoutNames.delete(key);
});

function layoutNames(slots: readonly ColumnSlot[]): LayoutNames {
  const parts: unknown[] = [];
  for (const slot of slots) {
    if (slot.internal) continue;
    parts.push(slot.index, slot.tableAlias, slot.name, !slot.qualifiedOnly && !slot.usingMerged);
  }
  const key = createHash("sha256").update(JSON.stringify(parts)).digest("base64");
  const shared = sharedLayoutNames.get(key)?.deref();
  if (shared) return shared;

  const byQualified = new Map<string, number[]>();
  const byUnqualified = new Map<string, number[]>();
  const byQualifiedExact = new Map<string, number[]>();
  const byUnqualifiedExact = new Map<string, number[]>();
  for (const slot of slots) {
    if (slot.internal) continue;
    const colLower = slot.name.toLowerCase();
    if (slot.tableAlias) {
      const alias = slot.tableAlias.toLowerCase();
      pushIndex(byQualified, `${alias}.${colLower}`, slot.index);
      pushIndex(byQualifiedExact, `${alias}.${slot.name}`, slot.index);
    }
    if (!slot.qualifiedOnly && !slot.usingMerged) {
      pushIndex(byUnqualified, colLower, slot.index);
      pushIndex(byUnqualifiedExact, slot.name, slot.index);
    }
  }
  const names = { byQualified, byUnqualified, byQualifiedExact, byUnqualifiedExact };
  sharedLayoutNames.set(key, new WeakRef(names));
  droppedLayoutNames.register(names, key);
  return names;
}

export class RowLayout {
  public readonly slots: readonly ColumnSlot[];
  public readonly parent?: RowLayout;
  private readonly names: LayoutNames;
  /** USING columns by exact name, and by lower-cased name as a fallback. */
  private readonly mergedUsingByCol = new Map<string, number>();
  private readonly mergedUsingByColLower = new Map<string, number>();

  constructor(
    slots: readonly ColumnSlot[],
    options?: {
      parent?: RowLayout;
      mergedUsingColumns?: ReadonlyMap<string, number>;
    }
  ) {
    this.slots = slots;
    this.parent = options?.parent;
    if (options?.mergedUsingColumns) {
      for (const [k, idx] of options.mergedUsingColumns) {
        this.mergedUsingByCol.set(k, idx);
        this.mergedUsingByColLower.set(k.toLowerCase(), idx);
      }
    }

    this.names = layoutNames(slots);
  }

  public get width(): number {
    return this.slots.length;
  }

  public resolve(
    qualifier: string | undefined,
    colName: string
  ): ColumnResolution {
    return this.resolveInternal(qualifier, colName, 0);
  }

  private resolveInternal(
    qualifier: string | undefined,
    colName: string,
    depth: number
  ): ColumnResolution {
    const colLower = colName.toLowerCase();
    if (qualifier) {
      const qKey = `${qualifier.toLowerCase()}.${colLower}`;
      const hits =
        this.names.byQualifiedExact.get(`${qualifier.toLowerCase()}.${colName}`) ??
        this.names.byQualified.get(qKey);
      if (hits && hits.length === 1) {
        const idx = hits[0]!;
        const typeName = this.slots[idx]?.typeName;
        return depth === 0
          ? { kind: "local", index: idx, typeName }
          : {
              kind: "outer",
              outerDepth: depth,
              index: idx,
              key: `${depth}:${idx}`,
              typeName,
            };
      }
      if (hits && hits.length > 1) {
        return {
          kind: "ambiguous",
          description: `column reference "${qualifier}.${colName}" is ambiguous`,
        };
      }
    } else {
      const exactHits = this.names.byUnqualifiedExact.get(colName);
      const mergedIdx =
        this.mergedUsingByCol.get(colName) ??
        (exactHits ? undefined : this.mergedUsingByColLower.get(colLower));
      if (mergedIdx !== undefined) {
        const typeName = this.slots[mergedIdx]?.typeName;
        return depth === 0
          ? { kind: "local", index: mergedIdx, typeName }
          : {
              kind: "outer",
              outerDepth: depth,
              index: mergedIdx,
              key: `${depth}:${mergedIdx}`,
              typeName,
            };
      }
      const hits = exactHits ?? this.names.byUnqualified.get(colLower);
      if (hits && hits.length === 1) {
        const idx = hits[0]!;
        const typeName = this.slots[idx]?.typeName;
        return depth === 0
          ? { kind: "local", index: idx, typeName }
          : {
              kind: "outer",
              outerDepth: depth,
              index: idx,
              key: `${depth}:${idx}`,
              typeName,
            };
      }
      if (hits && hits.length > 1) {
        return {
          kind: "ambiguous",
          description: `column reference "${colName}" is ambiguous`,
        };
      }
    }

    if (this.parent) {
      return this.parent.resolveInternal(qualifier, colName, depth + 1);
    }

    return {
      kind: "missing",
      description: qualifier
        ? `column "${qualifier}.${colName}" does not exist`
        : `column "${colName}" does not exist`,
    };
  }

  public expandStar(
    qualifier?: string
  ): Array<{ name: string; index: number; tableAlias: string }> {
    const out: Array<{ name: string; index: number; tableAlias: string }> = [];
    if (qualifier) {
      const qLower = qualifier.toLowerCase();
      let matchedAlias = false;
      for (const slot of this.slots) {
        if (slot.internal) continue;
        if (slot.tableAlias.toLowerCase() === qLower) {
          matchedAlias = true;
          out.push({
            name: slot.name,
            index: slot.index,
            tableAlias: slot.tableAlias,
          });
        }
      }
      if (!matchedAlias) {
        throw new LiveSqlValidationError(
          `missing FROM-clause entry for table "${qualifier}"`
        );
      }
      return out;
    }

    for (const slot of this.slots) {
      if (slot.internal || slot.hiddenFromStar) continue;
      out.push({
        name: slot.name,
        index: slot.index,
        tableAlias: slot.tableAlias,
      });
    }
    return out;
  }
}

export type SublinkRuntimeValue =
  | { kind: "exists"; value: boolean }
  | { kind: "scalar"; count: number; value: unknown }
  | { kind: "array"; values: readonly unknown[] }
  | {
      kind: "set";
      totalRows: number;
      hasNullScalar: boolean;
      exactKeys: ReadonlySet<string>;
      distinctValues: readonly unknown[];
    };

export const EMPTY_EXISTS_SUBLINK: SublinkRuntimeValue = {
  kind: "exists",
  value: false,
};
export const EMPTY_SCALAR_SUBLINK: SublinkRuntimeValue = {
  kind: "scalar",
  count: 0,
  value: null,
};
export const EMPTY_ARRAY_SUBLINK: SublinkRuntimeValue = {
  kind: "array",
  values: [],
};
export const EMPTY_SET_SUBLINK: Extract<SublinkRuntimeValue, { kind: "set" }> = {
  kind: "set",
  totalRows: 0,
  hasNullScalar: false,
  exactKeys: new Set<string>(),
  distinctValues: [],
};

export interface EvalContext {
  readonly layout: RowLayout;
  readonly params: readonly unknown[];
  /** Maps outer correlation key (`"${outerDepth}:${index}"`) -> local slot index in `tuple` (or direct value map). */
  readonly outerSlotMap?: ReadonlyMap<string, number>;
  readonly outerDirectValues?: ReadonlyMap<string, unknown>;
  /** Maps `AstNode` object identity (SubLink / FuncCall agg / window) -> local slot index or computed value. */
  readonly sublinkSlotMap?: ReadonlyMap<object, number>;
  readonly precomputedNodeValues?: ReadonlyMap<object, unknown>;
}

/**
 * Produces a canonical, type-tagged string key for SQL equality (`=`) and `IS NOT DISTINCT FROM`
 * hashing so `1` (`number`) and `1n` (`bigint`) hash identically while `"1"` (`string`), `true`,
 * and `null` stay distinct.
 */
export function canonicalValueKey(val: unknown): string {
  if (val === null || val === undefined) return "N";
  if (val === JSON_NULL) return "JN:null";
  if (typeof val === "boolean") return val ? "B:1" : "B:0";
  if (typeof val === "number") {
    if (Number.isNaN(val)) return "F:NaN";
    if (Object.is(val, -0) || val === 0) return "D:0";
    return `D:${val}`;
  }
  if (typeof val === "bigint") {
    return `D:${val.toString(10)}`;
  }
  if (typeof val === "string") {
    return `S:${JSON.stringify(val)}`;
  }
  if (val instanceof SqlTimestamp) {
    return `TS:${val.micros.toString(10)}`;
  }
  if (val instanceof Date) {
    return `TS:${(BigInt(val.getTime()) * 1000n).toString(10)}`;
  }
  if (val instanceof SqlRowTuple) {
    return `R:[${val.elements.map(canonicalValueKey).join(",")}]`;
  }
  if (val instanceof Set) {
    return `SET:[${[...val].map(canonicalValueKey).sort().join(",")}]`;
  }
  if (Array.isArray(val)) {
    return `A:[${val.map(canonicalValueKey).join(",")}]`;
  }
  if (typeof val === "object") {
    const rec = val as Record<string, unknown>;
    const entries = Object.keys(rec)
      .sort()
      .map((k) => `${JSON.stringify(k)}:${canonicalValueKey(rec[k])}`);
    return `O:{${entries.join(",")}}`;
  }
  return `U:${String(val)}`;
}

/** Compare output rows without serializing unchanged values or wire strings. */
export function shallowEqualRows(a: RowData, b: RowData): boolean {
  const keys = Object.keys(a);
  if (keys.length !== Object.keys(b).length) return false;
  for (const k of keys) {
    const x = a[k];
    const y = b[k];
    if (x === y) continue;
    if (typeof x === "string" && typeof y === "string") return false;
    if (canonicalValueKey(x) !== canonicalValueKey(y)) return false;
  }
  return true;
}

export function containsAnyNull(val: unknown): boolean {
  if (val === null || val === undefined) return true;
  if (val instanceof SqlRowTuple) {
    return val.elements.some(containsAnyNull);
  }
  return false;
}

function toNumericIfBothNumeric(
  a: unknown,
  b: unknown
): [number | bigint, number | bigint] | null {
  const na = parseNumericOperand(a);
  if (na === null) return null;
  const nb = parseNumericOperand(b);
  if (nb === null) return null;
  return [na, nb];
}

function parseNumericOperand(v: unknown): number | bigint | null {
  if (typeof v === "number") return v;
  if (typeof v === "bigint") return v;
  if (typeof v === "string") {
    const t = v.trim();
    if (t.length === 0) return null;
    if (/^-?\d+$/.test(t)) {
      const n = Number(t);
      return Number.isSafeInteger(n) ? n : BigInt(t);
    }
    const n = Number(t);
    if (!Number.isNaN(n)) return n;
  }
  return null;
}

function compareNumbersOrBigInts(
  a: number | bigint,
  b: number | bigint
): number {
  if (typeof a === "number" && Number.isNaN(a)) {
    return typeof b === "number" && Number.isNaN(b) ? 0 : 1;
  }
  if (typeof b === "number" && Number.isNaN(b)) {
    return -1;
  }
  if (typeof a === typeof b) {
    return a < b ? -1 : a > b ? 1 : 0;
  }
  const fa = Number(a);
  const fb = Number(b);
  if (Number.isSafeInteger(fa) && Number.isSafeInteger(fb)) {
    return fa < fb ? -1 : fa > fb ? 1 : 0;
  }
  if (typeof a === "bigint" && typeof b === "number") {
    if (!Number.isFinite(b)) return b > 0 ? -1 : 1;
    const truncB = BigInt(Math.trunc(b));
    if (a < truncB) return -1;
    if (a > truncB) return 1;
    const frac = b - Math.trunc(b);
    return frac === 0 ? 0 : frac > 0 ? -1 : 1;
  }
  if (typeof a === "number" && typeof b === "bigint") {
    return -compareNumbersOrBigInts(b, a);
  }
  return fa < fb ? -1 : fa > fb ? 1 : 0;
}

/**
 * Compares two non-null SQL scalar/array/json values (`-1 | 0 | 1`).
 */
export function sqlCompareNonNull(a: unknown, b: unknown): number {
  if (a === b) return 0;

  if (
    (typeof a === "number" || typeof a === "bigint") &&
    (typeof b === "number" || typeof b === "bigint")
  ) {
    return compareNumbersOrBigInts(a, b);
  }

  if (
    (typeof a === "number" || typeof a === "bigint" || typeof b === "number" || typeof b === "bigint") &&
    (typeof a === "string" || typeof b === "string")
  ) {
    const pair = toNumericIfBothNumeric(a, b);
    if (pair) return compareNumbersOrBigInts(pair[0], pair[1]);
  }

  if (typeof a === "boolean" || typeof b === "boolean") {
    const ba = coerceToBool(a);
    const bb = coerceToBool(b);
    if (ba !== null && bb !== null) {
      return ba === bb ? 0 : ba ? 1 : -1;
    }
  }

  if (
    a instanceof SqlTimestamp ||
    b instanceof SqlTimestamp ||
    a instanceof Date ||
    b instanceof Date
  ) {
    const ma = extractTemporalMicros(a);
    const mb = extractTemporalMicros(b);
    if (ma !== null && mb !== null) {
      return ma < mb ? -1 : ma > mb ? 1 : 0;
    }
  }

  if (a instanceof SqlRowTuple && b instanceof SqlRowTuple) {
    const len = Math.min(a.elements.length, b.elements.length);
    for (let i = 0; i < len; i++) {
      const cmp = sqlCompareTotalOrder(
        a.elements[i],
        b.elements[i],
        "asc",
        "last"
      );
      if (cmp !== 0) return cmp;
    }
    return a.elements.length - b.elements.length;
  }

  if (Array.isArray(a) && Array.isArray(b)) {
    const len = Math.min(a.length, b.length);
    for (let i = 0; i < len; i++) {
      const cmp = sqlCompareTotalOrder(a[i], b[i], "asc", "last");
      if (cmp !== 0) return cmp;
    }
    return a.length - b.length;
  }

  if (
    typeof a === "object" &&
    a !== null &&
    typeof b === "object" &&
    b !== null
  ) {
    const ka = canonicalValueKey(a);
    const kb = canonicalValueKey(b);
    return ka < kb ? -1 : ka > kb ? 1 : 0;
  }

  const sa = String(a);
  const sb = String(b);
  return sa < sb ? -1 : sa > sb ? 1 : 0;
}

const MIN_PG_TIMESTAMP_MICROS = -(1n << 62n);
const MAX_PG_TIMESTAMP_MICROS = (1n << 62n) - 1n;

const PG_TIMESTAMP_RE =
  /^\s*(\d{4})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(?:\s*(Z|([+-])(\d{2})(?::?(\d{2}))?(?::?(\d{2}))?))?)?\s*$/i;

export interface ParsedPgTimestamp {
  readonly micros: bigint;
  readonly dateOnlyMicros: bigint;
  readonly isDateOnly: boolean;
  readonly hasTz: boolean;
}

/**
 * Parses a PostgreSQL ISO `date`, `timestamp`, or `timestamptz` string into 64-bit
 * epoch microseconds (preserving full 6-digit microsecond precision and `±infinity`).
 */
export function parsePgTimestampMicros(raw: string): ParsedPgTimestamp | null {
  const trimmed = raw.trim();
  const lower = trimmed.toLowerCase();
  if (lower === "infinity" || lower === "+infinity") {
    return {
      micros: MAX_PG_TIMESTAMP_MICROS,
      dateOnlyMicros: MAX_PG_TIMESTAMP_MICROS,
      isDateOnly: false,
      hasTz: true,
    };
  }
  if (lower === "-infinity") {
    return {
      micros: MIN_PG_TIMESTAMP_MICROS,
      dateOnlyMicros: MIN_PG_TIMESTAMP_MICROS,
      isDateOnly: false,
      hasTz: true,
    };
  }

  const m = PG_TIMESTAMP_RE.exec(trimmed);
  if (!m) return null;

  const year = Number(m[1]);
  const month = Number(m[2]);
  const day = Number(m[3]);
  if (month < 1 || month > 12 || day < 1 || day > 31) return null;

  const checkDate = new Date(0);
  checkDate.setUTCFullYear(year, month - 1, day);
  checkDate.setUTCHours(0, 0, 0, 0);
  if (
    checkDate.getUTCFullYear() !== year ||
    checkDate.getUTCMonth() !== month - 1 ||
    checkDate.getUTCDate() !== day
  ) {
    return null;
  }
  const dateOnlyMs = checkDate.getTime();
  const dateOnlyMicros = BigInt(dateOnlyMs) * 1000n;

  const isDateOnly = m[4] === undefined;
  let hour = 0;
  let minute = 0;
  let second = 0;
  let fracMicros = 0;

  if (!isDateOnly) {
    hour = Number(m[4]);
    minute = Number(m[5]);
    second = Number(m[6]);
    const fracRaw = m[7] ?? "";
    if (fracRaw.length > 0) {
      const sixDigits = Number(fracRaw.slice(0, 6).padEnd(6, "0"));
      const roundUp =
        fracRaw.length >= 7 && Number(fracRaw[6]) >= 5 ? 1 : 0;
      fracMicros = sixDigits + roundUp;
    }
    const isExact24 =
      hour === 24 && minute === 0 && second === 0 && fracMicros === 0;
    if (
      !isExact24 &&
      (hour < 0 ||
        hour > 23 ||
        minute < 0 ||
        minute > 59 ||
        second < 0 ||
        second > 59)
    ) {
      return null;
    }
  }

  let tzOffsetSec = 0;
  const hasTz = m[8] !== undefined;
  if (hasTz && m[8]!.toUpperCase() !== "Z") {
    const sign = m[9] === "-" ? -1 : 1;
    const tzH = Number(m[10]);
    const tzM = m[11] !== undefined ? Number(m[11]) : 0;
    const tzS = m[12] !== undefined ? Number(m[12]) : 0;
    if (tzH > 15 || tzM > 59 || tzS > 59) return null;
    tzOffsetSec = sign * (tzH * 3600 + tzM * 60 + tzS);
  }

  const timeOfDaySec = hour * 3600 + minute * 60 + second - tzOffsetSec;
  const micros =
    dateOnlyMicros + BigInt(timeOfDaySec) * 1_000_000n + BigInt(fracMicros);

  return {
    micros,
    dateOnlyMicros,
    isDateOnly,
    hasTz,
  };
}

/**
 * Recently parsed texts. A query compares or casts the same constant for every row, and
 * parsing it took ten times as long as the comparison. Parsing depends on the text alone and
 * the result is immutable. The map is emptied when full: it is for a few constants, not for
 * the values of a column.
 */
const parsedTemporalTexts = new Map<string, ParsedPgTimestamp>();
const MAX_PARSED_TEMPORAL_TEXTS = 256;

function parseTemporalTextCached(raw: string): ParsedPgTimestamp | null {
  const cached = parsedTemporalTexts.get(raw);
  if (cached) return cached;
  const parsed = parsePgTimestampMicros(raw);
  if (parsed && raw.length <= 64) {
    if (parsedTemporalTexts.size >= MAX_PARSED_TEMPORAL_TEXTS) parsedTemporalTexts.clear();
    parsedTemporalTexts.set(raw, parsed);
  }
  return parsed;
}

function extractTemporalMicros(val: unknown): bigint | null {
  if (val instanceof SqlTimestamp) return val.micros;
  if (val instanceof Date) {
    const ms = val.getTime();
    return Number.isNaN(ms) ? null : BigInt(ms) * 1000n;
  }
  const parsed = parseTemporalTextCached(String(val));
  if (!parsed) {
    throw new LiveSqlValidationError(
      `invalid input syntax for type timestamp: "${String(val)}"`
    );
  }
  return parsed.micros;
}

function wrapTemporalSlotValue(val: unknown, typeName?: string): unknown {
  if (val === null || val === undefined || val instanceof SqlTimestamp) {
    return val;
  }
  if (!typeName || typeof val !== "string") return val;
  const lower = typeName.toLowerCase();
  if (
    lower === "timestamptz" ||
    lower === "timestamp" ||
    lower === "date"
  ) {
    const parsed = parsePgTimestampMicros(val);
    if (parsed) {
      const micros = lower === "date" ? parsed.dateOnlyMicros : parsed.micros;
      return new SqlTimestamp(val, micros, lower);
    }
  }
  return val;
}

export function looksLikeTimestamp(s: string): boolean {
  return PG_TIMESTAMP_RE.test(s);
}

export function normalizePgTimestamp(s: string): string {
  let out = s.trim();
  if (/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}/.test(out)) {
    out = out.replace(" ", "T");
  }
  if (/[+-]\d{2}$/.test(out)) {
    out = `${out}:00`;
  }
  return out;
}

/**
 * Total ordering comparator for `ORDER BY` / `DISTINCT ON` / `MIN` / `MAX` / Window frames.
 * PostgreSQL defaults: `ASC` -> `NULLS LAST`, `DESC` -> `NULLS FIRST`.
 */
export function sqlCompareTotalOrder(
  a: unknown,
  b: unknown,
  direction: "asc" | "desc" = "asc",
  nulls?: "first" | "last"
): number {
  const aNull = a === null || a === undefined;
  const bNull = b === null || b === undefined;
  if (aNull && bNull) return 0;
  const effectiveNulls = nulls ?? (direction === "asc" ? "last" : "first");
  if (aNull) return effectiveNulls === "first" ? -1 : 1;
  if (bNull) return effectiveNulls === "first" ? 1 : -1;

  const cmp = sqlCompareNonNull(a, b);
  return direction === "asc" ? cmp : -cmp;
}

/**
 * Evaluates SQL 3-valued comparison (`=`, `!=`, `<`, `<=`, `>`, `>=`), including
 * multi-column `ROW(a, b)` composite tuples (`(1, NULL) = (2, 2)` -> `false`,
 * `(1, NULL) = (1, 2)` -> `null`!).
 */
export function sqlCompareTriBool(
  op: "=" | "!=" | "<" | "<=" | ">" | ">=",
  left: unknown,
  right: unknown
): boolean | null {
  if (left instanceof SqlRowTuple || right instanceof SqlRowTuple) {
    const lElems =
      left instanceof SqlRowTuple
        ? left.elements
        : Array.isArray(left)
          ? left
          : [left];
    const rElems =
      right instanceof SqlRowTuple
        ? right.elements
        : Array.isArray(right)
          ? right
          : [right];
    if (lElems.length !== rElems.length) {
      throw new LiveSqlValidationError(
        `cannot compare record types with different column counts (${lElems.length} vs ${rElems.length})`
      );
    }

    if (op === "=" || op === "!=") {
      let sawNull = false;
      for (let i = 0; i < lElems.length; i++) {
        const sub = sqlCompareTriBool("=", lElems[i], rElems[i]);
        if (sub === false) {
          return op === "!=";
        }
        if (sub === null) {
          sawNull = true;
        }
      }
      if (sawNull) return null;
      return op === "=";
    }

    // Lexicographic row comparison (`<`, `<=`, `>`, `>=`)
    for (let i = 0; i < lElems.length; i++) {
      const lv = lElems[i];
      const rv = rElems[i];
      if (lv === null || lv === undefined || rv === null || rv === undefined) {
        return null;
      }
      const cmp = sqlCompareNonNull(lv, rv);
      if (cmp !== 0) {
        if (op === "<" || op === "<=") return cmp < 0;
        return cmp > 0;
      }
    }
    return op === "<=" || op === ">=";
  }

  if (left === null || left === undefined || right === null || right === undefined) {
    return null;
  }

  const cmp = sqlCompareNonNull(left, right);
  switch (op) {
    case "=":
      return cmp === 0;
    case "!=":
      return cmp !== 0;
    case "<":
      return cmp < 0;
    case "<=":
      return cmp <= 0;
    case ">":
      return cmp > 0;
    case ">=":
      return cmp >= 0;
  }
}

export function sqlIsNotDistinctFrom(left: unknown, right: unknown): boolean {
  if (left instanceof SqlRowTuple && right instanceof SqlRowTuple) {
    if (left.elements.length !== right.elements.length) return false;
    for (let i = 0; i < left.elements.length; i++) {
      if (!sqlIsNotDistinctFrom(left.elements[i], right.elements[i])) {
        return false;
      }
    }
    return true;
  }
  const lNull = left === null || left === undefined;
  const rNull = right === null || right === undefined;
  if (lNull && rNull) return true;
  if (lNull || rNull) return false;
  return sqlCompareNonNull(left, right) === 0;
}

export function coerceToBool(val: unknown): boolean | null {
  if (val === null || val === undefined) return null;
  if (typeof val === "boolean") return val;
  if (typeof val === "number") return val !== 0;
  if (typeof val === "bigint") return val !== 0n;
  if (typeof val === "string") {
    const s = val.trim().toLowerCase();
    if (s === "t" || s === "true" || s === "y" || s === "yes" || s === "on" || s === "1") {
      return true;
    }
    if (s === "f" || s === "false" || s === "n" || s === "no" || s === "off" || s === "0") {
      return false;
    }
  }
  throw new LiveSqlValidationError(`invalid input syntax for type boolean: "${String(val)}"`);
}

export function castSqlValue(val: unknown, typeNameNode?: TypeName): unknown {
  if (val === null || val === undefined) return null;
  if (!typeNameNode) return val;

  const names = extractStringList(typeNameNode.names).map((s) => s.toLowerCase());
  const baseType = names[names.length - 1] ?? "text";
  const isArray = Boolean(
    typeNameNode.arrayBounds && typeNameNode.arrayBounds.length > 0
  );

  if (isArray) {
    const arr = Array.isArray(val)
      ? val
      : typeof val === "string"
        ? pgArrayParser(val)
        : [val];
    return arr.map((item) => castScalarType(item, baseType));
  }

  return castScalarType(val, baseType);
}

function castScalarType(val: unknown, baseType: string): unknown {
  if (val === null || val === undefined) return null;

  switch (baseType) {
    case "int2":
    case "int4":
    case "int":
    case "integer":
    case "smallint":
    case "oid": {
      if (typeof val === "boolean") return val ? 1 : 0;
      if (typeof val === "bigint") return Number(val);
      const n = Number(String(val).trim());
      if (Number.isNaN(n)) {
        throw new LiveSqlValidationError(
          `invalid input syntax for type integer: "${String(val)}"`
        );
      }
      return Math.round(n);
    }
    case "int8":
    case "bigint": {
      if (typeof val === "bigint") return val;
      if (typeof val === "boolean") return val ? 1n : 0n;
      if (typeof val === "number") return BigInt(Math.round(val));
      const trimmed = String(val).trim();
      if (/^-?\d+$/.test(trimmed)) {
        const asNum = Number(trimmed);
        return Number.isSafeInteger(asNum) ? asNum : BigInt(trimmed);
      }
      const n = Number(trimmed);
      if (Number.isNaN(n)) {
        throw new LiveSqlValidationError(
          `invalid input syntax for type bigint: "${String(val)}"`
        );
      }
      return Math.round(n);
    }
    case "float4":
    case "float8":
    case "real":
    case "double":
    case "numeric":
    case "decimal": {
      if (typeof val === "number") return val;
      if (typeof val === "bigint") return Number(val);
      const n = Number(String(val).trim());
      if (Number.isNaN(n) && String(val).trim().toLowerCase() !== "nan") {
        throw new LiveSqlValidationError(
          `invalid input syntax for type numeric: "${String(val)}"`
        );
      }
      return n;
    }
    case "bool":
    case "boolean":
      return coerceToBool(val);
    case "text":
    case "varchar":
    case "bpchar":
    case "char":
    case "name":
    case "uuid": {
      if (val instanceof SqlTimestamp) return val.raw;
      if (typeof val === "boolean") return val ? "true" : "false";
      if (typeof val === "object") return JSON.stringify(val);
      return String(val);
    }
    case "date":
    case "timestamp":
    case "timestamptz": {
      if (val instanceof SqlTimestamp) {
        if (val.kind === baseType) return val;
        const parsed = parsePgTimestampMicros(val.raw);
        const micros =
          baseType === "date" && parsed ? parsed.dateOnlyMicros : val.micros;
        return new SqlTimestamp(val.raw, micros, baseType);
      }
      if (val instanceof Date) {
        const ms = val.getTime();
        if (Number.isNaN(ms)) {
          throw new LiveSqlValidationError(
            `invalid input syntax for type ${baseType}: "Invalid Date"`
          );
        }
        const iso =
          baseType === "date" ? val.toISOString().slice(0, 10) : val.toISOString();
        const parsed = parsePgTimestampMicros(iso)!;
        return new SqlTimestamp(
          iso,
          baseType === "date" ? parsed.dateOnlyMicros : parsed.micros,
          baseType
        );
      }
      const rawStr = String(val);
      const parsed = parseTemporalTextCached(rawStr);
      if (!parsed) {
        throw new LiveSqlValidationError(
          `invalid input syntax for type ${baseType}: "${rawStr}"`
        );
      }
      const micros =
        baseType === "date" ? parsed.dateOnlyMicros : parsed.micros;
      return new SqlTimestamp(rawStr, micros, baseType);
    }
    case "json":
    case "jsonb": {
      if (val === JSON_NULL) return JSON_NULL;
      if (typeof val === "string") {
        let parsed: unknown;
        try {
          parsed = JSON.parse(val);
        } catch {
          // As Postgres (22P02): the value, not the server, is at fault (#313).
          throw new LiveSqlValidationError(`invalid input syntax for type ${baseType}`);
        }
        return parsed === null ? JSON_NULL : parsed;
      }
      return val;
    }
    default:
      return val;
  }
}

/**
 * Evaluates a SQL predicate in 3-valued boolean context (`true | false | null`),
 * returning `true` iff the predicate evaluates to SQL `TRUE`.
 */
export function evalSqlPredicate(
  node: Node | undefined,
  tuple: TupleValues,
  ctx: EvalContext
): boolean {
  if (!node) return true;
  const v = evalSqlExpr(node, tuple, ctx);
  if (v === null || v === undefined) return false;
  return coerceToBool(v) === true;
}

/**
 * Evaluates any PostgreSQL scalar expression AST node against `tuple` and `ctx`.
 */
export function evalSqlExpr(
  node: Node | undefined,
  tuple: TupleValues,
  ctx: EvalContext
): unknown {
  if (!node) return null;
  chargeEvalSteps();

  if (ctx.precomputedNodeValues?.has(node)) {
    return ctx.precomputedNodeValues.get(node);
  }
  if (ctx.sublinkSlotMap?.has(node)) {
    const slotIdx = ctx.sublinkSlotMap.get(node)!;
    if ("SubLink" in node && node.SubLink) {
      const subVal = tuple[slotIdx] as SublinkRuntimeValue | null | undefined;
      return evalSubLinkResult(node.SubLink, subVal, tuple, ctx);
    }
    return tuple[slotIdx] ?? null;
  }

  if ("A_Const" in node && node.A_Const) {
    return decodeAConst(node.A_Const);
  }

  if ("ParamRef" in node && node.ParamRef) {
    const idx = (node.ParamRef.number ?? 1) - 1;
    if (idx < 0 || idx >= ctx.params.length) {
      throw new LiveSqlValidationError(
        `there is no parameter $${(node.ParamRef.number ?? 1)}`
      );
    }
    const v = ctx.params[idx];
    return v === undefined ? null : v;
  }

  if ("ColumnRef" in node && node.ColumnRef) {
    const fields = node.ColumnRef.fields ?? [];
    if (fields.length === 1) {
      if ("A_Star" in fields[0]!) {
        const obj: Record<string, unknown> = {};
        for (const col of ctx.layout.expandStar()) {
          setOwn(obj, col.name, tuple[col.index] ?? null);
        }
        return obj;
      }
      const colName = extractPgString(fields[0]);
      if (colName === null) return null;
      return readResolvedColumn(ctx.layout.resolve(undefined, colName), tuple, ctx);
    }
    if (fields.length >= 2) {
      const qualifier = extractPgString(fields[fields.length - 2]) ?? undefined;
      const last = fields[fields.length - 1]!;
      if ("A_Star" in last) {
        const obj: Record<string, unknown> = {};
        for (const col of ctx.layout.expandStar(qualifier)) {
          setOwn(obj, col.name, tuple[col.index] ?? null);
        }
        return obj;
      }
      const colName = extractPgString(last) ?? "";
      return readResolvedColumn(ctx.layout.resolve(qualifier, colName), tuple, ctx);
    }
    return null;
  }

  if ("TypeCast" in node && node.TypeCast) {
    const inner = evalSqlExpr(node.TypeCast.arg, tuple, ctx);
    return castSqlValue(inner, node.TypeCast.typeName);
  }

  if ("BoolExpr" in node && node.BoolExpr) {
    const op = node.BoolExpr.boolop;
    const args = node.BoolExpr.args ?? [];
    if (op === "NOT_EXPR") {
      const v = coerceToBool(evalSqlExpr(args[0], tuple, ctx));
      return v === null ? null : !v;
    }
    if (op === "AND_EXPR") {
      let sawNull = false;
      for (const arg of args) {
        const v = coerceToBool(evalSqlExpr(arg, tuple, ctx));
        if (v === false) return false;
        if (v === null) sawNull = true;
      }
      return sawNull ? null : true;
    }
    if (op === "OR_EXPR") {
      let sawNull = false;
      for (const arg of args) {
        const v = coerceToBool(evalSqlExpr(arg, tuple, ctx));
        if (v === true) return true;
        if (v === null) sawNull = true;
      }
      return sawNull ? null : false;
    }
  }

  if ("NullTest" in node && node.NullTest) {
    const val = evalSqlExpr(node.NullTest.arg, tuple, ctx);
    if (val instanceof SqlRowTuple) {
      // Postgres SQL spec: ROW(a, b) IS NULL is true iff ALL fields are NULL;
      // ROW(a, b) IS NOT NULL is true iff ALL fields are NOT NULL!
      if (node.NullTest.nulltesttype === "IS_NOT_NULL") {
        return val.elements.every((e) => e !== null && e !== undefined);
      }
      return val.elements.every((e) => e === null || e === undefined);
    }
    const isNull = val === null || val === undefined;
    return node.NullTest.nulltesttype === "IS_NOT_NULL" ? !isNull : isNull;
  }

  if ("BooleanTest" in node && node.BooleanTest) {
    const raw = evalSqlExpr(node.BooleanTest.arg, tuple, ctx);
    const b = raw === null || raw === undefined ? null : coerceToBool(raw);
    switch (node.BooleanTest.booltesttype) {
      case "IS_TRUE":
        return b === true;
      case "IS_NOT_TRUE":
        return b !== true;
      case "IS_FALSE":
        return b === false;
      case "IS_NOT_FALSE":
        return b !== false;
      case "IS_UNKNOWN":
        return b === null;
      case "IS_NOT_UNKNOWN":
        return b !== null;
      default:
        return false;
    }
  }

  if ("A_Expr" in node && node.A_Expr) {
    return evalAExpr(node.A_Expr, tuple, ctx);
  }

  if ("CaseExpr" in node && node.CaseExpr) {
    const hasSwitchArg = Boolean(node.CaseExpr.arg);
    const switchVal = hasSwitchArg
      ? evalSqlExpr(node.CaseExpr.arg, tuple, ctx)
      : undefined;

    for (const wNode of node.CaseExpr.args ?? []) {
      if (!("CaseWhen" in wNode) || !wNode.CaseWhen) continue;
      const cw = wNode.CaseWhen;
      if (hasSwitchArg) {
        const candidate = evalSqlExpr(cw.expr, tuple, ctx);
        if (sqlCompareTriBool("=", switchVal, candidate) === true) {
          return evalSqlExpr(cw.result, tuple, ctx);
        }
      } else {
        if (evalSqlPredicate(cw.expr, tuple, ctx)) {
          return evalSqlExpr(cw.result, tuple, ctx);
        }
      }
    }
    return node.CaseExpr.defresult
      ? evalSqlExpr(node.CaseExpr.defresult, tuple, ctx)
      : null;
  }

  if ("CoalesceExpr" in node && node.CoalesceExpr) {
    for (const arg of node.CoalesceExpr.args ?? []) {
      const v = evalSqlExpr(arg, tuple, ctx);
      if (v !== null && v !== undefined) return v;
    }
    return null;
  }

  if ("MinMaxExpr" in node && node.MinMaxExpr) {
    const isLeast = node.MinMaxExpr.op === "IS_LEAST";
    let best: unknown = null;
    for (const arg of node.MinMaxExpr.args ?? []) {
      const v = evalSqlExpr(arg, tuple, ctx);
      if (v === null || v === undefined) continue;
      if (best === null) {
        best = v;
      } else {
        const cmp = sqlCompareNonNull(v, best);
        if ((isLeast && cmp < 0) || (!isLeast && cmp > 0)) {
          best = v;
        }
      }
    }
    return best;
  }

  if ("RowExpr" in node && node.RowExpr) {
    const elems = (node.RowExpr.args ?? []).map((a) => evalSqlExpr(a, tuple, ctx));
    return new SqlRowTuple(elems);
  }

  if ("A_ArrayExpr" in node && node.A_ArrayExpr) {
    return (node.A_ArrayExpr.elements ?? []).map((e) => evalSqlExpr(e, tuple, ctx));
  }

  if ("A_Indirection" in node && node.A_Indirection) {
    let cur = evalSqlExpr(node.A_Indirection.arg, tuple, ctx);
    for (const ind of node.A_Indirection.indirection ?? []) {
      if (cur === null || cur === undefined) return null;
      if ("A_Indices" in ind && ind.A_Indices) {
        if (!Array.isArray(cur)) return null;
        if (ind.A_Indices.is_slice) {
          const lo = ind.A_Indices.lidx
            ? Number(evalSqlExpr(ind.A_Indices.lidx, tuple, ctx))
            : 1;
          const hi = ind.A_Indices.uidx
            ? Number(evalSqlExpr(ind.A_Indices.uidx, tuple, ctx))
            : cur.length;
          if (Number.isNaN(lo) || Number.isNaN(hi)) return null;
          // Postgres 1-based inclusive slice [lo..hi]
          cur = cur.slice(Math.max(0, lo - 1), Math.max(0, hi));
        } else {
          const idx1 = Number(evalSqlExpr(ind.A_Indices.uidx, tuple, ctx));
          if (Number.isNaN(idx1) || idx1 < 1 || idx1 > cur.length) {
            cur = null;
          } else {
            cur = cur[idx1 - 1] ?? null;
          }
        }
      } else if ("String" in ind) {
        const field = extractPgString(ind);
        if (field !== null && typeof cur === "object" && cur !== null) {
          cur = getOwn(cur as Record<string, unknown>, field) ?? null;
        } else {
          cur = null;
        }
      }
    }
    return cur;
  }

  if ("FuncCall" in node && node.FuncCall) {
    return evalScalarFuncCall(node.FuncCall, tuple, ctx);
  }

  if ("NullIf" in node && node.NullIf) {
    const args = (node.NullIf as { args?: Node[] }).args ?? [];
    const a = evalSqlExpr(args[0], tuple, ctx);
    const b = evalSqlExpr(args[1], tuple, ctx);
    return sqlCompareTriBool("=", a, b) === true ? null : a;
  }

  if ("SubLink" in node && node.SubLink) {
    throw new LiveSqlValidationError(
      "Internal planner error: unlowered SubLink reached scalar evaluator"
    );
  }

  return null;
}

function readResolvedColumn(
  res: ColumnResolution,
  tuple: TupleValues,
  ctx: EvalContext
): unknown {
  if (res.kind === "local") {
    return wrapTemporalSlotValue(tuple[res.index] ?? null, res.typeName);
  }
  if (res.kind === "outer") {
    const mappedIdx = ctx.outerSlotMap?.get(res.key);
    if (mappedIdx !== undefined) {
      return wrapTemporalSlotValue(tuple[mappedIdx] ?? null, res.typeName);
    }
    if (ctx.outerDirectValues?.has(res.key)) {
      return wrapTemporalSlotValue(
        ctx.outerDirectValues.get(res.key) ?? null,
        res.typeName
      );
    }
    throw new LiveSqlValidationError(
      `Internal planner error: unbound outer correlation key "${res.key}"`
    );
  }
  throw new LiveSqlValidationError(res.description);
}

export function evalSubLinkResult(
  subLink: SubLink,
  runtimeVal: SublinkRuntimeValue | null | undefined,
  tuple: TupleValues,
  ctx: EvalContext
): unknown {
  const type = subLink.subLinkType;
  if (type === "EXISTS_SUBLINK") {
    if (!runtimeVal || runtimeVal.kind !== "exists") return false;
    return runtimeVal.value;
  }

  if (type === "EXPR_SUBLINK") {
    if (!runtimeVal || runtimeVal.kind !== "scalar" || runtimeVal.count === 0) {
      return null;
    }
    if (runtimeVal.count > 1) {
      throw new LiveSqlValidationError(
        "more than one row returned by a subquery used as an expression"
      );
    }
    return runtimeVal.value;
  }

  if (type === "ARRAY_SUBLINK") {
    if (!runtimeVal || runtimeVal.kind !== "array") return [];
    return [...runtimeVal.values];
  }

  // ANY_SUBLINK (`IN` / `op ANY`) or ALL_SUBLINK (`op ALL`)
  const setVal =
    runtimeVal && runtimeVal.kind === "set" ? runtimeVal : EMPTY_SET_SUBLINK;
  const isAll = type === "ALL_SUBLINK";
  if (setVal.totalRows === 0) {
    // Empty set: `x = ANY(empty)` is FALSE; `x > ALL(empty)` is TRUE!
    return isAll;
  }

  const lhs = evalSqlExpr(subLink.testexpr, tuple, ctx);
  const rawOp = extractQualifiedNameLast(subLink.operName) || "=";
  const op = normalizeComparisonOp(rawOp);

  // Fast O(1) path for non-tuple scalar `IN` / `= ANY`
  if (
    !isAll &&
    op === "=" &&
    !(lhs instanceof SqlRowTuple)
  ) {
    if (lhs === null || lhs === undefined) {
      return null;
    }
    if (setVal.exactKeys.has(canonicalValueKey(lhs))) {
      return true;
    }
    return setVal.hasNullScalar ? null : false;
  }

  let sawNull = false;
  for (const rhs of setVal.distinctValues) {
    const cmp = op
      ? sqlCompareTriBool(op, lhs, rhs)
      : evalBinaryOperator(rawOp, lhs, rhs);
    const tri = cmp === null || cmp === undefined ? null : coerceToBool(cmp);
    if (!isAll) {
      if (tri === true) return true;
      if (tri === null) sawNull = true;
    } else {
      if (tri === false) return false;
      if (tri === null) sawNull = true;
    }
  }

  if (sawNull) return null;
  return isAll;
}

function normalizeComparisonOp(
  op: string
): "=" | "!=" | "<" | "<=" | ">" | ">=" | null {
  switch (op) {
    case "=":
      return "=";
    case "!=":
    case "<>":
      return "!=";
    case "<":
      return "<";
    case "<=":
      return "<=";
    case ">":
      return ">";
    case ">=":
      return ">=";
    default:
      return null;
  }
}

const IN_SET_MIN_ITEMS = 8;

interface ConstantInList {
  readonly type: "number" | "string";
  readonly values: ReadonlySet<unknown>;
  readonly hasNull: boolean;
}

/** Keyed by the parsed list, so an entry lives as long as the compiled query. */
const constantInLists = new WeakMap<readonly Node[], ConstantInList | null>();

/**
 * The items of a long `x IN (...)` list as a set, when all are literals of one type for which
 * set membership is the same as `=`: strings, or numbers below 2^53. NULL items are noted
 * apart. Null for any other list; those are compared item by item, with the coercions of
 * {@link sqlCompareNonNull}.
 */
function constantInList(items: readonly Node[]): ConstantInList | null {
  const cached = constantInLists.get(items);
  if (cached !== undefined) return cached;
  let result: ConstantInList | null = null;
  const values = new Set<unknown>();
  let hasNull = false;
  let type: string | undefined;
  for (const item of items) {
    const value = "A_Const" in item && item.A_Const ? decodeAConst(item.A_Const) : undefined;
    if (value === null) {
      hasNull = true;
      continue;
    }
    const usable =
      typeof value === "string" || (typeof value === "number" && Math.abs(value) < 2 ** 53);
    if (!usable || (type !== undefined && type !== typeof value)) {
      type = undefined;
      break;
    }
    type = typeof value;
    values.add(value);
  }
  if (type === "number" || type === "string") result = { type, values, hasNull };
  constantInLists.set(items, result);
  return result;
}

function evalAExpr(
  expr: A_Expr,
  tuple: TupleValues,
  ctx: EvalContext
): unknown {
  const kind = expr.kind;
  const opName = extractQualifiedNameLast(expr.name);

  if (kind === "AEXPR_DISTINCT" || kind === "AEXPR_NOT_DISTINCT") {
    const l = evalSqlExpr(expr.lexpr, tuple, ctx);
    const r = evalSqlExpr(expr.rexpr, tuple, ctx);
    const same = sqlIsNotDistinctFrom(l, r);
    return kind === "AEXPR_NOT_DISTINCT" ? same : !same;
  }

  if (kind === "AEXPR_NULLIF") {
    const l = evalSqlExpr(expr.lexpr, tuple, ctx);
    const r = evalSqlExpr(expr.rexpr, tuple, ctx);
    return sqlCompareTriBool("=", l, r) === true ? null : l;
  }

  if (kind === "AEXPR_IN") {
    const isNotIn = opName === "<>";
    const lhs = evalSqlExpr(expr.lexpr, tuple, ctx);
    const items =
      expr.rexpr && "List" in expr.rexpr ? (expr.rexpr.List?.items ?? []) : [];
    if (items.length === 0) return isNotIn;

    const constants = items.length >= IN_SET_MIN_ITEMS ? constantInList(items) : null;
    if (constants) {
      if (lhs === null || lhs === undefined) return null;
      if (constants.type === typeof lhs || (constants.type === "number" && typeof lhs === "bigint")) {
        // No item is beyond 2^53, so a bigint that is equal to one converts exactly, and one
        // that rounds to 2^53 or more is equal to none.
        if (constants.values.has(typeof lhs === "bigint" ? Number(lhs) : lhs)) return !isNotIn;
        return constants.hasNull ? null : isNotIn;
      }
    }

    let sawNull = false;
    for (const item of items) {
      const rhs = evalSqlExpr(item, tuple, ctx);
      const eq = sqlCompareTriBool("=", lhs, rhs);
      if (eq === true) return !isNotIn;
      if (eq === null) sawNull = true;
    }
    if (sawNull) return null;
    return isNotIn;
  }

  if (
    kind === "AEXPR_BETWEEN" ||
    kind === "AEXPR_NOT_BETWEEN" ||
    kind === "AEXPR_BETWEEN_SYM" ||
    kind === "AEXPR_NOT_BETWEEN_SYM"
  ) {
    const val = evalSqlExpr(expr.lexpr, tuple, ctx);
    const items =
      expr.rexpr && "List" in expr.rexpr ? (expr.rexpr.List?.items ?? []) : [];
    const lo = evalSqlExpr(items[0], tuple, ctx);
    const hi = evalSqlExpr(items[1], tuple, ctx);
    const isSym =
      kind === "AEXPR_BETWEEN_SYM" || kind === "AEXPR_NOT_BETWEEN_SYM";
    const within = (low: unknown, high: unknown): boolean | null => {
      const ge = sqlCompareTriBool(">=", val, low);
      const le = sqlCompareTriBool("<=", val, high);
      if (ge === false || le === false) return false;
      return ge === null || le === null ? null : true;
    };
    let between = within(lo, hi);
    if (isSym && between !== true) {
      // SYMMETRIC is `within(lo, hi) OR within(hi, lo)`. With a NULL bound the order of
      // the bounds is unknown, so one false side does not make the whole false.
      const swapped = within(hi, lo);
      between = swapped === true ? true : between === null || swapped === null ? null : false;
    }

    const negated =
      kind === "AEXPR_NOT_BETWEEN" || kind === "AEXPR_NOT_BETWEEN_SYM";
    return between === null ? null : negated ? !between : between;
  }

  if (kind === "AEXPR_LIKE" || kind === "AEXPR_ILIKE") {
    const l = evalSqlExpr(expr.lexpr, tuple, ctx);
    const r = evalSqlExpr(expr.rexpr, tuple, ctx);
    if (l === null || l === undefined || r === null || r === undefined) {
      return null;
    }
    const caseInsensitive = kind === "AEXPR_ILIKE" || opName.endsWith("*");
    const negated = opName.startsWith("!");
    const matched = matchSqlLike(String(l), String(r), caseInsensitive);
    return negated ? !matched : matched;
  }

  if (kind === "AEXPR_OP_ANY" || kind === "AEXPR_OP_ALL") {
    const isAll = kind === "AEXPR_OP_ALL";
    const lhs = evalSqlExpr(expr.lexpr, tuple, ctx);
    const rhsArr = evalSqlExpr(expr.rexpr, tuple, ctx);
    if (rhsArr === null || rhsArr === undefined) return null;
    const arr = Array.isArray(rhsArr)
      ? rhsArr
      : typeof rhsArr === "string"
        ? pgArrayParser(rhsArr)
        : [rhsArr];
    if (arr.length === 0) return isAll;
    let sawNull = false;
    const cmpOp = normalizeComparisonOp(opName);
    for (const elem of arr) {
      const res = cmpOp
        ? sqlCompareTriBool(cmpOp, lhs, elem)
        : evalBinaryOperator(opName, lhs, elem);
      const tri = res === null || res === undefined ? null : coerceToBool(res);
      if (!isAll) {
        if (tri === true) return true;
        if (tri === null) sawNull = true;
      } else {
        if (tri === false) return false;
        if (tri === null) sawNull = true;
      }
    }
    return sawNull ? null : isAll;
  }

  // Unary prefix operator (`expr.lexpr` absent)
  if (!expr.lexpr) {
    const r = evalSqlExpr(expr.rexpr, tuple, ctx);
    if (r === null || r === undefined) return null;
    switch (opName) {
      case "-":
        return typeof r === "bigint" ? -r : -Number(r);
      case "+":
        return typeof r === "bigint" ? r : Number(r);
      case "@":
        return typeof r === "bigint" ? (r < 0n ? -r : r) : Math.abs(Number(r));
      case "~":
        return typeof r === "bigint" ? ~r : ~Number(r);
      default:
        throw new LiveSqlValidationError(`Unsupported unary operator "${opName}"`);
    }
  }

  const l = evalSqlExpr(expr.lexpr, tuple, ctx);
  const r = evalSqlExpr(expr.rexpr, tuple, ctx);
  if ((opName === "@>" || opName === "<@") && Array.isArray(l) && Array.isArray(r)) {
    // A NULL array element equals nothing, so an array that has one is contained in no
    // array. A jsonb array is also held as a JS array, but there null does equal null.
    const contained = opName === "@>" ? r : l;
    if (
      contained.some((item) => item === null || item === undefined) &&
      (isSqlArrayNode(expr.lexpr, ctx) || isSqlArrayNode(expr.rexpr, ctx))
    ) {
      return false;
    }
  }
  return evalBinaryOperator(opName, l, r);
}

/** Whether all non-NULL values are numbers, all are strings, all booleans, or all timestamps. */
function isOneScalarKind(items: Array<{ val: unknown }>): boolean {
  let kind: string | undefined;
  for (const { val } of items) {
    if (val === null || val === undefined) continue;
    let own: string = typeof val;
    if (own === "bigint") own = "number";
    if (val instanceof SqlTimestamp || val instanceof Date) own = "timestamp";
    else if (own !== "number" && own !== "string" && own !== "boolean") return false;
    kind ??= own;
    if (own !== kind) return false;
  }
  return true;
}

/** Whether an expression is known to be a SQL array (`int[]`), as opposed to a jsonb array. */
function isSqlArrayNode(node: Node | undefined, ctx: EvalContext): boolean {
  if (!node) return false;
  if ("A_ArrayExpr" in node) return true;
  if ("SubLink" in node) return node.SubLink?.subLinkType === "ARRAY_SUBLINK";
  if ("TypeCast" in node) return (node.TypeCast?.typeName?.arrayBounds?.length ?? 0) > 0;
  if ("FuncCall" in node && node.FuncCall) {
    return extractQualifiedNameLast(node.FuncCall.funcname).toLowerCase() === "array_agg";
  }
  if ("ColumnRef" in node && node.ColumnRef) {
    const names = extractStringList(node.ColumnRef.fields);
    const resolved = ctx.layout.resolve(names[names.length - 2], names[names.length - 1] ?? "");
    if (resolved.kind !== "local" && resolved.kind !== "outer") return false;
    return /^_|\[\]$/.test(resolved.typeName ?? "");
  }
  return false;
}

function evalBinaryOperator(op: string, l: unknown, r: unknown): unknown {
  const cmpOp = normalizeComparisonOp(op);
  if (cmpOp) {
    return sqlCompareTriBool(cmpOp, l, r);
  }

  if (l === null || l === undefined || r === null || r === undefined) {
    return null;
  }

  switch (op) {
    case "||": {
      if (Array.isArray(l) || Array.isArray(r)) {
        chargeBuiltValue(approxValueBytes(l) + approxValueBytes(r), "the || operator");
      }
      if (Array.isArray(l) && Array.isArray(r)) return [...l, ...r];
      if (Array.isArray(l)) return [...l, r];
      if (Array.isArray(r)) return [l, ...r];
      if (isPlainJsonObject(l) && isPlainJsonObject(r)) {
        // jsonb || jsonb on two objects: the members of both, the right one winning.
        // Members the right object replaces are not part of the result.
        let mergedBytes = approxValueBytes(l) + approxValueBytes(r) - 8;
        for (const k of Object.keys(r)) {
          if (Object.hasOwn(l, k)) mergedBytes -= k.length + approxValueBytes(l[k]);
        }
        chargeBuiltValue(mergedBytes, "the || operator");
        const merged: Record<string, unknown> = { ...l };
        for (const k of Object.keys(r)) setOwn(merged, k, r[k]);
        return merged;
      }
      const ls = operandText(l);
      const rs = operandText(r);
      chargeBuiltValue(ls.length + rs.length, "the || operator");
      return `${ls}${rs}`;
    }
    case "+":
    case "-":
    case "*":
    case "/":
    case "%":
    case "^":
    case "&":
    case "|":
    case "#":
    case "<<":
    case ">>":
      return evalNumericOp(op, l, r);

    case "~~":
      return matchSqlLike(operandText(l), operandText(r), false);
    case "!~~":
      return !matchSqlLike(operandText(l), operandText(r), false);
    case "~~*":
      return matchSqlLike(operandText(l), operandText(r), true);
    case "!~~*":
      return !matchSqlLike(operandText(l), operandText(r), true);

    // Client patterns never reach `RegExp`: it backtracks without limit (#70).
    case "~":
      return regexTest(String(l), String(r), false);
    case "!~":
      return !regexTest(String(l), String(r), false);
    case "~*":
      return regexTest(String(l), String(r), true);
    case "!~*":
      return !regexTest(String(l), String(r), true);

    // JSON / JSONB extraction & containment operators
    case "->": {
      if (l === JSON_NULL) return null;
      const obj = typeof l === "string" ? safeJsonParse(l) : l;
      if (obj === null || typeof obj !== "object") return null;
      if (Array.isArray(obj)) {
        const idx = Number(r);
        if (!Number.isInteger(idx)) return null;
        const resolved = idx < 0 ? obj.length + idx : idx;
        if (resolved < 0 || resolved >= obj.length) return null;
        const elem = obj[resolved];
        return elem === null || elem === JSON_NULL ? JSON_NULL : (elem ?? null);
      }
      const key = String(r);
      if (!Object.prototype.hasOwnProperty.call(obj, key)) return null;
      const prop = (obj as Record<string, unknown>)[key];
      return prop === null || prop === JSON_NULL ? JSON_NULL : (prop ?? null);
    }
    case "->>": {
      const extracted = evalBinaryOperator("->", l, r);
      if (
        extracted === null ||
        extracted === undefined ||
        extracted === JSON_NULL
      ) {
        return null;
      }
      return typeof extracted === "object"
        ? JSON.stringify(extracted)
        : String(extracted);
    }
    case "#>":
    case "#>>": {
      const pathArr = Array.isArray(r)
        ? r.map(String)
        : typeof r === "string"
          ? pgArrayParser(r).map(String)
          : [String(r)];
      let cur: unknown =
        l === JSON_NULL ? JSON_NULL : typeof l === "string" ? safeJsonParse(l) : l;
      if (cur === null && typeof l === "string" && l.trim() === "null") {
        cur = JSON_NULL;
      }
      for (const seg of pathArr) {
        if (
          cur === null ||
          cur === undefined ||
          cur === JSON_NULL ||
          typeof cur !== "object"
        ) {
          return null;
        }
        if (Array.isArray(cur)) {
          const idx = Number(seg);
          if (!Number.isInteger(idx)) return null;
          const resolved = idx < 0 ? cur.length + idx : idx;
          if (resolved < 0 || resolved >= cur.length) return null;
          const elem = cur[resolved];
          cur = elem === null || elem === JSON_NULL ? JSON_NULL : elem;
        } else {
          if (!Object.prototype.hasOwnProperty.call(cur, seg)) return null;
          const prop = (cur as Record<string, unknown>)[seg];
          cur = prop === null || prop === JSON_NULL ? JSON_NULL : prop;
        }
      }
      if (cur === null || cur === undefined) return null;
      if (op === "#>>") {
        if (cur === JSON_NULL) return null;
        return typeof cur === "object" ? JSON.stringify(cur) : String(cur);
      }
      return cur;
    }
    case "@>": {
      if (Array.isArray(l) && Array.isArray(r)) {
        const lSet = new Set(l.map(canonicalValueKey));
        return r.every((item) => lSet.has(canonicalValueKey(item)));
      }
      const jlText = typeof l === "string" ? l : JSON.stringify(l);
      const jrText = typeof r === "string" ? r : JSON.stringify(r);
      try {
        return pgJsonbContains(jlText, jrText) === true;
      } catch (err) {
        // A value that is not jsonb (a range, for one: `ir @> 3`). Containment is modelled
        // for jsonb and arrays only, so the query cannot be answered: 400, not 500 (#313).
        throw new LiveSqlValidationError(
          `${err instanceof Error ? err.message : String(err)} ` +
            "(operator @> in a live query compares jsonb or arrays only)"
        );
      }
    }
    case "<@": {
      return evalBinaryOperator("@>", r, l);
    }
    case "&&": {
      if (Array.isArray(l) && Array.isArray(r)) {
        const lSet = new Set(l.map(canonicalValueKey));
        // Arrays only (jsonb has no &&): a NULL element overlaps nothing.
        return r.some(
          (item) => item !== null && item !== undefined && lSet.has(canonicalValueKey(item))
        );
      }
      return false;
    }
    case "?": {
      const obj = typeof l === "string" ? safeJsonParse(l) : l;
      if (Array.isArray(obj)) return obj.includes(String(r));
      if (obj && typeof obj === "object") {
        return Object.prototype.hasOwnProperty.call(obj, String(r));
      }
      return false;
    }
    default:
      throw new LiveSqlValidationError(`Unsupported SQL operator "${op}"`);
  }
}

/** A JSON object: what `JSON.parse` and the JSON functions build (not a Date, tuple or Set). */
function isPlainJsonObject(v: unknown): v is Record<string, unknown> {
  if (v === null || typeof v !== "object" || Array.isArray(v)) return false;
  const proto = Object.getPrototypeOf(v);
  return proto === Object.prototype || proto === null;
}

/**
 * Text of an operand of `||`, `concat`, `LIKE` and the like. A JSON object is written as
 * JSON text: `String(obj)` throws for a document with a member named `toString` or
 * `valueOf` (issue 306), which turned one written row into a 500 for every client.
 * Everything else converts as before.
 */
function operandText(v: unknown): string {
  if (isPlainJsonObject(v)) return JSON.stringify(v, jsonTextMember);
  if (Array.isArray(v)) {
    return v.map((e) => (e === null || e === undefined ? "" : operandText(e))).join(",");
  }
  return String(v);
}

const rawJson = (JSON as { rawJSON?: (text: string) => unknown }).rawJSON;

/**
 * `JSON.stringify` replacer for {@link operandText}: an int8 value (a bigint, e.g. from
 * `jsonb_build_object('id', id)`) is written as an exact JSON number instead of throwing.
 */
function jsonTextMember(_key: string, v: unknown): unknown {
  if (typeof v !== "bigint") return v;
  return rawJson ? rawJson(v.toString()) : v.toString();
}

/** `Number(v)` that never runs a `toString` or `valueOf` member of a JSON document (issue 306). */
function operandNumber(v: unknown): number {
  if (isPlainJsonObject(v)) return Number.NaN;
  if (Array.isArray(v)) return Number(operandText(v));
  return Number(v);
}

/** PostgreSQL's numeric holds at most 131072 digits before the decimal point. */
const NUMERIC_LIMIT = 10n ** 131072n;

function evalNumericOp(op: string, l: unknown, r: unknown): number | bigint {
  // int8 shifts keep 64 bits and use the low 6 bits of the count, as PostgreSQL does. An
  // unbounded BigInt shift would build a number of `r` bits: gigabytes for one row.
  if (
    typeof l === "bigint" &&
    (op === "<<" || op === ">>") &&
    (typeof r === "bigint" || Number.isInteger(r))
  ) {
    const count = BigInt(r as number | bigint) & 63n;
    return op === "<<" ? BigInt.asIntN(64, l << count) : BigInt.asIntN(64, l) >> count;
  }
  if (typeof l === "bigint" && typeof r === "bigint") {
    switch (op) {
      case "+":
        return l + r;
      case "-":
        return l - r;
      case "*": {
        // Repeated squaring doubles the digits each time, so it needs a bound too.
        const product = l * r;
        if (product >= NUMERIC_LIMIT || product <= -NUMERIC_LIMIT) {
          throw new LiveSqlValidationError("value overflows numeric format");
        }
        return product;
      }
      case "/":
        if (r === 0n) throw new LiveSqlValidationError("division by zero");
        return l / r;
      case "%":
        if (r === 0n) throw new LiveSqlValidationError("division by zero");
        return l % r;
      case "&":
        return l & r;
      case "|":
        return l | r;
      case "#":
        return l ^ r;
    }
  }

  const nl = operandNumber(l);
  const nr = operandNumber(r);
  const bothInts =
    Number.isInteger(nl) &&
    Number.isInteger(nr) &&
    typeof l !== "string" &&
    typeof r !== "string" &&
    !/\./.test(operandText(l)) &&
    !/\./.test(operandText(r));

  switch (op) {
    case "+":
      return nl + nr;
    case "-":
      return nl - nr;
    case "*":
      return nl * nr;
    case "/": {
      if (nr === 0) throw new LiveSqlValidationError("division by zero");
      // PostgreSQL integer division truncates toward zero: `5 / 2 === 2`
      return bothInts ? Math.trunc(nl / nr) : nl / nr;
    }
    case "%": {
      if (nr === 0) throw new LiveSqlValidationError("division by zero");
      return nl % nr;
    }
    case "^":
      return Math.pow(nl, nr);
    case "&":
      return nl & nr;
    case "|":
      return nl | nr;
    case "#":
      return nl ^ nr;
    case "<<":
      return nl << nr;
    case ">>":
      return nl >> nr;
    default:
      return Number.NaN;
  }
}

function safeJsonParse(raw: string): unknown {
  try {
    return JSON.parse(raw);
  } catch {
    return null;
  }
}

function evalScalarFuncCall(
  fc: FuncCall,
  tuple: TupleValues,
  ctx: EvalContext
): unknown {
  const fnName = extractQualifiedNameLast(fc.funcname).toLowerCase();
  const rawArgs = fc.args ?? [];

  if (fnName === "coalesce") {
    for (const a of rawArgs) {
      const v = evalSqlExpr(a, tuple, ctx);
      if (v !== null && v !== undefined) return v;
    }
    return null;
  }
  if (fnName === "nullif") {
    const a = evalSqlExpr(rawArgs[0], tuple, ctx);
    const b = evalSqlExpr(rawArgs[1], tuple, ctx);
    return sqlCompareTriBool("=", a, b) === true ? null : a;
  }

  const args = rawArgs.map((a) => evalSqlExpr(a, tuple, ctx));

  // Non-strict functions (handle NULL args themselves)
  switch (fnName) {
    case "concat": {
      const parts = args.map((a) => (a === null || a === undefined ? "" : operandText(a)));
      chargeBuiltValue(totalLength(parts), "concat()");
      return parts.join("");
    }
    case "concat_ws": {
      const sep = args[0];
      if (sep === null || sep === undefined) return null;
      const parts = args
        .slice(1)
        .filter((a) => a !== null && a !== undefined)
        .map(operandText);
      const sepText = operandText(sep);
      chargeBuiltValue(
        totalLength(parts) + sepText.length * Math.max(0, parts.length - 1),
        "concat_ws()"
      );
      return parts.join(sepText);
    }
    case "json_build_object":
    case "jsonb_build_object": {
      const out: Record<string, unknown> = {};
      for (let i = 0; i + 1 < args.length; i += 2) {
        const k = args[i];
        if (k === null || k === undefined) {
          throw new LiveSqlValidationError("null value not allowed for object key");
        }
        setOwn(out, operandText(k), args[i + 1] ?? null);
      }
      return out;
    }
    case "json_build_array":
    case "jsonb_build_array":
      return args.map((a) => (a === undefined ? null : a));
    case "num_nonnulls":
      return args.filter((a) => a !== null && a !== undefined).length;
    case "num_nulls":
      return args.filter((a) => a === null || a === undefined).length;
  }

  // Strict functions: if any argument is NULL, return NULL
  if (args.some((a) => a === null || a === undefined)) {
    return null;
  }

  switch (fnName) {
    // String functions
    case "lower":
      return String(args[0]).toLowerCase();
    case "upper":
      return String(args[0]).toUpperCase();
    case "initcap":
      return String(args[0])
        .toLowerCase()
        .replace(/(?:^|[^a-z0-9])[a-z]/g, (m) => m.toUpperCase());
    case "length":
    case "char_length":
    case "character_length":
      return codePointLength(String(args[0]));
    case "octet_length":
      return Buffer.byteLength(String(args[0]), "utf8");
    case "btrim":
    case "trim": {
      const s = String(args[0]);
      return args.length < 2 ? trimSpaces(s) : trimChars(s, String(args[1]));
    }
    case "ltrim": {
      const s = String(args[0]);
      return args.length < 2
        ? trimSpaces(s, "left")
        : trimChars(s, String(args[1]), "left");
    }
    case "rtrim": {
      const s = String(args[0]);
      return args.length < 2
        ? trimSpaces(s, "right")
        : trimChars(s, String(args[1]), "right");
    }
    case "substr":
    case "substring": {
      const start1 = Number(args[1]);
      if (Number.isNaN(start1) || Number.isNaN(Number(args[2] ?? 0))) {
        // `substring(s from 'regex')`, `substring(s similar p escape e)`
        throw new LiveSqlValidationError(
          `${fnName}() with a pattern is not supported in live queries; give a start position`
        );
      }
      const chars = [...String(args[0])];
      const startIdx = Math.max(0, start1 - 1);
      if (args.length >= 3) {
        const len = Math.max(0, Number(args[2]) + Math.min(0, start1 - 1));
        return chars.slice(startIdx, startIdx + len).join("");
      }
      return chars.slice(startIdx).join("");
    }
    case "left": {
      const chars = [...String(args[0])];
      const n = Number(args[1]);
      return (n >= 0 ? chars.slice(0, n) : chars.slice(0, Math.max(0, chars.length + n))).join("");
    }
    case "right": {
      const chars = [...String(args[0])];
      const n = Number(args[1]);
      if (n === 0) return "";
      if (n > 0) return chars.slice(-n).join("");
      return chars.slice(Math.min(chars.length, -n)).join("");
    }
    case "replace": {
      const source = String(args[0]);
      const search = String(args[1]);
      // PostgreSQL returns the string unchanged when it or the search string is empty.
      if (source.length === 0 || search.length === 0) return source;
      const parts = source.split(search);
      const replacement = String(args[2]);
      chargeBuiltValue(
        totalLength(parts) + replacement.length * (parts.length - 1),
        "replace()"
      );
      return parts.join(replacement);
    }
    case "split_part": {
      const delimiter = String(args[1]);
      const idx = Number(args[2]);
      if (idx === 0) {
        throw new LiveSqlValidationError("field position must not be zero");
      }
      // An empty delimiter does not split: the whole string is the only field.
      const parts = delimiter === "" ? [String(args[0])] : String(args[0]).split(delimiter);
      const resolved = idx > 0 ? idx - 1 : parts.length + idx;
      return parts[resolved] ?? "";
    }
    case "strpos":
    case "position": {
      // Note: Postgres `POSITION(sub IN str)` parses as `position(str, sub)`!
      const hay = String(args[0]);
      const needle = String(args[1]);
      if (needle.length === 0) return 1;
      const idx = hay.indexOf(needle);
      return idx === -1 ? 0 : [...hay.slice(0, idx)].length + 1;
    }
    case "starts_with":
      return String(args[0]).startsWith(String(args[1]));
    case "reverse":
      return [...String(args[0])].reverse().join("");
    case "repeat": {
      const unit = String(args[0]);
      const times = Math.max(0, Math.floor(Number(args[1])) || 0);
      chargeBuiltValue(unit.length * times, "repeat()");
      return unit.repeat(times);
    }
    case "lpad":
    case "rpad": {
      const len = Math.max(0, Math.floor(Number(args[1])) || 0);
      const str = String(args[0]);
      const fill = args.length >= 3 ? String(args[2]) : " ";
      // PostgreSQL counts code points. Budget the UTF-16 units before repeating.
      const input = textPrefix(str, len);
      const needed = len - input.count;
      if (!needed || !fill) {
        chargeBuiltValue(input.end, `${fnName}()`);
        return str.slice(0, input.end);
      }
      const prefix = textPrefix(fill, needed);
      const copies = Math.floor(needed / prefix.count);
      const tail = textPrefix(fill, needed % prefix.count).end;
      chargeBuiltValue(str.length + copies * prefix.end + tail, `${fnName}()`);
      const pad = fill.slice(0, prefix.end).repeat(copies) + fill.slice(0, tail);
      return fnName === "lpad" ? pad + str : str + pad;
    }
    case "regexp_replace": {
      // PostgreSQL semantics: `\1`..`\9` and `\&` in the replacement, flags g i c n m s p w q.
      const flagsRaw = args.length >= 4 ? String(args[3]) : "";
      return regexReplace(String(args[0]), String(args[1]), String(args[2]), flagsRaw);
    }

    // Math functions
    case "abs":
      return typeof args[0] === "bigint"
        ? args[0] < 0n
          ? -args[0]
          : args[0]
        : Math.abs(Number(args[0]));
    case "ceil":
    case "ceiling":
      return Math.ceil(Number(args[0]));
    case "floor":
      return Math.floor(Number(args[0]));
    case "round": {
      const v = Number(args[0]);
      if (args.length < 2) return Math.round(v);
      const places = Number(args[1]);
      const factor = Math.pow(10, places);
      return Math.round((v + Number.EPSILON) * factor) / factor;
    }
    case "trunc": {
      const v = Number(args[0]);
      if (args.length < 2) return Math.trunc(v);
      const places = Number(args[1]);
      const factor = Math.pow(10, places);
      return Math.trunc(v * factor) / factor;
    }
    case "mod": {
      const b = Number(args[1]);
      if (b === 0) throw new LiveSqlValidationError("division by zero");
      return Number(args[0]) % b;
    }
    case "power":
    case "pow":
      return Math.pow(Number(args[0]), Number(args[1]));
    case "sqrt":
      return Math.sqrt(Number(args[0]));
    case "sign":
      return Math.sign(Number(args[0]));
    case "ln":
      return Math.log(Number(args[0]));
    case "log":
    case "log10":
      return args.length >= 2
        ? Math.log(Number(args[1])) / Math.log(Number(args[0]))
        : Math.log10(Number(args[0]));
    case "exp":
      return Math.exp(Number(args[0]));

    // Array & JSON helpers
    case "cardinality":
      return Array.isArray(args[0]) ? args[0].length : 0;
    case "array_length": {
      if (!Array.isArray(args[0])) return null;
      const dim = Number(args[1]);
      if (dim !== 1) return null;
      return args[0].length === 0 ? null : args[0].length;
    }
    case "array_position": {
      if (!Array.isArray(args[0])) return null;
      const key = canonicalValueKey(args[1]);
      const idx = args[0].findIndex((el) => canonicalValueKey(el) === key);
      return idx === -1 ? null : idx + 1;
    }
    case "to_json":
    case "to_jsonb":
      return args[0];

    // Date/time extraction
    case "date_part":
    case "extract": {
      const field = String(args[0]).toLowerCase();
      const d =
        args[1] instanceof Date
          ? args[1]
          : new Date(normalizePgTimestamp(String(args[1])));
      if (Number.isNaN(d.getTime())) return null;
      switch (field) {
        case "year":
          return d.getUTCFullYear();
        case "month":
          return d.getUTCMonth() + 1;
        case "day":
          return d.getUTCDate();
        case "dow":
          return d.getUTCDay();
        case "hour":
          return d.getUTCHours();
        case "minute":
          return d.getUTCMinutes();
        case "second":
          return d.getUTCSeconds() + d.getUTCMilliseconds() / 1000;
        case "epoch":
          return d.getTime() / 1000;
        default:
          return null;
      }
    }
    case "date_trunc": {
      const field = String(args[0]).toLowerCase();
      const d =
        args[1] instanceof Date
          ? new Date(args[1].getTime())
          : new Date(normalizePgTimestamp(String(args[1])));
      if (Number.isNaN(d.getTime())) return null;
      if (field === "year") d.setUTCMonth(0, 1);
      if (field === "year" || field === "month") d.setUTCDate(1);
      if (field === "year" || field === "month" || field === "day") {
        d.setUTCHours(0, 0, 0, 0);
      } else if (field === "hour") {
        d.setUTCMinutes(0, 0, 0);
      } else if (field === "minute") {
        d.setUTCSeconds(0, 0);
      } else if (field === "second") {
        d.setUTCMilliseconds(0);
      }
      return d.toISOString();
    }

    default:
      throw new LiveSqlValidationError(
        `Unsupported scalar SQL function "${fnName}()"`
      );
  }
}

function textPrefix(s: string, limit: number): { count: number; end: number } {
  let count = 0, end = 0;
  for (const ch of s) {
    if (count === limit) break;
    count++;
    end += ch.length;
  }
  return { count, end };
}

function totalLength(parts: readonly string[]): number {
  let n = 0;
  for (const p of parts) n += p.length;
  return n;
}

// ============================================================================
// PostgreSQL Aggregate & Window Function Evaluators
// ============================================================================

export const AGGREGATE_FUNCTION_NAMES = new Set([
  "count",
  "sum",
  "avg",
  "min",
  "max",
  "bool_and",
  "every",
  "bool_or",
  "array_agg",
  "string_agg",
  "json_agg",
  "jsonb_agg",
  "bit_and",
  "bit_or",
  "bit_xor",
]);

export const WINDOW_ONLY_FUNCTION_NAMES = new Set([
  "row_number",
  "rank",
  "dense_rank",
  "percent_rank",
  "cume_dist",
  "ntile",
  "lag",
  "lead",
  "first_value",
  "last_value",
  "nth_value",
]);

export function isAggregateFuncCall(fc: FuncCall): boolean {
  if (fc.over) return false;
  const name = extractQualifiedNameLast(fc.funcname).toLowerCase();
  return AGGREGATE_FUNCTION_NAMES.has(name);
}

export function isWindowFuncCall(fc: FuncCall): boolean {
  return Boolean(fc.over);
}

export interface WeightedRowEntry {
  readonly tuple: TupleValues;
  readonly multiplicity: number;
}

/**
 * Evaluates a PostgreSQL aggregate `FuncCall` (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`,
 * `BOOL_AND`, `BOOL_OR`, `ARRAY_AGG`, `STRING_AGG`, `JSON_AGG`, `BIT_AND`/`OR`/`XOR`)
 * over a group's positive-multiplicity multiset entries, honoring `FILTER (WHERE ...)`,
 * `DISTINCT`, `ORDER BY` inside aggregates, and exact PostgreSQL NULL semantics.
 */
export function evaluateAggregateCall(
  fc: FuncCall,
  entries: readonly WeightedRowEntry[],
  ctx: EvalContext
): unknown {
  const fnName = extractQualifiedNameLast(fc.funcname).toLowerCase();
  const isStar = Boolean(fc.agg_star);
  const isDistinct = Boolean(fc.agg_distinct);
  const filterNode = fc.agg_filter;
  const orderNodes = fc.agg_order ?? [];

  // Expand positive-multiplicity instances passing `FILTER (WHERE ...)`
  let matchingTuples: TupleValues[] = [];
  for (const entry of entries) {
    if (entry.multiplicity <= 0) continue;
    if (filterNode && !evalSqlPredicate(filterNode, entry.tuple, ctx)) {
      continue;
    }
    for (let c = 0; c < entry.multiplicity; c++) {
      matchingTuples.push(entry.tuple);
    }
  }

  if (orderNodes.length > 0 && matchingTuples.length > 1) {
    const comparator = buildTupleSortComparator(orderNodes, ctx);
    matchingTuples = [...matchingTuples].sort(comparator);
  }

  if (fnName === "count" && isStar) {
    return matchingTuples.length;
  }

  const argExprs = fc.args ?? [];
  const firstArg = argExprs[0];
  let values: Array<{ val: unknown; tuple: TupleValues }> = [];
  for (const t of matchingTuples) {
    const v = firstArg ? evalSqlExpr(firstArg, t, ctx) : null;
    values.push({ val: v, tuple: t });
  }

  if (isDistinct) {
    const seen = new Set<string>();
    const deduped: Array<{ val: unknown; tuple: TupleValues }> = [];
    const collects = /^(array|json|jsonb|string)_agg$/.test(fnName);
    for (const item of values) {
      // The collecting aggregates keep one NULL; the others skip NULLs in any case.
      if (!collects && (item.val === null || item.val === undefined)) continue;
      const k = canonicalValueKey(item.val);
      if (!seen.has(k)) {
        seen.add(k);
        deduped.push(item);
      }
    }
    // PostgreSQL finds duplicates by sorting, so without an ORDER BY of its own the result
    // is in ascending order, NULL last. jsonb values of several kinds have an order of
    // their own, which the comparison here does not know: they stay as they came.
    if (collects && orderNodes.length === 0 && isOneScalarKind(deduped)) {
      deduped.sort((x, y) => sqlCompareTotalOrder(x.val, y.val));
    }
    values = deduped;
  }

  switch (fnName) {
    case "count": {
      let c = 0;
      for (const item of values) {
        if (item.val !== null && item.val !== undefined) c++;
      }
      return c;
    }
    case "sum": {
      let hasAny = false;
      let bigSum = 0n;
      let useFloat = false;
      let floatSum = 0;

      for (const { val } of values) {
        if (val === null || val === undefined) continue;
        hasAny = true;
        if (!useFloat && typeof val === "bigint") {
          bigSum += val;
        } else if (
          !useFloat &&
          typeof val === "number" &&
          Number.isInteger(val) &&
          Number.isSafeInteger(val)
        ) {
          bigSum += BigInt(val);
        } else {
          if (!useFloat) {
            useFloat = true;
            floatSum = Number(bigSum);
          }
          floatSum += Number(val);
        }
      }
      if (!hasAny) return null;
      if (useFloat) return floatSum;
      const asNum = Number(bigSum);
      return Number.isSafeInteger(asNum) ? asNum : bigSum;
    }
    case "avg": {
      let count = 0;
      let total = 0;
      for (const { val } of values) {
        if (val === null || val === undefined) continue;
        count++;
        total += Number(val);
      }
      return count === 0 ? null : total / count;
    }
    case "min":
    case "max": {
      const wantMin = fnName === "min";
      let best: unknown = null;
      for (const { val } of values) {
        if (val === null || val === undefined) continue;
        if (best === null) {
          best = val;
        } else {
          const cmp = sqlCompareNonNull(val, best);
          if ((wantMin && cmp < 0) || (!wantMin && cmp > 0)) {
            best = val;
          }
        }
      }
      return best;
    }
    case "bool_and":
    case "every": {
      let hasAny = false;
      for (const { val } of values) {
        if (val === null || val === undefined) continue;
        hasAny = true;
        if (coerceToBool(val) === false) return false;
      }
      return hasAny ? true : null;
    }
    case "bool_or": {
      let hasAny = false;
      for (const { val } of values) {
        if (val === null || val === undefined) continue;
        hasAny = true;
        if (coerceToBool(val) === true) return true;
      }
      return hasAny ? false : null;
    }
    case "array_agg":
    case "json_agg":
    case "jsonb_agg": {
      // Note: PostgreSQL `ARRAY_AGG` and `JSON_AGG` INCLUDE NULL elements (returning NULL only if 0 input rows)!
      if (matchingTuples.length === 0) return null;
      // `values` holds each matching row's argument (deduplicated under DISTINCT).
      const items = values.map((v) => v.val ?? null);
      let bytes = 8;
      for (const item of items) bytes += approxValueBytes(item);
      chargeBuiltValue(bytes, `${fnName}()`);
      return items;
    }
    case "string_agg": {
      const secondArg = argExprs[1];
      const pieces: string[] = [];
      for (const item of values) {
        if (item.val === null || item.val === undefined) continue;
        const sep = secondArg ? evalSqlExpr(secondArg, item.tuple, ctx) : ",";
        if (sep === null || sep === undefined) continue;
        if (pieces.length > 0) pieces.push(String(sep));
        pieces.push(String(item.val));
      }
      chargeBuiltValue(totalLength(pieces), "string_agg()");
      return pieces.length === 0 && values.every((v) => v.val === null || v.val === undefined)
        ? null
        : pieces.join("");
    }
    case "bit_and": {
      let acc: number | null = null;
      for (const { val } of values) {
        if (val === null || val === undefined) continue;
        acc = acc === null ? Number(val) : acc & Number(val);
      }
      return acc;
    }
    case "bit_or": {
      let acc: number | null = null;
      for (const { val } of values) {
        if (val === null || val === undefined) continue;
        acc = acc === null ? Number(val) : acc | Number(val);
      }
      return acc;
    }
    case "bit_xor": {
      let acc: number | null = null;
      for (const { val } of values) {
        if (val === null || val === undefined) continue;
        acc = acc === null ? Number(val) : acc ^ Number(val);
      }
      return acc;
    }
    default:
      throw new LiveSqlValidationError(
        `Unsupported aggregate function "${fnName}()"`
      );
  }
}

export function buildTupleSortComparator(
  sortClause: readonly Node[],
  ctx: EvalContext
): (a: TupleValues, b: TupleValues) => number {
  const specs = sortClause
    .map((n) => ("SortBy" in n && n.SortBy ? n.SortBy : null))
    .filter((s): s is SortBy => s !== null);

  return (a, b) => {
    for (const s of specs) {
      const dir: "asc" | "desc" =
        s.sortby_dir === "SORTBY_DESC" ? "desc" : "asc";
      const nulls: "first" | "last" | undefined =
        s.sortby_nulls === "SORTBY_NULLS_FIRST"
          ? "first"
          : s.sortby_nulls === "SORTBY_NULLS_LAST"
            ? "last"
            : undefined;
      const av = evalSqlExpr(s.node, a, ctx);
      const bv = evalSqlExpr(s.node, b, ctx);
      const cmp = sqlCompareTotalOrder(av, bv, dir, nulls);
      if (cmp !== 0) return cmp;
    }
    return 0;
  };
}

// PostgreSQL `parsenodes.h` frameOptions bitflags
export const FRAMEOPTION_NONDEFAULT = 0x00001;
export const FRAMEOPTION_RANGE = 0x00002;
export const FRAMEOPTION_ROWS = 0x00004;
export const FRAMEOPTION_GROUPS = 0x00008;
const FRAMEOPTION_BETWEEN = 0x00010;
const FRAMEOPTION_START_UNBOUNDED_PRECEDING = 0x00020;
const FRAMEOPTION_END_UNBOUNDED_PRECEDING = 0x00040;
const FRAMEOPTION_START_UNBOUNDED_FOLLOWING = 0x00080;
const FRAMEOPTION_END_UNBOUNDED_FOLLOWING = 0x00100;
const FRAMEOPTION_START_CURRENT_ROW = 0x00200;
const FRAMEOPTION_END_CURRENT_ROW = 0x00400;
const FRAMEOPTION_START_OFFSET_PRECEDING = 0x00800;
const FRAMEOPTION_END_OFFSET_PRECEDING = 0x01000;
const FRAMEOPTION_START_OFFSET_FOLLOWING = 0x02000;
const FRAMEOPTION_END_OFFSET_FOLLOWING = 0x04000;
const FRAMEOPTION_EXCLUDE_CURRENT_ROW = 0x08000;
const FRAMEOPTION_EXCLUDE_GROUP = 0x10000;
const FRAMEOPTION_EXCLUDE_TIES = 0x20000;

// Floating-point arithmetic retains floating-point rounding through operators.
function floatingOffset(expr: Node | undefined): boolean {
  if (!expr) return false;
  if ("TypeCast" in expr) {
    const type = extractQualifiedNameLast(expr.TypeCast?.typeName?.names ?? []);
    return type === "float4" || type === "float8";
  }
  return "A_Expr" in expr &&
    (floatingOffset(expr.A_Expr?.lexpr) || floatingOffset(expr.A_Expr?.rexpr));
}

/**
 * Evaluates a frame offset (`<expr> PRECEDING` / `FOLLOWING`). The parser already refused
 * column references, so the expression is a constant or a parameter. ROWS and GROUPS offsets
 * are `bigint` in Postgres; RANGE offsets keep their value.
 */
function frameOffsetValue(
  expr: Node | undefined,
  which: "starting" | "ending",
  frameOpts: number,
  anyTuple: TupleValues,
  ctx: EvalContext
): number | bigint {
  const raw = expr ? evalSqlExpr(expr, anyTuple, ctx) : null;
  if (raw === null || raw === undefined) {
    throw new LiveSqlValidationError(`frame ${which} offset must not be null`);
  }
  if ((frameOpts & (FRAMEOPTION_ROWS | FRAMEOPTION_GROUPS)) !== 0) {
    // Preserve literal precision through the bigint cast. Floating arithmetic rounds
    // ties to even, whereas Postgres numeric rounds ties away from zero.
    const literal = expr && "A_Const" in expr ? expr.A_Const?.fval?.fval : undefined;
    let rounded: bigint | number | null | undefined;
    if (literal !== undefined) {
      rounded = PgNumeric.parse(literal)?.toBigInt();
    } else if (typeof raw === "string") {
      rounded = parsePgInteger(raw);
      if (rounded === null) throw new LiveSqlValidationError(`invalid input syntax for type bigint: "${raw}"`);
    } else if (typeof raw === "bigint") {
      rounded = raw;
    } else if (typeof raw === "number") {
      rounded = floatingOffset(expr) ? roundHalfEven(raw) : Math.sign(raw) * Math.round(Math.abs(raw));
    }
    if (rounded == null || !Number.isFinite(Number(rounded)) || rounded >= 9223372036854775808n) {
      throw new LiveSqlValidationError(`frame ${which} offset is out of range for bigint`);
    }
    if (rounded < 0) {
      throw new LiveSqlValidationError(`frame ${which} offset must not be negative`);
    }
    return rounded;
  }
  // A quoted literal (`'Infinity' PRECEDING`) takes the number type of the ORDER BY column.
  const value = typeof raw === "string" ? parseNumberLiteral(raw) : raw;
  if (typeof value !== "number" && typeof value !== "bigint") {
    throw new LiveSqlValidationError(
      "RANGE with offset PRECEDING/FOLLOWING is only supported for number offsets in live queries"
    );
  }
  if ((typeof value === "number" && Number.isNaN(value)) || value < 0) {
    throw new LiveSqlValidationError(
      "invalid preceding or following size in window function"
    );
  }
  return value;
}

function parseNumberLiteral(text: string): number | bigint | null {
  const t = text.trim().toLowerCase();
  // An integer past 2^53 stays exact (for bigint keys); doubles take it as Number later.
  if (/^[+-]?\d+$/.test(t) && !Number.isSafeInteger(Number(t))) return BigInt(t);
  if (t === "infinity" || t === "+infinity" || t === "inf" || t === "+inf") return Infinity;
  if (t === "-infinity" || t === "-inf") return -Infinity;
  if (t === "nan") return NaN;
  if (!/^[+-]?(\d+\.?\d*|\.\d+)(e[+-]?\d+)?$/.test(t)) return null;
  return Number(t);
}

/**
 * Postgres `in_range(val, base, offset, sub, less)` for number keys: is `val <= base -/+ offset`
 * (`less`) or `val >= base -/+ offset` (not `less`). NaN sorts above every number and equals NaN.
 */
function pgInRange(
  val: unknown,
  base: unknown,
  offset: number | bigint,
  sub: boolean,
  less: boolean,
  integerRange: boolean
): boolean {
  if (
    (typeof val !== "number" && typeof val !== "bigint") ||
    (typeof base !== "number" && typeof base !== "bigint")
  ) {
    throw new LiveSqlValidationError(
      "RANGE with offset PRECEDING/FOLLOWING is only supported for number columns in live queries"
    );
  }
  if (typeof val === "number" && Number.isNaN(val)) {
    return typeof base === "number" && Number.isNaN(base) ? true : !less;
  }
  if (typeof base === "number" && Number.isNaN(base)) return less;
  // A text-to-bigint cast may produce a safe JS number, but its frame bound
  // can still cross 2^53. Use the SQL key type for the entire partition.
  if (integerRange) {
    const bound = sub ? BigInt(base) - BigInt(offset) : BigInt(base) + BigInt(offset);
    return less ? val <= bound : val >= bound;
  }
  const b = Number(base);
  const o = Number(offset);
  // Postgres: an infinite offset from an infinite base in the same direction stays in range.
  if (!Number.isFinite(o) && !Number.isFinite(b) && (sub ? b > 0 : b < 0)) return true;
  const sum = sub ? b - o : b + o;
  const v = Number(val);
  return less ? v <= sum : v >= sum;
}

/**
 * Evaluates a PostgreSQL window function (`fc` with `WindowDef`) across an ordered
 * partition of tuples `orderedTuples`, returning one computed value per row index `0..N-1`.
 */
interface RunningAggregate {
  add(val: unknown): void;
  result(): unknown;
}

/**
 * An aggregate that takes one value at a time, for window frames that only grow. After each
 * `add`, `result` is what {@link evaluateAggregateCall} returns for the values so far: both
 * take the values in the same order with the same arithmetic, so float sums are equal to the
 * last bit too. Null for an aggregate that has no such form here.
 */
function createRunningAggregate(fnName: string): RunningAggregate | null {
  let count = 0;
  switch (fnName) {
    case "count":
      return {
        add: (val) => {
          if (val !== null && val !== undefined) count++;
        },
        result: () => count,
      };
    case "sum": {
      let bigSum = 0n;
      let useFloat = false;
      let floatSum = 0;
      return {
        add: (val) => {
          if (val === null || val === undefined) return;
          count++;
          if (!useFloat && typeof val === "bigint") {
            bigSum += val;
          } else if (!useFloat && typeof val === "number" && Number.isSafeInteger(val)) {
            bigSum += BigInt(val);
          } else {
            if (!useFloat) {
              useFloat = true;
              floatSum = Number(bigSum);
            }
            floatSum += Number(val);
          }
        },
        result: () => {
          if (count === 0) return null;
          if (useFloat) return floatSum;
          const asNum = Number(bigSum);
          return Number.isSafeInteger(asNum) ? asNum : bigSum;
        },
      };
    }
    case "avg": {
      let total = 0;
      return {
        add: (val) => {
          if (val === null || val === undefined) return;
          count++;
          total += Number(val);
        },
        result: () => (count === 0 ? null : total / count),
      };
    }
    case "min":
    case "max": {
      const sign = fnName === "min" ? -1 : 1;
      let best: unknown = null;
      return {
        add: (val) => {
          if (val === null || val === undefined) return;
          if (best === null || sqlCompareNonNull(val, best) * sign > 0) best = val;
        },
        result: () => best,
      };
    }
    case "bool_and":
    case "every":
    case "bool_or": {
      const decisive = fnName === "bool_or";
      let decided = false;
      return {
        add: (val) => {
          if (val === null || val === undefined) return;
          count++;
          if (coerceToBool(val) === decisive) decided = true;
        },
        result: () => (count === 0 ? null : decided ? decisive : !decisive),
      };
    }
    default:
      return null;
  }
}

export function evaluateWindowCallForPartition(
  fc: FuncCall,
  winDef: WindowDef,
  orderedTuples: readonly TupleValues[],
  ctx: EvalContext,
  integerRange: boolean
): unknown[] {
  const n = orderedTuples.length;
  if (n === 0) return [];

  const fnName = extractQualifiedNameLast(fc.funcname).toLowerCase();
  const orderNodes = winDef.orderClause ?? [];
  const peerCmp =
    orderNodes.length > 0 ? buildTupleSortComparator(orderNodes, ctx) : null;

  // Compute peer group bounds `[peerStart[i], peerEnd[i]]` (inclusive) for each index `i`
  const peerStart = new Int32Array(n);
  const peerEnd = new Int32Array(n);
  if (!peerCmp) {
    for (let i = 0; i < n; i++) {
      peerStart[i] = 0;
      peerEnd[i] = n - 1;
    }
  } else {
    let start = 0;
    for (let i = 0; i < n; i++) {
      if (i > start && peerCmp(orderedTuples[start]!, orderedTuples[i]!) !== 0) {
        for (let k = start; k < i; k++) peerEnd[k] = i - 1;
        start = i;
      }
      peerStart[i] = start;
    }
    for (let k = start; k < n; k++) peerEnd[k] = n - 1;
  }

  const args = fc.args ?? [];

  // Ranking & Offset Window Functions
  switch (fnName) {
    case "row_number":
      return Array.from({ length: n }, (_, i) => i + 1);
    case "rank":
      return Array.from({ length: n }, (_, i) => peerStart[i]! + 1);
    case "dense_rank": {
      const out = new Array<number>(n);
      let dRank = 1;
      for (let i = 0; i < n; i++) {
        if (i > 0 && peerStart[i] !== peerStart[i - 1]) dRank++;
        out[i] = dRank;
      }
      return out;
    }
    case "percent_rank": {
      if (n <= 1) return new Array<number>(n).fill(0);
      return Array.from({ length: n }, (_, i) => peerStart[i]! / (n - 1));
    }
    case "cume_dist":
      return Array.from({ length: n }, (_, i) => (peerEnd[i]! + 1) / n);
    case "ntile": {
      const bucketsRaw = evalSqlExpr(args[0], orderedTuples[0]!, ctx);
      if (bucketsRaw === null || bucketsRaw === undefined) return new Array<null>(n).fill(null);
      const buckets = Number(bucketsRaw);
      if (!(buckets > 0)) {
        throw new LiveSqlValidationError("argument of ntile must be greater than zero");
      }
      const base = Math.floor(n / buckets);
      const rem = n % buckets;
      const out = new Array<number>(n);
      let idx = 0;
      // Buckets after the last row are empty: a client may ask for any number of them.
      for (let b = 1; idx < n; b++) {
        const count = base + (b <= rem ? 1 : 0);
        for (let c = 0; c < count && idx < n; c++) {
          out[idx++] = b;
        }
      }
      return out;
    }
    case "lag":
    case "lead": {
      const isLead = fnName === "lead";
      const out = new Array<unknown>(n);
      for (let i = 0; i < n; i++) {
        const offset =
          args.length >= 2
            ? Number(evalSqlExpr(args[1], orderedTuples[i]!, ctx) ?? 1)
            : 1;
        const targetIdx = isLead ? i + offset : i - offset;
        if (targetIdx >= 0 && targetIdx < n) {
          out[i] = evalSqlExpr(args[0], orderedTuples[targetIdx]!, ctx);
        } else {
          out[i] =
            args.length >= 3
              ? evalSqlExpr(args[2], orderedTuples[i]!, ctx)
              : null;
        }
      }
      return out;
    }
  }

  // Frame-based window functions (`FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE`, and all Aggregates)
  const frameOpts = winDef.frameOptions ?? 0;
  const isNonDefault = (frameOpts & FRAMEOPTION_NONDEFAULT) !== 0;
  const isRowsMode = (frameOpts & FRAMEOPTION_ROWS) !== 0;
  const isGroupsMode = (frameOpts & FRAMEOPTION_GROUPS) !== 0;
  const hasOrder = orderNodes.length > 0;

  // Only GROUPS needs random access to peer groups. Skip straight to each next group.
  const groupFirst: number[] = [];
  if (isGroupsMode) {
    for (let i = 0; i < n; i = peerEnd[i]! + 1) groupFirst.push(i);
  }
  let groupIndex = -1;

  const startOffset =
    isNonDefault &&
    (frameOpts & (FRAMEOPTION_START_OFFSET_PRECEDING | FRAMEOPTION_START_OFFSET_FOLLOWING)) !== 0
      ? frameOffsetValue(winDef.startOffset, "starting", frameOpts, orderedTuples[0]!, ctx)
      : null;
  const endOffset =
    isNonDefault &&
    (frameOpts & FRAMEOPTION_BETWEEN) !== 0 &&
    (frameOpts & (FRAMEOPTION_END_OFFSET_PRECEDING | FRAMEOPTION_END_OFFSET_FOLLOWING)) !== 0
      ? frameOffsetValue(winDef.endOffset, "ending", frameOpts, orderedTuples[0]!, ctx)
      : null;

  // RANGE with an offset compares the single ORDER BY value of each row (Postgres `in_range`).
  const rangeOffsetMode =
    !isRowsMode && !isGroupsMode && (startOffset !== null || endOffset !== null);
  let rangeKeys: unknown[] = [];
  let rangeAsc = true;
  let rangeNullsFirst = false;
  if (rangeOffsetMode) {
    const sb = orderNodes.length === 1 && "SortBy" in orderNodes[0]! ? orderNodes[0]!.SortBy : undefined;
    if (!sb) {
      throw new LiveSqlValidationError(
        "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column"
      );
    }
    rangeAsc = sb.sortby_dir !== "SORTBY_DESC";
    rangeNullsFirst =
      sb.sortby_nulls === "SORTBY_NULLS_FIRST" ||
      (sb.sortby_nulls !== "SORTBY_NULLS_LAST" && !rangeAsc);
    rangeKeys = orderedTuples.map((t) => evalSqlExpr(sb.node, t, ctx));
  }

  /**
   * `true` when row `k` sits on or after a RANGE bound of row `i` (`after` is false) or on or before
   * it (`after` is true), following Postgres `update_frameheadpos` / `update_frametailpos`:
   * NULL and non-NULL keys are never within an offset of each other, NULLs are peers.
   */
  const rangeWithin = (
    k: number,
    i: number,
    offset: number | bigint,
    preceding: boolean,
    isTail: boolean
  ): boolean => {
    const kv = rangeKeys[k];
    const iv = rangeKeys[i];
    const kNull = kv === null || kv === undefined;
    const iNull = iv === null || iv === undefined;
    if (kNull || iNull) {
      if (kNull && iNull) return true;
      // The NULL rows sit before (nulls first) or after (nulls last) every other row.
      const kBefore = kNull ? rangeNullsFirst : !rangeNullsFirst;
      return isTail ? kBefore : !kBefore;
    }
    // Descending order reverses both the offset direction and the comparison.
    return pgInRange(kv, iv, offset, preceding === rangeAsc, isTail === rangeAsc, integerRange);
  };

  // RANGE offset bounds only move forward as `i` grows (rows are sorted by the key), so, as
  // Postgres does, each bound resumes from where it stopped for the previous row: O(n) per partition.
  let rangeHead = 0;
  let rangeTail = -1;
  const out = new Array<unknown>(n);

  // A frame that starts at the first row only ever grows, so one pass over the partition
  // gives every row its value. Taking each row's frame by itself is quadratic.
  const excludes =
    FRAMEOPTION_EXCLUDE_CURRENT_ROW | FRAMEOPTION_EXCLUDE_GROUP | FRAMEOPTION_EXCLUDE_TIES;
  const endsAtCurrentRow = isNonDefault
    ? !(frameOpts & FRAMEOPTION_BETWEEN) || (frameOpts & FRAMEOPTION_END_CURRENT_ROW) !== 0
    : hasOrder;
  const running =
    (!isNonDefault || (frameOpts & FRAMEOPTION_START_UNBOUNDED_PRECEDING) !== 0) &&
    (frameOpts & excludes) === 0 &&
    (endsAtCurrentRow || !isNonDefault || (frameOpts & FRAMEOPTION_END_UNBOUNDED_FOLLOWING) !== 0) &&
    !fc.agg_distinct &&
    !fc.agg_order?.length
      ? createRunningAggregate(fnName)
      : null;
  if (running) {
    let next = 0;
    for (let i = 0; i < n; i++) {
      const end = !endsAtCurrentRow ? n - 1 : isRowsMode ? i : peerEnd[i]!;
      if (next > end) {
        // A peer of the previous row has the same frame.
        out[i] = out[i - 1];
        continue;
      }
      for (; next <= end; next++) {
        const tuple = orderedTuples[next]!;
        if (fc.agg_filter && !evalSqlPredicate(fc.agg_filter, tuple, ctx)) continue;
        running.add(fc.agg_star ? true : args[0] ? evalSqlExpr(args[0], tuple, ctx) : null);
      }
      out[i] = running.result();
    }
    return out;
  }

  for (let i = 0; i < n; i++) {
    if (isGroupsMode && peerStart[i] === i) groupIndex++;
    let fStart = 0;
    let fEnd = n - 1;

    if (!isNonDefault) {
      // Postgres default frame: if ORDER BY present -> RANGE UNBOUNDED PRECEDING TO CURRENT ROW (peerEnd);
      // if no ORDER BY -> entire partition [0, n - 1].
      fStart = 0;
      fEnd = hasOrder ? peerEnd[i]! : n - 1;
    } else {
      // Start bound
      if (frameOpts & FRAMEOPTION_START_UNBOUNDED_PRECEDING) {
        fStart = 0;
      } else if (frameOpts & FRAMEOPTION_START_UNBOUNDED_FOLLOWING) {
        fStart = n;
      } else if (frameOpts & FRAMEOPTION_START_CURRENT_ROW) {
        fStart = isRowsMode ? i : peerStart[i]!;
      } else if (startOffset !== null) {
        const preceding = (frameOpts & FRAMEOPTION_START_OFFSET_PRECEDING) !== 0;
        if (isRowsMode) {
          fStart = i + (preceding ? -1 : 1) * Number(startOffset);
        } else if (isGroupsMode) {
          const g = groupIndex + (preceding ? -1 : 1) * Number(startOffset);
          fStart = g < 0 ? 0 : (groupFirst[g] ?? n);
        } else {
          let k = rangeHead;
          while (k < n && !rangeWithin(k, i, startOffset, preceding, false)) k++;
          fStart = rangeHead = k;
        }
      }

      // End bound
      if (!(frameOpts & FRAMEOPTION_BETWEEN)) {
        fEnd = isRowsMode ? i : peerEnd[i]!;
      } else if (frameOpts & FRAMEOPTION_END_UNBOUNDED_PRECEDING) {
        fEnd = -1;
      } else if (frameOpts & FRAMEOPTION_END_UNBOUNDED_FOLLOWING) {
        fEnd = n - 1;
      } else if (frameOpts & FRAMEOPTION_END_CURRENT_ROW) {
        fEnd = isRowsMode ? i : peerEnd[i]!;
      } else if (endOffset !== null) {
        const preceding = (frameOpts & FRAMEOPTION_END_OFFSET_PRECEDING) !== 0;
        if (isRowsMode) {
          fEnd = i + (preceding ? -1 : 1) * Number(endOffset);
        } else if (isGroupsMode) {
          const g = groupIndex + (preceding ? -1 : 1) * Number(endOffset);
          fEnd = g < 0 ? -1 : (groupFirst[g + 1] ?? n) - 1;
        } else {
          let k = rangeTail;
          while (k + 1 < n && rangeWithin(k + 1, i, endOffset, preceding, true)) k++;
          fEnd = rangeTail = k;
        }
      }
    }

    const clampedStart = Math.max(0, fStart);
    const clampedEnd = Math.min(n - 1, fEnd);

    const excludeCurrent = (frameOpts & FRAMEOPTION_EXCLUDE_CURRENT_ROW) !== 0;
    const excludeGroup = (frameOpts & FRAMEOPTION_EXCLUDE_GROUP) !== 0;
    const excludeTies = (frameOpts & FRAMEOPTION_EXCLUDE_TIES) !== 0;

    const includedIndices: number[] = [];
    if (clampedStart <= clampedEnd) {
      const pStart = peerStart[i]!;
      const pEnd = peerEnd[i]!;
      for (let k = clampedStart; k <= clampedEnd; k++) {
        if (excludeCurrent && k === i) continue;
        if (excludeGroup && k >= pStart && k <= pEnd) continue;
        if (excludeTies && k >= pStart && k <= pEnd && k !== i) continue;
        includedIndices.push(k);
      }
    }

    const strippedFc: FuncCall = { ...fc, over: undefined };

    if (includedIndices.length === 0) {
      if (fnName === "first_value" || fnName === "last_value" || fnName === "nth_value") {
        out[i] = null;
      } else {
        out[i] = evaluateAggregateCall(strippedFc, [], ctx);
      }
      continue;
    }

    if (fnName === "first_value") {
      out[i] = evalSqlExpr(args[0], orderedTuples[includedIndices[0]!]!, ctx);
      continue;
    }
    if (fnName === "last_value") {
      out[i] = evalSqlExpr(
        args[0],
        orderedTuples[includedIndices[includedIndices.length - 1]!]!,
        ctx
      );
      continue;
    }
    if (fnName === "nth_value") {
      const nth = Number(evalSqlExpr(args[1], orderedTuples[i]!, ctx) ?? 1);
      if (nth < 1) {
        throw new LiveSqlValidationError("argument of nth_value must be greater than zero");
      }
      out[i] =
        nth <= includedIndices.length
          ? evalSqlExpr(args[0], orderedTuples[includedIndices[nth - 1]!]!, ctx)
          : null;
      continue;
    }

    // Windowed Aggregate (`SUM(...) OVER (...)`, `COUNT(...) OVER (...)`, etc.)
    const frameEntries: WeightedRowEntry[] = includedIndices.map((idx) => ({
      tuple: orderedTuples[idx]!,
      multiplicity: 1,
    }));
    out[i] = evaluateAggregateCall(strippedFc, frameEntries, ctx);
  }

  return out;
}
