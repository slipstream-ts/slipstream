/**
 * Scoped Row Layout & PostgreSQL Expression, Cast, 3-Valued Logic, Aggregate,
 * and Window Function Evaluator over `libpg-query` AST nodes.
 */

import type {
  A_Expr,
  CaseExpr,
  ColumnRef,
  A_Indices,
  A_Indirection,
  FuncCall,
  Node,
  RowExpr,
  SortBy,
  SubLink,
  TypeCast,
  TypeName,
  WindowDef,
} from "libpg-query";
import type { RowData } from "../types.ts";
import { JSON_NULL, pgArrayParser } from "../pg/oids.ts";
import { getOwn, setOwn } from "../own-keys.ts";
import {
  codePointLength,
  padBpcharText,
  pgArrayText,
  toBpchar,
  matchSqlLike,
  trimChars,
  trimSpaces,
} from "../where/evaluator.ts";
import { trimBpcharText, trimBpcharValue } from "../where/typing.ts";
import { pgJsonbContains } from "../where/jsonb.ts";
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
  /**
   * A row (or array of rows) held with the padding of its char(n) fields: where they are, so a
   * read for a comparison drops it (#309). Outputs read the slot as held.
   */
  readonly padShape?: PadShape;
}

/**
 * Where a value holds char(n) padding: "bpchar" for a char(n) value or the elements of a
 * char(n)[], `row` for the fields of a row, `items` for the elements of an array of rows.
 */
export type PadShape =
  | "bpchar"
  | { readonly row: readonly (PadShape | undefined)[] }
  | { readonly items: readonly (PadShape | undefined)[] }
  | { readonly each: PadShape };

export type ColumnResolution =
  | { kind: "local"; index: number; typeName?: string; padShape?: PadShape }
  | {
      kind: "outer";
      outerDepth: number;
      index: number;
      key: string;
      typeName?: string;
      padShape?: PadShape;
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

export class RowLayout {
  public readonly slots: readonly ColumnSlot[];
  public readonly parent?: RowLayout;
  private readonly byQualified = new Map<string, number[]>();
  private readonly byUnqualified = new Map<string, number[]>();
  /**
   * The same, keyed by the exact column name. Postgres has already folded unquoted names
   * to lower case, so `"Id"` and `id` are different columns: an exact match wins over one
   * that only differs by case (#118).
   */
  private readonly byQualifiedExact = new Map<string, number[]>();
  private readonly byUnqualifiedExact = new Map<string, number[]>();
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

    for (const slot of slots) {
      if (slot.internal) continue;
      const colLower = slot.name.toLowerCase();
      if (slot.tableAlias) {
        const qKey = `${slot.tableAlias.toLowerCase()}.${colLower}`;
        let qList = this.byQualified.get(qKey);
        if (!qList) {
          qList = [];
          this.byQualified.set(qKey, qList);
        }
        qList.push(slot.index);
        pushIndex(
          this.byQualifiedExact,
          `${slot.tableAlias.toLowerCase()}.${slot.name}`,
          slot.index
        );
      }
      if (!slot.qualifiedOnly && !slot.usingMerged) {
        let uList = this.byUnqualified.get(colLower);
        if (!uList) {
          uList = [];
          this.byUnqualified.set(colLower, uList);
        }
        uList.push(slot.index);
        pushIndex(this.byUnqualifiedExact, slot.name, slot.index);
      }
    }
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
        this.byQualifiedExact.get(`${qualifier.toLowerCase()}.${colName}`) ??
        this.byQualified.get(qKey);
      if (hits && hits.length === 1) {
        const idx = hits[0]!;
        const typeName = this.slots[idx]?.typeName;
        const padShape = this.slots[idx]?.padShape;
        return depth === 0
          ? { kind: "local", index: idx, typeName, padShape }
          : {
              kind: "outer",
              outerDepth: depth,
              index: idx,
              key: `${depth}:${idx}`,
              typeName,
              padShape,
            };
      }
      if (hits && hits.length > 1) {
        return {
          kind: "ambiguous",
          description: `column reference "${qualifier}.${colName}" is ambiguous`,
        };
      }
    } else {
      const exactHits = this.byUnqualifiedExact.get(colName);
      const mergedIdx =
        this.mergedUsingByCol.get(colName) ??
        (exactHits ? undefined : this.mergedUsingByColLower.get(colLower));
      if (mergedIdx !== undefined) {
        const typeName = this.slots[mergedIdx]?.typeName;
        const padShape = this.slots[mergedIdx]?.padShape;
        return depth === 0
          ? { kind: "local", index: mergedIdx, typeName, padShape }
          : {
              kind: "outer",
              outerDepth: depth,
              index: mergedIdx,
              key: `${depth}:${mergedIdx}`,
              typeName,
              padShape,
            };
      }
      const hits = exactHits ?? this.byUnqualified.get(colLower);
      if (hits && hits.length === 1) {
        const idx = hits[0]!;
        const typeName = this.slots[idx]?.typeName;
        const padShape = this.slots[idx]?.padShape;
        return depth === 0
          ? { kind: "local", index: idx, typeName, padShape }
          : {
              kind: "outer",
              outerDepth: depth,
              index: idx,
              key: `${depth}:${idx}`,
              typeName,
              padShape,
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
  | {
      kind: "scalar";
      count: number;
      value: unknown;
      /** The value as the subquery printed it, when that keeps char(n) padding `value` lacks. */
      padded?: unknown;
    }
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

function extractTemporalMicros(val: unknown): bigint | null {
  if (val instanceof SqlTimestamp) return val.micros;
  if (val instanceof Date) {
    const ms = val.getTime();
    return Number.isNaN(ms) ? null : BigInt(ms) * 1000n;
  }
  const parsed = parsePgTimestampMicros(String(val));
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
        const l = lElems[i];
        const r = rElems[i];
        const sub = l instanceof SqlRowTuple && r instanceof SqlRowTuple
          ? sqlIsNotDistinctFrom(l, r)
          : sqlCompareTriBool("=", l, r);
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
    if (baseType === "bpchar") {
      // char(n)[] cuts each element to n characters, and holds it without its padding.
      const n = bpcharTypmod(typeNameNode);
      const each = (item: unknown): unknown => (Array.isArray(item) ? item.map(each) : castBpcharHeld(item, n));
      return arr.map(each);
    }
    return arr.map((item) => castScalarType(item, baseType));
  }

  if (baseType === "bpchar") return castBpcharHeld(val, bpcharTypmod(typeNameNode));

  return castScalarType(val, baseType);
}

/** char(n) cuts a longer value to n characters; the value is held without its padding. */
function castBpcharHeld(val: unknown, n: number | undefined): unknown {
  if (val === null || val === undefined) return null;
  const text = castScalarType(val, "bpchar");
  if (typeof text !== "string") return text;
  return toBpchar(text, n);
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
      const parsed = parsePgTimestampMicros(rawStr);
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
      const v = evalSubLinkResult(node.SubLink, subVal, tuple, ctx);
      // ARRAY(SELECT ch ...) holds padded elements (for output); they compare without it.
      if (node.SubLink.subLinkType !== "ARRAY_SUBLINK" || !Array.isArray(v)) return v;
      if (arrayStringKind(node, ctx) === "bpchar") return trimBpcharValue(v);
      // ARRAY(SELECT ROW(ch) ...): its rows' char(n) fields too.
      const rowShape = SUBLINK_OUTPUT_SHAPES.get(node.SubLink);
      return rowShape !== undefined ? v.map((e) => applyPadShape(rowShape, e)) : v;
    }
    const mappedVal = tuple[slotIdx] ?? null;
    // A char(n) group key or result is stored padded (for output) and read without padding,
    // and so are the elements of a char(n)[] one, and the char(n) fields of held rows.
    const slotType = ctx.layout.slots[slotIdx]?.typeName;
    const slotShape = ctx.layout.slots[slotIdx]?.padShape;
    if (typeof slotShape === "object") return applyPadShape(slotShape, mappedVal);
    if ((mappedVal instanceof SqlRowTuple || Array.isArray(mappedVal)) && "FuncCall" in node && node.FuncCall) {
      // A row (or array of rows) a window function picked is held with its char(n) fields
      // padded; comparisons read those fields without the padding.
      const row = windowValueRowExpr(node.FuncCall, ctx);
      if (row) return trimRowFields(row, mappedVal, ctx);
    }
    if (typeof mappedVal === "string" && isBpcharTypeName(slotType)) return trimBpcharText(mappedVal);
    if (Array.isArray(mappedVal) && slotType?.toLowerCase() === "bpchar[]") return trimBpcharValue(mappedVal);
    return mappedVal;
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
    const arg = node.TypeCast.arg;
    // A char(n)[] (or a row with char(n) fields) cast to text is printed as Postgres prints
    // it, its elements keeping their padding (`chs::text` is '{"a  "}') (#309).
    const printed = castPrintsPadding(node.TypeCast, ctx);
    let inner = printed ? evalPaddedText(arg, tuple, ctx) : evalSqlExpr(arg, tuple, ctx);
    if (printed && Array.isArray(inner) && arrayStringKind(arg, ctx) === "bpchar") {
      inner = pgArrayText(inner, "text");
    } else if (
      !printed &&
      Array.isArray(inner) &&
      castsToString(node.TypeCast) &&
      resolvedArrayStringKind(arg, ctx) === "name"
    ) {
      // A name[] built from char(n) values (ARRAY[ch, nm]) holds them without their padding.
      inner = pgArrayText(inner, "text");
    }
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
    const branch = caseBranch(node.CaseExpr, tuple, ctx);
    if (!branch) return null;
    return heldBpcharPick(node, evalSqlExpr(branch, tuple, ctx), ctx);
  }

  if ("CoalesceExpr" in node && node.CoalesceExpr) {
    for (const arg of node.CoalesceExpr.args ?? []) {
      const v = evalSqlExpr(arg, tuple, ctx);
      if (v !== null && v !== undefined) {
        return heldBpcharPick(node, v, ctx);
      }
    }
    return null;
  }

  if ("MinMaxExpr" in node && node.MinMaxExpr) {
    const isLeast = node.MinMaxExpr.op === "IS_LEAST";
    // In char(n) or char(n)[] every argument is compared without its padding.
    let best: unknown = null;
    for (const arg of node.MinMaxExpr.args ?? []) {
      const v = heldBpcharPick(node, evalSqlExpr(arg, tuple, ctx), ctx);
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
    const arr = (node.A_ArrayExpr.elements ?? []).map((e) => evalSqlExpr(e, tuple, ctx));
    // ARRAY[ch, vc] is a char(n)[]: its varchar elements compare without their padding too.
    return arrayStringKind(node, ctx) === "bpchar" ? trimBpcharValue(arr) : arr;
  }

  if ("A_Indirection" in node && node.A_Indirection) {
    return applyIndirection(evalSqlExpr(node.A_Indirection.arg, tuple, ctx), node.A_Indirection, tuple, ctx);
  }

  if ("FuncCall" in node && node.FuncCall) {
    return evalScalarFuncCall(node.FuncCall, tuple, ctx);
  }

  if ("NullIf" in node && node.NullIf) {
    const args = (node.NullIf as { args?: Node[] }).args ?? [];
    const a = evalSqlExpr(args[0], tuple, ctx);
    const b = evalSqlExpr(args[1], tuple, ctx);
    const [ac, bc] = bpcharOperands(args[0], args[1], a, b, ctx);
    // Converted to the type it compares in (a bpchar value is held without its padding).
    return sqlCompareTriBool("=", ac, bc) === true ? null : ac;
  }

  if ("SubLink" in node && node.SubLink) {
    throw new LiveSqlValidationError(
      "Internal planner error: unlowered SubLink reached scalar evaluator"
    );
  }

  return null;
}

/**
 * How an indirection reads an array: "element" for plain subscripts (`a[1]`), "slice" when any
 * subscript is a slice (`a[1:2]`, the result is an array), undefined for field selections.
 */
function subscriptKind(ind: A_Indirection): "element" | "slice" | undefined {
  const list = ind.indirection ?? [];
  if (list.length === 0) return undefined;
  let slice = false;
  for (const i of list) {
    if (!("A_Indices" in i) || !i.A_Indices) return undefined;
    if (i.A_Indices.is_slice) slice = true;
  }
  return slice ? "slice" : "element";
}

/** Subscripts (`a[1]`, `a[1:2]`) and field selections applied to an evaluated value. */
function applyIndirection(
  start: unknown,
  indirectionNode: A_Indirection,
  tuple: TupleValues,
  ctx: EvalContext
): unknown {
  {
    let cur = start;
    for (const ind of indirectionNode.indirection ?? []) {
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
}

// ----------------------------------------------------------------------------
// char(n) / bpchar (#309)
//
// Postgres pads a char(n) value with spaces, and ignores trailing spaces whenever it compares,
// hashes or converts such a value to text: 'a  '::char(3) = 'a', length is 1, ::text is 'a',
// || and upper() see 'a'. Only LIKE / regular expressions, octet_length() and functions that
// print any value (concat, format) see the padding. So a bpchar column is read without its
// trailing spaces, an untyped constant, a parameter or a varchar value compared with a bpchar
// value loses them too (Postgres converts it to bpchar), and the few padding-aware places read
// the stored text. A plain bpchar column in the output keeps the stored text.
// ----------------------------------------------------------------------------

/**
 * A value COALESCE, CASE, GREATEST or LEAST picks, as compared: in char(n) without its padding;
 * in char(n)[] an untyped array literal ('{"a  "}') is parsed first, then its elements trimmed.
 */
function heldBpcharPick(node: Node, v: unknown, ctx: EvalContext): unknown {
  if (stringKindOf(node, ctx) === "bpchar") return trimBpcharValue(v);
  if (arrayStringKind(node, ctx) !== "bpchar") return v;
  return trimBpcharValue(typeof v === "string" ? pgArrayParser(v) : v);
}

export function isBpcharTypeName(typeName: string | undefined): boolean {
  return typeName !== undefined && typeName.toLowerCase() === "bpchar";
}

/**
 * How Postgres types a string-like expression for operator resolution: `bpchar`, a value of
 * type `varchar` (converted to bpchar next to one), `unknown` (an untyped literal or
 * parameter, which takes the other side's type), or anything else.
 */
export type StringKind = "bpchar" | "varchar" | "unknown" | "other";

type ResolvedStringKind = StringKind | "name";

const stringKindCache = new WeakMap<
  object,
  { layout: RowLayout; slots: EvalContext["sublinkSlotMap"]; kind: ResolvedStringKind }
>();

function columnRefResolution(ref: ColumnRef, layout: RowLayout): ColumnResolution | null {
  const fields = ref.fields ?? [];
  const last = fields[fields.length - 1];
  if (!last || "A_Star" in last) return null;
  const colName = extractPgString(last);
  if (colName === null) return null;
  const qualifier =
    fields.length >= 2 ? (extractPgString(fields[fields.length - 2]) ?? undefined) : undefined;
  return layout.resolve(qualifier, colName);
}

function typeNameLast(tn: TypeName | undefined): string | undefined {
  if (!tn?.names || (tn.arrayBounds && tn.arrayBounds.length > 0)) return undefined;
  return extractQualifiedNameLast(tn.names)?.toLowerCase();
}

/** Whether `node` is of type bpchar, varchar, an untyped literal or parameter, or other. */
export function stringKindOf(node: Node | undefined, ctx: EvalContext): StringKind {
  const kind = resolvedStringKind(node, ctx);
  return kind === "name" ? "other" : kind;
}

export function resolvedStringKind(node: Node | undefined, ctx: EvalContext): ResolvedStringKind {
  if (!node) return "other";
  const cached = stringKindCache.get(node);
  // Aggregate, window and subquery results resolve through sublinkSlotMap, so it is part of
  // the key as well as the layout.
  if (cached && cached.layout === ctx.layout && cached.slots === ctx.sublinkSlotMap) return cached.kind;
  const kind = computeStringKind(node, ctx);
  stringKindCache.set(node, { layout: ctx.layout, slots: ctx.sublinkSlotMap, kind });
  return kind;
}

function kindOfTypeName(t: string | undefined): ResolvedStringKind {
  const n = t?.toLowerCase();
  return n === "bpchar" || n === "varchar" || n === "name" ? n : "other";
}

// bpchar and varchar convert implicitly to name, but name cannot convert back to bpchar.
function commonStringKind(nodes: readonly (Node | undefined)[], ctx: EvalContext): ResolvedStringKind {
  let first: ResolvedStringKind | undefined;
  for (const node of nodes) {
    if (!node) continue;
    const kind = resolvedStringKind(node, ctx);
    if (kind === "unknown") continue;
    if (kind === "name") return kind;
    first ??= kind;
    if (first === "other") break;
  }
  return first ?? "other";
}

function computeStringKind(node: Node, ctx: EvalContext): ResolvedStringKind {
  // A scalar subquery has the type of its output column.
  if ("SubLink" in node && node.SubLink?.subLinkType === "EXPR_SUBLINK") {
    return SUBLINK_OUTPUT_KINDS.get(node.SubLink)?.[0] ?? "other";
  }
  // A grouped expression read after GROUP BY keeps the type of its slot.
  const mapped = ctx.sublinkSlotMap?.get(node);
  if (mapped !== undefined) return kindOfTypeName(ctx.layout.slots[mapped]?.typeName);
  if (ctx.precomputedNodeValues?.has(node)) return "other";
  if ("A_Const" in node && node.A_Const) {
    return node.A_Const.isnull || node.A_Const.sval !== undefined ? "unknown" : "other";
  }
  if ("ParamRef" in node && node.ParamRef) return "unknown";
  if ("ColumnRef" in node && node.ColumnRef) {
    const res = columnRefResolution(node.ColumnRef, ctx.layout);
    if (!res || (res.kind !== "local" && res.kind !== "outer")) return "other";
    return kindOfTypeName(res.typeName);
  }
  if ("TypeCast" in node && node.TypeCast) return kindOfTypeName(typeNameLast(node.TypeCast.typeName));
  // CASE considers its ELSE first when selecting a common type.
  const branches: Array<Node | undefined> | undefined =
    "CoalesceExpr" in node && node.CoalesceExpr
      ? node.CoalesceExpr.args
      : "MinMaxExpr" in node && node.MinMaxExpr
        ? node.MinMaxExpr.args
        : "CaseExpr" in node && node.CaseExpr
          ? [
              node.CaseExpr.defresult,
              ...(node.CaseExpr.args ?? []).map((w) =>
                "CaseWhen" in w && w.CaseWhen ? w.CaseWhen.result : undefined
              ),
            ]
          : undefined;
  if (branches) return commonStringKind(branches, ctx);
  // NULLIF returns the first argument of its implied `=`, converted to the type that compares
  // in: NULLIF(ch, 'z'::text) is text, NULLIF(vc, ch) bpchar.
  if ("A_Expr" in node && node.A_Expr?.kind === "AEXPR_NULLIF") {
    return comparesAsBpchar(node.A_Expr.lexpr, node.A_Expr.rexpr, ctx) ? "bpchar" : "other";
  }
  // chs[1] is an element of a char(n)[]: a bpchar value.
  if ("A_Indirection" in node && node.A_Indirection && subscriptKind(node.A_Indirection) === "element") {
    const k = arrayStringKind(node.A_Indirection.arg, ctx);
    return k === "unknown" ? "other" : k;
  }
  return "other";
}

/**
 * Whether Postgres compares the two operands as bpchar: one is bpchar and the other is
 * bpchar, varchar or untyped. Next to text (the preferred string type) bpchar is converted to
 * text instead, and only the bpchar side loses its trailing spaces.
 */
function comparesAsBpchar(a: Node | undefined, b: Node | undefined, ctx: EvalContext): boolean {
  const ka = stringKindOf(a, ctx);
  const kb = stringKindOf(b, ctx);
  if (ka === "bpchar") return kb !== "other";
  if (kb === "bpchar") return ka !== "other";
  return false;
}

/** An untyped array literal read as the array it spells. */
function asParsedArray(v: unknown): unknown {
  return typeof v === "string" ? pgArrayParser(v) : v;
}

/** The operands' values, without trailing spaces when Postgres compares them as bpchar. */
function bpcharOperands(
  a: Node | undefined,
  b: Node | undefined,
  av: unknown,
  bv: unknown,
  ctx: EvalContext
): [unknown, unknown] {
  if (
    a &&
    b &&
    "RowExpr" in a &&
    a.RowExpr &&
    "RowExpr" in b &&
    b.RowExpr &&
    av instanceof SqlRowTuple &&
    bv instanceof SqlRowTuple
  ) {
    // Row comparisons resolve each field pair on its own.
    const la = a.RowExpr.args ?? [];
    const lb = b.RowExpr.args ?? [];
    const ae = av.elements;
    const be = bv.elements;
    let ao: unknown[] | undefined;
    let bo: unknown[] | undefined;
    for (let i = 0; i < Math.min(la.length, lb.length, ae.length, be.length); i++) {
      if (!comparesAsBpchar(la[i], lb[i], ctx)) continue;
      ao ??= [...ae];
      bo ??= [...be];
      ao[i] = trimBpcharValue(ae[i]);
      bo[i] = trimBpcharValue(be[i]);
    }
    return ao && bo ? [new SqlRowTuple(ao), new SqlRowTuple(bo)] : [av, bv];
  }
  if (comparesAsBpchar(a, b, ctx)) return [trimBpcharValue(av), trimBpcharValue(bv)];
  // char(n)[] next to an untyped or char(n)[] / varchar[] array compares as bpchar[].
  const ak = arrayStringKind(a, ctx);
  const bk = arrayStringKind(b, ctx);
  if ((ak === "bpchar" && bk !== "other") || (bk === "bpchar" && ak !== "other")) {
    return [trimBpcharValue(asParsedArray(av)), trimBpcharValue(asParsedArray(bv))];
  }
  return [av, bv];
}

/** The result expression a CASE picks for this row (its ELSE, or undefined for none). */
function caseBranch(c: CaseExpr, tuple: TupleValues, ctx: EvalContext): Node | undefined {
  // Postgres resolves an untyped CASE operand to text before comparing WHEN values.
  const switchVal = c.arg ? evalSqlExpr(c.arg, tuple, ctx) : undefined;
  const asText = c.arg && stringKindOf(c.arg, ctx) === "unknown";
  for (const wNode of c.args ?? []) {
    if (!("CaseWhen" in wNode) || !wNode.CaseWhen) continue;
    const cw = wNode.CaseWhen;
    if (c.arg) {
      const candidate = evalSqlExpr(cw.expr, tuple, ctx);
      const [sv, cv] = asText ? [switchVal, candidate] : bpcharOperands(c.arg, cw.expr, switchVal, candidate, ctx);
      if (sqlCompareTriBool("=", sv, cv) === true) return cw.result;
    } else if (evalSqlPredicate(cw.expr, tuple, ctx)) {
      return cw.result;
    }
  }
  return c.defresult;
}

/** How a grouped IN item is compared: as bpchar, as bpchar[] (elements), or as written. */
type InGroupTrim = "bpchar" | "bpchar[]" | false;

const inTrimsCache = new WeakMap<object, { layout: RowLayout; trims: Array<InGroupTrim | undefined> }>();

/**
 * Per IN item compared in a group, whether it is compared with the tested value as bpchar;
 * undefined for an item compared on its own (see `bpcharOperands`). Postgres compares the
 * items without columns as one `= ANY(array)` in their common type when there are two or
 * more; every string type converts implicitly to the others, so the first typed one of the
 * tested value and those items wins (`ch IN ('a', 'b'::text)` compares as bpchar). Other
 * items get their own `=`.
 */
function inItemsCompareAsBpchar(
  inNode: object,
  lexpr: Node | undefined,
  items: readonly Node[],
  ctx: EvalContext
): Array<InGroupTrim | undefined> {
  const cached = inTrimsCache.get(inNode);
  if (cached && cached.layout === ctx.layout) return cached.trims;
  // Rows are never grouped: each row item is its own row comparison.
  const isRow = (n: Node | undefined) => n !== undefined && "RowExpr" in n;
  const constant = items.map((item) => !isRow(lexpr) && !isRow(item) && !refsCurrentLevel(item));
  const grouped = constant.filter(Boolean).length > 1;
  let groupTrim: InGroupTrim = false;
  if (grouped) {
    // The first typed one: a char(n) value, or an array whose elements are char(n).
    const group = [lexpr, ...items.filter((_item, idx) => constant[idx])];
    for (const n of group) {
      const scalar = stringKindOf(n, ctx);
      if (scalar === "unknown") continue;
      if (scalar === "bpchar" && commonStringKind(group, ctx) === "bpchar") groupTrim = "bpchar";
      else if (scalar === "other" && arrayStringKind(n, ctx) === "bpchar") groupTrim = "bpchar[]";
      break;
    }
  }
  const trims = items.map((_item, idx) => (grouped && constant[idx] ? groupTrim : undefined));
  // A subquery's correlation is known once it is compiled; don't keep a guess made before.
  if (!hasUnrecordedSubLink(items)) inTrimsCache.set(inNode, { layout: ctx.layout, trims });
  return trims;
}

/**
 * Whether an expression reads a column of the current query level, as Postgres'
 * `contain_vars_of_level(expr, 0)`: a subquery's own columns do not count, its references to
 * this query do (recorded when the subquery is compiled; an unrecorded one counts any column).
 */
function refsCurrentLevel(node: unknown): boolean {
  if (Array.isArray(node)) return node.some(refsCurrentLevel);
  if (!node || typeof node !== "object") return false;
  const obj = node as Record<string, unknown>;
  if ("ColumnRef" in obj) return true;
  const sl = obj.SubLink as SubLink | undefined;
  if ("SubLink" in obj && sl) {
    if (refsCurrentLevel(sl.testexpr)) return true;
    const correlated = SUBLINK_CORRELATED.get(sl);
    return correlated ?? JSON.stringify(sl.subselect ?? null).includes('"ColumnRef"');
  }
  return Object.values(obj).some(refsCurrentLevel);
}

function hasUnrecordedSubLink(node: unknown): boolean {
  if (Array.isArray(node)) return node.some(hasUnrecordedSubLink);
  if (!node || typeof node !== "object") return false;
  const obj = node as Record<string, unknown>;
  const sl = obj.SubLink as SubLink | undefined;
  if ("SubLink" in obj && sl && !SUBLINK_CORRELATED.has(sl)) return true;
  return Object.values(obj).some(hasUnrecordedSubLink);
}

/** Operators that see a bpchar value's padding: LIKE and regular expressions. */
const PATTERN_OPS = new Set(["~~", "!~~", "~~*", "!~~*", "~", "!~", "~*", "!~*"]);

/** Functions that print a bpchar argument with its padding (they take `any`). */
const PADDED_ARG_FNS = new Set([
  "concat",
  "concat_ws",
  "format",
  "octet_length",
  "to_json",
  "to_jsonb",
  "json_build_object",
  "jsonb_build_object",
  "json_build_array",
  "jsonb_build_array",
]);

/**
 * The text of a bpchar expression with its padding, for the operators and functions that see
 * it: the stored text of a column, a value cast to char(n) padded to n. Other expressions
 * give their value.
 */
function evalPaddedText(node: Node | undefined, tuple: TupleValues, ctx: EvalContext): unknown {
  const mapped = node ? ctx.sublinkSlotMap?.get(node) : undefined;
  if (node && mapped !== undefined) {
    if (typeof ctx.layout.slots[mapped]?.padShape === "object") return tuple[mapped] ?? null;
    if ("SubLink" in node && node.SubLink?.subLinkType === "ARRAY_SUBLINK") {
      return evalSubLinkResult(node.SubLink, tuple[mapped] as SublinkRuntimeValue | null | undefined, tuple, ctx);
    }
    if ("SubLink" in node && node.SubLink?.subLinkType === "EXPR_SUBLINK") {
      const sv = tuple[mapped] as SublinkRuntimeValue | null | undefined;
      const v = evalSqlExpr(node, tuple, ctx);
      return v !== null && v !== undefined && sv?.kind === "scalar" && sv.padded !== undefined ? sv.padded : v;
    }
    const slotType = ctx.layout.slots[mapped]?.typeName;
    if (isBpcharTypeName(slotType) || slotType?.toLowerCase() === "bpchar[]") return tuple[mapped] ?? null;
    // A row (or array of rows) a window function picked is held with its char(n) fields padded.
    if (tuple[mapped] instanceof SqlRowTuple) return tuple[mapped];
    if (Array.isArray(tuple[mapped]) && "FuncCall" in node && node.FuncCall && windowValueRowExpr(node.FuncCall, ctx)) {
      return tuple[mapped];
    }
    return evalSqlExpr(node, tuple, ctx);
  }
  if (node && "RowExpr" in node && node.RowExpr) {
    // ROW(ch) keeps the padding of its char(n) fields: ("a  ").
    return new SqlRowTuple((node.RowExpr.args ?? []).map((a) => evalOutputExpr(a, tuple, ctx)));
  }
  if (node && "ColumnRef" in node && node.ColumnRef && stringKindOf(node, ctx) === "bpchar") {
    const res = columnRefResolution(node.ColumnRef, ctx.layout);
    if (res && (res.kind === "local" || res.kind === "outer")) {
      return readResolvedColumn(res, tuple, ctx, true);
    }
  }
  if (node && "ColumnRef" in node && node.ColumnRef && arrayStringKind(node, ctx) === "bpchar") {
    // A char(n)[] column as stored, with padded elements (to_json(chs), chs[1]).
    const res = columnRefResolution(node.ColumnRef, ctx.layout);
    if (res && (res.kind === "local" || res.kind === "outer")) return readResolvedColumn(res, tuple, ctx, true);
  }
  if (
    node &&
    "A_Indirection" in node &&
    node.A_Indirection &&
    subscriptKind(node.A_Indirection) !== undefined &&
    (arrayStringKind(node.A_Indirection.arg, ctx) === "bpchar" ||
      typeof padShapeOf(node.A_Indirection.arg, ctx) === "object")
  ) {
    // chs[1] and chs[1:2] keep the padding of the elements they select, and so do the rows
    // of (array_agg(ROW(ch)))[1].
    return applyIndirection(evalPaddedText(node.A_Indirection.arg, tuple, ctx), node.A_Indirection, tuple, ctx);
  }
  if (node && "A_ArrayExpr" in node && node.A_ArrayExpr) {
    // ARRAY[ROW(ch)] keeps the padding of its rows' char(n) fields.
    if (arrayHoldsRowExprs(node, ctx)) {
      return (node.A_ArrayExpr.elements ?? []).map((e) => evalOutputExpr(e, tuple, ctx));
    }
    // ARRAY[ch] is a bpchar[] and keeps the padding of its elements; in a text[] or varchar[]
    // they are converted and lose it.
    if (arrayStringKind(node, ctx) !== "bpchar") return evalSqlExpr(node, tuple, ctx);
    return (node.A_ArrayExpr.elements ?? []).map((e) => evalPaddedText(e, tuple, ctx));
  }
  if (
    node &&
    "A_Expr" in node &&
    node.A_Expr?.kind === "AEXPR_OP" &&
    extractQualifiedNameLast(node.A_Expr.name ?? []) === "||" &&
    arrayStringKind(node, ctx) === "bpchar"
  ) {
    // chs || chs keeps the padding of the elements of both sides.
    const l = evalPaddedText(node.A_Expr.lexpr, tuple, ctx);
    const r = evalPaddedText(node.A_Expr.rexpr, tuple, ctx);
    if (l === null || l === undefined || r === null || r === undefined) return evalSqlExpr(node, tuple, ctx);
    return evalBinaryOperator("||", l, r);
  }
  if (node && holdsPaddedRow(node, ctx)) {
    if ("MinMaxExpr" in node && node.MinMaxExpr) {
      // The row GREATEST / LEAST picks (compared without the padding), as it is.
      const isLeast = node.MinMaxExpr.op === "IS_LEAST";
      const args = node.MinMaxExpr.args ?? [];
      let best: unknown = null;
      let bestArg: Node | undefined;
      for (const arg of args) {
        const v = evalSqlExpr(arg, tuple, ctx);
        if (v === null || v === undefined) continue;
        const cmp = best === null ? 0 : sqlCompareNonNull(v, best);
        if (best === null || (isLeast && cmp < 0) || (!isLeast && cmp > 0)) {
          best = v;
          bestArg = arg;
        }
      }
      return bestArg ? evalOutputExpr(bestArg, tuple, ctx) : null;
    }
    if ("A_Expr" in node && node.A_Expr?.kind === "AEXPR_NULLIF") {
      // The first argument when the rows differ (compared without the padding), as it is.
      const v = evalSqlExpr(node, tuple, ctx);
      return v === null || v === undefined ? v : evalOutputExpr(node.A_Expr.lexpr, tuple, ctx);
    }
    if (isArrayConcat(node)) {
      const l = evalOutputExpr(node.A_Expr.lexpr, tuple, ctx);
      const r = evalOutputExpr(node.A_Expr.rexpr, tuple, ctx);
      if (l === null || l === undefined || r === null || r === undefined) return evalSqlExpr(node, tuple, ctx);
      return evalBinaryOperator("||", l, r);
    }
    if ("CoalesceExpr" in node && node.CoalesceExpr) {
      for (const arg of node.CoalesceExpr.args ?? []) {
        const v = evalSqlExpr(arg, tuple, ctx);
        if (v !== null && v !== undefined) return evalOutputExpr(arg, tuple, ctx);
      }
      return null;
    }
    if ("CaseExpr" in node && node.CaseExpr) {
      const branch = caseBranch(node.CaseExpr, tuple, ctx);
      return branch ? evalOutputExpr(branch, tuple, ctx) : null;
    }
    if ("ColumnRef" in node && node.ColumnRef) {
      const res = columnRefResolution(node.ColumnRef, ctx.layout);
      if (res && (res.kind === "local" || res.kind === "outer")) return readResolvedColumn(res, tuple, ctx, true);
    }
  }
  const scalar = node !== undefined && stringKindOf(node, ctx) === "bpchar";
  if (!node || (!scalar && arrayStringKind(node, ctx) !== "bpchar")) return evalSqlExpr(node, tuple, ctx);
  if (scalar && "TypeCast" in node && node.TypeCast) {
    // A cast to char(n) is cut and padded to n; to bpchar it keeps the text as it is.
    const inner = evalPaddedText(node.TypeCast.arg, tuple, ctx);
    if (inner === null || inner === undefined) return null;
    const text = typeof inner === "string" ? inner : evalSqlExpr(node, tuple, ctx);
    const n = bpcharTypmod(node.TypeCast.typeName);
    if (typeof text !== "string") return text;
    return padBpcharText(text, n);
  }
  if (!scalar && "TypeCast" in node && node.TypeCast && (node.TypeCast.typeName?.arrayBounds?.length ?? 0) > 0) {
    // A cast to char(n)[] cuts and pads each element to n; to bpchar[] it keeps them as they are.
    const held = evalSqlExpr(node, tuple, ctx);
    if (held === null || held === undefined) return held;
    const n = bpcharTypmod(node.TypeCast.typeName);
    let inner = evalPaddedText(node.TypeCast.arg, tuple, ctx);
    if (typeof inner === "string") inner = pgArrayParser(inner);
    if (!Array.isArray(inner)) return held;
    const each = (item: unknown): unknown => {
      if (Array.isArray(item)) return item.map(each);
      if (item === null || item === undefined) return null;
      const text = typeof item === "string" ? item : castScalarType(item, "bpchar");
      return typeof text === "string" ? padBpcharText(text, n) : text;
    };
    return inner.map(each);
  }
  // COALESCE, CASE and NULLIF in bpchar give the padded text of the expression they return.
  if ("CoalesceExpr" in node && node.CoalesceExpr) {
    for (const arg of node.CoalesceExpr.args ?? []) {
      const v = evalSqlExpr(arg, tuple, ctx);
      if (v !== null && v !== undefined) return evalPaddedText(arg, tuple, ctx);
    }
    return null;
  }
  if ("CaseExpr" in node && node.CaseExpr) {
    const branch = caseBranch(node.CaseExpr, tuple, ctx);
    return branch ? evalPaddedText(branch, tuple, ctx) : null;
  }
  if ("A_Expr" in node && node.A_Expr?.kind === "AEXPR_NULLIF") {
    const v = evalSqlExpr(node, tuple, ctx);
    return v === null || v === undefined ? v : evalPaddedText(node.A_Expr.lexpr, tuple, ctx);
  }
  if ("MinMaxExpr" in node && node.MinMaxExpr) {
    // GREATEST / LEAST return the padded text of the argument they pick.
    const v = evalSqlExpr(node, tuple, ctx);
    if (v === null || v === undefined) return v;
    const parseArrays = arrayStringKind(node, ctx) === "bpchar";
    for (const arg of node.MinMaxExpr.args ?? []) {
      // An untyped array literal picked as char(n)[] is parsed before it is trimmed and matched.
      const held = evalSqlExpr(arg, tuple, ctx);
      const a = parseArrays && typeof held === "string" ? pgArrayParser(held) : held;
      if (sqlCompareTriBool("=", trimBpcharValue(a), v) === true) {
        return evalPaddedText(arg, tuple, ctx);
      }
    }
    return v;
  }
  return evalSqlExpr(node, tuple, ctx);
}

/** The length of char(n), or undefined for bpchar without a length. */
function bpcharTypmod(tn: TypeName | undefined): number | undefined {
  const mod = tn?.typmods?.[0];
  if (!mod || !("A_Const" in mod) || !mod.A_Const) return undefined;
  const v = decodeAConst(mod.A_Const);
  return typeof v === "number" && Number.isInteger(v) && v > 0 ? v : undefined;
}

/**
 * The value of an output column: a plain bpchar column is sent as Postgres prints it, with
 * its padding (the engine reads it without, see above).
 */
/** ARRAY[...] (or nested ARRAY[ARRAY[...]]) with a ROW(...) among its elements. */
/**
 * ARRAY[...] whose elements are rows holding padded char(n) fields: ROW(ch), CASE or COALESCE
 * picking one, a derived table's row column, or nested arrays of those.
 */
function arrayHoldsRowExprs(node: Node, ctx: EvalContext): boolean {
  if (!("A_ArrayExpr" in node) || !node.A_ArrayExpr) return false;
  return (node.A_ArrayExpr.elements ?? []).some(
    (e) => typeof padShapeOf(e, ctx) === "object" || arrayHoldsRowExprs(e, ctx)
  );
}

export function evalOutputExpr(node: Node | undefined, tuple: TupleValues, ctx: EvalContext): unknown {
  if (node && stringKindOf(node, ctx) === "bpchar") {
    return evalPaddedText(node, tuple, ctx);
  }
  // char(n)[] values (a column, ARRAY[...], a slice) are sent with padded elements.
  if (node && arrayStringKind(node, ctx) === "bpchar") return evalPaddedText(node, tuple, ctx);
  if (node && "RowExpr" in node && node.RowExpr) return evalPaddedText(node, tuple, ctx);
  if (node && arrayHoldsRowExprs(node, ctx)) return evalPaddedText(node, tuple, ctx);
  // A derived table's row column, and CASE / COALESCE picking a row, keep its fields' padding.
  if (node && holdsPaddedRow(node, ctx)) return evalPaddedText(node, tuple, ctx);
  // A row picked by a window value function, or returned by a scalar subquery, keeps the
  // padding of its char(n) fields.
  if (node && "FuncCall" in node && node.FuncCall && windowValueRowExpr(node.FuncCall, ctx)) {
    return evalPaddedText(node, tuple, ctx);
  }
  if (node && "SubLink" in node && node.SubLink?.subLinkType === "EXPR_SUBLINK") {
    return evalPaddedText(node, tuple, ctx);
  }
  return evalSqlExpr(node, tuple, ctx);
}

function readResolvedColumn(
  res: ColumnResolution,
  tuple: TupleValues,
  ctx: EvalContext,
  keepPadding = false
): unknown {
  const v = readResolvedColumnValue(res, tuple, ctx);
  if (keepPadding || v === null || v === undefined) return v;
  const t = res.kind === "local" || res.kind === "outer" ? res.typeName : undefined;
  if (typeof v === "string" && isBpcharTypeName(t)) return trimBpcharText(v);
  // The elements of a char(n)[] are held without their padding too.
  if (Array.isArray(v) && t?.toLowerCase() === "bpchar[]") return trimBpcharValue(v);
  // A row (or array of rows) is held with its char(n) fields padded.
  const shape = res.kind === "local" || res.kind === "outer" ? res.padShape : undefined;
  if (typeof shape === "object") return applyPadShape(shape, v);
  return v;
}

/**
 * Whether a cast prints its array or row argument as text, so that the elements (or fields)
 * of char(n) type keep their padding: a scalar text/varchar/name/char(n) target of a char(n)[]
 * or of a row with char(n) fields (`chs::bpchar` is '{"a  "}').
 */
function castPrintsPadding(tc: TypeCast, ctx: EvalContext): boolean {
  if (!tc.arg || !castsToString(tc)) return false;
  return arrayStringKind(tc.arg, ctx) === "bpchar" || typeof padShapeOf(tc.arg, ctx) === "object";
}

/** Whether `tc` casts to a scalar string type (text, varchar, name or bpchar). */
function castsToString(tc: TypeCast): boolean {
  const tn = tc.typeName;
  if ((tn?.arrayBounds?.length ?? 0) > 0) return false;
  const target = extractQualifiedNameLast(tn?.names ?? [])?.toLowerCase();
  return target === "text" || target === "varchar" || target === "name" || target === "bpchar";
}

/** `v` without the char(n) padding `shape` says it holds. */
export function applyPadShape(shape: PadShape | undefined, v: unknown): unknown {
  if (shape === undefined || v === null || v === undefined) return v;
  if (shape === "bpchar") return trimBpcharValue(v);
  if ("row" in shape) {
    return v instanceof SqlRowTuple ? new SqlRowTuple(v.elements.map((e, i) => applyPadShape(shape.row[i], e))) : v;
  }
  if ("each" in shape) return Array.isArray(v) ? v.map((e) => applyPadShape(shape.each, e)) : v;
  return Array.isArray(v) ? v.map((e, i) => applyPadShape(shape.items[i], e)) : v;
}

/**
 * Where the value of `node` holds char(n) padding when evaluated for output: char(n) values,
 * ROW(...) and ARRAY[ROW(...)] with char(n) fields, the row columns of derived tables, and the
 * CASE / COALESCE branches that return them.
 */
export function padShapeOf(node: Node | undefined, ctx: EvalContext): PadShape | undefined {
  if (!node) return undefined;
  const mapped = ctx.sublinkSlotMap?.get(node);
  if (mapped !== undefined) {
    // An aggregate result slot holding rows with padded char(n) fields (array_agg(ROW(ch))).
    const slotShape = ctx.layout.slots[mapped]?.padShape;
    if (typeof slotShape === "object") return slotShape;
  }
  if ("RowExpr" in node && node.RowExpr) {
    const row = (node.RowExpr.args ?? []).map((a) => padShapeOf(a, ctx));
    return row.some(Boolean) ? { row } : undefined;
  }
  if ("A_ArrayExpr" in node && node.A_ArrayExpr && arrayHoldsRowExprs(node, ctx)) {
    const items = (node.A_ArrayExpr.elements ?? []).map((e) => padShapeOf(e, ctx));
    return items.some(Boolean) ? { items } : undefined;
  }
  if ("ColumnRef" in node && node.ColumnRef) {
    const res = columnRefResolution(node.ColumnRef, ctx.layout);
    if (res && (res.kind === "local" || res.kind === "outer") && typeof res.padShape === "object") return res.padShape;
  }
  if ("CaseExpr" in node && node.CaseExpr) {
    const branches = [node.CaseExpr.defresult, ...(node.CaseExpr.args ?? []).map((w) => ("CaseWhen" in w ? w.CaseWhen?.result : undefined))];
    const shape = agreedBranchShape(branches, ctx);
    if (shape !== undefined) return shape;
  }
  if ("CoalesceExpr" in node && node.CoalesceExpr) {
    const shape = agreedBranchShape(node.CoalesceExpr.args ?? [], ctx);
    if (shape !== undefined) return shape;
  }
  if ("A_Indirection" in node && node.A_Indirection) {
    // (array_agg(ROW(ch)))[1] is one of the rows, [1:2] an array of them.
    const kind = subscriptKind(node.A_Indirection);
    const shape = kind ? padShapeOf(node.A_Indirection.arg, ctx) : undefined;
    // subscriptKind checked that every entry is an A_Indices.
    const indices = (node.A_Indirection.indirection ?? []).map((i) => (i as { A_Indices: A_Indices }).A_Indices);
    // (ARRAY[ROW(ch)])[1] is the first constructor item, [1:2] the array of the first two, and
    // (ARRAY[ARRAY[ROW(ch)]])[1][1] the item of the item.
    const picked = kind === "slice" ? sliceShape(shape, indices) : elementShape(shape, indices);
    if (typeof picked === "object") return picked;
  }
  if ("A_Expr" in node && node.A_Expr?.kind === "AEXPR_NULLIF") {
    // NULLIF(ROW(ch), ...) returns its first argument, row padding included.
    const shape = padShapeOf(node.A_Expr.lexpr, ctx);
    if (typeof shape === "object") return shape;
  }
  if ("MinMaxExpr" in node && node.MinMaxExpr) {
    // GREATEST / LEAST of rows return the winning row with its fields' padding, when every
    // non-NULL argument agrees on it: greatest(ROW(1, ch), ROW(2, t)) can return the text row.
    const shape = agreedBranchShape(node.MinMaxExpr.args ?? [], ctx);
    if (typeof shape === "object") return shape;
  }
  if (isArrayConcat(node)) {
    // ARRAY[ROW(ch)] || ARRAY[ROW(ch)] (or || ROW(ch)) keeps the padding of its rows' fields.
    const lexpr = node.A_Expr.lexpr;
    const rexpr = node.A_Expr.rexpr;
    const l = padShapeOf(lexpr, ctx);
    const r = padShapeOf(rexpr, ctx);
    if (typeof l === "object" || typeof r === "object") {
      const isItems = (x: PadShape | undefined): x is { items: (PadShape | undefined)[] } =>
        typeof x === "object" && "items" in x;
      const isRowExpr = (n: Node | undefined): boolean => !!n && "RowExpr" in n && !!n.RowExpr;
      // Constructors keep their items' shapes by position, and so does a ROW(...) appended or
      // prepended to one: ARRAY[ROW(ch)] || ROW(t) holds a ROW(t) element with no padding.
      if (isItems(l) && isItems(r)) return { items: [...l.items, ...r.items] };
      if (isItems(l) && isRowExpr(rexpr)) return { items: [...l.items, typeof r === "object" ? r : undefined] };
      if (isRowExpr(lexpr) && isItems(r)) return { items: [typeof l === "object" ? l : undefined, ...r.items] };
      // Otherwise one element shape for all elements, only when both sides agree on it.
      const asElement = (x: PadShape | undefined): PadShape | undefined =>
        typeof x === "object" && "row" in x ? x : elementPadShape(x);
      const sides = [lexpr, rexpr].filter((n): n is Node => !!n && !isNullConstant(n));
      const shapes = sides.map((n) => asElement(padShapeOf(n, ctx)));
      const key = JSON.stringify(shapes[0] ?? null);
      if (shapes[0] !== undefined && shapes.every((x) => JSON.stringify(x ?? null) === key)) {
        return { each: shapes[0] };
      }
    }
  }
  if ("SubLink" in node && node.SubLink?.subLinkType === "ARRAY_SUBLINK") {
    // ARRAY(SELECT ROW(ch) ...) holds its rows with their fields' padding.
    const shape = SUBLINK_OUTPUT_SHAPES.get(node.SubLink);
    if (shape !== undefined) return { each: shape };
  }
  if ("SubLink" in node && node.SubLink?.subLinkType === "EXPR_SUBLINK") {
    // (SELECT ROW(ch) ...) returns its row with its fields' padding.
    const shape = SUBLINK_OUTPUT_SHAPES.get(node.SubLink);
    if (typeof shape === "object") return shape;
  }
  if ("FuncCall" in node && node.FuncCall?.over) {
    // A row (or array of rows) a window value function picks keeps its fields' padding.
    const picked = windowValueRowExpr(node.FuncCall, ctx);
    if (picked) return padShapeOf(picked, ctx);
  }
  if (stringKindOf(node, ctx) === "bpchar" || arrayStringKind(node, ctx) === "bpchar") return "bpchar";
  return undefined;
}

/**
 * The row padding shape of CASE / COALESCE branches when every branch that can return a row
 * has the same one. Branches returning rows of other field types (ROW(t) next to ROW(ch)) give
 * none: the result is then held as evaluated, each branch's char(n) fields without padding.
 */
export function agreedBranchShape(branches: readonly (Node | undefined)[], ctx: EvalContext): PadShape | undefined {
  let agreed: PadShape | undefined;
  let key: string | undefined;
  for (const b of branches) {
    if (!b || isNullConstant(b)) continue;
    const shape = padShapeOf(b, ctx);
    const k = JSON.stringify(typeof shape === "object" ? shape : null);
    if (key === undefined) {
      key = k;
      agreed = typeof shape === "object" ? shape : undefined;
    } else if (k !== key) {
      return undefined;
    }
  }
  return agreed;
}

/** NULL, or NULL cast to a type. */
function isNullConstant(node: Node): boolean {
  if ("A_Const" in node && node.A_Const) return node.A_Const.isnull === true;
  if ("TypeCast" in node && node.TypeCast?.arg) return isNullConstant(node.TypeCast.arg);
  return false;
}

/** An integer constant subscript (`[2]`), else undefined. */
function constantSubscript(n: Node | undefined): number | undefined {
  if (!n || !("A_Const" in n) || !n.A_Const) return undefined;
  const v = decodeAConst(n.A_Const);
  return typeof v === "number" && Number.isInteger(v) ? v : undefined;
}

/**
 * The padding shape of a subscript of an ARRAY[...] constructor whose items have `items` shapes:
 * the item (or items) named by constant subscripts, else the shape all items share, if any.
 */
function constructorSubscriptShape(
  items: readonly (PadShape | undefined)[],
  ind: A_Indices
): PadShape | undefined {
  // A subscript known only at run time can pick any item: a shape only when all items share it
  // (ARRAY[ROW(ch), ROW(t)][i] has none, so the item picked is held as evaluated).
  const firstKey = JSON.stringify(items[0] ?? null);
  const any = items.every((i) => JSON.stringify(i ?? null) === firstKey) ? items[0] : undefined;
  if (ind.is_slice) {
    const lo = ind.lidx ? constantSubscript(ind.lidx) : 1;
    const hi = ind.uidx ? constantSubscript(ind.uidx) : items.length;
    if (lo !== undefined && hi !== undefined) {
      const picked = items.slice(Math.max(0, lo - 1), Math.max(0, hi));
      return picked.some(Boolean) ? { items: picked } : undefined;
    }
    return any === undefined ? undefined : { each: any };
  }
  const idx = constantSubscript(ind.uidx);
  if (idx !== undefined) return items[idx - 1];
  return any;
}

/** The padding shape of the element `[i][j]...` of an array of padding shape `shape`. */
function elementShape(shape: PadShape | undefined, indices: readonly A_Indices[]): PadShape | undefined {
  let s = shape;
  for (const ind of indices) {
    if (typeof s !== "object") return undefined;
    if ("each" in s) s = s.each;
    else if ("items" in s) s = constructorSubscriptShape(s.items, ind);
    else return undefined;
  }
  return s;
}

/**
 * The padding shape of the slice `[a:b][c:d]...` of an array of padding shape `shape`. With
 * any slice subscript, Postgres reads `[n]` as `[1:n]`, and the result has every dimension.
 */
function sliceShape(shape: PadShape | undefined, indices: readonly A_Indices[]): PadShape | undefined {
  if (indices.length === 0 || typeof shape !== "object") return shape;
  // The elements of an array of rows are rows: their padding shape does not change.
  if ("each" in shape) return shape;
  if (!("items" in shape)) return undefined;
  const [first, ...rest] = indices as [A_Indices, ...A_Indices[]];
  const ind: A_Indices = first.is_slice ? first : { ...first, is_slice: true, lidx: undefined };
  const outer = constructorSubscriptShape(shape.items, ind);
  if (rest.length === 0 || typeof outer !== "object") return outer;
  if ("items" in outer) {
    const items = outer.items.map((item) => sliceShape(item, rest));
    return items.some(Boolean) ? { items } : undefined;
  }
  if ("each" in outer) {
    const each = sliceShape(outer.each, rest);
    return each === undefined ? undefined : { each };
  }
  return undefined;
}

/** A row-valued CASE, COALESCE or column whose value holds char(n) padding in its fields. */
function holdsPaddedRow(node: Node, ctx: EvalContext): boolean {
  const mapped = ctx.sublinkSlotMap?.get(node);
  if (mapped !== undefined && typeof ctx.layout.slots[mapped]?.padShape === "object") return true;
  if ("A_Indirection" in node && node.A_Indirection) {
    return subscriptKind(node.A_Indirection) !== undefined && typeof padShapeOf(node, ctx) === "object";
  }
  if (
    !(
      ("CaseExpr" in node && node.CaseExpr) ||
      ("CoalesceExpr" in node && node.CoalesceExpr) ||
      ("ColumnRef" in node && node.ColumnRef) ||
      ("MinMaxExpr" in node && node.MinMaxExpr) ||
      ("A_Expr" in node && node.A_Expr?.kind === "AEXPR_NULLIF") ||
      isArrayConcat(node) ||
      ("SubLink" in node && node.SubLink?.subLinkType === "ARRAY_SUBLINK")
    )
  ) {
    return false;
  }
  return typeof padShapeOf(node, ctx) === "object";
}

/** `a || b`. */
function isArrayConcat(node: Node): node is Node & { A_Expr: A_Expr } {
  return (
    "A_Expr" in node &&
    node.A_Expr?.kind === "AEXPR_OP" &&
    extractQualifiedNameLast(node.A_Expr.name ?? []) === "||"
  );
}

/** The pad shape of one element of an array whose shape is `shape` (`{items}` or `{each}`). */
function elementPadShape(shape: PadShape | undefined): PadShape | undefined {
  if (typeof shape !== "object") return undefined;
  if ("each" in shape) return shape.each;
  if ("items" in shape) {
    // The shape all items share (none when the constructor mixes row types).
    const key = JSON.stringify(shape.items[0] ?? null);
    return shape.items.every((i) => JSON.stringify(i ?? null) === key) ? shape.items[0] : undefined;
  }
  return undefined;
}

function readResolvedColumnValue(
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

  const rawOp = extractQualifiedNameLast(subLink.operName) || "=";
  // A pattern operator (LIKE, ~) sees the tested char(n) value with its padding.
  const rawLhs = PATTERN_OPS.has(rawOp)
    ? evalPaddedText(subLink.testexpr, tuple, ctx)
    : evalSqlExpr(subLink.testexpr, tuple, ctx);
  const op = normalizeComparisonOp(rawOp);
  const plan = op ? subLinkBpcharPlan(subLink, ctx) : undefined;
  const lhs = plan ? trimFields(rawLhs, plan.lhs) : rawLhs;

  // Fast O(1) path for non-tuple scalar `IN` / `= ANY`
  if (
    !isAll &&
    op === "=" &&
    !(lhs instanceof SqlRowTuple) &&
    !plan?.rhs.some(Boolean)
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
  for (const rawRhs of setVal.distinctValues) {
    const rhs = plan?.rhs.some(Boolean) ? trimFields(rawRhs, plan.rhs) : rawRhs;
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

/**
 * String kind of each output column of an `IN (SELECT ...)` / `op ANY|ALL (SELECT ...)`
 * subquery, recorded when it is compiled. The subquery's bpchar values arrive trimmed.
 */
const SUBLINK_OUTPUT_KINDS = new WeakMap<SubLink, readonly StringKind[]>();
/** The element kinds of a subquery's char(n)[] / varchar[] output columns. */
const SUBLINK_OUTPUT_ARRAY_KINDS = new WeakMap<SubLink, readonly StringKind[]>();

/** The pad shape of a subquery's first output column when it is a row with char(n) fields. */
const SUBLINK_OUTPUT_SHAPES = new WeakMap<SubLink, PadShape>();

export function recordSubLinkOutputShape(subLink: SubLink, shape: PadShape | undefined): void {
  if (typeof shape === "object") SUBLINK_OUTPUT_SHAPES.set(subLink, shape);
  else SUBLINK_OUTPUT_SHAPES.delete(subLink);
}

/** Whether a subquery reads columns of the query it is in (see `refsCurrentLevel`). */
const SUBLINK_CORRELATED = new WeakMap<SubLink, boolean>();

export function recordSubLinkCorrelation(subLink: SubLink, readsOuterColumns: boolean): void {
  SUBLINK_CORRELATED.set(subLink, readsOuterColumns);
}

export function recordSubLinkOutputKinds(subLink: SubLink, typeNames: readonly (string | undefined)[]): void {
  const kinds = typeNames.map((t): StringKind => {
    const n = t?.toLowerCase();
    return isBpcharTypeName(n) ? "bpchar" : n === "varchar" ? "varchar" : "other";
  });
  if (kinds.some((k) => k !== "other")) SUBLINK_OUTPUT_KINDS.set(subLink, kinds);
  const arrayKinds = typeNames.map((t): StringKind => {
    const n = t?.toLowerCase();
    return n === "bpchar[]" || n === "_bpchar" ? "bpchar" : n === "varchar[]" || n === "_varchar" ? "varchar" : "other";
  });
  if (arrayKinds.some((k) => k !== "other")) SUBLINK_OUTPUT_ARRAY_KINDS.set(subLink, arrayKinds);
}

/**
 * Which fields of the tested value and of the subquery's rows lose their trailing spaces:
 * a field pair compares as bpchar when one side is bpchar and the other bpchar, varchar or
 * untyped (`vc IN (SELECT ch ...)`, `ch IN (SELECT vc ...)`); `'a '::text IN (SELECT ch ...)`
 * compares as text.
 */
function subLinkBpcharPlan(
  subLink: SubLink,
  ctx: EvalContext
): { lhs: InGroupTrim[]; rhs: InGroupTrim[] } | undefined {
  const outKinds = SUBLINK_OUTPUT_KINDS.get(subLink);
  const arrays = SUBLINK_OUTPUT_ARRAY_KINDS.get(subLink);
  if (!outKinds && !arrays) return undefined;
  const te = subLink.testexpr;
  const lhsNodes: Array<Node | undefined> =
    te && "RowExpr" in te && te.RowExpr ? (te.RowExpr.args ?? []) : [te];
  const lhs: InGroupTrim[] = [];
  const rhs: InGroupTrim[] = [];
  lhsNodes.forEach((n, i) => {
    const array = arrays && arrays[i] !== "other";
    const lk = array ? arrayStringKind(n, ctx) : n ? stringKindOf(n, ctx) : "other";
    const rk = (array ? arrays : outKinds)?.[i] ?? "other";
    const bp = (lk === "bpchar" && rk !== "other") || (rk === "bpchar" && lk !== "other");
    const trim = bp && (array ? "bpchar[]" : "bpchar");
    lhs.push(trim);
    rhs.push(rk !== "bpchar" && trim);
  });
  return lhs.some(Boolean) ? { lhs, rhs } : undefined;
}

function trimFields(v: unknown, trim: readonly InGroupTrim[]): unknown {
  function field(value: unknown, i: number): unknown {
    if (!trim[i]) return value;
    return trimBpcharValue(trim[i] === "bpchar[]" ? asParsedArray(value) : value);
  }
  return v instanceof SqlRowTuple ? new SqlRowTuple(v.elements.map(field)) : field(v, 0);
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

function evalAExpr(
  expr: A_Expr,
  tuple: TupleValues,
  ctx: EvalContext
): unknown {
  const kind = expr.kind;
  const opName = extractQualifiedNameLast(expr.name);

  if (kind === "AEXPR_DISTINCT" || kind === "AEXPR_NOT_DISTINCT") {
    const [l, r] = bpcharOperands(
      expr.lexpr,
      expr.rexpr,
      evalSqlExpr(expr.lexpr, tuple, ctx),
      evalSqlExpr(expr.rexpr, tuple, ctx),
      ctx
    );
    const same = sqlIsNotDistinctFrom(l, r);
    return kind === "AEXPR_NOT_DISTINCT" ? same : !same;
  }

  if (kind === "AEXPR_NULLIF") {
    const l = evalSqlExpr(expr.lexpr, tuple, ctx);
    const r = evalSqlExpr(expr.rexpr, tuple, ctx);
    const [lc, rc] = bpcharOperands(expr.lexpr, expr.rexpr, l, r, ctx);
    // Converted to the type it compares in (a bpchar value is held without its padding).
    return sqlCompareTriBool("=", lc, rc) === true ? null : lc;
  }

  if (kind === "AEXPR_IN") {
    const isNotIn = opName === "<>";
    const lhs = evalSqlExpr(expr.lexpr, tuple, ctx);
    const items =
      expr.rexpr && "List" in expr.rexpr ? (expr.rexpr.List?.items ?? []) : [];
    if (items.length === 0) return isNotIn;

    const trims = inItemsCompareAsBpchar(expr, expr.lexpr, items, ctx);
    let sawNull = false;
    for (const [idx, item] of items.entries()) {
      const rv = evalSqlExpr(item, tuple, ctx);
      const group = trims[idx];
      const [l, rhs] =
        group === undefined
          ? bpcharOperands(expr.lexpr, item, lhs, rv, ctx)
          : group === "bpchar"
            ? [trimBpcharValue(lhs), trimBpcharValue(rv)]
            : group === "bpchar[]"
              ? [trimBpcharValue(asParsedArray(lhs)), trimBpcharValue(asParsedArray(rv))]
              : [lhs, rv];
      const eq = sqlCompareTriBool("=", l, rhs);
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
    const rawVal = evalSqlExpr(expr.lexpr, tuple, ctx);
    const items =
      expr.rexpr && "List" in expr.rexpr ? (expr.rexpr.List?.items ?? []) : [];
    const loPair = bpcharOperands(expr.lexpr, items[0], rawVal, evalSqlExpr(items[0], tuple, ctx), ctx);
    const hiPair = bpcharOperands(expr.lexpr, items[1], rawVal, evalSqlExpr(items[1], tuple, ctx), ctx);
    // Each half keeps its own value: only a half compared as bpchar trims it.
    const [valLo, lo] = loPair;
    const [valHi, hi] = hiPair;
    const isSym =
      kind === "AEXPR_BETWEEN_SYM" || kind === "AEXPR_NOT_BETWEEN_SYM";
    const and3 = (a: boolean | null, b: boolean | null): boolean | null =>
      a === false || b === false ? false : a === null || b === null ? null : true;
    const forward = and3(sqlCompareTriBool(">=", valLo, lo), sqlCompareTriBool("<=", valHi, hi));
    // SYMMETRIC is the forward test OR the reversed one. The halves may compare in different
    // types (char(n) on one side, text on the other), so sorting the bounds cannot replace it.
    let between = forward;
    if (isSym && forward !== true) {
      const reversed = and3(sqlCompareTriBool(">=", valHi, hi), sqlCompareTriBool("<=", valLo, lo));
      between = reversed === true ? true : forward === null || reversed === null ? null : false;
    }

    const negated =
      kind === "AEXPR_NOT_BETWEEN" || kind === "AEXPR_NOT_BETWEEN_SYM";
    return between === null ? null : negated ? !between : between;
  }

  if (kind === "AEXPR_LIKE" || kind === "AEXPR_ILIKE") {
    const l = evalPaddedText(expr.lexpr, tuple, ctx);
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
    const lhsRaw = PATTERN_OPS.has(opName)
      ? evalPaddedText(expr.lexpr, tuple, ctx)
      : evalSqlExpr(expr.lexpr, tuple, ctx);
    const rhsArr = evalSqlExpr(expr.rexpr, tuple, ctx);
    if (rhsArr === null || rhsArr === undefined) return null;
    const parsed = Array.isArray(rhsArr)
      ? rhsArr
      : typeof rhsArr === "string"
        ? pgArrayParser(rhsArr)
        : [rhsArr];
    // `ch = ANY('{a,ab}')`: an untyped array literal (or parameter) next to a bpchar value
    // is a bpchar[]; ARRAY['a', 'ab'] is a text[]. A bpchar[] element loses its padding in any
    // comparison (as bpchar, or converted to text); the tested value does when the two
    // compare as bpchar.
    const lhsKind = stringKindOf(expr.lexpr, ctx);
    const arrKind = arrayStringKind(expr.rexpr, ctx);
    // A pattern operator (LIKE, ~) takes text patterns, so an untyped array is a text[].
    const pattern = PATTERN_OPS.has(opName);
    const asBpchar =
      !pattern &&
      ((lhsKind === "bpchar" && arrKind !== "other") ||
        (arrKind === "bpchar" && lhsKind !== "other"));
    const lhs = !pattern && asBpchar ? trimBpcharValue(lhsRaw) : lhsRaw;
    const arr = asBpchar || arrKind === "bpchar" ? parsed.map(trimBpcharValue) : parsed;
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

  const l = PATTERN_OPS.has(opName)
    ? evalPaddedText(expr.lexpr, tuple, ctx)
    : evalSqlExpr(expr.lexpr, tuple, ctx);
  const r = evalSqlExpr(expr.rexpr, tuple, ctx);
  // Containment and overlap of char(n)[] compare elements without their padding too.
  if (normalizeComparisonOp(opName) || opName === "@>" || opName === "<@" || opName === "&&") {
    const [lc, rc] = bpcharOperands(expr.lexpr, expr.rexpr, l, r, ctx);
    return evalBinaryOperator(opName, lc, rc);
  }
  const result = evalBinaryOperator(opName, l, r);
  // A char(n)[] built by || (ARRAY[ch] || vc) is read without its elements' padding, like any
  // other char(n)[] value: the varchar side keeps its spaces until it becomes a char(n) element.
  if (opName === "||" && Array.isArray(result) && arrayStringKind({ A_Expr: expr } as Node, ctx) === "bpchar") {
    return trimBpcharValue(result);
  }
  return result;
}

/** The string type of an array operand's elements, as `stringKindOf` gives it for scalars. */
export function arrayStringKind(node: Node | undefined, ctx: EvalContext): StringKind {
  const kind = resolvedArrayStringKind(node, ctx);
  return kind === "name" ? "other" : kind;
}

/**
 * The common string kind of array parts taken in order: the first typed one's, except that
 * bpchar and varchar give way to name, which they convert to implicitly but not back
 * (ARRAY[ch, nm] and chs || nms are name[]).
 */
function commonArrayKind(kinds: readonly ResolvedStringKind[]): ResolvedStringKind {
  const first = kinds.find((k) => k !== "unknown");
  if (first === undefined) return "other";
  return (first === "bpchar" || first === "varchar") && kinds.includes("name") ? "name" : first;
}

function resolvedArrayStringKind(node: Node | undefined, ctx: EvalContext): ResolvedStringKind {
  if (!node) return "other";
  if ("A_Const" in node && node.A_Const) return node.A_Const.sval !== undefined ? "unknown" : "other";
  if ("ParamRef" in node && node.ParamRef) return "unknown";
  const kindOf = (t: string | undefined): ResolvedStringKind => kindOfTypeName(t);
  // An aggregate or window result (min(chs), first_value(chs) OVER ...) has its slot's type.
  const mapped = "SubLink" in node ? undefined : ctx.sublinkSlotMap?.get(node);
  if (mapped !== undefined) {
    const t = ctx.layout.slots[mapped]?.typeName?.toLowerCase();
    return t?.endsWith("[]") ? kindOfTypeName(t.slice(0, -2)) : "other";
  }
  if ("TypeCast" in node && node.TypeCast) {
    const tn = node.TypeCast.typeName;
    if (!tn?.arrayBounds?.length) return "other";
    return kindOf(extractQualifiedNameLast(tn.names)?.toLowerCase());
  }
  if ("SubLink" in node && node.SubLink?.subLinkType === "ARRAY_SUBLINK") {
    // ARRAY(SELECT ch ...) is a char(n)[], ARRAY(SELECT vc ...) a varchar[].
    // ARRAY(SELECT chs ...) of a char(n)[] column is a char(n)[][].
    const k = SUBLINK_OUTPUT_KINDS.get(node.SubLink)?.[0] ?? SUBLINK_OUTPUT_ARRAY_KINDS.get(node.SubLink)?.[0];
    return k === "bpchar" || k === "varchar" ? k : "other";
  }
  // A scalar subquery of a char(n)[] column is a char(n)[].
  if ("SubLink" in node && node.SubLink?.subLinkType === "EXPR_SUBLINK") {
    return SUBLINK_OUTPUT_ARRAY_KINDS.get(node.SubLink)?.[0] ?? "other";
  }
  if ("A_Indirection" in node && node.A_Indirection && subscriptKind(node.A_Indirection) === "slice") {
    const k = resolvedArrayStringKind(node.A_Indirection.arg, ctx);
    return k === "unknown" ? "other" : k;
  }
  if ("A_ArrayExpr" in node && node.A_ArrayExpr) {
    // ARRAY[...] takes the type of its first typed element (string types convert to each
    // other): ARRAY[ch, 'x'] is bpchar[], ARRAY[vc, ch] varchar[], ARRAY['a'] text[]; but
    // bpchar and varchar convert to name and not back, so ARRAY[ch, nm] is name[].
    const kinds: ResolvedStringKind[] = [];
    for (const e of node.A_ArrayExpr.elements ?? []) {
      let k = "A_ArrayExpr" in e && e.A_ArrayExpr ? resolvedArrayStringKind(e, ctx) : resolvedStringKind(e, ctx);
      // ARRAY[chs] of a char(n)[] column (or any array-valued element) is a char(n)[][].
      if (k === "other") {
        const ak = resolvedArrayStringKind(e, ctx);
        if (ak === "bpchar" || ak === "varchar" || ak === "name") k = ak;
      }
      kinds.push(k);
    }
    return commonArrayKind(kinds);
  }
  // COALESCE, GREATEST/LEAST and CASE (ELSE first) take their first typed branch's type, as
  // for scalars; NULLIF its first argument's. coalesce(chs, chs) is a bpchar[].
  const branches: Array<Node | undefined> | undefined =
    "CoalesceExpr" in node && node.CoalesceExpr
      ? node.CoalesceExpr.args
      : "MinMaxExpr" in node && node.MinMaxExpr
        ? node.MinMaxExpr.args
        : "CaseExpr" in node && node.CaseExpr
          ? [
              node.CaseExpr.defresult,
              ...(node.CaseExpr.args ?? []).map((w) =>
                "CaseWhen" in w && w.CaseWhen ? w.CaseWhen.result : undefined
              ),
            ]
          : undefined;
  if (branches) {
    const kinds: ResolvedStringKind[] = [];
    for (const b of branches) {
      if (!b || ("A_Const" in b && b.A_Const?.isnull)) continue;
      kinds.push(resolvedArrayStringKind(b, ctx));
    }
    return commonArrayKind(kinds);
  }
  if ("A_Expr" in node && node.A_Expr?.kind === "AEXPR_NULLIF") {
    const k = resolvedArrayStringKind(node.A_Expr.lexpr, ctx);
    return k === "unknown" ? "other" : k;
  }
  if ("A_Expr" in node && node.A_Expr?.kind === "AEXPR_OP" && extractQualifiedNameLast(node.A_Expr.name ?? []) === "||") {
    // Array concatenation takes the first typed side's type: chs || vcs is bpchar[], vcs || chs
    // varchar[]. A scalar next to an array is an element of its type.
    const l = node.A_Expr.lexpr;
    const r = node.A_Expr.rexpr;
    const lk = resolvedArrayStringKind(l, ctx);
    const rk = resolvedArrayStringKind(r, ctx);
    if ((lk === "other" || lk === "unknown") && (rk === "other" || rk === "unknown")) return "other";
    return commonArrayKind([lk === "other" ? resolvedStringKind(l, ctx) : lk, rk === "other" ? resolvedStringKind(r, ctx) : rk]);
  }
  if ("FuncCall" in node && node.FuncCall) {
    const fc = node.FuncCall;
    const arg = fc.args?.[0];
    return extractQualifiedNameLast(fc.funcname).toLowerCase() === "array_agg" && fc.args?.length === 1 && arg
      ? stringKindOf(arg, ctx) === "bpchar"
        ? "bpchar"
        : "other"
      : "other";
  }
  if ("ColumnRef" in node && node.ColumnRef) {
    const res = columnRefResolution(node.ColumnRef, ctx.layout);
    if (!res || (res.kind !== "local" && res.kind !== "outer")) return "other";
    const t = res.typeName?.toLowerCase();
    if (t === undefined) return "other";
    if (t.startsWith("_")) return kindOf(t.slice(1));
    if (t.endsWith("[]")) return kindOf(t.slice(0, -2));
    return "other";
  }
  return "other";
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
        return r.some((item) => lSet.has(canonicalValueKey(item)));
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

function evalNumericOp(op: string, l: unknown, r: unknown): number | bigint {
  if (typeof l === "bigint" && typeof r === "bigint") {
    switch (op) {
      case "+":
        return l + r;
      case "-":
        return l - r;
      case "*":
        return l * r;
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
      case "<<":
        return l << r;
      case ">>":
        return l >> r;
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
    const [ac, bc] = bpcharOperands(rawArgs[0], rawArgs[1], a, b, ctx);
    return sqlCompareTriBool("=", ac, bc) === true ? null : a;
  }

  // concat_ws's separator and format's format string are text: a char(n) value there
  // loses its padding.
  const textFirst = fnName === "concat_ws" || fnName === "format";
  const args = PADDED_ARG_FNS.has(fnName)
    ? rawArgs.map((a, i) => (textFirst && i === 0 ? evalSqlExpr(a, tuple, ctx) : evalPaddedText(a, tuple, ctx)))
    : rawArgs.map((a) => evalSqlExpr(a, tuple, ctx));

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
      const chars = [...String(args[0])];
      const start1 = Number(args[1]);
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
      const parts = String(args[0]).split(String(args[1]));
      const idx = Number(args[2]);
      if (idx === 0) {
        throw new LiveSqlValidationError("field position must not be zero");
      }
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
      // The search value and the elements take the first typed of (element type, search type):
      // next to char(n)[] both lose their trailing spaces, as `=` on bpchar does.
      const ak = arrayStringKind(rawArgs[0], ctx);
      const sk = stringKindOf(rawArgs[1], ctx);
      const asBpchar = ak === "bpchar" || (ak === "unknown" && sk === "bpchar");
      const arr = asBpchar && typeof args[0] === "string" ? pgArrayParser(args[0]) : args[0];
      if (!Array.isArray(arr)) return null;
      const key = canonicalValueKey(asBpchar ? trimBpcharValue(args[1]) : args[1]);
      const elems = asBpchar ? arr.map(trimBpcharValue) : arr;
      const idx = elems.findIndex((el) => canonicalValueKey(el) === key);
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

const VALUE_RETURNING_FNS = new Set([
  "min",
  "max",
  "lag",
  "lead",
  "first_value",
  "last_value",
  "nth_value",
]);

/**
 * Whether an aggregate or window call returns one of its argument's char(n) values, which
 * keeps its padding (min, max, lag, first_value, ...). Its slot is typed bpchar so later reads
 * compare it without the padding.
 */
/**
 * The string type a value-returning function (min/max, lag/lead, first/last/nth_value)
 * returns: its argument's, "bpchar", "varchar", "bpchar[]" or "varchar[]"; else undefined.
 */
export function valueReturningStringType(fc: FuncCall, ctx: EvalContext): string | undefined {
  const name = extractQualifiedNameLast(fc.funcname).toLowerCase();
  if (!VALUE_RETURNING_FNS.has(name)) return undefined;
  const args = fc.args ?? [];
  // lag/lead(x, n, default) take the first typed of x and default.
  const candidates = name === "lag" || name === "lead" ? [args[0], args[2]] : [args[0]];
  for (const a of candidates) {
    if (!a) continue;
    const k = stringKindOf(a, ctx);
    if (k === "bpchar") return k;
    // min/max have no varchar version: min(vc) is min(text), a text (window value functions
    // are polymorphic and keep varchar).
    if (k === "varchar") return name === "min" || name === "max" ? undefined : k;
    const ak = arrayStringKind(a, ctx);
    if (ak === "bpchar" || ak === "varchar") return `${ak}[]`;
    if (k !== "unknown") return undefined;
  }
  return undefined;
}

/**
 * The string type of an aggregate or window result slot: that of min/max and the window value
 * functions (valueReturningStringType), and for array_agg the array of its argument's type
 * (array_agg(ch) is a char(n)[], held padded and compared without the padding).
 */
/**
 * The pad shape of an aggregate result holding rows with padded char(n) fields:
 * array_agg(ROW(ch)) is an array of such rows. Undefined otherwise.
 */
export function aggregateResultPadShape(fc: FuncCall, ctx: EvalContext): PadShape | undefined {
  const name = extractQualifiedNameLast(fc.funcname).toLowerCase();
  if (name !== "array_agg" && name !== "min" && name !== "max") return undefined;
  const shape = padShapeOf(fc.args?.[0], ctx);
  if (typeof shape !== "object") return undefined;
  // min/max(ARRAY[ROW(ch)]) return the winning value as it is.
  return name === "array_agg" ? { each: shape } : shape;
}

/**
 * Whether min/max of `arg` return the winning value with its char(n) padding (they compare
 * without it): char(n) values and arrays, and rows or arrays of rows with char(n) fields.
 */
export function extremaKeepsPadding(arg: Node | undefined, ctx: EvalContext): boolean {
  return arg !== undefined && padShapeOf(arg, ctx) !== undefined;
}

export function aggregateResultStringType(fc: FuncCall, ctx: EvalContext): string | undefined {
  const t = valueReturningStringType(fc, ctx);
  if (t !== undefined) return t;
  if (extractQualifiedNameLast(fc.funcname).toLowerCase() !== "array_agg") return undefined;
  const a = fc.args?.[0];
  if (!a) return undefined;
  const k = stringKindOf(a, ctx);
  if (k === "bpchar" || k === "varchar") return `${k}[]`;
  const ak = arrayStringKind(a, ctx);
  return ak === "bpchar" || ak === "varchar" ? `${ak}[]` : undefined;
}

/**
 * The ROW(...) a window value function (first_value, lag, ...) returns, if it returns one:
 * its value argument, or lag/lead's default. Its char(n) fields are held padded.
 */
function windowValueRowExpr(fc: FuncCall, ctx: EvalContext): Node | undefined {
  if (!fc.over) return undefined;
  const name = extractQualifiedNameLast(fc.funcname).toLowerCase();
  if (!VALUE_RETURNING_FNS.has(name)) return undefined;
  const args = fc.args ?? [];
  if (name === "lag" || name === "lead") {
    // The value and the default can be rows of different field types (lag(ROW(ch), 1, ROW(t))
    // returns the default's text field as it is): keep a shape only when every
    // non-NULL one agrees, like CASE / COALESCE branches (#309).
    const candidates = [args[0], args[2]];
    if (typeof agreedBranchShape(candidates, ctx) !== "object") return undefined;
    return candidates.find((a) => a && !isNullConstant(a) && typeof padShapeOf(a, ctx) === "object");
  }
  // ROW(...), ARRAY[ROW(ch)], a derived table's row column, CASE / COALESCE picking a row.
  const a = args[0];
  return a && typeof padShapeOf(a, ctx) === "object" ? a : undefined;
}

/**
 * A row (or array of rows) built by `node`, with its char(n) fields without their padding: how
 * a held padded value is read for comparisons.
 */
function trimRowFields(node: Node | undefined, value: unknown, ctx: EvalContext): unknown {
  const shape = padShapeOf(node, ctx);
  return typeof shape === "object" ? applyPadShape(shape, value) : value;
}

/** Whether a value-returning function returns a char(n) value or array, sent padded. */
export function returnsPaddedBpchar(fc: FuncCall, ctx: EvalContext): boolean {
  const t = valueReturningStringType(fc, ctx);
  return t === "bpchar" || t === "bpchar[]";
}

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
    for (const item of values) {
      if (item.val === null || item.val === undefined) continue;
      const k = canonicalValueKey(item.val);
      if (!seen.has(k)) {
        seen.add(k);
        deduped.push(item);
      }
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
      let bestTuple: TupleValues | null = null;
      for (const { val, tuple } of values) {
        if (val === null || val === undefined) continue;
        if (best === null) {
          best = val;
          bestTuple = tuple;
        } else {
          const cmp = sqlCompareNonNull(val, best);
          if ((wantMin && cmp < 0) || (!wantMin && cmp > 0)) {
            best = val;
            bestTuple = tuple;
          }
        }
      }
      // min/max of a char(n) value (or array) compare without the padding and return the
      // value as it is.
      if (bestTuple && extremaKeepsPadding(firstArg, ctx)) {
        return evalPaddedText(firstArg, bestTuple, ctx);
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
      // A char(n) value is collected as Postgres prints it, with its padding.
      // So is a row: its char(n) fields keep their padding, as in `SELECT ROW(ch)`.
      // CASE / COALESCE picking a row, and a derived table's row column, alike.
      const padded = firstArg !== undefined && padShapeOf(firstArg, ctx) !== undefined;
      const items = values.map((v) =>
        padded && v.val !== null && v.val !== undefined ? (evalPaddedText(firstArg, v.tuple, ctx) ?? null) : (v.val ?? null)
      );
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
const FRAMEOPTION_NONDEFAULT = 0x00001;
const FRAMEOPTION_ROWS = 0x00004;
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

/**
 * Evaluates a PostgreSQL window function (`fc` with `WindowDef`) across an ordered
 * partition of tuples `orderedTuples`, returning one computed value per row index `0..N-1`.
 */
export function evaluateWindowCallForPartition(
  fc: FuncCall,
  winDef: WindowDef,
  orderedTuples: readonly TupleValues[],
  ctx: EvalContext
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
  // lag/lead/first_value/... of a char(n) value return it with its padding (#309), and so
  // do they for a row's char(n) fields (first_value(ROW(ch))).
  const valueOf = windowValueRowExpr(fc, ctx) || returnsPaddedBpchar(fc, ctx) ? evalPaddedText : evalSqlExpr;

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
      const buckets = Math.max(1, Number(bucketsRaw ?? 1));
      const base = Math.floor(n / buckets);
      const rem = n % buckets;
      const out = new Array<number>(n);
      let idx = 0;
      for (let b = 1; b <= buckets; b++) {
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
          out[i] = valueOf(args[0], orderedTuples[targetIdx]!, ctx);
        } else {
          out[i] =
            args.length >= 3
              ? valueOf(args[2], orderedTuples[i]!, ctx)
              : null;
        }
      }
      return out;
    }
  }

  // Frame-based window functions (`FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE`, and all Aggregates)
  const frameOpts = winDef.frameOptions ?? 0;
  const isRowsMode = (frameOpts & FRAMEOPTION_ROWS) !== 0;
  const isNonDefault = (frameOpts & FRAMEOPTION_NONDEFAULT) !== 0;
  const hasOrder = orderNodes.length > 0;

  const out = new Array<unknown>(n);
  for (let i = 0; i < n; i++) {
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
      } else if (frameOpts & FRAMEOPTION_START_OFFSET_PRECEDING) {
        const off = Number(evalSqlExpr(winDef.startOffset, orderedTuples[i]!, ctx) ?? 0);
        fStart = i - off;
      } else if (frameOpts & FRAMEOPTION_START_OFFSET_FOLLOWING) {
        const off = Number(evalSqlExpr(winDef.startOffset, orderedTuples[i]!, ctx) ?? 0);
        fStart = i + off;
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
      } else if (frameOpts & FRAMEOPTION_END_OFFSET_PRECEDING) {
        const off = Number(evalSqlExpr(winDef.endOffset, orderedTuples[i]!, ctx) ?? 0);
        fEnd = i - off;
      } else if (frameOpts & FRAMEOPTION_END_OFFSET_FOLLOWING) {
        const off = Number(evalSqlExpr(winDef.endOffset, orderedTuples[i]!, ctx) ?? 0);
        fEnd = i + off;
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
      out[i] = valueOf(args[0], orderedTuples[includedIndices[0]!]!, ctx);
      continue;
    }
    if (fnName === "last_value") {
      out[i] = valueOf(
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
          ? valueOf(args[0], orderedTuples[includedIndices[nth - 1]!]!, ctx)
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
