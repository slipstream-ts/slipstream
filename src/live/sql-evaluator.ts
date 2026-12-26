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
import { parsePgJsonb, pgJsonbContains, pgJsonbEquals, type PgJson } from "../where/jsonb.ts";
import type { PgCollationInfo } from "../types.ts";
import { compareCodePoints } from "../where/numeric.ts";
import { approxValueBytes, chargeBuiltValue, chargeEvalSteps } from "./eval-limits.ts";
import { regexReplace, regexTest } from "./safe-regex.ts";
import {
  decodeAConst,
  extractPgString,
  extractQualifiedNameLast,
  extractStringList,
  LiveSqlValidationError,
} from "./pg-ast.ts";
import {
  castJsonbValue,
  castSqlScalar,
  castTemporal,
  coerceTextLike,
  compareSqlNumbers,
  constantInputTypeName,
  isJsonContainer,
  jsonbText,
  isSqlNumber,
  jsonElementText,
  newSumState,
  numberKeyText,
  parseIntervalInput,
  parseJsonDocument,
  isUnreadableJsonText,
  parseTemporalInput,
  readConstantInput,
  PgNumeric,
  sqlAbs,
  sqlAge,
  sqlArith,
  sqlDateTrunc,
  sqlExtract,
  SqlFloat,
  sqlFloatFunction,
  SqlInterval,
  sqlRoundingFunction,
  sqlRoundTo,
  SqlRowTuple,
  SqlTimestamp,
  sqlTypeNameOf,
  sqlUnary,
  sqlValueToJsonDocument,
  sqlValueToText,
  sumStateAdd,
  sumStateAvg,
  sumStateSum,
  TEMPORAL_NEG_INFINITY,
  TEMPORAL_POS_INFINITY,
  temporalFromPgText,
  toDouble,
  type SqlTemporalKind,
  bitStringNot,
  bitStringOperator,
  bitStringToInteger,
  concatBytea,
  concatJsonb,
  deleteFromJsonb,
  isJsonObjectValue,
  sizeOfPrintedValue,
  timeAsInterval,
  timeDifference,
  timePlusInterval,
} from "./sql-values.ts";

export { PgNumeric, SqlFloat, SqlInterval, SqlRowTuple, SqlTimestamp };
export type { SqlTemporalKind };

export type TupleValues = readonly unknown[];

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
  /** Collation of a text column, when the catalog gave one. */
  readonly collation?: PgCollationInfo;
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
  /**
   * What is known about how the database orders text. Present when the query reads tables
   * whose catalog entry says so; absent (a test double, a constant query) means text is
   * ordered by code point without a check.
   */
  readonly textOrder?: TextOrderPolicy;
}

export interface TextOrderPolicy {
  /** The database's default collation: what text without a column collation is ordered by. */
  readonly databaseDefault?: PgCollationInfo;
}

/**
 * The key two values are matched by where `=` is answered by hashing (joins, `IN (SELECT ...)`).
 * `asFloat8` says that Postgres compares the two sides as double precision, which it does when
 * either side is a real or a double precision: a numeric or an integer met by a float is then
 * equal to it when its nearest double is, so 0.10000000000000001 meets 0.1 and
 * 9007199254740993 meets 9007199254740992.
 */
export function equalityKey(val: unknown, asFloat8: boolean): string {
  if (asFloat8 && isSqlNumber(val) && !(val instanceof SqlFloat)) {
    return canonicalValueKey(castSqlScalar(val, "float8"));
  }
  return canonicalValueKey(val);
}

/** True for the name of a type that `=` compares as double precision (`float4`, `float8`). */
export function isFloatTypeName(typeName: string | undefined): boolean {
  const type = staticTypeOfName(typeName);
  return type === "float4" || type === "float8";
}

/** True when the expression is known to be a real or a double precision. */
export function isFloatExpr(node: Node, layout: RowLayout): boolean {
  const type = staticTypeOf(node, layout);
  return type === "float4" || type === "float8";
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
    if (Number.isSafeInteger(val)) return val === 0 ? "D:0" : `D:${val}`;
    if (Number.isNaN(val)) return "F:NaN";
    return `D:${numberKeyText(val)}`;
  }
  if (typeof val === "bigint") {
    return `D:${val.toString(10)}`;
  }
  if (typeof val === "string") {
    return `S:${JSON.stringify(val)}`;
  }
  if (val instanceof PgNumeric || val instanceof SqlFloat) {
    // One key per value whatever its type and scale: 1, 1.0 and 1e0 are equal in SQL.
    const text = numberKeyText(val);
    return text === "NaN" ? "F:NaN" : `D:${text}`;
  }
  if (val instanceof SqlInterval) {
    return `IV:${val.cmpValue().toString(10)}`;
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

/**
 * Like `canonicalValueKey`, but it also tells apart values that are equal in SQL and print
 * differently: 1.0 and 1.00, an interval of 1 day and one of 24 hours, a float 0 and -0.
 * It names a row as a client holds it, so that a
 * change from one spelling to the other is sent. Equality (joins, GROUP BY, DISTINCT, IN)
 * stays on `canonicalValueKey`.
 */
export function rowValueKey(val: unknown): string {
  if (val === null || typeof val !== "object") return canonicalValueKey(val);
  if (val instanceof PgNumeric) return `${canonicalValueKey(val)}~${val.scale}`;
  if (val instanceof SqlFloat) return Object.is(val.v, -0) ? "D:-0" : canonicalValueKey(val);
  if (val instanceof SqlInterval) {
    return `IV:${val.months}:${val.days}:${val.micros.toString(10)}`;
  }
  if (val instanceof SqlRowTuple) return `R:[${val.elements.map(rowValueKey).join(",")}]`;
  if (Array.isArray(val)) return `A:[${val.map(rowValueKey).join(",")}]`;
  if (Object.getPrototypeOf(val) === Object.prototype) {
    const rec = val as Record<string, unknown>;
    // Keys in sorted order, as in canonicalValueKey: the order of an object's keys is not
    // a change (jsonb has none, and main compares documents this way).
    return `O:{${Object.keys(rec)
      .sort()
      .map((k) => `${JSON.stringify(k)}:${rowValueKey(rec[k])}`)
      .join(",")}}`;
  }
  return canonicalValueKey(val);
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
    if (rowValueKey(x) !== rowValueKey(y)) return false;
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

/** Reads a string as the type of the number next to it; null when it is not one. */
function textAsNumberLike(text: string, other: unknown): unknown {
  try {
    return coerceTextLike(text, other);
  } catch {
    return null;
  }
}

/**
 * Compares two non-null SQL scalar/array/json values (`-1 | 0 | 1`).
 */
export function sqlCompareNonNull(a: unknown, b: unknown): number {
  if (a === b) return 0;

  if (typeof a === "string" && typeof b === "string") return compareCodePoints(a, b);

  const aNum = isSqlNumber(a);
  const bNum = isSqlNumber(b);
  if (aNum && bNum) return compareSqlNumbers(a, b);

  if (aNum && typeof b === "string") {
    // An untyped constant next to a number is read as that number's type. Text that is not a
    // number (a text column next to a numeric parameter) is compared as text.
    const parsed = textAsNumberLike(b, a);
    return parsed === null ? compareCodePoints(sqlValueToText(a), b) : compareSqlNumbers(a, parsed as never);
  }
  if (bNum && typeof a === "string") {
    const parsed = textAsNumberLike(a, b);
    return parsed === null ? compareCodePoints(a, sqlValueToText(b)) : compareSqlNumbers(parsed as never, b);
  }

  if (a instanceof SqlInterval || b instanceof SqlInterval) {
    const ia = a instanceof SqlInterval ? a : typeof a === "string" ? parseIntervalInput(a) : null;
    const ib = b instanceof SqlInterval ? b : typeof b === "string" ? parseIntervalInput(b) : null;
    if (ia === null || ib === null) {
      throw new LiveSqlValidationError(
        `operator does not exist: ${sqlTypeNameOf(a)} = ${sqlTypeNameOf(b)}`
      );
    }
    const ca = ia.cmpValue();
    const cb = ib.cmpValue();
    return ca < cb ? -1 : ca > cb ? 1 : 0;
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
    const ma = extractTemporalMicros(a, b);
    const mb = extractTemporalMicros(b, a);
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

  return compareCodePoints(sqlValueToText(a), sqlValueToText(b));
}

const MIN_PG_TIMESTAMP_MICROS = TEMPORAL_NEG_INFINITY;
const MAX_PG_TIMESTAMP_MICROS = TEMPORAL_POS_INFINITY;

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
 * The instant of a date/time value. A string next to a date/time value is an untyped
 * constant and is read as that value's type (`d > '2024-02-01 10:00'` compares dates).
 */
function extractTemporalMicros(val: unknown, other: unknown): bigint | null {
  if (val instanceof SqlTimestamp) return val.micros;
  if (val instanceof Date) {
    const ms = val.getTime();
    return Number.isNaN(ms) ? null : BigInt(ms) * 1000n;
  }
  if (typeof val !== "string") {
    throw new LiveSqlValidationError(
      `operator does not exist: ${sqlTypeNameOf(other)} = ${sqlTypeNameOf(val)}`
    );
  }
  const kind = other instanceof SqlTimestamp ? other.kind : "timestamptz";
  return parseTemporalInput(val, kind).micros;
}

/**
 * Base rows arrive typed. A value that reached a typed slot another way (a row built by a
 * test double, state stored by an older version) is wrapped here.
 */
function wrapTemporalSlotValue(val: unknown, typeName?: string): unknown {
  if (typeof val !== "string" || !typeName) return val;
  if (typeName === "timestamptz" || typeName === "timestamp" || typeName === "date") {
    return temporalFromPgText(val, typeName);
  }
  if (typeName === "json") refuseUnreadableJson(val);
  return val;
}

/**
 * A `json` column can hold a number no numeric can hold (`1e200000`); the row then carries
 * the text of the document instead of the document. Reading it as a JSON string would answer
 * wrongly, so a query that reads the column is refused on that row.
 */
function refuseUnreadableJson(val: unknown): void {
  if (typeof val === "string" && isUnreadableJsonText(val)) {
    throw new LiveSqlValidationError(
      "a json value holds a number outside the range of numeric, which is not supported in live queries"
    );
  }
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

const typmodCache = new WeakMap<object, readonly number[]>();

/** The numbers in parentheses after a type name: `numeric(10,2)`, `varchar(3)`. */
function typeModifiers(typeNameNode: TypeName): readonly number[] {
  const cached = typmodCache.get(typeNameNode);
  if (cached) return cached;
  const out: number[] = [];
  for (const mod of typeNameNode.typmods ?? []) {
    const value = "A_Const" in mod && mod.A_Const ? decodeAConst(mod.A_Const) : null;
    if (typeof value !== "number" || !Number.isInteger(value)) {
      throw new LiveSqlValidationError("type modifiers must be integer constants");
    }
    out.push(value);
  }
  typmodCache.set(typeNameNode, out);
  return out;
}

export function castSqlValue(val: unknown, typeNameNode?: TypeName): unknown {
  if (val === null || val === undefined) return null;
  if (!typeNameNode) return val;

  const names = extractStringList(typeNameNode.names).map((s) => s.toLowerCase());
  const baseType = names[names.length - 1] ?? "text";
  const typmods = typeModifiers(typeNameNode);
  const isArray = Boolean(
    typeNameNode.arrayBounds && typeNameNode.arrayBounds.length > 0
  );

  if (isArray) {
    const arr = Array.isArray(val)
      ? val
      : typeof val === "string"
        ? pgArrayParser(val)
        : [val];
    const castAll = (items: readonly unknown[]): unknown[] =>
      items.map((item) =>
        item === null || item === undefined
          ? null
          : Array.isArray(item)
            ? castAll(item)
            : castSqlScalar(item, baseType, typmods)
      );
    return castAll(arr);
  }

  if (val instanceof SqlRowTuple || Array.isArray(val)) {
    if (baseType === "text" || baseType === "varchar") return castSqlScalar(val, baseType, typmods);
    throw new LiveSqlValidationError(
      `cannot cast type ${sqlTypeNameOf(val)} to ${baseType}`
    );
  }
  return castSqlScalar(val, baseType, typmods);
}

const liveConstCache = new WeakMap<object, { value: unknown }>();

/**
 * The type Postgres gives an integer constant the parser kept as text (one beyond the positive
 * int4 range, or a negated one: the parser folds the minus sign into the constant): int4 when
 * it fits (only -2147483648 can), int8 when it fits, otherwise numeric. Undefined for a
 * constant that is not an integer.
 */
function integerConstType(raw: string): "int4" | "int8" | "numeric" | undefined {
  if (!/^-?\d+$/.test(raw)) return undefined;
  const big = BigInt(raw);
  if (big >= -2147483648n && big <= 2147483647n) return "int4";
  return big >= -9223372036854775808n && big <= 9223372036854775807n ? "int8" : "numeric";
}

/**
 * The run-time value of a constant, typed as Postgres types it: an integer that fits int4 is
 * an integer, a larger one a bigint, and anything with a decimal point or an exponent (or
 * beyond bigint) a numeric. Strings stay untyped until they meet a typed value.
 */
function decodeLiveConst(aConst: NonNullable<Extract<Node, { A_Const: unknown }>["A_Const"]>): unknown {
  const cached = liveConstCache.get(aConst);
  if (cached) return cached.value;
  let value: unknown;
  const fval = (aConst as { fval?: { fval?: string } }).fval;
  if (fval && typeof fval.fval === "string") {
    const raw = fval.fval;
    const integerType = integerConstType(raw);
    if (integerType) {
      const big = BigInt(raw);
      value = integerType === "int4" ? Number(big) : integerType === "int8" ? big : PgNumeric.fromBigInt(big);
    } else {
      value = PgNumeric.parse(raw);
      if (value === null) {
        throw new LiveSqlValidationError(`invalid input syntax for type numeric: "${raw}"`);
      }
    }
  } else {
    value = decodeAConst(aConst);
    if (typeof value === "bigint") value = PgNumeric.fromBigInt(value);
    else if (typeof value === "number" && !Number.isInteger(value)) {
      value = PgNumeric.parse(String(value)) ?? new SqlFloat(value);
    } else if (typeof value === "number" && (value > 2147483647 || value < -2147483648)) {
      value = BigInt(value);
    }
  }
  liveConstCache.set(aConst, { value });
  return value;
}

/** A parameter value as the evaluator's typed value (a JSON number with a fraction is a numeric). */
function liveParamValue(v: unknown): unknown {
  if (v === undefined) return null;
  if (typeof v === "number") {
    if (Number.isInteger(v)) {
      return v >= -2147483648 && v <= 2147483647
        ? v
        : Number.isSafeInteger(v)
          ? BigInt(v)
          : new SqlFloat(v);
    }
    return (Number.isFinite(v) ? PgNumeric.parse(String(v)) : null) ?? new SqlFloat(v);
  }
  return v;
}

/** A subscript or count as a JS number (NaN when it is not a number). */
function toPlainNumber(v: unknown): number {
  if (isSqlNumber(v)) return toDouble(v);
  if (typeof v === "string" && v.trim() !== "") return Number(v);
  return Number.NaN;
}

const COLLATIONS_BY_CODE_POINT = new Set(["c", "posix", "ucs_basic"]);

function collationName(node: { collname?: Node[] }): string {
  const names = extractStringList(node.collname ?? []);
  return names[names.length - 1] ?? "";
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
    return decodeLiveConst(node.A_Const);
  }

  if ("ParamRef" in node && node.ParamRef) {
    const idx = (node.ParamRef.number ?? 1) - 1;
    if (idx < 0 || idx >= ctx.params.length) {
      throw new LiveSqlValidationError(
        `there is no parameter $${(node.ParamRef.number ?? 1)}`
      );
    }
    return liveParamValue(ctx.params[idx]);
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
    if (
      inner !== null &&
      inner !== undefined &&
      node.TypeCast.arg &&
      isTextTypeName(node.TypeCast.typeName) &&
      isJsonTypedExpr(node.TypeCast.arg, ctx.layout)
    ) {
      // A JSON document cast to text is its JSON text: an array is `[1, 2]`, not the
      // `{1,2}` of an SQL array, and a string keeps its quotes.
      return castSqlValue(jsonbText(inner), node.TypeCast.typeName);
    }
    if (
      inner !== null &&
      inner !== undefined &&
      node.TypeCast.arg &&
      isJsonTypedExpr(node, ctx.layout) &&
      isJsonTypedExpr(node.TypeCast.arg, ctx.layout)
    ) {
      // json to jsonb (or back) is the same document, whatever it holds: an array is not
      // an SQL array here, and a string is not JSON text to parse again.
      return inner;
    }
    if (
      inner !== null &&
      inner !== undefined &&
      node.TypeCast.arg &&
      node.TypeCast.typeName &&
      isJsonTypedExpr(node.TypeCast.arg, ctx.layout)
    ) {
      // jsonb to a number or boolean: only a JSON number or boolean converts, and a number
      // goes through numeric (2.5 is 3 as an integer, not the 2 a float8 gives).
      const tn = node.TypeCast.typeName;
      const names = extractStringList(tn.names).map((n) => n.toLowerCase());
      return castJsonbValue(
        inner,
        names[names.length - 1] ?? "",
        typeModifiers(tn),
        Boolean(tn.arrayBounds && tn.arrayBounds.length > 0),
        isJsonTextTypedExpr(node.TypeCast.arg, ctx.layout)
      );
    }
    const printed = printedScalarTypeOf(node.TypeCast.arg, ctx.layout);
    if (printed !== undefined && node.TypeCast.typeName) {
      const converted = castPrintedValue(inner, printed, node.TypeCast.typeName);
      if (converted !== undefined) return converted.value;
    }
    return castSqlValue(inner, node.TypeCast.typeName);
  }

  if ("CollateClause" in node && node.CollateClause) {
    const name = collationName(node.CollateClause);
    const lower = name.toLowerCase();
    if (!COLLATIONS_BY_CODE_POINT.has(lower) && lower !== "default") {
      throw new LiveSqlValidationError(
        `COLLATE "${name}" is not supported in live queries: electric-ts orders text by code point, which is what COLLATE "C" does`
      );
    }
    return evalSqlExpr(node.CollateClause.arg, tuple, ctx);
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
        const candidate = readAsOperandOf(evalSqlExpr(cw.expr, tuple, ctx), cw.expr, node.CaseExpr.arg, ctx.layout);
        const switched = readAsOperandOf(switchVal, node.CaseExpr.arg, cw.expr, ctx.layout);
        const eq =
          node.CaseExpr.arg && cw.expr
            ? jsonbComparison("=", switched, candidate, node.CaseExpr.arg, cw.expr, ctx)
            : undefined;
        if ((eq === undefined ? sqlCompareTriBool("=", switched, candidate) : eq) === true) {
          return toBranchType(evalSqlExpr(cw.result, tuple, ctx), node, ctx.layout, cw.result);
        }
      } else {
        if (evalSqlPredicate(cw.expr, tuple, ctx)) {
          return toBranchType(evalSqlExpr(cw.result, tuple, ctx), node, ctx.layout, cw.result);
        }
      }
    }
    return node.CaseExpr.defresult
      ? toBranchType(evalSqlExpr(node.CaseExpr.defresult, tuple, ctx), node, ctx.layout, node.CaseExpr.defresult)
      : null;
  }

  if ("CoalesceExpr" in node && node.CoalesceExpr) {
    for (const arg of node.CoalesceExpr.args ?? []) {
      const v = evalSqlExpr(arg, tuple, ctx);
      if (v !== null && v !== undefined) return toBranchType(v, node, ctx.layout, arg);
    }
    return null;
  }

  if ("MinMaxExpr" in node && node.MinMaxExpr) {
    const isLeast = node.MinMaxExpr.op === "IS_LEAST";
    // Every argument is converted to the common type before any two are compared:
    // `greatest(2, '10.0', 0.0)` compares three numerics, not the text '10.0' with 2.
    const commonType = branchTypeOf(node, ctx.layout);
    // Beside a uuid, time, bytea, interval or boolean argument a quoted one is a value of that
    // type, read before it is compared: `greatest(tm, '9:05')` compares two times, not two texts.
    const printedType = inputFormTypeOf(node, ctx.layout) ?? intervalOrBoolTypeOf(node, ctx.layout);
    let best: unknown = null;
    for (const arg of node.MinMaxExpr.args ?? []) {
      let v = widenToStaticType(evalSqlExpr(arg, tuple, ctx), commonType);
      if (v === null || v === undefined) continue;
      if (typeof v === "string" && printedType !== undefined && isUntypedOperand(arg, ctx.layout)) {
        v = readConstantInput(v, printedType);
      }
      if (best === null) {
        best = v;
      } else {
        checkTextOrder(v, best, ctx, node, "GREATEST/LEAST");
        const cmp = sqlCompareNonNull(v, best);
        if ((isLeast && cmp < 0) || (!isLeast && cmp > 0)) {
          best = v;
        }
      }
    }
    return toBranchType(best, node, ctx.layout);
  }

  if ("RowExpr" in node && node.RowExpr) {
    const elems = (node.RowExpr.args ?? []).map((a) => evalSqlExpr(a, tuple, ctx));
    return new SqlRowTuple(elems);
  }

  if ("A_ArrayExpr" in node && node.A_ArrayExpr) {
    const elementNodes = node.A_ArrayExpr.elements ?? [];
    const elements = elementNodes.map((e) => evalSqlExpr(e, tuple, ctx));
    if (arrayOfArraysIsEmpty(elementNodes, elements, ctx.layout)) return [];
    chargeBuiltValue(approxValueBytes(elements), "ARRAY[]");
    // The elements of an array have one type: `ARRAY[1, 0.5]` is a numeric array, and so is
    // `ARRAY[[1, 2], [3, 0.5]]`. A quoted element beside a uuid, time or bytea one is a value
    // of that type: `ARRAY[tm, '17:00']` holds 17:00:00.
    const printedType = inputFormTypeOf(node, ctx.layout);
    if (printedType !== undefined && printedType.endsWith("[]")) {
      return readUntypedAs(elements, node, printedType, ctx.layout);
    }
    // The same beside an interval or a boolean element.
    const siblingType = siblingConstantTypeName(elementNodes, elements, ctx.layout);
    if (siblingType !== undefined) {
      for (let i = 0; i < elements.length; i++) {
        const el: unknown = elements[i];
        if (typeof el === "string" && isUntypedOperand(elementNodes[i]!, ctx.layout)) {
          elements[i] = readConstantInput(el, siblingType);
        }
      }
      return elements;
    }
    let type = staticArrayElementType(node, ctx.layout);
    if (type === undefined) {
      // Not known before the row is read: the widest number among the values, if all are numbers.
      type = "unknown";
      let allNumbers = true;
      mapArrayLiteral(elementNodes, elements, (el) => {
        if (el === null || el === undefined) return el;
        if (!isSqlNumber(el)) allNumbers = false;
        else {
          const t = runtimeStaticType(el);
          if (type === "unknown" || NUMBER_TYPE_RANK[t]! > NUMBER_TYPE_RANK[type as string]!) type = t;
        }
        return el;
      });
      if (!allNumbers) return elements;
    }
    // A row that is an array itself (`ARRAY[ia, na]`) is widened element by element.
    const widen = (el: unknown): unknown => (Array.isArray(el) ? el.map(widen) : widenToStaticType(el, type));
    return isNumberStaticType(type) || isTemporalStaticType(type) ? mapArrayLiteral(elementNodes, elements, widen) : elements;
  }

  if ("A_Indirection" in node && node.A_Indirection) {
    const argNode = node.A_Indirection.arg;
    let cur = evalSqlExpr(argNode, tuple, ctx);
    // A JSON array and an SQL array are both JS arrays, and they are subscripted differently
    // (jsonb from 0 and by key, arrays from 1), so the expression's type decides.
    let isJson = argNode ? isJsonTypedExpr(argNode, ctx.layout) : false;
    if (isJson && argNode && isJsonTextTypedExpr(argNode, ctx.layout)) {
      throw new LiveSqlValidationError(
        "cannot subscript type json because it does not support subscripting"
      );
    }
    for (const ind of node.A_Indirection.indirection ?? []) {
      if ("A_Indices" in ind && ind.A_Indices) {
        if (isJson || (isJsonContainer(cur) && !Array.isArray(cur))) {
          // jsonb subscripting: `j['a'][0]` reads what `j #> '{a,0}'` reads.
          if (ind.A_Indices.is_slice) {
            throw new LiveSqlValidationError("jsonb subscript does not support slices");
          }
          isJson = true;
          const sub = evalSqlExpr(ind.A_Indices.uidx, tuple, ctx);
          if (cur === null || cur === undefined) continue;
          if (sub === null || sub === undefined) {
            cur = null;
            continue;
          }
          if (sub instanceof SqlFloat || sub instanceof PgNumeric || typeof sub === "boolean") {
            throw new LiveSqlValidationError("a jsonb subscript must be an integer or text");
          }
          cur = evalBinaryOperator("#>", cur, [sqlValueToText(sub)]) ?? null;
          continue;
        }
        if (cur === null || cur === undefined) continue;
        if (!Array.isArray(cur)) {
          throw new LiveSqlValidationError(
            "cannot subscript a value that is not an array or a jsonb document"
          );
        }
        if (ind.A_Indices.is_slice) {
          const lo = ind.A_Indices.lidx
            ? toPlainNumber(evalSqlExpr(ind.A_Indices.lidx, tuple, ctx))
            : 1;
          const hi = ind.A_Indices.uidx
            ? toPlainNumber(evalSqlExpr(ind.A_Indices.uidx, tuple, ctx))
            : cur.length;
          if (Number.isNaN(lo) || Number.isNaN(hi)) return null;
          // Postgres 1-based inclusive slice [lo..hi]
          cur = cur.slice(Math.max(0, lo - 1), Math.max(0, hi));
        } else {
          const idx1 = toPlainNumber(evalSqlExpr(ind.A_Indices.uidx, tuple, ctx));
          if (Number.isNaN(idx1) || idx1 < 1 || idx1 > cur.length) {
            cur = null;
          } else {
            cur = cur[idx1 - 1] ?? null;
          }
        }
      } else if ("String" in ind) {
        const field = extractPgString(ind) ?? "";
        if (isJson) {
          throw new LiveSqlValidationError(
            `column notation .${field} applied to type jsonb, which is not a composite type`
          );
        }
        if (cur === null || cur === undefined) continue;
        if (cur instanceof SqlRowTuple) {
          // The fields of ROW(a, b) are named f1, f2, ...
          const m = /^f([1-9]\d*)$/.exec(field);
          const position = m ? Number(m[1]) : 0;
          if (position < 1 || position > cur.elements.length) {
            throw new LiveSqlValidationError(
              `could not identify column "${field}" in record data type`
            );
          }
          cur = cur.elements[position - 1] ?? null;
        } else if (isJsonContainer(cur) && !Array.isArray(cur)) {
          cur = getOwn(cur as Record<string, unknown>, field) ?? null;
        } else {
          throw new LiveSqlValidationError(
            `column notation .${field} applied to a value that is not a row`
          );
        }
      } else {
        throw new LiveSqlValidationError(
          "Unsupported expression in live SQL: .* on a computed row value"
        );
      }
    }
    return cur ?? null;
  }

  if ("FuncCall" in node && node.FuncCall) {
    return evalScalarFuncCall(node.FuncCall, tuple, ctx);
  }

  if ("NullIf" in node && node.NullIf) {
    const args = (node.NullIf as { args?: Node[] }).args ?? [];
    const a = evalSqlExpr(args[0], tuple, ctx);
    const b = evalSqlExpr(args[1], tuple, ctx);
    return sqlCompareTriBool("=", a, b) === true ? null : nullifResult(a, b, args[0], args[1], ctx.layout);
  }

  if ("SubLink" in node && node.SubLink) {
    throw new LiveSqlValidationError(
      "Internal planner error: unlowered SubLink reached scalar evaluator"
    );
  }

  // An expression the evaluator has no rules for (CURRENT_DATE, XML, ...): refusing it is the
  // only answer that cannot differ from what Postgres would give.
  throw new LiveSqlValidationError(
    `Unsupported expression in live SQL: ${describeNodeKind(node)}`
  );
}

function describeNodeKind(node: Node): string {
  const kind = Object.keys(node)[0] ?? "unknown";
  if (kind === "SQLValueFunction") {
    return "CURRENT_DATE, CURRENT_TIMESTAMP and similar clock or session values (a live result cannot follow the clock)";
  }
  return kind;
}

// -------------------------------------------------------------------------------------------
// Text ordering
//
// Text is compared by code point here. Postgres compares it in a collation, and only the
// "C"-style ones order by code point. Equality is the same in every deterministic collation,
// so only ordering (<, >, BETWEEN, min/max, ORDER BY with LIMIT, ...) is checked: when the
// collation that Postgres would use is known and is not one of those, the query is refused.

type CollationDerivation =
  /**
   * An explicit COLLATE: a code-point collation, or `COLLATE "default"`, which names the
   * database's collation whatever the collation of the column it is put on.
   */
  | { kind: "explicit"; databaseDefault?: boolean }
  /** A type whose text form does not order like its values (an enum, inet, ...). */
  | { kind: "refused"; typeName: string }
  /** A text column with this collation. */
  | { kind: "implicit"; collation: PgCollationInfo }
  /** Computed text: the database's default collation. */
  | { kind: "default" }
  /** A type without a collation whose text form orders like its values (uuid, bytea). */
  | { kind: "bytes" }
  /** A constant or parameter: takes the collation of what it is compared with. */
  | { kind: "none" };

const DERIVATION_PRIORITY = ["explicit", "refused", "implicit", "default", "bytes", "none"] as const;

const collationDerivationCache = new WeakMap<
  object,
  { layout: RowLayout; result: CollationDerivation }
>();

function combineDerivations(parts: readonly CollationDerivation[]): CollationDerivation {
  let best: CollationDerivation = { kind: "none" };
  for (const part of parts) {
    const rank = DERIVATION_PRIORITY.indexOf(part.kind);
    const bestRank = DERIVATION_PRIORITY.indexOf(best.kind);
    if (rank < bestRank) best = part;
    else if (part.kind === "explicit" && best.kind === "explicit" && part.databaseDefault) {
      // Two different explicit collations are an error in Postgres; keep the one that may refuse.
      best = part;
    } else if (
      part.kind === "implicit" &&
      best.kind === "implicit" &&
      best.collation.byteOrder &&
      !part.collation.byteOrder
    ) {
      // Two different column collations are an error in Postgres; keep the one that refuses.
      best = part;
    }
  }
  return best;
}

function childExpressionNodes(node: Node): Node[] {
  const out: Node[] = [];
  const isNode = (value: unknown): value is Node => {
    if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
    const keys = Object.keys(value);
    return keys.length === 1 && /^[A-Z]/.test(keys[0]!);
  };
  const body = (node as Record<string, unknown>)[Object.keys(node)[0] ?? ""];
  if (body === null || typeof body !== "object") return out;
  for (const [key, value] of Object.entries(body as Record<string, unknown>)) {
    if (key === "typeName" || key === "over" || key === "funcname" || key === "name") continue;
    if (Array.isArray(value)) {
      for (const item of value) if (isNode(item)) out.push(item);
    } else if (isNode(value)) out.push(value);
  }
  return out;
}

const TEXT_TYPE_NAMES = new Set(["text", "varchar", "bpchar", "char", "name", "character varying", "character"]);
/** Types whose values never reach a text comparison, or whose text orders like the value. */
const BYTEWISE_TYPE_NAMES = new Set([
  "bool",
  "boolean",
  "int2",
  "int4",
  "int8",
  "smallint",
  "int",
  "integer",
  "bigint",
  "oid",
  "numeric",
  "decimal",
  "float4",
  "float8",
  "real",
  "date",
  "timestamp",
  "timestamptz",
  "interval",
  "uuid",
  "json",
  "jsonb",
  "bytea",
  "time",
  "bit",
  "varbit",
  "macaddr",
]);

/** The ordering rule of a type held as the text Postgres prints; undefined for other types. */
function printedTypeDerivation(typeName: string | undefined): CollationDerivation | undefined {
  const printed = constantInputTypeName(typeName);
  if (printed === undefined || printed.endsWith("[]")) return undefined;
  return BYTEWISE_TYPE_NAMES.has(printed) ? { kind: "bytes" } : { kind: "refused", typeName: printed };
}

function lastTypeName(typeName: TypeName | undefined): string | undefined {
  if (!typeName) return undefined;
  const names = extractStringList(typeName.names);
  return names[names.length - 1]?.toLowerCase();
}

/** The collation Postgres would derive for the text value of an expression. */
function deriveCollation(node: Node | undefined, layout: RowLayout): CollationDerivation {
  if (!node) return { kind: "none" };
  const cached = collationDerivationCache.get(node);
  if (cached && cached.layout === layout) return cached.result;
  let result: CollationDerivation;
  if ("CollateClause" in node && node.CollateClause) {
    result =
      collationName(node.CollateClause).toLowerCase() === "default"
        ? { kind: "explicit", databaseDefault: true }
        : { kind: "explicit" };
  } else if (("A_Const" in node && node.A_Const) || ("ParamRef" in node && node.ParamRef)) {
    result = { kind: "none" };
  } else if ("ColumnRef" in node && node.ColumnRef) {
    const fields = node.ColumnRef.fields ?? [];
    const colName = extractPgString(fields[fields.length - 1]);
    const qualifier =
      fields.length >= 2 ? (extractPgString(fields[fields.length - 2]) ?? undefined) : undefined;
    result = { kind: "default" };
    if (colName !== null) {
      let scope: RowLayout | undefined = layout;
      const res = layout.resolve(qualifier, colName);
      if (res.kind === "outer") {
        for (let i = 0; i < res.outerDepth && scope; i++) scope = scope.parent;
      }
      const slot =
        res.kind === "local" || res.kind === "outer" ? scope?.slots[res.index] : undefined;
      // An array column orders by its elements, so it takes its element type's rule.
      const typeName = slot?.typeName?.toLowerCase().replace(/(?:\[\])+$/, "");
      if (slot?.collation) result = { kind: "implicit", collation: slot.collation };
      else if (typeName && BYTEWISE_TYPE_NAMES.has(typeName)) result = { kind: "bytes" };
      else if (typeName && !TEXT_TYPE_NAMES.has(typeName)) result = { kind: "refused", typeName };
    }
  } else if ("TypeCast" in node && node.TypeCast) {
    const target = lastTypeName(node.TypeCast.typeName);
    if (target && TEXT_TYPE_NAMES.has(target)) {
      // A cast to text keeps the collation of text it is given; anything else cast to text
      // has the default collation.
      const inner = deriveCollation(node.TypeCast.arg, layout);
      result = inner.kind === "explicit" || inner.kind === "implicit" ? inner : { kind: "default" };
    } else {
      result = target && BYTEWISE_TYPE_NAMES.has(target) ? { kind: "bytes" } : (printedTypeDerivation(target) ?? { kind: "default" });
    }
  } else if ("SubLink" in node) {
    result = { kind: "default" };
  } else if (printedScalarTypeOf(node, layout) !== undefined) {
    // A computed time, bytea value or bit string (`tm + interval '1 hour'`, `by || by`)
    // orders as a column of its type does.
    result = printedTypeDerivation(printedScalarTypeOf(node, layout))!;
  } else {
    let children = childExpressionNodes(node);
    if ("CaseExpr" in node && node.CaseExpr) {
      // Only the results give a CASE its collation, not the conditions.
      children = [];
      for (const when of node.CaseExpr.args ?? []) {
        if ("CaseWhen" in when && when.CaseWhen?.result) children.push(when.CaseWhen.result);
      }
      if (node.CaseExpr.defresult) children.push(node.CaseExpr.defresult);
    }
    const combined = combineDerivations(children.map((child) => deriveCollation(child, layout)));
    // Text computed from inputs without a collation has the default collation.
    result = combined.kind === "none" || combined.kind === "bytes" ? { kind: "default" } : combined;
  }
  collationDerivationCache.set(node, { layout, result });
  return result;
}

function refuseTextOrder(collation: PgCollationInfo, what: string): never {
  throw new LiveSqlValidationError(
    `${what} on text uses collation "${collation.name}", which electric-ts can't evaluate the way Postgres does. ` +
      `Only the "C" collation is supported for text ordering; add COLLATE "C" to the expression, give the column COLLATE "C" ` +
      `(or create the database with LC_COLLATE 'C'), or order by a non-text column.`
  );
}

/**
 * Refuses an ordering of text whose collation is known not to order by code point. `nodes`
 * are the expressions whose values are being ordered.
 */
export function checkTextOrderForNodes(
  ctx: EvalContext,
  nodes: readonly (Node | undefined)[],
  what: string
): void {
  const policy = ctx.textOrder;
  if (!policy) return;
  const combined = combineDerivations(nodes.map((n) => deriveCollation(n, ctx.layout)));
  if ((combined.kind === "explicit" && !combined.databaseDefault) || combined.kind === "bytes") return;
  if (combined.kind === "refused") {
    throw new LiveSqlValidationError(
      `${what} on values of type "${combined.typeName}" is not supported in live queries: electric-ts would order them as text, and Postgres does not`
    );
  }
  if (combined.kind === "implicit") {
    if (!combined.collation.byteOrder) refuseTextOrder(combined.collation, what);
    return;
  }
  const fallback = policy.databaseDefault;
  if (fallback && !fallback.byteOrder) refuseTextOrder(fallback, what);
}

/** `checkTextOrderForNodes` for one comparison, run only when both values are text. */
function checkTextOrder(
  a: unknown,
  b: unknown,
  ctx: EvalContext,
  node: Node | undefined,
  what: string,
  other?: Node
): void {
  if (typeof a !== "string" || typeof b !== "string" || !ctx.textOrder) return;
  checkTextOrderForNodes(ctx, other ? [node, other] : childOperandNodes(node), what);
}

function childOperandNodes(node: Node | undefined): Node[] {
  return node ? childExpressionNodes(node) : [];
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

  let lhs = evalSqlExpr(subLink.testexpr, tuple, ctx);
  if (typeof lhs === "string" && subLink.testexpr && isUntypedOperand(subLink.testexpr, ctx.layout)) {
    // `'A0EE...' IN (SELECT u ...)`: the constant is a value of the subquery column's type.
    const typeName = constantInputTypeName(sublinkColumnTypeNames.get(subLink));
    if (typeName !== undefined) lhs = readConstantInput(lhs, typeName);
  }
  const rawOp = extractQualifiedNameLast(subLink.operName) || "=";
  const op = normalizeComparisonOp(rawOp);
  checkArrayOperandTypes(rawOp, subLink.testexpr, undefined, ctx.layout, sublinkColumnTypeNames.get(subLink));

  // Fast O(1) path for non-tuple scalar `IN` / `= ANY`
  if (
    !isAll &&
    op === "=" &&
    !(lhs instanceof SqlRowTuple)
  ) {
    if (lhs === null || lhs === undefined) {
      return null;
    }
    if (setHasEqual(setVal, lhs)) {
      return true;
    }
    return setVal.hasNullScalar ? null : false;
  }

  let sawNull = false;
  for (const rhs of setVal.distinctValues) {
    if (op && isOrderingOp(op)) {
      checkOrderedOperands(lhs, rhs, ctx, [subLink.testexpr], `"${rawOp}"`);
    }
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

type SublinkSet = Extract<SublinkRuntimeValue, { kind: "set" }>;

/** Per set of subquery values: whether it holds floats, and its keys as double precision. */
const sublinkSetFloat8 = new WeakMap<SublinkSet, { hasFloat: boolean; hasExact: boolean; keys?: Set<string> }>();

/**
 * `lhs = ANY (the set)`, by key. A number is looked up by its own key, except where one side
 * is a float and the other is not: Postgres then compares both as double precision, so the
 * lookup is by the double of each.
 */
function setHasEqual(setVal: SublinkSet, lhs: unknown): boolean {
  if (!isSqlNumber(lhs)) return setVal.exactKeys.has(canonicalValueKey(lhs));
  let info = sublinkSetFloat8.get(setVal);
  if (!info) {
    info = { hasFloat: false, hasExact: false };
    for (const v of setVal.distinctValues) {
      if (v instanceof SqlFloat) info.hasFloat = true;
      else if (isSqlNumber(v)) info.hasExact = true;
    }
    sublinkSetFloat8.set(setVal, info);
  }
  const lhsIsFloat = lhs instanceof SqlFloat;
  if (lhsIsFloat ? !info.hasExact : !info.hasFloat) {
    return setVal.exactKeys.has(canonicalValueKey(lhs));
  }
  if (!info.keys) {
    info.keys = new Set<string>();
    for (const v of setVal.distinctValues) {
      if (v !== null && v !== undefined) info.keys.add(equalityKey(v, true));
    }
  }
  return info.keys.has(equalityKey(lhs, true));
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

function isOrderingOp(op: string): boolean {
  return op === "<" || op === "<=" || op === ">" || op === ">=";
}

function holdsText(v: unknown): boolean {
  if (typeof v === "string") return true;
  if (v instanceof SqlRowTuple) return v.elements.some(holdsText);
  return Array.isArray(v) && v.some(holdsText);
}

/** Refuses an ordering comparison of two text values (or rows/arrays holding text) under a collation that is not by code point. */
function checkOrderedOperands(
  l: unknown,
  r: unknown,
  ctx: EvalContext,
  nodes: readonly (Node | undefined)[],
  what: string
): void {
  if (!ctx.textOrder || !holdsText(l) || !holdsText(r)) return;
  checkTextOrderForNodes(ctx, nodes, what);
}

const staticInt2Cache = new WeakMap<object, { layout: RowLayout; result: boolean }>();

/**
 * Whether an expression is known to be a smallint: a smallint column, a cast to smallint, or
 * arithmetic on two of them. Run-time integers do not say whether they are int2 or int4, and
 * the difference only matters for the range of the result.
 */
function isStaticInt2(node: Node | undefined, layout: RowLayout): boolean {
  if (!node) return false;
  const cached = staticInt2Cache.get(node);
  if (cached && cached.layout === layout) return cached.result;
  let result = false;
  if ("TypeCast" in node && node.TypeCast?.typeName) {
    const tn = node.TypeCast.typeName;
    const names = extractStringList(tn.names).map((n) => n.toLowerCase());
    const base = names[names.length - 1];
    result = (base === "int2" || base === "smallint") && !(tn.arrayBounds && tn.arrayBounds.length > 0);
  } else if ("ColumnRef" in node && node.ColumnRef) {
    const fields = node.ColumnRef.fields ?? [];
    const colName = extractPgString(fields[fields.length - 1]);
    const qualifier =
      fields.length >= 2 ? (extractPgString(fields[fields.length - 2]) ?? undefined) : undefined;
    if (colName !== null) {
      const res = layout.resolve(qualifier, colName);
      result = (res.kind === "local" || res.kind === "outer") && res.typeName === "int2";
    }
  } else if ("A_Expr" in node && node.A_Expr && node.A_Expr.kind === "AEXPR_OP") {
    const op = extractQualifiedNameLast(node.A_Expr.name);
    if (["+", "-", "*", "/", "%", "&", "|", "#"].includes(op)) {
      result =
        isStaticInt2(node.A_Expr.rexpr, layout) &&
        (!node.A_Expr.lexpr || isStaticInt2(node.A_Expr.lexpr, layout));
    }
  } else {
    // What hands a smallint on, or picks among smallints: `max(sm)`, `bit_or(sm)`,
    // `coalesce(sm, sm)`, and a grouped expression read from its slot.
    result = staticTypeOf(node, layout) === "int2";
  }
  staticInt2Cache.set(node, { layout, result });
  return result;
}

/**
 * The type Postgres gives an expression, as far as the engine can tell before any row is
 * read. Values carry their own type at run time, so this is only needed where Postgres
 * decides one type for several branches (COALESCE, CASE, GREATEST, LEAST): there the value
 * of one branch must be converted to the type the branches have in common, also for the
 * rows on which another branch would have been taken.
 *
 *  - a number type name;
 *  - "date" (so that `date - date` is known to be an integer), "timestamp" or "timestamptz":
 *    branches of these three have the last one present in common;
 *  - "other": known, and none of the above (text, boolean, interval, array ...);
 *  - "unknown": an untyped literal or NULL, which takes the type of what it is used with;
 *  - undefined: the engine cannot tell (parameters, derived columns, most functions).
 */
type StaticType =
  | "int2" | "int4" | "int8" | "numeric" | "float4" | "float8"
  | "date" | "timestamp" | "timestamptz"
  | "other" | "unknown";

const staticTypeCache = new WeakMap<object, { layout: RowLayout; result: StaticType | undefined }>();

/** Order in which Postgres' implicit casts go: a common type is the last one present. */
const NUMBER_TYPE_RANK: Record<string, number> = { int2: 1, int4: 2, int8: 3, numeric: 4, float4: 5, float8: 6 };
/** The same for dates and timestamps: a date beside a timestamp is a timestamp. */
const TEMPORAL_TYPE_RANK: Record<string, number> = { date: 1, timestamp: 2, timestamptz: 3 };

const STATIC_TYPE_NAMES: Record<string, StaticType> = {
  int2: "int2",
  smallint: "int2",
  int4: "int4",
  int: "int4",
  integer: "int4",
  int8: "int8",
  bigint: "int8",
  numeric: "numeric",
  decimal: "numeric",
  float4: "float4",
  real: "float4",
  float8: "float8",
  "double precision": "float8",
  date: "date",
  timestamp: "timestamp",
  "timestamp without time zone": "timestamp",
  timestamptz: "timestamptz",
  "timestamp with time zone": "timestamptz",
};

const isNumberStaticType = (t: StaticType | undefined): boolean => t !== undefined && t in NUMBER_TYPE_RANK;
const isTemporalStaticType = (t: StaticType | undefined): boolean => t !== undefined && t in TEMPORAL_TYPE_RANK;

function staticTypeOfName(name: string | undefined): StaticType | undefined {
  if (!name) return undefined;
  const lower = name.toLowerCase();
  if (lower.endsWith("[]")) return "other";
  return STATIC_TYPE_NAMES[lower] ?? "other";
}

/** The type of an arithmetic operator's result, from the types of its operands. */
function staticArithmeticType(op: string, l: StaticType, r: StaticType): StaticType | undefined {
  if (l === "unknown" && r === "unknown") return undefined;
  const isStamp = (t: StaticType) => t === "timestamp" || t === "timestamptz";
  if (isStamp(l) || isStamp(r)) {
    // An interval (which is "other" here) added to or taken from a timestamp gives a
    // timestamp of the same kind; the difference of two timestamps is an interval. A quoted
    // value or NULL added to a timestamp is an interval (`ts + '1 day'`); one taken from a
    // timestamp, or that a timestamp is taken from, is a timestamp, and the result an interval.
    const isInterval = (t: StaticType) => t === "other" || t === "unknown";
    if (op === "+" && (isInterval(l) || isInterval(r))) return isStamp(l) ? l : r;
    if (op === "-" && isStamp(l) && r === "other") return l;
    return "other";
  }
  if (l === "date" || r === "date") {
    // A quoted value or NULL on the other side of a date's minus is a date.
    const isDate = (t: StaticType) => t === "date" || t === "unknown";
    if (op === "-" && isDate(l) && isDate(r)) return "int4";
    const other = l === "date" ? r : l;
    if ((op === "+" || (op === "-" && l === "date")) && (other === "int2" || other === "int4")) return "date";
    // A date and an interval or a time give a timestamp.
    if ((op === "+" || (op === "-" && l === "date")) && other === "other") return "timestamp";
    return "other";
  }
  if (l === "other" || r === "other") return "other";
  const lt = l === "unknown" ? r : l;
  const rt = r === "unknown" ? l : r;
  const isFloat = (t: StaticType) => t === "float4" || t === "float8";
  // `^` exists for double precision and for numeric only: a float on either side picks the
  // double precision one (also beside a numeric), two integers do too.
  if (op === "^") return !isFloat(lt) && !isFloat(rt) && (lt === "numeric" || rt === "numeric") ? "numeric" : "float8";
  if (isFloat(lt) || isFloat(rt)) return lt === "float4" && rt === "float4" ? "float4" : "float8";
  return NUMBER_TYPE_RANK[lt]! >= NUMBER_TYPE_RANK[rt]! ? lt : rt;
}

/** The common type of the branches of a COALESCE, CASE, GREATEST or LEAST. */
function staticCommonType(
  nodes: Array<Node | undefined>,
  layout: RowLayout,
  skipUntyped = false
): StaticType | undefined {
  let common: StaticType = "unknown";
  for (const node of nodes) {
    // An untyped bind parameter takes its type from the other branches.
    const t = node ? staticTypeOf(node, layout) : "unknown";
    if (t === undefined && node && "ParamRef" in node) continue;
    if (t === undefined && skipUntyped) continue;
    if (t === undefined) return undefined;
    if (t === "unknown" || t === common) continue;
    if (common === "unknown") common = t;
    else if (isNumberStaticType(t) && isNumberStaticType(common)) {
      if (NUMBER_TYPE_RANK[t]! > NUMBER_TYPE_RANK[common]!) common = t;
    } else if (isTemporalStaticType(t) && isTemporalStaticType(common)) {
      if (TEMPORAL_TYPE_RANK[t]! > TEMPORAL_TYPE_RANK[common]!) common = t;
    } else return undefined;
  }
  return common;
}

/** Functions with a double precision and a numeric form: the argument's type picks one. */
const FLOAT_RESULT_FUNCTIONS = new Set(["sqrt", "exp", "ln", "log", "log10"]);
/** Functions Postgres has for double precision only: a numeric argument is converted. */
const FLOAT_ONLY_FUNCTIONS = new Set([
  "cbrt", "sin", "cos", "tan", "asin", "acos", "atan", "atan2", "degrees", "radians", "pi", "date_part",
  "percent_rank", "cume_dist",
]);
const INT4_RESULT_FUNCTIONS = new Set([
  "length", "char_length", "character_length", "octet_length", "bit_length", "position", "strpos", "ascii",
  "array_length", "cardinality", "ntile", "num_nulls", "num_nonnulls", "array_position",
]);
const INT8_RESULT_FUNCTIONS = new Set(["count", "row_number", "rank", "dense_rank"]);

function staticFunctionType(fn: FuncCall, layout: RowLayout): StaticType | undefined {
  const name = extractQualifiedNameLast(fn.funcname ?? []).toLowerCase();
  const args = fn.args ?? [];
  const arg = (i: number) => (args[i] ? staticTypeOf(args[i]!, layout) : undefined);
  if (INT8_RESULT_FUNCTIONS.has(name)) return "int8";
  if (INT4_RESULT_FUNCTIONS.has(name)) return "int4";
  if (name === "extract") return "numeric";
  if (FLOAT_ONLY_FUNCTIONS.has(name)) return "float8";
  if (name === "power" || name === "pow") {
    // As the `^` operator: double precision unless a numeric meets a numeric or an integer.
    const base = arg(0);
    const exponent = arg(1);
    // Two quoted values are read as double precision.
    if (base === "unknown" && exponent === "unknown") return "float8";
    return base !== undefined && exponent !== undefined ? staticArithmeticType("^", base, exponent) : undefined;
  }
  if (FLOAT_RESULT_FUNCTIONS.has(name)) {
    // sqrt(numeric), ln(numeric) ... stay numeric, and log(b, x) exists for numeric only.
    if (name === "log" && args.length === 2) return "numeric";
    const only = arg(0);
    if (args.length !== 1 || only === undefined) return undefined;
    if (only === "numeric") return "numeric";
    return only === "unknown" || isNumberStaticType(only) ? "float8" : undefined;
  }
  const first = arg(0);
  switch (name) {
    case "lag":
    case "lead":
      return args.length >= 3 ? staticCommonType([args[0], args[2]], layout) : first === "unknown" ? undefined : first;
    case "nullif": {
      const second = arg(1);
      return first !== undefined && second !== undefined ? nullifStaticType(first, second) : undefined;
    }
    case "abs":
      // abs of a quoted number is the double precision one, as for ceil and sign below.
      return first === "unknown" ? "float8" : first;
    case "min":
    case "max":
    case "first_value":
    case "last_value":
    case "nth_value":
      return first === "unknown" ? undefined : first;
    case "round":
    case "trunc":
      if (args.length >= 2) return isNumberStaticType(first) || first === "unknown" ? "numeric" : undefined;
    // fallthrough
    case "ceil":
    case "ceiling":
    case "floor":
    case "sign":
      if (first === "numeric") return "numeric";
      return isNumberStaticType(first) || first === "unknown" ? "float8" : undefined;
    case "mod": {
      // A quoted argument is of the other one's type: `mod('7', 2.0)` is the numeric mod.
      const second = arg(1);
      const fits = (t: StaticType | undefined) => t === "unknown" || isNumberStaticType(t);
      if (!first || !second || !fits(first) || !fits(second)) return undefined;
      return staticArithmeticType("%", first, second);
    }
    case "date_trunc": {
      // date_trunc(field, value): a timestamp stays one, and a date is converted to a
      // timestamp with time zone first. (Of an interval it is refused when evaluated.)
      const value = args.length === 2 ? arg(1) : undefined;
      if (value === "timestamp") return "timestamp";
      return value === "timestamptz" || value === "date" ? "timestamptz" : undefined;
    }
    case "age":
      // An interval, which added to a timestamp gives a timestamp.
      return args.length === 2 ? "other" : undefined;
    case "sum":
      if (first === "int2" || first === "int4") return "int8";
      if (first === "int8" || first === "numeric") return "numeric";
      return first === "float4" || first === "float8" ? first : undefined;
    case "avg":
      if (first === "float4" || first === "float8") return "float8";
      return isNumberStaticType(first) ? "numeric" : undefined;
    case "bit_and":
    case "bit_or":
    case "bit_xor":
      // An integer of the argument's width. (Of a bit string it is one: `inputFormTypeOf`.)
      return first === "int2" || first === "int4" || first === "int8" ? first : undefined;
    default:
      return undefined;
  }
}

/**
 * Types of nodes that are not computed where they stand: a grouped expression or an aggregate
 * is read from the slot grouping put it in, and its operands are no longer in the layout.
 */
const declaredStaticTypeNames = new WeakMap<object, string>();

const sublinkColumnTypeNames = new WeakMap<object, string>();

/** Records the type of the one column an `x IN (SELECT ...)` or `x op ANY (SELECT ...)` compares `x` with. */
export function declareSublinkColumnTypeName(subLink: object, typeName: string | undefined): void {
  if (typeName) sublinkColumnTypeNames.set(subLink, typeName);
  else sublinkColumnTypeNames.delete(subLink);
}

/** Records the type of a node whose value is read from a slot (see `sublinkSlotMap`). */
export function declareStaticTypeName(node: object, typeName: string | undefined): void {
  if (typeName) declaredStaticTypeNames.set(node, typeName);
  else declaredStaticTypeNames.delete(node);
}

function staticTypeOf(node: Node, layout: RowLayout): StaticType | undefined {
  const declared = declaredStaticTypeNames.get(node);
  if (declared !== undefined) return staticTypeOfName(declared);
  const cached = staticTypeCache.get(node);
  if (cached && cached.layout === layout) return cached.result;
  let result: StaticType | undefined;
  if ("A_Const" in node && node.A_Const) {
    const c = node.A_Const as { isnull?: boolean; ival?: unknown; fval?: { fval?: string }; sval?: unknown; boolval?: unknown };
    if (c.isnull || c.sval !== undefined) result = "unknown";
    else if (c.fval !== undefined) {
      const raw = c.fval?.fval ?? "";
      result = integerConstType(raw) ?? "numeric";
    } else if (c.boolval !== undefined) result = "other";
    else if (c.ival !== undefined) result = "int4";
  } else if ("TypeCast" in node && node.TypeCast?.typeName) {
    const tn = node.TypeCast.typeName;
    const names = extractStringList(tn.names).map((n) => n.toLowerCase());
    result = tn.arrayBounds && tn.arrayBounds.length > 0 ? "other" : staticTypeOfName(names[names.length - 1]);
  } else if ("ColumnRef" in node && node.ColumnRef) {
    const fields = node.ColumnRef.fields ?? [];
    const colName = extractPgString(fields[fields.length - 1]);
    const qualifier =
      fields.length >= 2 ? (extractPgString(fields[fields.length - 2]) ?? undefined) : undefined;
    if (colName !== null) {
      const res = layout.resolve(qualifier, colName);
      if (res.kind === "local" || res.kind === "outer") result = staticTypeOfName(res.typeName);
    }
  } else if ("A_Expr" in node && node.A_Expr) {
    const expr = node.A_Expr;
    if (expr.kind === "AEXPR_OP") {
      const op = extractQualifiedNameLast(expr.name);
      const r = expr.rexpr ? staticTypeOf(expr.rexpr, layout) : undefined;
      if (normalizeComparisonOp(op) || op === "||" || op === "~~" || op === "!~~" || op === "~~*" || op === "!~~*") {
        result = "other";
      } else if (!expr.lexpr) {
        if ((op === "-" || op === "+") && r !== "unknown") result = r;
        // `@ x` and `+ x` have the type of `x`; `@ '1'` and `+ '1'` are the float8 operators,
        // as `abs('1')` is. (`- '1'` is refused: see the prefix operators in `evalAExpr`.)
        else if (op === "+") result = "float8";
        else if (op === "@" && (r === "unknown" || isNumberStaticType(r))) result = r === "unknown" ? "float8" : r;
        else if (op === "~" && (r === "int2" || r === "int4" || r === "int8")) result = r;
      } else if (["+", "-", "*", "/", "%", "^"].includes(op)) {
        const l = staticTypeOf(expr.lexpr, layout);
        result = l !== undefined && r !== undefined ? staticArithmeticType(op, l, r) : undefined;
      } else if (["&", "|", "#", "<<", ">>"].includes(op)) {
        // Bit operators on integers: the wider operand's type, and the left one's for a shift.
        const isInt = (t: StaticType | undefined) => t === "int2" || t === "int4" || t === "int8";
        const l = staticTypeOf(expr.lexpr, layout);
        if (op === "<<" || op === ">>") result = isInt(l) ? l : undefined;
        else if (isInt(l) && isInt(r)) result = NUMBER_TYPE_RANK[l!]! >= NUMBER_TYPE_RANK[r!]! ? l : r;
        else if (isInt(l) && r === "unknown") result = l;
        else if (isInt(r) && l === "unknown") result = r;
      }
    } else if (expr.kind === "AEXPR_NULLIF") {
      const l = expr.lexpr ? staticTypeOf(expr.lexpr, layout) : undefined;
      const r = expr.rexpr ? staticTypeOf(expr.rexpr, layout) : undefined;
      result = l !== undefined && r !== undefined ? nullifStaticType(l, r) : undefined;
    } else {
      // IN, BETWEEN, LIKE, IS DISTINCT FROM ... are conditions.
      result = "other";
    }
  } else if (("BoolExpr" in node && node.BoolExpr) || ("NullTest" in node && node.NullTest) || ("BooleanTest" in node && node.BooleanTest) || ("CollateClause" in node && node.CollateClause)) {
    result = "other";
  } else if ("CoalesceExpr" in node && node.CoalesceExpr) {
    result = staticCommonType(node.CoalesceExpr.args ?? [], layout);
  } else if ("MinMaxExpr" in node && node.MinMaxExpr) {
    result = staticCommonType(node.MinMaxExpr.args ?? [], layout);
  } else if ("CaseExpr" in node && node.CaseExpr) {
    const branches: Array<Node | undefined> = [];
    for (const when of node.CaseExpr.args ?? []) {
      if ("CaseWhen" in when && when.CaseWhen) branches.push(when.CaseWhen.result);
    }
    branches.push(node.CaseExpr.defresult);
    result = staticCommonType(branches, layout);
  } else if ("FuncCall" in node && node.FuncCall) {
    result = staticFunctionType(node.FuncCall, layout);
  } else if ("A_Indirection" in node && node.A_Indirection?.arg) {
    result = staticIndirectionType(node.A_Indirection.arg, node.A_Indirection.indirection ?? [], layout);
  }
  staticTypeCache.set(node, { layout, result });
  return result;
}

/** The type of `(array)[n]`, of `(ROW(a, b)).f1`, and of a jsonb subscript. */
function staticIndirectionType(arg: Node, steps: Node[], layout: RowLayout): StaticType | undefined {
  if (steps.length === 0) return staticTypeOf(arg, layout);
  const first = steps[0]!;
  if (steps.length === 1 && "String" in first && "RowExpr" in arg && arg.RowExpr) {
    const field = /^f([1-9][0-9]*)$/.exec(extractPgString(first) ?? "");
    const element = field ? (arg.RowExpr.args ?? [])[Number(field[1]) - 1] : undefined;
    const type = element ? staticTypeOf(element, layout) : undefined;
    // A field written as an untyped literal is a text field.
    return type === "unknown" ? "other" : type;
  }
  if (!steps.every((step) => "A_Indices" in step && step.A_Indices)) return undefined;
  // A jsonb subscript gives jsonb, and a slice gives an array.
  if (isJsonTypedExpr(arg, layout)) return "other";
  if (steps.some((step) => "A_Indices" in step && step.A_Indices?.is_slice)) return "other";
  const element = staticArrayElementType(arg, layout);
  // An array of untyped literals is a text array.
  return element === "unknown" ? "other" : element;
}

const TEXT_CAST_TYPES = new Set(["text", "varchar", "bpchar", "char", "character", "name"]);

function isTextTypeName(typeName: TypeName | undefined): boolean {
  if (!typeName || (typeName.arrayBounds && typeName.arrayBounds.length > 0)) return false;
  const names = extractStringList(typeName.names).map((n) => n.toLowerCase());
  return TEXT_CAST_TYPES.has(names[names.length - 1] ?? "");
}

function isJsonTypeName(name: string | undefined): boolean {
  if (!name) return false;
  const lower = name.toLowerCase();
  return lower === "json" || lower === "jsonb";
}

/** Functions whose result is a json or jsonb value. */
const JSON_RESULT_FUNCTIONS = new Set([
  "to_json", "to_jsonb", "json_build_array", "jsonb_build_array", "json_build_object",
  "jsonb_build_object", "json_agg", "jsonb_agg", "json_object_agg", "jsonb_object_agg",
  "row_to_json", "array_to_json", "json_object", "jsonb_object", "jsonb_set", "jsonb_insert",
  "json_strip_nulls", "jsonb_strip_nulls", "json_extract_path", "jsonb_extract_path",
  "jsonb_path_query_first", "jsonb_path_query_array",
]);

/** Functions whose result is a json value, not a jsonb one. */
const PLAIN_JSON_RESULT_FUNCTIONS = new Set([
  "to_json", "json_build_array", "json_build_object", "json_agg", "json_object_agg", "row_to_json",
  "array_to_json", "json_object", "json_strip_nulls", "json_extract_path",
]);

/**
 * True when an expression the engine takes for a JSON value is a `json` one, not a `jsonb`
 * one. Postgres has no `||` for json: beside text, or a quoted literal, its text is joined.
 */
function isPlainJsonExpr(node: Node, layout: RowLayout): boolean {
  // An array of json values counts too: its elements, read with a subscript, are json.
  const isPlain = (name: string | undefined) => name?.toLowerCase().replace(/\[\]$/, "") === "json";
  const declared = declaredStaticTypeNames.get(node);
  if (declared !== undefined) return isPlain(declared);
  if ("TypeCast" in node && node.TypeCast?.typeName) {
    const names = extractStringList(node.TypeCast.typeName.names);
    return isPlain(names[names.length - 1]);
  }
  if ("ColumnRef" in node && node.ColumnRef) {
    const fields = node.ColumnRef.fields ?? [];
    const colName = extractPgString(fields[fields.length - 1]);
    const qualifier =
      fields.length >= 2 ? (extractPgString(fields[fields.length - 2]) ?? undefined) : undefined;
    if (colName === null) return false;
    const res = layout.resolve(qualifier, colName);
    return (res.kind === "local" || res.kind === "outer") && isPlain(res.typeName);
  }
  if ("A_Expr" in node && node.A_Expr) {
    // `->` and `#>` give what they read from; NULLIF gives its first argument's type, or
    // its second one's beside a quoted literal.
    const { lexpr, rexpr, kind } = node.A_Expr;
    if (kind === "AEXPR_NULLIF" && lexpr && rexpr && isUntypedOperand(lexpr, layout)) return isPlainJsonExpr(rexpr, layout);
    return lexpr !== undefined && isPlainJsonExpr(lexpr, layout);
  }
  if ("A_Indirection" in node && node.A_Indirection?.arg) return isPlainJsonExpr(node.A_Indirection.arg, layout);
  if ("A_ArrayExpr" in node && node.A_ArrayExpr) {
    return (node.A_ArrayExpr.elements ?? []).some((el) => isPlainJsonExpr(el, layout));
  }
  if ("FuncCall" in node && node.FuncCall) {
    const name = extractQualifiedNameLast(node.FuncCall.funcname)?.toLowerCase() ?? "";
    if (PLAIN_JSON_RESULT_FUNCTIONS.has(name)) return true;
    const args = node.FuncCall.args ?? [];
    const valueArgs = name === "lag" || name === "lead" ? [args[0], args[2]] : [args[0]];
    return (
      (FIRST_ARGUMENT_TYPE_FUNCTIONS.has(name) || name === "array_agg") &&
      valueArgs.some((a) => a !== undefined && isPlainJsonExpr(a, layout))
    );
  }
  if ("CoalesceExpr" in node && node.CoalesceExpr) {
    return (node.CoalesceExpr.args ?? []).some((a) => isPlainJsonExpr(a, layout));
  }
  if ("CaseExpr" in node && node.CaseExpr) {
    const branches: Array<Node | undefined> = [node.CaseExpr.defresult];
    for (const when of node.CaseExpr.args ?? []) {
      if ("CaseWhen" in when) branches.push(when.CaseWhen?.result);
    }
    return branches.some((b) => b !== undefined && isPlainJsonExpr(b, layout));
  }
  return false;
}

/**
 * True when `l || r` is the jsonb operator: one side is a jsonb value and the other is one
 * too, or a quoted literal or a parameter (which Postgres then reads as jsonb).
 */
function isJsonbConcatenation(lNode: Node, rNode: Node, layout: RowLayout): boolean {
  const isJsonb = (n: Node) => isJsonTypedExpr(n, layout) && !isPlainJsonExpr(n, layout);
  const l = isJsonb(lNode);
  const r = isJsonb(rNode);
  return (l || r) && (l || isUntypedOperand(lNode, layout)) && (r || isUntypedOperand(rNode, layout));
}

/** Window functions whose value is one of the values of their first argument. */
const FIRST_ARGUMENT_TYPE_FUNCTIONS = new Set(["first_value", "last_value", "nth_value", "lag", "lead"]);

/** True when the engine can tell that an expression is an array of json or jsonb values. */
function isJsonArrayTypedExpr(node: Node, layout: RowLayout): boolean {
  const isJsonArrayName = (name: string | undefined): boolean =>
    name !== undefined && name.endsWith("[]") && isJsonTypeName(name.slice(0, -2));
  const declared = declaredStaticTypeNames.get(node);
  if (declared !== undefined) return isJsonArrayName(declared);
  if ("TypeCast" in node && node.TypeCast?.typeName) {
    const tn = node.TypeCast.typeName;
    const names = extractStringList(tn.names);
    return Boolean(tn.arrayBounds && tn.arrayBounds.length > 0) && isJsonTypeName(names[names.length - 1]);
  }
  if ("ColumnRef" in node && node.ColumnRef) {
    const fields = node.ColumnRef.fields ?? [];
    const colName = extractPgString(fields[fields.length - 1]);
    const qualifier =
      fields.length >= 2 ? (extractPgString(fields[fields.length - 2]) ?? undefined) : undefined;
    if (colName === null) return false;
    const res = layout.resolve(qualifier, colName);
    return (res.kind === "local" || res.kind === "outer") && isJsonArrayName(res.typeName);
  }
  if ("A_ArrayExpr" in node && node.A_ArrayExpr) {
    const elements = node.A_ArrayExpr.elements ?? [];
    return elements.length > 0 && elements.every((el) => isJsonTypedExpr(el, layout));
  }
  if ("FuncCall" in node && node.FuncCall) {
    const name = extractQualifiedNameLast(node.FuncCall.funcname)?.toLowerCase() ?? "";
    const first = node.FuncCall.args?.[0];
    if (name === "array_agg") return first !== undefined && isJsonTypedExpr(first, layout);
    return FIRST_ARGUMENT_TYPE_FUNCTIONS.has(name) && first !== undefined && isJsonArrayTypedExpr(first, layout);
  }
  if ("A_Expr" in node && node.A_Expr?.kind === "AEXPR_OP" && node.A_Expr.lexpr && node.A_Expr.rexpr) {
    // `ja || jb`, `ja || ja`: what an array of JSON values is joined with stays one.
    if (extractQualifiedNameLast(node.A_Expr.name) !== "||") return false;
    return isJsonArrayTypedExpr(node.A_Expr.lexpr, layout) || isJsonArrayTypedExpr(node.A_Expr.rexpr, layout);
  }
  // `coalesce(ja, ARRAY[jb])`, `CASE WHEN ... THEN ja END`: any branch says it.
  return conditionalBranchNodes(node)?.some((branch) => branch !== undefined && isJsonArrayTypedExpr(branch, layout)) ?? false;
}

/**
 * The JSON type of an expression that is a JSON document ("json" or "jsonb") or an array of
 * them ("json[]", "jsonb[]"), so that a derived table, a CTE or a grouped query can say so
 * about its computed columns. Which of the two it is matters to the query around it: `||`
 * merges jsonb documents and joins the text of a json one.
 */
export function staticJsonTypeName(node: Node, layout: RowLayout): string | undefined {
  const isArray = !isJsonTypedExpr(node, layout);
  if (isArray && !isJsonArrayTypedExpr(node, layout)) return undefined;
  const base = isPlainJsonExpr(node, layout) ? "json" : "jsonb";
  return isArray ? `${base}[]` : base;
}

const jsonTypedCache = new WeakMap<Node, { layout: RowLayout; result: boolean }>();

/**
 * True when the engine can tell that an expression is of type json or jsonb. A JSON array
 * and an SQL array are both JS arrays at run time, so what tells them apart is the
 * expression: a json/jsonb column, a cast to one, a JSON operator or function.
 */
function isJsonTypedExpr(node: Node, layout: RowLayout): boolean {
  const declared = declaredStaticTypeNames.get(node);
  if (declared !== undefined) return isJsonTypeName(declared);
  const cached = jsonTypedCache.get(node);
  if (cached && cached.layout === layout) return cached.result;
  let result = false;
  if ("TypeCast" in node && node.TypeCast?.typeName) {
    const tn = node.TypeCast.typeName;
    const names = extractStringList(tn.names).map((n) => n.toLowerCase());
    result = !(tn.arrayBounds && tn.arrayBounds.length > 0) && isJsonTypeName(names[names.length - 1]);
  } else if ("ColumnRef" in node && node.ColumnRef) {
    const fields = node.ColumnRef.fields ?? [];
    const colName = extractPgString(fields[fields.length - 1]);
    const qualifier =
      fields.length >= 2 ? (extractPgString(fields[fields.length - 2]) ?? undefined) : undefined;
    if (colName !== null) {
      const res = layout.resolve(qualifier, colName);
      if (res.kind === "local" || res.kind === "outer") result = isJsonTypeName(res.typeName);
    }
  } else if ("A_Expr" in node && node.A_Expr?.kind === "AEXPR_OP") {
    const op = extractQualifiedNameLast(node.A_Expr.name);
    const left = node.A_Expr.lexpr ? isJsonTypedExpr(node.A_Expr.lexpr, layout) : false;
    if (op === "->" || op === "#>") result = true;
    else if (op === "-" || op === "#-") result = left;
    else if (op === "||") {
      // jsonb beside jsonb or a quoted literal; beside text, or for json, `||` gives text.
      const { lexpr, rexpr } = node.A_Expr;
      result = lexpr !== undefined && rexpr !== undefined && isJsonbConcatenation(lexpr, rexpr, layout);
    }
  } else if ("A_Expr" in node && node.A_Expr?.kind === "AEXPR_NULLIF") {
    // NULLIF returns its first argument, as it was compared: beside a jsonb second argument
    // an untyped literal is a jsonb value (`nullif('2.5', j)` is the number, not the text).
    const { lexpr, rexpr } = node.A_Expr;
    result = lexpr
      ? isJsonTypedExpr(lexpr, layout) ||
        (rexpr !== undefined && isUntypedOperand(lexpr, layout) && isJsonTypedExpr(rexpr, layout))
      : false;
  } else if ("A_Indirection" in node && node.A_Indirection?.arg) {
    // `j['a']` on a jsonb value is a jsonb value.
    result =
      (node.A_Indirection.indirection ?? []).every((ind) => "A_Indices" in ind) &&
      // ... and so is an element of an array of jsonb values.
      (isJsonTypedExpr(node.A_Indirection.arg, layout) || isJsonArrayTypedExpr(node.A_Indirection.arg, layout));
  } else if ("FuncCall" in node && node.FuncCall) {
    const name = extractQualifiedNameLast(node.FuncCall.funcname)?.toLowerCase() ?? "";
    const first = node.FuncCall.args?.[0];
    const fallback = name === "lag" || name === "lead" ? node.FuncCall.args?.[2] : undefined;
    result =
      JSON_RESULT_FUNCTIONS.has(name) ||
      (FIRST_ARGUMENT_TYPE_FUNCTIONS.has(name) && first !== undefined && isJsonTypedExpr(first, layout)) ||
      // `lag('[1]', 1, j)`: the quoted value is a document because the default is one.
      (first !== undefined && fallback !== undefined && untypedSideOfJsonPair(first, fallback, layout) === "value");
  } else if ("CoalesceExpr" in node && node.CoalesceExpr) {
    result = (node.CoalesceExpr.args ?? []).some((a) => isJsonTypedExpr(a, layout));
  } else if ("CaseExpr" in node && node.CaseExpr) {
    const branches: Node[] = [];
    for (const when of node.CaseExpr.args ?? []) {
      if ("CaseWhen" in when && when.CaseWhen?.result) branches.push(when.CaseWhen.result);
    }
    if (node.CaseExpr.defresult) branches.push(node.CaseExpr.defresult);
    result = branches.some((b) => isJsonTypedExpr(b, layout));
  }
  jsonTypedCache.set(node, { layout, result });
  return result;
}

/** The element type of an array expression, where the expression itself says it. */
function staticArrayElementType(node: Node, layout: RowLayout): StaticType | undefined {
  const elementOfName = (name: string | undefined): StaticType | undefined =>
    name !== undefined && name.endsWith("[]") ? staticTypeOfName(name.slice(0, -2)) : undefined;
  const declared = declaredStaticTypeNames.get(node);
  if (declared !== undefined) return elementOfName(declared);
  if ("A_ArrayExpr" in node && node.A_ArrayExpr) {
    // `ARRAY[[1, 2], [3, 0.5]]` has one element type for all of its rows, and so has
    // `ARRAY[ia, na]` over an integer and a numeric array.
    const leaves = arrayLiteralLeafNodes(node.A_ArrayExpr.elements ?? []);
    const rowTypes = leaves.map((leaf) => staticArrayElementType(leaf, layout));
    if (rowTypes.every((t) => t === undefined)) return staticCommonType(leaves, layout);
    // Some row is an array itself: `ARRAY[ia, ARRAY[0.5, 1.5]]`.
    let common: StaticType = "unknown";
    for (let i = 0; i < leaves.length; i++) {
      const type = rowTypes[i] ?? staticTypeOf(leaves[i]!, layout);
      if (type === undefined) return undefined;
      if (type === "unknown" || type === common) continue;
      if (common === "unknown") common = type;
      else if (isNumberStaticType(type) && isNumberStaticType(common)) {
        if (NUMBER_TYPE_RANK[type]! > NUMBER_TYPE_RANK[common]!) common = type;
      } else if (isTemporalStaticType(type) && isTemporalStaticType(common)) {
        if (TEMPORAL_TYPE_RANK[type]! > TEMPORAL_TYPE_RANK[common]!) common = type;
      } else return undefined;
    }
    return common;
  }
  if ("TypeCast" in node && node.TypeCast?.typeName) {
    const tn = node.TypeCast.typeName;
    if (!tn.arrayBounds || tn.arrayBounds.length === 0) return undefined;
    const names = extractStringList(tn.names);
    return staticTypeOfName(names[names.length - 1]);
  }
  if ("ColumnRef" in node && node.ColumnRef) {
    const fields = node.ColumnRef.fields ?? [];
    const colName = extractPgString(fields[fields.length - 1]);
    const qualifier =
      fields.length >= 2 ? (extractPgString(fields[fields.length - 2]) ?? undefined) : undefined;
    if (colName === null) return undefined;
    const res = layout.resolve(qualifier, colName);
    return res.kind === "local" || res.kind === "outer" ? elementOfName(res.typeName) : undefined;
  }
  if ("FuncCall" in node && node.FuncCall) {
    // `array_agg(a)` is an array of what `a` is.
    const name = extractQualifiedNameLast(node.FuncCall.funcname ?? []).toLowerCase();
    const args = node.FuncCall.args ?? [];
    const arg = args[0];
    if (name === "array_agg") return arg ? staticTypeOf(arg, layout) : undefined;
    // `lag(ARRAY[i], 1, ARRAY[0.5])` is a numeric array on every row: the value and the
    // default have one type. The other window value functions hand their argument on.
    if (name === "lag" || name === "lead") return commonArrayElementType([arg, args[2]], layout);
    return FIRST_ARGUMENT_TYPE_FUNCTIONS.has(name) && arg ? staticArrayElementType(arg, layout) : undefined;
  }
  if ("A_Expr" in node && node.A_Expr?.kind === "AEXPR_OP" && node.A_Expr.lexpr && node.A_Expr.rexpr) {
    if (extractQualifiedNameLast(node.A_Expr.name) !== "||") return undefined;
    // `array || array`, `array || element`, `element || array`: see `concatArrayOperands`.
    const sides = [node.A_Expr.lexpr, node.A_Expr.rexpr].map((side) => {
      const element = staticArrayElementType(side, layout);
      return { isArray: element !== undefined, type: element ?? staticTypeOf(side, layout) };
    });
    if (!sides.some((side) => side.isArray)) return undefined;
    let common: StaticType = "unknown";
    for (const { type } of sides) {
      if (type === undefined) return undefined;
      if (type === "unknown" || type === common) continue;
      if (common === "unknown") common = type;
      else if (isNumberStaticType(type) && isNumberStaticType(common)) {
        if (NUMBER_TYPE_RANK[type]! > NUMBER_TYPE_RANK[common]!) common = type;
      } else if (isTemporalStaticType(type) && isTemporalStaticType(common)) {
        if (TEMPORAL_TYPE_RANK[type]! > TEMPORAL_TYPE_RANK[common]!) common = type;
      } else return undefined;
    }
    return common;
  }
  if ("A_Expr" in node && node.A_Expr?.kind === "AEXPR_NULLIF") {
    // NULLIF returns its first argument.
    return node.A_Expr.lexpr ? staticArrayElementType(node.A_Expr.lexpr, layout) : undefined;
  }
  if ("A_Indirection" in node && node.A_Indirection?.arg) {
    // A slice of an array is an array of the same elements: `na[1:2]`.
    const steps = node.A_Indirection.indirection ?? [];
    const isSlice = steps.some((step) => "A_Indices" in step && step.A_Indices?.is_slice);
    const subscripts = steps.every((step) => "A_Indices" in step && step.A_Indices);
    return isSlice && subscripts ? staticArrayElementType(node.A_Indirection.arg, layout) : undefined;
  }
  const branches = conditionalBranchNodes(node);
  // `coalesce(ARRAY[1], ARRAY[0.5])` is a numeric array whichever branch is taken.
  return branches !== undefined ? commonArrayElementType(branches, layout) : undefined;
}

/**
 * The element type several array expressions have in common, as Postgres resolves it where
 * they meet (the branches of a COALESCE or CASE, the rows of a VALUES column): the wider of
 * the number or date/time element types. Undefined when one of them is not an array the
 * engine can type, or when the element types are of different families.
 */
function commonArrayElementType(nodes: Array<Node | undefined>, layout: RowLayout): StaticType | undefined {
  let common: StaticType = "unknown";
  let sawArray = false;
  for (const node of nodes) {
    if (!node) continue;
    const type = staticArrayElementType(node, layout);
    if (type === undefined) {
      // An untyped NULL or literal takes the type of the others.
      if (staticTypeOf(node, layout) === "unknown") continue;
      return undefined;
    }
    sawArray = true;
    if (type === "unknown" || type === common) continue;
    if (common === "unknown") common = type;
    else if (isNumberStaticType(type) && isNumberStaticType(common)) {
      if (NUMBER_TYPE_RANK[type]! > NUMBER_TYPE_RANK[common]!) common = type;
    } else if (isTemporalStaticType(type) && isTemporalStaticType(common)) {
      if (TEMPORAL_TYPE_RANK[type]! > TEMPORAL_TYPE_RANK[common]!) common = type;
    } else return undefined;
  }
  return sawArray ? common : undefined;
}

/** Postgres' names for the element types the engine knows, as its error messages print them. */
const PG_ELEMENT_TYPE_NAMES: Partial<Record<StaticType, string>> = {
  int2: "smallint", int4: "integer", int8: "bigint", numeric: "numeric", float4: "real", float8: "double precision",
  date: "date", timestamp: "timestamp without time zone", timestamptz: "timestamp with time zone",
};

const arrayPairsChecked = new WeakMap<object, { other: object | string; layout: RowLayout }>();

/**
 * Refuses `integer[] = numeric[]` as Postgres does: its comparison and containment operators
 * take two arrays of one type, and it has no cast between arrays for them (unlike COALESCE,
 * CASE and GREATEST, which convert). Only where both element types are known; `rightType`
 * is the type name of the right side where it is not an expression (a subquery's column).
 */
function checkArrayOperandTypes(
  op: string,
  lNode: Node | undefined,
  rNode: Node | undefined,
  layout: RowLayout,
  rightType?: string
): void {
  if (!lNode || (!rNode && rightType === undefined)) return;
  // Keyed by the right side where there is one: an IN list has one left side for many.
  const key = rNode ?? lNode;
  const other = rNode ? lNode : rightType!;
  const checked = arrayPairsChecked.get(key);
  if (checked && checked.other === other && checked.layout === layout) return;
  if (rNode && "RowExpr" in lNode && lNode.RowExpr && "RowExpr" in rNode && rNode.RowExpr) {
    const lFields = lNode.RowExpr.args ?? [];
    const rFields = rNode.RowExpr.args ?? [];
    if (lFields.length === rFields.length) lFields.forEach((field, i) => checkArrayOperandTypes(op, field, rFields[i], layout));
  } else {
    const l = staticArrayElementType(lNode, layout);
    const r = rNode
      ? staticArrayElementType(rNode, layout)
      : rightType!.endsWith("[]") ? staticTypeOfName(rightType!.slice(0, -2)) : undefined;
    const lName = l && PG_ELEMENT_TYPE_NAMES[l];
    const rName = r && PG_ELEMENT_TYPE_NAMES[r];
    if (lName && rName && l !== r) {
      throw new LiveSqlValidationError(`operator does not exist: ${lName}[] ${op} ${rName}[]`);
    }
  }
  arrayPairsChecked.set(key, { other, layout });
}

/**
 * `numeric[]` and the like for a computed array of numbers, dates or timestamps, so that a
 * derived table, a CTE or a UNION branch hands the column on with its element type.
 */
export function staticArrayTypeName(node: Node, layout: RowLayout): string | undefined {
  if (isJsonTypedExpr(node, layout)) return undefined;
  const element = staticArrayElementType(node, layout);
  return isNumberStaticType(element) || isTemporalStaticType(element) ? `${element}[]` : undefined;
}

/** The result expressions of a COALESCE, CASE, GREATEST or LEAST; undefined for another node. */
function conditionalBranchNodes(node: Node): Array<Node | undefined> | undefined {
  if ("CoalesceExpr" in node && node.CoalesceExpr) return node.CoalesceExpr.args ?? [];
  if ("MinMaxExpr" in node && node.MinMaxExpr) return node.MinMaxExpr.args ?? [];
  if ("CaseExpr" in node && node.CaseExpr) {
    const branches: Array<Node | undefined> = [];
    for (const when of node.CaseExpr.args ?? []) {
      if ("CaseWhen" in when && when.CaseWhen) branches.push(when.CaseWhen.result);
    }
    branches.push(node.CaseExpr.defresult);
    return branches;
  }
  return undefined;
}

/** Converts the elements of an array, through nested rows, to a wider number or date type. */
function widenArrayElements(arr: readonly unknown[], type: StaticType | undefined): unknown[] {
  return arr.map((el) => (Array.isArray(el) ? widenArrayElements(el, type) : widenToStaticType(el, type)));
}

/** The element expressions of an array literal, through the rows of a nested one. */
function arrayLiteralLeafNodes(elements: Node[]): Node[] {
  const out: Node[] = [];
  for (const el of elements) {
    if ("A_ArrayExpr" in el && el.A_ArrayExpr) out.push(...arrayLiteralLeafNodes(el.A_ArrayExpr.elements ?? []));
    else out.push(el);
  }
  return out;
}

/** Applies `fn` to each element value of an array literal, through the rows of a nested one. */
function mapArrayLiteral(nodes: Node[], values: unknown[], fn: (v: unknown) => unknown): unknown[] {
  return values.map((v, i) => {
    const el = nodes[i];
    return el && "A_ArrayExpr" in el && el.A_ArrayExpr && Array.isArray(v)
      ? mapArrayLiteral(el.A_ArrayExpr.elements ?? [], v, fn)
      : fn(v);
  });
}

const MAX_ARRAY_DIMENSIONS = 6;

/**
 * `ARRAY[a, b]` over arrays builds an array of one more dimension, by Postgres' rules: the
 * rows have the same dimensions, six dimensions are the most, and rows that are all NULL or
 * empty make the empty array (true is returned for that). A quoted row is an array written
 * as text (`ARRAY[ia, '{7,8,9}']`) and is read in place.
 */
function arrayOfArraysIsEmpty(nodes: readonly Node[], values: unknown[], layout: RowLayout): boolean {
  const isArrayNode = (n: Node) => isArrayValuedNode(n, layout);
  const first = nodes.findIndex(isArrayNode);
  if (first < 0) return false;
  // The elements of a jsonb[] can be JS arrays as well, so its dimensions are not counted.
  if (arrayLiteralLeafNodes([...nodes]).some((n) => isJsonTypedExpr(n, layout) || isJsonArrayTypedExpr(n, layout))) {
    return false;
  }
  const mismatch = () =>
    new LiveSqlValidationError("multidimensional arrays must have array expressions with matching dimensions");
  let shape: number[] | undefined;
  let anyEmpty = false;
  for (let i = 0; i < values.length; i++) {
    let v = values[i];
    if (typeof v === "string" && isUntypedOperand(nodes[i]!, layout)) {
      const typed = nodes.findIndex((n, j) => j !== i && isArrayNode(n) && !isUntypedOperand(n, layout));
      if (typed >= 0) v = values[i] = readArrayConcatConstant(v, values[typed], nodes[typed]!, layout);
    }
    const dims = sqlArrayShape(v);
    if (v === null || v === undefined || dims[0] === 0) {
      anyEmpty = true;
      continue;
    }
    if (dims.length === 0) throw mismatch();
    if (shape === undefined) {
      if (dims.length + 1 > MAX_ARRAY_DIMENSIONS) {
        throw new LiveSqlValidationError(
          `number of array dimensions (${dims.length + 1}) exceeds the maximum allowed (${MAX_ARRAY_DIMENSIONS})`
        );
      }
      shape = dims;
    } else if (dims.length !== shape.length || dims.some((n, d) => n !== shape![d])) throw mismatch();
  }
  if (!anyEmpty) return false;
  if (shape !== undefined) throw mismatch();
  return true;
}

/** The length of each dimension of an SQL array value: [2] for `{1,2}`, [2, 3] for `{{1,2,3},{4,5,6}}`. */
function sqlArrayShape(v: unknown): number[] {
  const shape: number[] = [];
  while (Array.isArray(v)) {
    shape.push(v.length);
    v = v[0];
  }
  return shape;
}

/**
 * The length of each dimension of the array `node` gave. The elements of a jsonb[] can be JS
 * arrays as well, so further dimensions are counted only where the expression says that the
 * value is an SQL array of something else; where it does not say, one dimension is counted.
 */
function sqlArrayDimensions(v: unknown[], node: Node | undefined, layout: RowLayout): number[] {
  if (node === undefined || isJsonArrayTypedExpr(node, layout)) return [v.length];
  if ("A_ArrayExpr" in node && node.A_ArrayExpr) {
    // `ARRAY[a, b]`: its rows, and the dimensions of the first row when that is an array.
    const firstNode = node.A_ArrayExpr.elements?.[0];
    const firstValue: unknown = v[0];
    const inner =
      firstNode !== undefined && Array.isArray(firstValue) && !isJsonTypedExpr(firstNode, layout)
        ? sqlArrayDimensions(firstValue, firstNode, layout)
        : [];
    return [v.length, ...(inner.length > 0 && isArrayValuedNode(firstNode!, layout) ? inner : [])];
  }
  return isSqlArrayExpr(node, layout) && !isJsonTypedExpr(node, layout) ? sqlArrayShape(v) : [v.length];
}

/** An `ARRAY[...]`, or an expression whose type says it is an SQL array. */
function isArrayValuedNode(node: Node, layout: RowLayout): boolean {
  return ("A_ArrayExpr" in node && !!node.A_ArrayExpr) || isSqlArrayExpr(node, layout);
}

/** Whether a NULL operand of `||` next to an array is an element or an array. */
function nullConcatOperandKind(node: Node, layout: RowLayout): "element" | "array" | undefined {
  // An untyped NULL beside an array is read as an array.
  if ("A_Const" in node && node.A_Const?.isnull) return "array";
  if ("TypeCast" in node && node.TypeCast?.typeName) {
    const bounds = node.TypeCast.typeName.arrayBounds;
    return bounds && bounds.length > 0 ? "array" : "element";
  }
  if (isSqlArrayExpr(node, layout)) return "array";
  if ("ColumnRef" in node && node.ColumnRef) {
    // A column that is not an array (the check above) and has a type the engine knows.
    const fields = node.ColumnRef.fields ?? [];
    const colName = extractPgString(fields[fields.length - 1]);
    const qualifier = fields.length >= 2 ? (extractPgString(fields[fields.length - 2]) ?? undefined) : undefined;
    const res = colName === null ? undefined : layout.resolve(qualifier, colName);
    if (res && (res.kind === "local" || res.kind === "outer") && res.typeName) return "element";
  }
  const type = staticTypeOf(node, layout);
  return isNumberStaticType(type) || isTemporalStaticType(type) ? "element" : undefined;
}

/**
 * `array || array`, `array || element` and `element || array`. The result has one element
 * type, the common type of both sides: `ARRAY[1] || ARRAY[0.5]` is a numeric array, so its
 * first element divides as a numeric. The type is taken from the expressions where they say
 * it, and from the values otherwise.
 */
function concatArrayOperands(
  l: unknown,
  r: unknown,
  lNode: Node,
  rNode: Node | undefined,
  layout: RowLayout
): unknown[] {
  // A jsonb value that is a JSON array is a JS array too: beside an SQL array it is an element.
  const lJson = isJsonTypedExpr(lNode, layout);
  const rJson = rNode !== undefined && isJsonTypedExpr(rNode, layout);
  const lIsArray = Array.isArray(l) && !lJson;
  const rIsArray = Array.isArray(r) && !rJson;
  // The elements of a jsonb[] can be JS arrays as well, so its dimensions are not counted.
  const jsonElements =
    lJson || rJson || isJsonArrayTypedExpr(lNode, layout) || (rNode !== undefined && isJsonArrayTypedExpr(rNode, layout));
  let out: unknown[];
  if (lIsArray && rIsArray) {
    const la = l as unknown[];
    const ra = r as unknown[];
    if (jsonElements || la.length === 0 || ra.length === 0) out = [...la, ...ra];
    else {
      // Two arrays of the same dimensions are joined; an array beside one with a dimension
      // more is one more row of it (`ARRAY[[1,2]] || ARRAY[3,4]` is `{{1,2},{3,4}}`).
      const ls = sqlArrayShape(la);
      const rs = sqlArrayShape(ra);
      const sameLengths = (a: number[], b: number[]) => a.length === b.length && a.every((n, i) => n === b[i]);
      if (sameLengths(ls.slice(1), rs.slice(1))) out = [...la, ...ra];
      else if (sameLengths(ls.slice(1), rs)) out = [...la, ra];
      else if (sameLengths(rs.slice(1), ls)) out = [la, ...ra];
      else throw new LiveSqlValidationError("cannot concatenate incompatible arrays");
    }
  } else if (lIsArray || rIsArray) {
    const arr = (lIsArray ? l : r) as unknown[];
    if (!jsonElements && Array.isArray(arr[0])) {
      throw new LiveSqlValidationError("argument must be empty or one-dimensional array");
    }
    out = lIsArray ? [...arr, r ?? null] : [l ?? null, ...arr];
  } else {
    out = Array.isArray(l) ? [...l, r ?? null] : [l ?? null, ...(r as unknown[])];
  }
  // The numbers of a jsonb value are not SQL numbers of one type.
  if (lJson || rJson) return out;
  // Numbers widen among numbers, and a date beside a timestamp becomes one.
  let common: StaticType = "unknown";
  const take = (t: StaticType): boolean => {
    const rank = isNumberStaticType(t) ? NUMBER_TYPE_RANK : isTemporalStaticType(t) ? TEMPORAL_TYPE_RANK : undefined;
    if (rank === undefined) return false;
    if (common === "unknown") common = t;
    else if (rank[common] === undefined) return false;
    else if (rank[t]! > rank[common]!) common = t;
    return true;
  };
  const sideNames: string[] = [];
  for (const [val, node] of [[l, lNode], [r, rNode]] as Array<[unknown, Node | undefined]>) {
    const declared = !node
      ? undefined
      : Array.isArray(val) ? staticArrayElementType(node, layout) : staticTypeOf(node, layout);
    if (declared !== undefined && declared !== "unknown") {
      const name = PG_ELEMENT_TYPE_NAMES[declared];
      if (name !== undefined) sideNames.push(Array.isArray(val) ? `${name}[]` : name);
      if (!take(declared)) {
        // A number beside a date or a timestamp: Postgres has no such `||`.
        if (sideNames.length === 2) {
          throw new LiveSqlValidationError(`operator does not exist: ${sideNames[0]} || ${sideNames[1]}`);
        }
        return out;
      }
      continue;
    }
    for (const el of Array.isArray(val) ? val.flat(Infinity) : [val]) {
      if (el === null || el === undefined) continue;
      if (el instanceof SqlTimestamp) {
        if (!take(el.kind)) return out;
        continue;
      }
      // A plain number with a fraction is a number of a JSON document or a parameter.
      if (!isSqlNumber(el) || (typeof el === "number" && !Number.isInteger(el))) return out;
      if (!take(runtimeStaticType(el))) return out;
    }
  }
  if (common === "unknown") return out;
  const widen = (el: unknown): unknown => (Array.isArray(el) ? el.map(widen) : widenToStaticType(el, common));
  return out.map(widen);
}

/** True for a column of type json, or a cast to json: the type that keeps its text. */
function isJsonTextTypedExpr(node: Node, layout: RowLayout): boolean {
  const declared = declaredStaticTypeNames.get(node);
  if (declared !== undefined) return declared.toLowerCase() === "json";
  if ("TypeCast" in node && node.TypeCast?.typeName) {
    const tn = node.TypeCast.typeName;
    const names = extractStringList(tn.names).map((n) => n.toLowerCase());
    return !(tn.arrayBounds && tn.arrayBounds.length > 0) && names[names.length - 1] === "json";
  }
  if ("ColumnRef" in node && node.ColumnRef) {
    const fields = node.ColumnRef.fields ?? [];
    const colName = extractPgString(fields[fields.length - 1]);
    const qualifier =
      fields.length >= 2 ? (extractPgString(fields[fields.length - 2]) ?? undefined) : undefined;
    if (colName === null) return false;
    const res = layout.resolve(qualifier, colName);
    return (res.kind === "local" || res.kind === "outer") && res.typeName?.toLowerCase() === "json";
  }
  return false;
}

/**
 * The type name of a computed output column, when the engine can tell it is a number, a
 * date or a timestamp: a derived table (`FROM (SELECT i + 0 AS x ...) q`) then hands its columns on with
 * the types Postgres gives them, as a table does.
 */
export function staticNumberTypeName(node: Node, layout: RowLayout): string | undefined {
  const type = staticTypeOf(node, layout);
  return isNumberStaticType(type) || isTemporalStaticType(type) ? type : undefined;
}

/**
 * The type name of an aggregate's result slot: as `staticNumberTypeName`, and `numeric[]` for
 * an `array_agg` over numbers, dates or timestamps, so that `(array_agg(a))[1]` has a type
 * after grouping, where `a` itself is no longer in the layout.
 */
export function staticAggregateTypeName(node: Node, layout: RowLayout): string | undefined {
  const scalar = staticNumberTypeName(node, layout);
  if (scalar !== undefined) return scalar;
  const element = staticArrayElementType(node, layout);
  if (isNumberStaticType(element) || isTemporalStaticType(element)) return `${element}[]`;
  return staticJsonTypeName(node, layout) ?? staticPrintedTypeName(node, layout) ?? intervalOrBoolTypeOf(node, layout);
}

/**
 * The type name of a computed column whose values are held as the text Postgres prints
 * (`tm + interval '1 hour'` is a time, `by || by` a bytea, `min(tm)` a time), so that what
 * is computed from it further on still knows it is not text.
 */
export function staticPrintedTypeName(node: Node, layout: RowLayout): string | undefined {
  return printedScalarTypeOf(node, layout);
}

/**
 * What `unnest(node)` hands out, as far as the expression says: the element type of its
 * array as a column type name ("float8", "uuid", "jsonb"), and whether the value is an SQL
 * array, whose dimensions unnest flattens (a jsonb[] element that is a JSON array is one
 * value). Refuses what Postgres has no unnest for: a quoted literal, a json or jsonb value,
 * a number or a date.
 */
export function staticUnnestColumn(
  node: Node,
  layout: RowLayout
): { typeName: string | undefined; flattenDepth: number; read?: (elements: unknown[]) => unknown[] } {
  const scalar = staticTypeOf(node, layout);
  if (scalar === "unknown" && !("ParamRef" in node)) {
    throw new LiveSqlValidationError("function unnest(unknown) is not unique");
  }
  const json = staticJsonTypeName(node, layout);
  if (json !== undefined) {
    if (!json.endsWith("[]")) throw new LiveSqlValidationError(`function unnest(${json}) does not exist`);
    return { typeName: json.slice(0, -2), flattenDepth: 0 };
  }
  if ("A_ArrayExpr" in node && node.A_ArrayExpr) {
    // `ARRAY[jb, '[1]']`: an array of jsonb values, each one value whatever it holds. Only
    // the dimensions the constructor itself writes are flattened.
    const leaves = arrayLiteralLeafNodes(node.A_ArrayExpr.elements ?? []);
    if (leaves.some((leaf) => isJsonTypedExpr(leaf, layout))) {
      let depth = 0;
      let first: Node | undefined = node.A_ArrayExpr.elements?.[0];
      while (first && "A_ArrayExpr" in first && first.A_ArrayExpr) {
        depth++;
        first = first.A_ArrayExpr.elements?.[0];
      }
      const plain = leaves.every((leaf) => !isJsonTypedExpr(leaf, layout) || isPlainJsonExpr(leaf, layout));
      // A quoted element beside a JSON one is kept as its text in the array (the jsonb
      // comparisons read it themselves); as a row of its own it is the document.
      const readLiterals = (nodes: Node[], values: unknown[]): unknown[] =>
        values.map((v, i) => {
          const el = nodes[i];
          if (el && "A_ArrayExpr" in el && el.A_ArrayExpr && Array.isArray(v)) {
            return readLiterals(el.A_ArrayExpr.elements ?? [], v);
          }
          return typeof v === "string" && el && isUntypedOperand(el, layout) ? castSqlScalar(v, "jsonb") : v;
        });
      const elementNodes = node.A_ArrayExpr.elements ?? [];
      return {
        typeName: plain ? "json" : "jsonb",
        flattenDepth: depth,
        read: (elements) => readLiterals(elementNodes, elements),
      };
    }
  }
  const scalarName = isNumberStaticType(scalar) || isTemporalStaticType(scalar) ? PG_ELEMENT_TYPE_NAMES[scalar!] : undefined;
  if (scalarName !== undefined && !isArrayValuedNode(node, layout)) {
    throw new LiveSqlValidationError(`function unnest(${scalarName}) does not exist`);
  }
  const flattenDepth = isArrayValuedNode(node, layout) && !isJsonArrayTypedExpr(node, layout) ? Infinity : 0;
  const inputForm = inputFormTypeOf(node, layout);
  if (inputForm !== undefined && inputForm.endsWith("[]")) return { typeName: inputForm.slice(0, -2), flattenDepth };
  const element = typedStaticName(staticArrayElementType(node, layout));
  if (element !== undefined) return { typeName: element, flattenDepth };
  // A column of another array type (`text[]`, `bool[]`, `interval[]`).
  const declared = declaredTypeNameOf(node, layout);
  if (declared !== undefined && declared.endsWith("[]")) return { typeName: declared.slice(0, -2), flattenDepth };
  if (declared !== undefined && declared.startsWith("_")) return { typeName: declared.slice(1), flattenDepth };
  return { typeName: undefined, flattenDepth };
}

/** "interval" or "bool" for a computed column the expression says is one (`i > 5`, `iv + iv`). */
export function staticIntervalOrBoolTypeName(node: Node, layout: RowLayout): string | undefined {
  return intervalOrBoolTypeOf(node, layout);
}

/** A type name, when it names a number, date or timestamp type. */
export function numberOrTimeTypeName(name: string | undefined): string | undefined {
  const type = staticTypeOfName(name);
  return isNumberStaticType(type) || isTemporalStaticType(type) ? name : undefined;
}

/**
 * Converts the value a COALESCE, CASE, GREATEST or LEAST picked to the number type its
 * branches have in common: `coalesce(i, 0.5)` is a numeric on every row, so `/ 2` after it
 * divides as numerics also where `i` was taken.
 */
function toBranchType(val: unknown, node: Node, layout: RowLayout, picked?: Node): unknown {
  if (typeof val === "string" && picked && isJsonTypedExpr(node, layout) && !isJsonTypedExpr(picked, layout)) {
    // Among json/jsonb branches an untyped literal is a document written as text:
    // `coalesce(j, '[1, 2]')` is the array, not the string "[1, 2]".
    return castSqlScalar(val, "jsonb", []);
  }
  if (typeof val === "string" && picked && isUntypedOperand(picked, layout)) {
    // Among uuid, time, bytea, interval or boolean branches an untyped literal is a value
    // of that type: `coalesce(flag, 'yes')` is true.
    const typeName = inputFormTypeOf(node, layout) ?? intervalOrBoolTypeOf(node, layout);
    if (typeName !== undefined) {
      const read = readConstantInput(val, typeName);
      if (!Array.isArray(read)) return read;
      val = read;
    }
  }
  if (Array.isArray(val)) {
    // An array picked among arrays of other element types: `coalesce(ARRAY[1], ARRAY[0.5])`
    // is a numeric array also where the integer array is taken. A jsonb array is a JS array
    // too; its numbers are not SQL numbers of one type.
    if (isJsonTypedExpr(node, layout)) return val;
    const element = staticArrayElementType(node, layout);
    return isNumberStaticType(element) || isTemporalStaticType(element) ? widenArrayElements(val, element) : val;
  }
  return widenToStaticType(val, branchTypeOf(node, layout));
}

const typedBranchesCache = new WeakMap<Node, { layout: RowLayout; result: StaticType | undefined }>();

/**
 * The type a COALESCE, CASE, GREATEST or LEAST converts its branches to. Where the engine
 * cannot tell the type of one branch (a function it has no result type for, a column of a
 * recursive CTE), this is the common type of the branches it can tell: in
 * `coalesce(n, 0.5)` a value of `n` is then still made a numeric. The result is too narrow
 * only when the branch without a type is wider than every other one.
 */
function branchTypeOf(node: Node, layout: RowLayout): StaticType | undefined {
  const whole = staticTypeOf(node, layout);
  if (whole !== undefined) return whole;
  const cached = typedBranchesCache.get(node);
  if (cached && cached.layout === layout) return cached.result;
  const branches = conditionalBranchNodes(node) ?? [];
  const partial = staticCommonType(branches, layout, true);
  // With no typed branch at all there is nothing to convert to: an untyped literal stays text.
  const result = isNumberStaticType(partial) || isTemporalStaticType(partial) ? partial : undefined;
  typedBranchesCache.set(node, { layout, result });
  return result;
}

/** The number type a value has at run time ("unknown" for a string, which may be untyped). */
function runtimeStaticType(val: unknown): StaticType {
  if (typeof val === "string") return "unknown";
  if (typeof val === "number") return Number.isInteger(val) ? "int4" : "float8";
  if (typeof val === "bigint") return "int8";
  if (val instanceof PgNumeric) return "numeric";
  if (val instanceof SqlFloat) return val.single ? "float4" : "float8";
  return "other";
}

/**
 * Converts a number (or an untyped literal) to a number type that is wider than its own, and
 * likewise a date to a timestamp, or a date or timestamp to a timestamp with time zone.
 */
function widenToStaticType(val: unknown, type: StaticType | undefined): unknown {
  if (val === null || val === undefined) return val;
  if (isTemporalStaticType(type)) {
    if (typeof val === "string") return castSqlScalar(val, type as string);
    if (!(val instanceof SqlTimestamp)) return val;
    return TEMPORAL_TYPE_RANK[val.kind]! < TEMPORAL_TYPE_RANK[type as string]! ? castSqlScalar(val, type as string) : val;
  }
  if (!isNumberStaticType(type)) return val;
  // An untyped literal is read as the common type.
  if (typeof val === "string") return castSqlScalar(val, type as string);
  if (!isSqlNumber(val)) return val;
  // Only ever widen: a value that is already of the common type, or wider than the engine
  // worked out, is left as it is.
  const have = NUMBER_TYPE_RANK[runtimeStaticType(val)]!;
  return have < NUMBER_TYPE_RANK[type as string]! ? castSqlScalar(val, type as string) : val;
}

/**
 * The type a column of a UNION, INTERSECT or EXCEPT has, from the types of the two branches:
 * the wider of two number types (`SELECT 5 UNION ALL SELECT 0.5` is a numeric column on every
 * row) or of two date/timestamp types, and the type of the other branch for an untyped
 * constant (`SELECT i ... UNION ALL SELECT '5'`). Undefined when the engine cannot tell both
 * types, or when they are not of one such family (Postgres rejects most of those).
 */
export function setOperationColumnType(
  left: string | undefined,
  leftUntyped: boolean,
  right: string | undefined,
  rightUntyped: boolean
): string | undefined {
  // Two array columns: the array of the common element type (`int4[]` with `numeric[]`).
  const leftArray = !leftUntyped && left !== undefined && left.endsWith("[]");
  const rightArray = !rightUntyped && right !== undefined && right.endsWith("[]");
  if (leftArray || rightArray) {
    if ((!leftArray && !leftUntyped) || (!rightArray && !rightUntyped)) return undefined;
    const element = setOperationColumnType(
      leftArray ? left!.slice(0, -2) : undefined,
      leftUntyped,
      rightArray ? right!.slice(0, -2) : undefined,
      rightUntyped
    );
    return element === undefined ? undefined : `${element}[]`;
  }
  const l: StaticType | undefined = leftUntyped ? "unknown" : staticTypeOfName(left);
  const r: StaticType | undefined = rightUntyped ? "unknown" : staticTypeOfName(right);
  if (l === undefined || r === undefined) return undefined;
  const family = (t: StaticType) => isNumberStaticType(t) || isTemporalStaticType(t);
  if (l === "unknown") return r !== "unknown" && family(r) ? r : undefined;
  if (r === "unknown") return family(l) ? l : undefined;
  if (isNumberStaticType(l) && isNumberStaticType(r)) {
    return NUMBER_TYPE_RANK[l]! >= NUMBER_TYPE_RANK[r]! ? l : r;
  }
  if (isTemporalStaticType(l) && isTemporalStaticType(r)) {
    return TEMPORAL_TYPE_RANK[l]! >= TEMPORAL_TYPE_RANK[r]! ? l : r;
  }
  return undefined;
}

/**
 * The common number or date/time type of the expressions in one column of a VALUES list
 * (`VALUES (5), (0.5)` is a numeric column), by name; undefined when there is none to apply.
 */
export function staticCommonTypeName(nodes: Array<Node | undefined>, layout: RowLayout): string | undefined {
  const type = staticCommonType(nodes, layout);
  if (isNumberStaticType(type) || isTemporalStaticType(type)) return type;
  // A column of arrays: `VALUES (ARRAY[1]), (ARRAY[0.5])` is a numeric[] column.
  if (nodes.some((node) => node && isJsonTypedExpr(node, layout))) return undefined;
  const element = commonArrayElementType(nodes, layout);
  return isNumberStaticType(element) || isTemporalStaticType(element) ? `${element}[]` : undefined;
}

/** True when a column of type `typeName` holds other values than one of type `common`. */
export function differsFromColumnType(typeName: string | undefined, common: string): boolean {
  if (common.endsWith("[]")) {
    return typeName === undefined || !typeName.endsWith("[]") ||
      staticTypeOfName(typeName.slice(0, -2)) !== staticTypeOfName(common.slice(0, -2));
  }
  return staticTypeOfName(typeName) !== staticTypeOfName(common);
}

/** Converts a value to a wider number or date/time type by its name (see `widenToStaticType`). */
export function widenToTypeName(val: unknown, typeName: string): unknown {
  if (typeName.endsWith("[]")) {
    if (typeof val === "string") {
      // An untyped literal beside an array column is an array written as text.
      const inputType = constantInputTypeName(typeName);
      return inputType === undefined ? val : readConstantInput(val, inputType);
    }
    return Array.isArray(val) ? widenArrayElements(val, staticTypeOfName(typeName.slice(0, -2))) : val;
  }
  return widenToStaticType(val, staticTypeOfName(typeName));
}

/**
 * The type of `NULLIF(a, b)`: that of `a` as the `=` Postgres picks for the two takes it.
 * Integers compare with integers and floats with floats as they are, but an integer next to
 * a numeric is compared (and returned) as a numeric, and an integer or numeric next to a
 * float as a double precision. An untyped `a` takes the type of `b`.
 */
function nullifStaticType(l: StaticType, r: StaticType): StaticType {
  if (l === "unknown") return r === "unknown" ? "other" : r;
  if (!isNumberStaticType(l) || !isNumberStaticType(r)) return l;
  const isFloat = (t: StaticType) => t === "float4" || t === "float8";
  if (isFloat(l)) return l;
  if (isFloat(r)) return "float8";
  return r === "numeric" ? "numeric" : l;
}

/** What `NULLIF(a, b)` returns when the two are not equal: `a`, in the type it was compared as. */
function nullifResult(
  a: unknown,
  b: unknown,
  lNode: Node | undefined,
  rNode: Node | undefined,
  layout: RowLayout
): unknown {
  if (a === null || a === undefined) return a;
  let ls = lNode ? staticTypeOf(lNode, layout) : undefined;
  let rs = rNode ? staticTypeOf(rNode, layout) : undefined;
  // Without a known type, the values say what they are (a NULL says nothing).
  if (ls === undefined) ls = runtimeStaticType(a);
  if (rs === undefined) {
    if (b === null || b === undefined) return a;
    rs = runtimeStaticType(b);
  }
  const type = nullifStaticType(ls, rs);
  if (isNumberStaticType(type)) return widenToStaticType(a, type);
  // An untyped literal compared with a date, a timestamp, an interval or a boolean is one.
  if (typeof a === "string" && ls === "unknown" && b !== null && b !== undefined) return coerceTextLike(a, b);
  return a;
}

const columnRefCache = new WeakMap<object, boolean>();

/** Whether an expression reads a column (as opposed to constants and parameters only). */
function readsColumn(node: unknown): boolean {
  if (node === null || typeof node !== "object") return false;
  const cached = columnRefCache.get(node);
  if (cached !== undefined) return cached;
  let result = false;
  if (Array.isArray(node)) result = node.some(readsColumn);
  else if ("ColumnRef" in node) result = true;
  else result = Object.values(node).some(readsColumn);
  columnRefCache.set(node, result);
  return result;
}

const inListTypeCache = new WeakMap<
  object,
  { layout: RowLayout; result: { type: StaticType; constant: boolean[] } | null }
>();

/**
 * The type the constant entries of `x IN (...)` are compared as. Postgres compares the
 * entries that read a column one by one, but gives all the others one common type together
 * with `x` when there are two or more of them: `0.10000000000000001 IN (0.1, 0::float8)` is
 * true, because 0.1 is a double precision there, and so is `r IN (0.1, 2.5)` for a real `r`
 * of 0.1, although `r = 0.1` is not. Null when the entries are compared as they are.
 */
function inListConstantType(
  expr: A_Expr,
  items: readonly Node[],
  layout: RowLayout
): { type: StaticType; constant: boolean[] } | null {
  const cached = inListTypeCache.get(expr);
  if (cached && cached.layout === layout) return cached.result;
  let result: { type: StaticType; constant: boolean[] } | null = null;
  const constant = items.map((item) => !readsColumn(item));
  const constants = items.filter((_, i) => constant[i]);
  if (constants.length > 1 && expr.lexpr && !("RowExpr" in expr.lexpr)) {
    const type = staticCommonType([expr.lexpr, ...constants], layout);
    if (isNumberStaticType(type)) result = { type: type!, constant };
  }
  inListTypeCache.set(expr, { layout, result });
  return result;
}

const IN_SET_MIN_ITEMS = 8;

interface ConstantInList {
  readonly type: "integer" | "text";
  readonly values: ReadonlySet<unknown>;
  readonly hasNull: boolean;
}

/** Keyed by the parsed expression, so an entry lives as long as the compiled query. */
const constantInLists = new WeakMap<object, { layout: RowLayout; result: ConstantInList | null }>();

const INTEGER_TYPE_NAMES = new Set(["int2", "int4", "int8"]);
const PLAIN_TEXT_TYPE_NAMES = new Set(["text", "varchar"]);

/**
 * The items of a long `x IN (...)` list as a set, where membership in the set is the same as
 * `=` on every item: `x` is an integer column or cast and every item is an integer literal
 * below 2^53, or `x` is a text or varchar column or cast and every item is a quoted literal.
 * NULL items are noted apart. Null for any other list (a numeric, float, char(n), uuid, time,
 * JSON or date/time left side, a literal with a fraction, an expression): those are compared
 * item by item, with the type rules of the item-by-item path.
 */
function constantInList(expr: A_Expr, items: readonly Node[], layout: RowLayout): ConstantInList | null {
  const cached = constantInLists.get(expr);
  if (cached && cached.layout === layout) return cached.result;
  let result: ConstantInList | null = null;
  const leftType = expr.lexpr ? declaredTypeNameOf(expr.lexpr, layout) : undefined;
  const type =
    leftType === undefined
      ? undefined
      : INTEGER_TYPE_NAMES.has(leftType)
        ? "integer"
        : PLAIN_TEXT_TYPE_NAMES.has(leftType)
          ? "text"
          : undefined;
  if (type !== undefined) {
    const values = new Set<unknown>();
    let hasNull = false;
    let usable = true;
    for (const item of items) {
      const aConst = "A_Const" in item ? item.A_Const : undefined;
      if (!aConst) {
        usable = false;
        break;
      }
      if (aConst.isnull) {
        hasNull = true;
        continue;
      }
      let value: unknown;
      if (type === "text") {
        value = "sval" in aConst && aConst.sval !== undefined ? (aConst.sval.sval ?? "") : undefined;
      } else if ("ival" in aConst && aConst.ival !== undefined) {
        value = aConst.ival.ival ?? 0;
      } else if ("fval" in aConst && aConst.fval !== undefined && /^-?\d+$/.test(aConst.fval.fval ?? "")) {
        // A whole number past the int4 range. One past 2^53 is left to the item-by-item path.
        const n = Number(aConst.fval.fval);
        value = Number.isSafeInteger(n) ? n : undefined;
      }
      if (value === undefined) {
        usable = false;
        break;
      }
      values.add(value);
    }
    if (usable) result = { type, values, hasNull };
  }
  constantInLists.set(expr, { layout, result });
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
    checkArrayOperandTypes("=", expr.lexpr, expr.rexpr, ctx.layout);
    const l = readAsOperandOf(evalSqlExpr(expr.lexpr, tuple, ctx), expr.lexpr, expr.rexpr, ctx.layout);
    const r = readAsOperandOf(evalSqlExpr(expr.rexpr, tuple, ctx), expr.rexpr, expr.lexpr, ctx.layout);
    const eq = expr.lexpr && expr.rexpr ? jsonbComparison("=", l, r, expr.lexpr, expr.rexpr, ctx) : undefined;
    // Two jsonb values: equal as jsonb, or both NULL.
    const same =
      eq === undefined
        ? sqlIsNotDistinctFrom(l, r)
        : eq === null
          ? (l === null || l === undefined) && (r === null || r === undefined)
          : eq;
    return kind === "AEXPR_NOT_DISTINCT" ? same : !same;
  }

  if (kind === "AEXPR_NULLIF") {
    checkArrayOperandTypes("=", expr.lexpr, expr.rexpr, ctx.layout);
    const l = readAsOperandOf(evalSqlExpr(expr.lexpr, tuple, ctx), expr.lexpr, expr.rexpr, ctx.layout);
    const r = readAsOperandOf(evalSqlExpr(expr.rexpr, tuple, ctx), expr.rexpr, expr.lexpr, ctx.layout);
    const eq = expr.lexpr && expr.rexpr ? jsonbComparison("=", l, r, expr.lexpr, expr.rexpr, ctx) : undefined;
    if (eq !== undefined) {
      if (eq === true) return null;
      // What comes back is the first argument as it was compared: an untyped literal or
      // parameter beside a jsonb value was read as a document, and is one.
      return typeof l === "string" && expr.lexpr && !isJsonTypedExpr(expr.lexpr, ctx.layout)
        ? castSqlScalar(l, "jsonb", [])
        : l;
    }
    return sqlCompareTriBool("=", l, r) === true ? null : nullifResult(l, r, expr.lexpr, expr.rexpr, ctx.layout);
  }

  if (kind === "AEXPR_IN") {
    const isNotIn = opName === "<>";
    const rawLhs = evalSqlExpr(expr.lexpr, tuple, ctx);
    const items =
      expr.rexpr && "List" in expr.rexpr ? (expr.rexpr.List?.items ?? []) : [];
    if (items.length === 0) return isNotIn;

    const constants = items.length >= IN_SET_MIN_ITEMS ? constantInList(expr, items, ctx.layout) : null;
    if (constants) {
      if (rawLhs === null || rawLhs === undefined) return null;
      // No item is beyond 2^53, so a bigint that is equal to one converts exactly, and one
      // that rounds to 2^53 or more is equal to none.
      const key =
        constants.type === "text"
          ? typeof rawLhs === "string"
            ? rawLhs
            : undefined
          : typeof rawLhs === "bigint"
            ? Number(rawLhs)
            : typeof rawLhs === "number"
              ? rawLhs
              : undefined;
      if (key !== undefined) {
        if (constants.values.has(key)) return !isNotIn;
        return constants.hasNull ? null : isNotIn;
      }
    }

    const constantType = inListConstantType(expr, items, ctx.layout);
    let sawNull = false;
    for (let i = 0; i < items.length; i++) {
      checkArrayOperandTypes(opName, expr.lexpr, items[i], ctx.layout);
      let rhs = readAsOperandOf(evalSqlExpr(items[i]!, tuple, ctx), items[i], expr.lexpr, ctx.layout);
      const lhs = readAsOperandOf(rawLhs, expr.lexpr, items[i], ctx.layout);
      if (constantType !== null && constantType.constant[i]) rhs = widenToStaticType(rhs, constantType.type);
      const eq = jsonbComparison("=", lhs, rhs, expr.lexpr!, items[i]!, ctx) ?? sqlCompareTriBool("=", lhs, rhs);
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
    const items =
      expr.rexpr && "List" in expr.rexpr ? (expr.rexpr.List?.items ?? []) : [];
    let val = evalSqlExpr(expr.lexpr, tuple, ctx);
    val = readAsOperandOf(val, expr.lexpr, items[0], ctx.layout);
    val = readAsOperandOf(val, expr.lexpr, items[1], ctx.layout);
    const lo = readAsOperandOf(evalSqlExpr(items[0], tuple, ctx), items[0], expr.lexpr, ctx.layout);
    const hi = readAsOperandOf(evalSqlExpr(items[1], tuple, ctx), items[1], expr.lexpr, ctx.layout);
    const isSym =
      kind === "AEXPR_BETWEEN_SYM" || kind === "AEXPR_NOT_BETWEEN_SYM";
    if (typeof val === "string" && (typeof lo === "string" || typeof hi === "string")) {
      checkTextOrderForNodes(ctx, [expr.lexpr, items[0], items[1]], "BETWEEN");
    }
    const within = (low: unknown, lowNode: Node | undefined, high: unknown, highNode: Node | undefined): boolean | null => {
      const ge =
        (expr.lexpr && lowNode ? jsonbComparison(">=", val, low, expr.lexpr, lowNode, ctx) : undefined) ??
        sqlCompareTriBool(">=", val, low);
      const le =
        (expr.lexpr && highNode ? jsonbComparison("<=", val, high, expr.lexpr, highNode, ctx) : undefined) ??
        sqlCompareTriBool("<=", val, high);
      if (ge === false || le === false) return false;
      return ge === null || le === null ? null : true;
    };
    let between = within(lo, items[0], hi, items[1]);
    if (isSym && between !== true) {
      // SYMMETRIC is `within(lo, hi) OR within(hi, lo)`. With a NULL bound the order of
      // the bounds is unknown, so one false side does not make the whole false.
      const swapped = within(hi, items[1], lo, items[0]);
      between = swapped === true ? true : between === null || swapped === null ? null : false;
    }

    const negated =
      kind === "AEXPR_NOT_BETWEEN" || kind === "AEXPR_NOT_BETWEEN_SYM";
    return between === null ? null : negated ? !between : between;
  }

  if (kind === "AEXPR_LIKE" || kind === "AEXPR_ILIKE") {
    // A pattern is matched against text. A time, uuid or bit string is not text to Postgres,
    // and a bytea value is matched byte by byte.
    const printed = printedScalarTypeOf(expr.lexpr, ctx.layout) ?? printedScalarTypeOf(expr.rexpr, ctx.layout);
    if (printed !== undefined) refusePrintedOperator(kind === "AEXPR_LIKE" ? "LIKE" : "ILIKE", printed);
    const l = evalSqlExpr(expr.lexpr, tuple, ctx);
    const r = evalSqlExpr(expr.rexpr, tuple, ctx);
    if (l === null || l === undefined || r === null || r === undefined) {
      return null;
    }
    const caseInsensitive = kind === "AEXPR_ILIKE" || opName.endsWith("*");
    const negated = opName.startsWith("!");
    const matched = matchSqlLike(sqlValueToText(l), sqlValueToText(r), caseInsensitive);
    return negated ? !matched : matched;
  }

  if (kind === "AEXPR_OP_ANY" || kind === "AEXPR_OP_ALL") {
    const isAll = kind === "AEXPR_OP_ALL";
    let lhs = evalSqlExpr(expr.lexpr, tuple, ctx);
    let rhsArr = evalSqlExpr(expr.rexpr, tuple, ctx);
    if (rhsArr === null || rhsArr === undefined) return null;
    if (expr.lexpr && expr.rexpr && (typeof lhs === "string" || typeof rhsArr === "string" || Array.isArray(rhsArr))) {
      // `u = ANY ('{A0EE...}')`: the array constant is one of values of the left side's type,
      // and an untyped left side is a value of the array's element type.
      const lhsType = inputFormTypeOf(expr.lexpr, ctx.layout);
      if (lhsType !== undefined && !lhsType.endsWith("[]")) {
        rhsArr = readUntypedAs(rhsArr, expr.rexpr, `${lhsType}[]`, ctx.layout);
      } else if (typeof lhs === "string" && isUntypedOperand(expr.lexpr, ctx.layout)) {
        const arrayType = inputFormTypeOf(expr.rexpr, ctx.layout);
        if (arrayType !== undefined && arrayType.endsWith("[]")) lhs = readConstantInput(lhs, arrayType.slice(0, -2));
      }
    }
    const arr = Array.isArray(rhsArr)
      ? rhsArr
      : typeof rhsArr === "string"
        ? pgArrayParser(rhsArr)
        : [rhsArr];
    if (arr.length === 0) return isAll;
    let sawNull = false;
    const cmpOp = normalizeComparisonOp(opName);
    const jsonElements =
      expr.lexpr && expr.rexpr ? jsonbArrayElements(opName, expr.lexpr, expr.rexpr, ctx.layout) : null;
    for (let i = 0; i < arr.length; i++) {
      const elem = arr[i];
      if (cmpOp && isOrderingOp(cmpOp)) {
        checkOrderedOperands(lhs, elem, ctx, [expr.lexpr, expr.rexpr], `"${opName}"`);
      }
      const res = jsonElements
        ? jsonbCompareValues(opName, lhs, true, elem, jsonElements(i), ctx)
        : cmpOp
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
    if (opName === "-" && expr.rexpr && staticTypeOf(expr.rexpr, ctx.layout) === "unknown") {
      // `- '1'`, `- NULL`: Postgres has a prefix minus for numbers and one for intervals, and
      // does not choose between them. (`+ '1'` is the float8 operator: only numbers have one.)
      throw new LiveSqlValidationError("operator is not unique: - unknown");
    }
    const r = evalSqlExpr(expr.rexpr, tuple, ctx);
    const printed = printedScalarTypeOf(expr.rexpr, ctx.layout);
    if (printed !== undefined) {
      // `~ B'1010'` turns each bit; `- time` is the interval since midnight, negated.
      const isNull = r === null || r === undefined;
      if (opName === "~" && isBitTypeName(printed)) return isNull ? null : bitStringNot(r as string);
      if (opName === "-" && printed === "time") return isNull ? null : sqlUnary(opName, timeAsInterval(r as string));
      return refusePrintedOperator(opName, printed);
    }
    if (r === null || r === undefined) return null;
    if (typeof r === "string" && (opName === "+" || opName === "-" || opName === "@") && expr.rexpr && !isUntypedOperand(expr.rexpr, ctx.layout)) {
      // A text value is not a number to Postgres; only a quoted literal is read as one.
      throw new LiveSqlValidationError(`operator does not exist: ${opName} text`);
    }
    return sqlUnary(opName, r);
  }

  let l = evalSqlExpr(expr.lexpr, tuple, ctx);
  let r = evalSqlExpr(expr.rexpr, tuple, ctx);
  if (isSameTypeOperator(opName)) {
    checkArrayOperandTypes(opName, expr.lexpr, expr.rexpr, ctx.layout);
    l = readAsOperandOf(l, expr.lexpr, expr.rexpr, ctx.layout);
    r = readAsOperandOf(r, expr.rexpr, expr.lexpr, ctx.layout);
  }
  if (isOrderingOp(opName)) {
    checkOrderedOperands(l, r, ctx, [expr.lexpr, expr.rexpr], `"${opName}"`);
  }
  if (expr.rexpr) {
    const asJsonb = jsonbComparison(opName, l, r, expr.lexpr, expr.rexpr, ctx);
    if (asJsonb !== undefined) return asJsonb;
  }
  if (expr.rexpr) {
    const printed = evalPrintedOperator(opName, l, r, expr.lexpr, expr.rexpr, ctx.layout);
    if (printed !== undefined) return printed.value;
  }
  if (
    opName === "-" && expr.lexpr && expr.rexpr &&
    isJsonTypedExpr(expr.lexpr, ctx.layout) && !isPlainJsonExpr(expr.lexpr, ctx.layout)
  ) {
    // jsonb - text, text[] or integer. Postgres has no such operator for json, nor for a
    // jsonb value on the right.
    if (isJsonTypedExpr(expr.rexpr, ctx.layout) || isJsonArrayTypedExpr(expr.rexpr, ctx.layout)) {
      throw new LiveSqlValidationError("operator does not exist: jsonb - jsonb");
    }
    if (l === null || l === undefined || r === null || r === undefined) return null;
    // What is left is a new value, sharing its members with the document it is cut from.
    const kept = deleteFromJsonb(l, r);
    if (kept !== l) chargeBuiltValue(approxValueBytes(kept), "the - operator");
    return kept;
  }
  if (opName === "||" && expr.rexpr) {
    const lJson = isJsonTypedExpr(expr.lexpr, ctx.layout);
    const rJson = isJsonTypedExpr(expr.rexpr, ctx.layout);
    const bothPresent = l !== null && l !== undefined && r !== null && r !== undefined;
    if (isJsonbConcatenation(expr.lexpr, expr.rexpr, ctx.layout)) {
      if (!bothPresent) return null;
      // A quoted literal beside a jsonb value is a document written as text.
      const document = (v: unknown, isJson: boolean) =>
        typeof v === "string" && !isJson ? castSqlScalar(v, "jsonb", []) : v;
      const lDoc = document(l, lJson);
      const rDoc = document(r, rJson);
      chargeJsonbConcat(lDoc, rDoc);
      return concatJsonb(lDoc, rDoc);
    }
    // A JSON value beside text (and a json value beside anything): its JSON text is joined,
    // so a string keeps its quotes and an array is `[1, 2]`. An SQL array on the other side
    // is the array operator below.
    const sqlArray = (v: unknown, isJson: boolean) => !isJson && Array.isArray(v);
    if ((lJson || rJson) && bothPresent && !sqlArray(l, lJson) && !sqlArray(r, rJson)) {
      const text = (v: unknown, isJson: boolean) => (isJson ? jsonbText(v) : sqlValueToText(v, true));
      chargeConcatenation(l, r);
      return text(l, lJson) + text(r, rJson);
    }
  }
  if (opName === "||" && expr.rexpr) {
    // A quoted literal beside an array is an array of the same type.
    if (typeof r === "string" && isUntypedOperand(expr.rexpr, ctx.layout)) {
      r = readArrayConcatConstant(r, l, expr.lexpr, ctx.layout);
    } else if (typeof l === "string" && isUntypedOperand(expr.lexpr, ctx.layout)) {
      l = readArrayConcatConstant(l, r, expr.rexpr, ctx.layout);
    }
  }
  if (opName === "||" && expr.rexpr) {
    const lNull = l === null || l === undefined;
    const rNull = r === null || r === undefined;
    if (lNull && rNull) {
      // A NULL array and a NULL element: Postgres appends the element to an empty array.
      const lArray = isSqlArrayExpr(expr.lexpr, ctx.layout);
      if (lArray !== isSqlArrayExpr(expr.rexpr, ctx.layout)) {
        if (nullConcatOperandKind(lArray ? expr.rexpr : expr.lexpr, ctx.layout) === "element") return [null];
      }
    } else if (lNull !== rNull && !Array.isArray(lNull ? r : l) && isSqlArrayExpr(lNull ? expr.lexpr : expr.rexpr, ctx.layout)) {
      // A NULL array and an element: the array of that one element.
      chargeConcatenation(l, r);
      return concatArrayOperands(lNull ? [] : l, rNull ? [] : r, expr.lexpr, expr.rexpr, ctx.layout);
    }
  }
  if (opName === "||" && (Array.isArray(l) || Array.isArray(r))) {
    const lNull = l === null || l === undefined;
    const rNull = r === null || r === undefined;
    if (!lNull && !rNull) {
      chargeConcatenation(l, r);
      return concatArrayOperands(l, r, expr.lexpr, expr.rexpr, ctx.layout);
    }
    // `array || NULL` is not NULL in Postgres: a NULL element is appended, and a NULL array
    // adds nothing. Which of the two it is, the expression says; where it does not, the
    // answer stays NULL as before.
    const nullNode = lNull ? expr.lexpr : expr.rexpr;
    // A jsonb value that is a JSON array is not an SQL array: beside a NULL array it is that
    // array's one element, and beside any other NULL the answer is NULL.
    const valueNode = lNull ? expr.rexpr : expr.lexpr;
    if (valueNode && isJsonTypedExpr(valueNode, ctx.layout)) {
      if (!nullNode || !isSqlArrayExpr(nullNode, ctx.layout)) return null;
      chargeConcatenation(l, r);
      return [lNull ? r : l];
    }
    const kind = nullNode ? nullConcatOperandKind(nullNode, ctx.layout) : undefined;
    if (kind !== "array" && kind !== "element") return null;
    // Either way a new array is built, of the size of what it is built from.
    chargeConcatenation(l, r);
    // A NULL array adds no element, and its type still counts: `ARRAY[1] || NULL::numeric[]`
    // is a numeric array.
    if (kind === "array") return concatArrayOperands(lNull ? [] : l, rNull ? [] : r, expr.lexpr, expr.rexpr, ctx.layout);
    return concatArrayOperands(lNull ? null : l, rNull ? null : r, expr.lexpr, expr.rexpr, ctx.layout);
  }
  if (
    (opName === "->" || opName === "->>") &&
    (r === 0 || r === -1) &&
    l !== null && l !== undefined && !isJsonContainer(l) &&
    expr.lexpr && isJsonTypedExpr(expr.lexpr, ctx.layout) && !isPlainJsonExpr(expr.lexpr, ctx.layout)
  ) {
    // A jsonb scalar is stored as an array of one element: `'"s"'::jsonb -> 0` is `"s"`
    // (not so for json, nor for `#>`).
    if (opName === "->") return l;
    return l === JSON_NULL ? null : jsonElementText(l);
  }
  if (
    (opName === "->" || opName === "->>" || opName === "#>" || opName === "#>>") &&
    typeof l === "string" &&
    expr.lexpr && isJsonTypedExpr(expr.lexpr, ctx.layout)
  ) {
    // A JSON string has no members, also when its text reads as a document (`"[1,2]"`).
    return null;
  }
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
  return evalBinaryOperator(
    opName,
    l,
    r,
    typeof l === "number" &&
      typeof r === "number" &&
      isStaticInt2(expr.lexpr, ctx.layout) &&
      // A shift keeps the type of its left side: `smallint << integer` is a smallint.
      (opName === "<<" || opName === ">>" || isStaticInt2(expr.rexpr, ctx.layout))
  );
}

/** Whether `op` is one of the operators two jsonb values are compared with here. */
function isJsonbComparisonOp(op: string): boolean {
  return normalizeComparisonOp(op) !== null || op === "@>" || op === "<@";
}

const inputFormTypeCache = new WeakMap<Node, { layout: RowLayout; result: string | undefined }>();

/**
 * The type of an expression, where it is one whose constants the engine reads itself: uuid,
 * time, timetz, bytea, and arrays ("int4[]"). Postgres reads an untyped literal or parameter
 * beside such an expression as a value of that type, so `u = 'A0EE...'` finds the uuid stored
 * in lower case and `tm = '16:05'` the time 16:05:00. Undefined for every other type and
 * where the expression does not say.
 */
function inputFormTypeOf(node: Node, layout: RowLayout): string | undefined {
  const declared = declaredStaticTypeNames.get(node);
  if (declared !== undefined) return constantInputTypeName(declared);
  const cached = inputFormTypeCache.get(node);
  if (cached && cached.layout === layout) return cached.result;
  const firstTyped = (nodes: ReadonlyArray<Node | undefined>): string | undefined => {
    for (const branch of nodes) {
      const t = branch ? inputFormTypeOf(branch, layout) : undefined;
      if (t !== undefined) return t;
    }
    return undefined;
  };
  let result: string | undefined;
  if ("A_Const" in node && node.A_Const) {
    // `B'1010'` and `X'1f'` are bit strings.
    if ((node.A_Const as { bsval?: unknown }).bsval !== undefined) result = "bit";
  } else if ("TypeCast" in node && node.TypeCast?.typeName) {
    const tn = node.TypeCast.typeName;
    const names = extractStringList(tn.names);
    const last = names[names.length - 1];
    if (last !== undefined) {
      result = constantInputTypeName(tn.arrayBounds && tn.arrayBounds.length > 0 ? `${last}[]` : last);
    }
  } else if ("A_Expr" in node && node.A_Expr?.kind === "AEXPR_OP") {
    result = printedOperatorResultType(node.A_Expr, layout);
  } else if ("FuncCall" in node && node.FuncCall) {
    // The functions that hand a value on as it is.
    const name = extractQualifiedNameLast(node.FuncCall.funcname ?? []).toLowerCase();
    const first = node.FuncCall.args?.[0];
    if (first && PASS_THROUGH_FUNCTIONS.has(name)) {
      // `lag('9:05', 1, tm)` is a time: the value and the default have one type.
      const args = node.FuncCall.args ?? [];
      result = (name === "lag" || name === "lead") && args.length >= 3 ? firstTyped([first, args[2]]) : inputFormTypeOf(first, layout);
    } else if (first && BITWISE_AGGREGATE_NAMES.has(name)) {
      // `bit_and(bits)` is a bit string as its argument is.
      const argType = inputFormTypeOf(first, layout);
      if (isBitTypeName(argType)) result = argType;
    }
  } else if ("ColumnRef" in node && node.ColumnRef) {
    const fields = node.ColumnRef.fields ?? [];
    const colName = extractPgString(fields[fields.length - 1]);
    const qualifier =
      fields.length >= 2 ? (extractPgString(fields[fields.length - 2]) ?? undefined) : undefined;
    if (colName !== null) {
      const res = layout.resolve(qualifier, colName);
      if (res.kind === "local" || res.kind === "outer") result = constantInputTypeName(res.typeName);
    }
  } else if ("CoalesceExpr" in node && node.CoalesceExpr) {
    result = firstTyped(node.CoalesceExpr.args ?? []);
  } else if ("MinMaxExpr" in node && node.MinMaxExpr) {
    result = firstTyped(node.MinMaxExpr.args ?? []);
  } else if ("CaseExpr" in node && node.CaseExpr) {
    const branches: Array<Node | undefined> = [];
    for (const when of node.CaseExpr.args ?? []) {
      if ("CaseWhen" in when && when.CaseWhen) branches.push(when.CaseWhen.result);
    }
    branches.push(node.CaseExpr.defresult);
    result = firstTyped(branches);
  } else if ("A_Expr" in node && node.A_Expr?.kind === "AEXPR_NULLIF" && node.A_Expr.lexpr) {
    result = inputFormTypeOf(node.A_Expr.lexpr, layout);
  } else if ("A_ArrayExpr" in node && node.A_ArrayExpr) {
    const element = firstTyped(node.A_ArrayExpr.elements ?? []);
    if (element !== undefined && !element.endsWith("[]")) result = constantInputTypeName(`${element}[]`);
  } else if ("A_Indirection" in node && node.A_Indirection?.arg) {
    // One element of an array: `ua[1]`. A slice is still an array.
    const indirection = node.A_Indirection.indirection ?? [];
    const base = inputFormTypeOf(node.A_Indirection.arg, layout);
    const subscripts = indirection.every((step) => "A_Indices" in step && step.A_Indices);
    if (base !== undefined && base.endsWith("[]") && subscripts && indirection.length > 0) {
      const slice = indirection.some((step) => "A_Indices" in step && step.A_Indices?.is_slice);
      result = slice ? base : constantInputTypeName(base.slice(0, -2));
    }
  }
  inputFormTypeCache.set(node, { layout, result });
  return result;
}

const PASS_THROUGH_FUNCTIONS = new Set(["min", "max", "lag", "lead", "first_value", "last_value", "nth_value"]);
const BITWISE_AGGREGATE_NAMES = new Set(["bit_and", "bit_or", "bit_xor"]);

/** The type of `node` when it is uuid, time, timetz, bytea, bit or varbit: a value held as text. */
function printedScalarTypeOf(node: Node | undefined, layout: RowLayout): string | undefined {
  const typeName = node ? inputFormTypeOf(node, layout) : undefined;
  return typeName === undefined || typeName.endsWith("[]") ? undefined : typeName;
}

const isTimeTypeName = (t: string | undefined): boolean => t === "time" || t === "timetz";
const isBitTypeName = (t: string | undefined): boolean => t === "bit" || t === "varbit";

/**
 * The type of an operator's result, where it is again a value held as text: a time and an
 * interval give a time, two bytea values a bytea, two bit strings a bit string.
 */
function printedOperatorResultType(expr: A_Expr, layout: RowLayout): string | undefined {
  const op = extractQualifiedNameLast(expr.name);
  const rt = printedScalarTypeOf(expr.rexpr, layout);
  if (!expr.lexpr) return op === "~" && isBitTypeName(rt) ? rt : undefined;
  if (!expr.rexpr) return undefined;
  const lt = printedScalarTypeOf(expr.lexpr, layout);
  if (lt === undefined && rt === undefined) return undefined;
  const isStamp = (node: Node): boolean => isTemporalStaticType(staticTypeOf(node, layout));
  if (op === "+" || op === "-") {
    // `time - time`, and so `time - '01:00'`, is an interval, and a time beside a date or a
    // timestamp gives a timestamp.
    if (isTimeTypeName(lt) && !isTimeTypeName(rt) && !isStamp(expr.rexpr)) {
      return op === "-" && isUntypedOperand(expr.rexpr, layout) ? undefined : lt;
    }
    if (op === "+" && isTimeTypeName(rt) && !isTimeTypeName(lt) && !isStamp(expr.lexpr)) return rt;
    return undefined;
  }
  if (op === "||") {
    const family = (t: string | undefined) => (t === "bytea" ? "bytea" : isBitTypeName(t) ? "varbit" : undefined);
    const lf = family(lt);
    const rf = family(rt);
    if (lf !== undefined && (rf === lf || (rt === undefined && isUntypedOperand(expr.rexpr, layout)))) return lf;
    if (rf !== undefined && lt === undefined && isUntypedOperand(expr.lexpr, layout)) return rf;
    return undefined;
  }
  if (op === "&" || op === "|" || op === "#") {
    if (isBitTypeName(lt) && (isBitTypeName(rt) || isUntypedOperand(expr.rexpr, layout))) return lt;
    if (isBitTypeName(rt) && isUntypedOperand(expr.lexpr, layout)) return rt;
    return undefined;
  }
  if (op === "<<" || op === ">>") return isBitTypeName(lt) ? lt : undefined;
  return undefined;
}

function refusePrintedOperator(op: string, typeName: string): never {
  throw new LiveSqlValidationError(`operator ${op} on a value of type ${typeName} is not supported in live queries`);
}

/**
 * An operator on a value that is held as the text Postgres prints (time, timetz, bytea, bit
 * strings, uuid). The operators that are not comparisons would otherwise take the text for
 * what it looks like: a time for an interval, a bit string for a number. Returns undefined
 * where the text is the right thing to work on (`tm || ' h'`), and refuses what is not
 * computed here.
 */
function evalPrintedOperator(
  op: string,
  l: unknown,
  r: unknown,
  lNode: Node,
  rNode: Node,
  layout: RowLayout
): { value: unknown } | undefined {
  if (isSameTypeOperator(op)) return undefined;
  const lt = printedScalarTypeOf(lNode, layout);
  const rt = printedScalarTypeOf(rNode, layout);
  if (lt === undefined && rt === undefined) return undefined;
  const typeName = (lt ?? rt)!;
  const anyNull = l === null || l === undefined || r === null || r === undefined;
  const untyped = (node: Node, val: unknown): val is string | null | undefined =>
    (typeof val === "string" || val === null || val === undefined) && isUntypedOperand(node, layout);

  if (op === "||") {
    if (lt === "bytea" || rt === "bytea") {
      const other = lt === "bytea" ? rt : lt;
      const otherNode = lt === "bytea" ? rNode : lNode;
      const otherVal = lt === "bytea" ? r : l;
      // Beside text a bytea value is the text Postgres prints; beside another bytea value,
      // or a constant, which is then read as one, it is its bytes.
      if (other !== "bytea" && !(other === undefined && untyped(otherNode, otherVal))) return undefined;
      if (anyNull) return { value: null };
      const read = (val: unknown, t: string | undefined) => (t === "bytea" ? (val as string) : (readConstantInput(val as string, "bytea") as string));
      chargeConcatenation(l, r);
      return { value: concatBytea(read(l, lt), read(r, rt)) };
    }
    if (isBitTypeName(lt) || isBitTypeName(rt)) {
      // Two bit strings joined are their digits joined; a constant is read as a bit string first.
      if (anyNull) return undefined;
      const constantSide = lt === undefined && untyped(lNode, l) ? "left" : rt === undefined && untyped(rNode, r) ? "right" : undefined;
      if (constantSide === undefined) return undefined;
      chargeConcatenation(l, r);
      return {
        value:
          constantSide === "left"
            ? (readConstantInput(l as string, "varbit") as string) + (r as string)
            : (l as string) + (readConstantInput(r as string, "varbit") as string),
      };
    }
    return undefined;
  }

  if (isTimeTypeName(lt) || isTimeTypeName(rt)) {
    if (op !== "+" && op !== "-") return refusePrintedOperator(op, typeName);
    if (isTimeTypeName(lt) && isTimeTypeName(rt)) {
      // Only `time - time` exists.
      if (op !== "-" || lt !== "time" || rt !== "time") return refusePrintedOperator(op, typeName);
      return { value: anyNull ? null : timeDifference(l as string, r as string) };
    }
    const timeOnLeft = isTimeTypeName(lt);
    const timeType = timeOnLeft ? lt! : rt!;
    const otherNode = timeOnLeft ? rNode : lNode;
    const time = (timeOnLeft ? l : r) as string;
    let other = timeOnLeft ? r : l;
    if (untyped(otherNode, other)) {
      // An untyped constant is an interval when added and a time when subtracted.
      if (op === "-" && timeType !== "time") return refusePrintedOperator(op, timeType);
      if (anyNull) return { value: null };
      if (op === "-") {
        const constant = readConstantInput(other as string, "time") as string;
        return { value: timeOnLeft ? timeDifference(time, constant) : timeDifference(constant, time) };
      }
      other = parseIntervalInput(other as string);
    }
    if (anyNull) return { value: null };
    if (other instanceof SqlInterval && (op === "+" || timeOnLeft)) {
      return { value: timePlusInterval(time, other, op === "+" ? 1 : -1) };
    }
    if (timeType === "time" && (other instanceof SqlInterval || other instanceof SqlTimestamp)) {
      // Beside a date or a timestamp, and taken from an interval, a time is the interval
      // since midnight.
      const asInterval = timeAsInterval(time);
      return { value: timeOnLeft ? evalBinaryOperator(op, asInterval, other) : evalBinaryOperator(op, other, asInterval) };
    }
    return refusePrintedOperator(op, timeType);
  }

  if (isBitTypeName(lt) || isBitTypeName(rt)) {
    if (op === "<<" || op === ">>") {
      if (!isBitTypeName(lt)) return refusePrintedOperator(op, typeName);
      return { value: anyNull ? null : bitStringOperator(op, l, r) };
    }
    if (op === "&" || op === "|" || op === "#") {
      const readSide = (val: unknown, t: string | undefined, node: Node): unknown => {
        if (isBitTypeName(t)) return val;
        if (!untyped(node, val)) return refusePrintedOperator(op, typeName);
        return val === null || val === undefined ? val : readConstantInput(val, "varbit");
      };
      const lv = readSide(l, lt, lNode);
      const rv = readSide(r, rt, rNode);
      return { value: anyNull ? null : bitStringOperator(op, lv, rv) };
    }
  }
  return refusePrintedOperator(op, typeName);
}

/**
 * The value of an untyped literal or parameter (`node`), read as `typeName`. A value that is
 * not such a constant comes back as it is. `ARRAY['A0EE...', u]` is read element by element.
 */
function readUntypedAs(val: unknown, node: Node, typeName: string, layout: RowLayout): unknown {
  if (typeof val === "string") {
    return isUntypedOperand(node, layout) ? readConstantInput(val, typeName) : val;
  }
  if (Array.isArray(val) && typeName.endsWith("[]") && "A_ArrayExpr" in node && node.A_ArrayExpr) {
    const elements = node.A_ArrayExpr.elements ?? [];
    if (elements.length !== val.length) return val;
    const elementType = typeName.slice(0, -2);
    let out: unknown[] = val;
    for (let i = 0; i < val.length; i++) {
      const element: unknown = val[i];
      if (typeof element !== "string" || !isUntypedOperand(elements[i]!, layout)) continue;
      const read = readConstantInput(element, elementType);
      if (read === element) continue;
      if (out === val) out = val.slice();
      out[i] = read;
    }
    return out;
  }
  return val;
}

/** The type name of a run-time value, where a constant beside it has to be read as that type. */
function runtimeConstantTypeName(v: unknown): string | undefined {
  if (v instanceof SqlTimestamp) return v.kind;
  if (v instanceof SqlInterval) return "interval";
  if (typeof v === "boolean") return "bool";
  if (v instanceof PgNumeric) return "numeric";
  if (v instanceof SqlFloat) return v.single ? "float4" : "float8";
  // An int8 that fits a double is held as one: the widest integer type reads every constant
  // an integer column's own type would.
  if (typeof v === "bigint" || (typeof v === "number" && Number.isSafeInteger(v))) return "int8";
  return undefined;
}

/** The type name a column or a cast to a scalar type states, in lower case. */
function declaredTypeNameOf(node: Node, layout: RowLayout): string | undefined {
  if ("ColumnRef" in node && node.ColumnRef) {
    const fields = node.ColumnRef.fields ?? [];
    const colName = extractPgString(fields[fields.length - 1]);
    const qualifier = fields.length >= 2 ? (extractPgString(fields[fields.length - 2]) ?? undefined) : undefined;
    const res = colName !== null ? layout.resolve(qualifier, colName) : undefined;
    return res && (res.kind === "local" || res.kind === "outer") ? res.typeName?.toLowerCase() : undefined;
  }
  if ("TypeCast" in node && node.TypeCast?.typeName && !node.TypeCast.typeName.arrayBounds?.length) {
    return lastTypeName(node.TypeCast.typeName)?.toLowerCase();
  }
  return undefined;
}

const BOOLEAN_OPERATOR_NAMES = new Set(["=", "<>", "!=", "<", "<=", ">", ">="]);
const BOOLEAN_AEXPR_KINDS = new Set([
  "AEXPR_IN", "AEXPR_LIKE", "AEXPR_ILIKE", "AEXPR_SIMILAR", "AEXPR_DISTINCT", "AEXPR_NOT_DISTINCT",
  "AEXPR_OP_ANY", "AEXPR_OP_ALL", "AEXPR_BETWEEN", "AEXPR_NOT_BETWEEN", "AEXPR_BETWEEN_SYM", "AEXPR_NOT_BETWEEN_SYM",
]);

/**
 * "interval" or "bool" where the expression says that `node` is of that type: a column, a
 * cast, a condition, or a COALESCE, CASE, GREATEST or LEAST with such a branch. A quoted
 * literal beside it is then a value of that type: `coalesce(flag, 'yes')` is true, and
 * `greatest(iv, '3 hours')` compares two intervals.
 */
function intervalOrBoolTypeOf(node: Node | undefined, layout: RowLayout, depth = 0): "interval" | "bool" | undefined {
  if (!node || depth > 64) return undefined;
  const named = (name: string | undefined): "interval" | "bool" | undefined =>
    name === "interval" ? "interval" : name === "bool" || name === "boolean" ? "bool" : undefined;
  const slot = declaredStaticTypeNames.get(node);
  if (slot !== undefined) return named(slot.toLowerCase());
  const declared = named(declaredTypeNameOf(node, layout));
  if (declared !== undefined) return declared;
  if (("BoolExpr" in node && node.BoolExpr) || ("NullTest" in node && node.NullTest) || ("BooleanTest" in node && node.BooleanTest)) {
    return "bool";
  }
  if ("A_Const" in node && node.A_Const) {
    return (node.A_Const as { boolval?: unknown; isnull?: boolean }).boolval !== undefined && !node.A_Const.isnull ? "bool" : undefined;
  }
  if ("A_Expr" in node && node.A_Expr) {
    const expr = node.A_Expr;
    const kind = expr.kind as string;
    if (BOOLEAN_AEXPR_KINDS.has(kind)) return "bool";
    if (kind === "AEXPR_NULLIF") return intervalOrBoolTypeOf(expr.lexpr, layout, depth + 1);
    if (kind !== "AEXPR_OP") return undefined;
    const op = extractQualifiedNameLast(expr.name);
    if (BOOLEAN_OPERATOR_NAMES.has(op)) return "bool";
    // The sum or the difference of two intervals, and a negated one. A quoted value or NULL
    // beside an interval is an interval (`iv + '1 hour'`, `'1 day' - iv`).
    if (op === "+" || op === "-") {
      const r = intervalOrBoolTypeOf(expr.rexpr, layout, depth + 1);
      if (r === "interval" && !expr.lexpr) return "interval";
      if (!expr.lexpr || !expr.rexpr) return undefined;
      const l = intervalOrBoolTypeOf(expr.lexpr, layout, depth + 1);
      const lt = staticTypeOf(expr.lexpr, layout);
      const rt = staticTypeOf(expr.rexpr, layout);
      if (r === "interval") return l === "interval" || lt === "unknown" ? "interval" : undefined;
      if (l === "interval") return rt === "unknown" ? "interval" : undefined;
      if (op !== "-") return undefined;
      // The difference of two timestamps, or of a timestamp and a date (two dates: a number
      // of days). A quoted value or NULL beside a timestamp is a timestamp there.
      if (isTemporalStaticType(lt) && isTemporalStaticType(rt)) return lt === "date" && rt === "date" ? undefined : "interval";
      const isStamp = (t: StaticType | undefined) => t === "timestamp" || t === "timestamptz";
      if ((isStamp(lt) && rt === "unknown") || (lt === "unknown" && isStamp(rt))) return "interval";
      // The difference of two times, one of which may be a quoted value.
      const lTime = inputFormTypeOf(expr.lexpr, layout) === "time";
      const rTime = inputFormTypeOf(expr.rexpr, layout) === "time";
      return (lTime && (rTime || rt === "unknown")) || (rTime && lt === "unknown") ? "interval" : undefined;
    }
    // An interval times or divided by a number.
    if ((op === "*" || op === "/") && expr.lexpr && expr.rexpr) {
      const isNumber = (n: Node) => isNumberStaticType(staticTypeOf(n, layout));
      if (intervalOrBoolTypeOf(expr.lexpr, layout, depth + 1) === "interval") return isNumber(expr.rexpr) ? "interval" : undefined;
      if (op === "*" && isNumber(expr.lexpr)) return intervalOrBoolTypeOf(expr.rexpr, layout, depth + 1);
    }
    return undefined;
  }
  if ("SubLink" in node && node.SubLink) {
    const type = node.SubLink.subLinkType as string;
    return type === "EXISTS_SUBLINK" || type === "ANY_SUBLINK" || type === "ALL_SUBLINK" ? "bool" : undefined;
  }
  if ("FuncCall" in node && node.FuncCall) {
    const name = extractQualifiedNameLast(node.FuncCall.funcname ?? []).toLowerCase();
    const args = node.FuncCall.args ?? [];
    if (name === "bool_and" || name === "bool_or" || name === "every") return "bool";
    if (name === "age") return "interval";
    if (name === "sum" || name === "avg") {
      return intervalOrBoolTypeOf(args[0], layout, depth + 1) === "interval" ? "interval" : undefined;
    }
    if (!PASS_THROUGH_FUNCTIONS.has(name) || !args[0]) return undefined;
    const first = intervalOrBoolTypeOf(args[0], layout, depth + 1);
    return first ?? ((name === "lag" || name === "lead") && args[2] ? intervalOrBoolTypeOf(args[2], layout, depth + 1) : undefined);
  }
  for (const branch of conditionalBranchNodes(node) ?? []) {
    const t = intervalOrBoolTypeOf(branch, layout, depth + 1);
    if (t !== undefined) return t;
  }
  return undefined;
}

/**
 * For `ARRAY[iv, '24 hours']`: "interval" or "bool" when the array has a quoted
 * element and another element of that type, which the quoted one is then read as. The type
 * is taken from a column or a cast where there is one, and from the value otherwise.
 */
function siblingConstantTypeName(nodes: readonly Node[], values: readonly unknown[], layout: RowLayout): string | undefined {
  let sawUntyped = false;
  let found: string | undefined;
  for (let i = 0; i < nodes.length; i++) {
    const node = nodes[i]!;
    if (isUntypedOperand(node, layout)) {
      if (typeof values[i] === "string") sawUntyped = true;
      continue;
    }
    if (found !== undefined) continue;
    // Beside a JSON element a quoted one stays text: the jsonb comparisons read it themselves.
    if (isJsonTypedExpr(node, layout)) return undefined;
    const declared = declaredTypeNameOf(node, layout);
    if (declared === "interval") found = "interval";
    else if (declared === "bool" || declared === "boolean") found = "bool";
    else if (declared === undefined) {
      const runtime = runtimeConstantTypeName(values[i]);
      if (runtime === "interval" || runtime === "bool") found = runtime;
    }
  }
  return sawUntyped ? found : undefined;
}

/** The name of a number, date or timestamp type the engine worked out for an expression. */
function typedStaticName(type: StaticType | undefined): string | undefined {
  return isNumberStaticType(type) || isTemporalStaticType(type) ? (type as string) : undefined;
}

/**
 * The element type of the array `arr` that `arrayNode` gives, where a constant beside it has
 * to be read as that type: from the expression where it says (a typed column, a cast, an
 * array of typed expressions) and from the array's values otherwise (dates, timestamps,
 * intervals, booleans, numbers).
 */
function arrayElementTypeNameOf(arr: readonly unknown[], arrayNode: Node, layout: RowLayout): string | undefined {
  const arrayType = inputFormTypeOf(arrayNode, layout);
  if (arrayType !== undefined && arrayType.endsWith("[]")) return arrayType.slice(0, -2);
  const typed = typedStaticName(staticArrayElementType(arrayNode, layout));
  if (typed !== undefined) return typed;
  if ("A_ArrayExpr" in arrayNode && arrayNode.A_ArrayExpr) {
    const jsonb = (arrayNode.A_ArrayExpr.elements ?? []).some(
      (el) => isJsonTypedExpr(el, layout) && !isPlainJsonExpr(el, layout)
    );
    if (jsonb) return "jsonb";
    // `ARRAY[flag]`, `ARRAY[iv]`: also when every element is NULL on this row.
    for (const el of arrayLiteralLeafNodes(arrayNode.A_ArrayExpr.elements ?? [])) {
      const declared = declaredTypeNameOf(el, layout);
      if (declared === "interval") return "interval";
      if (declared === "bool" || declared === "boolean") return "bool";
    }
  }
  let first: unknown = arr;
  while (Array.isArray(first)) first = first.find((el) => el !== null && el !== undefined);
  return runtimeConstantTypeName(first);
}

/**
 * `array || 'literal'`: Postgres takes the quoted side for an array of the other side's type,
 * so `ia || '{5,6}'` adds two elements and `ia || '5'` is "malformed array literal". Where
 * neither the expression nor the values say what the elements are, they are text.
 */
function readArrayConcatConstant(text: string, arr: unknown, arrayNode: Node, layout: RowLayout): unknown {
  if (Array.isArray(arr)) {
    // A jsonb value that is a JSON array is not an SQL array.
    if (isJsonTypedExpr(arrayNode, layout)) return text;
  } else if (arr !== null && arr !== undefined) return text;
  // A NULL beside the literal: an array only where the expression says so.
  else if (!isSqlArrayExpr(arrayNode, layout)) return text;
  const elementType = arrayElementTypeNameOf(Array.isArray(arr) ? arr : [], arrayNode, layout) ?? "text";
  const typeName = constantInputTypeName(`${elementType}[]`);
  return typeName === undefined ? text : readConstantInput(text, typeName);
}

/** True when the expression says that it is an SQL array: a column or cast of an array type, `ARRAY[...]`. */
function isSqlArrayExpr(node: Node, layout: RowLayout): boolean {
  return inputFormTypeOf(node, layout)?.endsWith("[]") === true || staticArrayElementType(node, layout) !== undefined;
}

/**
 * `array_position(array, value)`: an untyped literal or parameter on one side is read as the
 * other side's type, as Postgres resolves the pair. The type is taken from the expression
 * where it says (a uuid, time or bytea column, a cast, a typed array) and from the value
 * otherwise (dates, timestamps, intervals, booleans, numbers).
 */
function readArrayPositionConstants(args: unknown[], rawArgs: readonly Node[], layout: RowLayout): void {
  const arrayNode = rawArgs[0];
  const valueNode = rawArgs[1];
  if (!arrayNode || !valueNode) return;
  if (typeof args[1] === "string" && isUntypedOperand(valueNode, layout) && Array.isArray(args[0])) {
    const arrayType = inputFormTypeOf(arrayNode, layout);
    // `ARRAY[tm, '17:00']`: the quoted elements are of the array's type too.
    if (arrayType !== undefined && arrayType.endsWith("[]")) args[0] = readUntypedAs(args[0], arrayNode, arrayType, layout);
    const elementType = arrayElementTypeNameOf(args[0] as unknown[], arrayNode, layout);
    if (elementType !== undefined) args[1] = readConstantInput(args[1], elementType);
  } else if (typeof args[0] === "string" && isUntypedOperand(arrayNode, layout) && !isUntypedOperand(valueNode, layout)) {
    const valueType = inputFormTypeOf(valueNode, layout);
    let elementType = valueType !== undefined && !valueType.endsWith("[]") ? valueType : undefined;
    elementType ??= typedStaticName(staticTypeOf(valueNode, layout));
    elementType ??= runtimeConstantTypeName(args[1]) ?? (typeof args[1] === "string" ? "text" : undefined);
    if (elementType !== undefined && constantInputTypeName(`${elementType}[]`) !== undefined) {
      args[0] = readConstantInput(args[0], `${elementType}[]`);
    }
  }
}

/**
 * `val` as it is compared with the expression `other`: an untyped literal or parameter
 * beside a uuid, time, timetz, bytea or array expression is read as a value of that type
 * (see `inputFormTypeOf`); everything else is returned unchanged. Two row constructors are
 * taken field by field.
 */
function readAsOperandOf(val: unknown, node: Node | undefined, other: Node | undefined, layout: RowLayout): unknown {
  if (!node || !other) return val;
  if (typeof val === "string" || Array.isArray(val)) {
    const typeName = inputFormTypeOf(other, layout);
    return typeName === undefined ? val : readUntypedAs(val, node, typeName, layout);
  }
  if (val instanceof SqlRowTuple && "RowExpr" in node && node.RowExpr && "RowExpr" in other && other.RowExpr) {
    const fields = node.RowExpr.args ?? [];
    const otherFields = other.RowExpr.args ?? [];
    if (fields.length !== otherFields.length || fields.length !== val.elements.length) return val;
    let out: unknown[] | null = null;
    for (let i = 0; i < fields.length; i++) {
      const read = readAsOperandOf(val.elements[i], fields[i], otherFields[i], layout);
      if (read === val.elements[i]) continue;
      out ??= val.elements.slice();
      out[i] = read;
    }
    return out === null ? val : new SqlRowTuple(out);
  }
  return val;
}

/** Operators whose two sides have one type, so that an untyped side is read as the other's. */
function isSameTypeOperator(op: string): boolean {
  return normalizeComparisonOp(op) !== null || op === "@>" || op === "<@" || op === "&&";
}

/**
 * Reads the constants of `node` that stand beside a uuid, time, timetz, bytea or array
 * expression, as the comparisons will at run time, so that a constant the engine cannot read
 * is refused when the query is compiled and not on the first row that reaches it.
 * Subqueries are checked where they are compiled.
 */
export function checkConstantOperands(node: Node | undefined, layout: RowLayout, params: readonly unknown[]): void {
  if (!node) return;
  const constantText = (operand: Node | undefined): string | undefined => {
    if (!operand) return undefined;
    if ("A_Const" in operand && operand.A_Const) {
      const value = decodeLiveConst(operand.A_Const);
      return typeof value === "string" ? value : undefined;
    }
    if ("ParamRef" in operand && operand.ParamRef) {
      const idx = (operand.ParamRef.number ?? 1) - 1;
      if (idx < 0 || idx >= params.length) return undefined;
      const value = liveParamValue(params[idx]);
      return typeof value === "string" ? value : undefined;
    }
    return undefined;
  };
  const checkPair = (a: Node | undefined, b: Node | undefined): void => {
    if (!a || !b) return;
    if ("RowExpr" in a && a.RowExpr && "RowExpr" in b && b.RowExpr) {
      const aFields = a.RowExpr.args ?? [];
      const bFields = b.RowExpr.args ?? [];
      if (aFields.length === bFields.length) aFields.forEach((field, i) => checkPair(field, bFields[i]));
      return;
    }
    for (const [constant, typed] of [[a, b], [b, a]] as const) {
      const typeName = inputFormTypeOf(typed, layout);
      if (typeName === undefined) continue;
      const text = constantText(constant);
      if (text !== undefined) readConstantInput(text, typeName);
      else if (typeName.endsWith("[]") && "A_ArrayExpr" in constant && constant.A_ArrayExpr) {
        for (const element of constant.A_ArrayExpr.elements ?? []) {
          const elementText = constantText(element);
          if (elementText !== undefined) readConstantInput(elementText, typeName.slice(0, -2));
        }
      }
    }
  };
  const visit = (current: Node): void => {
    if ("SubLink" in current && current.SubLink) {
      if (current.SubLink.testexpr) visit(current.SubLink.testexpr);
      return;
    }
    if ("A_Expr" in current && current.A_Expr) {
      const expr = current.A_Expr;
      const items = expr.rexpr && "List" in expr.rexpr ? (expr.rexpr.List?.items ?? []) : [];
      const kind = expr.kind;
      if (kind === "AEXPR_IN") for (const item of items) checkPair(expr.lexpr, item);
      else if (kind?.includes("BETWEEN")) for (const item of items.slice(0, 2)) checkPair(expr.lexpr, item);
      else if (kind === "AEXPR_OP_ANY" || kind === "AEXPR_OP_ALL") {
        if (expr.lexpr && expr.rexpr) {
          const lhsType = inputFormTypeOf(expr.lexpr, layout);
          const arrayType = inputFormTypeOf(expr.rexpr, layout);
          const arrayText = constantText(expr.rexpr);
          const lhsText = constantText(expr.lexpr);
          if (lhsType !== undefined && lhsType.endsWith("[]")) {
            // Postgres has no array of arrays to compare an array with.
            throw new LiveSqlValidationError(`could not find array type for data type ${lhsType}`);
          }
          if (lhsType !== undefined) {
            if (arrayText !== undefined) readConstantInput(arrayText, `${lhsType}[]`);
            else if ("A_ArrayExpr" in expr.rexpr && expr.rexpr.A_ArrayExpr) {
              for (const element of expr.rexpr.A_ArrayExpr.elements ?? []) {
                const elementText = constantText(element);
                if (elementText !== undefined) readConstantInput(elementText, lhsType);
              }
            }
          } else if (lhsText !== undefined && arrayType !== undefined && arrayType.endsWith("[]")) {
            readConstantInput(lhsText, arrayType.slice(0, -2));
          }
        }
      } else if (
        kind === "AEXPR_DISTINCT" ||
        kind === "AEXPR_NOT_DISTINCT" ||
        kind === "AEXPR_NULLIF" ||
        (kind === "AEXPR_OP" && isSameTypeOperator(extractQualifiedNameLast(expr.name)))
      ) {
        checkPair(expr.lexpr, expr.rexpr);
      }
    } else if ("CaseExpr" in current && current.CaseExpr?.arg) {
      for (const when of current.CaseExpr.args ?? []) {
        if ("CaseWhen" in when && when.CaseWhen) checkPair(current.CaseExpr.arg, when.CaseWhen.expr);
      }
    }
    for (const child of childExpressionNodes(current)) visit(child);
  };
  visit(node);
}

/**
 * A comparison (`=`, `<>`, `<`, `<=`, `>`, `>=`) or containment (`@>`, `<@`) where one side is
 * a jsonb expression and the other is one too, or an untyped literal or parameter (which
 * Postgres then reads as jsonb): the two are compared as jsonb values. `j = '"a"'` is true
 * for the document that is the string a, and `j = '{"b": 1, "a": 2}'` whatever the order of
 * the keys. Undefined when the operator or the operands are not of that kind; the general
 * comparison then applies.
 */
function jsonbComparison(
  opName: string,
  l: unknown,
  r: unknown,
  lNode: Node,
  rNode: Node,
  ctx: EvalContext
): boolean | null | undefined {
  if (!isJsonbComparisonOp(opName)) return undefined;
  const layout = ctx.layout;
  const lJson = isJsonTypedExpr(lNode, layout);
  const rJson = isJsonTypedExpr(rNode, layout);
  if (!lJson && !rJson) return undefined;
  if (!(lJson || isUntypedOperand(lNode, layout)) || !(rJson || isUntypedOperand(rNode, layout))) return undefined;
  return jsonbCompareValues(opName, l, lJson, r, rJson, ctx);
}

/**
 * For the value and the default of LAG or LEAD: which of the two is a quoted literal or a
 * parameter while the other is a json/jsonb value. Postgres then reads the quoted one as a
 * document too. Undefined when neither is.
 */
function untypedSideOfJsonPair(value: Node, fallback: Node, layout: RowLayout): "value" | "default" | undefined {
  if (isUntypedOperand(fallback, layout)) return isJsonTypedExpr(value, layout) ? "default" : undefined;
  if (isUntypedOperand(value, layout)) return isJsonTypedExpr(fallback, layout) ? "value" : undefined;
  return undefined;
}

function isUntypedOperand(node: Node, layout: RowLayout): boolean {
  return "ParamRef" in node || staticTypeOf(node, layout) === "unknown";
}

/**
 * For `j = ANY (array)` with a jsonb `j`: says, per element of the array's value, whether it
 * is a jsonb value (true) or the text of one (false, an untyped literal or a parameter).
 * Null when the array is not one of jsonb values, as far as the expression says.
 */
function jsonbArrayElements(
  opName: string,
  lNode: Node,
  arrayNode: Node,
  layout: RowLayout
): ((index: number) => boolean) | null {
  if (!isJsonbComparisonOp(opName) || !isJsonTypedExpr(lNode, layout)) return null;
  if ("TypeCast" in arrayNode && arrayNode.TypeCast?.typeName) {
    const tn = arrayNode.TypeCast.typeName;
    const names = extractStringList(tn.names);
    const isArray = Boolean(tn.arrayBounds && tn.arrayBounds.length > 0);
    return isArray && isJsonTypeName(names[names.length - 1]) ? () => true : null;
  }
  if ("A_ArrayExpr" in arrayNode && arrayNode.A_ArrayExpr) {
    const kinds: boolean[] = [];
    for (const element of arrayNode.A_ArrayExpr.elements ?? []) {
      if (isJsonTypedExpr(element, layout)) kinds.push(true);
      else if (isUntypedOperand(element, layout)) kinds.push(false);
      else return null;
    }
    return (index) => kinds[index] ?? false;
  }
  return isUntypedOperand(arrayNode, layout) ? () => false : null;
}

/** Scalar kinds in the order jsonb sorts them: null, string, number, boolean. */
function jsonbScalarRank(v: PgJson): number | null {
  if (v === null) return 0;
  if (typeof v === "string") return 1;
  if (typeof v === "boolean") return 3;
  return Array.isArray(v) || v instanceof Map ? null : 2;
}

/**
 * `l op r` for two jsonb values; each is a value of a jsonb expression (`isJson`) or the text
 * of one. Equality and containment are those of `src/where/jsonb.ts`. Ordering is computed
 * between scalars (null < string < number < boolean, numbers as numerics, strings as text of
 * the database's collation) and refused for arrays and objects, whose order in Postgres has
 * historical quirks that are not reproduced here (shape filters refuse them too).
 */
function jsonbCompareValues(
  opName: string,
  l: unknown,
  lJson: boolean,
  r: unknown,
  rJson: boolean,
  ctx: EvalContext
): boolean | null {
  if (l === null || l === undefined || r === null || r === undefined) return null;
  // A value of a jsonb expression is printed as jsonb text; an untyped literal is that text.
  const text = (val: unknown, isJson: boolean) => (isJson || typeof val !== "string" ? jsonbText(val) : val);
  const a = text(l, lJson);
  const b = text(r, rJson);
  const cmp = normalizeComparisonOp(opName);
  try {
    if (opName === "@>") return pgJsonbContains(a, b);
    if (opName === "<@") return pgJsonbContains(b, a);
    if (cmp === "=" || cmp === "!=") return pgJsonbEquals(a, b) === (cmp === "=");
    const da = parsePgJsonb(a);
    const db = parsePgJsonb(b);
    const ra = jsonbScalarRank(da);
    const rb = jsonbScalarRank(db);
    if (ra === null || rb === null) {
      throw new LiveSqlValidationError(
        `operator "${opName}" on jsonb arrays and objects is not supported in live queries`
      );
    }
    let order = ra - rb;
    if (order === 0 && typeof da === "string" && typeof db === "string") {
      const fallback = ctx.textOrder?.databaseDefault;
      if (fallback && !fallback.byteOrder) refuseTextOrder(fallback, `"${opName}" on jsonb strings`);
      order = compareCodePoints(da, db);
    } else if (order === 0 && typeof da === "boolean") {
      order = Number(da) - Number(db);
    } else if (order === 0 && da !== null && db !== null) {
      order = (da as PgNumeric).compare(db as PgNumeric);
    }
    return cmp === "<" ? order < 0 : cmp === "<=" ? order <= 0 : cmp === ">" ? order > 0 : order >= 0;
  } catch (err) {
    if (err instanceof LiveSqlValidationError) throw err;
    throw new LiveSqlValidationError(err instanceof Error ? err.message : String(err));
  }
}

/** Whether all non-NULL values are numbers, all are strings, all booleans, or all timestamps. */
function isOneScalarKind(items: Array<{ val: unknown }>): boolean {
  let kind: string | undefined;
  for (const { val } of items) {
    if (val === null || val === undefined) continue;
    let own: string = typeof val;
    if (own === "bigint" || val instanceof PgNumeric || val instanceof SqlFloat) own = "number";
    if (val instanceof SqlTimestamp || val instanceof Date) own = "timestamp";
    else if (val instanceof SqlInterval) own = "interval";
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
  if ("TypeCast" in node && (node.TypeCast?.typeName?.arrayBounds?.length ?? 0) > 0) return true;
  if ("FuncCall" in node && node.FuncCall) {
    if (extractQualifiedNameLast(node.FuncCall.funcname).toLowerCase() === "array_agg") return true;
  }
  if ("ColumnRef" in node && node.ColumnRef) {
    const names = extractStringList(node.ColumnRef.fields);
    const resolved = ctx.layout.resolve(names[names.length - 2], names[names.length - 1] ?? "");
    if (resolved.kind !== "local" && resolved.kind !== "outer") return false;
    return /^_|\[\]$/.test(resolved.typeName ?? "");
  }
  // What is computed from arrays: `ia || 1`, `coalesce(ia, ARRAY[0])`, a slice.
  return isSqlArrayExpr(node, ctx.layout);
}

function evalBinaryOperator(op: string, l: unknown, r: unknown, int2 = false): unknown {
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
      if (isJsonObjectValue(l) && isJsonObjectValue(r)) {
        // Two JSON objects whose type the query did not show: jsonb || jsonb, as above.
        chargeJsonbConcat(l, r);
        return concatJsonb(l, r);
      }
      const ls = sqlValueToText(l, true);
      const rs = sqlValueToText(r, true);
      chargeBuiltValue(ls.length + rs.length, "the || operator");
      return ls + rs;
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
      return sqlArith(op, l, r, int2);

    case "~~":
      return matchSqlLike(sqlValueToText(l), sqlValueToText(r), false);
    case "!~~":
      return !matchSqlLike(sqlValueToText(l), sqlValueToText(r), false);
    case "~~*":
      return matchSqlLike(sqlValueToText(l), sqlValueToText(r), true);
    case "!~~*":
      return !matchSqlLike(sqlValueToText(l), sqlValueToText(r), true);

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
      if (!isJsonContainer(obj)) return null;
      if (Array.isArray(obj)) {
        // A text key names no element of an array, and an integer no member of an object.
        if (typeof r === "string") return null;
        const idx = toPlainNumber(r);
        if (!Number.isInteger(idx)) return null;
        const resolved = idx < 0 ? obj.length + idx : idx;
        if (resolved < 0 || resolved >= obj.length) return null;
        const elem = obj[resolved];
        return elem === null || elem === JSON_NULL ? JSON_NULL : (elem ?? null);
      }
      if (typeof r === "number" || typeof r === "bigint") return null;
      const key = sqlValueToText(r);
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
      return jsonElementText(extracted);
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
        if (!isJsonContainer(cur)) {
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
        return jsonElementText(cur);
      }
      return cur;
    }
    case "@>": {
      if (Array.isArray(l) && Array.isArray(r)) {
        const lSet = new Set(l.map(canonicalValueKey));
        return r.every((item) => lSet.has(canonicalValueKey(item)));
      }
      const jlText = typeof l === "string" ? l : jsonElementText(l);
      const jrText = typeof r === "string" ? r : jsonElementText(r);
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
      if (isJsonContainer(obj)) {
        return Object.prototype.hasOwnProperty.call(obj, String(r));
      }
      return false;
    }
    default:
      throw new LiveSqlValidationError(`Unsupported SQL operator "${op}"`);
  }
}

/**
 * Charges `jsonb || jsonb` for what it builds: the members kept when both are objects (the
 * right one wins, so a member it replaces is not part of the result), both values otherwise.
 */
/**
 * Charges what `l || r` is about to build, on the paths that answer before
 * `evalBinaryOperator` (which charges its own): arrays, bytea, bit strings, JSON text.
 */
function chargeConcatenation(l: unknown, r: unknown): void {
  chargeBuiltValue(approxValueBytes(l) + approxValueBytes(r), "the || operator");
}

function chargeJsonbConcat(l: unknown, r: unknown): void {
  let bytes = approxValueBytes(l) + approxValueBytes(r);
  if (isJsonObjectValue(l) && isJsonObjectValue(r)) {
    bytes -= 8;
    for (const k of Object.keys(r)) {
      if (Object.hasOwn(l, k)) bytes -= k.length + approxValueBytes(l[k]);
    }
  }
  chargeBuiltValue(bytes, "the || operator");
}

function safeJsonParse(raw: string): unknown {
  try {
    return parseJsonDocument(raw);
  } catch {
    return null;
  }
}

const UNTYPED_ARGUMENT_MATH_FUNCTIONS = new Set([
  "abs", "ceil", "ceiling", "floor", "sign", "round", "trunc", "sqrt", "cbrt", "ln", "exp", "log", "log10",
  "power", "pow",
]);

/** An untyped string literal or a parameter: Postgres picks its type from where it is used. */
function isUntypedArgument(node: Node | undefined): boolean {
  if (!node) return false;
  if ("ParamRef" in node && node.ParamRef) return true;
  return "A_Const" in node && !!node.A_Const && (node.A_Const as { sval?: unknown }).sval !== undefined;
}

/**
 * Gives untyped arguments of a math function the type Postgres resolves them to. Where a
 * function exists for both double precision and numeric, Postgres takes an untyped argument
 * as double precision, its preferred number type: `sqrt('4')`, `abs('-3')` and `round('2.5')`
 * (which is 2, rounding half to even) are float8. `round(v, n)` exists for numeric only, and
 * `trunc('2.5')` is ambiguous in Postgres too.
 */
function resolveUntypedMathArguments(fnName: string, rawArgs: readonly Node[], args: unknown[]): void {
  const untyped = (i: number) => typeof args[i] === "string" && isUntypedArgument(rawArgs[i]);
  if (fnName === "power" || fnName === "pow") {
    // Next to a typed argument, an untyped one is a numeric beside a numeric and a double
    // precision beside anything else (`sqlArith` does that for `^`).
    if (untyped(0) && untyped(1)) {
      args[0] = castSqlScalar(args[0], "float8");
      args[1] = castSqlScalar(args[1], "float8");
    }
    return;
  }
  if (!untyped(0)) return;
  if (args.length >= 2) {
    if (fnName === "round" || fnName === "trunc") args[0] = castSqlScalar(args[0], "numeric");
    return;
  }
  if (fnName === "trunc") {
    throw new LiveSqlValidationError("function trunc(unknown) is not unique; cast the argument to a type");
  }
  args[0] = castSqlScalar(args[0], "float8");
}

const PRINTED_CAST_TEXT_TARGETS = new Set(["text", "varchar", "bpchar", "char", "character", "name"]);

/**
 * A cast of a value held as the text Postgres prints (time, timetz, bytea, bit strings,
 * uuid) to another type. To text it is that text, and Postgres has few other casts from
 * these types: a time to an interval or a timetz, a timetz to a time, a bit string to an
 * integer or to a bit string of another length. Any other would read the text as if it had been written as a constant, so it is
 * refused as Postgres refuses it. Undefined where the general cast is right.
 */
function castPrintedValue(val: unknown, from: string, typeNameNode: TypeName): { value: unknown } | undefined {
  const names = extractStringList(typeNameNode.names).map((n) => n.toLowerCase());
  const target = constantInputTypeName(names[names.length - 1]) ?? names[names.length - 1] ?? "";
  const isArray = Boolean(typeNameNode.arrayBounds && typeNameNode.arrayBounds.length > 0);
  if (!isArray) {
    if (PRINTED_CAST_TEXT_TARGETS.has(target) || target === from) return undefined;
    if (isBitTypeName(from) && isBitTypeName(target)) return undefined;
    if (from === "time" && target === "interval") return undefined;
    if (isTimeTypeName(from) && isTimeTypeName(target)) return undefined;
    const isNull = val === null || val === undefined;
    const integer = target === "int4" || target === "int" || target === "integer" ? "int4" : target === "int8" || target === "bigint" ? "int8" : null;
    if (from === "bit" && integer !== null) {
      return { value: isNull ? null : bitStringToInteger(val as string, integer) };
    }
  }
  throw new LiveSqlValidationError(`cannot cast type ${from} to ${target}${isArray ? "[]" : ""}`);
}

const PRINTED_SIZE_FUNCTIONS = new Set(["length", "octet_length", "bit_length"]);
const TEXT_ARGUMENT_FUNCTIONS = new Set([
  "lower", "upper", "initcap", "length", "char_length", "character_length", "octet_length", "bit_length",
  "btrim", "trim", "ltrim", "rtrim", "substr", "substring", "left", "right", "replace", "split_part",
  "strpos", "position", "starts_with", "reverse", "repeat", "lpad", "rpad", "regexp_replace",
]);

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
    return sqlCompareTriBool("=", a, b) === true ? null : nullifResult(a, b, rawArgs[0], rawArgs[1], ctx.layout);
  }

  if (fnName === "date_trunc" && rawArgs.length === 2 && staticTypeOf(rawArgs[1]!, ctx.layout) === "unknown") {
    // A quoted value or a NULL could be a timestamp, a timestamptz or an interval.
    const fieldType = staticTypeOf(rawArgs[0]!, ctx.layout) === "unknown" ? "unknown" : "text";
    throw new LiveSqlValidationError(`function date_trunc(${fieldType}, unknown) is not unique`);
  }
  const args = rawArgs.map((a) => evalSqlExpr(a, tuple, ctx));
  if (UNTYPED_ARGUMENT_MATH_FUNCTIONS.has(fnName)) resolveUntypedMathArguments(fnName, rawArgs, args);

  // Non-strict functions (handle NULL args themselves)
  switch (fnName) {
    case "concat": {
      const parts = args.map((a) => (a === null || a === undefined ? "" : sqlValueToText(a)));
      chargeBuiltValue(totalLength(parts), "concat()");
      return parts.join("");
    }
    case "concat_ws": {
      const sep = args[0];
      if (sep === null || sep === undefined) return null;
      const parts = args
        .slice(1)
        .filter((a) => a !== null && a !== undefined)
        .map((a) => sqlValueToText(a));
      const sepText = sqlValueToText(sep);
      chargeBuiltValue(
        totalLength(parts) + sepText.length * Math.max(0, parts.length - 1),
        "concat_ws()"
      );
      return parts.join(sepText);
    }
    case "json_build_object":
    case "jsonb_build_object": {
      chargeBuiltValue(approxValueBytes(args), `${fnName}()`);
      const out: Record<string, unknown> = {};
      for (let i = 0; i + 1 < args.length; i += 2) {
        const k = args[i];
        if (k === null || k === undefined) {
          throw new LiveSqlValidationError("null value not allowed for object key");
        }
        setOwn(out, sqlValueToText(k), sqlValueToJsonDocument(args[i + 1]));
      }
      return out;
    }
    case "json_build_array":
    case "jsonb_build_array":
      chargeBuiltValue(approxValueBytes(args), `${fnName}()`);
      return args.map(sqlValueToJsonDocument);
    case "num_nonnulls":
      return args.filter((a) => a !== null && a !== undefined).length;
    case "num_nulls":
      return args.filter((a) => a === null || a === undefined).length;
    case "array_position": {
      // The array and the value searched for have one type: a quoted value beside a typed
      // one is read as that type (`array_position(ARRAY[tm], '16:05')` finds 16:05:00).
      readArrayPositionConstants(args, rawArgs, ctx.layout);
      if (!Array.isArray(args[0])) return null;
      const elements = args[0] as unknown[];
      if (elements.some((el) => Array.isArray(el))) {
        throw new LiveSqlValidationError("searching for elements in multidimensional arrays is not supported");
      }
      let from = 0;
      if (args.length >= 3) {
        if (args[2] === null || args[2] === undefined) {
          throw new LiveSqlValidationError("initial position must not be null");
        }
        from = Math.max(0, Math.trunc(toPlainNumber(args[2])) - 1);
      }
      // Not strict: a NULL searched for finds a NULL element.
      // The array and the value searched for are "anycompatible": Postgres converts both to
      // their common type before it compares, so a numeric array searched for a float8 is
      // compared as float8 (and 0.10000000000000001 is found by 0.1::float8).
      let common: StaticType | undefined;
      for (const v of [...elements, args[1]]) {
        if (!isSqlNumber(v)) continue;
        const t = runtimeStaticType(v);
        if (common === undefined || NUMBER_TYPE_RANK[t]! > NUMBER_TYPE_RANK[common]!) common = t;
      }
      const keyOf = (v: unknown) => canonicalValueKey(common === undefined ? v : widenToStaticType(v, common));
      const key = keyOf(args[1]);
      for (let i = from; i < elements.length; i++) {
        if (keyOf(elements[i]) === key) return i + 1;
      }
      return null;
    }
  }

  if (TEXT_ARGUMENT_FUNCTIONS.has(fnName)) {
    // A function of text given a bytea value, a bit string, a time or a uuid: these are held
    // as the text Postgres prints, which is not what the function is asked about. The size
    // functions count bytes and bits; the others are refused.
    for (let i = 0; i < rawArgs.length; i++) {
      const printed = printedScalarTypeOf(rawArgs[i], ctx.layout);
      if (printed === undefined) continue;
      const sized = PRINTED_SIZE_FUNCTIONS.has(fnName) && rawArgs.length === 1 && (printed === "bytea" || isBitTypeName(printed));
      if (!sized) throw new LiveSqlValidationError(`function ${fnName}(${printed}) is not supported in live queries`);
      const value = args[0];
      return value === null || value === undefined ? null : sizeOfPrintedValue(fnName, printed, value as string);
    }
  }

  // Strict functions: if any argument is NULL, return NULL
  if (args.some((a) => a === null || a === undefined)) {
    return null;
  }

  switch (fnName) {
    // String functions
    case "lower":
      return sqlValueToText(args[0]).toLowerCase();
    case "upper":
      return sqlValueToText(args[0]).toUpperCase();
    case "initcap":
      return sqlValueToText(args[0])
        .toLowerCase()
        .replace(/(?:^|[^a-z0-9])[a-z]/g, (m) => m.toUpperCase());
    case "length":
    case "char_length":
    case "character_length":
      return codePointLength(sqlValueToText(args[0]));
    case "octet_length":
      return Buffer.byteLength(sqlValueToText(args[0]), "utf8");
    case "bit_length":
      return Buffer.byteLength(sqlValueToText(args[0]), "utf8") * 8;
    case "btrim":
    case "trim": {
      const s = sqlValueToText(args[0]);
      return args.length < 2 ? trimSpaces(s) : trimChars(s, sqlValueToText(args[1]));
    }
    case "ltrim": {
      const s = sqlValueToText(args[0]);
      return args.length < 2
        ? trimSpaces(s, "left")
        : trimChars(s, sqlValueToText(args[1]), "left");
    }
    case "rtrim": {
      const s = sqlValueToText(args[0]);
      return args.length < 2
        ? trimSpaces(s, "right")
        : trimChars(s, sqlValueToText(args[1]), "right");
    }
    case "substr":
    case "substring": {
      const start1 = toPlainNumber(args[1]);
      if (
        (fnName === "substring" && (typeof args[1] === "string" || typeof args[2] === "string")) ||
        Number.isNaN(start1) ||
        (args.length >= 3 && Number.isNaN(toPlainNumber(args[2])))
      ) {
        // `substring(s from 'regex')`, `substring(s similar p escape e)`. A quoted second
        // argument is a pattern to Postgres, also when it holds digits.
        throw new LiveSqlValidationError(
          `${fnName}() with a pattern is not supported in live queries; give a start position`
        );
      }
      const chars = [...sqlValueToText(args[0])];
      const startIdx = Math.max(0, start1 - 1);
      if (args.length >= 3) {
        const len = Math.max(0, toPlainNumber(args[2]) + Math.min(0, start1 - 1));
        return chars.slice(startIdx, startIdx + len).join("");
      }
      return chars.slice(startIdx).join("");
    }
    case "left": {
      const chars = [...sqlValueToText(args[0])];
      const n = toPlainNumber(args[1]);
      return (n >= 0 ? chars.slice(0, n) : chars.slice(0, Math.max(0, chars.length + n))).join("");
    }
    case "right": {
      const chars = [...sqlValueToText(args[0])];
      const n = toPlainNumber(args[1]);
      if (n === 0) return "";
      if (n > 0) return chars.slice(-n).join("");
      return chars.slice(Math.min(chars.length, -n)).join("");
    }
    case "replace": {
      const source = sqlValueToText(args[0]);
      const search = sqlValueToText(args[1]);
      // PostgreSQL returns the string unchanged when it or the search string is empty.
      if (source.length === 0 || search.length === 0) return source;
      const parts = source.split(search);
      const replacement = sqlValueToText(args[2]);
      chargeBuiltValue(
        totalLength(parts) + replacement.length * (parts.length - 1),
        "replace()"
      );
      return parts.join(replacement);
    }
    case "split_part": {
      const delimiter = sqlValueToText(args[1]);
      const idx = toPlainNumber(args[2]);
      if (idx === 0) {
        throw new LiveSqlValidationError("field position must not be zero");
      }
      // An empty delimiter does not split: the whole string is the only field.
      const source = sqlValueToText(args[0]);
      const parts = delimiter === "" ? [source] : source.split(delimiter);
      const resolved = idx > 0 ? idx - 1 : parts.length + idx;
      return parts[resolved] ?? "";
    }
    case "strpos":
    case "position": {
      // Note: Postgres `POSITION(sub IN str)` parses as `position(str, sub)`!
      const hay = sqlValueToText(args[0]);
      const needle = sqlValueToText(args[1]);
      if (needle.length === 0) return 1;
      const idx = hay.indexOf(needle);
      return idx === -1 ? 0 : [...hay.slice(0, idx)].length + 1;
    }
    case "starts_with":
      return sqlValueToText(args[0]).startsWith(sqlValueToText(args[1]));
    case "reverse":
      return [...sqlValueToText(args[0])].reverse().join("");
    case "repeat": {
      const unit = sqlValueToText(args[0]);
      const times = Math.max(0, Math.floor(toPlainNumber(args[1])) || 0);
      chargeBuiltValue(unit.length * times, "repeat()");
      return unit.repeat(times);
    }
    case "lpad":
    case "rpad": {
      const len = Math.max(0, Math.floor(toPlainNumber(args[1])) || 0);
      const str = sqlValueToText(args[0]);
      const fill = args.length >= 3 ? sqlValueToText(args[2]) : " ";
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
      const flagsRaw = args.length >= 4 ? sqlValueToText(args[3]) : "";
      return regexReplace(
        sqlValueToText(args[0]),
        sqlValueToText(args[1]),
        sqlValueToText(args[2]),
        flagsRaw
      );
    }

    // Math functions: each keeps the type Postgres gives its result.
    case "abs":
      return sqlAbs(args[0]);
    case "ceil":
    case "ceiling":
      return sqlRoundingFunction("ceil", args[0]);
    case "floor":
      return sqlRoundingFunction("floor", args[0]);
    case "sign":
      return sqlRoundingFunction("sign", args[0]);
    case "round":
    case "trunc":
      return args.length < 2
        ? sqlRoundingFunction(fnName, args[0])
        : sqlRoundTo(fnName, args[0], args[1]);
    case "mod":
      return sqlArith("%", args[0], args[1]);
    case "power":
    case "pow":
      return sqlArith("^", args[0], args[1]);
    case "sqrt":
    case "cbrt":
    case "ln":
    case "exp":
    case "log10":
      return sqlFloatFunction(fnName, args[0]);
    case "log":
      if (args.length >= 2) {
        throw new LiveSqlValidationError(
          "log(base, value) is not supported in live queries; use ln(value::float8) / ln(base::float8)"
        );
      }
      return sqlFloatFunction("log", args[0]);

    // Array & JSON helpers
    case "cardinality": {
      if (!Array.isArray(args[0])) return 0;
      // Every element of every dimension: 6 for `{{1,2,3},{4,5,6}}`.
      let count = 1;
      for (const n of sqlArrayDimensions(args[0], rawArgs[0], ctx.layout)) count *= n;
      return count;
    }
    case "array_length": {
      if (!Array.isArray(args[0])) return null;
      const dim = toPlainNumber(args[1]);
      const dims = sqlArrayDimensions(args[0], rawArgs[0], ctx.layout);
      if (!Number.isInteger(dim) || dim < 1 || dim > dims.length) return null;
      return dims[0] === 0 ? null : dims[dim - 1]!;
    }
    case "to_json":
    case "to_jsonb":
      return sqlValueToJsonDocument(args[0]);

    // Date/time
    case "date_part":
      return sqlExtract(args[0], args[1], true);
    case "extract":
      return sqlExtract(args[0], args[1], false);
    case "date_trunc":
      if (args.length !== 2) {
        throw new LiveSqlValidationError(
          "date_trunc() with a time zone is not supported in live queries"
        );
      }
      return sqlDateTrunc(args[0], args[1]);
    case "age":
      if (args.length !== 2) {
        throw new LiveSqlValidationError(
          "age() with one argument depends on the current date and is not supported in live queries"
        );
      }
      return sqlAge(args[0], args[1]);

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
    return BigInt(matchingTuples.length);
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
      // Text sorts by the collation, which is only known here when it is byte order.
      if (deduped.filter((item) => typeof item.val === "string").length > 1) {
        checkTextOrderForNodes(ctx, [firstArg], `${fnName}(DISTINCT)`);
      }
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
      return BigInt(c);
    }
    case "sum":
    case "avg": {
      const state = newSumState();
      for (const { val } of values) {
        if (val === null || val === undefined) continue;
        sumStateAdd(state, fnName, val, 1);
      }
      return fnName === "sum" ? sumStateSum(state) : sumStateAvg(state);
    }
    case "min":
    case "max": {
      const wantMin = fnName === "min";
      let best: unknown = null;
      let checked = false;
      for (const { val } of values) {
        if (val === null || val === undefined) continue;
        if (best === null) {
          best = val;
        } else {
          if (!checked && typeof val === "string" && typeof best === "string") {
            checkTextOrderForNodes(ctx, [firstArg], `${fnName}()`);
            checked = true;
          }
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
      // A JSON aggregate holds each value as it sits in a JSON document. `values` holds each
      // matching row's argument (deduplicated under DISTINCT).
      const element = fnName === "array_agg" ? (v: unknown) => v ?? null : sqlValueToJsonDocument;
      const items = values.map((v) => element(v.val));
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
        if (pieces.length > 0) pieces.push(sqlValueToText(sep));
        pieces.push(sqlValueToText(item.val));
      }
      chargeBuiltValue(totalLength(pieces), "string_agg()");
      return pieces.length === 0 && values.every((v) => v.val === null || v.val === undefined)
        ? null
        : pieces.join("");
    }
    case "bit_and":
    case "bit_or":
    case "bit_xor": {
      const op = fnName === "bit_and" ? "&" : fnName === "bit_or" ? "|" : "#";
      // Postgres has these for smallint, integer, bigint and bit strings only. A bit string
      // is held as the text Postgres prints, so the expression has to say that it is one.
      const bitType = firstArg ? printedScalarTypeOf(firstArg, ctx.layout) : undefined;
      const ofBits = isBitTypeName(bitType);
      if (firstArg && !ofBits && isUntypedOperand(firstArg, ctx.layout)) {
        throw new LiveSqlValidationError(`function ${fnName}(unknown) is not unique`);
      }
      let acc: unknown = null;
      for (const { val } of values) {
        if (val === null || val === undefined) continue;
        if (ofBits) {
          acc = acc === null ? val : bitStringOperator(op, acc, val);
          continue;
        }
        const isInteger = typeof val === "bigint" || (typeof val === "number" && Number.isInteger(val));
        if (!isInteger || bitType !== undefined) {
          throw new LiveSqlValidationError(`function ${fnName}(${bitType ?? sqlTypeNameOf(val)}) does not exist`);
        }
        acc = acc === null ? sqlArith("|", val, 0) : sqlArith(op, acc, val);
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
  const textChecked = new Set<SortBy>();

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
      if (typeof av === "string" && typeof bv === "string" && !textChecked.has(s)) {
        checkTextOrderForNodes(ctx, [s.node], "ORDER BY");
        textChecked.add(s);
      }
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

interface RunningAggregate {
  add(val: unknown): void;
  result(): unknown;
}

/**
 * An aggregate that takes one value at a time, for window frames that only grow. After each
 * `add`, `result` is what {@link evaluateAggregateCall} returns for the values so far: both
 * keep the same state ({@link newSumState} for sums and averages) and compare with the same
 * function, so the answers and the refusals are the same. Null for an aggregate that has no
 * such form here.
 */
function createRunningAggregate(fnName: string, firstArg: Node | undefined, ctx: EvalContext): RunningAggregate | null {
  let count = 0;
  switch (fnName) {
    case "count":
      return {
        add: (val) => {
          if (val !== null && val !== undefined) count++;
        },
        result: () => BigInt(count),
      };
    case "sum":
    case "avg": {
      const state = newSumState();
      return {
        add: (val) => {
          if (val !== null && val !== undefined) sumStateAdd(state, fnName, val, 1);
        },
        result: () => (fnName === "sum" ? sumStateSum(state) : sumStateAvg(state)),
      };
    }
    case "min":
    case "max": {
      const sign = fnName === "min" ? -1 : 1;
      let best: unknown = null;
      let checked = false;
      return {
        add: (val) => {
          if (val === null || val === undefined) return;
          if (best === null) {
            best = val;
            return;
          }
          if (!checked && typeof val === "string" && typeof best === "string") {
            checkTextOrderForNodes(ctx, [firstArg], `${fnName}()`);
            checked = true;
          }
          if (sqlCompareNonNull(val, best) * sign > 0) best = val;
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
          // As the aggregate, which reads no value after the one that decides it.
          if (!decided && coerceToBool(val) === decisive) decided = true;
        },
        result: () => (count === 0 ? null : decided ? decisive : !decisive),
      };
    }
    default:
      return null;
  }
}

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

  // Ranking & Offset Window Functions
  switch (fnName) {
    // row_number, rank and dense_rank are bigint; percent_rank and cume_dist are float8.
    case "row_number":
      return Array.from({ length: n }, (_, i) => BigInt(i + 1));
    case "rank":
      return Array.from({ length: n }, (_, i) => BigInt(peerStart[i]! + 1));
    case "dense_rank": {
      const out = new Array<bigint>(n);
      let dRank = 1n;
      for (let i = 0; i < n; i++) {
        if (i > 0 && peerStart[i] !== peerStart[i - 1]) dRank++;
        out[i] = dRank;
      }
      return out;
    }
    case "percent_rank": {
      if (n <= 1) return Array.from({ length: n }, () => new SqlFloat(0));
      return Array.from({ length: n }, (_, i) => new SqlFloat(peerStart[i]! / (n - 1)));
    }
    case "cume_dist":
      return Array.from({ length: n }, (_, i) => new SqlFloat((peerEnd[i]! + 1) / n));
    case "ntile": {
      const bucketsRaw = evalSqlExpr(args[0], orderedTuples[0]!, ctx);
      if (bucketsRaw === null || bucketsRaw === undefined) return new Array<null>(n).fill(null);
      // ntile takes an integer; Postgres has no ntile(bigint) or ntile(numeric).
      const bucketCount =
        typeof bucketsRaw === "string" && isUntypedOperand(args[0]!, ctx.layout)
          ? coerceTextLike(bucketsRaw, 0)
          : bucketsRaw;
      if (typeof bucketCount !== "number" || !Number.isInteger(bucketCount)) {
        throw new LiveSqlValidationError(`function ntile(${sqlTypeNameOf(bucketsRaw)}) does not exist`);
      }
      const buckets = bucketCount;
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
      const untypedJsonSide = args.length >= 3 ? untypedSideOfJsonPair(args[0]!, args[2]!, ctx.layout) : undefined;
      // A quoted value or default beside one of a type the engine reads itself (uuid, time,
      // bytea, bit strings, intervals, booleans) is a value of that type.
      const valueUntyped = args.length >= 3 && isUntypedOperand(args[0]!, ctx.layout);
      const defaultUntyped = args.length >= 3 && isUntypedOperand(args[2]!, ctx.layout);
      const untypedSide = valueUntyped === defaultUntyped ? undefined : valueUntyped ? "value" : "default";
      const fromDefault = untypedSide === undefined ? undefined : new Array<boolean>(n);
      for (let i = 0; i < n; i++) {
        const offset =
          args.length >= 2
            ? toPlainNumber(evalSqlExpr(args[1], orderedTuples[i]!, ctx) ?? 1)
            : 1;
        const targetIdx = isLead ? i + offset : i - offset;
        if (targetIdx >= 0 && targetIdx < n) {
          out[i] = evalSqlExpr(args[0], orderedTuples[targetIdx]!, ctx);
        } else {
          out[i] =
            args.length >= 3
              ? evalSqlExpr(args[2], orderedTuples[i]!, ctx)
              : null;
          if (fromDefault) fromDefault[i] = true;
        }
      }
      // The value and the default have one type: `lag(i, 1, 0.5)` is a numeric on every row.
      if (args.length >= 3) {
        // Beside a json/jsonb value a quoted default is a document written as text, and so is
        // a quoted value beside a json/jsonb default: `lag(j, 1, '[1, 2]')` is the array.
        if (fromDefault && untypedJsonSide !== undefined) {
          const textSide = untypedJsonSide === "default";
          return out.map((v, i) =>
            typeof v === "string" && (fromDefault[i] === true) === textSide ? castSqlScalar(v, "jsonb", []) : v
          );
        }
        if (fromDefault && untypedSide !== undefined) {
          const textSide = untypedSide === "default";
          const typedNode = textSide ? args[0]! : args[2]!;
          let typeName = inputFormTypeOf(typedNode, ctx.layout) ?? intervalOrBoolTypeOf(typedNode, ctx.layout);
          if (typeName === undefined && declaredTypeNameOf(typedNode, ctx.layout) === undefined) {
            // The expression does not say: the type of the first value the typed side gave.
            for (let i = 0; i < n; i++) {
              const v: unknown = out[i];
              if ((fromDefault[i] === true) === textSide || v === null || v === undefined) continue;
              const runtime = runtimeConstantTypeName(v);
              if (runtime === "interval" || runtime === "bool") typeName = runtime;
              break;
            }
          }
          if (typeName !== undefined) {
            for (let i = 0; i < n; i++) {
              const v: unknown = out[i];
              if (typeof v === "string" && (fromDefault[i] === true) === textSide) out[i] = readConstantInput(v, typeName);
            }
          }
        }
        // Arrays of two number types: every row gets an array of the common element type.
        const element = commonArrayElementType([args[0], args[2]], ctx.layout);
        if (isNumberStaticType(element) || isTemporalStaticType(element)) {
          return out.map((v) => (Array.isArray(v) ? widenArrayElements(v, element) : v));
        }
        let type = staticCommonType([args[0], args[2]], ctx.layout);
        if (type === undefined) {
          // Not known before the rows are read: the widest number among the results.
          type = "unknown";
          for (const v of out) {
            if (v === null || v === undefined) continue;
            if (!isSqlNumber(v)) return out;
            const t = runtimeStaticType(v);
            if (type === "unknown" || NUMBER_TYPE_RANK[t]! > NUMBER_TYPE_RANK[type]!) type = t;
          }
        }
        if (isNumberStaticType(type) || isTemporalStaticType(type)) return out.map((v) => widenToStaticType(v, type));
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
      ? createRunningAggregate(fnName, args[0], ctx)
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
        const off = toPlainNumber(evalSqlExpr(winDef.startOffset, orderedTuples[i]!, ctx) ?? 0);
        fStart = i - off;
      } else if (frameOpts & FRAMEOPTION_START_OFFSET_FOLLOWING) {
        const off = toPlainNumber(evalSqlExpr(winDef.startOffset, orderedTuples[i]!, ctx) ?? 0);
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
        const off = toPlainNumber(evalSqlExpr(winDef.endOffset, orderedTuples[i]!, ctx) ?? 0);
        fEnd = i - off;
      } else if (frameOpts & FRAMEOPTION_END_OFFSET_FOLLOWING) {
        const off = toPlainNumber(evalSqlExpr(winDef.endOffset, orderedTuples[i]!, ctx) ?? 0);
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
      const nth = toPlainNumber(evalSqlExpr(args[1], orderedTuples[i]!, ctx) ?? 1);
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
