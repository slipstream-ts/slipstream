/**
 * Typed run-time values for the live SQL evaluator, and the Postgres rules for computing with
 * them.
 *
 * The evaluator has no static types: an operator sees two values and has to behave as Postgres
 * would for the types those values have there. So every value says what it is:
 *
 * | Postgres type                  | run-time value                         |
 * |--------------------------------|----------------------------------------|
 * | int2, int4, oid                | JS `number` holding an integer         |
 * | int8                           | `bigint`                               |
 * | numeric                        | `PgNumeric` (exact decimal with scale) |
 * | float4, float8                 | `SqlFloat`                             |
 * | date, timestamp, timestamptz   | `SqlTimestamp`                         |
 * | interval                       | `SqlInterval`                          |
 * | bool                           | `boolean`                              |
 * | text and everything else       | `string`                               |
 *
 * A string next to a typed value is read as that type, the way Postgres reads an untyped
 * literal (`'12' + i`, `d > '2024-02-01'`). Anything that cannot be computed the way Postgres
 * computes it throws a `LiveSqlValidationError` (a 400), never a silently different value.
 *
 * All date/time rules assume the session settings every electric-ts connection applies:
 * DateStyle ISO, TimeZone UTC, IntervalStyle iso_8601.
 */

import { hasOwn, setOwn } from "../own-keys.ts";
import { JSON_NULL, pgArrayParser } from "../pg/oids.ts";
import {
  compareFloat,
  floatTextParts,
  formatPgFloat,
  parsePgFloat,
  parsePgInteger,
  PgNumeric,
  roundHalfEven,
  roundToFloat4,
} from "../where/numeric.ts";
import { canonicalizeUuid } from "../where/pgtypes.ts";
import { LiveSqlValidationError, readBitStringText } from "./pg-ast.ts";

export { PgNumeric };

function fail(message: string): never {
  throw new LiveSqlValidationError(message);
}

// ---------------------------------------------------------------------------------------------
// Value classes

/** A float8 (`single` false) or float4 value. A float4 holds the float32 value widened. */
export class SqlFloat {
  public readonly v: number;
  public readonly single: boolean;

  constructor(v: number, single = false) {
    this.v = v;
    this.single = single;
  }

  public valueOf(): number {
    return this.v;
  }

  /** Postgres text output (shortest digits that read back as the same value). */
  public toString(): string {
    return formatPgFloat(this.v, this.single);
  }

  /** A JSON number; NaN and the infinities, which JSON cannot carry, as Postgres prints them. */
  public toJSON(): number | string {
    if (!Number.isFinite(this.v)) return formatPgFloat(this.v);
    return this.single ? Number(formatPgFloat(this.v, true)) : this.v;
  }
}

/** A SQL `ROW(a, b)` value, as distinct from an array. */
export class SqlRowTuple {
  public readonly elements: readonly unknown[];
  constructor(elements: readonly unknown[]) {
    this.elements = elements;
  }
}

export type SqlTemporalKind = "date" | "timestamp" | "timestamptz";

const MICROS_PER_SECOND = 1_000_000;
const MICROS_PER_DAY_N = 86_400_000_000;
const MICROS_PER_DAY = 86_400_000_000n;
/**
 * Stand-ins for `infinity` / `-infinity`, outside the range of every finite value: the last
 * date Postgres takes (year 5874897) is about 1.9e20 microseconds from 1970, the last
 * timestamp (year 294276) about 9.2e18. They still fit the 72-bit sort key of the store.
 */
export const TEMPORAL_POS_INFINITY = 1n << 70n;
export const TEMPORAL_NEG_INFINITY = -(1n << 70n);

/**
 * A `date`, `timestamp` or `timestamptz` value: microseconds since 1970-01-01 00:00 UTC (a date
 * is its midnight) and the text Postgres prints for it.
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

  public get isInfinite(): boolean {
    return this.micros === TEMPORAL_POS_INFINITY || this.micros === TEMPORAL_NEG_INFINITY;
  }

  public toString(): string {
    return this.raw;
  }

  public toJSON(): string {
    return this.raw;
  }
}

/** An `interval`: months, days and microseconds, kept apart as Postgres keeps them. */
export class SqlInterval {
  public readonly months: number;
  public readonly days: number;
  public readonly micros: bigint;

  constructor(months: number, days: number, micros: bigint) {
    if (Math.abs(months) > 2147483647 || Math.abs(days) > 2147483647) fail("interval out of range");
    if (micros > INT8_MAX || micros < INT8_MIN) fail("interval out of range");
    this.months = months === 0 ? 0 : months;
    this.days = days === 0 ? 0 : days;
    this.micros = micros;
  }

  /** The value Postgres orders intervals by: a month counts as 30 days, a day as 24 hours. */
  public cmpValue(): bigint {
    return this.micros + (BigInt(this.days) + BigInt(this.months) * 30n) * MICROS_PER_DAY;
  }

  /** Postgres text output under IntervalStyle iso_8601. */
  public toString(): string {
    const { months, days, micros } = this;
    if (months === 0 && days === 0 && micros === 0n) return "PT0S";
    const years = Math.trunc(months / 12);
    const mons = months % 12;
    const hours = micros / 3_600_000_000n;
    const rest = micros % 3_600_000_000n;
    const mins = rest / 60_000_000n;
    const secMicros = rest % 60_000_000n;
    let out = "P";
    if (years !== 0) out += `${years}Y`;
    if (mons !== 0) out += `${mons}M`;
    if (days !== 0) out += `${days}D`;
    if (micros !== 0n) {
      out += "T";
      if (hours !== 0n) out += `${hours}H`;
      if (mins !== 0n) out += `${mins}M`;
      if (secMicros !== 0n) {
        const abs = secMicros < 0n ? -secMicros : secMicros;
        const whole = abs / 1_000_000n;
        const frac = (abs % 1_000_000n).toString().padStart(6, "0").replace(/0+$/, "");
        out += `${secMicros < 0n ? "-" : ""}${whole}${frac ? `.${frac}` : ""}S`;
      }
    }
    return out;
  }

  public toJSON(): string {
    return this.toString();
  }
}

// ---------------------------------------------------------------------------------------------
// Numbers

const INT2_MIN = -32768;
const INT2_MAX = 32767;
const INT4_MIN = -2147483648;
const INT4_MAX = 2147483647;
const INT8_MIN = -(1n << 63n);
const INT8_MAX = (1n << 63n) - 1n;

export type SqlNumber = number | bigint | PgNumeric | SqlFloat;

export function isSqlNumber(v: unknown): v is SqlNumber {
  return (
    typeof v === "number" || typeof v === "bigint" || v instanceof PgNumeric || v instanceof SqlFloat
  );
}

/**
 * A JS number is an int4 when it holds one. Values that reach the evaluator from elsewhere
 * (JSON parameters, rows of a test double) can hold other numbers: a larger integer counts as
 * int8 and anything else as float8.
 */
function normNumber(v: SqlNumber): bigint | number | PgNumeric | SqlFloat {
  if (typeof v !== "number") return v;
  if (Number.isInteger(v)) {
    if (v >= INT4_MIN && v <= INT4_MAX) return v === 0 ? 0 : v;
    return Number.isSafeInteger(v) ? BigInt(v) : new SqlFloat(v);
  }
  return new SqlFloat(v);
}

/** 1 int4, 2 int8, 3 numeric, 4 float. */
function numberRank(v: bigint | number | PgNumeric | SqlFloat): 1 | 2 | 3 | 4 {
  if (typeof v === "number") return 1;
  if (typeof v === "bigint") return 2;
  return v instanceof PgNumeric ? 3 : 4;
}

export function toPgNumeric(v: SqlNumber): PgNumeric {
  if (v instanceof PgNumeric) return v;
  if (typeof v === "bigint") return PgNumeric.fromBigInt(v);
  if (v instanceof SqlFloat) return v.single ? PgNumeric.fromFloat4(v.v) : PgNumeric.fromFloat8(v.v);
  if (Number.isSafeInteger(v)) return PgNumeric.fromSafeInteger(v);
  return PgNumeric.fromFloat8(v);
}

/** The value as a float8, rounded the way Postgres' cast rounds it. */
export function toDouble(v: SqlNumber): number {
  if (typeof v === "number") return v;
  if (typeof v === "bigint") return Number(v);
  if (v instanceof SqlFloat) return v.v;
  return v.toNumber();
}

/** A count or offset as a plain JS number; NaN when the value is not a number. */
export function sqlNumberToJs(v: unknown): number {
  if (isSqlNumber(v)) return toDouble(v);
  if (typeof v === "string" && v.trim() !== "") return Number(v);
  return Number.NaN;
}

function checkInt8(v: bigint): bigint {
  if (v > INT8_MAX || v < INT8_MIN) fail("bigint out of range");
  return v;
}

function checkInt4(v: number, int2: boolean): number {
  if (int2) {
    if (v > INT2_MAX || v < INT2_MIN) fail("smallint out of range");
  } else if (v > INT4_MAX || v < INT4_MIN) fail("integer out of range");
  return v === 0 ? 0 : v;
}

function int4Arith(op: string, a: number, b: number, int2: boolean): number {
  switch (op) {
    case "+":
      return checkInt4(a + b, int2);
    case "-":
      return checkInt4(a - b, int2);
    case "*":
      return checkInt4(a * b, int2);
    case "/":
      if (b === 0) fail("division by zero");
      return checkInt4(Math.trunc(a / b), int2);
    case "%":
      if (b === 0) fail("division by zero");
      return checkInt4(a % b, int2);
    case "&":
      return a & b;
    case "|":
      return a | b;
    case "#":
      return a ^ b;
    case "<<":
      return int2 ? ((a << (b & 31)) << 16) >> 16 : a << b;
    case ">>":
      return a >> b;
    default:
      return fail(`operator does not exist: integer ${op} integer`);
  }
}

function int8Arith(op: string, a: bigint, b: bigint): bigint {
  switch (op) {
    case "+":
      return checkInt8(a + b);
    case "-":
      return checkInt8(a - b);
    case "*":
      return checkInt8(a * b);
    case "/":
      if (b === 0n) fail("division by zero");
      return checkInt8(a / b);
    case "%":
      if (b === 0n) fail("division by zero");
      return a % b;
    case "&":
      return a & b;
    case "|":
      return a | b;
    case "#":
      return a ^ b;
    case "<<":
      return BigInt.asIntN(64, a << (b & 63n));
    case ">>":
      return a >> (b & 63n);
    default:
      return fail(`operator does not exist: bigint ${op} bigint`);
  }
}

function numericArith(op: string, a: PgNumeric, b: PgNumeric): PgNumeric {
  switch (op) {
    case "+":
      return a.add(b);
    case "-":
      return a.sub(b);
    case "*":
      return a.mul(b) ?? fail("value overflows numeric format");
    case "/": {
      if (b.isFinite && b.sign === 0) fail("division by zero");
      return a.div(b) ?? fail("value overflows numeric format");
    }
    case "%": {
      if (b.isFinite && b.sign === 0) fail("division by zero");
      return a.mod(b) ?? fail("division by zero");
    }
    case "^":
      return fail(
        "raising a numeric value to a power is not supported in live queries; cast an operand to float8 (for example x::float8 ^ 2)"
      );
    default:
      return fail(`operator does not exist: numeric ${op} numeric`);
  }
}

/** Postgres' `dpow`: the C library's pow() with its own answers for the special cases. */
function floatPower(a: number, b: number): number {
  if (Number.isNaN(a)) return Number.isNaN(b) || b !== 0 ? Number.NaN : 1;
  if (Number.isNaN(b)) return a !== 1 ? Number.NaN : 1;
  if (a === 0 && b < 0) fail("zero raised to a negative power is undefined");
  if (a < 0 && Math.floor(b) !== b) {
    fail("a negative number raised to a non-integer power yields a complex result");
  }
  if (!Number.isFinite(b)) {
    const abs = Math.abs(a);
    if (abs === 1) return 1;
    if (b > 0) return abs > 1 ? Number.POSITIVE_INFINITY : 0;
    return abs > 1 ? 0 : Number.POSITIVE_INFINITY;
  }
  if (!Number.isFinite(a)) {
    if (b === 0) return 1;
    if (a > 0) return b > 0 ? Number.POSITIVE_INFINITY : 0;
    const half = b * 0.5;
    const odd = Math.floor(half) !== half;
    if (b > 0) return odd ? Number.NEGATIVE_INFINITY : Number.POSITIVE_INFINITY;
    return odd ? -0 : 0;
  }
  const result = Math.pow(a, b);
  if (!Number.isFinite(result)) fail("value out of range: overflow");
  if (result === 0 && a !== 0) fail("value out of range: underflow");
  return result;
}

const isInfinity = (v: number): boolean => v === Infinity || v === -Infinity;

function floatArith(op: string, a: number, b: number, single: boolean): SqlFloat {
  let result: number;
  switch (op) {
    case "+":
    case "-":
      result = op === "+" ? a + b : a - b;
      if (single) result = Math.fround(result);
      if (isInfinity(result) && !isInfinity(a) && !isInfinity(b)) fail("value out of range: overflow");
      break;
    case "*":
      result = a * b;
      if (single) result = Math.fround(result);
      if (isInfinity(result) && !isInfinity(a) && !isInfinity(b)) fail("value out of range: overflow");
      if (result === 0 && a !== 0 && b !== 0) fail("value out of range: underflow");
      break;
    case "/":
      // NaN divided by zero is NaN, and anything divided by NaN is NaN: neither is an error.
      if (b === 0 && !Number.isNaN(a)) fail("division by zero");
      result = a / b;
      if (single) result = Math.fround(result);
      if (isInfinity(result) && !isInfinity(a)) fail("value out of range: overflow");
      if (result === 0 && a !== 0 && !isInfinity(b)) fail("value out of range: underflow");
      break;
    case "^":
      return new SqlFloat(floatPower(a, b));
    default:
      return fail(
        `operator does not exist: ${single ? "real" : "double precision"} ${op} ${single ? "real" : "double precision"}`
      );
  }
  return new SqlFloat(result, single);
}

/** The Postgres name of the type a run-time value has, for error messages. */
export function sqlTypeNameOf(v: unknown): string {
  if (v === null || v === undefined) return "unknown";
  if (typeof v === "boolean") return "boolean";
  if (typeof v === "number") {
    return Number.isInteger(v) ? (v >= INT4_MIN && v <= INT4_MAX ? "integer" : "bigint") : "double precision";
  }
  if (typeof v === "bigint") return "bigint";
  if (typeof v === "string") return "text";
  if (v instanceof PgNumeric) return "numeric";
  if (v instanceof SqlFloat) return v.single ? "real" : "double precision";
  if (v instanceof SqlTimestamp) {
    return v.kind === "date"
      ? "date"
      : v.kind === "timestamp"
        ? "timestamp without time zone"
        : "timestamp with time zone";
  }
  if (v instanceof Date) return "timestamp with time zone";
  if (v instanceof SqlInterval) return "interval";
  if (Array.isArray(v)) return "array";
  if (v === JSON_NULL) return "jsonb";
  return v instanceof SqlRowTuple ? "record" : "jsonb";
}

function parseInt4Text(text: string): number {
  const v = parsePgInteger(text);
  if (v === null) fail(`invalid input syntax for type integer: "${clip(text)}"`);
  if (v > BigInt(INT4_MAX) || v < BigInt(INT4_MIN)) {
    fail(`value "${clip(text)}" is out of range for type integer`);
  }
  return Number(v);
}

function parseInt8Text(text: string): bigint {
  const v = parsePgInteger(text);
  if (v === null) fail(`invalid input syntax for type bigint: "${clip(text)}"`);
  if (v > INT8_MAX || v < INT8_MIN) fail(`value "${clip(text)}" is out of range for type bigint`);
  return v;
}

function parseNumericText(text: string): PgNumeric {
  return PgNumeric.parse(text) ?? fail(`invalid input syntax for type numeric: "${clip(text)}"`);
}

function parseFloatText(text: string, single: boolean): SqlFloat {
  const typeName = single ? "real" : "double precision";
  const v = parsePgFloat(text);
  const parts = () => floatTextParts(text.trim().replace(/^[+-]/, ""));
  const outOfRange = (): never => fail(`"${clip(text.trim())}" is out of range for type ${typeName}`);
  if (v === null) {
    // A number too large for a double is out of range, anything else is not a number.
    if (parts() !== null) outOfRange();
    fail(`invalid input syntax for type ${typeName}: "${clip(text)}"`);
  }
  // A number other than zero that is too small for the type is out of range too, as a number
  // that is too large is: Postgres does not read '1e-400' as 0.
  const underflows = (result: number) => result === 0 && (parts()?.coef ?? 0n) !== 0n;
  if (!single) {
    if (underflows(v)) outOfRange();
    return new SqlFloat(v);
  }
  const f = roundToFloat4(v, parts);
  if ((!Number.isFinite(f) && Number.isFinite(v)) || underflows(f)) outOfRange();
  return new SqlFloat(f, true);
}

function clip(text: string): string {
  return text.length > 80 ? `${text.slice(0, 77)}...` : text;
}

/**
 * Reads a string as the type of the value it is combined with, as Postgres does for an untyped
 * literal. Returns the string itself when the other value is text-like.
 */
export function coerceTextLike(text: string, other: unknown): unknown {
  if (typeof other === "number") {
    if (Number.isInteger(other)) {
      return other >= INT4_MIN && other <= INT4_MAX ? parseInt4Text(text) : parseInt8Text(text);
    }
    return parseFloatText(text, false);
  }
  if (typeof other === "bigint") return parseInt8Text(text);
  if (other instanceof PgNumeric) return parseNumericText(text);
  if (other instanceof SqlFloat) return parseFloatText(text, other.single);
  if (typeof other === "boolean") return parseBoolText(text);
  if (other instanceof SqlTimestamp) return parseTemporalInput(text, other.kind);
  if (other instanceof Date) return parseTemporalInput(text, "timestamptz");
  if (other instanceof SqlInterval) return parseIntervalInput(text);
  return text;
}

/**
 * Arithmetic and bit operators on two non-null values, with Postgres' type resolution: the
 * result has the wider of the two operand types (int4 < int8 < numeric < float8), integer
 * results that leave their type's range are errors, and float results that overflow are too.
 * `int2` says both operands are known to be smallint, which only narrows the range check.
 */
export function sqlArith(op: string, l: unknown, r: unknown, int2 = false): unknown {
  if (isTemporalOperand(l) || isTemporalOperand(r)) return temporalArith(op, l, r);
  if (typeof l === "string" && typeof r === "string") {
    return fail(`operator is not unique: unknown ${op} unknown; cast an operand to a type`);
  }
  // `^` exists for double precision and for numeric only, so an untyped operand next to an
  // integer or a float is a double precision, not an integer: `'2.5' ^ 2` is 6.25.
  const asOperand = (text: string, other: unknown) =>
    op === "^" && isSqlNumber(other) && !(other instanceof PgNumeric)
      ? parseFloatText(text, false)
      : coerceTextLike(text, other);
  if (typeof l === "string") l = asOperand(l, r);
  else if (typeof r === "string") r = asOperand(r, l);
  if (!isSqlNumber(l) || !isSqlNumber(r)) {
    return fail(`operator does not exist: ${sqlTypeNameOf(l)} ${op} ${sqlTypeNameOf(r)}`);
  }
  const a = normNumber(l);
  const b = normNumber(r);
  const rank = Math.max(numberRank(a), numberRank(b));
  if (op === "&" || op === "|" || op === "#" || op === "<<" || op === ">>") {
    if (rank > 2) return fail(`operator does not exist: ${sqlTypeNameOf(l)} ${op} ${sqlTypeNameOf(r)}`);
    if (op === "<<" || op === ">>") {
      // The shift count is an int4 whatever the left side is.
      if (typeof a === "number") return int4Arith(op, a, Number(b), int2 && typeof b === "number");
      return int8Arith(op, a as bigint, BigInt(b as number | bigint));
    }
  }
  if (op === "^") {
    if (rank === 3) return numericArith(op, toPgNumeric(a), toPgNumeric(b));
    return new SqlFloat(floatPower(toDouble(a), toDouble(b)));
  }
  switch (rank) {
    case 1:
      return int4Arith(op, a as number, b as number, int2);
    case 2:
      return int8Arith(op, BigInt(a as number | bigint), BigInt(b as number | bigint));
    case 3:
      return numericArith(op, toPgNumeric(a), toPgNumeric(b));
    default: {
      const single = a instanceof SqlFloat && b instanceof SqlFloat && a.single && b.single;
      return floatArith(op, toDouble(a), toDouble(b), single);
    }
  }
}

/** Unary minus, plus, `@` (absolute value) and `~` (bitwise not). */
export function sqlUnary(op: string, v: unknown): unknown {
  if (v instanceof SqlInterval) {
    // Postgres has a prefix minus for intervals and no prefix plus.
    if (op === "-") return new SqlInterval(-v.months, -v.days, -v.micros);
    return fail(`operator does not exist: ${op} interval`);
  }
  if (typeof v === "string") v = parseFloatText(v, false);
  if (!isSqlNumber(v)) return fail(`operator does not exist: ${op} ${sqlTypeNameOf(v)}`);
  const n = normNumber(v);
  switch (op) {
    case "+":
      return n;
    case "-":
      if (typeof n === "number") return checkInt4(-n, false);
      if (typeof n === "bigint") return checkInt8(-n);
      if (n instanceof PgNumeric) return n.neg();
      return new SqlFloat(-n.v, n.single);
    case "@":
      return sqlAbs(n);
    case "~":
      if (typeof n === "number") return ~n;
      if (typeof n === "bigint") return ~n;
      return fail(`operator does not exist: ~ ${sqlTypeNameOf(v)}`);
    default:
      return fail(`Unsupported unary operator "${op}"`);
  }
}

function isDocumentDecimal(v: SqlNumber): v is number {
  return typeof v === "number" && !Number.isSafeInteger(v) && Number.isFinite(v);
}

/** The decimal a finite double prints as (its shortest digits), as an exact numeric. */
function documentDecimal(v: number): PgNumeric {
  return PgNumeric.parse(doubleToPlainDecimal(v)) ?? PgNumeric.fromFloat8(v);
}

/**
 * Orders two numbers as Postgres does: exactly, except that a comparison with a float is made
 * in float8 (so `0.1::float8 = 0.1::numeric`), where NaN equals NaN and sorts last.
 */
export function compareSqlNumbers(x: SqlNumber, y: SqlNumber): number {
  if (typeof x === "number" && typeof y === "number") return compareFloat(x, y);
  // A plain JS number that is no integer is a number of a JSON document (or a JSON parameter):
  // SQL floats are always `SqlFloat`. Such a number is a numeric in Postgres, the decimal its
  // digits spell, so next to an exact value it is compared exactly and not as a float8.
  if (isDocumentDecimal(x)) {
    if (typeof y === "bigint" || y instanceof PgNumeric) return documentDecimal(x).compare(toPgNumeric(y));
  } else if (isDocumentDecimal(y)) {
    if (typeof x === "bigint" || x instanceof PgNumeric) return toPgNumeric(x).compare(documentDecimal(y));
  }
  // An integer beside a plain number that is infinite or NaN is ordered without being rounded
  // to a double first: sort keys order such a pair exactly (`numberSortParts`).
  if (typeof x === "bigint" && typeof y === "number" && !Number.isFinite(y)) return y === -Infinity ? 1 : -1;
  if (typeof y === "bigint" && typeof x === "number" && !Number.isFinite(x)) return x === -Infinity ? -1 : 1;
  const a = normNumber(x);
  const b = normNumber(y);
  const rank = Math.max(numberRank(a), numberRank(b));
  if (rank === 4) return compareFloat(toDouble(a), toDouble(b));
  if (rank === 3) return toPgNumeric(a).compare(toPgNumeric(b));
  const ba = BigInt(a as number | bigint);
  const bb = BigInt(b as number | bigint);
  return ba < bb ? -1 : ba > bb ? 1 : 0;
}

// ---------------------------------------------------------------------------------------------
// Number functions

function requireNumber(fn: string, v: unknown): bigint | number | PgNumeric | SqlFloat {
  if (typeof v === "string") return PgNumeric.parse(v) ?? parseFloatText(v, false);
  if (!isSqlNumber(v)) return fail(`function ${fn}(${sqlTypeNameOf(v)}) does not exist`);
  return normNumber(v);
}

export function sqlAbs(v: unknown): unknown {
  const n = requireNumber("abs", v);
  if (typeof n === "number") return checkInt4(Math.abs(n), false);
  if (typeof n === "bigint") return checkInt8(n < 0n ? -n : n);
  if (n instanceof PgNumeric) return n.abs();
  return new SqlFloat(Math.abs(n.v), n.single);
}

/** `ceil`, `floor`, one-argument `round` and `trunc`, and `sign`. */
export function sqlRoundingFunction(
  fn: "ceil" | "floor" | "round" | "trunc" | "sign",
  v: unknown
): unknown {
  const n = requireNumber(fn, v);
  if (n instanceof PgNumeric) {
    switch (fn) {
      case "ceil":
        return n.ceil();
      case "floor":
        return n.floor();
      case "round":
        return n.round(0);
      case "trunc":
        return n.trunc(0);
      default:
        return n.isNaN ? n : PgNumeric.fromSafeInteger(n.sign);
    }
  }
  // An integer argument is taken as float8 (the function has no integer form).
  const d = toDouble(n);
  switch (fn) {
    case "ceil":
      return new SqlFloat(Math.ceil(d));
    case "floor":
      return new SqlFloat(Math.floor(d));
    case "round":
      return new SqlFloat(Number.isFinite(d) ? roundHalfEven(d) : d);
    case "trunc":
      return new SqlFloat(Math.trunc(d));
    default:
      return new SqlFloat(Number.isNaN(d) ? d : Math.sign(d));
  }
}

/** Two-argument `round(v, digits)` and `trunc(v, digits)`, which exist for numeric only. */
export function sqlRoundTo(fn: "round" | "trunc", v: unknown, digits: unknown): PgNumeric {
  const n = requireNumber(fn, v);
  if (n instanceof SqlFloat) {
    return fail(
      `function ${fn}(double precision, integer) does not exist; cast the value to numeric`
    );
  }
  const places = castToInt(digits, "int4") as number;
  // Postgres limits the scale to what a numeric can show.
  const scale = Math.max(-131072, Math.min(16383, places));
  const num = toPgNumeric(n);
  return fn === "round" ? num.round(scale) : num.trunc(scale);
}

function toFloatArg(fn: string, v: unknown): number {
  const n = requireNumber(fn, v);
  if (n instanceof PgNumeric) {
    return fail(
      `${fn}() of a numeric value is not supported in live queries; cast the argument to float8`
    );
  }
  return toDouble(n);
}

/** `sqrt`, `cbrt`, `exp`, `ln`, `log`/`log10` on float8 (an integer argument is taken as float8). */
export function sqlFloatFunction(fn: string, v: unknown): SqlFloat {
  const d = toFloatArg(fn, v);
  switch (fn) {
    case "sqrt":
      if (d < 0) fail("cannot take square root of a negative number");
      return new SqlFloat(Math.sqrt(d));
    case "cbrt":
      return new SqlFloat(Math.cbrt(d));
    case "exp": {
      const result = Math.exp(d);
      if (!Number.isFinite(result) && Number.isFinite(d)) fail("value out of range: overflow");
      if (result === 0 && Number.isFinite(d)) fail("value out of range: underflow");
      return new SqlFloat(result);
    }
    case "ln":
    case "log":
    case "log10":
      if (d === 0) fail("cannot take logarithm of zero");
      if (d < 0) fail("cannot take logarithm of a negative number");
      return new SqlFloat(fn === "ln" ? Math.log(d) : Math.log10(d));
    default:
      return fail(`Unsupported scalar SQL function "${fn}()"`);
  }
}

export function sqlPower(a: unknown, b: unknown): unknown {
  return sqlArith("^", a, b);
}

// ---------------------------------------------------------------------------------------------
// Booleans and text

export function parseBoolText(text: string): boolean {
  const s = text.trim().toLowerCase();
  if (s.length > 0) {
    if ("true".startsWith(s) || "yes".startsWith(s) || s === "on" || s === "1") return true;
    if ("false".startsWith(s) || "no".startsWith(s) || s === "off" || s === "0") return false;
  }
  return fail(`invalid input syntax for type boolean: "${clip(text)}"`);
}

function quoteArrayElement(text: string): string {
  if (
    text === "" ||
    /[{}",\\\s]/.test(text) ||
    text.toLowerCase() === "null"
  ) {
    return `"${text.replace(/(["\\])/g, "\\$1")}"`;
  }
  return text;
}

function quoteRowField(text: string): string {
  if (text === "" || /[(),"\\\s]/.test(text)) {
    return `"${text.replace(/(["\\])/g, "$1$1")}"`;
  }
  return text;
}

/**
 * A number inside a jsonb document: every digit and no exponent, as jsonb (which holds numbers
 * as numerics) prints it. Null for NaN and the infinities, which a document holds as strings.
 */
function jsonNumberText(v: SqlNumber): string | null {
  if (typeof v === "bigint") return v.toString(10);
  if (typeof v === "number") {
    if (!Number.isFinite(v)) return null;
    return Number.isSafeInteger(v) ? String(v) : doubleToPlainDecimal(v);
  }
  if (v instanceof PgNumeric) return v.isFinite ? v.toString() : null;
  if (!Number.isFinite(v.v)) return null;
  // The digits Postgres prints for the float, read as a numeric: 1e+300 is a 1 and 300 zeros.
  const text = v.toString();
  return /[eE]/.test(text) ? (PgNumeric.parse(text)?.toString() ?? text) : text;
}

/**
 * A date or timestamp inside a JSON document: ISO 8601, with a `T` and a full zone offset
 * (`2024-03-10T06:30:00+00:00`).
 */
function jsonTemporalText(v: SqlTimestamp): string {
  if (v.kind === "date" || v.isInfinite) return v.raw;
  const text = v.raw.replace(" ", "T");
  return v.kind === "timestamptz" ? text.replace(/([+-]\d{2})( BC)?$/, "$1:00$2") : text;
}

/**
 * The order jsonb keeps the members of an object in: a shorter key first (counted in bytes),
 * keys of one length by their bytes. `{"bb": 1, "a": 2, "c": 3}` prints as
 * `{"a": 2, "c": 3, "bb": 1}`.
 */
export function compareJsonbKeys(a: string, b: string): number {
  if (a === b) return 0;
  const ascii = /^[\0-\x7f]*$/;
  if (ascii.test(a) && ascii.test(b)) {
    return a.length !== b.length ? a.length - b.length : a < b ? -1 : 1;
  }
  const ab = Buffer.from(a, "utf8");
  const bb = Buffer.from(b, "utf8");
  return ab.length !== bb.length ? ab.length - bb.length : Buffer.compare(ab, bb);
}

/**
 * The text Postgres prints for a jsonb value: `[1, {"a": null}]`, with its spaces. The members
 * of an object are written in jsonb's order whatever order the value holds them in: a document
 * built by the engine, or one that was stored and read back, holds them in another.
 */
export function jsonbText(v: unknown): string {
  if (v === null || v === undefined || v === JSON_NULL) return "null";
  if (Array.isArray(v)) return `[${v.map(jsonbText).join(", ")}]`;
  if (isSqlNumber(v)) return jsonNumberText(v) ?? JSON.stringify(sqlValueToText(v));
  if (v instanceof SqlTimestamp) return JSON.stringify(jsonTemporalText(v));
  if (v instanceof SqlInterval) return JSON.stringify(v.toString());
  if (v instanceof SqlRowTuple) return jsonbText(sqlValueToJsonDocument(v));
  if (typeof v === "object") {
    const rec = v as Record<string, unknown>;
    const keys = Object.keys(rec);
    if (keys.length > 1) keys.sort(compareJsonbKeys);
    return `{${keys
      .map((k) => `${JSON.stringify(k)}: ${jsonbText(rec[k])}`)
      .join(", ")}}`;
  }
  return JSON.stringify(v);
}

/** A JSON object, as opposed to an array, a scalar or one of the engine's typed values. */
export function isJsonObjectValue(v: unknown): v is Record<string, unknown> {
  if (v === null || typeof v !== "object" || Array.isArray(v) || v === JSON_NULL) return false;
  const proto = Object.getPrototypeOf(v);
  return proto === Object.prototype || proto === null;
}

/**
 * `jsonb || jsonb`. Two objects give one object with the members of both, the right one
 * winning. In every other case a value that is not an array counts as an array of itself,
 * and the two arrays are joined: `'{"a": 1}' || '2'` is `[{"a": 1}, 2]`.
 */
export function concatJsonb(l: unknown, r: unknown): unknown {
  if (isJsonObjectValue(l) && isJsonObjectValue(r)) {
    // Members in sorted order, as a document has them once it was stored and read back.
    const out: Record<string, unknown> = {};
    for (const k of [...new Set([...Object.keys(l), ...Object.keys(r)])].sort()) {
      setOwn(out, k, hasOwn(r, k) ? r[k] : l[k]);
    }
    return out;
  }
  const elements = (v: unknown): unknown[] => (Array.isArray(v) ? v : [v === JSON_NULL ? null : v]);
  return [...elements(l), ...elements(r)];
}

/**
 * `jsonb - text`, `jsonb - text[]` and `jsonb - integer`. A text removes the member of that
 * name from an object and the strings equal to it from an array; an integer removes the
 * array element at that place, counted from the end when it is negative.
 */
export function deleteFromJsonb(doc: unknown, what: unknown): unknown {
  const isObject = isJsonObjectValue(doc);
  if (!isObject && !Array.isArray(doc)) throw new LiveSqlValidationError("cannot delete from scalar");
  if (typeof what === "number" && Number.isInteger(what)) {
    if (isObject) throw new LiveSqlValidationError("cannot delete from object using integer index");
    const at = what < 0 ? doc.length + what : what;
    return at < 0 || at >= doc.length ? doc : doc.filter((_, i) => i !== at);
  }
  let names: unknown[];
  if (typeof what === "string") names = [what];
  else if (Array.isArray(what) && what.every((n) => n === null || typeof n === "string")) names = what;
  else throw new LiveSqlValidationError(`operator does not exist: jsonb - ${sqlTypeNameOf(what)}`);
  // Nothing to remove: the document itself, not a copy of it.
  if (!isObject) {
    return doc.some((el) => typeof el === "string" && names.includes(el))
      ? doc.filter((el) => typeof el !== "string" || !names.includes(el))
      : doc;
  }
  if (!names.some((n) => typeof n === "string" && hasOwn(doc, n))) return doc;
  const out: Record<string, unknown> = {};
  for (const k of Object.keys(doc)) {
    if (!names.includes(k)) setOwn(out, k, doc[k]);
  }
  return out;
}

/** True when a JSON document holds a value `JSON.stringify` cannot write as it stands. */
function hasTypedJsonLeaf(v: unknown): boolean {
  if (v === null) return false;
  const t = typeof v;
  if (t === "string" || t === "boolean" || t === "number" || t === "undefined") return false;
  if (t !== "object") return true;
  if (Array.isArray(v)) {
    for (let i = 0; i < v.length; i++) if (hasTypedJsonLeaf(v[i])) return true;
    return false;
  }
  if (Object.getPrototypeOf(v) !== Object.prototype) return true;
  const rec = v as Record<string, unknown>;
  for (const k in rec) if (hasTypedJsonLeaf(rec[k])) return true;
  return false;
}

function compactJsonText(v: unknown): string | undefined {
  if (v === null || v === JSON_NULL) return "null";
  if (v === undefined || typeof v === "function" || typeof v === "symbol") return undefined;
  if (Array.isArray(v)) return `[${v.map((el) => compactJsonText(el) ?? "null").join(",")}]`;
  if (typeof v === "number" && !Number.isFinite(v)) return "null";
  if (isSqlNumber(v)) return jsonNumberText(v) ?? JSON.stringify(sqlValueToText(v));
  if (v instanceof SqlTimestamp) return JSON.stringify(jsonTemporalText(v));
  if (v instanceof SqlInterval) return JSON.stringify(v.toString());
  if (v instanceof SqlRowTuple) return compactJsonText(sqlValueToJsonDocument(v));
  if (typeof v === "object" && Object.getPrototypeOf(v) === Object.prototype) {
    const rec = v as Record<string, unknown>;
    const parts: string[] = [];
    for (const k of Object.keys(rec)) {
      const text = compactJsonText(rec[k]);
      if (text !== undefined) parts.push(`${JSON.stringify(k)}:${text}`);
    }
    return `{${parts.join(",")}}`;
  }
  return JSON.stringify(v);
}

/**
 * The JSON text of a json/jsonb value as `JSON.stringify` writes it, except that a number the
 * document holds exactly (see `parseJsonDocument`) is written with every digit: a shape sends
 * `{"id":9007199254740993}` as Postgres holds it, not the nearest double.
 */
export function jsonDocumentText(v: unknown): string {
  if (!hasTypedJsonLeaf(v)) return JSON.stringify(v);
  return compactJsonText(v) ?? "null";
}

/**
 * A JSON text that may hold a number a JS number cannot give back as Postgres prints it: 16
 * digits in a row, an exponent, or a fraction that ends in a zero.
 */
const JSON_EXACT_NUMBER_RE = /[\d.]{16}|\d[eE][+-]?\d|\.\d*0(?!\d)/;

/**
 * Parses the text of a json/jsonb value. A jsonb number is a numeric in Postgres, so
 * `'9007199254740993'::jsonb` and `'9007199254740992'::jsonb` are different values, and
 * `'1.50'::jsonb` prints as `1.50`. A number stays a JS number while that prints the digits
 * Postgres prints; one with more than 15 significant digits, outside the range of a double, or
 * with a scale a double does not keep (`1.50`, `150e-1`) is kept as an exact `PgNumeric`.
 * `rowValue` says the text is a value of a row and not a constant of the query: only a
 * constant has the exponent limit of `PgNumeric.parse`.
 * Throws a `SyntaxError` for text that is not JSON, and for a number no numeric can hold.
 */
export function parseJsonDocument(text: string, rowValue = false): unknown {
  if (!JSON_EXACT_NUMBER_RE.test(text)) return JSON.parse(text);
  return JSON.parse(text, function (this: unknown, _key: string, value: unknown, context?: { source?: string }) {
    if (typeof value !== "number") return value;
    const source = context?.source;
    if (typeof source !== "string") return value;
    const e = source.search(/[eE]/);
    const mantissa = e < 0 ? source : source.slice(0, e);
    const digits = mantissa.replace("-", "").replace(".", "").replace(/^0+/, "").replace(/0+$/, "");
    // Not below the smallest normal double either: a subnormal has fewer digits.
    const asDouble =
      digits.length <= 15 &&
      Number.isFinite(value) &&
      (value === 0 ? digits.length === 0 : Math.abs(value) >= 2.2250738585072014e-308);
    // Written without an exponent and without a zero at the end of its fraction, the double
    // prints the digits of the text.
    if (asDouble && e < 0 && !(mantissa.endsWith("0") && mantissa.includes("."))) return value;
    const exact = PgNumeric.parse(source, rowValue);
    if (exact === null) throw new SyntaxError(`number out of range in JSON: ${clip(source)}`);
    return asDouble && exact.toString() === jsonNumberText(value) ? value : exact;
  } as (this: unknown, key: string, value: unknown) => unknown);
}

/**
 * True for the text of a `json` value the engine could not read into a document: it is JSON,
 * and it holds a number no numeric can hold (`1e200000`). The `json` type keeps any number
 * as text; such a value stays the text Postgres sent.
 */
export function isUnreadableJsonText(text: string): boolean {
  try {
    parseJsonDocument(text, true);
    return false;
  } catch {
    // Not a document the engine reads; a string that is no JSON at all is a JSON string.
  }
  try {
    JSON.parse(text);
    return true;
  } catch {
    return false;
  }
}

/**
 * A SQL value as it sits inside a JSON document (`to_jsonb`, `jsonb_build_object`, `jsonb_agg`
 * ...): numbers stay numbers with every digit, NaN and the infinities become strings, dates
 * and timestamps become ISO 8601 strings, intervals strings, arrays JSON arrays and a row an
 * object with keys f1, f2 ... A SQL NULL becomes a JSON null.
 */
export function sqlValueToJsonDocument(v: unknown): unknown {
  if (v === null || v === undefined) return null;
  if (typeof v === "string" || typeof v === "boolean" || typeof v === "bigint" || v === JSON_NULL) return v;
  if (isSqlNumber(v)) {
    if (jsonNumberText(v) === null) return sqlValueToText(v);
    // A jsonb number is a numeric: a float goes in as the decimal its text spells (0.1 for
    // 0.1::real), which is what a plain number stands for inside a document.
    return v instanceof SqlFloat ? v.toJSON() : v;
  }
  if (v instanceof SqlTimestamp) return jsonTemporalText(v);
  if (v instanceof SqlInterval) return v.toString();
  if (v instanceof Date) return jsonTemporalText(temporalFromDate(v, "timestamptz"));
  if (Array.isArray(v)) return v.map(sqlValueToJsonDocument);
  if (v instanceof SqlRowTuple) {
    const out: Record<string, unknown> = {};
    v.elements.forEach((el, i) => {
      out[`f${i + 1}`] = sqlValueToJsonDocument(el);
    });
    return out;
  }
  return v;
}

/**
 * True for a JSON object or array. A number, a date or an interval is a scalar although the
 * engine holds it in an object of its own: its fields are not keys of a document.
 */
export function isJsonContainer(v: unknown): v is Record<string, unknown> | unknown[] {
  return (
    v !== null &&
    typeof v === "object" &&
    v !== JSON_NULL &&
    !(v instanceof PgNumeric) &&
    !(v instanceof SqlFloat) &&
    !(v instanceof SqlTimestamp) &&
    !(v instanceof SqlInterval) &&
    !(v instanceof SqlRowTuple) &&
    !(v instanceof Date) &&
    !(v instanceof Set)
  );
}

/** What `->>` and `#>>` return for a JSON value: a string as it is, anything else as JSON text. */
export function jsonElementText(v: unknown): string {
  if (typeof v === "string") return v;
  if (typeof v === "boolean") return v ? "true" : "false";
  if (v instanceof SqlTimestamp) return jsonTemporalText(v);
  if (v instanceof SqlInterval) return v.toString();
  return jsonbText(v);
}

/**
 * The text Postgres prints for a value: what `::text`, `||` and `concat()` produce. A boolean
 * is `true`/`false` in a cast and `t`/`f` everywhere else.
 */
export function sqlValueToText(v: unknown, castStyle = false): string {
  if (typeof v === "string") return v;
  if (typeof v === "number") return Number.isInteger(v) ? String(v) : formatPgFloat(v);
  if (typeof v === "bigint") return v.toString(10);
  if (typeof v === "boolean") return castStyle ? (v ? "true" : "false") : v ? "t" : "f";
  if (v instanceof PgNumeric || v instanceof SqlFloat || v instanceof SqlInterval) {
    return v.toString();
  }
  if (v instanceof SqlTimestamp) return v.raw;
  if (v instanceof Date) return temporalFromDate(v, "timestamptz").raw;
  if (v === null || v === undefined) return "";
  if (v === JSON_NULL) return "null";
  if (Array.isArray(v)) {
    return `{${v
      .map((el) =>
        el === null || el === undefined
          ? "NULL"
          : Array.isArray(el)
            ? sqlValueToText(el)
            : quoteArrayElement(sqlValueToText(el))
      )
      .join(",")}}`;
  }
  if (v instanceof SqlRowTuple) {
    return `(${v.elements
      .map((el) => (el === null || el === undefined ? "" : quoteRowField(sqlValueToText(el))))
      .join(",")})`;
  }
  return jsonbText(v);
}

// ---------------------------------------------------------------------------------------------
// Dates and timestamps

function floorDivBig(a: bigint, b: bigint): bigint {
  const q = a / b;
  return a % b !== 0n && a < 0n !== b < 0n ? q - 1n : q;
}

/** Days since 1970-01-01 of a proleptic Gregorian date; year 0 is 1 BC. */
function daysFromCivil(year: number, month: number, day: number): number {
  const y = month <= 2 ? year - 1 : year;
  const era = Math.floor(y / 400);
  const yoe = y - era * 400;
  const doy = Math.floor((153 * (month + (month > 2 ? -3 : 9)) + 2) / 5) + day - 1;
  const doe = yoe * 365 + Math.floor(yoe / 4) - Math.floor(yoe / 100) + doy;
  return era * 146097 + doe - 719468;
}

function civilFromDays(days: number): [number, number, number] {
  const z = days + 719468;
  const era = Math.floor(z / 146097);
  const doe = z - era * 146097;
  const yoe = Math.floor(
    (doe - Math.floor(doe / 1460) + Math.floor(doe / 36524) - Math.floor(doe / 146096)) / 365
  );
  const doy = doe - (365 * yoe + Math.floor(yoe / 4) - Math.floor(yoe / 100));
  const mp = Math.floor((5 * doy + 2) / 153);
  const day = doy - Math.floor((153 * mp + 2) / 5) + 1;
  const month = mp < 10 ? mp + 3 : mp - 9;
  return [yoe + era * 400 + (month <= 2 ? 1 : 0), month, day];
}

function isLeapYear(year: number): boolean {
  return year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
}

function daysInMonth(year: number, month: number): number {
  if (month === 2) return isLeapYear(year) ? 29 : 28;
  return month === 4 || month === 6 || month === 9 || month === 11 ? 30 : 31;
}

// Postgres accepts 4713 BC (astronomical year -4712) onwards; its day zero is 4714-11-24 BC.
const MIN_DAYS = daysFromCivil(-4713, 11, 24);
const MAX_DATE_DAYS = daysFromCivil(5874897, 12, 31);
const MAX_TIMESTAMP_DAYS = daysFromCivil(294276, 12, 31);

function pad2(n: number): string {
  return n < 10 ? `0${n}` : String(n);
}

function formatTemporal(micros: bigint, kind: SqlTemporalKind): string {
  if (micros === TEMPORAL_POS_INFINITY) return "infinity";
  if (micros === TEMPORAL_NEG_INFINITY) return "-infinity";
  const days = floorDivBig(micros, MICROS_PER_DAY);
  const tod = Number(micros - days * MICROS_PER_DAY);
  const [year, month, day] = civilFromDays(Number(days));
  const bc = year <= 0;
  const yearText = String(bc ? 1 - year : year).padStart(4, "0");
  const date = `${yearText}-${pad2(month)}-${pad2(day)}`;
  if (kind === "date") return bc ? `${date} BC` : date;
  const seconds = Math.floor(tod / MICROS_PER_SECOND);
  const frac = tod % MICROS_PER_SECOND;
  let out = `${date} ${pad2(Math.floor(seconds / 3600))}:${pad2(Math.floor(seconds / 60) % 60)}:${pad2(seconds % 60)}`;
  if (frac !== 0) out += `.${String(frac).padStart(6, "0").replace(/0+$/, "")}`;
  if (kind === "timestamptz") out += "+00";
  return bc ? `${out} BC` : out;
}

/** Builds a value from its instant, checking the range Postgres accepts for the type. */
export function makeTemporal(micros: bigint, kind: SqlTemporalKind): SqlTimestamp {
  if (micros !== TEMPORAL_POS_INFINITY && micros !== TEMPORAL_NEG_INFINITY) {
    const days = Number(floorDivBig(micros, MICROS_PER_DAY));
    if (days < MIN_DAYS || days > (kind === "date" ? MAX_DATE_DAYS : MAX_TIMESTAMP_DAYS)) {
      fail(kind === "date" ? "date out of range" : "timestamp out of range");
    }
  }
  return new SqlTimestamp(formatTemporal(micros, kind), micros, kind);
}

/**
 * The digits after the point of a clock time's seconds, in microseconds, as Postgres'
 * ParseFractionalSecond reads them: past six digits it multiplies the double by a million and
 * rounds a half to the even side, so `.0000005` is 0, `.0000015` is 2 and `.0000025` is 2.
 * The result can be a whole second (`.9999995`).
 */
function fractionalSecondMicros(digits: string): number {
  if (digits.length <= 6) return Number(digits.padEnd(6, "0") || "0");
  return roundHalfEven(Number(`0.${digits}`) * 1_000_000);
}

const TEMPORAL_RE =
  /^(\d{4,7})-(\d{1,2})-(\d{1,2})(?:[ T](\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?\s*(Z|[+-]\d{1,2}(?::?\d{2}(?::?\d{2})?)?)?)?(?:\s+(BC|AD))?$/i;

function parseTemporalMicros(
  text: string,
  kind: SqlTemporalKind
): bigint | null {
  const s = text.trim();
  if (s.length < 8) return null;
  const first = s.charCodeAt(0);
  if (first < 48 || first > 57) {
    const lower = s.toLowerCase();
    if (lower === "infinity" || lower === "+infinity") return TEMPORAL_POS_INFINITY;
    if (lower === "-infinity") return TEMPORAL_NEG_INFINITY;
    return null;
  }
  const m = TEMPORAL_RE.exec(s);
  if (!m) return null;
  const yearDigits = Number(m[1]);
  const bc = m[9] !== undefined && m[9].toUpperCase() === "BC";
  if (yearDigits === 0) return null;
  const year = bc ? 1 - yearDigits : yearDigits;
  const month = Number(m[2]);
  const day = Number(m[3]);
  if (month < 1 || month > 12 || day < 1 || day > daysInMonth(year, month)) return null;
  let micros = BigInt(daysFromCivil(year, month, day)) * MICROS_PER_DAY;
  if (m[4] === undefined) return micros;
  // The time of day and the zone offset are checked for a date as well: Postgres reads the
  // whole constant before it drops them, so `'2024-01-01 25:00:00'::date` is an error.
  const hour = Number(m[4]);
  const minute = Number(m[5]);
  const second = m[6] === undefined ? 0 : Number(m[6]);
  const frac = m[7] === undefined ? 0 : fractionalSecondMicros(m[7]);
  // Postgres' time_overflows(): second 60 is read as the next minute, and the whole time may
  // be 24:00:00 but nothing past it.
  if (hour > 24 || minute > 59 || second > 60) return null;
  let seconds = hour * 3600 + minute * 60 + second;
  if (BigInt(seconds) * 1_000_000n + BigInt(frac) > MICROS_PER_DAY) return null;
  let offsetSeconds = 0;
  if (m[8] !== undefined && m[8] !== "Z" && m[8] !== "z") {
    const sign = m[8][0] === "-" ? -1 : 1;
    const digits = m[8].slice(1).replace(/:/g, "");
    const hours = digits.length <= 2 ? Number(digits) : Number(digits.slice(0, digits.length % 2 === 0 ? 2 : 1));
    const restStart = digits.length <= 2 ? digits.length : digits.length % 2 === 0 ? 2 : 1;
    const mins = Number(digits.slice(restStart, restStart + 2) || "0");
    const secs = Number(digits.slice(restStart + 2, restStart + 4) || "0");
    if (hours > 15 || mins > 59 || secs > 59) return null;
    offsetSeconds = sign * (hours * 3600 + mins * 60 + secs);
  }
  if (kind === "date") return micros;
  if (kind === "timestamptz") seconds -= offsetSeconds;
  micros += BigInt(seconds) * 1_000_000n + BigInt(frac);
  return micros;
}

/**
 * Reads a date/timestamp constant: ISO form (`2024-03-10`, `2024-03-10 14:30:00.5+02`,
 * `0044-03-15 BC`) or `infinity`. Postgres accepts many more spellings; those are refused
 * instead of guessed at.
 */
/**
 * Recently read texts, by the type they were read as. A query compares or casts the same
 * constant for every row, and reading it took ten times as long as the comparison. The value
 * depends on the text and the type alone, and is immutable. The map is emptied when full: it
 * is for a few constants, not for the values of a column. Texts that cannot be read are not
 * kept.
 */
const parsedTemporalInputs = new Map<string, SqlTimestamp>();
const MAX_PARSED_TEMPORAL_INPUTS = 256;

export function parseTemporalInput(text: string, kind: SqlTemporalKind): SqlTimestamp {
  const cacheable = text.length <= 64;
  const key = cacheable ? `${kind}:${text}` : "";
  if (cacheable) {
    const cached = parsedTemporalInputs.get(key);
    if (cached !== undefined) return cached;
  }
  const micros = parseTemporalMicros(text, kind);
  if (micros === null) {
    const name = kind === "date" ? "date" : kind === "timestamp" ? "timestamp" : "timestamp with time zone";
    return fail(
      `invalid input syntax for type ${name}: "${clip(text)}" (live queries read ISO dates such as 2024-03-10 14:30:00+00)`
    );
  }
  const value = makeTemporal(micros, kind);
  if (cacheable) {
    if (parsedTemporalInputs.size >= MAX_PARSED_TEMPORAL_INPUTS) parsedTemporalInputs.clear();
    parsedTemporalInputs.set(key, value);
  }
  return value;
}

/**
 * Wraps the text Postgres printed for a value of a date/time column. Returns the text itself
 * when it is not in the form the session settings produce.
 */
export function temporalFromPgText(text: string, kind: SqlTemporalKind): SqlTimestamp | string {
  const micros = parseTemporalMicros(text, kind);
  return micros === null ? text : new SqlTimestamp(text, micros, kind);
}

function temporalFromDate(d: Date, kind: SqlTemporalKind): SqlTimestamp {
  const ms = d.getTime();
  if (Number.isNaN(ms)) fail(`invalid input syntax for type ${kind}: "Invalid Date"`);
  return castTemporal(makeTemporal(BigInt(ms) * 1000n, "timestamptz"), kind);
}

/** Casts between date, timestamp and timestamptz (the session time zone is UTC). */
export function castTemporal(v: SqlTimestamp, kind: SqlTemporalKind): SqlTimestamp {
  if (v.kind === kind) return v;
  if (v.isInfinite) return new SqlTimestamp(v.raw, v.micros, kind);
  if (kind === "date") {
    return makeTemporal(floorDivBig(v.micros, MICROS_PER_DAY) * MICROS_PER_DAY, "date");
  }
  return makeTemporal(v.micros, kind);
}

function isTemporalOperand(v: unknown): boolean {
  return v instanceof SqlTimestamp || v instanceof SqlInterval || v instanceof Date;
}

function asTemporal(v: unknown): unknown {
  return v instanceof Date ? temporalFromDate(v, "timestamptz") : v;
}

function addInterval(ts: SqlTimestamp, iv: SqlInterval, sign: 1 | -1): SqlTimestamp {
  const kind: SqlTemporalKind = ts.kind === "date" ? "timestamp" : ts.kind;
  if (ts.isInfinite) return new SqlTimestamp(ts.raw, ts.micros, kind);
  let days = Number(floorDivBig(ts.micros, MICROS_PER_DAY));
  const tod = ts.micros - BigInt(days) * MICROS_PER_DAY;
  const months = sign * iv.months;
  if (months !== 0) {
    const [y, m, d] = civilFromDays(days);
    const index = y * 12 + (m - 1) + months;
    const year = Math.floor(index / 12);
    const month = index - year * 12 + 1;
    days = daysFromCivil(year, month, Math.min(d, daysInMonth(year, month)));
  }
  days += sign * iv.days;
  return makeTemporal(BigInt(days) * MICROS_PER_DAY + tod + BigInt(sign) * iv.micros, kind);
}

function intervalBetween(a: SqlTimestamp, b: SqlTimestamp): SqlInterval {
  if (a.isInfinite || b.isInfinite) fail("cannot subtract infinite timestamps");
  const diff = a.micros - b.micros;
  // Postgres moves whole days out of the time part (interval_justify_hours).
  const days = diff / MICROS_PER_DAY;
  return new SqlInterval(0, Number(days), diff - days * MICROS_PER_DAY);
}

function tsRound(v: number): number {
  return roundHalfEven(v * 1e6) / 1e6;
}

/** Postgres' interval_mul / interval_div, which cascade fractions of months and days down. */
function scaleInterval(iv: SqlInterval, factor: number, divide: boolean): SqlInterval {
  if (divide && factor === 0) fail("division by zero");
  if (Number.isNaN(factor)) fail("interval out of range");
  const apply = (x: number): number => (divide ? x / factor : x * factor);
  const monthsExact = apply(iv.months);
  const daysExact = apply(iv.days);
  const months = Math.trunc(monthsExact);
  let days = Math.trunc(daysExact);
  const monthRemainderDays = tsRound((monthsExact - months) * 30);
  let secRemainder = tsRound(
    (daysExact - days + monthRemainderDays - Math.trunc(monthRemainderDays)) * 86400
  );
  if (Math.abs(secRemainder) >= 86400) {
    const whole = Math.trunc(secRemainder / 86400);
    days += whole;
    secRemainder -= whole * 86400;
  }
  days += Math.trunc(monthRemainderDays);
  const micros = roundHalfEven(apply(Number(iv.micros)) + secRemainder * 1e6);
  if (!Number.isFinite(micros)) fail("interval out of range");
  return new SqlInterval(months, days, BigInt(micros));
}

function temporalArith(op: string, lRaw: unknown, rRaw: unknown): unknown {
  let l = asTemporal(lRaw);
  let r = asTemporal(rRaw);
  const noOperator = (): never =>
    fail(`operator does not exist: ${sqlTypeNameOf(lRaw)} ${op} ${sqlTypeNameOf(rRaw)}`);

  if (op === "+" || op === "-") {
    // A quoted constant next to a date/time value: an interval when added, and when
    // subtracted a value of the same type (`ts - '2024-01-01'`).
    if (typeof l === "string") {
      if (r instanceof SqlInterval) l = parseIntervalInput(l);
      else if (r instanceof SqlTimestamp) {
        l = op === "+" && r.kind !== "date" ? parseIntervalInput(l) : parseTemporalInput(l, r.kind);
      }
    } else if (typeof r === "string") {
      if (l instanceof SqlInterval) r = parseIntervalInput(r);
      else if (l instanceof SqlTimestamp) {
        if (op === "-") r = parseTemporalInput(r, l.kind);
        else if (l.kind !== "date") r = parseIntervalInput(r);
        else return noOperator();
      }
    }
    if (l instanceof SqlTimestamp && r instanceof SqlInterval) {
      return addInterval(l, r, op === "+" ? 1 : -1);
    }
    if (l instanceof SqlInterval && r instanceof SqlTimestamp && op === "+") {
      return addInterval(r, l, 1);
    }
    if (l instanceof SqlInterval && r instanceof SqlInterval) {
      return op === "+"
        ? new SqlInterval(l.months + r.months, l.days + r.days, l.micros + r.micros)
        : new SqlInterval(l.months - r.months, l.days - r.days, l.micros - r.micros);
    }
    if (l instanceof SqlTimestamp && r instanceof SqlTimestamp && op === "-") {
      if (l.kind === "date" && r.kind === "date") {
        if (l.isInfinite || r.isInfinite) fail("cannot subtract infinite dates");
        return checkInt4(Number((l.micros - r.micros) / MICROS_PER_DAY), false);
      }
      return intervalBetween(l, r);
    }
    // date + integer, integer + date, date - integer
    const date = l instanceof SqlTimestamp ? l : r instanceof SqlTimestamp ? r : null;
    const other = date === l ? r : l;
    if (
      date &&
      date.kind === "date" &&
      (typeof other === "number" || typeof other === "bigint") &&
      (op === "+" || date === l)
    ) {
      if (typeof other === "number" && !Number.isInteger(other)) return noOperator();
      if (date.isInfinite) return date;
      const n = BigInt(other);
      if (n > BigInt(INT4_MAX) || n < BigInt(INT4_MIN)) fail("date out of range");
      return makeTemporal(date.micros + (op === "+" ? n : -n) * MICROS_PER_DAY, "date");
    }
    return noOperator();
  }

  if (op === "*" || op === "/") {
    const iv = l instanceof SqlInterval ? l : r instanceof SqlInterval && op === "*" ? r : null;
    const factor = iv === l ? r : l;
    if (iv && isSqlNumber(factor)) return scaleInterval(iv, toDouble(factor), op === "/");
    if (iv && typeof factor === "string") {
      return scaleInterval(iv, parseFloatText(factor, false).v, op === "/");
    }
  }
  return noOperator();
}

// ---------------------------------------------------------------------------------------------
// Intervals

const INTERVAL_UNITS: Record<string, string> = {};
for (const [unit, names] of Object.entries({
  us: "microsecond microseconds us usec usecs useconds",
  ms: "millisecond milliseconds ms msec msecs mseconds",
  s: "second seconds sec secs s",
  min: "minute minutes min mins m",
  h: "hour hours hr hrs h",
  d: "day days d",
  w: "week weeks w",
  mon: "month months mon mons",
  y: "year years yr yrs y",
  dec: "decade decades dec decs",
  c: "century centuries c cent",
  mil: "millennium millennia mil mils",
})) {
  for (const name of names.split(" ")) INTERVAL_UNITS[name] = unit;
}

const TIME_UNIT_MICROS: Record<string, bigint> = {
  us: 1n,
  ms: 1000n,
  s: 1_000_000n,
  min: 60_000_000n,
  h: 3_600_000_000n,
};

/**
 * Postgres' AdjustFractMicroseconds: `frac` (smaller than 1) of `scale` microseconds. It
 * multiplies the doubles, drops what is below a microsecond and takes one more only past a
 * half, so `0.0000005 seconds` is nothing and `0.0000015 seconds` is 1 microsecond.
 */
function fractionMicros(frac: number, scale: number): bigint {
  if (frac === 0) return 0n;
  const product = frac * scale;
  let micros = Math.trunc(product);
  const rest = product - micros;
  if (rest > 0.5) micros++;
  else if (rest < -0.5) micros--;
  return BigInt(micros);
}

interface IntervalParts {
  months: number;
  days: number;
  micros: bigint;
}

/**
 * Adds one field of an interval constant. As in Postgres' DecodeInterval, the digits before
 * the point are a whole number and the digits after it a double of their own, which is
 * multiplied into the smaller units. An ISO 8601 field (`iso`) is read as one double instead
 * and its fraction is what is left after the whole part is taken off (ParseISO8601Number), so
 * `PT40.0000015S` is 40.000002 seconds where `40.0000015 seconds` is 40.000001.
 */
function addIntervalField(parts: IntervalParts, numberText: string, unit: string, iso = false): void {
  let wholeMicros: bigint;
  let whole: number;
  let frac: number;
  if (iso) {
    const value = Number(numberText);
    if (!Number.isFinite(value) || Math.abs(value) >= 9.3e18) fail("interval field value out of range");
    whole = Math.trunc(value);
    frac = value - whole;
    wholeMicros = BigInt(whole);
  } else {
    const negative = numberText.startsWith("-");
    const body = numberText.replace(/^[+-]/, "");
    const dot = body.indexOf(".");
    const wholeText = (dot < 0 ? body : body.slice(0, dot)) || "0";
    const fracText = dot < 0 ? "" : body.slice(dot + 1);
    const fracSize = fracText === "" ? 0 : Number(`0.${fracText}`);
    frac = negative ? -fracSize : fracSize;
    wholeMicros = negative ? -BigInt(wholeText) : BigInt(wholeText);
    whole = Number(wholeMicros);
  }
  const timeUnit = TIME_UNIT_MICROS[unit];
  if (timeUnit !== undefined) {
    parts.micros += wholeMicros * timeUnit + fractionMicros(frac, Number(timeUnit));
    return;
  }
  if (Math.abs(whole) > 2147483647) fail("interval field value out of range");
  /** Postgres' AdjustFractDays: whole days out of `f * scale`, the rest into the time part. */
  const fractionOfDays = (f: number, scale: number): void => {
    if (f === 0) return;
    const d = f * scale;
    const extra = Math.trunc(d);
    parts.days += extra;
    parts.micros += fractionMicros(d - extra, MICROS_PER_DAY_N);
  };
  switch (unit) {
    case "d":
      parts.days += whole;
      parts.micros += fractionMicros(frac, MICROS_PER_DAY_N);
      return;
    case "w":
      parts.days += whole * 7;
      fractionOfDays(frac, 7);
      return;
    case "mon":
      parts.months += whole;
      fractionOfDays(frac, 30);
      return;
    case "y":
      parts.months += whole * 12 + roundHalfEven(frac * 12);
      return;
    case "dec":
      parts.months += whole * 120 + roundHalfEven(frac * 120);
      return;
    case "c":
      parts.months += whole * 1200 + roundHalfEven(frac * 1200);
      return;
    default:
      parts.months += whole * 12000 + roundHalfEven(frac * 12000);
  }
}

const ISO_INTERVAL_RE =
  /^P(?:([+-]?\d+(?:\.\d+)?)Y)?(?:([+-]?\d+(?:\.\d+)?)M)?(?:([+-]?\d+(?:\.\d+)?)W)?(?:([+-]?\d+(?:\.\d+)?)D)?(?:T(?:([+-]?\d+(?:\.\d+)?)H)?(?:([+-]?\d+(?:\.\d+)?)M)?(?:([+-]?\d+(?:\.\d+)?)S)?)?$/;
const INTERVAL_NUMBER_RE = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$/;
const INTERVAL_CLOCK_RE = /^([+-])?(\d+):(\d{1,2})(?::(\d{1,2}(?:\.\d+)?))?$/;
const INTERVAL_JOINED_RE = /^([+-]?(?:\d+(?:\.\d*)?|\.\d+))([a-z]+)$/;

function parseIntervalParts(text: string): IntervalParts | null {
  const s = text.trim();
  if (s === "") return null;
  const parts: IntervalParts = { months: 0, days: 0, micros: 0n };
  if (s[0] === "P") {
    const m = ISO_INTERVAL_RE.exec(s);
    if (!m || s === "P" || s.endsWith("T")) return null;
    const units = ["y", "mon", "w", "d", "h", "min", "s"];
    for (let i = 0; i < units.length; i++) {
      if (m[i + 1] !== undefined) addIntervalField(parts, m[i + 1]!, units[i]!, true);
    }
    return parts;
  }
  const tokens = s.toLowerCase().replace(/^@\s*/, "").split(/\s+/);
  let ago = false;
  let seen = 0;
  for (let i = 0; i < tokens.length; i++) {
    const tok = tokens[i]!;
    if (tok === "ago" && i === tokens.length - 1 && seen > 0) {
      ago = true;
      continue;
    }
    seen++;
    const clock = INTERVAL_CLOCK_RE.exec(tok);
    if (clock) {
      if (Number(clock[3]) > 59 || (clock[4] !== undefined && Number(clock[4]) >= 60)) return null;
      const sign = clock[1] === "-" ? "-" : "";
      addIntervalField(parts, sign + clock[2]!, "h");
      addIntervalField(parts, sign + clock[3]!, "min");
      if (clock[4] !== undefined) {
        // The seconds of a clock time are read as a time of day is, not as a `seconds` field.
        const [seconds = "0", fraction = ""] = clock[4].split(".");
        const micros = BigInt(seconds) * 1_000_000n + BigInt(fractionalSecondMicros(fraction));
        parts.micros += sign === "-" ? -micros : micros;
      }
      continue;
    }
    if (INTERVAL_NUMBER_RE.test(tok)) {
      const next = tokens[i + 1];
      const unit = next === undefined ? undefined : INTERVAL_UNITS[next];
      if (unit !== undefined) {
        addIntervalField(parts, tok, unit);
        i++;
      } else if (next === undefined || (next === "ago" && i + 1 === tokens.length - 1)) {
        addIntervalField(parts, tok, "s"); // a bare number is seconds
      } else {
        return null;
      }
      continue;
    }
    const joined = INTERVAL_JOINED_RE.exec(tok);
    const unit = joined ? INTERVAL_UNITS[joined[2]!] : undefined;
    if (!joined || unit === undefined) return null;
    addIntervalField(parts, joined[1]!, unit);
  }
  if (seen === 0) return null;
  if (ago) {
    parts.months = -parts.months;
    parts.days = -parts.days;
    parts.micros = -parts.micros;
  }
  return parts;
}

/**
 * Reads an interval constant: `1 day`, `2 hours 30 minutes`, `1 year 2 mons`, `01:30:00`,
 * `1 day 02:03:04.5`, `3 days ago`, or ISO 8601 (`P1Y2M3DT4H5M6S`).
 */
export function parseIntervalInput(text: string): SqlInterval {
  const parts = parseIntervalParts(text);
  if (parts === null) return fail(`invalid input syntax for type interval: "${clip(text)}"`);
  return new SqlInterval(parts.months, parts.days, parts.micros);
}

export function intervalFromPgText(text: string): SqlInterval | string {
  const parts = parseIntervalParts(text);
  if (parts === null) return text;
  try {
    return new SqlInterval(parts.months, parts.days, parts.micros);
  } catch {
    return text;
  }
}

// ---------------------------------------------------------------------------------------------
// extract / date_part / date_trunc / age

const FIELD_NAMES: Record<string, string> = { ...INTERVAL_UNITS };
for (const name of ["epoch", "dow", "isodow", "doy", "isoyear", "julian", "timezone", "timezone_hour", "timezone_minute"]) {
  FIELD_NAMES[name] = name;
}
FIELD_NAMES.quarter = "quarter";
FIELD_NAMES.qtr = "quarter";

function fieldName(raw: unknown): string {
  const text = String(raw).trim().toLowerCase();
  const field = FIELD_NAMES[text];
  if (field === undefined) return fail(`unit "${clip(text)}" not recognized`);
  return field;
}

function int(n: number | bigint): PgNumeric {
  return typeof n === "bigint" ? PgNumeric.fromBigInt(n) : PgNumeric.fromSafeInteger(n);
}

/** C integer division (toward zero), as the Postgres source uses for these fields. */
function cdiv(a: number, b: number): number {
  return Math.trunc(a / b);
}

function isoWeekAndYear(days: number): { week: number; year: number } {
  const dow = (((days + 4) % 7) + 7) % 7; // 0 = Sunday
  const thursday = days - ((dow + 6) % 7) + 3;
  const [year] = civilFromDays(thursday);
  const week = Math.floor((thursday - daysFromCivil(year, 1, 1)) / 7) + 1;
  return { week, year };
}

const DATE_FIELDS = new Set([
  "d",
  "mon",
  "y",
  "dec",
  "c",
  "mil",
  "dow",
  "isodow",
  "doy",
  "quarter",
  "w",
  "isoyear",
  "epoch",
]);

function extractFromTimestamp(field: string, ts: SqlTimestamp, strictDate: boolean): PgNumeric | null {
  if (field === "julian" || field.startsWith("timezone")) {
    return fail(`extracting "${field}" is not supported in live queries`);
  }
  if (strictDate && ts.kind === "date" && !DATE_FIELDS.has(field)) {
    return fail(`unit "${field}" not supported for type date`);
  }
  if (ts.isInfinite) {
    // Fields that grow with time are infinite; the cyclic ones have no value.
    if (["epoch", "y", "dec", "c", "mil", "isoyear"].includes(field)) {
      return ts.micros > 0n ? PgNumeric.Infinity : PgNumeric.NegativeInfinity;
    }
    return null;
  }
  const days = Number(floorDivBig(ts.micros, MICROS_PER_DAY));
  const tod = Number(ts.micros - BigInt(days) * MICROS_PER_DAY);
  const [year, month, day] = civilFromDays(days);
  switch (field) {
    case "us":
      return int(tod % 60_000_000);
    case "ms":
      return PgNumeric.of(BigInt(tod % 60_000_000), 3);
    case "s":
      return PgNumeric.of(BigInt(tod % 60_000_000), 6);
    case "min":
      return int(Math.floor(tod / 60_000_000) % 60);
    case "h":
      return int(Math.floor(tod / 3_600_000_000));
    case "d":
      return int(day);
    case "mon":
      return int(month);
    case "quarter":
      return int(Math.floor((month - 1) / 3) + 1);
    case "y":
      return int(year > 0 ? year : year - 1);
    case "dec":
      return int(year >= 0 ? cdiv(year, 10) : -cdiv(8 - (year - 1), 10));
    case "c":
      return int(year > 0 ? cdiv(year + 99, 100) : -cdiv(99 - (year - 1), 100));
    case "mil":
      return int(year > 0 ? cdiv(year + 999, 1000) : -cdiv(999 - (year - 1), 1000));
    case "dow":
      return int((((days + 4) % 7) + 7) % 7);
    case "isodow":
      return int(((((days + 4) % 7) + 7) % 7) || 7);
    case "doy":
      return int(days - daysFromCivil(year, 1, 1) + 1);
    case "w":
      return int(isoWeekAndYear(days).week);
    case "isoyear": {
      const iso = isoWeekAndYear(days).year;
      return int(iso > 0 ? iso : iso - 1);
    }
    case "epoch":
      return ts.kind === "date" ? int(BigInt(days) * 86400n) : PgNumeric.of(ts.micros, 6);
    default:
      return fail(`unit "${field}" not supported for type ${sqlTypeNameOf(ts)}`);
  }
}

function extractFromInterval(field: string, iv: SqlInterval): PgNumeric {
  const years = cdiv(iv.months, 12);
  const mons = iv.months % 12;
  const secMicros = iv.micros % 60_000_000n;
  switch (field) {
    case "us":
      return int(secMicros);
    case "ms":
      return PgNumeric.of(secMicros, 3);
    case "s":
      return PgNumeric.of(secMicros, 6);
    case "min":
      return int((iv.micros / 60_000_000n) % 60n);
    case "h":
      return int(iv.micros / 3_600_000_000n);
    case "d":
      return int(iv.days);
    case "mon":
      return int(mons);
    case "quarter":
      return int(cdiv(mons, 3) + 1);
    case "y":
      return int(years);
    case "dec":
      return int(cdiv(years, 10));
    case "c":
      return int(cdiv(years, 100));
    case "mil":
      return int(cdiv(years, 1000));
    case "epoch": {
      // A year counts as 365.25 days and a month as 30.
      const seconds = BigInt(years) * 31_557_600n + BigInt(mons * 30 + iv.days) * 86_400n;
      return PgNumeric.of(seconds * 1_000_000n + iv.micros, 6);
    }
    default:
      return fail(`unit "${field}" not supported for type interval`);
  }
}

function requireTemporal(fn: string, v: unknown): SqlTimestamp | SqlInterval {
  if (v instanceof SqlTimestamp || v instanceof SqlInterval) return v;
  if (v instanceof Date) return temporalFromDate(v, "timestamptz");
  return fail(
    `function ${fn}(text, ${sqlTypeNameOf(v)}) is not supported; cast the value to date, timestamp, timestamptz or interval`
  );
}

/** `extract(field FROM v)` (a numeric) or, with `asFloat`, `date_part(field, v)` (a float8). */
export function sqlExtract(fieldRaw: unknown, v: unknown, asFloat: boolean): unknown {
  const field = fieldName(fieldRaw);
  const source = requireTemporal(asFloat ? "date_part" : "extract", v);
  const result =
    source instanceof SqlInterval
      ? extractFromInterval(field, source)
      : extractFromTimestamp(field, source, !asFloat);
  if (result === null) return null;
  return asFloat ? new SqlFloat(result.toNumber()) : result;
}

/** `date_trunc(field, v)`. A date is taken as timestamptz, as Postgres does. */
export function sqlDateTrunc(fieldRaw: unknown, v: unknown): SqlTimestamp {
  const field = fieldName(fieldRaw);
  const source = requireTemporal("date_trunc", v);
  if (source instanceof SqlInterval) {
    return fail("date_trunc() of an interval is not supported in live queries");
  }
  const kind: SqlTemporalKind = source.kind === "date" ? "timestamptz" : source.kind;
  if (source.isInfinite) return new SqlTimestamp(source.raw, source.micros, kind);
  let days = Number(floorDivBig(source.micros, MICROS_PER_DAY));
  let tod = Number(source.micros - BigInt(days) * MICROS_PER_DAY);
  let [year, month, day] = civilFromDays(days);
  let dateChanged = true;
  switch (field) {
    case "us":
      dateChanged = false;
      break;
    case "ms":
      tod -= tod % 1000;
      dateChanged = false;
      break;
    case "s":
      tod -= tod % 1_000_000;
      dateChanged = false;
      break;
    case "min":
      tod -= tod % 60_000_000;
      dateChanged = false;
      break;
    case "h":
      tod -= tod % 3_600_000_000;
      dateChanged = false;
      break;
    case "d":
      tod = 0;
      dateChanged = false;
      break;
    case "w":
      days -= ((((days + 4) % 7) + 7) % 7 + 6) % 7;
      tod = 0;
      dateChanged = false;
      break;
    case "mon":
      day = 1;
      break;
    case "quarter":
      month = 3 * Math.floor((month - 1) / 3) + 1;
      day = 1;
      break;
    case "y":
      month = 1;
      day = 1;
      break;
    case "dec":
      year = year > 0 ? cdiv(year, 10) * 10 : -cdiv(8 - (year - 1), 10) * 10;
      month = 1;
      day = 1;
      break;
    case "c":
      year = year > 0 ? cdiv(year + 99, 100) * 100 - 99 : -cdiv(99 - (year - 1), 100) * 100 + 1;
      month = 1;
      day = 1;
      break;
    case "mil":
      year = year > 0 ? cdiv(year + 999, 1000) * 1000 - 999 : -cdiv(999 - (year - 1), 1000) * 1000 + 1;
      month = 1;
      day = 1;
      break;
    default:
      return fail(`unit "${field}" not supported for type ${sqlTypeNameOf(source)}`);
  }
  if (dateChanged) {
    days = daysFromCivil(year, month, day);
    tod = 0;
  }
  return makeTemporal(BigInt(days) * MICROS_PER_DAY + BigInt(tod), kind);
}

/** `age(a, b)`: the difference in years, months, days and time, borrowing as Postgres does. */
export function sqlAge(aRaw: unknown, bRaw: unknown): SqlInterval {
  const read = (v: unknown): SqlTimestamp => {
    if (typeof v === "string") return parseTemporalInput(v, "timestamptz");
    const t = requireTemporal("age", v);
    if (t instanceof SqlInterval) return fail("function age(interval) does not exist");
    return t;
  };
  const a = read(aRaw);
  const b = read(bRaw);
  if (a.isInfinite || b.isInfinite) {
    return fail("age() of an infinite timestamp is not supported in live queries");
  }
  const split = (t: SqlTimestamp) => {
    const days = Number(floorDivBig(t.micros, MICROS_PER_DAY));
    const tod = Number(t.micros - BigInt(days) * MICROS_PER_DAY);
    const [year, month, day] = civilFromDays(days);
    return { year, month, day, tod };
  };
  const x = split(a);
  const y = split(b);
  const earlier = a.micros < b.micros;
  let micros = x.tod - y.tod;
  let day = x.day - y.day;
  let month = x.month - y.month;
  let year = x.year - y.year;
  if (earlier) {
    micros = -micros;
    day = -day;
    month = -month;
    year = -year;
  }
  while (micros < 0) {
    micros += MICROS_PER_DAY_N;
    day--;
  }
  while (day < 0) {
    // Borrow the length of the month before the later date's month.
    const from = earlier ? x : y;
    day += daysInMonth(from.year, from.month);
    month--;
  }
  while (month < 0) {
    month += 12;
    year--;
  }
  const sign = earlier ? -1 : 1;
  return new SqlInterval(sign * (year * 12 + month), sign * day, BigInt(sign * micros));
}

// ---------------------------------------------------------------------------------------------
// Casts

function castToInt(val: unknown, type: "int2" | "int4" | "int8"): number | bigint {
  const name = type === "int2" ? "smallint" : type === "int4" ? "integer" : "bigint";
  let big: bigint;
  if (typeof val === "number" && Number.isInteger(val)) big = BigInt(val);
  else if (typeof val === "bigint") big = val;
  else if (typeof val === "boolean") {
    if (type !== "int4") fail(`cannot cast type boolean to ${name}`);
    big = val ? 1n : 0n;
  } else if (val instanceof PgNumeric) {
    if (val.isNaN) fail(`cannot convert NaN to ${name}`);
    if (!val.isFinite) fail(`cannot convert infinity to ${name}`);
    big = val.toBigInt()!;
  } else if (typeof val === "number" && Number.isFinite(val)) {
    // A plain number with a fraction is a number of a JSON document or a parameter: a
    // decimal, rounded as a numeric is (2.5 is 3), not as a float8 (2.5 is 2).
    big = documentDecimal(val).toBigInt()!;
  } else if (val instanceof SqlFloat || typeof val === "number") {
    const d = typeof val === "number" ? val : val.v;
    if (!Number.isFinite(d)) fail(`${name} out of range`);
    const rounded = roundHalfEven(d);
    if (Math.abs(rounded) >= 2 ** 63 && !(rounded === -(2 ** 63))) fail(`${name} out of range`);
    big = BigInt(rounded);
  } else if (typeof val === "string") {
    const parsed = parsePgInteger(val);
    if (parsed === null) return fail(`invalid input syntax for type ${name}: "${clip(val)}"`);
    const [min, max] =
      type === "int2"
        ? [BigInt(INT2_MIN), BigInt(INT2_MAX)]
        : type === "int4"
          ? [BigInt(INT4_MIN), BigInt(INT4_MAX)]
          : [INT8_MIN, INT8_MAX];
    if (parsed < min || parsed > max) fail(`value "${clip(val)}" is out of range for type ${name}`);
    big = parsed;
  } else {
    return fail(`cannot cast type ${sqlTypeNameOf(val)} to ${name}`);
  }
  if (type === "int8") {
    if (big > INT8_MAX || big < INT8_MIN) fail("bigint out of range");
    return big;
  }
  const [min, max] = type === "int2" ? [INT2_MIN, INT2_MAX] : [INT4_MIN, INT4_MAX];
  if (big < BigInt(min) || big > BigInt(max)) fail(`${name} out of range`);
  return Number(big);
}

const JSONB_CAST_TARGETS: Readonly<Record<string, string>> = {
  int2: "smallint", smallint: "smallint", int4: "integer", int: "integer", integer: "integer",
  int8: "bigint", bigint: "bigint", numeric: "numeric", decimal: "numeric",
  float4: "real", real: "real", float8: "double precision", double: "double precision",
  "double precision": "double precision", bool: "boolean", boolean: "boolean",
};

/**
 * Casts a json/jsonb document to a type that is not text, as Postgres does: a JSON number
 * converts to the number types (through numeric, so 2.5 is 3 as an integer) and a JSON
 * boolean to boolean. A string, array or object does not convert, whatever it holds, and no
 * other type takes a document. A JSON null gives NULL, as Postgres 17 does (16 raises an error).
 */
export function castJsonbValue(
  val: unknown,
  baseType: string,
  typmods: readonly number[],
  toArray: boolean,
  fromJson: boolean
): unknown {
  const source = fromJson ? "json" : "jsonb";
  const target = toArray ? undefined : JSONB_CAST_TARGETS[baseType];
  // Only jsonb has these casts; a json value converts to nothing but text and jsonb.
  if (target === undefined || fromJson) {
    return fail(`cannot cast type ${source} to ${target ?? baseType}${toArray ? "[]" : ""}`);
  }
  if (val === JSON_NULL) return null;
  const kind =
    typeof val === "string" ? "string"
    : typeof val === "boolean" ? "boolean"
    : isSqlNumber(val) ? "numeric"
    : Array.isArray(val) ? "array"
    : "object";
  if (kind !== (target === "boolean" ? "boolean" : "numeric")) {
    return fail(`cannot cast jsonb ${kind} to type ${target}`);
  }
  if (target === "boolean") return val;
  const n = val as SqlNumber;
  return castSqlScalar(isDocumentDecimal(n) ? documentDecimal(n) : toPgNumeric(n), baseType, typmods);
}

function castToNumeric(val: unknown, typmods: readonly number[]): PgNumeric {
  let n: PgNumeric;
  if (typeof val === "string") n = parseNumericText(val);
  else if (isSqlNumber(val)) n = toPgNumeric(val);
  else return fail(`cannot cast type ${sqlTypeNameOf(val)} to numeric`);
  if (typmods.length === 0) return n;
  const precision = typmods[0]!;
  const scale = typmods[1] ?? 0;
  if (precision < 1 || precision > 1000) fail("NUMERIC precision must be between 1 and 1000");
  // Postgres' limits. Rounding works on 10^scale as a whole number, so the scale a query gives
  // must be checked before it is used.
  if (scale < -1000 || scale > 1000) fail(`NUMERIC scale ${scale} must be between -1000 and 1000`);
  if (n.isNaN) return n;
  if (!n.isFinite) fail("numeric field overflow");
  const rounded = n.round(scale);
  const digits = rounded.abs().toString().replace(".", "").replace(/^0+/, "");
  // Digits before the decimal point; negative for a value below 0.1 (0.012 has -1), so that
  // numeric(2,3), whose values stay below 10^-1, takes 0.012.
  const integerDigits = digits.length - Math.max(rounded.scale, 0);
  if (rounded.sign !== 0 && integerDigits > precision - scale) {
    fail(
      `numeric field overflow: a field with precision ${precision}, scale ${scale} must round to an absolute value less than 10^${precision - scale}`
    );
  }
  return rounded;
}

function castToFloat(val: unknown, single: boolean): SqlFloat {
  if (typeof val === "string") return parseFloatText(val, single);
  if (!isSqlNumber(val)) {
    return fail(`cannot cast type ${sqlTypeNameOf(val)} to ${single ? "real" : "double precision"}`);
  }
  if (val instanceof SqlFloat) {
    if (val.single === single) return val;
    if (!single) return new SqlFloat(val.v);
    const f = Math.fround(val.v);
    if (!Number.isFinite(f) && Number.isFinite(val.v)) fail("value out of range: overflow");
    if (f === 0 && val.v !== 0) fail("value out of range: underflow");
    return new SqlFloat(f, true);
  }
  const d = toDouble(val);
  if (!Number.isFinite(d) && !(val instanceof PgNumeric && !val.isFinite)) {
    fail(`"${clip(sqlValueToText(val))}" is out of range for type double precision`);
  }
  // A numeric too small for any double is refused too, not read as zero.
  if (d === 0 && val instanceof PgNumeric && val.sign !== 0) {
    fail(`"${clip(sqlValueToText(val))}" is out of range for type double precision`);
  }
  if (!single) return new SqlFloat(d);
  const f = roundToFloat4(d, () =>
    typeof val === "number" ? null : floatTextParts(sqlValueToText(val).replace(/^-/, ""))
  );
  if (!Number.isFinite(f) && Number.isFinite(d)) fail("value out of range: overflow");
  if (f === 0 && d !== 0) fail(`"${clip(sqlValueToText(val))}" is out of range for type real`);
  return new SqlFloat(f, true);
}

function castToBool(val: unknown): boolean {
  if (typeof val === "boolean") return val;
  if (typeof val === "string") return parseBoolText(val);
  if (typeof val === "number" && Number.isInteger(val)) return val !== 0;
  return fail(`cannot cast type ${sqlTypeNameOf(val)} to boolean`);
}

function castToTemporal(val: unknown, kind: SqlTemporalKind): SqlTimestamp {
  if (val instanceof SqlTimestamp) return castTemporal(val, kind);
  if (val instanceof Date) return temporalFromDate(val, kind);
  if (typeof val === "string") return parseTemporalInput(val, kind);
  return fail(`cannot cast type ${sqlTypeNameOf(val)} to ${kind}`);
}

/** Postgres' limits on the length in `char(n)` and `varchar(n)`. */
function checkCharLength(type: string, limit: number): void {
  if (limit < 1) fail(`length for type ${type} must be at least 1`);
  if (limit > 10485760) fail(`length for type ${type} cannot exceed 10485760`);
}

function truncateChars(text: string, limit: number): string {
  if (text.length <= limit) return text;
  const chars = [...text];
  return chars.length <= limit ? text : chars.slice(0, limit).join("");
}

/**
 * Casts a non-null scalar to the named type. `typmods` are the numbers in parentheses after
 * the type (`numeric(10,2)`, `varchar(3)`). A type the evaluator has no rules for is refused.
 */
export function castSqlScalar(val: unknown, baseType: string, typmods: readonly number[] = []): unknown {
  switch (baseType) {
    case "int2":
    case "smallint":
      return castToInt(val, "int2");
    case "int4":
    case "int":
    case "integer":
      return castToInt(val, "int4");
    case "oid": {
      const v = castToInt(val, "int8") as bigint;
      if (v < 0n || v > 4294967295n) fail("OID out of range");
      return v <= BigInt(INT4_MAX) ? Number(v) : v;
    }
    case "int8":
    case "bigint":
      return castToInt(val, "int8");
    case "numeric":
    case "decimal":
      return castToNumeric(val, typmods);
    case "float8":
    case "double":
    case "double precision":
      return castToFloat(val, false);
    case "float4":
    case "real":
      return castToFloat(val, true);
    case "bool":
    case "boolean":
      return castToBool(val);
    case "text":
    case "name":
      return sqlValueToText(val, true);
    case "varchar":
    case "character varying": {
      if (typmods.length > 0) checkCharLength("varchar", typmods[0]!);
      const text = sqlValueToText(val, true);
      return typmods.length > 0 ? truncateChars(text, typmods[0]!) : text;
    }
    case "bpchar":
    case "char":
    case "character": {
      if (typmods.length > 0) checkCharLength("char", typmods[0]!);
      const text = sqlValueToText(val, true);
      if (typmods.length === 0) return text;
      // The value is held as its conversion to text gives it: cut to the length, without
      // the blanks char(n) pads with. Those blanks do not count where the value is compared
      // or converted (`'a'::char(3) = 'a'`, `'a'::char(3)::text` is `a`), and a padded
      // string would make them count. Only the printed form of the value itself differs.
      return truncateChars(text, typmods[0]!).replace(/ +$/, "");
    }
    case "uuid": {
      if (typeof val !== "string") return fail(`cannot cast type ${sqlTypeNameOf(val)} to uuid`);
      // Postgres does not accept blanks around a uuid.
      return canonicalizeUuid(val) ?? fail(`invalid input syntax for type uuid: "${clip(val)}"`);
    }
    case "time":
    case "timetz": {
      // From text only (a literal, a parameter, a text value, or a time value, which is held
      // as the text Postgres prints): the time of day of a timestamp is not taken here.
      if (typmods.length > 0) fail(`${baseType} with a precision is not supported in live queries`);
      if (typeof val !== "string") {
        return fail(`cast from ${sqlTypeNameOf(val)} to ${baseType} is not supported in live queries`);
      }
      return readTimeInput(val, baseType === "timetz");
    }
    case "bytea": {
      if (typeof val !== "string") return fail(`cannot cast type ${sqlTypeNameOf(val)} to bytea`);
      return readByteaInput(val);
    }
    case "date":
    case "timestamp":
    case "timestamptz":
      if (typmods.length > 0) fail(`${baseType} with a precision is not supported in live queries`);
      return castToTemporal(val, baseType);
    case "interval": {
      if (typmods.length > 0) fail("interval with fields or a precision is not supported in live queries");
      if (val instanceof SqlInterval) return val;
      if (typeof val === "string") return parseIntervalInput(val);
      return fail(`cannot cast type ${sqlTypeNameOf(val)} to interval`);
    }
    case "json":
    case "jsonb": {
      if (val === JSON_NULL) return JSON_NULL;
      if (typeof val === "string") {
        let parsed: unknown;
        try {
          parsed = parseJsonDocument(val);
        } catch {
          return fail(`invalid input syntax for type json: "${clip(val)}"`);
        }
        return parsed === null ? JSON_NULL : parsed;
      }
      return val;
    }
    default:
      return fail(
        `cast to type "${clip(baseType)}" is not supported in live queries`
      );
  }
}

// ---------------------------------------------------------------------------------------------
// Input forms of the types held as the text Postgres prints (uuid, time, timetz, bytea)

const TIME_INPUT_RE =
  /^\s*T?(?:(\d{1,2}):(\d{1,2})(?::(\d{1,2})(?:\.(\d*))?)?|(\d{2})(\d{2})(?:(\d{2})(?:\.(\d*))?)?)(\s*)(am|pm)?(\s*)(z|utc|[+-]\d{1,2}(?::\d{2}(?::\d{2})?)?|[+-]\d{4})?\s*$/i;

const MICROS_PER_DAY_NUMBER = 86_400_000_000;

/**
 * A `time` or `timetz` value written as a constant, in the form Postgres prints it
 * (`16:05:00`, `16:05:00+00`). Postgres reads many spellings of a time. The ones read here
 * are a clock time `H:MM`, `H:MM:SS`, `HHMM` or `HHMMSS`, with up to six digits of a fraction
 * after the seconds, AM or PM, and for `timetz` a numeric offset or `Z`; a `time` ignores an
 * offset, and a `timetz` without one is at UTC, the zone of every connection of this
 * server. Any other spelling is refused, since it cannot be told from one Postgres rejects.
 */
export function readTimeInput(text: string, withZone: boolean): string {
  const typeLabel = withZone ? "time with time zone" : "time";
  const refuse = (): never =>
    fail(
      `invalid input syntax for type ${typeLabel}, or a form live queries do not read: "${clip(text)}" (use HH:MM:SS${withZone ? "+HH" : ""})`
    );
  const m = TIME_INPUT_RE.exec(text);
  if (!m) return refuse();
  let hour = Number(m[1] ?? m[5]);
  const minute = Number(m[2] ?? m[6]);
  const second = Number(m[3] ?? m[7] ?? "0");
  const fraction = m[4] ?? m[8] ?? "";
  // Postgres rounds a longer fraction to microseconds, by rules of its own.
  if (fraction.length > 6) return refuse();
  const outOfRange = (): never => fail(`date/time field value out of range: "${clip(text)}"`);
  const meridian = m[10]?.toLowerCase();
  const zone = m[12];
  // Letters that touch an offset are a zone name to Postgres (`PM-8` is a zone called PM,
  // eight hours west), and so are letters that touch the clock time's digits before a zone.
  if (meridian !== undefined && zone !== undefined && m[11] === "") return refuse();
  if (zone !== undefined && /^[a-z]/i.test(zone) && meridian !== undefined) return refuse();
  // Digits without colons followed by a minus sign are not a time to Postgres.
  if (m[5] !== undefined && zone !== undefined && zone[0] === "-") return refuse();
  let zh = 0;
  let zm = 0;
  let zs = 0;
  let zoneSign = "+";
  if (zone !== undefined && !/^(?:z|utc)$/i.test(zone)) {
    zoneSign = zone[0] === "-" ? "-" : "+";
    const body = zone.slice(1);
    if (body.includes(":")) {
      const parts = body.split(":").map(Number);
      zh = parts[0]!;
      zm = parts[1] ?? 0;
      zs = parts[2] ?? 0;
    } else if (body.length === 4) {
      zh = Number(body.slice(0, 2));
      zm = Number(body.slice(2));
    } else zh = Number(body);
    if (zh > 15 || zm > 59 || zs > 59) return fail(`time zone displacement out of range: "${clip(text)}"`);
  }
  if (meridian !== undefined) {
    if (hour > 12) return outOfRange();
    if (meridian === "am") hour = hour === 12 ? 0 : hour;
    else if (hour !== 12) hour += 12;
  }
  if (hour > 24 || minute > 59 || second > 60) return outOfRange();
  const micros = ((hour * 60 + minute) * 60 + second) * 1_000_000 + Number(fraction.padEnd(6, "0") || "0");
  if (micros > MICROS_PER_DAY_NUMBER) return outOfRange();

  const two = (n: number): string => String(n).padStart(2, "0");
  let out = printTimeMicros(micros);
  if (!withZone) return out;

  // Postgres prints a zero offset as +00 whatever its sign.
  const zeroOffset = zh === 0 && zm === 0 && zs === 0;
  out += `${zeroOffset ? "+" : zoneSign}${two(zh)}`;
  if (zm !== 0 || zs !== 0) out += `:${two(zm)}`;
  if (zs !== 0) out += `:${two(zs)}`;
  return out;
}

/** Microseconds since midnight as Postgres prints a time: `16:05:00`, `16:05:00.25`. */
function printTimeMicros(micros: number): string {
  const two = (n: number): string => String(n).padStart(2, "0");
  const wholeSeconds = Math.floor(micros / 1_000_000);
  const rest = micros % 1_000_000;
  let out = `${two(Math.floor(wholeSeconds / 3600))}:${two(Math.floor(wholeSeconds / 60) % 60)}:${two(wholeSeconds % 60)}`;
  if (rest !== 0) out += `.${String(rest).padStart(6, "0").replace(/0+$/, "")}`;
  return out;
}

const PRINTED_TIME_RE = /^(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?([+-]\d{2}(?::\d{2}(?::\d{2})?)?)?$/;

/** A time as Postgres prints it, taken apart: microseconds since midnight, and a timetz's zone. */
function parsePrintedTime(text: string): { micros: number; zone: string } {
  const m = PRINTED_TIME_RE.exec(text);
  if (!m) return fail(`invalid input syntax for type time: "${clip(text)}"`);
  const seconds = (Number(m[1]) * 60 + Number(m[2])) * 60 + Number(m[3]);
  return { micros: seconds * 1_000_000 + Number((m[4] ?? "").padEnd(6, "0")), zone: m[5] ?? "" };
}

/**
 * `time + interval` and `time - interval` (`sign` -1). Only the hours, minutes and seconds of
 * the interval count, and the result wraps at midnight: `23:00 + 2 hours` is `01:00`, and
 * `16:05 + 1 day` is `16:05`. A timetz keeps its zone.
 */
export function timePlusInterval(time: string, interval: SqlInterval, sign: 1 | -1 = 1): string {
  const { micros, zone } = parsePrintedTime(time);
  let result = (BigInt(micros) + BigInt(sign) * interval.micros) % MICROS_PER_DAY;
  if (result < 0n) result += MICROS_PER_DAY;
  return printTimeMicros(Number(result)) + zone;
}

/** A time as the interval since midnight, which Postgres makes of it beside a date or a timestamp. */
export function timeAsInterval(time: string): SqlInterval {
  const { micros, zone } = parsePrintedTime(time);
  if (zone !== "") fail("cannot cast type time with time zone to interval");
  return new SqlInterval(0, 0, BigInt(micros));
}

/** `time - time`: the interval from the second to the first. */
export function timeDifference(a: string, b: string): SqlInterval {
  return new SqlInterval(0, 0, timeAsInterval(a).micros - timeAsInterval(b).micros);
}

/** The bytes of a bytea value, which is held as `\x` and two hex digits a byte. */
function byteaLength(value: string): number {
  return (value.length - 2) / 2;
}

/** `bytea || bytea`. */
export function concatBytea(a: string, b: string): string {
  return a + b.slice(2);
}

/**
 * `length`, `octet_length` and `bit_length` of a bytea value or a bit string. They count
 * bytes and bits, not the characters of the text the value is held as.
 */
export function sizeOfPrintedValue(fn: string, typeName: string, value: string): number {
  if (typeName === "bytea") return fn === "bit_length" ? byteaLength(value) * 8 : byteaLength(value);
  if (typeName === "bit" || typeName === "varbit") {
    return fn === "octet_length" ? Math.ceil(value.length / 8) : value.length;
  }
  return fail(`function ${fn}(${typeName}) does not exist`);
}

/** `&`, `|`, `#` on two bit strings of one length, and `<<`, `>>` by a number of places. */
export function bitStringOperator(op: string, l: unknown, r: unknown): string {
  if (typeof l !== "string") return fail(`operator does not exist: ${sqlTypeNameOf(l)} ${op} bit`);
  if (op === "<<" || op === ">>") {
    if (typeof r !== "number" || !Number.isInteger(r)) return fail(`operator does not exist: bit ${op} ${sqlTypeNameOf(r)}`);
    const places = op === "<<" ? r : -r;
    const by = Math.min(Math.abs(places), l.length);
    return places >= 0 ? l.slice(by) + "0".repeat(by) : "0".repeat(by) + l.slice(0, l.length - by);
  }
  if (typeof r !== "string") return fail(`operator does not exist: bit ${op} ${sqlTypeNameOf(r)}`);
  if (l.length !== r.length) {
    const name = op === "&" ? "AND" : op === "|" ? "OR" : "XOR";
    return fail(`cannot ${name} bit strings of different sizes`);
  }
  let out = "";
  for (let i = 0; i < l.length; i++) {
    const a = l[i] === "1";
    const b = r[i] === "1";
    out += (op === "&" ? a && b : op === "|" ? a || b : a !== b) ? "1" : "0";
  }
  return out;
}

/** `~` on a bit string. */
export function bitStringNot(value: string): string {
  let out = "";
  for (const ch of value) out += ch === "1" ? "0" : "1";
  return out;
}

/** `bit::int4` and `bit::int8`: the bits as a two's complement number of that width. */
export function bitStringToInteger(value: string, type: "int4" | "int8"): number | bigint {
  const width = type === "int4" ? 32 : 64;
  if (value.length > width) fail(type === "int4" ? "integer out of range" : "bigint out of range");
  const signed = BigInt.asIntN(width, value === "" ? 0n : BigInt(`0b${value}`));
  return type === "int4" ? Number(signed) : signed;
}

const HEX_DIGITS = "0123456789abcdef";

/**
 * A `bytea` value written as a constant, in the form Postgres prints it (`\x41`). Reads the
 * hex form (`\x` and pairs of hex digits) and the escape form (the bytes of the text, `\\`
 * for a backslash, `\ooo` for a byte in octal).
 */
export function readByteaInput(text: string): string {
  if (text.startsWith("\\x")) {
    let out = "\\x";
    let i = 2;
    while (i < text.length) {
      const ch = text[i]!;
      if (ch === " " || ch === "\n" || ch === "\t" || ch === "\r" || ch === "\v" || ch === "\f") {
        i++;
        continue;
      }
      const hi = HEX_DIGITS.indexOf(ch.toLowerCase());
      if (hi < 0) return fail(`invalid hexadecimal digit: "${clip(ch)}"`);
      if (i + 1 >= text.length) return fail("invalid hexadecimal data: odd number of digits");
      const lo = HEX_DIGITS.indexOf(text[i + 1]!.toLowerCase());
      if (lo < 0) return fail(`invalid hexadecimal digit: "${clip(text[i + 1]!)}"`);
      out += HEX_DIGITS[hi]! + HEX_DIGITS[lo]!;
      i += 2;
    }
    return out;
  }
  const bytes: number[] = [];
  const invalid = (): never => fail("invalid input syntax for type bytea");
  for (let i = 0; i < text.length; ) {
    const ch = text[i]!;
    if (ch !== "\\") {
      const codePoint = text.codePointAt(i)!;
      const char = String.fromCodePoint(codePoint);
      if (codePoint === 0 || (codePoint >= 0xd800 && codePoint <= 0xdfff)) return invalid();
      for (const byte of Buffer.from(char, "utf8")) bytes.push(byte);
      i += char.length;
      continue;
    }
    if (text[i + 1] === "\\") {
      bytes.push(0x5c);
      i += 2;
      continue;
    }
    const octal = text.slice(i + 1, i + 4);
    if (!/^[0-3][0-7][0-7]$/.test(octal)) return invalid();
    bytes.push(parseInt(octal, 8));
    i += 4;
  }
  let out = "\\x";
  for (const byte of bytes) out += HEX_DIGITS[byte >> 4]! + HEX_DIGITS[byte & 15]!;
  return out;
}

/** Types held as the text Postgres prints for which a constant can be written in other forms. */
const TEXT_FORM_SCALAR_TYPES = new Set(["uuid", "time", "timetz", "bytea", "bit", "varbit"]);

/** Element types an array constant is read with; other arrays are left as they are written. */
const ARRAY_CONSTANT_ELEMENT_TYPES = new Set([
  "int2", "int4", "int8", "numeric", "float4", "float8", "bool",
  "text", "varchar", "name",
  "date", "timestamp", "timestamptz", "interval", "json", "jsonb",
  "uuid", "time", "timetz", "bytea", "bit", "varbit",
]);

/**
 * The type name of a column or cast, when a constant next to a value of that type has to be
 * read as that type before the two are compared: uuid, time, timetz, bytea and the arrays
 * whose elements the engine knows. Undefined for every other type.
 */
export function constantInputTypeName(typeName: string | undefined): string | undefined {
  if (!typeName) return undefined;
  let name = typeName.toLowerCase();
  let dims = "";
  while (name.endsWith("[]")) {
    name = name.slice(0, -2);
    dims = "[]";
  }
  if (name === "time without time zone") name = "time";
  else if (name === "time with time zone") name = "timetz";
  else if (name === "bit varying") name = "varbit";
  if (dims === "") return TEXT_FORM_SCALAR_TYPES.has(name) ? name : undefined;
  return ARRAY_CONSTANT_ELEMENT_TYPES.has(name) ? `${name}[]` : undefined;
}

const constantInputCache = new Map<string, unknown>();

/**
 * The run-time value of a constant written as text, read as `typeName` (one of the names
 * `constantInputTypeName` returns). `u = 'A0EE...'` on a uuid column compares the uuid, in
 * the one form the column's values have; `a = '{ "x", y }'` compares the array.
 */
export function readConstantInput(text: string, typeName: string): unknown {
  const key = `${typeName}\u0000${text}`;
  const cached = constantInputCache.get(key);
  if (cached !== undefined) return copyArrays(cached);
  let value: unknown;
  if (typeName.endsWith("[]")) {
    const element = typeName.slice(0, -2);
    if (/^\s*\[/.test(text)) {
      // `[2:3]={1,2}` is another array than `{1,2}` to Postgres: its bounds count.
      fail("an array constant with explicit bounds is not supported in live queries");
    }
    value = parseArrayConstant(text, (item) => readScalarInput(item, element));
  } else value = readScalarInput(text, typeName);
  if (constantInputCache.size >= 4096) constantInputCache.clear();
  constantInputCache.set(key, value);
  return copyArrays(value);
}

/** An array read once is handed out as a copy each time, so that no caller shares it. */
function copyArrays(value: unknown): unknown {
  return Array.isArray(value) ? value.map(copyArrays) : value;
}

const isArraySpace = (ch: string | undefined): boolean =>
  ch === " " || ch === "\t" || ch === "\n" || ch === "\r" || ch === "\v" || ch === "\f";

/**
 * Reads an array constant (`{1,2}`, `{ "a b", c }`, `{{1,2},{3,4}}`) the way Postgres'
 * array_in does, and refuses what it rejects: an empty item, text after the closing brace,
 * rows of different lengths.
 */
function parseArrayConstant(text: string, readElement: (item: string) => unknown): unknown[] {
  const malformed = (): never => fail(`malformed array literal: "${clip(text)}"`);
  const n = text.length;
  let i = 0;
  const skipSpace = (): void => {
    while (i < n && isArraySpace(text[i])) i++;
  };
  const parseArray = (): unknown[] => {
    i++; // the opening brace
    const items: unknown[] = [];
    skipSpace();
    if (text[i] === "}") {
      i++;
      return items;
    }
    for (;;) {
      skipSpace();
      if (i >= n) return malformed();
      if (text[i] === "{") items.push(parseArray());
      else if (text[i] === '"') {
        i++;
        let item = "";
        for (;;) {
          if (i >= n) return malformed();
          const ch = text[i]!;
          if (ch === "\\") {
            if (i + 1 >= n) return malformed();
            item += text[i + 1]!;
            i += 2;
          } else if (ch === '"') {
            i++;
            break;
          } else {
            item += ch;
            i++;
          }
        }
        items.push(readElement(item));
      } else {
        let item = "";
        // Blanks at the end are dropped, unless a backslash made one part of the item.
        let keep = 0;
        let escaped = false;
        while (i < n && text[i] !== "," && text[i] !== "}") {
          const ch = text[i]!;
          if (ch === "{" || ch === '"') return malformed();
          if (ch === "\\") {
            if (i + 1 >= n) return malformed();
            item += text[i + 1]!;
            i += 2;
            keep = item.length;
            escaped = true;
          } else {
            item += ch;
            i++;
            if (!isArraySpace(ch)) keep = item.length;
          }
        }
        item = item.slice(0, keep);
        if (item === "" && !escaped) return malformed();
        items.push(!escaped && item.toUpperCase() === "NULL" ? null : readElement(item));
      }
      skipSpace();
      if (text[i] === ",") {
        i++;
        continue;
      }
      if (text[i] === "}") {
        i++;
        return items;
      }
      return malformed();
    }
  };
  skipSpace();
  if (text[i] !== "{") return malformed();
  const out = parseArray();
  skipSpace();
  if (i !== n) return malformed();
  // Every row of a nested array has the same shape.
  const shapeOf = (value: unknown): string => {
    if (!Array.isArray(value)) return "";
    const shapes = new Set(value.map(shapeOf));
    if (shapes.size > 1 || (value.length === 0 && value !== out)) return malformed();
    return `${value.length}[${[...shapes][0] ?? ""}]`;
  };
  shapeOf(out);
  return out;
}

function readScalarInput(text: string, typeName: string): unknown {
  switch (typeName) {
    case "uuid":
      return canonicalizeUuid(text) ?? fail(`invalid input syntax for type uuid: "${clip(text)}"`);
    case "time":
      return readTimeInput(text, false);
    case "timetz":
      return readTimeInput(text, true);
    case "bytea":
      return readByteaInput(text);
    case "bit":
    case "varbit":
      return readBitStringText(text);
    case "text":
    case "varchar":
    case "name":
      return text;
    default:
      return castSqlScalar(text, typeName, []);
  }
}

// ---------------------------------------------------------------------------------------------
// Keys, JSON output and row coercion

/** A double as a plain decimal (no exponent), from the shortest digits that read back. */
function doubleToPlainDecimal(v: number): string {
  const text = String(v);
  if (!text.includes("e")) return text;
  const [mantissa, expText] = text.split("e");
  const negative = mantissa!.startsWith("-");
  const digits = mantissa!.replace("-", "").replace(".", "");
  const pointAt = (mantissa!.replace("-", "").indexOf(".") + 1 || mantissa!.replace("-", "").length + 1) - 1 + Number(expText);
  let out: string;
  if (pointAt <= 0) out = `0.${"0".repeat(-pointAt)}${digits}`;
  else if (pointAt >= digits.length) out = digits + "0".repeat(pointAt - digits.length);
  else out = `${digits.slice(0, pointAt)}.${digits.slice(pointAt)}`;
  return negative ? `-${out}` : out;
}

function stripDecimalZeros(text: string): string {
  if (!text.includes(".")) return text;
  const out = text.replace(/0+$/, "").replace(/\.$/, "");
  return out === "-0" || out === "" ? "0" : out;
}

/**
 * One spelling per numeric value, whatever its type and scale: `1`, `1.0` (numeric) and `1`
 * (float8) all give `1`. Used for hashing in joins, GROUP BY and DISTINCT, so equal values of
 * different types meet. NaN gives `NaN`.
 */
export function numberKeyText(v: SqlNumber): string {
  if (typeof v === "number") {
    if (Number.isInteger(v)) return v === 0 ? "0" : Number.isSafeInteger(v) ? String(v) : doubleToPlainDecimal(v);
    if (Number.isNaN(v)) return "NaN";
    return Number.isFinite(v) ? doubleToPlainDecimal(v) : v > 0 ? "Infinity" : "-Infinity";
  }
  if (typeof v === "bigint") return v.toString(10);
  if (v instanceof SqlFloat) return numberKeyText(v.v === 0 ? 0 : v.v);
  if (!v.isFinite) return v.toString();
  if (v.scale <= 0) return v.toString();
  const out = stripDecimalZeros(v.toString());
  return out === "-0" ? "0" : out;
}

/**
 * The sign, significant digits and decimal exponent of a finite non-zero number:
 * value = ±0.d1d2d3... × 10^exp. Used for order-preserving sort keys.
 */
export function numberSortParts(
  v: SqlNumber
): { negative: boolean; digits: string; exp: number } | "zero" | "nan" | "inf" | "-inf" {
  const text = numberKeyText(v);
  if (text === "NaN") return "nan";
  if (text === "Infinity") return "inf";
  if (text === "-Infinity") return "-inf";
  const negative = text.startsWith("-");
  const body = negative ? text.slice(1) : text;
  const point = body.indexOf(".");
  const intPart = point < 0 ? body : body.slice(0, point);
  const fracPart = point < 0 ? "" : body.slice(point + 1);
  const all = intPart + fracPart;
  const firstNonZero = all.search(/[1-9]/);
  if (firstNonZero < 0) return "zero";
  const digits = all.slice(firstNonZero).replace(/0+$/, "");
  return { negative, digits, exp: intPart.length - firstNonZero };
}

/**
 * How a numeric travels in JSON: a number when a double holds the value exactly (up to 15
 * significant digits), otherwise a string with every digit. A 64-bit integer follows the same
 * rule (a number while it is a safe integer).
 */
function numericToJson(n: PgNumeric): number | string {
  if (!n.isFinite) return n.toString();
  const text = n.toString();
  const significant = text.replace("-", "").replace(".", "").replace(/^0+/, "").replace(/0+$/, "");
  if (significant.length <= 15 && text.length <= 40) return Number(text);
  return text;
}

/** Converts a scalar run-time value to what is sent to the client; other values pass through. */
export function sqlValueToJson(v: unknown): unknown {
  if (typeof v === "bigint") {
    const n = Number(v);
    return Number.isSafeInteger(n) ? n : v.toString(10);
  }
  if (v instanceof PgNumeric) return numericToJson(v);
  if (v instanceof SqlFloat) return v.toJSON();
  if (v instanceof SqlTimestamp) return v.raw;
  if (v instanceof SqlInterval) return v.toString();
  if (typeof v === "number" && !Number.isFinite(v)) return formatPgFloat(v);
  return v;
}

function coerceLiveScalar(raw: unknown, typeName: string): unknown {
  switch (typeName) {
    case "bool": {
      if (typeof raw === "boolean") return raw;
      if (typeof raw === "number") return raw !== 0;
      const s = String(raw).trim().toLowerCase();
      if (s === "t" || s === "true" || s === "1" || s === "yes" || s === "on") return true;
      if (s === "f" || s === "false" || s === "0" || s === "no" || s === "off") return false;
      return Boolean(raw);
    }
    case "int2":
    case "int4":
    case "oid": {
      if (typeof raw === "number") return raw;
      const n = Number(raw);
      return Number.isNaN(n) ? raw : Math.trunc(n);
    }
    case "int8": {
      if (typeof raw === "bigint") return raw;
      if (typeof raw === "number") return Number.isFinite(raw) ? BigInt(Math.trunc(raw)) : raw;
      try {
        return BigInt(String(raw).trim());
      } catch {
        return raw;
      }
    }
    case "numeric": {
      if (raw instanceof PgNumeric) return raw;
      if (typeof raw === "bigint") return PgNumeric.fromBigInt(raw);
      if (typeof raw === "number") return PgNumeric.parse(String(raw), true) ?? PgNumeric.fromFloat8(raw);
      if (typeof raw === "string") return PgNumeric.parse(raw, true) ?? raw;
      return raw;
    }
    case "float8":
    case "float4": {
      const single = typeName === "float4";
      if (raw instanceof SqlFloat) return raw;
      if (typeof raw === "number") return new SqlFloat(single ? Math.fround(raw) : raw, single);
      if (typeof raw === "bigint") return new SqlFloat(Number(raw), single);
      if (typeof raw === "string") {
        const v = parsePgFloat(raw);
        if (v === null) return raw;
        return single
          ? new SqlFloat(roundToFloat4(v, () => floatTextParts(raw.trim().replace(/^[+-]/, ""))), true)
          : new SqlFloat(v);
      }
      return raw;
    }
    case "date":
    case "timestamp":
    case "timestamptz": {
      if (raw instanceof SqlTimestamp) return raw;
      if (raw instanceof Date) {
        return Number.isNaN(raw.getTime()) ? null : temporalFromDate(raw, typeName);
      }
      return typeof raw === "string" ? temporalFromPgText(raw, typeName) : String(raw);
    }
    case "interval":
      if (raw instanceof SqlInterval) return raw;
      return typeof raw === "string" ? intervalFromPgText(raw) : String(raw);
    case "json":
    case "jsonb": {
      if (typeof raw === "string") {
        try {
          const parsed: unknown = parseJsonDocument(raw, true);
          return parsed === null ? JSON_NULL : parsed;
        } catch {
          return raw;
        }
      }
      return raw;
    }
    default:
      if (raw instanceof Date) return raw.toISOString();
      return typeof raw === "string" ? raw : String(raw);
  }
}

/**
 * Turns a column value as Postgres delivers it (text from the wire, or an already decoded JS
 * value from a test double) into the run-time value for the column's type.
 */
export function coerceLiveValue(raw: unknown, typeName: string, dimensions = 0): unknown {
  if (raw === null || raw === undefined) return null;
  if (dimensions > 0) {
    const mapArray = (arr: readonly unknown[]): unknown[] =>
      arr.map((el) =>
        el === null || el === undefined
          ? null
          : Array.isArray(el)
            ? mapArray(el)
            : coerceLiveScalar(el, typeName)
      );
    if (Array.isArray(raw)) return mapArray(raw);
    if (typeof raw === "string") {
      return pgArrayParser(raw, (elem) => (elem === null ? null : coerceLiveScalar(elem, typeName)));
    }
    return [coerceLiveScalar(raw, typeName)];
  }
  return coerceLiveScalar(raw, typeName);
}

const wireTextNeeded = new WeakMap<object, boolean>();

/**
 * Whether a row of this table, read into run-time values and written out again, can differ
 * from the text Postgres gave. A shape sends Postgres' text, so for such a table the shape's
 * own rows are sent from that text, kept beside the circuit.
 *
 * The run-time value of every scalar the engine reads prints as Postgres printed it (checked
 * against Postgres for integers, floats, numerics, dates, timestamps and intervals), except a
 * JSON document: `json` is the text as it was written, and `jsonb` has Postgres' spacing and
 * keeps `1.50`. An array does not: its dimensions and bounds are not kept (`{{1,2},{3,4}}`,
 * `[2:3]={1,2}`) and its elements print in the engine's form (`{t,f}`, documents).
 *
 * The kept text is found by the row's key as the engine prints it, so such a column must not
 * be part of the key: a table without a primary key, where every column is, keeps sending the
 * engine's form. `numeric` is on the list as it was before the engine held it exactly.
 */
export function relationNeedsWireText(
  relation: {
    readonly columns: ReadonlyArray<{
      readonly typeName: string;
      readonly dimensions?: number;
      readonly isKey?: boolean;
    }>;
  }
): boolean {
  let needed = wireTextNeeded.get(relation);
  if (needed === undefined) {
    const printsOtherwise = (c: { typeName: string; dimensions?: number }): boolean =>
      (c.dimensions ?? 0) > 0 || c.typeName === "json" || c.typeName === "jsonb";
    const keyed = relation.columns.filter((c) => c.isKey);
    const keyColumns = keyed.length > 0 ? keyed : relation.columns;
    needed =
      relation.columns.some((c) => c.typeName === "numeric" && (c.dimensions ?? 0) === 0) ||
      (relation.columns.some(printsOtherwise) && !keyColumns.some(printsOtherwise));
    wireTextNeeded.set(relation, needed);
  }
  return needed;
}

/**
 * A JSON document with the members of every object in sorted order, which is the order a
 * document has once it was stored and read back. Written this way a document has one text,
 * whether its row comes from the first rows or from a later change.
 */
export function withSortedJsonMembers(v: unknown): unknown {
  if (v === null || typeof v !== "object") return v;
  if (Array.isArray(v)) {
    let changed = false;
    const out = v.map((el) => {
      const sorted = withSortedJsonMembers(el);
      if (sorted !== el) changed = true;
      return sorted;
    });
    return changed ? out : v;
  }
  if (Object.getPrototypeOf(v) !== Object.prototype) return v;
  const rec = v as Record<string, unknown>;
  const keys = Object.keys(rec);
  let changed = false;
  for (let i = 1; i < keys.length && !changed; i++) {
    if (keys[i - 1]! > keys[i]!) changed = true;
  }
  const out: Record<string, unknown> = {};
  for (const k of changed ? [...keys].sort() : keys) {
    const sorted = withSortedJsonMembers(rec[k]);
    if (sorted !== rec[k]) changed = true;
    Object.defineProperty(out, k, { value: sorted, enumerable: true, writable: true, configurable: true });
  }
  return changed ? out : v;
}

// ---------------------------------------------------------------------------------------------
// sum() and avg()

/**
 * Running state of `sum`/`avg` over one group, as plain JSON so it can be stored. Integers and
 * numerics are summed exactly and can be retracted exactly. Floats are added in arrival order,
 * as Postgres adds them in scan order, until a row is taken out; from then on the answer is
 * the exact sum rounded once (Postgres' own float sum depends on the order it reads rows in,
 * so after an update there is no single last digit to reproduce).
 */
export interface SumState {
  /** Non-null inputs. */
  n: number;
  /** Exact part: coefficient (decimal text) at scale `s`. */
  c: string;
  s: number;
  /** How many inputs have each display scale; the sum shows the largest one present. */
  sc: Record<string, number>;
  /** Inputs by type: int2/int4, int8, numeric, float8, float4. */
  i4: number;
  i8: number;
  nu: number;
  f8: number;
  f4: number;
  /**
   * Float part, twice. `fs` adds the finite float inputs the way Postgres does, one after the
   * other in the order they arrive (`fd` the same in float8, which is how `avg(real)` adds):
   * while rows are only added, that is Postgres' own answer, rounding included. A row cannot
   * be taken out of such a sum without leaving a rounding error behind, so the sum is also
   * kept exactly, as `fx` (hexadecimal, with a sign) times 2^`fe`, and from the first row
   * taken out (`fr`) the answer is that exact sum, rounded once. NaN and the infinities are
   * counted apart for the same reason.
   */
  fs: number;
  fd: number;
  fx: string;
  fe: number;
  fr: number;
  /** Interval inputs: how many, and their months, days and microseconds (decimal text). */
  iv: number;
  im: number;
  id: number;
  iu: string;
  nan: number;
  pinf: number;
  ninf: number;
}

export function newSumState(): SumState {
  return {
    n: 0, c: "0", s: 0, sc: {}, i4: 0, i8: 0, nu: 0, f8: 0, f4: 0, fs: 0, fd: 0, fx: "0", fe: 0, fr: 0, nan: 0, pinf: 0, ninf: 0,
    iv: 0, im: 0, id: 0, iu: "0",
  };
}

function addExact(state: SumState, coef: bigint, scale: number, delta: number): void {
  let total = BigInt(state.c);
  if (scale > state.s) {
    total *= 10n ** BigInt(scale - state.s);
    state.s = scale;
  } else if (scale < state.s) {
    coef *= 10n ** BigInt(state.s - scale);
  }
  state.c = (total + coef * BigInt(delta)).toString(10);
}

/** Adds (`delta` > 0) or retracts (`delta` < 0) `delta` copies of a non-null input. */
export function sumStateAdd(state: SumState, fn: string, valRaw: unknown, delta: number): void {
  let val = valRaw;
  if (val instanceof SqlInterval) {
    if (state.n !== state.iv) fail(`${fn}() of intervals and numbers together is not supported`);
    state.n += delta;
    state.iv += delta;
    state.im += val.months * delta;
    state.id += val.days * delta;
    state.iu = (BigInt(state.iu) + val.micros * BigInt(delta)).toString(10);
    return;
  }
  if (typeof val === "string") val = PgNumeric.parse(val) ?? fail(`function ${fn}(text) does not exist`);
  if (!isSqlNumber(val)) return fail(`function ${fn}(${sqlTypeNameOf(val)}) does not exist`);
  if (state.iv !== 0) fail(`${fn}() of intervals and numbers together is not supported`);
  const v = normNumber(val);
  state.n += delta;
  if (typeof v === "number") {
    state.i4 += delta;
    addExact(state, BigInt(v), 0, delta);
  } else if (typeof v === "bigint") {
    state.i8 += delta;
    addExact(state, v, 0, delta);
  } else if (v instanceof PgNumeric) {
    state.nu += delta;
    if (v.isNaN) state.nan += delta;
    else if (!v.isFinite) {
      if (v.sign > 0) state.pinf += delta;
      else state.ninf += delta;
    } else {
      const key = String(v.scale);
      const count = (state.sc[key] ?? 0) + delta;
      if (count === 0) delete state.sc[key];
      else state.sc[key] = count;
      addExact(state, v.coef, v.scale, delta);
    }
  } else {
    if (v.single) state.f4 += delta;
    else state.f8 += delta;
    if (Number.isNaN(v.v)) state.nan += delta;
    else if (v.v === Number.POSITIVE_INFINITY) state.pinf += delta;
    else if (v.v === Number.NEGATIVE_INFINITY) state.ninf += delta;
    else {
      if (delta < 0) state.fr = 1;
      const next = state.fs + v.v * delta;
      // A float4 sum is kept in float4, as Postgres keeps it.
      state.fs = v.single && state.f8 === 0 ? Math.fround(next) : next;
      state.fd += v.v * delta;
      addExactFloat(state, v.v, delta);
    }
  }
}

const FLOAT_BITS = new DataView(new ArrayBuffer(8));

function parseSignedHex(text: string): bigint {
  return text.startsWith("-") ? -BigInt(`0x${text.slice(1)}`) : BigInt(`0x${text}`);
}

function formatSignedHex(value: bigint): string {
  return value < 0n ? `-${(-value).toString(16)}` : value.toString(16);
}

/** Adds `delta` copies of a finite double to the exact float part. */
function addExactFloat(state: SumState, value: number, delta: number): void {
  if (value === 0) return;
  FLOAT_BITS.setFloat64(0, value, false);
  const bits = FLOAT_BITS.getBigUint64(0, false);
  const biased = Number((bits >> 52n) & 0x7ffn);
  const fraction = bits & 0xfffffffffffffn;
  // value = mantissa * 2^exponent, exactly.
  let mantissa = biased === 0 ? fraction : fraction | 0x10000000000000n;
  let exponent = biased === 0 ? -1074 : biased - 1075;
  while ((mantissa & 0xffn) === 0n) {
    mantissa >>= 8n;
    exponent += 8;
  }
  if (value < 0) mantissa = -mantissa;
  let total = parseSignedHex(state.fx);
  if (total === 0n) {
    state.fe = exponent;
  } else if (exponent < state.fe) {
    total <<= BigInt(state.fe - exponent);
    state.fe = exponent;
  } else {
    mantissa <<= BigInt(exponent - state.fe);
  }
  state.fx = formatSignedHex(total + mantissa * BigInt(delta));
}

/** The exact float part as the nearest double (ties to even); an infinity when out of range. */
function exactFloatTotal(state: SumState): number {
  const total = parseSignedHex(state.fx);
  if (total === 0n) return 0;
  const negative = total < 0n;
  let magnitude = negative ? -total : total;
  let exponent = state.fe;
  const length = magnitude.toString(2).length;
  // Keep 53 bits, or fewer where the result is subnormal.
  const drop = Math.max(length - 53, -1074 - exponent, 0);
  if (drop > 0) {
    const shift = BigInt(drop);
    const rest = magnitude & ((1n << shift) - 1n);
    const half = 1n << (shift - 1n);
    magnitude >>= shift;
    if (rest > half || (rest === half && (magnitude & 1n) === 1n)) magnitude += 1n;
    exponent += drop;
  }
  // A power of two beyond the range of a double is applied in two steps.
  let result = Number(magnitude);
  while (exponent > 1000) {
    result *= 2 ** 1000;
    exponent -= 1000;
  }
  while (exponent < -1000) {
    result *= 2 ** -1000;
    exponent += 1000;
  }
  result *= 2 ** exponent;
  return negative ? -result : result;
}

function sumSpecial(state: SumState): number | null {
  if (state.nan > 0 || (state.pinf > 0 && state.ninf > 0)) return Number.NaN;
  if (state.pinf > 0) return Number.POSITIVE_INFINITY;
  if (state.ninf > 0) return Number.NEGATIVE_INFINITY;
  return null;
}

function exactSum(state: SumState): PgNumeric {
  let scale = 0;
  for (const key of Object.keys(state.sc)) scale = Math.max(scale, Number(key));
  const coef = BigInt(state.c);
  // The stored scale only grows; show the largest scale still present among the inputs.
  if (scale < state.s) return PgNumeric.of(coef / 10n ** BigInt(state.s - scale), scale);
  return PgNumeric.of(coef, state.s);
}

function specialNumeric(special: number): PgNumeric {
  return Number.isNaN(special)
    ? PgNumeric.NaN
    : special > 0
      ? PgNumeric.Infinity
      : PgNumeric.NegativeInfinity;
}

/**
 * `sum()`: bigint for int2/int4 inputs, numeric for int8/numeric, float for float inputs.
 * Null without inputs.
 */
export function sumStateSum(state: SumState): unknown {
  if (state.n <= 0) return null;
  if (state.iv > 0) return new SqlInterval(state.im, state.id, BigInt(state.iu));
  const special = sumSpecial(state);
  if (state.f8 > 0 || state.f4 > 0) {
    const single = state.f8 === 0 && state.i4 === 0 && state.i8 === 0 && state.nu === 0;
    if (special !== null) return new SqlFloat(special, single);
    const exact = state.c === "0" ? 0 : exactSum(state).toNumber();
    const total = (state.fr ? exactFloatTotal(state) : state.fs) + exact;
    if (!Number.isFinite(total) || (single && !Number.isFinite(Math.fround(total)))) {
      fail("value out of range: overflow");
    }
    return new SqlFloat(single ? Math.fround(total) : total, single);
  }
  if (special !== null) return specialNumeric(special);
  if (state.nu > 0 || state.i8 > 0) return exactSum(state);
  return checkInt8(BigInt(state.c));
}

/** `avg()`: numeric for integer and numeric inputs, float8 for float inputs. */
export function sumStateAvg(state: SumState): unknown {
  if (state.n <= 0) return null;
  if (state.iv > 0) {
    return sqlArith("/", new SqlInterval(state.im, state.id, BigInt(state.iu)), new SqlFloat(state.n), false);
  }
  const special = sumSpecial(state);
  if (state.f8 > 0 || state.f4 > 0) {
    if (special !== null) return new SqlFloat(special);
    const exact = state.c === "0" ? 0 : exactSum(state).toNumber();
    const total = (state.fr ? exactFloatTotal(state) : state.fd) + exact;
    if (!Number.isFinite(total)) fail("value out of range: overflow");
    return new SqlFloat(total / state.n);
  }
  if (special !== null) return specialNumeric(special);
  return exactSum(state).div(PgNumeric.fromSafeInteger(state.n)) ?? fail("division by zero");
}
