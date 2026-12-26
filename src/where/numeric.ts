/**
 * Postgres-exact number semantics for the WHERE evaluator.
 *
 * JS has one number type (an IEEE double), but Postgres has three families that behave
 * differently and that a shape's WHERE clause must reproduce exactly:
 * - integers (int2/int4/int8): `/` truncates, `%` is the integer remainder, int8 is exact past 2^53
 * - numeric: arbitrary-precision decimal; `0.1 * 0.1` is exactly `0.01`
 * - float4/float8: IEEE, but `NaN = NaN` is true and NaN sorts above every other value
 *
 * `PgNumeric` is an exact decimal (a BigInt coefficient and a decimal scale) that follows
 * Postgres' result-scale rules, so its text output matches what Postgres prints.
 */

const NUMERIC_MIN_SIG_DIGITS = 16;
const NUMERIC_MAX_DISPLAY_SCALE = 1000;
/**
 * Largest exponent read from exponent notation (`1e1000`). Postgres accepts up to 1e131071,
 * but a constant like `1e100000` takes five characters to write and 42 KB and milliseconds to
 * build, on every row it is compared with. Postgres prints numeric values as plain digits, so
 * this only limits constants written in a where clause, and those are rejected when the shape
 * is created (see `numericExponentOutOfRange`). Digits written out in full are not limited,
 * and neither is the text of a column cast to numeric (`PgNumeric.parse(text, true)`): that is
 * row data, which Postgres reads up to the limits of its numeric format.
 */
export const NUMERIC_MAX_INPUT_EXPONENT = 1000;
/**
 * Limit on the exponents of all constants of one where clause added together. Without it a
 * chain like `n * 1e1000 * 1e1000 * ...` builds a number of 100,000 digits for every row
 * before it reaches the point where Postgres raises an overflow error.
 */
export const NUMERIC_MAX_TOTAL_INPUT_EXPONENT = 4000;
/** Postgres raises "value overflows numeric format" from 10^131072 on. */
const NUMERIC_MAX_INTEGER_DIGITS = 131072;
/**
 * ...and for an input with more than 16383 digits after the decimal point. A product keeps
 * the digits of both factors and is rounded to this many (division has its own, smaller
 * limit: NUMERIC_MAX_DISPLAY_SCALE).
 */
const NUMERIC_MAX_SCALE = 16383;
const LOG2_10 = Math.log2(10);
const SMALL_COEF = 1n << 4096n;
const DEC_DIGITS = 4; // Postgres stores numeric in base-10000 digits

const NAN = 1;
const POS_INF = 2;
const NEG_INF = 3;

const f64 = new DataView(new ArrayBuffer(8));

/**
 * printf's `%.*g` rounds an exact tie (123456.5 to 6 digits) to even, as Postgres's
 * float-to-numeric conversion does; toPrecision rounds it up. Returns the rounded-down
 * decimal (`123456e0`) when `v` is an exact tie whose kept digits end in an even digit, else
 * null (toPrecision is then correct).
 */
function tieToEven(v: number, digits: number): string | null {
  if (v === 0 || !Number.isFinite(v)) return null;
  // Cheap filter: a tie shows a 5 as the next digit.
  const next = v.toPrecision(digits + 1).split("e")[0]!;
  if (next[next.length - 1] !== "5") return null;
  f64.setFloat64(0, Math.abs(v));
  const hi = f64.getUint32(0);
  const lo = f64.getUint32(4);
  const biased = hi >>> 20;
  let mant = (BigInt(hi & 0xfffff) << 32n) | BigInt(lo);
  let exp2: number;
  if (biased === 0) exp2 = -1074;
  else {
    mant |= 1n << 52n;
    exp2 = biased - 1075;
  }
  // |v| = mant * 2^exp2 = D * 10^-k exactly
  let D: string;
  let k: number;
  if (exp2 >= 0) {
    D = (mant << BigInt(exp2)).toString();
    k = 0;
  } else {
    D = (mant * 5n ** BigInt(-exp2)).toString();
    k = -exp2;
  }
  if (D.length <= digits) return null;
  const head = D.slice(0, digits);
  const rest = D.slice(digits);
  if (!/^50*$/.test(rest)) return null;
  if (Number(head[head.length - 1]) % 2 !== 0) return null;
  return `${v < 0 ? "-" : ""}${head}e${D.length - digits - k}`;
}

const pow10Cache: bigint[] = [];
function pow10(n: number): bigint {
  if (n < 64) {
    let v = pow10Cache[n];
    if (v === undefined) {
      v = 10n ** BigInt(n);
      pow10Cache[n] = v;
    }
    return v;
  }
  return 10n ** BigInt(n);
}

function absBig(v: bigint): bigint {
  return v < 0n ? -v : v;
}

/** Rounds `n / d` half away from zero (Postgres numeric rounding). `d` must be > 0. */
function divRoundHalfAway(n: bigint, d: bigint): bigint {
  const q = n / d;
  const r = n % d;
  if (absBig(r) * 2n >= d) return n < 0n ? q - 1n : q + 1n;
  return q;
}

const NUMERIC_TEXT = /^([+-])?(?:(\d+)(?:\.(\d*))?|\.(\d+))(?:[eE]([+-]?\d+))?$/;

/**
 * The size of the exponent of a number written in exponent notation (1000 for `1e1000` and
 * for `1e-1000`), 0 for anything else.
 */
export function numericExponentMagnitude(text: string): number {
  if (!text.includes("e") && !text.includes("E")) return 0;
  const s = text.trim();
  const m = NUMERIC_TEXT.exec(s.includes("_") ? s.replace(/(\d)_(?=\d)/g, "$1") : s);
  if (!m || m[5] === undefined) return 0;
  const exp = Math.abs(Number(m[5]));
  return Number.isFinite(exp) ? exp : Infinity;
}

/**
 * True when `text` is a number in exponent notation whose exponent is beyond what `parse`
 * reads (NUMERIC_MAX_INPUT_EXPONENT). Such a constant must be refused instead of evaluated.
 */
export function numericExponentOutOfRange(text: string): boolean {
  return numericExponentMagnitude(text) > NUMERIC_MAX_INPUT_EXPONENT;
}

/**
 * Whether coef / 10^scale has more digits before the decimal point than a Postgres numeric
 * can hold. The test is on the bit length, so it is exact to within a factor of two, which is
 * enough for its purpose: results stop growing where Postgres would raise an error.
 */
function overflowsNumeric(coef: bigint, scale: number): boolean {
  if (coef < SMALL_COEF && coef > -SMALL_COEF) return false;
  const bits = Math.ceil((NUMERIC_MAX_INTEGER_DIGITS + scale) * LOG2_10);
  return absBig(coef) >> BigInt(bits) !== 0n;
}

const INT64_RANGE = 1n << 64n;

/** About how many decimal digits `v` has: exact enough for a size limit, and never quadratic. */
export function approxBigIntDigits(v: bigint): number {
  if (v < INT64_RANGE && v > -INT64_RANGE) return 20;
  // Hex digits are read off the limbs in linear time; a hex digit is 1.2041 decimal digits.
  return Math.ceil(v.toString(16).length * 1.2042);
}

export class PgNumeric {
  /** 0 = finite, 1 = NaN, 2 = +Infinity, 3 = -Infinity. */
  readonly special: number;
  /** Display scale (digits after the decimal point), as Postgres' `dscale`. */
  readonly scale: number;
  /** Finite value = coef / 10^scale. Built lazily from `digits` for parsed values. */
  private coefValue: bigint | undefined;
  /** Signed decimal digits of the coefficient, when parsed from text and not yet converted. */
  private digits: string | undefined;
  /**
   * The value as a double, and whether comparing those doubles is exact. Any two decimals of
   * at most 15 significant digits (DBL_DIG) map to distinct, order-preserving doubles, which
   * lets the common "numeric column vs constant" comparison skip BigInt math.
   */
  private approx: number | undefined;
  private approxExact = false;

  private constructor(special: number, coef: bigint | undefined, scale: number, digits?: string) {
    this.special = special;
    this.coefValue = coef;
    this.scale = scale;
    this.digits = digits;
  }

  /**
   * About how many decimal digits the value prints, for size limits. A parsed value is not
   * converted for it, and a computed one is measured in time linear in its length. The scale
   * counts too: 1e-1000 has a coefficient of one digit and prints a thousand zeros before it.
   */
  get approxDigits(): number {
    const held = this.digits !== undefined ? this.digits.length : approxBigIntDigits(this.coefValue ?? 0n);
    return Math.max(held, this.scale + 1);
  }

  get coef(): bigint {
    if (this.coefValue === undefined) {
      const d = this.digits!;
      this.coefValue = BigInt(this.scale > 0 && d.includes(".") ? d.replace(".", "") : d);
      this.digits = undefined;
    }
    return this.coefValue;
  }

  static readonly NaN = new PgNumeric(NAN, 0n, 0);
  static readonly Infinity = new PgNumeric(POS_INF, 0n, 0);
  static readonly NegativeInfinity = new PgNumeric(NEG_INF, 0n, 0);

  static of(coef: bigint, scale: number): PgNumeric {
    if (scale > NUMERIC_MAX_SCALE) {
      coef = divRoundHalfAway(coef, pow10(scale - NUMERIC_MAX_SCALE));
      scale = NUMERIC_MAX_SCALE;
    }
    return new PgNumeric(0, coef, scale);
  }

  static fromBigInt(v: bigint): PgNumeric {
    return new PgNumeric(0, v, 0);
  }

  /** Exact conversion of a safe integer (compares without BigInt math). */
  static fromSafeInteger(v: number): PgNumeric {
    const n = new PgNumeric(0, undefined, 0, String(v));
    n.approx = v;
    n.approxExact = Math.abs(v) < 1e15;
    return n;
  }

  /**
   * Parses Postgres numeric input syntax. Returns null where Postgres would raise an error.
   * `rowValue` says the text is a value of the row and not a constant of the where clause
   * (`isRowText` in typing.ts): only constants have the NUMERIC_MAX_INPUT_EXPONENT limit.
   */
  static parse(text: string, rowValue = false): PgNumeric | null {
    const fast = PgNumeric.parseSimple(text);
    if (fast !== null) return fast;
    const s = text.trim();
    const lower = s.toLowerCase();
    if (lower === "nan") return PgNumeric.NaN;
    if (lower === "infinity" || lower === "+infinity" || lower === "inf" || lower === "+inf") {
      return PgNumeric.Infinity;
    }
    if (lower === "-infinity" || lower === "-inf") return PgNumeric.NegativeInfinity;
    const plain = s.includes("_") ? s.replace(/(\d)_(?=\d)/g, "$1") : s;
    const m = NUMERIC_TEXT.exec(plain);
    if (!m) return null;
    const intPart = m[2] ?? "";
    const fracPart = m[3] ?? m[4] ?? "";
    const exp = m[5] ? Number(m[5]) : 0;
    if (!Number.isFinite(exp)) return null;
    if (!rowValue && Math.abs(exp) > NUMERIC_MAX_INPUT_EXPONENT) return null;
    const allDigits = (intPart + fracPart) || "0";
    const scale = fracPart.length - exp;
    // The digits after the decimal point are kept as written; Postgres raises "value
    // overflows numeric format" beyond 16383 of them, also for a zero.
    if (scale > NUMERIC_MAX_SCALE) return null;
    const leading = allDigits.replace(/^0+/, "");
    let result: PgNumeric;
    if (scale < 0) {
      if (leading.length === 0) {
        result = new PgNumeric(0, 0n, 0);
      } else {
        // ...and for more than 131072 digits before it.
        if (leading.length - scale > NUMERIC_MAX_INTEGER_DIGITS) return null;
        const coef = BigInt(allDigits) * pow10(-scale);
        result = new PgNumeric(0, m[1] === "-" ? -coef : coef, 0);
      }
    } else {
      result = new PgNumeric(0, undefined, scale, m[1] === "-" ? `-${allDigits}` : allDigits);
    }
    // Significant digits: strip leading and trailing zeros of the digit string.
    const sig = leading.replace(/0+$/, "").length;
    if (sig <= 15 && Math.abs(exp) < 280 && allDigits.length < 300) {
      result.approx = Number(plain);
      result.approxExact = true;
    }
    return result;
  }

  /**
   * Fast path for the text Postgres itself prints (`-123.4500`, at most 15 digits): one scan,
   * no regex, no BigInt. Returns null for anything else.
   */
  private static parseSimple(text: string): PgNumeric | null {
    const len = text.length;
    if (len === 0 || len > 17) return null;
    let i = text.charCodeAt(0) === 45 /* - */ ? 1 : 0;
    const intStart = i;
    while (i < len) {
      const c = text.charCodeAt(i);
      if (c < 48 || c > 57) break;
      i++;
    }
    const intEnd = i;
    if (intEnd === intStart) return null;
    let fracStart = i;
    if (i < len) {
      if (text.charCodeAt(i) !== 46 /* . */) return null;
      fracStart = ++i;
      while (i < len) {
        const c = text.charCodeAt(i);
        if (c < 48 || c > 57) return null;
        i++;
      }
      if (i === fracStart) return null;
    }
    const digitCount = intEnd - intStart + (len - fracStart);
    if (digitCount > 15) return null;
    // `digits` keeps the "." (removed when the BigInt is first needed) to avoid a copy here.
    const n = new PgNumeric(0, undefined, len - fracStart, text);
    n.approx = +text;
    n.approxExact = true;
    return n;
  }

  /** float8 -> numeric, as Postgres does it: through `%.15g` text. */
  static fromFloat8(v: number): PgNumeric {
    return PgNumeric.fromFloat(v, 15);
  }

  /** float4 -> numeric, through `%.6g` text. */
  static fromFloat4(v: number): PgNumeric {
    return PgNumeric.fromFloat(v, 6);
  }

  private static fromFloat(v: number, digits: number): PgNumeric {
    if (Number.isNaN(v)) return PgNumeric.NaN;
    if (v === Number.POSITIVE_INFINITY) return PgNumeric.Infinity;
    if (v === Number.NEGATIVE_INFINITY) return PgNumeric.NegativeInfinity;
    const even = tieToEven(v, digits);
    if (even !== null) return PgNumeric.parse(even)!;
    // %g drops trailing zeros of the mantissa.
    const [mant, exp] = v.toPrecision(digits).split("e");
    const trimmed = mant!.includes(".") ? mant!.replace(/\.?0+$/, "") : mant!;
    return PgNumeric.parse(exp ? `${trimmed}e${exp}` : trimmed)!;
  }

  get isNaN(): boolean {
    return this.special === NAN;
  }

  get isFinite(): boolean {
    return this.special === 0;
  }

  /** -1, 0 or 1 (NaN reports 0). */
  get sign(): number {
    if (this.special === POS_INF) return 1;
    if (this.special === NEG_INF) return -1;
    if (this.special === NAN) return 0;
    return this.coef > 0n ? 1 : this.coef < 0n ? -1 : 0;
  }

  /** Postgres numeric text output. */
  toString(): string {
    if (this.special === NAN) return "NaN";
    if (this.special === POS_INF) return "Infinity";
    if (this.special === NEG_INF) return "-Infinity";
    const neg = this.coef < 0n;
    let digits = absBig(this.coef).toString();
    if (this.scale === 0) return neg ? `-${digits}` : digits;
    if (digits.length <= this.scale) digits = digits.padStart(this.scale + 1, "0");
    const point = digits.length - this.scale;
    const out = `${digits.slice(0, point)}.${digits.slice(point)}`;
    return neg ? `-${out}` : out;
  }

  /** numeric -> float8 (correctly rounded, like Postgres' strtod of the text form). */
  toNumber(): number {
    if (this.special === NAN) return Number.NaN;
    if (this.special === POS_INF) return Number.POSITIVE_INFINITY;
    if (this.special === NEG_INF) return Number.NEGATIVE_INFINITY;
    this.approx ??= Number(this.toString());
    return this.approx;
  }

  /** The value as a double if comparing it that way is exact (≤ 15 significant digits). */
  exactDouble(): number | undefined {
    return this.approxExact ? this.approx : undefined;
  }

  /** numeric -> integer, rounding half away from zero. Null for NaN/Infinity (an error in Postgres). */
  toBigInt(): bigint | null {
    if (this.special !== 0) return null;
    if (this.scale === 0) return this.coef;
    return divRoundHalfAway(this.coef, pow10(this.scale));
  }

  /** Postgres' total order: -Infinity < finite < Infinity < NaN, and NaN = NaN. */
  compare(other: PgNumeric): number {
    const ra = rank(this);
    const rb = rank(other);
    if (ra !== rb) return ra < rb ? -1 : 1;
    if (ra !== 1) return 0;
    if (this.approxExact && other.approxExact) {
      const x = this.approx!;
      const y = other.approx!;
      return x < y ? -1 : x > y ? 1 : 0;
    }
    const s = Math.max(this.scale, other.scale);
    const a = this.coef * pow10(s - this.scale);
    const b = other.coef * pow10(s - other.scale);
    return a < b ? -1 : a > b ? 1 : 0;
  }

  neg(): PgNumeric {
    if (this.special === POS_INF) return PgNumeric.NegativeInfinity;
    if (this.special === NEG_INF) return PgNumeric.Infinity;
    if (this.special === NAN) return this;
    return new PgNumeric(0, -this.coef, this.scale);
  }

  abs(): PgNumeric {
    return this.sign < 0 ? this.neg() : this;
  }

  add(other: PgNumeric): PgNumeric {
    if (this.special !== 0 || other.special !== 0) {
      if (this.special === NAN || other.special === NAN) return PgNumeric.NaN;
      if (this.special !== 0 && other.special !== 0) {
        return this.special === other.special ? this : PgNumeric.NaN;
      }
      return this.special !== 0 ? this : other;
    }
    const s = Math.max(this.scale, other.scale);
    return new PgNumeric(
      0,
      this.coef * pow10(s - this.scale) + other.coef * pow10(s - other.scale),
      s
    );
  }

  sub(other: PgNumeric): PgNumeric {
    return this.add(other.neg());
  }

  /** Null when the product overflows the numeric format (an error in Postgres). */
  mul(other: PgNumeric): PgNumeric | null {
    if (this.special !== 0 || other.special !== 0) {
      if (this.special === NAN || other.special === NAN) return PgNumeric.NaN;
      const sign = this.sign * other.sign;
      if (sign === 0) return PgNumeric.NaN; // Infinity * 0
      return sign > 0 ? PgNumeric.Infinity : PgNumeric.NegativeInfinity;
    }
    const product = PgNumeric.of(this.coef * other.coef, this.scale + other.scale);
    return overflowsNumeric(product.coef, product.scale) ? null : product;
  }

  /**
   * Division with Postgres' result scale. Null for division by zero or a quotient that
   * overflows the numeric format (errors in Postgres).
   */
  div(other: PgNumeric): PgNumeric | null {
    if (this.special === NAN || other.special === NAN) return PgNumeric.NaN;
    if (other.special === 0 && other.coef === 0n) return null;
    if (this.special !== 0) {
      if (other.special !== 0) return PgNumeric.NaN;
      return this.sign * other.sign > 0 ? PgNumeric.Infinity : PgNumeric.NegativeInfinity;
    }
    if (other.special !== 0) return new PgNumeric(0, 0n, 0);
    const rscale = selectDivScale(this, other);
    // this/other = (ca / 10^sa) / (cb / 10^sb); result coef = round(ca * 10^(sb + rscale) / (cb * 10^sa))
    let n = this.coef * pow10(other.scale + rscale);
    let d = other.coef * pow10(this.scale);
    if (d < 0n) {
      n = -n;
      d = -d;
    }
    const quotient = divRoundHalfAway(n, d);
    return overflowsNumeric(quotient, rscale) ? null : new PgNumeric(0, quotient, rscale);
  }

  /**
   * Rounds to `scale` digits after the decimal point, half away from zero (Postgres'
   * `round(numeric, int)` and the rounding of a cast to `numeric(p, s)`). A negative scale
   * rounds to the left of the point; the result then has scale 0. A larger scale pads zeros.
   */
  round(scale: number): PgNumeric {
    if (this.special !== 0) return this;
    return this.rescale(scale, divRoundHalfAway);
  }

  /** Like `round` but drops the extra digits (Postgres' `trunc(numeric, int)`). */
  trunc(scale: number): PgNumeric {
    if (this.special !== 0) return this;
    return this.rescale(scale, (n, d) => n / d);
  }

  /** The nearest integer at or below the value (scale 0). */
  floor(): PgNumeric {
    if (this.special !== 0) return this;
    return this.rescale(0, (n, d) => {
      const q = n / d;
      return n % d < 0n ? q - 1n : q;
    });
  }

  /** The nearest integer at or above the value (scale 0). */
  ceil(): PgNumeric {
    if (this.special !== 0) return this;
    return this.rescale(0, (n, d) => {
      const q = n / d;
      return n % d > 0n ? q + 1n : q;
    });
  }

  private rescale(scale: number, divide: (n: bigint, d: bigint) => bigint): PgNumeric {
    const target = Math.min(scale, NUMERIC_MAX_SCALE);
    if (target >= this.scale) {
      if (target === this.scale) return this;
      return new PgNumeric(0, this.coef * pow10(target - this.scale), target);
    }
    // More digits to drop than the value has: the result is zero (or one unit, when rounding).
    const drop = this.scale - target;
    const quotient = divide(this.coef, pow10(drop));
    if (target >= 0) return new PgNumeric(0, quotient, target);
    return new PgNumeric(0, quotient * pow10(-target), 0);
  }

  /** Remainder of truncating division (`%`). Null for modulo by zero. */
  mod(other: PgNumeric): PgNumeric | null {
    if (this.special === NAN || other.special === NAN) return PgNumeric.NaN;
    if (other.special === 0 && other.coef === 0n) return null;
    if (this.special !== 0) return PgNumeric.NaN;
    if (other.special !== 0) return this;
    const s = Math.max(this.scale, other.scale);
    const a = this.coef * pow10(s - this.scale);
    const b = other.coef * pow10(s - other.scale);
    return new PgNumeric(0, a % b, s);
  }
}

function rank(v: PgNumeric): number {
  switch (v.special) {
    case NEG_INF:
      return 0;
    case 0:
      return 1;
    case POS_INF:
      return 2;
    default:
      return 3; // NaN
  }
}

/** Weight and first digit of `v` in Postgres' base-10000 representation (0, 0 for zero). */
function baseNbaseHead(v: PgNumeric): { weight: number; first: bigint } {
  if (v.coef === 0n) return { weight: 0, first: 0n };
  const abs = absBig(v.coef);
  const leadingExp10 = abs.toString().length - 1 - v.scale;
  const weight = Math.floor(leadingExp10 / DEC_DIGITS);
  const shift = v.scale + weight * DEC_DIGITS;
  const first = shift >= 0 ? abs / pow10(shift) : abs * pow10(-shift);
  return { weight, first };
}

const LOG10_2 = Math.log10(2);
const FLOAT_RANGE = 1n << 1000n;
const BIG_COEF = 1n << 256n;

/** log10 of a positive bigint to within 1e-9, in time linear in its size. */
function approxLog10(abs: bigint): number {
  if (abs < FLOAT_RANGE) return Math.log10(Number(abs));
  const hex = abs.toString(16);
  // The first 13 hex digits fit a double exactly; the rest only contribute their count.
  return Math.log10(parseInt(hex.slice(0, 13), 16)) + (hex.length - 13) * 4 * LOG10_2;
}

/** Port of Postgres' `select_div_scale` (src/backend/utils/adt/numeric.c). */
function selectDivScale(a: PgNumeric, b: PgNumeric): number {
  const minScale = Math.max(a.scale, b.scale, 0);
  const absA = absBig(a.coef);
  const absB = absBig(b.coef);
  if ((absA >= BIG_COEF || absB >= BIG_COEF) && absA !== 0n && absB !== 0n) {
    // Finding the exact leading digits of a number of thousands of digits costs more than the
    // division itself, and a chain of divisions would pay it at every step. The scale only
    // depends on them while the quotient is of moderate size. With D = log10(|a / b|), the
    // quotient's weight is within (D/4 - 2, D/4 + 1), so 16 - 4 * weight is within
    // (12 - D, 24 - D); the comparisons leave 1 to spare for the error of the estimate.
    if (absB < FLOAT_RANGE) {
      // A huge number over an ordinary one, as in a chain of divisions: one shift settles it.
      // |a| >= 2^bits means log10(|a / b|) >= 25 - minScale + log10(2).
      const bits = Math.ceil((Math.log10(Number(absB)) + 25 - minScale + a.scale - b.scale) * LOG2_10 + 1);
      if (bits <= 0 || absA >> BigInt(bits) !== 0n) return Math.min(minScale, NUMERIC_MAX_DISPLAY_SCALE);
    }
    const d = approxLog10(absA) - a.scale - (approxLog10(absB) - b.scale);
    if (25 - d <= minScale) return Math.min(minScale, NUMERIC_MAX_DISPLAY_SCALE);
    if (11 - d >= NUMERIC_MAX_DISPLAY_SCALE) return NUMERIC_MAX_DISPLAY_SCALE;
  }
  const h1 = baseNbaseHead(a);
  const h2 = baseNbaseHead(b);
  let qweight = h1.weight - h2.weight;
  if (h1.first <= h2.first) qweight--;
  const rscale = Math.max(NUMERIC_MIN_SIG_DIGITS - qweight * DEC_DIGITS, minScale);
  return Math.min(rscale, NUMERIC_MAX_DISPLAY_SCALE);
}

// ---------------------------------------------------------------------------------------------
// Integers

const INT_TEXT = /^([+-])?(0[xX][0-9a-fA-F]+(?:_[0-9a-fA-F]+)*|0[oO][0-7]+(?:_[0-7]+)*|0[bB][01]+(?:_[01]+)*|\d+(?:_\d+)*)$/;

/** Parses Postgres integer input syntax (including PG16 `0x`/`0o`/`0b` and `_` separators). */
export function parsePgInteger(text: string): bigint | null {
  const m = INT_TEXT.exec(text.trim());
  if (!m) return null;
  const v = BigInt(m[2]!.replaceAll("_", ""));
  return m[1] === "-" ? -v : v;
}

/** Returns a safe-integer number when possible, else the bigint (keeps the common path cheap). */
export function normalizeInt(v: bigint): number | bigint {
  return v >= -9007199254740991n && v <= 9007199254740991n ? Number(v) : v;
}

// ---------------------------------------------------------------------------------------------
// Floats

const FLOAT_TEXT = /^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$/;

/** Parses Postgres float input syntax. Returns null where Postgres would raise an error. */
export function parsePgFloat(text: string): number | null {
  const s = text.trim();
  const lower = s.toLowerCase();
  if (lower === "nan") return Number.NaN;
  if (lower === "infinity" || lower === "+infinity" || lower === "inf" || lower === "+inf") {
    return Number.POSITIVE_INFINITY;
  }
  if (lower === "-infinity" || lower === "-inf") return Number.NEGATIVE_INFINITY;
  if (!FLOAT_TEXT.test(s)) return null;
  const n = Number(s);
  return Number.isFinite(n) ? n : null; // overflow is an error in Postgres
}

const FLOAT_PARTS = /^[+-]?(\d*)\.?(\d*)(?:[eE]([+-]?\d+))?$/;

/** The magnitude of a number in float input syntax as coef * 10^exp10, or null. */
export function floatTextParts(text: string): { coef: bigint; exp10: number } | null {
  const m = FLOAT_PARTS.exec(text.trim());
  if (!m || (m[1] === "" && m[2] === "")) return null;
  return { coef: BigInt(m[1]! + m[2]!), exp10: Number(m[3] ?? 0) - m[2]!.length };
}

const f32 = new Float32Array(1);
const u32 = new Uint32Array(f32.buffer);
const FLOAT4_MAX = 3.4028234663852886e38;
const FLOAT4_MIN = 1.401298464324817e-45;
const FLOAT4_OVERFLOW = 2 ** 128;

/** Sign of coef * 10^exp10 - d, for coef >= 0 and a finite d > 0. */
function compareDecimalToDouble(coef: bigint, exp10: number, d: number): number {
  f64.setFloat64(0, d);
  const hi = f64.getUint32(0);
  const biased = hi >>> 20;
  let mant = (BigInt(hi & 0xfffff) << 32n) | BigInt(f64.getUint32(4));
  let exp2 = -1074;
  if (biased !== 0) {
    mant |= 1n << 52n;
    exp2 = biased - 1075;
  }
  // coef * 10^exp10 against mant * 2^exp2, with the negative powers moved across
  const left = (exp10 > 0 ? coef * pow10(exp10) : coef) << BigInt(exp2 < 0 ? -exp2 : 0);
  const right = (exp10 < 0 ? mant * pow10(-exp10) : mant) << BigInt(exp2 > 0 ? exp2 : 0);
  return left < right ? -1 : left > right ? 1 : 0;
}

/**
 * Rounds an exact value to a float4 in one step, as Postgres' float4 input (strtof) does.
 * `d` is the value rounded to a double, `exact` gives its magnitude as coef * 10^exp10.
 *
 * Math.fround(d) alone rounds twice, which goes wrong when the first rounding lands exactly
 * half-way between two float4 values: '7.038531e-26' is just below such a point, its double is
 * the point itself, and fround then takes the even neighbour above instead of the one below.
 * Every other double is on the same side of the half-way point as the exact value.
 */
export function roundToFloat4(d: number, exact: () => { coef: bigint; exp10: number } | null): number {
  const f = Math.fround(d);
  if (f === d || !Number.isFinite(d)) return f;
  // The float4 on the other side of d, with 2^128 standing in for the overflow to infinity.
  const near = Number.isFinite(f) ? f : f > 0 ? FLOAT4_OVERFLOW : -FLOAT4_OVERFLOW;
  let far: number;
  if (!Number.isFinite(f)) far = f > 0 ? FLOAT4_MAX : -FLOAT4_MAX;
  else if (f === 0) far = d > 0 ? FLOAT4_MIN : -FLOAT4_MIN;
  else {
    f32[0] = f;
    u32[0] = u32[0]! + ((d > f) === (f > 0) ? 1 : -1);
    far = f32[0]!;
  }
  if ((near + far) / 2 !== d) return f;
  const parts = exact();
  if (parts === null) return f;
  const side = compareDecimalToDouble(parts.coef, parts.exp10, Math.abs(d));
  if (side === 0) return f; // a real tie: round to even, as fround did
  const nearIsSmaller = Math.abs(near) < Math.abs(far);
  return Math.fround((side < 0) === nearIsSmaller ? near : far);
}

/** Postgres float comparison: NaN equals NaN and sorts above everything; -0 = 0. */
export function compareFloat(a: number, b: number): number {
  if (a < b) return -1;
  if (a > b) return 1;
  if (a === b) return 0;
  const aNaN = Number.isNaN(a);
  const bNaN = Number.isNaN(b);
  if (aNaN && bNaN) return 0;
  return aNaN ? 1 : -1;
}

/** Postgres `rint()` (round half to even), used for float -> integer casts. */
export function roundHalfEven(v: number): number {
  const r = Math.round(v);
  return Math.abs(v % 1) === 0.5 && r % 2 !== 0 ? r - 1 : r;
}

/** A positive double as mant * 2^exp2. */
function decomposeDouble(d: number): { mant: bigint; exp2: number } {
  f64.setFloat64(0, d);
  const hi = f64.getUint32(0);
  const biased = hi >>> 20;
  const mant = (BigInt(hi & 0xfffff) << 32n) | BigInt(f64.getUint32(4));
  return biased === 0 ? { mant, exp2: -1074 } : { mant: mant | (1n << 52n), exp2: biased - 1075 };
}

/**
 * The digits Postgres prints for a positive float (its Ryu-based output): the fewest digits
 * that read back as the same value, and of those the closest to it, an exact tie going to the
 * even digit. A decimal exactly half-way to a neighbouring float is never used, although it
 * would read back by round-half-even: 1e23 prints as 9.999999999999999e+22, and the real
 * 127874944 needs all nine digits. Returns the digits and the exponent of the first one.
 */
function shortestDecimal(v: number, float4: boolean): { digits: string; exp: number } {
  let prev: number;
  let next: number;
  if (float4) {
    f32[0] = v;
    const bits = u32[0]!;
    u32[0] = bits - 1;
    prev = f32[0]!;
    u32[0] = bits + 1;
    next = Number.isFinite(f32[0]!) ? f32[0]! : v + (v - prev);
  } else {
    f64.setFloat64(0, v);
    const bits = f64.getBigUint64(0);
    f64.setBigUint64(0, bits - 1n);
    prev = f64.getFloat64(0);
    f64.setBigUint64(0, bits + 1n);
    next = f64.getFloat64(0);
  }
  const dv = decomposeDouble(v);
  const dp = prev === 0 ? { mant: 0n, exp2: dv.exp2 } : decomposeDouble(prev);
  const base = Math.min(dv.exp2, dp.exp2);
  const xv = dv.mant << BigInt(dv.exp2 - base);
  const xp = dp.mant << BigInt(dp.exp2 - base);
  // The step up is never smaller than the step down, and equals it except at a power of two.
  // (Past the largest double there is no next one: the same step again.)
  const dn = Number.isFinite(next) ? decomposeDouble(next) : null;
  const xn = dn ? dn.mant << BigInt(dn.exp2 - base) : xv + (xv - xp);
  // Bounds of the values that read back as v, in units of 2^(base - 1).
  const low = xp + xv;
  const high = xv + xn;
  const unit2 = base - 1;

  // v in full: N / 10^frac
  const frac = dv.exp2 < 0 ? -dv.exp2 : 0;
  const all = (dv.exp2 < 0 ? dv.mant * 5n ** BigInt(frac) : dv.mant << BigInt(dv.exp2)).toString();
  const inside = (c: bigint, exp10: number): boolean => {
    // low * 2^unit2 < c * 10^exp10 < high * 2^unit2
    const left = (exp10 > 0 ? c * pow10(exp10) : c) << BigInt(unit2 < 0 ? -unit2 : 0);
    const scale = exp10 < 0 ? pow10(-exp10) : 1n;
    const shift = BigInt(unit2 > 0 ? unit2 : 0);
    return left > (low * scale) << shift && left < (high * scale) << shift;
  };
  for (let p = 1; p < all.length; p++) {
    const down = BigInt(all.slice(0, p));
    const rest = all.slice(p);
    const exp10 = rest.length - frac;
    const half = rest.charCodeAt(0) - 53; // against '5'
    const tie = half === 0 && /^50*$/.test(rest);
    const roundUp = half > 0 || (half === 0 && (!tie || down % 2n === 1n));
    for (const c of roundUp ? [down + 1n, down] : [down, down + 1n]) {
      if (c !== 0n && inside(c, exp10)) {
        const text = c.toString().replace(/0+$/, "");
        return { digits: text, exp: c.toString().length - 1 + exp10 };
      }
    }
  }
  const text = all.replace(/0+$/, "");
  return { digits: text, exp: all.length - 1 - frac };
}

/**
 * Postgres float8/float4 text output (shortest round-trip digits; fixed notation for decimal
 * exponents in [-4, 15) for float8 and [-4, 6) for float4, else `1e+15` style).
 */
export function formatPgFloat(v: number, float4 = false): string {
  if (Number.isNaN(v)) return "NaN";
  if (v === Number.POSITIVE_INFINITY) return "Infinity";
  if (v === Number.NEGATIVE_INFINITY) return "-Infinity";
  if (v === 0) return Object.is(v, -0) ? "-0" : "0";
  const neg = v < 0;
  let digits: string;
  let exp: number;
  if (float4 || Math.abs(v) >= 2 ** 52) {
    ({ digits, exp } = shortestDecimal(Math.abs(v), float4));
  } else {
    // Below 2^52 no decimal of 17 digits or fewer sits exactly between two doubles, and then
    // JavaScript's shortest digits are the ones Postgres prints.
    const [mant, expStr] = Math.abs(v).toExponential().split("e");
    digits = mant!.replace(".", "");
    exp = Number(expStr);
  }
  const hi = float4 ? 6 : 15;
  let out: string;
  if (exp >= -4 && exp < hi) {
    if (exp < 0) {
      out = `0.${"0".repeat(-exp - 1)}${digits}`;
    } else if (digits.length <= exp + 1) {
      out = digits + "0".repeat(exp + 1 - digits.length);
    } else {
      out = `${digits.slice(0, exp + 1)}.${digits.slice(exp + 1)}`;
    }
  } else {
    const m = digits.length > 1 ? `${digits[0]}.${digits.slice(1)}` : digits;
    const e = Math.abs(exp).toString().padStart(2, "0");
    out = `${m}e${exp < 0 ? "-" : "+"}${e}`;
  }
  return neg ? `-${out}` : out;
}

// ---------------------------------------------------------------------------------------------
// Text

/**
 * Compares strings by Unicode code point, which is the order Postgres uses under the "C"
 * collation (byte order of UTF-8). JS `<` compares UTF-16 code units, which puts astral
 * characters (emoji) before U+E000..U+FFFF.
 */
export function compareCodePoints(a: string, b: string): number {
  const len = Math.min(a.length, b.length);
  for (let i = 0; i < len; i++) {
    let x = a.charCodeAt(i);
    let y = b.charCodeAt(i);
    if (x === y) continue;
    if (x >= 0xd800 && y >= 0xd800) {
      // Move surrogates (D800-DFFF) above E000-FFFF so code-unit order becomes code-point order.
      x = x >= 0xe000 ? x - 0x800 : x + 0x2000;
      y = y >= 0xe000 ? y - 0x800 : y + 0x2000;
    }
    return x < y ? -1 : 1;
  }
  return a.length === b.length ? 0 : a.length < b.length ? -1 : 1;
}

/** lower()/upper() under a "C" ctype only change ASCII letters. */
export function asciiLower(s: string): string {
  return s.replace(/[A-Z]+/g, (m) => m.toLowerCase());
}

export function asciiUpper(s: string): string {
  return s.replace(/[a-z]+/g, (m) => m.toUpperCase());
}
