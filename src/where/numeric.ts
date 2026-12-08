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
 * is created (see `numericExponentOutOfRange`). Digits written out in full are not limited.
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
    if (scale > NUMERIC_MAX_DISPLAY_SCALE) {
      coef = divRoundHalfAway(coef, pow10(scale - NUMERIC_MAX_DISPLAY_SCALE));
      scale = NUMERIC_MAX_DISPLAY_SCALE;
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

  /** Parses Postgres numeric input syntax. Returns null where Postgres would raise an error. */
  static parse(text: string): PgNumeric | null {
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
    if (!Number.isFinite(exp) || Math.abs(exp) > NUMERIC_MAX_INPUT_EXPONENT) return null;
    const allDigits = (intPart + fracPart) || "0";
    let scale = fracPart.length - exp;
    let result: PgNumeric;
    if (scale < 0 || scale > NUMERIC_MAX_DISPLAY_SCALE) {
      let coef = BigInt(allDigits) * (scale < 0 ? pow10(-scale) : 1n);
      if (scale < 0) scale = 0;
      if (m[1] === "-") coef = -coef;
      result = PgNumeric.of(coef, scale);
    } else {
      result = new PgNumeric(0, undefined, scale, m[1] === "-" ? `-${allDigits}` : allDigits);
    }
    // Significant digits: strip leading and trailing zeros of the digit string.
    const sig = allDigits.replace(/^0+/, "").replace(/0+$/, "").length;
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

/**
 * Postgres float8/float4 text output (shortest round-trip digits; fixed notation for decimal
 * exponents in [-4, 15) for float8 and [-4, 6) for float4, else `1e+15` style).
 */
export function formatPgFloat(v: number, float4 = false): string {
  if (Number.isNaN(v)) return "NaN";
  if (v === Number.POSITIVE_INFINITY) return "Infinity";
  if (v === Number.NEGATIVE_INFINITY) return "-Infinity";
  if (v === 0) return Object.is(v, -0) ? "-0" : "0";
  let sci: string;
  if (float4) {
    sci = "";
    for (let p = 1; p <= 9; p++) {
      sci = v.toExponential(p - 1);
      if (Math.fround(Number(sci)) === v) break;
    }
  } else {
    sci = v.toExponential();
  }
  const [mant, expStr] = sci.split("e");
  const exp = Number(expStr);
  const neg = mant!.startsWith("-");
  const digits = mant!.replace("-", "").replace(".", "");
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
