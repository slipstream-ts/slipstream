/**
 * Comparison, validation and conversion of date/time, interval, uuid and enum values in the
 * text form Postgres prints them.
 *
 * The evaluator sees these values as the text pgoutput and snapshot queries deliver, under the
 * session settings every electric-ts connection applies (`PG_DISPLAY_SETTINGS`: DateStyle ISO,
 * TimeZone UTC, IntervalStyle iso_8601). That text is canonical: one value, one spelling. So
 * equality is text equality for every type here except `interval` (`P1D` = `PT24H`), and
 * ordering needs the value decoded (`10000-01-01` > `9999-12-31`, `0044-03-15 BC`, `infinity`).
 *
 * Constants in a WHERE clause are put in the same canonical form by Postgres itself when the
 * shape is created (see constants.ts), so nothing here has to understand the many input
 * formats Postgres accepts.
 */

const MICROS_PER_SECOND = 1_000_000;
const MICROS_PER_DAY = 86_400 * MICROS_PER_SECOND;

function boundedMemo<V>(limit: number, compute: (key: string) => V): (key: string) => V {
  const cache = new Map<string, V>();
  return (key) => {
    let v = cache.get(key);
    if (v === undefined && !cache.has(key)) {
      v = compute(key);
      if (cache.size >= limit) cache.clear();
      cache.set(key, v);
    }
    return v as V;
  };
}

// ---------------------------------------------------------------------------------------------
// date / timestamp / timestamptz

/** A point on the timeline: whole days since 1970-01-01 and microseconds into that day. */
export interface PgInstant {
  /** Number.POSITIVE_INFINITY / NEGATIVE_INFINITY for `infinity` / `-infinity`. */
  days: number;
  micros: number;
}

/** Days since 1970-01-01 of a proleptic Gregorian date (year 0 = 1 BC), like Postgres's date2j. */
function daysFromCivil(year: number, month: number, day: number): number {
  const y = month <= 2 ? year - 1 : year;
  const era = Math.floor(y / 400);
  const yoe = y - era * 400;
  const doy = Math.floor((153 * (month + (month > 2 ? -3 : 9)) + 2) / 5) + day - 1;
  const doe = yoe * 365 + Math.floor(yoe / 4) - Math.floor(yoe / 100) + doy;
  return era * 146097 + doe - 719468;
}

function daysInMonth(year: number, month: number): number {
  if (month === 2) return year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0) ? 29 : 28;
  return month === 4 || month === 6 || month === 9 || month === 11 ? 30 : 31;
}

const INSTANT_RE =
  /^(\d{4,})-(\d\d)-(\d\d)(?: (\d\d):(\d\d):(\d\d)(?:\.(\d{1,6}))?([+-]\d\d(?::\d\d(?::\d\d)?)?)?)?( BC)?$/;

function fractionMicros(digits: string | undefined): number {
  return digits === undefined ? 0 : Number(digits.padEnd(6, "0"));
}

function offsetSeconds(text: string): number {
  const sign = text[0] === "-" ? -1 : 1;
  const parts = text.slice(1).split(":");
  return sign * (Number(parts[0]) * 3600 + Number(parts[1] ?? 0) * 60 + Number(parts[2] ?? 0));
}

function parseInstantSlow(text: string): PgInstant | null {
  if (text === "infinity") return { days: Number.POSITIVE_INFINITY, micros: 0 };
  if (text === "-infinity") return { days: Number.NEGATIVE_INFINITY, micros: 0 };
  const m = INSTANT_RE.exec(text);
  if (!m) return null;
  const year = m[9] ? 1 - Number(m[1]) : Number(m[1]);
  const month = Number(m[2]);
  const day = Number(m[3]);
  if (month < 1 || month > 12 || day < 1 || day > 31) return null;
  let days = daysFromCivil(year, month, day);
  let micros = 0;
  if (m[4] !== undefined) {
    micros =
      (Number(m[4]) * 3600 + Number(m[5]) * 60 + Number(m[6])) * MICROS_PER_SECOND +
      fractionMicros(m[7]);
    if (m[8] !== undefined) micros -= offsetSeconds(m[8]) * MICROS_PER_SECOND;
    const carry = Math.floor(micros / MICROS_PER_DAY);
    days += carry;
    micros -= carry * MICROS_PER_DAY;
  }
  return { days, micros };
}

/**
 * Decodes the text Postgres prints for a date, timestamp or timestamptz. A date is midnight,
 * and a timestamp is read as UTC: under TimeZone UTC that is how Postgres converts between the
 * three types, so values of different types compare directly.
 */
export const parsePgInstant: (text: string) => PgInstant | null = boundedMemo(4096, parseInstantSlow);

function compareInstants(a: PgInstant, b: PgInstant): number {
  if (a.days !== b.days) return a.days < b.days ? -1 : 1;
  return a.micros < b.micros ? -1 : a.micros > b.micros ? 1 : 0;
}

/** Orders two date/timestamp/timestamptz texts; undefined when either isn't in output form. */
export function comparePgInstants(a: string, b: string): number | undefined {
  if (a === b) return 0;
  const x = parsePgInstant(a);
  const y = parsePgInstant(b);
  return x === null || y === null ? undefined : compareInstants(x, y);
}

// ---------------------------------------------------------------------------------------------
// time / timetz

const TIME_RE = /^(\d\d):(\d\d):(\d\d)(?:\.(\d{1,6}))?([+-]\d\d(?::\d\d(?::\d\d)?)?)?$/;

interface PgTimeOfDay {
  micros: number;
  /** Seconds east of UTC; null for `time` (no zone). */
  offset: number | null;
}

const parsePgTime: (text: string) => PgTimeOfDay | null = boundedMemo(4096, (text) => {
  const m = TIME_RE.exec(text);
  if (!m) return null;
  const micros =
    (Number(m[1]) * 3600 + Number(m[2]) * 60 + Number(m[3])) * MICROS_PER_SECOND +
    fractionMicros(m[4]);
  return { micros, offset: m[5] === undefined ? null : offsetSeconds(m[5]) };
});

/**
 * Orders two time / timetz texts. With `withZone` (the timetz operators) a `time` operand
 * counts as UTC, values order by their UTC instant, and two values at the same instant order
 * by zone, so `10:00+00` and `11:00+01` are not equal. That is Postgres's timetz_cmp.
 */
export function comparePgTimes(a: string, b: string, withZone: boolean): number | undefined {
  if (a === b) return 0;
  const x = parsePgTime(a);
  const y = parsePgTime(b);
  if (x === null || y === null) return undefined;
  if (!withZone) return x.micros < y.micros ? -1 : x.micros > y.micros ? 1 : 0;
  const xo = x.offset ?? 0;
  const yo = y.offset ?? 0;
  const xu = x.micros - xo * MICROS_PER_SECOND;
  const yu = y.micros - yo * MICROS_PER_SECOND;
  if (xu !== yu) return xu < yu ? -1 : 1;
  // Same instant: Postgres compares its stored zone (seconds west of UTC).
  return xo === yo ? 0 : xo < yo ? 1 : -1;
}

// ---------------------------------------------------------------------------------------------
// interval

const INTERVAL_PART_RE = /(-?\d+(?:\.\d+)?)([YMDHS])/y;

/**
 * The value Postgres orders intervals by (interval_cmp_value): everything in microseconds,
 * with a month counted as 30 days and a day as 24 hours. So `P1M` = `P30D` and `P1D` = `PT24H`.
 * Returns a number for PG 17's `infinity` / `-infinity`, null when not in iso_8601 output form.
 */
function intervalKeySlow(text: string): bigint | number | null {
  if (text === "infinity") return Number.POSITIVE_INFINITY;
  if (text === "-infinity") return Number.NEGATIVE_INFINITY;
  if (text.length < 3 || text[0] !== "P") return null;
  let months = 0n;
  let days = 0n;
  let micros = 0n;
  let inTime = false;
  let pos = 1;
  let parts = 0;
  while (pos < text.length) {
    if (text[pos] === "T" && !inTime) {
      inTime = true;
      pos++;
      continue;
    }
    INTERVAL_PART_RE.lastIndex = pos;
    const m = INTERVAL_PART_RE.exec(text);
    if (!m) return null;
    pos = INTERVAL_PART_RE.lastIndex;
    parts++;
    const unit = m[2]!;
    if (unit === "S" && inTime) {
      const negative = m[1]!.startsWith("-");
      const [whole, frac = ""] = (negative ? m[1]!.slice(1) : m[1]!).split(".");
      if (frac.length > 6) return null;
      const value = BigInt(whole!) * 1_000_000n + BigInt(frac.padEnd(6, "0") || "0");
      micros += negative ? -value : value;
      continue;
    }
    if (m[1]!.includes(".")) return null;
    const n = BigInt(m[1]!);
    if (!inTime && unit === "Y") months += n * 12n;
    else if (!inTime && unit === "M") months += n;
    else if (!inTime && unit === "D") days += n;
    else if (inTime && unit === "H") micros += n * 3_600_000_000n;
    else if (inTime && unit === "M") micros += n * 60_000_000n;
    else return null;
  }
  if (parts === 0) return null;
  return micros + (days + months * 30n) * 86_400_000_000n;
}

const intervalKey: (text: string) => bigint | number | null = boundedMemo(4096, intervalKeySlow);

export function comparePgIntervals(a: string, b: string): number | undefined {
  if (a === b) return 0;
  const x = intervalKey(a);
  const y = intervalKey(b);
  if (x === null || y === null) return undefined;
  if (typeof x === "number" || typeof y === "number") {
    const nx = typeof x === "number" ? x : 0;
    const ny = typeof y === "number" ? y : 0;
    return nx < ny ? -1 : nx > ny ? 1 : 0;
  }
  return x < y ? -1 : x > y ? 1 : 0;
}

// ---------------------------------------------------------------------------------------------
// uuid

function isHexDigit(code: number): boolean {
  return (
    (code >= 48 && code <= 57) || (code >= 97 && code <= 102) || (code >= 65 && code <= 70)
  );
}

/**
 * Postgres's uuid_in: 32 hex digits in any case, optionally in braces, with an optional hyphen
 * after any group of four digits. Returns the form Postgres prints, or null when Postgres
 * would reject the input.
 */
export function canonicalizeUuid(input: string): string | null {
  let s = input;
  if (s.startsWith("{")) {
    if (!s.endsWith("}")) return null;
    s = s.slice(1, -1);
  }
  let hex = "";
  let pos = 0;
  for (let byte = 0; byte < 16; byte++) {
    if (pos + 1 >= s.length || !isHexDigit(s.charCodeAt(pos)) || !isHexDigit(s.charCodeAt(pos + 1))) {
      return null;
    }
    hex += s.slice(pos, pos + 2);
    pos += 2;
    if (s[pos] === "-" && byte % 2 === 1 && byte < 15) pos++;
  }
  if (pos !== s.length) return null;
  hex = hex.toLowerCase();
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

// ---------------------------------------------------------------------------------------------
// Recognizing output form without Postgres

const DATE_PART = "(\\d{4}|[1-9]\\d{4,})-(\\d\\d)-(\\d\\d)";
const TIME_PART = "([01]\\d|2[0-3]):([0-5]\\d):([0-5]\\d)(\\.\\d{0,5}[1-9])?";
const CANONICAL_DATE_RE = new RegExp(`^${DATE_PART}( BC)?$`);
const CANONICAL_TIMESTAMP_RE = new RegExp(`^${DATE_PART} ${TIME_PART}( BC)?$`);
const CANONICAL_TIMESTAMPTZ_RE = new RegExp(`^${DATE_PART} ${TIME_PART}\\+00( BC)?$`);
const CANONICAL_TIME_RE = new RegExp(`^(?:${TIME_PART}|24:00:00)$`);

function validCalendarDate(m: RegExpExecArray): boolean {
  const bc = m[m.length - 1] !== undefined;
  const yearDigits = Number(m[1]);
  if (yearDigits === 0) return false;
  const year = bc ? 1 - yearDigits : yearDigits;
  const month = Number(m[2]);
  const day = Number(m[3]);
  // Stay well inside the range every one of the three types accepts.
  if (yearDigits > 200_000 || (bc && yearDigits > 4000)) return false;
  return month >= 1 && month <= 12 && day >= 1 && day <= daysInMonth(year, month);
}

/**
 * True when `text` is exactly what Postgres prints for some value of `type`, so it needs no
 * conversion. Deliberately narrow: anything it doesn't recognize has to go through Postgres.
 * Only used when Postgres can't be asked (a shape restored from disk that was created before
 * constants were canonicalized, or a test double).
 */
export function isCanonicalPgText(type: string, text: string): boolean {
  switch (type) {
    case "date": {
      if (text === "infinity" || text === "-infinity") return true;
      const m = CANONICAL_DATE_RE.exec(text);
      return m !== null && validCalendarDate(m);
    }
    case "timestamp": {
      if (text === "infinity" || text === "-infinity") return true;
      const m = CANONICAL_TIMESTAMP_RE.exec(text);
      return m !== null && validCalendarDate(m);
    }
    case "timestamptz": {
      if (text === "infinity" || text === "-infinity") return true;
      const m = CANONICAL_TIMESTAMPTZ_RE.exec(text);
      return m !== null && validCalendarDate(m);
    }
    case "time":
      return CANONICAL_TIME_RE.test(text);
    case "uuid":
      return canonicalizeUuid(text) === text;
    default:
      return false;
  }
}

// ---------------------------------------------------------------------------------------------
// Casts between date / timestamp / timestamptz (session TimeZone is UTC)

function splitEra(text: string): [string, string] {
  return text.endsWith(" BC") ? [text.slice(0, -3), " BC"] : [text, ""];
}

/**
 * Converts the output text of a date/timestamp/timestamptz value to another of those types,
 * or to `time`, as the corresponding Postgres cast does under TimeZone UTC. Returns null where
 * Postgres does (the time of an infinite timestamp), and undefined for a conversion this
 * doesn't cover.
 */
export function castPgInstantText(
  text: string,
  from: string,
  to: string
): string | null | undefined {
  if (from === to) return text;
  const infinite = text === "infinity" || text === "-infinity";
  const [body, era] = splitEra(text);
  if (from === "date") {
    if (to === "timestamp") return infinite ? text : `${body} 00:00:00${era}`;
    if (to === "timestamptz") return infinite ? text : `${body} 00:00:00+00${era}`;
    return undefined;
  }
  if (from !== "timestamp" && from !== "timestamptz") return undefined;
  if (to === "timestamp" || to === "timestamptz") {
    if (infinite) return text;
    const bare = body.endsWith("+00") ? body.slice(0, -3) : body;
    if (from === "timestamptz" && bare === body) return undefined; // not printed in UTC
    return to === "timestamptz" ? `${bare}+00${era}` : `${bare}${era}`;
  }
  const space = body.indexOf(" ");
  if (to === "date") {
    if (infinite) return text;
    return space < 0 ? undefined : `${body.slice(0, space)}${era}`;
  }
  if (to === "time") {
    if (infinite) return null;
    if (space < 0) return undefined;
    const time = body.slice(space + 1);
    if (from === "timestamptz" && !time.endsWith("+00")) return undefined;
    return time.endsWith("+00") ? time.slice(0, -3) : time;
  }
  return undefined;
}
