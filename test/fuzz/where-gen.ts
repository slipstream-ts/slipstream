/**
 * Random, type-directed WHERE-clause generator used by the differential and property fuzzers.
 *
 * It renders two strings per expression:
 * - `electric`: what a client would send (`$n` placeholders, params passed separately)
 * - `pg`: the same expression with each `$n` replaced by the param as an untyped quoted literal,
 *   which Postgres resolves from context exactly like a client-supplied shape param.
 *
 * Feature flags let a suite opt out of operator families with known divergences so that the
 * remaining surface stays green while the divergence is tracked separately.
 */

import type { PgCollationInfo, RelationInfo, RowData } from "../../src/types.ts";
import type { Rng } from "./prng.ts";

export interface GenFeatures {
  /** `/` and `%` on integers (Postgres truncates, JS divides). */
  integerDivision: boolean;
  /** Float columns, including special values (NaN, Infinity, -0). */
  floatSpecials: boolean;
  /** int8 / numeric values beyond 2^53 (exercises precision of arithmetic and comparisons). */
  hugeIntegers: boolean;
  /** numeric columns. */
  numeric: boolean;
  /** Arithmetic on numeric columns (Postgres is exact-decimal, JS uses doubles). */
  numericArithmetic: boolean;
  /** Non-ASCII and non-space whitespace in text values (emoji, accents, tabs). */
  unicodeText: boolean;
  /** LIKE / ILIKE patterns. */
  like: boolean;
  /** Scalar functions: lower/upper/length/abs/trim/concat. */
  functions: boolean;
  /** `x = ANY(ARRAY[...])`. */
  quantified: boolean;
  /** text[] column with @>, <@, && */
  arrays: boolean;
  /** `::int` / `::numeric` / `::float8` / `::text` casts, number-to-text concatenation. */
  casts: boolean;
  /** `/` on numeric and float operands (numeric division scale, float division). */
  numericDivision: boolean;
  /** greatest() / least() / coalesce() / nullif() over numbers. */
  greatestLeast: boolean;
  /**
   * date, time, timetz, timestamp, timestamptz, interval, uuid, enum, bytea and jsonb columns,
   * compared with constants in the many spellings Postgres accepts. The evaluator needs the
   * constants canonicalized first (`resolveWhereConstants`), as shape creation does.
   */
  typedValues: boolean;
}

export const ALL_FEATURES: GenFeatures = {
  integerDivision: true,
  floatSpecials: true,
  hugeIntegers: true,
  numeric: true,
  numericArithmetic: true,
  unicodeText: true,
  like: true,
  functions: true,
  quantified: true,
  arrays: true,
  casts: true,
  numericDivision: true,
  greatestLeast: true,
  typedValues: true,
};

/**
 * Text collation for the fuzz table. JS compares strings by UTF-16 code unit, which matches
 * Postgres only under the "C" collation; set FUZZ_TEXT_COLLATION=en-US-x-icu to see the
 * divergence a database with a linguistic default collation would hit.
 */
const TEXT_COLLATION = process.env.FUZZ_TEXT_COLLATION ?? "C";

export const FUZZ_TABLE_COLUMNS = [
  { name: "id", sql: "int4 PRIMARY KEY", typeOid: 23, typeName: "int4" },
  { name: "i", sql: "int4", typeOid: 23, typeName: "int4" },
  { name: "b", sql: "int8", typeOid: 20, typeName: "int8" },
  { name: "f", sql: "float8", typeOid: 701, typeName: "float8" },
  { name: "r", sql: "float4", typeOid: 700, typeName: "float4" },
  { name: "n", sql: "numeric", typeOid: 1700, typeName: "numeric" },
  { name: "t", sql: `text COLLATE "${TEXT_COLLATION}"`, typeOid: 25, typeName: "text" },
  { name: "u", sql: `text COLLATE "${TEXT_COLLATION}"`, typeOid: 25, typeName: "text" },
  { name: "flag", sql: "bool", typeOid: 16, typeName: "bool" },
  { name: "tags", sql: `text[] COLLATE "${TEXT_COLLATION}"`, typeOid: 1009, typeName: "text", dimensions: 1 },
  { name: "d", sql: "date", typeOid: 1082, typeName: "date" },
  { name: "tm", sql: "time", typeOid: 1083, typeName: "time" },
  { name: "ttz", sql: "timetz", typeOid: 1266, typeName: "timetz" },
  { name: "ts", sql: "timestamp", typeOid: 1114, typeName: "timestamp" },
  { name: "tz", sql: "timestamptz", typeOid: 1184, typeName: "timestamptz" },
  { name: "iv", sql: "interval", typeOid: 1186, typeName: "interval" },
  { name: "uid", sql: "uuid", typeOid: 2950, typeName: "uuid" },
  { name: "m", sql: "fuzz_mood", typeOid: 990001, typeName: "fuzz_mood", isEnum: true },
  { name: "ba", sql: "bytea", typeOid: 17, typeName: "bytea" },
  { name: "j", sql: "jsonb", typeOid: 3802, typeName: "jsonb" },
  { name: "j2", sql: "jsonb", typeOid: 3802, typeName: "jsonb" },
  { name: "js", sql: "jsonb[]", typeOid: 3807, typeName: "jsonb", dimensions: 1 },
  { name: "ds", sql: "date[]", typeOid: 1182, typeName: "date", dimensions: 1 },
  { name: "ms", sql: "fuzz_mood[]", typeOid: 990002, typeName: "fuzz_mood", dimensions: 1, isEnum: true },
  { name: "ivs", sql: "interval[]", typeOid: 1187, typeName: "interval", dimensions: 1 },
] as const;

/** The enum type of columns `m` and `ms`. Declared out of alphabetical order on purpose. */
export const FUZZ_ENUM = { name: "fuzz_mood", labels: ["sad", "ok", "happy"] } as const;

/** Statements that create the fuzz table (and its enum type) in `schema`. */
export function fuzzTableDdl(schema: string, table: string): string[] {
  const enumName = `"${schema}".${FUZZ_ENUM.name}`;
  const columns = FUZZ_TABLE_COLUMNS.map(
    (c) => `"${c.name}" ${"isEnum" in c ? c.sql.replace(FUZZ_ENUM.name, enumName) : c.sql}`
  );
  return [
    `CREATE TYPE ${enumName} AS ENUM (${FUZZ_ENUM.labels.map((l) => `'${l}'`).join(", ")})`,
    `CREATE TABLE "${schema}"."${table}" (${columns.join(", ")})`,
  ];
}

/** What the catalog reports for the fuzz database (C) and the configured column collation. */
const C_COLLATION: PgCollationInfo = { name: "C", byteOrder: true, asciiCase: true, caseRules: "ascii", deterministic: true };
const columnCollation: PgCollationInfo =
  TEXT_COLLATION === "C" || TEXT_COLLATION === "POSIX"
    ? C_COLLATION
    : {
        name: TEXT_COLLATION,
        byteOrder: false,
        asciiCase: false,
        // "en-US-x-icu" and the like are ICU collations; anything else is taken as libc.
        caseRules: /-x-icu$/.test(TEXT_COLLATION) ? "full" : "simple",
        ...(/^(tr|az)[-_]/i.test(TEXT_COLLATION) ? { caseLanguage: TEXT_COLLATION.slice(0, 2).toLowerCase() } : {}),
        deterministic: true,
      };

export function fuzzRelation(schema: string, table: string, oid = 424242): RelationInfo {
  return {
    oid,
    defaultCollation: C_COLLATION,
    schema,
    table,
    replicaIdentity: "f",
    catalogVersion: 3,
    columns: FUZZ_TABLE_COLUMNS.map((c, idx) => ({
      name: c.name,
      typeOid: c.typeOid,
      typeName: c.typeName,
      typeMod: -1,
      isKey: c.name === "id",
      ...(c.name === "id" ? { pkIndex: 0, notNull: true } : {}),
      ...("dimensions" in c ? { dimensions: c.dimensions } : {}),
      ...(c.typeName === "text" ? { collation: columnCollation } : {}),
      ...("isEnum" in c
        ? {
            isBuiltinType: false,
            typeSchema: schema,
            enumLabels: [...FUZZ_ENUM.labels],
            ...("dimensions" in c ? {} : { isEnum: true }),
          }
        : {}),
      ...(idx === 0 ? {} : {}),
    })),
  };
}

const TEXT_ALPHABET = "aAbBzZ09 _%-";
// Accented letters only fold under a Unicode ctype ("C" folds ASCII only); the evaluator reads
// the column collation from the relation. "ｱ" (U+FF71) sorts after emoji by code point but
// before them by UTF-16 code unit.
// "ß", "İ", "ı" and a final "Σ" map case differently under libc (one to one) and ICU (full
// rules), see src/where/case-mapping.ts.
const UNICODE_TEXT_ALPHABET =
  TEXT_COLLATION === "C" || TEXT_COLLATION === "POSIX"
    ? "aAbBzZ09 _%-\t🙂éÉｱßİıΣς"
    : "aAbBzZ09 _%-\t🙂ßİıΣς";
const TAG_WORDS = ["red", "green", "blue", "x", "Y", ""];

// Values of the typed columns, as they are inserted. Postgres prints each in one canonical form
// (`24 hours` and `1 day` stay distinct but compare equal; BC, 5-digit years and infinity sort
// by value, not by text).
const DATE_VALUES = [
  "2026-01-01", "2026-01-02", "2026-03-01", "1999-12-31", "2024-02-29", "0044-03-15 BC",
  "12345-06-07", "infinity", "-infinity",
];
const TIME_VALUES = ["00:00", "10:00", "10:00:00.5", "10:00:00.123456", "12:30", "23:59:59.999999", "24:00"];
const TIMETZ_VALUES = ["10:00+00", "11:00+01", "10:00-05", "00:00+00", "12:30+05:30", "23:59:59.999999+14", "24:00-01"];
const TIMESTAMP_VALUES = [
  "2026-01-01 00:00", "2026-01-01 10:00", "2026-01-01 10:00:00.123456", "2026-01-01 10:00:00.123457",
  "2026-01-02 00:00", "2026-03-01 00:00", "2024-02-29 12:00", "1999-12-31 23:59:59",
  "0044-03-15 12:00 BC", "12345-06-07 01:02:03", "infinity", "-infinity",
];
const TIMESTAMPTZ_VALUES = [
  "2026-01-01 00:00+00", "2026-01-01 05:00-05", "2026-01-01 05:00+00", "2025-12-31 19:00-05",
  "2026-01-01 10:00:00.123456+00", "2026-01-02 00:00+00", "2026-03-01 00:00+00",
  "1999-12-31 23:59:59+00", "0044-03-15 12:00+00 BC", "infinity", "-infinity",
];
const INTERVAL_VALUES = [
  "1 day", "24 hours", "2 days", "1 mon", "30 days", "1 year", "12 mons", "-1 day",
  "1 day -1 hour", "00:00:00", "1.5 hours", "1 mon -30 days", "-1 mon +31 days",
  "0.000001 sec", "1 week", "1 year 2 mons 3 days 04:05:06.789",
];
const UUID_VALUES = [
  "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "00000000-0000-0000-0000-000000000000",
  "ffffffff-ffff-ffff-ffff-ffffffffffff", "12345678-1234-5678-1234-567812345678",
];
const BYTEA_VALUES = ["\\x", "\\x00", "\\x61", "\\x6162", "\\x4142", "\\xff00"];
const JSON_NUMBERS = ["1", "1.0", "2", "1e0", "100", "1e2", "0", "-0", "1.50", "9007199254740993", "9007199254740992"];
const JSON_STRINGS = ["s", "1", "", "k", "é", 'q"\\', "ß"];
const JSON_KEYS = ["k", "a", "b"];

/**
 * A random JSON document over a small alphabet, so two of them are often equal or contain one
 * another. Numbers come in several spellings of the same value (1, 1.0, 1e0) and past 2^53.
 */
function randomJson(rng: Rng, depth: number): string {
  const kind = depth <= 0 ? rng.int(0, 5) : rng.int(0, 9);
  if (kind <= 2) return rng.pick(JSON_NUMBERS);
  if (kind === 3) return JSON.stringify(rng.pick(JSON_STRINGS));
  if (kind === 4) return rng.pick(["null", "true", "false"]);
  if (kind === 5) return rng.pick(["[]", "{}", "1", '"s"']);
  const sep = rng.pick([",", ", "]);
  if (kind <= 7) {
    return `[${Array.from({ length: rng.int(0, 3) }, () => randomJson(rng, depth - 1)).join(sep)}]`;
  }
  const pairs = Array.from(
    { length: rng.int(0, 3) },
    () => `${JSON.stringify(rng.pick(JSON_KEYS))}:${rng.pick(["", " "])}${randomJson(rng, depth - 1)}`
  );
  return `{${pairs.join(sep)}}`;
}

// Constants as a client might write them: every spelling here is one Postgres accepts for at
// least one type of its family (the ones it rejects for the type at hand are skipped).
const INSTANT_LITERALS = [
  ...DATE_VALUES, "2026-1-1", "Jan 1 2026", "20260101", "January 2, 2026", "1/3/2026", "2026.060",
  "epoch", "2026-01-01 10:00", "2026-01-01T10:00:00", "2026-01-01 10:00:00.123456",
  "2026-01-01 10:00:00.1234567", "2026-01-01 05:00-05", "2026-01-01T10:00:00Z",
  "2026-01-01 11:00+01", "2025-12-31 19:00 EST", "2026-01-01 00:00 America/New_York",
  "1999-12-31 23:59:59", "2026-01-01 00:00:00", "2026-03-01 00:00", "2024-02-29 12:00",
  "0044-03-15 12:00 BC", "12345-06-07 01:02:03",
];
const TIME_LITERALS = [
  ...TIME_VALUES, ...TIMETZ_VALUES, "10:00:00", "10:00:00.500", "10:00 AM", "12:30 PM", "100000",
  "allballs", "24:00:00", "10:00:00.1234564", "10:00:00 UTC", "10:00+00:00", "T10:00",
];
const INTERVAL_LITERALS = [
  ...INTERVAL_VALUES, "P1D", "PT24H", "12 months", "23:00:00", "0", "90 minutes", "@ 1 day ago",
  "1-2", "P1Y2M3DT4H5M6.789S", "1 day 00:00:00", "3600", "1 hour", "P0001-02-03T04:05:06",
];
const UUID_LITERALS = [
  ...UUID_VALUES, "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11", "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
  "a0eebc999c0b4ef8bb6d6bb9bd380a11", "a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11",
  "FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFF", "12345678123456781234567812345678",
];
const BYTEA_LITERALS = [...BYTEA_VALUES, "ab", "a", "AB", "", "\\x4142", "\\xFF00", "\\x 61 62", "\\141b"];

interface TypedFamily {
  /** Typed expressions over the row: columns and casts of columns. */
  exprs: readonly string[];
  /** Type names a constant of this family can be cast to. */
  casts: readonly string[];
  literals: readonly string[];
  /** An array column of the family and the scalar column with its element type. */
  array?: { col: string; elem: string };
}

const TYPED_FAMILIES: Record<string, TypedFamily> = {
  instant: {
    exprs: [
      "d", "d", "ts", "ts", "tz", "tz", "(d::timestamp)", "(ts::date)", "(tz::date)",
      "(tz::timestamp)", "(d::timestamptz)", "(ts::timestamptz)",
    ],
    casts: ["date", "timestamp", "timestamptz"],
    literals: INSTANT_LITERALS,
    array: { col: "ds", elem: "d" },
  },
  time: {
    exprs: ["tm", "tm", "ttz", "ttz", "(ts::time)", "(tz::time)", "(tm::timetz)", "(ttz::time)"],
    casts: ["time", "timetz"],
    literals: TIME_LITERALS,
  },
  interval: {
    exprs: ["iv"],
    casts: ["interval"],
    literals: INTERVAL_LITERALS,
    array: { col: "ivs", elem: "iv" },
  },
  uuid: {
    exprs: ["uid", "uid", "(upper(uid::text)::uuid)", "((uid::text)::uuid)"],
    casts: ["uuid"],
    literals: UUID_LITERALS,
  },
  enum: {
    exprs: ["m"],
    casts: [FUZZ_ENUM.name],
    literals: FUZZ_ENUM.labels,
    array: { col: "ms", elem: "m" },
  },
  bytea: { exprs: ["ba"], casts: ["bytea"], literals: BYTEA_LITERALS },
};
/**
 * Number columns for a parameter that is used twice. Not part of TYPED_FAMILIES: numbers need
 * no conversion by Postgres, but a parameter used as two number types is typed once, too.
 */
const NUMBER_REUSE_FAMILY: TypedFamily = {
  exprs: ["i", "i", "b", "f", "r", "r", "n", "(i + 1)", "(n * 2)"],
  casts: ["int", "int8", "numeric", "float8", "real"],
  literals: ["2", "0.1", "1.5", "-2", "10", "3", "0.10", "16777217", "1e0", "2.5"],
};
const TYPED_FAMILY_PICKS = [
  "instant", "instant", "instant", "time", "time", "interval", "interval", "uuid", "enum", "enum", "bytea",
];
/** Text views of the typed columns, in the form Postgres prints them. */
const TYPED_TEXT_EXPRS = [
  "(d::text)", "(tm::text)", "(ttz::text)", "(ts::text)", "(tz::text)", "(iv::text)",
  "(uid::text)", "(m::text)", "(j::text)", "(j2::text)", "(js::text)", "(ba::text)", "(ds::text)", "(ms::text)", "(ivs::text)", "(tags::text)",
];

function sqlQuote(s: string): string {
  return `'${s.replaceAll("'", "''")}'`;
}

function pgArrayLiteral(items: (string | null)[]): string {
  return `{${items
    .map((v) => (v === null ? "NULL" : `"${v.replaceAll("\\", "\\\\").replaceAll('"', '\\"')}"`))
    .join(",")}}`;
}

/**
 * Decimals a hair off the point half-way between two float4 values (1 + 2^-24 and 1 + 3 * 2^-24).
 * Rounded to a double first they land on that point and then go to the wrong real; Postgres
 * rounds them in one step, to 1.0000001 both times.
 */
const FLOAT4_TIES = ["1.0000000596046448", "1.0000001788139343"];

/** Random row in Postgres text output format (what pgoutput / snapshots hand the evaluator). */
export function randomRow(rng: Rng, id: number, features: GenFeatures): Record<string, string | null> {
  const maybe = <T>(fn: () => T, pNull = 0.15): T | null => (rng.bool(pNull) ? null : fn());
  const floatVal = (): string => {
    if (features.floatSpecials && rng.bool(0.1)) return rng.pick(["NaN", "Infinity", "-Infinity", "-0"]);
    return rng.pick([
      String(rng.int(-20, 20)),
      (rng.int(-2000, 2000) / 100).toString(),
      "0.1",
      "1e+15",
      "-3.5",
      "1.0000001", // the real next to 1: see FLOAT4_TIES
    ]);
  };
  return {
    id: String(id),
    i: maybe(() => String(rng.int(-10, 10))),
    b: maybe(() => features.hugeIntegers && rng.bool(0.2) ? rng.pick(["9007199254740993", "-9007199254740993"]) : String(rng.int(-10, 10))),
    f: maybe(floatVal),
    r: maybe(floatVal),
    n: features.numeric ? maybe(() => features.hugeIntegers && rng.bool(0.1) ? "1000000000000000000001" : rng.pick([String(rng.int(-10, 10)), "1.50", "0.10", "-2.25"])) : null,
    t: maybe(() => rng.string(features.unicodeText ? UNICODE_TEXT_ALPHABET : TEXT_ALPHABET, 0, 5)),
    u: maybe(() => rng.string(features.unicodeText ? UNICODE_TEXT_ALPHABET : TEXT_ALPHABET, 0, 3)),
    flag: maybe(() => (rng.bool() ? "t" : "f")),
    tags: features.arrays
      ? maybe(() =>
          pgArrayLiteral(
            Array.from({ length: rng.int(0, 3) }, () => (rng.bool(0.1) ? null : rng.pick(TAG_WORDS)))
          )
        )
      : null,
    ...typedColumns(rng, features),
  };
}

function typedColumns(rng: Rng, features: GenFeatures): Record<string, string | null> {
  const names = ["d", "tm", "ttz", "ts", "tz", "iv", "uid", "m", "ba", "j", "j2", "js", "ds", "ms", "ivs"];
  if (!features.typedValues) return Object.fromEntries(names.map((n) => [n, null]));
  const maybe = (pool: readonly string[]): string | null => (rng.bool(0.15) ? null : rng.pick(pool));
  const array = (pool: readonly string[]): string | null =>
    rng.bool(0.15)
      ? null
      : pgArrayLiteral(Array.from({ length: rng.int(0, 3) }, () => (rng.bool(0.1) ? null : rng.pick(pool))));
  return {
    d: maybe(DATE_VALUES),
    tm: maybe(TIME_VALUES),
    ttz: maybe(TIMETZ_VALUES),
    ts: maybe(TIMESTAMP_VALUES),
    tz: maybe(TIMESTAMPTZ_VALUES),
    iv: maybe(INTERVAL_VALUES),
    uid: maybe(UUID_VALUES),
    m: maybe(FUZZ_ENUM.labels),
    ba: maybe(BYTEA_VALUES),
    j: rng.bool(0.15) ? null : randomJson(rng, 2),
    j2: rng.bool(0.15) ? null : randomJson(rng, 2),
    js: rng.bool(0.15)
      ? null
      : pgArrayLiteral(Array.from({ length: rng.int(0, 2) }, () => (rng.bool(0.1) ? null : randomJson(rng, 1)))),
    ds: array(DATE_VALUES),
    ms: array(FUZZ_ENUM.labels),
    ivs: array(INTERVAL_VALUES),
  };
}

export function rowInsertSql(table: string, row: Record<string, string | null>): string {
  const cols = FUZZ_TABLE_COLUMNS.map((c) => c.name);
  const vals = cols.map((c) => (row[c] === null || row[c] === undefined ? "NULL" : sqlQuote(row[c]!)));
  return `INSERT INTO ${table} (${cols.map((c) => `"${c}"`).join(", ")}) VALUES (${vals.join(", ")})`;
}

export interface GeneratedClause {
  electric: string;
  pg: string;
  params: Record<string, string>;
  /**
   * The clause uses one parameter more than once. Postgres types a parameter once, from its
   * first use, so literals in its place would not ask the same question: `pg` is then the same
   * text as `electric`, to be run with the parameters bound, as the snapshot query is.
   */
  bound?: boolean;
}

type Ty = "int" | "num" | "text" | "bool";

class ClauseBuilder {
  private readonly params: Record<string, string> = {};
  private nextParam = 1;
  private bound = false;
  private readonly rng: Rng;
  private readonly f: GenFeatures;
  constructor(rng: Rng, f: GenFeatures) {
    this.rng = rng;
    this.f = f;
  }

  private param(value: string): { electric: string; pg: string } {
    const idx = this.nextParam++;
    this.params[String(idx)] = value;
    return { electric: `$${idx}`, pg: sqlQuote(value) };
  }

  private same(s: string): { electric: string; pg: string } {
    return { electric: s, pg: s };
  }

  private wrap(
    fn: (...parts: string[]) => string,
    ...parts: { electric: string; pg: string }[]
  ): { electric: string; pg: string } {
    return {
      electric: fn(...parts.map((p) => p.electric)),
      pg: fn(...parts.map((p) => p.pg)),
    };
  }

  expr(ty: Ty, depth: number): { electric: string; pg: string } {
    switch (ty) {
      case "int":
        return this.intExpr(depth);
      case "num":
        return this.numExpr(depth);
      case "text":
        return this.textExpr(depth);
      case "bool":
        return this.boolExpr(depth);
    }
  }

  private intLeaf(): { electric: string; pg: string } {
    const r = this.rng;
    const choice = r.int(0, 5);
    if (choice <= 2) return this.same(r.pick(["id", "i", "b", "i", "b"]));
    if (choice === 3) return this.param(String(r.int(-5, 5)));
    const v = r.int(-5, 12);
    return this.same(v < 0 ? `(${v})` : String(v));
  }

  private intExpr(depth: number): { electric: string; pg: string } {
    const r = this.rng;
    if (depth <= 0 || r.bool(0.55)) return this.intLeaf();
    const ops = ["+", "-", "*"];
    if (this.f.integerDivision) ops.push("/", "%");
    const op = r.pick(ops);
    if (this.f.functions && r.bool(0.15)) {
      return r.bool()
        ? this.wrap((a) => `abs(${a})`, this.intExpr(depth - 1))
        : this.wrap((a) => `length(${a})`, this.textExpr(depth - 1));
    }
    if (r.bool(0.1)) return this.wrap((a) => `(- ${a})`, this.intExpr(depth - 1));
    if (this.f.casts && r.bool(0.1)) {
      // numeric -> int rounds half away from zero, float -> int rounds half to even
      return this.wrap((a) => `((${a})::int8)`, this.numExpr(depth - 1, this.f.numericArithmetic));
    }
    const left = this.intExpr(depth - 1);
    // keep divisors non-zero literals so Postgres never raises division_by_zero
    const right = op === "/" || op === "%" ? this.same(String(r.pick([1, 2, 3, -2, 7]))) : this.intExpr(depth - 1);
    return this.wrap((a, b) => `(${a} ${op} ${b})`, left, right);
  }

  private numExpr(depth: number, allowNumericCol = true): { electric: string; pg: string } {
    const r = this.rng;
    if (depth <= 0 || r.bool(0.5)) {
      const choice = r.int(0, 4);
      if (choice === 0) return this.same(r.pick(["f", "r"]));
      if (choice === 1 && this.f.numeric && allowNumericCol) return this.same("n");
      if (choice === 2) return this.param(r.pick(["1.5", "0.1", "-2", "10", ...FLOAT4_TIES]));
      if (choice === 3) return this.same(r.pick(["1.5", "0.1", "2.25", "100", ...FLOAT4_TIES]));
      return this.intLeaf();
    }
    const allowN = this.f.numericArithmetic;
    // -x of a zero: "-0" as text for a float, "0" for an integer or a numeric
    if (r.bool(0.06)) return this.wrap((a) => `(- ${a})`, this.numExpr(depth - 1, allowN));
    if (this.f.casts && r.bool(0.15)) {
      const target = r.pick(["numeric", "float8", "float4"]);
      return target === "numeric"
        ? this.wrap((a) => `((${a})::numeric)`, r.bool() ? this.intExpr(depth - 1) : this.numExpr(depth - 1, allowN))
        : this.wrap((a) => `((${a})::${target})`, this.numExpr(depth - 1, allowN));
    }
    if (this.f.greatestLeast && r.bool(0.1)) {
      const fn = r.pick(["greatest", "least", "coalesce", "nullif"]);
      return this.wrap((a, b) => `${fn}(${a}, ${b})`, this.numExpr(depth - 1, allowN), this.numExpr(depth - 1, allowN));
    }
    if (this.f.numericDivision && r.bool(0.15)) {
      // non-zero literal divisors so Postgres never raises division_by_zero
      const divisor = this.same(r.pick(["3", "7", "0.5", "2.5", "1.10", "(-3)"]));
      return this.wrap((a, b) => `(${a} / ${b})`, this.numExpr(depth - 1, allowN), divisor);
    }
    const op = r.pick(["+", "-", "*"]);
    return this.wrap((a, b) => `(${a} ${op} ${b})`, this.numExpr(depth - 1, allowN), this.numExpr(depth - 1, allowN));
  }

  private textLeaf(): { electric: string; pg: string } {
    const r = this.rng;
    if (this.f.typedValues && this.f.casts && r.bool(0.08)) return this.same(r.pick(TYPED_TEXT_EXPRS));
    const choice = r.int(0, 4);
    if (choice <= 1) return this.same(r.pick(["t", "u"]));
    if (choice === 2) return this.param(r.string(TEXT_ALPHABET, 0, 3));
    return this.same(sqlQuote(r.string(TEXT_ALPHABET, 0, 3)));
  }

  private textExpr(depth: number): { electric: string; pg: string } {
    const r = this.rng;
    if (depth <= 0 || r.bool(0.6)) return this.textLeaf();
    if (this.f.functions && r.bool(0.5)) {
      const fn = r.pick(["lower", "upper", "trim", "btrim", "btrim"]);
      if (fn === "btrim" && r.bool(0.7)) {
        // The two-argument form strips any of the given characters from both ends.
        const chars = sqlQuote(r.string(TEXT_ALPHABET, 0, 3));
        return this.wrap((a) => `btrim(${a}, ${chars})`, this.textExpr(depth - 1));
      }
      return this.wrap((a) => `${fn}(${a})`, this.textExpr(depth - 1));
    }
    if (this.f.casts && r.bool(0.2)) {
      if (r.bool(0.25)) {
        return r.bool()
          ? this.wrap((a) => `((${a})::text)`, this.intExpr(depth))
          : this.wrap((a, b) => `(${a} || ${b})`, this.textExpr(depth - 1), this.intExpr(depth));
      }
      return r.bool()
        ? this.wrap((a) => `((${a})::text)`, this.numExpr(depth - 1, this.f.numericArithmetic))
        : this.wrap((a, b) => `(${a} || ${b})`, this.textExpr(depth - 1), this.numExpr(0, this.f.numericArithmetic));
    }
    return this.wrap((a, b) => `(${a} || ${b})`, this.textExpr(depth - 1), this.textExpr(depth - 1));
  }

  private boolExpr(depth: number): { electric: string; pg: string } {
    const r = this.rng;
    if (depth <= 0) {
      return r.bool(0.3) ? this.same("flag") : this.comparison(0);
    }
    const kinds = [
      "and",
      "or",
      "not",
      "cmp",
      "cmp",
      "isnull",
      "isbool",
      "distinct",
      "in",
      "between",
      "row",
    ];
    if (this.f.like) kinds.push("like");
    if (this.f.quantified) kinds.push("any");
    if (this.f.arrays) kinds.push("array");
    if (this.f.typedValues) kinds.push("typed", "typed", "typed");
    switch (r.pick(kinds)) {
      case "typed":
        return this.typedPredicate();
      case "and":
        return this.wrap((a, b) => `(${a} AND ${b})`, this.boolExpr(depth - 1), this.boolExpr(depth - 1));
      case "or":
        return this.wrap((a, b) => `(${a} OR ${b})`, this.boolExpr(depth - 1), this.boolExpr(depth - 1));
      case "not":
        return this.wrap((a) => `(NOT ${a})`, this.boolExpr(depth - 1));
      case "cmp":
        return this.comparison(depth - 1);
      case "isnull": {
        const ty = r.pick<Ty>(["int", "num", "text", "bool"]);
        const not = r.bool() ? " NOT" : "";
        return this.wrap((a) => `(${a} IS${not} NULL)`, this.expr(ty, depth - 1));
      }
      case "isbool": {
        const target = r.pick(["TRUE", "FALSE", "UNKNOWN"]);
        const not = r.bool() ? " NOT" : "";
        return this.wrap((a) => `(${a} IS${not} ${target})`, this.boolExpr(depth - 1));
      }
      case "distinct": {
        const ty = r.pick<Ty>(["int", "text"]);
        const not = r.bool() ? " NOT" : "";
        return this.wrap(
          (a, b) => `(${a} IS${not} DISTINCT FROM ${b})`,
          this.expr(ty, depth - 1),
          this.expr(ty, 0)
        );
      }
      case "in": {
        const ty = r.pick<Ty>(["int", "num", "text"]);
        const n = r.int(1, 4);
        const items = Array.from({ length: n }, () => (r.bool(0.1) ? this.same("NULL") : this.expr(ty, 0)));
        const not = r.bool(0.3) ? " NOT" : "";
        return this.wrap(
          (a, ...rest) => `(${a}${not} IN (${rest.join(", ")}))`,
          this.expr(ty, depth - 1),
          ...items
        );
      }
      case "row":
        return this.rowComparison();
      case "between": {
        const ty = r.pick<Ty>(["int", "num", "text"]);
        const not = r.bool(0.3) ? " NOT" : "";
        const mode = r.pick(["", "", " SYMMETRIC", " ASYMMETRIC"]);
        return this.wrap(
          (a, lo, hi) => `(${a}${not} BETWEEN${mode} ${lo} AND ${hi})`,
          this.expr(ty, depth - 1),
          this.expr(ty, 0),
          this.expr(ty, 0)
        );
      }
      case "like": {
        const pat = r.string("aAbz%_", 0, 4);
        const op = r.pick(["LIKE", "ILIKE", "NOT LIKE", "NOT ILIKE"]);
        const patExpr = r.bool(0.3) ? this.param(pat) : this.same(sqlQuote(pat));
        return this.wrap((a, p) => `(${a} ${op} ${p})`, this.textExpr(depth - 1), patExpr);
      }
      case "any": {
        const n = r.int(1, 3);
        const items = Array.from({ length: n }, () => this.same(String(r.int(-5, 5))));
        const op = r.pick(["=", "!=", "<", ">"]);
        const q = r.pick(["ANY", "ALL"]);
        return this.wrap(
          (a, ...rest) => `(${a} ${op} ${q}(ARRAY[${rest.join(", ")}]))`,
          this.intExpr(depth - 1),
          ...items
        );
      }
      case "array": {
        if (r.bool(0.5)) return this.numberArray();
        const op = r.pick(["@>", "<@", "&&"]);
        const n = r.int(0, 2);
        const lit = `ARRAY[${Array.from({ length: n }, () => sqlQuote(r.pick(TAG_WORDS))).join(", ")}]::text[]`;
        return r.bool() ? this.same(`(tags ${op} ${lit})`) : this.same(`(${lit} ${op} tags)`);
      }
    }
    return this.comparison(depth - 1);
  }

  /**
   * An array built from a number column against an untyped array literal or parameter, which
   * Postgres reads in the array's element type: `ARRAY[r] = '{0.1}'` compares two real[].
   */
  private numberArray(): { electric: string; pg: string } {
    const r = this.rng;
    const col = r.pick(this.f.numeric ? ["r", "r", "f", "n", "i", "b"] : ["r", "r", "f", "i", "b"]);
    const pool =
      col === "i" || col === "b"
        ? ["1", "-2", "10", "0", "3"]
        : ["0.1", "1.5", "-2", "10", "1e-1", "0.10", "2.25", "100"];
    const elements = Array.from({ length: r.int(0, 2) }, () =>
      r.bool(0.15) ? r.pick(["NULL", "null"]) : r.pick(pool)
    );
    const literal = `{${elements.join(r.pick([",", ", "]))}}`;
    let array = r.bool(0.8) ? `ARRAY[${col}]` : `ARRAY[${col}, ${col}]`;
    // ARRAY[r]::text[] casts each element as r::text does.
    if (this.f.casts && r.bool(0.15)) array = `${array}::text[]`;
    const op = r.pick(["=", "<>", "<", ">=", "@>", "<@", "&&", "IS DISTINCT FROM", "IS NOT DISTINCT FROM"]);
    const other = r.bool(0.3) ? this.param(literal) : this.same(sqlQuote(literal));
    return r.bool(0.7)
      ? this.wrap((o) => `(${array} ${op} ${o})`, other)
      : this.wrap((o) => `(${o} ${op} ${array})`, other);
  }

  /** A typed expression of the family: a column, a cast of one, or a function over them. */
  private typedExpr(fam: TypedFamily): { electric: string; pg: string } {
    const r = this.rng;
    if (!this.f.greatestLeast || r.bool(0.8)) return this.same(r.pick(fam.exprs));
    const fn = r.pick(["coalesce", "greatest", "least", "nullif"]);
    return this.wrap((a, b) => `${fn}(${a}, ${b})`, this.same(r.pick(fam.exprs)), this.typedOperand(fam, false));
  }

  /** A constant of the family as a client writes it: untyped, so Postgres types it from context. */
  private typedConstant(fam: TypedFamily): { electric: string; pg: string } {
    const lit = this.rng.pick(fam.literals);
    return this.rng.bool(0.3) ? this.param(lit) : this.same(sqlQuote(lit));
  }

  /** What a typed expression is compared with: mostly a constant, sometimes another expression. */
  private typedOperand(fam: TypedFamily, nested = true): { electric: string; pg: string } {
    const r = this.rng;
    const choice = r.int(0, 9);
    if (choice <= 4) return this.typedConstant(fam);
    if (choice <= 6) return nested ? this.typedExpr(fam) : this.same(r.pick(fam.exprs));
    // an explicitly typed constant: '2026-1-1'::date, $1::interval
    const cast = r.pick(fam.casts);
    return this.wrap((c) => `${c}::${cast}`, this.typedConstant(fam));
  }

  /** `'{...}'` holding constants of the family, or the same as a parameter. */
  private typedArrayConstant(fam: TypedFamily): { electric: string; pg: string } {
    const r = this.rng;
    const items = Array.from({ length: r.int(0, 3) }, () => (r.bool(0.1) ? null : r.pick(fam.literals)));
    const lit = pgArrayLiteral(items);
    return r.bool(0.3) ? this.param(lit) : this.same(sqlQuote(lit));
  }

  /**
   * One parameter used twice. Where both uses have the same type the shape is served like any
   * other; where they differ (`d = $1 OR ts = $1`) Postgres reads the second use in the type
   * of the first, and electric-ts answers 400.
   */
  private reusedParam(fam: TypedFamily): { electric: string; pg: string } {
    const r = this.rng;
    const idx = this.nextParam++;
    this.params[String(idx)] = r.pick(fam.literals);
    this.bound = true;
    const ops = ["=", "=", "<>", "<", "<=", ">", ">="];
    const use = (): string => {
      const p = r.bool(0.25) ? `$${idx}::${r.pick(fam.casts)}` : `$${idx}`;
      const e = r.pick(fam.exprs);
      const op = r.pick(ops);
      switch (r.int(0, 7)) {
        case 0:
          return `(${e} IN (${p}, ${r.pick(fam.exprs)}))`;
        case 1:
          return `(${e} BETWEEN ${p} AND ${p})`;
        case 2:
          return `(coalesce(${e}, ${p}) ${op} ${r.pick(fam.exprs)})`;
        case 3:
          return `(${e} IS DISTINCT FROM ${p})`;
        case 4:
          return `((${e}, i) ${op} (${p}, 0))`;
        case 5:
          // i / $1 divides as integers only if the parameter is one
          if (fam === NUMBER_REUSE_FAMILY) return `((${e} ${r.pick(["+", "*", "/"])} ${p}) ${op} 2)`;
          return `(${e} ${op} ${p})`;
        default:
          return r.bool(0.75) ? `(${e} ${op} ${p})` : `(${p} ${op} ${e})`;
      }
    };
    const first = use();
    const second = use();
    return this.same(`(${first} ${r.pick(["AND", "OR"])} ${second})`);
  }

  /**
   * Arrays of different date/time types put together: Postgres converts the elements of the
   * narrower one (a date[] next to a timestamp[] becomes a timestamp[]).
   */
  private mixedArrayPredicate(fam: TypedFamily): { electric: string; pg: string } {
    const r = this.rng;
    const elems = fam.exprs.filter((e) => !e.startsWith("("));
    const array = (): string => {
      const e = r.pick(elems);
      if (fam.array && e === fam.array.elem && r.bool(0.3)) return fam.array.col;
      return r.bool(0.8) ? `ARRAY[${e}]` : `ARRAY[${e}, ${r.pick(elems)}]`;
    };
    const a = array();
    const b = array();
    const fn = r.pick(["coalesce", "greatest", "least", "nullif"]);
    const form = r.int(0, 4);
    const combined =
      form === 0
        ? `${fn}(${a}, ${b})`
        : form === 1
          ? `(${a} || ${b})`
          : form === 2
            ? `ARRAY[${a}, ${b}]`
            : form === 3
              ? `(${a} || ${r.pick(elems)})`
              : `coalesce(NULL, ${a}, ${b})`;
    const kind = r.int(0, 9);
    if (kind <= 3) {
      // The text of the result shows the element type: {2026-01-01} or {"2026-01-01 00:00:00"}.
      const e = r.pick(elems);
      const other = r.pick([`ARRAY[${e}]::text`, `ARRAY[${e}, ${r.pick(elems)}]::text`, `${a}::text`, `${b}::text`]);
      const op = r.pick(["=", "=", "<>", "<", ">="]);
      return this.same(`(${combined}::text ${op} ${other})`);
    }
    if (kind === 4) return this.same(`(${combined} IS ${r.pick(["", "NOT "])}NULL)`);
    const op = r.pick(["=", "<>", "<", "<=", ">", ">=", "@>", "<@", "&&", "IS DISTINCT FROM"]);
    const other = r.bool(0.6) ? this.typedArrayConstant(fam) : this.same(array());
    return this.wrap((o) => `(${combined} ${op} ${o})`, other);
  }

  /**
   * jsonb supports equality and containment (`@>`, `<@`), with numbers compared as numeric and
   * an untyped constant next to a jsonb value read as jsonb.
   */
  private jsonbPredicate(): { electric: string; pg: string } {
    const r = this.rng;
    const column = () => this.same(r.pick(["j", "j", "j2"]));
    const constant = () => {
      const lit = randomJson(r, 2);
      const c = r.bool(0.3) ? this.param(lit) : this.same(sqlQuote(lit));
      return r.bool(0.25) ? this.wrap((x) => `${x}::jsonb`, c) : c;
    };
    const fn = r.pick(["coalesce", "nullif"]);
    const expr = () =>
      !this.f.greatestLeast || r.bool(0.8)
        ? column()
        : this.wrap((a, b) => `${fn}(${a}, ${b})`, column(), r.bool() ? column() : constant());
    const operand = () => (r.bool(0.7) ? constant() : expr());
    const kinds = ["contain", "contain", "contain", "cmp", "cmp", "in", "isnull", "row"];
    if (this.f.quantified) kinds.push("any");
    if (this.f.arrays) kinds.push("array");
    const eqOp = r.pick(["=", "=", "!=", "<>", "IS DISTINCT FROM", "IS NOT DISTINCT FROM"]);
    switch (r.pick(kinds)) {
      case "contain": {
        const op = r.pick(["@>", "<@"]);
        return r.bool(0.7)
          ? this.wrap((a, b) => `(${a} ${op} ${b})`, expr(), operand())
          : this.wrap((a, b) => `(${b} ${op} ${a})`, expr(), operand());
      }
      case "cmp":
        return r.bool(0.7)
          ? this.wrap((a, b) => `(${a} ${eqOp} ${b})`, expr(), operand())
          : this.wrap((a, b) => `(${b} ${eqOp} ${a})`, expr(), operand());
      case "in": {
        const items = Array.from({ length: r.int(1, 3) }, () => (r.bool(0.1) ? this.same("NULL") : operand()));
        const not = r.bool(0.3) ? " NOT" : "";
        return this.wrap((a, ...rest) => `(${a}${not} IN (${rest.join(", ")}))`, expr(), ...items);
      }
      case "isnull": {
        const not = r.bool() ? " NOT" : "";
        return this.wrap((a) => `(${a} IS${not} NULL)`, expr());
      }
      case "row": {
        const row = () => this.wrap((a, n) => `(${a}, ${n})`, expr(), this.intLeaf());
        const other = () => this.wrap((a, n) => `(${a}, ${n})`, operand(), this.intLeaf());
        if (r.bool(0.3)) {
          const not = r.bool(0.3) ? " NOT" : "";
          return this.wrap((a, x, y) => `(${a}${not} IN (${x}, ${y}))`, row(), other(), other());
        }
        return this.wrap((a, b) => `(${a} ${eqOp} ${b})`, row(), other());
      }
      case "any": {
        const op = r.pick(["=", "=", "<>"]);
        const q = r.pick(["ANY", "ANY", "ALL"]);
        const items = Array.from({ length: r.int(0, 3) }, () => (r.bool(0.1) ? null : randomJson(r, 1)));
        const lit = pgArrayLiteral(items);
        const form = r.int(0, 2);
        const arr =
          form === 0
            ? r.bool(0.3) ? this.param(lit) : this.same(sqlQuote(lit))
            : form === 1
              ? this.wrap((c, d) => `ARRAY[${c}, ${d}]`, column(), constant())
              : this.same("js");
        return this.wrap((a, b) => `(${a} ${op} ${q}(${b}))`, expr(), arr);
      }
      default: {
        // jsonb[]: equal when the elements are equal as jsonb ('{1.0}' = '{1}')
        const items = Array.from({ length: r.int(0, 2) }, () => (r.bool(0.1) ? null : randomJson(r, 1)));
        const lit = pgArrayLiteral(items);
        const arr = r.bool(0.7) ? this.same("js") : this.same(r.pick(["ARRAY[j]", "ARRAY[j, j2]", "(js || j)"]));
        const other =
          r.bool(0.7)
            ? r.bool(0.3) ? this.param(lit) : this.same(sqlQuote(lit))
            : this.wrap((c) => `ARRAY[j2, ${c}]`, constant());
        if (r.bool(0.3)) {
          // (js, i) = ('{1.0}', 3): a jsonb[] as a field of a row comparison
          const row = this.wrap((a, n) => `(${a}, ${n})`, arr, this.intLeaf());
          const item = this.wrap((o, n) => `(${o}, ${n})`, other, this.intLeaf());
          if (r.bool(0.3)) return this.wrap((a, x) => `(${a} IN (${x}, (NULL, 0)))`, row, item);
          return this.wrap((a, b) => `(${a} ${eqOp} ${b})`, row, item);
        }
        return r.bool(0.7)
          ? this.wrap((a, o) => `(${a} ${eqOp} ${o})`, arr, other)
          : this.wrap((a, o) => `(${o} ${eqOp} ${a})`, arr, other);
      }
    }
  }

  /**
   * A predicate over the date/time, interval, uuid, enum and bytea columns. One side is always
   * typed, so an untyped constant next to it is read in that type, in whatever spelling.
   */
  private typedPredicate(): { electric: string; pg: string } {
    const r = this.rng;
    if (r.bool(0.15)) return this.jsonbPredicate();
    const fam = TYPED_FAMILIES[r.pick(TYPED_FAMILY_PICKS)]!;
    const ops = ["=", "=", "!=", "<>", "<", "<=", ">", ">="];
    const kinds = ["cmp", "cmp", "cmp", "cmp", "in", "between", "distinct", "isnull", "row"];
    if (this.f.quantified) kinds.push("any");
    if (this.f.arrays && fam.array) kinds.push("array");
    if (this.f.arrays && (fam === TYPED_FAMILIES.instant || fam === TYPED_FAMILIES.time)) kinds.push("mixed");
    kinds.push("reuse");
    switch (r.pick(kinds)) {
      case "reuse":
        return this.reusedParam(this.f.numeric && r.bool(0.35) ? NUMBER_REUSE_FAMILY : fam);
      case "mixed":
        return this.mixedArrayPredicate(fam);
      case "in": {
        const items = Array.from({ length: r.int(1, 4) }, () =>
          r.bool(0.1) ? this.same("NULL") : this.typedOperand(fam)
        );
        const not = r.bool(0.3) ? " NOT" : "";
        return this.wrap((a, ...rest) => `(${a}${not} IN (${rest.join(", ")}))`, this.typedExpr(fam), ...items);
      }
      case "between": {
        const not = r.bool(0.3) ? " NOT" : "";
        const mode = r.pick(["", "", " SYMMETRIC"]);
        return this.wrap(
          (a, lo, hi) => `(${a}${not} BETWEEN${mode} ${lo} AND ${hi})`,
          this.typedExpr(fam),
          this.typedOperand(fam),
          this.typedOperand(fam)
        );
      }
      case "distinct": {
        const not = r.bool() ? " NOT" : "";
        return this.wrap(
          (a, b) => `(${a} IS${not} DISTINCT FROM ${b})`,
          this.typedExpr(fam),
          this.typedOperand(fam)
        );
      }
      case "isnull": {
        const not = r.bool() ? " NOT" : "";
        return this.wrap((a) => `(${a} IS${not} NULL)`, this.typedExpr(fam));
      }
      case "row": {
        // (d, i) < ('2026-1-1', 3): each field pair is its own comparison.
        const row = () => this.wrap((a, n) => `(${a}, ${n})`, this.typedExpr(fam), this.intLeaf());
        const other = () =>
          this.wrap(
            (a, n) => `(${a}, ${n})`,
            r.bool(0.1) ? this.same("NULL") : this.typedOperand(fam),
            this.intLeaf()
          );
        const kind = r.int(0, 9);
        if (kind <= 1) {
          const not = r.bool(0.3) ? " NOT" : "";
          return this.wrap((a, x, y) => `(${a}${not} IN (${x}, ${y}))`, row(), other(), other());
        }
        if (kind === 2) {
          const mode = r.pick(["", " SYMMETRIC"]);
          return this.wrap((a, lo, hi) => `(${a} BETWEEN${mode} ${lo} AND ${hi})`, row(), other(), other());
        }
        const op = r.pick(["=", "<>", "<", "<=", ">", ">=", "IS DISTINCT FROM", "IS NOT DISTINCT FROM"]);
        return this.wrap((a, b) => `(${a} ${op} ${b})`, row(), other());
      }
      case "any": {
        const op = r.pick(ops);
        const q = r.pick(["ANY", "ANY", "ALL"]);
        const form = r.int(0, fam.array ? 2 : 1);
        const arr =
          form === 0
            ? this.typedArrayConstant(fam)
            : form === 1
              ? this.wrap(
                  (first, ...rest) => `ARRAY[${[first, ...rest].join(", ")}]`,
                  this.same(r.pick(fam.exprs)),
                  ...Array.from({ length: r.int(0, 2) }, () => this.typedConstant(fam))
                )
              : this.same(fam.array!.col);
        return this.wrap((a, b) => `(${a} ${op} ${q}(${b}))`, this.typedExpr(fam), arr);
      }
      case "array": {
        const { col, elem } = fam.array!;
        const constant = () =>
          r.bool(0.75)
            ? this.typedArrayConstant(fam)
            : this.wrap((c) => `ARRAY[${elem}, ${c}]`, this.typedConstant(fam));
        // The array side: the column, or an array built from it (NULL || arr is arr).
        const pickFn = r.pick(["greatest", "least"]);
        const form = r.int(0, 9);
        const arr =
          form <= 4
            ? this.same(col)
            : form === 5
              ? this.same(`ARRAY[${elem}]`)
              : form === 6
                ? this.same(`(${col} || ${elem})`)
                : form === 7
                  ? this.wrap((c) => `(${col} || ${c})`, constant())
                  : form === 8
                    ? this.wrap((c) => `coalesce(${col}, ${c})`, constant())
                    : this.wrap((c) => `${pickFn}(${col}, ${c})`, constant());
        const other = () => (r.bool(0.8) ? constant() : this.same(r.pick([col, `ARRAY[${elem}]`])));
        const kind = r.int(0, 9);
        if (kind === 0) {
          const not = r.bool(0.3) ? " NOT" : "";
          return this.wrap((a, x, y) => `(${a}${not} IN (${x}, ${y}))`, arr, other(), other());
        }
        if (kind === 1) {
          const mode = r.pick(["", "", " SYMMETRIC"]);
          return this.wrap((a, lo, hi) => `(${a} BETWEEN${mode} ${lo} AND ${hi})`, arr, other(), other());
        }
        if (kind === 2) {
          // (ds, i) < ('{2026-1-1}', 3): an array as a field of a row comparison
          const rowOp = r.pick(["=", "<>", "<", "<=", ">", ">=", "IS DISTINCT FROM", "IS NOT DISTINCT FROM"]);
          const row = this.wrap((a, n) => `(${a}, ${n})`, arr, this.intLeaf());
          const item = () => this.wrap((o, n) => `(${o}, ${n})`, other(), this.intLeaf());
          if (r.bool(0.3)) {
            const not = r.bool(0.3) ? " NOT" : "";
            return this.wrap((a, x, y) => `(${a}${not} IN (${x}, ${y}))`, row, item(), item());
          }
          return this.wrap((a, b) => `(${a} ${rowOp} ${b})`, row, item());
        }
        const op = r.pick(["@>", "<@", "&&", "=", "<>", "<", "<=", ">", ">=", "IS DISTINCT FROM"]);
        return r.bool(0.7)
          ? this.wrap((a, o) => `(${a} ${op} ${o})`, arr, other())
          : this.wrap((a, o) => `(${o} ${op} ${a})`, arr, other());
      }
    }
    const op = r.pick(ops);
    const left = this.typedExpr(fam);
    const right = this.typedOperand(fam);
    return r.bool(0.75)
      ? this.wrap((a, b) => `(${a} ${op} ${b})`, left, right)
      : this.wrap((a, b) => `(${b} ${op} ${a})`, left, right);
  }

  /**
   * Row constructors compare field by field with three-valued logic: `(a, b) > (1, 2)` is
   * unknown when the deciding field is NULL.
   */
  private rowComparison(): { electric: string; pg: string } {
    const r = this.rng;
    const types = Array.from({ length: r.int(2, 3) }, () => r.pick<Ty>(["int", "int", "num", "text"]));
    // Sometimes one more field: an array on the left against an untyped array constant, which
    // Postgres reads in the array's type as it does outside a row.
    const arrayCol = this.f.arrays && r.bool(0.25) ? r.pick(this.f.numeric ? ["r", "r", "f", "n", "i"] : ["r", "r", "f", "i"]) : null;
    const arrayConstant = () => {
      const pool = arrayCol === "i" ? ["1", "-2", "10", "0"] : ["0.1", "1.5", "-2", "10", "1e-1", "0.10", "100"];
      const literal = `{${Array.from({ length: r.int(0, 2) }, () => r.pick(pool)).join(",")}}`;
      return r.bool(0.3) ? this.param(literal) : this.same(sqlQuote(literal));
    };
    const row = () =>
      this.wrap(
        (...fields) => `(${fields.join(", ")})`,
        ...types.map((ty) => this.expr(ty, 0)),
        ...(arrayCol ? [this.same(`ARRAY[${arrayCol}]`)] : [])
      );
    const nullableRow = () =>
      this.wrap(
        (...fields) => `(${fields.join(", ")})`,
        ...types.map((ty) => (r.bool(0.1) ? this.same("NULL") : this.expr(ty, 0))),
        ...(arrayCol ? [arrayConstant()] : [])
      );
    const kind = r.int(0, 9);
    if (kind <= 1) {
      const not = r.bool(0.4) ? " NOT" : "";
      const items = Array.from({ length: r.int(1, 3) }, nullableRow);
      return this.wrap((a, ...rest) => `(${a}${not} IN (${rest.join(", ")}))`, row(), ...items);
    }
    if (kind === 3) {
      const not = r.bool(0.3) ? " NOT" : "";
      const mode = r.pick(["", "", " SYMMETRIC"]);
      const between = this.wrap(
        (a, lo, hi) => `(${a}${not} BETWEEN${mode} ${lo} AND ${hi})`,
        row(),
        nullableRow(),
        nullableRow()
      );
      return r.bool(0.2) ? this.wrap((c) => `(${c} IS NULL)`, between) : between;
    }
    const op =
      kind === 2
        ? r.pick(["IS DISTINCT FROM", "IS NOT DISTINCT FROM"])
        : r.pick(["=", "<>", "<", "<=", ">", ">="]);
    const cmp = this.wrap((a, b) => `(${a} ${op} ${b})`, row(), nullableRow());
    // IS NULL makes an unknown result visible instead of filtering the row either way.
    return r.bool(0.2) ? this.wrap((c) => `(${c} IS NULL)`, cmp) : cmp;
  }

  private comparison(depth: number): { electric: string; pg: string } {
    const r = this.rng;
    const ty = r.pick<Ty>(["int", "int", "num", "text"]);
    const op = r.pick(["=", "!=", "<>", "<", "<=", ">", ">="]);
    return this.wrap((a, b) => `(${a} ${op} ${b})`, this.expr(ty, depth), this.expr(ty, depth));
  }

  build(maxDepth: number): GeneratedClause {
    const e = this.boolExpr(this.rng.int(1, maxDepth));
    if (this.bound) return { electric: e.electric, pg: e.electric, params: { ...this.params }, bound: true };
    return { electric: e.electric, pg: e.pg, params: { ...this.params } };
  }
}

export function randomWhereClause(rng: Rng, features: GenFeatures, maxDepth = 4): GeneratedClause {
  return new ClauseBuilder(rng, features).build(maxDepth);
}

export type { RowData };
