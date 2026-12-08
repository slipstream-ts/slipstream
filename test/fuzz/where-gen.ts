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
] as const;

/** What the catalog reports for the fuzz database (C) and the configured column collation. */
const C_COLLATION: PgCollationInfo = { name: "C", byteOrder: true, asciiCase: true, deterministic: true };
const columnCollation: PgCollationInfo =
  TEXT_COLLATION === "C" || TEXT_COLLATION === "POSIX"
    ? C_COLLATION
    : { name: TEXT_COLLATION, byteOrder: false, asciiCase: false, deterministic: true };

export function fuzzRelation(schema: string, table: string, oid = 424242): RelationInfo {
  return {
    oid,
    defaultCollation: C_COLLATION,
    schema,
    table,
    replicaIdentity: "f",
    columns: FUZZ_TABLE_COLUMNS.map((c, idx) => ({
      name: c.name,
      typeOid: c.typeOid,
      typeName: c.typeName,
      typeMod: -1,
      isKey: c.name === "id",
      ...(c.name === "id" ? { pkIndex: 0, notNull: true } : {}),
      ...("dimensions" in c ? { dimensions: c.dimensions } : {}),
      ...(c.typeName === "text" ? { collation: columnCollation } : {}),
      ...(idx === 0 ? {} : {}),
    })),
  };
}

const TEXT_ALPHABET = "aAbBzZ09 _%-";
// Accented letters only fold under a Unicode ctype ("C" folds ASCII only); the evaluator reads
// the column collation from the relation. "ｱ" (U+FF71) sorts after emoji by code point but
// before them by UTF-16 code unit.
const UNICODE_TEXT_ALPHABET =
  TEXT_COLLATION === "C" || TEXT_COLLATION === "POSIX" ? "aAbBzZ09 _%-\t🙂éÉｱ" : "aAbBzZ09 _%-\t🙂";
const TAG_WORDS = ["red", "green", "blue", "x", "Y", ""];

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
}

type Ty = "int" | "num" | "text" | "bool";

class ClauseBuilder {
  private readonly params: Record<string, string> = {};
  private nextParam = 1;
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
    switch (r.pick(kinds)) {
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
    return { electric: e.electric, pg: e.pg, params: { ...this.params } };
  }
}

export function randomWhereClause(rng: Rng, features: GenFeatures, maxDepth = 4): GeneratedClause {
  return new ClauseBuilder(rng, features).build(maxDepth);
}

export type { RowData };
