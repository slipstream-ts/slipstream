/**
 * Every value `/v1/query` gives is the value Postgres gives, or the query is refused.
 *
 * `/v1/query` keeps the answer to a SQL query current by evaluating the query itself, in
 * its own expression engine, as rows change. An application that reads an amount, a
 * date or a filtered list from it treats the answer as what the database says. So for
 * every expression here the server may do one of two things: give exactly what Postgres
 * gives for the same SQL over the same rows, or refuse the query (4xx) because it cannot
 * compute it faithfully. A third outcome, a 200 with another value, a NULL or a missing
 * row, is wrong data delivered as if it were right.
 *
 * Each case is one query. Its answer is compared with Postgres twice: after the first
 * request, and after rows were inserted and updated (so the values that reach the client
 * through replication are checked too). Numbers are compared by exact decimal value, in
 * whatever form they arrive (JSON number or text), so 0.30 equals 0.3 and
 * 0.30000000000000004 does not. Results of a division that does not terminate are
 * compared to 15 significant digits.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { PostgresWireClient } from "../../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "../live-pg.ts";
import { knownGap, messagesOf, openAdmin, qs, request, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const ISSUE = "(#108)";
/** Case mapping and patterns on text beyond ASCII: shared with shape filters, and not part of #108's fix. */
const ISSUE_TEXT = "(#119)";
/** Why a case does not hold today. */
const GAP = {
  decimal: `numeric values are computed and delivered as binary floating point, so digits past the 15th to 17th are lost and decimal arithmetic is inexact ${ISSUE}`,
  division: `a division with a decimal or float operand is done as integer division ${ISSUE}`,
  bigint: `bigint arithmetic past 2^53 is done in floating point ${ISSUE}`,
  rounding: `rounding does not follow Postgres (numeric: half away from zero, float8: half to even) ${ISSUE}`,
  nan: `NaN is delivered as null ${ISSUE}`,
  dates: `date and interval arithmetic gives NULL instead of a value or a refusal ${ISSUE}`,
  casts: `the cast is ignored ${ISSUE}`,
  format: `a computed timestamp is delivered in another format than a stored one, or with less precision ${ISSUE}`,
  collate: `an expression with a COLLATE clause gives NULL ${ISSUE}`,
  unknownSyntax: `a kind of expression the engine does not know gives NULL on every row, where a function it does not know is refused ${ISSUE}`,
  ordering: `text is ordered and compared by code point, not in the database's collation, so ORDER BY with LIMIT returns other rows ${ISSUE}`,
  overflow: `an expression Postgres rejects (out of range) is answered with a value, or with a 5xx ${ISSUE}`,
  caseMapping: `upper(), lower() and initcap() use full Unicode case mapping where the database maps one character to one (ß, ligatures, İ, a final Σ), and initcap() treats accented letters as word breaks ${ISSUE_TEXT}`,
  json: `a JSON operator answers something other than Postgres: concatenation, an element of a scalar, containment, a cast from json, comparison with a string document or of an array with its only element, the text of a document, order ${ISSUE}`,
  interval: `intervals and times are compared as text, and their arithmetic and extract() give NULL ${ISSUE}`,
  bytea: `length() and octet_length() of a bytea count the characters of its hex form ${ISSUE}`,
  arrayText: `an array cast to text, or a boolean inside concat(), is written in JSON form, not as Postgres writes it ${ISSUE}`,
  real: `a real is computed and printed with a double's digits (0.1 as 0.10000000149011612) ${ISSUE}`,
  likeChar: `a regular expression's . does not match one character outside the Basic Multilingual Plane (an emoji), and ILIKE folds İ and a final Σ differently ${ISSUE_TEXT}`,
} as const;

type Why = keyof typeof GAP;

interface Case {
  /** Shown as the test name. */
  label: string;
  sql: (table: string) => string;
  /** The same query for Postgres: `id` and `v` as text, and optionally `ty`, the type of `v`. */
  truth: (table: string) => string;
  /** Non-terminating division: compared to 15 significant digits. */
  inexact?: boolean;
  /** Postgres raises an error for this query: the server must refuse it. */
  rejected?: boolean;
  gap?: Why;
}

const value = (expr: string, gap?: Why, inexact = false): Case => ({
  label: expr,
  sql: (t) => `SELECT id, (${expr}) AS v FROM "${t}"`,
  truth: (t) => `SELECT id::text AS id, (${expr})::text AS v, pg_typeof((${expr}))::text AS ty FROM "${t}"`,
  gap,
  inexact,
});
const approx = (expr: string, gap?: Why): Case => value(expr, gap, true);
const where = (pred: string, gap?: Why): Case => ({
  label: `WHERE ${pred}`,
  sql: (t) => `SELECT id FROM "${t}" WHERE ${pred}`,
  truth: (t) => `SELECT id::text AS id, NULL::text AS v FROM "${t}" WHERE ${pred}`,
  gap,
});
const grouped = (agg: string, gap?: Why, inexact = false): Case => ({
  label: `${agg} GROUP BY j`,
  sql: (t) => `SELECT j AS id, ${agg} AS v FROM "${t}" GROUP BY j`,
  truth: (t) => `SELECT j::text AS id, (${agg})::text AS v, pg_typeof((${agg}))::text AS ty FROM "${t}" GROUP BY j`,
  gap,
  inexact,
});
const rejected = (expr: string, gap?: Why): Case => ({ ...value(expr, gap), label: `${expr} (Postgres: out of range or invalid)`, rejected: true });

const CASES: Case[] = [
  // Decimal numbers (numeric): money, quantities, rates.
  value("a"),
  value("a + b", "decimal"),
  value("a - b", "decimal"),
  value("a * b", "decimal"),
  value("a * 100", "decimal"),
  value("-a"),
  value("abs(a)"),
  value("a % 2", "decimal"),
  value("round(a, 2)"),
  value("round(a)", "rounding"),
  value("trunc(a, 1)"),
  value("a::int", "rounding"),
  value("a::numeric(10,2)", "casts"),
  value("a::text"),
  value("(a + b)::float8", "decimal"),
  approx("a / 3"),
  approx("a / b"),
  where("a + b = 0.3", "decimal"),
  where("a * 3 = 0.3", "decimal"),
  where("a > 0.1"),
  where("a = 0.1"),
  where("round(a, 2) = 1.01"),
  where("abs(a) = 2.5"),
  // Decimal numbers with more digits than a double holds: balances, token amounts.
  value("p", "decimal"),
  value("p + 1", "decimal"),
  value("p * 2", "decimal"),
  value("-p", "decimal"),
  value("p::text", "decimal"),
  where("p = 12345678901.12345678", "decimal"),
  where("p > 12345678901.12345677", "decimal"),
  where("p < 99999999999999999999.99"),
  // Integers.
  value("i"),
  value("i + 1"),
  value("i * 1000"),
  value("i * i"),
  value("-i"),
  value("abs(i)"),
  value("i / 2"),
  value("i / j"),
  value("i % 2"),
  value("-5 / 2"),
  value("-5 % 3"),
  value("7 / 2 * 2"),
  value("5 / 2"),
  value("5.0 / 2", "division"),
  value("i / 2.0", "division"),
  value("i::float8 / 2", "division"),
  approx("i::numeric / 3", "division"),
  value("i::text"),
  value("i::smallint"),
  value("i::bool"),
  value("'12'::int + i"),
  value("i::bigint * 3000000000"),
  value("2 ^ 10"),
  value("i | 4"),
  value("i & 3"),
  value("i << 2"),
  where("i / j = 3"),
  where("i / 2 = 3"),
  where("i + 1 > 0"),
  where("i * 2 > 0"),
  // Large integers (bigint): ids, counters, amounts in the smallest unit.
  value("big"),
  value("big + 1", "bigint"),
  value("big - 1", "bigint"),
  value("big * 2", "bigint"),
  value("big / 2", "bigint"),
  value("big::text"),
  where("big > 9007199254740992"),
  where("big = 9007199254740993"),
  // Floating point.
  value("f"),
  value("f * 3"),
  value("f + 0.2"),
  value("round(f)", "rounding"),
  value("floor(f)"),
  value("ceil(f)"),
  value("f::int", "rounding"),
  value("f::numeric", "casts"),
  value("f::text"),
  value("sqrt(abs(f))"),
  where("f = 0.1"),
  where("f > 2"),
  value("g", "nan"),
  value("g + 1", "nan"),
  value("g::text"),
  where("g = 'NaN'"),
  where("g > 1e299"),
  where("g IS NULL"),
  where("g <> g"),
  // Text.
  value("s"),
  value("upper(s)"),
  value("lower(s)"),
  value("length(s)"),
  value("char_length(s)"),
  value("octet_length(s)"),
  value("s || '!'"),
  value("substring(s from 2 for 3)"),
  value("trim(s)"),
  value("left(s, 2)"),
  value("replace(s, 'p', 'P')"),
  value("reverse(s)"),
  value("position('p' in s)"),
  value("lpad(s, 8, '*')"),
  value("md5(s)"),
  value("s = 'apple'"),
  value("s LIKE 'a%'"),
  value("s ILIKE 'B%'"),
  value(`s COLLATE "C" < 'b'`, "collate"),
  where("s = 'apple'"),
  where("s = 'apple '"),
  where("s LIKE '%p%'"),
  where("s ~ '^[a-c]'"),
  where("upper(s) = 'APPLE'"),
  where("s IN ('apple', '')"),
  where("length(s) > 5"),
  where("s IS DISTINCT FROM 'apple'"),
  where(`s COLLATE "C" > 'B'`, "collate"),
  // Syntax that is not a function call or an operator: each is its own kind of node for the parser.
  value("current_user", "unknownSyntax"),
  value("current_catalog", "unknownSyntax"),
  value("s IS JSON", "unknownSyntax"),
  value("make_date(year => 2024, month => 1, day => j)", "unknownSyntax"),
  value("(ROW(i, s)).f1", "unknownSyntax"),
  value(`('{"a": 1}'::jsonb)['a']`, "unknownSyntax"),
  where("current_user IS NOT NULL", "unknownSyntax"),
  where("s IS NOT JSON", "unknownSyntax"),
  // Dates and times.
  value("d"),
  value("d::text"),
  value("d + 1", "dates"),
  value("d - 1", "dates"),
  value("d + interval '1 month'", "dates"),
  value("d - date '2024-01-01'", "dates"),
  value("extract(year from d)", "dates"),
  value("extract(dow from d)", "dates"),
  value("date_trunc('month', d)", "dates"),
  value("d::timestamp", "casts"),
  value("to_char(d, 'YYYY-MM-DD')"),
  value("ts"),
  value("ts::text"),
  value("ts + interval '1 day'", "dates"),
  value("ts - interval '1 month'", "dates"),
  value("ts::date", "casts"),
  value("extract(epoch from ts)", "format"),
  value("extract(hour from ts)"),
  value("date_trunc('hour', ts)", "format"),
  value("ts AT TIME ZONE 'America/New_York'"),
  value("to_char(ts, 'YYYY-MM-DD HH24:MI')"),
  value("age(ts, timestamptz '2000-01-01')"),
  where("d > '2024-02-01'"),
  where("d = '2024-02-29'"),
  where("d + 1 = '2024-03-01'", "dates"),
  where("ts > '2024-06-01'"),
  where("ts::date = '2024-03-10'"),
  where("extract(year from ts) = 2024"),
  where("date_trunc('day', ts) = '2024-11-03'", "format"),
  // NULL and three-valued logic.
  value("n"),
  value("n + 1"),
  value("coalesce(n, -1)"),
  value("n IS NULL"),
  value("n > 0"),
  value("nullif(n, 0)"),
  value("n = NULL"),
  value("NOT (n > 0)"),
  value("n IN (0, 5)"),
  value("n NOT IN (0, 5)"),
  value("n BETWEEN 0 AND 5"),
  value("CASE WHEN n > 0 THEN 'pos' WHEN n = 0 THEN 'zero' ELSE 'other' END"),
  value("greatest(n, 3)"),
  value("least(n, 3)"),
  value("flag"),
  value("flag AND n > 0"),
  value("flag OR n > 0"),
  value("NOT flag"),
  value("flag IS TRUE"),
  value("flag IS NOT FALSE"),
  where("n IS NULL"),
  where("n IS NOT NULL"),
  where("n > 0"),
  where("NOT (n > 0)"),
  where("n NOT IN (0, 5)"),
  where("n IN (0, NULL)"),
  where("n NOT IN (0, NULL)"),
  where("coalesce(n, 0) = 0"),
  where("n = 0 OR flag"),
  where("flag"),
  where("NOT flag"),
  where("flag IS NULL"),
  where("flag = (n > 0)"),
  where("n BETWEEN -3 AND 5"),
  // Aggregates.
  grouped("count(*)"),
  grouped("count(n)"),
  grouped("count(DISTINCT n)"),
  grouped("sum(i)"),
  grouped("sum(a)", "decimal"),
  grouped("sum(p)", "decimal"),
  grouped("sum(big)"),
  // A float sum depends on the order the rows are added in, which Postgres is free to change after an update.
  grouped("sum(f)", undefined, true),
  grouped("avg(i)", undefined, true),
  grouped("avg(a)", undefined, true),
  grouped("min(a)"),
  grouped("max(p)", "decimal"),
  grouped("max(big)"),
  grouped(`min(s COLLATE "C")`, "collate"),
  grouped("max(d)"),
  grouped("max(ts)"),
  grouped("bool_and(flag)"),
  grouped("bool_or(flag)"),
  // What Postgres rejects must not get an answer.
  rejected("i / (j - j)"),
  rejected("i + 2147483647", "overflow"),
  rejected("i::smallint * 30000::smallint", "overflow"),
  rejected("big * 4", "overflow"),
  rejected("s::int"),
  rejected("sqrt(-1.0 - abs(f))", "overflow"),
  { ...where("i + 2147483647 > 0", "overflow"), label: "WHERE i + 2147483647 > 0 (Postgres: out of range or invalid)", rejected: true },
];

/** Text order, for a database whose collation is a language's (most are) and not "C". */
const ORDERING: Case[] = [
  // Equality and an explicit "C" collation do not depend on the language's order: these two are always answerable,
  // also by a server that refuses the rest.
  value("s = 'apple'"),
  where(`s COLLATE "C" < 'b'`, "collate"),
  value("s < 'b'", "ordering"),
  where("s > 'B'"),
  {
    label: "ORDER BY s LIMIT 3",
    sql: (t) => `SELECT id, s AS v FROM "${t}" ORDER BY s LIMIT 3`,
    truth: (t) => `SELECT id::text AS id, s AS v FROM "${t}" ORDER BY s LIMIT 3`,
    gap: "ordering",
  },
  {
    label: "ORDER BY s DESC LIMIT 3",
    sql: (t) => `SELECT id, s AS v FROM "${t}" ORDER BY s DESC LIMIT 3`,
    truth: (t) => `SELECT id::text AS id, s AS v FROM "${t}" ORDER BY s DESC LIMIT 3`,
    gap: "ordering",
  },
  { label: "min(s)", sql: (t) => `SELECT 1 AS id, min(s) AS v FROM "${t}"`, truth: (t) => `SELECT '1' AS id, min(s) AS v FROM "${t}"`, gap: "ordering" },
  { label: "max(s)", sql: (t) => `SELECT 1 AS id, max(s) AS v FROM "${t}"`, truth: (t) => `SELECT '1' AS id, max(s) AS v FROM "${t}"`, gap: "ordering" },
];

/**
 * Text beyond ASCII: what a function does with a character is the database's to say. Postgres with a libc locale (the
 * default nearly everywhere) maps one character to one, so `upper('straße')` is `STRAßE`; an ICU database answers
 * `STRASSE`. The expected values are read from the database the server runs against, whichever it is.
 */
const TEXT: Case[] = [
  value("s"),
  value("upper(s)", "caseMapping"),
  value("lower(s)", "caseMapping"),
  value("initcap(s)", "caseMapping"),
  value("upper(lower(s))", "caseMapping"),
  value("length(s)"),
  value("char_length(s)"),
  value("octet_length(s)"),
  value("left(s, 1)"),
  value("right(s, 1)"),
  value("substring(s from 1 for 2)"),
  value("substr(s, 2, 3)"),
  value("reverse(s)"),
  value("strpos(s, 'e')"),
  value("position('B' in s)"),
  value("lpad(s, 10, '*')"),
  value("rpad(s, 10, '😀')"),
  value("s || '!'"),
  value("concat(s, id)"),
  value("replace(s, 'ß', 'ss')"),
  value("repeat(s, 2)"),
  value("split_part(s, ' ', 1)"),
  value("btrim(s)"),
  value("trim(both '😀' from s)"),
  value("starts_with(s, '😀')"),
  value("s = 'école'"),
  value("s LIKE '_ emoji'"),
  value("s LIKE 'A_B'"),
  value("s LIKE '___'"),
  value("s LIKE 'stra_e'"),
  value("s ILIKE 'STRASSE'"),
  value("s ILIKE 'STRAßE'"),
  value("s ILIKE 'ångström'"),
  value("s ILIKE 'istanbul'", "likeChar"),
  value("s ILIKE 'σίσυφος'", "likeChar"),
  value("s ~ '^.{3}$'", "likeChar"),
  value("s ~* '^ångström$'"),
  value("s ~* '^istanbul$'"),
  value("upper(s) = lower(s)", "caseMapping"),
  where("upper(s) = 'STRASSE'", "caseMapping"),
  where("upper(s) = 'STRAßE'", "caseMapping"),
  where("upper(s) = 'ÉCOLE'"),
  where("upper(s) = 'FI'", "caseMapping"),
  where("lower(s) = 'istanbul'", "caseMapping"),
  where("lower(s) = 'ångström'"),
  where("lower(s) = 'σίσυφοσ'", "caseMapping"),
  where("s LIKE '_ emoji'"),
  where("s LIKE '_'"),
  where("s ILIKE 'ISTANBUL'", "likeChar"),
  where("s ILIKE 'ｆｕｌｌ'"),
  where("length(s) = 3"),
  where("length(s) = 1"),
];

/** JSON documents: one object, one array, one string, one number, JSON null and SQL NULL. */
const JSON_CASES: Case[] = [
  value("jb"),
  value("jb -> 'a'"),
  value("jb ->> 'a'"),
  value("jb -> 'b' -> 1"),
  value("jb #> '{b,0}'"),
  value("jb ? 'a'"),
  value("js -> 'a'"),
  value("js ->> 'a'"),
  // A one-element array is not its element: '[7]' = '7' is false.
  value("jb = '7'", "json"),
  value(`jb = '"s"'`, "json"),
  value("jb IS DISTINCT FROM '7'", "json"),
  value(`jb = ANY (ARRAY['7'::jsonb, '"s"'::jsonb])`, "json"),
  value("CASE jb WHEN '7' THEN 'seven' ELSE 'other' END", "json"),
  value("jb || '[9]'::jsonb"),
  value(`jb || '{"z": 1}'::jsonb`, "json"),
  value("jb || jb", "json"),
  value(`jb || '"lit"'`, "json"),
  value("jb -> 0", "json"),
  value(`'"s"'::jsonb -> 0`, "json"),
  value("js::jsonb", "json"),
  value(`jb @> '{"a": 1}'`, "json"),
  value("jb::text", "json"),
  value("js::text", "json"),
  where("jb = '7'", "json"),
  where(`jb = '"s"'`, "json"),
  where("jb IS DISTINCT FROM '7'", "json"),
  where("jb ? 'a'"),
  rejected("jb - 'a'", "json"),
  {
    label: "a quoted document in a UNION with a jsonb column",
    sql: (t) => `SELECT id, jb AS v FROM "${t}" UNION ALL SELECT 100, '{"q": 1}'`,
    truth: (t) => `SELECT id::text AS id, v::text AS v, pg_typeof(v)::text AS ty FROM (SELECT id, jb AS v FROM "${t}" UNION ALL SELECT 100, '{"q": 1}') q`,
    gap: "json",
  },
  {
    label: "ORDER BY jb, id LIMIT 3",
    sql: (t) => `SELECT id FROM "${t}" ORDER BY jb, id LIMIT 3`,
    truth: (t) => `SELECT id::text AS id, NULL::text AS v FROM (SELECT id FROM "${t}" ORDER BY jb, id LIMIT 3) q`,
    gap: "json",
  },
];

const TYPED: Case[] = [
  // Intervals.
  value("extract(epoch from iv)", "interval"),
  value("extract(day from iv)", "interval"),
  value("iv > interval '1 day'", "interval"),
  value("iv < interval '1 month'", "interval"),
  value("iv = interval '24 hours'", "interval"),
  value("(iv * 2) = interval '2 days'", "interval"),
  value("(iv + iv) > iv", "interval"),
  value("ts + iv", "interval"),
  value("(ts - ts) = interval '0'", "interval"),
  value("(ts - interval '1 day') < ts"),
  where("iv >= interval '1 day'", "interval"),
  where("iv < interval '1 hour'", "interval"),
  // Times of day.
  value("tm"),
  value("tm::text"),
  value("tm + interval '1 hour'", "interval"),
  value("extract(hour from tm)", "interval"),
  value("tm > time '12:00'", "interval"),
  value("(tm - time '01:00') > interval '0'", "interval"),
  where("tm >= time '16:05'"),
  // Binary values.
  value("by"),
  value("length(by)", "bytea"),
  value("octet_length(by)", "bytea"),
  value("encode(by, 'hex')"),
  value("encode(by, 'base64')"),
  value("by = '\\x41ff'"),
  where("length(by) = 2", "bytea"),
  // Booleans.
  value("b"),
  value("b::text"),
  value("b::int"),
  value("NOT b"),
  value("concat('is ', b)", "arrayText"),
  // Arrays, read through expressions that give one value.
  value("array_length(a, 1)"),
  value("cardinality(ia)"),
  value("ia[1]"),
  value("ia[1] + 1"),
  value("a[2]"),
  value("array_to_string(a, ',')"),
  value("array_to_string(a, ',', '*')"),
  value("a::text", "arrayText"),
  value("ia::text", "arrayText"),
  value("1 = ANY(ia)"),
  value("'a' = ANY(a)"),
  value("array_position(ia, 5)"),
  value("array_upper(ia, 1)"),
  value("ia = ARRAY[1,2]"),
  where("ia[1] = 1"),
  where("a::text = '{a,b}'", "arrayText"),
  // Single-precision numbers.
  value("r", "real"),
  value("r::text", "real"),
  value("r * 2"),
  value("r::float8"),
  value("r = 0.1::real", "real"),
  value("r > 0.1"),
  where("r = 0.1::real", "real"),
  where("r < 1"),
];

const TEXTS = [
  "straße", "STRASSE", "😀 emoji", "İstanbul", "istanbul", "ISTANBUL", "ıstanbul", "ﬁ", "FI", "e\u0301cole", "école", "ÉCOLE", "ÅNGSTRÖM", "ångström",
  "ΣΊΣΥΦΟΣ", "σίσυφος", "ǆ", "ǅ", "ŉ", "a b", "A😀B", "日本語", "ｆｕｌｌ", "ＦＵＬＬ", "ǰ", "ß", "o'neil mc-donald", "éa ça_va",
];
const quoted = (text: string): string => `'${text.replaceAll("'", "''")}'`;

// a, b, p, i, j, big, f, g, s, d, ts, n, flag
const ROWS = [
  `0.1, 0.2, 12345678901.12345678, 7, 2, 9007199254740993, 0.1, 'NaN', 'apple', '2024-01-31', '2024-03-10 01:30:00-05', NULL, true`,
  `1.005, 0.01, 99999999999999999999.99, -7, 2, 4611686018427387903, 2.5, 'Infinity', 'Banana', '2024-02-29', '2024-11-03 01:30:00-04', 5, false`,
  `2.675, 0.005, 0.000000000000000001, 30000, 1, -4611686018427387904, -2.5, '-Infinity', 'cherry pie', '2023-12-31', '1999-12-31 23:59:59.999999+00', 0, NULL`,
  `-2.5, 1.5, 123456789012345678, 0, 3, 1, 3.5, 1e300, '', '2024-03-31', '2024-06-15 12:00:00+00', -3, true`,
  `3.5, -3.5, -0.00000001, 1, 5, 2, 0.30000000000000004, NULL, '日本 go', '0001-01-01', '2038-01-19 03:14:08+00', 10, false`,
  `0.5, 2.5, 1, 100, 7, 3, 123456.789, 5e-324, 'apple ', '2024-12-25', '2024-01-01 00:00:00+00', NULL, true`,
];

/** The exact decimal value of a number written as text, or null when it is not one. */
function decimal(text: string): string | null {
  const m = /^(-?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(text.trim());
  if (!m) return null;
  let int = m[2]!;
  let frac = m[3] ?? "";
  const exp = Number(m[4] ?? 0);
  if (exp > 0) {
    frac = frac.padEnd(exp, "0");
    int += frac.slice(0, exp);
    frac = frac.slice(exp);
  } else if (exp < 0) {
    int = int.padStart(-exp + 1, "0");
    frac = int.slice(int.length + exp) + frac;
    int = int.slice(0, int.length + exp);
  }
  int = int.replace(/^0+(?=\d)/, "");
  frac = frac.replace(/0+$/, "");
  const zero = /^0*$/.test(int) && frac === "";
  return (zero ? "" : m[1]) + int + (frac ? `.${frac}` : "");
}

/** A JSON value as text that is the same whatever the order of its members and the spacing. */
function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (value !== null && typeof value === "object") {
    const members = Object.entries(value as Record<string, unknown>).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    return `{${members.map(([k, v]) => `${JSON.stringify(k)}:${canonicalJson(v)}`).join(",")}}`;
  }
  return JSON.stringify(value);
}

/**
 * A json or jsonb answer. The server sends objects, arrays, numbers and booleans as JSON values; a document that is
 * a string arrives either plainly or as its JSON text, and JSON null as null or as the text "null". All of those are
 * taken as the same document here: what is compared is the document, not this convention.
 */
function sameDocument(server: unknown, pg: string): boolean {
  let want: string;
  try {
    want = canonicalJson(JSON.parse(pg));
  } catch {
    return false;
  }
  if (server === null || server === undefined) return want === "null";
  if (typeof server !== "string") return canonicalJson(server) === want;
  if (canonicalJson(server) === want) return true;
  try {
    return canonicalJson(JSON.parse(server)) === want;
  } catch {
    return false;
  }
}

function sameValue(server: unknown, pg: string | null | undefined, inexact: boolean, type?: string | null): boolean {
  if (pg === null || pg === undefined) return server === null || server === undefined;
  if (type === "jsonb" || type === "json") return sameDocument(server, pg);
  if (server === null || server === undefined) return false;
  if (typeof server === "boolean") return pg === String(server);
  if (typeof server === "object") return JSON.stringify(server) === pg;
  const text = String(server);
  if (typeof server === "string" && text === pg) return true;
  if ((type === "double precision" || type === "real") && text.trim() !== "") {
    // A float is the same value whatever digits it is written with: 63050394783186940 and 6.3050394783186944e+16.
    const a = Number(text);
    const b = Number(pg);
    if (a === b || (Number.isNaN(a) && Number.isNaN(b) && /^nan$/i.test(text.trim()))) return true;
  }
  const a = decimal(text);
  const b = decimal(pg);
  if (a === null || b === null) return false;
  if (a === b) return true;
  return inexact && Number(a).toPrecision(15) === Number(b).toPrecision(15);
}

interface Outcome {
  /** Status and start of the body when the server did not answer 200. */
  refused?: string;
  status: number;
  handle: string;
  offset: string;
  rows: Map<string, unknown>;
  /** Differences from Postgres, per phase. */
  problems: string[];
}

interface Setup {
  /** Runs in another database, created for the suite with this ICU locale. */
  icuLocale?: string;
  create: (table: string) => string;
  /** Rows the first answer is built from. */
  rows: (table: string) => string;
  /** One transaction of inserts and updates after the first answer. */
  changes: (table: string) => string;
}

function suite(title: string, CASES: Case[], setup: Setup): void {
  describe(title, { skip: !pgAvailable }, () => {
    /** Connection to the default test database: creates and drops the suite's own, if it has one. */
    let owner: PostgresWireClient | undefined;
    let database: string | undefined;
    let unavailable: string | undefined;
    let admin: PostgresWireClient;
    let server: TargetServer;
    const table = `lsv_${uniqueTag()}`;
    const outcomes = new Map<Case, Outcome>();

    async function pull(c: Case): Promise<void> {
      const o = outcomes.get(c)!;
      if (o.refused) return;
      for (let i = 0; i < 20; i++) {
        const res = await request(server.port, `/v1/query?${qs({ sql: c.sql(table), offset: o.offset, ...(o.handle ? { handle: o.handle } : {}) })}`, {
          timeoutMs: 30_000,
        });
        o.status = res.status;
        if (res.status !== 200) {
          o.refused = `${res.status} ${res.body.slice(0, 160)}`;
          return;
        }
        o.handle = res.headers["electric-handle"] ?? o.handle;
        o.offset = res.headers["electric-offset"] ?? o.offset;
        for (const message of messagesOf(res)) {
          const operation = message.headers?.operation;
          if (!operation) continue;
          const row = message.value as { id: unknown; v?: unknown };
          if (operation === "delete") o.rows.delete(String(row.id));
          else o.rows.set(String(row.id), row.v);
        }
        if ("electric-up-to-date" in res.headers) return;
      }
    }

    async function pullAll(): Promise<void> {
      // In batches: the server builds a limited number of new live queries at a time.
      for (let i = 0; i < CASES.length; i += 16) await Promise.all(CASES.slice(i, i + 16).map(pull));
    }

    async function compare(phase: string): Promise<void> {
      for (const c of CASES) {
        const o = outcomes.get(c)!;
        if (o.refused) continue;
        if (c.rejected) {
          o.problems.push(`${phase}: answered 200 with ${o.rows.size} rows, e.g. ${JSON.stringify([...o.rows.values()][0])}`);
          continue;
        }
        const truth = new Map((await rowsOf(admin, c.truth(table))).map((r) => [String(r.id), r]));
        const isFilter = c.label.startsWith("WHERE ");
        for (const [id, { v, ty }] of truth) {
          if (!o.rows.has(id)) o.problems.push(`${phase}: row ${id} is missing`);
          else if (!isFilter && !sameValue(o.rows.get(id), v, c.inexact === true, ty)) {
            o.problems.push(`${phase}: row ${id} is ${JSON.stringify(o.rows.get(id))}, Postgres has ${JSON.stringify(v)}`);
          }
        }
        for (const id of o.rows.keys()) if (!truth.has(id)) o.problems.push(`${phase}: row ${id} is not in Postgres' answer`);
      }
    }

    /** Waits until the server has stored everything committed so far. */
    async function applied(lsn: string): Promise<void> {
      for (const deadline = Date.now() + 20_000; Date.now() < deadline; ) {
        const rows = await rowsOf(admin, `SELECT confirmed_flush_lsn >= '${lsn}'::pg_lsn AS past FROM pg_replication_slots WHERE slot_name = '${server.slotName}'`);
        if (rows[0]?.past === "t") return sleep(300);
        await sleep(50);
      }
      throw new Error("the server did not apply the changes within 20 s");
    }

    before(async () => {
      let databaseUrl: string | undefined;
      if (setup.icuLocale) {
        owner = await openAdmin();
        database = `lsv_db_${uniqueTag()}`;
        try {
          await owner.query(`CREATE DATABASE "${database}" TEMPLATE template0 LOCALE_PROVIDER icu ICU_LOCALE '${setup.icuLocale}' LOCALE 'C'`);
        } catch (err) {
          // A Postgres built without ICU: nothing to compare with.
          unavailable = `no database with the ${setup.icuLocale} collation: ${String(err).slice(0, 200)}`;
          database = undefined;
          return;
        }
        const url = new URL(LIVE_PG_URL);
        url.pathname = `/${database}`;
        databaseUrl = url.toString();
        admin = PostgresWireClient.fromUrl(databaseUrl, false);
        await admin.connect();
      } else {
        admin = await openAdmin();
      }
      await admin.query(setup.create(table));
      await admin.query(setup.rows(table));
      server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" }, ...(databaseUrl ? { databaseUrl } : {}) });
      // Postgres' answers are read in the session settings the server uses for its own.
      await admin.query(`SET bytea_output = 'hex'; SET DateStyle = 'ISO, DMY'; SET TimeZone = 'UTC'; SET extra_float_digits = 1; SET IntervalStyle = 'iso_8601'`);

      for (const c of CASES) outcomes.set(c, { status: 0, handle: "", offset: "-1", rows: new Map(), problems: [] });
      await pullAll();
      await compare("first answer");

      // New rows, and new values in the old ones: everything now arrives through replication.
      await admin.query(`BEGIN; ${setup.changes(table)} COMMIT;`);
      const lsn = (await rowsOf(admin, `SELECT pg_current_wal_lsn() AS lsn`))[0]!.lsn!;
      await applied(lsn);
      await pullAll();
      await compare("after changes");
    });

    after(async () => {
      await server?.stop().catch(() => {});
      if (admin) {
        await server?.dropReplicationObjects(admin).catch(() => {});
        await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
        await admin.close().catch(() => {});
      }
      if (database) await owner?.query(`DROP DATABASE IF EXISTS "${database}" WITH (FORCE)`).catch(() => {});
      await owner?.close().catch(() => {});
    });

    for (const c of CASES) {
      it(c.label, c.gap ? knownGap(GAP[c.gap]) : {}, (t) => {
        if (unavailable) return t.skip(unavailable);
        const o = outcomes.get(c);
        assert.ok(o, "the case was not run");
        if (o.refused) {
          // Refusing is always allowed, as the client's mistake or the server's limit: never as a server error.
          assert.ok(o.status >= 400 && o.status < 500, `refused with ${o.refused}`);
          return;
        }
        assert.deepEqual(o.problems.slice(0, 4), [], `${o.problems.length} differences from Postgres`);
      });
    }

    it("every query the suite expects a refusal for is one Postgres rejects", async (t) => {
      if (unavailable) return t.skip(unavailable);
      const answered: string[] = [];
      for (const c of CASES.filter((c) => c.rejected)) {
        if (await rowsOf(admin, c.truth(table)).then(() => true, () => false)) answered.push(c.label);
      }
      assert.deepEqual(answered, []);
    });

    it("the server is still running", (t) => {
      if (unavailable) return t.skip(unavailable);
      assert.ok(server.alive(), `the server ended: ${server.logs().slice(-400)}`);
    });
  });
}

suite("live SQL answers are what Postgres answers", CASES, {
  create: (t) =>
    `CREATE TABLE "${t}" (id int PRIMARY KEY, a numeric, b numeric, p numeric, i int, j int, big bigint, f float8, g float8,
       s text, d date, ts timestamptz, n int, flag bool)`,
  rows: (t) => ROWS.map((row, k) => `INSERT INTO "${t}" VALUES (${k}, ${row});`).join("\n"),
  changes: (t) =>
    `${ROWS.map((row, k) => `INSERT INTO "${t}" VALUES (${1000 + k}, ${row});`).join("\n")}
     UPDATE "${t}" SET a = a + 1.1, b = b - 0.1, p = p + 0.00000001, i = i + 3, f = f * 2,
       g = CASE WHEN g = 'NaN' THEN 1.5 WHEN g IS NULL THEN 'NaN' ELSE g END,
       s = s || 'x', d = d + 7, ts = ts + interval '36 hours', n = coalesce(n, 0) + 1, flag = NOT coalesce(flag, false)
     WHERE id < 1000;`,
});

suite("live SQL text order in a database with a language collation", ORDERING, {
  icuLocale: "en-US",
  create: (t) => `CREATE TABLE "${t}" (id int PRIMARY KEY, s text)`,
  rows: (t) => `INSERT INTO "${t}" VALUES (1, 'apple'), (2, 'Banana'), (3, 'cherry'), (4, 'Zebra'), (5, 'éclair'), (6, '_x'), (7, 'apple pie'), (8, 'Apple')`,
  changes: (t) => `INSERT INTO "${t}" VALUES (9, 'Avocado'), (10, 'zucchini'), (11, 'banana'); UPDATE "${t}" SET s = 'Yam' WHERE id = 1;`,
});

suite("live SQL text functions on text beyond ASCII", TEXT, {
  create: (t) => `CREATE TABLE "${t}" (id int PRIMARY KEY, s text)`,
  rows: (t) => `INSERT INTO "${t}" VALUES ${TEXTS.map((text, k) => `(${k}, ${quoted(text)})`).join(", ")}`,
  // The same texts again as new rows, and every old row takes its neighbour's text.
  changes: (t) =>
    `INSERT INTO "${t}" VALUES ${TEXTS.map((text, k) => `(${1000 + k}, ${quoted(text)})`).join(", ")};
     ${TEXTS.map((_, k) => `UPDATE "${t}" SET s = ${quoted(TEXTS[(k + 1) % TEXTS.length]!)} WHERE id = ${k};`).join("\n")}`,
});

suite("live SQL on JSON documents", JSON_CASES, {
  create: (t) => `CREATE TABLE "${t}" (id int PRIMARY KEY, jb jsonb, js json)`,
  rows: (t) =>
    `INSERT INTO "${t}" VALUES (1, '{"a": 1, "b": [1, 2]}', '{"a": 1}'), (2, '[1, 2]', '[1, 2]'), (3, '"s"', '"s"'), (4, '7', '7'),
       (5, 'null', 'null'), (6, NULL, NULL)`,
  changes: (t) =>
    `INSERT INTO "${t}" VALUES (7, '{"a": "x", "b": []}', '{"a": "x"}'), (8, '"s"', '"t"'), (9, '[7]', '7');
     UPDATE "${t}" SET jb = '7', js = '"s"' WHERE id = 1;
     UPDATE "${t}" SET jb = '{"a": 2, "b": [3, 4]}', js = '{"a": [1]}' WHERE id = 4;`,
});

suite("live SQL on intervals, times, binary values, arrays and single-precision numbers", TYPED, {
  create: (t) => `CREATE TABLE "${t}" (id int PRIMARY KEY, iv interval, tm time, ts timestamptz, by bytea, b bool, a text[], ia int[], r real)`,
  rows: (t) =>
    `INSERT INTO "${t}" VALUES
       (1, '1 day', '16:05:00', '2024-01-01 00:00:00+00', '\\x41ff', true, '{a,b}', '{1,2}', 0.1),
       (2, '1 mon 2 days 03:04:05.5', '01:00:00.25', '2024-06-01 12:30:45.123456+00', '\\x', false, '{}', '{3}', 1e10),
       (3, '-90 minutes', '00:00:00', '1999-12-31 23:59:59+00', '\\x00', NULL, '{"a b",NULL,"c,d"}', '{NULL,5}', -0.5),
       (4, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`,
  changes: (t) =>
    `INSERT INTO "${t}" VALUES (5, '24 hours', '23:59:59.999999', '2024-02-29 12:00:00+00', '\\x0102', false, '{x}', '{5,1}', 16777217),
       (6, '30 days', '12:00:00', '2025-01-01 00:00:00+00', '\\xff', true, '{a}', '{}', 0.3);
     UPDATE "${t}" SET iv = '25 hours', tm = '16:05:01', by = '\\x41', a = '{b,a}', ia = '{2,1}', r = 0.2 WHERE id = 1;
     UPDATE "${t}" SET iv = '1 day', tm = '09:30', b = true, a = '{a,b}', ia = '{1,2}', r = 0.1 WHERE id = 4;`,
});
