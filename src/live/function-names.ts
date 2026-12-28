/**
 * The SQL functions a live query may call, by the place they are called from.
 *
 * The evaluator only meets a call when a row reaches it, so a function it lacks would go
 * unnoticed in a COALESCE or CASE branch no row takes, behind a condition that is already
 * decided, or over an empty table. The query would be accepted, answered without that
 * branch's type (`coalesce(i, div(7, 2.0)) / 2` divided as integers), and dropped by a later
 * row. The statement is therefore checked against these names when it is parsed.
 */

/**
 * Functions `evalScalarFuncCall` computes. Its `switch` statements are typed by this list: a
 * name with no case there, or a case for a name not listed here, does not compile.
 */
const SCALAR_FUNCTIONS = [
  // Without a NULL result for a NULL argument
  "coalesce",
  "nullif",
  "concat",
  "concat_ws",
  "json_build_object",
  "jsonb_build_object",
  "json_build_array",
  "jsonb_build_array",
  "num_nonnulls",
  "num_nulls",
  // Text
  "lower",
  "upper",
  "initcap",
  "length",
  "char_length",
  "character_length",
  "octet_length",
  "btrim",
  "trim",
  "ltrim",
  "rtrim",
  "substr",
  "substring",
  "left",
  "right",
  "replace",
  "split_part",
  "strpos",
  "position",
  "starts_with",
  "reverse",
  "repeat",
  "lpad",
  "rpad",
  "regexp_replace",
  // Numbers
  "abs",
  "ceil",
  "ceiling",
  "floor",
  "round",
  "trunc",
  "mod",
  "power",
  "pow",
  "sqrt",
  "sign",
  "ln",
  "log",
  "log10",
  "exp",
  // Arrays and JSON
  "cardinality",
  "array_length",
  "array_position",
  "to_json",
  "to_jsonb",
  // Date and time
  "date_part",
  "extract",
  "date_trunc",
] as const;

export type ScalarFunctionName = (typeof SCALAR_FUNCTIONS)[number];

export const SCALAR_FUNCTION_NAMES: ReadonlySet<string> = new Set(SCALAR_FUNCTIONS);

export const AGGREGATE_FUNCTION_NAMES: ReadonlySet<string> = new Set([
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

export const WINDOW_ONLY_FUNCTION_NAMES: ReadonlySet<string> = new Set([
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

/** Functions `evaluateSetReturningFunction` computes, in FROM only. */
export const SET_RETURNING_FUNCTION_NAMES: ReadonlySet<string> = new Set([
  "generate_series",
  "unnest",
]);
