/**
 * What kind of number an expression surely is in Postgres.
 *
 * Postgres picks an operator from the SQL types of its operands: `7 / 2` is 3, and `f / 2` is
 * 3.5 for a `float8` column that holds 7. Rounded to an integer, a float8 2.5 is 2 and a
 * numeric 2.5 is 3. The evaluator holds all of them as JS numbers, so it asks here. Layout slots carry the kind of their column, and names are looked up in
 * the layout the expression is evaluated against, as for its value.
 *
 * Whatever is not certain has no kind, and is calculated by its value alone.
 */

import type { A_Const, A_Expr, FuncCall, Node, SelectStmt, TypeCast, TypeName } from "libpg-query";
import type { RelationColumn } from "../types.ts";
import { extractPgString, extractQualifiedNameLast, extractStringList } from "./pg-ast.ts";
import type { EvalContext, RowLayout } from "./sql-evaluator.ts";

/** `int8` is apart from the shorter integers because its sum is a numeric. */
type Scalar = "int" | "int8" | "numeric" | "float";
export type NumberKind = Scalar | `${Scalar}[]`;
/**
 * `untyped` is a quoted constant, NULL or a parameter: it takes the type it is used with. As a
 * column it still does in an arm of a set operation, and is a text to everything else.
 */
export type ColumnKind = NumberKind | "untyped";
type Kind = ColumnKind | undefined;

/** A pair of kinds is converted to the later one. */
const CONVERSION_ORDER: readonly Scalar[] = ["int", "int8", "numeric", "float"];

const KIND_OF_TYPE = new Map<string, Scalar>([
  ["int2", "int"], ["int4", "int"], ["int8", "int8"],
  ["float4", "float"], ["float8", "float"], ["numeric", "numeric"],
]);

export function columnNumberKind(column: RelationColumn): NumberKind | undefined {
  if (column.isBuiltinType === false) return undefined;
  const kind = KIND_OF_TYPE.get(column.typeName);
  return kind && (column.dimensions ?? 0) > 0 ? `${kind}[]` : kind;
}

function castKind(type: TypeName | undefined): NumberKind | undefined {
  const names = extractStringList(type?.names);
  // A type of another schema can have the name of a built-in one.
  if (names.length > 1 && names[0] !== "pg_catalog") return undefined;
  const kind = KIND_OF_TYPE.get(names[names.length - 1] ?? "");
  return kind && type?.arrayBounds?.length ? `${kind}[]` : kind;
}

function constantKind(constant: A_Const): Kind {
  if (constant.isnull || constant.sval !== undefined) return "untyped";
  if (constant.ival !== undefined) return "int";
  if (constant.fval === undefined) return undefined;
  // An integer constant beyond int4 is parsed as a "float" too.
  const text = constant.fval.fval ?? "";
  if (/^-?[\d_]*(\.[\d_]*)?(e[+-]?[\d_]+)?$/i.test(text) && /[.e]/i.test(text)) return "numeric";
  // Not 0x80000001 and the like, which are integers too.
  if (!/^-?\d+$/.test(text)) return undefined;
  const value = BigInt(text);
  if (BigInt.asIntN(32, value) === value) return "int";
  return BigInt.asIntN(64, value) === value ? "int8" : "numeric";
}

/** The kind Postgres converts operands or branches of these kinds to. */
function commonKind(kinds: readonly Kind[]): Kind {
  let common: Kind = "untyped";
  for (const kind of kinds) {
    if (kind === undefined) return undefined;
    if (kind === "untyped" || kind === common) continue;
    if (common === "untyped") {
      common = kind;
    } else if (isScalar(kind) && isScalar(common)) {
      if (CONVERSION_ORDER.indexOf(kind) > CONVERSION_ORDER.indexOf(common)) common = kind;
    } else {
      common = arrayOf(commonKind([elementOf(kind), elementOf(common)]));
      if (common === undefined) return undefined;
    }
  }
  return common;
}

const isScalar = (kind: Kind): kind is Scalar =>
  kind !== undefined && kind !== "untyped" && !kind.endsWith("[]");
const arrayOf = (kind: Kind): Kind => (isScalar(kind) ? `${kind}[]` : undefined);
const elementOf = (kind: Kind): Kind =>
  kind?.endsWith("[]") ? (kind.slice(0, -2) as Scalar) : undefined;
const known = (kind: Kind): NumberKind | undefined => (kind === "untyped" ? undefined : kind);

const INT4_FUNCTIONS = new Set([
  "length", "char_length", "character_length", "octet_length", "position", "strpos",
  "array_length", "array_position", "cardinality", "num_nulls", "num_nonnulls", "ntile",
]);
const INT8_FUNCTIONS = new Set(["count", "row_number", "rank", "dense_rank"]);
/** Of numerics a numeric, else a float: `ceil(int4)` is a double precision. */
const FRACTIONAL_OF_NUMBER = new Set([
  "ceil", "ceiling", "floor", "round", "trunc", "sign", "sqrt", "power", "pow", "exp",
  "ln", "log", "log10",
]);
const FLOAT_FUNCTIONS = new Set(["date_part", "percent_rank", "cume_dist"]);
const fractionOf = (kind: Kind): Kind =>
  isScalar(kind) ? (kind === "numeric" ? "numeric" : "float") : undefined;

/** The name of a built-in function, or null for a function of another schema. */
function builtinName(call: FuncCall): string | null {
  const names = extractStringList(call.funcname);
  if (names.length > 1 && names[0] !== "pg_catalog") return null;
  return (names[names.length - 1] ?? "").toLowerCase();
}

function functionKind(call: FuncCall, kindOf: (node: Node | undefined) => Kind): Kind {
  const name = builtinName(call);
  if (name === null) return undefined;
  if (INT4_FUNCTIONS.has(name)) return "int";
  if (INT8_FUNCTIONS.has(name)) return "int8";
  if (FLOAT_FUNCTIONS.has(name)) return "float";
  if (name === "extract") return "numeric";
  const args = call.args ?? [];
  // With a second argument these exist for numerics only.
  if (args.length > 1 && (name === "round" || name === "trunc" || name === "log")) return "numeric";
  if (FRACTIONAL_OF_NUMBER.has(name)) return fractionOf(commonKind(args.map(kindOf)));
  switch (name) {
    case "avg": {
      // Of an interval it is an interval, so the argument has to be a number.
      const kind = kindOf(args[0]);
      return isScalar(kind) ? (kind === "float" ? "float" : "numeric") : undefined;
    }
    case "sum": {
      const kind = kindOf(args[0]);
      if (!isScalar(kind)) return undefined;
      return kind === "int" ? "int8" : kind === "int8" ? "numeric" : kind;
    }
    case "abs":
    case "min":
    case "max":
    case "first_value":
    case "last_value":
    case "nth_value":
      return known(kindOf(args[0]));
    case "lag":
    case "lead":
      return commonKind([kindOf(args[0]), args[2] ? kindOf(args[2]) : "untyped"]);
    case "mod":
      return commonKind(args.map(kindOf));
    case "array_agg":
      return arrayOf(kindOf(args[0]));
    default:
      return undefined;
  }
}

function operatorKind(expr: A_Expr, kindOf: (node: Node | undefined) => Kind): Kind {
  if (expr.kind === "AEXPR_NULLIF") {
    const left = kindOf(expr.lexpr);
    const common = commonKind([left, kindOf(expr.rexpr)]);
    // Integers of two sizes compare without a conversion, so the left one stays as it is.
    return left === "untyped" ? undefined : common === "int8" ? left : common;
  }
  if (expr.kind !== "AEXPR_OP") return undefined;
  const op = extractQualifiedNameLast(expr.name);
  if (!expr.lexpr) return "+-@~".includes(op) ? known(kindOf(expr.rexpr)) : undefined;
  if (op === "<<" || op === ">>") return known(kindOf(expr.lexpr));
  if (!["+", "-", "*", "/", "%", "&", "|", "#", "^"].includes(op)) return undefined;
  const common = commonKind([kindOf(expr.lexpr), kindOf(expr.rexpr)]);
  if (!isScalar(common)) return undefined;
  return op === "^" ? fractionOf(common) : common;
}

function columnKind(fields: readonly Node[] | undefined, layout: RowLayout): Kind {
  const name = extractPgString(fields?.[fields.length - 1]);
  if (name === null) return undefined;
  const qualifier = extractPgString(fields?.[fields.length - 2]);
  const resolved = layout.resolve(qualifier ?? undefined, name);
  if (resolved.kind !== "local" && resolved.kind !== "outer") return undefined;
  let scope: RowLayout | undefined = layout;
  for (let d = resolved.kind === "outer" ? resolved.outerDepth : 0; d > 0; d--) scope = scope?.parent;
  const slot = scope?.slots[resolved.index];
  // A name found by ignoring its case can be another column than the one Postgres reads.
  if (slot?.name !== name || (qualifier !== null && slot.tableAlias !== qualifier)) return undefined;
  return known(slot.numberKind);
}

/** Kinds of operator expressions, so that a chain of them is walked once. */
const operatorKinds = new WeakMap<A_Expr, WeakMap<RowLayout, { kind: Kind }>>();

function knownOperatorKind(expr: A_Expr, ctx: EvalContext): Kind {
  let kinds = operatorKinds.get(expr);
  if (!kinds) operatorKinds.set(expr, (kinds = new WeakMap()));
  let entry = kinds.get(ctx.layout);
  if (!entry) {
    kinds.set(ctx.layout, (entry = { kind: operatorKind(expr, (n) => kindOf(n, ctx)) }));
  }
  return entry.kind;
}

function kindOf(node: Node | undefined, ctx: EvalContext): Kind {
  if (!node) return undefined;
  const slot = ctx.sublinkSlotMap?.get(node);
  if (slot !== undefined) return known(ctx.layout.slots[slot]?.numberKind);
  const inner = (n: Node | undefined) => kindOf(n, ctx);
  if ("A_Const" in node && node.A_Const) return constantKind(node.A_Const);
  if ("ParamRef" in node) return "untyped";
  if ("ColumnRef" in node && node.ColumnRef) return columnKind(node.ColumnRef.fields, ctx.layout);
  if ("TypeCast" in node && node.TypeCast) return castKind(node.TypeCast.typeName);
  if ("A_Expr" in node && node.A_Expr) return knownOperatorKind(node.A_Expr, ctx);
  if ("FuncCall" in node && node.FuncCall) return functionKind(node.FuncCall, inner);
  if ("CaseExpr" in node && node.CaseExpr) {
    const { args, defresult } = node.CaseExpr;
    const results = (args ?? []).map((w) => ("CaseWhen" in w ? w.CaseWhen?.result : undefined));
    return commonKind([...results.map(inner), defresult ? inner(defresult) : "untyped"]);
  }
  if ("CoalesceExpr" in node) return commonKind((node.CoalesceExpr?.args ?? []).map(inner));
  if ("MinMaxExpr" in node) return commonKind((node.MinMaxExpr?.args ?? []).map(inner));
  if ("A_ArrayExpr" in node) {
    return arrayOf(commonKind((node.A_ArrayExpr?.elements ?? []).map(inner)));
  }
  if ("A_Indirection" in node && node.A_Indirection) {
    const steps = node.A_Indirection.indirection ?? [];
    const isElement = steps.length > 0 && steps.every((s) => "A_Indices" in s && !s.A_Indices?.is_slice);
    return isElement ? elementOf(inner(node.A_Indirection.arg)) : undefined;
  }
  return undefined;
}

/** The kind of an expression evaluated in `ctx`, for the slot that holds its value. */
export function numberKindOf(node: Node | undefined, ctx: EvalContext): NumberKind | undefined {
  return known(kindOf(node, ctx));
}

/** The kind of a column that a query gives. */
export function outputKindOf(node: Node, ctx: EvalContext): ColumnKind | undefined {
  return kindOf(node, ctx);
}

export function knownNumberKind(kind: ColumnKind | undefined): NumberKind | undefined {
  return known(kind);
}

/** The kind of a column that holds the values of all these expressions. */
export function commonNumberKind(nodes: readonly Node[], ctx: EvalContext): NumberKind | undefined {
  return known(commonKind(nodes.map((node) => kindOf(node, ctx))));
}

/** The kind of a column merged from two. */
export function mergedNumberKind(
  a: ColumnKind | undefined,
  b: ColumnKind | undefined
): NumberKind | undefined {
  return known(commonKind([a, b]));
}

/** The kind of the values a set-returning function gives. */
export function rowFunctionNumberKind(
  call: FuncCall,
  ctx: EvalContext
): NumberKind | undefined {
  const name = builtinName(call);
  const args = call.args ?? [];
  if (name === "generate_series") return commonNumberKind(args, ctx);
  return name === "unnest" ? known(elementOf(numberKindOf(args[0], ctx))) : undefined;
}

/** The kind of the value a subquery stands for in an expression. */
export function sublinkNumberKind(
  type: string | undefined,
  column: ColumnKind | undefined
): NumberKind | undefined {
  if (type === "EXPR_SUBLINK") return known(column);
  return type === "ARRAY_SUBLINK" ? known(arrayOf(column)) : undefined;
}

/** Whether a division, evaluated in `ctx`, is surely one of floats or numerics. */
export function dividesFractions(division: A_Expr, ctx: EvalContext): boolean {
  const kind = knownOperatorKind(division, ctx);
  return kind === "numeric" || kind === "float";
}

type Rounding = (n: number) => number;

const INTEGER_TYPES = new Set(["int2", "int4", "int8", "int", "integer", "smallint", "bigint", "oid"]);

function castsToInteger(cast: TypeCast): boolean {
  return INTEGER_TYPES.has(extractQualifiedNameLast(cast.typeName?.names).toLowerCase());
}

function roundingForKind(kind: Kind): Rounding {
  const scalar = elementOf(kind) ?? kind;
  return scalar === "float" ? roundHalfToEven : scalar === "numeric" ? roundHalfAwayFromZero : Math.round;
}

/** Found once for each cast or call, as they are evaluated for every row. */
const roundings = new WeakMap<TypeCast | FuncCall, WeakMap<RowLayout, Rounding | Rounding[]>>();

function cachedRounding<T extends Rounding | Rounding[]>(
  key: TypeCast | FuncCall,
  ctx: EvalContext,
  find: () => T
): T {
  let byLayout = roundings.get(key);
  if (!byLayout) roundings.set(key, (byLayout = new WeakMap()));
  let rounding = byLayout.get(ctx.layout) as T | undefined;
  if (!rounding) byLayout.set(ctx.layout, (rounding = find()));
  return rounding;
}

/**
 * How Postgres rounds the value of a cast to an integer: one way for each element of
 * `ARRAY[...]::int[]`, whose elements are cast each by its own type.
 */
export function roundingOfCast(cast: TypeCast, ctx: EvalContext): Rounding | Rounding[] | undefined {
  if (!castsToInteger(cast)) return undefined;
  return cachedRounding(cast, ctx, () => {
    const arg = cast.arg;
    return arg && "A_ArrayExpr" in arg
      ? (arg.A_ArrayExpr?.elements ?? []).map((element) => roundingForKind(kindOf(element, ctx)))
      : roundingForKind(kindOf(arg, ctx));
  });
}

/** How Postgres rounds in `round(x)`. */
export function roundingOfCall(call: FuncCall, ctx: EvalContext): Rounding {
  return cachedRounding(call, ctx, () => roundingForKind(kindOf(call.args?.[0], ctx)));
}

function roundHalfToEven(n: number): number {
  const rounded = Math.round(n);
  return Math.abs(n % 1) === 0.5 && rounded % 2 !== 0 ? rounded - 1 : rounded;
}

function roundHalfAwayFromZero(n: number): number {
  return Math.sign(n) * Math.round(Math.abs(n));
}

/**
 * Part of the identity of stored state whose values depend on the kinds of numbers. Before it
 * was there, floats that held whole numbers were divided as integers and every half was
 * rounded up, so such state has to be rebuilt.
 */
export const NUMBER_KINDS_SIGNATURE = "number-kinds-1";

export function dependsOnNumberKinds(node: SelectStmt | Node | readonly Node[] | null | undefined): boolean {
  if (!node || typeof node !== "object") return false;
  if ("A_Expr" in node && node.A_Expr && extractQualifiedNameLast(node.A_Expr.name) === "/") return true;
  if ("FuncCall" in node && node.FuncCall) {
    if (extractQualifiedNameLast(node.FuncCall.funcname).toLowerCase() === "round") return true;
  }
  if ("TypeCast" in node && node.TypeCast) {
    const { arg } = node.TypeCast;
    const isWhole =
      arg &&
      (("A_Const" in arg && arg.A_Const?.fval === undefined) ||
        ("FuncCall" in arg && extractQualifiedNameLast(arg.FuncCall?.funcname) === "count"));
    if (!isWhole && castsToInteger(node.TypeCast)) return true;
  }
  return Object.values(node).some((child) => dependsOnNumberKinds(child as Node));
}
