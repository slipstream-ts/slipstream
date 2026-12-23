/**
 * PostgreSQL-faithful 3-valued SQL WHERE evaluator, column dependency analyzer,
 * subquery membership evaluator, and O(1) conjunctive equality extractor for Shape routing.
 */

import { JSON_NULL, coerceTypedValue, parsePgArrayLiteral } from "../pg/oids.ts";
import type { RelationColumn, RelationInfo, RowData } from "../types.ts";
import { SqlSyntaxError } from "./lexer.ts";
import { chargeBuiltValue, checkValueSize } from "../live/eval-limits.ts";
import { getOwn, hasOwn } from "../own-keys.ts";
import { pgJsonbContains } from "./jsonb.ts";
import { PgNumeric, asciiLower, compareCodePoints, compareFloat } from "./numeric.ts";
import {
  parseWhereClauseWithSubqueries,
  type SubquerySpec,
  type WhereAst,
} from "./parser.ts";
import {
  arithmeticDynamic,
  arithmeticTyped,
  arrayElementInfo,
  coerceArrayElements,
  isArrayNode,
  isCanonicalTextType,
  isRowText,
  canonicalRoutingKey,
  castArrayTyped,
  readUnknownArray,
  subqueryDependencyKey,
  subqueryKeyPlans,
  subqueryNumberKey,
  type SubqueryKeyPlan,
  rowFieldDomains,
  rowFieldArrayElems,
  rowFieldEnums,
  type ArrayElemInfo,
  castTyped,
  coerceResult,
  comparesAsBpchar,
  compareTyped,
  dynamicNumberDomain,
  findCollationProblems,
  findTypeProblems,
  lowerFor,
  nodeInfo,
  pgText,
  referencesColumn,
  sqlTypeOfPgType,
  readTypedColumn,
  toFloatValue,
  trimBpcharText,
  trimBpcharValue,
  upperFor,
  type PgEnumType,
  type SqlType,
} from "./typing.ts";

export type SubqueryValueSets = ReadonlyMap<number, ReadonlySet<string>>;

export interface CompiledWhereFilter {
  readonly sql: string;
  readonly ast: WhereAst;
  readonly params?: Record<string, unknown>;
  readonly subqueries: readonly SubquerySpec[];
  readonly referencedColumns: ReadonlySet<string>;
  evaluate(
    row: RowData,
    relation?: RelationInfo,
    subqueryValues?: SubqueryValueSets
  ): boolean;
  /**
   * Top-level `col = constant` pairs for O(1) routing. With `relation`, each value is put in the
   * exact text form Postgres prints for that column type, and pairs on types without a single
   * canonical form (numeric, timestamps, ...) are left out.
   */
  extractStaticEqualities(relation?: RelationInfo): ReadonlyMap<string, string>;
  /** Reasons this clause can't be evaluated faithfully for `relation` (collation); empty if fine. */
  collationProblems(relation: RelationInfo): string[];
  /**
   * Reasons this clause can't be evaluated faithfully for `relation` because of how it uses
   * date/time, interval, uuid, enum, bytea or JSON values; empty if fine.
   */
  typeProblems(relation: RelationInfo, options?: { restored?: boolean }): string[];
}

const PG_CAST_ALIASES: Record<string, string> = {
  integer: "int4",
  int: "int4",
  int4: "int4",
  smallint: "int2",
  int2: "int2",
  bigint: "int8",
  int8: "int8",
  real: "float4",
  float4: "float4",
  double: "float8",
  float8: "float8",
  decimal: "numeric",
  numeric: "numeric",
  boolean: "bool",
  bool: "bool",
  varchar: "varchar",
  char: "bpchar",
  bpchar: "bpchar",
  text: "text",
  uuid: "uuid",
  json: "json",
  jsonb: "jsonb",
};

/**
 * Encodes a scalar or composite subquery key into Electric's canonical namespaced representation:
 * - `null` -> `"NULL"`
 * - scalar -> `"v:" + canonicalIndexString(val)`
 * - tuple `[a, b]` -> `JSON.stringify([namespaceSubqueryScalar(a), namespaceSubqueryScalar(b)])`
 */
export function namespaceSubqueryScalar(val: unknown): string {
  if (val === null || val === undefined) return "NULL";
  return `v:${canonicalIndexString(val)}`;
}

export function encodeSubqueryTupleKey(values: unknown[]): string {
  if (values.length === 1) {
    return namespaceSubqueryScalar(values[0]);
  }
  return JSON.stringify(values.map(namespaceSubqueryScalar));
}

/**
 * Dependency shapes key their values by the raw text Postgres printed for the dependency
 * column (`1.50`, `0.1`, `1e+15`, `1000000000000000`), which may be another type than this
 * side. So a number here is tried in each form that type's text could take: as Postgres prints
 * this side's type (a real 0.1 is held as 0.10000000149011612), as an integer when integral,
 * as before this PR (`String(v)`), and for a numeric with trailing fractional zeros removed.
 */
function subqueryKeyMatches(
  set: ReadonlySet<string>,
  vals: unknown[],
  nodes: WhereAst[],
  colMap: Map<string, RelationColumn> | undefined,
  subquery?: SubquerySpec
): boolean {
  const { exprTypes, plans } = subqueryTypedPlans(nodes, colMap, subquery);
  if (plans) return typedSubqueryKeyMatches(set, vals, exprTypes, plans);
  if (set.has(encodeSubqueryTupleKey(vals))) return true;
  const options = vals.map((v, i) => subqueryKeyForms(v, nodes[i]!, colMap));
  if (options.every((o) => o.length === 1)) return false;
  let combos = 1;
  for (const o of options) combos *= o.length;
  if (combos > 256) return subqueryKeyScan(set, options);
  const pick: unknown[] = new Array(vals.length);
  const search = (i: number): boolean => {
    if (i === vals.length) return set.has(encodeSubqueryTupleKey(pick));
    for (const form of options[i]!) {
      pick[i] = form;
      if (search(i + 1)) return true;
    }
    return false;
  };
  return search(0);
}

/** The key plans of `nodes IN (SELECT ...)`, when its two sides can be compared by type. */
function subqueryTypedPlans(
  nodes: WhereAst[],
  colMap: Map<string, RelationColumn> | undefined,
  subquery: SubquerySpec | undefined
): { exprTypes: SqlType[]; plans: SubqueryKeyPlan[] | undefined } {
  const exprTypes = nodes.map((node) => nodeInfo(node, colMap).type);
  // A cast whose target was not recorded can't be followed: match by text forms.
  const castsKnown = !subquery?.hasCasts || subquery.columnCasts !== undefined;
  const plans = castsKnown
    ? subqueryKeyPlans(exprTypes, subquery?.columnTypes, subquery?.columnCasts, PG_CAST_ALIASES)
    : undefined;
  return { exprTypes, plans };
}

/** Whether `plans` change any key: without a number domain the raw texts are compared. */
function plansNormalize(plans: SubqueryKeyPlan[] | undefined): plans is SubqueryKeyPlan[] {
  return plans !== undefined && plans.some((p) => p.domain !== undefined);
}

/** The key of this side's values in the comparison domains of `plans`. */
function typedSubqueryRowKey(vals: unknown[], exprTypes: SqlType[], plans: SubqueryKeyPlan[]): string {
  const parts = vals.map((v, i) => {
    const plan = plans[i]!;
    if (plan.domain === undefined) return namespaceSubqueryScalar(v);
    // An untyped value takes the type it is compared with.
    const from = exprTypes[i] === "unknown" ? plan.castType ?? plan.colType : exprTypes[i]!;
    const key = subqueryNumberKey(plan.domain, v, from);
    return key === null ? namespaceSubqueryScalar(v) : `v:${key}`;
  });
  return parts.length === 1 ? parts[0]! : JSON.stringify(parts);
}

/** A dependency key (raw column text) in the comparison domains of `plans`. */
function normalizeDependencyKey(key: string, plans: SubqueryKeyPlan[]): string {
  const normalize = (part: unknown, i: number): unknown => {
    const plan = plans[i]!;
    if (plan.domain === undefined || typeof part !== "string" || !part.startsWith("v:")) return part;
    const typed = subqueryDependencyKey(plan, part.slice(2));
    return typed === null ? part : `v:${typed}`;
  };
  if (plans.length === 1) return normalize(key, 0) as string;
  let parts: unknown;
  try {
    parts = JSON.parse(key);
  } catch {
    parts = null;
  }
  return Array.isArray(parts) && parts.length === plans.length
    ? JSON.stringify(parts.map(normalize))
    : key;
}

type InSubqueryAst = Extract<WhereAst, { kind: "in_subquery" }>;

function inSubqueryNodes(ast: InSubqueryAst): WhereAst[] {
  return ast.expr.kind === "row_tuple" ? ast.expr.elements : [ast.expr];
}

/**
 * Membership with the dependency column types known: both sides are brought to the type
 * Postgres compares them in. A real 1e-05 is not the float8 1e-05 although both print the
 * same, and numeric 1.5 is 1.50. A cast on the SELECT target is applied to the dependency
 * value first: `f IN (SELECT r::float8 ...)` compares f with the widened real.
 */
function typedSubqueryKeyMatches(
  set: ReadonlySet<string>,
  vals: unknown[],
  exprTypes: SqlType[],
  plans: SubqueryKeyPlan[]
): boolean {
  if (!plansNormalize(plans)) return set.has(encodeSubqueryTupleKey(vals));
  return normalizedKeySet(set, plans).has(typedSubqueryRowKey(vals, exprTypes, plans));
}

const normalizedKeySets = new WeakMap<
  ReadonlySet<string>,
  Map<string, { size: number; keys: Set<string> }>
>();

/**
 * The dependency keys with each number brought to its comparison domain, built once per
 * dependency set (the sets are replaced, not mutated, when a dependency changes).
 */
function normalizedKeySet(set: ReadonlySet<string>, plans: SubqueryKeyPlan[]): Set<string> {
  const signature = plans
    .map((p) => (p.domain ? `${p.domain}:${p.colType}${p.castType ? `>${p.castType}` : ""}` : ""))
    .join("|");
  let bySignature = normalizedKeySets.get(set);
  if (!bySignature) {
    bySignature = new Map();
    normalizedKeySets.set(set, bySignature);
  }
  const cached = bySignature.get(signature);
  if (cached && cached.size === set.size) return cached.keys;
  const keys = new Set<string>();
  for (const key of set) keys.add(normalizeDependencyKey(key, plans));
  bySignature.set(signature, { size: set.size, keys });
  return keys;
}

interface TupleKeyIndex {
  size: number;
  tuples: string[][];
  /** Per position: element key (`v:...`) -> ids of the tuples that have it there. */
  positions: Map<string, number[]>[];
}

const tupleKeyIndexes = new WeakMap<ReadonlySet<string>, TupleKeyIndex>();

/** Builds (once per dependency set) a per-position index of its composite keys. */
function tupleKeyIndex(set: ReadonlySet<string>, width: number): TupleKeyIndex {
  const cached = tupleKeyIndexes.get(set);
  if (cached && cached.size === set.size && cached.positions.length === width) return cached;
  const index: TupleKeyIndex = {
    size: set.size,
    tuples: [],
    positions: Array.from({ length: width }, () => new Map<string, number[]>()),
  };
  for (const key of set) {
    if (!key.startsWith("[")) continue;
    let parts: unknown;
    try {
      parts = JSON.parse(key);
    } catch {
      continue;
    }
    if (!Array.isArray(parts) || parts.length !== width) continue;
    const id = index.tuples.length;
    index.tuples.push(parts as string[]);
    parts.forEach((p, i) => {
      const m = index.positions[i]!;
      const ids = m.get(p as string);
      if (ids) ids.push(id);
      else m.set(p as string, [id]);
    });
  }
  tupleKeyIndexes.set(set, index);
  return index;
}

/**
 * Too many form combinations to try one by one: look the candidates up per position in an
 * index of the dependency keys, starting from the most selective position.
 */
function subqueryKeyScan(set: ReadonlySet<string>, options: unknown[][]): boolean {
  const index = tupleKeyIndex(set, options.length);
  const wanted = options.map((forms) => new Set(forms.map(namespaceSubqueryScalar)));
  let best: number[] | null = null;
  for (let i = 0; i < wanted.length; i++) {
    // Posting lists can hold every tuple, so they are concatenated, never spread into push().
    let ids: number[] = [];
    for (const w of wanted[i]!) {
      const hit = index.positions[i]!.get(w);
      if (hit) ids = ids.length === 0 ? hit : ids.concat(hit);
    }
    if (ids.length === 0) return false;
    if (best === null || ids.length < best.length) best = ids;
  }
  return (best ?? []).some((id) => index.tuples[id]!.every((p, i) => wanted[i]!.has(p)));
}

/** An array as Postgres prints it (array_out): `{a,"b c",NULL}`, elements quoted when needed. */
export function pgArrayText(arr: readonly unknown[], elemType: SqlType): string {
  const parts = arr.map((el) => {
    if (el === null || el === undefined) return "NULL";
    if (Array.isArray(el)) return pgArrayText(el, elemType);
    const text = pgText(el, elemType);
    const quote = text === "" || /^null$/i.test(text) || /[ \t\n\r\v\f{}",\\]/.test(text);
    return quote ? `"${text.replace(/(["\\])/g, "\\$1")}"` : text;
  });
  return `{${parts.join(",")}}`;
}

function castToText(v: unknown, type: SqlType): string {
  if (typeof v === "boolean") return v ? "true" : "false";
  return pgText(v, type);
}

function subqueryKeyForms(
  v: unknown,
  node: WhereAst,
  colMap: Map<string, RelationColumn> | undefined
): unknown[] {
  if (v instanceof PgNumeric) {
    if (!v.isFinite || v.scale === 0) return [v];
    const trimmed = v.toString().replace(/\.?0+$/, "");
    return trimmed === v.toString() ? [v] : [v, trimmed];
  }
  if (typeof v !== "number") return [v];
  const forms = new Set<string>([String(v)]);
  const type = nodeInfo(node, colMap).type;
  if (type === "float4" || type === "float8") forms.add(pgText(v, type));
  if (Number.isInteger(v) && !Object.is(v, -0)) forms.add(BigInt(v).toString());
  return [...forms];
}

export function compileWhereClause(
  whereSql: string,
  params?: Record<string, unknown>
): CompiledWhereFilter {
  const { ast, subqueries } = parseWhereClauseWithSubqueries(whereSql);
  const missing = new Set<number>();
  collectMissingParams(ast, params, missing);
  if (missing.size > 0) {
    // Postgres can't run the snapshot query without it, and binding NULL instead would
    // silently create a shape that never matches anything.
    throw new SqlSyntaxError("parameter $" + Math.min(...missing) + " was not provided", 0);
  }
  checkCharLengths(ast);
  return buildWhereFilter(whereSql, ast, subqueries, params);
}

/** Largest n of char(n) Postgres accepts. */
const MAX_BPCHAR_LENGTH = 10485760;

/**
 * Refuses casts to char(n) whose padded value would be over the value size limit: each
 * evaluated row builds the padding, and shape filters run on the shared event loop.
 */
function checkCharLengths(ast: WhereAst): void {
  const visit = (node: unknown): void => {
    if (Array.isArray(node)) {
      for (const n of node) visit(n);
      return;
    }
    if (!node || typeof node !== "object") return;
    const cast = node as { kind?: unknown; charLength?: unknown };
    if (cast.kind === "cast" && typeof cast.charLength === "number") {
      if (cast.charLength > MAX_BPCHAR_LENGTH) {
        throw new SqlSyntaxError(`length for type character cannot exceed ${MAX_BPCHAR_LENGTH}`, 0);
      }
      checkValueSize(cast.charLength, "a cast to char(n)");
    }
    for (const v of Object.values(node)) {
      if (v && typeof v === "object") visit(v);
    }
  };
  visit(ast);
}

/** The same filter over a rewritten AST (constants replaced by their canonical form). */
export function withWhereAst(filter: CompiledWhereFilter, ast: WhereAst): CompiledWhereFilter {
  return ast === filter.ast
    ? filter
    : buildWhereFilter(filter.sql, ast, filter.subqueries, filter.params);
}

/** Value of a column-free expression, as the evaluator computes it. */
export function evaluateConstant(
  ast: WhereAst,
  params: Record<string, unknown> | undefined,
  relation?: RelationInfo
): unknown {
  return evalExpr(ast, {}, params, relation ? buildColumnMap(relation) : undefined);
}

function collectMissingParams(
  ast: WhereAst,
  params: Record<string, unknown> | undefined,
  out: Set<number>
): void {
  const visit = (node: WhereAst): void => {
    switch (node.kind) {
      case "param":
        if (!params || !(String(node.index) in params || "$" + node.index in params)) {
          out.add(node.index);
        }
        return;
      case "row_tuple":
      case "array":
        node.elements.forEach(visit);
        return;
      case "unary":
      case "is":
      case "cast":
        visit(node.expr);
        return;
      case "binary":
      case "is_distinct":
      case "quantified":
        visit(node.left);
        visit(node.right);
        return;
      case "in":
        visit(node.expr);
        node.list.forEach(visit);
        return;
      case "in_subquery":
        visit(node.expr);
        if (node.subquery.whereAst) visit(node.subquery.whereAst);
        return;
      case "between":
        visit(node.expr);
        visit(node.low);
        visit(node.high);
        return;
      case "like":
        visit(node.expr);
        visit(node.pattern);
        return;
      case "call":
        node.args.forEach(visit);
        return;
      default:
        return;
    }
  };
  visit(ast);
}

function buildWhereFilter(
  whereSql: string,
  ast: WhereAst,
  subqueries: readonly SubquerySpec[],
  params: Record<string, unknown> | undefined
): CompiledWhereFilter {
  const referencedColumns = new Set<string>();
  collectColumns(ast, referencedColumns);
  let precompiled: PrecompiledWhereContext | null | undefined;

  let cachedEqualities: Map<string, string> | null = null;
  const typedEqualities = new WeakMap<RelationInfo, Map<string, string>>();

  return {
    sql: whereSql,
    ast,
    params,
    subqueries,
    referencedColumns,
    evaluate(
      row: RowData,
      relation?: RelationInfo,
      subqueryValues?: SubqueryValueSets
    ): boolean {
      if (precompiled === undefined) {
        precompiled = precompileWhereAst(ast, params);
      }
      const colMap = relation ? buildColumnMap(relation) : undefined;
      const result = evalExpr(
        ast,
        row,
        params,
        colMap,
        subqueryValues,
        precompiled ?? undefined
      );
      return toSqlTriBool(result) === true;
    },
    extractStaticEqualities(relation?: RelationInfo): ReadonlyMap<string, string> {
      if (relation) {
        let typed = typedEqualities.get(relation);
        if (!typed) {
          typed = new Map<string, string>();
          collectConjunctiveEqualities(ast, params, typed, buildColumnMap(relation));
          typedEqualities.set(relation, typed);
        }
        return typed;
      }
      if (!cachedEqualities) {
        cachedEqualities = new Map<string, string>();
        collectConjunctiveEqualities(ast, params, cachedEqualities);
      }
      return cachedEqualities;
    },
    collationProblems(relation: RelationInfo): string[] {
      return findCollationProblems(ast, relation, (index) => resolveParam(params, index));
    },
    typeProblems(relation: RelationInfo, options?: { restored?: boolean }): string[] {
      return findTypeProblems(ast, relation, options);
    },
  };
}

export function evalAstTriBool(
  ast: WhereAst,
  row: RowData,
  params?: Record<string, unknown>,
  relation?: RelationInfo,
  subqueryValues?: SubqueryValueSets
): boolean | null {
  const colMap = relation ? buildColumnMap(relation) : undefined;
  return toSqlTriBool(evalExpr(ast, row, params, colMap, subqueryValues));
}

const relationColumnMapCache = new WeakMap<
  RelationInfo,
  Map<string, RelationColumn>
>();

function buildColumnMap(rel: RelationInfo): Map<string, RelationColumn> {
  let map = relationColumnMapCache.get(rel);
  if (!map) {
    map = new Map<string, RelationColumn>();
    for (const col of rel.columns) {
      map.set(col.name, col);
    }
    relationColumnMapCache.set(rel, map);
  }
  return map;
}

function collectColumns(ast: WhereAst, out: Set<string>): void {
  switch (ast.kind) {
    case "column":
      out.add(ast.name);
      break;
    case "row_tuple":
    case "array":
      for (const el of ast.elements) collectColumns(el, out);
      break;
    case "unary":
    case "is":
    case "cast":
      collectColumns(ast.expr, out);
      break;
    case "binary":
    case "is_distinct":
    case "quantified":
      collectColumns(ast.left, out);
      collectColumns(ast.right, out);
      break;
    case "in":
      collectColumns(ast.expr, out);
      for (const item of ast.list) collectColumns(item, out);
      break;
    case "in_subquery":
      collectColumns(ast.expr, out);
      break;
    case "between":
      collectColumns(ast.expr, out);
      collectColumns(ast.low, out);
      collectColumns(ast.high, out);
      break;
    case "like":
      collectColumns(ast.expr, out);
      collectColumns(ast.pattern, out);
      break;
    case "call":
      for (const arg of ast.args) collectColumns(arg, out);
      break;
    case "literal":
    case "param":
    case "const":
      break;
  }
}

/**
 * Extracts top-level `AND`-connected `col = constant_or_param` pairs so `ShapeManager`
 * can route incoming WAL mutations in O(1) hash lookups instead of O(N) shape scans.
 */
function collectConjunctiveEqualities(
  ast: WhereAst,
  params: Record<string, unknown> | undefined,
  out: Map<string, string>,
  colMap?: Map<string, RelationColumn>
): void {
  if (ast.kind === "binary" && ast.op === "AND") {
    collectConjunctiveEqualities(ast.left, params, out, colMap);
    collectConjunctiveEqualities(ast.right, params, out, colMap);
    return;
  }

  if (ast.kind === "binary" && ast.op === "=") {
    const pair = colMap
      ? matchTypedColAndConst(ast, ast.left, ast.right, params, colMap) ??
        matchTypedColAndConst(ast, ast.right, ast.left, params, colMap)
      : matchColAndConst(ast.left, ast.right, params) ??
        matchColAndConst(ast.right, ast.left, params);
    if (pair && !out.has(pair.col)) {
      out.set(pair.col, pair.val);
    }
  }
}

function unwrapCast(node: WhereAst): WhereAst {
  return node.kind === "cast" ? unwrapCast(node.expr) : node;
}

/**
 * Routing pair for `col = value` when column types are known. Only a bare column compared in
 * its own type can be routed by one stored key: `n::int = 2` is true for n = 1.5, and
 * `b = 9007199254740993e0::float8` compares b as float8, so it is true for two int8 values.
 * The value side is evaluated with the evaluator's own casts, so the key is the value that
 * Postgres compares against.
 */
function matchTypedColAndConst(
  eq: WhereAst,
  colSide: WhereAst,
  valSide: WhereAst,
  params: Record<string, unknown> | undefined,
  colMap: Map<string, RelationColumn>
): { col: string; val: string } | null {
  if (colSide.kind !== "column" || referencesColumn(valSide)) return null;
  const meta = colMap.get(colSide.name);
  if (!meta) return null;
  const colType = nodeInfo(colSide, colMap).type;
  const domain = nodeInfo(eq, colMap).domain;
  // An integer column compared as numeric is still exact: only an integral value can match.
  if (domain !== colType && !(colType === "int" && domain === "numeric")) return null;
  let value: unknown;
  try {
    value = evalExpr(valSide, {}, params, colMap);
  } catch {
    return null;
  }
  if (value === null || value === undefined) return null;
  if (typeof value === "object" && !(value instanceof PgNumeric)) return null;
  const key = canonicalRoutingKey(value, meta);
  return key === null ? null : { col: colSide.name, val: key };
}

function matchColAndConst(
  colSide: WhereAst,
  valSide: WhereAst,
  params: Record<string, unknown> | undefined
): { col: string; val: string } | null {
  const c = unwrapCast(colSide);
  if (c.kind !== "column") return null;

  const v = unwrapCast(valSide);
  let raw: unknown;
  if (v.kind === "literal" && v.value !== null) {
    raw = v.value;
  } else if (v.kind === "param") {
    const bound = resolveParam(params, v.index);
    if (bound === null || bound === undefined || typeof bound === "object") return null;
    raw = bound;
  } else {
    return null;
  }
  return { col: c.name, val: canonicalIndexString(raw) };
}

export function canonicalIndexString(val: unknown): string {
  if (typeof val === "boolean") return val ? "true" : "false";
  if (val === "t") return "true";
  if (val === "f") return "false";
  return String(val);
}

function resolveParam(
  params: Record<string, unknown> | undefined,
  index: number
): unknown {
  if (!params) return null;
  if (String(index) in params) return params[String(index)];
  if (`$${index}` in params) return params[`$${index}`];
  return null;
}

function toSqlTriBool(val: unknown): boolean | null {
  if (val === null || val === undefined) return null;
  if (typeof val === "boolean") return val;
  if (typeof val === "string") {
    const s = val.trim().toLowerCase();
    if (s === "t" || s === "true" || s === "1") return true;
    if (s === "f" || s === "false" || s === "0") return false;
  }
  if (typeof val === "number") return val !== 0;
  return Boolean(val);
}

interface PrecompiledInList {
  hasNull: boolean;
  nonNullValues: unknown[];
  nonNullIndexes: number[];
  allStringsSet: Set<string> | null;
  allNumbersSet: Set<number> | null;
}

interface PrecompiledQuantified {
  isNull: boolean;
  isEmpty: boolean;
  hasNull: boolean;
  nonNullValues: unknown[];
  allStringsSet: Set<string> | null;
  allNumbersSet: Set<number> | null;
}

interface PrecompiledWhereContext {
  likeRegexByNode?: Map<WhereAst, LikeMatcher | "NULL">;
  inListByNode?: Map<WhereAst, PrecompiledInList>;
  quantifiedByNode?: Map<WhereAst, PrecompiledQuantified>;
}

const EMPTY_STATIC_ROW: RowData = Object.freeze({});

function isStaticAst(ast: WhereAst): boolean {
  switch (ast.kind) {
    case "literal":
    case "param":
      return true;
    case "unary":
      return isStaticAst(ast.expr);
    case "array":
      return ast.elements.every(isStaticAst);
    case "cast": {
      if (ast.isArray) return isStaticAst(ast.expr);
      const pgType = PG_CAST_ALIASES[ast.targetType] ?? ast.targetType;
      if (sqlTypeOfPgType(pgType) === "other") return false;
      return isStaticAst(ast.expr);
    }
    default:
      return false;
  }
}

function precompileWhereAst(
  root: WhereAst,
  params: Record<string, unknown> | undefined
): PrecompiledWhereContext | null {
  let likeRegexByNode: Map<WhereAst, LikeMatcher | "NULL"> | undefined;
  let inListByNode: Map<WhereAst, PrecompiledInList> | undefined;
  let quantifiedByNode: Map<WhereAst, PrecompiledQuantified> | undefined;

  const visit = (ast: WhereAst): void => {
    switch (ast.kind) {
      case "row_tuple":
      case "array":
        for (const el of ast.elements) visit(el);
        break;
      case "unary":
      case "is":
      case "cast":
        visit(ast.expr);
        break;
      case "binary":
      case "is_distinct":
        visit(ast.left);
        visit(ast.right);
        break;
      case "quantified": {
        visit(ast.left);
        visit(ast.right);
        if (isStaticAst(ast.right)) {
          try {
            const rightRaw = evalExpr(
              ast.right,
              EMPTY_STATIC_ROW,
              params,
              undefined
            );
            if (rightRaw === null || rightRaw === undefined) {
              (quantifiedByNode ??= new Map()).set(ast, {
                isNull: true,
                isEmpty: false,
                hasNull: false,
                nonNullValues: [],
                allStringsSet: null,
                allNumbersSet: null,
              });
            } else {
              const arr = (
                Array.isArray(rightRaw)
                  ? rightRaw
                  : typeof rightRaw === "string"
                    ? parsePgArrayLiteral(rightRaw)
                    : [rightRaw]
              ).flat(Infinity);
              let hasNull = false;
              const nonNullValues: unknown[] = [];
              let allStrings = true;
              let allNumbers = true;
              for (let i = 0; i < arr.length; i++) {
                const el = arr[i];
                if (el === null || el === undefined) {
                  hasNull = true;
                } else {
                  nonNullValues.push(el);
                  if (typeof el !== "string") allStrings = false;
                  if (typeof el !== "number" || Number.isNaN(el)) {
                    allNumbers = false;
                  }
                }
              }
              (quantifiedByNode ??= new Map()).set(ast, {
                isNull: false,
                isEmpty: arr.length === 0,
                hasNull,
                nonNullValues,
                allStringsSet:
                  allStrings && nonNullValues.length > 0
                    ? new Set(nonNullValues as string[])
                    : null,
                allNumbersSet:
                  allNumbers && nonNullValues.length > 0
                    ? new Set(nonNullValues as number[])
                    : null,
              });
            }
          } catch {
            // Defer runtime error handling to standard typed evaluation
          }
        }
        break;
      }
      case "between":
        visit(ast.expr);
        visit(ast.low);
        visit(ast.high);
        break;
      case "in_subquery":
        visit(ast.expr);
        break;
      case "in": {
        visit(ast.expr);
        let allStatic = true;
        for (const item of ast.list) {
          visit(item);
          if (!isStaticAst(item)) allStatic = false;
        }
        if (allStatic) {
          try {
            let hasNull = false;
            const nonNullValues: unknown[] = [];
            const nonNullIndexes: number[] = [];
            let allStrings = true;
            let allNumbers = true;
            for (let idx = 0; idx < ast.list.length; idx++) {
              const val = evalExpr(ast.list[idx]!, EMPTY_STATIC_ROW, params, undefined);
              if (val === null || val === undefined) {
                hasNull = true;
              } else {
                nonNullValues.push(val);
                nonNullIndexes.push(idx);
                if (typeof val !== "string") allStrings = false;
                if (typeof val !== "number" || Number.isNaN(val)) {
                  allNumbers = false;
                }
              }
            }
            (inListByNode ??= new Map()).set(ast, {
              hasNull,
              nonNullValues,
              nonNullIndexes,
              allStringsSet:
                allStrings && nonNullValues.length > 0
                  ? new Set(nonNullValues as string[])
                  : null,
              allNumbersSet:
                allNumbers && nonNullValues.length > 0
                  ? new Set(nonNullValues as number[])
                  : null,
            });
          } catch {
            // Defer runtime error handling to standard typed evaluation / validation
          }
        }
        break;
      }
      case "like": {
        visit(ast.expr);
        visit(ast.pattern);
        if (isStaticAst(ast.pattern)) {
          try {
            const pat = evalExpr(
              ast.pattern,
              EMPTY_STATIC_ROW,
              params,
              undefined
            );
            (likeRegexByNode ??= new Map()).set(
              ast,
              pat === null || pat === undefined
                ? "NULL"
                : compileLikeRegex(String(pat), ast.caseInsensitive)
            );
          } catch {
            // Defer runtime error handling
          }
        }
        break;
      }
      case "call": {
        for (const arg of ast.args) visit(arg);
        if (
          (ast.fnName === "LIKE" || ast.fnName === "ILIKE") &&
          ast.args.length >= 2 &&
          isStaticAst(ast.args[1]!)
        ) {
          try {
            const pat = evalExpr(
              ast.args[1]!,
              EMPTY_STATIC_ROW,
              params,
              undefined
            );
            (likeRegexByNode ??= new Map()).set(
              ast,
              pat === null || pat === undefined
                ? "NULL"
                : compileLikeRegex(String(pat), ast.fnName === "ILIKE")
            );
          } catch {
            // Defer runtime error handling
          }
        }
        break;
      }
      case "column":
      case "literal":
      case "param":
      case "const":
        break;
    }
  };

  visit(root);
  if (!likeRegexByNode && !inListByNode && !quantifiedByNode) return null;
  return { likeRegexByNode, inListByNode, quantifiedByNode };
}

/**
 * The value of `node` as LIKE and concat() see it: a char(n) column with its padding, as
 * stored; a value cast to char(n) padded to n. Other nodes give their value.
 */
function paddedText(
  node: WhereAst,
  row: RowData,
  params: Record<string, unknown> | undefined,
  colMap: Map<string, RelationColumn> | undefined,
  subqueryValues?: SubqueryValueSets,
  precompiled?: PrecompiledWhereContext
): unknown {
  if (node.kind === "column" && colMap && nodeInfo(node, colMap).bpchar) {
    const raw = row[node.name];
    if (typeof raw === "string") return raw;
  }
  if (node.kind === "cast" && !node.isArray && nodeInfo(node, colMap).bpchar) {
    // A cast to char(n) is cut and padded to n; to bpchar it keeps the text as it is.
    const inner = paddedText(node.expr, row, params, colMap, subqueryValues, precompiled);
    if (inner === null || inner === undefined) return null;
    const text = typeof inner === "string" ? inner : evalExpr(node, row, params, colMap, subqueryValues, precompiled);
    const n = node.charLength;
    if (typeof text !== "string" || n === undefined) return text;
    return padBpcharText(text, n);
  }
  if (node.kind === "call" && nodeInfo(node, colMap).bpchar) {
    // COALESCE and NULLIF in bpchar give the padded text of the argument they return.
    if (node.fnName === "COALESCE") {
      for (const arg of node.args) {
        const v = evalExpr(arg, row, params, colMap, subqueryValues, precompiled);
        if (v !== null && v !== undefined) {
          return paddedText(arg, row, params, colMap, subqueryValues, precompiled);
        }
      }
      return null;
    }
    if (node.fnName === "GREATEST" || node.fnName === "LEAST") {
      // The padded text of the argument they pick (the first of equal ones), compared without it.
      const args = node.args.map((a) =>
        trimBpcharValue(evalExpr(a, row, params, colMap, subqueryValues, precompiled))
      );
      const i = extremeArgIndex(node, args, colMap, node.fnName === "GREATEST");
      return i < 0 ? null : paddedText(node.args[i]!, row, params, colMap, subqueryValues, precompiled);
    }
    if (node.fnName === "NULLIF" && node.args[0]) {
      const v = evalExpr(node, row, params, colMap, subqueryValues, precompiled);
      if (v === null || v === undefined) return v;
      return paddedText(node.args[0], row, params, colMap, subqueryValues, precompiled);
    }
  }
  return evalExpr(node, row, params, colMap, subqueryValues, precompiled);
}

/**
 * A char(n)[] value's elements with their padding: a column as stored, or the argument
 * COALESCE, NULLIF, GREATEST or LEAST returns (undefined for other nodes).
 */
function paddedArray(
  node: WhereAst,
  row: RowData,
  params: Record<string, unknown> | undefined,
  colMap: Map<string, RelationColumn> | undefined,
  subqueryValues?: SubqueryValueSets,
  precompiled?: PrecompiledWhereContext
): unknown[] | undefined {
  // A constructor wrapped in COALESCE/GREATEST/... is classified by its element metadata.
  if (
    node.kind === "call" &&
    (nodeInfo(node, colMap).bpchar || arrayElementInfo(node, colMap).bpchar) &&
    isArrayNode(node, colMap)
  ) {
    const eval_ = (a: WhereAst) => evalExpr(a, row, params, colMap, subqueryValues, precompiled);
    const from = (a: WhereAst | undefined): unknown[] | undefined => {
      if (!a) return undefined;
      const padded = paddedArray(a, row, params, colMap, subqueryValues, precompiled);
      if (padded) return padded;
      const v = eval_(a);
      // An untyped literal or parameter picked as the array ('{"a  "}') keeps its elements' spaces.
      if (typeof v === "string" && v.trim().startsWith("{")) return parsePgArrayLiteral(v);
      return Array.isArray(v) ? v : undefined;
    };
    if (node.fnName === "COALESCE") {
      const arg = node.args.find((a) => {
        const v = eval_(a);
        return v !== null && v !== undefined;
      });
      return from(arg);
    }
    if (node.fnName === "NULLIF") {
      const v = eval_(node);
      return v === null || v === undefined ? undefined : from(node.args[0]);
    }
    if (node.fnName === "GREATEST" || node.fnName === "LEAST") {
      // An array literal is parsed before its elements are trimmed, as in the comparison path.
      const elemType = arrayElementInfo(node, colMap).type;
      const args = node.args.map((a) => {
        const v = eval_(a);
        return trimBpcharValue(typeof v === "string" ? asArrayOf(v, elemType) : v);
      });
      const i = extremeArgIndex(node, args, colMap, node.fnName === "GREATEST");
      return i < 0 ? undefined : from(node.args[i]);
    }
    return undefined;
  }
  if (node.kind === "cast" && node.isArray && (PG_CAST_ALIASES[node.targetType] ?? node.targetType) === "bpchar") {
    // A cast to char(n)[] cuts and pads each element to n; to bpchar[] it keeps them as they are.
    let inner: unknown = paddedArray(node.expr, row, params, colMap, subqueryValues, precompiled);
    if (inner === undefined) inner = evalExpr(node.expr, row, params, colMap, subqueryValues, precompiled);
    // A text input ('{"a  "}'::bpchar[], $1::bpchar[]) is parsed with its elements' spaces.
    if (typeof inner === "string" && inner.trim().startsWith("{")) inner = parsePgArrayLiteral(inner);
    if (!Array.isArray(inner)) return undefined;
    const n = node.charLength;
    const each = (e: unknown): unknown => {
      if (Array.isArray(e)) return e.map(each);
      if (typeof e !== "string" || n === undefined) return e;
      return padBpcharText(e, n);
    };
    return inner.map(each);
  }
  if (node.kind === "array" && arrayElementInfo(node, colMap).bpchar) {
    // ARRAY[ch, ...] is a char(n)[]: its elements keep their padding (nested ones too).
    return node.elements.map((e) =>
      isArrayNode(e, colMap)
        ? (paddedArray(e, row, params, colMap, subqueryValues, precompiled) ??
          evalExpr(e, row, params, colMap, subqueryValues, precompiled))
        : paddedText(e, row, params, colMap, subqueryValues, precompiled)
    );
  }
  if (node.kind === "binary" && node.op === "||" && isArrayNode(node, colMap) && arrayElementInfo(node, colMap).bpchar) {
    // chs || chs, chs || ch, ch || chs: the operands' elements keep their padding.
    const operand = (a: WhereAst): unknown =>
      isArrayNode(a, colMap)
        ? (paddedArray(a, row, params, colMap, subqueryValues, precompiled) ??
          evalExpr(a, row, params, colMap, subqueryValues, precompiled))
        : nodeInfo(a, colMap).type === "unknown"
          ? evalExpr(a, row, params, colMap, subqueryValues, precompiled)
          : paddedText(a, row, params, colMap, subqueryValues, precompiled);
    const v = concatArrays(node, operand(node.left), operand(node.right), colMap);
    return Array.isArray(v) ? v : undefined;
  }
  if (node.kind !== "column") return undefined;
  const meta = colMap?.get(node.name);
  if (meta?.typeName !== "bpchar" || !meta.dimensions) return undefined;
  const raw = row[node.name];
  if (raw === null || raw === undefined) return undefined;
  const v = coerceTypedValue(raw, meta.typeName, meta.dimensions);
  return Array.isArray(v) ? v : undefined;
}

/** The index of the argument GREATEST (or LEAST) returns: the first of the largest, -1 if all NULL. */
function extremeArgIndex(
  ast: WhereAst & { kind: "call" },
  args: readonly unknown[],
  colMap: Map<string, RelationColumn> | undefined,
  greatest: boolean
): number {
  const info = nodeInfo(ast, colMap);
  const sqlArrays = isArrayNode(ast, colMap);
  let best: unknown = null;
  let bestIdx = -1;
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (a === null || a === undefined) continue;
    const c =
      best === null
        ? 0
        : sqlCompareIn(info.domain, a, best, sqlArrays, info.enumType ?? info.arrayElemEnum, info.arrayElem);
    if (best === null || (greatest ? c > 0 : c < 0)) {
      best = a;
      bestIdx = i;
    }
  }
  return bestIdx;
}

function evalExpr(
  ast: WhereAst,
  row: RowData,
  params: Record<string, unknown> | undefined,
  colMap: Map<string, RelationColumn> | undefined,
  subqueryValues?: SubqueryValueSets,
  precompiled?: PrecompiledWhereContext
): unknown {
  switch (ast.kind) {
    case "literal":
      return ast.numericText === undefined ? ast.value : numericLiteral(ast);

    case "param":
      return resolveParam(params, ast.index);

    case "const":
      return ast.value;

    case "column": {
      const raw = getOwn(row, ast.name);
      if (raw === null || raw === undefined) return null;
      const meta = colMap?.get(ast.name);
      if (meta) {
        return readTypedColumn(raw, meta, coerceTypedValue);
      }
      return raw;
    }

    case "row_tuple":
      return ast.elements.map((el) =>
        evalExpr(el, row, params, colMap, subqueryValues, precompiled)
      );

    case "array": {
      // ARRAY[...] converts every element to the common element type (ARRAY[r, 0.1] is real[]).
      const arrInfo = arrayElementInfo(ast, colMap);
      const elemType = arrInfo.type;
      const elements = ast.elements.map((el) => {
        const v = evalExpr(el, row, params, colMap, subqueryValues, precompiled);
        const coerced = isArrayNode(el, colMap)
          ? coerceArrayElements(v, arrayElementInfo(el, colMap).type, elemType)
          : coerceResult(v, nodeInfo(el, colMap).type, elemType);
        // A char(n)[] constructor converts every element to char(n): a quoted 'a  ' next to a
        // char(n) column loses its padding like the column's own value (outputs read the padded
        // elements through paddedArray).
        return arrInfo.bpchar ? trimBpcharValue(coerced) : coerced;
      });
      // In Postgres, ARRAY[ARRAY[]]::int[] and ARRAY[ARRAY[], ARRAY[]]::int[] collapse to '{}'.
      return elements.length > 0 && elements.every((el) => Array.isArray(el) && el.length === 0)
        ? []
        : elements;
    }

    case "cast": {
      const pgType = PG_CAST_ALIASES[ast.targetType] ?? ast.targetType;
      // `$1::numeric` and `'1.5'::numeric` do not depend on the row: read the number once per
      // filter (the tree and its parameters belong to one compiled filter).
      const constantNumeric =
        !ast.isArray &&
        (ast.expr.kind === "param" || ast.expr.kind === "literal") &&
        sqlTypeOfPgType(pgType) === "numeric";
      if (constantNumeric) {
        const cached = constantNumericCasts.get(ast);
        if (cached !== undefined) return cached;
      }
      const inner = evalExpr(ast.expr, row, params, colMap, subqueryValues, precompiled);
      if (inner === null || inner === undefined) return null;
      if (!ast.isArray && Array.isArray(inner) && sqlTypeOfPgType(pgType) === "text") {
        // The array's text keeps the padding of char(n) elements: `chs::text` is {"a  "}.
        const elements = paddedArray(ast.expr, row, params, colMap, subqueryValues, precompiled) ?? inner;
        const text = pgArrayText(elements, arrayElementInfo(ast.expr, colMap).type);
        return nodeInfo(ast, colMap).bpchar ? toBpchar(text, ast.charLength) : text;
      }
      if (!ast.isArray) {
        const castInfo = nodeInfo(ast, colMap);
        const target = castInfo.type === "enum" ? "enum" : sqlTypeOfPgType(pgType);
        if (target !== "other") {
          const typed = castTyped(
            inner,
            nodeInfo(ast.expr, colMap).type,
            target,
            isRowText(ast.expr),
            castInfo.enumType
          );
          if (typed !== undefined) {
            if (constantNumeric && typed instanceof PgNumeric) constantNumericCasts.set(ast, typed);
            return castInfo.bpchar && typeof typed === "string" ? toBpchar(typed, ast.charLength) : typed;
          }
        }
      }
      if (ast.isArray) {
        const arr = castArrayTyped(
          inner,
          pgType,
          arrayElementInfo(ast.expr, colMap).type,
          coerceTypedValue,
          isRowText(ast.expr)
        );
        if (pgType !== "bpchar" || !Array.isArray(arr)) return arr;
        // char(n)[] cuts each element to n and holds it without its padding.
        const each = (e: unknown): unknown =>
          Array.isArray(e) ? e.map(each) : typeof e === "string" ? toBpchar(e, ast.charLength) : e;
        return arr.map(each);
      }
      return coerceTypedValue(inner, pgType, 0);
    }

    case "unary": {
      const v = evalExpr(ast.expr, row, params, colMap, subqueryValues, precompiled);
      if (ast.op === "NOT") {
        const b = toSqlTriBool(v);
        return b === null ? null : !b;
      }
      if (v === null || v === undefined) return null;
      if (v instanceof PgNumeric) return ast.op === "-" ? v.neg() : v;
      if (typeof v === "bigint") return ast.op === "-" ? -v : v;
      const num = typeof v === "string" ? toFloatValue(v) : Number(v);
      if (num === null) return null;
      if (ast.op !== "-") return num;
      if (num === 0) {
        // Only floats have a negative zero: -i is 0 for an integer 0, and prints as "0".
        const type = nodeInfo(ast.expr, colMap).type;
        return type === "float8" || type === "float4" ? -num : 0;
      }
      return -num;
    }

    case "is": {
      const v = evalExpr(ast.expr, row, params, colMap, subqueryValues, precompiled);
      let match: boolean;
      if (ast.target === "NULL" || ast.target === "UNKNOWN") {
        match = v === null || v === undefined;
      } else if (ast.target === "TRUE") {
        match = toSqlTriBool(v) === true;
      } else {
        match = toSqlTriBool(v) === false;
      }
      return ast.not ? !match : match;
    }

    case "is_distinct": {
      const l = evalExpr(ast.left, row, params, colMap, subqueryValues, precompiled);
      const r = evalExpr(ast.right, row, params, colMap, subqueryValues, precompiled);
      const lNull = l === null || l === undefined;
      const rNull = r === null || r === undefined;
      let same: boolean;
      const rowDomains = rowFieldDomains(ast.left, ast.right, colMap);
      if (rowDomains && Array.isArray(l) && Array.isArray(r)) {
        const [lf, rf] = readRowArrayFields(l, r, ast.left, ast.right, colMap);
        same = rowsNotDistinct(lf, rf, rowDomains, rowFieldArrayElems(ast.left, ast.right, colMap));
      } else if (lNull && rNull) {
        same = true;
      } else if (lNull || rNull) {
        same = false;
      } else {
        const info = nodeInfo(ast, colMap);
        const bp = info.bpcharCompare === true;
        same = sqlEqualsIn(
          info.domain,
          bp ? trimBpcharValue(asArrayOf(l, info.arrayElem)) : asArrayOf(l, info.arrayElem),
          bp ? trimBpcharValue(asArrayOf(r, info.arrayElem)) : asArrayOf(r, info.arrayElem),
          info.arrayElem
        );
      }
      return ast.not ? same : !same;
    }

    case "binary": {
      if (ast.op === "AND") {
        const lb = toSqlTriBool(
          evalExpr(ast.left, row, params, colMap, subqueryValues, precompiled)
        );
        if (lb === false) return false;
        const rb = toSqlTriBool(
          evalExpr(ast.right, row, params, colMap, subqueryValues, precompiled)
        );
        if (rb === false) return false;
        if (lb === true && rb === true) return true;
        return null;
      }

      if (ast.op === "OR") {
        const lb = toSqlTriBool(
          evalExpr(ast.left, row, params, colMap, subqueryValues, precompiled)
        );
        if (lb === true) return true;
        const rb = toSqlTriBool(
          evalExpr(ast.right, row, params, colMap, subqueryValues, precompiled)
        );
        if (rb === true) return true;
        if (lb === false && rb === false) return false;
        return null;
      }

      const l = evalExpr(ast.left, row, params, colMap, subqueryValues, precompiled);
      const r = evalExpr(ast.right, row, params, colMap, subqueryValues, precompiled);
      if (l === null || l === undefined || r === null || r === undefined) {
        // Array concatenation is the one operator here that isn't strict: NULL || arr is arr.
        if (ast.op === "||" && isArrayNode(ast, colMap)) return heldConcat(ast, l, r, colMap);
        return null;
      }

      if (ast.left.kind === "row_tuple" && Array.isArray(l) && Array.isArray(r)) {
        const rowDomains = rowFieldDomains(ast.left, ast.right, colMap);
        if (rowDomains) {
          const rowElems = rowFieldArrayElems(ast.left, ast.right, colMap);
          const [lf, rf] = readRowArrayFields(l, r, ast.left, ast.right, colMap);
          switch (ast.op) {
            case "=":
              return rowEquals(lf, rf, rowDomains, rowElems);
            case "!=": {
              const eq = rowEquals(lf, rf, rowDomains, rowElems);
              return eq === null ? null : !eq;
            }
            case "<":
            case "<=":
            case ">":
            case ">=":
              return rowOrder(
                ast.op,
                lf,
                rf,
                rowDomains,
                rowFieldSqlArrays(ast.left, ast.right, colMap),
                rowFieldEnums(ast.left, ast.right, colMap),
                rowElems
              );
          }
        }
      }

      switch (ast.op) {
        case "=":
        case "!=":
        case "<":
        case "<=":
        case ">":
        case ">=":
        {
          const cmpInfo = nodeInfo(ast, colMap);
          const bp = cmpInfo.bpcharCompare === true;
          return applyComparisonOp(
            ast.op,
            bp ? trimBpcharValue(asArrayOf(l, cmpInfo.arrayElem)) : asArrayOf(l, cmpInfo.arrayElem),
            bp ? trimBpcharValue(asArrayOf(r, cmpInfo.arrayElem)) : asArrayOf(r, cmpInfo.arrayElem),
            cmpInfo.domain,
            cmpInfo.arrayElem !== undefined,
            cmpInfo.enumType ?? cmpInfo.arrayElemEnum,
            cmpInfo.arrayElem
          );
        }
        case "||": {
          if (Array.isArray(l) || Array.isArray(r)) return heldConcat(ast, l, r, colMap);
          // `||` casts a non-text operand to text (true -> 'true'); concat() uses the output
          // function instead (true -> 't').
          return (
            castToText(l, nodeInfo(ast.left, colMap).type) +
            castToText(r, nodeInfo(ast.right, colMap).type)
          );
        }
        case "+":
        case "-":
        case "*":
        case "/":
        case "%": {
          const typed = arithmeticTyped(ast.op, nodeInfo(ast, colMap).type, l, r);
          return typed !== undefined ? typed : arithmeticDynamic(ast.op, l, r);
        }
        case "@>":
        case "<@":
        case "&&": {
          const elem = nodeInfo(ast, colMap).arrayElem;
          if (
            elem === undefined &&
            ast.op !== "&&" &&
            typeof l === "string" &&
            typeof r === "string" &&
            (nodeInfo(ast.left, colMap).type === "jsonb" || nodeInfo(ast.right, colMap).type === "jsonb")
          ) {
            return ast.op === "@>" ? pgJsonbContains(l, r) : pgJsonbContains(r, l);
          }
          // char(n)[] next to an untyped, char(n)[] or varchar[] array: bpchar elements.
          const bpArrays = comparesAsBpchar(nodeInfo(ast.left, colMap), nodeInfo(ast.right, colMap));
          const la = bpArrays ? trimBpcharValue(asArrayOf(l, elem)) : asArrayOf(l, elem);
          const ra = bpArrays ? trimBpcharValue(asArrayOf(r, elem)) : asArrayOf(r, elem);
          if (ast.op === "&&") return evalArrayOverlap(la, ra);
          // SQL array containment never matches a NULL element; jsonb containment does match
          // a JSON null ('[null]'::jsonb @> '[null]' is true).
          const sqlArrays = elem !== undefined;
          return ast.op === "@>" ? evalContains(la, ra, sqlArrays) : evalContains(ra, la, sqlArrays);
        }
      }
      return null;
    }

    case "in": {
      const inInfo = nodeInfo(ast, colMap);
      const inElem = inInfo.arrayElem;
      const leftVal = asArrayOf(
        evalExpr(ast.expr, row, params, colMap, subqueryValues, precompiled),
        inElem
      );
      if (leftVal === null || leftVal === undefined) return null;

      // Items compared as bpchar lose their trailing spaces, so the precompiled list (raw
      // constants) is not used for them.
      const itemBpchar = inInfo.itemBpchar;
      const staticIn =
        inElem === undefined && ast.expr.kind !== "row_tuple" && itemBpchar === undefined
          ? precompiled?.inListByNode?.get(ast)
          : undefined;
      if (staticIn !== undefined) {
        const shortcuts = inShortcutsFor(inInfo);
        if (
          staticIn.allStringsSet &&
          typeof leftVal === "string" &&
          shortcuts.stringSet
        ) {
          if (staticIn.allStringsSet.has(leftVal)) {
            return ast.not ? false : true;
          }
          return staticIn.hasNull ? null : ast.not ? true : false;
        }
        if (
          staticIn.allNumbersSet &&
          typeof leftVal === "number" &&
          !Number.isNaN(leftVal) &&
          shortcuts.numberSet
        ) {
          if (staticIn.allNumbersSet.has(leftVal)) {
            return ast.not ? false : true;
          }
          return staticIn.hasNull ? null : ast.not ? true : false;
        }
        for (let i = 0; i < staticIn.nonNullValues.length; i++) {
          const domain =
            inInfo.itemDomains?.[staticIn.nonNullIndexes[i]!] ?? inInfo.domain;
          if (sqlEqualsIn(domain, leftVal, staticIn.nonNullValues[i], inElem)) {
            return ast.not ? false : true;
          }
        }
        return staticIn.hasNull ? null : ast.not ? true : false;
      }

      let sawNull = false;
      for (let idx = 0; idx < ast.list.length; idx++) {
        const itemVal = asArrayOf(
          evalExpr(ast.list[idx]!, row, params, colMap, subqueryValues, precompiled),
          inElem
        );
        if (itemVal === null || itemVal === undefined) {
          sawNull = true;
          continue;
        }
        const rowDomains = rowFieldDomains(ast.expr, ast.list[idx]!, colMap);
        if (rowDomains && Array.isArray(leftVal) && Array.isArray(itemVal)) {
          // (a, b) IN ((1, 2)) is a row comparison: a NULL field makes it unknown.
          const [lf, rf] = readRowArrayFields(leftVal, itemVal, ast.expr, ast.list[idx]!, colMap);
          const eq = rowEquals(
            lf,
            rf,
            rowDomains,
            rowFieldArrayElems(ast.expr, ast.list[idx]!, colMap)
          );
          if (eq === true) return ast.not ? false : true;
          if (eq === null) sawNull = true;
          continue;
        }
        const bp = itemBpchar?.[idx] === true;
        if (
          sqlEqualsIn(
            inInfo.itemDomains?.[idx] ?? inInfo.domain,
            bp ? trimBpcharValue(leftVal) : leftVal,
            bp ? trimBpcharValue(itemVal) : itemVal,
            inElem
          )
        ) {
          return ast.not ? false : true;
        }
      }
      if (sawNull) return null;
      return ast.not ? true : false;
    }

    case "in_subquery": {
      const set = subqueryValues?.get(ast.dependencyIndex);
      if (!set || set.size === 0) {
        // In PostgreSQL: `x IN (empty)` is FALSE, `x NOT IN (empty)` is TRUE (even for NULL!)
        return ast.not ? true : false;
      }

      if (ast.expr.kind === "row_tuple") {
        const tupleVals = ast.expr.elements.map((el) =>
          evalExpr(el, row, params, colMap, subqueryValues, precompiled)
        );
        const anyNull = tupleVals.some((v) => v === null || v === undefined);
        if (!anyNull && subqueryKeyMatches(set, tupleVals, ast.expr.elements, colMap, ast.subquery)) {
          return ast.not ? false : true;
        }
        if (anyNull) return null;
        return ast.not ? true : false;
      }

      const leftVal = evalExpr(ast.expr, row, params, colMap, subqueryValues, precompiled);
      if (leftVal === null || leftVal === undefined) {
        return null;
      }
      if (subqueryKeyMatches(set, [leftVal], [ast.expr], colMap, ast.subquery)) {
        return ast.not ? false : true;
      }
      if (set.has("NULL")) {
        return null;
      }
      return ast.not ? true : false;
    }

    case "between": {
      const btwInfo = nodeInfo(ast, colMap);
      const btwElem = btwInfo.arrayElem;
      const btwEnum = btwInfo.enumType ?? btwInfo.arrayElemEnum;
      // A half that compares as bpchar compares both its operands without trailing spaces.
      const bpLow = btwInfo.bpcharCompare === true;
      const bpHigh = btwInfo.bpcharCompareHigh === true;
      const rawV = evalExpr(ast.expr, row, params, colMap, subqueryValues, precompiled);
      const rawLow = evalExpr(ast.low, row, params, colMap, subqueryValues, precompiled);
      const rawHigh = evalExpr(ast.high, row, params, colMap, subqueryValues, precompiled);
      // Each half has its own value: only a half that compares as bpchar trims it.
      // An array literal is parsed first, so its elements (not the whole literal) are trimmed.
      const half = (bp: boolean, v: unknown) => {
        const parsed = asArrayOf(v, btwElem);
        return bp ? trimBpcharValue(parsed) : parsed;
      };
      const vLow = half(bpLow, rawV);
      const vHigh = half(bpHigh, rawV);
      const low = half(bpLow, rawLow);
      const high = half(bpHigh, rawHigh);

      // Each bound is compared in its own domain, as Postgres resolves `x >= low` and
      // `x <= high` separately. (a, b) BETWEEN (1, 2) AND (3, 4) is two row comparisons.
      const bound = (op: ">=" | "<=", v: unknown, b: unknown, node: WhereAst, domain: SqlType | undefined) =>
        compareToBound(op, v, b, ast.expr, node, domain, btwElem !== undefined, colMap, btwEnum, btwElem);
      let res = sqlAnd(
        bound(">=", vLow, low, ast.low, btwInfo.domain),
        bound("<=", vHigh, high, ast.high, btwInfo.domainHigh)
      );
      if (ast.symmetric && res !== true) {
        // BETWEEN SYMMETRIC: (x BETWEEN low AND high) OR (x BETWEEN high AND low), with x and
        // the bounds evaluated once.
        const swapped = sqlAnd(
          bound(">=", vHigh, high, ast.high, btwInfo.domainHigh),
          bound("<=", vLow, low, ast.low, btwInfo.domain)
        );
        res = swapped === true ? true : res === null || swapped === null ? null : false;
      }

      if (res === null) return null;
      return ast.not ? !res : res;
    }

    case "like": {
      // LIKE sees the padding of a char(n) value (bpcharlike).
      const target = paddedText(ast.expr, row, params, colMap, subqueryValues, precompiled);
      if (target === null || target === undefined) {
        return null;
      }
      // Under a "C" ctype, ILIKE only folds ASCII letters (lower() semantics).
      const asciiFold =
        ast.caseInsensitive && nodeInfo(ast, colMap).collation?.asciiCase === true;
      const preRegex = asciiFold
        ? undefined
        : precompiled?.likeRegexByNode?.get(ast);
      if (preRegex !== undefined) {
        if (preRegex === "NULL") return null;
        const matched = preRegex.test(String(target));
        return ast.not ? !matched : matched;
      }
      const pat = evalExpr(
        ast.pattern,
        row,
        params,
        colMap,
        subqueryValues,
        precompiled
      );
      if (pat === null || pat === undefined) {
        return null;
      }
      const matched = asciiFold
        ? compileLikeRegex(asciiLower(String(pat)), false).test(asciiLower(String(target)))
        : compileLikeRegex(String(pat), ast.caseInsensitive).test(String(target));
      return ast.not ? !matched : matched;
    }

    case "quantified": {
      const bpInfo = nodeInfo(ast, colMap);
      const bpQ = bpInfo.bpcharCompare === true;
      const bpElements = bpInfo.bpcharElements === true;
      const rawLeft = evalExpr(ast.left, row, params, colMap, subqueryValues, precompiled);
      const leftVal = bpQ ? trimBpcharValue(rawLeft) : rawLeft;
      // Elements of a bpchar[] lose their trailing spaces: the precompiled (raw) array is
      // not used then.
      const staticQ = bpElements ? undefined : precompiled?.quantifiedByNode?.get(ast);
      if (staticQ !== undefined) {
        if (staticQ.isNull) return null;
        if (staticQ.isEmpty) return ast.quantifier === "ALL";
        if (leftVal === null || leftVal === undefined) return null;

        const qInfo = nodeInfo(ast, colMap);
        if (
          (ast.op === "=" && ast.quantifier === "ANY") ||
          (ast.op === "!=" && ast.quantifier === "ALL")
        ) {
          const shortcuts = inShortcutsFor(qInfo);
          const isAnyEq = ast.quantifier === "ANY";
          if (
            staticQ.allStringsSet &&
            typeof leftVal === "string" &&
            shortcuts.stringSet
          ) {
            if (staticQ.allStringsSet.has(leftVal)) {
              return isAnyEq ? true : false;
            }
            return staticQ.hasNull ? null : isAnyEq ? false : true;
          }
          if (
            staticQ.allNumbersSet &&
            typeof leftVal === "number" &&
            !Number.isNaN(leftVal) &&
            shortcuts.numberSet
          ) {
            if (staticQ.allNumbersSet.has(leftVal)) {
              return isAnyEq ? true : false;
            }
            return staticQ.hasNull ? null : isAnyEq ? false : true;
          }
        }

        const qDomain = qInfo.domain;
        const vals = staticQ.nonNullValues;
        for (let i = 0; i < vals.length; i++) {
          const ok = applyComparisonOp(
            ast.op,
            leftVal,
            vals[i],
            qDomain,
            true,
            qInfo.enumType
          );
          if (ast.quantifier === "ANY") {
            if (ok) return true;
          } else {
            if (!ok) return false;
          }
        }
        if (staticQ.hasNull) return null;
        return ast.quantifier === "ALL";
      }

      const rightRaw = evalExpr(ast.right, row, params, colMap, subqueryValues, precompiled);
      if (rightRaw === null || rightRaw === undefined) return null;
      // ANY and ALL go over every element of a multidimensional array: 1 = ANY('{{1,2},{3,4}}').
      const parsedArr = (
        Array.isArray(rightRaw)
          ? rightRaw
          : typeof rightRaw === "string"
            ? parsePgArrayLiteral(rightRaw)
            : [rightRaw]
      ).flat(Infinity);
      const arr = bpElements ? parsedArr.map(trimBpcharValue) : parsedArr;

      if (arr.length === 0) {
        return ast.quantifier === "ALL";
      }
      if (leftVal === null || leftVal === undefined) {
        return null;
      }

      let sawNull = false;
      const qInfo = nodeInfo(ast, colMap);
      const qDomain = qInfo.domain;
      for (const el of arr) {
        if (el === null || el === undefined) {
          sawNull = true;
          continue;
        }
        const ok = applyComparisonOp(ast.op, leftVal, el, qDomain, true, qInfo.enumType);
        if (ast.quantifier === "ANY") {
          if (ok) return true;
        } else {
          if (!ok) return false;
        }
      }

      if (sawNull) return null;
      return ast.quantifier === "ALL";
    }

    case "call": {
      if (ast.fnName === "COALESCE") {
        const resultType = nodeInfo(ast, colMap).type;
        const arrayValued = isArrayNode(ast, colMap);
        for (const argAst of ast.args) {
          const val = evalExpr(argAst, row, params, colMap, subqueryValues, precompiled);
          if (val !== null && val !== undefined) {
            if (!arrayValued) {
              const v = coerceResult(val, nodeInfo(argAst, colMap).type, resultType);
              return nodeInfo(ast, colMap).bpchar ? trimBpcharValue(v) : v;
            }
            const elem = arrayElementInfo(ast, colMap);
            const arr = typeof val === "string"
              ? asArrayOf(val, elem.type)
              : coerceArrayElements(val, arrayElementInfo(argAst, colMap).type, elem.type);
            // A char(n)[] result is read without its elements' padding, like a char(n)[] column
            // (the padded form is printed through paddedArray) (#309).
            return elem.bpchar ? trimBpcharValue(arr) : arr;
          }
        }
        return null;
      }

      if (ast.fnName === "LIKE" || ast.fnName === "ILIKE") {
        if (ast.args.length < 2) return null;
        const preRegex =
          ast.fnName === "ILIKE" &&
          nodeInfo(ast, colMap).collation?.asciiCase === true
            ? undefined
            : precompiled?.likeRegexByNode?.get(ast);
        if (preRegex !== undefined) {
          const target = paddedText(ast.args[0]!, row, params, colMap, subqueryValues, precompiled);
          if (target === null || target === undefined || preRegex === "NULL") {
            return null;
          }
          return preRegex.test(String(target));
        }
      }

      // LIKE and concat() see the padding of a char(n) value; GREATEST / LEAST / NULLIF in
      // bpchar compare (and return) values without it.
      const seesPadding = ast.fnName === "LIKE" || ast.fnName === "ILIKE" || ast.fnName === "CONCAT";
      const bpcharArgs =
        (ast.fnName === "GREATEST" || ast.fnName === "LEAST" || ast.fnName === "NULLIF") &&
        nodeInfo(ast, colMap).bpcharCompare === true;
      let args = ast.args.map((a, i) => {
        if (seesPadding && (ast.fnName === "CONCAT" || i === 0)) {
          // An array argument prints its char(n) elements padded: concat(ARRAY[ch]) is {"a  "}.
          const arr = isArrayNode(a, colMap)
            ? paddedArray(a, row, params, colMap, subqueryValues, precompiled)
            : undefined;
          return arr ?? paddedText(a, row, params, colMap, subqueryValues, precompiled);
        }
        const v = evalExpr(a, row, params, colMap, subqueryValues, precompiled);
        return bpcharArgs ? trimBpcharValue(v) : v;
      });
      if ((ast.fnName === "GREATEST" || ast.fnName === "LEAST") && isArrayNode(ast, colMap)) {
        // Array arguments are compared, and returned, in the common element type.
        const elem = arrayElementInfo(ast, colMap);
        args = args.map((v, i) => {
          const arr = typeof v === "string"
            ? asArrayOf(v, elem.type)
            : coerceArrayElements(v, arrayElementInfo(ast.args[i]!, colMap).type, elem.type);
          // In a char(n)[] the elements compare (and are read) without their padding.
          return elem.bpchar ? trimBpcharValue(arr) : arr;
        });
      } else if (ast.fnName === "NULLIF") {
        const elem = nodeInfo(ast, colMap).arrayElem;
        // Parse an array literal first, then trim: nullif(chs, '{"a  "}') compares as char(n)[].
        if (elem !== undefined) {
          args = args.map((v) => {
            const arr = asArrayOf(v, elem);
            return bpcharArgs ? trimBpcharValue(arr) : arr;
          });
        }
      }
      switch (ast.fnName) {
        case "GREATEST": {
          const bestIdx = extremeArgIndex(ast, args, colMap, true);
          // The arguments are converted to the common type, so the result is in that type.
          return bestIdx < 0
            ? null
            : coerceResult(args[bestIdx], nodeInfo(ast.args[bestIdx]!, colMap).type, nodeInfo(ast, colMap).domain);
        }
        case "LEAST": {
          const bestIdx = extremeArgIndex(ast, args, colMap, false);
          return bestIdx < 0
            ? null
            : coerceResult(args[bestIdx], nodeInfo(ast.args[bestIdx]!, colMap).type, nodeInfo(ast, colMap).domain);
        }
        case "LIKE":
        case "ILIKE": {
          if (args.length < 2) return null;
          if (
            args[0] === null ||
            args[0] === undefined ||
            args[1] === null ||
            args[1] === undefined
          ) {
            return null;
          }
          if (
            ast.fnName === "ILIKE" &&
            nodeInfo(ast, colMap).collation?.asciiCase === true
          ) {
            return compileLikeRegex(asciiLower(String(args[1])), false).test(
              asciiLower(String(args[0]))
            );
          }
          const regex = compileLikeRegex(
            String(args[1]),
            ast.fnName === "ILIKE"
          );
          return regex.test(String(args[0]));
        }
        case "NULLIF": {
          if (args.length < 2) return null;
          if (args[0] === null || args[0] === undefined) return null;
          if (
            args[1] !== null &&
            args[1] !== undefined &&
            sqlEqualsIn(
              nodeInfo(ast, colMap).domain,
              args[0],
              args[1],
              nodeInfo(ast, colMap).arrayElem
            )
          ) {
            return null;
          }
          // A char(n) first argument converted to text (NULLIF(ch, 'z'::text)) loses its padding.
          const first =
            !bpcharArgs && nodeInfo(ast.args[0]!, colMap).bpchar === true ? trimBpcharValue(args[0]) : args[0];
          return coerceResult(
            first,
            nodeInfo(ast.args[0]!, colMap).type,
            nodeInfo(ast, colMap).type
          );
        }
        case "LOWER":
          return args[0] === null || args[0] === undefined
            ? null
            : lowerFor(String(args[0]), nodeInfo(ast, colMap).collation);
        case "UPPER":
          return args[0] === null || args[0] === undefined
            ? null
            : upperFor(String(args[0]), nodeInfo(ast, colMap).collation);
        case "LENGTH":
        case "CHAR_LENGTH":
        case "CHARACTER_LENGTH":
          // Postgres counts characters (code points), not UTF-16 code units.
          return args[0] === null || args[0] === undefined
            ? null
            : codePointLength(String(args[0]));
        case "TRIM":
        case "BTRIM":
          // Postgres trim()/btrim() strip spaces only, not tabs/newlines. With a second
          // argument they strip any of its characters instead: btrim('abca', 'a') is 'bc'.
          if (args[0] === null || args[0] === undefined) return null;
          if (args.length < 2) return trimSpaces(String(args[0]));
          if (args[1] === null || args[1] === undefined) return null;
          return trimChars(String(args[0]), String(args[1]));
        case "ABS": {
          const a = args[0];
          if (a === null || a === undefined) return null;
          if (a instanceof PgNumeric) return a.abs();
          if (typeof a === "bigint") return a < 0n ? -a : a;
          return Math.abs(Number(a));
        }
        case "CONCAT":
          return args
            .map((a, i) =>
              a === null || a === undefined
                ? ""
                : Array.isArray(a)
                  ? pgArrayText(a, arrayElementInfo(ast.args[i]!, colMap).type)
                  : pgText(a, nodeInfo(ast.args[i]!, colMap).type)
            )
            .join("");
        default:
          throw new Error(
            `Unsupported SQL function in WHERE clause: ${ast.fnName}()`
          );
      }
    }
  }
}

/**
 * `||` with an array on either side. Both operands are converted to the common element type:
 * ARRAY[0.1] || ARRAY[r] is real[], and so is 0.1 || ARRAY[r]. An untyped literal is an array,
 * not an element: rs || '{0.1}' appends the elements of a real[]. A NULL array adds nothing
 * (NULL || arr is arr) and a NULL element is appended as NULL; only NULL || NULL is NULL.
 */
/**
 * `a || b` of arrays as compared: a char(n)[] result (ARRAY[ch] || vc) holds its elements
 * without their padding, like a char(n)[] column; paddedArray keeps the padded form (#309).
 */
function heldConcat(
  ast: Extract<WhereAst, { kind: "binary" }>,
  l: unknown,
  r: unknown,
  colMap: Map<string, RelationColumn> | undefined
): unknown {
  const v = concatArrays(ast, l, r, colMap);
  return arrayElementInfo(ast, colMap).bpchar ? trimBpcharValue(v) : v;
}

function concatArrays(
  ast: Extract<WhereAst, { kind: "binary" }>,
  l: unknown,
  r: unknown,
  colMap: Map<string, RelationColumn> | undefined
): unknown {
  const elemType = arrayElementInfo(ast, colMap).type;
  const part = (v: unknown, node: WhereAst): unknown[] | null => {
    const type = nodeInfo(node, colMap).type;
    if (v === null || v === undefined) {
      return isArrayNode(node, colMap) || type === "unknown" ? null : [null];
    }
    if (Array.isArray(v)) {
      return coerceArrayElements(v, arrayElementInfo(node, colMap).type, elemType) as unknown[];
    }
    const arr = type === "unknown" ? asArrayOf(v, elemType) : v;
    return Array.isArray(arr) ? arr : [coerceResult(v, type, elemType)];
  };
  const left = part(l, ast.left);
  const right = part(r, ast.right);
  if (left === null && right === null) return null;
  return [...(left ?? []), ...(right ?? [])];
}

/**
 * `(a, b) = (c, d)`: false when a pair of non-null fields differs, otherwise unknown when a
 * field is NULL, otherwise true.
 */
function rowEquals(
  l: unknown[],
  r: unknown[],
  domains: SqlType[],
  elems?: (ArrayElemInfo | undefined)[]
): boolean | null {
  let unknown = false;
  for (let i = 0; i < domains.length; i++) {
    const a = l[i];
    const b = r[i];
    if (a === null || a === undefined || b === null || b === undefined) {
      unknown = true;
    } else if (!sqlEqualsIn(domains[i], a, b, elems?.[i]?.type)) {
      return false;
    }
  }
  return unknown ? null : true;
}

/**
 * `(a, b) < (c, d)`: fields are compared left to right up to the first pair that is unequal
 * or has a NULL. A NULL there makes the result unknown; otherwise that pair decides.
 */
function rowOrder(
  op: "<" | "<=" | ">" | ">=",
  l: unknown[],
  r: unknown[],
  domains: SqlType[],
  sqlArrays: boolean[],
  enums?: (PgEnumType | undefined)[],
  elems?: (ArrayElemInfo | undefined)[]
): boolean | null {
  for (let i = 0; i < domains.length; i++) {
    const a = l[i];
    const b = r[i];
    if (a === null || a === undefined || b === null || b === undefined) return null;
    const elem = elems?.[i];
    const c = sqlCompareIn(domains[i], a, b, sqlArrays[i], enums?.[i] ?? elem?.enumType, elem?.type);
    if (c !== 0) return op === "<" || op === "<=" ? c < 0 : c > 0;
  }
  return op === "<=" || op === ">=";
}

/** Three-valued AND. */
function sqlAnd(a: boolean | null, b: boolean | null): boolean | null {
  if (a === false || b === false) return false;
  return a === true && b === true ? true : null;
}

/** One half of a BETWEEN: `v >= bound` or `v <= bound`, unknown when either is NULL. */
function compareToBound(
  op: ">=" | "<=",
  v: unknown,
  bound: unknown,
  exprNode: WhereAst,
  boundNode: WhereAst,
  domain: SqlType | undefined,
  sqlArrays: boolean,
  colMap: Map<string, RelationColumn> | undefined,
  enumType?: PgEnumType,
  arrayElem?: SqlType
): boolean | null {
  if (v === null || v === undefined || bound === null || bound === undefined) return null;
  if (Array.isArray(v) && Array.isArray(bound)) {
    const rowDomains = rowFieldDomains(exprNode, boundNode, colMap);
    if (rowDomains) {
      const [lf, rf] = readRowArrayFields(v, bound, exprNode, boundNode, colMap);
      return rowOrder(
        op,
        lf,
        rf,
        rowDomains,
        rowFieldSqlArrays(exprNode, boundNode, colMap),
        rowFieldEnums(exprNode, boundNode, colMap),
        rowFieldArrayElems(exprNode, boundNode, colMap)
      );
    }
  }
  const c = sqlCompareIn(domain, v, bound, sqlArrays, enumType, arrayElem);
  return op === ">=" ? c >= 0 : c <= 0;
}

/** Per field of two row constructors: is either side a SQL array (see `sqlCompareIn`)? */
function rowFieldSqlArrays(
  left: WhereAst,
  right: WhereAst,
  colMap: Map<string, RelationColumn> | undefined
): boolean[] {
  if (left.kind !== "row_tuple" || right.kind !== "row_tuple") return [];
  return left.elements.map(
    (el, i) => isArrayNode(el, colMap) || isArrayNode(right.elements[i]!, colMap)
  );
}

/**
 * Fields of two rows with untyped array constants read as the array type of the field they are
 * compared with (see `asArrayOf`). The rows are returned as they are when no field is an array.
 */
function readRowArrayFields(
  l: unknown[],
  r: unknown[],
  left: WhereAst,
  right: WhereAst,
  colMap: Map<string, RelationColumn> | undefined
): [unknown[], unknown[]] {
  const elems = rowFieldArrayElems(left, right, colMap);
  let lf = elems ? l.map((v, i) => asArrayOf(v, elems[i]?.type)) : l;
  let rf = elems ? r.map((v, i) => asArrayOf(v, elems[i]?.type)) : r;
  // Field pairs that compare as bpchar lose their trailing spaces, as scalars do (#309).
  if (left.kind === "row_tuple" && right.kind === "row_tuple") {
    const bp = left.elements.map((el, i) => {
      const other = right.elements[i];
      return other !== undefined && comparesAsBpchar(nodeInfo(el, colMap), nodeInfo(other, colMap));
    });
    if (bp.some(Boolean)) {
      lf = lf.map((v, i) => (bp[i] ? trimBpcharValue(v) : v));
      rf = rf.map((v, i) => (bp[i] ? trimBpcharValue(v) : v));
    }
  }
  return [lf, rf];
}

/** `(a, b) IS NOT DISTINCT FROM (c, d)`: every pair is both NULL or equal. */
function rowsNotDistinct(
  l: unknown[],
  r: unknown[],
  domains: SqlType[],
  elems?: (ArrayElemInfo | undefined)[]
): boolean {
  for (let i = 0; i < domains.length; i++) {
    const a = l[i];
    const b = r[i];
    const aNull = a === null || a === undefined;
    const bNull = b === null || b === undefined;
    if (aNull || bNull) {
      if (aNull !== bNull) return false;
    } else if (!sqlEqualsIn(domains[i], a, b, elems?.[i]?.type)) {
      return false;
    }
  }
  return true;
}

/**
 * An untyped literal or parameter next to an array is read as that array's type, as Postgres
 * resolves `rs = '{0.1}'`: the real 0.1 is not the float8 the text would otherwise parse to.
 */
function asArrayOf(v: unknown, elem: SqlType | undefined): unknown {
  return elem === undefined || typeof v !== "string"
    ? v
    : readUnknownArray(v, elem, coerceTypedValue);
}

function applyComparisonOp(
  op: "=" | "!=" | "<" | "<=" | ">" | ">=",
  a: unknown,
  b: unknown,
  domain?: SqlType,
  sqlArrays = true,
  enumType?: PgEnumType,
  arrayElem?: SqlType
): boolean {
  switch (op) {
    case "=":
      return sqlEqualsIn(domain, a, b, arrayElem);
    case "!=":
      return !sqlEqualsIn(domain, a, b, arrayElem);
    case "<":
      return sqlCompareIn(domain, a, b, sqlArrays, enumType, arrayElem) < 0;
    case "<=":
      return sqlCompareIn(domain, a, b, sqlArrays, enumType, arrayElem) <= 0;
    case ">":
      return sqlCompareIn(domain, a, b, sqlArrays, enumType, arrayElem) > 0;
    case ">=":
      return sqlCompareIn(domain, a, b, sqlArrays, enumType, arrayElem) >= 0;
  }
}

/**
 * Compares as Postgres does for the operands' static type, falling back to `sqlCompare`.
 * `sqlArrays` says whether an array value is a SQL array (ordered by array_cmp), as opposed
 * to another value that happens to be a JavaScript array.
 */
function sqlCompareIn(
  domain: SqlType | undefined,
  a: unknown,
  b: unknown,
  sqlArrays = true,
  enumType?: PgEnumType,
  arrayElem?: SqlType
): number {
  // Arrays of dates, enums, ...: the elements are Postgres output text, ordered by value
  // ('0044-03-15 BC' before '0001-01-01', 'sad' before 'ok' when the enum says so).
  if (arrayElem !== undefined && isCanonicalTextType(arrayElem) && (Array.isArray(a) || Array.isArray(b))) {
    const arrA = arrayOperand(a);
    const arrB = arrayOperand(b);
    if (arrA !== null && arrB !== null) {
      return compareArrays(arrA, arrB, (x, y) => sqlCompareIn(arrayElem, x, y, true, enumType));
    }
  }
  if (domain !== undefined) {
    const c = compareTyped(domain, a, b, enumType);
    if (c !== undefined) return c;
  }
  return sqlCompare(a, b, sqlArrays);
}

/**
 * Domains where two different texts can be the same value: an interval has several spellings
 * (P1D = PT24H), jsonb numbers keep their scale (1 = 1.0), and these comparisons mix types (a date with a timestamp, a time with a
 * timetz). Everywhere else one value has one text.
 */
function equalityNeedsDecoding(domain: SqlType | undefined): boolean {
  return (
    domain === "interval" ||
    domain === "jsonb" ||
    domain === "timestamp" ||
    domain === "timestamptz" ||
    domain === "timetz"
  );
}

function sqlEqualsIn(
  domain: SqlType | undefined,
  a: unknown,
  b: unknown,
  arrayElem?: SqlType
): boolean {
  // interval[]: '{P1D}' and '{PT24H}' are equal arrays, so the elements are decoded.
  if (equalityNeedsDecoding(arrayElem) && (Array.isArray(a) || Array.isArray(b))) {
    const arrA = arrayOperand(a);
    const arrB = arrayOperand(b);
    if (arrA !== null && arrB !== null) {
      return compareArrays(arrA, arrB, (x, y) => sqlCompareIn(arrayElem, x, y)) === 0;
    }
  }
  if (typeof a === "string" && typeof b === "string" && !isNumberDomain(domain)) {
    if (a === b) return true;
    if (!equalityNeedsDecoding(domain)) return false;
    return compareTyped(domain!, a, b) === 0;
  }
  if (domain !== undefined && domain !== "text") {
    const c = compareTyped(domain, a, b);
    if (c !== undefined) return c === 0;
  }
  return sqlEquals(a, b);
}

const inShortcutCache = new WeakMap<
  ReturnType<typeof nodeInfo>,
  { stringSet: boolean; numberSet: boolean }
>();

function inShortcutsFor(info: ReturnType<typeof nodeInfo>): {
  stringSet: boolean;
  numberSet: boolean;
} {
  let cached = inShortcutCache.get(info);
  if (!cached) {
    const domains = info.itemDomains ?? [info.domain];
    cached = {
      stringSet: !domains.some((d) => isNumberDomain(d) || equalityNeedsDecoding(d)),
      numberSet: !domains.some((d) => d === "float4"),
    };
    inShortcutCache.set(info, cached);
  }
  return cached;
}

function isNumberDomain(domain: SqlType | undefined): boolean {
  return domain === "int" || domain === "numeric" || domain === "float8" || domain === "float4";
}

const numericLiteralCache = new WeakMap<WhereAst, PgNumeric | string>();
/** Results of casting a constant or parameter to numeric, by cast node. */
const constantNumericCasts = new WeakMap<WhereAst, PgNumeric>();

function numericLiteral(ast: Extract<WhereAst, { kind: "literal" }>): unknown {
  let v = numericLiteralCache.get(ast);
  if (v === undefined) {
    v = PgNumeric.parse(ast.numericText!) ?? ast.numericText!;
    numericLiteralCache.set(ast, v);
  }
  return v;
}

/** A parsed json/jsonb object (a `PgNumeric` is an object too, but a number). */
function isJsonObject(v: unknown): v is Record<string, unknown> {
  return (
    typeof v === "object" &&
    v !== null &&
    v !== JSON_NULL &&
    !Array.isArray(v) &&
    !(v instanceof PgNumeric)
  );
}

/**
 * jsonb equality: same JSON type and same content at every level, with object keys
 * compared as a set. Unlike `sqlEquals`, nothing is coerced, because inside a JSON
 * document `1`, `"1"` and `true` are different values.
 */
function jsonValuesEqual(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (Array.isArray(a) || Array.isArray(b)) {
    if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) {
      return false;
    }
    for (let i = 0; i < a.length; i++) {
      if (!jsonValuesEqual(a[i], b[i])) return false;
    }
    return true;
  }
  if (isJsonObject(a) && isJsonObject(b)) {
    const aKeys = Object.keys(a);
    if (aKeys.length !== Object.keys(b).length) return false;
    for (const k of aKeys) {
      if (!Object.prototype.hasOwnProperty.call(b, k)) return false;
      if (!jsonValuesEqual(a[k], b[k])) return false;
    }
    return true;
  }
  return false;
}

export function sqlEquals(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  // A JSON null equals only itself (it is an object here, but not a JSON object).
  if (a === JSON_NULL || b === JSON_NULL) return false;
  const numDomain = dynamicNumberDomain(a, b);
  if (numDomain !== undefined) {
    const c = compareTyped(numDomain, a, b);
    if (c !== undefined) return c === 0;
  }
  // Only a json/jsonb value can be a plain object, and it only equals another object.
  if (isJsonObject(a) || isJsonObject(b)) {
    return isJsonObject(a) && isJsonObject(b) && jsonValuesEqual(a, b);
  }
  if (Array.isArray(a) || Array.isArray(b)) {
    const arrA = Array.isArray(a)
      ? a
      : typeof a === "string" && a.trim().startsWith("{")
        ? parsePgArrayLiteral(a)
        : null;
    const arrB = Array.isArray(b)
      ? b
      : typeof b === "string" && b.trim().startsWith("{")
        ? parsePgArrayLiteral(b)
        : null;
    if (!arrA || !arrB || arrA.length !== arrB.length) return false;
    for (let i = 0; i < arrA.length; i++) {
      if (arrA[i] === null || arrB[i] === null) {
        if (arrA[i] !== arrB[i]) return false;
      } else if (!sqlEquals(arrA[i], arrB[i])) {
        return false;
      }
    }
    return true;
  }
  if (typeof a === "boolean" || typeof b === "boolean") {
    return toSqlTriBool(a) === toSqlTriBool(b);
  }
  if (
    (typeof a === "number" || typeof a === "bigint") &&
    (typeof b === "number" || typeof b === "bigint")
  ) {
    return Number(a) === Number(b) && String(a) === String(b)
      ? true
      : typeof a === "bigint" && typeof b === "bigint"
        ? a === b
        : Number(a) === Number(b);
  }
  if (typeof a === "number" && typeof b === "string" && b.trim() !== "") {
    const nb = Number(b);
    if (!Number.isNaN(nb)) return a === nb;
  }
  if (typeof b === "number" && typeof a === "string" && a.trim() !== "") {
    const na = Number(a);
    if (!Number.isNaN(na)) return na === b;
  }
  if (typeof a === "bigint" && typeof b === "string") {
    try {
      return a === BigInt(b.trim());
    } catch {
      return false;
    }
  }
  if (typeof b === "bigint" && typeof a === "string") {
    try {
      return BigInt(a.trim()) === b;
    } catch {
      return false;
    }
  }
  return String(a) === String(b);
}

export function sqlCompareValues(a: unknown, b: unknown): number {
  return sqlCompare(a, b);
}

function arrayOperand(v: unknown): unknown[] | null {
  if (Array.isArray(v)) return v;
  return typeof v === "string" && v.trim().startsWith("{") ? parsePgArrayLiteral(v) : null;
}

function arrayDims(v: unknown): number[] {
  const dims: number[] = [];
  while (Array.isArray(v) && v.length > 0) {
    dims.push(v.length);
    v = v[0];
  }
  return dims;
}

/**
 * Orders two arrays as Postgres' array_cmp does: element by element in storage order, where a
 * NULL element sorts after every other value; then the array with fewer elements comes first,
 * then the one with fewer dimensions, then the one with the shorter dimension.
 */
function compareArrays(
  a: unknown[],
  b: unknown[],
  compareElements: (x: unknown, y: unknown) => number = sqlCompare
): number {
  const fa = a.flat(Infinity);
  const fb = b.flat(Infinity);
  const n = Math.min(fa.length, fb.length);
  for (let i = 0; i < n; i++) {
    const x = fa[i];
    const y = fb[i];
    const xNull = x === null || x === undefined;
    const yNull = y === null || y === undefined;
    if (xNull || yNull) {
      if (xNull && yNull) continue;
      return xNull ? 1 : -1;
    }
    const c = compareElements(x, y);
    if (c !== 0) return c;
  }
  if (fa.length !== fb.length) return fa.length < fb.length ? -1 : 1;
  const da = arrayDims(a);
  const db = arrayDims(b);
  if (da.length !== db.length) return da.length < db.length ? -1 : 1;
  for (let i = 0; i < da.length; i++) {
    if (da[i] !== db[i]) return da[i]! < db[i]! ? -1 : 1;
  }
  return 0;
}

function sqlCompare(a: unknown, b: unknown, sqlArrays = true): number {
  if (a === JSON_NULL || b === JSON_NULL) {
    // jsonb orders null before every other value, except an empty top-level array.
    if (a === b) return 0;
    const other = a === JSON_NULL ? b : a;
    const nullFirst = !(Array.isArray(other) && other.length === 0);
    return (a === JSON_NULL) === nullFirst ? -1 : 1;
  }
  if (sqlArrays && (Array.isArray(a) || Array.isArray(b))) {
    const arrA = arrayOperand(a);
    const arrB = arrayOperand(b);
    if (arrA !== null && arrB !== null) return compareArrays(arrA, arrB);
  }
  const numDomain = dynamicNumberDomain(a, b);
  if (numDomain !== undefined) {
    const c = compareTyped(numDomain, a, b);
    if (c !== undefined) return c;
  }
  if (typeof a === "number" && typeof b === "number") return compareFloat(a, b);
  if (sqlEquals(a, b)) return 0;

  if (typeof a === "bigint" && typeof b === "bigint") {
    return a < b ? -1 : 1;
  }
  if (
    (typeof a === "number" || typeof a === "bigint") &&
    (typeof b === "number" || typeof b === "bigint")
  ) {
    const na = Number(a);
    const nb = Number(b);
    return na < nb ? -1 : 1;
  }
  if (
    (typeof a === "number" || typeof a === "bigint") &&
    typeof b === "string" &&
    b.trim() !== ""
  ) {
    const nb = Number(b);
    if (!Number.isNaN(nb)) {
      return Number(a) < nb ? -1 : 1;
    }
  }
  if (
    (typeof b === "number" || typeof b === "bigint") &&
    typeof a === "string" &&
    a.trim() !== ""
  ) {
    const na = Number(a);
    if (!Number.isNaN(na)) {
      return na < Number(b) ? -1 : 1;
    }
  }
  return compareCodePoints(String(a), String(b));
}

/** Strips the code points of `chars` from left, right, or both ends of `s`. */
export function trimChars(
  s: string,
  chars: string,
  side: "both" | "left" | "right" = "both"
): string {
  const set = new Set(chars);
  const points = Array.from(s);
  let start = 0;
  let end = points.length;
  if (side !== "right") {
    while (start < end && set.has(points[start]!)) start++;
  }
  if (side !== "left") {
    while (end > start && set.has(points[end - 1]!)) end--;
  }
  return start === 0 && end === points.length ? s : points.slice(start, end).join("");
}

/**
 * Strips leading and trailing spaces (U+0020 only) in linear time. A regex such as
 * `/ +$/` retries every run of inner spaces and goes quadratic on long ones.
 */
export function trimSpaces(
  s: string,
  side: "both" | "left" | "right" = "both"
): string {
  let start = 0;
  let end = s.length;
  if (side !== "right") {
    while (start < end && s.charCodeAt(start) === 32) start++;
  }
  if (side !== "left") {
    while (end > start && s.charCodeAt(end - 1) === 32) end--;
  }
  return start === 0 && end === s.length ? s : s.slice(start, end);
}

interface LikeMatcher {
  test(input: string): boolean;
}
/** One pattern element: a literal code point, or `_` (any one code point). */
type LikeToken = string | typeof LIKE_ANY_ONE;
const LIKE_ANY_ONE = Symbol("_");

/**
 * A run of pattern elements between two `%`. Without `_` it is found with KMP; with `_`
 * it is found with a Shift-And automaton (one bit per element, 32 elements per word).
 */
interface LikeSegment {
  tokens: LikeToken[];
  /** KMP failure table. Null when the segment contains `_`. */
  failure: Int32Array | null;
  /** Shift-And tables. Null when the segment has no `_`. */
  wild: LikeWildTables | null;
}

interface LikeWildTables {
  words: number;
  /** Bits set at the `_` positions: these accept every character. */
  anyMask: Uint32Array;
  /** Characters at many positions: `anyMask` plus their own positions, ready to AND. */
  dense: Map<string, Uint32Array>;
  /** Characters at few positions: just the positions. Keeps the tables linear in size. */
  sparse: Map<string, number[]>;
}

const likeMatcherCache = new Map<string, LikeMatcher>();
let likeMatcherCacheChars = 0;
/** Total pattern length the cache may hold; a few huge patterns must not pin memory. */
const LIKE_CACHE_MAX_CHARS = 262_144;

/**
 * Case-folds one code point the way Postgres ILIKE does for the cases the tests
 * pin down: simple one-to-one case mapping only. Full Unicode case folding
 * (ſ ~ s, K (Kelvin) ~ k) is not applied, and astral code points compare as-is.
 */
function foldLikeChar(ch: string): string {
  if (ch.length !== 1) return ch;
  const upper = ch.toUpperCase();
  if (upper.length !== 1) return ch;
  if (ch.charCodeAt(0) >= 128 && upper.charCodeAt(0) < 128) return ch;
  return upper;
}

function buildLikeSegment(tokens: LikeToken[]): LikeSegment {
  const m = tokens.length;
  if (!tokens.includes(LIKE_ANY_ONE)) {
    // KMP: failure[i] is the length of the longest proper prefix of tokens[0..i]
    // that is also a suffix of it.
    const failure = new Int32Array(m);
    for (let i = 1, k = 0; i < m; i++) {
      while (k > 0 && tokens[i] !== tokens[k]) k = failure[k - 1]!;
      if (tokens[i] === tokens[k]) k++;
      failure[i] = k;
    }
    return { tokens, failure, wild: null };
  }

  const words = (m + 31) >>> 5;
  const anyMask = new Uint32Array(words);
  const positions = new Map<string, number[]>();
  for (let i = 0; i < m; i++) {
    const tok = tokens[i]!;
    if (tok === LIKE_ANY_ONE) {
      anyMask[i >>> 5]! |= 1 << (i & 31);
    } else {
      const list = positions.get(tok);
      if (list) list.push(i);
      else positions.set(tok, [i]);
    }
  }
  // A character gets a full mask only when it sits at more positions than the mask has
  // words. At most 32 characters can, so the tables stay O(m) however long the pattern.
  const dense = new Map<string, Uint32Array>();
  const sparse = new Map<string, number[]>();
  for (const [ch, list] of positions) {
    if (list.length > words) {
      const mask = Uint32Array.from(anyMask);
      for (const p of list) mask[p >>> 5]! |= 1 << (p & 31);
      dense.set(ch, mask);
    } else {
      sparse.set(ch, list);
    }
  }
  return { tokens, failure: null, wild: { words, anyMask, dense, sparse } };
}

/** Splits a LIKE pattern on its unescaped `%` into segments of literals and `_`. */
function compileLikeSegments(pattern: string, caseInsensitive: boolean): LikeSegment[] {
  // `Array.from` splits by code point, so a surrogate pair (e.g. an emoji) is one
  // character, as it is to Postgres. A lone surrogate stays a character of its own.
  const chars = Array.from(pattern);
  const segments: LikeToken[][] = [[]];
  let lastWasRun = false;
  for (let i = 0; i < chars.length; i++) {
    const ch = chars[i]!;
    if (ch === "%") {
      // `%%` is the same as `%`.
      if (!lastWasRun) segments.push([]);
      lastWasRun = true;
      continue;
    }
    lastWasRun = false;
    const current = segments[segments.length - 1]!;
    if (ch === "\\" && i + 1 < chars.length) {
      i++;
      current.push(caseInsensitive ? foldLikeChar(chars[i]!) : chars[i]!);
    } else if (ch === "_") {
      current.push(LIKE_ANY_ONE);
    } else {
      current.push(caseInsensitive ? foldLikeChar(ch) : ch);
    }
  }
  return segments.map(buildLikeSegment);
}

/** True when `tokens` matches `s` starting at index `at` (the caller checks the bounds). */
function likeSegmentMatchesAt(s: string[], tokens: LikeToken[], at: number): boolean {
  for (let i = 0; i < tokens.length; i++) {
    const tok = tokens[i]!;
    if (tok !== LIKE_ANY_ONE && tok !== s[at + i]) return false;
  }
  return true;
}

/**
 * Leftmost index in `[from, limit - length]` where the segment matches, or -1.
 * KMP reads each character once. Shift-And does `words` word operations per character.
 */
function findLikeSegment(s: string[], seg: LikeSegment, from: number, limit: number): number {
  const m = seg.tokens.length;
  if (limit - from < m) return -1;
  if (m === 0) return from;

  if (seg.failure) {
    const { tokens, failure } = seg;
    for (let i = from, j = 0; i < limit; i++) {
      while (j > 0 && s[i] !== tokens[j]) j = failure[j - 1]!;
      if (s[i] === tokens[j]) j++;
      if (j === m) return i - m + 1;
    }
    return -1;
  }

  const { words, anyMask, dense, sparse } = seg.wild!;
  // Bit i of `state` is set when tokens[0..i] match the text ending at the current index.
  const state = new Uint32Array(words);
  const shifted = new Uint32Array(words);
  const lastWord = (m - 1) >>> 5;
  const lastBit = 1 << ((m - 1) & 31);
  for (let i = from; i < limit; i++) {
    const ch = s[i]!;
    const mask = dense.get(ch);
    let carry = 1; // a match may start at every index
    if (mask) {
      for (let w = 0; w < words; w++) {
        const cur = state[w]!;
        state[w] = ((cur << 1) | carry) & mask[w]!;
        carry = cur >>> 31;
      }
    } else {
      for (let w = 0; w < words; w++) {
        const cur = state[w]!;
        const next = (cur << 1) | carry;
        shifted[w] = next;
        state[w] = next & anyMask[w]!;
        carry = cur >>> 31;
      }
      const own = sparse.get(ch);
      if (own) {
        for (const p of own) {
          const bit = 1 << (p & 31);
          if (shifted[p >>> 5]! & bit) state[p >>> 5]! |= bit;
        }
      }
    }
    if (state[lastWord]! & lastBit) return i - m + 1;
  }
  return -1;
}

function matchLikeSegments(
  input: string,
  segments: LikeSegment[],
  caseInsensitive: boolean
): boolean {
  const s = Array.from(input);
  if (caseInsensitive) {
    for (let i = 0; i < s.length; i++) s[i] = foldLikeChar(s[i]!);
  }
  const first = segments[0]!.tokens;
  if (segments.length === 1) {
    // No `%`: the whole input has to match element by element.
    return s.length === first.length && likeSegmentMatchesAt(s, first, 0);
  }
  // The part before the first `%` is anchored at the start and the part after the last
  // `%` at the end. Each segment in between takes its leftmost match after the previous
  // one; taking the leftmost leaves the most room for the rest, so no backtracking is needed.
  const last = segments[segments.length - 1]!.tokens;
  const limit = s.length - last.length;
  if (first.length > limit) return false;
  if (!likeSegmentMatchesAt(s, first, 0)) return false;
  if (!likeSegmentMatchesAt(s, last, limit)) return false;
  let pos = first.length;
  for (let k = 1; k < segments.length - 1; k++) {
    const seg = segments[k]!;
    const at = findLikeSegment(s, seg, pos, limit);
    if (at < 0) return false;
    pos = at + seg.tokens.length;
  }
  return true;
}

/**
 * SQL LIKE / ILIKE matcher without regular expressions and without backtracking.
 * Time is linear in the input for patterns whose segments have no `_`, and
 * O(input x segment / 32) for segments that do; memory is linear in the pattern.
 * Matches by code point (`_` is one emoji, not half of one) and ILIKE uses simple case
 * mapping only, like Postgres.
 */
export function matchSqlLike(
  input: string,
  pattern: string,
  caseInsensitive: boolean
): boolean {
  return compileLikeRegex(pattern, caseInsensitive).test(input);
}

function isPureAscii(s: string): boolean {
  for (let i = 0; i < s.length; i++) {
    if (s.charCodeAt(i) >= 128) return false;
  }
  return true;
}

function buildLiteralOnlyLikeFastMatcher(
  segments: LikeSegment[],
  caseInsensitive: boolean
): LikeMatcher | null {
  for (let i = 0; i < segments.length; i++) {
    if (segments[i]!.wild !== null) return null;
  }
  const lits = segments.map((seg) => (seg.tokens as string[]).join(""));
  if (caseInsensitive) {
    // Only use native ASCII toLowerCase fast path when every pattern literal is pure ASCII;
    // non-ASCII inputs fall back to full code-point `matchLikeSegments` for exact PG folding.
    for (let i = 0; i < lits.length; i++) {
      if (!isPureAscii(lits[i]!)) return null;
    }
  }

  const matchExactStr = (text: string): boolean => {
    if (lits.length === 1) {
      return text === lits[0]!;
    }
    const first = lits[0]!;
    const last = lits[lits.length - 1]!;
    const limit = text.length - last.length;
    if (first.length > limit) return false;
    if (first.length > 0 && !text.startsWith(first)) return false;
    if (last.length > 0 && !text.endsWith(last)) return false;
    let pos = first.length;
    for (let k = 1; k < lits.length - 1; k++) {
      const mid = lits[k]!;
      if (mid.length === 0) continue;
      const at = text.indexOf(mid, pos);
      if (at < 0 || at + mid.length > limit) return false;
      pos = at + mid.length;
    }
    return true;
  };

  if (!caseInsensitive) {
    return { test: matchExactStr };
  }
  return {
    test: (input: string) =>
      isPureAscii(input)
        ? matchExactStr(input.toUpperCase())
        : matchLikeSegments(input, segments, true),
  };
}

function compileLikeRegex(pattern: string, caseInsensitive: boolean): LikeMatcher {
  const cacheKey = `${caseInsensitive ? "i" : "s"}:${pattern}`;
  const cached = likeMatcherCache.get(cacheKey);
  if (cached) return cached;

  const segments = compileLikeSegments(pattern, caseInsensitive);
  const matcher: LikeMatcher =
    buildLiteralOnlyLikeFastMatcher(segments, caseInsensitive) ?? {
      test: (input: string) => matchLikeSegments(input, segments, caseInsensitive),
    };
  if (
    likeMatcherCache.size >= 1024 ||
    likeMatcherCacheChars + pattern.length > LIKE_CACHE_MAX_CHARS
  ) {
    likeMatcherCache.clear();
    likeMatcherCacheChars = 0;
  }
  if (pattern.length <= LIKE_CACHE_MAX_CHARS) {
    likeMatcherCache.set(cacheKey, matcher);
    likeMatcherCacheChars += pattern.length;
  }
  return matcher;
}

/** Postgres counts Unicode characters, and ignores trailing ASCII spaces in comparisons. */
export function toBpchar(text: string, length: number | undefined): string {
  return trimBpcharText(fitBpchar(text, length, false));
}

export function padBpcharText(text: string, length: number | undefined): string {
  return fitBpchar(text, length, true);
}

function fitBpchar(text: string, length: number | undefined, pad: boolean): string {
  if (length === undefined) return text;
  let remaining = length;
  let end = 0;
  for (const ch of text) {
    if (remaining === 0) return text.slice(0, end);
    end += ch.length;
    remaining--;
  }
  if (!pad) return text;
  chargeBuiltValue(text.length + remaining, "a cast to char(n)");
  return text + " ".repeat(remaining);
}

export function codePointLength(s: string): number {
  let n = 0;
  for (const _ of s) n++;
  return n;
}

function toArrayVal(v: unknown): unknown[] {
  if (Array.isArray(v)) return v;
  if (typeof v === "string" && v.trim().startsWith("{")) {
    return parsePgArrayLiteral(v);
  }
  return [v];
}

function evalContains(container: unknown, subset: unknown, sqlArrays = false): boolean {
  if (container === JSON_NULL || subset === JSON_NULL) {
    if (container === subset) return true;
    // A jsonb array contains a scalar that is one of its elements: '[null]' @> 'null'.
    return (
      !sqlArrays &&
      subset === JSON_NULL &&
      Array.isArray(container) &&
      container.some((el) => el === null)
    );
  }
  if (
    typeof container === "object" &&
    container !== null &&
    !Array.isArray(container) &&
    typeof subset === "object" &&
    subset !== null &&
    !Array.isArray(subset)
  ) {
    const containerObj = container as Record<string, unknown>;
    const subsetObj = subset as Record<string, unknown>;
    for (const [k, v] of Object.entries(subsetObj)) {
      if (!hasOwn(containerObj, k)) return false;
      const cv = containerObj[k];
      if (
        typeof cv === "object" &&
        cv !== null &&
        typeof v === "object" &&
        v !== null
      ) {
        if (!evalContains(cv, v, sqlArrays)) return false;
      } else if (cv === null || v === null) {
        if (cv !== v) return false;
      } else if (!sqlEquals(cv, v)) {
        return false;
      }
    }
    return true;
  }

  // SQL arrays are compared element by element whatever their dimensions:
  // '{{1,2},{3,4}}' @> '{4}' is true. A jsonb array nested in another is an element itself.
  const arrA = sqlArrays ? toArrayVal(container).flat(Infinity) : toArrayVal(container);
  const arrB = sqlArrays ? toArrayVal(subset).flat(Infinity) : toArrayVal(subset);
  // SQL array containment never matches a NULL element: ARRAY[NULL] <@ '{NULL}' is false.
  return arrB.every((itemB) =>
    (!sqlArrays || (itemB !== null && itemB !== undefined)) &&
    arrA.some((itemA) => {
      if (sqlArrays && (itemA === null || itemA === undefined)) return false;
      if (
        typeof itemA === "object" &&
        itemA !== null &&
        !(itemA instanceof PgNumeric) &&
        typeof itemB === "object" &&
        typeof itemB !== "function" &&
        itemB !== null &&
        !(itemB instanceof PgNumeric)
      ) {
        return evalContains(itemA, itemB, sqlArrays);
      }
      return sqlEquals(itemA, itemB);
    })
  );
}

function evalArrayOverlap(a: unknown, b: unknown): boolean {
  // && exists for SQL arrays only, and looks at the elements whatever the dimensions.
  const arrA = toArrayVal(a).flat(Infinity);
  const arrB = toArrayVal(b).flat(Infinity);
  return arrA.some(
    (itemA) =>
      itemA !== null &&
      arrB.some((itemB) => itemB !== null && sqlEquals(itemA, itemB))
  );
}
