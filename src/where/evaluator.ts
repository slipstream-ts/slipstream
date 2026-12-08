/**
 * PostgreSQL-faithful 3-valued SQL WHERE evaluator, column dependency analyzer,
 * subquery membership evaluator, and O(1) conjunctive equality extractor for Shape routing.
 */

import { coerceTypedValue, parsePgArrayLiteral } from "../pg/oids.ts";
import type { RelationColumn, RelationInfo, RowData } from "../types.ts";
import {
  parseWhereClauseWithSubqueries,
  type SubquerySpec,
  type WhereAst,
} from "./parser.ts";

export type SubqueryValueSets = ReadonlyMap<number, ReadonlySet<string>>;

export interface CompiledWhereFilter {
  readonly sql: string;
  readonly ast: WhereAst;
  readonly subqueries: readonly SubquerySpec[];
  readonly referencedColumns: ReadonlySet<string>;
  evaluate(
    row: RowData,
    relation?: RelationInfo,
    subqueryValues?: SubqueryValueSets
  ): boolean;
  extractStaticEqualities(): ReadonlyMap<string, string>;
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

export function compileWhereClause(
  whereSql: string,
  params?: Record<string, unknown>
): CompiledWhereFilter {
  const { ast, subqueries } = parseWhereClauseWithSubqueries(whereSql);
  const referencedColumns = new Set<string>();
  collectColumns(ast, referencedColumns);
  const precompiled = precompileWhereAst(ast, params);

  let cachedEqualities: Map<string, string> | null = null;

  return {
    sql: whereSql,
    ast,
    subqueries,
    referencedColumns,
    evaluate(
      row: RowData,
      relation?: RelationInfo,
      subqueryValues?: SubqueryValueSets
    ): boolean {
      const colMap = relation ? buildColumnMap(relation) : undefined;
      const result = evalExpr(
        ast,
        row,
        params,
        colMap,
        subqueryValues,
        precompiled
      );
      return toSqlTriBool(result) === true;
    },
    extractStaticEqualities(): ReadonlyMap<string, string> {
      if (!cachedEqualities) {
        cachedEqualities = new Map<string, string>();
        collectConjunctiveEqualities(ast, params, cachedEqualities);
      }
      return cachedEqualities;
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
  out: Map<string, string>
): void {
  if (ast.kind === "binary" && ast.op === "AND") {
    collectConjunctiveEqualities(ast.left, params, out);
    collectConjunctiveEqualities(ast.right, params, out);
    return;
  }

  if (ast.kind === "binary" && ast.op === "=") {
    const pair =
      matchColAndConst(ast.left, ast.right, params) ??
      matchColAndConst(ast.right, ast.left, params);
    if (pair && !out.has(pair.col)) {
      out.set(pair.col, pair.val);
    }
  }
}

function unwrapCast(node: WhereAst): WhereAst {
  return node.kind === "cast" ? unwrapCast(node.expr) : node;
}

function matchColAndConst(
  colSide: WhereAst,
  valSide: WhereAst,
  params: Record<string, unknown> | undefined
): { col: string; val: string } | null {
  const c = unwrapCast(colSide);
  if (c.kind !== "column") return null;

  const v = unwrapCast(valSide);
  if (v.kind === "literal" && v.value !== null) {
    return { col: c.name, val: canonicalIndexString(v.value) };
  }
  if (v.kind === "param") {
    const bound = resolveParam(params, v.index);
    if (bound !== null && bound !== undefined && typeof bound !== "object") {
      return { col: c.name, val: canonicalIndexString(bound) };
    }
  }
  return null;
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
  allStringsSet: Set<string> | null;
  allNumbersSet: Set<number> | null;
}

interface PrecompiledWhereContext {
  likeRegexByNode: Map<WhereAst, LikeMatcher | "NULL">;
  inListByNode: Map<WhereAst, PrecompiledInList>;
}

const EMPTY_STATIC_ROW: RowData = Object.freeze({});

function isStaticAst(ast: WhereAst): boolean {
  switch (ast.kind) {
    case "literal":
    case "param":
      return true;
    case "cast":
    case "unary":
      return isStaticAst(ast.expr);
    case "array":
    case "row_tuple":
      return ast.elements.every(isStaticAst);
    default:
      return false;
  }
}

function precompileWhereAst(
  root: WhereAst,
  params: Record<string, unknown> | undefined
): PrecompiledWhereContext {
  const ctx: PrecompiledWhereContext = {
    likeRegexByNode: new Map(),
    inListByNode: new Map(),
  };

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
      case "quantified":
        visit(ast.left);
        visit(ast.right);
        break;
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
          let hasNull = false;
          const nonNullValues: unknown[] = [];
          let allStrings = true;
          let allNumbers = true;
          for (const itemAst of ast.list) {
            const val = evalExpr(itemAst, EMPTY_STATIC_ROW, params, undefined);
            if (val === null || val === undefined) {
              hasNull = true;
            } else {
              nonNullValues.push(val);
              if (typeof val !== "string") allStrings = false;
              if (typeof val !== "number" || Number.isNaN(val)) {
                allNumbers = false;
              }
            }
          }
          ctx.inListByNode.set(ast, {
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
        break;
      }
      case "like": {
        visit(ast.expr);
        visit(ast.pattern);
        if (isStaticAst(ast.pattern)) {
          const pat = evalExpr(
            ast.pattern,
            EMPTY_STATIC_ROW,
            params,
            undefined
          );
          ctx.likeRegexByNode.set(
            ast,
            pat === null || pat === undefined
              ? "NULL"
              : compileLikeRegex(String(pat), ast.caseInsensitive)
          );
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
          const pat = evalExpr(
            ast.args[1]!,
            EMPTY_STATIC_ROW,
            params,
            undefined
          );
          ctx.likeRegexByNode.set(
            ast,
            pat === null || pat === undefined
              ? "NULL"
              : compileLikeRegex(String(pat), ast.fnName === "ILIKE")
          );
        }
        break;
      }
      case "column":
      case "literal":
      case "param":
        break;
    }
  };

  visit(root);
  return ctx;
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
      return ast.value;

    case "param":
      return resolveParam(params, ast.index);

    case "column": {
      if (!(ast.name in row)) return null;
      const raw = row[ast.name];
      if (raw === null || raw === undefined) return null;
      const meta = colMap?.get(ast.name);
      if (meta) {
        return coerceTypedValue(raw, meta.typeName, meta.dimensions ?? 0);
      }
      return raw;
    }

    case "row_tuple":
    case "array":
      return ast.elements.map((el) =>
        evalExpr(el, row, params, colMap, subqueryValues, precompiled)
      );

    case "cast": {
      const inner = evalExpr(
        ast.expr,
        row,
        params,
        colMap,
        subqueryValues,
        precompiled
      );
      if (inner === null || inner === undefined) return null;
      const pgType = PG_CAST_ALIASES[ast.targetType] ?? ast.targetType;
      return coerceTypedValue(inner, pgType, ast.isArray ? 1 : 0);
    }

    case "unary": {
      const v = evalExpr(
        ast.expr,
        row,
        params,
        colMap,
        subqueryValues,
        precompiled
      );
      if (ast.op === "NOT") {
        const b = toSqlTriBool(v);
        return b === null ? null : !b;
      }
      if (v === null || v === undefined) return null;
      const num = typeof v === "bigint" ? v : Number(v);
      return ast.op === "-" ? -num : +Number(num);
    }

    case "is": {
      const v = evalExpr(
        ast.expr,
        row,
        params,
        colMap,
        subqueryValues,
        precompiled
      );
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
      const l = evalExpr(
        ast.left,
        row,
        params,
        colMap,
        subqueryValues,
        precompiled
      );
      const r = evalExpr(
        ast.right,
        row,
        params,
        colMap,
        subqueryValues,
        precompiled
      );
      const lNull = l === null || l === undefined;
      const rNull = r === null || r === undefined;
      let same: boolean;
      if (lNull && rNull) {
        same = true;
      } else if (lNull || rNull) {
        same = false;
      } else {
        same = sqlCompare(l, r) === 0;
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

      const l = evalExpr(
        ast.left,
        row,
        params,
        colMap,
        subqueryValues,
        precompiled
      );
      const r = evalExpr(
        ast.right,
        row,
        params,
        colMap,
        subqueryValues,
        precompiled
      );
      if (l === null || l === undefined || r === null || r === undefined) {
        return null;
      }

      switch (ast.op) {
        case "=":
          return sqlEquals(l, r);
        case "!=":
          return !sqlEquals(l, r);
        case "<":
          return sqlCompare(l, r) < 0;
        case "<=":
          return sqlCompare(l, r) <= 0;
        case ">":
          return sqlCompare(l, r) > 0;
        case ">=":
          return sqlCompare(l, r) >= 0;
        case "||": {
          if (Array.isArray(l) && Array.isArray(r)) {
            return [...l, ...r];
          }
          if (Array.isArray(l)) {
            return [...l, r];
          }
          if (Array.isArray(r)) {
            return [l, ...r];
          }
          return `${String(l)}${String(r)}`;
        }
        case "+":
          return Number(l) + Number(r);
        case "-":
          return Number(l) - Number(r);
        case "*":
          return Number(l) * Number(r);
        case "/": {
          const denom = Number(r);
          return denom === 0 ? null : Number(l) / denom;
        }
        case "%": {
          const denom = Number(r);
          return denom === 0 ? null : Number(l) % denom;
        }
        case "@>":
          return evalContains(l, r);
        case "<@":
          return evalContains(r, l);
        case "&&":
          return evalArrayOverlap(l, r);
      }
      return null;
    }

    case "in": {
      const leftVal = evalExpr(
        ast.expr,
        row,
        params,
        colMap,
        subqueryValues,
        precompiled
      );
      if (leftVal === null || leftVal === undefined) return null;

      const staticIn = precompiled?.inListByNode.get(ast);
      if (staticIn !== undefined) {
        if (staticIn.allStringsSet && typeof leftVal === "string") {
          if (staticIn.allStringsSet.has(leftVal)) {
            return ast.not ? false : true;
          }
          return staticIn.hasNull ? null : ast.not ? true : false;
        }
        if (
          staticIn.allNumbersSet &&
          typeof leftVal === "number" &&
          !Number.isNaN(leftVal)
        ) {
          if (staticIn.allNumbersSet.has(leftVal)) {
            return ast.not ? false : true;
          }
          return staticIn.hasNull ? null : ast.not ? true : false;
        }
        for (let i = 0; i < staticIn.nonNullValues.length; i++) {
          if (sqlEquals(leftVal, staticIn.nonNullValues[i])) {
            return ast.not ? false : true;
          }
        }
        return staticIn.hasNull ? null : ast.not ? true : false;
      }

      let sawNull = false;
      for (const itemAst of ast.list) {
        const itemVal = evalExpr(
          itemAst,
          row,
          params,
          colMap,
          subqueryValues,
          precompiled
        );
        if (itemVal === null || itemVal === undefined) {
          sawNull = true;
          continue;
        }
        if (sqlEquals(leftVal, itemVal)) {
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
        const encoded = encodeSubqueryTupleKey(tupleVals);
        if (!anyNull && set.has(encoded)) {
          return ast.not ? false : true;
        }
        if (anyNull) return null;
        return ast.not ? true : false;
      }

      const leftVal = evalExpr(
        ast.expr,
        row,
        params,
        colMap,
        subqueryValues,
        precompiled
      );
      if (leftVal === null || leftVal === undefined) {
        return null;
      }
      const encoded = namespaceSubqueryScalar(leftVal);
      if (set.has(encoded)) {
        return ast.not ? false : true;
      }
      if (set.has("NULL")) {
        return null;
      }
      return ast.not ? true : false;
    }

    case "between": {
      const v = evalExpr(
        ast.expr,
        row,
        params,
        colMap,
        subqueryValues,
        precompiled
      );
      const low = evalExpr(
        ast.low,
        row,
        params,
        colMap,
        subqueryValues,
        precompiled
      );
      const high = evalExpr(
        ast.high,
        row,
        params,
        colMap,
        subqueryValues,
        precompiled
      );

      const geLow =
        v === null || v === undefined || low === null || low === undefined
          ? null
          : sqlCompare(v, low) >= 0;
      const leHigh =
        v === null || v === undefined || high === null || high === undefined
          ? null
          : sqlCompare(v, high) <= 0;

      let res: boolean | null;
      if (geLow === false || leHigh === false) res = false;
      else if (geLow === true && leHigh === true) res = true;
      else res = null;

      if (res === null) return null;
      return ast.not ? !res : res;
    }

    case "like": {
      const target = evalExpr(
        ast.expr,
        row,
        params,
        colMap,
        subqueryValues,
        precompiled
      );
      if (target === null || target === undefined) {
        return null;
      }
      const preRegex = precompiled?.likeRegexByNode.get(ast);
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
      const regex = compileLikeRegex(String(pat), ast.caseInsensitive);
      const matched = regex.test(String(target));
      return ast.not ? !matched : matched;
    }

    case "quantified": {
      const leftVal = evalExpr(
        ast.left,
        row,
        params,
        colMap,
        subqueryValues,
        precompiled
      );
      const rightRaw = evalExpr(
        ast.right,
        row,
        params,
        colMap,
        subqueryValues,
        precompiled
      );
      if (rightRaw === null || rightRaw === undefined) return null;
      const arr = Array.isArray(rightRaw)
        ? rightRaw
        : typeof rightRaw === "string"
          ? parsePgArrayLiteral(rightRaw)
          : [rightRaw];

      if (arr.length === 0) {
        return ast.quantifier === "ALL";
      }
      if (leftVal === null || leftVal === undefined) {
        return null;
      }

      let sawNull = false;
      for (const el of arr) {
        if (el === null || el === undefined) {
          sawNull = true;
          continue;
        }
        const ok = applyComparisonOp(ast.op, leftVal, el);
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
        for (const argAst of ast.args) {
          const val = evalExpr(
            argAst,
            row,
            params,
            colMap,
            subqueryValues,
            precompiled
          );
          if (val !== null && val !== undefined) return val;
        }
        return null;
      }

      if (ast.fnName === "LIKE" || ast.fnName === "ILIKE") {
        if (ast.args.length < 2) return null;
        const preRegex = precompiled?.likeRegexByNode.get(ast);
        if (preRegex !== undefined) {
          const target = evalExpr(
            ast.args[0]!,
            row,
            params,
            colMap,
            subqueryValues,
            precompiled
          );
          if (target === null || target === undefined || preRegex === "NULL") {
            return null;
          }
          return preRegex.test(String(target));
        }
      }

      const args = ast.args.map((a) =>
        evalExpr(a, row, params, colMap, subqueryValues, precompiled)
      );
      switch (ast.fnName) {
        case "GREATEST": {
          let best: unknown = null;
          for (const a of args) {
            if (a === null || a === undefined) continue;
            if (best === null || sqlCompare(a, best) > 0) {
              best = a;
            }
          }
          return best;
        }
        case "LEAST": {
          let best: unknown = null;
          for (const a of args) {
            if (a === null || a === undefined) continue;
            if (best === null || sqlCompare(a, best) < 0) {
              best = a;
            }
          }
          return best;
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
            sqlEquals(args[0], args[1])
          ) {
            return null;
          }
          return args[0];
        }
        case "LOWER":
          return args[0] === null || args[0] === undefined
            ? null
            : String(args[0]).toLowerCase();
        case "UPPER":
          return args[0] === null || args[0] === undefined
            ? null
            : String(args[0]).toUpperCase();
        case "LENGTH":
        case "CHAR_LENGTH":
        case "CHARACTER_LENGTH":
          // Postgres counts characters (code points), not UTF-16 code units.
          return args[0] === null || args[0] === undefined
            ? null
            : codePointLength(String(args[0]));
        case "TRIM":
        case "BTRIM":
          // Postgres trim()/btrim() strip spaces only, not tabs/newlines.
          return args[0] === null || args[0] === undefined
            ? null
            : String(args[0]).replace(/^ +| +$/g, "");
        case "ABS":
          return args[0] === null || args[0] === undefined
            ? null
            : Math.abs(Number(args[0]));
        case "CONCAT":
          return args
            .filter((a) => a !== null && a !== undefined)
            .map(String)
            .join("");
        default:
          throw new Error(
            `Unsupported SQL function in WHERE clause: ${ast.fnName}()`
          );
      }
    }
  }
}

function applyComparisonOp(
  op: "=" | "!=" | "<" | "<=" | ">" | ">=",
  a: unknown,
  b: unknown
): boolean {
  switch (op) {
    case "=":
      return sqlEquals(a, b);
    case "!=":
      return !sqlEquals(a, b);
    case "<":
      return sqlCompare(a, b) < 0;
    case "<=":
      return sqlCompare(a, b) <= 0;
    case ">":
      return sqlCompare(a, b) > 0;
    case ">=":
      return sqlCompare(a, b) >= 0;
  }
}

export function sqlEquals(a: unknown, b: unknown): boolean {
  if (a === b) return true;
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
  if (
    typeof a === "object" &&
    typeof b === "object" &&
    a !== null &&
    b !== null &&
    !Array.isArray(a) &&
    !Array.isArray(b)
  ) {
    const aRec = a as Record<string, unknown>;
    const bRec = b as Record<string, unknown>;
    const aKeys = Object.keys(aRec);
    const bKeys = Object.keys(bRec);
    if (aKeys.length !== bKeys.length) return false;
    for (const k of aKeys) {
      if (!Object.prototype.hasOwnProperty.call(bRec, k)) return false;
      if (!sqlEquals(aRec[k], bRec[k])) return false;
    }
    return true;
  }
  return String(a) === String(b);
}

export function sqlCompareValues(a: unknown, b: unknown): number {
  return sqlCompare(a, b);
}

function sqlCompare(a: unknown, b: unknown): number {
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
  const sa = String(a);
  const sb = String(b);
  return sa < sb ? -1 : sa > sb ? 1 : 0;
}

interface LikeMatcher {
  test(input: string): boolean;
}

/** One pattern element: a literal code point, `_` (any one code point) or `%` (any run). */
type LikeToken = string | typeof LIKE_ANY_ONE | typeof LIKE_ANY_RUN;
const LIKE_ANY_ONE = Symbol("_");
const LIKE_ANY_RUN = Symbol("%");

const likeMatcherCache = new Map<string, LikeMatcher>();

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

function tokenizeLikePattern(
  pattern: string,
  caseInsensitive: boolean
): LikeToken[] {
  // `Array.from` splits by code point, so a surrogate pair (e.g. an emoji) is one
  // character, as it is to Postgres. A lone surrogate stays a character of its own.
  const chars = Array.from(pattern);
  const tokens: LikeToken[] = [];
  for (let i = 0; i < chars.length; i++) {
    const ch = chars[i]!;
    if (ch === "\\" && i + 1 < chars.length) {
      i++;
      tokens.push(caseInsensitive ? foldLikeChar(chars[i]!) : chars[i]!);
    } else if (ch === "%") {
      if (tokens[tokens.length - 1] !== LIKE_ANY_RUN) tokens.push(LIKE_ANY_RUN);
    } else if (ch === "_") {
      tokens.push(LIKE_ANY_ONE);
    } else {
      tokens.push(caseInsensitive ? foldLikeChar(ch) : ch);
    }
  }
  return tokens;
}

function matchLikeTokens(
  input: string,
  tokens: LikeToken[],
  caseInsensitive: boolean
): boolean {
  const s = Array.from(input);
  let si = 0;
  let pi = 0;
  let starPi = -1;
  let starSi = 0;

  while (si < s.length) {
    const token = pi < tokens.length ? tokens[pi] : undefined;
    if (token === LIKE_ANY_RUN) {
      starPi = pi;
      pi++;
      starSi = si;
      continue;
    }
    if (
      token !== undefined &&
      (token === LIKE_ANY_ONE ||
        token === (caseInsensitive ? foldLikeChar(s[si]!) : s[si]))
    ) {
      si++;
      pi++;
      continue;
    }
    if (starPi === -1) return false;
    // Backtrack: let the last `%` swallow one more character.
    starSi++;
    si = starSi;
    pi = starPi + 1;
  }

  while (pi < tokens.length && tokens[pi] === LIKE_ANY_RUN) pi++;
  return pi === tokens.length;
}

/**
 * SQL LIKE / ILIKE matcher. Runs in O(N*M) with a single backtrack point, so it is
 * immune to the catastrophic backtracking a RegExp translation has on patterns
 * such as `%a%a%a%a%b`. Matches by code point (`_` is one emoji, not half of one)
 * and ILIKE uses simple case mapping only, like Postgres.
 */
export function matchSqlLike(
  input: string,
  pattern: string,
  caseInsensitive: boolean
): boolean {
  return matchLikeTokens(
    input,
    tokenizeLikePattern(pattern, caseInsensitive),
    caseInsensitive
  );
}

function compileLikeRegex(pattern: string, caseInsensitive: boolean): LikeMatcher {
  const cacheKey = `${caseInsensitive ? "i" : "s"}:${pattern}`;
  const cached = likeMatcherCache.get(cacheKey);
  if (cached) return cached;

  const tokens = tokenizeLikePattern(pattern, caseInsensitive);
  const matcher: LikeMatcher = {
    test: (input: string) => matchLikeTokens(input, tokens, caseInsensitive),
  };
  if (likeMatcherCache.size > 1024) {
    likeMatcherCache.clear();
  }
  likeMatcherCache.set(cacheKey, matcher);
  return matcher;
}

function codePointLength(s: string): number {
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

function evalContains(container: unknown, subset: unknown): boolean {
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
      if (!(k in containerObj)) return false;
      const cv = containerObj[k];
      if (
        typeof cv === "object" &&
        cv !== null &&
        typeof v === "object" &&
        v !== null
      ) {
        if (!evalContains(cv, v)) return false;
      } else if (cv === null || v === null) {
        if (cv !== v) return false;
      } else if (!sqlEquals(cv, v)) {
        return false;
      }
    }
    return true;
  }

  const arrA = toArrayVal(container);
  const arrB = toArrayVal(subset);
  return arrB.every((itemB) =>
    arrA.some((itemA) => {
      if (
        typeof itemA === "object" &&
        itemA !== null &&
        typeof itemB === "object" &&
        typeof itemB !== "function" &&
        itemB !== null
      ) {
        return evalContains(itemA, itemB);
      }
      return sqlEquals(itemA, itemB);
    })
  );
}

function evalArrayOverlap(a: unknown, b: unknown): boolean {
  const arrA = toArrayVal(a);
  const arrB = toArrayVal(b);
  return arrA.some(
    (itemA) =>
      itemA !== null &&
      arrB.some((itemB) => itemB !== null && sqlEquals(itemA, itemB))
  );
}
