/**
 * Static SQL types for WHERE-clause AST nodes, and Postgres-exact typed operations.
 *
 * Postgres decides what `a / b` or `a < b` means from the operand *types* (int / numeric /
 * float / text), not from the runtime values. JS numbers can't tell `int4 3` from
 * `float8 3`, so the evaluator asks `nodeInfo()` for the static type of each node, inferred
 * from the relation's column types and literal kinds the same way Postgres resolves them:
 * - integer literal -> int, decimal literal (`1.5`, `1e3`) -> numeric, `'...'`/`$n` -> unknown
 * - unknown adopts the other operand's type; int + numeric -> numeric; anything + float -> float8
 */

import { parsePgArrayLiteral } from "../pg/oids.ts";
import type { PgCollationInfo, RelationColumn, RelationInfo } from "../types.ts";
import {
  NUMERIC_MAX_INPUT_EXPONENT,
  NUMERIC_MAX_TOTAL_INPUT_EXPONENT,
  PgNumeric,
  asciiLower,
  asciiUpper,
  compareCodePoints,
  compareFloat,
  floatTextParts,
  formatPgFloat,
  normalizeInt,
  numericExponentMagnitude,
  numericExponentOutOfRange,
  parsePgFloat,
  parsePgInteger,
  roundHalfEven,
  roundToFloat4,
} from "./numeric.ts";
import type { WhereAst } from "./parser.ts";

export type SqlType =
  | "int"
  | "numeric"
  | "float4"
  | "float8"
  | "text"
  | "bool"
  | "unknown"
  | "other";

export interface NodeInfo {
  readonly type: SqlType;
  /** For comparison-like nodes: the type both operands are compared as. */
  readonly domain?: SqlType;
  /** BETWEEN only: domain of the `<= high` half (Postgres resolves each half separately). */
  readonly domainHigh?: SqlType;
  /**
   * IN only: comparison domain per list item. Postgres resolves the items without column
   * references together with the left side, and each item that references a column as its
   * own `=` comparison (transformAExprIn).
   */
  readonly itemDomains?: readonly SqlType[];
  /** Collation that applies to a text-valued node (column-derived, else undefined = default). */
  readonly collation?: PgCollationInfo;
  /**
   * Set when an operand of a comparison, containment, `||`, IN, BETWEEN or
   * COALESCE/NULLIF/GREATEST/LEAST is an array: the element type an untyped literal or
   * parameter next to it is read as (`rs = '{0.1}'` compares two real[] values).
   */
  readonly arrayElem?: SqlType;
}

export type ColumnMap = Map<string, RelationColumn>;

const INT_TYPES = new Set(["int2", "int4", "int8", "oid", "integer", "int", "smallint", "bigint"]);
const TEXT_TYPES = new Set(["text", "varchar", "bpchar", "name", "char", "character varying"]);

/** Maps a Postgres type name (column type or cast target) to its evaluation family. */
export function sqlTypeOfPgType(typeName: string, dims = 0): SqlType {
  if (dims > 0) return "other";
  if (INT_TYPES.has(typeName)) return "int";
  if (typeName === "numeric" || typeName === "decimal") return "numeric";
  if (typeName === "float8" || typeName === "double" || typeName === "double precision") {
    return "float8";
  }
  if (typeName === "float4" || typeName === "real") return "float4";
  if (TEXT_TYPES.has(typeName)) return "text";
  if (typeName === "bool" || typeName === "boolean") return "bool";
  return "other";
}

function isNumberFamily(t: SqlType): boolean {
  return t === "int" || t === "numeric" || t === "float4" || t === "float8";
}

/** Common type of two operands, as Postgres resolves comparisons and CASE/COALESCE/UNION. */
export function commonType(a: SqlType, b: SqlType): SqlType {
  if (a === b) return a;
  if (a === "unknown") return b;
  if (b === "unknown") return a;
  if (isNumberFamily(a) && isNumberFamily(b)) {
    if (a === "float4" || a === "float8" || b === "float4" || b === "float8") return "float8";
    return "numeric"; // int + numeric
  }
  return "other";
}

const NUMBER_RANK: Partial<Record<SqlType, number>> = { int: 0, numeric: 1, float4: 2, float8: 3 };

/**
 * Common type of a set of values, as Postgres's select_common_type resolves COALESCE,
 * GREATEST/LEAST, CASE, ARRAY[...] and IN lists. Unlike operator resolution (`commonType`),
 * real stays real when mixed with integers or numeric: coalesce(r, 0.1) is real, while
 * r = 0.1 compares as float8.
 */
export function unionType(a: SqlType, b: SqlType): SqlType {
  const ra = NUMBER_RANK[a];
  const rb = NUMBER_RANK[b];
  if (ra !== undefined && rb !== undefined) return ra >= rb ? a : b;
  return commonType(a, b);
}

/** Result type of an arithmetic operator. */
function arithmeticType(op: string, a: SqlType, b: SqlType): SqlType {
  if (a === "unknown" && b === "unknown") return "unknown";
  if (a === "unknown") a = b;
  if (b === "unknown") b = a;
  if (!isNumberFamily(a) || !isNumberFamily(b)) return "other";
  if (op === "%" && (a.startsWith("float") || b.startsWith("float"))) return "other";
  if (a === "float4" && b === "float4") return "float4";
  return commonType(a, b);
}

/** Collapses an unresolved comparison domain: two unknowns compare as text in Postgres. */
function comparisonDomain(t: SqlType): SqlType {
  return t === "unknown" ? "text" : t;
}

/**
 * Comparison domain of each field pair of `(a, b) op (c, d)`: Postgres compares row
 * constructors field by field, each pair with its own operator. Undefined unless both nodes
 * are row constructors of the same length.
 */
export function rowFieldDomains(
  left: WhereAst,
  right: WhereAst,
  colMap: ColumnMap | undefined
): SqlType[] | undefined {
  if (left.kind !== "row_tuple" || right.kind !== "row_tuple") return undefined;
  if (left.elements.length !== right.elements.length) return undefined;
  return left.elements.map((el, i) =>
    comparisonDomain(commonType(nodeInfo(el, colMap).type, nodeInfo(right.elements[i]!, colMap).type))
  );
}

/**
 * Per field pair of two row constructors: the element type when either field is an array, so
 * that an untyped constant in the other field is read as that array type, as it is in a
 * comparison of its own (`(rs, i) = ('{0.1}', 1)` on a real[] column). Undefined when no field
 * is an array.
 */
export function rowFieldArrayElems(
  left: WhereAst,
  right: WhereAst,
  colMap: ColumnMap | undefined
): Array<SqlType | undefined> | undefined {
  if (left.kind !== "row_tuple" || right.kind !== "row_tuple") return undefined;
  if (left.elements.length !== right.elements.length) return undefined;
  let any = false;
  const elems = left.elements.map((el, i) => {
    let t: SqlType | undefined;
    for (const p of [el, right.elements[i]!]) {
      if (isArrayNode(p, colMap)) t = unionType(t ?? "unknown", arrayElementInfo(p, colMap).type);
    }
    if (t !== undefined) any = true;
    return t;
  });
  return any ? elems : undefined;
}

export type SubqueryKeyDomain = "numeric" | "float8" | "float4";

/**
 * How one column of `expr IN (SELECT column[::cast] ...)` is matched: the dependency keeps the
 * raw text of `column` (of type `colType`); the value compared is that column cast to
 * `castType` when the SELECT target has a cast; `domain` is the type the two sides are
 * compared in, undefined when the raw texts can be compared as they are.
 */
export interface SubqueryKeyPlan {
  domain: SubqueryKeyDomain | "int" | undefined;
  colType: SqlType;
  castType?: SqlType;
}

/**
 * The plan for each column, or undefined when the dependency column types are not known or a
 * cast is not one between number types (those keep the older matching by text forms).
 */
export function subqueryKeyPlans(
  exprTypes: SqlType[],
  columnTypes: (string | undefined)[] | undefined,
  columnCasts: (string | undefined)[] | undefined,
  castAliases: Record<string, string>
): SubqueryKeyPlan[] | undefined {
  if (!columnTypes || columnTypes.length !== exprTypes.length) return undefined;
  const plans: SubqueryKeyPlan[] = [];
  for (let i = 0; i < exprTypes.length; i++) {
    const name = columnTypes[i];
    if (name === undefined) return undefined;
    const colType = sqlTypeOfPgType(name);
    const exprType = exprTypes[i]!;
    const cast = columnCasts?.[i];
    if (cast === undefined) {
      plans.push({ domain: subqueryKeyDomain(exprType, colType), colType });
      continue;
    }
    const castType = sqlTypeOfPgType(castAliases[cast] ?? cast);
    if (!isNumberFamily(castType) || !isNumberFamily(colType)) return undefined;
    if (exprType !== "unknown" && !isNumberFamily(exprType)) return undefined;
    const domain = commonType(exprType === "unknown" ? castType : exprType, castType);
    plans.push({ domain: domain as SubqueryKeyPlan["domain"], colType, castType });
  }
  return plans;
}

/** One text per number in `domain`: see `canonicalNumberKey`; integers by their digits. */
export function subqueryNumberKey(
  domain: SubqueryKeyDomain | "int",
  v: unknown,
  from: SqlType
): string | null {
  if (domain !== "int") return canonicalNumberKey(domain, v, from);
  const n = toIntValue(v);
  return n === null ? null : String(n);
}

/**
 * The key of a dependency value for `plan`, from the raw text the dependency holds: read in the
 * column's type, cast as the SELECT target says, and brought to the comparison domain.
 */
export function subqueryDependencyKey(plan: SubqueryKeyPlan, raw: string): string | null {
  if (plan.domain === undefined) return null;
  if (plan.castType === undefined) return subqueryNumberKey(plan.domain, raw, plan.colType);
  let value: unknown;
  switch (plan.colType) {
    case "int":
      value = toIntValue(raw);
      break;
    case "numeric":
      value = toNumericValue(raw);
      break;
    default:
      value = toFloatValue(raw, plan.colType === "float4");
  }
  if (value === null) return null;
  const cast = castTyped(value, plan.colType, plan.castType);
  if (cast === null || cast === undefined) return null;
  return subqueryNumberKey(plan.domain, cast, plan.castType);
}

/**
 * The type `expr IN (SELECT column ...)` compares its two sides in, when that is a number type
 * whose text has more than one form for a value (or differs between the two sides' types):
 * real vs float8 compares as float8, numeric 1.5 equals 1.50. Undefined when the raw text of
 * both sides can be compared as it is (integers, text, booleans, ...).
 */
export function subqueryKeyDomain(exprType: SqlType, depType: SqlType): SubqueryKeyDomain | undefined {
  if (!isNumberFamily(depType)) return undefined;
  if (exprType !== "unknown" && !isNumberFamily(exprType)) return undefined;
  const domain = commonType(exprType, depType);
  return domain === "numeric" || domain === "float8" || domain === "float4" ? domain : undefined;
}

/**
 * One text per value of `domain`, for `v` of static type `from`: the float8 a real widens to,
 * a numeric without trailing zeros. Null when `v` is not a number of that type.
 */
export function canonicalNumberKey(domain: SubqueryKeyDomain, v: unknown, from: SqlType): string | null {
  if (domain === "numeric") {
    const n = toNumericValue(v);
    if (n === null) return null;
    const s = n.toString();
    return n.isFinite && s.includes(".") ? s.replace(/\.?0+$/, "") : s;
  }
  const d = toFloatValue(v, domain === "float4" || from === "float4");
  if (d === null) return null;
  return d === 0 ? "0" : formatPgFloat(d);
}

const infoMemo = new WeakMap<object, WeakMap<WhereAst, NodeInfo>>();
const NO_COLUMNS: ColumnMap = new Map();

const INFO = Symbol("electric-ts.nodeInfo");
type InfoSlot = { key: object; info: NodeInfo };

/** Static type info for `node`, memoized per relation column map. */
export function nodeInfo(node: WhereAst, colMap: ColumnMap | undefined): NodeInfo {
  const key = colMap ?? NO_COLUMNS;
  // One-entry cache on the node itself: a filter is almost always evaluated against a single
  // relation, and this keeps the per-row cost to a property read.
  const slot = (node as { [INFO]?: InfoSlot })[INFO];
  if (slot !== undefined && slot.key === key) return slot.info;
  const info = nodeInfoSlow(node, key, colMap);
  if (Object.isExtensible(node)) {
    Object.defineProperty(node, INFO, { value: { key, info }, writable: true, configurable: true });
  }
  return info;
}

function nodeInfoSlow(node: WhereAst, key: object, colMap: ColumnMap | undefined): NodeInfo {
  let memo = infoMemo.get(key);
  if (!memo) {
    memo = new WeakMap();
    infoMemo.set(key, memo);
  }
  let info = memo.get(node);
  if (!info) {
    info = inferNode(node, colMap);
    const arrayElem = arrayOperandElem(node, colMap);
    if (arrayElem !== undefined) info = { ...info, arrayElem };
    memo.set(node, info);
  }
  return info;
}

const BOOL: NodeInfo = { type: "bool" };
const OTHER: NodeInfo = { type: "other" };
const UNKNOWN: NodeInfo = { type: "unknown" };
const INT: NodeInfo = { type: "int" };
const NUMERIC: NodeInfo = { type: "numeric" };

function inferNode(node: WhereAst, colMap: ColumnMap | undefined): NodeInfo {
  switch (node.kind) {
    case "literal": {
      const v = node.value;
      if (v === null || typeof v === "string") return UNKNOWN;
      if (typeof v === "boolean") return BOOL;
      if (node.numericText !== undefined) return NUMERIC;
      return typeof v === "number" && !Number.isInteger(v) ? NUMERIC : INT;
    }
    case "param":
      return UNKNOWN;
    case "column": {
      const meta = colMap?.get(node.name);
      if (!meta) return OTHER;
      const type = sqlTypeOfPgType(meta.typeName, meta.dimensions ?? 0);
      return type === "text" || (meta.dimensions ?? 0) > 0
        ? { type, collation: meta.collation }
        : { type };
    }
    case "cast": {
      const inner = nodeInfo(node.expr, colMap);
      const type = node.isArray ? "other" : sqlTypeOfPgType(node.targetType);
      return type === "text" ? { type, collation: inner.collation } : { type };
    }
    case "unary": {
      if (node.op === "NOT") return BOOL;
      const t = nodeInfo(node.expr, colMap).type;
      // +'3' resolves to float8 + (the preferred numeric type); -'3' is ambiguous in Postgres.
      return { type: t === "unknown" && node.op === "+" ? "float8" : t };
    }
    case "binary": {
      const l = nodeInfo(node.left, colMap);
      const r = nodeInfo(node.right, colMap);
      switch (node.op) {
        case "AND":
        case "OR":
        case "@>":
        case "<@":
        case "&&":
          return BOOL;
        case "=":
        case "!=":
        case "<":
        case "<=":
        case ">":
        case ">=":
          return {
            type: "bool",
            domain: comparisonDomain(commonType(l.type, r.type)),
            collation: l.collation ?? r.collation,
          };
        case "||": {
          if (isArrayNode(node.left, colMap) || isArrayNode(node.right, colMap)) return OTHER;
          return { type: "text", collation: l.collation ?? r.collation };
        }
        default:
          return { type: arithmeticType(node.op, l.type, r.type) };
      }
    }
    case "is":
      return BOOL;
    case "is_distinct": {
      const l = nodeInfo(node.left, colMap);
      const r = nodeInfo(node.right, colMap);
      return {
        type: "bool",
        domain: comparisonDomain(commonType(l.type, r.type)),
        collation: l.collation ?? r.collation,
      };
    }
    case "in": {
      const e = nodeInfo(node.expr, colMap);
      let t = e.type;
      let collation = e.collation;
      const items = node.list.map((item) => nodeInfo(item, colMap));
      // Postgres compares column-free items as one `= ANY(array)` in their common type, but
      // only when there are at least two of them; otherwise every item gets its own `=`.
      const constant = node.list.map((item) => !referencesColumn(item));
      const grouped = constant.filter(Boolean).length > 1;
      node.list.forEach((_item, idx) => {
        if (constant[idx]) t = grouped ? unionType(t, items[idx]!.type) : commonType(t, items[idx]!.type);
        collation ??= items[idx]!.collation;
      });
      const constDomain = comparisonDomain(t);
      const itemDomains = node.list.map((_item, idx) =>
        constant[idx] && grouped
          ? constDomain
          : comparisonDomain(commonType(e.type, items[idx]!.type))
      );
      return { type: "bool", domain: constDomain, itemDomains, collation };
    }
    case "between": {
      const e = nodeInfo(node.expr, colMap);
      const lo = nodeInfo(node.low, colMap);
      const hi = nodeInfo(node.high, colMap);
      return {
        type: "bool",
        domain: comparisonDomain(commonType(e.type, lo.type)),
        domainHigh: comparisonDomain(commonType(e.type, hi.type)),
        collation: e.collation ?? lo.collation ?? hi.collation,
      };
    }
    case "quantified": {
      const l = nodeInfo(node.left, colMap);
      const elem = arrayElementInfo(node.right, colMap);
      return {
        type: "bool",
        domain: comparisonDomain(commonType(l.type, elem.type)),
        collation: l.collation ?? elem.collation,
      };
    }
    case "like": {
      const e = nodeInfo(node.expr, colMap);
      const p = nodeInfo(node.pattern, colMap);
      return { type: "bool", domain: "text", collation: e.collation ?? p.collation };
    }
    case "in_subquery":
      return BOOL;
    case "row_tuple":
    case "array":
      return OTHER;
    case "call": {
      const args = node.args.map((a) => nodeInfo(a, colMap));
      const firstCollation = args.find((a) => a.collation)?.collation;
      switch (node.fnName) {
        case "COALESCE":
        case "GREATEST":
        case "LEAST": {
          let t: SqlType = "unknown";
          for (const a of args) t = unionType(t, a.type);
          const domain = comparisonDomain(t);
          return { type: domain, domain, collation: firstCollation };
        }
        case "NULLIF": {
          const a = args[0]?.type ?? "unknown";
          const b = args[1]?.type ?? "unknown";
          const domain = comparisonDomain(commonType(a, b));
          // NULLIF returns the first argument of the implied `=`, which may have been promoted
          // to the second argument's type: NULLIF(1, 2.2) is numeric. real is not promoted,
          // because real = float8 has its own operator: NULLIF(r, 0.1) stays real.
          const type = a === "float4" && domain === "float8" ? "float4" : domain;
          return { type, domain, collation: firstCollation };
        }
        case "ABS": {
          // abs('...') resolves to abs(float8), the preferred numeric type.
          const t = args[0]?.type ?? "unknown";
          return { type: t === "unknown" ? "float8" : t };
        }
        case "LENGTH":
        case "CHAR_LENGTH":
        case "CHARACTER_LENGTH":
          return INT;
        case "LOWER":
        case "UPPER":
        case "TRIM":
        case "BTRIM":
        case "CONCAT":
          return { type: "text", collation: firstCollation };
        case "LIKE":
        case "ILIKE":
          return { type: "bool", domain: "text", collation: firstCollation };
        default:
          return OTHER;
      }
    }
  }
}

/** Functions that return a part of their first argument, in another case or trimmed. */
const TEXT_PART_FNS = new Set(["LOWER", "UPPER", "TRIM", "BTRIM"]);
/** Functions that return one of their arguments as it is. */
const WHOLE_ARGUMENT_FNS = new Set(["COALESCE", "GREATEST", "LEAST"]);

type TextSource = "row" | "constant" | "built";
const textSources = new WeakMap<WhereAst, TextSource>();

/**
 * Where the text of `node` comes from, for a text that is read as a number:
 * - "row": from values of the row. `t`, `lower(t)`, `t || u` and `coalesce(t, '0')` are: every
 *   character comes from a column, or the whole text is a constant of the where clause (which
 *   `findCollationProblems` holds to the limit for constants, see `wholeValueConstants`).
 * - "constant": a constant of the where clause.
 * - "built": anything else. In `t || 'e9999'` the where clause supplies part of the number, so
 *   the limit for constants still applies to the result.
 */
function textSource(node: WhereAst): TextSource {
  const known = textSources.get(node);
  if (known !== undefined) return known;
  const oneOf = (nodes: WhereAst[]): TextSource => {
    const sources = nodes.map(textSource);
    if (sources.length === 0 || sources.includes("built")) return "built";
    return sources.includes("row") ? "row" : "constant";
  };
  const allRow = (nodes: WhereAst[]): TextSource =>
    nodes.length > 0 && nodes.every((n) => textSource(n) === "row") ? "row" : "built";
  let source: TextSource = "built";
  switch (node.kind) {
    case "column":
      source = "row";
      break;
    case "literal":
    case "param":
      source = "constant";
      break;
    case "cast":
      source = textSource(node.expr);
      break;
    case "array":
      source = oneOf(node.elements);
      break;
    case "binary":
      if (node.op === "||") source = allRow([node.left, node.right]);
      break;
    case "call":
      if (WHOLE_ARGUMENT_FNS.has(node.fnName)) source = oneOf(node.args);
      else if (node.fnName === "NULLIF") source = oneOf(node.args.slice(0, 1));
      else if (TEXT_PART_FNS.has(node.fnName)) source = allRow(node.args.slice(0, 1));
      else if (node.fnName === "CONCAT") source = allRow(node.args);
      break;
    default:
      break;
  }
  textSources.set(node, source);
  return source;
}

/**
 * Whether the text of `node` is a value of the row and not a constant of the where clause (see
 * `PgNumeric.parse`): a column, or an expression that only passes on, joins, trims or changes
 * the case of column text.
 */
export function isRowText(node: WhereAst): boolean {
  return textSource(node) === "row";
}

/**
 * The constants that can be the whole value of `node`: the '0' of `coalesce(t, '0')`, the
 * elements of `ARRAY[t, '5']`, the argument of `lower('1E5')`. A cast of `node` to numeric
 * reads them as numbers.
 */
function wholeValueConstants(node: WhereAst): WhereAst[] {
  switch (node.kind) {
    case "literal":
    case "param":
      return [node];
    case "cast":
      return wholeValueConstants(node.expr);
    case "array":
      return node.elements.flatMap(wholeValueConstants);
    case "call":
      if (WHOLE_ARGUMENT_FNS.has(node.fnName)) return node.args.flatMap(wholeValueConstants);
      // lower('1E1001') and trim(' 1e1001 ') are that constant as well.
      if ((node.fnName === "NULLIF" || TEXT_PART_FNS.has(node.fnName)) && node.args[0]) {
        return wholeValueConstants(node.args[0]);
      }
      return [];
    default:
      return [];
  }
}

export function referencesColumn(node: WhereAst): boolean {
  switch (node.kind) {
    case "column":
      return true;
    case "literal":
    case "param":
      return false;
    case "unary":
    case "cast":
    case "is":
      return referencesColumn(node.expr);
    case "binary":
    case "is_distinct":
    case "quantified":
      return referencesColumn(node.left) || referencesColumn(node.right);
    case "row_tuple":
    case "array":
      return node.elements.some(referencesColumn);
    case "call":
      return node.args.some(referencesColumn);
    default:
      return true;
  }
}

const ARRAY_PASSTHROUGH_FNS = new Set(["COALESCE", "NULLIF", "GREATEST", "LEAST"]);

export function isArrayNode(node: WhereAst, colMap: ColumnMap | undefined): boolean {
  if (node.kind === "array") return true;
  if (node.kind === "cast") return node.isArray;
  if (node.kind === "column") return (colMap?.get(node.name)?.dimensions ?? 0) > 0;
  if (node.kind === "binary" && node.op === "||") {
    return isArrayNode(node.left, colMap) || isArrayNode(node.right, colMap);
  }
  if (node.kind === "call" && ARRAY_PASSTHROUGH_FNS.has(node.fnName)) {
    return node.args.some((a) => isArrayNode(a, colMap));
  }
  return false;
}

const JSON_TYPE_NAMES = new Set(["json", "jsonb"]);

/** Whether `node` is a json or jsonb value, or an array of them. */
export function isJsonNode(node: WhereAst, colMap: ColumnMap | undefined): boolean {
  switch (node.kind) {
    case "column":
      return JSON_TYPE_NAMES.has(colMap?.get(node.name)?.typeName ?? "");
    case "cast":
      return JSON_TYPE_NAMES.has(node.targetType);
    case "array":
      return node.elements.some((el) => isJsonNode(el, colMap));
    case "call":
      return ARRAY_PASSTHROUGH_FNS.has(node.fnName) && node.args.some((a) => isJsonNode(a, colMap));
    default:
      return false;
  }
}

/** Element type of the array operands of `node`, if it has any (see NodeInfo.arrayElem). */
function arrayOperandElem(node: WhereAst, colMap: ColumnMap | undefined): SqlType | undefined {
  let parts: readonly WhereAst[];
  switch (node.kind) {
    case "binary":
      if (node.op === "AND" || node.op === "OR") return undefined;
      parts = [node.left, node.right];
      break;
    case "is_distinct":
      parts = [node.left, node.right];
      break;
    case "in":
      parts = [node.expr, ...node.list];
      break;
    case "between":
      parts = [node.expr, node.low, node.high];
      break;
    case "call":
      if (!ARRAY_PASSTHROUGH_FNS.has(node.fnName)) return undefined;
      parts = node.args;
      break;
    default:
      return undefined;
  }
  let t: SqlType | undefined;
  for (const p of parts) {
    if (isArrayNode(p, colMap)) t = unionType(t ?? "unknown", arrayElementInfo(p, colMap).type);
  }
  return t;
}

/** Element type of an array-valued node (`ARRAY[...]`, an array column or `::type[]`). */
export function arrayElementInfo(node: WhereAst, colMap: ColumnMap | undefined): NodeInfo {
  if (node.kind === "array") {
    let t: SqlType = "unknown";
    let collation: PgCollationInfo | undefined;
    for (const el of node.elements) {
      // ARRAY[ARRAY[r]] is a two-dimensional real[]: nested arrays pass their element type up.
      const i = isArrayNode(el, colMap) ? arrayElementInfo(el, colMap) : nodeInfo(el, colMap);
      t = unionType(t, i.type);
      collation ??= i.collation;
    }
    return { type: t, collation };
  }
  if (node.kind === "column") {
    const meta = colMap?.get(node.name);
    if (meta && (meta.dimensions ?? 0) > 0) {
      return { type: sqlTypeOfPgType(meta.typeName), collation: meta.collation };
    }
  }
  if (node.kind === "cast" && node.isArray) return { type: sqlTypeOfPgType(node.targetType) };
  // Array-valued expressions keep their element type: ARRAY[r] || ARRAY[r] is real[], and
  // array || element appends an element of the array's type.
  const parts =
    node.kind === "binary" && node.op === "||" && isArrayNode(node, colMap)
      ? [node.left, node.right]
      : node.kind === "call" && ARRAY_PASSTHROUGH_FNS.has(node.fnName) && isArrayNode(node, colMap)
        ? node.args
        : null;
  if (parts) {
    let t: SqlType = "unknown";
    let collation: PgCollationInfo | undefined;
    for (const p of parts) {
      const i = isArrayNode(p, colMap) ? arrayElementInfo(p, colMap) : nodeInfo(p, colMap);
      t = unionType(t, i.type);
      collation ??= i.collation;
    }
    return { type: t, collation };
  }
  return UNKNOWN;
}

// ---------------------------------------------------------------------------------------------
// Value conversion

/** Converts a column's text value into the evaluator's representation for its type. */
export function readTypedColumn(
  raw: unknown,
  meta: RelationColumn,
  coerce: (raw: unknown, typeName: string, dims: number) => unknown
): unknown {
  const dims = meta.dimensions ?? 0;
  if (meta.typeName === "numeric") {
    if (dims > 0) return mapArray(coerce(raw, "text", dims), toNumericLoose);
    return toNumericLoose(raw);
  }
  if (meta.typeName === "float4") {
    if (dims > 0) return mapArray(coerce(raw, "text", dims), (el) => readReal(el, coerce));
    return readReal(raw, coerce);
  }
  return coerce(raw, meta.typeName, dims);
}

/**
 * A real from the text Postgres prints for it. The text is the shortest that identifies the
 * float4, not the float8, so it has to be rounded to float4 directly (see `roundToFloat4`).
 */
function readReal(raw: unknown, coerce: (raw: unknown, typeName: string, dims: number) => unknown): unknown {
  if (typeof raw === "string") {
    const f = toFloatValue(raw, true);
    if (f !== null) return f;
  }
  return fround(coerce(raw, "float4", 0));
}

/**
 * `value::type[]`: numeric and float elements get the same representation as columns. An
 * already-evaluated array is converted element by element from its own element type, so
 * `ARRAY[r]::numeric[]` converts the real at real precision (0.1, not 0.100000001490116).
 */
export function castArrayTyped(
  v: unknown,
  pgType: string,
  fromElement: SqlType,
  coerce: (raw: unknown, typeName: string, dims: number) => unknown,
  rowValue = false
): unknown {
  const target = sqlTypeOfPgType(pgType);
  // ARRAY[r]::text[] casts each element as r::text does ('0.1', not the widened float).
  const elementwise =
    isNumberFamily(target) || (target === "text" && fromElement !== "text" && fromElement !== "unknown");
  if (Array.isArray(v) && elementwise) {
    return mapArray(v, (el) => {
      if (el === null || el === undefined) return el;
      const c = castTyped(el, fromElement, target, rowValue);
      return c === undefined || c === null ? el : c;
    });
  }
  if (target === "numeric") {
    return mapArray(coerce(v, "text", 1), (el) => toNumericLoose(el, rowValue));
  }
  if (target === "float4") {
    // from the element text, so that each one is rounded to float4 once
    return mapArray(coerce(v, "text", 1), (el) =>
      el === null || el === undefined ? el : toFloatValue(el, true) ?? el
    );
  }
  if (target === "float8") {
    return mapArray(coerce(v, pgType, 1), (el) =>
      el === null || el === undefined ? el : toFloatValue(el) ?? el
    );
  }
  return coerce(v, pgType, 1);
}

const ELEMENT_PG_TYPE: Partial<Record<SqlType, string>> = {
  int: "int8",
  numeric: "numeric",
  float4: "float4",
  float8: "float8",
  text: "text",
  bool: "bool",
};

/**
 * Reads an untyped array literal (`'{0.1}'` or a parameter) as an array of `elem`, as Postgres
 * does when the other operand is an array of that type. Other values are returned unchanged.
 */
export function readUnknownArray(
  v: unknown,
  elem: SqlType,
  coerce: (raw: unknown, typeName: string, dims: number) => unknown
): unknown {
  if (typeof v !== "string") return v;
  const pgType = ELEMENT_PG_TYPE[elem];
  if (pgType === undefined) return v;
  try {
    const arr = castArrayTyped(v, pgType, "unknown", coerce);
    return Array.isArray(arr) ? arr : v;
  } catch {
    return v;
  }
}

/**
 * Converts the elements of an array-valued result to the expression's common element type:
 * coalesce(ARRAY[0.1], ARRAY[r]) is real[], so the chosen numeric[] argument becomes real[].
 */
export function coerceArrayElements(v: unknown, from: SqlType, to: SqlType): unknown {
  if (from === to || !Array.isArray(v) || !isNumberFamily(to)) return v;
  return mapArray(v, (el) => {
    if (el === null || el === undefined) return el;
    const c = castTyped(el, from, to);
    return c === undefined || c === null ? el : c;
  });
}

function fround(v: unknown): unknown {
  return typeof v === "number" ? Math.fround(v) : v;
}

function toNumericLoose(v: unknown, rowValue = false): unknown {
  if (v === null || v === undefined || v instanceof PgNumeric) return v;
  return PgNumeric.parse(String(v), rowValue) ?? v;
}

function mapArray(v: unknown, fn: (el: unknown) => unknown): unknown {
  if (!Array.isArray(v)) return v;
  return v.map((el) => (Array.isArray(el) ? mapArray(el, fn) : el === null ? null : fn(el)));
}

/** Integer value of `v` (number when it fits a safe integer, else bigint), or null. */
export function toIntValue(v: unknown): number | bigint | null {
  if (typeof v === "number") return Number.isInteger(v) ? v : Number.isFinite(v) ? roundHalfEven(v) : null;
  if (typeof v === "bigint") return normalizeInt(v);
  if (v instanceof PgNumeric) {
    const b = v.toBigInt();
    return b === null ? null : normalizeInt(b);
  }
  if (typeof v === "string") {
    const b = parsePgInteger(v);
    return b === null ? null : normalizeInt(b);
  }
  if (typeof v === "boolean") return v ? 1 : 0;
  return null;
}

/** `v` as a double when comparing doubles is exact for numeric ordering, else undefined. */
function exactDouble(v: unknown): number | undefined {
  if (typeof v === "number") return Number.isInteger(v) && Math.abs(v) < 1e15 ? v : undefined;
  if (v instanceof PgNumeric) return v.exactDouble();
  return undefined;
}

/** `rowValue`: a text is a value of the row, not a constant (see `PgNumeric.parse`). */
export function toNumericValue(v: unknown, rowValue = false): PgNumeric | null {
  if (v instanceof PgNumeric) return v;
  if (typeof v === "number") {
    if (Number.isSafeInteger(v)) return PgNumeric.fromSafeInteger(v);
    return Number.isInteger(v) ? PgNumeric.fromBigInt(BigInt(v)) : PgNumeric.fromFloat8(v);
  }
  if (typeof v === "bigint") return PgNumeric.fromBigInt(v);
  if (typeof v === "string") return PgNumeric.parse(v, rowValue);
  return null;
}

/**
 * `v` as a float8, or as a float4 (`float4`). Text, numerics and integers are exact values, and
 * Postgres rounds them to a real in one step, so they must not be rounded to a double first.
 */
export function toFloatValue(v: unknown, float4 = false): number | null {
  if (typeof v === "number") return float4 ? Math.fround(v) : v;
  if (typeof v === "bigint") {
    const n = Number(v);
    return float4 ? roundToFloat4(n, () => ({ coef: v < 0n ? -v : v, exp10: 0 })) : n;
  }
  if (v instanceof PgNumeric) {
    const n = v.toNumber();
    return float4 ? roundToFloat4(n, () => ({ coef: v.coef < 0n ? -v.coef : v.coef, exp10: -v.scale })) : n;
  }
  if (typeof v === "string") {
    const n = parsePgFloat(v);
    return n !== null && float4 ? roundToFloat4(n, () => floatTextParts(v)) : n;
  }
  return null;
}

/** Postgres text output of a value (what `||` and concat() append). */
export function pgText(v: unknown, type?: SqlType): string {
  if (typeof v === "string") return v;
  if (typeof v === "number") {
    if (type === "float8" || type === "float4") return formatPgFloat(v, type === "float4");
    return Number.isInteger(v) && !Object.is(v, -0) ? String(v) : formatPgFloat(v);
  }
  if (typeof v === "boolean") return v ? "t" : "f";
  if (v !== null && typeof v === "object" && !Array.isArray(v) && !(v instanceof PgNumeric)) {
    return JSON.stringify(v);
  }
  return String(v);
}

/** Casts `v` (of static type `from`) to `target`, or returns undefined to use the generic path. */
export function castTyped(v: unknown, from: SqlType, target: SqlType, rowValue = false): unknown {
  switch (target) {
    case "int": {
      if (typeof v === "number" && !Number.isInteger(v)) {
        return Number.isFinite(v) ? roundHalfEven(v) : null;
      }
      return toIntValue(v);
    }
    case "numeric":
      if (typeof v === "number" && from === "float4") return PgNumeric.fromFloat4(v);
      // float8 -> numeric keeps 15 significant digits, also for whole numbers:
      // 1000000000000003::float8::numeric is 1000000000000000.
      if (typeof v === "number" && from === "float8") return PgNumeric.fromFloat8(v);
      return toNumericValue(v, rowValue);
    case "float8":
      return toFloatValue(v);
    case "float4":
      return toFloatValue(v, true);
    case "text":
      if (typeof v === "boolean") return v ? "true" : "false";
      return pgText(v, from);
    default:
      return undefined;
  }
}

// ---------------------------------------------------------------------------------------------
// Typed comparison and arithmetic

/**
 * Compares two non-null values as Postgres does in `domain`. Returns undefined when the values
 * can't be converted to the domain (the caller falls back to its generic comparison).
 */
export function compareTyped(domain: SqlType, a: unknown, b: unknown): number | undefined {
  switch (domain) {
    case "int": {
      const x = toIntValue(a);
      const y = toIntValue(b);
      if (x === null || y === null) return undefined;
      if (typeof x === "number" && typeof y === "number") return x < y ? -1 : x > y ? 1 : 0;
      const bx = BigInt(x);
      const by = BigInt(y);
      return bx < by ? -1 : bx > by ? 1 : 0;
    }
    case "numeric": {
      const ax = exactDouble(a);
      if (ax !== undefined) {
        const bx = exactDouble(b);
        if (bx !== undefined) return ax < bx ? -1 : ax > bx ? 1 : 0;
      }
      const x = toNumericValue(a);
      const y = toNumericValue(b);
      if (x === null || y === null) return undefined;
      return x.compare(y);
    }
    case "float8":
    case "float4": {
      const f4 = domain === "float4";
      const x = toFloatValue(a, f4);
      const y = toFloatValue(b, f4);
      if (x === null || y === null) return undefined;
      return compareFloat(x, y);
    }
    case "text":
      if (typeof a !== "string" || typeof b !== "string") return undefined;
      return compareCodePoints(a, b);
    default:
      return undefined;
  }
}

/** Arithmetic in Postgres semantics for result type `type`. Undefined = use the generic path. */
export function arithmeticTyped(
  op: "+" | "-" | "*" | "/" | "%",
  type: SqlType,
  a: unknown,
  b: unknown
): unknown {
  switch (type) {
    case "int": {
      const x = toIntValue(a);
      const y = toIntValue(b);
      if (x === null || y === null) return undefined;
      return intArithmetic(op, x, y);
    }
    case "numeric": {
      const x = toNumericValue(a);
      const y = toNumericValue(b);
      if (x === null || y === null) return undefined;
      switch (op) {
        case "+":
          return x.add(y);
        case "-":
          return x.sub(y);
        case "*":
          return x.mul(y);
        case "/":
          return x.div(y);
        case "%":
          return x.mod(y);
      }
      return undefined;
    }
    case "float8":
    case "float4": {
      const f4 = type === "float4";
      const x = toFloatValue(a, f4);
      const y = toFloatValue(b, f4);
      if (x === null || y === null) return undefined;
      let r: number;
      switch (op) {
        case "+":
          r = x + y;
          break;
        case "-":
          r = x - y;
          break;
        case "*":
          r = x * y;
          break;
        case "/":
          if (y === 0 && !Number.isNaN(x)) return null; // division_by_zero in Postgres
          r = x / y;
          break;
        default:
          return undefined;
      }
      return f4 ? Math.fround(r) : r;
    }
    default:
      return undefined;
  }
}

function intArithmetic(
  op: "+" | "-" | "*" | "/" | "%",
  x: number | bigint,
  y: number | bigint
): number | bigint | null {
  if ((op === "/" || op === "%") && (y === 0 || y === 0n)) return null; // division_by_zero
  if (typeof x === "number" && typeof y === "number") {
    let r: number;
    switch (op) {
      case "+":
        r = x + y;
        break;
      case "-":
        r = x - y;
        break;
      case "*":
        r = x * y;
        break;
      case "/":
        // Exact for safe integers: x - x % y is a multiple of y.
        r = (x - (x % y)) / y;
        break;
      case "%":
        r = x % y;
        break;
    }
    if (Number.isSafeInteger(r)) return r + 0; // + 0 turns -0 into 0
  }
  const bx = BigInt(x);
  const by = BigInt(y);
  switch (op) {
    case "+":
      return normalizeInt(bx + by);
    case "-":
      return normalizeInt(bx - by);
    case "*":
      return normalizeInt(bx * by);
    case "/":
      return normalizeInt(bx / by); // BigInt division truncates toward zero, like Postgres
    case "%":
      return normalizeInt(bx % by);
  }
}

/** Generic arithmetic when static types are unavailable (no relation passed). */
export function arithmeticDynamic(
  op: "+" | "-" | "*" | "/" | "%",
  a: unknown,
  b: unknown
): unknown {
  if (a instanceof PgNumeric || b instanceof PgNumeric) {
    const floaty = (v: unknown) => typeof v === "number" && !Number.isInteger(v);
    return arithmeticTyped(op, floaty(a) || floaty(b) ? "float8" : "numeric", a, b);
  }
  if (typeof a === "bigint" || typeof b === "bigint") {
    const r = arithmeticTyped(op, "int", a, b);
    if (r !== undefined) return r;
  }
  const x = Number(a);
  const y = Number(b);
  switch (op) {
    case "+":
      return x + y;
    case "-":
      return x - y;
    case "*":
      return x * y;
    case "/":
      return y === 0 ? null : x / y;
    case "%":
      return y === 0 ? null : x % y;
  }
}

/** Runtime number family of a value, for comparisons without static types. */
function numberFamily(v: unknown): SqlType | undefined {
  if (typeof v === "number") return Number.isInteger(v) ? "int" : "float8";
  if (typeof v === "bigint") return "int";
  if (v instanceof PgNumeric) return "numeric";
  return undefined;
}

export function dynamicNumberDomain(a: unknown, b: unknown): SqlType | undefined {
  if (typeof a === "string" && typeof b === "string") return undefined;
  const fa = numberFamily(a);
  const fb = numberFamily(b);
  if (fa && fb) return commonType(fa, fb);
  if (fa && typeof b === "string") return fa;
  if (fb && typeof a === "string") return fb;
  return undefined;
}

// ---------------------------------------------------------------------------------------------
// Text case mapping

export function lowerFor(s: string, collation: PgCollationInfo | undefined): string {
  return collation?.asciiCase ? asciiLower(s) : s.toLowerCase();
}

export function upperFor(s: string, collation: PgCollationInfo | undefined): string {
  return collation?.asciiCase ? asciiUpper(s) : s.toUpperCase();
}

// ---------------------------------------------------------------------------------------------
// Collation checks

/**
 * Lists the parts of a WHERE clause whose result depends on a collation the evaluator can't
 * reproduce: ordering comparisons on text under a non-"C" collation, and any text comparison
 * under a nondeterministic collation. Postgres would select different rows than electric-ts,
 * so such shapes are rejected (400) instead of silently diverging.
 */
export function findCollationProblems(
  ast: WhereAst,
  relation: RelationInfo,
  resolveParam?: (index: number) => unknown
): string[] {
  const colMap = new Map(relation.columns.map((c) => [c.name, c]));
  const fallback = relation.defaultCollation;
  const problems: string[] = [];
  const seen = new Set<string>();
  const report = (msg: string) => {
    if (!seen.has(msg)) {
      seen.add(msg);
      problems.push(msg);
    }
  };

  const check = (node: WhereAst, what: string, ordering: boolean, domain?: SqlType) => {
    const info = nodeInfo(node, colMap);
    if ((domain ?? info.domain) !== "text") return;
    checkCollation(info.collation, what, ordering);
  };

  /** Row comparisons compare field by field, so each text pair has its own collation. */
  const checkRows = (left: WhereAst, right: WhereAst, what: string, ordering: boolean) => {
    const domains = rowFieldDomains(left, right, colMap);
    if (!domains || left.kind !== "row_tuple" || right.kind !== "row_tuple") return;
    domains.forEach((domain, i) => {
      if (domain !== "text") return;
      const collation =
        nodeInfo(left.elements[i]!, colMap).collation ?? nodeInfo(right.elements[i]!, colMap).collation;
      checkCollation(collation, what, ordering);
    });
  };

  const checkCollation = (collation: PgCollationInfo | undefined, what: string, ordering: boolean) => {
    const coll = collation ?? fallback;
    if (!coll) return;
    if (ordering && !coll.byteOrder) {
      report(
        `${what} on text uses collation "${coll.name}", which electric-ts can't evaluate the way Postgres does. Only the "C" collation is supported for text ordering; give the column COLLATE "C" (or create the database with LC_COLLATE 'C'), or compare a non-text column.`
      );
    } else if (!coll.deterministic) {
      report(
        `${what} on text uses nondeterministic collation "${coll.name}", which electric-ts can't evaluate the way Postgres does.`
      );
    }
  };

  /**
   * Postgres orders jsonb values by rules of its own (object > array > boolean > number >
   * string > null, a longer array after a shorter one, strings in the database collation).
   * The evaluator does not implement them, so an ordering comparison on jsonb is refused.
   * Equality and containment are evaluated.
   */
  const checkJsonOrdering = (what: string, ...operands: WhereAst[]) => {
    if (operands.some((operand) => isJsonNode(operand, colMap))) {
      report(
        `${what} on jsonb is not supported: electric-ts can't order jsonb values the way Postgres does. Compare with = or @>, or compare a value cast to text or a number.`
      );
    }
  };
  /** The fields of a row comparison are ordered pair by pair. */
  const checkRowJsonOrdering = (what: string, left: WhereAst, right: WhereAst) => {
    if (left.kind !== "row_tuple" || right.kind !== "row_tuple") return;
    left.elements.forEach((el, i) => {
      const other = right.elements[i];
      if (!other) return;
      checkJsonOrdering(what, el, other);
      checkRowJsonOrdering(what, el, other);
    });
  };

  /**
   * A quoted constant or parameter that Postgres reads as a numeric in exponent notation
   * beyond what the evaluator reads (see NUMERIC_MAX_INPUT_EXPONENT) would silently not match.
   */
  const checkNumber = (domain: SqlType | undefined, ...operands: WhereAst[]) => {
    if (domain !== "numeric") return;
    for (const operand of operands) {
      // '1e1001'::text::numeric is the same constant: a cast to text leaves the text as it is.
      let constant = operand;
      while (constant.kind === "cast" && !constant.isArray && nodeInfo(constant, colMap).type === "text") {
        constant = constant.expr;
      }
      const value =
        constant.kind === "literal"
          ? constant.value
          : constant.kind === "param"
            ? resolveParam?.(constant.index)
            : undefined;
      if (typeof value === "string" && numericExponentOutOfRange(value)) {
        report(
          `numeric constant "${value.slice(0, 40)}" is out of range: where clauses support exponents up to ${NUMERIC_MAX_INPUT_EXPONENT}.`
        );
      }
    }
  };

  /**
   * The same for the elements of an array constant read as a numeric array: `'{1e1001}'` next
   * to a numeric[] operand, cast to numeric[], or the list of `n = ANY('{...}')`. Their
   * exponents count toward the total of the clause as well (the array is read for every row).
   */
  let exponentTotal = 0;
  const countedArrays = new Set<WhereAst>();
  const checkArrayNumbers = (elem: SqlType | undefined, ...operands: WhereAst[]) => {
    if (elem !== "numeric") return;
    const checkElement = (el: unknown, count: boolean): void => {
      if (Array.isArray(el)) {
        for (const inner of el) checkElement(inner, count);
      } else if (typeof el === "string") {
        if (numericExponentOutOfRange(el)) {
          report(
            `numeric constant "${el.slice(0, 40)}" is out of range: where clauses support exponents up to ${NUMERIC_MAX_INPUT_EXPONENT}.`
          );
        } else if (count) {
          exponentTotal += numericExponentMagnitude(el);
        }
      }
    };
    const checkOperand = (operand: WhereAst): void => {
      if (operand.kind === "array") {
        // ARRAY['1e1001']::numeric[]: each element is read as a numeric.
        for (const el of operand.elements) {
          checkNumber("numeric", el);
          checkOperand(el);
        }
        return;
      }
      const value =
        operand.kind === "literal"
          ? operand.value
          : operand.kind === "param"
            ? resolveParam?.(operand.index)
            : undefined;
      // Only array text can hold an out-of-range element: skip the parse for everything else.
      if (typeof value !== "string" || !/[eE]/.test(value) || !value.trimStart().startsWith("{")) return;
      const count = !countedArrays.has(operand);
      countedArrays.add(operand);
      try {
        checkElement(parsePgArrayLiteral(value.trim()), count);
      } catch {
        // Not an array the evaluator can read: it is compared as text.
      }
    };
    operands.forEach(checkOperand);
  };

  /**
   * Row comparisons compare field by field, each pair in its own type: a constant in a field
   * is read as a number when the other field is numeric, and an array constant as the other
   * field's array type. The comparison as a whole has no number type, so the checks on the
   * comparison's own operands never see these.
   */
  const checkRowNumbers = (left: WhereAst, right: WhereAst) => {
    if (left.kind !== "row_tuple" || right.kind !== "row_tuple") return;
    rowFieldDomains(left, right, colMap)?.forEach((domain, i) => {
      checkNumber(domain, left.elements[i]!, right.elements[i]!);
      // A row inside a row is compared the same way.
      checkRowNumbers(left.elements[i]!, right.elements[i]!);
    });
    rowFieldArrayElems(left, right, colMap)?.forEach((elem, i) => {
      checkArrayNumbers(elem, left.elements[i]!, right.elements[i]!);
    });
  };

  /**
   * Exponents of every constant that could be read as a number, added up. The context is not
   * looked at: a text constant like '1e500' counts too, which is harmless at this limit.
   * Constants beyond NUMERIC_MAX_INPUT_EXPONENT are never read as numbers, so they don't count.
   */
  const countExponent = (text: unknown) => {
    if (typeof text !== "string") return;
    const magnitude = numericExponentMagnitude(text);
    if (magnitude <= NUMERIC_MAX_INPUT_EXPONENT) exponentTotal += magnitude;
  };

  const visit = (node: WhereAst): void => {
    switch (node.kind) {
      case "literal":
        countExponent(node.numericText ?? node.value);
        return;
      case "param":
        countExponent(resolveParam?.(node.index));
        return;
      case "binary":
        if (node.op === "+" || node.op === "-" || node.op === "*" || node.op === "/" || node.op === "%") {
          checkNumber(nodeInfo(node, colMap).type, node.left, node.right);
        } else if (node.op !== "AND" && node.op !== "OR") {
          checkNumber(nodeInfo(node, colMap).domain, node.left, node.right);
        }
        if (node.op !== "AND" && node.op !== "OR") {
          checkArrayNumbers(nodeInfo(node, colMap).arrayElem, node.left, node.right);
          checkRowNumbers(node.left, node.right);
        }
        if (node.op === "<" || node.op === "<=" || node.op === ">" || node.op === ">=") {
          check(node, `"${node.op}"`, true);
          checkRows(node.left, node.right, `"${node.op}"`, true);
          checkJsonOrdering(`"${node.op}"`, node.left, node.right);
          checkRowJsonOrdering(`"${node.op}"`, node.left, node.right);
        } else if (node.op === "=" || node.op === "!=") {
          check(node, `"${node.op}"`, false);
          checkRows(node.left, node.right, `"${node.op}"`, false);
        }
        visit(node.left);
        visit(node.right);
        return;
      case "between":
        checkNumber(nodeInfo(node, colMap).domain, node.expr, node.low);
        checkNumber(nodeInfo(node, colMap).domainHigh, node.expr, node.high);
        checkArrayNumbers(nodeInfo(node, colMap).arrayElem, node.expr, node.low, node.high);
        checkRowNumbers(node.expr, node.low);
        checkRowNumbers(node.expr, node.high);
        check(node, "BETWEEN", true);
        check(node, "BETWEEN", true, nodeInfo(node, colMap).domainHigh);
        checkJsonOrdering("BETWEEN", node.expr, node.low, node.high);
        checkRowJsonOrdering("BETWEEN", node.expr, node.low);
        checkRowJsonOrdering("BETWEEN", node.expr, node.high);
        visit(node.expr);
        visit(node.low);
        visit(node.high);
        return;
      case "quantified":
        // The elements of `n = ANY('{...}')` are compared one by one in the node's domain.
        checkArrayNumbers(nodeInfo(node, colMap).domain, node.right);
        check(node, `"${node.op} ${node.quantifier}"`, node.op !== "=" && node.op !== "!=");
        if (node.op !== "=" && node.op !== "!=") {
          checkJsonOrdering(`"${node.op} ${node.quantifier}"`, node.left, node.right);
        }
        visit(node.left);
        visit(node.right);
        return;
      case "in":
        (nodeInfo(node, colMap).itemDomains ?? []).forEach((d, i) => {
          checkNumber(d, node.expr, node.list[i]!);
        });
        for (const d of new Set(nodeInfo(node, colMap).itemDomains ?? [])) check(node, "IN", false, d);
        checkArrayNumbers(nodeInfo(node, colMap).arrayElem, node.expr, ...node.list);
        for (const item of node.list) {
          checkRows(node.expr, item, "IN", false);
          checkRowNumbers(node.expr, item);
        }
        visit(node.expr);
        for (const item of node.list) visit(item);
        return;
      case "is_distinct":
        checkNumber(nodeInfo(node, colMap).domain, node.left, node.right);
        checkArrayNumbers(nodeInfo(node, colMap).arrayElem, node.left, node.right);
        checkRowNumbers(node.left, node.right);
        check(node, "IS DISTINCT FROM", false);
        checkRows(node.left, node.right, "IS DISTINCT FROM", false);
        visit(node.left);
        visit(node.right);
        return;
      case "like":
        check(node, node.caseInsensitive ? "ILIKE" : "LIKE", false);
        visit(node.expr);
        visit(node.pattern);
        return;
      case "call":
        if (node.fnName === "GREATEST" || node.fnName === "LEAST") {
          check(node, `${node.fnName.toLowerCase()}()`, true);
          checkJsonOrdering(`${node.fnName.toLowerCase()}()`, ...node.args);
        } else if (node.fnName === "NULLIF" || node.fnName === "LIKE" || node.fnName === "ILIKE") {
          check(node, `${node.fnName.toLowerCase()}()`, false);
        }
        // coalesce(n, '1e1001'), greatest(n, $1), nullif(n, '1e1001'): an untyped argument is
        // read in the type the arguments resolve to.
        if (node.fnName === "COALESCE" || node.fnName === "GREATEST" || node.fnName === "LEAST") {
          checkNumber(nodeInfo(node, colMap).type, ...node.args);
        } else if (node.fnName === "NULLIF") {
          checkNumber(nodeInfo(node, colMap).domain, ...node.args);
        }
        checkArrayNumbers(
          nodeInfo(node, colMap).arrayElem ??
            (isArrayNode(node, colMap) ? arrayElementInfo(node, colMap).type : undefined),
          ...node.args
        );
        for (const a of node.args) visit(a);
        return;
      case "cast": {
        // coalesce(t, '1e1001')::numeric: a constant that can be the whole value is read as a
        // number too, the same as '1e1001'::numeric.
        const constants = wholeValueConstants(node.expr);
        if (!node.isArray) {
          checkNumber(nodeInfo(node, colMap).type, node.expr, ...constants);
        } else {
          const elem = arrayElementInfo(node, colMap).type;
          checkNumber(elem, ...constants);
          checkArrayNumbers(elem, node.expr, ...constants);
        }
        visit(node.expr);
        return;
      }
      case "unary":
      case "is":
        visit(node.expr);
        return;
      case "in_subquery":
        // The tested side is a column or a tuple of columns (the shape refuses anything else).
        visit(node.expr);
        return;
      case "row_tuple":
      case "array":
        for (const el of node.elements) visit(el);
        return;
      default:
        return;
    }
  };
  visit(ast);
  if (exponentTotal > NUMERIC_MAX_TOTAL_INPUT_EXPONENT) {
    report(
      `the exponents of the numeric constants in the where clause add up to ${exponentTotal}: at most ${NUMERIC_MAX_TOTAL_INPUT_EXPONENT} is supported.`
    );
  }
  return problems;
}

// ---------------------------------------------------------------------------------------------
// Equality routing keys

const UUID_HEX = /^[0-9a-f]{32}$/;

/**
 * Canonical text form of `value` for an equality-routing key on a column of type `meta`, i.e.
 * exactly the text Postgres (and pgoutput) prints for a row whose column equals `value`.
 * Returns null when the type has no single canonical text form we can predict (numeric `1.5`
 * matches stored `1.50`, timestamps, floats, ...) so the shape must be evaluated row by row.
 */
export function canonicalRoutingKey(value: unknown, meta: RelationColumn | undefined): string | null {
  if (!meta) return null;
  if ((meta.dimensions ?? 0) > 0) return null;
  const t = meta.typeName;
  if (INT_TYPES.has(t)) {
    if (value instanceof PgNumeric) {
      if (value.special !== 0) return null;
      const n = value.toBigInt();
      return n !== null && value.compare(PgNumeric.fromBigInt(n)) === 0 ? n.toString() : null;
    }
    const v = typeof value === "number" || typeof value === "bigint" ? value : parsePgInteger(String(value));
    if (v === null) return null;
    if (typeof v === "number" && !Number.isInteger(v)) return null;
    return BigInt(v).toString();
  }
  if (t === "text" || t === "varchar" || t === "name") {
    if (meta.collation && !meta.collation.deterministic) return null;
    // Same normalization the row side gets in ShapeManager (canonicalIndexString maps the
    // strings "t"/"f" to "true"/"false"); a collision only adds a candidate the evaluator rejects.
    return typeof value === "string" ? rowSideKey(value) : null;
  }
  if (t === "bool") {
    if (typeof value === "boolean") return value ? "true" : "false";
    const s = String(value).trim().toLowerCase();
    if (["t", "true", "y", "yes", "on", "1"].includes(s)) return "true";
    if (["f", "false", "n", "no", "off", "0"].includes(s)) return "false";
    return null;
  }
  if (t === "uuid") {
    if (typeof value !== "string") return null;
    const hex = value.trim().toLowerCase().replace(/^\{|\}$/g, "").replaceAll("-", "");
    if (!UUID_HEX.test(hex)) return null;
    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
  }
  // An enum value prints exactly as its label, so equality is text equality. Every other type
  // is evaluated row by row: built-in types with non-canonical input (numeric, floats, dates,
  // timestamps, json, bpchar, ...), and user-defined ones whose equality we can't know (a
  // domain over numeric prints 1.5 for a row that equals 1.50, citext ignores case).
  if (meta.isEnum === true) {
    return typeof value === "string" ? rowSideKey(value) : rowSideKey(String(value));
  }
  return null;
}

function rowSideKey(s: string): string {
  return s === "t" ? "true" : s === "f" ? "false" : s;
}

/** Converts a value of static type `from` to `to` where Postgres would (numbers only). */
export function coerceResult(v: unknown, from: SqlType, to: SqlType | undefined): unknown {
  if (to === undefined || from === to || v === null || v === undefined) return v;
  if (!isNumberFamily(to) || (from !== "unknown" && !isNumberFamily(from))) return v;
  const c = castTyped(v, from, to);
  return c === undefined || c === null ? v : c;
}

