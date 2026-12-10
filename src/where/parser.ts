/**
 * PostgreSQL SQL WHERE clause AST parser backed by `libpg-query` (PostgreSQL 18's C parser),
 * translating Postgres's official AST into `WhereAst` including `IN (SELECT ...)` / `NOT IN (SELECT ...)`
 * subqueries and `(a, b)` row tuples.
 */

import {
  loadModule,
  parseSync,
  scanSync,
  type A_Const,
  type A_Expr,
  type BoolExpr,
  type ColumnRef,
  type FuncCall,
  type Node,
  type RangeVar,
  type ResTarget,
  type SelectStmt,
  type SubLink,
  type TypeCast,
  type TypeName,
} from "libpg-query";
import { SqlSyntaxError, WHERE_QUERY_PREFIX_LENGTH } from "./lexer.ts";
import { NUMERIC_MAX_INPUT_EXPONENT, numericExponentOutOfRange } from "./numeric.ts";

// Initialize libpg-query WASM once at module load so `parseWhereClause` stays synchronous.
await loadModule();

/** Scalar functions the evaluator implements (see `evalExpr` "call" in evaluator.ts). */
export const SUPPORTED_WHERE_FUNCTIONS: ReadonlySet<string> = new Set([
  "COALESCE",
  "NULLIF",
  "GREATEST",
  "LEAST",
  "LIKE",
  "ILIKE",
  "LOWER",
  "UPPER",
  "LENGTH",
  "CHAR_LENGTH",
  "CHARACTER_LENGTH",
  "TRIM",
  "BTRIM",
  "ABS",
  "CONCAT",
]);

export interface SubquerySpec {
  columns: string[];
  hasCasts?: boolean;
  columnCasts?: (string | undefined)[];
  columnTypes?: (string | undefined)[];
  schema?: string;
  table: string;
  alias?: string;
  whereSql?: string;
  whereAst?: WhereAst;
}

export type WhereAst =
  | {
      kind: "literal";
      value: string | number | bigint | boolean | null;
      numericText?: string;
    }
  | { kind: "param"; index: number }
  | {
      kind: "const";
      value: unknown;
      type: import("./typing.ts").SqlType;
      isArray: boolean;
      enumType?: import("./typing.ts").PgEnumType;
    }
  | { kind: "column"; name: string; qualifier?: string }
  | { kind: "row_tuple"; elements: WhereAst[] }
  | { kind: "array"; elements: WhereAst[] }
  | { kind: "unary"; op: "NOT" | "+" | "-"; expr: WhereAst }
  | {
      kind: "binary";
      op:
        | "AND"
        | "OR"
        | "="
        | "!="
        | "<"
        | "<="
        | ">"
        | ">="
        | "||"
        | "+"
        | "-"
        | "*"
        | "/"
        | "%"
        | "@>"
        | "<@"
        | "&&";
      left: WhereAst;
      right: WhereAst;
    }
  | {
      kind: "is";
      expr: WhereAst;
      not: boolean;
      target: "NULL" | "TRUE" | "FALSE" | "UNKNOWN";
    }
  | {
      kind: "is_distinct";
      left: WhereAst;
      right: WhereAst;
      not: boolean;
    }
  | {
      kind: "in";
      expr: WhereAst;
      list: WhereAst[];
      not: boolean;
    }
  | {
      kind: "in_subquery";
      expr: WhereAst;
      subquery: SubquerySpec;
      not: boolean;
      dependencyIndex: number;
    }
  | {
      kind: "between";
      expr: WhereAst;
      low: WhereAst;
      high: WhereAst;
      not: boolean;
      symmetric?: boolean;
    }
  | {
      kind: "like";
      expr: WhereAst;
      pattern: WhereAst;
      caseInsensitive: boolean;
      not: boolean;
    }
  | {
      kind: "quantified";
      op: "=" | "!=" | "<" | "<=" | ">" | ">=";
      quantifier: "ANY" | "ALL";
      left: WhereAst;
      right: WhereAst;
    }
  | {
      kind: "cast";
      expr: WhereAst;
      targetType: string;
      isArray: boolean;
    }
  | {
      kind: "call";
      fnName: string;
      args: WhereAst[];
    };

const MAX_PARSE_DEPTH = 64;
const MAX_SUBQUERY_DEPTH = 8;
const MAX_AST_DEPTH = 512;

const WHERE_PREFIX = "SELECT 1 WHERE ";

const BINARY_OP_MAP: Record<
  string,
  | "="
  | "!="
  | "<"
  | "<="
  | ">"
  | ">="
  | "||"
  | "+"
  | "-"
  | "*"
  | "/"
  | "%"
  | "@>"
  | "<@"
  | "&&"
> = {
  "=": "=",
  "<>": "!=",
  "!=": "!=",
  "<": "<",
  "<=": "<=",
  ">": ">",
  ">=": ">=",
  "||": "||",
  "+": "+",
  "-": "-",
  "*": "*",
  "/": "/",
  "%": "%",
  "@>": "@>",
  "<@": "<@",
  "&&": "&&",
};

const QUANTIFIED_OPS = new Set(["=", "!=", "<", "<=", ">", ">="]);

function pushAstChildren(node: WhereAst, out: WhereAst[]): void {
  switch (node.kind) {
    case "literal":
    case "param":
    case "const":
    case "column":
      return;
    case "row_tuple":
    case "array":
      for (const el of node.elements) out.push(el);
      return;
    case "unary":
    case "is":
    case "cast":
      out.push(node.expr);
      return;
    case "binary":
    case "is_distinct":
    case "quantified":
      out.push(node.left, node.right);
      return;
    case "in":
      out.push(node.expr);
      for (const item of node.list) out.push(item);
      return;
    case "in_subquery":
      out.push(node.expr);
      if (node.subquery.whereAst) out.push(node.subquery.whereAst);
      return;
    case "between":
      out.push(node.expr, node.low, node.high);
      return;
    case "like":
      out.push(node.expr, node.pattern);
      return;
    case "call":
      for (const arg of node.args) out.push(arg);
      return;
    default: {
      const _exhaustive: never = node;
      return _exhaustive;
    }
  }
}

function assertAstDepthWithinLimit(root: WhereAst): void {
  let level: WhereAst[] = [root];
  let depth = 0;
  while (level.length > 0) {
    if (++depth > MAX_AST_DEPTH) {
      throw new SqlSyntaxError(
        `expression nesting exceeds maximum depth of ${MAX_AST_DEPTH}`,
        0
      );
    }
    const next: WhereAst[] = [];
    for (const node of level) pushAstChildren(node, next);
    level = next;
  }
}

function nodeString(n: Node | undefined): string {
  if (!n) return "";
  const s = (n as { String?: { sval?: string } }).String?.sval;
  return typeof s === "string" ? s : "";
}

function relPos(loc: number | undefined): number {
  if (typeof loc !== "number" || loc < 0) return 0;
  return Math.max(0, loc - WHERE_QUERY_PREFIX_LENGTH);
}

function formatTypeName(tn: TypeName): { targetType: string; isArray: boolean } {
  const names = (tn.names ?? []).map(nodeString).filter(Boolean);
  let targetType: string;
  if (names.length === 2 && names[0] === "pg_catalog") {
    targetType = names[1]!.toLowerCase();
  } else if (names.length > 0) {
    targetType = names.join(".").toLowerCase();
  } else {
    throw new SqlSyntaxError("missing type name in cast", relPos(tn.location));
  }
  const isArray = Array.isArray(tn.arrayBounds) && tn.arrayBounds.length > 0;
  return { targetType, isArray };
}

class PgAstTranslator {
  private readonly wrappedSql: string;
  private depth = 0;
  private subqueryDepth = 0;
  public subqueries: SubquerySpec[] = [];

  constructor(wrappedSql: string) {
    this.wrappedSql = wrappedSql;
  }

  private withDepth<T>(loc: number | undefined, fn: () => T): T {
    if (++this.depth > MAX_PARSE_DEPTH) {
      throw new SqlSyntaxError(
        `expression nesting exceeds maximum depth of ${MAX_PARSE_DEPTH}`,
        relPos(loc)
      );
    }
    try {
      return fn();
    } finally {
      this.depth--;
    }
  }

  translate(node: Node | undefined): WhereAst {
    if (!node) {
      throw new SqlSyntaxError("unexpected empty SQL expression", 0);
    }

    if ("A_Const" in node && node.A_Const) {
      return this.translateConst(node.A_Const);
    }
    if ("ParamRef" in node && node.ParamRef) {
      const idx = node.ParamRef.number ?? 0;
      if (!Number.isInteger(idx) || idx < 1) {
        throw new SqlSyntaxError(
          `invalid parameter index $${idx}`,
          relPos(node.ParamRef.location)
        );
      }
      return { kind: "param", index: idx };
    }
    if ("ColumnRef" in node && node.ColumnRef) {
      return this.translateColumnRef(node.ColumnRef);
    }
    if ("BoolExpr" in node && node.BoolExpr) {
      return this.translateBoolExpr(node.BoolExpr);
    }
    if ("A_Expr" in node && node.A_Expr) {
      return this.translateAExpr(node.A_Expr);
    }
    if ("NullTest" in node && node.NullTest) {
      const nt = node.NullTest;
      return {
        kind: "is",
        expr: this.translate(nt.arg),
        not: nt.nulltesttype === "IS_NOT_NULL",
        target: "NULL",
      };
    }
    if ("BooleanTest" in node && node.BooleanTest) {
      const bt = node.BooleanTest;
      const map: Record<string, { not: boolean; target: "TRUE" | "FALSE" | "UNKNOWN" }> = {
        IS_TRUE: { not: false, target: "TRUE" },
        IS_NOT_TRUE: { not: true, target: "TRUE" },
        IS_FALSE: { not: false, target: "FALSE" },
        IS_NOT_FALSE: { not: true, target: "FALSE" },
        IS_UNKNOWN: { not: false, target: "UNKNOWN" },
        IS_NOT_UNKNOWN: { not: true, target: "UNKNOWN" },
      };
      const mapped = map[bt.booltesttype ?? ""];
      if (!mapped) {
        throw new SqlSyntaxError(
          `unsupported boolean test ${bt.booltesttype}`,
          relPos(bt.location)
        );
      }
      return {
        kind: "is",
        expr: this.translate(bt.arg),
        not: mapped.not,
        target: mapped.target,
      };
    }
    if ("SQLValueFunction" in node && node.SQLValueFunction) {
      const svf = node.SQLValueFunction;
      throw new SqlSyntaxError(
        `SQL value function ${svf.op ?? ""} does not exist as a column in WHERE clauses`,
        relPos(svf.location)
      );
    }
    if ("TypeCast" in node && node.TypeCast) {
      return this.translateTypeCast(node.TypeCast);
    }
    if ("RowExpr" in node && node.RowExpr) {
      const re = node.RowExpr;
      return this.withDepth(re.location, () => ({
        kind: "row_tuple",
        elements: (re.args ?? []).map((a) => this.translate(a)),
      }));
    }
    if ("A_ArrayExpr" in node && node.A_ArrayExpr) {
      const ae = node.A_ArrayExpr;
      return this.withDepth(ae.location, () => ({
        kind: "array",
        elements: (ae.elements ?? []).map((e) => this.translate(e)),
      }));
    }
    if ("CoalesceExpr" in node && node.CoalesceExpr) {
      const ce = node.CoalesceExpr;
      return this.withDepth(ce.location, () => ({
        kind: "call",
        fnName: "COALESCE",
        args: (ce.args ?? []).map((a) => this.translate(a)),
      }));
    }
    if ("MinMaxExpr" in node && node.MinMaxExpr) {
      const mm = node.MinMaxExpr;
      return this.withDepth(mm.location, () => ({
        kind: "call",
        fnName: mm.op === "IS_GREATEST" ? "GREATEST" : "LEAST",
        args: (mm.args ?? []).map((a) => this.translate(a)),
      }));
    }
    if ("FuncCall" in node && node.FuncCall) {
      return this.translateFuncCall(node.FuncCall);
    }
    if ("SubLink" in node && node.SubLink) {
      return this.translateSubLink(node.SubLink, false);
    }

    const kind = Object.keys(node)[0] ?? "unknown";
    throw new SqlSyntaxError(`unsupported SQL expression construct: ${kind}`, 0);
  }

  private translateConst(c: A_Const): WhereAst {
    if (c.isnull) {
      return { kind: "literal", value: null };
    }
    if (c.boolval !== undefined) {
      return { kind: "literal", value: Boolean(c.boolval.boolval) };
    }
    if (c.sval !== undefined) {
      return { kind: "literal", value: c.sval.sval ?? "" };
    }
    if (c.ival !== undefined) {
      return { kind: "literal", value: c.ival.ival ?? 0 };
    }
    if (c.fval !== undefined) {
      const raw = c.fval.fval ?? "0";
      if (/^-?\d+$/.test(raw)) {
        const asNum = Number(raw);
        if (Number.isSafeInteger(asNum)) {
          return { kind: "literal", value: asNum };
        }
        const big = BigInt(raw);
        return big >= -9223372036854775808n && big <= 9223372036854775807n
          ? { kind: "literal", value: big }
          : { kind: "literal", value: big, numericText: raw };
      }
      if (numericExponentOutOfRange(raw)) {
        throw new SqlSyntaxError(
          `numeric constant "${raw.slice(0, 40)}" is out of range: where clauses support exponents up to ${NUMERIC_MAX_INPUT_EXPONENT}`,
          relPos(c.location)
        );
      }
      return { kind: "literal", value: Number(raw), numericText: raw };
    }
    throw new SqlSyntaxError("unsupported constant literal", relPos(c.location));
  }

  private translateColumnRef(cr: ColumnRef): WhereAst {
    const fields = cr.fields ?? [];
    if (fields.length === 0) {
      throw new SqlSyntaxError("empty column reference", relPos(cr.location));
    }
    const parts: string[] = [];
    for (const f of fields) {
      if ("A_Star" in f) {
        throw new SqlSyntaxError(`syntax error at or near "*"`, relPos(cr.location));
      }
      const s = nodeString(f);
      if (!s) {
        throw new SqlSyntaxError("invalid column reference", relPos(cr.location));
      }
      parts.push(s);
    }
    if (parts.length === 1) {
      return { kind: "column", name: parts[0]! };
    }
    return {
      kind: "column",
      qualifier: parts.slice(0, -1).join("."),
      name: parts[parts.length - 1]!,
    };
  }

  private translateBoolExpr(be: BoolExpr): WhereAst {
    const args = be.args ?? [];
    if (be.boolop === "NOT_EXPR") {
      if (args.length !== 1) {
        throw new SqlSyntaxError("invalid NOT expression", relPos(be.location));
      }
      const inner = args[0]!;
      // Distinguish `x NOT IN (SELECT ...)` from `NOT (x IN (SELECT ...))`:
      // for `x NOT IN (...)`, libpg-query sets BoolExpr.location to the `NOT`
      // after `testexpr`, whereas `NOT (x IN (...))` has BoolExpr.location before `testexpr`.
      if (
        "SubLink" in inner &&
        inner.SubLink &&
        inner.SubLink.subLinkType === "ANY_SUBLINK"
      ) {
        const subLoc = inner.SubLink.location ?? -1;
        const boolLoc = be.location ?? -1;
        if (boolLoc >= 0 && subLoc >= 0 && boolLoc === subLoc) {
          return this.translateSubLink(inner.SubLink, true);
        }
      }
      return this.withDepth(be.location, () => ({
        kind: "unary",
        op: "NOT",
        expr: this.translate(inner),
      }));
    }

    const op = be.boolop === "AND_EXPR" ? "AND" : be.boolop === "OR_EXPR" ? "OR" : null;
    if (!op || args.length < 2) {
      throw new SqlSyntaxError(`unsupported boolean operator ${be.boolop}`, relPos(be.location));
    }
    // Fold left-associatively without consuming parser recursion depth per chain element.
    let acc = this.translate(args[0]);
    for (let i = 1; i < args.length; i++) {
      acc = { kind: "binary", op, left: acc, right: this.translate(args[i]) };
    }
    return acc;
  }

  private translateAExpr(ae: A_Expr): WhereAst {
    const rawOp = (ae.name ?? []).map(nodeString).join(".");
    const loc = ae.location;

    switch (ae.kind) {
      case "AEXPR_OP": {
        if (!ae.lexpr && ae.rexpr && (rawOp === "+" || rawOp === "-")) {
          return this.withDepth(loc, () => {
            const inner = this.translate(ae.rexpr);
            if (
              rawOp === "-" &&
              inner.kind === "literal" &&
              inner.value === 9223372036854775808n &&
              inner.numericText === "9223372036854775808"
            ) {
              return { kind: "literal", value: -9223372036854775808n };
            }
            return { kind: "unary", op: rawOp, expr: inner };
          });
        }
        const op = BINARY_OP_MAP[rawOp];
        if (!op || !ae.lexpr || !ae.rexpr) {
          throw new SqlSyntaxError(
            `unsupported operator "${rawOp}"`,
            relPos(loc)
          );
        }
        return {
          kind: "binary",
          op,
          left: this.translate(ae.lexpr),
          right: this.translate(ae.rexpr),
        };
      }

      case "AEXPR_OP_ANY":
      case "AEXPR_OP_ALL": {
        const op = BINARY_OP_MAP[rawOp];
        if (!op || !QUANTIFIED_OPS.has(op) || !ae.lexpr || !ae.rexpr) {
          throw new SqlSyntaxError(
            `unsupported quantified operator "${rawOp}"`,
            relPos(loc)
          );
        }
        return {
          kind: "quantified",
          op: op as "=" | "!=" | "<" | "<=" | ">" | ">=",
          quantifier: ae.kind === "AEXPR_OP_ALL" ? "ALL" : "ANY",
          left: this.translate(ae.lexpr),
          right: this.translate(ae.rexpr),
        };
      }

      case "AEXPR_IN": {
        const not = rawOp === "<>";
        const listItems =
          ae.rexpr && "List" in ae.rexpr && ae.rexpr.List
            ? (ae.rexpr.List.items ?? [])
            : [];
        return {
          kind: "in",
          expr: this.translate(ae.lexpr),
          list: listItems.map((item) => this.translate(item)),
          not,
        };
      }

      case "AEXPR_DISTINCT":
      case "AEXPR_NOT_DISTINCT":
        return {
          kind: "is_distinct",
          left: this.translate(ae.lexpr),
          right: this.translate(ae.rexpr),
          not: ae.kind === "AEXPR_NOT_DISTINCT",
        };

      case "AEXPR_BETWEEN":
      case "AEXPR_NOT_BETWEEN":
      case "AEXPR_BETWEEN_SYM":
      case "AEXPR_NOT_BETWEEN_SYM": {
        const bounds =
          ae.rexpr && "List" in ae.rexpr && ae.rexpr.List
            ? (ae.rexpr.List.items ?? [])
            : [];
        if (bounds.length !== 2) {
          throw new SqlSyntaxError("BETWEEN requires two bounds", relPos(loc));
        }
        const not =
          ae.kind === "AEXPR_NOT_BETWEEN" || ae.kind === "AEXPR_NOT_BETWEEN_SYM";
        const symmetric =
          ae.kind === "AEXPR_BETWEEN_SYM" || ae.kind === "AEXPR_NOT_BETWEEN_SYM";
        const base = {
          kind: "between" as const,
          expr: this.translate(ae.lexpr),
          low: this.translate(bounds[0]),
          high: this.translate(bounds[1]),
          not,
        };
        return symmetric ? { ...base, symmetric: true as const } : base;
      }

      case "AEXPR_LIKE":
      case "AEXPR_ILIKE":
        return {
          kind: "like",
          expr: this.translate(ae.lexpr),
          pattern: this.translate(ae.rexpr),
          caseInsensitive: ae.kind === "AEXPR_ILIKE",
          not: rawOp.startsWith("!"),
        };

      case "AEXPR_NULLIF":
        return {
          kind: "call",
          fnName: "NULLIF",
          args: [this.translate(ae.lexpr), this.translate(ae.rexpr)],
        };

      default:
        throw new SqlSyntaxError(
          `unsupported expression kind ${ae.kind ?? "unknown"}`,
          relPos(loc)
        );
    }
  }

  private translateTypeCast(tc: TypeCast): WhereAst {
    if (!tc.typeName) {
      throw new SqlSyntaxError("missing type name in cast", relPos(tc.location));
    }
    if (tc.typeName.typmods && tc.typeName.typmods.length > 0) {
      throw new SqlSyntaxError(
        "type modifiers in casts are not supported",
        relPos(tc.location)
      );
    }
    const { targetType, isArray } = formatTypeName(tc.typeName);
    return {
      kind: "cast",
      expr: this.translate(tc.arg),
      targetType,
      isArray,
    };
  }

  private translateFuncCall(fc: FuncCall): WhereAst {
    if (fc.agg_distinct || fc.agg_order || fc.agg_star || fc.over || fc.agg_filter) {
      throw new SqlSyntaxError(
        "aggregate and window functions are not supported in WHERE clauses",
        relPos(fc.location)
      );
    }
    const names = (fc.funcname ?? []).map(nodeString).filter(Boolean);
    const rawName =
      names.length === 2 && names[0] === "pg_catalog"
        ? names[1]!
        : names.join(".");
    const fnName = rawName.toUpperCase();
    const args = fc.args ?? [];
    if (!SUPPORTED_WHERE_FUNCTIONS.has(fnName)) {
      throw new SqlSyntaxError(
        `Unknown or unsupported function ${rawName}/${args.length}`,
        relPos(fc.location)
      );
    }
    return this.withDepth(fc.location, () => ({
      kind: "call",
      fnName,
      args: args.map((a) => this.translate(a)),
    }));
  }

  private translateSubLink(sl: SubLink, not: boolean): WhereAst {
    if (sl.subLinkType !== "ANY_SUBLINK" || !sl.testexpr || !sl.subselect) {
      throw new SqlSyntaxError(
        "only IN (SELECT ...) and NOT IN (SELECT ...) subqueries are supported",
        relPos(sl.location)
      );
    }
    const selectStmt =
      "SelectStmt" in sl.subselect ? sl.subselect.SelectStmt : undefined;
    if (!selectStmt) {
      throw new SqlSyntaxError("expected SELECT in subquery", relPos(sl.location));
    }
    const leftExpr = this.translate(sl.testexpr);
    const spec = this.translateSubquerySelect(selectStmt, sl.location);
    const dependencyIndex = this.subqueries.length;
    this.subqueries.push(spec);
    return {
      kind: "in_subquery",
      expr: leftExpr,
      subquery: spec,
      not,
      dependencyIndex,
    };
  }

  private translateSubquerySelect(
    stmt: SelectStmt,
    sublinkLoc: number | undefined
  ): SubquerySpec {
    if (
      stmt.groupClause?.length ||
      stmt.havingClause ||
      stmt.sortClause?.length ||
      stmt.limitCount ||
      stmt.limitOffset ||
      stmt.withClause ||
      stmt.larg ||
      stmt.rarg
    ) {
      throw new SqlSyntaxError(
        "subquery only supports SELECT <cols> FROM <table> [WHERE <expr>]",
        relPos(sublinkLoc)
      );
    }
    const fromClause = stmt.fromClause ?? [];
    if (fromClause.length !== 1 || !("RangeVar" in fromClause[0]!) || !fromClause[0]!.RangeVar) {
      throw new SqlSyntaxError(
        "subquery FROM clause must reference a single table",
        relPos(sublinkLoc)
      );
    }
    const rv: RangeVar = fromClause[0]!.RangeVar;
    const schema = rv.schemaname || undefined;
    const table = rv.relname ?? "";
    const alias = rv.alias?.aliasname || undefined;

    const rawTargets = stmt.targetList ?? [];
    if (rawTargets.length === 0) {
      throw new SqlSyntaxError(
        "Subquery SELECT list must reference columns",
        relPos(sublinkLoc)
      );
    }

    const selectTargets: WhereAst[] = [];
    for (const t of rawTargets) {
      const rt = (t as { ResTarget?: ResTarget }).ResTarget;
      if (!rt?.val) {
        throw new SqlSyntaxError(
          "Subquery SELECT list must reference columns",
          relPos(sublinkLoc)
        );
      }
      const translated = this.translate(rt.val);
      if (translated.kind === "row_tuple" && rawTargets.length === 1) {
        selectTargets.push(...translated.elements);
      } else {
        selectTargets.push(translated);
      }
    }

    const columns = selectTargets.map((target) => {
      const unwrapped = target.kind === "cast" ? target.expr : target;
      if (unwrapped.kind !== "column") {
        throw new SqlSyntaxError(
          "Subquery SELECT list must reference columns",
          relPos(sublinkLoc)
        );
      }
      return unwrapped.name;
    });

    let whereSql: string | undefined;
    let whereAst: WhereAst | undefined;

    if (stmt.whereClause) {
      if (++this.subqueryDepth > MAX_SUBQUERY_DEPTH) {
        throw new SqlSyntaxError(
          `subquery nesting exceeds maximum depth of ${MAX_SUBQUERY_DEPTH}`,
          relPos(sublinkLoc)
        );
      }
      const savedSubqueries = this.subqueries;
      this.subqueries = [];
      try {
        whereAst = this.translate(stmt.whereClause);
        whereSql = extractSubqueryWhereSql(this.wrappedSql, rv.location ?? 0);
      } finally {
        this.subqueries = savedSubqueries;
        this.subqueryDepth--;
      }
    }

    return {
      columns,
      ...(selectTargets.some((target) => target.kind === "cast")
        ? {
            hasCasts: true,
            columnCasts: selectTargets.map((target) =>
              target.kind === "cast"
                ? `${target.targetType}${target.isArray ? "[]" : ""}`
                : undefined
            ),
          }
        : {}),
      schema,
      table,
      alias,
      whereSql,
      whereAst,
    };
  }
}

/**
 * Extracts the raw SQL text of a subquery's `WHERE` clause from `wrappedSql`
 * starting after the subquery's `FROM` `RangeVar` up to the matching `)` token.
 */
function extractSubqueryWhereSql(wrappedSql: string, rangeVarBytePos: number): string {
  const bytes = Buffer.from(wrappedSql, "utf8");
  const scanned = scanSync(wrappedSql);
  const tokens = scanned.tokens;
  let parenDepth = 0;
  let whereEndByte = -1;

  for (const tok of tokens) {
    if (tok.start < rangeVarBytePos) continue;
    if (whereEndByte < 0) {
      if (tok.keywordKind > 0 && tok.text.toUpperCase() === "WHERE" && parenDepth === 0) {
        whereEndByte = tok.end;
      } else if (tok.tokenName === "ASCII_40" /* '(' */) {
        parenDepth++;
      } else if (tok.tokenName === "ASCII_41" /* ')' */) {
        if (parenDepth === 0) break;
        parenDepth--;
      }
      continue;
    }

    if (tok.tokenName === "ASCII_40" /* '(' */) {
      parenDepth++;
    } else if (tok.tokenName === "ASCII_41" /* ')' */) {
      if (parenDepth === 0) {
        return bytes.subarray(whereEndByte, tok.start).toString("utf8").trim();
      }
      parenDepth--;
    }
  }
  return whereEndByte >= 0
    ? bytes.subarray(whereEndByte).toString("utf8").trim()
    : "";
}

export function parseWhereClauseWithSubqueries(whereSql: string): {
  ast: WhereAst;
  subqueries: SubquerySpec[];
} {
  if (whereSql.includes("\0")) {
    throw new SqlSyntaxError("NUL byte not allowed in SQL", whereSql.indexOf("\0"));
  }
  if (!whereSql.trim()) {
    throw new SqlSyntaxError("syntax error at end of input", whereSql.length);
  }

  const wrappedSql = `${WHERE_PREFIX}${whereSql}`;
  // Token-level hygiene check via Postgres's C lexer: reject block comments,
  // dollar-quoted / Unicode-escape strings & identifiers, adjacent string literal
  // continuations, non-breaking spaces outside literals, and excessive paren depth.
  try {
    const scanned = scanSync(whereSql);
    let parenDepth = 0;
    let consecutiveUnary = 0;
    let prevEnd = 0;
    const rawBytes = Buffer.from(whereSql, "utf8");
    for (const tok of scanned.tokens) {
      if (tok.start > prevEnd) {
        const gap = rawBytes.subarray(prevEnd, tok.start).toString("utf8");
        if (gap.includes("\u00a0")) {
          throw new SqlSyntaxError("non-breaking space not allowed in SQL", prevEnd);
        }
      }
      prevEnd = tok.end;

      if (tok.tokenName === "C_COMMENT") {
        throw new SqlSyntaxError("block comments are not supported in WHERE clauses", tok.start);
      }
      if (/^[uU]&['"]/.test(tok.text)) {
        throw new SqlSyntaxError(
          "Unicode-escape strings and identifiers are not supported in WHERE clauses",
          tok.start
        );
      }
      if (tok.tokenName === "SCONST") {
        if (tok.text.startsWith("$")) {
          throw new SqlSyntaxError(
            "dollar-quoted strings are not supported in WHERE clauses",
            tok.start
          );
        }
        // Detect adjacent string literal continuation (`'a'\n'b'`) merged by PG's lexer
        if (tok.text.startsWith("'") && hasStringContinuation(tok.text)) {
          throw new SqlSyntaxError(
            "adjacent string literal continuation is not supported in WHERE clauses",
            tok.start
          );
        }
      }
      if (tok.tokenName === "IDENT" && tok.text.includes("\u00a0")) {
        throw new SqlSyntaxError("non-breaking space not allowed in SQL", tok.start);
      }
      if (tok.tokenName === "ASCII_40") {
        consecutiveUnary = 0;
        if (++parenDepth > MAX_PARSE_DEPTH) {
          throw new SqlSyntaxError(
            `expression nesting exceeds maximum depth of ${MAX_PARSE_DEPTH}`,
            tok.start
          );
        }
      } else if (tok.tokenName === "ASCII_41") {
        consecutiveUnary = 0;
        parenDepth = Math.max(0, parenDepth - 1);
      } else if (tok.text === "-" || tok.text === "+") {
        if (++consecutiveUnary > MAX_PARSE_DEPTH) {
          throw new SqlSyntaxError(
            `expression nesting exceeds maximum depth of ${MAX_PARSE_DEPTH}`,
            tok.start
          );
        }
      } else if (tok.tokenName !== "SQL_COMMENT") {
        consecutiveUnary = 0;
      }
    }
  } catch (err) {
    if (err instanceof SqlSyntaxError) throw err;
    throw new SqlSyntaxError(err instanceof Error ? err.message : String(err), 0);
  }

  let parsed;
  try {
    parsed = parseSync(wrappedSql);
  } catch (err) {
    const rawMsg = err instanceof Error ? err.message : String(err);
    const cursorPos = (err as { cursorPosition?: number }).cursorPosition;
    const pos =
      typeof cursorPos === "number" && cursorPos >= 1
        ? Math.max(0, cursorPos - 1 - WHERE_QUERY_PREFIX_LENGTH)
        : 0;
    throw new SqlSyntaxError(rawMsg, pos);
  }

  const stmts = parsed.stmts ?? [];
  if (stmts.length !== 1 || !stmts[0]?.stmt || !("SelectStmt" in stmts[0].stmt)) {
    throw new SqlSyntaxError("expected a single WHERE boolean expression", 0);
  }
  const selectStmt = stmts[0].stmt.SelectStmt;
  if (
    !selectStmt?.whereClause ||
    selectStmt.groupClause?.length ||
    selectStmt.havingClause ||
    selectStmt.sortClause?.length ||
    selectStmt.limitCount ||
    selectStmt.limitOffset ||
    selectStmt.lockingClause?.length ||
    selectStmt.withClause ||
    selectStmt.larg ||
    selectStmt.rarg
  ) {
    throw new SqlSyntaxError("unexpected clause in WHERE expression", 0);
  }

  const translator = new PgAstTranslator(wrappedSql);
  const ast = translator.translate(selectStmt.whereClause);
  assertAstDepthWithinLimit(ast);
  return { ast, subqueries: translator.subqueries };
}

function hasStringContinuation(rawLit: string): boolean {
  let i = 1; // skip opening quote
  while (i < rawLit.length) {
    if (rawLit[i] === "'") {
      if (rawLit[i + 1] === "'") {
        i += 2; // escaped quote ''
        continue;
      }
      // Found closing quote: if more characters follow, PG merged a continuation literal.
      return i < rawLit.length - 1;
    }
    i++;
  }
  return false;
}

export function parseWhereClause(whereSql: string): WhereAst {
  return parseWhereClauseWithSubqueries(whereSql).ast;
}
