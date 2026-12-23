/**
 * Structured Subset Snapshot Query Parser, Validator, SQL Compiler, and In-Memory Evaluator.
 *
 * Mirrors `Electric.Shapes.Shape.Subset` (`subset.ex`) and `@electric-sql/client`'s
 * `compileExpression` / `compileOrderBy`.
 */

import { ShapeValidationError } from "../engine/key.ts";
import { compareJsonb, jsonbSortKey, type PgJson } from "./jsonb.ts";
import { coerceTypedValue } from "../pg/oids.ts";
import { getOwn } from "../own-keys.ts";
import type {
  RelationInfo,
  RowData,
  SerializedExpression,
  SerializedOrderByClause,
  SubsetParams,
} from "../types.ts";
import {
  compileWhereClause,
  sqlCompareValues,
} from "./evaluator.ts";
import { SqlSyntaxError, tokenizeWhereClause } from "./lexer.ts";
import { referencedParamIndexes, type WhereAst } from "./parser.ts";

function quoteIdent(ident: string): string {
  return `"${ident.replace(/"/g, '""')}"`;
}

/**
 * Compiles a structured `SerializedExpression` into PostgreSQL SQL.
 */
export function compileSerializedExpression(
  expr: SerializedExpression,
  columnMapper?: (col: string) => string
): string {
  if (!expr || typeof expr !== "object") {
    throw new ShapeValidationError("subset.where_expr", "must be an object");
  }
  switch (expr.type) {
    case "ref": {
      if (typeof expr.column !== "string" || expr.column.length === 0) {
        throw new ShapeValidationError(
          "subset.where_expr",
          "column reference must be a non-empty string"
        );
      }
      const mapped = columnMapper ? columnMapper(expr.column) : expr.column;
      return quoteIdent(mapped);
    }
    case "val": {
      if (
        typeof expr.paramIndex !== "number" ||
        !Number.isInteger(expr.paramIndex) ||
        expr.paramIndex < 1
      ) {
        throw new ShapeValidationError(
          "subset.where_expr",
          "paramIndex must be a positive integer"
        );
      }
      return `$${expr.paramIndex}`;
    }
    case "func": {
      if (!Array.isArray(expr.args)) {
        throw new ShapeValidationError(
          "subset.where_expr",
          "func args must be an array"
        );
      }
      const args = expr.args.map((a) =>
        compileSerializedExpression(a, columnMapper)
      );
      switch (expr.name) {
        case "eq":
          return `${args[0]} = ${args[1]}`;
        case "neq":
        case "ne":
          return `${args[0]} != ${args[1]}`;
        case "gt":
          return `${args[0]} > ${args[1]}`;
        case "gte":
          return `${args[0]} >= ${args[1]}`;
        case "lt":
          return `${args[0]} < ${args[1]}`;
        case "lte":
          return `${args[0]} <= ${args[1]}`;
        case "and":
          return args.length === 0
            ? "TRUE"
            : args.map((a) => `(${a})`).join(" AND ");
        case "or":
          return args.length === 0
            ? "FALSE"
            : args.map((a) => `(${a})`).join(" OR ");
        case "not":
          return `NOT (${args[0]})`;
        case "in":
          return `${args[0]} = ANY(${args[1]})`;
        case "like":
          return `${args[0]} LIKE ${args[1]}`;
        case "ilike":
          return `${args[0]} ILIKE ${args[1]}`;
        case "isNull":
        case "isUndefined":
          return `${args[0]} IS NULL`;
        case "isNotNull":
          return `${args[0]} IS NOT NULL`;
        case "upper":
          return `UPPER(${args[0]})`;
        case "lower":
          return `LOWER(${args[0]})`;
        case "length":
          return `LENGTH(${args[0]})`;
        case "concat":
          return `CONCAT(${args.join(", ")})`;
        case "coalesce":
          return `COALESCE(${args.join(", ")})`;
        default:
          throw new ShapeValidationError(
            "subset.where_expr",
            `Unknown function: ${expr.name}`
          );
      }
    }
    default:
      throw new ShapeValidationError(
        "subset.where_expr",
        "Unknown expression node type"
      );
  }
}

export interface ParsedOrderByItem {
  column: string;
  direction: "asc" | "desc";
  nulls: "first" | "last";
}

/**
 * Compiles structured `SerializedOrderByClause[]` into PostgreSQL SQL.
 */
export function compileSerializedOrderBy(
  clauses: SerializedOrderByClause[],
  columnMapper?: (col: string) => string
): string {
  if (!Array.isArray(clauses) || clauses.length === 0) {
    throw new ShapeValidationError(
      "subset.order_by_expr",
      "must be a non-empty array"
    );
  }
  return clauses
    .map((c) => {
      if (!c || typeof c.column !== "string" || c.column.length === 0) {
        throw new ShapeValidationError(
          "subset.order_by_expr",
          "each clause must specify a column"
        );
      }
      if (
        c.direction !== undefined &&
        c.direction !== "asc" &&
        c.direction !== "desc"
      ) {
        throw new ShapeValidationError(
          "subset.order_by_expr",
          `invalid direction "${String(c.direction)}"`
        );
      }
      if (
        c.nulls !== undefined &&
        c.nulls !== "first" &&
        c.nulls !== "last"
      ) {
        throw new ShapeValidationError(
          "subset.order_by_expr",
          `invalid nulls ordering "${String(c.nulls)}"`
        );
      }
      const col = columnMapper ? columnMapper(c.column) : c.column;
      let sql = quoteIdent(col);
      if (c.direction === "desc") sql += " DESC";
      if (c.nulls === "first") sql += " NULLS FIRST";
      if (c.nulls === "last") sql += " NULLS LAST";
      return sql;
    })
    .join(", ");
}

/**
 * Parses and validates a SQL `ORDER BY` clause (`col1 ASC NULLS FIRST, "col2" DESC`).
 */
export function parseOrderBySql(orderBySql: string): ParsedOrderByItem[] {
  const tokens = tokenizeWhereClause(orderBySql);
  const items: ParsedOrderByItem[] = [];
  let pos = 0;

  while (pos < tokens.length && tokens[pos]!.type !== "EOF") {
    let tok = tokens[pos]!;
    if (tok.type !== "IDENT" && tok.type !== "QUOTED_IDENT") {
      throw new ShapeValidationError(
        "subset.order_by",
        `Invalid ORDER BY column at "${tok.value}"`
      );
    }
    pos++;
    let colName = tok.value;
    // Allow optional table qualifier `tbl.col`
    if (tokens[pos]?.type === "DOT") {
      pos++;
      const next = tokens[pos];
      if (!next || (next.type !== "IDENT" && next.type !== "QUOTED_IDENT")) {
        throw new ShapeValidationError(
          "subset.order_by",
          "Expected column identifier after '.'"
        );
      }
      colName = next.value;
      pos++;
    }

    let direction: "asc" | "desc" = "asc";
    tok = tokens[pos]!;
    if (
      (tok.type === "IDENT" || tok.type === "KEYWORD") &&
      (tok.value.toUpperCase() === "ASC" || tok.value.toUpperCase() === "DESC")
    ) {
      direction = tok.value.toUpperCase() === "DESC" ? "desc" : "asc";
      pos++;
    }

    // PostgreSQL default: ASC -> NULLS LAST, DESC -> NULLS FIRST
    let nulls: "first" | "last" = direction === "asc" ? "last" : "first";
    tok = tokens[pos]!;
    if (
      (tok.type === "IDENT" || tok.type === "KEYWORD") &&
      tok.value.toUpperCase() === "NULLS"
    ) {
      pos++;
      const nullsTok = tokens[pos];
      const upper = nullsTok?.value.toUpperCase();
      if (upper !== "FIRST" && upper !== "LAST") {
        throw new ShapeValidationError(
          "subset.order_by",
          `Expected FIRST or LAST after NULLS`
        );
      }
      nulls = upper === "FIRST" ? "first" : "last";
      pos++;
    }

    items.push({ column: colName, direction, nulls });

    if (tokens[pos]?.type === "COMMA") {
      pos++;
      if (tokens[pos]?.type === "EOF") {
        throw new ShapeValidationError(
          "subset.order_by",
          "Trailing comma in ORDER BY"
        );
      }
    } else if (tokens[pos]?.type !== "EOF") {
      throw new ShapeValidationError(
        "subset.order_by",
        `Unexpected token "${tokens[pos]!.value}" in ORDER BY`
      );
    }
  }

  if (items.length === 0) {
    throw new ShapeValidationError("subset.order_by", "can't be empty");
  }
  return items;
}

/**
 * Validates sequential 1-indexed `$1..$n` parameter numbering matching `subset.ex`.
 */
export function validateSequentialParams(
  params: Record<string, unknown> | undefined,
  fieldName = "params"
): void {
  if (!params) return;
  const keys = Object.keys(params);
  if (keys.length === 0) return;

  const nums = keys.map((k) => {
    if (!/^\d+$/.test(k)) {
      throw new ShapeValidationError(
        fieldName,
        "Parameters must be numbered sequentially, starting from 1"
      );
    }
    return Number(k);
  });
  nums.sort((a, b) => a - b);
  for (let i = 0; i < nums.length; i++) {
    if (nums[i] !== i + 1) {
      throw new ShapeValidationError(
        fieldName,
        "Parameters must be numbered sequentially, starting from 1"
      );
    }
  }
}

/**
 * Rejects parameters the where clause never refers to. Postgres refuses a bind with more
 * values than the statement uses (and cannot type a skipped `$n`), so an unused parameter
 * would otherwise fail later as a database error instead of as a mistake in the request.
 */
export function validateParamsUsed(
  where: WhereAst,
  params: Record<string, unknown> | undefined,
  fieldName = "params"
): void {
  if (!params) return;
  const keys = Object.keys(params);
  if (keys.length === 0) return;
  const used = referencedParamIndexes(where);
  const unused = keys
    .map((k) => Number(k.startsWith("$") ? k.slice(1) : k))
    .filter((n) => !used.has(n))
    .sort((a, b) => a - b);
  if (unused.length > 0) {
    throw new ShapeValidationError(
      fieldName,
      `parameter $${unused[0]} is not used by the where clause`
    );
  }
}

/**
 * Validates and normalizes `SubsetParams`, compiling `whereExpr` / `orderByExpr` if needed.
 */
export function normalizeAndValidateSubset(
  raw: SubsetParams,
  relation?: RelationInfo
): SubsetParams {
  const normalized: SubsetParams = { ...raw };

  if (normalized.whereExpr && !normalized.where) {
    normalized.where = compileSerializedExpression(normalized.whereExpr);
  }
  if (normalized.orderByExpr && !normalized.orderBy) {
    normalized.orderBy = compileSerializedOrderBy(normalized.orderByExpr);
  }

  if (normalized.params) {
    validateSequentialParams(normalized.params, "subset.params");
  }

  if (normalized.limit !== undefined) {
    if (
      typeof normalized.limit !== "number" ||
      !Number.isInteger(normalized.limit) ||
      normalized.limit <= 0
    ) {
      throw new ShapeValidationError(
        "subset.limit",
        "must be a positive integer greater than 0"
      );
    }
  }

  if (normalized.offset !== undefined) {
    if (
      typeof normalized.offset !== "number" ||
      !Number.isInteger(normalized.offset) ||
      normalized.offset < 0
    ) {
      throw new ShapeValidationError(
        "subset.offset",
        "must be a non-negative integer"
      );
    }
  }

  if (
    (normalized.limit !== undefined || normalized.offset !== undefined) &&
    !normalized.orderBy
  ) {
    throw new ShapeValidationError(
      "subset.order_by",
      "order_by is required when limit or offset is present"
    );
  }

  if (normalized.where) {
    let compiled;
    try {
      compiled = compileWhereClause(normalized.where, normalized.params);
    } catch (err) {
      const msg =
        err instanceof SqlSyntaxError || err instanceof Error
          ? err.message
          : "Invalid subset WHERE clause";
      throw new ShapeValidationError("subset.where", msg);
    }
    if (compiled.subqueries.length > 0) {
      throw new ShapeValidationError(
        "subset.where",
        "Subqueries are not allowed in subsets"
      );
    }
    validateParamsUsed(compiled.ast, normalized.params, "subset.params");
    if (relation) {
      const validCols = new Set(relation.columns.map((c) => c.name));
      for (const refCol of compiled.referencedColumns) {
        if (!validCols.has(refCol)) {
          throw new ShapeValidationError(
            "subset.where",
            `Column "${refCol}" does not exist on table "${relation.schema}"."${relation.table}"`
          );
        }
      }
    }
  }

  if (normalized.orderBy) {
    const parsedItems = parseOrderBySql(normalized.orderBy);
    if (relation) {
      const validCols = new Set(relation.columns.map((c) => c.name));
      for (const item of parsedItems) {
        if (!validCols.has(item.column)) {
          throw new ShapeValidationError(
            "subset.order_by",
            `Column "${item.column}" does not exist on table "${relation.schema}"."${relation.table}"`
          );
        }
      }
    }
  }

  return normalized;
}

/**
 * Evaluates a `SubsetParams` query in memory over `rows` (used when `SnapshotProvider`
 * is an in-memory mock rather than a live PostgreSQL connection).
 */
export function evaluateSubsetInMemory(
  rows: RowData[],
  relation: RelationInfo,
  subset: SubsetParams
): RowData[] {
  let result = [...rows];

  if (subset.where) {
    const filter = compileWhereClause(subset.where, subset.params);
    result = result.filter((r) => filter.evaluate(r, relation));
  }

  if (subset.orderBy && result.length > 1) {
    const orderItems = parseOrderBySql(subset.orderBy);
    const colMap = new Map(relation.columns.map((c) => [c.name, c]));

    const jsonb = orderItems.map(item => {
      const column = colMap.get(item.column);
      return column?.typeName === "jsonb" && !column.dimensions;
    });

    // O(N) Schwartzian key pre-coercion so `coerceTypedValue` runs once per row instead of O(N log N)
    const decorated = result.map((row, origIdx) => {
      const keys = orderItems.map((item, i) => {
        const raw = getOwn(row, item.column);
        if (raw === null || raw === undefined) return undefined;
        if (jsonb[i]) return jsonbSortKey(raw);
        const meta = colMap.get(item.column);
        return meta
          ? coerceTypedValue(raw, meta.typeName, meta.dimensions ?? 0)
          : raw;
      });
      return { row, keys, origIdx };
    });

    decorated.sort((a, b) => {
      for (let i = 0; i < orderItems.length; i++) {
        const item = orderItems[i]!;
        const valA = a.keys[i];
        const valB = b.keys[i];
        const aNull = valA === undefined;
        const bNull = valB === undefined;

        if (aNull && bNull) continue;
        if (aNull) return item.nulls === "first" ? -1 : 1;
        if (bNull) return item.nulls === "first" ? 1 : -1;

        const cmp = jsonb[i] ? compareJsonb(valA as PgJson, valB as PgJson) : sqlCompareValues(valA, valB);
        if (cmp !== 0) {
          return item.direction === "desc" ? -cmp : cmp;
        }
      }
      return a.origIdx - b.origIdx;
    });

    result = decorated.map((d) => d.row);
  }

  if (subset.offset !== undefined && subset.offset > 0) {
    result = result.slice(subset.offset);
  }
  if (subset.limit !== undefined) {
    result = result.slice(0, subset.limit);
  }

  return result;
}
