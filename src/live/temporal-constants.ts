/**
 * Refuses, when a query is compiled, a date or timestamp constant that the live evaluator
 * cannot read.
 *
 * Postgres reads many spellings of a date (`'0044-03-15 BC'`, `'epoch'`, `'01/02/2024'`, a
 * year over 9999, a named time zone). The evaluator reads the ISO form Postgres prints for
 * ordinary values (`parsePgTimestampMicros`). The first answer of a query comes from Postgres,
 * so such a constant used to be accepted with 200; the evaluator then failed on the first
 * changed row that it compared with the constant, and every follower of the query got
 * `409 must-refetch` on each write to the table (#321). A request for such a query now gets
 * 400 with the reason, before anything is loaded.
 *
 * Checked: a quoted constant or a text parameter that is compared (`=`, `<`, `IN`, `BETWEEN`,
 * `IS DISTINCT FROM`, `= ANY(ARRAY[...])`, `NULLIF`) with a date, timestamp or timestamptz
 * column or cast, and a constant that is cast to one of these types. Subqueries are checked
 * where they are compiled.
 */

import type { A_Expr, Node, TypeCast } from "libpg-query";
import {
  decodeAConst,
  extractPgString,
  extractQualifiedNameLast,
  extractStringList,
  LiveSqlValidationError,
} from "./pg-ast.ts";
import { parsePgTimestampMicros, type RowLayout } from "./sql-evaluator.ts";

const TEMPORAL_TYPES: ReadonlySet<string> = new Set(["date", "timestamp", "timestamptz"]);
const COMPARISON_OPERATORS: ReadonlySet<string> = new Set(["=", "<>", "!=", "<", "<=", ">", ">="]);

/** The date/time type of a column reference or cast, as the evaluator will hold its value. */
function temporalTypeOf(node: Node, layout: RowLayout): string | undefined {
  if ("ColumnRef" in node && node.ColumnRef) {
    const fields = node.ColumnRef.fields ?? [];
    const last = fields[fields.length - 1];
    if (!last || "A_Star" in last) return undefined;
    const name = extractPgString(last);
    if (name === null) return undefined;
    const qualifier =
      fields.length >= 2 ? (extractPgString(fields[fields.length - 2]) ?? undefined) : undefined;
    const resolved = layout.resolve(qualifier, name);
    if (resolved.kind !== "local" && resolved.kind !== "outer") return undefined;
    const typeName = resolved.typeName?.toLowerCase();
    return typeName !== undefined && TEMPORAL_TYPES.has(typeName) ? typeName : undefined;
  }
  if ("TypeCast" in node && node.TypeCast) return temporalCastType(node.TypeCast);
  return undefined;
}

function temporalCastType(cast: TypeCast): string | undefined {
  const typeName = cast.typeName;
  if (!typeName || (typeName.arrayBounds && typeName.arrayBounds.length > 0)) return undefined;
  const names = extractStringList(typeName.names);
  const base = names[names.length - 1]?.toLowerCase();
  return base !== undefined && TEMPORAL_TYPES.has(base) ? base : undefined;
}

export function checkTemporalConstants(
  node: Node | undefined,
  layout: RowLayout,
  params: readonly unknown[]
): void {
  if (!node) return;

  const constantText = (operand: Node | undefined): string | undefined => {
    if (!operand) return undefined;
    if ("A_Const" in operand && operand.A_Const) {
      const value = "sval" in operand.A_Const ? decodeAConst(operand.A_Const) : undefined;
      return typeof value === "string" ? value : undefined;
    }
    if ("ParamRef" in operand && operand.ParamRef) {
      const value = params[(operand.ParamRef.number ?? 1) - 1];
      return typeof value === "string" ? value : undefined;
    }
    return undefined;
  };

  const read = (text: string, typeName: string): void => {
    if (parsePgTimestampMicros(text) !== null) return;
    throw new LiveSqlValidationError(
      `this server cannot read the ${typeName} constant "${text}": write it as ` +
        `YYYY-MM-DD, optionally followed by HH:MM:SS, a fraction and a numeric offset ` +
        `such as +02 or +02:00, or as infinity or -infinity (years 0001 to 9999, ` +
        `no time zone name)`
    );
  };

  const checkPair = (a: Node | undefined, b: Node | undefined): void => {
    if (!a || !b) return;
    for (const [typed, constant] of [
      [a, b],
      [b, a],
    ] as const) {
      const text = constantText(constant);
      if (text === undefined) continue;
      const typeName = temporalTypeOf(typed, layout);
      if (typeName !== undefined) read(text, typeName);
    }
  };

  const checkExpr = (expr: A_Expr): void => {
    const items = expr.rexpr && "List" in expr.rexpr ? (expr.rexpr.List?.items ?? []) : [];
    switch (expr.kind) {
      case "AEXPR_OP":
        if (COMPARISON_OPERATORS.has(extractQualifiedNameLast(expr.name))) {
          checkPair(expr.lexpr, expr.rexpr);
        }
        break;
      case "AEXPR_DISTINCT":
      case "AEXPR_NOT_DISTINCT":
      case "AEXPR_NULLIF":
        checkPair(expr.lexpr, expr.rexpr);
        break;
      case "AEXPR_IN":
        for (const item of items) checkPair(expr.lexpr, item);
        break;
      case "AEXPR_BETWEEN":
      case "AEXPR_NOT_BETWEEN":
      case "AEXPR_BETWEEN_SYM":
      case "AEXPR_NOT_BETWEEN_SYM":
        for (const item of items.slice(0, 2)) checkPair(expr.lexpr, item);
        break;
      case "AEXPR_OP_ANY":
      case "AEXPR_OP_ALL":
        if (
          COMPARISON_OPERATORS.has(extractQualifiedNameLast(expr.name)) &&
          expr.rexpr &&
          "A_ArrayExpr" in expr.rexpr &&
          expr.rexpr.A_ArrayExpr
        ) {
          for (const element of expr.rexpr.A_ArrayExpr.elements ?? []) {
            checkPair(expr.lexpr, element);
          }
        }
        break;
      default:
        break;
    }
  };

  const visit = (current: unknown): void => {
    if (Array.isArray(current)) {
      for (const item of current) visit(item);
      return;
    }
    if (current === null || typeof current !== "object") return;
    const here = current as Node;
    if ("SubLink" in here && here.SubLink) {
      visit(here.SubLink.testexpr);
      return;
    }
    if ("A_Expr" in here && here.A_Expr) checkExpr(here.A_Expr);
    if ("TypeCast" in here && here.TypeCast) {
      const typeName = temporalCastType(here.TypeCast);
      const text = typeName === undefined ? undefined : constantText(here.TypeCast.arg);
      if (typeName !== undefined && text !== undefined) read(text, typeName);
    }
    for (const value of Object.values(current)) visit(value);
  };

  visit(node);
}
