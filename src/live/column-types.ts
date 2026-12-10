/**
 * Live queries over columns of types the evaluator has no model for (issue 141).
 *
 * The evaluator holds a value of such a type (citext, ranges, inet, macaddr, pg_lsn, money,
 * hstore, ...) as the text Postgres prints for it. Selecting it is exact, and so are
 * IS [NOT] NULL and a cast to text. Comparing, grouping, deduplicating, ordering or computing
 * with it compares that text instead of the value (`'Alice'` and `'alice'` are the same citext,
 * `[3,7]` and `[3,8)` the same range), so a query that does is refused with a 400.
 *
 * Text columns with a nondeterministic (for example case-insensitive) collation are handled the
 * same way (issue 143): the evaluator compares text exactly.
 *
 * Columns are matched by name in the whole statement, whatever table they come from: a
 * column of another table with the same name is refused too, which errs on the safe side.
 */

import type { RelationInfo } from "../types.ts";
import { LiveSqlValidationError } from "./pg-ast.ts";

/** Column types the live evaluator reads into values it compares as Postgres does. */
const MODELLED_TYPES = new Set([
  "bool",
  "int2",
  "int4",
  "int8",
  "oid",
  "numeric",
  "float4",
  "float8",
  "text",
  "varchar",
  "bpchar",
  "char",
  "name",
  "date",
  "timestamp",
  "timestamptz",
  "time",
  "timetz",
  "interval",
  "uuid",
  "json",
  "jsonb",
  "bytea",
]);

/** Casts that print a value with its type's output function, as the query would show it. */
const TEXT_CASTS = new Set(["text", "varchar"]);

function lastName(names: unknown): string | undefined {
  if (!Array.isArray(names) || names.length === 0) return undefined;
  const last = names[names.length - 1] as { String?: { sval?: string } } | undefined;
  return last?.String?.sval?.toLowerCase();
}

/** The column name a ColumnRef ends in, if it names one (not `*`). */
function columnRefName(ref: { fields?: unknown[] }): string | undefined {
  const fields = ref.fields ?? [];
  const last = fields[fields.length - 1] as { String?: { sval?: string } } | undefined;
  return last?.String?.sval;
}

/**
 * Refuses `stmt` when it uses a column of an unmodelled type other than by selecting it as an
 * output column of the query, testing it for NULL or casting it to text.
 */
export function checkUnmodelledColumnUses(stmt: object, relations: readonly RelationInfo[]): void {
  const unmodelled = new Map<string, string>();
  /** Columns whose collation is nondeterministic (issue 143): `'U2' = 'u2'` under it. */
  const caseInsensitive = new Map<string, string>();
  for (const rel of relations) {
    for (const col of rel.columns) {
      if (col.collation && !col.collation.deterministic) {
        caseInsensitive.set(col.name, col.collation.name);
        continue;
      }
      if (col.enumLabels || col.isEnum) continue;
      const name = col.baseTypeName ?? col.typeName;
      // A domain over citext is citext.
      if (name !== "citext" && MODELLED_TYPES.has(name)) continue;
      unmodelled.set(col.name, col.typeName);
    }
  }
  if (unmodelled.size === 0 && caseInsensitive.size === 0) return;

  const refuse = (column: string): never => {
    const collation = caseInsensitive.get(column);
    if (collation !== undefined) {
      throw new LiveSqlValidationError(
        `This use of column "${column}" is not supported in live queries: it has the nondeterministic collation "${collation}", and electric-ts can't compare, group or deduplicate text the way Postgres does under it. Select the column or test it with IS [NOT] NULL.`
      );
    }
    const type = unmodelled.get(column)!;
    throw new LiveSqlValidationError(
      `This use of column "${column}" of type ${type} is not supported in live queries: electric-ts can't compare, group or compute ${type} values the way Postgres does. Select the column, test it with IS [NOT] NULL, or cast it to text.`
    );
  };

  const walk = (node: unknown, allowed: boolean): void => {
    if (!node || typeof node !== "object") return;
    if (Array.isArray(node)) {
      for (const item of node) walk(item, false);
      return;
    }
    const rec = node as Record<string, unknown>;
    if ("ColumnRef" in rec && rec.ColumnRef) {
      const name = columnRefName(rec.ColumnRef as { fields?: unknown[] });
      if (name !== undefined && (unmodelled.has(name) || caseInsensitive.has(name)) && !allowed) refuse(name);
      return;
    }
    if ("NullTest" in rec && rec.NullTest) {
      walk((rec.NullTest as { arg?: unknown }).arg, true);
      return;
    }
    if ("TypeCast" in rec && rec.TypeCast) {
      const cast = rec.TypeCast as { arg?: unknown; typeName?: { names?: unknown; arrayBounds?: unknown[] } };
      const target = lastName(cast.typeName?.names);
      const arg = cast.arg as Record<string, unknown> | undefined;
      const argName =
        arg && "ColumnRef" in arg ? columnRefName(arg.ColumnRef as { fields?: unknown[] }) : undefined;
      // inet's cast to text adds the netmask; every other type prints as it does in a row.
      // A cast to text keeps a text column's collation, so it doesn't help a case-insensitive one.
      const toText =
        target !== undefined &&
        TEXT_CASTS.has(target) &&
        !(cast.typeName?.arrayBounds?.length ?? 0) &&
        !(argName !== undefined && (unmodelled.get(argName) === "inet" || caseInsensitive.has(argName)));
      walk(cast.arg, toText);
      return;
    }
    for (const value of Object.values(rec)) walk(value, false);
  };

  const top = stmt as {
    targetList?: unknown[];
    distinctClause?: unknown[];
    op?: string;
  };
  const deduplicates = (top.distinctClause?.length ?? 0) > 0 || (top.op !== undefined && top.op !== "SETOP_NONE");
  for (const [key, value] of Object.entries(stmt)) {
    if (key === "targetList" && Array.isArray(value) && !deduplicates) {
      // A plain output column of the query: its value is passed on as Postgres printed it.
      for (const target of value) {
        const res = (target as { ResTarget?: { val?: unknown } }).ResTarget;
        if (res) walk(res.val, true);
        else walk(target, false);
      }
      continue;
    }
    walk(value, false);
  }
}
