/**
 * Refuses a query that casts to a type the database does not have (#360).
 *
 * The evaluator passes a value through a cast to a type it has no model for, and Postgres is
 * sent only the conditions that can be pushed down, or none. So `t = 'x'::nosuch` and
 * `SELECT t::nosuch` were answered with 200 by `/v1/query`, and so was a shape with a subquery,
 * where Postgres says `type "nosuch" does not exist`.
 *
 * Only Postgres knows its types (enums, domains and extensions add some, and the search path
 * decides which one a bare name means), so every name that is not one of the common built-in
 * types is looked up there before anything is published or loaded.
 */

import type { SelectStmt, TypeName } from "libpg-query";
import type { SnapshotProvider } from "../types.ts";
import { extractStringList, LiveSqlValidationError } from "./pg-ast.ts";

/**
 * Types every database has, by their `pg_catalog` name, so that ordinary queries cost no
 * lookup. A bare name finds these whatever the search path is, because Postgres searches
 * `pg_catalog` first unless the path says otherwise. The parser has already turned `integer`,
 * `double precision` and the like into these names.
 */
const BUILT_IN_TYPES: ReadonlySet<string> = new Set([
  "bool", "int2", "int4", "int8", "oid", "float4", "float8", "numeric",
  "text", "varchar", "bpchar", "char", "name", "uuid", "bytea", "json", "jsonb",
  "date", "time", "timetz", "timestamp", "timestamptz", "interval",
]);

function quoteIdent(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

/** SQL names of the types `stmt` mentions, subqueries included, without the common built-in ones. */
export function uncommonTypeNames(stmt: SelectStmt): string[] {
  const found = new Set<string>();
  const visit = (current: unknown): void => {
    if (Array.isArray(current)) {
      for (const item of current) visit(item);
      return;
    }
    if (current === null || typeof current !== "object") return;
    for (const [key, value] of Object.entries(current)) {
      if (key === "typeName" && value !== null && typeof value === "object") {
        const names = extractStringList((value as TypeName).names);
        const bare = names.length === 1 || (names.length === 2 && names[0] === "pg_catalog");
        if (names.length > 0 && !(bare && BUILT_IN_TYPES.has(names[names.length - 1]!))) {
          found.add(names.map(quoteIdent).join("."));
        }
      }
      visit(value);
    }
  };
  visit(stmt);
  return [...found];
}

/**
 * Throws `LiveSqlValidationError` (400) with Postgres' own message when `stmt` names a type
 * that does not exist. A provider that can't ask Postgres checks nothing.
 */
export async function checkTypesExist(
  stmt: SelectStmt,
  provider: Pick<SnapshotProvider, "canonicalizeValues">
): Promise<void> {
  if (!provider.canonicalizeValues) return;
  // One at a time, up to the first that fails: a statement that names thousands of made-up
  // types costs one lookup.
  for (const value of uncommonTypeNames(stmt)) {
    const [result] = await provider.canonicalizeValues([{ value, type: "regtype", isArray: false }]);
    if (result && !result.ok) throw new LiveSqlValidationError(result.error);
  }
}
