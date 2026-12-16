/**
 * Checks on the subqueries of a `/v1/shape` WHERE clause (issue 162).
 *
 * Since the single-engine rewrite the conditions inside `IN (SELECT ... WHERE ...)` are
 * evaluated by the server (the DBSP circuit), not by Postgres. Those comparisons follow code
 * point order and exact case. Where Postgres would compare differently (a non-"C" collation
 * for ordering, a nondeterministic collation, citext), the shape would serve other rows than
 * Postgres selects, so it is refused with a 400 instead, the same rule the outer filter
 * already follows (`findCollationProblems`).
 *
 * The conditions outside the subqueries are evaluated by the circuit as well, so a shape with a
 * subquery also has its citext comparisons there refused.
 *
 * What is checked, for every subquery, nested ones included:
 * - its WHERE clause, against the subquery's own table: the collation rules of the outer
 *   filter, and every comparison Postgres resolves to a citext operator (case-insensitive);
 * - the membership test itself (`key IN (SELECT col ...)`): the key and the selected column
 *   are compared for equality, which differs from byte equality when either side has a
 *   nondeterministic collation, or when both sides are citext (`citext = text` resolves to
 *   `text = text` in Postgres and is case-sensitive, so it is evaluated correctly).
 */

import type { RelationColumn, RelationInfo } from "../types.ts";
import type { SubquerySpec, WhereAst } from "../where/parser.ts";
import { findCollationProblems, nodeInfo, type ColumnMap } from "../where/typing.ts";

export type RelationLookup = (
  schema: string,
  table: string
) => Promise<RelationInfo | null | undefined>;

const CITEXT_HINT =
  "citext compares without regard to case, which the server can't do in a shape with a subquery; cast the column to text (col::text) and compare with lower(...), or compare a column of type text.";

function isCitext(meta: RelationColumn | undefined): boolean {
  return meta !== undefined && meta.typeName.toLowerCase() === "citext";
}

/** Functions citext overloads with case-insensitive versions. */
const CITEXT_FUNCTIONS = new Set([
  "regexp_match",
  "regexp_matches",
  "regexp_replace",
  "regexp_split_to_array",
  "regexp_split_to_table",
  "strpos",
  "replace",
  "split_part",
  "translate",
]);

/** The expression's value is citext (or citext[]) to Postgres's operator resolution. */
function isCitextValued(node: WhereAst, colMap: ColumnMap): boolean {
  switch (node.kind) {
    case "column":
      return isCitext(colMap.get(node.name));
    case "cast":
      return node.targetType.toLowerCase() === "citext";
    case "call": {
      const fn = node.fnName.toLowerCase();
      return (
        (fn === "coalesce" || fn === "nullif" || fn === "greatest" || fn === "least") &&
        resolvesToCitext(node.args, colMap)
      );
    }
    case "array":
      return resolvesToCitext(node.elements, colMap);
    default:
      return false;
  }
}

/**
 * The common type Postgres picks for `values` (coalesce, nullif, greatest, least, ARRAY[...])
 * is citext. Text is the preferred string type: one typed value of another type next to a
 * citext one makes the common type that other type (`coalesce(ci, code)` is text,
 * `coalesce(ci, v::varchar)` varchar), or is an error. Untyped constants take the type of
 * the others.
 */
function resolvesToCitext(values: WhereAst[], colMap: ColumnMap): boolean {
  let citext = false;
  for (const v of values) {
    if (isCitextValued(v, colMap)) citext = true;
    else if (!isUntyped(v)) return false;
  }
  return citext;
}

const TEXT_TYPES = new Set(["text", "varchar", "character varying"]);

/** String types: a cast to one keeps the operand's collation. */
const COLLATABLE_TYPES = new Set([
  ...TEXT_TYPES,
  "bpchar",
  "char",
  "character",
  "name",
  "citext",
]);

/**
 * The expression is of type text or varchar, which citext converts to implicitly: next to
 * one, a citext value is compared as text (the preferred string type).
 */
function isTextTyped(node: WhereAst, colMap: ColumnMap): boolean {
  switch (node.kind) {
    case "column": {
      const meta = colMap.get(node.name);
      return meta !== undefined && TEXT_TYPES.has(meta.typeName.toLowerCase());
    }
    case "cast":
      return !node.isArray && TEXT_TYPES.has(node.targetType.toLowerCase());
    case "literal":
    case "param":
      return false;
    default:
      return !isCitextValued(node, colMap) && nodeInfo(node, colMap).type === "text";
  }
}

/** An untyped constant or a parameter: Postgres reads it as the other operand's type. */
function isUntyped(node: WhereAst): boolean {
  return (
    node.kind === "param" ||
    (node.kind === "literal" &&
      (node.value === null || (typeof node.value === "string" && node.numericText === undefined)))
  );
}

/**
 * The comparisons in a WHERE clause that Postgres resolves to citext operators, which compare
 * without regard to case. A citext value next to an untyped constant, a parameter or another
 * citext value is compared as citext; next to a text value (`ci = code`, `ci::text = 'X'`) the
 * comparison resolves to text and is case-sensitive, which the circuit evaluates correctly.
 */
function citextComparisons(ast: WhereAst, colMap: ColumnMap): string[] {
  const found = new Set<string>();
  const cv = (n: WhereAst) => isCitextValued(n, colMap);
  // Row operands (`(ci, id) <> ('alice', 1)`) are compared field by field.
  const pair = (a: WhereAst, b: WhereAst): boolean =>
    a.kind === "row_tuple" && b.kind === "row_tuple"
      ? a.elements.some((el, i) => b.elements[i] !== undefined && pair(el, b.elements[i]!))
      : (cv(a) && (cv(b) || isUntyped(b))) || (cv(b) && isUntyped(a));
  const describe = (...nodes: WhereAst[]) => {
    const names = new Set<string>();
    const collect = (n: WhereAst): void => {
      if (n.kind === "column" && isCitext(colMap.get(n.name))) names.add(n.name);
      if (n.kind !== "cast" || n.targetType.toLowerCase() === "citext") {
        for (const child of childrenOf(n)) collect(child);
      }
    };
    nodes.forEach(collect);
    found.add(names.size > 0 ? [...names].map((c) => `"${c}"`).join(", ") : "a citext value");
  };
  const visit = (node: WhereAst): void => {
    switch (node.kind) {
      case "binary":
        if (
          node.op !== "AND" &&
          node.op !== "OR" &&
          node.op !== "||" &&
          node.op !== "+" &&
          node.op !== "-" &&
          node.op !== "*" &&
          node.op !== "/" &&
          node.op !== "%" &&
          pair(node.left, node.right)
        ) {
          describe(node.left, node.right);
        }
        break;
      case "is_distinct":
        if (pair(node.left, node.right)) describe(node.left, node.right);
        break;
      case "in": {
        // Postgres (transformAExprIn) compares the items that read no column together, under
        // the common type of x and those items, when there are two or more of them and they
        // have one (`ci IN ('X', 'y'::text)` is text). Every other item is compared on its
        // own (`ci IN ('alice', code)` is `ci = 'alice'`, citext, OR `ci = code`, text).
        const constants = node.list.filter((item) => !readsColumn(item));
        let grouped = false;
        let refuse = false;
        const rows =
          node.expr.kind === "row_tuple" || node.list.some((item) => item.kind === "row_tuple");
        if (constants.length > 1 && !rows) {
          const all = [node.expr, ...constants];
          const typedOther = all.filter((n) => !cv(n) && !isUntyped(n));
          if (typedOther.every((n) => isTextTyped(n, colMap))) {
            grouped = true;
            refuse = resolvesToCitext(all, colMap);
          }
        }
        const single = grouped ? node.list.filter(readsColumn) : node.list;
        if (refuse || single.some((item) => pair(node.expr, item))) {
          describe(node.expr, ...node.list);
        }
        break;
      }
      case "between":
        if (pair(node.expr, node.low) || pair(node.expr, node.high)) {
          describe(node.expr, node.low, node.high);
        }
        break;
      case "like":
        // citext defines LIKE / ILIKE for (citext, text) as well, both case-insensitive.
        if (cv(node.expr)) describe(node.expr);
        break;
      case "quantified":
        if (pair(node.left, node.right)) describe(node.left, node.right);
        break;
      case "call":
        // nullif compares its arguments for equality, greatest and least order them, under
        // their common type: citext when every typed argument is citext.
        if (
          ["nullif", "greatest", "least"].includes(node.fnName.toLowerCase()) &&
          resolvesToCitext(node.args, colMap)
        ) {
          describe(...node.args);
        } else if (
          CITEXT_FUNCTIONS.has(node.fnName.toLowerCase()) &&
          node.args[0] !== undefined &&
          cv(node.args[0])
        ) {
          describe(node.args[0]);
        }
        break;
      default:
        break;
    }
    for (const child of childrenOf(node)) visit(child);
  };
  visit(ast);
  return [...found];
}

/**
 * `relation` with its collatable domain columns read as text. A domain over text keeps the
 * collation rules of text, but the collation checks only know built-in type names (issue
 * 143), so a domain column would otherwise slip through them.
 */
function asTextDomains(relation: RelationInfo): RelationInfo {
  if (!relation.columns.some(isCollatableDomain)) return relation;
  return {
    ...relation,
    columns: relation.columns.map((c) =>
      isCollatableDomain(c) ? { ...c, typeName: "text", isBuiltinType: true } : c
    ),
  };
}

function isCollatableDomain(c: RelationColumn): boolean {
  return (
    c.collation !== undefined &&
    c.isBuiltinType === false &&
    !c.isEnum &&
    !isCitext(c)
  );
}

/** `node` reads a column (a Var, to Postgres). */
function readsColumn(node: WhereAst): boolean {
  return node.kind === "column" || childrenOf(node).some(readsColumn);
}

/** Every direct sub-expression of `node` (subquery bodies excluded). */
function childrenOf(node: WhereAst): WhereAst[] {
  const out: WhereAst[] = [];
  for (const [key, value] of Object.entries(node)) {
    if (key === "subquery") continue;
    if (Array.isArray(value)) {
      for (const v of value) if (isAst(v)) out.push(v);
    } else if (isAst(value)) {
      out.push(value);
    }
  }
  return out;
}

function isAst(v: unknown): v is WhereAst {
  return typeof v === "object" && v !== null && typeof (v as { kind?: unknown }).kind === "string";
}

/** Every `IN (SELECT ...)` node directly in `ast` (not inside another subquery's body). */
function membershipNodes(
  ast: WhereAst
): Array<Extract<WhereAst, { kind: "in_subquery" }>> {
  const out: Array<Extract<WhereAst, { kind: "in_subquery" }>> = [];
  const visit = (node: WhereAst): void => {
    if (node.kind === "in_subquery") out.push(node);
    for (const child of childrenOf(node)) visit(child);
  };
  visit(ast);
  return out;
}

/**
 * Lists why the subqueries in `ast` (evaluated against `relation`, the table the clause is
 * on) can't be evaluated the way Postgres does. Empty when they can.
 */
export async function findShapeSubqueryProblems(
  ast: WhereAst,
  relation: RelationInfo,
  defaultSchema: string,
  lookup: RelationLookup,
  depth = 0
): Promise<string[]> {
  const problems: string[] = [];
  const report = (msg: string) => {
    if (!problems.includes(msg)) problems.push(msg);
  };
  const outerColMap: ColumnMap = new Map(relation.columns.map((c) => [c.name, c]));

  // The conditions next to the subqueries are evaluated by the circuit too, for every change
  // and, when the shape's own table is read in a subquery, for the first snapshot as well.
  // Their collation rules are checked with the rest of the shape filter; citext is not.
  if (depth === 0) {
    for (const what of citextComparisons(ast, outerColMap)) {
      report(`${what} is compared as citext: ${CITEXT_HINT}`);
    }
  }

  for (const node of membershipNodes(ast)) {
    const sub: SubquerySpec = node.subquery;
    const schema = sub.schema ?? defaultSchema;
    const subRel = await lookup(schema, sub.table);
    if (!subRel) continue; // The circuit reports the missing table itself.
    const label = `the subquery on "${schema}"."${sub.table}"`;
    const subColMap: ColumnMap = new Map(subRel.columns.map((c) => [c.name, c]));

    // 1. The membership test: key = selected column.
    const keys = node.expr.kind === "row_tuple" ? node.expr.elements : [node.expr];
    keys.forEach((key, i) => {
      const colName = sub.columns[i];
      if (colName === undefined) return;
      const selected = subColMap.get(colName);
      const selectedCast = sub.columnCasts?.[i];
      const keyInfo = nodeInfo(key, outerColMap);
      const keyMeta = key.kind === "column" ? outerColMap.get(key.name) : undefined;
      // `key = selected` resolves to citext when the selected value is citext and the key is
      // citext too or untyped (`'x' IN (SELECT ci ...)`); next to text it is text.
      const selectedNode: WhereAst =
        selectedCast === undefined
          ? { kind: "column", name: colName }
          : {
              kind: "cast",
              expr: { kind: "column", name: colName },
              targetType: selectedCast.replace(/\[\]$/, ""),
              isArray: selectedCast.endsWith("[]"),
            };
      if (
        isCitextValued(selectedNode, subColMap) &&
        (isCitextValued(key, outerColMap) || isUntyped(key))
      ) {
        report(`IN (SELECT ${colName} ...) compares two citext values: ${CITEXT_HINT}`);
      }
      const collations = [
        keyMeta?.collation ??
          (keyInfo.type === "text" ? keyInfo.collation ?? relation.defaultCollation : undefined),
        // A cast to another string type keeps the column's collation (`nd::text`).
        selectedCast === undefined ||
        COLLATABLE_TYPES.has(selectedCast.replace(/\[\]$/, "").toLowerCase())
          ? selected?.collation
          : undefined,
      ];
      for (const coll of collations) {
        if (coll && !coll.deterministic) {
          report(
            `IN (SELECT ${colName} ...) compares text under the nondeterministic collation "${coll.name}", which the server can't evaluate the way Postgres does.`
          );
        }
      }
    });

    // 2. The subquery's own WHERE clause, against its own table.
    if (sub.whereAst) {
      for (const msg of findCollationProblems(sub.whereAst, asTextDomains(subRel))) {
        report(`In ${label}: ${msg}`);
      }
      for (const what of citextComparisons(sub.whereAst, subColMap)) {
        report(`In ${label}: ${what} is compared as citext: ${CITEXT_HINT}`);
      }
      if (depth < 16) {
        for (const msg of await findShapeSubqueryProblems(
          sub.whereAst,
          subRel,
          defaultSchema,
          lookup,
          depth + 1
        )) {
          report(msg);
        }
      }
    }
  }
  return problems;
}
