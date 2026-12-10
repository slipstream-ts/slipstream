/**
 * Filters on columns of types the evaluator has no full model for (issue 141).
 *
 * The evaluator holds such a value as the text Postgres prints for it. Comparing that text is
 * right only for some comparisons, so this module decides, before a shape is created, which
 * uses of these columns can be evaluated the way Postgres does:
 *
 * - citext: comparisons, IN, BETWEEN, IS DISTINCT FROM and LIKE with constants or other citext
 *   values ignore case, as the citext extension does (both sides lower-cased with the
 *   database's case rules). The clause is rewritten so that the evaluator compares the
 *   lower-cased texts (`CITEXT_FOLD`). citext[] works the same way for =, <>, @>, <@, && and
 *   ANY. Next to a typed text value Postgres compares citext as text, and so does the
 *   evaluator.
 * - Types where two values are equal exactly when Postgres prints them alike (inet, macaddr,
 *   ranges, pg_lsn, money, ...; `PRINTED_EQUALITY_TYPES`): `=`, `<>`, IN and IS DISTINCT FROM
 *   with constants, which Postgres puts in printed form when the shape is created.
 * - Every type: IS [NOT] NULL (not on a row-typed column, where it tests each field), and a
 *   cast to text (except inet, whose cast to text adds the netmask).
 *
 * Every other use answers 400 instead of selecting other rows than Postgres would.
 */

import type { PgCollationInfo, RelationInfo } from "../types.ts";
import { pgLower } from "./case-mapping.ts";
import type { WhereAst } from "./parser.ts";
import {
  CITEXT_FOLD,
  PRINTED_EQUALITY_TYPES,
  arrayElementInfo,
  castTypeBaseName,
  evalTypeName,
  isArrayNode,
  nodeInfo,
  referencesColumn,
  sqlTypeOfPgType,
  type ColumnMap,
} from "./typing.ts";

type TypeKind =
  | { kind: "citext"; array: boolean; label: string }
  | { kind: "opaque"; name: string; array: boolean; composite: boolean; label: string };

/** Casts that print a value with its type's output function, as a row of the shape holds it. */
const TEXT_CAST_TARGETS = new Set(["text", "varchar", "character varying"]);

/** Functions of text that Postgres applies to citext through its cast to text. */
const TEXT_FUNCTIONS = new Set([
  "LOWER",
  "UPPER",
  "LENGTH",
  "CHAR_LENGTH",
  "CHARACTER_LENGTH",
  "TRIM",
  "BTRIM",
  "CONCAT",
]);

const CITEXT_USES =
  "citext supports =, <>, <, >, IN, BETWEEN, IS DISTINCT FROM, LIKE and ILIKE with constants or other citext values, and casts to text";

/** Whether `node` is a citext value or one of a type the evaluator doesn't model. */
function typeKindOf(node: WhereAst, colMap: ColumnMap): TypeKind | undefined {
  if (node.kind === "column") {
    const meta = colMap.get(node.name);
    if (!meta || meta.enumLabels) return undefined;
    const name = evalTypeName(meta);
    const array = (meta.dimensions ?? 0) > 0;
    const label = `column "${node.name}" of type ${meta.typeName}${array && !meta.typeName.endsWith("[]") ? "[]" : ""}`;
    if (name === "citext") return { kind: "citext", array, label };
    if (sqlTypeOfPgType(name) !== "other") return undefined;
    // An enum from metadata without its labels is handled by the type checks.
    if (meta.isEnum) return undefined;
    return { kind: "opaque", name, array, composite: meta.isComposite === true, label };
  }
  if (node.kind === "cast") {
    const name = castTypeBaseName(node.targetType);
    const label = `a value cast to ${node.targetType}${node.isArray ? "[]" : ""}`;
    if (name === "citext") return { kind: "citext", array: node.isArray, label };
    const info = node.isArray ? arrayElementInfo(node, colMap) : nodeInfo(node, colMap);
    if (info.type !== "other") return undefined;
    return { kind: "opaque", name, array: node.isArray, composite: false, label };
  }
  return undefined;
}

/** A constant Postgres types from its context: a quoted literal, `$n` or NULL. */
function isUntypedConstant(node: WhereAst): boolean {
  if (node.kind === "param") return true;
  return node.kind === "literal" && (node.value === null || typeof node.value === "string");
}

function isNullLiteral(node: WhereAst): boolean {
  return node.kind === "literal" && node.value === null;
}

/** A typed text value that isn't citext (a text column, `x::text`, lower(...), ...). */
function isTypedText(node: WhereAst, colMap: ColumnMap): boolean {
  if (isArrayNode(node, colMap)) return false;
  return nodeInfo(node, colMap).type === "text" && typeKindOf(node, colMap) === undefined;
}

/** A typed text array that isn't citext[] (`ARRAY['a']`, a text[] column, `::text[]`). */
function isTypedTextArray(node: WhereAst, colMap: ColumnMap): boolean {
  if (!isArrayNode(node, colMap) || typeKindOf(node, colMap) !== undefined) return false;
  return arrayElementInfo(node, colMap).type === "text";
}

type Semantics = "citext" | "text" | "invalid";

export interface ColumnTypeSettlement {
  /** Reasons for a 400. */
  problems: string[];
  /** The clause with citext comparisons rewritten for the evaluator (only without problems). */
  ast: WhereAst;
}

/**
 * Checks the uses of citext columns and of columns of unmodelled types in `ast`, and rewrites
 * citext comparisons so the evaluator compares the lower-cased values.
 */
export function settleColumnTypes(ast: WhereAst, relation: RelationInfo): ColumnTypeSettlement {
  const colMap: ColumnMap = new Map(relation.columns.map((c) => [c.name, c]));
  const problems: string[] = [];
  const report = (msg: string) => {
    if (!problems.includes(msg)) problems.push(msg);
  };
  const kindOf = (node: WhereAst) => typeKindOf(node, colMap);
  const foldCollation: PgCollationInfo | undefined = relation.defaultCollation;
  let rewrote = false;

  const refuse = (kind: TypeKind) => {
    if (kind.kind === "citext") {
      report(`This use of ${kind.label} is not supported in where clauses: ${CITEXT_USES}.`);
    } else if (kind.array) {
      report(
        `Filtering on ${kind.label} is not supported in where clauses, except with IS [NOT] NULL: electric-ts can't compare these values the way Postgres does.`
      );
    } else {
      const equality = PRINTED_EQUALITY_TYPES.has(kind.name)
        ? " and =, <>, IN or IS DISTINCT FROM with a constant"
        : "";
      report(
        `Filtering on ${kind.label} is not supported in where clauses, except with IS [NOT] NULL${equality}: electric-ts can't compare ${kind.name} values the way Postgres does.`
      );
    }
  };

  /** Lower-cases the value of `node` as citext comparisons do. */
  const fold = (node: WhereAst): WhereAst => {
    rewrote = true;
    if (node.kind === "literal" && typeof node.value === "string") {
      return { kind: "literal", value: pgLower(node.value, foldCollation) };
    }
    if (isNullLiteral(node)) return node;
    return { kind: "call", fnName: CITEXT_FOLD, args: [node], caseFold: foldCollation };
  };

  /** citext comparisons need the database's case rules, and a deterministic collation. */
  const citextReady = (operands: WhereAst[]): boolean => {
    if (!foldCollation?.caseRules) {
      report(
        "Comparing citext values is not supported in where clauses here: the database's case rules are not known."
      );
      return false;
    }
    for (const o of operands) {
      if (o.kind !== "column") continue;
      const c = colMap.get(o.name)?.collation;
      if (c && !c.deterministic) {
        report(
          `Comparing citext column "${o.name}" is not supported in where clauses: its collation ${c.name} is nondeterministic.`
        );
        return false;
      }
    }
    return true;
  };

  /** How Postgres compares two scalar operands of which at least one is citext. */
  const pairSemantics = (a: WhereAst, b: WhereAst): Semantics | undefined => {
    const ka = kindOf(a);
    const kb = kindOf(b);
    const ciA = ka?.kind === "citext" && !ka.array;
    const ciB = kb?.kind === "citext" && !kb.array;
    if (!ciA && !ciB) return undefined;
    const [other, otherKind] = ciA ? [b, kb] : [a, ka];
    if (otherKind?.kind === "citext") return otherKind.array ? "invalid" : "citext";
    if (otherKind !== undefined) return "invalid";
    if (isUntypedConstant(other)) return "citext";
    // citext = text resolves to text = text (citext has an implicit cast to text, not back).
    if (isTypedText(other, colMap)) return "text";
    return "invalid";
  };

  /** Two array operands (=, <>, @>, <@, &&) of which one is citext[]. */
  const arraySemantics = (a: WhereAst, b: WhereAst): Semantics | undefined => {
    const ka = kindOf(a);
    const kb = kindOf(b);
    const ciA = ka?.kind === "citext" && ka.array;
    const ciB = kb?.kind === "citext" && kb.array;
    if (!ciA && !ciB) return undefined;
    const [other, otherKind] = ciA ? [b, kb] : [a, ka];
    if (otherKind?.kind === "citext") return otherKind.array ? "citext" : "invalid";
    if (otherKind !== undefined) return "invalid";
    return isUntypedConstant(other) ? "citext" : "invalid";
  };

  /** `left op ANY/ALL (right)` with a citext operand. */
  const quantifiedSemantics = (left: WhereAst, right: WhereAst): Semantics | undefined => {
    const kl = kindOf(left);
    const kr = kindOf(right);
    const ciLeft = kl?.kind === "citext" && !kl.array;
    const ciRight = kr?.kind === "citext" && kr.array;
    if (!ciLeft && !ciRight) return undefined;
    if (ciLeft) {
      if (ciRight || (kr === undefined && isUntypedConstant(right))) return "citext";
      if (kr === undefined && isTypedTextArray(right, colMap)) return "text";
      return "invalid";
    }
    if (kl === undefined && isUntypedConstant(left)) return "citext";
    if (kl === undefined && isTypedText(left, colMap)) return "text";
    return "invalid";
  };

  /**
   * `=`/`<>`/IN/IS DISTINCT FROM among `operands` of which one is of an unmodelled type: fine
   * when that type compares by printed text and every other operand is a constant or a value
   * of the same type. Constants are put in printed form by `resolveWhereConstants`.
   */
  const printedEquality = (operands: WhereAst[]): boolean => {
    let name: string | undefined;
    for (const o of operands) {
      const k = kindOf(o);
      if (k?.kind !== "opaque") continue;
      if (k.array || k.composite || !PRINTED_EQUALITY_TYPES.has(k.name)) return false;
      if (name !== undefined && name !== k.name) return false;
      name = k.name;
      // `textcol::inet` would be the column's text, not the printed form of the address.
      if (o.kind === "cast" && referencesColumn(o.expr)) return false;
    }
    if (name === undefined) return false;
    return operands.every(
      (o) => kindOf(o)?.kind === "opaque" || isUntypedConstant(o) || isPrintedConstant(o)
    );
  };

  /** The first citext or unmodelled operand among `nodes`. */
  const firstKind = (nodes: WhereAst[]): TypeKind | undefined => {
    for (const n of nodes) {
      const k = kindOf(n);
      if (k) return k;
    }
    return undefined;
  };

  /** A child whose use the parent doesn't vouch for. */
  const plain = (node: WhereAst): WhereAst => {
    const k = kindOf(node);
    if (k) refuse(k);
    return go(node);
  };

  const go = (node: WhereAst): WhereAst => {
    switch (node.kind) {
      case "literal":
      case "param":
      case "const":
      case "column":
        return node;

      case "row_tuple":
      case "array": {
        const elements = node.elements.map(plain);
        return { ...node, elements };
      }

      case "unary":
        return { ...node, expr: plain(node.expr) };

      case "is": {
        const k = kindOf(node.expr);
        if (k && node.target === "NULL") {
          if (k.kind === "opaque" && k.composite) {
            report(
              `IS NULL on ${k.label} is not supported in where clauses (on a row value it tests every field). Use IS [NOT] DISTINCT FROM NULL instead.`
            );
          }
          return { ...node, expr: go(node.expr) };
        }
        return { ...node, expr: plain(node.expr) };
      }

      case "cast": {
        const k = kindOf(node.expr);
        if (!k) return { ...node, expr: go(node.expr) };
        const target = castTypeBaseName(node.targetType);
        const toText = TEXT_CAST_TARGETS.has(target);
        const ok =
          k.kind === "citext"
            ? toText || target === "citext"
            : (toText && !(k.name === "inet" && !k.array)) || target === k.name;
        if (!ok) refuse(k);
        return { ...node, expr: go(node.expr) };
      }

      case "binary": {
        const { op, left, right } = node;
        if (op === "AND" || op === "OR") return { ...node, left: plain(left), right: plain(right) };
        const kl = kindOf(left);
        const kr = kindOf(right);
        if (!kl && !kr) return { ...node, left: go(left), right: go(right) };
        const comparison = op === "=" || op === "!=" || op === "<" || op === "<=" || op === ">" || op === ">=";
        const containment = op === "@>" || op === "<@" || op === "&&";
        const citextArray = (kl?.kind === "citext" && kl.array) || (kr?.kind === "citext" && kr.array);
        if ((kl?.kind === "citext" || kr?.kind === "citext") && (comparison || containment)) {
          const sem =
            citextArray && (op === "=" || op === "!=" || containment)
              ? arraySemantics(left, right)
              : comparison && !citextArray
                ? pairSemantics(left, right)
                : "invalid";
          if (sem === "citext" && citextReady([left, right])) {
            return { ...node, left: fold(go(left)), right: fold(go(right)) };
          }
          if (sem === "text") return { ...node, left: go(left), right: go(right) };
          refuse((kl?.kind === "citext" ? kl : kr)!);
          return { ...node, left: go(left), right: go(right) };
        }
        if (op === "||") {
          // citext || x is text concatenation.
          const side = (n: WhereAst, k: TypeKind | undefined) =>
            k?.kind === "citext" && !k.array ? go(n) : plain(n);
          return { ...node, left: side(left, kl), right: side(right, kr) };
        }
        if ((op === "=" || op === "!=") && printedEquality([left, right])) {
          return { ...node, left: go(left), right: go(right) };
        }
        return { ...node, left: plain(left), right: plain(right) };
      }

      case "is_distinct": {
        const { left, right } = node;
        const kl = kindOf(left);
        const kr = kindOf(right);
        if (!kl && !kr) return { ...node, left: go(left), right: go(right) };
        // Whether a value is NULL, whatever its type.
        if (isNullLiteral(left) || isNullLiteral(right)) return { ...node, left: go(left), right: go(right) };
        if (kl?.kind === "citext" || kr?.kind === "citext") {
          const citextArray = (kl?.kind === "citext" && kl.array) || (kr?.kind === "citext" && kr.array);
          const sem = citextArray ? arraySemantics(left, right) : pairSemantics(left, right);
          if (sem === "citext" && citextReady([left, right])) {
            return { ...node, left: fold(go(left)), right: fold(go(right)) };
          }
          if (sem === "text") return { ...node, left: go(left), right: go(right) };
          refuse((kl?.kind === "citext" ? kl : kr)!);
          return { ...node, left: go(left), right: go(right) };
        }
        if (printedEquality([left, right])) return { ...node, left: go(left), right: go(right) };
        return { ...node, left: plain(left), right: plain(right) };
      }

      case "in": {
        const all = [node.expr, ...node.list];
        const k = firstKind(all);
        if (!k) return { ...node, expr: go(node.expr), list: node.list.map(go) };
        if (all.some((n) => kindOf(n)?.kind === "citext")) {
          const sems = node.list.map((item) => pairSemantics(node.expr, item) ?? "invalid");
          const sem = sems.every((x) => x === sems[0]) ? sems[0] : "invalid";
          if (sem === "citext" && citextReady(all)) {
            return { ...node, expr: fold(go(node.expr)), list: node.list.map((i) => fold(go(i))) };
          }
          if (sem === "text") return { ...node, expr: go(node.expr), list: node.list.map(go) };
          refuse(all.map(kindOf).find((x) => x?.kind === "citext")!);
          return { ...node, expr: go(node.expr), list: node.list.map(go) };
        }
        if (printedEquality(all)) return { ...node, expr: go(node.expr), list: node.list.map(go) };
        return { ...node, expr: plain(node.expr), list: node.list.map(plain) };
      }

      case "in_subquery": {
        // Subquery values are matched by their printed text.
        const keys = node.expr.kind === "row_tuple" ? node.expr.elements : [node.expr];
        for (const key of keys) {
          const k = kindOf(key);
          if (!k) continue;
          if (k.kind === "citext") {
            report(`IN (SELECT ...) on ${k.label} is not supported in where clauses.`);
          } else if (k.array || k.composite || !PRINTED_EQUALITY_TYPES.has(k.name)) {
            refuse(k);
          }
        }
        const expr =
          node.expr.kind === "row_tuple" ? { ...node.expr, elements: node.expr.elements.map(go) } : go(node.expr);
        return { ...node, expr };
      }

      case "between": {
        const all = [node.expr, node.low, node.high];
        const k = firstKind(all);
        if (!k) return { ...node, expr: go(node.expr), low: go(node.low), high: go(node.high) };
        if (all.some((n) => kindOf(n)?.kind === "citext")) {
          const lo = pairSemantics(node.expr, node.low) ?? "invalid";
          const hi = pairSemantics(node.expr, node.high) ?? "invalid";
          const sem = lo === hi ? lo : "invalid";
          if (sem === "citext" && citextReady(all)) {
            return { ...node, expr: fold(go(node.expr)), low: fold(go(node.low)), high: fold(go(node.high)) };
          }
          if (sem === "text") return { ...node, expr: go(node.expr), low: go(node.low), high: go(node.high) };
          refuse(all.map(kindOf).find((x) => x?.kind === "citext")!);
          return { ...node, expr: go(node.expr), low: go(node.low), high: go(node.high) };
        }
        return { ...node, expr: plain(node.expr), low: plain(node.low), high: plain(node.high) };
      }

      case "quantified": {
        const kl = kindOf(node.left);
        const kr = kindOf(node.right);
        if (!kl && !kr) return { ...node, left: go(node.left), right: go(node.right) };
        const sem = quantifiedSemantics(node.left, node.right);
        if (sem === "citext" && citextReady([node.left, node.right])) {
          return { ...node, left: fold(go(node.left)), right: fold(go(node.right)) };
        }
        if (sem === "text") return { ...node, left: go(node.left), right: go(node.right) };
        return { ...node, left: plain(node.left), right: plain(node.right) };
      }

      case "like": {
        const ke = kindOf(node.expr);
        const kp = kindOf(node.pattern);
        if (ke?.kind === "citext" && !ke.array) {
          // citext's LIKE ignores case (texticlike), whatever the pattern's type.
          const pattern = kp?.kind === "citext" && !kp.array ? go(node.pattern) : plain(node.pattern);
          rewrote = true;
          return { ...node, expr: go(node.expr), pattern, caseInsensitive: true };
        }
        if (kp?.kind === "citext" && !kp.array && isTypedText(node.expr, colMap)) {
          // text LIKE citext is text LIKE text.
          return { ...node, expr: go(node.expr), pattern: go(node.pattern) };
        }
        return { ...node, expr: plain(node.expr), pattern: plain(node.pattern) };
      }

      case "call": {
        // Already rewritten (a clause checked again after resolveWhereConstants).
        if (node.fnName === CITEXT_FOLD) return node;
        const textFn = TEXT_FUNCTIONS.has(node.fnName);
        const args = node.args.map((a) => {
          const k = kindOf(a);
          return textFn && k?.kind === "citext" && !k.array ? go(a) : plain(a);
        });
        return { ...node, args };
      }

      default:
        return node;
    }
  };

  const root = kindOf(ast);
  if (root) refuse(root);
  const rewritten = go(ast);
  return { problems, ast: problems.length > 0 || !rewrote ? ast : rewritten };
}

/**
 * For a shape restored from metadata older than catalog version 4: the first column whose
 * filtering changed since (citext now ignores case, domains are evaluated as their base
 * type, other types are refused or compared in printed form), if the clause uses one other
 * than with IS [NOT] NULL. Such a shape's stored rows may not be what the clause selects now.
 */
export function staleTypeModel(ast: WhereAst, relation: RelationInfo): string | undefined {
  const colMap: ColumnMap = new Map(relation.columns.map((c) => [c.name, c]));
  let found: string | undefined;
  const changed = (node: WhereAst): boolean => {
    if (node.kind === "column") {
      const meta = colMap.get(node.name);
      if (!meta || meta.enumLabels) return false;
      const name = evalTypeName(meta);
      return name === "citext" || sqlTypeOfPgType(name) === "other";
    }
    if (node.kind === "cast") {
      const name = castTypeBaseName(node.targetType);
      return name === "citext" || (sqlTypeOfPgType(name) === "other" && nodeInfo(node, colMap).type === "other");
    }
    return false;
  };
  const visit = (node: WhereAst): void => {
    if (found) return;
    if (node.kind === "is" && node.target === "NULL" && node.expr.kind === "column") return;
    if (changed(node)) {
      found =
        node.kind === "column"
          ? `its where clause filters on column "${node.name}", whose type is now evaluated differently`
          : "its where clause casts to a type that is now evaluated differently";
      return;
    }
    for (const child of childrenOf(node)) visit(child);
  };
  visit(ast);
  return found;
}

function childrenOf(node: WhereAst): WhereAst[] {
  switch (node.kind) {
    case "row_tuple":
    case "array":
      return node.elements;
    case "unary":
    case "is":
    case "cast":
      return [node.expr];
    case "binary":
    case "is_distinct":
      return [node.left, node.right];
    case "in":
      return [node.expr, ...node.list];
    case "in_subquery":
      return [node.expr];
    case "between":
      return [node.expr, node.low, node.high];
    case "quantified":
      return [node.left, node.right];
    case "like":
      return [node.expr, node.pattern];
    case "call":
      return node.args;
    default:
      return [];
  }
}

/**
 * A constant `resolveWhereConstants` already put in printed form next to a value of an
 * unmodelled type: it holds Postgres's output text, so the filter is checked again (before the
 * shape's snapshot) with the same answer as before the constants were resolved.
 */
function isPrintedConstant(node: WhereAst): boolean {
  return node.kind === "const" && node.type === "other" && !node.isArray;
}
