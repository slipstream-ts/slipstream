/**
 * Puts the constants of a WHERE clause in Postgres's canonical text form.
 *
 * Postgres accepts many spellings of a date, time, interval, uuid or bytea value
 * (`'2026-1-1'`, `'10:00'`, `'24 hours'`, an upper-case uuid) but prints exactly one, and that
 * one is what a row from a snapshot or the replication stream holds. The evaluator compares
 * those texts, so a constant has to be in the same form or it matches nothing.
 *
 * Rather than re-implement every input format, each such constant is sent to Postgres once,
 * when the shape is created: `SELECT $1::<type>::text`, on a connection with the same
 * DateStyle / TimeZone / IntervalStyle as the snapshot and replication connections. The
 * answer replaces the constant in the filter's AST as a `const` node, and is stored with the
 * shape (`ShapeDefinition.whereConstants`) so a restart needs no round trip. A constant
 * Postgres rejects fails the shape with a 400.
 *
 * Which constants: an untyped literal or `$n` parameter wherever Postgres would resolve it to
 * one of these types (the other operand of a comparison, an IN / BETWEEN item, an argument of
 * coalesce(), ...), and any explicit cast of a constant to one of them.
 */

import { pgArrayParser } from "../pg/oids.ts";
import { serializeParamForPg } from "../pg/wire.ts";
import type {
  PgCanonicalizeRequest,
  PgCanonicalizeResult,
  RelationColumn,
  RelationInfo,
} from "../types.ts";
import { evaluateConstant, withWhereAst, type CompiledWhereFilter } from "./evaluator.ts";
import type { WhereAst } from "./parser.ts";
import { canonicalizeUuid, isCanonicalPgText } from "./pgtypes.ts";
import { settleColumnTypes } from "./column-types.ts";
import { PgNumeric } from "./numeric.ts";
import {
  arrayElementInfo,
  isArrayNode,
  isCanonicalTextType,
  nodeInfo,
  referencesColumn,
  type NodeInfo,
  type PgEnumType,
  type SqlType,
} from "./typing.ts";

/** Canonical text by request key, as stored in `ShapeDefinition.whereConstants`. */
export type WhereConstants = Record<string, string | null>;

export type CanonicalizeFn = (
  requests: readonly PgCanonicalizeRequest[]
) => Promise<PgCanonicalizeResult[]>;

/** Postgres rejected a constant of the clause (for example `'2026-13-45'` as a date). */
export class WhereConstantError extends Error {
  public readonly reasons: string[];

  constructor(reasons: string[]) {
    super(reasons[0] ?? "Invalid constant in where clause");
    this.name = "WhereConstantError";
    this.reasons = reasons;
  }
}

interface FoldRequest extends PgCanonicalizeRequest {
  key: string;
  /** Result type of the constant. */
  target: SqlType;
  enumType?: PgEnumType;
}

/** The type a constant must be converted to. */
interface TargetType {
  type: SqlType;
  enumType?: PgEnumType;
  /** For a type the evaluator compares by printed text only (inet, ranges, ...): its SQL name. */
  sqlName?: string;
}

function requestKey(req: PgCanonicalizeRequest): string {
  return `${req.from ?? ""}>${req.type}${req.isArray ? "[]" : ""}:${req.value}`;
}

/** SQL name of a type the evaluator knows, for a cast; null when a value of it can't be sent. */
function sqlNameOf(type: SqlType, enumType: PgEnumType | undefined): string | null {
  switch (type) {
    case "enum":
      return enumType?.sqlName ?? null;
    case "int":
      return "int8";
    case "unknown":
    case "other":
      return null;
    default:
      return type; // date, timestamptz, uuid, text, numeric, bool, ... are their own names
  }
}

function toTarget(info: NodeInfo): TargetType | null {
  if (info.type === "other" && info.opaqueType) {
    return { type: "other", sqlName: info.opaqueType.sqlName };
  }
  if (!isCanonicalTextType(info.type)) return null;
  if (info.type === "enum" && !info.enumType) return null;
  return { type: info.type, enumType: info.enumType };
}

/**
 * What can be said about a constant without Postgres: a uuid is normalized exactly, an enum
 * label is itself, and a date/time already in output form is left as it is. Anything else is
 * undefined ("ask Postgres").
 */
function canonicalWithoutPostgres(req: FoldRequest): string | undefined {
  if (req.isArray || req.from !== undefined) return undefined;
  if (req.target === "uuid") return canonicalizeUuid(req.value) ?? undefined;
  if (req.target === "enum") return req.enumType?.order.has(req.value) ? req.value : undefined;
  return isCanonicalPgText(req.target, req.value) ? req.value : undefined;
}

interface FoldResult {
  ast: WhereAst;
  /** Constants whose canonical text isn't known yet. */
  missing: FoldRequest[];
  /** Constants that can't be converted at all, as reasons for a 400. */
  unsupported: string[];
}

/**
 * Rebuilds `ast` with every constant that `lookup` can answer replaced by a `const` node.
 * Nodes that don't change are reused, so an AST without such constants comes back as is.
 */
function foldConstants(
  ast: WhereAst,
  colMap: Map<string, RelationColumn>,
  relation: RelationInfo,
  params: Record<string, unknown> | undefined,
  lookup: (req: FoldRequest) => string | null | undefined
): FoldResult {
  const missing: FoldRequest[] = [];
  const unsupported: string[] = [];
  const info = (node: WhereAst) => nodeInfo(node, colMap);

  /** A constant Postgres would type from its context: a quoted literal, `$n`, or NULL. */
  const isUntyped = (node: WhereAst): boolean =>
    !referencesColumn(node) && !isArrayNode(node, colMap) && info(node).type === "unknown";

  /** The one canonical-text type all of `nodes` have, else null. */
  const sharedTarget = (nodes: WhereAst[]): TargetType | null => {
    const targets = nodes.map((n) => toTarget(info(n)));
    const first = targets[0] ?? null;
    return first !== null &&
      targets.every((t) => t !== null && t.type === first.type && t.sqlName === first.sqlName)
      ? first
      : null;
  };

  const makeConst = (text: string, req: FoldRequest): WhereAst => ({
    kind: "const",
    value: req.isArray ? pgArrayParser(text) : text,
    type: req.target,
    isArray: req.isArray,
    ...(req.enumType ? { enumType: req.enumType } : {}),
  });

  /** Converts the value of constant `node` to `target`, reading it as SQL type `from`. */
  const convert = (
    node: WhereAst,
    target: TargetType,
    isArray: boolean,
    from: string | undefined
  ): WhereAst => {
    const type = target.sqlName ?? sqlNameOf(target.type, target.enumType);
    if (type === null) return node;
    let value: unknown;
    try {
      value = evaluateConstant(node, params, relation);
    } catch {
      return node;
    }
    if (value === null || value === undefined) return node; // NULL stays NULL
    const text = serializeParamForPg(numericsAsText(value));
    if (text === null) return node;
    const base: PgCanonicalizeRequest = {
      value: text,
      type,
      isArray,
      ...(from ? { from } : {}),
      // Printed as a row holds it: inet's cast to text would add the netmask.
      ...(target.sqlName ? { output: true } : {}),
    };
    const req: FoldRequest = {
      ...base,
      key: requestKey(base),
      target: target.type,
      ...(target.enumType ? { enumType: target.enumType } : {}),
    };
    const hit = lookup(req);
    if (hit === undefined) {
      missing.push(req);
      return node;
    }
    return hit === null ? { kind: "literal", value: null } : makeConst(hit, req);
  };

  /** `node` if it isn't an untyped constant, else its conversion to `target`. */
  const adopt = (node: WhereAst, target: TargetType | null, isArray = false): WhereAst =>
    target !== null && isUntyped(node) ? convert(node, target, isArray, undefined) : node;

  /** Element type of an array-valued node, when it is one of the canonical-text types. */
  const elementTarget = (node: WhereAst): TargetType | null =>
    isArrayNode(node, colMap) ? toTarget(arrayElementInfo(node, colMap)) : null;

  /** Two operands compared with each other: an untyped one adopts the other's type. */
  const adoptPair = (left: WhereAst, right: WhereAst): [WhereAst, WhereAst] => {
    // `(d, i) = ('2026-1-1', 1)`: each field of a row is compared with the field opposite it.
    if (
      left.kind === "row_tuple" &&
      right.kind === "row_tuple" &&
      left.elements.length === right.elements.length
    ) {
      const pairs = left.elements.map((el, i) => adoptPair(el, right.elements[i]!));
      const ls = pairs.map((p) => p[0]);
      const rs = pairs.map((p) => p[1]);
      return [
        same(ls, left.elements) ? left : { ...left, elements: ls },
        same(rs, right.elements) ? right : { ...right, elements: rs },
      ];
    }
    const l = adopt(left, toTarget(info(right)));
    const r = adopt(right, toTarget(info(left)));
    // `date_array = '{...}'`, `date_array @> $1`
    return [adopt(l, elementTarget(right), true), adopt(r, elementTarget(left), true)];
  };

  /** Element type of the first array-valued node among `nodes`, if it is a canonical type. */
  const arrayTarget = (nodes: WhereAst[]): TargetType | null => {
    for (const n of nodes) {
      const t = elementTarget(n);
      if (t) return t;
    }
    return null;
  };

  const same = (a: WhereAst[], b: WhereAst[]): boolean => a.every((x, i) => x === b[i]);

  const fold = (node: WhereAst): WhereAst => {
    switch (node.kind) {
      case "literal":
      case "param":
      case "column":
      case "const":
        return node;

      case "row_tuple":
      case "array": {
        let elements = node.elements.map(fold);
        if (node.kind === "array") {
          // ARRAY[d, '2026-1-1']: the untyped elements take the common element type.
          const target = toTarget(arrayElementInfo({ ...node, elements }, colMap));
          if (target) elements = elements.map((el) => adopt(el, target));
        }
        return same(elements, node.elements) ? node : { ...node, elements };
      }

      case "unary":
      case "is": {
        const expr = fold(node.expr);
        return expr === node.expr ? node : { ...node, expr };
      }

      case "cast": {
        const before = missing.length;
        const expr = fold(node.expr);
        const next = expr === node.expr ? node : { ...node, expr };
        // An inner constant still waiting for Postgres: fold this one on the next round.
        if (missing.length > before || referencesColumn(expr)) return next;
        const target = toTarget(node.isArray ? arrayElementInfo(next, colMap) : info(next));
        if (!target) return next;
        const innerInfo =
          node.isArray && isArrayNode(expr, colMap) ? arrayElementInfo(expr, colMap) : info(expr);
        // A string is read by the target type's input function, the same as an untyped literal.
        const from =
          innerInfo.type === "unknown" || innerInfo.type === "text"
            ? undefined
            : sqlNameOf(innerInfo.type, innerInfo.enumType);
        if (from === null) {
          // `'x'::citext::date`: the inner type is one the evaluator can't hand to Postgres.
          unsupported.push(
            `Casting a value of an unsupported type to ${target.type} is not supported in where clauses`
          );
          return next;
        }
        const converted = convert(expr, target, node.isArray, from);
        // Not converted (yet): keep the cast, so the operand keeps its type.
        return converted === expr ? next : converted;
      }

      case "binary": {
        let left = fold(node.left);
        let right = fold(node.right);
        const comparison =
          node.op === "=" ||
          node.op === "!=" ||
          node.op === "<" ||
          node.op === "<=" ||
          node.op === ">" ||
          node.op === ">=";
        if (comparison) {
          [left, right] = adoptPair(left, right);
        } else if (node.op === "@>" || node.op === "<@" || node.op === "&&" || node.op === "||") {
          // An untyped literal next to an array is read as an array of the same type.
          const l = adopt(left, elementTarget(right), true);
          right = adopt(right, elementTarget(left), true);
          left = l;
          if (node.op === "@>" || node.op === "<@") {
            // j @> '{"k":1}': next to a jsonb value it is jsonb.
            const jsonb = (n: WhereAst) => (info(n).type === "jsonb" ? toTarget(info(n)) : null);
            const l2 = adopt(left, jsonb(right));
            right = adopt(right, jsonb(left));
            left = l2;
          }
        }
        return left === node.left && right === node.right ? node : { ...node, left, right };
      }

      case "is_distinct": {
        const [left, right] = adoptPair(fold(node.left), fold(node.right));
        return left === node.left && right === node.right ? node : { ...node, left, right };
      }

      case "in": {
        let expr = fold(node.expr);
        let list = node.list.map(fold);
        if (expr.kind === "row_tuple") {
          // `(d, i) IN (('2026-1-1', 1), ...)`: one row comparison per item.
          for (const item of list) expr = adoptPair(expr, item)[0];
          list = list.map((item) => adoptPair(expr, item)[1]);
          return expr === node.expr && same(list, node.list) ? node : { ...node, expr, list };
        }
        // `ds IN ('{2026-1-1}', '{}')`: next to an array, a constant is an array of its type.
        const arrayOf = arrayTarget([expr, ...list]);
        if (arrayOf) {
          expr = adopt(expr, arrayOf, true);
          list = list.map((item) => adopt(item, arrayOf, true));
          return expr === node.expr && same(list, node.list) ? node : { ...node, expr, list };
        }
        // `addr IN ('10.0.0.1', ...)` on a type compared by its printed text.
        const printed = toTarget(info(expr));
        if (printed?.sqlName) {
          list = list.map((item) => adopt(item, printed));
          return expr === node.expr && same(list, node.list) ? node : { ...node, expr, list };
        }
        // `'2026-1-1' IN (d1, d2)`: each item is its own comparison with the constant.
        expr = adopt(expr, sharedTarget(list.filter((item) => !isUntyped(item))));
        const inInfo = info({ ...node, expr, list });
        list = list.map((item, idx) => {
          const domain = inInfo.itemDomains?.[idx] ?? inInfo.domain;
          return domain === undefined
            ? item
            : adopt(item, toTarget({ type: domain, enumType: inInfo.enumType }));
        });
        return expr === node.expr && same(list, node.list) ? node : { ...node, expr, list };
      }

      case "in_subquery": {
        const expr = fold(node.expr);
        return expr === node.expr ? node : { ...node, expr };
      }

      case "between": {
        let expr = fold(node.expr);
        let low = fold(node.low);
        let high = fold(node.high);
        const arrayOf = arrayTarget([expr, low, high]);
        if (expr.kind === "row_tuple") {
          expr = adoptPair(adoptPair(expr, low)[0], high)[0];
          low = adoptPair(expr, low)[1];
          high = adoptPair(expr, high)[1];
        } else if (arrayOf) {
          expr = adopt(expr, arrayOf, true);
          low = adopt(low, arrayOf, true);
          high = adopt(high, arrayOf, true);
        } else {
          expr = adopt(expr, sharedTarget([low, high].filter((bound) => !isUntyped(bound))));
          const target = toTarget(info(expr));
          low = adopt(low, target);
          high = adopt(high, target);
        }
        return expr === node.expr && low === node.low && high === node.high
          ? node
          : { ...node, expr, low, high };
      }

      case "like": {
        const expr = fold(node.expr);
        const pattern = fold(node.pattern);
        return expr === node.expr && pattern === node.pattern ? node : { ...node, expr, pattern };
      }

      case "quantified": {
        let left = fold(node.left);
        let right = fold(node.right);
        // `d = ANY('{...}')` / `d = ANY($1)`: the constant is an array of d's type.
        right = adopt(right, toTarget(info(left)), true);
        left = adopt(left, elementTarget(right));
        return left === node.left && right === node.right ? node : { ...node, left, right };
      }

      case "call": {
        let args = node.args.map(fold);
        if (
          node.fnName === "COALESCE" ||
          node.fnName === "GREATEST" ||
          node.fnName === "LEAST" ||
          node.fnName === "NULLIF"
        ) {
          // The untyped arguments take the common type of the typed ones.
          const typed: WhereAst = { ...node, args };
          if (isArrayNode(typed, colMap)) {
            const target = elementTarget(typed);
            args = args.map((a) => adopt(a, target, true));
          } else {
            const target = toTarget(info(typed));
            if (target) args = args.map((a) => adopt(a, target));
          }
        }
        return same(args, node.args) ? node : { ...node, args };
      }
    }
  };

  return { ast: fold(ast), missing, unsupported };
}

function columnMap(relation: RelationInfo): Map<string, RelationColumn> {
  return new Map(relation.columns.map((c) => [c.name, c]));
}

/**
 * Canonicalizes the constants of `filter` for `relation` by asking Postgres, starting from
 * what `known` already holds. Returns the rewritten filter and every answer it used, to store
 * with the shape. Throws `WhereConstantError` when Postgres rejects a constant.
 *
 * Without `canonicalize` (a snapshot provider that can't run the conversion, such as a test
 * double) only the constants that need no conversion are rewritten; the rest are left as
 * written and listed in `unresolved`.
 */
export async function resolveWhereConstants(
  filter: CompiledWhereFilter,
  relation: RelationInfo,
  canonicalize?: CanonicalizeFn,
  known?: WhereConstants
): Promise<{ filter: CompiledWhereFilter; constants: WhereConstants; unresolved: number }> {
  const colMap = columnMap(relation);
  const astIn = settleColumnTypes(filter.ast, relation).ast;
  const answers = new Map<string, string | null>(Object.entries(known ?? {}));
  const used = new Map<string, string | null>();
  const lookup = (req: FoldRequest): string | null | undefined => {
    if (answers.has(req.key)) {
      const hit = answers.get(req.key) ?? null;
      used.set(req.key, hit);
      return hit;
    }
    return canonicalize ? undefined : canonicalWithoutPostgres(req);
  };

  // A cast of a cast needs the inner answer first, so this can take one round per nesting level.
  for (let round = 0; ; round++) {
    used.clear();
    const { ast, missing, unsupported } = foldConstants(
      astIn,
      colMap,
      relation,
      filter.params,
      lookup
    );
    if (unsupported.length > 0) throw new WhereConstantError([...new Set(unsupported)]);
    const moving = missing.filter(dependsOnCurrentTime);
    if (moving.length > 0) {
      throw new WhereConstantError([
        ...new Set(
          moving.map(
            (req) =>
              `The ${req.target} constant ${quoteForMessage(req.value)} depends on the current ` +
              "date or time, which a shape can't follow. Send the value itself instead."
          )
        ),
      ]);
    }
    if (missing.length === 0 || !canonicalize || round >= 16) {
      return {
        filter: withWhereAst(filter, ast),
        constants: Object.fromEntries(used),
        unresolved: missing.length,
      };
    }
    const unique = [...new Map(missing.map((req) => [req.key, req])).values()];
    const results = await canonicalize(
      unique.map(({ value, type, from, isArray, output }) => ({
        value,
        type,
        isArray,
        ...(from ? { from } : {}),
        ...(output ? { output } : {}),
      }))
    );
    const errors: string[] = [];
    unique.forEach((req, idx) => {
      const res = results[idx];
      if (!res) {
        errors.push(`Could not convert ${quoteForMessage(req.value)} to ${req.target}`);
      } else if (res.ok) {
        answers.set(req.key, res.text);
      } else {
        errors.push(res.error);
      }
    });
    if (errors.length > 0) throw new WhereConstantError([...new Set(errors)]);
  }
}

/**
 * The same rewrite for a shape restored from disk, where Postgres can't be asked: uses the
 * answers stored with the shape, then what needs no conversion. `unresolved` counts the
 * constants neither covers; such a filter would not select the rows Postgres does.
 */
export function restoreWhereConstants(
  filter: CompiledWhereFilter,
  relation: RelationInfo,
  known: WhereConstants | undefined
): { filter: CompiledWhereFilter; unresolved: number } {
  const answers = known ?? {};
  const { ast, missing, unsupported } = foldConstants(
    settleColumnTypes(filter.ast, relation).ast,
    columnMap(relation),
    relation,
    filter.params,
    (req) => (Object.hasOwn(answers, req.key) ? answers[req.key] : canonicalWithoutPostgres(req))
  );
  return { filter: withWhereAst(filter, ast), unresolved: missing.length + unsupported.length };
}

const CLOCK_TYPES: ReadonlySet<SqlType> = new Set(["date", "timestamp", "timestamptz", "time", "timetz"]);
const CLOCK_WORDS = /(^|[^a-z])(now|today|tomorrow|yesterday)([^a-z]|$)/i;

/**
 * `'today'`, `'now'`, `'tomorrow'` and `'yesterday'` are read against the clock. The answer
 * stored with the shape would be the day the shape was created, for as long as it lives, so
 * these are refused. (`'epoch'`, `'infinity'` and `'allballs'` are fixed values.)
 */
function dependsOnCurrentTime(req: FoldRequest): boolean {
  return CLOCK_TYPES.has(req.target) && CLOCK_WORDS.test(req.value);
}

function quoteForMessage(value: string): string {
  return `"${value.length > 60 ? `${value.slice(0, 60)}...` : value}"`;
}

/** A constant's value with every numeric in Postgres's text form (`1.50::money`), not as JSON. */
function numericsAsText(value: unknown): unknown {
  if (value instanceof PgNumeric) return value.toString();
  return Array.isArray(value) ? value.map(numericsAsText) : value;
}
