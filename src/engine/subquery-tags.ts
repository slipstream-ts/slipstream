/**
 * Subquery DNF Plan, MD5 Value Tag Hashing, `active_conditions`, and Move-Out / Move-In Pattern Builder.
 *
 * Mirrors `Electric.Shapes.SubqueryTags` (`subquery_tags.ex`) and `Electric.Shapes.DnfPlan` (`dnf_plan.ex`).
 */

import { createHash } from "node:crypto";
import type { MovePattern, MoveTag, RelationInfo, RowData } from "../types.ts";
import { ShapeValidationError } from "./key.ts";
import {
  evalAstTriBool,
  namespaceSubqueryScalar,
  subqueryMoveOutKeys,
  subqueryRowTagKey,
  type SubqueryValueSets,
} from "../where/evaluator.ts";
import type { WhereAst } from "../where/parser.ts";

export interface DnfSubqueryPosition {
  position: number;
  dependencyIndex: number;
  negated: boolean;
  columns: string[];
  isCompositeTuple: boolean;
  ast: Extract<WhereAst, { kind: "in_subquery" }>;
}

export interface DnfNonSubqueryPosition {
  position: number;
  negated: boolean;
  ast: WhereAst;
}

export type DnfPositionInfo =
  | ({ isSubquery: true } & DnfSubqueryPosition)
  | ({ isSubquery: false } & DnfNonSubqueryPosition);

export interface DnfDisjunct {
  positions: number[];
  posSet: ReadonlySet<number>;
  hasAnyPositiveSub: boolean;
}

export interface CompiledSubqueryPlan {
  readonly stackId: string;
  readonly positions: DnfPositionInfo[];
  readonly subqueryPositions: DnfSubqueryPosition[];
  readonly positiveSubqueryPositions: DnfSubqueryPosition[];
  readonly disjuncts: DnfDisjunct[];
  readonly dependencyPolarities: ReadonlyMap<number, "positive" | "negated">;
  readonly dependencyPositions: ReadonlyMap<number, number[]>;
}

const MAX_TAG_HASH_CACHE = 4096;
const MAX_TAG_HASH_KEY_CHARS = 512;
const tagHashCache = new Map<string, string>();

/**
 * Matches `Electric.Shapes.SubqueryTags.make_value_hash/3`:
 * `md5(stackId + depHandle + namespacedValue)` lowercase hex.
 */
export function makeSubqueryValueHash(
  stackId: string,
  depShapeHandle: string,
  namespacedValue: string
): string {
  const input = `${stackId}${depShapeHandle}${namespacedValue}`;
  if (input.length > MAX_TAG_HASH_KEY_CHARS) {
    return createHash("md5").update(input).digest("hex");
  }
  const cached = tagHashCache.get(input);
  if (cached !== undefined) return cached;
  const hash = createHash("md5").update(input).digest("hex");
  if (tagHashCache.size >= MAX_TAG_HASH_CACHE) {
    const oldest = tagHashCache.keys().next().value;
    if (oldest !== undefined) tagHashCache.delete(oldest);
  }
  tagHashCache.set(input, hash);
  return hash;
}

function extractTagColumns(expr: WhereAst): {
  columns: string[];
  isCompositeTuple: boolean;
} {
  const unwrapped = expr.kind === "cast" ? expr.expr : expr;
  if (unwrapped.kind === "column") {
    return { columns: [unwrapped.name], isCompositeTuple: false };
  }
  if (unwrapped.kind === "row_tuple") {
    const cols = unwrapped.elements.map((el) => {
      const u = el.kind === "cast" ? el.expr : el;
      if (u.kind !== "column") {
        throw new ShapeValidationError(
          "where",
          "Subquery tuple elements must be column references"
        );
      }
      return u.name;
    });
    return { columns: cols, isCompositeTuple: true };
  }
  throw new ShapeValidationError(
    "where",
    "Left-hand side of subquery IN (...) must be a column or column tuple"
  );
}

/**
 * Converts a `WhereAst` into Negation Normal Form + Disjunctive Normal Form (OR of ANDs)
 * and builds the `CompiledSubqueryPlan`.
 */
export function compileSubqueryPlan(
  ast: WhereAst,
  stackId = "electric-ts"
): CompiledSubqueryPlan {
  const rawDisjuncts = toDnf(pushNegation(ast, false));

  const positions: DnfPositionInfo[] = [];
  const subqueryPositions: DnfSubqueryPosition[] = [];
  const disjuncts: DnfDisjunct[] = [];
  const dependencyPolarities = new Map<number, "positive" | "negated">();
  const dependencyPositions = new Map<number, number[]>();

  // Assign deterministic 0-indexed positions to distinct leaf predicates
  const atomKeyToPos = new Map<string, number>();

  for (const conj of rawDisjuncts) {
    const posIndices: number[] = [];
    for (const atom of conj) {
      const key = JSON.stringify(atom, (_k, v) =>
        typeof v === "bigint" ? `${v}n` : v
      );
      let pos = atomKeyToPos.get(key);
      if (pos === undefined) {
        pos = positions.length;
        atomKeyToPos.set(key, pos);

        if (atom.node.kind === "in_subquery") {
          const effectiveNegated = atom.negated ? !atom.node.not : atom.node.not;
          const { columns, isCompositeTuple } = extractTagColumns(
            atom.node.expr
          );
          const subPos: DnfSubqueryPosition = {
            position: pos,
            dependencyIndex: atom.node.dependencyIndex,
            negated: effectiveNegated,
            columns,
            isCompositeTuple,
            ast: atom.node,
          };
          positions.push({ isSubquery: true, ...subPos });
          subqueryPositions.push(subPos);

          const pol: "positive" | "negated" = effectiveNegated
            ? "negated"
            : "positive";
          const prevPol = dependencyPolarities.get(atom.node.dependencyIndex);
          if (prevPol && prevPol !== pol) {
            throw new Error(
              `Subquery at index ${atom.node.dependencyIndex} appears with conflicting polarities`
            );
          }
          dependencyPolarities.set(atom.node.dependencyIndex, pol);

          let list = dependencyPositions.get(atom.node.dependencyIndex);
          if (!list) {
            list = [];
            dependencyPositions.set(atom.node.dependencyIndex, list);
          }
          list.push(pos);
        } else {
          const effectiveAst: WhereAst = atom.negated
            ? { kind: "unary", op: "NOT", expr: atom.node }
            : atom.node;
          positions.push({
            isSubquery: false,
            position: pos,
            negated: atom.negated,
            ast: effectiveAst,
          });
        }
      }
      posIndices.push(pos);
    }
    const posSet = new Set(posIndices);
    disjuncts.push({
      positions: posIndices,
      posSet,
      hasAnyPositiveSub: false,
    });
  }

  const positiveSubqueryPositions = subqueryPositions.filter(
    (sp) => !sp.negated
  );
  for (const d of disjuncts) {
    d.hasAnyPositiveSub = positiveSubqueryPositions.some((sp) =>
      d.posSet.has(sp.position)
    );
  }

  return {
    stackId,
    positions,
    subqueryPositions,
    positiveSubqueryPositions,
    disjuncts,
    dependencyPolarities,
    dependencyPositions,
  };
}

interface SignedAtom {
  node: WhereAst;
  negated: boolean;
}

type NnfNode =
  | { kind: "and"; left: NnfNode; right: NnfNode }
  | { kind: "or"; left: NnfNode; right: NnfNode }
  | { kind: "atom"; atom: SignedAtom };

function pushNegation(ast: WhereAst, negated: boolean): NnfNode {
  if (ast.kind === "unary" && ast.op === "NOT") {
    return pushNegation(ast.expr, !negated);
  }
  if (ast.kind === "binary" && ast.op === "AND") {
    return negated
      ? {
          kind: "or",
          left: pushNegation(ast.left, true),
          right: pushNegation(ast.right, true),
        }
      : {
          kind: "and",
          left: pushNegation(ast.left, false),
          right: pushNegation(ast.right, false),
        };
  }
  if (ast.kind === "binary" && ast.op === "OR") {
    return negated
      ? {
          kind: "and",
          left: pushNegation(ast.left, true),
          right: pushNegation(ast.right, true),
        }
      : {
          kind: "or",
          left: pushNegation(ast.left, false),
          right: pushNegation(ast.right, false),
        };
  }
  return { kind: "atom", atom: { node: ast, negated } };
}

const MAX_DNF_DISJUNCTS = 256;

function toDnf(nnf: NnfNode): SignedAtom[][] {
  if (nnf.kind === "atom") {
    return [[nnf.atom]];
  }
  if (nnf.kind === "or") {
    const combined = [...toDnf(nnf.left), ...toDnf(nnf.right)];
    if (combined.length > MAX_DNF_DISJUNCTS) {
      throw new ShapeValidationError(
        "where",
        `WHERE clause DNF expansion exceeded maximum of ${MAX_DNF_DISJUNCTS} disjuncts`
      );
    }
    return combined;
  }
  const leftDnf = toDnf(nnf.left);
  const rightDnf = toDnf(nnf.right);
  if (leftDnf.length * rightDnf.length > MAX_DNF_DISJUNCTS) {
    throw new ShapeValidationError(
      "where",
      `WHERE clause DNF expansion exceeded maximum of ${MAX_DNF_DISJUNCTS} disjuncts`
    );
  }
  const out: SignedAtom[][] = [];
  for (const l of leftDnf) {
    for (const r of rightDnf) {
      out.push([...l, ...r]);
    }
  }
  return out;
}

/**
 * Computes the namespaced key string for a `DnfSubqueryPosition` on a given `row`.
 */
export function encodeRowSubqueryKey(
  subPos: DnfSubqueryPosition,
  row: RowData
): string | null {
  if (subPos.isCompositeTuple) {
    const vals = subPos.columns.map((c) => row[c]);
    if (vals.some((v) => v === null || v === undefined)) return null;
    return JSON.stringify(vals.map((v) => namespaceSubqueryScalar(v)));
  }
  const col = subPos.columns[0]!;
  const val = row[col];
  if (val === null || val === undefined) return null;
  return namespaceSubqueryScalar(val);
}

/**
 * Separator between the slots of a tag. Upstream joins slots with `/`
 * (`Electric.Shapes.Querying.tags_sql/3`), and the TanStack client splits on it
 * (`parseTag` in `@tanstack/electric-db-collection`'s `tag-index.ts`). Slots are md5 hex
 * digests, `1` or empty, so they never contain the separator.
 */
export const TAG_SLOT_SEPARATOR = "/";

/** The slot of a plain (non-subquery) condition that is part of a tag's OR branch. */
export const PLAIN_CONDITION_SLOT = "1";

/**
 * The wire format of `tags`, `active_conditions` and move patterns this server writes.
 * Stored shape logs written with an older format are dropped at startup (their clients get
 * a 409 and a new handle), so a client never sees two formats in one shape.
 *
 * - 1: slots joined with `|`, one slot per positive subquery, tags only for the OR
 *   branches that held, `active_conditions` only for filters with more than one branch.
 * - 2: the upstream format (see `computeRowSubqueryMetadata`).
 */
export const SUBQUERY_TAG_FORMAT = 2;

/**
 * Computes `tags` and `active_conditions` for a row of a subquery-backed Shape, in the
 * format the current upstream server writes (`Electric.Shapes.Querying.tags_sql/3` and
 * `active_conditions_sql/1`) and the TanStack client reads:
 *
 * - one tag for every OR branch (disjunct) of the filter, in plan order, whether or not the
 *   branch holds for the row;
 * - each tag has one slot per condition (plan position), joined with `/`: the value hash for
 *   a subquery condition of that branch (`IN` and `NOT IN`; a NULL value hashes the `NULL`
 *   sentinel), `1` for a plain condition of that branch, empty for a condition the branch
 *   does not have;
 * - `active_conditions` has one entry per condition, saying whether it holds for the row now.
 *
 * Clients learn the branches from the empty slots of the first tags they see, and keep a
 * row while some branch has all its conditions active. A move-out `{pos, value}` makes the
 * condition at `pos` inactive for the rows with `value` in that slot.
 */
export function computeRowSubqueryMetadata(options: {
  plan: CompiledSubqueryPlan;
  row: RowData;
  relation: RelationInfo;
  params?: Record<string, unknown>;
  subqueryValues: SubqueryValueSets;
  depHandles: ReadonlyMap<number, string>;
}): {
  tags: MoveTag[];
  activeConditions: boolean[];
} {
  const { plan, row, relation, params, subqueryValues, depHandles } = options;

  const posTruth: boolean[] = plan.positions.map((posInfo) => {
    if (posInfo.isSubquery) {
      const effectiveAst: WhereAst =
        posInfo.negated !== posInfo.ast.not
          ? { ...posInfo.ast, not: posInfo.negated }
          : posInfo.ast;
      return (
        evalAstTriBool(effectiveAst, row, params, relation, subqueryValues) ===
        true
      );
    }
    return (
      evalAstTriBool(posInfo.ast, row, params, relation, subqueryValues) ===
      true
    );
  });

  const slots: string[] = plan.positions.map((posInfo) =>
    posInfo.isSubquery
      ? subqueryTagSlot(plan, posInfo, row, params, relation, depHandles)
      : PLAIN_CONDITION_SLOT
  );

  const tags: MoveTag[] = plan.disjuncts.map((disj) =>
    plan.positions
      .map((posInfo) => (disj.posSet.has(posInfo.position) ? slots[posInfo.position]! : ""))
      .join(TAG_SLOT_SEPARATOR)
  );

  return { tags, activeConditions: posTruth };
}

/** The hash a row carries in the slot of a subquery condition. */
function subqueryTagSlot(
  plan: CompiledSubqueryPlan,
  sp: DnfSubqueryPosition,
  row: RowData,
  params: Record<string, unknown> | undefined,
  relation: RelationInfo,
  depHandles: ReadonlyMap<number, string>
): string {
  // The same key the membership test compares (numeric 1.5 for a row holding 1.50),
  // so that the move-out for a dependency value finds this tag.
  const typedKey = subqueryRowTagKey(sp.ast, row, params, relation);
  const namespacedKey =
    (typedKey === undefined ? encodeRowSubqueryKey(sp, row) : typedKey) ??
    namespaceSubqueryScalar(null);
  const depHandle =
    depHandles.get(sp.dependencyIndex) ?? `dep-${sp.dependencyIndex}`;
  return makeSubqueryValueHash(plan.stackId, depHandle, namespacedKey);
}

/**
 * Builds `MovePattern[]` (`{ pos, value }`) for a set of removed namespaced values on `dependencyIndex`.
 *
 * `relation` and `remainingNamespacedValues` (the dependency's values after the removal) let
 * the patterns use the key the rows were tagged with when the two sides are compared by type:
 * see `subqueryMoveOutKeys`.
 */
export function buildMoveOutPatterns(options: {
  plan: CompiledSubqueryPlan;
  dependencyIndex: number;
  depHandle: string;
  removedNamespacedValues: Iterable<string>;
  relation?: RelationInfo;
  remainingNamespacedValues?: ReadonlySet<string>;
}): MovePattern[] {
  const { plan, dependencyIndex, depHandle, relation, remainingNamespacedValues } = options;
  const removedNamespacedValues = [...options.removedNamespacedValues];
  const positiveSubPositions = plan.positiveSubqueryPositions;

  const patterns: MovePattern[] = [];
  // `pos` is the condition's slot in every tag: its plan position.
  positiveSubPositions.forEach((sp) => {
    if (sp.dependencyIndex !== dependencyIndex) return;
    const keys = subqueryMoveOutKeys(
      sp.ast,
      relation,
      removedNamespacedValues,
      remainingNamespacedValues
    );
    for (const nsVal of keys) {
      patterns.push({
        pos: sp.position,
        value: makeSubqueryValueHash(plan.stackId, depHandle, nsVal),
      });
    }
  });
  return patterns;
}

/**
 * Checks if a `/`-delimited `MoveTag` matches a `MovePattern` (`{ pos, value }`).
 */
export function doesTagMatchPattern(
  tag: MoveTag,
  pattern: MovePattern
): boolean {
  const parts = tag.split(TAG_SLOT_SEPARATOR);
  return parts[pattern.pos] === pattern.value;
}
