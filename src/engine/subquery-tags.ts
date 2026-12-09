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
 * Computes `tags` and `active_conditions` for a row matching a subquery-backed Shape.
 *
 * Tag format:
 * - Each positive subquery position has a slot `0 .. numPositivePositions - 1` (or by DNF position).
 * - For each active disjunct containing positive subquery positions, builds a pipe-delimited tag
 *   with hashed values in matching positions and `""` in unconstrained slots.
 * - `active_conditions`: boolean per position in `plan.positions` when `plan.positions.length > 1`
 *   and `disjuncts.length > 1` (e.g. `OR` predicates).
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
  activeConditions?: boolean[];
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

  const positiveSubPositions = plan.positiveSubqueryPositions;

  const tags: MoveTag[] = [];
  const seenTags = new Set<string>();

  if (positiveSubPositions.length > 0) {
    for (const disj of plan.disjuncts) {
      if (!disj.hasAnyPositiveSub) continue;
      const disjActive = disj.positions.every((p) => posTruth[p] === true);
      if (!disjActive) continue;

      const segments = positiveSubPositions.map((sp) => {
        if (!disj.posSet.has(sp.position)) {
          return "";
        }
        // The same key the membership test compares (numeric 1.5 for a row holding 1.50),
        // so that the move-out for a dependency value finds this tag.
        const typedKey = subqueryRowTagKey(sp.ast, row, params, relation);
        const namespacedKey =
          typedKey === undefined ? encodeRowSubqueryKey(sp, row) : typedKey;
        if (!namespacedKey) return "";
        const depHandle =
          depHandles.get(sp.dependencyIndex) ?? `dep-${sp.dependencyIndex}`;
        return makeSubqueryValueHash(plan.stackId, depHandle, namespacedKey);
      });

      const tag = segments.join("|");
      if (!seenTags.has(tag)) {
        seenTags.add(tag);
        tags.push(tag);
      }
    }
  }

  const activeConditions =
    plan.disjuncts.length > 1 ? posTruth : undefined;

  return { tags, activeConditions };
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
  positiveSubPositions.forEach((sp, slotIdx) => {
    if (sp.dependencyIndex !== dependencyIndex) return;
    const keys = subqueryMoveOutKeys(
      sp.ast,
      relation,
      removedNamespacedValues,
      remainingNamespacedValues
    );
    for (const nsVal of keys) {
      patterns.push({
        pos: slotIdx,
        value: makeSubqueryValueHash(plan.stackId, depHandle, nsVal),
      });
    }
  });
  return patterns;
}

/**
 * Checks if a pipe-delimited `MoveTag` matches a `MovePattern` (`{ pos, value }`).
 */
export function doesTagMatchPattern(
  tag: MoveTag,
  pattern: MovePattern
): boolean {
  const parts = tag.split("|");
  return parts[pattern.pos] === pattern.value;
}
