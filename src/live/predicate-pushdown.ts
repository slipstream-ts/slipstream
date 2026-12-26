/**
 * Low-RAM Relational Query Optimizer for Arbitrary Live SQL (`/v1/query`):
 *
 * 1. **Stateless `O(1)`-RAM Linear Fast-Path (`StatelessLinearPlan`)**:
 *    Detects single-table linear `SELECT` queries (`F(ΔR) = ΔF(R)`) whose primary key
 *    columns are preserved in the projection. Evaluates `WHERE` + `SELECT` projections
 *    directly on streaming snapshot batches and incoming `(oldRow, newRow)` WAL events
 *    with **0 base-table rows and 0 DBSP operator indexes in V8 RAM**.
 *
 * 2. **Sound Base-Table Snapshot & WAL Gate Predicate Pushdown (`TablePushdownPlan`)**:
 *    Extracts single-table `WHERE` conjuncts (on preserved non-nullable join sides) and
 *    outer-join `ON` conjuncts (on null-supplying sides of `LEFT`/`RIGHT` joins) when a
 *    physical table appears once in the query AST:
 *    - Deparses safe predicates into parameterized SQL (`where`, `params`) for
 *      `SnapshotProvider.queryTableSnapshot` / `queryTableSnapshotStream` so Postgres
 *      filters via its own B-tree indexes instead of shipping full tables over TCP.
 *    - Compiles an in-process row gate predicate so incoming WAL events (and mock
 *      `SnapshotProvider` rows in tests) for non-matching tenants/filters are dropped at
 *      the gate in `O(1)` before touching SQLite or DBSP operator state.
 */

import type {
  A_Expr,
  BooleanTest,
  BoolExpr,
  CoalesceExpr,
  ColumnRef,
  FuncCall,
  JoinExpr,
  MinMaxExpr,
  Node,
  NullTest,
  RangeVar,
  ResTarget,
  SelectStmt,
  TypeCast,
} from "libpg-query";
import { canonicalTupleKey, hashLiveRowKeyShort, normalizeOutputValue } from "./row-output.ts";
export { hashLiveRowKeyShort } from "./row-output.ts";
import type { RelationInfo, RowData } from "../types.ts";
import { getOwn, setOwn } from "../own-keys.ts";
import {
  decodeAConst,
  extractPgString,
  extractQualifiedNameLast,
  extractStringList,
  inferTargetColumnName,
  type ParsedLiveSelect,
} from "./pg-ast.ts";
import type { CompiledColumnMeta, TableSchemaCatalog } from "./sql-compiler.ts";
import { SqlInterval, SqlTimestamp } from "./sql-values.ts";
import {
  canonicalValueKey,
  checkConstantOperands,
  evalSqlExpr,
  evalSqlPredicate,
  findColumnIndex,
  isAggregateFuncCall,
  isWindowFuncCall,
  RowLayout,
  type ColumnSlot,
  type EvalContext,
  type TupleValues,
} from "./sql-evaluator.ts";
import { checkTemporalConstants } from "./temporal-constants.ts";

export interface RawEqualityCandidate {
  readonly column: string;
  readonly rawValue: unknown;
}

export interface TablePushdownPredicate {
  readonly schema: string;
  readonly table: string;
  readonly tableKey: string;
  /** AST conjuncts (referencing only this table's columns, rewritten to table-local `ColumnRef`s). */
  readonly astConjuncts: readonly Node[];
  /** Extracted `col = literal | $param` candidates for `O(1)` WAL equality partition routing in `LiveQueryManager`. */
  readonly equalityCandidates: readonly RawEqualityCandidate[];
  /** Safe deparsed SQL `WHERE` clause (no `WHERE` keyword, column names double-quoted without table alias) when SQL-pushable. */
  readonly whereSql?: string;
  /** Re-indexed parameter map (`{ "1": val1, "2": val2 }`) matching `whereSql` placeholders. */
  readonly whereParams?: Record<string, unknown>;
}

export type CompiledRowGate = (coercedBaseRow: RowData) => boolean;

export interface StatelessLinearOutputRow {
  readonly key: string;
  readonly row: RowData;
  readonly tupleKey: string;
}

/**
 * Version of what a stateless query stores: its row keys and the JSON of its rows. Stored with
 * the query; state written under another version (or none) is reconciled against a fresh
 * snapshot on restart instead of being trusted. v2: numeric, float and bigint key values are
 * keyed by their exact decimal text (`0.1` was the key text of a double before).
 */
export const STATELESS_PLAN_SIGNATURE = "stateless:v2";

export interface StatelessLinearPlan {
  /** `STATELESS_PLAN_SIGNATURE` of the build that compiled the plan. */
  readonly planSignature: string;
  readonly inputColumns?: readonly string[];
  readonly schema: string;
  readonly table: string;
  readonly tableKey: string;
  readonly relation: RelationInfo;
  readonly columns: readonly CompiledColumnMeta[];
  readonly pkColumns: readonly string[];
  /** Evaluates `WHERE` + `SELECT` on a coerced base row (`O(1)` RAM, zero stored state). */
  evaluateBaseRow(coercedBaseRow: RowData): StatelessLinearOutputRow | null;
  /** Computes the exact deterministic output `ChangeMessage.key` from a partial `oldRow` / `keyRow` containing PK columns. */
  computeKeyFromPartialBaseRow(partialCoercedRow: RowData): string | null;
  /** Computes the canonical tuple sort key for an already-projected `RowData` (for deterministic `?format=rows` ordering). */
  computeOutputTupleKey(outputRow: RowData): string;
}

// ============================================================================
// 1. Stateless `O(1)`-RAM Linear Single-Table Fast-Path Compiler
// ============================================================================

function isLinearCandidate(stmt: SelectStmt): stmt is SelectStmt & { fromClause: Node[]; targetList: Node[] } {
  if (stmt.withClause?.ctes && stmt.withClause.ctes.length > 0) return false;
  if (stmt.op && stmt.op !== "SETOP_NONE") return false;
  if (stmt.distinctClause && stmt.distinctClause.length > 0) return false;
  if (stmt.groupClause && stmt.groupClause.length > 0) return false;
  if (stmt.havingClause) return false;
  if (stmt.windowClause && stmt.windowClause.length > 0) return false;
  if (stmt.sortClause && stmt.sortClause.length > 0) return false;
  if (stmt.limitCount || stmt.limitOffset) return false;
  if (stmt.valuesLists && stmt.valuesLists.length > 0) return false;
  if (!stmt.fromClause || stmt.fromClause.length !== 1) return false;
  if (!stmt.targetList || stmt.targetList.length === 0) return false;

  return true;
}

// The worker learns the actual PK from Postgres before narrowing the SELECT.
// Include predicate columns too: the in-process row gate rechecks the filter.
export function snapshotProjection({ stmt }: ParsedLiveSelect) {
  if (!isLinearCandidate(stmt)) return;
  const from = stmt.fromClause[0]!;
  if (!("RangeVar" in from) || !from.RangeVar || from.RangeVar.alias?.colnames?.length) return;
  if (containsNonLinearExpr(stmt.whereClause)) return;
  const names = new Set<string>();
  const targets: string[] = [];
  for (const target of stmt.targetList) {
    if (!("ResTarget" in target)) return;
    const val = target.ResTarget.val;
    if (!val || !("ColumnRef" in val)) return;
    const column = extractPgString(val.ColumnRef.fields?.at(-1));
    if (!column) return; // SELECT * or table.*
    const name = target.ResTarget.name || column;
    if (names.has(name)) return;
    names.add(name);
    targets.push(column);
  }
  const refs = collectColumnRefsInExpr(stmt.whereClause);
  if (stmt.whereClause && !refs.length) return;
  return { targets, filters: refs.map(ref => ref.column) };
}

export function tryCompileStatelessLinearQuery(options: {
  parsed: ParsedLiveSelect;
  params: readonly unknown[];
  catalog: TableSchemaCatalog;
  defaultSchema?: string;
  /**
   * The caller only asks whether the query is linear and evaluates the filter itself (a plain
   * `/v1/shape`, whose constants Postgres has already put in canonical form).
   */
  filterEvaluatedByCaller?: boolean;
}): StatelessLinearPlan | null {
  const defaultSchema = options.defaultSchema ?? "public";
  const stmt = options.parsed.stmt;

  if (!isLinearCandidate(stmt)) return null;
  const fromItem = stmt.fromClause[0]!;
  let rv: RangeVar;
  let outerAliasName: string | undefined;
  let outerColNames: Node[] | undefined;
  let innerWhereNode: Node | undefined;
  let innerProjectedCols: readonly string[] | undefined;

  if ("RangeVar" in fromItem && fromItem.RangeVar) {
    rv = fromItem.RangeVar;
    outerAliasName = rv.alias?.aliasname;
    outerColNames = rv.alias?.colnames;
  } else {
    const unwrapped = unwrapSimpleStarTableSubselect(fromItem);
    if (!unwrapped) return null;
    rv = unwrapped.rv;
    outerAliasName = unwrapped.outerAliasName;
    outerColNames = unwrapped.outerColNames;
    innerWhereNode = unwrapped.innerWhere;
    innerProjectedCols = unwrapped.projectedColumns;
  }

  const relname = rv.relname ?? "";
  const schema = rv.schemaname || defaultSchema;
  const tableKey = `${schema}.${relname}`;
  const relation = options.catalog.getRelation(schema, relname);
  if (!relation) return null;

  // Require primary key columns so output multiplicity is guaranteed 0 or 1
  const pkColInfos = relation.columns.filter(
    (c) => c.isKey && c.notNull !== false
  );
  if (pkColInfos.length === 0) return null;
  const pkColumns = pkColInfos.map((c) => c.name);

  // Reject any subqueries, aggregates, or window functions
  for (const t of stmt.targetList) {
    if (containsNonLinearExpr(t)) return null;
  }
  if (innerWhereNode && containsNonLinearExpr(innerWhereNode)) {
    return null;
  }
  if (stmt.whereClause && containsNonLinearExpr(stmt.whereClause)) {
    return null;
  }

  const aliasName = outerAliasName ?? rv.alias?.aliasname ?? relname;
  const colAliases = outerColNames
    ? extractStringList(outerColNames)
    : rv.alias?.colnames
      ? extractStringList(rv.alias.colnames)
      : undefined;

  const innerAliasName = rv.alias?.aliasname ?? relname;
  const innerSlots: ColumnSlot[] = relation.columns.map((c, idx) => ({
    tableAlias: innerAliasName,
    name: c.name,
    index: idx,
    typeName: (c.dimensions ?? 0) > 0 ? `${c.typeName}[]` : c.typeName,
    collation: c.collation,
  }));
  const innerLayout = new RowLayout(innerSlots);

  let slots: ColumnSlot[];
  let starSlots: ColumnSlot[];

  if (innerProjectedCols) {
    const projectedRelIndices: number[] = [];
    for (const projCol of innerProjectedCols) {
      const relIdx = findColumnIndex(relation.columns, projCol);
      if (relIdx < 0) return null;
      projectedRelIndices.push(relIdx);
    }
    if (colAliases && colAliases.length > projectedRelIndices.length) {
      return null;
    }
    const projOrderByRelIdx = new Map<number, number>();
    projectedRelIndices.forEach((relIdx, k) => {
      if (!projOrderByRelIdx.has(relIdx)) {
        projOrderByRelIdx.set(relIdx, k);
      }
    });
    slots = relation.columns.map((c, idx) => {
      const k = projOrderByRelIdx.get(idx);
      if (k === undefined) {
        return {
          tableAlias: "",
          name: `__hidden_${idx}`,
          index: idx,
          typeName: (c.dimensions ?? 0) > 0 ? `${c.typeName}[]` : c.typeName,
    collation: c.collation,
          hiddenFromStar: true,
          internal: true,
        };
      }
      return {
        tableAlias: aliasName,
        name: colAliases?.[k] ?? c.name,
        index: idx,
        typeName: (c.dimensions ?? 0) > 0 ? `${c.typeName}[]` : c.typeName,
    collation: c.collation,
      };
    });
    starSlots = projectedRelIndices.map((relIdx) => slots[relIdx]!);
  } else {
    if (colAliases && colAliases.length > relation.columns.length) {
      return null;
    }
    slots = relation.columns.map((c, idx) => ({
      tableAlias: aliasName,
      name: colAliases?.[idx] ?? c.name,
      index: idx,
      typeName: (c.dimensions ?? 0) > 0 ? `${c.typeName}[]` : c.typeName,
    collation: c.collation,
    }));
    starSlots = slots;
  }
  const layout = new RowLayout(slots);

  if (stmt.whereClause && !allColumnRefsResolveInLayout(stmt.whereClause, layout)) {
    return null;
  }

  // Expand `SELECT` target list (`*`, `alias.*`, or scalar expressions)
  const expanded: Array<{
    name: string;
    typeName: string;
    directSlotIndex?: number;
    expr?: Node;
  }> = [];

  for (const tNode of stmt.targetList) {
    if (!("ResTarget" in tNode) || !tNode.ResTarget || !tNode.ResTarget.val) {
      return null;
    }
    const rt: ResTarget = tNode.ResTarget;
    const val = rt.val!;

    if ("ColumnRef" in val && val.ColumnRef) {
      const fields = val.ColumnRef.fields ?? [];
      const last = fields[fields.length - 1];
      if (last && "A_Star" in last) {
        if (fields.length === 1) {
          for (const slot of starSlots) {
            expanded.push({
              name: slot.name,
              typeName: slot.typeName ?? "text",
              directSlotIndex: slot.index,
            });
          }
          continue;
        }
        if (fields.length === 2) {
          const qualifier = extractPgString(fields[0]);
          if (!qualifier || qualifier.toLowerCase() !== aliasName.toLowerCase()) {
            return null;
          }
          for (const slot of starSlots) {
            expanded.push({
              name: slot.name,
              typeName: slot.typeName ?? "text",
              directSlotIndex: slot.index,
            });
          }
          continue;
        }
        return null;
      }

      // Direct column reference?
      const colRes = resolveSingleTableColumnSlot(val.ColumnRef, layout);
      if (colRes === null) return null;
      const slot = slots[colRes]!;
      expanded.push({
        name: rt.name || inferTargetColumnName(rt),
        typeName: slot.typeName ?? "text",
        directSlotIndex: slot.index,
      });
      continue;
    }

    if (!allColumnRefsResolveInLayout(val, layout)) {
      return null;
    }
    expanded.push({
      name: rt.name || inferTargetColumnName(rt),
      typeName: inferSimpleExprType(val, layout),
      expr: val,
    });
  }

  if (expanded.length === 0) return null;

  // Ensure duplicate column names don't shadow a required PK column, and every PK slot
  // is projected directly as a non-shadowed column in the final output object!
  const finalTargetIndexByName = new Map<string, number>();
  expanded.forEach((item, idx) => {
    finalTargetIndexByName.set(item.name, idx);
  });

  for (const pkColName of pkColumns) {
    const pkSlotIndex = relation.columns.findIndex((c) => c.name === pkColName);
    if (pkSlotIndex < 0) return null;
    const hasUnshadowedPk = expanded.some(
      (item, idx) =>
        item.directSlotIndex === pkSlotIndex &&
        finalTargetIndexByName.get(item.name) === idx
    );
    if (!hasUnshadowedPk) {
      // Without all PK columns preserved in output, distinct base rows could project
      // to duplicate identical output rows (requiring stateful multiplicity counting).
      return null;
    }
  }

  // A constant the engine cannot read beside a uuid, time, bytea or array column is refused
  // here, when the query is created, and not on the first row that reaches it.
  checkConstantOperands(stmt.whereClause, layout, options.params);
  checkConstantOperands(innerWhereNode, innerLayout, options.params);
  const textOrder = { databaseDefault: relation.defaultCollation };
  const innerEvalCtx: EvalContext = {
    layout: innerLayout,
    params: options.params,
    textOrder,
  };
  const evalCtx: EvalContext = {
    layout,
    params: options.params,
    textOrder,
  };
  const whereNode = stmt.whereClause;
  // A date or timestamp constant the evaluator cannot read is refused when the query is
  // created, and not on the first changed row that is compared with it (#321).
  if (!options.filterEvaluatedByCaller) {
    checkTemporalConstants(whereNode, layout, options.params);
    checkTemporalConstants(innerWhereNode, innerLayout, options.params);
  }
  const relCols = relation.columns;
  const outputColumns: CompiledColumnMeta[] = expanded.map((e) => ({
    name: e.name,
    typeName: e.typeName,
  }));

  function baseRowToTuple(row: RowData): TupleValues {
    const tup = new Array<unknown>(relCols.length);
    for (let i = 0; i < relCols.length; i++) {
      const v = getOwn(row, relCols[i]!.name);
      tup[i] = v === undefined ? null : v;
    }
    return tup;
  }

  function computePkRowKey(row: RowData): string | null {
    const parts: string[] = [];
    for (let i = 0; i < pkColumns.length; i++) {
      const col = pkColumns[i]!;
      const v = getOwn(row, col);
      if (v === undefined || v === null) return null;
      // Row keys outlive a restart: a date/time key stays keyed by its text, as before.
      parts.push(
        canonicalValueKey(v instanceof SqlTimestamp || v instanceof SqlInterval ? v.toString() : v)
      );
    }
    return `live/g/${hashLiveRowKeyShort(parts.join("|"))}`;
  }

  const projection = snapshotProjection(options.parsed);
  const inputs = projection && [...new Set([...projection.targets, ...projection.filters])];
  return {
    planSignature: STATELESS_PLAN_SIGNATURE,
    inputColumns: inputs?.every(name => relCols.some(c => c.name === name)) ? inputs : undefined,
    schema,
    table: relname,
    tableKey,
    relation,
    columns: outputColumns,
    pkColumns,

    evaluateBaseRow(coercedBaseRow: RowData): StatelessLinearOutputRow | null {
      const pkKey = computePkRowKey(coercedBaseRow);
      if (!pkKey) return null;

      const tuple = baseRowToTuple(coercedBaseRow);
      if (innerWhereNode && !evalSqlPredicate(innerWhereNode, tuple, innerEvalCtx)) {
        return null;
      }
      if (whereNode && !evalSqlPredicate(whereNode, tuple, evalCtx)) {
        return null;
      }

      const outTuple = new Array<unknown>(expanded.length);
      const outRow: RowData = {};
      for (let i = 0; i < expanded.length; i++) {
        const item = expanded[i]!;
        const rawVal =
          item.directSlotIndex !== undefined
            ? tuple[item.directSlotIndex]
            : evalSqlExpr(item.expr, tuple, evalCtx);
        const isScalarJson = item.typeName === "json" ? "json" : item.typeName === "jsonb";
        outTuple[i] = normalizeOutputValue(rawVal, false, false);
        setOwn(outRow, item.name, normalizeOutputValue(rawVal, isScalarJson, true));
      }

      return {
        key: pkKey,
        row: outRow,
        tupleKey: canonicalTupleKey(outTuple),
      };
    },

    computeKeyFromPartialBaseRow(partialCoercedRow: RowData): string | null {
      return computePkRowKey(partialCoercedRow);
    },

    computeOutputTupleKey(outputRow: RowData): string {
      const outTuple = new Array<unknown>(expanded.length);
      for (let i = 0; i < expanded.length; i++) {
        const name = expanded[i]!.name;
        const v = getOwn(outputRow, name);
        outTuple[i] = v === undefined ? null : v;
      }
      return canonicalTupleKey(outTuple);
    },
  };
}

function resolveSingleTableColumnSlot(
  cr: ColumnRef,
  layout: RowLayout
): number | null {
  const fields = cr.fields ?? [];
  if (fields.length === 1) {
    const col = extractPgString(fields[0]);
    if (!col) return null;
    const res = layout.resolve(undefined, col);
    return res.kind === "local" ? res.index : null;
  }
  if (fields.length >= 2) {
    const qual = extractPgString(fields[fields.length - 2]);
    const col = extractPgString(fields[fields.length - 1]);
    if (!qual || !col) return null;
    const res = layout.resolve(qual, col);
    return res.kind === "local" ? res.index : null;
  }
  return null;
}

function inferSimpleExprType(node: Node, layout: RowLayout): string {
  if ("ColumnRef" in node && node.ColumnRef) {
    const idx = resolveSingleTableColumnSlot(node.ColumnRef, layout);
    if (idx !== null) return layout.slots[idx]?.typeName ?? "text";
  }
  if ("TypeCast" in node && node.TypeCast?.typeName?.names) {
    if (
      node.TypeCast.typeName.arrayBounds &&
      node.TypeCast.typeName.arrayBounds.length > 0
    ) {
      const elem = extractQualifiedNameLast(node.TypeCast.typeName.names);
      return elem ? `${elem.toLowerCase()}[]` : "text[]";
    }
    const last = extractQualifiedNameLast(node.TypeCast.typeName.names);
    if (last) return last.toLowerCase();
  }
  if ("BoolExpr" in node || "NullTest" in node || "BooleanTest" in node) {
    return "bool";
  }
  if ("A_Const" in node && node.A_Const) {
    const val = decodeAConst(node.A_Const);
    if (typeof val === "boolean") return "bool";
    if (typeof val === "number") return Number.isInteger(val) ? "int4" : "float8";
    if (typeof val === "bigint") return "int8";
  }
  return "text";
}

function allColumnRefsResolveInLayout(node: unknown, layout: RowLayout): boolean {
  if (!node || typeof node !== "object") return true;
  if (Array.isArray(node)) {
    return node.every((item) => allColumnRefsResolveInLayout(item, layout));
  }
  const rec = node as Record<string, unknown>;
  if ("ColumnRef" in rec && rec.ColumnRef) {
    return resolveSingleTableColumnSlot(rec.ColumnRef as ColumnRef, layout) !== null;
  }
  for (const val of Object.values(rec)) {
    if (val && typeof val === "object" && !allColumnRefsResolveInLayout(val, layout)) {
      return false;
    }
  }
  return true;
}

function containsNonLinearExpr(node: unknown): boolean {
  if (!node || typeof node !== "object") return false;
  if (Array.isArray(node)) {
    return node.some(containsNonLinearExpr);
  }
  const rec = node as Record<string, unknown>;
  if ("SubLink" in rec && rec.SubLink) return true;
  if ("GroupingFunc" in rec && rec.GroupingFunc) return true;
  if ("FuncCall" in rec && rec.FuncCall) {
    const fc = rec.FuncCall as FuncCall;
    if (isAggregateFuncCall(fc) || isWindowFuncCall(fc)) return true;
  }
  for (const val of Object.values(rec)) {
    if (val && typeof val === "object" && containsNonLinearExpr(val)) {
      return true;
    }
  }
  return false;
}

// ============================================================================
// 2. Sound Base-Table Snapshot & WAL Gate Predicate Pushdown
// ============================================================================

interface AliasBinding {
  readonly aliasLower: string;
  readonly aliasOriginal: string;
  readonly schema: string;
  readonly table: string;
  readonly tableKey: string;
  readonly hasColumnAliases: boolean;
  /** Columns a `(SELECT a, b FROM t) AS x` wrapper keeps, matched as `findColumnIndex` does. */
  readonly allowedColumns?: ReadonlyArray<{ name: string }>;
}

/**
 * Extracts sound single-table pushdown predicates for physical base tables in `parsed`.
 *
 * Relational Algebra Soundness Rules:
 * 1. Only pushes down to a physical table `"schema.table"` if it is referenced **at most once**
 *    across the entire query AST (preventing self-join / correlated-subquery filter starvation).
 * 2. Top-level `WHERE` conjuncts only push down to **preserved (non-null-extended)** `FROM` tables
 *    (preventing `LEFT JOIN b ... WHERE b.id IS NULL` anti-join corruption).
 * 3. `LEFT JOIN` / `RIGHT JOIN` `ON`-clause conjuncts referencing *only* the nullable-side
 *    base table (`LEFT JOIN orders o ON o.user_id = u.id AND o.status = 'paid'`) push down
 *    to that nullable table when the opposite side is preserved (`A ⟕_{C(A,B) ∧ P(B)} B ≡ A ⟕_{C(A,B)} σ_{P(B)}(B)`).
 */
export function extractTablePushdownPredicates(options: {
  parsed: ParsedLiveSelect;
  params: readonly unknown[];
  defaultSchema?: string;
  knownRelations?: ReadonlyMap<string, RelationInfo>;
}): Map<string, TablePushdownPredicate> {
  const defaultSchema = options.defaultSchema ?? "public";
  const result = new Map<string, TablePushdownPredicate>();
  const stmt = options.parsed.stmt;

  // Skip root set operations (`UNION` / `INTERSECT` / `EXCEPT`) or empty `FROM`
  if (stmt.op && stmt.op !== "SETOP_NONE") return result;
  if (!stmt.fromClause || stmt.fromClause.length === 0) return result;

  // Count physical base-table occurrences across the entire query AST (including CTEs & subqueries)
  const occurrenceCounts = new Map<string, number>();
  const rootCteNames = new Set<string>();
  if (stmt.withClause?.ctes) {
    for (const cNode of stmt.withClause.ctes) {
      if ("CommonTableExpr" in cNode && cNode.CommonTableExpr?.ctename) {
        rootCteNames.add(cNode.CommonTableExpr.ctename.toLowerCase());
      }
    }
  }
  countPhysicalTableOccurrences(stmt, new Set<string>(), defaultSchema, occurrenceCounts);

  // Collect all aliases in root `FROM`, preserved aliases, and outer-join nullable `ON` candidates
  const allRootAliases = new Map<string, AliasBinding>();
  const preservedAliases = new Set<string>();
  const nullableOnCandidates: Array<{
    binding: AliasBinding;
    onNode: Node;
  }> = [];
  const innerBarrierCandidates: Array<{
    outerBinding: AliasBinding;
    innerBinding: AliasBinding;
    whereNode: Node;
  }> = [];

  let hasUnsupportedRootFrom = false;
  for (const fromItem of stmt.fromClause) {
    const ok = analyzeFromTreeForPushdown(
      fromItem,
      true,
      rootCteNames,
      defaultSchema,
      allRootAliases,
      preservedAliases,
      nullableOnCandidates,
      innerBarrierCandidates
    );
    if (!ok) hasUnsupportedRootFrom = true;
  }

  const singleRootTableBinding =
    !hasUnsupportedRootFrom && allRootAliases.size === 1
      ? [...allRootAliases.values()][0]!
      : null;

  const perTableConjuncts = new Map<
    string,
    { binding: Pick<AliasBinding, "schema" | "table">; conjuncts: Node[] }
  >();

  const addCandidateConjunct = (
    conj: Node,
    allowedAliasLowerSet: ReadonlySet<string>,
    allowUnqualifiedSingleBinding: AliasBinding | null
  ) => {
    if (containsNonLinearExpr(conj)) return;
    const refs = collectColumnRefsInExpr(conj);
    if (refs.length === 0) return;

    let targetBinding: AliasBinding | null = null;
    for (const ref of refs) {
      let resolvedBinding: AliasBinding | null = null;
      if (ref.qualifier) {
        const b = allRootAliases.get(ref.qualifier.toLowerCase());
        if (!b || !allowedAliasLowerSet.has(b.aliasLower)) return;
        resolvedBinding = b;
      } else if (allowUnqualifiedSingleBinding) {
        if (!allowedAliasLowerSet.has(allowUnqualifiedSingleBinding.aliasLower)) {
          return;
        }
        resolvedBinding = allowUnqualifiedSingleBinding;
      } else if (
        !hasUnsupportedRootFrom &&
        options.knownRelations &&
        allRootAliases.size > 1
      ) {
        // Resolve unqualified column only if ALL root tables are known and column exists on strictly one table!
        let matched: AliasBinding | null = null;
        for (const b of allRootAliases.values()) {
          if (b.hasColumnAliases) return;
          const rel = options.knownRelations.get(b.tableKey);
          if (!rel) return;
          if (
            (!b.allowedColumns ||
              findColumnIndex(b.allowedColumns, ref.column) >= 0) &&
            findColumnIndex(rel.columns, ref.column) >= 0
          ) {
            if (matched) return; // Ambiguous across multiple tables
            matched = b;
          }
        }
        if (!matched || !allowedAliasLowerSet.has(matched.aliasLower)) return;
        resolvedBinding = matched;
      } else {
        return;
      }

      if (targetBinding && targetBinding.tableKey !== resolvedBinding.tableKey) {
        return; // References multiple tables -> join condition, cannot push to single base table
      }
      targetBinding = resolvedBinding;
    }

    if (!targetBinding) return;
    if (targetBinding.hasColumnAliases) return;
    if ((occurrenceCounts.get(targetBinding.tableKey) ?? 0) !== 1) return;
    if (targetBinding.allowedColumns) {
      for (const ref of refs) {
        if (findColumnIndex(targetBinding.allowedColumns, ref.column) < 0) {
          return;
        }
      }
    }

    // Verify all referenced columns exist if `knownRelations` already has this table
    const knownRel = options.knownRelations?.get(targetBinding.tableKey);
    if (knownRel) {
      for (const ref of refs) {
        if (findColumnIndex(knownRel.columns, ref.column) < 0) {
          return;
        }
      }
    }

    // Rewrite qualified `alias.col` -> unqualified physical `col` so the AST evaluates cleanly against a 1-table RowLayout
    const normalizedAst = rewriteExprToUnqualifiedTableCols(conj);
    let bucket = perTableConjuncts.get(targetBinding.tableKey);
    if (!bucket) {
      bucket = { binding: targetBinding, conjuncts: [] };
      perTableConjuncts.set(targetBinding.tableKey, bucket);
    }
    bucket.conjuncts.push(normalizedAst);
  };

  // 0. Unconditional inner barrier `SELECT * FROM tbl WHERE <barrier>` predicates
  for (const barrier of innerBarrierCandidates) {
    if ((occurrenceCounts.get(barrier.outerBinding.tableKey) ?? 0) !== 1) continue;
    const knownRel = options.knownRelations?.get(barrier.outerBinding.tableKey);
    for (const conj of splitAndConjuncts(barrier.whereNode)) {
      if (containsNonLinearExpr(conj)) continue;
      const refs = collectColumnRefsInExpr(conj);
      if (refs.length === 0) continue;
      let valid = true;
      for (const ref of refs) {
        if (
          ref.qualifier &&
          ref.qualifier.toLowerCase() !== barrier.innerBinding.aliasLower
        ) {
          valid = false;
          break;
        }
        if (knownRel && findColumnIndex(knownRel.columns, ref.column) < 0) {
          valid = false;
          break;
        }
      }
      if (!valid) continue;
      const normalizedAst = rewriteExprToUnqualifiedTableCols(conj);
      let bucket = perTableConjuncts.get(barrier.outerBinding.tableKey);
      if (!bucket) {
        bucket = { binding: barrier.outerBinding, conjuncts: [] };
        perTableConjuncts.set(barrier.outerBinding.tableKey, bucket);
      }
      bucket.conjuncts.push(normalizedAst);
    }
  }

  // 1. Top-level `WHERE` conjuncts -> preserved non-nullable tables
  if (stmt.whereClause) {
    for (const conj of splitAndConjuncts(stmt.whereClause)) {
      addCandidateConjunct(conj, preservedAliases, singleRootTableBinding);
    }
  }

  // 2. Outer-join `ON` conjuncts -> nullable-side single `RangeVar` table
  for (const cand of nullableOnCandidates) {
    const onlySet = new Set([cand.binding.aliasLower]);
    for (const conj of splitAndConjuncts(cand.onNode)) {
      addCandidateConjunct(conj, onlySet, null);
    }
  }

  // For WHERE fk IN (SELECT id FROM parent WHERE owner = 7 AND ...),
  // partition parent snapshots and WAL by owner too. Require a known local
  // int4 column, since unqualified names in a subquery can refer to outer rows.
  const link = stmt.whereClause && "SubLink" in stmt.whereClause && stmt.whereClause.SubLink;
  const sub = link && link.subLinkType === "ANY_SUBLINK" && !link.operName?.length && link.subselect;
  const inner = sub && "SelectStmt" in sub && sub.SelectStmt;
  const from = inner && inner.fromClause?.length === 1 && inner.fromClause[0];
  const rv = from && "RangeVar" in from && from.RangeVar;
  if (inner && inner.whereClause && rv && !rv.alias?.colnames && !stmt.withClause && !inner.withClause) {
    const tableKey = `${rv.schemaname || defaultSchema}.${rv.relname}`;
    const rel = options.knownRelations?.get(tableKey);
    // FULL supplies unchanged TOAST values on owner moves. A partitioned
    // root cannot promise this for its leaves. Keep correlated plans on
    // their existing path so persisted join inputs stay compatible.
    if (rel && occurrenceCounts.get(tableKey) === 1) {
      const fixedWidth = rel.columns.every(c =>
        !c.dimensions && [16, 20, 21, 23, 2950].includes(c.typeOid));
      const refs = !fixedWidth && rel.replicaIdentity === "f" && rel.relkind !== "p"
        ? collectColumnRefsInExpr(inner) : [];
      const localOnly = refs.length > 0 && refs.every(ref =>
        (!ref.qualifier || ref.qualifier === (rv.alias?.aliasname ?? rv.relname)) &&
        rel.columns.some(c => c.name === ref.column));
      const conjuncts = splitAndConjuncts(inner.whereClause).filter((conj) => {
        const eq = extractSingleColumnEqualityCandidate(conj, options.params);
        if (!eq || typeof eq.rawValue !== "number" || !Number.isInteger(eq.rawValue) ||
            eq.rawValue < -2147483648 || eq.rawValue > 2147483647) return false;
        const refs = collectColumnRefsInExpr(conj);
        if (refs.length !== 1 || refs[0]!.qualifier) return false;
        return rel.columns.some(c => c.name === eq.column && c.typeOid === 23 && !c.dimensions);
      });
      if ((fixedWidth || localOnly) && conjuncts.length) {
        perTableConjuncts.set(tableKey, { binding: rel, conjuncts });
      }
    }
  }

  // Build final `TablePushdownPredicate` per table (deparsing SQL-pushable subset for Postgres snapshot)
  for (const [tableKey, { binding, conjuncts }] of perTableConjuncts) {
    if (conjuncts.length === 0) continue;

    const sqlParts: string[] = [];
    const paramValues: unknown[] = [];
    const equalityCandidates: RawEqualityCandidate[] = [];

    for (const conj of conjuncts) {
      const eqCand = extractSingleColumnEqualityCandidate(conj, options.params);
      if (eqCand) {
        equalityCandidates.push(eqCand);
      }
      const trialParams = [...paramValues];
      const sqlFrag = deparsePushableSqlExpr(conj, options.params, trialParams);
      if (sqlFrag !== null) {
        sqlParts.push(
          sqlFrag.startsWith("(") && sqlFrag.endsWith(")")
            ? sqlFrag
            : `(${sqlFrag})`
        );
        paramValues.length = 0;
        paramValues.push(...trialParams);
      }
    }

    let whereSql: string | undefined;
    let whereParams: Record<string, unknown> | undefined;
    if (sqlParts.length > 0) {
      whereSql = sqlParts.join(" AND ");
      if (paramValues.length > 0) {
        whereParams = {};
        paramValues.forEach((v, idx) => {
          whereParams![String(idx + 1)] =
            typeof v === "bigint" ? v.toString(10) : v;
        });
      }
    }

    result.set(tableKey, {
      schema: binding.schema,
      table: binding.table,
      tableKey,
      astConjuncts: conjuncts,
      equalityCandidates,
      whereSql,
      whereParams,
    });
  }

  return result;
}

/**
 * Compiles a table's pushed-down AST conjuncts into an ultra-fast in-process
 * `(coercedRow: RowData) => boolean` gate predicate once `RelationInfo` is known.
 */
export function compileTableRowGate(
  pushdown: TablePushdownPredicate | undefined,
  relation: RelationInfo,
  params: readonly unknown[]
): CompiledRowGate | null {
  if (!pushdown || pushdown.astConjuncts.length === 0) return null;

  const relCols = relation.columns;
  const colNamesLower = new Set(relCols.map((c) => c.name.toLowerCase()));

  // Filter to conjuncts whose referenced columns all exist on `relation`
  const validConjuncts = pushdown.astConjuncts.filter((conj) => {
    const refs = collectColumnRefsInExpr(conj);
    return refs.every((r) => colNamesLower.has(r.column.toLowerCase()));
  });
  if (validConjuncts.length === 0) return null;

  const slots: ColumnSlot[] = relCols.map((c, idx) => ({
    tableAlias: relation.table,
    name: c.name,
    index: idx,
    typeName: (c.dimensions ?? 0) > 0 ? `${c.typeName}[]` : c.typeName,
    collation: c.collation,
  }));
  const layout = new RowLayout(slots);
  const evalCtx: EvalContext = {
    layout,
    params,
    textOrder: { databaseDefault: relation.defaultCollation },
  };

  return (coercedRow: RowData): boolean => {
    const tuple = new Array<unknown>(relCols.length);
    for (let i = 0; i < relCols.length; i++) {
      const v = getOwn(coercedRow, relCols[i]!.name);
      tuple[i] = v === undefined ? null : v;
    }
    for (let i = 0; i < validConjuncts.length; i++) {
      if (!evalSqlPredicate(validConjuncts[i]!, tuple, evalCtx)) {
        return false;
      }
    }
    return true;
  };
}

// ============================================================================
// AST Traversal & Safe SQL Deparsing Helpers
// ============================================================================

function splitAndConjuncts(node: Node): Node[] {
  if ("BoolExpr" in node && node.BoolExpr?.boolop === "AND_EXPR") {
    const out: Node[] = [];
    for (const arg of node.BoolExpr.args ?? []) {
      out.push(...splitAndConjuncts(arg));
    }
    return out;
  }
  return [node];
}

function extractStaticScalarForEquality(
  node: Node | undefined,
  params: readonly unknown[]
): { ok: true; value: unknown } | { ok: false } {
  if (!node) return { ok: false };
  if ("A_Const" in node && node.A_Const) {
    return { ok: true, value: decodeAConst(node.A_Const) };
  }
  if ("ParamRef" in node && node.ParamRef) {
    const num = node.ParamRef.number ?? 0;
    if (num >= 1 && num <= params.length) {
      return { ok: true, value: params[num - 1] };
    }
  }
  return { ok: false };
}

function extractSimpleColumnName(node: Node | undefined): string | null {
  if (!node || !("ColumnRef" in node) || !node.ColumnRef) return null;
  const fields = node.ColumnRef.fields ?? [];
  if (fields.length === 0) return null;
  const last = fields[fields.length - 1];
  if (!last || "A_Star" in last) return null;
  return extractPgString(last) ?? null;
}

function extractSingleColumnEqualityCandidate(
  conj: Node,
  params: readonly unknown[]
): RawEqualityCandidate | null {
  if (!("A_Expr" in conj) || !conj.A_Expr) return null;
  const ae: A_Expr = conj.A_Expr;
  if ((ae.kind ?? "AEXPR_OP") !== "AEXPR_OP") return null;
  if (extractQualifiedNameLast(ae.name) !== "=") return null;

  const leftCol = extractSimpleColumnName(ae.lexpr);
  const rightCol = extractSimpleColumnName(ae.rexpr);

  let col: string | null = null;
  let valRes: { ok: true; value: unknown } | { ok: false } = { ok: false };

  if (leftCol && !rightCol) {
    col = leftCol;
    valRes = extractStaticScalarForEquality(ae.rexpr, params);
  } else if (rightCol && !leftCol) {
    col = rightCol;
    valRes = extractStaticScalarForEquality(ae.lexpr, params);
  }

  if (!col || !valRes.ok) return null;
  const raw = valRes.value;
  if (raw === null || raw === undefined) return null;
  if (
    typeof raw !== "number" &&
    typeof raw !== "bigint" &&
    typeof raw !== "string" &&
    typeof raw !== "boolean"
  ) {
    return null;
  }
  return { column: col, rawValue: raw };
}

function unwrapSimpleStarTableSubselect(node: Node): {
  rv: RangeVar;
  outerAliasName?: string;
  outerColNames?: Node[];
  innerWhere?: Node;
  projectedColumns?: readonly string[];
} | null {
  if (!("RangeSubselect" in node) || !node.RangeSubselect) return null;
  const rs = node.RangeSubselect;
  if (rs.lateral) return null;
  const sub = rs.subquery;
  if (!sub || !("SelectStmt" in sub) || !sub.SelectStmt) return null;
  const s = sub.SelectStmt;
  if (s.withClause?.ctes && s.withClause.ctes.length > 0) return null;
  if (s.op && s.op !== "SETOP_NONE") return null;
  if (s.distinctClause && s.distinctClause.length > 0) return null;
  if (s.groupClause && s.groupClause.length > 0) return null;
  if (s.havingClause) return null;
  if (s.windowClause && s.windowClause.length > 0) return null;
  if (s.sortClause && s.sortClause.length > 0) return null;
  if (s.limitCount || s.limitOffset) return null;
  if (s.valuesLists && s.valuesLists.length > 0) return null;
  if (!s.fromClause || s.fromClause.length !== 1) return null;
  if (!s.targetList || s.targetList.length === 0) return null;
  const fi = s.fromClause[0]!;
  if (!("RangeVar" in fi) || !fi.RangeVar) return null;
  const rv = fi.RangeVar;
  if (rv.alias?.colnames && rv.alias.colnames.length > 0) return null;

  if (s.targetList.length === 1) {
    const t0 = s.targetList[0]!;
    if (
      "ResTarget" in t0 &&
      t0.ResTarget?.val &&
      !t0.ResTarget.name &&
      "ColumnRef" in t0.ResTarget.val &&
      t0.ResTarget.val.ColumnRef
    ) {
      const fields = t0.ResTarget.val.ColumnRef.fields ?? [];
      if (fields.length === 1 && "A_Star" in fields[0]!) {
        return {
          rv,
          outerAliasName: rs.alias?.aliasname,
          outerColNames: rs.alias?.colnames,
          innerWhere: s.whereClause,
        };
      }
    }
  }

  // Also unwrap RLS column-ceiling barrier subselects (`SELECT "c1", "c2", ... FROM "schema"."table" [WHERE ...]`)
  const innerAliasLower = (rv.alias?.aliasname ?? rv.relname ?? "").toLowerCase();
  const projectedColumns: string[] = [];
  const seenLower = new Set<string>();
  for (const tNode of s.targetList) {
    if (!("ResTarget" in tNode) || !tNode.ResTarget?.val) return null;
    if (tNode.ResTarget.name) return null;
    const val = tNode.ResTarget.val;
    if (!("ColumnRef" in val) || !val.ColumnRef) return null;
    const fields = val.ColumnRef.fields ?? [];
    let colName: string | null = null;
    if (fields.length === 1) {
      if ("A_Star" in fields[0]!) return null;
      colName = extractPgString(fields[0]);
    } else if (fields.length === 2) {
      const qual = extractPgString(fields[0]);
      if (!qual || qual.toLowerCase() !== innerAliasLower) return null;
      if ("A_Star" in fields[1]!) return null;
      colName = extractPgString(fields[1]);
    } else {
      return null;
    }
    if (!colName) return null;
    const low = colName.toLowerCase();
    if (seenLower.has(low)) return null;
    seenLower.add(low);
    projectedColumns.push(colName);
  }

  return {
    rv,
    outerAliasName: rs.alias?.aliasname,
    outerColNames: rs.alias?.colnames,
    innerWhere: s.whereClause,
    projectedColumns,
  };
}

function extractDirectFromAliasLower(node: Node): string | null {
  if ("RangeVar" in node && node.RangeVar) {
    return (node.RangeVar.alias?.aliasname ?? node.RangeVar.relname ?? "").toLowerCase();
  }
  const unwrapped = unwrapSimpleStarTableSubselect(node);
  if (unwrapped) {
    return (
      unwrapped.outerAliasName ??
      unwrapped.rv.alias?.aliasname ??
      unwrapped.rv.relname ??
      ""
    ).toLowerCase();
  }
  return null;
}

function analyzeFromTreeForPushdown(
  node: Node,
  isPreserved: boolean,
  visibleCtes: ReadonlySet<string>,
  defaultSchema: string,
  allAliases: Map<string, AliasBinding>,
  preservedAliases: Set<string>,
  nullableOnCandidates: Array<{ binding: AliasBinding; onNode: Node }>,
  innerBarrierCandidates: Array<{
    outerBinding: AliasBinding;
    innerBinding: AliasBinding;
    whereNode: Node;
  }>
): boolean {
  const unwrapped = unwrapSimpleStarTableSubselect(node);
  if (unwrapped) {
    const rv = unwrapped.rv;
    const relname = rv.relname ?? "";
    if (!rv.schemaname && visibleCtes.has(relname.toLowerCase())) {
      return false;
    }
    const schema = rv.schemaname || defaultSchema;
    const aliasOriginal =
      unwrapped.outerAliasName ?? rv.alias?.aliasname ?? relname;
    const aliasLower = aliasOriginal.toLowerCase();
    if (allAliases.has(aliasLower)) {
      return false;
    }
    const outerBinding: AliasBinding = {
      aliasLower,
      aliasOriginal,
      schema,
      table: relname,
      tableKey: `${schema}.${relname}`,
      hasColumnAliases: Boolean(
        unwrapped.outerColNames && unwrapped.outerColNames.length > 0
      ),
      allowedColumns: unwrapped.projectedColumns
        ? unwrapped.projectedColumns.map((name) => ({ name }))
        : undefined,
    };
    const innerAliasOriginal = rv.alias?.aliasname ?? relname;
    const innerBinding: AliasBinding = {
      aliasLower: innerAliasOriginal.toLowerCase(),
      aliasOriginal: innerAliasOriginal,
      schema,
      table: relname,
      tableKey: `${schema}.${relname}`,
      hasColumnAliases: false,
    };
    allAliases.set(aliasLower, outerBinding);
    if (isPreserved) {
      preservedAliases.add(aliasLower);
    }
    if (unwrapped.innerWhere) {
      innerBarrierCandidates.push({
        outerBinding,
        innerBinding,
        whereNode: unwrapped.innerWhere,
      });
    }
    return true;
  }

  if ("RangeVar" in node && node.RangeVar) {
    const rv = node.RangeVar;
    const relname = rv.relname ?? "";
    if (!rv.schemaname && visibleCtes.has(relname.toLowerCase())) {
      return false; // CTE reference
    }
    const schema = rv.schemaname || defaultSchema;
    const aliasOriginal = rv.alias?.aliasname ?? relname;
    const aliasLower = aliasOriginal.toLowerCase();
    if (allAliases.has(aliasLower)) {
      return false;
    }
    const binding: AliasBinding = {
      aliasLower,
      aliasOriginal,
      schema,
      table: relname,
      tableKey: `${schema}.${relname}`,
      hasColumnAliases: Boolean(rv.alias?.colnames && rv.alias.colnames.length > 0),
    };
    allAliases.set(aliasLower, binding);
    if (isPreserved) {
      preservedAliases.add(aliasLower);
    }
    return true;
  }

  if ("JoinExpr" in node && node.JoinExpr) {
    const j: JoinExpr = node.JoinExpr;
    if (!j.larg || !j.rarg) return false;
    const jt = j.jointype ?? "JOIN_INNER";

    if (jt === "JOIN_INNER") {
      const okL = analyzeFromTreeForPushdown(
        j.larg,
        isPreserved,
        visibleCtes,
        defaultSchema,
        allAliases,
        preservedAliases,
        nullableOnCandidates,
        innerBarrierCandidates
      );
      const okR = analyzeFromTreeForPushdown(
        j.rarg,
        isPreserved,
        visibleCtes,
        defaultSchema,
        allAliases,
        preservedAliases,
        nullableOnCandidates,
        innerBarrierCandidates
      );
      return okL && okR;
    }

    if (jt === "JOIN_LEFT") {
      const okL = analyzeFromTreeForPushdown(
        j.larg,
        isPreserved,
        visibleCtes,
        defaultSchema,
        allAliases,
        preservedAliases,
        nullableOnCandidates,
        innerBarrierCandidates
      );
      const okR = analyzeFromTreeForPushdown(
        j.rarg,
        false,
        visibleCtes,
        defaultSchema,
        allAliases,
        preservedAliases,
        nullableOnCandidates,
        innerBarrierCandidates
      );
      const rAlias = extractDirectFromAliasLower(j.rarg);
      if (isPreserved && j.quals && rAlias) {
        const b = allAliases.get(rAlias);
        if (b) {
          nullableOnCandidates.push({ binding: b, onNode: j.quals });
        }
      }
      return okL && okR;
    }

    if (jt === "JOIN_RIGHT") {
      const okL = analyzeFromTreeForPushdown(
        j.larg,
        false,
        visibleCtes,
        defaultSchema,
        allAliases,
        preservedAliases,
        nullableOnCandidates,
        innerBarrierCandidates
      );
      const okR = analyzeFromTreeForPushdown(
        j.rarg,
        isPreserved,
        visibleCtes,
        defaultSchema,
        allAliases,
        preservedAliases,
        nullableOnCandidates,
        innerBarrierCandidates
      );
      const lAlias = extractDirectFromAliasLower(j.larg);
      if (isPreserved && j.quals && lAlias) {
        const b = allAliases.get(lAlias);
        if (b) {
          nullableOnCandidates.push({ binding: b, onNode: j.quals });
        }
      }
      return okL && okR;
    }

    // `JOIN_FULL`: neither side is preserved
    const okL = analyzeFromTreeForPushdown(
      j.larg,
      false,
      visibleCtes,
      defaultSchema,
      allAliases,
      preservedAliases,
      nullableOnCandidates,
      innerBarrierCandidates
    );
    const okR = analyzeFromTreeForPushdown(
      j.rarg,
      false,
      visibleCtes,
      defaultSchema,
      allAliases,
      preservedAliases,
      nullableOnCandidates,
      innerBarrierCandidates
    );
    return okL && okR;
  }

  return false;
}

function countPhysicalTableOccurrences(
  node: unknown,
  visibleCtes: ReadonlySet<string>,
  defaultSchema: string,
  counts: Map<string, number>
): void {
  if (!node || typeof node !== "object") return;
  if (Array.isArray(node)) {
    for (const item of node) {
      countPhysicalTableOccurrences(item, visibleCtes, defaultSchema, counts);
    }
    return;
  }

  const rec = node as Record<string, unknown>;

  if ("SelectStmt" in rec && rec.SelectStmt) {
    countSelectTableOccurrences(
      rec.SelectStmt as SelectStmt,
      visibleCtes,
      defaultSchema,
      counts
    );
    return;
  }

  if ("RangeVar" in rec && rec.RangeVar) {
    const rv = rec.RangeVar as RangeVar;
    const relname = rv.relname ?? "";
    if (!rv.schemaname && visibleCtes.has(relname.toLowerCase())) {
      return;
    }
    const schema = rv.schemaname || defaultSchema;
    const key = `${schema}.${relname}`;
    counts.set(key, (counts.get(key) ?? 0) + 1);
    return;
  }

  // Distinguish root `SelectStmt` object passed directly vs wrapped `{ SelectStmt: ... }`
  if (
    "targetList" in rec ||
    "fromClause" in rec ||
    "withClause" in rec ||
    "op" in rec ||
    "valuesLists" in rec
  ) {
    countSelectTableOccurrences(
      rec as unknown as SelectStmt,
      visibleCtes,
      defaultSchema,
      counts
    );
    return;
  }

  for (const val of Object.values(rec)) {
    if (val && typeof val === "object") {
      countPhysicalTableOccurrences(val, visibleCtes, defaultSchema, counts);
    }
  }
}

function countSelectTableOccurrences(
  stmt: SelectStmt,
  visibleCtes: ReadonlySet<string>,
  defaultSchema: string,
  counts: Map<string, number>
): void {
  const nextCtes = new Set(visibleCtes);
  if (stmt.withClause?.ctes) {
    const isRec = Boolean(stmt.withClause.recursive);
    for (const cNode of stmt.withClause.ctes) {
      if (!("CommonTableExpr" in cNode) || !cNode.CommonTableExpr) continue;
      const cte = cNode.CommonTableExpr;
      const name = (cte.ctename ?? "").toLowerCase();
      if (isRec && name) nextCtes.add(name);
      if (cte.ctequery) {
        countPhysicalTableOccurrences(cte.ctequery, nextCtes, defaultSchema, counts);
      }
      if (name) nextCtes.add(name);
    }
  }

  for (const [k, val] of Object.entries(stmt)) {
    if (k === "withClause") continue;
    if (val && typeof val === "object") {
      countPhysicalTableOccurrences(val, nextCtes, defaultSchema, counts);
    }
  }
}

function collectColumnRefsInExpr(
  node: unknown
): Array<{ qualifier?: string; column: string }> {
  const out: Array<{ qualifier?: string; column: string }> = [];
  let aborted = false;

  function walk(curr: unknown): void {
    if (aborted || !curr || typeof curr !== "object") return;
    if (Array.isArray(curr)) {
      for (const item of curr) walk(item);
      return;
    }
    const rec = curr as Record<string, unknown>;
    if ("ColumnRef" in rec && rec.ColumnRef) {
      const cr = rec.ColumnRef as ColumnRef;
      const fields = cr.fields ?? [];
      if (fields.length === 1) {
        const col = extractPgString(fields[0]);
        if (!col) {
          aborted = true;
          return;
        }
        out.push({ column: col });
      } else if (fields.length >= 2) {
        const qual = extractPgString(fields[fields.length - 2]);
        const col = extractPgString(fields[fields.length - 1]);
        if (!qual || !col) {
          aborted = true;
          return;
        }
        out.push({ qualifier: qual, column: col });
      } else {
        aborted = true;
      }
      return;
    }
    for (const val of Object.values(rec)) {
      if (val && typeof val === "object") walk(val);
    }
  }

  walk(node);
  return aborted ? [] : out;
}

function rewriteExprToUnqualifiedTableCols(node: Node): Node {
  return cloneRewritingColumnRefs(node) as Node;
}

function cloneRewritingColumnRefs(curr: unknown): unknown {
  if (!curr || typeof curr !== "object") return curr;
  if (Array.isArray(curr)) {
    return curr.map(cloneRewritingColumnRefs);
  }
  const rec = curr as Record<string, unknown>;
  if ("ColumnRef" in rec && rec.ColumnRef) {
    const cr = rec.ColumnRef as ColumnRef;
    const fields = cr.fields ?? [];
    if (fields.length >= 2) {
      const lastField = fields[fields.length - 1]!;
      return {
        ColumnRef: {
          fields: [lastField],
        },
      };
    }
    return curr;
  }
  const copy: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(rec)) {
    setOwn(copy, k, v && typeof v === "object" ? cloneRewritingColumnRefs(v) : v);
  }
  return copy;
}

const SAFE_PUSHABLE_OPS = new Set([
  "=",
  "<>",
  "!=",
  "<",
  "<=",
  ">",
  ">=",
  "+",
  "-",
  "*",
  "||",
  "~",
  "~*",
  "!~",
  "!~*",
]);

const SAFE_PUSHABLE_CAST_TYPES = new Set([
  "int2",
  "int4",
  "int8",
  "smallint",
  "integer",
  "bigint",
  "float4",
  "float8",
  "numeric",
  "decimal",
  "text",
  "varchar",
  "bpchar",
  "bool",
  "boolean",
  "uuid",
  "date",
  "timestamp",
  "timestamptz",
]);

const SAFE_PUSHABLE_FUNCS = new Set([
  "lower",
  "upper",
  "trim",
  "btrim",
  "ltrim",
  "rtrim",
  "length",
  "char_length",
  "character_length",
  "abs",
  "coalesce",
  "nullif",
]);

function quotePgIdent(ident: string): string {
  return `"${ident.replace(/"/g, '""')}"`;
}

function quotePgLiteral(s: string): string {
  return `'${s.replace(/'/g, "''")}'`;
}

function deparsePushableSqlExpr(
  node: Node | undefined,
  queryParams: readonly unknown[],
  outParams: unknown[]
): string | null {
  if (!node) return null;

  if ("ColumnRef" in node && node.ColumnRef) {
    const fields = node.ColumnRef.fields ?? [];
    const col = extractPgString(fields[fields.length - 1]);
    if (!col) return null;
    return quotePgIdent(col);
  }

  if ("ParamRef" in node && node.ParamRef) {
    const num = node.ParamRef.number ?? 0;
    if (num < 1 || num > queryParams.length) return null;
    const val = queryParams[num - 1];
    // Reject object/array bind params from raw SQL pushdown if ambiguous without explicit PG cast
    if (val !== null && typeof val === "object" && !(val instanceof Date)) {
      return null;
    }
    const serialized = val instanceof Date ? val.toISOString() : val;
    if (serialized === null || serialized === undefined) {
      return "NULL";
    }
    outParams.push(serialized);
    return `$${outParams.length}`;
  }

  if ("A_Const" in node && node.A_Const) {
    // A decimal constant goes to Postgres as written: a double would lose its digits.
    const rawDecimal = (node.A_Const as { fval?: { fval?: string } }).fval?.fval;
    if (typeof rawDecimal === "string" && /^-?[0-9.]+(?:[eE][+-]?[0-9]+)?$/.test(rawDecimal)) {
      // In brackets when negative, so that a cast or operator written after it applies to the
      // negative constant, as it did in the query.
      return rawDecimal.startsWith("-") ? `(${rawDecimal})` : rawDecimal;
    }
    const val = decodeAConst(node.A_Const);
    if (val === null || val === undefined) return "NULL";
    if ((node.A_Const as { bsval?: unknown }).bsval !== undefined && typeof val === "string") {
      // A bit string constant stays one: as a quoted literal it would be read as whatever
      // stands beside it.
      return `B'${val}'`;
    }
    if (typeof val === "boolean") return val ? "TRUE" : "FALSE";
    if (typeof val === "number") {
      if (!Number.isFinite(val)) return null;
      return String(val);
    }
    if (typeof val === "bigint") {
      return val.toString(10);
    }
    if (typeof val === "string") {
      // Avoid `$digits` inside SQL literals because `buildOrderedParamList` regex-scans `$(\d+)`!
      if (/\$\d/.test(val)) {
        outParams.push(val);
        return `$${outParams.length}`;
      }
      return quotePgLiteral(val);
    }
    return null;
  }

  if ("BoolExpr" in node && node.BoolExpr) {
    const be: BoolExpr = node.BoolExpr;
    const args = be.args ?? [];
    if (be.boolop === "NOT_EXPR") {
      if (args.length !== 1) return null;
      const inner = deparsePushableSqlExpr(args[0], queryParams, outParams);
      return inner !== null ? `NOT (${inner})` : null;
    }
    if (be.boolop === "AND_EXPR" || be.boolop === "OR_EXPR") {
      if (args.length === 0) return null;
      const joiner = be.boolop === "AND_EXPR" ? " AND " : " OR ";
      const parts: string[] = [];
      for (const a of args) {
        const s = deparsePushableSqlExpr(a, queryParams, outParams);
        if (s === null) return null;
        parts.push(`(${s})`);
      }
      return parts.join(joiner);
    }
    return null;
  }

  if ("NullTest" in node && node.NullTest) {
    const nt: NullTest = node.NullTest;
    if (nt.argisrow) return null;
    const inner = deparsePushableSqlExpr(nt.arg, queryParams, outParams);
    if (inner === null) return null;
    return nt.nulltesttype === "IS_NOT_NULL"
      ? `${inner} IS NOT NULL`
      : `${inner} IS NULL`;
  }

  if ("BooleanTest" in node && node.BooleanTest) {
    const bt: BooleanTest = node.BooleanTest;
    const inner = deparsePushableSqlExpr(bt.arg, queryParams, outParams);
    if (inner === null) return null;
    switch (bt.booltesttype) {
      case "IS_TRUE":
        return `${inner} IS TRUE`;
      case "IS_NOT_TRUE":
        return `${inner} IS NOT TRUE`;
      case "IS_FALSE":
        return `${inner} IS FALSE`;
      case "IS_NOT_FALSE":
        return `${inner} IS NOT FALSE`;
      case "IS_UNKNOWN":
        return `${inner} IS UNKNOWN`;
      case "IS_NOT_UNKNOWN":
        return `${inner} IS NOT UNKNOWN`;
      default:
        return null;
    }
  }

  if ("TypeCast" in node && node.TypeCast) {
    const tc: TypeCast = node.TypeCast;
    if (tc.typeName?.arrayBounds && tc.typeName.arrayBounds.length > 0) {
      return null;
    }
    const tName = extractQualifiedNameLast(tc.typeName?.names)?.toLowerCase();
    if (!tName || !SAFE_PUSHABLE_CAST_TYPES.has(tName)) return null;
    const inner = deparsePushableSqlExpr(tc.arg, queryParams, outParams);
    if (inner === null) return null;
    // `numeric(8,0)` rounds and `varchar(3)` cuts: without its modifiers the cast is another
    // cast, and Postgres would keep other rows than the engine does. The parser has already
    // written `char` as `bpchar(1)`, so `bpchar` goes out under its own name.
    const typmods: number[] = [];
    for (const mod of tc.typeName?.typmods ?? []) {
      const ival = "A_Const" in mod ? (mod.A_Const as { ival?: { ival?: number } } | undefined)?.ival : undefined;
      if (!ival) return null;
      typmods.push(ival.ival ?? 0);
    }
    const pgType = tName === "int4" ? "integer" : tName === "int8" ? "bigint" : tName === "int2" ? "smallint" : tName;
    return `(${inner})::${pgType}${typmods.length > 0 ? `(${typmods.join(",")})` : ""}`;
  }

  if ("CoalesceExpr" in node && node.CoalesceExpr) {
    const ce: CoalesceExpr = node.CoalesceExpr;
    const parts: string[] = [];
    for (const a of ce.args ?? []) {
      const s = deparsePushableSqlExpr(a, queryParams, outParams);
      if (s === null) return null;
      parts.push(s);
    }
    return parts.length > 0 ? `COALESCE(${parts.join(", ")})` : null;
  }

  if ("MinMaxExpr" in node && node.MinMaxExpr) {
    const mm: MinMaxExpr = node.MinMaxExpr;
    const parts: string[] = [];
    for (const a of mm.args ?? []) {
      const s = deparsePushableSqlExpr(a, queryParams, outParams);
      if (s === null) return null;
      parts.push(s);
    }
    if (parts.length === 0) return null;
    const fn = mm.op === "IS_LEAST" ? "LEAST" : "GREATEST";
    return `${fn}(${parts.join(", ")})`;
  }

  if ("FuncCall" in node && node.FuncCall) {
    const fc: FuncCall = node.FuncCall;
    if (fc.agg_distinct || fc.agg_star || fc.agg_filter || fc.over || fc.func_variadic) {
      return null;
    }
    const fn = extractQualifiedNameLast(fc.funcname)?.toLowerCase();
    if (!fn || !SAFE_PUSHABLE_FUNCS.has(fn)) return null;
    const parts: string[] = [];
    for (const a of fc.args ?? []) {
      const s = deparsePushableSqlExpr(a, queryParams, outParams);
      if (s === null) return null;
      parts.push(s);
    }
    return `${fn}(${parts.join(", ")})`;
  }

  if ("A_Expr" in node && node.A_Expr) {
    const ae: A_Expr = node.A_Expr;
    const kind = ae.kind ?? "AEXPR_OP";
    const opName = extractQualifiedNameLast(ae.name) ?? "";

    if (kind === "AEXPR_OP") {
      if (!ae.lexpr && ae.rexpr && (opName === "-" || opName === "+")) {
        const r = deparsePushableSqlExpr(ae.rexpr, queryParams, outParams);
        return r !== null ? `${opName}(${r})` : null;
      }
      if (!SAFE_PUSHABLE_OPS.has(opName)) return null;
      const l = deparsePushableSqlExpr(ae.lexpr, queryParams, outParams);
      const r = deparsePushableSqlExpr(ae.rexpr, queryParams, outParams);
      if (l === null || r === null) return null;
      const sqlOp = opName === "!=" ? "<>" : opName;
      return `(${l} ${sqlOp} ${r})`;
    }

    if (kind === "AEXPR_DISTINCT" || kind === "AEXPR_NOT_DISTINCT") {
      const l = deparsePushableSqlExpr(ae.lexpr, queryParams, outParams);
      const r = deparsePushableSqlExpr(ae.rexpr, queryParams, outParams);
      if (l === null || r === null) return null;
      return kind === "AEXPR_NOT_DISTINCT"
        ? `(${l} IS NOT DISTINCT FROM ${r})`
        : `(${l} IS DISTINCT FROM ${r})`;
    }

    if (kind === "AEXPR_LIKE" || kind === "AEXPR_ILIKE") {
      const l = deparsePushableSqlExpr(ae.lexpr, queryParams, outParams);
      const r = deparsePushableSqlExpr(ae.rexpr, queryParams, outParams);
      if (l === null || r === null) return null;
      const isNot = opName.startsWith("!");
      const kw =
        kind === "AEXPR_ILIKE"
          ? isNot
            ? "NOT ILIKE"
            : "ILIKE"
          : isNot
            ? "NOT LIKE"
            : "LIKE";
      return `(${l} ${kw} ${r})`;
    }

    if (kind === "AEXPR_IN") {
      const l = deparsePushableSqlExpr(ae.lexpr, queryParams, outParams);
      if (l === null || !ae.rexpr || !("List" in ae.rexpr) || !ae.rexpr.List) {
        return null;
      }
      const items = ae.rexpr.List.items ?? [];
      if (items.length === 0) return null;
      const parts: string[] = [];
      for (const item of items) {
        const s = deparsePushableSqlExpr(item, queryParams, outParams);
        if (s === null) return null;
        parts.push(s);
      }
      const kw = opName === "<>" ? "NOT IN" : "IN";
      return `(${l} ${kw} (${parts.join(", ")}))`;
    }

    if (kind === "AEXPR_BETWEEN" || kind === "AEXPR_NOT_BETWEEN") {
      const l = deparsePushableSqlExpr(ae.lexpr, queryParams, outParams);
      if (l === null || !ae.rexpr || !("List" in ae.rexpr) || !ae.rexpr.List) {
        return null;
      }
      const items = ae.rexpr.List.items ?? [];
      if (items.length !== 2) return null;
      const lo = deparsePushableSqlExpr(items[0], queryParams, outParams);
      const hi = deparsePushableSqlExpr(items[1], queryParams, outParams);
      if (lo === null || hi === null) return null;
      const kw = kind === "AEXPR_NOT_BETWEEN" ? "NOT BETWEEN" : "BETWEEN";
      return `(${l} ${kw} ${lo} AND ${hi})`;
    }

    if (
      kind === "AEXPR_OP_ANY" &&
      opName === "=" &&
      ae.rexpr &&
      "ParamRef" in ae.rexpr &&
      ae.rexpr.ParamRef
    ) {
      const l = deparsePushableSqlExpr(ae.lexpr, queryParams, outParams);
      if (l === null) return null;
      const num = ae.rexpr.ParamRef.number ?? 0;
      if (num < 1 || num > queryParams.length) return null;
      const arr = queryParams[num - 1];
      if (!Array.isArray(arr) || arr.length > 256) return null;
      if (arr.length === 0) return "FALSE";
      const placeholders: string[] = [];
      for (const elem of arr) {
        if (
          typeof elem !== "string" &&
          typeof elem !== "number" &&
          typeof elem !== "bigint" &&
          typeof elem !== "boolean"
        ) {
          return null;
        }
        if (typeof elem === "number" && !Number.isFinite(elem)) return null;
        outParams.push(typeof elem === "bigint" ? elem.toString(10) : elem);
        placeholders.push(`$${outParams.length}`);
      }
      return `(${l} IN (${placeholders.join(", ")}))`;
    }
  }

  return null;
}
