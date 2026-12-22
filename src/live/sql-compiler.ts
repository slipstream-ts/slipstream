/**
 * Arbitrary PostgreSQL `SELECT` -> `@tanstack/db-ivm` (`D2`) Incremental View Maintenance Compiler.
 *
 * Supports:
 * - Multi-table `INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`, `NATURAL`, and `USING (...)` joins
 *   (equijoin hash-indexed with SQL `NULL != NULL` isolation + exact DBSP outer-anti-join
 *   decomposition for general non-equi `ON` conditions)
 * - Derived tables `FROM (SELECT ...)` and correlated `LATERAL (SELECT ...)` joins
 * - `VALUES (...)` tables, empty-`FROM` scalar queries (`SELECT 1 + 1`), and `generate_series` / `unnest`
 * - Common Table Expressions (`WITH` and incremental fixed-point `WITH RECURSIVE`)
 * - Neumann-Kemper Domain Decorrelation for arbitrary correlated & uncorrelated subqueries
 *   (`EXISTS`, `IN`, `ANY`/`SOME`, `ALL`, scalar `(SELECT ...)`, `ARRAY(SELECT ...)`) in
 *   `WHERE`, `SELECT`, `HAVING`, `JOIN ON`, `GROUP BY`, `ORDER BY`, `CASE`, `OR`/`NOT`,
 *   nested to arbitrary depth
 * - `GROUP BY` (expressions, aliases, ordinals, and Kim's empty-group `COUNT(*)` preservation
 *   for ungrouped global aggregates), `HAVING`, `FILTER (WHERE ...)`, `DISTINCT` aggregates,
 *   and arbitrary arithmetic/expressions over aggregates
 * - Window functions (`OVER (PARTITION BY ... ORDER BY ... ROWS/RANGE ...)`)
 * - `SELECT DISTINCT` and `SELECT DISTINCT ON (...)`
 * - All 6 SQL set operations (`UNION`, `UNION ALL`, `INTERSECT`, `INTERSECT ALL`, `EXCEPT`, `EXCEPT ALL`)
 * - `ORDER BY` (aliases, ordinals, and unprojected `FROM` expressions, `ASC`/`DESC`, `NULLS FIRST`/`LAST`),
 *   `LIMIT`, and `OFFSET`
 */

import { createHash } from "node:crypto";
import {
  D2,
  MultiSet,
  concat,
  consolidate,
  distinct,
  filter,
  map,
  output,
  reduce,
  type IStreamBuilder,
  type KeyValue,
  type PipedOperator,
  type RootStreamBuilder,
} from "@tanstack/db-ivm";
import type {
  CommonTableExpr,
  FuncCall,
  JoinExpr,
  Node,
  RangeFunction,
  RangeSubselect,
  RangeVar,
  SelectStmt,
  SubLink,
  WindowDef,
} from "libpg-query";
import { canonicalTupleKey, hashLiveRowKeyShort, normalizeOutputValue } from "./row-output.ts";
import type { RelationInfo, RowData } from "../types.ts";
import { getOwn, setOwn } from "../own-keys.ts";
import { chargeEvalSteps } from "./eval-limits.ts";
import {
  decodeAConst,
  extractPgString,
  extractQualifiedNameLast,
  extractStringList,
  inferTargetColumnName,
  LiveSqlValidationError,
  parseLiveSelectSync,
} from "./pg-ast.ts";
import {
  buildTupleSortComparator,
  canonicalValueKey,
  shallowEqualRows,
  EMPTY_ARRAY_SUBLINK,
  EMPTY_EXISTS_SUBLINK,
  EMPTY_SCALAR_SUBLINK,
  EMPTY_SET_SUBLINK,
  evalOutputExpr,
  arrayStringKind,
  resolvedStringKind,
  stringKindOf,
  type StringKind,
  evalSqlExpr,
  isBpcharTypeName,
  applyPadShape,
  padShapeOf,
  agreedBranchShape,
  type PadShape,
  recordSubLinkCorrelation,
  recordSubLinkOutputKinds,
  recordSubLinkOutputShape,
  aggregateResultPadShape,
  aggregateResultStringType,
  evalSqlPredicate,
  evaluateAggregateCall,
  evaluateWindowCallForPartition,
  isAggregateFuncCall,
  isWindowFuncCall,
  RowLayout,
  sqlCompareTotalOrder,
  SqlRowTuple,
  type ColumnSlot,
  type EvalContext,
  type SublinkRuntimeValue,
  type TupleValues,
  type WeightedRowEntry,
} from "./sql-evaluator.ts";
import { trimBpcharText, trimBpcharValue } from "../where/typing.ts";
import { checkTemporalConstants } from "./temporal-constants.ts";
import {
  createBoundedInMemoryJoinOperator,
  createSqliteAlgebraicGroupByOperator,
  createSqliteDistinctOperator,
  createSqliteExistsSummaryOperator,
  createSqliteJoinOperator,
  createSqliteReduceOperator,
  createSqliteSharedRightJoinOperator,
  createSqliteTopKOperator,
  tryBuildAlgebraicAggSpecs,
  type AlgebraicAggSpec,
  type DeltaBucket,
  type JoinMode,
  type SqliteIvmStateStore,
} from "./sqlite-ivm-store.ts";
import { encodeRowSortKey, type SortKeyColumn } from "./sort-key.ts";
import type { TablePushdownPredicate } from "./predicate-pushdown.ts";

function unwrapSelectStmt(node: Node | undefined): SelectStmt | undefined {
  if (node && "SelectStmt" in node && node.SelectStmt) {
    return node.SelectStmt;
  }
  return undefined;
}

export interface TableSchemaCatalog {
  getRelation(schema: string, table: string): RelationInfo | undefined;
}

export interface CompiledColumnMeta {
  readonly name: string;
  readonly typeName: string;
}

export interface OutputRowDelta {
  readonly row: RowData;
  readonly rowKey: string;
  /** Semantic group/PK identity key when deterministic (enables `update` instead of `delete`+`insert`). */
  readonly semanticKey?: string;
  readonly multiplicityDelta: number;
}

export interface SqliteCircuitStateBinding {
  readonly store: SqliteIvmStateStore;
  readonly handle: string;
  /** When `true`, reattaches to persisted SQLite operator state without re-seeding `unitInput`. */
  readonly rehydrateExistingState?: boolean;
  /** Restore the same membership operator layout even for pre-indexed queries. */
  readonly persistedPlanSignature?: string;
  /**
   * When `true` (managed by `LiveQueryManager`), parameter-free single-table equijoin right-hand
   * sides share one physical SQLite B-tree (`sharedHandle`) and reverse active-key subscriber map
   * across all tenant queries!
   */
  readonly enableSharedRightJoin?: boolean;
  /** Optional pushed-down base-table predicates so shared join handles incorporate static `WHERE` gates. */
  readonly pushdowns?: ReadonlyMap<string, TablePushdownPredicate>;
}

export interface SharedRightTableDescriptor {
  readonly tableKey: string;
  readonly sharedHandle: string;
  readonly relation: RelationInfo;
  /**
   * Maps a coerced `RowData` (after any `TableFence.rowGate`) through right-side `ON` pre-filters
   * and equijoin key evaluation into `[joinKey, ["0", tuple]]` (or `null` if filtered out / non-matching `NULL` key).
   */
  mapCoercedRowToJoinItem(
    coercedRow: RowData
  ): KeyValue<string, [string, TupleValues]> | null;
}

export type ExternalSharedDeltaMap = ReadonlyMap<
  string,
  ReadonlyMap<string, DeltaBucket<string, [string, TupleValues]>>
>;

export interface IncrementalChangeOp {
  readonly operation: "insert" | "update" | "delete";
  readonly key: string;
  readonly value: RowData;
  readonly oldValue?: RowData;
  /** The row's place in a top-level `ORDER BY` (`headers.sort_key`); on inserts and updates of ordered circuits. */
  readonly sortKey?: string;
}

/** One row of the current result, as `getKeyedOutput` returns it. */
export interface KeyedOutputRow {
  readonly row: RowData;
  /** Present when the circuit has a top-level `ORDER BY`. */
  readonly sortKey?: string;
  /**
   * The row's tuple entered the result in the step whose incremental diff was refused
   * (`tryConsumeIncrementalOps` returned `null`), so its sort key may differ from the one
   * that was sent for this key before, even when its visible columns are the same.
   */
  readonly entered?: boolean;
}

/** Running work-budget totals of a compiled circuit. */
export interface LiveCircuitAccounting {
  outputRows: number;
  stateUnits: number;
}

export interface CompiledLiveSqlCircuit {
  readonly sql: string;
  readonly graph: D2;
  readonly columns: readonly CompiledColumnMeta[];
  readonly hasOrderBy: boolean;
  /** Deterministic stateful operator signature for zero-resnapshot restart compatibility checks. */
  readonly planSignature: string;
  /** `true` when any `GROUP BY` / global aggregate uses `O(log U)` B-tree `min` or `max`. */
  readonly usesAlgebraicExtrema: boolean;
  /** `true` when any `ORDER BY ... LIMIT/OFFSET` operator uses `ivm_topk_entries` sort keys. */
  readonly usesTopK: boolean;
  /** Parameter-free right-hand equijoin tables managed via cross-query shared SQLite B-trees. */
  readonly sharedRightTables: ReadonlyMap<string, SharedRightTableDescriptor>;
  /** Work-budget totals that SQLite does not hold, saved before a WAL apply. */
  saveAccounting(): LiveCircuitAccounting;
  /** Puts saved totals back after the store transaction of an apply rolled back (#130). */
  restoreAccounting(saved: LiveCircuitAccounting): void;
  /** Push base-table row deltas (`+1` for insert, `-1` for delete) and step the IVM graph. */
  pushTableDeltas(
    deltasByTableKey: ReadonlyMap<string, Array<[RowData, number]>>,
    externalSharedDeltas?: ExternalSharedDeltaMap
  ): void;
  /** Returns the current materialized SQL result rows (in `ORDER BY` order if specified, with bag duplicates preserved). */
  getOrderedRows(): RowData[];
  /**
   * The current keyed rows (`ChangeMessage.key -> row`) in result order, for diffing into
   * `ShapeLogStore`, each with its sort key when the circuit has a top-level `ORDER BY`.
   * Reads and sorts the whole result: for the first snapshot and for the full diff after
   * `tryConsumeIncrementalOps` returned `null`, not for every change.
   */
  getKeyedOutput(): Map<string, KeyedOutputRow>;
  /**
   * Computes `O(|Δout|)` incremental `insert`/`update`/`delete` operations for the latest
   * `pushTableDeltas` batch via point lookups (`getPrevRow`) without scanning all output rows.
   * With a top-level `ORDER BY` every insert and update carries the row's `sortKey`, and a
   * row whose sort key changed is an update even when its visible columns did not (#304).
   * Returns `null` when a semantic-key collision requires full diffing.
   */
  tryConsumeIncrementalOps(
    getPrevRow: (key: string) => RowData | undefined
  ): IncrementalChangeOp[] | null;
}

/** Interns computed tuples by canonical key so unchanged rows keep `===` reference identity inside `reduce`. */
class TupleInterner<T> {
  private readonly pool = new Map<string, { val: T; mark: number }>();
  private epoch = 0;

  public beginPass(): number {
    this.epoch++;
    return this.epoch;
  }

  public intern(key: string, val: T, mark: number): T {
    const existing = this.pool.get(key);
    if (existing) {
      existing.mark = mark;
      return existing.val;
    }
    this.pool.set(key, { val, mark });
    return val;
  }

  public sweep(mark: number): void {
    if (this.pool.size > 4096) {
      for (const [k, v] of this.pool) {
        if (v.mark < mark) this.pool.delete(k);
      }
    }
  }
}

/** Stream keyed by `corrKey` (`"0"` at root scope, or canonical correlation tuple key inside correlated scopes). */
type ScopedStream = IStreamBuilder<KeyValue<string, TupleValues>>;

interface DomainContext {
  /** Stream of distinct correlation tuples `[corrKey, corrValues]`. */
  readonly stream: ScopedStream;
  /** Parent `RowLayout` chain representing enclosing query scopes. */
  readonly outerLayout: RowLayout;
  /** Ordered list of outer correlation keys `"${depthFromChild}:${slotIdx}"` matching `corrValues[0..C-1]`. */
  readonly corrKeys: readonly string[];
}

interface CompiledRelation {
  readonly stream: ScopedStream;
  readonly layout: RowLayout;
  /** Maps `"${depthFromThisLayout}:${slotIdx}"` -> local slot index inside `tuple`. */
  readonly outerSlotMap: ReadonlyMap<string, number>;
  readonly outputColumns: readonly CompiledColumnMeta[];
  /**
   * For output columns that are rows with char(n) fields: how a set-operation key reads the
   * value (those fields without their padding, see bpcharKeyNormalizer).
   */
  readonly rowKeyNormalizers?: ReadonlyArray<((v: unknown) => unknown) | undefined>;
  /** The pad shapes behind rowKeyNormalizers (rows with char(n) fields), per output column. */
  readonly rowPadShapes?: ReadonlyArray<PadShape | undefined>;
  /**
   * Output columns that are an untyped literal or NULL (typed "text" in outputColumns): in a set
   * operation they take the other branch's type, as in Postgres ('x' UNION 'a'::char(3) is char).
   */
  readonly untypedOutputs?: readonly boolean[];
  /** Optional indices inside `tuple` that uniquely identify a semantic group/PK row (when multiplicity is 1). */
  readonly semanticKeyIndices?: readonly number[];
  /**
   * Optional comparator over projected `TupleValues` when top-level `ORDER BY` is active.
   * It marks the relation as ordered; the output itself is ordered by `outputSortKey`.
   */
  readonly outputComparator?: (a: TupleValues, b: TupleValues) => number;
  /**
   * Set together with `outputComparator`: a string that orders output tuples, sent to
   * clients as `headers.sort_key` (#304) and used for the order of the output. For values
   * of one type it orders the way the comparator does.
   */
  readonly outputSortKey?: (tuple: TupleValues) => string;
  /** Present when this relation is an unaliased-column root scan of a single physical base table. */
  readonly directBaseTable?: {
    readonly tableKey: string;
    readonly relation: RelationInfo;
  };
}

interface CompiledCteEntry {
  readonly name: string;
  readonly colAliases?: readonly string[];
  readonly stmt: SelectStmt;
  /** Cached compiled relation when uncorrelated. */
  uncorrelated?: CompiledRelation;
}

interface OperatorBackend {
  opJoin<K, V1, V2>(
    other: IStreamBuilder<KeyValue<K, V2>>,
    mode: JoinMode
  ): PipedOperator<
    KeyValue<K, V1>,
    KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>
  >;
  opReduce<K, V1, V2>(
    fn: (values: Array<[V1, number]>) => Array<[V2, number]>
  ): PipedOperator<KeyValue<K, V1>, KeyValue<K, V2>>;
  /**
   * `rep`, when given, names each payload's printed form: equal keys whose payloads print
   * differently (char(n) values differing only in padding) keep a surviving form on deletes.
   */
  opDistinct<K, V>(
    by: (item: KeyValue<K, V>) => unknown,
    rep?: (payload: V) => string
  ): PipedOperator<KeyValue<K, V>, KeyValue<number, V>>;
  opTopK(
    sortNodes: readonly Node[],
    limitNode: Node | undefined,
    offsetNode: Node | undefined,
    evalCtx: EvalContext
  ): PipedOperator<
    KeyValue<string, TupleValues>,
    KeyValue<string, TupleValues>
  >;
  opExistsSummary?(): PipedOperator<
    KeyValue<string, TupleValues>,
    KeyValue<string, SublinkRuntimeValue>
  >;
  opAlgebraicGroupBy?(options: {
    specs: readonly AlgebraicAggSpec[];
    groupExprs: readonly Node[];
    corrIndicesInInput: readonly number[];
    preGroupCtx: EvalContext;
    domainStream?: ScopedStream;
  }): PipedOperator<
    KeyValue<string, TupleValues>,
    KeyValue<string, TupleValues>
  >;
  opSharedRightJoin?(
    sharedRightHandle: string,
    other: IStreamBuilder<KeyValue<string, [string, TupleValues]>>,
    mode: "inner" | "left"
  ): PipedOperator<
    KeyValue<string, [string, TupleValues]>,
    KeyValue<
      string,
      | [[string, TupleValues], [string, TupleValues]]
      | [[string, TupleValues], null]
      | [null, [string, TupleValues]]
    >
  >;
}

/**
 * In-memory DISTINCT whose equal keys can print differently (char(n) values differing only in
 * padding): shows the payload with the lowest printed form among the key's rows, so the output
 * follows a surviving form when the shown one's rows are deleted (#309).
 */
function createInMemoryRepDistinctOperator<K, V>(
  by: (item: KeyValue<K, V>) => unknown,
  rep: (payload: V) => string
): PipedOperator<KeyValue<K, V>, KeyValue<number, V>> {
  return (stream) =>
    stream.pipe(
      map((item: KeyValue<K, V>) => {
        const id = by(item);
        return [typeof id === "string" ? id : JSON.stringify(id), item[1]] as KeyValue<string, V>;
      }),
      reduce((values: Array<[V, number]>) => {
        let best: V | undefined;
        let bestRep: string | undefined;
        for (const [v, n] of values) {
          if (n <= 0) continue;
          const r = rep(v);
          if (bestRep === undefined || r < bestRep) {
            best = v;
            bestRep = r;
          }
        }
        return bestRep === undefined ? [] : [[best as V, 1]];
      }),
      map(([, v]: KeyValue<string, V>) => [0, v] as KeyValue<number, V>)
    );
}

function createInMemoryTopKOperator(
  sortNodes: readonly Node[],
  limitNode: Node | undefined,
  offsetNode: Node | undefined,
  evalCtx: EvalContext
): PipedOperator<KeyValue<string, TupleValues>, KeyValue<string, TupleValues>> {
  const sortCmp =
    sortNodes.length > 0 ? buildTupleSortComparator(sortNodes, evalCtx) : null;
  const interner = new TupleInterner<TupleValues>();

  return reduce((entries: Array<[TupleValues, number]>) => {
    const expanded: TupleValues[] = [];
    for (const [tuple, mult] of entries) {
      if (mult <= 0) continue;
      for (let c = 0; c < mult; c++) {
        expanded.push(tuple);
      }
    }
    if (expanded.length === 0) return [];

    const sampleTuple = expanded[0]!;
    const limitRaw = limitNode
      ? evalSqlExpr(limitNode, sampleTuple, evalCtx)
      : null;
    const offsetRaw = offsetNode
      ? evalSqlExpr(offsetNode, sampleTuple, evalCtx)
      : 0;

    const offsetNum =
      offsetRaw === null || offsetRaw === undefined
        ? 0
        : Math.max(0, Number(offsetRaw));
    const limitNum =
      limitRaw === null || limitRaw === undefined
        ? null
        : Math.max(0, Number(limitRaw));

    expanded.sort((a, b) => {
      if (sortCmp) {
        const c = sortCmp(a, b);
        if (c !== 0) return c;
      }
      const ka = canonicalTupleKey(a);
      const kb = canonicalTupleKey(b);
      return ka < kb ? -1 : ka > kb ? 1 : 0;
    });

    const sliced =
      limitNum === null
        ? expanded.slice(offsetNum)
        : expanded.slice(offsetNum, offsetNum + limitNum);

    const counts = new Map<string, { tuple: TupleValues; count: number }>();
    const mark = interner.beginPass();
    for (const t of sliced) {
      const tk = canonicalTupleKey(t);
      const ex = counts.get(tk);
      if (ex) {
        ex.count++;
      } else {
        counts.set(tk, {
          tuple: interner.intern(tk, t, mark),
          count: 1,
        });
      }
    }
    interner.sweep(mark);
    return [...counts.values()].map(
      (e) => [e.tuple, e.count] as [TupleValues, number]
    );
  });
}

/** Default per-step and materialized output work budget preventing Cartesian join CPU/RAM DoS. */
export const DEFAULT_MAX_QUERY_WORK_UNITS = 500_000;

function createInMemoryOperatorBackend(
  chargeWork?: (units: number) => void
): OperatorBackend {
  return {
    opJoin<K, V1, V2>(
      other: IStreamBuilder<KeyValue<K, V2>>,
      mode: JoinMode
    ) {
      return createBoundedInMemoryJoinOperator<K, V1, V2>(
        other,
        mode,
        chargeWork
      );
    },
    opReduce(fn) {
      return reduce(fn);
    },
    opDistinct(by, rep) {
      if (!rep) return distinct(by);
      return createInMemoryRepDistinctOperator(by, rep);
    },
    opTopK(sortNodes, limitNode, offsetNode, evalCtx) {
      return createInMemoryTopKOperator(
        sortNodes,
        limitNode,
        offsetNode,
        evalCtx
      );
    },
  };
}

function createSqliteOperatorBackend(
  binding: SqliteCircuitStateBinding,
  getActiveExternalSharedDeltas: () => ExternalSharedDeltaMap | null,
  planRecorder: {
    tokens: string[];
    usesAlgebraicExtrema: boolean;
    usesTopK: boolean;
  },
  chargeWork?: (units: number) => void,
  chargeMaterializedState?: (deltaUnits: number) => void
): OperatorBackend {
  let opCounter = 0;
  return {
    opJoin(other, mode) {
      const id = ++opCounter;
      planRecorder.tokens.push(`J${id}:${mode}`);
      return createSqliteJoinOperator(
        binding.store,
        binding.handle,
        id,
        other,
        mode,
        chargeWork
      );
    },
    opReduce(fn) {
      const id = ++opCounter;
      planRecorder.tokens.push(`R${id}`);
      return createSqliteReduceOperator(
        binding.store,
        binding.handle,
        id,
        fn,
        chargeWork
      );
    },
    opDistinct(by, rep) {
      const id = ++opCounter;
      // A distinct op tracking printed forms stores its entries differently (#309).
      planRecorder.tokens.push(rep ? `D${id}r` : `D${id}`);
      return createSqliteDistinctOperator(
        binding.store,
        binding.handle,
        id,
        by,
        chargeWork,
        rep,
        chargeMaterializedState
      );
    },
    opTopK(sortNodes, limitNode, offsetNode, evalCtx) {
      const id = ++opCounter;
      planRecorder.tokens.push(`TK${id}:sk6`);
      planRecorder.usesTopK = true;
      return createSqliteTopKOperator(
        binding.store,
        binding.handle,
        id,
        sortNodes,
        limitNode,
        offsetNode,
        evalCtx,
        canonicalTupleKey,
        chargeWork,
        chargeMaterializedState
      );
    },
    opExistsSummary() {
      const id = ++opCounter;
      planRecorder.tokens.push(`EX${id}`);
      return createSqliteExistsSummaryOperator(
        binding.store,
        binding.handle,
        id
      );
    },
    opAlgebraicGroupBy(opts) {
      const id = ++opCounter;
      const specSig = opts.specs
        .map((s) => `${s.kind}${s.temporalStrings ? "@t4" : ""}`)
        .join(",");
      planRecorder.tokens.push(`AG${id}[${specSig}]`);
      if (opts.specs.some((s) => s.kind === "min" || s.kind === "max")) {
        planRecorder.usesAlgebraicExtrema = true;
      }
      return createSqliteAlgebraicGroupByOperator({
        store: binding.store,
        handle: binding.handle,
        opId: id,
        ...opts,
        chargeWork,
        chargeMaterializedState,
      });
    },
    opSharedRightJoin(sharedRightHandle, other, mode) {
      const id = ++opCounter;
      planRecorder.tokens.push(`SJ${id}:${mode}:${sharedRightHandle}`);
      return createSqliteSharedRightJoinOperator(
        binding.store,
        binding.handle,
        id,
        sharedRightHandle,
        other,
        mode,
        () => getActiveExternalSharedDeltas()?.get(sharedRightHandle) ?? null,
        chargeWork
      );
    },
  };
}

interface CompilerEnv extends OperatorBackend {
  readonly graph: D2;
  readonly catalog: TableSchemaCatalog;
  readonly defaultSchema: string;
  readonly params: readonly unknown[];
  readonly baseTableStreams: Map<
    string,
    { relation: RelationInfo; input: RootStreamBuilder<TupleValues> }
  >;
  readonly unitInput: RootStreamBuilder<KeyValue<string, TupleValues>>;
  readonly ctes: ReadonlyMap<string, CompiledCteEntry>;
  readonly domain: DomainContext;
  readonly ivmBinding?: SqliteCircuitStateBinding;
  readonly physicalTableOccurrences: ReadonlyMap<string, number>;
  readonly sharedRightTables: Map<string, SharedRightTableDescriptor>;
  readonly chargeWork: (units: number) => void;
}

// PostgreSQL identifiers cannot contain NUL. Keyless shapes carry their
// original text alongside typed values through SELECT * and subquery moves.
export const SHAPE_TEXT = "\0shape-text";

export function compileLiveSqlCircuit(options: {
  sql: string;
  params?: readonly unknown[];
  catalog: TableSchemaCatalog;
  defaultSchema?: string;
  ivmState?: SqliteCircuitStateBinding;
  maxQueryWorkBudget?: number;
}): CompiledLiveSqlCircuit {
  const defaultSchema = options.defaultSchema ?? "public";
  const params = options.params ?? [];
  const parsed = parseLiveSelectSync(options.sql, defaultSchema);
  const ivmState = options.ivmState;
  const maxWorkBudget =
    options.maxQueryWorkBudget ?? DEFAULT_MAX_QUERY_WORK_UNITS;
  let stepWorkUnits = 0;
  let totalMaterializedOutputRows = 0;
  let totalMaterializedStateUnits = 0;

  const chargeWork = (units: number): void => {
    if (units > 0) chargeEvalSteps(units);
    if (units <= 0 || maxWorkBudget <= 0) return;
    stepWorkUnits += units;
    if (stepWorkUnits > maxWorkBudget) {
      throw new LiveSqlValidationError(
        `Query exceeded maximum evaluation work budget (${maxWorkBudget} tuple operations); add join predicates or tighten filters`
      );
    }
  };

  const chargeMaterializedState = (deltaUnits: number): void => {
    if (deltaUnits === 0 || maxWorkBudget <= 0) return;
    totalMaterializedStateUnits = Math.max(
      0,
      totalMaterializedStateUnits + deltaUnits
    );
    if (deltaUnits > 0 && totalMaterializedStateUnits > maxWorkBudget) {
      throw new LiveSqlValidationError(
        `Query exceeded maximum materialized evaluation state budget (${maxWorkBudget} work units); simplify aggregates or tighten filters`
      );
    }
  };

  const graph = new D2();
  const baseTableStreams = new Map<
    string,
    { relation: RelationInfo; input: RootStreamBuilder<TupleValues> }
  >();

  for (const qt of parsed.baseTables) {
    const rel = options.catalog.getRelation(qt.schema, qt.table);
    if (!rel) {
      throw new LiveSqlValidationError(
        `relation "${qt.schema}.${qt.table}" does not exist`
      );
    }
    const key = `${qt.schema}.${qt.table}`;
    baseTableStreams.set(key, {
      relation: rel,
      input: graph.newInput<TupleValues>(),
    });
  }

  const unitInput = graph.newInput<KeyValue<string, TupleValues>>();

  const rootDomain: DomainContext = {
    stream: unitInput,
    outerLayout: new RowLayout([]),
    corrKeys: [],
  };

  let activeExternalSharedDeltas: ExternalSharedDeltaMap | null = null;
  const planRecorder = {
    tokens: [] as string[],
    usesAlgebraicExtrema: false,
    usesTopK: false,
  };
  const opBackend = ivmState
    ? createSqliteOperatorBackend(
        ivmState,
        () => activeExternalSharedDeltas,
        planRecorder,
        chargeWork,
        chargeMaterializedState
      )
    : createInMemoryOperatorBackend(chargeWork);
  const physicalTableOccurrences = countRangeVarOccurrences(
    parsed.stmt,
    defaultSchema
  );
  const sharedRightTables = new Map<string, SharedRightTableDescriptor>();

  const env: CompilerEnv = {
    ...opBackend,
    graph,
    catalog: options.catalog,
    defaultSchema,
    params,
    baseTableStreams,
    unitInput,
    ctes: new Map(),
    domain: rootDomain,
    ivmBinding: ivmState,
    physicalTableOccurrences,
    sharedRightTables,
    chargeWork,
  };

  const compiled = compileSelectStmt(parsed.stmt, env, true);

  // A keyless shape always selects the entire primary row. Predicates and
  // joins need typed values, but its output identity is the exact Postgres
  // text. Consolidate on that text only, including changes like 1.50 → 1.500.
  const keylessShape = compiled.outputColumns.at(-1)?.name === SHAPE_TEXT;
  const columns = keylessShape ? compiled.outputColumns.slice(0, -1) : compiled.outputColumns;

  // Maintain live consolidated multiset of output tuples (in SQLite when `ivmState` is active, else in-memory Map)
  const activeCounts = new Map<
    string,
    { tuple: TupleValues; count: number }
  >();
  const lastTickTouched = new Map<
    string,
    { tuple: TupleValues; startMult: number; endMult: number }
  >();

  compiled.stream.pipe(
    output((ms) => {
      const inner = ms.getInner();
      chargeWork(inner.length);
      for (const [[_corrKey, values], delta] of inner) {
        if (delta === 0) continue;
        const tuple = keylessShape ? values[columns.length] as TupleValues : values;
        // Each output tuple is also written to the IVM store, in this same slice.
        chargeEvalSteps(16);
        const tKey = canonicalTupleKey(tuple);
        let prevMult: number;
        let nextMult: number;

        if (ivmState) {
          const res = ivmState.store.addOutputTupleDelta(
            ivmState.handle,
            tKey,
            tuple,
            delta
          );
          prevMult = res.prevMult;
          nextMult = res.nextMult;
        } else {
          const existing = activeCounts.get(tKey);
          prevMult = existing?.count ?? 0;
          nextMult = prevMult + delta;
          if (!existing) {
            // IMPORTANT: Do NOT drop negative deltas mid-batch! Bilinear join updates emit
            // `(-1, -1, +1)` across distinct tuple allocations that must sum algebraically to `-1`!
            activeCounts.set(tKey, { tuple, count: delta });
          } else if (nextMult === 0) {
            activeCounts.delete(tKey);
          } else {
            existing.count = nextMult;
            if (delta > 0) existing.tuple = tuple;
          }
        }

        const posBefore = Math.max(0, prevMult);
        const posAfter = Math.max(0, nextMult);
        totalMaterializedOutputRows += posAfter - posBefore;
        if (
          maxWorkBudget > 0 &&
          posAfter > posBefore &&
          totalMaterializedOutputRows > maxWorkBudget
        ) {
          throw new LiveSqlValidationError(
            `Query exceeded maximum materialized output cardinality (${maxWorkBudget} rows); add filters or LIMIT`
          );
        }

        const touched = lastTickTouched.get(tKey);
        if (!touched) {
          lastTickTouched.set(tKey, {
            tuple,
            startMult: prevMult,
            endMult: nextMult,
          });
        } else {
          touched.endMult = nextMult;
          if (delta > 0) touched.tuple = tuple;
        }
      }
    })
  );

  graph.finalize();

  // Seed the 1-row unit stream `["0", []]` once on initial creation!
  // On zero-resnapshot restart rehydration (`rehydrateExistingState: true`), SQLite operators
  // already contain the seeded unit state and base-table B-trees!
  if (!ivmState?.rehydrateExistingState) {
    if (ivmState) {
      ivmState.store.runInTransaction(() => {
        unitInput.sendData(new MultiSet([[["0", [] as TupleValues], 1]]));
        graph.run();
      });
    } else {
      unitInput.sendData(new MultiSet([[["0", [] as TupleValues], 1]]));
      graph.run();
    }
  }
  lastTickTouched.clear();

  const colNames = columns.map((c) => c.name);
  const colIsScalarJson = columns.map(
    (c) => !keylessShape && (c.typeName === "json" || c.typeName === "jsonb")
  );
  const semanticIndices = compiled.semanticKeyIndices;
  const outComparator = compiled.outputComparator;
  const outSortKey = outComparator ? compiled.outputSortKey : undefined;
  if (outComparator && !outSortKey) {
    throw new Error("ordered live query compiled without a sort key encoder");
  }
  /**
   * Tuples that entered the result in the step whose incremental diff was refused. Only
   * for ordered circuits, and only until the full diff that follows reads it.
   */
  let enteredInRefusedStep: Set<string> | null = null;

  /** Ends `tryConsumeIncrementalOps` with "do a full diff". */
  function refuseIncremental(): null {
    if (outSortKey) {
      const entered = new Set<string>();
      for (const [tKey, info] of lastTickTouched) {
        if (info.endMult > 0 && info.endMult > Math.max(0, info.startMult)) {
          entered.add(tKey);
        }
      }
      enteredInRefusedStep = entered;
    }
    lastTickTouched.clear();
    return null;
  }

  // Identical copies share one shape key. Emit only the first insert and last
  // delete, while retaining full multiplicity in the circuit.
  function visibleCount(count: number): number {
    return keylessShape ? Number(count > 0) : Math.max(0, count);
  }

  function buildKeyedOutput(): Map<string, KeyedOutputRow> {
    const sorted = getSortedEntries();
    const mapOut = new Map<string, KeyedOutputRow>();
    const entered = enteredInRefusedStep;
    enteredInRefusedStep = null;

    // Check if semantic keys are unique across current active rows (e.g. GROUP BY or single-table PK)
    let useSemanticKeys =
      Boolean(semanticIndices && semanticIndices.length > 0) &&
      sorted.every((e) => e.count === 1);
    if (useSemanticKeys && semanticIndices) {
      const seenSem = new Set<string>();
      for (const e of sorted) {
        const sk = semanticIndices
          .map((idx) => canonicalValueKey(e.tuple[idx]))
          .join("|");
        if (seenSem.has(sk)) {
          useSemanticKeys = false;
          break;
        }
        seenSem.add(sk);
      }
    }

    for (const entry of sorted) {
      const rowObj = tupleToRowObject(entry.tuple);
      const sortKey = entry.sortKey;
      const isEntered = entered?.has(entry.tKey) ? true : undefined;
      if (useSemanticKeys && semanticIndices) {
        const sk = semanticIndices
          .map((idx) => canonicalValueKey(entry.tuple[idx]))
          .join("|");
        mapOut.set(`live/g/${hashLiveRowKeyShort(sk)}`, {
          row: rowObj,
          sortKey,
          entered: isEntered,
        });
      } else {
        const baseHash = hashLiveRowKeyShort(entry.tKey);
        for (let c = 0, n = visibleCount(entry.count); c < n; c++) {
          mapOut.set(`live/r/${baseHash}#${c}`, {
            row: c === 0 ? rowObj : { ...rowObj },
            sortKey,
            entered: isEntered,
          });
        }
      }
    }
    return mapOut;
  }

  function tupleToRowObject(tuple: TupleValues, forWire = true): RowData {
    const obj: RowData = {};
    for (let i = 0; i < colNames.length; i++) {
      const v = tuple[i];
      setOwn(
        obj,
        colNames[i]!,
        v === undefined ? null : normalizeOutputValue(v, colIsScalarJson[i]!, forWire)
      );
    }
    return obj;
  }

  function getSortedEntries(): Array<{
    tKey: string;
    tuple: TupleValues;
    count: number;
    /** Only for an ordered circuit. */
    sortKey?: string;
  }> {
    let list: Array<{
      tKey: string;
      tuple: TupleValues;
      count: number;
      sortKey?: string;
    }>;
    if (ivmState) {
      list = ivmState.store.getPositiveOutputs(ivmState.handle);
    } else {
      list = [];
      for (const [tKey, entry] of activeCounts) {
        if (entry.count > 0) {
          list.push({ tKey, tuple: entry.tuple, count: entry.count });
        }
      }
    }
    if (outSortKey) {
      // By the sort key that clients get, not by `outputComparator`: `format=rows`, the
      // first snapshot and a client that orders by `headers.sort_key` then always agree,
      // and so does the choice of rows under `LIMIT`, which uses the same bytes. For
      // values of one type the two orders are the same. For an expression whose values
      // mix types (`payload->'v'` over JSON numbers and strings) the comparator is not a
      // total order (2 < '10' as numbers, '10' < '1a' and '1a' < '2' as text), so the
      // result of sorting with it depends on the order the rows come in.
      for (const entry of list) entry.sortKey = outSortKey(entry.tuple);
      list.sort((a, b) =>
        a.sortKey! < b.sortKey!
          ? -1
          : a.sortKey! > b.sortKey!
            ? 1
            : a.tKey < b.tKey
              ? -1
              : a.tKey > b.tKey
                ? 1
                : 0
      );
    } else {
      list.sort((a, b) => (a.tKey < b.tKey ? -1 : a.tKey > b.tKey ? 1 : 0));
    }
    return list;
  }

  return {
    sql: parsed.sql,
    graph,
    columns,
    hasOrderBy: Boolean(outComparator),
    // The suffix marks stored logs whose ordered rows carry `sort_key` and not the
    // `op_position` of before #304: state saved without it is rebuilt at restart, and
    // that sends every kept row its sort key.
    planSignature: `v6:${planRecorder.tokens.join(";")}${outSortKey ? ";order:sort-key-1" : ""}`,
    usesAlgebraicExtrema: planRecorder.usesAlgebraicExtrema,
    usesTopK: planRecorder.usesTopK,
    sharedRightTables,

    pushTableDeltas(deltasByTableKey, externalSharedDeltas) {
      stepWorkUnits = 0;
      lastTickTouched.clear();
      enteredInRefusedStep = null;
      const prevMaterializedOutputRows = totalMaterializedOutputRows;
      const prevMaterializedStateUnits = totalMaterializedStateUnits;
      const exec = () => {
        let pushed = false;
        for (const [tableKey, deltas] of deltasByTableKey) {
          if (deltas.length === 0) continue;
          const entry = baseTableStreams.get(tableKey);
          if (!entry) continue;
          const cols = entry.relation.columns;
          const msItems: Array<[TupleValues, number]> = [];
          for (const [row, mult] of deltas) {
            if (mult === 0) continue;
            const tuple = new Array<unknown>(cols.length);
            for (let i = 0; i < cols.length; i++) {
              const v = getOwn(row, cols[i]!.name);
              tuple[i] = v === undefined ? null : v;
            }
            msItems.push([tuple, mult]);
          }
          if (msItems.length > 0) {
            entry.input.sendData(new MultiSet(msItems));
            pushed = true;
          }
        }
        let hasExternal = false;
        if (externalSharedDeltas && sharedRightTables.size > 0) {
          for (const desc of sharedRightTables.values()) {
            const extMap = externalSharedDeltas.get(desc.sharedHandle);
            if (extMap && extMap.size > 0) {
              hasExternal = true;
              break;
            }
          }
        }
        if (pushed || hasExternal) {
          activeExternalSharedDeltas = hasExternal
            ? (externalSharedDeltas ?? null)
            : null;
          try {
            graph.run();
          } finally {
            activeExternalSharedDeltas = null;
          }
        }
      };

      try {
        if (ivmState) {
          ivmState.store.runInTransaction(exec);
        } else {
          exec();
        }
      } catch (err) {
        totalMaterializedOutputRows = prevMaterializedOutputRows;
        totalMaterializedStateUnits = prevMaterializedStateUnits;
        lastTickTouched.clear();
        throw err;
      }
    },

    saveAccounting() {
      return {
        outputRows: totalMaterializedOutputRows,
        stateUnits: totalMaterializedStateUnits,
      };
    },

    restoreAccounting(saved) {
      totalMaterializedOutputRows = saved.outputRows;
      totalMaterializedStateUnits = saved.stateUnits;
    },

    tryConsumeIncrementalOps(getPrevRow) {
      if (lastTickTouched.size === 0) {
        return [];
      }

      if (!semanticIndices || semanticIndices.length === 0) {
        const ops: IncrementalChangeOp[] = [];
        for (const [tKey, info] of lastTickTouched) {
          const oldC = visibleCount(info.startMult);
          const newC = visibleCount(info.endMult);
          if (oldC === newC) continue;
          const baseHash = hashLiveRowKeyShort(tKey);
          if (newC < oldC) {
            const fallbackRow = tupleToRowObject(info.tuple);
            for (let c = newC; c < oldC; c++) {
              const k = `live/r/${baseHash}#${c}`;
              ops.push({
                operation: "delete",
                key: k,
                value: getPrevRow(k) ?? fallbackRow,
              });
            }
          } else {
            // The key is a hash of the whole tuple, sort values included, so a key never
            // changes its sort key: inserts are the only messages that need one.
            const rowObj = tupleToRowObject(info.tuple);
            const sortKey = outSortKey ? outSortKey(info.tuple) : undefined;
            for (let c = oldC; c < newC; c++) {
              ops.push({
                operation: "insert",
                key: `live/r/${baseHash}#${c}`,
                value: c === oldC ? rowObj : { ...rowObj },
                ...(sortKey !== undefined ? { sortKey } : {}),
              });
            }
          }
        }
        lastTickTouched.clear();
        return ops;
      }

      // Semantic-keyed incremental diff (`live/g/<hash>`), falling back cleanly to `null` if any collision exists
      const bySemKey = new Map<
        string,
        { removed: TupleValues[]; added: TupleValues[] }
      >();

      for (const info of lastTickTouched.values()) {
        const oldC = Math.max(0, info.startMult);
        const newC = Math.max(0, info.endMult);
        if (oldC > 1 || newC > 1) {
          return refuseIncremental();
        }
        if (oldC === newC) continue;
        const sk = semanticIndices
          .map((idx) => canonicalValueKey(info.tuple[idx]))
          .join("|");
        const semRowKey = `live/g/${hashLiveRowKeyShort(sk)}`;
        let group = bySemKey.get(semRowKey);
        if (!group) {
          group = { removed: [], added: [] };
          bySemKey.set(semRowKey, group);
        }
        if (oldC === 1 && newC === 0) {
          group.removed.push(info.tuple);
        } else if (oldC === 0 && newC === 1) {
          group.added.push(info.tuple);
        }
      }

      const ops: IncrementalChangeOp[] = [];
      for (const [semRowKey, group] of bySemKey) {
        if (group.removed.length > 1 || group.added.length > 1) {
          return refuseIncremental();
        }
        if (group.removed.length === 1 && group.added.length === 0) {
          const prev = getPrevRow(semRowKey);
          if (!prev) {
            // Previously collided under `live/r/...` -> let full diff reconcile
            return refuseIncremental();
          }
          ops.push({
            operation: "delete",
            key: semRowKey,
            value: prev,
          });
        } else if (group.removed.length === 1 && group.added.length === 1) {
          const prev = getPrevRow(semRowKey);
          if (!prev) {
            return refuseIncremental();
          }
          const nextObj = tupleToRowObject(group.added[0]!);
          const sortKey = outSortKey ? outSortKey(group.added[0]!) : undefined;
          // An `ORDER BY` expression need not be a selected column: the row can move
          // while every visible column stays the same.
          const moved =
            outSortKey !== undefined &&
            sortKey !== outSortKey(group.removed[0]!);
          if (moved || !shallowEqualRows(prev, nextObj)) {
            ops.push({
              operation: "update",
              key: semRowKey,
              value: nextObj,
              oldValue: prev,
              ...(sortKey !== undefined ? { sortKey } : {}),
            });
          }
        } else if (group.removed.length === 0 && group.added.length === 1) {
          const existing = getPrevRow(semRowKey);
          if (existing !== undefined) {
            // Another active row already owns `semRowKey` -> collision!
            return refuseIncremental();
          }
          const sortKey = outSortKey ? outSortKey(group.added[0]!) : undefined;
          ops.push({
            operation: "insert",
            key: semRowKey,
            value: tupleToRowObject(group.added[0]!),
            ...(sortKey !== undefined ? { sortKey } : {}),
          });
        }
      }

      lastTickTouched.clear();
      return ops;
    },

    getOrderedRows() {
      const sorted = getSortedEntries();
      const rows: RowData[] = [];
      for (const entry of sorted) {
        const rowObj = tupleToRowObject(entry.tuple, false);
        for (let c = 0; c < entry.count; c++) {
          rows.push(c === 0 ? rowObj : { ...rowObj });
        }
      }
      return rows;
    },

    getKeyedOutput() {
      return buildKeyedOutput();
    },
  };
}

// ============================================================================
// Core `SelectStmt` Compiler
// ============================================================================

function compileSelectStmt(
  stmt: SelectStmt,
  baseEnv: CompilerEnv,
  isRootQuery = false
): CompiledRelation {
  // 1. Register CTEs (`WITH` / `WITH RECURSIVE`)
  let env = baseEnv;
  if (stmt.withClause?.ctes && stmt.withClause.ctes.length > 0) {
    env = compileWithClause(
      stmt.withClause.ctes,
      Boolean(stmt.withClause.recursive),
      baseEnv
    );
  }

  // 2. Handle Set Operations (`UNION`, `INTERSECT`, `EXCEPT` `[ALL]`)
  if (stmt.op && stmt.op !== "SETOP_NONE") {
    return compileSetOperation(stmt, env, isRootQuery);
  }

  // 3. Handle `VALUES (...)` queries (`SelectStmt.valuesLists`)
  if (stmt.valuesLists && stmt.valuesLists.length > 0) {
    return compileValuesStmt(stmt, env, isRootQuery);
  }

  // 4. Compile `FROM` clause
  return compileSelectFrom(
    stmt, compileFromClause(stmt.fromClause, env), env, isRootQuery ? "root" : "nested"
  );
}

function compileSelectFrom(
  stmt: SelectStmt,
  current: CompiledRelation,
  env: CompilerEnv,
  mode: "root" | "nested" | "correlatedJoin"
): CompiledRelation {
  const isRootQuery = mode === "root";
  // The indexed correlated join historically uses first-seen DISTINCT ON
  // ties without ORDER BY and exposes no key or inferred type metadata.
  const correlatedJoin = mode === "correlatedJoin";
  // 5. Compile `WHERE` clause (lowering any `SubLink`s inside `whereClause` first!)
  const indexed = isRootQuery && stmt.whereClause
    ? tryIndexedMembership(current, stmt.whereClause, env)
    : null;
  if (indexed) {
    current = { ...current, stream: indexed };
  } else if (stmt.whereClause) {
    const withWhereSublinks = attachExpressionSublinks(
      current,
      [stmt.whereClause],
      env
    );
    const whereCtx: EvalContext = {
      layout: withWhereSublinks.rel.layout,
      params: env.params,
      outerSlotMap: withWhereSublinks.rel.outerSlotMap,
      sublinkSlotMap: withWhereSublinks.sublinkSlotMap,
    };
    const whereNode = stmt.whereClause;
    current = {
      ...withWhereSublinks.rel,
      stream: withWhereSublinks.rel.stream.pipe(
        filter(([_corrKey, tuple]) =>
          evalSqlPredicate(whereNode, tuple, whereCtx)
        )
      ),
    };
  }

  // A date or timestamp constant the evaluator cannot read is refused now, and not on the
  // first changed row that is compared with it (#321).
  checkTemporalConstants(stmt.whereClause, current.layout, env.params);

  // 6. Resolve `GROUP BY` & Aggregates (`SELECT`, `HAVING`, `ORDER BY`)
  const targetList = stmt.targetList ?? [];
  const resTargets = targetList.map((n) => {
    if (!("ResTarget" in n) || !n.ResTarget) {
      throw new LiveSqlValidationError("Malformed SELECT target list item");
    }
    return n.ResTarget;
  });

  // Expand `SELECT *` and `alias.*` targets
  const expandedTargets: Array<{
    name: string;
    expr: Node;
    fromStarSlotIndex?: number;
  }> = [];
  for (const rt of resTargets) {
    const starInfo = inspectStarTarget(rt.val);
    if (starInfo) {
      const cols = current.layout.expandStar(starInfo.qualifier);
      for (const c of cols) {
        expandedTargets.push({
          name: c.name,
          expr: makeLocalSlotRefNode(c.tableAlias, c.name),
          fromStarSlotIndex: c.index,
        });
      }
    } else {
      expandedTargets.push({
        name: inferTargetColumnName(rt),
        expr: rt.val!,
      });
    }
  }

  const groupNodes = stmt.groupClause ?? [];
  const aggCalls = collectTopLevelAggregates([
    ...expandedTargets.map((t) => t.expr),
    ...(stmt.havingClause ? [stmt.havingClause] : []),
    ...(stmt.sortClause ?? []),
  ]);
  const hasGroupBy = groupNodes.length > 0;
  const hasAggregates = aggCalls.length > 0;

  let precomputedAggMap = new Map<string, number>();
  let semanticKeyIndices: number[] | undefined;

  if (hasGroupBy || hasAggregates || stmt.havingClause) {
    const grouped = compileGroupByAndAggregates(
      current,
      groupNodes,
      aggCalls,
      expandedTargets,
      stmt.havingClause,
      env
    );
    current = grouped.rel;
    precomputedAggMap = grouped.aggKeyToSlot;
    semanticKeyIndices = grouped.groupOutputKeyIndices;
  }

  // 7. Compile Window Functions (`OVER (...)`) in `SELECT` & `ORDER BY`
  const windowCalls = collectTopLevelWindowCalls([
    ...expandedTargets.map((t) => t.expr),
    ...(stmt.sortClause ?? []),
  ]);
  let precomputedWindowMap = new Map<string, number>();
  if (windowCalls.length > 0) {
    const windowed = compileWindowFunctions(
      current,
      windowCalls,
      stmt.windowClause ?? [],
      precomputedAggMap,
      env
    );
    current = windowed.rel;
    precomputedWindowMap = windowed.winKeyToSlot;
    // Window outputs may have duplicate/per-row values beyond group keys
    semanticKeyIndices = undefined;
  }

  // 8. Attach any remaining `SubLink`s inside `SELECT` target expressions or `ORDER BY`
  const postFilterExprs: Node[] = [
    ...expandedTargets.map((t) => t.expr),
    ...(stmt.distinctClause ?? []),
    ...(stmt.sortClause ?? []),
  ];
  const withSelectSublinks = attachExpressionSublinks(
    current,
    postFilterExprs,
    env
  );
  current = withSelectSublinks.rel;

  // Bind precomputed aggregate & window AST nodes by structural key onto `sublinkSlotMap`
  const combinedPrecomputedSlots = new Map<object, number>(
    withSelectSublinks.sublinkSlotMap
  );
  if (precomputedAggMap.size > 0 || precomputedWindowMap.size > 0) {
    bindAstKeysToNodeRefs(
      postFilterExprs,
      precomputedAggMap,
      precomputedWindowMap,
      combinedPrecomputedSlots
    );
  }

  const evalCtxForProjection: EvalContext = {
    layout: current.layout,
    params: env.params,
    outerSlotMap: current.outerSlotMap,
    sublinkSlotMap: combinedPrecomputedSlots,
  };

  // 9. Append evaluated `SELECT` output columns onto each tuple while retaining pre-projection columns
  // temporarily when `DISTINCT ON` or `ORDER BY` references unprojected `FROM` columns!
  const preWidth = current.layout.width;
  const projCount = expandedTargets.length;
  // A char(n) output keeps its padding, so its slot is typed bpchar (bpchar[] for char(n)[]):
  // ORDER BY c and DISTINCT ON read it without the padding, as Postgres compares it.
  const combinedLayout = buildProjectionAwareLayout(
    current.layout,
    expandedTargets.map((t, i) => ({
      name: t.name,
      index: preWidth + i,
      typeName: projectedPaddedTypeName(t, current.layout, combinedPrecomputedSlots, evalCtxForProjection),
      padShape: projectedRowPadShape(t, current.layout, evalCtxForProjection),
    }))
  );

  // Track whether group keys map 1:1 to projected output column indices
  let projectedSemanticIndices: number[] | undefined;
  if (!correlatedJoin && semanticKeyIndices && semanticKeyIndices.length > 0) {
    const mapped: number[] = [];
    let allMapped = true;
    for (const gSlot of semanticKeyIndices) {
      const targetIdx = expandedTargets.findIndex((t) => {
        if (t.fromStarSlotIndex === gSlot) return true;
        if ("ColumnRef" in t.expr && t.expr.ColumnRef) {
          const fields = t.expr.ColumnRef.fields ?? [];
          if (fields.length === 1) {
            const cname = extractPgString(fields[0]);
            if (cname) {
              const res = current.layout.resolve(undefined, cname);
              return res.kind === "local" && res.index === gSlot;
            }
          } else if (fields.length >= 2) {
            const q = extractPgString(fields[fields.length - 2]) ?? undefined;
            const cname = extractPgString(fields[fields.length - 1]) ?? "";
            const res = current.layout.resolve(q, cname);
            return res.kind === "local" && res.index === gSlot;
          }
        }
        return false;
      });
      if (targetIdx === -1) {
        allMapped = false;
        break;
      }
      mapped.push(targetIdx);
    }
    if (allMapped) {
      projectedSemanticIndices = mapped;
    }
  }

  let extendedStream: ScopedStream = current.stream.pipe(
    map(([corrKey, tuple]) => {
      const next = new Array<unknown>(preWidth + projCount);
      for (let i = 0; i < preWidth; i++) next[i] = tuple[i];
      for (let i = 0; i < projCount; i++) {
        const target = expandedTargets[i]!;
        if (target.fromStarSlotIndex !== undefined) {
          next[preWidth + i] = tuple[target.fromStarSlotIndex] ?? null;
        } else {
          next[preWidth + i] = evalOutputExpr(
            target.expr,
            tuple,
            evalCtxForProjection,
            isRootQuery
          );
        }
      }
      return [corrKey, next] as KeyValue<string, TupleValues>;
    })
  );

  const combinedCtx: EvalContext = {
    layout: combinedLayout,
    params: env.params,
    outerSlotMap: current.outerSlotMap,
    sublinkSlotMap: combinedPrecomputedSlots,
  };

  // Resolve `ORDER BY` sort expressions (handling 1-based integer ordinals `ORDER BY 1, 2`!)
  const resolvedSortNodes = resolveSortClauseOrdinals(
    stmt.sortClause ?? [],
    preWidth,
    projCount,
    expandedTargets
  );

  // 10. Handle `DISTINCT` vs `DISTINCT ON (e1, e2, ...)`
  const hasDistinct = Boolean(
    stmt.distinctClause && stmt.distinctClause.length > 0
  );
  const isPlainDistinct =
    hasDistinct &&
    stmt.distinctClause!.length === 1 &&
    Object.keys(stmt.distinctClause![0]!).length === 0;

  if (hasDistinct && !isPlainDistinct) {
    // `SELECT DISTINCT ON (e1, e2, ...)`: group by `(corrKey, distinctOnVals)` and pick first row by `ORDER BY`
    const distinctExprs = resolveOrdinalExprList(
      stmt.distinctClause!,
      preWidth,
      projCount,
      expandedTargets
    );
    const sortCmp =
      resolvedSortNodes.length > 0
        ? buildTupleSortComparator(resolvedSortNodes, combinedCtx)
        : null;
    const interner = new TupleInterner<KeyValue<string, TupleValues>>();

    extendedStream = extendedStream
      .pipe(
        map(([corrKey, tuple]) => {
          const dKeyParts = distinctExprs.map((e) =>
            canonicalValueKey(evalSqlExpr(e, tuple, combinedCtx))
          );
          return [
            `${corrKey}|${dKeyParts.join("|")}`,
            [corrKey, tuple] as KeyValue<string, TupleValues>,
          ] as KeyValue<string, KeyValue<string, TupleValues>>;
        }),
        env.opReduce((entries) => {
          const candidates: Array<KeyValue<string, TupleValues>> = [];
          for (const [pair, mult] of entries) {
            if (mult <= 0) continue;
            candidates.push(pair);
          }
          if (candidates.length === 0) return [];
          if (sortCmp && candidates.length > 1) {
            candidates.sort((a, b) => sortCmp(a[1], b[1]));
          } else if (!correlatedJoin && candidates.length > 1) {
            candidates.sort((a, b) => {
              const ka = canonicalTupleKey(a[1]);
              const kb = canonicalTupleKey(b[1]);
              return ka < kb ? -1 : ka > kb ? 1 : 0;
            });
          }
          const winner = candidates[0]!;
          const mark = interner.beginPass();
          const interned = interner.intern(
            `${winner[0]}|${canonicalTupleKey(winner[1])}`,
            winner,
            mark
          );
          interner.sweep(mark);
          return [[interned, 1]];
        }),
        map(([_groupKey, winner]) => winner)
      );
    projectedSemanticIndices = undefined;
  }

  // If plain `SELECT DISTINCT`, deduplicate projected output values BEFORE `LIMIT`/`OFFSET`!
  if (isPlainDistinct) {
    // char(n) outputs are distinct without their padding: 'a'::char(2) and 'a'::char(3) are one.
    // char(n)[] outputs alike, element by element.
    // So are the char(n) fields of a row.
    const bpcharProjCols = expandedTargets.map((t) => {
      if (t.fromStarSlotIndex !== undefined) {
        const st = current.layout.slots[t.fromStarSlotIndex]?.typeName;
        if (isBpcharTypeName(st) || isBpcharArrayTypeName(st)) return trimBpcharValue;
        const shape = current.layout.slots[t.fromStarSlotIndex]?.padShape;
        return shape ? (v: unknown) => applyPadShape(shape, v) : undefined;
      }
      return bpcharKeyNormalizer(t.expr, evalCtxForProjection);
    });
    const anyBpcharProj = bpcharProjCols.some(Boolean);
    extendedStream = extendedStream.pipe(
      env.opDistinct(
        ([corrKey, tuple]) => {
          const projectedSlice = tuple.slice(preWidth, preWidth + projCount);
          const keySlice = anyBpcharProj
            ? projectedSlice.map((v, i) => bpcharProjCols[i]?.(v) ?? v)
            : projectedSlice;
          return `${corrKey}|${canonicalTupleKey(keySlice)}`;
        },
        // Rows of one key can print differently ('a ' and 'a  ' as bpchar): track each form.
        anyBpcharProj
          ? (tuple: TupleValues) => canonicalTupleKey(tuple.slice(preWidth, preWidth + projCount))
          : undefined
      ),
      map(([_hash, tuple]) => {
        // Recover corrKey from outerSlotMap if correlated, else "0"
        const corrKey = extractCorrKeyFromTuple(
          tuple,
          current.outerSlotMap,
          env.domain.corrKeys
        );
        return [corrKey, tuple] as KeyValue<string, TupleValues>;
      })
    );
    projectedSemanticIndices = Array.from({ length: projCount }, (_, i) => i);
  }

  // 11. Apply `ORDER BY` + `LIMIT` / `OFFSET`
  const hasLimitOrOffset = Boolean(stmt.limitCount || stmt.limitOffset);
  let rootProjectedComparator:
    | ((a: TupleValues, b: TupleValues) => number)
    | undefined;

  if (hasLimitOrOffset) {
    extendedStream = extendedStream.pipe(
      env.opTopK(
        resolvedSortNodes,
        stmt.limitCount,
        stmt.limitOffset,
        combinedCtx
      )
    );
  }

  // If root query has `ORDER BY`, check if we can build a comparator directly on projected output columns;
  // if `ORDER BY` references an unprojected `FROM` column, append hidden sort-key slots or evaluate via projected slots!
  let extraHiddenSortCount = 0;
  let hiddenSortSpecs: Array<{
    slotOffset: number;
    dir: "asc" | "desc";
    nulls?: "first" | "last";
  }> | null = null;

  if (isRootQuery && resolvedSortNodes.length > 0) {
    const specs: Array<{
      expr: Node;
      dir: "asc" | "desc";
      nulls?: "first" | "last";
    }> = [];
    for (const sn of resolvedSortNodes) {
      if ("SortBy" in sn && sn.SortBy && sn.SortBy.node) {
        specs.push({
          expr: sn.SortBy.node,
          dir: sn.SortBy.sortby_dir === "SORTBY_DESC" ? "desc" : "asc",
          nulls:
            sn.SortBy.sortby_nulls === "SORTBY_NULLS_FIRST"
              ? "first"
              : sn.SortBy.sortby_nulls === "SORTBY_NULLS_LAST"
                ? "last"
                : undefined,
        });
      }
    }
    extraHiddenSortCount = specs.length;
    hiddenSortSpecs = specs.map((sp, idx) => ({
      slotOffset: projCount + idx,
      dir: sp.dir,
      nulls: sp.nulls,
    }));

    const evalSortExprs = specs.map((sp) => sp.expr);
    const finalOutWidth = projCount + extraHiddenSortCount;
    const finalStream = extendedStream.pipe(
      map(([corrKey, tuple]) => {
        const out = new Array<unknown>(finalOutWidth);
        for (let i = 0; i < projCount; i++) {
          out[i] = tuple[preWidth + i];
        }
        for (let s = 0; s < extraHiddenSortCount; s++) {
          out[projCount + s] = evalSqlExpr(
            evalSortExprs[s]!,
            tuple,
            combinedCtx
          );
        }
        return [corrKey, out] as KeyValue<string, TupleValues>;
      })
    );

    const specsCopy = hiddenSortSpecs;
    const sortKeyColumns: SortKeyColumn[] = specsCopy.map((sp) => ({
      dir: sp.dir,
      nulls: sp.nulls,
    }));
    const sortKeyValues = new Array<unknown>(specsCopy.length);
    const rootProjectedSortKey = (tuple: TupleValues): string => {
      for (let i = 0; i < specsCopy.length; i++) {
        sortKeyValues[i] = tuple[specsCopy[i]!.slotOffset];
      }
      return encodeRowSortKey(sortKeyValues, sortKeyColumns);
    };
    rootProjectedComparator = (a, b) => {
      for (const sp of specsCopy) {
        const cmp = sqlCompareTotalOrder(
          a[sp.slotOffset],
          b[sp.slotOffset],
          sp.dir,
          sp.nulls
        );
        if (cmp !== 0) return cmp;
      }
      return 0;
    };

    const outSlots: ColumnSlot[] = expandedTargets.map((t, idx) => ({
      tableAlias: "",
      name: t.name,
      index: idx,
      typeName: inferProjectedColumnType(t, current.layout, combinedPrecomputedSlots),
    }));
    for (let s = 0; s < extraHiddenSortCount; s++) {
      outSlots.push({
        tableAlias: "",
        name: `__sort_${s}`,
        index: projCount + s,
        hiddenFromStar: true,
        internal: true,
      });
    }

    return {
      stream: finalStream,
      layout: new RowLayout(outSlots, { parent: env.domain.outerLayout }),
      outerSlotMap: new Map(),
      outputColumns: expandedTargets.map((t, idx) => ({
        name: t.name,
        typeName: outSlots[idx]!.typeName ?? "text",
      })),
      semanticKeyIndices: projectedSemanticIndices,
      ...rowKeyNormalizersOf(expandedTargets, evalCtxForProjection),
      ...untypedOutputsOf(expandedTargets, evalCtxForProjection),
      outputComparator: rootProjectedComparator,
      outputSortKey: rootProjectedSortKey,
    };
  }

  // Strip temporary pre-projection columns while preserving any needed outer correlation slots if correlated!
  const corrEntries = [...current.outerSlotMap.entries()];
  const keepCorrInOutput = !isRootQuery && corrEntries.length > 0;
  const finalWidth = projCount + (keepCorrInOutput ? corrEntries.length : 0);
  const nextOuterSlotMap = new Map<string, number>();
  if (keepCorrInOutput) {
    for (let c = 0; c < corrEntries.length; c++) {
      nextOuterSlotMap.set(corrEntries[c]![0], projCount + c);
    }
  }

  const projectedStream: ScopedStream = extendedStream.pipe(
    map(([corrKey, tuple]) => {
      const out = new Array<unknown>(finalWidth);
      for (let i = 0; i < projCount; i++) {
        out[i] = tuple[preWidth + i];
      }
      if (keepCorrInOutput) {
        for (let c = 0; c < corrEntries.length; c++) {
          out[projCount + c] = tuple[corrEntries[c]![1]];
        }
      }
      return [corrKey, out] as KeyValue<string, TupleValues>;
    })
  );

  const outSlots: ColumnSlot[] = expandedTargets.map((t, idx) => ({
    tableAlias: "",
    name: t.name,
    index: idx,
    ...projectedSlotType(correlatedJoin, t, current.layout, combinedPrecomputedSlots),
  }));
  if (keepCorrInOutput) {
    for (let c = 0; c < corrEntries.length; c++) {
      outSlots.push({
        tableAlias: "",
        name: `__corr_${c}`,
        index: projCount + c,
        hiddenFromStar: true,
        internal: true,
      });
    }
  }

  return {
    stream: projectedStream,
    layout: new RowLayout(outSlots, { parent: env.domain.outerLayout }),
    outerSlotMap: nextOuterSlotMap,
    outputColumns: expandedTargets.map((t, idx) => ({
      name: t.name,
      typeName: outSlots[idx]!.typeName ?? "text",
    })),
    ...(correlatedJoin ? {} : { semanticKeyIndices: projectedSemanticIndices }),
    ...rowKeyNormalizersOf(expandedTargets, evalCtxForProjection),
    ...untypedOutputsOf(expandedTargets, evalCtxForProjection),
  };
}

// A correlated join output keeps only a char(n) type: its values are padded
// on output and must be compared without the padding by the summary.
/** Types a correlated join's output slots keep: the string types char(n) comparisons need. */
const CORRELATED_KEPT_TYPES = new Set(["bpchar", "varchar", "bpchar[]", "varchar[]", "_bpchar", "_varchar"]);

function projectedSlotType(
  correlatedJoin: boolean,
  target: { name: string; expr: Node; fromStarSlotIndex?: number },
  layout: RowLayout,
  sublinkSlotMap?: EvalContext["sublinkSlotMap"]
): { typeName?: string; padShape?: PadShape } {
  // A row (or array of rows) with char(n) fields is held padded and compared without (#309).
  const shape =
    target.fromStarSlotIndex !== undefined
      ? layout.slots[target.fromStarSlotIndex]?.padShape
      : padShapeOf(target.expr, { layout, params: [], sublinkSlotMap });
  const padShape = typeof shape === "object" ? { padShape: shape } : {};
  const typeName = inferProjectedColumnType(target, layout, sublinkSlotMap);
  if (typeName === undefined) return padShape;
  if (correlatedJoin && !CORRELATED_KEPT_TYPES.has(typeName.toLowerCase())) return padShape;
  return { typeName, ...padShape };
}

function inferProjectedColumnType(
  target: { name: string; expr: Node; fromStarSlotIndex?: number },
  layout: RowLayout,
  sublinkSlotMap?: EvalContext["sublinkSlotMap"]
): string | undefined {
  if (target.fromStarSlotIndex !== undefined) {
    return layout.slots[target.fromStarSlotIndex]?.typeName;
  }
  const expr = target.expr;
  if ("TypeCast" in expr && expr.TypeCast?.typeName?.names) {
    if (
      expr.TypeCast.typeName.arrayBounds &&
      expr.TypeCast.typeName.arrayBounds.length > 0
    ) {
      const elem = extractQualifiedNameLast(expr.TypeCast.typeName.names);
      return elem ? `${elem.toLowerCase()}[]` : "text[]";
    }
    const last = extractQualifiedNameLast(expr.TypeCast.typeName.names);
    if (last) return last.toLowerCase();
  }
  if ("ColumnRef" in expr && expr.ColumnRef) {
    const fields = expr.ColumnRef.fields ?? [];
    if (fields.length === 1) {
      const name = extractPgString(fields[0]);
      if (name) {
        const res = layout.resolve(undefined, name);
        if (res.kind === "local") {
          return layout.slots[res.index]?.typeName;
        }
      }
    } else if (fields.length >= 2) {
      const qualifier = extractPgString(fields[fields.length - 2]) ?? undefined;
      const name = extractPgString(fields[fields.length - 1]);
      if (name) {
        const res = layout.resolve(qualifier, name);
        if (res.kind === "local") {
          return layout.slots[res.index]?.typeName;
        }
      }
    }
  }
  // A computed char(n) value (coalesce(ch, ch), CASE ... THEN ch) is a bpchar column, sent
  // padded and read without its padding.
  // min(ch), lag(ch) and scalar subqueries resolve through the projection's slot map.
  // A computed varchar keeps its type too: next to char(n) it compares as char(n), so
  // `ch = v` over `coalesce(vc, vc) AS v` ignores v's trailing spaces. Arrays alike.
  const kindCtx = { layout, params: [], sublinkSlotMap };
  const kind = resolvedStringKind(expr, kindCtx);
  if (kind === "bpchar" || kind === "varchar" || kind === "name") return kind;
  const arrayKind = arrayStringKind(expr, kindCtx);
  if (arrayKind === "bpchar" || arrayKind === "varchar") return `${arrayKind}[]`;
  return undefined;
}

// ============================================================================
// CTEs (`WITH` and Fixed-Point `WITH RECURSIVE`)
// ============================================================================

function compileWithClause(
  cteNodes: readonly Node[],
  isRecursive: boolean,
  baseEnv: CompilerEnv
): CompilerEnv {
  const nextCtes = new Map<string, CompiledCteEntry>(baseEnv.ctes);
  let curEnv: CompilerEnv = { ...baseEnv, ctes: nextCtes };

  for (const n of cteNodes) {
    if (!("CommonTableExpr" in n) || !n.CommonTableExpr) continue;
    const cte: CommonTableExpr = n.CommonTableExpr;
    const cteName = (cte.ctename ?? "").toLowerCase();
    const colAliases = cte.aliascolnames
      ? extractStringList(cte.aliascolnames)
      : undefined;
    const cteStmt = unwrapSelectStmt(cte.ctequery)!;

    if (
      isRecursive &&
      cteStmt.op === "SETOP_UNION" &&
      cteStmt.larg &&
      cteStmt.rarg &&
      referencesTableName(cteStmt.rarg, cteName)
    ) {
      const recRel = compileRecursiveCte(
        cteName,
        colAliases,
        cteStmt.larg,
        cteStmt.rarg,
        Boolean(cteStmt.all),
        curEnv
      );
      nextCtes.set(cteName, {
        name: cteName,
        colAliases,
        stmt: cteStmt,
        uncorrelated: recRel,
      });
    } else {
      nextCtes.set(cteName, {
        name: cteName,
        colAliases,
        stmt: cteStmt,
      });
    }
    curEnv = { ...curEnv, ctes: new Map(nextCtes) };
  }

  return curEnv;
}

function compileRecursiveCte(
  cteName: string,
  colAliases: readonly string[] | undefined,
  anchorStmt: SelectStmt,
  recursiveStmt: SelectStmt,
  isUnionAll: boolean,
  env: CompilerEnv
): CompiledRelation {
  // Compile the anchor stream once in the D2 graph
  const anchorRel = compileSelectStmt(anchorStmt, env, false);
  const outColNames = anchorRel.outputColumns.map(
    (c, idx) => colAliases?.[idx] ?? c.name
  );
  // The anchor's char(n) / varchar (and array) column types: a char(n) value is held padded
  // and read without its padding (#309). Other columns stay untyped as before.
  const outColTypes = anchorRel.outputColumns.map((c) =>
    CORRELATED_KEPT_TYPES.has(c.typeName.toLowerCase()) ? c.typeName : undefined
  );
  // Row columns of the anchor (ROW(ch)) are held with their char(n) fields padded: their slots
  // carry the shape so comparison reads trim the fields and outputs keep them.
  const outPadShapes = anchorRel.rowPadShapes;
  const unionKeyNormList = outColTypes.map((t, i): ((v: unknown) => unknown) | undefined =>
    isBpcharTypeName(t) || isBpcharArrayTypeName(t) ? trimBpcharValue : anchorRel.rowKeyNormalizers?.[i]
  );
  const unionKeyNorms = unionKeyNormList.some(Boolean) ? unionKeyNormList : undefined;

  // Collect all physical base tables referenced in `recursiveStmt` (excluding `cteName`)
  const recTables = new Set<string>();
  collectReferencedBaseTablesInStmt(
    recursiveStmt,
    new Set([...env.ctes.keys(), cteName]),
    env.defaultSchema,
    recTables
  );

  // Merge anchor stream (tag="anchor") and all referenced base table streams (tag=`tbl:<key>`)
  // into one stateful incremental semi-naive fixed-point operator via `reduce` keyed by `"0"`!
  type RecInputItem =
    | { kind: "anchor"; corrKey: string; tuple: TupleValues }
    | { kind: "base"; tableKey: string; tuple: TupleValues };

  let combinedInput: IStreamBuilder<KeyValue<string, RecInputItem>> =
    anchorRel.stream.pipe(
      map(([corrKey, tuple]) => [
        "0",
        { kind: "anchor", corrKey, tuple } as RecInputItem,
      ])
    );

  for (const tKey of recTables) {
    const baseEntry = env.baseTableStreams.get(tKey);
    if (!baseEntry) continue;
    const taggedBase = baseEntry.input.pipe(
      map((tuple) => [
        "0",
        { kind: "base", tableKey: tKey, tuple } as RecInputItem,
      ] as KeyValue<string, RecInputItem>)
    );
    combinedInput = combinedInput.pipe(concat(taggedBase));
  }

  const interner = new TupleInterner<KeyValue<string, TupleValues>>();
  const MAX_RECURSIVE_ITERATIONS = 512;

  const fixedPointStream: ScopedStream = combinedInput.pipe(
    env.opReduce((entries) => {
      const anchorByCorr = new Map<string, TupleValues[]>();
      const baseSnapshot = new Map<string, TupleValues[]>();
      for (const tKey of recTables) baseSnapshot.set(tKey, []);

      for (const [item, mult] of entries) {
        if (mult <= 0) continue;
        if (item.kind === "anchor") {
          let list = anchorByCorr.get(item.corrKey);
          if (!list) {
            list = [];
            anchorByCorr.set(item.corrKey, list);
          }
          for (let c = 0; c < mult; c++) list.push(item.tuple);
        } else {
          const list = baseSnapshot.get(item.tableKey)!;
          for (let c = 0; c < mult; c++) list.push(item.tuple);
        }
      }

      if (anchorByCorr.size === 0) return [];

      const finalResults: Array<[KeyValue<string, TupleValues>, number]> = [];
      const mark = interner.beginPass();

      for (const [corrKey, seedTuples] of anchorByCorr) {
        // UNION drops repeats as Postgres compares them: char(n) values without their padding.
        const unionKey = (t: TupleValues): string =>
          unionKeyNorms ? canonicalTupleKey(t.map((v, i) => unionKeyNorms[i]?.(v) ?? v)) : canonicalTupleKey(t);
        const seenUnionKeys = new Set<string>();
        const accumulated: TupleValues[] = [];
        let workingTable: TupleValues[] = [];

        for (const st of seedTuples) {
          const tk = unionKey(st);
          if (!isUnionAll) {
            if (seenUnionKeys.has(tk)) continue;
            seenUnionKeys.add(tk);
          }
          accumulated.push(st);
          workingTable.push(st);
        }

        let iter = 0;
        while (workingTable.length > 0 && iter < MAX_RECURSIVE_ITERATIONS) {
          iter++;
          const stepOut = evaluateOneRecursiveStep(
            cteName,
            outColNames,
            outColTypes,
            outPadShapes,
            workingTable,
            recursiveStmt,
            baseSnapshot,
            env
          );
          env.chargeWork(stepOut.length);
          const nextWorking: TupleValues[] = [];
          for (const row of stepOut) {
            const tk = unionKey(row);
            if (!isUnionAll) {
              if (seenUnionKeys.has(tk)) continue;
              seenUnionKeys.add(tk);
            }
            accumulated.push(row);
            nextWorking.push(row);
          }
          workingTable = nextWorking;
        }

        const counts = new Map<string, { tuple: TupleValues; count: number }>();
        for (const t of accumulated) {
          const tk = canonicalTupleKey(t);
          const ex = counts.get(tk);
          if (ex) ex.count++;
          else counts.set(tk, { tuple: t, count: 1 });
        }
        for (const [tk, entry] of counts) {
          const pair = interner.intern(
            `${corrKey}|${tk}`,
            [corrKey, entry.tuple] as KeyValue<string, TupleValues>,
            mark
          );
          finalResults.push([pair, entry.count]);
        }
      }

      interner.sweep(mark);
      return finalResults;
    }),
    map(([_zero, pair]) => pair)
  );

  const slots: ColumnSlot[] = outColNames.map((name, idx) => ({
    tableAlias: cteName,
    name,
    index: idx,
    ...(outColTypes[idx] ? { typeName: outColTypes[idx] } : {}),
    ...(outPadShapes?.[idx] ? { padShape: outPadShapes[idx] } : {}),
  }));

  return {
    stream: fixedPointStream,
    layout: new RowLayout(slots, { parent: env.domain.outerLayout }),
    outerSlotMap: new Map(),
    outputColumns: outColNames.map((name, idx) => ({ name, typeName: outColTypes[idx] ?? "text" })),
    ...(anchorRel.rowKeyNormalizers ? { rowKeyNormalizers: anchorRel.rowKeyNormalizers } : {}),
    ...(outPadShapes ? { rowPadShapes: outPadShapes } : {}),
  };
}

function evaluateOneRecursiveStep(
  cteName: string,
  cteColNames: readonly string[],
  cteColTypes: ReadonlyArray<string | undefined>,
  ctePadShapes: ReadonlyArray<PadShape | undefined> | undefined,
  workingTuples: readonly TupleValues[],
  recursiveStmt: SelectStmt,
  baseSnapshot: ReadonlyMap<string, TupleValues[]>,
  parentEnv: CompilerEnv
): TupleValues[] {
  const miniGraph = new D2();
  const miniBase = new Map<
    string,
    { relation: RelationInfo; input: RootStreamBuilder<TupleValues> }
  >();
  for (const [tKey, entry] of parentEnv.baseTableStreams) {
    if (baseSnapshot.has(tKey)) {
      miniBase.set(tKey, {
        relation: entry.relation,
        input: miniGraph.newInput<TupleValues>(),
      });
    }
  }
  const miniUnit = miniGraph.newInput<KeyValue<string, TupleValues>>();
  const workingInput = miniGraph.newInput<KeyValue<string, TupleValues>>();

  const cteSlots: ColumnSlot[] = cteColNames.map((name, idx) => ({
    tableAlias: cteName,
    name,
    index: idx,
    ...(cteColTypes[idx] ? { typeName: cteColTypes[idx] } : {}),
    ...(ctePadShapes?.[idx] ? { padShape: ctePadShapes[idx] } : {}),
  }));
  const workingRel: CompiledRelation = {
    stream: workingInput,
    layout: new RowLayout(cteSlots),
    outerSlotMap: new Map(),
    outputColumns: cteColNames.map((name, idx) => ({ name, typeName: cteColTypes[idx] ?? "text" })),
  };

  const miniCtes = new Map<string, CompiledCteEntry>(parentEnv.ctes);
  miniCtes.set(cteName, {
    name: cteName,
    colAliases: cteColNames,
    stmt: recursiveStmt,
    uncorrelated: workingRel,
  });

  const miniEnv: CompilerEnv = {
    ...createInMemoryOperatorBackend(parentEnv.chargeWork),
    graph: miniGraph,
    catalog: parentEnv.catalog,
    defaultSchema: parentEnv.defaultSchema,
    params: parentEnv.params,
    baseTableStreams: miniBase,
    unitInput: miniUnit,
    ctes: miniCtes,
    domain: {
      stream: miniUnit,
      outerLayout: new RowLayout([]),
      corrKeys: [],
    },
    physicalTableOccurrences: parentEnv.physicalTableOccurrences,
    sharedRightTables: new Map(),
    chargeWork: parentEnv.chargeWork,
  };

  const compiledStep = compileSelectStmt(recursiveStmt, miniEnv, true);
  const outRows: TupleValues[] = [];
  compiledStep.stream.pipe(
    consolidate(),
    output((ms) => {
      for (const [[_ck, tuple], mult] of ms.getInner()) {
        for (let c = 0; c < mult; c++) outRows.push(tuple);
      }
    })
  );
  miniGraph.finalize();

  miniUnit.sendData(new MultiSet([[["0", [] as TupleValues], 1]]));
  workingInput.sendData(
    new MultiSet(
      workingTuples.map((t) => [["0", t] as KeyValue<string, TupleValues>, 1])
    )
  );
  for (const [tKey, rows] of baseSnapshot) {
    const inp = miniBase.get(tKey)?.input;
    if (inp && rows.length > 0) {
      inp.sendData(new MultiSet(rows.map((r) => [r, 1])));
    }
  }
  miniGraph.run();
  return outRows;
}

function referencesTableName(node: unknown, targetLower: string): boolean {
  if (!node || typeof node !== "object") return false;
  if (Array.isArray(node)) {
    return node.some((item) => referencesTableName(item, targetLower));
  }
  const rec = node as Record<string, unknown>;
  if ("RangeVar" in rec && rec.RangeVar) {
    const rv = rec.RangeVar as RangeVar;
    if (!rv.schemaname && (rv.relname ?? "").toLowerCase() === targetLower) {
      return true;
    }
  }
  return Object.values(rec).some((v) => referencesTableName(v, targetLower));
}

function collectReferencedBaseTablesInStmt(
  node: unknown,
  cteNames: ReadonlySet<string>,
  defaultSchema: string,
  out: Set<string>
): void {
  if (!node || typeof node !== "object") return;
  if (Array.isArray(node)) {
    for (const item of node) {
      collectReferencedBaseTablesInStmt(item, cteNames, defaultSchema, out);
    }
    return;
  }
  const rec = node as Record<string, unknown>;
  if ("RangeVar" in rec && rec.RangeVar) {
    const rv = rec.RangeVar as RangeVar;
    const relname = rv.relname ?? "";
    if (!rv.schemaname && cteNames.has(relname.toLowerCase())) return;
    out.add(`${rv.schemaname || defaultSchema}.${relname}`);
    return;
  }
  for (const v of Object.values(rec)) {
    if (v && typeof v === "object") {
      collectReferencedBaseTablesInStmt(v, cteNames, defaultSchema, out);
    }
  }
}

// ============================================================================
// Set Operations (`UNION`, `INTERSECT`, `EXCEPT` `[ALL]`) & `VALUES`
// ============================================================================

function compileSetOperation(
  stmt: SelectStmt,
  env: CompilerEnv,
  isRootQuery: boolean
): CompiledRelation {
  if (!stmt.larg || !stmt.rarg) {
    throw new LiveSqlValidationError("Malformed set operation SELECT statement");
  }
  const left = compileSelectStmt(stmt.larg, env, false);
  const right = compileSelectStmt(stmt.rarg, env, false);

  const colCount = left.outputColumns.length;
  if (colCount !== right.outputColumns.length) {
    throw new LiveSqlValidationError(
      `each ${stmt.op?.replace("SETOP_", "") ?? "set"} query must have the same number of columns`
    );
  }

  const op = stmt.op;
  const isAll = Boolean(stmt.all);
  // The output column takes the first typed branch's string type. Under text or varchar a
  // char(n) value of the right branch is converted and loses its padding ('a'::text UNION
  // 'a'::char(3) is one row, 'a'); under char(n) the values are equal without their padding
  // ('a'::char(2) UNION 'a'::char(3) is one row).
  // Arrays alike: text[] UNION char(n)[] is text[], char(n)[] UNION char(m)[] compares the
  // elements without their padding.
  const TEXTLIKE = new Set(["text", "varchar", "character varying", "name"]);
  const TEXTLIKE_ARRAYS = new Set(["text[]", "varchar[]", "_text", "_varchar", "name[]"]);
  const isBpcharOrArray = (t: string | undefined) => isBpcharTypeName(t) || isBpcharArrayTypeName(t);
  // An untyped literal (or NULL) on the left takes the right branch's type, unless the right
  // one is untyped too (then both are text).
  const leftUntyped = left.outputColumns.map(
    (_c, i) => Boolean(left.untypedOutputs?.[i]) && !right.untypedOutputs?.[i]
  );
  const leftToName = left.outputColumns.map(
    (c, i) => isBpcharTypeName(c.typeName) && right.outputColumns[i]?.typeName === "name"
  );
  const useRightType = leftUntyped.map((untyped, i) => untyped || leftToName[i]);
  const rightToText = left.outputColumns.map((c, i) => {
    if (leftUntyped[i]) return false;
    const lt = c.typeName?.toLowerCase() ?? "";
    const rt = right.outputColumns[i]?.typeName;
    return (TEXTLIKE.has(lt) && isBpcharTypeName(rt)) || (TEXTLIKE_ARRAYS.has(lt) && isBpcharArrayTypeName(rt));
  });
  const bpcharSetCols = left.outputColumns.map(
    (c, i) =>
      (!leftToName[i] && isBpcharOrArray(c.typeName)) ||
      ((c.typeName === undefined || leftUntyped[i]) && isBpcharOrArray(right.outputColumns[i]?.typeName))
  );
  const setOutputColumns = left.outputColumns.map((c, i) => {
    const rt = right.outputColumns[i]?.typeName;
    return useRightType[i] && rt !== undefined ? { ...c, typeName: rt } : c;
  });
  // Rows of different field types in one column (ROW(ch) UNION ALL ROW(t)) have no common
  // padding shape: each branch's rows are held as compared, their char(n) fields without the
  // padding, and the column gets no shape (like CASE / COALESCE branches that disagree).
  const objectShape = (s: PadShape | undefined) => (typeof s === "object" ? s : undefined);
  const shapeMismatch = left.outputColumns.map((_c, i) => {
    if (leftUntyped[i] || left.untypedOutputs?.[i] || right.untypedOutputs?.[i]) return false;
    const ls = objectShape(left.rowPadShapes?.[i]);
    const rs = objectShape(right.rowPadShapes?.[i]);
    return (ls !== undefined || rs !== undefined) && JSON.stringify(ls ?? null) !== JSON.stringify(rs ?? null);
  });
  const settleBranch = (
    stream: ScopedStream,
    shapes: CompiledRelation["rowPadShapes"],
    toText: readonly boolean[] | undefined
  ): ScopedStream =>
    stream.pipe(
      map(([corrKey, tuple]) => {
        const next = [...tuple];
        for (let i = 0; i < colCount; i++) {
          if (toText?.[i]) next[i] = trimBpcharValue(next[i]);
          const shape = shapeMismatch[i] ? objectShape(shapes?.[i]) : undefined;
          if (shape !== undefined) next[i] = applyPadShape(shape, next[i]);
        }
        return [corrKey, next] as KeyValue<string, TupleValues>;
      })
    );
  const leftStream: ScopedStream = leftToName.some(Boolean) || shapeMismatch.some((m, i) => m && objectShape(left.rowPadShapes?.[i]))
    ? settleBranch(left.stream, left.rowPadShapes, leftToName)
    : left.stream;
  const rightStream: ScopedStream =
    rightToText.some(Boolean) || shapeMismatch.some((m, i) => m && objectShape(right.rowPadShapes?.[i]))
      ? settleBranch(right.stream, right.rowPadShapes, rightToText)
      : right.stream;
  // A row's char(n) fields compare without their padding too, read by each branch's own field
  // types (record equality needs the same field types on both sides).
  const setRowKey = (proj: TupleValues, rowNorm?: CompiledRelation["rowKeyNormalizers"]): string =>
    canonicalTupleKey(
      bpcharSetCols.some(Boolean) || rowNorm
        ? proj.map((v, i) => (bpcharSetCols[i] ? trimBpcharValue(v) : rowNorm?.[i] ? rowNorm[i]!(v) : v))
        : proj
    );

  // Fast path for `UNION ALL`: direct Z-set sum (`concat`)!
  let combinedStream: ScopedStream;
  if (op === "SETOP_UNION" && isAll) {
    combinedStream = leftStream.pipe(concat(rightStream));
  } else {
    const interner = new TupleInterner<KeyValue<string, TupleValues>>();
    const leftTagged = leftStream.pipe(
      map(([corrKey, tuple]) => {
        const proj = tuple.slice(0, colCount);
        const rowKey = setRowKey(proj, left.rowKeyNormalizers);
        return [
          `${corrKey}|${rowKey}`,
          [0, corrKey, tuple] as [number, string, TupleValues],
        ] as KeyValue<string, [number, string, TupleValues]>;
      })
    );
    const rightTagged = rightStream.pipe(
      map(([corrKey, tuple]) => {
        const proj = tuple.slice(0, colCount);
        const rowKey = setRowKey(proj, right.rowKeyNormalizers);
        return [
          `${corrKey}|${rowKey}`,
          [1, corrKey, tuple] as [number, string, TupleValues],
        ] as KeyValue<string, [number, string, TupleValues]>;
      })
    );

    combinedStream = leftTagged.pipe(
      concat(rightTagged),
      env.opReduce((entries) => {
        let lMult = 0;
        let rMult = 0;
        let sampleCorrKey = "0";
        let sampleTuple: TupleValues | null = null;
        for (const [[side, ck, tup], mult] of entries) {
          if (mult === 0) continue;
          sampleCorrKey = ck;
          if (!sampleTuple || side === 0) sampleTuple = tup;
          if (side === 0) lMult += mult;
          else rMult += mult;
        }
        lMult = Math.max(0, lMult);
        rMult = Math.max(0, rMult);

        let desired = 0;
        if (op === "SETOP_UNION") {
          desired = lMult + rMult > 0 ? 1 : 0;
        } else if (op === "SETOP_INTERSECT") {
          desired = isAll
            ? Math.min(lMult, rMult)
            : lMult > 0 && rMult > 0
              ? 1
              : 0;
        } else if (op === "SETOP_EXCEPT") {
          desired = isAll
            ? Math.max(0, lMult - rMult)
            : lMult > 0 && rMult === 0
              ? 1
              : 0;
        }

        if (desired <= 0 || !sampleTuple) return [];
        const mark = interner.beginPass();
        const pair = interner.intern(
          `${sampleCorrKey}|${canonicalTupleKey(sampleTuple)}`,
          [sampleCorrKey, sampleTuple] as KeyValue<string, TupleValues>,
          mark
        );
        interner.sweep(mark);
        return [[pair, desired]];
      }),
      map(([_k, pair]) => pair)
    );
  }

  // The column of an untyped left literal is typed like the right branch's (ORDER BY reads it),
  // and holds the right branch's rows with their char(n) fields' padding (NULL UNION ROW(ch)).
  const untypedRightShape = (i: number): PadShape | undefined =>
    i < colCount && leftUntyped[i] ? right.rowPadShapes?.[i] : undefined;
  const setLayout = useRightType.some(Boolean) || shapeMismatch.some(Boolean)
    ? new RowLayout(
        left.layout.slots.map((slot, i) => {
          let out = slot;
          if (i < colCount && useRightType[i] && right.outputColumns[i]?.typeName !== undefined) {
            out = { ...out, typeName: right.outputColumns[i]!.typeName };
          }
          const shape = untypedRightShape(i);
          if (shape !== undefined) out = { ...out, padShape: shape };
          if (i < colCount && shapeMismatch[i] && typeof out.padShape === "object") {
            const { padShape: _dropped, ...rest } = out;
            out = rest;
          }
          return out;
        }),
        { parent: left.layout.parent }
      )
    : left.layout;
  const setPadShapes = Array.from({ length: colCount }, (_, i) =>
    shapeMismatch[i] ? undefined : untypedRightShape(i) ?? left.rowPadShapes?.[i]
  );
  const setKeyNorms = Array.from({ length: colCount }, (_, i) =>
    shapeMismatch[i]
      ? undefined
      : untypedRightShape(i) !== undefined
        ? right.rowKeyNormalizers?.[i]
        : left.rowKeyNormalizers?.[i]
  );
  let resultRel: CompiledRelation = {
    stream: combinedStream,
    layout: setLayout,
    outerSlotMap: left.outerSlotMap,
    outputColumns: setOutputColumns,
    ...(setKeyNorms.some(Boolean) ? { rowKeyNormalizers: setKeyNorms } : {}),
    ...(setPadShapes.some(Boolean) ? { rowPadShapes: setPadShapes } : {}),
  };

  // Top-level `ORDER BY` / `LIMIT` / `OFFSET` attached to the set operation (`(SELECT ...) UNION (SELECT ...) ORDER BY 1 LIMIT 5`)
  if (
    (stmt.sortClause && stmt.sortClause.length > 0) ||
    stmt.limitCount ||
    stmt.limitOffset
  ) {
    const ctx: EvalContext = {
      layout: resultRel.layout,
      params: env.params,
      outerSlotMap: resultRel.outerSlotMap,
    };
    const resolvedSort = resolveSortClauseOrdinals(
      stmt.sortClause ?? [],
      0,
      colCount,
      left.outputColumns.map((c, idx) => ({
        name: c.name,
        expr: makeLocalSlotRefNode("", c.name),
        fromStarSlotIndex: idx,
      }))
    );
    const sortCmp =
      resolvedSort.length > 0
        ? buildTupleSortComparator(resolvedSort, ctx)
        : undefined;

    if (stmt.limitCount || stmt.limitOffset) {
      resultRel = {
        ...resultRel,
        stream: resultRel.stream.pipe(
          env.opTopK(resolvedSort, stmt.limitCount, stmt.limitOffset, ctx)
        ),
      };
    }

    if (isRootQuery && sortCmp) {
      resultRel = {
        ...resultRel,
        outputComparator: sortCmp,
        outputSortKey: buildTupleSortKeyEncoder(resolvedSort, ctx),
      };
    }
  }

  return resultRel;
}

function isBpcharArrayTypeName(t: string | undefined): boolean {
  const n = t?.toLowerCase();
  return n === "bpchar[]" || n === "_bpchar";
}

/** The char(n) or varchar (array) type of a VALUES column: its first typed cell's. */
function valuesColumnStringType(
  rowsNodes: readonly (readonly Node[])[],
  col: number,
  ctx: EvalContext
): string | undefined {
  for (const row of rowsNodes) {
    const cell = row[col];
    if (!cell) continue;
    const kind = stringKindOf(cell, ctx);
    if (kind === "bpchar" || kind === "varchar") return kind;
    const arrayKind = arrayStringKind(cell, ctx);
    if (arrayKind === "bpchar" || arrayKind === "varchar") return `${arrayKind}[]`;
    if (kind === "unknown") continue;
    return undefined;
  }
  return undefined;
}

/** The `headers.sort_key` counterpart of `buildTupleSortComparator`: same expressions, same order. */
function buildTupleSortKeyEncoder(
  sortClause: readonly Node[],
  ctx: EvalContext
): (tuple: TupleValues) => string {
  const exprs: Node[] = [];
  const columns: SortKeyColumn[] = [];
  for (const n of sortClause) {
    if (!("SortBy" in n) || !n.SortBy || !n.SortBy.node) continue;
    exprs.push(n.SortBy.node);
    columns.push({
      dir: n.SortBy.sortby_dir === "SORTBY_DESC" ? "desc" : "asc",
      nulls:
        n.SortBy.sortby_nulls === "SORTBY_NULLS_FIRST"
          ? "first"
          : n.SortBy.sortby_nulls === "SORTBY_NULLS_LAST"
            ? "last"
            : undefined,
    });
  }
  const values = new Array<unknown>(exprs.length);
  return (tuple) => {
    for (let i = 0; i < exprs.length; i++) {
      values[i] = evalSqlExpr(exprs[i]!, tuple, ctx);
    }
    return encodeRowSortKey(values, columns);
  };
}

function compileValuesStmt(
  stmt: SelectStmt,
  env: CompilerEnv,
  isRootQuery: boolean
): CompiledRelation {
  const rowsNodes = (stmt.valuesLists ?? []).map((rowNode) => {
    if (Array.isArray(rowNode)) return rowNode as Node[];
    const r = rowNode as Node;
    if ("List" in r && r.List?.items) return r.List.items;
    return [r];
  });

  const colCount = rowsNodes[0]?.length ?? 0;
  const colNames = Array.from({ length: colCount }, (_, i) => `column${i + 1}`);
  const corrKeys = env.domain.corrKeys;

  const outerSlotMap = new Map<string, number>();
  for (let c = 0; c < corrKeys.length; c++) {
    outerSlotMap.set(corrKeys[c]!, colCount + c);
  }

  // Evaluate each VALUES row against the domain stream `[corrKey, corrTuple]`
  const domainEvalLayout = new RowLayout([], { parent: env.domain.outerLayout });
  const domainSlotMap = new Map<string, number>();
  for (let c = 0; c < corrKeys.length; c++) {
    domainSlotMap.set(corrKeys[c]!, c);
  }
  const domainCtx: EvalContext = {
    layout: domainEvalLayout,
    params: env.params,
    outerSlotMap: domainSlotMap,
  };

  // A column takes the type of its first typed cell, as Postgres resolves it. A char(n)
  // column holds its cells padded (read without the padding, sent with it); in a varchar or
  // text column a char(n) cell is converted and loses its padding.
  const colTypes = colNames.map((_, i) => valuesColumnStringType(rowsNodes, i, domainCtx));
  // ROW(ch) cells keep their char(n) fields' padding too; the slot is read without it. Only
  // when every non-NULL cell has the same row shape: a ROW(t) cell next to a ROW(ch) cell keeps
  // its text field as is, so cells of mixed field types are held as evaluated.
  const colShapes = colNames.map((_, i) => agreedBranchShape(rowsNodes.map((row) => row[i]), domainCtx));
  const paddedCols = colTypes.map((t, i) => t === "bpchar" || t === "bpchar[]" || colShapes[i] !== undefined);

  const slots: ColumnSlot[] = colNames.map((name, idx) => ({
    tableAlias: `__select_${idx}__`,
    name,
    index: idx,
    ...withTypeName(colTypes[idx]),
    ...withPadShape(colShapes[idx]),
  }));
  for (let c = 0; c < corrKeys.length; c++) {
    slots.push({
      tableAlias: "",
      name: `__corr_${c}`,
      index: colCount + c,
      hiddenFromStar: true,
      internal: true,
    });
  }
  const layout = new RowLayout(slots, { parent: env.domain.outerLayout });

  let combined: ScopedStream | null = null;
  for (const rowExprs of rowsNodes) {
    const rowStream: ScopedStream = env.domain.stream.pipe(
      map(([corrKey, corrTuple]) => {
        const out = new Array<unknown>(colCount + corrKeys.length);
        for (let i = 0; i < colCount; i++) {
          out[i] = paddedCols[i]
            ? evalOutputExpr(rowExprs[i], corrTuple, domainCtx)
            : evalSqlExpr(rowExprs[i], corrTuple, domainCtx);
        }
        for (let c = 0; c < corrKeys.length; c++) {
          out[colCount + c] = corrTuple[c];
        }
        return [corrKey, out] as KeyValue<string, TupleValues>;
      })
    );
    combined = combined ? combined.pipe(concat(rowStream)) : rowStream;
  }

  let resultRel: CompiledRelation = {
    stream: combined ?? env.domain.stream,
    layout,
    outerSlotMap,
    outputColumns: colNames.map((name, i) => ({ name, typeName: colTypes[i] ?? "text" })),
    // Scalar and IN/ANY subqueries over VALUES compare its ROW(ch) cells without the padding.
    ...(colShapes.some(Boolean)
      ? {
          rowPadShapes: colShapes,
          rowKeyNormalizers: colShapes.map((shape) => (shape ? (v: unknown) => applyPadShape(shape, v) : undefined)),
        }
      : {}),
  };

  if (
    (stmt.sortClause && stmt.sortClause.length > 0) ||
    stmt.limitCount ||
    stmt.limitOffset
  ) {
    const ctx: EvalContext = {
      layout: resultRel.layout,
      params: env.params,
      outerSlotMap: resultRel.outerSlotMap,
    };
    const resolvedSort = resolveSortClauseOrdinals(
      stmt.sortClause ?? [],
      0,
      colCount,
      colNames.map((name, idx) => ({
        name,
        expr: makeLocalSlotRefNode("", name),
        fromStarSlotIndex: idx,
      }))
    );
    const sortCmp =
      resolvedSort.length > 0
        ? buildTupleSortComparator(resolvedSort, ctx)
        : undefined;

    if (stmt.limitCount || stmt.limitOffset) {
      resultRel = {
        ...resultRel,
        stream: resultRel.stream.pipe(
          env.opTopK(resolvedSort, stmt.limitCount, stmt.limitOffset, ctx)
        ),
      };
    }

    if (isRootQuery && sortCmp) {
      resultRel = {
        ...resultRel,
        outputComparator: sortCmp,
        outputSortKey: buildTupleSortKeyEncoder(resolvedSort, ctx),
      };
    }
  }

  return resultRel;
}

// ============================================================================
// `FROM` Clause & Joins (`INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`, `NATURAL`, `USING`, `LATERAL`)
// ============================================================================

function compileFromClause(
  fromClause: readonly Node[] | undefined,
  env: CompilerEnv
): CompiledRelation {
  if (!fromClause || fromClause.length === 0) {
    // Empty FROM (`SELECT 1`, `LATERAL (SELECT a.i)`): 1 row per active correlation tuple!
    const corrKeys = env.domain.corrKeys;
    const slots: ColumnSlot[] = corrKeys.map((_k, idx) => ({
      tableAlias: "",
      name: `__corr_${idx}`,
      index: idx,
      hiddenFromStar: true,
      internal: true,
    }));
    const outerSlotMap = new Map<string, number>();
    for (let c = 0; c < corrKeys.length; c++) {
      outerSlotMap.set(corrKeys[c]!, c);
    }
    return {
      stream: env.domain.stream,
      layout: new RowLayout(slots, { parent: env.domain.outerLayout }),
      outerSlotMap,
      outputColumns: [],
    };
  }

  let acc = compileFromItem(fromClause[0]!, env, null);
  for (let i = 1; i < fromClause.length; i++) {
    const nextItem = fromClause[i]!;
    // Check if `nextItem` is a `LATERAL` subquery/function referencing `acc`!
    if (isLateralFromItem(nextItem)) {
      acc = compileLateralJoin(acc, nextItem, "JOIN_INNER", undefined, env);
    } else {
      const right = compileFromItem(nextItem, env, null);
      acc = combineStreamsWithJoin(acc, right, "JOIN_INNER", undefined, undefined, false, env);
    }
  }
  return acc;
}

function isLateralFromItem(node: Node): boolean {
  if ("RangeSubselect" in node && node.RangeSubselect?.lateral) return true;
  if ("RangeFunction" in node && node.RangeFunction?.lateral) return true;
  return false;
}

function compileFromItem(
  node: Node,
  env: CompilerEnv,
  _leftLateralScope: CompiledRelation | null
): CompiledRelation {
  if ("RangeVar" in node && node.RangeVar) {
    return compileRangeVar(node.RangeVar, env);
  }
  if ("JoinExpr" in node && node.JoinExpr) {
    return compileJoinExpr(node.JoinExpr, env);
  }
  if ("RangeSubselect" in node && node.RangeSubselect) {
    return compileRangeSubselect(node.RangeSubselect, env);
  }
  if ("RangeFunction" in node && node.RangeFunction) {
    return compileRangeFunction(node.RangeFunction, env);
  }
  throw new LiveSqlValidationError("Unsupported FROM clause item");
}

function compileRangeVar(rv: RangeVar, env: CompilerEnv): CompiledRelation {
  const relname = rv.relname ?? "";
  const aliasName = rv.alias?.aliasname ?? relname;
  const colAliases = rv.alias?.colnames
    ? extractStringList(rv.alias.colnames)
    : undefined;

  // Check CTE reference first
  if (!rv.schemaname && env.ctes.has(relname.toLowerCase())) {
    const cteEntry = env.ctes.get(relname.toLowerCase())!;
    let cteRel: CompiledRelation;
    if (env.domain.corrKeys.length === 0) {
      if (!cteEntry.uncorrelated) {
        cteEntry.uncorrelated = compileSelectStmt(cteEntry.stmt, env, false);
      }
      cteRel = cteEntry.uncorrelated;
    } else {
      cteRel = compileSelectStmt(cteEntry.stmt, env, false);
    }
    return reAliasRelation(cteRel, aliasName, colAliases ?? cteEntry.colAliases);
  }

  const schema = rv.schemaname || env.defaultSchema;
  const tableKey = `${schema}.${relname}`;
  const baseEntry = env.baseTableStreams.get(tableKey);
  if (!baseEntry) {
    throw new LiveSqlValidationError(`relation "${tableKey}" is not registered`);
  }

  const cols = baseEntry.relation.columns;
  const colCount = cols.length;
  if (colAliases && colAliases.length > colCount) {
    throw new LiveSqlValidationError(
      `table "${aliasName}" has ${colCount} columns available but ${colAliases.length} columns specified`
    );
  }
  const corrKeys = env.domain.corrKeys;

  const slots: ColumnSlot[] = cols.map((col, idx) => ({
    tableAlias: aliasName,
    name: colAliases?.[idx] ?? col.name,
    index: idx,
    typeName: (col.dimensions ?? 0) > 0 ? `${col.typeName}[]` : col.typeName,
  }));
  const outerSlotMap = new Map<string, number>();
  for (let c = 0; c < corrKeys.length; c++) {
    slots.push({
      tableAlias: "",
      name: `__corr_${c}`,
      index: colCount + c,
      hiddenFromStar: true,
      internal: true,
    });
    outerSlotMap.set(corrKeys[c]!, colCount + c);
  }

  const pkIndices: number[] = [];
  cols.forEach((c, idx) => {
    if (c.isKey) pkIndices.push(idx);
  });

  if (corrKeys.length === 0) {
    const stream: ScopedStream = baseEntry.input.pipe(
      map((tuple) => ["0", tuple] as KeyValue<string, TupleValues>)
    );
    return {
      stream,
      layout: new RowLayout(slots, { parent: env.domain.outerLayout }),
      outerSlotMap,
      outputColumns: cols.map((c, idx) => ({
        name: colAliases?.[idx] ?? c.name,
        typeName: (c.dimensions ?? 0) > 0 ? `${c.typeName}[]` : c.typeName,
      })),
      semanticKeyIndices: pkIndices.length > 0 ? pkIndices : undefined,
      directBaseTable: !colAliases
        ? { tableKey, relation: baseEntry.relation }
        : undefined,
    };
  }

  // Correlated scope: cross-bind with active correlation domain `env.domain.stream`
  // (note: `optimizeCorrelatedSingleTableScan` in `compileCorrelatedSubquery` uses direct indexed equijoin when WHERE has `inner.col = outer.col`!)
  const domainKeyed = env.domain.stream.pipe(
    map(([corrKey, corrTuple]) => [
      "0",
      [corrKey, corrTuple] as [string, TupleValues],
    ] as KeyValue<string, [string, TupleValues]>)
  );
  const tableKeyed = baseEntry.input.pipe(
    map((tuple) => ["0", tuple] as KeyValue<string, TupleValues>)
  );

  const stream: ScopedStream = domainKeyed.pipe(
    env.opJoin(tableKeyed, "inner"),
    map(([_z, [domPair, tblTuple]]) => {
      const [corrKey, corrTuple] = domPair!;
      const t = tblTuple!;
      const out = new Array<unknown>(colCount + corrKeys.length);
      for (let i = 0; i < colCount; i++) out[i] = t[i];
      for (let c = 0; c < corrKeys.length; c++) out[colCount + c] = corrTuple[c];
      return [corrKey, out] as KeyValue<string, TupleValues>;
    })
  );

  return {
    stream,
    layout: new RowLayout(slots, { parent: env.domain.outerLayout }),
    outerSlotMap,
    outputColumns: cols.map((c, idx) => ({
      name: colAliases?.[idx] ?? c.name,
      typeName: (c.dimensions ?? 0) > 0 ? `${c.typeName}[]` : c.typeName,
    })),
  };
}

function reAliasRelation(
  rel: CompiledRelation,
  aliasName: string,
  colAliases?: readonly string[]
): CompiledRelation {
  const visibleCount = rel.outputColumns.length;
  if (colAliases && colAliases.length > visibleCount) {
    throw new LiveSqlValidationError(
      `table "${aliasName}" has ${visibleCount} columns available but ${colAliases.length} columns specified`
    );
  }
  const newSlots: ColumnSlot[] = rel.layout.slots.map((s, idx) => {
    if (s.internal || idx >= visibleCount) return s;
    return {
      ...s,
      tableAlias: aliasName,
      name: colAliases?.[idx] ?? s.name,
    };
  });
  return {
    ...rel,
    layout: new RowLayout(newSlots, { parent: rel.layout.parent }),
    outputColumns: rel.outputColumns.map((c, idx) => ({
      ...c,
      name: colAliases?.[idx] ?? c.name,
    })),
  };
}

function compileRangeSubselect(
  rs: RangeSubselect,
  env: CompilerEnv
): CompiledRelation {
  if (!rs.subquery || !("SelectStmt" in rs.subquery) || !rs.subquery.SelectStmt) {
    throw new LiveSqlValidationError("Malformed subquery in FROM clause");
  }
  const aliasName = rs.alias?.aliasname ?? "__subquery__";
  const colAliases = rs.alias?.colnames
    ? extractStringList(rs.alias.colnames)
    : undefined;
  const subRel = compileSelectStmt(rs.subquery.SelectStmt, env, false);
  return reAliasRelation(subRel, aliasName, colAliases);
}

function flatMapLinearStream<In, Out>(
  fn: (item: In) => ReadonlyArray<Out>
): PipedOperator<In, Out> {
  return (stream) => {
    const reader = stream.connectReader();
    const outStream = stream.graph.newInput<Out>();
    const operator = {
      hasPendingWork(): boolean {
        return !reader.isEmpty();
      },
      run(): void {
        const out: Array<[Out, number]> = [];
        for (const msg of reader.drain()) {
          for (const [item, mult] of msg.getInner()) {
            if (mult === 0) continue;
            const mapped = fn(item);
            for (let i = 0; i < mapped.length; i++) {
              out.push([mapped[i]!, mult]);
            }
          }
        }
        if (out.length > 0) {
          outStream.writer.sendData(new MultiSet(out));
        }
      },
    };
    stream.graph.addOperator(
      operator as unknown as Parameters<typeof stream.graph.addOperator>[0]
    );
    return outStream;
  };
}

function compileRangeFunction(
  rf: RangeFunction,
  env: CompilerEnv
): CompiledRelation {
  const aliasName = rf.alias?.aliasname ?? "";
  const colAliases = rf.alias?.colnames
    ? extractStringList(rf.alias.colnames)
    : undefined;

  // `rf.functions` contains `List` items where item[0] is `FuncCall`
  const firstItem = rf.functions?.[0];
  let fc: FuncCall | null = null;
  if (firstItem && "List" in firstItem && firstItem.List?.items?.[0]) {
    const fnNode = firstItem.List.items[0];
    if ("FuncCall" in fnNode && fnNode.FuncCall) {
      fc = fnNode.FuncCall;
    }
  }
  if (!fc) {
    throw new LiveSqlValidationError("Unsupported set-returning function in FROM clause");
  }

  const fnName = extractQualifiedNameLast(fc.funcname).toLowerCase();
  const outColName = colAliases?.[0] ?? (aliasName || fnName);
  const corrKeys = env.domain.corrKeys;

  const domainEvalLayout = new RowLayout([], { parent: env.domain.outerLayout });
  const domainSlotMap = new Map<string, number>();
  for (let c = 0; c < corrKeys.length; c++) {
    domainSlotMap.set(corrKeys[c]!, c);
  }
  const domainCtx: EvalContext = {
    layout: domainEvalLayout,
    params: env.params,
    outerSlotMap: domainSlotMap,
  };

  // unnest(char(n)[]) gives char(n) values: read with their padding into a bpchar slot (#309).
  // unnest(varchar[]) gives varchar values, which compare with char(n) as char(n).
  const unnestElementKind =
    fnName === "unnest" && fc.args?.length === 1 ? arrayStringKind(fc.args[0], domainCtx) : "other";
  const bpcharElements = unnestElementKind === "bpchar";
  const varcharElements = unnestElementKind === "varchar";
  const stream: ScopedStream = env.domain.stream.pipe(
    flatMapLinearStream(([corrKey, corrTuple]) => {
      const args = (fc.args ?? []).map((a) =>
        bpcharElements ? evalOutputExpr(a, corrTuple, domainCtx) : evalSqlExpr(a, corrTuple, domainCtx)
      );
      const generatedValues = evaluateSetReturningFunction(
        fnName,
        args,
        env.chargeWork
      );
      const rows = new Array<KeyValue<string, TupleValues>>(
        generatedValues.length
      );
      for (let i = 0; i < generatedValues.length; i++) {
        const row = new Array<unknown>(1 + corrKeys.length);
        row[0] = generatedValues[i];
        for (let c = 0; c < corrKeys.length; c++) {
          row[1 + c] = corrTuple[c];
        }
        rows[i] = [corrKey, row];
      }
      return rows;
    })
  );

  const slots: ColumnSlot[] = [
    {
      tableAlias: aliasName || fnName,
      name: outColName,
      index: 0,
      ...(bpcharElements ? { typeName: "bpchar" } : {}),
      ...(varcharElements ? { typeName: "varchar" } : {}),
    },
  ];
  const outerSlotMap = new Map<string, number>();
  for (let c = 0; c < corrKeys.length; c++) {
    slots.push({
      tableAlias: "",
      name: `__corr_${c}`,
      index: 1 + c,
      hiddenFromStar: true,
      internal: true,
    });
    outerSlotMap.set(corrKeys[c]!, 1 + c);
  }

  return {
    stream,
    layout: new RowLayout(slots, { parent: env.domain.outerLayout }),
    outerSlotMap,
    outputColumns: [{ name: outColName, typeName: "text" }],
  };
}

function evaluateSetReturningFunction(
  fnName: string,
  args: readonly unknown[],
  chargeWork?: (units: number) => void
): unknown[] {
  if (fnName === "generate_series") {
    if (args[0] === null || args[0] === undefined || args[1] === null || args[1] === undefined) {
      return [];
    }
    const start = Number(args[0]);
    const stop = Number(args[1]);
    const step = args.length >= 3 ? Number(args[2]) : 1;
    if (
      step === 0 ||
      !Number.isFinite(start) ||
      !Number.isFinite(stop) ||
      !Number.isFinite(step)
    ) {
      throw new LiveSqlValidationError("step size cannot equal zero in generate_series");
    }
    const MAX_SERIES = 100_000;
    const expectedLen =
      (step > 0 && start > stop) || (step < 0 && start < stop)
        ? 0
        : Math.floor((stop - start) / step) + 1;
    if (expectedLen > MAX_SERIES) {
      throw new LiveSqlValidationError(
        `generate_series() result (${expectedLen} rows) exceeds maximum live query series size (${MAX_SERIES})`
      );
    }
    if (expectedLen > 0) {
      chargeWork?.(expectedLen);
    }
    const out: number[] = [];
    if (step > 0) {
      for (let v = start; v <= stop && out.length < MAX_SERIES; v += step) {
        out.push(v);
      }
    } else {
      for (let v = start; v >= stop && out.length < MAX_SERIES; v += step) {
        out.push(v);
      }
    }
    return out;
  }

  if (fnName === "unnest") {
    const arr = args[0];
    if (arr === null || arr === undefined) return [];
    const list = Array.isArray(arr) ? arr : [arr];
    chargeWork?.(list.length);
    return list;
  }

  throw new LiveSqlValidationError(
    `Unsupported set-returning function "${fnName}()"`
  );
}

function compileJoinExpr(j: JoinExpr, env: CompilerEnv): CompiledRelation {
  if (!j.larg || !j.rarg) {
    throw new LiveSqlValidationError("Malformed JOIN expression");
  }
  const left = compileFromItem(j.larg, env, null);
  const joinType = (j.jointype ?? "JOIN_INNER") as
    | "JOIN_INNER"
    | "JOIN_LEFT"
    | "JOIN_RIGHT"
    | "JOIN_FULL";

  if (isLateralFromItem(j.rarg)) {
    if (joinType !== "JOIN_INNER" && joinType !== "JOIN_LEFT") {
      throw new LiveSqlValidationError(
        "The lateral reference cannot be used with RIGHT or FULL JOIN"
      );
    }
    return compileLateralJoin(left, j.rarg, joinType, j.quals, env);
  }

  const right = compileFromItem(j.rarg, env, null);
  const usingCols = j.usingClause
    ? extractStringList(j.usingClause)
    : undefined;

  return combineStreamsWithJoin(
    left,
    right,
    joinType,
    j.quals,
    usingCols,
    Boolean(j.isNatural),
    env
  );
}

function compileLateralJoin(
  left: CompiledRelation,
  rightNode: Node,
  joinType: "JOIN_INNER" | "JOIN_LEFT",
  quals: Node | undefined,
  env: CompilerEnv
): CompiledRelation {
  // Build a child `DomainContext` exposing all visible left columns + any enclosing outer correlation slots!
  const leftWidth = left.layout.width;
  const childCorrKeys: string[] = [];
  const extractIndices: number[] = [];

  for (const slot of left.layout.slots) {
    if (slot.internal) continue;
    childCorrKeys.push(`1:${slot.index}`);
    extractIndices.push(slot.index);
  }
  for (const [parentKey, slotIdx] of left.outerSlotMap) {
    const [dStr, origIdx] = parentKey.split(":");
    const bumpedKey = `${Number(dStr) + 1}:${origIdx}`;
    childCorrKeys.push(bumpedKey);
    extractIndices.push(slotIdx);
  }

  // Careful! Remember in `@tanstack/db-ivm`, `DistinctOperator` outputs `[hashedNumber, input[1]]`!
  // So to preserve `[dKey, vals]`, pass `[0, [dKey, vals]]` into `distinct`!
  const cleanDomainStream: ScopedStream = left.stream.pipe(
    map(([corrKey, leftTuple]) => {
      const vals = extractIndices.map((idx) => leftTuple[idx]);
      const dKey = `${corrKey}|${canonicalTupleKey(vals)}`;
      return [0, [dKey, vals] as KeyValue<string, TupleValues>] as KeyValue<
        number,
        KeyValue<string, TupleValues>
      >;
    }),
    env.opDistinct(([_z, [dKey]]) => dKey),
    map(([_h, pair]) => pair)
  );

  const childEnv: CompilerEnv = {
    ...env,
    domain: {
      stream: cleanDomainStream,
      outerLayout: left.layout,
      corrKeys: childCorrKeys,
    },
  };

  let rightRel: CompiledRelation;
  if ("RangeSubselect" in rightNode && rightNode.RangeSubselect) {
    rightRel = compileRangeSubselect(rightNode.RangeSubselect, childEnv);
  } else if ("RangeFunction" in rightNode && rightNode.RangeFunction) {
    rightRel = compileRangeFunction(rightNode.RangeFunction, childEnv);
  } else {
    throw new LiveSqlValidationError("Unsupported LATERAL FROM item");
  }

  const rightVisibleCount = rightRel.outputColumns.length;

  // Join `left` and `rightRel` on `dKey`!
  const leftKeyed = left.stream.pipe(
    map(([corrKey, leftTuple]) => {
      const vals = extractIndices.map((idx) => leftTuple[idx]);
      const dKey = `${corrKey}|${canonicalTupleKey(vals)}`;
      return [
        dKey,
        [corrKey, leftTuple] as [string, TupleValues],
      ] as KeyValue<string, [string, TupleValues]>;
    })
  );

  const rightKeyed = rightRel.stream.pipe(
    map(([dKey, rightTuple]) => [
      dKey,
      rightTuple.slice(0, rightVisibleCount),
    ] as KeyValue<string, TupleValues>)
  );

  // Build merged layout (`left` slots + `rightRel` visible slots)
  const mergedSlots: ColumnSlot[] = left.layout.slots.map((s) => ({ ...s }));
  for (let i = 0; i < rightVisibleCount; i++) {
    const rs = rightRel.layout.slots[i]!;
    mergedSlots.push({
      tableAlias: rs.tableAlias,
      name: rs.name,
      index: leftWidth + i,
      // The type, so a char(n) value from the lateral side is read without its padding (#309).
      ...(rs.typeName !== undefined ? { typeName: rs.typeName } : {}),
      ...(rs.padShape !== undefined ? { padShape: rs.padShape } : {}),
    });
  }
  const mergedLayout = new RowLayout(mergedSlots, {
    parent: env.domain.outerLayout,
  });
  checkTemporalConstants(quals, mergedLayout, env.params);

  if (joinType === "JOIN_INNER" || !quals) {
    const ivmMode = joinType === "JOIN_LEFT" ? "left" : "inner";
    let joined: ScopedStream = leftKeyed.pipe(
      env.opJoin(rightKeyed, ivmMode),
      map(([_dKey, [lPair, rTup]]) => {
        const [corrKey, lTup] = lPair!;
        const out = new Array<unknown>(leftWidth + rightVisibleCount);
        for (let i = 0; i < leftWidth; i++) out[i] = lTup[i];
        for (let i = 0; i < rightVisibleCount; i++) {
          out[leftWidth + i] = rTup ? rTup[i] : null;
        }
        return [corrKey, out] as KeyValue<string, TupleValues>;
      })
    );

    if (quals) {
      const withSub = attachExpressionSublinks(
        {
          stream: joined,
          layout: mergedLayout,
          outerSlotMap: left.outerSlotMap,
          outputColumns: [],
        },
        [quals],
        env
      );
      const qCtx: EvalContext = {
        layout: withSub.rel.layout,
        params: env.params,
        outerSlotMap: withSub.rel.outerSlotMap,
        sublinkSlotMap: withSub.sublinkSlotMap,
      };
      joined = withSub.rel.stream.pipe(
        filter(([_ck, tup]) => evalSqlPredicate(quals, tup, qCtx)),
        map(([ck, tup]) => [ck, tup.slice(0, leftWidth + rightVisibleCount)])
      );
    }

    return {
      stream: joined,
      layout: mergedLayout,
      outerSlotMap: left.outerSlotMap,
      outputColumns: [...left.outputColumns, ...rightRel.outputColumns],
    };
  }

  // `LEFT JOIN LATERAL ... ON quals`: inner-match filtered by `quals` UNION unmatched left rows via `anti` join!
  let innerMatched: ScopedStream = leftKeyed.pipe(
    env.opJoin(rightKeyed, "inner"),
    map(([_dKey, [lPair, rTup]]) => {
      const [corrKey, lTup] = lPair!;
      const out = new Array<unknown>(leftWidth + rightVisibleCount);
      for (let i = 0; i < leftWidth; i++) out[i] = lTup[i];
      for (let i = 0; i < rightVisibleCount; i++) out[leftWidth + i] = rTup![i];
      return [corrKey, out] as KeyValue<string, TupleValues>;
    })
  );

  const withSub = attachExpressionSublinks(
    {
      stream: innerMatched,
      layout: mergedLayout,
      outerSlotMap: left.outerSlotMap,
      outputColumns: [],
    },
    [quals],
    env
  );
  const qCtx: EvalContext = {
    layout: withSub.rel.layout,
    params: env.params,
    outerSlotMap: withSub.rel.outerSlotMap,
    sublinkSlotMap: withSub.sublinkSlotMap,
  };
  innerMatched = withSub.rel.stream.pipe(
    filter(([_ck, tup]) => evalSqlPredicate(quals, tup, qCtx)),
    map(([ck, tup]) => [ck, tup.slice(0, leftWidth + rightVisibleCount)])
  );

  const leftByRowKey = left.stream.pipe(
    map(([ck, lTup]) => [
      `${ck}|${canonicalTupleKey(lTup)}`,
      [ck, lTup] as [string, TupleValues],
    ] as KeyValue<string, [string, TupleValues]>)
  );
  const matchedLeftKeys = innerMatched.pipe(
    map(([ck, mTup]) => [
      `${ck}|${canonicalTupleKey(mTup.slice(0, leftWidth))}`,
      1,
    ] as KeyValue<string, number>)
  );
  const unmatchedLeft: ScopedStream = leftByRowKey.pipe(
    env.opJoin(matchedLeftKeys, "anti"),
    map(([_rk, [lPair]]) => {
      const [ck, lTup] = lPair!;
      const out = new Array<unknown>(leftWidth + rightVisibleCount);
      for (let i = 0; i < leftWidth; i++) out[i] = lTup[i];
      for (let i = 0; i < rightVisibleCount; i++) out[leftWidth + i] = null;
      return [ck, out] as KeyValue<string, TupleValues>;
    })
  );

  return {
    stream: innerMatched.pipe(concat(unmatchedLeft)),
    layout: mergedLayout,
    outerSlotMap: left.outerSlotMap,
    outputColumns: [...left.outputColumns, ...rightRel.outputColumns],
  };
}

interface EquiJoinPair {
  readonly leftExpr: Node;
  readonly rightExpr: Node;
  readonly nullMatchesNull: boolean; // true for `IS NOT DISTINCT FROM`, false for `=`
}

function combineStreamsWithJoin(
  left: CompiledRelation,
  right: CompiledRelation,
  joinType: "JOIN_INNER" | "JOIN_LEFT" | "JOIN_RIGHT" | "JOIN_FULL",
  quals: Node | undefined,
  usingColsInput: readonly string[] | undefined,
  isNatural: boolean,
  env: CompilerEnv,
  resolvedPairs: EquiJoinPair[] = []
): CompiledRelation {
  let usingCols = usingColsInput;
  if (isNatural) {
    const leftVisible = left.layout.expandStar();
    // Names are compared as Postgres does, exactly: `"Id"` and `id` differ (#118).
    const rightVisibleNames = new Set(
      right.layout.expandStar().map((c) => c.name)
    );
    const common: string[] = [];
    const seen = new Set<string>();
    for (const lc of leftVisible) {
      if (rightVisibleNames.has(lc.name) && !seen.has(lc.name)) {
        seen.add(lc.name);
        common.push(lc.name);
      }
    }
    if (common.length > 0) {
      usingCols = common;
    }
  }

  // Determine merged layout (`USING` / `NATURAL` puts coalesced common columns first!)
  const leftVisibleCount = left.layout.slots.filter((s) => !s.internal).length;
  const rightVisibleSlots = right.layout.slots.filter((s) => !s.internal);
  const leftFullWidth = left.layout.width;
  const rightFullWidth = right.layout.width;

  const usingResolved: Array<{
    name: string;
    leftIdx: number;
    rightIdx: number;
    /** The merged column is char(n): the left one is and the right is a string type (#309). */
    bpchar?: boolean;
    /** The right column is char(n) but the merged one is not: its value loses the padding. */
    trimRight?: boolean;
    /** The left column is char(n) but the merged one is a name: its value loses the padding. */
    trimLeft?: boolean;
    /** The merged column is varchar: the left one is and the right is a string type. */
    varchar?: boolean;
    /** The merged column is name: char(n) and varchar convert to name but not back. */
    pgName?: boolean;
    /** The merged column is a char(n)[] or varchar[] (both sides are, other pairs have no `=`). */
    arrayType?: string;
    /** The merged column holds rows with padded char(n) fields, as its inputs do. */
    padShape?: PadShape;
    /**
     * The inputs hold rows of different field types (a FULL JOIN can merge ROW(1, ch) with
     * ROW(2, t)): each side's value is held as compared, without its padding, under no shape.
     */
    leftShape?: PadShape;
    rightShape?: PadShape;
  }> = [];

  if (usingCols && usingCols.length > 0) {
    for (const colName of usingCols) {
      const lRes = left.layout.resolve(undefined, colName);
      const rRes = right.layout.resolve(undefined, colName);
      if (lRes.kind !== "local") {
        throw new LiveSqlValidationError(
          `column "${colName}" specified in USING clause does not exist in left table`
        );
      }
      if (rRes.kind !== "local") {
        throw new LiveSqlValidationError(
          `column "${colName}" specified in USING clause does not exist in right table`
        );
      }
      // The merged column takes the first input's type among string types (char(n) USING
      // varchar is char(n); varchar USING char(n) is varchar).
      const lt = lRes.typeName?.toLowerCase();
      const rt = rRes.typeName?.toLowerCase();
      const STRINGISH = new Set(["bpchar", "varchar", "character varying", "text", "name"]);
      // char(n) and varchar give way to name (implicit casts to name, none back), so char(n)
      // USING name is a name and the name side keeps its trailing spaces.
      const NAME_PROMOTED = new Set(["bpchar", "varchar", "character varying", "name"]);
      const pgName =
        (lt === "name" || rt === "name") && lt !== undefined && rt !== undefined &&
        NAME_PROMOTED.has(lt) && NAME_PROMOTED.has(rt);
      const bpchar = !pgName && lt === "bpchar" && rt !== undefined && STRINGISH.has(rt);
      const trimRight = rt === "bpchar" && lt !== undefined && lt !== "bpchar" && STRINGISH.has(lt);
      // A varchar merged column compares as char(n) next to char(n) (`l.ch = vc`).
      const varchar =
        !pgName && (lt === "varchar" || lt === "character varying") && rt !== undefined && STRINGISH.has(rt);
      const arrayType =
        isBpcharArrayTypeName(lt) && isBpcharArrayTypeName(rt)
          ? "bpchar[]"
          : lt === "varchar[]" && rt === "varchar[]"
            ? "varchar[]"
            : undefined;
      usingResolved.push({
        name: colName,
        leftIdx: lRes.index,
        rightIdx: rRes.index,
        ...(bpchar ? { bpchar } : {}),
        ...(varchar ? { varchar } : {}),
        ...(pgName ? { pgName } : {}),
        ...(trimRight ? { trimRight } : {}),
        ...(pgName && lt === "bpchar" ? { trimLeft: true } : {}),
        ...(arrayType ? { arrayType } : {}),
        ...usingPadShapes(lRes.padShape, rRes.padShape),
      });
    }
  }

  const usingCount = usingResolved.length;
  // Each USING column hides the left and right columns it merged, which are the ones
  // `resolve` picked (an exact name match first, so `"Id"` stays visible next to `id`).
  const usingHiddenLeft = new Set(usingResolved.map((u) => u.leftIdx));
  const usingHiddenRight = new Set(usingResolved.map((u) => u.rightIdx));
  const mergedUsingMap = new Map<string, number>();

  const mergedSlots: ColumnSlot[] = [];
  for (let u = 0; u < usingCount; u++) {
    mergedSlots.push({
      tableAlias: "",
      name: usingResolved[u]!.name,
      index: u,
      ...(usingResolved[u]!.bpchar ? { typeName: "bpchar" } : {}),
      ...(usingResolved[u]!.varchar ? { typeName: "varchar" } : {}),
      ...(usingResolved[u]!.pgName ? { typeName: "name" } : {}),
      ...(usingResolved[u]!.arrayType ? { typeName: usingResolved[u]!.arrayType } : {}),
      ...withPadShape(usingResolved[u]!.padShape),
    });
    mergedUsingMap.set(usingResolved[u]!.name, u);
  }

  // Add left non-internal slots at `usingCount .. usingCount + leftFullWidth` (only non-internal first, then internal corr slots at end)
  const leftNonInternalSlots = left.layout.slots.filter((s) => !s.internal);
  for (let i = 0; i < leftNonInternalSlots.length; i++) {
    const s = leftNonInternalSlots[i]!;
    mergedSlots.push({
      tableAlias: s.tableAlias,
      name: s.name,
      index: usingCount + i,
      typeName: s.typeName,
      ...(s.padShape !== undefined ? { padShape: s.padShape } : {}),
      hiddenFromStar: s.hiddenFromStar || usingHiddenLeft.has(s.index),
      usingMerged: s.usingMerged || usingHiddenLeft.has(s.index),
    });
  }

  for (let i = 0; i < rightVisibleSlots.length; i++) {
    const s = rightVisibleSlots[i]!;
    mergedSlots.push({
      tableAlias: s.tableAlias,
      name: s.name,
      index: usingCount + leftVisibleCount + i,
      typeName: s.typeName,
      ...(s.padShape !== undefined ? { padShape: s.padShape } : {}),
      hiddenFromStar: s.hiddenFromStar || usingHiddenRight.has(s.index),
      usingMerged: s.usingMerged || usingHiddenRight.has(s.index),
    });
  }

  // Append correlation slots once at the tail
  const corrEntries = [...left.outerSlotMap.entries()];
  const corrBaseOffset = usingCount + leftVisibleCount + rightVisibleSlots.length;
  const mergedOuterSlotMap = new Map<string, number>();
  for (let c = 0; c < corrEntries.length; c++) {
    mergedSlots.push({
      tableAlias: "",
      name: `__corr_${c}`,
      index: corrBaseOffset + c,
      hiddenFromStar: true,
      internal: true,
    });
    mergedOuterSlotMap.set(corrEntries[c]![0], corrBaseOffset + c);
  }

  const totalMergedWidth = corrBaseOffset + corrEntries.length;
  const mergedLayout = new RowLayout(mergedSlots, {
    parent: env.domain.outerLayout,
    mergedUsingColumns: mergedUsingMap,
  });
  checkTemporalConstants(quals, mergedLayout, env.params);

  function buildMergedTuple(
    lTup: TupleValues | null,
    rTup: TupleValues | null
  ): TupleValues {
    const out = new Array<unknown>(totalMergedWidth);
    for (let u = 0; u < usingCount; u++) {
      const spec = usingResolved[u]!;
      const lv = joinType === "JOIN_RIGHT" ? null : lTup?.[spec.leftIdx];
      const rv = rTup ? rTup[spec.rightIdx] : null;
      out[u] =
        lv !== null && lv !== undefined
          ? spec.leftShape !== undefined
            ? applyPadShape(spec.leftShape, lv)
            : spec.trimLeft ? trimBpcharValue(lv) : lv
          : spec.trimRight
            ? trimBpcharValue(rv ?? null)
            : spec.rightShape !== undefined
              ? applyPadShape(spec.rightShape, rv ?? null)
              : (rv ?? null);
    }
    for (let i = 0; i < leftNonInternalSlots.length; i++) {
      const origIdx = leftNonInternalSlots[i]!.index;
      out[usingCount + i] = lTup ? (lTup[origIdx] ?? null) : null;
    }
    for (let i = 0; i < rightVisibleSlots.length; i++) {
      const origIdx = rightVisibleSlots[i]!.index;
      out[usingCount + leftVisibleCount + i] = rTup
        ? (rTup[origIdx] ?? null)
        : null;
    }
    for (let c = 0; c < corrEntries.length; c++) {
      const lCorrIdx = corrEntries[c]![1];
      if (lTup) {
        out[corrBaseOffset + c] = lTup[lCorrIdx];
      } else if (rTup) {
        const rCorrIdx = right.outerSlotMap.get(corrEntries[c]![0])!;
        out[corrBaseOffset + c] = rTup[rCorrIdx];
      } else {
        out[corrBaseOffset + c] = null;
      }
    }
    return out;
  }

  void leftFullWidth;
  void rightFullWidth;

  const leftCtx: EvalContext = {
    layout: left.layout,
    params: env.params,
    outerSlotMap: left.outerSlotMap,
  };
  const rightCtx: EvalContext = {
    layout: right.layout,
    params: env.params,
    outerSlotMap: right.outerSlotMap,
  };

  // Pre-Join Single-Side `ON` Conjunct Pushdown:
  // Pushing single-side predicates onto the non-preserved (nullable/inner) side BEFORE the join
  // (e.g. `LEFT JOIN orders o ON o.user_id = u.id AND o.status = 'paid'`) collapses `residualQual`
  // to `null` (avoiding the 3-operator residual outer+anti-join decomposition!) and shrinks `indexB`.
  const leftPreFilters: Node[] = [];
  const rightPreFilters: Node[] = [];
  let effectiveQuals: Node | undefined = quals;

  if (usingResolved.length === 0 && quals && joinType !== "JOIN_FULL") {
    const rawConjuncts = flattenAndConjuncts(quals);
    const crossConjuncts: Node[] = [];
    for (const conj of rawConjuncts) {
      const side = classifyJoinPreFilterSide(conj, left.layout, right.layout);
      if (
        side === "right" &&
        (joinType === "JOIN_INNER" || joinType === "JOIN_LEFT")
      ) {
        rightPreFilters.push(conj);
      } else if (
        side === "left" &&
        (joinType === "JOIN_INNER" || joinType === "JOIN_RIGHT")
      ) {
        leftPreFilters.push(conj);
      } else if (side === "const") {
        if (joinType === "JOIN_LEFT") {
          rightPreFilters.push(conj);
        } else {
          leftPreFilters.push(conj);
        }
      } else {
        crossConjuncts.push(conj);
      }
    }
    effectiveQuals = buildAndNode(crossConjuncts) ?? undefined;
  }

  // Extract equijoin key pairs + any residual non-equi predicate
  let equiPairs: EquiJoinPair[] = resolvedPairs;
  let residualQual: Node | null = null;

  if (usingResolved.length > 0) {
    equiPairs = usingResolved.map((u) => ({
      leftExpr: makeSlotDirectAst(u.leftIdx),
      rightExpr: makeSlotDirectAst(u.rightIdx),
      nullMatchesNull: false,
    }));
    residualQual = effectiveQuals ?? null;
  } else if (effectiveQuals) {
    const split = extractEquiJoinPairs(effectiveQuals, left.layout, right.layout);
    equiPairs = split.equiPairs;
    residualQual = split.residual;
  }

  const effectiveLeftStream: ScopedStream =
    leftPreFilters.length > 0
      ? left.stream.pipe(
          filter(([_ck, lTup]) =>
            leftPreFilters.every((f) => evalSqlPredicate(f, lTup, leftCtx))
          )
        )
      : left.stream;

  const effectiveRightStream: ScopedStream =
    rightPreFilters.length > 0
      ? right.stream.pipe(
          filter(([_ck, rTup]) =>
            rightPreFilters.every((f) => evalSqlPredicate(f, rTup, rightCtx))
          )
        )
      : right.stream;

  const ivmJoinType =
    joinType === "JOIN_LEFT"
      ? "left"
      : joinType === "JOIN_RIGHT"
        ? "right"
        : joinType === "JOIN_FULL"
          ? "full"
          : "inner";

  // char(n) against varchar compares as char(n): the varchar key loses its trailing spaces
  // too (#309). The char(n) key is read without them already.
  const keyTrims = new Map<EquiJoinPair, { left: boolean; right: boolean }>();
  const keyTrim = (pair: EquiJoinPair, side: "left" | "right"): boolean => {
    let t = keyTrims.get(pair);
    if (!t) {
      const lk = joinKeyStringKind(pair.leftExpr, leftCtx);
      const rk = joinKeyStringKind(pair.rightExpr, rightCtx);
      // char(n)[] keys (a column, a cast to char(n)[]) compare their elements without padding.
      t = {
        left: (lk === "varchar" && rk === "bpchar") || joinKeyArrayKind(pair.leftExpr, leftCtx) === "bpchar",
        right: (rk === "varchar" && lk === "bpchar") || joinKeyArrayKind(pair.rightExpr, rightCtx) === "bpchar",
      };
      keyTrims.set(pair, t);
    }
    return t[side];
  };

  function evalSideJoinKey(
    corrKey: string,
    tup: TupleValues,
    side: "left" | "right"
  ): string {
    if (equiPairs.length === 0) return corrKey;
    let key = corrKey;
    for (const pair of equiPairs) {
      const expr = side === "left" ? pair.leftExpr : pair.rightExpr;
      const raw = isDirectSlotAst(expr)
        ? readDirectSlot(
            tup,
            expr.__directSlotIdx,
            (side === "left" ? leftCtx : rightCtx).layout
          )
        : evalSqlExpr(
            expr,
            tup,
            side === "left" ? leftCtx : rightCtx
          );
      const val = keyTrim(pair, side) ? trimBpcharValue(raw) : raw;
      if (!pair.nullMatchesNull && (val === null || val === undefined)) {
        // Row constructors were split into fields. A remaining record key can contain null fields.
        return `${corrKey}|__NULL_${side}__`;
      }
      key += `|${canonicalValueKey(val)}`;
    }
    return key;
  }

  const leftKeyed = effectiveLeftStream.pipe(
    map(([corrKey, lTup]) => [
      evalSideJoinKey(corrKey, lTup, "left"),
      [corrKey, lTup] as [string, TupleValues],
    ] as KeyValue<string, [string, TupleValues]>)
  );

  const rightKeyed = effectiveRightStream.pipe(
    map(([corrKey, rTup]) => [
      evalSideJoinKey(corrKey, rTup, "right"),
      [corrKey, rTup] as [string, TupleValues],
    ] as KeyValue<string, [string, TupleValues]>)
  );

  const mergedOutputCols: CompiledColumnMeta[] = mergedSlots
    .filter((s) => !s.internal && !s.hiddenFromStar)
    .map((s) => ({ name: s.name, typeName: "text" }));

  // Fast Direct Path: Pure equijoin (no residual non-equi condition) OR `INNER JOIN` with residual filter!
  if (!residualQual || joinType === "JOIN_INNER") {
    let sharedRightHandle: string | null = null;

    if (
      env.ivmBinding?.enableSharedRightJoin &&
      env.opSharedRightJoin &&
      env.domain.corrKeys.length === 0 &&
      (ivmJoinType === "inner" || ivmJoinType === "left") &&
      usingResolved.length === 0 &&
      equiPairs.length > 0 &&
      right.directBaseTable &&
      (env.physicalTableOccurrences.get(right.directBaseTable.tableKey) ?? 0) ===
        1 &&
      !env.sharedRightTables.has(right.directBaseTable.tableKey) &&
      equiPairs.every(
        (p) => !p.nullMatchesNull && !containsParamRef(p.rightExpr)
      ) &&
      rightPreFilters.every((f) => !containsParamRef(f))
    ) {
      const rightTableKey = right.directBaseTable.tableKey;
      const rightRelation = right.directBaseTable.relation;
      const rightPush = env.ivmBinding.pushdowns?.get(rightTableKey);
      const pushIsParamFree =
        !rightPush ||
        (!rightPush.whereParams &&
          rightPush.astConjuncts.every((c) => !containsParamRef(c)));

      if (pushIsParamFree) {
        const sigPayload = JSON.stringify({
          t: rightTableKey,
          cols: rightRelation.columns.map((c) => `${c.name}:${c.typeName}`),
          w: rightPush?.whereSql ?? null,
          wAst: rightPush
            ? rightPush.astConjuncts.map((c) =>
                normalizeLocalAstForSharedSig(c, right.layout)
              )
            : null,
          pre: rightPreFilters.map((f) =>
            normalizeLocalAstForSharedSig(f, right.layout)
          ),
          eq: equiPairs.map((p) =>
            normalizeLocalAstForSharedSig(p.rightExpr, right.layout)
          ),
          // A varchar key joined to char(n) is indexed without its trailing spaces (#309).
          trim: equiPairs.map((p) => keyTrim(p, "right")),
        });
        const sigHash = createHash("sha256")
          .update(sigPayload)
          .digest("hex")
          .slice(0, 20);
        sharedRightHandle = `__sjoin__:${rightTableKey}:${sigHash}`;

        const paramFreeRightCtx: EvalContext = {
          layout: right.layout,
          params: [],
          outerSlotMap: right.outerSlotMap,
        };
        const rightCols = rightRelation.columns;
        env.sharedRightTables.set(rightTableKey, {
          tableKey: rightTableKey,
          sharedHandle: sharedRightHandle,
          relation: rightRelation,
          mapCoercedRowToJoinItem(coercedRow: RowData) {
            const tuple = new Array<unknown>(rightCols.length);
            for (let i = 0; i < rightCols.length; i++) {
              const v = getOwn(coercedRow, rightCols[i]!.name);
              tuple[i] = v === undefined ? null : v;
            }
            for (const f of rightPreFilters) {
              if (!evalSqlPredicate(f, tuple, paramFreeRightCtx)) {
                return null;
              }
            }
            let joinKey = "0";
            for (const pair of equiPairs) {
              const raw = isDirectSlotAst(pair.rightExpr)
                ? readDirectSlot(tuple, pair.rightExpr.__directSlotIdx, paramFreeRightCtx.layout)
                : evalSqlExpr(pair.rightExpr, tuple, paramFreeRightCtx);
              const val = keyTrim(pair, "right") ? trimBpcharValue(raw) : raw;
              if (val === null || val === undefined) {
                // In `inner` / `left` joins, a `NULL` equijoin key on the right side never matches any left row!
                return null;
              }
              joinKey += `|${canonicalValueKey(val)}`;
            }
            return [joinKey, ["0", tuple]];
          },
        });
      }
    }

    type JoinedPairPayload =
      | [[string, TupleValues], [string, TupleValues]]
      | [[string, TupleValues], null]
      | [null, [string, TupleValues]];

    const joinOperator: PipedOperator<
      KeyValue<string, [string, TupleValues]>,
      KeyValue<string, JoinedPairPayload>
    > =
      sharedRightHandle &&
      env.opSharedRightJoin &&
      (ivmJoinType === "inner" || ivmJoinType === "left")
        ? env.opSharedRightJoin(sharedRightHandle, rightKeyed, ivmJoinType)
        : env.opJoin<
            string,
            [string, TupleValues],
            [string, TupleValues]
          >(rightKeyed, ivmJoinType);

    let joinedStream: ScopedStream = leftKeyed.pipe(
      joinOperator,
      map(([_jk, [lPair, rPair]]) => {
        const corrKey = lPair ? lPair[0] : rPair![0];
        const merged = buildMergedTuple(
          lPair ? lPair[1] : null,
          rPair ? rPair[1] : null
        );
        return [corrKey, merged] as KeyValue<string, TupleValues>;
      })
    );

    if (residualQual) {
      const withSub = attachExpressionSublinks(
        {
          stream: joinedStream,
          layout: mergedLayout,
          outerSlotMap: mergedOuterSlotMap,
          outputColumns: mergedOutputCols,
        },
        [residualQual],
        env
      );
      const resCtx: EvalContext = {
        layout: withSub.rel.layout,
        params: env.params,
        outerSlotMap: withSub.rel.outerSlotMap,
        sublinkSlotMap: withSub.sublinkSlotMap,
      };
      joinedStream = withSub.rel.stream.pipe(
        filter(([_ck, tup]) => evalSqlPredicate(residualQual, tup, resCtx)),
        map(([ck, tup]) => [ck, tup.slice(0, totalMergedWidth)])
      );
    }

    return {
      stream: joinedStream,
      layout: mergedLayout,
      outerSlotMap: mergedOuterSlotMap,
      outputColumns: mergedOutputCols,
    };
  }

  // General DBSP Outer-Join with Residual Non-Equi Condition (`LEFT`, `RIGHT`, or `FULL`):
  // Tag left & right input instances by `(corrKey, canonicalTupleKey)` so bag multiplicities
  // and partially-matched duplicate keys reconcile with 100% accuracy!
  const innerCandidates = leftKeyed.pipe(
    env.opJoin(rightKeyed, "inner"),
    map(([_jk, [lPair, rPair]]) => {
      const corrKey = lPair![0];
      const lTup = lPair![1];
      const rTup = rPair![1];
      const merged = buildMergedTuple(lTup, rTup);
      // Append `[lTup, rTup]` metadata at the end for exact anti-join projection
      return [
        corrKey,
        [...merged, lTup, rTup] as TupleValues,
      ] as KeyValue<string, TupleValues>;
    })
  );

  const withSub = attachExpressionSublinks(
    {
      stream: innerCandidates,
      layout: mergedLayout,
      outerSlotMap: mergedOuterSlotMap,
      outputColumns: mergedOutputCols,
    },
    [residualQual],
    env
  );
  const resCtx: EvalContext = {
    layout: withSub.rel.layout,
    params: env.params,
    outerSlotMap: withSub.rel.outerSlotMap,
    sublinkSlotMap: withSub.sublinkSlotMap,
  };

  const matchedWithSides = withSub.rel.stream.pipe(
    filter(([_ck, tup]) => evalSqlPredicate(residualQual, tup, resCtx))
  );

  let finalStream: ScopedStream = matchedWithSides.pipe(
    map(([ck, tup]) => [ck, tup.slice(0, totalMergedWidth)])
  );

  if (joinType === "JOIN_LEFT" || joinType === "JOIN_FULL") {
    const leftByIdentity = effectiveLeftStream.pipe(
      map(([ck, lTup]) => [
        `${ck}|${canonicalTupleKey(lTup)}`,
        [ck, lTup] as [string, TupleValues],
      ] as KeyValue<string, [string, TupleValues]>)
    );
    const matchedLeftIdentities = matchedWithSides.pipe(
      map(([ck, tup]) => {
        const lTup = tup[totalMergedWidth] as TupleValues;
        return [`${ck}|${canonicalTupleKey(lTup)}`, 1] as KeyValue<
          string,
          number
        >;
      })
    );
    const unmatchedLeft: ScopedStream = leftByIdentity.pipe(
      env.opJoin(matchedLeftIdentities, "anti"),
      map(([_id, [lPair]]) => {
        const [ck, lTup] = lPair!;
        return [ck, buildMergedTuple(lTup, null)] as KeyValue<
          string,
          TupleValues
        >;
      })
    );
    finalStream = finalStream.pipe(concat(unmatchedLeft));
  }

  if (joinType === "JOIN_RIGHT" || joinType === "JOIN_FULL") {
    const rightByIdentity = effectiveRightStream.pipe(
      map(([ck, rTup]) => [
        `${ck}|${canonicalTupleKey(rTup)}`,
        [ck, rTup] as [string, TupleValues],
      ] as KeyValue<string, [string, TupleValues]>)
    );
    const matchedRightIdentities = matchedWithSides.pipe(
      map(([ck, tup]) => {
        const rTup = tup[totalMergedWidth + 1] as TupleValues;
        return [`${ck}|${canonicalTupleKey(rTup)}`, 1] as KeyValue<
          string,
          number
        >;
      })
    );
    const unmatchedRight: ScopedStream = rightByIdentity.pipe(
      env.opJoin(matchedRightIdentities, "anti"),
      map(([_id, [rPair]]) => {
        const [ck, rTup] = rPair!;
        return [ck, buildMergedTuple(null, rTup)] as KeyValue<
          string,
          TupleValues
        >;
      })
    );
    finalStream = finalStream.pipe(concat(unmatchedRight));
  }

  return {
    stream: finalStream,
    layout: mergedLayout,
    outerSlotMap: mergedOuterSlotMap,
    outputColumns: mergedOutputCols,
  };
}

interface DirectSlotNode {
  readonly __directSlotIdx: number;
}

/** The string type of a join key, read from its slot for USING keys. */
function joinKeyStringKind(expr: Node, ctx: EvalContext): StringKind {
  if (isDirectSlotAst(expr)) {
    const t = ctx.layout.slots[expr.__directSlotIdx]?.typeName?.toLowerCase();
    return t === "bpchar" ? "bpchar" : t === "varchar" ? "varchar" : "other";
  }
  return stringKindOf(expr, ctx);
}

function joinKeyArrayKind(expr: Node, ctx: EvalContext): StringKind {
  if (isDirectSlotAst(expr)) {
    return isBpcharArrayTypeName(ctx.layout.slots[expr.__directSlotIdx]?.typeName) ? "bpchar" : "other";
  }
  return arrayStringKind(expr, ctx);
}

/** A join key read straight from a slot: a bpchar value (or row field) is compared without its padding. */
function readDirectSlot(tuple: TupleValues, idx: number, layout: RowLayout): unknown {
  const v = tuple[idx];
  // A row column held with its char(n) fields padded (derived table's ROW(ch)) is compared
  // without that padding, like any other read of it (#309).
  const shape = layout.slots[idx]?.padShape;
  if (typeof shape === "object") return applyPadShape(shape, v);
  return typeof v === "string" && isBpcharTypeName(layout.slots[idx]?.typeName)
    ? trimBpcharText(v)
    : v;
}

function makeSlotDirectAst(slotIdx: number): Node & DirectSlotNode {
  return { __directSlotIdx: slotIdx } as unknown as Node & DirectSlotNode;
}

function isDirectSlotAst(n: unknown): n is DirectSlotNode {
  return Boolean(n && typeof n === "object" && "__directSlotIdx" in n);
}

function extractEquiJoinPairs(
  qual: Node,
  leftLayout: RowLayout,
  rightLayout: RowLayout
): { equiPairs: EquiJoinPair[]; residual: Node | null } {
  // `ROW(a, b) = ROW(c, d)` holds exactly when `a = c AND b = d` does (and likewise for IS NOT
  // DISTINCT FROM), and Postgres resolves each field pair's comparison on its own: char(n)
  // against varchar compares as char(n) (#309). So row keys are split into their fields.
  const conjuncts = flattenAndConjuncts(qual).flatMap(splitRowComparison);
  const equiPairs: EquiJoinPair[] = [];
  const leftovers: Node[] = [];

  for (const conj of conjuncts) {
    if (
      !containsSubLink(conj) &&
      "A_Expr" in conj &&
      conj.A_Expr &&
      (conj.A_Expr.kind === "AEXPR_OP" ||
        conj.A_Expr.kind === "AEXPR_NOT_DISTINCT")
    ) {
      const op = extractQualifiedNameLast(conj.A_Expr.name);
      const isEq = conj.A_Expr.kind === "AEXPR_OP" && op === "=";
      const isNotDist = conj.A_Expr.kind === "AEXPR_NOT_DISTINCT";
      if ((isEq || isNotDist) && conj.A_Expr.lexpr && conj.A_Expr.rexpr) {
        const lSide = classifyExprSide(conj.A_Expr.lexpr, leftLayout, rightLayout);
        const rSide = classifyExprSide(conj.A_Expr.rexpr, leftLayout, rightLayout);
        if (lSide === "left" && rSide === "right") {
          equiPairs.push({
            leftExpr: conj.A_Expr.lexpr,
            rightExpr: conj.A_Expr.rexpr,
            nullMatchesNull: isNotDist,
          });
          continue;
        }
        if (lSide === "right" && rSide === "left") {
          equiPairs.push({
            leftExpr: conj.A_Expr.rexpr,
            rightExpr: conj.A_Expr.lexpr,
            nullMatchesNull: isNotDist,
          });
          continue;
        }
      }
    }
    leftovers.push(conj);
  }

  return {
    equiPairs,
    residual: buildAndNode(leftovers),
  };
}

function withTypeName(typeName: string | undefined): { typeName?: string } {
  return typeName === undefined ? {} : { typeName };
}

function withPadShape(padShape: PadShape | undefined): { padShape?: PadShape } {
  return padShape === undefined ? {} : { padShape };
}

/** `ROW(a, b) = ROW(c, d)` as `a = c`, `b = d`. Nested rows are records, so matching null fields compare equal. */
function splitRowComparison(node: Node): Node[] {
  const e = "A_Expr" in node ? node.A_Expr : undefined;
  if (
    !e ||
    !(
      (e.kind === "AEXPR_OP" && extractQualifiedNameLast(e.name) === "=") ||
      e.kind === "AEXPR_NOT_DISTINCT"
    )
  ) {
    return [node];
  }
  const l = e.lexpr && "RowExpr" in e.lexpr ? e.lexpr.RowExpr?.args : undefined;
  const r = e.rexpr && "RowExpr" in e.rexpr ? e.rexpr.RowExpr?.args : undefined;
  if (!l || !r || l.length === 0 || l.length !== r.length) return [node];
  return l.map((lf, i) => ({
    A_Expr: { kind: e.kind, name: e.name, lexpr: lf, rexpr: r[i]! },
  } as Node));
}

function flattenAndConjuncts(node: Node): Node[] {
  if ("BoolExpr" in node && node.BoolExpr?.boolop === "AND_EXPR") {
    const out: Node[] = [];
    for (const arg of node.BoolExpr.args ?? []) {
      out.push(...flattenAndConjuncts(arg));
    }
    return out;
  }
  return [node];
}

function buildAndNode(nodes: readonly Node[]): Node | null {
  if (nodes.length === 0) return null;
  if (nodes.length === 1) return nodes[0]!;
  return {
    BoolExpr: {
      boolop: "AND_EXPR",
      args: [...nodes],
    },
  } as Node;
}

function classifyJoinPreFilterSide(
  expr: Node,
  leftLayout: RowLayout,
  rightLayout: RowLayout
): "left" | "right" | "both" | "const" {
  if (containsSubLink(expr)) return "both";
  const refs = collectColumnRefsInSingleLevelExpr(expr);
  let usesLeft = false;
  let usesRight = false;

  for (const ref of refs) {
    const lRes = leftLayout.resolve(ref.qualifier, ref.name);
    const rRes = rightLayout.resolve(ref.qualifier, ref.name);
    if (lRes.kind === "ambiguous" || rRes.kind === "ambiguous") return "both";
    const inLeft = lRes.kind === "local";
    const inRight = rRes.kind === "local";
    if (inLeft && inRight) return "both";
    if (!inLeft && !inRight) {
      // Only allow if it resolves unambiguously to an enclosing outer correlation slot
      if (lRes.kind !== "outer" && rRes.kind !== "outer") return "both";
      continue;
    }
    if (inLeft) usesLeft = true;
    else if (inRight) usesRight = true;
  }

  if (usesLeft && usesRight) return "both";
  if (usesLeft) return "left";
  if (usesRight) return "right";
  return "const";
}

function containsParamRef(node: unknown): boolean {
  if (!node || typeof node !== "object") return false;
  if (Array.isArray(node)) return node.some(containsParamRef);
  const rec = node as Record<string, unknown>;
  if ("ParamRef" in rec && rec.ParamRef) return true;
  return Object.values(rec).some(containsParamRef);
}

function countRangeVarOccurrences(
  node: unknown,
  defaultSchema: string
): Map<string, number> {
  const counts = new Map<string, number>();
  function walk(n: unknown): void {
    if (!n || typeof n !== "object") return;
    if (Array.isArray(n)) {
      for (const item of n) walk(item);
      return;
    }
    const rec = n as Record<string, unknown>;
    if ("RangeVar" in rec && rec.RangeVar) {
      const rv = rec.RangeVar as RangeVar;
      const schema = rv.schemaname || defaultSchema;
      const rel = rv.relname ?? "";
      const key = `${schema}.${rel}`;
      counts.set(key, (counts.get(key) ?? 0) + 1);
    }
    for (const v of Object.values(rec)) {
      if (v && typeof v === "object") walk(v);
    }
  }
  walk(node);
  return counts;
}

function normalizeLocalAstForSharedSig(
  node: unknown,
  layout: RowLayout
): unknown {
  if (!node || typeof node !== "object") return node;
  if (Array.isArray(node)) {
    return node.map((item) => normalizeLocalAstForSharedSig(item, layout));
  }
  const rec = node as Record<string, unknown>;
  if ("__directSlotIdx" in rec) {
    return { __colSlot: rec.__directSlotIdx };
  }
  if ("ColumnRef" in rec && rec.ColumnRef) {
    const fields = (rec.ColumnRef as { fields?: Node[] }).fields ?? [];
    let qualifier: string | undefined;
    let name: string | null = null;
    if (fields.length === 1) {
      name = extractPgString(fields[0]);
    } else if (fields.length >= 2) {
      qualifier = extractPgString(fields[fields.length - 2]) ?? undefined;
      name = extractPgString(fields[fields.length - 1]);
    }
    if (name) {
      const res = layout.resolve(qualifier, name);
      if (res.kind === "local") {
        return { __colSlot: res.index };
      }
    }
  }
  const out: Record<string, unknown> = {};
  for (const key of Object.keys(rec).sort()) {
    if (key === "location") continue;
    setOwn(out, key, normalizeLocalAstForSharedSig(rec[key], layout));
  }
  return out;
}

function classifyExprSide(
  expr: Node,
  leftLayout: RowLayout,
  rightLayout: RowLayout
): "left" | "right" | "both" | "const" {
  const refs = collectColumnRefsInSingleLevelExpr(expr);
  let usesLeft = false;
  let usesRight = false;

  for (const ref of refs) {
    const lRes = leftLayout.resolve(ref.qualifier, ref.name);
    const rRes = rightLayout.resolve(ref.qualifier, ref.name);
    const inLeft = lRes.kind === "local";
    const inRight = rRes.kind === "local";
    if (inLeft && inRight) return "both";
    if (inLeft) usesLeft = true;
    else if (inRight) usesRight = true;
  }

  if (usesLeft && usesRight) return "both";
  if (usesLeft) return "left";
  if (usesRight) return "right";
  return "const";
}

function collectColumnRefsInSingleLevelExpr(
  node: unknown
): Array<{ qualifier?: string; name: string }> {
  const out: Array<{ qualifier?: string; name: string }> = [];
  function walk(n: unknown): void {
    if (!n || typeof n !== "object") return;
    if (Array.isArray(n)) {
      for (const item of n) walk(item);
      return;
    }
    const rec = n as Record<string, unknown>;
    if ("SubLink" in rec) return;
    if ("ColumnRef" in rec && rec.ColumnRef) {
      const fields = (rec.ColumnRef as { fields?: Node[] }).fields ?? [];
      if (fields.length === 1) {
        const name = extractPgString(fields[0]);
        if (name) out.push({ name });
      } else if (fields.length >= 2) {
        const qualifier = extractPgString(fields[fields.length - 2]) ?? undefined;
        const name = extractPgString(fields[fields.length - 1]);
        if (name) out.push({ qualifier, name });
      }
      return;
    }
    for (const v of Object.values(rec)) {
      if (v && typeof v === "object") walk(v);
    }
  }
  walk(node);
  return out;
}

// ============================================================================
// Arbitrary Subquery Decorrelation (`SubLink`: `EXISTS`, `IN`, `ANY`, `ALL`, Scalar, `ARRAY`)
// ============================================================================

/**
 * A positive IN at the top level of WHERE or AND only needs matches. Index by the
 * compared value instead of joining every outer row to one changing set.
 * In expression contexts (including NOT and OR), NULL must stay distinct
 * from false, so leave those to the general sublink evaluator.
 */
function tryIndexedMembership(
  left: CompiledRelation,
  where: Node,
  env: CompilerEnv
): ScopedStream | null {
  if ("BoolExpr" in where && where.BoolExpr?.boolop === "AND_EXPR") {
    // Only one conjunct may depend on a subquery. Keep the other predicates
    // on the original outer layout, even when snapshot pushdown is unavailable.
    const terms = flattenAndConjuncts(where);
    const subqueries = terms.filter(containsSubLink);
    if (subqueries.length !== 1 || !("SubLink" in subqueries[0]!)) return null;
    const residual = buildAndNode(terms.filter(term => term !== subqueries[0]));
    if (!residual) return null;
    const matches = tryIndexedMembership(left, subqueries[0]!, env);
    if (!matches) return null;
    const ctx: EvalContext = {
      layout: left.layout,
      params: env.params,
      outerSlotMap: left.outerSlotMap,
    };
    return matches.pipe(filter(([, tuple]) => evalSqlPredicate(residual, tuple, ctx)));
  }
  if (!("SubLink" in where) || !where.SubLink || !left.directBaseTable ||
      !env.ivmBinding?.enableSharedRightJoin || env.ctes.size ||
      env.physicalTableOccurrences.get(left.directBaseTable.tableKey) !== 1) return null;
  // Shared indexes omit per-shape numeric and keyless row text.
  const outer = left.directBaseTable.relation;
  if (outer.columns.some(c => c.typeName === "numeric" || c.name === SHAPE_TEXT) ||
      outer.schema.includes(".") || outer.table.includes(".")) return null;

  // Older handles keep using their persisted set summary until the next
  // natural rebuild. Do not force a fresh Postgres snapshot during rollout.
  if (env.ivmBinding.rehydrateExistingState &&
      !env.ivmBinding.persistedPlanSignature?.startsWith("v6:D1;")) return null;

  const sl = where.SubLink;
  if (sl.subLinkType !== "ANY_SUBLINK" || sl.operName?.length || !sl.testexpr) return null;
  const lhs = resolveSingleColumnRef(sl.testexpr, left.layout);
  const sub = unwrapSelectStmt(sl.subselect);
  if (lhs?.kind !== "local" || !sub || sub.withClause || sub.fromClause?.length !== 1 ||
      sub.targetList?.length !== 1 || sub.groupClause?.length || sub.havingClause ||
      sub.distinctClause?.length || sub.limitCount || sub.limitOffset || sub.sortClause?.length ||
      sub.windowClause?.length || containsSubLink(sub.whereClause)) return null;
  const from = sub.fromClause[0]!;
  const target = sub.targetList[0]!;
  if (!("RangeVar" in from) || !from.RangeVar || from.RangeVar.alias?.colnames ||
      !("ResTarget" in target) || !target.ResTarget?.val) return null;
  const val = target.ResTarget.val;
  if (!("ColumnRef" in val) || !val.ColumnRef?.fields) return null;
  const rv = from.RangeVar;
  const right = env.catalog.getRelation(rv.schemaname || env.defaultSchema, rv.relname ?? "");
  const keys = right?.columns.filter((c) => c.isKey);
  const col = outer.columns[lhs.index]!;
  if (!keys || keys.length !== 1 || keys[0]!.name !== extractPgString(val.ColumnRef.fields.at(-1)) ||
      keys[0]!.typeOid !== col.typeOid || ![20, 21, 23, 26, 2950].includes(col.typeOid) ||
      findOuterCorrelationRefs(sub, left.layout, env.ctes).length) return null;

  const rightRows = compileSelectStmt(sub, env);
  // Put the unfiltered outer table on the shared side. Many users can
  // subscribe to different parent sets while maintaining one child index.
  const members = rightRows.stream.pipe(
    filter(([, tuple]) => tuple[0] != null),
    env.opDistinct(([, tuple]) => canonicalValueKey(tuple[0])),
    map(([, tuple]) => ["0", tuple] as KeyValue<string, TupleValues>)
  );
  const joined = combineStreamsWithJoin(
    { ...rightRows, stream: members }, left, "JOIN_INNER", undefined, undefined, false, env,
    [{ leftExpr: makeSlotDirectAst(0), rightExpr: makeSlotDirectAst(lhs.index), nullMatchesNull: false }]
  );
  return joined.stream.pipe(
    map(([key, tuple]) => [key, tuple.slice(1)] as KeyValue<string, TupleValues>)
  );
}

function containsSubLink(node: unknown): boolean {
  if (!node || typeof node !== "object") return false;
  if (Array.isArray(node)) return node.some(containsSubLink);
  const rec = node as Record<string, unknown>;
  if ("SubLink" in rec && rec.SubLink) return true;
  return Object.values(rec).some(containsSubLink);
}

/**
 * Attaches precomputed incremental `SublinkRuntimeValue` slots onto `baseRel` for every
 * `SubLink` found in `exprs`, using Neumann-Kemper Domain Decorrelation (+ indexed equijoin
 * pushdown when the subquery's `WHERE` correlates via `inner.col = outer.col`).
 */
function attachExpressionSublinks(
  baseRel: CompiledRelation,
  exprs: readonly Node[],
  env: CompilerEnv
): {
  rel: CompiledRelation;
  sublinkSlotMap: Map<object, number>;
} {
  const sublinkNodes = collectTopLevelSubLinkWrapperNodes(exprs);
  if (sublinkNodes.length === 0) {
    return { rel: baseRel, sublinkSlotMap: new Map() };
  }

  let curRel = baseRel;
  const sublinkSlotMap = new Map<object, number>();

  for (const wrapperNode of sublinkNodes) {
    const sl = wrapperNode.SubLink!;
    const subStmt = unwrapSelectStmt(sl.subselect);
    if (!subStmt) {
      throw new LiveSqlValidationError("Malformed SubLink subquery");
    }

    // Discover outer correlation references inside `subStmt` relative to `curRel.layout`!
    const corrRefs = findOuterCorrelationRefs(subStmt, curRel.layout, env.ctes);
    recordSubLinkCorrelation(sl, corrRefs.some((k) => k.startsWith("1:")));
    const curWidth = curRel.layout.width;
    const newSlotIdx = curWidth;

    if (corrRefs.length === 0) {
      // Uncorrelated SubLink: compile `subStmt` once at root domain (`"0"`), reduce to 1 summary row,
      // and `LEFT JOIN` onto `curRel` on constant key `"0"`!
      const uncorrEnv: CompilerEnv = {
        ...env,
        domain: {
          stream: env.unitInput,
          outerLayout: new RowLayout([]),
          corrKeys: [],
        },
      };
      const subCompiled = compileSelectStmt(subStmt, uncorrEnv, false);
      recordSubLinkOutputKinds(sl, subCompiled.outputColumns.map((c) => c.typeName));
      recordSubLinkOutputShape(sl, subCompiled.rowPadShapes?.[0]);
      const summaryStream = summarizeSubqueryStream(
        subCompiled,
        sl.subLinkType ?? "EXPR_SUBLINK",
        env
      );

      const curOnZero = curRel.stream.pipe(
        map(([ck, tup]) => ["0", [ck, tup] as [string, TupleValues]] as KeyValue<
          string,
          [string, TupleValues]
        >)
      );

      const emptyDefault = defaultEmptySublinkValue(
        sl.subLinkType ?? "EXPR_SUBLINK"
      );

      const nextStream: ScopedStream = curOnZero.pipe(
        env.opJoin(summaryStream, "left"),
        map(([_z, [cPair, subSummary]]) => {
          const [ck, tup] = cPair!;
          const out = new Array<unknown>(curWidth + 1);
          for (let i = 0; i < curWidth; i++) out[i] = tup[i];
          out[newSlotIdx] = subSummary ?? emptyDefault;
          return [ck, out] as KeyValue<string, TupleValues>;
        })
      );

      const nextSlots: ColumnSlot[] = [
        ...curRel.layout.slots,
        {
          tableAlias: "",
          name: `__sublink_${newSlotIdx}`,
          index: newSlotIdx,
          hiddenFromStar: true,
          internal: true,
        },
      ];
      curRel = {
        ...curRel,
        stream: nextStream,
        layout: new RowLayout(nextSlots, { parent: curRel.layout.parent }),
      };
      sublinkSlotMap.set(wrapperNode, newSlotIdx);
      continue;
    }

    // Correlated SubLink: Neumann-Kemper Domain Decorrelation!
    // `corrRefs` lists distinct keys `"${depthFromSub}:${slotIdx}"` (where depth=1 is `curRel.layout`,
    // depth>=2 is an enclosing outer scope already carried in `curRel.outerSlotMap`!).
    const extractLocalIndices = corrRefs.map((refKey) => {
      const [dStr, idxStr] = refKey.split(":");
      const d = Number(dStr);
      const idx = Number(idxStr);
      if (d === 1) return idx;
      const parentKey = `${d - 1}:${idx}`;
      const mapped = curRel.outerSlotMap.get(parentKey);
      if (mapped === undefined) {
        throw new LiveSqlValidationError(
          `Internal decorrelation error: missing outer slot "${parentKey}"`
        );
      }
      return mapped;
    });

    const domainStream: ScopedStream = curRel.stream.pipe(
      map(([_ck, tup]) => {
        const corrVals = extractLocalIndices.map((idx) => tup[idx]);
        const dKey = canonicalTupleKey(corrVals);
        return [0, [dKey, corrVals] as KeyValue<string, TupleValues>] as KeyValue<
          number,
          KeyValue<string, TupleValues>
        >;
      }),
      env.opDistinct(([_z, [dKey]]) => dKey),
      map(([_h, pair]) => pair)
    );

    const subEnv: CompilerEnv = {
      ...env,
      domain: {
        stream: domainStream,
        outerLayout: curRel.layout,
        corrKeys: corrRefs,
      },
    };

    const subCompiled = compileCorrelatedSelectOptimized(subStmt, subEnv);
    recordSubLinkOutputKinds(sl, subCompiled.outputColumns.map((c) => c.typeName));
    recordSubLinkOutputShape(sl, subCompiled.rowPadShapes?.[0]);
    const summaryByDomainKey = summarizeSubqueryStream(
      subCompiled,
      sl.subLinkType ?? "EXPR_SUBLINK",
      env
    );

    const outerByDomainKey = curRel.stream.pipe(
      map(([ck, tup]) => {
        const corrVals = extractLocalIndices.map((idx) => tup[idx]);
        const dKey = canonicalTupleKey(corrVals);
        return [dKey, [ck, tup] as [string, TupleValues]] as KeyValue<
          string,
          [string, TupleValues]
        >;
      })
    );

    const emptyDefault = defaultEmptySublinkValue(
      sl.subLinkType ?? "EXPR_SUBLINK"
    );

    const nextStream: ScopedStream = outerByDomainKey.pipe(
      env.opJoin(summaryByDomainKey, "left"),
      map(([_dKey, [cPair, subSummary]]) => {
        const [ck, tup] = cPair!;
        const out = new Array<unknown>(curWidth + 1);
        for (let i = 0; i < curWidth; i++) out[i] = tup[i];
        out[newSlotIdx] = subSummary ?? emptyDefault;
        return [ck, out] as KeyValue<string, TupleValues>;
      })
    );

    const nextSlots: ColumnSlot[] = [
      ...curRel.layout.slots,
      {
        tableAlias: "",
        name: `__sublink_${newSlotIdx}`,
        index: newSlotIdx,
        hiddenFromStar: true,
        internal: true,
      },
    ];
    curRel = {
      ...curRel,
      stream: nextStream,
      layout: new RowLayout(nextSlots, { parent: curRel.layout.parent }),
    };
    sublinkSlotMap.set(wrapperNode, newSlotIdx);
  }

  return { rel: curRel, sublinkSlotMap };
}

/**
 * Equijoin Index Pushdown Optimization for Correlated Subqueries:
 * When a correlated subquery is a single physical table `FROM tbl alias WHERE inner.col = outer.col [AND ...]`
 * (95%+ of real-world correlated `EXISTS` / scalar aggregate subqueries), hash-equijoin `domainStream`
 * directly with `baseTableStream` in O(1) per delta key instead of cross-joining the active domain!
 */
function compileCorrelatedSelectOptimized(
  stmt: SelectStmt,
  env: CompilerEnv
): CompiledRelation {
  if (
    (!stmt.op || stmt.op === "SETOP_NONE") &&
    !stmt.withClause &&
    stmt.fromClause &&
    stmt.fromClause.length === 1 &&
    "RangeVar" in stmt.fromClause[0]! &&
    stmt.fromClause[0]!.RangeVar &&
    stmt.whereClause
  ) {
    const rv = stmt.fromClause[0]!.RangeVar;
    const relname = rv.relname ?? "";
    if (rv.schemaname || !env.ctes.has(relname.toLowerCase())) {
      const schema = rv.schemaname || env.defaultSchema;
      const tableKey = `${schema}.${relname}`;
      const baseEntry = env.baseTableStreams.get(tableKey);
      if (baseEntry) {
        const aliasName = rv.alias?.aliasname ?? relname;
        const colAliases = rv.alias?.colnames
          ? extractStringList(rv.alias.colnames)
          : undefined;
        const cols = baseEntry.relation.columns;
        const colCount = cols.length;
        const corrKeys = env.domain.corrKeys;

        const slots: ColumnSlot[] = cols.map((col, idx) => ({
          tableAlias: aliasName,
          name: colAliases?.[idx] ?? col.name,
          index: idx,
          // Typed as in the plain correlated layout: a char(n) column is read without its
          // padding, and a varchar one keeps char(n) comparisons with it as char(n) (#309).
          typeName: (col.dimensions ?? 0) > 0 ? `${col.typeName}[]` : col.typeName,
        }));
        const outerSlotMap = new Map<string, number>();
        for (let c = 0; c < corrKeys.length; c++) {
          slots.push({
            tableAlias: "",
            name: `__corr_${c}`,
            index: colCount + c,
            hiddenFromStar: true,
            internal: true,
          });
          outerSlotMap.set(corrKeys[c]!, colCount + c);
        }
        const candLayout = new RowLayout(slots, {
          parent: env.domain.outerLayout,
        });

        // Look for `inner.col = outer.col` equijoin pairs in top-level `WHERE` conjuncts
        const conjuncts = flattenAndConjuncts(stmt.whereClause);
        const eqPairs: Array<{ innerIdx: number; corrPos: number }> = [];
        const remainingConjuncts: Node[] = [];

        for (const conj of conjuncts) {
          const match = matchSimpleInnerOuterEquality(
            conj,
            candLayout,
            corrKeys
          );
          if (match) {
            eqPairs.push(match);
          } else {
            remainingConjuncts.push(conj);
          }
        }

        if (eqPairs.length > 0) {
          // char(n) values on either side are matched without their padding (#309).
          // char(n) against varchar compares as char(n), so the varchar side loses
          // its trailing spaces too; against text only the char(n) side does.
          const outerType = eqPairs.map((p) => {
            const [d, i] = corrKeys[p.corrPos]!.split(":").map(Number) as [number, number];
            let layout: RowLayout | undefined = env.domain.outerLayout;
            for (let k = 1; k < d && layout; k++) layout = layout.parent;
            return layout?.slots[i]?.typeName?.toLowerCase();
          });
          const innerType = eqPairs.map((p) => {
            const col = cols[p.innerIdx];
            return col !== undefined && (col.dimensions ?? 0) === 0
              ? col.typeName.toLowerCase()
              : undefined;
          });
          const trimsAgainst = (own: string | undefined, other: string | undefined) =>
            isBpcharTypeName(own) ||
            (own === "varchar" && isBpcharTypeName(other));
          const outerBpchar = eqPairs.map((_, pi) => trimsAgainst(outerType[pi], innerType[pi]));
          const innerBpchar = eqPairs.map((_, pi) => trimsAgainst(innerType[pi], outerType[pi]));
          const keyPart = (v: unknown, bpchar: boolean): unknown =>
            bpchar && typeof v === "string" ? trimBpcharText(v) : v;
          // O(1) Hash-Equijoin between `domain.stream` and `baseEntry.input`!
          const domainKeyed = env.domain.stream.pipe(
            map(([corrKey, corrTuple]) => {
              let jk = "";
              for (const [pi, p] of eqPairs.entries()) {
                const v = keyPart(corrTuple[p.corrPos], outerBpchar[pi]!);
                if (v === null || v === undefined) {
                  return [
                    "__NULL_DOM__",
                    [corrKey, corrTuple] as [string, TupleValues],
                  ] as KeyValue<string, [string, TupleValues]>;
                }
                jk += `|${canonicalValueKey(v)}`;
              }
              return [
                jk,
                [corrKey, corrTuple] as [string, TupleValues],
              ] as KeyValue<string, [string, TupleValues]>;
            })
          );

          const tableKeyed = baseEntry.input.pipe(
            map((t) => {
              let jk = "";
              for (const [pi, p] of eqPairs.entries()) {
                const v = keyPart(t[p.innerIdx], innerBpchar[pi]!);
                if (v === null || v === undefined) {
                  return ["__NULL_TBL__", t] as KeyValue<string, TupleValues>;
                }
                jk += `|${canonicalValueKey(v)}`;
              }
              return [jk, t] as KeyValue<string, TupleValues>;
            })
          );

          const fastFromStream: ScopedStream = domainKeyed.pipe(
            env.opJoin(tableKeyed, "inner"),
            map(([_jk, [domPair, tblTuple]]) => {
              const [corrKey, corrTuple] = domPair!;
              const t = tblTuple!;
              const out = new Array<unknown>(colCount + corrKeys.length);
              for (let i = 0; i < colCount; i++) out[i] = t[i];
              for (let c = 0; c < corrKeys.length; c++) {
                out[colCount + c] = corrTuple[c];
              }
              return [corrKey, out] as KeyValue<string, TupleValues>;
            })
          );

          const fastRel: CompiledRelation = {
            stream: fastFromStream,
            layout: candLayout,
            outerSlotMap,
            outputColumns: cols.map((c, idx) => ({
              name: colAliases?.[idx] ?? c.name,
              typeName: (c.dimensions ?? 0) > 0 ? `${c.typeName}[]` : c.typeName,
            })),
          };
          return compileSelectFrom(
            { ...stmt, whereClause: buildAndNode(remainingConjuncts) ?? undefined },
            reAliasRelation(fastRel, aliasName),
            env,
            "correlatedJoin"
          );
        }
      }
    }
  }

  return compileSelectStmt(stmt, env, false);
}

function matchSimpleInnerOuterEquality(
  conj: Node,
  candLayout: RowLayout,
  corrKeys: readonly string[]
): { innerIdx: number; corrPos: number } | null {
  if (
    !("A_Expr" in conj) ||
    !conj.A_Expr ||
    conj.A_Expr.kind !== "AEXPR_OP" ||
    extractQualifiedNameLast(conj.A_Expr.name) !== "=" ||
    !conj.A_Expr.lexpr ||
    !conj.A_Expr.rexpr
  ) {
    return null;
  }

  const lCol = resolveSingleColumnRef(conj.A_Expr.lexpr, candLayout);
  const rCol = resolveSingleColumnRef(conj.A_Expr.rexpr, candLayout);
  if (!lCol || !rCol) return null;

  if (lCol.kind === "local" && rCol.kind === "outer") {
    const corrPos = corrKeys.indexOf(rCol.key);
    if (corrPos !== -1) return { innerIdx: lCol.index, corrPos };
  }
  if (rCol.kind === "local" && lCol.kind === "outer") {
    const corrPos = corrKeys.indexOf(lCol.key);
    if (corrPos !== -1) return { innerIdx: rCol.index, corrPos };
  }
  return null;
}

function resolveSingleColumnRef(node: Node, layout: RowLayout) {
  if (!("ColumnRef" in node) || !node.ColumnRef) return null;
  const fields = node.ColumnRef.fields ?? [];
  if (fields.length === 1) {
    const name = extractPgString(fields[0]);
    return name ? layout.resolve(undefined, name) : null;
  }
  if (fields.length >= 2) {
    const q = extractPgString(fields[fields.length - 2]) ?? undefined;
    const name = extractPgString(fields[fields.length - 1]);
    return name ? layout.resolve(q, name) : null;
  }
  return null;
}

function collectTopLevelSubLinkWrapperNodes(
  exprs: readonly Node[]
): Array<Node & { SubLink: SubLink }> {
  const out: Array<Node & { SubLink: SubLink }> = [];
  const seen = new Set<object>();

  function walk(n: unknown): void {
    if (!n || typeof n !== "object") return;
    if (Array.isArray(n)) {
      for (const item of n) walk(item);
      return;
    }
    const rec = n as Record<string, unknown>;
    if ("SubLink" in rec && rec.SubLink) {
      const wrapper = rec as unknown as Node & { SubLink: SubLink };
      if (!seen.has(wrapper)) {
        seen.add(wrapper);
        if (wrapper.SubLink.testexpr) walk(wrapper.SubLink.testexpr);
        out.push(wrapper);
      }
      return;
    }
    for (const v of Object.values(rec)) {
      if (v && typeof v === "object") walk(v);
    }
  }

  for (const e of exprs) walk(e);
  return out;
}

function defaultEmptySublinkValue(subLinkType: string): SublinkRuntimeValue {
  switch (subLinkType) {
    case "EXISTS_SUBLINK":
      return EMPTY_EXISTS_SUBLINK;
    case "ARRAY_SUBLINK":
      return EMPTY_ARRAY_SUBLINK;
    case "ANY_SUBLINK":
    case "ALL_SUBLINK":
      return EMPTY_SET_SUBLINK;
    default:
      return EMPTY_SCALAR_SUBLINK;
  }
}

function summarizeSubqueryStream(
  subRel: CompiledRelation,
  subLinkType: string,
  env: CompilerEnv
): IStreamBuilder<KeyValue<string, SublinkRuntimeValue>> {
  if (subLinkType === "EXISTS_SUBLINK" && env.opExistsSummary) {
    return subRel.stream.pipe(env.opExistsSummary());
  }

  const colCount = subRel.outputColumns.length;
  const interner = new TupleInterner<SublinkRuntimeValue>();
  // A bpchar column of the subquery's output holds its padding (as Postgres prints it); its
  // values are compared without (#309). Scalar subqueries keep both, ARRAY(...) keeps the
  // padding (its elements are trimmed where compared), IN / ANY / ALL sets drop it.
  // char(n)[] columns likewise: their elements are compared without the padding.
  const bpcharCols = subRel.outputColumns.flatMap((c, i) =>
    isBpcharTypeName(c.typeName) || ["bpchar[]", "_bpchar"].includes(c.typeName?.toLowerCase() ?? "")
      ? [i]
      : []
  );
  // ROW(...) outputs with char(n) fields: their fields are compared without the padding too.
  const rowNorms = (subRel.rowKeyNormalizers ?? []).flatMap((norm, i) =>
    norm && i < colCount ? [[i, norm] as const] : []
  );
  const hasPaddedCols = bpcharCols.length > 0 || rowNorms.length > 0;
  const trimmed = (tup: TupleValues): TupleValues => {
    if (!hasPaddedCols) return tup;
    const out = tup.slice();
    for (const i of bpcharCols) {
      const v = out[i];
      if (typeof v === "string" || Array.isArray(v)) out[i] = trimBpcharValue(v);
    }
    for (const [i, norm] of rowNorms) {
      const v = out[i];
      if (v !== null && v !== undefined) out[i] = norm(v) as TupleValues[number];
    }
    return out;
  };

  return subRel.stream.pipe(
    env.opReduce((entries) => {
      let totalRows = 0;
      for (const [_tup, mult] of entries) {
        if (mult > 0) totalRows += mult;
      }
      if (totalRows <= 0) return [];

      const mark = interner.beginPass();
      let summary: SublinkRuntimeValue;
      let internKey: string;

      if (subLinkType === "EXISTS_SUBLINK") {
        // Notice: EVERY non-empty count interns to the single constant `{ kind: "exists", value: true }`,
        // so `totalRows` changing 1 -> 2 -> 100 emits ZERO deltas downstream!
        internKey = "EXISTS:true";
        summary = interner.intern(
          internKey,
          { kind: "exists", value: true },
          mark
        );
      } else if (subLinkType === "EXPR_SUBLINK") {
        let firstVal: unknown = null;
        let paddedVal: unknown = null;
        for (const [rawTup, mult] of entries) {
          if (mult > 0) {
            const tup = trimmed(rawTup);
            firstVal =
              colCount > 1
                ? new SqlRowTuple(tup.slice(0, colCount))
                : (tup[0] ?? null);
            paddedVal = colCount > 1 ? undefined : (rawTup[0] ?? null);
            break;
          }
        }
        const cappedCount = totalRows > 1 ? 2 : 1;
        const hasPadding = hasPaddedCols && paddedVal !== undefined && paddedVal !== firstVal;
        internKey = `SCALAR:${cappedCount}:${canonicalValueKey(hasPadding ? paddedVal : firstVal)}`;
        summary = interner.intern(
          internKey,
          hasPadding
            ? { kind: "scalar", count: cappedCount, value: firstVal, padded: paddedVal }
            : { kind: "scalar", count: cappedCount, value: firstVal },
          mark
        );
      } else if (subLinkType === "ARRAY_SUBLINK") {
        const vals: unknown[] = [];
        for (const [tup, mult] of entries) {
          if (mult <= 0) continue;
          const v =
            colCount > 1
              ? new SqlRowTuple(tup.slice(0, colCount))
              : (tup[0] ?? null);
          for (let c = 0; c < mult; c++) vals.push(v);
        }
        internKey = `ARR:[${vals.map(canonicalValueKey).join(",")}]`;
        summary = interner.intern(
          internKey,
          { kind: "array", values: vals },
          mark
        );
      } else {
        // ANY_SUBLINK (`IN` / `op ANY`) or ALL_SUBLINK (`op ALL`)
        const exactKeys = new Set<string>();
        const distinctValues: unknown[] = [];
        let hasNullScalar = false;

        for (const [rawTup, mult] of entries) {
          if (mult <= 0) continue;
          const tup = trimmed(rawTup);
          const v =
            colCount > 1
              ? new SqlRowTuple(tup.slice(0, colCount))
              : (tup[0] ?? null);
          if (colCount <= 1 && (v === null || v === undefined)) {
            if (!hasNullScalar) {
              hasNullScalar = true;
              distinctValues.push(null);
            }
            continue;
          }
          const k = canonicalValueKey(v);
          if (!exactKeys.has(k)) {
            exactKeys.add(k);
            distinctValues.push(v);
          }
        }
        const sortedKeys = [...exactKeys].sort();
        internKey = `SET:${hasNullScalar ? 1 : 0}:[${sortedKeys.join(",")}]`;
        summary = interner.intern(
          internKey,
          {
            kind: "set",
            totalRows: 1, // non-empty indicator; multiplicity changes 1->2 inside set don't alter IN/ANY/ALL!
            hasNullScalar,
            exactKeys,
            distinctValues,
          },
          mark
        );
      }

      interner.sweep(mark);
      return [[summary, 1]];
    })
  );
}

/**
 * Walks a subquery `SelectStmt` to discover all `ColumnRef`s that resolve to `outerLayout`
 * (or its ancestors) rather than local tables/aliases inside `subStmt`!
 */
function findOuterCorrelationRefs(
  subStmt: SelectStmt,
  outerLayout: RowLayout,
  inheritedCtes: ReadonlyMap<string, CompiledCteEntry>
): string[] {
  const found = new Set<string>();

  function scanStmt(
    stmt: SelectStmt,
    parentScope: RowLayout,
    depthToOuter: number,
    ctes: ReadonlyMap<string, CompiledCteEntry>
  ): void {
    const nextCtes = new Map(ctes);
    if (stmt.withClause?.ctes) {
      for (const cNode of stmt.withClause.ctes) {
        if ("CommonTableExpr" in cNode && cNode.CommonTableExpr) {
          const cte = cNode.CommonTableExpr;
          const cname = (cte.ctename ?? "").toLowerCase();
          const cteSub = unwrapSelectStmt(cte.ctequery);
          if (cteSub) {
            scanStmt(cteSub, parentScope, depthToOuter, nextCtes);
            nextCtes.set(cname, {
              name: cname,
              colAliases: cte.aliascolnames
                ? extractStringList(cte.aliascolnames)
                : undefined,
              stmt: cteSub,
            });
          }
        }
      }
    }

    if (stmt.op && stmt.op !== "SETOP_NONE") {
      if (stmt.larg) scanStmt(stmt.larg, parentScope, depthToOuter, nextCtes);
      if (stmt.rarg) scanStmt(stmt.rarg, parentScope, depthToOuter, nextCtes);
      return;
    }

    // Build mock local `RowLayout` of all columns exposed by `stmt.fromClause`
    const localSlots: ColumnSlot[] = [];
    if (stmt.fromClause) {
      for (const fi of stmt.fromClause) {
        collectStaticFromColumns(fi, parentScope, depthToOuter, nextCtes, localSlots);
      }
    }
    const localLayout = new RowLayout(localSlots, { parent: parentScope });

    // Also collect output aliases so `ORDER BY alias` / `GROUP BY alias` isn't mistaken for an outer column
    const outputAliases = new Set<string>();
    for (const t of stmt.targetList ?? []) {
      if ("ResTarget" in t && t.ResTarget?.name) {
        outputAliases.add(t.ResTarget.name.toLowerCase());
      }
    }

    const clausesToScan: unknown[] = [
      stmt.targetList,
      stmt.whereClause,
      stmt.groupClause,
      stmt.havingClause,
      stmt.distinctClause,
      stmt.windowClause,
      stmt.sortClause,
      stmt.limitCount,
      stmt.limitOffset,
      stmt.valuesLists,
    ];
    for (const fi of stmt.fromClause ?? []) {
      collectJoinQualsAndFuncArgs(fi, clausesToScan);
    }

    for (const c of clausesToScan) {
      scanExpr(c, localLayout, depthToOuter, nextCtes, outputAliases);
    }
  }

  function collectStaticFromColumns(
    fi: Node,
    parentScope: RowLayout,
    depthToOuter: number,
    ctes: ReadonlyMap<string, CompiledCteEntry>,
    slotsOut: ColumnSlot[]
  ): void {
    if ("RangeVar" in fi && fi.RangeVar) {
      const rv = fi.RangeVar;
      const relname = rv.relname ?? "";
      const alias = rv.alias?.aliasname ?? relname;
      const colAliases = rv.alias?.colnames
        ? extractStringList(rv.alias.colnames)
        : undefined;

      if (!rv.schemaname && ctes.has(relname.toLowerCase())) {
        const cte = ctes.get(relname.toLowerCase())!;
        const names = inferStaticSelectOutputNames(cte.stmt, ctes);
        names.forEach((n, i) => {
          slotsOut.push({
            tableAlias: alias,
            name: colAliases?.[i] ?? cte.colAliases?.[i] ?? n,
            index: slotsOut.length,
          });
        });
        return;
      }

      // Unknown or physical table: inspect `outerLayout` is only reached if NOT in local table!
      // Look up physical columns via `collectStaticFromColumns` helper stored on closure? Wait:
      // we have `subStmt` base tables validated earlier; pass physical catalog via outer function?
      // Even simpler: look up `physicalCols` via `resolvePhysicalCols(rv)`!
      const physCols = lookupPhysicalCols(rv);
      physCols.forEach((n, i) => {
        slotsOut.push({
          tableAlias: alias,
          name: colAliases?.[i] ?? n,
          index: slotsOut.length,
        });
      });
      return;
    }

    if ("JoinExpr" in fi && fi.JoinExpr) {
      if (fi.JoinExpr.larg) {
        collectStaticFromColumns(
          fi.JoinExpr.larg,
          parentScope,
          depthToOuter,
          ctes,
          slotsOut
        );
      }
      if (fi.JoinExpr.rarg) {
        collectStaticFromColumns(
          fi.JoinExpr.rarg,
          parentScope,
          depthToOuter,
          ctes,
          slotsOut
        );
      }
      return;
    }

    if ("RangeSubselect" in fi && fi.RangeSubselect) {
      const rs = fi.RangeSubselect;
      const alias = rs.alias?.aliasname ?? "__sub__";
      const colAliases = rs.alias?.colnames
        ? extractStringList(rs.alias.colnames)
        : undefined;
      const rsSub = unwrapSelectStmt(rs.subquery);
      if (rsSub) {
        // For LATERAL subselects, any outer refs to current local slots are local, while refs reaching `outerLayout` still record!
        const lateralParent = rs.lateral
          ? new RowLayout([...slotsOut], { parent: parentScope })
          : parentScope;
        const nextDepth = rs.lateral ? depthToOuter + 1 : depthToOuter;
        scanStmt(rsSub, lateralParent, nextDepth, ctes);
        const names = inferStaticSelectOutputNames(rsSub, ctes);
        names.forEach((n, i) => {
          slotsOut.push({
            tableAlias: alias,
            name: colAliases?.[i] ?? n,
            index: slotsOut.length,
          });
        });
      }
      return;
    }

    if ("RangeFunction" in fi && fi.RangeFunction) {
      const rf = fi.RangeFunction;
      const alias = rf.alias?.aliasname ?? "fn";
      const colAliases = rf.alias?.colnames
        ? extractStringList(rf.alias.colnames)
        : undefined;
      slotsOut.push({
        tableAlias: alias,
        name: colAliases?.[0] ?? alias,
        index: slotsOut.length,
      });
    }
  }

  function collectJoinQualsAndFuncArgs(fi: Node, out: unknown[]): void {
    if ("JoinExpr" in fi && fi.JoinExpr) {
      if (fi.JoinExpr.larg) collectJoinQualsAndFuncArgs(fi.JoinExpr.larg, out);
      if (fi.JoinExpr.rarg) collectJoinQualsAndFuncArgs(fi.JoinExpr.rarg, out);
      if (fi.JoinExpr.quals) out.push(fi.JoinExpr.quals);
    } else if ("RangeFunction" in fi && fi.RangeFunction) {
      out.push(fi.RangeFunction.functions);
    }
  }

  function scanExpr(
    node: unknown,
    localLayout: RowLayout,
    depthToOuter: number,
    ctes: ReadonlyMap<string, CompiledCteEntry>,
    outputAliases: ReadonlySet<string>
  ): void {
    if (!node || typeof node !== "object") return;
    if (Array.isArray(node)) {
      for (const item of node) {
        scanExpr(item, localLayout, depthToOuter, ctes, outputAliases);
      }
      return;
    }
    const rec = node as Record<string, unknown>;
    if ("SubLink" in rec && rec.SubLink) {
      const sl = rec.SubLink as SubLink;
      if (sl.testexpr) {
        scanExpr(sl.testexpr, localLayout, depthToOuter, ctes, outputAliases);
      }
      const slSub = unwrapSelectStmt(sl.subselect);
      if (slSub) {
        scanStmt(
          slSub,
          localLayout,
          depthToOuter + 1,
          ctes
        );
      }
      return;
    }
    if ("ColumnRef" in rec && rec.ColumnRef) {
      const fields = (rec.ColumnRef as { fields?: Node[] }).fields ?? [];
      if (fields.length === 1) {
        const cname = extractPgString(fields[0]);
        if (!cname) return;
        const res = localLayout.resolve(undefined, cname);
        if (res.kind === "local") return;
        if (outputAliases.has(cname.toLowerCase())) return;
        if (res.kind === "outer" && res.outerDepth >= depthToOuter) {
          const adjDepth = res.outerDepth - depthToOuter + 1;
          found.add(`${adjDepth}:${res.index}`);
        }
      } else if (fields.length >= 2) {
        const q = extractPgString(fields[fields.length - 2]) ?? undefined;
        const last = fields[fields.length - 1]!;
        if ("A_Star" in last) return;
        const cname = extractPgString(last) ?? "";
        const res = localLayout.resolve(q, cname);
        if (res.kind === "outer" && res.outerDepth >= depthToOuter) {
          const adjDepth = res.outerDepth - depthToOuter + 1;
          found.add(`${adjDepth}:${res.index}`);
        }
      }
      return;
    }
    for (const v of Object.values(rec)) {
      if (v && typeof v === "object") {
        scanExpr(v, localLayout, depthToOuter, ctes, outputAliases);
      }
    }
  }

  function inferStaticSelectOutputNames(
    s: SelectStmt,
    ctes: ReadonlyMap<string, CompiledCteEntry>
  ): string[] {
    if (s.op && s.op !== "SETOP_NONE" && s.larg) {
      return inferStaticSelectOutputNames(s.larg, ctes);
    }
    if (s.valuesLists && s.valuesLists.length > 0) {
      const first = s.valuesLists[0] as Node | Node[] | undefined;
      const len = Array.isArray(first)
        ? first.length
        : first && "List" in first
          ? (first.List?.items?.length ?? 1)
          : 1;
      return Array.from({ length: len }, (_, i) => `column${i + 1}`);
    }
    const mockSlots: ColumnSlot[] = [];
    for (const fi of s.fromClause ?? []) {
      collectStaticFromColumns(fi, new RowLayout([]), 999, ctes, mockSlots);
    }
    const mockLayout = new RowLayout(mockSlots);
    const out: string[] = [];
    for (const t of s.targetList ?? []) {
      if (!("ResTarget" in t) || !t.ResTarget) continue;
      const star = inspectStarTarget(t.ResTarget.val);
      if (star) {
        for (const c of mockLayout.expandStar(star.qualifier)) out.push(c.name);
      } else {
        out.push(inferTargetColumnName(t.ResTarget));
      }
    }
    return out;
  }

  const lookupPhysicalCols = (rv: RangeVar): string[] => {
    return staticCatalogColumns(rv, findOuterCorrelationRefsCatalogRef!);
  };

  scanStmt(subStmt, outerLayout, 1, inheritedCtes);
  return [...found].sort();
}

// Thread-safe synchronous catalog reference during `compileLiveSqlCircuit`
let findOuterCorrelationRefsCatalogRef: {
  catalog: TableSchemaCatalog;
  defaultSchema: string;
} | null = null;

function staticCatalogColumns(
  rv: RangeVar,
  ref: { catalog: TableSchemaCatalog; defaultSchema: string }
): string[] {
  const schema = rv.schemaname || ref.defaultSchema;
  const rel = ref.catalog.getRelation(schema, rv.relname ?? "");
  return rel ? rel.columns.map((c) => c.name) : [];
}

// Wrap `compileLiveSqlCircuit` catalog ref cleanly:
const _origCompileLiveSqlCircuit = compileLiveSqlCircuit;
export function compileLiveSql(options: {
  sql: string;
  params?: readonly unknown[];
  catalog: TableSchemaCatalog;
  defaultSchema?: string;
  ivmState?: SqliteCircuitStateBinding;
  maxQueryWorkBudget?: number;
}): CompiledLiveSqlCircuit {
  const prev = findOuterCorrelationRefsCatalogRef;
  findOuterCorrelationRefsCatalogRef = {
    catalog: options.catalog,
    defaultSchema: options.defaultSchema ?? "public",
  };
  try {
    return _origCompileLiveSqlCircuit(options);
  } finally {
    findOuterCorrelationRefsCatalogRef = prev;
  }
}

// ============================================================================
// `GROUP BY`, Global Aggregates (Kim's COUNT Bug Safe!), & `HAVING`
// ============================================================================

function collectTopLevelAggregates(exprs: readonly Node[]): FuncCall[] {
  const out: FuncCall[] = [];
  const seenKeys = new Set<string>();

  function walk(n: unknown): void {
    if (!n || typeof n !== "object") return;
    if (Array.isArray(n)) {
      for (const item of n) walk(item);
      return;
    }
    const rec = n as Record<string, unknown>;
    // Never cross into nested `SubLink`s — those belong to the inner query's aggregation scope!
    if ("SubLink" in rec && rec.SubLink) {
      const sl = rec.SubLink as SubLink;
      if (sl.testexpr) walk(sl.testexpr);
      return;
    }
    if ("FuncCall" in rec && rec.FuncCall) {
      const fc = rec.FuncCall as FuncCall;
      if (isAggregateFuncCall(fc)) {
        const k = astStructuralKey(fc);
        if (!seenKeys.has(k)) {
          seenKeys.add(k);
          out.push(fc);
        }
        return;
      }
      // If window function `SUM(x) OVER (...)`, its arguments might themselves reference an aggregate in `SELECT SUM(SUM(x)) OVER ()`!
      if (isWindowFuncCall(fc)) {
        for (const a of fc.args ?? []) walk(a);
        if (fc.over?.partitionClause) walk(fc.over.partitionClause);
        if (fc.over?.orderClause) walk(fc.over.orderClause);
        return;
      }
    }
    for (const v of Object.values(rec)) {
      if (v && typeof v === "object") walk(v);
    }
  }

  for (const e of exprs) walk(e);
  return out;
}

function compileGroupByAndAggregates(
  inputRel: CompiledRelation,
  rawGroupNodes: readonly Node[],
  aggCalls: readonly FuncCall[],
  expandedTargets: ReadonlyArray<{ name: string; expr: Node }>,
  havingClause: Node | undefined,
  env: CompilerEnv
): {
  rel: CompiledRelation;
  aggKeyToSlot: Map<string, number>;
  groupOutputKeyIndices: number[];
} {
  // Resolve `GROUP BY` ordinals (`GROUP BY 1`) and output aliases (`GROUP BY alias`)
  const groupExprs: Node[] = rawGroupNodes.map((gn) => {
    const ord = extractPositiveIntOrdinal(gn);
    if (ord !== null) {
      if (ord < 1 || ord > expandedTargets.length) {
        throw new LiveSqlValidationError(
          `GROUP BY position ${ord} is not in select list`
        );
      }
      return expandedTargets[ord - 1]!.expr;
    }
    if ("ColumnRef" in gn && gn.ColumnRef) {
      const fields = gn.ColumnRef.fields ?? [];
      if (fields.length === 1) {
        const cname = extractPgString(fields[0]);
        if (cname && inputRel.layout.resolve(undefined, cname).kind === "missing") {
          const matchTarget = expandedTargets.find(
            (t) => t.name.toLowerCase() === cname.toLowerCase()
          );
          if (matchTarget) return matchTarget.expr;
        }
      }
    }
    return gn;
  });

  // Lower any `SubLink`s inside `groupExprs` or inside aggregate argument/filter expressions!
  const aggSubExprs: Node[] = [...groupExprs];
  for (const fc of aggCalls) {
    if (fc.args) aggSubExprs.push(...fc.args);
    if (fc.agg_filter) aggSubExprs.push(fc.agg_filter);
  }
  const withAggSublinks = attachExpressionSublinks(inputRel, aggSubExprs, env);
  const preGroupRel = withAggSublinks.rel;

  const preGroupCtx: EvalContext = {
    layout: preGroupRel.layout,
    params: env.params,
    outerSlotMap: preGroupRel.outerSlotMap,
    sublinkSlotMap: withAggSublinks.sublinkSlotMap,
  };

  const groupCount = groupExprs.length;
  const aggCount = aggCalls.length;
  const corrEntries = [...preGroupRel.outerSlotMap.entries()];
  const corrCount = corrEntries.length;
  const postWidth = groupCount + aggCount + corrCount;

  // Build post-group `RowLayout` & AST key map
  const postSlots: ColumnSlot[] = [];
  // A group key keeps its string type: char(n) keys are held padded and read without the
  // padding, and varchar ones keep `ch = vc` in HAVING comparing as char(n) (#309).
  const groupStringTypes = groupExprs.map((ge): string | undefined => {
    // A name key stays name, so ARRAY[ch, nm] after GROUP BY is still a name[].
    const k = resolvedStringKind(ge, preGroupCtx);
    if (k === "bpchar" || k === "varchar" || k === "name") return k;
    const ak = arrayStringKind(ge, preGroupCtx);
    return ak === "bpchar" || ak === "varchar" ? `${ak}[]` : undefined;
  });
  // char(n) and char(n)[] keys are sent as Postgres prints them, with their padding.
  // ROW(ch) keys keep their char(n) fields' padding too, and are read without it.
  const groupPadShapes = groupExprs.map((ge) => {
    const shape = padShapeOf(ge, preGroupCtx);
    return typeof shape === "object" ? shape : undefined;
  });
  const bpcharGroups = groupStringTypes.map(
    (t, g) => t === "bpchar" || t === "bpchar[]" || groupPadShapes[g] !== undefined
  );
  const aggKeyToSlot = new Map<string, number>();

  for (let g = 0; g < groupCount; g++) {
    const ge = groupExprs[g]!;
    aggKeyToSlot.set(astStructuralKey(ge), g);
    // If `ge` is a `ColumnRef`, preserve its `(tableAlias, colName)` so `SELECT a.i` and `SELECT i` both work!
    const colInfo = extractColumnSlotIdentity(ge, preGroupRel.layout);
    postSlots.push({
      tableAlias: colInfo.tableAlias,
      name: colInfo.name ?? `__group_${g}`,
      index: g,
      ...(groupStringTypes[g] !== undefined ? { typeName: groupStringTypes[g] } : {}),
      ...withPadShape(groupPadShapes[g]),
    });
  }

  for (let a = 0; a < aggCount; a++) {
    const slotIdx = groupCount + a;
    aggKeyToSlot.set(astStructuralKey(aggCalls[a]!), slotIdx);
    postSlots.push({
      tableAlias: "",
      name: `__agg_${a}`,
      index: slotIdx,
      hiddenFromStar: true,
      internal: true,
      // min/max keep their argument's string type: a char(n) value (or array) is held
      // padded and compared without its padding, a varchar one compares with char(n) as
      // char(n) (#309). array_agg is an array of its argument's type.
      ...withTypeName(aggregateResultStringType(aggCalls[a]!, preGroupCtx)),
      ...withPadShape(aggregateResultPadShape(aggCalls[a]!, preGroupCtx)),
    });
  }

  const postOuterSlotMap = new Map<string, number>();
  for (let c = 0; c < corrCount; c++) {
    const slotIdx = groupCount + aggCount + c;
    postSlots.push({
      tableAlias: "",
      name: `__corr_${c}`,
      index: slotIdx,
      hiddenFromStar: true,
      internal: true,
    });
    postOuterSlotMap.set(corrEntries[c]![0], slotIdx);
  }

  const postLayout = new RowLayout(postSlots, {
    parent: env.domain.outerLayout,
  });

  const interner = new TupleInterner<KeyValue<string, TupleValues>>();
  let groupedStream: ScopedStream;
  const algebraicSpecs = env.opAlgebraicGroupBy
    ? tryBuildAlgebraicAggSpecs(aggCalls, preGroupRel.layout)
    : null;

  if (algebraicSpecs !== null && env.opAlgebraicGroupBy) {
    groupedStream = preGroupRel.stream.pipe(
      env.opAlgebraicGroupBy({
        specs: algebraicSpecs,
        groupExprs,
        corrIndicesInInput: corrEntries.map(([, idx]) => idx),
        preGroupCtx,
        domainStream: groupCount === 0 ? env.domain.stream : undefined,
      })
    );
  } else if (groupCount > 0) {
    // Explicit `GROUP BY`: empty input produces 0 groups!
    groupedStream = preGroupRel.stream.pipe(
      map(([corrKey, tup]) => {
        const gVals = groupExprs.map((ge) => evalSqlExpr(ge, tup, preGroupCtx));
        const gKey = `${corrKey}|${canonicalTupleKey(gVals)}`;
        return [
          gKey,
          [corrKey, gVals, tup] as [string, unknown[], TupleValues],
        ] as KeyValue<string, [string, unknown[], TupleValues]>;
      }),
      env.opReduce((entries) => {
        const weighted: WeightedRowEntry[] = [];
        let sampleCorrKey = "0";
        let sampleGVals: unknown[] | null = null;
        let sampleTup: TupleValues | null = null;

        for (const [[ck, gVals, tup], mult] of entries) {
          if (mult <= 0) continue;
          sampleCorrKey = ck;
          if (!sampleGVals) {
            sampleGVals = gVals;
            sampleTup = tup;
          }
          weighted.push({ tuple: tup, multiplicity: mult });
        }

        if (weighted.length === 0 || !sampleGVals || !sampleTup) return [];

        const out = new Array<unknown>(postWidth);
        for (let g = 0; g < groupCount; g++) {
          out[g] = bpcharGroups[g] ? evalOutputExpr(groupExprs[g], sampleTup, preGroupCtx) : sampleGVals[g];
        }
        for (let a = 0; a < aggCount; a++) {
          out[groupCount + a] = evaluateAggregateCall(
            aggCalls[a]!,
            weighted,
            preGroupCtx
          );
        }
        for (let c = 0; c < corrCount; c++) {
          out[groupCount + aggCount + c] = sampleTup[corrEntries[c]![1]];
        }

        const mark = interner.beginPass();
        const pair = interner.intern(
          `${sampleCorrKey}|${canonicalTupleKey(out)}`,
          [sampleCorrKey, out] as KeyValue<string, TupleValues>,
          mark
        );
        interner.sweep(mark);
        return [[pair, 1]];
      }),
      map(([_gk, pair]) => pair)
    );
  } else {
    // Ungrouped Global Aggregation (`SELECT SUM(j), COUNT(*) FROM t`):
    // `LEFT JOIN` `env.domain.stream` with `preGroupRel.stream` on `corrKey` so an empty table
    // STILL emits 1 row (`{ sum: null, count: 0 }`) for every active correlation key!
    const tupleInterner = new TupleInterner<TupleValues>();
    groupedStream = env.domain.stream.pipe(
      env.opJoin(preGroupRel.stream, "left"),
      env.opReduce((entries) => {
        let domainPresent = false;
        let sampleCorrTuple: TupleValues | null = null;
        const weighted: WeightedRowEntry[] = [];

        for (const [[corrTup, rowTup], mult] of entries) {
          if (mult <= 0) continue;
          domainPresent = true;
          if (!sampleCorrTuple && corrTup) sampleCorrTuple = corrTup;
          if (rowTup !== null) {
            weighted.push({ tuple: rowTup, multiplicity: mult });
          }
        }

        if (!domainPresent) return [];

        // If `HAVING` without `GROUP BY` and without aggregates was used on an empty table, 0 rows
        if (aggCount === 0 && weighted.length === 0) return [];

        const out = new Array<unknown>(postWidth);
        for (let a = 0; a < aggCount; a++) {
          out[a] = evaluateAggregateCall(aggCalls[a]!, weighted, preGroupCtx);
        }
        for (let c = 0; c < corrCount; c++) {
          out[aggCount + c] = sampleCorrTuple ? sampleCorrTuple[c] : null;
        }

        const mark = tupleInterner.beginPass();
        const internedOut = tupleInterner.intern(
          canonicalTupleKey(out),
          out,
          mark
        );
        tupleInterner.sweep(mark);
        return [[internedOut, 1]];
      })
    );
  }

  let postRel: CompiledRelation = {
    stream: groupedStream,
    layout: postLayout,
    outerSlotMap: postOuterSlotMap,
    outputColumns: [],
  };

  // Apply `HAVING` clause (supporting `SubLink`s and aggregates inside `HAVING`!)
  if (havingClause) {
    const withHavingSub = attachExpressionSublinks(postRel, [havingClause], env);
    const havingMap = new Map<object, number>(withHavingSub.sublinkSlotMap);
    bindAstKeysToNodeRefs([havingClause], aggKeyToSlot, new Map(), havingMap);
    const havingCtx: EvalContext = {
      layout: withHavingSub.rel.layout,
      params: env.params,
      outerSlotMap: withHavingSub.rel.outerSlotMap,
      sublinkSlotMap: havingMap,
    };
    postRel = {
      ...withHavingSub.rel,
      stream: withHavingSub.rel.stream.pipe(
        filter(([_ck, tup]) => evalSqlPredicate(havingClause, tup, havingCtx))
      ),
    };
  }

  return {
    rel: postRel,
    aggKeyToSlot,
    groupOutputKeyIndices:
      groupCount > 0
        ? Array.from({ length: groupCount }, (_, i) => i)
        : [0], // Global aggregate produces at most 1 row!
  };
}

// ============================================================================
// Window Functions (`OVER (PARTITION BY ... ORDER BY ... ROWS/RANGE ...)`)
// ============================================================================

function collectTopLevelWindowCalls(
  exprs: readonly Node[]
): Array<{ fc: FuncCall; key: string }> {
  const out: Array<{ fc: FuncCall; key: string }> = [];
  const seen = new Set<string>();

  function walk(n: unknown): void {
    if (!n || typeof n !== "object") return;
    if (Array.isArray(n)) {
      for (const item of n) walk(item);
      return;
    }
    const rec = n as Record<string, unknown>;
    if ("SubLink" in rec && rec.SubLink) {
      const sl = rec.SubLink as SubLink;
      if (sl.testexpr) walk(sl.testexpr);
      return;
    }
    if ("FuncCall" in rec && rec.FuncCall) {
      const fc = rec.FuncCall as FuncCall;
      if (isWindowFuncCall(fc)) {
        const k = astStructuralKey(fc);
        if (!seen.has(k)) {
          seen.add(k);
          out.push({ fc, key: k });
        }
        return;
      }
    }
    for (const v of Object.values(rec)) {
      if (v && typeof v === "object") walk(v);
    }
  }

  for (const e of exprs) walk(e);
  return out;
}

function compileWindowFunctions(
  inputRel: CompiledRelation,
  windowCalls: ReadonlyArray<{ fc: FuncCall; key: string }>,
  windowClauseDefs: readonly Node[],
  precomputedAggMap: ReadonlyMap<string, number>,
  env: CompilerEnv
): {
  rel: CompiledRelation;
  winKeyToSlot: Map<string, number>;
} {
  // Build named `WINDOW w AS (...)` lookup map
  const namedWindows = new Map<string, WindowDef>();
  for (const wn of windowClauseDefs) {
    if ("WindowDef" in wn && wn.WindowDef?.name) {
      namedWindows.set(wn.WindowDef.name.toLowerCase(), wn.WindowDef);
    }
  }

  let curRel = inputRel;
  const winKeyToSlot = new Map<string, number>();

  for (const { fc, key } of windowCalls) {
    const winDef = resolveWindowDef(fc.over!, namedWindows);
    const curWidth = curRel.layout.width;
    const newSlotIdx = curWidth;

    const boundNodes = new Map<object, number>();
    const allWinExprs: Node[] = [
      ...(fc.args ?? []),
      ...(fc.agg_filter ? [fc.agg_filter] : []),
      ...(winDef.partitionClause ?? []),
      ...(winDef.orderClause ?? []),
      ...(winDef.startOffset ? [winDef.startOffset] : []),
      ...(winDef.endOffset ? [winDef.endOffset] : []),
    ];
    bindAstKeysToNodeRefs(allWinExprs, precomputedAggMap, winKeyToSlot, boundNodes);

    const winCtx: EvalContext = {
      layout: curRel.layout,
      params: env.params,
      outerSlotMap: curRel.outerSlotMap,
      sublinkSlotMap: boundNodes,
    };

    const partExprs = winDef.partitionClause ?? [];
    const orderNodes = winDef.orderClause ?? [];
    const sortCmp =
      orderNodes.length > 0
        ? buildTupleSortComparator(orderNodes, winCtx)
        : null;
    const interner = new TupleInterner<KeyValue<string, TupleValues>>();

    const nextStream: ScopedStream = curRel.stream.pipe(
      map(([corrKey, tup]) => {
        const pKey =
          partExprs.length === 0
            ? corrKey
            : `${corrKey}|${canonicalTupleKey(
                partExprs.map((pe) => evalSqlExpr(pe, tup, winCtx))
              )}`;
        return [pKey, [corrKey, tup] as [string, TupleValues]] as KeyValue<
          string,
          [string, TupleValues]
        >;
      }),
      env.opReduce((entries) => {
        const expanded: Array<[string, TupleValues]> = [];
        for (const [pair, mult] of entries) {
          if (mult <= 0) continue;
          for (let c = 0; c < mult; c++) expanded.push(pair);
        }
        if (expanded.length === 0) return [];

        expanded.sort((a, b) => {
          if (sortCmp) {
            const c = sortCmp(a[1], b[1]);
            if (c !== 0) return c;
          }
          const ka = canonicalTupleKey(a[1]);
          const kb = canonicalTupleKey(b[1]);
          return ka < kb ? -1 : ka > kb ? 1 : 0;
        });

        const orderedTuples = expanded.map((p) => p[1]);
        const winValues = evaluateWindowCallForPartition(
          fc,
          winDef,
          orderedTuples,
          winCtx
        );

        const counts = new Map<
          string,
          { pair: KeyValue<string, TupleValues>; count: number }
        >();
        const mark = interner.beginPass();

        for (let i = 0; i < expanded.length; i++) {
          const [ck, origTup] = expanded[i]!;
          const ext = new Array<unknown>(curWidth + 1);
          for (let k = 0; k < curWidth; k++) ext[k] = origTup[k];
          ext[newSlotIdx] = winValues[i];
          const tk = `${ck}|${canonicalTupleKey(ext)}`;
          const ex = counts.get(tk);
          if (ex) {
            ex.count++;
          } else {
            counts.set(tk, {
              pair: interner.intern(
                tk,
                [ck, ext] as KeyValue<string, TupleValues>,
                mark
              ),
              count: 1,
            });
          }
        }
        interner.sweep(mark);
        return [...counts.values()].map((e) => [e.pair, e.count]);
      }),
      map(([_pk, pair]) => pair)
    );

    const nextSlots: ColumnSlot[] = [
      ...curRel.layout.slots,
      {
        tableAlias: "",
        name: `__win_${newSlotIdx}`,
        index: newSlotIdx,
        hiddenFromStar: true,
        internal: true,
        ...withTypeName(aggregateResultStringType(fc, winCtx)),
        ...withPadShape(aggregateResultPadShape(fc, winCtx)),
      },
    ];
    curRel = {
      ...curRel,
      stream: nextStream,
      layout: new RowLayout(nextSlots, { parent: curRel.layout.parent }),
    };
    winKeyToSlot.set(key, newSlotIdx);
  }

  return { rel: curRel, winKeyToSlot };
}

function resolveWindowDef(
  winDef: WindowDef,
  namedWindows: ReadonlyMap<string, WindowDef>
): WindowDef {
  if (!winDef.refname) return winDef;
  const base = namedWindows.get(winDef.refname.toLowerCase());
  if (!base) {
    throw new LiveSqlValidationError(`window "${winDef.refname}" does not exist`);
  }
  return {
    ...base,
    partitionClause: winDef.partitionClause ?? base.partitionClause,
    orderClause: winDef.orderClause ?? base.orderClause,
    frameOptions:
      winDef.frameOptions && (winDef.frameOptions & 1) !== 0
        ? winDef.frameOptions
        : base.frameOptions,
    startOffset: winDef.startOffset ?? base.startOffset,
    endOffset: winDef.endOffset ?? base.endOffset,
  };
}

// ============================================================================
// AST Normalization & Slot Resolution Helpers
// ============================================================================

function inspectStarTarget(
  val: Node | undefined
): { isStar: true; qualifier?: string } | null {
  if (!val || !("ColumnRef" in val) || !val.ColumnRef) return null;
  const fields = val.ColumnRef.fields ?? [];
  if (fields.length === 1 && "A_Star" in fields[0]!) {
    return { isStar: true };
  }
  if (fields.length >= 2 && "A_Star" in fields[fields.length - 1]!) {
    const q = extractPgString(fields[fields.length - 2]) ?? undefined;
    return { isStar: true, qualifier: q };
  }
  return null;
}

function makeLocalSlotRefNode(tableAlias: string, colName: string): Node {
  const fields: Node[] = [];
  if (tableAlias) {
    fields.push({ String: { sval: tableAlias } } as Node);
  }
  fields.push({ String: { sval: colName } } as Node);
  return { ColumnRef: { fields } } as Node;
}

/**
 * Strips byte `location` offsets from `libpg-query` AST nodes so structurally
 * identical expressions (`SELECT COUNT(*)` vs `HAVING COUNT(*) > 1`) produce identical keys!
 */
function astStructuralKey(node: unknown): string {
  return JSON.stringify(node, (k, v) => {
    if (
      k === "location" ||
      k === "stmt_location" ||
      k === "stmt_len" ||
      k === "list_start" ||
      k === "list_end" ||
      k === "rexpr_list_start" ||
      k === "rexpr_list_end"
    ) {
      return undefined;
    }
    if (typeof v === "bigint") return `${v.toString(10)}n`;
    return v;
  });
}

function bindAstKeysToNodeRefs(
  roots: readonly Node[],
  aggMap: ReadonlyMap<string, number>,
  winMap: ReadonlyMap<string, number>,
  targetMap: Map<object, number>
): void {
  function walk(n: unknown): void {
    if (!n || typeof n !== "object") return;
    if (Array.isArray(n)) {
      for (const item of n) walk(item);
      return;
    }
    const rec = n as Record<string, unknown>;
    if ("SubLink" in rec && rec.SubLink) {
      const sl = rec.SubLink as SubLink;
      if (sl.testexpr) walk(sl.testexpr);
      return;
    }
    // Check if this exact AST node matches a `GROUP BY` expression, Aggregate `FuncCall`, or Window `FuncCall`!
    if ("FuncCall" in rec && rec.FuncCall) {
      const fc = rec.FuncCall as FuncCall;
      const k = astStructuralKey(fc);
      const winSlot = winMap.get(k);
      if (winSlot !== undefined) {
        targetMap.set(rec, winSlot);
        return;
      }
      const aggSlot = aggMap.get(k);
      if (aggSlot !== undefined) {
        targetMap.set(rec, aggSlot);
        return;
      }
    }

    // Check non-FuncCall GROUP BY expression match (e.g. `GROUP BY a.i + 1` -> `SELECT (a.i + 1) * 2`)
    if (
      aggMap.size > 0 &&
      ("A_Expr" in rec ||
        "ColumnRef" in rec ||
        "TypeCast" in rec ||
        "CaseExpr" in rec ||
        "CoalesceExpr" in rec)
    ) {
      const exprKey = astStructuralKey(rec);
      const grpSlot = aggMap.get(exprKey);
      if (grpSlot !== undefined) {
        targetMap.set(rec, grpSlot);
        return;
      }
    }

    for (const v of Object.values(rec)) {
      if (v && typeof v === "object") walk(v);
    }
  }

  for (const r of roots) walk(r);
}

function extractColumnSlotIdentity(
  node: Node,
  preLayout: RowLayout
): { tableAlias: string; name?: string } {
  if ("ColumnRef" in node && node.ColumnRef) {
    const fields = node.ColumnRef.fields ?? [];
    if (fields.length === 1) {
      const cname = extractPgString(fields[0]);
      if (cname) {
        const res = preLayout.resolve(undefined, cname);
        if (res.kind === "local") {
          const slot = preLayout.slots[res.index]!;
          return { tableAlias: slot.tableAlias, name: slot.name };
        }
        return { tableAlias: "", name: cname };
      }
    } else if (fields.length >= 2) {
      const q = extractPgString(fields[fields.length - 2]) ?? "";
      const cname = extractPgString(fields[fields.length - 1]) ?? undefined;
      return { tableAlias: q, name: cname };
    }
  }
  return { tableAlias: "" };
}

function extractPositiveIntOrdinal(node: Node): number | null {
  if ("A_Const" in node && node.A_Const) {
    const v = decodeAConst(node.A_Const);
    if (typeof v === "number" && Number.isInteger(v) && v >= 1) {
      return v;
    }
  }
  return null;
}

/**
 * Builds a `RowLayout` for `ORDER BY` / `DISTINCT ON` where unqualified names match
 * `FROM` columns when unambiguous, or `SELECT` output aliases (`SELECT x + 1 AS alias ORDER BY alias`)!
 */
/**
 * The slot type of a projected column whose value keeps its char(n) padding: "bpchar" for
 * char(n), "bpchar[]" for char(n)[]. The slot is read without the padding.
 */
function projectedPaddedTypeName(
  t: Parameters<typeof inferProjectedColumnType>[0],
  layout: RowLayout,
  slots: Parameters<typeof inferProjectedColumnType>[2],
  ctx: EvalContext
): string | undefined {
  const inferred = inferProjectedColumnType(t, layout, slots);
  if (isBpcharTypeName(inferred)) return "bpchar";
  if (isBpcharArrayTypeName(inferred)) return "bpchar[]";
  if (t.fromStarSlotIndex === undefined && arrayStringKind(t.expr, ctx) === "bpchar") return "bpchar[]";
  return undefined;
}

/**
 * How a DISTINCT key reads an output value that keeps its char(n) padding: char(n) and the
 * elements of char(n)[] without it, rows field by field. Undefined when nothing is padded.
 */
function bpcharKeyNormalizer(expr: Node, ctx: EvalContext): ((v: unknown) => unknown) | undefined {
  const shape = padShapeOf(expr, ctx);
  if (shape === "bpchar") return trimBpcharValue;
  if (shape) return (v) => applyPadShape(shape, v);
  return undefined;
}

/** rowKeyNormalizers of a projection: one for each ROW(...) output with char(n) fields. */
function rowKeyNormalizersOf(
  targets: ReadonlyArray<{ expr: Node; fromStarSlotIndex?: number }>,
  ctx: EvalContext
): {
  rowKeyNormalizers?: ReadonlyArray<((v: unknown) => unknown) | undefined>;
  rowPadShapes?: ReadonlyArray<PadShape | undefined>;
} {
  const shapes = targets.map((t) => {
    const shape =
      t.fromStarSlotIndex !== undefined ? ctx.layout.slots[t.fromStarSlotIndex]?.padShape : padShapeOf(t.expr, ctx);
    return typeof shape === "object" ? shape : undefined;
  });
  const norms = shapes.map((shape) => (shape ? (v: unknown) => applyPadShape(shape, v) : undefined));
  return norms.some(Boolean) ? { rowKeyNormalizers: norms, rowPadShapes: shapes } : {};
}

/** untypedOutputs of a projection: the targets that are an untyped literal, NULL or parameter. */
function untypedOutputsOf(
  targets: ReadonlyArray<{ expr: Node; fromStarSlotIndex?: number }>,
  ctx: EvalContext
): { untypedOutputs?: readonly boolean[] } {
  const flags = targets.map((t) => t.fromStarSlotIndex === undefined && stringKindOf(t.expr, ctx) === "unknown");
  return flags.some(Boolean) ? { untypedOutputs: flags } : {};
}

/**
 * The pad shape of a projected ROW(...) output (or array of rows) whose char(n) fields keep their
 * padding: ORDER BY alias and DISTINCT ON read it field by field without the padding.
 */
function projectedRowPadShape(
  t: { expr: Node; fromStarSlotIndex?: number },
  layout: RowLayout,
  ctx: EvalContext
): PadShape | undefined {
  const shape = t.fromStarSlotIndex !== undefined ? layout.slots[t.fromStarSlotIndex]?.padShape : padShapeOf(t.expr, ctx);
  return typeof shape === "object" ? shape : undefined;
}

function buildProjectionAwareLayout(
  preLayout: RowLayout,
  projectedAliases: ReadonlyArray<{ name: string; index: number; typeName?: string; padShape?: PadShape }>
): RowLayout {
  const slots: ColumnSlot[] = preLayout.slots.map((s) => ({ ...s }));
  const existingUnqualified = new Set(
    preLayout.slots.filter((s) => !s.internal).map((s) => s.name.toLowerCase())
  );
  const aliasCounts = new Map<string, number>();
  for (const p of projectedAliases) {
    const lower = p.name.toLowerCase();
    aliasCounts.set(lower, (aliasCounts.get(lower) ?? 0) + 1);
  }

  projectedAliases.forEach((p, ordinal0) => {
    const lower = p.name.toLowerCase();
    if (!existingUnqualified.has(lower) && aliasCounts.get(lower) === 1) {
      slots.push({
        tableAlias: `__select_${ordinal0}__`,
        name: p.name,
        index: p.index,
        hiddenFromStar: true,
        ...(p.typeName ? { typeName: p.typeName } : {}),
        ...(p.padShape ? { padShape: p.padShape } : {}),
      });
    } else {
      slots.push({
        tableAlias: `__select_${ordinal0}__`,
        name: p.name,
        index: p.index,
        hiddenFromStar: true,
        qualifiedOnly: true,
        ...(p.typeName ? { typeName: p.typeName } : {}),
        ...(p.padShape ? { padShape: p.padShape } : {}),
      });
    }
  });

  return new RowLayout(slots, { parent: preLayout.parent });
}

function resolveSortClauseOrdinals(
  sortClause: readonly Node[],
  _preWidth: number,
  projCount: number,
  expandedTargets: ReadonlyArray<{ name: string; expr: Node }>
): Node[] {
  return sortClause.map((sn) => {
    if (!("SortBy" in sn) || !sn.SortBy || !sn.SortBy.node) return sn;
    const sb = sn.SortBy;
    const ord = extractPositiveIntOrdinal(sb.node!);
    if (ord !== null) {
      if (ord < 1 || ord > projCount) {
        throw new LiveSqlValidationError(
          `ORDER BY position ${ord} is not in select list`
        );
      }
      return {
        SortBy: {
          ...sb,
          node: makeLocalSlotRefNode(
            `__select_${ord - 1}__`,
            expandedTargets[ord - 1]!.name
          ),
        },
      } as Node;
    }

    // In PostgreSQL, a bare `ORDER BY ident` prefers a unique `SELECT` output column alias!
    if ("ColumnRef" in sb.node! && sb.node!.ColumnRef) {
      const fields = sb.node!.ColumnRef.fields ?? [];
      if (fields.length === 1) {
        const cname = extractPgString(fields[0]);
        if (cname) {
          const matches = expandedTargets
            .map((t, i) => ({ name: t.name, idx: i }))
            .filter((t) => t.name.toLowerCase() === cname.toLowerCase());
          if (matches.length === 1) {
            return {
              SortBy: {
                ...sb,
                node: makeLocalSlotRefNode(
                  `__select_${matches[0]!.idx}__`,
                  matches[0]!.name
                ),
              },
            } as Node;
          }
        }
      }
    }
    return sn;
  });
}

function resolveOrdinalExprList(
  exprs: readonly Node[],
  _preWidth: number,
  projCount: number,
  expandedTargets?: ReadonlyArray<{ name: string }>
): Node[] {
  return exprs.map((e) => {
    const ord = extractPositiveIntOrdinal(e);
    if (ord !== null && ord >= 1 && ord <= projCount) {
      return makeLocalSlotRefNode(
        `__select_${ord - 1}__`,
        expandedTargets?.[ord - 1]?.name ?? "?column?"
      );
    }
    return e;
  });
}

function extractCorrKeyFromTuple(
  tuple: TupleValues,
  outerSlotMap: ReadonlyMap<string, number>,
  corrKeys: readonly string[]
): string {
  if (corrKeys.length === 0) return "0";
  const vals = corrKeys.map((k) => {
    const idx = outerSlotMap.get(k);
    return idx !== undefined ? tuple[idx] : null;
  });
  return canonicalTupleKey(vals);
}

/**
 * The padding shape of a USING column merged from two row columns: theirs when both agree;
 * otherwise none, each side's rows settled with their own shape (`leftShape`, `rightShape`).
 */
function usingPadShapes(
  l: PadShape | undefined,
  r: PadShape | undefined
): { padShape?: PadShape; leftShape?: PadShape; rightShape?: PadShape } {
  const ls = typeof l === "object" ? l : undefined;
  const rs = typeof r === "object" ? r : undefined;
  if (ls === undefined && rs === undefined) return {};
  if (JSON.stringify(ls ?? null) === JSON.stringify(rs ?? null)) return { padShape: ls };
  return { ...(ls ? { leftShape: ls } : {}), ...(rs ? { rightShape: rs } : {}) };
}
