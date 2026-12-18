/**
 * Shape-to-LiveQuery Wire Adapter (`ShapeWireConfig`).
 *
 * Allows `/v1/shape` requests (`table`, `columns`, `where`, `params`, `replica`) to execute
 * directly on `LiveQueryManager` / `LiveQueryInstance` (stateless O(1)-RAM fast-path for
 * single-table shapes, DBSP IVM for `IN (SELECT ...)` subquery shapes) while preserving
 * 100% ElectricSQL v1 wire compatibility:
 * - Canonical row keys: `"schema"."table"/"pk1"/"pk2"` (`buildRowKey`)
 * - `headers.relation: [schema, table]`
 * - `electric-schema` metadata (`buildShapeSchema`)
 * - `replica=default` (PK + changed columns only) vs `replica=full` (full row + changed `old_value`)
 */

import {
  buildRowKey,
  computeShapeKey,
  getEffectiveKeyColumns,
  resolveProjectedColumns,
  ShapeValidationError,
} from "../engine/key.ts";
import type { WaitResult } from "../engine/waiters.ts";
import type { ShapeLogOffset } from "../offset.ts";
import { JSON_NULL } from "../pg/oids.ts";
import { getOwn, hasOwn, setOwn } from "../own-keys.ts";
import { buildOrderedParamList } from "../pg/wire.ts";
import { normalizeOutputValue } from "./row-output.ts";
import type {
  CompactionOptions,
  ReadLogResult,
  ReadRawChunkResult,
} from "../storage/interface.ts";
import type {
  CommittedTransaction,
  PgSnapshot,
  RelationColumn,
  RelationInfo,
  ReplicaMode,
  RowData,
  ShapeDefinition,
  SubsetParams,
  SubsetSnapshotResult,
} from "../types.ts";
import type { SchemaChangeEvent } from "../pg/ingestor.ts";
import {
  resolveWhereConstants,
  WhereConstantError,
} from "../where/constants.ts";
import { type CompiledWhereFilter } from "../where/evaluator.ts";
import type { SnapshotProvider } from "../types.ts";
import type { LiveQueryInstance } from "./live-query-instance.ts";
import type { LiveQueryManager } from "./live-query-manager.ts";

export interface ShapeWireConfig {
  readonly schema: string;
  readonly table: string;
  readonly replica: ReplicaMode;
  readonly projectedColumns?: readonly string[];
  /** Optional typed `/v1/shape` WHERE filter for exact PG collation/numeric/constant parity. */
  readonly whereFilter?: CompiledWhereFilter;
  /** Original `/v1/shape` definition persisted in SQLite `ShapeMeta` for zero-downtime restarts. */
  readonly definition?: ShapeDefinition;
}

function quotePgIdent(ident: string): string {
  return `"${ident.replace(/"/g, '""')}"`;
}

/**
 * Validates a compiled `/v1/shape` WHERE filter against Postgres catalog metadata
 * and canonicalizes typed constants (dates, intervals, enums, uuids, jsonb, bytea).
 * Throws `ShapeValidationError` (HTTP 400) for unsupported collations, types, or invalid constants.
 */
export async function prepareShapeWhereFilter(
  filter: CompiledWhereFilter,
  relation: RelationInfo,
  snapshotProvider: SnapshotProvider
): Promise<{
  filter: CompiledWhereFilter;
  constants: Record<string, string | null>;
}> {
  const known = new Set(relation.columns.map((c) => c.name));
  for (const col of filter.referencedColumns) {
    if (!known.has(col)) {
      throw new ShapeValidationError(
        "where",
        `Column "${col}" does not exist on table "${relation.schema}"."${relation.table}"`
      );
    }
  }
  const collationProblems = filter.collationProblems(relation);
  if (collationProblems.length > 0) {
    throw new ShapeValidationError("where", collationProblems);
  }
  const typeProblems = filter.typeProblems(relation);
  if (typeProblems.length > 0) {
    throw new ShapeValidationError("where", typeProblems);
  }
  try {
    const resolved = await resolveWhereConstants(
      filter,
      relation,
      snapshotProvider.canonicalizeValues
        ? (reqs) => snapshotProvider.canonicalizeValues!(reqs)
        : undefined
    );
    if (resolved.unresolved > 0) {
      throw new ShapeValidationError(
        "where",
        "The where clause compares a date/time, interval, uuid, enum, bytea or jsonb value with a constant that Postgres has to convert, and this server's snapshot provider can't ask it to (it has no canonicalizeValues)."
      );
    }
    return resolved;
  } catch (err) {
    if (err instanceof WhereConstantError) {
      throw new ShapeValidationError("where", err.reasons);
    }
    throw err;
  }
}

/**
 * Translates an Electric `ShapeDefinition` (`schema`, `table`, `columns`, `where`, `params`)
 * into a canonical PostgreSQL `SELECT` statement + ordered `$1..$N` parameter array
 * for `LiveQueryManager`.
 */
export function compileShapeDefinitionToSql(def: ShapeDefinition): {
  sql: string;
  params: unknown[];
} {
  const fromTarget = `${quotePgIdent(def.schema)}.${quotePgIdent(def.table)}`;
  let sql = `SELECT * FROM ${fromTarget}`;
  let params: unknown[] = [];
  if (def.where) {
    sql += ` WHERE ${def.where}`;
    params = buildOrderedParamList(def.params, def.where);
  }
  return { sql, params };
}

interface CachedRelationWireMeta {
  colByName: Map<string, RelationColumn>;
  keyColNames: readonly string[];
  projectedCache: WeakMap<readonly string[], readonly string[] | null>;
}

const relationWireMetaCache = new WeakMap<RelationInfo, CachedRelationWireMeta>();

function getRelationWireMeta(relation: RelationInfo): CachedRelationWireMeta {
  let meta = relationWireMetaCache.get(relation);
  if (!meta) {
    const colByName = new Map<string, RelationColumn>();
    for (const c of relation.columns) {
      colByName.set(c.name, c);
    }
    meta = {
      colByName,
      keyColNames: getEffectiveKeyColumns(relation).map((c) => c.name),
      projectedCache: new WeakMap(),
    };
    relationWireMetaCache.set(relation, meta);
  }
  return meta;
}

function getCachedProjectedColumns(
  relation: RelationInfo,
  projectedColumns: readonly string[]
): readonly string[] | null {
  const cache = getRelationWireMeta(relation).projectedCache;
  let resolved = cache.get(projectedColumns);
  if (resolved === undefined) {
    const set = resolveProjectedColumns(relation, [...projectedColumns]);
    resolved = set ? Array.from(set) : null;
    cache.set(projectedColumns, resolved);
  }
  return resolved;
}

/**
 * Projects a raw wire `RowData` to `projectedColumns` (or shallow-clones all columns if omitted).
 */
export function projectWireRow(
  rawRow: RowData,
  relation: RelationInfo,
  projectedColumns?: readonly string[]
): RowData {
  if (!projectedColumns) {
    return { ...rawRow };
  }
  const resolved = getCachedProjectedColumns(relation, projectedColumns);
  if (!resolved) {
    return { ...rawRow };
  }
  const out: RowData = {};
  for (let i = 0; i < resolved.length; i++) {
    const col = resolved[i]!;
    setOwn(out, col, getOwn(rawRow, col) ?? null);
  }
  return out;
}

/**
 * Formats a JS-coerced DBSP output value back to ElectricSQL's string-based wire format,
 * using `col` metadata to distinguish scalar `json`/`jsonb` arrays from PostgreSQL array columns.
 */
export function formatElectricWireValue(
  val: unknown,
  col?: RelationColumn,
  normalizedJsonStrings = false
): string | null {
  if (val === null || val === undefined) return null;
  if (val === JSON_NULL) return "null";

  const isScalarJson =
    col !== undefined &&
    (col.typeName === "json" || col.typeName === "jsonb") &&
    (col.dimensions ?? 0) === 0;
  if (isScalarJson) {
    return normalizedJsonStrings && typeof val === "string"
      ? val
      : JSON.stringify(val);
  }

  if (typeof val === "string") return val;
  if (typeof val === "boolean") return val ? "true" : "false";
  if (typeof val === "number" || typeof val === "bigint") return String(val);
  if (val instanceof Date) return val.toISOString();
  if (Array.isArray(val)) {
    const elemCol: RelationColumn | undefined =
      col && (col.dimensions ?? 0) > 0
        ? { ...col, dimensions: (col.dimensions ?? 1) - 1 }
        : undefined;
    const items = val.map((el) => {
      if (el === null || el === undefined) return "NULL";
      const s = formatElectricWireValue(el, elemCol, false) ?? "";
      if (s.length === 0 || s.toUpperCase() === "NULL" || /[{},"\\\s]/.test(s)) {
        return `"${s.replace(/\\/g, "\\\\").replace(/"/g, '\\"')}"`;
      }
      return s;
    });
    return `{${items.join(",")}}`;
  }
  if (typeof val === "object") {
    return JSON.stringify(val);
  }
  return String(val);
}

export function formatRowForElectricWire(
  row: RowData,
  relation: RelationInfo,
  projectedColumns?: readonly string[],
  rawWireOverride?: RowData | null,
  normalizedJsonStrings = false
): RowData {
  const cols =
    (projectedColumns
      ? getCachedProjectedColumns(relation, projectedColumns)
      : null) ?? Object.keys(row);
  const { colByName } = getRelationWireMeta(relation);
  const out: RowData = {};
  for (let i = 0; i < cols.length; i++) {
    const col = cols[i]!;
    if (
      rawWireOverride &&
      hasOwn(rawWireOverride, col) &&
      rawWireOverride[col] !== undefined
    ) {
      const rawVal = rawWireOverride[col];
      setOwn(out, col, rawVal === null ? null : String(rawVal));
      continue;
    }
    const colMeta = colByName.get(col);
    setOwn(
      out,
      col,
      formatElectricWireValue(getOwn(row, col), colMeta, normalizedJsonStrings)
    );
  }
  return out;
}

/**
 * Computes the canonical Electric row key `"schema"."table"/"pk1"/"pk2"` for a row.
 */
export function computeElectricShapeRowKey(
  relation: RelationInfo,
  wireRow: RowData
): string {
  return buildRowKey(relation, wireRow);
}

/** A table without a primary key: a shape row is identified by all of its column values. */
export function isKeylessRelation(relation: RelationInfo): boolean {
  return !relation.columns.some((c) => c.isKey);
}

function sortedJsonMembersDeep(val: unknown): unknown {
  if (Array.isArray(val)) return val.map(sortedJsonMembersDeep);
  if (
    val === null ||
    typeof val !== "object" ||
    Object.getPrototypeOf(val) !== Object.prototype
  ) {
    return val;
  }
  const rec = val as Record<string, unknown>;
  const out: Record<string, unknown> = {};
  for (const k of Object.keys(rec).sort()) {
    // An own `__proto__` member is data: define it, never assign it.
    Object.defineProperty(out, k, {
      value: sortedJsonMembersDeep(rec[k]),
      enumerable: true,
      writable: true,
      configurable: true,
    });
  }
  return out;
}

const isScalarJsonColumn = (col: RelationColumn): boolean =>
  (col.typeName === "json" || col.typeName === "jsonb") &&
  (col.dimensions ?? 0) === 0;

/**
 * A row of engine values (`coerceBaseRow`) in the form the circuit outputs its rows
 * (`normalizeOutputValue(..., forWire)`): json scalars as JSON text, int8 as a number or
 * text, JSON null as `"null"`. Keys of keyless rows are printed from this form.
 */
export function circuitOutputFormOfRow(
  relation: RelationInfo,
  engineRow: RowData
): RowData {
  const out: RowData = {};
  for (const col of relation.columns) {
    const v = getOwn(engineRow, col.name);
    setOwn(
      out,
      col.name,
      v === undefined ? null : normalizeOutputValue(v, isScalarJsonColumn(col), true)
    );
  }
  return out;
}

/**
 * Row key of a row of a table without a primary key, from a row in the form the circuit
 * outputs (`circuitOutputFormOfRow` for engine values from `coerceBaseRow`).
 *
 * The key must be the same for the insert of a row and for its delete, but Postgres's text
 * is not available on every path (a delete coming out of the circuit, a move-out) and the
 * engine's own printing differed between paths (`19.90` vs `19.9`, json members in written
 * vs stored order). So the key is printed from the circuit's value on every path, with json
 * members sorted, and the values sent stay Postgres's text (issue 318). Two rows the engine
 * holds as equal (numeric `1.5` and `1.50`) are copies of one row and share a key.
 */
export function keylessShapeRowKey(
  relation: RelationInfo,
  circuitRow: RowData
): string {
  const canon: RowData = {};
  for (const col of relation.columns) {
    const v = getOwn(circuitRow, col.name);
    setOwn(
      canon,
      col.name,
      formatElectricWireValue(
        col.typeName === "json" || col.typeName === "jsonb"
          ? sortedJsonMembersDeep(v)
          : v,
        col,
        true
      )
    );
  }
  return buildRowKey(relation, canon);
}

/**
 * Computes the wire `value` and optional `old_value` for an `update` ChangeMessage
 * according to `replica` mode (`"default"` vs `"full"`).
 */
export function computeReplicaUpdatePayload(
  prevRow: RowData,
  nextRow: RowData,
  relation: RelationInfo,
  replica: ReplicaMode
): { value: RowData; oldValue?: RowData } | null {
  const changedOld: RowData = {};
  const changedNew: RowData = {};
  let hasDiff = false;

  for (const k of Object.keys(nextRow)) {
    const oldV = getOwn(prevRow, k) ?? null;
    const newV = nextRow[k] ?? null;
    if (oldV !== newV) {
      hasDiff = true;
      setOwn(changedOld, k, oldV);
      setOwn(changedNew, k, newV);
    }
  }
  for (const k of Object.keys(prevRow)) {
    if (hasOwn(nextRow, k)) continue;
    const oldV = prevRow[k] ?? null;
    if (oldV !== null) {
      hasDiff = true;
      setOwn(changedOld, k, oldV);
      setOwn(changedNew, k, null);
    }
  }

  if (!hasDiff) return null;

  if (replica === "full") {
    return {
      value: { ...nextRow },
      oldValue: changedOld,
    };
  }

  // `replica=default`: emit only PK columns + changed columns, no `old_value`
  const keyCols = getRelationWireMeta(relation).keyColNames;
  const minimalValue: RowData = {};
  for (let i = 0; i < keyCols.length; i++) {
    const k = keyCols[i]!;
    if (hasOwn(nextRow, k)) setOwn(minimalValue, k, nextRow[k]!);
  }
  for (const k of Object.keys(changedNew)) {
    setOwn(minimalValue, k, changedNew[k]!);
  }
  return { value: minimalValue };
}

/**
 * Minimal handle view required by `src/http/handler.ts` so `/v1/shape` can run
 * transparently on either `LiveQueryManager` (single-engine mode) or legacy `ShapeManager`.
 */
export interface ShapeHandleView {
  readonly handle: string;
  readonly shapeKey: string;
  readonly definition: ShapeDefinition;
  readonly isInvalidated: boolean;
  readonly isHibernated?: boolean;
  readonly nextHandleAfterInvalidation: string | null;
  readonly currentOffset: ShapeLogOffset;
  readonly currentSchemaJson: string;
  readonly currentRelation: RelationInfo;
  readonly currentPgSnapshot: PgSnapshot | undefined;
  readonly initialSnapshotEndOffset: ShapeLogOffset;
  readonly lastSeenLsn: bigint;
  readChunkRaw(afterOffset: string, limit: number): ReadRawChunkResult | null;
  readChunk(afterOffset: string, limit: number): ReadLogResult<import("../types.ts").ShapeLogMessage> | null;
  readAfter(
    afterOffset: string,
    limit: number
  ): ReadLogResult<import("../types.ts").ChangeMessage> | null;
  waitForChanges(
    afterOffset: string,
    timeoutMs: number,
    signal?: AbortSignal
  ): Promise<WaitResult>;
  compact(options?: CompactionOptions): import("../storage/interface.ts").CompactionStats;
  projectExternalRow(row: RowData): RowData;
}

export interface ShapeBackend {
  readonly isDraining: boolean;
  getShapeByHandle(handle: string): ShapeHandleView | undefined;
  getActiveShapeByDefinition(def: ShapeDefinition): ShapeHandleView | undefined;
  getOrCreateShape(def: ShapeDefinition): Promise<ShapeHandleView>;
  ensureShapeAwake?(shape: ShapeHandleView): Promise<void>;
  holdForBacklog?(): Promise<void> | null;
  querySubsetSnapshot(
    shape: ShapeHandleView,
    rawSubset: SubsetParams
  ): Promise<{ result: SubsetSnapshotResult; subset: SubsetParams }>;
  deleteShape(opts: { handle?: string; definition?: ShapeDefinition }): boolean;
  getGlobalLastSeenLsnString(minLsn?: bigint): string;
}

/**
 * Compatibility facade over a single `LiveQueryManager` exposing the `/v1/shape`
 * control methods used by `RunningElectricServer.shapeManager` and callers.
 */
export interface LiveQueryShapeFacade extends ShapeBackend {
  applyTransaction(tx: CommittedTransaction): void;
  drainLiveRequests(): void;
  resetAllShapes(newBaselineLsn?: bigint): number;
  compactAll(options?: CompactionOptions): number;
  handleSchemaChange(evt: SchemaChangeEvent): void;
  handleObservedRelation(rel: RelationInfo): Promise<void>;
  invalidateShapesForRelations(
    relations: ReadonlyArray<{ oid?: number; schema: string; table: string }>
  ): void;
  close(): void;
}

/**
 * Adapts a `LiveQueryManager` directly as a `LiveQueryShapeFacade` (`ShapeBackend`) so
 * `/v1/shape` and `/v1/query` run on ONE underlying sync engine (`LiveQueryManager` + `LiveQueryInstance`).
 */
export function createLiveQueryShapeBackend(
  liveQueryManager: LiveQueryManager
): LiveQueryShapeFacade {
  // Subscribers to one instance can share its live getters and methods.
  // Weak keys let the view disappear with the instance on eviction.
  const views = new WeakMap<LiveQueryInstance, ShapeHandleView>();
  const wrap = (
    inst: LiveQueryInstance,
    def: ShapeDefinition
  ): ShapeHandleView => {
    const cached = views.get(inst);
    if (cached?.definition === def) return cached;
    const view: ShapeHandleView = {
      handle: inst.handle,
      shapeKey: inst.queryKey,
      definition: def,
      get isInvalidated() {
        return inst.isInvalidated();
      },
      get isHibernated() {
        return inst.isHibernated();
      },
      get nextHandleAfterInvalidation() {
        return null;
      },
      get currentOffset() {
        return inst.getLatestOffset();
      },
      get currentSchemaJson() {
        return inst.getSchemaJson();
      },
      get currentRelation() {
        return (
          inst.getPrimaryRelation() ?? {
            oid: 0,
            schema: def.schema,
            table: def.table,
            replicaIdentity: "d",
            columns: [],
          }
        );
      },
      get currentPgSnapshot() {
        return inst.getCurrentPgSnapshot();
      },
      get initialSnapshotEndOffset() {
        return inst.getInitialSnapshotEndOffset();
      },
      get lastSeenLsn() {
        return inst.getGlobalLastSeenLsn();
      },
      readChunkRaw: (afterOffset, limit) => {
        if (inst.isOffsetBelowPurgedWatermark(afterOffset)) return null;
        return inst.readChunkRaw(afterOffset, limit);
      },
      readChunk: (afterOffset, limit) => {
        if (inst.isOffsetBelowPurgedWatermark(afterOffset)) return null;
        const raw = inst.readChunkRaw(afterOffset, limit);
        if (!raw) return null;
        return {
          entries: raw.rawJsonItems.map((s) => JSON.parse(s)),
          hasMore: raw.hasMore,
          nextOffset: raw.nextOffset,
          hitChunkBoundary: raw.hitChunkBoundary,
        };
      },
      readAfter: (afterOffset, limit) => inst.readAfter(afterOffset, limit),
      waitForChanges: (afterOffset, timeoutMs, signal) =>
        inst.waitForChanges(afterOffset, timeoutMs, signal),
      compact: (options) => inst.compact(options),
      projectExternalRow: (row) =>
        projectWireRow(
          row,
          inst.getPrimaryRelation() ?? {
            oid: 0,
            schema: def.schema,
            table: def.table,
            replicaIdentity: "d",
            columns: [],
          },
          def.columns
        ),
    };
    Object.freeze(view);
    views.set(inst, view);
    return view;
  };

  return {
    get isDraining() {
      return liveQueryManager.isDraining;
    },
    getShapeByHandle(handle: string) {
      const inst = liveQueryManager.getByHandle(handle);
      if (!inst) return undefined;
      const def = inst.getShapeDefinition();
      if (!def) return undefined;
      return wrap(inst, def);
    },
    getActiveShapeByDefinition(def: ShapeDefinition) {
      const inst = liveQueryManager.getByQueryKey(computeShapeKey(def));
      if (!inst || inst.isInvalidated()) return undefined;
      return wrap(inst, inst.getShapeDefinition() ?? def);
    },
    async getOrCreateShape(def: ShapeDefinition) {
      const { instance } = await liveQueryManager.getOrCreateShape(def);
      return wrap(instance, instance.getShapeDefinition() ?? def);
    },
    async ensureShapeAwake(shape: ShapeHandleView) {
      const inst = liveQueryManager.getByHandle(shape.handle);
      if (inst && !inst.isInvalidated()) {
        await liveQueryManager.wakeIfHibernated(inst);
      }
    },
    holdForBacklog() {
      return liveQueryManager.holdForBacklog();
    },
    async querySubsetSnapshot(shape, rawSubset) {
      const inst = liveQueryManager.getByHandle(shape.handle);
      if (!inst) {
        throw new Error(`Shape handle "${shape.handle}" not found`);
      }
      return liveQueryManager.querySubsetSnapshot(inst, shape.definition, rawSubset);
    },
    deleteShape(opts) {
      return liveQueryManager.deleteShape(opts);
    },
    getGlobalLastSeenLsnString(minLsn?: bigint) {
      const g = liveQueryManager.getGlobalLastSeenLsn();
      const eff = minLsn && minLsn > g ? minLsn : g;
      return String(eff);
    },
    applyTransaction: (tx) => liveQueryManager.applyTransaction(tx),
    drainLiveRequests: () => liveQueryManager.drainLiveRequests(),
    resetAllShapes: (newBaselineLsn) =>
      liveQueryManager.resetAllShapes(newBaselineLsn),
    compactAll: (options) => liveQueryManager.compactAll(options),
    handleSchemaChange: (evt) => liveQueryManager.handleSchemaChange(evt),
    handleObservedRelation: (rel) =>
      liveQueryManager.handleObservedRelation(rel),
    invalidateShapesForRelations: (relations) =>
      liveQueryManager.invalidateQueriesForRelations(relations),
    close: () => liveQueryManager.close(),
  };
}
