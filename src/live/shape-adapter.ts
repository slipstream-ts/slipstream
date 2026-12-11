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
import { buildOrderedParamList } from "../pg/wire.ts";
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
  const selectList =
    def.columns && def.columns.length > 0
      ? def.columns.map(quotePgIdent).join(", ")
      : "*";
  const fromTarget = `${quotePgIdent(def.schema)}.${quotePgIdent(def.table)}`;
  let sql = `SELECT ${selectList} FROM ${fromTarget}`;
  let params: unknown[] = [];
  if (def.where) {
    sql += ` WHERE ${def.where}`;
    params = buildOrderedParamList(def.params, def.where);
  }
  return { sql, params };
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
  const resolved = resolveProjectedColumns(relation, [...projectedColumns]);
  if (!resolved) {
    return { ...rawRow };
  }
  const out: RowData = {};
  for (const col of resolved) {
    out[col] = rawRow[col] ?? null;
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
      ? resolveProjectedColumns(relation, [...projectedColumns])
      : null) ?? Object.keys(row);
  const colByName = new Map<string, RelationColumn>();
  for (const c of relation.columns) {
    colByName.set(c.name, c);
  }
  const out: RowData = {};
  for (const col of cols) {
    if (
      rawWireOverride &&
      Object.prototype.hasOwnProperty.call(rawWireOverride, col) &&
      rawWireOverride[col] !== undefined
    ) {
      const rawVal = rawWireOverride[col];
      out[col] = rawVal === null ? null : String(rawVal);
      continue;
    }
    const colMeta = colByName.get(col);
    out[col] = formatElectricWireValue(row[col], colMeta, normalizedJsonStrings);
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
  const keyCols = new Set(getEffectiveKeyColumns(relation).map((c) => c.name));
  const changedOld: RowData = {};
  const changedNew: RowData = {};
  let hasDiff = false;

  const allKeys = new Set([...Object.keys(prevRow), ...Object.keys(nextRow)]);
  for (const k of allKeys) {
    const oldV = prevRow[k] ?? null;
    const newV = nextRow[k] ?? null;
    if (oldV !== newV) {
      hasDiff = true;
      changedOld[k] = oldV;
      changedNew[k] = newV;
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
  const minimalValue: RowData = {};
  for (const k of keyCols) {
    if (k in nextRow) minimalValue[k] = nextRow[k]!;
  }
  for (const [k, v] of Object.entries(changedNew)) {
    minimalValue[k] = v;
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
  const defByHandle = new Map<string, ShapeDefinition>();
  const instByHandle = new Map<string, LiveQueryInstance>();

  const wrap = (
    inst: LiveQueryInstance,
    def: ShapeDefinition
  ): ShapeHandleView => {
    defByHandle.set(inst.handle, def);
    instByHandle.set(inst.handle, inst);
    return {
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
  };

  return {
    get isDraining() {
      return liveQueryManager.isDraining;
    },
    getShapeByHandle(handle: string) {
      const inst = liveQueryManager.getByHandle(handle);
      if (!inst) return undefined;
      const def = defByHandle.get(handle) ?? inst.getShapeDefinition();
      if (!def) return undefined;
      return wrap(inst, def);
    },
    getActiveShapeByDefinition(def: ShapeDefinition) {
      const key = computeShapeKey(def);
      for (const h of liveQueryManager.listAllHandles()) {
        const inst = liveQueryManager.getByHandle(h);
        if (inst && !inst.isInvalidated() && inst.queryKey === key) {
          return wrap(inst, defByHandle.get(h) ?? def);
        }
      }
      return undefined;
    },
    async getOrCreateShape(def: ShapeDefinition) {
      const { instance } = await liveQueryManager.getOrCreateShape(def);
      return wrap(instance, def);
    },
    async ensureShapeAwake(shape: ShapeHandleView) {
      const inst =
        instByHandle.get(shape.handle) ??
        liveQueryManager.getByHandle(shape.handle);
      if (inst && !inst.isInvalidated()) {
        await liveQueryManager.wakeIfHibernated(inst);
      }
    },
    async querySubsetSnapshot(shape, rawSubset) {
      const inst =
        instByHandle.get(shape.handle) ??
        liveQueryManager.getByHandle(shape.handle);
      if (!inst) {
        throw new Error(`Shape handle "${shape.handle}" not found`);
      }
      return liveQueryManager.querySubsetSnapshot(inst, shape.definition, rawSubset);
    },
    deleteShape(opts) {
      const deleted = liveQueryManager.deleteShape(opts);
      if (opts.handle) {
        defByHandle.delete(opts.handle);
        instByHandle.delete(opts.handle);
      }
      return deleted;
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
