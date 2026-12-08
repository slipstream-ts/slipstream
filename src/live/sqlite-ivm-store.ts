/**
 * `SqliteIvmStateStore` & SQLite-Backed DBSP Operators (`node:sqlite` `DatabaseSync`).
 *
 * Moves stateful Incremental View Maintenance (IVM) operator indexes out of V8 JS `Map`s
 * into native C++ SQLite `WITHOUT ROWID` B-trees (paged to disk or off-heap `:memory:`):
 * - `sqliteJoin` (`inner` | `left` | `right` | `full` | `anti`) — `O(|Δ| log N)` B-tree point seeks
 * - `sqliteReduce` (`GROUP BY`, window partitions, `DISTINCT ON`, fixed-point recursive CTEs)
 * - `sqliteDistinct` (`SELECT DISTINCT`, Neumann-Kemper correlation domains)
 * - `sqliteTopK` (`ORDER BY ... LIMIT ... OFFSET` via prefix-free order-preserving sort keys)
 * - `ivm_output_entries` (consolidated output Z-set multiset)
 * - `ivm_base_rows` (base-table identity store for TOAST column completion & `TRUNCATE` retraction)
 * - `ivm_query_state` (persisted table fences & LSN enabling **zero-resnapshot instant restarts**)
 */

import { createHash } from "node:crypto";
// @ts-ignore - `node:sqlite` is built into Node.js 24+ and Bun 1.4+
import { DatabaseSync, type StatementSync } from "node:sqlite";
import {
  MultiSet,
  type IStreamBuilder,
  type KeyValue,
  type PipedOperator,
} from "@tanstack/db-ivm";
import type { Node, SortBy } from "libpg-query";
import { formatPgSnapshotWire } from "../pg/xid.ts";
import type {
  PgSnapshot,
  PostgresSnapshotWire,
  RelationInfo,
  RowData,
} from "../types.ts";
import {
  canonicalValueKey,
  evalSqlExpr,
  looksLikeTimestamp,
  normalizePgTimestamp,
  SqlRowTuple,
  type EvalContext,
  type TupleValues,
} from "./sql-evaluator.ts";

// ============================================================================
// 1. Lossless Deterministic IVM Value Codec & Compact Key Hashing
// ============================================================================

function toTaggedJsonValue(val: unknown): unknown {
  if (val === null) return null;
  if (val === undefined) return { $ivm: "u" };
  if (typeof val === "boolean" || typeof val === "string") return val;
  if (typeof val === "number") {
    if (Number.isNaN(val)) return { $ivm: "num", v: "NaN" };
    if (val === Number.POSITIVE_INFINITY) return { $ivm: "num", v: "Inf" };
    if (val === Number.NEGATIVE_INFINITY) return { $ivm: "num", v: "-Inf" };
    return Object.is(val, -0) ? 0 : val;
  }
  if (typeof val === "bigint") {
    return { $ivm: "bi", v: val.toString(10) };
  }
  if (val instanceof Date) {
    const t = val.getTime();
    return { $ivm: "dt", v: Number.isNaN(t) ? "NaN" : t };
  }
  if (val instanceof SqlRowTuple) {
    return { $ivm: "rt", e: val.elements.map(toTaggedJsonValue) };
  }
  if (val instanceof Set) {
    const encodedElems = [...val].map((item) => ({
      raw: toTaggedJsonValue(item),
      sort: canonicalValueKey(item),
    }));
    encodedElems.sort((a, b) =>
      a.sort < b.sort ? -1 : a.sort > b.sort ? 1 : 0
    );
    return { $ivm: "set", e: encodedElems.map((x) => x.raw) };
  }
  if (Array.isArray(val)) {
    return val.map(toTaggedJsonValue);
  }
  if (typeof val === "object") {
    const rec = val as Record<string, unknown>;
    const sortedKeys = Object.keys(rec).sort();
    const out: Record<string, unknown> = {};
    for (const k of sortedKeys) {
      out[k] = toTaggedJsonValue(rec[k]);
    }
    if ("$ivm" in rec) {
      return { $ivm: "esc", o: out };
    }
    return out;
  }
  return String(val);
}

function fromTaggedJsonValue(raw: unknown): unknown {
  if (raw === null || typeof raw !== "object") return raw;
  if (Array.isArray(raw)) {
    return raw.map(fromTaggedJsonValue);
  }
  const rec = raw as Record<string, unknown>;
  if (typeof rec.$ivm === "string") {
    switch (rec.$ivm) {
      case "u":
        return undefined;
      case "bi":
        return BigInt(rec.v as string);
      case "num":
        if (rec.v === "NaN") return Number.NaN;
        if (rec.v === "Inf") return Number.POSITIVE_INFINITY;
        return Number.NEGATIVE_INFINITY;
      case "dt":
        return new Date(rec.v === "NaN" ? Number.NaN : (rec.v as number));
      case "rt":
        return new SqlRowTuple(
          Array.isArray(rec.e) ? rec.e.map(fromTaggedJsonValue) : []
        );
      case "set":
        return new Set(
          Array.isArray(rec.e) ? rec.e.map(fromTaggedJsonValue) : []
        );
      case "esc": {
        const inner = (rec.o ?? {}) as Record<string, unknown>;
        const out: Record<string, unknown> = {};
        for (const [k, v] of Object.entries(inner)) {
          out[k] = fromTaggedJsonValue(v);
        }
        return out;
      }
    }
  }
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(rec)) {
    out[k] = fromTaggedJsonValue(v);
  }
  return out;
}

export function encodeIvmValue(val: unknown): string {
  return JSON.stringify(toTaggedJsonValue(val));
}

export function decodeIvmValue<T = unknown>(json: string): T {
  return fromTaggedJsonValue(JSON.parse(json)) as T;
}

export function computeCompactValHash(encodedJson: string): string {
  if (encodedJson.length <= 96) {
    return encodedJson;
  }
  return (
    "H:" +
    createHash("sha256").update(encodedJson).digest("base64url").slice(0, 24)
  );
}

function encodeIndexKey(key: unknown): string {
  if (typeof key === "string") return `s:${key}`;
  if (typeof key === "number") {
    return `n:${Object.is(key, -0) ? 0 : key}`;
  }
  return `k:${encodeIvmValue(key)}`;
}

// ============================================================================
// 2. Prefix-Free Order-Preserving Sort Key Encoder (Hex String for SQLite B-Tree)
// ============================================================================

const FLOAT_BUF = new ArrayBuffer(8);
const FLOAT_VIEW = new DataView(FLOAT_BUF);
const FLOAT_BYTES = new Uint8Array(FLOAT_BUF);

function pushOrderPreservingFloat64(out: number[], num: number): void {
  const normalized = Number.isNaN(num) ? Number.POSITIVE_INFINITY : num === 0 ? 0 : num;
  FLOAT_VIEW.setFloat64(0, normalized, false); // big-endian
  if ((FLOAT_BYTES[0]! & 0x80) !== 0) {
    // Negative float: invert all 64 bits
    for (let i = 0; i < 8; i++) out.push(FLOAT_BYTES[i]! ^ 0xff);
  } else {
    // Non-negative float: flip sign bit
    out.push(FLOAT_BYTES[0]! ^ 0x80);
    for (let i = 1; i < 8; i++) out.push(FLOAT_BYTES[i]!);
  }
}

function pushOrderPreservingInt64TieBreak(
  out: number[],
  val: number | bigint
): void {
  let bi: bigint | null = null;
  if (typeof val === "bigint") {
    bi = val;
  } else if (Number.isSafeInteger(val)) {
    bi = BigInt(val);
  }
  if (bi === null) {
    out.push(0x00, 0, 0, 0, 0, 0, 0, 0, 0);
    return;
  }
  const min64 = -(1n << 63n);
  const max64 = (1n << 63n) - 1n;
  const clamped = bi < min64 ? min64 : bi > max64 ? max64 : bi;
  const biased = clamped + (1n << 63n); // unsigned 0 .. 2^64-1
  out.push(0x01);
  for (let shift = 56n; shift >= 0n; shift -= 8n) {
    out.push(Number((biased >> shift) & 0xffn));
  }
}

/**
 * Encodes a JS UTF-16 string in prefix-free UTF-16BE order:
 * - Code unit `0x0000` -> `0x00, 0x00, 0x01`
 * - Code unit `u > 0`  -> `(u >> 8) & 0xff, u & 0xff`
 * - End of string      -> `0x00, 0x00, 0x00`
 */
function pushOrderPreservingUtf16(out: number[], str: string): void {
  for (let i = 0; i < str.length; i++) {
    const u = str.charCodeAt(i);
    if (u === 0) {
      out.push(0x00, 0x00, 0x01);
    } else {
      out.push((u >> 8) & 0xff, u & 0xff);
    }
  }
  out.push(0x00, 0x00, 0x00);
}

function encodeNonNullValuePrefixFree(out: number[], val: unknown): void {
  if (typeof val === "boolean") {
    out.push(0x10, val ? 0x01 : 0x00);
    return;
  }
  if (typeof val === "number" || typeof val === "bigint") {
    out.push(0x20);
    pushOrderPreservingFloat64(out, Number(val));
    pushOrderPreservingInt64TieBreak(out, val);
    return;
  }
  if (val instanceof Date) {
    out.push(0x28);
    pushOrderPreservingFloat64(out, val.getTime());
    pushOrderPreservingUtf16(out, "");
    return;
  }
  if (typeof val === "string") {
    if (looksLikeTimestamp(val)) {
      const ts = Date.parse(normalizePgTimestamp(val));
      if (!Number.isNaN(ts)) {
        out.push(0x28);
        pushOrderPreservingFloat64(out, ts);
        pushOrderPreservingUtf16(out, val);
        return;
      }
    }
    out.push(0x30);
    pushOrderPreservingUtf16(out, val);
    return;
  }
  if (val instanceof SqlRowTuple) {
    out.push(0x38);
    for (const el of val.elements) {
      out.push(0x01);
      if (el === null || el === undefined) {
        out.push(0x02); // ASC NULLS LAST inside composite tuples
      } else {
        out.push(0x01);
        encodeNonNullValuePrefixFree(out, el);
      }
    }
    out.push(0x00);
    return;
  }
  if (Array.isArray(val)) {
    out.push(0x40);
    for (const el of val) {
      out.push(0x01);
      if (el === null || el === undefined) {
        out.push(0x02);
      } else {
        out.push(0x01);
        encodeNonNullValuePrefixFree(out, el);
      }
    }
    out.push(0x00);
    return;
  }
  out.push(0x50);
  pushOrderPreservingUtf16(out, canonicalValueKey(val));
}

const HEX_TABLE: string[] = Array.from({ length: 256 }, (_, i) =>
  i.toString(16).padStart(2, "0")
);

function bytesToHex(bytes: readonly number[]): string {
  let s = "";
  for (let i = 0; i < bytes.length; i++) {
    s += HEX_TABLE[bytes[i]!]!;
  }
  return s;
}

/**
 * Encodes a multi-column SQL `ORDER BY` sort key + deterministic tuple tie-breaker
 * into a lowercase hexadecimal string whose SQLite `BINARY` `TEXT` order matches
 * `buildTupleSortComparator` + `canonicalTupleKey` 1:1.
 */
export function encodeSortKeyHex(
  sortSpecs: readonly SortBy[],
  tuple: TupleValues,
  ctx: EvalContext,
  canonicalTieBreakKey: string
): string {
  const out: number[] = [];

  for (const s of sortSpecs) {
    const dir: "asc" | "desc" =
      s.sortby_dir === "SORTBY_DESC" ? "desc" : "asc";
    const effectiveNulls: "first" | "last" =
      s.sortby_nulls === "SORTBY_NULLS_FIRST"
        ? "first"
        : s.sortby_nulls === "SORTBY_NULLS_LAST"
          ? "last"
          : dir === "asc"
            ? "last"
            : "first";

    const v = evalSqlExpr(s.node, tuple, ctx);
    if (v === null || v === undefined) {
      out.push(effectiveNulls === "first" ? 0x00 : 0x02);
      continue;
    }

    out.push(0x01);
    const compBytes: number[] = [];
    encodeNonNullValuePrefixFree(compBytes, v);
    if (dir === "desc") {
      for (let i = 0; i < compBytes.length; i++) {
        out.push(compBytes[i]! ^ 0xff);
      }
    } else {
      for (let i = 0; i < compBytes.length; i++) {
        out.push(compBytes[i]!);
      }
    }
  }

  // Deterministic tie-breaker matching `ka < kb ? -1 : ka > kb ? 1 : 0`
  pushOrderPreservingUtf16(out, canonicalTieBreakKey);
  return bytesToHex(out);
}

// ============================================================================
// 3. `SqliteIvmStateStore` — Persisted & Off-Heap SQLite B-Tree Backing Store
// ============================================================================

export interface PersistedTableFenceMeta {
  readonly tableKey: string;
  readonly relation: RelationInfo;
  readonly snapshotLsn: bigint;
  readonly pgSnapshot?: PgSnapshot;
}

export interface PersistedLiveQueryIvmMeta {
  readonly handle: string;
  readonly queryKey: string;
  readonly executionMode: "stateless" | "dbsp";
  readonly lastAppliedLsn: bigint;
  readonly fences: readonly PersistedTableFenceMeta[];
}

interface IvmPreparedStmts {
  beginImmediate: StatementSync;
  commit: StatementSync;
  rollback: StatementSync;

  upsertQueryState: StatementSync;
  updateQueryLsn: StatementSync;
  getQueryState: StatementSync;
  deleteQueryState: StatementSync;

  getBaseRow: StatementSync;
  upsertBaseRow: StatementSync;
  deleteBaseRow: StatementSync;
  scanBaseRowsForTable: StatementSync;
  clearBaseRowsForTable: StatementSync;
  deleteBaseRowsByHandle: StatementSync;

  getIndexEntry: StatementSync;
  upsertIndexEntry: StatementSync;
  deleteIndexEntry: StatementSync;
  scanIndexEntriesByKey: StatementSync;
  deleteIndexEntriesByHandle: StatementSync;

  getIndexPresence: StatementSync;
  upsertIndexPresence: StatementSync;
  deleteIndexPresence: StatementSync;
  deleteIndexPresenceByHandle: StatementSync;

  getDistinctEntry: StatementSync;
  upsertDistinctEntry: StatementSync;
  deleteDistinctEntry: StatementSync;
  deleteDistinctByHandle: StatementSync;

  getTopKEntry: StatementSync;
  upsertTopKEntry: StatementSync;
  deleteTopKEntry: StatementSync;
  scanTopKByCorr: StatementSync;
  getFirstTopKSample: StatementSync;
  deleteTopKByHandle: StatementSync;

  getOutputEntry: StatementSync;
  upsertOutputEntry: StatementSync;
  deleteOutputEntry: StatementSync;
  scanPositiveOutputs: StatementSync;
  deleteOutputsByHandle: StatementSync;
}

export class SqliteIvmStateStore {
  public readonly filename: string;
  private readonly db: DatabaseSync;
  private readonly stmts: IvmPreparedStmts;
  private txDepth = 0;
  private lazyBatchDepth = 0;
  private lazyBatchBegun = false;
  private closed = false;

  constructor(filename = ":memory:") {
    this.filename = filename;
    this.db = new DatabaseSync(filename);
    this.db.exec(`
      PRAGMA journal_mode = WAL;
      PRAGMA synchronous = NORMAL;
      PRAGMA busy_timeout = 5000;
      PRAGMA temp_store = MEMORY;
      PRAGMA cache_size = -32768;

      CREATE TABLE IF NOT EXISTS ivm_query_state (
        handle TEXT PRIMARY KEY,
        query_key TEXT NOT NULL,
        execution_mode TEXT NOT NULL,
        last_applied_lsn TEXT NOT NULL,
        fences_json TEXT NOT NULL
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_base_rows (
        handle TEXT NOT NULL,
        table_key TEXT NOT NULL,
        row_id TEXT NOT NULL,
        row_json TEXT NOT NULL,
        mult INTEGER NOT NULL,
        PRIMARY KEY (handle, table_key, row_id)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_index_entries (
        handle TEXT NOT NULL,
        index_id INTEGER NOT NULL,
        idx_key TEXT NOT NULL,
        val_hash TEXT NOT NULL,
        val_json TEXT NOT NULL,
        mult INTEGER NOT NULL,
        PRIMARY KEY (handle, index_id, idx_key, val_hash)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_index_presence (
        handle TEXT NOT NULL,
        index_id INTEGER NOT NULL,
        idx_key TEXT NOT NULL,
        total_mult INTEGER NOT NULL,
        PRIMARY KEY (handle, index_id, idx_key)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_distinct_entries (
        handle TEXT NOT NULL,
        op_id INTEGER NOT NULL,
        id_key TEXT NOT NULL,
        val_json TEXT NOT NULL,
        mult INTEGER NOT NULL,
        PRIMARY KEY (handle, op_id, id_key)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_topk_entries (
        handle TEXT NOT NULL,
        op_id INTEGER NOT NULL,
        corr_key TEXT NOT NULL,
        sort_key TEXT NOT NULL,
        val_hash TEXT NOT NULL,
        val_json TEXT NOT NULL,
        mult INTEGER NOT NULL,
        PRIMARY KEY (handle, op_id, corr_key, sort_key, val_hash)
      ) WITHOUT ROWID;

      CREATE TABLE IF NOT EXISTS ivm_output_entries (
        handle TEXT NOT NULL,
        tuple_key TEXT NOT NULL,
        tuple_json TEXT NOT NULL,
        mult INTEGER NOT NULL,
        PRIMARY KEY (handle, tuple_key)
      ) WITHOUT ROWID;
    `);

    this.stmts = {
      beginImmediate: this.db.prepare(`BEGIN IMMEDIATE`),
      commit: this.db.prepare(`COMMIT`),
      rollback: this.db.prepare(`ROLLBACK`),

      upsertQueryState: this.db.prepare(`
        INSERT OR REPLACE INTO ivm_query_state (
          handle, query_key, execution_mode, last_applied_lsn, fences_json
        ) VALUES (?, ?, ?, ?, ?)
      `),
      updateQueryLsn: this.db.prepare(`
        UPDATE ivm_query_state SET last_applied_lsn = ? WHERE handle = ?
      `),
      getQueryState: this.db.prepare(`
        SELECT handle, query_key, execution_mode, last_applied_lsn, fences_json
        FROM ivm_query_state WHERE handle = ?
      `),
      deleteQueryState: this.db.prepare(`
        DELETE FROM ivm_query_state WHERE handle = ?
      `),

      getBaseRow: this.db.prepare(`
        SELECT row_json, mult FROM ivm_base_rows
        WHERE handle = ? AND table_key = ? AND row_id = ?
      `),
      upsertBaseRow: this.db.prepare(`
        INSERT OR REPLACE INTO ivm_base_rows (handle, table_key, row_id, row_json, mult)
        VALUES (?, ?, ?, ?, ?)
      `),
      deleteBaseRow: this.db.prepare(`
        DELETE FROM ivm_base_rows
        WHERE handle = ? AND table_key = ? AND row_id = ?
      `),
      scanBaseRowsForTable: this.db.prepare(`
        SELECT row_json, mult FROM ivm_base_rows
        WHERE handle = ? AND table_key = ?
      `),
      clearBaseRowsForTable: this.db.prepare(`
        DELETE FROM ivm_base_rows WHERE handle = ? AND table_key = ?
      `),
      deleteBaseRowsByHandle: this.db.prepare(`
        DELETE FROM ivm_base_rows WHERE handle = ?
      `),

      getIndexEntry: this.db.prepare(`
        SELECT mult FROM ivm_index_entries
        WHERE handle = ? AND index_id = ? AND idx_key = ? AND val_hash = ?
      `),
      upsertIndexEntry: this.db.prepare(`
        INSERT OR REPLACE INTO ivm_index_entries (handle, index_id, idx_key, val_hash, val_json, mult)
        VALUES (?, ?, ?, ?, ?, ?)
      `),
      deleteIndexEntry: this.db.prepare(`
        DELETE FROM ivm_index_entries
        WHERE handle = ? AND index_id = ? AND idx_key = ? AND val_hash = ?
      `),
      scanIndexEntriesByKey: this.db.prepare(`
        SELECT val_hash, val_json, mult FROM ivm_index_entries
        WHERE handle = ? AND index_id = ? AND idx_key = ?
      `),
      deleteIndexEntriesByHandle: this.db.prepare(`
        DELETE FROM ivm_index_entries WHERE handle = ?
      `),

      getIndexPresence: this.db.prepare(`
        SELECT total_mult FROM ivm_index_presence
        WHERE handle = ? AND index_id = ? AND idx_key = ?
      `),
      upsertIndexPresence: this.db.prepare(`
        INSERT OR REPLACE INTO ivm_index_presence (handle, index_id, idx_key, total_mult)
        VALUES (?, ?, ?, ?)
      `),
      deleteIndexPresence: this.db.prepare(`
        DELETE FROM ivm_index_presence
        WHERE handle = ? AND index_id = ? AND idx_key = ?
      `),
      deleteIndexPresenceByHandle: this.db.prepare(`
        DELETE FROM ivm_index_presence WHERE handle = ?
      `),

      getDistinctEntry: this.db.prepare(`
        SELECT val_json, mult FROM ivm_distinct_entries
        WHERE handle = ? AND op_id = ? AND id_key = ?
      `),
      upsertDistinctEntry: this.db.prepare(`
        INSERT OR REPLACE INTO ivm_distinct_entries (handle, op_id, id_key, val_json, mult)
        VALUES (?, ?, ?, ?, ?)
      `),
      deleteDistinctEntry: this.db.prepare(`
        DELETE FROM ivm_distinct_entries
        WHERE handle = ? AND op_id = ? AND id_key = ?
      `),
      deleteDistinctByHandle: this.db.prepare(`
        DELETE FROM ivm_distinct_entries WHERE handle = ?
      `),

      getTopKEntry: this.db.prepare(`
        SELECT mult FROM ivm_topk_entries
        WHERE handle = ? AND op_id = ? AND corr_key = ? AND sort_key = ? AND val_hash = ?
      `),
      upsertTopKEntry: this.db.prepare(`
        INSERT OR REPLACE INTO ivm_topk_entries (handle, op_id, corr_key, sort_key, val_hash, val_json, mult)
        VALUES (?, ?, ?, ?, ?, ?, ?)
      `),
      deleteTopKEntry: this.db.prepare(`
        DELETE FROM ivm_topk_entries
        WHERE handle = ? AND op_id = ? AND corr_key = ? AND sort_key = ? AND val_hash = ?
      `),
      scanTopKByCorr: this.db.prepare(`
        SELECT val_hash, val_json, mult FROM ivm_topk_entries
        WHERE handle = ? AND op_id = ? AND corr_key = ?
        ORDER BY sort_key ASC, val_hash ASC
      `),
      getFirstTopKSample: this.db.prepare(`
        SELECT val_json FROM ivm_topk_entries
        WHERE handle = ? AND op_id = ? AND corr_key = ? AND mult > 0
        ORDER BY sort_key ASC, val_hash ASC
        LIMIT 1
      `),
      deleteTopKByHandle: this.db.prepare(`
        DELETE FROM ivm_topk_entries WHERE handle = ?
      `),

      getOutputEntry: this.db.prepare(`
        SELECT mult FROM ivm_output_entries
        WHERE handle = ? AND tuple_key = ?
      `),
      upsertOutputEntry: this.db.prepare(`
        INSERT OR REPLACE INTO ivm_output_entries (handle, tuple_key, tuple_json, mult)
        VALUES (?, ?, ?, ?)
      `),
      deleteOutputEntry: this.db.prepare(`
        DELETE FROM ivm_output_entries
        WHERE handle = ? AND tuple_key = ?
      `),
      scanPositiveOutputs: this.db.prepare(`
        SELECT tuple_key, tuple_json, mult FROM ivm_output_entries
        WHERE handle = ? AND mult > 0
      `),
      deleteOutputsByHandle: this.db.prepare(`
        DELETE FROM ivm_output_entries WHERE handle = ?
      `),
    };
  }

  public isPersistentDisk(): boolean {
    return this.filename !== ":memory:" && this.filename !== "";
  }

  public isClosed(): boolean {
    return this.closed;
  }

  public close(): void {
    if (this.closed) return;
    this.closed = true;
    this.db.close();
  }

  public runInTransaction<T>(fn: () => T): T {
    if (this.txDepth > 0) {
      return fn();
    }
    if (this.lazyBatchDepth > 0) {
      if (!this.lazyBatchBegun) {
        this.stmts.beginImmediate.run();
        this.lazyBatchBegun = true;
      }
      return fn();
    }
    this.txDepth++;
    this.stmts.beginImmediate.run();
    try {
      const res = fn();
      this.stmts.commit.run();
      this.txDepth--;
      return res;
    } catch (err) {
      this.txDepth--;
      try {
        this.stmts.rollback.run();
      } catch {
        // Ignore secondary rollback error
      }
      throw err;
    }
  }

  /**
   * Coalesces all `runInTransaction` blocks executed within `fn()` into at most ONE
   * `BEGIN IMMEDIATE ... COMMIT` disk transaction — executing **0 SQLite statements**
   * when all queries reject a WAL event at their pure-JS `rowGate`!
   */
  public runInLazyBatch<T>(fn: () => T): T {
    if (this.txDepth > 0 || this.lazyBatchDepth > 0) {
      return fn();
    }
    this.lazyBatchDepth = 1;
    this.lazyBatchBegun = false;
    try {
      const res = fn();
      if (this.lazyBatchBegun) {
        this.stmts.commit.run();
      }
      return res;
    } catch (err) {
      if (this.lazyBatchBegun) {
        try {
          this.stmts.rollback.run();
        } catch {
          // Ignore secondary rollback error
        }
      }
      throw err;
    } finally {
      this.lazyBatchDepth = 0;
      this.lazyBatchBegun = false;
    }
  }

  // --------------------------------------------------------------------------
  // Query Metadata & Zero-Resnapshot Fence Persistence
  // --------------------------------------------------------------------------

  public saveQueryState(meta: PersistedLiveQueryIvmMeta): void {
    const fencesSerialized = meta.fences.map((f) => ({
      tableKey: f.tableKey,
      relation: f.relation,
      snapshotLsn: f.snapshotLsn.toString(10),
      pgSnapshot: f.pgSnapshot ? formatPgSnapshotWire(f.pgSnapshot) : null,
    }));
    this.stmts.upsertQueryState.run(
      meta.handle,
      meta.queryKey,
      meta.executionMode,
      meta.lastAppliedLsn.toString(10),
      JSON.stringify(fencesSerialized)
    );
  }

  public updateQueryLastAppliedLsn(handle: string, lsn: bigint): void {
    this.stmts.updateQueryLsn.run(lsn.toString(10), handle);
  }

  public getQueryState(handle: string): PersistedLiveQueryIvmMeta | null {
    const row = this.stmts.getQueryState.get(handle) as
      | {
          handle: string;
          query_key: string;
          execution_mode: "stateless" | "dbsp";
          last_applied_lsn: string;
          fences_json: string;
        }
      | undefined;
    if (!row) return null;

    const rawFences = JSON.parse(row.fences_json) as Array<{
      tableKey: string;
      relation: RelationInfo;
      snapshotLsn: string;
      pgSnapshot: PostgresSnapshotWire | null;
    }>;

    const fences: PersistedTableFenceMeta[] = rawFences.map((f) => ({
      tableKey: f.tableKey,
      relation: f.relation,
      snapshotLsn: BigInt(f.snapshotLsn),
      pgSnapshot: f.pgSnapshot
        ? {
            xmin: BigInt(f.pgSnapshot.xmin),
            xmax: BigInt(f.pgSnapshot.xmax),
            xipList: f.pgSnapshot.xip_list.map((x) => BigInt(x)),
          }
        : undefined,
    }));

    return {
      handle: row.handle,
      queryKey: row.query_key,
      executionMode: row.execution_mode,
      lastAppliedLsn: BigInt(row.last_applied_lsn),
      fences,
    };
  }

  /** Clears scratch operator B-trees & base rows (used on query hibernation or deletion). */
  public clearQueryOperatorScratch(handle: string): void {
    this.runInTransaction(() => {
      this.stmts.deleteBaseRowsByHandle.run(handle);
      this.stmts.deleteIndexEntriesByHandle.run(handle);
      this.stmts.deleteIndexPresenceByHandle.run(handle);
      this.stmts.deleteDistinctByHandle.run(handle);
      this.stmts.deleteTopKByHandle.run(handle);
      this.stmts.deleteOutputsByHandle.run(handle);
    });
  }

  /** Deletes all IVM state & metadata for `handle`. */
  public deleteQueryAll(handle: string): void {
    this.runInTransaction(() => {
      this.clearQueryOperatorScratch(handle);
      this.stmts.deleteQueryState.run(handle);
    });
  }

  // --------------------------------------------------------------------------
  // Base-Table Fence Row Store (TOAST fallback & TRUNCATE retraction off V8 heap)
  // --------------------------------------------------------------------------

  public addBaseRowDelta(
    handle: string,
    tableKey: string,
    rowId: string,
    coercedRow: RowData,
    delta: number
  ): void {
    if (delta === 0) return;
    const existing = this.stmts.getBaseRow.get(handle, tableKey, rowId) as
      | { row_json: string; mult: number }
      | undefined;
    if (!existing) {
      if (delta > 0) {
        this.stmts.upsertBaseRow.run(
          handle,
          tableKey,
          rowId,
          encodeIvmValue(coercedRow),
          delta
        );
      }
      return;
    }
    const next = existing.mult + delta;
    if (next <= 0) {
      this.stmts.deleteBaseRow.run(handle, tableKey, rowId);
    } else {
      const nextJson = delta > 0 ? encodeIvmValue(coercedRow) : existing.row_json;
      this.stmts.upsertBaseRow.run(handle, tableKey, rowId, nextJson, next);
    }
  }

  public getBaseRow(
    handle: string,
    tableKey: string,
    rowId: string
  ): RowData | null {
    const existing = this.stmts.getBaseRow.get(handle, tableKey, rowId) as
      | { row_json: string; mult: number }
      | undefined;
    if (!existing || existing.mult <= 0) return null;
    return decodeIvmValue<RowData>(existing.row_json);
  }

  public drainTableBaseRowsForTruncate(
    handle: string,
    tableKey: string
  ): Array<[RowData, number]> {
    const rows = this.stmts.scanBaseRowsForTable.all(handle, tableKey) as Array<{
      row_json: string;
      mult: number;
    }>;
    this.stmts.clearBaseRowsForTable.run(handle, tableKey);
    const retractions: Array<[RowData, number]> = [];
    for (const r of rows) {
      if (r.mult > 0) {
        retractions.push([decodeIvmValue<RowData>(r.row_json), -r.mult]);
      }
    }
    return retractions;
  }

  // --------------------------------------------------------------------------
  // Generic Indexed Multiset Operations (`Join` & `Reduce`)
  // --------------------------------------------------------------------------

  public getIndexEntries<V>(
    handle: string,
    indexId: number,
    idxKey: string
  ): Array<{ valHash: string; valJson: string; value: V; mult: number }> {
    const rows = this.stmts.scanIndexEntriesByKey.all(
      handle,
      indexId,
      idxKey
    ) as Array<{ val_hash: string; val_json: string; mult: number }>;
    const out: Array<{
      valHash: string;
      valJson: string;
      value: V;
      mult: number;
    }> = [];
    for (const r of rows) {
      if (r.mult !== 0) {
        out.push({
          valHash: r.val_hash,
          valJson: r.val_json,
          value: decodeIvmValue<V>(r.val_json),
          mult: r.mult,
        });
      }
    }
    return out;
  }

  public addIndexEntryEncoded(
    handle: string,
    indexId: number,
    idxKey: string,
    valHash: string,
    valJson: string,
    delta: number,
    trackPresence: boolean
  ): void {
    if (delta === 0) return;
    const existing = this.stmts.getIndexEntry.get(
      handle,
      indexId,
      idxKey,
      valHash
    ) as { mult: number } | undefined;
    const next = (existing?.mult ?? 0) + delta;
    if (next === 0) {
      if (existing) {
        this.stmts.deleteIndexEntry.run(handle, indexId, idxKey, valHash);
      }
    } else {
      this.stmts.upsertIndexEntry.run(
        handle,
        indexId,
        idxKey,
        valHash,
        valJson,
        next
      );
    }

    if (trackPresence) {
      this.addIndexPresenceDelta(handle, indexId, idxKey, delta);
    }
  }

  public addIndexPresenceDelta(
    handle: string,
    indexId: number,
    idxKey: string,
    delta: number
  ): void {
    if (delta === 0) return;
    const existing = this.stmts.getIndexPresence.get(
      handle,
      indexId,
      idxKey
    ) as { total_mult: number } | undefined;
    const next = (existing?.total_mult ?? 0) + delta;
    if (next === 0) {
      if (existing) {
        this.stmts.deleteIndexPresence.run(handle, indexId, idxKey);
      }
    } else {
      this.stmts.upsertIndexPresence.run(handle, indexId, idxKey, next);
    }
  }

  public getIndexConsolidatedMultiplicity(
    handle: string,
    indexId: number,
    idxKey: string
  ): number {
    const row = this.stmts.getIndexPresence.get(handle, indexId, idxKey) as
      | { total_mult: number }
      | undefined;
    return row?.total_mult ?? 0;
  }

  // --------------------------------------------------------------------------
  // `Distinct` Operator Backing Methods
  // --------------------------------------------------------------------------

  public applyDistinctDelta<V>(
    handle: string,
    opId: number,
    idKey: string,
    incomingPayload: V,
    diff: number
  ): { emitPayload: V; emitDelta: 1 | -1 } | null {
    if (diff === 0) return null;
    const existing = this.stmts.getDistinctEntry.get(handle, opId, idKey) as
      | { val_json: string; mult: number }
      | undefined;
    const oldMult = existing?.mult ?? 0;
    const wasVisible = oldMult > 0;
    const nextMult = oldMult + diff;
    const nowVisible = nextMult > 0;

    if (nextMult === 0) {
      if (existing) {
        this.stmts.deleteDistinctEntry.run(handle, opId, idKey);
      }
      if (wasVisible && existing) {
        return {
          emitPayload: decodeIvmValue<V>(existing.val_json),
          emitDelta: -1,
        };
      }
      return null;
    }

    const storedJson =
      !wasVisible && nowVisible
        ? encodeIvmValue(incomingPayload)
        : existing?.val_json ?? encodeIvmValue(incomingPayload);

    this.stmts.upsertDistinctEntry.run(
      handle,
      opId,
      idKey,
      storedJson,
      nextMult
    );

    if (!wasVisible && nowVisible) {
      return { emitPayload: incomingPayload, emitDelta: 1 };
    }
    if (wasVisible && !nowVisible && existing) {
      return {
        emitPayload: decodeIvmValue<V>(existing.val_json),
        emitDelta: -1,
      };
    }
    return null;
  }

  // --------------------------------------------------------------------------
  // `TopK` (`ORDER BY ... LIMIT ... OFFSET`) Sorted B-Tree Methods
  // --------------------------------------------------------------------------

  public addTopKEntryEncoded(
    handle: string,
    opId: number,
    corrKey: string,
    sortKeyHex: string,
    valHash: string,
    valJson: string,
    delta: number
  ): void {
    if (delta === 0) return;
    const existing = this.stmts.getTopKEntry.get(
      handle,
      opId,
      corrKey,
      sortKeyHex,
      valHash
    ) as { mult: number } | undefined;
    const next = (existing?.mult ?? 0) + delta;
    if (next === 0) {
      if (existing) {
        this.stmts.deleteTopKEntry.run(
          handle,
          opId,
          corrKey,
          sortKeyHex,
          valHash
        );
      }
    } else {
      this.stmts.upsertTopKEntry.run(
        handle,
        opId,
        corrKey,
        sortKeyHex,
        valHash,
        valJson,
        next
      );
    }
  }

  public getFirstTopKSampleTuple(
    handle: string,
    opId: number,
    corrKey: string
  ): TupleValues | null {
    const row = this.stmts.getFirstTopKSample.get(handle, opId, corrKey) as
      | { val_json: string }
      | undefined;
    return row ? decodeIvmValue<TupleValues>(row.val_json) : null;
  }

  /**
   * Streams only the leading `offset + limit` multiplicity slice from the SQLite
   * `WITHOUT ROWID` sorted B-tree (`O(log N + offset + limit)` — never scanning
   * or sorting the full table in V8 RAM!).
   */
  public readTopKSlice(
    handle: string,
    opId: number,
    corrKey: string,
    offsetNum: number,
    limitNum: number | null
  ): Map<string, { valJson: string; tuple: TupleValues; count: number }> {
    const out = new Map<
      string,
      { valJson: string; tuple: TupleValues; count: number }
    >();
    if (limitNum !== null && limitNum <= 0) return out;

    const endExclusive =
      limitNum === null ? Number.POSITIVE_INFINITY : offsetNum + limitNum;
    let cursorPos = 0;

    const iter = this.stmts.scanTopKByCorr.iterate(
      handle,
      opId,
      corrKey
    ) as Iterable<{ val_hash: string; val_json: string; mult: number }>;

    for (const row of iter) {
      if (row.mult <= 0) continue;
      const rowStart = cursorPos;
      const rowEnd = cursorPos + row.mult;
      cursorPos = rowEnd;

      if (rowEnd <= offsetNum) continue;
      if (rowStart >= endExclusive) break;

      const takeStart = Math.max(rowStart, offsetNum);
      const takeEnd = Math.min(rowEnd, endExclusive);
      const takeCount = takeEnd - takeStart;
      if (takeCount <= 0) continue;

      const existing = out.get(row.val_hash);
      if (existing) {
        existing.count += takeCount;
      } else {
        out.set(row.val_hash, {
          valJson: row.val_json,
          tuple: decodeIvmValue<TupleValues>(row.val_json),
          count: takeCount,
        });
      }

      if (cursorPos >= endExclusive) break;
    }

    return out;
  }

  // --------------------------------------------------------------------------
  // Consolidated Output Z-Set Accumulator Methods
  // --------------------------------------------------------------------------

  public addOutputTupleDelta(
    handle: string,
    tupleKey: string,
    tuple: TupleValues,
    delta: number
  ): { prevMult: number; nextMult: number } {
    const existing = this.stmts.getOutputEntry.get(handle, tupleKey) as
      | { mult: number }
      | undefined;
    const prevMult = existing?.mult ?? 0;
    if (delta === 0) return { prevMult, nextMult: prevMult };
    // Algebraic sum without mid-batch clamping so bilinear join `(-1, -1, +1)` sums to `-1`!
    const nextMult = prevMult + delta;
    if (nextMult === 0) {
      if (existing) {
        this.stmts.deleteOutputEntry.run(handle, tupleKey);
      }
    } else {
      this.stmts.upsertOutputEntry.run(
        handle,
        tupleKey,
        encodeIvmValue(tuple),
        nextMult
      );
    }
    return { prevMult, nextMult };
  }

  public getPositiveOutputs(
    handle: string
  ): Array<{ tKey: string; tuple: TupleValues; count: number }> {
    const rows = this.stmts.scanPositiveOutputs.all(handle) as Array<{
      tuple_key: string;
      tuple_json: string;
      mult: number;
    }>;
    return rows.map((r) => ({
      tKey: r.tuple_key,
      tuple: decodeIvmValue<TupleValues>(r.tuple_json),
      count: r.mult,
    }));
  }
}

// ============================================================================
// 4. SQLite-Backed Drop-In `@tanstack/db-ivm` Stream Operators
// ============================================================================

export type JoinMode = "inner" | "left" | "right" | "full" | "anti";

interface DeltaBucket<K, V> {
  readonly rawKey: K;
  readonly entries: Map<
    string,
    { valJson: string; value: V; mult: number }
  >;
  totalMult: number;
}

function buildDeltaMap<K, V>(
  messages: ReadonlyArray<MultiSet<KeyValue<K, V>>>
): Map<string, DeltaBucket<K, V>> {
  const map = new Map<string, DeltaBucket<K, V>>();
  for (const msg of messages) {
    for (const [item, mult] of msg.getInner()) {
      if (mult === 0) continue;
      const [rawKey, value] = item;
      const idxKey = encodeIndexKey(rawKey);
      let bucket = map.get(idxKey);
      if (!bucket) {
        bucket = { rawKey, entries: new Map(), totalMult: 0 };
        map.set(idxKey, bucket);
      }
      const valJson = encodeIvmValue(value);
      const valHash = computeCompactValHash(valJson);
      const ex = bucket.entries.get(valHash);
      if (!ex) {
        bucket.entries.set(valHash, { valJson, value, mult });
      } else {
        const next = ex.mult + mult;
        if (next === 0) {
          bucket.entries.delete(valHash);
        } else {
          ex.mult = next;
        }
      }
      bucket.totalMult += mult;
    }
  }
  for (const [k, b] of map) {
    if (b.entries.size === 0 && b.totalMult === 0) {
      map.delete(k);
    }
  }
  return map;
}

/**
 * SQLite-backed bilinear `JoinOperator` (`inner` | `left` | `right` | `full` | `anti`).
 * Performs `O(|ΔA| + |ΔB|)` point lookups in SQLite's `WITHOUT ROWID` B-tree without
 * keeping `indexA` or `indexB` in V8 RAM.
 */
export function createSqliteJoinOperator<K, V1, V2>(
  store: SqliteIvmStateStore,
  handle: string,
  opId: number,
  other: IStreamBuilder<KeyValue<K, V2>>,
  mode: JoinMode
): PipedOperator<KeyValue<K, V1>, KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>> {
  const indexAId = opId * 2;
  const indexBId = opId * 2 + 1;

  return (streamA) => {
    const readerA = streamA.connectReader();
    const readerB = other.connectReader();
    const outStream = streamA.graph.newInput<
      KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>
    >();

    const operator = {
      hasPendingWork(): boolean {
        return !readerA.isEmpty() || !readerB.isEmpty();
      },
      run(): void {
        const deltaA = buildDeltaMap<K, V1>(readerA.drain());
        const deltaB = buildDeltaMap<K, V2>(readerB.drain());
        if (deltaA.size === 0 && deltaB.size === 0) return;

        const results: Array<
          [KeyValue<K, [V1, V2] | [V1, null] | [null, V2]>, number]
        > = [];

        // 1. Inner terms: ΔA ⋈ B_old + A_old ⋈ ΔB + ΔA ⋈ ΔB
        if (mode !== "anti") {
          if (deltaA.size > 0) {
            for (const [idxKey, bucketA] of deltaA) {
              if (bucketA.entries.size === 0) continue;
              const bOld = store.getIndexEntries<V2>(handle, indexBId, idxKey);
              if (bOld.length === 0) continue;
              for (const entryA of bucketA.entries.values()) {
                for (const entryB of bOld) {
                  results.push([
                    [bucketA.rawKey, [entryA.value, entryB.value]],
                    entryA.mult * entryB.mult,
                  ]);
                }
              }
            }
          }

          if (deltaB.size > 0) {
            for (const [idxKey, bucketB] of deltaB) {
              if (bucketB.entries.size === 0) continue;
              const aOld = store.getIndexEntries<V1>(handle, indexAId, idxKey);
              if (aOld.length === 0) continue;
              for (const entryA of aOld) {
                for (const entryB of bucketB.entries.values()) {
                  results.push([
                    [bucketB.rawKey, [entryA.value, entryB.value]],
                    entryA.mult * entryB.mult,
                  ]);
                }
              }
            }
          }

          if (deltaA.size > 0 && deltaB.size > 0) {
            for (const [idxKey, bucketA] of deltaA) {
              if (bucketA.entries.size === 0) continue;
              const bucketB = deltaB.get(idxKey);
              if (!bucketB || bucketB.entries.size === 0) continue;
              for (const entryA of bucketA.entries.values()) {
                for (const entryB of bucketB.entries.values()) {
                  results.push([
                    [bucketA.rawKey, [entryA.value, entryB.value]],
                    entryA.mult * entryB.mult,
                  ]);
                }
              }
            }
          }
        }

        // 2. Left / Anti outer null-extension transitions
        if (mode === "left" || mode === "full" || mode === "anti") {
          for (const [idxKey, bucketA] of deltaA) {
            if (bucketA.entries.size === 0) continue;
            const bBefore = store.getIndexConsolidatedMultiplicity(
              handle,
              indexBId,
              idxKey
            );
            const bAfter = bBefore + (deltaB.get(idxKey)?.totalMult ?? 0);
            if (bAfter === 0) {
              for (const entryA of bucketA.entries.values()) {
                results.push([
                  [bucketA.rawKey, [entryA.value, null]],
                  entryA.mult,
                ]);
              }
            }
          }
          for (const [idxKey, bucketB] of deltaB) {
            if (bucketB.totalMult === 0) continue;
            const bBefore = store.getIndexConsolidatedMultiplicity(
              handle,
              indexBId,
              idxKey
            );
            const bAfter = bBefore + bucketB.totalMult;
            if ((bBefore === 0) === (bAfter === 0)) continue;
            const aOld = store.getIndexEntries<V1>(handle, indexAId, idxKey);
            for (const entryA of aOld) {
              results.push([
                [bucketB.rawKey, [entryA.value, null]],
                bBefore === 0 ? -entryA.mult : entryA.mult,
              ]);
            }
          }
        }

        // 3. Right outer null-extension transitions
        if (mode === "right" || mode === "full") {
          for (const [idxKey, bucketB] of deltaB) {
            if (bucketB.entries.size === 0) continue;
            const aBefore = store.getIndexConsolidatedMultiplicity(
              handle,
              indexAId,
              idxKey
            );
            const aAfter = aBefore + (deltaA.get(idxKey)?.totalMult ?? 0);
            if (aAfter === 0) {
              for (const entryB of bucketB.entries.values()) {
                results.push([
                  [bucketB.rawKey, [null, entryB.value]],
                  entryB.mult,
                ]);
              }
            }
          }
          for (const [idxKey, bucketA] of deltaA) {
            if (bucketA.totalMult === 0) continue;
            const aBefore = store.getIndexConsolidatedMultiplicity(
              handle,
              indexAId,
              idxKey
            );
            const aAfter = aBefore + bucketA.totalMult;
            if ((aBefore === 0) === (aAfter === 0)) continue;
            const bOld = store.getIndexEntries<V2>(handle, indexBId, idxKey);
            for (const entryB of bOld) {
              results.push([
                [bucketA.rawKey, [null, entryB.value]],
                aBefore === 0 ? -entryB.mult : entryB.mult,
              ]);
            }
          }
        }

        // 4. Commit ΔA and ΔB into SQLite indexes (updating consolidated presence in one pass)
        for (const [idxKey, bucketA] of deltaA) {
          for (const [valHash, entryA] of bucketA.entries) {
            store.addIndexEntryEncoded(
              handle,
              indexAId,
              idxKey,
              valHash,
              entryA.valJson,
              entryA.mult,
              false
            );
          }
          if (bucketA.totalMult !== 0) {
            store.addIndexPresenceDelta(
              handle,
              indexAId,
              idxKey,
              bucketA.totalMult
            );
          }
        }

        for (const [idxKey, bucketB] of deltaB) {
          for (const [valHash, entryB] of bucketB.entries) {
            store.addIndexEntryEncoded(
              handle,
              indexBId,
              idxKey,
              valHash,
              entryB.valJson,
              entryB.mult,
              false
            );
          }
          if (bucketB.totalMult !== 0) {
            store.addIndexPresenceDelta(
              handle,
              indexBId,
              idxKey,
              bucketB.totalMult
            );
          }
        }

        if (results.length > 0) {
          outStream.writer.sendData(new MultiSet(results));
        }
      },
    };

    // D2.addOperator runtime contract requires `{ hasPendingWork, run }`
    streamA.graph.addOperator(operator as unknown as Parameters<typeof streamA.graph.addOperator>[0]);
    return outStream;
  };
}

/**
 * SQLite-backed `ReduceOperator` (`GROUP BY`, window partitions, `DISTINCT ON`, recursive CTEs).
 * Compares previous vs new group outputs structurally by canonical `valHash` (eliminating
 * in-memory `TupleInterner` pointer retention and surviving disk restarts seamlessly).
 */
export function createSqliteReduceOperator<K, V1, V2>(
  store: SqliteIvmStateStore,
  handle: string,
  opId: number,
  fn: (values: Array<[V1, number]>) => Array<[V2, number]>
): PipedOperator<KeyValue<K, V1>, KeyValue<K, V2>> {
  const indexInId = opId * 2;
  const indexOutId = opId * 2 + 1;

  return (stream) => {
    const reader = stream.connectReader();
    const outStream = stream.graph.newInput<KeyValue<K, V2>>();

    const operator = {
      hasPendingWork(): boolean {
        return !reader.isEmpty();
      },
      run(): void {
        const keysTodo = new Map<string, K>();
        for (const msg of reader.drain()) {
          for (const [item, mult] of msg.getInner()) {
            if (mult === 0) continue;
            const [rawKey, value] = item;
            const idxKey = encodeIndexKey(rawKey);
            const valJson = encodeIvmValue(value);
            const valHash = computeCompactValHash(valJson);
            store.addIndexEntryEncoded(
              handle,
              indexInId,
              idxKey,
              valHash,
              valJson,
              mult,
              false
            );
            if (!keysTodo.has(idxKey)) {
              keysTodo.set(idxKey, rawKey);
            }
          }
        }

        if (keysTodo.size === 0) return;
        const result: Array<[KeyValue<K, V2>, number]> = [];

        for (const [idxKey, rawKey] of keysTodo) {
          const currEntries = store.getIndexEntries<V1>(
            handle,
            indexInId,
            idxKey
          );
          const currPairs: Array<[V1, number]> = currEntries.map((e) => [
            e.value,
            e.mult,
          ]);
          const oldOutEntries = store.getIndexEntries<V2>(
            handle,
            indexOutId,
            idxKey
          );
          const rawNewOut = fn(currPairs);

          const newOutMap = new Map<
            string,
            { valJson: string; value: V2; mult: number }
          >();
          for (const [val, mult] of rawNewOut) {
            if (mult === 0) continue;
            const valJson = encodeIvmValue(val);
            const valHash = computeCompactValHash(valJson);
            const ex = newOutMap.get(valHash);
            if (ex) {
              ex.mult += mult;
              if (ex.mult === 0) newOutMap.delete(valHash);
            } else {
              newOutMap.set(valHash, { valJson, value: val, mult });
            }
          }

          const oldOutMap = new Map<
            string,
            { valJson: string; value: V2; mult: number }
          >();
          for (const oldE of oldOutEntries) {
            oldOutMap.set(oldE.valHash, {
              valJson: oldE.valJson,
              value: oldE.value,
              mult: oldE.mult,
            });
          }

          // Retract disappeared outputs
          for (const [valHash, oldE] of oldOutMap) {
            if (!newOutMap.has(valHash)) {
              result.push([[rawKey, oldE.value], -oldE.mult]);
              store.addIndexEntryEncoded(
                handle,
                indexOutId,
                idxKey,
                valHash,
                oldE.valJson,
                -oldE.mult,
                false
              );
            }
          }

          // Emit added or multiplicity-changed outputs
          for (const [valHash, newE] of newOutMap) {
            const oldE = oldOutMap.get(valHash);
            if (!oldE) {
              result.push([[rawKey, newE.value], newE.mult]);
              store.addIndexEntryEncoded(
                handle,
                indexOutId,
                idxKey,
                valHash,
                newE.valJson,
                newE.mult,
                false
              );
            } else {
              const delta = newE.mult - oldE.mult;
              if (delta !== 0) {
                result.push([[rawKey, newE.value], delta]);
                store.addIndexEntryEncoded(
                  handle,
                  indexOutId,
                  idxKey,
                  valHash,
                  newE.valJson,
                  delta,
                  false
                );
              }
            }
          }
        }

        if (result.length > 0) {
          outStream.writer.sendData(new MultiSet(result));
        }
      },
    };

    stream.graph.addOperator(operator as unknown as Parameters<typeof stream.graph.addOperator>[0]);
    return outStream;
  };
}

/**
 * SQLite-backed `DistinctOperator`.
 */
export function createSqliteDistinctOperator<K, V>(
  store: SqliteIvmStateStore,
  handle: string,
  opId: number,
  by: (item: KeyValue<K, V>) => unknown
): PipedOperator<KeyValue<K, V>, KeyValue<number, V>> {
  return (stream) => {
    const reader = stream.connectReader();
    const outStream = stream.graph.newInput<KeyValue<number, V>>();

    const operator = {
      hasPendingWork(): boolean {
        return !reader.isEmpty();
      },
      run(): void {
        // Aggregate per-tick deltas by `idKey` first so intra-tick (+1, -1) cancel cleanly
        const batchById = new Map<string, { payload: V; diff: number }>();
        for (const msg of reader.drain()) {
          for (const [item, diff] of msg.getInner()) {
            if (diff === 0) continue;
            const rawId = by(item);
            const idKey =
              typeof rawId === "string" ? rawId : encodeIvmValue(rawId);
            const ex = batchById.get(idKey);
            if (!ex) {
              batchById.set(idKey, { payload: item[1], diff });
            } else {
              ex.diff += diff;
              if (diff > 0) ex.payload = item[1];
            }
          }
        }

        if (batchById.size === 0) return;
        const result: Array<[KeyValue<number, V>, number]> = [];

        for (const [idKey, { payload, diff }] of batchById) {
          if (diff === 0) continue;
          const transition = store.applyDistinctDelta<V>(
            handle,
            opId,
            idKey,
            payload,
            diff
          );
          if (transition) {
            result.push([[0, transition.emitPayload], transition.emitDelta]);
          }
        }

        if (result.length > 0) {
          outStream.writer.sendData(new MultiSet(result));
        }
      },
    };

    stream.graph.addOperator(operator as unknown as Parameters<typeof stream.graph.addOperator>[0]);
    return outStream;
  };
}

/**
 * SQLite-backed `TopKOperator` (`ORDER BY ... LIMIT ... OFFSET`).
 * Uses SQLite's `WITHOUT ROWID` sorted B-tree on `(handle, op_id, corr_key, sort_key, val_hash)`
 * so updates take `O(log N)` and reading the top `offset + limit` slice touches ONLY the first
 * `offset + limit` rows on the B-tree leaf page (`O(offset + limit)` RAM instead of `O(N)`!).
 */
export function createSqliteTopKOperator(
  store: SqliteIvmStateStore,
  handle: string,
  opId: number,
  sortNodes: readonly Node[],
  limitNode: Node | undefined,
  offsetNode: Node | undefined,
  evalCtx: EvalContext,
  canonicalTieBreakFn: (tuple: TupleValues) => string
): PipedOperator<KeyValue<string, TupleValues>, KeyValue<string, TupleValues>> {
  const indexOutId = opId * 2 + 1;
  const sortSpecs = sortNodes
    .map((n) => ("SortBy" in n && n.SortBy ? n.SortBy : null))
    .filter((s): s is SortBy => s !== null);

  return (stream) => {
    const reader = stream.connectReader();
    const outStream = stream.graph.newInput<KeyValue<string, TupleValues>>();

    const operator = {
      hasPendingWork(): boolean {
        return !reader.isEmpty();
      },
      run(): void {
        const corrKeysTodo = new Set<string>();
        for (const msg of reader.drain()) {
          for (const [[corrKey, tuple], diff] of msg.getInner()) {
            if (diff === 0) continue;
            const tieKey = canonicalTieBreakFn(tuple);
            const sortKeyHex = encodeSortKeyHex(
              sortSpecs,
              tuple,
              evalCtx,
              tieKey
            );
            const valJson = encodeIvmValue(tuple);
            const valHash = computeCompactValHash(valJson);
            store.addTopKEntryEncoded(
              handle,
              opId,
              corrKey,
              sortKeyHex,
              valHash,
              valJson,
              diff
            );
            corrKeysTodo.add(corrKey);
          }
        }

        if (corrKeysTodo.size === 0) return;
        const result: Array<[KeyValue<string, TupleValues>, number]> = [];

        for (const corrKey of corrKeysTodo) {
          const idxKey = encodeIndexKey(corrKey);
          const oldOutEntries = store.getIndexEntries<TupleValues>(
            handle,
            indexOutId,
            idxKey
          );

          const sampleTuple = store.getFirstTopKSampleTuple(
            handle,
            opId,
            corrKey
          );

          let newSliceMap: Map<
            string,
            { valJson: string; tuple: TupleValues; count: number }
          >;

          if (!sampleTuple) {
            newSliceMap = new Map();
          } else {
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

            newSliceMap = store.readTopKSlice(
              handle,
              opId,
              corrKey,
              offsetNum,
              limitNum
            );
          }

          const oldOutMap = new Map<
            string,
            { valJson: string; tuple: TupleValues; count: number }
          >();
          for (const e of oldOutEntries) {
            oldOutMap.set(e.valHash, {
              valJson: e.valJson,
              tuple: e.value,
              count: e.mult,
            });
          }

          for (const [valHash, oldE] of oldOutMap) {
            if (!newSliceMap.has(valHash)) {
              result.push([[corrKey, oldE.tuple], -oldE.count]);
              store.addIndexEntryEncoded(
                handle,
                indexOutId,
                idxKey,
                valHash,
                oldE.valJson,
                -oldE.count,
                false
              );
            }
          }

          for (const [valHash, newE] of newSliceMap) {
            const oldE = oldOutMap.get(valHash);
            if (!oldE) {
              result.push([[corrKey, newE.tuple], newE.count]);
              store.addIndexEntryEncoded(
                handle,
                indexOutId,
                idxKey,
                valHash,
                newE.valJson,
                newE.count,
                false
              );
            } else {
              const delta = newE.count - oldE.count;
              if (delta !== 0) {
                result.push([[corrKey, newE.tuple], delta]);
                store.addIndexEntryEncoded(
                  handle,
                  indexOutId,
                  idxKey,
                  valHash,
                  newE.valJson,
                  delta,
                  false
                );
              }
            }
          }
        }

        if (result.length > 0) {
          outStream.writer.sendData(new MultiSet(result));
        }
      },
    };

    stream.graph.addOperator(operator as unknown as Parameters<typeof stream.graph.addOperator>[0]);
    return outStream;
  };
}
