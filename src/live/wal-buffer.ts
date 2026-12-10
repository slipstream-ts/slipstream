/**
 * Table- and predicate-filtered, memory-bounded WAL buffer with SQLite spill
 * for in-flight live SQL snapshot initializations.
 * Extracted from `src/live/live-query-manager.ts`.
 */

import type {
  CommittedTransaction,
  RelationInfo,
  RowData,
  WalChange,
} from "../types.ts";
import {
  getCoercedNewRow,
  getCoercedOldRow,
  type PreCoercedChangeCache,
} from "./live-query-instance.ts";
import {
  compileTableRowGate,
  type CompiledRowGate,
  type TablePushdownPredicate,
} from "./predicate-pushdown.ts";
import { decodeIvmValue, encodeIvmValue } from "./ivm-codec.ts";
import type { SqliteIvmStateStore } from "./sqlite-ivm-store.ts";
import { SnapshotWalBufferOverflowError } from "./live-query-manager.ts";

const GLOBAL_IN_MEMORY_WAL_SPILL_CAP_BYTES = 2 * 1024 * 1024;
const INFLIGHT_WAL_REPLAY_PAGE_SIZE = 128;

function estimateValueBytes(val: unknown, depth = 0): number {
  if (val === null || val === undefined) return 8;
  const t = typeof val;
  if (t === "string") return 32 + (val as string).length * 2;
  if (t === "number" || t === "boolean" || t === "bigint") return 24;
  if (val instanceof Uint8Array) return 48 + val.byteLength;
  if (val instanceof Date) return 32;
  if (depth > 3) return 64;
  if (Array.isArray(val)) {
    const sampleLen = Math.min(val.length, 32);
    let sum = 0;
    for (let i = 0; i < sampleLen; i++) {
      sum += estimateValueBytes(val[i], depth + 1);
    }
    if (sampleLen > 0 && val.length > sampleLen) {
      sum = Math.ceil(sum * (val.length / sampleLen));
    }
    return 48 + sum;
  }
  if (t === "object") {
    const rec = val as Record<string, unknown>;
    const keys = Object.keys(rec);
    let sum = 64;
    for (let i = 0; i < keys.length; i++) {
      const k = keys[i]!;
      sum += 16 + k.length * 2 + estimateValueBytes(rec[k], depth + 1);
    }
    return sum;
  }
  return 32;
}

function estimateRowDataBytes(row: RowData | null): number {
  if (!row) return 8;
  return estimateValueBytes(row, 0);
}

function estimateWalChangeBytes(change: WalChange): number {
  if (change.kind === "insert") {
    return 96 + estimateRowDataBytes(change.newRow);
  }
  if (change.kind === "delete") {
    return (
      96 +
      estimateRowDataBytes(change.oldRow) +
      estimateRowDataBytes(change.keyRow)
    );
  }
  if (change.kind === "update") {
    return (
      128 +
      estimateRowDataBytes(change.oldRow) +
      estimateRowDataBytes(change.keyRow) +
      estimateRowDataBytes(change.newRow) +
      change.unchangedToastColumns.size * 24
    );
  }
  return 64 + change.relations.length * 48;
}

export function estimateFilteredTxBytes(tx: CommittedTransaction): number {
  let bytes = 96;
  for (let i = 0; i < tx.changes.length; i++) {
    bytes += estimateWalChangeBytes(tx.changes[i]!);
  }
  return bytes;
}

export function getOrCreateCoercedCacheEntry(
  coercedCache: WeakMap<WalChange, PreCoercedChangeCache> | undefined,
  change: WalChange
): PreCoercedChangeCache | undefined {
  if (!coercedCache) return undefined;
  let entry = coercedCache.get(change);
  if (!entry) {
    entry = {};
    coercedCache.set(change, entry);
  }
  return entry;
}

export interface WalBufferCoordinator {
  readonly ivmStore: SqliteIvmStateStore;
  readonly activeBuffers: Map<number, BoundedSnapshotWalBuffer>;
  readonly maxBufferBytes: number;
  readonly maxTotalBytes: number;
  readonly spillThresholdBytes: number;
  readonly canSpill: boolean;
  totalInMemoryBytes: number;
  totalBufferedBytes: number;
}

type SerializedSpillChange =
  | ["i", number, RowData]
  | ["d", number, RowData | null, RowData | null]
  | ["u", number, RowData | null, RowData | null, RowData, string[]]
  | ["t", number[], boolean, boolean];

interface SerializedSpillTx {
  x: number;
  l: string;
  t: string;
  c: SerializedSpillChange[];
}

/**
 * Table- & predicate-filtered, memory-bounded WAL buffer for an in-flight snapshot initialization:
 * - Drops all WAL changes to unrelated tables in `O(1)` (`0` bytes allocated).
 * - Soundly drops `insert` / `delete(oldRow)` / `update(oldRow, 0 toast)` changes rejected by
 *   pushed-down base-table `WHERE` predicates (`0` bytes buffered for other tenants on the same table).
 * - Keeps a tiny hot window in V8 memory and spills larger streams into `SqliteIvmStateStore`
 *   (`ivm_inflight_wal`), replaying in `128`-tx pages so V8 heap stays `O(1)`.
 * - Enforces per-buffer and manager-wide hard caps (`SnapshotWalBufferOverflowError` -> HTTP 503),
 *   immediately freeing buffered storage if a stalled snapshot falls too far behind replication.
 */
export class BoundedSnapshotWalBuffer {
  public readonly bufId: number;
  private readonly coordinator: WalBufferCoordinator;
  private readonly relevantTables: Set<string>;
  private readonly pushdowns?: ReadonlyMap<string, TablePushdownPredicate>;
  private readonly params: readonly unknown[];
  private readonly onExcludeTable?: (
    buf: BoundedSnapshotWalBuffer,
    tableKey: string
  ) => void;
  private readonly onUnregister?: (buf: BoundedSnapshotWalBuffer) => void;
  private readonly gateCacheByRelRef = new WeakMap<
    RelationInfo,
    CompiledRowGate | null
  >();

  private inMemory: Array<{ tx: CommittedTransaction; bytes: number }> = [];
  private inMemoryBytes = 0;
  public totalBufferedBytes = 0;
  private bufferedTxCount = 0;
  private maxSeenLsn = 0n;
  private spilled = false;
  private nextSeq = 0;
  private overflowError: SnapshotWalBufferOverflowError | null = null;
  private disposed = false;

  private readonly relTable: RelationInfo[] = [];
  private readonly relIndexByRef = new WeakMap<RelationInfo, number>();
  private readonly relIndexBySig = new Map<string, number>();

  constructor(options: {
    bufId: number;
    coordinator: WalBufferCoordinator;
    relevantTables: Iterable<string>;
    pushdowns?: ReadonlyMap<string, TablePushdownPredicate>;
    params?: readonly unknown[];
    onExcludeTable?: (buf: BoundedSnapshotWalBuffer, tableKey: string) => void;
    onUnregister?: (buf: BoundedSnapshotWalBuffer) => void;
  }) {
    this.bufId = options.bufId;
    this.coordinator = options.coordinator;
    this.relevantTables = new Set(options.relevantTables);
    this.pushdowns = options.pushdowns;
    this.params = options.params ?? [];
    this.onExcludeTable = options.onExcludeTable;
    this.onUnregister = options.onUnregister;
  }

  public getRelevantTables(): ReadonlySet<string> {
    return this.relevantTables;
  }

  public getMaxSeenLsn(): bigint {
    return this.maxSeenLsn;
  }

  public noteSeenLsn(lsn: bigint): void {
    if (lsn > this.maxSeenLsn) {
      this.maxSeenLsn = lsn;
    }
  }

  public isOverflowed(): boolean {
    return this.overflowError !== null;
  }

  public getInMemoryBytes(): number {
    return this.inMemoryBytes;
  }

  public hasEntries(): boolean {
    return this.bufferedTxCount > 0;
  }

  public excludeTables(tables: Iterable<string>): void {
    for (const t of tables) {
      if (this.relevantTables.delete(t)) {
        this.onExcludeTable?.(this, t);
      }
    }
  }

  public throwIfOverflowed(): void {
    if (this.overflowError) {
      throw this.overflowError;
    }
  }

  public seedFrom(source: BoundedSnapshotWalBuffer): void {
    source.throwIfOverflowed();
    if (source.maxSeenLsn > this.maxSeenLsn) {
      this.maxSeenLsn = source.maxSeenLsn;
    }
    source.forEachTransaction((tx) => {
      this.push(tx);
    });
    this.throwIfOverflowed();
  }

  public push(
    tx: CommittedTransaction,
    coercedCache?: WeakMap<WalChange, PreCoercedChangeCache>
  ): void {
    if (tx.lsn > this.maxSeenLsn) {
      this.maxSeenLsn = tx.lsn;
    }
    if (
      this.overflowError !== null ||
      this.disposed ||
      this.relevantTables.size === 0 ||
      tx.changes.length === 0
    ) {
      return;
    }

    const filteredTx = this.filterTransaction(tx, coercedCache);
    if (!filteredTx) return;

    const estBytes = estimateFilteredTxBytes(filteredTx);
    const maxBufferBytes = this.coordinator.maxBufferBytes;
    const maxTotalBytes = this.coordinator.maxTotalBytes;

    if (this.totalBufferedBytes + estBytes > maxBufferBytes) {
      this.triggerOverflow(
        `Live query snapshot pending WAL buffer exceeded maxSnapshotWalBufferBytes (${maxBufferBytes} bytes)`
      );
      return;
    }

    while (this.coordinator.totalBufferedBytes + estBytes > maxTotalBytes) {
      let largestVictim: BoundedSnapshotWalBuffer | null = null;
      for (const cand of this.coordinator.activeBuffers.values()) {
        if (cand === this || cand.overflowError !== null || cand.disposed) {
          continue;
        }
        if (
          cand.totalBufferedBytes > this.totalBufferedBytes + estBytes &&
          (!largestVictim ||
            cand.totalBufferedBytes > largestVictim.totalBufferedBytes)
        ) {
          largestVictim = cand;
        }
      }
      if (!largestVictim) break;
      largestVictim.triggerOverflow(
        `Live query snapshot pending WAL buffer evicted to stay within maxTotalSnapshotWalBufferBytes (${maxTotalBytes} bytes)`
      );
    }

    if (this.coordinator.totalBufferedBytes + estBytes > maxTotalBytes) {
      this.triggerOverflow(
        `Live query snapshot pending WAL buffer exceeded maxTotalSnapshotWalBufferBytes (${maxTotalBytes} bytes)`
      );
      return;
    }

    const shouldSpill =
      this.coordinator.canSpill &&
      (this.spilled ||
        this.inMemoryBytes + estBytes > this.coordinator.spillThresholdBytes ||
        (this.coordinator.ivmStore.isPersistentDisk() &&
          this.coordinator.totalInMemoryBytes + estBytes >
            GLOBAL_IN_MEMORY_WAL_SPILL_CAP_BYTES));

    if (shouldSpill) {
      if (!this.spilled && !this.flushInMemoryToStore()) {
        return;
      }
      const payload = this.encodeTxForSpill(filteredTx);
      const payloadBytes = Buffer.byteLength(payload, "utf8");
      if (
        this.totalBufferedBytes + payloadBytes > maxBufferBytes ||
        this.coordinator.totalBufferedBytes + payloadBytes > maxTotalBytes
      ) {
        this.triggerOverflow(
          `Live query snapshot pending WAL buffer exceeded maxSnapshotWalBufferBytes (${maxBufferBytes} bytes)`
        );
        return;
      }
      try {
        this.coordinator.ivmStore.appendInflightWal(
          this.bufId,
          ++this.nextSeq,
          payload
        );
      } catch (err) {
        this.triggerOverflow(
          `Failed to spill snapshot pending WAL to SQLite: ${err instanceof Error ? err.message : String(err)}`
        );
        return;
      }
      this.totalBufferedBytes += payloadBytes;
      this.coordinator.totalBufferedBytes += payloadBytes;
      this.bufferedTxCount++;
      return;
    }

    this.inMemory.push({ tx: filteredTx, bytes: estBytes });
    this.inMemoryBytes += estBytes;
    this.totalBufferedBytes += estBytes;
    this.coordinator.totalInMemoryBytes += estBytes;
    this.coordinator.totalBufferedBytes += estBytes;
    this.bufferedTxCount++;
  }

  public forEachTransaction(fn: (tx: CommittedTransaction) => void): void {
    this.throwIfOverflowed();
    if (this.bufferedTxCount === 0) return;

    if (!this.spilled) {
      for (let i = 0; i < this.inMemory.length; i++) {
        fn(this.inMemory[i]!.tx);
      }
      return;
    }

    let cursorSeq = 0;
    while (true) {
      const page = this.coordinator.ivmStore.readInflightWalPage(
        this.bufId,
        cursorSeq,
        INFLIGHT_WAL_REPLAY_PAGE_SIZE
      );
      if (page.length === 0) break;
      for (let i = 0; i < page.length; i++) {
        const row = page[i]!;
        cursorSeq = row.seq;
        fn(this.decodeTxFromSpill(row.payload));
      }
      if (page.length < INFLIGHT_WAL_REPLAY_PAGE_SIZE) break;
    }
  }

  public triggerOverflow(message: string): void {
    if (!this.overflowError) {
      this.overflowError = new SnapshotWalBufferOverflowError(message);
    }
    this.onUnregister?.(this);
    this.releaseStorage();
  }

  public dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.onUnregister?.(this);
    this.coordinator.activeBuffers.delete(this.bufId);
    this.releaseStorage();
  }

  private releaseStorage(): void {
    if (this.inMemoryBytes > 0) {
      this.coordinator.totalInMemoryBytes = Math.max(
        0,
        this.coordinator.totalInMemoryBytes - this.inMemoryBytes
      );
      this.inMemoryBytes = 0;
    }
    if (this.totalBufferedBytes > 0) {
      this.coordinator.totalBufferedBytes = Math.max(
        0,
        this.coordinator.totalBufferedBytes - this.totalBufferedBytes
      );
      this.totalBufferedBytes = 0;
    }
    this.inMemory.length = 0;
    this.bufferedTxCount = 0;
    this.relTable.length = 0;
    this.relIndexBySig.clear();
    if (this.spilled) {
      this.spilled = false;
      try {
        this.coordinator.ivmStore.clearInflightWal(this.bufId);
      } catch {
        // Ignore secondary cleanup error if store is already closed
      }
    }
  }

  private flushInMemoryToStore(): boolean {
    const entries: Array<{ seq: number; payload: string }> = [];
    let diskBytes = 0;
    for (let i = 0; i < this.inMemory.length; i++) {
      const payload = this.encodeTxForSpill(this.inMemory[i]!.tx);
      diskBytes += Buffer.byteLength(payload, "utf8");
      entries.push({ seq: ++this.nextSeq, payload });
    }
    const deltaTotal = diskBytes - this.inMemoryBytes;
    if (
      this.totalBufferedBytes + deltaTotal > this.coordinator.maxBufferBytes ||
      this.coordinator.totalBufferedBytes + deltaTotal >
        this.coordinator.maxTotalBytes
    ) {
      this.triggerOverflow(
        `Live query snapshot pending WAL buffer exceeded maxSnapshotWalBufferBytes (${this.coordinator.maxBufferBytes} bytes)`
      );
      return false;
    }
    try {
      if (entries.length > 0) {
        this.coordinator.ivmStore.appendInflightWalBatch(this.bufId, entries);
      }
    } catch (err) {
      this.triggerOverflow(
        `Failed to spill snapshot pending WAL to SQLite: ${err instanceof Error ? err.message : String(err)}`
      );
      return false;
    }
    this.coordinator.totalInMemoryBytes = Math.max(
      0,
      this.coordinator.totalInMemoryBytes - this.inMemoryBytes
    );
    this.coordinator.totalBufferedBytes = Math.max(
      0,
      this.coordinator.totalBufferedBytes + deltaTotal
    );
    this.totalBufferedBytes = Math.max(0, this.totalBufferedBytes + deltaTotal);
    this.inMemoryBytes = 0;
    this.inMemory.length = 0;
    this.spilled = true;
    return true;
  }

  private getRowGate(
    tableKey: string,
    relation: RelationInfo
  ): CompiledRowGate | null {
    if (!this.pushdowns) return null;
    if (this.gateCacheByRelRef.has(relation)) {
      return this.gateCacheByRelRef.get(relation) ?? null;
    }
    const pushdown = this.pushdowns.get(tableKey);
    let gate: CompiledRowGate | null = null;
    if (pushdown && pushdown.astConjuncts.length > 0) {
      try {
        gate = compileTableRowGate(pushdown, relation, this.params);
      } catch {
        gate = null;
      }
    }
    this.gateCacheByRelRef.set(relation, gate);
    return gate;
  }

  private safeEvalGate(gate: CompiledRowGate, row: RowData): boolean {
    try {
      return gate(row);
    } catch {
      return true;
    }
  }

  private filterTransaction(
    tx: CommittedTransaction,
    coercedCache?: WeakMap<WalChange, PreCoercedChangeCache>
  ): CommittedTransaction | null {
    let hasTableMatch = false;
    for (let i = 0; i < tx.changes.length; i++) {
      const c = tx.changes[i]!;
      if (c.kind === "truncate") {
        for (let j = 0; j < c.relations.length; j++) {
          const r = c.relations[j]!;
          if (this.relevantTables.has(`${r.schema}.${r.table}`)) {
            hasTableMatch = true;
            break;
          }
        }
      } else if (
        this.relevantTables.has(`${c.relation.schema}.${c.relation.table}`)
      ) {
        hasTableMatch = true;
      }
      if (hasTableMatch) break;
    }
    if (!hasTableMatch) return null;

    const filteredChanges: WalChange[] = [];
    let sawAcceptedOnTable: Set<string> | null = null;

    for (let i = 0; i < tx.changes.length; i++) {
      const c = tx.changes[i]!;
      if (c.kind === "truncate") {
        const matchingRels = c.relations.filter((r) =>
          this.relevantTables.has(`${r.schema}.${r.table}`)
        );
        if (matchingRels.length === 0) continue;
        if (!sawAcceptedOnTable) sawAcceptedOnTable = new Set();
        for (const r of matchingRels) {
          sawAcceptedOnTable.add(`${r.schema}.${r.table}`);
        }
        filteredChanges.push(
          matchingRels.length === c.relations.length
            ? c
            : { ...c, relations: matchingRels }
        );
        continue;
      }

      const tKey = `${c.relation.schema}.${c.relation.table}`;
      if (!this.relevantTables.has(tKey)) continue;

      const gate = this.getRowGate(tKey, c.relation);
      if (gate !== null) {
        if (c.kind === "insert") {
          const cache = getOrCreateCoercedCacheEntry(coercedCache, c);
          const coercedNew = getCoercedNewRow(c, c.relation, cache);
          if (!this.safeEvalGate(gate, coercedNew)) continue;
        } else if (!sawAcceptedOnTable?.has(tKey)) {
          if (c.kind === "delete" && c.oldRow) {
            const cache = getOrCreateCoercedCacheEntry(coercedCache, c);
            const coercedOld = getCoercedOldRow(c, c.relation, cache)!;
            if (!this.safeEvalGate(gate, coercedOld)) continue;
          } else if (
            c.kind === "update" &&
            c.oldRow &&
            c.unchangedToastColumns.size === 0
          ) {
            const cache = getOrCreateCoercedCacheEntry(coercedCache, c);
            const coercedOld = getCoercedOldRow(c, c.relation, cache)!;
            const coercedNew = getCoercedNewRow(c, c.relation, cache);
            if (
              !this.safeEvalGate(gate, coercedOld) &&
              !this.safeEvalGate(gate, coercedNew)
            ) {
              continue;
            }
          }
        }
      }

      if (!sawAcceptedOnTable) sawAcceptedOnTable = new Set();
      sawAcceptedOnTable.add(tKey);
      filteredChanges.push(c);
    }

    if (filteredChanges.length === 0) return null;
    if (filteredChanges.length === tx.changes.length) return tx;
    return {
      xid: tx.xid,
      lsn: tx.lsn,
      commitTimestampUs: tx.commitTimestampUs,
      changes: filteredChanges,
    };
  }

  private internRelation(rel: RelationInfo): number {
    const byRef = this.relIndexByRef.get(rel);
    if (byRef !== undefined) return byRef;
    let sig = `${rel.oid}:${rel.schema}.${rel.table}:${rel.replicaIdentity}:`;
    for (let i = 0; i < rel.columns.length; i++) {
      const col = rel.columns[i]!;
      sig += `${col.name}:${col.typeOid}:${col.isKey ? 1 : 0};`;
    }
    const bySig = this.relIndexBySig.get(sig);
    if (bySig !== undefined) {
      this.relIndexByRef.set(rel, bySig);
      return bySig;
    }
    const idx = this.relTable.length;
    this.relTable.push(rel);
    this.relIndexByRef.set(rel, idx);
    this.relIndexBySig.set(sig, idx);
    return idx;
  }

  private encodeTxForSpill(tx: CommittedTransaction): string {
    const encodedChanges: SerializedSpillChange[] = new Array(
      tx.changes.length
    );
    for (let i = 0; i < tx.changes.length; i++) {
      const c = tx.changes[i]!;
      if (c.kind === "insert") {
        encodedChanges[i] = ["i", this.internRelation(c.relation), c.newRow];
      } else if (c.kind === "delete") {
        encodedChanges[i] = [
          "d",
          this.internRelation(c.relation),
          c.oldRow,
          c.keyRow,
        ];
      } else if (c.kind === "update") {
        encodedChanges[i] = [
          "u",
          this.internRelation(c.relation),
          c.oldRow,
          c.keyRow,
          c.newRow,
          [...c.unchangedToastColumns],
        ];
      } else {
        encodedChanges[i] = [
          "t",
          c.relations.map((r) => this.internRelation(r)),
          c.cascade,
          c.restartIdentity,
        ];
      }
    }
    const payload: SerializedSpillTx = {
      x: tx.xid,
      l: tx.lsn.toString(10),
      t: tx.commitTimestampUs.toString(10),
      c: encodedChanges,
    };
    return encodeIvmValue(payload);
  }

  private decodeTxFromSpill(json: string): CommittedTransaction {
    const parsed = decodeIvmValue<SerializedSpillTx>(json);
    const changes: WalChange[] = new Array(parsed.c.length);
    for (let i = 0; i < parsed.c.length; i++) {
      const item = parsed.c[i]!;
      if (item[0] === "i") {
        changes[i] = {
          kind: "insert",
          relation: this.relTable[item[1]]!,
          newRow: item[2],
        };
      } else if (item[0] === "d") {
        changes[i] = {
          kind: "delete",
          relation: this.relTable[item[1]]!,
          oldRow: item[2],
          keyRow: item[3],
        };
      } else if (item[0] === "u") {
        changes[i] = {
          kind: "update",
          relation: this.relTable[item[1]]!,
          oldRow: item[2],
          keyRow: item[3],
          newRow: item[4],
          unchangedToastColumns: new Set(item[5]),
        };
      } else {
        changes[i] = {
          kind: "truncate",
          relations: item[1].map((idx) => this.relTable[idx]!),
          cascade: item[2],
          restartIdentity: item[3],
        };
      }
    }
    return {
      xid: parsed.x,
      lsn: BigInt(parsed.l),
      commitTimestampUs: BigInt(parsed.t),
      changes,
    };
  }
}
