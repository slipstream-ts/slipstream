/**
 * WAL intake: what is kept of a transaction while it is still arriving (#98).
 *
 * Postgres sends a transaction only after its commit, in one piece, and the
 * assembler used to keep every change of it in memory until the commit message.
 * One bulk write larger than the heap ended the process, and Postgres sent the
 * same transaction again after every restart.
 *
 * The intake is handed each change as it is decoded and decides at once:
 *
 *  1. A change nothing reads is let go. The engine is asked with the same routing
 *     it uses when a commit is applied (`LiveQueryManager.wantsChange`), so what
 *     is let go is exactly what applying it would have ignored. Memory for a
 *     transaction nobody wants does not grow with its size.
 *  2. Changes that are wanted are kept in memory up to a budget and applied at
 *     the commit as one transaction, as before.
 *  3. Past the budget nothing more is kept. At the commit the queries and shapes
 *     that wanted a change of this transaction are dropped (`409 must-refetch`:
 *     the client loads them again from Postgres, where the transaction already
 *     is), and everything else carries on.
 *
 * In no case does the process end, and the replication position always moves
 * past the transaction, so it is not sent again. Clients still see a commit as a
 * whole or not at all: a query either gets all of the changes it wants in one
 * apply, or is dropped.
 *
 * A query that starts to exist while a transaction is arriving must not be handed
 * its second half only. The engine tracks the tables on which the transaction has
 * let changes go and refuses such a newcomer until the commit (503, retried).
 */
import os from "node:os";
import v8 from "node:v8";
import type {
  TransactionChangeSink,
  UnreadableValue,
} from "../pg/ingestor.ts";
import type {
  CommittedTransaction,
  RelationInfo,
  RowData,
  WalChange,
} from "../types.ts";

/** The part of `LiveQueryManager` the intake uses. */
export interface WalIntakeConsumer {
  beginTransactionIntake(): void;
  abandonTransactionIntake(): void;
  wantsRelation(rel: RelationInfo): boolean;
  wantsChange(change: WalChange): boolean;
  noteIntakeOverflow(): void;
  /** A change to this table arrived that could not be decoded. */
  noteUnreadableChange(rel: RelationInfo): void;
  /** Applies the kept changes; returns how many queries it had to drop. */
  commitTransactionIntake(tx: CommittedTransaction): number;
}

/** What happened to the changes of one transaction. */
export interface WalIntakeStats {
  xid: number;
  /** Changes received, including those skipped before decoding. */
  received: number;
  /** Changes nothing wanted. */
  unwanted: number;
  /** Changes kept and applied. */
  applied: number;
  /** Estimated bytes of the kept changes at their peak. */
  keptBytes: number;
  /** True when more was wanted than the budget holds. */
  overflowed: boolean;
  /** Wanted changes that were let go after the budget was used up. */
  wantedButLost: number;
  /** Queries and shapes dropped because of it. */
  queriesDropped: number;
  /**
   * Changes that could not be decoded because of one value: larger than the
   * budget, or than the runtime can hold as a string (#308).
   */
  unreadable: number;
  /** The first few of those values. */
  unreadableValues: Array<{ table: string; column: string | null; bytes: number }>;
}

export interface WalIntakeOptions {
  consumer: WalIntakeConsumer;
  /**
   * Estimated bytes of one transaction's changes kept in memory. Default
   * `defaultTxMemoryBytes` of the heap limit.
   */
  maxMemoryBytes?: number;
  /**
   * Called after a transaction that was large (see `reportChanges`), that
   * overflowed the budget or that had a change with an unreadable value has
   * been applied.
   */
  onLargeTransaction?: (stats: WalIntakeStats) => void;
  /** A transaction with at least this many changes is reported. Default 100,000. */
  reportChanges?: number;
}

/**
 * Default memory budget for the given old-space limit: an eighth of it, between
 * 8 MiB and 512 MiB.
 *
 * While a transaction is applied, the kept changes, their coerced copies, the
 * netted rows and the encoded log entries exist side by side. Measured on Node 24
 * with one to eight shapes reading every row: applying a transaction whose kept
 * changes are estimated at a quarter of the old space still works, at 0.3 of it
 * the process runs out of heap (old space of 96, 128 and 256 MiB). An eighth
 * leaves that margin twice, for everything else the server holds at the time.
 */
export function defaultTxMemoryBytes(oldSpaceLimitBytes: number): number {
  const MiB = 1024 * 1024;
  if (!Number.isFinite(oldSpaceLimitBytes) || oldSpaceLimitBytes <= 0) return 64 * MiB;
  return Math.min(512 * MiB, Math.max(8 * MiB, Math.floor(oldSpaceLimitBytes / 8)));
}

/**
 * What V8 adds to the old-space limit in `heap_size_limit` for the young
 * generation on Node 24 (three semi-spaces of 64 MiB). `--max-old-space-size=256`
 * reports a limit of 448 MiB, but long-lived data runs out at 256.
 */
const YOUNG_GENERATION_RESERVE_BYTES = 192 * 1024 * 1024;

/**
 * The memory long-lived JavaScript data of this process may grow to: V8's heap
 * limit without its young-generation reserve on Node (at least half of the limit,
 * where a runtime reserves less), capped by the memory of the machine or
 * container. Bun reports no heap limit of its own, so half of the machine or
 * container memory stands in for it.
 */
export function processHeapLimitBytes(): number {
  let machine = os.totalmem();
  const constrained =
    typeof process.constrainedMemory === "function"
      ? process.constrainedMemory()
      : 0;
  if (constrained > 0 && constrained < machine) machine = constrained;
  if (typeof process.versions.bun === "string") return Math.floor(machine / 2);
  const limit = v8.getHeapStatistics().heap_size_limit;
  if (!(limit > 0)) return machine;
  const oldSpace = Math.max(limit - YOUNG_GENERATION_RESERVE_BYTES, Math.floor(limit / 2));
  return Math.min(oldSpace, machine);
}

/**
 * Rough heap size of one decoded change: the row values are strings decoded from
 * `wireBytes` of pgoutput text, and each costs a string header and a property slot
 * on top. Measured on Node 24 for inserts: 354 bytes for 4 columns with 191 wire
 * bytes (this gives 469), 490 for 12 short columns with 149 (683), 1,290 for 6
 * columns with 1,064 (1,406). So it leans a little high.
 */
export function estimateChangeBytes(change: WalChange, wireBytes: number): number {
  if (change.kind === "truncate") return 200;
  let cells = change.relation.columns.length;
  if (change.kind === "update" && change.oldRow) cells *= 2;
  if (wireBytes > 0) return wireBytes + cells * 32 + 150;
  // Not decoded from a wire message (tests, other transports): count the text.
  let chars = 0;
  const add = (row: RowData | null | undefined): void => {
    if (!row) return;
    for (const key in row) {
      const value = row[key];
      if (typeof value === "string") chars += value.length;
    }
  };
  if (change.kind !== "delete") add(change.newRow);
  if (change.kind !== "insert") {
    add(change.oldRow);
    add(change.keyRow);
  }
  return chars + cells * 32 + 150;
}

interface IntakeTx {
  xid: number;
  received: number;
  unwanted: number;
  wantedButLost: number;
  overflowed: boolean;
  kept: WalChange[];
  keptBytes: number;
  peakBytes: number;
  unreadable: number;
  unreadableValues: WalIntakeStats["unreadableValues"];
}

export class WalIntake {
  private readonly consumer: WalIntakeConsumer;
  private readonly maxMemoryBytes: number;
  private readonly reportChanges: number;
  private readonly onLargeTransaction?: (stats: WalIntakeStats) => void;
  private current: IntakeTx | null = null;
  private readonly sink: TransactionChangeSink;

  /** Stats of the transaction applied last (for tests and logs). */
  lastStats: WalIntakeStats | null = null;

  constructor(options: WalIntakeOptions) {
    this.consumer = options.consumer;
    this.maxMemoryBytes = Math.max(
      1,
      Math.floor(options.maxMemoryBytes ?? defaultTxMemoryBytes(0))
    );
    this.reportChanges = Math.max(1, Math.floor(options.reportChanges ?? 100_000));
    this.onLargeTransaction = options.onLargeTransaction;
    this.sink = {
      wantsRelation: (rel) => this.wantsRelation(rel),
      push: (change, wireBytes) => this.push(change, wireBytes),
      // A change with a value larger than the whole budget could never be kept,
      // so it is not decoded either: decoding costs several times its size.
      maxValueBytes: this.maxMemoryBytes,
      unreadable: (rel, value) => this.unreadable(rel, value),
    };
  }

  /**
   * A transaction starts to arrive (`AssemblerCallbacks.onBegin`). Whatever was
   * kept of a transaction whose commit never came is forgotten first: Postgres
   * sends all of it again.
   */
  begin(xid: number): TransactionChangeSink {
    this.current = {
      xid,
      received: 0,
      unwanted: 0,
      wantedButLost: 0,
      overflowed: false,
      kept: [],
      keptBytes: 0,
      peakBytes: 0,
      unreadable: 0,
      unreadableValues: [],
    };
    this.consumer.beginTransactionIntake();
    return this.sink;
  }

  /**
   * The stream ended, or failed, before the commit of the transaction that was
   * arriving. Safe to call at any time.
   */
  discard(): void {
    this.current = null;
    this.consumer.abandonTransactionIntake();
  }

  /** True while a transaction is arriving. */
  hasOpenTransaction(): boolean {
    return this.current !== null;
  }

  private wantsRelation(rel: RelationInfo): boolean {
    if (this.consumer.wantsRelation(rel)) return true;
    const cur = this.current;
    if (cur) {
      cur.received++;
      cur.unwanted++;
    }
    return false;
  }

  private push(change: WalChange, wireBytes: number): void {
    const cur = this.current;
    if (!cur) return;
    cur.received++;

    if (!this.consumer.wantsChange(change)) {
      cur.unwanted++;
      return;
    }
    if (cur.overflowed) {
      // A TRUNCATE names tables, not rows: it is small, and applying it is how
      // the queries on those tables learn of it, so it is kept regardless.
      if (change.kind === "truncate") cur.kept.push(change);
      else cur.wantedButLost++;
      return;
    }

    const cost = estimateChangeBytes(change, wireBytes);
    if (cur.keptBytes + cost > this.maxMemoryBytes && change.kind !== "truncate") {
      this.overflow(cur);
      cur.wantedButLost++;
      return;
    }
    cur.kept.push(change);
    cur.keptBytes += cost;
    if (cur.keptBytes > cur.peakBytes) cur.peakBytes = cur.keptBytes;
  }

  /**
   * A change whose row could not be decoded (`TransactionChangeSink.unreadable`).
   * Nothing is known of it but its table, so nobody can be asked whether they
   * want it: everything that reads the table is given up at the commit, and the
   * stream moves on. The rest of the transaction is not affected.
   */
  private unreadable(rel: RelationInfo, value: UnreadableValue): void {
    const cur = this.current;
    if (!cur) return;
    cur.received++;
    cur.unreadable++;
    if (cur.unreadableValues.length < 5) {
      cur.unreadableValues.push({
        table: `${rel.schema}.${rel.table}`,
        column: value.column,
        bytes: value.bytes,
      });
    }
    this.consumer.noteUnreadableChange(rel);
  }

  private overflow(cur: IntakeTx): void {
    cur.overflowed = true;
    const truncates: WalChange[] = [];
    for (const change of cur.kept) {
      if (change.kind === "truncate") truncates.push(change);
    }
    cur.wantedButLost += cur.kept.length - truncates.length;
    cur.kept = truncates;
    cur.keptBytes = 0;
    this.consumer.noteIntakeOverflow();
  }

  /**
   * The commit of the transaction that was arriving
   * (`AssemblerCallbacks.onTransaction`): applies what was kept. A transaction
   * that did not come through `begin` is applied as it is.
   */
  commit(tx: CommittedTransaction): void {
    const cur = this.current;
    this.current = null;
    if (!cur) {
      this.consumer.beginTransactionIntake();
      this.consumer.commitTransactionIntake(tx);
      return;
    }
    const kept = cur.kept;
    const full: CommittedTransaction =
      tx.changes.length === 0 ? { ...tx, changes: kept } : { ...tx, changes: tx.changes.concat(kept) };
    const stats: WalIntakeStats = {
      xid: tx.xid,
      received: cur.received,
      unwanted: cur.unwanted,
      applied: full.changes.length,
      keptBytes: cur.peakBytes,
      overflowed: cur.overflowed,
      wantedButLost: cur.wantedButLost,
      queriesDropped: 0,
      unreadable: cur.unreadable,
      unreadableValues: cur.unreadableValues,
    };
    stats.queriesDropped = this.consumer.commitTransactionIntake(full);
    this.lastStats = stats;
    if (
      this.onLargeTransaction &&
      (stats.overflowed ||
        stats.unreadable > 0 ||
        stats.received >= this.reportChanges)
    ) {
      this.onLargeTransaction(stats);
    }
  }
}
