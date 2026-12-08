/**
 * One live join shape.
 *
 * The result rows are kept in an ordinary `ShapeInstance` over a virtual relation whose columns are
 * the query's output columns. That gives the join the same log, offsets, chunking, long-poll and
 * SSE behaviour as any other shape, so the official client reads it unchanged.
 *
 * Maintenance never evaluates SQL in this process. A change to a joined table is turned into:
 *   1. the root rows it can affect (the changed root row itself, or the roots a changed row of
 *      another table is joined to, found by a probe query),
 *   2. one re-query of the join for exactly those roots,
 *   3. a diff of the fresh rows against the stored rows, appended to the log.
 * Postgres evaluates every condition, so the result cannot drift from what Postgres would return.
 */

import { buildRowKey } from "../engine/key.ts";
import { ShapeInstance } from "../engine/shape-instance.ts";
import { normalizeWireValue } from "../pg/oids.ts";
import { isVisibleInSnapshot } from "../pg/xid.ts";
import type { ShapeLogStore } from "../storage/interface.ts";
import type {
  CommittedTransaction,
  PgSnapshot,
  ReplicaMode,
  RowData,
  ShapeDefinition,
  WalChange,
} from "../types.ts";
import {
  decodeKeyTuple,
  encodeKeyTuple,
  type BoundAlias,
  type JoinPlan,
} from "./plan.ts";
import { isPermanentQueryError, type JoinQueryRunner } from "./runner.ts";
import { JoinQueryError } from "./sql.ts";

type DmlChange = Exclude<WalChange, { kind: "truncate" }>;

interface DirtyMarks {
  /** Root rows to recompute, as encoded primary key tuples. */
  roots: Set<string>;
  /** Per joined table: distinct versions of the columns its ON condition reads. */
  probes: Map<number, Map<string, Array<string | null>>>;
}

interface TxLabel {
  xid: number;
  lsn: bigint;
  commitTimestampUs: bigint;
}

function emptyMarks(): DirtyMarks {
  return { roots: new Set(), probes: new Map() };
}

function marksAreEmpty(marks: DirtyMarks): boolean {
  return marks.roots.size === 0 && marks.probes.size === 0;
}

function mergeMarks(into: DirtyMarks, from: DirtyMarks): void {
  for (const root of from.roots) into.roots.add(root);
  for (const [aliasIndex, versions] of from.probes) {
    let target = into.probes.get(aliasIndex);
    if (!target) {
      target = new Map();
      into.probes.set(aliasIndex, target);
    }
    for (const [key, version] of versions) target.set(key, version);
  }
}

function cellText(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  return typeof value === "string" ? value : String(value);
}

export interface JoinShapeHost {
  runner: JoinQueryRunner;
  store: ShapeLogStore;
  snapshotBatchSize: number;
  chunkBytesThreshold?: number;
  stackId?: string;
  autoCompactThreshold: number;
  autoCompactKeepTail: number;
  /** First pause before a failed refresh is tried again. It doubles with each attempt. */
  retryDelayMs: number;
  /** A shape whose result grows past this many rows is refused or given up. 0 means no limit. */
  maxRows: number;
  /** LSN of the newest transaction the manager has routed. */
  latestTransactionLsn(): bigint;
  /** Called when the shape can no longer be maintained. The host invalidates it. */
  fail(shape: JoinShape, error: Error): void;
}

/** The shape was invalidated while its first snapshot was running. Creating it again is safe. */
export class JoinShapeInterrupted extends Error {
  constructor() {
    super("The join shape was invalidated while its first snapshot was running");
    this.name = "JoinShapeInterrupted";
  }
}

export interface JoinShapeSource {
  sql: string;
  params: Record<string, unknown> | undefined;
}

export class JoinShape {
  readonly plan: JoinPlan;
  readonly replica: ReplicaMode;
  readonly handle: string;
  readonly registryKey: string;
  readonly instance: ShapeInstance;
  readonly definition: ShapeDefinition;
  /** The request that created the shape, kept so it can be rebuilt after an invalidation. */
  readonly source: JoinShapeSource;

  private readonly host: JoinShapeHost;
  /** Root key -> row keys currently stored for that root. */
  private readonly rowsByRoot = new Map<string, Set<string>>();
  private rowCount = 0;

  private initialSnapshot: PgSnapshot | null = null;
  private preInit: Array<{ label: TxLabel; marks: DirtyMarks }> = [];
  private dirty: DirtyMarks = emptyMarks();
  private dirtyLabel: TxLabel | null = null;
  private draining = false;
  private settled = 0n;
  private readonly settleWaiters: Array<{
    lsn: bigint;
    resolve: () => void;
    reject: (err: Error) => void;
  }> = [];
  private syntheticXid = 0;

  constructor(options: {
    plan: JoinPlan;
    replica: ReplicaMode;
    handle: string;
    host: JoinShapeHost;
    source: JoinShapeSource;
  }) {
    this.source = options.source;
    this.plan = options.plan;
    this.replica = options.replica;
    this.handle = options.handle;
    this.host = options.host;
    this.registryKey = joinRegistryKey(options.plan.virtualTable, options.replica);
    this.definition = {
      schema: options.plan.virtualRelation.schema,
      table: options.plan.virtualRelation.table,
      replica: options.replica,
    };
    this.instance = new ShapeInstance({
      handle: options.handle,
      shapeKey: this.registryKey,
      definition: this.definition,
      store: options.host.store,
      chunkBytesThreshold: options.host.chunkBytesThreshold,
      stackId: options.host.stackId,
      whereFilter: null,
    });
  }

  get isInvalidated(): boolean {
    return this.instance.isInvalidated;
  }

  get isInitialized(): boolean {
    return this.initialSnapshot !== null;
  }

  get liveRowCount(): number {
    return this.rowCount;
  }

  /** LSN up to which every committed transaction is reflected in the stored rows. */
  get settledLsn(): bigint {
    return this.settled;
  }

  get isBusy(): boolean {
    return !this.isInitialized || this.draining || !marksAreEmpty(this.dirty);
  }

  /** The rows the shape holds right now, read from the stored row state. For tests and tooling. */
  currentRows(): RowData[] {
    const rows: RowData[] = [];
    for (const keys of this.rowsByRoot.values()) {
      for (const key of keys) {
        const row = this.host.store.getRowState(this.handle, key);
        if (row) rows.push(row);
      }
    }
    return rows;
  }

  private toOutputRow(raw: Record<string, string | null>): RowData {
    return this.plan.outputRow(raw, normalizeWireValue);
  }

  private trackRow(rootKey: string, rowKey: string): void {
    let keys = this.rowsByRoot.get(rootKey);
    if (!keys) {
      keys = new Set();
      this.rowsByRoot.set(rootKey, keys);
    }
    if (!keys.has(rowKey)) {
      keys.add(rowKey);
      this.rowCount++;
    }
  }

  private untrackRow(rootKey: string, rowKey: string): void {
    const keys = this.rowsByRoot.get(rootKey);
    if (!keys || !keys.delete(rowKey)) return;
    this.rowCount--;
    if (keys.size === 0) this.rowsByRoot.delete(rootKey);
  }

  /** Runs the full query once and seeds the log. Changes noted meanwhile are applied afterwards. */
  async initialize(): Promise<void> {
    const relation = this.plan.virtualRelation;
    let snapshot: PgSnapshot | null = null;

    await this.host.runner.read(async (session) => {
      snapshot = session.pgSnapshot;
      this.instance.beginSnapshotStream({
        relation,
        lsn: session.lsn,
        pgSnapshot: session.pgSnapshot,
      });
      await session.queryBatches(
        this.plan.fullStatement(),
        this.host.snapshotBatchSize,
        (rawRows) => {
          if (this.isInvalidated) throw new JoinShapeInterrupted();
          const rows = rawRows.map((raw) => this.toOutputRow(raw));
          for (const row of rows) {
            this.trackRow(this.plan.rootKeyOf(row), buildRowKey(relation, row));
          }
          this.checkSize();
          this.instance.appendSnapshotRowsBatch(rows);
        }
      );
    });

    if (this.isInvalidated) throw new JoinShapeInterrupted();
    this.instance.finalizeSnapshotStream();
    this.initialSnapshot = snapshot!;

    // Transactions the snapshot already contains need no work. The rest are applied now.
    for (const pending of this.preInit) {
      if (this.isInSnapshot(pending.label.xid)) continue;
      mergeMarks(this.dirty, pending.marks);
      this.dirtyLabel = pending.label;
    }
    this.preInit = [];
    if (marksAreEmpty(this.dirty)) {
      this.markSettled();
    } else {
      this.schedule();
    }
  }

  private tooLarge(): never {
    throw new JoinQueryError(
      `The join returns more than ${this.host.maxRows} rows. Narrow it with a WHERE clause or raise the limit`
    );
  }

  private checkSize(): void {
    const max = this.host.maxRows;
    if (max > 0 && this.rowCount > max) this.tooLarge();
  }

  private isInSnapshot(xid: number): boolean {
    return (
      this.initialSnapshot !== null &&
      xid > 0 &&
      isVisibleInSnapshot(xid, this.initialSnapshot)
    );
  }

  /**
   * Records which rows a committed transaction touched. Synchronous: the Postgres work happens
   * later in `drain`, so WAL ingestion is never blocked on a query.
   */
  noteTransaction(tx: CommittedTransaction, changes: DmlChange[]): void {
    if (this.isInvalidated) return;
    if (this.isInitialized && this.isInSnapshot(tx.xid)) return;

    const marks = emptyMarks();
    for (const change of changes) {
      const tableKey = `${change.relation.schema}.${change.relation.table}`;
      for (const alias of this.plan.aliases) {
        if (alias.tableKey === tableKey) {
          this.markChange(alias, change, marks);
        }
      }
    }
    if (marksAreEmpty(marks)) return;

    const label: TxLabel = {
      xid: tx.xid,
      lsn: tx.lsn,
      commitTimestampUs: tx.commitTimestampUs,
    };
    if (!this.isInitialized) {
      this.preInit.push({ label, marks });
      return;
    }
    mergeMarks(this.dirty, marks);
    this.dirtyLabel = label;
    this.schedule();
  }

  private markChange(alias: BoundAlias, change: DmlChange, marks: DirtyMarks): void {
    let oldRow: RowData | null = null;
    let newRow: RowData | null = null;

    if (change.kind === "insert") {
      newRow = change.newRow;
    } else if (change.kind === "delete") {
      oldRow = change.oldRow;
    } else {
      oldRow = change.oldRow;
      newRow = change.newRow;
      if (oldRow && change.unchangedToastColumns.size > 0) {
        newRow = { ...newRow };
        for (const col of change.unchangedToastColumns) {
          if (col in oldRow) newRow[col] = oldRow[col];
        }
      }
    }

    if (change.kind !== "insert" && !oldRow) {
      throw new JoinQueryError(
        `Table "${alias.schema}"."${alias.table}" must have REPLICA IDENTITY FULL for join shapes: ` +
          `an update or delete arrived without the previous row`
      );
    }

    if (oldRow && newRow && !alias.readsGenerated) {
      let relevant = false;
      for (const col of alias.relevantColumns) {
        if (cellText(oldRow[col]) !== cellText(newRow[col])) {
          relevant = true;
          break;
        }
      }
      if (!relevant) return;
    }

    for (const row of [oldRow, newRow]) {
      if (!row) continue;
      if (alias.index === 0) {
        marks.roots.add(encodeKeyTuple(alias.pkColumns.map((pk) => cellText(row[pk]))));
        continue;
      }
      const version = alias.joinColumns.map((col) => cellText(row[col]));
      let versions = marks.probes.get(alias.index);
      if (!versions) {
        versions = new Map();
        marks.probes.set(alias.index, versions);
      }
      versions.set(encodeKeyTuple(version), version);
    }
  }

  /** Called for transactions that did not touch this shape, so its settled LSN keeps up. */
  observeLsn(lsn: bigint): void {
    if (this.isInvalidated || this.isBusy) return;
    this.advanceSettled(lsn);
  }

  private markSettled(): void {
    this.advanceSettled(this.host.latestTransactionLsn());
  }

  private advanceSettled(lsn: bigint): void {
    if (lsn > this.settled) {
      this.settled = lsn;
      this.instance.advanceGlobalLsn(lsn);
    }
    for (let i = this.settleWaiters.length - 1; i >= 0; i--) {
      const waiter = this.settleWaiters[i]!;
      if (this.settled >= waiter.lsn) {
        this.settleWaiters.splice(i, 1);
        waiter.resolve();
      }
    }
  }

  /** Resolves once every transaction committed at or before `lsn` is reflected in the rows. */
  whenSettled(lsn: bigint): Promise<void> {
    if (this.isInvalidated) {
      return Promise.reject(new Error("Join shape was invalidated"));
    }
    if (!this.isBusy && this.settled >= lsn) return Promise.resolve();
    return new Promise<void>((resolve, reject) => {
      this.settleWaiters.push({ lsn, resolve, reject });
    });
  }

  /** Rejects pending `whenSettled` calls. The host calls this when it invalidates the shape. */
  abandon(error: Error): void {
    for (const waiter of this.settleWaiters.splice(0)) waiter.reject(error);
    this.dirty = emptyMarks();
    this.preInit = [];
  }

  private schedule(): void {
    if (this.draining) return;
    this.draining = true;
    void this.drain();
  }

  private async drain(): Promise<void> {
    try {
      while (!this.isInvalidated && !marksAreEmpty(this.dirty)) {
        const marks = this.dirty;
        const label = this.dirtyLabel!;
        this.dirty = emptyMarks();

        let attempt = 0;
        for (;;) {
          try {
            await this.refresh(marks, label);
            break;
          } catch (err) {
            if (this.isInvalidated) return;
            attempt++;
            // A query Postgres rejects will be rejected again. Anything else may be a dropped
            // connection, which is worth a few retries before giving the shape up.
            if (isPermanentQueryError(err) || err instanceof JoinQueryError || attempt >= 5) {
              throw err;
            }
            await new Promise((r) => setTimeout(r, this.host.retryDelayMs * 2 ** attempt));
          }
        }
      }
    } catch (err) {
      this.draining = false;
      this.host.fail(this, err instanceof Error ? err : new Error(String(err)));
      return;
    }
    this.draining = false;
    if (!this.isInvalidated) this.markSettled();
  }

  private async refresh(marks: DirtyMarks, label: TxLabel): Promise<void> {
    const relation = this.plan.virtualRelation;
    const roots = new Set(marks.roots);
    const fresh = new Map<string, { row: RowData; rootKey: string }>();
    const batchSize = this.host.snapshotBatchSize;
    const maxRows = this.host.maxRows;

    await this.host.runner.read(async (session) => {
      for (const [aliasIndex, versions] of marks.probes) {
        const statements = this.plan.probeStatements(
          aliasIndex,
          Array.from(versions.values())
        );
        for (const statement of statements) {
          await session.queryBatches(statement, batchSize, (rawRows) => {
            for (const raw of rawRows) {
              const tuple: Array<string | null> = [];
              for (let i = 0; i < this.plan.rootKeyOutputs.length; i++) {
                tuple.push(raw[`r${i}`] ?? null);
              }
              roots.add(encodeKeyTuple(this.normalizeRootTuple(tuple)));
            }
          });
        }
      }

      if (roots.size === 0) return;
      const statements = this.plan.rootStatements(
        Array.from(roots, (encoded) => decodeKeyTuple(encoded))
      );
      for (const statement of statements) {
        await session.queryBatches(statement, batchSize, (rawRows) => {
          for (const raw of rawRows) {
            const row = this.toOutputRow(raw);
            fresh.set(buildRowKey(relation, row), {
              row,
              rootKey: this.plan.rootKeyOf(row),
            });
          }
          // The fresh rows replace what is stored for these roots, so the shape will hold at
          // least this many. Stop reading as soon as that is over the limit, before a runaway
          // fan-out is held in memory.
          if (maxRows > 0 && fresh.size > maxRows) this.tooLarge();
        });
      }
    });

    if (this.isInvalidated || roots.size === 0) return;

    // Root keys from the WAL and from query results are both Postgres text output under the same
    // session settings, so they match. Should a fresh row still come back under a root key spelled
    // differently, compare it against what is stored for that spelling as well.
    for (const { rootKey } of fresh.values()) roots.add(rootKey);

    // Diff the fresh rows of the affected roots against what is stored for them.
    const changes: WalChange[] = [];
    const store = this.host.store;
    const tracked: Array<() => void> = [];

    for (const rootKey of roots) {
      const existing = this.rowsByRoot.get(rootKey);
      if (!existing) continue;
      for (const rowKey of existing) {
        if (fresh.has(rowKey)) continue;
        const oldRow = store.getRowState(this.handle, rowKey);
        tracked.push(() => this.untrackRow(rootKey, rowKey));
        if (!oldRow) continue;
        changes.push({ kind: "delete", relation, oldRow, keyRow: null });
      }
    }

    for (const [rowKey, { row, rootKey }] of fresh) {
      const oldRow = store.getRowState(this.handle, rowKey);
      if (!oldRow) {
        changes.push({ kind: "insert", relation, newRow: row });
        tracked.push(() => this.trackRow(rootKey, rowKey));
        continue;
      }
      let differs = false;
      for (const output of this.plan.outputs) {
        if (cellText(oldRow[output.name]) !== cellText(row[output.name])) {
          differs = true;
          break;
        }
      }
      if (differs) {
        changes.push({
          kind: "update",
          relation,
          oldRow,
          keyRow: null,
          newRow: row,
          unchangedToastColumns: new Set(),
        });
      }
    }

    for (const apply of tracked) apply();
    if (changes.length === 0) return;
    this.checkSize();

    const tx: CommittedTransaction = {
      xid: label.xid > 0 ? label.xid : this.nextSyntheticXid(),
      lsn: label.lsn,
      commitTimestampUs: label.commitTimestampUs,
      changes,
    };
    this.instance.applyChanges(tx, changes);

    const threshold = this.host.autoCompactThreshold;
    if (
      threshold > 0 &&
      this.instance.totalEntryCount >
        Math.max(threshold, 2 * this.rowCount + this.host.autoCompactKeepTail)
    ) {
      this.instance.compact({ keepTailCount: this.host.autoCompactKeepTail });
    }
  }

  /** Probe results come back in wire form. Booleans need the same text form the rows use. */
  private normalizeRootTuple(tuple: Array<string | null>): Array<string | null> {
    return tuple.map((value, i) => {
      const output = this.plan.outputs.find((o) => o.name === this.plan.rootKeyOutputs[i])!;
      return normalizeWireValue(
        value,
        output.relationColumn.typeName,
        output.relationColumn.dimensions ?? 0
      );
    });
  }

  private nextSyntheticXid(): number {
    // Only used when a transaction arrives without an xid (tests with hand-built transactions).
    // It must not be visible in the initial snapshot, or the change would be skipped.
    const base = this.initialSnapshot ? Number(this.initialSnapshot.xmax & 0xffffffffn) : 1;
    this.syntheticXid = Math.max(this.syntheticXid + 1, base + 1);
    return this.syntheticXid;
  }
}

export function joinRegistryKey(virtualTable: string, replica: ReplicaMode): string {
  return `${virtualTable}:${replica}`;
}
