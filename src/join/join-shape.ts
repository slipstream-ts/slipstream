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
import { parseConcreteOffset } from "../offset.ts";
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
  tableKeyOf,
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
  /** Entries held in `roots` and `probes` together. */
  size: number;
  /**
   * More changed than is worth following row by row. Nothing is remembered about which rows:
   * the next pass compares the whole query result with what is stored.
   */
  all: boolean;
}

/** Thrown inside a pass that finds more affected root rows than `maxAffectedRoots`. */
class TooManyAffectedRoots extends Error {}

/** A query was not run because its snapshot does not yet include a delivered transaction. */
const BEHIND = Symbol("behind");
type Behind = typeof BEHIND;

interface RowDiff {
  changes: WalChange[];
  /** Updates to the root index, to apply once the diff is taken over. */
  tracked: Array<() => void>;
}

interface FullDiff extends RowDiff {
  snapshot: PgSnapshot;
  lsn: bigint;
}

interface TxLabel {
  xid: number;
  lsn: bigint;
  commitTimestampUs: bigint;
}

function emptyMarks(): DirtyMarks {
  return { roots: new Set(), probes: new Map(), size: 0, all: false };
}

function marksAreEmpty(marks: DirtyMarks): boolean {
  return !marks.all && marks.size === 0;
}

function markAll(marks: DirtyMarks): void {
  marks.all = true;
  marks.roots = new Set();
  marks.probes = new Map();
  marks.size = 0;
}

function markRoot(marks: DirtyMarks, root: string): void {
  if (marks.roots.has(root)) return;
  marks.roots.add(root);
  marks.size++;
}

function markProbe(
  marks: DirtyMarks,
  aliasIndex: number,
  key: string,
  version: Array<string | null>
): void {
  let versions = marks.probes.get(aliasIndex);
  if (!versions) {
    versions = new Map();
    marks.probes.set(aliasIndex, versions);
  }
  if (!versions.has(key)) marks.size++;
  versions.set(key, version);
}

/** Adds `from` to `into`. Past `budget` entries the detail is dropped in favour of `all`. */
function mergeMarks(into: DirtyMarks, from: DirtyMarks, budget: number): void {
  if (into.all) return;
  if (from.all) {
    markAll(into);
    return;
  }
  for (const root of from.roots) markRoot(into, root);
  for (const [aliasIndex, versions] of from.probes) {
    for (const [key, version] of versions) markProbe(into, aliasIndex, key, version);
  }
  if (into.size > budget) markAll(into);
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
  /**
   * How many changed rows and affected root rows one pass follows individually. Past it the
   * pass compares the whole query result with what is stored, which costs one full query but
   * keeps memory bounded by the size of the shape instead of the size of the tables.
   */
  maxAffectedRoots: number;
  /**
   * Transactions the replication stream has delivered that no join query is known to include
   * yet. Postgres sends a commit a moment before queries can see it (the WAL record is flushed
   * first, the transaction leaves the list of running ones after), so a query that answers for
   * delivered transactions first checks that its snapshot includes them. Returns a copy.
   */
  unconfirmedXids(): number[];
  /** Reports the snapshot of a join query, so the host can forget what that includes. */
  confirmSnapshot(snapshot: PgSnapshot): void;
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

/**
 * What the log store keeps for a join shape besides the usual shape fields: the request that
 * made it and the tables it reads, so a later process can plan it again and keep serving it.
 */
export interface JoinShapeDefinition extends ShapeDefinition {
  joinQuery: string;
  joinParams?: Record<string, unknown>;
  joinTables: Array<{ schema: string; table: string; oid: number }>;
}

export class JoinShape {
  readonly plan: JoinPlan;
  readonly replica: ReplicaMode;
  readonly handle: string;
  readonly registryKey: string;
  readonly instance: ShapeInstance;
  readonly definition: JoinShapeDefinition;
  /** The request that created the shape, kept so it can be rebuilt after an invalidation. */
  readonly source: JoinShapeSource;

  private readonly host: JoinShapeHost;
  /** Root key -> row keys currently stored for that root. */
  private readonly rowsByRoot = new Map<string, Set<string>>();
  private rowCount = 0;

  private initialSnapshot: PgSnapshot | null = null;
  private preInit: Array<{ label: TxLabel; marks: DirtyMarks }> = [];
  private preInitSize = 0;
  private dirty: DirtyMarks = emptyMarks();
  private dirtyLabel: TxLabel | null = null;
  private draining = false;
  /** Set when the process is shutting down: no more work, and nothing is deleted. */
  private stopped = false;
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
    const tables = new Map<string, { schema: string; table: string; oid: number }>();
    for (const alias of options.plan.aliases) {
      tables.set(alias.tableKey, {
        schema: alias.schema,
        table: alias.table,
        oid: alias.relation.oid,
      });
    }
    this.definition = {
      schema: options.plan.virtualRelation.schema,
      table: options.plan.virtualRelation.table,
      replica: options.replica,
      joinQuery: options.source.sql,
      joinParams: options.source.params,
      joinTables: Array.from(tables.values()),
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
    // Whatever was delivered before this shape was listening has to be in the snapshot.
    const mustSee = this.host.unconfirmedXids();

    for (let attempt = 0; ; attempt++) {
      const taken = await this.host.runner.read(async (session) => {
        if (!this.includes(session.pgSnapshot, mustSee)) return false;
        snapshot = session.pgSnapshot;
        this.instance.beginSnapshotStream({
          relation,
          lsn: this.completeUpTo(session.lsn, session.pgSnapshot),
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
        return true;
      });
      if (this.isInvalidated) throw new JoinShapeInterrupted();
      if (taken) break;
      await this.waitForVisibility(attempt);
    }

    if (this.isInvalidated) throw new JoinShapeInterrupted();
    this.instance.finalizeSnapshotStream();
    this.startMaintaining(snapshot!);
  }

  /**
   * Whether a query under `snapshot` sees every transaction in `mustSee`. Drops the ones it
   * does from the list: a transaction that is visible once stays visible.
   */
  private includes(snapshot: PgSnapshot, mustSee: number[]): boolean {
    this.host.confirmSnapshot(snapshot);
    let kept = 0;
    for (const xid of mustSee) {
      if (!isVisibleInSnapshot(xid, snapshot)) mustSee[kept++] = xid;
    }
    mustSee.length = kept;
    return kept === 0;
  }

  /** The gap between a commit being delivered and being visible is normally far under 1 ms. */
  private waitForVisibility(attempt: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, Math.min(2 ** attempt, 250)));
  }

  /**
   * The WAL position a full query's result is complete up to, which is what clients are told
   * after reading it. The position Postgres reports with the snapshot (`lsn`) is not it: a
   * commit can be written before that position and still be missing from the snapshot (see
   * `includes`), and its changes are applied afterwards under its own position.
   *
   * Commits are delivered in the order of their positions. So every commit that is still to be
   * delivered lies past the last one that was, and those that were delivered without being in
   * the snapshot are waiting in `preInit`. The result is complete up to the last delivered
   * commit, or to just before the first one that is waiting.
   */
  private completeUpTo(lsn: bigint, snapshot: PgSnapshot): bigint {
    const delivered = this.host.latestTransactionLsn();
    if (delivered < lsn) lsn = delivered;
    for (const pending of this.preInit) {
      const xid = pending.label.xid;
      if (xid > 0 && isVisibleInSnapshot(xid, snapshot)) continue;
      if (pending.label.lsn <= lsn) lsn = pending.label.lsn - 1n;
    }
    return lsn > 0n ? lsn : 0n;
  }

  /**
   * Whether a commit noted before the first full query was done was written before `lsn` and is
   * missing from `snapshot`. Never the case once the shape is maintained.
   */
  private wasBehind(lsn: bigint, snapshot: PgSnapshot): boolean {
    for (const pending of this.preInit) {
      const { xid, lsn: committedAt } = pending.label;
      if (xid > 0 && committedAt <= lsn && !isVisibleInSnapshot(xid, snapshot)) return true;
    }
    return false;
  }

  /**
   * The log position for changes labelled with the commit at `lsn`: that position, unless
   * clients may already have been told the log is complete up to it. A live stream is told the
   * shape's last seen position, or one past the transaction of the last entry it read, and it
   * continues from there. Every new commit is past both, with one exception: after a restart
   * the difference to the stored rows is logged at the WAL position of its query, which can be
   * past a commit that the query's snapshot did not include and that is only delivered later.
   * That commit's changes then go just past what was told, so no client that continues from
   * there misses them. The same holds should a commit ever be labelled at or before a told
   * position for another reason.
   */
  private positionFor(lsn: bigint): bigint {
    let told = this.instance.lastSeenLsn;
    const latest = parseConcreteOffset(this.instance.currentOffset);
    if (latest) {
      const pastLatest = latest.opOffset > 0 ? latest.txOffset + 1n : latest.txOffset;
      if (pastLatest > told) told = pastLatest;
    }
    return lsn > told ? lsn : told + 1n;
  }

  /** Takes over from a full query: what it already contains needs no work, the rest is applied. */
  private startMaintaining(snapshot: PgSnapshot): void {
    this.initialSnapshot = snapshot;
    for (const pending of this.preInit) {
      if (this.isInSnapshot(pending.label.xid)) continue;
      mergeMarks(this.dirty, pending.marks, this.host.maxAffectedRoots);
      this.dirtyLabel = pending.label;
    }
    this.preInit = [];
    this.preInitSize = 0;
    if (marksAreEmpty(this.dirty)) {
      this.markSettled();
    } else {
      this.schedule();
    }
  }

  /**
   * Continues a shape that an earlier process stored. The full query runs once and only the
   * difference to the stored rows is appended to the log, so clients keep their handle and
   * offset and receive just what changed while the server was away. Nothing about the earlier
   * process is trusted beyond the stored rows: whatever it had not applied yet is covered by the
   * query. Changes noted while the query runs are handled as in `initialize`.
   */
  async recover(): Promise<void> {
    const relation = this.plan.virtualRelation;
    if (!this.instance.rehydrateFromStore(relation)) {
      throw new JoinQueryError("The stored join shape is incomplete");
    }
    // Every stored row is read once here anyway, to learn which root row it belongs to. Keeping
    // them for the comparison saves a second read of each from the store.
    const stored = this.host.store.getAllRowStates(this.handle);
    for (const [rowKey, row] of stored) {
      this.trackRow(this.plan.rootKeyOf(row), rowKey);
    }

    // As in `initialize`: what was delivered before this shape was listening is not noted, so
    // the query has to include it.
    const mustSee = this.host.unconfirmedXids();
    let diff: FullDiff | Behind | null;
    for (let attempt = 0; ; attempt++) {
      diff = await this.diffAll(mustSee, (rowKey) => stored.get(rowKey));
      // The difference is logged at the position of its query (see below). A commit written
      // before that position which the query could not see yet would be applied after it, at a
      // later position than its own. One that was delivered while the query ran is waited for
      // instead, like one delivered before (which `diffAll` checks itself).
      if (diff && diff !== BEHIND && this.wasBehind(diff.lsn, diff.snapshot)) diff = BEHIND;
      if (diff !== BEHIND) break;
      if (this.isInvalidated || this.stopped) throw new JoinShapeInterrupted();
      await this.waitForVisibility(attempt);
    }
    if (!diff || this.isInvalidated || this.stopped) throw new JoinShapeInterrupted();
    for (const apply of diff.tracked) apply();

    if (diff.changes.length > 0) {
      // No transaction id: the difference belongs to no single transaction, and an invented id
      // could satisfy a client that waits for a real one. Without an id the log only accepts
      // positions after the first snapshot, which any later reading of the WAL position is.
      //
      // The difference goes just past the WAL position of the query. What clients were told
      // before the restart is not stored, but it was at most the WAL position of that time, so
      // this is past all of it.
      const floor = (this.host.store.getShapeMeta(this.handle)?.snapshotLsn ?? 0n) + 1n;
      const at = diff.lsn + 1n;
      const tx: CommittedTransaction = {
        xid: 0,
        lsn: this.positionFor(at > floor ? at : floor),
        commitTimestampUs: BigInt(Date.now()) * 1000n,
        changes: diff.changes,
      };
      this.instance.applyChanges(tx, diff.changes);
    }
    // Commits delivered since the restart that the query did not include are applied next.
    this.instance.advanceGlobalLsn(this.completeUpTo(diff.lsn, diff.snapshot));
    this.startMaintaining(diff.snapshot);
  }

  /**
   * Runs the full query and compares every row with what is stored, read from the store row by
   * row unless the caller has the rows at hand. Memory is bounded by the shape: the keys of its
   * rows and the changes found, never the tables behind it.
   * Returns null when the shape was invalidated or stopped meanwhile, and `BEHIND` without
   * having run the query when its snapshot does not include everything in `mustSee`.
   */
  private async diffAll(
    mustSee: number[],
    storedRow: (rowKey: string) => RowData | null | undefined = (rowKey) =>
      this.host.store.getRowState(this.handle, rowKey)
  ): Promise<FullDiff | Behind | null> {
    const relation = this.plan.virtualRelation;
    const maxRows = this.host.maxRows;
    const seen = new Set<string>();
    const changes: WalChange[] = [];
    const tracked: Array<() => void> = [];

    const session = await this.host.runner.read(async (session) => {
      if (!this.includes(session.pgSnapshot, mustSee)) return BEHIND;
      if (this.wasBehind(session.lsn, session.pgSnapshot)) return BEHIND;
      await session.queryBatches(
        this.plan.fullStatement(),
        this.host.snapshotBatchSize,
        (rawRows) => {
          if (this.isInvalidated || this.stopped) throw new JoinShapeInterrupted();
          for (const raw of rawRows) {
            const row = this.toOutputRow(raw);
            const rowKey = buildRowKey(relation, row);
            if (seen.has(rowKey)) continue;
            seen.add(rowKey);
            const oldRow = storedRow(rowKey);
            if (!oldRow) {
              const rootKey = this.plan.rootKeyOf(row);
              changes.push({ kind: "insert", relation, newRow: row });
              tracked.push(() => this.trackRow(rootKey, rowKey));
            } else if (this.rowDiffers(oldRow, row)) {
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
          if (maxRows > 0 && seen.size > maxRows) this.tooLarge();
        }
      );
      return { snapshot: session.pgSnapshot, lsn: session.lsn };
    });
    if (this.isInvalidated || this.stopped) return null;
    if (session === BEHIND) return BEHIND;

    for (const [rootKey, rowKeys] of this.rowsByRoot) {
      for (const rowKey of rowKeys) {
        if (seen.has(rowKey)) continue;
        tracked.push(() => this.untrackRow(rootKey, rowKey));
        const oldRow = storedRow(rowKey);
        if (oldRow) changes.push({ kind: "delete", relation, oldRow, keyRow: null });
      }
    }
    return { changes, tracked, snapshot: session.snapshot, lsn: session.lsn };
  }

  private rowDiffers(oldRow: RowData, row: RowData): boolean {
    for (const output of this.plan.outputs) {
      if (cellText(oldRow[output.name]) !== cellText(row[output.name])) return true;
    }
    return false;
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
    if (this.isInvalidated || this.stopped) return;
    if (this.isInitialized && this.isInSnapshot(tx.xid)) return;

    const budget = this.host.maxAffectedRoots;
    const marks = emptyMarks();
    for (const change of changes) {
      const tableKey = tableKeyOf(change.relation.schema, change.relation.table);
      for (const alias of this.plan.aliases) {
        if (alias.tableKey === tableKey) {
          this.markChange(alias, change, marks);
        }
      }
      if (marks.size > budget) {
        // A transaction this large is not followed row by row, see `DirtyMarks.all`.
        markAll(marks);
        break;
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
      this.preInitSize += marks.size;
      if (this.preInitSize > budget) {
        // Only the labels are kept: which of these transactions the first query already
        // contains is known once it has run.
        for (const pending of this.preInit) markAll(pending.marks);
        this.preInitSize = 0;
      }
      return;
    }
    mergeMarks(this.dirty, marks, budget);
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
        markRoot(marks, encodeKeyTuple(alias.pkColumns.map((pk) => cellText(row[pk]))));
        continue;
      }
      const version = alias.joinColumns.map((col) => cellText(row[col]));
      markProbe(marks, alias.index, encodeKeyTuple(version), version);
    }
  }

  /** Called for transactions that did not touch this shape, so its settled LSN keeps up. */
  observeLsn(lsn: bigint): void {
    if (this.isInvalidated || this.stopped || this.isBusy) return;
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
    this.preInitSize = 0;
  }

  /**
   * Ends all work without touching what is stored. Used at shutdown when the store outlives the
   * process: the next process picks the shape up with `recover`.
   */
  stop(): void {
    this.stopped = true;
    this.abandon(new Error("The server is shutting down"));
  }

  private schedule(): void {
    if (this.draining) return;
    this.draining = true;
    void this.drain();
  }

  private async drain(): Promise<void> {
    try {
      while (!this.isInvalidated && !this.stopped && !marksAreEmpty(this.dirty)) {
        const marks = this.dirty;
        const label = this.dirtyLabel!;
        this.dirty = emptyMarks();
        // Everything these marks stand for has been delivered by now, so it is in this list
        // unless a query has already been seen to include it.
        const mustSee = this.host.unconfirmedXids();

        let attempt = 0;
        for (;;) {
          try {
            await this.refresh(marks, label, mustSee);
            break;
          } catch (err) {
            if (this.isInvalidated || this.stopped) return;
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
      if (!this.stopped) {
        this.host.fail(this, err instanceof Error ? err : new Error(String(err)));
      }
      return;
    } finally {
      this.draining = false;
    }
    if (!this.isInvalidated && !this.stopped) this.markSettled();
  }

  private async refresh(marks: DirtyMarks, label: TxLabel, mustSee: number[]): Promise<void> {
    let diff: RowDiff | Behind | null;
    for (let attempt = 0; ; attempt++) {
      diff = marks.all ? null : await this.diffRoots(marks, mustSee);
      if (this.isInvalidated || this.stopped) return;
      // Too much changed to follow row by row: one full query settles it.
      if (!diff) diff = await this.diffAll(mustSee);
      if (!diff || this.isInvalidated || this.stopped) return;
      if (diff !== BEHIND) break;
      // The queries would not have seen what they are run for. Nothing was read. Try again
      // with a new snapshot.
      await this.waitForVisibility(attempt);
      if (this.isInvalidated || this.stopped) return;
    }

    for (const apply of diff.tracked) apply();
    if (diff.changes.length === 0) return;
    this.checkSize();

    const tx: CommittedTransaction = {
      xid: label.xid > 0 ? label.xid : this.nextSyntheticXid(),
      lsn: this.positionFor(label.lsn),
      commitTimestampUs: label.commitTimestampUs,
      changes: diff.changes,
    };
    this.instance.applyChanges(tx, diff.changes);

    const threshold = this.host.autoCompactThreshold;
    if (
      threshold > 0 &&
      this.instance.totalEntryCount >
        Math.max(threshold, 2 * this.rowCount + this.host.autoCompactKeepTail)
    ) {
      this.instance.compact({ keepTailCount: this.host.autoCompactKeepTail });
    }
  }

  /**
   * Finds the root rows the marks affect, runs the query for just those and compares the result
   * with what is stored for them. Returns null when more than `maxAffectedRoots` root rows are
   * affected: a table joined to most of the root table can match millions of root rows that the
   * WHERE clause then drops, and none of that may be held here. Returns `BEHIND` without having
   * run a query when the snapshot does not include everything in `mustSee`.
   */
  private async diffRoots(marks: DirtyMarks, mustSee: number[]): Promise<RowDiff | Behind | null> {
    const relation = this.plan.virtualRelation;
    const roots = new Set(marks.roots);
    const fresh = new Map<string, { row: RowData; rootKey: string }>();
    const batchSize = this.host.snapshotBatchSize;
    const maxRows = this.host.maxRows;
    const budget = this.host.maxAffectedRoots;

    try {
      const ran = await this.host.runner.read(async (session) => {
        if (!this.includes(session.pgSnapshot, mustSee)) return false;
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
              if (roots.size > budget) throw new TooManyAffectedRoots();
            });
          }
        }

        if (roots.size === 0) return true;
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
        return true;
      });
      if (!ran) return BEHIND;
    } catch (err) {
      if (err instanceof TooManyAffectedRoots) return null;
      throw err;
    }

    const changes: WalChange[] = [];
    const tracked: Array<() => void> = [];
    if (this.isInvalidated || this.stopped || roots.size === 0) return { changes, tracked };

    // Root keys from the WAL and from query results are both Postgres text output under the same
    // session settings, so they match. Should a fresh row still come back under a root key spelled
    // differently, compare it against what is stored for that spelling as well.
    for (const { rootKey } of fresh.values()) roots.add(rootKey);

    // Diff the fresh rows of the affected roots against what is stored for them.
    const store = this.host.store;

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
      if (this.rowDiffers(oldRow, row)) {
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
    return { changes, tracked };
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
