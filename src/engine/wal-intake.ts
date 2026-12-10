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
 *  1. A change nothing reads is let go. Shapes and live queries are asked with the
 *     same routing they use when a commit is applied, so what is let go is exactly
 *     what applying it would have ignored. Memory for a transaction nobody wants
 *     does not grow with its size.
 *  2. Changes shapes want are kept in memory up to a budget. Past it they go to a
 *     file next to the store and are read back in bounded pieces when the commit
 *     arrives; `ShapeManager.applyTransaction` applies the pieces inside one store
 *     transaction, so clients still see the commit as a whole or not at all.
 *  3. When the file cannot take them either (disk full, size cap, spilling turned
 *     off), the shapes that wanted them are dropped at the commit
 *     (`409 must-refetch`, the client loads the shape again) and everything else
 *     carries on. Live queries, which are maintained from the complete change set
 *     of a transaction, are dropped the same way when theirs exceeds the budget.
 *
 * In no case does the process end, and the replication position always moves past
 * the transaction, so it is not sent again.
 *
 * A shape or live query that starts to exist while a transaction is arriving must
 * not be handed its second half only. Both managers track the tables on which the
 * current transaction has let changes go (`beginTransactionIntake`) and make such a
 * newcomer wait for the commit or retry.
 */
import {
  closeSync,
  mkdirSync,
  openSync,
  readSync,
  readdirSync,
  unlinkSync,
  writeSync,
} from "node:fs";
import { join } from "node:path";
import type { TransactionChangeSink } from "../pg/ingestor.ts";
import type {
  CommittedTransaction,
  RelationInfo,
  RowData,
  WalChange,
  WalChangeSource,
} from "../types.ts";
import type { ShapeInstance } from "./shape-instance.ts";
import type { ApplyTransactionOptions } from "./shape-manager.ts";

/** The part of `ShapeManager` the intake uses. */
export interface WalIntakeShapeConsumer {
  beginTransactionIntake(): void;
  endTransactionIntake(): void;
  wantsRelation(rel: RelationInfo): boolean;
  wantsChange(change: WalChange, wanting?: Set<ShapeInstance>): boolean;
  applyTransaction(
    tx: CommittedTransaction,
    options?: ApplyTransactionOptions
  ): void | Promise<void>;
}

/** The part of `LiveQueryManager` the intake uses. */
export interface WalIntakeLiveConsumer {
  beginTransactionIntake(): void;
  endTransactionIntake(): void;
  wantsRelation(rel: RelationInfo): boolean;
  wantsChange(change: WalChange): boolean;
  noteIntakeOverflow(): void;
  applyTransaction(tx: CommittedTransaction): void | Promise<void>;
  applyOversizedTransaction(tx: CommittedTransaction): void | Promise<void>;
}

export type WalIntakeEvent =
  | {
      kind: "spill-started";
      xid: number;
      keptInMemory: number;
      memoryBytes: number;
    }
  | {
      kind: "shapes-lost";
      xid: number;
      reason: string;
    }
  | {
      kind: "live-queries-lost";
      xid: number;
      memoryBytes: number;
    }
  | {
      kind: "applied";
      xid: number;
      stats: WalIntakeStats;
    };

/** What happened to the changes of one transaction. */
export interface WalIntakeStats {
  /** Changes received, including those skipped before decoding. */
  received: number;
  /** Changes nothing wanted. */
  dropped: number;
  /** Changes kept in memory for shapes. */
  shapeChangesInMemory: number;
  /** Changes written to the spill file for shapes. */
  shapeChangesSpilled: number;
  spillBytes: number;
  /** Changes kept in memory for live queries. */
  liveChanges: number;
  /** Shapes dropped because their changes could not be kept. */
  shapesLost: number;
  liveQueriesLost: boolean;
}

export interface WalIntakeOptions {
  shapes: WalIntakeShapeConsumer;
  liveQueries?: WalIntakeLiveConsumer | null;
  /**
   * Estimated bytes of one transaction's changes kept in memory for shapes, and
   * the same again for live queries. Default: a sixteenth of the heap limit,
   * between 8 MiB and 64 MiB.
   */
  maxMemoryBytes?: number;
  /**
   * Directory for the spill file (normally the one that holds the SQLite store).
   * Without it nothing is spilled: shapes that want more than fits in memory are
   * dropped.
   */
  spillDirectory?: string | null;
  /** Largest spill file. Default 4 GiB; 0 turns spilling off. */
  maxSpillBytes?: number;
  /** Changes per piece handed to the apply. Default 1000. */
  chunkChanges?: number;
  onEvent?: (event: WalIntakeEvent) => void;
}

const SPILL_PREFIX = "electric-tx-";
const SPILL_SUFFIX = ".spill";
const DEFAULT_MAX_SPILL_BYTES = 4 * 1024 * 1024 * 1024;
/** A spill chunk is written once it holds this many estimated bytes. */
const SPILL_CHUNK_BYTES = 1024 * 1024;

/**
 * Default memory budget for the given heap limit: a sixteenth of it, between
 * 8 MiB and 64 MiB. A 256 MiB heap gets 16 MiB, the default 4 GiB heap 64 MiB.
 */
export function defaultTxMemoryBytes(heapLimitBytes: number): number {
  const MiB = 1024 * 1024;
  if (!Number.isFinite(heapLimitBytes) || heapLimitBytes <= 0) return 32 * MiB;
  return Math.min(64 * MiB, Math.max(8 * MiB, Math.floor(heapLimitBytes / 16)));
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

/**
 * Removes spill files a previous process left behind. A spill file is unlinked
 * as soon as it is open where the platform allows it, so this only finds some
 * after a crash on a platform that does not.
 */
export function removeStaleSpillFiles(directory: string): number {
  let removed = 0;
  let names: string[];
  try {
    names = readdirSync(directory);
  } catch {
    return 0;
  }
  for (const name of names) {
    if (!name.startsWith(SPILL_PREFIX) || !name.endsWith(SPILL_SUFFIX)) continue;
    try {
      unlinkSync(join(directory, name));
      removed++;
    } catch {
      // Another process may own it, or it is already gone.
    }
  }
  return removed;
}

type SpilledChange =
  | ["i", number, RowData]
  | ["u", number, RowData, RowData | null, RowData | null, string[] | 0]
  | ["d", number, RowData | null, RowData | null]
  | ["t", number[], boolean, boolean];

const EMPTY_TOAST_SET: ReadonlySet<string> = new Set<string>();

/**
 * The changes of one transaction that did not fit in memory, on disk in WAL
 * order. Written in chunks while the transaction arrives, read back once, chunk by
 * chunk, when it commits. Relations are kept in memory and referred to by index,
 * so a change read back points at the same `RelationInfo` object it came with.
 */
class TxSpillFile {
  private fd: number | null;
  private path: string | null;
  private readonly relations: RelationInfo[] = [];
  private readonly relationIndex = new Map<RelationInfo, number>();
  private pending: SpilledChange[] = [];
  private pendingBytes = 0;
  private readonly lengthBuf = Buffer.alloc(4);
  private readonly maxBytes: number;
  private readonly chunkChanges: number;
  bytes = 0;
  changes = 0;

  constructor(directory: string, maxBytes: number, chunkChanges: number) {
    this.maxBytes = maxBytes;
    this.chunkChanges = chunkChanges;
    mkdirSync(directory, { recursive: true });
    const name = `${SPILL_PREFIX}${process.pid}-${Date.now().toString(36)}-${Math.random()
      .toString(36)
      .slice(2, 10)}${SPILL_SUFFIX}`;
    const path = join(directory, name);
    // "wx+": created new, readable for the read-back, never an existing file.
    this.fd = openSync(path, "wx+", 0o600);
    this.path = path;
    try {
      // With the name gone the space is returned as soon as the file is closed,
      // also when the process is killed.
      unlinkSync(path);
      this.path = null;
    } catch {
      // Not possible on this platform while the file is open: removed in close().
    }
  }

  private relationRef(rel: RelationInfo): number {
    let idx = this.relationIndex.get(rel);
    if (idx === undefined) {
      idx = this.relations.length;
      this.relations.push(rel);
      this.relationIndex.set(rel, idx);
    }
    return idx;
  }

  /** Throws when the file cannot take the change (I/O error or size cap). */
  append(change: WalChange, estimatedBytes: number): void {
    switch (change.kind) {
      case "insert":
        this.pending.push(["i", this.relationRef(change.relation), change.newRow]);
        break;
      case "update":
        this.pending.push([
          "u",
          this.relationRef(change.relation),
          change.newRow,
          change.oldRow,
          change.keyRow,
          change.unchangedToastColumns.size > 0
            ? [...change.unchangedToastColumns]
            : 0,
        ]);
        break;
      case "delete":
        this.pending.push([
          "d",
          this.relationRef(change.relation),
          change.oldRow,
          change.keyRow,
        ]);
        break;
      case "truncate":
        this.pending.push([
          "t",
          change.relations.map((rel) => this.relationRef(rel)),
          change.cascade,
          change.restartIdentity,
        ]);
        break;
    }
    this.changes++;
    this.pendingBytes += estimatedBytes;
    if (
      this.pending.length >= this.chunkChanges ||
      this.pendingBytes >= SPILL_CHUNK_BYTES
    ) {
      this.flush();
    }
  }

  /** Writes what is pending. Throws on I/O error or when the cap is reached. */
  flush(): void {
    if (this.pending.length === 0) return;
    if (this.fd === null) throw new Error("spill file is closed");
    const body = Buffer.from(JSON.stringify(this.pending), "utf8");
    if (this.bytes + 4 + body.byteLength > this.maxBytes) {
      throw new Error(
        `transaction needs more than ${this.maxBytes} bytes of spill space`
      );
    }
    this.lengthBuf.writeUInt32BE(body.byteLength, 0);
    writeAll(this.fd, this.lengthBuf, this.bytes);
    writeAll(this.fd, body, this.bytes + 4);
    this.bytes += 4 + body.byteLength;
    this.pending = [];
    this.pendingBytes = 0;
  }

  /** Reads the chunks back in the order they were written. */
  *read(): Generator<WalChange[]> {
    this.flush();
    let position = 0;
    let readBuf: Buffer = Buffer.allocUnsafeSlow(0);
    while (position < this.bytes) {
      if (this.fd === null) throw new Error("spill file is closed");
      readAll(this.fd, this.lengthBuf, position);
      const length = this.lengthBuf.readUInt32BE(0);
      // One buffer for every chunk: a new one per chunk is memory outside the
      // heap that is only given back when the collector gets to it.
      if (readBuf.byteLength < length) {
        readBuf = Buffer.allocUnsafeSlow(Math.max(length, 2 * SPILL_CHUNK_BYTES));
      }
      const body = readBuf.subarray(0, length);
      readAll(this.fd, body, position + 4);
      position += 4 + length;
      const records = JSON.parse(body.toString("utf8")) as SpilledChange[];
      const out: WalChange[] = new Array(records.length);
      for (let i = 0; i < records.length; i++) {
        out[i] = this.revive(records[i]!);
      }
      yield out;
    }
  }

  private revive(rec: SpilledChange): WalChange {
    switch (rec[0]) {
      case "i":
        return { kind: "insert", relation: this.relations[rec[1]]!, newRow: rec[2] };
      case "u":
        return {
          kind: "update",
          relation: this.relations[rec[1]]!,
          newRow: rec[2],
          oldRow: rec[3],
          keyRow: rec[4],
          unchangedToastColumns:
            rec[5] === 0
              ? (EMPTY_TOAST_SET as Set<string>)
              : new Set<string>(rec[5]),
        };
      case "d":
        return {
          kind: "delete",
          relation: this.relations[rec[1]]!,
          oldRow: rec[2],
          keyRow: rec[3],
        };
      case "t":
        return {
          kind: "truncate",
          relations: rec[1].map((idx) => this.relations[idx]!),
          cascade: rec[2],
          restartIdentity: rec[3],
        };
    }
  }

  close(): void {
    this.pending = [];
    this.pendingBytes = 0;
    if (this.fd !== null) {
      try {
        closeSync(this.fd);
      } catch {
        // Nothing more can be done with it.
      }
      this.fd = null;
    }
    if (this.path !== null) {
      try {
        unlinkSync(this.path);
      } catch {
        // Left for removeStaleSpillFiles at the next start.
      }
      this.path = null;
    }
  }
}

function writeAll(fd: number, buf: Buffer, position: number): void {
  let done = 0;
  while (done < buf.byteLength) {
    done += writeSync(fd, buf, done, buf.byteLength - done, position + done);
  }
}

function readAll(fd: number, buf: Buffer, position: number): void {
  let done = 0;
  while (done < buf.byteLength) {
    const n = readSync(fd, buf, done, buf.byteLength - done, position + done);
    if (n === 0) throw new Error("spill file is shorter than what was written");
    done += n;
  }
}

/** What is kept of the transaction that is arriving. */
interface IntakeTx {
  xid: number;
  received: number;
  dropped: number;

  /**
   * memory: every change shapes wanted is in `shapeChanges`.
   * spill:  the first ones are in `shapeChanges`, the rest in `spill`.
   * lost:   some could not be kept; `lostShapes` are the shapes that wanted them.
   */
  shapeMode: "memory" | "spill" | "lost";
  shapeChanges: WalChange[];
  shapeBytes: number;
  spill: TxSpillFile | null;
  /** Shapes that wanted a change which is in the spill file (spill mode). */
  spillWanting: Set<ShapeInstance>;
  lostShapes: Set<ShapeInstance>;
  /**
   * TRUNCATEs that are not in `shapeChanges`: the ones written to the spill file
   * and the ones seen after the changes could no longer be kept. Applied only in
   * lost mode (in spill mode they come back from the file, in their place).
   */
  shapeTruncates: WalChange[];

  liveLost: boolean;
  liveChanges: WalChange[];
  liveBytes: number;
}

export class WalIntake {
  private readonly shapes: WalIntakeShapeConsumer;
  private readonly live: WalIntakeLiveConsumer | null;
  private readonly maxMemoryBytes: number;
  private readonly spillDirectory: string | null;
  private readonly maxSpillBytes: number;
  private readonly chunkChanges: number;
  private readonly onEvent?: (event: WalIntakeEvent) => void;
  private current: IntakeTx | null = null;
  private readonly sink: TransactionChangeSink;

  /** Stats of the transaction applied last (for tests and logs). */
  lastStats: WalIntakeStats | null = null;

  constructor(options: WalIntakeOptions) {
    this.shapes = options.shapes;
    this.live = options.liveQueries ?? null;
    this.maxMemoryBytes = Math.max(
      1,
      Math.floor(options.maxMemoryBytes ?? defaultTxMemoryBytes(0))
    );
    this.maxSpillBytes = Math.max(
      0,
      Math.floor(options.maxSpillBytes ?? DEFAULT_MAX_SPILL_BYTES)
    );
    this.spillDirectory =
      this.maxSpillBytes > 0 ? (options.spillDirectory ?? null) : null;
    this.chunkChanges = Math.max(1, Math.floor(options.chunkChanges ?? 1000));
    this.onEvent = options.onEvent;
    this.sink = {
      wantsRelation: (rel) => this.wantsRelation(rel),
      push: (change, wireBytes) => this.push(change, wireBytes),
    };
  }

  /**
   * A transaction starts to arrive (`AssemblerCallbacks.onBegin`). Whatever was
   * kept of a transaction whose commit never came is forgotten first: Postgres
   * sends all of it again.
   */
  begin(xid: number): TransactionChangeSink {
    this.discard();
    this.current = {
      xid,
      received: 0,
      dropped: 0,
      shapeMode: "memory",
      shapeChanges: [],
      shapeBytes: 0,
      spill: null,
      spillWanting: new Set(),
      lostShapes: new Set(),
      shapeTruncates: [],
      liveLost: false,
      liveChanges: [],
      liveBytes: 0,
    };
    this.shapes.beginTransactionIntake();
    this.live?.beginTransactionIntake();
    return this.sink;
  }

  /**
   * The stream ended, or failed, before the commit of the transaction that was
   * arriving. Safe to call at any time.
   */
  discard(): void {
    const cur = this.current;
    this.current = null;
    cur?.spill?.close();
    this.shapes.endTransactionIntake();
    this.live?.endTransactionIntake();
  }

  private wantsRelation(rel: RelationInfo): boolean {
    // Both are asked even when the first says yes: each notes for itself the
    // tables on which it let a change go.
    const forShapes = this.shapes.wantsRelation(rel);
    const forLive = this.live ? this.live.wantsRelation(rel) : false;
    if (forShapes || forLive) return true;
    const cur = this.current;
    if (cur) {
      cur.received++;
      cur.dropped++;
    }
    return false;
  }

  private push(change: WalChange, wireBytes: number): void {
    const cur = this.current;
    if (!cur) return;
    cur.received++;

    const collect =
      cur.shapeMode === "spill"
        ? cur.spillWanting
        : cur.shapeMode === "lost"
          ? cur.lostShapes
          : undefined;
    const forShapes = this.shapes.wantsChange(change, collect);
    const forLive = this.live ? this.live.wantsChange(change) : false;
    if (!forShapes && !forLive) {
      cur.dropped++;
      return;
    }
    const cost = estimateChangeBytes(change, wireBytes);
    if (forShapes) this.keepForShapes(cur, change, cost);
    if (forLive) this.keepForLive(cur, change, cost);
  }

  private keepForShapes(cur: IntakeTx, change: WalChange, cost: number): void {
    if (cur.shapeMode === "memory") {
      if (
        cur.shapeBytes + cost <= this.maxMemoryBytes ||
        cur.shapeChanges.length === 0
      ) {
        cur.shapeChanges.push(change);
        cur.shapeBytes += cost;
        return;
      }
      this.startSpill(cur);
      if (cur.shapeMode !== "memory") {
        // The shapes that want this change were not collected when it was asked
        // about (the mode has only just changed).
        this.shapes.wantsChange(
          change,
          cur.shapeMode === "spill" ? cur.spillWanting : cur.lostShapes
        );
      }
    }
    if (cur.shapeMode === "spill") {
      try {
        cur.spill!.append(change, cost);
        // A TRUNCATE is also kept outside the file. If the file has to be given
        // up later, the changes in it are covered by dropping the shapes that
        // wanted them, but a TRUNCATE names no shapes: it has to be applied.
        if (change.kind === "truncate") cur.shapeTruncates.push(change);
        return;
      } catch (err) {
        this.loseShapeChanges(
          cur,
          err instanceof Error ? err.message : String(err)
        );
      }
    }
    // lost: only TRUNCATEs are still kept (a few bytes each).
    if (change.kind === "truncate") {
      cur.shapeTruncates.push(change);
    }
  }

  private startSpill(cur: IntakeTx): void {
    if (!this.spillDirectory) {
      this.loseShapeChanges(
        cur,
        this.maxSpillBytes === 0
          ? "spilling to disk is turned off"
          : "there is no storage directory to spill to"
      );
      return;
    }
    try {
      cur.spill = new TxSpillFile(
        this.spillDirectory,
        this.maxSpillBytes,
        this.chunkChanges
      );
      cur.shapeMode = "spill";
      this.onEvent?.({
        kind: "spill-started",
        xid: cur.xid,
        keptInMemory: cur.shapeChanges.length,
        memoryBytes: cur.shapeBytes,
      });
    } catch (err) {
      this.loseShapeChanges(cur, err instanceof Error ? err.message : String(err));
    }
  }

  /**
   * Gives up on the changes that did not fit in memory. The shapes that wanted
   * one of them are dropped at the commit; what is in memory is still applied to
   * the others, which have all of their changes there.
   */
  private loseShapeChanges(cur: IntakeTx, reason: string): void {
    for (const shape of cur.spillWanting) cur.lostShapes.add(shape);
    cur.spillWanting.clear();
    cur.spill?.close();
    cur.spill = null;
    cur.shapeMode = "lost";
    this.onEvent?.({ kind: "shapes-lost", xid: cur.xid, reason });
  }

  private keepForLive(cur: IntakeTx, change: WalChange, cost: number): void {
    if (cur.liveLost) {
      if (change.kind === "truncate") cur.liveChanges.push(change);
      return;
    }
    if (
      cur.liveBytes + cost <= this.maxMemoryBytes ||
      cur.liveChanges.length === 0
    ) {
      cur.liveChanges.push(change);
      cur.liveBytes += cost;
      return;
    }
    cur.liveLost = true;
    const memoryBytes = cur.liveBytes;
    cur.liveChanges = cur.liveChanges.filter((c) => c.kind === "truncate");
    if (change.kind === "truncate") cur.liveChanges.push(change);
    cur.liveBytes = 0;
    this.live!.noteIntakeOverflow();
    this.onEvent?.({ kind: "live-queries-lost", xid: cur.xid, memoryBytes });
  }

  /**
   * The commit arrived (`AssemblerCallbacks.onTransaction`). Applies what was kept
   * to shapes, then to live queries, as the replication loop did with the whole
   * transaction before.
   *
   * A transaction that did not come through `begin` (its changes are in
   * `tx.changes`) is applied as it is.
   */
  async commit(tx: CommittedTransaction): Promise<void> {
    const cur = this.current;
    if (!cur) {
      try {
        await this.shapes.applyTransaction(tx);
        await this.live?.applyTransaction(tx);
      } finally {
        // Nothing of an intake is open, but creations that wait for one must not
        // be left waiting if `begin` and `commit` ever get out of step.
        this.shapes.endTransactionIntake();
        this.live?.endTransactionIntake();
      }
      return;
    }
    const stats: WalIntakeStats = {
      received: cur.received,
      dropped: cur.dropped,
      shapeChangesInMemory: cur.shapeChanges.length,
      shapeChangesSpilled: cur.spill?.changes ?? 0,
      spillBytes: 0,
      liveChanges: cur.liveLost ? 0 : cur.liveChanges.length,
      shapesLost: cur.lostShapes.size,
      liveQueriesLost: cur.liveLost,
    };
    try {
      let shapeOptions: ApplyTransactionOptions | undefined;
      let shapeChanges = cur.shapeChanges;
      if (cur.shapeMode === "spill") {
        const spill = cur.spill!;
        try {
          spill.flush();
          stats.spillBytes = spill.bytes;
          shapeOptions = { source: this.spilledSource(cur, spill) };
          shapeChanges = [];
        } catch (err) {
          // The last chunk did not make it to disk.
          this.loseShapeChanges(
            cur,
            err instanceof Error ? err.message : String(err)
          );
        }
      }
      if (cur.shapeMode === "lost") {
        stats.shapesLost = cur.lostShapes.size;
        stats.shapeChangesSpilled = 0;
        shapeOptions = { invalidateShapes: cur.lostShapes };
        if (cur.shapeTruncates.length > 0) {
          shapeChanges = shapeChanges.concat(cur.shapeTruncates);
        }
      }
      await this.shapes.applyTransaction(
        { ...tx, changes: shapeChanges },
        shapeOptions
      );
      if (this.live) {
        const liveTx = { ...tx, changes: cur.liveChanges };
        if (cur.liveLost) {
          await this.live.applyOversizedTransaction(liveTx);
        } else {
          await this.live.applyTransaction(liveTx);
        }
      }
      this.lastStats = stats;
      if (cur.shapeMode !== "memory" || cur.liveLost) {
        this.onEvent?.({ kind: "applied", xid: cur.xid, stats });
      }
    } finally {
      if (this.current === cur) this.current = null;
      cur.spill?.close();
      this.shapes.endTransactionIntake();
      this.live?.endTransactionIntake();
    }
  }

  /** The kept changes in WAL order: the ones in memory, then the ones on disk. */
  private spilledSource(cur: IntakeTx, spill: TxSpillFile): WalChangeSource {
    const inMemory = cur.shapeChanges;
    const size = this.chunkChanges;
    return {
      *chunks(): Generator<WalChange[]> {
        for (let start = 0; start < inMemory.length; start += size) {
          yield inMemory.slice(start, start + size);
        }
        yield* spill.read();
      },
    };
  }
}
