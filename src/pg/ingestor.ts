/**
 * Stateful `pgoutput` transaction assembler.
 *
 * Maintains relation/type caches across WAL frames, buffers operations between
 * `Begin` and `Commit`, detects relation schema changes (`ALTER TABLE`),
 * handles unchanged TOAST column markers (`'u'`), and emits atomic
 * `CommittedTransaction` batches.
 */

import { Buffer } from "node:buffer";
import type {
  CommittedTransaction,
  RelationColumn,
  RelationInfo,
  RowData,
  WalChange,
} from "../types.ts";
import {
  normalizeWireValue,
  resolvePgTypeOid,
} from "./oids.ts";
import { BacklogPacer, TurnBudget } from "../event-loop.ts";
import { hasOwn, setOwn } from "../own-keys.ts";
import {
  decodePgOutputMessage,
  PgOutputValueTooLargeError,
  type PgOutputMessage,
  type TupleColumnValue,
} from "./pgoutput.ts";

const EMPTY_UNCHANGED_SET: Set<string> = (() => {
  const s = new Set<string>();
  const deny = (): never => {
    throw new TypeError("Cannot mutate shared EMPTY_UNCHANGED_SET");
  };
  s.add = deny;
  s.delete = deny;
  s.clear = deny;
  return Object.freeze(s);
})();

function bytesToPgHexBytea(bytes: Uint8Array): string {
  return (
    "\\x" +
    Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString(
      "hex"
    )
  );
}

export interface SchemaChangeEvent {
  previous: RelationInfo;
  current: RelationInfo;
}

/**
 * Receives the changes of one transaction as they are decoded, in place of the
 * assembler keeping them all until the commit. With a sink the assembler holds
 * nothing of a transaction but its header, so its memory does not grow with the
 * transaction (issue #98).
 */
export interface TransactionChangeSink {
  /**
   * False when nothing wants changes to this relation: the assembler then drops
   * the frame before decoding its row. Must not change its answer for a relation
   * within one transaction in a way that loses a wanted change (answering `true`
   * more often is always safe).
   */
  wantsRelation?(relation: RelationInfo): boolean;
  /** One decoded change, with the size of its frame on the wire. */
  push(change: WalChange, wireBytes: number): void;
  /**
   * The largest column value, in bytes of its text form, that is decoded for this
   * transaction. Default: whatever the runtime can hold as a string.
   */
  maxValueBytes?: number;
  /**
   * A change to this relation arrived that cannot be decoded, because one of its
   * values is larger than `maxValueBytes` or than the runtime can hold. Nothing
   * of the change is known but its table. Without this method such a change ends
   * the stream with an error (#308).
   */
  unreadable?(relation: RelationInfo, value: UnreadableValue): void;
}

/** Which value made a change unreadable. */
export interface UnreadableValue {
  /** Name of the column, when the relation has one at that position. */
  column: string | null;
  /** Size of the value's text form on the wire. */
  bytes: number;
}

export interface AssemblerCallbacks {
  /**
   * Called when a transaction starts. Returning a sink makes the assembler hand
   * each change to it as it arrives; `CommittedTransaction.changes` is then empty
   * and the receiver of `onTransaction` gets the changes from its sink.
   */
  onBegin?: (xid: number) => TransactionChangeSink | null | undefined | void;
  onTransaction?: (tx: CommittedTransaction) => void | Promise<void>;
  onSchemaChange?: (event: SchemaChangeEvent) => void | Promise<void>;
  onRelation?: (relation: RelationInfo) => void | Promise<void>;
  /**
   * How long (ms) a run of queued frames may keep the event loop before the assembler
   * lets other work in (default `DEFAULT_TURN_BUDGET_MS`; `0` never yields). See
   * `pushBinaryFrame`.
   */
  turnBudgetMs?: number;
  /**
   * How long (ms) live readers may be held while this assembler works through a
   * backlog (default `DEFAULT_BACKLOG_HOLD_MS`; `0` never holds). See `backlog`.
   */
  backlogHoldMs?: number;
}

/**
 * Inside one large transaction, check the turn budget once per this many changes.
 * A power of two minus one, used as a mask. Small transactions never yield mid-way.
 */
const MID_TX_YIELD_CHECK_MASK = 1023;

interface InFlightTx {
  xid: number;
  finalLsn: bigint;
  commitTimestampUs: bigint;
  changes: WalChange[];
  /** Takes the changes in place of `changes` when the receiver asked for them. */
  sink: TransactionChangeSink | null;
  /** Change frames seen so far (kept, handed to the sink, or skipped). */
  seen: number;
}

export class PgOutputTransactionAssembler {
  private readonly relations = new Map<number, RelationInfo>();
  private readonly customTypes = new Map<
    number,
    { namespace: string; name: string; isArray?: boolean }
  >();
  private currentTx: InFlightTx | null = null;

  private readonly callbacks: AssemblerCallbacks;
  private readonly turns: TurnBudget;
  /**
   * Tells live readers whether this assembler has a backlog of frames, so that they
   * answer clients once per window instead of once per transaction while it drains.
   */
  readonly backlog: BacklogPacer;

  constructor(callbacks: AssemblerCallbacks = {}) {
    this.callbacks = callbacks;
    this.backlog = new BacklogPacer(callbacks.backlogHoldMs);
    this.turns = new TurnBudget(callbacks.turnBudgetMs, {
      onYield: () => this.backlog.noteBacklog(),
      onIdleTurn: () => this.backlog.noteCaughtUp(),
    });
  }

  getRelation(oid: number): RelationInfo | undefined {
    return this.relations.get(oid);
  }

  getRelationByName(schema: string, table: string): RelationInfo | undefined {
    for (const rel of this.relations.values()) {
      if (rel.schema === schema && rel.table === table) {
        return rel;
      }
    }
    return undefined;
  }

  seedRelation(rel: RelationInfo): void {
    this.relations.set(rel.oid, rel);
  }

  /**
   * True between a transaction's `Begin` (or its first change) and its `Commit`.
   * While one is open, part of a transaction has arrived but nothing of it is
   * stored yet, so no position past its start may be reported as flushed.
   */
  hasOpenTransaction(): boolean {
    return this.currentTx !== null;
  }

  /**
   * Decodes and processes a binary `pgoutput` frame.
   * Synchronous DML frames (`B`, `I`, `U`, `D`, `O`, `M`) resolve without extra async hops.
   *
   * Yielding: while Postgres has frames queued, the replication loop never waits for
   * I/O, so without help a burst of WAL keeps the event loop (and every HTTP request)
   * until it is all applied. The assembler therefore gives the event loop a turn once
   * a run of frames has used its turn budget, at two kinds of points only:
   * - before a commit is applied and after it has been fully applied (`onTransaction`
   *   settled), and
   * - between the change frames of a large transaction (every 1,024 changes), before
   *   anything of it is applied.
   * Both are frame boundaries, where the loop already gives way whenever the next
   * frame has not arrived yet, so this changes when other work runs but not what any
   * of it can observe: a transaction is still applied in one piece, in commit order.
   */
  pushBinaryFrame(
    payload: Uint8Array
  ): CommittedTransaction | null | Promise<CommittedTransaction | null> {
    // Starts timing a run of frames (or notes that one is still going).
    this.turns.due();
    const open = this.currentTx;
    if (open !== null && open.sink?.wantsRelation && payload.length >= 5) {
      // Insert ('I'), Update ('U') and Delete ('D') frames carry the relation OID
      // in bytes 1-4. A frame for a relation nothing reads is dropped here, before
      // its row is decoded.
      const tag = payload[0];
      if (tag === 0x49 || tag === 0x55 || tag === 0x44) {
        const oid =
          ((payload[1]! << 24) |
            (payload[2]! << 16) |
            (payload[3]! << 8) |
            payload[4]!) >>>
          0;
        const rel = this.relations.get(oid);
        if (rel !== undefined && !open.sink.wantsRelation(rel)) {
          return this.afterChangeFrame(open);
        }
      }
    }
    let msg: PgOutputMessage;
    try {
      msg = decodePgOutputMessage(payload, open?.sink?.maxValueBytes);
    } catch (err) {
      if (err instanceof PgOutputValueTooLargeError) {
        return this.unreadableChangeFrame(payload, err);
      }
      throw err;
    }
    if (
      msg.tag === "insert" ||
      msg.tag === "update" ||
      msg.tag === "delete" ||
      msg.tag === "begin" ||
      msg.tag === "truncate" ||
      msg.tag === "type" ||
      msg.tag === "origin" ||
      msg.tag === "message" ||
      msg.tag === "unsupported"
    ) {
      this.applySyncMessage(msg, payload.length);
      const tx = this.currentTx;
      if (
        tx !== null &&
        (msg.tag === "insert" ||
          msg.tag === "update" ||
          msg.tag === "delete" ||
          msg.tag === "truncate")
      ) {
        return this.afterChangeFrame(tx);
      }
      return null;
    }
    return this.pushMessage(msg);
  }

  /**
   * A change frame with a value that cannot be decoded. The stream must get past
   * it: Postgres would send the same frame again after every reconnect. The sink
   * is told which table it was, so that whatever reads the table can be given up;
   * with no sink to tell, the error stands.
   */
  private unreadableChangeFrame(
    payload: Uint8Array,
    err: PgOutputValueTooLargeError
  ): null | Promise<null> {
    const tx = this.ensureTx();
    const oid =
      ((payload[1]! << 24) |
        (payload[2]! << 16) |
        (payload[3]! << 8) |
        payload[4]!) >>>
      0;
    const rel = this.requireRelation(oid);
    const column = rel.columns[err.columnIndex]?.name ?? null;
    if (!tx.sink?.unreadable) {
      throw new Error(
        `A value of ${err.bytes} bytes in "${rel.schema}"."${rel.table}"${
          column === null ? "" : ` (column "${column}")`
        } is larger than this server can read`
      );
    }
    tx.sink.unreadable(rel, { column, bytes: err.bytes });
    return this.afterChangeFrame(tx);
  }

  /**
   * Counts one change frame of the open transaction and, every 1,024 of them,
   * gives the event loop a turn when the budget is used up. Counts frames, not
   * kept changes: with a sink nothing is kept, and skipped frames cost time too.
   */
  private afterChangeFrame(tx: InFlightTx): null | Promise<null> {
    tx.seen++;
    if ((tx.seen & MID_TX_YIELD_CHECK_MASK) === 0 && this.turns.due()) {
      return this.turns.yield().then(() => null);
    }
    return null;
  }

  private keepChange(tx: InFlightTx, change: WalChange, wireBytes: number): void {
    if (tx.sink !== null) {
      tx.sink.push(change, wireBytes);
    } else {
      tx.changes.push(change);
    }
  }

  private applySyncMessage(
    msg: Exclude<PgOutputMessage, { tag: "relation" } | { tag: "commit" }>,
    wireBytes = 0
  ): void {
    switch (msg.tag) {
      case "type": {
        this.customTypes.set(msg.typeOid, {
          namespace: msg.namespace,
          name: msg.name,
          isArray: msg.name.startsWith("_"),
        });
        return;
      }
      case "begin": {
        this.currentTx = {
          xid: msg.xid,
          finalLsn: msg.finalLsn,
          commitTimestampUs: msg.commitTimestampUs,
          changes: [],
          sink: this.callbacks.onBegin?.(msg.xid) ?? null,
          seen: 0,
        };
        return;
      }
      case "origin":
      case "message":
      case "unsupported":
        return;
      case "insert": {
        const tx = this.ensureTx();
        const rel = this.requireRelation(msg.relationOid);
        this.keepChange(
          tx,
          {
            kind: "insert",
            relation: rel,
            newRow: decodeTupleRowOnly(rel, msg.newTuple),
          },
          wireBytes
        );
        return;
      }
      case "update": {
        const tx = this.ensureTx();
        const rel = this.requireRelation(msg.relationOid);
        let oldRow: RowData | null = null;
        let keyRow: RowData | null = null;

        if (msg.oldTuple && msg.oldTupleType === "O") {
          oldRow = decodeTupleRowOnly(rel, msg.oldTuple);
        } else if (msg.oldTuple && msg.oldTupleType === "K") {
          keyRow = decodeTupleRowOnly(rel, msg.oldTuple, true);
        }

        const { row: newRow, unchangedColumns } = decodeTupleToRow(
          rel,
          msg.newTuple
        );

        if (oldRow && unchangedColumns.size > 0) {
          for (const colName of unchangedColumns) {
            if (hasOwn(oldRow, colName)) {
              setOwn(newRow, colName, oldRow[colName]);
            }
          }
        }

        this.keepChange(
          tx,
          {
            kind: "update",
            relation: rel,
            oldRow,
            keyRow,
            newRow,
            unchangedToastColumns: unchangedColumns,
          },
          wireBytes
        );
        return;
      }
      case "delete": {
        const tx = this.ensureTx();
        const rel = this.requireRelation(msg.relationOid);
        let oldRow: RowData | null = null;
        let keyRow: RowData | null = null;

        if (msg.oldTupleType === "O") {
          oldRow = decodeTupleRowOnly(rel, msg.oldTuple);
        } else {
          keyRow = decodeTupleRowOnly(rel, msg.oldTuple, true);
        }

        this.keepChange(
          tx,
          { kind: "delete", relation: rel, oldRow, keyRow },
          wireBytes
        );
        return;
      }
      case "truncate": {
        const tx = this.ensureTx();
        const relations = msg.relationOids.map((oid) =>
          this.requireRelation(oid)
        );
        this.keepChange(
          tx,
          {
            kind: "truncate",
            relations,
            cascade: msg.cascade,
            restartIdentity: msg.restartIdentity,
          },
          wireBytes
        );
        return;
      }
    }
  }

  /**
   * Processes an already-decoded `PgOutputMessage`.
   */
  async pushMessage(msg: PgOutputMessage): Promise<CommittedTransaction | null> {
    switch (msg.tag) {
      case "relation": {
        const prevRel = this.relations.get(msg.relationOid);
        // A new OID under a name that is already tracked means the old table was
        // dropped (or renamed away) and another one was created in its place.
        // Shapes built on the old table must not receive this table's changes.
        let replacedRel: RelationInfo | undefined;
        if (!prevRel) {
          for (const known of this.relations.values()) {
            if (
              known.schema === msg.namespace &&
              known.table === msg.relationName &&
              typeof known.oid === "number" &&
              known.oid > 0 &&
              known.oid !== msg.relationOid
            ) {
              replacedRel = known;
              break;
            }
          }
          if (replacedRel) {
            this.relations.delete(replacedRel.oid);
          }
        }
        let pkCounter = 0;
        const columns: RelationColumn[] = msg.columns.map((c, idx) => {
          const { typeName, dimensions, isBuiltin } = resolvePgTypeOid(
            c.typeOid,
            this.customTypes
          );
          const prevCol = prevRel?.columns.find(
            (pc) => pc.name === c.name && pc.typeOid === c.typeOid
          );

          // Under REPLICA IDENTITY FULL ('f'), pgoutput sets flags=1 on ALL columns.
          // Preserve catalog-inspected PK metadata if we already know the true PKs,
          // and default newly added columns to isKey=false.
          // A known table without any key column has no primary key: taking the flags would
          // make its whole row a unique key and merge its duplicate rows.
          const hasTruePrevPk =
            prevRel !== undefined &&
            (prevRel.columns.length === 1 ||
              !prevRel.columns.every((pc) => pc.isKey));

          const isKey =
            msg.replicaIdentity === "f" && hasTruePrevPk
              ? (prevCol?.isKey ?? false)
              : (c.flags & 1) !== 0;

          const col: RelationColumn = {
            name: c.name,
            typeOid: c.typeOid,
            typeName: prevCol?.typeName && prevCol.typeName !== "text" ? prevCol.typeName : typeName,
            typeMod: c.typeMod,
            isKey,
            notNull: prevCol?.notNull,
            dimensions: Math.max(dimensions, prevCol?.dimensions ?? 0),
            isBuiltinType: prevCol?.isBuiltinType ?? isBuiltin,
          };
          if (isKey) {
            col.pkIndex = prevCol?.pkIndex ?? pkCounter++;
          }
          return col;
        });

        const nextRel: RelationInfo = {
          oid: msg.relationOid,
          schema: msg.namespace,
          table: msg.relationName,
          replicaIdentity: msg.replicaIdentity,
          relkind: prevRel?.relkind,
          parent: prevRel?.parent,
          children: prevRel?.children,
          columns,
        };

        this.relations.set(msg.relationOid, nextRel);

        if (prevRel && !relationsHaveSameShape(prevRel, nextRel)) {
          await this.callbacks.onSchemaChange?.({
            previous: prevRel,
            current: nextRel,
          });
        } else if (replacedRel) {
          await this.callbacks.onSchemaChange?.({
            previous: replacedRel,
            current: nextRel,
          });
        }
        await this.callbacks.onRelation?.(nextRel);
        return null;
      }

      case "commit": {
        const tx = this.currentTx;
        this.currentTx = null;
        const committed: CommittedTransaction = {
          xid: tx?.xid ?? 0,
          lsn: msg.endLsn > 0n ? msg.endLsn : msg.commitLsn,
          commitRecordLsn: msg.commitLsn,
          commitTimestampUs: msg.commitTimestampUs,
          changes: tx?.changes ?? [],
        };
        await this.turns.yieldIfDue();
        await this.callbacks.onTransaction?.(committed);
        await this.turns.yieldIfDue();
        return committed;
      }

      default: {
        this.applySyncMessage(msg);
        return null;
      }
    }
  }

  private ensureTx(): InFlightTx {
    if (!this.currentTx) {
      this.currentTx = {
        xid: 0,
        finalLsn: 0n,
        commitTimestampUs: 0n,
        changes: [],
        sink: this.callbacks.onBegin?.(0) ?? null,
        seen: 0,
      };
    }
    return this.currentTx;
  }

  private requireRelation(oid: number): RelationInfo {
    const rel = this.relations.get(oid);
    if (!rel) {
      throw new Error(
        `Received DML for unknown relation OID ${oid} before Relation message`
      );
    }
    return rel;
  }
}

function decodeTupleRowOnly(
  rel: RelationInfo,
  tuple: TupleColumnValue[],
  onlyDefinedCols = false
): RowData {
  const row: RowData = {};
  const count = Math.min(rel.columns.length, tuple.length);
  for (let i = 0; i < count; i++) {
    const colMeta = rel.columns[i]!;
    const cell = tuple[i]!;
    switch (cell.kind) {
      case "null":
        if (!onlyDefinedCols || colMeta.isKey) {
          setOwn(row, colMeta.name, null);
        }
        break;
      case "unchanged":
        break;
      case "text":
        setOwn(
          row,
          colMeta.name,
          normalizeWireValue(cell.value, colMeta.typeName, colMeta.dimensions ?? 0)
        );
        break;
      case "binary":
        setOwn(row, colMeta.name, bytesToPgHexBytea(cell.bytes));
        break;
    }
  }
  return row;
}

function decodeTupleToRow(
  rel: RelationInfo,
  tuple: TupleColumnValue[],
  onlyDefinedCols = false
): { row: RowData; unchangedColumns: Set<string> } {
  const row: RowData = {};
  let unchangedColumns: Set<string> | null = null;
  const count = Math.min(rel.columns.length, tuple.length);

  for (let i = 0; i < count; i++) {
    const colMeta = rel.columns[i]!;
    const cell = tuple[i]!;

    switch (cell.kind) {
      case "null": {
        if (!onlyDefinedCols || colMeta.isKey) {
          setOwn(row, colMeta.name, null);
        }
        break;
      }
      case "unchanged": {
        if (!unchangedColumns) unchangedColumns = new Set<string>();
        unchangedColumns.add(colMeta.name);
        break;
      }
      case "text": {
        setOwn(
          row,
          colMeta.name,
          normalizeWireValue(cell.value, colMeta.typeName, colMeta.dimensions ?? 0)
        );
        break;
      }
      case "binary": {
        setOwn(row, colMeta.name, bytesToPgHexBytea(cell.bytes));
        break;
      }
    }
  }

  return {
    row,
    unchangedColumns: unchangedColumns ?? EMPTY_UNCHANGED_SET,
  };
}

export function sameWireColumn(
  a: RelationColumn,
  b: Pick<RelationColumn, "name" | "typeOid" | "typeMod">
): boolean {
  return a.name === b.name && a.typeOid === b.typeOid && a.typeMod === b.typeMod;
}

export function relationsHaveSameShape(a: RelationInfo, b: RelationInfo): boolean {
  if (
    a.schema !== b.schema ||
    a.table !== b.table ||
    a.columns.length !== b.columns.length
  ) {
    return false;
  }
  for (let i = 0; i < a.columns.length; i++) {
    if (!sameWireColumn(a.columns[i]!, b.columns[i]!)) return false;
  }
  return true;
}
