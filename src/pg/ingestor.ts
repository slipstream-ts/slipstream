/**
 * Stateful `pgoutput` transaction assembler.
 *
 * Maintains relation/type caches across WAL frames, buffers operations between
 * `Begin` and `Commit`, detects relation schema changes (`ALTER TABLE`),
 * handles unchanged TOAST column markers (`'u'`), and emits atomic
 * `CommittedTransaction` batches.
 */

import { TransactionSpill } from "./spill.ts";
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
import {
  decodePgOutputMessage,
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

export interface AssemblerCallbacks {
  /** Optional binary replication budget. Consumers must honor refetchTables at commit. */
  maxTransactionBytes?: number;
  /** Pass a temporary spool to onTransaction. It is closed when the callback settles. */
  spillTransactions?: boolean;
  onTransaction?: (tx: CommittedTransaction, spill?: TransactionSpill) => void | Promise<void>;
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
  estimatedBytes?: number;
  refetchTables?: Set<string>;
  skippedFrames?: number;
  spill?: TransactionSpill;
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
    const msg = decodePgOutputMessage(payload);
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
      if (this.callbacks.maxTransactionBytes && (msg.tag === "insert" ||
          msg.tag === "update" || msg.tag === "delete" || msg.tag === "truncate")) {
        const draining = this.applyBudgetedChange(msg, payload.byteLength, this.callbacks.maxTransactionBytes);
        if (draining) return draining;
      } else {
        this.applySyncMessage(msg);
      }
      const tx = this.currentTx;
      const count = tx?.skippedFrames ?? tx?.changes.length ?? 0;
      if (
        count > 0 && (count & MID_TX_YIELD_CHECK_MASK) === 0 &&
        this.turns.due()
      ) {
        return this.turns.yield().then(() => null);
      }
      return null;
    }
    return this.pushMessage(msg);
  }

  private applyBudgetedChange(
    msg: Extract<PgOutputMessage, { tag: "insert" | "update" | "delete" | "truncate" }>,
    bytes: number,
    limit: number
  ): void | Promise<null> {
    const tx = this.ensureTx();
    // Estimate decoded strings, column slots and per-change objects.
    if (!tx.refetchTables) {
      const columns =
        msg.tag === "truncate"
          ? msg.relationOids.length
          : this.requireRelation(msg.relationOid).columns.length;
      tx.estimatedBytes = (tx.estimatedBytes ?? 0) + bytes * 2 + 256 + columns * 64;
      if (tx.estimatedBytes <= limit) {
        this.applySyncMessage(msg);
        return;
      }
      tx.refetchTables = new Set();
      if (this.callbacks.spillTransactions) tx.spill = new TransactionSpill();
      return this.spillPrefix(tx, msg);
    }
    this.recordOverflow(tx, msg);
  }

  private recordOverflow(
    tx: InFlightTx,
    msg: Extract<PgOutputMessage, { tag: "insert" | "update" | "delete" | "truncate" }>
  ): void {
    if (tx.spill) {
      this.applySyncMessage(msg);
      if (!tx.spill.append(tx.changes.pop()!)) this.discardSpill();
    }
    tx.skippedFrames = (tx.skippedFrames ?? 0) + 1;
    if (msg.tag === "truncate") {
      for (const oid of msg.relationOids) {
        const rel = this.requireRelation(oid);
        tx.refetchTables!.add(`${rel.schema}.${rel.table}`);
      }
    } else {
      const rel = this.requireRelation(msg.relationOid);
      tx.refetchTables!.add(`${rel.schema}.${rel.table}`);
    }
  }

  private async spillPrefix(
    tx: InFlightTx,
    msg: Extract<PgOutputMessage, { tag: "insert" | "update" | "delete" | "truncate" }>
  ): Promise<null> {
    tx.skippedFrames = tx.changes.length;
    for (let i = 0; i < tx.changes.length; i++) {
      const change = tx.changes[i]!;
      const relations = change.kind === "truncate" ? change.relations : [change.relation];
      for (const rel of relations) tx.refetchTables!.add(rel.schema + "." + rel.table);
      if (tx.spill && !tx.spill.append(change)) this.discardSpill();
      if ((i & 255) === 255) await this.turns.yieldIfDue();
    }
    tx.changes = [];
    // The frame that crossed the threshold is not part of the prefix.
    this.recordOverflow(tx, msg);
    return null;
  }

  discardSpill(): void {
    const tx = this.currentTx;
    if (tx?.spill) {
      tx.spill.close();
      tx.spill = undefined;
    }
  }

  private applySyncMessage(
    msg: Exclude<PgOutputMessage, { tag: "relation" } | { tag: "commit" }>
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
        this.discardSpill();
        this.currentTx = {
          xid: msg.xid,
          finalLsn: msg.finalLsn,
          commitTimestampUs: msg.commitTimestampUs,
          changes: [],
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
        tx.changes.push({
          kind: "insert",
          relation: rel,
          newRow: decodeTupleRowOnly(rel, msg.newTuple),
        });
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
            if (colName in oldRow) {
              newRow[colName] = oldRow[colName];
            }
          }
        }

        tx.changes.push({
          kind: "update",
          relation: rel,
          oldRow,
          keyRow,
          newRow,
          unchangedToastColumns: unchangedColumns,
        });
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

        tx.changes.push({
          kind: "delete",
          relation: rel,
          oldRow,
          keyRow,
        });
        return;
      }
      case "truncate": {
        const tx = this.ensureTx();
        const relations = msg.relationOids.map((oid) =>
          this.requireRelation(oid)
        );
        tx.changes.push({
          kind: "truncate",
          relations,
          cascade: msg.cascade,
          restartIdentity: msg.restartIdentity,
        });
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
          const hasTruePrevPk =
            prevRel !== undefined &&
            prevRel.columns.some((pc) => pc.isKey) &&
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
          ...(tx?.refetchTables ? { refetchTables: tx.refetchTables } : {}),
        };
        try {
          await this.turns.yieldIfDue();
          await this.callbacks.onTransaction?.(committed, tx?.spill);
        } finally {
          tx?.spill?.close();
        }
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
          row[colMeta.name] = null;
        }
        break;
      case "unchanged":
        break;
      case "text":
        row[colMeta.name] = normalizeWireValue(
          cell.value,
          colMeta.typeName,
          colMeta.dimensions ?? 0
        );
        break;
      case "binary":
        row[colMeta.name] = bytesToPgHexBytea(cell.bytes);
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
          row[colMeta.name] = null;
        }
        break;
      }
      case "unchanged": {
        if (!unchangedColumns) unchangedColumns = new Set<string>();
        unchangedColumns.add(colMeta.name);
        break;
      }
      case "text": {
        row[colMeta.name] = normalizeWireValue(
          cell.value,
          colMeta.typeName,
          colMeta.dimensions ?? 0
        );
        break;
      }
      case "binary": {
        row[colMeta.name] = bytesToPgHexBytea(cell.bytes);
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
