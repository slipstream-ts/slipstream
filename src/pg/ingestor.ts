/**
 * Stateful `pgoutput` transaction assembler.
 *
 * Maintains relation/type caches across WAL frames, buffers operations between
 * `Begin` and `Commit`, detects relation schema changes (`ALTER TABLE`),
 * handles unchanged TOAST column markers (`'u'`), and emits atomic
 * `CommittedTransaction` batches.
 *
 * With `AssemblerCallbacks.onBegin` the changes are not buffered here: they go to a
 * `TransactionChangeSink` one by one, which keeps only what is needed and can move
 * a large transaction to disk (`src/engine/wal-intake.ts`).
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

/**
 * Takes the changes of one transaction as they are decoded, instead of the
 * assembler keeping them all until the commit (#98). Whoever hands out the sink
 * decides what to keep; `CommittedTransaction.changes` is then empty at the commit.
 */
export interface TransactionChangeSink {
  /**
   * False when nobody reads this table: the change is skipped without decoding
   * its row. Optional; without it every change is decoded and pushed.
   */
  wantsRelation?(relation: RelationInfo): boolean;
  /**
   * One decoded change, in WAL order. `wireBytes` is the size of its pgoutput
   * message (0 when the change did not come from a binary frame).
   */
  push(change: WalChange, wireBytes: number): void;
}

export interface AssemblerCallbacks {
  /**
   * Called at `Begin`. Returning a sink makes the assembler hand every change of
   * the transaction to it as it arrives; returning nothing keeps them in
   * `CommittedTransaction.changes` as before.
   */
  onBegin?: (xid: number) => TransactionChangeSink | null | undefined | void;
  onTransaction?: (tx: CommittedTransaction) => void | Promise<void>;
  onSchemaChange?: (event: SchemaChangeEvent) => void | Promise<void>;
  onRelation?: (relation: RelationInfo) => void | Promise<void>;
}

interface InFlightTx {
  xid: number;
  finalLsn: bigint;
  commitTimestampUs: bigint;
  changes: WalChange[];
  sink: TransactionChangeSink | null;
}

const TAG_INSERT = 0x49; // 'I'
const TAG_UPDATE = 0x55; // 'U'
const TAG_DELETE = 0x44; // 'D'

export class PgOutputTransactionAssembler {
  private readonly relations = new Map<number, RelationInfo>();
  private readonly customTypes = new Map<
    number,
    { namespace: string; name: string; isArray?: boolean }
  >();
  private currentTx: InFlightTx | null = null;

  private readonly callbacks: AssemblerCallbacks;

  constructor(callbacks: AssemblerCallbacks = {}) {
    this.callbacks = callbacks;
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
   * Decodes and processes a binary `pgoutput` frame.
   * Synchronous DML frames (`B`, `I`, `U`, `D`, `O`, `M`) resolve without extra async hops.
   */
  pushBinaryFrame(
    payload: Uint8Array
  ): CommittedTransaction | null | Promise<CommittedTransaction | null> {
    // A row change on a table nobody reads is dropped before its row is decoded.
    const sink = this.currentTx?.sink;
    if (sink?.wantsRelation && payload.byteLength >= 5) {
      const tag = payload[0];
      if (tag === TAG_INSERT || tag === TAG_UPDATE || tag === TAG_DELETE) {
        const oid =
          ((payload[1]! << 24) |
            (payload[2]! << 16) |
            (payload[3]! << 8) |
            payload[4]!) >>>
          0;
        const rel = this.relations.get(oid);
        if (rel && !sink.wantsRelation(rel)) {
          return null;
        }
      }
    }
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
      this.applySyncMessage(msg, payload.byteLength);
      return null;
    }
    return this.pushMessage(msg);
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
            if (colName in oldRow) {
              newRow[colName] = oldRow[colName];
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
          {
            kind: "delete",
            relation: rel,
            oldRow,
            keyRow,
          },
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
          commitTimestampUs: msg.commitTimestampUs,
          changes: tx?.changes ?? [],
        };
        await this.callbacks.onTransaction?.(committed);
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
      };
    }
    return this.currentTx;
  }

  private keepChange(tx: InFlightTx, change: WalChange, wireBytes: number): void {
    if (tx.sink) {
      tx.sink.push(change, wireBytes);
    } else {
      tx.changes.push(change);
    }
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

export function relationsHaveSameShape(a: RelationInfo, b: RelationInfo): boolean {
  if (
    a.schema !== b.schema ||
    a.table !== b.table ||
    a.columns.length !== b.columns.length
  ) {
    return false;
  }
  for (let i = 0; i < a.columns.length; i++) {
    const ca = a.columns[i]!;
    const cb = b.columns[i]!;
    if (
      ca.name !== cb.name ||
      ca.typeOid !== cb.typeOid ||
      ca.typeMod !== cb.typeMod
    ) {
      return false;
    }
  }
  return true;
}
