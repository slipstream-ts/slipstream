/**
 * Stateful `pgoutput` transaction assembler.
 *
 * Maintains relation/type caches across WAL frames, buffers operations between
 * `Begin` and `Commit`, detects relation schema changes (`ALTER TABLE`),
 * handles unchanged TOAST column markers (`'u'`), and emits atomic
 * `CommittedTransaction` batches.
 */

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

const EMPTY_UNCHANGED_SET: Set<string> = new Set();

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
  onTransaction?: (tx: CommittedTransaction) => void | Promise<void>;
  onSchemaChange?: (event: SchemaChangeEvent) => void | Promise<void>;
  onRelation?: (relation: RelationInfo) => void | Promise<void>;
}

interface InFlightTx {
  xid: number;
  finalLsn: bigint;
  commitTimestampUs: bigint;
  changes: WalChange[];
}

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
      this.applySyncMessage(msg);
      return null;
    }
    return this.pushMessage(msg);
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
      case "type": {
        this.customTypes.set(msg.typeOid, {
          namespace: msg.namespace,
          name: msg.name,
          isArray: msg.name.startsWith("_"),
        });
        return null;
      }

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

      case "begin": {
        this.currentTx = {
          xid: msg.xid,
          finalLsn: msg.finalLsn,
          commitTimestampUs: msg.commitTimestampUs,
          changes: [],
        };
        return null;
      }

      case "origin":
      case "message":
      case "unsupported": {
        return null;
      }

      case "insert": {
        const tx = this.ensureTx();
        const rel = this.requireRelation(msg.relationOid);
        const { row } = decodeTupleToRow(rel, msg.newTuple);
        tx.changes.push({
          kind: "insert",
          relation: rel,
          newRow: row,
        });
        return null;
      }

      case "update": {
        const tx = this.ensureTx();
        const rel = this.requireRelation(msg.relationOid);
        let oldRow: RowData | null = null;
        let keyRow: RowData | null = null;

        if (msg.oldTuple && msg.oldTupleType === "O") {
          oldRow = decodeTupleToRow(rel, msg.oldTuple).row;
        } else if (msg.oldTuple && msg.oldTupleType === "K") {
          keyRow = decodeTupleToRow(rel, msg.oldTuple, true).row;
        }

        const { row: newRow, unchangedColumns } = decodeTupleToRow(
          rel,
          msg.newTuple
        );

        // Fill in unchanged TOAST columns from oldRow if REPLICA IDENTITY FULL provided them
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
        return null;
      }

      case "delete": {
        const tx = this.ensureTx();
        const rel = this.requireRelation(msg.relationOid);
        let oldRow: RowData | null = null;
        let keyRow: RowData | null = null;

        if (msg.oldTupleType === "O") {
          oldRow = decodeTupleToRow(rel, msg.oldTuple).row;
        } else {
          keyRow = decodeTupleToRow(rel, msg.oldTuple, true).row;
        }

        tx.changes.push({
          kind: "delete",
          relation: rel,
          oldRow,
          keyRow,
        });
        return null;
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
