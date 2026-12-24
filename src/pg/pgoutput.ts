/**
 * PostgreSQL `pgoutput` Logical Replication binary decoder and encoder.
 *
 * Implements PostgreSQL logical replication protocol v1 & v2 messages:
 * - `'B'` Begin
 * - `'C'` Commit
 * - `'O'` Origin
 * - `'R'` Relation
 * - `'Y'` Type
 * - `'I'` Insert
 * - `'U'` Update
 * - `'D'` Delete
 * - `'T'` Truncate
 * - `'M'` LogicalDecodingMessage
 */

// `ignoreBOM: true` keeps a leading U+FEFF: it is part of the value (or name), and the
// snapshot path keeps it too. The default removes it, so a replicated row would differ
// from the same row in a snapshot, and a key starting with it would never match.
const textDecoder = new TextDecoder("utf-8", { ignoreBOM: true });
const textEncoder = new TextEncoder();

export type TupleColumnValue =
  | { kind: "null" }
  | { kind: "unchanged" }
  | { kind: "text"; value: string }
  | { kind: "binary"; bytes: Uint8Array };

export interface PgOutputRelationColumn {
  flags: number; // bit 0 (1) = part of replica identity key
  name: string;
  typeOid: number;
  typeMod: number;
}

export type PgOutputMessage =
  | {
      tag: "begin";
      finalLsn: bigint;
      commitTimestampUs: bigint;
      xid: number;
    }
  | {
      tag: "commit";
      flags: number;
      commitLsn: bigint;
      endLsn: bigint;
      commitTimestampUs: bigint;
    }
  | {
      tag: "origin";
      originLsn: bigint;
      name: string;
    }
  | {
      tag: "relation";
      relationOid: number;
      namespace: string;
      relationName: string;
      replicaIdentity: "d" | "n" | "f" | "i";
      columns: PgOutputRelationColumn[];
    }
  | {
      tag: "type";
      typeOid: number;
      namespace: string;
      name: string;
    }
  | {
      tag: "insert";
      relationOid: number;
      newTuple: TupleColumnValue[];
    }
  | {
      tag: "update";
      relationOid: number;
      oldTupleType: "K" | "O" | null;
      oldTuple: TupleColumnValue[] | null;
      newTuple: TupleColumnValue[];
    }
  | {
      tag: "delete";
      relationOid: number;
      oldTupleType: "K" | "O";
      oldTuple: TupleColumnValue[];
    }
  | {
      tag: "truncate";
      options: number;
      cascade: boolean;
      restartIdentity: boolean;
      relationOids: number[];
    }
  | {
      tag: "message";
      transactional: boolean;
      lsn: bigint;
      prefix: string;
      content: Uint8Array;
    }
  | {
      tag: "unsupported";
      data: Uint8Array;
    };

class BinaryReader {
  private readonly buf: Uint8Array;
  private readonly view: DataView;
  private offset = 0;

  constructor(buf: Uint8Array) {
    this.buf = buf;
    this.view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  }

  get remaining(): number {
    return this.buf.byteLength - this.offset;
  }

  private ensure(bytes: number): void {
    if (this.offset + bytes > this.buf.byteLength) {
      throw new RangeError(
        `Unexpected EOF in pgoutput frame: needed ${bytes} bytes at offset ${this.offset}, buffer length ${this.buf.byteLength}`
      );
    }
  }

  peekByte(): number {
    this.ensure(1);
    return this.buf[this.offset]!;
  }

  readUint8(): number {
    this.ensure(1);
    return this.buf[this.offset++]!;
  }

  readChar(): string {
    return String.fromCharCode(this.readUint8());
  }

  readInt16(): number {
    this.ensure(2);
    const v = this.view.getInt16(this.offset, false);
    this.offset += 2;
    return v;
  }

  readInt32(): number {
    this.ensure(4);
    const v = this.view.getInt32(this.offset, false);
    this.offset += 4;
    return v;
  }

  readUint32(): number {
    this.ensure(4);
    const v = this.view.getUint32(this.offset, false);
    this.offset += 4;
    return v;
  }

  readBigInt64(): bigint {
    this.ensure(8);
    const v = this.view.getBigInt64(this.offset, false);
    this.offset += 8;
    return v;
  }

  readBigUint64(): bigint {
    this.ensure(8);
    const v = this.view.getBigUint64(this.offset, false);
    this.offset += 8;
    return v;
  }

  readCString(): string {
    let end = this.offset;
    while (end < this.buf.byteLength && this.buf[end] !== 0) {
      end++;
    }
    if (end >= this.buf.byteLength) {
      throw new RangeError(
        `Unterminated C-string in pgoutput frame starting at offset ${this.offset}`
      );
    }
    const str = textDecoder.decode(this.buf.subarray(this.offset, end));
    this.offset = end + 1;
    return str;
  }

  readBytes(length: number): Uint8Array {
    if (length < 0) {
      throw new RangeError(`Negative byte length ${length} in pgoutput frame`);
    }
    this.ensure(length);
    const slice = this.buf.subarray(this.offset, this.offset + length);
    this.offset += length;
    return slice;
  }
}

const NULL_TUPLE_COL: TupleColumnValue = Object.freeze({ kind: "null" });
const UNCHANGED_TUPLE_COL: TupleColumnValue = Object.freeze({
  kind: "unchanged",
});

/**
 * A column value in a change that cannot be turned into a string: longer than
 * the caller's limit, or longer than the longest string the runtime can hold
 * (a `bytea` of 257 MB, whose text form is hex, or about 512 MB of text; Postgres
 * accepts values up to 1 GB). Thrown instead of the runtime's own error so that
 * the receiver can step over this one change (#308).
 */
export class PgOutputValueTooLargeError extends Error {
  /** Position of the column in the relation. */
  readonly columnIndex: number;
  /** Size of the value's text form on the wire. */
  readonly bytes: number;

  constructor(columnIndex: number, bytes: number) {
    super(
      `A column value of ${bytes} bytes is larger than this server can read`
    );
    this.name = "PgOutputValueTooLargeError";
    this.columnIndex = columnIndex;
    this.bytes = bytes;
  }
}

/**
 * From this size on a failed decode is taken to mean "too long for a string".
 * Decoding valid bytes fails for no other reason, and below it no runtime's
 * limit is in reach.
 */
const LARGE_VALUE_BYTES = 64 * 1024 * 1024;

function readTupleData(
  reader: BinaryReader,
  maxValueBytes: number
): TupleColumnValue[] {
  const numCols = reader.readInt16();
  if (numCols < 0 || numCols > reader.remaining) {
    throw new RangeError(
      `Invalid column count ${numCols} in TupleData for ${reader.remaining} remaining bytes`
    );
  }
  const cols: TupleColumnValue[] = new Array(numCols);
  for (let i = 0; i < numCols; i++) {
    const kindByte = reader.readUint8();
    switch (kindByte) {
      case 0x6e: // 'n'
        cols[i] = NULL_TUPLE_COL;
        break;
      case 0x75: // 'u'
        cols[i] = UNCHANGED_TUPLE_COL;
        break;
      case 0x74: { // 't'
        const len = reader.readInt32();
        if (len > maxValueBytes && len <= reader.remaining) {
          throw new PgOutputValueTooLargeError(i, len);
        }
        const bytes = reader.readBytes(len);
        if (len < LARGE_VALUE_BYTES) {
          cols[i] = { kind: "text", value: textDecoder.decode(bytes) };
        } else {
          let value: string;
          try {
            value = textDecoder.decode(bytes);
          } catch {
            throw new PgOutputValueTooLargeError(i, len);
          }
          cols[i] = { kind: "text", value };
        }
        break;
      }
      case 0x62: { // 'b'
        const len = reader.readInt32();
        if (len > maxValueBytes && len <= reader.remaining) {
          throw new PgOutputValueTooLargeError(i, len);
        }
        const bytes = new Uint8Array(reader.readBytes(len));
        cols[i] = { kind: "binary", bytes };
        break;
      }
      default:
        throw new Error(
          `Unknown TupleData column kind byte '${String.fromCharCode(kindByte)}'`
        );
    }
  }
  return cols;
}

/**
 * Decodes a single `pgoutput` logical replication message payload.
 *
 * A column value of more than `maxValueBytes`, or one the runtime cannot hold as
 * a string, throws `PgOutputValueTooLargeError` before any of it is copied.
 */
export function decodePgOutputMessage(
  payload: Uint8Array,
  maxValueBytes = Number.POSITIVE_INFINITY
): PgOutputMessage {
  const reader = new BinaryReader(payload);
  const msgType = reader.readChar();

  switch (msgType) {
    case "B": {
      const finalLsn = reader.readBigUint64();
      const commitTimestampUs = reader.readBigInt64();
      const xid = reader.readUint32();
      return { tag: "begin", finalLsn, commitTimestampUs, xid };
    }

    case "C": {
      const flags = reader.readUint8();
      const commitLsn = reader.readBigUint64();
      const endLsn = reader.readBigUint64();
      const commitTimestampUs = reader.readBigInt64();
      return { tag: "commit", flags, commitLsn, endLsn, commitTimestampUs };
    }

    case "O": {
      const originLsn = reader.readBigUint64();
      const name = reader.readCString();
      return { tag: "origin", originLsn, name };
    }

    case "R": {
      const relationOid = reader.readUint32();
      const rawNamespace = reader.readCString();
      const namespace = rawNamespace === "" ? "pg_catalog" : rawNamespace;
      const relationName = reader.readCString();
      const replChar = reader.readChar();
      const replicaIdentity =
        replChar === "d" || replChar === "n" || replChar === "f" || replChar === "i"
          ? replChar
          : "d";
      const numCols = reader.readInt16();
      if (numCols < 0 || numCols * 10 > reader.remaining) {
        throw new RangeError(
          `Invalid Relation column count ${numCols} for ${reader.remaining} remaining bytes`
        );
      }
      const columns: PgOutputRelationColumn[] = new Array(numCols);
      for (let i = 0; i < numCols; i++) {
        const flags = reader.readUint8();
        const name = reader.readCString();
        const typeOid = reader.readUint32();
        const typeMod = reader.readInt32();
        columns[i] = { flags, name, typeOid, typeMod };
      }
      return {
        tag: "relation",
        relationOid,
        namespace,
        relationName,
        replicaIdentity,
        columns,
      };
    }

    case "Y": {
      const typeOid = reader.readUint32();
      const rawNamespace = reader.readCString();
      const namespace = rawNamespace === "" ? "pg_catalog" : rawNamespace;
      const name = reader.readCString();
      return { tag: "type", typeOid, namespace, name };
    }

    case "I": {
      const relationOid = reader.readUint32();
      const marker = reader.readChar();
      if (marker !== "N") {
        throw new Error(`Expected 'N' tuple marker in Insert message, got '${marker}'`);
      }
      const newTuple = readTupleData(reader, maxValueBytes);
      return { tag: "insert", relationOid, newTuple };
    }

    case "U": {
      const relationOid = reader.readUint32();
      let oldTupleType: "K" | "O" | null = null;
      let oldTuple: TupleColumnValue[] | null = null;

      let marker = reader.readChar();
      if (marker === "K" || marker === "O") {
        oldTupleType = marker;
        oldTuple = readTupleData(reader, maxValueBytes);
        marker = reader.readChar();
      }
      if (marker !== "N") {
        throw new Error(`Expected 'N' tuple marker in Update message, got '${marker}'`);
      }
      const newTuple = readTupleData(reader, maxValueBytes);
      return {
        tag: "update",
        relationOid,
        oldTupleType,
        oldTuple,
        newTuple,
      };
    }

    case "D": {
      const relationOid = reader.readUint32();
      const marker = reader.readChar();
      if (marker !== "K" && marker !== "O") {
        throw new Error(
          `Expected 'K' or 'O' tuple marker in Delete message, got '${marker}'`
        );
      }
      const oldTuple = readTupleData(reader, maxValueBytes);
      return {
        tag: "delete",
        relationOid,
        oldTupleType: marker,
        oldTuple,
      };
    }

    case "T": {
      const numRelations = reader.readInt32();
      const options = reader.readUint8();
      // Bound the count by the bytes actually present before allocating, so a corrupt
      // frame can't make us preallocate a multi-hundred-MB array.
      if (numRelations < 0 || numRelations * 4 > reader.remaining) {
        throw new RangeError(
          `Invalid Truncate relation count ${numRelations} for ${reader.remaining} remaining bytes`
        );
      }
      const relationOids: number[] = new Array(numRelations);
      for (let i = 0; i < numRelations; i++) {
        relationOids[i] = reader.readUint32();
      }
      return {
        tag: "truncate",
        options,
        cascade: (options & 1) !== 0,
        restartIdentity: (options & 2) !== 0,
        relationOids,
      };
    }

    case "M": {
      const flags = reader.readUint8();
      const lsn = reader.readBigUint64();
      const prefix = reader.readCString();
      const len = reader.readInt32();
      const content = new Uint8Array(reader.readBytes(len));
      return {
        tag: "message",
        transactional: (flags & 1) !== 0,
        lsn,
        prefix,
        content,
      };
    }

    default:
      return {
        tag: "unsupported",
        data: new Uint8Array(payload),
      };
  }
}

// ============================================================================
// Binary Encoder (for testing, WAL forwarding, and mock Postgres servers)
// ============================================================================

class BinaryWriter {
  private chunks: Uint8Array[] = [];
  private totalLength = 0;

  writeUint8(v: number): void {
    const b = new Uint8Array(1);
    b[0] = v & 0xff;
    this.push(b);
  }

  writeChar(c: string): void {
    this.writeUint8(c.charCodeAt(0));
  }

  writeInt16(v: number): void {
    const b = new Uint8Array(2);
    new DataView(b.buffer).setInt16(0, v, false);
    this.push(b);
  }

  writeInt32(v: number): void {
    const b = new Uint8Array(4);
    new DataView(b.buffer).setInt32(0, v, false);
    this.push(b);
  }

  writeUint32(v: number): void {
    const b = new Uint8Array(4);
    new DataView(b.buffer).setUint32(0, v >>> 0, false);
    this.push(b);
  }

  writeBigInt64(v: bigint): void {
    const b = new Uint8Array(8);
    new DataView(b.buffer).setBigInt64(0, v, false);
    this.push(b);
  }

  writeBigUint64(v: bigint): void {
    const b = new Uint8Array(8);
    new DataView(b.buffer).setBigUint64(0, v, false);
    this.push(b);
  }

  writeCString(s: string): void {
    const encoded = textEncoder.encode(s);
    const b = new Uint8Array(encoded.byteLength + 1);
    b.set(encoded, 0);
    b[encoded.byteLength] = 0;
    this.push(b);
  }

  writeBytes(bytes: Uint8Array): void {
    this.push(bytes);
  }

  private push(chunk: Uint8Array): void {
    this.chunks.push(chunk);
    this.totalLength += chunk.byteLength;
  }

  toUint8Array(): Uint8Array {
    const out = new Uint8Array(this.totalLength);
    let offset = 0;
    for (const c of this.chunks) {
      out.set(c, offset);
      offset += c.byteLength;
    }
    return out;
  }
}

function writeTupleData(writer: BinaryWriter, cols: TupleColumnValue[]): void {
  writer.writeInt16(cols.length);
  for (const col of cols) {
    switch (col.kind) {
      case "null":
        writer.writeChar("n");
        break;
      case "unchanged":
        writer.writeChar("u");
        break;
      case "text": {
        writer.writeChar("t");
        const bytes = textEncoder.encode(col.value);
        writer.writeInt32(bytes.byteLength);
        writer.writeBytes(bytes);
        break;
      }
      case "binary": {
        writer.writeChar("b");
        writer.writeInt32(col.bytes.byteLength);
        writer.writeBytes(col.bytes);
        break;
      }
    }
  }
}

export function encodePgOutputMessage(msg: PgOutputMessage): Uint8Array {
  const w = new BinaryWriter();

  switch (msg.tag) {
    case "begin":
      w.writeChar("B");
      w.writeBigUint64(msg.finalLsn);
      w.writeBigInt64(msg.commitTimestampUs);
      w.writeUint32(msg.xid);
      break;

    case "commit":
      w.writeChar("C");
      w.writeUint8(msg.flags);
      w.writeBigUint64(msg.commitLsn);
      w.writeBigUint64(msg.endLsn);
      w.writeBigInt64(msg.commitTimestampUs);
      break;

    case "origin":
      w.writeChar("O");
      w.writeBigUint64(msg.originLsn);
      w.writeCString(msg.name);
      break;

    case "relation":
      w.writeChar("R");
      w.writeUint32(msg.relationOid);
      w.writeCString(msg.namespace === "pg_catalog" ? "" : msg.namespace);
      w.writeCString(msg.relationName);
      w.writeChar(msg.replicaIdentity);
      w.writeInt16(msg.columns.length);
      for (const col of msg.columns) {
        w.writeUint8(col.flags);
        w.writeCString(col.name);
        w.writeUint32(col.typeOid);
        w.writeInt32(col.typeMod);
      }
      break;

    case "type":
      w.writeChar("Y");
      w.writeUint32(msg.typeOid);
      w.writeCString(msg.namespace === "pg_catalog" ? "" : msg.namespace);
      w.writeCString(msg.name);
      break;

    case "insert":
      w.writeChar("I");
      w.writeUint32(msg.relationOid);
      w.writeChar("N");
      writeTupleData(w, msg.newTuple);
      break;

    case "update":
      w.writeChar("U");
      w.writeUint32(msg.relationOid);
      if (msg.oldTupleType && msg.oldTuple) {
        w.writeChar(msg.oldTupleType);
        writeTupleData(w, msg.oldTuple);
      }
      w.writeChar("N");
      writeTupleData(w, msg.newTuple);
      break;

    case "delete":
      w.writeChar("D");
      w.writeUint32(msg.relationOid);
      w.writeChar(msg.oldTupleType);
      writeTupleData(w, msg.oldTuple);
      break;

    case "truncate":
      w.writeChar("T");
      w.writeInt32(msg.relationOids.length);
      w.writeUint8(
        msg.options | (msg.cascade ? 1 : 0) | (msg.restartIdentity ? 2 : 0)
      );
      for (const oid of msg.relationOids) {
        w.writeUint32(oid);
      }
      break;

    case "message":
      w.writeChar("M");
      w.writeUint8(msg.transactional ? 1 : 0);
      w.writeBigUint64(msg.lsn);
      w.writeCString(msg.prefix);
      w.writeInt32(msg.content.byteLength);
      w.writeBytes(msg.content);
      break;

    case "unsupported":
      w.writeBytes(msg.data);
      break;
  }

  return w.toUint8Array();
}
