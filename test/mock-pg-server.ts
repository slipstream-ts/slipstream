/**
 * Real TCP Mock PostgreSQL v3 Wire & `pgoutput` Logical Replication Server (`node:net`).
 *
 * Speaks authentic PostgreSQL v3 framing:
 * - StartupMessage (`replication=database` and regular SQL connections)
 * - Auth modes: `trust`, `cleartext`, `md5`, and full RFC 5802 `scram-sha-256`
 * - Catalog introspection (`pg_class`, `pg_attribute`) & `REPEATABLE READ` snapshot queries
 * - `CREATE_REPLICATION_SLOT` & `START_REPLICATION` (`CopyBothResponse` `'W'`)
 * - Streams real binary `pgoutput` `XLogData` (`'w'`) and `PrimaryKeepaliveMessage` (`'k'`)
 * - Parses incoming `StandbyStatusUpdate` (`'r'`) LSN acknowledgements from clients
 */

import { createHash, createHmac, pbkdf2Sync, randomBytes } from "node:crypto";
import net from "node:net";
import { duplexPair, type Duplex } from "node:stream";
import { formatLsn, unixMsToPgTimestampUs } from "../src/offset.ts";
import {
  encodePgOutputMessage,
  type PgOutputMessage,
} from "../src/pg/pgoutput.ts";
import type { PgTransportStream } from "../src/pg/wire.ts";
import type { RelationInfo, RowData } from "../src/types.ts";

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder("utf-8");

export type MockPgAuthMode = "trust" | "cleartext" | "md5" | "scram-sha-256";

export interface StandbyStatusAck {
  writeLsn: bigint;
  flushLsn: bigint;
  applyLsn: bigint;
  clientTimeUs: bigint;
  replyRequested: boolean;
}

export interface MockPgServerOptions {
  authMode?: MockPgAuthMode;
  expectedUser?: string;
  expectedPassword?: string;
  initialLsn?: bigint;
  enforceSingleActiveSlot?: boolean;
}

function backendFrame(typeChar: string, payload: Uint8Array): Uint8Array {
  const buf = new Uint8Array(1 + 4 + payload.byteLength);
  buf[0] = typeChar.charCodeAt(0);
  new DataView(buf.buffer).setInt32(1, 4 + payload.byteLength, false);
  buf.set(payload, 5);
  return buf;
}

function encodeErrorResponse(code: string, message: string): Uint8Array {
  const parts = [
    `SERROR\0`,
    `C${code}\0`,
    `M${message}\0`,
    `\0`,
  ];
  return backendFrame("E", textEncoder.encode(parts.join("")));
}

function encodeReadyForQuery(txStatus: "I" | "T" | "E" = "I"): Uint8Array {
  return backendFrame("Z", textEncoder.encode(txStatus));
}

function encodeCommandComplete(tag: string): Uint8Array {
  return backendFrame("C", textEncoder.encode(`${tag}\0`));
}

function encodeRowDescription(
  cols: Array<{ name: string; typeOid?: number; typeMod?: number }>
): Uint8Array {
  const chunks: Uint8Array[] = [];
  let len = 2;
  for (const c of cols) {
    const nb = textEncoder.encode(`${c.name}\0`);
    const meta = new Uint8Array(18);
    const v = new DataView(meta.buffer);
    v.setInt32(0, 0, false); // tableOid
    v.setInt16(4, 1, false); // attrNum
    v.setInt32(6, c.typeOid ?? 25, false);
    v.setInt16(10, -1, false); // size
    v.setInt32(12, c.typeMod ?? -1, false);
    v.setInt16(16, 0, false); // text format
    chunks.push(nb, meta);
    len += nb.byteLength + 18;
  }
  const out = new Uint8Array(len);
  new DataView(out.buffer).setInt16(0, cols.length, false);
  let pos = 2;
  for (const ch of chunks) {
    out.set(ch, pos);
    pos += ch.byteLength;
  }
  return backendFrame("T", out);
}

function encodeDataRow(values: Array<string | null>): Uint8Array {
  const encodedVals = values.map((v) =>
    v === null ? null : textEncoder.encode(v)
  );
  let len = 2;
  for (const ev of encodedVals) {
    len += 4 + (ev ? ev.byteLength : 0);
  }
  const out = new Uint8Array(len);
  const view = new DataView(out.buffer);
  view.setInt16(0, values.length, false);
  let pos = 2;
  for (const ev of encodedVals) {
    if (ev === null) {
      view.setInt32(pos, -1, false);
      pos += 4;
    } else {
      view.setInt32(pos, ev.byteLength, false);
      pos += 4;
      out.set(ev, pos);
      pos += ev.byteLength;
    }
  }
  return backendFrame("D", out);
}

export class MockPostgresTcpServer {
  public port = 0;
  public currentLsn: bigint;
  public readonly statusAcks: StandbyStatusAck[] = [];
  public startReplicationLsnHistory: string[] = [];
  public createdSlots = new Set<string>();

  private readonly authMode: MockPgAuthMode;
  private readonly expectedUser: string;
  private readonly expectedPassword: string;
  private readonly enforceSingleActiveSlot: boolean;
  private readonly tables = new Map<
    string,
    { relation: RelationInfo; rows: RowData[] }
  >();
  private readonly allSockets = new Set<Duplex>();
  private readonly replicationSockets = new Set<Duplex>();
  private server: net.Server | null = null;

  constructor(options: MockPgServerOptions = {}) {
    this.authMode = options.authMode ?? "scram-sha-256";
    this.expectedUser = options.expectedUser ?? "postgres";
    this.expectedPassword = options.expectedPassword ?? "secret_pw";
    this.currentLsn = options.initialLsn ?? 0x1000n;
    this.enforceSingleActiveSlot = options.enforceSingleActiveSlot ?? false;
  }

  get connectionUrl(): string {
    return `postgres://${encodeURIComponent(this.expectedUser)}:${encodeURIComponent(
      this.expectedPassword
    )}@127.0.0.1:${this.port || 5432}/testdb`;
  }

  /**
   * Creates an in-memory `duplexPair()` byte stream speaking the full binary Postgres v3 wire protocol
   * (allows wire tests to run inside network-restricted sandboxes with zero TCP syscalls).
   */
  connectInMemoryStream(): PgTransportStream {
    const [clientSide, serverSide] = duplexPair();
    this.allSockets.add(serverSide);
    serverSide.on("close", () => {
      this.allSockets.delete(serverSide);
      this.replicationSockets.delete(serverSide);
      if (!clientSide.destroyed) {
        clientSide.destroy();
      }
    });
    clientSide.on("close", () => {
      if (!serverSide.destroyed) {
        serverSide.destroy();
      }
    });
    void this.handleConnection(serverSide);
    return clientSide as PgTransportStream;
  }

  registerTable(relation: RelationInfo, initialRows: RowData[] = []): void {
    this.tables.set(`${relation.schema}.${relation.table}`, {
      relation,
      rows: initialRows.map((r) => ({ ...r })),
    });
  }

  setTableRows(schema: string, table: string, rows: RowData[]): void {
    const entry = this.tables.get(`${schema}.${table}`);
    if (!entry) throw new Error(`Unknown mock table ${schema}.${table}`);
    entry.rows = rows.map((r) => ({ ...r }));
  }

  async start(): Promise<number> {
    this.server = net.createServer((socket) => {
      socket.setNoDelay(true);
      this.allSockets.add(socket);
      socket.on("close", () => {
        this.allSockets.delete(socket);
        this.replicationSockets.delete(socket);
      });
      void this.handleConnection(socket);
    });

    await new Promise<void>((resolve, reject) => {
      this.server!.once("error", reject);
      this.server!.listen(0, "127.0.0.1", () => resolve());
    });

    const addr = this.server.address();
    this.port = typeof addr === "object" && addr ? addr.port : 0;
    return this.port;
  }

  async stop(): Promise<void> {
    for (const s of this.allSockets) {
      s.destroy();
    }
    this.allSockets.clear();
    this.replicationSockets.clear();
    if (this.server) {
      await new Promise<void>((res) => this.server!.close(() => res()));
      this.server = null;
    }
  }

  dropReplicationConnections(): void {
    for (const s of Array.from(this.replicationSockets)) {
      s.destroy();
    }
    this.replicationSockets.clear();
  }

  get activeReplicationClientCount(): number {
    return this.replicationSockets.size;
  }

  /**
   * Encodes and broadcasts a sequence of `pgoutput` messages wrapped inside `CopyData('w')` `XLogData` frames.
   */
  broadcastPgOutputTransaction(
    xid: number,
    commitLsn: bigint,
    bodyMessages: PgOutputMessage[]
  ): void {
    this.currentLsn = commitLsn;
    const nowUs = unixMsToPgTimestampUs();

    const fullSeq: PgOutputMessage[] = [
      {
        tag: "begin",
        finalLsn: commitLsn,
        commitTimestampUs: nowUs,
        xid,
      },
      ...bodyMessages,
      {
        tag: "commit",
        flags: 0,
        commitLsn,
        endLsn: commitLsn,
        commitTimestampUs: nowUs,
      },
    ];

    for (const msg of fullSeq) {
      const pgOutBytes = encodePgOutputMessage(msg);
      const xlogPayload = new Uint8Array(1 + 8 + 8 + 8 + pgOutBytes.byteLength);
      const view = new DataView(xlogPayload.buffer);
      xlogPayload[0] = "w".charCodeAt(0);
      view.setBigUint64(1, commitLsn, false);
      view.setBigUint64(9, commitLsn, false);
      view.setBigInt64(17, nowUs, false);
      xlogPayload.set(pgOutBytes, 25);

      const frame = backendFrame("d", xlogPayload);
      for (const sock of this.replicationSockets) {
        if (!sock.destroyed) {
          sock.write(frame);
        }
      }
    }
  }

  /**
   * Sends `pgoutput` messages as they are, one `XLogData` frame each, with no
   * `Begin`/`Commit` around them (for a transaction cut in the middle).
   */
  sendPgOutputMessages(lsn: bigint, messages: PgOutputMessage[]): void {
    const nowUs = unixMsToPgTimestampUs();
    for (const msg of messages) {
      const pgOutBytes = encodePgOutputMessage(msg);
      const xlogPayload = new Uint8Array(1 + 8 + 8 + 8 + pgOutBytes.byteLength);
      const view = new DataView(xlogPayload.buffer);
      xlogPayload[0] = "w".charCodeAt(0);
      view.setBigUint64(1, lsn, false);
      view.setBigUint64(9, lsn, false);
      view.setBigInt64(17, nowUs, false);
      xlogPayload.set(pgOutBytes, 25);
      const frame = backendFrame("d", xlogPayload);
      for (const sock of this.replicationSockets) {
        if (!sock.destroyed) sock.write(frame);
      }
    }
  }

  /** `walEnd` defaults to `currentLsn`, the last commit broadcast. */
  sendKeepalive(replyRequested: boolean, walEnd?: bigint): void {
    const keepalive = new Uint8Array(1 + 8 + 8 + 1);
    const view = new DataView(keepalive.buffer);
    keepalive[0] = "k".charCodeAt(0);
    view.setBigUint64(1, walEnd ?? this.currentLsn, false);
    view.setBigInt64(9, unixMsToPgTimestampUs(), false);
    keepalive[17] = replyRequested ? 1 : 0;

    const frame = backendFrame("d", keepalive);
    for (const sock of this.replicationSockets) {
      if (!sock.destroyed) {
        sock.write(frame);
      }
    }
  }

  private async handleConnection(socket: Duplex): Promise<void> {
    let buf: Uint8Array = new Uint8Array(0);
    const waiters: Array<(chunk: void) => void> = [];
    let closed = false;

    socket.on("data", (c: Buffer) => {
      const next = new Uint8Array(buf.byteLength + c.byteLength);
      next.set(buf, 0);
      next.set(c, buf.byteLength);
      buf = next;
      const w = waiters.shift();
      if (w) w();
    });
    socket.on("close", () => {
      closed = true;
      while (waiters.length > 0) waiters.shift()!();
    });
    socket.on("error", () => {
      closed = true;
      while (waiters.length > 0) waiters.shift()!();
    });

    const waitBytes = async (needed: number): Promise<boolean> => {
      while (buf.byteLength < needed && !closed) {
        await new Promise<void>((res) => waiters.push(res));
      }
      return buf.byteLength >= needed;
    };

    const readFrontendFrame = async (): Promise<{
      type: string;
      payload: Uint8Array;
    } | null> => {
      if (!(await waitBytes(5))) return null;
      const type = String.fromCharCode(buf[0]!);
      const len = new DataView(buf.buffer, buf.byteOffset, buf.byteLength).getInt32(
        1,
        false
      );
      if (!(await waitBytes(1 + len))) return null;
      const payload = buf.slice(5, 1 + len);
      buf = buf.subarray(1 + len);
      return { type, payload };
    };

    // 1. Read StartupMessage (no type byte: Int32 len + Int32 proto + CStrings)
    if (!(await waitBytes(8))) return;
    const startupLen = new DataView(
      buf.buffer,
      buf.byteOffset,
      buf.byteLength
    ).getInt32(0, false);
    if (!(await waitBytes(startupLen))) return;
    const startupBody = buf.slice(8, startupLen);
    buf = buf.subarray(startupLen);

    const startupParams: Record<string, string> = {};
    let idx = 0;
    while (idx < startupBody.byteLength && startupBody[idx] !== 0) {
      let kEnd = idx;
      while (kEnd < startupBody.byteLength && startupBody[kEnd] !== 0) kEnd++;
      const k = textDecoder.decode(startupBody.subarray(idx, kEnd));
      idx = kEnd + 1;
      let vEnd = idx;
      while (vEnd < startupBody.byteLength && startupBody[vEnd] !== 0) vEnd++;
      const v = textDecoder.decode(startupBody.subarray(idx, vEnd));
      idx = vEnd + 1;
      startupParams[k] = v;
    }

    // 2. Authenticate
    const authed = await this.performAuth(socket, readFrontendFrame);
    if (!authed) {
      socket.destroy();
      return;
    }

    // Send AuthOk (R, 0), ParameterStatus, BackendKeyData, ReadyForQuery
    const authOk = new Uint8Array(4);
    new DataView(authOk.buffer).setInt32(0, 0, false);
    socket.write(backendFrame("R", authOk));
    socket.write(
      backendFrame("S", textEncoder.encode("server_version\x0016.4\x00"))
    );
    const keyData = new Uint8Array(8);
    new DataView(keyData.buffer).setInt32(0, 1234, false);
    new DataView(keyData.buffer).setInt32(4, 5678, false);
    socket.write(backendFrame("K", keyData));
    socket.write(encodeReadyForQuery("I"));

    // 3. Command loop
    let inReplicationMode = false;
    let lastParsedSql = "";

    while (!closed) {
      const frame = await readFrontendFrame();
      if (!frame) break;

      if (frame.type === "X") {
        socket.end();
        return;
      }

      if (inReplicationMode) {
        if (frame.type === "d" && frame.payload[0] === "r".charCodeAt(0)) {
          const v = new DataView(
            frame.payload.buffer,
            frame.payload.byteOffset,
            frame.payload.byteLength
          );
          this.statusAcks.push({
            writeLsn: v.getBigUint64(1, false),
            flushLsn: v.getBigUint64(9, false),
            applyLsn: v.getBigUint64(17, false),
            clientTimeUs: v.getBigInt64(25, false),
            replyRequested: frame.payload[33] === 1,
          });
        } else if (frame.type === "c") {
          inReplicationMode = false;
          this.replicationSockets.delete(socket);
          socket.write(backendFrame("c", new Uint8Array(0)));
          socket.write(encodeCommandComplete("COPY 0"));
          socket.write(encodeReadyForQuery("I"));
        }
        continue;
      }

      if (frame.type === "P") {
        // Parse: stmtName\0 + sql\0 + Int16(numParamTypes)
        let stmtEnd = 0;
        while (stmtEnd < frame.payload.byteLength && frame.payload[stmtEnd] !== 0) {
          stmtEnd++;
        }
        let sqlEnd = stmtEnd + 1;
        while (sqlEnd < frame.payload.byteLength && frame.payload[sqlEnd] !== 0) {
          sqlEnd++;
        }
        lastParsedSql = textDecoder
          .decode(frame.payload.subarray(stmtEnd + 1, sqlEnd))
          .trim();
        socket.write(backendFrame("1", new Uint8Array(0)));
        continue;
      }

      if (frame.type === "B") {
        socket.write(backendFrame("2", new Uint8Array(0)));
        continue;
      }

      if (frame.type === "D") {
        // Describe portal - RowDescription will be emitted on Execute
        continue;
      }

      if (frame.type === "E") {
        this.handleSqlQuery(socket, lastParsedSql, false);
        continue;
      }

      if (frame.type === "S") {
        socket.write(encodeReadyForQuery("I"));
        continue;
      }

      if (frame.type === "Q") {
        const sql = textDecoder
          .decode(frame.payload.subarray(0, frame.payload.byteLength - 1))
          .trim();

        if (/^START_REPLICATION/i.test(sql)) {
          if (this.enforceSingleActiveSlot && this.replicationSockets.size > 0) {
            socket.write(
              encodeErrorResponse(
                "55006",
                "replication slot is active for another PID"
              )
            );
            socket.write(encodeReadyForQuery("I"));
            continue;
          }
          const m = /LOGICAL\s+([0-9A-Fa-f/]+)/i.exec(sql);
          if (m?.[1]) {
            this.startReplicationLsnHistory.push(m[1]);
          }
          inReplicationMode = true;
          this.replicationSockets.add(socket);
          // CopyBothResponse ('W'): Int8(0 = text/binary), Int16(0)
          socket.write(backendFrame("W", new Uint8Array([0, 0, 0])));
          continue;
        }

        this.handleSqlQuery(socket, sql, true);
      }
    }
  }

  private async performAuth(
    socket: Duplex,
    readFrontendFrame: () => Promise<{ type: string; payload: Uint8Array } | null>
  ): Promise<boolean> {
    if (this.authMode === "trust") {
      return true;
    }

    if (this.authMode === "cleartext") {
      const req = new Uint8Array(4);
      new DataView(req.buffer).setInt32(0, 3, false);
      socket.write(backendFrame("R", req));

      const resp = await readFrontendFrame();
      if (!resp || resp.type !== "p") return false;
      const pw = textDecoder.decode(
        resp.payload.subarray(0, resp.payload.byteLength - 1)
      );
      if (pw !== this.expectedPassword) {
        socket.write(encodeErrorResponse("28P01", "password authentication failed"));
        return false;
      }
      return true;
    }

    if (this.authMode === "md5") {
      const salt = randomBytes(4);
      const req = new Uint8Array(8);
      new DataView(req.buffer).setInt32(0, 5, false);
      req.set(salt, 4);
      socket.write(backendFrame("R", req));

      const resp = await readFrontendFrame();
      if (!resp || resp.type !== "p") return false;
      const clientDigest = textDecoder.decode(
        resp.payload.subarray(0, resp.payload.byteLength - 1)
      );

      const inner = createHash("md5")
        .update(`${this.expectedPassword}${this.expectedUser}`)
        .digest("hex");
      const expected = `md5${createHash("md5")
        .update(Buffer.concat([Buffer.from(inner, "utf8"), salt]))
        .digest("hex")}`;

      if (clientDigest !== expected) {
        socket.write(encodeErrorResponse("28P01", "md5 authentication failed"));
        return false;
      }
      return true;
    }

    // SCRAM-SHA-256
    const mechPayload = textEncoder.encode("\x00\x00\x00\x0aSCRAM-SHA-256\x00\x00");
    new DataView(mechPayload.buffer).setInt32(0, 10, false);
    socket.write(backendFrame("R", mechPayload));

    const first = await readFrontendFrame();
    if (!first || first.type !== "p") return false;
    let mechEnd = 0;
    while (mechEnd < first.payload.byteLength && first.payload[mechEnd] !== 0) {
      mechEnd++;
    }
    const initLen = new DataView(
      first.payload.buffer,
      first.payload.byteOffset,
      first.payload.byteLength
    ).getInt32(mechEnd + 1, false);
    const clientFirstMsg = textDecoder.decode(
      first.payload.subarray(mechEnd + 5, mechEnd + 5 + initLen)
    );
    const clientFirstBare = clientFirstMsg.replace(/^n,,/, "");
    const nonceMatch = /r=([^,]+)/.exec(clientFirstBare);
    const clientNonce = nonceMatch?.[1] ?? "";

    const serverNonce = `${clientNonce}${randomBytes(12).toString("base64")}`;
    const salt = randomBytes(16);
    const iterations = 4096;
    const serverFirst = `r=${serverNonce},s=${salt.toString("base64")},i=${iterations}`;

    const contBytes = textEncoder.encode(serverFirst);
    const contPayload = new Uint8Array(4 + contBytes.byteLength);
    new DataView(contPayload.buffer).setInt32(0, 11, false);
    contPayload.set(contBytes, 4);
    socket.write(backendFrame("R", contPayload));

    const second = await readFrontendFrame();
    if (!second || second.type !== "p") return false;
    const clientFinal = textDecoder.decode(second.payload);
    const proofIdx = clientFinal.lastIndexOf(",p=");
    if (proofIdx === -1) return false;
    const clientFinalWithoutProof = clientFinal.slice(0, proofIdx);
    const clientProofB64 = clientFinal.slice(proofIdx + 3);

    const saltedPw = pbkdf2Sync(
      this.expectedPassword,
      salt,
      iterations,
      32,
      "sha256"
    );
    const clientKey = createHmac("sha256", saltedPw)
      .update("Client Key")
      .digest();
    const storedKey = createHash("sha256").update(clientKey).digest();
    const authMessage = `${clientFirstBare},${serverFirst},${clientFinalWithoutProof}`;
    const clientSig = createHmac("sha256", storedKey)
      .update(authMessage)
      .digest();

    const receivedProof = Buffer.from(clientProofB64, "base64");
    const recoveredClientKey = Buffer.alloc(clientKey.length);
    for (let i = 0; i < clientKey.length; i++) {
      recoveredClientKey[i] = receivedProof[i]! ^ clientSig[i]!;
    }
    const recoveredStoredKey = createHash("sha256")
      .update(recoveredClientKey)
      .digest();
    if (!recoveredStoredKey.equals(storedKey)) {
      socket.write(encodeErrorResponse("28P01", "SCRAM authentication failed"));
      return false;
    }

    const serverKey = createHmac("sha256", saltedPw)
      .update("Server Key")
      .digest();
    const serverSig = createHmac("sha256", serverKey)
      .update(authMessage)
      .digest("base64");
    const finalBytes = textEncoder.encode(`v=${serverSig}`);
    const finalPayload = new Uint8Array(4 + finalBytes.byteLength);
    new DataView(finalPayload.buffer).setInt32(0, 12, false);
    finalPayload.set(finalBytes, 4);
    socket.write(backendFrame("R", finalPayload));
    return true;
  }

  private handleSqlQuery(socket: Duplex, sql: string, sendReady = true): void {
    const finish = (txStatus: "I" | "T" | "E" = "I") => {
      if (sendReady) {
        socket.write(encodeReadyForQuery(txStatus));
      }
    };

    if (/^CREATE_REPLICATION_SLOT/i.test(sql)) {
      const m = /CREATE_REPLICATION_SLOT\s+"([^"]+)"/i.exec(sql);
      const slot = m?.[1] ?? "slot";
      if (this.createdSlots.has(slot)) {
        socket.write(
          encodeErrorResponse("42710", `replication slot "${slot}" already exists`)
        );
        finish("I");
        return;
      }
      this.createdSlots.add(slot);
      socket.write(
        encodeRowDescription([
          { name: "slot_name" },
          { name: "consistent_point" },
        ])
      );
      socket.write(encodeDataRow([slot, formatLsn(this.currentLsn)]));
      socket.write(encodeCommandComplete("CREATE_REPLICATION_SLOT"));
      finish("I");
      return;
    }

    if (/FROM\s+pg_replication_slots/i.test(sql)) {
      const m = /slot_name\s*=\s*'([^']+)'/i.exec(sql);
      const slot = m?.[1] ?? "";
      socket.write(
        encodeRowDescription([
          { name: "wal_status" },
          { name: "confirmed_flush_lsn" },
        ])
      );
      if (this.createdSlots.has(slot)) {
        // No confirmed position: the mock doesn't track it, so no gap is reported.
        socket.write(encodeDataRow(["reserved", null]));
        socket.write(encodeCommandComplete("SELECT 1"));
      } else {
        socket.write(encodeCommandComplete("SELECT 0"));
      }
      finish("I");
      return;
    }

    if (/^BEGIN/i.test(sql)) {
      socket.write(encodeCommandComplete("BEGIN"));
      finish("T");
      return;
    }

    if (/^COMMIT/i.test(sql)) {
      socket.write(encodeCommandComplete("COMMIT"));
      finish("I");
      return;
    }

    if (/pg_current_wal_lsn\(\)/i.test(sql)) {
      if (/pg_current_snapshot/i.test(sql)) {
        socket.write(
          encodeRowDescription([{ name: "lsn" }, { name: "snapshot" }])
        );
        socket.write(encodeDataRow([formatLsn(this.currentLsn), null]));
      } else {
        socket.write(encodeRowDescription([{ name: "lsn" }]));
        socket.write(encodeDataRow([formatLsn(this.currentLsn)]));
      }
      socket.write(encodeCommandComplete("SELECT 1"));
      finish("T");
      return;
    }

    if (/pg_inherits/i.test(sql)) {
      socket.write(
        encodeRowDescription([
          { name: "oid" },
          { name: "schema" },
          { name: "table" },
        ])
      );
      socket.write(encodeCommandComplete("SELECT 0"));
      finish("I");
      return;
    }

    if (/FROM\s+pg_class/i.test(sql)) {
      const schemaMatch = /n\.nspname\s*=\s*'([^']+)'/i.exec(sql);
      const tableMatch = /c\.relname\s*=\s*'([^']+)'/i.exec(sql);
      const schema = schemaMatch?.[1] ?? "public";
      const table = tableMatch?.[1] ?? "";
      const entry = this.tables.get(`${schema}.${table}`);

      socket.write(
        encodeRowDescription([
          { name: "oid" },
          { name: "relreplident" },
          { name: "relkind" },
        ])
      );
      if (entry) {
        socket.write(
          encodeDataRow([
            String(entry.relation.oid),
            entry.relation.replicaIdentity,
            entry.relation.relkind ?? "r",
          ])
        );
        socket.write(encodeCommandComplete("SELECT 1"));
      } else {
        socket.write(encodeCommandComplete("SELECT 0"));
      }
      finish("I");
      return;
    }

    if (/FROM\s+pg_attribute/i.test(sql)) {
      const oidMatch = /a\.attrelid\s*=\s*(\d+)/i.exec(sql);
      const oid = Number(oidMatch?.[1] ?? "0");
      let found: RelationInfo | null = null;
      for (const t of this.tables.values()) {
        if (t.relation.oid === oid) {
          found = t.relation;
          break;
        }
      }

      socket.write(
        encodeRowDescription([
          { name: "name" },
          { name: "type_oid" },
          { name: "type_mod" },
          { name: "not_null" },
          { name: "dims" },
          { name: "is_pk" },
        ])
      );

      if (found) {
        for (const col of found.columns) {
          socket.write(
            encodeDataRow([
              col.name,
              String(col.typeOid),
              String(col.typeMod),
              col.notNull ? "t" : "f",
              String(col.dimensions ?? 0),
              col.isKey ? "t" : "f",
            ])
          );
        }
        socket.write(encodeCommandComplete(`SELECT ${found.columns.length}`));
      } else {
        socket.write(encodeCommandComplete("SELECT 0"));
      }
      finish("I");
      return;
    }

    const selectMatch = /SELECT\s+\*\s+FROM\s+"([^"]+)"\."([^"]+)"/i.exec(sql);
    if (selectMatch) {
      const key = `${selectMatch[1]}.${selectMatch[2]}`;
      const entry = this.tables.get(key);
      if (!entry) {
        socket.write(
          encodeErrorResponse("42P01", `relation "${key}" does not exist`)
        );
        finish("I");
        return;
      }

      socket.write(
        encodeRowDescription(
          entry.relation.columns.map((c) => ({
            name: c.name,
            typeOid: c.typeOid,
            typeMod: c.typeMod,
          }))
        )
      );
      for (const row of entry.rows) {
        const vals = entry.relation.columns.map((c) => {
          const v = row[c.name];
          return v === null || v === undefined ? null : String(v);
        });
        socket.write(encodeDataRow(vals));
      }
      socket.write(encodeCommandComplete(`SELECT ${entry.rows.length}`));
      finish("T");
      return;
    }

    socket.write(encodeCommandComplete("OK"));
    finish("I");
  }
}
