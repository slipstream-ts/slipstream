/**
 * Zero-dependency PostgreSQL v3 TCP Wire Client & Logical Replication Streamer.
 *
 * Supports:
 * - StartupMessage (regular SQL & `replication=database` connections)
 * - Authentication: Trust (0), Cleartext (3), MD5 (5), SCRAM-SHA-256 (10/11/12)
 * - Simple Query (`'Q'`) and Extended Query (`'P'`/`'B'`/`'D'`/`'E'`/`'S'`) protocols
 * - CopyBoth (`'W'`) streaming replication (`XLogData` `'w'`, `PrimaryKeepaliveMessage` `'k'`,
 *   and `StandbyStatusUpdate` `'r'` LSN acknowledgements)
 * - `PostgresSnapshotProvider` for consistent `REPEATABLE READ` initial & subset snapshots
 *   with `pg_current_snapshot()` (`xmin`/`xmax`/`xip_list`), custom types, and partition hierarchies
 */

import {
  createHash,
  createHmac,
  pbkdf2Sync,
  randomBytes,
  timingSafeEqual,
} from "node:crypto";
import net from "node:net";
import type { Duplex } from "node:stream";
import tls from "node:tls";
import { formatLsn, parseLsn, unixMsToPgTimestampUs } from "../offset.ts";
import type {
  CommittedTransaction,
  PgSnapshot,
  RelationColumn,
  PgCanonicalizeRequest,
  PgCanonicalizeResult,
  PgCollationInfo,
  RelationInfo,
  RowData,
  ShapeDefinition,
  SnapshotProvider,
  SubsetParams,
  SubsetSnapshotResult,
  TableSnapshot,
} from "../types.ts";
import { PgOutputTransactionAssembler, type SchemaChangeEvent } from "./ingestor.ts";
import {
  DEFAULT_PG_CONNECT_TIMEOUT_MS,
  DEFAULT_PG_RESPONSE_TIMEOUT_MS,
  DEFAULT_REPLICATION_IDLE_TIMEOUT_MS,
  PG_TCP_KEEPALIVE_DELAY_MS,
  PgTimeoutError,
  type ReplicationIdlePolicy,
  SilenceWatchdog,
  formatSeconds,
  isNoAnswerError,
  pgTimeoutFromEnv,
  sharedProbe,
  withDeadline,
} from "./liveness.ts";
import {
  normalizeWireValue,
  resolvePgTypeOid,
} from "./oids.ts";
import { parsePgSnapshot } from "./xid.ts";

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder("utf-8");

/** Bumped when `fetchRelationMetadata` starts returning something restored shapes rely on. */
export const RELATION_CATALOG_VERSION = 2;

export const PG_DISPLAY_SETTINGS = [
  // Not a display setting, but it must hold on every connection that receives
  // client-written text: our lexer and `quoteLiteral` treat a backslash inside
  // '...' as an ordinary character. With `off` (possible per server, database or
  // role) \' is an escaped quote, so a string literal ends somewhere else for
  // PostgreSQL than it does for us.
  "SET standard_conforming_strings = on",
  "SET bytea_output = 'hex'",
  "SET DateStyle = 'ISO, DMY'",
  "SET TimeZone = 'UTC'",
  "SET extra_float_digits = 1",
  "SET IntervalStyle = 'iso_8601'",
];

export type PgTransportStream = Duplex & {
  destroyed: boolean;
  destroy(error?: Error): unknown;
};

export type PgSslMode =
  | "disable"
  | "allow"
  | "prefer"
  | "require"
  | "no-verify"
  | "verify-ca"
  | "verify-full";

export interface PgConnectionConfig {
  host: string;
  port: number;
  user: string;
  password?: string;
  database: string;
  replication?: boolean;
  sslMode?: PgSslMode;
  tlsOptions?: tls.ConnectionOptions;
  streamFactory?: () => PgTransportStream | Promise<PgTransportStream>;
  /**
   * Deadline for TCP connect, TLS handshake and authentication together. Default
   * `ELECTRIC_PG_CONNECT_TIMEOUT_MS` or 10 s; `0` waits for ever.
   */
  connectTimeoutMs?: number;
  /**
   * How long a query may get no bytes back before a fresh connection is tried to see
   * whether Postgres still answers (see `liveness.ts`). Default
   * `ELECTRIC_PG_RESPONSE_TIMEOUT_MS` or 10 s; `0` never checks.
   */
  responseTimeoutMs?: number;
}

export function parsePostgresUrl(urlStr: string): PgConnectionConfig {
  const url = new URL(urlStr);
  if (url.protocol !== "postgres:" && url.protocol !== "postgresql:") {
    throw new Error(`Unsupported Postgres URL protocol: ${url.protocol}`);
  }
  const database = decodeURIComponent(url.pathname.replace(/^\//, "")) || "postgres";
  const user = decodeURIComponent(url.username || "postgres");
  const password = url.password ? decodeURIComponent(url.password) : undefined;
  const host = url.hostname || "127.0.0.1";
  const port = url.port ? Number(url.port) : 5432;
  const replicationParam = url.searchParams.get("replication");

  const rawSslMode = url.searchParams.get("sslmode")?.toLowerCase();
  const rawSsl = url.searchParams.get("ssl")?.toLowerCase();
  let sslMode: PgSslMode = "disable";
  if (
    rawSslMode === "disable" ||
    rawSslMode === "allow" ||
    rawSslMode === "prefer" ||
    rawSslMode === "require" ||
    rawSslMode === "no-verify" ||
    rawSslMode === "verify-ca" ||
    rawSslMode === "verify-full"
  ) {
    sslMode = rawSslMode;
  } else if (rawSsl === "true" || rawSsl === "1" || rawSsl === "require") {
    sslMode = "require";
  }

  return {
    host,
    port,
    user,
    password,
    database,
    replication: replicationParam === "database" || replicationParam === "true",
    sslMode,
  };
}

export interface PgFieldDesc {
  name: string;
  tableOid: number;
  columnAttrNumber: number;
  typeOid: number;
  typeSize: number;
  typeMod: number;
  formatCode: number;
}

export interface PgQueryResult {
  fields: PgFieldDesc[];
  rows: Array<Record<string, string | null>>;
  commandTag: string;
}

interface RawBackendFrame {
  type: string;
  payload: Uint8Array;
}

export class PostgresQueryError extends Error {
  public readonly code: string;
  public readonly position?: number;
  public readonly detail?: string;
  public readonly hint?: string;

  constructor(fields: Record<string, string>) {
    const code = fields.C ?? "UNKNOWN";
    const msg = fields.M ?? "Unknown error";
    super(`Postgres query error (${code}): ${msg}`);
    this.name = "PostgresQueryError";
    this.code = code;
    this.position = fields.P ? Number(fields.P) : undefined;
    this.detail = fields.D;
    this.hint = fields.H;
  }
}

/**
 * Buffered frame reader over a Node/Bun TCP `net.Socket`.
 */
class SocketFrameQueue {
  private pendingChunks: Uint8Array[] = [];
  private pendingBytes = 0;
  private frameQueue: RawBackendFrame[] = [];
  private frameHead = 0;
  private waiters: Array<{
    resolve: (frame: RawBackendFrame) => void;
    reject: (err: Error) => void;
  }> = [];
  private waiterHead = 0;
  private closedError: Error | null = null;
  /** Grows with every read from the server. The liveness watchdogs compare it over time. */
  dataEvents = 0;

  private readonly socket: PgTransportStream;

  constructor(socket: PgTransportStream) {
    this.socket = socket;
    socket.on("data", (chunk: Buffer | Uint8Array) => {
      this.dataEvents++;
      const view =
        chunk instanceof Uint8Array
          ? new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength)
          : new Uint8Array(chunk);
      if (view.byteLength > 0) {
        this.onChunk(view);
      }
    });

    socket.on("error", (err) => {
      this.failAll(err instanceof Error ? err : new Error(String(err)));
    });

    socket.on("end", () => {
      this.failAll(new Error("PostgreSQL stream ended by server"));
    });

    socket.on("close", () => {
      this.failAll(new Error("PostgreSQL TCP socket closed"));
    });

    socket.resume();
  }

  private onChunk(chunk: Uint8Array): void {
    // Fast path: no leftover partial frame — parse frames directly out of `chunk` without copying
    if (this.pendingBytes === 0) {
      let offset = 0;
      while (chunk.byteLength - offset >= 5) {
        const typeChar = String.fromCharCode(chunk[offset]!);
        const len =
          ((chunk[offset + 1]! << 24) |
            (chunk[offset + 2]! << 16) |
            (chunk[offset + 3]! << 8) |
            chunk[offset + 4]!) >>>
          0;
        if (len < 4) {
          this.failAll(new Error(`Invalid PostgreSQL frame length ${len}`));
          return;
        }
        const totalFrameBytes = 1 + len;
        if (chunk.byteLength - offset < totalFrameBytes) {
          break;
        }
        const payload = chunk.subarray(offset + 5, offset + totalFrameBytes);
        offset += totalFrameBytes;
        this.emitFrame({ type: typeChar, payload });
      }
      if (offset < chunk.byteLength) {
        const tail = chunk.slice(offset);
        this.pendingChunks.push(tail);
        this.pendingBytes = tail.byteLength;
      }
      return;
    }

    // Slow path: accumulate multi-packet frame in `pendingChunks` and merge once in O(N) when complete
    this.pendingChunks.push(new Uint8Array(chunk));
    this.pendingBytes += chunk.byteLength;

    if (this.pendingBytes < 5) return;

    // Peek 5-byte header across `pendingChunks` without merging prematurely
    let headerBytes: Uint8Array;
    if (this.pendingChunks[0]!.byteLength >= 5) {
      headerBytes = this.pendingChunks[0]!;
    } else {
      headerBytes = new Uint8Array(5);
      let copied = 0;
      for (const part of this.pendingChunks) {
        const take = Math.min(5 - copied, part.byteLength);
        headerBytes.set(part.subarray(0, take), copied);
        copied += take;
        if (copied === 5) break;
      }
    }

    const firstLen =
      ((headerBytes[1]! << 24) |
        (headerBytes[2]! << 16) |
        (headerBytes[3]! << 8) |
        headerBytes[4]!) >>>
      0;
    if (firstLen < 4) {
      this.failAll(new Error(`Invalid PostgreSQL frame length ${firstLen}`));
      return;
    }
    if (this.pendingBytes < 1 + firstLen) {
      // Frame still incomplete across TCP/TLS packets — wait without copying yet!
      return;
    }

    const merged = new Uint8Array(this.pendingBytes);
    let pos = 0;
    for (const part of this.pendingChunks) {
      merged.set(part, pos);
      pos += part.byteLength;
    }
    this.pendingChunks.length = 0;
    this.pendingBytes = 0;
    this.onChunk(merged);
  }

  private emitFrame(frame: RawBackendFrame): void {
    if (this.waiterHead < this.waiters.length) {
      const waiter = this.waiters[this.waiterHead++]!;
      if (this.waiterHead === this.waiters.length) {
        this.waiters.length = 0;
        this.waiterHead = 0;
      }
      waiter.resolve(frame);
    } else {
      this.frameQueue.push(frame);
    }
  }

  private failAll(err: Error): void {
    if (!this.closedError) {
      this.closedError = err;
    }
    while (this.waiterHead < this.waiters.length) {
      const w = this.waiters[this.waiterHead++]!;
      w.reject(this.closedError);
    }
    this.waiters.length = 0;
    this.waiterHead = 0;
  }

  /** True while a caller is waiting for a frame the server has not sent yet. */
  get hasWaiter(): boolean {
    return this.waiterHead < this.waiters.length;
  }

  tryNextFrame(): RawBackendFrame | null {
    if (this.frameHead < this.frameQueue.length) {
      const frame = this.frameQueue[this.frameHead++]!;
      if (this.frameHead === this.frameQueue.length) {
        this.frameQueue.length = 0;
        this.frameHead = 0;
      }
      return frame;
    }
    return null;
  }

  nextFrame(): Promise<RawBackendFrame> {
    const sync = this.tryNextFrame();
    if (sync) {
      return Promise.resolve(sync);
    }
    if (this.closedError) {
      return Promise.reject(this.closedError);
    }
    return new Promise<RawBackendFrame>((resolve, reject) => {
      this.waiters.push({ resolve, reject });
    });
  }
}

function buildFrontendMessage(typeChar: string, body: Uint8Array): Uint8Array {
  const out = new Uint8Array(1 + 4 + body.byteLength);
  out[0] = typeChar.charCodeAt(0);
  new DataView(out.buffer).setInt32(1, 4 + body.byteLength, false);
  out.set(body, 5);
  return out;
}

function concatUint8Arrays(chunks: Uint8Array[]): Uint8Array {
  let total = 0;
  for (const c of chunks) total += c.byteLength;
  const out = new Uint8Array(total);
  let pos = 0;
  for (const c of chunks) {
    out.set(c, pos);
    pos += c.byteLength;
  }
  return out;
}

function buildStartupMessage(params: Record<string, string>): Uint8Array {
  const parts: Uint8Array[] = [];
  let payloadLen = 4 + 4 + 1; // length + protocol(3.0) + trailing \0
  for (const [k, v] of Object.entries(params)) {
    const kb = textEncoder.encode(k);
    const vb = textEncoder.encode(v);
    parts.push(kb, vb);
    payloadLen += kb.byteLength + 1 + vb.byteLength + 1;
  }

  const out = new Uint8Array(payloadLen);
  const view = new DataView(out.buffer);
  view.setInt32(0, payloadLen, false);
  view.setInt32(4, 196608, false); // Protocol 3.0 (0x00030000)
  let offset = 8;
  for (let i = 0; i < parts.length; i += 2) {
    const kb = parts[i]!;
    const vb = parts[i + 1]!;
    out.set(kb, offset);
    offset += kb.byteLength;
    out[offset++] = 0;
    out.set(vb, offset);
    offset += vb.byteLength;
    out[offset++] = 0;
  }
  out[offset] = 0;
  return out;
}

function parseErrorFields(payload: Uint8Array): Record<string, string> {
  const fields: Record<string, string> = {};
  let idx = 0;
  while (idx < payload.byteLength && payload[idx] !== 0) {
    const code = String.fromCharCode(payload[idx++]!);
    let end = idx;
    while (end < payload.byteLength && payload[end] !== 0) end++;
    fields[code] = textDecoder.decode(payload.subarray(idx, end));
    idx = end + 1;
  }
  return fields;
}

function md5Hex(input: Uint8Array | string): string {
  return createHash("md5").update(input).digest("hex");
}

function xorBuffers(a: Buffer, b: Buffer): Buffer {
  const out = Buffer.alloc(a.length);
  for (let i = 0; i < a.length; i++) {
    out[i] = a[i]! ^ b[i]!;
  }
  return out;
}

/**
 * Serializes a JavaScript value into PostgreSQL v3 text-format Bind parameter string.
 */
export function serializeParamForPg(val: unknown): string | null {
  if (val === null || val === undefined) return null;
  if (typeof val === "string") return val;
  if (typeof val === "number" || typeof val === "bigint") return String(val);
  if (typeof val === "boolean") return val ? "t" : "f";
  if (Array.isArray(val)) {
    const items = val.map((elem) => {
      if (elem === null || elem === undefined) return "NULL";
      if (Array.isArray(elem)) return serializeParamForPg(elem) ?? "NULL";
      const s = serializeParamForPg(elem) ?? "";
      if (
        s.length === 0 ||
        s.toUpperCase() === "NULL" ||
        /[{},"\\\s]/.test(s)
      ) {
        return `"${s.replace(/\\/g, "\\\\").replace(/"/g, '\\"')}"`;
      }
      return s;
    });
    return `{${items.join(",")}}`;
  }
  if (typeof val === "object") {
    return JSON.stringify(val);
  }
  return String(val);
}

function buildParseMessage(sql: string, statementName = ""): Uint8Array {
  const stmtBytes = textEncoder.encode(`${statementName}\0`);
  const sqlBytes = textEncoder.encode(`${sql}\0`);
  const body = new Uint8Array(stmtBytes.byteLength + sqlBytes.byteLength + 2);
  body.set(stmtBytes, 0);
  body.set(sqlBytes, stmtBytes.byteLength);
  new DataView(body.buffer).setInt16(
    stmtBytes.byteLength + sqlBytes.byteLength,
    0,
    false
  );
  return buildFrontendMessage("P", body);
}

function buildBindMessage(
  params: unknown[],
  portalName = "",
  statementName = ""
): Uint8Array {
  const portalBytes = textEncoder.encode(`${portalName}\0`);
  const stmtBytes = textEncoder.encode(`${statementName}\0`);
  const encodedParams = params.map((p) => {
    const str = serializeParamForPg(p);
    return str === null ? null : textEncoder.encode(str);
  });

  let paramsByteLen = 0;
  for (const ep of encodedParams) {
    paramsByteLen += 4 + (ep ? ep.byteLength : 0);
  }

  // portal\0 + stmt\0 + Int16(0 param format codes = all text) + Int16(numParams) + params + Int16(0 result format codes = all text)
  const bodyLen =
    portalBytes.byteLength + stmtBytes.byteLength + 2 + 2 + paramsByteLen + 2;
  const body = new Uint8Array(bodyLen);
  const view = new DataView(body.buffer);
  let pos = 0;

  body.set(portalBytes, pos);
  pos += portalBytes.byteLength;
  body.set(stmtBytes, pos);
  pos += stmtBytes.byteLength;

  view.setInt16(pos, 0, false); // 0 parameter format codes -> default text (0) for all
  pos += 2;
  view.setInt16(pos, encodedParams.length, false);
  pos += 2;

  for (const ep of encodedParams) {
    if (ep === null) {
      view.setInt32(pos, -1, false);
      pos += 4;
    } else {
      view.setInt32(pos, ep.byteLength, false);
      pos += 4;
      body.set(ep, pos);
      pos += ep.byteLength;
    }
  }

  view.setInt16(pos, 0, false); // 0 result format codes -> default text (0) for all
  return buildFrontendMessage("B", body);
}

function buildDescribePortalMessage(portalName = ""): Uint8Array {
  const nameBytes = textEncoder.encode(`${portalName}\0`);
  const body = new Uint8Array(1 + nameBytes.byteLength);
  body[0] = "P".charCodeAt(0);
  body.set(nameBytes, 1);
  return buildFrontendMessage("D", body);
}

function buildExecuteMessage(portalName = "", maxRows = 0): Uint8Array {
  const nameBytes = textEncoder.encode(`${portalName}\0`);
  const body = new Uint8Array(nameBytes.byteLength + 4);
  body.set(nameBytes, 0);
  new DataView(body.buffer).setInt32(nameBytes.byteLength, maxRows, false);
  return buildFrontendMessage("E", body);
}

function buildSyncMessage(): Uint8Array {
  return buildFrontendMessage("S", new Uint8Array(0));
}

function buildFlushMessage(): Uint8Array {
  return buildFrontendMessage("H", new Uint8Array(0));
}

const PG_SSL_REQUEST_PACKET = new Uint8Array([
  0x00, 0x00, 0x00, 0x08, 0x04, 0xd2, 0x16, 0x2f,
]);

async function negotiatePostgresTls(
  rawSocket: PgTransportStream,
  config: PgConnectionConfig
): Promise<PgTransportStream> {
  const mode = config.sslMode ?? "disable";
  if (mode === "disable") {
    return rawSocket;
  }

  const responseByte = await new Promise<number>((resolve, reject) => {
    const onData = (chunk: Buffer | Uint8Array) => {
      if (chunk.length > 0) {
        cleanup();
        // Push back any trailing bytes if >1 arrived (unexpected before StartupMessage)
        if (chunk.length > 1) {
          rawSocket.unshift(chunk.subarray(1));
        }
        resolve(chunk[0]!);
      }
    };
    const onErr = (err: Error) => {
      cleanup();
      reject(err);
    };
    const onEnd = () => {
      cleanup();
      reject(new Error("PostgreSQL closed connection during SSLRequest"));
    };
    const cleanup = () => {
      rawSocket.off("data", onData);
      rawSocket.off("error", onErr);
      rawSocket.off("end", onEnd);
    };

    rawSocket.on("data", onData);
    rawSocket.once("error", onErr);
    rawSocket.once("end", onEnd);
    rawSocket.write(PG_SSL_REQUEST_PACKET, (err) => {
      if (err) {
        cleanup();
        reject(err);
      }
    });
  });

  if (responseByte === 0x53 /* 'S' */) {
    const rejectUnauthorized =
      config.tlsOptions?.rejectUnauthorized ??
      (mode === "verify-ca" || mode === "verify-full");
    const servername =
      config.tlsOptions?.servername ??
      (net.isIP(config.host) === 0 ? config.host : undefined);

    return await new Promise<tls.TLSSocket>((resolve, reject) => {
      const tlsSock = tls.connect(
        {
          ...config.tlsOptions,
          socket: rawSocket as net.Socket,
          servername,
          rejectUnauthorized,
        },
        () => resolve(tlsSock)
      );
      tlsSock.once("error", reject);
      rawSocket.resume();
    });
  }

  if (responseByte === 0x4e /* 'N' */) {
    if (mode === "prefer" || mode === "allow") {
      return rawSocket;
    }
    rawSocket.destroy();
    throw new Error(
      `PostgreSQL server refused SSL connection (sslmode=${mode})`
    );
  }

  rawSocket.destroy();
  throw new Error(
    `Unexpected byte 0x${responseByte.toString(16)} in response to PostgreSQL SSLRequest`
  );
}

export class PostgresWireClient {
  private readonly config: PgConnectionConfig;
  private socket: PgTransportStream | null = null;
  private frames: SocketFrameQueue | null = null;
  public serverParameters: Record<string, string> = {};
  public backendProcessId = 0;
  public backendSecretKey = 0;

  public isTls = false;
  public txStatus: "I" | "T" | "E" = "I";

  /** The transport while `connect()` is still in progress, so a deadline can close it. */
  private connecting: PgTransportStream | null = null;
  private connectGaveUp = false;
  private connectStage = "connecting";
  private responseWatchdog: SilenceWatchdog | null = null;
  /** True in CopyBoth mode, where silence is judged by the replication watchdog. */
  private streamingReplication = false;

  constructor(config: PgConnectionConfig) {
    this.config = config;
  }

  get isConnected(): boolean {
    return this.socket !== null && !this.socket.destroyed;
  }

  ref(): void {
    const s = this.socket as { ref?: () => void } | null;
    s?.ref?.();
  }

  unref(): void {
    const s = this.socket as { unref?: () => void } | null;
    s?.unref?.();
  }

  static fromUrl(
    url: string,
    replication = false,
    streamFactory?: () => PgTransportStream | Promise<PgTransportStream>
  ): PostgresWireClient {
    const cfg = parsePostgresUrl(url);
    if (replication) cfg.replication = true;
    if (streamFactory) cfg.streamFactory = streamFactory;
    return new PostgresWireClient(cfg);
  }

  /**
   * Opens the connection and authenticates. Gives up with a `PgTimeoutError` when
   * Postgres has not finished the handshake within the connect deadline: a server
   * that accepts the TCP connection and then says nothing would otherwise hold the
   * caller for ever.
   */
  async connect(): Promise<void> {
    const timeoutMs =
      this.config.connectTimeoutMs ??
      pgTimeoutFromEnv(
        "ELECTRIC_PG_CONNECT_TIMEOUT_MS",
        DEFAULT_PG_CONNECT_TIMEOUT_MS
      );
    this.connectStage = "connecting";
    this.connectGaveUp = false;
    await withDeadline(this.connectAndAuthenticate(), timeoutMs, () => {
      const err = new PgTimeoutError(
        `Postgres at ${this.config.host}:${this.config.port} did not answer within ${formatSeconds(timeoutMs)} while ${this.connectStage}`
      );
      const transport = this.socket ?? this.connecting;
      this.connectGaveUp = true;
      this.socket = null;
      this.connecting = null;
      if (transport && !transport.destroyed) transport.destroy(err);
      return err;
    });
    this.connecting = null;
    this.startResponseWatchdog();
  }

  private async connectAndAuthenticate(): Promise<void> {
    const rawSocket: PgTransportStream = this.config.streamFactory
      ? await this.config.streamFactory()
      : await new Promise<net.Socket>((resolve, reject) => {
          const s = net.createConnection(
            { host: this.config.host, port: this.config.port },
            () => resolve(s)
          );
          this.connecting = s;
          s.setNoDelay(true);
          s.setKeepAlive(true, PG_TCP_KEEPALIVE_DELAY_MS);
          s.once("error", reject);
        });
    if (this.connectGaveUp) {
      // The deadline passed while a custom `streamFactory` was still opening the stream.
      rawSocket.destroy();
      throw new Error("PostgreSQL socket is not open");
    }
    this.connecting = rawSocket;

    this.connectStage = "negotiating TLS";
    const socket = await negotiatePostgresTls(rawSocket, this.config);
    this.connectStage = "authenticating";
    this.isTls = socket instanceof tls.TLSSocket;
    this.socket = socket;
    this.frames = new SocketFrameQueue(socket);

    const startupParams: Record<string, string> = {
      user: this.config.user,
      database: this.config.database,
      client_encoding: "UTF8",
      application_name: "electric-ts",
    };
    if (this.config.replication) {
      startupParams.replication = "database";
    }

    await this.writeRaw(buildStartupMessage(startupParams));
    await this.authenticateAndWaitReady();
  }

  private async authenticateAndWaitReady(): Promise<void> {
    let scramState: {
      clientNonce: string;
      clientFirstBare: string;
      expectedServerSignature?: string;
    } | null = null;

    while (true) {
      const fq = this.requireFrames();
      const frame = fq.tryNextFrame() ?? (await fq.nextFrame());

      switch (frame.type) {
        case "R": {
          const view = new DataView(
            frame.payload.buffer,
            frame.payload.byteOffset,
            frame.payload.byteLength
          );
          const authCode = view.getInt32(0, false);

          if (authCode === 0) {
            break;
          } else if (authCode === 3) {
            const pw = textEncoder.encode(`${this.config.password ?? ""}\0`);
            await this.writeRaw(buildFrontendMessage("p", pw));
          } else if (authCode === 5) {
            const salt = frame.payload.subarray(4, 8);
            const inner = md5Hex(`${this.config.password ?? ""}${this.config.user}`);
            const innerBytes = textEncoder.encode(inner);
            const combined = new Uint8Array(innerBytes.byteLength + 4);
            combined.set(innerBytes, 0);
            combined.set(salt, innerBytes.byteLength);
            const digest = `md5${md5Hex(combined)}\0`;
            await this.writeRaw(
              buildFrontendMessage("p", textEncoder.encode(digest))
            );
          } else if (authCode === 10) {
            const clientNonce = randomBytes(18).toString("base64");
            const clientFirstBare = `n=,r=${clientNonce}`;
            const clientFirstMsg = `n,,${clientFirstBare}`;
            scramState = { clientNonce, clientFirstBare };

            const mech = textEncoder.encode("SCRAM-SHA-256\0");
            const msgBytes = textEncoder.encode(clientFirstMsg);
            const body = new Uint8Array(mech.byteLength + 4 + msgBytes.byteLength);
            body.set(mech, 0);
            new DataView(body.buffer).setInt32(
              mech.byteLength,
              msgBytes.byteLength,
              false
            );
            body.set(msgBytes, mech.byteLength + 4);
            await this.writeRaw(buildFrontendMessage("p", body));
          } else if (authCode === 11) {
            if (!scramState) {
              throw new Error("Unexpected SASLContinue without SASL state");
            }
            const serverFirst = textDecoder.decode(frame.payload.subarray(4));
            const attrs = Object.fromEntries(
              serverFirst.split(",").map((kv) => {
                const eq = kv.indexOf("=");
                return [kv.slice(0, eq), kv.slice(eq + 1)];
              })
            );
            const serverNonce = attrs.r ?? "";
            const saltB64 = attrs.s ?? "";
            const iterations = Number(attrs.i ?? "4096");
            if (
              !Number.isInteger(iterations) ||
              iterations < 1 ||
              iterations > 1_000_000
            ) {
              throw new Error(`Invalid SCRAM iteration count: ${attrs.i}`);
            }
            if (!serverNonce.startsWith(scramState.clientNonce)) {
              throw new Error("SCRAM server nonce does not match client nonce");
            }

            const salt = Buffer.from(saltB64, "base64");
            const saltedPassword = pbkdf2Sync(
              this.config.password ?? "",
              salt,
              iterations,
              32,
              "sha256"
            );
            const clientKey = createHmac("sha256", saltedPassword)
              .update("Client Key")
              .digest();
            const storedKey = createHash("sha256").update(clientKey).digest();
            const clientFinalWithoutProof = `c=biws,r=${serverNonce}`;
            const authMessage = `${scramState.clientFirstBare},${serverFirst},${clientFinalWithoutProof}`;
            const clientSignature = createHmac("sha256", storedKey)
              .update(authMessage)
              .digest();
            const clientProof = xorBuffers(clientKey, clientSignature).toString(
              "base64"
            );
            const serverKey = createHmac("sha256", saltedPassword)
              .update("Server Key")
              .digest();
            scramState.expectedServerSignature = createHmac("sha256", serverKey)
              .update(authMessage)
              .digest("base64");

            const clientFinal = `${clientFinalWithoutProof},p=${clientProof}`;
            await this.writeRaw(
              buildFrontendMessage("p", textEncoder.encode(clientFinal))
            );
          } else if (authCode === 12) {
            const serverFinal = textDecoder.decode(frame.payload.subarray(4));
            if (scramState?.expectedServerSignature) {
              const expected = Buffer.from(
                `v=${scramState.expectedServerSignature}`,
                "utf8"
              );
              const actual = Buffer.from(serverFinal, "utf8");
              if (
                expected.length !== actual.length ||
                !timingSafeEqual(expected, actual)
              ) {
                throw new Error("SCRAM server signature verification failed");
              }
            }
          } else {
            throw new Error(`Unsupported Postgres authentication code: ${authCode}`);
          }
          break;
        }

        case "S": {
          let sep = 0;
          while (sep < frame.payload.byteLength && frame.payload[sep] !== 0) sep++;
          const k = textDecoder.decode(frame.payload.subarray(0, sep));
          const v = textDecoder.decode(
            frame.payload.subarray(sep + 1, frame.payload.byteLength - 1)
          );
          this.serverParameters[k] = v;
          break;
        }

        case "K": {
          const view = new DataView(
            frame.payload.buffer,
            frame.payload.byteOffset,
            frame.payload.byteLength
          );
          this.backendProcessId = view.getInt32(0, false);
          this.backendSecretKey = view.getInt32(4, false);
          break;
        }

        case "Z": {
          if (frame.payload.byteLength > 0) {
            const ch = String.fromCharCode(frame.payload[0]!);
            if (ch === "I" || ch === "T" || ch === "E") this.txStatus = ch;
          }
          return;
        }

        case "E": {
          const errFields = parseErrorFields(frame.payload);
          throw new Error(
            `Postgres connection error (${errFields.C ?? "UNKNOWN"}): ${errFields.M ?? "Unknown error"}`
          );
        }

        case "N": {
          break;
        }
      }
    }
  }

  /**
   * Executes a SQL statement using the Simple Query (`'Q'`) protocol.
   */
  async query(sql: string): Promise<PgQueryResult[]> {
    const queryBytes = textEncoder.encode(`${sql}\0`);
    await this.writeRaw(buildFrontendMessage("Q", queryBytes));
    return this.collectQueryResults();
  }

  /**
   * Executes a parameterized SQL statement (`$1`, `$2`, ...) using PostgreSQL v3 Extended Query protocol.
   */
  async queryParams(sql: string, params: unknown[]): Promise<PgQueryResult[]> {
    const pipeline = concatUint8Arrays([
      buildParseMessage(sql),
      buildBindMessage(params),
      buildDescribePortalMessage(),
      buildExecuteMessage(),
      buildSyncMessage(),
    ]);
    await this.writeRaw(pipeline);
    return this.collectQueryResults();
  }

  /**
   * Streams a large query in bounded `batchSize`-row chunks using PostgreSQL Extended Query
   * Portal suspension (`Execute(maxRows)` -> `PortalSuspended ('s')`), keeping peak V8 heap
   * constant regardless of table size.
   */
  async queryPortalBatches(
    sql: string,
    params: unknown[],
    batchSize: number,
    onBatch: (
      rows: Array<Record<string, string | null>>,
      fields: PgFieldDesc[]
    ) => void | Promise<void>
  ): Promise<void> {
    const effectiveBatch = Math.max(1, Math.floor(batchSize));
    const initialPipeline = concatUint8Arrays([
      buildParseMessage(sql),
      buildBindMessage(params),
      buildDescribePortalMessage(),
      buildExecuteMessage("", effectiveBatch),
      buildFlushMessage(),
    ]);
    await this.writeRaw(initialPipeline);

    let currentFields: PgFieldDesc[] = [];
    let batchRows: Array<Record<string, string | null>> = [];
    let finishedPortal = false;
    let pendingError: Error | null = null;

    while (!finishedPortal) {
      const frame = await this.requireFrames().nextFrame();

      switch (frame.type) {
        case "1": // ParseComplete
        case "2": // BindComplete
        case "3": // CloseComplete
        case "n": // NoData
        case "N": // NoticeResponse
        case "S": // ParameterStatus
          break;

        case "T": {
          const view = new DataView(
            frame.payload.buffer,
            frame.payload.byteOffset,
            frame.payload.byteLength
          );
          const numFields = view.getInt16(0, false);
          let pos = 2;
          currentFields = [];
          for (let i = 0; i < numFields; i++) {
            let nameEnd = pos;
            while (
              nameEnd < frame.payload.byteLength &&
              frame.payload[nameEnd] !== 0
            ) {
              nameEnd++;
            }
            const name = textDecoder.decode(
              frame.payload.subarray(pos, nameEnd)
            );
            pos = nameEnd + 1;
            currentFields.push({
              name,
              tableOid: view.getInt32(pos, false),
              columnAttrNumber: view.getInt16(pos + 4, false),
              typeOid: view.getInt32(pos + 6, false),
              typeSize: view.getInt16(pos + 10, false),
              typeMod: view.getInt32(pos + 12, false),
              formatCode: view.getInt16(pos + 16, false),
            });
            pos += 18;
          }
          break;
        }

        case "D": {
          const view = new DataView(
            frame.payload.buffer,
            frame.payload.byteOffset,
            frame.payload.byteLength
          );
          const numCols = view.getInt16(0, false);
          let pos = 2;
          const row: Record<string, string | null> = {};
          for (let i = 0; i < numCols; i++) {
            const len = view.getInt32(pos, false);
            pos += 4;
            const fieldName = currentFields[i]?.name ?? `col_${i}`;
            if (len === -1) {
              row[fieldName] = null;
            } else {
              row[fieldName] = textDecoder.decode(
                frame.payload.subarray(pos, pos + len)
              );
              pos += len;
            }
          }
          batchRows.push(row);
          break;
        }

        case "s": {
          // PortalSuspended: yield batch to caller, release array, and request next batch
          if (batchRows.length > 0) {
            const toDeliver = batchRows;
            batchRows = [];
            await onBatch(toDeliver, currentFields);
          }
          await this.writeRaw(
            concatUint8Arrays([
              buildExecuteMessage("", effectiveBatch),
              buildFlushMessage(),
            ])
          );
          break;
        }

        case "C": {
          if (batchRows.length > 0) {
            const toDeliver = batchRows;
            batchRows = [];
            await onBatch(toDeliver, currentFields);
          }
          finishedPortal = true;
          break;
        }

        case "E": {
          pendingError = new PostgresQueryError(
            parseErrorFields(frame.payload)
          );
          finishedPortal = true;
          break;
        }
      }
    }

    // Send Sync ('S') to close Extended Query cycle and await ReadyForQuery ('Z')
    await this.writeRaw(buildSyncMessage());
    while (true) {
      const fq = this.requireFrames();
      const frame = fq.tryNextFrame() ?? (await fq.nextFrame());
      if (frame.type === "E" && !pendingError) {
        pendingError = new PostgresQueryError(parseErrorFields(frame.payload));
      }
      if (frame.type === "Z") {
        if (frame.payload.byteLength > 0) {
          const ch = String.fromCharCode(frame.payload[0]!);
          if (ch === "I" || ch === "T" || ch === "E") this.txStatus = ch;
        }
        break;
      }
    }
    if (pendingError) {
      throw pendingError;
    }
  }

  private async collectQueryResults(): Promise<PgQueryResult[]> {
    const results: PgQueryResult[] = [];
    let currentFields: PgFieldDesc[] = [];
    let currentRows: Array<Record<string, string | null>> = [];
    let pendingError: Error | null = null;

    while (true) {
      const fq = this.requireFrames();
      const frame = fq.tryNextFrame() ?? (await fq.nextFrame());

      switch (frame.type) {
        case "1": // ParseComplete
        case "2": // BindComplete
        case "3": // CloseComplete
        case "n": // NoData
        case "N": // NoticeResponse
        case "S": // ParameterStatus
          break;

        case "T": {
          const view = new DataView(
            frame.payload.buffer,
            frame.payload.byteOffset,
            frame.payload.byteLength
          );
          const numFields = view.getInt16(0, false);
          let pos = 2;
          currentFields = [];
          currentRows = [];
          for (let i = 0; i < numFields; i++) {
            let nameEnd = pos;
            while (
              nameEnd < frame.payload.byteLength &&
              frame.payload[nameEnd] !== 0
            ) {
              nameEnd++;
            }
            const name = textDecoder.decode(frame.payload.subarray(pos, nameEnd));
            pos = nameEnd + 1;
            const tableOid = view.getInt32(pos, false);
            const columnAttrNumber = view.getInt16(pos + 4, false);
            const typeOid = view.getInt32(pos + 6, false);
            const typeSize = view.getInt16(pos + 10, false);
            const typeMod = view.getInt32(pos + 12, false);
            const formatCode = view.getInt16(pos + 16, false);
            pos += 18;
            currentFields.push({
              name,
              tableOid,
              columnAttrNumber,
              typeOid,
              typeSize,
              typeMod,
              formatCode,
            });
          }
          break;
        }

        case "D": {
          const view = new DataView(
            frame.payload.buffer,
            frame.payload.byteOffset,
            frame.payload.byteLength
          );
          const numCols = view.getInt16(0, false);
          let pos = 2;
          const row: Record<string, string | null> = {};
          for (let i = 0; i < numCols; i++) {
            const len = view.getInt32(pos, false);
            pos += 4;
            const fieldName = currentFields[i]?.name ?? `col_${i}`;
            if (len === -1) {
              row[fieldName] = null;
            } else {
              row[fieldName] = textDecoder.decode(
                frame.payload.subarray(pos, pos + len)
              );
              pos += len;
            }
          }
          currentRows.push(row);
          break;
        }

        case "C": {
          const tag = textDecoder.decode(
            frame.payload.subarray(0, frame.payload.byteLength - 1)
          );
          results.push({
            fields: currentFields,
            rows: currentRows,
            commandTag: tag,
          });
          currentFields = [];
          currentRows = [];
          break;
        }

        case "I": {
          results.push({ fields: [], rows: [], commandTag: "" });
          break;
        }

        case "E": {
          const errFields = parseErrorFields(frame.payload);
          pendingError = new PostgresQueryError(errFields);
          break;
        }

        case "Z": {
          if (frame.payload.byteLength > 0) {
            const ch = String.fromCharCode(frame.payload[0]!);
            if (ch === "I" || ch === "T" || ch === "E") this.txStatus = ch;
          }
          if (pendingError) throw pendingError;
          return results;
        }
      }
    }
  }

  async applyDisplaySettings(): Promise<void> {
    try {
      await this.query(PG_DISPLAY_SETTINGS.join("; "));
      return;
    } catch {
      // Fallback for mock servers that parse single statements only
    }
    for (const stmt of PG_DISPLAY_SETTINGS) {
      try {
        await this.query(stmt);
      } catch {
        // Ignore if unsupported on mock server
      }
    }
  }

  /**
   * Starts logical replication (`START_REPLICATION SLOT ... LOGICAL ...`) in CopyBoth mode.
   */
  async startLogicalReplication(options: {
    slotName: string;
    publicationName: string;
    startLsn?: bigint;
    createSlotIfMissing?: boolean;
    statusIntervalMs?: number;
    /** After `signal` aborts, how long to wait for Postgres to end the stream before closing the socket. */
    stopTimeoutMs?: number;
    /**
     * Close the stream when Postgres has sent nothing for this long, although it was
     * asked to reply. Default `ELECTRIC_REPLICATION_IDLE_TIMEOUT_MS` or 60 s (off for
     * custom `streamFactory` transports, which need not implement the reply); `0`
     * turns it off. The session's `wal_sender_timeout` is set to the same value, so
     * Postgres gives up on this process after the same time if it falls silent.
     */
    idleTimeoutMs?: number;
    /**
     * Supplies the idle timeout instead of `idleTimeoutMs` and is told how each stream
     * fared, so a caller that reconnects can lengthen the timeout when streams keep
     * going quiet with nothing applied in between (see `ReplicationIdlePolicy`). The
     * policy's base is what `wal_sender_timeout` is set to; its current timeout is
     * read while the stream runs, so a lengthened timeout ends with the first commit
     * this stream applies.
     */
    idlePolicy?: ReplicationIdlePolicy;
    /** Called when the idle timeout fires, just before the stream is closed. */
    onIdleTimeout?: (err: Error) => void;
    signal?: AbortSignal;
    seedRelations?: RelationInfo[];
    onAssemblerReady?: (assembler: PgOutputTransactionAssembler) => void;
    onTransaction: (tx: CommittedTransaction) => void | Promise<void>;
    onSchemaChange?: (event: SchemaChangeEvent) => void | Promise<void>;
    onRelation?: (relation: RelationInfo) => void | Promise<void>;
  }): Promise<void> {
    await this.applyDisplaySettings();

    const quotedSlot = `"${options.slotName.replace(/"/g, '""')}"`;
    // pgoutput parses `publication_names` as a comma-separated list of SQL identifiers
    // (folding unquoted names to lower case and splitting on commas), so quote as an
    // identifier first, then as a string literal.
    const quotedPub = quoteLiteral(quoteIdent(options.publicationName));

    if (options.createSlotIfMissing) {
      try {
        await this.query(
          `CREATE_REPLICATION_SLOT ${quotedSlot} LOGICAL pgoutput NOEXPORT_SNAPSHOT`
        );
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        if (
          !(
            msg.includes("42710") ||
            msg.toLowerCase().includes("already exists")
          )
        ) {
          throw err;
        }
      }
    }

    // The timeout this stream starts with is the policy's base, not its current,
    // lengthened value: the session's `wal_sender_timeout` cannot be changed once the
    // stream runs, and the watchdog below must be able to come back down to it.
    let idleTimeoutMs =
      options.idlePolicy?.baseMs ??
      options.idleTimeoutMs ??
      (this.config.streamFactory
        ? 0
        : pgTimeoutFromEnv(
            "ELECTRIC_REPLICATION_IDLE_TIMEOUT_MS",
            DEFAULT_REPLICATION_IDLE_TIMEOUT_MS
          ));
    if (idleTimeoutMs > 0) {
      idleTimeoutMs = await this.alignWalSenderTimeout(idleTimeoutMs);
    }

    const startLsnStr = formatLsn(options.startLsn ?? 0n);
    const startSql = `START_REPLICATION SLOT ${quotedSlot} LOGICAL ${startLsnStr} (proto_version '1', publication_names ${quotedPub})\0`;
    await this.writeRaw(buildFrontendMessage("Q", textEncoder.encode(startSql)));

    while (true) {
      const frame = await this.requireFrames().nextFrame();
      if (frame.type === "W") {
        break;
      }
      if (frame.type === "E") {
        const errFields = parseErrorFields(frame.payload);
        throw new Error(
          `START_REPLICATION failed (${errFields.C ?? "UNKNOWN"}): ${errFields.M ?? "Unknown error"}`
        );
      }
    }

    const assembler = new PgOutputTransactionAssembler({
      onTransaction: options.onTransaction,
      onSchemaChange: options.onSchemaChange,
      onRelation: options.onRelation,
    });
    if (options.seedRelations) {
      for (const rel of options.seedRelations) {
        assembler.seedRelation(rel);
      }
    }
    options.onAssemblerReady?.(assembler);

    // From here on the connection is a stream, not a request waiting for a response.
    this.streamingReplication = true;

    let lastReceivedLsn = options.startLsn ?? 0n;
    let lastAppliedLsn = options.startLsn ?? 0n;

    const sendStandbyStatusUpdate = async (replyRequested = false) => {
      if (!this.socket || this.socket.destroyed) return;
      const statusBuf = new Uint8Array(1 + 8 + 8 + 8 + 8 + 1);
      const view = new DataView(statusBuf.buffer);
      statusBuf[0] = "r".charCodeAt(0);
      view.setBigUint64(1, lastReceivedLsn, false);
      view.setBigUint64(9, lastAppliedLsn, false);
      view.setBigUint64(17, lastAppliedLsn, false);
      view.setBigInt64(25, unixMsToPgTimestampUs(), false);
      statusBuf[33] = replyRequested ? 1 : 0;
      await this.writeRaw(buildFrontendMessage("d", statusBuf));
    };

    // With an idle timeout the walsender expects to hear from us within the same time
    // (see `alignWalSenderTimeout`), also while a long transaction is being applied and
    // the loop below is not reading its requests. So never report less often than a
    // third of it.
    const intervalMs = Math.min(
      options.statusIntervalMs ?? 10_000,
      idleTimeoutMs > 0 ? Math.max(1, Math.floor(idleTimeoutMs / 3)) : Infinity
    );
    const statusTimer = setInterval(() => {
      void sendStandbyStatusUpdate(false).catch(() => {});
    }, intervalMs);
    if (typeof statusTimer === "object" && "unref" in statusTimer) {
      statusTimer.unref();
    }

    // An idle walsender sends nothing, so silence alone says nothing. It does answer a
    // status update that asks for a reply: at once when it is idle or between WAL
    // records, and at its next look at the socket, at most half a `wal_sender_timeout`
    // later, while it replays a large transaction (see `alignWalSenderTimeout`). So
    // ask as soon as the stream goes quiet, which keeps a healthy stream's longest
    // silence near half the timeout, and treat a stream that is still silent at the
    // timeout as dead: close it, which ends the loop below with the timeout error, and
    // the caller reconnects from the last applied LSN exactly as it does after a
    // closed connection.
    //
    // After streams kept timing out with nothing applied, the policy allows a longer
    // silence (see `ReplicationIdlePolicy`). It is read on every check, so the moment
    // a commit is applied this stream is back to the ordinary timeout and a later
    // outage is noticed as fast as on a fresh stream.
    const streamFrames = this.requireFrames();
    const streamWatchdog = new SilenceWatchdog({
      timeoutMs: () =>
        Math.max(idleTimeoutMs, options.idlePolicy?.timeoutMs ?? 0),
      checkIntervalMs: Math.min(
        5_000,
        Math.max(20, Math.floor(idleTimeoutMs / 12))
      ),
      quietAfterMs: 0,
      activity: () => streamFrames.dataEvents,
      isClosed: () => !this.isConnected,
      onQuiet: () => {
        void sendStandbyStatusUpdate(true).catch(() => {});
      },
      onTimeout: (silentMs) => {
        const err = new PgTimeoutError(
          `Replication stream timed out: Postgres sent nothing for ${formatSeconds(Math.round(silentMs))} and did not answer status requests`
        );
        try {
          options.idlePolicy?.noteIdleTimeout(silentMs);
          options.onIdleTimeout?.(err);
        } finally {
          this.socket?.destroy(err);
        }
        return false;
      },
    });
    options.idlePolicy?.noteStreamStart();
    streamWatchdog.start();

    // Graceful stop: when `signal` aborts, finish the transaction being applied, report
    // the final applied LSN to Postgres, then send CopyDone so the walsender ends the
    // stream and releases the replication slot right away for the next instance.
    let copyDoneSent = false;
    let applying = false;
    let forceCloseTimer: ReturnType<typeof setTimeout> | null = null;
    const stopMs = options.stopTimeoutMs ?? 3_000;
    const armForceClose = (delayMs: number) => {
      if (forceCloseTimer) clearTimeout(forceCloseTimer);
      forceCloseTimer = setTimeout(() => {
        void this.close();
      }, delayMs);
      if (typeof forceCloseTimer === "object" && "unref" in forceCloseTimer) {
        forceCloseTimer.unref();
      }
    };
    const beginStop = async () => {
      if (copyDoneSent) return;
      copyDoneSent = true;
      armForceClose(stopMs);
      try {
        await sendStandbyStatusUpdate(false);
        await this.writeRaw(buildFrontendMessage("c", new Uint8Array(0)));
      } catch {
        void this.close();
      }
    };
    const onAbort = () => {
      if (!applying) {
        void beginStop();
      } else {
        // Give the in-flight WAL transaction apply (including subquery move-ins) time to
        // complete, while ensuring a wedged TCP socket cannot stall shutdown indefinitely.
        armForceClose(stopMs * 2);
      }
    };
    options.signal?.addEventListener("abort", onAbort, { once: true });

    try {
      if (options.signal?.aborted) {
        await beginStop();
      }
      while (true) {
        const frame = await this.requireFrames().nextFrame();

        if (frame.type === "d") {
          const subType = String.fromCharCode(frame.payload[0]!);
          const view = new DataView(
            frame.payload.buffer,
            frame.payload.byteOffset,
            frame.payload.byteLength
          );

          if (subType === "w") {
            const walStart = view.getBigUint64(1, false);
            const walEnd = view.getBigUint64(9, false);
            const pgOutputPayload = frame.payload.subarray(25);

            if (walEnd > lastReceivedLsn) {
              lastReceivedLsn = walEnd;
            } else if (walStart > lastReceivedLsn) {
              lastReceivedLsn = walStart;
            }

            applying = true;
            let committed: CommittedTransaction | null;
            try {
              committed = await assembler.pushBinaryFrame(pgOutputPayload);
            } finally {
              applying = false;
            }
            if (committed) {
              if (committed.lsn > lastAppliedLsn) {
                lastAppliedLsn = committed.lsn;
              }
              if (lastAppliedLsn > lastReceivedLsn) {
                lastReceivedLsn = lastAppliedLsn;
              }
              options.idlePolicy?.noteCommitApplied();
              await sendStandbyStatusUpdate(false);
            }
            if (options.signal?.aborted && !copyDoneSent) {
              await beginStop();
            }
          } else if (subType === "k") {
            const walEnd = view.getBigUint64(1, false);
            const replyRequested = frame.payload[17] === 1;
            if (walEnd > lastReceivedLsn) {
              lastReceivedLsn = walEnd;
            }
            if (replyRequested) {
              await sendStandbyStatusUpdate(false);
            }
          }
        } else if (frame.type === "c") {
          if (copyDoneSent) {
            // Postgres confirmed our CopyDone. Report anything applied after it was sent.
            await sendStandbyStatusUpdate(false).catch(() => {});
          } else {
            await this.writeRaw(buildFrontendMessage("c", new Uint8Array(0)));
          }
          break;
        } else if (frame.type === "E") {
          const errFields = parseErrorFields(frame.payload);
          throw new Error(
            `Replication stream error (${errFields.C ?? "UNKNOWN"}): ${errFields.M ?? "Unknown error"}`
          );
        }
      }
    } finally {
      streamWatchdog.stop();
      this.streamingReplication = false;
      clearInterval(statusTimer);
      if (forceCloseTimer) clearTimeout(forceCloseTimer);
      options.signal?.removeEventListener("abort", onAbort);
    }
  }

  /**
   * Makes the walsender on this connection keep the same clock as our idle timeout,
   * and returns the timeout to use.
   *
   * A walsender reads our status updates between WAL records. While it replays one
   * large transaction whose changes are all filtered out (a table outside the
   * publication) it reads nothing and sends nothing until half its
   * `wal_sender_timeout` has passed since it last heard from us. That silence is
   * healthy, so our timeout must be longer than it. Setting `wal_sender_timeout` to
   * our timeout for this session bounds it at about two thirds of our timeout (half,
   * plus the time until we ask), whatever the server's default is. Where the setting
   * cannot be changed, the server's value is the floor.
   */
  private async alignWalSenderTimeout(idleTimeoutMs: number): Promise<number> {
    try {
      await this.query(`SET wal_sender_timeout = ${Math.round(idleTimeoutMs)}`);
      return idleTimeoutMs;
    } catch {
      // Not settable for this role or server version: read it instead.
    }
    try {
      const shown = (await this.query("SHOW wal_sender_timeout"))[0]?.rows[0]
        ?.wal_sender_timeout;
      const serverMs = parsePgDurationMs(shown ?? "");
      // 0 turns the server's timeout off; it then reads replies all the time.
      return serverMs > idleTimeoutMs ? serverMs : idleTimeoutMs;
    } catch {
      return idleTimeoutMs;
    }
  }

  /**
   * Watches for a query whose response has stopped arriving. Silence alone is not a
   * reason to give up (a lock wait is silent too), so after `responseTimeoutMs` a
   * fresh connection is tried. If Postgres answers that one the query is only slow
   * and keeps waiting; if nothing answers, this connection is closed and the pending
   * query fails with a `PgTimeoutError`.
   */
  private startResponseWatchdog(): void {
    const timeoutMs =
      this.config.responseTimeoutMs ??
      pgTimeoutFromEnv(
        "ELECTRIC_PG_RESPONSE_TIMEOUT_MS",
        DEFAULT_PG_RESPONSE_TIMEOUT_MS
      );
    const frames = this.frames;
    if (!frames || !(timeoutMs > 0)) return;
    this.responseWatchdog?.stop();
    this.responseWatchdog = new SilenceWatchdog({
      timeoutMs,
      activity: () => frames.dataEvents,
      expecting: () => frames.hasWaiter && !this.streamingReplication,
      isClosed: () => !this.isConnected,
      onTimeout: async (silentMs) => {
        const seen = frames.dataEvents;
        if (await probePostgresAnswers(this.config)) return true;
        // The probe usually ends on a timer, and timers run before socket reads in
        // an event-loop turn: let pending reads on this connection be counted first.
        await new Promise<void>((resolve) => setImmediate(resolve));
        const sock = this.socket;
        if (!sock || sock.destroyed || !frames.hasWaiter) return true;
        // This connection said something while the probe was out. Whatever is wrong
        // with new connections, this query is being answered: keep waiting.
        if (frames.dataEvents !== seen) return true;
        sock.destroy(
          new PgTimeoutError(
            `Postgres at ${this.config.host}:${this.config.port} stopped answering: no response for ${formatSeconds(Math.round(silentMs))} and a new connection got no answer either`
          )
        );
        return false;
      },
    });
    this.responseWatchdog.start();
  }

  async close(): Promise<void> {
    this.responseWatchdog?.stop();
    this.responseWatchdog = null;
    const sock = this.socket;
    this.socket = null;
    if (!sock || sock.destroyed) return;
    try {
      sock.write(buildFrontendMessage("X", new Uint8Array(0)));
    } catch {
      // Ignore write error during teardown
    }
    sock.destroy();
  }

  private requireFrames(): SocketFrameQueue {
    if (!this.frames) {
      throw new Error("PostgresWireClient is not connected");
    }
    return this.frames;
  }

  private writeRaw(bytes: Uint8Array): Promise<void> {
    const sock = this.socket;
    if (!sock || sock.destroyed) {
      return Promise.reject(new Error("PostgreSQL socket is not open"));
    }
    return new Promise((resolve, reject) => {
      sock.write(bytes, (err) => {
        if (err) reject(err);
        else resolve();
      });
    });
  }
}

/** Parses a duration as `SHOW` prints it (`1min`, `60s`, `500ms`, `0`). Unknown text is 0. */
export function parsePgDurationMs(text: string): number {
  const m = /^\s*(\d+(?:\.\d+)?)\s*(us|ms|s|min|h|d)?\s*$/.exec(text);
  if (!m) return 0;
  const unitMs: Record<string, number> = {
    us: 0.001,
    ms: 1,
    s: 1000,
    min: 60_000,
    h: 3_600_000,
    d: 86_400_000,
  };
  return Number(m[1]) * unitMs[m[2] ?? "ms"]!;
}

/**
 * Whether Postgres answers a brand-new connection right now. Used to tell a slow
 * query from a dead database, so only "nobody answered" counts as no: an error that
 * Postgres sent (too many connections, shutting down) is an answer.
 */
function probePostgresAnswers(config: PgConnectionConfig): Promise<boolean> {
  const key = `${config.host}:${config.port}/${config.database}/${config.user}`;
  return sharedProbe(key, async () => {
    const probe = new PostgresWireClient({
      ...config,
      replication: false,
      responseTimeoutMs: 0,
      connectTimeoutMs:
        (config.connectTimeoutMs ??
          pgTimeoutFromEnv(
            "ELECTRIC_PG_CONNECT_TIMEOUT_MS",
            DEFAULT_PG_CONNECT_TIMEOUT_MS
          )) || DEFAULT_PG_CONNECT_TIMEOUT_MS,
    });
    try {
      await probe.connect();
      return true;
    } catch (err) {
      return !isNoAnswerError(err);
    } finally {
      await probe.close().catch(() => {});
    }
  });
}

function quoteIdent(ident: string): string {
  return `"${ident.replace(/"/g, '""')}"`;
}

function quoteLiteral(val: string): string {
  return `'${val.replace(/'/g, "''")}'`;
}

function isSqlIdentStart(ch: string): boolean {
  const code = ch.charCodeAt(0);
  return (
    (code >= 65 && code <= 90) ||
    (code >= 97 && code <= 122) ||
    code === 95 ||
    code >= 0x80
  );
}

function isSqlIdentCont(ch: string): boolean {
  const code = ch.charCodeAt(0);
  return (
    isSqlIdentStart(ch) ||
    (code >= 48 && code <= 57) ||
    code === 36 // $
  );
}

/**
 * Scans a PostgreSQL SQL fragment and invokes `onParam(n, raw)` for every positional
 * parameter placeholder (`$1`, `$2`, ...) outside single-quoted strings (`'...'`),
 * escape-string literals (`E'...'` / `e'...'`), dollar-quoted strings (`$$...$$` / `$tag$...$tag$`),
 * double-quoted identifiers (`"..."`), unquoted identifiers (`col$2`), and `--` / nested `/* ... *\/` comments.
 */
export function rewriteSqlPlaceholders(
  sql: string,
  onParam: (index: number, rawToken: string) => string
): string {
  let out = "";
  let i = 0;
  const len = sql.length;

  while (i < len) {
    const ch = sql[i]!;

    // Escape-string literal (`E'...'` or `e'...'` with `\` and `''` escapes)
    if (
      (ch === "e" || ch === "E") &&
      sql[i + 1] === "'" &&
      (i === 0 || !isSqlIdentCont(sql[i - 1]!))
    ) {
      out += ch + "'";
      i += 2;
      while (i < len) {
        const c = sql[i]!;
        if (c === "\\") {
          out += c;
          i++;
          if (i < len) {
            out += sql[i]!;
            i++;
          }
          continue;
        }
        out += c;
        i++;
        if (c === "'") {
          if (sql[i] === "'") {
            out += "'";
            i++;
          } else {
            break;
          }
        }
      }
      continue;
    }

    // Standard single-quoted string literal (`'...'` with `''` escape)
    if (ch === "'") {
      out += ch;
      i++;
      while (i < len) {
        const c = sql[i]!;
        out += c;
        i++;
        if (c === "'") {
          if (sql[i] === "'") {
            out += "'";
            i++;
          } else {
            break;
          }
        }
      }
      continue;
    }

    // Double-quoted identifier (`"..."` with `""` escape)
    if (ch === '"') {
      out += ch;
      i++;
      while (i < len) {
        const c = sql[i]!;
        out += c;
        i++;
        if (c === '"') {
          if (sql[i] === '"') {
            out += '"';
            i++;
          } else {
            break;
          }
        }
      }
      continue;
    }

    // Single-line comment (`-- ...` terminated by `\n` or `\r`, matching PostgreSQL `scan.l`)
    if (ch === "-" && sql[i + 1] === "-") {
      const start = i;
      i += 2;
      while (i < len && sql[i] !== "\n" && sql[i] !== "\r") i++;
      out += sql.slice(start, i);
      continue;
    }

    // Block comment (`/* ... */`, supporting PostgreSQL nested block comments)
    if (ch === "/" && sql[i + 1] === "*") {
      const start = i;
      i += 2;
      let depth = 1;
      while (i < len && depth > 0) {
        if (sql[i] === "/" && sql[i + 1] === "*") {
          depth++;
          i += 2;
        } else if (sql[i] === "*" && sql[i + 1] === "/") {
          depth--;
          i += 2;
        } else {
          i++;
        }
      }
      out += sql.slice(start, i);
      continue;
    }

    // Dollar-quoted string (`$$...$$` or `$tag$...$tag$`; tag cannot start with a digit)
    if (ch === "$") {
      const next = sql[i + 1];
      if (next === "$" || (next !== undefined && isSqlIdentStart(next))) {
        let tagEnd = i + 1;
        if (next !== "$") {
          tagEnd++;
          while (
            tagEnd < len &&
            sql[tagEnd] !== "$" &&
            isSqlIdentCont(sql[tagEnd]!)
          ) {
            tagEnd++;
          }
        }
        if (tagEnd < len && sql[tagEnd] === "$") {
          const tag = sql.slice(i, tagEnd + 1);
          const closeIdx = sql.indexOf(tag, tagEnd + 1);
          if (closeIdx >= 0) {
            out += sql.slice(i, closeIdx + tag.length);
            i = closeIdx + tag.length;
            continue;
          }
          out += sql.slice(i);
          break;
        }
      }

      // Positional parameter `$1`, `$2`, ...
      if (next !== undefined && next >= "0" && next <= "9") {
        let j = i + 1;
        while (j < len && sql[j]! >= "0" && sql[j]! <= "9") j++;
        const rawToken = sql.slice(i, j);
        const num = Number(sql.slice(i + 1, j));
        out += num >= 1 ? onParam(num, rawToken) : rawToken;
        i = j;
        continue;
      }
    }

    // Unquoted identifier (may contain `$` in continuation characters, e.g. `col$2` or `date'...'`)
    if (isSqlIdentStart(ch)) {
      const start = i;
      i++;
      while (i < len && isSqlIdentCont(sql[i]!)) i++;
      out += sql.slice(start, i);
      continue;
    }

    out += ch;
    i++;
  }

  return out;
}

/**
 * Extracts ordered `$1..$n` parameter array from a `{ "1": ..., "2": ... }` record.
 */
export function buildOrderedParamList(
  params?: Record<string, unknown>,
  sql?: string
): unknown[] {
  if (!params || Object.keys(params).length === 0) {
    if (!sql) return [];
  }
  let maxIdx = 0;
  if (params) {
    for (const key of Object.keys(params)) {
      const normalized = key.startsWith("$") ? key.slice(1) : key;
      const n = Number(normalized);
      if (Number.isInteger(n) && n > maxIdx) {
        maxIdx = n;
      }
    }
  }
  if (sql) {
    rewriteSqlPlaceholders(sql, (n, raw) => {
      if (n > maxIdx) maxIdx = n;
      return raw;
    });
  }
  const out: unknown[] = [];
  for (let i = 1; i <= maxIdx; i++) {
    const val = params
      ? String(i) in params
        ? params[String(i)]
        : `$${i}` in params
          ? params[`$${i}`]
          : null
      : null;
    out.push(val ?? null);
  }
  return out;
}

/**
 * Shifts `$1, $2, ...` parameter placeholders outside string/identifier quotes by `offset`.
 */
export function shiftSqlPlaceholders(sql: string, offset: number): string {
  if (offset === 0) return sql;
  return rewriteSqlPlaceholders(sql, (num) => `$${num + offset}`);
}

/**
 * SnapshotProvider backed by a PostgreSQL TCP wire connection.
 * Runs consistent `REPEATABLE READ` queries and introspects catalog metadata.
 */
export class PostgresSnapshotProvider implements SnapshotProvider {
  private readonly databaseUrl: string;
  private readonly streamFactory?: () => PgTransportStream | Promise<PgTransportStream>;
  private readonly maxConnections: number;
  private readonly idleClients: PostgresWireClient[] = [];
  private readonly poolWaiters: Array<{
    resolve: (c: PostgresWireClient) => void;
    reject: (err: Error) => void;
  }> = [];
  private activeConnections = 0;
  private closed = false;

  constructor(
    databaseUrl: string,
    streamFactory?: () => PgTransportStream | Promise<PgTransportStream>,
    maxConnections = 4
  ) {
    this.databaseUrl = databaseUrl;
    this.streamFactory = streamFactory;
    this.maxConnections = Math.max(1, maxConnections);
  }

  private async withClient<T>(
    fn: (client: PostgresWireClient) => Promise<T>
  ): Promise<T> {
    if (this.streamFactory || this.closed) {
      const client = PostgresWireClient.fromUrl(
        this.databaseUrl,
        false,
        this.streamFactory
      );
      await client.connect();
      try {
        await client.applyDisplaySettings();
        return await fn(client);
      } finally {
        await client.close();
      }
    }

    const client = await this.acquirePooledClient();
    try {
      return await fn(client);
    } finally {
      await this.releasePooledClient(client);
    }
  }

  private async acquirePooledClient(): Promise<PostgresWireClient> {
    while (this.idleClients.length > 0) {
      const idle = this.idleClients.pop()!;
      if (idle.isConnected) {
        idle.ref();
        this.activeConnections++;
        return idle;
      }
    }

    if (this.activeConnections < this.maxConnections) {
      this.activeConnections++;
      try {
        const client = PostgresWireClient.fromUrl(this.databaseUrl, false);
        await client.connect();
        await client.applyDisplaySettings();
        return client;
      } catch (err) {
        this.activeConnections--;
        this.pumpWaiters();
        throw err;
      }
    }

    return new Promise<PostgresWireClient>((resolve, reject) => {
      this.poolWaiters.push({ resolve, reject });
    });
  }

  private async releasePooledClient(client: PostgresWireClient): Promise<void> {
    if (this.closed || !client.isConnected) {
      this.activeConnections = Math.max(0, this.activeConnections - 1);
      await client.close().catch(() => {});
      this.pumpWaiters();
      return;
    }

    if (client.txStatus !== "I") {
      try {
        await client.query("ROLLBACK");
      } catch {
        this.activeConnections = Math.max(0, this.activeConnections - 1);
        await client.close().catch(() => {});
        this.pumpWaiters();
        return;
      }
    }

    if (this.poolWaiters.length > 0) {
      const next = this.poolWaiters.shift()!;
      next.resolve(client);
      return;
    }

    this.activeConnections = Math.max(0, this.activeConnections - 1);
    client.unref();
    this.idleClients.push(client);
  }

  private pumpWaiters(): void {
    if (
      this.poolWaiters.length === 0 ||
      this.activeConnections >= this.maxConnections ||
      this.closed
    ) {
      return;
    }
    const waiter = this.poolWaiters.shift()!;
    this.acquirePooledClient().then(waiter.resolve, waiter.reject);
  }

  async close(): Promise<void> {
    this.closed = true;
    const toClose = this.idleClients.splice(0);
    for (const w of this.poolWaiters.splice(0)) {
      w.reject(new Error("PostgresSnapshotProvider closed"));
    }
    await Promise.allSettled(toClose.map((c) => c.close()));
  }

  async queryTableSnapshot(def: ShapeDefinition): Promise<TableSnapshot> {
    if (this.streamFactory) {
      return this.withClient(async (client) => {
        const relation = await this.fetchRelationMetadata(
          client,
          def.schema,
          def.table
        );
        if (!relation) {
          throw new Error(
            `Relation "${def.schema}"."${def.table}" does not exist`
          );
        }

        await client.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
        const { lsn, pgSnapshot } = await this.captureSnapshotContext(client);

        let selectSql = `SELECT * FROM ${quoteIdent(def.schema)}.${quoteIdent(def.table)}`;
        let bindParams: unknown[] = [];
        if (def.where) {
          selectSql += ` WHERE ${def.where}`;
          bindParams = buildOrderedParamList(def.params, def.where);
        }

        const dataRes = await client.queryParams(selectSql, bindParams);
        await client.query("COMMIT");

        const rows = this.normalizeResultRows(relation, dataRes[0]?.rows ?? []);
        return { relation, lsn, pgSnapshot, rows };
      });
    }

    const collected: RowData[] = [];
    const { relation, lsn, pgSnapshot } = await this.queryTableSnapshotStream(
      def,
      (batch) => {
        for (const r of batch) collected.push(r);
      }
    );
    return { relation, lsn, pgSnapshot, rows: collected };
  }

  async queryTableSnapshotStream(
    def: ShapeDefinition,
    onRowsBatch: (
      rows: RowData[],
      meta: { relation: RelationInfo; lsn: bigint; pgSnapshot?: PgSnapshot }
    ) => void | Promise<void>,
    batchSize = 2000,
    knownRelation?: RelationInfo
  ): Promise<{ relation: RelationInfo; lsn: bigint; pgSnapshot?: PgSnapshot }> {
    if (this.streamFactory) {
      const snap = await this.queryTableSnapshot(def);
      const meta = {
        relation: snap.relation,
        lsn: snap.lsn,
        pgSnapshot: snap.pgSnapshot,
      };
      for (let i = 0; i < snap.rows.length; i += batchSize) {
        await onRowsBatch(snap.rows.slice(i, i + batchSize), meta);
      }
      return meta;
    }

    return this.withClient(async (client) => {
      const relation =
        knownRelation ??
        (await this.fetchRelationMetadata(client, def.schema, def.table));
      if (!relation) {
        throw new Error(
          `Relation "${def.schema}"."${def.table}" does not exist`
        );
      }

      await client.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");

      const { lsn, pgSnapshot } = await this.captureSnapshotContext(client);
      const meta = { relation, lsn, pgSnapshot };

      let selectSql = `SELECT * FROM ${quoteIdent(def.schema)}.${quoteIdent(def.table)}`;
      let bindParams: unknown[] = [];
      if (def.where) {
        selectSql += ` WHERE ${def.where}`;
        bindParams = buildOrderedParamList(def.params, def.where);
      }

      await client.queryPortalBatches(
        selectSql,
        bindParams,
        batchSize,
        async (rawBatch) => {
          const normalized = this.normalizeResultRows(relation, rawBatch);
          await onRowsBatch(normalized, meta);
        }
      );

      await client.query("COMMIT");
      return meta;
    });
  }

  async querySubsetSnapshot(
    def: ShapeDefinition,
    subset: SubsetParams,
    knownRelation?: RelationInfo
  ): Promise<SubsetSnapshotResult> {
    return this.withClient(async (client) => {
      const relation =
        knownRelation ??
        (await this.fetchRelationMetadata(client, def.schema, def.table));
      if (!relation) {
        throw new Error(`Relation "${def.schema}"."${def.table}" does not exist`);
      }

      await client.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");

      const { lsn, pgSnapshot } = await this.captureSnapshotContext(client);

      const baseParams = def.where
        ? buildOrderedParamList(def.params, def.where)
        : [];
      const subsetParams = subset.where
        ? buildOrderedParamList(subset.params, subset.where)
        : [];

      // Each client-written fragment is followed by a newline: a fragment may end
      // with a `--` comment, which would otherwise comment out what comes next
      // (the closing parenthesis, or LIMIT / OFFSET).
      const whereParts: string[] = [];
      if (def.where) {
        whereParts.push(`(${def.where}\n)`);
      }
      if (subset.where) {
        const shifted = shiftSqlPlaceholders(subset.where, baseParams.length);
        whereParts.push(`(${shifted}\n)`);
      }

      let sql = `SELECT * FROM ${quoteIdent(def.schema)}.${quoteIdent(def.table)}`;
      if (whereParts.length > 0) {
        sql += ` WHERE ${whereParts.join(" AND ")}`;
      }
      if (subset.orderBy) {
        sql += ` ORDER BY ${subset.orderBy}\n`;
      }
      if (subset.limit !== undefined) {
        sql += ` LIMIT ${Math.floor(subset.limit)}`;
      }
      if (subset.offset !== undefined) {
        sql += ` OFFSET ${Math.floor(subset.offset)}`;
      }

      const allParams = [...baseParams, ...subsetParams];
      const dataRes = await client.queryParams(sql, allParams);
      await client.query("COMMIT");

      const rows = this.normalizeResultRows(relation, dataRes[0]?.rows ?? []);
      return {
        relation,
        lsn,
        pgSnapshot: pgSnapshot ?? { xmin: 0n, xmax: 0n, xipList: [] },
        rows,
      };
    });
  }

  async queryRows(
    schema: string,
    table: string,
    whereClause?: string,
    params?: unknown[]
  ): Promise<{
    relation: RelationInfo;
    lsn: bigint;
    pgSnapshot: PgSnapshot;
    rows: RowData[];
  }> {
    return this.withClient(async (client) => {
      const relation = await this.fetchRelationMetadata(client, schema, table);
      if (!relation) {
        throw new Error(`Relation "${schema}"."${table}" does not exist`);
      }

      await client.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
      const { lsn, pgSnapshot } = await this.captureSnapshotContext(client);

      let sql = `SELECT * FROM ${quoteIdent(schema)}.${quoteIdent(table)}`;
      if (whereClause) {
        sql += ` WHERE ${whereClause}`;
      }
      const dataRes = await client.queryParams(sql, params ?? []);
      await client.query("COMMIT");

      const rows = this.normalizeResultRows(relation, dataRes[0]?.rows ?? []);
      return {
        relation,
        lsn,
        pgSnapshot: pgSnapshot ?? { xmin: 0n, xmax: 0n, xipList: [] },
        rows,
      };
    });
  }

  async getRelationInfo(
    schema: string,
    table: string
  ): Promise<RelationInfo | null> {
    return this.withClient((client) =>
      this.fetchRelationMetadata(client, schema, table)
    );
  }

  async getRelationInfoByOid(oid: number): Promise<RelationInfo | null> {
    return this.withClient(async (client) => {
      const relSql = `
        SELECT c.oid, n.nspname AS schema_name, c.relname AS rel_name, c.relreplident, c.relkind
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE c.oid = ${Math.floor(oid)}
          AND c.relkind IN ('r', 'p')
      `;
      const relRes = await client.query(relSql);
      const relRow = relRes[0]?.rows[0];
      if (!relRow || !relRow.schema_name || !relRow.rel_name) return null;
      return await this.fetchRelationMetadata(
        client,
        relRow.schema_name,
        relRow.rel_name
      );
    });
  }

  private async captureSnapshotContext(
    client: PostgresWireClient
  ): Promise<{ lsn: bigint; pgSnapshot?: PgSnapshot }> {
    const res = await client.query(
      "SELECT pg_current_wal_lsn() AS lsn, pg_current_snapshot()::text AS snapshot"
    );
    const row = res[0]?.rows[0];
    const lsn = parseLsn(row?.lsn ?? "0/0");
    const snapStr = row?.snapshot ?? null;
    const pgSnapshot = snapStr ? parsePgSnapshot(snapStr) : undefined;
    return { lsn, pgSnapshot };
  }

  private normalizeResultRows(
    relation: RelationInfo,
    rawRows: Array<Record<string, string | null>>
  ): RowData[] {
    return rawRows.map((raw) => {
      const normalized: RowData = {};
      for (const col of relation.columns) {
        const v = raw[col.name] ?? null;
        normalized[col.name] = normalizeWireValue(
          v,
          col.typeName,
          col.dimensions ?? 0
        );
      }
      return normalized;
    });
  }

  private async fetchRelationMetadata(
    client: PostgresWireClient,
    schema: string,
    table: string
  ): Promise<RelationInfo | null> {
    const relSql = `
      SELECT c.oid, c.relreplident, c.relkind
      FROM pg_class c
      JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = ${quoteLiteral(schema)}
        AND c.relname = ${quoteLiteral(table)}
        AND c.relkind IN ('r', 'p')
    `;
    const relRes = await client.query(relSql);
    const relRow = relRes[0]?.rows[0];
    if (!relRow) return null;

    const oid = Number(relRow.oid ?? "0");
    const replChar = relRow.relreplident ?? "d";
    const replicaIdentity =
      replChar === "d" || replChar === "n" || replChar === "f" || replChar === "i"
        ? replChar
        : "d";
    const relkindChar = relRow.relkind;
    const relkind =
      relkindChar === "p" || relkindChar === "r" ? relkindChar : undefined;

    const colSql = `
      SELECT
        a.attname AS name,
        a.atttypid AS type_oid,
        a.atttypmod AS type_mod,
        a.attnotnull AS not_null,
        a.attndims AS dims,
        COALESCE(i.indisprimary, false) AS is_pk,
        array_position(i.indkey, a.attnum) AS pk_pos,
        t.typname AS type_name,
        t.typtype AS typtype,
        t.typnamespace AS typnamespace,
        t.typcategory AS typcategory,
        et.typname AS elem_type_name,
        et.typtype AS elem_typtype,
        et.typnamespace AS elem_typnamespace,
        to_jsonb(co) AS coll_json,
        (SELECT tn.nspname FROM pg_namespace tn
          WHERE tn.oid = COALESCE(et.typnamespace, t.typnamespace)) AS type_schema,
        pg_catalog.pg_type_is_visible(COALESCE(et.oid, t.oid)) AS type_visible,
        (SELECT to_jsonb(array_agg(e.enumlabel ORDER BY e.enumsortorder)) FROM pg_enum e
          WHERE e.enumtypid = COALESCE(et.oid, t.oid)) AS enum_labels
      FROM pg_attribute a
      JOIN pg_type t ON t.oid = a.atttypid
      LEFT JOIN pg_type et ON et.oid = t.typelem AND t.typcategory = 'A'
      LEFT JOIN pg_collation co ON co.oid = a.attcollation
      LEFT JOIN pg_index i
        ON i.indrelid = a.attrelid
        AND i.indisprimary = true
        AND a.attnum = ANY(i.indkey)
      WHERE a.attrelid = ${oid}
        AND a.attnum > 0
        AND NOT a.attisdropped
      ORDER BY a.attnum ASC
    `;
    const colRes = await client.query(colSql);
    const colRows = colRes[0]?.rows ?? [];
    const defaultCollation = colRows.some((r) => r.coll_json)
      ? await this.fetchDefaultCollation(client)
      : undefined;

    let fallbackPkIndex = 0;
    const columns: RelationColumn[] = colRows.map((r) => {
      const typeOid = Number(r.type_oid ?? "25");
      const typeMod = Number(r.type_mod ?? "-1");
      const isKey = r.is_pk === "t" || r.is_pk === "true";
      const notNull = r.not_null === "t" || r.not_null === "true";

      let typeName: string;
      let dims: number;
      let isBuiltinType: boolean;

      if (r.type_name) {
        const isArray = r.typcategory === "A" && Boolean(r.elem_type_name);
        typeName = isArray ? r.elem_type_name! : r.type_name;
        const baseNamespace = Number(
          (isArray ? r.elem_typnamespace : r.typnamespace) ?? "11"
        );
        const baseTyptype =
          (isArray ? r.elem_typtype : r.typtype) ?? "b";
        isBuiltinType = baseNamespace === 11 && baseTyptype === "b";
        const attDims = Number(r.dims ?? "0");
        dims = isArray ? Math.max(1, attDims) : 0;
      } else {
        const resolved = resolvePgTypeOid(typeOid);
        typeName = resolved.typeName;
        dims = Math.max(resolved.dimensions, Number(r.dims ?? "0"));
        isBuiltinType = resolved.isBuiltin;
      }

      const col: RelationColumn = {
        name: r.name ?? "",
        typeOid,
        typeName,
        typeMod,
        isKey,
        notNull,
        dimensions: dims,
        isBuiltinType,
        ...(dims === 0 && r.typtype === "e" ? { isEnum: true } : {}),
      };
      const collation = r.coll_json
        ? collationFromCatalog(r.coll_json, defaultCollation)
        : undefined;
      if (collation) col.collation = collation;
      if (!isBuiltinType && r.type_schema) col.typeSchema = r.type_schema;
      if (!isBuiltinType && (r.type_visible === "f" || r.type_visible === "false")) {
        col.typeVisible = false;
      }
      if (r.enum_labels) {
        try {
          const labels: unknown = JSON.parse(r.enum_labels);
          if (Array.isArray(labels) && labels.every((l) => typeof l === "string")) {
            col.enumLabels = labels as string[];
          }
        } catch {
          // Not an enum as far as the evaluator is concerned.
        }
      }
      if (isKey) {
        col.pkIndex =
          r.pk_pos !== null && r.pk_pos !== undefined
            ? Math.max(0, Number(r.pk_pos) - 1)
            : fallbackPkIndex++;
      }
      return col;
    });

    // Introspect partition parent / children if any
    let parent: { schema: string; table: string; oid?: number } | undefined;
    let children: Array<{ schema: string; table: string; oid?: number }> | undefined;

    try {
      const inhSql = `
        WITH RECURSIVE
        parents AS (
          SELECT p.oid, pn.nspname AS schema_name, p.relname AS rel_name, p.relispartition
          FROM pg_inherits inh
          JOIN pg_class p ON p.oid = inh.inhparent
          JOIN pg_namespace pn ON pn.oid = p.relnamespace
          WHERE inh.inhrelid = ${oid}
          UNION ALL
          SELECT gp.oid, gpn.nspname AS schema_name, gp.relname AS rel_name, gp.relispartition
          FROM parents cur
          JOIN pg_inherits inh ON inh.inhrelid = cur.oid
          JOIN pg_class gp ON gp.oid = inh.inhparent
          JOIN pg_namespace gpn ON gpn.oid = gp.relnamespace
        )
        SELECT oid, schema_name, rel_name FROM parents WHERE NOT relispartition LIMIT 1
      `;
      const parentRes = await client.query(inhSql);
      const pRow = parentRes[0]?.rows[0];
      if (pRow?.schema_name && pRow?.rel_name) {
        parent = {
          schema: pRow.schema_name,
          table: pRow.rel_name,
          oid: pRow.oid ? Number(pRow.oid) : undefined,
        };
      }

      if (relkind === "p") {
        const childSql = `
          WITH RECURSIVE
          descendants AS (
            SELECT c.oid, cn.nspname AS schema_name, c.relname AS rel_name
            FROM pg_inherits inh
            JOIN pg_class c ON c.oid = inh.inhrelid
            JOIN pg_namespace cn ON cn.oid = c.relnamespace
            WHERE inh.inhparent = ${oid}
            UNION ALL
            SELECT gc.oid, gcn.nspname AS schema_name, gc.relname AS rel_name
            FROM descendants cur
            JOIN pg_inherits inh ON inh.inhparent = cur.oid
            JOIN pg_class gc ON gc.oid = inh.inhrelid
            JOIN pg_namespace gcn ON gcn.oid = gc.relnamespace
          )
          SELECT oid, schema_name, rel_name FROM descendants
        `;
        const childRes = await client.query(childSql);
        const cRows = childRes[0]?.rows ?? [];
        children = cRows
          .filter((cr) => cr.schema_name && cr.rel_name)
          .map((cr) => ({
            schema: cr.schema_name!,
            table: cr.rel_name!,
            oid: cr.oid ? Number(cr.oid) : undefined,
          }));
      }
    } catch {
      // Ignore if pg_inherits is unsupported on mock server
    }

    return {
      oid,
      schema,
      table,
      replicaIdentity,
      relkind,
      parent,
      children,
      columns,
      ...(defaultCollation ? { defaultCollation } : {}),
      catalogVersion: RELATION_CATALOG_VERSION,
    };
  }

  /**
   * `$1::type::text` for each request, on a pooled connection (which has the same display
   * settings as the replication connection). The parameter is sent untyped, so Postgres reads
   * it with the target type's input function, exactly as it reads a quoted literal or a shape
   * parameter compared with a column of that type.
   */
  async canonicalizeValues(
    requests: readonly PgCanonicalizeRequest[]
  ): Promise<PgCanonicalizeResult[]> {
    if (requests.length === 0) return [];
    return this.withClient(async (client) => {
      const results: PgCanonicalizeResult[] = [];
      for (const req of requests) {
        const dims = req.isArray ? "[]" : "";
        const source = req.from ? `($1::${req.from}${dims})` : "$1";
        const sql = `SELECT ${source}::${req.type}${dims}::text AS canonical`;
        try {
          const res = await client.queryParams(sql, [req.value]);
          const row = res[0]?.rows[0];
          if (!row || !("canonical" in row)) {
            throw new Error("Postgres returned no value for a constant of the where clause");
          }
          results.push({ ok: true, text: row.canonical ?? null });
        } catch (err) {
          const code = (err as { code?: string }).code;
          // Class 22 is a data exception (bad date, bad uuid, out of range); 42 covers a cast
          // that doesn't exist. Anything else is a failure of the connection, not the value.
          if (typeof code === "string" && (code.startsWith("22") || code.startsWith("42"))) {
            const message = (err as Error).message.replace(/^Postgres query error \([^)]*\): /, "");
            results.push({ ok: false, error: message });
          } else {
            throw err;
          }
        }
      }
      return results;
    });
  }

  private defaultCollationCache?: Promise<PgCollationInfo | undefined>;

  /** The database's default collation (what `COLLATE "default"` and text literals use). */
  private fetchDefaultCollation(
    client: PostgresWireClient
  ): Promise<PgCollationInfo | undefined> {
    this.defaultCollationCache ??= client
      .query(
        "SELECT to_jsonb(d) AS db_json FROM pg_database d WHERE d.datname = current_database()"
      )
      .then((res) => {
        const json = res[0]?.rows[0]?.db_json;
        return json ? databaseCollationFromCatalog(json) : undefined;
      })
      .catch(() => {
        this.defaultCollationCache = undefined;
        return undefined;
      });
    return this.defaultCollationCache;
  }
}

/**
 * Builds the evaluator's view of a collation from a `pg_database` / `pg_collation` row
 * (as JSON, so the columns that differ between Postgres versions are all optional).
 */
function describeCollation(
  provider: string | undefined,
  collate: string | undefined,
  ctype: string | undefined,
  locale: string | undefined,
  deterministic: boolean,
  name: string
): PgCollationInfo {
  const isCLocale = (l: string | undefined) => l === "C" || l === "POSIX";
  if (provider === "b") {
    // PG17+ builtin provider: "C" (byte order, ASCII case) or "C.UTF-8" / "PG_UNICODE_FAST"
    // (code point order, Unicode case mapping).
    return { name, byteOrder: true, asciiCase: isCLocale(locale), deterministic };
  }
  if (provider === "i") {
    return { name, byteOrder: false, asciiCase: false, deterministic };
  }
  return {
    name,
    byteOrder: isCLocale(collate),
    asciiCase: isCLocale(ctype),
    deterministic,
  };
}

export function databaseCollationFromCatalog(json: string): PgCollationInfo | undefined {
  try {
    const d = JSON.parse(json) as Record<string, unknown>;
    const str = (k: string) => (typeof d[k] === "string" ? (d[k] as string) : undefined);
    const provider = str("datlocprovider") ?? "c";
    const locale = str("datlocale") ?? str("daticulocale");
    const collate = str("datcollate");
    return describeCollation(
      provider,
      collate,
      str("datctype"),
      locale,
      true,
      provider === "c" ? (collate ?? "default") : (locale ?? collate ?? "default")
    );
  } catch {
    return undefined;
  }
}

export function collationFromCatalog(
  json: string,
  databaseDefault: PgCollationInfo | undefined
): PgCollationInfo | undefined {
  try {
    const c = JSON.parse(json) as Record<string, unknown>;
    const str = (k: string) => (typeof c[k] === "string" ? (c[k] as string) : undefined);
    const name = str("collname") ?? "default";
    const provider = str("collprovider");
    if (name === "default" || provider === "d") return databaseDefault;
    if (name === "C" || name === "POSIX") {
      return { name, byteOrder: true, asciiCase: true, deterministic: true };
    }
    return describeCollation(
      provider,
      str("collcollate"),
      str("collctype"),
      str("colllocale") ?? str("colliculocale"),
      c.collisdeterministic !== false,
      name
    );
  } catch {
    return undefined;
  }
}
