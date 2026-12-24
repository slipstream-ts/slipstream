/**
 * PostgreSQL Client, Snapshot Pool & Logical Replication Streamer.
 *
 * Uses `pg` (`Client` / `Pool`) + `pg-cursor` for battle-tested TCP/TLS negotiation,
 * Trust/Cleartext/MD5/SCRAM-SHA-256 authentication, Simple & Extended queries,
 * portal-suspended batch streaming, and connection pooling — while preserving a thin
 * CopyBoth (`'W'`) logical replication loop for `START_REPLICATION` (`pgoutput`).
 */

import type { Duplex } from "node:stream";
import tls from "node:tls";
import pg from "pg";
import Cursor from "pg-cursor";
import { formatLsn, parseLsn, unixMsToPgTimestampUs } from "../offset.ts";
import type {
  CommittedTransaction,
  PgCanonicalizeRequest,
  PgCanonicalizeResult,
  PgCollationInfo,
  PgSnapshot,
  RelationColumn,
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
import { normalizeWireValue, resolvePgTypeOid } from "./oids.ts";
import { parsePgSnapshot } from "./xid.ts";
import { qualifySubqueryTables } from "../where/parser.ts";
import { getOwn, setOwn } from "../own-keys.ts";

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder("utf-8");

/** Bumped when `fetchRelationMetadata` starts returning something restored shapes rely on. */
export const RELATION_CATALOG_VERSION = 2;

export const PG_DISPLAY_SETTINGS = [
  // Must hold on every connection that receives client-written text: our lexer and
  // `quoteLiteral` treat a backslash inside '...' as an ordinary character.
  "SET standard_conforming_strings = on",
  // Not a display setting either (#114). Postgres applies row-level security to queries
  // but not to logical replication, so a role subject to a policy would get a filtered
  // first sync and then every later change, hidden rows included. With `off` a query
  // that a policy would filter fails instead (42501), as `pg_dump` does, and the request
  // is refused. Roles that bypass row-level security (superuser, BYPASSRLS, an owner
  // without FORCE) are not affected.
  "SET row_security = off",
  "SET bytea_output = 'hex'",
  "SET DateStyle = 'ISO, DMY'",
  "SET TimeZone = 'UTC'",
  "SET extra_float_digits = 1",
  "SET IntervalStyle = 'iso_8601'",
];

/**
 * Lifts the role's or database's own timeouts for the rest of the transaction. A table's
 * first read takes as long as the table is big: cancelled once, it is cancelled on every
 * retry and the table never syncs (#132). Subset pages run a client's filter and keep the
 * limit. Run it after the table is locked, because it takes the snapshot (see
 * `beginTableSnapshot`). Read from pg_settings because transaction_timeout only exists since
 * Postgres 17. The idle timeout runs while the last batch of rows is being stored.
 */
const LIFT_READ_TIMEOUTS =
  "SELECT set_config(name, '0', true) FROM pg_catalog.pg_settings " +
  "WHERE name IN ('statement_timeout', 'transaction_timeout', 'idle_in_transaction_session_timeout')";

/**
 * Identity text type parser so `pg` returns raw PostgreSQL wire text strings
 * (Electric's protocol normalizes raw PG text values itself via `normalizeWireValue`).
 */
const RAW_TEXT_TYPES = {
  getTypeParser: () => (val: string) => val,
};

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
   * `SLIPSTREAM_PG_CONNECT_TIMEOUT_MS` or 10 s; `0` waits for ever.
   */
  connectTimeoutMs?: number;
  /**
   * How long a query may get no bytes back before a fresh connection is tried to see
   * whether Postgres still answers (see `liveness.ts`). Default
   * `SLIPSTREAM_PG_RESPONSE_TIMEOUT_MS` or 10 s; `0` never checks.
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

function wrapPgError(err: unknown): Error {
  if (err instanceof PostgresQueryError) return err;
  if (err && typeof err === "object" && "code" in err && typeof (err as { code: unknown }).code === "string") {
    const dbErr = err as {
      code: string;
      message?: string;
      position?: string;
      detail?: string;
      hint?: string;
      severity?: string;
    };
    // Only wrap PostgreSQL server SQLSTATE errors (5-char alphanumeric codes like 42P01, 22P02),
    // leaving Node.js errno codes (ECONNREFUSED, ECONNRESET, ETIMEDOUT, etc.) untouched.
    if (/^[0-9A-Z]{5}$/.test(dbErr.code)) {
      const fields: Record<string, string> = {
        C: dbErr.code,
        M: dbErr.message ?? "Unknown error",
      };
      if (dbErr.position) fields.P = String(dbErr.position);
      if (dbErr.detail) fields.D = dbErr.detail;
      if (dbErr.hint) fields.H = dbErr.hint;
      return new PostgresQueryError(fields);
    }
  }
  return err instanceof Error ? err : new Error(String(err));
}

function toPgFieldDesc(f: pg.FieldDef): PgFieldDesc {
  return {
    name: f.name,
    tableOid: f.tableID,
    columnAttrNumber: f.columnID,
    typeOid: f.dataTypeID,
    typeSize: f.dataTypeSize,
    typeMod: f.dataTypeModifier,
    formatCode: f.format === "binary" ? 1 : 0,
  };
}

/**
 * Turns rows fetched with `rowMode: "array"` into objects keyed by column name.
 *
 * `pg` builds object rows with `row[name] = value`, which loses a column named
 * `__proto__` (issue 306): the assignment changes the row's prototype instead of
 * creating a member. Building the objects here with `setOwn` keeps every column; a
 * name used twice keeps its last value, as `pg` does.
 */
function rowsFromArrays(
  fields: readonly pg.FieldDef[] | undefined,
  rows: readonly unknown[][] | undefined
): Array<Record<string, string | null>> {
  if (!rows || rows.length === 0) return [];
  const names = (fields ?? []).map((f) => f.name);
  // Every row starts as a copy of a template that already has each column as an own
  // member (spread copies `__proto__` as a member too), so plain assignment is safe below
  // and all rows share one shape.
  const template: Record<string, string | null> = {};
  for (const name of names) setOwn(template, name, null);
  const out = new Array<Record<string, string | null>>(rows.length);
  for (let r = 0; r < rows.length; r++) {
    const values = rows[r]!;
    const obj = { ...template };
    for (let i = 0; i < names.length; i++) {
      obj[names[i]!] = (values[i] ?? null) as string | null;
    }
    out[r] = obj;
  }
  return out;
}

function toPgQueryResult(res: pg.QueryResult<unknown[]>): PgQueryResult {
  const tag =
    res.command && res.rowCount !== null && res.rowCount !== undefined
      ? `${res.command} ${res.rowCount}`
      : (res.command ?? "");
  return {
    fields: (res.fields ?? []).map(toPgFieldDesc),
    rows: rowsFromArrays(res.fields, res.rows),
    commandTag: tag,
  };
}

function buildPgSslOption(config: PgConnectionConfig): boolean | tls.ConnectionOptions {
  const mode = config.sslMode ?? "disable";
  if (mode === "disable") return false;
  const rejectUnauthorized =
    config.tlsOptions?.rejectUnauthorized ??
    (mode === "verify-ca" || mode === "verify-full");
  return {
    ...config.tlsOptions,
    rejectUnauthorized,
  };
}

function adaptMockStreamForPg(stream: PgTransportStream): PgTransportStream {
  const s = stream as PgTransportStream & {
    setNoDelay?: (noDelay?: boolean) => unknown;
    setKeepAlive?: (enable?: boolean, initialDelay?: number) => unknown;
    connect?: (...args: unknown[]) => unknown;
  };
  if (typeof s.setNoDelay !== "function") {
    s.setNoDelay = () => s;
  }
  if (typeof s.setKeepAlive !== "function") {
    s.setKeepAlive = () => s;
  }
  if (typeof s.connect !== "function" || (s as unknown as { readyState?: string }).readyState === "open") {
    s.connect = () => {
      queueMicrotask(() => s.emit("connect"));
      return s;
    };
  }
  return s;
}

/** Message prefix of `PostgresConnectionError`, kept when an error crosses a worker boundary. */
export const POSTGRES_CONNECTION_ERROR_PREFIX = "PostgreSQL connection failed: ";

/**
 * Opening a connection to Postgres failed before it could run anything: the TCP connect,
 * the TLS negotiation or handshake, or the startup exchange broke. The cause is kept for
 * logs (`cause`, and `code` when it had one). It is never the fault of a client request,
 * so callers answer it as the database being unavailable.
 */
export class PostgresConnectionError extends Error {
  public readonly code?: string;

  constructor(cause: unknown) {
    const message = cause instanceof Error ? cause.message : String(cause);
    super(POSTGRES_CONNECTION_ERROR_PREFIX + message, { cause });
    this.name = "PostgresConnectionError";
    const code = (cause as { code?: unknown } | null)?.code;
    if (typeof code === "string") this.code = code;
  }
}

/** What `pg` reports when a client's `connectionTimeoutMillis` passes. */
const PG_CONNECT_TIMEOUT_MESSAGE = "timeout expired";

/**
 * `pg.Client` with a deadline on opening the connection, for pools. The pool's own
 * `connectionTimeoutMillis` would also fail a caller that only waits for a free
 * connection behind slow queries, which says nothing about Postgres.
 */
function clientWithConnectDeadline(timeoutMs: number): typeof pg.Client {
  return class extends pg.Client {
    constructor(config?: string | pg.ClientConfig) {
      if (typeof config !== "object" || config === null) {
        super(config);
        return;
      }
      // Not a spread: the pool hides the password in a non-enumerable property.
      const own: pg.ClientConfig = Object.create(
        Object.getPrototypeOf(config),
        Object.getOwnPropertyDescriptors(config)
      );
      own.connectionTimeoutMillis = timeoutMs;
      super(own);
    }
  };
}

/**
 * Minimal PG v3 backend frame queue used ONLY after entering CopyBoth (`START_REPLICATION`)
 * mode, because `pg-protocol` does not parse `CopyBothResponse` (`0x57` / `'W'`).
 */
interface RawBackendFrame {
  type: string;
  payload: Uint8Array;
}

/**
 * While received WAL is waiting to be applied, commits are confirmed at most this often:
 * one status update covers every commit before it. Once nothing is waiting, the last
 * commit is confirmed at once.
 */
const COMMIT_STATUS_INTERVAL_MS = 100;

class CopyBothFrameQueue {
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
  /** Grows with every read from the server. The replication watchdog compares it over time. */
  dataEvents = 0;

  // Charge for frame objects too, so tiny messages also apply backpressure.
  // Finish the current socket chunk before pausing. An incomplete frame
  // must keep reading until it can be delivered.
  private backlogBytes = 0;
  private paused = false;
  private readonly socket: PgTransportStream;

  /**
   * True while this queue has stopped reading because frames wait to be applied.
   * Nothing arrives then whatever the server does, so it is not silence.
   */
  get readsPaused(): boolean {
    return this.paused;
  }

  constructor(socket: PgTransportStream) {
    this.socket = socket;
    socket.on("data", (chunk: Buffer | Uint8Array) => {
      this.dataEvents++;
      const view =
        chunk instanceof Uint8Array
          ? new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength)
          : new Uint8Array(chunk);
      if (view.byteLength > 0) this.onChunk(view);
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

  private peekPendingFrameLength(): number | null {
    if (this.pendingBytes < 5) return null;
    let b1 = 0;
    let b2 = 0;
    let b3 = 0;
    let b4 = 0;
    let seen = 0;
    for (let i = 0; i < this.pendingChunks.length && seen < 5; i++) {
      const c = this.pendingChunks[i]!;
      for (let j = 0; j < c.byteLength && seen < 5; j++) {
        const v = c[j]!;
        if (seen === 1) b1 = v;
        else if (seen === 2) b2 = v;
        else if (seen === 3) b3 = v;
        else if (seen === 4) b4 = v;
        seen++;
      }
    }
    return ((b1 << 24) | (b2 << 16) | (b3 << 8) | b4) >>> 0;
  }

  private onChunk(chunk: Uint8Array): void {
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
        if (chunk.byteLength - offset < totalFrameBytes) break;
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

    this.pendingChunks.push(new Uint8Array(chunk));
    this.pendingBytes += chunk.byteLength;
    const expectedLen = this.peekPendingFrameLength();
    if (expectedLen === null) return;
    if (expectedLen < 4) {
      this.pendingChunks = [];
      this.pendingBytes = 0;
      this.failAll(new Error(`Invalid PostgreSQL frame length ${expectedLen}`));
      return;
    }
    if (this.pendingBytes < 1 + expectedLen) return;

    const merged = new Uint8Array(this.pendingBytes);
    let writeOff = 0;
    for (const c of this.pendingChunks) {
      merged.set(c, writeOff);
      writeOff += c.byteLength;
    }
    this.pendingChunks = [];
    this.pendingBytes = 0;

    let offset = 0;
    while (merged.byteLength - offset >= 5) {
      const typeChar = String.fromCharCode(merged[offset]!);
      const len =
        ((merged[offset + 1]! << 24) |
          (merged[offset + 2]! << 16) |
          (merged[offset + 3]! << 8) |
          merged[offset + 4]!) >>>
        0;
      if (len < 4) {
        this.failAll(new Error(`Invalid PostgreSQL frame length ${len}`));
        return;
      }
      const totalFrameBytes = 1 + len;
      if (merged.byteLength - offset < totalFrameBytes) break;
      const payload = merged.subarray(offset + 5, offset + totalFrameBytes);
      offset += totalFrameBytes;
      this.emitFrame({ type: typeChar, payload });
    }
    if (offset < merged.byteLength) {
      const tail = merged.subarray(offset);
      this.pendingChunks.push(tail);
      this.pendingBytes = tail.byteLength;
    }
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
      this.backlogBytes += frame.payload.byteLength + 128;
      if (!this.paused && this.backlogBytes >= 4 * 1024 * 1024) {
        this.paused = true;
        this.socket.pause();
      }
    }
  }

  private failAll(err: Error): void {
    if (this.closedError) return;
    this.closedError = err;
    while (this.waiterHead < this.waiters.length) {
      this.waiters[this.waiterHead++]!.reject(err);
    }
    this.waiters.length = 0;
    this.waiterHead = 0;
  }

  /** Whether `nextFrame` has a frame already, so it would not wait for the socket. */
  hasQueued(): boolean {
    return this.frameHead < this.frameQueue.length;
  }

  nextFrame(): Promise<RawBackendFrame> {
    if (this.frameHead < this.frameQueue.length) {
      const frame = this.frameQueue[this.frameHead++]!;
      if (this.frameHead === this.frameQueue.length) {
        this.frameQueue.length = 0;
        this.frameHead = 0;
      } else if (this.frameHead > 256 && this.frameHead * 2 >= this.frameQueue.length) {
        this.frameQueue = this.frameQueue.slice(this.frameHead);
        this.frameHead = 0;
      }
      this.backlogBytes -= frame.payload.byteLength + 128;
      if (this.paused && this.backlogBytes <= 1024 * 1024) {
        this.paused = false;
        if (!this.closedError && !this.socket.destroyed) this.socket.resume();
      }
      return Promise.resolve(frame);
    }
    if (this.closedError) {
      return Promise.reject(this.closedError);
    }
    return new Promise((resolve, reject) => {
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

function parseErrorFields(payload: Uint8Array): Record<string, string> {
  const fields: Record<string, string> = {};
  let offset = 0;
  while (offset < payload.byteLength) {
    const codeByte = payload[offset++]!;
    if (codeByte === 0) break;
    let end = offset;
    while (end < payload.byteLength && payload[end] !== 0) end++;
    fields[String.fromCharCode(codeByte)] = textDecoder.decode(payload.subarray(offset, end));
    offset = end + 1;
  }
  return fields;
}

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
      if (s.length === 0 || s.toUpperCase() === "NULL" || /[{},"\\\s]/.test(s)) {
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

interface PgClientInternals {
  connection: {
    stream: PgTransportStream;
    on(event: string, listener: (...args: unknown[]) => void): void;
  };
  _txStatus?: "I" | "T" | "E" | null;
  _ending?: boolean;
  _ended?: boolean;
  processID?: number | null;
  secretKey?: number | null;
  ssl?: boolean | tls.ConnectionOptions;
}

/**
 * What the response watchdog knows about one physical connection. It is kept per `pg`
 * client and not per `PostgresWireClient`, because a pooled connection gets a new
 * wrapper for every checkout while the watchdog has to live as long as the socket.
 */
interface ConnectionLiveness {
  /** Grows with every read from the server. */
  dataEvents: number;
  /** Requests on this connection whose response has not fully arrived. */
  pending: number;
  countData: () => void;
  watchdog: SilenceWatchdog | null;
}

const connectionLiveness = new WeakMap<object, ConnectionLiveness>();

export class PostgresWireClient {
  private readonly config: PgConnectionConfig;
  private pgClient: pg.ClientBase | null = null;
  private ownedClient = true;
  private copyBothSocket: PgTransportStream | null = null;
  private closedBeforeConnect = false;
  private pendingConnectClient: pg.Client | null = null;
  private pendingConnectStream: PgTransportStream | null = null;
  private connectStage = "connecting";
  private liveness: ConnectionLiveness | null = null;
  public serverParameters: Record<string, string> = {};
  public backendProcessId = 0;
  public backendSecretKey = 0;
  public isTls = false;

  constructor(config: PgConnectionConfig) {
    this.config = config;
  }

  /**
   * Internal helper for wrapping a checked-out `pg.PoolClient`. With `config` (where the
   * pool connects to), queries on the connection are watched for a Postgres that has
   * stopped answering, as on a connection made by `connect()`.
   */
  static fromPoolClient(
    poolClient: pg.PoolClient,
    config?: PgConnectionConfig
  ): PostgresWireClient {
    const wrapper = new PostgresWireClient(
      config ?? {
        host: "",
        port: 0,
        user: "",
        database: "",
      }
    );
    wrapper.pgClient = poolClient;
    wrapper.ownedClient = false;
    if (config) wrapper.watchResponses(poolClient);
    return wrapper;
  }

  static fromUrl(
    urlStr: string,
    replication = false,
    streamFactory?: () => PgTransportStream | Promise<PgTransportStream>
  ): PostgresWireClient {
    const cfg = parsePostgresUrl(urlStr);
    if (replication) cfg.replication = true;
    if (streamFactory) cfg.streamFactory = streamFactory;
    return new PostgresWireClient(cfg);
  }

  get txStatus(): "I" | "T" | "E" {
    const raw = (this.pgClient as unknown as PgClientInternals | null)?._txStatus;
    return raw === "T" || raw === "E" ? raw : "I";
  }

  get isConnected(): boolean {
    if (this.copyBothSocket) return !this.copyBothSocket.destroyed;
    if (!this.pgClient) return false;
    const internals = this.pgClient as unknown as PgClientInternals;
    if (internals._ending || internals._ended) return false;
    const sock = internals.connection?.stream;
    return Boolean(sock && !sock.destroyed);
  }

  ref(): void {
    const sock = this.getUnderlyingStream() as { ref?: () => void } | null;
    sock?.ref?.();
  }

  unref(): void {
    const sock = this.getUnderlyingStream() as { unref?: () => void } | null;
    sock?.unref?.();
  }

  private getUnderlyingStream(): PgTransportStream | null {
    if (this.copyBothSocket) return this.copyBothSocket;
    return (this.pgClient as unknown as PgClientInternals | null)?.connection?.stream ?? null;
  }

  /**
   * Opens the connection and authenticates. Gives up with a `PgTimeoutError` (inside a
   * `PostgresConnectionError`) when Postgres has not finished the handshake within the
   * connect deadline: a server that accepts the TCP connection and then says nothing
   * would otherwise hold the caller for ever.
   */
  async connect(): Promise<void> {
    const timeoutMs = connectTimeoutFor(this.config);
    this.connectStage = "connecting";
    try {
      await withDeadline(this.connectAndStart(), timeoutMs, () => {
        const err = new PgTimeoutError(
          `Postgres at ${this.config.host}:${this.config.port} did not answer within ${formatSeconds(timeoutMs)} while ${this.connectStage}`
        );
        this.abandonConnect(err);
        return err;
      });
    } catch (err) {
      const wrapped = wrapPgError(err);
      // A Postgres error during startup (bad password, missing database, too many
      // connections) keeps its SQLSTATE; anything else is the connection itself failing.
      if (wrapped instanceof PostgresQueryError || wrapped instanceof PostgresConnectionError) {
        throw wrapped;
      }
      throw new PostgresConnectionError(wrapped);
    }
    if (this.pgClient) this.watchResponses(this.pgClient);
  }

  /** Makes a connection attempt that is still in progress fail, and its result unused. */
  private abandonConnect(err?: Error): void {
    this.closedBeforeConnect = true;
    if (this.pendingConnectClient) {
      const pending = this.pendingConnectClient;
      this.pendingConnectClient = null;
      const sock = (pending as unknown as PgClientInternals).connection?.stream;
      if (sock && !sock.destroyed) sock.destroy(err);
    }
    if (this.pendingConnectStream) {
      const sock = this.pendingConnectStream;
      this.pendingConnectStream = null;
      if (!sock.destroyed) sock.destroy(err);
    }
  }

  /**
   * Watches the connection of `client` for a query whose response has stopped arriving.
   * Silence alone is not a reason to give up (a lock wait is silent too), so after
   * `responseTimeoutMs` a fresh connection is tried. If Postgres answers that one the
   * query is only slow and keeps waiting; if nothing answers, this connection is closed
   * and its pending queries fail with a `PgTimeoutError`.
   */
  private watchResponses(client: pg.ClientBase): void {
    const known = connectionLiveness.get(client);
    if (known) {
      this.liveness = known;
      return;
    }
    const stream = (client as unknown as PgClientInternals).connection?.stream;
    if (!stream) return;
    const state: ConnectionLiveness = {
      dataEvents: 0,
      pending: 0,
      countData: () => {
        state.dataEvents++;
      },
      watchdog: null,
    };
    stream.on("data", state.countData);
    connectionLiveness.set(client, state);
    this.liveness = state;

    const timeoutMs =
      this.config.responseTimeoutMs ??
      pgTimeoutFromEnv(
        "SLIPSTREAM_PG_RESPONSE_TIMEOUT_MS",
        DEFAULT_PG_RESPONSE_TIMEOUT_MS
      );
    if (!(timeoutMs > 0)) return;
    const config = this.config;
    state.watchdog = new SilenceWatchdog({
      timeoutMs,
      activity: () => state.dataEvents,
      expecting: () => state.pending > 0,
      isClosed: () => stream.destroyed,
      onTimeout: async (silentMs) => {
        const seen = state.dataEvents;
        if (await probePostgresAnswers(config)) return true;
        // The probe usually ends on a timer, and timers run before socket reads in
        // an event-loop turn: let pending reads on this connection be counted first.
        await new Promise<void>((resolve) => setImmediate(resolve));
        if (stream.destroyed || state.pending === 0) return true;
        // This connection said something while the probe was out. Whatever is wrong
        // with new connections, this query is being answered: keep waiting.
        if (state.dataEvents !== seen) return true;
        stream.destroy(
          new PgTimeoutError(
            `Postgres at ${config.host}:${config.port} stopped answering: no response for ${formatSeconds(Math.round(silentMs))} and a new connection got no answer either`
          )
        );
        return false;
      },
    });
    state.watchdog.start();
  }

  /** Runs `work` while the response watchdog knows that Postgres owes an answer. */
  private async awaitingResponse<T>(work: () => Promise<T>): Promise<T> {
    const liveness = this.liveness;
    if (!liveness) return work();
    liveness.pending++;
    try {
      return await work();
    } finally {
      liveness.pending--;
    }
  }

  private async connectAndStart(): Promise<void> {
    const mode = this.config.sslMode ?? "disable";
    const tryConnect = async (
      ssl: boolean | tls.ConnectionOptions,
      prebuiltStream?: PgTransportStream
    ): Promise<pg.Client> => {
      const stream = prebuiltStream
        ? adaptMockStreamForPg(prebuiltStream)
        : this.config.streamFactory
          ? adaptMockStreamForPg(await this.config.streamFactory())
          : undefined;
      if (this.closedBeforeConnect) {
        if (stream && !stream.destroyed) stream.destroy();
        throw new Error("PostgresWireClient connection abandoned (closed during connect)");
      }
      this.pendingConnectStream = stream ?? null;

      const clientConfig: pg.ClientConfig & { replication?: string } = {
        host: this.config.host,
        port: this.config.port,
        user: this.config.user,
        password: this.config.password ?? "",
        database: this.config.database,
        ssl,
        types: RAW_TEXT_TYPES,
        keepAlive: true,
        keepAliveInitialDelayMillis: PG_TCP_KEEPALIVE_DELAY_MS,
        ...(stream ? { stream: () => stream as unknown as Duplex } : {}),
        ...(this.config.replication ? { replication: "database" } : {}),
      };

      const client = new pg.Client(clientConfig);
      this.pendingConnectClient = client;
      // Prevent unhandled EventEmitter errors on async server disconnects
      client.on("error", () => {});
      const internals = client as unknown as PgClientInternals;
      internals.connection.on("parameterStatus", (msg: unknown) => {
        const m = msg as { parameterName?: string; parameterValue?: string };
        if (m.parameterName && m.parameterValue !== undefined) {
          this.serverParameters[m.parameterName] = m.parameterValue;
        }
      });
      // Only for the message of the connect deadline.
      internals.connection.on("connect", () => {
        this.connectStage = ssl ? "negotiating TLS" : "authenticating";
      });
      internals.connection.on("sslconnect", () => {
        this.connectStage = "authenticating";
      });

      try {
        await client.connect();
      } finally {
        if (this.pendingConnectClient === client) this.pendingConnectClient = null;
        if (this.pendingConnectStream === stream) this.pendingConnectStream = null;
      }
      if (this.closedBeforeConnect) {
        const sock = internals.connection?.stream;
        if (sock && !sock.destroyed) sock.destroy();
        throw new Error("PostgresWireClient connection abandoned (closed during connect)");
      }
      return client;
    };

    const sslOpt = buildPgSslOption(this.config);
    let client: pg.Client;
    if ((mode === "prefer" || mode === "allow") && this.config.streamFactory) {
      // Probe SSLRequest on the provided stream so `'N'` falls back to plaintext
      // on the same socket without closing it (pg.Connection closes on `'N'`).
      const rawStream = await this.config.streamFactory();
      if (this.closedBeforeConnect) {
        if (!rawStream.destroyed) rawStream.destroy();
        throw new Error("PostgresWireClient connection abandoned (closed during connect)");
      }
      this.pendingConnectStream = rawStream;
      this.connectStage = "negotiating TLS";
      const sslReply = await new Promise<number>((resolve, reject) => {
        const onData = (chunk: Buffer | Uint8Array) => {
          cleanup();
          if (chunk.byteLength > 1) rawStream.unshift(chunk.subarray(1));
          resolve(chunk[0]!);
        };
        const onErr = (e: Error) => {
          cleanup();
          reject(e);
        };
        const onEnd = () => {
          cleanup();
          reject(new Error("PostgreSQL closed connection during SSLRequest"));
        };
        const cleanup = () => {
          rawStream.off("data", onData);
          rawStream.off("error", onErr);
          rawStream.off("end", onEnd);
        };
        rawStream.on("data", onData);
        rawStream.once("error", onErr);
        rawStream.once("end", onEnd);
        rawStream.write(new Uint8Array([0, 0, 0, 8, 4, 210, 22, 47]), (err) => {
          if (err) {
            cleanup();
            reject(err);
          }
        });
      });
      if (sslReply === 0x4e /* 'N' */) {
        client = await tryConnect(false, rawStream);
      } else if (sslReply === 0x53 /* 'S' */) {
        const tlsOpts: tls.ConnectionOptions =
          typeof sslOpt === "object" && sslOpt !== null ? { ...sslOpt } : {};
        const tlsSocket = await new Promise<tls.TLSSocket>((resolve, reject) => {
          const sock = tls.connect({
            ...tlsOpts,
            socket: rawStream as unknown as Duplex,
          });
          const onSecure = () => {
            sock.off("error", onErr);
            resolve(sock);
          };
          const onErr = (err: Error) => {
            sock.off("secureConnect", onSecure);
            reject(err);
          };
          sock.once("secureConnect", onSecure);
          sock.once("error", onErr);
        });
        (tlsSocket as unknown as { connect: () => tls.TLSSocket }).connect = () => {
          queueMicrotask(() => tlsSocket.emit("connect"));
          return tlsSocket;
        };
        client = await tryConnect(false, tlsSocket);
      } else {
        throw new Error(
          `Unexpected PostgreSQL SSLRequest response byte: 0x${sslReply.toString(16)}`
        );
      }
    } else {
      try {
        client = await tryConnect(sslOpt);
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        if (msg.includes("does not support SSL")) {
          if ((mode === "prefer" || mode === "allow") && sslOpt !== false) {
            client = await tryConnect(false);
          } else {
            throw new Error(`PostgreSQL server refused SSL connection (sslmode=${mode})`);
          }
        } else {
          throw wrapPgError(err);
        }
      }
    }

    this.pgClient = client;
    this.ownedClient = true;
    const internals = client as unknown as PgClientInternals;
    this.backendProcessId = internals.processID ?? 0;
    this.backendSecretKey = internals.secretKey ?? 0;
    this.isTls = Boolean(
      internals.connection?.stream &&
        "encrypted" in internals.connection.stream &&
        (internals.connection.stream as unknown as { encrypted?: boolean }).encrypted
    );
  }

  async query(sql: string): Promise<PgQueryResult[]> {
    if (!this.pgClient) throw new Error("PostgresWireClient is not connected");
    const client = this.pgClient;
    try {
      const res = await this.awaitingResponse(() =>
        client.query<unknown[]>({ text: sql, rowMode: "array" })
      );
      return Array.isArray(res) ? res.map(toPgQueryResult) : [toPgQueryResult(res)];
    } catch (err) {
      throw wrapPgError(err);
    }
  }

  async queryParams(sql: string, params: unknown[] = []): Promise<PgQueryResult[]> {
    if (!this.pgClient) throw new Error("PostgresWireClient is not connected");
    if (params.length === 0) {
      return this.query(sql);
    }
    const client = this.pgClient;
    try {
      const serialized = params.map(serializeParamForPg);
      const res = await this.awaitingResponse(() =>
        client.query<unknown[]>({ text: sql, values: serialized, rowMode: "array" })
      );
      return Array.isArray(res) ? res.map(toPgQueryResult) : [toPgQueryResult(res)];
    } catch (err) {
      throw wrapPgError(err);
    }
  }

  /**
   * Streams rows in bounded batches using `pg-cursor` (Postgres Extended Query
   * portal suspension: `Execute(maxRows)` -> `PortalSuspended`).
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
    if (!this.pgClient) throw new Error("PostgresWireClient is not connected");
    const effectiveBatch = Math.max(1, Math.floor(batchSize));
    const serialized = params.map(serializeParamForPg);
    const cursor = this.pgClient.query(
      new Cursor<unknown[]>(sql, serialized, {
        types: RAW_TEXT_TYPES,
        rowMode: "array",
      })
    );

    try {
      while (true) {
        let rawRows: unknown[][];
        try {
          rawRows = await this.awaitingResponse(() => cursor.read(effectiveBatch));
        } catch (err) {
          throw wrapPgError(err);
        }
        if (rawRows.length === 0) break;
        const pgFields =
          (cursor as unknown as { _result?: { fields?: pg.FieldDef[] } })._result?.fields ?? [];
        await onBatch(rowsFromArrays(pgFields, rawRows), pgFields.map(toPgFieldDesc));
      }
    } finally {
      if (this.isConnected) {
        const sock = this.getUnderlyingStream();
        await new Promise<void>((resolve) => {
          let settled = false;
          const finish = () => {
            if (settled) return;
            settled = true;
            sock?.off("close", finish);
            sock?.off("end", finish);
            sock?.off("error", finish);
            clearTimeout(timer);
            resolve();
          };
          const timer = setTimeout(finish, 2_000);
          timer.unref?.();
          sock?.once("close", finish);
          sock?.once("end", finish);
          sock?.once("error", finish);
          cursor.close().then(finish, finish);
        });
      }
    }
  }

  async applyDisplaySettings(): Promise<void> {
    try {
      await this.query(PG_DISPLAY_SETTINGS.join("; "));
    } catch {
      // Some servers only accept one statement at a time. Never use a
      // connection if a required setting such as row_security failed.
      for (const stmt of PG_DISPLAY_SETTINGS) await this.query(stmt);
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
    stopTimeoutMs?: number;
    /**
     * Close the stream when Postgres has sent nothing for this long, although it was
     * asked to reply. Default `SLIPSTREAM_REPLICATION_IDLE_TIMEOUT_MS` or 60 s (off for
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
    /**
     * Saves a position that the stream has fully dealt with although no commit ends
     * there: the position of a keepalive that arrives while no transaction is open.
     * Every transaction that committed before it has been sent and applied, and the
     * rest of the WAL before it changed no published table. Called before that position
     * is reported to Postgres as flushed, and it must store it durably: once it is
     * reported, Postgres may remove the WAL before it, and a restart that resumes from
     * an older stored position would find the slot ahead of it (see
     * `checkReplicationSlot`). A throw keeps the old position.
     *
     * Without it, only commit positions are reported as flushed, so while the published
     * tables are idle Postgres keeps all the WAL the rest of the database writes.
     */
    onIdlePosition?: (lsn: bigint) => void | Promise<void>;
    /** Least time between two `onIdlePosition` saves. Default 1000 ms. */
    idlePositionIntervalMs?: number;
    /**
     * Called with a keepalive's WAL position when no transaction is open: Postgres has
     * read and sent everything before it. Throwing ends the stream with that error.
     */
    onStreamPosition?: (walEnd: bigint) => void | Promise<void>;
  }): Promise<void> {
    await this.applyDisplaySettings();

    const quotedSlot = `"${options.slotName.replace(/"/g, '""')}"`;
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
            "SLIPSTREAM_REPLICATION_IDLE_TIMEOUT_MS",
            DEFAULT_REPLICATION_IDLE_TIMEOUT_MS
          ));
    if (idleTimeoutMs > 0) {
      idleTimeoutMs = await this.alignWalSenderTimeout(idleTimeoutMs);
    }

    // Take over the authenticated socket for CopyBoth (`'W'`/`'d'`/`'c'`), since
    // `pg-protocol` does not handle `CopyBothResponse` (0x57).
    const socket = this.getUnderlyingStream();
    if (!socket || socket.destroyed) {
      throw new Error("PostgreSQL socket is not open");
    }
    socket.removeAllListeners("data");
    // The response watchdog keeps counting on this socket until the stream has started.
    const liveness = this.liveness;
    if (liveness) socket.on("data", liveness.countData);
    this.copyBothSocket = socket;
    const frames = new CopyBothFrameQueue(socket);

    const writeRaw = (bytes: Uint8Array): Promise<void> => {
      if (!this.copyBothSocket || this.copyBothSocket.destroyed) {
        return Promise.reject(new Error("PostgreSQL socket is not open"));
      }
      return new Promise((resolve, reject) => {
        this.copyBothSocket!.write(bytes, (err) => {
          if (err) reject(err);
          else resolve();
        });
      });
    };

    const startLsnStr = formatLsn(options.startLsn ?? 0n);
    const startSql = `START_REPLICATION SLOT ${quotedSlot} LOGICAL ${startLsnStr} (proto_version '1', publication_names ${quotedPub})\0`;
    // Until Postgres confirms the stream, this is a request waiting for its response.
    await this.awaitingResponse(async () => {
      await writeRaw(buildFrontendMessage("Q", textEncoder.encode(startSql)));
      while (true) {
        const frame = await frames.nextFrame();
        if (frame.type === "W") break;
        if (frame.type === "E") {
          const errFields = parseErrorFields(frame.payload);
          throw new Error(
            `START_REPLICATION failed (${errFields.C ?? "UNKNOWN"}): ${errFields.M ?? "Unknown error"}`
          );
        }
      }
    });
    // From here on the connection is a stream; silence is judged by the watchdog below.
    if (liveness) {
      liveness.watchdog?.stop();
      socket.off("data", liveness.countData);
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

    let lastReceivedLsn = options.startLsn ?? 0n;
    let lastAppliedLsn = options.startLsn ?? 0n;
    let lastStatusAt = Number.NEGATIVE_INFINITY;
    /** A commit was applied since the last status update. */
    let commitToConfirm = false;

    const sendStandbyStatusUpdate = async (replyRequested = false) => {
      commitToConfirm = false;
      lastStatusAt = performance.now();
      if (!this.copyBothSocket || this.copyBothSocket.destroyed) return;
      const statusBuf = new Uint8Array(34);
      const view = new DataView(statusBuf.buffer);
      statusBuf[0] = "r".charCodeAt(0);
      view.setBigUint64(1, lastReceivedLsn, false);
      view.setBigUint64(9, lastAppliedLsn, false);
      view.setBigUint64(17, lastAppliedLsn, false);
      view.setBigInt64(25, unixMsToPgTimestampUs(), false);
      statusBuf[33] = replyRequested ? 1 : 0;
      await writeRaw(buildFrontendMessage("d", statusBuf));
    };

    // A position is only safe to report as flushed once it is stored (see
    // `onIdlePosition`). Keepalives can come many times a second while the rest of the
    // database is busy, so the position is saved at most once per interval; one that
    // comes sooner is picked up by the next keepalive. The periodic status update asks
    // Postgres for a keepalive, so the position also moves while the walsender is too
    // busy to send any of its own.
    const idlePositionIntervalMs = options.idlePositionIntervalMs ?? 1_000;
    let lastIdlePositionSavedAt = Number.NEGATIVE_INFINITY;
    let idlePositionFailures = 0;
    const advanceIdlePosition = async (
      walEnd: bigint,
      force: boolean
    ): Promise<boolean> => {
      if (!options.onIdlePosition || copyDoneSent) return false;
      if (walEnd <= lastAppliedLsn || assembler.hasOpenTransaction()) {
        return false;
      }
      const now = performance.now();
      if (!force && now - lastIdlePositionSavedAt < idlePositionIntervalMs) {
        return false;
      }
      lastIdlePositionSavedAt = now;
      try {
        await options.onIdlePosition(walEnd);
      } catch (err) {
        if (idlePositionFailures++ === 0) {
          console.error(
            JSON.stringify({
              level: "warn",
              msg: "could not save the replication position; Postgres keeps the WAL after the last saved one",
              lsn: formatLsn(walEnd),
              error: err instanceof Error ? err.message : String(err),
            })
          );
        }
        return false;
      }
      idlePositionFailures = 0;
      if (walEnd > lastAppliedLsn) lastAppliedLsn = walEnd;
      if (lastAppliedLsn > lastReceivedLsn) lastReceivedLsn = lastAppliedLsn;
      return true;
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
      void sendStandbyStatusUpdate(
        options.onIdlePosition !== undefined && !copyDoneSent
      ).catch(() => {});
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
    const streamWatchdog = new SilenceWatchdog({
      timeoutMs: () =>
        Math.max(idleTimeoutMs, options.idlePolicy?.timeoutMs ?? 0),
      checkIntervalMs: Math.min(
        5_000,
        Math.max(20, Math.floor(idleTimeoutMs / 12))
      ),
      quietAfterMs: 0,
      activity: () => frames.dataEvents,
      // The clock stops while we are the ones not reading (see `readsPaused`) and
      // starts afresh when reading resumes.
      expecting: () => !frames.readsPaused,
      isClosed: () => socket.destroyed,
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
          socket.destroy(err);
        }
        return false;
      },
    });
    options.idlePolicy?.noteStreamStart();
    streamWatchdog.start();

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
        await writeRaw(buildFrontendMessage("c", new Uint8Array(0)));
      } catch {
        void this.close();
      }
    };
    const onAbort = () => {
      if (!applying) {
        void beginStop();
      } else {
        armForceClose(stopMs * 2);
      }
    };
    options.signal?.addEventListener("abort", onAbort, { once: true });

    try {
      if (options.signal?.aborted) {
        await beginStop();
      }
      while (true) {
        if (
          commitToConfirm &&
          (!frames.hasQueued() || performance.now() - lastStatusAt >= COMMIT_STATUS_INTERVAL_MS)
        ) {
          await sendStandbyStatusUpdate(false);
        }
        const frame = await frames.nextFrame();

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
              commitToConfirm = true;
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
            if (options.onStreamPosition && !assembler.hasOpenTransaction()) {
              await options.onStreamPosition(walEnd);
            }
            // Frames are handled one at a time, so every transaction sent before this
            // keepalive has been applied by now. With none open, the keepalive's
            // position is fully dealt with.
            const advanced = await advanceIdlePosition(walEnd, replyRequested);
            if (replyRequested || advanced) {
              await sendStandbyStatusUpdate(false);
            }
          }
        } else if (frame.type === "c") {
          if (copyDoneSent) {
            await sendStandbyStatusUpdate(false).catch(() => {});
          } else {
            if (commitToConfirm) await sendStandbyStatusUpdate(false);
            await writeRaw(buildFrontendMessage("c", new Uint8Array(0)));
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

  async close(): Promise<void> {
    this.abandonConnect();
    // A pooled connection lives on in its pool, and its watchdog with it.
    if (this.ownedClient) this.liveness?.watchdog?.stop();
    if (this.copyBothSocket) {
      const sock = this.copyBothSocket;
      this.copyBothSocket = null;
      this.pgClient = null;
      if (!sock.destroyed) {
        try {
          sock.write(buildFrontendMessage("X", new Uint8Array(0)));
        } catch {
          // Ignore write error during teardown
        }
        sock.destroy();
      }
      return;
    }

    const client = this.pgClient;
    this.pgClient = null;
    if (!client || !this.ownedClient) return;
    try {
      if (this.config.streamFactory) {
        const sock = (client as unknown as PgClientInternals).connection?.stream;
        if (sock && !sock.destroyed) {
          try {
            sock.write(buildFrontendMessage("X", new Uint8Array(0)));
          } catch {
            // Ignore write error during teardown
          }
          sock.destroy();
        }
        return;
      }
      await (client as pg.Client).end();
    } catch {
      // Ignore errors during teardown
    }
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

function connectTimeoutFor(config: PgConnectionConfig): number {
  return (
    config.connectTimeoutMs ??
    pgTimeoutFromEnv("SLIPSTREAM_PG_CONNECT_TIMEOUT_MS", DEFAULT_PG_CONNECT_TIMEOUT_MS)
  );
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
      connectTimeoutMs: connectTimeoutFor(config) || DEFAULT_PG_CONNECT_TIMEOUT_MS,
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
  return isSqlIdentStart(ch) || (code >= 48 && code <= 57) || code === 36;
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

    if (ch === "-" && sql[i + 1] === "-") {
      const start = i;
      i += 2;
      while (i < len && sql[i] !== "\n" && sql[i] !== "\r") i++;
      out += sql.slice(start, i);
      continue;
    }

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

    if (ch === "$") {
      const next = sql[i + 1];
      if (next === "$" || (next !== undefined && isSqlIdentStart(next))) {
        let tagEnd = i + 1;
        if (next !== "$") {
          tagEnd++;
          while (tagEnd < len && sql[tagEnd] !== "$" && isSqlIdentCont(sql[tagEnd]!)) {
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
 * SnapshotProvider backed by `pg.Pool` (or per-call `PostgresWireClient` when a mock
 * `streamFactory` is provided). Runs consistent `REPEATABLE READ` queries and introspects
 * catalog metadata.
 */
export class PostgresSnapshotProvider implements SnapshotProvider {
  private readonly databaseUrl: string;
  private readonly streamFactory?: () => PgTransportStream | Promise<PgTransportStream>;
  private readonly maxConnections: number;
  private pool: pg.Pool | null = null;
  private poolReadyPromise: Promise<pg.Pool> | null = null;
  private readonly configuredClients = new WeakSet<pg.PoolClient>();
  private connectionConfig: PgConnectionConfig | null = null;
  /** How long a snapshot waits for another session's lock on the table before it gives up. */
  private readonly snapshotLockTimeoutMs: number = 10_000;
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

  private createPool(forcePlain: boolean): pg.Pool {
    const cfg = parsePostgresUrl(this.databaseUrl);
    const pool = new pg.Pool({
      host: cfg.host,
      port: cfg.port,
      user: cfg.user,
      password: cfg.password ?? "",
      database: cfg.database,
      ssl: forcePlain ? false : buildPgSslOption(cfg),
      max: this.maxConnections,
      allowExitOnIdle: true,
      types: RAW_TEXT_TYPES,
      keepAlive: true,
      keepAliveInitialDelayMillis: PG_TCP_KEEPALIVE_DELAY_MS,
      Client: clientWithConnectDeadline(connectTimeoutFor(cfg)),
    });
    pool.on("error", () => {});
    return pool;
  }

  private async getOrCreatePool(): Promise<pg.Pool> {
    if (this.pool) return this.pool;
    const cfg = parsePostgresUrl(this.databaseUrl);
    const mode = cfg.sslMode ?? "disable";
    if (mode !== "prefer" && mode !== "allow") {
      this.pool = this.createPool(false);
      return this.pool;
    }

    if (!this.poolReadyPromise) {
      this.poolReadyPromise = (async () => {
        const sslPool = this.createPool(false);
        try {
          const probe = await sslPool.connect();
          probe.release();
          if (this.closed) {
            void sslPool.end().catch(() => {});
            return sslPool;
          }
          this.pool = sslPool;
          return sslPool;
        } catch (err) {
          const msg = err instanceof Error ? err.message : String(err);
          void sslPool.end().catch(() => {});
          if (msg.includes("does not support SSL")) {
            const plainPool = this.createPool(true);
            if (this.closed) {
              void plainPool.end().catch(() => {});
              return plainPool;
            }
            this.pool = plainPool;
            return plainPool;
          }
          throw err;
        } finally {
          this.poolReadyPromise = null;
        }
      })();
    }
    return this.poolReadyPromise;
  }

  /**
   * Takes a connection from the pool. A failure here is opening a connection (TCP, TLS,
   * startup), so it is reported like `PostgresWireClient.connect` reports it: a Postgres
   * error keeps its SQLSTATE, anything else becomes `PostgresConnectionError` (#82).
   */
  private async checkoutPoolClient(): Promise<pg.PoolClient> {
    try {
      const pool = await this.getOrCreatePool();
      return await pool.connect();
    } catch (err) {
      let wrapped = wrapPgError(err);
      if (wrapped.message === PG_CONNECT_TIMEOUT_MESSAGE) {
        const cfg = parsePostgresUrl(this.databaseUrl);
        wrapped = new PgTimeoutError(
          `Postgres at ${cfg.host}:${cfg.port} did not answer within ${formatSeconds(connectTimeoutFor(cfg))} while connecting`
        );
      }
      if (wrapped instanceof PostgresQueryError || wrapped instanceof PostgresConnectionError) {
        throw wrapped;
      }
      throw new PostgresConnectionError(wrapped);
    }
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

    const poolClient = await this.checkoutPoolClient();
    let releaseErr: Error | undefined;
    const onClientError = (err: Error) => {
      releaseErr = err instanceof Error ? err : new Error(String(err));
    };
    poolClient.on("error", onClientError);
    const wrapped = PostgresWireClient.fromPoolClient(
      poolClient,
      (this.connectionConfig ??= parsePostgresUrl(this.databaseUrl))
    );
    try {
      if (!this.configuredClients.has(poolClient)) {
        await wrapped.applyDisplaySettings();
        this.configuredClients.add(poolClient);
      }
      return await fn(wrapped);
    } catch (err) {
      if (!releaseErr && wrapped.isConnected && wrapped.txStatus !== "I") {
        try {
          await wrapped.query("ROLLBACK");
        } catch (rbErr) {
          releaseErr = rbErr instanceof Error ? rbErr : new Error(String(rbErr));
        }
      }
      throw err;
    } finally {
      if (!releaseErr && wrapped.isConnected && wrapped.txStatus !== "I") {
        try {
          await wrapped.query("ROLLBACK");
        } catch (rbErr) {
          releaseErr = rbErr instanceof Error ? rbErr : new Error(String(rbErr));
        }
      }
      poolClient.off("error", onClientError);
      if (!releaseErr && !wrapped.isConnected) {
        releaseErr = new Error("PostgreSQL connection closed during checkout");
      }
      poolClient.release(releaseErr);
    }
  }

  async close(): Promise<void> {
    this.closed = true;
    const pool = this.pool;
    this.pool = null;
    if (pool) {
      await pool.end().catch(() => {});
    }
  }

  // Keep the full catalog for compilation and WAL decoding. A stateful plan
  // may need the whole base row for later retractions, so require every PK
  // column in the output and exact catalog matches before pruning anything.
  private snapshotSelect(def: ShapeDefinition, relation: RelationInfo): string {
    const hint = def.snapshotColumns;
    if (!hint) return "*";
    const keys = relation.columns.filter(c => c.isKey && c.notNull !== false);
    if (!keys.length || !keys.every(c => hint.targets.includes(c.name))) return "*";
    const needed = new Set([...hint.targets, ...hint.filters]);
    const columns = relation.columns.filter(c => needed.has(c.name));
    if (columns.length !== needed.size || columns.length === relation.columns.length) return "*";
    return columns.map(c => quoteIdent(c.name)).join(", ");
  }

  async queryTableSnapshot(def: ShapeDefinition): Promise<TableSnapshot> {
    if (this.streamFactory) {
      return this.withClient(async (client) => {
        const relation = await this.fetchRelationMetadata(client, def.schema, def.table);
        if (!relation) {
          throw new Error(`Relation "${def.schema}"."${def.table}" does not exist`);
        }

        const { lsn, pgSnapshot } = await this.beginTableSnapshot(client, def.schema, def.table);
        await client.query(LIFT_READ_TIMEOUTS);

        let selectSql = `SELECT ${this.snapshotSelect(def, relation)} FROM ${quoteIdent(def.schema)}.${quoteIdent(def.table)}`;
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
        throw new Error(`Relation "${def.schema}"."${def.table}" does not exist`);
      }

      const { lsn, pgSnapshot } = await this.beginTableSnapshot(client, def.schema, def.table);
      await client.query(LIFT_READ_TIMEOUTS);
      const meta = { relation, lsn, pgSnapshot };

      let selectSql = `SELECT ${this.snapshotSelect(def, relation)} FROM ${quoteIdent(def.schema)}.${quoteIdent(def.table)}`;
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

      const { lsn, pgSnapshot } = await this.beginTableSnapshot(client, def.schema, def.table);

      const baseParams = def.where
        ? buildOrderedParamList(def.params, def.where)
        : [];
      const subsetParams = subset.where
        ? buildOrderedParamList(subset.params, subset.where)
        : [];

      const whereParts: string[] = [];
      if (def.where) {
        // The server follows a subquery's table without a schema in the shape's schema, not on
        // the role's search_path (#133). Subset filters cannot contain subqueries.
        whereParts.push(`(${qualifySubqueryTables(def.where, quoteIdent(def.schema))}\n)`);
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

      const { lsn, pgSnapshot } = await this.beginTableSnapshot(client, schema, table);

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

  async getRestoreHorizon(): Promise<{ lsn: bigint; xid: bigint }> {
    return this.withClient(async (client) => {
      // Allocate a fresh xid8 *after* reading the insert position. Every
      // commit through that position must have an earlier transaction ID.
      const result = await client.query(`
        WITH position AS MATERIALIZED (SELECT pg_current_wal_insert_lsn() AS lsn)
        SELECT lsn, pg_current_xact_id()::text AS xid FROM position
      `);
      const row = result[0]!.rows[0]!;
      return { lsn: parseLsn(row.lsn!), xid: BigInt(row.xid!) };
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

  /**
   * Opens the `REPEATABLE READ` transaction a table is read in and returns its snapshot,
   * with the table locked since before the snapshot was taken.
   *
   * TRUNCATE is not MVCC-safe: when one commits after the snapshot is taken and before the
   * table is first read, the table looks empty, although the snapshot says the TRUNCATE is
   * still to come. Changes in between would then be replayed onto rows that were never read.
   * `LOCK TABLE` takes no snapshot, so it can go first; reading takes the same lock anyway.
   */
  private async beginTableSnapshot(
    client: PostgresWireClient,
    schema: string,
    table: string
  ): Promise<{ lsn: bigint; pgSnapshot?: PgSnapshot }> {
    // Without a limit a request on a table that is already published waits for as long as another
    // session keeps it locked, and holds a connection. 55P03 is answered 503 with Retry-After.
    const begin = `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET LOCAL lock_timeout = '${this.snapshotLockTimeoutMs}ms'`;
    const name = `${quoteIdent(schema)}.${quoteIdent(table)}`;
    // Not in one query string with LOCK: when that failed, the pool would not see that a
    // transaction is open and hand the connection out again without rolling it back.
    await client.query(begin);
    try {
      await client.query(`LOCK TABLE ${name} IN ACCESS SHARE MODE`);
      return await this.captureSnapshotContext(client);
    } catch (err) {
      // A role that may read columns but not the table (`GRANT SELECT (a, b)`) cannot lock it.
      if (!(err instanceof PostgresQueryError) || err.code !== "42501") throw err;
    }

    // Then only a statement that already has a snapshot takes the lock. Under the lock, compare
    // the data files the snapshot knows with the current ones: TRUNCATE gives a table a new one.
    const relation = quoteLiteral(name);
    for (let attempt = 0; attempt < 5; attempt++) {
      await client.query("ROLLBACK");
      await client.query(begin);
      const context = await this.captureSnapshotContext(client);
      await client.query(`SELECT 1 FROM ${name} LIMIT 0`);
      const replaced = await client.query(`
        WITH RECURSIVE tree(oid) AS (
          SELECT ${relation}::regclass::oid
          UNION
          SELECT i.inhrelid FROM pg_catalog.pg_inherits i JOIN tree t ON i.inhparent = t.oid
        )
        SELECT 1 FROM tree JOIN pg_catalog.pg_class c USING (oid)
        WHERE c.relkind IN ('r', 'm')
          AND c.relfilenode IS DISTINCT FROM pg_catalog.pg_relation_filenode(c.oid)
        LIMIT 1`);
      if (!replaced[0]?.rows.length) return context;
    }
    // As a serialization failure, so that it is answered 503 with Retry-After.
    throw new PostgresQueryError({
      C: "40001",
      M: `Table ${name} was truncated or rewritten during every attempt to read it`,
    });
  }

  private async captureSnapshotContext(
    client: PostgresWireClient
  ): Promise<{ lsn: bigint; pgSnapshot?: PgSnapshot }> {
    const res = await client.query(
      // REPEATABLE READ takes its snapshot before evaluating this SELECT.
      // Asynchronous commits can already be visible ahead of the WAL write
      // position, so use the insert position as the visibility upper bound.
      "SELECT pg_current_wal_lsn() AS lsn, pg_current_snapshot()::text AS snapshot, pg_current_wal_insert_lsn() AS insert_lsn"
    );
    const row = res[0]?.rows[0];
    const lsn = parseLsn(row?.lsn ?? "0/0");
    const snapStr = row?.snapshot ?? null;
    const pgSnapshot = snapStr ? parsePgSnapshot(snapStr) : undefined;
    if (pgSnapshot && row?.insert_lsn) pgSnapshot.walInsertLsn = parseLsn(row.insert_lsn);
    return { lsn, pgSnapshot };
  }

  private normalizeResultRows(
    relation: RelationInfo,
    rawRows: Array<Record<string, string | null>>
  ): RowData[] {
    return rawRows.map((raw) => {
      const normalized: RowData = {};
      for (const col of relation.columns) {
        const v = getOwn(raw, col.name) ?? null;
        setOwn(
          normalized,
          col.name,
          normalizeWireValue(v, col.typeName, col.dimensions ?? 0)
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
      SELECT c.oid, c.relreplident, c.relkind, c.relpersistence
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
    const notSyncable = notSyncableReason(oid, relRow.relpersistence);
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
        a.attnum AS attnum,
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
        const baseTyptype = (isArray ? r.elem_typtype : r.typtype) ?? "b";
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
        ...(r.attnum ? { attnum: Number(r.attnum) } : {}),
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
          // Not an enum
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
      ...(notSyncable ? { notSyncable } : {}),
      catalogVersion: RELATION_CATALOG_VERSION,
    };
  }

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

/**
 * Why Postgres would refuse to publish this table, if it would (`is_publishable_class`):
 * its changes never reach logical replication, so no shape or live query can follow it.
 * Objects created by initdb (system catalogs, information_schema) have OIDs below
 * FirstNormalObjectId (16384).
 */
export function notSyncableReason(
  oid: number,
  relpersistence: string | null | undefined
): RelationInfo["notSyncable"] {
  if (oid > 0 && oid < 16384) return "system";
  if (relpersistence === "u") return "unlogged";
  if (relpersistence === "t") return "temporary";
  return undefined;
}
