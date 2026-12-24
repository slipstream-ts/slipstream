/**
 * Unified ElectricSQL v1 ShapeLog HTTP / Long-Poll / SSE Protocol Core.
 *
 * Shared by both `/v1/shape` (`src/http/handler.ts`) and `/v1/query` (`src/live/http-handler.ts`)
 * so both endpoints share one implementation of:
 * - Secret auth (`constantTimeSecretEqual`) & plain-object auth-transform validation
 * - RFC 9110 ETag / `If-None-Match` 304 revalidation & comma-separated header merging (`Vary`, `Access-Control-Expose-Headers`)
 * - `409 must-refetch` responses
 * - `offset=now`, non-live catch-up chunks (`offset=-1` never emitting `up-to-date`),
 *   `live=true` long-polling with rotating `electric-cursor`, and backpressured `live_sse=true` SSE streaming
 */

import { createHash, timingSafeEqual } from "node:crypto";
import type { WaitResult } from "../engine/waiters.ts";
import { parseConcreteOffset, type ShapeLogOffset } from "../offset.ts";

let activeLiveSseClients = 0;
let activeLiveLongPollClients = 0;

export function getLiveClientCounts(): { longPoll: number; sse: number } {
  return { longPoll: activeLiveLongPollClients, sse: activeLiveSseClients };
}
import type { ReadRawChunkResult } from "../storage/interface.ts";
import {
  SEND_SLICE_BYTES,
  approxValueBytes,
  splitFramed,
  type SendGuard,
} from "./send-guard.ts";
import {
  POSTGRES_CONNECTION_ERROR_PREFIX,
  PostgresConnectionError,
  PostgresQueryError,
} from "../pg/wire.ts";
import type { ControlMessage, ShapeLogMessage, PostgresSnapshotWire } from "../types.ts";
import {
  baseCorsHeaders,
  type CorsConfig,
  JSON_BATCH_HEADER,
  buildShapeResponseHeadersRecord,
  computeNextLiveCursor,
  SHAPE_HANDLE_HEADER,
} from "./headers.ts";

const textEncoder = new TextEncoder();
let monotonicEtagNonce = 1;

/** Maximum accepted HTTP request body size (1 MiB) for POST `/v1/shape` and `/v1/query`. */
export const MAX_REQUEST_BODY_BYTES = 1024 * 1024;

export class PayloadTooLargeError extends Error {
  public readonly maxBytes: number;
  constructor(maxBytes = MAX_REQUEST_BODY_BYTES) {
    super(`Request body exceeds maximum size of ${maxBytes} bytes`);
    this.name = "PayloadTooLargeError";
    this.maxBytes = maxBytes;
  }
}

/** Above 1 MiB of pre-serialized items, stream slices instead of joining one huge JS string. */
export const DEFAULT_STREAMING_JSON_CHAR_THRESHOLD = 1024 * 1024;
export const STREAMING_JSON_SLICE_TARGET_CHARS = 256 * 1024;

export function rawJsonArrayExceedsChars(
  rawItems: readonly string[],
  trailingJson: string | null,
  threshold = DEFAULT_STREAMING_JSON_CHAR_THRESHOLD
): boolean {
  let chars = 2 + (trailingJson ? trailingJson.length + 1 : 0);
  if (chars > threshold) return true;
  for (let i = 0; i < rawItems.length; i++) {
    chars += rawItems[i]!.length + (i > 0 ? 1 : 0);
    if (chars > threshold) return true;
  }
  return false;
}

// A single JSON document. Only the whitespace between complete groups
// changes. Never split a row or rely on HTTP chunk boundaries.
function* jsonBatches(
  first: string,
  next: () => string,
  prefix: string,
  suffix: string
): Generator<string, void, undefined> {
  yield prefix + "\n" + first;
  first = "";
  for (let batch = next(); batch; batch = next()) yield "\n," + batch;
  yield "\n" + suffix;
}

export function* yieldRawJsonArraySlices(
  rawItems: readonly string[],
  trailingJson: string | null,
  targetSliceChars = STREAMING_JSON_SLICE_TARGET_CHARS
): Generator<string, void, undefined> {
  const len = rawItems.length;
  if (!len) {
    yield trailingJson ? `[\n${trailingJson}\n]` : "[]";
    return;
  }
  let offset = 0;
  const next = () => {
    if (offset === len) return "";
    const start = offset++;
    let size = rawItems[start]!.length;
    while (offset < len && size < targetSliceChars) size += 1 + rawItems[offset++]!.length;
    const text = start + 1 === offset ? rawItems[start]! : rawItems.slice(start, offset).join(",");
    return offset === len && trailingJson ? text + "," + trailingJson : text;
  };
  yield* jsonBatches(next(), next, "[", "]");
}

/**
 * The bytes of `yieldRawJsonArraySlices`, in pieces of at most about `maxBytes` for
 * writing one at a time, with the same lines. Rows are joined up to that size; a
 * larger row is cut by itself and never joined to its line first, which would copy it
 * for every response that is sending it while the row itself is shared.
 */
export function* jsonLinePieces(
  rawItems: readonly string[],
  trailingJson: string | null,
  maxBytes: number = SEND_SLICE_BYTES,
  targetSliceChars = STREAMING_JSON_SLICE_TARGET_CHARS
): Generator<string, void, undefined> {
  const len = rawItems.length;
  if (!len) {
    yield trailingJson ? `[\n${trailingJson}\n]` : "[]";
    return;
  }
  const close = (trailingJson ? "," + trailingJson : "") + "\n]";
  let from = 0;
  // Characters in the line being written, counted as `yieldRawJsonArraySlices` does.
  let lineChars = 0;
  while (from < len) {
    let before = "[\n";
    if (from > 0) {
      const newLine = lineChars >= targetSliceChars;
      before = newLine ? "\n," : ",";
      lineChars = newLine ? 0 : lineChars + 1;
    }
    const first = rawItems[from]!;
    let to = from + 1;
    let chars = first.length;
    lineChars += first.length;
    while (
      to < len &&
      lineChars < targetSliceChars &&
      chars + 1 + rawItems[to]!.length <= maxBytes
    ) {
      const added = 1 + rawItems[to++]!.length;
      chars += added;
      lineChars += added;
    }
    yield* splitFramed(
      before,
      to === from + 1 ? first : rawItems.slice(from, to).join(","),
      to < len ? "" : close,
      maxBytes
    );
    from = to;
  }
}

// Both shape subsets and direct SQL snapshots have metadata followed by a
// row array. Keep a single batch on the normal buffered compression path.
export function snapshotPlan(
  headers: Record<string, string>,
  fields: Record<string, unknown>,
  key: "rows" | "data",
  rows: unknown[]
): SyncResponsePlan {
  const prefix = JSON.stringify(fields).slice(0, -1) + ',"' + key + '":[';
  let index = 0;
  function next() {
    let text = "";
    while (index < rows.length && text.length < STREAMING_JSON_SLICE_TARGET_CHARS) {
      text += (text ? "," : "") + JSON.stringify(rows[index++]);
    }
    return text;
  }
  const first = next();
  if (index === rows.length && first.length < STREAMING_JSON_SLICE_TARGET_CHARS) {
    return { status: 200, headers, body: { kind: "text", text: prefix + first + "]}" } };
  }
  // Direct SQL rows stream as ordinary JSON. Only sync clients decode lines-v1.
  if (key === "data") headers[JSON_BATCH_HEADER] = "lines-v1";
  return {
    status: 200,
    headers,
    body: {
      kind: "json-slices",
      slices: jsonBatches(first, next, prefix, "]}"),
      // The rows wait in memory until the last of them is sent. Every row is
      // measured: the size of the first ones says nothing about the rest.
      approxBytes: approxValueBytes(rows),
    },
  };
}

// Select framing once for both Web and native HTTP. Keep small raw pages
// eligible for sharing across followers and their gzip cache.
export function prepareJsonBody(
  body: Extract<SyncResponseBody, { kind: "json-slices" | "raw-json-array" }>,
  headers: Record<string, string>
) {
  if (body.kind === "raw-json-array") {
    if (!rawJsonArrayExceedsChars(body.rawItems, body.trailingJson)) return body;
    headers[JSON_BATCH_HEADER] = "lines-v1";
    body = { kind: "json-slices", slices: yieldRawJsonArraySlices(body.rawItems, body.trailingJson) };
  }
  return body;
}

type SendEvents = (
  write: (frame: string) => Promise<boolean>,
  signal: AbortSignal
) => Promise<void>;

export type SyncResponseBody =
  | { kind: "empty" }
  | { kind: "text"; text: string }
  | {
      kind: "json-slices";
      slices: Generator<string, void, undefined>;
      /** About how much memory the response holds until it is sent, when known. */
      approxBytes?: number;
    }
  | { kind: "raw-json-array"; rawItems: string[]; trailingJson: string | null }
  | { kind: "sse"; signal: AbortSignal; send: SendEvents }
  | { kind: "web-response"; response: Response };

export interface SyncResponsePlan {
  status: number;
  headers: Record<string, string>;
  body: SyncResponseBody;
}

/**
 * Common read/wait/lifecycle contract implemented by both `ShapeInstance` and
 * `LiveQueryInstance` so both endpoints run on the exact same HTTP/SSE protocol core.
 */
export interface SyncStreamSource {
  readonly handle: string;
  readonly isInvalidated: boolean;
  readonly nextHandleAfterInvalidation: string | null;
  getLatestOffset(): ShapeLogOffset;
  getSchemaJson(): string;
  getGlobalLastSeenLsnString(): string;
  /** Every commit up to this position is in the log. Safe to resume from, unlike the above. */
  getAppliedLsnString(): string;
  readChunkRaw(afterOffset: string, limit: number): ReadRawChunkResult | null;
  waitForChanges(
    afterOffset: string,
    timeoutMs: number,
    signal?: AbortSignal
  ): Promise<WaitResult>;
  isOffsetBelowPurgedWatermark?(offset: string): boolean;
  recreateOnInvalidation?(): Promise<string | null>;
  beginActiveStream?(): void;
  endActiveStream?(): void;
  touch?(): void;
  holdForBacklog?(): Promise<void> | null;
}

export function constantTimeSecretEqual(a: string | null, b: string): boolean {
  if (a === null) return false;
  const da = createHash("sha256").update(a, "utf8").digest();
  const db = createHash("sha256").update(b, "utf8").digest();
  return timingSafeEqual(da, db);
}

/** Names and codes come from application code too, so only identifier-like ones are logged. */
function identifierOf(read: () => unknown, pattern: RegExp): string | undefined {
  try {
    const value = read();
    return typeof value === "string" && pattern.test(value) ? value : undefined;
  } catch {
    return undefined;
  }
}

/**
 * Logs that an auth hook threw. The message is left out, because application errors can
 * carry credentials, tokens or request data. The error's class and code (`TypeError`,
 * `ECONNREFUSED`) say what kind of failure it was; a hook that wants more in the log
 * can catch the error and log it itself.
 */
export function logAuthHookError(
  hook: "shape" | "query" | "onRequest" | "onDelete" | "onDeleteQuery",
  err: unknown
): void {
  const errorType =
    identifierOf(() => (err instanceof Error ? err.name : undefined), /^[A-Za-z]\w{0,63}$/) ??
    (err instanceof Error ? "Error" : typeof err);
  const errorCode = identifierOf(
    () => (err as { code?: unknown } | null | undefined)?.code,
    /^[A-Z0-9_]{1,64}$/
  );
  console.error(
    JSON.stringify({
      level: "error",
      msg: `auth ${hook} hook threw an exception`,
      errorType,
      ...(errorCode ? { errorCode } : {}),
    })
  );
}

/** Header-only credentials cannot authorize a shared cache entry keyed by URL (#73). */
export function secretAuthSource(
  url: URL,
  authHeader: string | null,
  secret?: string
): "url" | "header" | null {
  if (!secret) return null;
  if (constantTimeSecretEqual(url.searchParams.get("secret"), secret)) return "url";
  if (authHeader?.startsWith("Bearer ") && constantTimeSecretEqual(authHeader.slice(7).trim(), secret)) {
    return "header";
  }
  return null;
}

export function applyCorsToResponse(
  response: Response,
  requestOrigin: string | null,
  policy: CorsConfig | undefined,
  varyAuth = false
): Response {
  const headers = new Headers();
  const cors = baseCorsHeaders(requestOrigin, policy);
  response.headers.forEach((value, key) => {
    if (key.toLowerCase() === "set-cookie") return;
    headers.set(key, value);
  });
  for (const cookie of response.headers.getSetCookie()) {
    headers.append("set-cookie", cookie);
  }
  // Apply the server policy even when a hook supplied its own CORS headers.
  headers.delete("access-control-allow-origin");
  headers.delete("access-control-allow-credentials");
  for (const [key, value] of Object.entries(cors)) {
    if (key === "vary") appendHeaderToken(headers, key, value);
    else headers.set(key, value);
  }
  if (varyAuth) {
    appendHeaderToken(headers, "vary", "Authorization");
  }
  return new Response(response.body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  });
}

export function applyCorsToPlan(
  plan: SyncResponsePlan,
  requestOrigin: string | null,
  policy: CorsConfig | undefined
): SyncResponsePlan {
  if (plan.body.kind === "web-response") {
    return {
      status: plan.body.response.status,
      headers: {},
      body: {
        kind: "web-response",
        response: applyCorsToResponse(
          plan.body.response,
          requestOrigin,
          policy
        ),
      },
    };
  }
  delete plan.headers["access-control-allow-origin"];
  delete plan.headers["access-control-allow-credentials"];
  if (!policy?.origins?.length) return plan;
  const cors = baseCorsHeaders(requestOrigin, policy);
  for (const [k, v] of Object.entries(cors)) {
    if (k === "vary") {
      plan.headers["vary"] = mergeHeaderToken(plan.headers["vary"], v);
    } else {
      plan.headers[k] ??= v;
    }
  }
  return plan;
}

export async function runOnRequestHook(
  onRequest: (req: Request) => unknown | Promise<unknown>,
  getWebRequest: () => Request,
  sendCacheHeaders: boolean
): Promise<SyncResponsePlan | null> {
  let intercepted: unknown;
  try {
    intercepted = await onRequest(getWebRequest());
  } catch (err) {
    logAuthHookError("onRequest", err);
    return jsonErrorPlan("Internal authentication error", 500, sendCacheHeaders);
  }
  if (intercepted instanceof Response) {
    return {
      status: intercepted.status,
      headers: {},
      body: { kind: "web-response", response: intercepted },
    };
  }
  if (intercepted !== undefined && intercepted !== null) {
    console.error(
      JSON.stringify({
        level: "error",
        msg: "auth onRequest hook returned a non-Response value, request denied",
      })
    );
    return jsonErrorPlan(
      "Auth hook returned an unsupported value",
      500,
      sendCacheHeaders
    );
  }
  return null;
}

export function jsonPlan(
  data: unknown,
  status: number,
  sendCacheHeaders?: boolean
): SyncResponsePlan {
  const headers: Record<string, string> = {
    ...baseCorsHeaders(),
    "content-type": "application/json; charset=utf-8",
  };
  if (sendCacheHeaders !== undefined) {
    headers["cache-control"] = sendCacheHeaders
      ? "public, max-age=1, must-revalidate"
      : "no-store";
  }
  return {
    status,
    headers,
    body: { kind: "text", text: JSON.stringify(data) },
  };
}

export function jsonErrorPlan(
  message: string,
  status: number,
  sendCacheHeaders = true
): SyncResponsePlan {
  const headers: Record<string, string> = {
    ...baseCorsHeaders(),
    "content-type": "application/json; charset=utf-8",
  };
  if (sendCacheHeaders) {
    headers["cache-control"] = "no-store";
    headers["surrogate-control"] = "no-store";
  }
  return {
    status,
    headers,
    body: { kind: "text", text: JSON.stringify({ message }) },
  };
}

export function retryableUnavailablePlan(
  message: string,
  sendCacheHeaders: boolean
): SyncResponsePlan {
  const plan = jsonErrorPlan(message, 503, sendCacheHeaders);
  plan.headers["retry-after"] = "1";
  plan.headers["cache-control"] = "no-store";
  return plan;
}

/**
 * SQLSTATE classes and codes that mean "try again", not "your request is wrong".
 * `08P01` (protocol violation) is in the connection class but is not an outage: Postgres
 * raises it for a message it cannot accept, such as a NUL byte inside a string or a bind
 * with the wrong number of parameters, and sending the same request again fails the same way.
 * `25P03` and `25P04` are the idle and transaction timeouts, which end the connection as `57014`
 * (`statement_timeout`) ends a statement.
 * Class `28` (invalid authorization) and `3D000` (database does not exist) only happen while
 * connecting, so they mean the server's own database settings are broken, not the request.
 */
const TRANSIENT_SQLSTATE =
  /^(?:08(?!P01)...|25P0[34]|28...|3D000|53...|57...|40001|40P01|55P03|55006)$/;

/** `PostgresConnectionError`, also after crossing the snapshot worker as a plain `Error`. */
const CONNECTION_ERROR_MESSAGE = new RegExp(
  `(?:^|: )${POSTGRES_CONNECTION_ERROR_PREFIX}`
);

/** Connection-level failures, as thrown by `src/pg/wire.ts`, node:net and the snapshot worker. */
const TRANSIENT_CONNECTION_MESSAGE =
  /stream ended by server|socket closed|socket is not open|is not connected|closed connection|Snapshot worker exited|Snapshot worker pool closed|PostgresSnapshotProvider closed|PublicationManager closed|\bE(?:CONNRESET|CONNREFUSED|CONNABORTED|PIPE|TIMEDOUT|HOSTUNREACH|NETUNREACH|NOTFOUND|AI_AGAIN)\b/i;

/** The SQLSTATE of a Postgres error, also after crossing the snapshot worker as a plain `Error`. */
function sqlStateOf(err: Error): string | undefined {
  return err instanceof PostgresQueryError
    ? err.code
    : /^Postgres query error \(([0-9A-Z]{5})\)/.exec(err.message)?.[1];
}

/**
 * SQLSTATE classes that mean the statement, or a value it reads, cannot be answered as
 * written, so sending it again fails the same way (#313):
 * `22` data exception (a value Postgres cannot read for the type: an empty uuid, a date that
 * does not exist, an enum label that is not declared, an invalid regular expression 2201B,
 * a cast of a row's text that holds something else), `21` cardinality (a scalar subquery
 * that returns two rows), `42` syntax error or access rule violation, `54` program limit
 * exceeded, `0A` feature not supported. They are the request's or the data's fault, never
 * the server's: answered with 400, which clients take as final, as `/v1/shape` does.
 */
const REQUEST_FAULT_SQLSTATE = /^(?:0A|21|22|42|54)[0-9A-Z]{3}$/;

/** The SQLSTATE when `err` is a Postgres error that the request or its data caused, else undefined. */
export function requestFaultSqlState(err: unknown): string | undefined {
  if (!(err instanceof Error)) return undefined;
  const sqlState = sqlStateOf(err);
  return sqlState && REQUEST_FAULT_SQLSTATE.test(sqlState) ? sqlState : undefined;
}

export function isTransientDatabaseError(err: unknown): boolean {
  if (!(err instanceof Error)) return false;
  if (err instanceof PostgresConnectionError) return true;
  const sqlState = sqlStateOf(err);
  // The wire wrapper can mistake the five-letter socket errno EPIPE for a SQLSTATE.
  if (sqlState) return sqlState === "EPIPE" || TRANSIENT_SQLSTATE.test(sqlState);
  if (CONNECTION_ERROR_MESSAGE.test(err.message)) return true;
  const errno = (err as NodeJS.ErrnoException).code;
  if (typeof errno === "string" && TRANSIENT_CONNECTION_MESSAGE.test(errno)) {
    return true;
  }
  return TRANSIENT_CONNECTION_MESSAGE.test(err.message);
}

export function transientDatabaseErrorPlan(
  sendCacheHeaders: boolean
): SyncResponsePlan {
  return retryableUnavailablePlan(
    "Database is temporarily unavailable, retry shortly",
    sendCacheHeaders
  );
}

/** Skip the original rows, but leave every subsequent WAL change readable. */
export function initialChangesOnlyPlan(options: {
  handle: string;
  offset: string;
  schemaJson: string;
  snapshot: PostgresSnapshotWire;
  method: string;
  sendCacheHeaders: boolean;
  ifNoneMatch: string | null;
}): SyncResponsePlan {
  const { handle, offset, schemaJson, method, sendCacheHeaders } = options;
  const headers = buildShapeResponseHeadersRecord({
    handle, offset, schemaJson, method, sendCacheHeaders,
    isLive: false, isUpToDate: false, isInitialOffset: true, hasData: true,
  });
  const etag = `"${handle}:-1:${offset}:changes_only"`;
  headers["etag"] = etag;
  if (matchIfNoneMatch(options.ifNoneMatch, etag)) {
    return { status: 304, headers, body: { kind: "empty" } };
  }
  const end: ControlMessage = { headers: { control: "snapshot-end", ...options.snapshot } };
  return { status: 200, headers, body: { kind: "text", text: JSON.stringify([end]) } };
}

export function matchIfNoneMatch(headerVal: string | null, etag: string): boolean {
  if (!headerVal) return false;
  const cleanTarget = etag.replace(/^W\//, "").replace(/^"|"$/g, "");
  return headerVal.split(",").some((part) => {
    const trimmed = part.trim();
    if (trimmed === "*") return true;
    const cleanPart = trimmed.replace(/^W\//, "").replace(/^"|"$/g, "");
    return cleanPart === cleanTarget;
  });
}

export function mergeHeaderToken(
  existing: string | number | string[] | undefined | null,
  token: string
): string {
  if (existing === undefined || existing === null || existing === "") return token;
  const prevStr = Array.isArray(existing) ? existing.join(", ") : String(existing);
  const lowerToken = token.toLowerCase();
  const hasToken = prevStr
    .split(",")
    .some((p) => p.trim().toLowerCase() === lowerToken);
  return hasToken ? prevStr : `${prevStr}, ${token}`;
}

export function appendHeaderToken(
  headers: Headers,
  headerName: string,
  token: string
): void {
  headers.set(headerName, mergeHeaderToken(headers.get(headerName), token));
}

export function invalidPlainObjectReason(
  value: unknown,
  allowedKeys: ReadonlySet<string>
): string | null {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return `a ${value === null ? "null" : Array.isArray(value) ? "Array" : typeof value}`;
  }
  const proto: unknown = Object.getPrototypeOf(value);
  if (proto !== Object.prototype && proto !== null) {
    const ctorName =
      (proto as { constructor?: { name?: string } }).constructor?.name ||
      "unknown class";
    return `a ${ctorName} instance instead of a plain object (to send a response, return the global Response)`;
  }
  for (const key of Object.keys(value)) {
    if (!allowedKeys.has(key)) {
      return `an object with the unknown key "${key}"`;
    }
  }
  return null;
}

export function mustRefetchPlan(
  newHandle: string | null,
  sendCacheHeaders = true
): SyncResponsePlan {
  const headers: Record<string, string> = {
    ...baseCorsHeaders(),
    "content-type": "application/json; charset=utf-8",
    "cache-control": sendCacheHeaders
      ? `public, max-age=${newHandle ? 60 : 1}, must-revalidate`
      : "max-age=0, private, must-revalidate",
  };
  if (newHandle) {
    headers[SHAPE_HANDLE_HEADER] = newHandle;
  }
  return {
    status: 409,
    headers,
    body: { kind: "text", text: '[{"headers":{"control":"must-refetch"}}]' },
  };
}

export function syncPlanToWebResponse(plan: SyncResponsePlan): Response {
  const { body } = plan;
  if (body.kind === "web-response") return body.response;
  if (body.kind === "empty") {
    return new Response(null, { status: plan.status, headers: plan.headers });
  }
  if (body.kind === "text") {
    return new Response(body.text, { status: plan.status, headers: plan.headers });
  }
  if (body.kind === "sse") {
    // Only Web consumers need a queue and a cancellation signal separate
    // from the request. Native shape responses write straight to the socket.
    const abort = new AbortController();
    let resume: (() => void) | undefined;
    let cancelled = false;
    const cancel = () => {
      abort.abort();
      resume?.();
    };
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        if (body.signal.aborted) cancel();
        else body.signal.addEventListener("abort", cancel, { once: true });
        void body.send(async (frame) => {
          if (abort.signal.aborted) return false;
          controller.enqueue(textEncoder.encode(frame));
          while (!abort.signal.aborted && (controller.desiredSize ?? 1) <= 0) {
            await new Promise<void>((resolve) => { resume = resolve; });
          }
          return !abort.signal.aborted;
        }, abort.signal).finally(() => {
          body.signal.removeEventListener("abort", cancel);
          if (!cancelled) controller.close();
        });
      },
      pull() {
        resume?.();
        resume = undefined;
      },
      cancel() {
        cancelled = true;
        cancel();
      },
    }, { highWaterMark: 4 });
    return new Response(stream, { status: plan.status, headers: plan.headers });
  }
  const jsonBody = prepareJsonBody(body, plan.headers);
  if (jsonBody.kind === "json-slices") {
    const { slices } = jsonBody;
    const stream = new ReadableStream<Uint8Array>({
      pull(controller) {
        const slice = slices.next();
        if (slice.done) controller.close();
        else controller.enqueue(textEncoder.encode(slice.value));
      },
      cancel() {
        slices.return();
      },
    });
    return new Response(stream, { status: plan.status, headers: plan.headers });
  }
  const { rawItems, trailingJson } = jsonBody;
  let json: string;
  if (rawItems.length === 0) {
    json = trailingJson ? `[${trailingJson}]` : "[]";
  } else if (trailingJson) {
    json = `[${rawItems.join(",")},${trailingJson}]`;
  } else {
    json = `[${rawItems.join(",")}]`;
  }
  return new Response(json, { status: plan.status, headers: plan.headers });
}

export function serveOffsetNowPlan(opts: {
  source: SyncStreamSource;
  method: string;
  sendCacheHeaders: boolean;
  cacheMaxAge?: number;
  cacheStaleAge?: number;
  includeEtag?: boolean;
}): SyncResponsePlan {
  const { source, method, sendCacheHeaders, cacheMaxAge, cacheStaleAge, includeEtag } =
    opts;
  const latest = source.getLatestOffset();
  const lsnStr = source.getGlobalLastSeenLsnString();
  const upToDate: ControlMessage = {
    headers: {
      control: "up-to-date",
      global_last_seen_lsn: lsnStr,
    },
  };
  const headers = buildShapeResponseHeadersRecord({
    handle: source.handle,
    offset: latest,
    schemaJson: source.getSchemaJson(),
    isLive: false,
    isUpToDate: true,
    isInitialOffset: false,
    hasData: false,
    method,
    sendCacheHeaders,
    cacheMaxAge,
    cacheStaleAge,
  });
  if (includeEtag && method === "GET") {
    headers["etag"] = `"${source.handle}:now:${latest}:${monotonicEtagNonce++}"`;
    headers["access-control-expose-headers"] = mergeHeaderToken(
      headers["access-control-expose-headers"],
      "etag"
    );
  }
  return {
    status: 200,
    headers,
    body: { kind: "text", text: `[${JSON.stringify(upToDate)}]` },
  };
}

export async function serveLiveLongPollPlan(opts: {
  source: SyncStreamSource;
  method: string;
  signal: AbortSignal;
  afterOffset: string;
  limit: number;
  cursor?: string | null;
  timeoutMs: number;
  isDraining: boolean;
  sendCacheHeaders: boolean;
  cacheMaxAge?: number;
  cacheStaleAge?: number;
  includeEtag?: boolean;
}): Promise<SyncResponsePlan> {
  const {
    source,
    method,
    signal,
    afterOffset,
    limit,
    cursor,
    timeoutMs,
    isDraining,
    sendCacheHeaders,
    cacheMaxAge,
    cacheStaleAge,
    includeEtag = true,
  } = opts;

  const refetchAfterInvalidationPlan = async (): Promise<SyncResponsePlan> => {
    let replacement = source.nextHandleAfterInvalidation;
    try {
      const fresh = await source.recreateOnInvalidation?.();
      if (fresh) replacement = fresh;
    } catch (err) {
      if (
        err instanceof Error &&
        (err as { statusCode?: number }).statusCode === 503
      ) {
        return retryableUnavailablePlan(err.message, sendCacheHeaders);
      }
    }
    return mustRefetchPlan(replacement, sendCacheHeaders);
  };

  const held = source.holdForBacklog?.();
  if (held) {
    await held;
    if (source.isInvalidated) {
      return await refetchAfterInvalidationPlan();
    }
    if (source.isOffsetBelowPurgedWatermark?.(afterOffset)) {
      return mustRefetchPlan(source.handle, sendCacheHeaders);
    }
  }

  let immediate = source.readChunkRaw(afterOffset, limit);
  if (!immediate) {
    return await refetchAfterInvalidationPlan();
  }

  if (immediate.rawJsonItems.length === 0) {
    const waitResult = await source.waitForChanges(
      afterOffset,
      isDraining ? 0 : timeoutMs,
      signal
    );

    if (waitResult === "invalidated" || source.isInvalidated) {
      return await refetchAfterInvalidationPlan();
    }

    if (waitResult === "aborted") {
      return {
        status: 204,
        headers: baseCorsHeaders(),
        body: { kind: "empty" },
      };
    }

    if (waitResult === "changes") {
      const heldAfterWake = source.holdForBacklog?.();
      if (heldAfterWake) {
        await heldAfterWake;
        if (source.isInvalidated) {
          return await refetchAfterInvalidationPlan();
        }
      }
    }

    if (source.isOffsetBelowPurgedWatermark?.(afterOffset)) {
      return mustRefetchPlan(source.handle, sendCacheHeaders);
    }

    immediate = source.readChunkRaw(afterOffset, limit);
    if (!immediate) {
      return await refetchAfterInvalidationPlan();
    }
  }

  const noChanges = immediate.rawJsonItems.length === 0;
  const isUpToDate = !immediate.hasMore;
  let trailingJson: string | null = null;
  if (isUpToDate) {
    const globalLsn = source.getGlobalLastSeenLsnString();
    trailingJson = `{"headers":{"control":"up-to-date","global_last_seen_lsn":${JSON.stringify(globalLsn)}}}`;
  }

  const nextCursor = computeNextLiveCursor(cursor, timeoutMs);
  const headers = buildShapeResponseHeadersRecord({
    handle: source.handle,
    offset: immediate.nextOffset,
    isLive: true,
    isUpToDate,
    isInitialOffset: false,
    hasData: !noChanges,
    method,
    sendCacheHeaders,
    cacheMaxAge,
    cacheStaleAge,
    cursor: nextCursor,
  });
  if (includeEtag) {
    headers["etag"] = noChanges
      ? `"${source.handle}:${afterOffset}:${immediate.nextOffset}:${monotonicEtagNonce++}"`
      : `"${source.handle}:${afterOffset}:${immediate.nextOffset}"`;
  }

  return {
    status: 200,
    headers,
    body: {
      kind: "raw-json-array",
      rawItems: immediate.rawJsonItems,
      trailingJson,
    },
  };
}

// Adjacent followers usually read the same SQLite page. Match the actual
// immutable strings, since a handle and offset alone can survive compaction.
// One weak entry across streams, with no references to a request or socket.
let previousHandle: string | undefined;
let previousCursor: string | undefined;
let lastSseFrame: WeakRef<{
  items: string[];
  offset: string | undefined;
  lsn: string | undefined;
  frame: string;
}> | undefined;

function upToDateEvent(offset: string | undefined, lsn: string): string {
  const msg = { headers: { control: "up-to-date", global_last_seen_lsn: lsn }, offset };
  return `data: ${JSON.stringify(msg)}\n\n`;
}

/** True when the rows of a page, framed as SSE events, fit one write of about a slice. */
function fitsOneWrite(items: readonly string[]): boolean {
  let chars = 0;
  for (let i = 0; i < items.length; i++) {
    chars += items[i]!.length + 8;
    if (chars > SEND_SLICE_BYTES) return false;
  }
  if (chars * 3 <= SEND_SLICE_BYTES) return true;
  let bytes = 0;
  for (let i = 0; i < items.length; i++) bytes += Buffer.byteLength(items[i]!, "utf8") + 8;
  return bytes <= SEND_SLICE_BYTES;
}

function sseFrame(handle: string, cursor: string, items: string[], offset?: string, lsn?: string): string {
  // Only start caching on the second read of a page. Single readers and
  // independent streams should pay neither a WeakRef nor an array copy.
  const shared = previousHandle === handle && previousCursor === cursor;
  previousHandle = handle.length <= 256 ? handle : undefined;
  previousCursor = cursor.length <= 64 ? cursor : undefined;
  const prev = shared ? lastSseFrame?.deref() : undefined;
  if (prev && prev.offset === offset && prev.lsn === lsn &&
      prev.items.length === items.length && items.every((item, i) => item === prev.items[i])) {
    return prev.frame;
  }
  let frame = items.length ? `data: ${items.join("\n\ndata: ")}\n\n` : "";
  if (lsn !== undefined) frame += upToDateEvent(offset, lsn);
  if (shared && frame.length <= 65536) {
    lastSseFrame = new WeakRef({ items: items.slice(), offset, lsn, frame });
  }
  return frame;
}

export function serveLiveSsePlan(opts: {
  source: SyncStreamSource;
  signal: AbortSignal;
  afterOffset: string;
  limit: number;
  cursor?: string | null;
  heartbeatIntervalMs: number;
  sseTimeoutMs: number;
  sendGuard?: SendGuard;
  isDraining: () => boolean;
  sendCacheHeaders: boolean;
  includeOffsetInUpToDate?: boolean;
  contentType?: string;
  accelBufferingNo?: boolean;
}): SyncResponsePlan {
  const {
    source,
    signal,
    afterOffset,
    limit,
    cursor,
    heartbeatIntervalMs,
    sseTimeoutMs,
    sendGuard,
    isDraining,
    sendCacheHeaders,
    includeOffsetInUpToDate = true,
    contentType = "text/event-stream",
    accelBufferingNo = false,
  } = opts;

  const computeSseUpToDateLsn = (offsetStr: string): string => {
    const parsed = parseConcreteOffset(offsetStr);
    // `@electric-sql/client` derives SSE offset from `${global_last_seen_lsn}_0`, so this
    // must not pass a commit that has not reached the log yet: the client would resume
    // after it and never get its rows. Only the applied position guarantees that.
    const applied = BigInt(source.getAppliedLsnString());
    if (!parsed) return applied.toString(10);
    // When `opOffset > 0`, bump by 1 byte in LSN space so reconnects at `${lsn}_0`
    // are strictly past all operations of `parsed.txOffset`.
    const minNeeded =
      parsed.opOffset > 0 ? parsed.txOffset + 1n : parsed.txOffset;
    const effective = applied > minNeeded ? applied : minNeeded;
    return effective.toString(10);
  };

  const send: SendEvents = async (write, connection) => {
    const deadline = Date.now() + sseTimeoutMs;
    // Materialize only the next write. A stalled reader can hold this page until drain.
    const readStep = Math.max(1, Math.min(limit, 256));
    let cursorOffset = afterOffset;
    const mustRefetch = () => write('data: {"headers":{"control":"must-refetch"}}\n\n');
    // Writes the rows of a page too large for one write as SSE events, and `tail`
    // with the last of them. A write is at most about one slice
    // (`SEND_SLICE_BYTES`): rows are grouped up to that size, and a larger row is
    // cut without copying it. The transport acknowledges a write only once the
    // reader took it, so a stalled reader holds one slice besides the page (which
    // readers at the same offset share), and a slow one shows progress to the send
    // timeout.
    const writeRows = async (items: readonly string[], tail: string): Promise<boolean> => {
      let from = 0;
      while (from < items.length) {
        const first = items[from]!;
        let to = from + 1;
        let chars = first.length;
        while (to < items.length && chars + items[to]!.length <= SEND_SLICE_BYTES) {
          chars += items[to++]!.length;
        }
        const events = to === from + 1 ? first : items.slice(from, to).join("\n\ndata: ");
        const end = to < items.length ? "\n\n" : "\n\n" + tail;
        for (const piece of splitFramed("data: ", events, end)) {
          if (!(await write(piece))) return false;
        }
        from = to;
      }
      return true;
    };

    // The transport waits for socket drain or Web consumer demand before
    // acknowledging a frame. Never fetch another chunk while a write stalls.
    const flushPending = async (final: boolean): Promise<boolean> => {
      while (!connection.aborted) {
        if (source.isInvalidated || source.isOffsetBelowPurgedWatermark?.(cursorOffset)) {
          await mustRefetch();
          return false;
        }
        source.touch?.();
        const batch = source.readChunkRaw(cursorOffset, readStep);
        if (!batch) {
          await mustRefetch();
          return false;
        }
        const items = batch.rawJsonItems;
        if (!items.length && !final) return true;
        const from = cursorOffset;
        if (items.length) cursorOffset = batch.nextOffset;
        const last = !items.length || !batch.hasMore;
        // The marker is built in the same turn as the read it belongs to: after a
        // stalled write a newer LSN would let the client skip transactions applied
        // in between.
        const offset = last && includeOffsetInUpToDate ? cursorOffset : undefined;
        const lsn = last ? computeSseUpToDateLsn(cursorOffset) : undefined;
        if (fitsOneWrite(items)) {
          // One frame, shared with the followers that read the same page.
          const ok = await write(sseFrame(source.handle, from, items, offset, lsn));
          if (last || !ok) return ok;
        } else {
          // A large page, and this stream's buffers for it, are counted against the
          // response budget until the reader has taken all of it. Without room for
          // it the stream ends here and the client reconnects from the offset it has.
          const lease = sendGuard ? sendGuard.admitStreamed(items) : null;
          if (sendGuard && !lease) return false;
          try {
            // Keep separate SSE events and send the final marker with the last rows.
            const tail = lsn === undefined ? "" : upToDateEvent(offset, lsn);
            if (!(await writeRows(items, tail))) return false;
          } finally {
            lease?.release();
          }
          if (last) return true;
        }
        if (connection.aborted) return false;
        await new Promise<void>((resolve) => setImmediate(resolve));
      }
      return false;
    };

    activeLiveSseClients++;
    source.beginActiveStream?.();
    try {
      if (!(await flushPending(false))) return;
      while (!connection.aborted) {
        const remaining = deadline - Date.now();
        if (remaining <= 0 || isDraining()) {
          await flushPending(true);
          return;
        }
        const result = await source.waitForChanges(
          cursorOffset,
          Math.min(heartbeatIntervalMs, remaining),
          connection
        );
        if (connection.aborted || result === "aborted") return;
        if (result === "changes") {
          const held = source.holdForBacklog?.();
          if (held) await held;
          if (connection.aborted) return;
        }
        if (result === "invalidated" || source.isInvalidated ||
            source.isOffsetBelowPurgedWatermark?.(cursorOffset)) {
          void source.recreateOnInvalidation?.().catch(() => {});
          await mustRefetch();
          return;
        }
        if (result === "timeout") {
          if (!isDraining() && Date.now() < deadline && !(await write(": keep-alive\n\n"))) return;
        } else if (!(await flushPending(false))) return;
      }
    } catch {
      // Client disconnected.
    } finally {
      activeLiveSseClients--;
      source.endActiveStream?.();
    }
  };

  const headers = buildShapeResponseHeadersRecord({
    handle: source.handle,
    offset: afterOffset,
    isLive: true,
    isSse: true,
    isUpToDate: true,
    isInitialOffset: false,
    sendCacheHeaders,
    sseTimeoutMs,
    cursor: computeNextLiveCursor(cursor),
    contentType,
  });
  if (accelBufferingNo) {
    headers["x-accel-buffering"] = "no";
  }

  return { status: 200, headers, body: { kind: "sse", signal, send } };
}

export function serveNonLiveChunkPlan(opts: {
  source: SyncStreamSource;
  method: string;
  afterOffset: string;
  limit: number;
  ifNoneMatch: string | null;
  sendCacheHeaders: boolean;
  cacheMaxAge?: number;
  cacheStaleAge?: number;
  exposeEtagInCors?: boolean;
}): SyncResponsePlan | null {
  const {
    source,
    method,
    afterOffset,
    limit,
    ifNoneMatch,
    sendCacheHeaders,
    cacheMaxAge,
    cacheStaleAge,
    exposeEtagInCors = false,
  } = opts;

  const isInitialOffset = afterOffset === "-1";
  const chunk = source.readChunkRaw(afterOffset, limit);
  if (!chunk) return null;

  // Protocol invariant: `offset=-1` responses must NEVER include `electric-up-to-date`!
  const isUpToDate = !isInitialOffset && !chunk.hasMore;

  const headers = buildShapeResponseHeadersRecord({
    handle: source.handle,
    offset: chunk.nextOffset,
    schemaJson: source.getSchemaJson(),
    isLive: false,
    isUpToDate,
    isInitialOffset,
    hasData: chunk.rawJsonItems.length > 0 || isUpToDate,
    method,
    sendCacheHeaders,
    cacheMaxAge,
    cacheStaleAge,
  });

  const etag = `"${source.handle}:${afterOffset}:${chunk.nextOffset}"`;
  if (method === "GET") {
    headers["etag"] = etag;
    if (exposeEtagInCors) {
      headers["access-control-expose-headers"] = mergeHeaderToken(
        headers["access-control-expose-headers"],
        "etag"
      );
    }
    if (matchIfNoneMatch(ifNoneMatch, etag)) {
      return { status: 304, headers, body: { kind: "empty" } };
    }
  }

  let trailingJson: string | null = null;
  if (isUpToDate) {
    const globalLsn = source.getGlobalLastSeenLsnString();
    trailingJson = `{"headers":{"control":"up-to-date","global_last_seen_lsn":${JSON.stringify(globalLsn)}}}`;
  }

  return {
    status: 200,
    headers,
    body: {
      kind: "raw-json-array",
      rawItems: chunk.rawJsonItems,
      trailingJson,
    },
  };
}

/**
 * Unified stream dispatcher for `offset=now`, `live_sse=true`, `live=true`, and
 * non-live catch-up chunks. Returns `null` only when a non-live chunk offset fell
 * below the purged watermark (caller returns `409 must-refetch`).
 */
export async function serveSyncStreamPlan(opts: {
  source: SyncStreamSource;
  method: string;
  signal: AbortSignal;
  offset: string;
  live: boolean;
  liveSse: boolean;
  limit: number;
  cursor: string | null;
  ifNoneMatch: string | null;
  livePollTimeoutMs: number;
  sseHeartbeatIntervalMs: number;
  sseTimeoutMs: number;
  sendGuard?: SendGuard;
  isDraining: () => boolean;
  sendCacheHeaders: boolean;
  cacheMaxAge: number;
  cacheStaleAge: number;
  includeEtagOnLongPoll?: boolean;
  exposeEtagInCors?: boolean;
  includeOffsetInSseUpToDate?: boolean;
  sseContentType?: string;
  sseAccelBufferingNo?: boolean;
}): Promise<SyncResponsePlan | null> {
  if (opts.offset === "now") {
    return serveOffsetNowPlan({
      source: opts.source,
      method: opts.method,
      sendCacheHeaders: opts.sendCacheHeaders,
      cacheMaxAge: opts.cacheMaxAge,
      cacheStaleAge: opts.cacheStaleAge,
      includeEtag: true,
    });
  }
  if (opts.live && opts.liveSse) {
    return serveLiveSsePlan({
      source: opts.source,
      signal: opts.signal,
      afterOffset: opts.offset,
      limit: opts.limit,
      cursor: opts.cursor,
      heartbeatIntervalMs: opts.sseHeartbeatIntervalMs,
      sseTimeoutMs: opts.sseTimeoutMs,
      sendGuard: opts.sendGuard,
      isDraining: opts.isDraining,
      sendCacheHeaders: opts.sendCacheHeaders,
      includeOffsetInUpToDate: opts.includeOffsetInSseUpToDate,
      contentType: opts.sseContentType,
      accelBufferingNo: opts.sseAccelBufferingNo,
    });
  }
  if (opts.live) {
    activeLiveLongPollClients++;
    try {
      return await serveLiveLongPollPlan({
        source: opts.source,
        method: opts.method,
        signal: opts.signal,
        afterOffset: opts.offset,
        limit: opts.limit,
        cursor: opts.cursor,
        timeoutMs: opts.livePollTimeoutMs,
        isDraining: opts.isDraining(),
        sendCacheHeaders: opts.sendCacheHeaders,
        cacheMaxAge: opts.cacheMaxAge,
        cacheStaleAge: opts.cacheStaleAge,
        includeEtag: opts.includeEtagOnLongPoll,
      });
    } finally {
      activeLiveLongPollClients = Math.max(0, activeLiveLongPollClients - 1);
    }
  }
  return serveNonLiveChunkPlan({
    source: opts.source,
    method: opts.method,
    afterOffset: opts.offset,
    limit: opts.limit,
    ifNoneMatch: opts.ifNoneMatch,
    sendCacheHeaders: opts.sendCacheHeaders,
    cacheMaxAge: opts.cacheMaxAge,
    cacheStaleAge: opts.cacheStaleAge,
    exposeEtagInCors: opts.exposeEtagInCors,
  });
}
