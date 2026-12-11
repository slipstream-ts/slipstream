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
  splitForSending,
  type BufferLease,
  type SendGuard,
} from "./send-guard.ts";
import { PostgresQueryError } from "../pg/wire.ts";
import type { ControlMessage, ShapeLogMessage } from "../types.ts";
import {
  baseCorsHeaders,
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

export function* yieldRawJsonArraySlices(
  rawItems: readonly string[],
  trailingJson: string | null,
  targetSliceChars = STREAMING_JSON_SLICE_TARGET_CHARS
): Generator<string, void, undefined> {
  const len = rawItems.length;
  if (len === 0) {
    yield trailingJson ? `[${trailingJson}]` : "[]";
    return;
  }
  let offset = 0;
  while (offset < len) {
    let sliceChars = rawItems[offset]!.length;
    let end = offset + 1;
    while (end < len && sliceChars < targetSliceChars) {
      sliceChars += 1 + rawItems[end]!.length;
      end++;
    }
    const prefix = offset === 0 ? "[" : ",";
    const isLast = end >= len;
    const suffix = isLast ? (trailingJson ? `,${trailingJson}]` : "]") : "";
    const body =
      end === offset + 1
        ? rawItems[offset]!
        : rawItems.slice(offset, end).join(",");
    yield prefix + body + suffix;
    offset = end;
  }
}

export type SyncResponseBody =
  | { kind: "empty" }
  | { kind: "text"; text: string }
  | { kind: "raw-json-array"; rawItems: string[]; trailingJson: string | null }
  | { kind: "sse"; stream: ReadableStream<Uint8Array> }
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

export function checkSecretAuth(
  url: URL,
  authHeader: string | null,
  secret?: string
): boolean {
  if (!secret) return false;
  const qSecret = url.searchParams.get("secret");
  const bearer = authHeader?.startsWith("Bearer ")
    ? authHeader.slice(7).trim()
    : null;
  return (
    constantTimeSecretEqual(qSecret, secret) ||
    constantTimeSecretEqual(bearer, secret)
  );
}

export function applyCorsToResponse(
  response: Response,
  requestOrigin: string | null,
  allowedCorsOrigins: readonly string[] | undefined,
  varyAuth = false
): Response {
  const headers = new Headers();
  const cors = allowedCorsOrigins
    ? baseCorsHeaders(requestOrigin, allowedCorsOrigins)
    : !response.headers.has("access-control-allow-origin")
      ? baseCorsHeaders()
      : null;

  response.headers.forEach((value, key) => {
    if (key.toLowerCase() === "set-cookie") return;
    headers.set(key, value);
  });
  for (const cookie of response.headers.getSetCookie()) {
    headers.append("set-cookie", cookie);
  }
  if (cors) {
    if (allowedCorsOrigins) {
      headers.delete("access-control-allow-origin");
      headers.delete("access-control-allow-credentials");
    }
    for (const [k, v] of Object.entries(cors)) {
      if (k === "vary") {
        appendHeaderToken(headers, "vary", v);
      } else {
        headers.set(k, v);
      }
    }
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
  allowedCorsOrigins: readonly string[] | undefined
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
          allowedCorsOrigins
        ),
      },
    };
  }
  if (!allowedCorsOrigins) return plan;
  const cors = baseCorsHeaders(requestOrigin, allowedCorsOrigins);
  delete plan.headers["access-control-allow-origin"];
  delete plan.headers["access-control-allow-credentials"];
  for (const [k, v] of Object.entries(cors)) {
    if (k === "vary") {
      plan.headers["vary"] = mergeHeaderToken(plan.headers["vary"], v);
    } else {
      plan.headers[k] = v;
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
    console.error(
      JSON.stringify({
        level: "error",
        msg: "auth onRequest hook threw an exception",
        error: err instanceof Error ? err.message : String(err),
      })
    );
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

/** SQLSTATE classes and codes that mean "try again", not "your request is wrong". */
const TRANSIENT_SQLSTATE =
  /^(?:08...|53...|57...|40001|40P01|55P03|55006)$/;

/** Connection-level failures, as thrown by `src/pg/wire.ts`, node:net and the snapshot worker. */
const TRANSIENT_CONNECTION_MESSAGE =
  /stream ended by server|socket closed|socket is not open|is not connected|closed connection|Snapshot worker exited|PostgresSnapshotProvider closed|PublicationManager closed|\bE(?:CONNRESET|CONNREFUSED|CONNABORTED|PIPE|TIMEDOUT|HOSTUNREACH|NETUNREACH|NOTFOUND|AI_AGAIN)\b/i;

export function isTransientDatabaseError(err: unknown): boolean {
  if (!(err instanceof Error)) return false;
  const sqlState =
    err instanceof PostgresQueryError
      ? err.code
      : /^Postgres query error \(([0-9A-Z]{5})\)/.exec(err.message)?.[1];
  if (sqlState) return TRANSIENT_SQLSTATE.test(sqlState);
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
    return new Response(body.stream, { status: plan.status, headers: plan.headers });
  }
  const { rawItems, trailingJson } = body;
  if (rawJsonArrayExceedsChars(rawItems, trailingJson)) {
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        try {
          for (const slice of yieldRawJsonArraySlices(rawItems, trailingJson)) {
            controller.enqueue(textEncoder.encode(slice));
          }
          controller.close();
        } catch (err) {
          controller.error(err);
        }
      },
    });
    return new Response(stream, { status: plan.status, headers: plan.headers });
  }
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
  bumpOpOffsetLsn?: boolean;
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
    bumpOpOffsetLsn = true,
    contentType = "text/event-stream",
    accelBufferingNo = false,
  } = opts;

  let cursorOffset = afterOffset;
  let closed = false;
  let streamHeld = false;
  const acquireStreamHold = () => {
    if (!streamHeld) {
      streamHeld = true;
      activeLiveSseClients++;
      source.beginActiveStream?.();
    }
  };
  const releaseStreamHold = () => {
    if (streamHeld) {
      streamHeld = false;
      activeLiveSseClients = Math.max(0, activeLiveSseClients - 1);
      source.endActiveStream?.();
    }
  };

  let pullResolve: (() => void) | null = null;
  const wakePull = () => {
    const r = pullResolve;
    pullResolve = null;
    r?.();
  };
  const abortController = new AbortController();
  const onReqAbort = () => {
    closed = true;
    abortController.abort();
    wakePull();
  };

  const computeSseUpToDateLsn = (offsetStr: string): string => {
    const rawGlobalStr = source.getGlobalLastSeenLsnString();
    if (!bumpOpOffsetLsn) return rawGlobalStr;
    const parsed = parseConcreteOffset(offsetStr);
    const rawGlobal = BigInt(rawGlobalStr);
    if (!parsed) return rawGlobal.toString(10);
    // `@electric-sql/client` derives SSE offset from `${global_last_seen_lsn}_0`.
    // When `opOffset > 0`, bump by 1 byte in LSN space so reconnects at `${lsn}_0`
    // are strictly past all operations of `parsed.txOffset`.
    const minNeeded =
      parsed.opOffset > 0 ? parsed.txOffset + 1n : parsed.txOffset;
    const effective = rawGlobal > minNeeded ? rawGlobal : minNeeded;
    return effective.toString(10);
  };

  const stream = new ReadableStream<Uint8Array>(
    {
      start(controller) {
        acquireStreamHold();
        if (signal.aborted) {
          onReqAbort();
        } else {
          signal.addEventListener("abort", onReqAbort, { once: true });
        }

        const deadline = Date.now() + sseTimeoutMs;
        let sentUpToDate = false;
        let sentMustRefetch = false;

        const emitMustRefetch = () => {
          if (closed || sentMustRefetch) return;
          sentMustRefetch = true;
          controller.enqueue(
            textEncoder.encode(`data: {"headers":{"control":"must-refetch"}}\n\n`)
          );
          closed = true;
        };

        const waitForConsumerDemand = async () => {
          while (
            !closed &&
            !signal.aborted &&
            controller.desiredSize !== null &&
            controller.desiredSize <= 0
          ) {
            await new Promise<void>((resolve) => {
              pullResolve = resolve;
            });
          }
        };

        const buildUpToDateMessage = (): ShapeLogMessage =>
          includeOffsetInUpToDate
            ? {
                headers: {
                  control: "up-to-date",
                  global_last_seen_lsn: computeSseUpToDateLsn(cursorOffset),
                },
                offset: cursorOffset as ShapeLogOffset,
              }
            : {
                headers: {
                  control: "up-to-date",
                  global_last_seen_lsn: computeSseUpToDateLsn(cursorOffset),
                },
              };

        const emitUpToDate = (msg = buildUpToDateMessage()) => {
          sentUpToDate = true;
          controller.enqueue(textEncoder.encode(`data: ${JSON.stringify(msg)}\n\n`));
        };

        const emitItems = async (rawItems: string[]) => {
          const MAX_ROWS = 256;
          let first = true;
          let from = 0;
          while (from < rawItems.length && !closed) {
            let to = from + 1;
            let chars = rawItems[from]!.length;
            while (
              to < rawItems.length &&
              to - from < MAX_ROWS &&
              chars + rawItems[to]!.length <= SEND_SLICE_BYTES
            ) {
              chars += rawItems[to]!.length;
              to++;
            }
            const events =
              to === from + 1
                ? `data: ${rawItems[from]}\n\n`
                : `data: ${rawItems.slice(from, to).join("\n\ndata: ")}\n\n`;
            for (const piece of splitForSending(events)) {
              if (!first) await waitForConsumerDemand();
              first = false;
              if (closed) return;
              controller.enqueue(textEncoder.encode(piece));
            }
            from = to;
          }
        };

        const flushPending = async (): Promise<boolean> => {
          const readStep = Math.max(1, Math.min(limit, 1024));
          while (!closed) {
            await waitForConsumerDemand();
            if (closed) return false;
            if (
              source.isInvalidated ||
              source.isOffsetBelowPurgedWatermark?.(cursorOffset)
            ) {
              emitMustRefetch();
              return false;
            }
            source.touch?.();
            const batch = source.readChunkRaw(cursorOffset, readStep);
            if (!batch) {
              emitMustRefetch();
              return false;
            }
            if (batch.rawJsonItems.length === 0) {
              return true;
            }
            // A large chunk, and this stream's buffers for it, are reserved until the
            // consumer has taken all of it. Without room for it the stream ends here,
            // and the client reconnects from the last offset it received.
            let lease: BufferLease | null = null;
            if (sendGuard) {
              lease = sendGuard.admitStreamed(batch.rawJsonItems);
              if (!lease) return false;
            }
            cursorOffset = batch.nextOffset;
            // Build `up-to-date` in the same turn as the read it belongs to so a slow
            // client never advertises a newer LSN and skips intervening transactions.
            const upToDate = batch.hasMore ? null : buildUpToDateMessage();
            try {
              await emitItems(batch.rawJsonItems);
              if (!closed && upToDate) {
                emitUpToDate(upToDate);
              }
              if (lease && lease.bytes > 0) {
                await waitForConsumerDemand();
              }
            } finally {
              lease?.release();
            }
            if (closed) return false;
            if (upToDate) return true;
          }
          return true;
        };

        void (async () => {
          try {
            if (!(await flushPending())) return;

            while (!closed && !abortController.signal.aborted) {
              const remainingMs = deadline - Date.now();
              if (remainingMs <= 0 || isDraining()) {
                sentUpToDate = false;
                const finalOk = await flushPending();
                if (finalOk && !closed && !sentUpToDate) {
                  emitUpToDate();
                }
                break;
              }

              const waitMs = Math.min(heartbeatIntervalMs, remainingMs);
              const waitRes = await source.waitForChanges(
                cursorOffset,
                waitMs,
                abortController.signal
              );
              if (closed || abortController.signal.aborted) break;

              if (
                waitRes === "invalidated" ||
                source.isInvalidated ||
                source.isOffsetBelowPurgedWatermark?.(cursorOffset)
              ) {
                void source.recreateOnInvalidation?.().catch(() => {});
                emitMustRefetch();
                break;
              }

              if (waitRes === "timeout") {
                if (isDraining() || Date.now() >= deadline) continue;
                // Protocol invariant: send `: keep-alive` ONLY on idle heartbeat intervals,
                // and skip if the consumer has not taken what is already queued.
                if ((controller.desiredSize ?? 1) > 0) {
                  controller.enqueue(textEncoder.encode(`: keep-alive\n\n`));
                }
                continue;
              }

              const held = source.holdForBacklog?.();
              if (held) {
                await held;
                if (closed || abortController.signal.aborted) break;
                if (
                  source.isInvalidated ||
                  source.isOffsetBelowPurgedWatermark?.(cursorOffset)
                ) {
                  void source.recreateOnInvalidation?.().catch(() => {});
                  emitMustRefetch();
                  break;
                }
              }

              if (!(await flushPending())) break;
            }
          } catch {
            // Client disconnected
          } finally {
            closed = true;
            releaseStreamHold();
            wakePull();
            signal.removeEventListener("abort", onReqAbort);
            try {
              controller.close();
            } catch {
              // Already closed
            }
          }
        })();
      },
      pull() {
        wakePull();
      },
      cancel() {
        closed = true;
        releaseStreamHold();
        abortController.abort();
        wakePull();
        signal.removeEventListener("abort", onReqAbort);
      },
    },
    { highWaterMark: 4 }
  );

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

  return { status: 200, headers, body: { kind: "sse", stream } };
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
  bumpSseOpOffsetLsn?: boolean;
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
      bumpOpOffsetLsn: opts.bumpSseOpOffsetLsn,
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
