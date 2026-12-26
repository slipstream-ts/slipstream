/**
 * Shared browser-safe client transport (`slipstream-ts`).
 *
 * Unifies HTTP chunk fetching, live long-polling, Server-Sent Events (SSE),
 * atomic `up-to-date` SSE batching, monotonic offset progression, byte-level
 * live/SSE silence watchdogs, `Retry-After` + positive-jitter backoff,
 * CDN `expired_handle` cache-busting, and tab visibility pause/resume across
 * both `LiveQueryStream` (`/v1/query`) and `ShapeStream` (`/v1/shape`).
 *
 * Pure Web standards (`fetch`, `URL`, `ReadableStream`, `TextDecoder`, `AbortController`) —
 * zero `node:*`, `Buffer`, or `process` references.
 */

import {
  CHUNK_LAST_OFFSET_HEADER,
  CHUNK_UP_TO_DATE_HEADER,
  LIVE_CACHE_BUSTER_HEADER,
  SHAPE_HANDLE_HEADER,
  SHAPE_SCHEMA_HEADER,
  JSON_BATCH_HEADER,
} from "../http/headers.ts";
import { compareNumericOffsets, parseConcreteOffset } from "../offset.ts";
import { LargeBatch } from "./json-arrays.ts";
import { MessageParser, type ScalarParserFn } from "../pg/oids.ts";
import {
  isChangeMessage,
  isControlMessage,
  isEventMessage,
  type ChangeMessage,
  type SnapshotMetadata,
  type ShapeLogMessage,
  type ShapeOffset,
  type ShapeSchema,
} from "../types.ts";

export type ClientHeaderValueProvider =
  | string
  | (() => string | Promise<string>);

export interface ClientErrorRetryDirective {
  /** Override whether the stream retries (`true` forces retry even on 401/403; `false` stops). */
  retry?: boolean;
  /** Optional replacement headers (e.g. refreshed `Authorization` bearer token). */
  headers?: Record<string, ClientHeaderValueProvider>;
  /** Optional replacement query parameters. */
  params?: Record<string, unknown> | readonly unknown[];
}

export type ClientErrorHandler = (
  err: Error
) =>
  | void
  | ClientErrorRetryDirective
  | Promise<void | ClientErrorRetryDirective>;

export interface DocumentVisibilityTarget {
  readonly visibilityState?: "visible" | "hidden" | string;
  addEventListener(type: "visibilitychange", listener: () => void): void;
  removeEventListener(type: "visibilitychange", listener: () => void): void;
}

/** Default silence timeout for live long-poll & SSE requests (`45s` > `15–21s` server heartbeat). */
export const DEFAULT_LIVE_REQUEST_TIMEOUT_MS = 45_000;

export const EXPIRED_HANDLE_QUERY_PARAM = "expired_handle";
export const CACHE_BUSTER_QUERY_PARAM = "cache-buster";

const EXPIRED_HANDLES_STORAGE_KEY = "slipstream_expired_handles_v1";
const MAX_EXPIRED_HANDLES_ENTRIES = 250;

const TRANSIENT_PROTOCOL_PARAMS = new Set([
  "offset",
  "handle",
  "live",
  "live_sse",
  "experimental_live_sse",
  "cursor",
  EXPIRED_HANDLE_QUERY_PARAM,
  CACHE_BUSTER_QUERY_PARAM,
]);

const SENSITIVE_CACHE_KEY_PARAMS = new Set([
  "secret",
  "token",
  "access_token",
  "id_token",
  "refresh_token",
  "api_key",
  "apikey",
  "auth",
  "authorization",
  "key",
  "password",
  "sig",
  "signature",
  "x-amz-credential",
  "x-amz-security-token",
  "x-amz-signature",
  "x-goog-credential",
  "x-goog-signature",
]);

const SHA256_K = new Uint32Array([
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1,
  0x923f82a4, 0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3,
  0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786,
  0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
  0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147,
  0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
  0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
  0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
  0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a,
  0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208,
  0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
]);

const utf8KeyEncoder = new TextEncoder();

/**
 * Pure Web-standard synchronous FIPS 180-4 SHA-256 hex digest (zero `node:crypto` or `Buffer` usage).
 */
export function sha256HexSync(input: string): string {
  const msg = utf8KeyEncoder.encode(input);
  const bitLen = msg.length * 8;
  const paddedLen = (((msg.length + 9 + 63) >> 6) << 6);
  const buf = new Uint8Array(paddedLen);
  buf.set(msg);
  buf[msg.length] = 0x80;
  const view = new DataView(buf.buffer);
  view.setUint32(paddedLen - 8, Math.floor(bitLen / 0x100000000), false);
  view.setUint32(paddedLen - 4, bitLen >>> 0, false);

  let h0 = 0x6a09e667;
  let h1 = 0xbb67ae85;
  let h2 = 0x3c6ef372;
  let h3 = 0xa54ff53a;
  let h4 = 0x510e527f;
  let h5 = 0x9b05688c;
  let h6 = 0x1f83d9ab;
  let h7 = 0x5be0cd19;

  const w = new Uint32Array(64);
  for (let offset = 0; offset < paddedLen; offset += 64) {
    for (let i = 0; i < 16; i++) {
      w[i] = view.getUint32(offset + i * 4, false);
    }
    for (let i = 16; i < 64; i++) {
      const w15 = w[i - 15]!;
      const s0 =
        ((w15 >>> 7) | (w15 << 25)) ^
        ((w15 >>> 18) | (w15 << 14)) ^
        (w15 >>> 3);
      const w2 = w[i - 2]!;
      const s1 =
        ((w2 >>> 17) | (w2 << 15)) ^
        ((w2 >>> 19) | (w2 << 13)) ^
        (w2 >>> 10);
      w[i] = (w[i - 16]! + s0 + w[i - 7]! + s1) >>> 0;
    }

    let a = h0;
    let b = h1;
    let c = h2;
    let d = h3;
    let e = h4;
    let f = h5;
    let g = h6;
    let h = h7;

    for (let i = 0; i < 64; i++) {
      const S1 =
        ((e >>> 6) | (e << 26)) ^
        ((e >>> 11) | (e << 21)) ^
        ((e >>> 25) | (e << 7));
      const ch = (e & f) ^ (~e & g);
      const temp1 = (h + S1 + ch + SHA256_K[i]! + w[i]!) >>> 0;
      const S0 =
        ((a >>> 2) | (a << 30)) ^
        ((a >>> 13) | (a << 19)) ^
        ((a >>> 22) | (a << 10));
      const maj = (a & b) ^ (a & c) ^ (b & c);
      const temp2 = (S0 + maj) >>> 0;

      h = g;
      g = f;
      f = e;
      e = (d + temp1) >>> 0;
      d = c;
      c = b;
      b = a;
      a = (temp1 + temp2) >>> 0;
    }

    h0 = (h0 + a) >>> 0;
    h1 = (h1 + b) >>> 0;
    h2 = (h2 + c) >>> 0;
    h3 = (h3 + d) >>> 0;
    h4 = (h4 + e) >>> 0;
    h5 = (h5 + f) >>> 0;
    h6 = (h6 + g) >>> 0;
    h7 = (h7 + h) >>> 0;
  }

  return (
    h0.toString(16).padStart(8, "0") +
    h1.toString(16).padStart(8, "0") +
    h2.toString(16).padStart(8, "0") +
    h3.toString(16).padStart(8, "0") +
    h4.toString(16).padStart(8, "0") +
    h5.toString(16).padStart(8, "0") +
    h6.toString(16).padStart(8, "0") +
    h7.toString(16).padStart(8, "0")
  );
}

export class FetchBackoffError extends Error {
  public readonly status: number;
  public readonly retryAfterMs: number;

  constructor(message: string, status: number, retryAfterMs = 0) {
    super(message);
    this.name = "FetchBackoffError";
    this.status = status;
    this.retryAfterMs = retryAfterMs;
  }
}

/**
 * The server kept telling the client that its shape was replaced (409 or `must-refetch`), or a cache kept
 * answering with a handle the client already knows is expired, without the client ever getting a
 * confirmed answer for the new shape. Usually a cache in front of the server ignores the query string
 * or keeps serving old first pages. Fatal by default; an `onError` handler can return `{ retry: true }`.
 */
export class ShapeResetLoopError extends Error {
  public readonly resets: number;
  public readonly lastUrl: string | undefined;

  constructor(prefix: string, resets: number, lastUrl: string | undefined) {
    const lastRequest = lastUrl ? describeResetRequest(lastUrl) : undefined;
    super(
      `${prefix}: the shape was replaced ${resets} times in a row without the client receiving the new ` +
        `shape; a cache in front of the server is probably answering with an expired shape` +
        (lastRequest ? ` (last request: ${lastRequest})` : "")
    );
    this.name = "ShapeResetLoopError";
    this.resets = resets;
    this.lastUrl = lastRequest;
  }
}

/** Path and position parameters only: the full address can carry `secret` or user parameters. */
function describeResetRequest(rawUrl: string): string {
  try {
    const url = new URL(rawUrl, "http://client.invalid");
    const kept = new URLSearchParams();
    for (const name of ["offset", "handle", EXPIRED_HANDLE_QUERY_PARAM]) {
      const value = url.searchParams.get(name);
      if (value !== null) kept.set(name, value);
    }
    return `${url.pathname}?${kept.toString()}`;
  } catch {
    return "";
  }
}

/** Resets in a row (409, `must-refetch`, stale cached answer) before the client gives up. */
export const MAX_RESETS_WITHOUT_PROGRESS = 8;
const RESET_BACKOFF_BASE_MS = 100;
const RESET_BACKOFF_MAX_MS = 5_000;

/** An answer that arrives sooner than this without moving the stream forward is suspicious. */
const FAST_ANSWER_MS = 500;
/** Fast answers in a row that brought nothing new before the client starts to wait between requests. */
const MAX_FAST_ANSWERS_WITHOUT_PROGRESS = 5;
const STUCK_BACKOFF_BASE_MS = 100;
const STUCK_BACKOFF_MAX_MS = 5_000;

/** A live stream that closes or fails sooner than this without a batch counts as failed. */
const SHORT_SSE_MS = 1_000;
/** How long to use long polling after an SSE request stayed silent; doubles while SSE stays silent. */
const SILENT_SSE_PAUSE_MS = 5 * 60_000;
const SILENT_SSE_PAUSE_MAX_MS = 60 * 60_000;

export class LiveRequestWatchdogTimeoutError extends Error {
  constructor(timeoutMs: number) {
    super(`Slipstream live request timed out after ${timeoutMs}ms of silence`);
    this.name = "LiveRequestWatchdogTimeoutError";
  }
}

/**
 * Resolves relative URLs (e.g. `"/v1/query"` or `"/api/slipstream/v1/shape"`) safely in browsers,
 * sandboxed iframes (`location.origin === "null"`), Workers, and Node/Bun.
 */
export function resolveClientUrl(rawUrl: string): URL {
  const loc = (
    globalThis as unknown as {
      location?: { origin?: string; href?: string };
    }
  ).location;
  const origin =
    typeof loc?.origin === "string" &&
    loc.origin.length > 0 &&
    loc.origin !== "null"
      ? loc.origin
      : "http://localhost";
  return new URL(rawUrl, origin);
}

/**
 * Parses an HTTP `Retry-After` header (delta-seconds or HTTP-date) into milliseconds.
 */
export function parseRetryAfterMs(
  retryAfter: string | null | undefined,
  nowMs = Date.now()
): number {
  if (!retryAfter) return 0;
  const trimmed = retryAfter.trim();
  if (trimmed.length === 0) return 0;
  const sec = Number(trimmed);
  if (Number.isFinite(sec)) {
    return sec > 0 ? Math.min(Math.round(sec * 1000), 3_600_000) : 0;
  }
  const dateMs = Date.parse(trimmed);
  if (!Number.isNaN(dateMs)) {
    return Math.max(0, Math.min(dateMs - nowMs, 3_600_000));
  }
  return 0;
}

/**
 * Computes retry wait duration:
 * - When `retryAfterMs > 0` (`electric#4823`): waits `max(retryAfterMs, attemptBackoffMs)` PLUS
 *   bounded positive jitter `0 .. min(10% of retryAfterMs, 5_000ms)` so clients never retry early
 *   and never synchronize in a thundering herd.
 * - Otherwise: equal-jitter exponential backoff (`50%..100%` of `attemptBackoffMs`).
 */
export function computeRetryDelayMs(options: {
  attemptBackoffMs: number;
  retryAfterMs?: number;
  random?: () => number;
}): number {
  const rand = options.random ?? Math.random;
  const serverMinMs = options.retryAfterMs ?? 0;
  if (serverMinMs > 0) {
    const baseMs = Math.max(serverMinMs, options.attemptBackoffMs);
    const maxJitterMs = Math.min(serverMinMs * 0.1, 5_000);
    return Math.round(baseMs + rand() * maxJitterMs);
  }
  return Math.max(10, Math.floor(options.attemptBackoffMs * (0.5 + rand() * 0.5)));
}

/**
 * Classifies whether an HTTP failure status is transient/retryable by default (`5xx`, `429`, `408`, `425`)
 * vs. fatal client configuration/auth error (`400`, `401`, `403`, `404`, `422`).
 */
export function isRetryableHttpStatus(status: number): boolean {
  return status >= 500 || status === 429 || status === 408 || status === 425;
}

export function abortableSleep(ms: number, signal: AbortSignal): Promise<void> {
  if (ms <= 0 || signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    // Not unref'd: in Node this timer can be all that keeps a waiting client's process alive.
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

/**
 * Advances `currentOffset` monotonically (`electric#4807`): never regresses a multi-op
 * concrete offset like `"100_2"` backwards to `"100_0"` when an `up-to-date` carries `lsn=100`.
 */
export function advanceOffsetMonotonic(
  currentOffset: string,
  candidateOffset: string | null | undefined
): string {
  if (!candidateOffset || candidateOffset === currentOffset) return currentOffset;
  const next = parseConcreteOffset(candidateOffset);
  if (!next) return currentOffset;
  const current = parseConcreteOffset(currentOffset);
  if (!current) return candidateOffset;
  return compareNumericOffsets(next.txOffset, next.opOffset, current.txOffset, current.opOffset) > 0
    ? candidateOffset
    : currentOffset;
}

export function mergeHeaderProviders<T extends ClientHeaderValueProvider>(
  base: Record<string, T> | undefined,
  overrides: Record<string, T> | undefined
): Record<string, T> | undefined {
  if (!overrides) return base;
  const out: Record<string, T> = {};
  const keyByLower = new Map<string, string>();
  if (base) {
    for (const [k, v] of Object.entries(base)) {
      out[k] = v;
      keyByLower.set(k.toLowerCase(), k);
    }
  }
  for (const [k, v] of Object.entries(overrides)) {
    const existingKey = keyByLower.get(k.toLowerCase());
    if (existingKey && existingKey !== k) {
      delete out[existingKey];
    }
    out[k] = v;
    keyByLower.set(k.toLowerCase(), k);
  }
  return out;
}

export async function resolveHeaderRecord(
  headers?: Record<string, ClientHeaderValueProvider>,
  secret?: string
): Promise<Record<string, string>> {
  const out: Record<string, string> = {};
  const keyByLower = new Map<string, string>();
  if (secret) {
    out["authorization"] = `Bearer ${secret}`;
    keyByLower.set("authorization", "authorization");
  }
  if (headers) {
    for (const [k, provider] of Object.entries(headers)) {
      const val = typeof provider === "function" ? await provider() : provider;
      const existingKey = keyByLower.get(k.toLowerCase());
      if (existingKey && existingKey !== k) {
        delete out[existingKey];
      }
      out[k] = val;
      keyByLower.set(k.toLowerCase(), k);
    }
  }
  return out;
}

// ============================================================================
// CDN `expired_handle` Cache (`electric#4799`, `electric#4827`, `electric#4869`)
// ============================================================================

export function computeCanonicalShapeCacheKey(
  url: URL,
  extraIdentity?: string
): string {
  const pairs: Array<[string, string]> = [];
  url.searchParams.forEach((val, key) => {
    if (
      !TRANSIENT_PROTOCOL_PARAMS.has(key) &&
      !SENSITIVE_CACHE_KEY_PARAMS.has(key.toLowerCase())
    ) {
      pairs.push([key, val]);
    }
  });
  pairs.sort((a, b) =>
    a[0] !== b[0]
      ? a[0] < b[0]
        ? -1
        : 1
      : a[1] < b[1]
        ? -1
        : a[1] > b[1]
          ? 1
          : 0
  );
  const query = pairs
    .map(([k, v]) => `${encodeURIComponent(k)}=${encodeURIComponent(v)}`)
    .join("&");
  const preimage = `${url.protocol}//${url.host}${url.pathname}?${query}${extraIdentity ? `#${extraIdentity}` : ""}`;
  return `sha256:${sha256HexSync(preimage)}`;
}

const HASHED_CACHE_KEY_RE = /^sha256:[0-9a-f]{64}$/;

class ExpiredHandlesRegistry {
  private readonly entries = new Map<string, string>();
  private hydratedFromStorage = false;

  private ensureHydrated(): void {
    if (this.hydratedFromStorage) return;
    this.hydratedFromStorage = true;
    try {
      const storage = (
        globalThis as unknown as {
          localStorage?: { getItem(k: string): string | null };
        }
      ).localStorage;
      if (!storage) return;
      const raw = storage.getItem(EXPIRED_HANDLES_STORAGE_KEY);
      if (!raw) return;
      const parsed = JSON.parse(raw) as unknown;
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        let skippedLegacyPlaintext = false;
        for (const [k, v] of Object.entries(parsed as Record<string, unknown>)) {
          if (!HASHED_CACHE_KEY_RE.test(k)) {
            skippedLegacyPlaintext = true;
            continue;
          }
          if (typeof v === "string" && v.length > 0) {
            this.entries.set(k, v);
          }
        }
        this.trimToCap();
        if (skippedLegacyPlaintext) {
          this.persistToStorage();
        }
      }
    } catch {
      // Tolerate SecurityError / QuotaExceededError when localStorage is denied (#4827)
    }
  }

  private persistToStorage(): void {
    try {
      const storage = (
        globalThis as unknown as {
          localStorage?: {
            setItem(k: string, v: string): void;
            removeItem(k: string): void;
          };
        }
      ).localStorage;
      if (!storage) return;
      if (this.entries.size === 0) {
        storage.removeItem(EXPIRED_HANDLES_STORAGE_KEY);
        return;
      }
      const obj: Record<string, string> = {};
      for (const [k, v] of this.entries) {
        obj[k] = v;
      }
      storage.setItem(EXPIRED_HANDLES_STORAGE_KEY, JSON.stringify(obj));
    } catch {
      // Tolerate denied or full localStorage (#4827)
    }
  }

  private trimToCap(): void {
    while (this.entries.size > MAX_EXPIRED_HANDLES_ENTRIES) {
      const oldestKey = this.entries.keys().next().value;
      if (oldestKey === undefined) break;
      this.entries.delete(oldestKey);
    }
  }

  /**
   * Reads the most recently expired handle for `canonicalKey` WITHOUT writing to `localStorage` (#4799).
   */
  public get(canonicalKey: string): string | undefined {
    this.ensureHydrated();
    return this.entries.get(canonicalKey);
  }

  /**
   * Records `expiredHandle` so future `offset=-1` requests bust stale CDN caches via `?expired_handle=`.
   * Skips writes if the owning request/stream was already aborted (#4869).
   */
  public markExpired(
    canonicalKey: string,
    expiredHandle: string | undefined,
    isAborted = false
  ): void {
    if (isAborted || !expiredHandle) return;
    this.ensureHydrated();
    if (this.entries.get(canonicalKey) === expiredHandle) return;
    this.entries.delete(canonicalKey);
    this.entries.set(canonicalKey, expiredHandle);
    this.trimToCap();
    this.persistToStorage();
  }

  public clear(): void {
    this.hydratedFromStorage = true;
    this.entries.clear();
    this.persistToStorage();
  }
}

export const expiredHandlesCache = new ExpiredHandlesRegistry();

const cacheClearListeners = new Set<() => void>();

export function onClearShapeCaches(listener: () => void): () => void {
  cacheClearListeners.add(listener);
  return () => {
    cacheClearListeners.delete(listener);
  };
}

/**
 * Clears cached expired handles (in-memory + `localStorage`) and any idle preloaded React stores (#4869).
 */
export function clearShapeCaches(): void {
  expiredHandlesCache.clear();
  for (const listener of cacheClearListeners) {
    listener();
  }
}

// ============================================================================
// Live Long-Poll & SSE Byte-Level Silence Watchdog (`electric#4840`)
// ============================================================================

export interface LiveRequestWatchdog {
  readonly signal: AbortSignal;
  readonly timedOutPromise: Promise<never>;
  readonly didTimeout: () => boolean;
  readonly isAborted: () => boolean;
  rearm(): void;
  abort(): void;
  stop(): void;
}

export function createLiveRequestWatchdog(
  parentSignal: AbortSignal,
  timeoutMs: number | false | undefined
): LiveRequestWatchdog {
  const controller = new AbortController();
  let timedOut = false;
  let stopped = false;
  let timer: ReturnType<typeof setTimeout> | null = null;
  let rejectTimeout: ((err: LiveRequestWatchdogTimeoutError) => void) | null =
    null;

  const clearTimer = () => {
    if (timer !== null) {
      clearTimeout(timer);
      timer = null;
    }
  };

  const onParentAbort = () => {
    clearTimer();
    if (!controller.signal.aborted) {
      controller.abort(parentSignal.reason);
    }
  };

  if (parentSignal.aborted) {
    controller.abort(parentSignal.reason);
  } else {
    parentSignal.addEventListener("abort", onParentAbort, { once: true });
  }

  const effectiveTimeoutMs =
    typeof timeoutMs === "number" && Number.isFinite(timeoutMs) && timeoutMs > 0
      ? timeoutMs
      : 0;

  const timedOutPromise = new Promise<never>((_resolve, reject) => {
    rejectTimeout = reject;
  });
  // Prevent unhandled rejection warning if `timedOutPromise` rejects after a race settles
  timedOutPromise.catch(() => {});

  const armTimer = () => {
    clearTimer();
    if (effectiveTimeoutMs <= 0 || stopped || controller.signal.aborted) {
      return;
    }
    timer = setTimeout(() => {
      timer = null;
      if (stopped || controller.signal.aborted) return;
      timedOut = true;
      const err = new LiveRequestWatchdogTimeoutError(effectiveTimeoutMs);
      controller.abort(err);
      rejectTimeout?.(err);
    }, effectiveTimeoutMs);
    if (typeof timer === "object" && timer !== null && "unref" in timer) {
      (timer as { unref?: () => void }).unref?.();
    }
  };

  armTimer();

  return {
    signal: controller.signal,
    timedOutPromise,
    didTimeout: () => timedOut,
    isAborted: () => stopped || controller.signal.aborted,
    rearm() {
      armTimer();
    },
    abort() {
      clearTimer();
      if (!controller.signal.aborted) {
        controller.abort();
      }
    },
    stop() {
      stopped = true;
      clearTimer();
      parentSignal.removeEventListener("abort", onParentAbort);
    },
  };
}

export function raceWithWatchdog<T>(
  op: Promise<T>,
  watchdog: LiveRequestWatchdog
): Promise<T> {
  return Promise.race([op, watchdog.timedOutPromise]);
}

// Cancel the body once on abort. Racing every read against a single pending
// timeout promise retains all settled results and their bytes until disconnect.
function watchBody(body: ReadableStream<Uint8Array>, signal: AbortSignal) {
  const reader = body.getReader();
  const cancel = () => {
    // The underlying source may take arbitrarily long to acknowledge cancellation.
    void reader.cancel().catch(() => {});
  };
  if (signal.aborted) cancel();
  else signal.addEventListener("abort", cancel, { once: true });
  return {
    reader,
    cancel,
    release() {
      signal.removeEventListener("abort", cancel);
      reader.releaseLock();
    },
  };
}

// All non-SSE response readers share the same cancellation and watchdog
// rules. A parse error stops the download without waiting for cancellation.
async function consumeText(
  body: ReadableStream<Uint8Array>,
  signal: AbortSignal,
  watchdog: LiveRequestWatchdog | undefined,
  consume: (text: string) => void
): Promise<void> {
  const { reader, cancel, release } = watchBody(body, signal);
  const decoder = new TextDecoder();
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (signal.aborted) throw signal.reason;
      if (done) break;
      watchdog?.rearm();
      const text = decoder.decode(value, { stream: true });
      if (text) consume(text);
    }
    const tail = decoder.decode();
    if (tail) consume(tail);
  } catch (error) {
    cancel();
    throw error;
  } finally {
    release();
  }
}

export async function readResponseTextWithWatchdog(
  res: Response,
  watchdog: LiveRequestWatchdog
): Promise<string> {
  if (!res.body) {
    const text = await raceWithWatchdog(res.text(), watchdog);
    watchdog.rearm();
    return text;
  }
  const chunks: string[] = [];
  await consumeText(res.body, watchdog.signal, watchdog, text => chunks.push(text));
  return chunks.join("");
}

// A schema parse failure happens before any reader takes ownership of the body.
export function readResponseSchema(res: Response): ShapeSchema | undefined {
  const raw = res.headers.get(SHAPE_SCHEMA_HEADER);
  if (raw === null) return undefined;
  try {
    const schema = JSON.parse(raw);
    if (!schema || typeof schema !== "object" || Array.isArray(schema)) {
      throw new SyntaxError("Invalid electric-schema header");
    }
    return schema;
  } catch (error) {
    void res.body?.cancel().catch(() => {});
    throw error;
  }
}

export function isSnapshotMetadata(
  meta: Partial<SnapshotMetadata> | null | undefined
): meta is SnapshotMetadata {
  return !!meta && Number.isSafeInteger(meta.snapshot_mark) &&
    typeof meta.database_lsn === "string" &&
    typeof meta.xmin === "string" && typeof meta.xmax === "string" &&
    Array.isArray(meta.xip_list) && meta.xip_list.every(xid => typeof xid === "string");
}

const LARGE_LINE_CHARS = 512 * 1024;
const DECODE_BLOCK_CHARS = 64 * 1024;

// Decode only marked responses. Network reads may split any UTF-8 sequence.
// Parse complete groups as they arrive, but publish only after the closing
// delimiter and EOF so a truncated page never commits a partial transaction.
export async function readJsonBatches<T>(
  body: ReadableStream<Uint8Array>,
  parse: (rows: T[]) => T[],
  signal: AbortSignal,
  watchdog?: LiveRequestWatchdog,
  schema?: ShapeSchema
): Promise<{ metadata?: SnapshotMetadata; data: T[] }> {
  let batchCount = 0;
  let opened = false;
  const data: T[] = [];
  let metadata: SnapshotMetadata | undefined;
  const parts: string[] = [];
  let size = 0;
  let large: LargeBatch | undefined;
  function startBatch(line: string) {
    if (!line || (batchCount && !line.startsWith(","))) throw new Error("Invalid JSON batch");
    return batchCount ? line.slice(1) : line;
  }

  // Server groups target 256K characters. Inspect the schema only when a
  // single oversized row pushes a line well beyond that target.
  let canStream: boolean | undefined;
  function add(text: string) {
    if (!text) return;
    parts.push(text);
    size += text.length;
    if (!opened || !schema || size < (large ? DECODE_BLOCK_CHARS : LARGE_LINE_CHARS)) return;
    canStream ??= Object.values(schema).some(c => c?.type === "jsonb" && !c.dims);
    if (!canStream) return;

    // Coalesce small reads. If fetch returns a huge string, slice it before
    // decoding so the outer JSON unescape also operates on bounded blocks.
    let block = parts.join("");
    if (!large) {
      large = new LargeBatch(schema);
      block = startBatch(block);
    }
    for (let i = 0; i < block.length; i += DECODE_BLOCK_CHARS) {
      large.push(block.slice(i, i + DECODE_BLOCK_CHARS));
    }
    parts.length = 0;
    size = 0;
  }
  await consumeText(body, signal, watchdog, text => {
    const lines = text.split("\n");
    for (let i = 0; i < lines.length - 1; i++) {
      add(lines[i]!);
      const line = parts.join("");
      parts.length = 0;
      size = 0;
      if (!opened) {
        opened = true;
        if (line === "[") continue;
        if (!line.endsWith(',"data":[')) throw new Error("Invalid snapshot header");
        const head = JSON.parse(line + "]}");
        if (!isSnapshotMetadata(head.metadata) || !Array.isArray(head.data) || head.data.length) {
          throw new Error("Invalid snapshot header");
        }
        metadata = head.metadata;
        continue;
      }
      large?.push(line);
      const rows = large ? large.finish() : JSON.parse("[" + startBatch(line) + "]");
      large = undefined;
      if (!rows.length) throw new Error("Empty JSON batch");
      batchCount++;
      for (const row of parse(rows)) data.push(row);
    }
    add(lines[lines.length - 1]!);
  });
  if (large || !batchCount || parts.join("") !== (metadata ? "]}" : "]")) {
    throw new Error("Incomplete JSON page");
  }
  return { metadata, data };
}

export async function readResponseJsonWithWatchdog<T = unknown>(
  res: Response,
  watchdog: LiveRequestWatchdog
): Promise<T> {
  const rawText = await readResponseTextWithWatchdog(res, watchdog);
  return JSON.parse(rawText) as T;
}

// ============================================================================
// RFC 8895 SSE Reader with Atomic `up-to-date` Commit (`#4836`, `#4807`, `#4840`)
// ============================================================================

export interface ConsumeSseOptions {
  body: ReadableStream<Uint8Array>;
  watchdog: LiveRequestWatchdog;
  initialOffset: string;
  responseHeaderOffset: string | null;
  /** Called for every read that brought bytes, comments included. */
  onBytes?: () => void;
  onMustRefetch: () => void | Promise<void>;
  onUpToDateBatch: (
    messages: ShapeLogMessage[],
    committedOffset: string
  ) => boolean | void | Promise<boolean | void>;
}

export interface ConsumeSseResult {
  readonly outcome: "closed" | "must-refetch" | "timed-out" | "aborted";
  readonly hadUnflushedMessages: boolean;
}

export async function consumeSseStreamAtomic(
  options: ConsumeSseOptions
): Promise<ConsumeSseResult> {
  const { reader, cancel, release } = watchBody(options.body, options.watchdog.signal);
  const decoder = new TextDecoder("utf-8");
  // Reads are joined only once an event is complete: searching or flattening the text again for
  // every read takes quadratic time on a large row.
  let parts: string[] = [];
  let endsWithNewline = false;
  let trailingCr = false;

  let committedOffset = options.initialOffset;
  let stagedOffset = advanceOffsetMonotonic(
    committedOffset,
    options.responseHeaderOffset
  );
  let pendingMessages: ShapeLogMessage[] = [];

  /** Returns the text received so far when it holds a complete event. */
  const appendDecodedChunk = (chunk: string): string | undefined => {
    if (!chunk) return undefined;
    let text = chunk;
    if (trailingCr) {
      trailingCr = false;
      if (text.startsWith("\n")) {
        text = text.slice(1);
      }
    }
    // Normalize once so two trailing CRs remain two line breaks.
    trailingCr = text.endsWith("\r");
    text = text.replace(/\r\n/g, "\n").replace(/\r/g, "\n");
    if (!text) return undefined;
    const complete = (endsWithNewline && text.startsWith("\n")) || text.includes("\n\n");
    parts.push(text);
    endsWithNewline = text.endsWith("\n");
    if (!complete) return undefined;
    const joined = parts.join("");
    parts = [];
    return joined;
  };

  try {
    while (!options.watchdog.isAborted()) {
      let readRes: ReadableStreamReadResult<Uint8Array>;
      try {
        readRes = await reader.read();
      } catch (err) {
        if (options.watchdog.isAborted()) break;
        throw err;
      }
      if (readRes.done || options.watchdog.isAborted()) break;

      // Rearm silence watchdog on EVERY byte chunk — including `: keep-alive` comments (#4840)!
      options.watchdog.rearm();
      options.onBytes?.();
      let buffer = appendDecodedChunk(decoder.decode(readRes.value, { stream: true }));
      if (buffer === undefined) continue;

      let boundary = buffer.indexOf("\n\n");
      while (boundary !== -1) {
        const eventBlock = buffer.slice(0, boundary);
        buffer = buffer.slice(boundary + 2);
        boundary = buffer.indexOf("\n\n");

        let data: string | undefined;
        if (eventBlock.startsWith("data:") && !eventBlock.includes("\n")) {
          data = eventBlock.slice(5);
        } else {
          for (const line of eventBlock.split("\n")) {
            if (!line.startsWith("data:")) continue;
            const value = line.slice(line.startsWith("data: ") ? 6 : 5);
            data = data === undefined ? value : data + "\n" + value;
          }
        }
        if (data === undefined) continue;

        let parsed: ShapeLogMessage | ShapeLogMessage[];
        try {
          parsed = JSON.parse(data) as
            | ShapeLogMessage
            | ShapeLogMessage[];
        } catch (parseErr) {
          if (pendingMessages.length > 0 && parseErr instanceof Error) {
            (
              parseErr as Error & { hadUnflushedSseMessages?: boolean }
            ).hadUnflushedSseMessages = true;
          }
          throw parseErr;
        }
        const items = Array.isArray(parsed) ? parsed : [parsed];

        for (let i = 0; i < items.length; i++) {
          if (options.watchdog.isAborted()) {
            return {
              outcome: options.watchdog.didTimeout() ? "timed-out" : "aborted",
              hadUnflushedMessages: pendingMessages.length > 0,
            };
          }
          const msg = items[i]!;

          if (isControlMessage(msg) && msg.headers.control === "must-refetch") {
            pendingMessages.length = 0;
            await options.onMustRefetch();
            cancel();
            return { outcome: "must-refetch", hadUnflushedMessages: false };
          }

          if (
            (isChangeMessage(msg) || isEventMessage(msg) || isControlMessage(msg)) &&
            msg.offset
          ) {
            stagedOffset = advanceOffsetMonotonic(stagedOffset, msg.offset);
          } else if (
            isControlMessage(msg) &&
            msg.headers.control === "up-to-date" &&
            typeof msg.headers.global_last_seen_lsn === "string" &&
            /^\d+$/.test(msg.headers.global_last_seen_lsn)
          ) {
            stagedOffset = advanceOffsetMonotonic(
              stagedOffset,
              `${msg.headers.global_last_seen_lsn}_0`
            );
          }

          pendingMessages.push(msg);

          if (isControlMessage(msg) && msg.headers.control === "up-to-date") {
            const batch = pendingMessages;
            pendingMessages = [];
            committedOffset = stagedOffset;
            const shouldStop = await options.onUpToDateBatch(
              batch,
              committedOffset
            );
            if (shouldStop === true) {
              cancel();
              return { outcome: "closed", hadUnflushedMessages: false };
            }
          }
        }
      }
      if (buffer) parts.push(buffer);
      endsWithNewline = buffer.endsWith("\n");
    }
  } catch (err) {
    cancel();
    throw err;
  } finally {
    release();
  }
  return {
    outcome: options.watchdog.didTimeout() ? "timed-out"
      : options.watchdog.isAborted() ? "aborted" : "closed",
    hadUnflushedMessages: pendingMessages.length > 0,
  };
}

// ============================================================================
// Tab Visibility Delayed Pause/Resume Controller (`electric#3762`)
// ============================================================================

export function attachVisibilityPauseController(options: {
  delayMs: number | false | undefined;
  target?: DocumentVisibilityTarget;
  onPause: () => void;
  onResume: () => void;
}): () => void {
  if (
    options.delayMs === false ||
    options.delayMs === undefined ||
    !Number.isFinite(options.delayMs) ||
    options.delayMs < 0
  ) {
    return () => {};
  }

  const doc =
    options.target ??
    (
      globalThis as unknown as {
        document?: DocumentVisibilityTarget;
      }
    ).document;

  if (
    !doc ||
    typeof doc.addEventListener !== "function" ||
    typeof doc.removeEventListener !== "function"
  ) {
    return () => {};
  }

  const delayMs = options.delayMs;
  let pauseTimer: ReturnType<typeof setTimeout> | null = null;
  let pausedByVisibility = false;

  const clearPauseTimer = () => {
    if (pauseTimer !== null) {
      clearTimeout(pauseTimer);
      pauseTimer = null;
    }
  };

  const handleVisibilityChange = () => {
    if (doc.visibilityState === "hidden") {
      clearPauseTimer();
      if (delayMs === 0) {
        pausedByVisibility = true;
        options.onPause();
      } else {
        pauseTimer = setTimeout(() => {
          pauseTimer = null;
          pausedByVisibility = true;
          options.onPause();
        }, delayMs);
        if (
          typeof pauseTimer === "object" &&
          pauseTimer !== null &&
          "unref" in pauseTimer
        ) {
          (pauseTimer as { unref?: () => void }).unref?.();
        }
      }
    } else {
      clearPauseTimer();
      if (pausedByVisibility) {
        pausedByVisibility = false;
        options.onResume();
      }
    }
  };

  doc.addEventListener("visibilitychange", handleVisibilityChange);
  if (doc.visibilityState === "hidden") {
    handleVisibilityChange();
  }

  return () => {
    clearPauseTimer();
    doc.removeEventListener("visibilitychange", handleVisibilityChange);
  };
}

// ============================================================================
// Unified Protocol Sync Engine (`LiveQueryStream` + `ShapeStream`)
// ============================================================================

export function serializeBigIntSafe(value: unknown): string {
  return JSON.stringify(value, (_k, v) =>
    typeof v === "bigint" ? v.toString(10) : v
  );
}

export function applyExpiredHandleAndCacheBuster(
  url: URL,
  options: {
    offset: string;
    handle: string | undefined;
    expiredHandle?: string;
    forceCacheBuster?: boolean;
  }
): void {
  // Sent whenever a first-page request follows an expired handle, also when the client already knows
  // the new handle from a 409: request builders leave `handle` out at offset -1, so without this the
  // request would have the exact address of a first visit and a cache could answer it with the old
  // shape's first page (issue 302).
  if (
    options.expiredHandle &&
    (options.offset === "-1" || options.offset === "now")
  ) {
    url.searchParams.set(EXPIRED_HANDLE_QUERY_PARAM, options.expiredHandle);
  }
  if (options.forceCacheBuster) {
    url.searchParams.set(
      CACHE_BUSTER_QUERY_PARAM,
      `${Date.now()}-${Math.random().toString(36).slice(2, 10)}`
    );
  }
}

export interface SyncEngineBuildRequestArgs {
  readonly offset: string;
  readonly handle: string | undefined;
  readonly cursor: string | undefined;
  readonly isLive: boolean;
  readonly isSse: boolean;
  readonly headers: Record<string, string>;
  readonly signal: AbortSignal;
  readonly expiredHandle?: string;
  readonly forceCacheBuster?: boolean;
}

export interface SlipstreamSyncEngineConfig {
  readonly errorPrefix: string;
  readonly initialOffset?: ShapeOffset;
  readonly initialHandle?: string;
  readonly subscribe?: boolean;
  readonly liveSse?: boolean;
  readonly liveRequestTimeoutMs?: number | false;
  readonly backgroundPauseDelayMs?: number | false;
  readonly visibilityTarget?: DocumentVisibilityTarget;
  readonly autoStart?: boolean;
  readonly signal?: AbortSignal;
  readonly headers?: Record<string, ClientHeaderValueProvider>;
  readonly bearerSecret?: string;
  readonly parser?: Record<string, ScalarParserFn>;
  readonly fetchClient?: typeof fetch;
  readonly onError?: ClientErrorHandler;
  readonly canStart?: () => boolean;
  readonly computeCacheKey: () => string;
  readonly buildRequest: (args: SyncEngineBuildRequestArgs) => {
    url: string;
    init: RequestInit;
  };
  readonly onValidatedBatch: (
    messages: ShapeLogMessage[],
    upToDateReached: boolean
  ) => void | Promise<void>;
  readonly onReset: () => void | Promise<void>;
  readonly onErrorStateChange: (err: Error | null, isFatal: boolean) => void;
  readonly onParamsRecovery?: (
    params: Record<string, unknown> | readonly unknown[]
  ) => void;
  readonly onClose?: () => void;
}

export class SlipstreamSyncEngine {
  private readonly cfg: SlipstreamSyncEngineConfig;
  public activeHeaders: Record<string, ClientHeaderValueProvider> | undefined;
  public readonly messageParser: MessageParser;
  public readonly lifecycleAbort = new AbortController();

  public currentOffset: string;
  public currentHandle: string | undefined;
  public currentCursor: string | undefined;
  public currentSchema: ShapeSchema | undefined;
  public lastError: Error | null = null;
  public lastSyncedAtMs: number | undefined = undefined;
  public upToDate = false;
  public paused = false;
  public visibilityPaused = false;
  public closed = false;
  public stoppedOnFatalError = false;

  private externalHoldCount = 0;
  private activeWatchdog: LiveRequestWatchdog | null = null;
  private resumeGateResolve: (() => void) | null = null;
  private loopRunning = false;
  private resetsWithoutProgress = 0;
  private fastAnswersWithoutProgress = 0;
  private sseBlockedUntilMs = 0;
  private silentSsePauseMs = SILENT_SSE_PAUSE_MS;
  private readonly disposeVisibility: () => void;
  private readonly onExternalAbort = () => this.close();

  constructor(cfg: SlipstreamSyncEngineConfig) {
    this.cfg = cfg;
    this.activeHeaders = cfg.headers;
    this.messageParser = new MessageParser(cfg.parser);
    this.currentOffset = cfg.initialOffset ?? "-1";
    this.currentHandle = cfg.initialHandle;
    this.paused = cfg.autoStart === false;

    if (cfg.signal) {
      if (cfg.signal.aborted) {
        this.closed = true;
        this.lifecycleAbort.abort(cfg.signal.reason);
        this.disposeVisibility = () => {};
        return;
      }
      cfg.signal.addEventListener("abort", this.onExternalAbort, { once: true });
    }

    this.disposeVisibility = attachVisibilityPauseController({
      delayMs: cfg.backgroundPauseDelayMs,
      target: cfg.visibilityTarget,
      onPause: () => this.pauseForVisibility(),
      onResume: () => this.resumeFromVisibility(),
    });
  }

  public get isEffectivePaused(): boolean {
    return this.paused || this.visibilityPaused;
  }

  public isHeldOrPaused(): boolean {
    return this.paused || this.visibilityPaused || this.externalHoldCount > 0;
  }

  public ensureStarted(): void {
    if (this.loopRunning || this.closed || this.isHeldOrPaused()) return;
    if (this.cfg.canStart && !this.cfg.canStart()) return;
    this.loopRunning = true;
    void this.runSyncLoop().finally(() => {
      this.loopRunning = false;
    });
  }

  public pause(): void {
    if (this.closed || this.paused) return;
    this.paused = true;
    this.activeWatchdog?.abort();
  }

  public resume(): void {
    if (this.closed) return;
    const wasPaused = this.paused;
    this.paused = false;
    if (!this.isHeldOrPaused()) {
      this.wakeGate();
      if (wasPaused || !this.loopRunning) {
        this.ensureStarted();
      }
    }
  }

  private pauseForVisibility(): void {
    if (this.closed || this.visibilityPaused) return;
    this.visibilityPaused = true;
    this.activeWatchdog?.abort();
  }

  private resumeFromVisibility(): void {
    if (this.closed || !this.visibilityPaused) return;
    this.visibilityPaused = false;
    if (!this.isHeldOrPaused()) {
      this.wakeGate();
      this.ensureStarted();
    }
  }

  public beginHold(): void {
    this.externalHoldCount++;
    this.activeWatchdog?.abort();
  }

  public endHold(): void {
    this.externalHoldCount = Math.max(0, this.externalHoldCount - 1);
    if (this.externalHoldCount === 0 && !this.paused && !this.closed) {
      this.wakeGate();
      this.ensureStarted();
    }
  }

  public close(): void {
    if (this.closed) return;
    this.closed = true;
    this.paused = false;
    this.visibilityPaused = false;
    this.cfg.signal?.removeEventListener("abort", this.onExternalAbort);
    this.disposeVisibility();
    this.activeWatchdog?.abort();
    this.lifecycleAbort.abort();
    this.wakeGate();
    this.cfg.onClose?.();
  }

  public deserializeMessages(
    messages: ShapeLogMessage[],
    explicitSchema?: ShapeSchema
  ): ShapeLogMessage[] {
    const schema = explicitSchema ?? this.currentSchema;
    if (!schema) return messages;
    return messages.map((msg) => {
      if (!isChangeMessage(msg)) return msg;
      const out: ChangeMessage = {
        ...msg,
        value: this.messageParser.transformRow(msg.value, schema),
      };
      if (msg.old_value) {
        out.old_value = this.messageParser.transformRow(msg.old_value, schema);
      }
      return out;
    });
  }

  private wakeGate(): void {
    if (this.resumeGateResolve) {
      const wake = this.resumeGateResolve;
      this.resumeGateResolve = null;
      wake();
    }
  }

  private setError(err: Error | null, isFatal = false): void {
    if (this.lastError === err && !isFatal) return;
    this.lastError = err;
    this.cfg.onErrorStateChange(err, isFatal);
  }

  private async triggerReset(
    cacheKey: string,
    previousHandle: string | undefined,
    nextHandle: string | undefined,
    isAborted: boolean
  ): Promise<void> {
    this.resetPosition(cacheKey, previousHandle, nextHandle, isAborted);
    await this.cfg.onReset();
  }

  public resetPosition(
    cacheKey: string,
    previousHandle: string | undefined,
    nextHandle: string | undefined,
    isAborted: boolean
  ): void {
    if (previousHandle && previousHandle !== nextHandle) {
      expiredHandlesCache.markExpired(cacheKey, previousHandle, isAborted);
    }
    this.currentHandle = nextHandle;
    this.currentOffset = "-1";
    this.currentCursor = undefined;
    this.upToDate = false;
  }

  /**
   * Counts a reset (409, `must-refetch`, stale cached answer) that came before any confirmed answer for
   * the current shape. The first one continues at once (the normal path after a shape is replaced);
   * later ones wait with a growing delay, and past MAX_RESETS_WITHOUT_PROGRESS the client reports
   * ShapeResetLoopError instead of asking again.
   */
  private async noteResetWithoutProgress(lastUrl: string): Promise<void> {
    this.resetsWithoutProgress++;
    if (this.resetsWithoutProgress > MAX_RESETS_WITHOUT_PROGRESS) {
      const resets = this.resetsWithoutProgress;
      this.resetsWithoutProgress = 0;
      throw new ShapeResetLoopError(this.cfg.errorPrefix, resets, lastUrl);
    }
    if (this.resetsWithoutProgress < 2) return;
    const attemptBackoffMs = Math.min(
      RESET_BACKOFF_BASE_MS * 2 ** (this.resetsWithoutProgress - 2),
      RESET_BACKOFF_MAX_MS
    );
    await abortableSleep(
      computeRetryDelayMs({ attemptBackoffMs }),
      this.lifecycleAbort.signal
    );
  }

  /**
   * Counts successful answers that came at once and brought nothing new: a cached live answer, a proxy
   * that closes each stream, a first page that never moves on. After a few in a row the client waits
   * with a growing delay instead of asking again at network speed. A long poll that ran its time, a
   * stream that stayed open, and every page that moves the offset start the count over.
   */
  private async paceFastAnswers(startedAt: number, progressed: boolean): Promise<void> {
    if (progressed || Date.now() - startedAt >= FAST_ANSWER_MS) {
      this.fastAnswersWithoutProgress = 0;
      return;
    }
    this.fastAnswersWithoutProgress++;
    const waits = this.fastAnswersWithoutProgress - MAX_FAST_ANSWERS_WITHOUT_PROGRESS;
    if (waits <= 0) return;
    const attemptBackoffMs = Math.min(
      STUCK_BACKOFF_BASE_MS * 2 ** Math.min(waits - 1, 10),
      STUCK_BACKOFF_MAX_MS
    );
    await abortableSleep(
      computeRetryDelayMs({ attemptBackoffMs }),
      this.lifecycleAbort.signal
    );
  }

  /** A proxy that holds SSE back until it ends delivers nothing, while long polls get through. */
  private noteSilentSse(): void {
    this.sseBlockedUntilMs = Date.now() + this.silentSsePauseMs;
    this.silentSsePauseMs = Math.min(this.silentSsePauseMs * 2, SILENT_SSE_PAUSE_MAX_MS);
  }

  private async waitWhileHeldOrPaused(): Promise<void> {
    while (this.isHeldOrPaused() && !this.closed) {
      await new Promise<void>((resolve) => {
        this.resumeGateResolve = resolve;
      });
    }
  }

  private async runSyncLoop(): Promise<void> {
    const fetchFn = this.cfg.fetchClient ?? fetch;
    const shouldSubscribe = this.cfg.subscribe ?? true;
    let backoffMs = 100;
    let forceLongPollUntilUpToDate = false;
    let forceOneShotCacheBuster = false;

    while (!this.closed && !this.lifecycleAbort.signal.aborted) {
      await this.waitWhileHeldOrPaused();
      if (this.closed || this.lifecycleAbort.signal.aborted) return;

      const isLive =
        this.upToDate &&
        this.currentOffset !== "-1" &&
        this.currentOffset !== "now" &&
        Boolean(this.currentHandle);
      if (isLive && !shouldSubscribe) return;

      const useSse =
        isLive &&
        (this.cfg.liveSse ?? true) &&
        !forceLongPollUntilUpToDate &&
        Date.now() >= this.sseBlockedUntilMs;
      let sseDelivered = false;
      /** An SSE request is out and nothing of its answer has arrived but a success status. */
      let sseSilent = false;
      let startedAt = Date.now();
      const cacheKey = this.cfg.computeCacheKey();

      const watchdog = createLiveRequestWatchdog(
        this.lifecycleAbort.signal,
        isLive
          ? (this.cfg.liveRequestTimeoutMs ?? DEFAULT_LIVE_REQUEST_TIMEOUT_MS)
          : false
      );
      this.activeWatchdog = watchdog;

      try {
        const headers = await resolveHeaderRecord(
          this.activeHeaders,
          this.cfg.bearerSecret
        );
        if (watchdog.isAborted()) continue;

        const isInitialRequest =
          this.currentOffset === "-1" || this.currentOffset === "now";
        // Looked up also when a 409 already named the new handle (issue 302).
        const expiredHandle = isInitialRequest
          ? expiredHandlesCache.get(cacheKey)
          : undefined;
        const useCacheBuster = forceOneShotCacheBuster;
        forceOneShotCacheBuster = false;

        const { url: reqUrl, init } = this.cfg.buildRequest({
          offset: this.currentOffset,
          handle: this.currentHandle,
          cursor: this.currentCursor,
          isLive,
          isSse: useSse,
          headers,
          signal: watchdog.signal,
          expiredHandle,
          forceCacheBuster: useCacheBuster,
        });
        if (watchdog.isAborted()) continue;

        const offsetBefore = this.currentOffset;
        const wasUpToDate = this.upToDate;
        startedAt = Date.now();
        sseSilent = useSse;
        const res = await raceWithWatchdog(fetchFn(reqUrl, init), watchdog);
        if (watchdog.isAborted()) {
          void res.body?.cancel().catch(() => {});
          continue;
        }
        watchdog.rearm();
        if (res.status !== 200) sseSilent = false;

        const respHandle = res.headers.get(SHAPE_HANDLE_HEADER);
        const respCursor = res.headers.get(LIVE_CACHE_BUSTER_HEADER);
        const respNextOffset = res.headers.get(CHUNK_LAST_OFFSET_HEADER);

        if (res.status === 409) {
          void res.body?.cancel().catch(() => {});
          await this.triggerReset(
            cacheKey,
            this.currentHandle,
            respHandle ?? undefined,
            watchdog.isAborted()
          );
          forceLongPollUntilUpToDate = false;
          backoffMs = 100;
          await this.noteResetWithoutProgress(reqUrl);
          continue;
        }

        if (res.status === 204) {
          if (useSse) forceLongPollUntilUpToDate = true;
          this.setError(null);
          backoffMs = 100;
          watchdog.stop();
          await this.paceFastAnswers(startedAt, false);
          continue;
        }

        if (!res.ok) {
          const retryAfterMs = parseRetryAfterMs(
            res.headers.get("retry-after")
          );
          const text = await readResponseTextWithWatchdog(res, watchdog).catch(
            () => res.statusText
          );
          throw new FetchBackoffError(
            `${this.cfg.errorPrefix} HTTP ${res.status}: ${text}`,
            res.status,
            retryAfterMs
          );
        }

        // The answer names the handle this request said was expired: a cache answered with the old
        // shape. Ask again with a cache buster (issue 302).
        if (expiredHandle && respHandle === expiredHandle) {
          void res.body?.cancel().catch(() => {});
          forceOneShotCacheBuster = true;
          await this.noteResetWithoutProgress(reqUrl);
          continue;
        }

        const proposedSchema = readResponseSchema(res) ?? this.currentSchema;
        // A server that ignores live_sse may return a normal JSON batch.
        const contentType = res.headers.get("content-type");
        if (
          useSse &&
          res.body &&
          (!contentType || /^text\/event-stream\b/i.test(contentType))
        ) {
          this.setError(null);
          if (respHandle) this.currentHandle = respHandle;
          if (respCursor) this.currentCursor = respCursor;
          if (proposedSchema) this.currentSchema = proposedSchema;

          let receivedBatch = false;
          let progressed = false;
          let sawMustRefetchInStream = false;
          const sseRes = await consumeSseStreamAtomic({
            body: res.body,
            watchdog,
            initialOffset: this.currentOffset,
            responseHeaderOffset: respNextOffset,
            onBytes: () => {
              sseDelivered = true;
              sseSilent = false;
              this.silentSsePauseMs = SILENT_SSE_PAUSE_MS;
            },
            onMustRefetch: async () => {
              await this.triggerReset(
                cacheKey,
                this.currentHandle,
                undefined,
                watchdog.isAborted()
              );
              forceLongPollUntilUpToDate = false;
              sawMustRefetchInStream = true;
            },
            onUpToDateBatch: async (rawBatch, committedOffset) => {
              receivedBatch = true;
              backoffMs = 100;
              this.resetsWithoutProgress = 0;
              const deserialized = this.deserializeMessages(
                rawBatch,
                this.currentSchema
              );
              this.currentOffset = advanceOffsetMonotonic(
                this.currentOffset,
                committedOffset
              );
              progressed ||=
                this.currentOffset !== offsetBefore && rawBatch.some((msg) => !isControlMessage(msg));
              this.upToDate = true;
              this.lastSyncedAtMs = Date.now();
              await this.cfg.onValidatedBatch(deserialized, true);
              return (
                this.isHeldOrPaused() ||
                this.closed ||
                this.lifecycleAbort.signal.aborted
              );
            },
          });

          // Avoid tight reconnect loops if a proxy immediately closes idle streams.
          const closedEarly =
            sseRes.outcome === "closed" &&
            !receivedBatch &&
            Date.now() - startedAt < SHORT_SSE_MS;
          if (sseRes.hadUnflushedMessages || closedEarly) {
            forceLongPollUntilUpToDate = true;
          }
          if (sawMustRefetchInStream) {
            await this.noteResetWithoutProgress(reqUrl);
          } else if (sseRes.outcome === "closed" && !watchdog.isAborted()) {
            watchdog.stop();
            await this.paceFastAnswers(startedAt, progressed);
          }
          continue;
        }

        let messages: ShapeLogMessage[];
        if (res.headers.get(JSON_BATCH_HEADER) === "lines-v1" && res.body) {
          const page = await readJsonBatches<ShapeLogMessage>(
            res.body, rows => this.deserializeMessages(rows, proposedSchema),
            watchdog.signal, watchdog, this.messageParser.usesDefaultJsonbParser ? proposedSchema : undefined
          );
          if (page.metadata) throw new FetchBackoffError("Expected a JSON array", res.status);
          messages = page.data;
        } else {
          const rawJson = await readResponseJsonWithWatchdog(res, watchdog);
          if (watchdog.isAborted()) continue;
          if (!Array.isArray(rawJson)) {
            throw new FetchBackoffError(
              `${this.cfg.errorPrefix} expected JSON array response body`,
              res.status
            );
          }
          messages = this.deserializeMessages(rawJson, proposedSchema);
        }
        if (watchdog.isAborted()) continue;

        let sawMustRefetch = false;
        let sawUpToDate = res.headers.has(CHUNK_UP_TO_DATE_HEADER);
        for (const msg of messages) {
          if (isControlMessage(msg)) {
            if (msg.headers.control === "must-refetch") {
              sawMustRefetch = true;
              break;
            }
            if (msg.headers.control === "up-to-date") {
              sawUpToDate = true;
            }
          }
        }

        if (sawMustRefetch) {
          await this.triggerReset(
            cacheKey,
            respHandle ?? this.currentHandle,
            undefined,
            watchdog.isAborted()
          );
          forceLongPollUntilUpToDate = false;
          await this.noteResetWithoutProgress(reqUrl);
          continue;
        }

        // A successful answer to a request that named its handle confirms the shape on the server. A
        // first page does not: a cache may hold one of a shape that was replaced since.
        if (!isInitialRequest) this.resetsWithoutProgress = 0;
        this.setError(null);
        backoffMs = 100;
        if (respHandle) this.currentHandle = respHandle;
        if (respCursor) this.currentCursor = respCursor;
        if (proposedSchema) this.currentSchema = proposedSchema;

        for (const msg of messages) {
          if ((isChangeMessage(msg) || isControlMessage(msg)) && msg.offset) {
            this.currentOffset = advanceOffsetMonotonic(
              this.currentOffset,
              msg.offset
            );
          }
        }
        if (respNextOffset) {
          this.currentOffset = advanceOffsetMonotonic(
            this.currentOffset,
            respNextOffset
          );
        }

        if (sawUpToDate) {
          this.upToDate = true;
          this.lastSyncedAtMs = Date.now();
          forceLongPollUntilUpToDate = false;
        }

        await this.cfg.onValidatedBatch(messages, sawUpToDate);

        if (this.upToDate && !shouldSubscribe) {
          return;
        }
        if (!watchdog.isAborted()) {
          // On a live request only rows count: the offset also follows the database's position.
          const progressed =
            (!wasUpToDate && this.upToDate) ||
            (this.currentOffset !== offsetBefore &&
              (!isLive || messages.some((msg) => !isControlMessage(msg))));
          watchdog.stop();
          await this.paceFastAnswers(startedAt, progressed);
        }
      } catch (err) {
        if (
          err &&
          typeof err === "object" &&
          (err as { hadUnflushedSseMessages?: boolean }).hadUnflushedSseMessages
        ) {
          forceLongPollUntilUpToDate = true;
        }
        if (this.closed || this.lifecycleAbort.signal.aborted) return;
        if (
          this.isHeldOrPaused() ||
          watchdog.didTimeout() ||
          watchdog.isAborted()
        ) {
          continue;
        }
        // The request is over: the waits below must not count as its silence.
        watchdog.stop();

        const errorObj = err instanceof Error ? err : new Error(String(err));
        let directive;
        try {
          directive = await this.cfg.onError?.(errorObj);
        } catch {
          directive = undefined;
        }
        if (this.closed || this.lifecycleAbort.signal.aborted) return;

        if (directive && typeof directive === "object") {
          if (directive.headers) {
            this.activeHeaders = mergeHeaderProviders(
              this.activeHeaders,
              directive.headers
            );
          }
          if (directive.params !== undefined) {
            this.cfg.onParamsRecovery?.(directive.params);
          }
        }

        const shouldRetry =
          directive && typeof directive === "object"
            ? (directive.retry ?? true)
            : err instanceof FetchBackoffError
              ? isRetryableHttpStatus(err.status)
              : !(err instanceof ShapeResetLoopError);

        if (!shouldRetry) {
          this.stoppedOnFatalError = true;
        }
        this.setError(errorObj, !shouldRetry);

        if (!shouldRetry) {
          return;
        }

        // A stream that worked for a while and then broke is not a repeated failure.
        if (sseDelivered && Date.now() - startedAt >= SHORT_SSE_MS) backoffMs = 100;
        const retryAfterMs =
          err instanceof FetchBackoffError ? err.retryAfterMs : 0;
        const waitMs = computeRetryDelayMs({
          attemptBackoffMs: backoffMs,
          retryAfterMs,
        });
        await abortableSleep(waitMs, this.lifecycleAbort.signal);
        backoffMs = Math.min(backoffMs * 2, 15_000);
      } finally {
        if (sseSilent && watchdog.didTimeout()) this.noteSilentSse();
        watchdog.stop();
        if (this.activeWatchdog === watchdog) {
          this.activeWatchdog = null;
        }
      }
    }
  }
}
