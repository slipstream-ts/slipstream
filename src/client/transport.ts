/**
 * Shared Zero-Dependency Browser-Safe Client Transport Core (`electric-ts/client`).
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

import { compareOffsets, parseConcreteOffset } from "../offset.ts";
import {
  isChangeMessage,
  isControlMessage,
  isEventMessage,
  type ShapeLogMessage,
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

const EXPIRED_HANDLES_STORAGE_KEY = "electric_expired_handles_v1";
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

export class LiveRequestWatchdogTimeoutError extends Error {
  constructor(timeoutMs: number) {
    super(`Electric live request timed out after ${timeoutMs}ms of silence`);
    this.name = "LiveRequestWatchdogTimeoutError";
  }
}

/**
 * Resolves relative URLs (e.g. `"/v1/query"` or `"/api/electric/v1/shape"`) safely in browsers,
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
    if (typeof timer === "object" && timer !== null && "unref" in timer) {
      (timer as { unref?: () => void }).unref?.();
    }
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
  if (
    !candidateOffset ||
    candidateOffset === "-1" ||
    candidateOffset === "now"
  ) {
    return currentOffset;
  }
  if (parseConcreteOffset(candidateOffset) === null) {
    return currentOffset;
  }
  if (currentOffset === "-1" || currentOffset === "now") {
    return candidateOffset;
  }
  if (parseConcreteOffset(currentOffset) === null) {
    return candidateOffset;
  }
  return compareOffsets(candidateOffset, currentOffset) > 0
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
    if (!TRANSIENT_PROTOCOL_PARAMS.has(key)) {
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
  return `${url.origin}${url.pathname}?${query}${extraIdentity ? `#${extraIdentity}` : ""}`;
}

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
        for (const [k, v] of Object.entries(parsed as Record<string, unknown>)) {
          if (typeof v === "string" && v.length > 0) {
            this.entries.set(k, v);
          }
        }
        this.trimToCap();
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

/**
 * Reads an HTTP `Response` body incrementally while rearming `watchdog` on every arriving
 * byte chunk so slow/large responses that are actively streaming bytes never spuriously
 * trigger the silence watchdog, while genuinely stalled connections abort promptly.
 */
export async function readResponseTextWithWatchdog(
  res: Response,
  watchdog: LiveRequestWatchdog
): Promise<string> {
  if (!res.body) {
    const text = await raceWithWatchdog(res.text(), watchdog);
    watchdog.rearm();
    return text;
  }
  const reader = res.body.getReader();
  const decoder = new TextDecoder("utf-8");
  const chunks: string[] = [];
  try {
    while (true) {
      let readRes: ReadableStreamReadResult<Uint8Array>;
      try {
        readRes = await raceWithWatchdog(reader.read(), watchdog);
      } catch (err) {
        await reader.cancel().catch(() => {});
        throw err;
      }
      if (readRes.done) {
        const tail = decoder.decode();
        if (tail) chunks.push(tail);
        return chunks.join("");
      }
      watchdog.rearm();
      if (readRes.value && readRes.value.byteLength > 0) {
        chunks.push(decoder.decode(readRes.value, { stream: true }));
      }
    }
  } finally {
    try {
      reader.releaseLock();
    } catch {
      // Ignore lock release errors
    }
  }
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
  const reader = options.body.getReader();
  const decoder = new TextDecoder("utf-8");
  let buffer = "";
  let trailingCr = false;

  let committedOffset = options.initialOffset;
  let stagedOffset = advanceOffsetMonotonic(
    committedOffset,
    options.responseHeaderOffset
  );
  const pendingMessages: ShapeLogMessage[] = [];

  const appendDecodedChunk = (chunk: string) => {
    let text = chunk;
    if (trailingCr) {
      trailingCr = false;
      if (text.startsWith("\n")) {
        text = text.slice(1);
      }
    }
    if (text.endsWith("\r")) {
      trailingCr = true;
      text = text.slice(0, -1) + "\n";
    }
    buffer += text.replace(/\r\n/g, "\n").replace(/\r/g, "\n");
  };

  try {
    while (!options.watchdog.isAborted()) {
      let readRes: ReadableStreamReadResult<Uint8Array>;
      try {
        readRes = await raceWithWatchdog(reader.read(), options.watchdog);
      } catch (err) {
        if (options.watchdog.didTimeout()) {
          await reader.cancel().catch(() => {});
          return {
            outcome: "timed-out",
            hadUnflushedMessages: pendingMessages.length > 0,
          };
        }
        if (options.watchdog.isAborted()) {
          await reader.cancel().catch(() => {});
          return {
            outcome: "aborted",
            hadUnflushedMessages: pendingMessages.length > 0,
          };
        }
        throw err;
      }

      if (options.watchdog.isAborted()) {
        await reader.cancel().catch(() => {});
        return {
          outcome: options.watchdog.didTimeout() ? "timed-out" : "aborted",
          hadUnflushedMessages: pendingMessages.length > 0,
        };
      }

      if (readRes.done) {
        break;
      }

      // Rearm silence watchdog on EVERY byte chunk — including `: keep-alive` comments (#4840)!
      options.watchdog.rearm();
      appendDecodedChunk(decoder.decode(readRes.value, { stream: true }));

      let boundary = buffer.indexOf("\n\n");
      while (boundary !== -1) {
        const eventBlock = buffer.slice(0, boundary);
        buffer = buffer.slice(boundary + 2);
        boundary = buffer.indexOf("\n\n");

        const dataLines: string[] = [];
        const lines = eventBlock.split("\n");
        for (let i = 0; i < lines.length; i++) {
          const line = lines[i]!;
          if (line.length === 0 || line.startsWith(":")) continue;
          if (line.startsWith("data:")) {
            const after = line.slice(5);
            dataLines.push(after.startsWith(" ") ? after.slice(1) : after);
          }
        }
        if (dataLines.length === 0) continue;

        let parsed: ShapeLogMessage | ShapeLogMessage[];
        try {
          parsed = JSON.parse(dataLines.join("\n")) as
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
            await reader.cancel().catch(() => {});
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
            const batch = pendingMessages.splice(0);
            committedOffset = stagedOffset;
            const shouldStop = await options.onUpToDateBatch(
              batch,
              committedOffset
            );
            if (shouldStop === true) {
              await reader.cancel().catch(() => {});
              return { outcome: "closed", hadUnflushedMessages: false };
            }
          }
        }
      }
    }

    return {
      outcome: "closed",
      hadUnflushedMessages: pendingMessages.length > 0,
    };
  } finally {
    try {
      reader.releaseLock();
    } catch {
      // Ignore if lock already released
    }
  }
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
