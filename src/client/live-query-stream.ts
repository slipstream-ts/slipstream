/**
 * `LiveQueryStream` & `LiveQuery` Client SDK for Arbitrary Live SQL (`/v1/query`).
 *
 * Capabilities:
 * - Works seamlessly with `electric-ts` built-in auth (`Authorization: async () => ...`,
 *   `secret`, or named queries `?name=...`) over HTTP `GET`/`POST`, long-polling, and SSE
 * - Atomic body-before-metadata acceptance (`#4844`) & quarantined aborts (`#4115`)
 * - Atomic `up-to-date` SSE transaction batching (`#4836`) & monotonic offset progression (`#4807`)
 * - Byte-level live long-poll & SSE silence watchdog (`liveRequestTimeoutMs`, `#4840`)
 * - `Retry-After` + bounded positive jitter (`#4823`), smart `429`/`4xx` handling & `onError` recovery (`#4845`)
 * - CDN `409 must-refetch` `expired_handle` cache-busting (`#4799`, `#4827`, `#4869`)
 * - Serialized single-loop `pause()` / `resume()` & delayed tab-visibility pausing (`#3762`, `#4871`)
 */

import {
  CHUNK_LAST_OFFSET_HEADER,
  CHUNK_UP_TO_DATE_HEADER,
  LIVE_CACHE_BUSTER_HEADER,
  SHAPE_HANDLE_HEADER,
  SHAPE_SCHEMA_HEADER,
} from "../http/headers.ts";
import { MessageParser, type ScalarParserFn } from "../pg/oids.ts";
import {
  isChangeMessage,
  isControlMessage,
  type ChangeMessage,
  type RowData,
  type ShapeLogMessage,
  type ShapeOffset,
  type ShapeSchema,
} from "../types.ts";
import {
  abortableSleep,
  advanceOffsetMonotonic,
  attachVisibilityPauseController,
  CACHE_BUSTER_QUERY_PARAM,
  computeCanonicalShapeCacheKey,
  computeRetryDelayMs,
  consumeSseStreamAtomic,
  createLiveRequestWatchdog,
  DEFAULT_LIVE_REQUEST_TIMEOUT_MS,
  EXPIRED_HANDLE_QUERY_PARAM,
  expiredHandlesCache,
  FetchBackoffError,
  isRetryableHttpStatus,
  mergeHeaderProviders,
  parseRetryAfterMs,
  raceWithWatchdog,
  readResponseJsonWithWatchdog,
  readResponseTextWithWatchdog,
  resolveClientUrl,
  resolveHeaderRecord,
  type ClientErrorHandler,
  type ClientHeaderValueProvider,
  type DocumentVisibilityTarget,
  type LiveRequestWatchdog,
} from "./transport.ts";

export type HeaderValueProvider = ClientHeaderValueProvider;

export interface LiveQueryStreamOptions {
  /** URL of the `/v1/query` endpoint (supports full URLs and browser-relative paths like `"/v1/query"`). */
  url: string;
  /** SQL `SELECT` query (optional if `name` is resolved by server `authorizeQuery` / `electric.auth.ts`). */
  sql?: string;
  /** Optional named query resolved by server `authorizeQuery` / `electric.auth.ts`. */
  name?: string;
  /** Positional `$1..$N` parameters (`[v1, v2]` or `{ "1": v1 }`). */
  params?: readonly unknown[] | Record<string, unknown>;
  offset?: ShapeOffset;
  handle?: string;
  subscribe?: boolean;
  liveSse?: boolean;
  /** HTTP request method (`"GET"` default for CDN/browser HTTP caching; `"POST"` for large SQL queries). */
  method?: "GET" | "POST";
  secret?: string;
  headers?: Record<string, HeaderValueProvider>;
  /** Optional custom column parsers keyed by Postgres type name (e.g. `{ timestamptz: (v) => new Date(v) }`). */
  parser?: Record<string, ScalarParserFn>;
  /** Silence watchdog timeout (ms) for live long-poll & SSE requests (`default: 45_000`; `false` disables). */
  liveRequestTimeoutMs?: number | false;
  /**
   * Optional delay (ms) before automatically pausing live sync when the browser tab becomes hidden
   * (`default: false`; set `0` to pause immediately or e.g. `60_000` for a 1-minute grace window).
   */
  backgroundPauseDelayMs?: number | false;
  /** Optional custom visibility event target (defaults to `globalThis.document` in browsers). */
  visibilityTarget?: DocumentVisibilityTarget;
  /** Start syncing immediately on construction (`default: true`). */
  autoStart?: boolean;
  signal?: AbortSignal;
  fetchClient?: typeof fetch;
  onError?: ClientErrorHandler;
}

export type LiveQuerySubscriber<T extends RowData = RowData> = (
  rows: T[],
  messages: ShapeLogMessage[]
) => void | Promise<void>;

function serializeBigIntSafe(value: unknown): string {
  return JSON.stringify(value, (_k, v) =>
    typeof v === "bigint" ? v.toString(10) : v
  );
}

export class LiveQueryStream<T extends RowData = RowData> {
  private readonly options: LiveQueryStreamOptions;
  private activeHeaders: Record<string, HeaderValueProvider> | undefined;
  private activeParams: readonly unknown[] | Record<string, unknown> | undefined;
  private readonly messageParser: MessageParser;
  private readonly subscribers = new Set<LiveQuerySubscriber<T>>();
  private readonly stateListeners = new Set<() => void>();
  private readonly rowsByKey = new Map<string, { row: T; rank?: number }>();

  private currentOffset: string;
  private currentHandle: string | undefined;
  private currentCursor: string | undefined;
  private currentSchema: ShapeSchema | undefined;
  private lastError: Error | null = null;
  private lastSyncedAtMs: number | undefined = undefined;
  private upToDate = false;
  private paused = false;
  private closed = false;

  private readonly lifecycleAbort = new AbortController();
  private activeWatchdog: LiveRequestWatchdog | null = null;
  private resumeGateResolve: (() => void) | null = null;
  private loopRunning = false;
  private stoppedOnFatalError = false;
  private readonly disposeVisibility: () => void;
  private upToDateWaiters: Array<{
    resolve: () => void;
    reject: (err: Error) => void;
  }> = [];

  constructor(options: LiveQueryStreamOptions) {
    this.options = options;
    this.activeHeaders = options.headers;
    this.activeParams = options.params;
    this.messageParser = new MessageParser(options.parser);
    this.currentOffset = options.offset ?? "-1";
    this.currentHandle = options.handle;
    this.paused = options.autoStart === false;

    if (options.signal) {
      if (options.signal.aborted) {
        this.closed = true;
        this.lifecycleAbort.abort(options.signal.reason);
      } else {
        options.signal.addEventListener("abort", () => this.close(), {
          once: true,
        });
      }
    }

    this.disposeVisibility = attachVisibilityPauseController({
      delayMs: options.backgroundPauseDelayMs,
      target: options.visibilityTarget,
      onPause: () => this.pause(),
      onResume: () => this.resume(),
    });

    if (!this.closed && !this.paused) {
      this.ensureLoopStarted();
    }
  }

  public get handle(): string | undefined {
    return this.currentHandle;
  }

  public get offset(): string {
    return this.currentOffset;
  }

  public get isUpToDate(): boolean {
    return this.upToDate;
  }

  public get schema(): ShapeSchema | undefined {
    return this.currentSchema;
  }

  public get error(): Error | null {
    return this.lastError;
  }

  public get isError(): boolean {
    return this.lastError !== null;
  }

  public get lastSyncedAt(): number | undefined {
    return this.lastSyncedAtMs;
  }

  public get isPaused(): boolean {
    return this.paused;
  }

  public onStateChange(listener: () => void): () => void {
    this.stateListeners.add(listener);
    return () => {
      this.stateListeners.delete(listener);
    };
  }

  /**
   * Returns the current materialized query result array, ordered by `ORDER BY`
   * rank when the SQL query includes `ORDER BY`.
   */
  public get rows(): T[] {
    const entries = [...this.rowsByKey.entries()];
    const hasRanks = entries.some(([, v]) => v.rank !== undefined);
    if (hasRanks) {
      entries.sort((a, b) => {
        const ra = a[1].rank ?? Number.MAX_SAFE_INTEGER;
        const rb = b[1].rank ?? Number.MAX_SAFE_INTEGER;
        if (ra !== rb) return ra - rb;
        return a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0;
      });
    }
    return entries.map(([, v]) => v.row);
  }

  public subscribe(cb: LiveQuerySubscriber<T>): () => void {
    this.subscribers.add(cb);
    if (!this.closed && !this.paused) {
      this.ensureLoopStarted();
    }
    return () => {
      this.subscribers.delete(cb);
    };
  }

  public async waitForUpToDate(): Promise<T[]> {
    if (this.upToDate) return this.rows;
    if (this.stoppedOnFatalError && this.lastError) {
      throw this.lastError;
    }
    if (this.closed) {
      throw new Error("LiveQuery closed before reaching up-to-date");
    }
    await new Promise<void>((resolve, reject) => {
      this.upToDateWaiters.push({ resolve, reject });
    });
    return this.rows;
  }

  /**
   * Pauses in-flight live polling/SSE without discarding materialized rows or offset state.
   * Serialized with `resume()` so rapid pause/resume cycles never spawn concurrent loops (#4871).
   */
  public pause(): void {
    if (this.closed || this.paused) return;
    this.paused = true;
    this.activeWatchdog?.abort();
  }

  /**
   * Resumes a paused stream from its current `offset` and `handle`.
   */
  public resume(): void {
    if (this.closed) return;
    const wasPaused = this.paused;
    this.paused = false;
    if (this.resumeGateResolve) {
      const wake = this.resumeGateResolve;
      this.resumeGateResolve = null;
      wake();
    } else if (wasPaused || !this.loopRunning) {
      this.ensureLoopStarted();
    }
  }

  public close(): void {
    if (this.closed) return;
    this.closed = true;
    this.paused = false;
    this.disposeVisibility();
    this.activeWatchdog?.abort();
    this.lifecycleAbort.abort();
    if (this.resumeGateResolve) {
      const wake = this.resumeGateResolve;
      this.resumeGateResolve = null;
      wake();
    }
    const closeErr = new Error("LiveQuery closed before reaching up-to-date");
    for (const w of this.upToDateWaiters.splice(0)) {
      if (this.upToDate) {
        w.resolve();
      } else {
        w.reject(closeErr);
      }
    }
  }

  private ensureLoopStarted(): void {
    if (this.loopRunning || this.closed) return;
    this.loopRunning = true;
    void this.runSyncLoop().finally(() => {
      this.loopRunning = false;
    });
  }

  private computeCacheKey(): string {
    const u = resolveClientUrl(this.options.url);
    const identity = serializeBigIntSafe({
      sql: this.options.sql ?? null,
      name: this.options.name ?? null,
      params: this.activeParams ?? null,
    });
    return computeCanonicalShapeCacheKey(u, identity);
  }

  private buildRequest(options: {
    isLive: boolean;
    isSse: boolean;
    headers: Record<string, string>;
    signal: AbortSignal;
    expiredHandle?: string;
    forceCacheBuster?: boolean;
  }): { url: string; init: RequestInit } {
    const method = (this.options.method ?? "GET").toUpperCase();
    const u = resolveClientUrl(this.options.url);

    if (
      options.expiredHandle &&
      !this.currentHandle &&
      (this.currentOffset === "-1" || this.currentOffset === "now")
    ) {
      u.searchParams.set(EXPIRED_HANDLE_QUERY_PARAM, options.expiredHandle);
    }
    if (options.forceCacheBuster) {
      u.searchParams.set(
        CACHE_BUSTER_QUERY_PARAM,
        `${Date.now()}-${Math.random().toString(36).slice(2, 10)}`
      );
    }

    if (method === "POST" && !options.isSse) {
      u.searchParams.set("offset", this.currentOffset);
      if (
        this.currentHandle &&
        this.currentOffset !== "-1" &&
        this.currentOffset !== "now"
      ) {
        u.searchParams.set("handle", this.currentHandle);
      }
      if (options.isLive) {
        u.searchParams.set("live", "true");
        if (this.currentCursor) {
          u.searchParams.set("cursor", this.currentCursor);
        }
      }
      const postHeaders: Record<string, string> = {
        "content-type": "application/json",
        ...options.headers,
      };
      const bodyPayload: Record<string, unknown> = {
        offset: this.currentOffset,
        ...(this.options.sql ? { sql: this.options.sql } : {}),
        ...(this.options.name ? { name: this.options.name } : {}),
        ...(this.activeParams !== undefined ? { params: this.activeParams } : {}),
        ...(this.currentHandle &&
        this.currentOffset !== "-1" &&
        this.currentOffset !== "now"
          ? { handle: this.currentHandle }
          : {}),
        ...(options.isLive ? { live: true } : {}),
      };
      return {
        url: u.toString(),
        init: {
          method: "POST",
          headers: postHeaders,
          body: serializeBigIntSafe(bodyPayload),
          signal: options.signal,
        },
      };
    }

    if (this.options.sql) u.searchParams.set("sql", this.options.sql);
    if (this.options.name) u.searchParams.set("name", this.options.name);
    if (this.activeParams !== undefined) {
      u.searchParams.set("params", serializeBigIntSafe(this.activeParams));
    }
    u.searchParams.set("offset", this.currentOffset);
    if (
      this.currentHandle &&
      this.currentOffset !== "-1" &&
      this.currentOffset !== "now"
    ) {
      u.searchParams.set("handle", this.currentHandle);
    }
    if (options.isLive) {
      u.searchParams.set("live", "true");
      if (this.currentCursor) {
        u.searchParams.set("cursor", this.currentCursor);
      }
      if (options.isSse) {
        u.searchParams.set("live_sse", "true");
      }
    }
    return {
      url: u.toString(),
      init: {
        method: "GET",
        headers: options.headers,
        signal: options.signal,
      },
    };
  }

  private deserializeMessages(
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

  private notifyStateListeners(): void {
    for (const l of this.stateListeners) {
      l();
    }
  }

  private resetForMustRefetch(
    cacheKey: string,
    previousHandle: string | undefined,
    nextHandle: string | undefined,
    isAborted: boolean
  ): void {
    if (previousHandle && previousHandle !== nextHandle) {
      expiredHandlesCache.markExpired(cacheKey, previousHandle, isAborted);
    }
    this.rowsByKey.clear();
    this.currentHandle = nextHandle;
    this.currentOffset = "-1";
    this.currentCursor = undefined;
    this.upToDate = false;
    this.notifyStateListeners();
  }

  private applyValidatedBatch(
    messages: ShapeLogMessage[],
    headerUpToDate: boolean,
    headerNextOffset: string | null
  ): boolean {
    let sawMustRefetch = false;
    let sawUpToDate = headerUpToDate;

    for (const msg of messages) {
      if (isControlMessage(msg)) {
        if (msg.headers.control === "must-refetch") {
          sawMustRefetch = true;
          break;
        }
        if (msg.headers.control === "up-to-date") {
          sawUpToDate = true;
        }
        if (msg.offset) {
          this.currentOffset = advanceOffsetMonotonic(
            this.currentOffset,
            msg.offset
          );
        }
        continue;
      }

      if (isChangeMessage(msg)) {
        const op = msg.headers.operation;
        const rank = msg.headers.op_position;
        if (op === "delete") {
          this.rowsByKey.delete(msg.key);
        } else if (op === "insert") {
          this.rowsByKey.set(msg.key, { row: msg.value as T, rank });
        } else if (op === "update") {
          const prev = this.rowsByKey.get(msg.key);
          const merged = prev
            ? ({ ...prev.row, ...msg.value } as T)
            : (msg.value as T);
          this.rowsByKey.set(msg.key, {
            row: merged,
            rank: rank ?? prev?.rank,
          });
        }
        if (msg.offset) {
          this.currentOffset = advanceOffsetMonotonic(
            this.currentOffset,
            msg.offset
          );
        }
      }
    }

    if (sawMustRefetch) {
      return true;
    }

    if (headerNextOffset) {
      this.currentOffset = advanceOffsetMonotonic(
        this.currentOffset,
        headerNextOffset
      );
    }

    if (sawUpToDate) {
      this.upToDate = true;
      this.lastSyncedAtMs = Date.now();
      for (const w of this.upToDateWaiters.splice(0)) {
        w.resolve();
      }
    }

    if (messages.length > 0) {
      const snap = this.rows;
      for (const sub of this.subscribers) {
        void sub(snap, messages);
      }
    }
    this.notifyStateListeners();
    return false;
  }

  private async waitWhilePaused(): Promise<void> {
    while (this.paused && !this.closed) {
      await new Promise<void>((resolve) => {
        this.resumeGateResolve = resolve;
      });
    }
  }

  private async runSyncLoop(): Promise<void> {
    const fetchFn = this.options.fetchClient ?? fetch;
    const shouldSubscribe = this.options.subscribe ?? true;
    let backoffMs = 100;
    let forceLongPollUntilUpToDate = false;
    let forceOneShotCacheBuster = false;

    while (!this.closed) {
      await this.waitWhilePaused();
      if (this.closed) break;

      const cacheKey = this.computeCacheKey();
      const isLive =
        this.upToDate &&
        shouldSubscribe &&
        this.currentOffset !== "-1" &&
        this.currentOffset !== "now" &&
        Boolean(this.currentHandle);
      const useSse =
        isLive &&
        Boolean(this.options.liveSse) &&
        !forceLongPollUntilUpToDate;

      const watchdog = createLiveRequestWatchdog(
        this.lifecycleAbort.signal,
        isLive
          ? (this.options.liveRequestTimeoutMs ??
              DEFAULT_LIVE_REQUEST_TIMEOUT_MS)
          : false
      );
      this.activeWatchdog = watchdog;

      try {
        const headers = await resolveHeaderRecord(
          this.activeHeaders,
          this.options.secret
        );
        if (watchdog.isAborted()) continue;

        const expiredHandle =
          !this.currentHandle &&
          (this.currentOffset === "-1" || this.currentOffset === "now")
            ? expiredHandlesCache.get(cacheKey)
            : undefined;
        const useCacheBuster = forceOneShotCacheBuster;
        forceOneShotCacheBuster = false;

        const { url: reqUrl, init } = this.buildRequest({
          isLive,
          isSse: useSse,
          headers,
          signal: watchdog.signal,
          expiredHandle,
          forceCacheBuster: useCacheBuster,
        });

        const res = await raceWithWatchdog(fetchFn(reqUrl, init), watchdog);
        if (watchdog.isAborted()) {
          await res.body?.cancel().catch(() => {});
          continue;
        }
        watchdog.rearm();

        const respHandle = res.headers.get(SHAPE_HANDLE_HEADER);
        const respCursor = res.headers.get(LIVE_CACHE_BUSTER_HEADER);
        const respSchemaRaw = res.headers.get(SHAPE_SCHEMA_HEADER);
        const respNextOffset = res.headers.get(CHUNK_LAST_OFFSET_HEADER);

        if (res.status === 409) {
          await res.body?.cancel().catch(() => {});
          this.resetForMustRefetch(
            cacheKey,
            this.currentHandle,
            respHandle ?? undefined,
            watchdog.isAborted()
          );
          forceLongPollUntilUpToDate = false;
          backoffMs = 100;
          continue;
        }

        if (res.status === 204) {
          if (this.lastError !== null) {
            this.lastError = null;
            this.notifyStateListeners();
          }
          backoffMs = 100;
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
            `LiveQuery HTTP ${res.status}: ${text}`,
            res.status,
            retryAfterMs
          );
        }

        // If a CDN served a cached `offset=-1` response carrying a handle we already know expired,
        // discard it and retry immediately with a one-shot cache-buster (#4869).
        if (
          !this.currentHandle &&
          expiredHandle &&
          respHandle === expiredHandle
        ) {
          await res.body?.cancel().catch(() => {});
          forceOneShotCacheBuster = true;
          continue;
        }

        if (useSse && res.body) {
          const proposedSchema = respSchemaRaw
            ? (JSON.parse(respSchemaRaw) as ShapeSchema)
            : this.currentSchema;
          if (this.lastError !== null) {
            this.lastError = null;
            this.notifyStateListeners();
          }
          backoffMs = 100;
          if (respHandle) this.currentHandle = respHandle;
          if (respCursor) this.currentCursor = respCursor;
          if (proposedSchema) this.currentSchema = proposedSchema;

          const sseRes = await consumeSseStreamAtomic({
            body: res.body,
            watchdog,
            initialOffset: this.currentOffset,
            responseHeaderOffset: respNextOffset,
            onMustRefetch: () => {
              this.resetForMustRefetch(
                cacheKey,
                this.currentHandle,
                undefined,
                watchdog.isAborted()
              );
              forceLongPollUntilUpToDate = false;
            },
            onUpToDateBatch: (rawBatch, committedOffset) => {
              const deserialized = this.deserializeMessages(
                rawBatch,
                this.currentSchema
              );
              this.applyValidatedBatch(deserialized, true, committedOffset);
              return this.paused || this.closed;
            },
          });

          if (sseRes.hadUnflushedMessages) {
            // SSE closed or timed out before `up-to-date` (#4836): catch up via HTTP long-poll first!
            forceLongPollUntilUpToDate = true;
          }
          continue;
        }

        // HTTP / Long-Poll: Read body incrementally (rearming watchdog on each byte chunk) and
        // validate JSON array body & schema BEFORE adopting response metadata (#4844)!
        const rawJson = await readResponseJsonWithWatchdog(res, watchdog);
        if (watchdog.isAborted()) continue;
        if (!Array.isArray(rawJson)) {
          throw new FetchBackoffError(
            "LiveQuery expected JSON array response body",
            res.status
          );
        }
        const proposedSchema = respSchemaRaw
          ? (JSON.parse(respSchemaRaw) as ShapeSchema)
          : this.currentSchema;
        const messages = this.deserializeMessages(
          rawJson as ShapeLogMessage[],
          proposedSchema
        );
        if (watchdog.isAborted()) continue;

        if (this.lastError !== null) {
          this.lastError = null;
        }
        backoffMs = 100;

        const prevHandle = this.currentHandle;
        if (respHandle) this.currentHandle = respHandle;
        if (respCursor) this.currentCursor = respCursor;
        if (proposedSchema) this.currentSchema = proposedSchema;

        const headerUpToDate = res.headers.has(CHUNK_UP_TO_DATE_HEADER);
        const sawReset = this.applyValidatedBatch(
          messages,
          headerUpToDate,
          respNextOffset
        );
        if (sawReset) {
          this.resetForMustRefetch(
            cacheKey,
            respHandle ?? prevHandle,
            undefined,
            watchdog.isAborted()
          );
          forceLongPollUntilUpToDate = false;
          continue;
        }

        if (this.upToDate) {
          forceLongPollUntilUpToDate = false;
          if (!shouldSubscribe) {
            break;
          }
        }
      } catch (err) {
        if (
          err &&
          typeof err === "object" &&
          (err as { hadUnflushedSseMessages?: boolean }).hadUnflushedSseMessages
        ) {
          forceLongPollUntilUpToDate = true;
        }
        if (this.closed || this.lifecycleAbort.signal.aborted) break;
        if (this.paused || watchdog.didTimeout() || watchdog.isAborted()) {
          continue;
        }

        const errorObj = err instanceof Error ? err : new Error(String(err));
        this.lastError = errorObj;

        let directive;
        try {
          directive = await this.options.onError?.(errorObj);
        } catch {
          directive = undefined;
        }
        if (this.closed || this.lifecycleAbort.signal.aborted) break;

        if (directive && typeof directive === "object") {
          if (directive.headers) {
            this.activeHeaders = mergeHeaderProviders(
              this.activeHeaders,
              directive.headers
            );
          }
          if (directive.params !== undefined) {
            this.activeParams = directive.params;
          }
        }

        const shouldRetry =
          directive && typeof directive === "object"
            ? (directive.retry ?? true)
            : err instanceof FetchBackoffError
              ? isRetryableHttpStatus(err.status)
              : true;

        this.notifyStateListeners();

        if (!shouldRetry) {
          this.stoppedOnFatalError = true;
          for (const w of this.upToDateWaiters.splice(0)) {
            w.reject(errorObj);
          }
          break;
        }

        const retryAfterMs =
          err instanceof FetchBackoffError ? err.retryAfterMs : 0;
        const waitMs = computeRetryDelayMs({
          attemptBackoffMs: backoffMs,
          retryAfterMs,
        });
        await abortableSleep(waitMs, this.lifecycleAbort.signal);
        backoffMs = Math.min(backoffMs * 2, 15_000);
      } finally {
        watchdog.stop();
        if (this.activeWatchdog === watchdog) {
          this.activeWatchdog = null;
        }
      }
    }
  }
}

export interface LiveQuerySnapshot<T extends RowData = RowData> {
  readonly rows: T[];
  readonly isLoading: boolean;
  readonly isUpToDate: boolean;
  readonly isError: boolean;
  readonly error: Error | null;
  readonly lastSyncedAt: number | undefined;
  readonly handle: string | undefined;
  readonly offset: string;
  readonly schema: ShapeSchema | undefined;
}

/**
 * High-level reactive `LiveQuery<T>` store wrapping `LiveQueryStream<T>`.
 * Compatible directly with React 18/19 `useSyncExternalStore(query.subscribeStore, query.getSnapshot)`,
 * Svelte readable stores, Vue/Solid effects, and vanilla JS apps.
 */
export class LiveQuery<T extends RowData = RowData> {
  public readonly stream: LiveQueryStream<T>;
  private cachedSnapshot: LiveQuerySnapshot<T>;
  private readonly storeListeners = new Set<() => void>();
  private readonly unsubState: () => void;

  constructor(streamOrOptions: LiveQueryStream<T> | LiveQueryStreamOptions) {
    this.stream =
      streamOrOptions instanceof LiveQueryStream
        ? streamOrOptions
        : new LiveQueryStream<T>(streamOrOptions);
    this.cachedSnapshot = this.computeSnapshot();
    this.unsubState = this.stream.onStateChange(() => {
      this.cachedSnapshot = this.computeSnapshot();
      for (const listener of this.storeListeners) {
        listener();
      }
    });
  }

  public get rows(): T[] {
    return this.cachedSnapshot.rows;
  }

  public get isLoading(): boolean {
    return this.cachedSnapshot.isLoading;
  }

  public get isUpToDate(): boolean {
    return this.cachedSnapshot.isUpToDate;
  }

  public get isError(): boolean {
    return this.cachedSnapshot.isError;
  }

  public get error(): Error | null {
    return this.cachedSnapshot.error;
  }

  public get lastSyncedAt(): number | undefined {
    return this.cachedSnapshot.lastSyncedAt;
  }

  public get handle(): string | undefined {
    return this.cachedSnapshot.handle;
  }

  public get offset(): string {
    return this.cachedSnapshot.offset;
  }

  public get schema(): ShapeSchema | undefined {
    return this.cachedSnapshot.schema;
  }

  /** Referentially stable snapshot for `React.useSyncExternalStore`. */
  public readonly getSnapshot = (): LiveQuerySnapshot<T> => {
    return this.cachedSnapshot;
  };

  /** `useSyncExternalStore`-compatible change subscription (`() => unsubscribe`). */
  public readonly subscribeStore = (onStoreChange: () => void): (() => void) => {
    this.storeListeners.add(onStoreChange);
    return () => {
      this.storeListeners.delete(onStoreChange);
    };
  };

  /** Value-passing subscription compatible with Svelte's store contract & vanilla callbacks. */
  public subscribe(
    callback: (snapshot: LiveQuerySnapshot<T>) => void
  ): () => void {
    callback(this.cachedSnapshot);
    return this.subscribeStore(() => {
      callback(this.cachedSnapshot);
    });
  }

  public waitForUpToDate(): Promise<T[]> {
    return this.stream.waitForUpToDate();
  }

  public pause(): void {
    this.stream.pause();
  }

  public resume(): void {
    this.stream.resume();
  }

  public close(): void {
    this.unsubState();
    this.storeListeners.clear();
    this.stream.close();
  }

  private computeSnapshot(): LiveQuerySnapshot<T> {
    const isUpToDate = this.stream.isUpToDate;
    const error = this.stream.error;
    return {
      rows: this.stream.rows,
      isLoading: !isUpToDate && error === null,
      isUpToDate,
      isError: error !== null,
      error,
      lastSyncedAt: this.stream.lastSyncedAt,
      handle: this.stream.handle,
      offset: this.stream.offset,
      schema: this.stream.schema,
    };
  }
}

export function createLiveQuery<T extends RowData = RowData>(
  options: LiveQueryStreamOptions
): LiveQuery<T> {
  return new LiveQuery<T>(options);
}
