/**
 * `@electric-sql/client`-compatible `ShapeStream` and `Shape` client SDK in TypeScript.
 *
 * Implements:
 * - Initial snapshot sync (`offset=-1`) & pagination across byte-sized chunks
 * - Browser-relative URLs (`"/v1/shape"`, `#3694`)
 * - `electric-schema` column metadata parsing (`int2`, `int4`, `int8`, `float8`, `bool`, `jsonb`, arrays)
 * - Live HTTP long-polling (`live=true` + `electric-cursor`) & Live SSE (`liveSse: true`)
 * - Atomic body-before-metadata acceptance (`#4844`) & quarantined aborts (`#4115`)
 * - Atomic `up-to-date` SSE transaction batching (`#4836`) & monotonic offset progression (`#4807`)
 * - Byte-level live long-poll & SSE silence watchdog (`liveRequestTimeoutMs`, `#4840`)
 * - `Retry-After` + bounded positive jitter (`#4823`), smart `429`/`4xx` handling & `onError` recovery (`#4845`)
 * - CDN `409 must-refetch` `expired_handle` cache-busting (`#4799`, `#4827`, `#4869`)
 * - Structured Subset Snapshots (`fetchSnapshot` / `requestSnapshot`) with stream abort (`#4831`)
 *   and live stream offset preservation (`#4819`, `#4850`, `#4867`)
 * - Subquery `tags` / `removed_tags` / `event: "move-out"` materialization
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
  isEventMessage,
  type ChangeMessage,
  type MovePattern,
  type MoveTag,
  type ReplicaMode,
  type RowData,
  type ShapeLogMessage,
  type ShapeOffset,
  type ShapeSchema,
  type SnapshotMetadata,
  type SubsetParams,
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

export { FetchBackoffError, parseRetryAfterMs };

function doesTagMatchPattern(tag: MoveTag, pattern: MovePattern): boolean {
  const parts = tag.split("|");
  return parts[pattern.pos] === pattern.value;
}

export type ShapeHeaderValueProvider = ClientHeaderValueProvider;

export interface ShapeStreamParams {
  table: string;
  schema?: string;
  where?: string;
  params?: Record<string, unknown>;
  columns?: string | string[];
  replica?: ReplicaMode;
  log?: "full" | "changes_only";
}

export interface ShapeStreamOptions {
  url: string;
  params: ShapeStreamParams;
  offset?: ShapeOffset;
  handle?: string;
  subscribe?: boolean;
  liveSse?: boolean;
  subsetMethod?: "GET" | "POST";
  secret?: string;
  headers?: Record<string, ShapeHeaderValueProvider>;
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
  /** Start syncing on first `subscribe()` (`default: true`; set `false` to start paused until `resume()`). */
  autoStart?: boolean;
  signal?: AbortSignal;
  fetchClient?: typeof fetch;
  onError?: ClientErrorHandler;
}

export type ShapeStreamSubscriber = (
  messages: ShapeLogMessage[]
) => void | Promise<void>;

function formatColumnsParam(columns: string | string[]): string {
  if (typeof columns === "string") return columns;
  return columns
    .map((c) =>
      c.includes(",") || c.includes('"') || c.includes(" ")
        ? `"${c.replace(/"/g, '""')}"`
        : c
    )
    .join(",");
}

function bigintSafeJson(val: unknown): string {
  return JSON.stringify(val, (_k, v) =>
    typeof v === "bigint" ? v.toString() : v
  );
}

export class ShapeStream {
  public readonly options: ShapeStreamOptions;
  private activeHeaders: Record<string, ShapeHeaderValueProvider> | undefined;
  private activeQueryParams: Record<string, unknown> | undefined;
  private readonly messageParser: MessageParser;
  private readonly subscribers = new Set<ShapeStreamSubscriber>();
  private readonly resetListeners = new Set<() => void>();
  private readonly errorListeners = new Set<
    (err: Error | null, isFatal: boolean) => void
  >();

  private currentOffset: string;
  private currentHandle: string | undefined;
  private currentCursor: string | undefined;
  private schema: ShapeSchema | undefined;
  private lastError: Error | null = null;
  private lastSyncedAtMs: number | undefined = undefined;
  private upToDate = false;
  private paused = false;
  private snapshotHoldCount = 0;
  private closed = false;

  private readonly lifecycleAbort = new AbortController();
  private activeWatchdog: LiveRequestWatchdog | null = null;
  private resumeGateResolve: (() => void) | null = null;
  private loopRunning = false;
  private readonly disposeVisibility: () => void;

  constructor(options: ShapeStreamOptions) {
    this.options = options;
    this.activeHeaders = options.headers;
    this.activeQueryParams = options.params.params;
    this.messageParser = new MessageParser(options.parser);
    this.currentOffset = options.offset ?? "-1";
    this.currentHandle = options.handle;
    this.paused = options.autoStart === false;

    if (options.signal) {
      if (options.signal.aborted) {
        this.closed = true;
        this.lifecycleAbort.abort(options.signal.reason);
      } else {
        options.signal.addEventListener("abort", () => this.stop(), {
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
  }

  get shapeHandle(): string | undefined {
    return this.currentHandle;
  }

  get lastOffset(): string {
    return this.currentOffset;
  }

  get isUpToDate(): boolean {
    return this.upToDate;
  }

  get currentSchema(): ShapeSchema | undefined {
    return this.schema;
  }

  get error(): Error | null {
    return this.lastError;
  }

  get isError(): boolean {
    return this.lastError !== null;
  }

  get lastSyncedAt(): number | undefined {
    return this.lastSyncedAtMs;
  }

  get isPaused(): boolean {
    return this.paused;
  }

  subscribe(callback: ShapeStreamSubscriber): () => void {
    this.subscribers.add(callback);
    if (!this.closed && !this.paused) {
      this.ensureLoopStarted();
    }
    return () => {
      this.subscribers.delete(callback);
      if (this.subscribers.size === 0) {
        this.stop();
      }
    };
  }

  onReset(listener: () => void): () => void {
    this.resetListeners.add(listener);
    return () => {
      this.resetListeners.delete(listener);
    };
  }

  onErrorStateChange(
    listener: (err: Error | null, isFatal: boolean) => void
  ): () => void {
    this.errorListeners.add(listener);
    return () => {
      this.errorListeners.delete(listener);
    };
  }

  /**
   * Pauses in-flight sync requests without tearing down subscribers or materialized `Shape` state.
   * Serialized with `resume()` so rapid pause/resume cycles never spawn concurrent loops (#4871).
   */
  pause(): void {
    if (this.closed || this.paused) return;
    this.paused = true;
    this.activeWatchdog?.abort();
  }

  /**
   * Resumes a paused stream from its current `lastOffset` and `shapeHandle`.
   */
  resume(): void {
    if (this.closed) return;
    const wasPaused = this.paused;
    this.paused = false;
    this.wakeLoopGate();
    if ((wasPaused || !this.loopRunning) && this.subscribers.size > 0) {
      this.ensureLoopStarted();
    }
  }

  stop(): void {
    if (this.closed) return;
    this.closed = true;
    this.paused = false;
    this.disposeVisibility();
    this.activeWatchdog?.abort();
    this.lifecycleAbort.abort();
    this.wakeLoopGate();
  }

  private wakeLoopGate(): void {
    if (this.resumeGateResolve) {
      const wake = this.resumeGateResolve;
      this.resumeGateResolve = null;
      wake();
    }
  }

  private ensureLoopStarted(): void {
    if (this.loopRunning || this.closed) return;
    this.loopRunning = true;
    void this.runSyncLoop().finally(() => {
      this.loopRunning = false;
    });
  }

  private setErrorState(err: Error | null, isFatal = false): void {
    if (this.lastError === err && !isFatal) return;
    this.lastError = err;
    for (const l of this.errorListeners) {
      l(err, isFatal);
    }
  }

  private applyBaseShapeParamsToUrl(url: URL): void {
    const p = this.options.params;
    url.searchParams.set("table", p.table);
    if (p.schema) url.searchParams.set("schema", p.schema);
    if (p.replica) url.searchParams.set("replica", p.replica);
    if (p.log) url.searchParams.set("log", p.log);
    if (p.where) url.searchParams.set("where", p.where);
    if (p.columns) {
      url.searchParams.set("columns", formatColumnsParam(p.columns));
    }
    if (this.activeQueryParams) {
      for (const [k, v] of Object.entries(this.activeQueryParams)) {
        url.searchParams.set(
          `params[${k}]`,
          typeof v === "string" ? v : bigintSafeJson(v)
        );
      }
    }
    if (this.options.secret) {
      url.searchParams.set("secret", this.options.secret);
    }
  }

  private computeCacheKey(): string {
    const url = resolveClientUrl(this.options.url);
    this.applyBaseShapeParamsToUrl(url);
    return computeCanonicalShapeCacheKey(url);
  }

  private async fetchSnapshotInternal(subset: SubsetParams): Promise<{
    metadata: SnapshotMetadata;
    data: ChangeMessage[];
    responseHandle: string | null;
    responseOffset: string | null;
  }> {
    const fetchFn = this.options.fetchClient ?? fetch;
    const method = subset.method ?? this.options.subsetMethod ?? "GET";
    const url = resolveClientUrl(this.options.url);
    this.applyBaseShapeParamsToUrl(url);

    url.searchParams.set("offset", this.currentOffset);
    if (
      this.currentHandle &&
      this.currentOffset !== "-1" &&
      this.currentOffset !== "now"
    ) {
      url.searchParams.set("handle", this.currentHandle);
    }

    const headers = await resolveHeaderRecord(this.activeHeaders);

    let init: RequestInit;
    if (method === "POST") {
      headers["content-type"] = "application/json";
      init = {
        method: "POST",
        headers,
        body: bigintSafeJson({
          where: subset.where,
          params: subset.params,
          limit: subset.limit,
          offset: subset.offset,
          order_by: subset.orderBy,
          where_expr: subset.whereExpr,
          order_by_expr: subset.orderByExpr,
        }),
        signal: this.lifecycleAbort.signal,
      };
    } else {
      if (subset.where) url.searchParams.set("subset__where", subset.where);
      if (subset.orderBy) {
        url.searchParams.set("subset__order_by", subset.orderBy);
      }
      if (subset.limit !== undefined) {
        url.searchParams.set("subset__limit", String(subset.limit));
      }
      if (subset.offset !== undefined) {
        url.searchParams.set("subset__offset", String(subset.offset));
      }
      if (subset.params) {
        url.searchParams.set("subset__params", bigintSafeJson(subset.params));
      }
      if (subset.whereExpr) {
        url.searchParams.set(
          "subset__where_expr",
          bigintSafeJson(subset.whereExpr)
        );
      }
      if (subset.orderByExpr) {
        url.searchParams.set(
          "subset__order_by_expr",
          bigintSafeJson(subset.orderByExpr)
        );
      }
      init = {
        method: "GET",
        headers,
        signal: this.lifecycleAbort.signal,
      };
    }

    let res!: Response;
    let attemptBackoff = 200;
    for (let attempt = 0; ; attempt++) {
      try {
        res = await fetchFn(url.toString(), init);
        if (
          isRetryableHttpStatus(res.status) &&
          attempt < 4 &&
          !this.lifecycleAbort.signal.aborted
        ) {
          const waitMs = computeRetryDelayMs({
            attemptBackoffMs: attemptBackoff,
            retryAfterMs: parseRetryAfterMs(res.headers.get("retry-after")),
          });
          await res.body?.cancel().catch(() => {});
          await abortableSleep(waitMs, this.lifecycleAbort.signal);
          attemptBackoff = Math.min(attemptBackoff * 2, 4_000);
          continue;
        }
        break;
      } catch (err) {
        if (attempt >= 4 || this.lifecycleAbort.signal.aborted) throw err;
        const waitMs = computeRetryDelayMs({ attemptBackoffMs: attemptBackoff });
        await abortableSleep(waitMs, this.lifecycleAbort.signal);
        attemptBackoff = Math.min(attemptBackoff * 2, 4_000);
      }
    }

    if (!res.ok) {
      const retryAfterMs = parseRetryAfterMs(res.headers.get("retry-after"));
      const text = await res.text().catch(() => "");
      throw new FetchBackoffError(
        `Electric subset HTTP ${res.status}: ${text}`,
        res.status,
        retryAfterMs
      );
    }

    const payload = (await res.json()) as {
      metadata: SnapshotMetadata;
      data: ChangeMessage[];
    };
    if (!payload || !Array.isArray(payload.data)) {
      throw new FetchBackoffError(
        "Electric subset expected JSON object with `data` array",
        res.status
      );
    }

    const respSchema = res.headers.get(SHAPE_SCHEMA_HEADER);
    const activeSchema = respSchema
      ? (JSON.parse(respSchema) as ShapeSchema)
      : this.schema;

    const parsedData = activeSchema
      ? (this.deserializeMessages(payload.data, activeSchema) as ChangeMessage[])
      : payload.data;

    if (activeSchema && !this.schema) {
      this.schema = activeSchema;
    }

    return {
      metadata: payload.metadata,
      data: parsedData,
      responseHandle: res.headers.get(SHAPE_HANDLE_HEADER),
      responseOffset: res.headers.get(CHUNK_LAST_OFFSET_HEADER),
    };
  }

  /**
   * Fetches an on-demand structured subset snapshot (`GET` `subset__*` or `POST /v1/shape`),
   * automatically cancelled if the owning `ShapeStream` stops (#4831).
   */
  async fetchSnapshot(subset: SubsetParams): Promise<{
    metadata: SnapshotMetadata;
    data: ChangeMessage[];
  }> {
    const { metadata, data } = await this.fetchSnapshotInternal(subset);
    return { metadata, data };
  }

  /**
   * Fetches a subset snapshot and injects its messages + `snapshot-end` + `subset-end` into subscribers.
   * Serializes with any active live request (#4850) and preserves a running stream's concrete offset
   * unless initialized at `"now"` (#4819, #4867).
   */
  async requestSnapshot(subset: SubsetParams): Promise<{
    metadata: SnapshotMetadata;
    data: ChangeMessage[];
  }> {
    this.snapshotHoldCount++;
    this.activeWatchdog?.abort();
    try {
      const { metadata, data, responseHandle, responseOffset } =
        await this.fetchSnapshotInternal(subset);
      if (this.lifecycleAbort.signal.aborted) {
        return { metadata, data };
      }

      if (this.currentOffset === "now") {
        if (responseHandle) this.currentHandle = responseHandle;
        if (responseOffset) this.currentOffset = responseOffset;
        this.upToDate = true;
        this.lastSyncedAtMs = Date.now();
      } else if (!this.currentHandle && responseHandle) {
        this.currentHandle = responseHandle;
      }

      const injected: ShapeLogMessage[] = [
        ...data,
        {
          headers: {
            control: "snapshot-end",
            xmin: metadata.xmin,
            xmax: metadata.xmax,
            xip_list: metadata.xip_list,
            snapshot_mark: metadata.snapshot_mark,
          },
        },
        {
          headers: {
            control: "subset-end",
            ...subset,
          },
        },
      ];
      await this.emit(injected);
      return { metadata, data };
    } finally {
      this.snapshotHoldCount = Math.max(0, this.snapshotHoldCount - 1);
      if (this.snapshotHoldCount === 0 && !this.paused && !this.closed) {
        this.wakeLoopGate();
        if (!this.loopRunning && this.subscribers.size > 0) {
          this.ensureLoopStarted();
        }
      }
    }
  }

  private async waitWhileHeldOrPaused(): Promise<void> {
    while ((this.paused || this.snapshotHoldCount > 0) && !this.closed) {
      await new Promise<void>((resolve) => {
        this.resumeGateResolve = resolve;
      });
    }
  }

  private async runSyncLoop(): Promise<void> {
    const fetchFn = this.options.fetchClient ?? fetch;
    const shouldSubscribeLive = this.options.subscribe ?? true;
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

      if (isLive && !shouldSubscribeLive) {
        return;
      }

      const useSse =
        isLive &&
        Boolean(this.options.liveSse) &&
        !forceLongPollUntilUpToDate;
      const cacheKey = this.computeCacheKey();

      const watchdog = createLiveRequestWatchdog(
        this.lifecycleAbort.signal,
        isLive
          ? (this.options.liveRequestTimeoutMs ??
              DEFAULT_LIVE_REQUEST_TIMEOUT_MS)
          : false
      );
      this.activeWatchdog = watchdog;

      try {
        const expiredHandle =
          !this.currentHandle &&
          (this.currentOffset === "-1" || this.currentOffset === "now")
            ? expiredHandlesCache.get(cacheKey)
            : undefined;
        const useCacheBuster = forceOneShotCacheBuster;
        forceOneShotCacheBuster = false;

        const { requestUrl, init } = await this.buildFetchRequest({
          isLive,
          isSse: useSse,
          signal: watchdog.signal,
          expiredHandle,
          forceCacheBuster: useCacheBuster,
        });
        if (watchdog.isAborted()) continue;

        const res = await raceWithWatchdog(fetchFn(requestUrl, init), watchdog);
        if (watchdog.isAborted()) {
          await res.body?.cancel().catch(() => {});
          continue;
        }
        watchdog.rearm();

        const respHandle = res.headers.get(SHAPE_HANDLE_HEADER);
        const respOffset = res.headers.get(CHUNK_LAST_OFFSET_HEADER);
        const respCursor = res.headers.get(LIVE_CACHE_BUSTER_HEADER);
        const respSchemaRaw = res.headers.get(SHAPE_SCHEMA_HEADER);

        if (res.status === 409) {
          await res.body?.cancel().catch(() => {});
          await this.handleReset(
            cacheKey,
            respHandle ?? undefined,
            watchdog.isAborted()
          );
          forceLongPollUntilUpToDate = false;
          backoffMs = 100;
          continue;
        }

        if (res.status === 204) {
          this.setErrorState(null);
          backoffMs = 100;
          continue;
        }

        if (!res.ok) {
          const retryAfterMs = parseRetryAfterMs(
            res.headers.get("retry-after")
          );
          const text = await readResponseTextWithWatchdog(res, watchdog).catch(
            () => ""
          );
          throw new FetchBackoffError(
            `Electric HTTP ${res.status}: ${text}`,
            res.status,
            retryAfterMs
          );
        }

        // Stale CDN `offset=-1` response still carrying the expired handle -> retry with cache-buster (#4869)
        if (
          !this.currentHandle &&
          expiredHandle &&
          respHandle === expiredHandle
        ) {
          await res.body?.cancel().catch(() => {});
          forceOneShotCacheBuster = true;
          continue;
        }

        if (useSse) {
          if (!res.body) {
            throw new FetchBackoffError(
              "Electric SSE response missing ReadableStream body",
              res.status
            );
          }
          const proposedSchema = respSchemaRaw
            ? (JSON.parse(respSchemaRaw) as ShapeSchema)
            : this.schema;

          this.setErrorState(null);
          backoffMs = 100;
          if (respHandle) this.currentHandle = respHandle;
          if (respCursor) this.currentCursor = respCursor;
          if (proposedSchema) this.schema = proposedSchema;

          const sseRes = await consumeSseStreamAtomic({
            body: res.body,
            watchdog,
            initialOffset: this.currentOffset,
            responseHeaderOffset: respOffset,
            onMustRefetch: async () => {
              await this.handleReset(
                cacheKey,
                undefined,
                watchdog.isAborted()
              );
              forceLongPollUntilUpToDate = false;
            },
            onUpToDateBatch: async (rawBatch, committedOffset) => {
              const deserialized = this.deserializeMessages(
                rawBatch,
                this.schema
              );
              this.currentOffset = advanceOffsetMonotonic(
                this.currentOffset,
                committedOffset
              );
              this.upToDate = true;
              this.lastSyncedAtMs = Date.now();
              await this.emit(deserialized);
              return (
                this.paused ||
                this.snapshotHoldCount > 0 ||
                this.closed ||
                this.lifecycleAbort.signal.aborted
              );
            },
          });

          if (sseRes.hadUnflushedMessages) {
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
            "Electric expected JSON array response body",
            res.status
          );
        }
        const proposedSchema = respSchemaRaw
          ? (JSON.parse(respSchemaRaw) as ShapeSchema)
          : this.schema;
        const parsedMessages = this.deserializeMessages(
          rawJson as ShapeLogMessage[],
          proposedSchema
        );
        if (watchdog.isAborted()) continue;

        this.setErrorState(null);
        backoffMs = 100;

        let sawMustRefetch = false;
        let sawUpToDate = res.headers.has(CHUNK_UP_TO_DATE_HEADER);
        for (const msg of parsedMessages) {
          if (isControlMessage(msg)) {
            if (msg.headers.control === "must-refetch") {
              sawMustRefetch = true;
            } else if (msg.headers.control === "up-to-date") {
              sawUpToDate = true;
            }
          }
        }

        if (sawMustRefetch) {
          if (respHandle && !this.currentHandle) {
            this.currentHandle = respHandle;
          }
          await this.handleReset(cacheKey, undefined, watchdog.isAborted());
          forceLongPollUntilUpToDate = false;
          continue;
        }

        if (respHandle) this.currentHandle = respHandle;
        if (respOffset) {
          this.currentOffset = advanceOffsetMonotonic(
            this.currentOffset,
            respOffset
          );
        }
        if (respCursor) this.currentCursor = respCursor;
        if (proposedSchema) this.schema = proposedSchema;

        if (sawUpToDate) {
          this.upToDate = true;
          this.lastSyncedAtMs = Date.now();
          forceLongPollUntilUpToDate = false;
        }

        if (parsedMessages.length > 0) {
          await this.emit(parsedMessages);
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
          this.paused ||
          this.snapshotHoldCount > 0 ||
          watchdog.didTimeout() ||
          watchdog.isAborted()
        ) {
          continue;
        }

        const error = err instanceof Error ? err : new Error(String(err));

        let directive;
        try {
          directive = await this.options.onError?.(error);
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
          if (
            directive.params !== undefined &&
            !Array.isArray(directive.params)
          ) {
            this.activeQueryParams = directive.params as Record<string, unknown>;
          }
        }

        const shouldRetry =
          directive && typeof directive === "object"
            ? (directive.retry ?? true)
            : err instanceof FetchBackoffError
              ? isRetryableHttpStatus(err.status)
              : true;

        this.setErrorState(error, !shouldRetry);

        if (!shouldRetry) {
          return;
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

  private async buildFetchRequest(options: {
    isLive: boolean;
    isSse: boolean;
    signal: AbortSignal;
    expiredHandle?: string;
    forceCacheBuster?: boolean;
  }): Promise<{ requestUrl: string; init: RequestInit }> {
    const url = resolveClientUrl(this.options.url);
    this.applyBaseShapeParamsToUrl(url);
    url.searchParams.set("offset", this.currentOffset);

    if (
      options.expiredHandle &&
      !this.currentHandle &&
      (this.currentOffset === "-1" || this.currentOffset === "now")
    ) {
      url.searchParams.set(EXPIRED_HANDLE_QUERY_PARAM, options.expiredHandle);
    }
    if (options.forceCacheBuster) {
      url.searchParams.set(
        CACHE_BUSTER_QUERY_PARAM,
        `${Date.now()}-${Math.random().toString(36).slice(2, 10)}`
      );
    }

    if (
      this.currentHandle &&
      this.currentOffset !== "-1" &&
      this.currentOffset !== "now"
    ) {
      url.searchParams.set("handle", this.currentHandle);
    }
    if (options.isLive) {
      url.searchParams.set("live", "true");
      if (this.currentCursor) {
        url.searchParams.set("cursor", this.currentCursor);
      }
      if (options.isSse) {
        url.searchParams.set("live_sse", "true");
      }
    }

    const headers = await resolveHeaderRecord(this.activeHeaders);

    return {
      requestUrl: url.toString(),
      init: {
        method: "GET",
        headers,
        signal: options.signal,
      },
    };
  }

  private deserializeMessages(
    messages: ShapeLogMessage[],
    explicitSchema?: ShapeSchema
  ): ShapeLogMessage[] {
    const schema = explicitSchema ?? this.schema;
    if (!schema) return messages;

    return messages.map((msg) => {
      if (!isChangeMessage(msg)) return msg;
      const cloned: ChangeMessage = {
        ...msg,
        value: this.messageParser.transformRow(msg.value, schema),
      };
      if (msg.old_value) {
        cloned.old_value = this.messageParser.transformRow(
          msg.old_value,
          schema
        );
      }
      return cloned;
    });
  }

  private async handleReset(
    cacheKey: string,
    nextHandle: string | undefined,
    isAborted: boolean
  ): Promise<void> {
    if (this.currentHandle && this.currentHandle !== nextHandle) {
      expiredHandlesCache.markExpired(cacheKey, this.currentHandle, isAborted);
    }
    this.currentHandle = nextHandle;
    this.currentOffset = "-1";
    this.currentCursor = undefined;
    this.upToDate = false;
    for (const listener of this.resetListeners) {
      listener();
    }
    await this.emit([{ headers: { control: "must-refetch" } }]);
  }

  private async emit(messages: ShapeLogMessage[]): Promise<void> {
    for (const sub of Array.from(this.subscribers)) {
      await sub(messages);
    }
  }
}

export type ShapeSubscriber<T extends RowData = RowData> = (data: {
  rows: T[];
  value: Map<string, T>;
}) => void;

/**
 * Materializes a `ShapeStream` into a reactive in-memory table (`Map<key, Row>`),
 * including subquery `tags` / `removed_tags` / `event: "move-out"` tracking.
 */
export class Shape<T extends RowData = RowData> {
  public readonly stream: ShapeStream;
  private readonly data = new Map<string, T>();
  private readonly rowTags = new Map<string, Set<string>>();
  private readonly subscribers = new Set<ShapeSubscriber<T>>();
  private readonly stateListeners = new Set<() => void>();
  private unsubscribeStream: (() => void) | null = null;
  private unsubscribeError: (() => void) | null = null;
  private readyResolved = false;
  private readySettled = false;
  private readyPromise: Promise<T[]>;
  private resolveReady!: (rows: T[]) => void;
  private rejectReady!: (err: Error) => void;

  constructor(stream: ShapeStream) {
    this.stream = stream;
    this.readyPromise = new Promise<T[]>((res, rej) => {
      this.resolveReady = res;
      this.rejectReady = rej;
    });
    // Prevent unhandled rejection when `shape.rows` is never awaited on a fatal 4xx error
    this.readyPromise.catch(() => {});

    this.stream.onReset(() => {
      this.data.clear();
      this.rowTags.clear();
      this.notifyStateListeners();
    });

    this.unsubscribeError = this.stream.onErrorStateChange((err, isFatal) => {
      if (isFatal && err && !this.readySettled) {
        this.readySettled = true;
        this.rejectReady(err);
      }
      this.notifyStateListeners();
    });

    this.unsubscribeStream = this.stream.subscribe((messages) => {
      let sawUpToDate = false;
      for (const msg of messages) {
        if (isControlMessage(msg)) {
          if (msg.headers.control === "must-refetch") {
            this.data.clear();
            this.rowTags.clear();
          } else if (msg.headers.control === "up-to-date") {
            sawUpToDate = true;
          }
          continue;
        }

        if (isEventMessage(msg)) {
          if (msg.headers.event === "move-out") {
            for (const [key, tagSet] of Array.from(this.rowTags.entries())) {
              for (const tag of Array.from(tagSet)) {
                if (
                  msg.headers.patterns.some((pat) =>
                    doesTagMatchPattern(tag, pat)
                  )
                ) {
                  tagSet.delete(tag);
                }
              }
              if (tagSet.size === 0) {
                this.rowTags.delete(key);
                this.data.delete(key);
              }
            }
          }
          continue;
        }

        const op = msg.headers.operation;
        if (op === "insert") {
          this.data.set(msg.key, { ...(msg.value as T) });
          if (msg.headers.tags && msg.headers.tags.length > 0) {
            const existingTags = this.rowTags.get(msg.key) ?? new Set<string>();
            for (const t of msg.headers.tags) existingTags.add(t);
            this.rowTags.set(msg.key, existingTags);
          }
        } else if (op === "update") {
          const prev = this.data.get(msg.key);
          this.data.set(msg.key, {
            ...(prev ?? ({} as T)),
            ...(msg.value as T),
          });
          if (msg.headers.removed_tags || msg.headers.tags) {
            const tagSet = this.rowTags.get(msg.key) ?? new Set<string>();
            if (msg.headers.removed_tags) {
              for (const rt of msg.headers.removed_tags) tagSet.delete(rt);
            }
            if (msg.headers.tags) {
              for (const nt of msg.headers.tags) tagSet.add(nt);
            }
            if (tagSet.size > 0) {
              this.rowTags.set(msg.key, tagSet);
            } else {
              this.rowTags.delete(msg.key);
            }
          }
        } else if (op === "delete") {
          this.data.delete(msg.key);
          this.rowTags.delete(msg.key);
        }
      }

      if (sawUpToDate || this.stream.isUpToDate) {
        const snapshotRows = this.currentRows;
        if (!this.readyResolved) {
          this.readyResolved = true;
          if (!this.readySettled) {
            this.readySettled = true;
            this.resolveReady(snapshotRows);
          }
        }
        for (const sub of Array.from(this.subscribers)) {
          sub({ rows: snapshotRows, value: new Map(this.data) });
        }
      }
      this.notifyStateListeners();
    });
  }

  get currentRows(): T[] {
    return Array.from(this.data.values());
  }

  get currentValue(): Map<string, T> {
    return new Map(this.data);
  }

  get error(): Error | null {
    return this.stream.error;
  }

  get isError(): boolean {
    return this.stream.isError;
  }

  get isLoading(): boolean {
    return !this.stream.isUpToDate && this.stream.error === null;
  }

  get lastSyncedAt(): number | undefined {
    return this.stream.lastSyncedAt;
  }

  get rows(): Promise<T[]> {
    if (this.readyResolved) {
      return Promise.resolve(this.currentRows);
    }
    return this.readyPromise;
  }

  onStateChange(listener: () => void): () => void {
    this.stateListeners.add(listener);
    return () => {
      this.stateListeners.delete(listener);
    };
  }

  private notifyStateListeners(): void {
    for (const l of this.stateListeners) {
      l();
    }
  }

  subscribe(callback: ShapeSubscriber<T>): () => void {
    this.subscribers.add(callback);
    if (this.readyResolved) {
      callback({ rows: this.currentRows, value: new Map(this.data) });
    }
    return () => {
      this.subscribers.delete(callback);
    };
  }

  unsubscribe(): void {
    if (!this.readySettled) {
      this.readySettled = true;
      this.rejectReady(
        new Error("Shape unsubscribed before initial sync completed")
      );
    }
    this.unsubscribeError?.();
    this.unsubscribeError = null;
    this.unsubscribeStream?.();
    this.unsubscribeStream = null;
    this.subscribers.clear();
    this.stateListeners.clear();
  }
}
