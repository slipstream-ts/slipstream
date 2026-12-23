/**
 * `@electric-sql/client`-compatible `ShapeStream` and `Shape` client SDK in TypeScript.
 *
 * Delegates HTTP/SSE transport, silence watchdogs, `Retry-After` jitter, `409` CDN cache-busting,
 * `onError` recovery, and `pause()` / `resume()` to `SlipstreamSyncEngine` (`./transport.ts`),
 * while adding structured subset snapshots (`fetchSnapshot` / `requestSnapshot`) and
 * subquery `tags` / `removed_tags` / `event: "move-out"` materialization.
 */

import {
  CHUNK_LAST_OFFSET_HEADER,
  SHAPE_HANDLE_HEADER,
  JSON_BATCH_HEADER,
} from "../http/headers.ts";
import { parseConcreteOffset } from "../offset.ts";
import type { ScalarParserFn } from "../pg/oids.ts";
import {
  isControlMessage,
  isEventMessage,
  type ChangeMessage,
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
  applyExpiredHandleAndCacheBuster,
  computeCanonicalShapeCacheKey,
  computeRetryDelayMs,
  SlipstreamSyncEngine,
  FetchBackoffError,
  isRetryableHttpStatus,
  parseRetryAfterMs,
  readJsonBatches,
  readResponseSchema,
  isSnapshotMetadata,
  resolveClientUrl,
  resolveHeaderRecord,
  serializeBigIntSafe,
  type ClientErrorHandler,
  type ClientHeaderValueProvider,
  type DocumentVisibilityTarget,
  type SyncEngineBuildRequestArgs,
} from "./transport.ts";

export { FetchBackoffError, parseRetryAfterMs };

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
  /** Use Server-Sent Events for live updates (default). Set false for long polling. */
  liveSse?: boolean;
  subsetMethod?: "GET" | "POST";
  secret?: string;
  headers?: Record<string, ShapeHeaderValueProvider>;
  parser?: Record<string, ScalarParserFn>;
  /** Silence watchdog timeout (ms) for live long-poll & SSE requests (`default: 45_000`; `false` disables). */
  liveRequestTimeoutMs?: number | false;
  /** Optional delay (ms) before automatically pausing live sync when the browser tab becomes hidden (`default: false`). */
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
    .map((c) => (/^[a-z_][a-z0-9_]*$/.test(c) ? c : `"${c.replace(/"/g, '""')}"`))
    .join(",");
}

export class ShapeStream {
  public readonly options: ShapeStreamOptions;
  private activeQueryParams: Record<string, unknown> | undefined;
  private readonly engine: SlipstreamSyncEngine;
  private readonly subscribers = new Set<ShapeStreamSubscriber>();
  private snapshotQueue: Promise<void> = Promise.resolve();
  private readonly resetListeners = new Set<() => void>();
  private readonly errorListeners = new Set<
    (err: Error | null, isFatal: boolean) => void
  >();

  constructor(options: ShapeStreamOptions) {
    this.options = options;
    this.activeQueryParams = options.params.params;
    this.engine = new SlipstreamSyncEngine({
      errorPrefix: "Slipstream",
      initialOffset: options.offset,
      initialHandle: options.handle,
      subscribe: options.subscribe,
      liveSse: options.liveSse,
      liveRequestTimeoutMs: options.liveRequestTimeoutMs,
      backgroundPauseDelayMs: options.backgroundPauseDelayMs,
      visibilityTarget: options.visibilityTarget,
      autoStart: options.autoStart,
      signal: options.signal,
      headers: options.headers,
      parser: options.parser,
      fetchClient: options.fetchClient,
      onError: options.onError,
      canStart: () => this.subscribers.size > 0,
      computeCacheKey: () => this.computeCacheKey(),
      buildRequest: (args) => this.buildRequest(args),
      onValidatedBatch: async (messages) => {
        if (messages.length > 0) {
          await this.emit(messages);
        }
      },
      onReset: async () => {
        for (const listener of this.resetListeners) {
          listener();
        }
        await this.emit([{ headers: { control: "must-refetch" } }]);
      },
      onErrorStateChange: (err, isFatal) => {
        for (const l of this.errorListeners) {
          l(err, isFatal);
        }
      },
      onParamsRecovery: (params) => {
        if (!Array.isArray(params)) {
          this.activeQueryParams = params as Record<string, unknown>;
        }
      },
    });
  }

  get shapeHandle(): string | undefined {
    return this.engine.currentHandle;
  }

  get lastOffset(): string {
    return this.engine.currentOffset;
  }

  get isUpToDate(): boolean {
    return this.engine.upToDate;
  }

  get currentSchema(): ShapeSchema | undefined {
    return this.engine.currentSchema;
  }

  get error(): Error | null {
    return this.engine.lastError;
  }

  get isError(): boolean {
    return this.engine.lastError !== null;
  }

  get lastSyncedAt(): number | undefined {
    return this.engine.lastSyncedAtMs;
  }

  get isPaused(): boolean {
    return this.engine.isEffectivePaused;
  }

  subscribe(callback: ShapeStreamSubscriber): () => void {
    this.subscribers.add(callback);
    this.engine.ensureStarted();
    return () => {
      this.subscribers.delete(callback);
      if (this.subscribers.size === 0) {
        this.stop();
      }
    };
  }

  onClose(listener: () => void): () => void {
    const { signal } = this.engine.lifecycleAbort;
    if (signal.aborted) listener();
    else signal.addEventListener("abort", listener, { once: true });
    return () => signal.removeEventListener("abort", listener);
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

  pause(): void {
    this.engine.pause();
  }

  resume(): void {
    this.engine.resume();
  }

  stop(): void {
    this.engine.close();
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
          typeof v === "string" ? v : serializeBigIntSafe(v)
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

  private buildRequest(args: SyncEngineBuildRequestArgs): {
    url: string;
    init: RequestInit;
  } {
    const url = resolveClientUrl(this.options.url);
    this.applyBaseShapeParamsToUrl(url);
    url.searchParams.set("offset", args.offset);
    applyExpiredHandleAndCacheBuster(url, args);

    // Also at offset -1 once a 409 named the new handle: the address then differs from a first
    // visit even for a cache that leaves `expired_handle` out of its key (issue 302).
    if (args.handle && args.offset !== "now") {
      url.searchParams.set("handle", args.handle);
    }
    if (args.isLive) {
      url.searchParams.set("live", "true");
      if (args.cursor) url.searchParams.set("cursor", args.cursor);
      if (args.isSse) url.searchParams.set("live_sse", "true");
    }

    return {
      url: url.toString(),
      init: {
        method: "GET",
        headers: args.headers,
        signal: args.signal,
      },
    };
  }

  private async fetchSnapshotInternal(subset: SubsetParams): Promise<{
    metadata: SnapshotMetadata;
    data: ChangeMessage[];
    responseHandle: string;
    responseOffset: string;
    schema?: ShapeSchema;
    restarted: boolean;
  }> {
    const fetchFn = this.options.fetchClient ?? fetch;
    const method = subset.method ?? this.options.subsetMethod ?? "GET";
    const url = resolveClientUrl(this.options.url);
    this.applyBaseShapeParamsToUrl(url);

    url.searchParams.set("offset", this.engine.currentOffset);
    if (
      this.engine.currentHandle &&
      this.engine.currentOffset !== "-1" &&
      this.engine.currentOffset !== "now"
    ) {
      url.searchParams.set("handle", this.engine.currentHandle);
    }

    const headers = await resolveHeaderRecord(this.engine.activeHeaders);
    const abortSignal = this.engine.lifecycleAbort.signal;

    let init: RequestInit;
    if (method === "POST") {
      headers["content-type"] = "application/json";
      init = {
        method: "POST",
        headers,
        body: serializeBigIntSafe({
          where: subset.where,
          params: subset.params,
          limit: subset.limit,
          offset: subset.offset,
          order_by: subset.orderBy,
          where_expr: subset.whereExpr,
          order_by_expr: subset.orderByExpr,
        }),
        signal: abortSignal,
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
        url.searchParams.set(
          "subset__params",
          serializeBigIntSafe(subset.params)
        );
      }
      if (subset.whereExpr) {
        url.searchParams.set(
          "subset__where_expr",
          serializeBigIntSafe(subset.whereExpr)
        );
      }
      if (subset.orderByExpr) {
        url.searchParams.set(
          "subset__order_by_expr",
          serializeBigIntSafe(subset.orderByExpr)
        );
      }
      init = { method: "GET", headers, signal: abortSignal };
    }

    let res!: Response;
    let restarted = false;
    let attemptBackoff = 200;
    for (let attempt = 0; ; attempt++) {
      try {
        abortSignal.throwIfAborted();
        res = await fetchFn(url.toString(), init);
        if (res.status === 409) {
          void res.body?.cancel().catch(() => {});
          if (attempt >= 4) throw new FetchBackoffError("Slipstream subset HTTP 409", 409);
          // A replacement log has its own offsets. Retry from scratch without
          // mutating the running stream until the new response is validated.
          restarted = true;
          const handle = res.headers.get(SHAPE_HANDLE_HEADER) || undefined;
          url.searchParams.set("offset", "-1");
          if (handle) url.searchParams.set("handle", handle);
          else url.searchParams.delete("handle");
          applyExpiredHandleAndCacheBuster(url, { offset: "-1", handle, forceCacheBuster: true });
          continue;
        }
        if (
          isRetryableHttpStatus(res.status) &&
          attempt < 4 &&
          !abortSignal.aborted
        ) {
          const waitMs = computeRetryDelayMs({
            attemptBackoffMs: attemptBackoff,
            retryAfterMs: parseRetryAfterMs(res.headers.get("retry-after")),
          });
          void res.body?.cancel().catch(() => {});
          await abortableSleep(waitMs, abortSignal);
          attemptBackoff = Math.min(attemptBackoff * 2, 4_000);
          continue;
        }
        break;
      } catch (err) {
        if (attempt >= 4 || abortSignal.aborted) throw err;
        const waitMs = computeRetryDelayMs({ attemptBackoffMs: attemptBackoff });
        await abortableSleep(waitMs, abortSignal);
        attemptBackoff = Math.min(attemptBackoff * 2, 4_000);
      }
    }

    if (!res.ok) {
      const retryAfterMs = parseRetryAfterMs(res.headers.get("retry-after"));
      const text = await res.text().catch(() => "");
      throw new FetchBackoffError(
        `Slipstream subset HTTP ${res.status}: ${text}`,
        res.status,
        retryAfterMs
      );
    }

    const responseHandle = res.headers.get(SHAPE_HANDLE_HEADER);
    const responseOffset = res.headers.get(CHUNK_LAST_OFFSET_HEADER);
    if (!responseHandle || !responseOffset || !parseConcreteOffset(responseOffset)) {
      void res.body?.cancel().catch(() => {});
      throw new FetchBackoffError(
        "Slipstream subset expected electric-handle and a concrete electric-offset",
        res.status
      );
    }

    const requestedHandle = url.searchParams.get("handle");
    if (requestedHandle && requestedHandle !== responseHandle) {
      void res.body?.cancel().catch(() => {});
      throw new FetchBackoffError("Slipstream subset returned a different handle", res.status);
    }
    const activeSchema = readResponseSchema(res) ??
      (!restarted && responseHandle === this.engine.currentHandle ? this.engine.currentSchema : undefined);
    const parse = (rows: ChangeMessage[]) => activeSchema
      ? this.engine.deserializeMessages(rows, activeSchema) as ChangeMessage[]
      : rows;
    let payload: { metadata: SnapshotMetadata; data: ChangeMessage[] };
    if (res.headers.get(JSON_BATCH_HEADER) === "lines-v1" && res.body) {
      const { metadata, data } = await readJsonBatches(
        res.body, parse, abortSignal, undefined, this.engine.messageParser.usesDefaultJsonbParser ? activeSchema : undefined
      );
      if (!metadata) throw new Error("Expected subset metadata");
      payload = { metadata, data };
    } else {
      payload = await res.json();
      if (!isSnapshotMetadata(payload?.metadata) || !Array.isArray(payload.data)) {
        throw new FetchBackoffError(
          "Slipstream subset expected snapshot metadata and a data array",
          res.status
        );
      }
      payload.data = parse(payload.data);
    }

    return {
      schema: activeSchema,
      restarted,
      metadata: payload.metadata,
      data: payload.data,
      responseHandle,
      responseOffset,
    };
  }

  async fetchSnapshot(subset: SubsetParams): Promise<{
    metadata: SnapshotMetadata;
    data: ChangeMessage[];
  }> {
    const { metadata, data } = await this.fetchSnapshotInternal(subset);
    return { metadata, data };
  }

  async requestSnapshot(subset: SubsetParams): Promise<{
    metadata: SnapshotMetadata;
    data: ChangeMessage[];
  }> {
    this.engine.beginHold();
    try {
      // Serialize the reads themselves. Delivering parallel results in request
      // order alone cannot guarantee the database took snapshots in that order.
      const request = this.snapshotQueue.then(() => this.fetchSnapshotInternal(subset));
      this.snapshotQueue = request.then(() => {}, () => {});
      const { metadata, data, responseHandle, responseOffset, schema, restarted } = await request;
      if (this.engine.lifecycleAbort.signal.aborted) {
        return { metadata, data };
      }

      const reset = !!this.engine.currentHandle &&
        (restarted || this.engine.currentHandle !== responseHandle);
      if (reset) {
        this.engine.resetPosition(this.computeCacheKey(), this.engine.currentHandle, responseHandle, false);
        // A stream opened at "now" must never turn into a full-table load.
        if (this.options.offset === "now") this.engine.currentOffset = "now";
        this.engine.lastSyncedAtMs = undefined;
        for (const listener of this.resetListeners) listener();
      }
      this.engine.currentSchema = schema;
      if (this.engine.currentOffset === "now") {
        this.engine.currentHandle = responseHandle;
        this.engine.currentOffset = responseOffset;
        this.engine.upToDate = true;
        this.engine.lastSyncedAtMs = Date.now();
      } else if (!this.engine.currentHandle) {
        this.engine.currentHandle = responseHandle;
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
      if (reset) injected.unshift({ headers: { control: "must-refetch" } });
      // Start delivery to every subscriber before awaiting any of them. A
      // subscriber can itself request and await the next snapshot.
      const deliveries = [...this.subscribers].map(async sub => sub(injected));
      for (const result of await Promise.allSettled(deliveries)) {
        if (result.status === "rejected") throw result.reason;
      }
      return { metadata, data };
    } finally {
      this.engine.endHold();
    }
  }

  private async emit(messages: ShapeLogMessage[]): Promise<void> {
    // The cursor has already advanced. Deliver the batch to every observer
    // before reporting the first failure through the existing error handler.
    let failure: { error: unknown } | undefined;
    for (const sub of Array.from(this.subscribers)) {
      try {
        await sub(messages);
      } catch (error) {
        failure ??= { error };
      }
    }
    if (failure) throw failure.error;
  }
}

export type ShapeSubscriber<T extends RowData = RowData> = (data: {
  rows: T[];
  value: Map<string, T>;
}) => void;

function createReadyPromise<T>() {
  let resolve!: (rows: T[]) => void;
  let reject!: (err: Error) => void;
  const promise = new Promise<T[]>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  promise.catch(() => {});
  return { promise, resolve, reject };
}

/**
 * Materializes a `ShapeStream` into a reactive in-memory table (`Map<key, Row>`),
 * including subquery `tags` / `removed_tags` / `event: "move-out"` tracking.
 */
export class Shape<T extends RowData = RowData> {
  public readonly stream: ShapeStream;
  private readonly data = new Map<string, T>();
  /** Goes up whenever `data` may have changed. @internal */
  public dataVersion = 0;
  private readonly rowTags = new Map<string, Set<string>>();
  private readonly subscribers = new Set<ShapeSubscriber<T>>();
  private readonly stateListeners = new Set<() => void>();
  private unsubscribeStream: (() => void) | null = null;
  private unsubscribeError: (() => void) | null = null;
  private readonly unsubscribeReset: () => void;
  private readonly unsubscribeClose: () => void;
  private closed = false;
  private ready: ReturnType<typeof createReadyPromise<T>> | undefined = createReadyPromise<T>();

  constructor(stream: ShapeStream) {
    this.stream = stream;
    // The log then also has changes to rows this client never loaded. An update holds only the
    // changed columns, so as in @electric-sql/client it applies to rows held here and to no others.
    const onlyHeldRows = stream.options.params.log === "changes_only";
    this.unsubscribeClose = this.stream.onClose(() => {
      this.closed = true;
      this.ready?.reject(new Error("Shape stream closed before initial sync completed"));
      this.notifyStateListeners();
    });
    this.unsubscribeReset = this.stream.onReset(() => {
      this.dataVersion++;
      this.data.clear();
      this.rowTags.clear();
      this.notifyStateListeners();
    });

    this.unsubscribeError = this.stream.onErrorStateChange((err, isFatal) => {
      if (isFatal && err) this.ready?.reject(err);
      this.notifyStateListeners();
    });

    this.unsubscribeStream = this.stream.subscribe((messages) => {
      let sawUpToDate = false;
      for (const msg of messages) {
        if (isControlMessage(msg)) {
          if (msg.headers.control === "must-refetch") {
            this.dataVersion++;
            this.data.clear();
            this.rowTags.clear();
          } else if (msg.headers.control === "up-to-date") {
            sawUpToDate = true;
          }
          continue;
        }

        this.dataVersion++;
        if (isEventMessage(msg)) {
          if (msg.headers.event === "move-out") {
            const { patterns } = msg.headers;
            for (const [key, tagSet] of this.rowTags) {
              for (const tag of tagSet) {
                const parts = tag.split("|");
                if (patterns.some(({ pos, value }) => parts[pos] === value)) {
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
          if (!prev && onlyHeldRows) continue;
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
        if (this.ready || this.subscribers.size > 0) {
          const snapshotRows = this.currentRows;
          // The settled promise and its resolvers retain the initial rows.
          this.ready?.resolve(snapshotRows);
          this.ready = undefined;
          for (const sub of Array.from(this.subscribers)) {
            sub({ rows: snapshotRows, value: new Map(this.data) });
          }
        }
      }
      this.notifyStateListeners();
    });
  }

  get currentRows(): T[] {
    return Array.from(this.data.values());
  }

  /** Keys in the same insertion order as currentRows. */
  get currentKeys(): string[] {
    return Array.from(this.data.keys());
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
    return !this.closed && !this.stream.isUpToDate && this.stream.error === null;
  }

  get lastSyncedAt(): number | undefined {
    return this.stream.lastSyncedAt;
  }

  get rows(): Promise<T[]> {
    return this.ready?.promise ?? Promise.resolve(this.currentRows);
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
    if (!this.ready) {
      callback({ rows: this.currentRows, value: new Map(this.data) });
    }
    return () => {
      this.subscribers.delete(callback);
    };
  }

  unsubscribe(): void {
    this.ready?.reject(new Error("Shape unsubscribed before initial sync completed"));
    this.closed = true;
    this.unsubscribeClose();
    this.unsubscribeReset();
    this.unsubscribeError?.();
    this.unsubscribeError = null;
    this.unsubscribeStream?.();
    this.unsubscribeStream = null;
    this.subscribers.clear();
    this.stateListeners.clear();
  }
}
