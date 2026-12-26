/**
 * `LiveQueryStream` & `LiveQuery` Client SDK for Arbitrary Live SQL (`/v1/query`).
 *
 * Delegates HTTP/SSE transport, silence watchdogs, `Retry-After` jitter, `409` CDN cache-busting,
 * `onError` recovery, and `pause()` / `resume()` to `SlipstreamSyncEngine` (`./transport.ts`).
 */

import type { ScalarParserFn } from "../pg/oids.ts";
import {
  isChangeMessage,
  type RowData,
  type ShapeLogMessage,
  type ShapeOffset,
  type ShapeSchema,
} from "../types.ts";
import {
  applyExpiredHandleAndCacheBuster,
  computeCanonicalShapeCacheKey,
  SlipstreamSyncEngine,
  resolveClientUrl,
  serializeBigIntSafe,
  type ClientErrorHandler,
  type ClientHeaderValueProvider,
  type DocumentVisibilityTarget,
  type SyncEngineBuildRequestArgs,
} from "./transport.ts";

export type HeaderValueProvider = ClientHeaderValueProvider;

export interface LiveQueryStreamOptions {
  /** URL of the `/v1/query` endpoint (supports full URLs and browser-relative paths like `"/v1/query"`). */
  url: string;
  /** SQL `SELECT` query (optional if `name` is resolved by server `authorizeQuery` / `slipstream.config.ts`). */
  sql?: string;
  /** Optional named query resolved by server `authorizeQuery` / `slipstream.config.ts`. */
  name?: string;
  /** Positional `$1..$N` parameters (`[v1, v2]` or `{ "1": v1 }`). */
  params?: readonly unknown[] | Record<string, unknown>;
  offset?: ShapeOffset;
  handle?: string;
  subscribe?: boolean;
  /** Use Server-Sent Events for live updates (default). Set false for long polling. */
  liveSse?: boolean;
  /** HTTP request method (`"GET"` default for CDN/browser HTTP caching; `"POST"` for large SQL queries). */
  method?: "GET" | "POST";
  secret?: string;
  headers?: Record<string, HeaderValueProvider>;
  /** Optional custom column parsers keyed by Postgres type name (e.g. `{ timestamptz: (v) => new Date(v) }`). */
  parser?: Record<string, ScalarParserFn>;
  /** Silence watchdog timeout (ms) for live long-poll & SSE requests (`default: 45_000`; `false` disables). */
  liveRequestTimeoutMs?: number | false;
  /** Optional delay (ms) before automatically pausing live sync when the browser tab becomes hidden (`default: false`). */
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

interface RowEntry<T> {
  readonly key: string;
  readonly row: T;
  /** `headers.sort_key`: the row's place in a query with `ORDER BY`. */
  readonly sortKey?: string;
  /** `headers.op_position`, from a server older than `sort_key`. */
  readonly rank?: number;
}

/** Result order: by sort key (code units), then by message key. */
function compareBySortKey(
  aSortKey: string,
  aKey: string,
  bSortKey: string,
  bKey: string
): number {
  if (aSortKey < bSortKey) return -1;
  if (aSortKey > bSortKey) return 1;
  return aKey < bKey ? -1 : aKey > bKey ? 1 : 0;
}

/** Index of the first entry that does not sort before `(sortKey, key)`. */
function lowerBound<T>(
  entries: ReadonlyArray<RowEntry<T>>,
  sortKey: string,
  key: string
): number {
  let lo = 0;
  let hi = entries.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    const e = entries[mid]!;
    if (compareBySortKey(e.sortKey!, e.key, sortKey, key) < 0) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

/** A batch with more changes than this is cheaper to sort once than to place one by one. */
const MAX_CHANGES_PLACED_ONE_BY_ONE = 64;

export class LiveQueryStream<T extends RowData = RowData> {
  private readonly options: LiveQueryStreamOptions;
  private activeParams: readonly unknown[] | Record<string, unknown> | undefined;
  private readonly engine: SlipstreamSyncEngine;
  private readonly subscribers = new Set<LiveQuerySubscriber<T>>();
  private readonly stateListeners = new Set<() => void>();
  private readonly rowsByKey = new Map<string, RowEntry<T>>();
  /**
   * The rows in result order when every row has a sort key, kept up to date change by
   * change. `null` until `rows` is read, after a large batch, and for results without
   * sort keys.
   */
  private ordered: RowEntry<T>[] | null = null;
  /** Goes up whenever `rows` may have changed. @internal */
  public rowsVersion = 0;
  private upToDateWaiters: Array<{
    resolve: () => void;
    reject: (err: Error) => void;
  }> = [];

  constructor(options: LiveQueryStreamOptions) {
    this.options = options;
    this.activeParams = options.params;
    this.engine = new SlipstreamSyncEngine({
      errorPrefix: "LiveQuery",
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
      bearerSecret: options.secret,
      parser: options.parser,
      fetchClient: options.fetchClient,
      onError: options.onError,
      computeCacheKey: () => this.computeCacheKey(),
      buildRequest: (args) => this.buildRequest(args),
      onValidatedBatch: (messages, sawUpToDate) =>
        this.applyValidatedBatch(messages, sawUpToDate),
      onReset: () => {
        if (this.rowsByKey.size > 0) this.rowsVersion++;
        this.rowsByKey.clear();
        this.ordered = null;
        this.notifyStateListeners();
      },
      onErrorStateChange: (err, isFatal) => {
        if (isFatal && err) {
          for (const w of this.upToDateWaiters.splice(0)) {
            w.reject(err);
          }
        }
        this.notifyStateListeners();
      },
      onParamsRecovery: (params) => {
        this.activeParams = params;
      },
      onClose: () => {
        const closeErr = new Error(
          "LiveQuery closed before reaching up-to-date"
        );
        for (const w of this.upToDateWaiters.splice(0)) {
          if (this.engine.upToDate) {
            w.resolve();
          } else {
            w.reject(closeErr);
          }
        }
      },
    });
    this.engine.ensureStarted();
  }

  public get handle(): string | undefined {
    return this.engine.currentHandle;
  }

  public get offset(): string {
    return this.engine.currentOffset;
  }

  public get isUpToDate(): boolean {
    return this.engine.upToDate;
  }

  public get schema(): ShapeSchema | undefined {
    return this.engine.currentSchema;
  }

  public get error(): Error | null {
    return this.engine.lastError;
  }

  public get isError(): boolean {
    return this.engine.lastError !== null;
  }

  public get lastSyncedAt(): number | undefined {
    return this.engine.lastSyncedAtMs;
  }

  public get isPaused(): boolean {
    return this.engine.isEffectivePaused;
  }

  public onStateChange(listener: () => void): () => void {
    this.stateListeners.add(listener);
    return () => {
      this.stateListeners.delete(listener);
    };
  }

  /**
   * The current result. A query with `ORDER BY` is in that order: the server sends a
   * `sort_key` with every row, and rows are ordered by it, then by message key.
   */
  public get rows(): T[] {
    if (this.ordered) return this.ordered.map((e) => e.row);

    let withSortKey = 0;
    let withRank = false;
    for (const entry of this.rowsByKey.values()) {
      if (entry.sortKey !== undefined) withSortKey++;
      else if (entry.rank !== undefined) withRank = true;
    }

    if (withSortKey > 0) {
      const entries = [...this.rowsByKey.values()];
      if (withSortKey === entries.length) {
        entries.sort((a, b) =>
          compareBySortKey(a.sortKey!, a.key, b.sortKey!, b.key)
        );
        this.ordered = entries;
      } else {
        // Rows without a sort key (read from a log written before the server sent
        // them) go last until the server has sent theirs.
        entries.sort((a, b) => {
          if (a.sortKey === undefined || b.sortKey === undefined) {
            if (a.sortKey !== undefined) return -1;
            if (b.sortKey !== undefined) return 1;
            return a.key < b.key ? -1 : a.key > b.key ? 1 : 0;
          }
          return compareBySortKey(a.sortKey, a.key, b.sortKey, b.key);
        });
      }
      return entries.map((e) => e.row);
    }

    if (withRank) {
      // A server from before `sort_key`: absolute positions.
      const entries = [...this.rowsByKey.values()];
      entries.sort((a, b) => {
        const ra = a.rank ?? Number.MAX_SAFE_INTEGER;
        const rb = b.rank ?? Number.MAX_SAFE_INTEGER;
        if (ra !== rb) return ra - rb;
        return a.key < b.key ? -1 : a.key > b.key ? 1 : 0;
      });
      return entries.map((e) => e.row);
    }
    return Array.from(this.rowsByKey.values(), (entry) => entry.row);
  }

  public subscribe(cb: LiveQuerySubscriber<T>): () => void {
    this.subscribers.add(cb);
    this.engine.ensureStarted();
    return () => {
      this.subscribers.delete(cb);
    };
  }

  public async waitForUpToDate(): Promise<T[]> {
    if (this.engine.upToDate) return this.rows;
    if (this.engine.stoppedOnFatalError && this.engine.lastError) {
      throw this.engine.lastError;
    }
    if (this.engine.closed) {
      throw new Error("LiveQuery closed before reaching up-to-date");
    }
    await new Promise<void>((resolve, reject) => {
      this.upToDateWaiters.push({ resolve, reject });
    });
    return this.rows;
  }

  public pause(): void {
    this.engine.pause();
  }

  public resume(): void {
    this.engine.resume();
  }

  public close(): void {
    this.engine.close();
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

  private buildRequest(args: SyncEngineBuildRequestArgs): {
    url: string;
    init: RequestInit;
  } {
    const method = (this.options.method ?? "GET").toUpperCase();
    const u = resolveClientUrl(this.options.url);
    applyExpiredHandleAndCacheBuster(u, args);
    // Also at offset -1 once a 409 named the new handle (issue 302).
    const hasConcreteHandle = Boolean(args.handle) && args.offset !== "now";

    u.searchParams.set("offset", args.offset);
    u.searchParams.set("sort_keys", "1");
    if (hasConcreteHandle && args.handle) {
      u.searchParams.set("handle", args.handle);
    }
    if (args.isLive) {
      u.searchParams.set("live", "true");
      if (args.cursor) u.searchParams.set("cursor", args.cursor);
      if (args.isSse) u.searchParams.set("live_sse", "true");
    }

    if (method === "POST") {
      return {
        url: u.toString(),
        init: {
          method: "POST",
          headers: { "content-type": "application/json", ...args.headers },
          body: serializeBigIntSafe({
            offset: args.offset,
            ...(this.options.sql ? { sql: this.options.sql } : {}),
            ...(this.options.name ? { name: this.options.name } : {}),
            ...(this.activeParams !== undefined
              ? { params: this.activeParams }
              : {}),
            ...(hasConcreteHandle && args.handle
              ? { handle: args.handle }
              : {}),
            ...(args.isLive ? { live: true } : {}),
          }),
          signal: args.signal,
        },
      };
    }

    if (this.options.sql) u.searchParams.set("sql", this.options.sql);
    if (this.options.name) u.searchParams.set("name", this.options.name);
    if (this.activeParams !== undefined) {
      u.searchParams.set("params", serializeBigIntSafe(this.activeParams));
    }
    return {
      url: u.toString(),
      init: {
        method: "GET",
        headers: args.headers,
        signal: args.signal,
      },
    };
  }

  private notifyStateListeners(): void {
    for (const l of this.stateListeners) {
      l();
    }
  }

  /** Takes `entry` out of `ordered`; gives the order up if it is not where it should be. */
  private removeFromOrdered(entry: RowEntry<T>): void {
    const ordered = this.ordered;
    if (!ordered) return;
    if (entry.sortKey === undefined) {
      this.ordered = null;
      return;
    }
    const at = lowerBound(ordered, entry.sortKey, entry.key);
    if (ordered[at]?.key !== entry.key) {
      this.ordered = null;
      return;
    }
    ordered.splice(at, 1);
  }

  private setRow(entry: RowEntry<T>): void {
    const prev = this.rowsByKey.get(entry.key);
    this.rowsByKey.set(entry.key, entry);
    if (!this.ordered) return;
    if (entry.sortKey === undefined) {
      this.ordered = null;
      return;
    }
    if (prev) {
      if (prev.sortKey === entry.sortKey) {
        // Same place: swap the row in.
        const at = lowerBound(this.ordered, entry.sortKey, entry.key);
        if (this.ordered[at]?.key === entry.key) this.ordered[at] = entry;
        else this.ordered = null;
        return;
      }
      this.removeFromOrdered(prev);
      if (!this.ordered) return;
    }
    this.ordered.splice(
      lowerBound(this.ordered, entry.sortKey, entry.key),
      0,
      entry
    );
  }

  private applyValidatedBatch(
    messages: ShapeLogMessage[],
    sawUpToDate: boolean
  ): void {
    if (this.ordered) {
      let changes = 0;
      for (const msg of messages) {
        if (isChangeMessage(msg)) changes++;
      }
      if (changes > MAX_CHANGES_PLACED_ONE_BY_ONE) this.ordered = null;
    }

    for (const msg of messages) {
      if (!isChangeMessage(msg)) continue;
      this.rowsVersion++;
      const op = msg.headers.operation;
      const sortKey = msg.headers.sort_key;
      const rank = msg.headers.op_position;
      if (op === "delete") {
        const prev = this.rowsByKey.get(msg.key);
        if (prev) {
          this.rowsByKey.delete(msg.key);
          this.removeFromOrdered(prev);
        }
      } else if (op === "insert") {
        this.setRow({ key: msg.key, row: msg.value as T, sortKey, rank });
      } else if (op === "update") {
        const prev = this.rowsByKey.get(msg.key);
        const merged = prev
          ? ({ ...prev.row, ...msg.value } as T)
          : (msg.value as T);
        this.setRow({
          key: msg.key,
          row: merged,
          sortKey: sortKey ?? prev?.sortKey,
          rank: rank ?? prev?.rank,
        });
      }
    }

    if (sawUpToDate) {
      for (const w of this.upToDateWaiters.splice(0)) {
        w.resolve();
      }
    }

    // The rows are applied and the offset has moved on: every observer gets the batch before the
    // first failure goes to the error handler.
    let failure: { error: unknown } | undefined;
    if (messages.length > 0 && this.subscribers.size > 0) {
      const snap = this.rows;
      for (const sub of Array.from(this.subscribers)) {
        try {
          // Not awaited: a slow subscriber does not hold the stream back.
          const result: unknown = sub(snap, messages);
          if (result instanceof Promise) {
            result.catch((error) => this.reportSubscriberRejection(error));
          }
        } catch (error) {
          failure ??= { error };
        }
      }
    }
    this.notifyStateListeners();
    if (failure) throw failure.error;
  }

  private reportSubscriberRejection(error: unknown): void {
    const err = error instanceof Error ? error : new Error(String(error));
    const { onError } = this.options;
    if (!onError) {
      console.error("LiveQuery subscriber failed", err);
      return;
    }
    // The stream itself is fine, so a retry directive has nothing to act on.
    void (async () => onError(err))().catch(() => {});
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
  private snapshotRowsVersion = -1;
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

  public readonly getSnapshot = (): LiveQuerySnapshot<T> => {
    return this.cachedSnapshot;
  };

  public readonly subscribeStore = (onStoreChange: () => void): (() => void) => {
    this.storeListeners.add(onStoreChange);
    return () => {
      this.storeListeners.delete(onStoreChange);
    };
  };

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
    // Keep the array while the result is the same, so that nothing that depends on it runs again.
    const { rowsVersion } = this.stream;
    const rows = rowsVersion === this.snapshotRowsVersion
      ? this.cachedSnapshot.rows
      : this.stream.rows;
    this.snapshotRowsVersion = rowsVersion;
    return {
      rows,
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
