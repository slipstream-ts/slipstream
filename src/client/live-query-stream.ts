/**
 * `LiveQueryStream` & `LiveQuery` Client SDK for Arbitrary Live SQL (`/v1/query`).
 *
 * Works seamlessly with `electric-ts`'s built-in auth (`Authorization: async () => ...`,
 * `?secret=`, or named queries `?name=...`), supporting both HTTP long-polling (`live=true`)
 * and Server-Sent Events (`liveSse: true`), `409 must-refetch` automatic recovery,
 * bag/multiset rows, and `ORDER BY` rank preservation.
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

export type HeaderValueProvider = string | (() => string | Promise<string>);

export interface LiveQueryStreamOptions {
  /** URL of the `/v1/query` endpoint (e.g. `"http://localhost:3000/v1/query"`). */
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
  signal?: AbortSignal;
  fetchClient?: typeof fetch;
  onError?: (err: Error) => void;
}

export type LiveQuerySubscriber<T extends RowData = RowData> = (
  rows: T[],
  messages: ShapeLogMessage[]
) => void | Promise<void>;

export class LiveQueryStream<T extends RowData = RowData> {
  private readonly options: LiveQueryStreamOptions;
  private readonly messageParser: MessageParser;
  private readonly subscribers = new Set<LiveQuerySubscriber<T>>();
  private readonly stateListeners = new Set<() => void>();
  private readonly rowsByKey = new Map<string, { row: T; rank?: number }>();
  private currentOffset: string;
  private currentHandle: string | undefined;
  private currentCursor: string | undefined;
  private currentSchema: ShapeSchema | undefined;
  private lastError: Error | null = null;
  private upToDate = false;
  private closed = false;
  private readonly internalAbort = new AbortController();
  private loopPromise: Promise<void> | null = null;
  private upToDateWaiters: Array<() => void> = [];

  constructor(options: LiveQueryStreamOptions) {
    this.options = options;
    this.messageParser = new MessageParser(options.parser);
    this.currentOffset = options.offset ?? "-1";
    this.currentHandle = options.handle;

    if (options.signal) {
      if (options.signal.aborted) {
        this.closed = true;
        this.internalAbort.abort();
      } else {
        options.signal.addEventListener("abort", () => this.close(), {
          once: true,
        });
      }
    }

    if (!this.closed) {
      this.loopPromise = this.runSyncLoop();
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
    return () => {
      this.subscribers.delete(cb);
    };
  }

  public async waitForUpToDate(): Promise<T[]> {
    if (this.upToDate) return this.rows;
    await new Promise<void>((resolve) => {
      this.upToDateWaiters.push(resolve);
    });
    return this.rows;
  }

  public close(): void {
    if (this.closed) return;
    this.closed = true;
    this.internalAbort.abort();
    for (const w of this.upToDateWaiters.splice(0)) {
      w();
    }
  }

  private async resolveHeaders(): Promise<Record<string, string>> {
    const out: Record<string, string> = {};
    if (this.options.secret) {
      out["authorization"] = `Bearer ${this.options.secret}`;
    }
    if (this.options.headers) {
      for (const [k, provider] of Object.entries(this.options.headers)) {
        out[k] = typeof provider === "function" ? await provider() : provider;
      }
    }
    return out;
  }

  private buildRequest(
    isLive: boolean,
    isSse: boolean,
    headers: Record<string, string>
  ): { url: string; init: RequestInit } {
    const method = (this.options.method ?? "GET").toUpperCase();
    const u = new URL(
      this.options.url,
      typeof globalThis.location?.origin === "string"
        ? globalThis.location.origin
        : "http://localhost"
    );

    if (method === "POST" && !isSse) {
      u.searchParams.set("offset", this.currentOffset);
      if (this.currentHandle) {
        u.searchParams.set("handle", this.currentHandle);
      }
      if (isLive) {
        u.searchParams.set("live", "true");
        if (this.currentCursor) {
          u.searchParams.set("cursor", this.currentCursor);
        }
      }
      const postHeaders: Record<string, string> = {
        "content-type": "application/json",
        ...headers,
      };
      const bodyPayload: Record<string, unknown> = {
        offset: this.currentOffset,
        ...(this.options.sql ? { sql: this.options.sql } : {}),
        ...(this.options.name ? { name: this.options.name } : {}),
        ...(this.options.params !== undefined
          ? { params: this.options.params }
          : {}),
        ...(this.currentHandle ? { handle: this.currentHandle } : {}),
        ...(isLive ? { live: true } : {}),
      };
      return {
        url: u.toString(),
        init: {
          method: "POST",
          headers: postHeaders,
          body: JSON.stringify(bodyPayload, (_k, v) =>
            typeof v === "bigint" ? v.toString(10) : v
          ),
          signal: this.internalAbort.signal,
        },
      };
    }

    if (this.options.sql) u.searchParams.set("sql", this.options.sql);
    if (this.options.name) u.searchParams.set("name", this.options.name);
    if (this.options.params !== undefined) {
      u.searchParams.set(
        "params",
        JSON.stringify(this.options.params, (_k, v) =>
          typeof v === "bigint" ? v.toString(10) : v
        )
      );
    }
    u.searchParams.set("offset", this.currentOffset);
    if (this.currentHandle) {
      u.searchParams.set("handle", this.currentHandle);
    }
    if (isLive) {
      u.searchParams.set("live", "true");
      if (this.currentCursor) {
        u.searchParams.set("cursor", this.currentCursor);
      }
      if (isSse) {
        u.searchParams.set("live_sse", "true");
      }
    }
    return {
      url: u.toString(),
      init: {
        method: "GET",
        headers,
        signal: this.internalAbort.signal,
      },
    };
  }

  private deserializeMessages(messages: ShapeLogMessage[]): ShapeLogMessage[] {
    if (!this.currentSchema) return messages;
    const schema = this.currentSchema;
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

  private applyMessages(messages: ShapeLogMessage[]): boolean {
    let sawMustRefetch = false;
    let sawUpToDate = false;

    for (const msg of messages) {
      if (isControlMessage(msg)) {
        if (msg.headers.control === "must-refetch") {
          sawMustRefetch = true;
          this.rowsByKey.clear();
          this.currentOffset = "-1";
          this.upToDate = false;
          continue;
        }
        if (msg.headers.control === "up-to-date") {
          sawUpToDate = true;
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
          this.currentOffset = msg.offset;
        }
      }
    }

    if (sawUpToDate) {
      this.upToDate = true;
      for (const w of this.upToDateWaiters.splice(0)) {
        w();
      }
    }

    if (messages.length > 0 && !sawMustRefetch) {
      const snap = this.rows;
      for (const sub of this.subscribers) {
        void sub(snap, messages);
      }
    }
    this.notifyStateListeners();

    return sawMustRefetch;
  }

  private async runSyncLoop(): Promise<void> {
    const fetchFn = this.options.fetchClient ?? fetch;
    const shouldSubscribe = this.options.subscribe ?? true;
    let backoffMs = 100;

    while (!this.closed) {
      try {
        const isLive = this.upToDate && shouldSubscribe && this.currentOffset !== "-1";
        const useSse = isLive && Boolean(this.options.liveSse);
        const headers = await this.resolveHeaders();
        const { url: reqUrl, init } = this.buildRequest(isLive, useSse, headers);

        const res = await fetchFn(reqUrl, init);

        const nextHandle = res.headers.get(SHAPE_HANDLE_HEADER);
        const nextCursor = res.headers.get(LIVE_CACHE_BUSTER_HEADER);
        const respSchema = res.headers.get(SHAPE_SCHEMA_HEADER);

        if (res.status === 409) {
          if (nextHandle) this.currentHandle = nextHandle;
          if (nextCursor) this.currentCursor = nextCursor;
          if (respSchema) {
            this.currentSchema = JSON.parse(respSchema) as ShapeSchema;
          }
          this.rowsByKey.clear();
          this.currentOffset = "-1";
          this.upToDate = false;
          backoffMs = 100;
          this.notifyStateListeners();
          continue;
        }

        if (!res.ok) {
          const text = await res.text().catch(() => res.statusText);
          throw new Error(`LiveQuery HTTP ${res.status}: ${text}`);
        }

        if (this.lastError !== null) {
          this.lastError = null;
        }
        backoffMs = 100;

        if (useSse && res.body) {
          if (nextHandle) this.currentHandle = nextHandle;
          if (nextCursor) this.currentCursor = nextCursor;
          if (respSchema) {
            this.currentSchema = JSON.parse(respSchema) as ShapeSchema;
          }
          await this.consumeSseBody(res.body);
          continue;
        }

        const rawPayload: unknown = await res.json();
        if (!Array.isArray(rawPayload)) {
          throw new Error("Invalid LiveQuery response payload: expected JSON array");
        }
        const parsedSchema = respSchema
          ? (JSON.parse(respSchema) as ShapeSchema)
          : undefined;
        if (parsedSchema) {
          this.currentSchema = parsedSchema;
        }
        const messages = this.deserializeMessages(
          rawPayload as ShapeLogMessage[]
        );

        // Commit handle/cursor/offset only after decoding the full JSON response body
        if (nextHandle) {
          this.currentHandle = nextHandle;
        }
        if (nextCursor) {
          this.currentCursor = nextCursor;
        }
        const nextOffset = res.headers.get(CHUNK_LAST_OFFSET_HEADER);
        if (nextOffset) {
          this.currentOffset = nextOffset;
        }

        const headerUpToDate = res.headers.has(CHUNK_UP_TO_DATE_HEADER);
        const reset = this.applyMessages(messages);
        if (!reset && headerUpToDate && !this.upToDate) {
          this.upToDate = true;
          for (const w of this.upToDateWaiters.splice(0)) {
            w();
          }
          this.notifyStateListeners();
        }

        if (this.upToDate && !shouldSubscribe) {
          break;
        }
      } catch (err) {
        if (this.closed || this.internalAbort.signal.aborted) break;
        const errorObj = err instanceof Error ? err : new Error(String(err));
        this.lastError = errorObj;
        this.notifyStateListeners();
        this.options.onError?.(errorObj);
        await new Promise((r) => setTimeout(r, backoffMs));
        backoffMs = Math.min(backoffMs * 2, 5_000);
      }
    }
  }

  private async consumeSseBody(body: ReadableStream<Uint8Array>): Promise<void> {
    const reader = body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";

    try {
      while (!this.closed) {
        const { done, value } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });

        let boundary = buffer.indexOf("\n\n");
        while (boundary !== -1) {
          const eventBlock = buffer.slice(0, boundary);
          buffer = buffer.slice(boundary + 2);
          boundary = buffer.indexOf("\n\n");

          const dataLines: string[] = [];
          for (const line of eventBlock.split("\n")) {
            if (line.startsWith("data:")) {
              dataLines.push(line.slice(5).trimStart());
            }
          }
          if (dataLines.length > 0) {
            const parsed = JSON.parse(dataLines.join("\n")) as
              | ShapeLogMessage
              | ShapeLogMessage[];
            const rawBatch = Array.isArray(parsed) ? parsed : [parsed];
            const batch = this.deserializeMessages(rawBatch);
            const reset = this.applyMessages(batch);
            if (reset) return;
          }
        }
      }
    } finally {
      reader.releaseLock();
    }
  }
}

export interface LiveQuerySnapshot<T extends RowData = RowData> {
  readonly rows: T[];
  readonly isLoading: boolean;
  readonly isUpToDate: boolean;
  readonly error: Error | null;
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

  public get error(): Error | null {
    return this.cachedSnapshot.error;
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
      error,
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
