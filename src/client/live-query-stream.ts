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
} from "../http/headers.ts";
import {
  isChangeMessage,
  isControlMessage,
  type RowData,
  type ShapeLogMessage,
  type ShapeOffset,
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
  secret?: string;
  headers?: Record<string, HeaderValueProvider>;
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
  private readonly subscribers = new Set<LiveQuerySubscriber<T>>();
  private readonly rowsByKey = new Map<string, { row: T; rank?: number }>();
  private currentOffset: string;
  private currentHandle: string | undefined;
  private currentCursor: string | undefined;
  private upToDate = false;
  private closed = false;
  private readonly internalAbort = new AbortController();
  private loopPromise: Promise<void> | null = null;
  private upToDateWaiters: Array<() => void> = [];

  constructor(options: LiveQueryStreamOptions) {
    this.options = options;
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

  private buildRequestUrl(isLive: boolean, isSse: boolean): string {
    const u = new URL(this.options.url);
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
    return u.toString();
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
        const reqUrl = this.buildRequestUrl(isLive, useSse);
        const headers = await this.resolveHeaders();

        const res = await fetchFn(reqUrl, {
          method: "GET",
          headers,
          signal: this.internalAbort.signal,
        });

        const nextHandle = res.headers.get(SHAPE_HANDLE_HEADER);
        if (nextHandle) {
          this.currentHandle = nextHandle;
        }
        const nextCursor = res.headers.get(LIVE_CACHE_BUSTER_HEADER);
        if (nextCursor) {
          this.currentCursor = nextCursor;
        }

        if (res.status === 409) {
          this.rowsByKey.clear();
          this.currentOffset = "-1";
          this.upToDate = false;
          backoffMs = 100;
          continue;
        }

        if (!res.ok) {
          const text = await res.text().catch(() => res.statusText);
          throw new Error(`LiveQuery HTTP ${res.status}: ${text}`);
        }

        backoffMs = 100;

        if (useSse && res.body) {
          await this.consumeSseBody(res.body);
          continue;
        }

        const nextOffset = res.headers.get(CHUNK_LAST_OFFSET_HEADER);
        if (nextOffset) {
          this.currentOffset = nextOffset;
        }

        const messages = (await res.json()) as ShapeLogMessage[];
        const headerUpToDate = res.headers.has(CHUNK_UP_TO_DATE_HEADER);
        const reset = this.applyMessages(messages);
        if (!reset && headerUpToDate && !this.upToDate) {
          this.upToDate = true;
          for (const w of this.upToDateWaiters.splice(0)) {
            w();
          }
        }

        if (this.upToDate && !shouldSubscribe) {
          break;
        }
      } catch (err) {
        if (this.closed || this.internalAbort.signal.aborted) break;
        this.options.onError?.(
          err instanceof Error ? err : new Error(String(err))
        );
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
            const batch = Array.isArray(parsed) ? parsed : [parsed];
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
