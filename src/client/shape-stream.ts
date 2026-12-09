/**
 * `@electric-sql/client`-compatible `ShapeStream` and `Shape` client SDK in TypeScript.
 *
 * Implements:
 * - Initial snapshot sync (`offset=-1`) & pagination across byte-sized chunks
 * - `electric-schema` column metadata parsing (`int2`, `int4`, `int8`, `float8`, `bool`, `jsonb`, arrays)
 * - Live HTTP long-polling (`live=true` + `electric-cursor`)
 * - Live Server-Sent Events (`liveSse: true`)
 * - Structured Subset Snapshots (`fetchSnapshot` / `requestSnapshot` over `GET` or `POST /v1/shape`)
 * - Subquery `tags` / `removed_tags` / `event: "move-out"` materialization
 * - Automatic `409 Conflict` / `must-refetch` reset & clean re-sync
 */

import { doesTagMatchPattern } from "../engine/subquery-tags.ts";
import { compareOffsets, parseConcreteOffset } from "../offset.ts";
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
  type ReplicaMode,
  type RowData,
  type ShapeLogMessage,
  type ShapeOffset,
  type ShapeSchema,
  type SnapshotMetadata,
  type SubsetParams,
} from "../types.ts";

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
  headers?: Record<string, string>;
  parser?: Record<string, ScalarParserFn>;
  signal?: AbortSignal;
  fetchClient?: typeof fetch;
  onError?: (err: Error) => void;
}

export type ShapeStreamSubscriber = (
  messages: ShapeLogMessage[]
) => void | Promise<void>;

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

export function parseRetryAfterMs(retryAfter: string | null | undefined): number {
  if (!retryAfter) return 0;
  const sec = Number(retryAfter);
  if (Number.isFinite(sec) && sec > 0) {
    return Math.min(Math.round(sec * 1000), 3_600_000);
  }
  const dateMs = Date.parse(retryAfter);
  if (!Number.isNaN(dateMs)) {
    return Math.max(0, Math.min(dateMs - Date.now(), 3_600_000));
  }
  return 0;
}

function abortableClientSleep(ms: number, signal: AbortSignal): Promise<void> {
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
    if (typeof timer === "object" && "unref" in timer) {
      timer.unref();
    }
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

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
  private readonly options: ShapeStreamOptions;
  private readonly messageParser: MessageParser;
  private readonly subscribers = new Set<ShapeStreamSubscriber>();
  private readonly resetListeners = new Set<() => void>();
  private currentOffset: string;
  private currentHandle: string | undefined;
  private currentCursor: string | undefined;
  private schema: ShapeSchema | undefined;
  private upToDate = false;
  private started = false;
  private internalAbort = new AbortController();

  constructor(options: ShapeStreamOptions) {
    this.options = options;
    this.messageParser = new MessageParser(options.parser);
    this.currentOffset = options.offset ?? "-1";
    this.currentHandle = options.handle;

    if (options.signal) {
      if (options.signal.aborted) {
        this.internalAbort.abort();
      } else {
        options.signal.addEventListener(
          "abort",
          () => this.internalAbort.abort(),
          { once: true }
        );
      }
    }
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

  subscribe(callback: ShapeStreamSubscriber): () => void {
    this.subscribers.add(callback);
    if (!this.started) {
      this.started = true;
      void this.runSyncLoop();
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

  stop(): void {
    this.internalAbort.abort();
  }

  /**
   * Fetches an on-demand structured subset snapshot (`GET` `subset__*` or `POST /v1/shape`).
   */
  async fetchSnapshot(subset: SubsetParams): Promise<{
    metadata: SnapshotMetadata;
    data: ChangeMessage[];
  }> {
    const fetchFn = this.options.fetchClient ?? fetch;
    const method = subset.method ?? this.options.subsetMethod ?? "GET";
    const url = new URL(this.options.url);
    const p = this.options.params;

    url.searchParams.set("table", p.table);
    if (p.schema) url.searchParams.set("schema", p.schema);
    url.searchParams.set("offset", this.currentOffset);
    if (
      this.currentHandle &&
      this.currentOffset !== "-1" &&
      this.currentOffset !== "now"
    ) {
      url.searchParams.set("handle", this.currentHandle);
    }
    if (p.where) url.searchParams.set("where", p.where);
    if (p.columns) url.searchParams.set("columns", formatColumnsParam(p.columns));
    if (p.replica) url.searchParams.set("replica", p.replica);
    if (p.params) {
      for (const [k, v] of Object.entries(p.params)) {
        url.searchParams.set(
          `params[${k}]`,
          typeof v === "string" ? v : bigintSafeJson(v)
        );
      }
    }
    if (this.options.secret) {
      url.searchParams.set("secret", this.options.secret);
    }

    const headers: Record<string, string> = {
      ...(this.options.headers ?? {}),
    };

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
      };
    } else {
      if (subset.where) url.searchParams.set("subset__where", subset.where);
      if (subset.orderBy) url.searchParams.set("subset__order_by", subset.orderBy);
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
      init = { method: "GET", headers, signal: this.internalAbort.signal };
    }

    if (method === "POST") {
      init.signal = this.internalAbort.signal;
    }

    let res: Response | undefined;
    let attemptBackoff = 200;
    for (let attempt = 0; ; attempt++) {
      try {
        res = await fetchFn(url.toString(), init);
        if (
          (res.status >= 500 || res.status === 429) &&
          attempt < 4 &&
          !this.internalAbort.signal.aborted
        ) {
          const retryMs = Math.max(
            parseRetryAfterMs(res.headers.get("retry-after")),
            Math.floor((0.5 + Math.random() * 0.5) * attemptBackoff)
          );
          await res.arrayBuffer().catch(() => {});
          await abortableClientSleep(retryMs, this.internalAbort.signal);
          attemptBackoff = Math.min(attemptBackoff * 2, 4_000);
          continue;
        }
        break;
      } catch (err) {
        if (attempt >= 4 || this.internalAbort.signal.aborted) throw err;
        const retryMs = Math.floor((0.5 + Math.random() * 0.5) * attemptBackoff);
        await abortableClientSleep(retryMs, this.internalAbort.signal);
        attemptBackoff = Math.min(attemptBackoff * 2, 4_000);
      }
    }

    if (!res.ok) {
      const text = await res.text().catch(() => "");
      throw new FetchBackoffError(
        `Electric subset HTTP ${res.status}: ${text}`,
        res.status,
        parseRetryAfterMs(res.headers.get("retry-after"))
      );
    }

    const respSchema = res.headers.get(SHAPE_SCHEMA_HEADER);
    const activeSchema = respSchema
      ? (JSON.parse(respSchema) as ShapeSchema)
      : this.schema;

    const payload = (await res.json()) as {
      metadata: SnapshotMetadata;
      data: ChangeMessage[];
    };
    const parsedData = activeSchema
      ? (this.deserializeMessages(payload.data, activeSchema) as ChangeMessage[])
      : payload.data;

    return { metadata: payload.metadata, data: parsedData };
  }

  /**
   * Fetches a subset snapshot and injects its messages + `snapshot-end` + `subset-end` into subscribers.
   */
  async requestSnapshot(subset: SubsetParams): Promise<{
    metadata: SnapshotMetadata;
    data: ChangeMessage[];
  }> {
    const { metadata, data } = await this.fetchSnapshot(subset);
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
  }

  private async runSyncLoop(): Promise<void> {
    const fetchFn = this.options.fetchClient ?? fetch;
    const shouldSubscribeLive = this.options.subscribe ?? true;
    let backoffMs = 100;

    while (!this.internalAbort.signal.aborted) {
      try {
        const isLive =
          this.upToDate &&
          this.currentOffset !== "-1" &&
          this.currentOffset !== "now" &&
          Boolean(this.currentHandle);

        if (isLive && !shouldSubscribeLive) {
          return;
        }

        if (isLive && this.options.liveSse) {
          await this.consumeSseStream(fetchFn);
          backoffMs = 100;
          continue;
        }

        const { requestUrl, init } = this.buildFetchRequest(isLive, false);
        const res = await fetchFn(requestUrl, init);

        if (res.status === 409) {
          const nextHandle = res.headers.get(SHAPE_HANDLE_HEADER) ?? undefined;
          await this.handleReset(nextHandle);
          backoffMs = 100;
          continue;
        }

        if (res.status === 204) {
          continue;
        }

        if (!res.ok) {
          const retryAfterMs = parseRetryAfterMs(res.headers.get("retry-after"));
          const text = await res.text().catch(() => "");
          throw new FetchBackoffError(
            `Electric HTTP ${res.status}: ${text}`,
            res.status,
            retryAfterMs
          );
        }

        backoffMs = 100;

        const respHandle = res.headers.get(SHAPE_HANDLE_HEADER);
        if (respHandle) this.currentHandle = respHandle;

        const respOffset = res.headers.get(CHUNK_LAST_OFFSET_HEADER);
        if (respOffset) this.currentOffset = respOffset;

        const respCursor = res.headers.get(LIVE_CACHE_BUSTER_HEADER);
        if (respCursor) this.currentCursor = respCursor;

        const respSchema = res.headers.get(SHAPE_SCHEMA_HEADER);
        if (respSchema) {
          this.schema = JSON.parse(respSchema) as ShapeSchema;
        }

        const rawMessages = (await res.json()) as ShapeLogMessage[];
        const parsedMessages = this.deserializeMessages(rawMessages);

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
          await this.handleReset(undefined);
          continue;
        }

        if (sawUpToDate) {
          this.upToDate = true;
        }

        if (parsedMessages.length > 0) {
          await this.emit(parsedMessages);
        }
      } catch (err) {
        if (this.internalAbort.signal.aborted) return;
        const error = err instanceof Error ? err : new Error(String(err));
        this.options.onError?.(error);
        if (
          err instanceof FetchBackoffError &&
          err.status >= 400 &&
          err.status < 500 &&
          err.status !== 429
        ) {
          return;
        }
        const serverMinMs =
          err instanceof FetchBackoffError ? err.retryAfterMs : 0;
        const jitteredMs = Math.floor((0.5 + Math.random() * 0.5) * backoffMs);
        await abortableClientSleep(
          Math.max(serverMinMs, jitteredMs),
          this.internalAbort.signal
        );
        if (this.internalAbort.signal.aborted) return;
        backoffMs = Math.min(backoffMs * 2, 5_000);
      }
    }
  }

  private async consumeSseStream(fetchFn: typeof fetch): Promise<void> {
    const { requestUrl, init } = this.buildFetchRequest(true, true);
    const res = await fetchFn(requestUrl, init);

    if (res.status === 409) {
      const nextHandle = res.headers.get(SHAPE_HANDLE_HEADER) ?? undefined;
      await this.handleReset(nextHandle);
      return;
    }
    if (!res.ok || !res.body) {
      const retryAfterMs = parseRetryAfterMs(res.headers.get("retry-after"));
      const text = await res.text().catch(() => "");
      throw new FetchBackoffError(
        `Electric SSE HTTP ${res.status}: ${text}`,
        res.status,
        retryAfterMs
      );
    }

    const respHandle = res.headers.get(SHAPE_HANDLE_HEADER);
    if (respHandle) this.currentHandle = respHandle;
    const respCursor = res.headers.get(LIVE_CACHE_BUSTER_HEADER);
    if (respCursor) this.currentCursor = respCursor;

    const reader = res.body.getReader();
    const decoder = new TextDecoder("utf-8");
    let buffer = "";

    try {
      while (!this.internalAbort.signal.aborted) {
        const { done, value } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });

        let boundary: number;
        while ((boundary = buffer.indexOf("\n\n")) !== -1) {
          const rawEvent = buffer.slice(0, boundary);
          buffer = buffer.slice(boundary + 2);

          const dataLines: string[] = [];
          for (const line of rawEvent.split("\n")) {
            if (line.startsWith(":")) continue;
            if (line.startsWith("data:")) {
              dataLines.push(line.slice(5).trimStart());
            }
          }
          if (dataLines.length === 0) continue;

          const parsed = JSON.parse(dataLines.join("\n")) as ShapeLogMessage;
          if (isChangeMessage(parsed) && parsed.offset) {
            this.currentOffset = parsed.offset;
          } else if (isEventMessage(parsed) && parsed.offset) {
            this.currentOffset = parsed.offset;
          } else if (isControlMessage(parsed)) {
            if (parsed.offset) {
              this.currentOffset = parsed.offset;
            } else if (
              parsed.headers.control === "up-to-date" &&
              typeof parsed.headers.global_last_seen_lsn === "string" &&
              parsed.headers.global_last_seen_lsn.length > 0
            ) {
              const candidate: `${string}_${number}` = `${parsed.headers.global_last_seen_lsn}_0`;
              if (
                parseConcreteOffset(candidate) !== null &&
                (this.currentOffset === "-1" ||
                  this.currentOffset === "now" ||
                  (parseConcreteOffset(this.currentOffset) !== null &&
                    compareOffsets(candidate, this.currentOffset) > 0))
              ) {
                this.currentOffset = candidate;
              }
            }
            if (parsed.headers.control === "must-refetch") {
              await this.handleReset(undefined);
              return;
            }
            if (parsed.headers.control === "up-to-date") {
              this.upToDate = true;
            }
          }

          const deserialized = this.deserializeMessages([parsed]);
          await this.emit(deserialized);
        }
      }
    } finally {
      reader.releaseLock();
    }
  }

  private buildFetchRequest(
    isLive: boolean,
    isSse: boolean
  ): { requestUrl: string; init: RequestInit } {
    const url = new URL(this.options.url);
    const p = this.options.params;

    url.searchParams.set("table", p.table);
    if (p.schema) url.searchParams.set("schema", p.schema);
    url.searchParams.set("offset", this.currentOffset);

    if (
      this.currentHandle &&
      this.currentOffset !== "-1" &&
      this.currentOffset !== "now"
    ) {
      url.searchParams.set("handle", this.currentHandle);
    }
    if (p.replica) {
      url.searchParams.set("replica", p.replica);
    }
    if (p.log) {
      url.searchParams.set("log", p.log);
    }
    if (isLive) {
      url.searchParams.set("live", "true");
      if (this.currentCursor) {
        url.searchParams.set("cursor", this.currentCursor);
      }
      if (isSse) {
        url.searchParams.set("live_sse", "true");
      }
    }
    if (this.options.secret) {
      url.searchParams.set("secret", this.options.secret);
    }
    if (p.where) url.searchParams.set("where", p.where);
    if (p.columns) {
      url.searchParams.set("columns", formatColumnsParam(p.columns));
    }
    if (p.params) {
      for (const [k, v] of Object.entries(p.params)) {
        url.searchParams.set(
          `params[${k}]`,
          typeof v === "string" ? v : bigintSafeJson(v)
        );
      }
    }

    const headers: Record<string, string> = {
      ...(this.options.headers ?? {}),
    };

    return {
      requestUrl: url.toString(),
      init: {
        method: "GET",
        headers,
        signal: this.internalAbort.signal,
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

  private async handleReset(nextHandle: string | undefined): Promise<void> {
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
  private unsubscribeStream: (() => void) | null = null;
  private readyResolved = false;
  private readyPromise: Promise<T[]>;
  private resolveReady!: (rows: T[]) => void;

  constructor(stream: ShapeStream) {
    this.stream = stream;
    this.readyPromise = new Promise<T[]>((res) => {
      this.resolveReady = res;
    });

    this.stream.onReset(() => {
      this.data.clear();
      this.rowTags.clear();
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
          this.resolveReady(snapshotRows);
        }
        for (const sub of Array.from(this.subscribers)) {
          sub({ rows: snapshotRows, value: new Map(this.data) });
        }
      }
    });
  }

  get currentRows(): T[] {
    return Array.from(this.data.values());
  }

  get currentValue(): Map<string, T> {
    return new Map(this.data);
  }

  get rows(): Promise<T[]> {
    if (this.readyResolved) {
      return Promise.resolve(this.currentRows);
    }
    return this.readyPromise;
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
    this.unsubscribeStream?.();
    this.unsubscribeStream = null;
    this.subscribers.clear();
  }
}
