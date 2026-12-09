/**
 * Pure Node.js HTTP & PostgreSQL WAL Replication Server (`node:http`).
 */

import http from "node:http";
import { promisify } from "node:util";
import zlib from "node:zlib";
import { ShapeManager } from "../engine/shape-manager.ts";
import { BASE_CORS_HEADERS } from "./headers.ts";
import {
  PublicationManager,
} from "../pg/publication-manager.ts";
import {
  checkReplicationSlot,
  describeSlotCheck,
  recreateReplicationSlot,
} from "../pg/replication-slot.ts";
import { WorkerSnapshotProvider } from "../pg/snapshot-worker.ts";
import {
  PostgresSnapshotProvider,
  PostgresWireClient,
  type PgTransportStream,
} from "../pg/wire.ts";
import type { ShapeLogStore } from "../storage/interface.ts";
import { SqliteShapeLogStore } from "../storage/sqlite.ts";
import type { SnapshotProvider } from "../types.ts";
import {
  createElectricCoreHandler,
  createElectricHttpHandler,
  PayloadTooLargeError,
  rawJsonArrayExceedsChars,
  yieldRawJsonArraySlices,
  type ElectricHttpHandlerOptions,
} from "./handler.ts";
import {
  createLiveQueryHttpHandler,
  type ElectricLiveQueryAuthFn,
  type LiveQueryHttpHandlerOptions,
} from "../live/http-handler.ts";
import { LiveQueryManager } from "../live/live-query-manager.ts";

export interface ElectricServerConfig {
  port?: number;
  hostname?: string;
  listenHttp?: boolean;
  databaseUrl?: string;
  pgStreamFactory?: () => PgTransportStream | Promise<PgTransportStream>;
  slotName?: string;
  publicationName?: string;
  createSlotIfMissing?: boolean;
  managePublications?: boolean;
  publicationRefreshDebounceMs?: number;
  publicationManager?: PublicationManager;
  sqlitePath?: string;
  /** How long to wait for another process to release `sqlitePath` at startup (default 60000 ms). */
  sqliteLockTimeoutMs?: number;
  ivmSqlitePath?: string;
  liveQueryRehydrateMode?: "persisted" | "resnapshot";
  idleQueryTtlMs?: number;
  abandonedQueryTtlMs?: number;
  maxActiveQueries?: number;
  store?: ShapeLogStore;
  snapshotProvider?: SnapshotProvider;
  useSnapshotWorkerPool?: boolean;
  snapshotWorkerPoolSize?: number;
  snapshotBatchSize?: number;
  onShapeError?: (handle: string, error: Error) => void;
  onQueryError?: (handle: string, error: Error) => void;
  secret?: string;
  allowShapeDeletion?: boolean;
  sendCacheHeaders?: boolean;
  chunkBytesThreshold?: number;
  cacheMaxAge?: number;
  cacheStaleAge?: number;
  sseTimeoutMs?: number;
  stackId?: string;
  defaultPageSize?: number;
  livePollTimeoutMs?: number;
  sseHeartbeatIntervalMs?: number;
  autoCompactThreshold?: number;
  autoCompactKeepTail?: number;
  maxSnapshotWalBufferBytes?: number;
  maxTotalSnapshotWalBufferBytes?: number;
  snapshotWalSpillThresholdBytes?: number;
  authorizeRequest?: ElectricHttpHandlerOptions["authorizeRequest"];
  authorizeQuery?: ElectricLiveQueryAuthFn;
  authorizeDeleteQuery?: LiveQueryHttpHandlerOptions["authorizeDeleteQuery"];
  /**
   * How long `stop()` waits for in-flight HTTP requests to finish after waking live
   * requests, before closing the remaining sockets (default 5000 ms).
   */
  drainTimeoutMs?: number;
}

export interface RunningElectricServer {
  readonly port: number;
  readonly url: string;
  readonly handler: (request: Request) => Promise<Response>;
  readonly shapeManager: ShapeManager;
  readonly liveQueryManager: LiveQueryManager;
  readonly publicationManager?: PublicationManager;
  readonly store: ShapeLogStore;
  /**
   * Graceful shutdown: report `draining` on health checks, answer new requests with 503,
   * answer pending long-polls and end SSE streams at each client's current offset,
   * wait for in-flight requests, end the replication stream after the last applied
   * transaction is saved and acknowledged, then checkpoint and close SQLite.
   */
  stop(): Promise<void>;
}

export async function startElectricServer(
  config: ElectricServerConfig
): Promise<RunningElectricServer> {
  const store =
    config.store ??
    new SqliteShapeLogStore(config.sqlitePath ?? ":memory:", {
      lockTimeoutMs: config.sqliteLockTimeoutMs,
    });
  const useWorkerPool =
    config.useSnapshotWorkerPool ??
    Boolean(config.databaseUrl && !config.pgStreamFactory);

  const snapshotProvider: SnapshotProvider | null =
    config.snapshotProvider ??
    (config.databaseUrl
      ? useWorkerPool
        ? new WorkerSnapshotProvider({
            databaseUrl: config.databaseUrl,
            poolSize: config.snapshotWorkerPoolSize,
          })
        : new PostgresSnapshotProvider(config.databaseUrl, config.pgStreamFactory)
      : null);

  if (!snapshotProvider) {
    throw new Error(
      "startElectricServer requires either `databaseUrl` or a custom `snapshotProvider`"
    );
  }

  const shouldManagePublications =
    config.managePublications ?? Boolean(config.databaseUrl && !config.pgStreamFactory);

  const publicationName = config.publicationName ?? "electric_publication";
  // The ShapeManager and LiveQueryManager are built after the PublicationManager they
  // depend on, so the removal hook reaches them through these late-bound references.
  let shapeManagerForRemovals: ShapeManager | undefined;
  let liveQueryManagerForRemovals: LiveQueryManager | undefined;
  const publicationManager =
    config.publicationManager ??
    (config.databaseUrl && shouldManagePublications
      ? new PublicationManager({
          databaseUrl: config.databaseUrl,
          publicationName,
          pgStreamFactory: config.pgStreamFactory,
          updateDebounceTimeoutMs: config.publicationRefreshDebounceMs ?? 0,
          onRemoveShapesForRelations: (relations) => {
            shapeManagerForRemovals?.invalidateShapesForRelations(relations);
            liveQueryManagerForRemovals?.invalidateQueriesForRelations(relations);
          },
        })
      : undefined);

  const cleanupStartupResources = async () => {
    await publicationManager?.close().catch(() => {});
    await Promise.resolve(snapshotProvider.close?.()).catch(() => {});
    liveQueryManagerForRemovals?.close();
    store.close?.();
  };

  if (publicationManager) {
    try {
      await publicationManager.ensurePublicationExists();
    } catch (err) {
      await cleanupStartupResources();
      throw err;
    }
  }

  const chunkBytesThreshold =
    config.chunkBytesThreshold ??
    (process.env.ELECTRIC_SHAPE_CHUNK_BYTES_THRESHOLD
      ? Number(process.env.ELECTRIC_SHAPE_CHUNK_BYTES_THRESHOLD)
      : undefined);

  const cacheMaxAge =
    config.cacheMaxAge ??
    (process.env.ELECTRIC_CACHE_MAX_AGE
      ? Number(process.env.ELECTRIC_CACHE_MAX_AGE)
      : undefined);

  const cacheStaleAge =
    config.cacheStaleAge ??
    (process.env.ELECTRIC_CACHE_STALE_AGE
      ? Number(process.env.ELECTRIC_CACHE_STALE_AGE)
      : undefined);

  const shapeManager = new ShapeManager({
    store,
    snapshotProvider,
    publicationManager,
    deferPublicationRestore: true,
    chunkBytesThreshold,
    snapshotBatchSize: config.snapshotBatchSize,
    stackId: config.stackId,
    autoCompactThreshold: config.autoCompactThreshold,
    autoCompactKeepTail: config.autoCompactKeepTail,
    onShapeError: config.onShapeError,
  });
  shapeManagerForRemovals = shapeManager;

  const liveQueryManager = new LiveQueryManager({
    store,
    snapshotProvider,
    publicationManager,
    deferPublicationRestore: true,
    ivmSqlitePath:
      config.ivmSqlitePath ??
      (config.sqlitePath && config.sqlitePath !== ":memory:"
        ? `${config.sqlitePath}.ivm`
        : undefined),
    rehydrateMode:
      config.liveQueryRehydrateMode ??
      (config.databaseUrl ? "persisted" : "resnapshot"),
    snapshotBatchSize: config.snapshotBatchSize,
    idleQueryTtlMs: config.idleQueryTtlMs,
    abandonedQueryTtlMs: config.abandonedQueryTtlMs,
    maxActiveQueries: config.maxActiveQueries,
    autoCompactThreshold: config.autoCompactThreshold,
    autoCompactKeepTail: config.autoCompactKeepTail,
    maxSnapshotWalBufferBytes: config.maxSnapshotWalBufferBytes,
    maxTotalSnapshotWalBufferBytes: config.maxTotalSnapshotWalBufferBytes,
    snapshotWalSpillThresholdBytes: config.snapshotWalSpillThresholdBytes,
    chunkBytesThreshold,
    onQueryError: config.onQueryError ?? config.onShapeError,
  });
  liveQueryManagerForRemovals = liveQueryManager;

  // Re-register rehydrated shapes & live queries before replication starts, so the
  // publication keeps all their tables in a single coordinated update (and persisted
  // handles whose table went missing get a clean 409 resync).
  // This must succeed before serving: with persisted shapes valid but unregistered, the
  // next publication update would drop their tables and those shapes would silently
  // stop receiving writes. Retry transient failures, then fail startup.
  const restoreBackoffMs = [250, 500, 1000, 2000];
  for (let attempt = 0; ; attempt++) {
    try {
      await liveQueryManager.ensureRehydrated();
      if (publicationManager) {
        const publishedTables =
          typeof publicationManager.getPublicationTables === "function"
            ? await publicationManager.getPublicationTables()
            : undefined;
        await Promise.all([
          shapeManager.restorePublication(publishedTables),
          liveQueryManager.restorePublication(publishedTables),
        ]);
      } else {
        await shapeManager.restorePublication();
      }
      break;
    } catch (err) {
      const error = err instanceof Error ? err.message : String(err);
      const delayMs = restoreBackoffMs[attempt];
      console.error(
        JSON.stringify({
          level: "error",
          msg: "failed to restore publication tables for persisted shapes",
          attempt: attempt + 1,
          willRetry: delayMs !== undefined,
          error,
        })
      );
      if (delayMs === undefined) {
        await cleanupStartupResources();
        throw new Error(
          `Could not restore publication tables for persisted shapes: ${error}`
        );
      }
      await new Promise((r) => setTimeout(r, delayMs));
    }
  }

  let replicationConnected = !config.databaseUrl;
  const abortController = new AbortController();
  let replicationLoopPromise: Promise<void> | null = null;
  let initialConnectPromise: Promise<void> | null = null;

  if (config.databaseUrl) {
    let resolveInitial!: () => void;
    let settledInitial = false;
    initialConnectPromise = new Promise<void>((res) => {
      resolveInitial = () => {
        if (!settledInitial) {
          settledInitial = true;
          res();
        }
      };
    });

    replicationLoopPromise = runReplicationWithReconnect({
      databaseUrl: config.databaseUrl,
      pgStreamFactory: config.pgStreamFactory,
      slotName: config.slotName ?? "electric_ts_slot",
      publicationName,
      createSlotIfMissing: config.createSlotIfMissing ?? true,
      store,
      shapeManager,
      liveQueryManager,
      signal: abortController.signal,
      onConnected: () => {
        replicationConnected = true;
        resolveInitial();
      },
      onDisconnected: () => {
        replicationConnected = false;
      },
    });
  }

  const handlerOptions: ElectricHttpHandlerOptions = {
    shapeManager,
    defaultPageSize: config.defaultPageSize,
    livePollTimeoutMs: config.livePollTimeoutMs,
    sseHeartbeatIntervalMs: config.sseHeartbeatIntervalMs,
    sseTimeoutMs: config.sseTimeoutMs,
    cacheMaxAge,
    cacheStaleAge,
    allowShapeDeletion: config.allowShapeDeletion,
    sendCacheHeaders: config.sendCacheHeaders,
    secret: config.secret,
    isHealthy: () => replicationConnected,
    authorizeRequest: config.authorizeRequest,
  };

  const shapeHandler = createElectricHttpHandler(handlerOptions);
  const coreHandler = createElectricCoreHandler(handlerOptions);

  const liveQueryHandler = createLiveQueryHttpHandler({
    liveQueryManager,
    defaultPageSize: config.defaultPageSize,
    livePollTimeoutMs: config.livePollTimeoutMs,
    sseHeartbeatIntervalMs: config.sseHeartbeatIntervalMs,
    sseTimeoutMs: config.sseTimeoutMs,
    cacheMaxAge,
    cacheStaleAge,
    allowQueryDeletion: config.allowShapeDeletion,
    sendCacheHeaders: config.sendCacheHeaders,
    secret: config.secret,
    authorizeQuery: config.authorizeQuery,
    authorizeDeleteQuery: config.authorizeDeleteQuery,
  });

  const handler = async (request: Request): Promise<Response> => {
    const pathname = new URL(request.url).pathname;
    if (pathname === "/v1/query") {
      return liveQueryHandler(request);
    }
    return shapeHandler(request);
  };

  const hostname = config.hostname ?? "127.0.0.1";
  const requestedPort = config.port ?? 3000;

  if (config.listenHttp === false) {
    if (initialConnectPromise) {
      await Promise.race([
        initialConnectPromise,
        new Promise<void>((r) => setTimeout(r, 2000)),
      ]);
    }
    return {
      port: 0,
      url: `http://${hostname}:3000`,
      handler,
      shapeManager,
      liveQueryManager,
      publicationManager,
      store,
      async stop() {
        shapeManager.drainLiveRequests();
        liveQueryManager.drainLiveRequests();
        abortController.abort();
        if (replicationLoopPromise) {
          await replicationLoopPromise.catch(() => {});
        }
        await publicationManager?.close().catch(() => {});
        await Promise.resolve(snapshotProvider.close?.()).catch(() => {});
        liveQueryManager.close();
        store.close?.();
      },
    };
  }

  const gzipAsync = promisify(zlib.gzip);
  const utf8BodyDecoder = new TextDecoder();
  const defaultOrigin = `http://${hostname}:${requestedPort}`;
  const MAX_REQUEST_BODY_BYTES = 1024 * 1024; // 1 MiB

  const activeSockets = new Set<import("node:net").Socket>();
  const inFlight = new Set<http.ServerResponse>();
  let draining = false;
  let onRequestDone: (() => void) | null = null;
  const nodeServer = http.createServer(async (req, res) => {
    inFlight.add(res);
    res.once("close", () => {
      inFlight.delete(res);
      onRequestDone?.();
    });
    if (draining && !(req.method === "GET" && req.url?.startsWith("/v1/health"))) {
      // Requests that arrive while draining get a quick 503 the Electric client retries
      // with backoff, and the connection closes so the retry goes to the next instance.
      const body = '{"message":"Server is shutting down, retry shortly"}';
      res.shouldKeepAlive = false;
      res.writeHead(503, {
        ...BASE_CORS_HEADERS,
        connection: "close",
        "retry-after": "1",
        "cache-control": "no-store",
        "content-type": "application/json; charset=utf-8",
        "content-length": String(body.length),
      });
      res.end(body);
      return;
    }
    if (draining) {
      res.shouldKeepAlive = false;
      res.setHeader("connection", "close");
    }

    let cleanupAbortListeners: (() => void) | null = null;
    try {
      const method = req.method ?? "GET";
      const rawUrl = req.url ?? "/";

      // Zero-allocation fast paths for CORS preflight & health probes
      if (method === "OPTIONS") {
        res.writeHead(204, BASE_CORS_HEADERS);
        res.end();
        return;
      }
      if (
        method === "GET" &&
        (rawUrl === "/v1/health" || rawUrl.startsWith("/v1/health?"))
      ) {
        const body = draining
          ? '{"status":"draining"}'
          : replicationConnected
            ? '{"status":"active"}'
            : '{"status":"starting"}';
        res.writeHead(replicationConnected && !draining ? 200 : 503, {
          ...BASE_CORS_HEADERS,
          "content-type": "application/json; charset=utf-8",
          "content-length": String(body.length),
        });
        res.end(body);
        return;
      }

      const parsedUrl = parseRequestTarget(
        rawUrl,
        req.headers.host,
        defaultOrigin,
        "http"
      );
      if (!parsedUrl) {
        const body = '{"message":"Invalid request target or Host header"}';
        res.writeHead(400, {
          ...BASE_CORS_HEADERS,
          "content-type": "application/json; charset=utf-8",
          "content-length": String(body.length),
        });
        res.end(body);
        return;
      }

      let reqAbort: AbortController | null = null;
      const getSignal = (): AbortSignal => {
        if (!reqAbort) {
          reqAbort = new AbortController();
          const onClose = () => {
            if (!res.writableEnded) {
              reqAbort!.abort();
            }
          };
          if ((req.aborted || res.destroyed) && !res.writableEnded) {
            reqAbort.abort();
          } else {
            req.on("aborted", onClose);
            res.on("close", onClose);
            cleanupAbortListeners = () => {
              req.off("aborted", onClose);
              res.off("close", onClose);
            };
          }
        }
        return reqAbort.signal;
      };

      let cachedBodyBuf: Buffer | null = null;
      const readBodyBuffer = async (): Promise<Buffer> => {
        if (cachedBodyBuf !== null) return cachedBodyBuf;
        if (method === "GET" || method === "HEAD") {
          cachedBodyBuf = Buffer.alloc(0);
          return cachedBodyBuf;
        }
        const chunks: Buffer[] = [];
        let totalBodyBytes = 0;
        for await (const c of req) {
          const buf = Buffer.isBuffer(c) ? c : Buffer.from(c);
          totalBodyBytes += buf.length;
          if (totalBodyBytes > MAX_REQUEST_BODY_BYTES) {
            throw new PayloadTooLargeError();
          }
          chunks.push(buf);
        }
        cachedBodyBuf =
          chunks.length === 0
            ? Buffer.alloc(0)
            : chunks.length === 1
              ? chunks[0]!
              : Buffer.concat(chunks);
        return cachedBodyBuf;
      };

      let lazyWebReq: Request | null = null;
      const toWebRequest = (): Request => {
        if (!lazyWebReq) {
          const headersInit = new Headers();
          for (const [k, v] of Object.entries(req.headers)) {
            if (Array.isArray(v)) {
              for (const item of v) headersInit.append(k, item);
            } else if (v !== undefined) {
              headersInit.set(k, v);
            }
          }
          lazyWebReq = new Request(parsedUrl.href, {
            method,
            headers: headersInit,
            body:
              cachedBodyBuf && cachedBodyBuf.byteLength > 0
                ? new Uint8Array(cachedBodyBuf)
                : undefined,
            signal: getSignal(),
          });
        }
        return lazyWebReq;
      };

      if (parsedUrl.pathname === "/v1/query") {
        if (method !== "GET" && method !== "HEAD" && method !== "DELETE") {
          await readBodyBuffer();
        }
        const liveRes = await liveQueryHandler(toWebRequest());
        await sendCustomWebResponse(req, res, liveRes, getSignal, gzipAsync);
        return;
      }

      // Pre-read POST body before invoking `authorizeRequest` so `toWebRequest()` stays synchronous
      if (
        config.authorizeRequest &&
        method !== "GET" &&
        method !== "HEAD" &&
        method !== "DELETE"
      ) {
        await readBodyBuffer();
      }

      const plan = await coreHandler({
        method,
        url: parsedUrl,
        getHeader(lowerName) {
          const val = req.headers[lowerName];
          if (val === undefined) return null;
          return Array.isArray(val) ? val.join(", ") : val;
        },
        async readBodyText() {
          const buf = await readBodyBuffer();
          return utf8BodyDecoder.decode(buf);
        },
        getSignal,
        toWebRequest,
      });

      switch (plan.body.kind) {
        case "web-response": {
          await sendCustomWebResponse(
            req,
            res,
            plan.body.response,
            getSignal,
            gzipAsync
          );
          return;
        }
        case "empty": {
          res.writeHead(plan.status, plan.headers);
          res.end();
          return;
        }
        case "text": {
          await sendBufferedText(
            req,
            res,
            plan.status,
            plan.headers,
            plan.body.text,
            gzipAsync
          );
          return;
        }
        case "raw-json-array": {
          const { rawItems, trailingJson } = plan.body;
          if (!rawJsonArrayExceedsChars(rawItems, trailingJson)) {
            const text =
              rawItems.length === 0
                ? trailingJson
                  ? `[${trailingJson}]`
                  : "[]"
                : trailingJson
                  ? `[${rawItems.join(",")},${trailingJson}]`
                  : `[${rawItems.join(",")}]`;
            await sendBufferedText(
              req,
              res,
              plan.status,
              plan.headers,
              text,
              gzipAsync
            );
            return;
          }

          const acceptEnc = String(req.headers["accept-encoding"] ?? "");
          const useGzip =
            plan.status === 200 && acceptsGzipEncoding(acceptEnc);
          await streamLargeRawJsonArray(
            res,
            plan.status,
            plan.headers,
            rawItems,
            trailingJson,
            useGzip
          );
          return;
        }
        case "sse": {
          const sig = getSignal();
          res.writeHead(plan.status, plan.headers);
          res.flushHeaders();
          const reader = plan.body.stream.getReader();
          try {
            while (true) {
              const { done, value } = await reader.read();
              if (done) break;
              if (res.destroyed || sig.aborted) {
                await reader.cancel().catch(() => {});
                break;
              }
              const ok = await writeBackpressured(res, value);
              if (!ok) {
                await reader.cancel().catch(() => {});
                break;
              }
            }
          } finally {
            reader.releaseLock();
          }
          if (!res.writableEnded) {
            res.end();
          }
          return;
        }
      }
    } catch (err) {
      if (err instanceof PayloadTooLargeError) {
        if (!res.headersSent) {
          const payload = '{"error":"Payload too large"}';
          res.writeHead(413, {
            ...BASE_CORS_HEADERS,
            "content-type": "application/json; charset=utf-8",
            "content-length": String(payload.length),
          });
          res.end(payload);
        }
        req.destroy();
        return;
      }
      if (!res.headersSent) {
        res.statusCode = 500;
        res.setHeader("content-type", "application/json; charset=utf-8");
        res.end(
          JSON.stringify({
            message:
              err instanceof Error ? err.message : "Internal Server Error",
          })
        );
      } else if (!res.writableEnded) {
        res.end();
      }
    } finally {
      if (cleanupAbortListeners) {
        (cleanupAbortListeners as () => void)();
      }
    }
  });

  // Match reverse-proxy / CDN upstream idle timeouts (60s) to avoid 502 race conditions
  nodeServer.keepAliveTimeout = 65_000;
  nodeServer.headersTimeout = 66_000;

  nodeServer.on("connection", (sock) => {
    activeSockets.add(sock);
    sock.on("close", () => activeSockets.delete(sock));
  });

  try {
    await new Promise<void>((resolve, reject) => {
      nodeServer.once("error", reject);
      nodeServer.listen(requestedPort, hostname, () => resolve());
    });
  } catch (err) {
    abortController.abort();
    if (replicationLoopPromise) {
      await replicationLoopPromise.catch(() => {});
    }
    await cleanupStartupResources();
    throw err;
  }

  if (initialConnectPromise) {
    await Promise.race([
      initialConnectPromise,
      new Promise<void>((r) => setTimeout(r, 2000)),
    ]);
  }

  const drainTimeoutMs = config.drainTimeoutMs ?? 5_000;
  let stopPromise: Promise<void> | null = null;

  const addr = nodeServer.address();
  const actualPort =
    typeof addr === "object" && addr ? addr.port : requestedPort;

  return {
    port: actualPort,
    url: `http://${hostname}:${actualPort}`,
    handler,
    shapeManager,
    liveQueryManager,
    publicationManager,
    store,
    async stop() {
      if (stopPromise) return stopPromise;
      stopPromise = (async () => {
        // 1. Fail health checks so load balancers move on. New requests from here on
        //    get a fast 503 + `Connection: close`, and in-flight responses close their
        //    connection when done, so no client reuses a keep-alive socket we are
        //    about to close.
        draining = true;
        const toDrain = new Set(inFlight);
        for (const res of toDrain) {
          res.shouldKeepAlive = false;
          if (!res.headersSent) res.setHeader("connection", "close");
        }

        // 2. Answer pending long-polls and end SSE streams at each client's current offset.
        shapeManager.drainLiveRequests();
        liveQueryManager.drainLiveRequests();

        // 3. Wait for those responses to finish.
        const drainDeadline = Date.now() + drainTimeoutMs;
        const waitUntil = async (done: () => boolean, deadline: number) => {
          while (!done() && Date.now() < deadline) {
            let timer: ReturnType<typeof setTimeout> | undefined;
            await new Promise<void>((resolve) => {
              onRequestDone = resolve;
              timer = setTimeout(resolve, Math.max(0, deadline - Date.now()));
            });
            clearTimeout(timer);
            onRequestDone = null;
          }
        };
        await waitUntil(
          () => [...toDrain].every((r) => !inFlight.has(r)),
          drainDeadline
        );
        // Short grace so keep-alive clients that just got a response send their next
        // request now (and get the 503) instead of racing the socket close below.
        await new Promise((r) =>
          setTimeout(r, Math.max(0, Math.min(200, drainDeadline - Date.now())))
        );

        // 4. Stop listening, let the last 503s finish, then close what is left.
        const closed = new Promise<void>((resolve) =>
          nodeServer.close(() => resolve())
        );
        nodeServer.closeIdleConnections();
        await waitUntil(() => inFlight.size === 0, Math.min(drainDeadline, Date.now() + 500));
        for (const sock of activeSockets) {
          sock.destroy();
        }
        activeSockets.clear();
        await closed;

        // 5. End the replication stream after the last transaction is saved and acknowledged.
        abortController.abort();
        if (replicationLoopPromise) {
          await replicationLoopPromise.catch(() => {});
        }

        // 6. Release Postgres connections, then checkpoint and close SQLite.
        await publicationManager?.close().catch(() => {});
        await Promise.resolve(snapshotProvider.close?.()).catch(() => {});
        liveQueryManager.close();
        store.close?.();
      })();
      return stopPromise;
    },
  };
}

/**
 * Characters that end the authority of a URL or are forbidden in a `Host` header.
 */
const HOST_HEADER_FORBIDDEN = /[\x00-\x20\x7f/\\?#@]/;

/**
 * Builds the request URL from the request target and the `Host` header, or returns
 * `null` when either is malformed (answered with 400).
 *
 * Origin-form targets (`/path?query`) are appended directly to the origin rather than
 * resolved via `new URL(rawUrl, origin)` so `GET //evil.example/v1/shape` keeps
 * pathname `//evil.example/v1/shape` (404) instead of rewriting the authority.
 */
function parseRequestTarget(
  rawUrl: string,
  hostHeader: string | undefined,
  defaultOrigin: string,
  scheme: string
): URL | null {
  try {
    if (rawUrl.charCodeAt(0) === 47 /* "/" */) {
      if (hostHeader === undefined) return new URL(defaultOrigin + rawUrl);
      if (hostHeader === "" || HOST_HEADER_FORBIDDEN.test(hostHeader)) return null;
      return new URL(`${scheme}://${hostHeader}${rawUrl}`);
    }
    // Absolute-form (RFC 9112 section 3.2.2), as sent to a forward proxy.
    if (/^https?:\/\//i.test(rawUrl)) return new URL(rawUrl);
    return null;
  } catch {
    return null;
  }
}

function mergeVaryValue(
  existing: string | number | string[] | undefined,
  token: string
): string {
  if (existing === undefined || existing === "") return token;
  const prevStr = Array.isArray(existing)
    ? existing.join(", ")
    : String(existing);
  const lowerToken = token.toLowerCase();
  const hasToken = prevStr
    .split(",")
    .some((p) => p.trim().toLowerCase() === lowerToken);
  return hasToken ? prevStr : `${prevStr}, ${token}`;
}

async function sendCustomWebResponse(
  req: http.IncomingMessage,
  res: http.ServerResponse,
  webRes: Response,
  getSignal: () => AbortSignal,
  gzipAsyncFn: (
    buf: zlib.InputType,
    options?: zlib.ZlibOptions
  ) => Promise<Buffer>
): Promise<void> {
  res.statusCode = webRes.status;
  // `Headers.forEach` yields each `Set-Cookie` separately and `setHeader` replaces,
  // so forward `Set-Cookie` as an array via `getSetCookie()`.
  webRes.headers.forEach((v, k) => {
    if (k.toLowerCase() === "set-cookie") return;
    res.setHeader(k, v);
  });
  const cookies = webRes.headers.getSetCookie();
  if (cookies.length > 0) {
    res.setHeader("set-cookie", cookies);
  }
  if (!webRes.body) {
    res.end();
    return;
  }
  const contentType = (webRes.headers.get("content-type") ?? "").toLowerCase();
  if (contentType.includes("text/event-stream")) {
    const sig = getSignal();
    res.flushHeaders();
    const reader = webRes.body.getReader();
    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        if (res.destroyed || sig.aborted) {
          await reader.cancel().catch(() => {});
          break;
        }
        const ok = await writeBackpressured(res, value);
        if (!ok) {
          await reader.cancel().catch(() => {});
          break;
        }
      }
    } finally {
      reader.releaseLock();
    }
    if (!res.writableEnded) {
      res.end();
    }
    return;
  }
  const rawBuf = Buffer.from(await webRes.arrayBuffer());
  if (webRes.status === 200 && contentType.includes("application/json")) {
    res.setHeader("vary", mergeVaryValue(res.getHeader("vary"), "Accept-Encoding"));
    const acceptEnc = String(req.headers["accept-encoding"] ?? "");
    if (rawBuf.byteLength >= 1024 && acceptsGzipEncoding(acceptEnc)) {
      const compressed = await gzipAsyncFn(rawBuf, { level: 4 });
      res.setHeader("content-encoding", "gzip");
      res.setHeader("content-length", String(compressed.byteLength));
      res.end(compressed);
      return;
    }
  }
  res.setHeader("content-length", String(rawBuf.byteLength));
  res.end(rawBuf);
}

async function sendBufferedText(
  req: http.IncomingMessage,
  res: http.ServerResponse,
  status: number,
  headers: Record<string, string>,
  text: string,
  gzipAsyncFn: (
    buf: zlib.InputType,
    options?: zlib.ZlibOptions
  ) => Promise<Buffer>
): Promise<void> {
  const rawBuf = Buffer.from(text, "utf8");
  const contentType = headers["content-type"] ?? "";
  if (status === 200 && contentType.includes("application/json")) {
    headers["vary"] = mergeVaryValue(headers["vary"], "Accept-Encoding");
    const acceptEnc = String(req.headers["accept-encoding"] ?? "");
    if (rawBuf.byteLength >= 1024 && acceptsGzipEncoding(acceptEnc)) {
      const compressed = await gzipAsyncFn(rawBuf, { level: 4 });
      headers["content-encoding"] = "gzip";
      headers["content-length"] = String(compressed.byteLength);
      res.writeHead(status, headers);
      res.end(compressed);
      return;
    }
  }
  headers["content-length"] = String(rawBuf.byteLength);
  res.writeHead(status, headers);
  res.end(rawBuf);
}

async function writeBackpressured(
  writable: import("node:stream").Writable,
  chunk: string | Uint8Array
): Promise<boolean> {
  if (writable.destroyed || writable.writableEnded) return false;
  if (writable.write(chunk)) return true;
  return new Promise<boolean>((resolve) => {
    const onDrain = () => {
      cleanup();
      resolve(true);
    };
    const onAbort = () => {
      cleanup();
      resolve(false);
    };
    const cleanup = () => {
      writable.off("drain", onDrain);
      writable.off("close", onAbort);
      writable.off("error", onAbort);
    };
    writable.on("drain", onDrain);
    writable.on("close", onAbort);
    writable.on("error", onAbort);
  });
}

async function streamLargeRawJsonArray(
  res: http.ServerResponse,
  status: number,
  headers: Record<string, string>,
  rawItems: string[],
  trailingJson: string | null,
  useGzip: boolean
): Promise<void> {
  headers["vary"] = mergeVaryValue(headers["vary"], "Accept-Encoding");
  if (useGzip) {
    headers["content-encoding"] = "gzip";
  }
  res.writeHead(status, headers);

  if (useGzip) {
    const gzip = zlib.createGzip({
      level: 4,
      chunkSize: 256 * 1024,
    });
    gzip.on("error", () => {
      if (!res.destroyed) res.destroy();
    });
    const onResClose = () => {
      if (!gzip.destroyed) gzip.destroy();
    };
    res.on("close", onResClose);
    gzip.pipe(res);

    let completed = true;
    try {
      for (const sliceStr of yieldRawJsonArraySlices(rawItems, trailingJson)) {
        if (res.destroyed || gzip.destroyed) {
          completed = false;
          break;
        }
        const ok = await writeBackpressured(gzip, sliceStr);
        if (!ok) {
          completed = false;
          break;
        }
      }
      if (!completed) {
        if (!res.destroyed) res.destroy();
        return;
      }
      if (!res.destroyed && !gzip.destroyed) {
        await new Promise<void>((resolve) => {
          const onDone = () => {
            res.off("finish", onDone);
            res.off("close", onDone);
            resolve();
          };
          res.once("finish", onDone);
          res.once("close", onDone);
          gzip.end();
        });
      }
    } finally {
      res.off("close", onResClose);
      if (!gzip.destroyed) gzip.destroy();
    }
    return;
  }

  for (const sliceStr of yieldRawJsonArraySlices(rawItems, trailingJson)) {
    if (res.destroyed) return;
    const ok = await writeBackpressured(res, sliceStr);
    if (!ok) {
      if (!res.destroyed) res.destroy();
      return;
    }
  }
  if (!res.writableEnded) {
    res.end();
  }
}

function acceptsGzipEncoding(acceptEncoding: string): boolean {
  if (!acceptEncoding.includes("gzip")) return false;
  for (const part of acceptEncoding.split(",")) {
    const trimmed = part.trim().toLowerCase();
    if (trimmed === "gzip" || trimmed.startsWith("gzip;")) {
      return !/;\s*q\s*=\s*0(?:\.0+)?\s*$/.test(trimmed);
    }
  }
  return false;
}

async function runReplicationWithReconnect(opts: {
  databaseUrl: string;
  pgStreamFactory?: () => PgTransportStream | Promise<PgTransportStream>;
  slotName: string;
  publicationName: string;
  createSlotIfMissing: boolean;
  store: ShapeLogStore;
  shapeManager: ShapeManager;
  liveQueryManager: LiveQueryManager;
  signal: AbortSignal;
  onConnected: () => void;
  onDisconnected: () => void;
}): Promise<void> {
  let backoffMs = 200;

  while (!opts.signal.aborted) {
    const client = PostgresWireClient.fromUrl(
      opts.databaseUrl,
      true,
      opts.pgStreamFactory
    );
    try {
      await client.connect();
      await ensureSlotCanResume(client, opts);
      backoffMs = 200;
      opts.onConnected();
      const resumeLsn = opts.store.getLastAppliedLsn();
      await client.startLogicalReplication({
        slotName: opts.slotName,
        publicationName: opts.publicationName,
        startLsn: resumeLsn,
        createSlotIfMissing: opts.createSlotIfMissing,
        signal: opts.signal,
        seedRelations: [
          ...opts.shapeManager.getKnownRelations(),
          ...opts.liveQueryManager.getKnownRelations(),
        ],
        onAssemblerReady: (assembler) => {
          opts.shapeManager.attachAssembler(assembler);
          opts.liveQueryManager.attachAssembler(assembler);
        },
        onRelation: async (rel) => {
          await opts.shapeManager.handleObservedRelation(rel);
          opts.liveQueryManager.handleObservedRelation(rel);
        },
        onTransaction: async (tx) => {
          await opts.shapeManager.applyTransaction(tx);
          await opts.liveQueryManager.applyTransaction(tx);
        },
        onSchemaChange: (evt) => {
          opts.shapeManager.handleSchemaChange(evt);
          opts.liveQueryManager.handleSchemaChange(evt);
        },
      });
    } catch (err) {
      opts.onDisconnected();
      if (opts.signal.aborted) break;
      // During a rolling deploy the previous instance may still hold the replication
      // slot ("replication slot ... is active", SQLSTATE 55006). It releases the slot
      // as soon as it stops, so retry at a short fixed interval to take over quickly.
      const slotBusy =
        err instanceof Error &&
        (err.message.includes("55006") || /slot .* is active/i.test(err.message));
      const retryInMs = slotBusy ? 250 : backoffMs;
      console.error(
        JSON.stringify({
          level: "warn",
          msg: "replication stream failed, reconnecting",
          error: err instanceof Error ? err.message : String(err),
          retryInMs,
        })
      );
      await sleepWithAbort(retryInMs, opts.signal);
      if (!slotBusy) backoffMs = Math.min(backoffMs * 2, 10_000);
    } finally {
      await client.close().catch(() => {});
    }
  }
}

/**
 * Makes sure the slot still holds every change after the store's last applied LSN.
 * If it doesn't (lost, dropped or recreated slot), every shape is dropped so clients
 * refetch, and replication continues from a fresh slot instead of going silently
 * stale or retrying a dead slot forever.
 */
async function ensureSlotCanResume(
  client: PostgresWireClient,
  opts: {
    slotName: string;
    createSlotIfMissing: boolean;
    store: ShapeLogStore;
    shapeManager: ShapeManager;
    liveQueryManager: LiveQueryManager;
  }
): Promise<void> {
  const storedLsn = opts.store.getLastAppliedLsn();
  const check = await checkReplicationSlot(client, opts.slotName, storedLsn);
  const hasShapes = opts.store.listHandles().length > 0;

  if (check.kind === "ok") {
    if (storedLsn > 0n) return;
    // Nothing applied yet, so record where the slot starts. Later checks compare
    // against it and can spot a slot that was recreated while we were down.
    const baseline = check.confirmedFlushLsn ?? 0n;
    if (!hasShapes) {
      if (baseline > 0n) opts.store.setLastAppliedLsn(baseline);
      return;
    }
    // Shapes were stored before any position was recorded (snapshots only, or a
    // store from an older version). Continuity can't be proven, so start over.
    const dropped =
      opts.shapeManager.resetAllShapes(baseline) +
      opts.liveQueryManager.resetAllQueries(baseline);
    opts.store.setLastAppliedLsn(baseline);
    logSlotReset(
      `replication slot "${opts.slotName}" exists but the store has no recorded position to resume from`,
      dropped
    );
    return;
  }

  if (check.kind === "missing" && !opts.createSlotIfMissing) {
    throw new Error(describeSlotCheck(check, opts.slotName));
  }
  // A missing slot with no stored shapes is a normal first start. Create the slot
  // here so its starting point is recorded before any snapshot is persisted.
  if (check.kind === "missing" && !hasShapes && storedLsn === 0n) {
    opts.store.setLastAppliedLsn(
      await recreateReplicationSlot(client, opts.slotName)
    );
    return;
  }

  // Fix the new stream position first, then reset. Snapshots that start after the
  // reset are taken after the new slot exists; ones already in flight are retaken.
  const consistentPoint =
    check.kind === "gap"
      ? check.confirmedFlushLsn
      : await recreateReplicationSlot(client, opts.slotName);
  const dropped =
    opts.shapeManager.resetAllShapes(consistentPoint) +
    opts.liveQueryManager.resetAllQueries(consistentPoint);
  opts.store.setLastAppliedLsn(consistentPoint);
  logSlotReset(describeSlotCheck(check, opts.slotName), dropped);
}

function logSlotReset(reason: string, droppedShapes: number): void {
  console.error(
    JSON.stringify({
      level: "warn",
      msg: "replication slot cannot resume stored shapes; dropped them so clients refetch",
      reason,
      droppedShapes,
    })
  );
}

function sleepWithAbort(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted || ms <= 0) return Promise.resolve();
  return new Promise((resolve) => {
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal.addEventListener("abort", onAbort, { once: true });
  });
}
