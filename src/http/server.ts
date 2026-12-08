/**
 * Pure Node.js HTTP/2 + HTTP/1.1 & PostgreSQL WAL Replication Server (`node:http2`, `node:http`, `node:https`).
 */

import http from "node:http";
import http2 from "node:http2";
import https from "node:https";
import net from "node:net";
import { promisify } from "node:util";
import zlib from "node:zlib";
import { ShapeManager } from "../engine/shape-manager.ts";
import {
  BASE_CORS_HEADERS,
  baseCorsHeaders,
  parseCorsOrigins,
} from "./headers.ts";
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
  type ElectricHttpHandlerOptions,
} from "./handler.ts";
import {
  loadElectricAuthFile,
  normalizeElectricAuth,
  type ElectricAuthConfig,
  type NormalizedElectricAuth,
} from "./auth.ts";
import { createDashboard, type ElectricDashboard } from "./dashboard.ts";

export interface ElectricTlsConfig {
  cert: string | Buffer;
  key: string | Buffer;
}

export interface ElectricServerConfig {
  port?: number;
  hostname?: string;
  listenHttp?: boolean;
  /** Optional TLS certificate + private key. Enables HTTPS with ALPN HTTP/2 (`h2`) + HTTP/1.1 fallback. */
  tls?: ElectricTlsConfig;
  /** Enable native HTTP/2 (`h2` over TLS, and `h2c` cleartext prior-knowledge alongside HTTP/1.1). Defaults to `true`. */
  http2?: boolean;
  /** HTTP/1.1 keep-alive idle socket timeout in ms (default: `65_000`). */
  keepAliveTimeoutMs?: number;
  /** Maximum time in ms allowed to receive complete request headers (default: `66_000`). */
  headersTimeoutMs?: number;
  /** Maximum time in ms allowed to receive a complete HTTP/1.1 request body (default: `300_000`). */
  requestTimeoutMs?: number;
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
  store?: ShapeLogStore;
  snapshotProvider?: SnapshotProvider;
  useSnapshotWorkerPool?: boolean;
  snapshotWorkerPoolSize?: number;
  snapshotBatchSize?: number;
  onShapeError?: (handle: string, error: Error) => void;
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
  shapeTtlMs?: number;
  maxShapes?: number;
  /** See `ShapeManagerOptions.maxShapesGraceMs` (default 5000). */
  maxShapesGraceMs?: number;
  auth?: ElectricAuthConfig;
  authFile?: string;
  corsOrigin?: string | readonly string[];
  authorizeRequest?: ElectricHttpHandlerOptions["authorizeRequest"];
  /**
   * How long `stop()` waits for in-flight HTTP requests to finish after waking live
   * requests, before closing the remaining sockets (default 5000 ms).
   */
  drainTimeoutMs?: number;
  /**
   * Built-in dashboard at `/dashboard`, gated by `secret`. Defaults to on when a `secret` is set and
   * off otherwise (pass `true` to serve it without a secret, e.g. local development).
   */
  dashboard?: boolean | { basePath?: string };
}

export interface RunningElectricServer {
  readonly port: number;
  readonly url: string;
  readonly handler: (request: Request) => Promise<Response>;
  readonly shapeManager: ShapeManager;
  readonly publicationManager?: PublicationManager;
  readonly store: ShapeLogStore;
  readonly dashboard?: ElectricDashboard;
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
      cacheSizeMb: envNumber("ELECTRIC_SQLITE_CACHE_MB"),
      mmapSizeMb: envNumber("ELECTRIC_SQLITE_MMAP_MB"),
      lockTimeoutMs: config.sqliteLockTimeoutMs,
    });
  // ELECTRIC_SNAPSHOT_WORKERS=0 runs snapshots on the main thread, which saves a
  // V8 isolate per worker on small machines.
  const workerPoolSize =
    config.snapshotWorkerPoolSize ?? envNumber("ELECTRIC_SNAPSHOT_WORKERS");
  const useWorkerPool =
    config.useSnapshotWorkerPool ??
    (Boolean(config.databaseUrl && !config.pgStreamFactory) &&
      workerPoolSize !== 0);

  const snapshotProvider: SnapshotProvider | null =
    config.snapshotProvider ??
    (config.databaseUrl
      ? useWorkerPool
        ? new WorkerSnapshotProvider({
            databaseUrl: config.databaseUrl,
            poolSize: workerPoolSize,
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
  // The ShapeManager is built after the PublicationManager it depends on, so the
  // removal hook reaches it through this late-bound reference.
  let shapeManagerForRemovals: ShapeManager | undefined;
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
          },
        })
      : undefined);

  if (publicationManager) {
    await publicationManager.ensurePublicationExists();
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

  const shapeTtlMs =
    config.shapeTtlMs ??
    (process.env.ELECTRIC_SHAPE_TTL_SECONDS
      ? Number(process.env.ELECTRIC_SHAPE_TTL_SECONDS) * 1000
      : undefined);
  const maxShapes =
    config.maxShapes ??
    (process.env.ELECTRIC_MAX_SHAPES
      ? Number(process.env.ELECTRIC_MAX_SHAPES)
      : undefined);

  const shapeManager = new ShapeManager({
    store,
    snapshotProvider,
    publicationManager,
    chunkBytesThreshold,
    snapshotBatchSize: config.snapshotBatchSize,
    stackId: config.stackId,
    autoCompactThreshold: config.autoCompactThreshold,
    autoCompactKeepTail: config.autoCompactKeepTail,
    shapeTtlMs,
    maxShapes,
    maxShapesGraceMs: config.maxShapesGraceMs,
    onShapeError: config.onShapeError,
    deferPublicationRestore: true,
  });
  shapeManagerForRemovals = shapeManager;

  // Re-register rehydrated shapes before replication starts, so the publication keeps
  // their tables (and shapes whose table went missing get a clean 409 resync).
  await shapeManager.restorePublication().catch((err) => {
    console.error(
      JSON.stringify({
        level: "error",
        msg: "failed to restore publication tables for persisted shapes",
        error: err instanceof Error ? err.message : String(err),
      })
    );
  });

  let evictionTimer: ReturnType<typeof setInterval> | null = null;
  const sweepIntervals: number[] = [];
  if (shapeTtlMs && shapeTtlMs > 0) {
    sweepIntervals.push(Math.min(Math.max(Math.floor(shapeTtlMs / 4), 1000), 60_000));
  }
  // `maxShapes` is only enforced when a shape is created, and it leaves alone any shape
  // used within the grace window. Without a sweep, a burst of shapes created inside that
  // window would stay over the cap until the next shape is created, which may be never.
  const maxShapesGraceMs = config.maxShapesGraceMs ?? 5000;
  if (maxShapes && maxShapes > 0 && maxShapesGraceMs > 0) {
    sweepIntervals.push(Math.min(Math.max(maxShapesGraceMs, 1000), 5000));
  }
  if (sweepIntervals.length > 0) {
    const sweepMs = Math.min(...sweepIntervals);
    evictionTimer = setInterval(() => {
      try {
        shapeManager.evictStaleShapes();
      } catch {
        // An exception thrown from a timer is an uncaught exception: a failed sweep must
        // not take the server down. The next sweep tries again.
      }
    }, sweepMs);
    evictionTimer.unref?.();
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

  // Set by stop() on the listening server; health checks report it.
  let draining = false;

  const resolvedAuth: NormalizedElectricAuth | undefined = config.auth
    ? normalizeElectricAuth(config.auth)
    : config.authFile
      ? await loadElectricAuthFile(config.authFile)
      : undefined;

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
    isHealthy: () => replicationConnected && !draining,
    auth: resolvedAuth,
    corsOrigin: config.corsOrigin,
    authorizeRequest: config.authorizeRequest,
  };

  const shapeHandler = createElectricHttpHandler(handlerOptions);
  const coreHandler = createElectricCoreHandler(handlerOptions);

  const activeSockets = new Set<net.Socket>();
  const dashboard =
    (config.dashboard ?? Boolean(config.secret)) !== false
      ? createDashboard({
          shapeManager,
          store,
          secret: config.secret,
          basePath: typeof config.dashboard === "object" ? config.dashboard.basePath : undefined,
          sqlitePath: config.store ? undefined : (config.sqlitePath ?? ":memory:"),
          databaseUrl: config.databaseUrl,
          pgStreamFactory: config.pgStreamFactory,
          slotName: config.slotName ?? "electric_ts_slot",
          publicationName,
          isReplicationConnected: () => replicationConnected,
          getOpenConnections: () => activeSockets.size,
        })
      : undefined;
  const handler = dashboard
    ? async (request: Request) => (await dashboard.handle(request)) ?? shapeHandler(request)
    : shapeHandler;

  const hostname = config.hostname ?? "127.0.0.1";
  const requestedPort = config.port ?? 3000;
  const isTls = Boolean(config.tls);
  const scheme = isTls ? "https" : "http";
  const enableHttp2 = config.http2 ?? true;

  if (config.listenHttp === false) {
    if (initialConnectPromise) {
      await Promise.race([
        initialConnectPromise,
        new Promise<void>((r) => setTimeout(r, 2000)),
      ]);
    }
    return {
      port: 0,
      url: `${scheme}://${hostname}:${requestedPort}`,
      handler,
      shapeManager,
      publicationManager,
      store,
      dashboard,
      async stop() {
        if (evictionTimer) {
          clearInterval(evictionTimer);
          evictionTimer = null;
        }
        dashboard?.close();
        shapeManager.drainLiveRequests();
        abortController.abort();
        if (replicationLoopPromise) {
          await replicationLoopPromise.catch(() => {});
        }
        await publicationManager?.close().catch(() => {});
        await Promise.resolve(snapshotProvider.close?.()).catch(() => {});
        store.close?.();
      },
    };
  }

  const gzipAsync = promisify(zlib.gzip);
  const allowedCorsOrigins = parseCorsOrigins(config.corsOrigin);
  // Without an origin allowlist every response shares the frozen wildcard headers.
  const corsHeadersFor = (
    req: http.IncomingMessage | http2.Http2ServerRequest
  ): Readonly<Record<string, string>> =>
    allowedCorsOrigins
      ? baseCorsHeaders(
          typeof req.headers.origin === "string" ? req.headers.origin : null,
          allowedCorsOrigins
        )
      : BASE_CORS_HEADERS;

  const inFlight = new Set<CompatServerResponse>();
  let onRequestDone: (() => void) | null = null;
  const handleNodeRequest = async (
    req: http.IncomingMessage | http2.Http2ServerRequest,
    rawRes: http.ServerResponse | http2.Http2ServerResponse
  ): Promise<void> => {
    const res: CompatServerResponse = rawRes;
    // HTTP/2 responses must not carry connection headers (RFC 9113 §8.2.2); stop()
    // tells HTTP/2 sessions to go away instead of sending `Connection: close`.
    const isH2 = req.httpVersionMajor >= 2;
    let resClosed = false;
    inFlight.add(res);
    res.once("close", () => {
      resClosed = true;
      inFlight.delete(res);
      onRequestDone?.();
    });
    if (draining && !(req.method === "GET" && req.url?.startsWith("/v1/health"))) {
      // Requests that arrive while draining get a quick 503 the Electric client retries
      // with backoff, and the connection closes so the retry goes to the next instance.
      const body = '{"message":"Server is shutting down, retry shortly"}';
      const headers: Record<string, string> = {
        ...corsHeadersFor(req),
        "retry-after": "1",
        "cache-control": "no-store",
        "content-type": "application/json; charset=utf-8",
        "content-length": String(Buffer.byteLength(body)),
      };
      if (!isH2) {
        res.shouldKeepAlive = false;
        headers["connection"] = "close";
      }
      res.writeHead(503, headers);
      res.end(body);
      return;
    }
    if (draining && !isH2) {
      res.shouldKeepAlive = false;
      res.setHeader("connection", "close");
    }
    let cleanupAbortListeners: (() => void) | null = null;
    let rejectOversizedBody: (() => boolean) | null = null;
    try {
      const method = req.method ?? "GET";
      const rawUrl = req.url ?? "/";

      // The dashboard serves its own routes and counts live shape requests.
      if (dashboard) {
        const handled = dashboard.handleNode(req, res);
        if (handled === true || (handled !== false && (await handled))) return;
      }

      // Zero-allocation fast paths for CORS preflight & health probes
      if (method === "OPTIONS") {
        res.writeHead(204, corsHeadersFor(req));
        res.end();
        return;
      }
      if (
        !resolvedAuth?.onRequest &&
        method === "GET" &&
        (rawUrl === "/v1/health" || rawUrl.startsWith("/v1/health?"))
      ) {
        const body = draining
          ? '{"status":"draining"}'
          : replicationConnected
            ? '{"status":"active"}'
            : '{"status":"starting"}';
        res.writeHead(replicationConnected && !draining ? 200 : 503, {
          ...corsHeadersFor(req),
          "content-type": "application/json; charset=utf-8",
          "content-length": String(body.length),
        });
        res.end(body);
        return;
      }

      // HTTP/2 sends the host in the `:authority` pseudo-header.
      const authority =
        typeof req.headers[":authority"] === "string"
          ? req.headers[":authority"]
          : undefined;
      const parsedUrl = parseRequestTarget(
        rawUrl,
        req.headers.host ?? authority,
        `${scheme}://${hostname}:${requestedPort}`,
        scheme
      );
      if (!parsedUrl) {
        const body = '{"message":"Invalid request target or Host header"}';
        res.writeHead(400, {
          ...corsHeadersFor(req),
          "content-type": "application/json; charset=utf-8",
          "content-length": String(body.length),
        });
        res.end(body);
        return;
      }

      let reqAbort: AbortController | null = null;
      const getSignal = (): AbortSignal => {
        if (!reqAbort) {
          const controller = new AbortController();
          reqAbort = controller;
          const onClose = () => {
            if (!res.writableEnded) {
              controller.abort();
            }
          };
          const h2Stream = "stream" in req ? req.stream : undefined;
          req.on("aborted", onClose);
          res.on("close", onClose);
          h2Stream?.on("aborted", onClose);
          h2Stream?.on("close", onClose);
          cleanupAbortListeners = () => {
            req.off("aborted", onClose);
            res.off("close", onClose);
            h2Stream?.off("aborted", onClose);
            h2Stream?.off("close", onClose);
          };
          // The client may have gone away before anything asked for the signal.
          if (resClosed) onClose();
        }
        return reqAbort.signal;
      };

      const MAX_REQUEST_BODY_BYTES = 1024 * 1024; // 1 MiB
      let payloadTooLarge = false;
      const sendPayloadTooLarge = () => {
        const payload = JSON.stringify({ error: "Payload too large" });
        res.writeHead(413, {
          ...corsHeadersFor(req),
          "content-type": "application/json; charset=utf-8",
          "content-length": String(Buffer.byteLength(payload)),
        });
        res.end(payload);
        // Stop reading the rest of the upload: HTTP/2 resets just this stream once
        // the response is flushed, HTTP/1.1 has to drop the connection.
        if ("stream" in req) {
          req.stream.close();
        } else {
          req.destroy();
        }
      };
      rejectOversizedBody = () => {
        if (!payloadTooLarge || res.headersSent) return false;
        sendPayloadTooLarge();
        return true;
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
            // The core handler turns body read errors into a 400, so flag the
            // oversized body here and answer 413 once the handler returns.
            payloadTooLarge = true;
            throw new Error("Payload too large");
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

      // Pre-read POST body before invoking `authorizeRequest` if needed so `toWebRequest()` stays synchronous
      if (
        (config.authorizeRequest || resolvedAuth) &&
        method !== "GET" &&
        method !== "HEAD" &&
        method !== "DELETE"
      ) {
        await readBodyBuffer();
      }

      let lazyWebReq: Request | null = null;
      const plan = await coreHandler({
        method,
        url: parsedUrl,
        getHeader(lowerName) {
          const val = req.headers[lowerName];
          if (val === undefined) {
            return lowerName === "host" && authority ? authority : null;
          }
          return Array.isArray(val) ? val.join(", ") : val;
        },
        async readBodyText() {
          const buf = await readBodyBuffer();
          return buf.toString("utf8");
        },
        getSignal,
        toWebRequest() {
          if (!lazyWebReq) {
            const headersInit = new Headers();
            for (const [k, v] of Object.entries(req.headers)) {
              // Skip HTTP/2 pseudo-headers (`:method`, `:path`, `:scheme`, `:authority`)
              if (k.startsWith(":")) continue;
              if (Array.isArray(v)) {
                for (const item of v) headersInit.append(k, item);
              } else if (v !== undefined) {
                headersInit.set(k, v);
              }
            }
            if (authority && !headersInit.has("host")) {
              headersInit.set("host", authority);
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
        },
      });
      if (rejectOversizedBody()) return;

      const planHeaders = isH2
        ? withoutHttp2ForbiddenHeaders(plan.headers)
        : plan.headers;
      const isClosed = () => resClosed;

      switch (plan.body.kind) {
        case "web-response": {
          await sendCustomWebResponse(res, plan.body.response, isH2);
          return;
        }
        case "empty": {
          res.writeHead(plan.status, planHeaders);
          res.end();
          return;
        }
        case "text": {
          await sendBufferedText(
            req,
            res,
            plan.status,
            planHeaders,
            plan.body.text,
            gzipAsync
          );
          return;
        }
        case "raw-json-array": {
          const { rawItems, trailingJson } = plan.body;
          if (rawItems.length <= 512) {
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
              planHeaders,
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
            isClosed,
            plan.status,
            planHeaders,
            rawItems,
            trailingJson,
            useGzip
          );
          return;
        }
        case "sse": {
          const sig = getSignal();
          res.writeHead(plan.status, planHeaders);
          res.flushHeaders?.();
          const reader = plan.body.stream.getReader();
          try {
            while (true) {
              const { done, value } = await reader.read();
              if (done) break;
              if (resClosed || sig.aborted) {
                await reader.cancel().catch(() => {});
                break;
              }
              res.write(value);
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
      if (rejectOversizedBody?.()) return;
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
  };

  const activeH2Sessions = new Set<http2.ServerHttp2Session>();
  const keepAliveTimeoutMs = config.keepAliveTimeoutMs ?? 65_000;
  const headersTimeoutMs = config.headersTimeoutMs ?? 66_000;
  const requestTimeoutMs = config.requestTimeoutMs ?? 300_000;
  const trackSocket = (sock: net.Socket) => {
    activeSockets.add(sock);
    sock.on("close", () => activeSockets.delete(sock));
  };
  const trackH2Session = (session: http2.ServerHttp2Session) => {
    activeH2Sessions.add(session);
    session.on("close", () => activeH2Sessions.delete(session));
  };

  let listenerServer: net.Server;
  if (config.tls) {
    if (enableHttp2) {
      const h2Secure = http2.createSecureServer(
        {
          key: config.tls.key,
          cert: config.tls.cert,
          allowHTTP1: true,
        },
        handleNodeRequest
      );
      (
        h2Secure as unknown as {
          keepAliveTimeout?: number;
          headersTimeout?: number;
          requestTimeout?: number;
        }
      ).keepAliveTimeout = keepAliveTimeoutMs;
      (
        h2Secure as unknown as {
          headersTimeout?: number;
          requestTimeout?: number;
        }
      ).headersTimeout = headersTimeoutMs;
      (
        h2Secure as unknown as {
          requestTimeout?: number;
        }
      ).requestTimeout = requestTimeoutMs;
      h2Secure.on("connection", trackSocket);
      h2Secure.on("secureConnection", trackSocket);
      h2Secure.on("session", trackH2Session);
      listenerServer = h2Secure as unknown as net.Server;
    } else {
      const h1Secure = https.createServer(
        {
          key: config.tls.key,
          cert: config.tls.cert,
        },
        handleNodeRequest
      );
      h1Secure.keepAliveTimeout = keepAliveTimeoutMs;
      h1Secure.headersTimeout = headersTimeoutMs;
      h1Secure.requestTimeout = requestTimeoutMs;
      h1Secure.on("connection", trackSocket);
      h1Secure.on("secureConnection", trackSocket);
      listenerServer = h1Secure;
    }
  } else if (enableHttp2) {
    listenerServer = createCleartextHttp1And2Server({
      onRequest: handleNodeRequest,
      trackSocket,
      trackH2Session,
      keepAliveTimeoutMs,
      headersTimeoutMs,
      requestTimeoutMs,
    });
  } else {
    const h1Server = http.createServer(handleNodeRequest);
    h1Server.keepAliveTimeout = keepAliveTimeoutMs;
    h1Server.headersTimeout = headersTimeoutMs;
    h1Server.requestTimeout = requestTimeoutMs;
    h1Server.on("connection", trackSocket);
    listenerServer = h1Server;
  }

  await new Promise<void>((resolve, reject) => {
    listenerServer.once("error", reject);
    listenerServer.listen(requestedPort, hostname, () => resolve());
  });

  if (initialConnectPromise) {
    await Promise.race([
      initialConnectPromise,
      new Promise<void>((r) => setTimeout(r, 2000)),
    ]);
  }

  const drainTimeoutMs = config.drainTimeoutMs ?? 5_000;
  let stopPromise: Promise<void> | null = null;

  const addr = listenerServer.address();
  const actualPort =
    typeof addr === "object" && addr ? addr.port : requestedPort;

  return {
    port: actualPort,
    url: `${scheme}://${hostname}:${actualPort}`,
    handler,
    shapeManager,
    publicationManager,
    store,
    dashboard,
    async stop() {
      if (stopPromise) return stopPromise;
      stopPromise = (async () => {
        // 1. Fail health checks so load balancers move on. New requests from here on
        //    get a fast 503 + `Connection: close`, and in-flight responses close their
        //    connection when done, so no client reuses a keep-alive socket we are
        //    about to close. HTTP/2 sessions get GOAWAY instead: streams already open
        //    may finish, and the client opens its next stream on a new connection.
        draining = true;
        const toDrain = new Set(inFlight);
        for (const res of toDrain) {
          if (res.shouldKeepAlive === undefined) continue; // HTTP/2
          res.shouldKeepAlive = false;
          if (!res.headersSent) res.setHeader("connection", "close");
        }
        for (const session of activeH2Sessions) {
          session.close();
        }

        // 2. Answer pending long-polls and end SSE streams at each client's current offset.
        shapeManager.drainLiveRequests();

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
        const closed = new Promise<void>((resolve) => {
          if (!listenerServer.listening) {
            resolve();
            return;
          }
          listenerServer.close(() => resolve());
        });
        (
          listenerServer as { closeIdleConnections?: () => void }
        ).closeIdleConnections?.();
        for (const session of activeH2Sessions) {
          session.close();
        }
        await waitUntil(() => inFlight.size === 0, Math.min(drainDeadline, Date.now() + 500));
        for (const session of activeH2Sessions) {
          session.destroy();
        }
        activeH2Sessions.clear();
        for (const sock of activeSockets) {
          sock.destroy();
        }
        activeSockets.clear();
        await closed;

        // 5. End the replication stream after the last transaction is saved and acknowledged.
        if (evictionTimer) {
          clearInterval(evictionTimer);
          evictionTimer = null;
        }
        dashboard?.close();
        abortController.abort();
        if (replicationLoopPromise) {
          await replicationLoopPromise.catch(() => {});
        }

        // 6. Release Postgres connections, then checkpoint and close SQLite.
        await publicationManager?.close().catch(() => {});
        await Promise.resolve(snapshotProvider.close?.()).catch(() => {});
        store.close?.();
      })();
      return stopPromise;
    },
  };
}

/**
 * Common subset of `http.ServerResponse` and `http2.Http2ServerResponse` so
 * overloaded method unions (`writeHead`, `write`, `end`) typecheck under strict TS.
 */
interface CompatServerResponse {
  statusCode: number;
  readonly headersSent: boolean;
  readonly writableEnded: boolean;
  readonly destroyed: boolean;
  setHeader(name: string, value: number | string | readonly string[]): unknown;
  writeHead(
    statusCode: number,
    headers?: http.OutgoingHttpHeaders
  ): unknown;
  flushHeaders?(): void;
  write(chunk: Uint8Array | string): boolean;
  end(chunk?: Uint8Array | string): unknown;
  on(event: "close", listener: () => void): unknown;
  once(event: "close", listener: () => void): unknown;
  off(event: "close", listener: () => void): unknown;
  /** HTTP/1.1 only (`http.ServerResponse`). */
  shouldKeepAlive?: boolean;
}

/**
 * RFC 9113 §8.2.2 forbids connection-specific HTTP/1.1 headers in HTTP/2 responses.
 */
const HTTP2_FORBIDDEN_RESPONSE_HEADERS = new Set([
  "connection",
  "keep-alive",
  "proxy-connection",
  "transfer-encoding",
  "upgrade",
]);

/** Plan headers use lowercase names, so a plain key lookup is enough. */
function withoutHttp2ForbiddenHeaders(
  headers: Record<string, string>
): Record<string, string> {
  let out = headers;
  for (const name of HTTP2_FORBIDDEN_RESPONSE_HEADERS) {
    if (name in out) {
      if (out === headers) out = { ...headers };
      delete out[name];
    }
  }
  return out;
}

/**
 * First 14 bytes of the RFC 9113 §3.4 HTTP/2 client connection preface
 * (`"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"`). `PRI` is reserved so no valid HTTP/1.1
 * request can start with these bytes.
 */
const H2_PREFACE_PREFIX = Buffer.from("PRI * HTTP/2.0");

function sendHttp1TimeoutAndDestroy(
  socket: net.Socket,
  res?: http.ServerResponse
): void {
  if (socket.destroyed) return;
  if (res && !res.headersSent && !res.writableEnded) {
    res.writeHead(408, {
      connection: "close",
      "content-length": "0",
    });
    res.end(() => {
      if (!socket.destroyed) socket.destroy();
    });
    setTimeout(() => {
      if (!socket.destroyed) socket.destroy();
    }, 50).unref?.();
    return;
  }
  if (socket.writable) {
    socket.write(
      "HTTP/1.1 408 Request Timeout\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
      () => {
        if (!socket.destroyed) socket.destroy();
      }
    );
    setTimeout(() => {
      if (!socket.destroyed) socket.destroy();
    }, 50).unref?.();
  } else {
    socket.destroy();
  }
}

interface Http1SocketTimeoutController {
  onRequest(req: http.IncomingMessage, res: http.ServerResponse): void;
}

/**
 * Multiplexes cleartext HTTP/2 (`h2c` prior knowledge) and HTTP/1.1 onto a single
 * TCP listener by peeking the initial bytes on each incoming socket.
 *
 * Because `h1Server` receives handed-off sockets via `emit("connection")` without
 * calling `h1Server.listen()`, Node does not run its internal `ConnectionsList`
 * interval on `h1Server`; we therefore enforce `headersTimeoutMs`, `requestTimeoutMs`,
 * and `keepAliveTimeoutMs` explicitly per handed-off socket.
 */
function createCleartextHttp1And2Server(opts: {
  onRequest: (
    req: http.IncomingMessage | http2.Http2ServerRequest,
    res: http.ServerResponse | http2.Http2ServerResponse
  ) => void;
  trackSocket: (sock: net.Socket) => void;
  trackH2Session: (session: http2.ServerHttp2Session) => void;
  keepAliveTimeoutMs: number;
  headersTimeoutMs: number;
  requestTimeoutMs: number;
}): net.Server {
  const h1Server = http.createServer(opts.onRequest);
  h1Server.keepAliveTimeout = opts.keepAliveTimeoutMs;
  h1Server.headersTimeout = opts.headersTimeoutMs;
  h1Server.requestTimeout = opts.requestTimeoutMs;

  const h1SocketControllers = new WeakMap<
    net.Socket,
    Http1SocketTimeoutController
  >();
  h1Server.on("request", (req, res) => {
    h1SocketControllers.get(req.socket)?.onRequest(req, res);
  });

  const attachHttp1Timeouts = (
    socket: net.Socket,
    initialHeadersBudgetMs: number
  ) => {
    let inFlightRequests = 0;
    let awaitingHeaders = true;
    let headersTimer: ReturnType<typeof setTimeout> | null = null;
    let idlePollTimer: ReturnType<typeof setTimeout> | null = null;
    let bytesReadAtIdle = 0;

    const clearSocketTimers = () => {
      if (headersTimer) {
        clearTimeout(headersTimer);
        headersTimer = null;
      }
      if (idlePollTimer) {
        clearTimeout(idlePollTimer);
        idlePollTimer = null;
      }
    };

    const startHeadersTimer = (budgetMs: number) => {
      if (headersTimer) clearTimeout(headersTimer);
      awaitingHeaders = true;
      headersTimer = setTimeout(() => {
        headersTimer = null;
        if (awaitingHeaders && inFlightRequests === 0 && !socket.destroyed) {
          sendHttp1TimeoutAndDestroy(socket);
        }
      }, budgetMs);
      headersTimer.unref?.();
    };

    const scheduleKeepAliveWatch = (idleStartedAt: number) => {
      if (idlePollTimer) clearTimeout(idlePollTimer);
      const pollStepMs = Math.max(
        10,
        Math.min(
          Math.floor(
            Math.min(opts.headersTimeoutMs, opts.keepAliveTimeoutMs) / 2
          ) || 10,
          1_000
        )
      );
      idlePollTimer = setTimeout(() => {
        idlePollTimer = null;
        if (socket.destroyed || inFlightRequests > 0 || awaitingHeaders) return;
        // Node's C++ `llhttp` consumes follow-up keep-alive requests directly off
        // `socket._handle`, incrementing `socket.bytesRead` without emitting JS `'data'`.
        if (socket.bytesRead > bytesReadAtIdle) {
          startHeadersTimer(opts.headersTimeoutMs);
          return;
        }
        if (Date.now() - idleStartedAt >= opts.keepAliveTimeoutMs) {
          socket.destroy();
          return;
        }
        scheduleKeepAliveWatch(idleStartedAt);
      }, pollStepMs);
      idlePollTimer.unref?.();
    };

    h1SocketControllers.set(socket, {
      onRequest(req, res) {
        awaitingHeaders = false;
        clearSocketTimers();
        inFlightRequests++;

        let bodyTimer: ReturnType<typeof setTimeout> | null = null;
        const clearBodyTimer = () => {
          if (bodyTimer) {
            clearTimeout(bodyTimer);
            bodyTimer = null;
          }
        };

        if (!req.complete && opts.requestTimeoutMs > 0) {
          bodyTimer = setTimeout(() => {
            bodyTimer = null;
            if (!req.complete && !socket.destroyed) {
              sendHttp1TimeoutAndDestroy(socket, res);
            }
          }, opts.requestTimeoutMs);
          bodyTimer.unref?.();
          req.once("end", clearBodyTimer);
        }

        let finished = false;
        const onResDone = () => {
          if (finished) return;
          finished = true;
          clearBodyTimer();
          inFlightRequests = Math.max(0, inFlightRequests - 1);
          if (inFlightRequests === 0 && !socket.destroyed) {
            bytesReadAtIdle = socket.bytesRead;
            scheduleKeepAliveWatch(Date.now());
          }
        };
        res.once("finish", onResDone);
        res.once("close", onResDone);
      },
    });

    const onData = () => {
      if (inFlightRequests === 0 && !awaitingHeaders) {
        if (idlePollTimer) {
          clearTimeout(idlePollTimer);
          idlePollTimer = null;
        }
        startHeadersTimer(opts.headersTimeoutMs);
      }
    };

    socket.on("data", onData);
    socket.once("close", () => {
      clearSocketTimers();
      socket.removeListener("data", onData);
    });

    startHeadersTimer(initialHeadersBudgetMs);
  };

  const h2cServer = http2.createServer(opts.onRequest);
  h2cServer.on("session", (session) => {
    opts.trackH2Session(session);
    // Ensure half-opened h2c connections that stall before completing SETTINGS don't linger
    let settingsReceived = false;
    const handshakeTimer = setTimeout(() => {
      if (!settingsReceived && !session.destroyed) {
        session.destroy();
      }
    }, opts.headersTimeoutMs);
    handshakeTimer.unref?.();
    session.once("remoteSettings", () => {
      settingsReceived = true;
      clearTimeout(handshakeTimer);
    });
    session.once("close", () => {
      clearTimeout(handshakeTimer);
    });
  });

  return net.createServer((socket) => {
    opts.trackSocket(socket);
    const connectedAt = Date.now();

    let pending: Buffer | null = null;
    let handedOff = false;

    const cleanupPeek = () => {
      clearTimeout(idleTimer);
      socket.removeListener("readable", onReadable);
      socket.removeListener("error", onPreHandoffError);
      socket.removeListener("close", cleanupPeek);
    };

    const onPreHandoffError = () => {
      cleanupPeek();
      socket.destroy();
    };

    const idleTimer = setTimeout(() => {
      if (!handedOff) {
        const hadPartialBytes = pending !== null && pending.length > 0;
        cleanupPeek();
        if (hadPartialBytes) {
          sendHttp1TimeoutAndDestroy(socket);
        } else {
          socket.destroy();
        }
      }
    }, opts.headersTimeoutMs);
    idleTimer.unref?.();

    const handoff = (
      target: http.Server | http2.Http2Server,
      buf: Buffer
    ) => {
      handedOff = true;
      cleanupPeek();
      if (target === h1Server) {
        const remainingHeadersMs = Math.max(
          1,
          opts.headersTimeoutMs - (Date.now() - connectedAt)
        );
        attachHttp1Timeouts(socket, remainingHeadersMs);
      }
      socket.unshift(buf);
      target.emit("connection", socket);
    };

    const onReadable = () => {
      const chunk = socket.read() as Buffer | null;
      if (!chunk) return;
      const buf = pending ? Buffer.concat([pending, chunk]) : chunk;
      const checkLen = Math.min(buf.length, H2_PREFACE_PREFIX.length);
      for (let i = 0; i < checkLen; i++) {
        if (buf[i] !== H2_PREFACE_PREFIX[i]) {
          handoff(h1Server, buf);
          return;
        }
      }
      if (buf.length >= H2_PREFACE_PREFIX.length) {
        handoff(h2cServer, buf);
        return;
      }
      pending = buf;
    };

    socket.on("error", onPreHandoffError);
    socket.on("close", cleanupPeek);
    socket.on("readable", onReadable);
  });
}


/**
 * Characters that end the authority of a URL. A `Host` value containing one of
 * them would change the path or query of `${scheme}://${host}${target}`.
 */
const HOST_HEADER_FORBIDDEN = /[\s/\\?#@]/;

/**
 * Builds the request URL from the request target and the `Host` header (or
 * HTTP/2 `:authority`), or returns `null` when either is malformed (the caller
 * answers 400).
 *
 * An origin-form target (`/path?query`) is appended to the origin, never
 * resolved against it: `new URL("//evil.example/v1/shape", origin)` reads
 * `evil.example` as the authority and yields pathname `/v1/shape`, so a path
 * that a fronting proxy saw as `//evil.example/v1/shape` would be served as
 * `/v1/shape`. Appended, the pathname stays `//evil.example/v1/shape`.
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

async function sendCustomWebResponse(
  res: CompatServerResponse,
  webRes: Response,
  isH2: boolean
): Promise<void> {
  res.statusCode = webRes.status;
  // `Headers.forEach` yields each `Set-Cookie` as its own entry and `setHeader`
  // replaces, so copying them one by one would keep only the last cookie.
  webRes.headers.forEach((v, k) => {
    if (k === "set-cookie") return;
    if (isH2 && HTTP2_FORBIDDEN_RESPONSE_HEADERS.has(k.toLowerCase())) return;
    res.setHeader(k, v);
  });
  const cookies = webRes.headers.getSetCookie();
  if (cookies.length > 0) res.setHeader("set-cookie", cookies);
  if (!webRes.body) {
    res.end();
    return;
  }
  const buf = Buffer.from(await webRes.arrayBuffer());
  res.setHeader("content-length", String(buf.byteLength));
  res.end(buf);
}

async function sendBufferedText(
  req: http.IncomingMessage | http2.Http2ServerRequest,
  res: CompatServerResponse,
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
    addVaryAcceptEncoding(headers);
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
  chunk: string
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
  compatRes: CompatServerResponse,
  isClosed: () => boolean,
  status: number,
  headers: Record<string, string>,
  rawItems: string[],
  trailingJson: string | null,
  useGzip: boolean
): Promise<void> {
  addVaryAcceptEncoding(headers);
  if (useGzip) {
    headers["content-encoding"] = "gzip";
  }
  compatRes.writeHead(status, headers);
  // Both response classes are writable streams; `Http2ServerResponse` has no
  // `destroyed` flag, so `isClosed` reports a client that went away.
  const res = compatRes as unknown as import("node:stream").Writable;

  const SLICE_BATCH = 256;
  if (useGzip) {
    const gzip = zlib.createGzip({ level: 4 });
    // The headers are already out, so a compressor failure cannot be reported
    // in-band. Destroy the response: leaving it open would hang the client, and
    // ending it would frame a truncated body as a complete (cacheable) one.
    gzip.on("error", () => {
      if (!res.destroyed) res.destroy();
    });
    const onResClose = () => {
      if (!gzip.destroyed) gzip.destroy();
    };
    res.on("close", onResClose);
    gzip.pipe(res);

    try {
      for (let offset = 0; offset < rawItems.length; offset += SLICE_BATCH) {
        if (isClosed() || res.destroyed || gzip.destroyed) break;
        const end = Math.min(offset + SLICE_BATCH, rawItems.length);
        const prefix = offset === 0 ? "[" : ",";
        const isLast = end >= rawItems.length;
        const suffix = isLast ? (trailingJson ? `,${trailingJson}]` : "]") : "";
        const sliceStr =
          prefix + rawItems.slice(offset, end).join(",") + suffix;
        const ok = await writeBackpressured(gzip, sliceStr);
        if (!ok) break;
      }
      if (!isClosed() && !res.destroyed && !gzip.destroyed) {
        await new Promise<void>((resolve) => {
          res.once("finish", resolve);
          res.once("close", resolve);
          gzip.end();
        });
      }
    } finally {
      res.off("close", onResClose);
      if (!gzip.destroyed) gzip.destroy();
    }
    return;
  }

  for (let offset = 0; offset < rawItems.length; offset += SLICE_BATCH) {
    if (isClosed() || res.destroyed) return;
    const end = Math.min(offset + SLICE_BATCH, rawItems.length);
    const prefix = offset === 0 ? "[" : ",";
    const isLast = end >= rawItems.length;
    const suffix = isLast ? (trailingJson ? `,${trailingJson}]` : "]") : "";
    const sliceStr = prefix + rawItems.slice(offset, end).join(",") + suffix;
    const ok = await writeBackpressured(res, sliceStr);
    if (!ok) return;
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
        seedRelations: opts.shapeManager.getKnownRelations(),
        onAssemblerReady: (assembler) => {
          opts.shapeManager.attachAssembler(assembler);
        },
        onRelation: async (rel) => {
          await opts.shapeManager.handleObservedRelation(rel);
        },
        onTransaction: async (tx) => {
          await opts.shapeManager.applyTransaction(tx);
        },
        onSchemaChange: (evt) => {
          opts.shapeManager.handleSchemaChange(evt);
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
      await new Promise((r) => setTimeout(r, retryInMs));
      if (!slotBusy) backoffMs = Math.min(backoffMs * 2, 10_000);
    } finally {
      await client.close().catch(() => {});
    }
  }
}

function envNumber(name: string): number | undefined {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === "") return undefined;
  const n = Number(raw);
  if (!Number.isFinite(n) || n < 0) {
    throw new Error(`${name} must be a non-negative number, got "${raw}"`);
  }
  return n;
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
    const dropped = opts.shapeManager.resetAllShapes();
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
  const dropped = opts.shapeManager.resetAllShapes();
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

/** Adds `Accept-Encoding` to `Vary` without dropping a value such as `Origin`. */
function addVaryAcceptEncoding(headers: Record<string, string>): void {
  const existing = headers["vary"];
  if (!existing) {
    headers["vary"] = "Accept-Encoding";
  } else if (!existing.toLowerCase().includes("accept-encoding")) {
    headers["vary"] = `${existing}, Accept-Encoding`;
  }
}
