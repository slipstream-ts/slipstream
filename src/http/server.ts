/**
 * Pure Node.js HTTP & PostgreSQL WAL Replication Server (`node:http`).
 */

import http from "node:http";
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
  auth?: ElectricAuthConfig;
  authFile?: string;
  corsOrigin?: string | readonly string[];
  authorizeRequest?: ElectricHttpHandlerOptions["authorizeRequest"];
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
  const publicationManager =
    config.publicationManager ??
    (config.databaseUrl && shouldManagePublications
      ? new PublicationManager({
          databaseUrl: config.databaseUrl,
          publicationName,
          pgStreamFactory: config.pgStreamFactory,
          updateDebounceTimeoutMs: config.publicationRefreshDebounceMs ?? 0,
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
    onShapeError: config.onShapeError,
  });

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
  if (shapeTtlMs && shapeTtlMs > 0) {
    const sweepMs = Math.min(Math.max(Math.floor(shapeTtlMs / 4), 1000), 60_000);
    evictionTimer = setInterval(() => {
      shapeManager.evictStaleShapes();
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

  const handler = createElectricHttpHandler(handlerOptions);
  const coreHandler = createElectricCoreHandler(handlerOptions);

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
      publicationManager,
      store,
      async stop() {
        if (evictionTimer) {
          clearInterval(evictionTimer);
          evictionTimer = null;
        }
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
  const defaultOrigin = `http://${hostname}:${requestedPort}`;
  const allowedCorsOrigins = parseCorsOrigins(config.corsOrigin);
  // Without an origin allowlist every response shares the frozen wildcard headers.
  const corsHeadersFor = (
    req: http.IncomingMessage
  ): Readonly<Record<string, string>> =>
    allowedCorsOrigins
      ? baseCorsHeaders(
          typeof req.headers.origin === "string" ? req.headers.origin : null,
          allowedCorsOrigins
        )
      : BASE_CORS_HEADERS;

  const activeSockets = new Set<import("node:net").Socket>();
  const inFlight = new Set<http.ServerResponse>();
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
        ...corsHeadersFor(req),
        connection: "close",
        "retry-after": "1",
        "cache-control": "no-store",
        "content-type": "application/json; charset=utf-8",
        "content-length": String(Buffer.byteLength(body)),
      });
      res.end(body);
      return;
    }
    if (draining) {
      res.shouldKeepAlive = false;
      res.setHeader("connection", "close");
    }
    let cleanupAbortListeners: (() => void) | null = null;
    let rejectOversizedBody: (() => boolean) | null = null;
    try {
      const method = req.method ?? "GET";
      const rawUrl = req.url ?? "/";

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

      const origin = req.headers.host ? `http://${req.headers.host}` : defaultOrigin;
      const parsedUrl = new URL(rawUrl, origin);

      let reqAbort: AbortController | null = null;
      const getSignal = (): AbortSignal => {
        if (!reqAbort) {
          reqAbort = new AbortController();
          const onClose = () => {
            if (!res.writableEnded) {
              reqAbort!.abort();
            }
          };
          req.on("aborted", onClose);
          res.on("close", onClose);
          cleanupAbortListeners = () => {
            req.off("aborted", onClose);
            res.off("close", onClose);
          };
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
        req.destroy();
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
          if (val === undefined) return null;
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
        },
      });
      if (rejectOversizedBody()) return;

      switch (plan.body.kind) {
        case "web-response": {
          await sendCustomWebResponse(res, plan.body.response);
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
  });

  // Match reverse-proxy / CDN upstream idle timeouts (60s) to avoid 502 race conditions
  nodeServer.keepAliveTimeout = 65_000;
  nodeServer.headersTimeout = 66_000;

  nodeServer.on("connection", (sock) => {
    activeSockets.add(sock);
    sock.on("close", () => activeSockets.delete(sock));
  });

  await new Promise<void>((resolve, reject) => {
    nodeServer.once("error", reject);
    nodeServer.listen(requestedPort, hostname, () => resolve());
  });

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
        if (evictionTimer) {
          clearInterval(evictionTimer);
          evictionTimer = null;
        }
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

async function sendCustomWebResponse(
  res: http.ServerResponse,
  webRes: Response
): Promise<void> {
  res.statusCode = webRes.status;
  webRes.headers.forEach((v, k) => res.setHeader(k, v));
  if (!webRes.body) {
    res.end();
    return;
  }
  const buf = Buffer.from(await webRes.arrayBuffer());
  res.setHeader("content-length", String(buf.byteLength));
  res.end(buf);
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
  res: http.ServerResponse,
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
  res.writeHead(status, headers);

  const SLICE_BATCH = 256;
  if (useGzip) {
    const gzip = zlib.createGzip({ level: 4 });
    gzip.on("error", () => {});
    const onResClose = () => {
      if (!gzip.destroyed) gzip.destroy();
    };
    res.on("close", onResClose);
    gzip.pipe(res);

    try {
      for (let offset = 0; offset < rawItems.length; offset += SLICE_BATCH) {
        if (res.destroyed || gzip.destroyed) break;
        const end = Math.min(offset + SLICE_BATCH, rawItems.length);
        const prefix = offset === 0 ? "[" : ",";
        const isLast = end >= rawItems.length;
        const suffix = isLast ? (trailingJson ? `,${trailingJson}]` : "]") : "";
        const sliceStr =
          prefix + rawItems.slice(offset, end).join(",") + suffix;
        const ok = await writeBackpressured(gzip, sliceStr);
        if (!ok) break;
      }
      if (!res.destroyed && !gzip.destroyed) {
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
    if (res.destroyed) return;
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
