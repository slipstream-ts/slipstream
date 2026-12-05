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
  authorizeRequest?: ElectricHttpHandlerOptions["authorizeRequest"];
}

export interface RunningElectricServer {
  readonly port: number;
  readonly url: string;
  readonly handler: (request: Request) => Promise<Response>;
  readonly shapeManager: ShapeManager;
  readonly publicationManager?: PublicationManager;
  readonly store: ShapeLogStore;
  stop(): Promise<void>;
}

export async function startElectricServer(
  config: ElectricServerConfig
): Promise<RunningElectricServer> {
  const store =
    config.store ?? new SqliteShapeLogStore(config.sqlitePath ?? ":memory:");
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

  const shapeManager = new ShapeManager({
    store,
    snapshotProvider,
    publicationManager,
    chunkBytesThreshold,
    snapshotBatchSize: config.snapshotBatchSize,
    stackId: config.stackId,
    autoCompactThreshold: config.autoCompactThreshold,
    autoCompactKeepTail: config.autoCompactKeepTail,
    onShapeError: config.onShapeError,
  });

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

  const activeSockets = new Set<import("node:net").Socket>();
  const nodeServer = http.createServer(async (req, res) => {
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
        const body = replicationConnected
          ? '{"status":"active"}'
          : '{"status":"starting"}';
        res.writeHead(replicationConnected ? 200 : 503, {
          ...BASE_CORS_HEADERS,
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

      let cachedBodyBuf: Buffer | null = null;
      const readBodyBuffer = async (): Promise<Buffer> => {
        if (cachedBodyBuf !== null) return cachedBodyBuf;
        if (method === "GET" || method === "HEAD") {
          cachedBodyBuf = Buffer.alloc(0);
          return cachedBodyBuf;
        }
        const chunks: Buffer[] = [];
        for await (const c of req) {
          chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c));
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
        config.authorizeRequest &&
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
      abortController.abort();
      for (const sock of activeSockets) {
        sock.destroy();
      }
      activeSockets.clear();
      await new Promise<void>((resolve) => nodeServer.close(() => resolve()));
      if (replicationLoopPromise) {
        await replicationLoopPromise.catch(() => {});
      }
      await publicationManager?.close().catch(() => {});
      await Promise.resolve(snapshotProvider.close?.()).catch(() => {});
      store.close?.();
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
    headers["vary"] = "Accept-Encoding";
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
  headers["vary"] = "Accept-Encoding";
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
    } catch {
      opts.onDisconnected();
      if (opts.signal.aborted) break;
      await new Promise((r) => setTimeout(r, backoffMs));
      backoffMs = Math.min(backoffMs * 2, 10_000);
    } finally {
      await client.close().catch(() => {});
    }
  }
}
