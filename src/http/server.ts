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
import { baseCorsHeaders } from "./headers.ts";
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
  createElectricHttpHandler,
  type ElectricHttpHandlerOptions,
} from "./handler.ts";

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

  const handler = createElectricHttpHandler({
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
  });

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
  const corsHeaders = baseCorsHeaders();

  const handleNodeRequest = async (
    req: http.IncomingMessage | http2.Http2ServerRequest,
    rawRes: http.ServerResponse | http2.Http2ServerResponse
  ): Promise<void> => {
    const res: CompatServerResponse = rawRes;
    try {
      // Zero-allocation fast paths for CORS preflight & health probes
      if (req.method === "OPTIONS") {
        res.writeHead(204, corsHeaders);
        res.end();
        return;
      }
      if (
        req.method === "GET" &&
        (req.url === "/v1/health" || req.url?.startsWith("/v1/health?"))
      ) {
        const body = replicationConnected
          ? '{"status":"active"}'
          : '{"status":"starting"}';
        res.writeHead(replicationConnected ? 200 : 503, {
          ...corsHeaders,
          "content-type": "application/json; charset=utf-8",
          "content-length": String(Buffer.byteLength(body)),
        });
        res.end(body);
        return;
      }

      const reqAbort = new AbortController();
      const onClose = () => {
        if (!res.writableEnded) {
          reqAbort.abort();
        }
      };
      req.on("aborted", onClose);
      res.on("close", onClose);
      if ("stream" in req && req.stream) {
        req.stream.on("aborted", onClose);
        req.stream.on("close", onClose);
      }

      const isH2 = req.httpVersionMajor >= 2;
      const authority =
        typeof req.headers[":authority"] === "string"
          ? req.headers[":authority"]
          : undefined;
      const host =
        req.headers.host ?? authority ?? `${hostname}:${requestedPort}`;
      const fullUrl = `${scheme}://${host}${req.url ?? "/"}`;

      const chunks: Buffer[] = [];
      if (
        req.method !== "GET" &&
        req.method !== "HEAD" &&
        req.method !== "OPTIONS"
      ) {
        for await (const c of req) {
          chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c));
        }
      }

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

      const webReq = new Request(fullUrl, {
        method: req.method ?? "GET",
        headers: headersInit,
        body: chunks.length > 0 ? Buffer.concat(chunks) : undefined,
        signal: reqAbort.signal,
      });

      const webRes = await handler(webReq);
      res.statusCode = webRes.status;
      webRes.headers.forEach((v, k) => {
        if (isH2 && HTTP2_FORBIDDEN_RESPONSE_HEADERS.has(k.toLowerCase())) {
          return;
        }
        res.setHeader(k, v);
      });

      if (!webRes.body) {
        res.end();
        return;
      }

      const contentType = webRes.headers.get("content-type") ?? "";
      if (contentType.includes("text/event-stream")) {
        if (typeof res.flushHeaders === "function") {
          res.flushHeaders();
        } else {
          res.writeHead(res.statusCode);
        }
        const reader = webRes.body.getReader();
        try {
          while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            if (res.destroyed || reqAbort.signal.aborted) break;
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

      // Non-SSE JSON response: buffer once, set Content-Length, and async-gzip payloads >= 1 KB
      const rawBuf = Buffer.from(await webRes.arrayBuffer());
      const acceptEnc = String(req.headers["accept-encoding"] ?? "");
      if (webRes.status === 200 && contentType.includes("application/json")) {
        res.setHeader("vary", "Accept-Encoding");
        if (rawBuf.byteLength >= 1024 && acceptsGzipEncoding(acceptEnc)) {
          const compressed = await gzipAsync(rawBuf, { level: 4 });
          res.setHeader("content-encoding", "gzip");
          res.setHeader("content-length", String(compressed.byteLength));
          res.end(compressed);
          return;
        }
      }

      res.setHeader("content-length", String(rawBuf.byteLength));
      res.end(rawBuf);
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
    }
  };

  const activeSockets = new Set<net.Socket>();
  const activeH2Sessions = new Set<http2.ServerHttp2Session>();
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
      h1Secure.keepAliveTimeout = 65_000;
      h1Secure.headersTimeout = 66_000;
      h1Secure.on("connection", trackSocket);
      h1Secure.on("secureConnection", trackSocket);
      listenerServer = h1Secure;
    }
  } else if (enableHttp2) {
    listenerServer = createCleartextHttp1And2Server({
      onRequest: handleNodeRequest,
      trackSocket,
      trackH2Session,
    });
  } else {
    const h1Server = http.createServer(handleNodeRequest);
    h1Server.keepAliveTimeout = 65_000;
    h1Server.headersTimeout = 66_000;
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
    async stop() {
      abortController.abort();
      for (const session of activeH2Sessions) {
        session.destroy();
      }
      activeH2Sessions.clear();
      for (const sock of activeSockets) {
        sock.destroy();
      }
      activeSockets.clear();
      if (listenerServer.listening) {
        await new Promise<void>((resolve) =>
          listenerServer.close(() => resolve())
        );
      }
      if (replicationLoopPromise) {
        await replicationLoopPromise.catch(() => {});
      }
      await publicationManager?.close().catch(() => {});
      await Promise.resolve(snapshotProvider.close?.()).catch(() => {});
      store.close?.();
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

/**
 * First 14 bytes of the RFC 9113 §3.4 HTTP/2 client connection preface
 * (`"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"`). `PRI` is reserved so no valid HTTP/1.1
 * request can start with these bytes.
 */
const H2_PREFACE_PREFIX = Buffer.from("PRI * HTTP/2.0");

/**
 * Multiplexes cleartext HTTP/2 (`h2c` prior knowledge) and HTTP/1.1 onto a single
 * TCP listener by peeking the initial bytes on each incoming socket.
 */
function createCleartextHttp1And2Server(opts: {
  onRequest: (
    req: http.IncomingMessage | http2.Http2ServerRequest,
    res: http.ServerResponse | http2.Http2ServerResponse
  ) => void;
  trackSocket: (sock: net.Socket) => void;
  trackH2Session: (session: http2.ServerHttp2Session) => void;
}): net.Server {
  const h1Server = http.createServer(opts.onRequest);
  // Match reverse-proxy / CDN upstream idle timeouts (60s) to avoid 502 race conditions
  h1Server.keepAliveTimeout = 65_000;
  h1Server.headersTimeout = 66_000;

  const h2cServer = http2.createServer(opts.onRequest);
  h2cServer.on("session", opts.trackH2Session);

  return net.createServer((socket) => {
    opts.trackSocket(socket);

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
        cleanupPeek();
        socket.destroy();
      }
    }, 66_000);
    idleTimer.unref?.();

    const handoff = (
      target: http.Server | http2.Http2Server,
      buf: Buffer
    ) => {
      handedOff = true;
      cleanupPeek();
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
