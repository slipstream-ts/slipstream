/**
 * Pure Node.js HTTP & PostgreSQL WAL Replication Server (`node:http`).
 */

import http from "node:http";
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
import { createJoinHttpHandler, type JoinAuthorizer } from "../join/http.ts";
import { JoinShapeManager, joinStorePathFor } from "../join/join-manager.ts";
import { PgJoinQueryRunner } from "../join/runner.ts";

export interface ExperimentalJoinsConfig {
  enabled?: boolean;
  /** Upper bound on live join shapes. Default 1000. */
  maxShapes?: number;
  /** Upper bound on the rows of one join shape. Default 1,000,000. */
  maxRowsPerShape?: number;
  /**
   * Changed rows and affected root rows a join shape follows one by one before it falls back to
   * comparing against one full run of its query. Default 50,000.
   */
  maxAffectedRoots?: number;
  /** Postgres connections used for join queries. Default 2. */
  maxConnections?: number;
  /** Statement timeout for join queries. Default 120000. */
  statementTimeoutMs?: number;
  /**
   * SQLite file for join shapes, so they survive a restart with their handles and offsets.
   * Defaults to a file next to `sqlitePath` (`shapes.db` gives `shapes.joins.db`), and to memory
   * when ordinary shapes are kept in memory. `:memory:` turns it off.
   */
  sqlitePath?: string;
  /**
   * Decides per request whether a join query may be served. Required for joins when
   * `authorizeRequest` is set, because that hook only sees single-table shape definitions.
   */
  authorize?: JoinAuthorizer;
}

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
  /**
   * Live join shapes at `GET /v1/join` (docs/joins.md). Off unless set here or with
   * `ELECTRIC_EXPERIMENTAL_JOINS=true`. Needs `databaseUrl`.
   */
  experimentalJoins?: boolean | ExperimentalJoinsConfig;
}

export interface RunningElectricServer {
  readonly port: number;
  readonly url: string;
  readonly handler: (request: Request) => Promise<Response>;
  readonly shapeManager: ShapeManager;
  readonly publicationManager?: PublicationManager;
  readonly store: ShapeLogStore;
  /** Present when experimental join shapes are enabled. */
  readonly joinManager?: JoinShapeManager;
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

  const joinsConfig: ExperimentalJoinsConfig =
    typeof config.experimentalJoins === "object"
      ? { enabled: true, ...config.experimentalJoins }
      : {
          enabled:
            config.experimentalJoins ??
            /^(1|true)$/i.test(process.env.ELECTRIC_EXPERIMENTAL_JOINS ?? ""),
        };
  if (joinsConfig.enabled && !config.databaseUrl) {
    throw new Error("Experimental join shapes require `databaseUrl`");
  }
  const joinManager =
    joinsConfig.enabled && config.databaseUrl
      ? new JoinShapeManager({
          runner: new PgJoinQueryRunner({
            databaseUrl: config.databaseUrl,
            pgStreamFactory: config.pgStreamFactory,
            maxConnections: joinsConfig.maxConnections,
            statementTimeoutMs: joinsConfig.statementTimeoutMs,
          }),
          snapshotProvider,
          publicationManager,
          storePath:
            joinsConfig.sqlitePath ??
            joinStorePathFor(config.store ? undefined : config.sqlitePath),
          chunkBytesThreshold,
          snapshotBatchSize: config.snapshotBatchSize,
          stackId: config.stackId,
          autoCompactThreshold: config.autoCompactThreshold,
          autoCompactKeepTail: config.autoCompactKeepTail,
          maxShapes: joinsConfig.maxShapes,
          maxRowsPerShape: joinsConfig.maxRowsPerShape,
          maxAffectedRoots: joinsConfig.maxAffectedRoots,
          onShapeError: config.onShapeError,
        })
      : undefined;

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
      joinManager,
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

  const shapeHandler = createElectricHttpHandler({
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
  const handler = joinManager
    ? createJoinHttpHandler({
        joinManager,
        fallback: shapeHandler,
        defaultPageSize: config.defaultPageSize,
        livePollTimeoutMs: config.livePollTimeoutMs,
        sseHeartbeatIntervalMs: config.sseHeartbeatIntervalMs,
        sseTimeoutMs: config.sseTimeoutMs,
        cacheMaxAge,
        cacheStaleAge,
        allowShapeDeletion: config.allowShapeDeletion,
        sendCacheHeaders: config.sendCacheHeaders,
        secret: config.secret,
        authorize: joinsConfig.authorize,
        refuseWithoutAuthorizer: Boolean(config.authorizeRequest),
      })
    : shapeHandler;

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
      joinManager,
      async stop() {
        abortController.abort();
        if (replicationLoopPromise) {
          await replicationLoopPromise.catch(() => {});
        }
        await joinManager?.close().catch(() => {});
        await publicationManager?.close().catch(() => {});
        await Promise.resolve(snapshotProvider.close?.()).catch(() => {});
        store.close?.();
      },
    };
  }

  const gzipAsync = promisify(zlib.gzip);
  const corsHeaders = baseCorsHeaders();

  const activeSockets = new Set<import("node:net").Socket>();
  const nodeServer = http.createServer(async (req, res) => {
    try {
      // Zero-allocation fast paths for CORS preflight & health probes
      if (req.method === "OPTIONS") {
        res.writeHead(204, corsHeaders);
        res.end();
        return;
      }
      if (req.method === "GET" && (req.url === "/v1/health" || req.url?.startsWith("/v1/health?"))) {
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

      const host = req.headers.host ?? `${hostname}:${requestedPort}`;
      const fullUrl = `http://${host}${req.url ?? "/"}`;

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
        if (Array.isArray(v)) {
          for (const item of v) headersInit.append(k, item);
        } else if (v !== undefined) {
          headersInit.set(k, v);
        }
      }

      const webReq = new Request(fullUrl, {
        method: req.method ?? "GET",
        headers: headersInit,
        body: chunks.length > 0 ? Buffer.concat(chunks) : undefined,
        signal: reqAbort.signal,
      });

      const webRes = await handler(webReq);
      res.statusCode = webRes.status;
      webRes.headers.forEach((v, k) => res.setHeader(k, v));

      if (!webRes.body) {
        res.end();
        return;
      }

      const contentType = webRes.headers.get("content-type") ?? "";
      if (contentType.includes("text/event-stream")) {
        res.flushHeaders();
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
        if (
          rawBuf.byteLength >= 1024 &&
          acceptsGzipEncoding(acceptEnc)
        ) {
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
    joinManager,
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
      await joinManager?.close().catch(() => {});
      await publicationManager?.close().catch(() => {});
      await Promise.resolve(snapshotProvider.close?.()).catch(() => {});
      store.close?.();
    },
  };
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
  joinManager?: JoinShapeManager;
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
          opts.joinManager?.handleObservedRelation(rel);
        },
        onTransaction: async (tx) => {
          await opts.shapeManager.applyTransaction(tx);
          opts.joinManager?.applyTransaction(tx);
        },
        onSchemaChange: (evt) => {
          opts.shapeManager.handleSchemaChange(evt);
          opts.joinManager?.handleSchemaChange(evt);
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
