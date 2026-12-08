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
  shapeTtlMs?: number;
  maxShapes?: number;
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
    config.store ??
    new SqliteShapeLogStore(config.sqlitePath ?? ":memory:", {
      cacheSizeMb: envNumber("ELECTRIC_SQLITE_CACHE_MB"),
      mmapSizeMb: envNumber("ELECTRIC_SQLITE_MMAP_MB"),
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

      const MAX_REQUEST_BODY_BYTES = 1024 * 1024; // 1 MiB
      const chunks: Buffer[] = [];
      let totalBodyBytes = 0;
      if (
        req.method !== "GET" &&
        req.method !== "HEAD" &&
        req.method !== "OPTIONS"
      ) {
        for await (const c of req) {
          const buf = Buffer.isBuffer(c) ? c : Buffer.from(c);
          totalBodyBytes += buf.length;
          if (totalBodyBytes > MAX_REQUEST_BODY_BYTES) {
            const payload = JSON.stringify({ error: "Payload too large" });
            res.writeHead(413, {
              ...corsHeaders,
              "content-type": "application/json; charset=utf-8",
              "content-length": String(Buffer.byteLength(payload)),
            });
            res.end(payload);
            req.destroy();
            return;
          }
          chunks.push(buf);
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
      console.error(
        JSON.stringify({
          level: "warn",
          msg: "replication stream failed, reconnecting",
          error: err instanceof Error ? err.message : String(err),
          retryInMs: backoffMs,
        })
      );
      await new Promise((r) => setTimeout(r, backoffMs));
      backoffMs = Math.min(backoffMs * 2, 10_000);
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
