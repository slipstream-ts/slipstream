/**
 * Pure Node.js HTTP/2 (`h2` + `h2c`) + HTTP/1.1 & PostgreSQL WAL Replication Server
 * (`node:http2`, `node:http`, `node:https`).
 */

import http from "node:http";
import http2 from "node:http2";
import https from "node:https";
import net from "node:net";
import { promisify } from "node:util";
import zlib from "node:zlib";
import { createPageEncoder, gzipPage, MIN_GZIP_BYTES, type BufferedPage } from "./buffered-page.ts";
import {
  BASE_CORS_HEADERS,
  baseCorsHeaders,
  CONTENT_TYPE_OPTIONS_HEADER,
  CONTENT_TYPE_OPTIONS_VALUE,
} from "./headers.ts";
import { MAX_REQUEST_BODY_BYTES, jsonLinePieces, mergeHeaderToken, prepareJsonBody } from "./sync-protocol.ts";
import {
  checkDatabaseHistory,
  HistoryDivergedError,
  identifySystem,
  planReplayCheck,
  readTimelineSwitchPoint,
  ReplayRelationGuard,
  type ReplayVerifier,
} from "../pg/database-history.ts";
import type { SchemaChangeEvent } from "../pg/ingestor.ts";
import { PublicationManager } from "../pg/publication-manager.ts";
import {
  checkReplicationSlot,
  readSlotLag,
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
import { isStorageWriteError } from "../storage/errors.ts";
import { SqliteShapeLogStore } from "../storage/sqlite.ts";
import type { SnapshotProvider } from "../types.ts";
import { startSchemaWatcher } from "../pg/schema-watcher.ts";
import type { PublicationRepair } from "../pg/publication-manager.ts";
import {
  MAX_REPLICATION_BACKOFF_MS,
  MIN_REPLICATION_BACKOFF_MS,
  STABLE_REPLICATION_MS,
  isPublicationMissingError,
  newReplicationControl,
  requestReplicationReset,
  sleepOrWake,
  type ReplicationControl,
} from "../pg/replication-control.ts";
import {
  createSlipstreamCoreHandler,
  webHandlerFromCore,
  PayloadTooLargeError,
  type SlipstreamHttpHandlerOptions,
  type SlipstreamResponsePlan,
} from "./handler.ts";
import {
  loadSlipstreamConfigFile,
  normalizeSlipstreamAuth,
  normalizeServerSettings,
  type ServerSettings,
  type SlipstreamAuthConfig,
  type NormalizedSlipstreamAuth,
} from "./auth.ts";
import {
  SEND_SLICE_BYTES,
  STREAM_OVERHEAD_BYTES,
  SendGuard,
  splitForSending,
  type BufferLease,
} from "./send-guard.ts";
import { ReadRefusedError, setReadGate } from "../engine/read-gate.ts";
import {
  createLiveQueryCoreHandler,
  type SlipstreamLiveQueryAuthFn,
  type LiveQueryHttpHandlerOptions,
} from "../live/http-handler.ts";
import { LiveQueryManager } from "../live/live-query-manager.ts";
import {
  createLiveQueryShapeBackend,
  type LiveQueryShapeFacade,
} from "../live/shape-adapter.ts";
import {
  createDashboard,
  type SlipstreamDashboard,
} from "./dashboard.ts";
import {
  StartupSettingError,
  CACHE_SECONDS_RULE,
  CHUNK_BYTES_RULE,
  checkNumber,
  checkPublicationName,
  checkSlotName,
  readEnvNumber,
} from "../settings.ts";

export interface SlipstreamTlsConfig {
  cert: string | Buffer;
  key: string | Buffer;
}

export interface SlipstreamServerConfig extends ServerSettings {
  port?: number;
  hostname?: string;
  listenHttp?: boolean;
  /** Optional TLS certificate + private key. Enables HTTPS with ALPN HTTP/2 (`h2`) + HTTP/1.1 fallback. */
  tls?: SlipstreamTlsConfig;
  /** Enable native HTTP/2 (`h2` over TLS, and `h2c` cleartext prior-knowledge alongside HTTP/1.1). Defaults to `true`. */
  http2?: boolean;
  /** HTTP/1.1 keep-alive idle socket timeout in ms (default: `65_000`). */
  keepAliveTimeoutMs?: number;
  /** Maximum time in ms allowed to receive complete request headers / h2 preface & SETTINGS (default: `66_000`). */
  headersTimeoutMs?: number;
  /** Maximum time in ms allowed to receive a complete request body (default: `300_000`). */
  requestTimeoutMs?: number;
  /**
   * How long a client may accept nothing of a response that is waiting for it before
   * its connection is closed (default: `60_000`, env `SLIPSTREAM_SEND_TIMEOUT_MS`; `0`
   * turns it off). A client on a slow network is fine as long as it keeps reading:
   * about 1 kB/s is enough.
   */
  sendTimeoutMs?: number;
  /**
   * Most bytes of response data held in memory for clients that have not taken them
   * yet (default: one eighth of the available memory, between 32 MiB and 256 MiB;
   * env `SLIPSTREAM_RESPONSE_BUFFER_MB`; `0` turns the limit off). Beyond it, large
   * responses are answered with `503` and `Retry-After` until others have been sent.
   */
  responseBufferBytes?: number;
  databaseUrl?: string;
  pgStreamFactory?: () => PgTransportStream | Promise<PgTransportStream>;
  slotName?: string;
  publicationName?: string;
  createSlotIfMissing?: boolean;
  managePublications?: boolean;
  publicationRefreshDebounceMs?: number;
  /**
   * `lock_timeout` in ms for adding a table to the publication and setting its replica
   * identity (default 1000; 0 waits forever). While the server waits for a table lock,
   * Postgres makes the application's own queries on that table wait behind it.
   */
  publicationLockTimeoutMs?: number;
  publicationManager?: PublicationManager;
  sqlitePath?: string;
  /** How long to wait for another process to release `sqlitePath` at startup (default 60000 ms). */
  sqliteLockTimeoutMs?: number;
  ivmSqlitePath?: string;
  liveQueryRehydrateMode?: "persisted" | "resnapshot";
  idleQueryTtlMs?: number;
  abandonedQueryTtlMs?: number;
  maxActiveQueries?: number;
  /** Total live queries kept (default `SLIPSTREAM_LIVE_MAX_QUERIES`, else automatic; `0` = no count cap). */
  maxPersistedQueries?: number;
  /** Live queries kept per caller identity (default `SLIPSTREAM_LIVE_MAX_QUERIES_PER_IDENTITY`, else 512; `0` = no limit). */
  maxPersistedQueriesPerPrincipal?: number;
  /** How long after a client's last request its live query is kept in use (default `SLIPSTREAM_LIVE_QUERY_GRACE_MS`, else 60000). */
  queryInUseGraceMs?: number;
  maxQueryWorkBudget?: number;
  /**
   * How often to compare the tables that shapes and live queries were built on with the
   * catalog, to notice a dropped table or a schema change Postgres has not announced on the
   * replication stream (`SLIPSTREAM_SCHEMA_CHECK_INTERVAL_MS`, default 5000). The check also
   * runs once at startup. 0 turns both off. Off by default with `pgStreamFactory`.
   */
  schemaCheckIntervalMs?: number;
  store?: ShapeLogStore;
  snapshotProvider?: SnapshotProvider;
  useSnapshotWorkerPool?: boolean;
  snapshotWorkerPoolSize?: number;
  /** Rows per snapshot cursor fetch. Defaults to SLIPSTREAM_SNAPSHOT_BATCH_SIZE or 2000. */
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
  maxConcurrentSnapshots?: number;
  /** How long a new shape or live query waits for a snapshot slot before a 503 (default 10 s). */
  snapshotQueueWaitMs?: number;
  /** Most new shapes and live queries waiting for a snapshot slot at once (default 16 per slot). */
  maxQueuedSnapshots?: number;
  auth?: SlipstreamAuthConfig;
  /** Permit a settings-only config file without sync credentials for local development.
   * Does not bypass configured policies, server secrets or dashboard passwords. */
  allowUnauthenticatedSync?: boolean;
  configFile?: string;
  authorizeRequest?: SlipstreamHttpHandlerOptions["authorizeRequest"];
  authorizeQuery?: SlipstreamLiveQueryAuthFn;
  authorizeDeleteQuery?: LiveQueryHttpHandlerOptions["authorizeDeleteQuery"];
  /**
   * How long `stop()` waits for in-flight HTTP requests to finish after waking live
   * requests, before closing the remaining sockets (default 5000 ms).
   */
  drainTimeoutMs?: number;
  /**
   * Optional delay (ms) between flipping `/v1/health` to `503 {"status":"draining"}`
   * and draining active `/v1/shape` connections (default 0 ms). Useful behind load
   * balancers that poll `/v1/health` every few seconds so traffic cuts over cleanly first.
   */
  preDrainDelayMs?: number;
  /**
   * Maximum time (ms) `startServer` waits for the initial replication slot
   * handshake (`ensureSlotCanResume`) before returning (default 5000 ms).
   */
  initialConnectTimeoutMs?: number;
}

export interface RunningSlipstreamServer {
  readonly port: number;
  readonly url: string;
  readonly handler: (request: Request) => Promise<Response>;
  readonly shapeManager: LiveQueryShapeFacade;
  readonly liveQueryManager: LiveQueryManager;
  readonly publicationManager?: PublicationManager;
  readonly store: ShapeLogStore;
  /** Budget and send timeout for responses that clients are slow to take. */
  readonly sendGuard: SendGuard;
  /**
   * Graceful shutdown: report `draining` on health checks, answer new requests with 503,
   * send GOAWAY on HTTP/2 sessions, answer pending long-polls and end SSE streams at each
   * client's current offset, wait for in-flight requests, end the replication stream after
   * the last applied transaction is saved and acknowledged, then checkpoint and close SQLite.
   */
  stop(): Promise<void>;
}

const NGHTTP2_NO_ERROR = http2.constants?.NGHTTP2_NO_ERROR ?? 0;

class RequestTimeoutError extends Error {
  constructor() {
    super("Request timeout");
  }
}

export async function startServer(
  config: SlipstreamServerConfig
): Promise<RunningSlipstreamServer> {
  // Checked before anything is opened, so a bad setting leaves nothing behind (issue #145).
  const chunkBytesThreshold =
    config.chunkBytesThreshold !== undefined
      ? checkNumber("chunkBytesThreshold", config.chunkBytesThreshold, CHUNK_BYTES_RULE)
      : readEnvNumber("SLIPSTREAM_SHAPE_CHUNK_BYTES_THRESHOLD", CHUNK_BYTES_RULE);
  const cacheMaxAge =
    config.cacheMaxAge !== undefined
      ? checkNumber("cacheMaxAge", config.cacheMaxAge, CACHE_SECONDS_RULE)
      : readEnvNumber("SLIPSTREAM_CACHE_MAX_AGE", CACHE_SECONDS_RULE);
  const cacheStaleAge =
    config.cacheStaleAge !== undefined
      ? checkNumber("cacheStaleAge", config.cacheStaleAge, CACHE_SECONDS_RULE)
      : readEnvNumber("SLIPSTREAM_CACHE_STALE_AGE", CACHE_SECONDS_RULE);
  if (config.slotName !== undefined) checkSlotName(config.slotName);
  if (config.publicationName !== undefined) {
    checkPublicationName(config.publicationName);
  }
  const schemaCheckIntervalMs =
    config.schemaCheckIntervalMs ??
    readEnvNumber("SLIPSTREAM_SCHEMA_CHECK_INTERVAL_MS") ??
    (config.pgStreamFactory ? 0 : 5_000);
  const workerPoolSize = config.snapshotWorkerPoolSize ?? readEnvNumber("SLIPSTREAM_SNAPSHOT_WORKERS");
  const responseBufferMb = readEnvNumber("SLIPSTREAM_RESPONSE_BUFFER_MB");
  const responseBufferBytes =
    config.responseBufferBytes !== undefined
      ? checkNumber("responseBufferBytes", config.responseBufferBytes)
      : responseBufferMb !== undefined
        ? responseBufferMb * 1024 * 1024
        : undefined;
  const sendTimeoutMs =
    config.sendTimeoutMs !== undefined
      ? checkNumber("sendTimeoutMs", config.sendTimeoutMs)
      : readEnvNumber("SLIPSTREAM_SEND_TIMEOUT_MS");

  const resolvedAuth: NormalizedSlipstreamAuth | undefined = config.auth
    ? normalizeSlipstreamAuth(config.auth)
    : config.configFile
      ? await loadSlipstreamConfigFile(config.configFile)
      : undefined;

  const direct = normalizeServerSettings(config);
  const cors = direct.cors ?? resolvedAuth?.cors;
  const dashboardConfig = direct.dashboard ?? resolvedAuth?.dashboard;
  const limits = { ...resolvedAuth?.limits, ...direct.limits };

  // Read before anything is opened, so a bad value fails the start without leaving a store open.
  const liveQueryLimits = {
    evalLimits: {
      maxEvalMs: limits.maxEvaluationMs,
      maxValueBytes: limits.maxValueBytes,
      maxBuiltBytes: limits.maxBuiltBytes,
    },
    idleQueryTtlMs: config.idleQueryTtlMs ?? limits.idleMs ?? envInteger("SLIPSTREAM_LIVE_IDLE_MS"),
    abandonedQueryTtlMs: config.abandonedQueryTtlMs ?? limits.expireMs ?? envInteger("SLIPSTREAM_LIVE_EXPIRE_MS"),
    maxPersistedQueries:
      config.maxPersistedQueries ?? limits.maxQueries ?? envInteger("SLIPSTREAM_LIVE_MAX_QUERIES"),
    maxPersistedQueriesPerPrincipal:
      config.maxPersistedQueriesPerPrincipal ?? limits.queriesPerIdentity ??
      envInteger("SLIPSTREAM_LIVE_MAX_QUERIES_PER_IDENTITY"),
    queryInUseGraceMs:
      config.queryInUseGraceMs ?? limits.queryGraceMs ?? envInteger("SLIPSTREAM_LIVE_QUERY_GRACE_MS"),
  };
  const snapshotBatchSize = config.snapshotBatchSize ?? envInteger("SLIPSTREAM_SNAPSHOT_BATCH_SIZE");
  // A portal Execute uses a signed 32-bit row count. Zero also prevents
  // array-backed snapshot providers from advancing to the next batch.
  if (snapshotBatchSize !== undefined &&
      (!Number.isInteger(snapshotBatchSize) || snapshotBatchSize < 1 || snapshotBatchSize > 0x7fffffff)) {
    throw new StartupSettingError("snapshotBatchSize (SLIPSTREAM_SNAPSHOT_BATCH_SIZE) must be an integer from 1 to 2147483647");
  }

  // Server options alone must neither grant sync access nor change HTTP caching.
  const hasRequestHooks = resolvedAuth && (
    resolvedAuth.shape || resolvedAuth.query || resolvedAuth.onRequest ||
    resolvedAuth.onDelete || resolvedAuth.onDeleteQuery
  );
  if (resolvedAuth && !hasRequestHooks && !config.secret && config.allowUnauthenticatedSync !== true &&
      !config.authorizeRequest && !config.authorizeQuery) {
    throw new Error("Server settings do not authorize sync requests. Configure a server secret or an auth policy.");
  }

  const store =
    config.store ??
    new SqliteShapeLogStore(config.sqlitePath ?? ":memory:", {
      lockTimeoutMs: config.sqliteLockTimeoutMs,
      cacheSizeMb: readEnvNumber("SLIPSTREAM_SQLITE_CACHE_MB"),
      mmapSizeMb: readEnvNumber("SLIPSTREAM_SQLITE_MMAP_MB"),
    });
  // SLIPSTREAM_SNAPSHOT_WORKERS=0 runs snapshots on the main thread, which saves a
  // V8 isolate per worker on small machines.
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
      "startServer requires either `databaseUrl` or a custom `snapshotProvider`"
    );
  }

  const shouldManagePublications =
    config.managePublications ?? Boolean(config.databaseUrl && !config.pgStreamFactory);

  const publicationName = config.publicationName ?? "slipstream_publication";
  let liveQueryManagerForRemovals: LiveQueryManager | undefined;
  const publicationManager =
    config.publicationManager ??
    (config.databaseUrl && shouldManagePublications
      ? new PublicationManager({
          databaseUrl: config.databaseUrl,
          publicationName,
          pgStreamFactory: config.pgStreamFactory,
          updateDebounceTimeoutMs: config.publicationRefreshDebounceMs ?? 0,
          lockTimeoutMs: config.publicationLockTimeoutMs,
          onRemoveShapesForRelations: (relations) => {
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

  let publicationCreatedAtStartup = false;
  if (publicationManager) {
    try {
      publicationCreatedAtStartup = (await publicationManager.ensurePublicationExists()).created;
    } catch (err) {
      await cleanupStartupResources();
      throw err;
    }
  }


  const liveQueryManager = new LiveQueryManager({
    store,
    snapshotProvider,
    publicationManager,
    deferPublicationRestore: true,
    ivmSqlitePath: config.ivmSqlitePath,
    rehydrateMode:
      config.liveQueryRehydrateMode ??
      (config.databaseUrl ? "persisted" : "resnapshot"),
    snapshotBatchSize,
    maxActiveQueries: config.maxActiveQueries,
    autoCompactThreshold: config.autoCompactThreshold,
    autoCompactKeepTail: config.autoCompactKeepTail,
    maxSnapshotWalBufferBytes: config.maxSnapshotWalBufferBytes,
    maxTotalSnapshotWalBufferBytes: config.maxTotalSnapshotWalBufferBytes,
    snapshotWalSpillThresholdBytes: config.snapshotWalSpillThresholdBytes,
    maxConcurrentSnapshots: config.maxConcurrentSnapshots,
    snapshotQueueWaitMs: config.snapshotQueueWaitMs,
    maxQueuedSnapshots: config.maxQueuedSnapshots,
    ...liveQueryLimits,
    maxQueryWorkBudget: config.maxQueryWorkBudget,
    chunkBytesThreshold,
    onEvent: resolvedAuth?.onEvent,
    onQueryError: config.onQueryError ?? config.onShapeError,
  });
  const { events } = liveQueryManager;
  liveQueryManagerForRemovals = liveQueryManager;
  const shapeManager = createLiveQueryShapeBackend(liveQueryManager);

  const sendGuard = new SendGuard({
    maxBufferedBytes: responseBufferBytes,
    sendTimeoutMs,
  });
  // Shapes ask the guard before they read a chunk that may be large.
  setReadGate(store, sendGuard);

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
        await liveQueryManager.restorePublication(publishedTables);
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

  // Before serving: a table dropped or changed while the server was down must not be
  // served from what was stored before.
  // Someone may drop or alter the publication while the server runs, and Postgres does
  // not say so on the replication stream: each check verifies it and puts it right.
  const createSlotIfMissing = config.createSlotIfMissing ?? true;
  const replicationControl: ReplicationControl = newReplicationControl();
  if (publicationCreatedAtStartup && store.getLastAppliedLsn() > 0n && createSlotIfMissing) {
    // An earlier run replicated through a publication that is gone now: whatever was
    // written while it was missing is lost (Postgres 18 skips it) or can never be decoded
    // (17 and older), so stored shapes cannot be trusted.
    replicationControl.forceReset = `publication "${publicationName}" did not exist at startup, after an earlier run replicated through it`;
  }
  let lastPublicationReport = "";
  const handlePublicationRepair = (repair: PublicationRepair): void => {
    if (repair.problems.length === 0) {
      lastPublicationReport = "";
      return;
    }
    // A problem that cannot be repaired is found again on every check: log it once.
    const report = JSON.stringify([repair.problems, repair.unrepaired]);
    if (report !== lastPublicationReport || repair.unrepaired.length === 0) {
      console.error(
        JSON.stringify({
          level: repair.unrepaired.length > 0 ? "error" : "warn",
          msg:
            repair.unrepaired.length > 0
              ? "the publication was changed under the server and could not be fully repaired; dropping what was built on the tables concerned"
              : "the publication was changed under the server; repaired it and dropping what was built on the tables concerned",
          publication: publicationName,
          problems: repair.problems,
          ...(repair.unrepaired.length > 0 ? { unrepaired: repair.unrepaired } : {}),
        })
      );
    }
    lastPublicationReport = report;
    if (repair.recreated && createSlotIfMissing) {
      // Postgres 17 and older cannot decode a change written while the publication was
      // missing (18 skips it): only a fresh slot, and every client starting over, helps.
      requestReplicationReset(
        replicationControl,
        `publication "${publicationName}" was dropped or renamed and has been created again`
      );
    } else if (repair.stale.length > 0) {
      liveQueryManager.invalidateQueriesForRelations(repair.stale);
    }
  };
  const verifyPublication = publicationManager
    ? async (read?: Parameters<PublicationManager["verifyPublication"]>[0]) => {
        const repair = await publicationManager.verifyPublication(read);
        handlePublicationRepair(repair);
        return repair;
      }
    : undefined;

  let replicationConnected = !config.databaseUrl;
  const slotName = config.slotName ?? "slipstream_slot";
  const schemaWatcher =
    config.databaseUrl && schemaCheckIntervalMs > 0
      ? await startSchemaWatcher({
          databaseUrl: config.databaseUrl,
          pgStreamFactory: config.pgStreamFactory,
          intervalMs: schemaCheckIntervalMs,
          liveQueries: liveQueryManager,
          checkPublication: verifyPublication || events
            ? async (read) => {
                await verifyPublication?.(read);
                if (events && replicationConnected) {
                  const bytes = await readSlotLag(read, slotName);
                  if (bytes !== undefined && replicationConnected) events.lag(bytes);
                }
              }
            : undefined,
        })
      : undefined;

  let initialSlotReady = !config.databaseUrl;
  // `/v1/health` answers 503 while the store cannot write (volume full, I/O error, #130):
  // for 10 s after a write failed, in replication or in a request. Replication retries at
  // most 5 s apart while it fails, which keeps it 503 for as long; a stored transaction
  // ends it at once. With no traffic it lapses, so a load balancer that took the server
  // out of rotation lets clients try again.
  let storageFailedAt = -Infinity;
  const STORAGE_FAILURE_HEALTH_MS = 10_000;
  const isStorageFailing = (): boolean =>
    performance.now() - storageFailedAt < STORAGE_FAILURE_HEALTH_MS;
  const onStorageWriteError = () => {
    events?.storageError("request");
    storageFailedAt = performance.now();
  };
  let healthDraining = false;
  const abortController = new AbortController();
  abortController.signal.addEventListener(
    "abort",
    () => void schemaWatcher?.stop().catch(() => {}),
    { once: true }
  );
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
      slotName,
      publicationName,
      createSlotIfMissing,
      store,
      liveQueryManager,
      signal: abortController.signal,
      control: replicationControl,
      onPublicationMissing: verifyPublication
        ? async () => {
            const repair = await verifyPublication();
            return !repair.missing || repair.recreated;
          }
        : undefined,
      onConnected: (storageFailing) => {
        // A full store can reopen the stream on every retry. Report recovery
        // only after the stalled transaction actually persists.
        if (!storageFailing) events?.reconnected();
        replicationConnected = true;
        initialSlotReady = true;
        resolveInitial();
      },
      onDisconnected: () => {
        if (replicationConnected && !abortController.signal.aborted) events?.disconnected();
        replicationConnected = false;
      },
      onStorageState: (failing) => {
        if (failing) events?.storageError("replication");
        else events?.reconnected();
        storageFailedAt = failing ? performance.now() : -Infinity;
      },
    });
  }

  const hasShapeAuthPolicy = Boolean(
    resolvedAuth?.shape || config.authorizeRequest
  );
  const hasQueryAuthPolicy = Boolean(
    config.authorizeQuery || resolvedAuth?.query
  );

  // Fail closed across endpoints so neither `/v1/shape` nor `/v1/query` acts as an
  // unauthenticated bypass when only the other endpoint's policy was configured.
  const effectiveShapeAuth: NormalizedSlipstreamAuth | undefined =
    !hasShapeAuthPolicy && hasQueryAuthPolicy
      ? {
          ...resolvedAuth,
          shape: () => false,
        }
      : hasRequestHooks ? resolvedAuth : undefined;

  const coreHandler = createSlipstreamCoreHandler({
    shapeManager,
    defaultPageSize: config.defaultPageSize,
    livePollTimeoutMs: config.livePollTimeoutMs,
    sseHeartbeatIntervalMs: config.sseHeartbeatIntervalMs,
    sseTimeoutMs: config.sseTimeoutMs,
    sendGuard,
    cacheMaxAge,
    cacheStaleAge,
    allowShapeDeletion: config.allowShapeDeletion,
    sendCacheHeaders: config.sendCacheHeaders,
    secret: config.secret,
    isHealthy: () => replicationConnected,
    isStorageFailing,
    onStorageWriteError,
    isDraining: () => healthDraining,
    isReady: () => initialSlotReady,
    auth: effectiveShapeAuth,
    cors,
    authorizeRequest: config.authorizeRequest,
  });
  const shapeHandler = webHandlerFromCore(coreHandler);

  const queryCore = createLiveQueryCoreHandler({
    liveQueryManager,
    onStorageWriteError,
    defaultPageSize: config.defaultPageSize,
    livePollTimeoutMs: config.livePollTimeoutMs,
    sseHeartbeatIntervalMs: config.sseHeartbeatIntervalMs,
    sseTimeoutMs: config.sseTimeoutMs,
    sendGuard,
    cacheMaxAge,
    cacheStaleAge,
    allowQueryDeletion: config.allowShapeDeletion,
    sendCacheHeaders: config.sendCacheHeaders,
    secret: config.secret,
    isReady: () => initialSlotReady,
    cors,
    onRequest: resolvedAuth?.onRequest,
    authorizeQuery:
      config.authorizeQuery ??
      resolvedAuth?.query ??
      (hasShapeAuthPolicy ? () => false : undefined),
    authorizeDeleteQuery:
      config.authorizeDeleteQuery ?? resolvedAuth?.onDeleteQuery,
  });

  const liveQueryHandler = webHandlerFromCore(queryCore);
  let inFlightHandlerCalls = 0;
  let onHandlerCallDone: (() => void) | null = null;
  let getOpenConnections: (() => number) | undefined;
  const dashboard: SlipstreamDashboard | null = dashboardConfig?.enabled
    ? createDashboard({
        liveQueryManager,
        store,
        secret: dashboardConfig.password!,
        basePath: dashboardConfig.path,
        sqlitePath: config.store ? config.sqlitePath : (config.sqlitePath ?? ":memory:"),
        databaseUrl: config.databaseUrl,
        pgStreamFactory: config.pgStreamFactory,
        slotName,
        publicationName,
        isReplicationConnected: () => replicationConnected,
        getOpenConnections: () => (getOpenConnections ? getOpenConnections() : 0),
      })
    : null;

  const handler = async (request: Request): Promise<Response> => {
    inFlightHandlerCalls++;
    try {
      if (dashboard) {
        const dashResponse = await dashboard.handle(request);
        if (dashResponse) return dashResponse;
      }
      const pathname = new URL(request.url).pathname;
      if (pathname === "/v1/query") {
        return await liveQueryHandler(request);
      }
      return await shapeHandler(request);
    } catch (err) {
      if (!(err instanceof ReadRefusedError)) throw err;
      return new Response(
        '{"message":"Server is busy sending large responses, retry shortly"}',
        {
          status: 503,
          headers: {
            ...(cors
              ? baseCorsHeaders(request.headers.get("origin"), cors)
              : BASE_CORS_HEADERS),
            "retry-after": "2",
            "cache-control": "no-store",
            "content-type": "application/json; charset=utf-8",
          },
        }
      );
    } finally {
      inFlightHandlerCalls--;
      if (inFlightHandlerCalls === 0) {
        onHandlerCallDone?.();
      }
    }
  };

  const hostname = config.hostname ?? "127.0.0.1";
  const requestedPort = config.port ?? 3000;
  const drainTimeoutMs = config.drainTimeoutMs ?? 5_000;
  const preDrainDelayMs = Math.max(0, config.preDrainDelayMs ?? 0);
  const initialConnectTimeoutMs = Math.max(
    0,
    config.initialConnectTimeoutMs ?? 5_000
  );
  let stopPromise: Promise<void> | null = null;
  const isTls = Boolean(config.tls);
  const scheme = isTls ? "https" : "http";
  const enableHttp2 = config.http2 ?? true;

  if (config.listenHttp === false) {
    if (initialConnectPromise) {
      await Promise.race([
        initialConnectPromise,
        sleepWithAbort(initialConnectTimeoutMs, abortController.signal),
      ]);
    }
    return {
      port: 0,
      url: `${scheme}://${hostname}:3000`,
      handler,
      shapeManager,
      liveQueryManager,
      publicationManager,
      store,
      sendGuard,
      async stop() {
        if (stopPromise) return stopPromise;
        stopPromise = (async () => {
          healthDraining = true;
          if (preDrainDelayMs > 0) {
            await new Promise((r) => setTimeout(r, preDrainDelayMs));
          }
          liveQueryManager.drainLiveRequests();
          const deadline = Date.now() + drainTimeoutMs;
          while (inFlightHandlerCalls > 0 && Date.now() < deadline) {
            let timer: ReturnType<typeof setTimeout> | undefined;
            await new Promise<void>((resolve) => {
              onHandlerCallDone = resolve;
              timer = setTimeout(resolve, Math.max(0, deadline - Date.now()));
            });
            clearTimeout(timer);
            onHandlerCallDone = null;
          }
          abortController.abort();
          if (replicationLoopPromise) {
            await replicationLoopPromise.catch(() => {});
          }
          await publicationManager?.close().catch(() => {});
          await Promise.resolve(snapshotProvider.close?.()).catch(() => {});
          dashboard?.close();
          liveQueryManager.close();
          store.close?.();
          sendGuard.close();
        })();
        return stopPromise;
      },
    };
  }

  const encodePage = createPageEncoder();
  const initialPages = new InitialPageQueue();
  const gzipAsync = promisify(zlib.gzip);
  const compressPage = (raw: Buffer) => gzipAsync(raw, { level: 4 });
  const utf8BodyDecoder = new TextDecoder();
  let defaultOrigin = `${scheme}://${hostname}:${requestedPort}`;
  const corsHeadersFor = (
    req: HttpNodeRequest
  ): Readonly<Record<string, string>> =>
    cors ? baseCorsHeaders(headerToSingleString(req.headers.origin), cors) : BASE_CORS_HEADERS;

  const keepAliveTimeoutMs = config.keepAliveTimeoutMs ?? 65_000;
  const headersTimeoutMs = config.headersTimeoutMs ?? 66_000;
  const requestTimeoutMs = config.requestTimeoutMs ?? 300_000;

  const activeSockets = new Set<net.Socket>();
  const activeH2Sessions = new Set<http2.ServerHttp2Session>();
  getOpenConnections = () => activeSockets.size + activeH2Sessions.size;
  const inFlight = new Set<InFlightEntry>();
  let servedAnyRequest = false;
  let draining = false;
  let onRequestDone: (() => void) | null = null;

  const trackSocket = (sock: net.Socket) => {
    activeSockets.add(sock);
    sock.on("close", () => {
      activeSockets.delete(sock);
      onRequestDone?.();
    });
  };
  const trackH2Session = (
    session: http2.ServerHttp2Session,
    handshakeBudgetMs = headersTimeoutMs
  ) => {
    activeH2Sessions.add(session);
    session.on("close", () => {
      activeH2Sessions.delete(session);
      onRequestDone?.();
    });
    session.on("error", () => {
      if (!session.destroyed) session.destroy();
    });

    // Ensure half-opened HTTP/2 connections that stall before completing SETTINGS don't linger
    let settingsReceived = false;
    const handshakeTimer = setTimeout(() => {
      if (!settingsReceived && !session.destroyed) {
        session.destroy();
      }
    }, Math.max(1, handshakeBudgetMs));
    handshakeTimer.unref?.();
    session.once("remoteSettings", () => {
      settingsReceived = true;
      clearTimeout(handshakeTimer);
    });
    session.once("close", () => {
      clearTimeout(handshakeTimer);
    });
  };

  const handleNodeRequest = async (
    req: HttpNodeRequest,
    rawRes: HttpNodeResponse
  ): Promise<void> => {
    servedAnyRequest = true;
    const res = rawRes as CompatServerResponse;
    // Every answer, including fast paths, errors and plans written directly, carries
    // nosniff; `writeHead(status, headers)` merges with headers set here.
    res.setHeader(CONTENT_TYPE_OPTIONS_HEADER, CONTENT_TYPE_OPTIONS_VALUE);
    const isH2 = req.httpVersionMajor >= 2;
    const entry: InFlightEntry = { res, isH2 };
    inFlight.add(entry);
    // Both events can fire. Share one listener and detach the pair on completion
    // instead of retaining two once wrappers for the lifetime of every stream.
    const markDone = () => {
      if (inFlight.delete(entry)) {
        res.off("close", markDone);
        res.off("finish", markDone);
        onRequestDone?.();
      }
    };
    res.on("close", markDone);
    res.on("finish", markDone);

    const sendContext: SendContext = {
      guard: sendGuard,
      refuse: () => {
        if (res.headersSent) {
          abortResponseStream(res, new Error("Response buffer is full"));
          return;
        }
        // Headers already set belong to the response that is not being sent.
        for (const name of res.getHeaderNames()) res.removeHeader(name);
        // Like the 503 sent while starting or draining: the Electric client retries it.
        const body =
          '{"message":"Server is busy sending large responses, retry shortly"}';
        res.writeHead(503, {
          ...corsHeadersFor(req),
          "retry-after": "2",
          "cache-control": "no-store",
          "content-type": "application/json; charset=utf-8",
          "content-length": String(body.length),
        });
        res.end(body);
      },
    };

    let hasSnapshotSlot = false;
    let cleanupAbortListeners: (() => void) | null = null;
    try {
      const method = req.method ?? "GET";
      const rawUrl = req.url ?? "/";
      const isHealthProbe =
        method === "GET" &&
        (rawUrl === "/v1/health" || rawUrl.startsWith("/v1/health?"));

      if (draining && !isHealthProbe && method !== "OPTIONS") {
        // Requests that arrive while draining get a quick 503 the Electric client retries
        // with backoff; HTTP/1.1 closes the connection while HTTP/2 omits forbidden headers.
        const body = '{"message":"Server is shutting down, retry shortly"}';
        const headers: Record<string, string> = {
          ...corsHeadersFor(req),
          "retry-after": "1",
          "cache-control": "no-store",
          "content-type": "application/json; charset=utf-8",
          "content-length": String(body.length),
        };
        if (!isH2) {
          res.shouldKeepAlive = false;
          headers["connection"] = "close";
        }
        res.writeHead(503, headers);
        res.end(body);
        return;
      }

      if ((draining || healthDraining) && !isH2) {
        res.shouldKeepAlive = false;
        res.setHeader("connection", "close");
      }

      // Zero-allocation fast paths for CORS preflight & health probes
      if (method === "OPTIONS") {
        res.writeHead(204, corsHeadersFor(req));
        res.end();
        return;
      }
      if (!resolvedAuth?.onRequest && isHealthProbe) {
        const isDrainingHealth = draining || healthDraining;
        const storageFailing = isStorageFailing();
        const healthy = replicationConnected && !storageFailing && !isDrainingHealth;
        const body = isDrainingHealth
          ? '{"status":"draining"}'
          : storageFailing
            ? '{"status":"storage_unavailable"}'
            : replicationConnected
              ? '{"status":"active"}'
              : '{"status":"starting"}';
        const headers: Record<string, string> = {
          ...corsHeadersFor(req),
          "content-type": "application/json; charset=utf-8",
          "content-length": String(body.length),
        };
        if (isDrainingHealth && !isH2) {
          headers["connection"] = "close";
        }
        res.writeHead(healthy ? 200 : 503, headers);
        res.end(body);
        return;
      }

      const authorityHeader = headerToSingleString(req.headers[":authority"]);
      const hostHeader = headerToSingleString(req.headers.host);
      const effectiveHost = authorityHeader ?? hostHeader;

      // On HTTP/2, validate both `:authority` and `host` (if present) so neither can smuggle.
      const hostMismatchOrInvalid =
        isH2 &&
        hostHeader !== undefined &&
        (hostHeader === "" ||
          HOST_HEADER_FORBIDDEN.test(hostHeader) ||
          (authorityHeader !== undefined &&
            authorityHeader.toLowerCase() !== hostHeader.toLowerCase()));

      let parsedUrl = hostMismatchOrInvalid
        ? null
        : parseRequestTarget(rawUrl, effectiveHost, defaultOrigin, scheme);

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

      // The Fetch `Request` constructor throws on these methods, and both `/v1/query` and the
      // shape auth hooks build one, so answer here before any of that runs. No endpoint
      // supports them; refusing one reveals nothing, so it does not wait for authentication.
      if (FETCH_FORBIDDEN_METHODS.has(method.toUpperCase())) {
        const body = JSON.stringify({ message: `Method ${method} not allowed` });
        res.writeHead(405, {
          ...corsHeadersFor(req),
          allow: "GET, POST, DELETE, OPTIONS",
          "cache-control": "no-store",
          "content-type": "application/json; charset=utf-8",
          "content-length": String(Buffer.byteLength(body)),
        });
        res.end(body);
        return;
      }

      // The dashboard runs after the Host and method checks above, so a malformed Host or a
      // TRACE on a dashboard path gets the same 400/405 as any other path.
      if (dashboard && (await dashboard.handleNode(req, rawRes, parsedUrl))) {
        return;
      }

      let reqAbort: AbortController | null = null;
      const reqStream =
        "stream" in req && req.stream ? req.stream : undefined;
      const getSignal = (): AbortSignal => {
        if (!reqAbort) {
          reqAbort = new AbortController();
          const onClose = () => {
            if (!res.writableEnded) {
              reqAbort!.abort();
            }
          };
          if (
            (req.aborted ||
              isResponseDestroyed(res) ||
              reqStream?.aborted ||
              reqStream?.closed) &&
            !res.writableEnded
          ) {
            reqAbort.abort();
          } else {
            req.on("aborted", onClose);
            res.on("close", onClose);
            if (reqStream) {
              reqStream.on("aborted", onClose);
              reqStream.on("close", onClose);
            }
            cleanupAbortListeners = () => {
              req.off("aborted", onClose);
              res.off("close", onClose);
              if (reqStream) {
                reqStream.off("aborted", onClose);
                reqStream.off("close", onClose);
              }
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
        const declaredLength = headerToSingleString(req.headers["content-length"]);
        if (declaredLength !== undefined) {
          const n = Number(declaredLength);
          if (Number.isFinite(n) && n > MAX_REQUEST_BODY_BYTES) {
            throw new PayloadTooLargeError();
          }
        }
        cachedBodyBuf = await readStreamBodyWithLimit(
          req,
          MAX_REQUEST_BODY_BYTES,
          isH2 ? requestTimeoutMs : 0
        );
        return cachedBodyBuf;
      };

      let lazyWebReq: Request | null = null;
      const buildWebRequest = (): Request => {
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
        if (authorityHeader && !headersInit.has("host")) {
          headersInit.set("host", authorityHeader);
        }
        return new Request(parsedUrl!.href, {
          method,
          headers: headersInit,
          body:
            cachedBodyBuf && cachedBodyBuf.byteLength > 0
              ? new Uint8Array(cachedBodyBuf)
              : undefined,
          signal: getSignal(),
        });
      };

      const isQuery = parsedUrl.pathname === "/v1/query";
      // Pre-read POST body before invoking auth / `authorizeRequest` hooks so `toWebRequest()` stays synchronous
      if (
        (isQuery || config.authorizeRequest || effectiveShapeAuth) &&
        method !== "GET" &&
        method !== "HEAD" &&
        method !== "DELETE"
      ) {
        await readBodyBuffer();
      }

      const handle = isQuery ? queryCore : coreHandler;
      let plan: SlipstreamResponsePlan | null = await handle({
        method,
        url: parsedUrl,
        getHeader(lowerName) {
          const val = req.headers[lowerName];
          if (val !== undefined) {
            return Array.isArray(val) ? val.join(", ") : val;
          }
          if (lowerName === "host" && authorityHeader !== undefined) {
            return authorityHeader;
          }
          return null;
        },
        async readBodyText() {
          const buf = await readBodyBuffer();
          return utf8BodyDecoder.decode(buf);
        },
        getSignal,
        toWebRequest() {
          if (cachedBodyBuf && cachedBodyBuf.byteLength > 0) {
            return buildWebRequest();
          }
          if (!lazyWebReq) {
            lazyWebReq = buildWebRequest();
          }
          return lazyWebReq;
        },
      });

      if (isH2) {
        sanitizeH2Headers(plan.headers);
      }

      switch (plan.body.kind) {
        case "web-response": {
          await sendCustomWebResponse(
            req,
            res,
            isH2,
            plan.body.response,
            getSignal,
            gzipAsync,
            sendContext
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
            { raw: Buffer.from(plan.body.text) },
            compressPage,
            sendContext
          );
          return;
        }
        case "json-slices":
        case "raw-json-array": {
          // The rows of a page of the log: every response that sends that page
          // holds the same array.
          const shared = plan.body.kind === "raw-json-array" ? plan.body : null;
          const body = prepareJsonBody(plan.body, plan.headers);
          if (body.kind === "raw-json-array") {
            const { rawItems, trailingJson } = body;
            if (parsedUrl.searchParams.get("offset") === "-1") {
              hasSnapshotSlot = await initialPages.acquire(getSignal());
              if (!hasSnapshotSlot || isResponseDestroyed(res)) return;
            }
            // The slot limits how many initial pages are encoded and compressed at
            // once. It goes back as soon as this one is ready to be written: a
            // client that is slow to take its page must not keep others waiting.
            const releaseSlot = () => {
              if (!hasSnapshotSlot) return;
              hasSnapshotSlot = false;
              initialPages.release();
            };
            const share = parsedUrl.searchParams.get("live") === "true" && rawItems.length <= 256;
            await sendBufferedText(
              req,
              res,
              plan.status,
              plan.headers,
              encodePage(rawItems, trailingJson, share),
              compressPage,
              sendContext,
              releaseSlot
            );
            return;
          }

          // The response is held until the client has taken it. The rows of a shape
          // page are shared by every connection that is sent that page, so they
          // count once; rows read for this request alone count in full.
          const lease = sendGuard.admit(
            STREAM_OVERHEAD_BYTES + (shared ? 0 : body.approxBytes ?? 0),
            shared?.rawItems
          );
          if (!lease) {
            sendContext.refuse();
            return;
          }
          try {
            const acceptEnc =
              headerToSingleString(req.headers["accept-encoding"]) ?? "";
            const useGzip =
              plan.status === 200 && acceptsGzipEncoding(acceptEnc);
            await streamJsonSlices(
              res,
              plan.status,
              plan.headers,
              // The same bytes either way. The rows of a page are cut without
              // building each line first, which would copy a large row for every
              // response that sends it.
              shared
                ? jsonLinePieces(shared.rawItems, shared.trailingJson)
                : boundedPieces(body.slices),
              useGzip,
              sendGuard
            );
          } finally {
            lease.release();
          }
          return;
        }
        case "sse": {
          // Hooks are done. Release request parsing state and response headers before
          // suspending this handler for the lifetime of the event stream.
          lazyWebReq = null;
          parsedUrl = null;
          cachedBodyBuf = null;
          res.writeHead(plan.status, plan.headers);
          flushHeadersCompat(res);
          const { send, signal } = plan.body;
          plan = null;
          // Each frame is at most about one slice, and the next one is only built
          // once the socket took this one: a stalled client holds little, and the
          // send timeout sees every frame a slow client takes.
          watchSend(res, sendGuard);
          await send((frame) => writeBackpressured(res, frame), signal);
          if (!res.writableEnded && !isResponseDestroyed(res)) res.end();
          return;
        }
      }
    } catch (err) {
      if (err instanceof ReadRefusedError) {
        sendContext.refuse();
        return;
      }

      if (err instanceof PayloadTooLargeError) {
        if (!res.headersSent) {
          const payload = '{"error":"Payload too large"}';
          const headers: Record<string, string> = {
            ...corsHeadersFor(req),
            "content-type": "application/json; charset=utf-8",
            "content-length": String(payload.length),
          };
          if (!isH2) {
            res.shouldKeepAlive = false;
            headers["connection"] = "close";
          }
          res.writeHead(413, headers);
          if (isH2) {
            res.end(payload, () => finishOversizedRequest(req, res));
          } else {
            // The full response is framed by Content-Length. Send it immediately,
            // but wait to end the connection until pending upload writes drain.
            res.write(payload);
            finishOversizedRequest(req, res);
          }
        } else {
          finishOversizedRequest(req, res);
        }
        return;
      }

      if (err instanceof RequestTimeoutError) {
        if (!res.headersSent) {
          const payload = '{"message":"Request timeout"}';
          const headers: Record<string, string> = {
            ...corsHeadersFor(req),
            "content-type": "application/json; charset=utf-8",
            "content-length": String(payload.length),
          };
          if (!isH2) {
            res.shouldKeepAlive = false;
            headers["connection"] = "close";
          }
          res.writeHead(408, headers);
          res.end(payload, () => {
            if (isH2) {
              finishOversizedRequest(req, res);
            } else if (!req.destroyed) {
              req.destroy();
            }
          });
        } else {
          if (isH2) {
            finishOversizedRequest(req, res);
          } else if (!req.destroyed) {
            req.destroy();
          }
        }
        return;
      }

      if (!res.headersSent) {
        const msg = JSON.stringify({
          message: err instanceof Error ? err.message : "Internal Server Error",
        });
        res.writeHead(500, {
          ...corsHeadersFor(req),
          "content-type": "application/json; charset=utf-8",
          "content-length": String(Buffer.byteLength(msg)),
        });
        res.end(msg);
      } else if (!res.writableEnded) {
        abortResponseStream(
          res,
          err instanceof Error ? err : new Error("Internal Server Error")
        );
      }
    } finally {
      if (hasSnapshotSlot) initialPages.release();
      if (cleanupAbortListeners) {
        (cleanupAbortListeners as () => void)();
      }
      if (res.writableEnded || isResponseDestroyed(res)) {
        markDone();
      }
      // A response the socket did not take at once is waiting for its client: give
      // up on it if the client never reads. (Streamed responses are watched earlier.)
      if (res.writableEnded && !isResponseDestroyed(res)) {
        sendGuard.watchIfPending(res, () =>
          abortResponseStream(res, new Error("Send timeout"))
        );
      }
    }
  };

  let listenerServer: net.Server;
  let closeIdleSockets: (() => void) | null = null;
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
      configureHttp1Timeouts(
        h2Secure,
        keepAliveTimeoutMs,
        headersTimeoutMs,
        requestTimeoutMs
      );
      h2Secure.on("connection", trackSocket);
      h2Secure.on("secureConnection", trackSocket);
      h2Secure.on("session", (session) => trackH2Session(session));
      h2Secure.on("sessionError", () => {});
      listenerServer = h2Secure as unknown as net.Server;
    } else {
      const h1Secure = https.createServer(
        {
          key: config.tls.key,
          cert: config.tls.cert,
        },
        handleNodeRequest
      );
      configureHttp1Timeouts(
        h1Secure,
        keepAliveTimeoutMs,
        headersTimeoutMs,
        requestTimeoutMs
      );
      h1Secure.on("connection", trackSocket);
      h1Secure.on("secureConnection", trackSocket);
      closeIdleSockets = () => h1Secure.closeIdleConnections?.();
      listenerServer = h1Secure;
    }
  } else if (enableHttp2) {
    const mux = createCleartextHttp1And2Server({
      onRequest: handleNodeRequest,
      trackSocket,
      trackH2Session,
      keepAliveTimeoutMs,
      headersTimeoutMs,
      requestTimeoutMs,
    });
    closeIdleSockets = mux.closeIdleSockets;
    listenerServer = mux.server;
  } else {
    const h1Server = http.createServer(handleNodeRequest);
    configureHttp1Timeouts(
      h1Server,
      keepAliveTimeoutMs,
      headersTimeoutMs,
      requestTimeoutMs
    );
    h1Server.on("connection", trackSocket);
    closeIdleSockets = () => h1Server.closeIdleConnections?.();
    listenerServer = h1Server;
  }

  if (initialConnectPromise) {
    await Promise.race([
      initialConnectPromise,
      sleepWithAbort(initialConnectTimeoutMs, abortController.signal),
    ]);
  }

  try {
    await new Promise<void>((resolve, reject) => {
      const onListenError = (err: Error) => reject(err);
      listenerServer.once("error", onListenError);
      listenerServer.listen(requestedPort, hostname, () => {
        listenerServer.off("error", onListenError);
        resolve();
      });
    });
  } catch (err) {
    abortController.abort();
    if (replicationLoopPromise) {
      await replicationLoopPromise.catch(() => {});
    }
    await cleanupStartupResources();
    throw err;
  }

  const addr = listenerServer.address();
  const actualPort =
    typeof addr === "object" && addr ? addr.port : requestedPort;
  defaultOrigin = `${scheme}://${hostname}:${actualPort}`;

  return {
    port: actualPort,
    url: defaultOrigin,
    handler,
    shapeManager,
    liveQueryManager,
    publicationManager,
    store,
    sendGuard,
    async stop() {
      if (stopPromise) return stopPromise;
      stopPromise = (async () => {
        // 0. Flip `/v1/health` to `503 {"status":"draining"}` immediately. If a pre-drain
        //    LB grace window is configured, keep serving `/v1/shape` & `/v1/query` (with `Connection: close`)
        //    while proxies cut over; do not close idle keep-alive sockets yet so clients
        //    pipelining their next request never hit a TCP RST (`ECONNRESET`).
        healthDraining = true;
        if (preDrainDelayMs > 0) {
          await new Promise((r) => setTimeout(r, preDrainDelayMs));
        }

        // 1. Fail health checks so load balancers move on. New HTTP/1.1 requests get 503 +
        //    `Retry-After: 1` + `Connection: close`, in-flight HTTP/1.1 responses close when done,
        //    and active HTTP/2 sessions receive graceful `GOAWAY` (NO_ERROR) so clients open no new streams.
        draining = true;
        const toDrain = new Set(inFlight);
        for (const entry of toDrain) {
          if (!entry.isH2) {
            entry.res.shouldKeepAlive = false;
            if (!entry.res.headersSent) {
              entry.res.setHeader("connection", "close");
            }
          }
        }
        for (const session of activeH2Sessions) {
          if (!session.closed && !session.destroyed) {
            session.goaway(NGHTTP2_NO_ERROR, 0x7fffffff);
          }
        }

        // 2. Answer pending long-polls and end SSE streams at each client's current offset.
        liveQueryManager.drainLiveRequests();

        // 3. Wait for in-flight responses and handler calls to finish.
        const drainDeadline = Date.now() + drainTimeoutMs;
        const waitUntil = async (done: () => boolean, deadline: number) => {
          while (!done() && Date.now() < deadline) {
            let timer: ReturnType<typeof setTimeout> | undefined;
            await new Promise<void>((resolve) => {
              onRequestDone = resolve;
              onHandlerCallDone = resolve;
              timer = setTimeout(resolve, Math.max(0, deadline - Date.now()));
            });
            clearTimeout(timer);
            onRequestDone = null;
            onHandlerCallDone = null;
          }
        };
        await waitUntil(
          () =>
            [...toDrain].every((r) => !inFlight.has(r)) &&
            inFlightHandlerCalls === 0,
          drainDeadline
        );
        if (
          servedAnyRequest ||
          activeSockets.size > 0 ||
          activeH2Sessions.size > 0
        ) {
          // 3b. Short grace so pooled keep-alive / HTTP/2 clients (on both Node and Bun) that just
          //     finished a 200 response send their next request now and receive
          //     `503 Retry-After: 1` + `Connection: close` instead of racing `listenerServer.close()`.
          await new Promise((r) =>
            setTimeout(r, Math.max(0, Math.min(200, drainDeadline - Date.now())))
          );
        }

        // 4. Stop accepting new TCP connections, let any newly accepted socket deliver its
        //    request and receive 503, then close idle sockets & HTTP/2 sessions cleanly.
        //
        //    Both closes run right after an event-loop poll phase (`afterPendingIo`). Run
        //    straight from a timer they would miss whatever arrived since the last poll: a
        //    connection still in the kernel accept queue, or the next request on a pooled
        //    keep-alive socket that has reached the kernel but not this process. Closing then
        //    makes the kernel answer with a TCP RST, so the client gets ECONNRESET instead of
        //    `503 Retry-After: 1` + `Connection: close` (or a clean ECONNREFUSED).
        await afterPendingIo();
        const closed = listenerServer.listening
          ? new Promise<void>((resolve) => listenerServer.close(() => resolve()))
          : Promise.resolve();
        if (!("Bun" in globalThis) && activeSockets.size > 0) {
          await waitUntil(
            () => activeSockets.size === 0 && inFlight.size === 0,
            Math.min(drainDeadline, Date.now() + 50)
          );
        }
        await afterPendingIo();
        closeIdleSockets?.();
        for (const session of activeH2Sessions) {
          if (!session.closed && !session.destroyed) {
            session.close();
          }
        }
        await waitUntil(
          () =>
            inFlight.size === 0 &&
            activeH2Sessions.size === 0 &&
            activeSockets.size === 0,
          Math.min(drainDeadline, Date.now() + 500)
        );
        for (const session of activeH2Sessions) {
          if (!session.destroyed) session.destroy();
        }
        activeH2Sessions.clear();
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
        dashboard?.close();
        liveQueryManager.close();
        store.close?.();
        sendGuard.close();
      })();
      return stopPromise;
    },
  };
}

/**
 * Resolves only after the event loop has polled for I/O, so pending connections have been
 * accepted and pending socket data read. A promise continuation that runs from a timer
 * callback has not seen I/O that arrived since the previous poll. Bun can run chained
 * immediates without polling under load, so cross a timer tick there before closing.
 */
async function afterPendingIo(): Promise<void> {
  await new Promise((resolve) => setImmediate(resolve));
  await new Promise((resolve) =>
    "Bun" in globalThis ? setTimeout(resolve, 1) : setImmediate(resolve)
  );
}

type HttpNodeRequest = http.IncomingMessage | http2.Http2ServerRequest;
type HttpNodeResponse = http.ServerResponse | http2.Http2ServerResponse;

interface InFlightEntry {
  res: CompatServerResponse;
  isH2: boolean;
}

/**
 * Common subset of `http.ServerResponse` and `http2.Http2ServerResponse` so
 * overloaded method unions (`writeHead`, `write`, `end`, `destroy`) typecheck
 * under strict TypeScript.
 */
interface CompatServerResponse {
  statusCode: number;
  shouldKeepAlive?: boolean;
  readonly headersSent: boolean;
  readonly writableEnded: boolean;
  readonly writableLength?: number;
  readonly destroyed?: boolean;
  readonly stream?: http2.ServerHttp2Stream;
  setHeader(name: string, value: number | string | readonly string[]): unknown;
  getHeaderNames(): string[];
  removeHeader(name: string): void;
  writeHead(
    statusCode: number,
    headers?: http.OutgoingHttpHeaders
  ): unknown;
  flushHeaders?(): void;
  write(chunk: Uint8Array | string): boolean;
  end(chunk?: Uint8Array | string, cb?: () => void): unknown;
  destroy(error?: Error): unknown;
  listenerCount(event: string): number;
  on(event: "close" | "drain" | "finish" | "error", listener: (...args: unknown[]) => void): unknown;
  once(event: "close" | "finish" | "error", listener: (...args: unknown[]) => void): unknown;
  off(event: "close" | "drain" | "finish" | "error", listener: (...args: unknown[]) => void): unknown;
}

/** What the functions that send a response body need to stay inside the memory budget. */
interface SendContext {
  guard: SendGuard;
  /** Answers `503` with `Retry-After` in place of a response the budget has no room for. */
  refuse(): void;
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

function sanitizeH2Headers(headers: Record<string, string>): void {
  for (const key of Object.keys(headers)) {
    if (HTTP2_FORBIDDEN_RESPONSE_HEADERS.has(key.toLowerCase())) {
      delete headers[key];
    }
  }
}

function headerToSingleString(
  val: string | string[] | undefined
): string | undefined {
  if (val === undefined) return undefined;
  return Array.isArray(val) ? val.join(", ") : val;
}

function isResponseDestroyed(res: CompatServerResponse): boolean {
  return Boolean(res.destroyed || res.stream?.destroyed || res.stream?.closed);
}

function abortResponseStream(res: CompatServerResponse, err: Error): void {
  if (isResponseDestroyed(res)) return;
  if (res.listenerCount("error") === 0) {
    res.on("error", () => {});
  }
  res.destroy(err);
}

function flushHeadersCompat(res: CompatServerResponse): void {
  if (typeof res.flushHeaders === "function") {
    res.flushHeaders();
  } else if (!res.headersSent) {
    res.writeHead(res.statusCode);
  }
}

function readStreamBodyWithLimit(
  req: HttpNodeRequest,
  maxBytes: number,
  timeoutMs: number
): Promise<Buffer> {
  return new Promise<Buffer>((resolve, reject) => {
    const chunks: Buffer[] = [];
    let totalBodyBytes = 0;
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | null = null;

    const cleanup = () => {
      if (timer) {
        clearTimeout(timer);
        timer = null;
      }
      req.off("data", onData);
      req.off("end", onEnd);
      req.off("error", onError);
      req.off("aborted", onAborted);
    };

    const fail = (err: Error) => {
      if (settled) return;
      settled = true;
      cleanup();
      // Pause instead of `req.destroy()` (which `for await` unwinding triggers) so
      // HTTP/1.1 sockets stay alive long enough to flush the 413/408 response.
      req.pause?.();
      reject(err);
    };

    const onData = (c: Buffer | string) => {
      const buf = Buffer.isBuffer(c) ? c : Buffer.from(c);
      totalBodyBytes += buf.length;
      if (totalBodyBytes > maxBytes) {
        fail(new PayloadTooLargeError());
        return;
      }
      chunks.push(buf);
    };

    const onEnd = () => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve(
        chunks.length === 0
          ? Buffer.alloc(0)
          : chunks.length === 1
            ? chunks[0]!
            : Buffer.concat(chunks)
      );
    };

    const onError = (err: Error) => fail(err);
    const onAborted = () => fail(new Error("Request aborted"));

    if (timeoutMs > 0) {
      timer = setTimeout(() => fail(new RequestTimeoutError()), timeoutMs);
      timer.unref?.();
    }

    req.on("data", onData);
    req.once("end", onEnd);
    req.once("error", onError);
    req.once("aborted", onAborted);
  });
}

function finishOversizedRequest(req: HttpNodeRequest, res: CompatServerResponse): void {
  if (req.httpVersionMajor >= 2) {
    const stream = "stream" in req ? req.stream : undefined;
    if (!req.complete && stream && !stream.closed && !stream.destroyed) {
      stream.close(NGHTTP2_NO_ERROR);
    }
    return;
  }
  if (req.complete || req.destroyed) {
    res.end();
    return;
  }
  const timer = setTimeout(() => req.destroy(), 200);
  timer.unref?.();
  req.once("end", () => {
    clearTimeout(timer);
    res.end();
  });
  req.once("close", () => clearTimeout(timer));
  req.resume();
}

function configureHttp1Timeouts(
  server: object,
  keepAliveTimeoutMs: number,
  headersTimeoutMs: number,
  requestTimeoutMs: number
): void {
  const target = server as {
    keepAliveTimeout?: number;
    headersTimeout?: number;
    requestTimeout?: number;
  };
  target.keepAliveTimeout = keepAliveTimeoutMs;
  target.headersTimeout = headersTimeoutMs;
  target.requestTimeout = requestTimeoutMs;
}

/**
 * Full 24-byte RFC 9113 §3.4 HTTP/2 client connection preface
 * (`"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"`). `PRI` is reserved so no valid HTTP/1.1
 * request starts with these bytes.
 */
const H2_PREFACE = Buffer.from("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");

function sendHttp1TimeoutAndDestroy(
  socket: net.Socket,
  res?: http.ServerResponse
): void {
  if (socket.destroyed) return;
  if (res) {
    // The body deadline can expire while the 413 is already on the wire.
    if (res.headersSent || res.writableEnded) {
      socket.destroy();
      return;
    }
    res.shouldKeepAlive = false;
    res.writeHead(408, {
      connection: "close",
      "content-length": "0",
      [CONTENT_TYPE_OPTIONS_HEADER]: CONTENT_TYPE_OPTIONS_VALUE,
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
      "HTTP/1.1 408 Request Timeout\r\nConnection: close\r\nContent-Length: 0\r\n" +
        `${CONTENT_TYPE_OPTIONS_HEADER}: ${CONTENT_TYPE_OPTIONS_VALUE}\r\n\r\n`,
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
  onRequest: (req: HttpNodeRequest, res: HttpNodeResponse) => void;
  trackSocket: (sock: net.Socket) => void;
  trackH2Session: (
    session: http2.ServerHttp2Session,
    handshakeBudgetMs?: number
  ) => void;
  keepAliveTimeoutMs: number;
  headersTimeoutMs: number;
  requestTimeoutMs: number;
}): { server: net.Server; closeIdleSockets: () => void } {
  const h1Server = http.createServer(opts.onRequest);
  configureHttp1Timeouts(
    h1Server,
    opts.keepAliveTimeoutMs,
    opts.headersTimeoutMs,
    opts.requestTimeoutMs
  );

  const idleH1Sockets = new Map<net.Socket, number>();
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
      idleH1Sockets.delete(socket);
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
      idleH1Sockets.set(socket, bytesReadAtIdle);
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
        idleH1Sockets.delete(socket);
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

        const onResDone = () => {
          res.off("finish", onResDone);
          res.off("close", onResDone);
          clearBodyTimer();
          inFlightRequests = Math.max(0, inFlightRequests - 1);
          if (inFlightRequests === 0 && !socket.destroyed) {
            bytesReadAtIdle = socket.bytesRead;
            scheduleKeepAliveWatch(Date.now());
          }
        };
        res.on("finish", onResDone);
        res.on("close", onResDone);
      },
    });

    const onData = () => {
      idleH1Sockets.delete(socket);
      if (inFlightRequests === 0 && !awaitingHeaders) {
        if (idlePollTimer) {
          clearTimeout(idlePollTimer);
          idlePollTimer = null;
        }
        startHeadersTimer(opts.headersTimeoutMs);
      }
    };

    socket.on("data", onData);
    socket.on("close", () => {
      idleH1Sockets.delete(socket);
      clearSocketTimers();
      socket.removeListener("data", onData);
    });

    startHeadersTimer(initialHeadersBudgetMs);
  };

  const h2cBudgets = new WeakMap<net.Socket, number>();
  const h2cServer = http2.createServer(opts.onRequest);
  h2cServer.on("sessionError", () => {});
  h2cServer.on("session", (session) => {
    const budget = session.socket
      ? (h2cBudgets.get(session.socket as net.Socket) ?? opts.headersTimeoutMs)
      : opts.headersTimeoutMs;
    opts.trackH2Session(session, budget);
  });

  const server = net.createServer((socket) => {
    opts.trackSocket(socket);
    const connectedAt = Date.now();

    let pending: Buffer | null = null;
    let handedOff = false;

    const cleanupPeek = () => {
      clearTimeout(idleTimer);
      socket.removeListener("readable", onReadable);
      socket.removeListener("end", onPreHandoffEnd);
      socket.removeListener("error", onPreHandoffError);
      socket.removeListener("close", cleanupPeek);
    };

    const onPreHandoffError = () => {
      cleanupPeek();
      socket.destroy();
    };

    const onPreHandoffEnd = () => {
      if (!handedOff) {
        cleanupPeek();
        socket.destroy();
      }
    };

    const idleTimer = setTimeout(() => {
      if (!handedOff) {
        const partialLen = pending?.length ?? 0;
        cleanupPeek();
        if (partialLen > 0 && partialLen < 4) {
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
      const remainingHeadersMs = Math.max(
        1,
        opts.headersTimeoutMs - (Date.now() - connectedAt)
      );
      if (target === h1Server) {
        attachHttp1Timeouts(socket, remainingHeadersMs);
      } else {
        h2cBudgets.set(socket, remainingHeadersMs);
      }
      socket.unshift(buf);
      target.emit("connection", socket);
    };

    const onReadable = () => {
      while (!handedOff) {
        const chunk = socket.read() as Buffer | null;
        if (!chunk) return;
        const buf = pending ? Buffer.concat([pending, chunk]) : chunk;
        const checkLen = Math.min(buf.length, H2_PREFACE.length);
        for (let i = 0; i < checkLen; i++) {
          if (buf[i] !== H2_PREFACE[i]) {
            handoff(h1Server, buf);
            return;
          }
        }
        if (buf.length >= H2_PREFACE.length) {
          handoff(h2cServer, buf);
          return;
        }
        pending = buf;
      }
    };

    socket.on("error", onPreHandoffError);
    socket.on("close", cleanupPeek);
    socket.on("end", onPreHandoffEnd);
    socket.on("readable", onReadable);
  });

  return {
    server,
    closeIdleSockets: () => {
      h1Server.closeIdleConnections?.();
      for (const [sock, bytesAtIdle] of idleH1Sockets) {
        if (sock.bytesRead === bytesAtIdle && !sock.destroyed) {
          sock.destroy();
        }
      }
    },
  };
}

/**
 * Characters that end the authority of a URL or are forbidden in a `Host` / `:authority` header.
 */
const HOST_HEADER_FORBIDDEN = /[\x00-\x20\x7f/\\?#@]/;

/** Methods the Fetch `Request` constructor refuses ("forbidden methods" in the Fetch spec). */
const FETCH_FORBIDDEN_METHODS = new Set(["CONNECT", "TRACE", "TRACK"]);

/**
 * Builds the request URL from the request target and the `Host` / `:authority` header,
 * or returns `null` when either is malformed (answered with 400).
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

async function pumpSseStream(
  res: CompatServerResponse,
  stream: ReadableStream<Uint8Array>,
  sig: AbortSignal
): Promise<void> {
  const reader = stream.getReader();
  const onAbort = () => {
    void reader.cancel().catch(() => {});
  };
  if (sig.aborted) {
    onAbort();
  } else {
    sig.addEventListener("abort", onAbort, { once: true });
  }
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (isResponseDestroyed(res) || sig.aborted) {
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
    sig.removeEventListener("abort", onAbort);
    reader.releaseLock();
  }
  if (!res.writableEnded && !isResponseDestroyed(res)) {
    res.end();
  }
}

async function sendCustomWebResponse(
  req: HttpNodeRequest,
  res: CompatServerResponse,
  isH2: boolean,
  webRes: Response,
  getSignal: () => AbortSignal,
  gzipAsyncFn: (
    buf: zlib.InputType,
    options?: zlib.ZlibOptions
  ) => Promise<Buffer>,
  send: SendContext
): Promise<void> {
  res.statusCode = webRes.status;
  // `Headers.forEach` yields each `Set-Cookie` separately and `setHeader` replaces,
  // so forward `Set-Cookie` as an array via `getSetCookie()`.
  webRes.headers.forEach((v, k) => {
    const lower = k.toLowerCase();
    if (lower === "set-cookie") return;
    if (isH2 && HTTP2_FORBIDDEN_RESPONSE_HEADERS.has(lower)) return;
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
    flushHeadersCompat(res);
    watchSend(res, send.guard);
    await pumpSseStream(res, webRes.body, sig);
    return;
  }
  const rawBuf = Buffer.from(await webRes.arrayBuffer());
  if (isResponseDestroyed(res) || res.writableEnded) return;
  let compress: (() => Promise<Buffer>) | null = null;
  if (webRes.status === 200 && contentType.includes("application/json")) {
    res.setHeader(
      "vary",
      mergeHeaderToken(webRes.headers.get("vary"), "Accept-Encoding")
    );
    const acceptEnc = headerToSingleString(req.headers["accept-encoding"]) ?? "";
    if (rawBuf.byteLength >= MIN_GZIP_BYTES && acceptsGzipEncoding(acceptEnc)) {
      compress = () => gzipAsyncFn(rawBuf, { level: 4 });
    }
  }
  await sendWholeBody(
    res,
    rawBuf,
    compress,
    (byteLength, gzipped) => {
      if (gzipped) res.setHeader("content-encoding", "gzip");
      res.setHeader("content-length", String(byteLength));
    },
    send
  );
}

// A pending gzip owns native buffers even while waiting for a worker. Bound
// the initial pages being encoded per server and drop disconnected waiters.
class InitialPageQueue {
  private available = 32;
  private readonly waiting = new Set<() => void>();

  async acquire(signal: AbortSignal): Promise<boolean> {
    if (signal.aborted) return false;
    if (this.available > 0) {
      this.available--;
      return true;
    }
    return new Promise<boolean>((resolve) => {
      const admit = () => {
        signal.removeEventListener("abort", cancel);
        resolve(true);
      };
      const cancel = () => {
        this.waiting.delete(admit);
        resolve(false);
      };
      this.waiting.add(admit);
      signal.addEventListener("abort", cancel, { once: true });
    });
  }

  release(): void {
    const next = this.waiting.values().next().value;
    if (next) {
      this.waiting.delete(next);
      next();
    } else {
      this.available++;
    }
  }
}

function addVaryAcceptEncoding(headers: Record<string, string>): void {
  headers["vary"] = mergeHeaderToken(headers["vary"], "Accept-Encoding");
}

async function sendBufferedText(
  req: HttpNodeRequest,
  res: CompatServerResponse,
  status: number,
  headers: Record<string, string>,
  page: BufferedPage,
  compress: (raw: Buffer) => Promise<Buffer>,
  send: SendContext,
  /** Called once the body is ready, right before its first byte is written. */
  onReady?: () => void
): Promise<void> {
  const rawBuf = page.raw;
  const contentType = headers["content-type"] ?? "";
  const isJson = status === 200 && contentType.includes("application/json");
  const acceptEnc = headerToSingleString(req.headers["accept-encoding"]) ?? "";
  await sendWholeBody(
    res,
    rawBuf,
    isJson && rawBuf.byteLength >= MIN_GZIP_BYTES && acceptsGzipEncoding(acceptEnc)
      ? () => gzipPage(page, compress)
      : null,
    (byteLength, gzipped) => {
      onReady?.();
      if (isJson) addVaryAcceptEncoding(headers);
      if (gzipped) headers["content-encoding"] = "gzip";
      headers["content-length"] = String(byteLength);
      res.writeHead(status, headers);
    },
    send
  );
}

/**
 * Sends a body that is complete in memory, or what `compress` makes of it when that
 * is given. `begin` is called once with the final length, right before the first byte, to
 * set the status and headers.
 *
 * A body of up to `SEND_SLICE_BYTES` goes out in one write, as the socket buffer
 * usually takes it at once. A larger one needs room in the memory budget (or the
 * request is answered with 503) and is written slice by slice, each waiting for the
 * socket to take the one before, so that the send timeout can tell a slow client
 * from one that stopped reading.
 */
async function sendWholeBody(
  res: CompatServerResponse,
  rawBuf: Buffer,
  compress: (() => Promise<Buffer>) | null,
  begin: (byteLength: number, gzipped: boolean) => void,
  send: SendContext
): Promise<void> {
  let lease: BufferLease | null = null;
  if (rawBuf.byteLength > SEND_SLICE_BYTES) {
    // Before compressing: until then the uncompressed copy waits for the thread pool.
    lease = send.guard.admit(rawBuf.byteLength);
    if (!lease) {
      send.refuse();
      return;
    }
  }
  try {
    const body = compress ? await compress() : rawBuf;
    if (isResponseDestroyed(res) || res.writableEnded) return;
    begin(body.byteLength, compress !== null);
    if (body.byteLength <= SEND_SLICE_BYTES) {
      res.end(body);
      return;
    }
    watchSend(res, send.guard);
    for (let at = 0; at < body.byteLength; at += SEND_SLICE_BYTES) {
      const ok = await writeBackpressured(
        res,
        body.subarray(at, at + SEND_SLICE_BYTES)
      );
      if (!ok) return;
    }
    await endAndWaitUntilSent(res);
  } finally {
    lease?.release();
  }
}

/** Aborts `res` when its client accepts nothing for the send timeout. */
function watchSend(res: CompatServerResponse, guard: SendGuard): void {
  guard.watch(res, () => abortResponseStream(res, new Error("Send timeout")));
}

/** Ends `res` and waits until the socket has taken everything or the connection is gone. */
function endAndWaitUntilSent(res: CompatServerResponse): Promise<void> {
  if (res.writableEnded || isResponseDestroyed(res)) return Promise.resolve();
  return new Promise<void>((resolve) => {
    const onDone = () => {
      res.off("finish", onDone);
      res.off("close", onDone);
      resolve();
    };
    res.once("finish", onDone);
    res.once("close", onDone);
    res.end();
  });
}

type BackpressuredWritable =
  | CompatServerResponse
  | (import("node:stream").Writable & { stream?: undefined });

async function writeBackpressured(
  writable: BackpressuredWritable,
  chunk: string | Uint8Array
): Promise<boolean> {
  if (
    writable.destroyed ||
    writable.writableEnded ||
    writable.stream?.destroyed ||
    writable.stream?.closed
  ) {
    return false;
  }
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

/** `slices`, each cut into pieces of at most about one slice for writing. */
function* boundedPieces(slices: Iterable<string>): Generator<string, void, undefined> {
  for (const slice of slices) yield* splitForSending(slice);
}

async function streamJsonSlices(
  res: CompatServerResponse,
  status: number,
  headers: Record<string, string>,
  pieces: Iterable<string>,
  useGzip: boolean,
  guard: SendGuard
): Promise<void> {
  addVaryAcceptEncoding(headers);
  if (useGzip) {
    headers["content-encoding"] = "gzip";
  }
  res.writeHead(status, headers);
  watchSend(res, guard);

  if (useGzip) {
    // Output chunks of one slice: each one the socket takes counts as progress for
    // the send timeout, and the compressor's buffer stays small per connection.
    const gzip = zlib.createGzip({
      level: 4,
      chunkSize: SEND_SLICE_BYTES,
    });
    gzip.on("error", (err) => {
      abortResponseStream(
        res,
        err instanceof Error ? err : new Error("Compression stream error")
      );
    });
    const onResClose = () => {
      if (!gzip.destroyed) gzip.destroy();
    };
    res.on("close", onResClose);
    gzip.pipe(res as unknown as NodeJS.WritableStream);

    let completed = true;
    try {
      // Small pieces: the compressor holds its input until the output is taken.
      for (const piece of pieces) {
        if (isResponseDestroyed(res) || gzip.destroyed) {
          completed = false;
          break;
        }
        const ok = await writeBackpressured(gzip, piece);
        if (!ok) {
          completed = false;
          break;
        }
      }
      if (!completed) {
        abortResponseStream(res, new Error("Gzip stream aborted"));
        return;
      }
      if (!isResponseDestroyed(res) && !gzip.destroyed) {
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

  // Each write is at most about one slice, also for a row many times that size, so
  // a client that reads a huge row slowly still shows progress to the send timeout.
  for (const piece of pieces) {
    if (isResponseDestroyed(res)) return;
    const ok = await writeBackpressured(res, piece);
    if (!ok) {
      abortResponseStream(res, new Error("Response stream aborted"));
      return;
    }
  }
  // Until the socket has taken the last slice the caller keeps the rows reserved.
  await endAndWaitUntilSent(res);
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
  liveQueryManager: LiveQueryManager;
  signal: AbortSignal;
  onConnected: (storageFailing: boolean) => void;
  onDisconnected: () => void;
  control?: ReplicationControl;
  /**
   * Called when Postgres says our publication does not exist. Recreates it if it can, and
   * resolves to whether it exists now.
   */
  onPublicationMissing?: () => Promise<boolean>;
  /** Called with true each time a transaction could not be stored, false once one is again. */
  onStorageState?: (failing: boolean) => void;
}): Promise<void> {
  const control: ReplicationControl = opts.control ?? newReplicationControl();
  let backoffMs = MIN_REPLICATION_BACKOFF_MS;
  let connectedAt = 0;
  // Set when the stream showed that the database has another history than the store;
  // the next connect drops everything and starts from a fresh slot.
  let divergedReason: string | null = null;
  let storageFailing = false;

  while (!opts.signal.aborted) {
    const client = PostgresWireClient.fromUrl(
      opts.databaseUrl,
      true,
      opts.pgStreamFactory
    );
    control.client = client;
    control.woken = false;
    try {
      await client.connect();
      // A reset pending now is carried out by this attempt: if the attempt fails, the retry
      // waits like any other (slot still busy, Postgres down). Read only once connected: a
      // reset asked for while the connection was being made could not interrupt it (there
      // was no socket to close yet), and this attempt must not resume the old slot.
      const forceReset = control.forceReset;
      const requests = control.requests;
      const plan = await ensureSlotCanResume(client, opts, divergedReason, forceReset);
      const verifier = plan.verifier;
      // Relation messages of a replayed commit describe the table as it was then.
      const relationGuard = verifier && !verifier.isVerified
        ? new ReplayRelationGuard(() => !verifier.isVerified)
        : null;
      const applySchemaChange = (evt: SchemaChangeEvent) => {
        opts.liveQueryManager.handleSchemaChange(evt);
      };
      await client.startLogicalReplication({
        slotName: opts.slotName,
        publicationName: opts.publicationName,
        startLsn: plan.startLsn,
        createSlotIfMissing: opts.createSlotIfMissing,
        signal: opts.signal,
        seedRelations: opts.liveQueryManager.getKnownRelations(),
        onAssemblerReady: (assembler) => {
          // The slot is ours now (START_REPLICATION succeeded), so the stored shapes
          // and the publication can be changed without starving another instance.
          if (plan.reset) {
            plan.reset();
            divergedReason = null;
            if (forceReset !== null && control.requests === requests) {
              control.forceReset = null;
            }
          }
          opts.liveQueryManager.attachAssembler(assembler);
          // Mark `/v1/health` active and `initialSlotReady` ONLY after `START_REPLICATION`
          // receives `CopyBothResponse ('W')`, never before a `55006 slot is active` rejection!
          // The backoff is not reset here: a stream that fails right after it starts (a
          // change Postgres cannot decode, or storage full) would otherwise be retried 5 times a second.
          if (!storageFailing) connectedAt = Date.now();
          opts.onConnected(storageFailing);
        },
        onRelation: async (rel) => {
          if (relationGuard) {
            const { observe, schemaChange } = relationGuard.onRelation(rel);
            if (schemaChange) applySchemaChange(schemaChange);
            if (!observe) return;
          }
          await opts.liveQueryManager.handleObservedRelation(rel);
        },
        onTransaction: async (tx) => {
          if (verifier && verifier.onCommit(tx) === "skip") return;
          opts.liveQueryManager.applyTransaction(tx);
          if (storageFailing) {
            storageFailing = false;
            backoffMs = 200;
            opts.onStorageState?.(false);
            console.error(
              JSON.stringify({ level: "info", msg: "storage writable again, replication resumed" })
            );
          }
        },
        onStreamPosition: verifier
          ? (walEnd) => verifier.onStreamPosition(walEnd)
          : undefined,
        onSchemaChange: (evt) => {
          const report = relationGuard ? relationGuard.onSchemaChange(evt) : evt;
          if (report) applySchemaChange(report);
        },
        // While the synced tables are idle, store the position the stream has caught
        // up to, so it can be confirmed and Postgres can remove the WAL behind it.
        // Never advance past the stored position while replay verification is still pending.
        onIdlePosition: (lsn) => {
          if (verifier && !verifier.isVerified) return;
          try {
            opts.store.setLastAppliedLsn(lsn);
          } catch (err) {
            if (isStorageWriteError(err)) opts.liveQueryManager.events?.storageError("replication");
            throw err;
          }
        },
      });
      if (!opts.signal.aborted) opts.onDisconnected();
    } catch (err) {
      opts.onDisconnected();
      if (opts.signal.aborted) break;
      if (err instanceof HistoryDivergedError) {
        // Nothing of the other history was applied. Reconnect at once and start over.
        divergedReason = err.message;
        console.error(
          JSON.stringify({
            level: "warn",
            msg: "replication stream is not the history the server applied; resetting",
            error: err.message,
          })
        );
        continue;
      }
      const message = err instanceof Error ? err.message : String(err);
      // During a rolling deploy the previous instance may still hold the replication
      // slot ("replication slot ... is active", SQLSTATE 55006). It releases the slot
      // as soon as it stops, so retry at a short fixed interval to take over quickly.
      const slotBusy = message.includes("55006") || /slot .* is active/i.test(message);
      const storageFailure = isStorageWriteError(err);
      if (storageFailure) {
        storageFailing = true;
        opts.onStorageState?.(true);
      }
      // Postgres could not decode a change because our publication did not exist when it
      // was written. That change stays in the slot and fails every attempt (even after a
      // restart, even once the publication is back), so start over from a fresh slot.
      if (
        control.forceReset === null &&
        opts.onPublicationMissing &&
        isPublicationMissingError(message, opts.publicationName)
      ) {
        const exists = await opts.onPublicationMissing().catch(() => false);
        if (exists && opts.createSlotIfMissing && control.forceReset === null) {
          control.forceReset = `Postgres cannot decode changes written while publication "${opts.publicationName}" did not exist`;
          control.woken = true;
          control.requests++;
        }
      }
      const resetRequested = control.forceReset !== null;
      // Retry at once only to carry out a reset asked for during this attempt.
      const resetNow = control.woken && resetRequested;
      // Only a stream that stayed up for a while earns a fast first retry.
      if (!storageFailure && connectedAt > 0 && Date.now() - connectedAt >= STABLE_REPLICATION_MS) {
        backoffMs = MIN_REPLICATION_BACKOFF_MS;
      }
      connectedAt = 0;
      const retryInMs = resetNow ? 0 : slotBusy ? 250 : backoffMs;
      console.error(
        JSON.stringify({
          level: "warn",
          msg: resetNow
            ? "replication stream restarting from a fresh slot"
            : storageFailure
              ? "replication stream failed: could not store a transaction, reconnecting"
              : "replication stream failed, reconnecting",
          error: message,
          ...(resetRequested ? { reason: control.forceReset } : {}),
          retryInMs,
        })
      );
      await sleepOrWake(retryInMs, opts.signal, control);
      // Storage failures cap lower so the server notices room again within a few seconds.
      if (!slotBusy && !resetNow) {
        backoffMs = Math.min(
          backoffMs * 2,
          storageFailure ? 5_000 : MAX_REPLICATION_BACKOFF_MS
        );
      }
    } finally {
      if (control.client === client) control.client = null;
      await client.close().catch(() => {});
    }
  }
}

function envInteger(name: string): number | undefined {
  const n = readEnvNumber(name);
  if (n !== undefined && !Number.isSafeInteger(n)) {
    throw new StartupSettingError(`${name} must be a whole number, got "${process.env[name]}"`);
  }
  return n;
}

/** Where to start streaming, and what to do once the slot is ours. */
interface ResumePlan {
  startLsn: bigint;
  verifier: ReplayVerifier | null;
  /**
   * Drops every shape and live query and moves the saved position to `startLsn`.
   * Run only once START_REPLICATION has succeeded, i.e. while this instance holds the
   * slot: dropping shapes changes the publication, and while another instance of the
   * same deployment streams from the slot, that publication is the one it reads (#147).
   */
  reset: (() => void) | null;
}

/**
 * Makes sure the database still has the history the store was built from and the slot
 * still holds every change after the store's last applied LSN. If not (restored or
 * replaced database, lost, dropped or recreated slot), every shape and live query is
 * dropped so clients refetch, and replication continues from a fresh slot instead of
 * going silently stale or retrying a dead slot forever. Returns where to start
 * streaming, a verifier when the stream must first resend the last applied commit
 * (see `database-history.ts`), and the reset to run once the slot is held.
 *
 * Nothing here changes the publication or the stored shapes: an instance that does
 * not hold the slot must leave both alone. Recreating a slot that another instance is
 * streaming from fails ("replication slot ... is active"), so a waiting instance only
 * retries. Exported for tests.
 */
export async function ensureSlotCanResume(
  client: PostgresWireClient,
  opts: {
    slotName: string;
    createSlotIfMissing: boolean;
    store: ShapeLogStore;
    liveQueryManager: LiveQueryManager;
  },
  divergedReason: string | null,
  forceReason: string | null = null
): Promise<ResumePlan> {
  const storedLsn = opts.store.getLastAppliedLsn();
  const identity = await identifySystem(client);
  const rememberIdentity = () => {
    if (identity) {
      opts.store.setDatabaseIdentity?.({
        systemId: identity.systemId,
        timeline: identity.timeline,
      });
    }
  };
  const resetAt = (
    startLsn: bigint,
    log: (dropped: number) => void
  ): ResumePlan => ({
    startLsn,
    verifier: null,
    reset: () => {
      const dropped = opts.liveQueryManager.resetAllQueries(startLsn);
      // The new start can be below the old position (a slot recreated after the
      // database was restored), so the position is set, not only moved forward.
      rewindStoredLsn(opts.store, startLsn);
      rememberIdentity();
      log(dropped);
    },
  });
  if (forceReason !== null) {
    if (!opts.createSlotIfMissing) {
      throw new Error(
        `${forceReason}: replication slot "${opts.slotName}" must be created again, and slot creation is disabled`
      );
    }
    return resetAt(await recreateReplicationSlot(client, opts.slotName), (dropped) =>
      logSlotReset(forceReason, dropped)
    );
  }
  // Fix the new stream position first, then reset (once the slot is held). Snapshots
  // that start after the reset are taken after the new slot exists; ones already in
  // flight are retaken.
  const resetFromFreshSlot = async (reason: string): Promise<ResumePlan> =>
    resetAt(await recreateReplicationSlot(client, opts.slotName), (dropped) =>
      logHistoryReset(reason, dropped)
    );

  if (divergedReason !== null) {
    return resetFromFreshSlot(divergedReason);
  }
  if (identity) {
    const history = await checkDatabaseHistory({
      current: identity,
      stored: opts.store.getDatabaseIdentity?.() ?? null,
      storedLsn,
      readSwitchPoint: (fromTimeline) =>
        readTimelineSwitchPoint(client, identity.timeline, fromTimeline),
    });
    if (history.kind === "changed") {
      return resetFromFreshSlot(history.reason);
    }
  }

  const check = await checkReplicationSlot(client, opts.slotName, storedLsn);
  const hasShapes = opts.store.listHandles().length > 0;

  if (check.kind === "ok") {
    if (storedLsn > 0n) {
      rememberIdentity();
      return {
        ...planReplayCheck({
          storedLsn,
          lastCommit: opts.store.getLastAppliedCommit?.() ?? null,
          slotConfirmedLsn: check.confirmedFlushLsn,
        }),
        reset: null,
      };
    }
    // Nothing applied yet, so record where the slot starts. Later checks compare
    // against it and can spot a slot that was recreated while we were down.
    const baseline = check.confirmedFlushLsn ?? 0n;
    if (!hasShapes) {
      if (baseline > 0n) opts.store.setLastAppliedLsn(baseline);
      rememberIdentity();
      return { startLsn: opts.store.getLastAppliedLsn(), verifier: null, reset: null };
    }
    // Shapes were stored before any position was recorded (snapshots only, or a
    // store from an older version). Continuity can't be proven, so start over.
    return resetAt(baseline, (dropped) =>
      logSlotReset(
        `replication slot "${opts.slotName}" exists but the store has no recorded position to resume from`,
        dropped
      )
    );
  }

  if (check.kind === "missing" && !opts.createSlotIfMissing) {
    throw new Error(describeSlotCheck(check, opts.slotName));
  }
  // A missing slot with no stored shapes is a normal first start. Create the slot
  // here so its starting point is recorded before any snapshot is persisted.
  if (check.kind === "missing" && !hasShapes && storedLsn === 0n) {
    const start = await recreateReplicationSlot(client, opts.slotName);
    opts.store.setLastAppliedLsn(start);
    rememberIdentity();
    return { startLsn: start, verifier: null, reset: null };
  }

  // Nothing stored to drop: the slot only moved on while this instance was away (for
  // example another instance of the same deployment used it). Still reset once the
  // slot is held: a first snapshot can be in flight with no stored handle yet, and it
  // must be retaken because the WAL it needs was skipped. Log only when the reset
  // dropped something, so a plain handover does not look like data loss.
  if (check.kind === "gap" && !hasShapes) {
    return resetAt(check.confirmedFlushLsn, (dropped) => {
      if (dropped > 0) logSlotReset(describeSlotCheck(check, opts.slotName), dropped);
    });
  }

  const consistentPoint =
    check.kind === "gap"
      ? check.confirmedFlushLsn
      : await recreateReplicationSlot(client, opts.slotName);
  return resetAt(consistentPoint, (dropped) =>
    logSlotReset(describeSlotCheck(check, opts.slotName), dropped)
  );
}

function rewindStoredLsn(store: ShapeLogStore, lsn: bigint): void {
  if (store.rewindLastAppliedLsn) {
    store.rewindLastAppliedLsn(lsn);
  } else {
    store.setLastAppliedLsn(lsn);
  }
}

function logHistoryReset(reason: string, droppedShapes: number): void {
  console.error(
    JSON.stringify({
      level: "warn",
      msg: "database no longer has the history the server applied (restored, rolled back or replaced); dropped shapes and live queries so clients refetch",
      reason,
      droppedShapes,
    })
  );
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
    if (typeof timer === "object" && "unref" in timer) {
      timer.unref();
    }
    signal.addEventListener("abort", onAbort, { once: true });
  });
}
