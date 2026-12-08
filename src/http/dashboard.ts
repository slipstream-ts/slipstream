/**
 * Built-in, zero-dependency observability dashboard (`GET /dashboard`).
 *
 * - `GET  /dashboard`                              static HTML shell (no data; asks for the secret)
 * - `GET  /dashboard/api/stats`                    replication, runtime, storage, shapes, history
 * - `GET  /dashboard/api/postgres`                 slot & publication health (queried on demand, cached)
 * - `POST /dashboard/api/shapes/:handle/compact`   compact one shape's log
 * - `DELETE /dashboard/api/shapes/:handle`         delete (invalidate) one shape; clients get 409 must-refetch
 *
 * Every `/dashboard/api/*` route requires the server secret (`Authorization: Bearer <secret>` or
 * `?secret=`), compared in constant time. The page keeps the secret in `sessionStorage` and only
 * ever sends it as a header, so there are no cookies and no CSRF surface.
 *
 * All sampling is cheap and runs on an unref'd timer: `process.memoryUsage()`, an event-loop delay
 * histogram, two `fs.statSync` calls for the SQLite files, and the store's cached last-applied LSN.
 * Per-shape row counts are cached and only recounted when a shape's offset moves.
 */

import { timingSafeEqual } from "node:crypto";
import fs from "node:fs";
import net from "node:net";
import type http from "node:http";
import { monitorEventLoopDelay, performance, type IntervalHistogram } from "node:perf_hooks";
import { formatLsn } from "../offset.ts";
import type { ShapeManager } from "../engine/shape-manager.ts";
import {
  parsePostgresUrl,
  PostgresWireClient,
  type PgTransportStream,
} from "../pg/wire.ts";
import type { ShapeLogStore } from "../storage/interface.ts";
import { DASHBOARD_HTML } from "./dashboard-page.ts";

export interface DashboardOptions {
  shapeManager: ShapeManager;
  store: ShapeLogStore;
  /** Same secret that guards `/v1/shape`. Without one, the dashboard API is open (only enable it locally). */
  secret?: string;
  /** Mount path. Default `/dashboard`. */
  basePath?: string;
  /** SQLite file backing the store, for file/WAL size. Omit or `:memory:` to skip. */
  sqlitePath?: string;
  databaseUrl?: string;
  pgStreamFactory?: () => PgTransportStream | Promise<PgTransportStream>;
  slotName?: string;
  publicationName?: string;
  isReplicationConnected?: () => boolean;
  /** Open TCP connections on the HTTP server. */
  getOpenConnections?: () => number;
  /** Sample interval for history sparklines. Default 2000 ms; history keeps 150 samples. */
  sampleIntervalMs?: number;
  /** Timeout for the on-demand Postgres health query. Default 5000 ms. */
  pgHealthTimeoutMs?: number;
  /** Cap on rows returned in the shapes table. Default 500. */
  maxShapes?: number;
}

/** The parts of a `node:http` or `node:http2` request the dashboard reads. */
export interface DashboardNodeRequest {
  url?: string;
  method?: string;
  headers: http.IncomingHttpHeaders;
}

/** The parts of a `node:http` or `node:http2` response the dashboard writes. */
export interface DashboardNodeResponse {
  readonly headersSent: boolean;
  once(event: "close", listener: () => void): unknown;
  writeHead(statusCode: number, headers?: http.OutgoingHttpHeaders): unknown;
  end(chunk?: Uint8Array | string): unknown;
}

export interface ElectricDashboard {
  readonly basePath: string;
  /** Returns a Response for dashboard paths, `null` for everything else. */
  handle(request: Request): Promise<Response | null>;
  /**
   * `node:http` hook, called first for every request. Counts live long-poll / SSE clients for
   * non-dashboard requests and serves dashboard requests. Returns `true` when it handled the request.
   */
  handleNode(req: DashboardNodeRequest, res: DashboardNodeResponse): boolean | Promise<boolean>;
  /** Snapshot used by `/dashboard/api/stats` (exposed for tests and embedding). */
  collectStats(): DashboardStats;
  close(): void;
}

export interface DashboardSample {
  t: number;
  lsnBytesPerSec: number;
  rssBytes: number;
  heapUsedBytes: number;
  eventLoopP99Ms: number;
  liveClients: number;
}

export interface DashboardShapeRow {
  handle: string;
  table: string;
  where: string | null;
  columns: string[] | null;
  status: "active" | "invalidated" | "unloaded";
  /** Materialized rows; may lag behind the log (see `countsAsOfMs`). Null until first counted. */
  rowCount: number | null;
  logEntries: number;
  chunkCount: number | null;
  /** When `rowCount`/`chunkCount` were last counted. Counting is throttled to protect the event loop. */
  countsAsOfMs: number | null;
  latestOffset: string;
  createdAtMs: number;
  hasSubqueries: boolean;
}

export interface DashboardStats {
  now: number;
  replication: {
    enabled: boolean;
    connected: boolean;
    slotName: string | null;
    publicationName: string | null;
    lastAppliedLsn: string;
    lsnBytesPerSec: number;
  };
  runtime: {
    runtime: string;
    pid: number;
    uptimeSec: number;
    rssBytes: number;
    heapUsedBytes: number;
    heapTotalBytes: number;
    externalBytes: number;
    cpuPercent: number;
    eventLoop: { meanMs: number; p99Ms: number; maxMs: number };
    openConnections: number | null;
    liveClients: { longPoll: number; sse: number };
  };
  storage: {
    kind: "sqlite" | "memory" | "custom";
    path: string | null;
    fileBytes: number | null;
    walBytes: number | null;
  };
  shapes: { total: number; truncated: boolean; rows: DashboardShapeRow[] };
  history: DashboardSample[];
}

const HISTORY_SIZE = 150;
const PG_CACHE_MS = 10_000;

export function createDashboard(options: DashboardOptions): ElectricDashboard {
  const basePath = (options.basePath ?? "/dashboard").replace(/\/+$/, "");
  const apiPrefix = `${basePath}/api/`;
  const maxShapes = options.maxShapes ?? 500;
  const { shapeManager, store } = options;
  const secretBuf = options.secret ? Buffer.from(options.secret) : null;

  const sqlitePath =
    options.sqlitePath && options.sqlitePath !== ":memory:" ? options.sqlitePath : null;
  const storageKind: DashboardStats["storage"]["kind"] = sqlitePath
    ? "sqlite"
    : store.constructor?.name === "MemoryShapeLogStore" || options.sqlitePath === ":memory:"
      ? "memory"
      : "custom";

  let liveLongPoll = 0;
  let liveSse = 0;

  let loopHist: IntervalHistogram | null = null;
  try {
    loopHist = monitorEventLoopDelay({ resolution: 20 });
    loopHist.enable();
  } catch {
    loopHist = null; // not available on every runtime
  }
  let lastLoop = { meanMs: 0, p99Ms: 0, maxMs: 0 };

  const history: DashboardSample[] = [];
  let prevSample = {
    t: Date.now(),
    lsn: safeLastAppliedLsn(store),
    cpu: process.cpuUsage(),
  };
  let lsnRate = 0;
  let cpuPercent = 0;

  function sample(): void {
    const t = Date.now();
    const lsn = safeLastAppliedLsn(store);
    const cpu = process.cpuUsage();
    const dtSec = Math.max(0.001, (t - prevSample.t) / 1000);
    // The first LSN seen after boot (0 -> current position) is a jump, not ingest; skip it.
    lsnRate = prevSample.lsn > 0n && lsn > prevSample.lsn ? Number(lsn - prevSample.lsn) / dtSec : 0;
    const cpuMicros = cpu.user - prevSample.cpu.user + (cpu.system - prevSample.cpu.system);
    cpuPercent = (cpuMicros / 1000 / (dtSec * 1000)) * 100;
    prevSample = { t, lsn, cpu };

    if (loopHist) {
      const ns = (v: number) => (Number.isFinite(v) ? v / 1e6 : 0);
      lastLoop = {
        meanMs: ns(loopHist.mean),
        p99Ms: ns(loopHist.percentile(99)),
        maxMs: ns(loopHist.max),
      };
      loopHist.reset();
    }

    const mem = process.memoryUsage();
    history.push({
      t,
      lsnBytesPerSec: lsnRate,
      rssBytes: mem.rss,
      heapUsedBytes: mem.heapUsed,
      eventLoopP99Ms: lastLoop.p99Ms,
      liveClients: liveLongPoll + liveSse,
    });
    if (history.length > HISTORY_SIZE) history.shift();
  }

  const timer = setInterval(sample, options.sampleIntervalMs ?? 2000);
  timer.unref?.();

  // Row counts are a synchronous COUNT(*) on SQLite, which blocks the event loop. Bound it:
  // - only shapes in the returned page are counted,
  // - a shape is recounted only after its offset moved AND its cooldown passed (30 s, or
  //   2000x the last count's duration for big shapes, capped at 10 min),
  // - each poll spends at most COUNT_BUDGET_MS on counting; the rest reuse cached (possibly stale)
  //   values and catch up on later polls.
  const COUNT_BUDGET_MS = 10;
  const statsCache = new Map<
    string,
    { offset: string; rowCount: number; chunkCount: number; countedAt: number; cooldownMs: number }
  >();

  function fillCounts(rows: DashboardShapeRow[]): void {
    if (!store.getShapeStats) return;
    const started = performance.now();
    const now = Date.now();
    // Uncounted shapes first, then the stalest.
    const order = rows
      .map((row) => ({ row, cached: statsCache.get(row.handle) }))
      .sort((a, b) => (a.cached?.countedAt ?? -1) - (b.cached?.countedAt ?? -1));
    for (const { row, cached } of order) {
      if (cached) {
        row.rowCount = cached.rowCount;
        row.chunkCount = cached.chunkCount;
        row.countsAsOfMs = cached.countedAt;
        const fresh = cached.offset === row.latestOffset || now - cached.countedAt < cached.cooldownMs;
        if (fresh) continue;
      }
      if (performance.now() - started >= COUNT_BUDGET_MS) continue;
      try {
        const t0 = performance.now();
        const st = store.getShapeStats(row.handle);
        const tookMs = performance.now() - t0;
        const cooldownMs = Math.min(600_000, Math.max(30_000, tookMs * 2000));
        statsCache.set(row.handle, {
          offset: row.latestOffset,
          ...st,
          countedAt: now,
          cooldownMs,
        });
        row.rowCount = st.rowCount;
        row.chunkCount = st.chunkCount;
        row.countsAsOfMs = now;
      } catch {
        // leave cached/null values
      }
    }
  }

  function collectShapes(): DashboardStats["shapes"] {
    let handles: string[];
    try {
      handles = store.listHandles();
    } catch {
      handles = [];
    }
    const rows: DashboardShapeRow[] = [];
    for (const handle of handles) {
      const meta = store.getShapeMeta(handle);
      if (!meta) continue;
      // Not `getShapeByHandle()`: looking at a shape must not refresh its last access, or
      // an open dashboard would keep every shape out of TTL/LRU eviction.
      const instance = shapeManager.peekShapeByHandle(handle);
      const def = meta.definition;
      rows.push({
        handle,
        table: `${def.schema}.${def.table}`,
        where: def.where ?? null,
        columns: def.columns ?? null,
        status: !instance ? "unloaded" : instance.isInvalidated ? "invalidated" : "active",
        rowCount: null,
        logEntries: safe(() => store.getEntryCount(handle), 0),
        chunkCount: null,
        countsAsOfMs: null,
        latestOffset: instance?.currentOffset ?? meta.latestOffset,
        createdAtMs: meta.createdAtMs,
        hasSubqueries: Boolean(instance?.subqueryPlan),
      });
    }
    const live = new Set(handles);
    for (const h of statsCache.keys()) if (!live.has(h)) statsCache.delete(h);
    rows.sort((a, b) => b.createdAtMs - a.createdAtMs);
    const page = rows.slice(0, maxShapes);
    fillCounts(page);
    return { total: rows.length, truncated: rows.length > maxShapes, rows: page };
  }

  function collectStats(): DashboardStats {
    const mem = process.memoryUsage();
    return {
      now: Date.now(),
      replication: {
        enabled: Boolean(options.databaseUrl),
        connected: options.isReplicationConnected ? options.isReplicationConnected() : false,
        slotName: options.databaseUrl ? (options.slotName ?? null) : null,
        publicationName: options.databaseUrl ? (options.publicationName ?? null) : null,
        lastAppliedLsn: formatLsn(safeLastAppliedLsn(store)),
        lsnBytesPerSec: lsnRate,
      },
      runtime: {
        runtime: typeof (globalThis as { Bun?: { version: string } }).Bun !== "undefined"
          ? `Bun ${(globalThis as unknown as { Bun: { version: string } }).Bun.version}`
          : `Node ${process.version}`,
        pid: process.pid,
        uptimeSec: Math.round(process.uptime()),
        rssBytes: mem.rss,
        heapUsedBytes: mem.heapUsed,
        heapTotalBytes: mem.heapTotal,
        externalBytes: mem.external,
        cpuPercent,
        eventLoop: lastLoop,
        openConnections: options.getOpenConnections ? options.getOpenConnections() : null,
        liveClients: { longPoll: liveLongPoll, sse: liveSse },
      },
      storage: {
        kind: storageKind,
        path: sqlitePath,
        fileBytes: sqlitePath ? fileSize(sqlitePath) : null,
        walBytes: sqlitePath ? fileSize(`${sqlitePath}-wal`) : null,
      },
      shapes: collectShapes(),
      history: history.slice(),
    };
  }

  let pgCache: { at: number; value: unknown } | null = null;
  let pgInFlight: Promise<unknown> | null = null;

  async function postgresHealth(): Promise<unknown> {
    if (!options.databaseUrl) return { enabled: false };
    if (pgCache && Date.now() - pgCache.at < PG_CACHE_MS) return pgCache.value;
    pgInFlight ??= queryPostgresHealth(options)
      .catch((err: unknown) => ({
        enabled: true,
        error: err instanceof Error ? err.message : String(err),
      }))
      .then((value) => {
        pgCache = { at: Date.now(), value };
        pgInFlight = null;
        return value;
      });
    return pgInFlight;
  }

  function authorized(request: Request, url: URL): boolean {
    if (!secretBuf) return true;
    const header = request.headers.get("authorization");
    const candidate = header?.startsWith("Bearer ")
      ? header.slice(7).trim()
      : url.searchParams.get("secret");
    if (!candidate) return false;
    const buf = Buffer.from(candidate);
    return buf.length === secretBuf.length && timingSafeEqual(buf, secretBuf);
  }

  function isDashboardPath(pathname: string): boolean {
    return pathname === basePath || pathname === `${basePath}/` || pathname.startsWith(apiPrefix);
  }

  async function handle(request: Request): Promise<Response | null> {
    const url = new URL(request.url);
    const { pathname } = url;
    if (!isDashboardPath(pathname)) return null;

    if (!pathname.startsWith(apiPrefix)) {
      if (request.method !== "GET" && request.method !== "HEAD") {
        return json({ error: "Method not allowed" }, 405);
      }
      return new Response(request.method === "HEAD" ? null : DASHBOARD_HTML, {
        status: 200,
        headers: {
          "content-type": "text/html; charset=utf-8",
          "cache-control": "no-store",
          "x-content-type-options": "nosniff",
          "x-frame-options": "DENY",
          "referrer-policy": "no-referrer",
          "content-security-policy":
            "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; img-src data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
        },
      });
    }

    if (!authorized(request, url)) {
      return json({ error: "Unauthorized: invalid or missing secret" }, 401);
    }

    const route = pathname.slice(apiPrefix.length);
    if (route === "stats" && request.method === "GET") {
      return json(collectStats());
    }
    if (route === "postgres" && request.method === "GET") {
      return json(await postgresHealth());
    }

    const shapeMatch = /^shapes\/([^/]+)(\/compact)?$/.exec(route);
    if (shapeMatch) {
      const handleId = decodeURIComponent(shapeMatch[1]!);
      if (shapeMatch[2] && request.method === "POST") {
        const instance = shapeManager.peekShapeByHandle(handleId);
        if (!instance || instance.isInvalidated) {
          return json({ error: "Shape not found or not active" }, 404);
        }
        if (instance.subqueryPlan) {
          return json({ error: "Shapes with subqueries are not compacted" }, 409);
        }
        const result = instance.compact();
        statsCache.delete(handleId);
        return json({ ok: true, ...result });
      }
      if (!shapeMatch[2] && request.method === "DELETE") {
        // Only delete through the shape manager. A persisted handle with no loaded instance is a
        // shape whose initial snapshot is still streaming; deleting its storage underneath the
        // snapshot writer would turn the waiting request into a 400, so refuse instead.
        const instance = shapeManager.peekShapeByHandle(handleId);
        if (!instance) {
          return store.getShapeMeta(handleId)
            ? json({ error: "Shape is still being created; try again once its snapshot finishes" }, 409)
            : json({ error: "Shape not found" }, 404);
        }
        if (instance.isInvalidated && !store.getShapeMeta(handleId)) {
          return json({ error: "Shape not found" }, 404);
        }
        shapeManager.deleteShape({ handle: handleId });
        statsCache.delete(handleId);
        return json({ ok: true });
      }
      return json({ error: "Method not allowed" }, 405);
    }

    return json({ error: "Not found" }, 404);
  }

  function handleNode(
    req: DashboardNodeRequest,
    res: DashboardNodeResponse
  ): boolean | Promise<boolean> {
    const rawUrl = req.url ?? "/";
    if (!rawUrl.startsWith(basePath)) {
      // Cheap live-client accounting for /v1/shape long-polls and SSE streams.
      if (rawUrl.includes("live_sse=true") || rawUrl.includes("experimental_live_sse=true")) {
        liveSse++;
        res.once("close", () => liveSse--);
      } else if (rawUrl.includes("live=true")) {
        liveLongPoll++;
        res.once("close", () => liveLongPoll--);
      }
      return false;
    }
    const q = rawUrl.indexOf("?");
    const pathname = q === -1 ? rawUrl : rawUrl.slice(0, q);
    if (!isDashboardPath(pathname)) return false;
    return serveNode(req, res);
  }

  async function serveNode(req: DashboardNodeRequest, res: DashboardNodeResponse): Promise<boolean> {
    const headers = new Headers();
    for (const [k, v] of Object.entries(req.headers)) {
      // HTTP/2 pseudo-headers (`:method`, `:path`, ...) are not valid header names.
      if (typeof v === "string" && !k.startsWith(":")) headers.set(k, v);
    }
    const authority = req.headers[":authority"];
    const host = req.headers.host ?? (typeof authority === "string" ? authority : "localhost");
    const webReq = new Request(`http://${host}${req.url}`, {
      method: req.method ?? "GET",
      headers,
    });
    try {
      const webRes = (await handle(webReq)) ?? json({ error: "Not found" }, 404);
      const body = Buffer.from(await webRes.arrayBuffer());
      const out: Record<string, string> = { "content-length": String(body.byteLength) };
      webRes.headers.forEach((v, k) => (out[k] = v));
      res.writeHead(webRes.status, out);
      res.end(body);
    } catch (err) {
      if (!res.headersSent) {
        res.writeHead(500, { "content-type": "application/json; charset=utf-8" });
      }
      res.end(JSON.stringify({ error: err instanceof Error ? err.message : "Internal Server Error" }));
    }
    return true;
  }

  return {
    basePath,
    handle,
    handleNode,
    collectStats,
    close() {
      clearInterval(timer);
      loopHist?.disable();
    },
  };
}

async function queryPostgresHealth(options: DashboardOptions): Promise<unknown> {
  const timeoutMs = options.pgHealthTimeoutMs ?? 5000;
  // Own the transport so a timeout can destroy it even mid-TLS/auth, before the client holds it.
  const streams: PgTransportStream[] = [];
  const cfg = parsePostgresUrl(options.databaseUrl!);
  const streamFactory = async (): Promise<PgTransportStream> => {
    const stream = options.pgStreamFactory
      ? await options.pgStreamFactory()
      : await new Promise<net.Socket>((resolve, reject) => {
          const sock = net.createConnection({ host: cfg.host, port: cfg.port }, () => resolve(sock));
          streams.push(sock);
          sock.setNoDelay(true);
          sock.once("error", reject);
        });
    streams.push(stream);
    return stream;
  };
  const client = PostgresWireClient.fromUrl(options.databaseUrl!, false, streamFactory);
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      for (const s of streams) s.destroy();
      reject(new Error(`Postgres health query timed out after ${timeoutMs} ms`));
    }, timeoutMs);
    timer.unref?.();
  });
  const run = async () => {
    await client.connect();
    const slot = sqlLiteral(options.slotName ?? "");
    const pub = sqlLiteral(options.publicationName ?? "");
    const [server] = await client.query(
      `SELECT pg_current_wal_lsn()::text AS current_lsn, current_setting('wal_level') AS wal_level, current_setting('server_version') AS server_version`
    );
    const [slots] = await client.query(
      `SELECT slot_name, active, active_pid::text AS active_pid, wal_status,
              restart_lsn::text AS restart_lsn, confirmed_flush_lsn::text AS confirmed_flush_lsn,
              pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::text AS retained_bytes,
              pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::text AS lag_bytes
         FROM pg_replication_slots WHERE slot_name = ${slot}`
    );
    const [pubs] = await client.query(
      `SELECT pubname, puballtables::text AS all_tables FROM pg_publication WHERE pubname = ${pub}`
    );
    const [tables] = await client.query(
      `SELECT pt.schemaname, pt.tablename,
              CASE c.relreplident WHEN 'f' THEN 'full' WHEN 'd' THEN 'default' WHEN 'n' THEN 'nothing' WHEN 'i' THEN 'index' END AS replica_identity
         FROM pg_publication_tables pt
         JOIN pg_namespace n ON n.nspname = pt.schemaname
         JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = pt.tablename
        WHERE pt.pubname = ${pub}
        ORDER BY 1, 2`
    );
    const s = slots?.rows[0];
    return {
      enabled: true,
      server: server?.rows[0] ?? null,
      slot: s
        ? {
            name: s.slot_name,
            exists: true,
            active: s.active === "t",
            activePid: s.active_pid,
            walStatus: s.wal_status,
            restartLsn: s.restart_lsn,
            confirmedFlushLsn: s.confirmed_flush_lsn,
            retainedBytes: s.retained_bytes === null ? null : Number(s.retained_bytes),
            lagBytes: s.lag_bytes === null ? null : Number(s.lag_bytes),
          }
        : { name: options.slotName ?? null, exists: false },
      publication: {
        name: options.publicationName ?? null,
        exists: (pubs?.rows.length ?? 0) > 0,
        allTables: pubs?.rows[0]?.all_tables === "true",
        tables: (tables?.rows ?? []).map((r) => ({
          table: `${r.schemaname}.${r.tablename}`,
          replicaIdentity: r.replica_identity,
        })),
      },
    };
  };
  const running = run();
  running.catch(() => {}); // settled by the race below; avoid an unhandled rejection after timeout
  try {
    return await Promise.race([running, timeout]);
  } finally {
    clearTimeout(timer);
    await client.close().catch(() => {});
    for (const s of streams) if (!s.destroyed) s.destroy();
  }
}

function sqlLiteral(value: string): string {
  return `'${value.replace(/'/g, "''")}'`;
}

function safeLastAppliedLsn(store: ShapeLogStore): bigint {
  try {
    return store.getLastAppliedLsn();
  } catch {
    return 0n;
  }
}

function safe<T>(fn: () => T, fallback: T): T {
  try {
    return fn();
  } catch {
    return fallback;
  }
}

function fileSize(path: string): number | null {
  try {
    return fs.statSync(path).size;
  } catch {
    return null;
  }
}

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: {
      "content-type": "application/json; charset=utf-8",
      "cache-control": "no-store",
    },
  });
}
