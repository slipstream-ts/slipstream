const counts = new Map<string,number>();
/**
 * Shared primitives for performance-edge, cliff-finding, and parity evals:
 * - Open-loop arrival-rate scheduler & multi-connection Postgres writer pool
 *   (eliminates Coordinated Omission and separates PG commit latency from sync latency)
 * - Multi-transport Electric `/v1/shape` follower (`h1` long-poll, `sse`, `h2` HTTP/2)
 *   that forwards `electric-cursor`, supports custom headers (auth/CDN testing),
 *   tracks CDN cache headers (`cf-cache-status` / `x-cache` / `x-proxy-cache`),
 *   and measures reconnect downtime gaps
 * - Postgres WAL replication lag sampler (`pg_replication_slots` LSN diff)
 * - SLO evaluation & linear slope helpers
 */

import http2 from "node:http2";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { diffRows, type Msg } from "../test/fault/harness.ts";
import { percentile } from "./lib.ts";

export { diffRows };

export type TransportMode = "h1" | "h2" | "sse";
export type Row = Record<string, string | null>;

export const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

// ---------------------------------------------------------------------------------------------
// Math & SLO helpers
// ---------------------------------------------------------------------------------------------

export function slopePerMin(points: { t: number; v: number }[]): number {
  const valid = points.filter((p) => Number.isFinite(p.t) && Number.isFinite(p.v));
  if (valid.length < 3) return 0;
  const n = valid.length;
  const mt = valid.reduce((s, p) => s + p.t, 0) / n;
  const mv = valid.reduce((s, p) => s + p.v, 0) / n;
  let num = 0;
  let den = 0;
  for (const p of valid) {
    num += (p.t - mt) * (p.v - mv);
    den += (p.t - mt) ** 2;
  }
  return den === 0 ? 0 : (num / den) * 60_000;
}

export interface LatencySummary {
  p50: number;
  p90: number;
  p95: number;
  p99: number;
  p999: number;
  max: number;
  samples: number;
}

/**
 * Reservoir-capped latency collector so multi-hour soaks never OOM the load generator,
 * while preserving exact percentiles for runs up to `maxSamples`.
 */
export class LatencyTracker {
  private readonly buf: number[] = [];
  private totalCount = 0;
  private maxVal = 0;
  private readonly maxSamples: number;

  constructor(maxSamples = 250_000) {
    this.maxSamples = maxSamples;
  }

  record(ms: number): void {
    if (!Number.isFinite(ms)) return;
    const clamped = Math.max(0, ms);
    this.totalCount++;
    if (clamped > this.maxVal) this.maxVal = clamped;
    if (this.buf.length < this.maxSamples) {
      this.buf.push(clamped);
    } else {
      // Algorithm R reservoir sampling
      const idx = Math.floor(Math.random() * this.totalCount);
      if (idx < this.maxSamples) this.buf[idx] = clamped;
    }
  }

  recent(limit = 5000): number[] {
    return this.buf.length <= limit ? this.buf : this.buf.slice(-limit);
  }

  summarize(): LatencySummary {
    if (this.buf.length === 0) {
      return { p50: NaN, p90: NaN, p95: NaN, p99: NaN, p999: NaN, max: 0, samples: 0 };
    }
    const sorted = [...this.buf].sort((a, b) => a - b);
    const at = (p: number) => {
      const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
      return sorted[idx]!;
    };
    return {
      p50: at(50),
      p90: at(90),
      p95: at(95),
      p99: at(99),
      p999: at(99.9),
      max: this.maxVal,
      samples: this.totalCount,
    };
  }

  get count(): number {
    return this.totalCount;
  }
}

export interface SloThresholds {
  maxP99Ms: number;
  maxWalLagMb?: number;
  maxWalLagGrowthMbPerMin?: number;
  maxRssMb?: number;
  maxRssGrowthMbPerMin?: number;
  minAchievedRateRatio?: number;
  allowMustRefetch?: boolean;
}

export interface StepMetricsInput {
  targetRateTxPerSec: number;
  achievedTxPerSec: number;
  writeErrors: number;
  syncP99Ms: number;
  latencySamples: number;
  converged: boolean;
  notConvergedClients: number;
  anomalies: {
    duplicateInserts: number;
    orphanChanges: number;
    mustRefetch: number;
    silentHandleChanges?: number;
  };
  walLagPeakMb?: number;
  walLagGrowthMbPerMin?: number;
  rssPeakMb?: number;
  rssGrowthMbPerMin?: number;
  durationS: number;
}

export function evaluateStepSlo(m: StepMetricsInput, slo: SloThresholds): string[] {
  const failures: string[] = [];
  const minRatio = slo.minAchievedRateRatio ?? 0.8;
  if (m.writeErrors > 0) failures.push(`${m.writeErrors} writer transactions failed`);
  if (m.targetRateTxPerSec > 0 && m.achievedTxPerSec < m.targetRateTxPerSec * minRatio) {
    failures.push(
      `writer achieved only ${m.achievedTxPerSec.toFixed(1)} of ${m.targetRateTxPerSec} tx/s (< ${(minRatio * 100).toFixed(0)}%)`
    );
  }
  if (m.latencySamples === 0 || !Number.isFinite(m.syncP99Ms)) {
    failures.push("no live changes delivered to clients");
  } else if (m.syncP99Ms > slo.maxP99Ms) {
    failures.push(`sync p99 ${m.syncP99Ms.toFixed(1)}ms > ${slo.maxP99Ms}ms`);
  }
  if (!m.converged) failures.push(`${m.notConvergedClients} clients did not converge`);
  if (
    m.anomalies.duplicateInserts > 0 ||
    m.anomalies.orphanChanges > 0 ||
    (m.anomalies.silentHandleChanges ?? 0) > 0 ||
    (!slo.allowMustRefetch && m.anomalies.mustRefetch > 0)
  ) {
    failures.push(`protocol anomalies ${JSON.stringify(m.anomalies)}`);
  }
  if (
    slo.maxWalLagMb !== undefined &&
    m.walLagPeakMb !== undefined &&
    Number.isFinite(m.walLagPeakMb) &&
    m.walLagPeakMb > slo.maxWalLagMb
  ) {
    failures.push(`WAL lag peak ${m.walLagPeakMb.toFixed(1)} MB > ${slo.maxWalLagMb} MB`);
  }
  if (
    slo.maxWalLagGrowthMbPerMin !== undefined &&
    m.walLagGrowthMbPerMin !== undefined &&
    Number.isFinite(m.walLagGrowthMbPerMin) &&
    m.durationS >= 20 &&
    m.walLagGrowthMbPerMin > slo.maxWalLagGrowthMbPerMin
  ) {
    failures.push(
      `WAL lag growing ${m.walLagGrowthMbPerMin.toFixed(2)} MB/min > ${slo.maxWalLagGrowthMbPerMin} MB/min (saturated)`
    );
  }
  if (
    slo.maxRssMb !== undefined &&
    m.rssPeakMb !== undefined &&
    Number.isFinite(m.rssPeakMb) &&
    m.rssPeakMb > slo.maxRssMb
  ) {
    failures.push(`peak RSS ${m.rssPeakMb.toFixed(0)} MB > ${slo.maxRssMb} MB`);
  }
  if (
    slo.maxRssGrowthMbPerMin !== undefined &&
    m.rssGrowthMbPerMin !== undefined &&
    Number.isFinite(m.rssGrowthMbPerMin) &&
    m.durationS >= 120 &&
    m.rssGrowthMbPerMin > slo.maxRssGrowthMbPerMin
  ) {
    failures.push(`memory growing ${m.rssGrowthMbPerMin.toFixed(1)} MB/min > ${slo.maxRssGrowthMbPerMin} MB/min`);
  }
  return failures;
}

// ---------------------------------------------------------------------------------------------
// Open-loop arrival-rate scheduler (eliminates Coordinated Omission)
// ---------------------------------------------------------------------------------------------

export interface OpenLoopResult {
  scheduled: number;
  completed: number;
  errors: number;
  droppedOverload: number;
  durationS: number;
  achievedPerSec: number;
  taskLatency: LatencySummary;
}

/**
 * Fires `task(seq, scheduledAtMs)` on a strict wall-clock arrival schedule (`ratePerSec`),
 * backed by a worker queue of size `concurrency` so stalls in one call never suppress
 * scheduling subsequent arrivals (Gil Tene open-loop model).
 */
export async function runOpenLoop(opts: {
  ratePerSec: number;
  durationMs: number;
  concurrency: number;
  maxQueueDepth?: number;
  signal?: AbortSignal;
  task: (seq: number, scheduledAtMs: number, workerIdx: number) => Promise<void>;
}): Promise<OpenLoopResult> {
  const { ratePerSec, durationMs, concurrency, signal, task } = opts;
  const maxQueueDepth = opts.maxQueueDepth ?? Math.max(2000, Math.ceil(ratePerSec * 10));
  const intervalMs = 1000 / Math.max(0.001, ratePerSec);
  const t0 = Date.now();
  const endAt = t0 + durationMs;

  const queue: Array<{ seq: number; scheduledAtMs: number }> = [];
  let qHead = 0;
  let scheduled = 0;
  let completed = 0;
  let errors = 0;
  let droppedOverload = 0;
  let producerDone = false;
  const taskLat = new LatencyTracker();
  const waiters: Array<() => void> = [];

  const wakeAll = () => {
    while (waiters.length > 0) waiters.shift()!();
  };

  const pop = async (): Promise<{ seq: number; scheduledAtMs: number } | null> => {
    while (qHead >= queue.length) {
      if (producerDone || signal?.aborted) return null;
      await new Promise<void>((r) => waiters.push(r));
    }
    const item = queue[qHead++]!;
    if (qHead > 1024 && qHead * 2 > queue.length) {
      queue.splice(0, qHead);
      qHead = 0;
    }
    return item;
  };

  const workers = Array.from({ length: Math.max(1, concurrency) }, async (_, workerIdx) => {
    while (!signal?.aborted) {
      const job = await pop();
      if (!job) break;
      try {
        await task(job.seq, job.scheduledAtMs, workerIdx);
        completed++;
        taskLat.record(Date.now() - job.scheduledAtMs);
      } catch {
        errors++;
      }
    }
  });

  let nextAt = t0;
  while (Date.now() < endAt && !signal?.aborted) {
    const now = Date.now();
    // Catch up all arrivals due up to `now` (open-loop)
    while (nextAt <= now && nextAt < endAt && !signal?.aborted) {
      scheduled++;
      if (queue.length - qHead < maxQueueDepth) {
        queue.push({ seq: scheduled, scheduledAtMs: nextAt });
        if (waiters.length > 0) waiters.shift()!();
      } else {
        droppedOverload++;
      }
      nextAt += intervalMs;
    }
    const wait = Math.min(25, Math.max(1, Math.ceil(nextAt - Date.now())));
    if (nextAt < endAt && !signal?.aborted) {
      await sleep(wait);
    }
  }

  producerDone = true;
  wakeAll();
  await Promise.all(workers);

  const actualDurationS = Math.max(0.001, (Date.now() - t0) / 1000);
  return {
    scheduled,
    completed,
    errors,
    droppedOverload,
    durationS: actualDurationS,
    achievedPerSec: completed / actualDurationS,
    taskLatency: taskLat.summarize(),
  };
}

// ---------------------------------------------------------------------------------------------
// Open-loop Postgres writer pool
// ---------------------------------------------------------------------------------------------

export interface WriterPoolOptions {
  pgUrl: string;
  size: number;
}

export class PgWriterPool {
  private readonly clients: PostgresWireClient[] = [];
  private readonly pgUrl: string;
  private readonly size: number;

  constructor(opts: WriterPoolOptions) {
    this.pgUrl = opts.pgUrl;
    this.size = Math.max(1, opts.size);
  }

  async connect(): Promise<void> {
    for (let i = 0; i < this.size; i++) {
      const c = PostgresWireClient.fromUrl(this.pgUrl, false);
      await c.connect();
      this.clients.push(c);
    }
  }

  client(workerIdx: number): PostgresWireClient {
    return this.clients[workerIdx % this.clients.length]!;
  }

  async close(): Promise<void> {
    await Promise.all(this.clients.map((c) => c.close().catch(() => {})));
    this.clients.length = 0;
  }
}

// ---------------------------------------------------------------------------------------------
// Postgres WAL replication lag sampler
// ---------------------------------------------------------------------------------------------

export interface WalLagSample {
  slotName: string | null;
  active: boolean;
  walLagBytes: number;
  retainedWalBytes: number;
  walLagMb: number;
  retainedWalMb: number;
}

export async function sampleWalLag(
  pgQueryFn: (sql: string) => Promise<Array<{ rows: Array<Record<string, string | null>> }>>,
  slotName?: string
): Promise<WalLagSample> {
  const escaped = slotName ? slotName.replace(/'/g, "''") : null;
  const sql = escaped
    ? `SELECT slot_name, active,
         COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn), 0)::bigint AS wal_lag_bytes,
         COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn), 0)::bigint AS retained_wal_bytes
       FROM pg_replication_slots
       WHERE slot_name = '${escaped}'
       LIMIT 1`
    : `SELECT slot_name, active,
         COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn), 0)::bigint AS wal_lag_bytes,
         COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn), 0)::bigint AS retained_wal_bytes
       FROM pg_replication_slots
       WHERE slot_type = 'logical' AND active = true
       ORDER BY wal_lag_bytes DESC
       LIMIT 1`;
  try {
    const [res] = await pgQueryFn(sql);
    const row = res?.rows[0];
    if (!row) {
      return {
        slotName: slotName ?? null,
        active: false,
        walLagBytes: NaN,
        retainedWalBytes: NaN,
        walLagMb: NaN,
        retainedWalMb: NaN,
      };
    }
    const walLagBytes = Number(row.wal_lag_bytes ?? 0);
    const retainedWalBytes = Number(row.retained_wal_bytes ?? 0);
    return {
      slotName: row.slot_name ?? slotName ?? null,
      active: row.active === "t" || row.active === "true",
      walLagBytes,
      retainedWalBytes,
      walLagMb: walLagBytes / (1024 * 1024),
      retainedWalMb: retainedWalBytes / (1024 * 1024),
    };
  } catch {
    return {
      slotName: slotName ?? null,
      active: false,
      walLagBytes: NaN,
      retainedWalBytes: NaN,
      walLagMb: NaN,
      retainedWalMb: NaN,
    };
  }
}

// ---------------------------------------------------------------------------------------------
// HTTP/2 shared client session pool (for `transport=h2`)
// ---------------------------------------------------------------------------------------------

export class H2SessionPool {
  private readonly sessions: http2.ClientHttp2Session[] = [];
  private readonly origin: string;
  private readonly poolSize: number;
  private next = 0;

  constructor(baseUrl: string, poolSize = 4) {
    this.origin = new URL(baseUrl).origin;
    this.poolSize = Math.max(1, poolSize);
  }

  private getSession(): http2.ClientHttp2Session {
    const idx = this.next++ % this.poolSize;
    let sess = this.sessions[idx];
    if (!sess || sess.closed || sess.destroyed) {
      sess = http2.connect(this.origin, { rejectUnauthorized: false });
      sess.on("error", () => {
        // Handled per-stream
      });
      this.sessions[idx] = sess;
    }
    return sess;
  }

  async request(
    pathAndQuery: string,
    headers: Record<string, string>,
    signal?: AbortSignal
  ): Promise<{ status: number; headers: Record<string, string>; body: string }> {
    const sess = this.getSession();
    return new Promise((resolve, reject) => {
      if (signal?.aborted) {
        reject(new Error("aborted"));
        return;
      }
      const req = sess.request({
        ":method": "GET",
        ":path": pathAndQuery,
        ...headers,
      });
      const onAbort = () => {
        try {
          req.close(http2.constants.NGHTTP2_CANCEL);
        } catch {
          // ignore
        }
        reject(new Error("aborted"));
      };
      signal?.addEventListener("abort", onAbort, { once: true });

      let status = 0;
      const respHeaders: Record<string, string> = {};
      const chunks: Buffer[] = [];

      req.on("response", (hdrs) => {
        status = Number(hdrs[":status"] ?? 0);
        for (const [k, v] of Object.entries(hdrs)) {
          if (k.startsWith(":")) continue;
          respHeaders[k.toLowerCase()] = Array.isArray(v) ? v.join(", ") : String(v ?? "");
        }
      });
      req.on("data", (chunk: Buffer | Uint8Array) => {
        chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
      });
      req.on("end", () => {
        signal?.removeEventListener("abort", onAbort);
        resolve({ status, headers: respHeaders, body: Buffer.concat(chunks).toString("utf8") });
      });
      req.on("error", (err) => {
        signal?.removeEventListener("abort", onAbort);
        reject(err);
      });
      req.end();
    });
  }

  async close(): Promise<void> {
    await Promise.all(
      this.sessions.map(
        (s) =>
          new Promise<void>((r) => {
            if (!s || s.closed || s.destroyed) return r();
            s.close(() => r());
            setTimeout(() => {
              try {
                s.destroy();
              } catch {
                // ignore
              }
              r();
            }, 500).unref();
          })
      )
    );
    this.sessions.length = 0;
  }
}

// ---------------------------------------------------------------------------------------------
// Multi-transport Shape Follower (`h1` long-poll, `sse`, `h2` HTTP/2)
// ---------------------------------------------------------------------------------------------

export interface BenchFollowerStats {
  requests: number;
  networkErrors: number;
  httpErrors: Record<number, number>;
  mustRefetch: number;
  duplicateInserts: number;
  orphanChanges: number;
  silentHandleChanges: number;
  upToDate: number;
  cacheStatus: Record<string, number>;
  reconnectGapsMs: number[];
}

export interface BenchFollowerOptions {
  transport?: TransportMode;
  headers?: Record<string, string>;
  h2Pool?: H2SessionPool;
  replica?: "default" | "full";
  onChange?: (op: string, row: Row, receivedAt: number) => void;
  onUpToDate?: (at: number) => void;
}

/**
 * Production-faithful benchmark follower supporting HTTP/1.1 long-poll, HTTP/2 multiplexed
 * long-poll, and SSE (`live_sse=true`), forwarding `electric-cursor` on live polls so CDN
 * request collapsing works accurately.
 */
export class BenchFollower {
  readonly rows = new Map<string, Row>();
  readonly stats: BenchFollowerStats = {
    requests: 0,
    networkErrors: 0,
    httpErrors: {},
    mustRefetch: 0,
    duplicateInserts: 0,
    orphanChanges: 0,
    silentHandleChanges: 0,
    upToDate: 0,
    cacheStatus: {},
    reconnectGapsMs: [],
  };
  handle: string | null = null;
  offset = "-1";
  cursor: string | null = null;
  lastUpToDateAt = 0;
  firstUpToDateAt = 0;
  sseConnected = false;

  private stopped = false;
  private loop: Promise<void> | null = null;
  private abort: AbortController | null = null;
  private disconnectStartedAt = 0;

  private readonly baseUrl: string;
  private readonly table: string;
  private readonly extraParams: Record<string, string>;
  private readonly transport: TransportMode;
  private readonly headers: Record<string, string>;
  private readonly h2Pool?: H2SessionPool;
  private readonly replica: "default" | "full";
  private readonly onChange?: (op: string, row: Row, receivedAt: number) => void;
  private readonly onUpToDate?: (at: number) => void;

  constructor(
    baseUrl: string,
    table: string,
    extraParams: Record<string, string> = {},
    opts: BenchFollowerOptions = {}
  ) {
    this.baseUrl = baseUrl.replace(/\/+$/, "");
    this.table = table;
    this.extraParams = extraParams;
    this.transport = opts.transport ?? "h1";
    this.headers = opts.headers ?? {};
    this.h2Pool = opts.h2Pool;
    this.replica = opts.replica ?? "full";
    this.onChange = opts.onChange;
    this.onUpToDate = opts.onUpToDate;
  }

  start(): this {
    this.loop = this.transport === "sse" ? this.runSse() : this.runPolling();
    return this;
  }

  async stop(): Promise<void> {
    this.stopped = true;
    this.abort?.abort();
    await this.loop?.catch(() => {});
  }

  snapshotById(): Map<string, Row> {
    const out = new Map<string, Row>();
    for (const row of this.rows.values()) {
      if (row.id !== undefined && row.id !== null) out.set(row.id, row);
    }
    return out;
  }

  private reset(): void {
    this.rows.clear();
    this.handle = null;
    this.offset = "-1";
    this.cursor = null;
  }

  private recordCacheHeader(hdrs: Headers | Record<string, string>): void {
    const get = (k: string) => (hdrs instanceof Headers ? hdrs.get(k) : hdrs[k.toLowerCase()]);
    const status = get("cf-cache-status") ?? get("x-proxy-cache") ?? get("x-cache");
    if (status) {
      const normalized = status.trim().toUpperCase().split(/\s+/)[0]!;
      this.stats.cacheStatus[normalized] = (this.stats.cacheStatus[normalized] ?? 0) + 1;
    }
  }

  private noteRecovery(): void {
    if (this.disconnectStartedAt > 0) {
      this.stats.reconnectGapsMs.push(Date.now() - this.disconnectStartedAt);
      this.disconnectStartedAt = 0;
    }
  }

  private noteDisconnect(): void {
    if (this.disconnectStartedAt === 0 && this.firstUpToDateAt > 0) {
      this.disconnectStartedAt = Date.now();
    }
  }

  private applyMessages(messages: Msg[], receivedAt: number): void {
    for (const m of messages) {
      if (m.headers?.control === "must-refetch") {
        this.stats.mustRefetch++;
        this.reset();
        return;
      }
      if (m.headers?.control === "up-to-date") {
        this.stats.upToDate++;
        this.lastUpToDateAt = receivedAt;
        if (this.firstUpToDateAt === 0) this.firstUpToDateAt = receivedAt;
        this.onUpToDate?.(receivedAt);
        continue;
      }
      if (!m.key || !m.headers?.operation) continue;
      if (this.onChange && m.value && this.firstUpToDateAt > 0) {
        this.onChange(m.headers.operation, m.value, receivedAt);
      }
      switch (m.headers.operation) {
        case "insert":
          if (this.rows.has(m.key)) this.stats.duplicateInserts++;
          this.rows.set(m.key, { ...(m.value ?? {}) });
          break;
        case "update": {
          const prev = this.rows.get(m.key);
          if (!prev) this.stats.orphanChanges++;
          this.rows.set(m.key, { ...(prev ?? {}), ...(m.value ?? {}) });
          break;
        }
        case "delete":
          if (!this.rows.delete(m.key)) this.stats.orphanChanges++;
          break;
      }
    }
  }

  private buildQuery(live: boolean, sse: boolean): URLSearchParams {
    const params = new URLSearchParams({
      table: this.table,
      offset: this.offset,
      replica: this.replica,
      ...this.extraParams,
    });
    if (this.handle) params.set("handle", this.handle);
    if (live) {
      params.set("live", "true");
      if (this.cursor) params.set("cursor", this.cursor);
      if (sse) params.set("live_sse", "true");
    }
    return params;
  }

  private async runPolling(): Promise<void> {
    let backoff = 50;
    while (!this.stopped) {
      const live = this.offset !== "-1" && this.firstUpToDateAt > 0;
      const params = this.buildQuery(live, false);
      const pathAndQuery = `/v1/shape?${params}`;
      this.abort = new AbortController();
      const timer = setTimeout(() => this.abort?.abort(), 30_000);
      this.stats.requests++;

      let status = 0;
      let text = "";
      let respHeaders: Headers | Record<string, string>;

      try {
        if (this.transport === "h2" && this.h2Pool) {
          const r = await this.h2Pool.request(pathAndQuery, this.headers, this.abort.signal);
          status = r.status;
          text = r.body;
          respHeaders = r.headers;
        } else {
          const res = await fetch(`${this.baseUrl}${pathAndQuery}`, {
            headers: this.headers,
            signal: this.abort.signal,
          });
          status = res.status;
          respHeaders = res.headers;
          text = await res.text();
        }
      } catch (error) {
        clearTimeout(timer);
        if (this.stopped) return;
        this.stats.networkErrors++; 
        const e=error as any;
        const key=[736,e.name,e.code,e.cause?.code,String(e.message).slice(0,90)].join('/');
        const count = (counts.get(key) ?? 0)+1;
        counts.set(key,count);
        if (count<=2 || count%50000===0) console.error(Date.now(),key,count,e.cause?.message?.slice(0,120));
        this.noteDisconnect();
        await sleep(backoff);
        backoff = Math.min(backoff * 2, 1000);
        continue;
      }
      clearTimeout(timer);
      backoff = 50;

      this.recordCacheHeader(respHeaders);
      const getHdr = (k: string) =>
        respHeaders instanceof Headers ? respHeaders.get(k) : respHeaders[k.toLowerCase()] ?? null;

      if (status === 409) {
        this.stats.mustRefetch++;
        this.reset();
        this.noteRecovery();
        continue;
      }
      if (status >= 400 || status === 0) {
        this.stats.httpErrors[status] = (this.stats.httpErrors[status] ?? 0) + 1;
        this.noteDisconnect();
        await sleep(200);
        continue;
      }

      let body: Msg[] = [];
      try {
        body = text ? (JSON.parse(text) as Msg[]) : [];
      } catch (error) {
        if (this.stopped) return;
        this.stats.networkErrors++; 
        const e=error as any;
        const key=[767,e.name,e.code,e.cause?.code,String(e.message).slice(0,90)].join('/');
        const count = (counts.get(key) ?? 0)+1;
        counts.set(key,count);
        if (count<=2 || count%50000===0) console.error(Date.now(),key,count,e.cause?.message?.slice(0,120));
        this.noteDisconnect();
        await sleep(backoff);
        continue;
      }

      this.noteRecovery();
      const newHandle = getHdr("electric-handle");
      if (newHandle && this.handle && newHandle !== this.handle) {
        this.stats.silentHandleChanges++;
      }
      if (newHandle) this.handle = newHandle;
      const newOffset = getHdr("electric-offset");
      if (newOffset) this.offset = newOffset;
      const newCursor = getHdr("electric-cursor");
      if (newCursor) this.cursor = newCursor;

      this.applyMessages(body, Date.now());
    }
  }

  private async runSse(): Promise<void> {
    let backoff = 50;
    while (!this.stopped) {
      const live = this.offset !== "-1" && this.firstUpToDateAt > 0;
      const params = this.buildQuery(live, live);
      this.abort = new AbortController();
      this.stats.requests++;

      let res: Response;
      try {
        res = await fetch(`${this.baseUrl}/v1/shape?${params}`, {
          headers: live ? { ...this.headers, accept: "text/event-stream" } : this.headers,
          signal: this.abort.signal,
        });
      } catch (error) {
        if (this.stopped) return;
        this.stats.networkErrors++; 
        const e=error as any;
        const key=[804,e.name,e.code,e.cause?.code,String(e.message).slice(0,90)].join('/');
        const count = (counts.get(key) ?? 0)+1;
        counts.set(key,count);
        if (count<=2 || count%50000===0) console.error(Date.now(),key,count,e.cause?.message?.slice(0,120));
        this.noteDisconnect();
        await sleep(backoff);
        backoff = Math.min(backoff * 2, 1000);
        continue;
      }

      backoff = 50;
      this.recordCacheHeader(res.headers);

      if (res.status === 409) {
        this.stats.mustRefetch++;
        await res.text().catch(() => {});
        this.reset();
        this.noteRecovery();
        continue;
      }
      if (res.status >= 400) {
        this.stats.httpErrors[res.status] = (this.stats.httpErrors[res.status] ?? 0) + 1;
        await res.text().catch(() => {});
        this.noteDisconnect();
        await sleep(200);
        continue;
      }

      const newHandle = res.headers.get("electric-handle");
      if (newHandle && this.handle && newHandle !== this.handle) {
        this.stats.silentHandleChanges++;
      }
      if (newHandle) this.handle = newHandle;
      const newOffset = res.headers.get("electric-offset");
      if (newOffset) this.offset = newOffset;
      const newCursor = res.headers.get("electric-cursor");
      if (newCursor) this.cursor = newCursor;

      const contentType = res.headers.get("content-type") ?? "";
      if (!live || !contentType.includes("text/event-stream")) {
        try {
          const text = await res.text();
          const body = text ? (JSON.parse(text) as Msg[]) : [];
          this.noteRecovery();
          this.applyMessages(body, Date.now());
        } catch (error) {
          if (this.stopped) return;
          this.stats.networkErrors++; 
        const e=error as any;
        const key=[848,e.name,e.code,e.cause?.code,String(e.message).slice(0,90)].join('/');
        const count = (counts.get(key) ?? 0)+1;
        counts.set(key,count);
        if (count<=2 || count%50000===0) console.error(Date.now(),key,count,e.cause?.message?.slice(0,120));
          this.noteDisconnect();
        }
        continue;
      }

      // Stream SSE events
      this.noteRecovery();
      const reader = res.body?.getReader();
      if (!reader) continue;
      this.sseConnected = true;
      const decoder = new TextDecoder();
      let buf = "";
      try {
        while (!this.stopped) {
          const { done, value } = await reader.read();
          if (done) break;
          buf += decoder.decode(value, { stream: true });
          let sepMatch: RegExpExecArray | null;
          while ((sepMatch = /\r?\n\r?\n/.exec(buf)) !== null) {
            const rawEvent = buf.slice(0, sepMatch.index);
            buf = buf.slice(sepMatch.index + sepMatch[0].length);
            const dataLines: string[] = [];
            for (const line of rawEvent.split(/\r?\n/)) {
              if (line.startsWith("data:")) dataLines.push(line.slice(5).trimStart());
            }
            if (dataLines.length === 0) continue;
            const payload = dataLines.join("\n");
            let msg: Msg;
            try {
              msg = JSON.parse(payload) as Msg;
            } catch {
              continue;
            }
            const hdrOffset = (msg.headers as { last_offset?: string } | undefined)?.last_offset;
            if (msg.offset) this.offset = msg.offset;
            else if (hdrOffset) this.offset = hdrOffset;
            this.applyMessages([msg], Date.now());
          }
        }
      } catch (error) {
        if (!this.stopped) {
          this.stats.networkErrors++; 
        const e=error as any;
        const key=[890,e.name,e.code,e.cause?.code,String(e.message).slice(0,90)].join('/');
        const count = (counts.get(key) ?? 0)+1;
        counts.set(key,count);
        if (count<=2 || count%50000===0) console.error(Date.now(),key,count,e.cause?.message?.slice(0,120));
          this.noteDisconnect();
        }
      } finally {
        this.sseConnected = false;
        reader.releaseLock();
      }
    }
  }
}

export function aggregateFollowerStats(followers: BenchFollower[]) {
  const anomalies = {
    duplicateInserts: 0,
    orphanChanges: 0,
    mustRefetch: 0,
    silentHandleChanges: 0,
    networkErrors: 0,
    httpErrors: {} as Record<string, number>,
  };
  const cacheStatus: Record<string, number> = {};
  const reconnectGapsMs: number[] = [];
  let totalRequests = 0;

  for (const f of followers) {
    totalRequests += f.stats.requests;
    anomalies.duplicateInserts += f.stats.duplicateInserts;
    anomalies.orphanChanges += f.stats.orphanChanges;
    anomalies.mustRefetch += f.stats.mustRefetch;
    anomalies.silentHandleChanges += f.stats.silentHandleChanges;
    anomalies.networkErrors += f.stats.networkErrors;
    for (const [k, v] of Object.entries(f.stats.httpErrors)) {
      anomalies.httpErrors[k] = (anomalies.httpErrors[k] ?? 0) + v;
    }
    for (const [k, v] of Object.entries(f.stats.cacheStatus)) {
      cacheStatus[k] = (cacheStatus[k] ?? 0) + v;
    }
    for (const g of f.stats.reconnectGapsMs) reconnectGapsMs.push(g);
  }

  return {
    totalRequests,
    anomalies,
    cacheStatus,
    reconnectGapsMs: {
      count: reconnectGapsMs.length,
      p50: percentile(reconnectGapsMs, 50),
      p95: percentile(reconnectGapsMs, 95),
      p99: percentile(reconnectGapsMs, 99),
      max: reconnectGapsMs.reduce((m, x) => Math.max(m, x), 0),
    },
  };
}

export function parseHeaderList(raw: string | string[] | undefined): Record<string, string> {
  const out: Record<string, string> = {};
  const list = Array.isArray(raw) ? raw : raw ? [raw] : [];
  for (const item of list) {
    const idx = item.indexOf(":");
    if (idx <= 0) continue;
    out[item.slice(0, idx).trim()] = item.slice(idx + 1).trim();
  }
  return out;
}
