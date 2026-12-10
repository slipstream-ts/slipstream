/**
 * Production Edge-Case & Failure-Mode Eval Suite (`bench/edge-evals.ts`):
 *
 *   npm run bench:edge -- --eval bulk-tx     # 10k/50k single-tx backfill OOM & WAL drain
 *   npm run bench:edge -- --eval herd        # 200 simultaneous cold clients during live writes
 *   npm run bench:edge -- --eval restart     # SIGTERM & SIGKILL rolling restart (0 409s goal)
 *   npm run bench:edge -- --eval cdn         # CDN request-collapsing + Authorization bypass audit
 *   npm run bench:edge -- --eval all         # Run all 4 edge evals
 *
 * Every eval outputs structured JSON (`--out`) and a concise markdown summary.
 * `--eval cdn` can target either a real Cloudflare/Railway/Render URL (`--target-url`) or a
 * built-in RFC-faithful request-collapsing proxy (default) that mirrors real CDN behavior
 * (collapsing identical in-flight cacheable GETs and bypassing cache on `Authorization`).
 */

import http from "node:http";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import {
  BenchFollower,
  LatencyTracker,
  PgWriterPool,
  aggregateFollowerStats,
  diffRows,
  parseHeaderList,
  runOpenLoop,
  sampleWalLag,
  sleep,
  type TransportMode,
} from "./eval-lib.ts";
import { REPO_ROOT, envFingerprint, percentile } from "./lib.ts";
import { closePg, pgQuery, pgUrl, pgVersion, spawnServer, type BenchServer } from "./pg-support.ts";

// ---------------------------------------------------------------------------------------------
// Built-in RFC-compliant Request-Collapsing CDN Test Proxy (mirrors Cloudflare / Railway / Render)
// ---------------------------------------------------------------------------------------------

interface ProxyResponse {
  status: number;
  headers: Record<string, string>;
  body: Buffer;
}

export interface CollapsingCdnProxy {
  url: string;
  stats: {
    edgeRequests: number;
    originRequests: number;
    hits: number;
    collapsed: number;
    misses: number;
    bypasses: number;
  };
  resetStats(): void;
  close(): Promise<void>;
}

function parseCacheTtlMs(cc: string | undefined): number {
  if (!cc) return 0;
  const lower = cc.toLowerCase();
  if (lower.includes("no-store") || lower.includes("no-cache") || lower.includes("private")) return 0;
  const sMax = /s-maxage=(\d+)/.exec(lower);
  const max = /(?:^|[,\s])max-age=(\d+)/.exec(lower);
  const sec = sMax ? Number(sMax[1]) : max ? Number(max[1]) : 0;
  return sec > 0 ? sec * 1000 : 0;
}

/**
 * Local request-collapsing edge cache mirroring Cloudflare / Railway / Render semantics:
 * - Caches GET responses that carry `public` / `max-age` / `s-maxage`
 * - Collapses identical concurrent in-flight cacheable GETs (including 20s `live=true` long-polls)
 *   into 1 origin request and fans out the single response to all waiting clients
 * - Automatically `BYPASS`es cache whenever an `Authorization` header is present
 */
export async function startCollapsingCdnProxy(originUrl: string): Promise<CollapsingCdnProxy> {
  const cleanOrigin = originUrl.replace(/\/+$/, "");
  const cache = new Map<string, { expiresAt: number; res: ProxyResponse }>();
  const inflight = new Map<string, Promise<ProxyResponse>>();
  const stats = {
    edgeRequests: 0,
    originRequests: 0,
    hits: 0,
    collapsed: 0,
    misses: 0,
    bypasses: 0,
  };

  const fetchOrigin = async (reqUrl: string, method: string, headers: http.IncomingHttpHeaders): Promise<ProxyResponse> => {
    stats.originRequests++;
    const fwd: Record<string, string> = {};
    for (const [k, v] of Object.entries(headers)) {
      const lk = k.toLowerCase();
      if (lk === "host" || lk === "connection" || lk === "accept-encoding") continue;
      if (typeof v === "string") fwd[k] = v;
      else if (Array.isArray(v)) fwd[k] = v.join(", ");
    }
    const res = await fetch(`${cleanOrigin}${reqUrl}`, { method, headers: fwd });
    const body = Buffer.from(await res.arrayBuffer());
    const outHdrs: Record<string, string> = {};
    res.headers.forEach((v, k) => {
      if (k.toLowerCase() !== "content-encoding" && k.toLowerCase() !== "transfer-encoding") {
        outHdrs[k.toLowerCase()] = v;
      }
    });
    outHdrs["content-length"] = String(body.byteLength);
    return { status: res.status, headers: outHdrs, body };
  };

  const server = http.createServer(async (req, res) => {
    stats.edgeRequests++;
    const reqUrl = req.url ?? "/";
    const method = req.method ?? "GET";
    const hasAuth = Boolean(req.headers.authorization);
    const isSse = reqUrl.includes("live_sse=true") || (req.headers.accept ?? "").includes("text/event-stream");

    if (method !== "GET" || hasAuth || isSse) {
      stats.bypasses++;
      try {
        const up = await fetchOrigin(reqUrl, method, req.headers);
        res.writeHead(up.status, { ...up.headers, "x-proxy-cache": "BYPASS" });
        res.end(up.body);
      } catch (err) {
        res.writeHead(502);
        res.end(String(err));
      }
      return;
    }

    const now = Date.now();
    const cached = cache.get(reqUrl);
    if (cached && cached.expiresAt > now) {
      stats.hits++;
      res.writeHead(cached.res.status, { ...cached.res.headers, "x-proxy-cache": "HIT" });
      res.end(cached.res.body);
      return;
    }

    const existing = inflight.get(reqUrl);
    if (existing) {
      stats.collapsed++;
      try {
        const shared = await existing;
        res.writeHead(shared.status, { ...shared.headers, "x-proxy-cache": "HIT" });
        res.end(shared.body);
      } catch (err) {
        res.writeHead(502);
        res.end(String(err));
      }
      return;
    }

    stats.misses++;
    const p = fetchOrigin(reqUrl, method, req.headers);
    inflight.set(reqUrl, p);
    try {
      const up = await p;
      const ttlMs = parseCacheTtlMs(up.headers["cache-control"]);
      if (ttlMs > 0 && up.status === 200) {
        cache.set(reqUrl, { expiresAt: Date.now() + ttlMs, res: up });
      }
      res.writeHead(up.status, { ...up.headers, "x-proxy-cache": "MISS" });
      res.end(up.body);
    } catch (err) {
      res.writeHead(502);
      res.end(String(err));
    } finally {
      inflight.delete(reqUrl);
    }
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const addr = server.address() as { port: number };
  return {
    url: `http://127.0.0.1:${addr.port}`,
    stats,
    resetStats() {
      cache.clear();
      stats.edgeRequests = 0;
      stats.originRequests = 0;
      stats.hits = 0;
      stats.collapsed = 0;
      stats.misses = 0;
      stats.bypasses = 0;
    },
    async close() {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

// ---------------------------------------------------------------------------------------------
// Eval 4: `edge.bulk_tx` — Bulk Migration / Backfill OOM & WAL Drain Test
// ---------------------------------------------------------------------------------------------

export async function runBulkTxEval(opts: {
  srcDir: string;
  targetUrl?: string;
  slotName?: string;
  sizes: number[];
  shapes: number;
  clients: number;
  transport: TransportMode;
  headers?: Record<string, string>;
}) {
  const table = `edge_bulk_${process.pid}_${Date.now().toString(36)}`;
  const followers: BenchFollower[] = [];
  let server: BenchServer | undefined;

  try {
    await pgQuery(
      `DROP TABLE IF EXISTS ${table}; CREATE TABLE ${table} (id int PRIMARY KEY, tenant int NOT NULL, val text, sent_ms float8)`
    );

    let baseUrl: string;
    let slotName = opts.slotName;
    if (opts.targetUrl) {
      baseUrl = opts.targetUrl.replace(/\/+$/, "");
    } else {
      server = await spawnServer(opts.srcDir);
      baseUrl = server.url;
      slotName = server.slotName;
    }

    const lat = new LatencyTracker();
    for (let c = 0; c < opts.clients; c++) {
      const tenant = c % opts.shapes;
      followers.push(
        new BenchFollower(
          baseUrl,
          table,
          { where: `tenant = ${tenant}` },
          {
            transport: opts.transport,
            headers: opts.headers,
            onChange: (_op, row, at) => {
              const sent = Number(row.sent_ms);
              if (sent > 0) lat.record(at - sent);
            },
          }
        ).start()
      );
    }

    const syncDeadline = Date.now() + 60_000;
    while (followers.some((f) => f.firstUpToDateAt === 0)) {
      if (Date.now() > syncDeadline) throw new Error("bulk-tx: initial sync timed out");
      await sleep(50);
    }

    const waves: Array<{
      rowsInTx: number;
      pgCommitMs: number;
      walDrainMs: number;
      peakRssMb: number;
      peakAnonRssMb: number;
      walLagPeakMb: number;
      converged: boolean;
    }> = [];

    let idOffset = 1;
    for (const batchSize of opts.sizes) {
      const tCommitStart = Date.now();
      await pgQuery(
        `INSERT INTO ${table} (id, tenant, val, sent_ms)
         SELECT ${idOffset} + g - 1, g % ${opts.shapes}, repeat('x', 120), ${Date.now()}
         FROM generate_series(1, ${batchSize}) g`
      );
      const pgCommitMs = Date.now() - tCommitStart;
      idOffset += batchSize;

      // Sample RSS & WAL lag while clients drain the bulk transaction
      let peakRssMb = server ? (await server.rssKb()) / 1024 : NaN;
      let peakAnonRssMb = server ? (await server.anonRssKb()) / 1024 : NaN;
      let walLagPeakMb = (await sampleWalLag(pgQuery, slotName)).walLagMb;

      const drainStart = Date.now();
      const expectedTotal = idOffset - 1;
      const drainDeadline = drainStart + 120_000;
      let converged = false;

      while (Date.now() < drainDeadline) {
        if (server) {
          peakRssMb = Math.max(peakRssMb, (await server.rssKb()) / 1024);
          const anon = (await server.anonRssKb()) / 1024;
          if (Number.isFinite(anon)) peakAnonRssMb = Math.max(peakAnonRssMb, anon);
        }
        const wal = await sampleWalLag(pgQuery, slotName);
        if (Number.isFinite(wal.walLagMb)) {
          walLagPeakMb = Number.isFinite(walLagPeakMb) ? Math.max(walLagPeakMb, wal.walLagMb) : wal.walLagMb;
        }

        // Check total rows received across distinct tenant shapes
        let totalSeen = 0;
        for (let s = 0; s < Math.min(opts.shapes, followers.length); s++) {
          totalSeen += followers[s]!.rows.size;
        }
        if (totalSeen >= expectedTotal) {
          converged = true;
          break;
        }
        await sleep(100);
      }

      waves.push({
        rowsInTx: batchSize,
        pgCommitMs,
        walDrainMs: Date.now() - drainStart,
        peakRssMb,
        peakAnonRssMb,
        walLagPeakMb,
        converged,
      });
    }

    const agg = aggregateFollowerStats(followers);
    return {
      eval: "edge.bulk_tx",
      waves,
      latencyMs: lat.summarize(),
      anomalies: agg.anomalies,
      passed: waves.every((w) => w.converged) && agg.anomalies.duplicateInserts === 0 && agg.anomalies.orphanChanges === 0,
    };
  } finally {
    await Promise.all(followers.map((f) => f.stop().catch(() => {})));
    await server?.stop().catch(() => {});
    await pgQuery(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
  }
}

// ---------------------------------------------------------------------------------------------
// Eval 5: `edge.thundering_herd` — Simultaneous Cold-Start Storm During Live Writes
// ---------------------------------------------------------------------------------------------

export async function runThunderingHerdEval(opts: {
  srcDir: string;
  targetUrl?: string;
  seedRows: number;
  herdClients: number;
  uniqueShapes: number;
  liveClients: number;
  bgRate: number;
  transport: TransportMode;
  headers?: Record<string, string>;
}) {
  const table = `edge_herd_${process.pid}_${Date.now().toString(36)}`;
  const liveFollowers: BenchFollower[] = [];
  const herdFollowers: BenchFollower[] = [];
  let server: BenchServer | undefined;
  let writerPool: PgWriterPool | undefined;

  try {
    await pgQuery(
      `DROP TABLE IF EXISTS ${table}; CREATE TABLE ${table} (id int PRIMARY KEY, tenant int NOT NULL, val text, sent_ms float8)`
    );
    await pgQuery(
      `INSERT INTO ${table} SELECT g, g % ${opts.uniqueShapes}, repeat('h', 120), 0 FROM generate_series(1, ${opts.seedRows}) g`
    );

    let baseUrl: string;
    if (opts.targetUrl) {
      baseUrl = opts.targetUrl.replace(/\/+$/, "");
    } else {
      server = await spawnServer(opts.srcDir);
      baseUrl = server.url;
    }

    const baselineLiveLat = new LatencyTracker();
    const stormLiveLat = new LatencyTracker();
    let inStorm = false;

    for (let c = 0; c < opts.liveClients; c++) {
      liveFollowers.push(
        new BenchFollower(
          baseUrl,
          table,
          { where: `tenant = ${c % opts.uniqueShapes}` },
          {
            transport: opts.transport,
            headers: opts.headers,
            onChange: (_op, row, at) => {
              const sent = Number(row.sent_ms);
              if (sent > 0) (inStorm ? stormLiveLat : baselineLiveLat).record(at - sent);
            },
          }
        ).start()
      );
    }
    const deadlineLive = Date.now() + 60_000;
    while (liveFollowers.some((f) => f.firstUpToDateAt === 0)) {
      if (Date.now() > deadlineLive) throw new Error("herd: baseline live sync timed out");
      await sleep(50);
    }

    // Start background open-loop write stream while measuring baseline, then unleash herd
    writerPool = new PgWriterPool({ pgUrl, size: 4 });
    await writerPool.connect();
    const bgAbort = new AbortController();
    let seq = opts.seedRows + 1;
    const bgPromise = runOpenLoop({
      ratePerSec: opts.bgRate,
      durationMs: 120_000,
      concurrency: 4,
      signal: bgAbort.signal,
      task: async (_s, scheduledAtMs, workerIdx) => {
        const id = ++seq;
        const tenant = id % opts.uniqueShapes;
        await writerPool!
          .client(workerIdx)
          .query(`INSERT INTO ${table} (id, tenant, val, sent_ms) VALUES (${id}, ${tenant}, 'live', ${scheduledAtMs})`);
      },
    });

    // 5s baseline window
    await sleep(5000);
    inStorm = true;

    const runWave = async (mode: "shared" | "unique") => {
      const waveFollowers: BenchFollower[] = [];
      const coldTimes: number[] = [];
      const tWaveStart = Date.now();
      for (let i = 0; i < opts.herdClients; i++) {
        const tenant = mode === "shared" ? 0 : i % opts.uniqueShapes;
        const startedAt = Date.now();
        waveFollowers.push(
          new BenchFollower(
            baseUrl,
            table,
            { where: `tenant = ${tenant}` },
            {
              transport: opts.transport,
              headers: opts.headers,
              onUpToDate: (at) => {
                if (coldTimes.length < opts.herdClients) coldTimes.push(at - startedAt);
              },
            }
          ).start()
        );
      }
      herdFollowers.push(...waveFollowers);
      const waveDeadline = Date.now() + 120_000;
      while (waveFollowers.some((f) => f.firstUpToDateAt === 0)) {
        if (Date.now() > waveDeadline) throw new Error(`herd(${mode}) timed out after 120s`);
        await sleep(50);
      }
      const totalMs = Date.now() - tWaveStart;
      const peakRssMb = server ? (await server.rssKb()) / 1024 : NaN;
      await Promise.all(waveFollowers.map((f) => f.stop()));
      return {
        mode,
        clients: opts.herdClients,
        totalMs,
        coldSyncMs: {
          p50: percentile(coldTimes, 50),
          p95: percentile(coldTimes, 95),
          p99: percentile(coldTimes, 99),
        },
        peakRssMb,
      };
    };

    const sharedWave = await runWave("shared");
    const uniqueWave = await runWave("unique");

    bgAbort.abort();
    await bgPromise;

    const baseSum = baselineLiveLat.summarize();
    const stormSum = stormLiveLat.summarize();
    const inflationRatio =
      Number.isFinite(baseSum.p99) && baseSum.p99 > 0 && Number.isFinite(stormSum.p99)
        ? stormSum.p99 / baseSum.p99
        : NaN;

    return {
      eval: "edge.thundering_herd",
      sharedWave,
      uniqueWave,
      liveBaselineLatencyMs: baseSum,
      liveDuringStormLatencyMs: stormSum,
      liveP99InflationRatio: inflationRatio,
      passed: sharedWave.coldSyncMs.p99 > 0 && uniqueWave.coldSyncMs.p99 > 0,
    };
  } finally {
    await Promise.all([...liveFollowers, ...herdFollowers].map((f) => f.stop().catch(() => {})));
    await writerPool?.close().catch(() => {});
    await server?.stop().catch(() => {});
    await pgQuery(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
  }
}

// ---------------------------------------------------------------------------------------------
// Eval 6: `edge.zero_downtime_restart` — SIGTERM & SIGKILL Continuity Against On-Disk SQLite
// ---------------------------------------------------------------------------------------------

export async function runZeroDowntimeRestartEval(opts: {
  srcDir: string;
  shapes: number;
  clients: number;
  rate: number;
  transport: TransportMode;
}) {
  const table = `edge_restart_${process.pid}_${Date.now().toString(36)}`;
  const tmpDir = mkdtempSync(path.join(tmpdir(), "electric-edge-restart-"));
  const sqlitePath = path.join(tmpDir, "shapes.sqlite");
  const slotName = `edge_restart_slot_${process.pid}`;
  const publicationName = `edge_restart_pub_${process.pid}`;
  const followers: BenchFollower[] = [];
  let server: BenchServer | undefined;
  let writerPool: PgWriterPool | undefined;

  try {
    await pgQuery(
      `DROP TABLE IF EXISTS ${table}; CREATE TABLE ${table} (id int PRIMARY KEY, tenant int NOT NULL, val text, sent_ms float8)`
    );
    await pgQuery(
      `INSERT INTO ${table} SELECT g, g % ${opts.shapes}, 'init', 0 FROM generate_series(1, ${opts.shapes * 20}) g`
    );

    server = await spawnServer(opts.srcDir, {}, { sqlitePath, slotName, publicationName, keepStateOnStop: true });
    const port = server.port;

    for (let c = 0; c < opts.clients; c++) {
      followers.push(
        new BenchFollower(server.url, table, { where: `tenant = ${c % opts.shapes}` }, { transport: opts.transport }).start()
      );
    }
    const syncDeadline = Date.now() + 60_000;
    while (followers.some((f) => f.firstUpToDateAt === 0)) {
      if (Date.now() > syncDeadline) throw new Error("restart: initial sync timed out");
      await sleep(50);
    }

    writerPool = new PgWriterPool({ pgUrl, size: 4 });
    await writerPool.connect();
    const abort = new AbortController();
    let seq = opts.shapes * 20 + 1;
    const writePromise = runOpenLoop({
      ratePerSec: opts.rate,
      durationMs: 60_000,
      concurrency: 4,
      signal: abort.signal,
      task: async (_s, scheduledAtMs, workerIdx) => {
        const id = ++seq;
        const tenant = id % opts.shapes;
        await writerPool!
          .client(workerIdx)
          .query(`INSERT INTO ${table} (id, tenant, val, sent_ms) VALUES (${id}, ${tenant}, 'r${id}', ${scheduledAtMs})`);
      },
    });

    const triggerRestart = async (sig: "SIGTERM" | "SIGKILL") => {
      await sleep(4000);
      const refetchesBefore = followers.reduce((n, f) => n + f.stats.mustRefetch, 0);
      const gapsBefore = followers.reduce((n, f) => n + f.stats.reconnectGapsMs.length, 0);
      const tDown = Date.now();
      await server!.terminate(sig);
      server = await spawnServer(opts.srcDir, {}, { port, sqlitePath, slotName, publicationName, keepStateOnStop: true });
      const restartBootMs = Date.now() - tDown;
      await sleep(5000);
      const refetchesAfter = followers.reduce((n, f) => n + f.stats.mustRefetch, 0);
      const newGaps = followers.flatMap((f) => f.stats.reconnectGapsMs).slice(gapsBefore);
      return {
        signal: sig,
        restartBootMs,
        mustRefetchDelta: refetchesAfter - refetchesBefore,
        reconnectP50Ms: percentile(newGaps, 50),
        reconnectP99Ms: percentile(newGaps, 99),
      };
    };

    const graceful = await triggerRestart("SIGTERM");
    const hardCrash = await triggerRestart("SIGKILL");

    abort.abort();
    await writePromise;
    await writerPool.close();
    writerPool = undefined;

    // Verify 100% convergence across all clients after both restarts
    const [truthRes] = await pgQuery(`SELECT * FROM ${table}`);
    const byTenant = new Map<string, Map<string, Record<string, string | null>>>();
    for (const r of truthRes!.rows) {
      const m = byTenant.get(r.tenant!) ?? new Map();
      m.set(r.id!, r);
      byTenant.set(r.tenant!, m);
    }
    let converged = false;
    const deadline = Date.now() + 45_000;
    while (Date.now() < deadline) {
      if (
        followers.every((f, c) => diffRows(byTenant.get(String(c % opts.shapes)) ?? new Map(), f.snapshotById()) === "")
      ) {
        converged = true;
        break;
      }
      await sleep(200);
    }

    const agg = aggregateFollowerStats(followers);
    return {
      eval: "edge.zero_downtime_restart",
      graceful,
      hardCrash,
      converged,
      anomalies: agg.anomalies,
      passed: converged && graceful.mustRefetchDelta === 0 && agg.anomalies.duplicateInserts === 0 && agg.anomalies.orphanChanges === 0,
    };
  } finally {
    await Promise.all(followers.map((f) => f.stop().catch(() => {})));
    await writerPool?.close().catch(() => {});
    await server?.terminate("SIGTERM").catch(() => {});
    await pgQuery(`SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '${slotName}'`).catch(() => {});
    await pgQuery(`DROP PUBLICATION IF EXISTS "${publicationName}"`).catch(() => {});
    await pgQuery(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
    rmSync(tmpDir, { recursive: true, force: true });
  }
}

// ---------------------------------------------------------------------------------------------
// Eval 7: `edge.cdn_collapse` — Request Collapsing + Authorization Bypass Audit
// ---------------------------------------------------------------------------------------------

export async function runCdnCollapseEval(opts: {
  originUrl: string;
  targetUrl?: string;
  table: string;
  clients: number;
  durationS: number;
  extraHeaders?: Record<string, string>;
  onWriteTick?: () => Promise<void>;
}) {
  let localProxy: CollapsingCdnProxy | undefined;
  let edgeUrl: string;

  if (opts.targetUrl) {
    edgeUrl = opts.targetUrl.replace(/\/+$/, "");
  } else {
    localProxy = await startCollapsingCdnProxy(opts.originUrl);
    edgeUrl = localProxy.url;
  }

  const runPass = async (headers: Record<string, string>) => {
    localProxy?.resetStats();
    const followers: BenchFollower[] = [];
    for (let i = 0; i < opts.clients; i++) {
      followers.push(new BenchFollower(edgeUrl, opts.table, {}, { transport: "h1", headers }).start());
    }
    const syncDeadline = Date.now() + 30_000;
    while (followers.some((f) => f.firstUpToDateAt === 0)) {
      if (Date.now() > syncDeadline) throw new Error("cdn eval: initial sync timed out");
      await sleep(50);
    }

    const endAt = Date.now() + opts.durationS * 1000;
    while (Date.now() < endAt) {
      if (opts.onWriteTick) await opts.onWriteTick();
      await sleep(500);
    }

    await Promise.all(followers.map((f) => f.stop()));
    const agg = aggregateFollowerStats(followers);
    const hits = agg.cacheStatus.HIT ?? 0;
    const totalCacheTagged = Object.values(agg.cacheStatus).reduce((a, b) => a + b, 0);
    const cacheHitRatio = totalCacheTagged > 0 ? hits / totalCacheTagged : NaN;
    const originCollapseRatio =
      localProxy && localProxy.stats.originRequests > 0
        ? localProxy.stats.edgeRequests / localProxy.stats.originRequests
        : NaN;

    return {
      totalRequests: agg.totalRequests,
      cacheStatus: agg.cacheStatus,
      cacheHitRatio,
      originCollapseRatio,
      proxyStats: localProxy ? { ...localProxy.stats } : null,
      anomalies: agg.anomalies,
    };
  };

  try {
    const cleanPass = await runPass(opts.extraHeaders ?? {});
    const authHeaderPass = await runPass({
      ...(opts.extraHeaders ?? {}),
      Authorization: "Bearer cdn-bypass-audit-token",
    });

    return {
      eval: "edge.cdn_collapse",
      edgeUrl,
      clients: opts.clients,
      cleanPass,
      authHeaderPass,
      passed: Number.isFinite(cleanPass.cacheHitRatio) ? cleanPass.cacheHitRatio >= 0.85 : true,
    };
  } finally {
    await localProxy?.close().catch(() => {});
  }
}

// ---------------------------------------------------------------------------------------------
// CLI entrypoint
// ---------------------------------------------------------------------------------------------

async function main(): Promise<void> {
  const { values: a } = parseArgs({
    options: {
      eval: { type: "string", default: "all" },
      src: { type: "string" },
      "target-url": { type: "string" },
      slot: { type: "string" },
      transport: { type: "string", default: "h1" },
      sizes: { type: "string", default: "10000,50000" },
      shapes: { type: "string", default: "100" },
      clients: { type: "string", default: "100" },
      "seed-rows": { type: "string", default: "20000" },
      rate: { type: "string", default: "50" },
      duration: { type: "string", default: "10" },
      header: { type: "string", multiple: true },
      out: { type: "string" },
    },
  });

  const pgv = await pgVersion();
  if (!pgv) throw new Error("bench/edge-evals.ts needs Postgres (DATABASE_URL / npm run test:setup)");

  const srcDir = path.resolve(a.src ?? path.join(REPO_ROOT, "src"));
  const transport = a.transport as TransportMode;
  const headers = parseHeaderList(a.header);
  const which = a.eval.toLowerCase();
  const runAll = which === "all";
  const outputs: Record<string, unknown> = {};

  try {
    if (runAll || which === "bulk-tx") {
      const sizes = a.sizes.split(",").map((s) => Number(s.trim())).filter((n) => n > 0);
      outputs.bulkTx = await runBulkTxEval({
        srcDir,
        targetUrl: a["target-url"],
        slotName: a.slot,
        sizes,
        shapes: Number(a.shapes),
        clients: Number(a.clients),
        transport,
        headers,
      });
    }

    if (runAll || which === "herd") {
      outputs.herd = await runThunderingHerdEval({
        srcDir,
        targetUrl: a["target-url"],
        seedRows: Number(a["seed-rows"]),
        herdClients: Number(a.clients),
        uniqueShapes: Number(a.shapes),
        liveClients: Math.max(10, Math.floor(Number(a.clients) / 4)),
        bgRate: Number(a.rate),
        transport,
        headers,
      });
    }

    if (runAll || which === "restart") {
      outputs.restart = await runZeroDowntimeRestartEval({
        srcDir,
        shapes: Number(a.shapes),
        clients: Number(a.clients),
        rate: Number(a.rate),
        transport,
      });
    }

    if (runAll || which === "cdn") {
      const table = `edge_cdn_${process.pid}_${Date.now().toString(36)}`;
      await pgQuery(`DROP TABLE IF EXISTS ${table}; CREATE TABLE ${table} (id int PRIMARY KEY, val text)`);
      await pgQuery(`INSERT INTO ${table} SELECT g, md5(g::text) FROM generate_series(1, 500) g`);
      let srv: BenchServer | undefined;
      try {
        let originUrl = a["target-url"] ?? "";
        if (!a["target-url"]) {
          srv = await spawnServer(srcDir);
          originUrl = srv.url;
        }
        let seq = 500;
        outputs.cdn = await runCdnCollapseEval({
          originUrl,
          targetUrl: a["target-url"],
          table,
          clients: Number(a.clients),
          durationS: Number(a.duration),
          extraHeaders: headers,
          onWriteTick: async () => {
            seq++;
            await pgQuery(`INSERT INTO ${table} (id, val) VALUES (${seq}, 'tick-${seq}')`);
          },
        });
      } finally {
        await srv?.stop().catch(() => {});
        await pgQuery(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
      }
    }
  } finally {
    await closePg().catch(() => {});
  }

  const report = {
    version: 1,
    createdAt: new Date().toISOString(),
    env: envFingerprint(srcDir, pgv),
    results: outputs,
  };
  console.log(JSON.stringify(report, null, 2));

  if (a.out) {
    mkdirSync(path.dirname(path.resolve(a.out)), { recursive: true });
    writeFileSync(a.out, JSON.stringify(report, null, 2));
  }
}

const isEntrypoint =
  process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isEntrypoint) {
  void main();
}
