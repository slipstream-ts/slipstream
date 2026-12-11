/**
 * Open-loop load & soak test: many shapes, many live clients, sustained write rate, real server.
 *
 *   npm run load                                   # 60s: 200 shapes, 400 clients, 100 tx/s
 *   npm run load -- --duration 1800 --check        # 30-minute soak, fail on leaks / errors
 *   npm run load -- --shapes 2000 --clients 1000 --rate 300 --rows-per-tx 5 --transport sse
 *   npm run load -- --target-url http://10.0.0.2:3000 --slot electric_ts_slot_default
 *   npm run load -- --out bench-results/load.json  # JSON report (comparable across runs)
 *
 * Uses an open-loop multi-connection Postgres writer pool (eliminates Coordinated Omission),
 * separates Postgres commit time from sync delivery latency, tracks Postgres WAL lag via
 * `pg_replication_slots`, supports `h1` / `h2` / `sse` transports + custom headers, and can
 * target either a freshly spawned local server or any external `--target-url` (remote 512MB
 * VM, upstream Elixir Electric, or a Cloudflare/Railway/Render CDN URL).
 */

import { mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import {
  BenchFollower,
  H2SessionPool,
  LatencyTracker,
  PgWriterPool,
  aggregateFollowerStats,
  diffRows,
  evaluateStepSlo,
  parseHeaderList,
  runOpenLoop,
  sampleWalLag,
  sleep,
  slopePerMin,
  type LatencySummary,
  type SloThresholds,
  type TransportMode,
} from "./eval-lib.ts";
import { REPO_ROOT, envFingerprint, percentile, type EnvFingerprint } from "./lib.ts";
import { closePg, pgQuery, pgUrl, pgVersion, spawnServer, type BenchServer } from "./pg-support.ts";

export interface LoadOptions {
  shapes: number;
  clients: number;
  rate: number;
  rowsPerTx: number;
  seedRows: number;
  durationS: number;
  transport: TransportMode;
  whereMode?: "eq" | "range";
  writers?: number;
  srcDir?: string;
  targetUrl?: string;
  slotName?: string;
  headers?: Record<string, string>;
  tableName?: string;
  label?: string;
  quiet?: boolean;
  skipCleanupClosePg?: boolean;
  slo?: SloThresholds;
}

export interface LoadTimelinePoint {
  t: number;
  rssMb: number;
  anonRssMb: number;
  activeSse: number;
  slotActive: boolean;
  walLagMb: number;
  retainedWalMb: number;
  delivered: number;
  committed: number;
}

export interface LoadReport {
  version: 2;
  createdAt: string;
  label: string;
  env: EnvFingerprint;
  config: {
    shapes: number;
    clients: number;
    rate: number;
    rowsPerTx: number;
    seedRows: number;
    durationS: number;
    transport: TransportMode;
    writers: number;
    targetUrl: string | null;
  };
  results: {
    initialSyncMs: number;
    scheduledTxs: number;
    achievedTxPerSec: number;
    achievedRowsPerSec: number;
    writeErrors: number;
    droppedOverload: number;
    deliveredChangesPerSec: number;
    /** Commit-to-client sync latency (excludes Postgres write queue/commit time). */
    latencyMs: LatencySummary;
    /** Coordinated-omission-corrected scheduled-to-client E2E latency. */
    e2eScheduledLatencyMs: LatencySummary;
    /** Open-loop Postgres write latency (scheduled -> COMMIT). */
    pgWriteLatencyMs: LatencySummary;
    walLagMb: {
      peak: number;
      end: number;
      growthMbPerMinSecondHalf: number;
      retainedPeakMb: number;
    };
    rssMb: {
      start: number;
      peak: number;
      end: number;
      growthMbPerMinSecondHalf: number;
      anonEnd: number;
      anonGrowthMbPerMinSecondHalf: number;
    };
    converged: boolean;
    convergeMs: number;
    notConvergedClients: number;
    totalRequests: number;
    cacheStatus: Record<string, number>;
    anomalies: {
      duplicateInserts: number;
      orphanChanges: number;
      mustRefetch: number;
      silentHandleChanges: number;
      networkErrors: number;
      httpErrors: Record<string, number>;
    };
    sloFailures: string[];
  };
  timeline: LoadTimelinePoint[];
}

export async function runLoad(opts: LoadOptions): Promise<LoadReport> {
  const {
    shapes: SHAPES,
    clients: CLIENTS,
    rate: RATE,
    rowsPerTx: ROWS_PER_TX,
    seedRows: SEED_ROWS,
    durationS: DURATION_S,
    transport,
  } = opts;
  const whereMode = opts.whereMode ?? "eq";
  const whereClause = (tenant: number) =>
    whereMode === "range" ? `tenant >= ${tenant} AND tenant < ${tenant + 1}` : `tenant = ${tenant}`;
  const srcDir = path.resolve(opts.srcDir ?? path.join(REPO_ROOT, "src"));
  const writersCount = opts.writers ?? Math.min(16, Math.max(2, Math.ceil(RATE / 40)));
  const table = opts.tableName ?? `load_${process.pid}_${Date.now().toString(36)}`;
  const idSpace = Math.max(SEED_ROWS * 2, SHAPES * 10);
  const log = (msg: string) => {
    if (!opts.quiet) console.error(`[load ${new Date().toISOString().slice(11, 19)}] ${msg}`);
  };

  const pgv = await pgVersion();
  if (!pgv) throw new Error("load test needs Postgres (DATABASE_URL / npm run test:setup)");

  const syncLat = new LatencyTracker();
  const e2eLat = new LatencyTracker();
  const followers: BenchFollower[] = [];
  const timeline: LoadTimelinePoint[] = [];
  const commitTimes = new Map<number, { scheduledMs: number; commitMs: number }>();

  let delivered = 0;
  let committed = 0;
  let scheduledTxs = 0;
  let writeErrors = 0;
  let droppedOverload = 0;
  let initialSyncMs = 0;
  let writeSeconds = 0.001;
  let pgWriteLatencyMs: LatencySummary = { p50: NaN, p90: NaN, p95: NaN, p99: NaN, p999: NaN, max: 0, samples: 0 };
  let converged = false;
  let convergeMs = 0;
  let notConverged: { c: number; diff: string }[] = [];
  let finalRssMb = NaN;
  let server: BenchServer | undefined;
  let writerPool: PgWriterPool | undefined;
  let h2Pool: H2SessionPool | undefined;
  let samplerTimer: ReturnType<typeof setInterval> | undefined;

  let phase = "seed";
  const progress = setInterval(() => {
    console.log(Date.now(), CLIENTS, phase, followers.length, followers.filter(f=>f.firstUpToDateAt).length, followers.filter(f=>f.sseConnected).length);
  }, 500);
  try {
    await pgQuery(
      `DROP TABLE IF EXISTS ${table}; CREATE TABLE ${table} (id int PRIMARY KEY, tenant int NOT NULL, val text, sent_ms float8, n int)`
    );
    if (SEED_ROWS > 0) {
      await pgQuery(
        `INSERT INTO ${table} SELECT g, g % ${SHAPES}, md5(g::text), 0, 0 FROM generate_series(1, ${SEED_ROWS}) g`
      );
    }

    let baseUrl: string;
    let slotName = opts.slotName;
    if (opts.targetUrl) {
      baseUrl = opts.targetUrl.replace(/\/+$/, "");
      log(`seeded ${SEED_ROWS} rows into ${table}; targeting external ${baseUrl} (${transport})`);
    } else {
      log(`seeded ${SEED_ROWS} rows into ${table}; starting server from ${srcDir}`);
      server = await spawnServer(srcDir);
      baseUrl = server.url;
      slotName = server.slotName;
    }

    if (transport === "h2") {
      h2Pool = new H2SessionPool(baseUrl, Math.min(16, Math.max(2, Math.ceil(CLIENTS / 100))));
    }

    const tStartSync = performance.now();

    // When SHAPES > CLIENTS (e.g. --axis shapes ramping to 5,000 shapes with 200 live followers),
    // pre-materialize every shape [CLIENTS .. SHAPES - 1] via bounded-concurrency initial sync
    // so the server truly holds all SHAPES in memory/storage and routes WAL writes across them.
    if (SHAPES > CLIENTS) {
      const toWarm = SHAPES - CLIENTS;
      const warmConcurrency = 64;
      let nextTenant = CLIENTS;
      let warmed = 0;
      const warmOne = async (tenant: number): Promise<void> => {
        let offset = "-1";
        let handle: string | null = null;
        for (let attempt = 0; attempt < 20; attempt++) {
          const qs = new URLSearchParams({
            table,
            where: whereClause(tenant),
            offset,
          });
          if (handle) qs.set("handle", handle);
          let res: Response;
          try {
            res = await fetch(`${baseUrl}/v1/shape?${qs}`, { headers: opts.headers });
          } catch {
            await sleep(100);
            continue;
          }
          if (res.status === 409) {
            await res.text().catch(() => {});
            offset = "-1";
            handle = null;
            continue;
          }
          if (res.status === 503 || res.status === 429) {
            await res.text().catch(() => {});
            await sleep(150);
            continue;
          }
          if (!res.ok) {
            const body = await res.text().catch(() => "");
            throw new Error(`shape warmup tenant=${tenant} failed with HTTP ${res.status}: ${body.slice(0, 120)}`);
          }
          const h = res.headers.get("electric-handle");
          if (h) handle = h;
          const off = res.headers.get("electric-offset");
          if (off) offset = off;
          const upToDate = res.headers.get("electric-up-to-date");
          const txt = await res.text();
          if (upToDate !== null || txt.includes('"up-to-date"')) {
            warmed++;
            return;
          }
        }
        throw new Error(`shape warmup tenant=${tenant} did not reach up-to-date`);
      };
      log(`materializing ${toWarm} additional shapes (${CLIENTS}..${SHAPES - 1}, concurrency=${warmConcurrency}, where=${whereMode})...`);
      await Promise.all(
        Array.from({ length: Math.min(warmConcurrency, toWarm) }, async () => {
          while (true) {
            const t = nextTenant++;
            if (t >= SHAPES) break;
            await warmOne(t);
          }
        })
      );
      log(`materialized ${warmed} background shapes in ${(performance.now() - tStartSync).toFixed(0)}ms`);
    }

    // For large client fan-out steps (> 400 clients), stagger startup in waves of 200
    // so LoadGen doesn't trigger a synthetic TCP SYN storm before steady-state measurement.
    phase = "ramp";
    const slow = process.env.PROFILE?.endsWith("slow") && CLIENTS === Number(process.env.TARGET);
    const waveSize = slow ? 100 : CLIENTS > 400 ? 200 : CLIENTS;
    for (let c = 0; c < CLIENTS; c++) {
      const tenant = c % SHAPES;
      followers.push(
        new BenchFollower(
          baseUrl,
          table,
          { where: whereClause(tenant) },
          {
            transport,
            headers: opts.headers,
            h2Pool,
            onChange: (op, row, at) => {
              delivered++;
              if (op === "delete") return;
              const seqNum = Number(row.n);
              const meta = commitTimes.get(seqNum);
              if (meta) {
                syncLat.record(at - meta.commitMs);
                e2eLat.record(at - meta.scheduledMs);
              } else {
                const sent = Number(row.sent_ms);
                if (sent > 0) {
                  syncLat.record(at - sent);
                  e2eLat.record(at - sent);
                }
              }
            },
          }
        ).start()
      );
      if (waveSize < CLIENTS && (c + 1) % waveSize === 0 && c + 1 < CLIENTS) {
        await sleep(slow ? 2000 : 150);
      }
    }

    const deadlineSync = Date.now() + 45000;
    while (followers.some((f) => f.firstUpToDateAt === 0)) {
      if (Date.now() > deadlineSync) {
        const synced = followers.filter((f) => f.firstUpToDateAt > 0).length;
        throw new Error(`initial sync timed out after 45s (${synced}/${CLIENTS} synced)`);
      }
      await sleep(100);
    }
    initialSyncMs = performance.now() - tStartSync;
    log(
      `${CLIENTS} clients (${transport}) on ${SHAPES} shapes synced in ${initialSyncMs.toFixed(0)}ms; writing ${RATE} tx/s (${writersCount} open-loop writers) for ${DURATION_S}s`
    );

    if (CLIENTS === Number(process.env.TARGET)) {
      phase = "idle";
      await sleep(40000);
    }
    phase = "writes";
    // --- Open-loop Postgres writer pool + 1Hz resource/WAL sampler ----------------------------
    writerPool = new PgWriterPool({ pgUrl, size: writersCount });
    await writerPool.connect();

    const t0 = Date.now();
    let sampleInFlight = false;
    samplerTimer = setInterval(() => {
      if (sampleInFlight) return;
      sampleInFlight = true;
      void (async () => {
        try {
          const [rssKb, anonRssKb, wal] = await Promise.all([
            server ? server.rssKb() : Promise.resolve(NaN),
            server ? server.anonRssKb() : Promise.resolve(NaN),
            sampleWalLag(pgQuery, slotName),
          ]);
          const pt: LoadTimelinePoint = {
            t: Date.now() - t0,
            rssMb: rssKb / 1024,
            anonRssMb: anonRssKb / 1024,
            activeSse: followers.reduce((n, f) => n + Number(f.sseConnected), 0),
            slotActive: wal.active,
            walLagMb: wal.walLagMb,
            retainedWalMb: wal.retainedWalMb,
            delivered,
            committed,
          };
          timeline.push(pt);
          if (timeline.length % 10 === 0) {
            const recentP99 = percentile(syncLat.recent(5000), 99);
            const walStr = Number.isFinite(pt.walLagMb) ? ` walLag=${pt.walLagMb.toFixed(1)}MB` : "";
            const rssStr = Number.isFinite(pt.rssMb) ? ` rss=${pt.rssMb.toFixed(0)}MB` : "";
            log(
              `t=${(pt.t / 1000).toFixed(0)}s committed=${committed} delivered=${delivered}${rssStr}${walStr} syncP99=${Number.isFinite(recentP99) ? recentP99.toFixed(0) : "-"}ms`
            );
          }
          // Prune commitTimes map so long soaks stay bounded
          if (commitTimes.size > 100_000) {
            const cutoff = Date.now() - 60_000;
            for (const [k, v] of commitTimes) {
              if (v.commitMs < cutoff) commitTimes.delete(k);
              else break;
            }
          }
        } finally {
          sampleInFlight = false;
        }
      })();
    }, 1000);
    samplerTimer.unref();

    let rowSeq = 0;
    const loopRes = await runOpenLoop({
      ratePerSec: RATE,
      durationMs: DURATION_S * 1000,
      concurrency: writersCount,
      task: async (_txSeq, scheduledAtMs, workerIdx) => {
        const client = writerPool!.client(workerIdx);
        const stmts: string[] = [];
        const seqsInTx: number[] = [];
        for (let k = 0; k < ROWS_PER_TX; k++) {
          const id = 1 + Math.floor(Math.random() * idSpace);
          const tenant = Math.floor(Math.random() * SHAPES);
          const s = ++rowSeq;
          seqsInTx.push(s);
          stmts.push(
            Math.random() < 0.9
              ? `INSERT INTO ${table} (id, tenant, val, sent_ms, n) VALUES (${id}, ${tenant}, 'v${s}', ${scheduledAtMs}, ${s}) ON CONFLICT (id) DO UPDATE SET tenant = EXCLUDED.tenant, val = EXCLUDED.val, sent_ms = EXCLUDED.sent_ms, n = EXCLUDED.n`
              : `DELETE FROM ${table} WHERE id = ${id}`
          );
        }
        try {
          await client.query(`BEGIN; ${stmts.join("; ")}; COMMIT`);
          const commitMs = Date.now();
          committed++;
          for (const s of seqsInTx) commitTimes.set(s, { scheduledMs: scheduledAtMs, commitMs });
        } catch (err) {
          await client.query("ROLLBACK").catch(() => {});
          throw err;
        }
      },
    });

    phase = "drain";
    clearInterval(samplerTimer);
    samplerTimer = undefined;

    scheduledTxs = loopRes.scheduled;
    writeErrors = loopRes.errors;
    droppedOverload = loopRes.droppedOverload;
    writeSeconds = loopRes.durationS;
    pgWriteLatencyMs = loopRes.taskLatency;

    await writerPool.close();
    writerPool = undefined;

    // --- Convergence check --------------------------------------------------------------------
    log("writer stopped; waiting for every client to converge to Postgres");
    const [truthRes] = await pgQuery(`SELECT * FROM ${table}`);
    const byTenant = new Map<string, Map<string, Record<string, string | null>>>();
    for (const r of truthRes!.rows) {
      const m = byTenant.get(r.tenant!) ?? new Map();
      m.set(r.id!, r);
      byTenant.set(r.tenant!, m);
    }
    const truthFor = (c: number) => byTenant.get(String(c % SHAPES)) ?? new Map();
    const convergeStart = Date.now();
    const convergeDeadline = convergeStart + 60_000;
    while (Date.now() < convergeDeadline) {
      if (followers.every((f, c) => diffRows(truthFor(c), f.snapshotById()) === "")) {
        converged = true;
        break;
      }
      await sleep(250);
    }
    convergeMs = Date.now() - convergeStart;
    notConverged = followers
      .map((f, c) => ({ c, diff: diffRows(truthFor(c), f.snapshotById(), 2) }))
      .filter((x) => x.diff !== "");

    await Promise.all(followers.map((f) => f.stop()));
    if (server) finalRssMb = (await server.rssKb()) / 1024;
  } finally {
    clearInterval(progress);
    if (samplerTimer) clearInterval(samplerTimer);
    await Promise.all(followers.map((f) => f.stop().catch(() => {})));
    await h2Pool?.close().catch(() => {});
    await writerPool?.close().catch(() => {});
    await server?.stop().catch(() => {});
    await pgQuery(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
    if (!opts.skipCleanupClosePg) {
      await closePg().catch(() => {});
    }
  }

  const agg = aggregateFollowerStats(followers);
  const secondHalfPts = timeline.filter((p) => p.t >= (DURATION_S * 1000) / 2);
  const rssSecondHalf = secondHalfPts.map((p) => ({ t: p.t, v: p.rssMb }));
  const anonSecondHalf = secondHalfPts.map((p) => ({ t: p.t, v: p.anonRssMb }));
  const walSecondHalf = secondHalfPts.map((p) => ({ t: p.t, v: p.walLagMb }));
  const anonAvailable = anonSecondHalf.length >= 3 && anonSecondHalf.every((p) => Number.isFinite(p.v));
  const walAvailable = walSecondHalf.length >= 3 && walSecondHalf.some((p) => Number.isFinite(p.v));

  const syncSummary = syncLat.summarize();
  const e2eSummary = e2eLat.summarize();
  const achievedTxPerSec = committed / writeSeconds;
  const maxFinite = (vals: number[]): number => {
    let best = -Infinity;
    for (const v of vals) {
      if (Number.isFinite(v) && v > best) best = v;
    }
    return best === -Infinity ? NaN : best;
  };
  const walLagPeakMb = maxFinite(timeline.map((p) => p.walLagMb));
  const retainedPeakMb = maxFinite(timeline.map((p) => p.retainedWalMb));
  const walLagGrowthMbPerMin = walAvailable ? slopePerMin(walSecondHalf) : NaN;
  const rssPeakMb = maxFinite(timeline.map((p) => p.rssMb));
  const rssGrowthMbPerMin = slopePerMin(rssSecondHalf);
  const anonGrowthMbPerMin = anonAvailable ? slopePerMin(anonSecondHalf) : NaN;

  const sloFailures = opts.slo
    ? evaluateStepSlo(
        {
          targetRateTxPerSec: RATE,
          achievedTxPerSec,
          writeErrors: writeErrors + droppedOverload,
          syncP99Ms: syncSummary.p99,
          latencySamples: syncSummary.samples,
          converged,
          notConvergedClients: notConverged.length,
          anomalies: agg.anomalies,
          walLagPeakMb,
          walLagGrowthMbPerMin,
          rssPeakMb,
          rssGrowthMbPerMin: Number.isFinite(anonGrowthMbPerMin) ? anonGrowthMbPerMin : rssGrowthMbPerMin,
          durationS: DURATION_S,
        },
        opts.slo
      )
    : [];

  return {
    version: 2,
    createdAt: new Date().toISOString(),
    label: opts.label ?? (opts.targetUrl ? `remote(${opts.targetUrl})` : "local"),
    env: envFingerprint(srcDir, pgv),
    config: {
      shapes: SHAPES,
      clients: CLIENTS,
      rate: RATE,
      rowsPerTx: ROWS_PER_TX,
      seedRows: SEED_ROWS,
      durationS: DURATION_S,
      transport,
      writers: writersCount,
      targetUrl: opts.targetUrl ?? null,
    },
    results: {
      initialSyncMs,
      scheduledTxs,
      achievedTxPerSec,
      achievedRowsPerSec: achievedTxPerSec * ROWS_PER_TX,
      writeErrors,
      droppedOverload,
      deliveredChangesPerSec: delivered / writeSeconds,
      latencyMs: syncSummary,
      e2eScheduledLatencyMs: e2eSummary,
      pgWriteLatencyMs,
      walLagMb: {
        peak: walLagPeakMb,
        end: timeline[timeline.length - 1]?.walLagMb ?? NaN,
        growthMbPerMinSecondHalf: walLagGrowthMbPerMin,
        retainedPeakMb,
      },
      rssMb: {
        start: timeline[0]?.rssMb ?? NaN,
        peak: rssPeakMb,
        end: finalRssMb,
        growthMbPerMinSecondHalf: rssGrowthMbPerMin,
        anonEnd: timeline[timeline.length - 1]?.anonRssMb ?? NaN,
        anonGrowthMbPerMinSecondHalf: anonGrowthMbPerMin,
      },
      converged,
      convergeMs,
      notConvergedClients: notConverged.length,
      totalRequests: agg.totalRequests,
      cacheStatus: agg.cacheStatus,
      anomalies: agg.anomalies,
      sloFailures,
    },
    timeline,
  };
}

export function formatLoadMarkdown(report: LoadReport): string {
  const c = report.config;
  const r = report.results;
  const fmtN = (n: number, digits = 1) => (Number.isFinite(n) ? n.toFixed(digits) : "n/a");
  const lines = [
    `## Load test (${report.label}): ${c.shapes} shapes, ${c.clients} clients (${c.transport}), ${c.rate} tx/s × ${c.rowsPerTx} rows, ${c.durationS}s`,
    "",
    `| metric | value |`,
    `| --- | ---: |`,
    `| initial sync of all clients | ${r.initialSyncMs.toFixed(0)} ms |`,
    `| achieved write rate | ${r.achievedTxPerSec.toFixed(1)} tx/s (${r.achievedRowsPerSec.toFixed(0)} rows/s, ${r.writeErrors} errs, ${r.droppedOverload} dropped) |`,
    `| delivered changes | ${r.deliveredChangesPerSec.toFixed(0)} /s |`,
    `| sync latency (commit→client) p50 / p95 / p99 / max | ${fmtN(r.latencyMs.p50, 0)} / ${fmtN(r.latencyMs.p95, 0)} / ${fmtN(r.latencyMs.p99, 0)} / ${fmtN(r.latencyMs.max, 0)} ms |`,
    `| E2E latency (scheduled→client) p50 / p95 / p99 | ${fmtN(r.e2eScheduledLatencyMs.p50, 0)} / ${fmtN(r.e2eScheduledLatencyMs.p95, 0)} / ${fmtN(r.e2eScheduledLatencyMs.p99, 0)} ms |`,
    `| Postgres write latency p50 / p99 | ${fmtN(r.pgWriteLatencyMs.p50, 0)} / ${fmtN(r.pgWriteLatencyMs.p99, 0)} ms |`,
    `| Postgres WAL lag peak / end / 2nd-half slope | ${fmtN(r.walLagMb.peak)} / ${fmtN(r.walLagMb.end)} MB (${fmtN(r.walLagMb.growthMbPerMinSecondHalf, 2)} MB/min) |`,
    `| server RSS start / peak / end | ${fmtN(r.rssMb.start, 0)} / ${fmtN(r.rssMb.peak, 0)} / ${fmtN(r.rssMb.end, 0)} MB |`,
    `| RSS growth, 2nd half (total / anon) | ${fmtN(r.rssMb.growthMbPerMinSecondHalf, 2)} / ${fmtN(r.rssMb.anonGrowthMbPerMinSecondHalf, 2)} MB/min |`,
    `| converged | ${r.converged ? `yes, ${r.convergeMs.toFixed(0)} ms after writes stopped` : `NO (${r.notConvergedClients} clients)`} |`,
    `| anomalies | dup=${r.anomalies.duplicateInserts} orphan=${r.anomalies.orphanChanges} refetch=${r.anomalies.mustRefetch} silent=${r.anomalies.silentHandleChanges} net=${r.anomalies.networkErrors} http=${JSON.stringify(r.anomalies.httpErrors)} |`,
  ];
  if (Object.keys(r.cacheStatus).length > 0) {
    lines.push(`| CDN cache headers | ${JSON.stringify(r.cacheStatus)} |`);
  }
  return lines.join("\n");
}

async function main(): Promise<void> {
  const { values: a } = parseArgs({
    options: {
      shapes: { type: "string", default: "200" },
      clients: { type: "string", default: "400" },
      rate: { type: "string", default: "100" },
      "rows-per-tx": { type: "string", default: "3" },
      "seed-rows": { type: "string", default: "20000" },
      duration: { type: "string", default: "60" },
      transport: { type: "string", default: "h1" },
      "where-mode": { type: "string", default: "eq" },
      writers: { type: "string" },
      src: { type: "string" },
      "target-url": { type: "string" },
      slot: { type: "string" },
      header: { type: "string", multiple: true },
      label: { type: "string" },
      out: { type: "string" },
      check: { type: "boolean", default: false },
      "max-p99-ms": { type: "string", default: "2000" },
      "max-wal-lag-mb": { type: "string", default: "64" },
      "max-wal-lag-growth-mb-per-min": { type: "string", default: "5" },
      "max-rss-mb": { type: "string" },
      "max-rss-growth-mb-per-min": { type: "string", default: "10" },
    },
  });

  const transport = a.transport as TransportMode;
  if (transport !== "h1" && transport !== "h2" && transport !== "sse") {
    throw new Error(`Unsupported --transport "${a.transport}" (expected h1, h2, or sse)`);
  }

  const slo: SloThresholds | undefined = a.check
    ? {
        maxP99Ms: Number(a["max-p99-ms"]),
        maxWalLagMb: Number(a["max-wal-lag-mb"]),
        maxWalLagGrowthMbPerMin: Number(a["max-wal-lag-growth-mb-per-min"]),
        maxRssMb: a["max-rss-mb"] ? Number(a["max-rss-mb"]) : undefined,
        maxRssGrowthMbPerMin: Number(a["max-rss-growth-mb-per-min"]),
        minAchievedRateRatio: 0.5,
      }
    : undefined;

  const report = await runLoad({
    shapes: Number(a.shapes),
    clients: Number(a.clients),
    rate: Number(a.rate),
    rowsPerTx: Number(a["rows-per-tx"]),
    seedRows: Number(a["seed-rows"]),
    durationS: Number(a.duration),
    transport,
    whereMode: a["where-mode"] === "range" ? "range" : "eq",
    writers: a.writers ? Number(a.writers) : undefined,
    srcDir: a.src,
    targetUrl: a["target-url"],
    slotName: a.slot,
    headers: parseHeaderList(a.header),
    label: a.label,
    slo,
  });

  console.log(formatLoadMarkdown(report));
  if (a.out) {
    mkdirSync(path.dirname(path.resolve(a.out)), { recursive: true });
    writeFileSync(a.out, JSON.stringify(report, null, 2));
  }

  if (a.check) {
    if (report.results.sloFailures.length > 0) {
      console.error(`\nLOAD CHECK FAILED:\n- ${report.results.sloFailures.join("\n- ")}`);
      process.exit(1);
    }
    console.error("\nload check passed");
  }
}

const isEntrypoint =
  process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isEntrypoint) {
  void main();
}
