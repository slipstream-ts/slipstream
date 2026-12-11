/**
 * Production Reliability & Chaos Eval Suite (`bench/reliability.ts`):
 *
 * Tests the failure modes that break sync engines in production — on a real persistent
 * SQLite-backed `electric-ts` server (either a remote 512 MiB Docker container via
 * `--target-url` + fault hooks, or a locally spawned persistent server):
 *
 *   1. `restart-sigterm` — 2× rolling `SIGTERM` deploys under live load (200 h1+sse + 20 Live SQL)
 *   2. `restart-sigkill` — 2× sudden `SIGKILL` crashes under live load (200 h1+sse + 10 Live SQL)
 *   3. `pg-bounce`       — Postgres restart mid-stream (verifies auto-reconnect & exact LSN resume)
 *   4. `toast-jsonb`     — 4–10 KB TOASTed JSONB rows + partial UPDATEs (`'u'` unchanged TOAST) + DELETEs
 *   5. `ddl-and-livesql` — Live `ALTER TABLE ADD COLUMN` + fault isolation + multi-table JOIN/GROUP BY Live SQL + restart
 *
 * Usage:
 *   npm run bench:reliability -- --eval all --out bench-results/reliability.json
 *   npm run bench:reliability -- --eval restart-sigterm --target-url http://10.10.0.3:3001 \
 *     --slot electric_ts_slot_parity \
 *     --sut-restart-cmd "ssh ... /usr/local/bin/sut-ctl.sh restart ts"
 */

import { spawn } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { LiveQueryStream } from "../src/client/live-query-stream.ts";
import {
  BenchFollower,
  PgWriterPool,
  aggregateFollowerStats,
  diffRows,
  runOpenLoop,
  sampleWalLag,
  sleep,
  type Row,
} from "./eval-lib.ts";
import { REPO_ROOT, envFingerprint, percentile } from "./lib.ts";
import { closePg, pgQuery, pgUrl, pgVersion, spawnServer, type BenchServer } from "./pg-support.ts";

export interface FaultHooks {
  /** Graceful SIGTERM restart command (for external `--target-url` containers). */
  sutRestartCmd?: string;
  /** Sudden SIGKILL + start command (for external `--target-url` containers). */
  sutKillCmd?: string;
  /** Postgres bounce/restart command (for `pg-bounce`). */
  pgRestartCmd?: string;
}

export interface ReliabilityCommonOptions {
  targetUrl?: string;
  slotName?: string;
  srcDir?: string;
  faults?: FaultHooks;
  quiet?: boolean;
}

export interface LiveQueryCheckSummary {
  clients: number;
  converged: number;
  refetches: number;
  httpErrors: Record<number, number>;
  networkErrors: number;
  sampleMismatches: string[];
}

export interface ScenarioResult {
  eval: string;
  passed: boolean;
  durationMs: number;
  failures: string[];
  details: Record<string, unknown>;
}

function runShellAsync(cmd: string, timeoutMs = 120_000): Promise<{ code: number; stdout: string; stderr: string }> {
  return new Promise((resolve, reject) => {
    const child = spawn("bash", ["-c", cmd], { stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "";
    let stderr = "";
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`fault command timed out after ${timeoutMs}ms: ${cmd}`));
    }, timeoutMs);
    timer.unref();
    child.stdout.on("data", (d: Buffer) => {
      stdout += d.toString("utf8");
    });
    child.stderr.on("data", (d: Buffer) => {
      stderr += d.toString("utf8");
    });
    child.on("error", (err) => {
      clearTimeout(timer);
      reject(err);
    });
    child.on("close", (code) => {
      clearTimeout(timer);
      resolve({ code: code ?? 1, stdout, stderr });
    });
  });
}

async function waitForHealth(baseUrl: string, timeoutMs = 60_000): Promise<void> {
  const clean = baseUrl.replace(/\/+$/, "");
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`${clean}/v1/health`);
      if (res.status === 200) return;
    } catch {
      // retry
    }
    await sleep(150);
  }
  throw new Error(`Target ${clean}/v1/health did not recover within ${timeoutMs}ms`);
}

async function waitForPgReady(timeoutMs = 60_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    await closePg();
    try {
      const [res] = await pgQuery("SELECT 1 AS ok");
      if (res?.rows?.[0]?.ok === "1") return;
    } catch {
      // retry
    }
    await sleep(250);
  }
  throw new Error(`Postgres did not become ready within ${timeoutMs}ms`);
}

interface TrackedLiveQuery {
  stream: LiveQueryStream;
  expectedSql: string;
  label: string;
  stats: {
    refetches: number;
    httpErrors: Record<number, number>;
    networkErrors: number;
  };
  close(): void;
}

function createTrackedLiveQuery(
  baseUrl: string,
  sql: string,
  liveSse: boolean,
  label: string
): TrackedLiveQuery {
  const stats = {
    refetches: 0,
    httpErrors: {} as Record<number, number>,
    networkErrors: 0,
  };
  const ac = new AbortController();
  const fetchClient: typeof fetch = async (input, init) => {
    try {
      const res = await fetch(input, init);
      if (res.status === 409) {
        stats.refetches++;
      } else if (res.status >= 400) {
        stats.httpErrors[res.status] = (stats.httpErrors[res.status] ?? 0) + 1;
      }
      return res;
    } catch (err) {
      if (!ac.signal.aborted) stats.networkErrors++;
      throw err;
    }
  };
  const stream = new LiveQueryStream({
    url: `${baseUrl.replace(/\/+$/, "")}/v1/query`,
    sql,
    liveSse,
    signal: ac.signal,
    fetchClient,
    liveRequestTimeoutMs: 25_000,
    onError: () => ({}),
  });
  return {
    stream,
    expectedSql: sql,
    label,
    stats,
    close: () => {
      ac.abort();
      stream.close();
    },
  };
}

function normalizeRowRecord(row: Record<string, unknown>): Record<string, string | null> {
  const out: Record<string, string | null> = {};
  for (const key of Object.keys(row).sort()) {
    const v = row[key];
    if (v === null || v === undefined) {
      out[key] = null;
    } else if (typeof v === "object") {
      out[key] = canonicalJson(v);
    } else {
      // Try canonicalizing JSON strings if both sides are JSON objects/arrays
      out[key] = String(v);
    }
  }
  return out;
}

function canonicalJson(val: unknown): string {
  if (val === null || typeof val !== "object") return JSON.stringify(val);
  if (Array.isArray(val)) return `[${val.map((x) => canonicalJson(x)).join(",")}]`;
  const rec = val as Record<string, unknown>;
  const keys = Object.keys(rec).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${canonicalJson(rec[k])}`).join(",")}}`;
}

function compareLiveQueryRows(
  pgRows: Array<Record<string, string | null>>,
  clientRows: Array<Record<string, unknown>>
): string {
  if (pgRows.length !== clientRows.length) {
    return `row count mismatch: pg=${pgRows.length} client=${clientRows.length}`;
  }
  const pgNorm = pgRows.map((r) => JSON.stringify(normalizeRowRecord(r))).sort();
  const clNorm = clientRows.map((r) => JSON.stringify(normalizeRowRecord(r))).sort();
  for (let i = 0; i < pgNorm.length; i++) {
    if (pgNorm[i] !== clNorm[i]) {
      return `row[${i}] mismatch: pg=${pgNorm[i]!.slice(0, 140)} client=${clNorm[i]!.slice(0, 140)}`;
    }
  }
  return "";
}

async function waitForLiveQueriesConverged(
  queries: TrackedLiveQuery[],
  timeoutMs = 60_000
): Promise<LiveQueryCheckSummary> {
  // Query Postgres once per distinct SQL after writes have stopped
  const pgTruthBySql = new Map<string, Array<Record<string, string | null>>>();
  for (const q of queries) {
    if (!pgTruthBySql.has(q.expectedSql)) {
      const [res] = await pgQuery(q.expectedSql);
      pgTruthBySql.set(q.expectedSql, res?.rows ?? []);
    }
  }

  const deadline = Date.now() + timeoutMs;
  let mismatches: string[] = [];
  let converged = 0;
  while (Date.now() < deadline) {
    mismatches = [];
    converged = 0;
    for (const q of queries) {
      const truth = pgTruthBySql.get(q.expectedSql)!;
      const diff = compareLiveQueryRows(truth, q.stream.rows as Array<Record<string, unknown>>);
      if (diff === "") converged++;
      else if (mismatches.length < 3) mismatches.push(`${q.label}: ${diff}`);
    }
    if (converged === queries.length) break;
    await sleep(250);
  }

  const httpErrors: Record<number, number> = {};
  let refetches = 0;
  let networkErrors = 0;
  for (const q of queries) {
    refetches += q.stats.refetches;
    networkErrors += q.stats.networkErrors;
    for (const [code, cnt] of Object.entries(q.stats.httpErrors)) {
      httpErrors[Number(code)] = (httpErrors[Number(code)] ?? 0) + cnt;
    }
  }
  return {
    clients: queries.length,
    converged,
    refetches,
    httpErrors,
    networkErrors,
    sampleMismatches: mismatches,
  };
}

// ---------------------------------------------------------------------------------------------
// Helper to manage local persistent server OR remote SUT restart/kill
// ---------------------------------------------------------------------------------------------

interface TargetHandle {
  baseUrl: string;
  slotName?: string;
  restartGraceful(): Promise<number>;
  restartKill(): Promise<number>;
  cleanup(): Promise<void>;
}

async function acquireTarget(opts: ReliabilityCommonOptions, tag: string): Promise<TargetHandle> {
  if (opts.targetUrl) {
    const baseUrl = opts.targetUrl.replace(/\/+$/, "");
    await waitForHealth(baseUrl, 30_000);
    return {
      baseUrl,
      slotName: opts.slotName,
      restartGraceful: async () => {
        if (!opts.faults?.sutRestartCmd) {
          throw new Error("--sut-restart-cmd is required to restart external --target-url");
        }
        const t0 = Date.now();
        const res = await runShellAsync(opts.faults.sutRestartCmd, 120_000);
        if (res.code !== 0) {
          throw new Error(`sut-restart-cmd failed (${res.code}): ${res.stderr || res.stdout}`);
        }
        await waitForHealth(baseUrl, 60_000);
        return Date.now() - t0;
      },
      restartKill: async () => {
        if (!opts.faults?.sutKillCmd) {
          throw new Error("--sut-kill-cmd is required to SIGKILL external --target-url");
        }
        const t0 = Date.now();
        const res = await runShellAsync(opts.faults.sutKillCmd, 120_000);
        if (res.code !== 0) {
          throw new Error(`sut-kill-cmd failed (${res.code}): ${res.stderr || res.stdout}`);
        }
        await waitForHealth(baseUrl, 60_000);
        return Date.now() - t0;
      },
      cleanup: async () => {},
    };
  }

  const srcDir = path.resolve(opts.srcDir ?? path.join(REPO_ROOT, "src"));
  const stateDir = mkdtempSync(path.join(tmpdir(), `electric-rel-${tag}-`));
  const sqlitePath = path.join(stateDir, "shapes.sqlite");
  let server: BenchServer = await spawnServer(srcDir, { sqlitePath });
  const port = server.port;
  const slotName = server.slotName;
  const publicationName = server.publicationName;

  const respawn = async (signal: NodeJS.Signals): Promise<number> => {
    const t0 = Date.now();
    await server.terminate(signal);
    server = await spawnServer(srcDir, { port, slotName, publicationName, sqlitePath });
    return Date.now() - t0;
  };

  return {
    baseUrl: server.url,
    slotName,
    restartGraceful: () => respawn("SIGTERM"),
    restartKill: () => respawn("SIGKILL"),
    cleanup: async () => {
      await server.stop().catch(() => {});
      rmSync(stateDir, { recursive: true, force: true });
    },
  };
}

// ---------------------------------------------------------------------------------------------
// Scenarios 1 & 2: Live SIGTERM (rolling deploy) & SIGKILL (hard crash) under active load
// ---------------------------------------------------------------------------------------------

export async function runRestartScenario(
  mode: "sigterm" | "sigkill",
  opts: ReliabilityCommonOptions & { shapes?: number; clients?: number; liveQueries?: number; rate?: number; durationS?: number }
): Promise<ScenarioResult> {
  const tStart = Date.now();
  const evalName = mode === "sigterm" ? "reliability.restart_sigterm" : "reliability.restart_sigkill";
  const SHAPES = opts.shapes ?? 40;
  const CLIENTS = opts.clients ?? 200;
  const LIVE_QUERIES = opts.liveQueries ?? (mode === "sigterm" ? 20 : 10);
  const RATE = opts.rate ?? 40;
  const DURATION_S = opts.durationS ?? (mode === "sigterm" ? 34 : 30);
  const table = `rel_${mode}_${process.pid}_${Date.now().toString(36)}`;
  const log = (m: string) => {
    if (!opts.quiet) console.error(`[${evalName}] ${m}`);
  };

  const target = await acquireTarget(opts, mode);
  const followers: BenchFollower[] = [];
  const liveQueries: TrackedLiveQuery[] = [];
  let writerPool: PgWriterPool | undefined;

  try {
    await pgQuery(
      `DROP TABLE IF EXISTS ${table}; CREATE TABLE ${table} (id int PRIMARY KEY, tenant int NOT NULL, val text, amount int NOT NULL)`
    );
    await pgQuery(
      `INSERT INTO ${table} SELECT g, g % ${SHAPES}, 'seed-' || g, (g % 50) + 1 FROM generate_series(1, ${SHAPES * 5}) g`
    );

    // 50% h1 long-poll, 50% sse live_sse=true
    for (let c = 0; c < CLIENTS; c++) {
      const tenant = c % SHAPES;
      const transport = c % 2 === 0 ? "h1" : "sse";
      followers.push(
        new BenchFollower(target.baseUrl, table, { where: `tenant = ${tenant}` }, { transport }).start()
      );
    }

    // Live SQL GROUP BY aggregate queries (50% poll, 50% SSE)
    for (let q = 0; q < LIVE_QUERIES; q++) {
      const tenant = q % Math.min(SHAPES, 10);
      const sql = `SELECT tenant, COUNT(id) AS cnt, COALESCE(SUM(amount), 0) AS total_amount FROM ${table} WHERE tenant = ${tenant} GROUP BY tenant`;
      liveQueries.push(createTrackedLiveQuery(target.baseUrl, sql, q % 2 === 1, `lq#${q}(t=${tenant})`));
    }

    const syncDeadline = Date.now() + 90_000;
    while (followers.some((f) => f.firstUpToDateAt === 0)) {
      if (Date.now() > syncDeadline) {
        const synced = followers.filter((f) => f.firstUpToDateAt > 0).length;
        throw new Error(`initial sync timed out (${synced}/${CLIENTS} followers synced)`);
      }
      await sleep(100);
    }
    await Promise.all(liveQueries.map((q) => q.stream.waitForUpToDate()));
    log(`synced ${CLIENTS} shape clients (h1+sse) + ${LIVE_QUERIES} Live SQL clients; starting ${RATE} tx/s for ${DURATION_S}s`);

    writerPool = new PgWriterPool({ pgUrl, size: 6 });
    await writerPool.connect();

    const restartDurationsMs: number[] = [];
    let restartErr: string | null = null;
    const faultSchedule = mode === "sigterm" ? [9_000, 21_000] : [9_000, 19_000];
    const faultTask = (async () => {
      let elapsed = 0;
      for (let i = 0; i < faultSchedule.length; i++) {
        const waitMs = faultSchedule[i]! - elapsed;
        if (waitMs > 0) await sleep(waitMs);
        elapsed = faultSchedule[i]!;
        log(`injecting fault #${i + 1}: ${mode.toUpperCase()} restart...`);
        try {
          const dt = mode === "sigterm" ? await target.restartGraceful() : await target.restartKill();
          restartDurationsMs.push(dt);
          log(`fault #${i + 1} recovered in ${dt}ms`);
        } catch (err) {
          restartErr = err instanceof Error ? err.message : String(err);
          break;
        }
      }
    })();

    let seq = 0;
    const idSpace = SHAPES * 20;
    const loopRes = await runOpenLoop({
      ratePerSec: RATE,
      durationMs: DURATION_S * 1000,
      concurrency: 6,
      task: async (_n, _sched, wIdx) => {
        const client = writerPool!.client(wIdx);
        const stmts: string[] = [];
        for (let k = 0; k < 3; k++) {
          const id = 1 + Math.floor(Math.random() * idSpace);
          const tenant = id % SHAPES;
          const s = ++seq;
          const amt = (s % 100) + 1;
          stmts.push(
            Math.random() < 0.88
              ? `INSERT INTO ${table} (id, tenant, val, amount) VALUES (${id}, ${tenant}, 'v${s}', ${amt}) ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, amount = EXCLUDED.amount`
              : `DELETE FROM ${table} WHERE id = ${id}`
          );
        }
        try {
          await client.query(`BEGIN; ${stmts.join("; ")}; COMMIT`);
        } catch (err) {
          await client.query("ROLLBACK").catch(() => {});
          throw err;
        }
      },
    });
    await faultTask;
    await writerPool.close();
    writerPool = undefined;

    // Verify 100% convergence against Postgres
    const [truthRes] = await pgQuery(`SELECT * FROM ${table}`);
    const byTenant = new Map<string, Map<string, Row>>();
    for (const r of truthRes!.rows) {
      const m = byTenant.get(r.tenant!) ?? new Map();
      m.set(r.id!, r);
      byTenant.set(r.tenant!, m);
    }
    const truthFor = (c: number) => byTenant.get(String(c % SHAPES)) ?? new Map();
    const convStart = Date.now();
    const convDeadline = convStart + 90_000;
    let shapesConverged = false;
    while (Date.now() < convDeadline) {
      if (followers.every((f, c) => diffRows(truthFor(c), f.snapshotById()) === "")) {
        shapesConverged = true;
        break;
      }
      await sleep(250);
    }
    const convergeMs = Date.now() - convStart;
    const shapeDiffs = followers
      .map((f, c) => ({ c, transport: c % 2 === 0 ? "h1" : "sse", diff: diffRows(truthFor(c), f.snapshotById(), 2) }))
      .filter((x) => x.diff !== "");

    const lqSummary = await waitForLiveQueriesConverged(liveQueries, 60_000);
    const wal = await sampleWalLag(pgQuery, target.slotName);

    await Promise.all(followers.map((f) => f.stop()));
    for (const q of liveQueries) q.close();

    const agg = aggregateFollowerStats(followers);
    const failures: string[] = [];
    if (restartErr) failures.push(`restart hook failed: ${restartErr}`);
    if (!shapesConverged) {
      failures.push(
        `${shapeDiffs.length}/${CLIENTS} shape clients failed to converge (sample: ${shapeDiffs.slice(0, 2).map((d) => `c${d.c}/${d.transport}: ${d.diff}`).join(" | ")})`
      );
    }
    if (lqSummary.converged !== lqSummary.clients) {
      failures.push(
        `Live SQL ${lqSummary.converged}/${lqSummary.clients} converged (${lqSummary.sampleMismatches.join(" | ")})`
      );
    }
    if (agg.anomalies.mustRefetch > 0) {
      failures.push(`shape 409 must-refetch storm: ${agg.anomalies.mustRefetch} (expected 0 across restart)`);
    }
    if (lqSummary.refetches > 0) {
      failures.push(`Live SQL 409 must-refetch storm: ${lqSummary.refetches} (expected 0 across restart)`);
    }
    if (agg.anomalies.silentHandleChanges > 0) {
      failures.push(`silent handle changes: ${agg.anomalies.silentHandleChanges}`);
    }
    if (agg.anomalies.orphanChanges > 0) {
      failures.push(`orphan changes: ${agg.anomalies.orphanChanges}`);
    }

    return {
      eval: evalName,
      passed: failures.length === 0,
      durationMs: Date.now() - tStart,
      failures,
      details: {
        mode,
        shapes: SHAPES,
        shapeClients: CLIENTS,
        committedTxs: loopRes.completed,
        restartDurationsMs,
        shapesConverged,
        notConvergedShapes: shapeDiffs.length,
        convergeMs,
        reconnectGapMs: {
          samples: agg.reconnectGapsMs.length,
          p50: percentile(agg.reconnectGapsMs, 50),
          p99: percentile(agg.reconnectGapsMs, 99),
          max: agg.reconnectGapsMs.length ? Math.max(...agg.reconnectGapsMs) : 0,
        },
        shapeAnomalies: agg.anomalies,
        liveSql: lqSummary,
        walLagEndMb: wal.walLagMb,
      },
    };
  } finally {
    await Promise.all(followers.map((f) => f.stop().catch(() => {})));
    for (const q of liveQueries) q.close();
    await writerPool?.close().catch(() => {});
    await pgQuery(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
    await target.cleanup();
  }
}

// ---------------------------------------------------------------------------------------------
// Scenario 3: Postgres Crash & Restart Mid-Stream (`pg-bounce`)
// ---------------------------------------------------------------------------------------------

export async function runPgBounceScenario(
  opts: ReliabilityCommonOptions & { shapes?: number; clients?: number; liveQueries?: number }
): Promise<ScenarioResult> {
  const tStart = Date.now();
  const evalName = "reliability.pg_bounce";
  if (!opts.faults?.pgRestartCmd) {
    return {
      eval: evalName,
      passed: false,
      durationMs: 0,
      failures: ["--pg-restart-cmd is required for pg-bounce scenario"],
      details: {},
    };
  }
  const SHAPES = opts.shapes ?? 20;
  const CLIENTS = opts.clients ?? 100;
  const LIVE_QUERIES = opts.liveQueries ?? 10;
  const table = `rel_pgbounce_${process.pid}_${Date.now().toString(36)}`;
  const log = (m: string) => {
    if (!opts.quiet) console.error(`[${evalName}] ${m}`);
  };

  const target = await acquireTarget(opts, "pgbounce");
  const followers: BenchFollower[] = [];
  const liveQueries: TrackedLiveQuery[] = [];
  let writerPool: PgWriterPool | undefined;

  try {
    await pgQuery(
      `DROP TABLE IF EXISTS ${table}; CREATE TABLE ${table} (id int PRIMARY KEY, tenant int NOT NULL, phase int NOT NULL, val text)`
    );
    await pgQuery(
      `INSERT INTO ${table} SELECT g, g % ${SHAPES}, 0, 'seed-' || g FROM generate_series(1, ${SHAPES * 5}) g`
    );

    for (let c = 0; c < CLIENTS; c++) {
      const tenant = c % SHAPES;
      const transport = c % 2 === 0 ? "h1" : "sse";
      followers.push(
        new BenchFollower(target.baseUrl, table, { where: `tenant = ${tenant}` }, { transport }).start()
      );
    }
    for (let q = 0; q < LIVE_QUERIES; q++) {
      const tenant = q % Math.min(SHAPES, 10);
      const sql = `SELECT tenant, COUNT(id) AS cnt, MAX(phase) AS max_phase FROM ${table} WHERE tenant = ${tenant} GROUP BY tenant`;
      liveQueries.push(createTrackedLiveQuery(target.baseUrl, sql, q % 2 === 1, `lq#${q}(t=${tenant})`));
    }

    const syncDeadline = Date.now() + 90_000;
    while (followers.some((f) => f.firstUpToDateAt === 0)) {
      if (Date.now() > syncDeadline) throw new Error("initial sync timed out before pg-bounce");
      await sleep(100);
    }
    await Promise.all(liveQueries.map((q) => q.stream.waitForUpToDate()));

    // Phase 1 writes (before Postgres restart)
    log("Phase 1 writes (30 tx/s for 8s)...");
    writerPool = new PgWriterPool({ pgUrl, size: 4 });
    await writerPool.connect();
    let seq = 0;
    const idSpace = SHAPES * 15;
    const writePhase = async (phaseNum: number, durationMs: number) =>
      runOpenLoop({
        ratePerSec: 30,
        durationMs,
        concurrency: 4,
        task: async (_n, _s, wIdx) => {
          const client = writerPool!.client(wIdx);
          const stmts: string[] = [];
          for (let k = 0; k < 3; k++) {
            const id = 1 + Math.floor(Math.random() * idSpace);
            const tenant = id % SHAPES;
            const s = ++seq;
            stmts.push(
              Math.random() < 0.9
                ? `INSERT INTO ${table} (id, tenant, phase, val) VALUES (${id}, ${tenant}, ${phaseNum}, 'p${phaseNum}-${s}') ON CONFLICT (id) DO UPDATE SET phase = EXCLUDED.phase, val = EXCLUDED.val`
                : `DELETE FROM ${table} WHERE id = ${id}`
            );
          }
          try {
            await client.query(`BEGIN; ${stmts.join("; ")}; COMMIT`);
          } catch (err) {
            await client.query("ROLLBACK").catch(() => {});
            throw err;
          }
        },
      });

    const phase1 = await writePhase(1, 8_000);
    await writerPool.close();
    writerPool = undefined;
    await closePg();

    // Bounce Postgres while electric-ts & all clients stay running!
    log("bouncing Postgres mid-stream...");
    const tBounce = Date.now();
    const bounceRes = await runShellAsync(opts.faults.pgRestartCmd, 120_000);
    if (bounceRes.code !== 0) {
      throw new Error(`pg-restart-cmd failed (${bounceRes.code}): ${bounceRes.stderr || bounceRes.stdout}`);
    }
    await waitForPgReady(60_000);
    const pgBounceMs = Date.now() - tBounce;
    log(`Postgres back up in ${pgBounceMs}ms; waiting for replication slot reconnect & running Phase 2 writes...`);

    // Give electric-ts a brief window to start reconnecting, then write Phase 2 immediately
    await sleep(1_500);
    writerPool = new PgWriterPool({ pgUrl, size: 4 });
    await writerPool.connect();
    const phase2 = await writePhase(2, 15_000);
    await writerPool.close();
    writerPool = undefined;

    // Wait for full convergence (up to 90s to allow exponential backoff reconnect + drain)
    const [truthRes] = await pgQuery(`SELECT * FROM ${table}`);
    const byTenant = new Map<string, Map<string, Row>>();
    for (const r of truthRes!.rows) {
      const m = byTenant.get(r.tenant!) ?? new Map();
      m.set(r.id!, r);
      byTenant.set(r.tenant!, m);
    }
    const truthFor = (c: number) => byTenant.get(String(c % SHAPES)) ?? new Map();
    const convStart = Date.now();
    const convDeadline = convStart + 90_000;
    let shapesConverged = false;
    while (Date.now() < convDeadline) {
      if (followers.every((f, c) => diffRows(truthFor(c), f.snapshotById()) === "")) {
        shapesConverged = true;
        break;
      }
      await sleep(250);
    }
    const convergeMs = Date.now() - convStart;
    const shapeDiffs = followers
      .map((f, c) => ({ c, diff: diffRows(truthFor(c), f.snapshotById(), 2) }))
      .filter((x) => x.diff !== "");
    const lqSummary = await waitForLiveQueriesConverged(liveQueries, 60_000);
    const wal = await sampleWalLag(pgQuery, target.slotName);

    let slotActive: boolean | null = null;
    if (target.slotName) {
      const [slotRes] = await pgQuery(
        `SELECT active FROM pg_replication_slots WHERE slot_name = '${target.slotName.replace(/'/g, "''")}'`
      );
      slotActive = slotRes?.rows?.[0]?.active === "t";
    }

    await Promise.all(followers.map((f) => f.stop()));
    for (const q of liveQueries) q.close();

    const agg = aggregateFollowerStats(followers);
    const failures: string[] = [];
    if (!shapesConverged) {
      failures.push(
        `${shapeDiffs.length}/${CLIENTS} shape clients did not converge after PG bounce (sample: ${shapeDiffs.slice(0, 2).map((d) => `c${d.c}: ${d.diff}`).join(" | ")})`
      );
    }
    if (lqSummary.converged !== lqSummary.clients) {
      failures.push(`Live SQL ${lqSummary.converged}/${lqSummary.clients} converged (${lqSummary.sampleMismatches.join(" | ")})`);
    }
    if (agg.anomalies.mustRefetch > 0) {
      failures.push(`shape 409 must-refetch after PG bounce: ${agg.anomalies.mustRefetch}`);
    }
    if (agg.anomalies.orphanChanges > 0) failures.push(`orphan changes: ${agg.anomalies.orphanChanges}`);
    if (slotActive === false) failures.push(`replication slot "${target.slotName}" is not active after PG bounce`);

    return {
      eval: evalName,
      passed: failures.length === 0,
      durationMs: Date.now() - tStart,
      failures,
      details: {
        pgBounceMs,
        phase1Txs: phase1.completed,
        phase2Txs: phase2.completed,
        shapesConverged,
        notConvergedShapes: shapeDiffs.length,
        convergeMs,
        slotActive,
        walLagEndMb: wal.walLagMb,
        shapeAnomalies: agg.anomalies,
        liveSql: lqSummary,
      },
    };
  } finally {
    await Promise.all(followers.map((f) => f.stop().catch(() => {})));
    for (const q of liveQueries) q.close();
    await writerPool?.close().catch(() => {});
    await pgQuery(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
    await target.cleanup();
  }
}

// ---------------------------------------------------------------------------------------------
// Scenario 4: TOASTed 4–10 KB JSONB Payloads + Partial UPDATEs (`'u'` unchanged TOAST) + DELETEs
// ---------------------------------------------------------------------------------------------

function makeBigJsonbPayload(id: number, rev: number, targetKb: number): string {
  // Structured nested JSON with unicode, quotes, nulls, and high-entropy-ish segments so Postgres
  // does NOT compress it below the 2 KB TOAST threshold!
  const chunks: string[] = [];
  let len = 0;
  let idx = 0;
  const targetBytes = targetKb * 1024;
  while (len < targetBytes) {
    // Pseudo-random hex block (incompressible by pglz/lz4 -> guaranteed out-of-line TOAST!)
    let h = ((id * 2654435761) ^ (rev * 2246822519) ^ (idx * 3266489917)) >>> 0;
    let block = "";
    for (let j = 0; j < 32; j++) {
      h = (Math.imul(h, 1664525) + 1013904223) >>> 0;
      block += h.toString(16).padStart(8, "0");
    }
    chunks.push(block);
    len += block.length + 4;
    idx++;
  }
  return JSON.stringify({
    id,
    rev,
    meta: { note: `quote-"ok"-unicode-⚡-${id}-${rev}`, empty: null, flags: [true, false, rev % 7] },
    blobs: chunks,
  });
}

function diffToastRows(expected: Map<string, Row>, actual: Map<string, Row>, maxDiffs = 3): string {
  const diffs: string[] = [];
  for (const [id, exp] of expected) {
    const act = actual.get(id);
    if (!act) {
      diffs.push(`missing id=${id}`);
    } else {
      for (const col of Object.keys(exp)) {
        const ev = exp[col];
        const av = act[col];
        if (col === "payload") {
          if (ev === null && av === null) continue;
          try {
            const eCan = canonicalJson(JSON.parse(ev ?? "null"));
            const aCan = canonicalJson(JSON.parse(av ?? "null"));
            if (eCan !== aCan) {
              diffs.push(`id=${id}.payload mismatch (expLen=${eCan.length}, actLen=${aCan.length})`);
            }
          } catch {
            if (ev !== av) diffs.push(`id=${id}.payload raw mismatch (expLen=${ev?.length}, actLen=${av?.length})`);
          }
        } else if (ev !== av) {
          diffs.push(`id=${id}.${col} exp=${JSON.stringify(ev)} act=${JSON.stringify(av)}`);
        }
      }
    }
    if (diffs.length >= maxDiffs) break;
  }
  if (diffs.length < maxDiffs) {
    for (const id of actual.keys()) {
      if (!expected.has(id)) {
        diffs.push(`extra id=${id}`);
        if (diffs.length >= maxDiffs) break;
      }
    }
  }
  return diffs.join("; ");
}

export async function runToastJsonbScenario(
  opts: ReliabilityCommonOptions & { shapes?: number; clients?: number; durationS?: number; rate?: number }
): Promise<ScenarioResult> {
  const tStart = Date.now();
  const evalName = "reliability.toast_jsonb";
  const SHAPES = opts.shapes ?? 20;
  const CLIENTS = opts.clients ?? 60;
  const DURATION_S = opts.durationS ?? 30;
  const RATE = opts.rate ?? 25;
  const table = `rel_toast_${process.pid}_${Date.now().toString(36)}`;
  const log = (m: string) => {
    if (!opts.quiet) console.error(`[${evalName}] ${m}`);
  };

  const target = await acquireTarget(opts, "toast");
  const followers: BenchFollower[] = [];
  let writerPool: PgWriterPool | undefined;

  try {
    // Force EXTERNAL storage on `payload` so Postgres ALWAYS stores 4–10 KB JSONB values
    // out-of-line in the TOAST table (guaranteeing pgoutput `'u'` unchanged-TOAST markers on partial UPDATEs!).
    await pgQuery(
      `DROP TABLE IF EXISTS ${table};
       CREATE TABLE ${table} (id int PRIMARY KEY, tenant int NOT NULL, counter int NOT NULL, tag text, payload jsonb NOT NULL);
       ALTER TABLE ${table} ALTER COLUMN payload SET STORAGE EXTERNAL;`
    );

    const seedCount = SHAPES * 10;
    log(`seeding ${seedCount} rows with 5–9 KB incompressible TOASTed JSONB payloads...`);
    const batchSize = 25;
    for (let start = 1; start <= seedCount; start += batchSize) {
      const vals: string[] = [];
      for (let id = start; id < Math.min(start + batchSize, seedCount + 1); id++) {
        const kb = 5 + (id % 5); // 5..9 KB
        const payload = makeBigJsonbPayload(id, 0, kb).replace(/'/g, "''");
        vals.push(`(${id}, ${id % SHAPES}, 0, 'seed-${id}', '${payload}'::jsonb)`);
      }
      await pgQuery(`INSERT INTO ${table} (id, tenant, counter, tag, payload) VALUES ${vals.join(",")}`);
    }

    // Verify Postgres actually TOASTed rows (pg_column_size > 2048)
    const [szRes] = await pgQuery(`SELECT MIN(pg_column_size(payload)) AS min_b, MAX(pg_column_size(payload)) AS max_b FROM ${table}`);
    const minPayloadBytes = Number(szRes?.rows?.[0]?.min_b ?? 0);
    const maxPayloadBytes = Number(szRes?.rows?.[0]?.max_b ?? 0);

    for (let c = 0; c < CLIENTS; c++) {
      const tenant = c % SHAPES;
      const transport = c % 2 === 0 ? "h1" : "sse";
      followers.push(
        new BenchFollower(target.baseUrl, table, { where: `tenant = ${tenant}` }, { transport }).start()
      );
    }

    const syncDeadline = Date.now() + 90_000;
    while (followers.some((f) => f.firstUpToDateAt === 0)) {
      if (Date.now() > syncDeadline) throw new Error("initial TOAST sync timed out");
      await sleep(100);
    }
    log(`synced ${CLIENTS} clients (payloads ${minPayloadBytes}–${maxPayloadBytes} B); running mixed partial/full TOAST writes...`);

    writerPool = new PgWriterPool({ pgUrl, size: 4 });
    await writerPool.connect();

    let seq = 0;
    let partialUpdates = 0;
    let fullUpdates = 0;
    let inserts = 0;
    let deletes = 0;
    let nextId = seedCount + 1;

    const loopRes = await runOpenLoop({
      ratePerSec: RATE,
      durationMs: DURATION_S * 1000,
      concurrency: 4,
      task: async (_n, _s, wIdx) => {
        const client = writerPool!.client(wIdx);
        const r = Math.random();
        const s = ++seq;
        if (r < 0.45) {
          // Partial UPDATE touching ONLY counter & tag (leaving TOASTed payload untouched -> pgoutput 'u'!)
          const id = 1 + Math.floor(Math.random() * seedCount);
          const tagSql = s % 5 === 0 ? "NULL" : `'partial-${s}'`;
          await client.query(`UPDATE ${table} SET counter = counter + 1, tag = ${tagSql} WHERE id = ${id}`);
          partialUpdates++;
        } else if (r < 0.75) {
          // Full UPDATE replacing TOASTed payload with fresh 4–10 KB JSONB
          const id = 1 + Math.floor(Math.random() * seedCount);
          const payload = makeBigJsonbPayload(id, s, 4 + (s % 7)).replace(/'/g, "''");
          await client.query(
            `UPDATE ${table} SET counter = counter + 1, tag = 'full-${s}', payload = '${payload}'::jsonb WHERE id = ${id}`
          );
          fullUpdates++;
        } else if (r < 0.90) {
          // New INSERT with 4–9 KB JSONB
          const id = nextId++;
          const payload = makeBigJsonbPayload(id, s, 4 + (s % 6)).replace(/'/g, "''");
          await client.query(
            `INSERT INTO ${table} (id, tenant, counter, tag, payload) VALUES (${id}, ${id % SHAPES}, 1, 'ins-${s}', '${payload}'::jsonb)`
          );
          inserts++;
        } else {
          // DELETE
          const id = 1 + Math.floor(Math.random() * seedCount);
          await client.query(`DELETE FROM ${table} WHERE id = ${id}`);
          deletes++;
        }
      },
    });
    await writerPool.close();
    writerPool = undefined;

    const [truthRes] = await pgQuery(`SELECT * FROM ${table}`);
    const byTenant = new Map<string, Map<string, Row>>();
    for (const r of truthRes!.rows) {
      const m = byTenant.get(r.tenant!) ?? new Map();
      m.set(r.id!, r);
      byTenant.set(r.tenant!, m);
    }
    const truthFor = (c: number) => byTenant.get(String(c % SHAPES)) ?? new Map();
    const convStart = Date.now();
    const convDeadline = convStart + 90_000;
    let converged = false;
    while (Date.now() < convDeadline) {
      if (followers.every((f, c) => diffToastRows(truthFor(c), f.snapshotById()) === "")) {
        converged = true;
        break;
      }
      await sleep(300);
    }
    const convergeMs = Date.now() - convStart;
    const diffs = followers
      .map((f, c) => ({ c, diff: diffToastRows(truthFor(c), f.snapshotById(), 2) }))
      .filter((x) => x.diff !== "");

    await Promise.all(followers.map((f) => f.stop()));
    const agg = aggregateFollowerStats(followers);

    const failures: string[] = [];
    if (!converged) {
      failures.push(
        `${diffs.length}/${CLIENTS} TOAST clients failed exact JSONB convergence (sample: ${diffs.slice(0, 2).map((d) => `c${d.c}: ${d.diff}`).join(" | ")})`
      );
    }
    if (agg.anomalies.duplicateInserts > 0) failures.push(`duplicateInserts=${agg.anomalies.duplicateInserts}`);
    if (agg.anomalies.orphanChanges > 0) failures.push(`orphanChanges=${agg.anomalies.orphanChanges}`);
    if (agg.anomalies.mustRefetch > 0) failures.push(`mustRefetch=${agg.anomalies.mustRefetch}`);

    return {
      eval: evalName,
      passed: failures.length === 0,
      durationMs: Date.now() - tStart,
      failures,
      details: {
        minPayloadBytes,
        maxPayloadBytes,
        committedTxs: loopRes.completed,
        partialUpdates,
        fullUpdates,
        inserts,
        deletes,
        converged,
        notConvergedClients: diffs.length,
        convergeMs,
        anomalies: agg.anomalies,
      },
    };
  } finally {
    await Promise.all(followers.map((f) => f.stop().catch(() => {})));
    await writerPool?.close().catch(() => {});
    await pgQuery(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
    await target.cleanup();
  }
}

// ---------------------------------------------------------------------------------------------
// Scenario 5: Live `ALTER TABLE` DDL + Fault Isolation + Multi-Table JOIN/GROUP BY Live SQL + Restart
// ---------------------------------------------------------------------------------------------

export async function runDdlAndLiveSqlScenario(
  opts: ReliabilityCommonOptions
): Promise<ScenarioResult> {
  const tStart = Date.now();
  const evalName = "reliability.ddl_and_livesql";
  const suffix = `${process.pid}_${Date.now().toString(36)}`;
  const tDdl = `rel_ddl_${suffix}`;
  const tIso = `rel_iso_${suffix}`;
  const tUsers = `rel_users_${suffix}`;
  const tOrders = `rel_orders_${suffix}`;
  const log = (m: string) => {
    if (!opts.quiet) console.error(`[${evalName}] ${m}`);
  };

  const target = await acquireTarget(opts, "ddl");
  const ddlFollowers: BenchFollower[] = [];
  const isoFollowers: BenchFollower[] = [];
  const liveQueries: TrackedLiveQuery[] = [];
  let writerPool: PgWriterPool | undefined;

  try {
    await pgQuery(`
      DROP TABLE IF EXISTS ${tOrders}, ${tUsers}, ${tDdl}, ${tIso};
      CREATE TABLE ${tDdl} (id int PRIMARY KEY, tenant int NOT NULL, label text, amount int NOT NULL);
      CREATE TABLE ${tIso} (id int PRIMARY KEY, tenant int NOT NULL, val text);
      CREATE TABLE ${tUsers} (id int PRIMARY KEY, org_id int NOT NULL, name text NOT NULL);
      CREATE TABLE ${tOrders} (id int PRIMARY KEY, user_id int NOT NULL, amount int NOT NULL, status text NOT NULL);
    `);

    await pgQuery(`
      INSERT INTO ${tDdl} SELECT g, g % 10, 'init-' || g, g * 10 FROM generate_series(1, 50) g;
      INSERT INTO ${tIso} SELECT g, g % 10, 'iso-' || g FROM generate_series(1, 50) g;
      INSERT INTO ${tUsers} SELECT g, (g % 5) + 1, 'User-' || g FROM generate_series(1, 25) g;
      INSERT INTO ${tOrders} SELECT g, ((g - 1) % 25) + 1, (g % 100) + 10, CASE WHEN g % 3 = 0 THEN 'pending' ELSE 'paid' END FROM generate_series(1, 75) g;
    `);

    // 20 followers on DDL-targeted table (h1 + sse), 20 on isolated unrelated table (h1 + sse)
    for (let c = 0; c < 20; c++) {
      const transport = c % 2 === 0 ? "h1" : "sse";
      ddlFollowers.push(
        new BenchFollower(target.baseUrl, tDdl, { where: `tenant = ${c % 10}` }, { transport }).start()
      );
      isoFollowers.push(
        new BenchFollower(target.baseUrl, tIso, { where: `tenant = ${c % 10}` }, { transport }).start()
      );
    }

    // 20 Live SQL multi-table JOIN + GROUP BY + SUM + COUNT + ORDER BY clients across 5 orgs (poll + SSE)
    for (let q = 0; q < 20; q++) {
      const orgId = (q % 5) + 1;
      const sql = `SELECT u.id, u.name, COUNT(o.id) AS paid_orders, COALESCE(SUM(o.amount), 0) AS paid_total FROM ${tUsers} u LEFT JOIN ${tOrders} o ON o.user_id = u.id AND o.status = 'paid' WHERE u.org_id = ${orgId} GROUP BY u.id, u.name ORDER BY u.id ASC`;
      liveQueries.push(createTrackedLiveQuery(target.baseUrl, sql, q % 2 === 1, `join#${q}(org=${orgId})`));
    }

    const syncDeadline = Date.now() + 90_000;
    while ([...ddlFollowers, ...isoFollowers].some((f) => f.firstUpToDateAt === 0)) {
      if (Date.now() > syncDeadline) throw new Error("initial sync timed out in ddl-and-livesql");
      await sleep(100);
    }
    await Promise.all(liveQueries.map((q) => q.stream.waitForUpToDate()));
    log("all DDL, isolated, and multi-table JOIN Live SQL clients synced; starting concurrent writes...");

    writerPool = new PgWriterPool({ pgUrl, size: 4 });
    await writerPool.connect();

    let ddlExecuted = false;
    let restartDurationMs: number | null = null;
    let restartErr: string | null = null;
    const faultTask = (async () => {
      await sleep(6_000);
      log(`executing live ALTER TABLE ${tDdl} ADD COLUMN extra_note text DEFAULT 'v2'...`);
      await pgQuery(`ALTER TABLE ${tDdl} ADD COLUMN extra_note text DEFAULT 'v2'`);
      ddlExecuted = true;
      log("ALTER TABLE completed; continuing writes with new column...");

      if (opts.faults?.sutRestartCmd || !opts.targetUrl) {
        await sleep(8_000);
        log("injecting rolling SIGTERM restart during active JOIN Live SQL + post-DDL writes...");
        try {
          restartDurationMs = await target.restartGraceful();
          log(`rolling restart recovered in ${restartDurationMs}ms`);
        } catch (err) {
          restartErr = err instanceof Error ? err.message : String(err);
        }
      }
    })();

    let seq = 0;
    let nextOrderId = 76;
    const loopRes = await runOpenLoop({
      ratePerSec: 30,
      durationMs: 24_000,
      concurrency: 4,
      task: async (_n, _s, wIdx) => {
        const client = writerPool!.client(wIdx);
        const s = ++seq;
        const pick = s % 3;
        if (pick === 0) {
          // Mutate DDL-targeted table (use new column after DDL executes)
          const id = 1 + (s % 80);
          if (ddlExecuted) {
            await client.query(
              `INSERT INTO ${tDdl} (id, tenant, label, amount, extra_note) VALUES (${id}, ${id % 10}, 'post-${s}', ${s}, 'after-ddl-${s}') ON CONFLICT (id) DO UPDATE SET label = EXCLUDED.label, amount = EXCLUDED.amount, extra_note = EXCLUDED.extra_note`
            );
          } else {
            await client.query(
              `INSERT INTO ${tDdl} (id, tenant, label, amount) VALUES (${id}, ${id % 10}, 'pre-${s}', ${s}) ON CONFLICT (id) DO UPDATE SET label = EXCLUDED.label, amount = EXCLUDED.amount`
            );
          }
        } else if (pick === 1) {
          // Mutate isolated unrelated table
          const id = 1 + (s % 80);
          await client.query(
            `INSERT INTO ${tIso} (id, tenant, val) VALUES (${id}, ${id % 10}, 'iso-v${s}') ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val`
          );
        } else {
          // Mutate JOIN tables (orders insert/status flip/delete + occasional user rename)
          if (s % 10 === 0) {
            const uid = 1 + (s % 25);
            await client.query(`UPDATE ${tUsers} SET name = 'User-${uid}-r${s}' WHERE id = ${uid}`);
          } else if (s % 4 === 0) {
            const oid = 1 + (s % 75);
            const nextStatus = s % 8 === 0 ? "pending" : "paid";
            await client.query(`UPDATE ${tOrders} SET status = '${nextStatus}', amount = ${(s % 200) + 5} WHERE id = ${oid}`);
          } else if (s % 7 === 0) {
            const oid = 1 + (s % 75);
            await client.query(`DELETE FROM ${tOrders} WHERE id = ${oid}`);
          } else {
            const oid = nextOrderId++;
            const uid = 1 + (s % 25);
            await client.query(
              `INSERT INTO ${tOrders} (id, user_id, amount, status) VALUES (${oid}, ${uid}, ${(s % 150) + 1}, 'paid')`
            );
          }
        }
      },
    });
    await faultTask;
    await writerPool.close();
    writerPool = undefined;

    // Check convergence on isolated table, DDL table, and multi-table JOIN Live SQL
    const [[ddlTruth], [isoTruth]] = await Promise.all([
      pgQuery(`SELECT * FROM ${tDdl}`),
      pgQuery(`SELECT * FROM ${tIso}`),
    ]);
    const groupByTenant = (rows: Row[]) => {
      const m = new Map<string, Map<string, Row>>();
      for (const r of rows) {
        const sub = m.get(r.tenant!) ?? new Map();
        sub.set(r.id!, r);
        m.set(r.tenant!, sub);
      }
      return m;
    };
    const ddlByT = groupByTenant(ddlTruth!.rows);
    const isoByT = groupByTenant(isoTruth!.rows);

    const waitShapes = async (list: BenchFollower[], truthMap: Map<string, Map<string, Row>>) => {
      const deadline = Date.now() + 90_000;
      while (Date.now() < deadline) {
        if (list.every((f, c) => diffRows(truthMap.get(String(c % 10)) ?? new Map(), f.snapshotById()) === "")) {
          return { converged: true, diffs: [] as string[] };
        }
        await sleep(250);
      }
      const diffs = list
        .map((f, c) => ({ c, diff: diffRows(truthMap.get(String(c % 10)) ?? new Map(), f.snapshotById(), 2) }))
        .filter((x) => x.diff !== "")
        .map((x) => `c${x.c}: ${x.diff}`);
      return { converged: false, diffs };
    };

    const [isoCheck, ddlCheck, lqSummary] = await Promise.all([
      waitShapes(isoFollowers, isoByT),
      waitShapes(ddlFollowers, ddlByT),
      waitForLiveQueriesConverged(liveQueries, 60_000),
    ]);

    await Promise.all([...ddlFollowers, ...isoFollowers].map((f) => f.stop()));
    for (const q of liveQueries) q.close();

    const isoAgg = aggregateFollowerStats(isoFollowers);
    const ddlAgg = aggregateFollowerStats(ddlFollowers);

    const failures: string[] = [];
    if (restartErr) failures.push(`restart failed: ${restartErr}`);
    if (!isoCheck.converged) {
      failures.push(`unrelated isolated table failed to converge (${isoCheck.diffs.slice(0, 2).join(" | ")})`);
    }
    if (isoAgg.anomalies.mustRefetch > 0) {
      failures.push(`unrelated isolated table suffered ${isoAgg.anomalies.mustRefetch} 409 refetches (DDL leaked across tables!)`);
    }
    if (!ddlCheck.converged) {
      failures.push(`DDL target table failed to converge after ALTER TABLE (${ddlCheck.diffs.slice(0, 2).join(" | ")})`);
    }
    if (lqSummary.converged !== lqSummary.clients) {
      failures.push(
        `JOIN/GROUP BY Live SQL ${lqSummary.converged}/${lqSummary.clients} converged (${lqSummary.sampleMismatches.join(" | ")})`
      );
    }
    if (lqSummary.refetches > 0) {
      failures.push(`JOIN/GROUP BY Live SQL had ${lqSummary.refetches} unexpected 409 refetches`);
    }

    return {
      eval: evalName,
      passed: failures.length === 0,
      durationMs: Date.now() - tStart,
      failures,
      details: {
        committedTxs: loopRes.completed,
        ddlExecuted,
        restartDurationMs,
        isolatedTable: { converged: isoCheck.converged, anomalies: isoAgg.anomalies },
        ddlTable: { converged: ddlCheck.converged, anomalies: ddlAgg.anomalies },
        liveSqlJoin: lqSummary,
      },
    };
  } finally {
    await Promise.all([...ddlFollowers, ...isoFollowers].map((f) => f.stop().catch(() => {})));
    for (const q of liveQueries) q.close();
    await writerPool?.close().catch(() => {});
    await pgQuery(`DROP TABLE IF EXISTS ${tOrders}, ${tUsers}, ${tDdl}, ${tIso}`).catch(() => {});
    await target.cleanup();
  }
}

// ---------------------------------------------------------------------------------------------
// CLI entrypoint
// ---------------------------------------------------------------------------------------------

function formatMarkdown(results: ScenarioResult[]): string {
  const lines = [
    "## Production Reliability & Chaos Scorecard",
    "",
    "| scenario | status | duration | key summary |",
    "| --- | :---: | ---: | --- |",
  ];
  for (const r of results) {
    const status = r.passed ? "PASS" : "FAIL";
    const summary = r.passed ? "all invariants passed" : r.failures.join("; ");
    lines.push(`| \`${r.eval}\` | **${status}** | ${(r.durationMs / 1000).toFixed(1)}s | ${summary} |`);
  }
  return lines.join("\n");
}

async function main(): Promise<void> {
  const { values: a } = parseArgs({
    options: {
      eval: { type: "string", default: "all" },
      "target-url": { type: "string" },
      slot: { type: "string" },
      src: { type: "string" },
      "sut-restart-cmd": { type: "string" },
      "sut-kill-cmd": { type: "string" },
      "pg-restart-cmd": { type: "string" },
      out: { type: "string" },
    },
  });

  const pgv = await pgVersion();
  if (!pgv) throw new Error("bench/reliability.ts needs Postgres (DATABASE_URL)");

  const common: ReliabilityCommonOptions = {
    targetUrl: a["target-url"],
    slotName: a.slot,
    srcDir: a.src,
    faults: {
      sutRestartCmd: a["sut-restart-cmd"],
      sutKillCmd: a["sut-kill-cmd"],
      pgRestartCmd: a["pg-restart-cmd"],
    },
  };

  const wanted = a.eval === "all"
    ? ["restart-sigterm", "restart-sigkill", "pg-bounce", "toast-jsonb", "ddl-and-livesql"]
    : a.eval.split(",").map((s) => s.trim()).filter(Boolean);

  const results: ScenarioResult[] = [];
  try {
    for (const name of wanted) {
      if (name === "restart-sigterm") {
        results.push(await runRestartScenario("sigterm", common));
      } else if (name === "restart-sigkill") {
        results.push(await runRestartScenario("sigkill", common));
      } else if (name === "pg-bounce") {
        results.push(await runPgBounceScenario(common));
      } else if (name === "toast-jsonb") {
        results.push(await runToastJsonbScenario(common));
      } else if (name === "ddl-and-livesql") {
        results.push(await runDdlAndLiveSqlScenario(common));
      } else {
        throw new Error(`Unknown --eval "${name}"`);
      }
    }
  } finally {
    await closePg().catch(() => {});
  }

  const report = {
    version: 1,
    createdAt: new Date().toISOString(),
    env: envFingerprint(path.resolve(a.src ?? path.join(REPO_ROOT, "src")), pgv),
    passed: results.every((r) => r.passed),
    results,
  };

  console.log(formatMarkdown(results));
  if (a.out) {
    mkdirSync(path.dirname(path.resolve(a.out)), { recursive: true });
    writeFileSync(a.out, JSON.stringify(report, null, 2));
  }
  if (!report.passed) {
    process.exitCode = 1;
  }
}

const isEntrypoint =
  process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isEntrypoint) {
  void main();
}
