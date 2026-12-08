/**
 * Load and soak test: many shapes, many live clients, sustained write rate, real server process.
 *
 *   npm run load                                   # 60s: 200 shapes, 400 clients, 100 tx/s
 *   npm run load -- --duration 1800 --check        # 30-minute soak, fail on leaks / errors
 *   npm run load -- --shapes 2000 --clients 1000 --rate 300 --rows-per-tx 5
 *   npm run load -- --out bench-results/load.json  # JSON report (comparable across runs)
 *
 * Clients follow `WHERE tenant = k` shapes (several clients share each shape, like real apps)
 * with initial sync then live long-polls. A writer commits `--rate` transactions per second
 * of `--rows-per-tx` upserts/deletes to random tenants, stamping each row with its send time.
 *
 * Reports delivery latency percentiles, delivered changes/s, server RSS over time and its
 * growth rate in the second half (leak signal), protocol anomalies, and whether every client
 * converged to exactly what Postgres holds. With --check, exits 1 on: non-convergence, any
 * duplicate/orphan/refetch anomaly, p99 latency over --max-p99-ms, or RSS growth over
 * --max-rss-growth-mb-per-min.
 */

import { writeFileSync, mkdirSync } from "node:fs";
import path from "node:path";
import { parseArgs } from "node:util";
import { ShapeFollower, diffRows } from "../test/fault/harness.ts";
import { REPO_ROOT, envFingerprint, percentile } from "./lib.ts";
import { closePg, pgQuery, pgVersion, spawnServer, type BenchServer } from "./pg-support.ts";

const { values: a } = parseArgs({
  options: {
    shapes: { type: "string", default: "200" },
    clients: { type: "string", default: "400" },
    rate: { type: "string", default: "100" },
    "rows-per-tx": { type: "string", default: "3" },
    "seed-rows": { type: "string", default: "20000" },
    duration: { type: "string", default: "60" },
    src: { type: "string" },
    out: { type: "string" },
    check: { type: "boolean", default: false },
    "max-p99-ms": { type: "string", default: "2000" },
    "max-rss-growth-mb-per-min": { type: "string", default: "10" },
  },
});

const SHAPES = Number(a.shapes);
const CLIENTS = Number(a.clients);
const RATE = Number(a.rate);
const ROWS_PER_TX = Number(a["rows-per-tx"]);
const SEED_ROWS = Number(a["seed-rows"]);
const DURATION_S = Number(a.duration);
const srcDir = path.resolve(a.src ?? path.join(REPO_ROOT, "src"));
const table = `load_${process.pid}`;
const idSpace = SEED_ROWS * 2;

const log = (msg: string) => console.error(`[load ${new Date().toISOString().slice(11, 19)}] ${msg}`);

function slopePerMin(points: { t: number; v: number }[]): number {
  if (points.length < 3) return 0;
  const n = points.length;
  const mt = points.reduce((s, p) => s + p.t, 0) / n;
  const mv = points.reduce((s, p) => s + p.v, 0) / n;
  let num = 0;
  let den = 0;
  for (const p of points) {
    num += (p.t - mt) * (p.v - mv);
    den += (p.t - mt) ** 2;
  }
  return den === 0 ? 0 : (num / den) * 60_000; // per minute (t in ms)
}

const pgv = await pgVersion();
if (!pgv) throw new Error("load test needs Postgres (DATABASE_URL / npm run test:setup)");

// Everything the report needs lives outside the `try`, so cleanup can run in `finally`
// when the workload fails (sync timeout, a database error) as well as when it succeeds.
const latencies: number[] = [];
const followers: ShapeFollower[] = [];
const timeline: { t: number; rssMb: number; anonRssMb: number; delivered: number; committed: number }[] = [];
let delivered = 0;
let committed = 0;
let writeErrors = 0;
let initialSyncMs = 0;
let writeSeconds = 0;
let converged = false;
let convergeMs = 0;
let notConverged: { c: number; diff: string }[] = [];
let finalRssMb = NaN;
let server: BenchServer | undefined;
let writerPg: { close(): Promise<void>; query(sql: string): Promise<unknown>; connect(): Promise<void> } | undefined;

try {
  await pgQuery(
    `DROP TABLE IF EXISTS ${table}; CREATE TABLE ${table} (id int PRIMARY KEY, tenant int NOT NULL, val text, sent_ms float8, n int)`
  );
  await pgQuery(
    `INSERT INTO ${table} SELECT g, g % ${SHAPES}, md5(g::text), 0, 0 FROM generate_series(1, ${SEED_ROWS}) g`
  );
  log(`seeded ${SEED_ROWS} rows; starting server from ${srcDir}`);
  server = await spawnServer(srcDir);

  const tStartSync = performance.now();
  for (let c = 0; c < CLIENTS; c++) {
    const tenant = c % SHAPES;
    followers.push(
      new ShapeFollower(server.url, table, { where: `tenant = ${tenant}` }, {
        onChange: (op, row, at) => {
          delivered++;
          const sent = Number(row.sent_ms);
          if (op !== "delete" && sent > 0) latencies.push(at - sent);
        },
      }).start()
    );
  }
  const deadlineSync = Date.now() + 120_000;
  while (followers.some((f) => f.lastUpToDateAt === 0)) {
    if (Date.now() > deadlineSync) throw new Error("initial sync of all clients took > 120s");
    await new Promise((r) => setTimeout(r, 100));
  }
  initialSyncMs = performance.now() - tStartSync;
  log(`${CLIENTS} clients on ${SHAPES} shapes synced in ${initialSyncMs.toFixed(0)}ms; writing ${RATE} tx/s for ${DURATION_S}s`);

  // --- writer (rate-controlled) + sampler -----------------------------------------------------
  const { PostgresWireClient } = await import("../src/pg/wire.ts");
  const { pgUrl } = await import("./pg-support.ts");
  writerPg = PostgresWireClient.fromUrl(pgUrl, false);
  await writerPg.connect();
  let seq = 0;
  const t0 = Date.now();
  const endAt = t0 + DURATION_S * 1000;
  let lastSample = 0;
  const intervalMs = 1000 / RATE;
  let nextAt = t0;
  while (Date.now() < endAt) {
    const stmts: string[] = [];
    for (let k = 0; k < ROWS_PER_TX; k++) {
      const id = 1 + Math.floor(Math.random() * idSpace);
      const tenant = Math.floor(Math.random() * SHAPES);
      seq++;
      stmts.push(
        Math.random() < 0.9
          ? `INSERT INTO ${table} (id, tenant, val, sent_ms, n) VALUES (${id}, ${tenant}, 'v${seq}', ${Date.now()}, ${seq}) ON CONFLICT (id) DO UPDATE SET tenant = EXCLUDED.tenant, val = EXCLUDED.val, sent_ms = EXCLUDED.sent_ms, n = EXCLUDED.n`
          : `DELETE FROM ${table} WHERE id = ${id}`
      );
    }
    try {
      await writerPg.query(`BEGIN; ${stmts.join("; ")}; COMMIT`);
      committed++;
    } catch {
      writeErrors++;
      await writerPg.query("ROLLBACK").catch(() => {});
    }
    const now = Date.now();
    if (now - lastSample >= 1000) {
      lastSample = now;
      timeline.push({
        t: now - t0,
        rssMb: (await server.rssKb()) / 1024,
        anonRssMb: (await server.anonRssKb()) / 1024,
        delivered,
        committed,
      });
      if (timeline.length % 10 === 0) {
        const last = timeline[timeline.length - 1]!;
        log(`t=${(last.t / 1000).toFixed(0)}s committed=${committed} delivered=${delivered} rss=${last.rssMb.toFixed(0)}MB anon=${last.anonRssMb.toFixed(0)}MB p99=${percentile(latencies.slice(-5000), 99)}ms`);
      }
    }
    nextAt += intervalMs;
    const wait = nextAt - Date.now();
    if (wait > 0) await new Promise((r) => setTimeout(r, wait));
  }
  writeSeconds = (Date.now() - t0) / 1000;
  await writerPg.close();
  writerPg = undefined;

  // --- convergence ----------------------------------------------------------------------------
  log("writer stopped; waiting for every client to converge to Postgres");
  const [truthRes] = await pgQuery(`SELECT * FROM ${table}`);
  const byTenant = new Map<string, Map<string, Record<string, string | null>>>();
  for (const r of truthRes!.rows) {
    const m = byTenant.get(r.tenant!) ?? new Map();
    m.set(r.id!, r);
    byTenant.set(r.tenant!, m);
  }
  const truthFor = (c: number) => byTenant.get(String(c % SHAPES)) ?? new Map();
  const convergeDeadline = Date.now() + 60_000;
  while (Date.now() < convergeDeadline) {
    if (followers.every((f, c) => diffRows(truthFor(c), f.snapshotById()) === "")) {
      converged = true;
      break;
    }
    await new Promise((r) => setTimeout(r, 250));
  }
  convergeMs = 60_000 - (convergeDeadline - Date.now());
  notConverged = followers
    .map((f, c) => ({ c, diff: diffRows(truthFor(c), f.snapshotById(), 2) }))
    .filter((x) => x.diff !== "");


  await Promise.all(followers.map((f) => f.stop()));
  finalRssMb = (await server.rssKb()) / 1024;
} finally {
  // Stops the child server (which also drops its replication slot and publication and
  // removes its SQLite directory) and drops the test table, on failure too.
  await Promise.all(followers.map((f) => f.stop().catch(() => {})));
  await writerPg?.close().catch(() => {});
  await server?.stop().catch(() => {});
  await pgQuery(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
  await closePg().catch(() => {});
}

// --- report ---------------------------------------------------------------------------------
const anomalies = followers.reduce(
  (acc, f) => {
    acc.duplicateInserts += f.stats.duplicateInserts;
    acc.orphanChanges += f.stats.orphanChanges;
    acc.mustRefetch += f.stats.mustRefetch;
    acc.networkErrors += f.stats.networkErrors;
    for (const [k, v] of Object.entries(f.stats.httpErrors)) acc.httpErrors[k] = (acc.httpErrors[k] ?? 0) + v;
    return acc;
  },
  { duplicateInserts: 0, orphanChanges: 0, mustRefetch: 0, networkErrors: 0, httpErrors: {} as Record<string, number> }
);
const secondHalfPts = timeline.filter((p) => p.t >= (DURATION_S * 1000) / 2);
const secondHalf = secondHalfPts.map((p) => ({ t: p.t, v: p.rssMb }));
const secondHalfAnon = secondHalfPts.map((p) => ({ t: p.t, v: p.anonRssMb }));
const anonAvailable = secondHalfAnon.every((p) => Number.isFinite(p.v));
const report = {
  version: 1,
  createdAt: new Date().toISOString(),
  env: envFingerprint(srcDir, pgv),
  config: { shapes: SHAPES, clients: CLIENTS, rate: RATE, rowsPerTx: ROWS_PER_TX, seedRows: SEED_ROWS, durationS: DURATION_S },
  results: {
    initialSyncMs,
    achievedTxPerSec: committed / writeSeconds,
    writeErrors,
    deliveredChangesPerSec: delivered / writeSeconds,
    latencyMs: {
      p50: percentile(latencies, 50),
      p95: percentile(latencies, 95),
      p99: percentile(latencies, 99),
      max: latencies.reduce((m, x) => Math.max(m, x), 0),
      samples: latencies.length,
    },
    rssMb: {
      start: timeline[0]?.rssMb ?? NaN,
      peak: timeline.reduce((m, p) => Math.max(m, p.rssMb), 0),
      end: finalRssMb,
      growthMbPerMinSecondHalf: slopePerMin(secondHalf),
      /** anonymous memory only (Linux); excludes SQLite mmap, so this is the leak signal */
      anonEnd: timeline[timeline.length - 1]?.anonRssMb ?? NaN,
      anonGrowthMbPerMinSecondHalf: anonAvailable ? slopePerMin(secondHalfAnon) : NaN,
    },
    converged,
    convergeMs,
    notConvergedClients: notConverged.length,
    anomalies,
  },
  timeline,
};

const r = report.results;
console.log(
  [
    `## Load test: ${SHAPES} shapes, ${CLIENTS} clients, ${RATE} tx/s × ${ROWS_PER_TX} rows, ${DURATION_S}s`,
    "",
    `| metric | value |`,
    `| --- | ---: |`,
    `| initial sync of all clients | ${r.initialSyncMs.toFixed(0)} ms |`,
    `| achieved write rate | ${r.achievedTxPerSec.toFixed(1)} tx/s (${r.writeErrors} errors) |`,
    `| delivered changes | ${r.deliveredChangesPerSec.toFixed(0)} /s |`,
    `| latency p50 / p95 / p99 / max | ${r.latencyMs.p50} / ${r.latencyMs.p95} / ${r.latencyMs.p99} / ${r.latencyMs.max} ms |`,
    `| server RSS start / peak / end | ${r.rssMb.start.toFixed(0)} / ${r.rssMb.peak.toFixed(0)} / ${r.rssMb.end.toFixed(0)} MB |`,
    `| RSS growth, 2nd half (total / anon) | ${r.rssMb.growthMbPerMinSecondHalf.toFixed(2)} / ${r.rssMb.anonGrowthMbPerMinSecondHalf.toFixed(2)} MB/min |`,
    `| converged | ${r.converged ? `yes, ${r.convergeMs.toFixed(0)} ms after writes stopped` : `NO (${r.notConvergedClients} clients)`} |`,
    `| anomalies | dup=${r.anomalies.duplicateInserts} orphan=${r.anomalies.orphanChanges} refetch=${r.anomalies.mustRefetch} net=${r.anomalies.networkErrors} http=${JSON.stringify(r.anomalies.httpErrors)} |`,
  ].join("\n")
);
if (notConverged.length) console.log(`\nfirst divergent clients:\n${notConverged.slice(0, 3).map((x) => `client ${x.c}: ${x.diff}`).join("\n")}`);
if (a.out) {
  mkdirSync(path.dirname(path.resolve(a.out)), { recursive: true });
  writeFileSync(a.out, JSON.stringify(report, null, 2));
}

if (a.check) {
  const failures: string[] = [];
  // The workload itself must have happened, or "converged" proves nothing.
  if (r.writeErrors > 0) failures.push(`${r.writeErrors} writer transactions failed`);
  if (r.achievedTxPerSec < RATE * 0.5) failures.push(`writer reached only ${r.achievedTxPerSec.toFixed(1)} of ${RATE} tx/s`);
  if (r.latencyMs.samples === 0 || !Number.isFinite(r.latencyMs.p99)) failures.push("no live changes were delivered to clients");
  if (!r.converged) failures.push(`${r.notConvergedClients} clients did not converge`);
  if (r.anomalies.duplicateInserts || r.anomalies.orphanChanges || r.anomalies.mustRefetch)
    failures.push(`protocol anomalies ${JSON.stringify(r.anomalies)}`);
  if (r.latencyMs.p99 > Number(a["max-p99-ms"])) failures.push(`p99 ${r.latencyMs.p99}ms > ${a["max-p99-ms"]}ms`);
  // Judge leaks on anonymous memory where available: total RSS also counts SQLite's mmap of a
  // database file that legitimately grows with the shape logs.
  const growth = Number.isFinite(r.rssMb.anonGrowthMbPerMinSecondHalf)
    ? r.rssMb.anonGrowthMbPerMinSecondHalf
    : r.rssMb.growthMbPerMinSecondHalf;
  if (DURATION_S >= 120 && growth > Number(a["max-rss-growth-mb-per-min"]))
    failures.push(`memory growing ${growth.toFixed(1)} MB/min in the second half (leak?)`);
  if (failures.length) {
    console.error(`\nLOAD CHECK FAILED:\n- ${failures.join("\n- ")}`);
    process.exit(1);
  }
  console.error("\nload check passed");
}
