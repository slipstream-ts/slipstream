/**
 * Chaos soak: many shapes and clients, a steady writer, and a random fault every few seconds,
 * for as long as you like. Run it directly (it is not part of `npm run test:fault`):
 *
 *   node test/fault/chaos-soak.ts --duration 600
 *   node test/fault/chaos-soak.ts --duration 600 --strict-ops --env ELECTRIC_AUTO_COMPACT_THRESHOLD=0
 *   node test/fault/chaos-soak.ts --duration 1800 --seed 7 --faults kill,term,walsender,sever,refuse,stop
 *   node test/fault/chaos-soak.ts --fresh-shapes 10 --subquery --allow-refetch
 *   node test/fault/chaos-soak.ts --env ELECTRIC_HTTP2=false --out /tmp/chaos.json
 *   node test/fault/chaos-soak.ts --repo ../other-checkout   # same test, another revision's server
 *   node test/fault/chaos-soak.ts --subquery --trace /tmp/trace.log   # every message the subquery clients got
 *
 * Shapes: one per tenant (`tenant = k`), the whole table, an IN list, a LIKE, and (with
 * --subquery) `tenant IN (SELECT id FROM <tenants> WHERE active)` while the writer flips `active`.
 * With --fresh-shapes N, N more clients each follow a shape nobody asked for before, and one is
 * replaced about every second, so new shapes are snapshotted while writes and faults go on.
 * Clients come and go: every checkpoint a few followers are replaced by fresh ones that start
 * from offset -1, so initial syncs overlap with writes and faults.
 *
 * Every --checkpoint seconds the writer pauses and every follower must match Postgres exactly
 * within --converge-timeout seconds. Exit code 1 when a checkpoint fails or any follower saw an
 * offset that did not move forward (a replayed commit), a handle that changed without a 409, or
 * (unless --allow-refetch) a must-refetch.
 *
 * Duplicate inserts and updates/deletes for unknown rows are reported but only fail the run with
 * --strict-ops: log compaction produces both for clients that read compacted history (a new
 * client gets the tombstone of a row it never saw; a lagging client gets one merged insert for a
 * row it holds). Subquery shapes produce both by design as well (tags decide membership there).
 * Use --strict-ops together with --env ELECTRIC_AUTO_COMPACT_THRESHOLD=0 and without --subquery.
 *
 * With ELECTRIC_MAX_SHAPES / ELECTRIC_SHAPE_TTL_SECONDS in --env, or with --subquery (a server
 * killed between a commit and the move-in it causes makes that shape's clients refetch), add
 * --allow-refetch.
 */

import { mkdtempSync, rmSync, writeFileSync, appendFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { parseArgs } from "node:util";
import { LIVE_PG_URL } from "../live-pg.ts";
import { PostgresWireClient } from "../../src/pg/wire.ts";
import {
  ChaosProxy,
  ChildServer,
  ShapeFollower,
  type Msg,
  diffRows,
  dropSlotAndPublication,
  freePort,
  pgConnect,
  sleep,
} from "./harness.ts";

const { values: a } = parseArgs({
  options: {
    duration: { type: "string", default: "300" },
    tenants: { type: "string", default: "40" },
    clients: { type: "string", default: "120" },
    rate: { type: "string", default: "60" },
    "seed-rows": { type: "string", default: "4000" },
    checkpoint: { type: "string", default: "45" },
    "converge-timeout": { type: "string", default: "45" },
    "fault-every": { type: "string", default: "6" },
    faults: { type: "string", default: "kill,term,walsender,sever,refuse,stop" },
    seed: { type: "string" },
    subquery: { type: "boolean", default: false },
    "allow-refetch": { type: "boolean", default: false },
    "strict-ops": { type: "boolean", default: false },
    "fresh-shapes": { type: "string", default: "0" },
    repo: { type: "string" },
    trace: { type: "string" },
    "trace-shape": { type: "string", default: "subquery" },
    env: { type: "string", multiple: true, default: [] },
    out: { type: "string" },
    "child-log": { type: "string" },
  },
});

const DURATION_S = Number(a.duration);
const TENANTS = Number(a.tenants);
const CLIENTS = Number(a.clients);
const RATE = Number(a.rate);
const SEED_ROWS = Number(a["seed-rows"]);
const CHECKPOINT_S = Number(a.checkpoint);
const CONVERGE_MS = Number(a["converge-timeout"]) * 1000;
const FAULT_EVERY_S = Number(a["fault-every"]);
const FAULTS = a.faults!.split(",").filter(Boolean);
const FRESH_SHAPES = Number(a["fresh-shapes"]);
const SEED = Number(a.seed ?? Date.now() % 1_000_000);
const extraEnv = Object.fromEntries((a.env ?? []).map((kv) => kv.split(/=(.*)/s).slice(0, 2) as [string, string]));

// Small deterministic PRNG so a failing run can be replayed (timing still varies).
let prngState = SEED >>> 0 || 1;
const rnd = () => {
  prngState ^= prngState << 13;
  prngState >>>= 0;
  prngState ^= prngState >>> 17;
  prngState ^= prngState << 5;
  prngState >>>= 0;
  return prngState / 0x1_0000_0000;
};
const pick = <T>(xs: T[]): T => xs[Math.floor(rnd() * xs.length)]!;

const log = (msg: string) => console.error(`[chaos ${new Date().toISOString().slice(11, 19)}] ${msg}`);

type Row = Record<string, string | null>;
const tag = `${Date.now().toString(36)}${process.pid}`;
const table = `chaos_${tag}`;
const tenantsTable = `chaos_tenants_${tag}`;
const slot = `chaos_slot_${tag}`;
const pub = `chaos_pub_${tag}`;
const idSpace = SEED_ROWS * 2;

interface ShapeDef {
  name: string;
  params: Record<string, string>;
  /** filter applied to Postgres rows to get the expected contents */
  truth: (row: Row, activeTenants: Set<string>) => boolean;
}

const shapeDefs: ShapeDef[] = [];
for (let k = 0; k < TENANTS; k++) {
  shapeDefs.push({ name: `tenant=${k}`, params: { where: `tenant = ${k}` }, truth: (r) => r.tenant === String(k) });
}
shapeDefs.push({ name: "all", params: {}, truth: () => true });
shapeDefs.push({
  name: "in-list",
  params: { where: "tenant IN (0, 2, 5)" },
  truth: (r) => r.tenant === "0" || r.tenant === "2" || r.tenant === "5",
});
shapeDefs.push({ name: "like", params: { where: "val LIKE 'v1%'" }, truth: (r) => (r.val ?? "").startsWith("v1") });
shapeDefs.push({ name: "n-range", params: { where: "n > 1000 AND n <= 50000" }, truth: (r) => Number(r.n) > 1000 && Number(r.n) <= 50000 });
if (a.subquery) {
  shapeDefs.push({
    name: "subquery",
    params: { where: `tenant IN (SELECT id FROM ${tenantsTable} WHERE active)` },
    truth: (r, active) => active.has(r.tenant ?? ""),
  });
}

interface Client {
  def: ShapeDef;
  follower: ShapeFollower;
  startedAt: number;
}

const dir = mkdtempSync(path.join(tmpdir(), "electric-chaos-"));
const proxy = ChaosProxy.forUrl(LIVE_PG_URL);
let admin: PostgresWireClient | undefined;
let writerPg: PostgresWireClient | undefined;
let server: ChildServer | undefined;
const clients: Client[] = [];
const retired: { def: string; stats: ShapeFollower["stats"] }[] = [];
const httpErrorSamples: Record<string, string> = {};
const noteHttpError = (def: string, f: ShapeFollower) => {
  const e = f.lastHttpError;
  if (e && !httpErrorSamples[e.status]) httpErrorSamples[e.status] = `${def} ${e.url}: ${e.body}`;
};
const faultCounts: Record<string, number> = {};
const checkpoints: { t: number; ok: boolean; convergeMs: number; committed: number; failures: string[] }[] = [];
let committed = 0;
let writeErrors = 0;
let writerPaused = false;
let writerStopped = false;
let faultsStopped = false;
let serverDown = false;
let failed = false;

if (a["child-log"]) process.env.FAULT_CHILD_LOG = a["child-log"];

let traceCounter = 0;
const anomalyLog: string[] = [];
const anomalyKinds: Record<string, number> = {};
let lastFault = "none";
let lastFaultAt = 0;

function newClient(def: ShapeDef): Client {
  const s = server!;
  const startedAt = Date.now();
  const traceId = a.trace && def.name.startsWith(a["trace-shape"]!) ? ++traceCounter : 0;
  const follower = new ShapeFollower(() => s.url, table, def.params, {
    ...(traceId
      ? {
          onMessage: (msg: Msg, requestOffset: string) =>
            appendFileSync(a.trace!, `${Date.now()} c${traceId} ${def.name} req=${requestOffset} ${JSON.stringify(msg)}\n`),
        }
      : {}),
    onAnomaly: (kind, msg, at) => {
      const bucket = `${kind} ${at.live ? "live" : at.requestOffset === "-1" ? "initial" : "catch-up"}`;
      anomalyKinds[bucket] = (anomalyKinds[bucket] ?? 0) + 1;
      if (anomalyLog.length < 12 || (kind === "offset-regression" && anomalyLog.length < 40)) {
        anomalyLog.push(
          `${kind} shape=${def.name} handle=${follower.handle} requestOffset=${at.requestOffset} responseOffset=${at.offset} live=${at.live} ` +
            `clientAge=${Date.now() - startedAt}ms lastFault=${lastFault} ${lastFaultAt ? Date.now() - lastFaultAt : -1}ms ago msg=${JSON.stringify(msg).slice(0, 300)}`
        );
      }
    },
  }).start();
  return { def, follower, startedAt };
}

async function writerLoop(): Promise<void> {
  let seq = 0;
  const intervalMs = 1000 / RATE;
  let nextAt = Date.now();
  while (!writerStopped) {
    if (writerPaused) {
      await sleep(20);
      nextAt = Date.now();
      continue;
    }
    const stmts: string[] = [];
    const r0 = rnd();
    // mostly small transactions; sometimes a big one, sometimes a bulk UPDATE or DELETE
    const nOps = r0 < 0.9 ? 1 + Math.floor(rnd() * 4) : r0 < 0.97 ? 50 + Math.floor(rnd() * 200) : 0;
    for (let k = 0; k < nOps; k++) {
      const id = 1 + Math.floor(rnd() * idSpace);
      const tenant = Math.floor(rnd() * TENANTS);
      seq++;
      const r = rnd();
      if (r < 0.55) {
        stmts.push(
          `INSERT INTO ${table} (id, tenant, val, n) VALUES (${id}, ${tenant}, 'v${seq}', ${seq}) ON CONFLICT (id) DO UPDATE SET tenant = EXCLUDED.tenant, val = EXCLUDED.val, n = EXCLUDED.n`
        );
      } else if (r < 0.75) {
        stmts.push(`UPDATE ${table} SET val = 'v${seq}', n = ${seq} WHERE id = ${id}`); // stays in its shape
      } else if (r < 0.85) {
        stmts.push(`UPDATE ${table} SET tenant = ${tenant} WHERE id = ${id}`); // moves between shapes
      } else {
        stmts.push(`DELETE FROM ${table} WHERE id = ${id}`);
      }
    }
    if (nOps === 0) {
      const lo = 1 + Math.floor(rnd() * idSpace);
      seq++;
      stmts.push(
        rnd() < 0.7
          ? `UPDATE ${table} SET n = ${seq}, tenant = (tenant + 1) % ${TENANTS} WHERE id BETWEEN ${lo} AND ${lo + 300}`
          : `DELETE FROM ${table} WHERE id BETWEEN ${lo} AND ${lo + 100}`
      );
    }
    if (a.subquery && rnd() < 0.02) {
      stmts.push(`UPDATE ${tenantsTable} SET active = NOT active WHERE id = ${Math.floor(rnd() * TENANTS)}`);
    }
    try {
      await writerPg!.query(`BEGIN; ${stmts.join("; ")}; COMMIT`);
      committed++;
    } catch {
      writeErrors++;
      await writerPg!.query("ROLLBACK").catch(() => {});
    }
    nextAt += intervalMs;
    const wait = nextAt - Date.now();
    if (wait > 0) await sleep(wait);
    else if (wait < -1000) nextAt = Date.now();
  }
}

async function injectFault(kind: string): Promise<void> {
  const s = server!;
  faultCounts[kind] = (faultCounts[kind] ?? 0) + 1;
  lastFault = kind;
  lastFaultAt = Date.now();
  switch (kind) {
    case "kill": // power cut / OOM kill
    case "term": {
      // graceful deploy
      serverDown = true;
      await s.kill(kind === "kill" ? "SIGKILL" : "SIGTERM");
      await sleep(rnd() * 800);
      await s.start();
      serverDown = false;
      break;
    }
    case "walsender": {
      await admin!
        .query(`SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = '${slot}' AND active_pid IS NOT NULL`)
        .catch(() => {});
      break;
    }
    case "sever": // every Postgres connection of the server is reset
      proxy.severAll();
      break;
    case "refuse": {
      // Postgres unreachable for a while
      proxy.setRefusing(true);
      proxy.severAll();
      await sleep(500 + rnd() * 2500);
      proxy.setRefusing(false);
      break;
    }
    case "stop": {
      // the process is frozen (VM pause, long GC, CPU starvation), then continues
      s.proc?.kill("SIGSTOP");
      await sleep(1000 + rnd() * 4000);
      s.proc?.kill("SIGCONT");
      break;
    }
    default:
      throw new Error(`unknown fault "${kind}"`);
  }
}

async function faultLoop(): Promise<void> {
  if (FAULTS.length === 0 || FAULTS[0] === "none") return;
  while (!faultsStopped) {
    const waitUntilMs = Date.now() + FAULT_EVERY_S * 1000 * (0.4 + rnd() * 1.2);
    while (!faultsStopped && Date.now() < waitUntilMs) await sleep(100);
    if (faultsStopped || writerPaused) continue;
    const kind = pick(FAULTS);
    try {
      await injectFault(kind);
    } catch (err) {
      log(`fault ${kind} failed: ${(err as Error).message.slice(0, 2000)}`);
      failed = true;
      serverDown = false;
      faultsStopped = true;
      writerStopped = true;
    }
  }
}

/**
 * Keeps FRESH_SHAPES clients on shapes nobody has asked for before, replacing the oldest one
 * about every second, so initial snapshots keep racing the writer and the faults.
 */
let freshCounter = 0;
const freshClients: Client[] = [];
async function freshShapeLoop(): Promise<void> {
  if (FRESH_SHAPES <= 0) return;
  while (!faultsStopped) {
    await sleep(300 + rnd() * 1400);
    if (faultsStopped || writerPaused) continue;
    const k = Math.floor(rnd() * TENANTS);
    const def: ShapeDef = {
      name: `fresh#${++freshCounter} tenant=${k}`,
      params: { where: `tenant = ${k} AND id > ${-freshCounter}` },
      truth: (r) => r.tenant === String(k),
    };
    const c = newClient(def);
    freshClients.push(c);
    clients.push(c);
    if (freshClients.length > FRESH_SHAPES) {
      const old = freshClients.shift()!;
      const idx = clients.indexOf(old);
      if (idx >= 0) clients.splice(idx, 1);
      retired.push({ def: old.def.name, stats: old.follower.stats });
      noteHttpError(old.def.name, old.follower);
      void old.follower.stop();
    }
  }
}

async function truthByShape(): Promise<{ rows: Row[]; active: Set<string> }> {
  const res = await admin!.query(`SELECT id::text, tenant::text, val, n::text FROM ${table}`);
  let active = new Set<string>();
  if (a.subquery) {
    const t = await admin!.query(`SELECT id::text FROM ${tenantsTable} WHERE active`);
    active = new Set(t[0]!.rows.map((r) => r.id!));
  }
  return { rows: res[0]!.rows as Row[], active };
}

async function checkpoint(t0: number): Promise<void> {
  writerPaused = true;
  while (serverDown) await sleep(50); // let an in-flight restart finish
  await sleep(200);
  const { rows, active } = await truthByShape();
  const expected = new Map<ShapeDef, Map<string, Row>>();
  for (const def of new Set(clients.map((c) => c.def))) {
    const m = new Map<string, Row>();
    for (const r of rows) if (def.truth(r, active)) m.set(r.id!, r);
    expected.set(def, m);
  }
  const started = Date.now();
  const mismatch = () => clients.filter((c) => diffRows(expected.get(c.def)!, c.follower.snapshotById()) !== "");
  let bad = mismatch();
  while (bad.length > 0 && Date.now() - started < CONVERGE_MS) {
    await sleep(200);
    bad = mismatch();
  }
  const convergeMs = Date.now() - started;
  const failures = bad.slice(0, 8).map((c) => {
    const f = c.follower;
    return `${c.def.name} (handle ${f.handle}, offset ${f.offset}, age ${((Date.now() - c.startedAt) / 1000).toFixed(0)}s, stats ${JSON.stringify(f.stats)}, lastHttpError ${JSON.stringify(f.lastHttpError)}): ${diffRows(expected.get(c.def)!, f.snapshotById(), 3)}`;
  });
  const ok = bad.length === 0;
  checkpoints.push({ t: (Date.now() - t0) / 1000, ok, convergeMs, committed, failures });
  log(
    `checkpoint t=${((Date.now() - t0) / 1000).toFixed(0)}s committed=${committed} rows=${rows.length} ` +
      `${ok ? `converged in ${convergeMs}ms` : `NOT CONVERGED: ${bad.length}/${clients.length} clients`} faults=${JSON.stringify(faultCounts)}`
  );
  if (!ok) {
    failed = true;
    for (const f of failures) log(`  ${f}`);
    log(`server output tail:\n${server!.output.slice(-4000)}`);
  }
  // Client churn: replace ~10% of the followers with fresh ones (new initial syncs under load).
  const churn = Math.max(1, Math.floor(clients.length / 10));
  for (let i = 0; i < churn; i++) {
    const idx = Math.floor(rnd() * clients.length);
    const old = clients[idx]!;
    if (freshClients.includes(old)) continue;
    retired.push({ def: old.def.name, stats: old.follower.stats });
      noteHttpError(old.def.name, old.follower);
    void old.follower.stop();
    clients[idx] = newClient(pick(shapeDefs));
  }
  writerPaused = false;
}

function totals() {
  const all = [...retired.map((r) => r.stats), ...clients.map((c) => c.follower.stats)];
  const sum = { requests: 0, networkErrors: 0, mustRefetch: 0, duplicateInserts: 0, orphanChanges: 0, offsetRegressions: 0, silentHandleChanges: 0, httpErrors: {} as Record<string, number> };
  for (const s of all) {
    sum.requests += s.requests;
    sum.networkErrors += s.networkErrors;
    sum.mustRefetch += s.mustRefetch;
    sum.duplicateInserts += s.duplicateInserts;
    sum.orphanChanges += s.orphanChanges;
    sum.offsetRegressions += s.offsetRegressions;
    sum.silentHandleChanges += s.silentHandleChanges;
    for (const [k, v] of Object.entries(s.httpErrors)) sum.httpErrors[k] = (sum.httpErrors[k] ?? 0) + v;
  }
  return sum;
}

try {
  await proxy.start();
  admin = await pgConnect(LIVE_PG_URL);
  await admin.query(`CREATE TABLE ${table} (id int PRIMARY KEY, tenant int NOT NULL, val text, n int)`);
  await admin.query(`INSERT INTO ${table} SELECT g, g % ${TENANTS}, 'seed' || g, g FROM generate_series(1, ${SEED_ROWS}) g`);
  if (a.subquery) {
    await admin.query(`CREATE TABLE ${tenantsTable} (id int PRIMARY KEY, active boolean NOT NULL)`);
    await admin.query(`INSERT INTO ${tenantsTable} SELECT g, g % 2 = 0 FROM generate_series(0, ${TENANTS - 1}) g`);
  }
  server = new ChildServer({
    port: await freePort(),
    databaseUrl: proxy.wrapUrl(LIVE_PG_URL), // the server reaches Postgres only through the chaos proxy
    sqlitePath: path.join(dir, "shapes.sqlite"),
    slotName: slot,
    publicationName: pub,
    env: extraEnv,
    ...(a.repo ? { repoRoot: path.resolve(a.repo) } : {}),
  });
  await server.start();
  log(`seed=${SEED} table=${table} shapes=${shapeDefs.length} clients=${CLIENTS} rate=${RATE}/s faults=${FAULTS.join(",")} env=${JSON.stringify(extraEnv)}`);

  for (let c = 0; c < CLIENTS; c++) clients.push(newClient(shapeDefs[c % shapeDefs.length]!));
  const syncDeadline = Date.now() + 120_000;
  while (clients.some((c) => c.follower.lastUpToDateAt === 0)) {
    if (Date.now() > syncDeadline) throw new Error("initial sync of all clients took > 120s");
    await sleep(100);
  }
  log("all clients synced; starting writer and faults");

  writerPg = await pgConnect(LIVE_PG_URL);
  const t0 = Date.now();
  const writer = writerLoop();
  const faults = faultLoop();
  const fresh = freshShapeLoop();
  const endAt = t0 + DURATION_S * 1000;
  while (Date.now() < endAt && !failed) {
    await sleep(Math.min(CHECKPOINT_S * 1000, Math.max(1000, endAt - Date.now())));
    await checkpoint(t0);
  }
  faultsStopped = true;
  await faults;
  await fresh;
  if (!failed) await checkpoint(t0); // final check with no fault in flight
  writerStopped = true;
  await writer;
} catch (err) {
  failed = true;
  log(`fatal: ${(err as Error).stack ?? err}`);
  if (server) log(`server output tail:\n${server.output.slice(-4000)}`);
} finally {
  faultsStopped = true;
  writerStopped = true;
  await Promise.all(clients.map((c) => c.follower.stop().catch(() => {})));
  await writerPg?.close().catch(() => {});
  server?.proc?.kill("SIGCONT");
  await server?.kill("SIGKILL").catch(() => {});
  if (admin) {
    await dropSlotAndPublication(admin, slot, pub);
    await admin.query(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
    await admin.query(`DROP TABLE IF EXISTS ${tenantsTable}`).catch(() => {});
    await admin.close().catch(() => {});
  }
  await proxy.stop().catch(() => {});
  rmSync(dir, { recursive: true, force: true });
}

for (const c of clients) noteHttpError(c.def.name, c.follower);
const refetchesByShapeKind: Record<string, number> = {};
for (const { def, stats } of [...retired, ...clients.map((c) => ({ def: c.def.name, stats: c.follower.stats }))]) {
  if (stats.mustRefetch === 0) continue;
  const kind = def.replace(/[#=].*$/, "");
  refetchesByShapeKind[kind] = (refetchesByShapeKind[kind] ?? 0) + stats.mustRefetch;
}
const sum = totals();
const anomalies =
  sum.offsetRegressions +
  sum.silentHandleChanges +
  (a["allow-refetch"] ? 0 : sum.mustRefetch) +
  (a["strict-ops"] ? sum.duplicateInserts + sum.orphanChanges : 0);
const report = {
  seed: SEED,
  config: { durationS: DURATION_S, tenants: TENANTS, clients: CLIENTS, rate: RATE, seedRows: SEED_ROWS, faults: FAULTS, env: extraEnv, subquery: a.subquery },
  committed,
  writeErrors,
  serverStarts: server?.starts ?? 0,
  faultCounts,
  checkpoints: checkpoints.length,
  checkpointsFailed: checkpoints.filter((c) => !c.ok).length,
  maxConvergeMs: checkpoints.reduce((m, c) => Math.max(m, c.convergeMs), 0),
  clientsTotal: clients.length + retired.length,
  totals: sum,
  anomalyKinds,
  refetchesByShapeKind,
  httpErrorSamples,
  anomalySamples: anomalyLog,
  ok: !failed && anomalies === 0,
};
console.log(JSON.stringify(report, null, 2));
if (a.out) writeFileSync(a.out, JSON.stringify({ ...report, checkpointDetail: checkpoints }, null, 2));
if (a["child-log"]) appendFileSync(a["child-log"], "\n--- end of run ---\n");
process.exit(report.ok ? 0 : 1);
