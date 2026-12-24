/**
 * Cloud smoke test (issue #4): runs the real CLI against any Postgres (managed or
 * self-hosted, usually over TLS) with on-disk SQLite, follows a shape with the real
 * `@electric-sql/client`, mutates rows, restarts the service with SIGTERM and SIGKILL,
 * and checks that the client converges on the table's exact contents with the same
 * shape handle and no `must-refetch`.
 *
 * Also records what a provider gives the connecting role (superuser, REPLICATION,
 * wal_level, TLS version), the caching headers a CDN would see (Cache-Control, ETag,
 * 304 on If-None-Match, live cursor), and the CLI's peak RSS.
 *
 *   npm i --no-save --prefix /tmp/ets-client @electric-sql/client@1.5.28
 *   DATABASE_URL='postgres://user:pass@host/db?sslmode=verify-full&sslrootcert=ca.pem' \
 *   SMOKE_CLIENT_DIR=/tmp/ets-client node scripts/cloud-smoke.ts [--rows 500] [--json out.json]
 *
 * Optional:
 *   SMOKE_NOREPL_URL   a URL for a role WITHOUT the REPLICATION attribute; checks the CLI
 *                      fails fast with a clear message instead of hanging.
 *   SMOKE_NODE_FLAGS   extra node flags for the CLI child, e.g. --max-old-space-size=128.
 *
 * Everything it creates (schema, slot, publication, storage dir) is removed at the end.
 * Exits 1 if any check fails.
 */

import { spawn, type ChildProcess } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL, fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { PostgresWireClient } from "../src/pg/wire.ts";

const { values: args } = parseArgs({
  options: {
    rows: { type: "string", default: "500" },
    json: { type: "string" },
    "converge-timeout": { type: "string", default: "60000" },
  },
});

const DATABASE_URL = process.env.DATABASE_URL;
if (!DATABASE_URL) {
  console.error("DATABASE_URL is required");
  process.exit(2);
}
const ROWS = Number(args.rows);
const CONVERGE_MS = Number(args["converge-timeout"]);
const CLI = path.join(path.dirname(fileURLToPath(import.meta.url)), "../src/cli.ts");
const tag = `${Date.now().toString(36)}${Math.floor(Math.random() * 1e4)}`;
const schema = `ets_smoke_${tag}`;
const table = `${schema}.items`;
const slot = `ets_smoke_slot_${tag}`;
const publication = `ets_smoke_pub_${tag}`;
const dir = mkdtempSync(path.join(tmpdir(), "ets-smoke-"));

type Check = { name: string; ok: boolean; detail?: string };
const checks: Check[] = [];
const facts: Record<string, unknown> = {};
const t0 = Date.now();
const log = (msg: string) =>
  console.log(`[${((Date.now() - t0) / 1000).toFixed(1).padStart(6)}s] ${msg}`);
function check(name: string, ok: boolean, detail?: string): boolean {
  checks.push({ name, ok, detail });
  log(`${ok ? "PASS" : "FAIL"} ${name}${detail ? ` (${detail})` : ""}`);
  return ok;
}
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// eslint-disable-next-line @typescript-eslint/no-explicit-any -- optional, not a dependency
async function loadClient(): Promise<any> {
  const base = process.env.SMOKE_CLIENT_DIR;
  if (base) {
    const entry = path.join(base, "node_modules/@electric-sql/client/dist/index.mjs");
    return import(pathToFileURL(entry).href);
  }
  const name = "@electric-sql/client";
  return import(name);
}

async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.once("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const port = (srv.address() as net.AddressInfo).port;
      srv.close(() => resolve(port));
    });
  });
}

// ── Postgres helpers ─────────────────────────────────────────────────────────

const admin = PostgresWireClient.fromUrl(DATABASE_URL);
async function q(sql: string): Promise<Record<string, string | null>[]> {
  const res = await admin.query(sql);
  return (res.at(-1)?.rows ?? []) as Record<string, string | null>[];
}

async function dbRows(): Promise<Map<string, string>> {
  const rows = await q(`SELECT id::text AS id, title, n::text AS n FROM ${table}`);
  return new Map(rows.map((r) => [r.id!, `${r.title}|${r.n}`]));
}

let nextId = 1;
async function insertRows(count: number): Promise<void> {
  const from = nextId;
  nextId += count;
  await q(
    `INSERT INTO ${table} (id, title, n) SELECT g, 'row ' || g, g FROM generate_series(${from}, ${from + count - 1}) g`
  );
}

// ── Service lifecycle ────────────────────────────────────────────────────────

let port = 0;
let service: { proc: ChildProcess; exited: Promise<number | null>; logs: string[] } | null = null;

function startService(
  url = DATABASE_URL!,
  names = { slot, publication }
): NonNullable<typeof service> {
  const logs: string[] = [];
  const nodeFlags = (process.env.SMOKE_NODE_FLAGS ?? "").split(/\s+/).filter(Boolean);
  // The smoke requests use plain http://, so never inherit the deployment's HTTPS setup.
  const inherited = { ...process.env };
  delete inherited.SLIPSTREAM_TLS_CERT;
  delete inherited.SLIPSTREAM_TLS_KEY;
  const proc = spawn(process.execPath, [...nodeFlags, CLI], {
    env: {
      ...inherited,
      SLIPSTREAM_HTTPS: "false",
      DATABASE_URL: url,
      SLIPSTREAM_INSECURE: "true",
      HOST: "127.0.0.1",
      PORT: String(port),
      SLIPSTREAM_PORT: String(port),
      SLIPSTREAM_STORAGE_DIR: dir,
      // SQLITE_PATH wins over SLIPSTREAM_STORAGE_DIR; never touch an inherited store.
      SQLITE_PATH: path.join(dir, "shapes.sqlite"),
      SLIPSTREAM_REPLICATION_SLOT: names.slot,
      SLIPSTREAM_PUBLICATION_NAME: names.publication,
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  proc.stdout!.on("data", (d) => logs.push(String(d)));
  proc.stderr!.on("data", (d) => logs.push(String(d)));
  const exited = new Promise<number | null>((resolve) =>
    proc.once("exit", (code, signal) => resolve(code ?? (signal ? -1 : null)))
  );
  return { proc, exited, logs };
}

async function waitHealthy(timeoutMs = 60_000): Promise<number> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    try {
      const res = await fetch(`http://127.0.0.1:${port}/v1/health`);
      const body = await res.text();
      if (res.status === 200 && !body.includes("starting")) return Date.now() - start;
    } catch {
      // not listening yet
    }
    if (service && service.proc.exitCode !== null) {
      throw new Error(`CLI exited early:\n${service.logs.join("").slice(-2000)}`);
    }
    await sleep(100);
  }
  throw new Error(`not healthy after ${timeoutMs} ms:\n${service?.logs.join("").slice(-2000)}`);
}

function peakRssMb(pid: number | undefined): number | null {
  if (!pid) return null;
  try {
    const status = readFileSync(`/proc/${pid}/status`, "utf8");
    const kb = Number(/VmHWM:\s+(\d+)/.exec(status)?.[1]);
    return Number.isFinite(kb) ? Math.round(kb / 1024) : null;
  } catch {
    return null;
  }
}

// ── Main ─────────────────────────────────────────────────────────────────────

async function main(): Promise<void> {
  const { ShapeStream } = await loadClient();
  await admin.connect();

  // 1. What did the provider give us?
  const info = (
    await q(`SELECT current_user AS role, version() AS version,
      current_setting('wal_level') AS wal_level,
      current_setting('max_replication_slots') AS max_slots,
      (SELECT count(*) FROM pg_replication_slots)::text AS slots_in_use,
      r.rolsuper::text AS superuser, r.rolreplication::text AS replication,
      (SELECT version FROM pg_stat_ssl WHERE pid = pg_backend_pid()) AS tls_version
      FROM pg_roles r WHERE r.rolname = current_user`)
  )[0]!;
  Object.assign(facts, { tls: admin.isTls, ...info });
  log(`connected as ${info.role}, TLS ${info.tls_version ?? "off"}, ${info.version?.split(" on ")[0]}`);
  log(`superuser=${info.superuser} replication=${info.replication} wal_level=${info.wal_level} slots ${info.slots_in_use}/${info.max_slots}`);
  check("wal_level is logical", info.wal_level === "logical", info.wal_level ?? "");
  if (/sslmode=(require|verify-ca|verify-full)/.test(DATABASE_URL!)) {
    check("connection is TLS", admin.isTls === true, info.tls_version ?? "no TLS");
  }

  await q(`CREATE SCHEMA ${schema}`);
  await q(`CREATE TABLE ${table} (id int PRIMARY KEY, title text NOT NULL, n int NOT NULL)`);
  await insertRows(ROWS);
  port = await freePort();

  // 2. Optional: a role without REPLICATION should stay up (503) and say what is wrong,
  //    not exit or hang silently.
  if (process.env.SMOKE_NOREPL_URL) {
    service = startService(process.env.SMOKE_NOREPL_URL, {
      slot: `${slot}_norepl`,
      publication: `${publication}_norepl`,
    });
    const outcome = await Promise.race([
      service.exited.then((code) => `exited with code ${code}`),
      sleep(12_000).then(() => "still running after 12 s"),
    ]);
    let health = "";
    if (service.proc.exitCode === null) {
      const r = await fetch(`http://127.0.0.1:${port}/v1/health`).catch(() => null);
      health = r ? `${r.status} ${await r.text()}` : "not listening";
    }
    const text = service.logs.join("");
    const line = text.split("\n").find((l) => /"hint"/.test(l)) ?? text.split("\n").find((l) => /42501|denied/.test(l)) ?? "";
    facts.noReplication = { outcome, health, log: line.trim().slice(0, 400) };
    check(
      "role without REPLICATION: stays up, health 503, log explains the fix",
      outcome.startsWith("still running") && health.startsWith("503") && /REPLICATION attribute/.test(line),
      `${outcome}, health ${health}`
    );
    if (service.proc.exitCode === null) service.proc.kill("SIGTERM");
    await service.exited;
    service = null;
    // The publication was created by that role, so only it (or a superuser) can drop it.
    try {
      const other = PostgresWireClient.fromUrl(process.env.SMOKE_NOREPL_URL);
      await other.connect();
      await other.query(`DROP PUBLICATION IF EXISTS ${publication}_norepl`);
      await other.close();
    } catch (err) {
      log(`cleanup: ${(err as Error).message}`);
    }
  }

  // 3. Start on disk and inspect caching headers a CDN would see.
  service = startService();
  facts.startupMs = await waitHealthy();
  log(`healthy in ${facts.startupMs} ms`);
  const base = `http://127.0.0.1:${port}/v1/shape?table=${table}`;
  const first = await fetch(`${base}&offset=-1`);
  const firstBody = await first.text();
  const etag = first.headers.get("etag");
  const handle0 = first.headers.get("electric-handle");
  const initOffset = first.headers.get("electric-offset");
  facts.initialHeaders = {
    status: first.status,
    cacheControl: first.headers.get("cache-control"),
    etag,
  };
  check(
    "initial request 200 with Cache-Control and ETag",
    first.status === 200 && !!etag && !!first.headers.get("cache-control"),
    first.status === 200 ? `cache-control: ${first.headers.get("cache-control")}` : `${first.status}: ${firstBody.slice(0, 200)}`
  );
  const again = await fetch(`${base}&offset=-1`, { headers: { "if-none-match": etag ?? "" } });
  await again.arrayBuffer();
  check("If-None-Match returns 304", again.status === 304, `status ${again.status}`);

  // Catch up to up-to-date, then one live long-poll with no changes.
  let off = initOffset!;
  let cursor = "";
  for (let i = 0; i < 1000; i++) {
    const r = await fetch(`${base}&offset=${off}&handle=${handle0}`);
    const body = (await r.json()) as Array<{ headers: { control?: string } }>;
    off = r.headers.get("electric-offset")!;
    cursor = r.headers.get("electric-cursor") ?? cursor;
    if (body.some((m) => m.headers.control === "up-to-date")) {
      facts.catchupCacheControl = r.headers.get("cache-control");
      break;
    }
  }
  const lpStart = Date.now();
  const live = await fetch(`${base}&offset=${off}&handle=${handle0}&live=true${cursor ? `&cursor=${cursor}` : ""}`, {
    signal: AbortSignal.timeout(45_000),
  });
  await live.arrayBuffer();
  facts.liveIdle = {
    status: live.status,
    ms: Date.now() - lpStart,
    cacheControl: live.headers.get("cache-control"),
    cursor: live.headers.get("electric-cursor"),
  };
  check(
    "idle live long-poll returns up-to-date with a cursor",
    live.status === 200 && live.headers.has("electric-up-to-date") && !!live.headers.get("electric-cursor"),
    `${live.status} after ${Date.now() - lpStart} ms, cache-control: ${live.headers.get("cache-control")}`
  );

  // 4. Follow with the real client.
  const state = new Map<string, string>();
  let mustRefetch = 0;
  let duplicateInserts = 0;
  let errors = 0;
  const handles = new Set<string>();
  const stream = new ShapeStream({
    url: `http://127.0.0.1:${port}/v1/shape`,
    params: { table },
    onError: (err: Error) => {
      errors++;
      return {};
    },
  });
  const unsubscribe = stream.subscribe((messages: Array<Record<string, any>>) => {
    if (stream.shapeHandle) handles.add(stream.shapeHandle);
    for (const m of messages) {
      const h = m.headers ?? {};
      if (h.control === "must-refetch") {
        mustRefetch++;
        state.clear();
        continue;
      }
      if (!h.operation) continue;
      const v = m.value as { id: number; title: string; n: number };
      const key = String(v.id ?? (m.key as string).split("/").pop()!.replace(/"/g, ""));
      if (h.operation === "insert") {
        if (state.has(key)) duplicateInserts++;
        state.set(key, `${v.title}|${v.n}`);
      } else if (h.operation === "update") {
        const prev = state.get(key)?.split("|") ?? [];
        state.set(key, `${v.title ?? prev[0]}|${v.n ?? prev[1]}`);
      } else if (h.operation === "delete") {
        state.delete(key);
      }
    }
  });

  async function converge(label: string): Promise<boolean> {
    const start = Date.now();
    let want = await dbRows();
    while (Date.now() - start < CONVERGE_MS) {
      if (state.size === want.size && [...want].every(([k, v]) => state.get(k) === v)) {
        return check(`${label}: client matches Postgres`, true, `${want.size} rows in ${Date.now() - start} ms`);
      }
      await sleep(100);
      if ((Date.now() - start) % 5000 < 100) want = await dbRows();
    }
    const missing = [...want.keys()].filter((k) => !state.has(k)).length;
    const wrong = [...want].filter(([k, v]) => state.has(k) && state.get(k) !== v).length;
    const extra = [...state.keys()].filter((k) => !want.has(k)).length;
    return check(`${label}: client matches Postgres`, false, `missing ${missing}, wrong ${wrong}, extra ${extra}`);
  }

  async function mutate(): Promise<void> {
    await insertRows(25);
    await q(`UPDATE ${table} SET title = title || ' *', n = n + 1000 WHERE id % 7 = 0`);
    await q(`DELETE FROM ${table} WHERE id IN (SELECT id FROM ${table} ORDER BY id LIMIT 5)`);
  }

  await converge("initial snapshot");
  await mutate();
  await converge("live changes");

  // 5. Restarts. Mutations happen while the service is down and right after it is up.
  for (const signal of ["SIGTERM", "SIGKILL"] as const) {
    facts[`peakRssMb_before_${signal}`] = peakRssMb(service.proc.pid);
    const stopStart = Date.now();
    service.proc.kill(signal);
    const code = await service.exited;
    facts[`stop_${signal}`] = { exitCode: code, ms: Date.now() - stopStart };
    if (signal === "SIGTERM") check("SIGTERM exits cleanly", code === 0, `exit ${code} in ${Date.now() - stopStart} ms`);
    await mutate();
    service = startService();
    const ms = await waitHealthy();
    log(`restarted after ${signal}, healthy in ${ms} ms`);
    await mutate();
    await converge(`after ${signal} restart`);
  }

  check("no must-refetch seen by the client", mustRefetch === 0, `${mustRefetch}`);
  check("shape handle never changed", handles.size === 1, [...handles].join(", "));
  check("no duplicate inserts", duplicateInserts === 0, `${duplicateInserts}`);
  facts.clientErrorsRetried = errors;
  facts.peakRssMb = peakRssMb(service.proc.pid);
  unsubscribe();
}

async function cleanup(): Promise<void> {
  if (service && service.proc.exitCode === null) {
    service.proc.kill("SIGTERM");
    await Promise.race([service.exited, sleep(15_000)]);
    if (service.proc.exitCode === null) service.proc.kill("SIGKILL");
  }
  await sleep(500);
  for (const sql of [
    `SELECT pg_drop_replication_slot('${slot}') FROM pg_replication_slots WHERE slot_name = '${slot}' AND NOT active`,
    `DROP PUBLICATION IF EXISTS ${publication}`,
    `DROP SCHEMA IF EXISTS ${schema} CASCADE`,
  ]) {
    await q(sql).catch((err) => log(`cleanup: ${(err as Error).message}`));
  }
  const left = await q(`SELECT count(*)::text AS c FROM pg_replication_slots WHERE slot_name = '${slot}'`).catch(() => [{ c: "?" }]);
  if (left[0]?.c !== "0") log(`WARNING: replication slot ${slot} still exists; drop it by hand`);
  await admin.close().catch(() => {});
  rmSync(dir, { recursive: true, force: true });
}

let failed = false;
try {
  await main();
} catch (err) {
  failed = true;
  check("smoke run completed", false, (err as Error).stack?.split("\n").slice(0, 6).join(" | "));
} finally {
  await cleanup();
}
failed ||= checks.some((c) => !c.ok);
const summary = { ok: !failed, durationS: Math.round((Date.now() - t0) / 1000), rows: ROWS, facts, checks };
if (args.json) writeFileSync(args.json, JSON.stringify(summary, null, 2));
console.log(JSON.stringify(summary, null, 2));
process.exit(failed ? 1 : 0);
