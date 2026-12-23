/**
 * Black-box harness for the security suite.
 *
 * The suite attacks the real server: `src/cli.ts` in a child process, configured only
 * through environment variables, reached only over TCP. Nothing here imports the
 * server's internals, so the suite keeps its meaning when those are rewritten. (The one
 * import from `src/` is the Postgres client the tests use to seed and inspect the
 * database from the outside.)
 *
 * A child process is also the only way to test denial of service: a request that blocks
 * the server's event loop cannot be observed, timed out or cleaned up from inside it.
 */

import { spawn, spawnSync, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import tls from "node:tls";
import { fileURLToPath } from "node:url";
import { PostgresWireClient } from "../../src/pg/wire.ts";
import { LIVE_PG_URL } from "../live-pg.ts";

export const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");

/**
 * `SECURITY_STRICT=1` turns tracked gaps (`knownGap`) into hard failures. Without it a
 * known gap still runs and is reported as `todo`, so the report shows it and CI stays green.
 */
export const STRICT = process.env.SECURITY_STRICT === "1";

/** Test options for a weakness that is known and tracked. Remove the call when it is fixed. */
export function knownGap(reason: string): { todo?: string } {
  return STRICT ? {} : { todo: reason };
}

/** `SECURITY_SERVER_RUNTIME=bun` runs the server under Bun. The tests always run on Node. */
export const SERVER_RUNTIME = process.env.SECURITY_SERVER_RUNTIME ?? "node";

function serverCommand(runtime: string): string {
  return runtime === "node" ? process.execPath : runtime;
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

let tagCounter = 0;
/** Short lowercase tag, unique per call, safe inside identifiers and slot names. */
export function uniqueTag(): string {
  return `${Date.now().toString(36)}${process.pid.toString(36)}${(tagCounter++).toString(36)}`;
}

// ---------------------------------------------------------------------------
// HTTP: a raw client, because much of the suite sends requests no HTTP library would.
// ---------------------------------------------------------------------------

export interface HttpResult {
  /** 0 when no status line came back (connection refused, reset, or timed out). */
  status: number;
  headers: Record<string, string>;
  /** Response body with chunked transfer encoding removed. */
  body: string;
  /** Every byte the server sent, as latin1. Leak checks run on this. */
  raw: string;
  ms: number;
  /** True when the server closed the connection, false when the client timed out. */
  closed: boolean;
}

function decodeChunked(body: string): string {
  let out = "";
  let pos = 0;
  while (pos < body.length) {
    const lineEnd = body.indexOf("\r\n", pos);
    if (lineEnd < 0) break;
    const size = Number.parseInt(body.slice(pos, lineEnd), 16);
    if (!Number.isFinite(size) || size <= 0) break;
    out += body.slice(lineEnd + 2, lineEnd + 2 + size);
    pos = lineEnd + 2 + size + 2;
  }
  return out;
}

/** Writes `payload` to a new connection and collects the reply until close or timeout. */
export function rawRequest(
  port: number,
  payload: string | Buffer,
  timeoutMs = 10_000,
  stopWhen?: RegExp
): Promise<HttpResult> {
  return new Promise((resolve) => {
    const startedAt = performance.now();
    const sock = net.createConnection({ host: "127.0.0.1", port });
    const chunks: Buffer[] = [];
    let settled = false;
    const finish = (closed: boolean) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      sock.destroy();
      const raw = Buffer.concat(chunks).toString("latin1");
      const split = raw.indexOf("\r\n\r\n");
      const head = split >= 0 ? raw.slice(0, split) : raw;
      const status = /^HTTP\/1\.[01] (\d{3})/.exec(head);
      const headers: Record<string, string> = {};
      for (const line of head.split("\r\n").slice(1)) {
        const colon = line.indexOf(":");
        if (colon > 0) {
          const name = line.slice(0, colon).trim().toLowerCase();
          const value = line.slice(colon + 1).trim();
          headers[name] = name in headers ? `${headers[name]}, ${value}` : value;
        }
      }
      let body = split >= 0 ? raw.slice(split + 4) : "";
      if (/chunked/i.test(headers["transfer-encoding"] ?? "")) body = decodeChunked(body);
      resolve({
        status: status ? Number(status[1]) : 0,
        headers,
        // The wire is bytes; the body is UTF-8 JSON.
        body: Buffer.from(body, "latin1").toString("utf8"),
        raw,
        ms: performance.now() - startedAt,
        closed,
      });
    };
    const timer = setTimeout(() => finish(false), timeoutMs);
    sock.on("connect", () => sock.write(payload));
    sock.on("data", (d) => {
      chunks.push(d);
      // For streams that never end on their own (SSE): stop once the awaited text arrived.
      if (stopWhen && stopWhen.test(Buffer.concat(chunks).toString("latin1"))) finish(false);
    });
    sock.on("close", () => finish(true));
    sock.on("error", () => finish(true));
  });
}

export interface RequestOptions {
  method?: string;
  headers?: Record<string, string>;
  body?: string;
  timeoutMs?: number;
  /** Stop reading as soon as the bytes received so far match. */
  stopWhen?: RegExp;
}

/** One well-framed HTTP/1.1 request with `Connection: close`. `target` is sent verbatim. */
export function request(
  port: number,
  target: string,
  opts: RequestOptions = {}
): Promise<HttpResult> {
  let head = `${opts.method ?? "GET"} ${target} HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nConnection: close\r\n`;
  for (const [name, value] of Object.entries(opts.headers ?? {})) head += `${name}: ${value}\r\n`;
  if (opts.body !== undefined) head += `Content-Length: ${Buffer.byteLength(opts.body)}\r\n`;
  return rawRequest(port, `${head}\r\n${opts.body ?? ""}`, opts.timeoutMs, opts.stopWhen);
}

/** Query string with every key and value percent-encoded. */
export function qs(params: Record<string, string>): string {
  return Object.entries(params)
    .map(([k, v]) => `${encodeURIComponent(k)}=${encodeURIComponent(v)}`)
    .join("&");
}

export interface ShapeMessage {
  key?: string;
  value?: Record<string, unknown>;
  headers: Record<string, unknown>;
}

/** Parses a shape or query response body. Returns `[]` when it is not a JSON array. */
export function messagesOf(res: HttpResult): ShapeMessage[] {
  try {
    const parsed: unknown = JSON.parse(res.body);
    return Array.isArray(parsed) ? (parsed as ShapeMessage[]) : [];
  } catch {
    return [];
  }
}

// ---------------------------------------------------------------------------
// The server under test
// ---------------------------------------------------------------------------

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.once("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const { port } = srv.address() as net.AddressInfo;
      srv.close(() => resolve(port));
    });
  });
}

function directorySizeBytes(dir: string): number {
  let total = 0;
  let entries: fs.Dirent[];
  try {
    entries = fs.readdirSync(dir, { withFileTypes: true });
  } catch {
    return 0;
  }
  for (const entry of entries) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) total += directorySizeBytes(full);
    else {
      try {
        total += fs.statSync(full).size;
      } catch {
        // deleted between readdir and stat
      }
    }
  }
  return total;
}

/** `/v1/health` over TLS and HTTP/1.1, accepting any certificate: this asks "is it up", not "is it trusted". */
function tlsHealth(port: number, timeoutMs: number): Promise<{ ok: boolean; ms: number }> {
  return new Promise((resolve) => {
    const startedAt = performance.now();
    let received = "";
    let settled = false;
    const finish = (): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      sock.destroy();
      resolve({ ok: /^HTTP\/1\.1 200 /.test(received), ms: performance.now() - startedAt });
    };
    const sock = tls.connect({ host: "127.0.0.1", port, rejectUnauthorized: false, ALPNProtocols: ["http/1.1"] }, () => {
      sock.write(`GET /v1/health HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nConnection: close\r\n\r\n`);
    });
    const timer = setTimeout(finish, timeoutMs);
    sock.on("data", (d: Buffer) => (received += d.toString("latin1")));
    sock.on("close", finish);
    sock.on("error", finish);
  });
}

/**
 * What an operator writes in `slipstream.config.ts` beside the access rules: the browser
 * origins that may read answers, the dashboard, and limits on live queries.
 */
export interface FileSettings {
  cors?: { origins?: string[]; credentials?: boolean };
  dashboard?: { enabled?: boolean; password?: string; path?: string };
  limits?: Record<string, number>;
}

/** The names a checkout of this repository uses for its settings and replication objects. */
interface ReleaseNames {
  envPrefix: string;
  configSetting: string;
  slotPrefix: string;
  publicationPrefix: string;
}

const PRESENT_NAMES: ReleaseNames = {
  envPrefix: "SLIPSTREAM_",
  configSetting: "SLIPSTREAM_CONFIG",
  slotPrefix: "slipstream_slot_",
  publicationPrefix: "slipstream_publication_",
};

/** Releases from before the project was renamed read `ELECTRIC_*` and name their slot `electric_ts_slot_*`. */
const NAMES_BEFORE_RENAME: ReleaseNames = {
  envPrefix: "ELECTRIC_",
  configSetting: "ELECTRIC_AUTH",
  slotPrefix: "electric_ts_slot_",
  publicationPrefix: "electric_ts_publication_",
};

const namesByRoot = new Map<string, ReleaseNames>();

function namesOf(root: string): ReleaseNames {
  let names = namesByRoot.get(root);
  if (!names) {
    const cli = fs.readFileSync(path.join(root, "src/cli.ts"), "utf8");
    names = cli.includes(PRESENT_NAMES.envPrefix) ? PRESENT_NAMES : NAMES_BEFORE_RENAME;
    namesByRoot.set(root, names);
  }
  return names;
}

/** Tests name settings as the present release does; an older checkout gets them under its own names. */
function envFor(names: ReleaseNames, env: Record<string, string>): Record<string, string> {
  if (names === PRESENT_NAMES) return env;
  const out: Record<string, string> = {};
  for (const [key, value] of Object.entries(env)) {
    if (key === PRESENT_NAMES.configSetting) out[names.configSetting] = value;
    else if (key.startsWith(PRESENT_NAMES.envPrefix)) out[names.envPrefix + key.slice(PRESENT_NAMES.envPrefix.length)] = value;
    else out[key] = value;
  }
  return out;
}

export interface TargetOptions {
  /** Server configuration, exactly as an operator would set it. */
  env: Record<string, string>;
  /**
   * Settings that are written in `slipstream.config.ts`, for a server whose access rule is the
   * shared secret. The harness writes the file and names it in `SLIPSTREAM_CONFIG`. A server
   * with a policy file takes them in that file instead (`Fixture.writeAuthFile`).
   */
  settings?: FileSettings;
  databaseUrl?: string;
  /** Extra flags for the Node binary (ignored when the server runs under Bun). */
  nodeArgs?: string[];
  /**
   * Run the server of another checkout of this repository (a path to its root), for example
   * an older release, to start it on storage the present one will then take over.
   */
  root?: string;
  /**
   * Run this one server on another runtime than `SERVER_RUNTIME` (`"node"` or `"bun"`), to
   * start one runtime on storage the other one wrote.
   */
  runtime?: string;
  /** How long to wait for the first healthy answer. Default 30 s. */
  startTimeoutMs?: number;
  /**
   * Hand the server back when it is still running but not healthy after the start
   * timeout, instead of stopping it and throwing. For scenarios in which the database
   * is not ready for the server and the question is what the server does then.
   */
  keepUnhealthy?: boolean;
  /**
   * Permissions of the storage directory before the server first starts, for example
   * 0o755 for a directory an operator or a container volume created. Default: private.
   */
  storageDirMode?: number;
  /**
   * Where the server keeps its data, for example a directory on a small volume the test
   * mounted. Created if missing, removed by `stop()`. Default: a new temporary directory.
   */
  storageDir?: string;
  /**
   * The environment makes the server listen with TLS (SLIPSTREAM_TLS_CERT and
   * SLIPSTREAM_TLS_KEY, or SLIPSTREAM_HTTPS): ask for its health over TLS.
   */
  https?: boolean;
  /**
   * Name for the server's replication slot and publication. Set it when the start may
   * fail, so that `dropReplicationObjects(admin, streamId)` can clean up afterwards.
   */
  streamId?: string;
  /**
   * Start again as this server, which was ended with `end()`: same port, same storage
   * directory, same replication slot. This is a restart or a deploy, as clients see it.
   */
  resume?: TargetServer;
  /**
   * Start as a second instance of this server while it is still running: the same
   * storage directory and replication names, another port. What a rolling deploy does on
   * a shared volume when the new instance starts before the old one has stopped. The
   * storage belongs to the first server: this instance never removes it.
   */
  beside?: TargetServer;
}

/** The server process ended before it answered a health check. */
export class StartupFailure extends Error {
  /** Everything the server wrote before it exited. */
  readonly logs: string;
  /** Its exit code, or null when a signal ended it. */
  readonly exitCode: number | null;
  /** How long it took to give up. */
  readonly afterMs: number;

  constructor(logs: string, exitCode: number | null, afterMs: number) {
    super(`the server exited during startup:\n${logs}`);
    this.name = "StartupFailure";
    this.logs = logs;
    this.exitCode = exitCode;
    this.afterMs = afterMs;
  }
}

/** The server process stayed alive but never answered a health check with 200. */
export class StartupTimeout extends Error {
  /** Everything the server wrote while the test waited. */
  readonly logs: string;

  constructor(logs: string, waitedMs: number) {
    super(`the server did not become healthy in ${Math.round(waitedMs / 1000)} s:\n${logs}`);
    this.name = "StartupTimeout";
    this.logs = logs;
  }
}

export class TargetServer {
  readonly port: number;
  readonly storageDir: string;
  readonly streamId: string;
  readonly slotName: string;
  readonly publicationName: string;
  /** True when the server listens with TLS. */
  readonly https: boolean;
  private readonly proc: ChildProcess;
  /** The storage directory is another server's (`TargetOptions.beside`). */
  private readonly sharedStorage: boolean;
  private output = "";

  private constructor(
    port: number,
    storageDir: string,
    streamId: string,
    proc: ChildProcess,
    https: boolean,
    sharedStorage = false,
    names: ReleaseNames = PRESENT_NAMES,
    named: { slot?: string; publication?: string } = {}
  ) {
    this.sharedStorage = sharedStorage;
    this.https = https;
    this.port = port;
    this.storageDir = storageDir;
    this.streamId = streamId;
    this.slotName = named.slot ?? names.slotPrefix + streamId;
    this.publicationName = named.publication ?? names.publicationPrefix + streamId;
    this.proc = proc;
    const capture = (d: Buffer) => {
      this.output += d.toString();
      if (process.env.SECURITY_CHILD_LOG) fs.appendFileSync(process.env.SECURITY_CHILD_LOG, d);
    };
    proc.stdout?.on("data", capture);
    proc.stderr?.on("data", capture);
  }

  static async start(opts: TargetOptions): Promise<TargetServer> {
    const port = opts.resume?.port ?? (await freePort());
    const storageDir =
      opts.resume?.storageDir ??
      opts.beside?.storageDir ??
      opts.storageDir ??
      fs.mkdtempSync(path.join(os.tmpdir(), "slipstream-sec-"));
    if (opts.storageDir && !opts.resume) fs.mkdirSync(storageDir, { recursive: true, mode: 0o700 });
    if (opts.storageDirMode !== undefined && !opts.resume) fs.chmodSync(storageDir, opts.storageDirMode);
    const streamId = opts.resume?.streamId ?? opts.beside?.streamId ?? opts.streamId ?? `sec_${uniqueTag()}`;
    // Start from a clean environment so that the developer's own SLIPSTREAM_* settings
    // (a secret, a config file) cannot change what is being tested.
    const inherited: Record<string, string> = {};
    for (const [key, value] of Object.entries(process.env)) {
      if (value === undefined) continue;
      if (/^(SLIPSTREAM_|ELECTRIC_|DATABASE_URL$|SQLITE_PATH$|PORT$|HOST$)/.test(key)) continue;
      inherited[key] = value;
    }
    const runtime = opts.runtime ?? SERVER_RUNTIME;
    const runtimeArgs = runtime === "node" ? (opts.nodeArgs ?? []) : [];
    const root = opts.root ?? REPO_ROOT;
    const names = namesOf(root);
    const fromFile: Record<string, string> = {};
    if (opts.settings) {
      if (names !== PRESENT_NAMES) throw new Error("TargetOptions.settings: a release from before the rename has no slipstream.config.ts");
      if (opts.env[PRESENT_NAMES.configSetting]) {
        throw new Error("TargetOptions.settings: this server already has a config file; write the settings in that file");
      }
      // Not under a name the CLI discovers by itself: a later start on this storage gets
      // only the settings it is given.
      const file = path.join(storageDir, `settings.${uniqueTag()}.config.ts`);
      fs.writeFileSync(file, `export default ${JSON.stringify(opts.settings, null, 2)};\n`, { mode: 0o600 });
      fromFile[PRESENT_NAMES.configSetting] = file;
    }
    const proc = spawn(serverCommand(runtime), [...runtimeArgs, path.join(root, "src/cli.ts")], {
      // Not the repo root: the CLI auto-discovers `slipstream.config.ts` and `.env` in its cwd.
      cwd: storageDir,
      env: {
        ...inherited,
        DATABASE_URL: opts.databaseUrl ?? LIVE_PG_URL,
        PORT: String(port),
        HOST: "127.0.0.1",
        ...envFor(names, {
          SLIPSTREAM_STORAGE_DIR: storageDir,
          SLIPSTREAM_REPLICATION_STREAM_ID: streamId,
          ...fromFile,
          ...opts.env,
        }),
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    const server = new TargetServer(port, storageDir, streamId, proc, opts.https ?? opts.resume?.https ?? false, Boolean(opts.beside), names, {
      slot: opts.env.SLIPSTREAM_REPLICATION_SLOT,
      publication: opts.env.SLIPSTREAM_PUBLICATION_NAME,
    });
    const startedAt = Date.now();
    const deadline = startedAt + (opts.startTimeoutMs ?? 30_000);
    for (;;) {
      if (!server.alive()) {
        if (!opts.resume && !opts.beside) fs.rmSync(storageDir, { recursive: true, force: true });
        throw new StartupFailure(server.logs(), proc.exitCode, Date.now() - startedAt);
      }
      const health = await server.health(1_000);
      if (health.ok) return server;
      if (Date.now() > deadline) {
        if (opts.keepUnhealthy) return server;
        // A resumed server's storage belongs to the caller, who may start on it again.
        if (opts.resume || opts.beside) await server.end("SIGKILL");
        else await server.kill();
        throw new StartupTimeout(server.logs(), Date.now() - startedAt);
      }
      await sleep(40);
    }
  }

  /** Process id of the server, for tools that work on a process (taskset, perf, a profiler). */
  get pid(): number | undefined {
    return this.proc.pid;
  }

  /** Everything the server wrote to stdout and stderr. */
  logs(): string {
    return this.output;
  }

  alive(): boolean {
    return this.proc.exitCode === null && this.proc.signalCode === null;
  }

  /**
   * Whatever was reading the server's log goes away: a log shipper at the end of a pipe that
   * crashed, a terminal that was closed. From now on the server's writes to stdout and
   * stderr fail. `logs()` keeps what was written before.
   */
  loseLogReader(): void {
    this.proc.stdout?.destroy();
    this.proc.stderr?.destroy();
  }

  /** How the server ended ("code 1", "signal SIGKILL"), or undefined while it runs. */
  ended(): string | undefined {
    if (this.proc.exitCode !== null) return `code ${this.proc.exitCode}`;
    return this.proc.signalCode !== null ? `signal ${this.proc.signalCode}` : undefined;
  }

  /**
   * CPU time the server process has used so far, all threads, in milliseconds
   * (0 when it cannot be read). Unlike wall time it does not grow while the process waits.
   */
  cpuMs(): number {
    const pid = this.proc.pid;
    if (!pid || !this.alive()) return 0;
    try {
      // Fields 14 and 15 of /proc/<pid>/stat, counted after the parenthesised command name.
      const stat = fs.readFileSync(`/proc/${pid}/stat`, "utf8");
      const fields = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
      const ticks = Number(fields[11]) + Number(fields[12]);
      return (ticks * 1000) / 100;
    } catch {
      return 0;
    }
  }

  /** Resident memory of the server process in MiB (0 when it cannot be read). */
  rssMb(): number {
    const pid = this.proc.pid;
    if (!pid || !this.alive()) return 0;
    try {
      const status = fs.readFileSync(`/proc/${pid}/status`, "utf8");
      const kb = /VmRSS:\s+(\d+)/.exec(status);
      if (kb) return Number(kb[1]) / 1024;
    } catch {
      // not Linux
    }
    const ps = spawnSync("ps", ["-o", "rss=", "-p", String(pid)], { encoding: "utf8" });
    const kb = Number.parseInt(ps.stdout ?? "", 10);
    return Number.isFinite(kb) ? kb / 1024 : 0;
  }

  /** Bytes the server holds on disk, in MiB. */
  diskMb(): number {
    return directorySizeBytes(this.storageDir) / (1024 * 1024);
  }

  /** One `/v1/health` round trip. `ok` is false on a timeout or a non-200 answer. */
  async health(timeoutMs = 2_000): Promise<{ ok: boolean; ms: number }> {
    if (this.https) return tlsHealth(this.port, timeoutMs);
    const res = await request(this.port, "/v1/health", { timeoutMs });
    return { ok: res.status === 200, ms: res.ms };
  }

  /** SIGTERM, then SIGKILL after 10 s. */
  /**
   * Settings for a later release that takes over this server's storage. A release from
   * before the rename named its slot and publication `electric_ts_*`; the present one keeps
   * the stream only when it is told those names (the upgrade note of the rename says so).
   * Empty when this server already uses the present names.
   */
  namesToKeep(): Record<string, string> {
    const presentDefault = PRESENT_NAMES.slotPrefix + this.streamId;
    if (this.slotName === presentDefault) return {};
    return { SLIPSTREAM_REPLICATION_SLOT: this.slotName, SLIPSTREAM_PUBLICATION_NAME: this.publicationName };
  }

  async stop(): Promise<void> {
    await this.signalAndWait("SIGTERM", 10_000);
  }

  /** SIGKILL. For servers an attack may have left hung. */
  async kill(): Promise<void> {
    await this.signalAndWait("SIGKILL", 5_000);
  }

  /**
   * Ends the process and keeps its storage directory, so that `start({ resume })` can
   * bring the same server back: SIGTERM is a deploy, SIGKILL a crash.
   */
  async end(signal: "SIGTERM" | "SIGKILL"): Promise<void> {
    await this.signalAndWait(signal, 10_000, true);
  }

  private async signalAndWait(signal: NodeJS.Signals, graceMs: number, keepStorage = false): Promise<void> {
    if (this.alive()) {
      const exited = once(this.proc, "exit");
      this.proc.kill(signal);
      let timer: ReturnType<typeof setTimeout> | undefined;
      const timedOut = new Promise<"timeout">((resolve) => {
        timer = setTimeout(() => resolve("timeout"), graceMs);
      });
      const outcome = await Promise.race([exited, timedOut]);
      clearTimeout(timer);
      if (outcome === "timeout" && this.alive()) {
        this.proc.kill("SIGKILL");
        await exited;
      }
    }
    if (!keepStorage && !this.sharedStorage) fs.rmSync(this.storageDir, { recursive: true, force: true });
  }

  /** Drops the replication slot and publication the server created. Call after it has exited. */
  async dropReplicationObjects(admin: PostgresWireClient): Promise<void> {
    await dropReplicationObjects(admin, this.streamId);
  }
}

/**
 * Drops the replication slot and publication of the server that ran with this stream id
 * (`TargetOptions.streamId`). For starts that failed or timed out, which return no server.
 */
export async function dropReplicationObjects(admin: PostgresWireClient, streamId: string): Promise<void> {
  // Under the present names and those of releases from before the rename: an upgrade test
  // runs both on one stream id.
  const slots = [PRESENT_NAMES, NAMES_BEFORE_RENAME].map((names) => `'${names.slotPrefix}${streamId}'`).join(", ");
  for (let attempt = 0; attempt < 30; attempt++) {
    try {
      await admin.query(
        `SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots
          WHERE slot_name IN (${slots}) AND active_pid IS NOT NULL`
      );
      await admin.query(
        `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
          WHERE slot_name IN (${slots})`
      );
      break;
    } catch {
      await sleep(100);
    }
  }
  for (const names of [PRESENT_NAMES, NAMES_BEFORE_RENAME]) {
    await admin.query(`DROP PUBLICATION IF EXISTS "${names.publicationPrefix}${streamId}"`).catch(() => {});
  }
}

// ---------------------------------------------------------------------------
// Postgres, seen from outside the server
// ---------------------------------------------------------------------------

export async function openAdmin(): Promise<PostgresWireClient> {
  const admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
  await admin.connect();
  return admin;
}

/** Runs one statement and returns the rows of its first result. */
export async function rowsOf(
  admin: PostgresWireClient,
  sql: string
): Promise<Array<Record<string, string | null>>> {
  const results = await admin.query(sql);
  return results[0]?.rows ?? [];
}

/** The password in `DATABASE_URL`, for checks that it never reaches a client or a log. */
export function databasePassword(): string {
  return decodeURIComponent(new URL(LIVE_PG_URL).password);
}

// ---------------------------------------------------------------------------
// Collecting findings: one assertion per corpus, listing every payload that got through
// ---------------------------------------------------------------------------

export class Findings {
  private readonly items: string[] = [];

  add(finding: string): void {
    this.items.push(finding);
  }

  get count(): number {
    return this.items.length;
  }

  /** Throws listing the findings (the first 20 in full) when there are any. */
  assertNone(summary: string): void {
    if (this.items.length === 0) return;
    const shown = this.items.slice(0, 20).map((item, i) => `  ${i + 1}. ${item}`);
    const more = this.items.length > 20 ? `\n  ... and ${this.items.length - 20} more` : "";
    throw new Error(`${this.items.length} ${summary}:\n${shown.join("\n")}${more}`);
  }
}

/** Shortens a payload or a response body for a failure message. */
export function brief(text: string, max = 200): string {
  const flat = text.replace(/\s+/g, " ").trim();
  return flat.length > max ? `${flat.slice(0, max)}...` : flat;
}
