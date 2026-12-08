/**
 * Fault-injection harness: a TCP chaos proxy in front of Postgres, a tolerant shape follower
 * that tracks protocol anomalies, a random Postgres writer, and helpers to run electric-ts as a
 * killable child process.
 */

import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { appendFileSync } from "node:fs";
import net from "node:net";
import path from "node:path";
import { after } from "node:test";
import { fileURLToPath } from "node:url";
import { parsePostgresUrl, PostgresWireClient } from "../../src/pg/wire.ts";

export const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");

export const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

export async function waitUntil(
  what: string,
  fn: () => boolean | Promise<boolean>,
  timeoutMs: number,
  pollMs = 50
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await fn()) return;
    await sleep(pollMs);
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for: ${what}`);
}

// ---------------------------------------------------------------------------------------------
// Leftover-handle watchdog
// ---------------------------------------------------------------------------------------------

interface TrackedTimer {
  ref: WeakRef<object>;
  kind: "timeout" | "interval";
  ms: number;
  stack: string;
}

const trackedTimers: TrackedTimer[] = [];
let timerTrackingInstalled = false;

/** Remembers where every timer of a second or more was created, so the watchdog can name it. */
function trackLongTimers(): void {
  if (timerTrackingInstalled) return;
  timerTrackingInstalled = true;
  const wrap = <F extends (...args: any[]) => any>(orig: F, kind: TrackedTimer["kind"]): F =>
    Object.assign(function (this: unknown, ...args: any[]) {
      const timer = orig.apply(this, args);
      const ms = Number(args[1] ?? 0);
      if (timer && typeof timer === "object" && (kind === "interval" || ms >= 1000)) {
        const stack = (new Error().stack ?? "").split("\n").slice(2, 7).join("\n");
        trackedTimers.push({ ref: new WeakRef(timer), kind, ms, stack });
        if (trackedTimers.length > 4096) {
          const alive = trackedTimers.filter((t) => t.ref.deref() !== undefined);
          trackedTimers.length = 0;
          trackedTimers.push(...alive.slice(-2048));
        }
      }
      return timer;
    }, orig) as F;
  globalThis.setTimeout = wrap(globalThis.setTimeout, "timeout");
  globalThis.setInterval = wrap(globalThis.setInterval, "interval");
}

function describeActiveResources(): string {
  const lines: string[] = [];
  const proc = process as unknown as {
    getActiveResourcesInfo?: () => string[];
    _getActiveHandles?: () => unknown[];
    _getActiveRequests?: () => unknown[];
  };
  lines.push(`active resources: ${JSON.stringify(proc.getActiveResourcesInfo?.() ?? [])}`);
  for (const h of proc._getActiveHandles?.() ?? []) {
    const handle = h as Record<string, any>;
    const name: string = handle?.constructor?.name ?? typeof h;
    try {
      if (name === "Socket" || name === "TLSSocket") {
        lines.push(
          `  ${name} ${handle.localAddress}:${handle.localPort} -> ${handle.remoteAddress}:${handle.remotePort}` +
            ` connecting=${handle.connecting} destroyed=${handle.destroyed} read=${handle.bytesRead} written=${handle.bytesWritten}`
        );
      } else if (name === "Server") {
        lines.push(`  Server ${JSON.stringify(handle.address?.())} listening=${handle.listening} connections=${handle._connections}`);
      } else if (name === "ChildProcess") {
        lines.push(`  ChildProcess pid=${handle.pid} ${JSON.stringify(handle.spawnargs)}`);
      } else {
        lines.push(`  ${name}`);
      }
    } catch {
      lines.push(`  ${name}`);
    }
  }
  for (const r of proc._getActiveRequests?.() ?? []) {
    lines.push(`  request ${(r as { constructor?: { name?: string } })?.constructor?.name ?? typeof r}`);
  }
  for (const t of trackedTimers) {
    const timer = t.ref.deref() as { hasRef?: () => boolean; _destroyed?: boolean } | undefined;
    if (!timer || timer._destroyed || timer.hasRef?.() === false) continue;
    lines.push(`  ${t.kind} ${t.ms}ms created at\n${t.stack}`);
  }
  return lines.join("\n");
}

/**
 * Call once at the top of a fault test file. Once the file's tests are done nothing should keep
 * the process alive; a socket, server, timer or worker left behind makes `node --test` wait
 * forever without printing anything (CI then cancels the job at its time limit). If the process
 * is still alive `graceMs` after the last test, this prints what is still open and exits with an
 * error.
 */
export function failIfProcessLingers(graceMs = 20_000): void {
  trackLongTimers();
  after(() => {
    const watchdog = setTimeout(() => {
      console.error(
        `[fault] every test finished ${graceMs}ms ago but the process is still alive. Something was left open:\n` +
          describeActiveResources()
      );
      process.exit(1);
    }, graceMs);
    // Unref'd: it only fires when something else is still keeping the event loop alive.
    watchdog.unref();
  });
}

export async function freePort(): Promise<number> {
  const srv = net.createServer();
  srv.listen(0, "127.0.0.1");
  await once(srv, "listening");
  const port = (srv.address() as net.AddressInfo).port;
  await new Promise<void>((r) => srv.close(() => r()));
  return port;
}

// ---------------------------------------------------------------------------------------------
// Chaos proxy
// ---------------------------------------------------------------------------------------------

/**
 * Closes a socket with a TCP reset (RST) where that is safe, and with a plain close otherwise.
 *
 * `resetAndDestroy()` on a socket that has already been ended, while its FIN is still being
 * sent, fails with EINVAL, and Node (22 and 24) then leaves the TCP handle open but marked as
 * closing. Nothing notices until the process tries to exit: Node waits for that handle forever,
 * spinning in its exit cleanup after every test has passed. A proxied connection is in that
 * state for a moment whenever its other side has just closed, which is exactly when
 * `ChaosProxy.stop()` runs.
 */
export function resetSocket(sock: net.Socket): void {
  if (sock.destroyed) return;
  if (sock.writableEnded || typeof sock.resetAndDestroy !== "function") sock.destroy();
  else sock.resetAndDestroy();
}

/**
 * Transparent TCP proxy. `severAll()` resets every open connection (like a NAT timeout or a
 * Postgres failover), `setRefusing(true)` rejects new connections (Postgres down).
 */
export class ChaosProxy {
  private server: net.Server | null = null;
  private readonly pairs = new Set<{ client: net.Socket; upstream: net.Socket }>();
  private refusing = false;
  connectionsAccepted = 0;
  severed = 0;
  port = 0;

  private readonly targetHost: string;
  private readonly targetPort: number;

  constructor(targetHost: string, targetPort: number) {
    this.targetHost = targetHost;
    this.targetPort = targetPort;
  }

  async start(): Promise<void> {
    this.server = net.createServer((client) => {
      if (this.refusing) {
        client.destroy();
        return;
      }
      this.connectionsAccepted++;
      const upstream = net.createConnection({ host: this.targetHost, port: this.targetPort });
      const pair = { client, upstream };
      this.pairs.add(pair);
      const teardown = () => {
        client.destroy();
        upstream.destroy();
        this.pairs.delete(pair);
      };
      client.on("error", teardown).on("close", teardown);
      upstream.on("error", teardown).on("close", teardown);
      client.pipe(upstream);
      upstream.pipe(client);
    });
    this.server.listen(0, "127.0.0.1");
    await once(this.server, "listening");
    this.port = (this.server.address() as net.AddressInfo).port;
  }

  /** Rewrites a Postgres URL so it connects through this proxy. */
  wrapUrl(pgUrl: string): string {
    const u = new URL(pgUrl);
    u.hostname = "127.0.0.1";
    u.port = String(this.port);
    return u.toString();
  }

  get openConnections(): number {
    return this.pairs.size;
  }

  severAll(): number {
    let n = 0;
    for (const { client, upstream } of this.pairs) {
      resetSocket(client);
      upstream.destroy();
      n++;
    }
    this.pairs.clear();
    this.severed += n;
    return n;
  }

  setRefusing(refusing: boolean): void {
    this.refusing = refusing;
  }

  async stop(): Promise<void> {
    this.severAll();
    await new Promise<void>((r) => (this.server ? this.server.close(() => r()) : r()));
  }

  static forUrl(pgUrl: string): ChaosProxy {
    const { host, port } = parsePostgresUrl(pgUrl);
    return new ChaosProxy(host, port);
  }
}

// ---------------------------------------------------------------------------------------------
// Shape follower
// ---------------------------------------------------------------------------------------------

type Row = Record<string, string | null>;

export interface Msg {
  key?: string;
  offset?: string;
  value?: Row;
  headers: {
    operation?: string;
    control?: string;
    /** subquery shapes: "move-out" removes `tags` matching `patterns` from every row */
    event?: string;
    patterns?: { pos: number; value: string }[];
    tags?: string[];
    removed_tags?: string[];
  };
}

export type AnomalyKind = "duplicate-insert" | "orphan-update" | "orphan-delete" | "offset-regression";

export interface FollowerStats {
  requests: number;
  networkErrors: number;
  httpErrors: Record<number, number>;
  mustRefetch: number;
  /** insert for a key we already hold (duplicate delivery) */
  duplicateInserts: number;
  /** update/delete for a key we don't hold (lost insert) */
  orphanChanges: number;
  /**
   * change whose offset is not after the previous change's offset: the log went backwards or
   * repeated itself (a replayed commit). Unlike the two counters above, log compaction can never
   * explain this one (compaction may legitimately turn history into an insert for a row a
   * lagging client holds, or leave a delete for a row a new client never saw).
   */
  offsetRegressions: number;
  /** handle changed without an explicit must-refetch */
  silentHandleChanges: number;
  upToDate: number;
}

/**
 * Follows one shape over HTTP like a real client (initial sync, then live long-polls), but never
 * gives up: network errors are retried with backoff so the follower survives server crashes.
 * Every protocol anomaly is counted so tests can assert on them.
 */
export class ShapeFollower {
  readonly rows = new Map<string, Row>();
  readonly stats: FollowerStats = {
    requests: 0,
    networkErrors: 0,
    httpErrors: {},
    mustRefetch: 0,
    duplicateInserts: 0,
    orphanChanges: 0,
    offsetRegressions: 0,
    silentHandleChanges: 0,
    upToDate: 0,
  };
  private lastChangeOffset: [bigint, bigint] | null = null;
  /** subquery shapes: the reasons (tags) each row is in the shape; a row with none left is gone */
  private readonly rowTags = new Map<string, Set<string>>();
  /** the most recent 4xx/5xx (other than 409) this follower received, for failure messages */
  lastHttpError: { status: number; body: string; url: string } | null = null;
  handle: string | null = null;
  offset = "-1";
  lastUpToDateAt = 0;
  private stopped = false;
  private loop: Promise<void> | null = null;
  private abort: AbortController | null = null;

  private readonly baseUrl: () => string;
  private readonly table: string;
  private readonly extraParams: Record<string, string>;
  private readonly onChange: ((op: string, row: Row, receivedAt: number) => void) | undefined;
  private readonly onMessage: ((msg: Msg, requestOffset: string) => void) | undefined;
  private readonly onAnomaly: ((kind: AnomalyKind, msg: Msg, at: { offset: string; requestOffset: string; live: boolean }) => void) | undefined;

  constructor(
    baseUrl: string | (() => string),
    table: string,
    extraParams: Record<string, string> = {},
    opts: {
      onChange?: (op: string, row: Row, receivedAt: number) => void;
      /** called for every message of every response, before it is applied (for tracing) */
      onMessage?: (msg: Msg, requestOffset: string) => void;
      /** called for every counted anomaly, with the message and where in the log it arrived */
      onAnomaly?: (kind: AnomalyKind, msg: Msg, at: { offset: string; requestOffset: string; live: boolean }) => void;
    } = {}
  ) {
    this.baseUrl = typeof baseUrl === "string" ? () => baseUrl : baseUrl;
    this.table = table;
    this.extraParams = extraParams;
    this.onChange = opts.onChange;
    this.onAnomaly = opts.onAnomaly;
    this.onMessage = opts.onMessage;
  }

  start(): this {
    this.loop = this.run();
    return this;
  }

  async stop(): Promise<void> {
    this.stopped = true;
    this.abort?.abort();
    await this.loop?.catch(() => {});
  }

  private reset(): void {
    this.rows.clear();
    this.rowTags.clear();
    this.lastChangeOffset = null;
    this.handle = null;
    this.offset = "-1";
  }

  private async run(): Promise<void> {
    let backoff = 50;
    while (!this.stopped) {
      const requestOffset = this.offset;
      const params = new URLSearchParams({ table: this.table, offset: this.offset, replica: "full", ...this.extraParams });
      if (this.handle) params.set("handle", this.handle);
      if (this.offset !== "-1" && this.lastUpToDateAt > 0) params.set("live", "true");
      this.abort = new AbortController();
      const timer = setTimeout(() => this.abort?.abort(), 30_000);
      let res: Response;
      this.stats.requests++;
      try {
        res = await fetch(`${this.baseUrl()}/v1/shape?${params}`, { signal: this.abort.signal });
      } catch {
        clearTimeout(timer);
        if (this.stopped) return;
        this.stats.networkErrors++;
        await sleep(backoff);
        backoff = Math.min(backoff * 2, 1000);
        continue;
      }
      let body: Msg[] = [];
      try {
        const text = await res.text();
        body = text ? (JSON.parse(text) as Msg[]) : [];
      } catch {
        clearTimeout(timer);
        if (this.stopped) return;
        this.stats.networkErrors++;
        await sleep(backoff);
        continue;
      }
      clearTimeout(timer);
      backoff = 50;

      if (res.status === 409) {
        this.stats.mustRefetch++;
        this.reset();
        continue;
      }
      if (res.status >= 400) {
        this.stats.httpErrors[res.status] = (this.stats.httpErrors[res.status] ?? 0) + 1;
        this.lastHttpError = { status: res.status, body: JSON.stringify(body).slice(0, 300), url: `offset=${requestOffset} handle=${params.get("handle")} live=${params.has("live")}` };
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

      for (const m of body) {
        this.onMessage?.(m, requestOffset);
        if (m.headers.control === "must-refetch") {
          this.stats.mustRefetch++;
          this.reset();
          break;
        }
        if (m.headers.control === "up-to-date") {
          this.stats.upToDate++;
          this.lastUpToDateAt = Date.now();
          continue;
        }
        if (m.headers.event === "move-out") {
          // Same rule as the Electric client: drop every tag a pattern matches, and drop the
          // row when its last tag goes.
          const patterns = m.headers.patterns ?? [];
          for (const [key, tags] of [...this.rowTags]) {
            for (const tag of [...tags]) {
              const parts = tag.split("|");
              if (patterns.some((p) => parts[p.pos] === p.value)) tags.delete(tag);
            }
            if (tags.size === 0) {
              this.rowTags.delete(key);
              this.rows.delete(key);
            }
          }
          continue;
        }
        if (!m.key || !m.headers.operation) continue;
        if (this.onChange && m.value && this.lastUpToDateAt > 0) this.onChange(m.headers.operation, m.value, Date.now());
        if (typeof m.offset === "string" && /^\d+_\d+$/.test(m.offset)) {
          const [tx, op] = m.offset.split("_").map((x) => BigInt(x)) as [bigint, bigint];
          const last = this.lastChangeOffset;
          if (last && (tx < last[0] || (tx === last[0] && op <= last[1]))) {
            this.stats.offsetRegressions++;
            this.onAnomaly?.("offset-regression", m, { offset: this.offset, requestOffset, live: params.has("live") });
          }
          this.lastChangeOffset = [tx, op];
        }
        switch (m.headers.operation) {
          case "insert":
            if (this.rows.has(m.key)) {
              this.stats.duplicateInserts++;
              this.onAnomaly?.("duplicate-insert", m, { offset: this.offset, requestOffset, live: params.has("live") });
            }
            this.rows.set(m.key, { ...(m.value ?? {}) });
            this.applyTags(m);
            break;
          case "update": {
            const prev = this.rows.get(m.key);
            if (!prev) {
              this.stats.orphanChanges++;
              this.onAnomaly?.("orphan-update", m, { offset: this.offset, requestOffset, live: params.has("live") });
            }
            this.rows.set(m.key, { ...(prev ?? {}), ...(m.value ?? {}) });
            this.applyTags(m);
            break;
          }
          case "delete":
            this.rowTags.delete(m.key);
            if (!this.rows.delete(m.key)) {
              this.stats.orphanChanges++;
              this.onAnomaly?.("orphan-delete", m, { offset: this.offset, requestOffset, live: params.has("live") });
            }
            break;
        }
      }
    }
  }

  private applyTags(m: Msg): void {
    if (!m.key || (!m.headers.tags && !m.headers.removed_tags)) return;
    const tags = this.rowTags.get(m.key) ?? new Set<string>();
    for (const t of m.headers.removed_tags ?? []) tags.delete(t);
    for (const t of m.headers.tags ?? []) tags.add(t);
    if (tags.size > 0) this.rowTags.set(m.key, tags);
    else this.rowTags.delete(m.key);
  }

  /** Rows keyed by primary key column value, for comparison with Postgres. */
  snapshotById(idCol = "id"): Map<string, Row> {
    const out = new Map<string, Row>();
    for (const row of this.rows.values()) out.set(String(row[idCol]), row);
    return out;
  }
}

// ---------------------------------------------------------------------------------------------
// Postgres helpers
// ---------------------------------------------------------------------------------------------

export async function pgConnect(url: string): Promise<PostgresWireClient> {
  const c = PostgresWireClient.fromUrl(url, false);
  await c.connect();
  return c;
}

export async function pgRowsById(pg: PostgresWireClient, table: string, idCol = "id"): Promise<Map<string, Row>> {
  const [res] = await pg.query(`SELECT * FROM ${table}`);
  const out = new Map<string, Row>();
  for (const r of res!.rows) out.set(String(r[idCol]), r);
  return out;
}

/** Returns a human-readable diff (empty string when equal). */
export function diffRows(expected: Map<string, Row>, actual: Map<string, Row>, limit = 5): string {
  const lines: string[] = [];
  for (const [id, row] of expected) {
    const got = actual.get(id);
    if (!got) lines.push(`missing id=${id} expected=${JSON.stringify(row)}`);
    else if (JSON.stringify(sortKeys(row)) !== JSON.stringify(sortKeys(got)))
      lines.push(`stale id=${id} expected=${JSON.stringify(row)} got=${JSON.stringify(got)}`);
  }
  for (const id of actual.keys()) if (!expected.has(id)) lines.push(`extra id=${id} got=${JSON.stringify(actual.get(id))}`);
  return lines.length ? `${lines.length} differences:\n  ${lines.slice(0, limit).join("\n  ")}` : "";
}

function sortKeys(r: Row): Row {
  return Object.fromEntries(Object.entries(r).sort(([a], [b]) => (a < b ? -1 : 1)));
}

/**
 * Background writer: random multi-statement transactions of inserts/updates/deletes against
 * `table (id int primary key, grp int, val text, n int)`. Connects directly (not via the proxy).
 */
export class RandomWriter {
  committedTx = 0;
  failedTx = 0;
  private stopped = false;
  private loop: Promise<void> | null = null;
  private pg: PostgresWireClient | null = null;
  private seq = 0;

  private readonly url: string;
  private readonly table: string;
  private readonly opts: { idSpace: number; maxOpsPerTx: number; pauseMs: number };

  constructor(url: string, table: string, opts: Partial<{ idSpace: number; maxOpsPerTx: number; pauseMs: number }> = {}) {
    this.url = url;
    this.table = table;
    this.opts = { idSpace: 200, maxOpsPerTx: 5, pauseMs: 5, ...opts };
  }

  start(): this {
    this.loop = this.run();
    return this;
  }

  async stop(): Promise<void> {
    this.stopped = true;
    await this.loop;
    await this.pg?.close().catch(() => {});
  }

  private async run(): Promise<void> {
    this.pg = await pgConnect(this.url);
    while (!this.stopped) {
      const stmts: string[] = [];
      const nOps = 1 + Math.floor(Math.random() * this.opts.maxOpsPerTx);
      for (let k = 0; k < nOps; k++) {
        const id = 1 + Math.floor(Math.random() * this.opts.idSpace);
        const grp = Math.floor(Math.random() * 4);
        const val = `v${++this.seq}`;
        const r = Math.random();
        if (r < 0.5) {
          stmts.push(
            `INSERT INTO ${this.table} (id, grp, val, n) VALUES (${id}, ${grp}, '${val}', ${this.seq}) ON CONFLICT (id) DO UPDATE SET grp = EXCLUDED.grp, val = EXCLUDED.val, n = EXCLUDED.n`
          );
        } else if (r < 0.8) {
          stmts.push(`UPDATE ${this.table} SET val = '${val}', n = ${this.seq}, grp = ${grp} WHERE id = ${id}`);
        } else {
          stmts.push(`DELETE FROM ${this.table} WHERE id = ${id}`);
        }
      }
      try {
        await this.pg.query(`BEGIN; ${stmts.join("; ")}; COMMIT`);
        this.committedTx++;
      } catch {
        this.failedTx++;
        await this.pg.query("ROLLBACK").catch(() => {});
      }
      if (this.opts.pauseMs > 0) await sleep(this.opts.pauseMs);
    }
  }
}

// ---------------------------------------------------------------------------------------------
// electric-ts as a child process (for crash / restart tests)
// ---------------------------------------------------------------------------------------------

export interface ChildServerOptions {
  port: number;
  databaseUrl: string;
  sqlitePath: string;
  slotName: string;
  publicationName: string;
  env?: Record<string, string>;
  /** run another checkout's `src/cli.ts` (to compare revisions with the same test code) */
  repoRoot?: string;
}

export class ChildServer {
  proc: ChildProcess | null = null;
  starts = 0;
  output = "";
  readonly opts: ChildServerOptions;

  constructor(opts: ChildServerOptions) {
    this.opts = opts;
  }

  get url(): string {
    return `http://127.0.0.1:${this.opts.port}`;
  }

  async start(): Promise<void> {
    this.starts++;
    const runtime = process.execPath; // node or bun, whichever runs the tests
    const root = this.opts.repoRoot ?? REPO_ROOT;
    this.proc = spawn(runtime, [path.join(root, "src/cli.ts")], {
      cwd: root,
      env: {
        ...process.env,
        DATABASE_URL: this.opts.databaseUrl,
        SQLITE_PATH: this.opts.sqlitePath,
        PORT: String(this.opts.port),
        HOST: "127.0.0.1",
        ELECTRIC_INSECURE: "true",
        ELECTRIC_REPLICATION_SLOT: this.opts.slotName,
        ELECTRIC_PUBLICATION_NAME: this.opts.publicationName,
        ...this.opts.env,
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    const capture = (d: Buffer) => {
      this.output = (this.output + d.toString()).slice(-20_000);
      // FAULT_CHILD_LOG=/tmp/electric.log keeps the full child output for debugging
      if (process.env.FAULT_CHILD_LOG) appendFileSync(process.env.FAULT_CHILD_LOG, d);
    };
    this.proc.stdout?.on("data", capture);
    this.proc.stderr?.on("data", capture);
    await waitUntil(
      "child electric-ts to become healthy",
      async () => {
        if (this.proc?.exitCode !== null) throw new Error(`electric-ts exited early:\n${this.output}`);
        try {
          const r = await fetch(`${this.url}/v1/health`);
          return r.status === 200;
        } catch {
          return false;
        }
      },
      20_000,
      50
    );
  }

  /** SIGKILL: no shutdown hooks, no flushes — a power cut / OOM kill. */
  async kill(signal: NodeJS.Signals = "SIGKILL"): Promise<void> {
    const p = this.proc;
    // A process that died from a signal has `exitCode === null` and `signalCode` set.
    if (!p || p.exitCode !== null || p.signalCode !== null) return;
    const exited = once(p, "exit");
    p.kill(signal);
    // Clear the timer once the child is gone: a pending 15 s timer kept the test process alive
    // that long after its last test.
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timedOut = new Promise<void>((r) => {
      timer = setTimeout(r, 15_000);
    });
    await Promise.race([exited, timedOut]);
    clearTimeout(timer);
    if (p.exitCode === null && p.signalCode === null) {
      p.kill("SIGKILL");
      await exited;
    }
  }
}

/** Drops a replication slot (retrying while the walsender is still releasing it) and publication. */
export async function dropSlotAndPublication(pg: PostgresWireClient, slot: string, publication: string): Promise<void> {
  for (let i = 0; i < 20; i++) {
    try {
      await pg.query(
        `SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = '${slot}' AND active_pid IS NOT NULL`
      );
      await pg.query(`SELECT pg_drop_replication_slot('${slot}') FROM pg_replication_slots WHERE slot_name = '${slot}'`);
      break;
    } catch {
      await sleep(100);
    }
  }
  await pg.query(`DROP PUBLICATION IF EXISTS "${publication}"`).catch(() => {});
}
