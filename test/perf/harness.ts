/**
 * Measuring harness for the performance gate.
 *
 * A `PerfTarget` is the real server (`src/cli.ts`, as a child process) with a counting
 * proxy between it and Postgres. `measure()` runs a workload and reports what it cost
 * the server: statements sent to Postgres, CPU time, memory, disk, and how long other
 * requests had to wait. The workload itself runs in the test process and is not counted.
 */

import fs from "node:fs";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { LIVE_PG_URL } from "../live-pg.ts";
import { openAdmin, request, sleep, TargetServer, uniqueTag, type HttpResult } from "../security/harness.ts";
import { startPgProxy, type PgProxy } from "./pg-proxy.ts";

export interface Cost {
  wallMs: number;
  /** CPU time used by the server process, all threads. 10 ms resolution. */
  cpuMs: number;
  /** Statements the server sent to Postgres (simple queries and prepared executions). */
  statements: number;
  parses: number;
  connections: number;
  bytesToPg: number;
  bytesFromPg: number;
  /** Memory growth once the server has gone quiet again, MiB. */
  rssMb: number;
  /** Highest memory seen during the workload minus memory before it, MiB. */
  peakRssMb: number;
  /** Growth of the storage directory, bytes. */
  diskBytes: number;
  /** Slowest `/v1/health` answer while the workload ran, ms. */
  worstStallMs: number;
  /** The statements themselves, to explain a count that changed. */
  sql: string[];
  /** Statements of the server's periodic catalog check during the workload; not in `statements`. */
  catalogChecks: number;
}


export interface MeasureOptions {
  /** Poll `/v1/health` during the workload to measure stalls (default true). */
  watchHealth?: boolean;
  /** Wait for memory to stop moving before taking the "after" reading (default true). */
  settle?: boolean;
}

export class PerfTarget {
  /** The running server process. `restart()` replaces it. */
  server: TargetServer;
  readonly proxy: PgProxy;
  readonly admin: PostgresWireClient;
  private readonly env: Record<string, string>;

  private constructor(server: TargetServer, proxy: PgProxy, admin: PostgresWireClient, env: Record<string, string>) {
    this.server = server;
    this.proxy = proxy;
    this.admin = admin;
    this.env = env;
  }

  /** `https`: the environment gives the server a certificate, so its health is asked for over TLS. */
  static async start(env: Record<string, string> = { SLIPSTREAM_INSECURE: "true" }, opts: { https?: boolean } = {}): Promise<PerfTarget> {
    const admin = await openAdmin();
    const proxy = await startPgProxy(LIVE_PG_URL);
    try {
      const server = await TargetServer.start({ env, databaseUrl: proxy.url, https: opts.https });
      return new PerfTarget(server, proxy, admin, env);
    } catch (err) {
      await proxy.close();
      await admin.close().catch(() => {});
      throw err;
    }
  }

  get port(): number {
    return this.server.port;
  }

  /**
   * Ends the server (SIGTERM: a deploy, SIGKILL: a crash) and starts it again on the same
   * port, storage and replication slot. Returns how long it took to exit and how long the
   * new process took to answer `/v1/health` with 200.
   */
  async restart(signal: "SIGTERM" | "SIGKILL", whileDown?: () => Promise<void>): Promise<{ exitMs: number; startMs: number }> {
    const previous = this.server;
    const t0 = performance.now();
    await previous.end(signal);
    const t1 = performance.now();
    // What the database does while no server is running: the new process finds it waiting.
    await whileDown?.();
    const t2 = performance.now();
    this.server = await TargetServer.start({ env: this.env, databaseUrl: this.proxy.url, resume: previous });
    return { exitMs: t1 - t0, startMs: performance.now() - t2 };
  }

  /** GET against the server; `params` become the query string. */
  get(path: string, params: Record<string, string> = {}, timeoutMs = 30_000): Promise<HttpResult> {
    const query = new URLSearchParams(params).toString();
    return request(this.server.port, query ? `${path}?${query}` : path, { timeoutMs });
  }

  /** Waits until the server's memory and CPU have stopped moving. */
  async settle(): Promise<void> {
    let lastRss = this.server.rssMb();
    let lastCpu = this.server.cpuMs();
    let calm = 0;
    for (let i = 0; i < 200 && calm < 4; i++) {
      await sleep(50);
      const rss = this.server.rssMb();
      const cpu = this.server.cpuMs();
      calm = Math.abs(rss - lastRss) < 1 && cpu === lastCpu ? calm + 1 : 0;
      lastRss = rss;
      lastCpu = cpu;
    }
  }

  async measure<T>(workload: () => Promise<T>, opts: MeasureOptions = {}): Promise<{ result: T; cost: Cost }> {
    await this.settle();
    this.proxy.drainStatements();
    const pgBefore = this.proxy.counts();
    const rssBefore = this.server.rssMb();
    const cpuBefore = this.server.cpuMs();
    const diskBefore = dirBytes(this.server.storageDir);
    let peakRss = rssBefore;
    let worstStallMs = 0;
    let watching = true;
    const watcher = (async () => {
      while (watching) {
        if (opts.watchHealth !== false) {
          const health = await this.server.health(10_000);
          worstStallMs = Math.max(worstStallMs, health.ok ? health.ms : 10_000);
        }
        peakRss = Math.max(peakRss, this.server.rssMb());
        await sleep(20);
      }
    })();
    const startedAt = performance.now();
    let result: T;
    try {
      result = await workload();
    } finally {
      watching = false;
      await watcher;
    }
    const wallMs = performance.now() - startedAt;
    if (opts.settle !== false) await this.settle();
    const pgAfter = this.proxy.counts();
    return {
      result,
      cost: {
        wallMs,
        cpuMs: this.server.cpuMs() - cpuBefore,
        statements: pgAfter.statements - pgBefore.statements,
        parses: pgAfter.parses - pgBefore.parses,
        connections: pgAfter.connections - pgBefore.connections,
        bytesToPg: pgAfter.bytesToPg - pgBefore.bytesToPg,
        bytesFromPg: pgAfter.bytesFromPg - pgBefore.bytesFromPg,
        rssMb: this.server.rssMb() - rssBefore,
        peakRssMb: Math.max(peakRss, this.server.rssMb()) - rssBefore,
        diskBytes: dirBytes(this.server.storageDir) - diskBefore,
        worstStallMs,
        sql: this.proxy.drainStatements(),
        catalogChecks: pgAfter.catalogChecks - pgBefore.catalogChecks,
      },
    };
  }

  async stop(): Promise<void> {
    // A graceful stop first, so that a profiler attached to the server (--cpu-prof) can write its file.
    await this.server.stop().catch(() => {});
    await this.server.kill();
    await this.server.dropReplicationObjects(this.admin).catch(() => {});
    await this.proxy.close();
    await this.admin.close().catch(() => {});
  }
}

function dirBytes(dir: string): number {
  let total = 0;
  try {
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const full = `${dir}/${entry.name}`;
      if (entry.isDirectory()) total += dirBytes(full);
      else if (entry.isFile()) total += fs.statSync(full).size;
    }
  } catch {
    // the directory can vanish while the server shuts down
  }
  return total;
}

/** A table name no other run uses. */
export function tableName(prefix: string): string {
  return `perf_${prefix}_${uniqueTag()}`;
}

export interface LogMessage {
  headers?: { operation?: string; control?: string };
  key?: string;
  value?: Record<string, unknown>;
}

export interface LogCursor {
  handle: string;
  offset: string;
  /** The `electric-cursor` of the last live response, echoed on the next one. */
  live: string;
  /** Data messages received so far (inserts, updates, deletes). */
  rows: number;
  bytes: number;
}

export type ShapeCursor = LogCursor;

const SHAPE = "/v1/shape";

/** Reads a shape (or, with `route`, a live query) from the start until the server says it is up to date. */
/** The body of the 400 a new shape got while 64 other snapshots were in flight, before #163 was fixed. */
export const TOO_MANY_AT_ONCE = /Too many concurrent .*snapshots in flight/;

export async function syncShape(target: PerfTarget, params: Record<string, string>, route = SHAPE): Promise<LogCursor> {
  const cursor: LogCursor = { handle: "", offset: "-1", live: "", rows: 0, bytes: 0 };
  for (let i = 0; i < 10_000; i++) {
    const res = await target.get(route, {
      ...params,
      offset: cursor.offset,
      ...(cursor.handle ? { handle: cursor.handle } : {}),
    });
    if (res.status !== 200) throw new Error(`${route} failed with ${res.status}: ${res.body.slice(0, 300)}`);
    absorb(cursor, res);
    if ("electric-up-to-date" in res.headers) return cursor;
  }
  throw new Error(`${route} never became up to date`);
}

function absorb(cursor: LogCursor, res: HttpResult, seen?: (message: LogMessage) => void): void {
  cursor.handle = res.headers["electric-handle"] ?? cursor.handle;
  cursor.offset = res.headers["electric-offset"] ?? cursor.offset;
  cursor.live = res.headers["electric-cursor"] ?? cursor.live;
  cursor.bytes += res.body.length;
  if (!res.body) return;
  for (const message of JSON.parse(res.body) as LogMessage[]) {
    if (message.headers?.operation) cursor.rows++;
    seen?.(message);
  }
}

/** Long-polls until `done` returns true for a message, or for the cursor after a batch. */
export async function followUntil(
  target: PerfTarget,
  params: Record<string, string>,
  cursor: LogCursor,
  done: (message: LogMessage | undefined, cursor: LogCursor) => boolean,
  route = SHAPE
): Promise<void> {
  const deadline = Date.now() + 60_000;
  let finished = done(undefined, cursor);
  while (!finished) {
    if (Date.now() > deadline) throw new Error(`${route}: the awaited change did not arrive in 60 s`);
    const res = await target.get(
      route,
      { ...params, offset: cursor.offset, handle: cursor.handle, live: "true", ...(cursor.live ? { cursor: cursor.live } : {}) },
      40_000
    );
    if (res.status !== 200 && res.status !== 204) throw new Error(`${route} long-poll failed with ${res.status}: ${res.body.slice(0, 300)}`);
    absorb(cursor, res, (message) => {
      if (done(message, cursor)) finished = true;
    });
    if (done(undefined, cursor)) finished = true;
  }
}

/** Long-polls until `rows` more data messages have arrived. */
export function followShape(target: PerfTarget, params: Record<string, string>, cursor: LogCursor, rows: number, route = SHAPE): Promise<void> {
  const goal = cursor.rows + rows;
  return followUntil(target, params, cursor, (_message, c) => c.rows >= goal, route);
}

/** Smallest of several CPU readings: the least disturbed run is the best estimate. */
export function least(values: number[]): number {
  return Math.min(...values);
}
