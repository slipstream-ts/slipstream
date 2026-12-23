/**
 * Postgres-backed benchmark helpers: run slipstream-ts (any checkout's src/) as a child process,
 * a shared admin connection, and a pool of live long-poll followers that record delivery latency.
 */

import { execSync, spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { PostgresWireClient } from "../src/pg/wire.ts";

export const pgUrl = process.env.DATABASE_URL ?? "postgresql://postgres:password@127.0.0.1:5432/electric";

let admin: PostgresWireClient | null = null;

export async function pgQuery(sql: string) {
  if (!admin) {
    admin = PostgresWireClient.fromUrl(pgUrl, false);
    await admin.connect();
  }
  return admin.query(sql);
}

export async function closePg(): Promise<void> {
  await admin?.close().catch(() => {});
  admin = null;
}

export async function pgVersion(): Promise<string | null> {
  try {
    const [res] = await pgQuery("SHOW server_version");
    return res!.rows[0]!.server_version ?? null;
  } catch {
    return null;
  }
}

async function freePort(): Promise<number> {
  const srv = net.createServer().listen(0, "127.0.0.1");
  await once(srv, "listening");
  const port = (srv.address() as net.AddressInfo).port;
  await new Promise<void>((r) => srv.close(() => r()));
  return port;
}

/**
 * Anonymous (heap/stack) resident memory. Excludes file-backed pages such as SQLite's mmap of
 * its database file, which grow with the file and are reclaimable, so this is the leak signal.
 */
function anonRssKbOf(pid: number): number {
  try {
    const m = /RssAnon:\s+(\d+) kB/.exec(readFileSync(`/proc/${pid}/status`, "utf8"));
    return m ? Number(m[1]) : NaN;
  } catch {
    return NaN; // only available on Linux
  }
}

function rssKbOf(pid: number): number {
  try {
    const status = readFileSync(`/proc/${pid}/status`, "utf8");
    const m = /VmRSS:\s+(\d+) kB/.exec(status);
    if (m) return Number(m[1]);
  } catch {
    // not Linux: fall through to ps
  }
  try {
    return Number(execSync(`ps -o rss= -p ${pid}`).toString().trim());
  } catch {
    return NaN;
  }
}

export interface BenchServer {
  url: string;
  port: number;
  proc: ChildProcess;
  slotName: string;
  publicationName: string;
  sqlitePath: string;
  rssKb(): Promise<number>;
  /** RssAnon on Linux (NaN elsewhere): excludes SQLite's file mmap. */
  anonRssKb(): Promise<number>;
  /** Kill with SIGTERM/SIGKILL without dropping slot/publication or deleting sqlitePath (for restart evals). */
  terminate(signal?: NodeJS.Signals): Promise<void>;
  stop(): Promise<void>;
}

export interface SpawnServerOptions {
  port?: number;
  sqlitePath?: string;
  slotName?: string;
  publicationName?: string;
  keepStateOnStop?: boolean;
}

/** Starts `<srcDir>/cli.ts` with a private (or reused) SQLite dir, slot and publication. */
export async function spawnServer(
  srcDir: string,
  env: Record<string, string> = {},
  opts: SpawnServerOptions = {}
): Promise<BenchServer> {
  const port = opts.port ?? (await freePort());
  const ownedDir = opts.sqlitePath ? null : mkdtempSync(path.join(tmpdir(), "electric-bench-srv-"));
  const sqlitePath = opts.sqlitePath ?? path.join(ownedDir!, "shapes.sqlite");
  const tag = `${process.pid}_${port}`;
  const slot = opts.slotName ?? `bench_slot_${tag}`;
  const pub = opts.publicationName ?? `bench_pub_${tag}`;
  const proc = spawn(process.execPath, [path.join(srcDir, "cli.ts")], {
    env: {
      ...process.env,
      DATABASE_URL: pgUrl,
      SQLITE_PATH: sqlitePath,
      PORT: String(port),
      HOST: "127.0.0.1",
      SLIPSTREAM_INSECURE: "true",
      SLIPSTREAM_REPLICATION_SLOT: slot,
      SLIPSTREAM_PUBLICATION_NAME: pub,
      // A/B runs this harness against older CLIs too. Give them the same private slot and publication.
      ELECTRIC_INSECURE: "true",
      ELECTRIC_REPLICATION_SLOT: slot,
      ELECTRIC_PUBLICATION_NAME: pub,
      ...env,
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  proc.stdout?.on("data", (d) => (output = (output + d).slice(-8000)));
  proc.stderr?.on("data", (d) => (output = (output + d).slice(-8000)));
  const url = `http://127.0.0.1:${port}`;
  const deadline = Date.now() + 20_000;
  for (;;) {
    if (proc.exitCode !== null) throw new Error(`slipstream-ts exited during startup:\n${output}`);
    try {
      if ((await fetch(`${url}/v1/health`)).status === 200) break;
    } catch {
      // not listening yet
    }
    if (Date.now() > deadline) {
      proc.kill("SIGKILL");
      throw new Error(`slipstream-ts did not become healthy:\n${output}`);
    }
    await new Promise((r) => setTimeout(r, 50));
  }
  const terminate = async (signal: NodeJS.Signals = "SIGTERM") => {
    if (proc.exitCode === null) {
      const exited = once(proc, "exit");
      proc.kill(signal);
      await Promise.race([exited, new Promise((r) => setTimeout(r, 5000))]);
      if (proc.exitCode === null) proc.kill("SIGKILL");
    }
  };
  return {
    url,
    port,
    proc,
    slotName: slot,
    publicationName: pub,
    sqlitePath,
    rssKb: async () => rssKbOf(proc.pid!),
    anonRssKb: async () => anonRssKbOf(proc.pid!),
    terminate,
    async stop() {
      await terminate("SIGTERM");
      if (!opts.keepStateOnStop) {
        for (let i = 0; i < 20; i++) {
          try {
            await pgQuery(`SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '${slot}' AND NOT active`);
            const [left] = await pgQuery(`SELECT 1 FROM pg_replication_slots WHERE slot_name = '${slot}'`);
            if (left!.rows.length === 0) break;
          } catch {
            // slot still in use; retry
          }
          await new Promise((r) => setTimeout(r, 100));
        }
        await pgQuery(`DROP PUBLICATION IF EXISTS "${pub}"`).catch(() => {});
        if (ownedDir) rmSync(ownedDir, { recursive: true, force: true });
      }
    },
  };
}

type Row = Record<string, string | null>;

/**
 * N clients that each do an initial sync then live long-polls. For every row inserted after
 * start, `latencyOf(row)` should return the commit-side timestamp (ms since epoch); the pool
 * records `now - timestamp` per client per row.
 */
export class LiveFollowerPool {
  readonly latencies: number[] = [];
  private readonly counts: number[];
  private stopped = false;
  private readonly loops: Promise<void>[] = [];
  private readonly aborts: AbortController[] = [];
  private readonly baseUrl: string;
  private readonly table: string;
  private readonly n: number;
  private readonly sentAt: (row: Row) => number;
  private readonly params: Record<string, string>;

  constructor(baseUrl: string, table: string, n: number, sentAt: (row: Row) => number, params: Record<string, string> = {}) {
    this.baseUrl = baseUrl;
    this.table = table;
    this.n = n;
    this.sentAt = sentAt;
    this.params = params;
    this.counts = new Array(n).fill(0);
  }

  async start(): Promise<void> {
    const ready: Promise<void>[] = [];
    for (let i = 0; i < this.n; i++) {
      let markReady!: () => void;
      ready.push(new Promise<void>((r) => (markReady = r)));
      this.loops.push(this.follow(i, markReady));
    }
    await Promise.all(ready);
  }

  private async follow(idx: number, ready: () => void): Promise<void> {
    let offset = "-1";
    let handle: string | null = null;
    let live = false;
    const ac = new AbortController();
    this.aborts.push(ac);
    while (!this.stopped) {
      const qs = new URLSearchParams({ table: this.table, offset, ...this.params });
      if (handle) qs.set("handle", handle);
      if (live) qs.set("live", "true");
      let body: { headers: { control?: string; operation?: string }; value?: Row }[];
      let res: Response;
      try {
        res = await fetch(`${this.baseUrl}/v1/shape?${qs}`, { signal: ac.signal });
        body = (await res.json()) as typeof body;
      } catch {
        if (this.stopped) return;
        await new Promise((r) => setTimeout(r, 100));
        continue;
      }
      const now = Date.now();
      if (res.status === 409) {
        offset = "-1";
        handle = null;
        live = false;
        continue;
      }
      handle = res.headers.get("electric-handle") ?? handle;
      offset = res.headers.get("electric-offset") ?? offset;
      for (const m of body) {
        if (m.headers.operation === "insert" && m.value) {
          if (live) this.latencies.push(now - this.sentAt(m.value));
          this.counts[idx]!++;
        }
        if (m.headers.control === "up-to-date" && !live) {
          live = true;
          ready();
        }
      }
    }
  }

  async waitForRows(minRows: number, timeoutMs: number): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (this.counts.some((c) => c < minRows)) {
      if (Date.now() > deadline) throw new Error(`followers stuck at ${this.counts.join(",")} / ${minRows} rows`);
      await new Promise((r) => setTimeout(r, 20));
    }
  }

  async stop(): Promise<void> {
    this.stopped = true;
    for (const a of this.aborts) a.abort();
    await Promise.allSettled(this.loops);
  }
}
