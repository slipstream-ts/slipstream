/**
 * Memory profile for small machines (issue #6).
 *
 *   DATABASE_URL=postgres://postgres:password@127.0.0.1:5432/electric \
 *     node scripts/mem-profile.ts [--rows 200000] [--shapes 5000] [--heap dir]
 *
 * Spawns the server in a child process and samples its RSS from /proc (Linux)
 * every 25 ms, so peaks during snapshots and WAL bursts are captured.
 * Phases: idle -> one large initial snapshot -> N small shapes -> a WAL burst.
 */
import { fork } from "node:child_process";
import { mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { parseArgs } from "node:util";
import { PostgresWireClient } from "../src/pg/wire.ts";

const { values: args } = parseArgs({
  options: {
    rows: { type: "string", default: "200000" },
    shapes: { type: "string", default: "5000" },
    burst: { type: "string", default: "20000" },
    heap: { type: "string" },
    concurrency: { type: "string", default: "50" },
    "idle-wait": { type: "string", default: "35" },
  },
});
const ROWS = Number(args.rows);
const SHAPES = Number(args.shapes);
const BURST = Number(args.burst);
const CONC = Number(args.concurrency);
const DATABASE_URL =
  process.env.DATABASE_URL ?? "postgres://postgres:password@127.0.0.1:5432/electric";

const mb = (n: number) => (n / 1024 / 1024).toFixed(1);

async function sql(q: string): Promise<void> {
  const c = PostgresWireClient.fromUrl(DATABASE_URL);
  await c.connect();
  try {
    await c.query(q);
  } finally {
    await c.close();
  }
}

console.log(`seeding ${ROWS} rows into memprof_items ...`);
await sql(`
  DROP TABLE IF EXISTS memprof_items;
  CREATE TABLE memprof_items (
    id bigint PRIMARY KEY,
    bucket int NOT NULL,
    title text NOT NULL,
    body text NOT NULL,
    price numeric(10,2) NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
  );
  INSERT INTO memprof_items (id, bucket, title, body, price)
    SELECT g, g % ${Math.max(SHAPES, 1)}, 'item ' || g, repeat(md5(g::text), 4), (g % 1000) / 7.0
    FROM generate_series(1, ${ROWS}) g;
  ANALYZE memprof_items;
`);

// A file, not ":memory:": an in-memory SQLite database would count the whole
// shape log as process memory and swamp every other number.
const sqlitePath =
  process.env.SQLITE_PATH ?? path.join(mkdtempSync(path.join(tmpdir(), "memprof-")), "shapes.sqlite");

const child = fork(new URL("./mem-profile-server.ts", import.meta.url), [], {
  env: { ...process.env, DATABASE_URL, SQLITE_PATH: sqlitePath },
  execArgv: ["--expose-gc", ...(process.env.MEMPROF_NODE_FLAGS?.split(" ").filter(Boolean) ?? []), ...(process.env.MEMPROF_CPU_PROF ? ["--cpu-prof", `--cpu-prof-dir=${process.env.MEMPROF_CPU_PROF}`] : [])],
  stdio: ["ignore", "inherit", "inherit", "ipc"],
});

const pending = new Map<string, (m: any) => void>();
child.on("message", (m: any) => pending.get(m.type)?.(m));
const ask = (type: string, extra: object = {}) =>
  new Promise<any>((resolve) => {
    pending.set(type, resolve);
    child.send({ type, ...extra });
  });

const ready: { url: string } = await new Promise((r) => pending.set("ready", r));
const base = ready.url.replace(/\/$/, "");

let peak = 0;
let peakAnon = 0;
const procStatus = (field: string) => {
  try {
    const s = readFileSync(`/proc/${child.pid}/status`, "utf8");
    return Number(new RegExp(`${field}:\\s+(\\d+)`).exec(s)![1]) * 1024;
  } catch {
    return 0;
  }
};
const rssNow = () => procStatus("VmRSS");
const sampler = setInterval(() => {
  peak = Math.max(peak, rssNow());
  peakAnon = Math.max(peakAnon, procStatus("RssAnon"));
}, 25);

const results: Array<Record<string, string>> = [];
async function phase(name: string, fn: () => Promise<void>) {
  peak = rssNow();
  peakAnon = procStatus("RssAnon");
  const t0 = performance.now();
  await fn();
  const ms = performance.now() - t0;
  const m = await ask("mem");
  const row = {
    phase: name,
    "time s": (ms / 1000).toFixed(1),
    "peak RSS MB": mb(peak),
    "settled RSS MB": mb(rssNow()),
    "peak anon MB": mb(peakAnon),
    "settled anon MB": mb(procStatus("RssAnon")),
    "file-backed MB": mb(procStatus("RssFile")),
    "heap used MB": mb(m.heapUsed),
    "heap total MB": mb(m.heapTotal),
    "external MB": mb(m.external + m.arrayBuffers),
  };
  results.push(row);
  console.log(JSON.stringify(row));
  if (args.heap) await ask("heap", { path: `${args.heap}/${name}.heapsnapshot` });
}

async function drainShape(params: string): Promise<{ handle: string; offset: string }> {
  let offset = "-1";
  let handle = "";
  for (;;) {
    const url = `${base}/v1/shape?${params}&offset=${offset}${handle ? `&handle=${handle}` : ""}`;
    const res = await fetch(url);
    if (!res.ok) throw new Error(`${res.status} ${await res.text()}`);
    await res.arrayBuffer();
    handle = res.headers.get("electric-handle")!;
    offset = res.headers.get("electric-offset")!;
    if (res.headers.get("electric-up-to-date") !== null) return { handle, offset };
  }
}

await phase("idle", async () => {});

let big = { handle: "", offset: "" };
await phase(`snapshot-${ROWS}-rows`, async () => {
  big = await drainShape("table=memprof_items");
});

await phase(`${SHAPES}-shapes`, async () => {
  let next = 0;
  const workers = Array.from({ length: CONC }, async () => {
    while (next < SHAPES) {
      const i = next++;
      await drainShape(`table=memprof_items&where=${encodeURIComponent(`bucket = ${i}`)}`);
    }
  });
  await Promise.all(workers);
});

await phase(`wal-burst-${BURST}-updates`, async () => {
  // Follow the big shape live and stop once all BURST updates have arrived.
  let { handle, offset } = big;
  const update = sql(`UPDATE memprof_items SET price = price + 1 WHERE id <= ${BURST}`);
  let seen = 0;
  const deadline = Date.now() + 300_000;
  while (seen < BURST && Date.now() < deadline) {
    const res = await fetch(
      `${base}/v1/shape?table=memprof_items&handle=${handle}&offset=${offset}&live=true`
    );
    if (!res.ok) throw new Error(`${res.status} ${await res.text()}`);
    const body = (await res.json()) as Array<{ headers?: { operation?: string } }>;
    // Auto-compaction may fold an update into the row's insert, so count both.
    seen += body.filter((m) => m.headers?.operation === "update" || m.headers?.operation === "insert").length;
    if (process.env.MEMPROF_DEBUG) console.error(res.headers.get("electric-offset"), body.length, seen, JSON.stringify(body[0]).slice(0, 200));
    handle = res.headers.get("electric-handle")!;
    offset = res.headers.get("electric-offset")!;
  }
  await update;
});

if (Number(args["idle-wait"]) > 0) {
  await phase(`idle-${args["idle-wait"]}s-after`, async () => {
    await new Promise((r) => setTimeout(r, Number(args["idle-wait"]) * 1000));
  });
}

clearInterval(sampler);
if (process.env.MEMPROF_SMAPS) {
  const smaps = readFileSync(`/proc/${child.pid}/smaps`, "utf8").split(/\n(?=[0-9a-f]+-[0-9a-f]+ )/);
  const rows = smaps
    .map((block) => {
      const head = block.split("\n")[0]!;
      const rss = Number(/\nRss:\s+(\d+)/.exec(block)?.[1] ?? 0);
      const anon = Number(/\nAnonymous:\s+(\d+)/.exec(block)?.[1] ?? 0);
      return { head: head.slice(0, 110), rssMB: +(rss / 1024).toFixed(1), anonMB: +(anon / 1024).toFixed(1) };
    })
    .sort((a, b) => b.rssMB - a.rssMB);
  console.table(rows.slice(0, 8));
  const anonTotal = rows.reduce((n, r) => n + r.anonMB, 0);
  const small = rows.filter((r) => r.rssMB < 2);
  console.log(`anon total ${anonTotal.toFixed(1)} MB across ${rows.length} mappings; ${small.length} mappings < 2 MB hold ${small.reduce((n, r) => n + r.anonMB, 0).toFixed(1)} MB`);
}
console.table(results);
child.send({ type: "stop" });
await sql(`DROP TABLE IF EXISTS memprof_items; SELECT pg_drop_replication_slot('electric_ts_memprof_slot') FROM pg_replication_slots WHERE slot_name = 'electric_ts_memprof_slot'; DROP PUBLICATION IF EXISTS electric_ts_memprof_pub;`).catch(() => {});
process.exit(0);
