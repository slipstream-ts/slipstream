/** Sustained churn against a disposable Postgres database, with a separate CLI process. */
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { parseArgs } from "node:util";
import { BenchFollower, sampleWalLag, sleep } from "./eval-lib.ts";
import { closePg, pgQuery, spawnServer, type BenchServer } from "./pg-support.ts";

const { values } = parseArgs({ options: {
  seconds: { type: "string", default: "86400" },
  restart: { type: "string", default: "21600" },
  wave: { type: "string", default: "8" },
  cap: { type: "string", default: "512" },
  interval: { type: "string", default: "5000" },
  src: { type: "string", default: "src" },
}});
function positive(value: string) {
  const n = Number(value);
  assert(Number.isSafeInteger(n) && n > 0, "Expected a positive integer");
  return n;
}
const seconds = positive(values.seconds);
const restart = positive(values.restart);
const wave = positive(values.wave);
const cap = positive(values.cap);
const interval = positive(values.interval);
assert(wave < cap, "Leave room for the persistent follower");
delete process.env.SLIPSTREAM_PORT; // Let spawnServer select its private port.
const dir = mkdtempSync(path.join(tmpdir(), "ets-churn-"));
const table = "churn_" + process.pid + "_" + Date.now().toString(36);
const opts = {
  sqlitePath: path.join(dir, "state.sqlite"), slotName: table,
  publicationName: table, keepStateOnStop: true,
};
const env = {
  SLIPSTREAM_LIVE_MAX_QUERIES: String(cap),
  SLIPSTREAM_LIVE_QUERY_GRACE_MS: process.env.SLIPSTREAM_LIVE_QUERY_GRACE_MS ?? "5000",
  SLIPSTREAM_DRAIN_TIMEOUT_MS: "1000",

};
let server: BenchServer | undefined;
let stopping = false;
process.once("SIGINT", () => { stopping = true; });
process.once("SIGTERM", () => { stopping = true; });
const followers = new Set<BenchFollower>();
function follow(where: string) {
  const f = new BenchFollower(server!.url, table, { where }, { transport: "sse" }).start();
  followers.add(f);
  return f;
}
function atVersion(follower: BenchFollower, id: number, version: number): boolean {
  const row = follower.rows.values().next().value;
  return follower.rows.size === 1 && row?.id === String(id) && row.version === String(version);
}
async function until(ok: () => boolean, stage: string) {
  const deadline = Date.now() + 30000;
  while (!ok()) {
    if (Date.now() >= deadline || server!.proc.exitCode !== null || server!.proc.signalCode) {
      throw new Error("Server exited or timed out during " + stage);
    }
    await sleep(10);
  }
}
function diskBytes() {
  return ["", "-wal", "-shm"].reduce((sum, suffix) =>
    sum + (statSync(opts.sqlitePath + suffix, { throwIfNoEntry: false })?.size ?? 0), 0);
}
try {
  await pgQuery(`CREATE TABLE ${table} (id integer PRIMARY KEY, version integer NOT NULL);
    INSERT INTO ${table} VALUES (1,0),(2,0)`);
  server = await spawnServer(values.src, env, opts);
  const persistent = follow("id = 1");
  await until(() => persistent.firstUpToDateAt > 0, "initial sync");
  assert(atVersion(persistent, 1, 0), "wrong initial row on persistent follower");
  const handle = persistent.handle;
  assert(handle);
  const start = Date.now();
  let nextRestart = start + restart * 1000;
  let seq = 0, restarts = 0;
  do {
    const tick = Date.now();
    if (tick >= nextRestart) {
      const port = server.port;
      await server.terminate();
      server = await spawnServer(values.src, env, { ...opts, port });
      restarts++;
      nextRestart = Date.now() + restart * 1000;
    }
    const fresh = Array.from({ length: wave }, (_, i) =>
      follow(`id = 2 AND id < ${3 + seq * wave + i}`));
    await until(() => fresh.every(f => f.firstUpToDateAt > 0), "admission");
    assert(fresh.every(f => atVersion(f, 2, seq)), "wrong initial row on fresh follower");
    const write = Date.now();
    seq++;
    await pgQuery(`UPDATE ${table} SET version = ${seq}`);
    const commit = Date.now();
    await until(() => atVersion(persistent, 1, seq) &&
      fresh.every(f => atVersion(f, 2, seq)), "delivery");
    const delivered = Date.now();
    assert.equal(persistent.handle, handle, "unexpected handle replacement");
    for (const f of followers) {
      const s = f.stats;
      assert.equal(s.mustRefetch + s.duplicateInserts + s.orphanChanges + s.silentHandleChanges, 0);
    }
    const wal = await sampleWalLag(pgQuery, opts.slotName);
    assert(wal.active);
    console.log(JSON.stringify({
      seq, restarts, elapsedMs: delivered - start, admissionAndRestartMs: write - tick,
      pgMs: commit - write, deliveryMs: delivered - commit,
      rssKiB: await server.rssKb(), anonKiB: await server.anonRssKb(),
      diskBytes: diskBytes(), lagBytes: wal.walLagBytes, retainedWalBytes: wal.retainedWalBytes,
      freshHttpErrors: fresh.map(f => f.stats.httpErrors).filter(e => Object.keys(e).length),
      freshNetworkErrors: fresh.reduce((n, f) => n + f.stats.networkErrors, 0),
      persistentNetworkErrors: persistent.stats.networkErrors,
      persistentHttpErrors: persistent.stats.httpErrors,
    }));
    await Promise.all(fresh.map(f => f.stop()));
    for (const f of fresh) followers.delete(f);
    await sleep(Math.max(0, Math.min(start + seconds * 1000, tick + interval) - Date.now()));
  } while (!stopping && Date.now() < start + seconds * 1000);
} finally {
  await Promise.allSettled([...followers].map(f => f.stop()));
  await server?.terminate();
  try {
    for (let attempt = 0; attempt < 50; attempt++) {
      const [slot] = await pgQuery(`SELECT active FROM pg_replication_slots WHERE slot_name = '${table}'`);
      if (!slot!.rows.length) break;
      if (slot!.rows[0]!.active !== "t") {
        await pgQuery(`SELECT pg_drop_replication_slot('${table}')`);
        break;
      }
      if (attempt === 49) {
        // Report it without throwing: a throw here would replace the error that ended the run.
        console.error("Slot still active " + table);
        process.exitCode = 1;
      }
      await sleep(100);
    }
    await pgQuery(`DROP PUBLICATION IF EXISTS ${table}; DROP TABLE IF EXISTS ${table}`);
  } finally {
    await closePg();
    rmSync(dir, { recursive: true, force: true });
  }
}
