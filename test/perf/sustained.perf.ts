/**
 * Sustained load and restarts: the workload of the chaos soak, measured.
 *
 * One table, 43 shapes on it (one per tenant plus three wider ones), 120 clients
 * long-polling over keep-alive connections, and a writer whose transactions insert a row,
 * move a row between two shapes and change a row in place. The benchmarks elsewhere in
 * this directory measure one thing at a time; this one answers "how many writes a second
 * can one core carry, and what does a crash or a deploy cost while it does".
 */

import assert from "node:assert/strict";
import http from "node:http";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { openAdmin, sleep } from "../security/harness.ts";
import { calibrate, flush, gate, knownGap, limit } from "./baseline.ts";
import { PerfTarget, syncShape, tableName, type Cost, type LogCursor } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const TENANTS = 40;
const SEED_ROWS = 5_000;
const CLIENTS = 120;
/** Healthy paths must not hold up other requests for longer than this. */
const STALL_LIMIT_MS = 500;
/** Where a path that is known to stall has to get to. */
const STALL_TARGET_MS = 150;

interface Reply {
  status: number;
  headers: http.IncomingHttpHeaders;
  body: string;
}

/**
 * Clients that follow shapes the way a browser does: long-poll, reconnect on errors,
 * refetch on 409. Each keeps the set of marker rows (`val = 'm<seq>'`) it has received.
 */
class Fleet {
  /** Marker sequence numbers each client has received. */
  readonly seen: Array<Set<number>>;
  /** Shape index of each client. */
  readonly shapeOf: number[];
  /** When each delivery of a marker arrived (performance.now), while `recording`. */
  readonly arrivals = new Map<number, number[]>();
  recording = false;
  polls = 0;
  /** Requests that got no answer or a 5xx (expected only around a restart). */
  errors = 0;
  /** 409 must-refetch answers: the client lost its place and had to start over. */
  refetches = 0;
  private readonly agent = new http.Agent({ keepAlive: true, maxSockets: Infinity });
  private readonly loops: Array<Promise<void>> = [];
  private stopped = false;
  private readonly target: PerfTarget;
  private readonly defs: Array<Record<string, string>>;

  constructor(target: PerfTarget, defs: Array<Record<string, string>>, cursors: LogCursor[], clients: number) {
    this.target = target;
    this.defs = defs;
    this.seen = Array.from({ length: clients }, () => new Set<number>());
    this.shapeOf = Array.from({ length: clients }, (_unused, c) => c % defs.length);
    for (let c = 0; c < clients; c++) this.loops.push(this.follow(c, { ...cursors[this.shapeOf[c]!]! }));
  }

  private get(params: Record<string, string>): Promise<Reply> {
    return new Promise((resolve) => {
      const req = http.get(
        { host: "127.0.0.1", port: this.target.port, path: `/v1/shape?${new URLSearchParams(params)}`, agent: this.agent },
        (res) => {
          const chunks: Buffer[] = [];
          res.on("data", (chunk: Buffer) => chunks.push(chunk));
          res.on("end", () => resolve({ status: res.statusCode ?? 0, headers: res.headers, body: Buffer.concat(chunks).toString() }));
          res.on("error", () => resolve({ status: 0, headers: {}, body: "" }));
        }
      );
      req.on("error", () => resolve({ status: 0, headers: {}, body: "" }));
    });
  }

  private async follow(client: number, cursor: LogCursor): Promise<void> {
    const def = this.defs[this.shapeOf[client]!]!;
    const seen = this.seen[client]!;
    while (!this.stopped) {
      const res = await this.get({
        ...def,
        handle: cursor.handle,
        offset: cursor.offset,
        live: "true",
        ...(cursor.live ? { cursor: cursor.live } : {}),
      });
      this.polls++;
      if (res.status === 409) {
        this.refetches++;
        const fresh = await syncShape(this.target, def).catch(() => undefined);
        if (fresh) Object.assign(cursor, fresh);
        continue;
      }
      if (res.status !== 200 && res.status !== 204) {
        if (this.stopped) return;
        this.errors++;
        await sleep(25);
        continue;
      }
      cursor.handle = String(res.headers["electric-handle"] ?? cursor.handle);
      cursor.offset = String(res.headers["electric-offset"] ?? cursor.offset);
      cursor.live = String(res.headers["electric-cursor"] ?? cursor.live);
      if (res.status !== 200) continue;
      const now = performance.now();
      for (const match of res.body.matchAll(/"val":"m(\d+)"/g)) {
        const seq = Number(match[1]);
        if (seen.has(seq)) continue;
        seen.add(seq);
        if (!this.recording) continue;
        const list = this.arrivals.get(seq);
        if (list) list.push(now);
        else this.arrivals.set(seq, [now]);
      }
    }
  }

  /**
   * True when every client on a tenant shape has every marker up to `upTo`. Marker `seq`
   * is inserted for tenant `seq % TENANTS` and never moves.
   */
  caughtUp(upTo: number): boolean {
    for (let c = 0; c < this.seen.length; c++) {
      const tenant = this.shapeOf[c]!;
      if (tenant >= TENANTS) continue;
      const expected = tenant === 0 ? Math.floor(upTo / TENANTS) : upTo >= tenant ? Math.floor((upTo - tenant) / TENANTS) + 1 : 0;
      if (this.seen[c]!.size < expected) return false;
    }
    return true;
  }

  async waitCaughtUp(upTo: number, withinMs: number): Promise<number> {
    const started = performance.now();
    while (!this.caughtUp(upTo)) {
      assert.ok(performance.now() - started < withinMs, `the clients did not receive every change within ${withinMs} ms`);
      await sleep(5);
    }
    return performance.now() - started;
  }

  async stop(): Promise<void> {
    this.stopped = true;
    this.agent.destroy();
    await Promise.race([Promise.all(this.loops), sleep(3_000)]);
  }
}

function percentile(sorted: number[], p: number): number {
  return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))] ?? 0;
}

describe("sustained load: 43 shapes, 120 live clients, one writer", { skip: !pgAvailable }, () => {
  let target: PerfTarget;
  let fleet: Fleet;
  const table = tableName("sus");
  /** Markers written so far; marker `seq` goes to tenant `seq % TENANTS`. */
  let seq = 0;
  /** When each marker's transaction was acknowledged by Postgres. */
  const committed = new Map<number, number>();

  /** One transaction of the soak's mix: an insert, a move between two shapes, an in-place update. */
  async function writeOne(db = target.admin): Promise<void> {
    const s = ++seq;
    const mover = 1 + Math.floor(Math.random() * SEED_ROWS);
    const changed = 1 + Math.floor(Math.random() * SEED_ROWS);
    await db.query(
      `BEGIN;
       INSERT INTO "${table}" VALUES (${1_000_000 + s}, ${s % TENANTS}, 'm${s}', ${s});
       UPDATE "${table}" SET tenant = ${Math.floor(Math.random() * TENANTS)} WHERE id = ${mover};
       UPDATE "${table}" SET n = n + 1 WHERE id = ${changed};
       COMMIT`
    );
    committed.set(s, performance.now());
  }

  /** Writes `count` transactions, `perSecond` of them a second (0: as fast as Postgres takes them). */
  async function write(count: number, perSecond: number): Promise<void> {
    let nextAt = performance.now();
    for (let i = 0; i < count; i++) {
      await writeOne();
      if (!perSecond) continue;
      nextAt += 1000 / perSecond;
      const wait = nextAt - performance.now();
      if (wait > 0) await sleep(wait);
    }
  }

  before(async () => {
    calibrate();
    target = await PerfTarget.start();
    await target.admin.query(
      `CREATE TABLE "${table}" (id bigint PRIMARY KEY, tenant int NOT NULL, val text, n int);
       INSERT INTO "${table}" SELECT g, g % ${TENANTS}, 'seed' || g, g FROM generate_series(1, ${SEED_ROWS}) g`
    );
    const defs: Array<Record<string, string>> = [];
    for (let k = 0; k < TENANTS; k++) defs.push({ table, where: `tenant = ${k}` });
    defs.push({ table, where: "tenant IN (0, 2, 5)" }, { table, where: "val LIKE 'v1%'" }, { table, where: "n > 1000 AND n <= 50000" });
    const cursors: LogCursor[] = [];
    for (const def of defs) cursors.push(await syncShape(target, def));
    fleet = new Fleet(target, defs, cursors, CLIENTS);
    // Let every client park, then warm the path once.
    await sleep(300);
    await write(40, 0);
    await fleet.waitCaughtUp(seq, 10_000);
    await target.settle();
  });

  after(async () => {
    await fleet?.stop();
    await target?.stop();
    const admin = await openAdmin();
    await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
    await admin.close().catch(() => {});
    flush();
  });

  it("carries 100 transactions a second with every client current", async (t) => {
    const txs = 800;
    const from = seq;
    fleet.arrivals.clear();
    fleet.recording = true;
    const { cost } = await target.measure(async () => {
      await write(txs, 100);
      await fleet.waitCaughtUp(seq, 10_000);
    });
    fleet.recording = false;

    const lags: number[] = [];
    for (let s = from + 1; s <= seq; s++) {
      for (const at of fleet.arrivals.get(s) ?? []) lags.push(at - committed.get(s)!);
    }
    lags.sort((a, b) => a - b);
    assert.ok(lags.length >= txs, `only ${lags.length} deliveries were seen for ${txs} transactions`);
    assert.equal(fleet.refetches, 0, "a client was told to refetch under steady load");

    gate(t, "sustained.statements", cost.statements, { unit: "statements", kind: "exact", note: "Postgres statements while replicating 800 transactions to 120 clients" });
    gate(t, "sustained.cpu_ms_per_tx", cost.cpuMs / txs, {
      unit: "ms",
      kind: "budget",
      tolerance: 1,
      machine: true,
      note: "server CPU per transaction (3 changes, about 13 long-poll answers); 1000 divided by this is the transactions a second one core carries",
    });
    limit(t, "sustained.lag_p50_ms", percentile(lags, 0.5), 100, "ms", { machine: true });
    limit(t, "sustained.lag_p99_ms", percentile(lags, 0.99), 300, "ms", { machine: true });
    limit(t, "sustained.worst_stall_ms", cost.worstStallMs, STALL_LIMIT_MS, "ms", { machine: true });
  });

  let burst: Cost | undefined;

  it("drains a burst at 500 transactions a second or better", async (t) => {
    const txs = 1_500;
    // End to end: from the first write to the moment the last client has the last change.
    let endToEndMs = 0;
    const { cost } = await target.measure(async () => {
      const started = performance.now();
      await write(txs, 0);
      await fleet.waitCaughtUp(seq, 30_000);
      endToEndMs = performance.now() - started;
    });
    gate(t, "sustained.burst.cpu_ms_per_tx", cost.cpuMs / txs, {
      unit: "ms",
      kind: "budget",
      tolerance: 1,
      machine: true,
      note: "server CPU per transaction when writes arrive as fast as Postgres commits them",
    });
    // The floor: 2 ms a transaction end to end is 500 transactions a second.
    limit(t, "sustained.burst.ms_per_tx_end_to_end", endToEndMs / txs, 2, "ms", { machine: true });
    burst = cost;
  });

  it(
    "a burst does not make other requests wait",
    knownGap("WAL ingest does not yield to the event loop: 1,500 transactions across 43 shapes hold every request for about half a second (#79)"),
    (t) => {
      assert.ok(burst, "the burst test did not run");
      limit(t, "sustained.burst.worst_stall_ms", burst.worstStallMs, STALL_TARGET_MS, "ms", { machine: true });
    }
  );

  for (const [signal, name, key] of [
    ["SIGKILL", "a crash", "crash"],
    ["SIGTERM", "a deploy", "deploy"],
  ] as const) {
    it(`comes back from ${name} under load without making any client start over`, async (t) => {
      const before = target.proxy.counts();
      const refetchesBefore = fleet.refetches;
      let writing = true;
      // The writer has its own connection and keeps going while the server is away.
      const writerDb = await openAdmin();
      const writer = (async () => {
        let nextAt = performance.now();
        while (writing) {
          await writeOne(writerDb);
          nextAt += 1000 / 60;
          const wait = nextAt - performance.now();
          if (wait > 0) await sleep(wait);
        }
      })();
      await sleep(500);

      const signalledAt = performance.now();
      const { exitMs, startMs } = await target.restart(signal);
      const cpuToHealthy = target.server.cpuMs();
      // Everything written up to now, part of it while the server was away, must arrive.
      const mark = seq;
      await fleet.waitCaughtUp(mark, 20_000);
      const caughtUpMs = performance.now() - signalledAt;

      await sleep(500);
      writing = false;
      await writer;
      await writerDb.close().catch(() => {});
      await fleet.waitCaughtUp(seq, 20_000);
      const afterwards = target.proxy.counts();

      assert.equal(fleet.refetches - refetchesBefore, 0, "clients lost their place: the restart answered 409 must-refetch");
      gate(t, `restart.${key}.statements`, afterwards.statements - before.statements, {
        unit: "statements",
        kind: "exact",
        note: "Postgres statements to come back with 43 shapes",
      });
      gate(t, `restart.${key}.cpu_ms_to_healthy`, cpuToHealthy, { unit: "ms", kind: "budget", tolerance: 1, machine: true });
      if (signal === "SIGTERM") limit(t, "restart.deploy.exit_ms", exitMs, 2_000, "ms", { machine: true });
      limit(t, `restart.${key}.start_ms`, startMs, 2_000, "ms", { machine: true });
      limit(t, `restart.${key}.clients_current_ms`, caughtUpMs, 4_000, "ms", { machine: true });
    });
  }
});
