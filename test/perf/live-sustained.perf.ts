/**
 * Live queries under sustained load and restarts.
 *
 * The same table, writer and client count as sustained.perf.ts, but the 120 clients follow
 * live SQL queries (`/v1/query`) instead of shapes: one filter per tenant, a join against a
 * second table, an aggregate, and an aggregate over the join. Half of the clients
 * long-poll and half hold a streaming response open. Every transaction inserts a row,
 * moves a row between two tenants and changes a row in place; some delete a row, and now
 * and then a row of the joined table changes, which moves a whole tenant in or out of the
 * join.
 *
 * Each client keeps the answer it has been sent, the way an application would, and at
 * every checkpoint that answer is compared with what Postgres says the query returns. So
 * this file measures what a live query costs to keep current, and checks that the server's
 * incremental maintenance is still right after a burst, a crash and a deploy.
 */

import assert from "node:assert/strict";
import http from "node:http";
import { after, before, describe, it, type TestContext } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { openAdmin, rowsOf, sleep } from "../security/harness.ts";
import { calibrate, flush, gate, knownGap, limit, overLimit } from "./baseline.ts";
import { PerfTarget, tableName, type Cost } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const QUERY = "/v1/query";
const TENANTS = 40;
const SEED_ROWS = 5_000;
const CLIENTS = 120;
/** The tenant whose row in the joined table keeps changing. */
const FLIPPING_TENANT = 7;
/** Healthy paths must not hold up other requests for longer than this. */
const STALL_LIMIT_MS = 500;
/** Where a path that is known to stall has to get to. */
const STALL_TARGET_MS = 150;

type Row = Record<string, unknown>;

interface Message {
  key?: string;
  value?: Row;
  offset?: string;
  headers?: { operation?: string; control?: string; global_last_seen_lsn?: string };
}

interface Reply {
  status: number;
  headers: http.IncomingHttpHeaders;
  body: string;
}

/** A row as text that is the same whether it came from the server (JSON) or from Postgres (strings). */
function canonical(row: Row): string {
  return Object.keys(row)
    .sort()
    .map((column) => `${column}=${row[column] === null || row[column] === undefined ? "<null>" : String(row[column])}`)
    .join(" | ");
}

/** The later of two log offsets (`<lsn>_<index>`, where the index of a snapshot's end is `inf`). */
function later(a: string, b: string): string {
  const parse = (offset: string): [bigint, number] => {
    const [lsn, index] = offset.split("_");
    return [BigInt(lsn || "-1"), index === "inf" ? Infinity : Number(index ?? 0)];
  };
  const [lsnA, indexA] = parse(a);
  const [lsnB, indexB] = parse(b);
  if (lsnA !== lsnB) return lsnA > lsnB ? a : b;
  return indexA >= indexB ? a : b;
}

/**
 * One client following one live query: reads the answer from the start, then long-polls or
 * streams, and starts over when the server says must-refetch.
 */
class Follower {
  /** The query's answer as this client has it: row key to row. */
  rows = new Map<string, Row>();
  /** Marker rows (`val = 'm<seq>'`) this client has received. */
  readonly markers = new Set<number>();
  /** Times the server told this client to throw its answer away and start over. */
  refetches = 0;
  /** Requests that got no answer or a 5xx (expected only around a restart). */
  errors = 0;
  private handle = "";
  private offset = "-1";
  private cursor = "";
  /** Status of the last answer, for a failure message. */
  private lastStatus = "none";
  private readonly fleet: QueryFleet;
  readonly sql: string;
  readonly streaming: boolean;

  constructor(fleet: QueryFleet, sql: string, streaming: boolean) {
    this.fleet = fleet;
    this.sql = sql;
    this.streaming = streaming;
  }

  /** Where this client is, for a failure message. */
  describe(): string {
    return `at offset ${this.offset} of ${this.handle || "no handle"}, ${this.errors} failed requests, started over ${this.refetches} times, last answer ${this.lastStatus}`;
  }

  async run(): Promise<void> {
    while (!this.fleet.stopped) {
      if (!this.handle) await this.readFromStart();
      else if (this.streaming) await this.stream();
      else await this.poll();
    }
  }

  private startOver(): void {
    this.refetches++;
    this.handle = "";
    this.offset = "-1";
    this.cursor = "";
  }

  private apply(rows: Map<string, Row>, messages: Message[]): void {
    for (const message of messages) {
      const operation = message.headers?.operation;
      if (!operation || message.key === undefined) continue;
      if (operation === "delete") {
        rows.delete(message.key);
        continue;
      }
      rows.set(message.key, operation === "update" ? { ...rows.get(message.key), ...message.value } : { ...message.value });
      const val = message.value?.val;
      if (operation === "insert" && typeof val === "string" && val.startsWith("m")) this.fleet.sawMarker(this, Number(val.slice(1)));
    }
  }

  private async readFromStart(): Promise<void> {
    const rows = new Map<string, Row>();
    let handle = "";
    let offset = "-1";
    while (!this.fleet.stopped) {
      const res = await this.fleet.get({ sql: this.sql, offset, ...(handle ? { handle } : {}) });
      this.lastStatus = `${res.status} to a read from the start`;
      if (res.status === 409) {
        rows.clear();
        handle = "";
        offset = "-1";
        continue;
      }
      if (res.status !== 200) {
        this.errors++;
        await sleep(25);
        continue;
      }
      handle = String(res.headers["electric-handle"] ?? handle);
      offset = String(res.headers["electric-offset"] ?? offset);
      if (res.body) this.apply(rows, JSON.parse(res.body) as Message[]);
      if ("electric-up-to-date" in res.headers) {
        this.rows = rows;
        this.handle = handle;
        this.offset = offset;
        this.cursor = String(res.headers["electric-cursor"] ?? "");
        return;
      }
    }
  }

  private async poll(): Promise<void> {
    const res = await this.fleet.get({
      sql: this.sql,
      handle: this.handle,
      offset: this.offset,
      live: "true",
      ...(this.cursor ? { cursor: this.cursor } : {}),
    });
    if (this.fleet.stopped) return;
    this.lastStatus = `${res.status} to a long-poll${res.status >= 400 ? `: ${res.body.slice(0, 200)}` : ""}`;
    if (res.status === 409) return this.startOver();
    if (res.status !== 200 && res.status !== 204) {
      this.errors++;
      await sleep(25);
      return;
    }
    const messages = res.status === 200 && res.body ? (JSON.parse(res.body) as Message[]) : [];
    if (messages.some((message) => message.headers?.control === "must-refetch")) return this.startOver();
    this.handle = String(res.headers["electric-handle"] ?? this.handle);
    this.offset = String(res.headers["electric-offset"] ?? this.offset);
    this.cursor = String(res.headers["electric-cursor"] ?? this.cursor);
    this.apply(this.rows, messages);
  }

  /**
   * One streaming response, read to its end. As the official client does, changes are
   * applied a whole batch at a time, when its `up-to-date` event arrives, and that is also
   * when the place to resume from moves forward. A batch that was cut off is asked for again.
   */
  private async stream(): Promise<void> {
    const outcome = await new Promise<"ended" | "refetch" | "error">((resolve) => {
      const req = this.fleet.open({ sql: this.sql, handle: this.handle, offset: this.offset, live: "true", live_sse: "true" }, (res) => {
        this.lastStatus = `${res.statusCode} to a streaming request`;
        if (res.statusCode !== 200) {
          res.resume();
          resolve(res.statusCode === 409 ? "refetch" : "error");
          return;
        }
        let buffered = "";
        let pending: Message[] = [];
        let staged = this.offset;
        let outcome: "ended" | "refetch" = "ended";
        res.on("data", (chunk: Buffer) => {
          buffered += chunk.toString();
          for (let end = buffered.indexOf("\n\n"); end >= 0; end = buffered.indexOf("\n\n")) {
            const event = buffered.slice(0, end);
            buffered = buffered.slice(end + 2);
            if (!event.startsWith("data: ") || outcome === "refetch") continue;
            const message = JSON.parse(event.slice(6)) as Message;
            if (message.headers?.control === "must-refetch") {
              outcome = "refetch";
              req.destroy();
              resolve(outcome);
              return;
            }
            if (message.offset) staged = later(staged, message.offset);
            pending.push(message);
            if (message.headers?.control !== "up-to-date") continue;
            if (message.headers.global_last_seen_lsn) staged = later(staged, `${message.headers.global_last_seen_lsn}_0`);
            this.apply(this.rows, pending);
            pending = [];
            this.offset = staged;
          }
        });
        res.on("end", () => resolve(outcome));
        res.on("error", () => resolve("error"));
      });
      req.on("error", () => resolve("error"));
    });
    if (this.fleet.stopped) return;
    if (outcome === "refetch") this.startOver();
    else if (outcome === "error") {
      this.errors++;
      await sleep(25);
    }
  }
}

class QueryFleet {
  readonly followers: Follower[] = [];
  /** When each delivery of a marker to a client on a tenant query arrived, while `recording`. */
  readonly arrivals = new Map<number, number[]>();
  recording = false;
  stopped = false;
  /** Says more about a marker in a failure message; the test knows when it was written. */
  explain: (seq: number) => string = (seq) => `m${seq}`;
  private readonly agent = new http.Agent({ keepAlive: true, maxSockets: Infinity });
  private readonly loops: Array<Promise<void>> = [];
  private readonly target: PerfTarget;
  private readonly queries: string[];

  /** `queries[k]` for `k < TENANTS` must be the filter on tenant `k`. */
  constructor(target: PerfTarget, queries: string[], clients: number) {
    this.target = target;
    this.queries = queries;
    for (let c = 0; c < clients; c++) {
      // The number of queries is odd, so every query gets clients of both kinds.
      const follower = new Follower(this, queries[c % queries.length]!, c % 2 === 1);
      this.followers.push(follower);
      this.loops.push(follower.run());
    }
  }

  open(params: Record<string, string>, onResponse: (res: http.IncomingMessage) => void): http.ClientRequest {
    return http.get({ host: "127.0.0.1", port: this.target.port, path: `${QUERY}?${new URLSearchParams(params)}`, agent: this.agent }, onResponse);
  }

  get(params: Record<string, string>): Promise<Reply> {
    return new Promise((resolve) => {
      const failed = () => resolve({ status: 0, headers: {}, body: "" });
      const req = this.open(params, (res) => {
        const chunks: Buffer[] = [];
        res.on("data", (chunk: Buffer) => chunks.push(chunk));
        res.on("end", () => resolve({ status: res.statusCode ?? 0, headers: res.headers, body: Buffer.concat(chunks).toString() }));
        res.on("error", failed);
      });
      req.on("error", failed);
    });
  }

  sawMarker(follower: Follower, seq: number): void {
    if (follower.markers.has(seq)) return;
    follower.markers.add(seq);
    if (!this.recording || this.queries.indexOf(follower.sql) >= TENANTS) return;
    const list = this.arrivals.get(seq);
    if (list) list.push(performance.now());
    else this.arrivals.set(seq, [performance.now()]);
  }

  get refetches(): number {
    return this.followers.reduce((sum, follower) => sum + follower.refetches, 0);
  }

  /**
   * The clients on tenant queries that do not have every marker up to `upTo` yet. Marker
   * `seq` is inserted for tenant `seq % TENANTS` and never moves.
   */
  behind(upTo: number): string[] {
    const lines: string[] = [];
    this.followers.forEach((follower, index) => {
      const tenant = this.queries.indexOf(follower.sql);
      if (tenant >= TENANTS) return;
      const expected = tenant === 0 ? Math.floor(upTo / TENANTS) : upTo >= tenant ? Math.floor((upTo - tenant) / TENANTS) + 1 : 0;
      if (follower.markers.size >= expected) return;
      const missing: string[] = [];
      for (let seq = tenant || TENANTS; seq <= upTo && missing.length < 3; seq += TENANTS) if (!follower.markers.has(seq)) missing.push(this.explain(seq));
      lines.push(
        `client ${index} (${follower.streaming ? "streaming" : "long-poll"}, tenant ${tenant}) has ${follower.markers.size} of ${expected} markers, ` +
          `lacks ${missing.join(", ")}; ${follower.describe()}`
      );
    });
    return lines;
  }

  /**
   * Waits until every client on a tenant query has the newest marker of its tenant up to
   * `upTo`. A query's changes arrive in order, so from then on an older marker that is
   * missing is lost for good; `behind()` lists those.
   */
  async waitNewest(upTo: number, withinMs: number): Promise<void> {
    const started = performance.now();
    const waiting = (): Follower[] =>
      this.followers.filter((follower) => {
        const tenant = this.queries.indexOf(follower.sql);
        if (tenant >= TENANTS) return false;
        const newest = upTo - ((((upTo - tenant) % TENANTS) + TENANTS) % TENANTS);
        return newest >= 1 && !follower.markers.has(newest);
      });
    for (let late = waiting(); late.length > 0; late = waiting()) {
      assert.ok(
        performance.now() - started < withinMs,
        `${late.length} clients did not receive the newest change within ${withinMs} ms; the first: ${late[0]!.sql.slice(0, 90)}, ${late[0]!.describe()}`
      );
      await sleep(5);
    }
  }

  async waitCaughtUp(upTo: number, withinMs: number): Promise<number> {
    const started = performance.now();
    for (let behind = this.behind(upTo); behind.length > 0; behind = this.behind(upTo)) {
      assert.ok(
        performance.now() - started < withinMs,
        `${behind.length} clients did not receive every change within ${withinMs} ms:\n${behind.slice(0, 8).join("\n")}`
      );
      await sleep(5);
    }
    return performance.now() - started;
  }

  /**
   * Compares the answer every client holds with what Postgres returns for its query.
   * Call it only while nothing is writing. Returns one line per client that differs.
   */
  private async differences(truth: Map<string, string[]>): Promise<string[]> {
    const lines: string[] = [];
    this.followers.forEach((follower, index) => {
      const expected = truth.get(follower.sql)!;
      const actual = [...follower.rows.values()].map(canonical).sort();
      if (actual.length === expected.length && actual.every((row, i) => row === expected[i])) return;
      const have = new Set(actual);
      const want = new Set(expected);
      const missing = expected.filter((row) => !have.has(row));
      const extra = actual.filter((row) => !want.has(row));
      lines.push(
        `client ${index} (${follower.streaming ? "streaming" : "long-poll"}) of "${follower.sql.slice(0, 90)}": has ${actual.length} rows, Postgres ${expected.length}; ` +
          `${missing.length} missing (${missing.slice(0, 2).join(" ; ")}), ${extra.length} not in Postgres (${extra.slice(0, 2).join(" ; ")})`
      );
    });
    return lines;
  }

  /** Waits until every client's answer equals Postgres's, and fails with the differences if that never happens. */
  async assertMatchesPostgres(withinMs: number, when: string): Promise<void> {
    const admin = await openAdmin();
    const truth = new Map<string, string[]>();
    try {
      for (const sql of this.queries) truth.set(sql, (await rowsOf(admin, sql)).map(canonical).sort());
    } finally {
      await admin.close().catch(() => {});
    }
    const deadline = performance.now() + withinMs;
    let lines = await this.differences(truth);
    while (lines.length > 0 && performance.now() < deadline) {
      await sleep(50);
      lines = await this.differences(truth);
    }
    assert.equal(lines.length, 0, `${when}, ${lines.length} of ${this.followers.length} clients hold an answer that differs from Postgres:\n${lines.slice(0, 8).join("\n")}`);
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

describe("live queries under sustained load: 43 queries, 120 clients, one writer", { skip: !pgAvailable }, () => {
  let target: PerfTarget;
  let fleet: QueryFleet;
  const table = tableName("lqs");
  const dims = tableName("lqd");
  /** Markers written so far; marker `seq` goes to tenant `seq % TENANTS`. */
  let seq = 0;
  /** When each marker's transaction was acknowledged by Postgres. */
  const committed = new Map<number, number>();
  /** When the last restart was asked for. */
  let signalledAt = 0;

  /**
   * One transaction: an insert, a move between two tenants, an in-place update; every
   * fifth also deletes a row, and every hundredth changes the joined table so that a whole
   * tenant enters or leaves the join. Only seeded rows move or go; markers stay put.
   */
  async function writeOne(db = target.admin): Promise<void> {
    const s = ++seq;
    const seed = () => 1 + Math.floor(Math.random() * SEED_ROWS);
    await db.query(
      `BEGIN;
       INSERT INTO "${table}" VALUES (${1_000_000 + s}, ${s % TENANTS}, 'm${s}', ${s});
       UPDATE "${table}" SET tenant = ${Math.floor(Math.random() * TENANTS)} WHERE id = ${seed()};
       UPDATE "${table}" SET n = n + 1 WHERE id = ${seed()};
       ${s % 5 === 0 ? `DELETE FROM "${table}" WHERE id = ${seed()};` : ""}
       ${s % 100 === 0 ? `UPDATE "${dims}" SET tier = CASE tier WHEN 'gold' THEN 'basic' ELSE 'gold' END WHERE tenant = ${FLIPPING_TENANT};` : ""}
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
      `CREATE TABLE "${dims}" (tenant int PRIMARY KEY, name text NOT NULL, tier text NOT NULL);
       INSERT INTO "${dims}" SELECT g, 'tenant ' || g, CASE WHEN g IN (0, 2, 5) THEN 'gold' ELSE 'basic' END FROM generate_series(0, ${TENANTS - 1}) g;
       CREATE TABLE "${table}" (id bigint PRIMARY KEY, tenant int NOT NULL, val text, n int);
       INSERT INTO "${table}" SELECT g, g % ${TENANTS}, 'seed' || g, g FROM generate_series(1, ${SEED_ROWS}) g`
    );
    const queries: string[] = [];
    for (let k = 0; k < TENANTS; k++) queries.push(`select id, val, n from ${table} where tenant = ${k}`);
    queries.push(
      `select t.id, t.val, d.name from ${table} t join ${dims} d on d.tenant = t.tenant where d.tier = 'gold'`,
      `select tenant, count(*) as rows, sum(n) as total from ${table} group by tenant`,
      `select d.tier, count(*) as rows from ${table} t join ${dims} d on d.tenant = t.tenant group by d.tier`
    );
    // The first query of a process pays for loading and optimising the SQL parser.
    const warm = await target.get(QUERY, { offset: "-1", sql: "select 1 as x" });
    assert.equal(warm.status, 200, warm.body);
    fleet = new QueryFleet(target, queries, CLIENTS);
    fleet.explain = (s) => `m${s} (committed ${((committed.get(s) ?? NaN) - signalledAt).toFixed(0)} ms after the last restart began)`;
    // Every client reads its answer, then the path is warmed once.
    await fleet.assertMatchesPostgres(30_000, "before any write");
    await write(40, 0);
    await fleet.waitCaughtUp(seq, 10_000);
    await target.settle();
  });

  after(async () => {
    await fleet?.stop();
    await target?.stop();
    const admin = await openAdmin();
    await admin.query(`DROP TABLE IF EXISTS "${table}", "${dims}" CASCADE`).catch(() => {});
    await admin.close().catch(() => {});
    flush();
  });

  it("keeps every client's answer right at 100 transactions a second", async (t) => {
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
    await fleet.assertMatchesPostgres(10_000, "after 800 transactions at 100 a second");
    assert.equal(fleet.refetches, 0, "a client was told to start over under steady load");

    gate(t, "query.sustained.statements", cost.statements, { unit: "statements", kind: "exact", note: "Postgres statements while keeping 43 live queries current through 800 transactions" });
    gate(t, "query.sustained.cpu_ms_per_tx", cost.cpuMs / txs, {
      unit: "ms",
      kind: "budget",
      tolerance: 1,
      machine: true,
      note: "server CPU per transaction (3 to 5 changes, 43 live queries, 120 clients); 1000 divided by this is the transactions a second one core carries",
    });
    limit(t, "query.sustained.lag_p50_ms", percentile(lags, 0.5), 100, "ms", { machine: true });
    limit(t, "query.sustained.lag_p99_ms", percentile(lags, 0.99), 300, "ms", { machine: true });
    limit(t, "query.sustained.worst_stall_ms", cost.worstStallMs, STALL_LIMIT_MS, "ms", { machine: true });
  });

  let burst: Cost | undefined;

  it("drains a burst at 200 transactions a second or better, and the answers are still right", async (t) => {
    const txs = 1_500;
    // End to end: from the first write to the moment the last client has the last change.
    let endToEndMs = 0;
    const { cost } = await target.measure(async () => {
      const started = performance.now();
      await write(txs, 0);
      await fleet.waitCaughtUp(seq, 30_000);
      endToEndMs = performance.now() - started;
    });
    await fleet.assertMatchesPostgres(10_000, "after a burst of 1,500 transactions");
    assert.equal(fleet.refetches, 0, "a client was told to start over during a burst");
    // Three times the baseline, not twice: how often waiting clients are answered while the
    // burst is still arriving depends on timing, so this moves more between runs and
    // machines than the steady cost does (see the same gate in sustained.perf.ts).
    gate(t, "query.sustained.burst.cpu_ms_per_tx", cost.cpuMs / txs, {
      unit: "ms",
      kind: "budget",
      tolerance: 2,
      machine: true,
      note: "server CPU per transaction when writes arrive as fast as Postgres commits them",
    });
    // The floor: 5 ms a transaction end to end is 200 transactions a second. The measured
    // rate is about 500 on main and about 320 with the event-loop fix of #84, which answers
    // clients during the burst; shapes on the same table drain at about 1,900.
    limit(t, "query.sustained.burst.ms_per_tx_end_to_end", endToEndMs / txs, 5, "ms", { machine: true, recheck: true });
    burst = cost;
  });

  it(
    "a burst does not make other requests wait",
    knownGap("keeping live queries current through a burst holds the event loop (#79)"),
    (t) => {
      assert.ok(burst, "the burst test did not run");
      limit(t, "query.sustained.burst.worst_stall_ms", burst.worstStallMs, STALL_TARGET_MS, "ms", { machine: true });
    }
  );

  /** One restart while a writer keeps writing 60 transactions a second: what it cost and who is missing a change. */
  async function restartOnce(signal: "SIGKILL" | "SIGTERM"): Promise<{
    refetches: number;
    lost: string[];
    statements: number;
    cpuToHealthy: number;
    exitMs: number;
    startMs: number;
    caughtUpMs: number;
  }> {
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

    signalledAt = performance.now();
    const { exitMs, startMs } = await target.restart(signal);
    const cpuToHealthy = target.server.cpuMs();
    // Clients are current again when the newest change written so far has reached them.
    await fleet.waitNewest(seq, 20_000);
    const caughtUpMs = performance.now() - signalledAt;

    await sleep(500);
    writing = false;
    await writer;
    await writerDb.close().catch(() => {});
    await fleet.waitNewest(seq, 20_000);
    const afterwards = target.proxy.counts();
    // A query's changes arrive in order, so what is missing now will never arrive.
    const lost = fleet.behind(seq);
    return { refetches: fleet.refetches - refetchesBefore, lost, statements: afterwards.statements - before.statements, cpuToHealthy, exitMs, startMs, caughtUpMs };
  }

  /** How often a restart is measured again when one of its times is over its limit. */
  const RESTART_ROUNDS = 3;
  const CPU_TO_HEALTHY_MS = 4_000;
  const EXIT_MS = 2_000;
  const START_MS = 2_000;
  const CLIENTS_CURRENT_MS = 4_000;

  /**
   * Restarts the server under load, gates what that cost, and returns the clients that are
   * missing a change for good (none, when all is well).
   *
   * What a restart must get right (no client starts over, no change is lost, the same
   * Postgres statements) is checked on every restart. Its times are those of one process
   * start on a machine other jobs share: on the CI runner the same code came back in 1.25 s
   * in one run and 2.8 s in the next, with 1.0 and 2.6 s of CPU. So a restart whose times are
   * over a limit is done again, up to three times, and each time counts at its best: the gate
   * fails when the server is slow every time, not when the machine was slow once.
   */
  async function restartUnderLoad(t: TestContext, signal: "SIGKILL" | "SIGTERM", name: string, key: string): Promise<string[]> {
    const rounds: Array<Awaited<ReturnType<typeof restartOnce>>> = [];
    const lost: string[] = [];
    for (let round = 1; round <= RESTART_ROUNDS; round++) {
      const got = await restartOnce(signal);
      rounds.push(got);
      lost.push(...got.lost);
      t.diagnostic(
        `${name}: ${got.refetches} clients started over, ${got.lost.length} clients are missing a change, ${got.statements} Postgres statements, clients current after ${got.caughtUpMs.toFixed(0)} ms`
      );
      assert.equal(got.refetches, 0, `${got.refetches} clients were told to throw their answer away and start over`);
      const slow =
        overLimit(got.cpuToHealthy, CPU_TO_HEALTHY_MS) ||
        (signal === "SIGTERM" && overLimit(got.exitMs, EXIT_MS)) ||
        overLimit(got.startMs, START_MS) ||
        overLimit(got.caughtUpMs, CLIENTS_CURRENT_MS);
      if (!slow || got.lost.length > 0) break;
      if (round < RESTART_ROUNDS) t.diagnostic(`${name}: a time was over its limit (start ${got.startMs.toFixed(0)} ms, ${got.cpuToHealthy.toFixed(0)} ms of CPU); measuring the restart again`);
    }
    const best = (pick: (round: (typeof rounds)[number]) => number): number => Math.min(...rounds.map(pick));
    gate(t, `query.restart.${key}.statements`, Math.max(...rounds.map((round) => round.statements)), {
      unit: "statements",
      kind: "exact",
      note: "Postgres statements to come back with 43 live queries",
    });
    // Fixed ceilings, not baselines: from one run to the next these read anything from
    // 0.7 to 1.6 s, too wide for a budget of twice a stored value.
    limit(t, `query.restart.${key}.cpu_ms_to_healthy`, best((round) => round.cpuToHealthy), CPU_TO_HEALTHY_MS, "ms", { machine: true, recheck: true });
    if (signal === "SIGTERM") limit(t, "query.restart.deploy.exit_ms", best((round) => round.exitMs), EXIT_MS, "ms", { machine: true, recheck: true });
    limit(t, `query.restart.${key}.start_ms`, best((round) => round.startMs), START_MS, "ms", { machine: true, recheck: true });
    limit(t, `query.restart.${key}.clients_current_ms`, best((round) => round.caughtUpMs), CLIENTS_CURRENT_MS, "ms", { machine: true, recheck: true });
    return lost;
  }

  it("comes back from a deploy under load with every answer right and no client starting over", async (t) => {
    const lost = await restartUnderLoad(t, "SIGTERM", "a deploy", "deploy");
    assert.equal(lost.length, 0, `a deploy lost changes for ${lost.length} clients:\n${lost.slice(0, 8).join("\n")}`);
    await fleet.assertMatchesPostgres(10_000, "after a deploy");
  });

  /** What the crash below left behind: clients missing a change, and how the answers compare with Postgres. */
  let afterCrash: { lost: string[]; wrong?: unknown } | undefined;

  it("comes back from a crash under load without making any client start over", async (t) => {
    const lost = await restartUnderLoad(t, "SIGKILL", "a crash", "crash");
    afterCrash = { lost };
    await fleet.assertMatchesPostgres(lost.length > 0 ? 0 : 10_000, "after a crash").catch((error: unknown) => {
      afterCrash!.wrong = error;
    });
  });

  it("a crash under load loses no change", () => {
    assert.ok(afterCrash, "the crash test did not run");
    assert.equal(afterCrash.lost.length, 0, `the crash lost changes for ${afterCrash.lost.length} clients:\n${afterCrash.lost.slice(0, 8).join("\n")}`);
    if (afterCrash.wrong) throw afterCrash.wrong;
  });

  // Last, because a server that lost the transaction would answer wrong from here on (#95, fixed).
  it("a transaction the server was still applying when it crashed reaches every live query", async () => {
    for (const delayMs of [50, 100, 200]) {
      // One transaction that changes every seeded row keeps the server busy for a while.
      await target.admin.query(`UPDATE "${table}" SET n = n + 1 WHERE id <= ${SEED_ROWS}`);
      await sleep(delayMs);
      signalledAt = performance.now();
      await target.restart("SIGKILL");
      // Something newer for every tenant: once it has arrived, the large transaction has
      // been applied or never will be.
      await write(TENANTS, 0);
      await fleet.waitNewest(seq, 30_000);
      await fleet.assertMatchesPostgres(3_000, `after a crash ${delayMs} ms after a transaction of ${SEED_ROWS.toLocaleString("en-US")} changes was committed`);
    }
  });
});
