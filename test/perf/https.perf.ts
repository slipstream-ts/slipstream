/**
 * What the server's own HTTPS port costs.
 *
 * Every other file in this directory talks to the server over plain HTTP/1.1. A server
 * that is reached directly (`SLIPSTREAM_TLS_CERT` and `SLIPSTREAM_TLS_KEY`) spends CPU on
 * things those files never exercise: TLS handshakes, encrypting what it sends, and
 * HTTP/2, where a browser puts every long-poll of a tab on one connection. This file
 * measures the same work over each of the three (`transports.ts`): a new connection, a
 * large first sync, steady writes with 120 clients, and a deploy and a crash under load.
 * Clients check the certificate against the test authority, as a real client would.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import http from "node:http";
import { after, before, describe, it } from "node:test";
import tls from "node:tls";
import { probeLivePostgres } from "../live-pg.ts";
import { openAdmin, sleep } from "../security/harness.ts";
import { makeCertificates, opensslAvailable, type TestCertificates } from "../security/tls-certs.ts";
import { calibrate, flush, gate, limit } from "./baseline.ts";
import { PerfTarget, tableName, type LogCursor } from "./harness.ts";
import { h2Transport, plainTransport, tlsTransport, type Transport } from "./transports.ts";

const runnable = (await probeLivePostgres()) && opensslAvailable();

const SHAPE = "/v1/shape";
const TENANTS = 40;
const SEED_ROWS = 20_000;
const CLIENTS = 120;
const STALL_LIMIT_MS = 500;

/** Reads a shape from the start until the server says it is up to date. */
async function syncVia(via: Transport, def: Record<string, string>): Promise<LogCursor> {
  const cursor: LogCursor = { handle: "", offset: "-1", live: "", rows: 0, bytes: 0 };
  for (let i = 0; i < 10_000; i++) {
    const res = await via.get(SHAPE, { ...def, offset: cursor.offset, ...(cursor.handle ? { handle: cursor.handle } : {}) });
    assert.equal(res.status, 200, `${via.name}: the shape request failed with ${res.status}: ${res.body.slice(0, 300)}`);
    cursor.handle = String(res.headers["electric-handle"] ?? cursor.handle);
    cursor.offset = String(res.headers["electric-offset"] ?? cursor.offset);
    cursor.bytes += res.body.length;
    cursor.rows += res.body.split('"operation"').length - 1;
    if ("electric-up-to-date" in res.headers) return cursor;
  }
  throw new Error(`${via.name}: the shape never became up to date`);
}

/**
 * Clients that long-poll over one transport, as `Fleet` in `sustained.perf.ts` does over
 * plain HTTP: reconnect on errors, start over on 409, and remember which marker rows
 * (`val = 'm<seq>'`) arrived and when.
 */
class Followers {
  readonly seen: Array<Set<number>>;
  readonly shapeOf: number[];
  readonly arrivals = new Map<number, number[]>();
  recording = false;
  /** Requests that got no answer or a 5xx (expected only around a restart). */
  errors = 0;
  /** 409 answers: the client lost its place and had to read the shape again. */
  refetches = 0;
  private readonly loops: Array<Promise<void>> = [];
  private stopped = false;
  private readonly via: Transport;
  private readonly defs: Array<Record<string, string>>;
  /** Markers up to this one were written before these clients started; they are not waited for. */
  private readonly base: number;

  constructor(via: Transport, defs: Array<Record<string, string>>, cursors: LogCursor[], clients: number, base: number) {
    this.via = via;
    this.defs = defs;
    this.base = base;
    this.seen = Array.from({ length: clients }, () => new Set<number>());
    this.shapeOf = Array.from({ length: clients }, (_unused, c) => c % defs.length);
    for (let c = 0; c < clients; c++) this.loops.push(this.follow(c, { ...cursors[this.shapeOf[c]!]! }));
  }

  private async follow(client: number, cursor: LogCursor): Promise<void> {
    const def = this.defs[this.shapeOf[client]!]!;
    const seen = this.seen[client]!;
    while (!this.stopped) {
      const res = await this.via.get(
        SHAPE,
        { ...def, handle: cursor.handle, offset: cursor.offset, live: "true", ...(cursor.live ? { cursor: cursor.live } : {}) },
        client
      );
      if (this.stopped) return;
      if (res.status === 409) {
        this.refetches++;
        const fresh = await syncVia(this.via, def).catch(() => undefined);
        if (fresh) Object.assign(cursor, fresh);
        continue;
      }
      if (res.status !== 200 && res.status !== 204) {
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
        if (seq <= this.base || seen.has(seq)) continue;
        seen.add(seq);
        if (!this.recording) continue;
        const list = this.arrivals.get(seq);
        if (list) list.push(now);
        else this.arrivals.set(seq, [now]);
      }
    }
  }

  /** Clients on a tenant shape that lack a marker up to `upTo` (marker `seq` belongs to tenant `seq % TENANTS`). */
  behind(upTo: number): number {
    const markersTo = (tenant: number, last: number): number =>
      tenant === 0 ? Math.floor(last / TENANTS) : last >= tenant ? Math.floor((last - tenant) / TENANTS) + 1 : 0;
    let count = 0;
    for (let c = 0; c < this.seen.length; c++) {
      const tenant = this.shapeOf[c]!;
      if (tenant >= TENANTS) continue;
      if (this.seen[c]!.size < markersTo(tenant, upTo) - markersTo(tenant, this.base)) count++;
    }
    return count;
  }

  async waitCaughtUp(upTo: number, withinMs: number): Promise<number> {
    const started = performance.now();
    while (this.behind(upTo) > 0) {
      assert.ok(
        performance.now() - started < withinMs,
        `${this.via.name}: ${this.behind(upTo)} of ${this.seen.length} clients did not receive every change within ${withinMs} ms ` +
          `(${this.errors} unanswered requests, ${this.refetches} told to start over)`
      );
      await sleep(5);
    }
    return performance.now() - started;
  }

  async stop(): Promise<void> {
    this.stopped = true;
    this.via.close();
    await Promise.race([Promise.all(this.loops), sleep(3_000)]);
  }
}

function percentile(sorted: number[], p: number): number {
  return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))] ?? 0;
}

interface Handshake {
  protocol: string | null;
  reused: boolean;
  /** What the client would present next time to resume this session. */
  session?: Buffer;
}

/** One TLS connection and one small request on it. */
function connectOnce(port: number, ca: Buffer, opts: { session?: Buffer; maxVersion?: tls.SecureVersion } = {}): Promise<Handshake> {
  return new Promise((resolve, reject) => {
    const result: Handshake = { protocol: null, reused: false };
    const sock = tls.connect({ host: "127.0.0.1", port, ca, ALPNProtocols: ["http/1.1"], ...opts }, () => {
      result.protocol = sock.getProtocol();
      result.reused = sock.isSessionReused();
      sock.write(`GET /v1/health HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nConnection: close\r\n\r\n`);
    });
    sock.on("session", (session) => (result.session = session));
    sock.on("data", () => {});
    sock.on("close", () => resolve(result));
    sock.on("error", reject);
  });
}

/** One plain connection and the same small request. */
function connectPlain(port: number): Promise<void> {
  return new Promise((resolve, reject) => {
    const req = http.get({ host: "127.0.0.1", port, path: "/v1/health", agent: false }, (res) => {
      res.resume();
      res.on("end", () => resolve());
    });
    req.on("error", reject);
  });
}

describe("the HTTPS port: handshakes, large responses, HTTP/2 under load", { skip: !runnable }, () => {
  let certs: TestCertificates;
  let ca: Buffer;
  /** The same server twice on the same table: once plain, once with a certificate. */
  let plain: PerfTarget | undefined;
  let secure: PerfTarget;
  let fleet: Followers | undefined;
  const table = tableName("tls");
  const defs: Array<Record<string, string>> = [];
  let seq = 0;
  const committed = new Map<number, number>();

  async function writeOne(db = secure.admin): Promise<void> {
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

  /** Slowest `/v1/health` answer on a connection of its own, until the returned function is called. */
  function watchStall(): () => Promise<number> {
    const via = tlsTransport(secure.port, ca);
    let watching = true;
    let worst = 0;
    const loop = (async () => {
      while (watching) {
        const startedAt = performance.now();
        const res = await via.get("/v1/health");
        worst = Math.max(worst, res.status === 200 ? performance.now() - startedAt : 10_000);
        await sleep(20);
      }
    })();
    return async () => {
      watching = false;
      await loop;
      via.close();
      return worst;
    };
  }

  /** Starts 120 clients on the 43 shapes over `via` and waits until all of them are parked and warm. */
  async function follow(via: Transport): Promise<Followers> {
    const cursors: LogCursor[] = [];
    for (const def of defs) cursors.push(await syncVia(via, def));
    const started = new Followers(via, defs, cursors, CLIENTS, seq);
    try {
      await sleep(300);
      await write(TENANTS, 0);
      await started.waitCaughtUp(seq, 10_000);
      await secure.settle();
    } catch (err) {
      await started.stop();
      throw err;
    }
    return started;
  }

  /** 600 transactions at 100 a second; gates what they cost the server and how late they arrive. */
  async function steady(t: Parameters<typeof gate>[0], clients: Followers, key: string, how: string): Promise<void> {
    const txs = 600;
    const from = seq;
    clients.arrivals.clear();
    clients.recording = true;
    const stopWatching = watchStall();
    // The harness asks for health over a new TLS connection each time; that would be a
    // handshake every 20 ms on the server's bill, so the stall is watched from here.
    const { cost } = await secure.measure(
      async () => {
        await write(txs, 100);
        await clients.waitCaughtUp(seq, 10_000);
      },
      { watchHealth: false }
    );
    const worstStallMs = await stopWatching();
    clients.recording = false;

    const lags: number[] = [];
    for (let s = from + 1; s <= seq; s++) {
      for (const at of clients.arrivals.get(s) ?? []) lags.push(at - committed.get(s)!);
    }
    lags.sort((a, b) => a - b);
    assert.ok(lags.length >= txs, `only ${lags.length} deliveries were seen for ${txs} transactions`);
    assert.equal(clients.refetches, 0, "a client was told to start over under steady load");
    assert.equal(clients.errors, 0, "a request went unanswered under steady load");

    gate(t, `https.${key}.statements`, cost.statements, { unit: "statements", kind: "exact", note: `Postgres statements while replicating 600 transactions to 120 clients over ${how}` });
    gate(t, `https.${key}.cpu_ms_per_tx`, cost.cpuMs / txs, {
      unit: "ms",
      kind: "budget",
      tolerance: 1,
      machine: true,
      note: `server CPU per transaction with 120 long-polling clients over ${how}; the same load over plain HTTP is sustained.cpu_ms_per_tx`,
    });
    limit(t, `https.${key}.lag_p50_ms`, percentile(lags, 0.5), 100, "ms", { machine: true });
    limit(t, `https.${key}.lag_p99_ms`, percentile(lags, 0.99), 300, "ms", { machine: true });
    limit(t, `https.${key}.worst_stall_ms`, worstStallMs, STALL_LIMIT_MS, "ms", { machine: true });
  }

  before(async () => {
    calibrate();
    certs = makeCertificates();
    ca = fs.readFileSync(certs.caPath);
    plain = await PerfTarget.start();
    secure = await PerfTarget.start(
      { SLIPSTREAM_INSECURE: "true", SLIPSTREAM_TLS_CERT: certs.good.certPath, SLIPSTREAM_TLS_KEY: certs.good.keyPath },
      { https: true }
    );
    await secure.admin.query(
      `CREATE TABLE "${table}" (id bigint PRIMARY KEY, tenant int NOT NULL, val text, n int);
       INSERT INTO "${table}" SELECT g, g % ${TENANTS}, 'seed' || g, g FROM generate_series(1, ${SEED_ROWS}) g`
    );
    for (let k = 0; k < TENANTS; k++) defs.push({ table, where: `tenant = ${k}` });
    defs.push({ table, where: "tenant IN (0, 2, 5)" }, { table, where: "val LIKE 'v1%'" }, { table, where: "n > 1000 AND n <= 50000" });
  });

  after(async () => {
    await fleet?.stop();
    await plain?.stop();
    await secure?.stop();
    const admin = await openAdmin();
    await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
    await admin.close().catch(() => {});
    certs?.cleanup();
    flush();
  });

  it("a new connection with a full handshake stays cheap, and a returning client resumes its session", async (t) => {
    const connections = 400;
    const cpuPer = async (target: PerfTarget, connect: () => Promise<unknown>): Promise<number> => {
      await target.settle();
      const before = target.server.cpuMs();
      for (let i = 0; i < connections; i += 8) await Promise.all(Array.from({ length: 8 }, connect));
      await sleep(50);
      return (target.server.cpuMs() - before) / connections;
    };
    const unencrypted = await cpuPer(plain!, () => connectPlain(plain!.port));
    const full = await cpuPer(secure, () => connectOnce(secure.port, ca));
    const first = await connectOnce(secure.port, ca);
    assert.ok(first.session, "the server offered nothing to resume the session with");
    const resumed = await cpuPer(secure, () => connectOnce(secure.port, ca, { session: first.session }));

    // Resuming must work for both protocol versions a client may negotiate.
    for (const maxVersion of ["TLSv1.3", "TLSv1.2"] as const) {
      const one = await connectOnce(secure.port, ca, { maxVersion });
      assert.equal(one.protocol, maxVersion);
      assert.equal(one.reused, false);
      const two = await connectOnce(secure.port, ca, { maxVersion, session: one.session });
      assert.ok(two.reused, `${maxVersion}: a client that presents its earlier session gets a full handshake again`);
    }

    gate(t, "https.handshake.cpu_ms", full, {
      unit: "ms",
      kind: "budget",
      tolerance: 1,
      machine: true,
      note: "server CPU for one new TLS connection (full handshake, ECDSA P-256 certificate) and one small request",
    });
    t.diagnostic(`one connection and one request: ${unencrypted.toFixed(2)} ms of server CPU unencrypted, ${full.toFixed(2)} ms with a full handshake, ${resumed.toFixed(2)} ms resumed`);
    // A handshake is public-key work; it must stay within a millisecond or two of a plain connection.
    limit(t, "https.handshake.cpu_ms_over_plain", full - unencrypted, 3, "ms", { machine: true, recheck: true });
  });

  it("a 20,000-row first sync costs about the same encrypted and over HTTP/2", async (t) => {
    const def = { table };
    const rounds = 4;
    const cpuPerSync = async (target: PerfTarget, via: Transport): Promise<number> => {
      try {
        // The first read creates the shape; the measured ones are served from the log.
        const first = await syncVia(via, def);
        assert.ok(first.rows >= SEED_ROWS, `${via.name}: ${first.rows} rows arrived, expected ${SEED_ROWS}`);
        await target.settle();
        const before = target.server.cpuMs();
        for (let i = 0; i < rounds; i++) {
          const again = await syncVia(via, def);
          assert.equal(again.bytes, first.bytes, `${via.name}: a repeat read returned a different number of bytes`);
        }
        return (target.server.cpuMs() - before) / rounds;
      } finally {
        via.close();
      }
    };
    const unencrypted = await cpuPerSync(plain!, plainTransport(plain!.port));
    const encrypted = await cpuPerSync(secure, tlsTransport(secure.port, ca));
    const multiplexed = await cpuPerSync(secure, h2Transport(secure.port, ca));
    t.diagnostic(`server CPU for one full read: ${unencrypted.toFixed(0)} ms plain, ${encrypted.toFixed(0)} ms over TLS, ${multiplexed.toFixed(0)} ms over HTTP/2`);
    limit(t, "https.first_sync.tls_over_plain_ratio", encrypted / unencrypted, 1.75, "x");
    limit(t, "https.first_sync.h2_over_plain_ratio", multiplexed / unencrypted, 1.75, "x");

    // The plain server has done its part; the rest of the file measures the encrypted one alone.
    await plain!.stop();
    const admin = await openAdmin();
    await plain!.server.dropReplicationObjects(admin).catch(() => {});
    await admin.close().catch(() => {});
    plain = undefined;
  });

  it("carries 100 transactions a second with 120 long-polls on one HTTP/2 connection", async (t) => {
    const via = h2Transport(secure.port, ca);
    fleet = await follow(via);
    await steady(t, fleet, "h2", "one HTTP/2 connection");
    assert.equal(via.connections(), 1, "the clients needed more than one connection");
  });

  for (const [signal, name, key] of [
    ["SIGTERM", "a deploy", "deploy"],
    ["SIGKILL", "a crash", "crash"],
  ] as const) {
    it(`HTTP/2 clients come back from ${name} under load without starting over or missing a change`, async (t) => {
      assert.ok(fleet, "the HTTP/2 clients did not start");
      const refetchesBefore = fleet.refetches;
      let writing = true;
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
      const { exitMs, startMs } = await secure.restart(signal);
      const mark = seq;
      await fleet.waitCaughtUp(mark, 20_000);
      const caughtUpMs = performance.now() - signalledAt;

      await sleep(500);
      writing = false;
      await writer;
      await writerDb.close().catch(() => {});
      await fleet.waitCaughtUp(seq, 20_000);

      assert.equal(fleet.refetches - refetchesBefore, 0, "clients lost their place: the restart answered 409");
      if (signal === "SIGTERM") limit(t, "https.h2.deploy.exit_ms", exitMs, 2_000, "ms", { machine: true, recheck: true });
      limit(t, `https.h2.${key}.start_ms`, startMs, 2_000, "ms", { machine: true, recheck: true });
      limit(t, `https.h2.${key}.clients_current_ms`, caughtUpMs, 4_000, "ms", { machine: true, recheck: true });
    });
  }

  it("carries 100 transactions a second with 120 clients on HTTP/1.1 over TLS", async (t) => {
    await fleet?.stop();
    fleet = await follow(tlsTransport(secure.port, ca));
    await steady(t, fleet, "h1", "HTTP/1.1 and TLS, one connection each");
  });
});
