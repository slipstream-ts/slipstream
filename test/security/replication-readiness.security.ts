/**
 * The database is not ready for the server's replication.
 *
 * The server needs four things from Postgres that an ordinary application does not:
 * `wal_level = logical`, a free replication slot, a free walsender, and a connection that
 * may speak the replication protocol. An operator who points the server at a database
 * finds out here whether one of them is missing: all walsenders are in use by replicas
 * and other change-data-capture tools, the slots are used up, the database was never
 * switched to logical decoding, or the URL is the one of a connection pooler (what many
 * hosted databases hand out by default), which accepts queries and refuses replication.
 *
 * In every one of these cases ordinary queries work, so the server gets through its
 * startup checks and fails at the replication connection. What must hold then:
 *
 *   - The server keeps trying, or it stops with a failure status and an error in the
 *     log. It never ends with a success status: a supervisor that restarts on failure
 *     would leave it down, and a deploy pipeline would report a successful run.
 *   - The log names what the database lacks, without filling up.
 *   - While it keeps trying, the health check says it is not ready and clients are told
 *     to retry.
 *   - Once the database has room, syncing starts without anyone restarting the server.
 *
 * The same shortage under a server that is already running (Postgres comes back from a
 * restart with no walsender to spare) is covered too.
 *
 * Needs a Postgres the test can configure and restart: see own-postgres.ts. The suite
 * skips where there is none. Known gaps are marked with their issue and fail under
 * SECURITY_STRICT=1.
 */

import assert from "node:assert/strict";
import net from "node:net";
import { after, before, describe, it } from "node:test";
import { StartupFailure, TargetServer, knownGap, qs, request, rowsOf, sleep } from "./harness.ts";
import { ShapeMirror, canonicalRow } from "./mirror.ts";
import { OwnPostgres } from "./own-postgres.ts";
import { PostgresWireClient } from "../../src/pg/wire.ts";

const ISSUE = "(#142)";
const EXIT_GAP = `when the replication connection is refused at startup the server ends with status 0 after one warning ${ISSUE}`;

const ENV = { SLIPSTREAM_INSECURE: "true" };
/** How long a server gets to show what it does before it is examined. */
const WATCH_MS = 6_000;

interface Answer {
  status: number;
  retryAfter: string | undefined;
  body: string;
}

interface Seen {
  /** undefined while the server is running; otherwise the status it ended with. */
  exitCode: number | null | undefined;
  log: string;
  health?: Answer;
  shape?: Answer;
  query?: Answer;
  /** Set when the scenario has a repair step: what happened afterwards. */
  repaired?: { healthyAfterMs: number | undefined; client: string | undefined; exitCode: number | null | undefined };
}

interface Scenario {
  name: string;
  /** What the log has to mention. */
  names: RegExp;
  settings: string[];
  /** Restart the server on its existing storage instead of starting it for the first time. */
  restart?: boolean;
  /** Makes the database unready; returns how to undo it, or nothing when only the operator can. */
  prepare(own: OwnPostgres): Promise<{ url?: string; repair?: () => Promise<void>; cleanUp?: () => Promise<void> }>;
  gap?: boolean;
}

/** Occupies one walsender for as long as the returned connection stays open. */
async function holdWalsender(own: OwnPostgres): Promise<PostgresWireClient> {
  const holder = PostgresWireClient.fromUrl(own.url, true);
  await holder.connect();
  return holder;
}

/**
 * A stand-in for a connection pooler in front of Postgres: it passes ordinary
 * connections through and answers a replication connection the way PgBouncer in
 * transaction mode does. Returns the port and how to close it.
 */
async function pooler(upstream: URL): Promise<{ port: number; close: () => Promise<void> }> {
  const sockets = new Set<net.Socket>();
  const server = net.createServer((client) => {
    sockets.add(client);
    client.on("close", () => sockets.delete(client));
    client.on("error", () => {});
    let buffered = Buffer.alloc(0);
    const onData = (chunk: Buffer): void => {
      buffered = Buffer.concat([buffered, chunk]);
      if (buffered.length < 8) return;
      const length = buffered.readInt32BE(0);
      const code = buffered.readInt32BE(4);
      if (length === 8 && code === 80877103) {
        // SSLRequest: this pooler speaks plain text.
        buffered = buffered.subarray(8);
        client.write("N");
        if (buffered.length < 8) return;
      }
      if (buffered.length < buffered.readInt32BE(0)) return;
      client.off("data", onData);
      const startup = buffered.subarray(8, buffered.readInt32BE(0)).toString("latin1").split("\0");
      if (startup.includes("replication")) {
        const fields = Buffer.from(`SFATAL\0VFATAL\0C08P01\0Munsupported startup parameter: replication\0\0`, "latin1");
        const head = Buffer.alloc(5);
        head.write("E", 0, "latin1");
        head.writeInt32BE(fields.length + 4, 1);
        client.end(Buffer.concat([head, fields]));
        return;
      }
      const backend = net.connect(Number(upstream.port), upstream.hostname, () => {
        backend.write(buffered);
        client.pipe(backend);
        backend.pipe(client);
      });
      sockets.add(backend);
      backend.on("close", () => {
        sockets.delete(backend);
        client.destroy();
      });
      backend.on("error", () => client.destroy());
      client.on("close", () => backend.destroy());
    };
    client.on("data", onData);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    port: (server.address() as net.AddressInfo).port,
    close: async () => {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

const SCENARIOS: Scenario[] = [
  {
    name: "the database was never switched to logical decoding (wal_level = replica)",
    names: /wal_level/,
    settings: ["wal_level=replica"],
    prepare: async (own) => ({
      repair: async () => {
        await own.stopPg("immediate");
        own.startPg(["wal_level=logical"]);
      },
    }),
  },
  {
    name: "every replication slot is taken",
    names: /replication slots are in use/,
    settings: ["max_replication_slots=2"],
    prepare: async (own) => {
      const admin = await own.connect();
      await admin.query(`SELECT pg_create_logical_replication_slot('other_a', 'pgoutput')`);
      await admin.query(`SELECT pg_create_logical_replication_slot('other_b', 'pgoutput')`);
      await admin.close();
      return {
        repair: async () => {
          const again = await own.connect();
          await again.query(`SELECT pg_drop_replication_slot('other_a')`);
          await again.close();
        },
      };
    },
  },
  {
    name: "every walsender is in use",
    names: /max_wal_senders/,
    settings: ["max_wal_senders=1"],
    gap: true,
    prepare: async (own) => {
      const holder = await holdWalsender(own);
      return { repair: () => holder.close(), cleanUp: () => holder.close().catch(() => {}) };
    },
  },
  {
    name: "every walsender is in use when the server is restarted (a deploy)",
    names: /max_wal_senders/,
    settings: ["max_wal_senders=1"],
    restart: true,
    gap: true,
    prepare: async (own) => {
      const holder = await holdWalsender(own);
      return { repair: () => holder.close(), cleanUp: () => holder.close().catch(() => {}) };
    },
  },
  {
    name: "the database URL is the one of a connection pooler that refuses replication",
    names: /replication/,
    settings: [],
    gap: true,
    prepare: async (own) => {
      const upstream = new URL(own.url);
      const front = await pooler(upstream);
      const url = new URL(own.url);
      url.port = String(front.port);
      url.searchParams.set("sslmode", "disable");
      return { url: url.toString(), cleanUp: front.close };
    },
  },
];

const ownPostgres = await OwnPostgres.start();
const unavailable = typeof ownPostgres === "string" ? ownPostgres : undefined;
if (typeof ownPostgres !== "string") await ownPostgres.destroy();

async function ask(port: number, target: string): Promise<Answer> {
  try {
    const res = await request(port, target, { timeoutMs: 8_000 });
    return { status: res.status, retryAfter: res.headers["retry-after"] as string | undefined, body: String(res.body).slice(0, 300) };
  } catch (err) {
    return { status: 0, retryAfter: undefined, body: String(err).slice(0, 200) };
  }
}

function compare(got: string[], want: string[]): string | undefined {
  const a = [...got].sort();
  const b = [...want].sort();
  return a.length === b.length && a.every((row, i) => row === b[i]) ? undefined : `Postgres has ${b.length} rows, the client holds ${a.length}`;
}

async function play(scenario: Scenario): Promise<Seen> {
  const own = await OwnPostgres.start(scenario.settings);
  if (typeof own === "string") throw new Error(own);
  let server: TargetServer | undefined;
  let cleanUp: (() => Promise<void>) | undefined;
  try {
    let admin = await own.connect();
    await admin.query(`CREATE TABLE t (id int PRIMARY KEY, v text); INSERT INTO t SELECT g, 'v' || g FROM generate_series(1, 20) g`);
    await admin.close();

    let resume: TargetServer | undefined;
    if (scenario.restart) {
      resume = await TargetServer.start({ databaseUrl: own.url, env: ENV });
      const first = new ShapeMirror(() => resume!.port, { table: "t" });
      await first.catchUp();
      await resume.end("SIGTERM");
    }
    const prepared = await scenario.prepare(own);
    cleanUp = prepared.cleanUp;
    const seen: Seen = { exitCode: undefined, log: "" };
    try {
      server = await TargetServer.start({ databaseUrl: prepared.url ?? own.url, env: ENV, resume, startTimeoutMs: WATCH_MS, keepUnhealthy: true });
    } catch (err) {
      if (!(err instanceof StartupFailure)) throw err;
      // With `resume` the harness keeps the storage directory; remove it through the old handle.
      await resume?.stop().catch(() => {});
      seen.exitCode = err.exitCode;
      seen.log = err.logs;
    }
    if (server) {
      // A server whose replication is not ready listens only after its own wait for the
      // database (about 5 s). On a slow machine that is later than the watch time, and a
      // database restart before that moment is another scenario (the last one in this file).
      for (const until = Date.now() + 15_000; Date.now() < until && server.alive(); await sleep(200)) {
        if ((await ask(server.port, "/v1/health")).status !== 0) break;
      }
      seen.health = await ask(server.port, "/v1/health");
      seen.shape = await ask(server.port, `/v1/shape?${qs({ table: "t", offset: "-1" })}`);
      seen.query = await ask(server.port, `/v1/query?${qs({ sql: "SELECT count(*) AS c FROM t", offset: "-1" })}`);
      seen.log = server.logs();
      if (!server.alive()) seen.exitCode = null;
    }

    if (prepared.repair) {
      await prepared.repair();
      admin = await own.connect();
      await admin.query(`INSERT INTO t VALUES (21, 'after the repair')`);
      const repaired: NonNullable<Seen["repaired"]> = { healthyAfterMs: undefined, client: "no server to ask", exitCode: seen.exitCode };
      if (server) {
        const from = Date.now();
        while (Date.now() - from < 30_000 && server.alive()) {
          if ((await server.health(1_000)).ok) {
            repaired.healthyAfterMs = Date.now() - from;
            break;
          }
          await sleep(200);
        }
        if (repaired.healthyAfterMs !== undefined) {
          const client = new ShapeMirror(() => server!.port, { table: "t" });
          await client.catchUp();
          await admin.query(`INSERT INTO t VALUES (22, 'and one more')`);
          const want = (await rowsOf(admin, "SELECT * FROM t")).map(canonicalRow);
          let verdict: string | undefined = "never compared";
          for (const until = Date.now() + 10_000; Date.now() < until; await sleep(150)) {
            await client.catchUp();
            verdict = client.refused ?? compare([...client.rows.values()].map(canonicalRow), want);
            if (verdict === undefined) break;
          }
          repaired.client = verdict;
        } else {
          repaired.client = "the server did not become healthy";
        }
        repaired.exitCode = server.alive() ? undefined : null;
      }
      seen.repaired = repaired;
      await admin.close();
    }
    return seen;
  } finally {
    await cleanUp?.().catch(() => {});
    await server?.stop().catch(() => {});
    await own.destroy();
  }
}

describe("the database is not ready for the server's replication", { skip: unavailable && `no Postgres of its own: ${unavailable}` }, () => {
  const seen = new Map<string, Seen>();
  const failed = new Map<string, string>();

  before(async () => {
    // One instance each, side by side: every scenario spends most of its time waiting.
    await Promise.all(
      SCENARIOS.map(async (scenario) => {
        try {
          seen.set(scenario.name, await play(scenario));
        } catch (err) {
          failed.set(scenario.name, String((err as Error)?.stack ?? err).slice(0, 600));
        }
      }),
    );
  });

  for (const scenario of SCENARIOS) {
    describe(scenario.name, () => {
      const outcome = (): Seen => {
        assert.equal(failed.get(scenario.name), undefined, "the scenario could not be played");
        const s = seen.get(scenario.name);
        assert.ok(s, "the scenario was not played");
        return s;
      };
      const gap = scenario.gap ? knownGap(EXIT_GAP) : {};

      it("the server keeps trying, or stops with a failure status", gap, () => {
        const s = outcome();
        if (s.exitCode === undefined) return;
        assert.notEqual(s.exitCode, 0, `the server ended with status 0. Its log:\n${s.log.slice(-600)}`);
        assert.notEqual(s.exitCode, null, "the server was ended by a signal");
      });

      it("a server that stopped says so with an error in the log", gap, () => {
        const s = outcome();
        if (s.exitCode === undefined) return;
        assert.match(s.log, /"level":"(error|fatal)"/, `no error line. The log:\n${s.log.slice(-600)}`);
      });

      it("the log names what the database lacks", () => {
        assert.match(outcome().log, scenario.names);
      });

      it("the log does not fill up", () => {
        const lines = outcome().log.trim().split("\n").length;
        assert.ok(lines <= 20, `${lines} log lines in ${WATCH_MS / 1000} s`);
      });

      it("no password in the log", () => {
        assert.doesNotMatch(outcome().log, /postgres:password|"password"/);
      });

      it("while it keeps trying, the health check does not say ready", () => {
        const s = outcome();
        if (s.exitCode !== undefined) return;
        assert.notEqual(s.health?.status, 200, s.health?.body);
      });

      for (const kind of ["shape", "query"] as const) {
        it(`while it keeps trying, a ${kind === "shape" ? "shape request" : "live query"} is told to retry`, () => {
          const s = outcome();
          if (s.exitCode !== undefined) return;
          const answer = s[kind];
          assert.ok(answer, "not asked");
          assert.equal(answer.status, 503, answer.body);
          assert.ok(answer.retryAfter, "no Retry-After header");
        });
      }

      if (scenario.name.includes("pooler")) return;

      it("once the database has room, the server syncs without being restarted", gap, () => {
        const s = outcome();
        assert.ok(s.repaired, "the repair was not played");
        // A server that stopped with a failure status is restarted by its supervisor: also fine.
        if (s.exitCode !== undefined && s.exitCode !== 0 && s.exitCode !== null) return;
        assert.notEqual(s.repaired.healthyAfterMs, undefined, `not healthy within 30 s (server ${s.exitCode === undefined ? "running" : "ended with status " + String(s.exitCode)})`);
        assert.equal(s.repaired.client, undefined);
      });
    });
  }
});

describe("Postgres comes back from a restart with no walsender to spare, under the running server", { skip: unavailable && `no Postgres of its own: ${unavailable}` }, () => {
  let own: OwnPostgres;
  let server: TargetServer | undefined;
  let setupError: string | undefined;
  const during: { alive?: boolean; health: number[]; logAdded: string; follower?: string; newClient?: string } = { health: [], logAdded: "" };
  const afterwards: { alive?: boolean; healthyAfterMs?: number; follower?: string; refetches?: number; newClient?: string; live?: string; health?: number } = {};

  before(async () => {
    try {
      const made = await OwnPostgres.start();
      if (typeof made === "string") throw new Error(made);
      own = made;
      let admin = await own.connect();
      await admin.query(`CREATE TABLE t (id int PRIMARY KEY, v text); INSERT INTO t SELECT g, 'v' || g FROM generate_series(1, 20) g`);
      server = await TargetServer.start({ databaseUrl: own.url, env: ENV });
      const port = (): number => server!.port;
      const follower = new ShapeMirror(port, { table: "t" });
      await follower.catchUp();
      const live = new ShapeMirror(port, { sql: "SELECT count(*) AS c FROM t" }, "/v1/query");
      await live.catchUp();
      await admin.close();

      await own.stopPg("immediate");
      own.startPg(["max_wal_senders=0"]);
      admin = await own.connect();
      await admin.query(`INSERT INTO t VALUES (21, 'a'), (22, 'b')`);
      await admin.query(`UPDATE t SET v = 'changed' WHERE id = 1`);
      const logBefore = server.logs().length;
      for (const until = Date.now() + WATCH_MS; Date.now() < until; await sleep(400)) {
        during.health.push((await ask(port(), "/v1/health")).status);
      }
      during.alive = server.alive();
      during.logAdded = server.logs().slice(logBefore);
      // What clients hold now is allowed to be behind; it must not be something Postgres never held.
      await follower.catchUp().catch(() => {});
      during.follower = follower.refused;
      const stale = new ShapeMirror(port, { table: "t" });
      await stale.catchUp().catch(() => {});
      during.newClient = stale.refused;
      await admin.close();

      await own.stopPg("immediate");
      own.startPg();
      admin = await own.connect();
      await admin.query(`INSERT INTO t VALUES (23, 'c')`);
      const want = async (): Promise<string[]> => (await rowsOf(admin, "SELECT * FROM t")).map(canonicalRow);
      const from = Date.now();
      afterwards.follower = "never compared";
      while (Date.now() - from < 30_000) {
        await follower.catchUp().catch(() => {});
        afterwards.follower = follower.refused ?? compare([...follower.rows.values()].map(canonicalRow), await want());
        if (afterwards.follower === undefined) {
          afterwards.healthyAfterMs = Date.now() - from;
          break;
        }
        await sleep(250);
      }
      afterwards.refetches = follower.refetches;
      const fresh = new ShapeMirror(port, { table: "t" });
      await fresh.catchUp().catch((err: unknown) => {
        fresh.refused = String(err).slice(0, 120);
      });
      afterwards.newClient = fresh.refused ?? compare([...fresh.rows.values()].map(canonicalRow), await want());
      await live.catchUp().catch((err: unknown) => {
        live.refused = String(err).slice(0, 120);
      });
      const count = [...live.rows.values()][0]?.c;
      afterwards.live = live.refused ?? (String(count) === String((await want()).length) ? undefined : `the live count says ${String(count)}, Postgres has ${(await want()).length} rows`);
      afterwards.health = (await ask(port(), "/v1/health")).status;
      afterwards.alive = server.alive();
      await admin.close();
    } catch (err) {
      setupError = String((err as Error)?.stack ?? err).slice(0, 600);
    }
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await own?.destroy();
  });

  const ready = (): void => assert.equal(setupError, undefined, "the scenario could not be played");

  it("the server keeps running", () => {
    ready();
    assert.equal(during.alive, true);
  });
  it("the health check does not say ready while replication cannot connect", () => {
    ready();
    assert.ok(during.health.length > 5, "health was not sampled");
    assert.ok(!during.health.slice(-5).includes(200), `health answered ${during.health.join(", ")}`);
  });
  it("the log names what the database lacks", () => {
    ready();
    assert.match(during.logAdded, /max_wal_senders/);
  });
  it("the log does not fill up", () => {
    ready();
    const lines = during.logAdded.trim().split("\n").filter(Boolean).length;
    assert.ok(lines <= 20, `${lines} log lines in ${WATCH_MS / 1000} s`);
  });
  it("clients of an existing shape are still answered", () => {
    ready();
    assert.equal(during.follower, undefined);
    assert.equal(during.newClient, undefined);
  });
  it("once a walsender is free, a client that was following is right again", () => {
    ready();
    assert.equal(afterwards.follower, undefined);
  });
  it("that client was not made to start over", () => {
    ready();
    assert.equal(afterwards.refetches, 0);
  });
  it("a new client holds what Postgres holds", () => {
    ready();
    assert.equal(afterwards.newClient, undefined);
  });
  it("a live query is right again", () => {
    ready();
    assert.equal(afterwards.live, undefined);
  });
  it("the health check says ready again and the server was never restarted", () => {
    ready();
    assert.equal(afterwards.health, 200);
    assert.equal(afterwards.alive, true);
  });
});

/**
 * The server's first seconds. Until its first replication handshake has succeeded or
 * about 5 s have passed, the server does not listen yet. If the database goes away in
 * that window (here: it is not ready for replication, and the operator restarts it with
 * the missing setting), the server must still be there afterwards.
 */
describe("the database is restarted while the server is still starting", { skip: unavailable && `no Postgres of its own: ${unavailable}` }, () => {
  const START_GAP = `a database restart in the server's first seconds, while replication is not ready, ends the server with status 0 and no log line ${ISSUE}`;
  let own: OwnPostgres | undefined;
  let server: TargetServer | undefined;
  let setupError: string | undefined;
  const seen: { aliveAfterMs?: number; exitCode?: number | null; healthyAfterMs?: number; client?: string; log: string } = { log: "" };

  before(async () => {
    try {
      const made = await OwnPostgres.start(["wal_level=replica"]);
      if (typeof made === "string") throw new Error(made);
      own = made;
      let admin = await own.connect();
      await admin.query(`CREATE TABLE t (id int PRIMARY KEY, v text); INSERT INTO t SELECT g, 'v' || g FROM generate_series(1, 20) g`);
      await admin.close();
      // 1.5 s after the server process starts, the operator restarts Postgres with the setting it lacked.
      server = await TargetServer.start({ databaseUrl: own.url, env: ENV, startTimeoutMs: 1_500, keepUnhealthy: true });
      await own.stopPg("immediate");
      own.startPg(["wal_level=logical"]);
      const from = Date.now();
      while (Date.now() - from < 30_000 && server.alive()) {
        if ((await server.health(1_000).catch(() => ({ ok: false }))).ok) {
          seen.healthyAfterMs = Date.now() - from;
          break;
        }
        await sleep(200);
      }
      seen.aliveAfterMs = Date.now() - from;
      seen.log = server.logs();
      if (!server.alive()) {
        seen.exitCode = null;
        seen.client = "the server is not running";
        return;
      }
      if (seen.healthyAfterMs === undefined) {
        seen.client = "the server did not become healthy";
        return;
      }
      admin = await own.connect();
      const client = new ShapeMirror(() => server!.port, { table: "t" });
      await client.catchUp();
      await admin.query(`INSERT INTO t VALUES (21, 'after the restart')`);
      const want = (await rowsOf(admin, "SELECT * FROM t")).map(canonicalRow);
      seen.client = "never compared";
      for (const until = Date.now() + 10_000; Date.now() < until && seen.client !== undefined; await sleep(150)) {
        await client.catchUp();
        seen.client = client.refused ?? compare([...client.rows.values()].map(canonicalRow), want);
      }
      await admin.close();
    } catch (err) {
      if (err instanceof StartupFailure) {
        seen.exitCode = err.exitCode;
        seen.log = err.logs;
        seen.client = "the server is not running";
      } else {
        setupError = String((err as Error)?.stack ?? err).slice(0, 600);
      }
    }
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await own?.destroy();
  });

  it("the server is still running, or has stopped with a failure status and an error in the log", knownGap(START_GAP), () => {
    assert.equal(setupError, undefined);
    if (seen.exitCode === undefined) return;
    assert.ok(seen.exitCode !== 0 && seen.exitCode !== null, `the server ended with status ${String(seen.exitCode)}`);
    assert.match(seen.log, /"level":"error"/, "no error line in the log");
  });
  it("a server that kept running is healthy within 30 s and a client gets what Postgres holds", knownGap(START_GAP), () => {
    assert.equal(setupError, undefined);
    // A server that stopped with a failure status is restarted by its supervisor: also fine.
    if (seen.exitCode !== undefined && seen.exitCode !== 0 && seen.exitCode !== null) return;
    assert.notEqual(seen.healthyAfterMs, undefined, seen.exitCode === undefined ? "not healthy within 30 s" : `the server ended with status ${String(seen.exitCode)}`);
    assert.equal(seen.client, undefined);
  });
  it("no password in the log", () => {
    assert.equal(setupError, undefined);
    assert.doesNotMatch(seen.log, /postgres:\/\/[^\s"]*:[^\s"@]+@/);
  });
});
