/**
 * A Postgres that stops answering without closing its connections (issue #83).
 *
 * The live tests put `PgFreezeProxy` between the server and a real Postgres and stop
 * it carrying bytes. Nothing is closed, so the only way to notice is to expect an
 * answer and not get one. The tests check that this is noticed (connect deadline,
 * replication watchdog, silent-query probe), that the server says so (`/v1/health`,
 * 503 + retry-after, a log line), that a healthy but slow or idle database is left
 * alone, and that reconnecting neither loses nor repeats a commit.
 */
import assert from "node:assert/strict";
import net from "node:net";
import { after, before, describe, it } from "node:test";
import { isTransientDatabaseError } from "../src/http/handler.ts";
import {
  startElectricServer,
  type RunningElectricServer,
} from "../src/http/server.ts";
import {
  PgTimeoutError,
  ReplicationIdlePolicy,
  SilenceWatchdog,
  isNoAnswerError,
  pgTimeoutFromEnv,
  sharedProbe,
  withDeadline,
} from "../src/pg/liveness.ts";
import {
  parsePgDurationMs,
  parsePostgresUrl,
  PostgresConnectionError,
  PostgresSnapshotProvider,
  PostgresWireClient,
} from "../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";
import { PgFreezeProxy } from "./pg-freeze-proxy.ts";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const nextTurn = () => new Promise<void>((r) => setImmediate(r));

async function until(
  what: string,
  timeoutMs: number,
  check: () => boolean | Promise<boolean>
): Promise<number> {
  const startedAt = Date.now();
  for (;;) {
    if (await check()) return Date.now() - startedAt;
    if (Date.now() - startedAt > timeoutMs) {
      throw new Error(`${what}: not within ${timeoutMs} ms`);
    }
    await sleep(25);
  }
}

describe("SilenceWatchdog", () => {
  function harness(
    over: Partial<ConstructorParameters<typeof SilenceWatchdog>[0]> = {}
  ) {
    const state = {
      now: 0,
      count: 0,
      expecting: true,
      closed: false,
      quiet: 0,
      timeouts: 0,
    };
    const dog = new SilenceWatchdog({
      timeoutMs: 1000,
      checkIntervalMs: 100,
      autoCheck: false,
      now: () => state.now,
      activity: () => state.count,
      expecting: () => state.expecting,
      isClosed: () => state.closed,
      onTimeout: () => {
        state.timeouts++;
        return false;
      },
      ...over,
    });
    dog.start();
    /** Advances the clock in steps of one check interval. */
    const run = async (ms: number, each?: () => void) => {
      for (let t = 0; t < ms; t += 100) {
        state.now += 100;
        each?.();
        dog.check();
        await nextTurn();
      }
    };
    return { state, dog, run };
  }

  it("fires once the peer has been silent for the timeout, and not before", async () => {
    const { state, dog, run } = harness();
    await run(1000);
    assert.equal(state.timeouts, 0, "the clock starts at the first check");
    await run(100);
    assert.equal(state.timeouts, 1);
    assert.equal(dog.running, false, "onTimeout returned false, so it stops");
    await run(2000);
    assert.equal(state.timeouts, 1);
  });

  it("never fires while the peer keeps sending", async () => {
    const { state, run } = harness();
    await run(10_000, () => {
      if (state.now % 900 === 0) state.count++;
    });
    assert.equal(state.timeouts, 0);
  });

  it("does not count time when nothing is owed", async () => {
    const { state, run } = harness();
    state.expecting = false;
    await run(5000);
    assert.equal(state.timeouts, 0);
    state.expecting = true;
    await run(1000);
    assert.equal(state.timeouts, 0, "the clock starts when a response is first owed");
    await run(100);
    assert.equal(state.timeouts, 1);
  });

  it("asks the peer to speak once it has been quiet for a while", async () => {
    const asked: number[] = [];
    const { state, run } = harness({
      quietAfterMs: 500,
      onQuiet: (ms) => asked.push(ms),
    });
    await run(400);
    assert.deepEqual(asked, []);
    await run(300);
    assert.deepEqual(asked, [500, 600]);
    state.count++; // the peer answered
    await run(500);
    assert.deepEqual(asked, [500, 600]);
    assert.equal(state.timeouts, 0);
  });

  it("does not blame the peer for time this process was stalled", async () => {
    const { state, dog, run } = harness();
    await run(500);
    // A 30 s stall: no check ran and nothing could be read from the socket.
    state.now += 30_000;
    dog.check();
    await nextTurn();
    assert.equal(state.timeouts, 0);
    await run(400);
    assert.equal(state.timeouts, 0, "silence so far is 500 + 100 + 400 ms");
    await run(200);
    assert.equal(state.timeouts, 1);
  });

  it("looks again after pending reads before acting on a timeout", async () => {
    const { state, dog, run } = harness();
    await run(1000);
    state.now += 100;
    dog.check(); // decides to time out...
    state.count++; // ...but the read that was waiting behind the timer runs first
    await nextTurn();
    assert.equal(state.timeouts, 0);
    assert.equal(dog.running, true);
    await run(1100);
    assert.equal(state.timeouts, 1);
  });

  it("starts over when the check says the peer is alive", async () => {
    let resolveProbe!: (alive: boolean) => void;
    let probes = 0;
    const { state, dog, run } = harness({
      onTimeout: () => {
        probes++;
        return new Promise<boolean>((r) => (resolveProbe = r));
      },
    });
    await run(1100);
    assert.equal(probes, 1);
    await run(5000);
    assert.equal(probes, 1, "no second check while the first is still running");
    resolveProbe(true);
    await nextTurn();
    assert.equal(dog.running, true);
    await run(900);
    assert.equal(probes, 1, "the clock started again when the check came back");
    await run(100);
    assert.equal(probes, 2);
    resolveProbe(false);
    await nextTurn();
    assert.equal(dog.running, false);
    void state;
  });

  it("follows a timeout that changes while it runs", async () => {
    let timeoutMs = 4000;
    const { state, run } = harness({ timeoutMs: () => timeoutMs });
    await run(1500);
    assert.equal(state.timeouts, 0, "the longer timeout applies");
    // The owner shortens it while the peer is already silent: silence so far counts.
    timeoutMs = 1000;
    await run(100);
    assert.equal(state.timeouts, 1);

    // And the other way round: a longer timeout gives a silent peer more time.
    timeoutMs = 1000;
    const second = harness({ timeoutMs: () => timeoutMs });
    await second.run(900);
    timeoutMs = 3000;
    await second.run(2000);
    assert.equal(second.state.timeouts, 0);
    await second.run(200);
    assert.equal(second.state.timeouts, 1);

    // Zero means no timeout for now, not "time out at once".
    timeoutMs = 1000;
    const third = harness({ timeoutMs: () => timeoutMs });
    timeoutMs = 0;
    await third.run(5000);
    assert.equal(third.state.timeouts, 0);
    assert.equal(third.dog.running, true);
  });

  it("stops itself when the connection is gone", async () => {
    const { state, dog, run } = harness();
    await run(300);
    state.closed = true;
    await run(2000);
    assert.equal(state.timeouts, 0);
    assert.equal(dog.running, false);
  });

  it("runs on a real timer and does not keep the process alive", async () => {
    let fired = 0;
    const dog = new SilenceWatchdog({
      timeoutMs: 120,
      activity: () => 0,
      onTimeout: () => {
        fired++;
        return false;
      },
    });
    dog.start();
    await until("timeout on a real timer", 3000, () => fired === 1);
    assert.equal(dog.running, false);
  });
});

describe("liveness helpers", () => {
  it("withDeadline rejects with the timeout error and ignores a late result", async () => {
    let gaveUp = false;
    const late = new Promise<string>((r) => setTimeout(() => r("late"), 150));
    await assert.rejects(
      withDeadline(late, 30, () => {
        gaveUp = true;
        return new PgTimeoutError("too slow");
      }),
      (err: Error) => err instanceof PgTimeoutError && /ETIMEDOUT/.test(err.message)
    );
    assert.equal(gaveUp, true);
    assert.equal(await withDeadline(Promise.resolve("ok"), 30, () => new Error("x")), "ok");
    assert.equal(await withDeadline(late, 0, () => new Error("x")), "late");
    await assert.rejects(
      withDeadline(Promise.reject(new Error("boom")), 1000, () => new Error("x")),
      /boom/
    );
  });

  it("a timeout is a transient database error, also as a plain Error from a worker", () => {
    const err = new PgTimeoutError("Postgres at db:5432 did not answer within 10 s");
    assert.equal(err.code, "ETIMEDOUT");
    assert.equal(isTransientDatabaseError(err), true);
    assert.equal(isTransientDatabaseError(new Error(err.message)), true);
  });

  it("tells no answer from an answer that is an error", () => {
    const errno = (code: string) => Object.assign(new Error(code), { code });
    for (const dead of [
      new PgTimeoutError("x"),
      errno("ECONNREFUSED"),
      errno("ECONNRESET"),
      errno("EHOSTUNREACH"),
      new Error("PostgreSQL stream ended by server"),
      new Error("PostgreSQL TCP socket closed"),
      new Error("PostgreSQL closed connection during SSLRequest"),
    ]) {
      assert.equal(isNoAnswerError(dead), true, dead.message);
    }
    for (const answered of [
      new Error("Postgres connection error (53300): sorry, too many clients already"),
      new Error("Postgres connection error (57P03): the database system is shutting down"),
      new Error("Postgres connection error (28P01): password authentication failed"),
      new Error("self-signed certificate in certificate chain"),
      errno("ENOTFOUND"),
      errno("EAI_AGAIN"),
    ]) {
      assert.equal(isNoAnswerError(answered), false, answered.message);
    }
  });

  it("reads timeouts from the environment, falling back on nonsense", () => {
    const name = "ELECTRIC_TEST_LIVENESS_TIMEOUT";
    try {
      delete process.env[name];
      assert.equal(pgTimeoutFromEnv(name, 7), 7);
      process.env[name] = "250";
      assert.equal(pgTimeoutFromEnv(name, 7), 250);
      process.env[name] = "0";
      assert.equal(pgTimeoutFromEnv(name, 7), 0);
      process.env[name] = "soon";
      assert.equal(pgTimeoutFromEnv(name, 7), 7);
      process.env[name] = "-5";
      assert.equal(pgTimeoutFromEnv(name, 7), 7);
    } finally {
      delete process.env[name];
    }
  });

  it("parses durations as SHOW prints them", () => {
    assert.equal(parsePgDurationMs("1min"), 60_000);
    assert.equal(parsePgDurationMs("60s"), 60_000);
    assert.equal(parsePgDurationMs("500ms"), 500);
    assert.equal(parsePgDurationMs("2h"), 7_200_000);
    assert.equal(parsePgDurationMs("0"), 0);
    assert.equal(parsePgDurationMs("1500"), 1500);
    assert.equal(parsePgDurationMs(""), 0);
    assert.equal(parsePgDurationMs("soon"), 0);
  });

  it("lengthens the idle timeout only for streams that keep stalling with nothing applied", () => {
    let now = 0;
    const policy = new ReplicationIdlePolicy(1000, {
      maxScale: 8,
      forgetAfterMs: 60_000,
      now: () => now,
    });
    /** A stream that answers for `healthyMs` and is then silent until it times out. */
    const stall = (healthyMs: number) => {
      policy.noteStreamStart();
      const timeoutMs = policy.timeoutMs;
      now += healthyMs + timeoutMs;
      policy.noteIdleTimeout(timeoutMs);
    };
    assert.equal(policy.timeoutMs, 1000);
    // An outage: the stream times out once, and the next one gets the same timeout.
    stall(5000);
    assert.equal(policy.timeoutMs, 1000);
    // The next streams start, apply nothing and go quiet as well.
    stall(5000);
    assert.equal(policy.timeoutMs, 2000);
    stall(5000);
    assert.equal(policy.timeoutMs, 4000);
    stall(5000);
    stall(5000);
    stall(5000);
    assert.equal(policy.timeoutMs, 8000, "capped");
    // A stream gets past the stall and applies a commit: back to the base.
    policy.noteStreamStart();
    policy.noteCommitApplied();
    assert.equal(policy.timeoutMs, 1000);

    // Two outages a long healthy time apart are two first timeouts, also when nothing
    // was applied in between.
    stall(5000);
    stall(120_000);
    assert.equal(policy.timeoutMs, 1000);
    // The time spent waiting for the timeout itself does not count as healthy.
    stall(5000);
    stall(5000);
    stall(5000);
    assert.equal(policy.timeoutMs, 8000);
    stall(55_000);
    assert.equal(policy.timeoutMs, 8000);

    assert.equal(new ReplicationIdlePolicy(0).timeoutMs, 0);
  });

  it("shares one probe between callers that ask at the same time", async () => {
    let runs = 0;
    const probe = async () => {
      runs++;
      await sleep(30);
      return true;
    };
    const answers = await Promise.all([
      sharedProbe("k", probe),
      sharedProbe("k", probe),
      sharedProbe("other", probe),
    ]);
    assert.deepEqual(answers, [true, true, true]);
    assert.equal(runs, 2);
    await sharedProbe("k", probe);
    assert.equal(runs, 3, "a finished probe is not reused");
  });
});

describe("connect deadline", () => {
  /** Accepts connections and never says a word, like a frozen database host. */
  async function silentServer() {
    const sockets = new Set<net.Socket>();
    let closedByClient = 0;
    const server = net.createServer((sock) => {
      sockets.add(sock);
      sock.on("data", () => {});
      sock.on("error", () => {});
      sock.on("close", () => {
        closedByClient++;
        sockets.delete(sock);
      });
    });
    await new Promise<void>((r) => server.listen(0, "127.0.0.1", () => r()));
    return {
      port: (server.address() as net.AddressInfo).port,
      closedByClient: () => closedByClient,
      close: async () => {
        for (const s of sockets) s.destroy();
        await new Promise<void>((r) => server.close(() => r()));
      },
    };
  }

  it("gives up on a server that accepts the connection and never answers", async () => {
    const srv = await silentServer();
    try {
      for (const sslMode of ["disable", "require"] as const) {
        const client = new PostgresWireClient({
          host: "127.0.0.1",
          port: srv.port,
          user: "postgres",
          database: "postgres",
          sslMode,
          connectTimeoutMs: 200,
        });
        const startedAt = Date.now();
        await assert.rejects(client.connect(), (err: Error) => {
          // As every failure to open a connection, with the timeout as its cause.
          assert.ok(err instanceof PostgresConnectionError, String(err));
          assert.ok(err.cause instanceof PgTimeoutError, String(err.cause));
          assert.equal(err.code, "ETIMEDOUT");
          assert.match(
            err.message,
            sslMode === "require"
              ? /did not answer within 0\.2 s while negotiating TLS/
              : /did not answer within 0\.2 s while authenticating/
          );
          assert.equal(isTransientDatabaseError(err), true);
          return true;
        });
        const took = Date.now() - startedAt;
        assert.ok(took >= 190 && took < 2000, `took ${took} ms`);
        assert.equal(client.isConnected, false);
      }
      await until("the abandoned sockets are closed", 2000, () => srv.closedByClient() === 2);
    } finally {
      await srv.close();
    }
  });

  it("reads the default from ELECTRIC_PG_CONNECT_TIMEOUT_MS", async () => {
    const srv = await silentServer();
    const prev = process.env.ELECTRIC_PG_CONNECT_TIMEOUT_MS;
    process.env.ELECTRIC_PG_CONNECT_TIMEOUT_MS = "150";
    try {
      const client = PostgresWireClient.fromUrl(
        `postgresql://postgres@127.0.0.1:${srv.port}/postgres`
      );
      await assert.rejects(client.connect(), /did not answer within 0\.15 s/);
    } finally {
      if (prev === undefined) delete process.env.ELECTRIC_PG_CONNECT_TIMEOUT_MS;
      else process.env.ELECTRIC_PG_CONNECT_TIMEOUT_MS = prev;
      await srv.close();
    }
  });

  it("covers a custom streamFactory that never yields a stream", async () => {
    let made: net.Socket | null = null;
    const srv = await silentServer();
    try {
      const client = new PostgresWireClient({
        host: "custom",
        port: 1,
        user: "postgres",
        database: "postgres",
        connectTimeoutMs: 100,
        streamFactory: async () => {
          await sleep(300);
          made = net.createConnection({ host: "127.0.0.1", port: srv.port });
          return made;
        },
      });
      await assert.rejects(
        client.connect(),
        (err: Error) => err.cause instanceof PgTimeoutError
      );
      await until("the late stream is closed, not leaked", 2000, () =>
        Boolean(made?.destroyed)
      );
      assert.equal(client.isConnected, false);
    } finally {
      await srv.close();
    }
  });
});

const livePg = await probeLivePostgres();

describe("a silent query whose connection wakes up while the probe is out", () => {
  const frame = (type: string, payload: Buffer) => {
    const head = Buffer.alloc(5);
    head.write(type, 0, "latin1");
    head.writeInt32BE(payload.length + 4, 1);
    return Buffer.concat([head, payload]);
  };
  const authOk = frame("R", Buffer.from([0, 0, 0, 0]));
  const ready = frame("Z", Buffer.from("I"));
  const notice = frame("N", Buffer.from("SNOTICE\0Mstill working\0\0", "latin1"));
  const done = frame("C", Buffer.from("SELECT 0\0", "latin1"));

  /**
   * Stands in for a Postgres that answers its first connection and no later one. Its
   * first query is silent for `silentMs`, then sends a notice every 100 ms until
   * `finishAfterMs`, then completes: the query is alive while new connections get no
   * answer.
   */
  async function standIn(silentMs: number, finishAfterMs: number) {
    const sockets = new Set<net.Socket>();
    const timers = new Set<ReturnType<typeof setTimeout>>();
    let connections = 0;
    let notices = 0;
    const server = net.createServer((sock) => {
      sockets.add(sock);
      sock.on("error", () => {});
      sock.on("close", () => sockets.delete(sock));
      const first = ++connections === 1;
      let started = false;
      let querying = false;
      sock.on("data", (chunk) => {
        if (!first) return; // a later connection: accept and say nothing
        if (!started) {
          started = true; // the startup message
          sock.write(Buffer.concat([authOk, ready]));
          return;
        }
        if (chunk[0] !== 0x51 /* Q */ || querying) return;
        querying = true;
        const queryAt = Date.now();
        const tick = () => {
          if (sock.destroyed) return;
          if (Date.now() - queryAt >= finishAfterMs) {
            sock.write(Buffer.concat([done, ready]));
            return;
          }
          sock.write(notice);
          notices++;
          timers.add(setTimeout(tick, 100));
        };
        timers.add(setTimeout(tick, silentMs));
      });
    });
    await new Promise<void>((r) => server.listen(0, "127.0.0.1", () => r()));
    return {
      port: (server.address() as net.AddressInfo).port,
      connections: () => connections,
      notices: () => notices,
      close: async () => {
        for (const t of timers) clearTimeout(t);
        for (const s of sockets) s.destroy();
        await new Promise<void>((r) => server.close(() => r()));
      },
    };
  }

  it("keeps the query: bytes on its own connection outweigh a probe that got no answer", async () => {
    // Silent for 500 ms (the response timeout is 300 ms, so the probe goes out), then
    // talking again well before the probe gives up at about 300 + 700 ms.
    const srv = await standIn(500, 1600);
    const client = new PostgresWireClient({
      host: "127.0.0.1",
      port: srv.port,
      user: "postgres",
      database: "postgres",
      sslMode: "disable",
      connectTimeoutMs: 700,
      responseTimeoutMs: 300,
    });
    try {
      await client.connect();
      const startedAt = Date.now();
      const res = await client.query("SELECT 1 WHERE false");
      const took = Date.now() - startedAt;
      assert.equal(res.length, 1);
      assert.ok(took >= 1500, `the query ran to its end (took ${took} ms)`);
      assert.equal(srv.connections(), 2, "the probe was sent, and got no answer");
      assert.ok(srv.notices() >= 8, `notices sent: ${srv.notices()}`);
      assert.equal(client.isConnected, true);
    } finally {
      await client.close().catch(() => {});
      await srv.close();
    }
  });

  it("still gives up when the connection stays silent while the probe gets no answer", async () => {
    const srv = await standIn(60_000, 120_000);
    const client = new PostgresWireClient({
      host: "127.0.0.1",
      port: srv.port,
      user: "postgres",
      database: "postgres",
      sslMode: "disable",
      connectTimeoutMs: 400,
      responseTimeoutMs: 300,
    });
    try {
      await client.connect();
      const startedAt = Date.now();
      await assert.rejects(client.query("SELECT 1"), (err: Error) => {
        assert.match(err.message, /stopped answering: no response for/);
        assert.equal(isTransientDatabaseError(err), true);
        return true;
      });
      const took = Date.now() - startedAt;
      assert.ok(took >= 650 && took < 5000, `took ${took} ms`);
    } finally {
      await client.close().catch(() => {});
      await srv.close();
    }
  });
});

describe("a Postgres that goes quiet without closing its connections", { skip: !livePg }, () => {
  const target = parsePostgresUrl(LIVE_PG_URL);
  const runTag = `${Date.now().toString(36)}${Math.floor(Math.random() * 1e4)}`;
  let admin: PostgresWireClient;
  let proxy: PgFreezeProxy;
  let proxiedUrl: string;

  const TIMEOUT_ENV = {
    ELECTRIC_PG_CONNECT_TIMEOUT_MS: "700",
    ELECTRIC_PG_RESPONSE_TIMEOUT_MS: "500",
    ELECTRIC_REPLICATION_IDLE_TIMEOUT_MS: "1500",
  };
  const savedEnv: Record<string, string | undefined> = {};

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    proxy = new PgFreezeProxy(target.host, target.port);
    const port = await proxy.listen();
    const url = new URL(LIVE_PG_URL);
    url.hostname = "127.0.0.1";
    url.port = String(port);
    proxiedUrl = url.toString();
    for (const [k, v] of Object.entries(TIMEOUT_ENV)) {
      savedEnv[k] = process.env[k];
      process.env[k] = v;
    }
  });

  after(async () => {
    for (const [k, v] of Object.entries(savedEnv)) {
      if (v === undefined) delete process.env[k];
      else process.env[k] = v;
    }
    await proxy?.close();
    await admin?.close().catch(() => {});
  });

  async function waitForSlotInactive(slotName: string): Promise<void> {
    await until(`slot ${slotName} released`, 15_000, async () => {
      const res = await admin.query(
        `SELECT active FROM pg_replication_slots WHERE slot_name = '${slotName}'`
      );
      const row = res[0]?.rows[0];
      return !row || row.active === "f";
    });
  }

  async function dropSlot(slotName: string): Promise<void> {
    await waitForSlotInactive(slotName).catch(() => {});
    await admin
      .query(
        `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '${slotName}'`
      )
      .catch(() => {});
  }

  describe("ordinary queries", () => {
    it("leaves a slow query alone while Postgres still answers new connections", async () => {
      const client = PostgresWireClient.fromUrl(proxiedUrl, false);
      await client.connect();
      try {
        const acceptedBefore = proxy.accepted;
        // Silent for four times the response timeout.
        const res = await client.query("SELECT pg_sleep(2), 42 AS answer");
        assert.equal(res[0]!.rows[0]!.answer, "42");
        assert.ok(
          proxy.accepted > acceptedBefore,
          "the silence should have been checked with a fresh connection"
        );
        assert.equal(client.isConnected, true);
        assert.equal((await client.query("SELECT 1 AS one"))[0]!.rows[0]!.one, "1");
      } finally {
        await client.close();
      }
    });

    it("gives up on a query when nothing answers any more", async () => {
      const client = PostgresWireClient.fromUrl(proxiedUrl, false);
      await client.connect();
      try {
        proxy.freeze();
        const startedAt = Date.now();
        await assert.rejects(client.query("SELECT 1"), (err: Error) => {
          assert.ok(err instanceof PgTimeoutError, String(err));
          assert.match(err.message, /stopped answering: no response for .* and a new connection got no answer either/);
          assert.equal(isTransientDatabaseError(err), true);
          return true;
        });
        const took = Date.now() - startedAt;
        // 500 ms of silence, then a 700 ms connection attempt.
        assert.ok(took >= 1100 && took < 5000, `took ${took} ms`);
        assert.equal(client.isConnected, false);
      } finally {
        proxy.thaw();
        await client.close();
      }
    });

    it("does not time an idle connection", async () => {
      const client = PostgresWireClient.fromUrl(proxiedUrl, false);
      await client.connect();
      try {
        const acceptedBefore = proxy.accepted;
        await sleep(1500);
        assert.equal(proxy.accepted, acceptedBefore, "no probe for an idle connection");
        assert.equal((await client.query("SELECT 1 AS one"))[0]!.rows[0]!.one, "1");
      } finally {
        await client.close();
      }
    });

    it("gives up on a streamed snapshot that stops half way", async () => {
      const client = PostgresWireClient.fromUrl(proxiedUrl, false);
      await client.connect();
      try {
        let batches = 0;
        await assert.rejects(
          client.queryPortalBatches(
            "SELECT g FROM generate_series(1, 200000) g",
            [],
            1000,
            () => {
              if (++batches === 3) proxy.freeze();
            }
          ),
          PgTimeoutError
        );
        assert.ok(batches >= 3);
      } finally {
        proxy.thaw();
        await client.close();
      }
    });
  });

  describe("connections of the snapshot pool", () => {
    const table = `live_pool_${runTag}`;

    before(async () => {
      await admin.query(`CREATE TABLE ${table} (id INT PRIMARY KEY)`);
      await admin.query(`INSERT INTO ${table} VALUES (1)`);
    });

    after(async () => {
      await admin.query(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
    });

    it("gives up on a pooled connection that goes silent, and works again afterwards", async () => {
      const provider = new PostgresSnapshotProvider(proxiedUrl);
      try {
        // Opens the connection that the next call takes from the pool.
        assert.equal((await provider.queryRows("public", table)).rows.length, 1);
        proxy.freeze();
        const startedAt = Date.now();
        await assert.rejects(provider.queryRows("public", table), (err: Error) => {
          assert.match(err.message, /stopped answering: no response for .* and a new connection got no answer either/);
          assert.equal(isTransientDatabaseError(err), true);
          return true;
        });
        const took = Date.now() - startedAt;
        assert.ok(took >= 1100 && took < 5000, `took ${took} ms`);
        proxy.thaw();
        assert.equal((await provider.queryRows("public", table)).rows.length, 1);
      } finally {
        proxy.thaw();
        await provider.close();
      }
    });

    it("gives up on a new pooled connection that gets no answer", async () => {
      const provider = new PostgresSnapshotProvider(proxiedUrl);
      proxy.freeze();
      try {
        const startedAt = Date.now();
        await assert.rejects(provider.queryRows("public", table), (err: Error) => {
          assert.ok(err instanceof PostgresConnectionError, String(err));
          assert.ok(err.cause instanceof PgTimeoutError, String(err.cause));
          assert.match(err.message, /did not answer within 0\.7 s while connecting/);
          assert.equal(isTransientDatabaseError(err), true);
          return true;
        });
        const took = Date.now() - startedAt;
        assert.ok(took >= 650 && took < 4000, `took ${took} ms`);
      } finally {
        proxy.thaw();
        await provider.close();
      }
    });

    it("does not time a caller that waits for a free connection behind a slow query", async () => {
      // One connection, and a query that holds it for twice the connect deadline.
      const provider = new PostgresSnapshotProvider(proxiedUrl, undefined, 1);
      try {
        const slow = provider.queryRows("public", table, "pg_sleep(1.5) IS NOT NULL");
        await sleep(50);
        const waiting = provider.queryRows("public", table);
        assert.equal((await slow).rows.length, 1);
        assert.equal((await waiting).rows.length, 1);
      } finally {
        await provider.close();
      }
    });
  });

  describe("the replication stream", () => {
    async function openStream(opts: {
      name: string;
      /** The table to publish. Never all tables: that changes what other test files may write. */
      table?: string;
      idleTimeoutMs?: number;
      onTransaction?: () => void | Promise<void>;
    }) {
      const slotName = `ets_live_${opts.name}_${runTag}`;
      const pubName = `ets_live_${opts.name}_${runTag}`;
      await admin.query(
        `CREATE PUBLICATION "${pubName}"${opts.table ? ` FOR TABLE ${opts.table}` : ""}`
      );
      const client = PostgresWireClient.fromUrl(proxiedUrl, true);
      await client.connect();
      const abort = new AbortController();
      const idleTimeouts: Error[] = [];
      let streaming = false;
      const ended = client
        .startLogicalReplication({
          slotName,
          publicationName: pubName,
          createSlotIfMissing: true,
          signal: abort.signal,
          statusIntervalMs: 60_000,
          idleTimeoutMs: opts.idleTimeoutMs,
          onIdleTimeout: (err) => idleTimeouts.push(err),
          onAssemblerReady: () => {
            streaming = true;
          },
          onTransaction: async () => {
            await opts.onTransaction?.();
          },
        })
        .then(
          () => null,
          (err: Error) => err
        );
      await until("replication stream started", 10_000, () => streaming);
      return {
        client,
        ended,
        idleTimeouts,
        cleanup: async () => {
          abort.abort();
          proxy.thaw();
          await ended;
          await client.close().catch(() => {});
          await dropSlot(slotName);
          await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
        },
      };
    }

    it("keeps an idle but healthy stream open", async () => {
      const stream = await openStream({ name: "idle", idleTimeoutMs: 400 });
      try {
        // Nothing is written, and our own status updates are a minute apart, so the
        // walsender has no reason to speak unless it is asked.
        const outcome = await Promise.race([stream.ended, sleep(2500).then(() => "open")]);
        assert.equal(outcome, "open");
        assert.deepEqual(stream.idleTimeouts, []);
        assert.equal(stream.client.isConnected, true);
      } finally {
        await stream.cleanup();
      }
    });

    it("keeps the stream open while a transaction takes long to apply", async () => {
      const table = `live_slowapply_${runTag}`;
      await admin.query(`CREATE TABLE ${table} (id INT PRIMARY KEY)`);
      let applied = 0;
      const stream = await openStream({
        name: "slowapply",
        table,
        idleTimeoutMs: 400,
        onTransaction: async () => {
          await sleep(1800);
          applied++;
        },
      });
      try {
        await admin.query(`INSERT INTO ${table} VALUES (1)`);
        await until("the slow transaction is applied", 10_000, () => applied >= 1);
        assert.deepEqual(stream.idleTimeouts, []);
        assert.equal(stream.client.isConnected, true);
      } finally {
        await stream.cleanup();
        await admin.query(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
      }
    });

    it("keeps the stream open while a slow apply holds back more data than we buffer", async () => {
      // The frame queue stops reading from the socket once 4 MiB wait to be applied.
      // Nothing arrives then, and that is our doing, not silence from Postgres.
      const table = `live_backlog_${runTag}`;
      await admin.query(`CREATE TABLE ${table} (id INT PRIMARY KEY, body TEXT)`);
      let applied = 0;
      const stream = await openStream({
        name: "backlog",
        table,
        idleTimeoutMs: 400,
        onTransaction: async () => {
          if (applied === 0) await sleep(2500);
          applied++;
        },
      });
      try {
        await admin.query(`INSERT INTO ${table} VALUES (1, 'first')`);
        await admin.query(
          `INSERT INTO ${table} SELECT g, repeat('x', 1000) FROM generate_series(2, 9001) g`
        );
        await until("both transactions are applied", 20_000, () => applied >= 2);
        assert.deepEqual(stream.idleTimeouts, []);
        assert.equal(stream.client.isConnected, true);
      } finally {
        await stream.cleanup();
        await admin.query(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
      }
    });

    it("keeps the stream open while Postgres skips a large transaction it does not publish", { timeout: 120_000 }, async () => {
      // The walsender replays the whole transaction at its commit record and reads
      // none of our messages meanwhile. Only its own timeout makes it look up, which
      // is why the stream sets `wal_sender_timeout` to the idle timeout. Without
      // that it is silent for about a second here, with it for about 0.3 s.
      const table = `live_unpublished_${runTag}`;
      const published = `live_published_${runTag}`;
      const slotName = `ets_live_skip_${runTag}`;
      const pubName = `ets_live_skip_${runTag}`;
      await admin.query(`CREATE TABLE ${table} (id INT PRIMARY KEY, pad TEXT)`);
      await admin.query(`CREATE TABLE ${published} (id INT PRIMARY KEY)`);
      await admin.query(`CREATE PUBLICATION "${pubName}" FOR TABLE ${published}`);
      const client = PostgresWireClient.fromUrl(proxiedUrl, true);
      await client.connect();
      const abort = new AbortController();
      const idleTimeouts: Error[] = [];
      let streaming = false;
      let received = 0;
      const ended = client
        .startLogicalReplication({
          slotName,
          publicationName: pubName,
          createSlotIfMissing: true,
          signal: abort.signal,
          idleTimeoutMs: 600,
          onIdleTimeout: (err) => idleTimeouts.push(err),
          onAssemblerReady: () => {
            streaming = true;
          },
          onTransaction: () => {
            received++;
          },
        })
        .then(
          () => null,
          (err: Error) => err
        );
      try {
        await until("replication stream started", 10_000, () => streaming);
        assert.equal(
          (await admin.query(
            `SELECT 1 AS found FROM pg_stat_replication WHERE pid IN (SELECT active_pid FROM pg_replication_slots WHERE slot_name = '${slotName}')`
          ))[0]!.rows.length,
          1
        );
        await admin.query(
          `INSERT INTO ${table} SELECT g, repeat('x', 100) FROM generate_series(1, 900000) g`
        );
        await admin.query(`INSERT INTO ${published} VALUES (1)`);
        await until("the commit after the skipped transaction arrives", 30_000, () =>
          received >= 1 || idleTimeouts.length > 0
        );
        assert.deepEqual(idleTimeouts, []);
        assert.equal(client.isConnected, true);
      } finally {
        abort.abort();
        await ended;
        await client.close().catch(() => {});
        await dropSlot(slotName);
        await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
        await admin.query(`DROP TABLE IF EXISTS ${table}, ${published}`).catch(() => {});
      }
    });

    it("closes a stream that stays silent when asked to reply", async () => {
      const stream = await openStream({ name: "frozen", idleTimeoutMs: 600 });
      try {
        await sleep(300);
        proxy.freeze();
        const frozenAt = Date.now();
        const err = await Promise.race([stream.ended, sleep(6000).then(() => "open")]);
        const took = Date.now() - frozenAt;
        assert.ok(err instanceof PgTimeoutError, `stream should have timed out, got ${String(err)}`);
        assert.match(err.message, /Replication stream timed out: Postgres sent nothing for/);
        assert.ok(took < 3000, `took ${took} ms`);
        assert.equal(stream.idleTimeouts.length, 1);
        assert.equal(stream.idleTimeouts[0], err);
      } finally {
        await stream.cleanup();
      }
    });

    it("can be turned off", async () => {
      const stream = await openStream({ name: "off", idleTimeoutMs: 0 });
      try {
        proxy.freeze();
        const outcome = await Promise.race([stream.ended, sleep(2500).then(() => "open")]);
        assert.equal(outcome, "open");
      } finally {
        await stream.cleanup();
      }
    });
  });

  describe("the server", () => {
    interface LogMessage {
      key?: string;
      value?: { id: string; n: string };
      headers: { operation?: string; control?: string };
    }

    it("reports unhealthy, answers new work with 503, reconnects, and neither loses nor repeats a commit", { timeout: 180_000 }, async () => {
      const table = `live_e2e_${runTag}`;
      const slotName = `ets_live_e2e_${runTag}`;
      const pubName = `ets_live_e2e_${runTag}`;
      await admin.query(`CREATE TABLE ${table} (id INT PRIMARY KEY, n INT NOT NULL)`);
      await admin.query(`INSERT INTO ${table} VALUES (0, 0)`);

      const logged: string[] = [];
      const realError = console.error;
      console.error = (...args: unknown[]) => {
        logged.push(args.map(String).join(" "));
      };

      let server: RunningElectricServer | null = null;
      let writing = true;
      let following = true;
      let writer: Promise<void> | null = null;
      let follower: Promise<void> | null = null;
      try {
        server = await startElectricServer({
          port: 0,
          hostname: "127.0.0.1",
          databaseUrl: proxiedUrl,
          slotName,
          publicationName: pubName,
          livePollTimeoutMs: 300,
        });
        const base = server.url.replace(/\/$/, "");
        const health = async () => {
          const res = await fetch(`${base}/v1/health`);
          await res.arrayBuffer();
          return res.status;
        };
        assert.equal(await health(), 200);

        // A client that follows the whole table from the start to the end of the test.
        const insertsSeen = new Map<string, number>();
        const seen = new Map<string, string>();
        const offsets: string[] = [];
        let refetches = 0;
        let followerError: unknown = null;
        follower = (async () => {
          let handle = "";
          let offset = "-1";
          let upToDate = false;
          while (following) {
            const res: Response = await fetch(
              `${base}/v1/shape?table=${table}&offset=${offset}` +
                (handle ? `&handle=${handle}` : "") +
                (upToDate ? "&live=true" : "")
            );
            if (res.status === 409) {
              refetches++;
              handle = "";
              offset = "-1";
              upToDate = false;
              await res.arrayBuffer();
              continue;
            }
            assert.equal(res.status, 200, await res.clone().text());
            const body = (await res.json()) as LogMessage[];
            for (const m of body) {
              const op = m.headers.operation;
              if (!op || !m.value) continue;
              const id = String(m.value.id);
              if (op === "insert") {
                insertsSeen.set(id, (insertsSeen.get(id) ?? 0) + 1);
                seen.set(id, String(m.value.n));
              } else if (op === "update") {
                assert.ok(seen.has(id), `update for row ${id} that was never inserted`);
                seen.set(id, String(m.value.n));
              } else if (op === "delete") {
                seen.delete(id);
              }
            }
            handle = res.headers.get("electric-handle")!;
            const nextOffset = res.headers.get("electric-offset")!;
            if (nextOffset !== offset) offsets.push(nextOffset);
            offset = nextOffset;
            if (res.headers.get("electric-up-to-date") !== null) upToDate = true;
          }
        })().catch((err) => {
          followerError = err;
        });

        // A writer that never stops: it talks to Postgres directly, so the database
        // keeps committing while the server cannot hear it.
        let nextId = 1;
        writer = (async () => {
          while (writing) {
            const id = nextId++;
            await admin.query(`INSERT INTO ${table} VALUES (${id}, 0)`);
            if (id % 3 === 0) {
              await admin.query(`UPDATE ${table} SET n = n + 1 WHERE id = ${id - 1}`);
            }
            await sleep(15);
          }
        })();

        await until("first rows arrive", 10_000, () => seen.size > 5);

        // LIVENESS_CYCLES=20 turns this into a longer soak.
        const cycles = Math.max(3, Number(process.env.LIVENESS_CYCLES ?? 3));
        for (let cycle = 0; cycle < cycles; cycle++) {
          const mode = cycle % 2 === 1 ? "drop" : "hold";
          logged.length = 0;
          await sleep(200);
          proxy.freeze(mode);
          const frozenAt = Date.now();

          // New work that needs the database must be refused quickly, not parked.
          const newShape = fetch(
            `${base}/v1/shape?table=${table}&where=${encodeURIComponent(`id > ${nextId}`)}&offset=-1`
          );
          const newQuery = fetch(
            `${base}/v1/query?sql=${encodeURIComponent(`SELECT id, n FROM ${table} WHERE id > ${nextId}`)}&offset=-1`
          );
          for (const [what, pending] of [
            ["shape", newShape],
            ["live query", newQuery],
          ] as const) {
            const res = await pending;
            const took = Date.now() - frozenAt;
            const text = await res.text();
            assert.equal(res.status, 503, `new ${what} (${mode}): ${text}`);
            assert.equal(res.headers.get("retry-after"), "1", `new ${what}`);
            assert.ok(took < 6000, `new ${what} took ${took} ms`);
          }

          // 1.5 s of silence on the replication stream, then unhealthy.
          await until(`health reports the stall (${mode})`, 6000, async () => (await health()) === 503);
          assert.ok(
            logged.some((l) => /Postgres stopped answering on the replication connection/.test(l)),
            `the stall must be logged (${mode}): ${logged.join("\n")}`
          );

          // Clients of existing shapes are still served from the log.
          const existing = await fetch(`${base}/v1/shape?table=${table}&offset=-1`);
          assert.equal(existing.status, 200);
          await existing.arrayBuffer();

          await sleep(600); // let a few reconnect attempts time out too
          assert.equal(await health(), 503);
          proxy.thaw();
          await until(`health recovers (${mode})`, 20_000, async () => (await health()) === 200);
        }

        writing = false;
        await writer;
        writer = null;

        const expected = new Map<string, string>();
        for (const row of (await admin.query(`SELECT id, n FROM ${table}`))[0]!.rows) {
          expected.set(row.id!, row.n!);
        }
        assert.ok(expected.size > 30, `the writer should have kept going (${expected.size} rows)`);
        const sameAsPostgres = () =>
          seen.size === expected.size &&
          [...expected].every(([id, n]) => seen.get(id) === n);
        await until("the follower catches up with Postgres", 20_000, () =>
          followerError !== null || sameAsPostgres()
        ).catch(() => {});
        if (followerError) throw followerError;

        const missing = [...expected.keys()].filter((id) => !seen.has(id));
        const wrong = [...expected].filter(([id, n]) => seen.has(id) && seen.get(id) !== n);
        assert.deepEqual(missing, [], "commits lost across a reconnect");
        assert.deepEqual(wrong, [], "updates lost or applied twice across a reconnect");
        const repeated = [...insertsSeen].filter(([, times]) => times !== 1);
        assert.deepEqual(repeated, [], "commits delivered twice across a reconnect");
        assert.equal(refetches, 0, "reconnecting must not make clients refetch");
        assert.equal(new Set(offsets).size, offsets.length, "an offset was served twice");

        // A new shape works again, through connections made after the outage.
        const fresh = await fetch(
          `${base}/v1/shape?table=${table}&where=${encodeURIComponent("id >= 0")}&offset=-1`
        );
        assert.equal(fresh.status, 200, await fresh.clone().text());
        await fresh.arrayBuffer();
      } finally {
        console.error = realError;
        writing = false;
        following = false;
        proxy.thaw();
        await writer?.catch(() => {});
        await follower;
        await server?.stop();
        await dropSlot(slotName);
        await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
        await admin.query(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
      }
    });

    it("lengthens the replication timeout while streams keep stalling, and resets it once a commit is applied", { timeout: 120_000 }, async () => {
      const table = `live_policy_${runTag}`;
      const slotName = `ets_live_policy_${runTag}`;
      const pubName = `ets_live_policy_${runTag}`;
      await admin.query(`CREATE TABLE ${table} (id INT PRIMARY KEY)`);

      const nextTimeouts: number[] = [];
      const realError = console.error;
      console.error = (...args: unknown[]) => {
        try {
          const line = JSON.parse(String(args[0])) as {
            msg?: string;
            nextIdleTimeoutMs?: number;
          };
          if (/stopped answering on the replication connection/.test(line.msg ?? "")) {
            nextTimeouts.push(line.nextIdleTimeoutMs!);
          }
        } catch {
          // not a JSON log line
        }
      };
      let server: RunningElectricServer | null = null;
      try {
        server = await startElectricServer({
          port: 0,
          hostname: "127.0.0.1",
          databaseUrl: proxiedUrl,
          slotName,
          publicationName: pubName,
          livePollTimeoutMs: 300,
        });
        const base = server.url.replace(/\/$/, "");
        const health = async () => {
          const res = await fetch(`${base}/v1/health`);
          await res.arrayBuffer();
          return res.status;
        };
        /** Reads the shape from the start to up-to-date and counts its rows. */
        const rows = async () => {
          let offset = "-1";
          let handle = "";
          let count = 0;
          for (;;) {
            const res: Response = await fetch(
              `${base}/v1/shape?table=${table}&offset=${offset}` +
                (handle ? `&handle=${handle}` : "")
            );
            assert.equal(res.status, 200, await res.clone().text());
            const body = (await res.json()) as Array<{ value?: unknown }>;
            count += body.filter((m) => m.value).length;
            handle = res.headers.get("electric-handle")!;
            offset = res.headers.get("electric-offset")!;
            if (res.headers.get("electric-up-to-date") !== null) return count;
          }
        };
        assert.equal(await rows(), 0); // creates the shape, so the table is published

        /** The stream comes up, applies nothing, and goes quiet until it times out. */
        let lastStallTookMs = 0;
        const stallOnce = async () => {
          const before = nextTimeouts.length;
          await until("replication is up", 20_000, async () => (await health()) === 200);
          proxy.freeze("drop");
          lastStallTookMs = await until(
            "the stream times out",
            30_000,
            () => nextTimeouts.length > before
          );
          proxy.thaw();
          return nextTimeouts[nextTimeouts.length - 1];
        };

        assert.equal(await stallOnce(), 1500, "a first timeout changes nothing");
        assert.equal(await stallOnce(), 3000, "a second one in a row doubles it");
        assert.equal(await stallOnce(), 6000);
        assert.ok(
          lastStallTookMs >= 2500,
          `the third stream was allowed the doubled 3 s (took ${lastStallTookMs} ms)`
        );

        // A commit gets through: whatever stalled the stream is behind us. The stream
        // that applied it started with the 6 s timeout. It must not keep it: the next
        // outage, on that same stream, is noticed after the ordinary 1.5 s.
        await until("replication is up", 20_000, async () => (await health()) === 200);
        await admin.query(`INSERT INTO ${table} VALUES (1)`);
        await until("the commit is applied", 20_000, async () => (await rows()) === 1);
        assert.equal(await stallOnce(), 1500);
        assert.ok(
          lastStallTookMs < 4000,
          `back to the 1.5 s timeout on the running stream (took ${lastStallTookMs} ms)`
        );
      } finally {
        console.error = realError;
        proxy.thaw();
        await server?.stop();
        await dropSlot(slotName);
        await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
        await admin.query(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
      }
    });

    it("fails to start, saying why, when the database accepts the connection and never answers", async () => {
      proxy.freeze();
      try {
        const startedAt = Date.now();
        await assert.rejects(
          startElectricServer({
            port: 0,
            hostname: "127.0.0.1",
            databaseUrl: proxiedUrl,
            slotName: `ets_live_start_${runTag}`,
            publicationName: `ets_live_start_${runTag}`,
          }),
          /did not answer within 0\.7 s while authenticating/
        );
        assert.ok(Date.now() - startedAt < 5000);
      } finally {
        proxy.thaw();
      }
    });
  });
});
