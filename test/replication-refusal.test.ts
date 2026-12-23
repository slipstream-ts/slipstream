/**
 * Postgres accepts ordinary connections and refuses the replication connection
 * (issue #142): every walsender is in use, or `DATABASE_URL` points at a pooler.
 *
 * On main the CLI logged one warning that promised a retry and then ended with exit
 * status 0 after 0.3 s, because nothing held the event loop open while it waited to
 * try again. A supervisor that restarts on failure left it down.
 *
 * The live tests run the real CLI behind `PgReplicationGate`, which refuses only
 * replication connections, and check that the process stays up, says what is wrong
 * and what to change, tells clients to retry, and starts syncing by itself once the
 * refusal ends, at a first start and at a restart on existing storage. The other
 * tests cover the hint, and the guard that turns "the event loop ran empty" into a
 * failure status whatever the cause.
 */
import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";
import { failOnEmptyEventLoop } from "../src/exit-guard.ts";
import {
  ReplicationRefusalReporter,
  replicationRefusalHint,
} from "../src/pg/replication-refusal.ts";
import { PostgresWireClient, parsePostgresUrl } from "../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";
import { PgReplicationGate, type ReplicationRefusal } from "./pg-replication-gate.ts";

const here = path.dirname(fileURLToPath(import.meta.url));
const CLI = path.join(here, "../src/cli.ts");
const EXIT_GUARD_URL = pathToFileURL(path.join(here, "../src/exit-guard.ts")).href;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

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
    await sleep(50);
  }
}

async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.once("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const port = (srv.address() as net.AddressInfo).port;
      srv.close(() => resolve(port));
    });
  });
}

/** Runs a script in a process of its own and reports how it ended. */
function runScript(source: string): Promise<{ code: number | null; output: string }> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ["--input-type=module", "-e", source], {
      stdio: ["ignore", "pipe", "pipe"],
    });
    let output = "";
    child.stdout.on("data", (d) => (output += String(d)));
    child.stderr.on("data", (d) => (output += String(d)));
    child.once("error", reject);
    child.once("exit", (code) => resolve({ code, output }));
  });
}

describe("a refused replication connection: what to tell the operator", () => {
  it("names the cause and the change for a pooler and for walsenders in use", () => {
    assert.match(
      replicationRefusalHint(
        new Error(
          "Postgres connection error (53300): number of requested standby connections exceeds max_wal_senders (currently 1)"
        )
      ) ?? "",
      /walsender.*max_wal_senders/s
    );
    for (const msg of [
      "Postgres connection error (08P01): unsupported startup parameter: replication",
      'Postgres connection error (08P01): Unsupported startup parameter: "replication"',
      "Postgres connection error (08P01): replication connections are not supported in transaction mode",
    ]) {
      assert.match(replicationRefusalHint(new Error(msg)) ?? "", /pooler.*direct connection/s, msg);
    }
  });

  it("says nothing for errors that are not such a refusal", () => {
    for (const msg of [
      "Postgres connection error (53300): sorry, too many clients already",
      "Postgres connection error (53300): too many connections for role \"sync\"",
      "Postgres connection error (28P01): password authentication failed for user \"sync\"",
      "START_REPLICATION failed (55006): replication slot \"s\" is active for PID 7",
      "Postgres query error (53400): all replication slots are in use",
      "Postgres connection error (08P01): invalid startup packet layout",
      "connect ECONNREFUSED 127.0.0.1:5432",
      "PostgreSQL stream ended by server",
    ]) {
      assert.equal(replicationRefusalHint(new Error(msg)), undefined, msg);
    }
    assert.equal(replicationRefusalHint("plain string"), undefined);
  });

  it("gives the hint a line of its own when the cause is new, then only now and then", () => {
    let now = 0;
    const reporter = new ReplicationRefusalReporter({
      repeatAfterMs: 60_000,
      now: () => now,
    });
    const walsenders = new Error(
      "Postgres connection error (53300): number of requested standby connections exceeds max_wal_senders (currently 1)"
    );
    const pooler = new Error(
      "Postgres connection error (08P01): unsupported startup parameter: replication"
    );
    const first = reporter.note(walsenders);
    assert.equal(first?.level, "error");
    assert.equal(first?.error, walsenders.message);
    assert.match(first?.hint ?? "", /max_wal_senders/);
    // The retry loop comes back every few seconds: no line per attempt.
    for (let i = 0; i < 10; i++) {
      now += 5_000;
      assert.equal(reporter.note(walsenders), undefined);
    }
    // Still refused a minute after the last line: remind.
    now += 10_000;
    assert.ok(reporter.note(walsenders));
    // A different refusal is news at once.
    now += 1_000;
    assert.match(reporter.note(pooler)?.hint ?? "", /pooler/);
    // Any other failure in between ends the episode: the same refusal later is news.
    assert.equal(reporter.note(new Error("connect ECONNREFUSED")), undefined);
    now += 1_000;
    assert.ok(reporter.note(pooler));
  });
});

describe("a process whose event loop runs empty", () => {
  function fakeProcess(exitCode?: number) {
    let listener: (() => void) | undefined;
    const proc = {
      exitCode: exitCode as number | string | null | undefined,
      once(event: string, fn: () => void) {
        assert.equal(event, "beforeExit");
        listener = fn;
        return proc;
      },
    };
    return { proc, drain: () => listener?.() };
  }

  it("turns a drained event loop into status 1 and an error line", () => {
    const lines: string[] = [];
    const { proc, drain } = fakeProcess();
    failOnEmptyEventLoop(proc as never, (line) => lines.push(line));
    assert.equal(lines.length, 0, "nothing happens before the loop drains");
    drain();
    assert.equal(proc.exitCode, 1);
    assert.equal(lines.length, 1);
    const line = JSON.parse(lines[0]!) as { level: string; msg: string };
    assert.equal(line.level, "error");
    assert.match(line.msg, /without being asked to stop/);
  });

  it("leaves a failure status that is already set alone", () => {
    const lines: string[] = [];
    const { proc, drain } = fakeProcess(3);
    failOnEmptyEventLoop(proc as never, (line) => lines.push(line));
    drain();
    assert.equal(proc.exitCode, 3);
    assert.equal(lines.length, 0);
  });

  it("in a real process: status 1 when the loop drains, untouched on process.exit", { timeout: 60_000 }, async () => {
    const load = `const { failOnEmptyEventLoop } = await import(${JSON.stringify(EXIT_GUARD_URL)}); failOnEmptyEventLoop();`;

    // Only an unref'd timer is left, as in issue #142: the loop drains.
    const drained = await runScript(`${load} setTimeout(() => {}, 60_000).unref();`);
    assert.equal(drained.code, 1, drained.output);
    assert.match(drained.output, /"level":"error".*without being asked to stop/);

    // Without the guard the same script ends with status 0: that is the bug's shape.
    const unguarded = await runScript(`setTimeout(() => {}, 60_000).unref();`);
    assert.equal(unguarded.code, 0, unguarded.output);

    // Every intended way out of the CLI is process.exit, which the guard leaves alone.
    const stopped = await runScript(`${load} setTimeout(() => process.exit(0), 50);`);
    assert.equal(stopped.code, 0, stopped.output);
    assert.doesNotMatch(stopped.output, /without being asked to stop/);
    const failed = await runScript(`${load} setTimeout(() => process.exit(7), 50);`);
    assert.equal(failed.code, 7, failed.output);
    assert.doesNotMatch(failed.output, /without being asked to stop/);
  });
});

const livePg = await probeLivePostgres();

describe("Postgres refuses the replication connection at startup", { skip: !livePg }, () => {
  const target = parsePostgresUrl(LIVE_PG_URL);
  const runTag = `${Date.now().toString(36)}${Math.floor(Math.random() * 1e4)}`;
  let admin: PostgresWireClient;
  const children = new Set<ChildProcess>();
  const cleanups: Array<() => Promise<void> | void> = [];

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
  });

  after(async () => {
    for (const child of children) child.kill("SIGKILL");
    for (const cleanup of cleanups.reverse()) {
      try {
        await cleanup();
      } catch {
        // best effort
      }
    }
    await admin?.close().catch(() => {});
  });

  interface Log {
    level?: string;
    msg?: string;
    error?: string;
    hint?: string;
    retryInMs?: number;
  }

  /** One scenario's Postgres objects, gate, storage directory and port. */
  async function setUp(kind: ReplicationRefusal) {
    const tag = `${kind}_${runTag}`;
    const table = `refusal_${tag}`;
    const slot = `ets_refusal_${tag}`;
    const publication = `ets_refusal_${tag}`;
    await admin.query(`CREATE TABLE ${table} (id INT PRIMARY KEY, note TEXT)`);
    await admin.query(`INSERT INTO ${table} VALUES (1, 'before the first start')`);
    const gate = new PgReplicationGate(target.host, target.port);
    const gatePort = await gate.listen();
    const url = new URL(LIVE_PG_URL);
    url.hostname = "127.0.0.1";
    url.port = String(gatePort);
    url.searchParams.set("sslmode", "disable");
    const dir = mkdtempSync(path.join(tmpdir(), "slipstream-refusal-"));
    const port = await freePort();
    const base = `http://127.0.0.1:${port}`;

    cleanups.push(async () => {
      await gate.close();
      rmSync(dir, { recursive: true, force: true });
      await until("slot released", 10_000, async () => {
        const res = await admin.query(
          `SELECT active FROM pg_replication_slots WHERE slot_name = '${slot}'`
        );
        const row = res[0]?.rows[0];
        return !row || row.active === "f";
      }).catch(() => {});
      await admin
        .query(
          `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '${slot}'`
        )
        .catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${publication}"`).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
    });

    const start = () => {
      const startedAt = Date.now();
      let raw = "";
      const proc = spawn(process.execPath, [CLI], {
        env: {
          ...process.env,
          DATABASE_URL: url.toString(),
          SLIPSTREAM_INSECURE: "true",
          HOST: "127.0.0.1",
          PORT: String(port),
          SQLITE_PATH: path.join(dir, "shapes.sqlite"),
          SLIPSTREAM_REPLICATION_SLOT: slot,
          SLIPSTREAM_PUBLICATION_NAME: publication,
        },
        stdio: ["ignore", "pipe", "pipe"],
      });
      proc.stdout!.on("data", (d) => (raw += String(d)));
      proc.stderr!.on("data", (d) => (raw += String(d)));
      children.add(proc);
      let exit: { code: number | null; afterMs: number } | null = null;
      const exited = new Promise<number | null>((resolve) =>
        proc.once("exit", (code) => {
          children.delete(proc);
          exit = { code, afterMs: Date.now() - startedAt };
          resolve(code);
        })
      );
      const logs = (): Log[] =>
        raw
          .split("\n")
          .filter((line) => line.startsWith("{"))
          .map((line) => {
            try {
              return JSON.parse(line) as Log;
            } catch {
              return {};
            }
          });
      const describeExit = () =>
        exit
          ? `exited with status ${exit.code} after ${exit.afterMs} ms; log:\n${raw}`
          : "still running";
      return { proc, exited, logs, raw: () => raw, hasExited: () => exit !== null, describeExit };
    };

    const health = async (): Promise<{ status: number; body: string } | null> => {
      try {
        const res = await fetch(`${base}/v1/health`);
        return { status: res.status, body: await res.text() };
      } catch {
        return null; // not listening yet
      }
    };

    return { table, gate, base, start, health };
  }

  type Service = ReturnType<Awaited<ReturnType<typeof setUp>>["start"]>;

  /** What every refused start has to look like, whatever the cause. */
  async function expectUpAndSayingWhy(
    s: Awaited<ReturnType<typeof setUp>>,
    service: Service,
    hint: RegExp
  ) {
    // On main the process had ended with status 0 after 0.3 s.
    await sleep(1500);
    assert.equal(service.hasExited(), false, service.describeExit());

    await until("the server listens", 20_000, async () => {
      assert.equal(service.hasExited(), false, service.describeExit());
      return (await s.health()) !== null;
    });
    const health = await s.health();
    assert.equal(health?.status, 503, "not healthy while replication is refused");
    assert.match(health?.body ?? "", /"starting"/);

    const logs = service.logs();
    const hints = logs.filter((l) => l.level === "error" && l.hint);
    assert.equal(hints.length, 1, `one line with the hint, got: ${service.raw()}`);
    assert.match(hints[0]!.hint!, hint);
    assert.match(hints[0]!.msg ?? "", /refuses the replication connection/);
    const retries = logs
      .filter((l) => /replication stream failed, reconnecting/.test(l.msg ?? ""))
      .map((l) => l.retryInMs!);
    assert.ok(retries.length >= 3, `retries logged: ${retries.join(", ")}`);
    assert.deepEqual(retries.slice(0, 3), [200, 400, 800], "backs off");
    assert.ok(s.gate.refused >= 3);
  }

  async function stop(service: Service) {
    service.proc.kill("SIGTERM");
    const code = await service.exited;
    assert.equal(code, 0, `a requested stop is a clean exit; log:\n${service.raw()}`);
    assert.doesNotMatch(service.raw(), /without being asked to stop/);
  }

  it("every walsender in use: stays up, says why, tells clients to retry, syncs once one is free, also at a restart on existing storage", { timeout: 180_000 }, async () => {
    const s = await setUp("walsenders");
    s.gate.refuse("walsenders");
    let service = s.start();
    await expectUpAndSayingWhy(s, service, /walsender.*max_wal_senders/s);

    // A client that asks for a shape now is told to come back, not given an error
    // it would not retry.
    const early = await fetch(`${s.base}/v1/shape?table=${s.table}&offset=-1`);
    await early.arrayBuffer();
    assert.equal(early.status, 503);
    assert.ok(Number(early.headers.get("retry-after")) >= 1, "retry-after is set");

    // A walsender becomes free: syncing starts without a restart.
    s.gate.admit();
    await until("healthy once replication is admitted", 30_000, async () => {
      assert.equal(service.hasExited(), false, service.describeExit());
      return (await s.health())?.status === 200;
    });
    const first = await fetch(`${s.base}/v1/shape?table=${s.table}&offset=-1`);
    assert.equal(first.status, 200, await first.clone().text());
    const firstBody = (await first.json()) as Array<{ value?: { id: string } }>;
    assert.deepEqual(
      firstBody.filter((m) => m.value).map((m) => m.value!.id),
      ["1"]
    );
    const handle = first.headers.get("electric-handle")!;
    let offset = first.headers.get("electric-offset")!;
    assert.equal(s.gate.admitted >= 1, true);

    // A deploy: the server is restarted on its storage while no walsender is free.
    await stop(service);
    await admin.query(`INSERT INTO ${s.table} VALUES (2, 'while the server was down')`);
    s.gate.refuse("walsenders");
    const refusedBefore = s.gate.refused;
    service = s.start();
    await sleep(1500);
    assert.equal(service.hasExited(), false, service.describeExit());
    await until("the restarted server listens", 20_000, async () => {
      assert.equal(service.hasExited(), false, service.describeExit());
      return (await s.health()) !== null;
    });
    assert.equal((await s.health())?.status, 503);
    assert.ok(s.gate.refused > refusedBefore);
    assert.equal(
      service.logs().filter((l) => l.level === "error" && l.hint).length,
      1,
      service.raw()
    );

    // Once admitted, the client that followed the shape gets the row written while
    // the server was down, on its old handle, with no refetch.
    s.gate.admit();
    await until("healthy again", 30_000, async () => (await s.health())?.status === 200);
    const seen: string[] = [];
    await until("the follower catches up", 20_000, async () => {
      const res = await fetch(
        `${s.base}/v1/shape?table=${s.table}&offset=${offset}&handle=${handle}`
      );
      if (res.status === 503) {
        await res.arrayBuffer();
        return false;
      }
      assert.equal(res.status, 200, `no refetch: ${await res.clone().text()}`);
      const body = (await res.json()) as Array<{ value?: { id: string } }>;
      for (const m of body) if (m.value) seen.push(m.value.id);
      offset = res.headers.get("electric-offset") ?? offset;
      return seen.includes("2");
    });
    assert.deepEqual(seen, ["2"], "the missed row, once");
    await stop(service);
  });

  it("a pooler URL: stays up, names the pooler and the direct URL, and works once pointed at Postgres", { timeout: 120_000 }, async () => {
    const s = await setUp("pooler");
    s.gate.refuse("pooler");
    const service = s.start();
    await expectUpAndSayingWhy(s, service, /pooler.*direct connection/s);

    const early = await fetch(`${s.base}/v1/shape?table=${s.table}&offset=-1`);
    await early.arrayBuffer();
    assert.equal(early.status, 503);
    assert.ok(Number(early.headers.get("retry-after")) >= 1, "retry-after is set");

    // A pooler does not heal by itself, but a newer one may pass replication through,
    // and the same process must then start syncing.
    s.gate.admit();
    await until("healthy once replication is admitted", 30_000, async () => {
      assert.equal(service.hasExited(), false, service.describeExit());
      return (await s.health())?.status === 200;
    });
    const res = await fetch(`${s.base}/v1/shape?table=${s.table}&offset=-1`);
    assert.equal(res.status, 200, await res.clone().text());
    await res.arrayBuffer();
    await stop(service);
  });
});
