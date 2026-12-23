/**
 * Memory of the first `/v1/query` after a start (issue #71).
 *
 * V8 optimises the `libpg-query` WebAssembly after a few parses, and optimising the
 * Postgres grammar function briefly takes about 550 MB. The CLI re-executes itself with
 * `--liftoff-only` to prevent that (`src/liftoff.ts`). The live test starts the real CLI
 * the way a deploy does (plain `node src/cli.ts`), sends live queries to a cold server
 * and samples the child's anonymous RSS (`RssAnon`, so SQLite's file-backed mmap pages
 * don't count) from `/proc`.
 */

import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import {
  LIFTOFF_FLAG,
  LIFTOFF_OPT_OUT_ENV,
  LIFTOFF_RELAUNCH_MARKER,
  planLiftoff,
  type LiftoffPlanInput,
} from "../src/liftoff.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const CLI = path.join(path.dirname(fileURLToPath(import.meta.url)), "../src/cli.ts");

/** Whole-process anonymous memory allowed while the cold server answers live queries. */
const BUDGET_MB = 300;

const node = (overrides: Partial<LiftoffPlanInput> = {}): LiftoffPlanInput => ({
  execPath: "/usr/bin/node",
  execArgv: ["--max-old-space-size=256"],
  argv: ["/usr/bin/node", "/app/src/cli.ts", "--https"],
  env: { PATH: "/usr/bin" },
  versions: { node: "24.0.0", v8: "13.6" },
  canExecve: true,
  ...overrides,
});

describe("planLiftoff", () => {
  it("re-executes Node with the flag, keeping its other flags, the script and its arguments", () => {
    const plan = planLiftoff(node());
    assert.equal(plan.action, "relaunch");
    if (plan.action !== "relaunch") return;
    assert.equal(plan.file, "/usr/bin/node");
    assert.deepEqual(plan.args, [
      "/usr/bin/node",
      "--max-old-space-size=256",
      LIFTOFF_FLAG,
      "/app/src/cli.ts",
      "--https",
    ]);
    assert.equal(plan.env.PATH, "/usr/bin");
    assert.equal(plan.env[LIFTOFF_RELAUNCH_MARKER], "1");
  });

  it("does nothing when the flag is already set", () => {
    assert.deepEqual(planLiftoff(node({ execArgv: [LIFTOFF_FLAG] })), {
      action: "keep",
      reason: "already-set",
    });
  });

  it("does nothing on Bun", () => {
    const plan = planLiftoff(node({ versions: { node: "24.3.0", bun: "1.4.4" } }));
    assert.equal(plan.action, "keep");
  });

  it(`does nothing when ${LIFTOFF_OPT_OUT_ENV}=false or 0`, () => {
    for (const value of ["false", "0", " FALSE "]) {
      const plan = planLiftoff(node({ env: { [LIFTOFF_OPT_OUT_ENV]: value } }));
      assert.deepEqual(plan, { action: "keep", reason: "opted-out" });
    }
  });

  it("never re-executes twice", () => {
    const plan = planLiftoff(node({ env: { [LIFTOFF_RELAUNCH_MARKER]: "1" } }));
    assert.deepEqual(plan, { action: "keep", reason: "relaunched" });
  });

  it("warns instead when process.execve is unavailable", () => {
    const plan = planLiftoff(node({ canExecve: false }));
    assert.equal(plan.action, "warn");
  });
});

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

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Anonymous resident memory of a process in MB, or 0 once it is gone. */
function rssAnonMb(pid: number): number {
  try {
    const status = readFileSync(`/proc/${pid}/status`, "utf8");
    const kb = Number(/^RssAnon:\s+(\d+)\s+kB/m.exec(status)?.[1] ?? 0);
    return kb / 1024;
  } catch {
    return 0;
  }
}

const hasProc = existsSync("/proc/self/status");
const pgAvailable = await probeLivePostgres();

describe(
  "the first live query after a start (live Postgres)",
  { skip: !hasProc ? "needs /proc (Linux)" : !pgAvailable },
  () => {
    const tag = Date.now().toString(36);
    const slot = `ets_firstq_slot_${tag}`;
    const publication = `ets_firstq_pub_${tag}`;
    let admin: PostgresWireClient;
    let dir: string;
    let port: number;
    let child: ChildProcess | undefined;

    before(async () => {
      admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
      await admin.connect();
      dir = mkdtempSync(path.join(tmpdir(), "slipstream-ts-firstq-"));
      port = await freePort();
    });

    after(async () => {
      child?.kill("SIGKILL");
      await sleep(300);
      await admin
        .query(`SELECT pg_drop_replication_slot('${slot}') FROM pg_replication_slots WHERE slot_name = '${slot}'`)
        .catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${publication}"`).catch(() => {});
      await admin.close();
      rmSync(dir, { recursive: true, force: true });
    });

    it(`stays under ${BUDGET_MB} MB when started as plain \`node src/cli.ts\``, async () => {
      const logs: string[] = [];
      const env: NodeJS.ProcessEnv = {
        ...process.env,
        DATABASE_URL: LIVE_PG_URL,
        SLIPSTREAM_INSECURE: "true",
        HOST: "127.0.0.1",
        PORT: String(port),
        SQLITE_PATH: path.join(dir, "shapes.sqlite"),
        SLIPSTREAM_REPLICATION_SLOT: slot,
        SLIPSTREAM_PUBLICATION_NAME: publication,
      };
      delete env[LIFTOFF_OPT_OUT_ENV];
      delete env[LIFTOFF_RELAUNCH_MARKER];
      child = spawn(process.execPath, [CLI], { env, stdio: ["ignore", "pipe", "pipe"] });
      child.stdout!.on("data", (d) => logs.push(String(d)));
      child.stderr!.on("data", (d) => logs.push(String(d)));
      const pid = child.pid!;

      const deadline = Date.now() + 20_000;
      for (;;) {
        assert.ok(Date.now() < deadline, `server did not become healthy:\n${logs.join("")}`);
        try {
          const res = await fetch(`http://127.0.0.1:${port}/v1/health`);
          await res.arrayBuffer();
          if (res.status === 200) break;
        } catch {
          // not listening yet
        }
        await sleep(50);
      }

      // The re-executed process keeps the PID, so /proc shows its new command line.
      // Under Bun (`bun test` spawns `bun src/cli.ts`) there is nothing to re-execute.
      if (!process.versions.bun) {
        const cmdline = readFileSync(`/proc/${pid}/cmdline`, "utf8").split("\0");
        assert.ok(cmdline.includes(LIFTOFF_FLAG), `expected ${LIFTOFF_FLAG} in ${cmdline.join(" ")}`);
      }

      let peak = rssAnonMb(pid);
      let watching = true;
      const watcher = (async () => {
        while (watching) {
          peak = Math.max(peak, rssAnonMb(pid));
          await sleep(5);
        }
      })();

      try {
        // Enough distinct parses that V8 would tier the parser up without the flag.
        for (let i = 0; i < 40; i++) {
          const sql = `select g, g * ${i} as v from generate_series(1, 3) g where g > ${i % 2} order by 1`;
          const res = await fetch(
            `http://127.0.0.1:${port}/v1/query?offset=-1&sql=${encodeURIComponent(sql)}`
          );
          const body = await res.text();
          assert.equal(res.status, 200, body);
        }
        await sleep(1_000);
      } finally {
        // Stop sampling even when a query fails, or the pending timers keep the run alive.
        watching = false;
        await watcher;
      }

      assert.ok(peak > 0, "could not read the server's memory");
      assert.ok(
        peak <= BUDGET_MB,
        `the server's anonymous RSS peaked at ${Math.round(peak)} MB (budget ${BUDGET_MB} MB)`
      );
    });
  }
);
