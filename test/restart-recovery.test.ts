/**
 * Kill-and-restart recovery against live Postgres with on-disk SQLite.
 *
 * Runs the real CLI (`src/cli.ts`) as a child process, keeps inserting rows while a
 * client follows a shape with long-polls, stops the process (SIGTERM, then SIGKILL),
 * starts a new process on the same SQLite file and replication slot, and checks the
 * client sees every row exactly once with its original handle and no `409`.
 */

import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { PostgresWireClient } from "../src/pg/wire.ts";

const PG_URL =
  process.env.DATABASE_URL ??
  "postgresql://postgres:password@127.0.0.1:5432/electric";
const CLI = path.join(path.dirname(fileURLToPath(import.meta.url)), "../src/cli.ts");

async function pgReachable(): Promise<boolean> {
  return new Promise((resolve) => {
    const sock = net.createConnection({ host: "127.0.0.1", port: 5432 });
    const done = (ok: boolean) => {
      sock.destroy();
      resolve(ok);
    };
    sock.setTimeout(600, () => done(false));
    sock.once("connect", () => done(true));
    sock.once("error", () => done(false));
  });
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

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

const pgAvailable = await pgReachable();

describe("kill-and-restart with on-disk SQLite (live Postgres)", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36);
  const schema = `ets_restart_${tag}`;
  const slot = `ets_restart_slot_${tag}`;
  const publication = `ets_restart_pub_${tag}`;
  let admin: PostgresWireClient;
  let dir: string;
  let port: number;
  const children = new Set<ChildProcess>();

  function startService(): { proc: ChildProcess; exited: Promise<number | null>; logs: string[] } {
    const logs: string[] = [];
    const proc = spawn(process.execPath, [CLI], {
      env: {
        ...process.env,
        DATABASE_URL: PG_URL,
        ELECTRIC_INSECURE: "true",
        HOST: "127.0.0.1",
        PORT: String(port),
        SQLITE_PATH: path.join(dir, "shapes.sqlite"),
        ELECTRIC_REPLICATION_SLOT: slot,
        ELECTRIC_PUBLICATION_NAME: publication,
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    proc.stdout!.on("data", (d) => logs.push(String(d)));
    proc.stderr!.on("data", (d) => logs.push(String(d)));
    children.add(proc);
    const exited = new Promise<number | null>((resolve) =>
      proc.once("exit", (code) => {
        children.delete(proc);
        resolve(code);
      })
    );
    return { proc, exited, logs };
  }

  async function waitHealthy(timeoutMs = 15_000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      try {
        const res = await fetch(`http://127.0.0.1:${port}/v1/health`);
        await res.arrayBuffer();
        if (res.status === 200) return;
      } catch {
        // not listening yet
      }
      await sleep(50);
    }
    throw new Error("electric-ts did not become healthy");
  }

  async function slotActive(): Promise<boolean> {
    const res = await admin.query(
      `SELECT active FROM pg_replication_slots WHERE slot_name = '${slot}'`
    );
    return res[0]?.rows[0]?.active === "t";
  }

  before(async () => {
    admin = PostgresWireClient.fromUrl(PG_URL, false);
    await admin.connect();
    await admin.query(`CREATE SCHEMA "${schema}"`);
    dir = mkdtempSync(path.join(tmpdir(), "electric-ts-restart-"));
    port = await freePort();
  });

  after(async () => {
    for (const c of children) c.kill("SIGKILL");
    await sleep(300);
    await admin.query(`SELECT pg_drop_replication_slot('${slot}') FROM pg_replication_slots WHERE slot_name = '${slot}'`).catch(() => {});
    await admin.query(`DROP PUBLICATION IF EXISTS "${publication}"`).catch(() => {});
    await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
    await admin.close();
    rmSync(dir, { recursive: true, force: true });
  });

  for (const signal of ["SIGTERM", "SIGKILL"] as const) {
    it(`loses no rows and keeps the shape handle across a ${signal} restart`, async () => {
      const table = `items_${signal.toLowerCase()}`;
      await admin.query(
        `CREATE TABLE "${schema}"."${table}" (id int PRIMARY KEY, v text NOT NULL)`
      );
      await admin.query(
        `INSERT INTO "${schema}"."${table}" SELECT g, 'seed' FROM generate_series(1, 20) g`
      );

      let service = startService();
      await waitHealthy();

      // Initial sync to up-to-date.
      const base = `http://127.0.0.1:${port}/v1/shape?table=${schema}.${table}`;
      let handle = "";
      let offset = "-1";
      const inserts = new Map<number, number>();
      const statuses: number[] = [];
      let unexpectedErrors = 0;

      const applyBody = (body: unknown) => {
        let upToDate = false;
        for (const m of body as Array<Record<string, any>>) {
          if (m.headers?.control === "up-to-date") upToDate = true;
          if (m.headers?.operation === "insert") {
            const id = Number(m.value.id);
            inserts.set(id, (inserts.get(id) ?? 0) + 1);
          }
        }
        return upToDate;
      };

      for (;;) {
        const url = `${base}&offset=${offset}${handle ? `&handle=${handle}` : ""}`;
        const res = await fetch(url);
        statuses.push(res.status);
        assert.equal(res.status, 200);
        handle = res.headers.get("electric-handle")!;
        offset = res.headers.get("electric-offset")!;
        if (applyBody(await res.json())) break;
      }
      const originalHandle = handle;
      assert.equal(inserts.size, 20);

      // Writer: one row per transaction, continuously, across the restart.
      const TOTAL = 400;
      let nextId = 21;
      let writing = true;
      const writer = (async () => {
        while (writing && nextId <= TOTAL) {
          await admin.query(
            `INSERT INTO "${schema}"."${table}" VALUES (${nextId}, 'live')`
          );
          nextId++;
          await sleep(4);
        }
      })();

      // Follower: live long-polls, retrying while the service is down.
      let following = true;
      const follower = (async () => {
        while (following) {
          try {
            const res = await fetch(
              `${base}&live=true&handle=${handle}&offset=${offset}`
            );
            statuses.push(res.status);
            if (res.status === 200) {
              handle = res.headers.get("electric-handle")!;
              offset = res.headers.get("electric-offset")!;
              applyBody(await res.json());
            } else {
              await res.arrayBuffer();
              await sleep(50);
            }
          } catch (err) {
            // Node reports `cause.code === "ECONNREFUSED"`, Bun `code === "ConnectionRefused"`.
            const e = err as { code?: string; cause?: { code?: string } };
            const code = e.cause?.code ?? e.code;
            if (code !== "ECONNREFUSED" && code !== "ConnectionRefused") {
              unexpectedErrors++;
              console.error("unexpected request error", code, err);
            }
            await sleep(50);
          }
          if (inserts.size >= TOTAL) break;
        }
      })();

      try {
        await sleep(500);
        assert.ok(nextId > 40, "writer should be running before the stop");
        const stoppedAt = Date.now();
        service.proc.kill(signal);
        const exitCode = await service.exited;
        const stopMs = Date.now() - stoppedAt;

        if (signal === "SIGTERM") {
          assert.equal(exitCode, 0, service.logs.join(""));
          assert.ok(stopMs < 5_000, `graceful stop took ${stopMs}ms`);
          assert.match(service.logs.join(""), /electric-ts stopped/);
          // The slot is released for the next instance.
          assert.equal(await slotActive(), false);
        }
        const unexpectedBeforeRestart = unexpectedErrors;

        await sleep(300);
        service = startService();
        await waitHealthy();

        const deadline = Date.now() + 30_000;
        while (inserts.size < TOTAL && Date.now() < deadline) {
          await sleep(50);
        }
        writing = false;
        following = false;
        await writer;
        // Wake the last long-poll so the follower loop can exit.
        await admin.query(
          `INSERT INTO "${schema}"."${table}" VALUES (${TOTAL + 1}, 'end')`
        );
        await follower;

        const missing: number[] = [];
        for (let id = 1; id <= TOTAL; id++) {
          if (!inserts.has(id)) missing.push(id);
        }
        assert.deepEqual(missing, [], `missing rows after ${signal} restart`);
        const dupes = [...inserts].filter(([, n]) => n > 1).map(([id]) => id);
        assert.deepEqual(dupes, [], "rows delivered more than once");
        assert.equal(handle, originalHandle, "client kept its shape handle");
        assert.ok(!statuses.includes(409), "no must-refetch during restart");
        if (signal === "SIGTERM") {
          assert.equal(
            unexpectedBeforeRestart,
            0,
            "graceful stop should not reset in-flight requests"
          );
        }

        service.proc.kill("SIGTERM");
        assert.equal(await service.exited, 0);
      } finally {
        writing = false;
        following = false;
        for (const c of children) c.kill("SIGKILL");
      }
    });
  }
});
