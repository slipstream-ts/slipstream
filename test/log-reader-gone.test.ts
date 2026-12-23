/**
 * Issue 323: the server keeps running when whatever reads its log goes away.
 *
 * With a pipe as stdout and stderr (`node src/cli.ts 2>&1 | shipper`), a write after the
 * reader is gone fails with `EPIPE`. On Node that ended the server with exit code 1 at its
 * next log line, and nearly every line it writes while running is a warning about trouble
 * (the replication connection was lost), so it went down when it should have reconnected.
 * The CLI now drops a log line that cannot be written.
 *
 * Both tests use a named pipe read by `cat`, because the exit needs a real pipe: the
 * socket pair a `stdio: "pipe"` child gets behaves differently.
 */

import assert from "node:assert/strict";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const CLI = fileURLToPath(new URL("../src/cli.ts", import.meta.url));
const hasFifo = process.platform !== "win32";
const hasLivePg = await probeLivePostgres();

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

async function until(what: string, check: () => boolean | Promise<boolean>, timeoutMs = 20_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await sleep(50);
  }
  assert.fail(`${what} did not happen within ${timeoutMs} ms`);
}

interface PipedLog {
  /** A write end of the pipe for the child's stdout and stderr; close it after the spawn. */
  fd: number;
  /** Ends the reader: from now on a write to the pipe fails with EPIPE. */
  removeReader(): Promise<void>;
}

function openPipedLog(dir: string): PipedLog {
  const fifo = path.join(dir, "log.fifo");
  execFileSync("mkfifo", [fifo]);
  const reader = spawn("cat", [fifo], { stdio: "ignore" });
  const gone = new Promise<void>((resolve) => reader.once("exit", () => resolve()));
  // Returns once `cat` has opened the pipe for reading.
  const fd = fs.openSync(fifo, "w");
  return {
    fd,
    async removeReader() {
      reader.kill("SIGKILL");
      await gone;
    },
  };
}

function exitOf(child: ChildProcess): { done: Promise<void>; code: () => number | null | undefined } {
  let code: number | null | undefined;
  const done = new Promise<void>((resolve) =>
    child.once("exit", (c, signal) => {
      code = signal ? null : c;
      resolve();
    })
  );
  return { done, code: () => code };
}

describe("issue 323: a log line that cannot be written", { skip: !hasFifo }, () => {
  it("is dropped by a process that runs a worker thread, which then goes on", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "electric-logpipe-"));
    const script = path.join(dir, "child.mjs");
    // The worker matters: its output is piped into the process's stdout and stderr, and
    // that pipe is what turned the failed write into an uncaught exception.
    fs.writeFileSync(
      script,
      `
      import fs from "node:fs";
      import { Worker } from "node:worker_threads";
      const { ignoreLogWriteErrors } = await import(${JSON.stringify(pathToFileURL(CLI).href)});
      ignoreLogWriteErrors();
      ignoreLogWriteErrors(); // a second call adds nothing
      if (process.stderr.listenerCount("error") !== 1) process.exit(3);
      const worker = new Worker("setInterval(() => {}, 1000)", { eval: true });
      await new Promise((resolve) => worker.once("online", resolve));
      console.error("before the reader goes away");
      fs.writeFileSync(process.argv[2], "");
      while (!fs.existsSync(process.argv[3])) await new Promise((r) => setTimeout(r, 20));
      for (let i = 0; i < 5; i++) {
        console.error("a warning nobody can read", i);
        console.log("and a line on stdout", i);
        await new Promise((r) => setTimeout(r, 50));
      }
      fs.writeFileSync(process.argv[4], "");
      process.exit(0);
      `
    );
    const ready = path.join(dir, "ready");
    const go = path.join(dir, "go");
    const survived = path.join(dir, "survived");
    const log = openPipedLog(dir);
    const child = spawn(process.execPath, [script, ready, go, survived], {
      stdio: ["ignore", log.fd, log.fd],
    });
    fs.closeSync(log.fd);
    const exit = exitOf(child);
    try {
      await until("the child's start", () => fs.existsSync(ready) || exit.code() !== undefined);
      assert.equal(exit.code(), undefined, "the child ended before the reader went away");
      await log.removeReader();
      fs.writeFileSync(go, "");
      await Promise.race([exit.done, sleep(20_000)]);
      assert.equal(exit.code(), 0, "the child must go on after the failed writes");
      assert.ok(fs.existsSync(survived));
    } finally {
      child.kill("SIGKILL");
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("does not end the server: it reconnects and keeps syncing", { skip: !hasLivePg }, async () => {
    const tag = `${process.pid}_${Date.now().toString(36)}`;
    const table = `lrg_${tag}`;
    const slotName = `lrg_slot_${tag}`;
    const publicationName = `lrg_pub_${tag}`;
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "electric-logpipe-"));
    const port = await new Promise<number>((resolve, reject) => {
      const probe = net.createServer();
      probe.once("error", reject);
      probe.listen(0, "127.0.0.1", () => {
        const { port } = probe.address() as net.AddressInfo;
        probe.close(() => resolve(port));
      });
    });
    const base = `http://127.0.0.1:${port}`;
    const admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(
      `CREATE TABLE public."${table}" (id int primary key, v int); INSERT INTO public."${table}" VALUES (1, 1)`
    );

    const log = openPipedLog(dir);
    const child = spawn(process.execPath, [CLI], {
      env: {
        ...process.env,
        DATABASE_URL: LIVE_PG_URL,
        ELECTRIC_INSECURE: "true",
        PORT: String(port),
        HOST: "127.0.0.1",
        ELECTRIC_STORAGE_DIR: dir,
        ELECTRIC_REPLICATION_SLOT: slotName,
        ELECTRIC_PUBLICATION_NAME: publicationName,
      },
      stdio: ["ignore", log.fd, log.fd],
    });
    fs.closeSync(log.fd);
    const exit = exitOf(child);
    const health = async (): Promise<number> => {
      try {
        return (await fetch(`${base}/v1/health`)).status;
      } catch {
        return 0;
      }
    };

    try {
      await until("the server's start", async () => exit.code() !== undefined || (await health()) === 200);
      assert.equal(exit.code(), undefined, "the server ended while starting");

      // A shape starts the snapshot worker, as any real use does.
      const first = await fetch(`${base}/v1/shape?table=${table}&offset=-1`);
      assert.equal(first.status, 200, await first.clone().text());
      await first.text();
      let handle = first.headers.get("electric-handle")!;
      let offset = first.headers.get("electric-offset")!;

      await log.removeReader();
      // Losing the replication connection makes the server write a warning.
      const cut = await admin.query(
        `SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = '${slotName}' AND active_pid IS NOT NULL`
      );
      assert.match(JSON.stringify(cut), /"pg_terminate_backend":"t"/, "the replication connection was not found");

      // It reconnects: a row written now reaches the shape.
      await admin.query(`INSERT INTO public."${table}" VALUES (2, 2)`);
      await until("the row written after the reconnect", async () => {
        if (exit.code() !== undefined) return true;
        const res = await fetch(
          `${base}/v1/shape?table=${table}&offset=${encodeURIComponent(offset)}&handle=${encodeURIComponent(handle)}`
        ).catch(() => null);
        if (!res || res.status !== 200) return false;
        const text = await res.text();
        handle = res.headers.get("electric-handle") ?? handle;
        offset = res.headers.get("electric-offset") ?? offset;
        return text.includes('"v":"2"');
      });
      assert.equal(exit.code(), undefined, `the server exited with code ${exit.code()}`);
      assert.equal(await health(), 200);

      // And it still stops cleanly, although its last lines cannot be written either.
      child.kill("SIGTERM");
      await Promise.race([exit.done, sleep(25_000)]);
      assert.equal(exit.code(), 0);
    } finally {
      child.kill("SIGKILL");
      await exit.done;
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${publicationName}"`).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS public."${table}"`).catch(() => {});
      await admin.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
