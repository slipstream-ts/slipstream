/**
 * Join shapes across a killed server process.
 *
 * The CLI runs as its own process with its stores on disk, is killed with SIGKILL while writes
 * are in flight, and is started again. A client that kept its handle and offset must be served
 * from there, without a 409, and must end up with what Postgres returns for the query.
 */

import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { PostgresWireClient } from "../src/pg/wire.ts";
import type { RowData } from "../src/types.ts";
import { canonicalRows, waitFor } from "./join-harness.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();
const CLI = fileURLToPath(new URL("../src/cli.ts", import.meta.url));

interface Follower {
  handle: string;
  offset: string;
  rows: Map<string, RowData>;
  statuses: number[];
}

async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      const port = typeof address === "object" && address ? address.port : 0;
      server.close(() => resolve(port));
    });
  });
}

describe("Join shapes across a killed process", { skip: !pgAvailable }, () => {
  const tag = `jck_${Date.now().toString(36)}${Math.floor(Math.random() * 1e4)}`;
  const s = `ets_${tag}`;
  const storageDir = mkdtempSync(path.join(tmpdir(), "ets-join-crash-"));
  const query = `SELECT t.id, t.title, u.name FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id`;
  let admin: PostgresWireClient;
  let port = 0;
  let child: ChildProcess | null = null;

  const rows = async (sql: string) => {
    const results = await admin.query(sql);
    return results[results.length - 1]?.rows ?? [];
  };

  async function start(): Promise<void> {
    const proc = spawn(process.execPath, [CLI], {
      env: {
        ...process.env,
        DATABASE_URL: LIVE_PG_URL,
        ELECTRIC_INSECURE: "true",
        ELECTRIC_EXPERIMENTAL_JOINS: "true",
        ELECTRIC_STORAGE_DIR: storageDir,
        ELECTRIC_REPLICATION_STREAM_ID: tag,
        HOST: "127.0.0.1",
        PORT: String(port),
        SQLITE_PATH: "",
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    child = proc;
    let output = "";
    proc.stdout!.on("data", (chunk) => (output += String(chunk)));
    proc.stderr!.on("data", (chunk) => (output += String(chunk)));
    await waitFor(
      () => {
        if (proc.exitCode !== null) throw new Error(`The server exited early:\n${output}`);
        return output.includes("listening");
      },
      "the server process to listen",
      20_000
    );
  }

  async function end(signal: NodeJS.Signals): Promise<void> {
    const proc = child;
    child = null;
    if (!proc || proc.exitCode !== null) return;
    const exited = new Promise<void>((resolve) => proc.once("exit", () => resolve()));
    proc.kill(signal);
    await exited;
  }

  /** Reads on from where the follower stopped. Any status other than 200 is recorded and thrown. */
  async function follow(follower: Follower): Promise<void> {
    for (let page = 0; page < 1000; page++) {
      const url = new URL(`http://127.0.0.1:${port}/v1/join`);
      url.searchParams.set("query", query);
      url.searchParams.set("offset", follower.offset);
      if (follower.handle) url.searchParams.set("handle", follower.handle);
      const res = await fetch(url);
      follower.statuses.push(res.status);
      if (res.status !== 200) throw new Error(`GET /v1/join returned ${res.status}: ${await res.text()}`);
      follower.handle = res.headers.get("electric-handle")!;
      follower.offset = res.headers.get("electric-offset")!;
      let upToDate = res.headers.has("electric-up-to-date");
      const messages = (await res.json()) as Array<{
        key?: string;
        value?: RowData;
        headers: { operation?: string; control?: string };
      }>;
      for (const m of messages) {
        if (m.headers.control === "up-to-date") upToDate = true;
        if (!m.key || !m.headers.operation) continue;
        if (m.headers.operation === "delete") follower.rows.delete(m.key);
        else if (m.headers.operation === "insert") follower.rows.set(m.key, { ...m.value });
        else follower.rows.set(m.key, { ...(follower.rows.get(m.key) ?? {}), ...m.value });
      }
      if (upToDate) return;
    }
    throw new Error("The join shape log never reached up-to-date");
  }

  async function converge(follower: Follower, what: string): Promise<void> {
    const columns = ["id", "title", "name"];
    let actual: string[] = [];
    let expected: string[] = [];
    await waitFor(
      async () => {
        await follow(follower);
        expected = canonicalRows(await rows(`${query} ORDER BY 1`), columns);
        actual = canonicalRows(follower.rows.values(), columns);
        return JSON.stringify(actual) === JSON.stringify(expected);
      },
      what,
      20_000
    ).catch((err) => {
      assert.deepEqual(actual, expected, `${what}: ${err instanceof Error ? err.message : err}`);
      throw err;
    });
  }

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.applyDisplaySettings();
    await admin.query(`
      CREATE SCHEMA "${s}";
      CREATE TABLE "${s}".users (id int PRIMARY KEY, name text NOT NULL);
      CREATE TABLE "${s}".todos (id int PRIMARY KEY, user_id int, title text);
      INSERT INTO "${s}".users SELECT g, 'user ' || g FROM generate_series(1, 20) g;
      INSERT INTO "${s}".todos SELECT g, 1 + g % 20, 'todo ' || g FROM generate_series(1, 200) g;
    `);
    port = await freePort();
  });

  after(async () => {
    await end("SIGKILL");
    await admin.query(`DROP SCHEMA IF EXISTS "${s}" CASCADE`).catch(() => {});
    await admin
      .query(`SELECT pg_drop_replication_slot('electric_ts_slot_${tag}')`)
      .catch(() => {});
    await admin
      .query(`DROP PUBLICATION IF EXISTS "electric_ts_publication_${tag}"`)
      .catch(() => {});
    await admin.close().catch(() => {});
    rmSync(storageDir, { recursive: true, force: true });
  });

  it("serves a client from its offset after SIGKILL and after SIGTERM", async () => {
    await start();
    const follower: Follower = { handle: "", offset: "-1", rows: new Map(), statuses: [] };
    await converge(follower, "the first sync");
    const handle = follower.handle;
    assert.equal(follower.rows.size, 200);
    assert.ok(
      existsSync(path.join(storageDir, "shapes.joins.sqlite")),
      "join shapes are stored next to shapes.sqlite"
    );

    // Writes in flight when the process is killed, and more while nothing is running.
    const write = async (i: number): Promise<void> => {
      await admin.query(`
        BEGIN;
        UPDATE "${s}".users SET name = 'user ${i} v' || (random() * 100)::int WHERE id = 1 + ${i} % 20;
        INSERT INTO "${s}".todos VALUES (1000 + ${i}, 1 + ${i} % 20, 'new ${i}') ON CONFLICT DO NOTHING;
        DELETE FROM "${s}".todos WHERE id = ${i} % 200;
        UPDATE "${s}".todos SET user_id = 1 + (user_id + 3) % 20 WHERE id = 100 + ${i} % 50;
        COMMIT;
      `);
    };
    for (let i = 0; i < 40; i++) await write(i);
    const writing = (async () => {
      for (let i = 40; i < 120; i++) await write(i);
    })();
    await new Promise((r) => setTimeout(r, 30));
    await end("SIGKILL");
    await writing;

    await start();
    await converge(follower, "catching up after SIGKILL");
    assert.equal(follower.handle, handle, "same shape after SIGKILL");

    // A normal stop, again with changes that the old process never saw.
    for (let i = 120; i < 140; i++) await write(i);
    await end("SIGTERM");
    for (let i = 140; i < 160; i++) await write(i);
    await start();
    await converge(follower, "catching up after SIGTERM");
    assert.equal(follower.handle, handle, "same shape after SIGTERM");

    // Changes made after the restarts flow as before.
    for (let i = 160; i < 170; i++) await write(i);
    await converge(follower, "following live changes again");

    assert.deepEqual(
      follower.statuses.filter((status) => status !== 200),
      [],
      "the client was never refused or told to start over"
    );

    // A client that starts over now sees the same rows.
    const fresh: Follower = { handle: "", offset: "-1", rows: new Map(), statuses: [] };
    await converge(fresh, "a fresh client");
    assert.equal(fresh.handle, handle);
  });
});
