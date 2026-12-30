#!/usr/bin/env node
/**
 * Checks the real server end to end, in about a second: starts the CLI from source on a
 * scratch Postgres, follows a table and a live query with the real client, then writes to
 * Postgres and waits for both to change.
 *
 *   npm run smoke
 *   npm run smoke -- --keep   # leave the server and its database running, for manual checks
 */

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { createLiveQuery, Shape, ShapeStream } from "../src/client/index.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { startTestPostgres } from "./test-postgres.ts";

const TIMEOUT_MS = 15_000;
const keep = process.argv.includes("--keep");
const started = performance.now();
const step = (text: string) => console.log(`✔ ${text} (${Math.round(performance.now() - started)} ms)`);

async function until(what: string, check: () => boolean | Promise<boolean>): Promise<void> {
  const deadline = Date.now() + TIMEOUT_MS;
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

const postgres = await startTestPostgres(1);
const databaseUrl = postgres.urls[0]!;
const storage = fs.mkdtempSync(path.join(os.tmpdir(), "slipstream-smoke-"));
const probe = net.createServer().listen(0, "127.0.0.1");
await once(probe, "listening");
const port = (probe.address() as net.AddressInfo).port;
await new Promise((resolve) => probe.close(resolve));

const admin = PostgresWireClient.fromUrl(databaseUrl, false);
await admin.connect();
await admin.query("CREATE TABLE todos (id INT PRIMARY KEY, title TEXT, done BOOLEAN NOT NULL DEFAULT false)");
await admin.query("INSERT INTO todos VALUES (1, 'first'), (2, 'second')");
step("Postgres ready");

const server = spawn(process.execPath, [path.resolve(import.meta.dirname, "../src/cli.ts")], {
  cwd: storage,
  env: {
    PATH: process.env.PATH,
    DATABASE_URL: databaseUrl,
    HOST: "127.0.0.1",
    PORT: String(port),
    SLIPSTREAM_INSECURE: "true",
    SQLITE_PATH: path.join(storage, "shapes.sqlite"),
  },
  stdio: ["ignore", "pipe", "pipe"],
});
let log = "";
server.stdout.on("data", (chunk) => (log += chunk));
server.stderr.on("data", (chunk) => (log += chunk));

process.on("exit", () => {
  server.kill("SIGKILL");
  postgres.stop();
  fs.rmSync(storage, { recursive: true, force: true });
});
for (const signal of ["SIGINT", "SIGTERM"] as const) process.on(signal, () => process.exit(130));

try {
  const base = `http://127.0.0.1:${port}`;
  await until("the server to become healthy", async () => {
    if (server.exitCode !== null) throw new Error("The server stopped");
    return fetch(`${base}/v1/health`).then((res) => res.ok, () => false);
  });
  step("server healthy");

  const stream = new ShapeStream({ url: `${base}/v1/shape`, params: { table: "todos" } });
  const shape = new Shape(stream);
  const open = createLiveQuery<{ n: unknown }>({
    url: `${base}/v1/query`,
    sql: "SELECT count(*)::int AS n FROM todos WHERE NOT done",
  });
  const unsubscribe = open.subscribe(() => {});
  const openCount = () => Number(open.getSnapshot().rows[0]?.n);

  assert.equal((await shape.rows).length, 2);
  await until("the live query's first answer", () => openCount() === 2);
  step("first rows in the shape and the live query");

  await admin.query("INSERT INTO todos VALUES (3, 'third')");
  await admin.query("UPDATE todos SET done = true WHERE id = 1");
  await admin.query("DELETE FROM todos WHERE id = 2");
  await until("the changes to reach the shape", () => {
    const rows = shape.currentRows.map((row) => `${row.id}:${row.done}`).sort();
    return rows.join() === "1:true,3:false";
  });
  await until("the changes to reach the live query", () => openCount() === 1);
  step("insert, update and delete arrived live");

  unsubscribe();
  shape.unsubscribe();
  stream.stop();
  if (keep) {
    console.log(`\nServer:   ${base}\nPostgres: ${databaseUrl}\nPress Ctrl+C to stop and delete both.`);
    await once(server, "exit");
  }
  const exited = once(server, "exit");
  server.kill("SIGTERM");
  const [code] = await exited;
  assert.equal(code, 0, "the server did not stop cleanly");
  step("server stopped cleanly");
  process.exit(0);
} catch (err) {
  console.error(`\n✖ ${(err as Error).message}\n\nServer log:\n${log}`);
  process.exit(1);
}
