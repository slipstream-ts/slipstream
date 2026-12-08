/**
 * Headless end-to-end check for the demo: `npm run demo:check` from the repo root.
 *
 * Starts the demo server on spare ports, connects two official
 * `@electric-sql/client` streams to it, and asserts that every kind of write
 * (API insert/update/delete and SQL run straight against Postgres) reaches
 * both clients. Needs the same Postgres as the demo itself.
 */

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { ShapeStream, isChangeMessage, isControlMessage, type Row } from "@electric-sql/client";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env.CHECK_PORT ?? 4310);
const BASE = `http://127.0.0.1:${PORT}`;

interface Client {
  rows: Map<string, Row>;
  txids: Set<number>;
  waitFor(what: string, predicate: () => boolean): Promise<void>;
  close(): void;
}

function connect(): Client {
  const abort = new AbortController();
  const rows = new Map<string, Row>();
  const txids = new Set<number>();
  let upToDate = false;
  const listeners = new Set<() => void>();

  const stream = new ShapeStream({ url: `${BASE}/api/shape`, signal: abort.signal, warnOnHttp: false });
  stream.subscribe((messages) => {
    for (const msg of messages) {
      if (isChangeMessage(msg)) {
        const id = msg.value.id as string;
        if (msg.headers.operation === "delete") rows.delete(id);
        else rows.set(id, { ...rows.get(id), ...msg.value });
        for (const txid of msg.headers.txids ?? []) txids.add(txid);
      } else if (isControlMessage(msg)) {
        if (msg.headers.control === "must-refetch") rows.clear();
        if (msg.headers.control === "up-to-date") upToDate = true;
      }
    }
    for (const listener of listeners) listener();
  });

  return {
    rows,
    txids,
    waitFor(what, predicate) {
      return new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => {
          listeners.delete(check);
          reject(new Error(`Timed out waiting for: ${what}`));
        }, 10_000);
        const check = () => {
          if (!upToDate || !predicate()) return;
          clearTimeout(timer);
          listeners.delete(check);
          resolve();
        };
        listeners.add(check);
        check();
      });
    },
    close: () => abort.abort(),
  };
}

async function api(method: string, pathname: string, body?: unknown): Promise<{ status: number; data: any }> {
  const res = await fetch(BASE + pathname, {
    method,
    headers: body ? { "content-type": "application/json" } : undefined,
    body: body ? JSON.stringify(body) : undefined,
  });
  return { status: res.status, data: await res.json().catch(() => null) };
}

async function main(): Promise<void> {
  const server = spawn(process.execPath, [path.join(HERE, "server.ts")], {
    cwd: HERE,
    stdio: ["ignore", "pipe", "inherit"],
    env: {
      ...process.env,
      PORT: String(PORT),
      ELECTRIC_PORT: String(PORT + 1),
      ELECTRIC_REPLICATION_SLOT: "electric_ts_demo_check_slot",
      ELECTRIC_PUBLICATION_NAME: "electric_ts_demo_check_publication",
    },
  });
  const exited = new Promise<void>((resolve) => server.once("exit", () => resolve()));
  let serverUp = false;
  const ready = new Promise<void>((resolve, reject) => {
    server.stdout.on("data", (chunk: Buffer) => {
      if (chunk.toString().includes("Split view")) {
        serverUp = true;
        resolve();
      }
    });
    server.once("exit", (code) => {
      if (!serverUp) reject(new Error(`Demo server exited during startup (code ${code})`));
    });
  });

  const clients: Client[] = [];
  /** Times a write from the request leaving to the change arriving at both clients. */
  const step = async (name: string, run: () => Promise<unknown>) => {
    const started = performance.now();
    await run();
    console.log(`  ok  ${name}  (${(performance.now() - started).toFixed(0)} ms round trip to both clients)`);
  };

  try {
    await ready;
    const a = connect();
    const b = connect();
    clients.push(a, b);
    const both = (what: string, predicate: (c: Client) => boolean) =>
      Promise.all([a, b].map((c) => c.waitFor(what, () => predicate(c))));

    await both("initial sync", () => true);
    console.log(`  ok  initial sync  (${a.rows.size} rows)`);
    assert.equal(a.rows.size, b.rows.size);

    const id = randomUUID();
    await step("insert through the API", async () => {
      const res = await api("POST", "/api/todos", { id, title: "demo check", created_by: "check" });
      assert.equal(res.status, 201);
      return both("insert", (c) => c.txids.has(res.data.txid) && c.rows.get(id)?.title === "demo check");
    });

    await step("update through the API", async () => {
      const res = await api("PATCH", `/api/todos/${id}`, { completed: true, title: "demo check (edited)" });
      assert.equal(res.status, 200);
      return both(
        "update",
        (c) => c.rows.get(id)?.completed === true && c.rows.get(id)?.title === "demo check (edited)"
      );
    });

    const idsBefore = new Set(a.rows.keys());
    await step("SQL straight to Postgres", async () => {
      const res = await api("POST", "/api/sql/insert");
      assert.equal(res.status, 200);
      return both("psql insert", (c) => c.txids.has(res.data.txid) && c.rows.size === idsBefore.size + 1);
    });
    // Pick out the row this run inserted; the database may already hold rows from the psql pane.
    const psqlRow = [...a.rows.values()].find((row) => !idsBefore.has(row.id as string));
    assert.ok(psqlRow, "the SQL insert should have added a row");
    assert.equal(psqlRow.created_by, "psql", "a row inserted by SQL carries the column default created_by");
    assert.ok(b.rows.has(psqlRow.id as string));

    await step("delete through the API", async () => {
      const first = await api("DELETE", `/api/todos/${id}`);
      const second = await api("DELETE", `/api/todos/${psqlRow.id as string}`);
      assert.equal(first.status, 200);
      assert.equal(second.status, 200);
      return both("delete", (c) => !c.rows.has(id) && !c.rows.has(psqlRow.id as string));
    });

    // The proxy pins the table: a client cannot ask for anything else.
    const sneaky = await fetch(`${BASE}/api/shape?offset=-1&table=pg_authid&where=true`);
    const sneakyBody = (await sneaky.json()) as Array<{ headers: { relation?: string[] } }>;
    assert.ok(
      sneakyBody.every((m) => !m.headers.relation || m.headers.relation[1] === "todos"),
      "shape proxy must ignore a client-supplied table"
    );
    console.log("  ok  shape proxy ignores client-supplied table");

    assert.equal((await api("POST", "/api/todos", { title: "   " })).status, 400);
    assert.equal((await api("PATCH", "/api/todos/not-a-uuid", { completed: true })).status, 400);
    assert.equal((await api("PATCH", `/api/todos/${randomUUID()}`, { completed: true })).status, 404);
    console.log("  ok  API rejects bad input");

    console.log("\nDemo check passed.");
  } finally {
    for (const client of clients) client.close();
    server.kill("SIGINT");
    await exited;
  }
}

main().then(
  // Exit explicitly: the aborted streams can keep the event loop alive for a while.
  () => process.exit(0),
  (err: unknown) => {
    console.error(`\nDemo check FAILED: ${(err as Error).message}`);
    process.exit(1);
  }
);
