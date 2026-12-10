/**
 * The server does not hold the application's tables hostage.
 *
 * The first shape on a table makes the server change that table in Postgres: it adds it
 * to its publication, locks it for a moment so no writer slips between snapshot and
 * stream, and sets `REPLICA IDENTITY FULL`. Those statements need table locks, and the
 * last one needs the strongest lock there is. If anyone else has the table open (a
 * session idle in a transaction, a long report, `pg_dump`), the server's statement
 * waits, and in Postgres everything that arrives after a waiting lock request waits
 * behind it. So one client asking for a new table can stop every query the application
 * itself sends to that table, for as long as the other session stays open.
 *
 * A sync server that is added to an existing database must give up quickly instead and
 * try again later. The clock in these tests is the application's: how long its own
 * `SELECT` and `INSERT` wait while the server wants the table.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { knownGap, messagesOf, openAdmin, request, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const NO_LOCK_TIMEOUT =
  "the server waits for its table locks without a lock timeout, so the application's queries on that table queue behind it for as long as another session keeps the table open (#103)";

/** The longest the application may be made to wait. A lock timeout of a second or two fits under it. */
const APP_MAY_WAIT_MS = 2_500;
/** What the application's own statements give up after, so a blocked one ends the test and not the run. */
const APP_GIVES_UP_MS = 4_000;

describe("the server does not block the application's own queries", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let server: TargetServer;
  const tables: string[] = [];
  const sessions: PostgresWireClient[] = [];

  async function newTable(): Promise<string> {
    const table = `locks_${uniqueTag()}`;
    tables.push(table);
    await admin.query(
      `CREATE TABLE "${table}" (id int PRIMARY KEY, val text);
       INSERT INTO "${table}" SELECT g, 'v' || g FROM generate_series(1, 1000) g`
    );
    return table;
  }

  async function session(): Promise<PostgresWireClient> {
    const client = await openAdmin();
    sessions.push(client);
    return client;
  }

  /** Runs `sql` as the application would and reports how long it took, or that it gave up. */
  async function appRuns(app: PostgresWireClient, sql: string): Promise<{ ms: number; outcome: string }> {
    const started = performance.now();
    const outcome = await app.query(sql).then(
      () => "ok",
      (err: unknown) => String(err instanceof Error ? err.message : err).slice(0, 120)
    );
    return { ms: performance.now() - started, outcome };
  }

  /**
   * A client asking for the first shape on `table`. A server that cannot have the table
   * yet may say "retry later"; the client does. Resolves with the final status.
   */
  async function firstShape(table: string, withinMs: number): Promise<number> {
    for (const deadline = Date.now() + withinMs; ; ) {
      const res = await request(server.port, `/v1/shape?table=${table}&offset=-1`, { timeoutMs: Math.max(1_000, deadline - Date.now()) }).catch(() => undefined);
      if (!res) return 0;
      const retry = Number(res.headers["retry-after"]);
      if (res.status === 503 && Number.isFinite(retry) && Date.now() < deadline) {
        await sleep(Math.min(retry * 1000, 1_000));
        continue;
      }
      return res.status;
    }
  }

  /** True while some session waits for a lock on `table`: the server's request has reached Postgres. */
  async function someoneWaitsFor(table: string): Promise<boolean> {
    const rows = await rowsOf(admin, `SELECT count(*) AS n FROM pg_locks WHERE relation = '"${table}"'::regclass AND NOT granted`);
    return Number(rows[0]!.n) > 0;
  }

  interface Held {
    table: string;
    app: PostgresWireClient;
    shape: Promise<number>;
    release: () => Promise<void>;
  }

  /** Another session opens `table` with `sql` and keeps its transaction open; then a client asks for the first shape. */
  async function contend(sql: (table: string) => string): Promise<Held> {
    const table = await newTable();
    const other = await session();
    const app = await session();
    await app.query(`SET statement_timeout = ${APP_GIVES_UP_MS}`);
    await other.query(`BEGIN; ${sql(table)}`);
    const shape = firstShape(table, 40_000);
    // Give the server's statement time to arrive. A fixed server never leaves one waiting for long.
    for (let i = 0; i < 20 && !(await someoneWaitsFor(table)); i++) await sleep(50);
    return { table, app, shape, release: () => other.query("ROLLBACK").then(() => undefined) };
  }

  before(async () => {
    admin = await openAdmin();
    server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" } });
  });

  after(async () => {
    for (const client of sessions) await client.close().catch(() => {});
    await server?.stop().catch(() => {});
    if (admin) {
      await server?.dropReplicationObjects(admin).catch(() => {});
      for (const table of tables) await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  it("with nobody else on the table, the first shape takes its locks and is done", async () => {
    const table = await newTable();
    const app = await session();
    await app.query(`SET statement_timeout = ${APP_GIVES_UP_MS}`);
    assert.equal(await firstShape(table, 10_000), 200);
    const read = await appRuns(app, `SELECT count(*) FROM "${table}"`);
    const write = await appRuns(app, `INSERT INTO "${table}" VALUES (5001, 'app')`);
    assert.deepEqual([read.outcome, write.outcome], ["ok", "ok"]);
    assert.ok(read.ms < APP_MAY_WAIT_MS && write.ms < APP_MAY_WAIT_MS, `the application waited ${Math.round(read.ms)} ms to read and ${Math.round(write.ms)} ms to write`);
    assert.equal(await someoneWaitsFor(table), false, "a lock request is still waiting on the table");
  });

  it("a session that only read the table and stayed open: the application's reads and writes go on", knownGap(NO_LOCK_TIMEOUT), async () => {
    // What pg_dump does to every table for the length of a backup, and what a forgotten
    // psql session or a long report does to one.
    const held = await contend((table) => `SELECT count(*) FROM "${table}"`);
    try {
      const read = await appRuns(held.app, `SELECT count(*) FROM "${held.table}"`);
      const write = await appRuns(held.app, `INSERT INTO "${held.table}" VALUES (5001, 'app')`);
      assert.deepEqual(
        [read.outcome, write.outcome],
        ["ok", "ok"],
        `the application's statements were still blocked when they gave up after ${APP_GIVES_UP_MS} ms`
      );
      assert.ok(read.ms < APP_MAY_WAIT_MS, `the application's SELECT waited ${Math.round(read.ms)} ms behind the server's lock request`);
      assert.ok(write.ms < APP_MAY_WAIT_MS, `the application's INSERT waited ${Math.round(write.ms)} ms behind the server's lock request`);
    } finally {
      await held.release();
      assert.equal(await held.shape, 200, "the client was not served once the table was free");
    }
  });

  it("a session with an uncommitted write: the application's other writes go on", knownGap(NO_LOCK_TIMEOUT), async () => {
    const held = await contend((table) => `UPDATE "${table}" SET val = 'held' WHERE id = 1`);
    try {
      const read = await appRuns(held.app, `SELECT count(*) FROM "${held.table}"`);
      assert.equal(read.outcome, "ok");
      const write = await appRuns(held.app, `INSERT INTO "${held.table}" VALUES (5001, 'app')`);
      assert.equal(write.outcome, "ok", `the application's INSERT was still blocked when it gave up after ${APP_GIVES_UP_MS} ms`);
      assert.ok(write.ms < APP_MAY_WAIT_MS, `the application's INSERT waited ${Math.round(write.ms)} ms behind the server's lock request`);
    } finally {
      await held.release();
      assert.equal(await held.shape, 200, "the client was not served once the table was free");
    }
  });

  it("while one table cannot be had, a first shape on another table is still served", knownGap(NO_LOCK_TIMEOUT), async () => {
    const held = await contend((table) => `SELECT count(*) FROM "${table}"`);
    try {
      const free = await newTable();
      const started = performance.now();
      const status = await firstShape(free, 6_000);
      assert.equal(status, 200, `a client asking for an unrelated table got ${status || "no answer"} after ${Math.round(performance.now() - started)} ms`);
    } finally {
      await held.release();
      assert.equal(await held.shape, 200, "the client was not served once the table was free");
    }
  });

  it("once the table is free the client is served, and changes arrive", async () => {
    const held = await contend((table) => `SELECT count(*) FROM "${table}"`);
    await sleep(500);
    await held.release();
    assert.equal(await held.shape, 200);
    const first = await request(server.port, `/v1/shape?table=${held.table}&offset=-1`);
    assert.equal(first.status, 200);
    assert.equal(messagesOf(first).filter((m) => m.headers.operation === "insert").length, 1000);
    await admin.query(`INSERT INTO "${held.table}" VALUES (7001, 'after the wait')`);
    const next = await request(
      server.port,
      `/v1/shape?table=${held.table}&offset=${first.headers["electric-offset"]}&handle=${first.headers["electric-handle"]}&live=true`,
      { timeoutMs: 15_000 }
    );
    assert.ok(next.body.includes("after the wait"), "a row written after the wait did not reach the client");
    assert.equal(await someoneWaitsFor(held.table), false, "a lock request is still waiting on the table");
  });
});
