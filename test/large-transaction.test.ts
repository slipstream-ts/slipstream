/**
 * One very large transaction (#98), end to end against a real Postgres.
 *
 * Rows no shape reads are let go as they arrive, however many there are. Rows a
 * shape reads are kept up to a memory budget and reach the client as one
 * transaction, in order, exactly once, also across a restart. When they need more
 * than the budget, the shape that wanted them is dropped (409) and loads again
 * from Postgres, the server keeps running, and nothing else notices.
 *
 * `test/wal-intake.test.ts` checks the same on random streams without Postgres.
 */
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import {
  startElectricServer,
  type ElectricServerConfig,
  type RunningElectricServer,
} from "../src/http/server.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();

interface LogMessage {
  key?: string;
  value?: Record<string, string>;
  headers: { operation?: string; control?: string; lsn?: string; txids?: number[] };
}

/** A client that keeps the rows of one shape, like the official one does. */
class Follower {
  handle = "";
  offset = "-1";
  readonly rows = new Map<string, Record<string, string>>();
  readonly messages: LogMessage[] = [];
  mustRefetch = 0;

  private readonly base: () => string;
  private readonly query: string;

  constructor(base: () => string, query: string) {
    this.base = base;
    this.query = query;
  }

  /** One request. Returns true when the response says the client is up to date. */
  async poll(live: boolean): Promise<boolean> {
    const params = [`offset=${this.offset}`];
    if (this.handle) params.push(`handle=${this.handle}`);
    if (live) params.push("live=true");
    const res = await fetch(`${this.base()}/v1/shape?${this.query}&${params.join("&")}`);
    if (res.status === 409) {
      this.mustRefetch++;
      this.handle = "";
      this.offset = "-1";
      this.rows.clear();
      await res.arrayBuffer();
      return false;
    }
    assert.equal(res.status, 200, await res.clone().text());
    const body = (await res.json()) as LogMessage[];
    for (const message of body) {
      this.messages.push(message);
      const op = message.headers.operation;
      if (!op || !message.key) continue;
      if (op === "delete") this.rows.delete(message.key);
      else this.rows.set(message.key, { ...(this.rows.get(message.key) ?? {}), ...message.value });
    }
    this.handle = res.headers.get("electric-handle") ?? this.handle;
    this.offset = res.headers.get("electric-offset") ?? this.offset;
    return res.headers.get("electric-up-to-date") !== null;
  }

  async sync(): Promise<void> {
    while (!(await this.poll(false))) {
      // keep reading
    }
  }

  /** Follows the shape until `done` holds at a moment the client is up to date. */
  async until(done: () => boolean, what: string, timeoutMs = 30_000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const upToDate = await this.poll(this.handle !== "" && this.offset !== "-1");
      if (upToDate && done()) return;
      assert.ok(Date.now() < deadline, `timed out waiting for ${what}`);
    }
  }

  ids(): string[] {
    return [...this.rows.values()].map((row) => `${row.id}:${row.n}`).sort();
  }
}

describe("one very large transaction, against Postgres", { skip: !pgAvailable }, () => {
  const tag = `${Date.now().toString(36)}${process.pid.toString(36)}`;
  let admin: PostgresWireClient;
  let dir: string;
  const servers: RunningElectricServer[] = [];
  const errorLines: string[] = [];
  const realConsoleError = console.error;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    dir = mkdtempSync(path.join(tmpdir(), "electric-ts-bigtx-"));
    // The intake reports what it did with a large transaction on stderr.
    console.error = (...args: unknown[]) => {
      errorLines.push(args.map(String).join(" "));
    };
  });

  after(async () => {
    console.error = realConsoleError;
    for (const server of servers) await server.stop().catch(() => {});
    await admin.close().catch(() => {});
    rmSync(dir, { recursive: true, force: true });
  });

  async function start(name: string, extra: Partial<ElectricServerConfig>): Promise<RunningElectricServer> {
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      sqlitePath: path.join(dir, `${name}.sqlite`),
      slotName: `ets_bigtx_${name}_${tag}`,
      publicationName: `ets_bigtx_${name}_${tag}`,
      livePollTimeoutMs: 400,
      ...extra,
    });
    servers.push(server);
    return server;
  }

  async function stop(server: RunningElectricServer): Promise<void> {
    await server.stop();
    servers.splice(servers.indexOf(server), 1);
  }

  async function dropReplication(name: string): Promise<void> {
    const slot = `ets_bigtx_${name}_${tag}`;
    for (let attempt = 0; attempt < 50; attempt++) {
      try {
        await admin.query(`SELECT pg_drop_replication_slot('${slot}') FROM pg_replication_slots WHERE slot_name = '${slot}'`);
        break;
      } catch {
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
    }
    await admin.query(`DROP PUBLICATION IF EXISTS "${slot}"`).catch(() => {});
  }

  async function expectedIds(table: string, where: string): Promise<string[]> {
    const res = await admin.query(`SELECT id::text || ':' || n::text AS v FROM ${table} WHERE ${where}`);
    return res[res.length - 1]!.rows.map((row) => row.v!).sort();
  }

  function intakeReports(from: number): Array<Record<string, unknown>> {
    return errorLines
      .slice(from)
      .filter((line) => line.startsWith("{") && /large transaction|too large/.test(line))
      .map((line) => JSON.parse(line) as Record<string, unknown>);
  }

  it("lets unread rows go and delivers the rows a shape reads whole, in order, once, also across a restart", async () => {
    const table = `bigtx_kept_${tag}`;
    const unread = `bigtx_unread_${tag}`;
    const small = `bigtx_small_${tag}`;
    await admin.query(
      `CREATE TABLE ${table} (id INT PRIMARY KEY, tenant INT NOT NULL, val TEXT, n INT NOT NULL);
       CREATE TABLE ${unread} (id INT PRIMARY KEY, tenant INT NOT NULL, val TEXT, n INT NOT NULL);
       CREATE TABLE ${small} (id INT PRIMARY KEY, label TEXT);
       INSERT INTO ${table} SELECT g, g % 10, 'seed', g FROM generate_series(1, 200) g`
    );
    let server = await start("kept", {});
    const base = () => server.url.replace(/\/$/, "");
    try {
      const wanted = new Follower(base, `table=${table}&where=${encodeURIComponent("tenant = 7")}`);
      const all = new Follower(base, `table=${small}`);
      // A shape on one tenant keeps this table in the publication, so the rows of
      // every other tenant arrive with nothing to read them.
      const elsewhere = new Follower(base, `table=${unread}&where=${encodeURIComponent("tenant = 1")}`);
      await wanted.sync();
      await all.sync();
      await elsewhere.sync();
      assert.equal(wanted.rows.size, 20);
      const before = wanted.messages.length;
      const reportsFrom = errorLines.length;

      // One transaction: 120,000 rows no shape reads, 3,000 the shape reads, then
      // changes to rows the shape already has and to rows written a moment ago,
      // rows moving in and out of the shape, and a row in another table.
      await admin.query(
        `BEGIN;
         INSERT INTO ${unread} SELECT g, 99, repeat('u', 120), g FROM generate_series(1, 120000) g;
         INSERT INTO ${table} SELECT g, 7, repeat('w', 120), g FROM generate_series(20001, 23000) g;
         UPDATE ${table} SET n = n + 1000 WHERE tenant = 7 AND id <= 200;
         UPDATE ${table} SET n = -n WHERE id BETWEEN 20001 AND 20500;
         DELETE FROM ${table} WHERE id BETWEEN 22001 AND 22400;
         UPDATE ${table} SET tenant = 5 WHERE id BETWEEN 21001 AND 21100;
         UPDATE ${table} SET tenant = 7 WHERE id BETWEEN 1 AND 50;
         INSERT INTO ${small} VALUES (1, 'same transaction');
         COMMIT;
         INSERT INTO ${table} VALUES (-1, 7, 'marker', 0)`
      );
      await wanted.until(() => wanted.rows.has(`"public"."${table}"/"-1"`), "the row written after the large transaction", 60_000);
      await all.until(() => all.rows.size === 1, "the small table's row");

      assert.deepEqual(wanted.ids(), await expectedIds(table, "tenant = 7"));
      assert.equal(wanted.mustRefetch, 0);
      assert.equal(all.mustRefetch, 0);
      await elsewhere.sync();
      assert.equal(elsewhere.mustRefetch, 0);
      assert.equal(elsewhere.rows.size, 0);

      // The server let the unread rows go and kept the rest.
      const reports = intakeReports(reportsFrom);
      assert.equal(reports.length, 1, JSON.stringify(reports));
      const stats = reports[0]!;
      assert.equal(stats.msg, "large transaction applied");
      assert.ok((stats.changes as number) >= 123_000, JSON.stringify(stats));
      assert.equal(stats.unread, 120_000, JSON.stringify(stats));
      assert.ok((stats.applied as number) >= 3_000 && (stats.applied as number) < 6_000, JSON.stringify(stats));

      // What the client saw of the large transaction: one transaction, one
      // position after the other.
      const ops = wanted.messages.slice(before).filter((m) => m.headers.operation);
      const marker = ops[ops.length - 1]!;
      assert.equal(marker.value?.val, "marker");
      const big = ops.slice(0, -1);
      // The engine sends each row's net change: 3,000 new rows, less the 400
      // deleted and the 100 moved out again, plus the rows changed or moved in.
      assert.ok(big.length > 2500, `${big.length} messages`);
      const lsns = new Set(big.map((m) => m.headers.lsn));
      assert.equal(lsns.size, 1, `the transaction's messages carry ${lsns.size} different LSNs`);
      assert.match(String([...lsns][0]), /^\d+$/, JSON.stringify(big[0]!.headers));
      // Every row once: nothing of the transaction is sent twice.
      const keys = big.map((m) => m.key);
      assert.equal(new Set(keys).size, keys.length, "a row of the transaction was sent twice");

      // Restart on the same store: the client carries on from where it was.
      await stop(server);
      await admin.query(`INSERT INTO ${table} VALUES (-2, 7, 'while down', 0)`);
      server = await start("kept", {});
      await wanted.until(() => wanted.rows.has(`"public"."${table}"/"-2"`), "the row written while the server was down");
      assert.equal(wanted.mustRefetch, 0, "no 409 after the restart");
      assert.deepEqual(wanted.ids(), await expectedIds(table, "tenant = 7"));

      // A new client reads the same rows from the stored log.
      const fresh = new Follower(base, `table=${table}&where=${encodeURIComponent("tenant = 7")}`);
      await fresh.sync();
      assert.deepEqual(fresh.ids(), wanted.ids());
    } finally {
      await stop(server).catch(() => {});
      await dropReplication("kept");
      await admin.query(`DROP TABLE IF EXISTS ${table}; DROP TABLE IF EXISTS ${unread}; DROP TABLE IF EXISTS ${small}`).catch(() => {});
    }
  });

  it("past the budget, drops only the shapes that read the rows, and they load again", async () => {
    const table = `bigtx_lost_${tag}`;
    const other = `bigtx_other_${tag}`;
    await admin.query(
      `CREATE TABLE ${table} (id INT PRIMARY KEY, tenant INT NOT NULL, val TEXT, n INT NOT NULL);
       CREATE TABLE ${other} (id INT PRIMARY KEY, tenant INT NOT NULL, val TEXT, n INT NOT NULL);
       INSERT INTO ${table} SELECT g, g % 10, 'seed', g FROM generate_series(1, 200) g;
       INSERT INTO ${other} SELECT g, g % 10, 'seed', g FROM generate_series(1, 20) g`
    );
    // About 20 kB of changes per transaction: some dozens of rows.
    const server = await start("lost", { maxTxMemoryMb: 0.02 });
    const base = () => server.url.replace(/\/$/, "");
    try {
      const wanted = new Follower(base, `table=${table}&where=${encodeURIComponent("tenant = 7")}`);
      const whole = new Follower(base, `table=${table}`);
      const bystander = new Follower(base, `table=${other}`);
      await wanted.sync();
      await whole.sync();
      await bystander.sync();
      const oldHandle = wanted.handle;
      const reportsFrom = errorLines.length;

      await admin.query(
        `BEGIN;
         INSERT INTO ${table} SELECT g, 7, repeat('w', 120), g FROM generate_series(20001, 23000) g;
         COMMIT;
         INSERT INTO ${table} VALUES (-1, 7, 'marker', 0);
         INSERT INTO ${other} VALUES (-2, 3, 'marker', 0)`
      );
      await bystander.until(() => bystander.rows.has(`"public"."${other}"/"-2"`), "the bystander's marker");
      assert.equal(bystander.mustRefetch, 0, "a shape that did not read the rows is untouched");
      assert.deepEqual(bystander.ids(), await expectedIds(other, "true"));

      await wanted.until(() => wanted.rows.has(`"public"."${table}"/"-1"`), "the dropped shape to load again");
      assert.equal(wanted.mustRefetch, 1, "the shape that read the rows is dropped once");
      assert.notEqual(wanted.handle, oldHandle);
      assert.deepEqual(wanted.ids(), await expectedIds(table, "tenant = 7"));
      await whole.until(() => whole.rows.has(`"public"."${table}"/"-1"`), "the unfiltered shape to load again");
      assert.equal(whole.mustRefetch, 1);
      assert.deepEqual(whole.ids(), await expectedIds(table, "true"));

      const reports = intakeReports(reportsFrom);
      assert.equal(reports.length, 1, JSON.stringify(reports));
      assert.match(String(reports[0]!.msg), /too large to keep in memory/);
      assert.equal(reports[0]!.queriesDropped, 2, JSON.stringify(reports));
      const health = await fetch(`${base()}/v1/health`);
      assert.equal(health.status, 200);
    } finally {
      await stop(server).catch(() => {});
      await dropReplication("lost");
      await admin.query(`DROP TABLE IF EXISTS ${table}; DROP TABLE IF EXISTS ${other}`).catch(() => {});
    }
  });

  it("steps over a change with a value too large to read: its table's shapes load again, the stream goes on (#308)", async () => {
    const table = `bigval_files_${tag}`;
    const other = `bigval_other_${tag}`;
    await admin.query(
      `CREATE TABLE ${table} (id INT PRIMARY KEY, tenant INT NOT NULL, body TEXT, n INT NOT NULL DEFAULT 0);
       CREATE TABLE ${other} (id INT PRIMARY KEY, tenant INT NOT NULL, val TEXT, n INT NOT NULL);
       INSERT INTO ${table} SELECT g, g % 10, 'seed', g FROM generate_series(1, 50) g;
       INSERT INTO ${other} SELECT g, g % 10, 'seed', g FROM generate_series(1, 20) g`
    );
    // No value of more than about 20 kB is decoded. The real limit is the longest
    // string the runtime can hold (about 512 MB); the path is the same.
    const server = await start("bigval", { maxTxMemoryMb: 0.02 });
    const base = () => server.url.replace(/\/$/, "");
    try {
      const keys = new Follower(base, `table=${table}&columns=id,n`);
      const filtered = new Follower(base, `table=${table}&where=${encodeURIComponent("tenant = 7")}`);
      const bystander = new Follower(base, `table=${other}`);
      await keys.sync();
      await filtered.sync();
      await bystander.sync();
      const reportsFrom = errorLines.length;

      // Tenant 3: not a row the filtered shape holds, but the server cannot know.
      await admin.query(
        `INSERT INTO ${table} VALUES (1000, 3, repeat('x', 60000));
         INSERT INTO ${table} VALUES (1001, 7, 'after the large value');
         INSERT INTO ${other} VALUES (-2, 3, 'marker', 0)`
      );
      await bystander.until(() => bystander.rows.has(`"public"."${other}"/"-2"`), "the other table's row");
      assert.equal(bystander.mustRefetch, 0, "a shape on another table is untouched");

      await keys.until(() => keys.rows.has(`"public"."${table}"/"1001"`), "the key shape to load again");
      assert.equal(keys.mustRefetch, 1, "the table's shapes are dropped once");
      assert.deepEqual(keys.ids(), await expectedIds(table, "true"));
      await filtered.until(() => filtered.rows.has(`"public"."${table}"/"1001"`), "the filtered shape to load again");
      assert.equal(filtered.mustRefetch, 1);
      assert.deepEqual(filtered.ids(), await expectedIds(table, "tenant = 7"));

      const reports = errorLines
        .slice(reportsFrom)
        .filter((line) => line.startsWith("{") && line.includes("a value too large to read"))
        .map((line) => JSON.parse(line) as Record<string, unknown>);
      assert.equal(reports.length, 1, JSON.stringify(reports));
      assert.equal(reports[0]!.level, "error");
      assert.deepEqual(reports[0]!.values, [{ table: `public.${table}`, column: "body", bytes: 60000 }]);
      assert.equal(reports[0]!.queriesDropped, 2);
      assert.equal(errorLines.slice(reportsFrom).filter((line) => line.includes("replication stream failed")).length, 0);

      // Changing another column of that row sends the value again (the table
      // sends whole rows), and so does deleting it.
      await admin.query(`DELETE FROM ${table} WHERE id = 1000; INSERT INTO ${table} VALUES (1002, 7, 'after the delete')`);
      await keys.until(() => keys.rows.has(`"public"."${table}"/"1002"`), "the key shape after the delete");
      assert.equal(keys.mustRefetch, 2);
      assert.deepEqual(keys.ids(), await expectedIds(table, "true"));

      // From here on the table is like any other.
      await admin.query(`INSERT INTO ${table} VALUES (1003, 7, 'small')`);
      await filtered.until(() => filtered.rows.has(`"public"."${table}"/"1003"`), "a later row");
      assert.equal(filtered.mustRefetch, 2);
      const health = await fetch(`${base()}/v1/health`);
      assert.equal(health.status, 200);
    } finally {
      await stop(server).catch(() => {});
      await dropReplication("bigval");
      await admin.query(`DROP TABLE IF EXISTS ${table}; DROP TABLE IF EXISTS ${other}`).catch(() => {});
    }
  });
});
