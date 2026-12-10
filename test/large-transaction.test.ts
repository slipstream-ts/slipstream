/**
 * A transaction larger than the memory the server may use for one (#98), end to
 * end against a real Postgres.
 *
 * The server is started with a memory budget of a few kilobytes per transaction,
 * so a write of some thousand rows behaves like a write of some million on a small
 * machine: the rows no shape reads are let go as they arrive, the rows a shape
 * reads are spilled to a file and applied in pieces. A client must not be able to
 * tell: it gets the whole commit, in order, as one transaction, and the same again
 * after a restart. With spilling turned off, the shape that wanted the rows is
 * dropped (409) and loads again from Postgres, and nothing else notices.
 *
 * `test/wal-intake.test.ts` checks the same equivalence on random streams without
 * Postgres; `test/perf/large-tx.perf.ts` measures memory with a real 256 MiB heap.
 */
import assert from "node:assert/strict";
import { mkdtempSync, readdirSync, rmSync } from "node:fs";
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
  headers: { operation?: string; control?: string; last?: boolean; lsn?: string; op_position?: number; txids?: number[] };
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

describe("a transaction larger than the memory budget, against Postgres", { skip: !pgAvailable }, () => {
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
      // About 20 kB of changes per transaction: some dozens of rows.
      maxTxMemoryMb: 0.02,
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

  function intakeReports(xidAfter: number): Array<Record<string, unknown>> {
    return errorLines
      .slice(xidAfter)
      .filter((line) => line.startsWith("{") && line.includes("large transaction"))
      .map((line) => JSON.parse(line) as Record<string, unknown>);
  }

  it("delivers a spilled transaction whole, in order, once, and keeps it across a restart", async () => {
    const table = `bigtx_spill_${tag}`;
    const small = `bigtx_small_${tag}`;
    await admin.query(
      `CREATE TABLE ${table} (id INT PRIMARY KEY, tenant INT NOT NULL, val TEXT, n INT NOT NULL);
       CREATE TABLE ${small} (id INT PRIMARY KEY, label TEXT);
       INSERT INTO ${table} SELECT g, g % 10, 'seed', g FROM generate_series(1, 200) g`
    );
    let server = await start("spill", {});
    const base = () => server.url.replace(/\/$/, "");
    try {
      const wanted = new Follower(base, `table=${table}&where=${encodeURIComponent("tenant = 7")}`);
      const all = new Follower(base, `table=${small}`);
      await wanted.sync();
      await all.sync();
      assert.equal(wanted.rows.size, 20);
      const before = wanted.messages.length;
      const reportsFrom = errorLines.length;

      // One transaction: 4,000 rows no shape reads, 3,000 the shape reads, then
      // changes to rows the shape already has and to rows written a moment ago,
      // rows moving in and out of the shape, and a row in another table.
      await admin.query(
        `BEGIN;
         INSERT INTO ${table} SELECT g, 99, repeat('u', 120), g FROM generate_series(10001, 14000) g;
         INSERT INTO ${table} SELECT g, 7, repeat('w', 120), g FROM generate_series(20001, 23000) g;
         UPDATE ${table} SET n = n + 1000 WHERE tenant = 7 AND id <= 200;
         UPDATE ${table} SET n = -n WHERE id BETWEEN 20001 AND 20500;
         DELETE FROM ${table} WHERE id BETWEEN 22001 AND 22400;
         UPDATE ${table} SET tenant = 5 WHERE id BETWEEN 21001 AND 21100;
         UPDATE ${table} SET tenant = 7 WHERE id BETWEEN 10001 AND 10050;
         INSERT INTO ${small} VALUES (1, 'same transaction');
         COMMIT;
         INSERT INTO ${table} VALUES (-1, 7, 'marker', 0)`
      );
      await wanted.until(() => wanted.rows.has(`"public"."${table}"/"-1"`), "the row written after the large transaction");
      await all.until(() => all.rows.size === 1, "the small table's row");

      assert.deepEqual(wanted.ids(), await expectedIds(table, "tenant = 7"));
      assert.equal(wanted.mustRefetch, 0);
      assert.equal(all.mustRefetch, 0);

      // The server did spill, and did let the unread rows go.
      const applied = intakeReports(reportsFrom).filter((r) => r.msg === "large transaction applied");
      assert.equal(applied.length, 1, JSON.stringify(intakeReports(reportsFrom)));
      const stats = applied[0]!;
      assert.ok((stats.shapeChangesSpilled as number) > 3000, JSON.stringify(stats));
      assert.ok((stats.dropped as number) >= 3900, JSON.stringify(stats));
      assert.equal(stats.shapesLost, 0);

      // What the client saw of the large transaction: one transaction, one
      // position after the other, and a single final message.
      const ops = wanted.messages.slice(before).filter((m) => m.headers.operation);
      const marker = ops[ops.length - 1]!;
      assert.equal(marker.value?.val, "marker");
      const big = ops.slice(0, -1);
      assert.ok(big.length > 3500, `${big.length} messages`);
      const lsns = new Set(big.map((m) => m.headers.lsn));
      assert.equal(lsns.size, 1, `the transaction's messages carry ${lsns.size} different LSNs`);
      const positions = big.map((m) => m.headers.op_position!);
      for (let i = 1; i < positions.length; i++) {
        assert.ok(positions[i]! > positions[i - 1]!, `op_position goes back at ${i}: ${positions[i - 1]} then ${positions[i]}`);
      }
      const lastFlags = big.filter((m) => m.headers.last === true);
      assert.equal(lastFlags.length, 1, "exactly one message ends the transaction");
      assert.equal(big[big.length - 1]!.headers.last, true, "and it is the final one");
      assert.deepEqual(readdirSync(dir).filter((n) => n.endsWith(".spill")), [], "the spill file is gone");

      // Restart on the same store: the client carries on from where it was.
      await stop(server);
      await admin.query(`INSERT INTO ${table} VALUES (-2, 7, 'while down', 0)`);
      server = await start("spill", {});
      await wanted.until(() => wanted.rows.has(`"public"."${table}"/"-2"`), "the row written while the server was down");
      assert.equal(wanted.mustRefetch, 0, "no 409 after the restart");
      assert.deepEqual(wanted.ids(), await expectedIds(table, "tenant = 7"));

      // A new client reads the same rows from the stored log.
      const fresh = new Follower(base, `table=${table}&where=${encodeURIComponent("tenant = 7")}`);
      await fresh.sync();
      assert.deepEqual(fresh.ids(), wanted.ids());
    } finally {
      await stop(server).catch(() => {});
      await dropReplication("spill");
      await admin.query(`DROP TABLE IF EXISTS ${table}; DROP TABLE IF EXISTS ${small}`).catch(() => {});
    }
  });

  it("with spilling off, drops only the shape that wanted the rows, and that shape loads again", async () => {
    const table = `bigtx_lost_${tag}`;
    await admin.query(
      `CREATE TABLE ${table} (id INT PRIMARY KEY, tenant INT NOT NULL, val TEXT, n INT NOT NULL);
       INSERT INTO ${table} SELECT g, g % 10, 'seed', g FROM generate_series(1, 200) g`
    );
    const server = await start("lost", { maxTxSpillMb: 0 });
    const base = () => server.url.replace(/\/$/, "");
    try {
      const wanted = new Follower(base, `table=${table}&where=${encodeURIComponent("tenant = 7")}`);
      const bystander = new Follower(base, `table=${table}&where=${encodeURIComponent("tenant = 3")}`);
      await wanted.sync();
      await bystander.sync();
      const oldHandle = wanted.handle;
      const reportsFrom = errorLines.length;

      await admin.query(
        // The bystander's row comes first, while there is still room for it. (A row
        // it wants after memory has run out would cost it its shape as well.)
        `BEGIN;
         INSERT INTO ${table} VALUES (30001, 3, 'bystander row', 1);
         INSERT INTO ${table} SELECT g, 7, repeat('w', 120), g FROM generate_series(20001, 23000) g;
         COMMIT;
         INSERT INTO ${table} VALUES (-1, 7, 'marker', 0), (-2, 3, 'marker', 0)`
      );
      await bystander.until(() => bystander.rows.has(`"public"."${table}"/"-2"`), "the bystander's marker");
      assert.equal(bystander.mustRefetch, 0, "a shape that did not want the lost rows is untouched");
      assert.deepEqual(bystander.ids(), await expectedIds(table, "tenant = 3"));

      await wanted.until(() => wanted.rows.has(`"public"."${table}"/"-1"`), "the dropped shape to load again");
      assert.equal(wanted.mustRefetch, 1, "the shape that wanted the rows is dropped once");
      assert.notEqual(wanted.handle, oldHandle);
      assert.deepEqual(wanted.ids(), await expectedIds(table, "tenant = 7"));

      const reports = intakeReports(reportsFrom);
      assert.ok(reports.some((r) => String(r.msg).includes("could not be kept")), JSON.stringify(reports));
      const health = await fetch(`${base()}/v1/health`);
      assert.equal(health.status, 200);
    } finally {
      await stop(server).catch(() => {});
      await dropReplication("lost");
      await admin.query(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
    }
  });
});
