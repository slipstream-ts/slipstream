/**
 * End-to-end: the database is put back to an earlier state, crashes, or is replaced by
 * a promoted replica, and the server must tell (issue #139).
 *
 * The shared test database cannot be stopped or restored, so this file starts a
 * Postgres of its own with the local `initdb`/`pg_ctl` (as the `postgres` user when the
 * tests run as root). It is skipped where those binaries are missing.
 *
 * Covered here (the restore noticed at reconnect, with the server running or stopped,
 * is in PR #75's test/security/postgres-operations.security.ts):
 * - a restore the server only sees after the database wrote past its old position,
 *   with new commits on a synced table and with WAL only from unsynced tables;
 * - a crash that leaves the slot behind the last applied commit: the replay check
 *   passes and nothing is dropped (no false alarm);
 * - a promoted replica: the timeline switch point read from the real history file.
 */
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, readdirSync, rmSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { startServer, type RunningSlipstreamServer } from "../src/http/server.ts";
import {
  checkDatabaseHistory,
  identifySystem,
  readTimelineSwitchPoint,
} from "../src/pg/database-history.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { parseLsn } from "../src/offset.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function binDir(): string | undefined {
  const base = "/usr/lib/postgresql";
  for (const dir of (process.env.PATH ?? "").split(path.delimiter)) {
    if (dir && existsSync(path.join(dir, "initdb")) && existsSync(path.join(dir, "pg_ctl"))) return dir;
  }
  if (!existsSync(base)) return undefined;
  const v = readdirSync(base)
    .filter((d) => existsSync(path.join(base, d, "bin", "initdb")))
    .sort((a, b) => Number(b) - Number(a))[0];
  return v ? path.join(base, v, "bin") : undefined;
}

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const s = net.createServer();
    s.once("error", reject);
    s.listen(0, "127.0.0.1", () => {
      const { port } = s.address() as net.AddressInfo;
      s.close(() => resolve(port));
    });
  });
}

/** One Postgres cluster in a temp directory, driven with pg_ctl. */
class Cluster {
  readonly url: string;
  readonly port: number;
  readonly data: string;
  private readonly root: string;
  private readonly bin: string;

  constructor(root: string, name: string, port: number, bin: string) {
    this.root = root;
    this.bin = bin;
    this.port = port;
    this.data = path.join(root, name);
    this.url = `postgresql://postgres:password@127.0.0.1:${port}/electric`;
  }

  sh(cmd: string): string {
    const argv = process.getuid?.() === 0 ? ["runuser", "-u", "postgres", "--", "sh", "-c", cmd] : ["sh", "-c", cmd];
    return execFileSync(argv[0]!, argv.slice(1), { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"], timeout: 120_000 });
  }

  init(): void {
    this.sh(`${this.bin}/initdb -D ${this.data} -A trust -U postgres --no-sync >/dev/null`);
    this.sh(`printf 'host all all all trust\\nhost replication all all trust\\n' >> ${this.data}/pg_hba.conf`);
  }

  start(): void {
    const opts = [
      `-p ${this.port}`,
      "-c listen_addresses=127.0.0.1",
      "-c wal_level=logical",
      `-c unix_socket_directories=${this.root}`,
      "-c fsync=off",
    ].join(" ");
    this.sh(`${this.bin}/pg_ctl -D ${this.data} -o "${opts}" -l ${this.data}.log -w -t 60 start >/dev/null`);
  }

  stop(mode: "fast" | "immediate" = "fast"): void {
    this.sh(`${this.bin}/pg_ctl -D ${this.data} -m ${mode} -w -t 60 stop >/dev/null`);
  }

  async connect(replication = false): Promise<PostgresWireClient> {
    let last: unknown;
    for (let i = 0; i < 150; i++) {
      const c = PostgresWireClient.fromUrl(this.url, replication);
      try {
        await c.connect();
        return c;
      } catch (err) {
        last = err;
        await c.close().catch(() => {});
        await sleep(100);
      }
    }
    throw new Error(`own Postgres not reachable: ${String(last)}`);
  }
}

let BIN = binDir();
let ROOT = "";
if (BIN) {
  try {
    ROOT = mkdtempSync(path.join(os.tmpdir(), "dbrestore-"));
    // Postgres refuses to run as root: run it as the `postgres` user then.
    if (process.getuid?.() === 0) execFileSync("chown", ["postgres", ROOT], { stdio: "ignore" });
  } catch {
    BIN = undefined;
  }
}

async function rows(c: PostgresWireClient, sql: string): Promise<Array<Record<string, string | null>>> {
  const res = await c.query(sql);
  return res[res.length - 1]?.rows ?? [];
}

/** Server log lines written with console.error while `fn` runs. */
const logLines: string[] = [];
const origError = console.error;
console.error = (...args: unknown[]) => {
  logLines.push(args.map(String).join(" "));
};

describe("the database's history changes under the server", { skip: BIN ? false : "no local initdb/pg_ctl to start a Postgres of its own" }, () => {
  let primary: Cluster;
  let admin: PostgresWireClient;

  before(async () => {
    primary = new Cluster(ROOT, "primary", await freePort(), BIN!);
    primary.init();
    primary.start();
    primary.sh(`${BIN}/createdb -h ${ROOT} -p ${primary.port} -U postgres electric`);
    admin = await primary.connect();
  });

  after(async () => {
    console.error = origError;
    await admin?.close().catch(() => {});
    for (const c of ["primary", "standby"]) {
      try {
        execFileSync("runuser", ["-u", "postgres", "--", BIN + "/pg_ctl", "-D", path.join(ROOT, c), "-m", "immediate", "stop"], { stdio: "ignore" });
      } catch {
        // not running
      }
    }
    rmSync(ROOT, { recursive: true, force: true });
  });

  async function reconnectAdmin(): Promise<void> {
    await admin.close().catch(() => {});
    admin = await primary.connect();
  }

  /** A synced table, a table nobody syncs, and a server on a SQLite file. */
  async function setup(name: string) {
    const table = `t_${name}`;
    const other = `u_${name}`;
    await admin.query(`CREATE TABLE ${table} (id int PRIMARY KEY, n int NOT NULL);
      CREATE TABLE ${other} (id serial PRIMARY KEY, pad text);
      INSERT INTO ${table} SELECT g, g FROM generate_series(1, 20) g`);
    const sqlitePath = path.join(ROOT, `${name}.sqlite`);
    const start = (schemaCheckIntervalMs?: number) =>
      startServer({
        schemaCheckIntervalMs,
        port: 0,
        hostname: "127.0.0.1",
        databaseUrl: primary.url,
        sqlitePath,
        slotName: `slot_${name}`,
        publicationName: `pub_${name}`,
        livePollTimeoutMs: 300,
      });
    return { table, other, sqlitePath, start };
  }

  async function waitHealthy(server: RunningSlipstreamServer): Promise<void> {
    const deadline = Date.now() + 20_000;
    while (Date.now() < deadline) {
      const res = await fetch(`${server.url.replace(/\/$/, "")}/v1/health`).catch(() => null);
      await res?.arrayBuffer();
      if (res?.ok) return;
      await sleep(50);
    }
    throw new Error("server never became healthy");
  }

  /** Reads a shape from the start; returns its handle, offset and id -> n. */
  async function readAll(server: RunningSlipstreamServer, table: string, where?: string) {
    const base = server.url.replace(/\/$/, "");
    const filter = where ? `&where=${encodeURIComponent(where)}` : "";
    let offset = "-1";
    let handle = "";
    const got = new Map<string, string>();
    for (;;) {
      const res = await fetch(`${base}/v1/shape?table=${table}${filter}&offset=${offset}${handle ? `&handle=${handle}` : ""}`);
      assert.equal(res.status, 200, await res.clone().text());
      for (const m of (await res.json()) as Array<{ value?: { id: string; n: string }; headers: { operation?: string } }>) {
        if (m.headers.operation === "delete") got.delete(String(m.value!.id));
        else if (m.value) got.set(String(m.value.id), String(m.value.n ?? got.get(String(m.value.id))));
      }
      handle = res.headers.get("electric-handle")!;
      offset = res.headers.get("electric-offset")!;
      if (res.headers.get("electric-up-to-date") !== null) return { handle, offset, got };
    }
  }

  /** Follows a shape from (handle, offset) until `until` holds; returns the final status. */
  async function follow(
    server: RunningSlipstreamServer,
    table: string,
    start: { handle: string; offset: string; got: Map<string, string> },
    until: (got: Map<string, string>) => boolean,
    ms = 15_000,
    where?: string
  ): Promise<{ status: number; got: Map<string, string> }> {
    const base = server.url.replace(/\/$/, "");
    const filter = where ? `&where=${encodeURIComponent(where)}` : "";
    let { offset } = start;
    const got = new Map(start.got);
    const deadline = Date.now() + ms;
    while (Date.now() < deadline) {
      const res = await fetch(`${base}/v1/shape?table=${table}${filter}&handle=${start.handle}&offset=${offset}&live=true`);
      if (res.status !== 200) {
        await res.arrayBuffer();
        return { status: res.status, got };
      }
      for (const m of (await res.json()) as Array<{ value?: { id: string; n: string }; headers: { operation?: string } }>) {
        if (m.headers.operation === "delete") got.delete(String(m.value!.id));
        else if (m.value) got.set(String(m.value.id), String(m.value.n ?? got.get(String(m.value.id))));
      }
      offset = res.headers.get("electric-offset") ?? offset;
      if (until(got)) return { status: 200, got };
    }
    return { status: 200, got };
  }

  async function truth(table: string): Promise<Map<string, string>> {
    return new Map((await rows(admin, `SELECT id::text, n::text FROM ${table}`)).map((r) => [r.id!, r.n!]));
  }

  function historyResets(): string[] {
    return logLines.filter((l) => l.includes("no longer has the history"));
  }

  async function restoredLate(name: string, writeAfterRestore: (table: string, other: string) => Promise<void>) {
    const s = await setup(name);
    let server = await s.start();
    try {
      await waitHealthy(server);
      const first = await readAll(server, s.table);
      // A cold copy: what a backup or volume snapshot holds. (The server is stopped
      // meanwhile: with it attached a fast shutdown waits a minute, issue #100.)
      await server.stop();
      primary.stop();
      primary.sh(`cp -a ${primary.data} ${primary.data}.copy`);
      primary.start();
      await reconnectAdmin();
      server = await s.start();
      await waitHealthy(server);
      // Changes the server applies and that the restore takes away.
      await admin.query(`INSERT INTO ${s.table} SELECT g, g FROM generate_series(21, 40) g;
        UPDATE ${s.table} SET n = -n WHERE id <= 5; DELETE FROM ${s.table} WHERE id BETWEEN 6 AND 10`);
      const before = await follow(server, s.table, first, (g) => g.size === 35 && g.get("1") === "-1");
      assert.equal(before.status, 200);
      assert.equal(before.got.size, 35);
      await server.stop();
      const stored = new SqliteShapeLogStore(s.sqlitePath);
      const storedLsn = stored.getLastAppliedLsn();
      stored.close();

      // Restore, then the database writes past the server's position before it is back.
      primary.stop();
      primary.sh(`rm -rf ${primary.data} && mv ${primary.data}.copy ${primary.data}`);
      primary.start();
      await reconnectAdmin();
      await writeAfterRestore(s.table, s.other);
      const xlog = parseLsn((await rows(admin, "SELECT pg_current_wal_lsn()::text AS l"))[0]!.l!);
      assert.ok(xlog > storedLsn, "the restored database must have written past the old position");

      const resetsBefore = historyResets().length;
      server = await s.start();
      await waitHealthy(server);
      const old = await follow(server, s.table, { ...first, got: before.got }, () => false, 3_000);
      assert.equal(old.status, 409, "a follower must be told to refetch");
      assert.equal(historyResets().length, resetsBefore + 1, "the reset must be logged once");
      assert.match(historyResets().at(-1)!, /history changed/);
      const fresh = await readAll(server, s.table);
      assert.deepEqual(fresh.got, await truth(s.table));
      // Replication works on the new slot.
      await admin.query(`INSERT INTO ${s.table} VALUES (1000, 1000)`);
      const after = await follow(server, s.table, fresh, (g) => g.has("1000"));
      assert.deepEqual(after.got, await truth(s.table));
    } finally {
      await server.stop().catch(() => {});
    }
  }

  it("notices a restore after the database wrote past the old position on a synced table", async () => {
    await restoredLate("late_synced", async (table, other) => {
      await admin.query(`INSERT INTO ${other} (pad) SELECT repeat('x', 500) FROM generate_series(1, 2000)`);
      await admin.query(`INSERT INTO ${table} VALUES (500, 500); UPDATE ${table} SET n = 7 WHERE id = 7`);
    });
  });

  it("notices a restore after the database wrote past the old position only on other tables", async () => {
    await restoredLate("late_unsynced", async (_table, other) => {
      await admin.query(`INSERT INTO ${other} (pad) SELECT repeat('x', 500) FROM generate_series(1, 2000)`);
    });
  });

  it("keeps every shape after a crash that set the slot back behind the last applied commit", async () => {
    const s = await setup("crash");
    let server = await s.start();
    try {
      await waitHealthy(server);
      const first = await readAll(server, s.table);
      await admin.query("CHECKPOINT");
      // Many small commits; Postgres keeps the slot's newest confirmed position in
      // memory and writes it out only now and then, so a crash sets it back.
      for (let i = 0; i < 30; i++) {
        await admin.query(`UPDATE ${s.table} SET n = ${i} WHERE id = 1`);
      }
      await admin.query(`INSERT INTO ${s.table} VALUES (21, 21); UPDATE ${s.table} SET n = 0 WHERE id = 1`);
      const seen = await follow(server, s.table, first, (g) => g.has("21") && g.get("1") === "0");
      assert.equal(seen.got.size, 21);
      await sleep(300);
      primary.stop("immediate");
      await server.stop();
      const stored = new SqliteShapeLogStore(s.sqlitePath);
      const lastCommit = stored.getLastAppliedCommit();
      stored.close();
      assert.ok(lastCommit, "the last applied commit is saved");

      primary.start();
      await reconnectAdmin();
      const slot = await rows(admin, `SELECT confirmed_flush_lsn::text AS c FROM pg_replication_slots WHERE slot_name = 'slot_crash'`);
      assert.ok(
        parseLsn(slot[0]!.c!) < lastCommit.lsn,
        `the crash must leave the slot (${slot[0]!.c}) behind the last commit, so the replay check runs`
      );

      const resetsBefore = historyResets().length;
      const linesBefore = logLines.length;
      server = await s.start();
      await waitHealthy(server);
      await admin.query(`INSERT INTO ${s.table} VALUES (22, 22)`);
      const resumed = await follow(server, s.table, { ...first, got: seen.got }, (g) => g.has("22"));
      assert.equal(resumed.status, 200, "the follower keeps its shape");
      assert.deepEqual(resumed.got, await truth(s.table));
      assert.equal(historyResets().length, resetsBefore, "no reset after a plain crash");
      assert.ok(!logLines.slice(linesBefore).some((l) => l.includes("not the history the server applied")));
    } finally {
      await server.stop().catch(() => {});
    }
  });

  it("keeps a shape made after an ALTER TABLE when a crash replays an older commit", async () => {
    const s = await setup("crash_alter");
    let server = await s.start();
    try {
      await waitHealthy(server);
      const first = await readAll(server, s.table);
      await admin.query("CHECKPOINT");
      for (let i = 0; i < 30; i++) {
        await admin.query(`UPDATE ${s.table} SET n = ${i} WHERE id = 1`);
      }
      const seen = await follow(server, s.table, first, (g) => g.get("1") === "29");
      assert.equal(seen.status, 200);
      // The table changes after the last applied commit; a shape is made on the new form.
      await admin.query(`ALTER TABLE ${s.table} ADD COLUMN extra int`);
      const where = "id > 0";
      const later = await readAll(server, s.table, where);
      assert.equal(later.got.size, 20);
      await sleep(300);
      primary.stop("immediate");
      await server.stop();
      const stored = new SqliteShapeLogStore(s.sqlitePath);
      const lastCommit = stored.getLastAppliedCommit();
      stored.close();
      assert.ok(lastCommit, "the last applied commit is saved");

      primary.start();
      await reconnectAdmin();
      const slot = await rows(admin, `SELECT confirmed_flush_lsn::text AS c FROM pg_replication_slots WHERE slot_name = 'slot_crash_alter'`);
      assert.ok(
        parseLsn(slot[0]!.c!) < lastCommit.lsn,
        `the crash must leave the slot (${slot[0]!.c}) behind the last commit, so the replay check runs`
      );

      // The replayed commit carries the table's old form; the later shape must survive it.
      server = await s.start();
      await waitHealthy(server);
      await admin.query(`INSERT INTO ${s.table} VALUES (22, 22, 1)`);
      const resumed = await follow(server, s.table, later, (g) => g.has("22"), 15_000, where);
      assert.equal(resumed.status, 200, "the shape made on the new form keeps its handle");
      assert.deepEqual(resumed.got, await truth(s.table));
    } finally {
      await server.stop().catch(() => {});
    }
  });

  it("tells a column dropped and added back from its old self when a crash replays an older commit", { timeout: 30_000 }, async () => {
    const s = await setup("crash_readd");
    // No periodic check before the crash: it would drop the first shape early.
    let server = await s.start(600_000);
    try {
      await waitHealthy(server);
      const first = await readAll(server, s.table);
      await admin.query("CHECKPOINT");
      for (let i = 0; i < 30; i++) {
        await admin.query(`UPDATE ${s.table} SET n = ${i} WHERE id = 1`);
      }
      const seen = await follow(server, s.table, first, (g) => g.get("1") === "29");
      assert.equal(seen.status, 200);
      // Same names and types before and after: only the column's number differs.
      await admin.query(`ALTER TABLE ${s.table} DROP COLUMN n; ALTER TABLE ${s.table} ADD COLUMN n int NOT NULL DEFAULT 7`);
      const where = "id > 0";
      const later = await readAll(server, s.table, where);
      assert.equal(later.got.get("1"), "7");
      await sleep(300);
      primary.stop("immediate");
      await server.stop();
      const stored = new SqliteShapeLogStore(s.sqlitePath);
      const lastCommit = stored.getLastAppliedCommit();
      const numbers = stored.listHandles().map(
        (h) => stored.getShapeMeta(h)!.relation?.columns.find((c) => c.name === "n")?.attnum
      );
      stored.close();
      assert.deepEqual(numbers.sort(), [2, 3], "each shape is stored with the number of the column it read");
      assert.ok(lastCommit, "the last applied commit is saved");

      primary.start();
      await reconnectAdmin();
      const slot = await rows(admin, `SELECT confirmed_flush_lsn::text AS c FROM pg_replication_slots WHERE slot_name = 'slot_crash_readd'`);
      assert.ok(parseLsn(slot[0]!.c!) < lastCommit.lsn, "the crash must leave the slot behind the last commit, so it replays");

      server = await s.start();
      await waitHealthy(server);
      await admin.query(`INSERT INTO ${s.table} VALUES (22, 22)`);
      assert.equal((await follow(server, s.table, first, () => false, 1)).status, 409, "the shape with the old values is dropped");
      const resumed = await follow(server, s.table, later, (g) => g.has("22"), 15_000, where);
      assert.equal(resumed.status, 200, "the shape made on the new column keeps its handle");
      assert.deepEqual(resumed.got, await truth(s.table));
      // Outlast a periodic check: the replayed relation messages carry no numbers.
      await sleep(6_000);
      assert.equal((await follow(server, s.table, later, (g) => g.has("22"), 15_000, where)).status, 200);
    } finally {
      await server.stop().catch(() => {});
    }
  });

  it("reads where a promoted replica's timeline left the old one", async () => {
    const standby = new Cluster(ROOT, "standby", await freePort(), BIN!);
    standby.sh(`${BIN}/pg_basebackup -h 127.0.0.1 -p ${primary.port} -U postgres -D ${standby.data} -R -X stream`);
    standby.start();
    await admin.query(`CREATE TABLE tl (id int); INSERT INTO tl VALUES (1)`);
    const caughtUp = parseLsn((await rows(admin, "SELECT pg_current_wal_lsn()::text AS l"))[0]!.l!);
    const sb = await standby.connect();
    for (let i = 0; i < 200; i++) {
      const r = await rows(sb, "SELECT pg_last_wal_replay_lsn()::text AS l");
      if (r[0]?.l && parseLsn(r[0].l) >= caughtUp) break;
      await sleep(50);
    }
    await sb.close();
    standby.stop();
    // Commits the replica never gets.
    await admin.query(`INSERT INTO tl SELECT g FROM generate_series(1, 1000) g`);
    const primaryRepl = await primary.connect(true);
    const primaryId = (await identifySystem(primaryRepl))!;
    await primaryRepl.close();
    primary.stop();
    try {
      standby.start();
      standby.sh(`${BIN}/pg_ctl -D ${standby.data} -w promote >/dev/null`);
      const w = await standby.connect();
      // Push the promoted replica's log past the primary's, so only the timeline tells.
      await w.query(`CREATE TABLE pad (b text); INSERT INTO pad SELECT repeat('y', 500) FROM generate_series(1, 4000)`);
      await w.close();
      const repl = await standby.connect(true);
      const id = (await identifySystem(repl))!;
      assert.equal(id.systemId, primaryId.systemId);
      assert.equal(id.timeline, primaryId.timeline + 1);
      assert.ok(id.xlogPos > primaryId.xlogPos);
      const switchPoint = await readTimelineSwitchPoint(repl, id.timeline, primaryId.timeline);
      assert.ok(switchPoint !== null && switchPoint >= caughtUp && switchPoint < primaryId.xlogPos);
      const check = (storedLsn: bigint) =>
        checkDatabaseHistory({
          current: id,
          stored: { systemId: primaryId.systemId, timeline: primaryId.timeline },
          storedLsn,
          readSwitchPoint: (tli) => readTimelineSwitchPoint(repl, id.timeline, tli),
        });
      assert.equal((await check(caughtUp)).kind, "same", "everything applied is in the replica's history");
      assert.equal((await check(primaryId.xlogPos)).kind, "changed", "commits the replica missed");
      await repl.close();
    } finally {
      standby.stop();
      primary.start();
      await reconnectAdmin();
    }
  });
});
