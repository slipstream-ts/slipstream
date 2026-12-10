/**
 * The server's own storage misbehaves.
 *
 * Everything the server keeps on disk can be rebuilt from Postgres, and the replication
 * slot holds every change the server has not confirmed. So whatever happens to the
 * storage volume, two things must stay true: a client is never left with rows that
 * differ from Postgres without being told to start over, and a client that is told to
 * wait can tell that waiting is what is asked of it.
 *
 * Part one: the volume stops taking writes while the server runs, in two ways. It fills
 * up (a small tmpfs, which needs the right to mount: skipped otherwise), or writes fail
 * with an I/O error (a file size limit on the server process, which works anywhere on
 * Linux). Transactions keep arriving from Postgres, then the volume is given room again.
 * While it lasts a request may be answered late or with a status that makes clients
 * retry, never with a client error: the reference client stops for good on a 400. When
 * room returns, every client must arrive at what Postgres holds, without a restart and
 * after one.
 *
 * Part two: the storage is not what the server left behind when it starts again. An
 * older copy was restored (a volume snapshot), the directory is empty (a new volume),
 * the machine lost power and the unsynced tail of the write-ahead file with it, or a
 * file is damaged. In the first three the server holds less than the replication slot
 * says it confirmed, which it has to notice. A damaged file is the one case where the
 * server may not be able to carry on with what it has, and the storage being a copy of
 * Postgres, the expectation here is that it starts over from Postgres by itself.
 */

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import {
  SERVER_RUNTIME,
  StartupFailure,
  StartupTimeout,
  TargetServer,
  knownGap,
  openAdmin,
  request,
  rowsOf,
  sleep,
  uniqueTag,
} from "./harness.ts";
import { ShapeMirror, canonicalRow } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

const CLIENT_ERROR_GAP = "a storage write failure is answered as a client error (#130)";
// Whether a commit is lost depends on which write fails first. If the shapes cannot store
// it, nothing is applied and the whole commit comes again; if the shapes can and the live
// queries cannot, the live queries never see it again. The file size limit loses commits on
// every run; the full volume on some, so its cases may pass before the fix.
const LOST_COMMIT_GAP = "live queries lose the commits that failed to be stored (#95)";
const DAMAGE_GAP = "a damaged storage file is not rebuilt from Postgres (#131)";

const ENV = { ELECTRIC_INSECURE: "true" };

interface Client {
  label: string;
  route?: "/v1/query";
  live: boolean;
  params: (t: string) => Record<string, string>;
  truth: (t: string) => string;
}

const CLIENTS: Client[] = [
  { label: "a shape", live: false, params: (t) => ({ table: t }), truth: (t) => `SELECT * FROM "${t}"` },
  {
    label: "a filtered shape with a column list",
    live: false,
    params: (t) => ({ table: t, where: "grp = 1", columns: "id,grp" }),
    truth: (t) => `SELECT id, grp FROM "${t}" WHERE grp = 1`,
  },
  {
    label: "a live query that returns rows",
    route: "/v1/query",
    live: true,
    params: (t) => ({ sql: `SELECT id, grp FROM "${t}" WHERE grp = 1` }),
    truth: (t) => `SELECT id, grp FROM "${t}" WHERE grp = 1`,
  },
  {
    label: "a live query that counts",
    route: "/v1/query",
    live: true,
    params: (t) => ({ sql: `SELECT count(*) AS n, sum(id) AS total FROM "${t}"` }),
    truth: (t) => `SELECT count(*) AS n, sum(id) AS total FROM "${t}"`,
  },
];

/** What a client holds compared with Postgres: undefined when equal. One at a time: they share a connection. */
async function difference(admin: PostgresWireClient, mirror: ShapeMirror, truth: string): Promise<string | undefined> {
  try {
    await mirror.catchUp();
  } catch (err) {
    return `no answer: ${String(err).slice(0, 120)}`;
  }
  if (mirror.refused) return `refused: ${mirror.refused.slice(0, 160)}`;
  const want = (await rowsOf(admin, truth)).map(canonicalRow);
  const got = [...mirror.rows.values()].map(canonicalRow);
  const wanted = new Set(want);
  const held = new Set(got);
  const missing = want.filter((row) => !held.has(row));
  const extra = got.filter((row) => !wanted.has(row));
  if (missing.length === 0 && extra.length === 0 && want.length === got.length) return undefined;
  return `Postgres has ${want.length} rows, the client ${got.length}; ${missing.length} missing, ${extra.length} that Postgres does not have`;
}

/** The status the last `catchUp()` ended with. */
function statusOf(mirror: ShapeMirror): number {
  return mirror.refused ? Number.parseInt(mirror.refused, 10) : 200;
}

/** An answer a client keeps trying after: served, or a status the reference client retries. */
function clientKeepsTrying(status: number): boolean {
  return status === 200 || status >= 500 || status === 429 || status === 408 || status === 425;
}

/** Waits until the server has confirmed everything written so far, then a moment for clients. */
async function applied(admin: PostgresWireClient, server: TargetServer): Promise<boolean> {
  const [{ lsn }] = (await rowsOf(admin, "SELECT pg_current_wal_lsn()::text AS lsn")) as [{ lsn: string }];
  for (let i = 0; i < 200; i++) {
    const [row] = await rowsOf(
      admin,
      `SELECT (confirmed_flush_lsn >= '${lsn}'::pg_lsn)::text AS ok FROM pg_replication_slots WHERE slot_name = '${server.slotName}'`
    );
    if (row?.ok === "true") {
      await sleep(300);
      return true;
    }
    await sleep(50);
  }
  return false;
}

function filesIn(dir: string): Array<{ name: string; full: string; size: number }> {
  const out: Array<{ name: string; full: string; size: number }> = [];
  for (const name of fs.readdirSync(dir, { recursive: true }) as string[]) {
    const full = path.join(dir, name);
    const stat = fs.statSync(full);
    if (stat.isFile()) out.push({ name, full, size: stat.size });
  }
  return out;
}

function sh(command: string): { ok: boolean; out: string } {
  const res = spawnSync("sh", ["-c", command], { encoding: "utf8" });
  return { ok: res.status === 0, out: `${res.stdout ?? ""}${res.stderr ?? ""}`.trim() };
}

// ---------------------------------------------------------------------------
// Part one: the volume stops taking writes while the server runs.
// ---------------------------------------------------------------------------

interface Outage {
  label: string;
  /** Why this way of breaking the volume cannot be used here, or false. */
  unusable: string | false;
  /** What the server's log says when a write fails this way. */
  logged: RegExp;
  /** A directory for the server's storage, when the outage needs its own volume. */
  prepare(): string | undefined;
  /** Arms the outage for a running server. It takes effect as transactions arrive. */
  arm(server: TargetServer): void;
  /** Gives the volume room again. */
  lift(server: TargetServer): void;
  release(): void;
  /** Whether a server started during the outage meets it too. */
  outlivesTheProcess: boolean;
}

const MOUNT_POINT = path.join(os.tmpdir(), `electric-sec-vol-${process.pid}`);
let mountPrefix = "";

function mountUnusable(): string | false {
  if (process.platform !== "linux") return "needs Linux (a tmpfs with a size limit)";
  if (process.env.SECURITY_NO_MOUNT === "1") return "SECURITY_NO_MOUNT=1";
  const probe = path.join(os.tmpdir(), `electric-sec-volprobe-${process.pid}`);
  fs.mkdirSync(probe, { recursive: true });
  try {
    for (const prefix of ["", "sudo -n "]) {
      if (sh(`${prefix}mount -t tmpfs -o size=1m,uid=${process.getuid?.() ?? 0},mode=700 tmpfs ${probe}`).ok) {
        sh(`${prefix}umount ${probe}`);
        mountPrefix = prefix;
        return false;
      }
    }
    return "this account may not mount a tmpfs";
  } finally {
    fs.rmSync(probe, { recursive: true, force: true });
  }
}

function sizeLimitUnusable(): string | false {
  if (process.platform !== "linux") return "needs Linux (prlimit)";
  // Node ignores SIGXFSZ, so a write past the limit fails with an error. Other runtimes may be killed by it.
  if (SERVER_RUNTIME !== "node") return "the file size limit is only known to be survivable under Node";
  if (!sh("prlimit --version").ok) return "prlimit is not installed";
  return false;
}

const OUTAGES: Outage[] = [
  {
    label: "the volume fills up",
    unusable: pgAvailable ? mountUnusable() : "no Postgres",
    logged: /database or disk is full/i,
    prepare() {
      fs.mkdirSync(MOUNT_POINT, { recursive: true });
      const mounted = sh(
        `${mountPrefix}mount -t tmpfs -o size=24m,uid=${process.getuid?.() ?? 0},mode=700 tmpfs ${MOUNT_POINT}`
      );
      assert.ok(mounted.ok, `could not mount the small volume: ${mounted.out}`);
      return path.join(MOUNT_POINT, "data");
    },
    arm() {
      // Nothing to do: 24 MB is enough for the first sync and too little for what follows.
    },
    lift() {
      const grown = sh(`${mountPrefix}mount -o remount,size=512m ${MOUNT_POINT}`);
      assert.ok(grown.ok, `could not grow the volume: ${grown.out}`);
    },
    release() {
      sh(`${mountPrefix}umount ${MOUNT_POINT}`);
      fs.rmSync(MOUNT_POINT, { recursive: true, force: true });
    },
    outlivesTheProcess: true,
  },
  {
    label: "writes fail with an I/O error",
    unusable: pgAvailable ? sizeLimitUnusable() : "no Postgres",
    logged: /disk I\/O error|database or disk is full/i,
    prepare() {
      return undefined;
    },
    arm(server) {
      // No file may grow more than 1.5 MB past the largest one: the limit is met in the
      // middle of the transactions that follow, as on a volume that runs out.
      const largest = Math.max(0, ...filesIn(server.storageDir).map((f) => f.size));
      const limited = sh(`prlimit --pid ${server.pid} --fsize=${largest + 1_500_000}:unlimited`);
      assert.ok(limited.ok, `could not limit the server's file size: ${limited.out}`);
    },
    lift(server) {
      const lifted = sh(`prlimit --pid ${server.pid} --fsize=unlimited:unlimited`);
      assert.ok(lifted.ok, `could not lift the limit: ${lifted.out}`);
    },
    release() {},
    outlivesTheProcess: false,
  },
];

for (const outage of OUTAGES) {
  describe(`storage failure while running: ${outage.label}`, { skip: !pgAvailable || outage.unusable }, () => {
    let admin: PostgresWireClient;
    let server: TargetServer | undefined;
    const table = `sf_${uniqueTag()}`;
    let nextId = 1000;

    let metTheOutage = false;
    let aliveDuring = false;
    const during: Record<string, number> = {};
    let healthDuring: number[] = [];
    let startedDuring: { outcome: "healthy" | "exited" | "hung"; logs: string } | undefined;
    const afterRoom: Record<string, { follower?: string; fresh?: string }> = {};
    const afterRestart: Record<string, { follower?: string; fresh?: string }> = {};
    let refusedShapeLater: string | undefined = "not checked";
    let healthAfter = 0;

    const burst = async (): Promise<void> => {
      await admin.query(
        `INSERT INTO "${table}" SELECT g, repeat(md5(g::text), 32), g % 3 FROM generate_series(${nextId}, ${nextId + 999}) g`
      );
      nextId += 1000;
    };

    before(async () => {
      admin = await openAdmin();
      await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, body text, grp int NOT NULL)`);
      await admin.query(
        `INSERT INTO "${table}" SELECT g, repeat(md5(g::text), 32), g % 3 FROM generate_series(1, 200) g`
      );
      server = await TargetServer.start({ env: ENV, storageDir: outage.prepare() });
      const port = (): number => server!.port;
      const followers = CLIENTS.map((c) => new ShapeMirror(port, c.params(table), c.route));
      for (const [i, mirror] of followers.entries()) {
        const first = await difference(admin, mirror, CLIENTS[i]!.truth(table));
        assert.equal(first, undefined, `${CLIENTS[i]!.label}: first sync: ${first}`);
      }

      // Transactions of about 1 MB each until the server says it could not store one, then two more.
      outage.arm(server);
      for (let round = 0; round < 30 && !metTheOutage; round++) {
        await burst();
        await sleep(400);
        metTheOutage = outage.logged.test(server.logs());
      }
      await burst();
      await burst();
      await sleep(500);

      aliveDuring = server.alive();
      if (aliveDuring) {
        for (const [i, mirror] of followers.entries()) {
          await mirror.catchUp().catch(() => {});
          during[`follower: ${CLIENTS[i]!.label}`] = statusOf(mirror);
        }
        for (const c of CLIENTS) {
          const fresh = new ShapeMirror(port, c.params(table), c.route);
          await fresh.catchUp().catch(() => {});
          during[`new client: ${c.label}`] = statusOf(fresh);
        }
        const unseen = await request(
          server.port,
          `/v1/shape?table=${table}&where=${encodeURIComponent("grp = 2")}&offset=-1`,
          { timeoutMs: 15_000 }
        );
        during["new shape definition"] = unseen.status;
        for (let i = 0; i < 5; i++) {
          healthDuring.push((await request(server.port, "/v1/health", { timeoutMs: 3_000 })).status);
          await sleep(100);
        }
      }

      if (outage.outlivesTheProcess && aliveDuring) {
        // A deploy or a crash loop while the volume is still full.
        await server.end("SIGTERM");
        try {
          server = await TargetServer.start({ env: ENV, resume: server, startTimeoutMs: 15_000 });
          startedDuring = { outcome: "healthy", logs: server.logs() };
        } catch (err) {
          if (err instanceof StartupFailure) startedDuring = { outcome: "exited", logs: err.logs };
          else if (err instanceof StartupTimeout) startedDuring = { outcome: "hung", logs: err.logs };
          else throw err;
        }
      }

      outage.lift(server);
      if (!server.alive()) server = await TargetServer.start({ env: ENV, resume: server });
      await admin.query(`UPDATE "${table}" SET grp = 1 WHERE id = 3`);

      // Room is back. Shapes get 20 seconds to arrive at what Postgres holds, live queries at
      // least 6: on main they never arrive, and the wait is the slowest part of this file.
      const deadline = Date.now() + 20_000;
      for (;;) {
        let allRight = true;
        let shapesRight = true;
        for (const [i, mirror] of followers.entries()) {
          const d = await difference(admin, mirror, CLIENTS[i]!.truth(table));
          (afterRoom[CLIENTS[i]!.label] ??= {}).follower = d;
          if (d) allRight = false;
          if (d && !CLIENTS[i]!.live) shapesRight = false;
        }
        if (allRight || Date.now() > deadline) break;
        if (shapesRight && Date.now() > deadline - 14_000) break;
        await sleep(500);
      }
      for (const c of CLIENTS) {
        const fresh = new ShapeMirror(port, c.params(table), c.route);
        (afterRoom[c.label] ??= {}).fresh = await difference(admin, fresh, c.truth(table));
      }
      refusedShapeLater = await difference(
        admin,
        new ShapeMirror(port, { table, where: "grp = 2" }),
        `SELECT * FROM "${table}" WHERE grp = 2`
      );

      await server.end("SIGTERM");
      server = await TargetServer.start({ env: ENV, resume: server });
      await admin.query(`UPDATE "${table}" SET grp = 1 WHERE id = 6`);
      await applied(admin, server);
      for (const [i, mirror] of followers.entries()) {
        (afterRestart[CLIENTS[i]!.label] ??= {}).follower = await difference(admin, mirror, CLIENTS[i]!.truth(table));
      }
      for (const c of CLIENTS) {
        const fresh = new ShapeMirror(port, c.params(table), c.route);
        (afterRestart[c.label] ??= {}).fresh = await difference(admin, fresh, c.truth(table));
      }
      healthAfter = (await request(server.port, "/v1/health", { timeoutMs: 3_000 })).status;
    });

    after(async () => {
      if (server?.alive()) await server.stop();
      else if (server) fs.rmSync(server.storageDir, { recursive: true, force: true });
      outage.release();
      await server?.dropReplicationObjects(admin).catch(() => {});
      await admin?.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
      await admin?.close();
    });

    it("the server met the failure and said so in its log", () => {
      assert.ok(metTheOutage, "no line about a failed write in the server's log after 30 transactions of 1 MB");
    });

    it("the server kept running", () => {
      assert.ok(aliveDuring, "the server process ended when a write failed");
    });

    describe("while it lasts, a request is served or answered so that the client tries again", () => {
      for (const who of ["follower", "new client"]) {
        for (const c of CLIENTS) {
          const key = `${who}: ${c.label}`;
          it(key, c.live ? {} : knownGap(CLIENT_ERROR_GAP), () => {
            const status = during[key];
            assert.ok(status !== undefined, "not asked: the server was gone");
            assert.ok(clientKeepsTrying(status), `answered ${status}, which the reference client treats as final`);
          });
        }
      }
      it("a shape definition the server has not seen before", knownGap(CLIENT_ERROR_GAP), () => {
        const status = during["new shape definition"];
        assert.ok(status !== undefined, "not asked: the server was gone");
        assert.ok(clientKeepsTrying(status), `answered ${status}, which the reference client treats as final`);
      });
    });

    it("the health check was answered while it lasted", () => {
      assert.ok(healthDuring.length > 0, "not asked: the server was gone");
      assert.ok(
        healthDuring.every((status) => status === 200 || status === 503),
        `health answered ${healthDuring.join(", ")}`
      );
    });

    it(
      "a server started while it lasts stops with the reason, or runs: it does not hang",
      { skip: !outage.outlivesTheProcess && "a new process does not meet this failure" },
      () => {
        assert.ok(startedDuring, "the server was gone before it could be restarted");
        assert.notEqual(startedDuring.outcome, "hung", `neither healthy nor ended after 15 s:\n${startedDuring.logs}`);
        if (startedDuring.outcome === "exited") {
          assert.match(startedDuring.logs, outage.logged, "the server ended without naming the full volume");
        }
      }
    );

    for (const [phase, results] of [
      ["once the volume has room again", afterRoom],
      ["after a restart", afterRestart],
    ] as const) {
      describe(`${phase}, clients hold what Postgres holds`, () => {
        for (const c of CLIENTS) {
          const options = c.live ? knownGap(LOST_COMMIT_GAP) : {};
          it(`${c.label}: a client that was following`, options, () => {
            assert.ok(results[c.label], "not reached");
            assert.equal(results[c.label]!.follower, undefined, results[c.label]!.follower);
          });
          it(`${c.label}: a new client`, options, () => {
            assert.ok(results[c.label], "not reached");
            assert.equal(results[c.label]!.fresh, undefined, results[c.label]!.fresh);
          });
        }
      });
    }

    it("the shape that was refused while it lasted can be had afterwards", () => {
      assert.equal(refusedShapeLater, undefined, refusedShapeLater);
    });

    it("the server is healthy at the end", () => {
      assert.equal(healthAfter, 200);
    });
  });
}

// ---------------------------------------------------------------------------
// Part two: the storage is not what the server left behind.
// ---------------------------------------------------------------------------

interface Tampering {
  label: string;
  /** How the server ends before its storage is touched. SIGKILL is a crash. */
  endWith: "SIGTERM" | "SIGKILL";
  /** Runs before the writes that the storage will afterwards be missing. May stop the server. */
  mark?(ctx: TamperContext): Promise<void>;
  tamper(ctx: TamperContext): void;
  gap?: string;
}

interface TamperContext {
  server: TargetServer;
  /** A scratch directory next to the storage. */
  aside: string;
  marked: Map<string, number>;
}

function overwrite(file: string, from: number, length: number, byte: number): void {
  const fd = fs.openSync(file, "r+");
  try {
    fs.writeSync(fd, Buffer.alloc(length, byte), 0, length, from);
  } finally {
    fs.closeSync(fd);
  }
}

const TAMPERINGS: Tampering[] = [
  { label: "nothing: an ordinary restart", endWith: "SIGTERM", tamper() {} },
  {
    label: "an older copy of the storage was restored",
    endWith: "SIGTERM",
    async mark({ server, aside }) {
      await server.end("SIGTERM");
      fs.cpSync(server.storageDir, aside, { recursive: true });
    },
    tamper({ server, aside }) {
      for (const name of fs.readdirSync(server.storageDir)) {
        fs.rmSync(path.join(server.storageDir, name), { recursive: true, force: true });
      }
      fs.cpSync(aside, server.storageDir, { recursive: true });
    },
  },
  {
    label: "the storage directory is empty",
    endWith: "SIGTERM",
    tamper({ server }) {
      for (const name of fs.readdirSync(server.storageDir)) {
        fs.rmSync(path.join(server.storageDir, name), { recursive: true, force: true });
      }
    },
  },
  {
    label: "the machine lost power and the write-ahead file its unsynced tail",
    endWith: "SIGKILL",
    async mark({ server, marked }) {
      for (const file of filesIn(server.storageDir)) marked.set(file.name, file.size);
    },
    tamper({ server, marked }) {
      // What was appended after the mark never reached the disk. The shared-memory index
      // of the write-ahead file does not survive a power loss either.
      for (const file of filesIn(server.storageDir)) {
        const before = marked.get(file.name);
        if (file.name.endsWith("-shm")) fs.rmSync(file.full);
        else if (before !== undefined && before < file.size) fs.truncateSync(file.full, before);
      }
    },
  },
  {
    label: "the storage files are empty",
    endWith: "SIGTERM",
    tamper({ server }) {
      for (const file of filesIn(server.storageDir)) fs.truncateSync(file.full, 0);
    },
  },
  {
    label: "the storage file was cut in half",
    endWith: "SIGTERM",
    gap: DAMAGE_GAP,
    tamper({ server }) {
      for (const file of filesIn(server.storageDir)) {
        fs.truncateSync(file.full, Math.floor(file.size / 2 / 4096) * 4096);
      }
    },
  },
  {
    label: "the storage file holds something else entirely",
    endWith: "SIGTERM",
    gap: DAMAGE_GAP,
    tamper({ server }) {
      for (const file of filesIn(server.storageDir)) overwrite(file.full, 0, file.size, 0x5a);
    },
  },
  {
    label: "everything after the first block of the storage file is unreadable",
    endWith: "SIGTERM",
    gap: DAMAGE_GAP,
    tamper({ server }) {
      for (const file of filesIn(server.storageDir)) {
        if (file.size > 4096) overwrite(file.full, 4096, file.size - 4096, 0xff);
      }
    },
  },
];

describe("storage that is not what the server left behind", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  const tag = uniqueTag();
  const cleanups: Array<() => Promise<void>> = [];

  interface Verdict {
    outcome: "healthy" | "exited" | "hung";
    logs: string;
    damagedFiles: string[];
    rightAfterRestart: Record<string, { follower?: string; fresh?: string }>;
    rightAfterAWrite: Record<string, { follower?: string; fresh?: string }>;
    healthAtEnd: number;
  }
  const verdicts = new Map<string, Verdict>();

  before(async () => {
    admin = await openAdmin();
    for (const [index, tampering] of TAMPERINGS.entries()) {
      const table = `st_${tag}_${index}`;
      await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, body text, grp int NOT NULL)`);
      await admin.query(`INSERT INTO "${table}" SELECT g, 'row ' || g, g % 3 FROM generate_series(1, 20) g`);
      let server = await TargetServer.start({ env: ENV });
      const ctx: TamperContext = { server, aside: `${server.storageDir}-aside`, marked: new Map() };
      cleanups.push(async () => {
        if (server.alive()) await server.stop();
        else fs.rmSync(server.storageDir, { recursive: true, force: true });
        fs.rmSync(ctx.aside, { recursive: true, force: true });
        await server.dropReplicationObjects(admin).catch(() => {});
        await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
      });
      const port = (): number => server.port;
      const followers = CLIENTS.map((c) => new ShapeMirror(port, c.params(table), c.route));
      for (const [i, mirror] of followers.entries()) {
        const first = await difference(admin, mirror, CLIENTS[i]!.truth(table));
        assert.equal(first, undefined, `${tampering.label}: ${CLIENTS[i]!.label}: first sync: ${first}`);
      }
      await admin.query(`INSERT INTO "${table}" VALUES (100, 'before the mark', 1)`);
      await applied(admin, server);
      for (const mirror of followers) await mirror.catchUp();

      await tampering.mark?.(ctx);
      if (!server.alive()) {
        server = await TargetServer.start({ env: ENV, resume: server });
        ctx.server = server;
      }
      // What the tampered storage will not hold, although the slot has moved past it.
      await admin.query(
        `BEGIN; INSERT INTO "${table}" VALUES (21, 'new', 1), (22, 'new', 2); UPDATE "${table}" SET body = 'changed' WHERE id = 1; UPDATE "${table}" SET grp = 1 WHERE id = 2; DELETE FROM "${table}" WHERE id = 4; COMMIT`
      );
      await applied(admin, server);
      for (const [i, mirror] of followers.entries()) {
        const d = await difference(admin, mirror, CLIENTS[i]!.truth(table));
        assert.equal(d, undefined, `${tampering.label}: ${CLIENTS[i]!.label}: before the restart: ${d}`);
      }

      await server.end(tampering.endWith);
      tampering.tamper(ctx);
      const verdict: Verdict = {
        outcome: "healthy",
        logs: "",
        damagedFiles: filesIn(server.storageDir).map((f) => path.basename(f.name)),
        rightAfterRestart: {},
        rightAfterAWrite: {},
        healthAtEnd: 0,
      };
      verdicts.set(tampering.label, verdict);
      try {
        server = await TargetServer.start({ env: ENV, resume: server, startTimeoutMs: 20_000 });
        ctx.server = server;
      } catch (err) {
        if (err instanceof StartupFailure) verdict.outcome = "exited";
        else if (err instanceof StartupTimeout) verdict.outcome = "hung";
        else throw err;
        verdict.logs = err.logs;
        continue;
      }
      for (const results of [verdict.rightAfterRestart, verdict.rightAfterAWrite]) {
        if (results === verdict.rightAfterAWrite) {
          await admin.query(
            `UPDATE "${table}" SET body = 'later' WHERE id = 3; INSERT INTO "${table}" VALUES (200, 'later', 1)`
          );
          await applied(admin, server);
        }
        for (const [i, mirror] of followers.entries()) {
          (results[CLIENTS[i]!.label] ??= {}).follower = await difference(admin, mirror, CLIENTS[i]!.truth(table));
        }
        for (const c of CLIENTS) {
          const fresh = new ShapeMirror(port, c.params(table), c.route);
          (results[c.label] ??= {}).fresh = await difference(admin, fresh, c.truth(table));
        }
      }
      verdict.healthAtEnd = (await request(server.port, "/v1/health", { timeoutMs: 3_000 })).status;
      verdict.logs = server.logs();
    }
  });

  after(async () => {
    for (const cleanup of cleanups) await cleanup();
    await admin?.close();
  });

  for (const tampering of TAMPERINGS) {
    describe(tampering.label, () => {
      const options = tampering.gap ? knownGap(tampering.gap) : {};
      const verdict = (): Verdict => {
        const v = verdicts.get(tampering.label);
        assert.ok(v, "not reached");
        return v;
      };

      it("the server ends or becomes healthy: it does not hang", () => {
        assert.notEqual(verdict().outcome, "hung", `neither healthy nor ended after 20 s:\n${verdict().logs}`);
      });

      it("the server comes back by itself", options, () => {
        assert.equal(verdict().outcome, "healthy", `the server ended at startup:\n${verdict().logs}`);
        assert.equal(verdict().healthAtEnd, 200);
      });

      if (tampering.gap) {
        it("the log says which file is damaged", options, () => {
          const v = verdict();
          assert.ok(
            v.damagedFiles.some((name) => v.logs.includes(name)),
            `no file name in what the server logged:\n${v.logs}`
          );
        });
      }

      for (const c of CLIENTS) {
        it(`${c.label}: clients that were following and new clients hold what Postgres holds`, options, () => {
          const v = verdict();
          assert.equal(v.outcome, "healthy", "the server did not come back");
          for (const [phase, results] of [
            ["after the restart", v.rightAfterRestart],
            ["after one more write", v.rightAfterAWrite],
          ] as const) {
            assert.ok(results[c.label], `${phase}: not reached`);
            assert.equal(results[c.label]!.follower, undefined, `${phase}: follower: ${results[c.label]!.follower}`);
            assert.equal(results[c.label]!.fresh, undefined, `${phase}: new client: ${results[c.label]!.fresh}`);
          }
        });
      }
    });
  }
});

// ---------------------------------------------------------------------------
// Part three: one unreadable block, somewhere. Found at startup or when a client asks.
// ---------------------------------------------------------------------------

describe("one unreadable block in the storage file", { skip: !pgAvailable }, () => {
  const PLACES = 6;
  const ROWS = 3000;
  let admin: PostgresWireClient;
  const table = `sb_${uniqueTag()}`;

  interface Place {
    block: string;
    outcome: "healthy" | "exited" | "hung";
    wrong: string[];
    refusedForGood: string[];
    refusals: number;
    logged: boolean;
  }
  const places: Place[] = [];

  before(async () => {
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, body text, grp int NOT NULL)`);
    await admin.query(
      `INSERT INTO "${table}" SELECT g, repeat(md5(g::text), 6), g % 3 FROM generate_series(1, ${ROWS}) g`
    );
    for (let k = 0; k < PLACES; k++) {
      let server = await TargetServer.start({ env: ENV });
      try {
        const port = (): number => server.port;
        const followers = CLIENTS.map((c) => new ShapeMirror(port, c.params(table), c.route));
        for (const [i, mirror] of followers.entries()) {
          const first = await difference(admin, mirror, CLIENTS[i]!.truth(table));
          assert.equal(first, undefined, `${CLIENTS[i]!.label}: first sync: ${first}`);
        }
        await admin.query(`UPDATE "${table}" SET grp = grp + 3 WHERE id % 50 = ${k}`);
        await applied(admin, server);
        for (const mirror of followers) await mirror.catchUp();
        await server.end("SIGTERM");

        const [file] = filesIn(server.storageDir).sort((a, b) => b.size - a.size);
        assert.ok(file && file.size >= 8192, "no storage file to damage");
        const blocks = Math.floor(file.size / 4096);
        const block = Math.max(1, Math.floor((blocks * (k + 0.5)) / PLACES));
        overwrite(file.full, block * 4096, 4096, 0xff);
        const place: Place = {
          block: `block ${block} of ${blocks}`,
          outcome: "healthy",
          wrong: [],
          refusedForGood: [],
          refusals: 0,
          logged: false,
        };
        places.push(place);

        try {
          server = await TargetServer.start({ env: ENV, resume: server, startTimeoutMs: 20_000 });
        } catch (err) {
          if (err instanceof StartupFailure) place.outcome = "exited";
          else if (err instanceof StartupTimeout) place.outcome = "hung";
          else throw err;
          continue;
        }
        await admin.query(`UPDATE "${table}" SET body = body || 'x' WHERE id = ${k + 1}`);
        await applied(admin, server);
        const look = async (): Promise<Array<{ who: string; d: string }>> => {
          const out: Array<{ who: string; d: string }> = [];
          for (const [i, mirror] of followers.entries()) {
            const d = await difference(admin, mirror, CLIENTS[i]!.truth(table));
            if (d) out.push({ who: `${CLIENTS[i]!.label} (follower)`, d });
          }
          for (const c of CLIENTS) {
            const d = await difference(admin, new ShapeMirror(port, c.params(table), c.route), c.truth(table));
            if (d) out.push({ who: `${c.label} (new client)`, d });
          }
          return out;
        };
        let differing = await look();
        place.refusals = differing.filter((x) => x.d.startsWith("refused")).length;
        if (differing.length > 0) {
          // A rebuild takes a moment; a wrong answer or a refusal that is still there later is the finding.
          await sleep(3_000);
          differing = await look();
        }
        for (const { who, d } of differing) {
          if (d.startsWith("refused") || d.startsWith("no answer")) place.refusedForGood.push(`${who}: ${d}`);
          else place.wrong.push(`${who}: ${d}`);
        }
        place.logged = /malformed|corrupt|damaged/i.test(server.logs());
      } finally {
        if (server.alive()) await server.stop();
        else fs.rmSync(server.storageDir, { recursive: true, force: true });
        await server.dropReplicationObjects(admin).catch(() => {});
      }
    }
  });

  after(async () => {
    await admin?.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
    await admin?.close();
  });

  const describePlaces = (pick: (p: Place) => string | undefined): string =>
    places
      .map((p) => {
        const said = pick(p);
        return said ? `${p.block}: ${said}` : undefined;
      })
      .filter(Boolean)
      .join("\n");

  it(`the block was damaged in ${PLACES} places, one per run`, () => {
    assert.equal(places.length, PLACES);
  });

  it("no client was given rows that differ from Postgres", () => {
    assert.equal(
      describePlaces((p) => (p.wrong.length ? p.wrong.join("; ") : undefined)),
      ""
    );
  });

  it("the server never hung at startup", () => {
    assert.equal(
      describePlaces((p) => (p.outcome === "hung" ? "neither healthy nor ended after 20 s" : undefined)),
      ""
    );
  });

  it("the server came back by itself every time", knownGap(DAMAGE_GAP), () => {
    assert.equal(
      describePlaces((p) => (p.outcome === "exited" ? "the server ended at startup" : undefined)),
      ""
    );
  });

  it("no shape or live query stayed refused", knownGap(DAMAGE_GAP), () => {
    assert.equal(
      describePlaces((p) => (p.refusedForGood.length ? p.refusedForGood.join("; ") : undefined)),
      ""
    );
  });

  it("a refusal because of the damage left a line in the server's log", knownGap(DAMAGE_GAP), () => {
    assert.equal(
      describePlaces((p) => (p.refusals > 0 && !p.logged ? `${p.refusals} refused, nothing logged` : undefined)),
      ""
    );
  });
});
