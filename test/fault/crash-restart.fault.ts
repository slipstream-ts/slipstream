/**
 * Fault injection: slipstream-ts is SIGKILLed (OOM kill / power cut) while WAL is flowing, then
 * restarted on the same SQLite file and replication slot.
 *
 * Clients keep following over real HTTP throughout. After the last restart they must converge
 * to exactly what Postgres holds, without duplicate deliveries or orphan changes, and (per the
 * zero-downtime goal in AGENTS.md) without being told to refetch: shape handles and offsets
 * must survive the crash.
 */

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "../live-pg.ts";
import {
  ChildServer,
  RandomWriter,
  ShapeFollower,
  diffRows,
  dropSlotAndPublication,
  failIfProcessLingers,
  freePort,
  pgConnect,
  pgRowsById,
  sleep,
  waitUntil,
} from "./harness.ts";

const pgOk = await probeLivePostgres();
failIfProcessLingers();
const CRASHES = Number(process.env.FAULT_ROUNDS ?? 4);

describe("fault: SIGKILL and restart while WAL is flowing", { skip: !pgOk }, () => {
  const tag = `${Date.now().toString(36)}${process.pid}`;
  const table = `fault_crash_${tag}`;
  const slot = `fault_crash_slot_${tag}`;
  const pub = `fault_crash_pub_${tag}`;
  let dir: string;
  let admin: PostgresWireClient;
  let server: ChildServer;

  before(async () => {
    dir = mkdtempSync(path.join(tmpdir(), "electric-fault-"));
    admin = await pgConnect(LIVE_PG_URL);
    await admin.query(`CREATE TABLE ${table} (id int PRIMARY KEY, grp int, val text, n int)`);
    await admin.query(`INSERT INTO ${table} SELECT g, g % 4, 'seed' || g, g FROM generate_series(1, 200) g`);
    server = new ChildServer({
      port: await freePort(),
      databaseUrl: LIVE_PG_URL,
      sqlitePath: path.join(dir, "shapes.sqlite"),
      slotName: slot,
      publicationName: pub,
    });
    await server.start();
  });

  after(async () => {
    await server?.kill("SIGKILL").catch(() => {});
    if (admin) {
      await dropSlotAndPublication(admin, slot, pub);
      await admin.query(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
      await admin.close().catch(() => {});
    }
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  // On main this fails roughly 1 run in 3 at FAULT_ROUNDS=12: shape log entries can be persisted
  // without last_applied_lsn, so Postgres replays the commit and it is appended twice (duplicate
  // insert / orphan delete for clients). Fixed by writing each WAL commit in one SQLite
  // transaction (issue #5, branch ian/batch-wal-commit-writes). Drop `todo` once that merges.
  it("clients converge after repeated crashes, keeping their shape handles", {
    todo: process.env.FAULT_STRICT === "1" ? false : "duplicate delivery after crash until #5 (atomic per-commit SQLite writes) merges",
  }, async (t) => {
    const followers = [
      new ShapeFollower(server.url, table).start(),
      new ShapeFollower(server.url, table, { where: "grp IN (0, 2)" }).start(),
    ];
    // Stop the never-give-up followers even if the sync wait or a later step throws.
    t.after(() => Promise.all(followers.map((f) => f.stop())));
    await waitUntil("initial sync", () => followers.every((f) => f.lastUpToDateAt > 0), 20_000);
    const handlesBefore = followers.map((f) => f.handle);

    const writer = new RandomWriter(LIVE_PG_URL, table, { idSpace: 400, pauseMs: 2 }).start();
    try {
      for (let i = 0; i < CRASHES; i++) {
        await sleep(400 + Math.random() * 1200);
        await server.kill("SIGKILL");
        await sleep(Math.random() * 500); // writes keep landing in WAL while we're down
        await server.start();
      }
      await sleep(500);
    } finally {
      await writer.stop();
    }

    const expected = await pgRowsById(admin, table);
    const truths = [expected, new Map([...expected].filter(([, r]) => r.grp === "0" || r.grp === "2"))];
    try {
      await waitUntil(
        "followers to converge to Postgres",
        () => followers.every((f, i) => diffRows(truths[i]!, f.snapshotById()) === ""),
        30_000,
        100
      );
    } catch (err) {
      const detail = followers
        .map((f, i) => `follower ${i}: ${JSON.stringify(f.stats)}\n${diffRows(truths[i]!, f.snapshotById())}`)
        .join("\n");
      throw new Error(`${(err as Error).message}\n${detail}\nserver output tail:\n${server.output.slice(-3000)}`);
    } finally {
      await Promise.all(followers.map((f) => f.stop()));
    }

    console.log(`[fault/crash] tx=${writer.committedTx} starts=${server.starts}`);
    for (const [i, f] of followers.entries()) {
      console.log(`[fault/crash] follower ${i} ${JSON.stringify(f.stats)}`);
      assert.equal(f.stats.duplicateInserts, 0, `follower ${i} saw duplicate inserts`);
      assert.equal(f.stats.orphanChanges, 0, `follower ${i} saw updates for unknown rows`);
      assert.equal(f.stats.orphanDeletes, 0, `follower ${i} saw deletes for unknown rows`);
      assert.equal(f.stats.mustRefetch, 0, `follower ${i} was told to refetch after a crash`);
      assert.equal(f.handle, handlesBefore[i], `follower ${i} shape handle changed across crashes`);
    }
    assert.ok(writer.committedTx > 50, "writer made progress");
  });

  it("a shape whose initial snapshot was interrupted by a crash is served correctly after restart", async (t) => {
    const big = `${table}_big`;
    await admin.query(`CREATE TABLE ${big} (id int PRIMARY KEY, grp int, val text, n int)`);
    try {
      await admin.query(
        `INSERT INTO ${big} SELECT g, g % 4, repeat('x', 200), g FROM generate_series(1, 60000) g`
      );
      // Start the snapshot, then kill the server while it is (very likely) still streaming it.
      const ctrl = new AbortController();
      const first = fetch(`${server.url}/v1/shape?table=${big}&offset=-1`, { signal: ctrl.signal }).catch(() => null);
      await sleep(30);
      await server.kill("SIGKILL");
      ctrl.abort();
      await first;
      await server.start();

      const follower = new ShapeFollower(server.url, big).start();
      t.after(() => follower.stop());
      await waitUntil("post-crash snapshot sync", () => follower.lastUpToDateAt > 0, 60_000, 100);
      await follower.stop();
      const expected = await pgRowsById(admin, big);
      assert.equal(diffRows(expected, follower.snapshotById()), "");
      assert.equal(follower.stats.duplicateInserts, 0);
    } finally {
      await admin.query(`DROP TABLE IF EXISTS ${big}`).catch(() => {});
    }
  });

  it("SIGTERM with open live requests exits promptly and clients resume without refetching", async (t) => {
    const followers = Array.from({ length: 5 }, (_, i) =>
      new ShapeFollower(server.url, table, i % 2 ? { where: `grp = ${i % 4}` } : {}).start()
    );
    // Stop the never-give-up followers even if a later step throws.
    t.after(() => Promise.all(followers.map((f) => f.stop())));
    await waitUntil("initial sync", () => followers.every((f) => f.lastUpToDateAt > 0), 20_000);
    const handles = followers.map((f) => f.handle);
    await sleep(200); // let everyone park in a live long-poll

    const t0 = Date.now();
    await server.kill("SIGTERM");
    const shutdownMs = Date.now() - t0;
    await admin.query(`UPDATE ${table} SET val = 'after-sigterm' WHERE id <= 50`);
    await server.start();

    const expected = await pgRowsById(admin, table);
    try {
      await waitUntil(
        "followers to converge after graceful restart",
        () =>
          followers.every((f, i) => {
            const truth = i % 2 ? new Map([...expected].filter(([, r]) => r.grp === String(i % 4))) : expected;
            return diffRows(truth, f.snapshotById()) === "";
          }),
        20_000,
        100
      );
    } finally {
      await Promise.all(followers.map((f) => f.stop()));
    }
    console.log(`[fault/sigterm] shutdownMs=${shutdownMs}`);
    assert.ok(shutdownMs < 10_000, `SIGTERM shutdown took ${shutdownMs}ms with open long-polls`);
    for (const [i, f] of followers.entries()) {
      assert.equal(f.stats.mustRefetch, 0, `follower ${i} refetched after graceful restart`);
      assert.equal(f.handle, handles[i]);
    }
  });
});
