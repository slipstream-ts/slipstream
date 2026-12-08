/**
 * Fault injection: Postgres connections drop while WAL is flowing.
 *
 * electric-ts connects to Postgres through a chaos proxy. While a writer commits random
 * transactions, we repeatedly (a) reset every proxied TCP connection, (b) refuse new
 * connections for a while (Postgres "down"), and (c) terminate the walsender from the Postgres
 * side. Afterwards every live shape follower must converge to exactly what Postgres holds, with
 * no duplicate deliveries, no orphan updates/deletes and no must-refetch.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { startElectricServer, type RunningElectricServer } from "../../src/http/server.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "../live-pg.ts";
import {
  ChaosProxy,
  RandomWriter,
  ShapeFollower,
  diffRows,
  dropSlotAndPublication,
  failIfProcessLingers,
  pgConnect,
  pgRowsById,
  sleep,
  waitUntil,
} from "./harness.ts";

const pgOk = await probeLivePostgres();
failIfProcessLingers();
const ROUNDS = Number(process.env.FAULT_ROUNDS ?? 6);

describe("fault: Postgres connection drops during replication", { skip: !pgOk }, () => {
  const tag = `${Date.now().toString(36)}${process.pid}`;
  const table = `fault_repl_${tag}`;
  const slot = `fault_slot_${tag}`;
  const pub = `fault_pub_${tag}`;
  let admin: PostgresWireClient;
  let proxy: ChaosProxy;
  let server: RunningElectricServer;

  before(async () => {
    admin = await pgConnect(LIVE_PG_URL);
    await admin.query(`CREATE TABLE ${table} (id int PRIMARY KEY, grp int, val text, n int)`);
    await admin.query(
      `INSERT INTO ${table} SELECT g, g % 4, 'seed' || g, g FROM generate_series(1, 100) g`
    );
    proxy = ChaosProxy.forUrl(LIVE_PG_URL);
    await proxy.start();
    server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: proxy.wrapUrl(LIVE_PG_URL),
      slotName: slot,
      publicationName: pub,
      livePollTimeoutMs: 1000,
    });
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await proxy?.stop().catch(() => {});
    if (admin) {
      await dropSlotAndPublication(admin, slot, pub);
      await admin.query(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  it("converges with no duplicates, gaps or refetches", async (t) => {
    const followers = [
      new ShapeFollower(server.url, table).start(),
      new ShapeFollower(server.url, table, { where: "grp = 1" }).start(),
      new ShapeFollower(server.url, table, { where: "n % 2 = 0" }).start(),
    ];
    // Stop the never-give-up followers even if the sync wait or a later step throws.
    t.after(() => Promise.all(followers.map((f) => f.stop())));
    await waitUntil("initial sync", () => followers.every((f) => f.lastUpToDateAt > 0), 15_000);

    const writer = new RandomWriter(LIVE_PG_URL, table, { idSpace: 300 }).start();
    let walsenderKills = 0;
    try {
      for (let round = 0; round < ROUNDS; round++) {
        await sleep(300 + Math.random() * 500);
        switch (round % 3) {
          case 0:
            proxy.severAll();
            break;
          case 1:
            proxy.setRefusing(true);
            proxy.severAll();
            await sleep(800 + Math.random() * 800);
            proxy.setRefusing(false);
            break;
          case 2: {
            const [res] = await admin.query(
              `SELECT pg_terminate_backend(active_pid) AS t FROM pg_replication_slots WHERE slot_name = '${slot}' AND active_pid IS NOT NULL`
            );
            walsenderKills += res!.rows.length;
            break;
          }
        }
      }
    } finally {
      await writer.stop();
    }

    const expected = await pgRowsById(admin, table);
    const expectedFor = (pred: (r: Record<string, string | null>) => boolean) =>
      new Map([...expected].filter(([, r]) => pred(r)));
    const truths = [
      expected,
      expectedFor((r) => r.grp === "1"),
      expectedFor((r) => Number(r.n) % 2 === 0),
    ];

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
      throw new Error(`${(err as Error).message}\n${detail}`);
    } finally {
      await Promise.all(followers.map((f) => f.stop()));
    }

    console.log(
      `[fault/replication] tx=${writer.committedTx} severed=${proxy.severed} proxyConns=${proxy.connectionsAccepted} walsenderKills=${walsenderKills} proxyPort=${proxy.port} server=${server.url}`
    );
    for (const [i, f] of followers.entries()) {
      console.log(`[fault/replication] follower ${i} ${JSON.stringify(f.stats)}`);
      assert.equal(f.stats.duplicateInserts, 0, `follower ${i} saw duplicate inserts`);
      assert.equal(f.stats.orphanChanges, 0, `follower ${i} saw updates/deletes for unknown rows`);
      assert.equal(f.stats.mustRefetch, 0, `follower ${i} was told to refetch`);
    }
    assert.ok(writer.committedTx > 20, "writer made progress");
    assert.ok(proxy.severed > 0, "chaos actually severed connections");
  });
});
