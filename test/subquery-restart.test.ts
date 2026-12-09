/**
 * A shape whose WHERE contains a subquery must keep following Postgres after the server
 * restarts (live Postgres, on-disk SQLite, the real CLI as a child process).
 *
 * The link between such a shape and the shape of its subquery lives in memory only. Before
 * the fix, a restarted server rehydrated the shape without it: the client kept its handle,
 * every poll answered "up-to-date", and no move-in, move-out or insert ever arrived again.
 *
 * These tests only look at what the client ends up with, so they hold for either way of
 * fixing it: dropping the shape at startup (clients refetch) or rebuilding the link.
 */

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../src/pg/wire.ts";
import {
  ChildServer,
  ShapeFollower,
  diffRows,
  dropSlotAndPublication,
  freePort,
  pgConnect,
  pgRowsById,
  waitUntil,
} from "./fault/harness.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgOk = await probeLivePostgres();

describe("subquery shapes across a restart (live Postgres)", { skip: !pgOk }, () => {
  const tag = `${Date.now().toString(36)}${process.pid}`;
  const items = `subq_items_${tag}`;
  const tenants = `subq_tenants_${tag}`;
  const slot = `subq_slot_${tag}`;
  const pub = `subq_pub_${tag}`;
  const where = `tenant IN (SELECT id FROM ${tenants} WHERE active)`;
  let dir: string;
  let admin: PostgresWireClient;
  let server: ChildServer;

  /** The rows of `items` whose tenant is active right now, straight from Postgres. */
  const expected = async () => {
    const all = await pgRowsById(admin, items);
    const res = await admin.query(`SELECT id::text FROM ${tenants} WHERE active`);
    const active = new Set(res[0]!.rows.map((r) => r.id));
    return new Map([...all].filter(([, row]) => active.has(row.tenant ?? null)));
  };

  const converges = async (follower: ShapeFollower, step: string) => {
    let diff = "";
    try {
      await waitUntil(
        step,
        async () => (diff = diffRows(await expected(), follower.snapshotById())) === "",
        10_000,
        50
      );
    } catch {
      assert.fail(`${step}: the client does not match Postgres\n${diff}\nstats ${JSON.stringify(follower.stats)}`);
    }
  };

  before(async () => {
    dir = mkdtempSync(path.join(tmpdir(), "electric-subq-"));
    admin = await pgConnect(LIVE_PG_URL);
    await admin.query(`CREATE TABLE ${items} (id int PRIMARY KEY, tenant int NOT NULL, val text)`);
    await admin.query(`INSERT INTO ${items} SELECT g, g % 4, 'seed' || g FROM generate_series(1, 20) g`);
    await admin.query(`CREATE TABLE ${tenants} (id int PRIMARY KEY, active boolean NOT NULL)`);
    await admin.query(`INSERT INTO ${tenants} SELECT g, g % 2 = 0 FROM generate_series(0, 3) g`);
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
      await admin.query(`DROP TABLE IF EXISTS ${items}`).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS ${tenants}`).catch(() => {});
      await admin.close().catch(() => {});
    }
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  for (const signal of ["SIGTERM", "SIGKILL"] as const) {
    it(`move-ins, move-outs and inserts still arrive after ${signal} and restart`, async (t) => {
      const follower = new ShapeFollower(server.url, items, { where }).start();
      t.after(() => follower.stop());
      await waitUntil("initial sync", () => follower.lastUpToDateAt > 0, 20_000);
      await converges(follower, "initial sync");

      await admin.query(`UPDATE ${tenants} SET active = true WHERE id = 1`);
      await converges(follower, "move-in before the restart");

      await server.kill(signal);
      // Changes made while the server is down: a row update and a tenant switching off.
      await admin.query(`UPDATE ${items} SET val = 'changed while down' WHERE tenant = 2`);
      await admin.query(`UPDATE ${tenants} SET active = false WHERE id = 0`);
      await server.start();
      await converges(follower, "changes made while the server was down");

      await admin.query(`UPDATE ${tenants} SET active = true WHERE id = 3`);
      await converges(follower, "move-in after the restart");
      await admin.query(`UPDATE ${tenants} SET active = false WHERE id = 2`);
      await converges(follower, "move-out after the restart");
      await admin.query(`INSERT INTO ${items} VALUES (${signal === "SIGTERM" ? 100 : 200}, 1, 'new')`);
      await converges(follower, "insert after the restart");

      // Restore the starting point for the next signal.
      await admin.query(`UPDATE ${tenants} SET active = (id % 2 = 0)`);
      await converges(follower, "reset");
      assert.equal(follower.stats.silentHandleChanges, 0, "the handle only changes through a 409");
    });
  }

  it("a move-in that was still pending when the server was killed is not lost", async (t) => {
    const follower = new ShapeFollower(server.url, items, { where }).start();
    t.after(() => follower.stop());
    await waitUntil("initial sync", () => follower.lastUpToDateAt > 0, 20_000);
    await converges(follower, "initial sync");

    // Hold the items table, so the query that fetches tenant 1's rows cannot finish. The
    // change to `tenants` is committed and stored by the server; the move-in is in flight.
    const locker = await pgConnect(LIVE_PG_URL);
    t.after(() => locker.close().catch(() => {}));
    await locker.query(`BEGIN; LOCK TABLE ${items} IN ACCESS EXCLUSIVE MODE`);
    await admin.query(`UPDATE ${tenants} SET active = true WHERE id = 1`);
    await new Promise((r) => setTimeout(r, 1000));
    await server.kill("SIGKILL");
    await locker.query("ROLLBACK");
    await server.start();

    // The replication stream will not send the `tenants` change again, so nothing but the
    // restart itself can bring tenant 1's rows to the client.
    await converges(follower, "tenant 1's rows after the restart");
    await admin.query(`UPDATE ${tenants} SET active = (id % 2 = 0)`);
    await converges(follower, "reset");
  });
});
