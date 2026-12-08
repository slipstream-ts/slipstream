/**
 * Join shapes and commits that are delivered before queries can see them.
 *
 * Postgres sends a commit over logical replication once its WAL record is flushed. The
 * transaction becomes visible to queries afterwards. Normally the gap is microseconds. With
 * synchronous replication it lasts until the standby has confirmed, and this test uses that to
 * hold the gap open: it names a standby that does not exist, so a commit is delivered to the
 * server while Postgres keeps it invisible.
 *
 * It changes a server-wide setting (`synchronous_standby_names`) for under a second, which
 * delays every other commit on the same Postgres meanwhile, and it needs a superuser. So it only
 * runs when asked: JOIN_TEST_SYNC_STANDBY=1 node --test test/join-visibility.test.ts
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { startJoinHarness, waitFor, type JoinHarness } from "./join-harness.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const enabled = Boolean(process.env.JOIN_TEST_SYNC_STANDBY) && (await probeLivePostgres());

describe("Join shapes: a commit delivered before it is visible", { skip: !enabled }, () => {
  let h: JoinHarness;
  let s: string;
  let writer: PostgresWireClient;
  /** A second writer, used to find out when commits have started to wait. */
  let probe: PostgresWireClient;
  let heldProbe: Promise<unknown> = Promise.resolve();
  let firstHandle = "";

  before(async () => {
    h = await startJoinHarness("jvis");
    s = h.schema;
    await h.exec(`
      CREATE TABLE "${s}".a (id int PRIMARY KEY, v text);
      CREATE TABLE "${s}".b (id int PRIMARY KEY, a_id int, v text);
      CREATE TABLE "${s}".unpublished (n int);
      INSERT INTO "${s}".a VALUES (1, 'old');
      INSERT INTO "${s}".b VALUES (1, 1, 'b1');
    `);
    writer = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await writer.connect();
    probe = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await probe.connect();
  });

  after(async () => {
    await h?.exec(`ALTER SYSTEM RESET synchronous_standby_names`).catch(() => {});
    await h?.exec(`SELECT pg_reload_conf()`).catch(() => {});
    await writer?.close().catch(() => {});
    await probe?.close().catch(() => {});
    await h?.stop();
  });

  async function holdCommitsBack(): Promise<void> {
    await h.exec(`ALTER SYSTEM SET synchronous_standby_names = 'ets_no_such_standby'`);
    await h.exec(`SELECT pg_reload_conf()`);
    // The setting takes effect when the checkpointer has processed the reload, which no view
    // shows. So write to a table outside the publication until such a commit stops returning.
    await waitFor(async () => {
      const attempt = probe.query(`INSERT INTO "${s}".unpublished VALUES (1)`);
      const held = await Promise.race([
        attempt.then(() => false),
        new Promise<boolean>((r) => setTimeout(() => r(true), 250)),
      ]);
      if (held) heldProbe = attempt;
      return held;
    }, "commits to start waiting for the standby");
  }

  async function letCommitsThrough(): Promise<void> {
    await h.exec(`ALTER SYSTEM RESET synchronous_standby_names`);
    await h.exec(`SELECT pg_reload_conf()`);
    await heldProbe;
  }

  it("waits for the commit instead of answering from before it", { timeout: 30_000 }, async () => {
    const query = `SELECT b.id, b.v, a.v AS av FROM "${s}".b b JOIN "${s}".a a ON a.id = b.a_id`;
    const first = await h.readLog(query);
    assert.deepEqual([...first.rows.values()].map((r) => r.av), ["old"]);
    firstHandle = first.handle;
    const shape = h.electric.joinManager!.getByHandle(first.handle)!;

    let committed = false;
    let committing!: Promise<unknown>;
    await holdCommitsBack();
    try {
      committing = writer
        .query(`SET synchronous_commit = on; UPDATE "${s}".a SET v = 'new' WHERE id = 1`)
        .then(() => (committed = true));
      await waitFor(() => shape.isBusy, "the commit to be delivered to the server");
      // Long enough for many attempts at the join query.
      await new Promise((r) => setTimeout(r, 400));

      assert.equal(committed, false, "the writer is still waiting for its commit");
      assert.deepEqual(
        await h.rows(`SELECT v FROM "${s}".a WHERE id = 1`),
        [{ v: "old" }],
        "Postgres does not show the change to queries yet"
      );
      assert.equal(shape.isBusy, true, "so the shape must not have settled on the old rows");
    } finally {
      await letCommitsThrough();
    }
    await committing;

    await h.settle();
    const log = await h.readLog(query);
    assert.deepEqual([...log.rows.values()].map((r) => r.av), ["new"]);
    assert.equal(log.handle, first.handle);
    assert.deepEqual(h.shapeErrors, []);
  });

  it("holds a new shape's first snapshot until it includes what was already delivered", { timeout: 30_000 }, async () => {
    const query = `SELECT b.id, a.v AS av FROM "${s}".b b JOIN "${s}".a a ON a.id = b.a_id WHERE b.id > 0`;
    // The tables are published already (the first test's shape), so the commit below reaches the
    // server before the new shape exists. The first shape tells when it has arrived.
    const listening = h.electric.joinManager!.getByHandle(firstHandle)!;
    let committing!: Promise<unknown>;
    let log: Awaited<ReturnType<JoinHarness["readLog"]>> | undefined;
    let reading!: Promise<unknown>;
    await holdCommitsBack();
    try {
      committing = writer.query(
        `SET synchronous_commit = on; UPDATE "${s}".a SET v = 'newer' WHERE id = 1`
      );
      await waitFor(() => listening.isBusy, "the commit to be delivered to the server");
      reading = h.readLog(query).then((l) => (log = l));
      await new Promise((r) => setTimeout(r, 400));
      assert.equal(log, undefined, "the first snapshot waits for the delivered commit");
    } finally {
      await letCommitsThrough();
    }
    await committing;
    await reading;
    assert.deepEqual([...log!.rows.values()].map((r) => r.av), ["newer"]);
    assert.deepEqual(h.shapeErrors, []);
  });
});
