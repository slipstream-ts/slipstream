/**
 * What a new client downloads must follow what the table holds now, not everything that
 * ever happened to it.
 *
 * The server keeps a log per shape and per live query and shortens it from time to time
 * (compaction): several changes to one row become one message. Two kinds of history are
 * never shortened, because a deleted row leaves a `delete` message behind that is kept
 * for good:
 *
 * - a table whose rows come and go (a job queue, notifications, sessions): one `delete`
 *   stays for every row that ever left, for shapes and for live queries alike;
 * - a live query whose rows have no key of their own (a join, DISTINCT, the first N
 *   rows): its rows are keyed by their content, so every update is a `delete` of the old
 *   row and an `insert` of the new one, and the `delete` stays.
 *
 * A new client then reads all of it before it is up to date, the storage file holds all
 * of it, and neither ever gets smaller. The cases below write a fixed amount of history
 * and count the messages a new client reads. The limit is half of the changes written,
 * far above what the rows themselves need (20 and 500 rows). See README.md.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { sleep } from "../security/harness.ts";
import { ShapeMirror } from "../security/mirror.ts";
import { flush, knownGap, limit } from "./baseline.ts";
import { PerfTarget, syncShape, tableName } from "./harness.ts";

const pgAvailable = await probeLivePostgres();
const QUERY = "/v1/query";
const GAP = "a deleted row leaves a delete message in the history for good: a new client reads one for every row that ever left (#155)";

describe("the history of a table whose rows come and go", { skip: !pgAvailable }, () => {
  const KEPT = 20;
  const BATCH = 500;
  const ROUNDS = 80;
  const CAME_AND_WENT = BATCH * ROUNDS;
  /** A new client may read at most this many row messages for a table that holds KEPT + 1 rows. */
  const MOST_MESSAGES = CAME_AND_WENT / 2;
  let target: PerfTarget;
  const queue = tableName("hqueue");
  const whole = (): Record<string, string> => ({ table: queue });
  const filtered = (): Record<string, string> => ({ table: queue, where: "state = 'ready'" });
  const live = (): Record<string, string> => ({ sql: `SELECT id, state FROM "${queue}"` });
  let setupError: string | undefined;

  before(async () => {
    try {
      target = await PerfTarget.start();
      await target.admin.query(`
        CREATE TABLE "${queue}" (id bigserial PRIMARY KEY, state text NOT NULL, body text NOT NULL);
        INSERT INTO "${queue}" (state, body) SELECT 'kept', repeat('x', 100) FROM generate_series(1, ${KEPT});
      `);
      const port = (): number => target.server.port;
      const followers = [new ShapeMirror(port, whole()), new ShapeMirror(port, filtered()), new ShapeMirror(port, live(), QUERY)];
      for (const f of followers) await f.catchUp();
      for (let i = 0; i < ROUNDS; i++) {
        await target.admin.query(`INSERT INTO "${queue}" (state, body) SELECT 'ready', repeat('y', 100) FROM generate_series(1, ${BATCH})`);
        await target.admin.query(`DELETE FROM "${queue}" WHERE state = 'ready'`);
      }
      // One last row tells when every log has all of the history.
      await target.admin.query(`INSERT INTO "${queue}" (state, body) VALUES ('ready', 'last')`);
      const expected = [KEPT + 1, 1, KEPT + 1];
      for (const deadline = Date.now() + 60_000; ; await sleep(100)) {
        for (const f of followers) await f.catchUp();
        if (followers.every((f, i) => f.rows.size === expected[i])) break;
        if (Date.now() > deadline) throw new Error(`the followers did not reach the last row in 60 s: they hold ${followers.map((f) => f.rows.size).join(", ")} rows`);
      }
    } catch (err) {
      setupError = String((err as Error).stack ?? err);
    }
  });

  after(async () => {
    flush();
    await target?.admin.query(`DROP TABLE IF EXISTS "${queue}" CASCADE`).catch(() => {});
    await target?.stop();
  });

  const title = (what: string, holds: number): string =>
    `${what} that holds ${holds} ${holds === 1 ? "row" : "rows"}: after ${CAME_AND_WENT.toLocaleString("en-US")} rows came and went a new client reads a bounded history`;

  it(title("a shape on a table", KEPT + 1), knownGap(GAP), async (t) => {
    assert.equal(setupError, undefined);
    const cursor = await syncShape(target, whole());
    limit(t, "history.queue.shape.new_client_messages", cursor.rows, MOST_MESSAGES, "messages");
  });

  it(title("a shape with a filter", 1), knownGap(GAP), async (t) => {
    assert.equal(setupError, undefined);
    const cursor = await syncShape(target, filtered());
    limit(t, "history.queue.filtered_shape.new_client_messages", cursor.rows, MOST_MESSAGES, "messages");
  });

  it(title("a live query", KEPT + 1), knownGap(GAP), async (t) => {
    assert.equal(setupError, undefined);
    const cursor = await syncShape(target, live(), QUERY);
    limit(t, "history.queue.live.new_client_messages", cursor.rows, MOST_MESSAGES, "messages");
  });
});

describe("the history of a live query whose rows are updated", { skip: !pgAvailable }, () => {
  const ROWS = 500;
  const ROUNDS = 80;
  const UPDATES = ROWS * ROUNDS;
  /** A new client may read at most this many row messages for a result of ROWS rows. */
  const MOST_MESSAGES = UPDATES / 2;
  let target: PerfTarget;
  const parents = tableName("hgpar");
  const children = tableName("hgchi");
  const oneTable = (): Record<string, string> => ({ sql: `SELECT id, n FROM "${children}"` });
  const grouped = (): Record<string, string> => ({ sql: `SELECT parent, sum(n) AS total FROM "${children}" GROUP BY parent` });
  const join = (): Record<string, string> => ({ sql: `SELECT c.id, c.n, p.active FROM "${children}" c JOIN "${parents}" p ON p.id = c.parent` });
  let setupError: string | undefined;

  before(async () => {
    try {
      target = await PerfTarget.start();
      await target.admin.query(`
        CREATE TABLE "${parents}" (id int PRIMARY KEY, active boolean NOT NULL);
        CREATE TABLE "${children}" (id int PRIMARY KEY, parent int NOT NULL, n int NOT NULL);
        INSERT INTO "${parents}" SELECT g, true FROM generate_series(1, 10) g;
        INSERT INTO "${children}" SELECT g, 1 + g % 10, 0 FROM generate_series(1, ${ROWS}) g;
      `);
      const port = (): number => target.server.port;
      const followers = [new ShapeMirror(port, oneTable(), QUERY), new ShapeMirror(port, join(), QUERY)];
      const totals = new ShapeMirror(port, grouped(), QUERY);
      for (const f of [...followers, totals]) await f.catchUp();
      for (let i = 0; i < ROUNDS; i++) await target.admin.query(`UPDATE "${children}" SET n = n + 1`);
      // Every log has every update once its follower holds the last value of every row.
      for (const deadline = Date.now() + 60_000; ; await sleep(100)) {
        for (const f of [...followers, totals]) await f.catchUp();
        const rowsDone = followers.every((f) => f.rows.size === ROWS && [...f.rows.values()].every((row) => Number(row.n) === ROUNDS));
        const totalsDone = totals.rows.size === 10 && [...totals.rows.values()].every((row) => Number(row.total) === (ROWS / 10) * ROUNDS);
        if (rowsDone && totalsDone) break;
        if (Date.now() > deadline) throw new Error("the followers did not reach the last update in 60 s");
      }
    } catch (err) {
      setupError = String((err as Error).stack ?? err);
    }
  });

  after(async () => {
    flush();
    await target?.admin.query(`DROP TABLE IF EXISTS "${children}", "${parents}" CASCADE`).catch(() => {});
    await target?.stop();
  });

  const title = (what: string): string => `${what}: after ${UPDATES.toLocaleString("en-US")} updates to ${ROWS} rows a new client reads a bounded history`;

  it(title("a query on one table"), async (t) => {
    assert.equal(setupError, undefined);
    const cursor = await syncShape(target, oneTable(), QUERY);
    limit(t, "history.live.one_table.new_client_messages", cursor.rows, MOST_MESSAGES, "messages");
  });

  it(title("a query with GROUP BY"), async (t) => {
    assert.equal(setupError, undefined);
    const cursor = await syncShape(target, grouped(), QUERY);
    limit(t, "history.live.grouped.new_client_messages", cursor.rows, MOST_MESSAGES, "messages");
  });

  it(
    title("a query with a join"),
    knownGap("the rows of a join are keyed by their content, so every update leaves a delete message in the history for good (#155)"),
    async (t) => {
      assert.equal(setupError, undefined);
      const cursor = await syncShape(target, join(), QUERY);
      limit(t, "history.live.join.new_client_messages", cursor.rows, MOST_MESSAGES, "messages");
    }
  );
});
