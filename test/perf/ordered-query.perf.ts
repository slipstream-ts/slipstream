/**
 * What a live query with ORDER BY costs to keep up to date.
 *
 * A list in an application is usually ordered, and usually newest first. Two things
 * should hold for such a query, as they do for one without ORDER BY:
 *
 * - one changed row costs the server about the same whatever the size of the result,
 *   and the server keeps answering other requests meanwhile,
 * - one row added to the list is sent to a follower as about one message, not as one
 *   message for every row that now has another position.
 *
 * Both hold since #304 was fixed for clients that ask for `sort_keys=1`, as the packaged
 * client does: every row carries a key that says where it sorts, so a change is sent as
 * that row alone. The queries here ask the same way. (A client that does not ask still gets
 * a position with every row and every shifted row again; that is documented.)
 *
 * The full ordered query runs over 10,000 rows, not 40,000: the first answer of an
 * ordered query over 40,000 rows takes about as long to evaluate as the default limit of
 * 500 ms allows (`SLIPSTREAM_LIVE_MAX_EVAL_MS`), so whether the server accepts it depends
 * on the machine. The cost of a change must not depend on the size either way.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { calibrate, flush, limit } from "./baseline.ts";
import { followUntil, PerfTarget, syncShape, tableName, type LogCursor } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const QUERY = "/v1/query";
const ROWS = 40_000;
const LIST = 2_000;
const CHANGES = 10;
/** Rows under the full ordered query: well inside the default evaluation time limit on any machine. */
const ORDERED_ROWS = 10_000;
/** What the packaged client adds to a live query. */
const AS_THE_CLIENT = { sort_keys: "1" };

describe("ordered live queries", { skip: !pgAvailable }, () => {
  let target: PerfTarget;
  const tables = { plain: tableName("ord_plain"), ordered: tableName("ord_all"), top: tableName("ord_top"), list: tableName("ord_list") };

  /** Sends one write and reads until the follower has been told about it; returns what arrived. */
  async function change(sql: string, cursor: LogCursor, write: string, extra: Record<string, string> = {}): Promise<{ messages: number; bytes: number }> {
    const before = { rows: cursor.rows, bytes: cursor.bytes };
    await target.admin.query(write);
    // A change can arrive as many messages: read to the end of what the server has for it.
    await followUntil(target, { sql, ...extra }, cursor, (message, c) => c.rows > before.rows && message?.headers?.control === "up-to-date", QUERY);
    return { messages: cursor.rows - before.rows, bytes: cursor.bytes - before.bytes };
  }

  before(async () => {
    calibrate();
    target = await PerfTarget.start();
    for (const name of [tables.plain, tables.ordered, tables.top]) {
      await target.admin.query(`
        CREATE TABLE "${name}" (id int PRIMARY KEY, grp int NOT NULL, v int NOT NULL, label text NOT NULL);
        INSERT INTO "${name}" SELECT g, g % 100, 0, 'label number ' || lpad(g::text, 7, '0') FROM generate_series(1, ${name === tables.ordered ? ORDERED_ROWS : ROWS}) g;
      `);
    }
    await target.admin.query(`
      CREATE TABLE "${tables.list}" (id int PRIMARY KEY, created int NOT NULL, title text NOT NULL);
      INSERT INTO "${tables.list}" SELECT g, g, 'item number ' || g FROM generate_series(1, ${LIST}) g;
    `);
    const warm = await target.get(QUERY, { offset: "-1", sql: "select 1 as x" });
    assert.equal(warm.status, 200, warm.body);
  });

  after(async () => {
    flush();
    await target?.admin.query(`DROP TABLE IF EXISTS "${Object.values(tables).join('", "')}" CASCADE`).catch(() => {});
    await target?.stop();
  });

  /**
   * CPU and longest stall for `CHANGES` single-row updates, each read by a follower before the next.
   * The updates go to the rows with the lowest `ids` keys in turn, for a query that holds only those.
   */
  async function upkeep(sql: string, table: string, ids = 1_000, extra: Record<string, string> = {}): Promise<{ cpuMsPerChange: number; stallMs: number }> {
    const cursor = await syncShape(target, { sql, ...extra }, QUERY);
    // The first change after a first answer pays for things later ones do not.
    await change(sql, cursor, `UPDATE "${table}" SET v = v + 1 WHERE id = 1`, extra);
    const { cost } = await target.measure(async () => {
      for (let k = 1; k <= CHANGES; k++) await change(sql, cursor, `UPDATE "${table}" SET v = v + 1 WHERE id = ${(k % ids) + 1}`, extra);
    });
    return { cpuMsPerChange: cost.cpuMs / CHANGES, stallMs: cost.worstStallMs };
  }

  it(`without ORDER BY, one changed row among ${ROWS.toLocaleString("en-US")} costs a few milliseconds`, async (t) => {
    const { cpuMsPerChange, stallMs } = await upkeep(`select id, grp, v, label from ${tables.plain}`, tables.plain);
    limit(t, "query.unordered.cpu_ms_per_change", cpuMsPerChange, 25, "ms", { machine: true, recheck: true });
    limit(t, "query.unordered.worst_stall_ms", stallMs, 150, "ms", { machine: true });
  });

  /** Measured once, checked by two tests: a check that fails ends its test. */
  let ordered: ReturnType<typeof upkeep> | undefined;
  const orderedUpkeep = () => (ordered ??= upkeep(`select id, grp, v, label from ${tables.ordered} order by label`, tables.ordered, 1_000, AS_THE_CLIENT));

  it(`with ORDER BY, one changed row among ${ORDERED_ROWS.toLocaleString("en-US")} costs about the same`, async (t) => {
    const { cpuMsPerChange } = await orderedUpkeep();
    limit(t, "query.ordered.cpu_ms_per_change", cpuMsPerChange, 25, "ms", { machine: true, recheck: true });
  });

  it(`with ORDER BY, the server keeps answering while one row among ${ORDERED_ROWS.toLocaleString("en-US")} changes`, async (t) => {
    const { stallMs } = await orderedUpkeep();
    limit(t, "query.ordered.worst_stall_ms", stallMs, 150, "ms", { machine: true });
  });

  it(`a row added to a newest-first list of ${LIST.toLocaleString("en-US")} rows reaches a follower as a few messages`, async (t) => {
    const sql = `select id, created, title from ${tables.list} order by created desc`;
    const cursor = await syncShape(target, { sql, ...AS_THE_CLIENT }, QUERY);
    assert.equal(cursor.rows, LIST);
    let messages = 0;
    let bytes = 0;
    for (let k = 1; k <= 5; k++) {
      const got = await change(sql, cursor, `INSERT INTO "${tables.list}" VALUES (${LIST + k}, ${LIST + k}, 'item number ${LIST + k}')`, AS_THE_CLIENT);
      messages += got.messages;
      bytes += got.bytes;
    }
    t.diagnostic(`query.ordered.bytes_per_added_row = ${Math.round(bytes / 5)} bytes`);
    limit(t, "query.ordered.messages_per_added_row", messages / 5, 20, "messages");
  });

  it(`ORDER BY with LIMIT 10 over ${ROWS.toLocaleString("en-US")} rows stays cheap: a changed row in the window, and a row added at its top`, async (t) => {
    const sql = `select id, grp, v, label from ${tables.top} order by label limit 10`;
    const { cpuMsPerChange, stallMs } = await upkeep(sql, tables.top, 10, AS_THE_CLIENT);
    const cursor = await syncShape(target, { sql, ...AS_THE_CLIENT }, QUERY);
    const added = await change(sql, cursor, `INSERT INTO "${tables.top}" VALUES (${ROWS + 1}, 5, 0, 'a first label')`, AS_THE_CLIENT);
    limit(t, "query.top_n.cpu_ms_per_change", cpuMsPerChange, 25, "ms", { machine: true, recheck: true });
    limit(t, "query.top_n.worst_stall_ms", stallMs, 150, "ms", { machine: true });
    limit(t, "query.top_n.messages_per_added_row", added.messages, 20, "messages");
  });
});
