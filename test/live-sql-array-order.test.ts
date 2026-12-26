/**
 * Issue #369: `/v1/query` ignored the `ORDER BY` of `ARRAY(SELECT ... ORDER BY ...)`: the
 * array came out in the order of its values, with 200 and no error.
 *
 * Every query is compared with Postgres itself at the first answer, after each of several
 * writes on the same subscription, for a client that subscribes after the writes, and after
 * a restart from the saved state.
 * Needs a live Postgres (skipped otherwise).
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import {
  PostgresWireClient,
  startServer,
  type RunningSlipstreamServer,
} from "../src/index.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();

describe("live SQL: ARRAY(SELECT ... ORDER BY ...) keeps its order", { skip: !pgAvailable }, () => {
  const runTag = `${Date.now().toString(36)}_${process.pid}`;
  const schema = `slip_arr_${runTag}`;
  const slotName = `slip_arr_slot_${runTag}`;
  const pubName = `slip_arr_pub_${runTag}`;
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "slip-arr-"));
  let admin: PostgresWireClient;
  let server: RunningSlipstreamServer;

  // `{p}`, `{s}` and `{m}` stand for the tables of this run's schema.
  const sqlFor = (sql: string): string =>
    sql.replace(/\{(p|s|m)\}/g, (_m, t: string) => `"${schema}".${t}`);

  async function pgRows(sql: string): Promise<string[]> {
    const [res] = await admin.query(`SELECT row_to_json(q)::text AS j FROM (${sqlFor(sql)}) q`);
    return res!.rows.map((r) => JSON.stringify(JSON.parse(r.j!))).sort();
  }

  interface Follower {
    offset: string;
    handle: string;
    rows: Map<string, Record<string, unknown>>;
  }
  const newFollower = (): Follower => ({ offset: "-1", handle: "", rows: new Map() });

  /** Reads a live query from where the follower is to up-to-date and folds the changes in. */
  async function follow(sql: string, f: Follower): Promise<string[]> {
    for (let i = 0; i < 50; i++) {
      const url = new URL(`${server.url}/v1/query`);
      url.searchParams.set("sql", sqlFor(sql));
      url.searchParams.set("offset", f.offset);
      if (f.handle) url.searchParams.set("handle", f.handle);
      const res = await fetch(url);
      const body = await res.text();
      assert.equal(res.status, 200, `${sql}: ${body}`);
      const batch = JSON.parse(body) as Array<{
        key?: string;
        value?: Record<string, unknown>;
        headers: { operation?: string; control?: string };
      }>;
      for (const m of batch) {
        const op = m.headers.operation;
        if (op === "insert") f.rows.set(m.key!, m.value!);
        else if (op === "update") f.rows.set(m.key!, { ...f.rows.get(m.key!), ...m.value });
        else if (op === "delete") f.rows.delete(m.key!);
      }
      f.offset = res.headers.get("electric-offset")!;
      f.handle = res.headers.get("electric-handle")!;
      if (batch.some((m) => m.headers.control === "up-to-date")) {
        return [...f.rows.values()].map((v) => JSON.stringify(v)).sort();
      }
    }
    throw new Error(`live query never reached up-to-date: ${sql}`);
  }

  /** Writes reach the live query through logical replication: poll until it agrees. */
  async function assertCatchesUp(sql: string, f: Follower, when: string): Promise<void> {
    const want = await pgRows(sql);
    let got: string[] = [];
    for (let i = 0; i < 40; i++) {
      got = await follow(sql, f);
      if (JSON.stringify(got) === JSON.stringify(want)) return;
      await new Promise((r) => setTimeout(r, 50));
    }
    assert.deepEqual(got, want, `${when}: ${sql}`);
  }

  const start = () =>
    startServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName: pubName,
      livePollTimeoutMs: 300,
      sqlitePath: path.join(dataDir, "state.db"),
      liveQueryRehydrateMode: "persisted",
    });

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    // `c` is COLLATE "C": live queries order text by code point in every database (#108).
    await admin.query(`
      CREATE SCHEMA "${schema}";
      CREATE TABLE "${schema}".p (id int PRIMARY KEY, name text);
      CREATE TABLE "${schema}".s (id int PRIMARY KEY, pid int, i int, c text COLLATE "C", r float8, at timestamptz, u uuid);
      CREATE TABLE "${schema}".m (sid int, tag text, PRIMARY KEY (sid, tag));
      INSERT INTO "${schema}".p VALUES (1, 'a'), (2, 'b'), (3, 'none');
      INSERT INTO "${schema}".s VALUES
        (1, 1, 7, 'a', 1.5, '2024-03-01', '00000000-0000-0000-0000-000000000003'),
        (2, 1, 8, 'b', -2, '2024-01-01', '00000000-0000-0000-0000-000000000001'),
        (3, 1, 9, 'c', NULL, '2024-02-01', '00000000-0000-0000-0000-000000000002'),
        (4, 2, 8, 'd', 10, '2023-01-01', NULL),
        (5, 2, NULL, 'B', 9, NULL, '00000000-0000-0000-0000-00000000000a'),
        (6, 2, 100, NULL, 0, '2025-01-01', '00000000-0000-0000-0000-000000000009'),
        (7, NULL, -5, 'aa', 3, '2022-01-01', '00000000-0000-0000-0000-000000000007');
      INSERT INTO "${schema}".m VALUES (1, 'z'), (1, 'x'), (2, 'y'), (4, 'x'), (6, 'q');
    `);
    server = await start();
  });

  after(async () => {
    await server?.stop();
    if (admin) {
      await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
    fs.rmSync(dataDir, { recursive: true, force: true });
  });

  const queries = [
    // uncorrelated
    "SELECT id, ARRAY(SELECT i FROM {s} s2 ORDER BY id DESC) AS v FROM {s} WHERE id = 1",
    "SELECT ARRAY(SELECT id FROM {s} ORDER BY i DESC, id) AS v",
    "SELECT ARRAY(SELECT id FROM {s} ORDER BY i DESC NULLS LAST, id DESC) AS v",
    "SELECT ARRAY(SELECT id FROM {s} ORDER BY i NULLS FIRST, id) AS v",
    "SELECT ARRAY(SELECT id FROM {s} ORDER BY r) AS v",
    "SELECT ARRAY(SELECT id FROM {s} ORDER BY at DESC) AS v",
    "SELECT ARRAY(SELECT id FROM {s} ORDER BY u) AS v",
    "SELECT ARRAY(SELECT id FROM {s} ORDER BY c, id) AS v",
    // positions, names, expressions
    "SELECT ARRAY(SELECT i FROM {s} WHERE i IS NOT NULL ORDER BY 1 DESC) AS v",
    "SELECT ARRAY(SELECT -id AS k FROM {s} ORDER BY k) AS v",
    "SELECT ARRAY(SELECT id FROM {s} ORDER BY id % 3, -id) AS v",
    // correlated, by an equality and by another condition
    "SELECT p.id, ARRAY(SELECT s.i FROM {s} s WHERE s.pid = p.id ORDER BY s.id DESC) AS v FROM {p} p",
    "SELECT p.id, ARRAY(SELECT s.id FROM {s} s WHERE s.pid >= p.id ORDER BY s.r DESC) AS v FROM {p} p",
    "SELECT p.id, ARRAY(SELECT s.id FROM {s} s WHERE s.pid = p.id ORDER BY abs(s.id - p.id * 3), s.id) AS v FROM {p} p",
    // a join, another subquery inside, and as an argument
    "SELECT s.id, ARRAY(SELECT x.id FROM {m} m JOIN {s} x ON x.id = m.sid WHERE m.tag = 'x' AND x.id >= s.id ORDER BY x.i DESC, x.id DESC) AS v FROM {s} s",
    "SELECT p.id, ARRAY(SELECT s.id FROM {s} s WHERE s.pid = p.id ORDER BY (SELECT count(*) FROM {m} m WHERE m.sid = s.id) DESC, s.id DESC) AS v FROM {p} p",
    "SELECT p.id, array_length(ARRAY(SELECT s.id FROM {s} s WHERE s.pid = p.id ORDER BY s.i), 1) AS n, (ARRAY(SELECT s.id FROM {s} s WHERE s.pid = p.id ORDER BY s.i DESC NULLS LAST, s.id))[1] AS top FROM {p} p",
    "SELECT p.id FROM {p} p WHERE (ARRAY(SELECT s.id FROM {s} s WHERE s.pid = p.id ORDER BY s.id DESC))[1] = 6",
    // DISTINCT, DISTINCT ON, GROUP BY, window functions
    "SELECT ARRAY(SELECT DISTINCT i FROM {s} ORDER BY i DESC) AS v",
    "SELECT ARRAY(SELECT DISTINCT ON (pid) id FROM {s} ORDER BY pid DESC, id DESC) AS v",
    "SELECT ARRAY(SELECT pid FROM {s} GROUP BY pid ORDER BY count(*) DESC, sum(id) DESC) AS v",
    "SELECT ARRAY(SELECT id FROM {s} ORDER BY row_number() OVER (PARTITION BY pid ORDER BY id DESC), id) AS v",
    // LIMIT and OFFSET pick rows and keep the order
    "SELECT ARRAY(SELECT i FROM {s} ORDER BY id DESC LIMIT 3) AS v",
    "SELECT p.id, ARRAY(SELECT s.i FROM {s} s WHERE s.pid = p.id ORDER BY s.id DESC LIMIT 2 OFFSET 1) AS v FROM {p} p",
    // set operations and VALUES
    "SELECT ARRAY(SELECT i FROM {s} UNION SELECT id FROM {p} ORDER BY 1 DESC) AS v",
    "SELECT ARRAY(SELECT i AS k FROM {s} UNION ALL SELECT id FROM {p} ORDER BY k DESC LIMIT 4) AS v",
    "SELECT p.id, ARRAY(SELECT s.i FROM {s} s WHERE s.pid = p.id UNION ALL SELECT p.id ORDER BY 1 DESC) AS v FROM {p} p",
    "SELECT p.id, ARRAY(VALUES (2), (p.id) UNION ALL SELECT s.i FROM {s} s ORDER BY 1 DESC) AS v FROM {p} p",
    "SELECT p.id, ARRAY(VALUES (2), (p.id * 2), (1) ORDER BY 1 DESC) AS v FROM {p} p",
    // WITH, and an ordered array inside another
    "WITH t AS (SELECT * FROM {s} WHERE i IS NOT NULL) SELECT ARRAY(SELECT t.i FROM t ORDER BY t.id DESC) AS v",
    "SELECT ARRAY(SELECT (ARRAY(SELECT s.id FROM {s} s WHERE s.pid = p.id ORDER BY s.id DESC))[1] FROM {p} p ORDER BY p.id DESC) AS v",
  ];

  // Each one alone, so that a change that only moves an element is seen by itself.
  const writes: Array<[string, string]> = [
    ["only a sort column changes", "UPDATE {s} SET r = 100 WHERE id = 2"],
    ["two rows swap places", "UPDATE {s} SET i = CASE id WHEN 1 THEN 9 ELSE 7 END WHERE id IN (1, 3)"],
    ["rows are added", "INSERT INTO {s} VALUES (8, 1, 8, 'ab', -7, '2024-01-15', '00000000-0000-0000-0000-0000000000ff'), (0, 2, 50, 'zz', 5, '2021-01-01', '00000000-0000-0000-0000-000000000000')"],
    ["a row is deleted", "DELETE FROM {s} WHERE id = 6"],
    ["a row changes parent, key and value", "UPDATE {s} SET id = 20, pid = 1, i = NULL, at = '2030-01-01' WHERE id = 4"],
    ["the other tables change", "INSERT INTO {m} VALUES (3, 'x'), (3, 'y'), (3, 'z'); INSERT INTO {p} VALUES (4, 'new'); DELETE FROM {p} WHERE id = 2"],
    ["a value becomes NULL and another stops being NULL", "UPDATE {s} SET i = CASE id WHEN 1 THEN NULL ELSE 3 END, c = 'm' WHERE id IN (1, 5)"],
  ];

  const followers = new Map<string, Follower>();

  for (const sql of queries) {
    it(`first answer: ${sql}`, async () => {
      const f = newFollower();
      followers.set(sql, f);
      assert.deepEqual(await follow(sql, f), await pgRows(sql));
    });
  }

  for (const [what, write] of writes) {
    it(`follows a change: ${what}`, async () => {
      await admin.query(sqlFor(write));
      for (const sql of queries) await assertCatchesUp(sql, followers.get(sql)!, what);
    });
  }

  it("orders the rows of a set operation by a column name or position", async () => {
    for (const sql of [
      "SELECT i AS k FROM {s} UNION SELECT id FROM {p} ORDER BY k DESC NULLS LAST",
      "SELECT i AS k FROM {s} UNION ALL SELECT id FROM {p} ORDER BY 1 LIMIT 4",
      "VALUES (2), (1) UNION ALL VALUES (3) ORDER BY 1 LIMIT 2",
      "VALUES (2), (1) UNION SELECT i FROM {s} ORDER BY column1 DESC NULLS LAST",
    ]) {
      const [want] = await admin.query(sqlFor(sql));
      const url = new URL(`${server.url}/v1/query`);
      url.searchParams.set("sql", sqlFor(sql));
      url.searchParams.set("offset", "-1");
      url.searchParams.set("format", "rows");
      const res = await fetch(url);
      const body = await res.text();
      assert.equal(res.status, 200, `${sql}: ${body}`);
      const got = JSON.parse(body) as { rows: Array<Record<string, number | null>> };
      const column = sql.startsWith("VALUES") ? "column1" : "k";
      assert.deepEqual(
        got.rows.map((r) => r[column]),
        want!.rows.map((r) => (r[column] === null ? null : Number(r[column]))),
        sql
      );
    }
  });

  it("answers a new client the same after the writes", async () => {
    for (const sql of queries) {
      const fresh = `/* new client */ ${sql}`;
      assert.deepEqual(await follow(fresh, newFollower()), await pgRows(sql), sql);
    }
  });

  it("marks the plan of an ordered array only, so that state saved without the order is rebuilt", async () => {
    const plan = async (sql: string): Promise<string> => {
      const f = newFollower();
      await follow(sql, f);
      return server.liveQueryManager.getIvmStore().getQueryState(f.handle)?.planSignature ?? "";
    };
    assert.match(await plan("SELECT ARRAY(SELECT i FROM {s} ORDER BY id DESC) AS v"), /R\d+:order/);
    assert.doesNotMatch(await plan("SELECT ARRAY(SELECT i FROM {s}) AS v"), /:order/);
    assert.doesNotMatch(await plan("SELECT id FROM {p} WHERE id IN (SELECT pid FROM {s} ORDER BY id)"), /:order/);
  });

  it("keeps the order after a restart from the saved state", async () => {
    const handles = new Map([...followers].map(([sql, f]) => [sql, f.handle]));
    await server.stop();
    server = await start();
    await admin.query(sqlFor("UPDATE {s} SET id = 30, r = -50 WHERE id = 2; UPDATE {s} SET i = 1000 WHERE id = 3"));
    for (const sql of queries) {
      const f = followers.get(sql)!;
      await assertCatchesUp(sql, f, "after a restart");
      assert.equal(f.handle, handles.get(sql), sql);
    }
  });
});
