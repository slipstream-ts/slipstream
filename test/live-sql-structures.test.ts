/**
 * Issue #316: `/v1/query` answered other rows than Postgres, with 200 and no error, for
 *
 * 1. joins whose first relation is a `VALUES` list, `generate_series` or a recursive CTE
 *    (no row of the table matched, until another query happened to fill the same shared
 *    join index; the result depended on which queries had run before);
 * 2. `OVER w` with `WINDOW w AS (PARTITION BY ...)` (read as one partition over every row);
 * 3. `RANGE` frames with an offset and `GROUPS` frames (computed as other frames).
 *
 * Every query is compared with Postgres itself at the first answer, after writes on the
 * same subscription, and for a client that subscribes after the writes. Frames Postgres
 * rejects must be a 400 with Postgres' message. Needs a live Postgres (skipped otherwise).
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import {
  PostgresWireClient,
  startServer,
  type RunningSlipstreamServer,
} from "../src/index.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();

describe(
  "live SQL structures match Postgres (#316)",
  { skip: !pgAvailable },
  () => {
    const runTag = `${Date.now().toString(36)}_${process.pid}`;
    const schema = `ets_struct_${runTag}`;
    const slotName = `ets_struct_slot_${runTag}`;
    const pubName = `ets_struct_pub_${runTag}`;
    let admin: PostgresWireClient;
    let server: RunningSlipstreamServer;

    // `{p}`, `{c}`, `{w}`, `{e}` and `{x}` stand for the tables of this run's schema.
    const sqlFor = (sql: string): string =>
      sql.replace(/\{(p|c|w|e|x)\}/g, (_m, t: string) => `"${schema}".${t}`);

    async function pgRows(sql: string): Promise<string[] | { error: string }> {
      try {
        const [res] = await admin.query(
          `SELECT row_to_json(q)::text AS j FROM (${sqlFor(sql)}) q`
        );
        return res!.rows.map((r) => JSON.stringify(JSON.parse(r.j!))).sort();
      } catch (err) {
        return { error: (err as Error).message };
      }
    }

    /** Reads a live query to up-to-date and folds its log into rows. */
    async function liveRows(
      sql: string
    ): Promise<string[] | { status: number; error: string }> {
      const rows = new Map<string, Record<string, unknown>>();
      let offset = "-1";
      let handle = "";
      for (let i = 0; i < 50; i++) {
        const url = new URL(`${server.url}/v1/query`);
        url.searchParams.set("sql", sqlFor(sql));
        url.searchParams.set("offset", offset);
        if (handle) url.searchParams.set("handle", handle);
        const res = await fetch(url);
        if (res.status !== 200) {
          const body = (await res.json()) as { message?: string };
          return { status: res.status, error: body.message ?? "" };
        }
        const batch = (await res.json()) as Array<{
          key?: string;
          value?: Record<string, unknown>;
          headers: { operation?: string; control?: string };
        }>;
        for (const m of batch) {
          const op = m.headers.operation;
          if (op === "insert") rows.set(m.key!, m.value!);
          else if (op === "update") rows.set(m.key!, { ...rows.get(m.key!), ...m.value });
          else if (op === "delete") rows.delete(m.key!);
        }
        offset = res.headers.get("electric-offset")!;
        handle = res.headers.get("electric-handle")!;
        if (batch.some((m) => m.headers.control === "up-to-date")) {
          return [...rows.values()].map((v) => JSON.stringify(v)).sort();
        }
      }
      throw new Error(`live query never reached up-to-date: ${sql}`);
    }

    async function assertSame(sql: string, when: string): Promise<void> {
      const [want, got] = [await pgRows(sql), await liveRows(sql)];
      assert.ok(Array.isArray(want), `Postgres refused ${sql}: ${JSON.stringify(want)}`);
      assert.deepEqual(got, want, `${when}: ${sql}`);
    }

    async function waitForCatchUp(sql: string): Promise<void> {
      // Writes reach the live query through logical replication: poll until it agrees.
      const want = await pgRows(sql);
      for (let i = 0; i < 40; i++) {
        if (JSON.stringify(await liveRows(sql)) === JSON.stringify(want)) return;
        await new Promise((r) => setTimeout(r, 100));
      }
    }

    before(async () => {
      admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
      await admin.connect();
      await admin.query(`
        CREATE SCHEMA "${schema}";
        CREATE TABLE "${schema}".p (id int PRIMARY KEY, name text);
        CREATE TABLE "${schema}".c (id int PRIMARY KEY, pid int, v int, g int);
        CREATE TABLE "${schema}".w (id int PRIMARY KEY, f float8, b bigint, n numeric, d date);
        CREATE TABLE "${schema}".e (id int PRIMARY KEY);
        CREATE TABLE "${schema}".x (id int PRIMARY KEY, b bigint);
        INSERT INTO "${schema}".x VALUES (1, 9007199254740992), (2, 9007199254740993),
          (3, 9007199254740994), (4, NULL), (5, -9007199254740993), (6, 9007199254740993),
          (7, -2), (8, 9007199254740991);
        INSERT INTO "${schema}".p VALUES (1, 'a'), (2, 'b'), (3, 'c');
        INSERT INTO "${schema}".c VALUES
          (1, 1, 10, 1), (2, 1, 20, 1), (3, 2, 30, 2), (4, 2, 40, 2), (5, 3, 50, 1),
          (6, 1, 60, 2), (7, NULL, 70, 1), (8, 2, NULL, 2), (9, 3, 20, 3), (10, 1, 22, 3);
        INSERT INTO "${schema}".w VALUES
          (1, 1.5, 10, 0.7, '2024-01-01'), (2, 2.5, 20, 0.8, '2024-01-03'),
          (3, 'NaN', 30, 'NaN', '2024-01-05'), (4, NULL, NULL, NULL, NULL),
          (5, -1, 5, -1, '2024-01-02'), (6, 'Infinity', 9000000000, 100, '2024-02-01'),
          (7, 2.5, 21, 2.5, '2024-01-03'), (8, '-Infinity', -3, -3, '2023-01-01');
        ALTER TABLE "${schema}".w ADD COLUMN r real;
        UPDATE "${schema}".w SET r = CASE id WHEN 1 THEN 0.2 WHEN 2 THEN 0.3 END;
      `);
      server = await startServer({
        port: 0,
        hostname: "127.0.0.1",
        databaseUrl: LIVE_PG_URL,
        slotName,
        publicationName: pubName,
        livePollTimeoutMs: 300,
      });
    });

    after(async () => {
      await server?.stop();
      if (admin) {
        await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
        await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
        await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
        await admin.close().catch(() => {});
      }
    });

    // The table is read by no other query first, so the first answer cannot borrow a join
    // index another query filled (the order dependence of #316).
    const answered = [
      // 1. joins whose first relation comes from no table
      "SELECT v.x, c.id FROM (VALUES (1), (2)) AS v(x) JOIN {c} c ON c.pid = v.x",
      "SELECT v.x, c.id FROM (VALUES (1), (2), (9)) AS v(x) LEFT JOIN {c} c ON c.pid = v.x",
      "SELECT v.x, count(c.id) AS n FROM (VALUES (1), (2), (9)) AS v(x) LEFT JOIN {c} c ON c.pid = v.x GROUP BY v.x",
      "SELECT s.s, c.id FROM generate_series(1, 2) AS s(s) JOIN {c} c ON c.pid = s.s",
      "WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < 2) SELECT r.x, c.id FROM r JOIN {c} c ON c.pid = r.x",
      "SELECT v.x, c.id, p.name FROM (VALUES (1), (2)) AS v(x) JOIN {c} c ON c.pid = v.x JOIN {p} p ON p.id = v.x",
      "SELECT q.n, c.id FROM (SELECT count(*) AS n FROM {p}) q JOIN {c} c ON c.pid = q.n",
      // 2. named windows
      "SELECT id, sum(v) OVER w AS s FROM {c} WINDOW w AS (PARTITION BY g)",
      "SELECT id, sum(v) OVER w AS s, count(*) OVER w AS n FROM {c} WINDOW w AS (PARTITION BY g ORDER BY v)",
      "SELECT id, sum(v) OVER (w ORDER BY id) AS s FROM {c} WINDOW w AS (PARTITION BY g)",
      "SELECT id, row_number() OVER w2 AS r FROM {c} WINDOW w1 AS (PARTITION BY g), w2 AS (w1 ORDER BY id)",
      "SELECT id, sum(v) OVER (w ROWS 1 PRECEDING) AS s FROM {c} WINDOW w AS (PARTITION BY g ORDER BY id)",
      `SELECT id, count(*) OVER "w" AS a, sum(v) OVER "W" AS b FROM {c} WINDOW "w" AS (PARTITION BY pid), "W" AS (PARTITION BY g)`,
      "SELECT g, rank() OVER w AS r FROM {c} GROUP BY g WINDOW w AS (ORDER BY count(*), g)",
      "SELECT 1 AS x FROM {c} WINDOW w AS (ORDER BY count(*))",
      "SELECT id, count(*) OVER (ORDER BY b::text::bigint RANGE 9007199254740993 PRECEDING) AS n FROM {x}",
      "SELECT id, count(*) OVER (ORDER BY r RANGE 0.1 PRECEDING) AS n FROM {w}",
      "SELECT id, count(*) OVER (ORDER BY id ROWS (2.5::float8 + 0) PRECEDING) AS n FROM {c}",
      "SELECT id, count(*) OVER (ORDER BY id ROWS 0.49999999999999999999 PRECEDING) AS n FROM {c}",
      "SELECT id, count(*) OVER (ORDER BY id ROWS 2.5::float8 PRECEDING) AS n FROM {c}",
      "SELECT id, count(*) OVER (ORDER BY g GROUPS 0.5::float8 PRECEDING) AS n FROM {c}",
      "SELECT id, count(*) OVER (ORDER BY id ROWS 1.5 PRECEDING) AS n FROM {c}",
      // 3. RANGE with an offset and GROUPS frames
      "SELECT id, sum(v) OVER (ORDER BY v RANGE BETWEEN 15 PRECEDING AND 15 FOLLOWING) AS s FROM {c}",
      "SELECT id, sum(v) OVER (ORDER BY v DESC RANGE BETWEEN 15 PRECEDING AND 5 FOLLOWING) AS s FROM {c}",
      "SELECT id, sum(v) OVER (ORDER BY v NULLS FIRST RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) AS s FROM {c}",
      "SELECT id, sum(v) OVER (PARTITION BY g ORDER BY v RANGE 20 PRECEDING) AS s FROM {c}",
      "SELECT id, sum(v) OVER (ORDER BY v RANGE BETWEEN 25 PRECEDING AND 5 PRECEDING EXCLUDE CURRENT ROW) AS s FROM {c}",
      "SELECT id, sum(v) OVER (ORDER BY g GROUPS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS s FROM {c}",
      "SELECT id, sum(v) OVER (ORDER BY g GROUPS BETWEEN 1 PRECEDING AND 1 PRECEDING) AS s FROM {c}",
      "SELECT id, sum(v) OVER (ORDER BY g DESC GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES) AS s FROM {c}",
      "SELECT id, count(*) OVER (ORDER BY f RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS n FROM {w}",
      "SELECT id, count(*) OVER (ORDER BY f DESC RANGE BETWEEN 'Infinity' PRECEDING AND 0.5 FOLLOWING) AS n FROM {w}",
      "SELECT id, sum(id) OVER (ORDER BY b RANGE BETWEEN 4 PRECEDING AND 9000000000 FOLLOWING) AS s FROM {w}",
      "SELECT id, count(*) OVER (ORDER BY b GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS n FROM {w}",
      // bigint keys past 2^53 are compared exactly
      "SELECT id, count(*) OVER (ORDER BY b RANGE BETWEEN 0 PRECEDING AND 0 FOLLOWING) AS n FROM {x}",
      "SELECT id, count(*) OVER (ORDER BY b DESC RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM {x}",
      "SELECT id, count(*) OVER (ORDER BY b NULLS FIRST RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING) AS n FROM {x}",
      "SELECT id, count(*) OVER (ORDER BY b RANGE BETWEEN '18014398509481985' PRECEDING AND CURRENT ROW) AS n FROM {x}",
    ];

    // Postgres errors and unsupported live frame types.
    const refused: Array<[string, RegExp]> = [
      ["SELECT id, sum(v) OVER x FROM {c} WINDOW w AS (PARTITION BY g)", /window "x" does not exist/],
      ["SELECT id, sum(v) OVER (w ORDER BY v) FROM {c} WINDOW w AS (PARTITION BY g ORDER BY id)", /cannot override ORDER BY clause of window "w"/],
      ["SELECT id, sum(v) OVER (w PARTITION BY id) FROM {c} WINDOW w AS (PARTITION BY g)", /cannot override PARTITION BY clause of window "w"/],
      ["SELECT id, sum(v) OVER (w) FROM {c} WINDOW w AS (ORDER BY id ROWS 1 PRECEDING)", /cannot copy window "w" because it has a frame clause/],
      ["SELECT id, sum(v) OVER w FROM {c} WINDOW w AS (PARTITION BY g), w AS (ORDER BY id)", /window "w" is already defined/],
      ["SELECT id, sum(v) OVER (GROUPS 1 PRECEDING) FROM {c}", /GROUPS mode requires an ORDER BY clause/],
      ["SELECT id, sum(v) OVER (ORDER BY v, id RANGE 1 PRECEDING) FROM {c}", /requires exactly one ORDER BY column/],
      ["SELECT id, sum(v) OVER (ORDER BY v ROWS BETWEEN id PRECEDING AND CURRENT ROW) FROM {c}", /argument of ROWS must not contain variables/],
      ["SELECT id, sum(v) OVER (ORDER BY v RANGE BETWEEN -1 PRECEDING AND CURRENT ROW) FROM {c}", /invalid preceding or following size in window function/],
      ["SELECT id, sum(v) OVER (ORDER BY id ROWS BETWEEN -1 PRECEDING AND CURRENT ROW) FROM {c}", /frame starting offset must not be negative/],
      ["SELECT id FROM {c} WINDOW w AS (GROUPS 1 PRECEDING)", /GROUPS mode requires/],
      ["SELECT id, count(*) OVER (ORDER BY id ROWS '1.5' PRECEDING) FROM {c}", /invalid input syntax for type bigint/],
      ["SELECT id, count(*) OVER (ORDER BY n RANGE 0.1 PRECEDING) FROM {w}", /not supported for column type numeric/],
      ["SELECT id, count(*) OVER (ORDER BY v + 0 RANGE 1.5 PRECEDING) FROM {c}", /not supported for column type unknown/],
      ["SELECT id, count(*) OVER (ORDER BY v RANGE 1.5::numeric PRECEDING) FROM {c}", /offset type numeric/],
      ["SELECT id, count(*) OVER (ORDER BY d RANGE BETWEEN '1 day' PRECEDING AND CURRENT ROW) FROM {w}", /not supported for column type date/],
      ["SELECT id, count(*) OVER (ORDER BY id RANGE BETWEEN 1.5 PRECEDING AND CURRENT ROW) FROM {c}", /not supported for column type integer and offset type numeric/],
      ["SELECT id, count(*) OVER (ORDER BY b RANGE BETWEEN 'Infinity' PRECEDING AND CURRENT ROW) FROM {x}", /invalid input syntax for type bigint: "Infinity"/],
    ];

    it("answers like Postgres at the first answer", async () => {
      for (const sql of answered) await assertSame(sql, "first answer");
    });

    it("refuses with 400 what Postgres refuses or live queries cannot compute", async () => {
      for (const [sql, message] of refused) {
        const got = await liveRows(sql);
        assert.ok(!Array.isArray(got), `expected a refusal: ${sql}`);
        assert.equal(got.status, 400, sql);
        assert.match(got.error, message, sql);
      }
    });

    it("stays like Postgres after writes, and for a new client", async () => {
      await admin.query(sqlFor(`
        INSERT INTO {c} VALUES (11, 2, 35, 2), (12, 1, NULL, 1), (13, 9, 5, 3);
        UPDATE {c} SET v = 15, pid = 2 WHERE id = 1;
        DELETE FROM {c} WHERE id = 4;
        INSERT INTO {p} VALUES (4, 'd');
        UPDATE {w} SET f = 3, b = 25, n = 3 WHERE id = 5;
        INSERT INTO {w} VALUES (9, 2, 22, 2, '2024-01-04');
      `));
      await waitForCatchUp(answered[0]!);
      await waitForCatchUp(answered[answered.length - 1]!);
      for (const sql of answered) await assertSame(sql, "after writes");
      // A query text no one has subscribed to yet starts from a fresh snapshot.
      for (const sql of answered) await assertSame(`/* new client */ ${sql}`, "new client");
    });

    it("marks shared joins and changed window plans, so saved state is rebuilt", async () => {
      const plan = async (sql: string): Promise<string> => {
        const url = new URL(`${server.url}/v1/query`);
        url.searchParams.set("sql", sqlFor(sql));
        url.searchParams.set("offset", "-1");
        const handle = (await fetch(url)).headers.get("electric-handle")!;
        return server.liveQueryManager.getIvmStore().getQueryState(handle)?.planSignature ?? "";
      };
      for (const sql of [
        "SELECT id, sum(v) OVER w AS s FROM {c} WINDOW w AS (PARTITION BY g)",
        "SELECT id, count(*) OVER (ORDER BY id ROWS 1.5 PRECEDING) AS n FROM {c}",
        "SELECT id, count(*) OVER (ORDER BY v RANGE 5 PRECEDING) AS n FROM {c}",
        "SELECT id, count(*) OVER (ORDER BY v GROUPS 1 PRECEDING) AS n FROM {c}",
      ]) {
        assert.match(await plan(`/* plan */ ${sql}`), /W316/, sql);
      }
      const shared = "SELECT v.x FROM (VALUES (1)) v(x) JOIN {c} c ON c.id = v.x JOIN {p} p ON p.id = v.x";
      assert.match(await plan(shared), /SJ.*;seed316/);
      const plain = "SELECT id, count(*) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 0 FOLLOWING) AS n FROM {c}";
      assert.doesNotMatch(await plan(`/* plan */ ${plain}`), /W316/, plain);
    });

    it("keeps the aggregate row of a join whose private table is empty when the query wakes", async () => {
      // `{p}` is the shared join index and `{e}` is empty: no private snapshot batch arrives,
      // so the row of `count(*)` over no rows must still be seeded when the query is rebuilt.
      const sql = "SELECT count(*) AS n, max(y.name) AS m FROM {e} x JOIN {p} y ON y.id = x.id";
      await assertSame(sql, "first answer");
      const url = new URL(`${server.url}/v1/query`);
      url.searchParams.set("sql", sqlFor(sql));
      url.searchParams.set("offset", "-1");
      const handle = (await fetch(url)).headers.get("electric-handle")!;
      assert.equal(server.liveQueryManager.hibernateQuery(handle), true);
      // A write to a table of the query while it sleeps makes the wake rebuild it from snapshots.
      await admin.query(sqlFor("INSERT INTO {p} VALUES (5, 'e')"));
      await waitForCatchUp(answered[0]!);
      await assertSame(sql, "after waking");
      await admin.query(sqlFor("INSERT INTO {e} VALUES (5)"));
      await waitForCatchUp(sql);
      await assertSame(sql, "after a matching row");
    });
  }
);
