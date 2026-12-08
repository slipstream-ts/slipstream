/**
 * Join shapes end to end on a real PostgreSQL server: `GET /v1/join` served over the Electric
 * shape protocol, kept live from logical replication.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { Shape, ShapeStream } from "../src/client/shape-stream.ts";
import { startElectricServer } from "../src/http/server.ts";
import { createJoinHttpHandler } from "../src/join/http.ts";
import { JoinShapeManager } from "../src/join/join-manager.ts";
import { PgJoinQueryRunner } from "../src/join/runner.ts";
import { JoinQueryError } from "../src/join/sql.ts";
import { PostgresSnapshotProvider, PostgresWireClient } from "../src/pg/wire.ts";
import type { RowData } from "../src/types.ts";
import { canonicalRows, startJoinHarness, waitFor, type JoinHarness } from "./join-harness.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();

describe("Join shapes on live PostgreSQL", { skip: !pgAvailable }, () => {
  let h: JoinHarness;
  let s: string;
  const aborts: AbortController[] = [];

  function liveShape(query: string, options: { params?: Record<string, string>; liveSse?: boolean } = {}) {
    const abort = new AbortController();
    aborts.push(abort);
    const stream = new ShapeStream({
      url: `${h.electric.url}/v1/join`,
      params: { query, params: options.params },
      liveSse: options.liveSse,
      signal: abort.signal,
    });
    return new Shape<RowData>(stream);
  }

  /** Waits until the client's rows equal what Postgres returns for the query right now. */
  async function expectLive(
    shape: Shape<RowData>,
    oracleSql: string,
    columns: string[]
  ): Promise<void> {
    await h.settle();
    const expected = canonicalRows(await typedOracle(oracleSql), columns);
    let actual: string[] = [];
    try {
      await waitFor(() => {
        actual = canonicalRows(shape.currentRows, columns);
        return JSON.stringify(actual) === JSON.stringify(expected);
      }, "the client to catch up");
    } catch {
      assert.deepEqual(actual, expected);
    }
  }

  /** Oracle rows with the same JS types the client parser produces for these test tables. */
  async function typedOracle(sql: string): Promise<RowData[]> {
    return (await h.rows(sql)).map((row) => {
      const out: RowData = {};
      for (const [k, v] of Object.entries(row)) {
        if (v === null) out[k] = null;
        else if (v === "t" || v === "f") out[k] = v === "t";
        else if (/^-?\d+$/.test(v)) out[k] = Number(v);
        else out[k] = v;
      }
      return out;
    });
  }

  before(async () => {
    h = await startJoinHarness("join");
    s = h.schema;
    await h.exec(`
      CREATE TABLE "${s}".users (id int PRIMARY KEY, name text NOT NULL, active boolean NOT NULL DEFAULT true);
      CREATE TABLE "${s}".todos (id int PRIMARY KEY, user_id int, title text NOT NULL, done boolean NOT NULL DEFAULT false);
      CREATE TABLE "${s}".tags (todo_id int, tag text, weight int NOT NULL DEFAULT 1, PRIMARY KEY (todo_id, tag));
      INSERT INTO "${s}".users VALUES (1, 'ann', true), (2, 'bob', true), (3, 'cy', false);
      INSERT INTO "${s}".todos VALUES (10, 1, 'milk', false), (11, 1, 'eggs', true), (12, 2, 'tea', false), (13, NULL, 'orphan', false);
      INSERT INTO "${s}".tags VALUES (10, 'food', 2), (10, 'urgent', 5), (12, 'drink', 1);
    `);
  });

  after(async () => {
    for (const abort of aborts) abort.abort();
    await h?.stop();
  });

  it("serves an inner join as a shape the client reads unchanged, and keeps it live", async () => {
    const query = `SELECT t.id, t.title, u.name AS owner FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id`;
    const oracle = `${query} ORDER BY 1`;
    const cols = ["id", "title", "owner"];

    const first = await fetch(h.joinUrl(query, { offset: "-1" }));
    assert.equal(first.status, 200);
    assert.ok(first.headers.get("electric-handle"));
    assert.equal(first.headers.has("electric-up-to-date"), false);
    assert.deepEqual(JSON.parse(first.headers.get("electric-schema")!), {
      id: { type: "int4", pk_index: 0, not_null: true },
      title: { type: "text", not_null: true },
      owner: { type: "text", not_null: true },
      "u.id": { type: "int4", pk_index: 1, not_null: true },
    });
    const body = (await first.json()) as Array<{ key?: string; headers: Record<string, unknown> }>;
    assert.equal(body.filter((m) => m.headers.operation === "insert").length, 3);
    assert.match(body[0]!.key!, /^"public"\."join_[0-9a-f]{20}"\/"\d+"\/"\d+"$/);
    assert.equal(body[body.length - 1]!.headers.control, "snapshot-end");

    const shape = liveShape(query);
    assert.deepEqual(canonicalRows(await shape.rows, cols), canonicalRows(await typedOracle(oracle), cols));

    // A change on either side shows up, including rows that enter and leave the join.
    await h.exec(`UPDATE "${s}".users SET name = 'ANN' WHERE id = 1`);
    await expectLive(shape, oracle, cols);
    await h.exec(`UPDATE "${s}".todos SET user_id = 2 WHERE id = 13`);
    await expectLive(shape, oracle, cols);
    await h.exec(`INSERT INTO "${s}".todos VALUES (14, 3, 'nap', false)`);
    await expectLive(shape, oracle, cols);
    await h.exec(`DELETE FROM "${s}".users WHERE id = 3`);
    await expectLive(shape, oracle, cols);
    await h.exec(`UPDATE "${s}".todos SET id = 20 WHERE id = 10`);
    await expectLive(shape, oracle, cols);
    await h.exec(`
      BEGIN;
      UPDATE "${s}".todos SET id = 10, user_id = NULL WHERE id = 20;
      UPDATE "${s}".todos SET user_id = 1 WHERE id = 10;
      INSERT INTO "${s}".users VALUES (3, 'cy', false);
      UPDATE "${s}".todos SET user_id = 3 WHERE id = 13;
      COMMIT;
    `);
    await expectLive(shape, oracle, cols);
    assert.equal(shape.currentRows.length, 5);
  });

  it("maintains a left join, where a row's partner can appear and disappear", async () => {
    const query = `SELECT t.id, t.title, u.name AS owner FROM "${s}".todos t LEFT JOIN "${s}".users u ON u.id = t.user_id AND u.active`;
    const oracle = `${query} ORDER BY 1`;
    const cols = ["id", "title", "owner"];
    const shape = liveShape(query);
    await shape.rows;
    await expectLive(shape, oracle, cols);
    assert.equal(shape.currentRows.find((r) => r.id === 13)!.owner, null);

    await h.exec(`UPDATE "${s}".users SET active = true WHERE id = 3`);
    await expectLive(shape, oracle, cols);
    assert.equal(shape.currentRows.find((r) => r.id === 13)!.owner, "cy");

    await h.exec(`UPDATE "${s}".users SET active = false WHERE id IN (1, 3)`);
    await expectLive(shape, oracle, cols);
    await h.exec(`DELETE FROM "${s}".users WHERE id = 2`);
    await expectLive(shape, oracle, cols);
    await h.exec(`INSERT INTO "${s}".users VALUES (2, 'bob', true); UPDATE "${s}".users SET active = true`);
    await expectLive(shape, oracle, cols);
    // One row per todo throughout: a left join never loses its root rows.
    const [{ n }] = (await h.rows(`SELECT count(*)::text AS n FROM "${s}".todos`)) as [{ n: string }];
    assert.equal(shape.currentRows.length, Number(n));
  });

  it("maintains an anti-join, whose rows exist because another row does not", async () => {
    const query = `SELECT u.id, u.name FROM "${s}".users u LEFT JOIN "${s}".todos t ON t.user_id = u.id AND NOT t.done WHERE t.id IS NULL`;
    const oracle = `${query} ORDER BY 1`;
    const cols = ["id", "name"];
    const shape = liveShape(query);
    await shape.rows;
    await expectLive(shape, oracle, cols);

    await h.exec(`UPDATE "${s}".todos SET done = true WHERE user_id = 2`);
    await expectLive(shape, oracle, cols);
    assert.ok(shape.currentRows.some((r) => r.id === 2), "bob has no open todos now");
    await h.exec(`INSERT INTO "${s}".todos VALUES (30, 2, 'again', false)`);
    await expectLive(shape, oracle, cols);
    assert.ok(!shape.currentRows.some((r) => r.id === 2), "bob has an open todo again");
    await h.exec(`DELETE FROM "${s}".todos WHERE id = 30`);
    await expectLive(shape, oracle, cols);
  });

  it("handles three tables, composite keys, parameters and a self-join", async () => {
    const three = `SELECT t.id, u.name, g.tag, g.weight FROM "${s}".tags g JOIN "${s}".todos t ON t.id = g.todo_id LEFT JOIN "${s}".users u ON u.id = t.user_id WHERE g.weight >= $1`;
    const threeOracle = three.replace("$1", "2") + " ORDER BY 1, 3";
    const threeShape = liveShape(three, { params: { "1": "2" } });

    const self = `SELECT a.id, b.id AS other FROM "${s}".todos a JOIN "${s}".todos b ON b.user_id = a.user_id AND b.id > a.id`;
    const selfShape = liveShape(self);
    await Promise.all([threeShape.rows, selfShape.rows]);

    const check = async () => {
      await expectLive(threeShape, threeOracle, ["id", "name", "tag", "weight"]);
      await expectLive(selfShape, `${self} ORDER BY 1, 2`, ["id", "other"]);
    };
    await check();
    await h.exec(`UPDATE "${s}".tags SET weight = 3 WHERE tag = 'drink'`);
    await check();
    await h.exec(`UPDATE "${s}".tags SET todo_id = 11 WHERE tag = 'urgent'`);
    await check();
    await h.exec(`UPDATE "${s}".todos SET user_id = 1`);
    await check();
    await h.exec(`DELETE FROM "${s}".tags WHERE tag = 'food'; INSERT INTO "${s}".tags VALUES (13, 'misc', 9)`);
    await check();
    await h.exec(`UPDATE "${s}".users SET name = upper(name)`);
    await check();
  });

  it("streams join changes over SSE", async () => {
    const query = `SELECT t.id, u.name FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id WHERE t.done`;
    const shape = liveShape(query, { liveSse: true });
    await shape.rows;
    await h.exec(`UPDATE "${s}".todos SET done = NOT done`);
    await expectLive(shape, `${query} ORDER BY 1`, ["id", "name"]);
    await h.exec(`UPDATE "${s}".todos SET done = NOT done`);
    await expectLive(shape, `${query} ORDER BY 1`, ["id", "name"]);
  });

  it("shares one shape between identical requests and separates replica modes", async () => {
    const query = `SELECT t.id, t.title, u.name FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id WHERE t.id < 1000`;
    const a = await h.readLog(query);
    const b = await h.readLog(query);
    assert.equal(a.handle, b.handle);
    const full = await h.readLog(query, { replica: "full" });
    assert.notEqual(full.handle, a.handle);

    await h.exec(`UPDATE "${s}".todos SET title = 'renamed' WHERE id = 11`);
    await h.settle();
    const updateOf = (log: Awaited<ReturnType<typeof h.readLog>>) =>
      log.messages.find(
        (m) => (m as { headers: { operation?: string } }).headers.operation === "update"
      ) as unknown as { value: RowData; old_value?: RowData };
    const changed = updateOf(await h.readLog(query));
    assert.deepEqual(Object.keys(changed.value).sort(), ["id", "title", "u.id"]);
    const changedFull = updateOf(await h.readLog(query, { replica: "full" }));
    assert.equal(changedFull.value.name, "ANN");
    assert.equal(changedFull.value.title, "renamed");
  });

  it("answers bad requests with the shape endpoint's error format", async () => {
    const get = async (params: Record<string, string>) => {
      const url = new URL(`${h.electric.url}/v1/join`);
      for (const [k, v] of Object.entries(params)) url.searchParams.set(k, v);
      const res = await fetch(url);
      return { status: res.status, body: (await res.json()) as { message: string; errors?: Record<string, string[]> } };
    };
    const ok = `SELECT t.id FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id`;

    assert.deepEqual((await get({ offset: "-1" })).body.errors, { query: ["can't be blank"] });
    assert.deepEqual((await get({ query: ok })).body.errors, { offset: ["can't be blank"] });
    assert.ok((await get({ query: ok, offset: "-1", table: "todos" })).body.errors!.table);
    assert.ok((await get({ query: ok, offset: "-1", where: "id = 1" })).body.errors!.where);
    assert.ok((await get({ query: ok, offset: "-1", subset__limit: "5" })).body.errors!.subset);
    assert.ok((await get({ query: ok, offset: "-1", log: "changes_only" })).body.errors!.log);

    const bad = async (query: string, pattern: RegExp, params: Record<string, string> = {}) => {
      const res = await get({ query, offset: "-1", ...params });
      assert.equal(res.status, 400, query);
      assert.match(res.body.errors!.query![0]!, pattern, query);
    };
    await bad(`SELECT * FROM "${s}".todos t RIGHT JOIN "${s}".users u ON u.id = t.user_id`, /RIGHT/);
    await bad(`SELECT t.id FROM "${s}".todos t JOIN "${s}".nope u ON u.id = t.user_id`, /does not exist/);
    await bad(`SELECT t.id FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id WHERE u.name = $1`, /No value was given/);
    await bad(`SELECT t.id FROM "${s}".todos t JOIN "${s}".users u ON u.name = t.user_id`, /Postgres rejected the query/);
    await bad(`SELECT t.id FROM "${s}".todos t; DROP TABLE "${s}".users`, /./);
    await bad(`SELECT t.id FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id WHERE t.title = pg_read_file('/etc/passwd')`, /pg_read_file/);

    const post = await fetch(h.joinUrl(ok, { offset: "-1" }), { method: "POST", body: "{}" });
    assert.equal(post.status, 405);

    // None of the rejected requests left a shape or a publication entry behind.
    const live = h.electric.joinManager!.listShapes().map((sh) => sh.source.sql);
    assert.ok(!live.some((sql) => sql.includes("pg_read_file") || sql.includes("RIGHT JOIN")));
  });

  it("accepts only parameter numbers as parameter names", async () => {
    // With `__proto__` as a name, the values would end up inherited instead of stored. The
    // planner would read them, the request cache would not, and two requests for different
    // users would share one cached shape.
    const query = `SELECT t.id, u.name FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id WHERE u.name = $1 AND t.done = $2`;
    const get = async (extra: Record<string, string>) => {
      const res = await fetch(h.joinUrl(query, { offset: "-1", ...extra }));
      const text = await res.text();
      return { status: res.status, handle: res.headers.get("electric-handle"), text };
    };
    const before = h.electric.joinManager!.shapeCount;
    const refused: Array<Record<string, string>> = [
      { params: `{"__proto__":{"1":"ann"},"2":"false"}` },
      { params: `{"__proto__":{"1":"bob"},"2":"false"}` },
      { "params[__proto__]": "x", "params[1]": "ann", "params[2]": "false" },
      { "params.constructor": "x", "params[1]": "ann", "params[2]": "false" },
      { params: `{"1":"ann","2":"false","toString":"x"}` },
      { "params[01]": "ann", "params[2]": "false" },
    ];
    for (const extra of refused) {
      const res = await get(extra);
      assert.equal(res.status, 400, JSON.stringify(extra));
      assert.match(res.text, /parameter names must be numbers/, JSON.stringify(extra));
    }
    assert.equal(h.electric.joinManager!.shapeCount, before, "no shape was made or shared");

    // Different values still mean different shapes, in both ways of passing them.
    const names = (await h.rows(`SELECT DISTINCT u.name FROM "${s}".users u JOIN "${s}".todos t ON t.user_id = u.id ORDER BY 1`)).map((r) => r.name!);
    const one = names[0]!;
    const other = names[1] ?? "nobody";
    const expected = async (name: string) =>
      canonicalRows(await h.rows(query.replace("$1", `'${name}'`).replace("$2", "false")), ["id", "name"]);
    const a = await h.readLog(query, { params: JSON.stringify({ "1": one, "2": "false" }) });
    const b = await h.readLog(query, { "params[1]": other, "params[2]": "false" });
    assert.notEqual(a.handle, b.handle);
    assert.deepEqual(canonicalRows(a.rows.values(), ["id", "name"]), await expected(one));
    assert.deepEqual(canonicalRows(b.rows.values(), ["id", "name"]), await expected(other));
    assert.ok((await expected(one)).length > 0);
  });

  it("refuses a table that others inherit from, and takes the children on their own", async () => {
    await h.exec(`
      CREATE TABLE "${s}".vehicle (id int PRIMARY KEY, owner int, label text);
      CREATE TABLE "${s}".truck (load int, PRIMARY KEY (id)) INHERITS ("${s}".vehicle);
      INSERT INTO "${s}".vehicle VALUES (1, 1, 'bike');
      INSERT INTO "${s}".truck VALUES (2, 1, 'rig', 40);
    `);
    // Postgres returns the truck for a query on vehicle, but its changes arrive as "truck".
    const parent = `SELECT v.id, v.label, u.name FROM "${s}".vehicle v JOIN "${s}".users u ON u.id = v.owner`;
    assert.equal((await h.rows(parent)).length, 2);
    for (const query of [
      parent,
      `SELECT u.id, v.id AS vid FROM "${s}".users u JOIN "${s}".vehicle v ON v.owner = u.id`,
    ]) {
      const res = await fetch(h.joinUrl(query, { offset: "-1" }));
      assert.equal(res.status, 400);
      assert.match(
        ((await res.json()) as { errors: { query: string[] } }).errors.query[0]!,
        /"vehicle" has child tables that inherit from it/
      );
    }

    const child = `SELECT v.id, v.label, v.load, u.name FROM "${s}".truck v JOIN "${s}".users u ON u.id = v.owner`;
    const first = await h.readLog(child);
    assert.deepEqual([...first.rows.values()].map((r) => `${r.id}:${r.label}:${r.load}`), ["2:rig:40"]);
    await h.exec(`UPDATE "${s}".truck SET label = 'big rig', load = 44`);
    await h.settle();
    const log = await h.readLog(child);
    assert.deepEqual([...log.rows.values()].map((r) => `${r.id}:${r.label}:${r.load}`), ["2:big rig:44"]);
    assert.equal(log.handle, first.handle);
  });

  it("turns TRUNCATE and schema changes into 409 must-refetch, and clients recover", async () => {
    await h.exec(`
      CREATE TABLE "${s}".p (id int PRIMARY KEY, v text);
      CREATE TABLE "${s}".c (id int PRIMARY KEY, p_id int, v text);
      INSERT INTO "${s}".p VALUES (1, 'a'), (2, 'b');
      INSERT INTO "${s}".c VALUES (1, 1, 'x'), (2, 2, 'y');
    `);
    const query = `SELECT c.id, c.v, p.v AS pv FROM "${s}".c c JOIN "${s}".p p ON p.id = c.p_id`;
    const oracle = `${query} ORDER BY 1`;
    const cols = ["id", "v", "pv"];
    const shape = liveShape(query);
    await shape.rows;
    const before = await h.readLog(query);

    await h.exec(`TRUNCATE "${s}".c`);
    await waitFor(
      () => !h.electric.joinManager!.getByHandle(before.handle) || h.electric.joinManager!.getByHandle(before.handle)!.isInvalidated,
      "the truncate to invalidate the shape"
    );
    const stale = await fetch(h.joinUrl(query, { offset: before.offset, handle: before.handle }));
    assert.equal(stale.status, 409);
    const replacement = stale.headers.get("electric-handle");
    assert.ok(replacement && replacement !== before.handle);
    assert.deepEqual(await stale.json(), [{ headers: { control: "must-refetch" } }]);

    await h.exec(`INSERT INTO "${s}".c VALUES (3, 1, 'z')`);
    await expectLive(shape, oracle, cols);
    assert.equal(shape.currentRows.length, 1);

    // A new column changes what `SELECT *` would mean, so the shape is rebuilt.
    const afterTruncate = await h.readLog(query);
    assert.equal(afterTruncate.handle, replacement);
    await h.exec(`ALTER TABLE "${s}".p ADD COLUMN extra int; UPDATE "${s}".p SET extra = 1 WHERE id = 1`);
    await waitFor(
      () => h.electric.joinManager!.getByHandle(afterTruncate.handle)?.isInvalidated !== false,
      "the schema change to invalidate the shape"
    );
    await h.exec(`UPDATE "${s}".p SET v = 'A' WHERE id = 1`);
    await expectLive(shape, oracle, cols);
    assert.equal(shape.currentRows[0]!.pv, "A");
  });

  it("deletes a join shape on request", async () => {
    const query = `SELECT t.id, u.id AS uid FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id WHERE t.id > 0`;
    const first = await h.readLog(query);
    const del = await fetch(h.joinUrl(query), { method: "DELETE" });
    assert.equal(del.status, 202);
    assert.equal((await fetch(h.joinUrl(query), { method: "DELETE" })).status, 404);
    const again = await h.readLog(query);
    assert.notEqual(again.handle, first.handle);
    const byHandle = await fetch(`${h.electric.url}/v1/join?handle=${again.handle}`, { method: "DELETE" });
    assert.equal(byHandle.status, 202);
  });

  it("checks the secret first and refuses joins when only shapes are authorized", async () => {
    const query = `SELECT t.id FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id WHERE t.id > 1`;
    const shapesBefore = h.electric.joinManager!.shapeCount;
    const fallback = async () => new Response("fallback", { status: 418 });
    const url = (extra = "") =>
      `http://test/v1/join?offset=-1&query=${encodeURIComponent(query)}${extra}`;

    const secured = createJoinHttpHandler({
      joinManager: h.electric.joinManager!,
      fallback,
      secret: "s3cret",
    });
    assert.equal((await secured(new Request(url()))).status, 401);
    assert.equal((await secured(new Request(url("&secret=nope")))).status, 401);
    assert.equal(h.electric.joinManager!.shapeCount, shapesBefore, "no shape before the secret check");
    assert.equal((await secured(new Request("http://test/v1/shape?table=x&offset=-1"))).status, 418);

    const shapeAuthOnly = createJoinHttpHandler({
      joinManager: h.electric.joinManager!,
      fallback,
      refuseWithoutAuthorizer: true,
    });
    assert.equal((await shapeAuthOnly(new Request(url()))).status, 403);
    assert.equal(h.electric.joinManager!.shapeCount, shapesBefore);

    const seen: string[] = [];
    const authorized = createJoinHttpHandler({
      joinManager: h.electric.joinManager!,
      fallback,
      secret: "s3cret",
      refuseWithoutAuthorizer: true,
      authorize: (_req, q) => {
        seen.push(q.sql);
        return q.sql.includes("users") ? null : new Response("no", { status: 403 });
      },
    });
    const ok = await authorized(
      new Request(url(), { headers: { authorization: "Bearer s3cret" } })
    );
    assert.equal(ok.status, 200);
    assert.deepEqual(seen, [query]);
    const denied = await authorized(
      new Request(
        `http://test/v1/join?offset=-1&secret=s3cret&query=${encodeURIComponent(`SELECT a.id FROM "${s}".todos a JOIN "${s}".todos b ON b.id = a.id`)}`
      )
    );
    assert.equal(denied.status, 403);

    // Deleting by handle is authorized against the query that made the shape.
    const handle = ok.headers.get("electric-handle")!;
    const guarded = createJoinHttpHandler({
      joinManager: h.electric.joinManager!,
      fallback,
      authorize: (_req, q) => {
        seen.push(`delete:${q.sql}`);
        return new Response("no", { status: 403 });
      },
    });
    const refused = await guarded(
      new Request(`http://test/v1/join?handle=${handle}`, { method: "DELETE" })
    );
    assert.equal(refused.status, 403);
    assert.equal(seen[seen.length - 1], `delete:${query}`);
    assert.equal(h.electric.joinManager!.getByHandle(handle)!.isInvalidated, false);
    const unknown = await guarded(
      new Request(`http://test/v1/join?handle=nope`, { method: "DELETE" })
    );
    assert.equal(unknown.status, 404);
  });

  it("deletes only the shape of the query a request was authorized for", async () => {
    const mine = `SELECT t.id FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id WHERE u.id = 1`;
    const theirs = `SELECT t.id FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id WHERE u.id = 2`;
    const manager = h.electric.joinManager!;
    const handler = createJoinHttpHandler({
      joinManager: manager,
      fallback: async () => new Response("fallback", { status: 418 }),
      allowShapeDeletion: true,
      // This caller may only touch the first query.
      authorize: (_req, q) => (q.sql === mine ? null : new Response("no", { status: 403 })),
    });
    const del = (query: string, handle: string) =>
      handler(
        new Request(
          `http://test/v1/join?query=${encodeURIComponent(query)}&handle=${handle}`,
          { method: "DELETE" }
        )
      );
    const myHandle = (await h.readLog(mine)).handle;
    const theirHandle = (await h.readLog(theirs)).handle;

    assert.equal((await del(theirs, theirHandle)).status, 403);
    assert.equal((await del(mine, theirHandle)).status, 400, "the handle is not this query's");

    // Two requests at once for the authorized query, one of them with the other shape's handle.
    // Both find the query's shape before either deletes anything.
    const [own, other] = await Promise.all([del(mine, myHandle), del(mine, theirHandle)]);
    assert.equal(own.status, 202);
    assert.equal(other.status, 400);
    assert.equal(manager.getByHandle(myHandle), undefined);
    assert.equal(manager.getByHandle(theirHandle)?.isInvalidated, false, "the other shape is untouched");

    // With the authorized query's shape gone, its handle and the other one are both refused.
    assert.equal((await del(mine, theirHandle)).status, 404);
    assert.equal((await del(mine, myHandle)).status, 404);
    assert.equal(manager.getByHandle(theirHandle)?.isInvalidated, false);
    assert.equal((await h.readLog(theirs)).handle, theirHandle);
  });

  it("types decimal literals as Postgres does", async () => {
    const query = `SELECT t.id, u.name FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id WHERE t.id / 2.0 >= 5.5 AND t.id / 2 <= 6 AND t.id - 10 > 1e-400 AND t.id <> 11.00000000000000000001`;
    const log = await h.readLog(query);
    const expected = await h.rows(`${query} ORDER BY 1`);
    assert.ok(expected.length > 0 && expected.some((r) => Number(r.id) % 2 === 1));
    assert.deepEqual(
      canonicalRows(log.rows.values(), ["id", "name"]),
      canonicalRows(expected, ["id", "name"])
    );
  });

  it("groups mixed operators as Postgres does, or asks for parentheses", async () => {
    await h.exec(
      `INSERT INTO "${s}".todos VALUES (70, 1, 'a', true), (71, 1, 'b', false), (72, 1, 'ab', true), (73, 1, 'c', false)`
    );
    try {
      const where = (condition: string) =>
        `SELECT t.id, u.name FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id WHERE t.id >= 70 AND t.id <= 73 AND ${condition}`;
      const ids = async (query: string) => (await h.rows(`${query} ORDER BY 1`)).map((r) => r.id);

      // Left to right is also how Postgres reads these.
      const seen = new Set<string>();
      for (const condition of [
        "t.id IN (70, 71) = t.done",
        "t.id BETWEEN 71 AND 72 = t.done",
        "t.title LIKE 'a%' = t.done",
        "t.title || 'x' LIKE 'a' || '%' = t.done",
        "t.done = false IS NOT TRUE",
        "t.id > 71 IS DISTINCT FROM t.done",
        "t.done = (false IN (true, false))",
        "(t.done = false) IN (true, false)",
      ]) {
        const expected = await ids(where(condition));
        const log = await h.readLog(where(condition));
        assert.deepEqual([...log.rows.values()].map((r) => r.id).sort(), expected, condition);
        seen.add(expected.join());
      }
      assert.ok(seen.size > 3, "the conditions tell rows apart");

      // Postgres reads this as `t.done = (false IN (true, false))`. Left to right it would be
      // `(t.done = false) IN (true, false)`, which is true for every row.
      const mixed = where("t.done = false IN (true, false)");
      assert.deepEqual(await ids(mixed), ["70", "72"]);
      assert.deepEqual(await ids(where("(t.done = false) IN (true, false)")), ["70", "71", "72", "73"]);
      const res = await fetch(h.joinUrl(mixed, { offset: "-1" }));
      assert.equal(res.status, 400);
      assert.match(
        ((await res.json()) as { errors: { query: string[] } }).errors.query[0]!,
        /^= followed by IN needs parentheses/
      );
    } finally {
      await h.exec(`DELETE FROM "${s}".todos WHERE id BETWEEN 70 AND 73`);
    }
  });

  it("reads the string escapes it accepts as Postgres does and refuses the rest", async () => {
    const literal = String.raw`E'a\nb\t\\x41\'\q\xg'`;
    await h.exec(`INSERT INTO "${s}".todos VALUES (60, 1, ${literal}, false), (61, 1, 'x41', false), (62, 1, 'A', false)`);
    try {
      const query = `SELECT t.id, u.name FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id WHERE t.title = ${literal} OR t.title = 'C:\\x41'`;
      const log = await h.readLog(query);
      assert.deepEqual([...log.rows.values()].map((r) => r.id), ["60"]);
      assert.deepEqual(
        canonicalRows(log.rows.values(), ["id", "name"]),
        canonicalRows(await h.rows(query), ["id", "name"])
      );

      // Postgres reads E'\x41' as 'A' (row 62). Passed on as 'x41' it would return row 61.
      const hex = `SELECT t.id, u.name FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id WHERE t.title = E'\\x41'`;
      assert.deepEqual((await h.rows(hex)).map((r) => r.id), ["62"]);
      const res = await fetch(h.joinUrl(hex, { offset: "-1" }));
      assert.equal(res.status, 400);
      assert.match(
        ((await res.json()) as { errors: { query: string[] } }).errors.query[0]!,
        /escape \\x in an E'\.\.\.' string is not supported/
      );
    } finally {
      await h.exec(`DELETE FROM "${s}".todos WHERE id IN (60, 61, 62)`);
    }
  });

  it("keeps apart tables whose quoted names differ only in where the dot is", async () => {
    // Joined with a dot, both names read `<schema>.a.b`.
    await h.exec(`
      CREATE SCHEMA "${s}.a";
      CREATE TABLE "${s}"."a.b" (id int PRIMARY KEY, v text);
      CREATE TABLE "${s}.a".b (id int PRIMARY KEY, v text);
      INSERT INTO "${s}"."a.b" VALUES (1, 'left');
      INSERT INTO "${s}.a".b VALUES (1, 'right');
    `);
    try {
      const query = `SELECT x.id, x.v, y.v AS w FROM "${s}"."a.b" x JOIN "${s}.a".b y ON y.id = x.id`;
      const view = (log: { rows: Map<string, RowData> }) =>
        [...log.rows.values()].map((r) => `${r.id}:${r.v}:${r.w}`);
      const first = await h.readLog(query);
      assert.deepEqual(view(first), ["1:left:right"]);
      const published = await h.rows(
        `SELECT schemaname || '/' || tablename AS t FROM pg_publication_tables
         WHERE schemaname IN ('${s}', '${s}.a') AND tablename IN ('a.b', 'b') ORDER BY 1`
      );
      assert.deepEqual(published.map((r) => r.t), [`${s}.a/b`, `${s}/a.b`]);

      // One change per table, each in its own transaction: both must reach the shape.
      await h.exec(`UPDATE "${s}"."a.b" SET v = 'LEFT'`);
      await h.settle();
      let log = await h.readLog(query);
      assert.deepEqual(view(log), ["1:LEFT:right"]);
      await h.exec(`UPDATE "${s}.a".b SET v = 'RIGHT'`);
      await h.settle();
      log = await h.readLog(query);
      assert.deepEqual(view(log), ["1:LEFT:RIGHT"]);
      assert.equal(log.handle, first.handle);
      assert.deepEqual(h.shapeErrors, []);
    } finally {
      await h.exec(`DROP SCHEMA "${s}.a" CASCADE; DROP TABLE "${s}"."a.b"`);
    }
  });

  it("follows generated columns and array-typed keys", async () => {
    await h.exec(`
      CREATE TABLE "${s}".priced (id int PRIMARY KEY, base int NOT NULL, doubled int GENERATED ALWAYS AS (base * 2) STORED, owner int);
      CREATE TABLE "${s}".paths (path int[] PRIMARY KEY, owner int, label text);
      INSERT INTO "${s}".priced VALUES (1, 5, DEFAULT, 1), (2, 7, DEFAULT, 2);
      INSERT INTO "${s}".paths VALUES ('{1,2}', 1, 'a'), ('{3}', 2, 'b');
    `);
    const generated = `SELECT p.id, p.doubled, u.name FROM "${s}".priced p JOIN "${s}".users u ON u.id = p.owner WHERE p.doubled > 4`;
    const joined = `SELECT u.id, u.name, p.doubled FROM "${s}".users u JOIN "${s}".priced p ON p.owner = u.id`;
    const arrays = `SELECT p.path, p.label, u.name FROM "${s}".paths p JOIN "${s}".users u ON u.id = p.owner`;
    const handles = new Map<string, string>();
    const check = async () => {
      await h.settle();
      for (const [query, cols] of [
        [generated, ["id", "doubled", "name"]],
        [joined, ["id", "name", "doubled"]],
        [arrays, ["path", "label", "name"]],
      ] as const) {
        const log = await h.readLog(query);
        if (!handles.has(query)) handles.set(query, log.handle);
        assert.equal(log.handle, handles.get(query), "the shape was not rebuilt");
        assert.deepEqual(
          canonicalRows(log.rows.values(), [...cols]),
          canonicalRows(await h.rows(query), [...cols]),
          query
        );
      }
    };
    await check();
    // Only `base` changes in the replicated row. `doubled` follows it in Postgres.
    await h.exec(`UPDATE "${s}".priced SET base = 50 WHERE id = 1`);
    await check();
    await h.exec(`UPDATE "${s}".priced SET base = 1 WHERE id = 2`);
    await check();
    await h.exec(`UPDATE "${s}".paths SET label = 'A' WHERE path = '{1,2}'; UPDATE "${s}".users SET name = initcap(name)`);
    await check();
    await h.exec(`UPDATE "${s}".paths SET path = '{9,9}' WHERE path = '{3}'; DELETE FROM "${s}".paths WHERE path = '{1,2}'`);
    await check();
    assert.deepEqual(h.shapeErrors, []);

    const res = await fetch(
      h.joinUrl(`SELECT u.id, p.id AS pid FROM "${s}".users u JOIN "${s}".priced p ON p.doubled = u.id`, { offset: "-1" })
    );
    assert.equal(res.status, 400);
    assert.match(((await res.json()) as { errors: { query: string[] } }).errors.query[0]!, /Generated column/);
  });

  it("finds the rows a change reaches under the collation of the joined column", async () => {
    // A case-insensitive column joined to a plain one: Postgres compares the two under the
    // column's collation, so 'ALICE' and 'alice' are joined.
    await h.exec(`
      CREATE COLLATION "${s}".ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
      CREATE TABLE "${s}".people (id int PRIMARY KEY, name text NOT NULL);
      CREATE TABLE "${s}".nicknames (id int PRIMARY KEY, name text COLLATE "${s}".ci NOT NULL, v int NOT NULL);
      INSERT INTO "${s}".people VALUES (1, 'ALICE'), (2, 'Bob'), (3, 'cy');
      INSERT INTO "${s}".nicknames VALUES (1, 'alice', 1), (2, 'BOB', 1);
    `);
    const query = `SELECT p.id, n.id AS nid, n.v FROM "${s}".people p JOIN "${s}".nicknames n ON p.name = n.name`;
    const cols = ["id", "nid", "v"];
    let handle = "";
    const check = async (rows: number) => {
      await h.settle();
      const log = await h.readLog(query);
      handle ||= log.handle;
      assert.equal(log.handle, handle, "the shape was not rebuilt");
      const expected = canonicalRows(await h.rows(query), cols);
      assert.equal(expected.length, rows);
      assert.deepEqual(canonicalRows(log.rows.values(), cols), expected);
    };
    await check(2);
    // Only `v` changes. The roots this row is joined to are found by its name, which differs
    // from theirs in case.
    await h.exec(`UPDATE "${s}".nicknames SET v = 2 WHERE id = 1`);
    await check(2);
    await h.exec(`UPDATE "${s}".nicknames SET name = 'bOb', v = 3 WHERE id = 2`);
    await check(2);
    await h.exec(`INSERT INTO "${s}".nicknames VALUES (3, 'CY', 7)`);
    await check(3);
    await h.exec(`DELETE FROM "${s}".nicknames WHERE id = 1`);
    await check(2);
    await h.exec(`UPDATE "${s}".nicknames SET name = 'Alice' WHERE id = 2`);
    await check(2);
    assert.deepEqual(h.shapeErrors, []);
  });

  it("ends running join queries when the runner closes", async () => {
    const runner = new PgJoinQueryRunner({ databaseUrl: LIVE_PG_URL, maxConnections: 2 });
    const started = Date.now();
    const running = runner.read((session) =>
      session.query({ sql: "SELECT pg_sleep(30)::text AS slept", params: [] })
    );
    const outcome = running.then(
      () => "finished",
      () => "ended"
    );
    await new Promise((r) => setTimeout(r, 300));
    await runner.close();
    assert.equal(await outcome, "ended");
    assert.ok(Date.now() - started < 5_000, "close() did not wait for the query");
    await assert.rejects(runner.read(async () => 1));
  });

  it("enforces the row limit against Postgres and keeps its connections usable", async () => {
    const manager = new JoinShapeManager({
      runner: new PgJoinQueryRunner({ databaseUrl: LIVE_PG_URL, maxConnections: 1 }),
      snapshotProvider: new PostgresSnapshotProvider(LIVE_PG_URL),
      maxRowsPerShape: 3,
      snapshotBatchSize: 2,
    });
    try {
      // todos and users already have REPLICA IDENTITY FULL from the tests above.
      await assert.rejects(
        manager.prepare(`SELECT a.id, b.id AS other FROM "${s}".todos a JOIN "${s}".todos b ON b.id >= a.id`, undefined, "default"),
        (err: unknown) => err instanceof JoinQueryError && /more than 3 rows/.test(err.message)
      );
      // The refused query stopped part-way through its result. The next one must still work.
      const small = await manager.prepare(
        `SELECT t.id, u.name FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id WHERE t.id = 11`,
        undefined,
        "default"
      );
      assert.equal(small.currentRows().length, 1);
      assert.equal(manager.shapeCount, 1);
    } finally {
      await manager.close();
    }
  });

  it("requires REPLICA IDENTITY FULL and survives a table that loses it", async () => {
    await h.exec(`
      CREATE TABLE "${s}".ri_a (id int PRIMARY KEY, v text);
      CREATE TABLE "${s}".ri_b (id int PRIMARY KEY, a_id int, v text);
      INSERT INTO "${s}".ri_a VALUES (1, 'a');
      INSERT INTO "${s}".ri_b VALUES (1, 1, 'b');
    `);
    const query = `SELECT b.id, a.v FROM "${s}".ri_b b JOIN "${s}".ri_a a ON a.id = b.a_id`;
    const log = await h.readLog(query);
    assert.equal(log.rows.size, 1);
    const [ident] = await h.rows(
      `SELECT relreplident::text AS r FROM pg_class WHERE oid = '"${s}".ri_a'::regclass`
    );
    assert.equal(ident!.r, "f", "the publication manager set REPLICA IDENTITY FULL");

    // Without old rows the engine cannot tell which rows a change touched. It gives the shape
    // up instead of guessing, and replication carries on for everything else.
    await h.exec(`ALTER TABLE "${s}".ri_a REPLICA IDENTITY DEFAULT; UPDATE "${s}".ri_a SET v = 'changed'`);
    await waitFor(
      () => h.electric.joinManager!.getByHandle(log.handle)?.isInvalidated !== false,
      "the shape to be given up"
    );
    const stale = await fetch(h.joinUrl(query, { offset: log.offset, handle: log.handle }));
    assert.equal(stale.status, 409);
    const fresh = await h.readLog(query);
    assert.deepEqual([...fresh.rows.values()].map((r) => r.v), ["changed"]);
  });
});

describe("Join shapes with a small budget for following changes", { skip: !pgAvailable }, () => {
  let h: JoinHarness;
  let s: string;

  before(async () => {
    h = await startJoinHarness("jbud", {}, { joins: { maxAffectedRoots: 5 } });
    s = h.schema;
    await h.exec(`
      CREATE TABLE "${s}".a (id int PRIMARY KEY, enabled boolean NOT NULL, v text);
      CREATE TABLE "${s}".b (id int PRIMARY KEY, a_id int, v text);
      INSERT INTO "${s}".a SELECT g, g = 7, 'a' || g FROM generate_series(1, 400) g;
    `);
  });

  after(async () => {
    await h?.stop();
  });

  it("stays equal to Postgres when a change reaches far more rows than it follows one by one", async () => {
    // Every row of b is joined to all 400 rows of a, of which the WHERE clause keeps one.
    const cross = `SELECT a.id, a.v, b.id AS bid, b.v AS bv FROM "${s}".a a JOIN "${s}".b b ON TRUE WHERE a.enabled`;
    const keyed = `SELECT a.id, a.v, b.v AS bv FROM "${s}".a a LEFT JOIN "${s}".b b ON b.a_id = a.id WHERE a.id % 3 = 0`;
    const handles = new Map<string, string>();
    const check = async (label: string) => {
      await h.settle();
      for (const [query, cols] of [
        [cross, ["id", "v", "bid", "bv"]],
        [keyed, ["id", "v", "bv"]],
      ] as const) {
        const log = await h.readLog(query);
        if (!handles.has(query)) handles.set(query, log.handle);
        assert.equal(log.handle, handles.get(query), `the shape was not rebuilt: ${label}`);
        assert.deepEqual(
          canonicalRows(log.rows.values(), [...cols]),
          canonicalRows(await h.rows(query), [...cols]),
          `${label}: ${query}`
        );
        assert.equal(
          h.electric.joinManager!.getByHandle(log.handle)!.currentRows().length,
          log.rows.size,
          `stored rows: ${label}`
        );
      }
      assert.deepEqual(h.shapeErrors.map((e) => e.message), [], label);
    };

    await check("empty b");
    await h.exec(`INSERT INTO "${s}".b VALUES (1, 3, 'one')`);
    await check("an insert that is joined to every row of a");
    await h.exec(`INSERT INTO "${s}".b SELECT g, g, 'b' || g FROM generate_series(2, 300) g`);
    await check("a transaction with hundreds of rows");
    await h.exec(`UPDATE "${s}".a SET v = v || '!' WHERE id % 2 = 0; UPDATE "${s}".b SET v = upper(v) WHERE id = 6`);
    await check("hundreds of root rows and one joined row");
    await h.exec(`UPDATE "${s}".a SET enabled = (id IN (8, 9)); DELETE FROM "${s}".b WHERE id > 4`);
    await check("rows leave and enter through the WHERE clause while most of b goes");
    await h.exec(`UPDATE "${s}".b SET v = 'small' WHERE id = 2`);
    await check("a small change afterwards");
    await h.exec(`DELETE FROM "${s}".b`);
    await check("b emptied");
  });
});

describe("Join shapes are opt-in", { skip: !pgAvailable }, () => {
  it("does not serve /v1/join unless enabled", async () => {
    const tag = `joff_${Date.now().toString(36)}`;
    const electric = await startElectricServer({
      listenHttp: false,
      databaseUrl: LIVE_PG_URL,
      slotName: `ets_slot_${tag}`,
      publicationName: `ets_pub_${tag}`,
    });
    try {
      assert.equal(electric.joinManager, undefined);
      const res = await electric.handler(
        new Request("http://test/v1/join?offset=-1&query=SELECT%201")
      );
      assert.equal(res.status, 404);
    } finally {
      await electric.stop();
      const admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
      await admin.connect();
      await admin.query(`SELECT pg_drop_replication_slot('ets_slot_${tag}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "ets_pub_${tag}"`).catch(() => {});
      await admin.close();
    }
  });
});
