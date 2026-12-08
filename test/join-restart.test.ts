/**
 * Join shapes across a server restart, against a real PostgreSQL server.
 *
 * With a store on disk a join shape keeps its handle and its log. The next process runs the
 * query once and appends only what changed while the server was away, so a client continues
 * from its offset instead of syncing again.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { Shape, ShapeStream } from "../src/client/shape-stream.ts";
import { joinStorePathFor } from "../src/join/join-manager.ts";
import type { RowData } from "../src/types.ts";
import {
  canonicalRows,
  startJoinHarness,
  waitFor,
  type JoinHarness,
  type JoinLog,
} from "./join-harness.ts";
import { probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();

describe("Join shapes across a restart", { skip: !pgAvailable }, () => {
  let h: JoinHarness;
  let s: string;

  const INNER = () =>
    `SELECT t.id, t.title, u.name FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id`;
  const LEFT = () =>
    `SELECT u.id, u.name, t.title FROM "${s}".users u LEFT JOIN "${s}".todos t ON t.user_id = u.id AND t.done`;
  const PARAM = () =>
    `SELECT t.id, t.title, u.name FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id WHERE u.name <> $1`;
  const COLUMNS: Record<string, string[]> = {
    inner: ["id", "title", "name"],
    left: ["id", "name", "title"],
    param: ["id", "title", "name"],
  };

  async function expectEqual(log: JoinLog, sql: string, columns: string[], what: string) {
    assert.deepEqual(
      canonicalRows(log.rows.values(), columns),
      canonicalRows(await h.rows(sql), columns),
      what
    );
  }

  before(async () => {
    h = await startJoinHarness("jrs", {}, { persist: true });
    s = h.schema;
    await h.exec(`
      CREATE TABLE "${s}".users (id int PRIMARY KEY, name text NOT NULL, note text);
      CREATE TABLE "${s}".todos (id int PRIMARY KEY, user_id int, title text, done boolean NOT NULL DEFAULT false);
      INSERT INTO "${s}".users VALUES (1, 'ann', NULL), (2, 'bob', NULL), (3, 'cy', NULL);
      INSERT INTO "${s}".todos VALUES (10, 1, 'milk', true), (11, 1, 'eggs', false), (12, 2, 'tea', true), (13, NULL, 'lost', false);
    `);
  });

  after(async () => {
    await h?.stop();
  });

  it("keeps handles and offsets and delivers only what changed while stopped", async () => {
    const paramSql = PARAM().replace("$1", "'bob'");
    const before = {
      inner: await h.readLog(INNER()),
      left: await h.readLog(LEFT()),
      param: await h.readLog(PARAM(), { "params[1]": "bob" }),
    };
    await expectEqual(before.inner, INNER(), COLUMNS.inner!, "inner before");

    // A live client that stays connected to the same address across the restart.
    const abort = new AbortController();
    const refetches: unknown[] = [];
    const stream = new ShapeStream({
      url: `${h.electric.url}/v1/join`,
      params: { query: INNER() },
      signal: abort.signal,
    });
    stream.subscribe((messages) => {
      for (const m of messages as Array<{ headers: { control?: string } }>) {
        if (m.headers.control === "must-refetch") refetches.push(m);
      }
    });
    const live = new Shape<RowData>(stream);
    await waitFor(() => live.currentRows.length === 3, "the live client's first sync");

    try {
      await h.restart(async () => {
        await h.exec(`
          INSERT INTO "${s}".todos VALUES (14, 3, 'jam', true);
          UPDATE "${s}".users SET name = 'ANN' WHERE id = 1;
          DELETE FROM "${s}".todos WHERE id = 12;
          UPDATE "${s}".todos SET id = 21 WHERE id = 11;
          UPDATE "${s}".users SET note = 'not read by any query' WHERE id = 2;
        `);
      });
      await h.settle();

      const after = {
        inner: await h.readLog(INNER(), {}, before.inner),
        left: await h.readLog(LEFT(), {}, before.left),
        param: await h.readLog(PARAM(), { "params[1]": "bob" }, before.param),
      };
      for (const name of ["inner", "left", "param"] as const) {
        assert.equal(after[name].handle, before[name].handle, `${name}: same handle`);
      }
      await expectEqual(after.inner, INNER(), COLUMNS.inner!, "inner continued from its offset");
      await expectEqual(after.left, LEFT(), COLUMNS.left!, "left continued from its offset");
      await expectEqual(after.param, paramSql, COLUMNS.param!, "param continued from its offset");

      // Only the difference was appended: todo 10 changed (its user was renamed), 12 went away,
      // 11 moved to 21, and 14 is new. Nothing is sent for the rows that stayed as they were.
      const ops = after.inner.messages
        .map((m) => m as { key?: string; headers: { operation?: string } })
        .filter((m) => m.headers.operation)
        .map((m) => `${m.headers.operation} ${m.key!.split("/").slice(1).join("/")}`)
        .sort();
      assert.deepEqual(ops, [
        `delete "11"/"1"`,
        `delete "12"/"2"`,
        `insert "14"/"3"`,
        `insert "21"/"1"`,
        `update "10"/"1"`,
      ]);

      // The stored log still replays from the start to the same result.
      await expectEqual(await h.readLog(INNER()), INNER(), COLUMNS.inner!, "inner from the start");
      await expectEqual(await h.readLog(LEFT()), LEFT(), COLUMNS.left!, "left from the start");

      // And the shapes are maintained again.
      await h.exec(`UPDATE "${s}".users SET name = 'cyd' WHERE id = 3; INSERT INTO "${s}".todos VALUES (15, 2, 'rice', true)`);
      await h.settle();
      const later = await h.readLog(INNER(), {}, after.inner);
      assert.equal(later.handle, before.inner.handle);
      await expectEqual(later, INNER(), COLUMNS.inner!, "inner after a change in the new process");

      const expected = canonicalRows(await h.rows(INNER()), COLUMNS.inner!);
      let actual: string[] = [];
      const asText = (rows: RowData[]) =>
        canonicalRows(
          rows.map((row) =>
            Object.fromEntries(Object.entries(row).map(([k, v]) => [k, v === null ? null : String(v)]))
          ),
          COLUMNS.inner!
        );
      await waitFor(
        () => {
          actual = asText(live.currentRows);
          return JSON.stringify(actual) === JSON.stringify(expected);
        },
        "the live client to catch up after the restart",
        20_000
      ).catch(() => assert.deepEqual(actual, expected, "live client differs from Postgres"));
      assert.equal(stream.shapeHandle, before.inner.handle, "the live client kept its shape");
      assert.deepEqual(refetches, [], "the live client was never told to start over");
      assert.deepEqual(h.shapeErrors.map((e) => e.message), []);
    } finally {
      abort.abort();
    }
  });

  it("appends nothing when nothing changed", async () => {
    const before = await h.readLog(INNER());
    await h.restart();
    await h.settle();
    const after = await h.readLog(INNER(), {}, before);
    assert.equal(after.handle, before.handle);
    assert.equal(after.offset, before.offset);
    assert.deepEqual(
      after.messages.filter((m) => (m as { headers: { operation?: string } }).headers.operation),
      []
    );
  });

  it("catches up on work that was still pending when the server stopped", async () => {
    const before = await h.readLog(LEFT());
    // No settle: the server is stopped right behind the writes, with these changes at best noted.
    await h.exec(`UPDATE "${s}".todos SET done = NOT done; UPDATE "${s}".users SET name = name || '!'`);
    await h.restart();
    await h.settle();
    const after = await h.readLog(LEFT(), {}, before);
    assert.equal(after.handle, before.handle);
    await expectEqual(after, LEFT(), COLUMNS.left!, "left after an abrupt stop");
    assert.deepEqual(h.shapeErrors.map((e) => e.message), []);
  });

  it("gives up a stored shape whose tables changed, and only that one", async () => {
    const star = `SELECT t.id AS todo, u.* FROM "${s}".todos t JOIN "${s}".users u ON u.id = t.user_id`;
    const kept = await h.readLog(INNER());
    const wide = await h.readLog(star);
    assert.ok("note" in wide.schema);

    await h.restart(async () => {
      await h.exec(`ALTER TABLE "${s}".users ADD COLUMN age int; INSERT INTO "${s}".todos VALUES (30, 1, 'salt', true)`);
    });
    await h.settle();

    // The query that names its columns is not affected by the new column.
    const keptAfter = await h.readLog(INNER(), {}, kept);
    assert.equal(keptAfter.handle, kept.handle);
    await expectEqual(keptAfter, INNER(), COLUMNS.inner!, "unaffected shape");

    // `u.*` now has one more column: the stored log no longer fits. The client is sent back to
    // the start and finds a new shape.
    const url = new URL(h.joinUrl(star, { offset: wide.offset, handle: wide.handle }));
    const res = await fetch(url);
    assert.equal(res.status, 409);
    const fresh = await h.readLog(star);
    assert.notEqual(fresh.handle, wide.handle);
    assert.ok("age" in fresh.schema);
    assert.equal(res.headers.get("electric-handle"), fresh.handle);
    assert.equal(
      h.shapeErrors.filter((e) => /changed while the server was stopped/.test(e.message)).length,
      1
    );
  });

  it("stores join shapes next to the main SQLite file", () => {
    assert.equal(joinStorePathFor("/data/shapes.sqlite"), "/data/shapes.joins.sqlite");
    assert.equal(joinStorePathFor("./data/shapes"), "./data/shapes.joins");
    assert.equal(joinStorePathFor(":memory:"), ":memory:");
    assert.equal(joinStorePathFor(undefined), ":memory:");
  });
});
