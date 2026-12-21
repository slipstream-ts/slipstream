/**
 * Subquery shapes keep only the parents their own filter can match (#164).
 *
 * A shape `parent_id IN (SELECT id FROM parents WHERE owner = 1 AND ...)` keeps the parents
 * of owner 1 and skips every change to the others, also when the parent table has columns
 * Postgres may store out of line (TOAST). That rests on one fact about Postgres, checked
 * here against a real server: under REPLICA IDENTITY FULL an UPDATE logs the whole old row,
 * a large value it did not change included, so a parent that moves in from another owner
 * arrives complete although the shape never held it.
 */

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { startElectricServer, type RunningElectricServer } from "../src/http/server.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

interface ShapeMessage {
  key?: string;
  value?: { id?: string };
  headers?: { control?: string; operation?: string };
}

describe("Subquery shapes on a parent table with large text values (#164)", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36) + Math.floor(Math.random() * 1e4).toString(36);
  const schema = `ets_subq_${tag}`;
  const slotName = `ets_subq_slot_${tag}`;
  const pubName = `ets_subq_pub_${tag}`;
  const dir = mkdtempSync(path.join(tmpdir(), "ets-subq-"));
  const innerOf = (owner: number) =>
    `SELECT id FROM "${schema}".parents WHERE owner = ${owner} AND note LIKE 'keep%'`;
  const pathOf = (owner: number) =>
    `/v1/shape?table=${schema}.children&where=` +
    encodeURIComponent(`parent_id IN (${innerOf(owner)})`);
  let admin: PostgresWireClient;
  let server: RunningElectricServer | undefined;
  let handle = "";

  const q = (sql: string) => admin.query(sql);

  /** What a client that starts from nothing ends up holding: the `id` of every row. */
  const clientIds = async (owner: number): Promise<{ ids: number[]; handle: string }> => {
    const shapePath = pathOf(owner);
    const rows = new Map<string, number>();
    let res = await fetch(`${server!.url}${shapePath}&offset=-1`);
    for (let i = 0; i < 200; i++) {
      assert.equal(res.status, 200, await res.clone().text());
      const shapeHandle = res.headers.get("electric-handle") ?? "";
      const offset = res.headers.get("electric-offset") ?? "";
      const messages = (await res.json()) as ShapeMessage[];
      for (const m of messages) {
        if (!m.key) continue;
        if (m.headers?.operation === "delete") rows.delete(m.key);
        else if (m.value?.id !== undefined) rows.set(m.key, Number(m.value.id));
      }
      if (messages.some((m) => m.headers?.control === "up-to-date")) {
        return { ids: [...rows.values()].sort((a, b) => a - b), handle: shapeHandle };
      }
      res = await fetch(
        `${server!.url}${shapePath}&handle=${encodeURIComponent(shapeHandle)}&offset=${offset}`
      );
    }
    throw new Error("the shape never got up to date");
  };

  const postgresIds = async (owner: number): Promise<number[]> => {
    const [res] = await q(
      `SELECT id FROM "${schema}".children WHERE parent_id IN (${innerOf(owner)}) ORDER BY id`
    );
    return res!.rows.map((r) => Number(r.id));
  };

  /** Waits until a new client holds what Postgres returns, and returns it. */
  const settled = async (owner = 1, context = ""): Promise<number[]> => {
    const want = await postgresIds(owner);
    let got: number[] = [];
    for (let i = 0; i < 100; i++) {
      const client = await clientIds(owner);
      got = client.ids;
      if (owner === 1) handle = client.handle;
      if (JSON.stringify(got) === JSON.stringify(want)) return got;
      await sleep(50);
    }
    assert.deepEqual(got, want, `owner ${owner} ${context}`);
    return got;
  };

  /** The copy of a parent the shape keeps, as `owner:first letters of the note:its length`, or null. */
  const keptParent = (id: number): string | null => {
    const row = server!.liveQueryManager
      .getIvmStore()
      .getBaseRow(handle, `${schema}.parents`, `PK|D:${id}`);
    if (!row) return null;
    const note = String(row.note);
    return `${row.owner}:${note.slice(0, 5)}:${note.length}`;
  };

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await q(`CREATE SCHEMA "${schema}"`);
    await q(`CREATE TABLE "${schema}".parents (id int PRIMARY KEY, owner int NOT NULL, note text NOT NULL)`);
    // EXTERNAL: stored out of line and not compressed, so 20 kB is certain to be a TOAST value.
    await q(`ALTER TABLE "${schema}".parents ALTER COLUMN note SET STORAGE EXTERNAL`);
    await q(`CREATE TABLE "${schema}".children (id int PRIMARY KEY, parent_id int)`);
    await q(`
      INSERT INTO "${schema}".parents VALUES
        (1, 1, 'keep' || repeat('a', 20000)),
        (2, 2, 'keep' || repeat('b', 20000)),
        (3, 2, 'drop' || repeat('c', 20000)),
        (4, 3, 'keep' || repeat('d', 20000))
    `);
    await q(`
      INSERT INTO "${schema}".children
      SELECT p * 10 + n, p FROM generate_series(1, 4) p, generate_series(1, 2) n
    `);
    server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName: pubName,
      sqlitePath: path.join(dir, "shapes.sqlite"),
      ivmSqlitePath: path.join(dir, "ivm.sqlite"),
      livePollTimeoutMs: 300,
    });
    // A shape on the parents first: the server sets REPLICA IDENTITY FULL on a table when its
    // first shape is made, and the subquery shape below must be planned on that.
    const first = await fetch(`${server.url}/v1/shape?table=${schema}.parents&offset=-1`);
    assert.equal(first.status, 200, await first.text());
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await q(`SELECT pg_drop_replication_slot('${slotName}') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '${slotName}')`).catch(() => {});
    await q(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
    await q(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
    await admin?.close().catch(() => {});
    rmSync(dir, { recursive: true, force: true });
  });

  it("keeps only the parents of its owner", async () => {
    assert.deepEqual(await settled(), [11, 12]);
    assert.ok(keptParent(1), "the parent of owner 1 is not kept");
    for (const id of [2, 3, 4]) {
      assert.equal(keptParent(id), null, `parent ${id} of another owner is kept`);
    }
  });

  it("a parent that moves in with its large value untouched arrives complete", async () => {
    // The notes are not written, so the new row carries them as unchanged TOAST values.
    await q(`UPDATE "${schema}".parents SET owner = 1 WHERE id IN (2, 3)`);
    // Parent 2 ('keep...') brings its children, parent 3 ('drop...') does not: both need the note.
    assert.deepEqual(await settled(), [11, 12, 21, 22]);
    assert.equal(keptParent(2), "1:keepb:20004");
    assert.equal(keptParent(3), "1:dropc:20004");
  });

  it("changes to parents of other owners are skipped, and later moves still match Postgres", async () => {
    await q(`UPDATE "${schema}".parents SET note = 'keep' || repeat('e', 20000) WHERE id = 4`);
    await q(`UPDATE "${schema}".parents SET owner = 2 WHERE id = 1`);
    assert.deepEqual(await settled(), [21, 22]);
    assert.equal(keptParent(1), null);
    assert.equal(keptParent(4), null);
    // Only the note changes: the children of parent 3 come in.
    await q(`UPDATE "${schema}".parents SET note = 'keep' || repeat('f', 20000) WHERE id = 3`);
    assert.deepEqual(await settled(), [21, 22, 31, 32]);
    // Parent 4 moves in with the note written while the shape was not looking at it.
    await q(`UPDATE "${schema}".parents SET owner = 1 WHERE id = 4`);
    assert.deepEqual(await settled(), [21, 22, 31, 32, 41, 42]);
    await q(`DELETE FROM "${schema}".parents WHERE id = 2`);
    await q(`UPDATE "${schema}".parents SET owner = 9, id = 40 WHERE id = 4`);
    assert.deepEqual(await settled(), [31, 32]);
  });

  it("random changes to parents and children keep every owner's shape equal to Postgres", async () => {
    const seed = Number(process.env.SUBQUERY_PARTITION_SEED ?? 20261216);
    const steps = Number(process.env.SUBQUERY_PARTITION_STEPS ?? 120);
    let state = seed >>> 0;
    const rnd = (n: number): number => {
      state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
      return Math.floor((state / 0x100000000) * n);
    };
    const owners = [1, 2, 3];
    const parents = `"${schema}".parents`;
    const kids = `"${schema}".children`;
    // Large notes are TOAST values (20 kB, stored out of line), small ones are inline.
    const note = () =>
      `'${rnd(3) === 0 ? "drop" : "keep"}' || repeat('${"ghijk"[rnd(5)]}', ${rnd(3) === 0 ? 10 : 20000})`;
    await q(`TRUNCATE ${parents}, ${kids}`);
    await q(`
      INSERT INTO ${parents} SELECT g, 1 + g % 4, 'keep' || repeat('z', 20000) FROM generate_series(1, 12) g;
      INSERT INTO ${kids} SELECT g, 1 + g % 14 FROM generate_series(1, 40) g;
    `);
    // A truncate starts the shapes over; from here on they must follow without that.
    for (const owner of owners) await settled(owner, "after the reset");
    const handles = new Map<number, string>();
    for (const owner of owners) handles.set(owner, (await clientIds(owner)).handle);
    let nextParent = 100;
    const one = (): string => {
      const id = 1 + rnd(14);
      switch (rnd(9)) {
        case 0:
        case 1:
        case 2:
          return `UPDATE ${parents} SET owner = ${1 + rnd(4)} WHERE id = ${id}`;
        case 3:
          return `UPDATE ${parents} SET note = ${note()} WHERE id = ${id}`;
        case 4:
          return `UPDATE ${parents} SET owner = ${1 + rnd(4)}, note = ${note()} WHERE id = ${id}`;
        case 5:
          return `UPDATE ${kids} SET parent_id = ${1 + rnd(14)} WHERE id = ${1 + rnd(40)}`;
        case 6:
          return `DELETE FROM ${parents} WHERE id = ${id}`;
        case 7:
          return `INSERT INTO ${parents} VALUES (${id}, ${1 + rnd(4)}, ${note()}) ON CONFLICT (id) DO NOTHING`;
        default: {
          // A new primary key for a parent, and children that follow it.
          const to = nextParent++;
          return `UPDATE ${parents} SET id = ${to} WHERE id = ${id}; UPDATE ${kids} SET parent_id = ${to} WHERE parent_id = ${id} AND id % 2 = 0`;
        }
      }
    };
    for (let step = 1; step <= steps; step++) {
      // One statement, or several in one transaction.
      const statements = Array.from({ length: rnd(4) === 0 ? 2 + rnd(4) : 1 }, one);
      await q(`BEGIN; ${statements.join("; ")}; COMMIT`);
      for (const owner of owners) {
        await settled(owner, `at step ${step} of seed ${seed}: ${statements.join("; ").slice(0, 400)}`);
      }
    }
    // A last change that every shape must show: once it has arrived, all the commits before
    // it have been applied, so this comparison is of the final state.
    await q(`
      INSERT INTO ${parents} SELECT 900 + g, g, 'keep' || repeat('y', 20000) FROM generate_series(1, 3) g;
      INSERT INTO ${kids} SELECT 900 + g, 900 + g FROM generate_series(1, 3) g;
    `);
    for (const owner of owners) {
      const ids = await settled(owner, `at the end of seed ${seed}`);
      assert.ok(ids.includes(900 + owner));
      assert.equal(
        (await clientIds(owner)).handle,
        handles.get(owner),
        `the shape of owner ${owner} was started over`
      );
      // Only this owner's parents are kept.
      const [kept] = await q(`SELECT id FROM ${parents} WHERE owner <> ${owner} ORDER BY id`);
      for (const row of kept!.rows) {
        assert.equal(
          server!.liveQueryManager
            .getIvmStore()
            .getBaseRow(handles.get(owner)!, `${schema}.parents`, `PK|D:${row.id}`),
          null,
          `the shape of owner ${owner} keeps parent ${row.id} of another owner`
        );
      }
    }
  });
});
