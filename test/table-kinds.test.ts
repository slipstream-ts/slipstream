/**
 * Kinds of table from #112 that the unified engine still got wrong.
 *
 * - Tables Postgres cannot publish: system catalogs, unlogged tables and temporary tables.
 *   Their changes never reach logical replication, so the server refuses a shape or a live
 *   query on one with a 400 that says why, instead of passing Postgres's own "cannot add
 *   relation to publication" error through (which `/v1/query` answered with 500).
 * - Tables without a key: equal rows are one row to a client, and that row must stay in a
 *   shape as long as Postgres still has a copy of it.
 *
 * The black-box version of these checks runs the real server against Postgres
 * (test/security/table-kinds.security.ts).
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { notSyncableMessage } from "../src/engine/key.ts";
import {
  notSyncableReason,
  PostgresSnapshotProvider,
  PostgresWireClient,
} from "../src/pg/wire.ts";
import { startElectricServer, type RunningElectricServer } from "../src/index.ts";
import type { RelationInfo } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

describe("which tables Postgres can publish (#112)", () => {
  it("follows is_publishable_class", () => {
    assert.equal(notSyncableReason(1259, "p"), "system"); // pg_class
    assert.equal(notSyncableReason(16383, "p"), "system");
    assert.equal(notSyncableReason(16384, "p"), undefined);
    assert.equal(notSyncableReason(20000, "u"), "unlogged");
    assert.equal(notSyncableReason(20000, "t"), "temporary");
    assert.equal(notSyncableReason(20000, "p"), undefined);
    // A catalog read that does not report an OID (a mock) is not taken for a system table.
    assert.equal(notSyncableReason(0, undefined), undefined);
  });

  it("says why in the 400 message", () => {
    const rel = (notSyncable?: RelationInfo["notSyncable"]): RelationInfo => ({
      oid: 1,
      schema: "public",
      table: "t",
      replicaIdentity: "d",
      columns: [],
      ...(notSyncable ? { notSyncable } : {}),
    });
    assert.match(notSyncableMessage(rel("system"))!, /"public"\."t" is a system table/);
    assert.match(notSyncableMessage(rel("unlogged"))!, /"public"\."t" is unlogged/);
    assert.match(notSyncableMessage(rel("temporary"))!, /"public"\."t" is a temporary table/);
    assert.equal(notSyncableMessage(rel()), undefined);
  });
});

const pgAvailable = await probeLivePostgres();

describe("live Postgres: tables that cannot be published are refused with 400 (#112)", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36);
  const unlogged = `tk_unlogged_${tag}`;
  const plain = `tk_plain_${tag}`;
  const slotName = `tk_slot_${tag}`;
  const pubName = `tk_pub_${tag}`;
  let admin: PostgresWireClient;
  let server: RunningElectricServer;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(
      `CREATE UNLOGGED TABLE "${unlogged}" (id int PRIMARY KEY, val text);
       INSERT INTO "${unlogged}" VALUES (1, 'a');
       CREATE TABLE "${plain}" (id int PRIMARY KEY, val text);
       INSERT INTO "${plain}" VALUES (1, 'a')`
    );
    server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName: pubName,
    });
  });

  after(async () => {
    await server?.stop();
    if (admin) {
      await admin.query(`DROP TABLE IF EXISTS "${unlogged}", "${plain}"`).catch(() => {});
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  const shape = async (table: string) => {
    const res = await fetch(`${server.url}/v1/shape?offset=-1&table=${encodeURIComponent(table)}`);
    return { status: res.status, body: await res.text() };
  };
  const query = async (sql: string) => {
    const res = await fetch(`${server.url}/v1/query?offset=-1&sql=${encodeURIComponent(sql)}`);
    return { status: res.status, body: await res.text() };
  };

  it("marks the catalog's own tables and unlogged tables", async () => {
    const provider = new PostgresSnapshotProvider(LIVE_PG_URL);
    try {
      assert.equal((await provider.getRelationInfo("pg_catalog", "pg_authid"))?.notSyncable, "system");
      assert.equal((await provider.getRelationInfo("public", unlogged))?.notSyncable, "unlogged");
      assert.equal((await provider.getRelationInfo("public", plain))?.notSyncable, undefined);
    } finally {
      await provider.close();
    }
  });

  const refused: Array<[string, string, RegExp]> = [
    ["a system catalog", "pg_catalog.pg_class", /is a system table/],
    ["the catalog of roles and password hashes", "pg_catalog.pg_authid", /is a system table/],
    ["an unlogged table", unlogged, /is unlogged/],
  ];

  for (const [label, name, why] of refused) {
    it(`${label}: a shape answers 400 and says why`, async () => {
      const res = await shape(name);
      assert.equal(res.status, 400, res.body);
      assert.match(res.body, why);
      assert.doesNotMatch(res.body, /cannot add relation/);
    });

    it(`${label}: a live query answers 400 and says why`, async () => {
      const res = await query(`SELECT * FROM ${name}`);
      assert.equal(res.status, 400, res.body);
      assert.match(res.body, why);
      assert.doesNotMatch(res.body, /cannot add relation/);
    });
  }

  it("a live query that joins a publishable table to an unpublishable one is refused too", async () => {
    const res = await query(`SELECT p.id FROM "${plain}" p JOIN "${unlogged}" u ON u.id = p.id`);
    assert.equal(res.status, 400, res.body);
    assert.match(res.body, /is unlogged/);
  });

  it("an ordinary table is still served on both routes", async () => {
    assert.equal((await shape(plain)).status, 200);
    assert.equal((await query(`SELECT * FROM "${plain}"`)).status, 200);
  });
});

describe("live Postgres: a table without a key keeps a row while Postgres has a copy (#112)", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36);
  const table = `tk_nokey_${tag}`;
  const slotName = `tk_nk_slot_${tag}`;
  const pubName = `tk_nk_pub_${tag}`;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "table-kinds-"));
  let admin: PostgresWireClient;
  let server: RunningElectricServer | undefined;

  const start = async () => {
    server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName: pubName,
      sqlitePath: path.join(dir, "shapes.sqlite"),
    });
  };

  /** A client of one shape: it follows the log and keeps the rows by key. */
  const client = { handle: "", offset: "-1", rows: new Map<string, Record<string, unknown>>(), keys: new Set<string>() };

  const poll = async (): Promise<void> => {
    for (;;) {
      const url = `${server!.url}/v1/shape?table=${table}&offset=${client.offset}` +
        (client.handle ? `&handle=${client.handle}` : "");
      const res = await fetch(url);
      assert.equal(res.status, 200, await res.clone().text());
      client.handle = res.headers.get("electric-handle")!;
      client.offset = res.headers.get("electric-offset")!;
      const messages = (await res.json()) as Array<{
        key?: string;
        value?: Record<string, unknown>;
        headers: { operation?: string; control?: string };
      }>;
      let upToDate = res.headers.has("electric-up-to-date");
      for (const m of messages) {
        if (m.headers.control === "up-to-date") upToDate = true;
        if (!m.key) continue;
        client.keys.add(m.key);
        if (m.headers.operation === "delete") client.rows.delete(m.key);
        else client.rows.set(m.key, { ...client.rows.get(m.key), ...m.value });
      }
      if (upToDate) return;
    }
  };

  /** Runs `sql`, then a marker insert, and follows the shape until the marker arrives. */
  let marker = 1000;
  const write = async (sql: string): Promise<void> => {
    const m = marker++;
    await admin.query(`${sql}; INSERT INTO "${table}" VALUES (${m}, 'marker')`);
    const deadline = Date.now() + 10_000;
    while (![...client.rows.values()].some((r) => String(r.a) === String(m))) {
      assert.ok(Date.now() < deadline, `marker ${m} never arrived`);
      await poll();
      await new Promise((r) => setTimeout(r, 50));
    }
  };

  const rowsShown = () =>
    [...client.rows.values()]
      .filter((r) => r.b !== "marker")
      .map((r) => `${r.a}:${r.b}`)
      .sort();

  const deleteOneCopy = (a: number) =>
    `DELETE FROM "${table}" WHERE ctid = (SELECT min(ctid) FROM "${table}" WHERE a = ${a})`;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(
      `CREATE TABLE "${table}" (a int, b text);
       INSERT INTO "${table}" VALUES (1, 'x'), (1, 'x'), (2, 'y')`
    );
    await start();
  });

  after(async () => {
    await server?.stop();
    if (admin) {
      await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it("shows equal rows as one row", async () => {
    await poll();
    assert.deepEqual(rowsShown(), ["1:x", "2:y"]);
  });

  it("keeps the row when one of two copies is deleted, and drops it with the last", async () => {
    await write(deleteOneCopy(1));
    assert.deepEqual(rowsShown(), ["1:x", "2:y"]);
    await write(deleteOneCopy(1));
    assert.deepEqual(rowsShown(), ["2:y"]);
  });

  it("follows copies through inserts and updates", async () => {
    await write(`INSERT INTO "${table}" VALUES (2, 'y')`);
    assert.deepEqual(rowsShown(), ["2:y"]);
    await write(`UPDATE "${table}" SET b = 'z' WHERE a = 2`);
    assert.deepEqual(rowsShown(), ["2:z"]);
    // One copy moves away: the other keeps the row.
    await write(`UPDATE "${table}" SET b = 'w' WHERE ctid = (SELECT min(ctid) FROM "${table}" WHERE a = 2)`);
    assert.deepEqual(rowsShown(), ["2:w", "2:z"]);
    await write(`UPDATE "${table}" SET b = 'z' WHERE b = 'w'`);
    assert.deepEqual(rowsShown(), ["2:z"]);
  });

  it("still counts the copies after a restart", async () => {
    await server!.stop();
    server = undefined;
    await start();
    await write(deleteOneCopy(2));
    assert.deepEqual(rowsShown(), ["2:z"]);
    await write(deleteOneCopy(2));
    assert.deepEqual(rowsShown(), []);
  });

  it("gives a client no key that is not a row's own", () => {
    for (const key of client.keys) assert.doesNotMatch(key, /#|live\//);
  });
});
