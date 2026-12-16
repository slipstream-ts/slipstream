/**
 * Tables Postgres cannot publish (#112): system catalogs, unlogged tables and temporary
 * tables. Their changes never reach logical replication, so the server refuses a shape or
 * a live query on one with a 400 that says why, instead of passing Postgres's own
 * "cannot add relation to publication" error through (which `/v1/query` answered with 500).
 *
 * The black-box version of these checks runs the real server against Postgres
 * (test/security/table-kinds.security.ts).
 */

import assert from "node:assert/strict";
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
