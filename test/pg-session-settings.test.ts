/**
 * Settings an operator attaches to the server's role or database (`ALTER ROLE ... SET`)
 * must not change what the server reads (issues #132 and #133).
 *
 * - A statement, transaction or idle-in-transaction timeout meant for the application
 *   is lifted on the server's connections: a first read that takes longer than it would
 *   otherwise be cancelled on every retry.
 * - The search path is fixed to `pg_catalog, public`, so a name without a schema means
 *   `public` for Postgres as it does for the rest of the server.
 *
 * The black-box version of these checks is test/security/session-settings.security.ts.
 */
import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import {
  PG_DISPLAY_SETTINGS,
  PostgresWireClient,
  parseServerVersionNum,
  pgSessionSettings,
} from "../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();

describe("session settings: server versions", () => {
  it("reads server_version as Postgres reports it at startup", () => {
    assert.equal(parseServerVersionNum("16.4 (Ubuntu 16.4-1.pgdg24.04+1)"), 160004);
    assert.equal(parseServerVersionNum("17.2"), 170002);
    assert.equal(parseServerVersionNum("17beta1"), 170000);
    assert.equal(parseServerVersionNum("18devel"), 180000);
    assert.equal(parseServerVersionNum("9.6.24"), 90624);
    assert.equal(parseServerVersionNum(""), undefined);
    assert.equal(parseServerVersionNum(undefined), undefined);
    assert.equal(parseServerVersionNum("unknown"), undefined);
  });

  it("lifts transaction_timeout only where Postgres has it (17 and later)", () => {
    assert.deepEqual(pgSessionSettings(160004), PG_DISPLAY_SETTINGS);
    assert.deepEqual(pgSessionSettings(undefined), PG_DISPLAY_SETTINGS);
    assert.ok(pgSessionSettings(170000).includes("SET transaction_timeout = 0"));
    assert.ok(pgSessionSettings(180001).includes("SET transaction_timeout = 0"));
  });
});

describe("session settings: a role that carries timeouts and a search path", { skip: !pgAvailable }, () => {
  const tag = `ss${process.pid}_${Date.now().toString(36)}`;
  const role = `${tag}_role`;
  const schema = `${tag}_other`;
  const table = `${tag}_t`;
  const password = `pw${tag}`;
  let admin: PostgresWireClient;
  let version = 0;

  function roleUrl(): string {
    const url = new URL(LIVE_PG_URL);
    url.username = role;
    url.password = password;
    return url.toString();
  }

  async function connectAsRole(withSettings: boolean): Promise<PostgresWireClient> {
    const client = PostgresWireClient.fromUrl(roleUrl(), false);
    await client.connect();
    if (withSettings) await client.applyDisplaySettings();
    return client;
  }

  async function value(client: PostgresWireClient, sql: string): Promise<string> {
    const results = await client.query(sql);
    const row = results[results.length - 1]!.rows[0]!;
    return String(Object.values(row)[0]);
  }

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    version = Number(await value(admin, "SHOW server_version_num"));
    await admin.query(`CREATE SCHEMA ${schema}`);
    await admin.query(`CREATE TABLE public.${table} (id int PRIMARY KEY)`);
    await admin.query(`INSERT INTO public.${table} SELECT generate_series(1, 3)`);
    await admin.query(`CREATE TABLE ${schema}.${table} (id int PRIMARY KEY)`);
    await admin.query(`INSERT INTO ${schema}.${table} SELECT generate_series(1, 7)`);
    await admin.query(`CREATE ROLE ${role} LOGIN SUPERUSER PASSWORD '${password}'`);
    const settings = [
      "statement_timeout = '50ms'",
      "idle_in_transaction_session_timeout = '100ms'",
      `search_path = ${schema}, public`,
    ];
    if (version >= 170000) settings.push("transaction_timeout = '50ms'");
    for (const setting of settings) await admin.query(`ALTER ROLE ${role} SET ${setting}`);
  });

  after(async () => {
    if (!admin) return;
    await admin.query(`DROP TABLE IF EXISTS public.${table}`).catch(() => {});
    await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`).catch(() => {});
    await admin.query(`DROP ROLE IF EXISTS ${role}`).catch(() => {});
    await admin.close();
  });

  it("the premise: without the server's settings Postgres cancels a slow read and reads the other schema", async () => {
    // Separate connections: transaction_timeout (Postgres 17) ends the session, not just the query.
    const slow = await connectAsRole(false);
    try {
      // A statement timeout cancels the query; a transaction timeout closes the connection.
      await assert.rejects(slow.query("SELECT pg_sleep(0.3)"), /timeout|stream ended/i);
    } finally {
      await slow.close().catch(() => {});
    }
    const plain = await connectAsRole(false);
    try {
      assert.equal(await value(plain, `SELECT count(*) FROM ${table}`), "7");
    } finally {
      await plain.close().catch(() => {});
    }
  });

  it("a read longer than the role's statement timeout completes", async () => {
    const client = await connectAsRole(true);
    try {
      assert.equal(await value(client, "SHOW statement_timeout"), "0");
      await client.query("SELECT pg_sleep(0.3)");
    } finally {
      await client.close().catch(() => {});
    }
  });

  it("a transaction longer than the role's transaction and idle timeouts completes", async () => {
    const client = await connectAsRole(true);
    try {
      assert.equal(await value(client, "SHOW idle_in_transaction_session_timeout"), "0");
      if (version >= 170000) assert.equal(await value(client, "SHOW transaction_timeout"), "0");
      await client.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
      await client.query("SELECT pg_sleep(0.1)");
      await new Promise((resolve) => setTimeout(resolve, 300));
      assert.equal(await value(client, `SELECT count(*) FROM public.${table}`), "3");
      await client.query("COMMIT");
    } finally {
      await client.close().catch(() => {});
    }
  });

  it("a table name without a schema means public, whatever the role's search path", async () => {
    const client = await connectAsRole(true);
    try {
      assert.equal(await value(client, "SHOW search_path"), "pg_catalog, public");
      assert.equal(await value(client, `SELECT count(*) FROM ${table}`), "3");
      assert.equal(
        await value(client, `SELECT count(*) FROM public.${table} WHERE id IN (SELECT id FROM ${table})`),
        "3"
      );
      assert.equal(await value(client, `SELECT count(*) FROM ${schema}.${table}`), "7");
    } finally {
      await client.close().catch(() => {});
    }
  });

  it("a replication connection gets the same settings", async () => {
    const client = PostgresWireClient.fromUrl(roleUrl(), true);
    await client.connect();
    try {
      await client.applyDisplaySettings();
      assert.equal(await value(client, "SHOW statement_timeout"), "0");
      assert.equal(await value(client, "SHOW search_path"), "pg_catalog, public");
    } finally {
      await client.close().catch(() => {});
    }
  });
});
