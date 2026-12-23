/**
 * Settings an operator attaches to the server's role or database (`ALTER ROLE ... SET`)
 * must not change what the server reads (issues #132 and #133).
 *
 * - A statement, transaction or idle-in-transaction timeout meant for the application
 *   is lifted on the server's connections: a first read that takes longer than it would
 *   otherwise be cancelled on every retry.
 * - The search path is fixed to `pg_catalog, public`, and a table a `where` subquery names
 *   without a schema is qualified before the text is sent, with the schema the server
 *   follows it in (the shape's), so Postgres reads the same table.
 *
 * The black-box version of these checks is test/security/session-settings.security.ts.
 */
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { startElectricServer, type RunningElectricServer } from "../src/http/server.ts";
import {
  PG_DISPLAY_SETTINGS,
  PostgresSnapshotProvider,
  PostgresWireClient,
  parseServerVersionNum,
  pgSessionSettings,
} from "../src/pg/wire.ts";
import { qualifySubqueryTables } from "../src/where/parser.ts";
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

  it("pooled snapshot connections get the same settings, transaction_timeout included", async () => {
    // The pool connects these itself, so the server version is asked for (#132 on Postgres 17).
    const provider = new PostgresSnapshotProvider(roleUrl());
    try {
      const started = Date.now();
      const { rows } = await provider.queryRows("public", table, "pg_sleep(0.1) IS NOT NULL");
      assert.equal(rows.length, 3);
      assert.ok(Date.now() - started >= 300);
    } finally {
      await provider.close();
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

describe("session settings: subquery tables are qualified the way the server follows them", () => {
  it("qualifies an unqualified subquery table with the shape's schema", () => {
    assert.equal(
      qualifySubqueryTables("parent IN (SELECT id FROM p WHERE active)", "app"),
      'parent IN (SELECT id FROM "app".p WHERE active)'
    );
    assert.equal(
      qualifySubqueryTables('x IN (SELECT id FROM "My Table")', "public"),
      'x IN (SELECT id FROM "public"."My Table")'
    );
  });

  it("leaves qualified tables, the outer text and other FROMs alone", () => {
    for (const where of [
      "parent IN (SELECT id FROM other.p WHERE active)",
      "a IS DISTINCT FROM b",
      "EXTRACT(year FROM ts) = 2026",
      "name = 'SELECT id FROM p'",
      "x IN (1, 2)",
    ]) {
      assert.equal(qualifySubqueryTables(where, "app"), where);
    }
    assert.equal(
      qualifySubqueryTables("x IN (SELECT id FROM p WHERE a IS DISTINCT FROM b AND EXTRACT(year FROM ts) = 1)", "s"),
      'x IN (SELECT id FROM "s".p WHERE a IS DISTINCT FROM b AND EXTRACT(year FROM ts) = 1)'
    );
  });

  it("gives a nested subquery the shape's schema, as the live engine resolves it", () => {
    assert.equal(
      qualifySubqueryTables("a IN (SELECT id FROM other.p WHERE b IN (SELECT id FROM q)) AND c IN (SELECT id FROM r)", "app"),
      'a IN (SELECT id FROM other.p WHERE b IN (SELECT id FROM "app".q)) AND c IN (SELECT id FROM "app".r)'
    );
    assert.equal(
      qualifySubqueryTables("a IN (SELECT id FROM p WHERE b IN (SELECT id FROM q))", 'we"ird'),
      'a IN (SELECT id FROM "we""ird".p WHERE b IN (SELECT id FROM "we""ird".q))'
    );
  });
});

describe("session settings: a shape outside public with a subquery on a table named without a schema", { skip: !pgAvailable }, () => {
  const tag = `ssq${process.pid}_${Date.now().toString(36)}`;
  const schema = `${tag}_app`;
  const allowed = `${tag}_allowed`;
  const slotName = `${tag}_slot`;
  const pubName = `${tag}_pub`;
  const tmpDir = mkdtempSync(path.join(tmpdir(), "electric-ts-session-"));
  let admin: PostgresWireClient;
  let electric: RunningElectricServer;
  const where = `id IN (SELECT id FROM ${allowed} WHERE active)`;
  const truth = `SELECT id FROM ${schema}.items WHERE id IN (SELECT id FROM ${schema}.${allowed} WHERE active) ORDER BY id`;

  type Message = { value?: { id: string }; headers: { operation?: string; control?: string } };

  /** What a new client holds once it has caught up (it reads past the first snapshot chunk). */
  async function served(): Promise<string[]> {
    const base = `${electric.url}/v1/shape?table=${encodeURIComponent(`${schema}.items`)}&where=${encodeURIComponent(where)}`;
    const latest = new Map<string, boolean>();
    let query = "&offset=-1";
    for (let page = 0; page < 50; page++) {
      const res = await fetch(base + query);
      assert.equal(res.status, 200, await res.clone().text());
      let upToDate = false;
      for (const m of (await res.json()) as Message[]) {
        if (m.headers.control === "up-to-date") upToDate = true;
        if (m.value) latest.set(m.value.id, m.headers.operation !== "delete");
      }
      if (upToDate) break;
      query = `&handle=${res.headers.get("electric-handle")}&offset=${res.headers.get("electric-offset")}`;
    }
    return [...latest].filter(([, live]) => live).map(([id]) => id).sort((a, b) => Number(a) - Number(b));
  }

  async function expected(): Promise<string[]> {
    const [res] = await admin.query(truth);
    return res!.rows.map((r) => String(r.id));
  }

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(`CREATE SCHEMA ${schema}`);
    await admin.query(`CREATE TABLE ${schema}.items (id int PRIMARY KEY, body text)`);
    await admin.query(`INSERT INTO ${schema}.items SELECT g, 'item ' || g FROM generate_series(1, 8) g`);
    // Same name in the shape's schema and in public, with other rows in each.
    await admin.query(`CREATE TABLE ${schema}.${allowed} (id int PRIMARY KEY, active boolean NOT NULL)`);
    await admin.query(`INSERT INTO ${schema}.${allowed} VALUES (1, true), (2, true), (3, false)`);
    await admin.query(`CREATE TABLE public.${allowed} (id int PRIMARY KEY, active boolean NOT NULL)`);
    await admin.query(`INSERT INTO public.${allowed} VALUES (5, true), (6, true), (7, true)`);
    electric = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName: pubName,
      livePollTimeoutMs: 300,
      sqlitePath: path.join(tmpDir, "shapes.sqlite"),
    });
  });

  after(async () => {
    await electric?.stop();
    await admin?.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`).catch(() => {});
    await admin?.query(`DROP TABLE IF EXISTS public.${allowed}`).catch(() => {});
    await admin?.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
    await admin?.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
    await admin?.close().catch(() => {});
    rmSync(tmpDir, { recursive: true, force: true });
  });

  it("the first read uses the shape's schema, as later changes do", async () => {
    assert.deepEqual(await expected(), ["1", "2"]);
    assert.deepEqual(await served(), ["1", "2"]);

    // Rows moving in through the subquery table (a move-out arrives as a tag pattern, which
    // this small follower does not apply).
    await admin.query(
      `UPDATE ${schema}.${allowed} SET active = true WHERE id = 3; INSERT INTO ${schema}.${allowed} VALUES (4, true)`
    );
    const want = await expected();
    assert.deepEqual(want, ["1", "2", "3", "4"]);
    let got: string[] = [];
    for (let i = 0; i < 100; i++) {
      got = await served();
      if (got.join() === want.join()) break;
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    assert.deepEqual(got, want);
  });
});
