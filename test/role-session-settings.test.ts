/**
 * Settings an operator attaches to the server's role (`ALTER ROLE ... SET`) or leaves at their
 * defaults must not stop a table from syncing (#132) or change which table is read (#133).
 */
import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { PostgresSnapshotProvider, PostgresWireClient } from "../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();

describe("reads under the role's own settings", { skip: !pgAvailable }, () => {
  const tag = `rs${process.pid}_${Date.now().toString(36)}`;
  const role = `${tag}_role`;
  const app = `${tag}_App`;
  const url = new URL(LIVE_PG_URL);
  url.username = role;
  url.password = tag;
  let admin: PostgresWireClient;
  let provider: PostgresSnapshotProvider;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    // `allowed` exists in the shape's schema and in public, with different rows.
    await admin.query(`
      CREATE SCHEMA "${app}";
      CREATE TABLE "${app}".items (id int PRIMARY KEY);
      INSERT INTO "${app}".items SELECT generate_series(1, 6);
      CREATE TABLE "${app}".${tag}_allowed (id int PRIMARY KEY);
      INSERT INTO "${app}".${tag}_allowed VALUES (1), (2);
      CREATE TABLE public.${tag}_allowed (id int PRIMARY KEY);
      INSERT INTO public.${tag}_allowed VALUES (4), (5), (6);
      CREATE ROLE ${role} LOGIN SUPERUSER PASSWORD '${tag}';
      ALTER ROLE ${role} SET statement_timeout = '150ms';
      ALTER ROLE ${role} SET idle_in_transaction_session_timeout = '150ms'`);
    const [version] = await admin.query("SHOW server_version_num");
    if (Number(version!.rows[0]!.server_version_num) >= 170000) {
      await admin.query(`ALTER ROLE ${role} SET transaction_timeout = '150ms'`);
    }
    provider = new PostgresSnapshotProvider(url.toString());
  });

  after(async () => {
    await provider?.close();
    await admin?.query(`DROP SCHEMA IF EXISTS "${app}" CASCADE`).catch(() => {});
    await admin?.query(`DROP TABLE IF EXISTS public.${tag}_allowed`).catch(() => {});
    await admin?.query(`DROP ROLE IF EXISTS ${role}`).catch(() => {});
    await admin?.close();
  });

  const slow = "pg_sleep(0.05) IS NOT NULL"; // 0.3 s over the six rows

  it("finishes a first read that takes longer than the role's timeouts", async () => {
    const { rows } = await provider.queryTableSnapshot({ schema: app, table: "items", where: slow, replica: "default" });
    assert.equal(rows.length, 6);
  });

  it("keeps the role's timeouts for subset pages, on the same pooled connection too", async () => {
    await assert.rejects(
      provider.querySubsetSnapshot({ schema: app, table: "items", replica: "default" }, { where: slow }),
      /timeout/
    );
  });

  it("reads a subquery's table from the shape's schema, whatever the search_path", async () => {
    const where = `id IN (SELECT id FROM ${tag}_allowed)`;
    for (const path of ["DEFAULT", "public", "''", `public, "${app}"`]) {
      await admin.query(`ALTER ROLE ${role} SET search_path = ${path}`);
      const fresh = new PostgresSnapshotProvider(url.toString());
      try {
        const { rows } = await fresh.querySubsetSnapshot(
          { schema: app, table: "items", where, replica: "default" },
          { orderBy: "id" }
        );
        assert.deepEqual(rows.map((r) => Number(r.id)), [1, 2], path);
      } finally {
        await fresh.close();
      }
    }
  });
});
