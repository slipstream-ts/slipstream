/**
 * Settings an operator attaches to the server's role (`ALTER ROLE ... SET`) or leaves at their
 * defaults must not stop a table from syncing (#132) or change which table is read (#133).
 */
import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { isTransientDatabaseError } from "../src/http/sync-protocol.ts";
import { PostgresQueryError, PostgresSnapshotProvider, PostgresWireClient } from "../src/pg/wire.ts";
import { qualifySubqueryTables } from "../src/where/parser.ts";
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
      CREATE TYPE public.${tag}_mood AS ENUM ('sad', 'happy');
      CREATE TYPE "${app}".${tag}_mood AS ENUM ('happy', 'sad');
      CREATE TABLE "${app}".moods (id int PRIMARY KEY, pm public.${tag}_mood);
      INSERT INTO "${app}".moods VALUES (1, 'sad'), (2, 'happy');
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
    await admin?.query(`DROP TYPE IF EXISTS public.${tag}_mood`).catch(() => {});
    await admin?.query(`DROP ROLE IF EXISTS ${role}`).catch(() => {});
    await admin?.close();
  });

  const slow = "pg_sleep(0.05) IS NOT NULL"; // 0.3 s over the six rows

  it("finishes a first read that takes longer than the role's timeouts", async () => {
    const { rows } = await provider.queryTableSnapshot({ schema: app, table: "items", where: slow, replica: "default" });
    assert.equal(rows.length, 6);
  });

  it("survives a pause after each batch that is longer than the role's idle timeout", async () => {
    let rows = 0;
    await provider.queryTableSnapshotStream(
      { schema: app, table: "items", replica: "default" },
      async (batch) => {
        rows += batch.length;
        await new Promise((resolve) => setTimeout(resolve, 200));
      },
      4 // the last batch is partial: the cursor is then done and the idle timeout runs
    );
    assert.equal(rows, 6);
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

  it("still resolves types in the filter on the role's search_path", async () => {
    const where = `pm > 'sad'::${tag}_mood`;
    const { rows } = await provider.querySubsetSnapshot(
      { schema: app, table: "moods", where, replica: "default" },
      { orderBy: "id" }
    );
    assert.deepEqual(rows.map((r) => Number(r.id)), [2]);
  });

  it("answers a role timeout as retryable, not as a bad request", () => {
    for (const code of ["57014", "25P03", "25P04"]) {
      assert.equal(isTransientDatabaseError(new PostgresQueryError({ C: code, M: "timeout" })), true, code);
    }
  });

  it("qualifies every subquery table without a schema and nothing else", () => {
    const q = (sql: string) => qualifySubqueryTables(sql, '"s""x"');
    assert.equal(
      q("a IN (SELECT id FROM t x WHERE b IN (SELECT id FROM \"T u\")) AND c = 'IN (SELECT id FROM t)'"),
      "a IN (SELECT id FROM \"s\"\"x\".t x WHERE b IN (SELECT id FROM \"s\"\"x\".\"T u\")) AND c = 'IN (SELECT id FROM t)'"
    );
    for (const same of ["a IN (SELECT id FROM o.t)", "a NOT IN (1, 2) AND b IS DISTINCT FROM c", "t = '🎉'::mood"]) {
      assert.equal(q(same), same);
    }
    assert.equal(q("t = '🎉' OR a IN (SELECT id FROM t)"), "t = '🎉' OR a IN (SELECT id FROM \"s\"\"x\".t)");
  });
});
