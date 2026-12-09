/**
 * Restoring many persisted shapes at startup must configure the publication
 * in one flush pass. With the default zero debounce, every addShape() used to
 * queue its own microtask flush, so N restored shapes opened N concurrent
 * Postgres connections and each re-checked all N relations (N^2 queries).
 */
import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { PublicationManager, type PublishedRelation } from "../src/pg/publication-manager.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();

describe("publication restore coalescing (live Postgres)", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36);
  const schema = `ets_pubrestore_${tag}`;
  const publication = `ets_pubrestore_pub_${tag}`;
  const TABLES = 20;
  let admin: PostgresWireClient;
  const relations: PublishedRelation[] = [];

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(`CREATE SCHEMA "${schema}"`);
    for (let i = 0; i < TABLES; i++) {
      await admin.query(`CREATE TABLE "${schema}"."t${i}" (id int primary key)`);
    }
    const res = await admin.query(
      `SELECT c.oid::int AS oid, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace ` +
        `WHERE n.nspname = '${schema}' AND c.relkind = 'r' ORDER BY c.relname`
    );
    for (const row of res[0]!.rows as Array<Record<string, unknown>>) {
      relations.push({ oid: Number(row.oid), schema, table: String(row.relname) });
    }
    assert.equal(relations.length, TABLES);
  });

  after(async () => {
    await admin.query(`DROP PUBLICATION IF EXISTS "${publication}"`).catch(() => {});
    await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
    await admin.close();
  });

  it("restores N shapes with a single flush pass and connection", async () => {
    const pm = new PublicationManager({
      databaseUrl: LIVE_PG_URL,
      publicationName: publication,
      updateDebounceTimeoutMs: 0,
    });
    try {
      await pm.ensurePublicationExists();

      let connections = 0;
      const internals = pm as unknown as {
        withClient: (fn: (c: unknown) => Promise<unknown>) => Promise<unknown>;
      };
      const original = internals.withClient.bind(pm);
      internals.withClient = (fn) => {
        connections++;
        return original(fn);
      };

      await pm.restoreShapes(
        relations.map((rel, i) => ({ handle: `h${i}`, relations: [rel] }))
      );

      assert.equal(connections, 1, `expected one flush connection, got ${connections}`);
      const published = await pm.getPublicationTables();
      assert.equal(published.filter((t) => t.schema === schema).length, TABLES);
    } finally {
      await pm.close();
    }
  });
});
