import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { it } from "node:test";
import { Client } from "pg";
import { startElectricServer } from "../src/http/server.ts";
import { parseLiveSelect } from "../src/live/pg-ast.ts";
import { snapshotProjection } from "../src/live/predicate-pushdown.ts";
import { PostgresSnapshotProvider } from "../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

it("narrows direct projections only, keeping filter inputs and original column names", async () => {
  const plan = async (sql: string) => snapshotProjection(await parseLiveSelect(sql));
  assert.deepEqual(await plan('SELECT a.id, a."Name" AS label FROM assets a WHERE a.org = $1'), {
    targets: ["id", "Name"], filters: ["org"],
  });
  for (const sql of [
    "SELECT * FROM assets",
    "SELECT a.* FROM assets a",
    "SELECT id, name AS id FROM assets",
    "SELECT id FROM assets ORDER BY id",
    "SELECT count(*) FROM assets",
    "SELECT a.id FROM assets a JOIN users u ON u.id=a.id",
    "SELECT id FROM assets WHERE id IN (SELECT id FROM users)",
    "SELECT a.id FROM assets AS a(id, title)",
  ]) assert.equal(await plan(sql), undefined, sql);
});

it("reads narrow Postgres snapshots and falls back for incomplete keys", {
  skip: !await probeLivePostgres(),
}, async () => {
  const table = "project_" + randomUUID().replaceAll("-", "");
  const db = new Client({ connectionString: LIVE_PG_URL });
  await db.connect();
  const provider = new PostgresSnapshotProvider(LIVE_PG_URL);
  try {
    await db.query(`CREATE TABLE ${table} (org int, id int, "a""b" text, active boolean,
      blob text, PRIMARY KEY (org, id))`);
    await db.query(`INSERT INTO ${table} VALUES
      (1, 2, 'ok', true, repeat('x',8192)), (2, 3, 'hidden', false, 'other')`);
    let reads = 0;
    const server = await startElectricServer({
      port: 0,
      snapshotProvider: {
        async queryTableSnapshot(def) {
          const snapshot = await provider.queryTableSnapshot(def);
          assert.equal(snapshot.relation.columns.length, 5);
          assert.equal(snapshot.rows[0]!.blob, null);
          assert.ok(snapshot.rows[0]!.active);
          reads++;
          return snapshot;
        },
      },
    });
    try {
      const url = new URL("/v1/query", server.url);
      url.searchParams.set("sql", `SELECT org, id, "a""b" AS label FROM ${table} WHERE active`);
      url.searchParams.set("format", "rows");
      const response = await fetch(url);
      const result = await response.json();
      assert.equal(response.status, 200, JSON.stringify(result));
      assert.deepEqual(result.rows, [{ org: 1, id: 2, label: "ok" }]);
      assert.equal(reads, 1);
    } finally {
      await server.stop();
    }
    for (const targets of [["id"], ["id", "org", "missing"]]) {
      const full = await provider.queryTableSnapshot({
        schema: "public", table, replica: "full", where: "active",
        snapshotColumns: { targets, filters: ["org"] },
      });
      assert.equal(full.rows[0]!.blob, "x".repeat(8192));
    }
  } finally {
    await provider.close();
    await db.query(`DROP TABLE IF EXISTS ${table}`);
    await db.end();
  }
});
