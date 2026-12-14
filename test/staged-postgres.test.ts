import { it } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { startElectricServer } from "../src/http/server.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

it(
  "stages a multi-table PostgreSQL commit and resumes all handles",
  { skip: !(await probeLivePostgres()), timeout: 30000 },
  async () => {
    const schema = "ets_stage_" + Date.now().toString(36);
    const slotName = schema + "_slot",
      publicationName = schema + "_pub";
    const dir = mkdtempSync(join(tmpdir(), "staged-pg-"));
    const pg = PostgresWireClient.fromUrl(LIVE_PG_URL);
    const start = () =>
      startElectricServer({
        databaseUrl: LIVE_PG_URL,
        listenHttp: false,
        slotName,
        publicationName,
        sqlitePath: join(dir, "shape.db"),
        maxTransactionBytes: 4096,
        snapshotWorkerPoolSize: 0,
      });
    let server: Awaited<ReturnType<typeof start>> | undefined;
    const wait = async (fn: () => boolean) => {
      const deadline = Date.now() + 10000;
      while (!fn()) {
        if (Date.now() > deadline) throw Error("Timed out waiting for staged commit");
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
    };
    await pg.connect();
    try {
      await pg.query(`CREATE SCHEMA ${schema};
      CREATE TABLE ${schema}.items(id integer PRIMARY KEY,score integer);
      CREATE TABLE ${schema}.other(id integer PRIMARY KEY,score integer);
      INSERT INTO ${schema}.items SELECT i,0 FROM generate_series(1,1200)i;`);
      server = await start();
      const create = async () => {
        const shape = (table: string, where?: string) =>
          server!.shapeManager.getOrCreateShape({ schema, table, where, replica: "default" });
        return [
          (await shape("items")).handle,
          (await shape("items", "score > 0")).handle,
          (await shape("other")).handle,
        ] as const;
      };
      const handles = await create();
      const [all, positive, other] = handles;
      await pg.query(`BEGIN;
      UPDATE ${schema}.items SET score=1;
      INSERT INTO ${schema}.other SELECT * FROM ${schema}.items;
      DELETE FROM ${schema}.items WHERE id>1000;
      UPDATE ${schema}.items SET score=-1 WHERE id=1;
      UPDATE ${schema}.items SET id=2001 WHERE id=2;
      COMMIT`);
      await wait(() => server!.store.getShapeStats!(other).rowCount === 1200);
      assert.equal(server.store.getShapeStats!(all).rowCount, 1000);
      assert.equal(server.store.getShapeStats!(positive).rowCount, 999);
      const commits = new Set<string>();
      for (const handle of handles) {
        const { entries } = server.store.readAfter(handle, "0_inf", 2000);
        assert.equal(entries.filter((e) => e.headers.last).length, 1);
        assert.ok(entries.at(-1)?.headers.last);
        for (const entry of entries) commits.add(String(entry.headers.lsn));
      }
      assert.equal(commits.size, 1);
      await server.stop();
      server = await start();
      assert.deepEqual(await create(), handles);
      assert.equal(server.store.getRowState(all, `"${schema}"."items"/"1"`)?.score, "-1");
      assert.equal(server.store.getRowState(all, `"${schema}"."items"/"2"`), null);
      assert.equal(server.store.getRowState(all, `"${schema}"."items"/"2001"`)?.score, "1");
      await pg.query(`UPDATE ${schema}.items SET score=2 WHERE id=1`);
      await wait(() => server!.store.getShapeStats!(positive).rowCount === 1000);
    } finally {
      await server?.stop();
      await pg.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
      await pg.query(
        `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='${slotName}'`
      );
      await pg.query(`DROP PUBLICATION IF EXISTS ${publicationName}`);
      await pg.close();
      rmSync(dir, { recursive: true, force: true });
    }
  }
);
