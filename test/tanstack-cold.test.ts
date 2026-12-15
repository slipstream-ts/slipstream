import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { test } from "node:test";
import { createCollection } from "@tanstack/db";
import { electricCollectionOptions } from "@tanstack/electric-db-collection";
import { Client } from "pg";
import { startElectricServer } from "../src/http/server.ts";
import { getWhenReady, updateWhenReady } from "../src/client/tanstack.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

type Todo = { id: string; title: string };
const pgAvailable = await probeLivePostgres();

test("TanStack cold reads and edits against Postgres", {
  skip: !pgAvailable, timeout: 45_000,
}, async () => {
  const table = "cold_" + randomUUID().replaceAll("-", "");
  const pg = new Client({ connectionString: LIVE_PG_URL });
  await pg.connect();
  try {
    await pg.query(`CREATE TABLE ${table} (id text primary key, title text, visible boolean)`);
    await pg.query(`INSERT INTO ${table} VALUES ('a','first',true),('b','hidden',false),('c','other',true),
      ('t','literal t',true),('f','literal f',true),('true','word true',true),('false','word false',true)`);
    const server = await startElectricServer({
      port: 0, hostname: "127.0.0.1", databaseUrl: LIVE_PG_URL,
      publicationName: table, slotName: table,
    });
    try {
      const sql = `SELECT id, title FROM ${table} WHERE visible = true`;
      // Subsets run over the authorized projection, with separate parameter
      // namespaces for SQL and the Electric snapshot request.
      const url = new URL(server.url + "/v1/query");
      url.searchParams.set("sql", `SELECT id AS code, title FROM ${table} WHERE visible = $1 ORDER BY id`);
      url.searchParams.set("params", JSON.stringify([true]));
      url.searchParams.set("offset", "-1");
      const initial = await fetch(url);
      const messages = await initial.json() as Array<{ key: string; value?: { code: string } }>;
      const expected = messages.find(m => m.value?.code === "true");
      assert.ok(expected);
      const handle = initial.headers.get("electric-handle")!;
      url.searchParams.set("handle", handle);
      url.searchParams.set("offset", initial.headers.get("electric-offset")!);
      const response = await fetch(url, {
        method: "POST",
        body: JSON.stringify({ where: "code = $1", params: { 1: "true" } }),
      });
      assert.equal(response.headers.get("electric-snapshot"), "true");
      assert.equal(response.headers.get("electric-handle"), handle);
      assert.equal(response.headers.get("electric-offset"), url.searchParams.get("offset"));
      const snapshot = await response.json();
      assert.deepEqual(snapshot.data.map((r: { key: string }) => r.key), [expected.key]);
      assert.equal(snapshot.data[0].headers.snapshot_mark, snapshot.metadata.snapshot_mark);
      url.searchParams.set("subset__where", "visible = true");
      assert.equal((await fetch(url)).status, 400);
      url.searchParams.delete("subset__where");
      url.searchParams.set("subset__order_by", "code DESC");
      url.searchParams.set("subset__limit", "1");
      assert.deepEqual((await (await fetch(url)).json()).data[0].value, expected.value);
      url.searchParams.set("handle", "stale-handle");
      assert.equal((await fetch(url)).status, 409);

      const lookup = new URL(server.url + "/v1/query");
      lookup.searchParams.set("sql", `SELECT id AS code, title FROM ${table} WHERE visible = true`);
      lookup.searchParams.set("offset", "now");
      lookup.searchParams.set("subset__where", '"code" = $1');
      lookup.searchParams.set("subset__params", JSON.stringify({ 1: "a" }));
      const getAll = server.store.getAllRowStates;
      let scans = 0;
      server.store.getAllRowStates = function (handle) {
        scans++;
        return getAll.call(this, handle);
      };
      try {
        const hit = await (await fetch(lookup)).json();
        assert.equal(hit.data[0].value.code, "a");
        lookup.searchParams.set("subset__params", JSON.stringify({ 1: "b" }));
        assert.deepEqual((await (await fetch(lookup)).json()).data, []);
        for (const code of ["t", "f", "true", "false"]) {
          lookup.searchParams.set("subset__params", JSON.stringify({ 1: code }));
          const { data } = await (await fetch(lookup)).json();
          assert.deepEqual(data.map((m: { value: { code: string } }) => m.value.code), [code]);
        }
        assert.equal(scans, 0);
      } finally {
        server.store.getAllRowStates = getAll;
      }

      let writes = 0;
      for (const endpoint of ["shape", "query"]) {
        for (const syncMode of ["eager", "on-demand", "progressive"] as const) {
          for (const subsetMethod of ["GET", "POST"] as const) {
            const id = [endpoint, syncMode, subsetMethod].join("-");
            const todos = createCollection(electricCollectionOptions<Todo>({
              id, syncMode, gcTime: 0, getKey: todo => todo.id,
              shapeOptions: {
                url: server.url + "/v1/" + endpoint, subsetMethod,
                params: endpoint === "query" ? { sql } : { table, where: "visible = true" },
              },
              onUpdate: async ({ transaction, collection }) => {
                writes++;
                const title = transaction.mutations[0]!.modified.title;
                if (title === "reject") throw new Error("write rejected");
                const result = await pg.query(
                  `UPDATE ${table} SET title = $1 WHERE id = 'a' RETURNING pg_current_xact_id() AS xid`,
                  [title]
                );
                await collection.utils.awaitTxId(Number(result.rows[0].xid), 4000);
              },
            }));
            try {
              assert.equal(todos.status, "idle");
              if (syncMode === "eager" && subsetMethod === "POST") {
                assert.equal((await todos.toArrayWhenReady()).length, 6);
              }
              const cold = await updateWhenReady(todos, "a", row => { row.title = id; });
              await cold.when("settled");
              assert.equal(todos.get("a")?.title, id);
              if (syncMode === "on-demand") assert.equal(todos.has("c"), false);
              const warm = updateWhenReady(todos, "a", row => { row.title = "reject"; });
              assert.equal(todos.get("a")?.title, "reject");
              await assert.rejects((await warm).when("settled"), /write rejected/);
              assert.equal(todos.get("a")?.title, id);
              const before = writes;
              assert.equal(await getWhenReady(todos, "b"), undefined);
              await assert.rejects(updateWhenReady(todos, "missing", () => {}), /No visible row/);
              assert.equal(writes, before);
            } finally {
              await todos.cleanup();
            }
          }
        }
      }
    } finally {
      await server.stop();
    }
  } finally {
    await pg.query(`DROP PUBLICATION IF EXISTS ${table}`);
    await pg.query("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=$1", [table]);
    await pg.query(`DROP TABLE IF EXISTS ${table}`);
    await pg.end();
  }
});
