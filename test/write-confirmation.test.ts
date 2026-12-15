import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { collectionOptions, createCollection, DbClient } from "@tanstack/db";
import { Client } from "pg";
import { slipstreamCollectionOptions } from "../src/client/tanstack.ts";
import { startElectricServer } from "../src/http/server.ts";
import { createWriteBarrier } from "../src/http/write-confirmation.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

test("a snapshot cannot confirm an open transaction, lagging replica or replacement stream", async () => {
  let applied = 9n, generation = 1, reads = 0;
  const barrier = createWriteBarrier(async () => {
    reads++;
    return { lsn: 10n, pgSnapshot: { xmin: 3n, xmax: 8n, xipList: [3n, 6n] } };
  }, () => applied, () => {}, () => generation);
  const signal = new AbortController().signal;
  const open = barrier(6, signal);
  const waiting = barrier(5, signal);
  assert.equal(await open, false);
  assert.equal(reads, 1);
  assert.equal(await Promise.race([waiting, sleep(10, "pending")]), "pending");
  generation++;
  applied = 10n;
  assert.equal(await waiting, false);
  assert.equal(await barrier(5, signal), true);
  assert.equal(await barrier(8, signal), false);
});

test("only slow waits need a barrier, on both routes and transports", {
  skip: !await probeLivePostgres(), timeout: 60_000,
}, async () => {
  const table = "ack_" + randomUUID().replaceAll("-", "");
  const pg = new Client({ connectionString: LIVE_PG_URL });
  await pg.connect();
  try {
    await pg.query(`CREATE TABLE ${table} (id int primary key, visible boolean, v int)`);
    await pg.query(`INSERT INTO ${table} VALUES (1,true,0),(2,true,0),(3,true,0)`);
    const server = await startElectricServer({
      port: 0, hostname: "127.0.0.1", databaseUrl: LIVE_PG_URL,
      publicationName: table, slotName: table,
    });
    try {
      let hidden = 10;
      for (const endpoint of ["shape", "query"]) for (const liveSse of [false, true]) {
        const id = endpoint + liveSse;
        let probes = 0;
        let hold: Promise<void> | undefined;
        const shapeOptions = {
          url: server.url + "/v1/" + endpoint, liveSse,
          params: endpoint === "query" ? { sql: `SELECT id, visible, v FROM ${table} WHERE visible = true` }
            : { table, where: "visible = true" },
          fetchClient: async (url: RequestInfo | URL, init?: RequestInit) => {
            const probe = String(url).includes("confirm_txid");
            if (probe) probes++;
            const response = await fetch(url, init);
            if (probe) assert.equal(response.headers.get("cache-control"), "no-store");
            if (response.body && new URL(String(url)).searchParams.get("live") === "true") {
              // Stop delivery after the server has already applied the WAL.
              const body = response.body.pipeThrough(new TransformStream({
                async transform(chunk, controller) {
                  await hold;
                  controller.enqueue(chunk);
                },
              }));
              return new Response(body, { headers: response.headers, status: response.status });
            }
            return response;
          },
        };
        const options = slipstreamCollectionOptions<{ id: number; visible: boolean; v: number }>({
          id, gcTime: 0, getKey: row => row.id, shapeOptions,
          onInsert: async ({ transaction, collection }) => {
            const { rows } = await pg.query(`INSERT INTO ${table} VALUES ($1,false,0)
              RETURNING pg_current_xact_id()::xid::text AS xid`, [transaction.mutations[0]!.modified.id]);
            await collection.utils.awaitTxId(Number(rows[0].xid), 6000);
          },
        });
        const todos = createCollection(options);
        try {
          await todos.toArrayWhenReady();
          const result = await pg.query(`UPDATE ${table} SET v = v+1 WHERE visible
            RETURNING pg_current_xact_id()::xid::text AS xid`);
          await todos.utils.awaitTxId(Number(result.rows[0].xid), 6000);
          assert.equal(todos.get(3)?.v, hidden-9);
          assert.equal(probes, 0);
          const tx = todos.insert({ id: hidden, visible: false, v: 0 });
          await tx.when("settled");
          assert.equal(todos.has(hidden++), false);
          assert.equal(probes, 1);
          await pg.query("BEGIN");
          const xid = Number((await pg.query("SELECT pg_current_xact_id()::xid::text AS xid")).rows[0].xid);
          try {
            await pg.query(`UPDATE ${table} SET v=0 WHERE false`);
            await assert.rejects(todos.utils.awaitTxId(xid, 500), /timeout/i);
          } finally {
            await pg.query("COMMIT");
          }
          await todos.utils.awaitTxId(xid, 6000);
          assert.equal(probes, 3);
          let release!: () => void;
          hold = new Promise(resolve => { release = resolve; });
          try {
            const delayed = await pg.query(`UPDATE ${table} SET v=v+1 WHERE id=1
              RETURNING pg_current_xact_id()::xid::text AS xid`);
            const pending = todos.utils.awaitTxId(Number(delayed.rows[0].xid), 6000);
            assert.equal(await Promise.race([pending, sleep(600, "pending")]), "pending", id);
            assert.equal(probes, 4);
            release();
            await pending;
            assert.equal(todos.get(1)?.v, 2 * (hidden - 10));
          } finally {
            release();
          }
          hold = undefined;
          async function emptyUpdate() {
            const result = await pg.query(`WITH edit AS (UPDATE ${table} SET v=0 WHERE false)
              SELECT pg_current_xact_id()::xid::text AS xid`);
            return Number(result.rows[0].xid);
          }
          if (endpoint === "shape" && !liveSse) {
            const descriptor = collectionOptions(options);
            const a = new DbClient().collection(descriptor);
            const b = new DbClient().collection(descriptor);
            try {
              await Promise.all([a.preload(), b.preload()]);
              assert.notEqual(a.utils.awaitTxId, b.utils.awaitTxId);
              await a.cleanup();
              await b.utils.awaitTxId(await emptyUpdate(), 6000);
              assert.equal(probes, 5);
            } finally {
              await Promise.all([a.cleanup(), b.cleanup()]);
            }
          }
          for (const restart of ["reload", "cleanup"]) {
            if (restart === "reload") await todos.reload();
            else {
              await todos.cleanup();
              await todos.preload();
            }
            const before: number = probes;
            await todos.utils.awaitTxId(await emptyUpdate(), 6000);
            assert.equal(probes, before + 1, id + " after " + restart);
          }
        } finally {
          await todos.cleanup();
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
