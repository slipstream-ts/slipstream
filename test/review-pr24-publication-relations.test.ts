/**
 * PR #24 review: the PublicationManager notices a dropped or renamed table when it
 * reconciles the publication, evicts it, and reports it through
 * `onRemoveShapesForRelations`. Nothing listened to that hook, so the shapes on
 * the vanished table stayed live: the old handle kept answering 200 with rows of
 * a table that no longer exists, and a fresh request was handed the same handle.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import {
  startElectricServer,
  type RunningElectricServer,
} from "../src/http/server.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();

interface ShapeResponse {
  status: number;
  handle: string | null;
  offset: string | null;
  labels: string[];
}

for (const mode of ["drop", "rename"] as const) {
  describe(
    `Managed publication: shapes on a ${mode === "drop" ? "dropped" : "renamed"} table are invalidated`,
    { skip: !pgAvailable },
    () => {
      const tag = `${mode}_${Date.now().toString(36)}_${process.pid}`;
      const schema = `rv24_${tag}`;
      const slotName = `rv24_slot_${tag}`;
      const publicationName = `rv24_pub_${tag}`;
      let admin: PostgresWireClient;
      let electric: RunningElectricServer;

      async function get(query: string): Promise<ShapeResponse> {
        const res = await fetch(
          `http://127.0.0.1:${electric.port}/v1/shape?${query}`
        );
        const body: unknown = await res.json();
        const labels = Array.isArray(body)
          ? body
              .map((m) => (m as { value?: { label?: string } }).value?.label)
              .filter((l): l is string => typeof l === "string")
          : [];
        return {
          status: res.status,
          handle: res.headers.get("electric-handle"),
          offset: res.headers.get("electric-offset"),
          labels,
        };
      }

      before(async () => {
        admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
        await admin.connect();
        await admin.query(`CREATE SCHEMA "${schema}"`);
        await admin.query(
          `CREATE TABLE "${schema}".items (id int primary key, label text)`
        );
        await admin.query(
          `CREATE TABLE "${schema}".other (id int primary key, label text)`
        );
        await admin.query(
          `INSERT INTO "${schema}".items VALUES (1,'old-1'),(2,'old-2')`
        );
        electric = await startElectricServer({
          port: 0,
          hostname: "127.0.0.1",
          databaseUrl: LIVE_PG_URL,
          slotName,
          publicationName,
          livePollTimeoutMs: 300,
        });
      });

      after(async () => {
        await electric?.stop();
        await admin.query(`DROP SCHEMA "${schema}" CASCADE`).catch(() => {});
        await admin
          .query(`SELECT pg_drop_replication_slot('${slotName}')`)
          .catch(() => {});
        await admin
          .query(`DROP PUBLICATION IF EXISTS "${publicationName}"`)
          .catch(() => {});
        await admin.close();
      });

      it("the old handle gets must-refetch and a new request sees the new table", async () => {
        const first = await get(`table=${schema}.items&offset=-1`);
        assert.equal(first.status, 200);
        assert.deepEqual(first.labels, ["old-1", "old-2"]);

        if (mode === "drop") {
          await admin.query(`DROP TABLE "${schema}".items`);
        } else {
          await admin.query(`ALTER TABLE "${schema}".items RENAME TO items_old`);
        }
        await admin.query(
          `CREATE TABLE "${schema}".items (id int primary key, label text)`
        );
        await admin.query(`INSERT INTO "${schema}".items VALUES (7,'new-7')`);

        // Creating any other shape makes the manager reconcile the publication,
        // which is where it finds that the table it published is gone.
        const other = await get(`table=${schema}.other&offset=-1`);
        assert.equal(other.status, 200);

        const resumed = await get(
          `table=${schema}.items&offset=${first.offset}&handle=${first.handle}`
        );
        assert.equal(
          resumed.status,
          409,
          "the shape on the vanished table must be invalidated"
        );

        const fresh = await get(`table=${schema}.items&offset=-1`);
        assert.equal(fresh.status, 200);
        assert.notEqual(fresh.handle, first.handle);
        assert.deepEqual(fresh.labels, ["new-7"]);
      });
    }
  );
}
