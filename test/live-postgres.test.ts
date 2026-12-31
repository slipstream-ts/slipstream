/**
 * Live PostgreSQL Integration Tests for `slipstream-ts`:
 * - `PublicationManager` automatic `PUBLICATION` + `REPLICA IDENTITY FULL` + reference-counted cleanup
 *   & unprivileged user errors (`publication_manager_test.exs`)
 * - Parallel transaction `xmin`/`xmax`/`xip_list` snapshot visibility on real PostgreSQL
 * - Native PostgreSQL Partitioned Tables + dynamic `CREATE TABLE ... PARTITION OF ...` attachment
 * - Native PostgreSQL Multi-Level Subquery Shapes (`IN (SELECT ...)` & `NOT IN (SELECT ...)`)
 *   with live WAL move-in queries & `move-out` pattern events
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { Shape, ShapeStream } from "../src/client/shape-stream.ts";
import {
  startServer,
  type RunningSlipstreamServer,
} from "../src/http/server.ts";
import {
  DbConfigurationError,
  PublicationManager,
} from "../src/pg/publication-manager.ts";
import { WorkerSnapshotProvider } from "../src/pg/snapshot-worker.ts";
import { PostgresSnapshotProvider, PostgresWireClient } from "../src/pg/wire.ts";
import { isEventMessage, type ShapeLogMessage } from "../src/types.ts";
import { LIVE_PG_URL, LIVE_PG_UNPRIV_URL, probeLivePostgres } from "./live-pg.ts";

const PG_SUPER_URL = LIVE_PG_URL;
const PG_UNPRIV_URL = LIVE_PG_UNPRIV_URL;

async function waitFor(fn: () => boolean, timeoutMs = 4000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (fn()) return;
    await new Promise((r) => setTimeout(r, 20));
  }
  throw new Error("Timed out waiting for live Postgres condition");
}

const pgAvailable = await probeLivePostgres();

describe(
  "Live PostgreSQL Logical Replication Integration Suite",
  { skip: !pgAvailable },
  () => {
    const runTag = Date.now().toString(36);
    const schemaName = `ets_live_${runTag}`;
    const slotName = `ets_slot_${runTag}`;
    const pubName = `ets_pub_${runTag}`;
    let admin: PostgresWireClient;
    let electric: RunningSlipstreamServer;

    before(async () => {
      admin = PostgresWireClient.fromUrl(PG_SUPER_URL, false);
      await admin.connect();
      await admin.query(`CREATE SCHEMA IF NOT EXISTS "${schemaName}"`);

      electric = await startServer({
        port: 0,
        hostname: "127.0.0.1",
        databaseUrl: PG_SUPER_URL,
        slotName,
        publicationName: pubName,
        livePollTimeoutMs: 500,
        sseHeartbeatIntervalMs: 300,
      });
    });

    after(async () => {
      await electric?.stop();
      if (admin) {
        await admin
          .query(`DROP SCHEMA IF EXISTS "${schemaName}" CASCADE`)
          .catch(() => {});
        await admin
          .query(`SELECT pg_drop_replication_slot('${slotName}')`)
          .catch(() => {});
        await admin
          .query(`DROP PUBLICATION IF EXISTS "${pubName}"`)
          .catch(() => {});
        await admin.close().catch(() => {});
      }
    });

    for (const [kind, open] of [
      ["direct", () => new PostgresSnapshotProvider(PG_SUPER_URL)],
      ["worker", () => new WorkerSnapshotProvider({ databaseUrl: PG_SUPER_URL })],
    ] as const) {
      it(`reads several tables as of one snapshot (${kind})`, async () => {
        const [from, to] = [`from_${kind}`, `to_${kind}`];
        const name = (t: string) => `"${schemaName}"."${t}"`;
        await admin.query(`CREATE TABLE ${name(from)} (id int PRIMARY KEY); CREATE TABLE ${name(to)} (id int PRIMARY KEY)`);
        await admin.query(`INSERT INTO ${name(from)} SELECT generate_series(1, 50)`);
        const provider = open();
        const tables = [from, to].map((table) => ({ def: { schema: schemaName, table, replica: "full" as const } }));
        try {
          const rows: string[][] = [[], []];
          const seen = new Set<unknown>();
          // Every row is in one of the two tables, and some move over while the first is read.
          const metas = await provider.queryTablesSnapshotStream(tables, async (index, batch, meta) => {
            if (index === 0) {
              await admin.query(`WITH d AS (DELETE FROM ${name(from)} WHERE id = (SELECT min(id) FROM ${name(from)}) RETURNING id) INSERT INTO ${name(to)} SELECT id FROM d`);
            }
            for (const row of batch) rows[index]!.push(String(row.id));
            seen.add(`${meta.relation.table} ${meta.lsn}`);
          }, 5);
          assert.equal(rows[0]!.length + rows[1]!.length, 50);
          assert.deepEqual(metas.map((m) => m.relation.table), [from, to]);
          assert.equal(rows[0]!.length, 50);
          assert.ok(metas[0]!.pgSnapshot);
          assert.deepEqual(metas[0]!.pgSnapshot, metas[1]!.pgSnapshot);
          for (const s of seen) assert.ok(metas.some((m) => s === `${m.relation.table} ${m.lsn}`));
          // A migration that holds one table and then wants the other is not aborted for this.
          const migration = PostgresWireClient.fromUrl(PG_SUPER_URL, false);
          await migration.connect();
          try {
            await migration.query(`BEGIN; LOCK TABLE ${name(to)} IN ACCESS EXCLUSIVE MODE`);
            const read = provider.queryTablesSnapshotStream(tables, () => {});
            await new Promise((resolve) => setTimeout(resolve, 100));
            await migration.query(`LOCK TABLE ${name(from)} IN ACCESS EXCLUSIVE MODE`);
            await migration.query("COMMIT");
            await read;
          } finally {
            await migration.close();
          }
          // With every table empty, the position still comes back.
          await admin.query(`TRUNCATE ${name(from)}, ${name(to)}`);
          const empty = await provider.queryTablesSnapshotStream(tables, () => assert.fail("no rows"));
          assert.ok(empty[0]!.lsn > 0n);
        } finally {
          await provider.close();
        }
      });
    }

    it("manages PostgreSQL PUBLICATIONS, REPLICA IDENTITY FULL, reference counting, and unprivileged errors", async () => {
      const customPub = `ets_pm_${runTag}`;
      await admin.query(`
        CREATE TABLE "${schemaName}".pm_alpha (id INT PRIMARY KEY, name TEXT);
        CREATE TABLE "${schemaName}".pm_beta (id INT PRIMARY KEY, name TEXT);
      `);
      const oidRes = await admin.query(`
        SELECT c.relname, c.oid, c.relreplident
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = '${schemaName}' AND c.relname IN ('pm_alpha', 'pm_beta')
      `);
      const oids = Object.fromEntries(
        oidRes[0]!.rows.map((r) => [r.relname!, Number(r.oid!)])
      );

      const pm = new PublicationManager({
        databaseUrl: PG_SUPER_URL,
        publicationName: customPub,
        updateDebounceTimeoutMs: 15,
      });

      try {
        const { created } = await pm.ensurePublicationExists();
        assert.equal(created, true);

        // Concurrent debounced addShape calls coalesce into one publication update
        await Promise.all([
          pm.addShape("h1", {
            oid: oids.pm_alpha!,
            schema: schemaName,
            table: "pm_alpha",
          }),
          pm.addShape("h2", {
            oid: oids.pm_alpha!,
            schema: schemaName,
            table: "pm_alpha",
          }),
          pm.addShape("h3", {
            oid: oids.pm_beta!,
            schema: schemaName,
            table: "pm_beta",
          }),
        ]);

        let pubTables = await pm.getPublicationTables();
        assert.deepEqual(
          pubTables.map((t) => t.table).sort(),
          ["pm_alpha", "pm_beta"]
        );
        // Both tables were automatically upgraded to REPLICA IDENTITY FULL ('f')!
        assert.ok(pubTables.every((t) => t.replicaIdentity === "f"));

        // Removing h1 leaves pm_alpha published because h2 still references it
        await pm.removeShape("h1");
        pubTables = await pm.getPublicationTables();
        assert.deepEqual(
          pubTables.map((t) => t.table).sort(),
          ["pm_alpha", "pm_beta"]
        );

        // Removing h2 drops pm_alpha from publication while preserving pm_beta!
        await pm.removeShape("h2");
        pubTables = await pm.getPublicationTables();
        assert.deepEqual(
          pubTables.map((t) => t.table),
          ["pm_beta"]
        );

        // Unprivileged user with manualTablePublishing=true raises DbConfigurationError when table missing from publication
        const unprivPm = new PublicationManager({
          databaseUrl: PG_UNPRIV_URL,
          publicationName: customPub,
          manualTablePublishing: true,
        });
        await assert.rejects(
          () =>
            unprivPm.addShape("h_unpriv", {
              oid: oids.pm_alpha!,
              schema: schemaName,
              table: "pm_alpha",
            }),
          (err: unknown) =>
            err instanceof DbConfigurationError &&
            err.type === "relation_missing_from_publication"
        );
        await unprivPm.close();
      } finally {
        await pm.close();
        await admin
          .query(`DROP PUBLICATION IF EXISTS "${customPub}"`)
          .catch(() => {});
      }
    });

    it("streams live partitioned tables including dynamically attached child partitions and child TRUNCATE", async () => {
      await admin.query(`
        CREATE TABLE "${schemaName}".events (
          id INT NOT NULL,
          region TEXT NOT NULL,
          payload TEXT NOT NULL,
          PRIMARY KEY (id, region)
        ) PARTITION BY LIST (region);

        CREATE TABLE "${schemaName}".events_us PARTITION OF "${schemaName}".events FOR VALUES IN ('us');
        INSERT INTO "${schemaName}".events VALUES (1, 'us', 'initial-us');
      `);

      const stream = new ShapeStream({
        url: `${electric.url}/v1/shape`,
        params: {
          schema: schemaName,
          table: "events",
        },
      });
      const shape = new Shape<{ id: number; region: string; payload: string }>(
        stream
      );

      try {
        const initial = await shape.rows;
        assert.deepEqual(initial, [
          { id: 1, region: "us", payload: "initial-us" },
        ]);

        // Dynamically attach a brand-new partition `events_eu` and insert into it in the SAME transaction!
        await admin.query(`
          BEGIN;
          CREATE TABLE "${schemaName}".events_eu PARTITION OF "${schemaName}".events FOR VALUES IN ('eu');
          ALTER TABLE "${schemaName}".events_eu REPLICA IDENTITY FULL;
          INSERT INTO "${schemaName}".events VALUES (2, 'eu', 'dynamic-eu');
          COMMIT;
        `);

        await waitFor(() => shape.currentRows.length === 2);
        assert.deepEqual(
          shape.currentRows.map((r) => r.payload).sort(),
          ["dynamic-eu", "initial-us"]
        );

        // Truncate child partition `events_us` -> invalidates root shape -> client automatically 409 refetches remaining `events_eu`!
        await admin.query(`TRUNCATE TABLE "${schemaName}".events_us`);
        await waitFor(
          () =>
            shape.currentRows.length === 1 &&
            shape.currentRows[0]?.region === "eu"
        );
      } finally {
        shape.unsubscribe();
        stream.stop();
      }
    });

    it("syncs live PostgreSQL multi-table subquery shapes with real move-ins and move-outs", async () => {
      await admin.query(`
        CREATE TABLE "${schemaName}".teams (
          id TEXT PRIMARY KEY,
          active BOOLEAN NOT NULL
        );
        CREATE TABLE "${schemaName}".members (
          id TEXT PRIMARY KEY,
          team_id TEXT NOT NULL,
          username TEXT NOT NULL
        );
        INSERT INTO "${schemaName}".teams VALUES ('t1', true), ('t2', false);
        INSERT INTO "${schemaName}".members VALUES
          ('m1', 't1', 'alice'),
          ('m2', 't2', 'bob');
      `);

      const rawEvents: ShapeLogMessage[] = [];
      const stream = new ShapeStream({
        url: `${electric.url}/v1/shape`,
        params: {
          schema: schemaName,
          table: "members",
          where: `team_id IN (SELECT id FROM "${schemaName}".teams WHERE active = true)`,
        },
      });
      stream.subscribe((msgs) => {
        rawEvents.push(...msgs);
      });
      const shape = new Shape<{ id: string; team_id: string; username: string }>(
        stream
      );

      try {
        const rows = await shape.rows;
        assert.deepEqual(rows.map((r) => r.username), ["alice"]);

        // Activate `t2` in PostgreSQL -> `bob` moves in via live PostgreSQL snapshot query!
        await admin.query(
          `UPDATE "${schemaName}".teams SET active = true WHERE id = 't2'`
        );
        await waitFor(() => shape.currentRows.length === 2);
        assert.deepEqual(
          shape.currentRows.map((r) => r.username).sort(),
          ["alice", "bob"]
        );

        // Deactivate `t1` in PostgreSQL -> `alice` moves out via `event: "move-out"` pattern!
        await admin.query(
          `UPDATE "${schemaName}".teams SET active = false WHERE id = 't1'`
        );
        await waitFor(
          () =>
            shape.currentRows.length === 1 &&
            shape.currentRows[0]?.username === "bob"
        );
        assert.equal(
          rawEvents.some(
            (m) =>
              (isEventMessage(m) && m.headers.event === "move-out") ||
              ("headers" in m &&
                "operation" in m.headers &&
                m.headers.operation === "delete" &&
                (m as { value?: { id?: string } }).value?.id === "m1")
          ),
          true
        );
      } finally {
        shape.unsubscribe();
        stream.stop();
      }
    });
  }
);
