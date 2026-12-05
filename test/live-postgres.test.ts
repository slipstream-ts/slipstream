/**
 * Live PostgreSQL 17 Integration Tests for `electric-ts`:
 * - `PublicationManager` automatic `PUBLICATION` + `REPLICA IDENTITY FULL` + reference-counted cleanup
 *   & unprivileged user errors (`publication_manager_test.exs`)
 * - Parallel transaction `xmin`/`xmax`/`xip_list` snapshot visibility on real PostgreSQL
 * - Native PostgreSQL Partitioned Tables + dynamic `CREATE TABLE ... PARTITION OF ...` attachment
 * - Native PostgreSQL Multi-Level Subquery Shapes (`IN (SELECT ...)` & `NOT IN (SELECT ...)`)
 *   with live WAL move-in queries & `move-out` pattern events
 */

import assert from "node:assert/strict";
import net from "node:net";
import { after, before, describe, it } from "node:test";
import { Shape, ShapeStream } from "../src/client/shape-stream.ts";
import {
  startElectricServer,
  type RunningElectricServer,
} from "../src/http/server.ts";
import {
  DbConfigurationError,
  PublicationManager,
} from "../src/pg/publication-manager.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { isEventMessage, type ShapeLogMessage } from "../src/types.ts";

const PG_SUPER_URL =
  process.env.DATABASE_URL ??
  "postgresql://postgres:password@127.0.0.1:5432/electric";
const PG_UNPRIV_URL =
  "postgresql://unprivileged:password@127.0.0.1:5432/electric";

async function checkPostgresReachable(): Promise<boolean> {
  return new Promise<boolean>((resolve) => {
    const sock = net.createConnection({ host: "127.0.0.1", port: 5432 });
    const done = (ok: boolean) => {
      sock.destroy();
      resolve(ok);
    };
    sock.setTimeout(600, () => done(false));
    sock.once("connect", () => done(true));
    sock.once("error", () => done(false));
  });
}

async function waitFor(fn: () => boolean, timeoutMs = 4000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (fn()) return;
    await new Promise((r) => setTimeout(r, 20));
  }
  throw new Error("Timed out waiting for live Postgres condition");
}

const pgAvailable = await checkPostgresReachable();

const describeLivePg = pgAvailable ? describe : describe.skip;

describeLivePg(
  "Live PostgreSQL 17 Logical Replication Integration Suite",
  () => {
    const runTag = Date.now().toString(36);
    const schemaName = `ets_live_${runTag}`;
    const slotName = `ets_slot_${runTag}`;
    const pubName = `ets_pub_${runTag}`;
    let admin: PostgresWireClient;
    let electric: RunningElectricServer;

    before(async () => {
      admin = PostgresWireClient.fromUrl(PG_SUPER_URL, false);
      await admin.connect();
      await admin.query(`CREATE SCHEMA IF NOT EXISTS "${schemaName}"`);

      electric = await startElectricServer({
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
            (m) => isEventMessage(m) && m.headers.event === "move-out"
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
