/**
 * Every kind of write an application makes.
 *
 * The other suites write with plain INSERT, UPDATE and DELETE. Applications also load
 * rows with COPY, upsert with MERGE and ON CONFLICT, and let the database write for
 * them: a deleted parent takes its children along (ON DELETE CASCADE), a changed key is
 * followed by every row that points at it (ON UPDATE CASCADE), a trigger adds an audit
 * row, changes the row being written or updates a counter on another table, a rule adds
 * a row, a deferred trigger writes at commit. Transactions roll back in part
 * (savepoints, exception blocks), touch the same row several times, end in an error or
 * with their session killed, are prepared and committed later by someone else
 * (two-phase commit), or empty a table and fill it again.
 *
 * To the server all of these arrive as changes in the replication stream, but not the
 * same way: a cascade is a second change in the same transaction that no statement
 * named, a rolled back savepoint is a sub-transaction that must be dropped, a TRUNCATE
 * is no row change at all. So one server follows four tables through each kind of
 * write, one kind per step, and after every step each client (shapes, filtered shapes,
 * a shape with a subquery, live queries with a join, a GROUP BY and a top-N) must hold
 * what Postgres holds: the clients that followed along and clients that arrive new.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { LIVE_PG_URL, probeLivePostgres } from "../live-pg.ts";
import { TargetServer, openAdmin, rowsOf, sleep, uniqueTag } from "./harness.ts";
import { ShapeMirror, canonicalRow } from "./mirror.ts";
import { PostgresWireClient } from "../../src/pg/wire.ts";

const pgAvailable = await probeLivePostgres();
const ENV = { SLIPSTREAM_INSECURE: "true" };

interface Tables {
  parents: string;
  children: string;
  notes: string;
  audit: string;
  tick: string;
  tag: string;
}

interface Client {
  label: string;
  route?: "/v1/query";
  params: (t: Tables) => Record<string, string>;
  truth: (t: Tables) => string;
}
const shape = (label: string, params: Client["params"], truth: Client["truth"]): Client => ({ label: `shape: ${label}`, params, truth });
const live = (label: string, sql: Client["truth"]): Client => ({
  label: `live query: ${label}`,
  route: "/v1/query",
  params: (t) => ({ sql: sql(t) }),
  truth: sql,
});

const CLIENTS: Client[] = [
  shape("all children", (t) => ({ table: t.children }), (t) => `SELECT * FROM "${t.children}"`),
  shape("children with n > 50", (t) => ({ table: t.children, where: "n > 50" }), (t) => `SELECT * FROM "${t.children}" WHERE n > 50`),
  shape(
    "children of active parents (subquery)",
    (t) => ({ table: t.children, where: `parent_id IN (SELECT id FROM "${t.parents}" WHERE active)` }),
    (t) => `SELECT * FROM "${t.children}" WHERE parent_id IN (SELECT id FROM "${t.parents}" WHERE active)`
  ),
  shape("two columns of the children", (t) => ({ table: t.children, columns: "id,n" }), (t) => `SELECT id, n FROM "${t.children}"`),
  shape("all parents", (t) => ({ table: t.parents }), (t) => `SELECT id, active::text AS active, team, kids FROM "${t.parents}"`),
  shape(
    "parents with more than five children",
    (t) => ({ table: t.parents, where: "kids > 5" }),
    (t) => `SELECT id, active::text AS active, team, kids FROM "${t.parents}" WHERE kids > 5`
  ),
  shape("all notes", (t) => ({ table: t.notes }), (t) => `SELECT * FROM "${t.notes}"`),
  shape("notes without a child", (t) => ({ table: t.notes, where: "child_id IS NULL" }), (t) => `SELECT * FROM "${t.notes}" WHERE child_id IS NULL`),
  shape("the audit table", (t) => ({ table: t.audit }), (t) => `SELECT * FROM "${t.audit}"`),
  shape("audit rows for deletes", (t) => ({ table: t.audit, where: "what = 'delete'" }), (t) => `SELECT * FROM "${t.audit}" WHERE what = 'delete'`),
  live("children joined to their active parents", (t) => `SELECT c.id, c.body, c.n, p.team FROM "${t.children}" c JOIN "${t.parents}" p ON p.id = c.parent_id WHERE p.active`),
  live("count and sum per parent", (t) => `SELECT parent_id, count(*) AS cnt, sum(n) AS total FROM "${t.children}" GROUP BY parent_id`),
  live("the ten largest children", (t) => `SELECT id, n FROM "${t.children}" ORDER BY n DESC, id LIMIT 10`),
  live("notes joined to their child", (t) => `SELECT n.id, n.txt, c.body FROM "${t.notes}" n JOIN "${t.children}" c ON c.id = n.child_id`),
  live("audit rows counted by kind", (t) => `SELECT what, count(*) AS cnt FROM "${t.audit}" GROUP BY what`),
];

interface Context {
  t: Tables;
  admin: PostgresWireClient;
  /** A second session, for transactions that stay open while the first one works. */
  other: () => PostgresWireClient;
  /** Ends the second session's connection from the outside and opens a new one. */
  killOther: () => Promise<void>;
  /** Stops the server, runs the writes, starts the server again on the same storage. */
  whileDown: (writes: () => Promise<unknown>) => Promise<void>;
}

interface Step {
  name: string;
  /** What the database must offer for this step. */
  needs?: "merge" | "prepared transactions";
  run: (c: Context) => Promise<unknown>;
}

const STEPS: Step[] = [
  {
    name: "COPY loads rows",
    run: ({ admin, t }) =>
      admin.query(
        `COPY "${t.children}" (id, parent_id, body, n) FROM PROGRAM 'printf "1001,1,copied,10\\n1002,2,copied,60\\n1003,5,bump,70\\n"' WITH (FORMAT csv)`
      ),
  },
  {
    name: "MERGE inserts, updates and deletes in one statement",
    needs: "merge",
    run: ({ admin, t }) =>
      admin.query(`
        MERGE INTO "${t.children}" c USING (VALUES (1001, 99), (1002, -1), (1010, 55), (7, 3)) AS v(id, n) ON c.id = v.id
        WHEN MATCHED AND v.n < 0 THEN DELETE
        WHEN MATCHED THEN UPDATE SET n = v.n
        WHEN NOT MATCHED THEN INSERT (id, parent_id, body, n) VALUES (v.id, 6, 'merged', v.n)`),
  },
  {
    name: "INSERT ... ON CONFLICT updates some rows and skips others",
    run: async ({ admin, t }) => {
      await admin.query(
        `INSERT INTO "${t.children}" VALUES (1010, 6, 'again', 1), (1011, 7, 'fresh', 2), (8, 1, 'upserted', 0)
         ON CONFLICT (id) DO UPDATE SET n = "${t.children}".n + EXCLUDED.n, body = EXCLUDED.body`
      );
      await admin.query(`INSERT INTO "${t.children}" VALUES (9, 1, 'ignored', 0), (1012, 8, 'kept', 91) ON CONFLICT DO NOTHING`);
    },
  },
  { name: "a parent is deleted and its children go with it (ON DELETE CASCADE)", run: ({ admin, t }) => admin.query(`DELETE FROM "${t.parents}" WHERE id = 3`) },
  { name: "a parent's key changes and its children follow (ON UPDATE CASCADE)", run: ({ admin, t }) => admin.query(`UPDATE "${t.parents}" SET id = 104 WHERE id = 4`) },
  { name: "children are deleted and their notes lose the reference (ON DELETE SET NULL)", run: ({ admin, t }) => admin.query(`DELETE FROM "${t.children}" WHERE id IN (5, 17)`) },
  {
    name: "a BEFORE trigger changes the row that is written",
    run: ({ admin, t }) => admin.query(`INSERT INTO "${t.children}" VALUES (1020, 1, 'bump', 5); UPDATE "${t.children}" SET body = 'bump' WHERE id IN (6, 18)`),
  },
  { name: "a rule adds a row to another table", run: ({ admin, t }) => admin.query(`DELETE FROM "${t.notes}" WHERE id IN (1, 2)`) },
  {
    name: "a deferred trigger writes when the transaction commits",
    run: ({ admin, t }) =>
      admin.query(`BEGIN; INSERT INTO "${t.notes}" VALUES (101, 6, 'late'), (102, NULL, 'late'); UPDATE "${t.children}" SET n = n + 1 WHERE id = 6; COMMIT`),
  },
  {
    name: "part of a transaction is rolled back to a savepoint",
    run: ({ admin, t }) =>
      admin.query(`
        BEGIN;
        INSERT INTO "${t.children}" VALUES (1030, 2, 'kept', 51);
        SAVEPOINT a;
        INSERT INTO "${t.children}" VALUES (1031, 2, 'gone', 52);
        UPDATE "${t.parents}" SET active = NOT active WHERE id IN (1, 2);
        DELETE FROM "${t.children}" WHERE id = 10;
        ROLLBACK TO a;
        INSERT INTO "${t.children}" VALUES (1032, 1, 'kept', 53);
        SAVEPOINT b;
        UPDATE "${t.children}" SET n = 77 WHERE id = 1030;
        RELEASE b;
        COMMIT`),
  },
  {
    name: "200 sub-transactions in one transaction, every other one rolled back",
    run: ({ admin, t }) =>
      admin.query(`
        DO $do$ BEGIN
          FOR i IN 1..200 LOOP
            BEGIN
              INSERT INTO "${t.children}" VALUES (2000 + i, 1 + i % 2, 'sub', i % 100);
              IF i % 2 = 0 THEN RAISE EXCEPTION 'undo'; END IF;
            EXCEPTION WHEN OTHERS THEN NULL;
            END;
          END LOOP;
        END $do$`),
  },
  {
    name: "a row is inserted, updated and deleted in one transaction",
    run: ({ admin, t }) =>
      admin.query(`BEGIN; INSERT INTO "${t.children}" VALUES (1040, 1, 'brief', 60); UPDATE "${t.children}" SET n = 61 WHERE id = 1040; DELETE FROM "${t.children}" WHERE id = 1040; COMMIT`),
  },
  {
    name: "a row is deleted and inserted again under the same key in one transaction",
    run: ({ admin, t }) => admin.query(`BEGIN; DELETE FROM "${t.children}" WHERE id = 11; INSERT INTO "${t.children}" VALUES (11, 2, 'reborn', 88); COMMIT`),
  },
  {
    name: "two rows swap their keys in one transaction",
    run: ({ admin, t }) =>
      admin.query(
        `BEGIN; UPDATE "${t.children}" SET id = -1 WHERE id = 12; UPDATE "${t.children}" SET id = 12 WHERE id = 13; UPDATE "${t.children}" SET id = 13 WHERE id = -1; COMMIT`
      ),
  },
  {
    name: "one statement deletes rows and inserts them under new keys (writing CTE)",
    run: ({ admin, t }) =>
      admin.query(
        `WITH moved AS (DELETE FROM "${t.children}" WHERE id BETWEEN 20 AND 24 RETURNING *) INSERT INTO "${t.children}" SELECT id + 3000, parent_id, body || ' moved', n FROM moved`
      ),
  },
  {
    name: "UPDATE ... FROM and DELETE ... USING across tables",
    run: async ({ admin, t }) => {
      await admin.query(`UPDATE "${t.children}" c SET n = p.team * 40 FROM "${t.parents}" p WHERE p.id = c.parent_id AND p.active AND c.id < 40`);
      await admin.query(`DELETE FROM "${t.notes}" n USING "${t.children}" c WHERE c.id = n.child_id AND c.n > 60`);
    },
  },
  {
    name: "updates that change nothing",
    run: ({ admin, t }) => admin.query(`UPDATE "${t.children}" SET n = n WHERE id < 30; UPDATE "${t.parents}" SET team = team`),
  },
  {
    name: "a transaction ends in an error",
    run: async ({ admin, t }) => {
      await admin
        .query(`BEGIN; INSERT INTO "${t.children}" VALUES (1100, 1, 'never', 99); UPDATE "${t.parents}" SET active = NOT active; INSERT INTO "${t.children}" VALUES (1100, 1, 'twice', 99); COMMIT`)
        .then(
          () => assert.fail("Postgres accepted a duplicate key"),
          () => admin.query("ROLLBACK")
        );
    },
  },
  {
    name: "a session is killed in the middle of its transaction",
    run: async ({ other, killOther, t }) => {
      await other().query(`BEGIN; INSERT INTO "${t.children}" VALUES (1101, 1, 'never', 99); UPDATE "${t.parents}" SET active = NOT active`);
      await killOther();
    },
  },
  {
    name: "logical messages in the stream, then a write",
    run: async ({ admin, t }) => {
      await admin.query(`SELECT pg_logical_emit_message(true, 'app', 'in a transaction')`);
      await admin.query(`SELECT pg_logical_emit_message(false, 'app', 'outside any transaction')`);
      await admin.query(`BEGIN; SELECT pg_logical_emit_message(true, 'app', repeat('x', 100000)); INSERT INTO "${t.children}" VALUES (1110, 1, 'after a message', 64); COMMIT`);
    },
  },
  {
    name: "100 rows in one statement, each firing triggers that write to two other tables",
    run: ({ admin, t }) => admin.query(`INSERT INTO "${t.children}" SELECT 4000 + g, 1 + g % 2, 'bulk', g % 100 FROM generate_series(1, 100) g`),
  },
  {
    name: "writes while the table's triggers are switched off",
    run: ({ admin, t }) =>
      admin.query(
        `ALTER TABLE "${t.children}" DISABLE TRIGGER USER; INSERT INTO "${t.children}" VALUES (1120, 1, 'bump', 5); DELETE FROM "${t.children}" WHERE id = 1011; ALTER TABLE "${t.children}" ENABLE TRIGGER USER`
      ),
  },
  {
    name: "writes by a session in replica mode: no triggers, no foreign keys, an orphan row",
    run: async ({ other, t }) => {
      await other().query(`SET session_replication_role = replica`);
      await other().query(`INSERT INTO "${t.children}" VALUES (1130, 9999, 'orphan', 70); DELETE FROM "${t.parents}" WHERE id = 2`);
      await other().query(`RESET session_replication_role`);
    },
  },
  {
    name: "a prepared transaction is committed later by another session (two-phase commit)",
    needs: "prepared transactions",
    run: async ({ admin, other, t }) => {
      await other().query(
        `BEGIN; INSERT INTO "${t.children}" VALUES (1140, 1, 'prepared', 71); UPDATE "${t.parents}" SET active = NOT active WHERE id = 5; PREPARE TRANSACTION 'ws_${t.tag}_a'`
      );
      // The prepared transaction keeps its row locks (parents 1 and 5), so the write in between stays clear of them.
      await admin.query(`INSERT INTO "${t.children}" VALUES (1141, 7, 'between', 72)`);
      await sleep(300);
      await admin.query(`COMMIT PREPARED 'ws_${t.tag}_a'`);
    },
  },
  {
    name: "a prepared transaction is rolled back later (two-phase commit)",
    needs: "prepared transactions",
    run: async ({ admin, other, t }) => {
      await other().query(`BEGIN; INSERT INTO "${t.children}" VALUES (1142, 1, 'never', 73); DELETE FROM "${t.parents}" WHERE id = 1; PREPARE TRANSACTION 'ws_${t.tag}_b'`);
      await admin.query(`INSERT INTO "${t.notes}" VALUES (103, NULL, 'between')`);
      await admin.query(`ROLLBACK PREPARED 'ws_${t.tag}_b'`);
    },
  },
  {
    name: "a table is emptied and filled again in one transaction (TRUNCATE, then INSERT)",
    run: ({ admin, t }) => admin.query(`BEGIN; TRUNCATE "${t.notes}"; INSERT INTO "${t.notes}" SELECT g, NULL, 'refilled ' || g FROM generate_series(1, 5) g; COMMIT`),
  },
  {
    name: "two tables are emptied with RESTART IDENTITY, then keys are used again",
    run: async ({ admin, t }) => {
      await admin.query(`TRUNCATE "${t.audit}", "${t.notes}" RESTART IDENTITY`);
      await admin.query(`INSERT INTO "${t.children}" VALUES (1150, 1, 'after truncate', 66), (1151, 1, 'after truncate', 67); DELETE FROM "${t.children}" WHERE id = 1150`);
    },
  },
  { name: "TRUNCATE ... CASCADE empties the tables that reference the one named", run: ({ admin, t }) => admin.query(`TRUNCATE "${t.parents}" CASCADE`) },
  {
    name: "the emptied tables are filled again",
    run: async ({ admin, t }) => {
      await admin.query(`INSERT INTO "${t.parents}" SELECT g, g % 2 = 0, g % 3, 0 FROM generate_series(1, 6) g`);
      await admin.query(`INSERT INTO "${t.children}" SELECT g, 1 + g % 6, 'second life ' || g, (g * 7) % 100 FROM generate_series(1, 30) g`);
      await admin.query(`INSERT INTO "${t.notes}" SELECT g, g, 'note ' || g FROM generate_series(1, 10) g`);
    },
  },
  {
    name: "cascades, savepoints and a TRUNCATE happen while the server is stopped",
    run: ({ admin, t, whileDown }) =>
      whileDown(async () => {
        await admin.query(`DELETE FROM "${t.parents}" WHERE id = 1`);
        await admin.query(`UPDATE "${t.parents}" SET id = 106 WHERE id = 6`);
        await admin.query(
          `BEGIN; INSERT INTO "${t.children}" VALUES (1160, 2, 'kept', 81); SAVEPOINT a; DELETE FROM "${t.children}" WHERE parent_id = 2; ROLLBACK TO a; UPDATE "${t.parents}" SET active = NOT active WHERE id = 3; COMMIT`
        );
        await admin.query(`TRUNCATE "${t.notes}"`);
        await admin.query(`INSERT INTO "${t.notes}" VALUES (1, 1160, 'after the truncate')`);
      }),
  },
];

const WHO = ["clients that followed along", "new clients"] as const;

describe("every kind of write statement: clients hold what Postgres holds", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let other: PostgresWireClient;
  let server: TargetServer;
  const tag = uniqueTag().toLowerCase();
  const t: Tables = { parents: `wsp_${tag}`, children: `wsc_${tag}`, notes: `wsn_${tag}`, audit: `wsa_${tag}`, tick: `wst_${tag}`, tag };
  const firstSync = new Map<string, string | undefined>();
  const verdicts = new Map<string, string | undefined>();
  /** Per step: undefined when Postgres ran it, otherwise why not. A leading "skip:" means the database cannot. */
  const ran = new Map<string, string | undefined>();
  let setupError: string | undefined;

  const mirrorOf = (c: Client): ShapeMirror => new ShapeMirror(() => server.port, c.params(t), c.route);
  const truthOf = async (c: Client): Promise<string[]> => (await rowsOf(admin, c.truth(t))).map(canonicalRow);

  async function difference(mirror: ShapeMirror, want: string[]): Promise<string | undefined> {
    await mirror.catchUp();
    if (mirror.refused) return `refused with ${mirror.refused}`;
    const got = [...mirror.rows.values()].map(canonicalRow);
    const wanted = new Set(want);
    const held = new Set(got);
    const missing = want.filter((row) => !held.has(row));
    const extra = got.filter((row) => !wanted.has(row));
    if (!missing.length && !extra.length && want.length === got.length) return undefined;
    return `Postgres has ${want.length} rows, the client ${got.length}; not held by the client: ${missing.slice(0, 2).join(" ") || "none"}; held but not in Postgres: ${
      extra.slice(0, 2).join(" ") || "none"
    }`;
  }

  /**
   * Waits until the server has confirmed everything committed so far. The position is
   * read inside a transaction that writes to a synced table, so the server is certain to
   * reach it even when the step itself committed nothing.
   */
  async function applied(): Promise<void> {
    const results = await admin.query(`UPDATE "${t.tick}" SET n = n + 1; SELECT pg_current_wal_lsn()::text AS lsn`);
    const lsn = results.at(-1)!.rows[0]!.lsn as string;
    for (const deadline = Date.now() + 15_000; Date.now() < deadline; await sleep(25)) {
      const rows = await rowsOf(admin, `SELECT 1 AS ok FROM pg_replication_slots WHERE slot_name = '${server.slotName}' AND confirmed_flush_lsn >= '${lsn}'::pg_lsn`);
      if (rows.length) return;
    }
    throw new Error("the server did not confirm the writes within 15 s");
  }

  before(async () => {
    try {
      admin = await openAdmin();
      other = await openAdmin();
      const version = Number((await rowsOf(admin, "SHOW server_version_num"))[0]!.server_version_num);
      const prepared = Number((await rowsOf(admin, "SHOW max_prepared_transactions"))[0]!.max_prepared_transactions);
      await admin.query(`
        CREATE TABLE "${t.parents}" (id int PRIMARY KEY, active boolean NOT NULL, team int NOT NULL, kids int NOT NULL DEFAULT 0);
        CREATE TABLE "${t.children}" (id int PRIMARY KEY, parent_id int NOT NULL REFERENCES "${t.parents}" ON UPDATE CASCADE ON DELETE CASCADE, body text, n int NOT NULL);
        CREATE TABLE "${t.notes}" (id int PRIMARY KEY, child_id int REFERENCES "${t.children}" ON UPDATE CASCADE ON DELETE SET NULL, txt text);
        CREATE TABLE "${t.audit}" (id bigserial PRIMARY KEY, what text NOT NULL, child int);
        CREATE TABLE "${t.tick}" (id int PRIMARY KEY, n int NOT NULL);
        INSERT INTO "${t.tick}" VALUES (1, 0);
        CREATE FUNCTION "ws_count_${tag}"() RETURNS trigger LANGUAGE plpgsql AS $fn$
        BEGIN
          IF TG_OP = 'INSERT' THEN
            INSERT INTO "${t.audit}" (what, child) VALUES ('insert', NEW.id);
            UPDATE "${t.parents}" SET kids = kids + 1 WHERE id = NEW.parent_id;
            RETURN NEW;
          END IF;
          INSERT INTO "${t.audit}" (what, child) VALUES ('delete', OLD.id);
          UPDATE "${t.parents}" SET kids = kids - 1 WHERE id = OLD.parent_id;
          RETURN OLD;
        END $fn$;
        CREATE TRIGGER count_children AFTER INSERT OR DELETE ON "${t.children}" FOR EACH ROW EXECUTE FUNCTION "ws_count_${tag}"();
        CREATE FUNCTION "ws_bump_${tag}"() RETURNS trigger LANGUAGE plpgsql AS $fn$
        BEGIN
          IF NEW.body = 'bump' THEN NEW.n := NEW.n + 1000; NEW.body := 'bumped'; END IF;
          RETURN NEW;
        END $fn$;
        CREATE TRIGGER bump BEFORE INSERT OR UPDATE ON "${t.children}" FOR EACH ROW EXECUTE FUNCTION "ws_bump_${tag}"();
        CREATE FUNCTION "ws_late_${tag}"() RETURNS trigger LANGUAGE plpgsql AS $fn$
        BEGIN
          INSERT INTO "${t.audit}" (what, child) VALUES ('note at commit', NEW.child_id);
          RETURN NULL;
        END $fn$;
        CREATE CONSTRAINT TRIGGER late AFTER INSERT ON "${t.notes}" DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION "ws_late_${tag}"();
        CREATE RULE note_deleted AS ON DELETE TO "${t.notes}" DO ALSO INSERT INTO "${t.audit}" (what, child) VALUES ('note deleted', OLD.child_id);
        INSERT INTO "${t.parents}" SELECT g, g % 2 = 0, g % 3, 0 FROM generate_series(1, 12) g;
        INSERT INTO "${t.children}" SELECT g, 1 + g % 12, 'child ' || g, (g * 7) % 100 FROM generate_series(1, 60) g;
        INSERT INTO "${t.notes}" SELECT g, g, 'note ' || g FROM generate_series(1, 20) g;
      `);
      server = await TargetServer.start({ env: ENV });

      const tick = new ShapeMirror(() => server.port, { table: t.tick });
      await tick.catchUp();
      const followers = new Map(CLIENTS.map((c) => [c, mirrorOf(c)]));
      for (const [c, m] of followers) firstSync.set(c.label, await difference(m, await truthOf(c)));

      const context: Context = {
        t,
        admin,
        other: () => other,
        killOther: async () => {
          const pid = (await rowsOf(other, "SELECT pg_backend_pid() AS pid"))[0]!.pid;
          await admin.query(`SELECT pg_terminate_backend(${pid})`);
          await other.close().catch(() => {});
          other = await openAdmin();
        },
        whileDown: async (writes) => {
          await server.end("SIGTERM");
          try {
            await writes();
          } finally {
            server = await TargetServer.start({ env: ENV, resume: server });
          }
        },
      };

      for (const step of STEPS) {
        if (step.needs === "merge" && version < 150000) {
          ran.set(step.name, "skip: MERGE needs Postgres 15");
          continue;
        }
        if (step.needs === "prepared transactions" && prepared === 0) {
          ran.set(step.name, "skip: max_prepared_transactions is 0 on this database");
          continue;
        }
        try {
          await step.run(context);
          await applied();
          ran.set(step.name, undefined);
        } catch (err) {
          ran.set(step.name, String(err).slice(0, 300));
          await admin.query("ROLLBACK").catch(() => {});
          await other.query("ROLLBACK").catch(() => {});
        }
        // Rows a subquery newly selects are read after the change that selected them, so give the server time.
        for (const deadline = Date.now() + 6_000; ; await sleep(200)) {
          let differing = 0;
          for (const c of CLIENTS) {
            const truth = await truthOf(c);
            const found = [await difference(followers.get(c)!, truth), await difference(mirrorOf(c), truth)];
            WHO.forEach((who, i) => {
              verdicts.set(`${step.name} | ${who} | ${c.label}`, found[i]);
              if (found[i]) differing++;
            });
          }
          if (differing === 0 || Date.now() > deadline) break;
        }
      }
    } catch (err) {
      setupError = String((err as Error)?.stack ?? err).slice(0, 600);
    }
  });

  after(async () => {
    if (server?.alive()) await server.stop().catch(() => {});
    await other?.close().catch(() => {});
    if (admin) {
      await admin.query(`ROLLBACK PREPARED 'ws_${tag}_a'`).catch(() => {});
      await admin.query(`ROLLBACK PREPARED 'ws_${tag}_b'`).catch(() => {});
      await server?.dropReplicationObjects(admin).catch(() => {});
      await admin
        .query(
          `DROP TABLE IF EXISTS "${t.notes}", "${t.children}", "${t.parents}", "${t.audit}", "${t.tick}" CASCADE;
           DROP FUNCTION IF EXISTS "ws_count_${tag}"(), "ws_bump_${tag}"(), "ws_late_${tag}"()`
        )
        .catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  it("the tables, triggers and server were set up", () => {
    assert.equal(setupError, undefined);
  });

  it("every client's first sync is what Postgres holds", () => {
    assert.deepEqual(
      [...firstSync].filter(([, d]) => d !== undefined),
      []
    );
    assert.equal(firstSync.size, CLIENTS.length);
  });

  for (const step of STEPS) {
    describe(step.name, () => {
      it("Postgres ran the statements and the server confirmed them", (test) => {
        assert.ok(ran.has(step.name), "the step was not reached");
        const outcome = ran.get(step.name);
        if (outcome?.startsWith("skip:")) return test.skip(outcome.slice(6));
        assert.equal(outcome, undefined);
      });
      for (const who of WHO) {
        describe(who, () => {
          for (const c of CLIENTS) {
            it(c.label, (test) => {
              const outcome = ran.get(step.name);
              if (outcome?.startsWith("skip:")) return test.skip(outcome.slice(6));
              const key = `${step.name} | ${who} | ${c.label}`;
              assert.ok(verdicts.has(key), "the client was not checked");
              assert.equal(verdicts.get(key), undefined);
            });
          }
        });
      }
    });
  }

  it("the server is still running at the end", () => {
    assert.ok(server?.alive(), `the server ended: ${server?.logs().slice(-400)}`);
  });
});
