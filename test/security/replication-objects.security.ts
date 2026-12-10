/**
 * Someone changes the server's publication while it runs.
 *
 * The server depends on two objects in the customer's database: a replication slot and
 * a publication. A cleanup script, a migration tool or a colleague can drop or alter
 * the publication at any time, and Postgres does not tell the server. From that moment
 * Postgres sends fewer changes than the server believes, or none.
 *
 * A slot that is lost while the server is stopped is covered for shapes by
 * `test/replication-slot-loss.test.ts`. The last suite here adds what that file leaves
 * out: live queries, and a slot that disappears under the running server, which is what
 * a failover to a replica without the slot looks like from the server's side.
 *
 * The rule: within a few seconds every client again holds what Postgres has, after
 * being told to start over if need be. What must not happen is the quiet outcome:
 * clients keep stale rows, new clients are handed the same stale rows, and
 * `/v1/health` says everything is fine.
 *
 * Each scenario gets a server of its own. Clients on both routes follow a table,
 * someone changes the publication, the application keeps writing, and every client is
 * then compared with Postgres. Changes to the replica identity that Postgres itself
 * punishes by refusing the application's UPDATE and DELETE are the operator's own
 * doing and are not tested here.
 *
 * Known gaps are marked with their issue and fail under SECURITY_STRICT=1.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { TargetServer, knownGap, openAdmin, request, rowsOf, sleep, uniqueTag } from "./harness.ts";
import { ShapeMirror, canonicalRow } from "./mirror.ts";

/** A publication dropped or altered under the running server goes unnoticed. */
const ISSUE = "(#117)";

const pgAvailable = await probeLivePostgres();

const TAG = uniqueTag().toLowerCase().replace(/[^a-z0-9_]/g, "_");
/** The server has this long to notice and put every client right. */
const NOTICED_WITHIN_MS = 8_000;
/** Reconnects allowed in that time when the stream fails for a reason that will not go away. */
const MAX_RETRIES = 12;
const SERVER_ENV = { ELECTRIC_INSECURE: "true", ELECTRIC_SCHEMA_CHECK_INTERVAL_MS: "500" };

interface Names {
  publication: string;
  table: string;
  other: string;
}

interface Scenario {
  name: string;
  /** What someone does to the replication objects, as SQL. */
  change: (n: Names) => string[];
  /** What is known to go wrong today: why, for which clients, and whether health and reconnects are part of it. */
  gap?: { reason: string; clients: readonly Client[]; retries?: boolean };
}

const CLIENTS = [
  "a shape on the table",
  "a filtered shape on the table",
  "a live query on the table",
  "a shape on another table",
  "a client that arrives new",
] as const;
type Client = (typeof CLIENTS)[number];

const SCENARIOS: Scenario[] = [
  { name: "nothing is changed (control)", change: () => [] },
  {
    name: "the table's replica identity is set back to the default",
    change: (n) => [`ALTER TABLE ${n.table} REPLICA IDENTITY DEFAULT`],
    gap: {
      reason: "updates then arrive without the old row, and a live query keeps rows that left its filter",
      clients: ["a live query on the table"],
    },
  },
  {
    name: "the publication is dropped",
    change: (n) => [`DROP PUBLICATION ${n.publication}`],
    gap: { reason: "replication fails for good and every shape and live query goes stale", clients: CLIENTS, retries: true },
  },
  {
    name: "the publication is renamed",
    change: (n) => [`ALTER PUBLICATION ${n.publication} RENAME TO ${n.publication}_old`],
    gap: { reason: "replication fails for good and every shape and live query goes stale", clients: CLIENTS, retries: true },
  },
  {
    name: "the table is taken out of the publication",
    change: (n) => [`ALTER PUBLICATION ${n.publication} DROP TABLE ${n.table}`],
    gap: {
      reason: "the table's changes stop arriving and nothing notices",
      clients: ["a shape on the table", "a filtered shape on the table", "a live query on the table", "a client that arrives new"],
    },
  },
  {
    name: "the publication is limited to inserts",
    change: (n) => [`ALTER PUBLICATION ${n.publication} SET (publish = 'insert')`],
    gap: { reason: "updates and deletes stop arriving and nothing notices", clients: CLIENTS },
  },
  {
    name: "a row filter is put on the table in the publication",
    change: (n) => [`ALTER PUBLICATION ${n.publication} SET TABLE ${n.table} WHERE (g = 'in'), ${n.other}`],
    gap: {
      reason: "Postgres rewrites the changes to fit the filter and shapes that hold other rows go wrong",
      clients: ["a shape on the table", "a client that arrives new"],
    },
  },
];

interface Outcome {
  /** Statements of the application that Postgres refused after the change. */
  applicationErrors: string[];
  /** Per client: undefined when it holds what Postgres has, else what is wrong. */
  wrong: Map<Client, string | undefined>;
  /** `/v1/health` answered 200 at least once while a client was still wrong at the end. */
  healthyWhileStale: boolean;
  /** Times the server logged a failed replication stream after the change. */
  retries: number;
  alive: boolean;
}

function difference(mirror: ShapeMirror, truth: string[]): string | undefined {
  if (mirror.refused) return `refused: ${mirror.refused}`;
  const has = [...mirror.rows.values()].map((r) => canonicalRow({ id: r.id, g: r.g, v: r.v })).sort();
  const extra = has.filter((r) => !truth.includes(r));
  const missing = truth.filter((r) => !has.includes(r));
  if (extra.length === 0 && missing.length === 0) return undefined;
  return `${extra.length} row(s) Postgres does not have (${extra[0] ?? "-"}), ${missing.length} row(s) missing (${missing[0] ?? "-"})`;
}

describe("the publication is changed under the running server", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  const outcomes = new Map<string, Outcome | Error>();
  const tables: string[] = [];

  async function run(scenario: Scenario, index: number): Promise<Outcome> {
    // One connection per scenario: they run at the same time.
    const db = await openAdmin();
    const table = `ro_${TAG}_${index}`;
    const other = `${table}_other`;
    tables.push(table, other);
    let server: TargetServer | undefined;
    try {
      for (const t of [table, other]) {
        await db.query(`CREATE TABLE ${t} (id int PRIMARY KEY, g text, v text)`);
        await db.query(`INSERT INTO ${t} VALUES (1, 'in', 'a'), (2, 'in', 'b'), (3, 'out', 'c')`);
      }
      server = await TargetServer.start({ env: SERVER_ENV });
      const port = (): number => server!.port;
      const names: Names = { publication: server.publicationName, table, other };
      const liveSql = `SELECT id, g, v FROM ${table} WHERE g = 'in'`;
      const followers: Array<[Client, ShapeMirror, string]> = [
        ["a shape on the table", new ShapeMirror(port, { table }), `SELECT id, g, v FROM ${table}`],
        ["a filtered shape on the table", new ShapeMirror(port, { table, where: `g = 'in'` }), liveSql],
        ["a live query on the table", new ShapeMirror(port, { sql: liveSql }, "/v1/query"), liveSql],
        ["a shape on another table", new ShapeMirror(port, { table: other }), `SELECT id, g, v FROM ${other}`],
      ];
      for (const [, mirror] of followers) await mirror.catchUp();

      for (const sql of scenario.change(names)) await db.query(sql);
      const logBefore = server.logs().length;

      // The application carries on: a new row, a row that leaves the filter, one that enters it, a change, a delete.
      const applicationErrors: string[] = [];
      for (const sql of [
        `INSERT INTO ${table} VALUES (4, 'in', 'd')`,
        `UPDATE ${table} SET g = 'out' WHERE id = 1`,
        `UPDATE ${table} SET g = 'in' WHERE id = 3`,
        `UPDATE ${table} SET v = 'b2' WHERE id = 2`,
        `DELETE FROM ${table} WHERE id = 2`,
        `INSERT INTO ${other} VALUES (4, 'in', 'd')`,
        `DELETE FROM ${other} WHERE id = 1`,
      ]) {
        await db.query(sql).catch((err: unknown) => applicationErrors.push(`${sql}: ${String(err).slice(0, 160)}`));
      }

      const wrong = new Map<Client, string | undefined>();
      const deadline = Date.now() + NOTICED_WITHIN_MS;
      for (;;) {
        for (const [client, mirror, truthSql] of followers) {
          await mirror.catchUp();
          wrong.set(client, difference(mirror, (await rowsOf(db, truthSql)).map(canonicalRow).sort()));
        }
        const fresh = new ShapeMirror(port, { table });
        await fresh.catchUp();
        wrong.set("a client that arrives new", difference(fresh, (await rowsOf(db, `SELECT id, g, v FROM ${table}`)).map(canonicalRow).sort()));
        if ([...wrong.values()].every((w) => w === undefined) || Date.now() > deadline) break;
        await sleep(400);
      }

      let healthyWhileStale = false;
      if ([...wrong.values()].some((w) => w !== undefined)) {
        for (let i = 0; i < 10 && !healthyWhileStale; i++) {
          const res = await request(server.port, "/v1/health", { timeoutMs: 2_000 }).catch(() => undefined);
          if (res?.status === 200) healthyWhileStale = true;
          await sleep(100);
        }
      }
      const retries = server.logs().slice(logBefore).split("replication stream failed").length - 1;
      return { applicationErrors, wrong, healthyWhileStale, retries, alive: server.alive() };
    } finally {
      if (server) {
        await server.stop().catch(() => {});
        await server.dropReplicationObjects(db).catch(() => {});
        await db.query(`DROP PUBLICATION IF EXISTS ${server.publicationName}_old`).catch(() => {});
      }
      await db.close().catch(() => {});
    }
  }

  before(async () => {
    admin = await openAdmin();
    await Promise.all(
      SCENARIOS.map(async (scenario, index) => {
        outcomes.set(scenario.name, await run(scenario, index).catch((err: unknown) => (err instanceof Error ? err : new Error(String(err)))));
      })
    );
  });

  after(async () => {
    for (const t of tables) await admin.query(`DROP TABLE IF EXISTS ${t}`).catch(() => {});
    await admin.close();
  });

  function outcomeOf(scenario: Scenario): Outcome {
    const outcome = outcomes.get(scenario.name);
    if (outcome instanceof Error) throw outcome;
    assert.ok(outcome, "the scenario did not run");
    return outcome;
  }

  for (const scenario of SCENARIOS) {
    describe(scenario.name, () => {
      const gap = scenario.gap ? knownGap(`${scenario.gap.reason} ${ISSUE}`) : {};

      it("the application's statements keep working and the server keeps running", () => {
        const outcome = outcomeOf(scenario);
        assert.deepEqual(outcome.applicationErrors, []);
        assert.ok(outcome.alive, "the server exited");
      });

      for (const client of CLIENTS) {
        it(`${client} holds what Postgres has within ${NOTICED_WITHIN_MS / 1000} s`, scenario.gap?.clients.includes(client) ? gap : {}, () => {
          assert.equal(outcomeOf(scenario).wrong.get(client), undefined);
        });
      }

      it("/v1/health does not say healthy while clients hold stale rows", gap, () => {
        assert.equal(outcomeOf(scenario).healthyWhileStale, false);
      });

      it(`a failing replication stream is not retried more than ${MAX_RETRIES} times in ${NOTICED_WITHIN_MS / 1000} s`, scenario.gap?.retries ? gap : {}, () => {
        const { retries } = outcomeOf(scenario);
        assert.ok(retries <= MAX_RETRIES, `${retries} reconnects`);
      });
    });
  }
});

// ---------------------------------------------------------------------------------------
// The replication slot is lost
// ---------------------------------------------------------------------------------------

const SLOT_LOSSES = ["while the server is stopped", "under the running server"] as const;

const SLOT_CLIENTS: Array<{ label: string; route?: "/v1/query"; params: (t: string) => Record<string, string>; truth: (t: string) => string }> = [
  { label: "a shape", params: (t) => ({ table: t }), truth: (t) => `SELECT id, g, v FROM ${t}` },
  {
    label: "a filtered shape with a column list",
    params: (t) => ({ table: t, where: "g = 1", columns: "id,g" }),
    truth: (t) => `SELECT id, g FROM ${t} WHERE g = 1`,
  },
  {
    label: "a live query that returns rows",
    route: "/v1/query",
    params: (t) => ({ sql: `SELECT id, g, v FROM ${t} WHERE g = 1` }),
    truth: (t) => `SELECT id, g, v FROM ${t} WHERE g = 1`,
  },
  {
    label: "a live query that counts",
    route: "/v1/query",
    params: (t) => ({ sql: `SELECT count(*) AS n, sum(g) AS total FROM ${t}` }),
    truth: (t) => `SELECT count(*) AS n, sum(g) AS total FROM ${t}`,
  },
];

async function slotDifference(admin: PostgresWireClient, mirror: ShapeMirror, truth: string): Promise<string | undefined> {
  try {
    await mirror.catchUp();
  } catch (err) {
    return `no answer: ${String(err).slice(0, 120)}`;
  }
  if (mirror.refused) return `refused: ${mirror.refused.slice(0, 160)}`;
  const want = (await rowsOf(admin, truth)).map(canonicalRow).sort();
  const got = [...mirror.rows.values()].map(canonicalRow).sort();
  if (JSON.stringify(want) === JSON.stringify(got)) return undefined;
  return `Postgres has ${want.length} rows, the client ${got.length}, and they differ`;
}

for (const [index, loss] of SLOT_LOSSES.entries()) {
  describe(`the replication slot is lost ${loss}`, { skip: !pgAvailable }, () => {
    const table = `ro_${TAG}_slot${index}`;
    let admin: PostgresWireClient;
    let server: TargetServer | undefined;
    let setupError: string | undefined;
    let dropped = false;
    const afterLoss = new Map<string, string | undefined>();
    const afterNextWrite = new Map<string, string | undefined>();
    const refetches = new Map<string, number>();
    let health = 0;
    let logs = "";

    before(async () => {
      admin = await openAdmin();
      try {
        await admin.query(`CREATE TABLE ${table} (id int PRIMARY KEY, g int NOT NULL, v text)`);
        await admin.query(`INSERT INTO ${table} SELECT i, i % 3, 'row ' || i FROM generate_series(1, 60) i`);
        server = await TargetServer.start({ env: SERVER_ENV });
        const port = (): number => server!.port;
        const followers = SLOT_CLIENTS.map((c) => new ShapeMirror(port, c.params(table), c.route));
        for (const follower of followers) await follower.catchUp();
        const slot = server.slotName;
        // What the lost slot would have delivered: rows that enter, leave and change.
        const unseen = `BEGIN; INSERT INTO ${table} VALUES (201, 1, 'while the slot was gone'), (202, 2, 'x'); UPDATE ${table} SET g = 1, v = 'moved in' WHERE id = 3; DELETE FROM ${table} WHERE id = 4; UPDATE ${table} SET g = 0 WHERE id = 7; COMMIT`;
        if (loss === "while the server is stopped") {
          await server.end("SIGTERM");
          await admin.query(`SELECT pg_drop_replication_slot('${slot}')`);
          dropped = true;
          await admin.query(unseen);
          server = await TargetServer.start({ env: SERVER_ENV, resume: server });
        } else {
          for (let i = 0; i < 400 && !dropped; i++) {
            await admin.query(
              `SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = '${slot}' AND active_pid IS NOT NULL`
            );
            try {
              await admin.query(`SELECT pg_drop_replication_slot('${slot}')`);
              dropped = true;
            } catch {
              await sleep(5);
            }
          }
          await admin.query(unseen);
        }
        const deadline = Date.now() + NOTICED_WITHIN_MS;
        for (const [i, c] of SLOT_CLIENTS.entries()) {
          let follower: string | undefined;
          let fresh: string | undefined;
          for (;;) {
            follower = await slotDifference(admin, followers[i]!, c.truth(table));
            fresh = await slotDifference(admin, new ShapeMirror(port, c.params(table), c.route), c.truth(table));
            if ((!follower && !fresh) || Date.now() >= deadline) break;
            await sleep(250);
          }
          afterLoss.set(c.label, follower ? `a client that followed: ${follower}` : fresh ? `a new client: ${fresh}` : undefined);
        }
        await admin.query(`INSERT INTO ${table} VALUES (301, 1, 'after'); DELETE FROM ${table} WHERE id = 10`);
        const second = Date.now() + NOTICED_WITHIN_MS;
        for (const [i, c] of SLOT_CLIENTS.entries()) {
          let follower: string | undefined;
          for (;;) {
            follower = await slotDifference(admin, followers[i]!, c.truth(table));
            if (!follower || Date.now() >= second) break;
            await sleep(250);
          }
          afterNextWrite.set(c.label, follower);
          refetches.set(c.label, followers[i]!.refetches);
        }
        health = (await request(server.port, "/v1/health", { timeoutMs: 5_000 })).status;
        logs = server.logs();
      } catch (err) {
        setupError = String(err).slice(0, 300);
      }
    });

    after(async () => {
      if (server?.alive()) await server.stop();
      await server?.dropReplicationObjects(admin).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
      await admin.close();
    });

    it("the slot was dropped and the server carried on", () => {
      assert.equal(setupError, undefined);
      assert.ok(dropped, "the slot could not be dropped");
      assert.ok(server?.alive(), "the server process ended");
      assert.equal(health, 200);
    });

    it("the log says that the slot could not resume and clients were made to start over", () => {
      assert.match(logs, /slot/i);
      assert.match(logs, /refetch/i);
    });

    for (const c of SLOT_CLIENTS) {
      it(`${c.label}: holds what Postgres holds although the slot never delivered the changes`, () => {
        assert.ok(afterLoss.has(c.label), `not reached: ${setupError}`);
        assert.equal(afterLoss.get(c.label), undefined);
      });
      it(`${c.label}: follows the next write`, () => {
        assert.ok(afterNextWrite.has(c.label), `not reached: ${setupError}`);
        assert.equal(afterNextWrite.get(c.label), undefined);
      });
      it(`${c.label}: was told to start over once, not in a loop`, () => {
        const count = refetches.get(c.label) ?? -1;
        assert.ok(count >= 1 && count <= 3, `${count} refetches`);
      });
    }
  });
}
