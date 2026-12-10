/**
 * The customer's Postgres is operated on while the server is attached.
 *
 * A database does not only receive queries. It is restarted for an upgrade or a
 * settings change, it crashes and recovers, and now and then it is put back to an
 * earlier state from a backup or a volume snapshot. The server is a guest in that
 * database, so two things must hold:
 *
 * - It must not get in the operator's way. A fast shutdown waits for every replication
 *   connection until its client has confirmed what was sent, so a client that never
 *   confirms keeps the customer's database from going down (and coming back up).
 * - Whatever happened to the database, clients end up with what it holds now, or are
 *   told to start over. After a crash Postgres sends transactions a second time; after
 *   a restore, the rows the server stored belong to a history that no longer exists;
 *   after a failover, the new primary is on another timeline, has no replication slot,
 *   and lacks the commits the replica had not received; a point-in-time recovery from
 *   a base backup ends the same way, at the moment the operator chose.
 *
 * None of this can be done to the shared test database, so the suite runs against a
 * Postgres it starts itself (`own-postgres.ts`) and is skipped where it cannot.
 */

import assert from "node:assert/strict";
import { after, before, describe, it, type TestContext } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { TargetServer, knownGap, rowsOf, sleep, uniqueTag } from "./harness.ts";
import { ShapeMirror, canonicalRow } from "./mirror.ts";
import { OwnPostgres } from "./own-postgres.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";

const pgAvailable = await probeLivePostgres();
const ENV = { ELECTRIC_INSECURE: "true" };

const SHUTDOWN_GAP = "Postgres cannot shut down while the server is attached: it waits for a confirmation the server never sends (#100)";
const RESTORE_GAP = "a database put back to an earlier state is not noticed: clients keep rows that no longer exist (#139)";

const FAILOVER_GAP = "after a failover to a replica that was behind, the server keeps its old log position and skips every change below it (#139)";
const RECOVERY_GAP = "after a point-in-time recovery the server keeps its old log position and skips every change below it (#139)";

/** A fast shutdown that takes longer than this was held up. Alone, Postgres needs a fraction of a second. */
const SHUTDOWN_LIMIT_S = 10;

interface Client {
  label: string;
  route?: "/v1/query";
  params: (p: string, c: string) => Record<string, string>;
  truth: (p: string, c: string) => string;
}
const CLIENTS: Client[] = [
  { label: "a shape", params: (_p, c) => ({ table: c }), truth: (_p, c) => `SELECT * FROM "${c}"` },
  { label: "a filtered shape", params: (_p, c) => ({ table: c, where: "n > 50" }), truth: (_p, c) => `SELECT * FROM "${c}" WHERE n > 50` },
  {
    label: "a shape filtered by a subquery",
    params: (p, c) => ({ table: c, where: `parent_id IN (SELECT id FROM "${p}" WHERE active)` }),
    truth: (p, c) => `SELECT * FROM "${c}" WHERE parent_id IN (SELECT id FROM "${p}" WHERE active)`,
  },
  { label: "a live query", route: "/v1/query", params: (_p, c) => ({ sql: `SELECT id, n FROM "${c}" WHERE n > 50` }), truth: (_p, c) => `SELECT id, n FROM "${c}" WHERE n > 50` },
  {
    label: "a live count",
    route: "/v1/query",
    params: (_p, c) => ({ sql: `SELECT count(*) AS cnt, sum(n) AS total FROM "${c}"` }),
    truth: (_p, c) => `SELECT count(*) AS cnt, sum(n) AS total FROM "${c}"`,
  },
];
const WHO = ["clients that followed along", "new clients"] as const;

describe("the customer's Postgres is operated on while the server is attached", { skip: !pgAvailable }, () => {
  let own: OwnPostgres | undefined;
  let unavailable: string | undefined;

  before(async () => {
    const started = await OwnPostgres.start();
    if (typeof started === "string") unavailable = started;
    else own = started;
  });

  after(async () => {
    await own?.destroy().catch(() => {});
  });

  /** Skips the test where no Postgres of its own could be started. */
  const usable = (t: TestContext, setupError: string | undefined): boolean => {
    if (unavailable) {
      t.skip(unavailable);
      return false;
    }
    assert.equal(setupError, undefined, "the scenario could not be set up");
    return true;
  };

  /** One scenario's tables, server and clients on the suite's own Postgres. */
  class Scenario {
    readonly tag = uniqueTag().toLowerCase();
    readonly parents = `pop_${this.tag}`;
    readonly children = `poc_${this.tag}`;
    admin!: PostgresWireClient;
    server!: TargetServer;
    followers = new Map<Client, ShapeMirror>();

    async open(): Promise<void> {
      this.admin = await own!.connect();
      await this.admin.query(`
        CREATE TABLE "${this.parents}" (id int PRIMARY KEY, active boolean NOT NULL);
        CREATE TABLE "${this.children}" (id int PRIMARY KEY, parent_id int NOT NULL, n int NOT NULL);
        INSERT INTO "${this.parents}" SELECT g, g % 2 = 0 FROM generate_series(1, 10) g;
        INSERT INTO "${this.children}" SELECT g, 1 + g % 10, (g * 7) % 100 FROM generate_series(1, 100) g`);
      this.server = await TargetServer.start({ env: ENV, databaseUrl: own!.url });
      this.followers = new Map(CLIENTS.map((c) => [c, this.mirrorOf(c)]));
      const first = await this.settle(10_000);
      const wrong = [...first].filter(([, d]) => d !== undefined);
      if (wrong.length) throw new Error(`first sync differs: ${JSON.stringify(wrong.slice(0, 2))}`);
    }

    mirrorOf(c: Client): ShapeMirror {
      return new ShapeMirror(() => this.server.port, c.params(this.parents, this.children), c.route);
    }

    async reconnect(): Promise<void> {
      await this.admin?.close().catch(() => {});
      this.admin = await own!.connect();
    }

    async restartServer(): Promise<void> {
      this.server = await TargetServer.start({ env: ENV, databaseUrl: own!.url, resume: this.server });
    }

    private async difference(mirror: ShapeMirror, want: string[]): Promise<string | undefined> {
      await mirror.catchUp().catch((err: unknown) => {
        mirror.refused = `no answer: ${String(err).slice(0, 120)}`;
      });
      if (mirror.refused) return `refused with ${mirror.refused}`;
      const got = [...mirror.rows.values()].map(canonicalRow);
      const wanted = new Set(want);
      const held = new Set(got);
      const missing = want.filter((row) => !held.has(row));
      const extra = got.filter((row) => !wanted.has(row));
      if (!missing.length && !extra.length && want.length === got.length) return undefined;
      return `Postgres has ${want.length} rows, the client ${got.length}; ${missing.length} not held by the client (${missing[0] ?? "none"}); ${extra.length} held but not in Postgres (${extra[0] ?? "none"})`;
    }

    /**
     * Compares every client with Postgres until all agree or the time is up. Keys are
     * "<who> | <client>"; the value is what still differs, or undefined.
     */
    async settle(patienceMs: number): Promise<Map<string, string | undefined>> {
      const found = new Map<string, string | undefined>();
      for (const deadline = Date.now() + patienceMs; ; await sleep(250)) {
        let differing = 0;
        for (const c of CLIENTS) {
          const truth = (await rowsOf(this.admin, c.truth(this.parents, this.children))).map(canonicalRow);
          const results = [await this.difference(this.followers.get(c)!, truth), await this.difference(this.mirrorOf(c), truth)];
          WHO.forEach((who, i) => {
            found.set(`${who} | ${c.label}`, results[i]);
            if (results[i]) differing++;
          });
        }
        if (differing === 0 || Date.now() > deadline) return found;
      }
    }

    async close(): Promise<void> {
      if (this.server?.alive()) await this.server.stop().catch(() => {});
      if (!own?.running()) return;
      await this.reconnect().catch(() => {});
      await this.server?.dropReplicationObjects(this.admin).catch(() => {});
      await this.admin?.query(`DROP TABLE IF EXISTS "${this.children}", "${this.parents}"`).catch(() => {});
      await this.admin?.close().catch(() => {});
    }
  }

  // ---------------------------------------------------------------------------------
  describe("Postgres is shut down and started again (a restart, an upgrade, a provider's maintenance)", () => {
    const scenario = new Scenario();
    let setupError: string | undefined;
    let alone: number | undefined;
    /** Per state: seconds until Postgres was down, or undefined when it was still running at the limit. */
    const took = new Map<string, number | undefined>();
    const released = new Map<string, boolean>();
    let atTheEnd: Map<string, string | undefined> | undefined;
    const other = `poo_${scenario.tag}`;

    const STATES: Array<{ label: string; gap: boolean; write: () => Promise<unknown> }> = [
      {
        label: "right after a commit on a synced table",
        gap: false,
        write: () => scenario.admin.query(`INSERT INTO "${scenario.children}" VALUES (1001, 1, 60)`),
      },
      {
        label: "after commits on a table nobody syncs",
        gap: true,
        write: async () => {
          for (let i = 0; i < 20; i++) await scenario.admin.query(`INSERT INTO "${other}" VALUES (${i})`);
        },
      },
      { label: "with nothing written since Postgres last started", gap: true, write: async () => {} },
      {
        label: "after a commit on a synced table followed by one on another table",
        gap: true,
        write: async () => {
          await scenario.admin.query(`INSERT INTO "${scenario.children}" VALUES (1002, 2, 70)`);
          await scenario.admin.query(`INSERT INTO "${other}" VALUES (100)`);
        },
      },
    ];

    before(async () => {
      if (!own) return;
      try {
        alone = await own.stopPg("fast", 30);
        own.startPg();
        await scenario.open();
        await scenario.admin.query(`CREATE TABLE "${other}" (id int PRIMARY KEY)`);
        for (const state of STATES) {
          await state.write();
          await sleep(1500);
          for (const m of scenario.followers.values()) await m.catchUp().catch(() => {});
          await scenario.admin.close().catch(() => {});
          const seconds = await own.stopPg("fast", SHUTDOWN_LIMIT_S);
          took.set(state.label, seconds);
          if (seconds === undefined) {
            // The request stays pending. Postgres goes down once the replication connection is gone.
            await scenario.server.end("SIGTERM");
            released.set(state.label, await own.down(90_000));
            own.startPg();
            await scenario.restartServer();
          } else {
            own.startPg();
          }
          await scenario.reconnect();
          await sleep(1500);
        }
        await scenario.admin.query(`INSERT INTO "${scenario.children}" VALUES (1003, 3, 80); UPDATE "${scenario.parents}" SET active = NOT active WHERE id = 1`);
        atTheEnd = await scenario.settle(10_000);
      } catch (err) {
        setupError = `${String((err as Error)?.stack ?? err).slice(0, 500)}\n${own.log(8)}`;
      }
    });

    after(async () => {
      if (own && !own.running()) own.startPg();
      await scenario.admin?.query(`DROP TABLE IF EXISTS "${other}"`).catch(() => {});
      await scenario.close();
    });

    it("without the server attached, a fast shutdown takes a moment", (t) => {
      if (!usable(t, setupError)) return;
      assert.ok(alone !== undefined && alone < SHUTDOWN_LIMIT_S, `it took ${alone} s`);
    });

    for (const state of STATES) {
      it(`with the server attached, Postgres is down within ${SHUTDOWN_LIMIT_S} s: ${state.label}`, state.gap ? knownGap(SHUTDOWN_GAP) : {}, (t) => {
        if (!usable(t, setupError)) return;
        assert.ok(took.has(state.label), "the state was not reached");
        const seconds = took.get(state.label);
        assert.ok(
          seconds !== undefined,
          `Postgres was still running ${SHUTDOWN_LIMIT_S} s after the request${released.get(state.label) ? ", and went down once the server was stopped" : ""}`
        );
      });
    }

    for (const who of WHO) {
      for (const c of CLIENTS) {
        it(`after four restarts of Postgres, ${who}: ${c.label} holds what Postgres holds`, (t) => {
          if (!usable(t, setupError)) return;
          const key = `${who} | ${c.label}`;
          assert.ok(atTheEnd?.has(key), "the client was not checked");
          assert.equal(atTheEnd!.get(key), undefined);
        });
      }
    }
  });

  // ---------------------------------------------------------------------------------
  describe("Postgres crashes and recovers", () => {
    const scenario = new Scenario();
    let setupError: string | undefined;
    const phases = new Map<string, Map<string, string | undefined>>();
    const PHASES = [
      "a crash under a busy writer, then new writes",
      "a second crash while the server is stopped, writes, then the server starts",
    ] as const;
    let committedUnderCrash = 0;
    let repeated: string[] = [];

    before(async () => {
      if (!own) return;
      try {
        await scenario.open();
        const { children, parents } = scenario;
        for (let i = 0; i < 50; i++) await scenario.admin.query(`INSERT INTO "${children}" VALUES (${1000 + i}, ${1 + (i % 10)}, ${i % 100})`);
        await scenario.admin.query(`UPDATE "${parents}" SET active = NOT active WHERE id IN (1, 2)`);

        // A writer commits without pause; Postgres is ended without a checkpoint in the middle of it.
        let stop = false;
        const writer = (async () => {
          const session = await own!.connect();
          for (let i = 0; !stop; i++) {
            try {
              await session.query(`INSERT INTO "${children}" VALUES (${5000 + i}, ${1 + (i % 10)}, ${i % 100})`);
              committedUnderCrash++;
            } catch {
              break;
            }
          }
          await session.close().catch(() => {});
        })();
        await sleep(500);
        await scenario.admin.close().catch(() => {});
        await own.stopPg("immediate", 30);
        stop = true;
        await writer;
        await sleep(1000);
        own.startPg();
        await scenario.reconnect();
        for (let i = 0; i < 20; i++) await scenario.admin.query(`INSERT INTO "${children}" VALUES (${2000 + i}, ${1 + (i % 10)}, ${60 + i})`);
        await scenario.admin.query(
          `UPDATE "${parents}" SET active = NOT active WHERE id IN (3, 4); DELETE FROM "${children}" WHERE id < 20; UPDATE "${children}" SET n = n + 1 WHERE id BETWEEN 1000 AND 1020`
        );
        phases.set(PHASES[0], await scenario.settle(15_000));

        await scenario.admin.close().catch(() => {});
        await own.stopPg("immediate", 30);
        await scenario.server.end("SIGTERM");
        own.startPg();
        await scenario.reconnect();
        await scenario.admin.query(`INSERT INTO "${children}" VALUES (3000, 1, 99); UPDATE "${children}" SET n = 0 WHERE id = 2001; UPDATE "${parents}" SET active = NOT active WHERE id = 5`);
        await scenario.restartServer();
        phases.set(PHASES[1], await scenario.settle(15_000));
        repeated = [...scenario.followers].flatMap(([c, m]) => (m.repeatedInserts.length ? [`${c.label}: ${m.repeatedInserts.length}`] : []));
      } catch (err) {
        setupError = `${String((err as Error)?.stack ?? err).slice(0, 500)}\n${own.log(8)}`;
      }
    });

    after(async () => {
      if (own && !own.running()) own.startPg();
      await scenario.close();
    });

    it("the writer was committing when Postgres went down", (t) => {
      if (!usable(t, setupError)) return;
      assert.ok(committedUnderCrash > 10, `only ${committedUnderCrash} commits`);
    });

    for (const phase of PHASES) {
      describe(phase, () => {
        for (const who of WHO) {
          for (const c of CLIENTS) {
            it(`${who}: ${c.label}`, (t) => {
              if (!usable(t, setupError)) return;
              const key = `${who} | ${c.label}`;
              assert.ok(phases.get(phase)?.has(key), "the client was not checked");
              assert.equal(phases.get(phase)!.get(key), undefined);
            });
          }
        }
      });
    }

    it("no follower was sent a row it holds as a new row, although Postgres sent transactions twice", (t) => {
      if (!usable(t, setupError)) return;
      assert.deepEqual(repeated, []);
    });
  });

  // ---------------------------------------------------------------------------------
  const RESTORES = [
    { label: "under the running server", serverRuns: true },
    { label: "while the server is stopped", serverRuns: false },
  ] as const;
  const RESTORE_PHASES = ["changes made after the restore", "once the log position has passed where the server had been"] as const;

  for (const mode of RESTORES) {
    describe(`the database is put back to an earlier state (a backup, a volume snapshot) ${mode.label}`, () => {
      const scenario = new Scenario();
      let setupError: string | undefined;
      let beforeRestore: Map<string, string | undefined> | undefined;
      const phases = new Map<string, Map<string, string | undefined>>();
      let logSaysSo = false;

      before(async () => {
        if (!own) return;
        try {
          await scenario.open();
          const { children, parents } = scenario;

          // The backup: a cold copy of the data directory. The server is stopped for it so that Postgres can shut down.
          await scenario.admin.query("CHECKPOINT");
          await scenario.admin.close().catch(() => {});
          await scenario.server.end("SIGTERM");
          await own.stopPg("fast", 30);
          own.backup();
          own.startPg();
          await scenario.reconnect();
          await scenario.restartServer();

          // History the restore will take back.
          for (let i = 0; i < 50; i++) await scenario.admin.query(`INSERT INTO "${children}" VALUES (${2000 + i}, ${1 + (i % 10)}, ${60 + (i % 40)})`);
          await scenario.admin.query(`UPDATE "${children}" SET n = 77 WHERE id <= 10; DELETE FROM "${children}" WHERE id BETWEEN 50 AND 60; UPDATE "${parents}" SET active = NOT active WHERE id = 5`);
          beforeRestore = await scenario.settle(10_000);

          await scenario.admin.close().catch(() => {});
          if (!mode.serverRuns) await scenario.server.end("SIGTERM");
          await own.stopPg("immediate", 30);
          own.restore();
          own.startPg();
          await scenario.reconnect();
          if (!mode.serverRuns) await scenario.restartServer();
          await sleep(2500);

          for (let i = 0; i < 10; i++) await scenario.admin.query(`INSERT INTO "${children}" VALUES (${7000 + i}, ${1 + (i % 10)}, ${90 + (i % 10)})`);
          await scenario.admin.query(`UPDATE "${children}" SET n = 55 WHERE id BETWEEN 20 AND 25`);
          phases.set(RESTORE_PHASES[0], await scenario.settle(6_000));

          for (let i = 0; i < 300; i++) await scenario.admin.query(`INSERT INTO "${children}" VALUES (${8000 + i}, ${1 + (i % 10)}, ${i % 100})`);
          phases.set(RESTORE_PHASES[1], await scenario.settle(6_000));
          logSaysSo = /restor|rewound|rewind|earlier state|timeline|history|behind the stored|refetch/i.test(scenario.server.logs());
        } catch (err) {
          setupError = `${String((err as Error)?.stack ?? err).slice(0, 500)}\n${own.log(8)}`;
        }
      });

      after(async () => {
        if (own && !own.running()) own.startPg();
        await scenario.close();
      });

      it("before the restore every client holds what Postgres holds", (t) => {
        if (!usable(t, setupError)) return;
        assert.deepEqual(
          [...(beforeRestore ?? [])].filter(([, d]) => d !== undefined),
          []
        );
        assert.equal(beforeRestore?.size, CLIENTS.length * WHO.length);
      });

      for (const phase of RESTORE_PHASES) {
        describe(phase, () => {
          for (const who of WHO) {
            for (const c of CLIENTS) {
              it(`${who}: ${c.label} holds what Postgres holds`, knownGap(RESTORE_GAP), (t) => {
                if (!usable(t, setupError)) return;
                const key = `${who} | ${c.label}`;
                assert.ok(phases.get(phase)?.has(key), "the client was not checked");
                assert.equal(phases.get(phase)!.get(key), undefined);
              });
            }
          }
        });
      }

      it("the server's log says that the database went back", knownGap(RESTORE_GAP), (t) => {
        if (!usable(t, setupError)) return;
        assert.ok(logSaysSo, `nothing in the log: ${scenario.server.logs().slice(-300)}`);
      });

      it("the server is still running", (t) => {
        if (!usable(t, setupError)) return;
        assert.ok(scenario.server.alive(), `the server ended: ${scenario.server.logs().slice(-300)}`);
      });
    });
  }

  // ---------------------------------------------------------------------------------
  const FAILOVERS = [
    { label: "that had every commit", behind: false, serverRuns: true },
    { label: "that was behind", behind: true, serverRuns: true },
    { label: "that was behind, while the server is stopped", behind: true, serverRuns: false },
  ] as const;
  const FAILOVER_PHASES = ["right after the failover", "changes made on the new primary"] as const;

  for (const mode of FAILOVERS) {
    describe(`the primary is lost and a replica ${mode.label} takes over its address`, () => {
      const scenario = new Scenario();
      let setupError: string | undefined;
      let beforeFailover: Map<string, string | undefined> | undefined;
      const phases = new Map<string, Map<string, string | undefined>>();
      let slot: { ahead?: string; active?: string } | undefined;
      let logSaysSo = false;
      /** Only what a replica did not have can be skipped afterwards. */
      const gapWhenBehind = mode.behind ? knownGap(FAILOVER_GAP) : {};

      before(async () => {
        if (!own) return;
        try {
          await scenario.open();
          const { children, parents } = scenario;

          // The replica follows the primary and has everything up to here.
          own.standbyStart();
          await scenario.admin.query(`INSERT INTO "${children}" SELECT g, 1 + g % 10, g % 100 FROM generate_series(3000, 3019) g`);
          const replicated = (await rowsOf(scenario.admin, `SELECT pg_current_wal_lsn()::text AS lsn`))[0]!.lsn!;
          for (const deadline = Date.now() + 15_000; !own.standbyHas(replicated); await sleep(100)) {
            if (Date.now() > deadline) throw new Error("the standby did not catch up within 15 s");
          }

          if (mode.behind) {
            // Commits the replica never receives. They are lost in the failover, and they
            // put the server's position well past where the replica's log ends.
            own.standbyStop();
            await scenario.admin.query(`INSERT INTO "${children}" SELECT g, 1 + g % 10, g % 100 FROM generate_series(20000, 24999) g`);
            await scenario.admin.query(`UPDATE "${children}" SET n = 77 WHERE id <= 10; DELETE FROM "${children}" WHERE id BETWEEN 50 AND 60; UPDATE "${parents}" SET active = NOT active WHERE id = 5`);
          }
          beforeFailover = await scenario.settle(15_000);

          await scenario.admin.close().catch(() => {});
          if (!mode.serverRuns) await scenario.server.end("SIGTERM");
          await own.stopPg("immediate", 30);
          own.failover();
          await scenario.reconnect();
          if (!mode.serverRuns) await scenario.restartServer();
          await sleep(2500);
          phases.set(FAILOVER_PHASES[0], await scenario.settle(10_000));

          for (let i = 0; i < 10; i++) await scenario.admin.query(`INSERT INTO "${children}" VALUES (${7000 + i}, ${1 + (i % 10)}, ${90 + (i % 10)})`);
          await scenario.admin.query(`UPDATE "${children}" SET n = 55 WHERE id BETWEEN 20 AND 25; UPDATE "${parents}" SET active = NOT active WHERE id = 3`);
          phases.set(FAILOVER_PHASES[1], await scenario.settle(6_000));
          const row = (
            await rowsOf(
              scenario.admin,
              `SELECT (confirmed_flush_lsn > pg_current_wal_lsn())::text AS ahead, active::text AS active FROM pg_replication_slots WHERE slot_name = '${scenario.server.slotName}'`
            )
          )[0];
          slot = { ahead: row?.ahead ?? undefined, active: row?.active ?? undefined };
          logSaysSo = /does not exist|restor|earlier state|timeline|history|promot/i.test(scenario.server.logs());
        } catch (err) {
          setupError = `${String((err as Error)?.stack ?? err).slice(0, 500)}\n${own.log(8)}`;
        }
      });

      after(async () => {
        if (own && !own.running()) own.startPg();
        await scenario.close();
      });

      it("before the failover every client holds what the primary holds", (t) => {
        if (!usable(t, setupError)) return;
        assert.deepEqual(
          [...(beforeFailover ?? [])].filter(([, d]) => d !== undefined),
          []
        );
        assert.equal(beforeFailover?.size, CLIENTS.length * WHO.length);
      });

      for (const phase of FAILOVER_PHASES) {
        describe(phase, () => {
          // Right after the failover the server finds its slot gone and makes every client start over.
          const gap = phase === FAILOVER_PHASES[1] ? gapWhenBehind : {};
          for (const who of WHO) {
            for (const c of CLIENTS) {
              it(`${who}: ${c.label} holds what the new primary holds`, gap, (t) => {
                if (!usable(t, setupError)) return;
                const key = `${who} | ${c.label}`;
                assert.ok(phases.get(phase)?.has(key), "the client was not checked");
                assert.equal(phases.get(phase)!.get(key), undefined);
              });
            }
          }
        });
      }

      it("the server has not confirmed a log position the new primary has not reached", gapWhenBehind, (t) => {
        if (!usable(t, setupError)) return;
        assert.equal(slot?.active, "true", "the server's slot is not in use");
        assert.equal(slot?.ahead, "false");
      });

      it("the server's log says why clients had to start over", (t) => {
        if (!usable(t, setupError)) return;
        assert.ok(logSaysSo, `nothing in the log: ${scenario.server.logs().slice(-300)}`);
      });

      it("the server is still running", (t) => {
        if (!usable(t, setupError)) return;
        assert.ok(scenario.server.alive(), `the server ended: ${scenario.server.logs().slice(-300)}`);
      });
    });
  }
  // ---------------------------------------------------------------------------------
  const RECOVERIES = [
    { label: "under the running server", serverRuns: true },
    { label: "while the server is stopped", serverRuns: false },
  ] as const;
  const RECOVERY_PHASES = ["right after the recovery", "changes made after the recovery", "once the log position has passed where the server had been"] as const;

  for (const mode of RECOVERIES) {
    describe(`the database is recovered to an earlier point in time from a base backup and its log ${mode.label}`, () => {
      const scenario = new Scenario();
      let setupError: string | undefined;
      let beforeRecovery: Map<string, string | undefined> | undefined;
      const phases = new Map<string, Map<string, string | undefined>>();
      let timelineBefore: number | undefined;
      let timelineAfter: number | undefined;
      let slot: { ahead?: string; active?: string } | undefined;
      let logSaysSo = false;

      before(async () => {
        if (!own) return;
        try {
          await scenario.open();
          const { children, parents } = scenario;

          // The nightly backup, then a day's work, then the moment the operator wants back.
          timelineBefore = Number((await rowsOf(scenario.admin, `SELECT timeline_id::text AS t FROM pg_control_checkpoint()`))[0]?.t);
          own.baseBackup();
          await scenario.admin.query(`INSERT INTO "${children}" SELECT g, 1 + g % 10, g % 100 FROM generate_series(3000, 3019) g`);
          await scenario.admin.query(`SELECT pg_create_restore_point('point_${scenario.tag}')`);

          // The mistake the recovery takes back. It also puts the server's position well past the point.
          await scenario.admin.query(`INSERT INTO "${children}" SELECT g, 1 + g % 10, g % 100 FROM generate_series(20000, 24999) g`);
          await scenario.admin.query(`UPDATE "${children}" SET n = 77 WHERE id <= 10; DELETE FROM "${children}" WHERE id BETWEEN 50 AND 60; UPDATE "${parents}" SET active = NOT active WHERE id = 5`);
          beforeRecovery = await scenario.settle(15_000);

          await scenario.admin.close().catch(() => {});
          if (!mode.serverRuns) await scenario.server.end("SIGTERM");
          await own.stopPg("immediate", 30);
          await own.recoverTo(`point_${scenario.tag}`);
          await scenario.reconnect();
          timelineAfter = Number((await rowsOf(scenario.admin, `SELECT timeline_id::text AS t FROM pg_control_checkpoint()`))[0]?.t);
          if (!mode.serverRuns) await scenario.restartServer();
          await sleep(2500);
          phases.set(RECOVERY_PHASES[0], await scenario.settle(10_000));

          for (let i = 0; i < 10; i++) await scenario.admin.query(`INSERT INTO "${children}" VALUES (${7000 + i}, ${1 + (i % 10)}, ${90 + (i % 10)})`);
          await scenario.admin.query(`UPDATE "${children}" SET n = 55 WHERE id BETWEEN 20 AND 25; UPDATE "${parents}" SET active = NOT active WHERE id = 3`);
          phases.set(RECOVERY_PHASES[1], await scenario.settle(6_000));
          const row = (
            await rowsOf(
              scenario.admin,
              `SELECT (confirmed_flush_lsn > pg_current_wal_lsn())::text AS ahead, active::text AS active FROM pg_replication_slots WHERE slot_name = '${scenario.server.slotName}'`
            )
          )[0];
          slot = { ahead: row?.ahead ?? undefined, active: row?.active ?? undefined };

          await scenario.admin.query(`INSERT INTO "${children}" SELECT g, 1 + g % 10, g % 100 FROM generate_series(30000, 39999) g`);
          await scenario.admin.query(`DELETE FROM "${children}" WHERE id >= 30000`);
          for (let i = 0; i < 10; i++) await scenario.admin.query(`INSERT INTO "${children}" VALUES (${8000 + i}, ${1 + (i % 10)}, ${80 + (i % 20)})`);
          phases.set(RECOVERY_PHASES[2], await scenario.settle(8_000));
          logSaysSo = /does not exist|restor|recover|earlier state|timeline|history|promot/i.test(scenario.server.logs());
        } catch (err) {
          setupError = `${String((err as Error)?.stack ?? err).slice(0, 500)}\n${own.log(8)}`;
        }
      });

      after(async () => {
        if (own && !own.running()) own.startPg();
        await scenario.close();
      });

      it("before the recovery every client holds what Postgres holds", (t) => {
        if (!usable(t, setupError)) return;
        assert.deepEqual(
          [...(beforeRecovery ?? [])].filter(([, d]) => d !== undefined),
          []
        );
        assert.equal(beforeRecovery?.size, CLIENTS.length * WHO.length);
      });

      it("the recovered database is on a new timeline", (t) => {
        if (!usable(t, setupError)) return;
        assert.ok(timelineBefore, "the timeline was not read");
        assert.equal(timelineAfter, timelineBefore + 1);
      });

      for (const phase of RECOVERY_PHASES) {
        describe(phase, () => {
          // Right after the recovery the server finds its slot gone and makes every client start over.
          const gap = phase === RECOVERY_PHASES[0] ? {} : knownGap(RECOVERY_GAP);
          for (const who of WHO) {
            for (const c of CLIENTS) {
              it(`${who}: ${c.label} holds what the recovered database holds`, gap, (t) => {
                if (!usable(t, setupError)) return;
                const key = `${who} | ${c.label}`;
                assert.ok(phases.get(phase)?.has(key), "the client was not checked");
                assert.equal(phases.get(phase)!.get(key), undefined);
              });
            }
          }
        });
      }

      it("the server has not confirmed a log position the recovered database has not reached", (t) => {
        if (!usable(t, setupError)) return;
        assert.equal(slot?.active, "true", "the server's slot is not in use");
        assert.equal(slot?.ahead, "false");
      });

      it("the server's log says why clients had to start over", (t) => {
        if (!usable(t, setupError)) return;
        assert.ok(logSaysSo, `nothing in the log: ${scenario.server.logs().slice(-300)}`);
      });

      it("the server is still running", (t) => {
        if (!usable(t, setupError)) return;
        assert.ok(scenario.server.alive(), `the server ended: ${scenario.server.logs().slice(-300)}`);
      });
    });
  }
});
