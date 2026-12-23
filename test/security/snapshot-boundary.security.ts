/**
 * The moment a client's copy begins.
 *
 * A shape or a live query starts with a first read of the table and continues with the
 * changes Postgres replicates. The two have to meet exactly: every transaction is either
 * in the first read or delivered after it, never both and never neither. A mistake here
 * is silent and lasts. A transaction that falls between the two is missing from that
 * client's copy, and from the copy of every later client of the same definition, until
 * somebody happens to change the same row again. One that is counted twice arrives as an
 * insert of a row the client already holds.
 *
 * So clients are created at every awkward moment: just after a commit, while a
 * transaction is open that later commits or rolls back, between two transactions that
 * commit in the opposite order to their start, at the same instant as a COMMIT, while a
 * writer commits without pause, and while a commit waits for a synchronous standby (it
 * is in the WAL and already replicated to the server, but no query can see it yet). A
 * shape filtered by a subquery has a second such moment, when rows start to be selected
 * and the server reads them: that is tested with an open transaction and with a waiting
 * commit too.
 * Afterwards each client must hold exactly what Postgres holds, a new client of the same
 * definition must too, and no client may have been sent an insert for a row it held.
 *
 * The scenarios stay below the size at which the server compacts a log (10,000 entries),
 * because compaction has a repeat of its own: the second suite below.
 *
 * The last case sets the cluster-wide `synchronous_standby_names` for about a second,
 * because that is the only way to hold a commit in that state without a debugger. It
 * runs only when the test role is a superuser and the setting is empty, and
 * `SECURITY_NO_CLUSTER_SETTINGS=1` leaves it out. Should the test die in that second, a
 * separate process puts the setting back 30 s later.
 */

import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { pathToFileURL } from "node:url";
import { LIVE_PG_URL, probeLivePostgres } from "../live-pg.ts";
import { TargetServer, knownGap, openAdmin, rowsOf, sleep, uniqueTag } from "./harness.ts";
import { ShapeMirror, canonicalRow } from "./mirror.ts";
import { PostgresWireClient } from "../../src/pg/wire.ts";

const pgAvailable = await probeLivePostgres();

const IN_FLIGHT_GAP =
  "a commit that is replicated before it is visible never reaches a shape or live query created in between (#126)";
const COMPACTION_GAP = "after compaction a row the client holds is sent again as an insert (#127)";

/** Why the case that changes a cluster setting cannot run here, or undefined when it can. */
async function clusterSettingsUnusable(): Promise<string | undefined> {
  if (process.env.SECURITY_NO_CLUSTER_SETTINGS === "1") return "SECURITY_NO_CLUSTER_SETTINGS=1";
  const client = await openAdmin();
  try {
    const role = await rowsOf(client, `SELECT rolsuper FROM pg_roles WHERE rolname = current_user`);
    if (role[0]?.rolsuper !== "t") return "the test role is not a superuser";
    const names = await rowsOf(client, `SHOW synchronous_standby_names`);
    if (names[0]?.synchronous_standby_names !== "") return "synchronous_standby_names is already set";
    return undefined;
  } finally {
    await client.close().catch(() => {});
  }
}
const clusterSkip = pgAvailable ? await clusterSettingsUnusable() : "no Postgres";

/**
 * Puts `synchronous_standby_names` back after 30 s if it still holds this test's value.
 * Detached, so it outlives a test process that was killed.
 */
function armWatchdog(name: string): ChildProcess {
  const wire = pathToFileURL(path.join(import.meta.dirname, "../../src/pg/wire.ts")).href;
  const code = `
    import { PostgresWireClient } from ${JSON.stringify(wire)};
    await new Promise((resolve) => setTimeout(resolve, Number(process.env.WATCHDOG_DELAY_MS ?? 30000)));
    const client = PostgresWireClient.fromUrl(process.env.WATCHDOG_DATABASE_URL, false);
    await client.connect();
    const shown = (await client.query("SHOW synchronous_standby_names"))[0].rows[0].synchronous_standby_names;
    if (shown === ${JSON.stringify(name)}) {
      await client.query("ALTER SYSTEM RESET synchronous_standby_names");
      await client.query("SELECT pg_reload_conf()");
    }
    await client.close();`;
  const child = spawn(process.execPath, ["--input-type=module", "-e", code], {
    detached: true,
    stdio: "ignore",
    env: { ...process.env, WATCHDOG_DATABASE_URL: LIVE_PG_URL },
  });
  child.unref();
  return child;
}

interface Kind {
  label: string;
  route?: "/v1/query";
  params: (table: string, lo: number, hi: number) => Record<string, string>;
  truth: (table: string, lo: number, hi: number) => string;
}

const range = (lo: number, hi: number): string => `id >= ${lo} AND id < ${hi}`;
/** The table `<t>_p` has one row per scenario and `grp`: rows whose `grp` is active there are selected. */
const viaParents = (t: string, scope: number): string => `grp IN (SELECT grp FROM "${t}_p" WHERE scope = ${scope} AND active)`;
const live = (label: string, sql: (table: string, lo: number, hi: number) => string): Kind => ({
  label,
  route: "/v1/query",
  params: (table, lo, hi) => ({ sql: sql(table, lo, hi) }),
  truth: sql,
});

/** The upper bound of the range differs per client, so every definition is new to the server. */
const KINDS: Kind[] = [
  {
    label: "a shape",
    params: (t, lo, hi) => ({ table: t, where: range(lo, hi) }),
    truth: (t, lo, hi) => `SELECT * FROM "${t}" WHERE ${range(lo, hi)}`,
  },
  {
    label: "a filtered shape with a column list",
    params: (t, lo, hi) => ({ table: t, where: `grp = 1 AND ${range(lo, hi)}`, columns: "id,body" }),
    truth: (t, lo, hi) => `SELECT id, body FROM "${t}" WHERE grp = 1 AND ${range(lo, hi)}`,
  },
  {
    // Both parents are active unless a scenario says otherwise, so this selects the whole range.
    label: "a shape filtered by a subquery",
    params: (t, lo, hi) => ({ table: t, where: `${range(lo, hi)} AND ${viaParents(t, lo)}` }),
    truth: (t, lo, hi) => `SELECT * FROM "${t}" WHERE ${range(lo, hi)} AND ${viaParents(t, lo)}`,
  },
  live("a live query that returns rows", (t, lo, hi) => `SELECT id, body, grp FROM "${t}" WHERE ${range(lo, hi)}`),
  live("a live query that counts", (t, lo, hi) => `SELECT count(*) AS n, sum(id) AS total FROM "${t}" WHERE grp = 1 AND ${range(lo, hi)}`),
];

interface Ctx {
  /** The scenario's table and the first id of its rows. Rows b+1 to b+5 exist before it starts. */
  t: string;
  b: number;
  /** Runs SQL on a named session that stays open for the scenario. */
  sql(session: string, text: string): Promise<void>;
  /** Creates one client of every kind; each reads until the server says it is up to date. */
  create(): Promise<void>;
  /** Runs `during` while the commit of `text` waits for a synchronous standby that does not exist. */
  whileCommitWaits(text: string, during: () => Promise<void>): Promise<void>;
}

interface Scenario {
  label: string;
  /** Changes a cluster setting for a moment. */
  cluster?: boolean;
  gap?: string;
  /** The kinds of client the gap is about; the others are expected to be right. Default: all. */
  only?: string[];
  run: (c: Ctx) => Promise<void>;
}

/** An insert, an update, a row moving into the filter, one moving out, and a delete. */
const work = (t: string, b: number): string[] => [
  `INSERT INTO "${t}" VALUES (${b + 10}, 'new', 1)`,
  `UPDATE "${t}" SET body = body || '!' WHERE id = ${b + 1}`,
  `UPDATE "${t}" SET grp = 1 WHERE id = ${b + 2}`,
  `UPDATE "${t}" SET grp = 2 WHERE id = ${b + 3}`,
  `DELETE FROM "${t}" WHERE id = ${b + 4}`,
];
const inOne = (statements: string[]): string => `BEGIN; ${statements.join("; ")}; COMMIT`;

const SCENARIOS: Scenario[] = [
  {
    label: "a transaction committed just before the clients are created",
    run: async (c) => {
      await c.sql("x", inOne(work(c.t, c.b)));
      await c.create();
    },
  },
  {
    label: "an open transaction that commits after the clients are created",
    run: async (c) => {
      await c.sql("x", `BEGIN; ${work(c.t, c.b).join("; ")}`);
      await c.create();
      await c.sql("x", "COMMIT");
    },
  },
  {
    label: "an open transaction that is rolled back after the clients are created",
    run: async (c) => {
      await c.sql("x", `BEGIN; ${work(c.t, c.b).join("; ")}`);
      await c.create();
      await c.sql("x", "ROLLBACK");
    },
  },
  {
    label: "a transaction with savepoints, part of it rolled back, that commits after the clients are created",
    run: async (c) => {
      await c.sql(
        "x",
        `BEGIN; INSERT INTO "${c.t}" VALUES (${c.b + 10}, 'kept', 1); SAVEPOINT s; ` +
          `INSERT INTO "${c.t}" VALUES (${c.b + 11}, 'undone', 1); UPDATE "${c.t}" SET body = 'undone' WHERE id = ${c.b + 1}; ` +
          `DELETE FROM "${c.t}" WHERE id = ${c.b + 4}; ROLLBACK TO s; SAVEPOINT s2; ` +
          `UPDATE "${c.t}" SET grp = 1 WHERE id = ${c.b + 2}; RELEASE s2`
      );
      await c.create();
      await c.sql("x", `INSERT INTO "${c.t}" VALUES (${c.b + 12}, 'late', 1); UPDATE "${c.t}" SET grp = 2 WHERE id = ${c.b + 3}; COMMIT`);
    },
  },
  {
    label: "two open transactions that commit in the opposite order to their start, with clients created before, between and after",
    run: async (c) => {
      await c.sql("x", `BEGIN; INSERT INTO "${c.t}" VALUES (${c.b + 10}, 'first to start', 1); UPDATE "${c.t}" SET body = body || '!' WHERE id = ${c.b + 1}`);
      await c.sql("y", `BEGIN; INSERT INTO "${c.t}" VALUES (${c.b + 11}, 'first to commit', 1); DELETE FROM "${c.t}" WHERE id = ${c.b + 4}`);
      await c.create();
      await c.sql("y", "COMMIT");
      await c.create();
      await c.sql("x", "COMMIT");
      await c.create();
    },
  },
  {
    label: "one open transaction that changes 2,000 rows and commits after the clients are created",
    run: async (c) => {
      const mine = `id >= ${c.b + 100} AND id < ${c.b + 2100}`;
      await c.sql(
        "x",
        `BEGIN; INSERT INTO "${c.t}" SELECT ${c.b + 100} + g, 'bulk', 1 + g % 2 FROM generate_series(0, 1999) g; ` +
          `UPDATE "${c.t}" SET grp = 3 - grp WHERE ${mine} AND id % 5 = 0; DELETE FROM "${c.t}" WHERE ${mine} AND id % 7 = 0; ` +
          work(c.t, c.b).join("; ")
      );
      await c.create();
      await c.sql("x", "COMMIT");
    },
  },
  {
    label: "a COMMIT sent at the same instant as the clients' first requests, twelve times over",
    run: async (c) => {
      for (let i = 0; i < 12; i++) {
        await c.sql(
          "x",
          `BEGIN; INSERT INTO "${c.t}" VALUES (${c.b + 10 + i}, 'race', ${1 + (i % 2)}); UPDATE "${c.t}" SET body = body || '!' WHERE id = ${c.b + 1}` +
            (i % 3 === 0 ? `; UPDATE "${c.t}" SET grp = 3 - grp WHERE id = ${c.b + 2}` : "")
        );
        await Promise.all([sleep(i % 4).then(() => c.sql("x", "COMMIT")), c.create()]);
      }
    },
  },
  {
    label: "a writer that commits without pause while clients are created",
    run: async (c) => {
      let stop = false;
      const writer = (async () => {
        for (let i = 0; !stop && i < 1200; i++) {
          await c.sql("x", `INSERT INTO "${c.t}" VALUES (${c.b + 100 + i}, 'churn', ${1 + (i % 2)})`);
          await c.sql("x", `UPDATE "${c.t}" SET body = 'churn ' || ${i}, grp = 3 - grp WHERE id = ${c.b + 1 + (i % 3)}`);
          if (i % 2 === 1) await c.sql("x", `DELETE FROM "${c.t}" WHERE id = ${c.b + 100 + i - 1}`);
        }
      })();
      try {
        for (let i = 0; i < 8; i++) await c.create();
      } finally {
        stop = true;
        await writer;
      }
    },
  },
  {
    label: "rows start to be selected by a subquery while a transaction on them is open, which then commits",
    run: async (c) => {
      await c.sql("y", `UPDATE "${c.t}_p" SET active = false WHERE scope = ${c.b} AND grp = 1`);
      await c.create();
      await c.sql("x", `BEGIN; ${work(c.t, c.b).join("; ")}`);
      await c.sql("y", `UPDATE "${c.t}_p" SET active = true WHERE scope = ${c.b} AND grp = 1`);
      await sleep(500);
      await c.sql("x", "COMMIT");
    },
  },
  {
    label: "a commit that waits for a synchronous standby while the clients are created",
    cluster: true,
    gap: IN_FLIGHT_GAP,
    run: async (c) => {
      await c.whileCommitWaits(inOne(work(c.t, c.b)), () => c.create());
    },
  },
  {
    label: "a commit that waits for a synchronous standby while its rows start to be selected by a subquery",
    cluster: true,
    gap: IN_FLIGHT_GAP,
    only: ["a shape filtered by a subquery"],
    run: async (c) => {
      await c.sql("y", `SET synchronous_commit = local; UPDATE "${c.t}_p" SET active = false WHERE scope = ${c.b} AND grp = 1`);
      await c.create();
      await c.whileCommitWaits(inOne(work(c.t, c.b)), async () => {
        await c.sql("y", `UPDATE "${c.t}_p" SET active = true WHERE scope = ${c.b} AND grp = 1`);
        // The server reads the newly selected rows now, while the commit is still waiting.
        await sleep(1_500);
      });
    },
  },
];

const EXISTING = "clients that were following before it began";

interface Member {
  kind: Kind;
  params: Record<string, string>;
  truth: string;
  mirror: ShapeMirror;
}

describe("a client's copy begins exactly where the changes continue", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let server: TargetServer;
  const tag = uniqueTag().toLowerCase();
  const table = `sb_${tag}`;
  const standby = `ghost_${tag}`;
  /** Per scenario and kind of client: what differs from Postgres, one entry per client. */
  const verdicts = new Map<string, string[]>();
  const brokenScenarios = new Map<string, string>();
  const startedOver: string[] = [];
  let clusterChanged = false;
  /** Per scenario: what the waiting commit looked like just before the moment under test. */
  const waiting = new Map<string, { waited: boolean; rowsVisible: string | null | undefined; serverHadIt: boolean }>();

  const mirrorOf = (m: Pick<Member, "kind" | "params">): ShapeMirror => new ShapeMirror(() => server.port, m.params, m.kind.route);

  /** Waits until the server has stored everything committed so far. */
  async function applied(limitMs = 20_000): Promise<void> {
    const lsn = (await rowsOf(admin, `SELECT pg_current_wal_lsn() AS lsn`))[0]!.lsn!;
    for (const deadline = Date.now() + limitMs; Date.now() < deadline; ) {
      const rows = await rowsOf(admin, `SELECT confirmed_flush_lsn >= '${lsn}'::pg_lsn AS past FROM pg_replication_slots WHERE slot_name = '${server.slotName}'`);
      if (rows[0]?.past === "t") return sleep(300);
      await sleep(50);
    }
    throw new Error(`the server did not apply the changes within ${limitMs} ms`);
  }

  /** What a client holds that Postgres does not, or the other way round; undefined when they agree. */
  async function difference(mirror: ShapeMirror, truth: string): Promise<string | undefined> {
    await mirror.catchUp();
    if (mirror.refused) return `refused with ${mirror.refused}`;
    const want = (await rowsOf(admin, truth)).map(canonicalRow);
    const got = [...mirror.rows.values()].map(canonicalRow);
    const wanted = new Set(want);
    const held = new Set(got);
    const missing = want.filter((row) => !held.has(row));
    const extra = got.filter((row) => !wanted.has(row));
    const parts: string[] = [];
    if (missing.length) parts.push(`${missing.length} of Postgres's ${want.length} rows are not in the client's copy: ${missing.slice(0, 2).join(" ")}`);
    if (extra.length) parts.push(`the client holds ${extra.length} rows that Postgres does not: ${extra.slice(0, 2).join(" ")}`);
    if (mirror.repeatedInserts.length) parts.push(`the client was sent ${mirror.repeatedInserts.length} inserts for rows it already held: ${mirror.repeatedInserts.slice(0, 2).join(" ")}`);
    return parts.length ? parts.join("; ") : undefined;
  }

  async function restoreCluster(): Promise<void> {
    if (!clusterChanged) return;
    await admin.query(`ALTER SYSTEM RESET synchronous_standby_names`);
    await admin.query(`SELECT pg_reload_conf()`);
    for (const deadline = Date.now() + 5_000; Date.now() < deadline; await sleep(50)) {
      if ((await rowsOf(admin, `SHOW synchronous_standby_names`))[0]?.synchronous_standby_names === "") break;
    }
    clusterChanged = false;
  }

  async function whileCommitWaits(scenario: string, text: string, probe: string, during: () => Promise<void>, existing: Member[]): Promise<void> {
    const watchdog = armWatchdog(standby);
    const waiter = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    let ended: string | undefined;
    let commit: Promise<void> | undefined;
    try {
      // This session must never wait for the standby itself.
      await admin.query(`SET synchronous_commit = local`);
      clusterChanged = true;
      await admin.query(`ALTER SYSTEM SET synchronous_standby_names = '${standby}'`);
      await admin.query(`SELECT pg_reload_conf()`);
      await waiter.connect();
      for (const deadline = Date.now() + 5_000; ; await sleep(50)) {
        if ((await rowsOf(waiter, `SHOW synchronous_standby_names`))[0]?.synchronous_standby_names === standby) break;
        if (Date.now() > deadline) throw new Error("the setting did not reach a new session within 5 s");
      }
      await waiter.query(`SET synchronous_commit = on`);
      const pid = (await rowsOf(waiter, `SELECT pg_backend_pid() AS pid`))[0]!.pid!;
      commit = waiter.query(text).then(
        () => void (ended = "committed"),
        (err) => void (ended = String(err).slice(0, 200))
      );
      for (const deadline = Date.now() + 5_000; ; await sleep(25)) {
        const event = (await rowsOf(admin, `SELECT wait_event FROM pg_stat_activity WHERE pid = ${pid}`))[0]?.wait_event;
        if (event === "SyncRep") break;
        if (ended) throw new Error(`the commit did not wait for a standby: ${ended}`);
        if (Date.now() > deadline) throw new Error(`the commit did not reach the wait for a standby (it waits on ${event})`);
      }
      // Give the server the time to receive and store the transaction, if it does so before it is visible.
      await applied(3_000).catch(() => {});
      const visible = (await rowsOf(admin, probe))[0]?.n;
      // One at a time: the comparisons share the admin connection.
      let serverHadIt = false;
      for (const m of existing) serverHadIt = (await difference(m.mirror, m.truth)) !== undefined || serverHadIt;
      waiting.set(scenario, { waited: ended === undefined, rowsVisible: visible, serverHadIt });
      await during();
    } finally {
      // Without a standby to wait for, Postgres lets the commit finish.
      await restoreCluster().catch(() => {});
      if (commit) {
        const done = await Promise.race([commit.then(() => true), sleep(5_000).then(() => false)]);
        if (!done) throw new Error("the commit was still waiting 5 s after the setting was put back");
      }
      await waiter.close().catch(() => {});
      watchdog.kill();
    }
  }

  before(async () => {
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, body text, grp int)`);
    const bases = SCENARIOS.map((_, i) => 10_000 * (i + 1));
    await admin.query(
      `INSERT INTO "${table}" SELECT b + n, 'seed ' || n, (ARRAY[1, 2, 1, 1, 2])[n] FROM unnest(ARRAY[${bases.join(", ")}]) b, generate_series(1, 5) n`
    );
    await admin.query(`CREATE TABLE "${table}_p" (id int PRIMARY KEY, scope int NOT NULL, grp int NOT NULL, active boolean NOT NULL)`);
    await admin.query(`INSERT INTO "${table}_p" SELECT b + g, b, g, true FROM unnest(ARRAY[${bases.join(", ")}]) b, generate_series(1, 2) g`);
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });

    const wholeTable: Kind[] = [
      { label: "a shape", params: (t) => ({ table: t }), truth: (t) => `SELECT * FROM "${t}"` },
      live("a live query", (t) => `SELECT id, body, grp FROM "${t}"`),
    ];
    const existing: Member[] = wholeTable.map((kind) => {
      const params = kind.params(table, 0, 0);
      return { kind, params, truth: kind.truth(table, 0, 0), mirror: mirrorOf({ kind, params }) };
    });
    await Promise.all(existing.map((m) => m.mirror.catchUp()));

    for (const [i, scenario] of SCENARIOS.entries()) {
      if (scenario.cluster && clusterSkip) continue;
      const b = bases[i]!;
      const groups: Member[][] = [];
      const sessions = new Map<string, PostgresWireClient>();
      const ctx: Ctx = {
        t: table,
        b,
        sql: async (name, text) => {
          let session = sessions.get(name);
          if (!session) {
            session = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
            await session.connect();
            sessions.set(name, session);
          }
          await session.query(text);
        },
        create: async () => {
          const hi = b + 9_000 + groups.length;
          const group = KINDS.map((kind) => {
            const params = kind.params(table, b, hi);
            return { kind, params, truth: kind.truth(table, b, hi), mirror: mirrorOf({ kind, params }) };
          });
          groups.push(group);
          await Promise.all(group.map((m) => m.mirror.catchUp()));
        },
        whileCommitWaits: (text, during) =>
          whileCommitWaits(scenario.label, text, `SELECT count(*) AS n FROM "${table}" WHERE id = ${b + 10}`, during, existing),
      };
      try {
        await scenario.run(ctx);
      } catch (err) {
        brokenScenarios.set(scenario.label, String(err).slice(0, 300));
      } finally {
        for (const session of sessions.values()) await session.close().catch(() => {});
        await restoreCluster().catch(() => {});
      }

      // One more change after it all, so that every client has to follow past the moment under test.
      await admin.query(`UPDATE "${table}" SET body = body || '.' WHERE id = ${b + 5}`);
      await applied();

      for (const kind of KINDS) verdicts.set(`${scenario.label} | ${kind.label}`, []);
      for (const [g, group] of groups.entries()) {
        for (const m of group) {
          const problems = verdicts.get(`${scenario.label} | ${m.kind.label}`)!;
          const who = groups.length > 1 ? `client ${g + 1} of ${groups.length}` : "the client";
          const followed = await difference(m.mirror, m.truth);
          if (followed) problems.push(`${who}: ${followed}`);
          const later = await difference(mirrorOf(m), m.truth);
          if (later) problems.push(`a new client of ${who === "the client" ? "the same definition" : `the definition of ${who}`}: ${later}`);
          if (m.mirror.refetches) startedOver.push(`${scenario.label} | ${m.kind.label}`);
        }
      }
      const problems: string[] = [];
      for (const m of existing) {
        const d = await difference(m.mirror, m.truth);
        if (d) problems.push(`${m.kind.label} on the whole table: ${d}`);
      }
      verdicts.set(`${scenario.label} | ${EXISTING}`, problems);
    }
  });

  after(async () => {
    if (admin) await restoreCluster().catch(() => {});
    await server?.stop().catch(() => {});
    if (admin) {
      await server?.dropReplicationObjects(admin).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS "${table}", "${table}_p"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  for (const scenario of SCENARIOS) {
    const skip = scenario.cluster && clusterSkip ? { skip: clusterSkip } : {};
    describe(scenario.label, skip, () => {
      it("the scenario itself ran as written", () => {
        assert.equal(brokenScenarios.get(scenario.label), undefined);
      });
      for (const label of [...KINDS.map((k) => k.label), EXISTING]) {
        const gap = scenario.gap && label !== EXISTING && (scenario.only?.includes(label) ?? true) ? knownGap(scenario.gap) : {};
        it(label, gap, () => {
          const problems = verdicts.get(`${scenario.label} | ${label}`);
          assert.ok(problems, "the clients were not checked");
          assert.deepEqual(problems.slice(0, 3), [], `${problems.length} clients differ from Postgres`);
        });
      }
      if (scenario.cluster) {
        it("the commit was in the WAL and waiting, and no query could see its rows, at that moment", () => {
          const state = waiting.get(scenario.label);
          assert.ok(state, "the scenario did not get as far as the waiting commit");
          assert.equal(state.waited, true, "the commit had already finished");
          assert.equal(state.rowsVisible, "0", "the commit's rows were already visible");
        });
      }
    });
  }

  it("the cluster setting is back as it was", { skip: clusterSkip ?? false }, async () => {
    assert.equal(clusterChanged, false);
    assert.equal((await rowsOf(admin, `SHOW synchronous_standby_names`))[0]?.synchronous_standby_names, "");
  });

  it("no client was made to start over, and the server is still running", () => {
    assert.deepEqual(startedOver, []);
    assert.ok(server.alive(), `the server ended: ${server.logs().slice(-400)}`);
  });
});

/**
 * Compaction folds a row's insert and its later updates into one insert at the place of
 * the last update. That is what a new client needs, but a client that read the insert
 * before the log was compacted is then sent a row it holds as a new one. A client that
 * applies inserts strictly (an INSERT into a local database, a store that rejects a
 * second insert of a key) fails on it or keeps the row twice.
 *
 * The table has 6,000 rows and each UPDATE touches all of them, which takes a shape's log
 * past the 10,000 entries at which the server compacts it, and a live query's past its
 * 5,000 on the first or second update.
 */
describe("a client that comes back after the log was compacted", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let server: TargetServer;
  const table = `sc_${uniqueTag().toLowerCase()}`;
  const kinds: Kind[] = [
    { label: "a shape", params: (t) => ({ table: t }), truth: (t) => `SELECT * FROM "${t}"` },
    { label: "a filtered shape", params: (t) => ({ table: t, where: "id % 3 <> 0" }), truth: (t) => `SELECT * FROM "${t}" WHERE id % 3 <> 0` },
    live("a live query", (t) => `SELECT id, n FROM "${t}"`),
  ];
  const followers = new Map<Kind, ShapeMirror>();
  const wrongRows = new Map<string, number>();

  before(async () => {
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, n int, body text)`);
    await admin.query(`INSERT INTO "${table}" SELECT g, 0, 'row ' || g FROM generate_series(1, 6000) g`);
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });
    for (const kind of kinds) followers.set(kind, new ShapeMirror(() => server.port, kind.params(table, 0, 0), kind.route));
    await Promise.all([...followers.values()].map((m) => m.catchUp()));
    for (let round = 0; round < 2; round++) {
      await admin.query(`UPDATE "${table}" SET n = n + 1`);
      const lsn = (await rowsOf(admin, `SELECT pg_current_wal_lsn() AS lsn`))[0]!.lsn!;
      for (const deadline = Date.now() + 30_000; ; await sleep(50)) {
        const rows = await rowsOf(admin, `SELECT confirmed_flush_lsn >= '${lsn}'::pg_lsn AS past FROM pg_replication_slots WHERE slot_name = '${server.slotName}'`);
        if (rows[0]?.past === "t") break;
        if (Date.now() > deadline) throw new Error("the server did not apply the update within 30 s");
      }
      await sleep(300);
      await Promise.all([...followers.values()].map((m) => m.catchUp()));
    }
    for (const kind of kinds) {
      const want = new Set((await rowsOf(admin, kind.truth(table, 0, 0))).map(canonicalRow));
      for (const [who, mirror] of [
        ["follower", followers.get(kind)!],
        ["new client", new ShapeMirror(() => server.port, kind.params(table, 0, 0), kind.route)],
      ] as const) {
        await mirror.catchUp();
        const got = [...mirror.rows.values()].map(canonicalRow);
        wrongRows.set(`${kind.label} | ${who}`, mirror.refused ? -1 : got.filter((row) => !want.has(row)).length + Math.abs(want.size - got.length));
      }
    }
  });

  after(async () => {
    await server?.stop().catch(() => {});
    if (admin) {
      await server?.dropReplicationObjects(admin).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  for (const kind of kinds) {
    describe(kind.label, () => {
      it("the client that followed along holds what Postgres holds", () => {
        assert.equal(wrongRows.get(`${kind.label} | follower`), 0);
      });
      it("a new client holds what Postgres holds", () => {
        assert.equal(wrongRows.get(`${kind.label} | new client`), 0);
      });
      it("the client that followed along was not sent rows it held as new rows", knownGap(COMPACTION_GAP), () => {
        const repeated = followers.get(kind)!.repeatedInserts;
        assert.equal(repeated.length, 0, `${repeated.length} inserts for rows the client held, such as ${repeated.slice(0, 2).join(" ")}`);
      });
      it("the client was not made to start over", () => {
        assert.equal(followers.get(kind)!.refetches, 0);
      });
    });
  }
});
