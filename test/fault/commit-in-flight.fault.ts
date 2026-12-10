/**
 * Fault injection: a commit that is replicated before queries can see it (issue #126).
 *
 * Postgres flushes a commit record, waits for the synchronous standby, and only then
 * shows the transaction to snapshots. Logical decoding sends the commit as soon as it is
 * flushed, so for the length of the wait the server already holds a commit that a new
 * first read does not contain. A shape or live query created in that time used to lose
 * the commit for good.
 *
 * The test names a synchronous standby that does not exist, which holds a commit in
 * exactly that state, and creates clients while it waits. This changes the cluster-wide
 * `synchronous_standby_names` for a second or two at a time, so it runs only when the
 * test role is a superuser and the setting is empty; `FAULT_NO_CLUSTER_SETTINGS=1`
 * leaves it out. Should the test die while the setting is changed, a separate process
 * puts it back 30 s later.
 */

import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { pathToFileURL } from "node:url";
import { startElectricServer, type RunningElectricServer } from "../../src/http/server.ts";
import { PostgresWireClient } from "../../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "../live-pg.ts";
import { dropSlotAndPublication, failIfProcessLingers, pgConnect, sleep, waitUntil } from "./harness.ts";

const pgOk = await probeLivePostgres();
failIfProcessLingers();

/** The limit the test server waits for an invisible commit before it answers 503. */
const WAIT_LIMIT_MS = 1_500;

type Row = Record<string, string | null>;

async function rowsOf(client: PostgresWireClient, sql: string): Promise<Row[]> {
  return (await client.query(sql))[0]?.rows ?? [];
}

async function clusterSettingsUnusable(): Promise<string | undefined> {
  if (process.env.FAULT_NO_CLUSTER_SETTINGS === "1" || process.env.SECURITY_NO_CLUSTER_SETTINGS === "1") {
    return "cluster settings are off limits (FAULT_NO_CLUSTER_SETTINGS=1)";
  }
  const client = await pgConnect(LIVE_PG_URL);
  try {
    if ((await rowsOf(client, `SELECT rolsuper FROM pg_roles WHERE rolname = current_user`))[0]?.rolsuper !== "t") {
      return "the test role is not a superuser";
    }
    if ((await rowsOf(client, `SHOW synchronous_standby_names`))[0]?.synchronous_standby_names !== "") {
      return "synchronous_standby_names is already set";
    }
    return undefined;
  } finally {
    await client.close().catch(() => {});
  }
}
const skipReason = pgOk ? await clusterSettingsUnusable() : "no Postgres";

/** Puts the setting back after 30 s if it still holds this test's value. Outlives a killed test. */
function armWatchdog(standby: string): ChildProcess {
  const wire = pathToFileURL(path.join(import.meta.dirname, "../../src/pg/wire.ts")).href;
  const code = `
    import { PostgresWireClient } from ${JSON.stringify(wire)};
    await new Promise((resolve) => setTimeout(resolve, 30000));
    const client = PostgresWireClient.fromUrl(process.env.WATCHDOG_DATABASE_URL, false);
    await client.connect();
    const shown = (await client.query("SHOW synchronous_standby_names"))[0].rows[0].synchronous_standby_names;
    if (shown === ${JSON.stringify(standby)}) {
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

/** A client that keeps a copy of one shape or live query by reading until it is up to date. */
class Mirror {
  readonly rows = new Map<string, Row>();
  refused: { status: number; retryAfter: string | null } | undefined;
  refetches = 0;
  private handle = "";
  private offset = "-1";
  private readonly base: () => string;
  private readonly route: string;
  private readonly params: Record<string, string>;

  constructor(base: () => string, route: "/v1/shape" | "/v1/query", params: Record<string, string>) {
    this.base = base;
    this.route = route;
    this.params = params;
  }

  async catchUp(): Promise<void> {
    this.refused = undefined;
    for (let i = 0; i < 200; i++) {
      const query = new URLSearchParams({ ...this.params, offset: this.offset });
      if (this.handle) query.set("handle", this.handle);
      const res = await fetch(`${this.base()}${this.route}?${query}`, { signal: AbortSignal.timeout(20_000) });
      const text = await res.text();
      if (res.status === 409) {
        this.rows.clear();
        this.refetches++;
        this.handle = res.headers.get("electric-handle") ?? "";
        this.offset = "-1";
        continue;
      }
      if (res.status !== 200) {
        this.refused = { status: res.status, retryAfter: res.headers.get("retry-after") };
        return;
      }
      this.handle = res.headers.get("electric-handle") ?? this.handle;
      this.offset = res.headers.get("electric-offset") ?? this.offset;
      const messages = JSON.parse(text) as Array<{ key?: string; value?: Row; headers: Record<string, unknown> }>;
      for (const m of messages) {
        if (!m.key) continue;
        const op = m.headers.operation;
        if (op === "insert") this.rows.set(m.key, { ...(m.value ?? {}) });
        else if (op === "update") this.rows.set(m.key, { ...(this.rows.get(m.key) ?? {}), ...(m.value ?? {}) });
        else if (op === "delete") this.rows.delete(m.key);
      }
      if (res.headers.has("electric-up-to-date")) return;
    }
    throw new Error("the server never said the client was up to date");
  }
}

const canonical = (row: Row): string =>
  JSON.stringify(Object.keys(row).sort().map((k) => [k, row[k] === null || row[k] === undefined ? null : String(row[k])]));

describe("fault: a commit waits for a synchronous standby while clients are created", { skip: skipReason ?? false }, () => {
  const tag = `${Date.now().toString(36)}${process.pid}`;
  const t = `cif_${tag}`;
  const p = `cif_parent_${tag}`;
  const slot = `cif_slot_${tag}`;
  const pub = `cif_pub_${tag}`;
  const standby = `ghost_${tag}`;
  let admin: PostgresWireClient;
  let server: RunningElectricServer;
  let clusterChanged = false;
  let definitions = 0;

  const shape = (params: Record<string, string>) => new Mirror(() => server.url, "/v1/shape", params);
  const live = (sql: string) => new Mirror(() => server.url, "/v1/query", { sql });

  /** One client of each kind, with definitions the server has not seen before. */
  function newClients(): Array<{ label: string; mirror: Mirror; truth: string }> {
    const hi = 1_000_000 + definitions++;
    return [
      {
        label: "a shape",
        mirror: shape({ table: t, where: `id < ${hi}` }),
        truth: `SELECT * FROM ${t} WHERE id < ${hi}`,
      },
      {
        label: "a filtered shape with a column list",
        mirror: shape({ table: t, where: `grp = 1 AND id < ${hi}`, columns: "id,body" }),
        truth: `SELECT id, body FROM ${t} WHERE grp = 1 AND id < ${hi}`,
      },
      {
        label: "a live query that returns rows",
        mirror: live(`SELECT id, body, grp FROM ${t} WHERE id < ${hi}`),
        truth: `SELECT id, body, grp FROM ${t} WHERE id < ${hi}`,
      },
      {
        label: "a live query that counts",
        mirror: live(`SELECT count(*) AS n, sum(id) AS total FROM ${t} WHERE grp = 1 AND id < ${hi}`),
        truth: `SELECT count(*) AS n, sum(id) AS total FROM ${t} WHERE grp = 1 AND id < ${hi}`,
      },
    ];
  }

  async function assertHoldsTruth(label: string, mirror: Mirror, truth: string): Promise<void> {
    await mirror.catchUp();
    assert.equal(mirror.refused, undefined, `${label} was refused`);
    const want = (await rowsOf(admin, truth)).map(canonical).sort();
    const got = [...mirror.rows.values()].map(canonical).sort();
    assert.deepEqual(got, want, `${label} differs from Postgres`);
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

  /**
   * Runs `during` while the commit of `sql` waits for the standby. `during` gets a
   * function that lets the commit finish; it is also called afterwards if `during` did not.
   */
  async function whileCommitWaits(sql: string, during: (release: () => Promise<void>) => Promise<void>): Promise<void> {
    const watchdog = armWatchdog(standby);
    const waiter = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    let ended: string | undefined;
    let commit: Promise<void> | undefined;
    const release = async (): Promise<void> => {
      await restoreCluster();
      if (!commit) return;
      const done = await Promise.race([commit.then(() => true), sleep(5_000).then(() => false)]);
      if (!done) throw new Error("the commit was still waiting 5 s after the setting was put back");
    };
    try {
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
      commit = waiter.query(sql).then(
        () => void (ended = "committed"),
        (err) => void (ended = String(err).slice(0, 200))
      );
      for (const deadline = Date.now() + 5_000; ; await sleep(25)) {
        const event = (await rowsOf(admin, `SELECT wait_event FROM pg_stat_activity WHERE pid = ${pid}`))[0]?.wait_event;
        if (event === "SyncRep") break;
        if (ended) throw new Error(`the commit did not wait for a standby: ${ended}`);
        if (Date.now() > deadline) throw new Error(`the commit did not reach the wait for a standby (it waits on ${event})`);
      }
      await during(release);
    } finally {
      await release().catch(() => {});
      await waiter.close().catch(() => {});
      watchdog.kill();
    }
  }

  // Clients that follow from the start. They show when the server has received a commit.
  let wholeTable: Mirror;
  let wholeParent: Mirror;
  let bySubquery: Mirror;

  before(async () => {
    admin = await pgConnect(LIVE_PG_URL);
    // This session changes the cluster setting and must never wait for the standby itself.
    await admin.query(`SET synchronous_commit = local`);
    await admin.query(`CREATE TABLE ${p} (id int PRIMARY KEY, active boolean NOT NULL)`);
    await admin.query(`CREATE TABLE ${t} (id int PRIMARY KEY, body text, grp int)`);
    await admin.query(`INSERT INTO ${p} VALUES (1, true), (2, false), (3, false)`);
    await admin.query(`INSERT INTO ${t} SELECT g, 'seed ' || g, 1 + g % 3 FROM generate_series(1, 30) g`);
    server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName: slot,
      publicationName: pub,
      livePollTimeoutMs: 500,
      commitVisibilityWaitMs: WAIT_LIMIT_MS,
    });
    // Created before any commit waits, so both tables are published without a wait.
    wholeTable = shape({ table: t });
    wholeParent = shape({ table: p });
    bySubquery = shape({ table: t, where: `grp IN (SELECT id FROM ${p} WHERE active)` });
    await Promise.all([wholeTable.catchUp(), wholeParent.catchUp(), bySubquery.catchUp()]);
    await live(`SELECT id FROM ${t}`).catchUp();
  });

  after(async () => {
    if (admin) await restoreCluster().catch(() => {});
    await server?.stop().catch(() => {});
    if (admin) {
      await dropSlotAndPublication(admin, slot, pub);
      await admin.query(`DROP TABLE IF EXISTS ${t}, ${p}`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  /** Waits until the server has received the waiting commit: a client that already follows shows it. */
  const serverHas = (mirror: Mirror, has: () => boolean) =>
    waitUntil(
      "the server to receive the waiting commit",
      async () => {
        await mirror.catchUp();
        return has();
      },
      10_000
    );

  it("new clients wait for the standby's answer and then hold the commit", async () => {
    const clients = newClients();
    let finishedEarly: string[] = [];
    await whileCommitWaits(
      `BEGIN; INSERT INTO ${t} VALUES (100, 'in flight', 1); UPDATE ${t} SET body = body || '!' WHERE id = 1; ` +
        `UPDATE ${t} SET grp = 1 WHERE id = 2; DELETE FROM ${t} WHERE id = 4; COMMIT`,
      async (release) => {
        await serverHas(wholeTable, () => wholeTable.rows.size === 30 && [...wholeTable.rows.values()].some((r) => r.id === "100"));
        assert.equal((await rowsOf(admin, `SELECT count(*) AS n FROM ${t} WHERE id = 100`))[0]?.n, "0", "the commit was already visible");

        const done = new Set<string>();
        const reads = clients.map((c) => c.mirror.catchUp().then(() => void done.add(c.label)));
        await sleep(400);
        finishedEarly = [...done];
        await release();
        await Promise.all(reads);
      }
    );
    assert.deepEqual(finishedEarly, [], "answered while the commit was invisible");
    for (const c of clients) await assertHoldsTruth(c.label, c.mirror, c.truth);

    // Every client also has to follow past the moment under test.
    await admin.query(`UPDATE ${t} SET body = body || '.' WHERE id IN (5, 100)`);
    for (const c of clients) {
      await waitUntil(`${c.label} to follow`, async () => {
        await c.mirror.catchUp();
        return [...c.mirror.rows.values()].map(canonical).sort().join() === (await rowsOf(admin, c.truth)).map(canonical).sort().join();
      }, 10_000);
      assert.equal(c.mirror.refetches, 0, `${c.label} was made to start over`);
    }
  });

  it("answers 503 with retry-after while the standby stays away, and the retry holds the commit", async () => {
    const clients = newClients();
    await whileCommitWaits(`BEGIN; INSERT INTO ${t} VALUES (101, 'in flight too', 1); DELETE FROM ${t} WHERE id = 7; COMMIT`, async () => {
      await serverHas(wholeTable, () => [...wholeTable.rows.values()].some((r) => r.id === "101"));
      const started = Date.now();
      await Promise.all(clients.map((c) => c.mirror.catchUp()));
      for (const c of clients) {
        assert.deepEqual(c.mirror.refused, { status: 503, retryAfter: "1" }, `${c.label} was not refused`);
      }
      assert.equal(Date.now() - started >= WAIT_LIMIT_MS - 50, true, "refused without waiting");

      // The next attempt gives up quickly instead of holding a connection for the whole limit again.
      const again = newClients()[0]!;
      const retryStarted = Date.now();
      await again.mirror.catchUp();
      assert.equal(again.mirror.refused?.status, 503);
      assert.equal(Date.now() - retryStarted < WAIT_LIMIT_MS, true, "the second refusal took the whole limit");
    });
    for (const c of clients) await assertHoldsTruth(c.label, c.mirror, c.truth);
  });

  it("a subquery move-in caused by the waiting commit reads rows as of that commit", async () => {
    const truth = `SELECT * FROM ${t} WHERE grp IN (SELECT id FROM ${p} WHERE active)`;
    // The refusals of the previous test shorten the wait for new clients for a while.
    // The read of rows that move in must not take that shortened wait.
    await whileCommitWaits(`UPDATE ${p} SET active = true WHERE id = 2`, async (release) => {
      await serverHas(wholeParent, () => [...wholeParent.rows.values()].some((r) => r.id === "2" && r.active === "true"));
      // The server now asks Postgres for the rows that moved in; the commit is not visible yet.
      await sleep(300);
      await release();
    });
    const want = (await rowsOf(admin, truth)).map(canonical).sort();
    await waitUntil("the moved-in rows", async () => {
      await bySubquery.catchUp();
      return bySubquery.rows.size === want.length;
    }, 10_000).catch(() => {});
    assert.equal(bySubquery.refused, undefined);
    assert.deepEqual([...bySubquery.rows.values()].map(canonical).sort(), want);
    assert.equal(bySubquery.refetches, 0, "the shape was reset instead of waiting");
  });

  it("the cluster setting is back as it was", async () => {
    assert.equal(clusterChanged, false);
    assert.equal((await rowsOf(admin, `SHOW synchronous_standby_names`))[0]?.synchronous_standby_names, "");
  });
});
