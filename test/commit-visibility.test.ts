/**
 * A commit can reach the server through replication before Postgres makes it visible
 * to queries (issue #126). Every snapshot the server takes has to show the commits it
 * has already received, or a new shape or live query loses them.
 *
 * Holding a real commit in that state needs a cluster-wide setting
 * (`test/fault/commit-in-flight.fault.ts` does that). Here an open transaction stands
 * in for it: to a snapshot both look the same, an xid that is still in progress.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { startServer } from "../src/http/server.ts";
import { StartupSettingError } from "../src/settings.ts";
import { LiveQueryManager } from "../src/live/live-query-manager.ts";
import {
  CommitNotVisibleError,
  CommitVisibilityGate,
  finishedIn,
  unmetVisibility,
} from "../src/pg/commit-visibility.ts";
import { WorkerSnapshotProvider } from "../src/pg/snapshot-worker.ts";
import { PostgresSnapshotProvider, PostgresWireClient } from "../src/pg/wire.ts";
import { isVisibleInSnapshot, isXidLt, parsePgSnapshot } from "../src/pg/xid.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { RelationInfo, ShapeDefinition, SnapshotProvider } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

describe("CommitVisibilityGate", () => {
  it("asks nothing of a snapshot until a commit has been received", () => {
    const gate = new CommitVisibilityGate();
    assert.equal(gate.requirement(), undefined);
    gate.noteCommit(0);
    assert.equal(gate.requirement(), undefined);
  });

  it("requires received commits until a snapshot shows them as finished", () => {
    const gate = new CommitVisibilityGate(1234);
    gate.noteCommit(100);
    gate.noteCommit(101);
    gate.noteCommit(105);
    assert.deepEqual(gate.requirement(), { mustSeeXids: [100, 101, 105], maxWaitMs: 1234 });

    // 101 is still in progress, 105 has not started as far as this snapshot knows.
    const early = parsePgSnapshot("101:105:101");
    const unmet = unmetVisibility(gate.requirement()!, early);
    assert.deepEqual(unmet, { mustSeeXids: [101, 105], maxWaitMs: 1234 });
    gate.confirm(early);
    assert.deepEqual(gate.requirement()?.mustSeeXids, [101, 105]);

    const later = parsePgSnapshot("106:106:");
    assert.equal(unmetVisibility(gate.requirement()!, later), undefined);
    gate.confirm(later);
    assert.equal(gate.requirement(), undefined);
  });

  it("compares 32-bit xids from replication with 64-bit snapshot xids", () => {
    const gate = new CommitVisibilityGate();
    // xid8 4294967396 is 32-bit xid 100 in the second epoch.
    gate.noteCommit(100);
    assert.deepEqual(
      unmetVisibility(gate.requirement()!, parsePgSnapshot("4294967396:4294967400:4294967396"))
        ?.mustSeeXids,
      [100]
    );
    assert.equal(
      unmetVisibility(gate.requirement()!, parsePgSnapshot("4294967397:4294967400:")),
      undefined
    );
  });

  it("judges 32-bit xids exactly as isVisibleInSnapshot does, across wraparound", () => {
    let seed = 12345;
    const random = (n: number): number => {
      seed = (seed * 1103515245 + 12345) & 0x7fffffff;
      return seed % n;
    };
    const epochs = [0n, 1n, 7n];
    for (let round = 0; round < 400; round++) {
      // Snapshots near the middle of an epoch and near its end, where 32-bit xids wrap.
      const base = round % 2 === 0 ? 1_000_000n + BigInt(random(1_000_000)) : 0xffffffffn - BigInt(random(300));
      const xmin = epochs[round % 3]! * 0x100000000n + base;
      const xmax = xmin + BigInt(1 + random(200));
      const xip: bigint[] = [];
      for (let x = xmin; x < xmax; x++) {
        if ((x & 0xffffffffn) >= 3n && (x === xmin || random(4) === 0)) xip.push(x);
      }
      const snapshot = { xmin, xmax, xipList: xip };
      const finished = finishedIn(snapshot);
      for (let d = -250; d <= 450; d++) {
        const xid = Number((xmin + BigInt(d)) & 0xffffffffn);
        if (xid < 3) continue;
        if (finished(xid) !== isVisibleInSnapshot(xid, snapshot) || finished.allUpTo(xid) !== isXidLt(xid, xmin)) {
          assert.fail(`xid ${xid} is judged differently in ${xmin}:${xmax}:${xip}`);
        }
      }
    }
  });

  it("gives up sooner for a while after a snapshot waited the whole limit", () => {
    const gate = new CommitVisibilityGate(5_000);
    gate.noteCommit(7);
    assert.equal(gate.requirement()?.maxWaitMs, 5_000);
    gate.noteTimeout(5_000);
    assert.equal(gate.requirement()?.maxWaitMs, 250);
    // The read of rows that move into a subquery shape keeps the full limit.
    assert.equal(gate.requirement(true)?.maxWaitMs, 5_000);
  });

  it("returns to the full limit even when the short waits ran out too", async () => {
    const gate = new CommitVisibilityGate(60);
    gate.noteCommit(7);
    gate.noteTimeout(60);
    assert.equal(gate.requirement()?.maxWaitMs, 60);
    const slow = new CommitVisibilityGate(400);
    slow.noteCommit(7);
    slow.noteTimeout(400);
    await sleep(250);
    slow.noteTimeout(250); // a short wait ran out: must not push the full limit further away
    assert.equal(slow.requirement()?.maxWaitMs, 250);
    await sleep(200);
    // A short wait that began before the shortened period ended and ran out after it
    // must not start a new period either.
    slow.noteTimeout(250);
    assert.equal(slow.requirement()?.maxWaitMs, 400);
  });

  it("a full wait that runs out during the shortened period extends it", async () => {
    const gate = new CommitVisibilityGate(400);
    gate.noteCommit(7);
    gate.noteTimeout(400);
    await sleep(250);
    gate.noteTimeout(400); // a move-in read waited the full limit: the standby is still away
    await sleep(200);
    assert.equal(gate.requirement()?.maxWaitMs, 250);
  });

  it("asks Postgres for a snapshot when commits pile up with no snapshot taken", async () => {
    const gate = new CommitVisibilityGate();
    let probes = 0;
    gate.probe = async () => {
      probes++;
      return parsePgSnapshot("5000:5000:");
    };
    for (let xid = 1; xid <= 2_000; xid++) gate.noteCommit(xid);
    await sleep(5);
    assert.equal(probes, 1, "one probe at a time, at most one a second");
    assert.equal(gate.unconfirmedCount <= 2_000 - 1_025, true);
    gate.confirm(parsePgSnapshot("5000:5000:"));
    assert.equal(gate.requirement(), undefined);
  });

  it("stays bounded when no snapshot can be had, and never accepts a snapshot it cannot vouch for", () => {
    const gate = new CommitVisibilityGate();
    for (let xid = 1; xid <= 70_000; xid++) gate.noteCommit(xid);
    assert.equal(gate.unconfirmedCount <= 65_536, true);
    const required = gate.requirement()!;
    assert.equal(typeof required.floorXid, "number");
    const floor = required.floorXid!;
    assert.equal(required.mustSeeXids.includes(floor), false);
    assert.equal(required.mustSeeXids[0], floor + 1);

    // An unrelated transaction below the floor is still running: refused, to be safe.
    const held = parsePgSnapshot(`10:80000:10`);
    assert.equal(unmetVisibility(required, held)?.floorXid, floor);
    gate.confirm(held);
    assert.equal(gate.requirement()?.floorXid, floor);

    const clear = parsePgSnapshot("80000:80000:");
    assert.equal(unmetVisibility(required, clear), undefined);
    gate.confirm(clear);
    assert.equal(gate.requirement(), undefined);
  });
});

const itemsRel: RelationInfo = {
  oid: 5001,
  schema: "public",
  table: "items",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
  ],
};

describe("the engine reports replicated commits to the snapshot provider", () => {
  it("notes the commit before it is applied", () => {
    const noted: number[] = [];
    const provider: SnapshotProvider = {
      async queryTableSnapshot() {
        return { relation: itemsRel, lsn: 10n, rows: [] };
      },
      noteReplicatedCommit: (xid) => void noted.push(xid),
    };
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new LiveQueryManager({ store, snapshotProvider: provider });
    try {
      manager.applyTransaction({ xid: 42, lsn: 20n, commitTimestampUs: 0n, changes: [] });
      assert.deepEqual(noted, [42]);
    } finally {
      manager.close();
      store.close();
    }
  });

  it("a commit that stays invisible is answered 503 with retry-after, and the retry succeeds", async () => {
    let calls = 0;
    const server = await startServer({
      listenHttp: false,
      snapshotProvider: {
        async queryTableSnapshot() {
          if (calls++ === 0) throw new CommitNotVisibleError();
          return { relation: itemsRel, lsn: 100n, rows: [{ id: "1" }] };
        },
      },
    });
    try {
      const get = () => server.handler(new Request("http://localhost/v1/shape?table=items&offset=-1"));
      const refused = await get();
      assert.equal(refused.status, 503);
      assert.equal(refused.headers.get("retry-after"), "1");
      assert.equal(refused.headers.get("cache-control"), "no-store");
      assert.match(((await refused.json()) as { message: string }).message, /not visible to queries yet/);
      const retried = await get();
      assert.equal(retried.status, 200);
    } finally {
      await server.stop();
    }
  });

  it("a wait limit that is not a number from 0 up fails the start", async () => {
    const start = (commitVisibilityWaitMs: number) =>
      startServer({
        listenHttp: false,
        commitVisibilityWaitMs,
        snapshotProvider: {
          async queryTableSnapshot() {
            return { relation: itemsRel, lsn: 100n, rows: [] };
          },
        },
      });
    await assert.rejects(start(-1), StartupSettingError);
    await assert.rejects(start(Number.NaN), StartupSettingError);
    const server = await start(0);
    await server.stop();
  });
});

const pgAvailable = await probeLivePostgres();

describe("snapshots wait for replicated commits (live Postgres)", { skip: !pgAvailable }, () => {
  const table = `cv_${Date.now().toString(36)}_${process.pid}`;
  const def: ShapeDefinition = { schema: "public", table, replica: "default" };
  let admin: PostgresWireClient;
  const sessions: PostgresWireClient[] = [];

  /** Opens a transaction that inserts row `id` and returns its 32-bit xid, as replication would report it. */
  async function openWriter(id: number): Promise<{ session: PostgresWireClient; xid: number }> {
    const session = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await session.connect();
    sessions.push(session);
    await session.query(`BEGIN; INSERT INTO "${table}" VALUES (${id})`);
    const res = await session.query(`SELECT pg_current_xact_id()::text AS xid`);
    return { session, xid: Number(BigInt(res[0]!.rows[0]!.xid!) & 0xffffffffn) };
  }

  const settled = <T>(promise: Promise<T>): { done: () => boolean } => {
    let done = false;
    promise.then(
      () => void (done = true),
      () => void (done = true)
    );
    return { done: () => done };
  };

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY)`);
    await admin.query(`INSERT INTO "${table}" VALUES (1), (2)`);
  });

  after(async () => {
    for (const s of sessions) await s.close().catch(() => {});
    await admin?.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  const ids = (rows: Array<Record<string, unknown>>): number[] =>
    rows.map((r) => Number(r.id)).sort((a, b) => a - b);

  it("a table snapshot waits until the commit is visible, then contains it", async () => {
    const provider = new PostgresSnapshotProvider(LIVE_PG_URL);
    try {
      const { session, xid } = await openWriter(100);
      provider.noteReplicatedCommit(xid);
      const snapshot = provider.queryTableSnapshot(def);
      const state = settled(snapshot);
      await sleep(200);
      assert.equal(state.done(), false, "the snapshot was returned while the commit was invisible");
      await session.query("COMMIT");
      assert.deepEqual(ids((await snapshot).rows), [1, 2, 100]);
      assert.equal(provider.commitVisibility.requirement(), undefined);
    } finally {
      await provider.close();
    }
  });

  it("a snapshot from before replication started over does not confirm later commits", async () => {
    const provider = new WorkerSnapshotProvider({ databaseUrl: LIVE_PG_URL, poolSize: 1 });
    try {
      const { session, xid } = await openWriter(150);
      const before = provider.commitVisibility;
      provider.noteReplicatedCommit(xid);
      provider.forgetReplicatedCommits();
      assert.equal(provider.commitVisibility.requirement(), undefined);
      provider.noteReplicatedCommit(xid);
      before.confirm({ xmin: BigInt(xid) + 10n, xmax: BigInt(xid) + 10n, xipList: [] });
      assert.deepEqual(provider.commitVisibility.requirement()?.mustSeeXids, [xid]);
      await session.query("ROLLBACK");
    } finally {
      await provider.close();
    }
  });

  it("a new slot ends the wait for commits the database no longer has", { timeout: 60_000 }, async () => {
    // As after restoring a backup or losing the last commits in a failover: the server has
    // seen a transaction id that this database will not reach for a long time.
    const slotName = `${table}_slot`;
    const server = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName: `${table}_pub`,
      commitVisibilityWaitMs: 100,
      schemaCheckIntervalMs: 0,
    });
    const read = async (where: string) => {
      const res = await fetch(`${server.url}/v1/shape?${new URLSearchParams({ table, offset: "-1", where })}`);
      await res.arrayBuffer();
      return res.status;
    };
    try {
      assert.equal(await read("id > 0"), 200);
      const [current] = await admin.query(`SELECT pg_snapshot_xmax(pg_current_snapshot())::text AS xid`);
      server.liveQueryManager.applyTransaction({
        xid: Number((BigInt(current!.rows[0]!.xid!) + 1_000_000n) & 0xffffffffn),
        lsn: server.liveQueryManager.getGlobalLastSeenLsn(),
        commitTimestampUs: 0n,
        changes: [],
      });
      assert.equal(await read("id > 1"), 503);
      const drop = async () => {
        await admin.query(
          `SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = '${slotName}' AND active_pid IS NOT NULL`
        );
        await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`);
      };
      // The server reconnects at once and can hold the slot again before it is dropped.
      for (let attempt = 1; ; attempt++) {
        try {
          await drop();
          break;
        } catch (err) {
          if (attempt === 200 || !/is active/.test(String(err))) throw err;
        }
      }
      let status = 0;
      for (const until = Date.now() + 20_000; status !== 200 && Date.now() < until; ) {
        await new Promise((r) => setTimeout(r, 100));
        status = await read("id > 1");
      }
      assert.equal(status, 200, "new shapes were still refused after replication started over");
    } finally {
      await server.stop();
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${table}_pub"`).catch(() => {});
    }
  });

  it("a snapshot that is taken again holds the table lock again", async () => {
    const provider = new PostgresSnapshotProvider(LIVE_PG_URL);
    // The lock is what keeps a TRUNCATE from emptying the table between snapshot and read.
    const internals = provider as unknown as {
      captureSnapshotContext(client: PostgresWireClient): Promise<unknown>;
    };
    const capture = internals.captureSnapshotContext.bind(provider);
    const locksHeld: number[] = [];
    internals.captureSnapshotContext = async (client) => {
      const res = await admin.query(
        `SELECT count(*)::int AS n FROM pg_locks
         WHERE relation = 'public."${table}"'::regclass AND mode = 'AccessShareLock' AND granted`
      );
      locksHeld.push(Number(res[0]!.rows[0]!.n));
      return capture(client);
    };
    try {
      const { session, xid } = await openWriter(105);
      provider.noteReplicatedCommit(xid);
      const snapshot = provider.queryTableSnapshot(def);
      await sleep(100);
      await session.query("COMMIT");
      assert.deepEqual(ids((await snapshot).rows), [1, 2, 100, 105]);
      assert.ok(locksHeld.length >= 2, `the snapshot was taken ${locksHeld.length} time(s)`);
      assert.ok(locksHeld.every((n) => n === 1), `locks held at each snapshot: ${locksHeld}`);
    } finally {
      await provider.close();
      await admin.query(`DELETE FROM "${table}" WHERE id = 105`);
    }
  });

  it("row queries, streamed snapshots and subset snapshots wait the same way", async () => {
    const provider = new PostgresSnapshotProvider(LIVE_PG_URL);
    try {
      const { session, xid } = await openWriter(110);
      provider.noteReplicatedCommit(xid);
      const streamed: number[] = [];
      const all = Promise.all([
        provider.queryRows("public", table),
        provider.queryTableSnapshotStream(def, (rows) => void streamed.push(...ids(rows))),
        provider.querySubsetSnapshot(def, { where: "id >= 100" }),
      ]);
      const state = settled(all);
      await sleep(200);
      assert.equal(state.done(), false);
      await session.query("COMMIT");
      const [rows, , subset] = await all;
      assert.deepEqual(ids(rows.rows), [1, 2, 100, 110]);
      assert.deepEqual(streamed, [1, 2, 100, 110]);
      assert.deepEqual(ids(subset.rows), [100, 110]);
    } finally {
      await provider.close();
    }
  });

  it("gives up with CommitNotVisibleError after the limit, and the connection is usable again", async () => {
    const provider = new PostgresSnapshotProvider(LIVE_PG_URL, undefined, 1, {
      commitVisibilityWaitMs: 300,
    });
    try {
      const { session, xid } = await openWriter(120);
      provider.noteReplicatedCommit(xid);
      const started = Date.now();
      await assert.rejects(provider.queryTableSnapshot(def), CommitNotVisibleError);
      assert.equal(Date.now() - started >= 300, true);
      assert.equal(Date.now() - started < 2_000, true);
      // The one pooled connection came back without an open transaction.
      assert.equal((await provider.getRelationInfo("public", table))?.table, table);

      // A transaction that is rolled back is finished too: nothing is left to wait for.
      await session.query("ROLLBACK");
      assert.deepEqual(ids((await provider.queryTableSnapshot(def)).rows), [1, 2, 100, 110]);
      assert.equal(provider.commitVisibility.requirement(), undefined);
    } finally {
      await provider.close();
    }
  });

  it("snapshots taken on worker threads wait too", async () => {
    const provider = new WorkerSnapshotProvider({
      databaseUrl: LIVE_PG_URL,
      poolSize: 1,
      commitVisibilityWaitMs: 400,
    });
    try {
      const first = await openWriter(130);
      provider.noteReplicatedCommit(first.xid);
      const snapshot = provider.queryTableSnapshot(def);
      const state = settled(snapshot);
      await sleep(200);
      assert.equal(state.done(), false, "the worker returned a snapshot while the commit was invisible");
      await first.session.query("COMMIT");
      assert.deepEqual(ids((await snapshot).rows), [1, 2, 100, 110, 130]);
      assert.equal(provider.commitVisibility.requirement(), undefined);

      const second = await openWriter(140);
      provider.noteReplicatedCommit(second.xid);
      await assert.rejects(provider.queryRows("public", table), CommitNotVisibleError);
      await second.session.query("COMMIT");
      assert.deepEqual(ids((await provider.queryRows("public", table)).rows), [1, 2, 100, 110, 130, 140]);
    } finally {
      await provider.close();
    }
  });

  it("snapshots that queue for a worker wait too", async () => {
    // One worker runs four requests at once; the other two wait in the provider's queue.
    const provider = new WorkerSnapshotProvider({ databaseUrl: LIVE_PG_URL, poolSize: 1 });
    try {
      const { session, xid } = await openWriter(135);
      provider.noteReplicatedCommit(xid);
      const all = Promise.all(
        Array.from({ length: 6 }, () => provider.queryTableSnapshot(def))
      );
      const state = settled(all);
      await sleep(200);
      assert.equal(state.done(), false, "a snapshot was returned while the commit was invisible");
      await session.query("COMMIT");
      for (const snapshot of await all) {
        assert.deepEqual(ids(snapshot.rows), [1, 2, 100, 110, 130, 135, 140]);
      }
      assert.equal(provider.commitVisibility.requirement(), undefined);
    } finally {
      await provider.close();
      await admin.query(`DELETE FROM "${table}" WHERE id = 135`);
    }
  });

  it("forgets finished commits by asking Postgres when none of its snapshots did", async () => {
    const provider = new PostgresSnapshotProvider(LIVE_PG_URL);
    try {
      // 1,100 transactions of our own, all finished by the time they are noted.
      const xids: number[] = [];
      for (let i = 0; i < 1_100; i++) {
        const res = await admin.query(`SELECT pg_current_xact_id()::text AS xid`);
        xids.push(Number(BigInt(res[0]!.rows[0]!.xid!) & 0xffffffffn));
      }
      for (const xid of xids) provider.noteReplicatedCommit(xid);
      const left = (): number => provider.commitVisibility.unconfirmedCount;
      assert.equal(left(), 1_100);
      for (const deadline = Date.now() + 5_000; Date.now() < deadline; await sleep(20)) {
        if (left() === 0) break;
      }
      assert.equal(left(), 0);
    } finally {
      await provider.close();
    }
  });
});
