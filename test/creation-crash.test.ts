/**
 * Issue 297: two ways a shape or live query could end up missing a commit for good.
 *
 * 1. A commit that arrives while a query loads a snapshot is held in memory and applied
 *    once the snapshot is stored. By then the saved replication position is past it, so
 *    Postgres does not send it again. A crash between "snapshot stored" and "held
 *    commits applied" must not leave stored state that a restart takes as complete.
 * 2. All queries are dropped (`resetAllQueries`) while a join loads the table it shares
 *    with other joins. The half-loaded copy must not be handed to a second join.
 *
 * The crashes are real: `creation-crash-child.ts` kills its own process with SIGKILL.
 * No Postgres is needed.
 */

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import {
  LiveQueryManager,
  ShapeManager,
  SqliteShapeLogStore,
  type PublicationManager,
  type RowData,
} from "../src/index.ts";
import {
  answerOf,
  catchUp,
  newClient,
  SECOND_JOIN,
  snapshotProvider,
  startServer,
  subscriptionOf,
  SUBSCRIPTIONS,
  tablesAfter,
  TRANSACTIONS,
  type ClientState,
} from "./creation-crash-fixture.ts";

const CHILD = fileURLToPath(new URL("./creation-crash-child.ts", import.meta.url));

async function withDbDir<T>(fn: (dir: string) => Promise<T>): Promise<T> {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "creation-crash-"));
  try {
    return await fn(dir);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

/** Runs the child until it kills itself. Returns what it printed before that. */
function crash(args: string[]): string {
  const child = spawnSync(process.execPath, [CHILD, ...args], {
    encoding: "utf8",
    timeout: 60_000,
  });
  assert.equal(
    child.signal,
    "SIGKILL",
    `the child did not die where it should: status ${child.status}\n${child.stdout}\n${child.stderr}`
  );
  return child.stdout;
}

type Restarted = Awaited<ReturnType<typeof startServer>> & {
  provider: ReturnType<typeof snapshotProvider>;
};

/**
 * Starts a server on what the crashed process left, when Postgres has every
 * transaction, and sends it the commits after its saved position, as Postgres would.
 */
async function restart(dbFile: string, ivmFile?: string): Promise<Restarted> {
  const provider = snapshotProvider(() => TRANSACTIONS.length);
  const started = await startServer(dbFile, provider, ivmFile);
  return { ...started, provider };
}

function resendFromSavedPosition(restarted: Restarted): bigint[] {
  const saved = restarted.store.getLastAppliedLsn();
  const resent = TRANSACTIONS.filter((tx) => tx.lsn > saved);
  for (const tx of resent) restarted.server.liveQueryManager.applyTransaction(tx);
  return resent.map((tx) => tx.lsn);
}

async function assertMatchesPostgres(
  restarted: Restarted,
  client: ClientState,
  txCount = TRANSACTIONS.length
): Promise<void> {
  await catchUp(restarted.server.url, client);
  assert.deepEqual(
    answerOf(client),
    subscriptionOf(client).expected(tablesAfter(txCount)),
    client.name
  );
}

const POINTS = [
  "mid-snapshot",
  "snapshot-stored",
  "replay-applied",
  "replay-committed",
] as const;

describe("a crash while a shape or live query is being created (issue 297)", () => {
  for (const [index, sub] of SUBSCRIPTIONS.entries()) {
    for (const point of POINTS) {
      it(`${sub.name}, crash at ${point}: the commits held during its snapshot are not lost`, async () => {
        await withDbDir(async (dir) => {
          const dbFile = path.join(dir, "db.sqlite");
          crash([dbFile, "create", String(index), point]);

          const restarted = await restart(dbFile);
          try {
            // Both held commits were stored for everything else and are not resent.
            assert.equal(restarted.store.getLastAppliedLsn(), 200n);
            assert.deepEqual(resendFromSavedPosition(restarted), [300n]);
            await assertMatchesPostgres(restarted, newClient(sub.name));
            if (point === "replay-committed") {
              // The query was complete: the restart used it as stored.
              assert.equal(restarted.provider.calls, 0, "snapshots after the restart");
            }
          } finally {
            await restarted.server.stop();
          }
        });
      });
    }
  }

  it("live query state in its own file: a crash before the held commits are stored for the shape log", async () => {
    for (const point of ["snapshot-stored", "replay-applied"] as const) {
      for (const [index, sub] of SUBSCRIPTIONS.entries()) {
        await withDbDir(async (dir) => {
          const dbFile = path.join(dir, "db.sqlite");
          const ivmFile = path.join(dir, "ivm.sqlite");
          crash([dbFile, "create", String(index), point, ivmFile]);

          const restarted = await restart(dbFile, ivmFile);
          try {
            assert.deepEqual(resendFromSavedPosition(restarted), [300n]);
            await assertMatchesPostgres(restarted, newClient(sub.name));
          } finally {
            await restarted.server.stop();
          }
        });
      }
    }
  });

  it("a shape manager built on the store does not take the unfinished shape as it is", async () => {
    await withDbDir(async (dir) => {
      const dbFile = path.join(dir, "db.sqlite");
      crash([dbFile, "create", "0", "snapshot-stored"]);

      const store = new SqliteShapeLogStore(dbFile);
      const provider = snapshotProvider(() => TRANSACTIONS.length);
      // Its constructor restores plain shapes from the store without asking Postgres.
      const shapes = new ShapeManager({ store, snapshotProvider: provider });
      try {
        assert.deepEqual(shapes.liveQueryManager.listAllHandles(), []);
        await shapes.liveQueryManager.ensureRehydrated();
        const [handle] = shapes.liveQueryManager.listAllHandles();
        assert.ok(handle, "the shape is rebuilt under its handle");
        assert.equal(provider.calls, 1, "from one new snapshot");
        const rows = [...store.getAllRowStates(handle).values()]
          .map((row) => `id=${row.id}|tenant=${row.tenant}|val=${row.val}`)
          .sort();
        assert.deepEqual(rows, SUBSCRIPTIONS[0]!.expected(tablesAfter(TRANSACTIONS.length)));
        assert.equal(store.isShapeRebuilding(handle), false);
      } finally {
        shapes.liveQueryManager.close();
        store.close();
      }
    });
  });
});

describe("a crash while a sleeping shape or live query wakes up (issue 297)", () => {
  for (const [index, sub] of SUBSCRIPTIONS.entries()) {
    for (const point of POINTS) {
      it(`${sub.name}, crash at ${point}: its client keeps its handle and gets every commit`, async () => {
        await withDbDir(async (dir) => {
          const dbFile = path.join(dir, "db.sqlite");
          const client = JSON.parse(
            crash([dbFile, "wake", String(index), point]).trim()
          ) as ClientState;
          const handle = client.handle;
          assert.ok(handle);

          const restarted = await restart(dbFile);
          try {
            assert.equal(restarted.store.getLastAppliedLsn(), 200n);
            assert.deepEqual(resendFromSavedPosition(restarted), [300n]);
            await assertMatchesPostgres(restarted, client);
            assert.equal(client.refetches, 0, "the client was not told to start over");
            assert.equal(client.handle, handle);
          } finally {
            await restarted.server.stop();
          }
        });
      });
    }
  }
});

describe("the rebuilding mark in the SQLite store", () => {
  it("is removed with the shape, kept when its removal rolls back, and dropped at open when no shape has it", async () => {
    await withDbDir(async (dir) => {
      const dbFile = path.join(dir, "db.sqlite");
      let store = new SqliteShapeLogStore(dbFile);
      const init = (handle: string) =>
        store.initShape({
          handle,
          shapeKey: handle,
          definition: { schema: "public", table: "items", replica: "default" },
          schema: {},
          snapshotLsn: 0n,
          latestOffset: "0_0",
          minValidOffset: "-1",
          createdAtMs: 0,
        });
      init("kept");
      init("deleted");
      for (const handle of ["kept", "deleted", "never-stored"]) {
        assert.equal(store.isShapeRebuilding(handle), false);
        store.setShapeRebuilding(handle, true);
        assert.equal(store.isShapeRebuilding(handle), true);
      }

      assert.throws(
        () =>
          store.transaction(() => {
            store.setShapeRebuilding("kept", false);
            throw new Error("the replay failed");
          }),
        /the replay failed/
      );
      assert.equal(store.isShapeRebuilding("kept"), true);

      store.deleteShape("deleted");
      assert.equal(store.isShapeRebuilding("deleted"), false);

      store.close();
      store = new SqliteShapeLogStore(dbFile);
      try {
        assert.equal(store.isShapeRebuilding("kept"), true);
        assert.equal(store.isShapeRebuilding("never-stored"), false);
        store.setShapeRebuilding("kept", false);
        assert.equal(store.isShapeRebuilding("kept"), false);
      } finally {
        store.close();
      }
    });
  });
});

describe("all queries are dropped while a join's shared table is still loading (issue 297)", () => {
  it("the half-loaded table is not handed to a second join", async () => {
    await withDbDir(async (dir) => {
      const snapshotsAt = { txCount: 0 };
      const provider = snapshotProvider(() => snapshotsAt.txCount);
      const { server } = await startServer(path.join(dir, "db.sqlite"), provider);
      const live = server.liveQueryManager;
      try {
        const first = newClient("live query with a join");
        const second = newClient(SECOND_JOIN.name);
        let secondCaughtUp: Promise<void> | undefined;
        let secondReadsItems: (() => void) | undefined;
        let dropped = false;
        provider.afterRead = async (table) => {
          if (table === "tenants" && !dropped) {
            // The first query's snapshot of `tenants` (stored once, for every query
            // that joins it) has read Postgres. Before its rows are in, all queries
            // are dropped, as after a lost replication slot, and two commits arrive.
            // Nothing holds those commits for the snapshot any more.
            dropped = true;
            live.resetAllQueries();
            live.applyTransaction(TRANSACTIONS[0]!);
            live.applyTransaction(TRANSACTIONS[1]!);
            snapshotsAt.txCount = 2;
          } else if (table === "items" && dropped && !secondCaughtUp) {
            // Before the fix the first query got this far without noticing, and a
            // second query that joins `tenants` starting now was handed the copy
            // that missed those two commits. Hold the first query here until the
            // second has taken whatever copy there is.
            const taken = new Promise<void>((resolve) => (secondReadsItems = resolve));
            secondCaughtUp = catchUp(server.url, second);
            await taken;
          } else if (table === "items") {
            secondReadsItems?.();
          }
        };
        await catchUp(server.url, first);
        // With the fix the first query starts over as soon as its `tenants` read
        // returns, so the second one was never started from inside it.
        await (secondCaughtUp ?? catchUp(server.url, second));

        const check = async (txCount: number) => {
          for (const client of [first, second]) {
            await catchUp(server.url, client);
            assert.deepEqual(
              answerOf(client),
              subscriptionOf(client).expected(tablesAfter(txCount)),
              `${client.name} after ${txCount} transactions`
            );
          }
        };
        await check(2);
        live.applyTransaction(TRANSACTIONS[2]!);
        await check(3);
      } finally {
        await server.stop();
      }
    });
  });

  it("a snapshot provider that cannot describe tables: the table loaded with the first query is not handed over either", async () => {
    // Without `getRelationInfo` the first query reads all its tables before it stores
    // any of them, and the shared table is stored from that read
    // (`populateSharedRightJoinFromLoadedSnapshot`).
    const snapshotsAt = { txCount: 0 };
    const full = snapshotProvider(() => snapshotsAt.txCount);
    const store = new SqliteShapeLogStore(":memory:");
    const sqlOf = (sub: { path: string }) =>
      new URL(sub.path, "http://localhost").searchParams.get("sql")!;
    const firstSub = SUBSCRIPTIONS.find((sub) => sub.name === "live query with a join")!;

    let second: ReturnType<LiveQueryManager["getOrCreateQuery"]> | undefined;
    let secondReadsItems: (() => void) | undefined;
    let dropped = false;
    // The first query waits here between storing its tables and noticing the reset.
    const publication = {
      async addShape() {
        if (second) return;
        const taken = new Promise<void>((resolve) => (secondReadsItems = resolve));
        second = live.getOrCreateQuery({ sql: sqlOf(SECOND_JOIN) });
        second.catch(() => {});
        await taken;
      },
      async removeShape() {},
    } as unknown as PublicationManager;
    const live = new LiveQueryManager({
      store,
      publicationManager: publication,
      snapshotProvider: {
        async queryTableSnapshot(def) {
          const snap = await full.queryTableSnapshot(def);
          if (def.table === "tenants" && !dropped) {
            dropped = true;
            live.resetAllQueries();
            live.applyTransaction(TRANSACTIONS[0]!);
            live.applyTransaction(TRANSACTIONS[1]!);
            snapshotsAt.txCount = 2;
          } else if (def.table === "items") {
            secondReadsItems?.();
          }
          return snap;
        },
      },
    });
    try {
      const first = await live.getOrCreateQuery({ sql: sqlOf(firstSub) });
      assert.ok(second, "the second query was started while the first was waiting");
      const queries = [
        { sub: firstSub, instance: first.instance },
        { sub: SECOND_JOIN, instance: (await second).instance },
      ];
      const check = (txCount: number) => {
        for (const { sub, instance } of queries) {
          const rows = instance
            .getCurrentOrderedRows()
            .map((row: RowData) => sub.cols.map((c) => `${c}=${String(row[c])}`).join("|"))
            .sort();
          assert.deepEqual(
            rows,
            sub.expected(tablesAfter(txCount)),
            `${sub.name} after ${txCount} transactions`
          );
        }
      };
      check(2);
      live.applyTransaction(TRANSACTIONS[2]!);
      check(3);
    } finally {
      live.close();
      store.close();
    }
  });
});
