/**
 * A committed WAL transaction is stored for shapes, live queries and the saved
 * replication position in one store transaction (`applyWalCommit`, issue #95).
 *
 * Part 1 kills a real process at chosen points while it stores a transaction, then
 * restarts on the same SQLite file and replays what Postgres would resend (everything
 * after the saved position). Clients that kept their handle and offset from before
 * the crash must end up with exactly Postgres' answer, without starting over.
 *
 * Part 2 covers failures that are not crashes: the live query pass failing as a
 * whole, and the store transaction failing to commit.
 */

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import {
  applyWalCommit,
  LiveQueryInstance,
  type CommittedTransaction,
  type RunningElectricServer,
  type SqliteShapeLogStore,
} from "../src/index.ts";
import {
  answerOf,
  auditRel,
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
} from "./wal-commit-fixture.ts";

const CHILD = fileURLToPath(new URL("./wal-commit-crash-child.ts", import.meta.url));

async function withDbFile(fn: (dbFile: string) => Promise<void>): Promise<void> {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "electric-ts-wal-commit-"));
  try {
    await fn(path.join(dir, "shapes.sqlite"));
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

/** What Postgres does after a reconnect: send every transaction after the saved position. */
async function resendFromSavedPosition(server: RunningElectricServer): Promise<bigint[]> {
  const from = server.store.getLastAppliedLsn();
  const resent: bigint[] = [];
  for (const tx of TRANSACTIONS) {
    if (tx.lsn <= from) continue;
    await applyWalCommit(server.shapeManager, server.liveQueryManager, tx);
    resent.push(tx.lsn);
  }
  return resent;
}

async function assertAnswersMatchPostgres(
  server: RunningElectricServer,
  clients: ClientState[],
  txCount: number
): Promise<void> {
  const tables = tablesAfter(txCount);
  for (const client of clients) {
    await catchUp(server.url, client);
    assert.deepEqual(answerOf(client), subscriptionOf(client).expected(tables), client.name);
  }
}

describe("a crash while a WAL commit is being stored", () => {
  const points: Array<{ point: string; savedAfterCrash: bigint; what: string }> = [
    { point: "before-live", savedAfterCrash: 100n, what: "after the shape writes, before the live queries" },
    { point: "mid-live", savedAfterCrash: 100n, what: "between two live queries" },
    { point: "after-live", savedAfterCrash: 100n, what: "after all writes, before the store commits" },
    { point: "committed", savedAfterCrash: 200n, what: "right after the store committed" },
  ];

  for (const { point, savedAfterCrash, what } of points) {
    it(`${what}: every shape and live query gets the commit exactly once`, async () => {
      await withDbFile(async (dbFile) => {
        const child = spawnSync(process.execPath, [CHILD, dbFile, point], {
          encoding: "utf8",
          timeout: 60_000,
        });
        assert.equal(child.signal, "SIGKILL", `child output: ${child.stdout}\n${child.stderr}`);
        const clients = JSON.parse(child.stdout.trim().split("\n").pop()!) as ClientState[];
        assert.equal(clients.length, SUBSCRIPTIONS.length);

        // The restarted server must work from what is stored, not from a new snapshot
        // (which would hide a lost or doubled transaction).
        const provider = snapshotProvider(() => {
          throw new Error("no snapshot may be taken after the restart");
        });
        const { server } = await startServer(dbFile, provider);
        try {
          // The shapes, the live queries and the position are all before the commit or
          // all after it, so Postgres resends it to all of them or to none.
          assert.equal(server.store.getLastAppliedLsn(), savedAfterCrash);
          const resent = await resendFromSavedPosition(server);
          assert.deepEqual(resent, savedAfterCrash === 100n ? [200n, 300n] : [300n]);

          await assertAnswersMatchPostgres(server, clients, TRANSACTIONS.length);
          assert.deepEqual(
            clients.map((c) => c.refetches),
            clients.map(() => 0),
            "no client had to start over"
          );
          assert.equal(provider.calls, 0);

          // A client that starts now sees the same answers.
          const fresh = SUBSCRIPTIONS.map((s) => newClient(s.name));
          await assertAnswersMatchPostgres(server, fresh, TRANSACTIONS.length);
          assert.deepEqual(
            fresh.map((c) => c.handle),
            clients.map((c) => c.handle),
            "the stored shapes and queries are the ones that kept running"
          );
        } finally {
          await server.stop();
        }
      });
    });
  }
});

describe("a crash while a WAL commit is being stored, with live query state in its own file (ivmSqlitePath)", () => {
  // Two SQLite files cannot commit together. The state file commits first and
  // records the commit's LSN; a restart that finds it ahead of the saved position
  // rebuilds the live queries from snapshots (same handles) instead of applying
  // the resent commit to state that already has it.
  const points: Array<{ point: string; savedAfterCrash: bigint; rebuilt: boolean; what: string }> = [
    { point: "before-live", savedAfterCrash: 100n, rebuilt: false, what: "before the live queries" },
    { point: "mid-live", savedAfterCrash: 100n, rebuilt: false, what: "between two live queries" },
    { point: "after-live", savedAfterCrash: 100n, rebuilt: true, what: "after the state file committed, before the shape store" },
    { point: "committed", savedAfterCrash: 200n, rebuilt: false, what: "after both committed" },
  ];

  for (const { point, savedAfterCrash, rebuilt, what } of points) {
    it(`${what}: every answer still matches Postgres and no client starts over`, async () => {
      await withDbFile(async (dbFile) => {
        const ivmFile = `${dbFile}.ivm`;
        const child = spawnSync(process.execPath, [CHILD, dbFile, point, ivmFile], {
          encoding: "utf8",
          timeout: 60_000,
        });
        assert.equal(child.signal, "SIGKILL", `child output: ${child.stdout}\n${child.stderr}`);
        const clients = JSON.parse(child.stdout.trim().split("\n").pop()!) as ClientState[];

        // Postgres has all three transactions by now, so a snapshot has them too.
        const provider = snapshotProvider(() => TRANSACTIONS.length);
        const { server } = await startServer(dbFile, provider, ivmFile);
        try {
          assert.equal(server.store.getLastAppliedLsn(), savedAfterCrash);
          await resendFromSavedPosition(server);
          await assertAnswersMatchPostgres(server, clients, TRANSACTIONS.length);
          assert.deepEqual(clients.map((c) => c.refetches), clients.map(() => 0));
          assert.equal(provider.calls > 0, rebuilt, `${provider.calls} snapshots after the restart`);
        } finally {
          await server.stop();
        }
      });
    });
  }
});

describe("a crash while a live query is being created", () => {
  // A commit that arrives while a query takes its first snapshot is buffered in
  // memory and applied once the snapshot is stored. By then it is behind the saved
  // position, so a crash between "snapshot stored" and "buffer applied" must not
  // leave a stored query that looks complete: Postgres will not send it again.
  for (const [index, sub] of SUBSCRIPTIONS.entries()) {
    if (!sub.name.startsWith("live query")) continue;
    it(`${sub.name}: a commit buffered during its snapshot is not lost`, async () => {
      await withDbFile(async (dbFile) => {
        const child = spawnSync(process.execPath, [CHILD, dbFile, `creating:${index}`], {
          encoding: "utf8",
          timeout: 60_000,
        });
        assert.equal(child.signal, "SIGKILL", `child output: ${child.stdout}\n${child.stderr}`);

        const { server } = await startServer(dbFile, snapshotProvider(() => TRANSACTIONS.length));
        try {
          // The buffered commit was stored for the shapes and is not resent.
          assert.equal(server.store.getLastAppliedLsn(), 100n);
          assert.deepEqual(await resendFromSavedPosition(server), [200n, 300n]);
          await assertAnswersMatchPostgres(server, [newClient(sub.name)], TRANSACTIONS.length);
        } finally {
          await server.stop();
        }
      });
    });
  }
});

describe("a WAL commit that fails without a crash", () => {
  async function bootWithSyncedClients(dbFile: string, snapshotsAt: { txCount: number }) {
    const provider = snapshotProvider(() => snapshotsAt.txCount);
    const { server, store } = await startServer(dbFile, provider);
    const clients = SUBSCRIPTIONS.map((s) => newClient(s.name));
    for (const client of clients) await catchUp(server.url, client);
    await applyWalCommit(server.shapeManager, server.liveQueryManager, TRANSACTIONS[0]!);
    await assertAnswersMatchPostgres(server, clients, 1);
    return { server, store, clients, provider };
  }

  /** Makes the store transaction around the next WAL commit roll back, as a failed COMMIT does. */
  function failNextStoreCommit(store: SqliteShapeLogStore, message: string): void {
    const original = store.transaction.bind(store);
    let depth = 0;
    store.transaction = <T>(fn: () => T): T => {
      const outermost = depth === 0;
      depth++;
      try {
        return original(() => {
          const result = fn();
          if (outermost) {
            store.transaction = original;
            throw new Error(message);
          }
          return result;
        });
      } finally {
        depth--;
      }
    };
  }

  const live = (clients: ClientState[]) => clients.filter((c) => c.name.startsWith("live query"));
  const shapes = (clients: ClientState[]) => clients.filter((c) => !c.name.startsWith("live query"));

  it("the live query pass fails: shapes and position commit, live queries start over with the right answer", async () => {
    await withDbFile(async (dbFile) => {
      const snapshotsAt = { txCount: 0 };
      const { server, store, clients } = await bootWithSyncedClients(dbFile, snapshotsAt);
      try {
        // Every query applies the transaction in memory and in storage, then the pass
        // fails (as an I/O error on a later write would make it).
        const ivm = server.liveQueryManager.getIvmStore();
        const runInLazyBatch = ivm.runInLazyBatch.bind(ivm);
        ivm.runInLazyBatch = <T>(fn: () => T): T =>
          runInLazyBatch(() => {
            fn();
            ivm.runInLazyBatch = runInLazyBatch;
            throw new Error("disk I/O error");
          });

        await applyWalCommit(server.shapeManager, server.liveQueryManager, TRANSACTIONS[1]!);

        // Shapes and the position are stored: Postgres will not send it again.
        assert.equal(store.getLastAppliedLsn(), 200n);
        snapshotsAt.txCount = 2;
        await assertAnswersMatchPostgres(server, clients, 2);
        assert.deepEqual(shapes(clients).map((c) => c.refetches), [0]);
        // The live queries could not be trusted any more: each client started over
        // once and holds the right answer, not one without the transaction.
        assert.deepEqual(live(clients).map((c) => c.refetches), [1, 1, 1]);

        await applyWalCommit(server.shapeManager, server.liveQueryManager, TRANSACTIONS[2]!);
        await assertAnswersMatchPostgres(server, clients, 3);
        assert.deepEqual(live(clients).map((c) => c.refetches), [1, 1, 1]);
      } finally {
        await server.stop();
      }
    });
  });

  it("the live query pass fails and then the store commit fails too: the dropped queries do not come back", async () => {
    await withDbFile(async (dbFile) => {
      const snapshotsAt = { txCount: 1 };
      const { server, store } = await bootWithSyncedClients(dbFile, snapshotsAt);
      try {
        const ivm = server.liveQueryManager.getIvmStore();
        const runInLazyBatch = ivm.runInLazyBatch.bind(ivm);
        ivm.runInLazyBatch = <T>(fn: () => T): T =>
          runInLazyBatch(() => {
            fn();
            ivm.runInLazyBatch = runInLazyBatch;
            throw new Error("disk I/O error");
          });
        // The live queries are dropped inside the store transaction, and then that
        // transaction rolls back: storage has every query again, as of before the
        // commit, while memory has none.
        failNextStoreCommit(store, "database or disk is full");
        assert.throws(
          () => applyWalCommit(server.shapeManager, server.liveQueryManager, TRANSACTIONS[1]!),
          /database or disk is full/
        );
        assert.equal(store.getLastAppliedLsn(), 100n);

        // Nothing in memory would apply the resent commits to those stored queries,
        // so they must be gone from storage before the position moves past them.
        assert.deepEqual(await resendFromSavedPosition(server), [200n, 300n]);
      } finally {
        await server.stop();
      }

      // A restart must not find them and serve them as they were.
      const restarted = await startServer(dbFile, snapshotProvider(() => TRANSACTIONS.length));
      try {
        const fresh = SUBSCRIPTIONS.map((s) => newClient(s.name));
        await assertAnswersMatchPostgres(restarted.server, fresh, TRANSACTIONS.length);
      } finally {
        await restarted.server.stop();
      }
    });
  });

  it("one live query fails and then the store commit fails too: the dropped query does not come back", async () => {
    await withDbFile(async (dbFile) => {
      const filter = SUBSCRIPTIONS.find((s) => s.name === "live query with a filter")!;
      const { server, store } = await startServer(dbFile, snapshotProvider(() => 0));
      try {
        // The only live query, so once it is dropped nothing in memory reads `items`.
        await catchUp(server.url, newClient(filter.name));
        await applyWalCommit(server.shapeManager, server.liveQueryManager, TRANSACTIONS[0]!);

        const applyTransaction = LiveQueryInstance.prototype.applyTransaction;
        LiveQueryInstance.prototype.applyTransaction = function () {
          LiveQueryInstance.prototype.applyTransaction = applyTransaction;
          throw new Error("this query cannot apply the commit");
        };
        // The query is dropped inside the store transaction (its stored state is
        // deleted there), and then that transaction rolls back.
        failNextStoreCommit(store, "database or disk is full");
        try {
          assert.throws(
            () => applyWalCommit(server.shapeManager, server.liveQueryManager, TRANSACTIONS[1]!),
            /database or disk is full/
          );
        } finally {
          LiveQueryInstance.prototype.applyTransaction = applyTransaction;
        }
        assert.equal(store.getLastAppliedLsn(), 100n);
        assert.deepEqual(await resendFromSavedPosition(server), [200n, 300n]);
      } finally {
        await server.stop();
      }

      const restarted = await startServer(dbFile, snapshotProvider(() => TRANSACTIONS.length));
      try {
        await assertAnswersMatchPostgres(restarted.server, [newClient(filter.name)], TRANSACTIONS.length);
      } finally {
        await restarted.server.stop();
      }
    });
  });

  it("the store commit fails: nothing is stored, Postgres resends, and no query applies the commit twice", async () => {
    await withDbFile(async (dbFile) => {
      const snapshotsAt = { txCount: 1 };
      const { server, store, clients } = await bootWithSyncedClients(dbFile, snapshotsAt);
      try {
        failNextStoreCommit(store, "database or disk is full");
        assert.throws(
          () => applyWalCommit(server.shapeManager, server.liveQueryManager, TRANSACTIONS[1]!),
          /database or disk is full/
        );
        // Not stored, so the replication stream ends and Postgres sends it again.
        assert.equal(store.getLastAppliedLsn(), 100n);

        // The shape and the queries that already had the commit in memory were
        // dropped. Clients that ask before the resend start over from a snapshot,
        // and Postgres has the commit, so the snapshot has it too.
        snapshotsAt.txCount = 2;
        await assertAnswersMatchPostgres(server, clients, 2);
        assert.deepEqual(clients.map((c) => c.refetches), [1, 1, 1, 1]);

        // The resent commit must not be applied on top of those snapshots.

        const resent = await resendFromSavedPosition(server);
        assert.deepEqual(resent, [200n, 300n]);
        await assertAnswersMatchPostgres(server, clients, 3);
        assert.deepEqual(clients.map((c) => c.refetches), [1, 1, 1, 1]);
      } finally {
        await server.stop();
      }
    });
  });

  it("the store commit fails for a transaction no live query reads: live queries are kept", async () => {
    await withDbFile(async (dbFile) => {
      const { server, store, clients } = await bootWithSyncedClients(dbFile, { txCount: 1 });
      try {
        const unrelated: CommittedTransaction = {
          xid: 601,
          lsn: 150n,
          commitTimestampUs: 9n,
          changes: [{ kind: "insert", relation: auditRel, newRow: { id: "1" } }],
        };
        failNextStoreCommit(store, "database or disk is full");
        assert.throws(
          () => applyWalCommit(server.shapeManager, server.liveQueryManager, unrelated),
          /database or disk is full/
        );
        assert.equal(store.getLastAppliedLsn(), 100n);
        await applyWalCommit(server.shapeManager, server.liveQueryManager, unrelated);
        assert.equal(store.getLastAppliedLsn(), 150n);

        await resendFromSavedPosition(server);
        await assertAnswersMatchPostgres(server, clients, 3);
        assert.deepEqual(clients.map((c) => c.refetches), [0, 0, 0, 0]);
      } finally {
        await server.stop();
      }
    });
  });

  it("live queries are dropped while a join's shared table is still loading: the half-loaded table is not kept", async () => {
    await withDbFile(async (dbFile) => {
      const snapshotsAt = { txCount: 0 };
      const provider = snapshotProvider(() => snapshotsAt.txCount);
      const { server } = await startServer(dbFile, provider);
      try {
        const first = newClient("live query with a join");
        const second = newClient(SECOND_JOIN.name);
        let secondCaughtUp: Promise<void> | undefined;
        let secondReadsItems: (() => void) | undefined;
        let dropped = false;
        provider.afterRead = async (table) => {
          if (table === "tenants" && !dropped) {
            // The first query's snapshot of `tenants` (stored once, for every query
            // that joins it) has read Postgres. Before its rows are in, the live
            // queries are dropped, as after a failed commit, and two commits
            // arrive. Nothing holds those commits for the snapshot any more.
            dropped = true;
            server.liveQueryManager.resetAllQueries();
            await applyWalCommit(server.shapeManager, server.liveQueryManager, TRANSACTIONS[0]!);
            await applyWalCommit(server.shapeManager, server.liveQueryManager, TRANSACTIONS[1]!);
            snapshotsAt.txCount = 2;
          } else if (table === "items" && dropped && !secondCaughtUp) {
            // The first query is still loading its own table and has not noticed
            // yet. A second query that joins `tenants` starts now, and must not be
            // handed the copy that missed those two commits. Hold the first query
            // here until the second has taken whatever copy there is.
            const taken = new Promise<void>((resolve) => (secondReadsItems = resolve));
            secondCaughtUp = catchUp(server.url, second);
            await taken;
          } else if (table === "items") {
            secondReadsItems?.();
          }
        };
        await catchUp(server.url, first);
        await secondCaughtUp;
        await assertAnswersMatchPostgres(server, [first, second], 2);
        await applyWalCommit(server.shapeManager, server.liveQueryManager, TRANSACTIONS[2]!);
        await assertAnswersMatchPostgres(server, [first, second], 3);
      } finally {
        await server.stop();
      }
    });
  });

  it("dropping the live queries cannot be stored either: the position does not move until it can", async () => {
    await withDbFile(async (dbFile) => {
      const snapshotsAt = { txCount: 1 };
      const { server, store, clients } = await bootWithSyncedClients(dbFile, snapshotsAt);
      try {
        const ivm = server.liveQueryManager.getIvmStore();
        const runInLazyBatch = ivm.runInLazyBatch.bind(ivm);
        ivm.runInLazyBatch = <T>(fn: () => T): T =>
          runInLazyBatch(() => {
            fn();
            ivm.runInLazyBatch = runInLazyBatch;
            throw new Error("disk I/O error");
          });
        // ... and the reset that follows cannot delete the stored queries.
        const clearAll = ivm.clearAll.bind(ivm);
        ivm.clearAll = () => {
          ivm.clearAll = clearAll;
          throw new Error("disk I/O error on delete");
        };

        assert.throws(
          () => applyWalCommit(server.shapeManager, server.liveQueryManager, TRANSACTIONS[1]!),
          /disk I\/O error on delete/
        );
        // Had the position moved, a restart would bring the stored queries back
        // without this transaction.
        assert.equal(store.getLastAppliedLsn(), 100n);

        // Storage works again: the resent commit first finishes the reset, in the
        // same store transaction, then everything is applied once.
        const resent = await resendFromSavedPosition(server);
        assert.deepEqual(resent, [200n, 300n]);
        snapshotsAt.txCount = 3;
        await assertAnswersMatchPostgres(server, clients, 3);
        await server.stop();

        // After a restart nothing stale comes back.
        const restarted = await startServer(dbFile, snapshotProvider(() => 3));
        try {
          const fresh = SUBSCRIPTIONS.map((s) => newClient(s.name));
          await assertAnswersMatchPostgres(restarted.server, fresh, 3);
          await assertAnswersMatchPostgres(restarted.server, clients, 3);
        } finally {
          await restarted.server.stop();
        }
      } catch (err) {
        await server.stop().catch(() => {});
        throw err;
      }
    });
  });
});
