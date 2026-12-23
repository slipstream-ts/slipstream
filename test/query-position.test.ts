/**
 * How far a query is applied must survive a restart. When its state is in the shape log's
 * database, the store's own position says it and nothing is written per query; in a
 * database of its own, each query keeps its position.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { SqliteIvmStateStore } from "../src/live/sqlite-ivm-store.ts";
import {
  answerOf,
  catchUp,
  newClient,
  snapshotProvider,
  startServer,
  subscriptionOf,
  SUBSCRIPTIONS,
  tablesAfter,
  TRANSACTIONS,
} from "./creation-crash-fixture.ts";

describe("the position of queries across a restart", () => {
  for (const ownFile of [false, true]) {
    it(`clients resume without a refetch (${ownFile ? "state in its own file" : "one file"})`, async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "query-position-"));
      const written: string[] = [];
      const update = SqliteIvmStateStore.prototype.updateQueryLastAppliedLsn;
      SqliteIvmStateStore.prototype.updateQueryLastAppliedLsn = function (handle, lsn) {
        written.push(handle);
        update.call(this, handle, lsn);
      };
      const dbFile = path.join(dir, "db.sqlite");
      const ivmFile = ownFile ? path.join(dir, "ivm.sqlite") : undefined;
      const clients = SUBSCRIPTIONS.map((s) => newClient(s.name));
      const provider = snapshotProvider(() => 0);
      try {
        for (let applied = 0; applied <= TRANSACTIONS.length; applied++) {
          const { server, store } = await startServer(dbFile, provider, ivmFile);
          try {
            const live = server.liveQueryManager;
            const snapshots = provider.calls;
            for (const c of clients) {
              await catchUp(server.url, c);
              assert.deepEqual(answerOf(c), subscriptionOf(c).expected(tablesAfter(applied)), c.name);
              assert.equal(c.refetches, 0, c.name);
              if (applied > 0) {
                const inst = live.getByHandle(c.handle!)!;
                assert.equal(inst.getGlobalLastSeenLsn(), TRANSACTIONS[applied - 1]!.lsn, c.name);
              }
            }
            if (applied > 0) assert.equal(provider.calls, snapshots, "no snapshot after a restart");
            const next = TRANSACTIONS[applied];
            if (next) {
              live.applyTransaction(next);
              assert.equal(store.getLastAppliedLsn(), next.lsn);
            }
          } finally {
            await server.stop();
          }
        }
        const perQuery = clients.filter((c) => written.includes(c.handle!));
        if (ownFile) assert.ok(perQuery.length > 0);
        else assert.deepEqual(perQuery, [], "no write per query and commit");
      } finally {
        SqliteIvmStateStore.prototype.updateQueryLastAppliedLsn = update;
        fs.rmSync(dir, { recursive: true, force: true });
      }
    });
  }
});
