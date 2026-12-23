/**
 * The operator rows of a live query (`ivm_*` tables) are committed while its snapshot
 * loads, before its shape is stored. A process that dies in between must not leave them
 * on disk for good: the next start deletes what no stored query owns, and nothing else.
 *
 * The crashes are real: `creation-crash-child.ts` kills its own process with SIGKILL.
 */

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { ShapeManager, SqliteShapeLogStore } from "../src/index.ts";
import { HANDLE_COLUMNS, nextHandleSql, SqliteIvmStateStore } from "../src/live/sqlite-ivm-store.ts";
import {
  answerOf,
  catchUp,
  newClient,
  snapshotProvider,
  startServer,
  SUBSCRIPTIONS,
  tablesAfter,
} from "./creation-crash-fixture.ts";

const CHILD = fileURLToPath(new URL("./creation-crash-child.ts", import.meta.url));
const AGGREGATE = SUBSCRIPTIONS.findIndex((s) => s.name === "live query with an aggregate");
const JOIN = SUBSCRIPTIONS.findIndex((s) => s.name === "live query with a join");

async function withDbDir(fn: (dir: string) => Promise<void>): Promise<void> {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "orphaned-state-"));
  try {
    await fn(dir);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

function crashMidSnapshot(dbFile: string, index: number, ivmFile?: string): void {
  const child = spawnSync(
    process.execPath,
    [CHILD, dbFile, "create", String(index), "mid-snapshot", ...(ivmFile ? [ivmFile] : [])],
    { encoding: "utf8", timeout: 60_000 }
  );
  assert.equal(child.signal, "SIGKILL", `${child.stdout}\n${child.stderr}`);
}

/** Bun closes a database only once its statements are collected; until then it stays locked. */
function collectClosed(): void {
  (globalThis as { Bun?: { gc(sync: boolean): void } }).Bun?.gc(true);
}

/** Handles with rows in any operator table, read from the file itself. */
function handlesOnDisk(file: string): string[] {
  const db = new DatabaseSync(file);
  try {
    const handles = new Set<string>();
    for (const [table, column] of HANDLE_COLUMNS) {
      for (const r of db.prepare(`SELECT DISTINCT ${column} AS h FROM ${table}`).all()) {
        handles.add(String(r.h));
      }
    }
    return [...handles].sort();
  } finally {
    db.close();
    collectClosed();
  }
}

describe("operator state left by a crash while a query loads", () => {
  for (const ownFile of [false, true]) {
    it(`is deleted at the next start (${ownFile ? "state in its own file" : "one file"})`, async () => {
      await withDbDir(async (dir) => {
        const dbFile = path.join(dir, "db.sqlite");
        const ivmFile = ownFile ? path.join(dir, "ivm.sqlite") : undefined;
        const stateFile = ivmFile ?? dbFile;
        crashMidSnapshot(dbFile, AGGREGATE, ivmFile);
        assert.equal(handlesOnDisk(stateFile).length, 1, "the crash left rows behind");

        const { server } = await startServer(dbFile, snapshotProvider(() => 0), ivmFile);
        await server.stop();
        assert.deepEqual(handlesOnDisk(stateFile), []);
      });
    });
  }

  it("leaves stored queries and the join table they share as they were", async () => {
    await withDbDir(async (dir) => {
      const dbFile = path.join(dir, "db.sqlite");
      const join = newClient(SUBSCRIPTIONS[JOIN]!.name);
      const first = await startServer(dbFile, snapshotProvider(() => 0));
      await catchUp(first.server.url, join);
      await first.server.stop();
      const kept = handlesOnDisk(dbFile);
      assert.ok(kept.length >= 2, "the query and its shared join");

      crashMidSnapshot(dbFile, AGGREGATE);
      assert.equal(handlesOnDisk(dbFile).length, kept.length + 1);

      const provider = snapshotProvider(() => 2);
      const { server } = await startServer(dbFile, provider);
      try {
        await catchUp(server.url, join);
        assert.equal(join.refetches, 0);
        assert.equal(provider.calls, 0, "restored without a snapshot");
        // The crashed process had applied both commits that arrived during its snapshot.
        assert.deepEqual(answerOf(join), SUBSCRIPTIONS[JOIN]!.expected(tablesAfter(2)));
        // A query created after the start is not taken for a leftover.
        const fresh = newClient(SUBSCRIPTIONS[AGGREGATE]!.name);
        await catchUp(server.url, fresh);
        assert.deepEqual(answerOf(fresh), SUBSCRIPTIONS[AGGREGATE]!.expected(tablesAfter(2)));
      } finally {
        await server.stop();
      }
      assert.equal(handlesOnDisk(dbFile).length, kept.length + 1);
    });
  });

  it("is deleted when an embedded ShapeManager drops a shape whose snapshot never finished", async () => {
    await withDbDir(async (dir) => {
      const dbFile = path.join(dir, "db.sqlite");
      const first = await startServer(dbFile, snapshotProvider(() => 0));
      const where = encodeURIComponent("tenant IN (SELECT name FROM tenants WHERE label = 'A')");
      const res = await fetch(`${first.server.url}/v1/shape?table=items&offset=-1&where=${where}`);
      assert.equal(res.status, 200);
      await res.arrayBuffer();
      await first.server.stop();
      assert.ok(handlesOnDisk(dbFile).length > 0);

      // What a crash between two batches of `completeStreamingInit` leaves.
      const db = new DatabaseSync(dbFile);
      db.exec("UPDATE shapes SET snapshot_end_offset = NULL");
      db.close();
      collectClosed();

      const store = new SqliteShapeLogStore(dbFile);
      const manager = new ShapeManager({ store, snapshotProvider: snapshotProvider(() => 0) });
      assert.deepEqual(store.listHandles(), []);
      await manager.liveQueryManager.ensureRehydrated();
      manager.close();
      store.close();
      assert.deepEqual(handlesOnDisk(dbFile), []);
    });
  });

  it("finds the handles by seeking from one to the next, not by reading every row", () => {
    const db = new DatabaseSync(":memory:");
    const store = new SqliteIvmStateStore({
      db,
      filename: ":memory:",
      withWriteTx: (fn) => fn(),
      runInLazyWriteBatch: (fn) => fn(),
      isInWriteTx: () => false,
    });
    db.exec(`
      WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300)
      INSERT INTO ivm_output_entries (handle, tuple_key, tuple_json, mult)
        SELECT 'h' || (i % 3), 't' || i, '{}', 1 FROM n;
      INSERT INTO ivm_shared_key_subs VALUES ('shared', 'k', 'q');
    `);
    assert.deepEqual([...store.listStoredHandles()].sort(), ["h0", "h1", "h2", "q"]);
    for (const [table, column] of HANDLE_COLUMNS) {
      const plan = db.prepare(`EXPLAIN QUERY PLAN ${nextHandleSql(table, column)}`).all("");
      assert.equal(plan.length, 1, table);
      assert.match(String(plan[0]!.detail), new RegExp(`^SEARCH .*\\(${column}>\\?\\)`), table);
    }
    store.close();
    db.close();
  });
});
