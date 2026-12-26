/** The number of log entries comes from the shape's row, not from counting its log. */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import type { StatementSync } from "node:sqlite";
import { describe, it } from "node:test";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { StoredLogEntry } from "../src/storage/interface.ts";

const entry = (tx: number, operation: "insert" | "update"): StoredLogEntry => {
  const key = '"public"."items"/"1"';
  const offset = `${tx}_0` as const;
  return {
    txOffset: BigInt(tx),
    opOffset: 0,
    offset,
    key,
    operation,
    message: { key, value: { id: "1", n: String(tx) }, headers: { operation }, offset },
  } as StoredLogEntry;
};

function withStore(fn: (reopen: () => SqliteShapeLogStore) => void): void {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "entry-count-"));
  let store: SqliteShapeLogStore | null = null;
  try {
    fn(() => {
      store?.close();
      return (store = new SqliteShapeLogStore(path.join(dir, "db.sqlite")));
    });
  } finally {
    store!.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

function fill(store: SqliteShapeLogStore): void {
  store.initShape({
    handle: "h",
    shapeKey: "h",
    definition: { schema: "public", table: "items", replica: "default" },
    schema: {},
    snapshotLsn: 0n,
    snapshotEndOffset: "0_0",
    latestOffset: "0_0",
    minValidOffset: "-1",
    createdAtMs: 1,
  });
  for (let tx = 1; tx <= 5; tx++) {
    store.appendBatch("h", [entry(tx, tx === 1 ? "insert" : "update")], [], `${tx}_0`);
  }
}

/** Counts how often the whole log of a shape is counted. */
function spyOnCounts(store: SqliteShapeLogStore): () => number {
  const { stmts } = store as unknown as { stmts: { countEntries: Pick<StatementSync, "get"> } };
  const real = stmts.countEntries;
  let calls = 0;
  stmts.countEntries = {
    get: (...args: Parameters<StatementSync["get"]>) => (calls++, real.get(...args)),
  } as Pick<StatementSync, "get">;
  return () => calls;
}

describe("log entry count after a restart", () => {
  it("is read from the shape, and stays right through appends and compaction", () => {
    withStore((reopen) => {
      fill(reopen());
      let store = reopen();
      let counted = spyOnCounts(store);
      assert.equal(store.getEntryCount("h"), 5);
      store.appendBatch("h", [entry(6, "update")], [], "6_0");
      assert.equal(store.getEntryCount("h"), 6);
      assert.equal(counted(), 0);
      const { remainingEntries } = store.compact("h", { keepTailCount: 2 });

      store = reopen();
      counted = spyOnCounts(store);
      assert.equal(store.getEntryCount("h"), remainingEntries);
      assert.equal(counted(), 0);
      const { db } = store.getSharedSqliteHandle();
      assert.equal(db.prepare("SELECT COUNT(*) AS n FROM shape_log").get()!.n, remainingEntries);
    });
  });

  it("is counted for a shape stored before the count was kept", () => {
    withStore((reopen) => {
      const first = reopen();
      fill(first);
      first.getSharedSqliteHandle().db.exec("UPDATE shapes SET log_count = NULL");
      assert.equal(reopen().getEntryCount("h"), 5);
    });
  });

  // Left by a version from before the count was kept, which wrote here after a downgrade.
  for (const wrong of [0, 3, 6, 50]) {
    it(`that is wrong (${wrong} for 5) does not change what compaction folds, and is corrected`, () => {
      withStore((reopen) => {
        const first = reopen();
        fill(first);
        first.getSharedSqliteHandle().db.exec(`UPDATE shapes SET log_count = ${wrong}`);
        const store = reopen();
        const { remainingEntries } = store.compact("h", { keepTailCount: 2 });
        assert.equal(remainingEntries, 4, "the insert, one merged update and the two newest");
        const { db } = store.getSharedSqliteHandle();
        assert.equal(db.prepare("SELECT COUNT(*) AS n FROM shape_log").get()!.n, 4);
        assert.equal(store.getShapeStats("h").logEntries, 4);
        assert.equal(reopen().getEntryCount("h"), 4);
      });
    });
  }
});
