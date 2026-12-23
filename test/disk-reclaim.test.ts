/** Space that deleted rows and large transactions took goes back to the filesystem. */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { describe, it } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { SqliteIvmStateStore } from "../src/live/sqlite-ivm-store.ts";
import { IdleVacuum } from "../src/storage/idle-vacuum.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";

const MB = 1024 * 1024;

async function withFile(fn: (file: string) => Promise<void>): Promise<void> {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "disk-reclaim-"));
  try {
    await fn(path.join(dir, "db.sqlite"));
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

const pragma = (db: DatabaseSync, name: string): number =>
  Number((db.prepare(`PRAGMA ${name}`).get() as Record<string, number>)[name]);

function addShape(store: SqliteShapeLogStore, handle: string, megabytes: number): void {
  store.initShape({
    handle,
    shapeKey: handle,
    definition: { schema: "public", table: "items", replica: "default" },
    schema: {},
    snapshotLsn: 1n,
    snapshotEndOffset: "0_inf",
    latestOffset: "0_inf",
    minValidOffset: "-1",
    createdAtMs: 1,
  });
  const text = "x".repeat(1000);
  store.appendBatch(
    handle,
    [],
    Array.from({ length: megabytes * 1000 }, (_, i) => ({
      kind: "upsert" as const,
      key: `k${i}`,
      row: { id: String(i), text },
    })),
    "0_inf"
  );
}

/** Pages in use or free, and what the file holds once the WAL is copied into it. */
function fileBytes(db: DatabaseSync, file: string): number {
  db.exec("PRAGMA wal_checkpoint(TRUNCATE)");
  return fs.statSync(file).size;
}

const timer = (v: unknown) => (v as { timer: unknown }).timer;

async function settle(done: () => boolean): Promise<void> {
  for (let i = 0; i < 200 && !done(); i++) await delay(50);
}

describe("disk space of deleted rows", () => {
  it("goes back to the filesystem in the background, down to a reserve", { timeout: 60_000 }, async () => {
    await withFile(async (file) => {
      const store = new SqliteShapeLogStore(file);
      const { db } = store.getSharedSqliteHandle();
      try {
        addShape(store, "gone", 60);
        addShape(store, "kept", 2);
        const before = fileBytes(db, file);
        assert.ok(before > 60 * MB);

        store.deleteShape("gone");
        await settle(() => fs.statSync(file).size < 14 * MB);
        const after = fs.statSync(file).size;
        assert.ok(after < 14 * MB, `${before} -> ${after}`);
        await delay(200);
        const reserve = pragma(db, "freelist_count") * 4096;
        assert.ok(reserve > 6 * MB, `keeps some for the next writes: ${reserve}`);
        assert.equal(store.getAllRowStates("kept").size, 2000);
        assert.deepEqual({ ...db.prepare("PRAGMA integrity_check").get() }, { integrity_check: "ok" });
      } finally {
        store.close();
      }
    });
  });

  it("left from before a restart, or in a separate live query database, goes back too", { timeout: 60_000 }, async () => {
    await withFile(async (file) => {
      const first = new SqliteShapeLogStore(file);
      addShape(first, "gone", 40);
      first.deleteShape("gone");
      first.close();
      assert.ok(fs.statSync(file).size > 40 * MB);
      const store = new SqliteShapeLogStore(file);
      const ivmFile = `${file}-ivm`;
      const ivm = new SqliteIvmStateStore(ivmFile);
      ivm.runInTransaction(() => {
        for (let i = 0; i < 40_000; i++) {
          ivm.putPkBaseRow("q", "public.items", String(i), { id: i, text: "x".repeat(1000) });
        }
      });
      const ivmDb = (ivm as unknown as { db: DatabaseSync }).db;
      try {
        const before = fileBytes(ivmDb, ivmFile);
        assert.ok(before > 40 * MB);
        ivm.deleteQueryAll("q");
        const { db } = store.getSharedSqliteHandle();
        await settle(
          () => pragma(db, "freelist_count") <= 2048 && pragma(ivmDb, "freelist_count") <= 2048
        );
        assert.ok(fileBytes(db, file) < 12 * MB);
        assert.ok(fileBytes(ivmDb, ivmFile) < 12 * MB);
      } finally {
        ivm.close();
        store.close();
      }
    });
  });

  it("never needs much room for it, and keeps what it freed when the disk is full", { timeout: 60_000 }, async () => {
    await withFile(async (file) => {
      const store = new SqliteShapeLogStore(file);
      const { db } = store.getSharedSqliteHandle();
      const wal = () => fs.statSync(`${file}-wal`).size;
      const vacuum = (store as unknown as { vacuum: { slice(): boolean } }).vacuum;
      const slice = vacuum.slice.bind(vacuum);
      try {
        addShape(store, "gone", 60);
        store.deleteShape("gone");
        const before = fileBytes(db, file);
        assert.equal(wal(), 0);
        let slices = 0;
        let most = 0;
        vacuum.slice = () => {
          // One more than the last checkpoint covers.
          if (slices === 9) throw new Error("database or disk is full");
          slices++;
          const more = slice();
          most = Math.max(most, wal());
          return more;
        };
        await settle(() => slices === 9);
        await delay(100);
        assert.ok(most < 8 * MB, `the WAL took ${most}`);
        assert.ok(fs.statSync(file).size <= before - 9 * MB, "all nine slices left the file");
        const free = pragma(db, "freelist_count");
        await delay(300);
        assert.equal(timer(vacuum), null, "gives up while there is no room");
        vacuum.slice = slice;
        store.deleteShape("none");
        await settle(() => pragma(db, "freelist_count") < free);
        assert.ok(pragma(db, "freelist_count") < free, "goes on after the next deletion");
      } finally {
        store.close();
      }
    });
  });

  it("goes on by itself when the first slices make the room for the rest", { timeout: 60_000 }, async () => {
    await withFile(async (file) => {
      const store = new SqliteShapeLogStore(file);
      const { db } = store.getSharedSqliteHandle();
      const vacuum = (store as unknown as { vacuum: { slice(): boolean } }).vacuum;
      const slice = vacuum.slice.bind(vacuum);
      try {
        addShape(store, "gone", 40);
        store.deleteShape("gone");
        let calls = 0;
        // Room for two slices after each checkpoint, and none for the first.
        vacuum.slice = () => {
          if (calls++ % 3 === 0) throw new Error("database or disk is full");
          return slice();
        };
        await settle(() => pragma(db, "freelist_count") <= 2048);
        assert.ok(pragma(db, "freelist_count") <= 2048);
      } finally {
        store.close();
      }
    });
  });

  it("does not grow the WAL while another connection reads an older state", { timeout: 60_000 }, async () => {
    await withFile(async (file) => {
      const ivm = new SqliteIvmStateStore(file);
      const { db } = ivm as unknown as { db: DatabaseSync };
      const reader = new DatabaseSync(file);
      try {
        ivm.runInTransaction(() => {
          for (let i = 0; i < 40_000; i++) {
            ivm.putPkBaseRow("q", "public.items", String(i), { id: i, text: "x".repeat(1000) });
          }
        });
        db.exec("PRAGMA wal_checkpoint(TRUNCATE)");
        reader.exec("BEGIN");
        reader.prepare("SELECT count(*) FROM ivm_base_rows").get();
        ivm.deleteQueryAll("q");
        const deleted = pragma(db, "freelist_count");
        await settle(() => pragma(db, "freelist_count") < deleted);
        await delay(1_500);
        const freed = (deleted - pragma(db, "freelist_count")) * 4096;
        assert.ok(freed > 0 && freed <= 4 * MB, `stops after four slices: ${freed}`);
      } finally {
        reader.close();
        ivm.close();
      }
    });
  });

  it("waits while a transaction is open, stops on close, and leaves small amounts alone", { timeout: 60_000 }, async () => {
    await withFile(async (file) => {
      const db = new DatabaseSync(file);
      db.exec("PRAGMA auto_vacuum = INCREMENTAL; PRAGMA journal_mode = WAL; CREATE TABLE t (x)");
      const fill = (n: number) =>
        db.exec(
          `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ${n * 1024})
           INSERT INTO t SELECT zeroblob(1000) FROM n; DELETE FROM t`
        );
      const free = () => pragma(db, "freelist_count");

      fill(10);
      const small = free();
      const vacuum = new IdleVacuum(db);
      await delay(1_200);
      assert.equal(free(), small, "under the threshold");
      assert.equal(timer(vacuum), null, "no timer while there is nothing to free");

      fill(40);
      const large = free();
      db.exec("BEGIN");
      vacuum.schedule();
      await delay(1_200);
      assert.equal(free(), large, "a transaction is open");
      db.exec("COMMIT");
      await settle(() => free() < large);
      assert.ok(free() < large);
      vacuum.close();
      const stopped = free();
      vacuum.schedule();
      await delay(1_200);
      assert.equal(free(), stopped, "closed");
      db.close();
    });
  });

  it("of the WAL goes back after a large transaction, in both databases", { timeout: 60_000 }, async () => {
    await withFile(async (file) => {
      const store = new SqliteShapeLogStore(file);
      const ivm = new SqliteIvmStateStore(`${file}-ivm`);
      try {
        const write = (rows: number) =>
          ivm.runInTransaction(() => {
            for (let i = 0; i < rows; i++) {
              ivm.putPkBaseRow("q", "public.items", String(i), { id: i, text: "x".repeat(1000) });
            }
          });
        addShape(store, "large", 40);
        write(40_000);
        assert.ok(fs.statSync(`${file}-wal`).size > 40 * MB);
        assert.ok(fs.statSync(`${file}-ivm-wal`).size > 40 * MB);
        // The next commits after the checkpoint start the WAL again, and cut it.
        for (let i = 0; i < 3; i++) {
          store.setLastAppliedLsn(BigInt(100 + i));
          write(1);
        }
        assert.ok(fs.statSync(`${file}-wal`).size <= 16 * MB);
        assert.ok(fs.statSync(`${file}-ivm-wal`).size <= 16 * MB);
      } finally {
        ivm.close();
        store.close();
      }
    });
  });
});
