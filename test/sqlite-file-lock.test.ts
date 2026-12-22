import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";

describe("SQLite file ownership", () => {
  it("releases the file even while a shared caller retains an idle statement", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "slipstream-ts-retained-"));
    const file = path.join(dir, "shapes.sqlite");
    try {
      const retained = [];
      for (let i = 0; i < 3; i++) {
        const store = new SqliteShapeLogStore(file, { lockTimeoutMs: 100 });
        try {
          if (i) assert.equal(store.getLastAppliedLsn(), BigInt(i));
          const { db } = store.getSharedSqliteHandle();
          assert.equal(db.prepare("PRAGMA journal_mode").get()?.journal_mode, "wal");
          if (i === 2) {
            assert.throws(
              () => new SqliteShapeLogStore(file, { lockTimeoutMs: 100 }),
              /still in use/
            );
          }
          const stmt = db.prepare("SELECT count(*) FROM sqlite_schema");
          stmt.all();
          retained.push(stmt);
          store.setLastAppliedLsn(BigInt(i + 1));
        } finally {
          store.close();
        }
      }
      assert.equal(retained.length, 3);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("lets only one store open an on-disk file, and the next one waits for close()", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "slipstream-ts-lock-"));
    const file = path.join(dir, "shapes.sqlite");
    try {
      const first = new SqliteShapeLogStore(file);
      first.setLastAppliedLsn(42n);

      assert.throws(
        () => new SqliteShapeLogStore(file, { lockTimeoutMs: 100 }),
        /still in use by another slipstream-ts process/
      );

      first.close();
      const second = new SqliteShapeLogStore(file, { lockTimeoutMs: 100 });
      assert.equal(second.getLastAppliedLsn(), 42n);
      second.close();
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
