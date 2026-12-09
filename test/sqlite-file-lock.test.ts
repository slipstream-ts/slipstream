import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";

describe("SQLite file ownership", () => {
  it("lets only one store open an on-disk file, and the next one waits for close()", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "electric-ts-lock-"));
    const file = path.join(dir, "shapes.sqlite");
    try {
      const first = new SqliteShapeLogStore(file);
      first.setLastAppliedLsn(42n);

      assert.throws(
        () => new SqliteShapeLogStore(file, { lockTimeoutMs: 100 }),
        /still in use by another electric-ts process/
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
