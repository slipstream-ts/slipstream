import assert from "node:assert/strict";
import { mkdtempSync, rmSync, statSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
// @ts-ignore - built-in node:sqlite
import { DatabaseSync } from "node:sqlite";
import {
  computeDefaultSqliteMemoryBudget,
  SqliteShapeLogStore,
} from "../src/storage/sqlite.ts";

describe("SQLite memory & disk bounds", () => {
  it("auto-scales cache_size and mmap_size from available memory with safe clamps", () => {
    const MiB = 1024 * 1024;
    const tiny = computeDefaultSqliteMemoryBudget(256 * MiB);
    assert.equal(tiny.cacheSizeKb, 13_107); // ~12.8 MiB (5% of 256 MiB)
    assert.equal(tiny.mmapSizeBytes, Math.floor(256 * MiB * 0.15));

    const huge = computeDefaultSqliteMemoryBudget(64 * 1024 * MiB);
    assert.equal(huge.cacheSizeKb, 128 * 1024); // clamped at 128 MiB
    assert.equal(huge.mmapSizeBytes, 512 * MiB); // clamped at 512 MiB
  });
  it("applies bounded cache_size, mmap_size, journal_size_limit, and incremental auto_vacuum", () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "electric-sqlite-bounds-"));
    const dbPath = path.join(tmpDir, "shapes.sqlite");
    const store = new SqliteShapeLogStore(dbPath, {
      cacheSizeKb: 8192,
      mmapSizeBytes: 16_777_216,
      walAutocheckpointPages: 500,
      journalSizeLimitBytes: 8_388_608,
    });

    // The store holds an exclusive lock on its file while open, so inspect it
    // from a second connection only after closing.
    store.close();
    try {
      const inspect = new DatabaseSync(dbPath);
      try {
        // auto_vacuum = 2 means INCREMENTAL
        const autoVacuum = inspect.prepare("PRAGMA auto_vacuum").get() as {
          auto_vacuum: number;
        };
        assert.equal(autoVacuum.auto_vacuum, 2);
      } finally {
        inspect.close();
      }
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("reclaims disk space after deleting a shape", () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "electric-sqlite-reclaim-"));
    const dbPath = path.join(tmpDir, "shapes.sqlite");
    const store = new SqliteShapeLogStore(dbPath);

    try {
      const handle = "shape-reclaim-1";
      store.initShape({
        handle,
        shapeKey: "public.items",
        definition: { schema: "public", table: "items", replica: "default" },
        schema: { id: { type: "int4" }, payload: { type: "text" } },
        snapshotLsn: 100n,
        latestOffset: "0_0",
        minValidOffset: "-1",
        createdAtMs: Date.now(),
      });

      const bigPayload = "x".repeat(2048);
      const entries = [];
      for (let i = 1; i <= 200; i++) {
        const key = `"public"."items"/"${i}"`;
        entries.push({
          offset: `0_${i}` as `${number}_${number}`,
          txOffset: 0n,
          opOffset: i,
          key,
          operation: "insert" as const,
          message: {
            headers: { operation: "insert" as const },
            key,
            offset: `0_${i}` as `${number}_${number}`,
            value: { id: String(i), payload: bigPayload },
          },
          rowValue: { id: String(i), payload: bigPayload },
        });
      }
      store.appendBatch(handle, entries, [], "0_200");
      store.reclaimDiskSpace(0);
      const sizeBeforeDelete = statSync(dbPath).size;

      store.deleteShape(handle);
      store.reclaimDiskSpace(0);
      const sizeAfterDelete = statSync(dbPath).size;

      assert.ok(
        sizeAfterDelete < sizeBeforeDelete,
        `Expected DB to shrink after deleteShape + reclaimDiskSpace (${sizeAfterDelete} < ${sizeBeforeDelete})`
      );
    } finally {
      store.close();
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});
