import assert from "node:assert/strict";
import { mkdtempSync, rmSync, statSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
// @ts-ignore - built-in node:sqlite
import { DatabaseSync } from "node:sqlite";
import {
  detectAvailableMemoryBytes,
  SqliteShapeLogStore,
} from "../src/storage/sqlite.ts";
import type { StoredLogEntry } from "../src/storage/interface.ts";

const PAYLOAD = "x".repeat(2048);

function tmpDb(prefix: string): { dir: string; dbPath: string } {
  const dir = mkdtempSync(path.join(os.tmpdir(), prefix));
  return { dir, dbPath: path.join(dir, "shapes.sqlite") };
}

function initShape(store: SqliteShapeLogStore, handle: string): void {
  store.initShape({
    handle,
    shapeKey: `public.items:${handle}`,
    definition: { schema: "public", table: "items", replica: "default" },
    schema: { id: { type: "int4" }, payload: { type: "text" } },
    snapshotLsn: 100n,
    latestOffset: "0_0",
    minValidOffset: "-1",
    createdAtMs: Date.now(),
  });
}

/** `count` inserts of distinct keys, each carrying a ~2 KiB payload. */
function insertEntries(count: number): StoredLogEntry[] {
  const entries: StoredLogEntry[] = [];
  for (let i = 1; i <= count; i++) {
    const key = `"public"."items"/"${i}"`;
    const offset = `0_${i}` as const;
    entries.push({
      offset,
      txOffset: 0n,
      opOffset: i,
      key,
      operation: "insert",
      message: {
        headers: { operation: "insert" },
        key,
        offset,
        value: { id: String(i), payload: PAYLOAD },
      },
    });
  }
  return entries;
}

/** `count` updates of one key, each carrying a ~2 KiB payload. */
function updateEntries(count: number): StoredLogEntry[] {
  const key = `"public"."items"/"1"`;
  const entries: StoredLogEntry[] = [];
  for (let i = 1; i <= count; i++) {
    const offset = `${i}_0` as const;
    entries.push({
      offset,
      txOffset: BigInt(i),
      opOffset: 0,
      key,
      operation: i === 1 ? "insert" : "update",
      message: {
        headers: { operation: i === 1 ? "insert" : "update" },
        key,
        offset,
        value: { id: "1", payload: PAYLOAD, n: String(i) },
      },
    });
  }
  return entries;
}

function autoVacuumOf(dbPath: string): number {
  const inspect = new DatabaseSync(dbPath);
  try {
    const row = inspect.prepare("PRAGMA auto_vacuum").get() as {
      auto_vacuum: number;
    };
    return Number(row.auto_vacuum);
  } finally {
    inspect.close();
  }
}

function pragmaOf(store: SqliteShapeLogStore, pragma: string): number {
  const db = (store as unknown as { db: InstanceType<typeof DatabaseSync> }).db;
  const row = db.prepare(`PRAGMA ${pragma}`).get() as Record<string, unknown>;
  return Number(Object.values(row)[0]);
}

async function waitFor(
  predicate: () => boolean,
  timeoutMs: number
): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return true;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  return predicate();
}

/**
 * Builds a database file the way `main` does: no `auto_vacuum` pragma, so the file
 * header says auto_vacuum = NONE. The rest of the schema and the data are written
 * through the store with the one-time conversion turned off.
 */
function createLegacyDatabase(dbPath: string): void {
  const raw = new DatabaseSync(dbPath);
  raw.exec(`
    PRAGMA journal_mode = WAL;
    CREATE TABLE IF NOT EXISTS replication_meta (
      key TEXT PRIMARY KEY,
      value TEXT NOT NULL
    ) WITHOUT ROWID;
  `);
  raw.close();

  const legacy = new SqliteShapeLogStore(dbPath, {
    autoVacuumMigrateMaxBytes: 0,
  });
  initShape(legacy, "keep");
  legacy.appendBatch(
    "keep",
    insertEntries(20),
    [{ kind: "upsert", key: `"public"."items"/"1"`, row: { id: "1" } }],
    "0_20"
  );
  initShape(legacy, "drop");
  legacy.appendBatch("drop", insertEntries(400), [], "0_400");
  legacy.setLastAppliedLsn(12_345n);
  legacy.close();
}

describe("PR #21 review: SQLite disk reclaim", () => {
  it("converts a database created before auto_vacuum existed, keeps its state, and then reclaims disk", () => {
    const { dir, dbPath } = tmpDb("electric-sqlite-legacy-");
    try {
      createLegacyDatabase(dbPath);
      assert.equal(autoVacuumOf(dbPath), 0, "the fixture must be a legacy file");

      const store = new SqliteShapeLogStore(dbPath);
      try {
        // Persisted shape state survives the conversion (zero-downtime deploys).
        assert.equal(store.getLastAppliedLsn(), 12_345n);
        assert.deepEqual(store.listHandles().sort(), ["drop", "keep"]);
        assert.equal(store.getShapeMeta("keep")?.latestOffset, "0_20");
        assert.equal(store.getEntryCount("keep"), 20);
        assert.equal(store.getEntryCount("drop"), 400);
        assert.deepEqual(store.getRowState("keep", `"public"."items"/"1"`), {
          id: "1",
        });

        assert.equal(
          pragmaOf(store, "auto_vacuum"),
          2,
          "an existing database must end up with auto_vacuum = INCREMENTAL, " +
            "otherwise PRAGMA incremental_vacuum never frees anything"
        );

        store.reclaimDiskSpace(0);
        const before = statSync(dbPath).size;
        store.deleteShape("drop");
        store.reclaimDiskSpace(0);
        const after = statSync(dbPath).size;
        assert.ok(
          after < before / 2,
          `deleting the large shape must shrink the file (${before} -> ${after})`
        );
        assert.equal(store.getEntryCount("keep"), 20);
      } finally {
        store.close();
      }
      assert.equal(autoVacuumOf(dbPath), 2);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("leaves a legacy database above the conversion bound untouched and does not spin", async () => {
    const { dir, dbPath } = tmpDb("electric-sqlite-legacy-big-");
    try {
      createLegacyDatabase(dbPath);
      const store = new SqliteShapeLogStore(dbPath, {
        autoVacuumMigrateMaxBytes: 4096,
        reclaimDelayMs: 5,
        reclaimIntervalMs: 5,
      });
      try {
        assert.equal(pragmaOf(store, "auto_vacuum"), 0);
        assert.equal(store.getLastAppliedLsn(), 12_345n);
        store.deleteShape("drop");
        await new Promise((resolve) => setTimeout(resolve, 100));
        // Compare a boolean: printing a pending Timeout in a failure message is huge.
        const idle =
          (store as unknown as { reclaimTimer: unknown }).reclaimTimer === null;
        assert.ok(
          idle,
          "reclaim must stop when incremental vacuum cannot make progress"
        );
        assert.equal(store.getEntryCount("keep"), 20);
      } finally {
        store.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("keeps reclaiming after deleteShape until every freed page is returned to the OS", async () => {
    const { dir, dbPath } = tmpDb("electric-sqlite-reclaim-all-");
    const store = new SqliteShapeLogStore(dbPath, {
      reclaimDelayMs: 10,
      reclaimIntervalMs: 5,
    });
    try {
      initShape(store, "big");
      // ~3000 pages: six times more than one 512-page reclaim slice.
      store.appendBatch("big", insertEntries(4000), [], "0_4000");
      store.reclaimDiskSpace(0);
      const before = statSync(dbPath).size;
      assert.ok(before > 8 * 1024 * 1024, `fixture too small: ${before}`);

      store.deleteShape("big");

      const drained = await waitFor(
        () => pragmaOf(store, "freelist_count") === 0,
        8_000
      );
      const after = statSync(dbPath).size;
      assert.ok(
        drained,
        `freed pages were never fully reclaimed: ${pragmaOf(
          store,
          "freelist_count"
        )} pages still on the freelist, file ${before} -> ${after} bytes`
      );
      assert.ok(
        after < 512 * 1024,
        `expected the file to shrink to near-empty (${before} -> ${after})`
      );
    } finally {
      store.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("reclaims the pages freed by compaction", async () => {
    const { dir, dbPath } = tmpDb("electric-sqlite-reclaim-compact-");
    const store = new SqliteShapeLogStore(dbPath, {
      reclaimDelayMs: 10,
      reclaimIntervalMs: 5,
    });
    try {
      initShape(store, "hot");
      store.appendBatch("hot", updateEntries(2000), [], "2000_0");
      store.reclaimDiskSpace(0);
      const before = statSync(dbPath).size;

      const stats = store.compact("hot");
      assert.ok(stats.removedEntries > 1900);

      const shrunk = await waitFor(
        () => statSync(dbPath).size < before / 4,
        8_000
      );
      assert.ok(
        shrunk,
        `compaction freed pages but the file never shrank (${before} -> ${
          statSync(dbPath).size
        }, freelist ${pragmaOf(store, "freelist_count")})`
      );
    } finally {
      store.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("reclaims after deletes made inside one store transaction, with a single timer", async () => {
    const { dir, dbPath } = tmpDb("electric-sqlite-reclaim-tx-");
    const store = new SqliteShapeLogStore(dbPath, {
      reclaimDelayMs: 10,
      reclaimIntervalMs: 5,
    });
    try {
      for (const handle of ["a", "b", "c"]) {
        initShape(store, handle);
        store.appendBatch(handle, insertEntries(600), [], "0_600");
      }
      store.reclaimDiskSpace(0);
      const before = statSync(dbPath).size;

      // A slot reset or a WAL commit drops several shapes inside one transaction.
      store.transaction(() => {
        store.deleteShape("a");
        const first = (store as unknown as { reclaimTimer: unknown }).reclaimTimer;
        store.deleteShape("b");
        store.deleteShape("c");
        assert.ok(first !== null, "the first delete must schedule a reclaim");
        assert.ok(
          (store as unknown as { reclaimTimer: unknown }).reclaimTimer === first,
          "later deletes must reuse the pending reclaim, not start another"
        );
      });

      const drained = await waitFor(
        () => pragmaOf(store, "freelist_count") === 0,
        8_000
      );
      assert.ok(drained, "freed pages were never fully reclaimed");
      assert.ok(
        statSync(dbPath).size < before / 4,
        `expected the file to shrink (${before} -> ${statSync(dbPath).size})`
      );
    } finally {
      store.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("close() with a reclaim pending stops the timer and stays quiet", async () => {
    const { dir, dbPath } = tmpDb("electric-sqlite-reclaim-close-");
    const store = new SqliteShapeLogStore(dbPath, {
      reclaimDelayMs: 5,
      reclaimIntervalMs: 5,
    });
    try {
      initShape(store, "big");
      store.appendBatch("big", insertEntries(2000), [], "0_2000");
      store.deleteShape("big");
      store.close();
      assert.ok(
        (store as unknown as { reclaimTimer: unknown }).reclaimTimer === null,
        "close() must clear the pending reclaim"
      );
      // Nothing may fire (and throw on the closed database) after close.
      await new Promise((resolve) => setTimeout(resolve, 50));
      // The exclusive lock is gone: another connection can open and read the file.
      const inspect = new DatabaseSync(dbPath);
      try {
        inspect.prepare("SELECT COUNT(*) AS n FROM shapes").get();
      } finally {
        inspect.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("PR #21 review: SQLite tuning knobs", () => {
  function withEnv(vars: Record<string, string>, fn: () => void): void {
    const saved: Record<string, string | undefined> = {};
    for (const [k, v] of Object.entries(vars)) {
      saved[k] = process.env[k];
      process.env[k] = v;
    }
    try {
      fn();
    } finally {
      for (const [k, v] of Object.entries(saved)) {
        if (v === undefined) delete process.env[k];
        else process.env[k] = v;
      }
    }
  }

  it("applies the cache, mmap, autocheckpoint and journal limits it was given", () => {
    const { dir, dbPath } = tmpDb("electric-sqlite-knobs-");
    const store = new SqliteShapeLogStore(dbPath, {
      cacheSizeKb: 8192,
      mmapSizeBytes: 16_777_216,
      walAutocheckpointPages: 500,
      journalSizeLimitBytes: 8_388_608,
    });
    try {
      assert.equal(pragmaOf(store, "cache_size"), -8192);
      assert.equal(pragmaOf(store, "mmap_size"), 16_777_216);
      assert.equal(pragmaOf(store, "wal_autocheckpoint"), 500);
      assert.equal(pragmaOf(store, "journal_size_limit"), 8_388_608);
    } finally {
      store.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("applies MB-named sizes, including fractions, and lets KiB/bytes options win", () => {
    const store = new SqliteShapeLogStore(":memory:", {
      cacheSizeMb: 0.5,
      mmapSizeMb: 0,
    });
    try {
      assert.equal(pragmaOf(store, "cache_size"), -512);
    } finally {
      store.close();
    }
    const explicit = new SqliteShapeLogStore(":memory:", {
      cacheSizeKb: 2048,
      cacheSizeMb: 64,
    });
    try {
      assert.equal(pragmaOf(explicit, "cache_size"), -2048);
    } finally {
      explicit.close();
    }
  });

  it("rejects a size with a unit suffix instead of silently reading it as KiB or bytes", () => {
    for (const [name, value] of [
      ["ELECTRIC_SQLITE_CACHE_KB", "64MB"],
      ["ELECTRIC_SQLITE_MMAP_BYTES", "64MiB"],
      ["ELECTRIC_SQLITE_WAL_AUTOCHECKPOINT", "1e3"],
      ["ELECTRIC_SQLITE_JOURNAL_SIZE_LIMIT", "32m"],
      ["ELECTRIC_SQLITE_CACHE_KB", "-1"],
    ] as const) {
      withEnv({ [name]: value }, () => {
        let store: SqliteShapeLogStore | undefined;
        try {
          assert.throws(
            () => {
              store = new SqliteShapeLogStore(":memory:");
            },
            new RegExp(name),
            `${name}=${value} must be rejected`
          );
        } finally {
          store?.close();
        }
      });
    }
  });

  it("rejects out-of-range option values with a clear error", () => {
    for (const options of [
      { cacheSizeKb: -5 },
      { cacheSizeKb: Number.NaN },
      { mmapSizeBytes: -1 },
      { walAutocheckpointPages: 1e20 },
      { journalSizeLimitBytes: Number.POSITIVE_INFINITY },
      // The MB-named options the server fills from ELECTRIC_SQLITE_CACHE_MB / _MMAP_MB.
      { cacheSizeMb: -1 },
      { cacheSizeMb: Number.NaN },
      { mmapSizeMb: -0.5 },
      { cacheSizeMb: 1e12 },
    ]) {
      assert.throws(
        () => new SqliteShapeLogStore(":memory:", options),
        RangeError,
        `${JSON.stringify(options)} must be rejected with a RangeError`
      );
    }
  });
});

describe("PR #21 review: memory limit detection", () => {
  it("sizes from the process's own cgroup limit, not only a limit on the cgroup root", (t) => {
    const constrained = (
      process as unknown as { constrainedMemory?: () => number }
    ).constrainedMemory?.();
    if (
      typeof constrained !== "number" ||
      !(constrained > 0) ||
      constrained >= os.totalmem()
    ) {
      t?.skip?.("this process has no memory limit below the host's RAM");
      return;
    }
    assert.ok(
      detectAvailableMemoryBytes() <= constrained,
      `detected ${detectAvailableMemoryBytes()} bytes, but the process is limited to ` +
        `${constrained} bytes (host has ${os.totalmem()})`
    );
  });
});
