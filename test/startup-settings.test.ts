/**
 * Settings the server cannot work with stop startup with an error that names them (issue #145):
 * names Postgres would cut at 63 bytes or refuse, and numbers that are not numbers.
 */
import { after, describe, it } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  CACHE_SECONDS_RULE,
  CHUNK_BYTES_RULE,
  checkPublicationName,
  checkSlotName,
  readEnvNumber,
  resolveReplicationNames,
  readShutdownTimeoutMs,
} from "../src/settings.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import { startElectricServer } from "../src/http/server.ts";

describe("replication names", () => {
  it("derives both names from the stream id", () => {
    assert.deepEqual(resolveReplicationNames({}), {
      streamId: "default",
      slotName: "electric_ts_slot_default",
      publicationName: "electric_ts_publication_default",
    });
  });

  it("accepts a stream id of 39 characters, the longest whose names both fit", () => {
    const id = "a".repeat(39);
    const names = resolveReplicationNames({ ELECTRIC_REPLICATION_STREAM_ID: id });
    assert.equal(names.publicationName.length, 63);
    assert.equal(names.slotName, `electric_ts_slot_${id}`);
  });

  it("refuses a stream id of 40 characters and says how long it may be", () => {
    assert.throws(
      () => resolveReplicationNames({ ELECTRIC_REPLICATION_STREAM_ID: "a".repeat(40) }),
      /ELECTRIC_REPLICATION_STREAM_ID .* may be at most 39/
    );
  });

  function suggestedNames(env: NodeJS.ProcessEnv) {
    try {
      resolveReplicationNames(env);
    } catch (err) {
      const hint = (err as Error).message.split("before using them: ")[1];
      assert.ok(hint);
      return resolveReplicationNames({ ...env, ...JSON.parse(hint) });
    }
    assert.fail("expected an overlength error");
  }

  it("round-trips the existing names even with quotes and multibyte characters", () => {
    const id = "a".repeat(41);
    const names = suggestedNames({ ELECTRIC_REPLICATION_STREAM_ID: id });
    assert.equal(names.slotName, "electric_ts_slot_" + id);
    assert.equal(names.publicationName, "electric_ts_publication_" + id.slice(0, 39));
    const quoted = "a'b" + "é".repeat(40);
    const derived = suggestedNames({ ELECTRIC_REPLICATION_STREAM_ID: quoted, ELECTRIC_REPLICATION_SLOT: "prod" });
    assert.equal(derived.publicationName, "electric_ts_publication_a'b" + "é".repeat(18));
    assert.equal(derived.slotName, "prod");
    assert.equal(suggestedNames({ ELECTRIC_PUBLICATION_NAME: quoted }).publicationName, quoted.slice(0, 33));
    assert.equal(suggestedNames({ ELECTRIC_REPLICATION_SLOT: "s".repeat(64) }).slotName, "s".repeat(63));
  });

  it("allows a longer stream id when the publication is named directly", () => {
    const env = { ELECTRIC_REPLICATION_STREAM_ID: "a".repeat(46), ELECTRIC_PUBLICATION_NAME: "pub" };
    assert.equal(resolveReplicationNames(env).slotName.length, 63);
    assert.throws(
      () => resolveReplicationNames({ ...env, ELECTRIC_REPLICATION_STREAM_ID: "a".repeat(47) }),
      /may be at most 46/
    );
  });

  it("ignores the stream id's length when both names are set directly", () => {
    const names = resolveReplicationNames({
      ELECTRIC_REPLICATION_STREAM_ID: "x".repeat(100),
      ELECTRIC_REPLICATION_SLOT: "s",
      ELECTRIC_PUBLICATION_NAME: "p",
    });
    assert.deepEqual([names.slotName, names.publicationName], ["s", "p"]);
  });

  for (const id of ["prod-eu", "prod-" + "a".repeat(45), "Prod", "my app", "v1.2"]) {
    it(`refuses the stream id ${JSON.stringify(id)}, which Postgres refuses in a slot name`, () => {
      assert.throws(
        () => resolveReplicationNames({ ELECTRIC_REPLICATION_STREAM_ID: id }),
        /ELECTRIC_REPLICATION_STREAM_ID .*lower-case letters, digits and underscores/
      );
    });
  }

  it("accepts such a stream id when the slot is named directly", () => {
    const names = resolveReplicationNames({
      ELECTRIC_REPLICATION_STREAM_ID: "prod-eu",
      ELECTRIC_REPLICATION_SLOT: "prod_eu",
    });
    assert.equal(names.publicationName, "electric_ts_publication_prod-eu");
  });

  it("refuses a slot name set directly that Postgres would refuse or cut", () => {
    assert.throws(() => resolveReplicationNames({ ELECTRIC_REPLICATION_SLOT: "Slot-1" }), /ELECTRIC_REPLICATION_SLOT/);
    assert.throws(() => resolveReplicationNames({ ELECTRIC_REPLICATION_SLOT: "" }), /ELECTRIC_REPLICATION_SLOT/);
    assert.throws(() => resolveReplicationNames({ ELECTRIC_REPLICATION_SLOT: "s".repeat(64) }), /ELECTRIC_REPLICATION_SLOT.*63 bytes/);
    assert.equal(checkSlotName("s".repeat(63)), "s".repeat(63));
  });

  it("accepts any publication name of 1 to 63 bytes, counted in bytes", () => {
    assert.equal(checkPublicationName(`Pub "x" y`), `Pub "x" y`);
    assert.equal(checkPublicationName("é".repeat(31)), "é".repeat(31)); // 62 bytes
    assert.throws(() => checkPublicationName("é".repeat(32)), /64 bytes/);
    assert.throws(() => resolveReplicationNames({ ELECTRIC_PUBLICATION_NAME: "p".repeat(64) }), /ELECTRIC_PUBLICATION_NAME/);
    assert.throws(() => resolveReplicationNames({ ELECTRIC_PUBLICATION_NAME: "" }), /ELECTRIC_PUBLICATION_NAME/);
  });
});

describe("number settings", () => {
  it("keeps zero as the default shutdown grace period and clamps positive sub-second values", () => {
    for (const value of [undefined, "", "0", "0.0"]) {
      assert.equal(readShutdownTimeoutMs({ ELECTRIC_SHUTDOWN_TIMEOUT_MS: value }), 20_000);
    }
    assert.equal(readShutdownTimeoutMs({ ELECTRIC_SHUTDOWN_TIMEOUT_MS: "200" }), 1_000);
    assert.equal(readShutdownTimeoutMs({ ELECTRIC_SHUTDOWN_TIMEOUT_MS: "3200" }), 3_200);
  });

  const read = (value: string, rule = CACHE_SECONDS_RULE) => readEnvNumber("X", rule, { X: value });

  it("reads whole seconds for the cache ages", () => {
    assert.equal(read("30"), 30);
    assert.equal(read("0"), 0);
    assert.equal(read(" 60 "), 60);
    assert.equal(read(""), undefined);
    assert.equal(readEnvNumber("X", CACHE_SECONDS_RULE, {}), undefined);
  });

  for (const bad of ["abc", "-5", "3.7", "1e99", "Infinity", "60, private", "NaN"]) {
    it(`refuses ${JSON.stringify(bad)} as a cache age, naming the setting`, () => {
      assert.throws(() => read(bad), /^Error: X must be a whole number of seconds/);
    });
  }

  it("refuses a chunk threshold below 1 byte or not a whole number", () => {
    assert.equal(read("4000", CHUNK_BYTES_RULE), 4000);
    for (const bad of ["0", "-1", "abc", "10.5"]) {
      assert.throws(() => read(bad, CHUNK_BYTES_RULE), /X must be a whole number of bytes/);
    }
  });

  it("refuses non-numbers and negatives by default", () => {
    assert.equal(readEnvNumber("X", {}, { X: "2.5" }), 2.5);
    assert.throws(() => readEnvNumber("X", {}, { X: "abc" }), /X must be a non-negative number, got "abc"/);
    assert.throws(() => readEnvNumber("X", {}, { X: "-1" }), /X must be a non-negative number/);
  });
});

describe("startElectricServer checks its settings before opening anything", () => {
  // No store: each call must throw before one would be created.
  const base = { databaseUrl: "postgres://nobody@127.0.0.1:1/none" };

  it("ignores environment defaults overridden by the application", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const keys = ["ELECTRIC_SQLITE_CACHE_MB", "ELECTRIC_SQLITE_MMAP_MB", "ELECTRIC_SNAPSHOT_WORKERS"];
    const previous = { ...process.env };
    try {
      for (const key of keys) process.env[key] = "unused";
      const server = await startElectricServer({
        store, snapshotWorkerPoolSize: 0, listenHttp: false,
        snapshotProvider: { async queryTableSnapshot() { throw new Error("unexpected snapshot"); } },
      });
      await server.stop();
    } finally {
      for (const key of keys) {
        if (previous[key] === undefined) delete process.env[key];
        else process.env[key] = previous[key];
      }
      store.close();
    }
  });

  it("refuses config values a client or Postgres cannot use", async () => {
    await assert.rejects(startElectricServer({ ...base, cacheMaxAge: Number.NaN }), /cacheMaxAge/);
    await assert.rejects(startElectricServer({ ...base, cacheStaleAge: -1 }), /cacheStaleAge/);
    await assert.rejects(startElectricServer({ ...base, chunkBytesThreshold: 0 }), /chunkBytesThreshold/);
    await assert.rejects(startElectricServer({ ...base, slotName: "prod-eu" }), /slotName/);
    await assert.rejects(startElectricServer({ ...base, publicationName: "p".repeat(64) }), /publicationName/);
  });
});

describe("the CLI stops with status 1 and a line naming the setting", () => {
  const dir = mkdtempSync(path.join(tmpdir(), "startup-settings-"));
  after(() => rmSync(dir, { recursive: true, force: true }));
  const cli = path.resolve(import.meta.dirname, "../src/cli.ts");
  const run = (env: Record<string, string>) =>
    spawnSync(process.execPath, [cli], {
      env: {
        PATH: process.env.PATH ?? "",
        // Nothing listens here: a server that got past the checks would fail differently.
        DATABASE_URL: "postgres://nobody:x@127.0.0.1:1/none",
        ELECTRIC_INSECURE: "true",
        ELECTRIC_STORAGE_DIR: dir,
        ...env,
      },
      encoding: "utf8",
      timeout: 20_000,
    });

  for (const [name, value] of [
    ["ELECTRIC_SCHEMA_CHECK_INTERVAL_MS", "abc"],
    ["ELECTRIC_SNAPSHOT_BATCH_SIZE", "1.5"],
    ["ELECTRIC_SNAPSHOT_BATCH_SIZE", "0"],
    ["ELECTRIC_CACHE_MAX_AGE", "abc"],
    ["ELECTRIC_CACHE_STALE_AGE", "-5"],
    ["ELECTRIC_SHAPE_CHUNK_BYTES_THRESHOLD", "0"],
    ["ELECTRIC_SQLITE_LOCK_TIMEOUT_MS", "abc"],
    ["ELECTRIC_SHUTDOWN_TIMEOUT_MS", "abc"],
    ["ELECTRIC_DRAIN_TIMEOUT_MS", "-1"],
    ["ELECTRIC_PUBLICATION_LOCK_TIMEOUT_MS", "abc"],
    ["ELECTRIC_REPLICATION_STREAM_ID", "prod-eu"],
    ["ELECTRIC_REPLICATION_STREAM_ID", "x".repeat(41)],
    ["ELECTRIC_REPLICATION_SLOT", "Slot-1"],
    ["ELECTRIC_PUBLICATION_NAME", "p".repeat(85)],
  ] as const) {
    it(`${name}=${JSON.stringify(value.length > 20 ? `${value.slice(0, 8)}… (${value.length})` : value)}`, () => {
      const result = run({ [name]: value });
      assert.equal(result.status, 1, `exit status ${result.status}; stderr: ${result.stderr}`);
      const line = result.stderr.split("\n").find((l) => l.startsWith("Error:"));
      assert.ok(line?.includes(name), `no error line names ${name}: ${result.stderr}`);
      assert.doesNotMatch(result.stdout, /listening/);
    });
  }
});
