/**
 * When the server cannot write to its storage (volume full, I/O error), that is the
 * server's condition, not the client's (issue #130):
 *
 * - `/v1/shape` answers 503 with Retry-After, never a 400 (the reference client stops a
 *   stream for good on a 400) and never with the SQLite text;
 * - `/v1/health` answers 503 `storage_unavailable` until a transaction is stored again;
 * - the replication reconnect loop backs off instead of retrying every 200 ms;
 * - once there is room, followers and new clients catch up without a restart.
 *
 * The storage is filled for real: `PRAGMA max_page_count` makes SQLite fail with
 * SQLITE_FULL ("database or disk is full"), as a full volume does.
 */

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { startElectricServer, type RunningElectricServer } from "../src/http/server.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { isStorageWriteError } from "../src/storage/errors.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { CommittedTransaction, RelationInfo, RowData, SnapshotProvider } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const sqliteError = (errcode: number, message: string) =>
  Object.assign(new Error(message), { code: "ERR_SQLITE_ERROR", errcode, errstr: message });

describe("isStorageWriteError", () => {
  it("is true for a full volume and I/O errors, also wrapped", () => {
    for (const err of [
      sqliteError(13, "database or disk is full"),
      sqliteError(10, "disk I/O error"),
      sqliteError(10 | (3 << 8), "disk I/O error"), // SQLITE_IOERR_WRITE
      sqliteError(10 | (13 << 8), "disk I/O error"), // SQLITE_IOERR_FSYNC
      new Error("Snapshot worker failed: database or disk is full"),
      new Error("could not store the snapshot", { cause: sqliteError(13, "database or disk is full") }),
    ]) {
      assert.equal(isStorageWriteError(err), true, String(err));
    }
  });

  it("is false for anything else", () => {
    for (const err of [
      sqliteError(1, "SQL logic error"),
      sqliteError(5, "database is locked"),
      sqliteError(19, "UNIQUE constraint failed"),
      // A Postgres error can quote what the client sent.
      new Error("Postgres query error (22P02): invalid input syntax: database or disk is full"),
      new Error("relation \"database or disk is full\" does not exist"),
      new Error("something else"),
      "database or disk is full",
      null,
    ]) {
      assert.equal(isStorageWriteError(err), false, String(err));
    }
  });
});

describe("a snapshot that cannot be stored answers 503", () => {
  const relation: RelationInfo = {
    oid: 8301,
    schema: "public",
    table: "items",
    replicaIdentity: "f",
    columns: [{ name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true }],
  };

  it("on /v1/shape, with Retry-After and without the SQLite text", async () => {
    const server = await startElectricServer({
      listenHttp: false,
      snapshotProvider: {
        getRelationInfo: async () => relation,
        queryTableSnapshot: async () => {
          throw sqliteError(13, "database or disk is full");
        },
      },
    });
    try {
      const res = await server.handler(new Request("http://localhost/v1/shape?table=items&offset=-1"));
      const body = await res.text();
      assert.equal(res.status, 503, body);
      assert.equal(res.headers.get("retry-after"), "1");
      assert.equal(res.headers.get("cache-control"), "no-store");
      assert.match(body, /Storage is temporarily unavailable/);
      assert.ok(!/disk/.test(body), body);
    } finally {
      await server.stop();
    }
  });
});

const pgAvailable = await probeLivePostgres();

describe("live: the storage fills up while replicating", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36);
  const table = `storage_full_${tag}`;
  const slotName = `storage_full_slot_${tag}`;
  const pubName = `storage_full_pub_${tag}`;
  const dir = mkdtempSync(join(tmpdir(), "storage-full-"));
  let admin: PostgresWireClient;
  let store: SqliteShapeLogStore;
  let server: RunningElectricServer;
  let nextId = 1;
  const logs: string[] = [];
  const consoleError = console.error;

  const db = () => (store as unknown as { db: { exec(sql: string): void; prepare(sql: string): { get(): Record<string, number> } } }).db;
  const pageCount = () => Object.values(db().prepare("PRAGMA page_count").get())[0]!;

  async function insertRows(n: number): Promise<void> {
    await admin.query(
      `INSERT INTO "${table}" SELECT g, repeat(md5(g::text), 32) FROM generate_series(${nextId}, ${nextId + n - 1}) g`
    );
    nextId += n;
  }

  async function waitFor<T>(what: string, probe: () => Promise<T | undefined>, timeoutMs = 15_000): Promise<T> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const value = await probe();
      if (value !== undefined) return value;
      await new Promise((r) => setTimeout(r, 50));
    }
    throw new Error(`timed out waiting for ${what}\n${logs.slice(-15).join("\n")}`);
  }

  /** Reads a shape from the start; returns its handle, offset and the number of rows. */
  async function readShape(): Promise<{ handle: string; offset: string; rows: number }> {
    let url = `${server.url}/v1/shape?table=${table}&offset=-1`;
    let rows = 0;
    for (;;) {
      const res = await fetch(url);
      assert.equal(res.status, 200, await res.clone().text());
      const handle = res.headers.get("electric-handle")!;
      const offset = res.headers.get("electric-offset")!;
      const messages = (await res.json()) as Array<{ headers: { operation?: string; control?: string } }>;
      rows += messages.filter((m) => m.headers.operation === "insert").length;
      if (messages.some((m) => m.headers.control === "up-to-date")) return { handle, offset, rows };
      url = `${server.url}/v1/shape?table=${table}&handle=${handle}&offset=${offset}`;
    }
  }

  before(async () => {
    console.error = (...args: unknown[]) => {
      logs.push(args.map(String).join(" "));
    };
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, body text)`);
    await insertRows(50);
    store = new SqliteShapeLogStore(join(dir, "shapes.db"));
    server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName: pubName,
      store,
    });
  });

  after(async () => {
    console.error = consoleError;
    try {
      db().exec("PRAGMA max_page_count = 1073741823");
    } catch {}
    await server?.stop().catch(() => {});
    if (admin) {
      await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
    rmSync(dir, { recursive: true, force: true });
  });

  it("answers 503 while it lasts, backs off, and catches up once there is room", { timeout: 60_000 }, async () => {
    const first = await readShape();
    assert.equal(first.rows, 50);
    // A live query keeps a write pending for every transaction, so replication keeps
    // failing for as long as the storage is full.
    const live = await fetch(
      `${server.url}/v1/query?offset=-1&sql=${encodeURIComponent(`select count(*) from "${table}"`)}`
    );
    assert.equal(live.status, 200, await live.text());
    assert.equal((await fetch(`${server.url}/v1/health`)).status, 200);

    // Fill the storage: no page may be added from now on.
    db().exec(`PRAGMA max_page_count = ${pageCount()}`);
    await insertRows(2000);

    // Health says so, and keeps saying so (not 200 on every reconnect).
    await waitFor("health 503", async () => {
      const res = await fetch(`${server.url}/v1/health`);
      return res.status === 503 ? true : undefined;
    });
    const logStart = logs.length;
    const failingSince = Date.now();
    const healthDuring: string[] = [];
    while (Date.now() - failingSince < 3_000) {
      const res = await fetch(`${server.url}/v1/health`);
      healthDuring.push(`${res.status} ${await res.text()}`);
      await new Promise((r) => setTimeout(r, 100));
    }
    assert.ok(
      healthDuring.every((h) => h === '503 {"status":"storage_unavailable"}'),
      healthDuring.join("\n")
    );

    // Back-off: about 400 + 800 + 1600 ms in these 3 s, not a retry every 200 ms.
    const retries = logs.slice(logStart).filter((l) => l.includes("could not store a transaction")).length;
    assert.ok(retries >= 1 && retries <= 5, `${retries} reconnects in 3 s:\n${logs.slice(logStart).join("\n")}`);

    // A follower is told to wait, to keep polling or to refetch; never that it made a mistake.
    const follower = await fetch(
      `${server.url}/v1/shape?table=${table}&handle=${first.handle}&offset=${first.offset}`
    );
    const followerBody = await follower.text();
    assert.ok([200, 409, 503].includes(follower.status), `follower: ${follower.status} ${followerBody}`);

    // A client creating a new shape needs storage for the snapshot: 503, without the SQLite text.
    for (const where of ["id > 0", "id > 10"]) {
      const res = await fetch(
        `${server.url}/v1/shape?table=${table}&offset=-1&where=${encodeURIComponent(where)}`
      );
      const body = await res.text();
      assert.equal(res.status, 503, `${where}: ${body}`);
      assert.equal(res.headers.get("retry-after"), "1");
      assert.ok(!/disk|full/i.test(body), body);
    }

    // Room again: health and replication recover by themselves, and clients catch up.
    db().exec("PRAGMA max_page_count = 1073741823");
    await waitFor(
      "health 200",
      async () => ((await fetch(`${server.url}/v1/health`)).status === 200 ? true : undefined),
      15_000
    );
    const caughtUp = await waitFor("all rows in the shape", async () => {
      const shape = await readShape();
      return shape.rows === 2050 ? shape : undefined;
    });
    assert.equal(caughtUp.rows, 2050);
    const filtered = await fetch(`${server.url}/v1/shape?table=${table}&where=${encodeURIComponent("id > 10")}&offset=-1`);
    assert.equal(filtered.status, 200, await filtered.text());
  });

  it("after a failed request, health says 503 for a few seconds and then lets clients try again", { timeout: 60_000 }, async () => {
    db().exec(`PRAGMA max_page_count = ${pageCount()}`);
    const where = encodeURIComponent("id > 20");
    const failed = await fetch(`${server.url}/v1/shape?table=${table}&where=${where}&offset=-1`);
    assert.equal(failed.status, 503, await failed.text());
    assert.equal((await fetch(`${server.url}/v1/health`)).status, 503);
    // No traffic (a load balancer took the server out of rotation): it does not stay 503.
    await waitFor(
      "health 200 without traffic",
      async () => ((await fetch(`${server.url}/v1/health`)).status === 200 ? true : undefined),
      14_000
    );
    db().exec("PRAGMA max_page_count = 1073741823");
    const ok = await fetch(`${server.url}/v1/shape?table=${table}&where=${where}&offset=-1`);
    assert.equal(ok.status, 200, await ok.text());
  });
});

// ---------------------------------------------------------------------------
// Where a storage failure goes inside the engine
// ---------------------------------------------------------------------------

describe("ShapeManager and a store that cannot write", () => {
  const text = (name: string, isKey = false) => ({
    name,
    typeOid: 25,
    typeName: "text",
    typeMod: -1,
    isKey,
    ...(isKey ? { pkIndex: 0, notNull: true } : {}),
  });
  const tenantsRel: RelationInfo = {
    oid: 8401,
    schema: "public",
    table: "tenants",
    replicaIdentity: "f",
    columns: [text("id", true), text("active")],
  };
  const itemsRel: RelationInfo = {
    oid: 8402,
    schema: "public",
    table: "items",
    replicaIdentity: "f",
    columns: [text("id", true), text("tenant")],
  };
  const rows: Record<string, RowData[]> = {
    tenants: [{ id: "a", active: "t" }],
    items: [{ id: "i-1", tenant: "a" }],
  };
  const provider: SnapshotProvider = {
    async queryTableSnapshot(def) {
      const relation = def.table === "tenants" ? tenantsRel : itemsRel;
      return { relation, lsn: 10n, rows: rows[def.table]!.map((r) => ({ ...r })) };
    },
  };

  async function boot() {
    const dir = mkdtempSync(join(tmpdir(), "storage-full-engine-"));
    const store = new SqliteShapeLogStore(join(dir, "shapes.db"));
    const errored: string[] = [];
    const manager = new ShapeManager({
      store,
      snapshotProvider: provider,
      autoCompactThreshold: 0,
      onShapeError: (handle) => errored.push(handle),
    });
    const items = await manager.getOrCreateShape({
      schema: "public",
      table: "items",
      where: "tenant IN (SELECT id FROM tenants WHERE active = 't')",
      replica: "full",
    });
    const cleanup = () => {
      store.close();
      rmSync(dir, { recursive: true, force: true });
    };
    return { store, manager, items, errored, cleanup };
  }

  it("fails the whole WAL commit when a shape's write cannot be stored, so it is resent", async () => {
    const { store, manager, items, errored, cleanup } = await boot();
    try {
      const before = store.getLastAppliedLsn();
      const origAppend = store.appendBatch.bind(store);
      store.appendBatch = (handle, ...rest) => {
        if (handle === items.handle) throw sqliteError(13, "database or disk is full");
        return origAppend(handle, ...rest);
      };
      const tx: CommittedTransaction = {
        xid: 500,
        lsn: 500n,
        commitTimestampUs: 500n,
        changes: [{ kind: "insert", relation: itemsRel, newRow: { id: "i-2", tenant: "a" } }],
      };
      assert.throws(() => manager.applyTransaction(tx), (err: unknown) => isStorageWriteError(err));
      assert.equal(store.getLastAppliedLsn(), before, "the LSN must not be acknowledged");
      assert.deepEqual(errored, [], "not isolated as the shape's own fault");
    } finally {
      cleanup();
    }
  });

  it("fails the whole WAL commit atomically when a subquery move-out cannot be stored", async () => {
    const { store, manager, items, errored, cleanup } = await boot();
    try {
      const before = store.getLastAppliedLsn();
      const origAppend = store.appendBatch.bind(store);
      store.appendBatch = (handle, ...rest) => {
        if (handle === items.handle) throw sqliteError(10 | (3 << 8), "disk I/O error");
        return origAppend(handle, ...rest);
      };
      // Tenant a stops being active: in the unified LiveQueryManager, subquery move-outs
      // run inside the same SQLite WAL transaction as the commit, so a storage write error
      // rolls back the whole commit without advancing the LSN or dropping the shape.
      const tx: CommittedTransaction = {
        xid: 600,
        lsn: 600n,
        commitTimestampUs: 600n,
        changes: [
          {
            kind: "update",
            relation: tenantsRel,
            oldRow: { id: "a", active: "t" },
            keyRow: null,
            newRow: { id: "a", active: "f" },
            unchangedToastColumns: new Set(),
          },
        ],
      };
      assert.throws(() => manager.applyTransaction(tx), (err: unknown) => isStorageWriteError(err));
      assert.equal(store.getLastAppliedLsn(), before, "the LSN must not be acknowledged");
      assert.deepEqual(errored, [], "not isolated as the shape's own fault");
    } finally {
      cleanup();
    }
  });
});
