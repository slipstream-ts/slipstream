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
import { isStorageWriteError, SqliteTransactionLostError } from "../src/storage/errors.ts";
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

describe("a live query that cannot be stored answers 503", () => {
  const postsRel: RelationInfo = {
    oid: 8311,
    schema: "public",
    table: "posts",
    replicaIdentity: "f",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
      { name: "org_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    ],
  };
  const commentsRel: RelationInfo = {
    oid: 8312,
    schema: "public",
    table: "comments",
    replicaIdentity: "f",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
      { name: "post_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    ],
  };
  const countSql =
    "SELECT p.id, COUNT(c.id) AS cnt FROM posts p LEFT JOIN comments c ON c.post_id = p.id WHERE p.org_id = $1 GROUP BY p.id";
  const queryUrl = (extra = "") =>
    `http://localhost/v1/query?sql=${encodeURIComponent(countSql)}&params=${encodeURIComponent("[10]")}${extra}`;

  it("on /v1/query, with Retry-After and without the SQLite text, and health says so", async () => {
    const server = await startElectricServer({
      listenHttp: false,
      snapshotProvider: {
        getRelationInfo: async (_schema: string, table: string) => (table === "posts" ? postsRel : commentsRel),
        queryTableSnapshot: async () => {
          throw sqliteError(13, "database or disk is full");
        },
      },
    });
    try {
      const res = await server.handler(new Request(queryUrl("&offset=-1")));
      const body = await res.text();
      assert.equal(res.status, 503, body);
      assert.equal(res.headers.get("retry-after"), "1");
      assert.equal(res.headers.get("cache-control"), "no-store");
      assert.match(body, /Storage is temporarily unavailable/);
      assert.ok(!/disk/.test(body), body);
      const health = await server.handler(new Request("http://localhost/v1/health"));
      assert.equal(health.status, 503);
      assert.match(await health.text(), /storage_unavailable/);
    } finally {
      await server.stop();
    }
  });

  it("drops a waking query whose buffered changes cannot be stored, instead of keeping it without them", async () => {
    const rows: Record<string, RowData[]> = {
      posts: [{ id: 1, org_id: 10 }],
      comments: [{ id: 1, post_id: 1 }],
    };
    let hold: Promise<void> | undefined;
    let snapshotStarted: () => void = () => {};
    const provider: SnapshotProvider = {
      async queryTableSnapshot(def) {
        const relation = def.table === "posts" ? postsRel : commentsRel;
        const snapshotRows = rows[def.table]!.map((r) => ({ ...r }));
        if (hold) {
          snapshotStarted();
          await hold;
        }
        return { relation, lsn: 10n, rows: snapshotRows };
      },
    };
    const dir = mkdtempSync(join(tmpdir(), "storage-full-wake-"));
    const store = new SqliteShapeLogStore(join(dir, "shapes.db"));
    const server = await startElectricServer({ listenHttp: false, store, snapshotProvider: provider });
    const comment = (id: number, lsn: bigint): CommittedTransaction => ({
      xid: Number(lsn),
      lsn,
      commitTimestampUs: lsn,
      changes: [{ kind: "insert", relation: commentsRel, newRow: { id, post_id: 1 } }],
    });
    try {
      const mgr = server.liveQueryManager;
      const first = await server.handler(new Request(queryUrl("&offset=-1")));
      assert.equal(first.status, 200, await first.text());
      const handle = first.headers.get("electric-handle")!;
      const offset = first.headers.get("electric-offset")!;
      const inst = mgr.getByHandle(handle)!;
      assert.equal(mgr.hibernateQuery(handle), true);
      // A change while it sleeps: waking it takes a new snapshot.
      rows.comments!.push({ id: 2, post_id: 1 });
      await mgr.applyTransaction(comment(2, 20n));
      assert.equal(inst.isDirtyWhileHibernated(), true);

      // Wake it, and let a commit arrive while its snapshot runs: that commit is buffered
      // for this query alone and replayed once the snapshot is in. Storing it fails.
      let release: () => void = () => {};
      hold = new Promise<void>((resolve) => (release = resolve));
      const started = new Promise<void>((resolve) => (snapshotStarted = resolve));
      const waking = server.handler(new Request(queryUrl(`&handle=${handle}&offset=${offset}`)));
      await started;
      await mgr.applyTransaction({
        xid: 30,
        lsn: 30n,
        commitTimestampUs: 30n,
        changes: [{ kind: "insert", relation: postsRel, newRow: { id: 2, org_id: 10 } }],
      });
      const realApply = inst.applyTransaction.bind(inst);
      inst.applyTransaction = (() => {
        throw sqliteError(13, "database or disk is full");
      }) as typeof inst.applyTransaction;
      release();
      const res = await waking;
      const body = await res.text();
      assert.equal(res.status, 503, body);
      assert.ok(!/disk/.test(body), body);
      inst.applyTransaction = realApply;

      // Postgres will not send commit 30 again, so the query must not carry on without it.
      assert.equal(inst.isInvalidated(), true, "the query kept running without commit 30");
      assert.equal(mgr.getByHandle(handle), undefined);
      hold = undefined;
      const again = await server.handler(new Request(queryUrl(`&handle=${handle}&offset=${offset}`)));
      assert.notEqual(again.status, 200, "the old handle must not be served as if complete");
    } finally {
      await server.stop();
      store.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("a transaction SQLite rolled back on its own", () => {
  it("takes no more writes, so none is stored outside it", () => {
    const dir = mkdtempSync(join(tmpdir(), "storage-full-lost-tx-"));
    const store = new SqliteShapeLogStore(join(dir, "shapes.db"));
    try {
      const shared = store.getSharedSqliteHandle();
      shared.db.exec("CREATE TABLE probe (v INTEGER)");
      assert.throws(
        () =>
          shared.withWriteTx(() => {
            shared.db.exec("INSERT INTO probe VALUES (1)");
            // What SQLite does itself after SQLITE_FULL or an I/O error.
            shared.db.exec("ROLLBACK");
            shared.withWriteTx(() => shared.db.exec("INSERT INTO probe VALUES (2)"));
          }),
        SqliteTransactionLostError
      );
      assert.equal(shared.isInWriteTx(), false);
      const { n } = shared.db.prepare("SELECT count(*) AS n FROM probe").get() as { n: number };
      assert.equal(n, 0, "a write after the rollback was stored on its own");
      // The store still works.
      store.setLastAppliedLsn(5n);
      assert.equal(store.getLastAppliedLsn(), 5n);
    } finally {
      store.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("a commit that could not be stored is sent again", () => {
  const postsRel: RelationInfo = {
    oid: 8321,
    schema: "public",
    table: "posts",
    replicaIdentity: "f",
    columns: [{ name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true }],
  };
  const commentsRel: RelationInfo = {
    oid: 8322,
    schema: "public",
    table: "comments",
    replicaIdentity: "f",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
      { name: "post_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    ],
  };

  it("a join's followers never get a result that misses it", async () => {
    const rows: Record<string, RowData[]> = { posts: [{ id: 1 }], comments: [{ id: 1, post_id: 1 }] };
    const dir = mkdtempSync(join(tmpdir(), "storage-full-resend-"));
    const store = new SqliteShapeLogStore(join(dir, "shapes.db"));
    const server = await startElectricServer({
      listenHttp: false,
      store,
      snapshotProvider: {
        getRelationInfo: async (_schema: string, table: string) => (table === "posts" ? postsRel : commentsRel),
        queryTableSnapshot: async (def) => ({
          relation: def.table === "posts" ? postsRel : commentsRel,
          lsn: 10n,
          rows: rows[def.table]!.map((r) => ({ ...r })),
        }),
      },
    });
    try {
      const sql =
        "SELECT p.id, COUNT(c.id) AS cnt FROM posts p LEFT JOIN comments c ON c.post_id = p.id GROUP BY p.id";
      const url = `http://localhost/v1/query?sql=${encodeURIComponent(sql)}`;
      const first = await server.handler(new Request(`${url}&offset=-1`));
      assert.equal(first.status, 200, await first.text());
      const handle = first.headers.get("electric-handle")!;
      const offset = first.headers.get("electric-offset")!;

      const tx: CommittedTransaction = {
        xid: 20,
        lsn: 20n,
        commitTimestampUs: 20n,
        changes: [{ kind: "insert", relation: commentsRel, newRow: { id: 2, post_id: 1 } }],
      };
      const realSetLsn = store.setLastAppliedLsn.bind(store);
      store.setLastAppliedLsn = () => {
        throw sqliteError(13, "database or disk is full");
      };
      assert.throws(() => server.liveQueryManager.applyTransaction(tx), isStorageWriteError);
      store.setLastAppliedLsn = realSetLsn;
      // Postgres sends the commit again, since its position was not acknowledged.
      rows.comments!.push({ id: 2, post_id: 1 });
      await server.liveQueryManager.applyTransaction(tx);

      const follower = await server.handler(new Request(`${url}&handle=${handle}&offset=${offset}`));
      const body = await follower.text();
      if (follower.status === 200) {
        assert.match(body, /"id":1,"cnt":2/, `the follower missed the resent commit: ${body}`);
      } else {
        assert.equal(follower.status, 409, body);
        const fresh = await server.handler(new Request(`${url}&offset=-1`));
        assert.match(await fresh.text(), /"id":1,"cnt":2/);
      }
    } finally {
      await server.stop();
      store.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  const itemsRel: RelationInfo = {
    oid: 8323,
    schema: "public",
    table: "items",
    replicaIdentity: "f",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
      { name: "score", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    ],
  };
  const insertItem = (lsn: bigint, id: number, score: number): CommittedTransaction => ({
    xid: Number(lsn),
    lsn,
    commitTimestampUs: lsn,
    changes: [{ kind: "insert", relation: itemsRel, newRow: { id, score } }],
  });
  /** Applies `tx` once with the store unable to write its position, then as Postgres resends it. */
  async function failThenResend(server: RunningElectricServer, store: SqliteShapeLogStore, tx: CommittedTransaction) {
    const realSetLsn = store.setLastAppliedLsn.bind(store);
    store.setLastAppliedLsn = () => {
      throw sqliteError(13, "database or disk is full");
    };
    try {
      assert.throws(() => server.liveQueryManager.applyTransaction(tx), isStorageWriteError);
    } finally {
      store.setLastAppliedLsn = realSetLsn;
    }
    await server.liveQueryManager.applyTransaction(tx);
  }
  /** Reads a live query to up-to-date, folding its messages into key -> row and sort key. */
  async function readQuery(
    server: RunningElectricServer,
    url: string,
    rows = new Map<string, { value: RowData; sortKey?: string }>(),
    from: { handle?: string; offset: string } = { offset: "-1" }
  ) {
    let { handle, offset } = from;
    for (let page = 0; page < 20; page++) {
      const res = await server.handler(new Request(`${url}&offset=${offset}${handle ? `&handle=${handle}` : ""}`));
      const text = await res.text();
      assert.equal(res.status, 200, text);
      handle = res.headers.get("electric-handle")!;
      offset = res.headers.get("electric-offset")!;
      let upToDate = false;
      for (const m of JSON.parse(text) as Array<{ key?: string; value?: RowData; headers: Record<string, any> }>) {
        if (m.headers.control === "up-to-date") upToDate = true;
        if (!m.key) continue;
        if (m.headers.operation === "delete") {
          rows.delete(m.key);
          continue;
        }
        const prev = rows.get(m.key);
        rows.set(m.key, {
          value: { ...prev?.value, ...m.value },
          sortKey: m.headers.sort_key ?? prev?.sortKey,
        });
      }
      if (upToDate) break;
    }
    return { rows, handle, offset };
  }
  /** The ids in the order a client shows them: by sort key, then by message key. */
  const idsInOrder = (rows: Map<string, { value: RowData; sortKey?: string }>) => {
    const entries = [...rows.entries()];
    for (const [key, r] of entries) assert.equal(typeof r.sortKey, "string", `no sort key for ${key}`);
    entries.sort(([ka, a], [kb, b]) =>
      a.sortKey! < b.sortKey! ? -1 : a.sortKey! > b.sortKey! ? 1 : ka < kb ? -1 : ka > kb ? 1 : 0
    );
    return entries.map(([, r]) => r.value.id);
  };

  it("an ordered query's followers get the row a resent commit put ahead of the others", async () => {
    const rows: RowData[] = [{ id: 1, score: 10 }, { id: 2, score: 20 }, { id: 3, score: 30 }];
    const dir = mkdtempSync(join(tmpdir(), "storage-full-order-"));
    const store = new SqliteShapeLogStore(join(dir, "shapes.db"));
    const server = await startElectricServer({
      listenHttp: false,
      store,
      snapshotProvider: {
        getRelationInfo: async () => itemsRel,
        queryTableSnapshot: async () => ({ relation: itemsRel, lsn: 10n, rows: rows.map((r) => ({ ...r })) }),
      },
    });
    try {
      for (const sql of ["SELECT id, score FROM items ORDER BY score", "SELECT id, score FROM items ORDER BY score LIMIT 2"]) {
        const url = `http://localhost/v1/query?sort_keys=1&sql=${encodeURIComponent(sql)}`;
        await readQuery(server, url);
      }
      // A row ahead of the others.
      rows.push({ id: 4, score: 5 });
      await failThenResend(server, store, insertItem(20n, 4, 5));
      for (const [sql, expected] of [
        ["SELECT id, score FROM items ORDER BY score", [4, 1, 2, 3]],
        ["SELECT id, score FROM items ORDER BY score LIMIT 2", [4, 1]],
      ] as const) {
        const url = `http://localhost/v1/query?sort_keys=1&sql=${encodeURIComponent(sql)}`;
        assert.deepEqual(idsInOrder((await readQuery(server, url)).rows), expected, sql);
      }
    } finally {
      await server.stop();
      store.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("a query close to its work budget is charged for it once", async () => {
    const rows: RowData[] = [{ id: 1, score: 10 }, { id: 2, score: 20 }];
    const dir = mkdtempSync(join(tmpdir(), "storage-full-budget-"));
    const store = new SqliteShapeLogStore(join(dir, "shapes.db"));
    const server = await startElectricServer({
      listenHttp: false,
      store,
      maxQueryWorkBudget: 4,
      snapshotProvider: {
        getRelationInfo: async () => itemsRel,
        queryTableSnapshot: async () => ({ relation: itemsRel, lsn: 10n, rows: rows.map((r) => ({ ...r })) }),
      },
    });
    try {
      const url = `http://localhost/v1/query?sql=${encodeURIComponent("SELECT score, COUNT(*) AS n FROM items GROUP BY score")}`;
      const { handle } = await readQuery(server, url);
      // Each try of a commit that is not stored must not count toward the budget.
      const tx = insertItem(20n, 3, 30);
      for (let attempt = 0; attempt < 3; attempt++) {
        const realSetLsn = store.setLastAppliedLsn.bind(store);
        store.setLastAppliedLsn = () => {
          throw sqliteError(13, "database or disk is full");
        };
        try {
          assert.throws(() => server.liveQueryManager.applyTransaction(tx), isStorageWriteError);
        } finally {
          store.setLastAppliedLsn = realSetLsn;
        }
      }
      rows.push({ id: 3, score: 30 });
      await server.liveQueryManager.applyTransaction(tx);
      assert.equal(server.liveQueryManager.getByHandle(handle!)?.isInvalidated(), false, "dropped for a budget it never used");
      const result = await readQuery(server, url);
      assert.deepEqual([...result.rows.values()].map((r) => Number(r.value.score)).sort(), [10, 20, 30]);
    } finally {
      await server.stop();
      store.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("a follower at the last stored offset waits for the resent commit instead of spinning", async () => {
    const rows: RowData[] = [{ id: 1, score: 10 }];
    const dir = mkdtempSync(join(tmpdir(), "storage-full-offset-"));
    const store = new SqliteShapeLogStore(join(dir, "shapes.db"));
    const server = await startElectricServer({
      listenHttp: false,
      store,
      snapshotProvider: {
        getRelationInfo: async () => itemsRel,
        queryTableSnapshot: async () => ({ relation: itemsRel, lsn: 10n, rows: rows.map((r) => ({ ...r })) }),
      },
    });
    try {
      const url = `http://localhost/v1/query?sql=${encodeURIComponent("SELECT id, score FROM items")}`;
      const first = await readQuery(server, url);
      const inst = server.liveQueryManager.getByHandle(first.handle!)!;
      const stored = inst.getLatestOffset();
      const tx = insertItem(20n, 2, 20);
      const realSetLsn = store.setLastAppliedLsn.bind(store);
      store.setLastAppliedLsn = () => {
        throw sqliteError(13, "database or disk is full");
      };
      try {
        assert.throws(() => server.liveQueryManager.applyTransaction(tx), isStorageWriteError);
      } finally {
        store.setLastAppliedLsn = realSetLsn;
      }
      assert.equal(inst.getLatestOffset(), stored, "the log offset points past entries that were rolled back");
      // "changes" here would send an SSE follower round its loop with nothing to read.
      assert.equal(await inst.waitForChanges(stored, 50), "timeout");

      rows.push({ id: 2, score: 20 });
      await server.liveQueryManager.applyTransaction(tx);
      assert.equal(await inst.waitForChanges(stored, 50), "changes");
      const next = await readQuery(server, url, first.rows, { handle: first.handle, offset: first.offset! });
      assert.equal(next.handle, first.handle);
      assert.deepEqual([...next.rows.values()].map((r) => Number(r.value.id)).sort(), [1, 2]);
    } finally {
      await server.stop();
      store.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("with the operator state in its own SQLite file, a query is rebuilt instead of counting the commit twice", async () => {
    const rows: RowData[] = [{ id: 1, score: 10 }];
    const dir = mkdtempSync(join(tmpdir(), "storage-full-ivmfile-"));
    const store = new SqliteShapeLogStore(join(dir, "shapes.db"));
    const server = await startElectricServer({
      listenHttp: false,
      store,
      ivmSqlitePath: join(dir, "ivm.db"),
      snapshotProvider: {
        getRelationInfo: async () => itemsRel,
        queryTableSnapshot: async () => ({ relation: itemsRel, lsn: 10n, rows: rows.map((r) => ({ ...r })) }),
      },
    });
    try {
      const url = `http://localhost/v1/query?sql=${encodeURIComponent("SELECT COUNT(*) AS n FROM items")}`;
      await readQuery(server, url);
      rows.push({ id: 2, score: 20 });
      // That file commits on its own, so a rollback of the log cannot take the commit back out of it.
      await failThenResend(server, store, insertItem(20n, 2, 20));
      const counts = [...(await readQuery(server, url)).rows.values()].map((r) => Number(r.value.n));
      assert.deepEqual(counts, [2]);
    } finally {
      await server.stop();
      store.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("a compaction that runs out of room while rewriting a query's log rebuilds that query", async () => {
    const rows: RowData[] = [{ id: 1, score: 10 }, { id: 2, score: 20 }, { id: 3, score: 30 }];
    const dir = mkdtempSync(join(tmpdir(), "storage-full-compact-"));
    const store = new SqliteShapeLogStore(join(dir, "shapes.db"));
    const server = await startElectricServer({
      listenHttp: false,
      store,
      snapshotProvider: {
        getRelationInfo: async () => itemsRel,
        queryTableSnapshot: async () => ({ relation: itemsRel, lsn: 10n, rows: rows.map((r) => ({ ...r })) }),
      },
    });
    try {
      const url = `http://localhost/v1/query?sql=${encodeURIComponent("SELECT id, score FROM items")}`;
      const { handle } = await readQuery(server, url);
      let lsn = 20n;
      for (let i = 1; i <= 20; i++, lsn += 10n) {
        rows[0] = { id: 1, score: 10 + i };
        await server.liveQueryManager.applyTransaction({
          xid: Number(lsn),
          lsn,
          commitTimestampUs: lsn,
          changes: [{ kind: "update", relation: itemsRel, newRow: { ...rows[0] }, oldRow: null, keyRow: null, unchangedToastColumns: new Set() }],
        });
      }
      await server.liveQueryManager.applyTransaction({
        xid: Number(lsn),
        lsn,
        commitTimestampUs: lsn,
        changes: [{ kind: "delete", relation: itemsRel, oldRow: { id: 2, score: 20 }, keyRow: null }],
      });
      rows.splice(1, 1);

      // The log is rewritten in several commits; the volume fills up part way through.
      const realAppend = store.appendBatch.bind(store);
      let rewrote = false;
      store.appendBatch = (...args: Parameters<typeof store.appendBatch>) => {
        // The staged copy is written; the query's own log is not.
        if (args[0] !== handle) return realAppend(...args);
        rewrote = true;
        throw sqliteError(13, "database or disk is full");
      };
      try {
        server.liveQueryManager.compactAll({ purgeTombstones: true, keepTailCount: 2 });
      } finally {
        store.appendBatch = realAppend;
      }
      assert.ok(rewrote, "the compaction never rewrote the log");
      const inst = server.liveQueryManager.getByHandle(handle!);
      if (inst && !inst.isInvalidated()) {
        const res = await server.handler(new Request(`${url}&offset=-1`));
        assert.equal(res.status, 200, await res.clone().text());
      }
      const result = await readQuery(server, url);
      assert.deepEqual([...result.rows.values()].map((r) => String(r.value.id)).sort(), ["1", "3"]);
    } finally {
      await server.stop();
      store.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("a join's shared rows are not written after SQLite rolled the commit back on its own", async () => {
    const rows: Record<string, RowData[]> = { posts: [{ id: 1 }], comments: [{ id: 1, post_id: 1 }] };
    const dir = mkdtempSync(join(tmpdir(), "storage-full-lost-"));
    const store = new SqliteShapeLogStore(join(dir, "shapes.db"));
    const server = await startElectricServer({
      listenHttp: false,
      store,
      snapshotProvider: {
        getRelationInfo: async (_schema: string, table: string) => (table === "posts" ? postsRel : commentsRel),
        queryTableSnapshot: async (def) => ({
          relation: def.table === "posts" ? postsRel : commentsRel,
          lsn: 10n,
          rows: rows[def.table]!.map((r) => ({ ...r })),
        }),
      },
    });
    try {
      const sql =
        "SELECT p.id, COUNT(c.id) AS cnt FROM posts p LEFT JOIN comments c ON c.post_id = p.id GROUP BY p.id";
      const url = `http://localhost/v1/query?sql=${encodeURIComponent(sql)}`;
      const first = await readQuery(server, url);
      const inst = server.liveQueryManager.getByHandle(first.handle!)!;
      const tx: CommittedTransaction = {
        xid: 20,
        lsn: 20n,
        commitTimestampUs: 20n,
        changes: [{ kind: "insert", relation: commentsRel, newRow: { id: 2, post_id: 1 } }],
      };
      // SQLite rolls back the whole transaction itself after SQLITE_FULL or an I/O error.
      const realApply = inst.applyTransaction.bind(inst);
      inst.applyTransaction = (() => {
        store.getSharedSqliteHandle().db.exec("ROLLBACK");
        throw sqliteError(13, "database or disk is full");
      }) as typeof inst.applyTransaction;
      assert.throws(() => server.liveQueryManager.applyTransaction(tx), isStorageWriteError);
      inst.applyTransaction = realApply;
      rows.comments!.push({ id: 2, post_id: 1 });
      await server.liveQueryManager.applyTransaction(tx);
      // The query was kept (a storage failure is not its fault) and its followers carry on.
      const followed = await readQuery(server, url, first.rows, first);
      assert.equal(followed.handle, first.handle);
      assert.deepEqual([...followed.rows.values()].map((r) => Number(r.value.cnt)), [2]);
      // A new query joins against the same shared comment rows.
      const other = `http://localhost/v1/query?sql=${encodeURIComponent(`${sql.replace("GROUP BY", "WHERE p.id > 0 GROUP BY")}`)}`;
      const second = await readQuery(server, other);
      assert.deepEqual([...second.rows.values()].map((r) => Number(r.value.cnt)), [2], "comment 2 is in the shared rows twice");
    } finally {
      await server.stop();
      store.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("a snapshot still loading gets it once", async () => {
    const rows: RowData[] = [{ id: 1, score: 10 }];
    let hold: Promise<void> | undefined;
    let snapshotStarted: () => void = () => {};
    const dir = mkdtempSync(join(tmpdir(), "storage-full-inflight-"));
    const store = new SqliteShapeLogStore(join(dir, "shapes.db"));
    const server = await startElectricServer({
      listenHttp: false,
      store,
      snapshotProvider: {
        getRelationInfo: async () => itemsRel,
        async queryTableSnapshot() {
          const snapshotRows = rows.map((r) => ({ ...r }));
          if (hold) {
            snapshotStarted();
            await hold;
          }
          return { relation: itemsRel, lsn: 10n, rows: snapshotRows };
        },
      },
    });
    try {
      let release: () => void = () => {};
      hold = new Promise<void>((resolve) => (release = resolve));
      const started = new Promise<void>((resolve) => (snapshotStarted = resolve));
      const url = `http://localhost/v1/query?sql=${encodeURIComponent("SELECT COUNT(*) AS n FROM items")}`;
      const loading = readQuery(server, url);
      await started;
      // The commit arrives while the snapshot runs, fails to store, and is sent again.
      rows.push({ id: 2, score: 20 });
      await failThenResend(server, store, insertItem(20n, 2, 20));
      release();
      const { rows: result } = await loading;
      assert.deepEqual([...result.values()].map((r) => Number(r.value.n)), [2]);
    } finally {
      await server.stop();
      store.close();
      rmSync(dir, { recursive: true, force: true });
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
  const events: import("../src/server-events.ts").SlipstreamEvent[] = [];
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
      allowUnauthenticatedSync: true,
      auth: { onEvent: (event) => events.push(event) },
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
    assert.deepEqual(events.filter(e => e.type === "storage_error").map(e => e.source), ["replication"]);
    assert.deepEqual(events.filter(e => e.type.startsWith("replication_") && e.type !== "replication_lag")
      .map(e => e.type), ["replication_disconnected", "replication_reconnected"]);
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
