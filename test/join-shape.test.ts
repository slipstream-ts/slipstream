/**
 * Join shapes: the maintenance loop of one shape (`src/join/join-shape.ts`), driven with a
 * scripted query runner so that timing-dependent paths can be tested exactly.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { JoinShapeManager } from "../src/join/join-manager.ts";
import { JoinShape, type JoinShapeHost } from "../src/join/join-shape.ts";
import { JoinPlan, type JoinTableCatalog, type SqlStatement } from "../src/join/plan.ts";
import type { JoinQueryRunner, JoinQuerySession, JoinResultRow } from "../src/join/runner.ts";
import { JoinQueryError, parseJoinQuery } from "../src/join/sql.ts";
import { PostgresQueryError } from "../src/pg/wire.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
import type { CommittedTransaction, RelationColumn, RelationInfo, WalChange } from "../src/types.ts";

function column(name: string, typeName: string, pkIndex?: number): RelationColumn {
  return { name, typeOid: 0, typeName, typeMod: -1, isKey: pkIndex !== undefined, pkIndex };
}

function table(name: string, oid: number, columns: RelationColumn[]): JoinTableCatalog {
  const relation: RelationInfo = { oid, schema: "public", table: name, replicaIdentity: "f", columns };
  return { relation, sqlTypes: new Map(columns.map((c) => [c.name, c.typeName])) };
}

const TODOS = table("todos", 1, [column("id", "int4", 0), column("user_id", "int4"), column("title", "text")]);
const USERS = table("users", 2, [column("id", "int4", 0), column("name", "text"), column("bio", "text")]);
const QUERY = `SELECT t.id, t.title, u.name FROM todos t JOIN users u ON u.id = t.user_id`;

type Script = (statement: SqlStatement) => JoinResultRow[] | Promise<JoinResultRow[]>;

function setup(
  script: Script,
  limits: { maxRows?: number; batchSize?: number; store?: MemoryShapeLogStore } = {}
) {
  const statements: SqlStatement[] = [];
  const failures: Error[] = [];
  /** Rows handed over batch by batch, as a portal would: reading stops when a batch is refused. */
  const handed = { rows: 0 };
  let latestLsn = 100n;
  const session: JoinQuerySession = {
    lsn: 100n,
    pgSnapshot: { xmin: 50n, xmax: 60n, xipList: [55n] },
    async query(statement) {
      statements.push(statement);
      return script(statement);
    },
    async queryBatches(statement, batchSize, onBatch) {
      statements.push(statement);
      const rows = await script(statement);
      for (let at = 0; at < rows.length || at === 0; at += batchSize) {
        const batch = rows.slice(at, at + batchSize);
        handed.rows += batch.length;
        await onBatch(batch);
      }
    },
  };
  const runner: JoinQueryRunner = {
    read: (fn) => fn(session),
    close: async () => {},
  };
  const host: JoinShapeHost = {
    runner,
    store: limits.store ?? new MemoryShapeLogStore(),
    snapshotBatchSize: limits.batchSize ?? 100,
    autoCompactThreshold: 0,
    autoCompactKeepTail: 0,
    retryDelayMs: 1,
    maxRows: limits.maxRows ?? 0,
    latestTransactionLsn: () => latestLsn,
    fail: (_shape, error) => failures.push(error),
  };
  const shape = new JoinShape({
    plan: new JoinPlan(parseJoinQuery(QUERY), [TODOS, USERS], undefined),
    replica: "default",
    handle: "h1",
    host,
    source: { sql: QUERY, params: undefined },
  });
  const tx = (xid: number, lsn: bigint, changes: WalChange[]): CommittedTransaction => {
    latestLsn = lsn;
    return { xid, lsn, commitTimestampUs: 0n, changes };
  };
  const note = (xid: number, lsn: bigint, changes: WalChange[]) =>
    shape.noteTransaction(tx(xid, lsn, changes), changes as never);
  return { shape, statements, failures, note, handed, store: host.store };
}

const isSnapshot = (s: SqlStatement) => !s.sql.includes("DISTINCT") && !s.sql.includes("ANY(");
const isProbe = (s: SqlStatement) => s.sql.includes("SELECT DISTINCT");
const isRequery = (s: SqlStatement) => s.sql.includes("ANY(");
const row = (id: string, title: string, name: string, uid: string): JoinResultRow => ({
  c0: id,
  c1: title,
  c2: name,
  c3: uid,
});
const renameUser = (id: string, from: string, to: string): WalChange => ({
  kind: "update",
  relation: USERS.relation,
  oldRow: { id, name: from, bio: null },
  keyRow: null,
  newRow: { id, name: to, bio: null },
  unchangedToastColumns: new Set(),
});

describe("join shapes: maintenance loop", () => {
  it("applies what commits during the first snapshot and skips what the snapshot already holds", async () => {
    let releaseSnapshot!: () => void;
    const gate = new Promise<void>((resolve) => (releaseSnapshot = resolve));
    const { shape, statements, note } = setup(async (statement) => {
      if (isSnapshot(statement)) {
        await gate;
        return [row("10", "milk", "ann", "1"), row("11", "tea", "bob", "2")];
      }
      if (isProbe(statement)) return [{ r0: "11" }];
      return [row("11", "tea", "BOB", "2")];
    });

    const ready = shape.initialize();
    // xid 40 committed before the snapshot was taken, so the snapshot rows already include it.
    note(40, 90n, [renameUser("1", "al", "ann")]);
    // xid 55 was still running when the snapshot was taken, so its change is missing from it.
    note(55, 120n, [renameUser("2", "bob", "BOB")]);
    releaseSnapshot();
    await ready;
    await shape.whenSettled(120n);

    const probes = statements.filter(isProbe);
    assert.equal(probes.length, 1, "only the transaction the snapshot missed is looked at");
    assert.deepEqual(probes[0]!.params, ["2"]);
    assert.deepEqual(statements.filter(isRequery)[0]!.params, [["11"]]);
    const names = shape.currentRows().map((r) => r.name).sort();
    assert.deepEqual(names, ["BOB", "ann"]);
    assert.equal(shape.settledLsn, 120n);
  });

  it("does no work for updates that change nothing the query reads", async () => {
    const { shape, statements, note } = setup((statement) =>
      isSnapshot(statement) ? [row("10", "milk", "ann", "1")] : []
    );
    await shape.initialize();
    const before = statements.length;
    note(70, 130n, [
      {
        kind: "update",
        relation: USERS.relation,
        oldRow: { id: "1", name: "ann", bio: "old" },
        keyRow: null,
        newRow: { id: "1", name: "ann", bio: "new" },
        unchangedToastColumns: new Set(),
      },
    ]);
    assert.equal(shape.isBusy, false);
    assert.equal(statements.length, before);
  });

  it("removes the rows of a root row that left the join", async () => {
    const { shape, note } = setup((statement) =>
      isSnapshot(statement) ? [row("10", "milk", "ann", "1"), row("11", "tea", "ann", "1")] : []
    );
    await shape.initialize();
    note(70, 130n, [
      { kind: "delete", relation: TODOS.relation, oldRow: { id: "10", user_id: "1", title: "milk" }, keyRow: null },
    ]);
    await shape.whenSettled(130n);
    assert.deepEqual(shape.currentRows().map((r) => r.id), ["11"]);
  });

  it("retries after a dropped connection and reports a rejected query", async () => {
    let attempts = 0;
    const flaky = setup((statement) => {
      if (isSnapshot(statement)) return [row("10", "milk", "ann", "1")];
      if (isProbe(statement) && attempts++ < 2) throw new Error("socket closed");
      return isProbe(statement) ? [{ r0: "10" }] : [row("10", "milk", "ANN", "1")];
    });
    await flaky.shape.initialize();
    flaky.note(70, 130n, [renameUser("1", "ann", "ANN")]);
    await flaky.shape.whenSettled(130n);
    assert.equal(attempts, 3);
    assert.deepEqual(flaky.failures, []);
    assert.equal(flaky.shape.currentRows()[0]!.name, "ANN");

    const rejected = setup((statement) => {
      if (isSnapshot(statement)) return [row("10", "milk", "ann", "1")];
      throw new PostgresQueryError({ C: "22012", M: "division by zero" });
    });
    await rejected.shape.initialize();
    rejected.note(70, 130n, [renameUser("1", "ann", "ANN")]);
    await new Promise((r) => setTimeout(r, 20));
    assert.equal(rejected.failures.length, 1, "handed to the host, which invalidates the shape");
    assert.match(rejected.failures[0]!.message, /division by zero/);
  });

  it("refuses a result that is larger than the row limit", async () => {
    const { shape } = setup(
      (statement) =>
        isSnapshot(statement) ? [row("10", "a", "ann", "1"), row("11", "b", "ann", "1")] : [],
      { maxRows: 1 }
    );
    await assert.rejects(
      shape.initialize(),
      (err: unknown) => err instanceof JoinQueryError && /more than 1 rows/.test(err.message)
    );
  });

  it("stops reading a refresh that would push the shape over the row limit", async () => {
    let delivered = 0;
    const { shape, failures, note, handed } = setup(
      (statement) => {
        if (isSnapshot(statement)) return [row("10", "milk", "ann", "1")];
        if (isProbe(statement)) return [{ r0: "10" }];
        delivered++;
        return Array.from({ length: 9 }, (_, i) => row("10", "milk", "ANN", String(i + 1)));
      },
      { maxRows: 2, batchSize: 1 }
    );
    await shape.initialize();
    const before = handed.rows;
    note(70, 130n, [renameUser("1", "ann", "ANN")]);
    await new Promise((r) => setTimeout(r, 20));
    assert.equal(delivered, 1, "not retried: the result will not get smaller");
    // One probe row, then the re-query is given up at the third of its nine rows.
    assert.equal(handed.rows - before, 1 + 3, "the rest of the result was never read");
    assert.equal(failures.length, 1);
    assert.match(failures[0]!.message, /more than 2 rows/);
    assert.equal(shape.currentRows().length, 1, "nothing from the oversized result was stored");
  });

  it("continues a stored shape with the difference only, and with what commits meanwhile", async () => {
    // First process: three rows, then a change that is noted but never applied.
    const first = setup((statement) => {
      if (isSnapshot(statement)) {
        return [row("10", "milk", "ann", "1"), row("11", "eggs", "ann", "1"), row("12", "tea", "bob", "2")];
      }
      if (isProbe(statement)) return [{ r0: "10" }, { r0: "11" }];
      return [row("10", "milk", "ANN", "1"), row("11", "eggs", "ANN", "1")];
    });
    await first.shape.initialize();
    const offsetBefore = first.shape.instance.currentOffset;
    const store = first.store as MemoryShapeLogStore;
    const entriesBefore = store.getEntryCount("h1");
    first.note(70, 130n, [renameUser("1", "ann", "ANN")]);
    assert.equal(first.statements.filter(isProbe).length, 1, "the work had started");
    first.shape.stop();
    await new Promise((r) => setTimeout(r, 5));
    assert.equal(store.getEntryCount("h1"), entriesBefore, "a stopped shape writes nothing more");
    assert.deepEqual(first.failures, [], "and being cut off is not a failure");

    // Second process, same store and handle. While it was away: 10 changed, 11 went, 13 came.
    let releaseQuery!: () => void;
    const gate = new Promise<void>((resolve) => (releaseQuery = resolve));
    const second = setup(
      async (statement) => {
        if (isSnapshot(statement)) {
          await gate;
          return [row("10", "milk", "ANN", "1"), row("12", "tea", "bob", "2"), row("13", "jam", "bob", "2")];
        }
        if (isProbe(statement)) return [{ r0: "12" }, { r0: "13" }];
        return [row("12", "tea", "BOB", "2"), row("13", "jam", "BOB", "2")];
      },
      { store }
    );
    const ready = second.shape.recover();
    // Replayed from the WAL, and already part of what the query returns.
    second.note(45, 130n, [renameUser("1", "ann", "ANN")]);
    second.note(40, 140n, [renameUser("2", "bo", "bob")]);
    // Still running when the query took its snapshot: applied afterwards.
    second.note(55, 150n, [renameUser("2", "bob", "BOB")]);
    releaseQuery();
    await ready;

    const afterReconcile = store.readAfter("h1", offsetBefore, 100).entries;
    assert.deepEqual(
      afterReconcile.map((m) => `${m.headers.operation} ${m.key.split("/")[1]}`).sort(),
      [`delete "11"`, `insert "13"`, `update "10"`]
    );
    assert.deepEqual(
      afterReconcile.map((m) => m.headers.txids ?? []),
      [[], [], []],
      "the difference carries no invented transaction id"
    );
    assert.equal(second.shape.instance.handle, "h1");

    await second.shape.whenSettled(150n);
    const probes = second.statements.filter(isProbe);
    assert.equal(probes.length, 1, "only the transaction the query missed is looked at");
    assert.deepEqual(probes[0]!.params, ["2"]);
    assert.deepEqual(
      second.shape.currentRows().map((r) => `${r.id} ${r.name}`).sort(),
      ["10 ANN", "12 BOB", "13 BOB"]
    );
    assert.equal(store.getEntryCount("h1"), entriesBefore + 5);
    assert.deepEqual(second.failures, []);
  });

  it("refuses to continue a shape that is not in the store", async () => {
    const { shape } = setup(() => []);
    await assert.rejects(shape.recover(), /incomplete/);
  });

  it("builds a shape again when a TRUNCATE lands during its first snapshot", async () => {
    let snapshots = 0;
    let manager!: JoinShapeManager;
    const session: JoinQuerySession = {
      lsn: 100n,
      pgSnapshot: { xmin: 50n, xmax: 60n, xipList: [] },
      async query(statement) {
        if (!statement.sql.includes("pg_attribute")) return [];
        return [TODOS, USERS].flatMap((t) =>
          t.relation.columns.map((c) => ({
            rel: String(t.relation.oid),
            name: c.name,
            type: c.typeName,
          }))
        );
      },
      async queryBatches(_statement, _batchSize, onBatch) {
        if (snapshots++ === 0) {
          manager.applyTransaction({
            xid: 70,
            lsn: 130n,
            commitTimestampUs: 0n,
            changes: [
              { kind: "truncate", relations: [USERS.relation], cascade: false, restartIdentity: false },
            ],
          });
        }
        await onBatch(snapshots === 1 ? [row("10", "milk", "ann", "1")] : []);
      },
    };
    manager = new JoinShapeManager({
      runner: { read: (fn) => fn(session), close: async () => {} },
      snapshotProvider: {
        getRelationInfo: async (_schema: string, name: string) =>
          [TODOS, USERS].find((t) => t.relation.table === name)?.relation ?? null,
      } as never,
      store: new MemoryShapeLogStore(),
    });

    const shape = await manager.prepare(QUERY, undefined, "default");
    assert.equal(snapshots, 2);
    assert.equal(shape.isInvalidated, false);
    assert.deepEqual(shape.currentRows(), []);
    assert.equal(manager.shapeCount, 1);
    assert.equal(await manager.prepare(QUERY, undefined, "default"), shape);
    await manager.close();
  });

  function scriptedManager(
    options: {
      store?: MemoryShapeLogStore;
      persistent?: boolean;
      publication?: { addShape: (handle: string) => Promise<void>; removeShape: (handle: string) => Promise<void> };
      rows?: () => JoinResultRow[];
    } = {}
  ): JoinShapeManager {
    const session: JoinQuerySession = {
      lsn: 100n,
      pgSnapshot: { xmin: 50n, xmax: 60n, xipList: [] },
      async query(statement) {
        if (!statement.sql.includes("pg_attribute")) return [];
        return [TODOS, USERS].flatMap((t) =>
          t.relation.columns.map((c) => ({
            rel: String(t.relation.oid),
            name: c.name,
            type: c.typeName,
          }))
        );
      },
      async queryBatches(_statement, _batchSize, onBatch) {
        await onBatch(options.rows?.() ?? [row("10", "milk", "ann", "1")]);
      },
    };
    return new JoinShapeManager({
      runner: { read: (fn) => fn(session), close: async () => {} },
      snapshotProvider: {
        getRelationInfo: async (_schema: string, name: string) =>
          [TODOS, USERS].find((t) => t.relation.table === name)?.relation ?? null,
      } as never,
      publicationManager: options.publication as never,
      store: options.store ?? new MemoryShapeLogStore(),
      persistent: options.persistent,
    });
  }

  it("leaves nothing behind in the publication when a shape cannot be published", async () => {
    const added: string[] = [];
    const removed: string[] = [];
    let failing = true;
    const manager = scriptedManager({
      publication: {
        addShape: async (handle) => {
          added.push(handle);
          if (failing) throw new Error("connection lost");
        },
        removeShape: async (handle) => {
          removed.push(handle);
        },
      },
    });
    for (let i = 0; i < 3; i++) {
      await assert.rejects(manager.prepare(QUERY, undefined, "default"), /connection lost/);
    }
    assert.equal(added.length, 3);
    assert.deepEqual(removed, added, "every failed attempt gave its claim back");
    assert.equal(manager.shapeCount, 0);

    failing = false;
    const shape = await manager.prepare(QUERY, undefined, "default");
    assert.deepEqual(removed.length, 3);
    await manager.close();
    assert.equal(removed[3], shape.handle, "a store that ends with the process is cleaned up");
  });

  it("brings stored shapes back under their handles when the store outlives the manager", async () => {
    const store = new MemoryShapeLogStore();
    const first = scriptedManager({ store, persistent: true });
    const shape = await first.prepare(QUERY, undefined, "default");
    await first.close();
    assert.deepEqual(store.listHandles(), [shape.handle], "closing kept the shape");

    const claimed: string[] = [];
    const removed: string[] = [];
    const second = scriptedManager({
      store,
      persistent: true,
      rows: () => [row("10", "milk", "ANN", "1"), row("11", "tea", "bob", "2")],
      publication: {
        addShape: async (handle) => {
          claimed.push(handle);
        },
        removeShape: async (handle) => {
          removed.push(handle);
        },
      },
    });
    assert.deepEqual(claimed, [shape.handle], "tables are claimed before anything else happens");
    assert.equal(second.shapeCount, 0, "not served until reconciled");

    // A request that arrives meanwhile waits for the stored shape instead of making a new one.
    const again = await second.prepare(QUERY, undefined, "default");
    assert.equal(again.handle, shape.handle);
    assert.equal(second.getByHandle(shape.handle), again);
    assert.deepEqual(again.currentRows().map((r) => `${r.id} ${r.name}`).sort(), ["10 ANN", "11 bob"]);
    assert.deepEqual(store.listHandles(), [shape.handle]);
    assert.deepEqual(removed, []);
    await second.close();
    assert.deepEqual(store.listHandles(), [shape.handle]);

    // A third process finds the query changed under it (the table lost a column): given up.
    const errors: string[] = [];
    const third = new JoinShapeManager({
      runner: {
        read: (fn) =>
          fn({
            lsn: 100n,
            pgSnapshot: { xmin: 50n, xmax: 60n, xipList: [] },
            query: async () => [],
            queryBatches: async () => {},
          }),
        close: async () => {},
      },
      snapshotProvider: {
        getRelationInfo: async (_schema: string, name: string) =>
          name === "users"
            ? { ...USERS.relation, columns: USERS.relation.columns.filter((c) => c.name !== "name") }
            : TODOS.relation,
      } as never,
      store,
      persistent: true,
      onShapeError: (_handle, error) => errors.push(error.message),
    });
    await third.whenRecovered();
    assert.deepEqual(store.listHandles(), []);
    assert.equal(third.getByHandle(shape.handle), undefined);
    assert.equal(errors.length, 1);
    await third.close();
  });

  it("refuses to guess when an update arrives without the previous row", async () => {
    const { shape, note } = setup((statement) =>
      isSnapshot(statement) ? [row("10", "milk", "ann", "1")] : []
    );
    await shape.initialize();
    assert.throws(
      () =>
        note(70, 130n, [
          {
            kind: "update",
            relation: USERS.relation,
            oldRow: null,
            keyRow: null,
            newRow: { id: "1", name: "x", bio: null },
            unchangedToastColumns: new Set(),
          },
        ]),
      (err: unknown) => err instanceof JoinQueryError && /REPLICA IDENTITY FULL/.test(err.message)
    );
  });
});
