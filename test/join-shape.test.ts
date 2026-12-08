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
import type {
  CommittedTransaction,
  PgSnapshot,
  RelationColumn,
  RelationInfo,
  WalChange,
} from "../src/types.ts";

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
  limits: {
    maxRows?: number;
    maxAffectedRoots?: number;
    batchSize?: number;
    store?: MemoryShapeLogStore;
  } = {}
) {
  const statements: SqlStatement[] = [];
  const failures: Error[] = [];
  /** Rows handed over batch by batch, as a portal would: reading stops when a batch is refused. */
  const handed = { rows: 0 };
  let latestLsn = 100n;
  /** What the replication stream has delivered and no query is known to include yet. */
  const delivered: number[] = [];
  const session: JoinQuerySession & { pgSnapshot: PgSnapshot } = {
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
    maxAffectedRoots: limits.maxAffectedRoots ?? 50_000,
    unconfirmedXids: () => delivered.slice(),
    confirmSnapshot: () => {},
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
  return { shape, statements, failures, note, handed, store: host.store, delivered, session };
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
      // The second snapshot is taken after transaction 70, the TRUNCATE, and includes it.
      get pgSnapshot() {
        return snapshots === 0
          ? { xmin: 50n, xmax: 60n, xipList: [] }
          : { xmin: 80n, xmax: 80n, xipList: [] };
      },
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
      /** The snapshot each query session gets. Called once per session. */
      snapshot?: () => PgSnapshot;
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
      runner: {
        read: (fn) => fn(options.snapshot ? { ...session, pgSnapshot: options.snapshot() } : session),
        close: async () => {},
      },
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

  it("compares against one full query when a change reaches more root rows than it may hold", async () => {
    let full = 0;
    const { shape, statements, failures, note, handed } = setup(
      (statement) => {
        if (isProbe(statement)) {
          // The user is joined to far more todos than the query's result holds.
          return Array.from({ length: 40 }, (_, i) => ({ r0: String(10 + i) }));
        }
        if (isSnapshot(statement)) {
          return ++full === 1
            ? [row("10", "milk", "ann", "1"), row("11", "tea", "ann", "1")]
            : [row("10", "milk", "ANN", "1"), row("12", "jam", "ANN", "1")];
        }
        return [];
      },
      { maxAffectedRoots: 5, batchSize: 2 }
    );
    await shape.initialize();
    const before = handed.rows;
    note(70, 130n, [renameUser("1", "ann", "ANN")]);
    await shape.whenSettled(130n);

    assert.deepEqual(failures, []);
    assert.equal(statements.filter(isRequery).length, 0, "no root-by-root query was built");
    assert.equal(full, 2, "one full query instead");
    // The probe is given up at the batch that takes it past 5 root rows, then 2 rows are read.
    assert.equal(handed.rows - before, 6 + 2, "the other 34 probe rows were never read");
    const rows = shape.currentRows().map((r) => `${r.id}:${r.title}:${r.name}`).sort();
    assert.deepEqual(rows, ["10:milk:ANN", "12:jam:ANN"], "updated, inserted and deleted");
    assert.equal(shape.settledLsn, 130n);
  });

  it("does not follow a transaction row by row once it changes more rows than it may hold", async () => {
    let full = 0;
    let releaseProbe!: () => void;
    const gate = new Promise<void>((resolve) => (releaseProbe = resolve));
    const { shape, statements, failures, note } = setup(
      async (statement) => {
        if (isProbe(statement)) {
          await gate;
          return [];
        }
        if (!isSnapshot(statement)) return [];
        return ++full === 1
          ? [row("10", "milk", "ann", "1")]
          : [row("10", "milk", "ann2", "1"), row("23", "t23", "ann2", "1")];
      },
      { maxAffectedRoots: 3 }
    );
    await shape.initialize();
    // A small change starts a pass, which waits on its probe.
    note(70, 130n, [renameUser("1", "ann", "ann1")]);
    // Meanwhile a transaction inserts more rows than the shape may remember one by one...
    const inserts: WalChange[] = Array.from({ length: 8 }, (_, i) => ({
      kind: "insert",
      relation: TODOS.relation,
      newRow: { id: String(20 + i), user_id: i === 3 ? "1" : "99", title: `t${20 + i}` },
    }));
    note(71, 131n, inserts);
    // ...and whatever follows adds nothing to remember: the full query covers it too.
    note(72, 132n, [renameUser("1", "ann1", "ann2")]);
    releaseProbe();
    await shape.whenSettled(132n);

    assert.deepEqual(failures, []);
    assert.equal(statements.filter(isProbe).length, 1, "only the first, small change is probed");
    assert.equal(statements.filter(isRequery).length, 0);
    assert.equal(full, 2, "one full query for everything after it");
    const rows = shape.currentRows().map((r) => `${r.id}:${r.name}`).sort();
    assert.deepEqual(rows, ["10:ann2", "23:ann2"]);
  });

  it("keeps only the labels of what commits during a first snapshot once that is too much", async () => {
    for (const missedBySnapshot of [true, false]) {
      let releaseSnapshot!: () => void;
      const gate = new Promise<void>((resolve) => (releaseSnapshot = resolve));
      let full = 0;
      const { shape, statements, failures, note } = setup(
        async (statement) => {
          if (!isSnapshot(statement)) return [];
          if (++full === 1) {
            await gate;
            return [row("10", "milk", "ann", "1")];
          }
          return [row("10", "milk", "ann", "1"), row("21", "t21", "ann", "1")];
        },
        { maxAffectedRoots: 3 }
      );
      const ready = shape.initialize();
      const inserts = (from: number): WalChange[] =>
        Array.from({ length: 3 }, (_, i) => ({
          kind: "insert",
          relation: TODOS.relation,
          newRow: { id: String(from + i), user_id: "1", title: `t${from + i}` },
        }));
      // xid 40 and 41 are in the snapshot (xmin 50). xid 55 was still running when it was taken.
      note(40, 90n, inserts(20));
      note(missedBySnapshot ? 55 : 41, 120n, inserts(30));
      releaseSnapshot();
      await ready;
      await shape.whenSettled(120n);

      assert.deepEqual(failures, []);
      assert.equal(statements.filter(isRequery).length, 0);
      if (missedBySnapshot) {
        assert.equal(full, 2, "a transaction the snapshot missed is settled with one full query");
        assert.deepEqual(shape.currentRows().map((r) => r.id).sort(), ["10", "21"]);
      } else {
        assert.equal(full, 1, "the snapshot holds everything that was noted");
        assert.deepEqual(shape.currentRows().map((r) => r.id), ["10"]);
      }
    }
  });

  it("does not query for a commit before Postgres shows it", async () => {
    // Postgres delivers a commit as soon as its WAL record is flushed, a moment before queries
    // can see the transaction. A query in that moment returns the rows as they were.
    for (const wide of [false, true]) {
      let full = 0;
      const { shape, statements, failures, note, delivered, session } = setup(
        (statement) => {
          if (isProbe(statement)) return [{ r0: "10" }];
          if (isSnapshot(statement) && ++full === 1) return [row("10", "milk", "ann", "1")];
          return [row("10", "milk", "ANN", "1")];
        },
        { maxAffectedRoots: wide ? 0 : 50_000 }
      );
      await shape.initialize();
      const before = statements.length;

      delivered.push(70);
      // Transaction 70 is delivered while Postgres still lists it as running.
      session.pgSnapshot = { xmin: 50n, xmax: 80n, xipList: [70n] };
      note(70, 130n, [renameUser("1", "ann", "ANN")]);
      await new Promise((r) => setTimeout(r, 30));
      assert.equal(statements.length, before, "no query ran under a snapshot that lacks the commit");
      assert.equal(shape.isBusy, true);
      assert.ok(shape.settledLsn < 130n, "and the shape does not claim to be up to date");

      session.pgSnapshot = { xmin: 80n, xmax: 80n, xipList: [] };
      await shape.whenSettled(130n);
      assert.deepEqual(failures, []);
      assert.deepEqual(shape.currentRows().map((r) => r.name), ["ANN"]);
      assert.equal(statements.filter(isProbe).length, wide ? 0 : 1, "queried once, afterwards");
    }
  });

  it("never puts a change behind a position clients were told the log is complete to", async () => {
    // What a live stream is told after reading everything, and continues from: the shape's last
    // seen position, or one past the transaction of the last entry (`serveLiveSse`).
    const toldPosition = (shape: JoinShape): bigint => {
      let told = shape.instance.lastSeenLsn;
      const [tx, op] = shape.instance.currentOffset.split("_").map((part) => BigInt(part));
      const pastLatest = op! > 0n ? tx! + 1n : tx!;
      if (pastLatest > told) told = pastLatest;
      return told;
    };
    const namesAfter = (store: MemoryShapeLogStore, position: bigint): string[] =>
      store
        .readAfter("h1", `${position}_0` as never, 100)
        .entries.map((m) => String((m.value as { name?: string }).name));
    const script = (names: string[]) => {
      let requery = 0;
      return (statement: SqlStatement) => {
        if (isSnapshot(statement)) return [row("10", "milk", names[0]!, "1")];
        if (isProbe(statement)) return [{ r0: "10" }];
        return [row("10", "milk", names[++requery]!, "1")];
      };
    };

    // Postgres reports WAL position 200 with a snapshot that still lists transaction 55 as
    // running, although its commit record at 150 is already written and delivered. A later
    // commit that does not touch the shape was delivered too.
    {
      const { shape, note, session, store, delivered } = setup(script(["ann", "ANN"]));
      (session as { lsn: bigint }).lsn = 200n;
      // Holds the first snapshot back until the commits below are noted.
      delivered.push(58);
      session.pgSnapshot = { xmin: 50n, xmax: 60n, xipList: [55n, 58n] };
      const ready = shape.initialize();
      note(55, 150n, [renameUser("1", "ann", "ANN")]);
      note(56, 190n, []);
      session.pgSnapshot = { xmin: 50n, xmax: 60n, xipList: [55n] };
      await ready;
      const told = toldPosition(shape);
      assert.equal(told, 149n, "the first snapshot is complete up to just before that commit");
      await shape.whenSettled(190n);
      assert.deepEqual(namesAfter(store as MemoryShapeLogStore, told), ["ANN"]);
      assert.equal(shape.instance.currentOffset, "150_0", "under the commit's own position");
    }

    // The position reported with a snapshot is not told when less than that was delivered:
    // a commit written before it can still arrive.
    {
      const { shape, note, session, store } = setup(script(["ann", "ANN"]));
      (session as { lsn: bigint }).lsn = 200n;
      await shape.initialize();
      const told = toldPosition(shape);
      assert.equal(told, 100n, "the last delivered commit");
      note(55, 150n, [renameUser("1", "ann", "ANN")]);
      await shape.whenSettled(150n);
      assert.deepEqual(namesAfter(store as MemoryShapeLogStore, told), ["ANN"]);
      assert.equal(shape.instance.currentOffset, "150_0");
    }

    // Should a change ever be labelled at or before a told position all the same, it goes just
    // past what was told. Twice in a row, so that the second meets entries at such a position.
    for (const lsn of [150n, 200n]) {
      const { shape, note, session, store, failures } = setup(script(["ann", "ANN", "Ann"]));
      (session as { lsn: bigint }).lsn = 200n;
      note(40, 200n, []);
      await shape.initialize();
      let told = toldPosition(shape);
      assert.equal(told, 200n);
      note(55, lsn, [renameUser("1", "ann", "ANN")]);
      await shape.whenSettled(lsn);
      assert.deepEqual(namesAfter(store as MemoryShapeLogStore, told), ["ANN"], `commit at ${lsn}`);

      told = toldPosition(shape);
      note(61, lsn + 1n, [renameUser("1", "ANN", "Ann")]);
      await shape.whenSettled(lsn + 1n);
      assert.deepEqual(namesAfter(store as MemoryShapeLogStore, told), ["Ann"], `next commit`);
      assert.deepEqual(failures, []);
    }

    // After a restart, the query that brings the stored shape up to date runs at 200. A commit
    // at 150 that it does not include arrives afterwards. With a difference to log, that goes
    // past 200, where clients of the earlier process may have been, and the commit's change
    // after it.
    for (const changedWhileAway of [false, true]) {
      const first = setup(script(["ann"]));
      await first.shape.initialize();
      first.shape.stop();
      const store = first.store as MemoryShapeLogStore;

      const second = setup(script([changedWhileAway ? "anne" : "ann", "ANN"]), { store });
      (second.session as { lsn: bigint }).lsn = 200n;
      await second.shape.recover();
      const told = toldPosition(second.shape);
      if (changedWhileAway) {
        assert.deepEqual(namesAfter(store, 200n), ["anne"], "the difference is past the query");
      } else {
        assert.equal(told, 100n, "nothing is told past the last delivered commit");
      }
      second.note(55, 150n, [renameUser("1", "ann", "ANN")]);
      await second.shape.whenSettled(150n);
      assert.deepEqual(
        namesAfter(store, told),
        ["ANN"],
        `changed while away: ${changedWhileAway}`
      );
      assert.deepEqual(second.failures, []);
    }

    // When that commit has been delivered by the time the query is done, the query is run again
    // once the commit is visible, so the difference includes it and nothing is logged out of
    // order.
    {
      const first = setup(script(["ann"]));
      await first.shape.initialize();
      first.shape.stop();
      const store = first.store as MemoryShapeLogStore;

      let full = 0;
      let releaseQuery!: () => void;
      const gate = new Promise<void>((resolve) => (releaseQuery = resolve));
      const second = setup(
        async (statement) => {
          assert.ok(isSnapshot(statement), "no probe is needed");
          if (++full === 1) {
            await gate;
            return [row("10", "milk", "ann", "1")];
          }
          return [row("10", "milk", "ANN", "1")];
        },
        { store }
      );
      (second.session as { lsn: bigint }).lsn = 200n;
      let recovered = false;
      const ready = second.shape.recover().then(() => (recovered = true));
      second.note(55, 150n, [renameUser("1", "ann", "ANN")]);
      releaseQuery();
      try {
        await new Promise((r) => setTimeout(r, 20));
        assert.equal(recovered, false, "the reconcile waits for the commit");
        assert.equal(full, 1, "without running its query again while the commit is missing");
      } finally {
        second.session.pgSnapshot = { xmin: 60n, xmax: 60n, xipList: [] };
      }
      await ready;
      await second.shape.whenSettled(150n);
      assert.equal(full, 2);
      assert.deepEqual(namesAfter(store, 200n), ["ANN"]);
      assert.deepEqual(second.failures, []);
    }
  });

  it("makes a first snapshot and a restart wait for what was delivered just before", async () => {
    let snapshot: PgSnapshot = { xmin: 50n, xmax: 60n, xipList: [58n] };
    let sessions = 0;
    const store = new MemoryShapeLogStore();
    const options = {
      store,
      persistent: true,
      snapshot: () => {
        sessions++;
        return snapshot;
      },
    };
    const tx = (xid: number): CommittedTransaction => ({
      xid,
      lsn: BigInt(100 + xid),
      commitTimestampUs: 0n,
      changes: [],
    });

    const manager = scriptedManager(options);
    // Delivered before any shape listens, and Postgres still lists transaction 58 as running.
    manager.applyTransaction(tx(57));
    manager.applyTransaction(tx(58));
    let created: JoinShape | undefined;
    const creating = manager.prepare(QUERY, undefined, "default").then((s) => (created = s));
    await new Promise((r) => setTimeout(r, 30));
    assert.equal(created, undefined, "the snapshot waits");
    assert.ok(sessions >= 2, "by asking again");
    snapshot = { xmin: 60n, xmax: 60n, xipList: [] };
    await creating;
    assert.equal(created!.currentRows().length, 1);
    await manager.close();

    // The same after a restart, for the query that brings a stored shape up to date.
    snapshot = { xmin: 50n, xmax: 70n, xipList: [61n] };
    const second = scriptedManager(options);
    second.applyTransaction(tx(61));
    let recovered = false;
    void second.whenRecovered().then(() => (recovered = true));
    await new Promise((r) => setTimeout(r, 30));
    assert.equal(recovered, false);
    snapshot = { xmin: 70n, xmax: 70n, xipList: [] };
    await second.whenRecovered();
    assert.equal(second.getByHandle(created!.handle)?.currentRows().length, 1);

    // With no join query for a long time, Postgres is asked what has become visible.
    const asked = sessions;
    for (let xid = 100; xid < 100 + 4096; xid++) second.applyTransaction(tx(xid));
    await new Promise((r) => setTimeout(r, 5));
    assert.equal(sessions, asked + 1, "one snapshot for 4096 delivered transactions");
    await second.close();
  });

  it("keeps a bounded number of request spellings per shape", async () => {
    const manager = scriptedManager();
    const cache = (manager as unknown as { byRequest: Map<string, JoinShape> }).byRequest;
    const perShape = (manager as unknown as { requestKeysByShape: Map<JoinShape, Set<string>> })
      .requestKeysByShape;
    // The same query under many alias names, each padded to about 4 KB of SQL.
    const spelling = (i: number) =>
      `SELECT a${i}.id, a${i}.title, u.name FROM todos a${i} JOIN users u ON u.id = a${i}.user_id` +
      " ".repeat(4000);
    const first = await manager.prepare(spelling(0), undefined, "default");
    for (let i = 1; i < 3000; i++) {
      assert.equal(await manager.prepare(spelling(i), undefined, "default"), first);
    }
    assert.equal(manager.shapeCount, 1);
    assert.ok(cache.size <= 2048, `${cache.size} spellings kept`);
    const chars = [...cache.keys()].reduce((n, key) => n + key.length, 0);
    assert.ok(chars <= 4 * 1024 * 1024, `${chars} characters kept`);
    assert.equal(perShape.get(first)!.size, cache.size, "both indexes forget together");
    // A spelling that was dropped still finds its shape.
    assert.equal(await manager.prepare(spelling(0), undefined, "default"), first);
    await manager.close();
  });
});
