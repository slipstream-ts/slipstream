/**
 * Loads queries against a small database with a history, under random timing of commits,
 * replication and snapshot reads: everything a client is sent has to be the query's result
 * after some commit, and each commit has to arrive on its own.
 */
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { LiveQueryManager } from "../src/live/live-query-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { CommittedTransaction, PgSnapshot, RelationInfo, RowData, SnapshotProvider, WalChange } from "../src/types.ts";

const relation = (oid: number, table: string): RelationInfo => ({
  oid, schema: "public", table, replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "k", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false, notNull: true },
    { name: "f", typeOid: 701, typeName: "float8", typeMod: -1, isKey: false, notNull: true },
  ],
});
const relations = { a: relation(9101, "a"), b: relation(9102, "b") };
type Table = keyof typeof relations;
type State = Record<Table, Map<number, RowData>>;

const pairs = (s: State) =>
  [...s.a.values()].flatMap((a) => [...s.b.values()].filter((b) => b.k === a.k).map((b) => [a, b] as const));
const num = (v: unknown) => v as number;

/** No commit leaves such a pair behind. A query that divides by zero on one saw a mix. */
const forbidden = (s: State) => pairs(s).some(([a, b]) => a.f === 2 && b.f === 2);

/** The queries, and what each returns, as sorted strings. */
const queries: Record<string, (s: State) => unknown[][]> = {
  "SELECT a.id AS x, b.id AS y, b.f AS z FROM a JOIN b ON b.k = a.k":
    (s) => pairs(s).map(([a, b]) => [a.id, b.id, b.f]),
  "SELECT a.id AS x, b.id AS y, b.f AS z FROM a LEFT JOIN b ON b.k = a.k":
    (s) => [...s.a.values()].flatMap((a) => {
      const own = [...s.b.values()].filter((b) => b.k === a.k);
      return own.length ? own.map((b) => [a.id, b.id, b.f]) : [[a.id, null, null]];
    }),
  "SELECT a.id AS x, SUM(b.f) AS y FROM a JOIN b ON b.k = a.k GROUP BY a.id HAVING SUM(b.f) < 1000":
    (s) => [...s.a.values()].flatMap((a) => {
      const own = [...s.b.values()].filter((b) => b.k === a.k);
      const sum = own.reduce((n, b) => n + num(b.f), 0);
      return own.length && sum < 1000 ? [[a.id, sum]] : [];
    }),
  "SELECT a.id AS x, b.id AS y, 0.5::float8 / (4 - a.f * b.f) AS z FROM a JOIN b ON b.k = a.k":
    (s) => pairs(s).map(([a, b]) => [a.id, b.id, 0.5 / (4 - num(a.f) * num(b.f))]),
  "SELECT a.id AS x, b.id AS y, 0.5::float8 / (4 - a.f * b.f) AS z FROM a FULL JOIN b ON b.k = a.k":
    (s) => [
      ...pairs(s).map(([a, b]) => [a.id, b.id, 0.5 / (4 - num(a.f) * num(b.f))]),
      ...[...s.a.values()].filter((a) => ![...s.b.values()].some((b) => b.k === a.k)).map((a) => [a.id, null, null]),
      ...[...s.b.values()].filter((b) => ![...s.a.values()].some((a) => a.k === b.k)).map((b) => [null, b.id, null]),
    ],
  "SELECT a.id AS x, a.f AS y FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k)":
    (s) => [...s.a.values()].filter((a) => [...s.b.values()].some((b) => b.k === a.k)).map((a) => [a.id, a.f]),
  "SELECT a.id AS x, b.id AS y FROM a JOIN b ON b.k > a.k":
    (s) => [...s.a.values()].flatMap((a) => [...s.b.values()].filter((b) => num(b.k) > num(a.k)).map((b) => [a.id, b.id])),
  "SELECT c.i AS x, b.id AS y, b.f AS z FROM (SELECT 1 AS i) c LEFT JOIN b ON b.k = c.i":
    (s) => {
      const own = [...s.b.values()].filter((b) => b.k === 1);
      return own.length ? own.map((b) => [1, b.id, b.f]) : [[1, null, null]];
    },
  "WITH c AS (SELECT 1 AS i) SELECT c.i AS x, b.id AS y, b.f AS z FROM c JOIN b ON b.k = c.i":
    (s) => [...s.b.values()].filter((b) => b.k === 1).map((b) => [1, b.id, b.f]),
  "WITH c AS (SELECT 1 AS i) SELECT a.id AS x, b.id AS y FROM c JOIN b ON b.k = c.i JOIN a ON a.k = c.i":
    (s) => pairs(s).filter(([a]) => a.k === 1).map(([a, b]) => [a.id, b.id]),
  "SELECT a.id AS x, b.id AS y FROM (SELECT 1 AS i) c JOIN b ON b.k = c.i JOIN a ON a.k = c.i":
    (s) => pairs(s).filter(([a]) => a.k === 1).map(([a, b]) => [a.id, b.id]),
};
const show = (rows: unknown[][]) => rows.map((r) => JSON.stringify(r)).sort();

function random(seed: number) {
  let x = seed * 2654435761 >>> 0 || 1;
  return (n: number) => { x ^= x << 13; x >>>= 0; x ^= x >>> 17; x ^= x << 5; x >>>= 0; return x % n; };
}
const copy = (s: State): State => ({ a: new Map(s.a), b: new Map(s.b) });

async function run(seed: number, options: { pg: boolean; together: boolean; spill?: boolean; noWait?: boolean }) {
  const rnd = random(seed);
  // history[i] is the database after the commit with lsn 10 * i. Up to three transactions
  // are open at a time, so commits are not in the order of their ids.
  const running = [101n, 102n, 103n];
  let nextXid = 104n;
  const history: State[] = [{ a: new Map(), b: new Map() }];
  const wal: CommittedTransaction[] = [];
  const store = new SqliteShapeLogStore(":memory:");

  const commit = (): void => {
    const next = copy(history.at(-1)!);
    const changes: WalChange[] = [];
    const row = (id: number): RowData => ({ id, k: rnd(3), f: [0.5, 0.25, 2][rnd(3)]! });
    if (rnd(25) === 0) {
      const t = (["a", "b"] as const)[rnd(2)]!;
      next[t].clear();
      changes.push({ kind: "truncate", relations: [relations[t]], cascade: false, restartIdentity: false });
    }
    for (let n = 1 + rnd(4); n > 0; n--) {
      const t = (["a", "b"] as const)[rnd(2)]!;
      const id = 1 + rnd(4);
      const old = next[t].get(id);
      if (!old) {
        next[t].set(id, row(id));
        changes.push({ kind: "insert", relation: relations[t], newRow: next[t].get(id)! });
      } else if (rnd(2)) {
        next[t].delete(id);
        changes.push({ kind: "delete", relation: relations[t], keyRow: null, oldRow: old });
      } else {
        next[t].set(id, row(id));
        changes.push({ kind: "update", relation: relations[t], keyRow: null, oldRow: old, newRow: next[t].get(id)!, unchangedToastColumns: new Set() });
      }
    }
    if (forbidden(next)) return commit();
    history.push(next);
    const [xid] = running.splice(rnd(running.length), 1, nextXid++);
    wal.push({ xid: Number(xid), lsn: BigInt(10 * (wal.length + 1)), commitTimestampUs: 0n, changes });
  };

  let applied = 0;
  let manager!: LiveQueryManager;
  const replicate = () => { if (applied < wal.length) manager.applyTransaction(wal[applied++]!); };
  const step = async () => {
    for (let n = rnd(4); n > 0; n--) (rnd(2) ? commit : replicate)();
    if (rnd(2)) await new Promise((resolve) => setImmediate(resolve));
  };
  const at = () => {
    const i = history.length - 1;
    const xipList = [...running].sort((a, b) => Number(a - b));
    const pgSnapshot: PgSnapshot = { xmin: xipList[0]!, xmax: nextXid, xipList, walInsertLsn: BigInt(10 * i) };
    // The last commit may be visible before it is written out.
    const lsn = BigInt(Math.max(0, 10 * i - (options.pg ? rnd(12) : 0)));
    return { i, lsn, ...(options.pg ? { pgSnapshot } : {}) };
  };
  const base: SnapshotProvider = {
    getRelationInfo: async (_schema, table) => relations[table as Table],
    queryTableSnapshot: async ({ table }) => {
      await step();
      const { i, ...position } = at();
      const rows = [...history[i]![table as Table].values()];
      await step();
      return { relation: relations[table as Table], rows, ...position };
    },
  };
  manager = new LiveQueryManager({
    store,
    replicationCatchUpWaitMs: options.noWait ? 0 : 5_000,
    snapshotBatchSize: 1 + rnd(3),
    ...(options.spill ? { snapshotWalSpillThresholdBytes: 1 } : {}),
    snapshotProvider: {
      ...base,
      ...(options.together ? {
        queryTablesSnapshotStream: async (tables, onRows, batchSize = 1) => {
          await step();
          const { i, ...position } = at();
          const metas = tables.map(({ def }) => ({ relation: relations[def.table as Table], ...position }));
          for (const [index, { def }] of tables.entries()) {
            const rows = [...history[i]![def.table as Table].values()];
            for (let n = 0; n < rows.length; n += batchSize) {
              await step();
              await onRows(index, rows.slice(n, n + batchSize), metas[index]!);
            }
          }
          await step();
          return metas;
        },
      } : {}),
    },
  });

  for (let n = rnd(8); n > 0; n--) commit();
  // Replication goes on by itself, so a query that waits for it gets there.
  let stop = false;
  const pump = (async () => {
    while (!stop) {
      replicate();
      await new Promise((resolve) => setImmediate(resolve));
    }
  })();
  const open = new Map<string, string>();
  try {
    // Without one snapshot for all, only a query with a single table of its own is exact.
    const sqls = Object.keys(queries).filter((sql) =>
      (options.together || !/EXISTS|FULL|b\.k >/.test(sql)) && !(options.noWait && sql.includes(" / ")));
    for (let round = 0; round < 3; round++) {
      await Promise.all(sqls.map(async (sql) => {
        if (rnd(3) === 0) return;
        const { instance } = await manager.getOrCreateQuery({ sql });
        open.set(sql, instance.handle);
      }));
      await step();
      for (const handle of open.values()) if (rnd(2)) manager.hibernateQuery(handle);
    }
    for (const sql of open.keys()) await manager.getOrCreateQuery({ sql });
    for (let n = 5; n > 0; n--) commit();
    while (applied < wal.length) await new Promise((resolve) => setImmediate(resolve));
  } finally {
    stop = true;
  }
  await pump;

  for (const [sql, handle] of open) {
    const truth = history.map((s) => show(queries[sql]!(s)).join());
    const rows = new Map<string, Record<string, unknown>>();
    const now = () => show([...rows.values()].map((r) => ["x", "y", "z"].filter((c) => c in r).map((c) => {
      const v = r[c];
      return v === null || v === undefined ? null : Number(v);
    }))).join();
    let group: string | undefined;
    let named = false;
    let last = 0;
    const check = (what: string) => {
      if (options.noWait) return; // Only the final result is promised then.
      const i = named ? Number(group) / 10 : truth.indexOf(now(), last);
      assert.ok(i >= last && truth[i] === now(), `seed ${seed}: ${sql}\n${what}: not the result then: ${now()}`);
      last = i;
    };
    const messages: Array<{ key: string; value: Record<string, unknown>; headers: Record<string, unknown> }> = [];
    for (let offset = "-1"; ;) {
      const chunk = store.readChunkRaw(handle, offset, 100);
      for (const raw of chunk.rawJsonItems) messages.push(JSON.parse(raw));
      if (chunk.nextOffset === offset) break;
      offset = chunk.nextOffset;
    }
    for (const m of messages) {
      if (!m.headers.operation) continue;
      const id = String(m.headers.lsn ?? "snapshot");
      if (group !== undefined && id !== group) check(`before ${id}`);
      group = id;
      named = Boolean(m.headers.txids);
      if (m.headers.operation === "delete") rows.delete(m.key);
      else rows.set(m.key, { ...rows.get(m.key), ...m.value });
      if (m.headers.txids && options.together && !options.noWait) {
        assert.equal((m.headers.txids as number[]).length, 1, `seed ${seed}: ${sql}`);
      }
    }
    check("at the end");
    assert.equal(now(), truth.at(-1), `seed ${seed}: ${sql}: final result`);
  }
  assert.equal(manager.getInFlightWalBufferStats().activeBuffers, 0);
  manager.close();
}

describe("loading queries while their tables change", () => {
  for (const [name, options] of Object.entries({
    "with Postgres snapshots": { pg: true, together: true },
    "without snapshot details": { pg: false, together: true },
    "with writes held on disk": { pg: true, together: true, spill: true },
    "with a provider that reads one table at a time": { pg: true, together: false },
    "without a wait for replication": { pg: true, together: true, noWait: true },
  })) {
    it(name, async () => {
      for (let seed = 1; seed <= 60; seed++) await run(seed, options);
    });
  }
});
