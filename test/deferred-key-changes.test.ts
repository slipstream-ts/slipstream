/**
 * Primary key changes that overlap inside one transaction.
 *
 * A DEFERRABLE primary key is checked after the statement or at commit, so
 * `UPDATE t SET id = id + 1` moves row 1 onto key 2 before row 2 leaves it. Changes were
 * folded by key alone, so "row 2 leaves key 2" removed the row that had just arrived there,
 * and it stayed missing for every client until it was written again.
 */
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { LiveQueryManager } from "../src/index.ts";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type {
  ChangeMessage,
  CommittedTransaction,
  RelationInfo,
  RowData,
  SnapshotProvider,
  WalChange,
} from "../src/types.ts";

const rel: RelationInfo = {
  oid: 9701,
  schema: "public",
  table: "items",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "g", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "v", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
  ],
};

type Row = { id: string; g: string; v: string };
const row = (id: number, g = "a", v = id): Row => ({ id: String(id), g, v: String(v) });

/** A table that records the changes Postgres would replicate, in the order rows are visited. */
class Table {
  rows: Row[];
  changes: WalChange[] = [];
  constructor(rows: Row[]) {
    this.rows = rows.map((r) => ({ ...r }));
  }
  insert(r: Row): void {
    this.rows.push(r);
    this.changes.push({ kind: "insert", relation: rel, newRow: { ...r } });
  }
  update(match: (r: Row) => boolean, set: (r: Row) => Partial<Row>): void {
    for (const r of this.rows.filter(match)) {
      const oldRow = { ...r };
      Object.assign(r, set(oldRow));
      this.changes.push({
        kind: "update", relation: rel, oldRow, keyRow: null, newRow: { ...r },
        unchangedToastColumns: new Set(),
      });
    }
  }
  delete(match: (r: Row) => boolean): void {
    for (const r of this.rows.filter(match)) {
      this.rows.splice(this.rows.indexOf(r), 1);
      this.changes.push({ kind: "delete", relation: rel, oldRow: { ...r }, keyRow: null });
    }
  }
  hasUniqueKeys(): boolean {
    return new Set(this.rows.map((r) => r.id)).size === this.rows.length;
  }
}

/** Follows a shape's log as a client does, failing on a message that does not fit its rows. */
class Client {
  readonly rows = new Map<string, RowData>();
  apply(messages: readonly ChangeMessage[]): void {
    for (const { key, value, headers } of messages) {
      const held = this.rows.get(key);
      if (headers.operation === "insert") {
        assert.equal(held, undefined, `insert of ${key}, which the client already has`);
        this.rows.set(key, value);
      } else {
        assert.ok(held, `${headers.operation} of ${key}, which the client does not have`);
        if (headers.operation === "delete") this.rows.delete(key);
        else this.rows.set(key, { ...held, ...value });
      }
    }
  }
}

const sorted = (rows: Iterable<RowData>) =>
  [...rows].map((r) => JSON.stringify([r.id, r.g, r.v])).sort();

const FILTERS: Array<{ where?: string; keep: (r: Row) => boolean }> = [
  { keep: () => true },
  { where: "g = 'a'", keep: (r) => r.g === "a" },
  { where: "v > 2", keep: (r) => Number(r.v) > 2 },
  { where: "id < 3", keep: (r) => Number(r.id) < 3 },
];

/** Applies the transactions to shapes with every filter and replica mode, checking each. */
async function check(start: Row[], transactions: Array<(t: Table) => void>, toast = false): Promise<void> {
  const table = new Table(start);
  const provider: SnapshotProvider = {
    async queryTableSnapshot(def) {
      const keep = FILTERS.find((f) => f.where === def.where)!.keep;
      return { relation: rel, lsn: 10n, rows: start.filter(keep).map((r) => ({ ...r })) };
    },
  };
  const store = new SqliteShapeLogStore(":memory:");
  const manager = new ShapeManager({ store, snapshotProvider: provider });
  try {
    const followed = [];
    for (const filter of FILTERS) {
      for (const replica of ["default", "full"] as const) {
        const shape = await manager.getOrCreateShape({
          schema: "public", table: "items", replica, ...(filter.where ? { where: filter.where } : {}),
        });
        const client = new Client();
        client.apply(shape.readAfter("-1", 1000)!.entries);
        followed.push({ filter, shape, client, offset: shape.currentOffset });
      }
    }
    let lsn = 100n;
    for (const run of transactions) {
      table.changes = [];
      run(table);
      assert.ok(table.hasUniqueKeys(), "the transaction would not commit");
      // As if `g` were too wide to be sent again when it did not change.
      if (toast) {
        for (const c of table.changes) {
          if (c.kind === "update" && c.oldRow!.g === c.newRow.g) c.unchangedToastColumns = new Set(["g"]);
        }
      }
      const tx: CommittedTransaction = {
        xid: Number(lsn), lsn: lsn++, commitTimestampUs: lsn, changes: table.changes,
      };
      manager.applyTransaction(tx);
      for (const f of followed) {
        const what = `${f.filter.where ?? "no filter"}, replica ${f.shape.definition.replica}`;
        f.client.apply(f.shape.readAfter(f.offset, 1000)!.entries);
        f.offset = f.shape.currentOffset;
        const want = sorted(table.rows.filter(f.filter.keep));
        assert.deepEqual(sorted(f.client.rows.values()), want, what);
        const stored = [...store.getAllRowStates(f.shape.handle).values()];
        assert.deepEqual(sorted(stored), want, `stored rows: ${what}`);
      }
    }
  } finally {
    manager.close();
    store.close();
  }
}

const all = () => true;
const id = (n: number) => (r: Row) => r.id === String(n);
const plus = (n: number) => (r: Row) => ({ id: String(Number(r.id) + n) });
const swap = (r: Row) => ({ id: String(3 - Number(r.id)) });

describe("overlapping primary key changes in one transaction", () => {
  it("keeps both rows of a swap", () => check([row(1), row(2)], [(t) => t.update(all, swap)]));

  it("keeps every row of a shift", () =>
    check([row(1), row(2), row(3), row(4)], [(t) => t.update(all, plus(1)), (t) => t.update(all, plus(-1))]));

  it("keeps rows that differ only in their key", () =>
    check([row(1, "a", 5), row(2, "a", 5), row(3, "a", 5)], [(t) => t.update(all, plus(1))]));

  it("does not let a filtered-out row take a matching one with it", () =>
    check([row(1, "a"), row(2, "b"), row(3, "a"), row(4, "b")], [
      (t) => t.update(all, plus(1)),
      (t) => t.update(all, plus(-1)),
    ]));

  it("handles a shift with other changes in the same transaction", () =>
    check([row(1), row(2, "b"), row(3)], [
      (t) => {
        t.update(all, plus(1));
        t.update(id(3), () => ({ g: "a", v: "9" }));
        t.delete(id(2));
        t.insert(row(1, "b", 7));
        t.insert(row(2, "a", 8));
      },
      (t) => {
        t.insert(row(3, "a", 1)); // on a key still held
        t.update((r) => r.id === "3" && r.v === "1", () => ({ v: "2", g: "b" }));
        t.delete((r) => r.id === "3" && r.v !== "2");
        t.update(all, plus(1));
      },
    ]));

  it("does not mistake a filtered-out row that arrives first for the row already there", async () => {
    const hidden = (r: Row) => r.g === "b";
    for (const toast of [false, true]) {
      const start = [row(1, "a", 1), row(5, "b", 5)];
      const moves: Array<(t: Table) => void> = [
        // Arrives on key 1 unseen, then leaves it as a matching row.
        (t) => { t.insert(row(1, "b", 2)); t.update((r) => hidden(r) && r.v === "2", () => ({ id: "3", g: "a" })); },
        // Arrives unseen, starts to match, and stays when the first row leaves.
        (t) => {
          t.insert(row(1, "b", 9));
          t.update((r) => r.v === "9", () => ({ g: "a" }));
          t.delete((r) => r.id === "1" && r.v === "1");
        },
        // Arrives and leaves without ever matching.
        (t) => { t.update((r) => r.v === "5", () => ({ id: "1" })); t.update((r) => r.v === "5", () => ({ id: "6" })); },
      ];
      await check(start, moves, toast);
    }
  });

  // 60 rounds can pass the 5 s that Bun allows by default on a busy CI machine.
  it("matches the table after random transactions", { timeout: 30_000 }, async () => {
    let seed = 20261222;
    const random = (n: number) => {
      seed = (Math.imul(seed, 1103515245) + 12345) & 0x7fffffff;
      return (seed >>> 8) % n;
    };
    for (let round = 0; round < 60; round++) {
      const start = Array.from({ length: 5 }, (_, i) => row(i + 1, "ab"[random(2)], random(5)));
      const model = new Table(start);
      const transactions: Array<(t: Table) => void> = [];
      while (transactions.length < 8) {
        const steps = Array.from({ length: 1 + random(5) }, () => {
          const [kind, a, b, v, g] = [random(9), 1 + random(6), 1 + random(6), random(5), "ab"[random(2)]!];
          return (t: Table) => {
            if (kind === 0) t.update(all, plus(a > 3 ? 1 : -1));
            else if (kind === 1) t.update((r) => Number(r.id) <= a, plus(1));
            else if (kind === 2) t.update((r) => r.id === String(a) || r.id === String(b), (r) => ({ id: r.id === String(a) ? String(b) : String(a) }));
            else if (kind === 3) t.update(id(a), () => ({ v: String(v), g }));
            else if (kind === 4) t.delete(id(a));
            // One of the rows on a key, whichever came first.
            else if (kind === 5) { const one = t.rows[a % t.rows.length]; t.update((r) => r === one, () => ({ id: String(b), g, v: String(v) })); }
            else if (kind === 6) { const one = t.rows[a % t.rows.length]; t.delete((r) => r === one); }
            else t.insert(row(a, g, v));
          };
        });
        const before = model.rows.map((r) => ({ ...r }));
        for (const step of steps) step(model);
        if (model.hasUniqueKeys()) transactions.push((t) => steps.forEach((step) => step(t)));
        else model.rows = before;
      }
      await check(start, transactions, round % 2 === 1);
    }
  });
});

describe("overlapping primary key changes in queries that keep state", () => {
  const other: RelationInfo = { ...rel, oid: 9702, table: "other" };
  const queries: Record<string, string> = {
    join: "SELECT items.id AS id, items.v AS v, other.v AS ov FROM items JOIN other ON items.id = other.id",
    // The right side of a join is stored once for all queries that join it alike.
    "join, on the right": "SELECT items.id AS id, items.v AS v, other.v AS ov FROM other JOIN items ON items.id = other.id",
    aggregate: "SELECT g, COUNT(*) AS c, SUM(v) AS s, MAX(id) AS m FROM items GROUP BY g",
    "order by limit": "SELECT id, v FROM items ORDER BY id LIMIT 3",
    distinct: "SELECT DISTINCT g FROM items",
  };
  // Wide values are the ones Postgres leaves out of an update, so such rows are stored.
  for (const [size, pad] of [["narrow", ""], ["wide", "x".repeat(3000)]] as const) {
    for (const [name, sql] of Object.entries(queries)) {
      it(`${name}, ${size} rows`, async () => {
        const open = async (rows: Row[]) => {
          const store = new SqliteShapeLogStore(":memory:");
          const manager = new LiveQueryManager({
            store,
            snapshotProvider: {
              async getRelationInfo(_schema, table) {
                return table === "items" ? rel : other;
              },
              async queryTableSnapshot(def) {
                const relation = def.table === "items" ? rel : other;
                const from = def.table === "items" ? rows : [1, 2, 3, 4, 5, 6].map((n) => row(n));
                return { relation, lsn: 10n, rows: from.map((r) => ({ ...r })) };
              },
            },
          });
          const { instance } = await manager.getOrCreateQuery({ sql });
          return {
            manager,
            result: () => instance.getCurrentOrderedRows().map((r) => JSON.stringify(r)).sort(),
            close: () => { manager.close(); store.close(); },
          };
        };
        const start = [1, 2, 3, 4].map((n) => row(n, `${n % 2}${pad}`, n * 10));
        for (const move of [swap, plus(1)]) {
          const table = new Table(start);
          const live = await open(start);
          const steps: Array<() => void> = [
            () => table.update((r) => move !== swap || Number(r.id) < 3, move),
            () => table.update(id(2), () => ({ v: "999" })),
            () => table.delete(id(2)),
          ];
          for (const [i, step] of steps.entries()) {
            table.changes = [];
            step();
            for (const change of table.changes) {
              if (change.kind === "update" && pad) change.unchangedToastColumns = new Set(["g"]);
            }
            live.manager.applyTransaction({
              xid: 100 + i, lsn: 100n + BigInt(i), commitTimestampUs: 1n, changes: table.changes,
            });
            const fresh = await open(table.rows);
            assert.deepEqual(live.result(), fresh.result(), `after step ${i + 1}`);
            fresh.close();
          }
          live.close();
        }
      });
    }
  }
});
