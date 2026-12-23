/**
 * Live queries with `ORDER BY` (issue #304).
 *
 * Every row of an ordered `/v1/query` result carries `headers.sort_key`, a string that
 * orders the way the query's `ORDER BY` does. A client orders rows by it (plain string
 * comparison), then by message key. The server can then keep an ordered result change by
 * change: a row that is added, moved or removed is one message, whatever the number of
 * rows around it, and no change re-reads the whole result.
 *
 * - the sort key orders values exactly as the engine's own `ORDER BY` comparator does;
 * - a change to a large ordered result is one message and does not read the stored result;
 * - random inserts, updates and deletes over many shapes of ordered query: what a client
 *   folds from the messages is the result in the right order, for a client that follows,
 *   one that starts late, and one that starts after a compaction;
 * - a row that moves while none of its visible columns change still gets its new place;
 * - a result stored by a server from before sort keys is rebuilt at restart, on the same
 *   handle, and a client that was following gets a sort key for every row it holds;
 * - an idle query that was put to sleep wakes with the right order;
 * - the packaged client (`LiveQueryStream`) keeps the order through small and large
 *   batches.
 */

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, it } from "node:test";
import { LiveQueryStream } from "../src/client/index.ts";
import { startServer as startSlipstreamServer, type RunningSlipstreamServer } from "../src/http/server.ts";
import { bytesToOrderedText, encodeRowSortKey, type SortKeyColumn } from "../src/live/sort-key.ts";
import { sqlCompareTotalOrder } from "../src/live/sql-evaluator.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type {
  CommittedTransaction,
  RelationInfo,
  RowData,
  SnapshotProvider,
  WalChange,
} from "../src/types.ts";

// ---------------------------------------------------------------------------------------
// A small database the tests change, and the server's view of it
// ---------------------------------------------------------------------------------------

const itemsRel: RelationInfo = {
  oid: 30401,
  schema: "public",
  table: "items",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
    { name: "grp", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "score", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "label", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};
const groupsRel: RelationInfo = {
  oid: 30402,
  schema: "public",
  table: "groups",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
    { name: "name", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

interface Item {
  id: number;
  grp: number;
  score: number | null;
  label: string;
}

/** Deterministic pseudo-random numbers, so a failure can be run again. */
function randomSource(seed: number) {
  let s = seed >>> 0;
  const next = () => {
    s = (Math.imul(s, 1664525) + 1013904223) >>> 0;
    return s / 0x1_0000_0000;
  };
  return {
    next,
    int: (n: number) => Math.floor(next() * n),
    pick: <T,>(values: readonly T[]): T => values[Math.floor(next() * values.length)]!,
  };
}

class Database {
  readonly items = new Map<number, Item>();
  readonly groups = new Map<number, string>();
  private lsn = 100n;
  private xid = 100;

  readonly snapshotProvider: SnapshotProvider = {
    getRelationInfo: async (_schema, table) =>
      table === "items" ? itemsRel : table === "groups" ? groupsRel : null,
    queryTableSnapshot: async (def) =>
      def.table === "groups"
        ? {
            relation: groupsRel,
            lsn: this.lsn,
            rows: [...this.groups].map(([id, name]) => ({ id, name })),
          }
        : { relation: itemsRel, lsn: this.lsn, rows: [...this.items.values()].map((r) => ({ ...r })) },
  };

  /** Changes the database and returns the committed transaction for the server. */
  commit(build: (tx: TransactionBuilder) => void): CommittedTransaction {
    const changes: WalChange[] = [];
    build(new TransactionBuilder(this, changes));
    this.lsn += 10n;
    return { xid: ++this.xid, lsn: this.lsn, commitTimestampUs: 1n, changes };
  }
}

class TransactionBuilder {
  private readonly db: Database;
  private readonly changes: WalChange[];

  constructor(db: Database, changes: WalChange[]) {
    this.db = db;
    this.changes = changes;
  }

  insertItem(item: Item): void {
    assert.equal(this.db.items.has(item.id), false);
    this.db.items.set(item.id, { ...item });
    this.changes.push({ kind: "insert", relation: itemsRel, newRow: { ...item } });
  }

  updateItem(id: number, patch: Partial<Omit<Item, "id">>): void {
    const old = this.db.items.get(id)!;
    const next = { ...old, ...patch };
    this.db.items.set(id, next);
    this.changes.push({
      kind: "update",
      relation: itemsRel,
      oldRow: { ...old },
      keyRow: null,
      newRow: { ...next },
      unchangedToastColumns: new Set(),
    });
  }

  deleteItem(id: number): void {
    const old = this.db.items.get(id)!;
    this.db.items.delete(id);
    this.changes.push({ kind: "delete", relation: itemsRel, oldRow: { ...old }, keyRow: null });
  }

  setGroup(id: number, name: string | null): void {
    const old = this.db.groups.get(id);
    if (name === null) {
      if (old === undefined) return;
      this.db.groups.delete(id);
      this.changes.push({ kind: "delete", relation: groupsRel, oldRow: { id, name: old }, keyRow: null });
    } else if (old === undefined) {
      this.db.groups.set(id, name);
      this.changes.push({ kind: "insert", relation: groupsRel, newRow: { id, name } });
    } else if (old !== name) {
      this.db.groups.set(id, name);
      this.changes.push({
        kind: "update",
        relation: groupsRel,
        oldRow: { id, name: old },
        keyRow: null,
        newRow: { id, name },
        unchangedToastColumns: new Set(),
      });
    }
  }
}

const LABELS = ["", "a", "ab", "b", "B", "ba", "é", "z", "10", "9", " "] as const;

function seedDatabase(db: Database, rnd: ReturnType<typeof randomSource>, count: number): void {
  for (let id = 1; id <= count; id++) {
    db.items.set(id, {
      id,
      grp: 1 + rnd.int(4),
      score: rnd.int(8) === 0 ? null : rnd.int(40) - 10,
      label: rnd.pick(LABELS),
    });
  }
  db.groups.set(1, "north");
  db.groups.set(2, "south");
  db.groups.set(3, "east");
}

/** One random transaction: a few inserts, updates and deletes, now and then a large one. */
function randomTransaction(
  db: Database,
  rnd: ReturnType<typeof randomSource>,
  nextId: { value: number }
): CommittedTransaction {
  return db.commit((tx) => {
    const count = rnd.int(12) === 0 ? 20 + rnd.int(60) : 1 + rnd.int(3);
    for (let i = 0; i < count; i++) {
      const ids = [...db.items.keys()];
      const kind = rnd.int(10);
      if (kind < 3 || ids.length < 5) {
        tx.insertItem({
          id: nextId.value++,
          grp: 1 + rnd.int(4),
          score: rnd.int(8) === 0 ? null : rnd.int(40) - 10,
          label: rnd.pick(LABELS),
        });
      } else if (kind < 5 && ids.length > 8) {
        tx.deleteItem(rnd.pick(ids));
      } else if (kind < 9) {
        const id = rnd.pick(ids);
        const what = rnd.int(4);
        if (what === 0) tx.updateItem(id, { score: rnd.int(8) === 0 ? null : rnd.int(40) - 10 });
        else if (what === 1) tx.updateItem(id, { grp: 1 + rnd.int(4) });
        else if (what === 2) tx.updateItem(id, { label: rnd.pick(LABELS) });
        else tx.updateItem(id, { score: rnd.int(40) - 10, label: rnd.pick(LABELS) });
      } else {
        const group = 1 + rnd.int(4);
        tx.setGroup(group, rnd.int(5) === 0 ? null : rnd.pick(["north", "south", "east", "west", "mid"]));
      }
    }
  });
}

// ---------------------------------------------------------------------------------------
// What PostgreSQL would answer, worked out from the database above
// ---------------------------------------------------------------------------------------

const byNumber =
  (dir: "asc" | "desc", nulls: "first" | "last") =>
  (a: number | null, b: number | null): number => {
    if (a === null || b === null) {
      if (a === b) return 0;
      return (a === null) === (nulls === "first") ? -1 : 1;
    }
    return dir === "asc" ? a - b : b - a;
  };
const byText = (a: string, b: string): number => (a < b ? -1 : a > b ? 1 : 0);

function maxScore(items: readonly Item[]): number | null {
  let max: number | null = null;
  for (const item of items) {
    if (item.score !== null && (max === null || item.score > max)) max = item.score;
  }
  return max;
}

function groupsOf(db: Database): Array<{ grp: number; items: Item[] }> {
  const groups = new Map<number, Item[]>();
  for (const item of db.items.values()) {
    const list = groups.get(item.grp);
    if (list) list.push(item);
    else groups.set(item.grp, [item]);
  }
  return [...groups].map(([grp, items]) => ({ grp, items }));
}

interface OrderedQuery {
  readonly sql: string;
  /** The result, in order. */
  readonly expected: (db: Database) => RowData[];
  /**
   * For a single-table query: the most messages one changed row may cost. A result that
   * is rebuilt, or positions that are re-sent, cost as many as the result has rows.
   */
  readonly messagesPerChange?: number;
  /** `ORDER BY` does not decide the order of every pair of rows. */
  readonly ties?: (row: RowData) => unknown;
}

const QUERIES: readonly OrderedQuery[] = [
  {
    sql: "SELECT id, score FROM items ORDER BY score DESC NULLS LAST, id",
    expected: (db) =>
      [...db.items.values()]
        .sort((a, b) => byNumber("desc", "last")(a.score, b.score) || a.id - b.id)
        .map(({ id, score }) => ({ id, score })),
    messagesPerChange: 2,
  },
  {
    // PostgreSQL's defaults: NULLS LAST for ASC, NULLS FIRST for DESC.
    sql: "SELECT id, score FROM items ORDER BY score DESC, id DESC",
    expected: (db) =>
      [...db.items.values()]
        .sort((a, b) => byNumber("desc", "first")(a.score, b.score) || b.id - a.id)
        .map(({ id, score }) => ({ id, score })),
    messagesPerChange: 2,
  },
  {
    sql: "SELECT id, label FROM items ORDER BY label, id DESC",
    expected: (db) =>
      [...db.items.values()]
        .sort((a, b) => byText(a.label, b.label) || b.id - a.id)
        .map(({ id, label }) => ({ id, label })),
    messagesPerChange: 2,
  },
  {
    // The column the rows are ordered by is not in the result.
    sql: "SELECT id FROM items ORDER BY score NULLS FIRST, id",
    expected: (db) =>
      [...db.items.values()]
        .sort((a, b) => byNumber("asc", "first")(a.score, b.score) || a.id - b.id)
        .map(({ id }) => ({ id })),
    messagesPerChange: 2,
  },
  {
    // Ordered by an expression.
    sql: "SELECT id, grp FROM items WHERE grp <> 3 ORDER BY score + id DESC NULLS LAST, id",
    expected: (db) =>
      [...db.items.values()]
        .filter((r) => r.grp !== 3)
        .sort(
          (a, b) =>
            byNumber("desc", "last")(
              a.score === null ? null : a.score + a.id,
              b.score === null ? null : b.score + b.id
            ) || a.id - b.id
        )
        .map(({ id, grp }) => ({ id, grp })),
    messagesPerChange: 2,
  },
  {
    sql: "SELECT grp, count(*) AS n FROM items GROUP BY grp ORDER BY max(score) DESC, grp",
    expected: (db) =>
      groupsOf(db)
        .sort((a, b) => byNumber("desc", "first")(maxScore(a.items), maxScore(b.items)) || a.grp - b.grp)
        .map(({ grp, items }) => ({ grp, n: items.length })),
  },
  {
    // A group moves while its only visible column stays the same.
    sql: "SELECT grp FROM items GROUP BY grp ORDER BY max(score) DESC, grp",
    expected: (db) =>
      groupsOf(db)
        .sort((a, b) => byNumber("desc", "first")(maxScore(a.items), maxScore(b.items)) || a.grp - b.grp)
        .map(({ grp }) => ({ grp })),
  },
  {
    sql: "SELECT id, score FROM items ORDER BY score DESC NULLS LAST, id LIMIT 5",
    expected: (db) =>
      [...db.items.values()]
        .sort((a, b) => byNumber("desc", "last")(a.score, b.score) || a.id - b.id)
        .slice(0, 5)
        .map(({ id, score }) => ({ id, score })),
    messagesPerChange: 4,
  },
  {
    sql: "SELECT i.id, g.name FROM items i JOIN groups g ON g.id = i.grp ORDER BY g.name DESC, i.id",
    expected: (db) =>
      [...db.items.values()]
        .filter((r) => db.groups.has(r.grp))
        .sort((a, b) => byText(db.groups.get(b.grp)!, db.groups.get(a.grp)!) || a.id - b.id)
        .map(({ id, grp }) => ({ id, name: db.groups.get(grp)! })),
  },
  {
    // Rows of one group are equal for ORDER BY: any order among them is right.
    sql: "SELECT id, grp FROM items ORDER BY grp",
    expected: (db) =>
      [...db.items.values()].sort((a, b) => a.grp - b.grp || a.id - b.id).map(({ id, grp }) => ({ id, grp })),
    messagesPerChange: 2,
    ties: (row) => row.grp,
  },
];

// ---------------------------------------------------------------------------------------
// A client: folds the messages of one query and orders the rows by sort key
// ---------------------------------------------------------------------------------------

interface WireMessage {
  key?: string;
  value?: RowData;
  headers: Record<string, unknown>;
}

class FoldingClient {
  readonly rows = new Map<string, { value: RowData; sortKey?: string }>();
  handle: string | undefined;
  offset = "-1";
  readonly sql: string;
  /** Not readonly: a follower goes on against the server that replaces this one. */
  server: RunningSlipstreamServer;

  constructor(server: RunningSlipstreamServer, sql: string) {
    this.server = server;
    this.sql = sql;
  }

  /** Reads to up-to-date. Returns the change messages it read. */
  async read(): Promise<WireMessage[]> {
    const changes: WireMessage[] = [];
    for (let page = 0; page < 50; page++) {
      const query = new URLSearchParams({ sql: this.sql, offset: this.offset, sort_keys: "1" });
      if (this.handle) query.set("handle", this.handle);
      const res = await this.server.handler(new Request(`http://localhost/v1/query?${query}`));
      const text = await res.text();
      assert.equal(res.status, 200, `${this.sql}: ${text}`);
      this.handle = res.headers.get("electric-handle")!;
      this.offset = res.headers.get("electric-offset")!;
      let upToDate = false;
      for (const m of JSON.parse(text) as WireMessage[]) {
        if (m.headers.control === "up-to-date") upToDate = true;
        if (m.key === undefined) continue;
        changes.push(m);
        if (m.headers.operation === "delete") {
          this.rows.delete(m.key);
          continue;
        }
        const prev = m.headers.operation === "update" ? this.rows.get(m.key) : undefined;
        this.rows.set(m.key, {
          value: { ...prev?.value, ...m.value },
          sortKey: (m.headers.sort_key as string | undefined) ?? prev?.sortKey,
        });
      }
      if (upToDate) return changes;
    }
    assert.fail(`${this.sql}: not up to date after 50 pages`);
  }

  /** The rows in the order a client shows them: by sort key, then by message key. */
  ordered(): RowData[] {
    const entries = [...this.rows];
    for (const [key, row] of entries) {
      assert.equal(typeof row.sortKey, "string", `${this.sql}: row ${key} has no sort key`);
    }
    entries.sort(([ka, a], [kb, b]) =>
      a.sortKey! < b.sortKey! ? -1 : a.sortKey! > b.sortKey! ? 1 : ka < kb ? -1 : ka > kb ? 1 : 0
    );
    return entries.map(([, row]) => normalize(row.value));
  }
}

/** `count(*)` is a bigint in PostgreSQL and may travel as a string. */
function normalize(row: RowData): RowData {
  return "n" in row ? { ...row, n: Number(row.n) } : row;
}

function assertResult(actual: RowData[], query: OrderedQuery, db: Database, what: string): void {
  const expected = query.expected(db);
  if (!query.ties) {
    assert.deepEqual(actual, expected, `${what}: ${query.sql}`);
    return;
  }
  // The same rows, and never a row before one that ORDER BY puts ahead of it.
  const sortById = (rows: RowData[]) => [...rows].sort((a, b) => Number(a.id) - Number(b.id));
  assert.deepEqual(sortById(actual), sortById(expected), `${what}: ${query.sql} (rows)`);
  assert.deepEqual(actual.map(query.ties), expected.map(query.ties), `${what}: ${query.sql} (order)`);
}

async function rowsFormat(server: RunningSlipstreamServer, sql: string): Promise<RowData[]> {
  const res = await server.handler(
    new Request(`http://localhost/v1/query?${new URLSearchParams({ sql, format: "rows", sort_keys: "1" })}`)
  );
  const body = (await res.json()) as { rows: RowData[] };
  assert.equal(res.status, 200, JSON.stringify(body));
  return body.rows.map(normalize);
}

function startServer(db: Database, store?: SqliteShapeLogStore): Promise<RunningSlipstreamServer> {
  return startSlipstreamServer({
    listenHttp: false,
    snapshotProvider: db.snapshotProvider,
    autoCompactThreshold: 0,
    // As a server with a database URL does: stored queries are picked up again at restart.
    liveQueryRehydrateMode: "persisted",
    ...(store ? { store } : {}),
  });
}

// ---------------------------------------------------------------------------------------

describe("sort keys", () => {
  it("order values as the engine's ORDER BY comparator does", () => {
    const rnd = randomSource(304);
    const numbers = [
      0, -0, 1, -1, 2, 255, 256, -255, -256, 65535, 65536, 2 ** 31, -(2 ** 31), 2 ** 53, 0.5, -0.5, 1.5,
      1e-300, -1e-300, 1e300, -1e300, Infinity, -Infinity, NaN, 0.999999, 1.000001,
    ];
    const bigints = [0n, 1n, -1n, 255n, 256n, 2n ** 63n, -(2n ** 63n), 2n ** 64n + 1n, -(2n ** 70n), 2n ** 2040n];
    const pieces = ["a", "b", "A", "\u0000", "\u0001", "é", "￿", "😀", "z", " ", "10", "9"];
    const generators: Record<string, () => unknown> = {
      number: () => (rnd.int(3) === 0 ? Math.floor((rnd.next() - 0.5) * 1e9) : rnd.pick(numbers)),
      bigint: () => (rnd.int(3) === 0 ? BigInt(Math.floor((rnd.next() - 0.5) * 1e15)) : rnd.pick(bigints)),
      text: () => Array.from({ length: rnd.int(5) }, () => rnd.pick(pieces)).join(""),
      boolean: () => rnd.int(2) === 0,
      array: () => Array.from({ length: rnd.int(3) }, () => (rnd.int(6) === 0 ? null : rnd.int(5) - 2)),
    };
    const families = [["number"], ["bigint"], ["number", "bigint"], ["text"], ["boolean"], ["array"]];
    for (const family of families) {
      for (let i = 0; i < 20_000; i++) {
        const columns: SortKeyColumn[] = Array.from({ length: 1 + rnd.int(3) }, () => ({
          dir: rnd.pick(["asc", "desc"] as const),
          nulls: rnd.pick([undefined, "first", "last"] as const),
        }));
        const value = () => (rnd.int(8) === 0 ? null : generators[rnd.pick(family)]!());
        const a = columns.map(value);
        // Often equal in the leading columns, so that later columns decide.
        const b = columns.map((_, c) => (rnd.int(3) === 0 ? a[c] : value()));
        let expected = 0;
        for (let c = 0; c < columns.length && expected === 0; c++) {
          expected = Math.sign(sqlCompareTotalOrder(a[c], b[c], columns[c]!.dir, columns[c]!.nulls));
        }
        const ka = encodeRowSortKey(a, columns);
        const kb = encodeRowSortKey(b, columns);
        const actual = ka < kb ? -1 : ka > kb ? 1 : 0;
        if (actual !== expected) {
          assert.fail(
            `${family}: ${JSON.stringify(columns)} ${String(a)} vs ${String(b)}: keys say ${actual}, ORDER BY says ${expected}`
          );
        }
      }
    }
  });

  it("are text that compares as the bytes it was made from, safe in JSON and URLs", () => {
    const rnd = randomSource(246);
    for (let i = 0; i < 50_000; i++) {
      const bytes = () => Array.from({ length: rnd.int(7) }, () => rnd.pick([0, 1, 127, 128, 254, 255, rnd.int(256)]));
      const a = bytes();
      const b = bytes();
      let expected = 0;
      for (let k = 0; k < Math.min(a.length, b.length) && expected === 0; k++) expected = Math.sign(a[k]! - b[k]!);
      if (expected === 0) expected = Math.sign(a.length - b.length);
      const ta = bytesToOrderedText(a);
      const tb = bytesToOrderedText(b);
      assert.equal(ta < tb ? -1 : ta > tb ? 1 : 0, expected, `${a} vs ${b}`);
      assert.match(ta, /^[-0-9A-Z_a-z]*$/);
    }
  });
});

describe("ordered live queries", () => {
  it("keeps old clients ordered after inserts and isolates the two replay logs", async () => {
    const db = new Database();
    db.items.set(1, { id: 1, grp: 1, score: 1, label: "a" });
    const server = await startServer(db);
    const sql = QUERIES[0]!.sql;
    const read = (offset: string, handle?: string, keys = false) => {
      const params = new URLSearchParams({ sql, offset });
      if (handle) params.set("handle", handle);
      if (keys) params.set("sort_keys", "1");
      return server.handler(new Request("http://localhost/v1/query?" + params));
    };
    try {
      const old = await read("-1");
      const handle = old.headers.get("electric-handle")!;
      const offset = old.headers.get("electric-offset")!;
      const first = (await old.json())[0];
      assert.equal(first.headers.op_position, 0);
      assert.equal(first.headers.sort_key, undefined);
      const modern = new FoldingClient(server, sql);
      await modern.read();
      assert.notEqual(modern.handle, handle);
      server.liveQueryManager.applyTransaction(
        db.commit(tx => tx.insertItem({ id: 2, grp: 1, score: 9, label: "b" }))
      );
      const messages = (await (await read(offset, handle)).json()) as WireMessage[];
      const ordered = messages.filter(m => m.key).sort((a, b) =>
        Number(a.headers.op_position) - Number(b.headers.op_position));
      assert.deepEqual(ordered.map(m => m.value?.id), [2, 1]);
      assert.ok(ordered.every(m => m.headers.sort_key === undefined));
      assert.equal((await modern.read()).length, 1);
      assert.deepEqual(modern.ordered().map(row => row.id), [2, 1]);
      assert.equal((await read(offset, handle, true)).headers.get("electric-handle"), handle);
      assert.equal((await read(modern.offset, modern.handle)).status, 409);
    } finally {
      await server.stop();
    }
  });

  it("never exposes a hidden named-query sort value through a capability flag", async () => {
    const db = new Database();
    db.items.set(1, { id: 1, grp: 1, score: 1, label: "a" });
    const server = await startSlipstreamServer({
      listenHttp: false, snapshotProvider: db.snapshotProvider,
      authorizeQuery: () => ({ sql: "SELECT id FROM items ORDER BY score" }),
    });
    try {
      for (const request of ["name=private", "sql=SELECT%201"]) {
        const response = await server.handler(new Request(
          "http://localhost/v1/query?offset=-1&sort_keys=1&" + request
        ));
        assert.equal(response.status, 200);
        const first = (await response.json())[0];
        assert.deepEqual(first.value, { id: 1 });
        assert.equal(first.headers.sort_key, undefined);
        assert.equal(first.headers.op_position, 0);
      }
    } finally {
      await server.stop();
    }
  });

  it("a row added, changed or removed in a large ordered result is one message and reads no stored result", async () => {
    const db = new Database();
    for (let id = 1; id <= 3_000; id++) db.items.set(id, { id, grp: 1, score: id, label: "row" });
    const store = new SqliteShapeLogStore(":memory:");
    const server = await startServer(db, store);
    try {
      const query = QUERIES[0]!; // newest first: ORDER BY score DESC NULLS LAST, id
      const client = new FoldingClient(server, query.sql);
      assert.equal((await client.read()).length, 3_000);
      assertResult(client.ordered(), query, db, "first read");

      // Reading the whole stored result is what rebuilding the result per change does.
      let storedResultReads = 0;
      const getAllRowStates = store.getAllRowStates.bind(store);
      store.getAllRowStates = (handle) => {
        storedResultReads++;
        return getAllRowStates(handle);
      };

      // A new first row: with absolute positions every other row would be sent again.
      server.liveQueryManager.applyTransaction(
        db.commit((tx) => tx.insertItem({ id: 3_001, grp: 1, score: 9_999, label: "new" }))
      );
      let changes = await client.read();
      assert.deepEqual(
        changes.map((m) => [m.headers.operation, m.value]),
        [["insert", { id: 3_001, score: 9_999 }]]
      );
      assert.equal(typeof changes[0]!.headers.sort_key, "string");
      assert.equal(changes[0]!.headers.op_position, undefined);
      assertResult(client.ordered(), query, db, "after an insert at the top");

      // A row in the middle, and the first row removed.
      server.liveQueryManager.applyTransaction(
        db.commit((tx) => {
          tx.insertItem({ id: 3_002, grp: 1, score: 1_500, label: "new" });
          tx.deleteItem(3_001);
        })
      );
      changes = await client.read();
      assert.deepEqual(changes.map((m) => m.headers.operation).sort(), ["delete", "insert"]);
      assertResult(client.ordered(), query, db, "after an insert in the middle and a delete at the top");

      // A row that moves from the bottom to the top.
      server.liveQueryManager.applyTransaction(db.commit((tx) => tx.updateItem(1, { score: 50_000 })));
      changes = await client.read();
      assert.equal(changes.length <= 2, true, `${changes.length} messages for one moved row`);
      assertResult(client.ordered(), query, db, "after a move");
      assert.deepEqual(client.ordered()[0], { id: 1, score: 50_000 });

      assert.equal(storedResultReads, 0, "a change read the whole stored result");
      assert.deepEqual(await rowsFormat(server, query.sql), query.expected(db));
    } finally {
      await server.stop();
      store.close();
    }
  });

  it("random changes: followers, late readers and readers after a compaction all see the result in order", async () => {
    for (const seed of [1, 2, 3]) {
      const rnd = randomSource(seed);
      const db = new Database();
      seedDatabase(db, rnd, 40);
      const nextId = { value: 1_000 };
      const server = await startServer(db);
      try {
        const clients = QUERIES.map((query) => ({ query, client: new FoldingClient(server, query.sql) }));
        for (const { query, client } of clients) {
          await client.read();
          assertResult(client.ordered(), query, db, `seed ${seed}, first read`);
        }

        for (let step = 0; step < 60; step++) {
          const tx = randomTransaction(db, rnd, nextId);
          const itemChanges = tx.changes.filter((c) => c.kind !== "truncate" && c.relation === itemsRel).length;
          server.liveQueryManager.applyTransaction(tx);
          for (const { query, client } of clients) {
            const what = `seed ${seed}, step ${step}`;
            const changes = await client.read();
            assertResult(client.ordered(), query, db, what);
            if (query.messagesPerChange !== undefined) {
              assert.equal(
                changes.length <= itemChanges * query.messagesPerChange,
                true,
                `${what}: ${changes.length} messages for ${itemChanges} changed rows: ${query.sql}`
              );
            }
            for (const m of changes) {
              if (m.headers.operation === "delete") continue;
              assert.equal(typeof m.headers.sort_key, "string", `${what}: ${query.sql}: ${JSON.stringify(m)}`);
            }
            if (step % 10 === 9) {
              // The server's own ordered listing agrees with what a client makes of the keys.
              assertResult(await rowsFormat(server, query.sql), query, db, `${what}, format=rows`);
            }
          }
        }

        for (const { query, client } of clients) {
          const late = new FoldingClient(server, query.sql);
          await late.read();
          assert.equal(late.handle, client.handle);
          assertResult(late.ordered(), query, db, `seed ${seed}, late reader`);

          // Compaction folds each row's history into one message: the sort key stays.
          server.liveQueryManager.compactQuery(client.handle!, { keepTailCount: 1, purgeTombstones: true });
          const afterCompaction = new FoldingClient(server, query.sql);
          await afterCompaction.read();
          assertResult(afterCompaction.ordered(), query, db, `seed ${seed}, reader after compaction`);
        }

        // And the queries go on change by change after the compaction.
        const tx = randomTransaction(db, rnd, nextId);
        server.liveQueryManager.applyTransaction(tx);
        for (const { query } of clients) {
          const reader = new FoldingClient(server, query.sql);
          await reader.read();
          assertResult(reader.ordered(), query, db, `seed ${seed}, after compaction and one more change`);
        }
      } finally {
        await server.stop();
      }
    }
  });

  it("a row that moves while its visible columns stay the same gets its new place", async () => {
    const db = new Database();
    db.items.set(1, { id: 1, grp: 1, score: 10, label: "a" });
    db.items.set(2, { id: 2, grp: 2, score: 20, label: "b" });
    db.items.set(3, { id: 3, grp: 3, score: 30, label: "c" });
    const server = await startServer(db);
    try {
      const sql = "SELECT grp FROM items GROUP BY grp ORDER BY max(score) DESC, grp";
      const client = new FoldingClient(server, sql);
      await client.read();
      assert.deepEqual(client.ordered(), [{ grp: 3 }, { grp: 2 }, { grp: 1 }]);

      // Group 1 overtakes the others. `{ grp: 1 }` itself does not change.
      server.liveQueryManager.applyTransaction(db.commit((tx) => tx.updateItem(1, { score: 99 })));
      const changes = await client.read();
      assert.equal(changes.length, 1, JSON.stringify(changes));
      assert.equal(changes[0]!.headers.operation, "update");
      assert.equal(typeof changes[0]!.headers.sort_key, "string");
      assert.deepEqual(client.ordered(), [{ grp: 1 }, { grp: 3 }, { grp: 2 }]);

      // A change that moves nothing sends nothing.
      server.liveQueryManager.applyTransaction(db.commit((tx) => tx.updateItem(1, { label: "other" })));
      assert.deepEqual(await client.read(), []);
    } finally {
      await server.stop();
    }
  });

  it("a step the server works out by comparing whole results still moves a row whose columns stay the same", async () => {
    const db = new Database();
    db.items.set(1, { id: 1, grp: 1, score: 10, label: "a" });
    db.items.set(2, { id: 2, grp: 2, score: 20, label: "b" });
    db.items.set(3, { id: 3, grp: 3, score: 30, label: "c" });
    const store = new SqliteShapeLogStore(":memory:");
    const server = await startServer(db, store);
    try {
      const sql = "SELECT grp FROM items GROUP BY grp ORDER BY max(score) DESC, grp";
      const client = new FoldingClient(server, sql);
      await client.read();
      assert.deepEqual(client.ordered(), [{ grp: 3 }, { grp: 2 }, { grp: 1 }]);

      // The change-by-change path gives a step up when the stored result does not have
      // a row it expects (two rows that share a key, for one). Make this step such a one.
      const getRowState = store.getRowState.bind(store);
      let refused = 0;
      store.getRowState = () => {
        refused++;
        return null;
      };
      let wholeResultReads = 0;
      const getAllRowStates = store.getAllRowStates.bind(store);
      store.getAllRowStates = (handle) => {
        wholeResultReads++;
        return getAllRowStates(handle);
      };
      try {
        server.liveQueryManager.applyTransaction(
          db.commit((tx) => {
            tx.updateItem(1, { score: 99 }); // group 1 moves to the top, `{ grp: 1 }` stays
            tx.updateItem(2, { label: "other" }); // group 2 does not move
          })
        );
      } finally {
        store.getRowState = getRowState;
        store.getAllRowStates = getAllRowStates;
      }
      assert.equal(refused > 0, true);
      assert.equal(wholeResultReads, 1);

      const changes = await client.read();
      // Only the row that moved is sent, not every row of the result.
      assert.deepEqual(changes.map((m) => m.headers.operation), ["update"]);
      assert.deepEqual(client.ordered(), [{ grp: 1 }, { grp: 3 }, { grp: 2 }]);
    } finally {
      await server.stop();
      store.close();
    }
  });

  it("a result stored before sort keys is rebuilt at restart, and followers get a key for every row", async () => {
    const dir = mkdtempSync(join(tmpdir(), "ordered-upgrade-"));
    const dbPath = join(dir, "shapes.db");
    const rnd = randomSource(7);
    const db = new Database();
    seedDatabase(db, rnd, 30);
    const nextId = { value: 1_000 };
    const queries = [QUERIES[0]!, QUERIES[3]!, QUERIES[6]!, QUERIES[7]!];
    const followers: FoldingClient[] = [];
    try {
      const store1 = new SqliteShapeLogStore(dbPath);
      const server1 = await startServer(db, store1);
      try {
        for (const query of queries) {
          const client = new FoldingClient(server1, query.sql);
          await client.read();
          followers.push(client);
        }
        server1.liveQueryManager.applyTransaction(randomTransaction(db, rnd, nextId));
        for (const client of followers) await client.read();

        // What a server from before sort keys left behind: a plan without the marker...
        const ivm = server1.liveQueryManager.getIvmStore();
        for (const [i, client] of followers.entries()) {
          const persisted = ivm.getQueryState(client.handle!)!;
          assert.match(persisted.planSignature!, /;order:sort-key-1$/);
          const { planSignature, ...withoutPlan } = persisted;
          // (the second query: state from before plans were stored at all)
          ivm.saveQueryState(
            i === 1 ? withoutPlan : { ...persisted, planSignature: planSignature!.replace(/;order:sort-key-1$/, "") }
          );
          // ...and clients that hold rows without sort keys.
          for (const [key, row] of client.rows) client.rows.set(key, { value: row.value });
        }
      } finally {
        await server1.stop();
        store1.close();
      }

      // The database moves on while the server is down.
      randomTransaction(db, rnd, nextId);

      const store2 = new SqliteShapeLogStore(dbPath);
      const server2 = await startServer(db, store2);
      try {
        await server2.liveQueryManager.ensureRehydrated();
        for (const [i, query] of queries.entries()) {
          const follower = followers[i]!;
          follower.server = server2;
          const handle = follower.handle;
          assert.ok(server2.liveQueryManager.getByHandle(handle!), `${query.sql}: handle kept`);
          assert.match(
            server2.liveQueryManager.getIvmStore().getQueryState(handle!)!.planSignature!,
            /;order:sort-key-1$/
          );

          // The follower goes on from its offset, on the same handle, and ends with a
          // sort key for every row (ordered() fails on a row without one).
          await follower.read();
          assert.equal(follower.handle, handle, `${query.sql}: no refetch`);
          assertResult(follower.ordered(), query, db, "follower after the upgrade");

          const fresh = new FoldingClient(server2, query.sql);
          await fresh.read();
          assert.equal(fresh.handle, handle);
          assertResult(fresh.ordered(), query, db, "new reader after the upgrade");
        }

        // From here on the rebuilt queries are kept change by change again.
        server2.liveQueryManager.applyTransaction(
          db.commit((tx) => tx.insertItem({ id: 5_000, grp: 1, score: 1_000, label: "top" }))
        );
        const changes = await followers[0]!.read();
        assert.deepEqual(changes.map((m) => [m.headers.operation, m.value]), [["insert", { id: 5_000, score: 1_000 }]]);
        for (const [i, query] of queries.entries()) {
          await followers[i]!.read();
          assertResult(followers[i]!.ordered(), query, db, "follower after the upgrade and a change");
        }
      } finally {
        await server2.stop();
        store2.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("a restart with stored sort keys reads nothing again and sends followers nothing", async () => {
    const dir = mkdtempSync(join(tmpdir(), "ordered-restart-"));
    const dbPath = join(dir, "shapes.db");
    const rnd = randomSource(11);
    const db = new Database();
    seedDatabase(db, rnd, 30);
    const query = QUERIES[0]!;
    try {
      const store1 = new SqliteShapeLogStore(dbPath);
      const server1 = await startServer(db, store1);
      const follower = new FoldingClient(server1, query.sql);
      try {
        await follower.read();
        server1.liveQueryManager.applyTransaction(randomTransaction(db, rnd, { value: 1_000 }));
        await follower.read();
      } finally {
        await server1.stop();
        store1.close();
      }

      let snapshots = 0;
      const store2 = new SqliteShapeLogStore(dbPath);
      const server2 = await startSlipstreamServer({
        listenHttp: false,
        store: store2,
        autoCompactThreshold: 0,
        liveQueryRehydrateMode: "persisted",
        snapshotProvider: {
          getRelationInfo: db.snapshotProvider.getRelationInfo,
          queryTableSnapshot: (def) => {
            snapshots++;
            return db.snapshotProvider.queryTableSnapshot(def);
          },
        },
      });
      try {
        await server2.liveQueryManager.ensureRehydrated();
        const resumed = new FoldingClient(server2, query.sql);
        resumed.handle = follower.handle;
        resumed.offset = follower.offset;
        for (const [key, row] of follower.rows) resumed.rows.set(key, row);
        assert.deepEqual(await resumed.read(), []);
        assert.equal(snapshots, 0);

        server2.liveQueryManager.applyTransaction(
          db.commit((tx) => tx.insertItem({ id: 5_000, grp: 1, score: 1_000, label: "top" }))
        );
        assert.equal((await resumed.read()).length, 1);
        assertResult(resumed.ordered(), query, db, "after a restart and a change");
      } finally {
        await server2.stop();
        store2.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("a query that slept through changes wakes with every row in its place", async () => {
    const rnd = randomSource(5);
    const db = new Database();
    seedDatabase(db, rnd, 30);
    const nextId = { value: 1_000 };
    const server = await startServer(db);
    try {
      const queries = [QUERIES[0]!, QUERIES[5]!, QUERIES[6]!, QUERIES[7]!, QUERIES[8]!];
      const clients: FoldingClient[] = [];
      for (const query of queries) {
        const client = new FoldingClient(server, query.sql);
        await client.read();
        clients.push(client);
      }
      // A group that moves during the sleep while its visible columns stay the same.
      {
        const moving = clients[2]!; // SELECT grp ... ORDER BY max(score) DESC, grp
        assert.equal(server.liveQueryManager.hibernateQuery(moving.handle!), true);
        const last = Number(moving.ordered().at(-1)!.grp);
        const member = [...db.items.values()].find((r) => r.grp === last)!;
        server.liveQueryManager.applyTransaction(db.commit((tx) => tx.updateItem(member.id, { score: 10_000 })));
        await moving.read();
        assert.equal(moving.ordered()[0]!.grp, last);
        assertResult(moving.ordered(), queries[2]!, db, "a group that moved during the sleep");
      }
      for (let round = 0; round < 3; round++) {
        for (const client of clients) {
          assert.equal(server.liveQueryManager.hibernateQuery(client.handle!), true, client.sql);
        }
        for (let i = 0; i < 3; i++) server.liveQueryManager.applyTransaction(randomTransaction(db, rnd, nextId));
        for (const [i, query] of queries.entries()) {
          const handle = clients[i]!.handle;
          await clients[i]!.read();
          assert.equal(clients[i]!.handle, handle, `${query.sql}: no refetch`);
          assertResult(clients[i]!.ordered(), query, db, `round ${round}, after waking`);
        }
        // Awake, the queries are kept change by change.
        server.liveQueryManager.applyTransaction(randomTransaction(db, rnd, nextId));
        for (const [i, query] of queries.entries()) {
          await clients[i]!.read();
          assertResult(clients[i]!.ordered(), query, db, `round ${round}, awake`);
          const late = new FoldingClient(server, query.sql);
          await late.read();
          assertResult(late.ordered(), query, db, `round ${round}, late reader`);
        }
      }
    } finally {
      await server.stop();
    }
  });

  it("values of mixed types: the rows format, a client's order and the rows LIMIT keeps all agree", async () => {
    // `payload->'v'` is a JSON number in one row and a JSON string, boolean, array or
    // object in the next. Compared in pairs such values have no consistent order
    // (2 < "10" as numbers, "10" < "1a" and "1a" < "2" as text), so every place that
    // orders the result has to use the one order the sort key gives.
    const docsRel: RelationInfo = {
      oid: 30403,
      schema: "public",
      table: "docs",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
        { name: "payload", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false },
      ],
    };
    const values = [20, "10", 5, "abc", true, "1a", 2, { a: 1 }, [1, 2], null, "2", 10, false, "x"];
    const docs = new Map<number, RowData>();
    values.forEach((v, i) => docs.set(i + 1, { id: i + 1, payload: JSON.stringify({ v }) }));
    docs.set(values.length + 1, { id: values.length + 1, payload: "{}" });
    let lsn = 100n;
    let xid = 100;
    const server = await startSlipstreamServer({
      listenHttp: false,
      autoCompactThreshold: 0,
      snapshotProvider: {
        getRelationInfo: async (_schema, table) => (table === "docs" ? docsRel : null),
        queryTableSnapshot: async () => ({
          relation: docsRel,
          lsn,
          rows: [...docs.values()].map((r) => ({ ...r })),
        }),
      },
    });
    try {
      for (const direction of ["", " DESC"]) {
        const sql = `SELECT id FROM docs ORDER BY payload->'v'${direction}, id`;
        const client = new FoldingClient(server, sql);
        const limited = new FoldingClient(server, `${sql} LIMIT 4`);
        const check = async (what: string) => {
          await client.read();
          await limited.read();
          const ids = client.ordered().map((r) => r.id);
          assert.equal(ids.length, docs.size, `${what}: ${sql}`);
          assert.deepEqual((await rowsFormat(server, sql)).map((r) => r.id), ids, `${what}: ${sql}, format=rows`);
          const late = new FoldingClient(server, sql);
          await late.read();
          assert.deepEqual(late.ordered().map((r) => r.id), ids, `${what}: ${sql}, late reader`);
          assert.deepEqual(limited.ordered().map((r) => r.id), ids.slice(0, 4), `${what}: ${sql} LIMIT 4`);
          assert.deepEqual(
            (await rowsFormat(server, `${sql} LIMIT 4`)).map((r) => r.id),
            ids.slice(0, 4),
            `${what}: ${sql} LIMIT 4, format=rows`
          );
        };
        await check("first read");

        // Rows of each kind arrive, change kind and leave, one transaction at a time.
        const rnd = randomSource(direction ? 3041 : 3042);
        for (let step = 0; step < 40; step++) {
          const id = 1 + rnd.int(docs.size + 3);
          const old = docs.get(id);
          const next: RowData = { id, payload: JSON.stringify({ v: rnd.pick(values) }) };
          const changes: WalChange[] = [];
          if (!old) {
            docs.set(id, next);
            changes.push({ kind: "insert", relation: docsRel, newRow: { ...next } });
          } else if (rnd.int(4) === 0 && docs.size > 6) {
            docs.delete(id);
            changes.push({ kind: "delete", relation: docsRel, oldRow: { ...old }, keyRow: null });
          } else {
            docs.set(id, next);
            changes.push({
              kind: "update",
              relation: docsRel,
              oldRow: { ...old },
              keyRow: null,
              newRow: { ...next },
              unchangedToastColumns: new Set(),
            });
          }
          lsn += 10n;
          server.liveQueryManager.applyTransaction({ xid: ++xid, lsn, commitTimestampUs: 1n, changes });
          await check(`step ${step}`);
        }
      }
    } finally {
      await server.stop();
    }
  });
});

describe("LiveQueryStream with ORDER BY", () => {
  const waitFor = async (check: () => boolean, what: () => string) => {
    const deadline = Date.now() + 15_000;
    while (!check()) {
      if (Date.now() > deadline) assert.fail(what());
      await new Promise((resolve) => setTimeout(resolve, 2));
    }
  };

  it("keeps rows in order through single changes and large batches", async () => {
    const rnd = randomSource(42);
    const db = new Database();
    seedDatabase(db, rnd, 60);
    const nextId = { value: 1_000 };
    const server = await startSlipstreamServer({
      listenHttp: false,
      snapshotProvider: db.snapshotProvider,
      autoCompactThreshold: 0,
      livePollTimeoutMs: 500,
    });
    const queries = [QUERIES[0]!, QUERIES[2]!, QUERIES[3]!, QUERIES[6]!, QUERIES[7]!];
    const streams = queries.map(
      (query) =>
        new LiveQueryStream<RowData>({
          url: "http://localhost/v1/query",
          sql: query.sql,
          liveSse: false,
          fetchClient: (input, init) => server.handler(new Request(input, init)),
        })
    );
    const same = (a: RowData[], b: RowData[]) => {
      try {
        assert.deepEqual(a, b);
        return true;
      } catch {
        return false;
      }
    };
    try {
      for (const [i, query] of queries.entries()) {
        streams[i]!.subscribe(() => {});
        assert.deepEqual(await streams[i]!.waitForUpToDate(), query.expected(db), query.sql);
      }
      for (let step = 0; step < 60; step++) {
        // Every fifth step is far more than the client places one by one.
        const tx =
          step % 5 === 4
            ? db.commit((t) => {
                for (const id of [...db.items.keys()].slice(0, 30)) t.updateItem(id, { score: rnd.int(200) - 100 });
                for (let k = 0; k < 60; k++) {
                  t.insertItem({ id: nextId.value++, grp: 1 + rnd.int(4), score: rnd.int(200) - 100, label: rnd.pick(LABELS) });
                }
                for (const id of [...db.items.keys()].slice(30, 70)) t.deleteItem(id);
              })
            : randomTransaction(db, rnd, nextId);
        server.liveQueryManager.applyTransaction(tx);
        for (const [i, query] of queries.entries()) {
          const expected = query.expected(db);
          await waitFor(
            () => same(streams[i]!.rows, expected),
            () =>
              `step ${step}: ${query.sql}\n  client:   ${JSON.stringify(streams[i]!.rows)}\n  expected: ${JSON.stringify(expected)}`
          );
          // Reading twice gives the same rows, in a new array each time.
          assert.deepEqual(streams[i]!.rows, expected);
          assert.notEqual(streams[i]!.rows, streams[i]!.rows);
        }
      }
    } finally {
      for (const stream of streams) stream.close();
      await server.stop();
    }
  });

  it("orders by sort key then message key, with rows that have no key yet last", async () => {
    const insert = (key: string, id: number, sortKey?: string) => ({
      key,
      value: { id },
      headers: { operation: "insert", ...(sortKey !== undefined ? { sort_key: sortKey } : {}) },
    });
    const read = async (messages: unknown[]) => {
      const stream = new LiveQueryStream<{ id: number }>({
        url: "http://electric.local/v1/query",
        sql: "SELECT id FROM items ORDER BY id",
        subscribe: false,
        fetchClient: async () => Response.json([...messages, { headers: { control: "up-to-date" } }]),
      });
      try {
        return (await stream.waitForUpToDate()).map((r) => r.id);
      } finally {
        stream.close();
      }
    };
    // Plain code-unit order: "A" < "a", a key is before any key it is a prefix of.
    assert.deepEqual(
      await read([insert("k1", 1, "b"), insert("k2", 2, "a0"), insert("k3", 3, "a"), insert("k4", 4, "B")]),
      [4, 3, 2, 1]
    );
    // Equal sort keys: by message key.
    assert.deepEqual(await read([insert("z", 1, "a"), insert("m", 2, "a"), insert("a", 3, "a")]), [3, 2, 1]);
    // An update without a sort key keeps the row's place; one with a key moves it.
    assert.deepEqual(
      await read([
        insert("k1", 1, "a"),
        insert("k2", 2, "b"),
        insert("k3", 3, "c"),
        { key: "k2", value: { id: 20 }, headers: { operation: "update" } },
        { key: "k1", value: {}, headers: { operation: "update", sort_key: "d" } },
      ]),
      [20, 3, 1]
    );
    // Rows a server from before sort keys wrote, next to rows that have one.
    assert.deepEqual(await read([insert("k1", 1), insert("k2", 2, "b"), insert("k0", 0), insert("k3", 3, "a")]), [3, 2, 0, 1]);
  });
});
