/**
 * Shared by `creation-crash.test.ts` and the process it crashes
 * (`creation-crash-child.ts`): a tiny "Postgres" (two tables and three committed
 * transactions), a server on a SQLite file, and clients that keep their handle,
 * offset and rows the way a real client does.
 */

import {
  CHUNK_LAST_OFFSET_HEADER,
  CHUNK_UP_TO_DATE_HEADER,
  SHAPE_HANDLE_HEADER,
  SqliteShapeLogStore,
  startServer as startSlipstreamServer,
  type CommittedTransaction,
  type RelationInfo,
  type RowData,
  type RunningSlipstreamServer,
  type SnapshotProvider,
  type WalChange,
} from "../src/index.ts";

export const itemsRel: RelationInfo = {
  oid: 7001,
  schema: "public",
  table: "items",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "tenant", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "val", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
  ],
};

export const tenantsRel: RelationInfo = {
  oid: 7002,
  schema: "public",
  table: "tenants",
  replicaIdentity: "f",
  columns: [
    { name: "name", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "label", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

/** A table nothing subscribes to. */
export const auditRel: RelationInfo = {
  oid: 7003,
  schema: "public",
  table: "audit",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
  ],
};

type Tables = { items: Map<string, RowData>; tenants: Map<string, RowData> };

export function initialTables(): Tables {
  return {
    items: new Map([
      ["1", { id: "1", tenant: "a", val: "10" }],
      ["2", { id: "2", tenant: "b", val: "20" }],
    ]),
    tenants: new Map([
      ["a", { name: "a", label: "A" }],
      ["b", { name: "b", label: "B" }],
    ]),
  };
}

const insert = (relation: RelationInfo, newRow: RowData): WalChange => ({
  kind: "insert",
  relation,
  newRow,
});
const update = (relation: RelationInfo, oldRow: RowData, newRow: RowData): WalChange => ({
  kind: "update",
  relation,
  oldRow,
  keyRow: null,
  newRow,
  unchangedToastColumns: new Set(),
});
const del = (relation: RelationInfo, oldRow: RowData): WalChange => ({
  kind: "delete",
  relation,
  oldRow,
  keyRow: null,
});

/**
 * The transactions "Postgres" committed, in order. Each of the first two changes the
 * answer of the shape, the filter query and the aggregate query in `SUBSCRIPTIONS`;
 * the second also changes the joined table, so it changes the join queries too.
 */
export const TRANSACTIONS: CommittedTransaction[] = [
  {
    xid: 501,
    lsn: 100n,
    commitTimestampUs: 1n,
    changes: [
      insert(itemsRel, { id: "3", tenant: "a", val: "30" }),
      update(itemsRel, { id: "1", tenant: "a", val: "10" }, { id: "1", tenant: "a", val: "11" }),
    ],
  },
  {
    xid: 502,
    lsn: 200n,
    commitTimestampUs: 2n,
    changes: [
      insert(itemsRel, { id: "4", tenant: "a", val: "40" }),
      update(itemsRel, { id: "2", tenant: "b", val: "20" }, { id: "2", tenant: "a", val: "20" }),
      del(itemsRel, { id: "3", tenant: "a", val: "30" }),
      update(tenantsRel, { name: "a", label: "A" }, { name: "a", label: "Alpha" }),
    ],
  },
  {
    xid: 503,
    lsn: 300n,
    commitTimestampUs: 3n,
    changes: [
      insert(itemsRel, { id: "5", tenant: "b", val: "50" }),
      update(itemsRel, { id: "4", tenant: "a", val: "40" }, { id: "4", tenant: "a", val: "44" }),
    ],
  },
];

export function tablesAfter(txCount: number): Tables {
  const tables = initialTables();
  for (const tx of TRANSACTIONS.slice(0, txCount)) {
    for (const change of tx.changes) {
      if (change.kind === "truncate") continue;
      const table = change.relation.table === "items" ? tables.items : tables.tenants;
      const pk = change.relation.table === "items" ? "id" : "name";
      if (change.kind === "delete") table.delete(String(change.oldRow![pk]));
      else table.set(String(change.newRow[pk]), change.newRow);
    }
  }
  return tables;
}

export interface Subscription {
  name: string;
  /** Path and query, without handle and offset. */
  path: string;
  cols: string[];
  /** What Postgres would answer, as sorted `col=value|...` lines. */
  expected(tables: Tables): string[];
}

const line = (row: Record<string, unknown>, cols: string[]): string =>
  cols.map((c) => `${c}=${String(row[c])}`).join("|");

const query = (sql: string): string => `/v1/query?sql=${encodeURIComponent(sql)}`;

export const SUBSCRIPTIONS: Subscription[] = [
  {
    name: "shape of tenant a",
    path: `/v1/shape?table=items&where=${encodeURIComponent("tenant = 'a'")}`,
    cols: ["id", "tenant", "val"],
    expected: (t) =>
      [...t.items.values()]
        .filter((r) => r.tenant === "a")
        .map((r) => line(r, ["id", "tenant", "val"]))
        .sort(),
  },
  {
    name: "live query with a filter",
    path: query(`SELECT id, val FROM items WHERE tenant = 'a'`),
    cols: ["id", "val"],
    expected: (t) =>
      [...t.items.values()]
        .filter((r) => r.tenant === "a")
        .map((r) => line(r, ["id", "val"]))
        .sort(),
  },
  {
    // Applying a transaction twice shows here even when the rows look the same.
    name: "live query with an aggregate",
    path: query(`SELECT tenant, COUNT(*) AS n, SUM(val) AS total FROM items GROUP BY tenant`),
    cols: ["tenant", "n", "total"],
    expected: (t) => {
      const groups = new Map<string, { n: number; total: number }>();
      for (const r of t.items.values()) {
        const g = groups.get(String(r.tenant)) ?? { n: 0, total: 0 };
        g.n++;
        g.total += Number(r.val);
        groups.set(String(r.tenant), g);
      }
      return [...groups].map(([tenant, g]) => line({ tenant, ...g }, ["tenant", "n", "total"])).sort();
    },
  },
  {
    name: "live query with a join",
    path: query(`SELECT i.id, t.label FROM items i JOIN tenants t ON t.name = i.tenant`),
    cols: ["id", "label"],
    expected: (t) =>
      [...t.items.values()]
        .map((r) => line({ id: r.id, label: t.tenants.get(String(r.tenant))?.label }, ["id", "label"]))
        .sort(),
  },
];

/**
 * A second query that joins `tenants` on the same column, so it shares the stored
 * copy of `tenants` with "live query with a join". Not part of `SUBSCRIPTIONS`:
 * only the tests about that shared copy follow it.
 */
export const SECOND_JOIN: Subscription = {
  name: "second live query with a join",
  path: query(`SELECT i.id, i.val, t.label FROM items i JOIN tenants t ON t.name = i.tenant`),
  cols: ["id", "val", "label"],
  expected: (t) =>
    [...t.items.values()]
      .map((r) =>
        line({ id: r.id, val: r.val, label: t.tenants.get(String(r.tenant))?.label }, ["id", "val", "label"])
      )
      .sort(),
};

export function subscriptionOf(client: { name: string }): Subscription {
  const sub = [...SUBSCRIPTIONS, SECOND_JOIN].find((s) => s.name === client.name);
  if (!sub) throw new Error(`no subscription named "${client.name}"`);
  return sub;
}

/**
 * Serves snapshots of the state after `snapshotOfTxCount()` transactions, with the
 * matching LSN, and counts how often it is asked.
 */
export function snapshotProvider(snapshotOfTxCount: () => number): SnapshotProvider & {
  calls: number;
  /** Runs after a snapshot has read its rows and before it is handed over. */
  afterRead?: (table: string) => void | Promise<void>;
} {
  const provider = {
    calls: 0,
    afterRead: undefined as undefined | ((table: string) => void | Promise<void>),
    async getRelationInfo(_schema: string, table: string) {
      return table === "items" ? itemsRel : table === "tenants" ? tenantsRel : null;
    },
    async queryTableSnapshot(def: { table: string }) {
      provider.calls++;
      const n = snapshotOfTxCount();
      const tables = tablesAfter(n);
      const lsn = n === 0 ? 50n : TRANSACTIONS[n - 1]!.lsn;
      await provider.afterRead?.(def.table);
      return def.table === "items"
        ? { relation: itemsRel, lsn, rows: [...tables.items.values()] }
        : { relation: tenantsRel, lsn, rows: [...tables.tenants.values()] };
    },
  };
  return provider;
}

export async function startServer(
  dbFile: string,
  provider: SnapshotProvider,
  /** Keeps live query state in its own SQLite file instead of the shape store's. */
  ivmSqlitePath?: string
): Promise<{ server: RunningSlipstreamServer; store: SqliteShapeLogStore }> {
  const store = new SqliteShapeLogStore(dbFile);
  const server = await startSlipstreamServer({
    port: 0,
    store,
    snapshotProvider: provider,
    ivmSqlitePath,
    // What a server with a database URL does: restart from stored state, no snapshot.
    liveQueryRehydrateMode: "persisted",
    autoCompactThreshold: 0,
  });
  return { server, store };
}

/** What a client holds between requests. */
export interface ClientState {
  name: string;
  handle: string | null;
  offset: string;
  rows: Record<string, Record<string, unknown>>;
  /** Times the server told this client to start over (`409`). */
  refetches: number;
}

export function newClient(name: string): ClientState {
  return { name, handle: null, offset: "-1", rows: {}, refetches: 0 };
}

/** Requests until the server says the client is up to date, like a real client. */
export async function catchUp(baseUrl: string, client: ClientState): Promise<void> {
  const sub = subscriptionOf(client);
  for (let request = 0; request < 50; request++) {
    const res = await fetch(
      `${baseUrl}${sub.path}&offset=${client.offset}` +
        (client.handle ? `&handle=${client.handle}` : "")
    );
    if (res.status === 409) {
      await res.arrayBuffer();
      client.handle = null;
      client.offset = "-1";
      client.rows = {};
      client.refetches++;
      continue;
    }
    if (res.status !== 200) {
      throw new Error(`${client.name}: HTTP ${res.status} ${await res.text()}`);
    }
    const messages = (await res.json()) as Array<{
      key?: string;
      value?: Record<string, unknown>;
      headers: { operation?: string; control?: string };
    }>;
    for (const msg of messages) {
      const op = msg.headers.operation;
      if (!op || msg.key === undefined) continue;
      if (op === "delete") {
        if (!(msg.key in client.rows)) {
          throw new Error(`${client.name}: delete of ${msg.key}, which the client does not hold`);
        }
        delete client.rows[msg.key];
      } else if (op === "insert") {
        if (msg.key in client.rows) {
          throw new Error(`${client.name}: second insert of ${msg.key}`);
        }
        client.rows[msg.key] = { ...msg.value };
      } else {
        if (!(msg.key in client.rows)) {
          throw new Error(`${client.name}: update of ${msg.key}, which the client does not hold`);
        }
        client.rows[msg.key] = { ...client.rows[msg.key], ...msg.value };
      }
    }
    client.handle = res.headers.get(SHAPE_HANDLE_HEADER) ?? client.handle;
    client.offset = res.headers.get(CHUNK_LAST_OFFSET_HEADER) ?? client.offset;
    if (res.headers.has(CHUNK_UP_TO_DATE_HEADER)) return;
  }
  throw new Error(`${client.name}: not up to date after 50 requests`);
}

export function answerOf(client: ClientState): string[] {
  const sub = subscriptionOf(client);
  return Object.values(client.rows)
    .map((row) => line(row, sub.cols))
    .sort();
}
