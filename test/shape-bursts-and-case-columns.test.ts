/**
 * Issue #163: more new shapes at once than `maxConcurrentSnapshots` wait in line for a
 * snapshot slot instead of being refused with 400; when the line is full or the wait runs
 * out, `/v1/shape` answers 503 with Retry-After (as `/v1/query` does), which clients retry.
 *
 * Issue #165: a table whose column names differ only by case (`"Id"` beside `id`) can be
 * synced; names are matched exactly, as Postgres does.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { createElectricHttpHandler } from "../src/http/handler.ts";
import { createLiveQueryHttpHandler } from "../src/live/http-handler.ts";
import { LiveQueryManager } from "../src/live/live-query-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type {
  CommittedTransaction,
  RelationInfo,
  RowData,
  ShapeDefinition,
  SnapshotProvider,
  TableSnapshot,
} from "../src/types.ts";

function tableRel(table: string, oid: number): RelationInfo {
  return {
    oid,
    schema: "public",
    table,
    replicaIdentity: "f",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
      { name: "tenant", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false, notNull: true },
    ],
  };
}

/** Snapshots that stay open until released, so a test controls how many are in flight. */
function gatedProvider(tables: Map<string, RelationInfo>) {
  const gates: Array<() => void> = [];
  let open = false;
  let inFlight = 0;
  let peak = 0;
  const provider: SnapshotProvider = {
    async getRelationInfo(_schema, table) {
      return tables.get(table) ?? null;
    },
    async queryTableSnapshot(def: ShapeDefinition): Promise<TableSnapshot> {
      inFlight++;
      peak = Math.max(peak, inFlight);
      try {
        if (!open) await new Promise<void>((resolve) => gates.push(resolve));
        const relation = tables.get(def.table)!;
        return {
          relation,
          lsn: 100n,
          pgSnapshot: { xmin: 10n, xmax: 10n, xipList: [] },
          rows: [{ id: "1", tenant: "1" }],
        };
      } finally {
        inFlight--;
      }
    },
  };
  return {
    provider,
    waitingSnapshots: () => gates.length,
    peak: () => peak,
    openAll() {
      open = true;
      for (const release of gates.splice(0)) release();
    },
  };
}

async function until(check: () => boolean, what: string): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (!check()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 2));
  }
}

const shapeUrl = (table: string, where?: string) =>
  `http://localhost/v1/shape?table=${table}&offset=-1` +
  (where ? `&where=${encodeURIComponent(where)}` : "");

describe("a burst of new shapes (#163)", () => {
  it("serializes snapshots above the RSS threshold and still shares matching requests", async () => {
    const tables = new Map(["a", "b", "c"].map((name, i) => [name, tableRel(name, 7000 + i)]));
    const gate = gatedProvider(tables);
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new LiveQueryManager({
      store, snapshotProvider: gate.provider, maxConcurrentSnapshots: 3, snapshotPressureMb: 1,
    });
    try {
      const handler = createElectricHttpHandler({ liveQueryManager: manager });
      const requests = ["a", "b", "b", "c"].map(t => handler(new Request(shapeUrl(t))));
      await until(() => gate.waitingSnapshots() > 0, "first snapshot");
      await new Promise(r => setTimeout(r, 20));
      assert.equal(gate.waitingSnapshots(), 1);
      gate.openAll();
      const answers = await Promise.all(requests);
      assert.deepEqual(answers.map(r => r.status), [200, 200, 200, 200]);
      assert.equal(gate.peak(), 1);
      assert.equal(store.listHandles().length, 3);
      assert.equal(answers[1]!.headers.get("electric-handle"), answers[2]!.headers.get("electric-handle"));
    } finally {
      gate.openAll();
      manager.close();
      store.close();
    }
  });

  it("waits in line for a snapshot slot: every client is served, never more snapshots than the limit at once", async () => {
    const tables = new Map<string, RelationInfo>();
    for (let i = 0; i < 12; i++) tables.set(`t${i}`, tableRel(`t${i}`, 5000 + i));
    const gate = gatedProvider(tables);
    const manager = new LiveQueryManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider: gate.provider,
      maxConcurrentSnapshots: 3,
    });
    const handler = createElectricHttpHandler({ liveQueryManager: manager });
    try {
      // 12 tables, and a second client for each of the first 4 (shares the creation).
      const requests = [...tables.keys(), "t0", "t1", "t2", "t3"].map((t) =>
        handler(new Request(shapeUrl(t)))
      );
      await until(() => gate.waitingSnapshots() === 3, "3 snapshots in flight");
      await new Promise((r) => setTimeout(r, 20));
      assert.equal(gate.waitingSnapshots(), 3, "the 4th snapshot waits for a slot");
      gate.openAll();
      const answers = await Promise.all(requests);
      assert.deepEqual([...new Set(answers.map((r) => r.status))], [200]);
      assert.ok(gate.peak() <= 3, `at most 3 snapshots at once, saw ${gate.peak()}`);
      const handles = answers.map((r) => r.headers.get("electric-handle"));
      assert.equal(handles[0], handles[12], "two clients of one shape share it");
      assert.equal(new Set(handles).size, 12);
    } finally {
      manager.close();
    }
  });

  it("answers 503 with Retry-After, never 400, when the wait runs out or the line is full", async () => {
    const tables = new Map<string, RelationInfo>();
    for (let i = 0; i < 6; i++) tables.set(`t${i}`, tableRel(`t${i}`, 6000 + i));
    const gate = gatedProvider(tables);
    const manager = new LiveQueryManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider: gate.provider,
      maxConcurrentSnapshots: 1,
      maxQueuedSnapshots: 1,
      snapshotQueueWaitMs: 100,
    });
    const handler = createElectricHttpHandler({ liveQueryManager: manager });
    try {
      const first = handler(new Request(shapeUrl("t0")));
      await until(() => gate.waitingSnapshots() === 1, "the first snapshot");
      const queued = handler(new Request(shapeUrl("t1")));
      await new Promise((r) => setTimeout(r, 10));
      // The line (1 place) is full: refused at once.
      const full = await handler(new Request(shapeUrl("t2")));
      assert.equal(full.status, 503);
      assert.equal(full.headers.get("retry-after"), "1");
      assert.equal(full.headers.get("cache-control"), "no-store");
      // The queued one runs out of time.
      const timedOut = await queued;
      assert.equal(timedOut.status, 503);
      assert.equal(timedOut.headers.get("retry-after"), "1");
      gate.openAll();
      assert.equal((await first).status, 200);
      // Once there is room again the same shapes are served.
      assert.equal((await handler(new Request(shapeUrl("t1")))).status, 200);
      assert.equal((await handler(new Request(shapeUrl("t2")))).status, 200);
    } finally {
      manager.close();
    }
  });

  it("a slot handed to a request whose query was created meanwhile passes on to the next in line", async () => {
    const tables = new Map<string, RelationInfo>([["t0", tableRel("t0", 7000)], ["t1", tableRel("t1", 7001)]]);
    const gate = gatedProvider(tables);
    const manager = new LiveQueryManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider: gate.provider,
      maxConcurrentSnapshots: 1,
    });
    const handler = createLiveQueryHttpHandler({ liveQueryManager: manager });
    const query = (sql: string) =>
      handler(new Request(`http://localhost/v1/query?sql=${encodeURIComponent(sql)}&format=rows`));
    try {
      const a = query("SELECT id FROM t0 WHERE tenant = 1");
      await until(() => gate.waitingSnapshots() === 1, "the first snapshot");
      const b = query("SELECT id FROM t0 WHERE tenant = 2");
      const c = query("SELECT id FROM t1");
      await new Promise((r) => setTimeout(r, 10));
      gate.openAll();
      const answers = await Promise.all([a, b, c]);
      assert.deepEqual(answers.map((r) => r.status), [200, 200, 200]);
    } finally {
      manager.close();
    }
  });

  it("requests for a query already waiting in line share its turn: no extra place, no later turn", async () => {
    const tables = new Map<string, RelationInfo>();
    for (const t of ["a", "b", "c"]) tables.set(t, tableRel(t, 7100 + t.charCodeAt(0)));
    const gate = gatedProvider(tables);
    const manager = new LiveQueryManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider: gate.provider,
      maxConcurrentSnapshots: 1,
      maxQueuedSnapshots: 2,
    });
    const handler = createElectricHttpHandler({ liveQueryManager: manager });
    try {
      const a = handler(new Request(shapeUrl("a")));
      await until(() => gate.waitingSnapshots() === 1, "the first snapshot");
      const b1 = handler(new Request(shapeUrl("b")));
      const c = handler(new Request(shapeUrl("c")));
      await new Promise((r) => setTimeout(r, 10));
      // The line is full (b, c), but b is in it already: the second b joins its turn.
      const b2 = handler(new Request(shapeUrl("b")));
      await new Promise((r) => setTimeout(r, 10));
      gate.openAll();
      const answers = await Promise.all([a, b1, c, b2]);
      assert.deepEqual(answers.map((r) => r.status), [200, 200, 200, 200]);
      assert.equal(answers[1]!.headers.get("electric-handle"), answers[3]!.headers.get("electric-handle"));
    } finally {
      manager.close();
    }
  });

  it("closing the manager refuses requests still in line", async () => {
    const tables = new Map<string, RelationInfo>([["t0", tableRel("t0", 8000)], ["t1", tableRel("t1", 8001)]]);
    const gate = gatedProvider(tables);
    const manager = new LiveQueryManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider: gate.provider,
      maxConcurrentSnapshots: 1,
    });
    const handler = createElectricHttpHandler({ liveQueryManager: manager });
    const first = handler(new Request(shapeUrl("t0")));
    await until(() => gate.waitingSnapshots() === 1, "the first snapshot");
    const queued = handler(new Request(shapeUrl("t1")));
    await new Promise((r) => setTimeout(r, 10));
    manager.close();
    const res = await queued;
    assert.equal(res.status, 503);
    gate.openAll();
    await first.catch(() => {});
  });
});

describe("columns whose names differ only by case (#165)", () => {
  const caseRel: RelationInfo = {
    oid: 9100,
    schema: "public",
    table: "t_case",
    replicaIdentity: "f",
    columns: [
      { name: "Id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
      { name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: false },
    ],
  };
  const rows: RowData[] = [
    { Id: "1", id: "lower" },
    { Id: "2", id: "other" },
    { Id: "3", id: "upper" },
  ];
  const provider: SnapshotProvider = {
    async getRelationInfo(_s, t) {
      return t === "t_case" ? caseRel : null;
    },
    async queryTableSnapshot(): Promise<TableSnapshot> {
      return {
        relation: caseRel,
        lsn: 100n,
        pgSnapshot: { xmin: 10n, xmax: 10n, xipList: [] },
        rows: rows.map((r) => ({ ...r })),
      };
    },
  };

  type Message = { key?: string; value?: RowData; headers: Record<string, unknown> };

  it("a shape filter on id and \"Id\" selects what Postgres selects, and follows changes", async () => {
    const manager = new LiveQueryManager({ store: new SqliteShapeLogStore(":memory:"), snapshotProvider: provider });
    const handler = createElectricHttpHandler({ liveQueryManager: manager });
    try {
      // Postgres: id = 'lower' picks row 1, "Id" > 2 picks row 3.
      const res = await handler(new Request(shapeUrl("t_case", `id = 'lower' OR "Id" > 2`)));
      assert.equal(res.status, 200, await res.clone().text());
      const handle = res.headers.get("electric-handle")!;
      let offset = res.headers.get("electric-offset")!;
      const values = ((await res.json()) as Message[])
        .filter((m) => m.value)
        .map((m) => m.value!);
      assert.deepEqual(
        values.map((v) => [v.Id, v.id]).sort(),
        [["1", "lower"], ["3", "upper"]]
      );

      const tx: CommittedTransaction = {
        xid: 501,
        lsn: 200n,
        commitTimestampUs: 1000n,
        changes: [
          { kind: "insert", relation: caseRel, newRow: { Id: "4", id: "lower" } },
          { kind: "insert", relation: caseRel, newRow: { Id: "0", id: "x" } },
          {
            kind: "update",
            relation: caseRel,
            oldRow: { Id: "2", id: "other" },
            keyRow: { Id: "2" },
            newRow: { Id: "2", id: "lower" },
            unchangedToastColumns: new Set(),
          },
        ],
      };
      await manager.applyTransaction(tx);

      const seen: RowData[] = [];
      for (let i = 0; i < 5 && seen.length < 2; i++) {
        const next = await handler(
          new Request(`http://localhost/v1/shape?table=t_case&where=${encodeURIComponent(`id = 'lower' OR "Id" > 2`)}&handle=${encodeURIComponent(handle)}&offset=${encodeURIComponent(offset)}`)
        );
        assert.equal(next.status, 200, await next.clone().text());
        offset = next.headers.get("electric-offset")!;
        for (const m of (await next.json()) as Message[]) if (m.value) seen.push(m.value);
      }
      assert.deepEqual(seen.map((v) => v.Id).sort(), ["2", "4"]);
    } finally {
      manager.close();
    }
  });

  it("a shape filter on only one of the two names", async () => {
    const manager = new LiveQueryManager({ store: new SqliteShapeLogStore(":memory:"), snapshotProvider: provider });
    const handler = createElectricHttpHandler({ liveQueryManager: manager });
    try {
      const byLower = await handler(new Request(shapeUrl("t_case", `id = 'other'`)));
      assert.equal(byLower.status, 200);
      const lowerRows = ((await byLower.json()) as Message[]).filter((m) => m.value);
      assert.deepEqual(lowerRows.map((m) => m.value!.Id), ["2"]);

      const byUpper = await handler(new Request(shapeUrl("t_case", `"Id" = 3`)));
      assert.equal(byUpper.status, 200);
      const upperRows = ((await byUpper.json()) as Message[]).filter((m) => m.value);
      assert.deepEqual(upperRows.map((m) => m.value!.id), ["upper"]);
    } finally {
      manager.close();
    }
  });

  it("a live query reads both columns", async () => {
    const manager = new LiveQueryManager({ store: new SqliteShapeLogStore(":memory:"), snapshotProvider: provider });
    const handler = createLiveQueryHttpHandler({ liveQueryManager: manager });
    try {
      const sql = `SELECT "Id", id FROM t_case WHERE id <> 'other' ORDER BY "Id"`;
      const res = await handler(
        new Request(`http://localhost/v1/query?sql=${encodeURIComponent(sql)}&format=rows`)
      );
      assert.equal(res.status, 200, await res.clone().text());
      const body = await res.text();
      assert.match(body, /lower/);
      assert.match(body, /upper/);
      assert.doesNotMatch(body, /other/);
    } finally {
      manager.close();
    }
  });
});

describe("USING joins and names that differ by case (#165 review)", () => {
  const rel = (table: string, oid: number, cols: string[]): RelationInfo => ({
    oid,
    schema: "public",
    table,
    replicaIdentity: "f",
    columns: cols.map((name, i) => ({
      name,
      typeOid: 23,
      typeName: "int4",
      typeMod: -1,
      isKey: i === 0,
      ...(i === 0 ? { pkIndex: 0 } : {}),
      notNull: true,
    })),
  });
  const rels = new Map<string, { relation: RelationInfo; rows: RowData[] }>([
    ["ja", { relation: rel("ja", 9201, ["id", "x"]), rows: [{ id: "1", x: "10" }, { id: "2", x: "20" }] }],
    ["jb", { relation: rel("jb", 9202, ["id", "y"]), rows: [{ id: "1", y: "100" }, { id: "3", y: "300" }] }],
    ["jc", { relation: rel("jc", 9203, ["cid", "z"]), rows: [{ cid: "1", z: "7" }] }],
  ]);
  const provider: SnapshotProvider = {
    async getRelationInfo(_s, t) {
      return rels.get(t)?.relation ?? null;
    },
    async queryTableSnapshot(def): Promise<TableSnapshot> {
      const entry = rels.get(def.table)!;
      return {
        relation: entry.relation,
        lsn: 100n,
        pgSnapshot: { xmin: 10n, xmax: 10n, xipList: [] },
        rows: entry.rows.map((r) => ({ ...r })),
      };
    },
  };

  async function rowsOf(sql: string): Promise<string> {
    const manager = new LiveQueryManager({ store: new SqliteShapeLogStore(":memory:"), snapshotProvider: provider });
    const handler = createLiveQueryHttpHandler({ liveQueryManager: manager });
    try {
      const res = await handler(
        new Request(`http://localhost/v1/query?sql=${encodeURIComponent(sql)}&format=rows`)
      );
      const body = await res.text();
      assert.equal(res.status, 200, body);
      return body;
    } finally {
      manager.close();
    }
  }

  it("an unqualified name means the merged column, also when USING spells it in another case", async () => {
    assert.match(await rowsOf(`SELECT id, x, y FROM ja JOIN jb USING (id)`), /100/);
    assert.match(await rowsOf(`SELECT id, x, y FROM ja JOIN jb USING ("ID")`), /100/);
  });

  it("the merged column stays the only unqualified one through a later join", async () => {
    const body = await rowsOf(`SELECT id, z FROM ja JOIN jb USING (id) JOIN jc ON jc.cid = id`);
    assert.match(body, /7/);
  });
});

describe("plain shape creation (#173)", () => {
  const def = { schema: "public", table: "items", replica: "default" } as const;

  it("shares one catalog read per creation, but refreshes after waiting for a slot", async () => {
    let relation = tableRel(def.table, 9001);
    const reads: number[] = [];
    const snapshots: number[] = [];
    let release!: () => void;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new LiveQueryManager({
      store,
      maxConcurrentSnapshots: 1,
      snapshotProvider: {
        async getRelationInfo() {
          reads.push(relation.oid);
          return relation;
        },
        async queryTableSnapshot() { throw new Error("expected streaming snapshot"); },
        async queryTableSnapshotStream(_def, onBatch, _size, known) {
          assert.ok(known);
          snapshots.push(known.oid);
          if (snapshots.length === 1) await gate;
          const meta = { relation: known, lsn: 1n };
          await onBatch([{ id: "1", tenant: "1" }, { id: "2", tenant: "2" }], meta);
          return meta;
        },
      },
    });
    try {
      const first = manager.getOrCreateShape(def);
      await until(() => snapshots.length === 1, "first snapshot");
      assert.deepEqual(reads, [9001]);
      const waiting = manager.getOrCreateShape({ ...def, where: "tenant = 1" });
      await until(() => reads.length === 2, "queued shape validation");
      relation = tableRel(def.table, 9002);
      release();
      await first;
      const { instance } = await waiting;
      assert.deepEqual(snapshots, [9001, 9002]);
      assert.deepEqual(reads, [9001, 9001, 9002]);
      assert.deepEqual(instance.getCurrentOrderedRows(), [{ id: "1", tenant: "1" }]);

      const other = await manager.getOrCreateShape({ ...def, where: "tenant = 2" });
      assert.deepEqual(reads, [9001, 9001, 9002, 9002]);
      assert.equal(other.instance.getExecutionMode(), "stateless");
      assert.equal(manager.hibernateQuery(other.instance.handle), true);
      await manager.wakeIfHibernated(other.instance);
      assert.deepEqual(other.instance.getCurrentOrderedRows(), [{ id: "2", tenant: "2" }]);
      assert.deepEqual(snapshots, [9001, 9002, 9002]);
    } finally {
      release();
      manager.close();
      store.close();
    }
  });

  it("discards validation metadata if a reset crosses the catalog read", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    let reads = 0;
    const manager = new LiveQueryManager({
      store,
      snapshotProvider: {
        async getRelationInfo() {
          if (++reads === 1) manager.resetAllShapes();
          return tableRel(def.table, 9100 + reads);
        },
        async queryTableSnapshot() { throw new Error("expected streaming snapshot"); },
        async queryTableSnapshotStream(_def, _onBatch, _size, known) {
          assert.ok(known);
          return { relation: known, lsn: 1n };
        },
      },
    });
    try {
      const { instance } = await manager.getOrCreateShape(def);
      assert.equal(instance.getPrimaryRelation()?.oid, 9102);
      assert.equal(reads, 2);
    } finally {
      manager.close();
      store.close();
    }
  });
});
