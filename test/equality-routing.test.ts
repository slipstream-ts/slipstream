import assert from "node:assert/strict";
import test from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import { compileWhereClause } from "../src/where/evaluator.ts";
import type { RelationInfo, RowData, SnapshotProvider, WalChange } from "../src/types.ts";

const column = (name: string, typeName: string, typeOid: number, isKey = false) => ({
  name, typeName, typeOid, typeMod: -1, isKey, ...(isKey ? { pkIndex: 0 } : {}),
});
const items: RelationInfo = {
  oid: 1, schema: "public", table: "items", replicaIdentity: "f",
  columns: [
    column("id", "int4", 23, true), column("org", "uuid", 2950),
    column("tag", "text", 25), column("at", "timestamptz", 1184),
  ],
};
const A = "aaaaaaaa-0000-4000-8000-000000000001";
const B = "aaaaaaaa-0000-4000-8000-000000000002";
const AT = "2026-01-01 00:00:00+00";

const provider: SnapshotProvider = {
  async queryTableSnapshot() { return { relation: items, lsn: 1n, rows: [] }; },
  async getRelationInfo() { return items; },
  async canonicalizeValues(requests) {
    return requests.map(r => ({ ok: true as const, text: r.type === "uuid" ? r.value.toLowerCase() : AT }));
  },
};

function unpartitioned(manager: ShapeManager): number {
  const routers = (manager.liveQueryManager as unknown as {
    tableRouters: Map<string, { unpartitioned: Set<unknown> }>;
  }).tableRouters;
  return routers.get("public.items")!.unpartitioned.size;
}

let lsn = 10n;
const commit = (changes: WalChange[]) => ({ xid: Number(++lsn), lsn, commitTimestampUs: lsn, changes });
const row = (id: number, org: string, tag: string): RowData => ({ id: String(id), org, tag, at: AT });

test("filters with a fixed set of values route by value, before and after a restart", async () => {
  const store = new SqliteShapeLogStore(":memory:");
  let manager = new ShapeManager({ store, snapshotProvider: provider });
  const shape = (where: string, params?: Record<string, string>) => manager.getOrCreateShape({
    schema: "public", table: "items", replica: "default", where, ...(params ? { params } : {}),
  });
  const upper = await shape(`org = '${A.toUpperCase()}'`);
  const dated = await shape("tag = 'x' AND at >= '2026-1-1'");
  const list = await shape("tag IN ('x', 't')");
  const any = await shape("tag = ANY($1)", { 1: "{t,y}" });
  assert.equal(unpartitioned(manager), 0);

  manager.applyTransaction(commit([
    { kind: "insert", relation: items, newRow: row(1, A, "x") },
    { kind: "insert", relation: items, newRow: row(2, B, "t") },
    { kind: "insert", relation: items, newRow: row(3, B, "true") },
  ]));
  const ids = (handle: string) =>
    [...store.getAllRowStates(handle).values()].map(r => r.id).sort().join();
  const handles = [upper, dated, list, any].map(s => s.handle);
  assert.deepEqual(handles.map(ids), ["1", "1", "1,2", "2"]);

  // Moves within one shape's list, in a commit with other changes: one log entry, not two.
  manager.applyTransaction(commit([
    {
      kind: "update", relation: items, keyRow: null, unchangedToastColumns: new Set(),
      oldRow: row(1, A, "x"), newRow: row(1, A, "t"),
    },
    { kind: "insert", relation: items, newRow: row(4, B, "none") },
  ]));
  assert.deepEqual(handles.map(ids), ["1", "", "1,2", "1,2"]);
  assert.equal(store.getEntryCount(handles[2]!), 2 + 1);

  manager = new ShapeManager({ store, snapshotProvider: provider });
  assert.equal(unpartitioned(manager), 0, "restored shapes keep their routes");
  manager.applyTransaction(commit([
    { kind: "delete", relation: items, keyRow: null, oldRow: row(1, A, "t") },
  ]));
  assert.deepEqual(handles.map(ids), ["", "", "2", "2"]);
  manager.close();
});

test("a filter that can match other values has no route", () => {
  const routes = (where: string) => Object.fromEntries(compileWhereClause(where).extractStaticRoutes(items));
  assert.deepEqual(routes("tag = 'a' OR id = 1"), {});
  assert.deepEqual(routes("NOT (tag = 'a')"), {});
  assert.deepEqual(routes("tag NOT IN ('a')"), {});
  assert.deepEqual(routes("id = 1.5"), {});
  assert.deepEqual(routes("tag = 'a' OR tag IN ('b', NULL)"), { tag: ["a", "b"] });
  assert.deepEqual(routes("tag = 't' AND (id = 1 OR id = 2)"), { tag: ["t"], id: ["1", "2"] });
});

test("a write for another value leaves a sleeping shape ready to wake without Postgres", async () => {
  const store = new SqliteShapeLogStore(":memory:");
  let snapshots = 0;
  const manager = new ShapeManager({
    store,
    snapshotProvider: {
      ...provider,
      queryTableSnapshot(def) { snapshots++; return provider.queryTableSnapshot(def); },
    },
  });
  const def = (tag: string) => ({
    schema: "public", table: "items", replica: "default" as const, where: `tag = '${tag}'`,
  });
  const a = await manager.getOrCreateShape(def("a"));
  const b = await manager.getOrCreateShape(def("b"));
  assert.equal(manager.liveQueryManager.hibernateQuery(a.handle), true);
  assert.equal(manager.liveQueryManager.hibernateQuery(b.handle), true);
  snapshots = 0;
  manager.applyTransaction(commit([{ kind: "insert", relation: items, newRow: row(1, A, "a") }]));

  await manager.getOrCreateShape(def("b"));
  assert.equal(snapshots, 0);
  await manager.getOrCreateShape(def("a"));
  assert.equal(snapshots, 1, "the shape that missed a row reads it again");
  manager.applyTransaction(commit([{ kind: "insert", relation: items, newRow: row(2, A, "b") }]));
  assert.equal(store.getAllRowStates(b.handle).size, 1);
  manager.close();
});
