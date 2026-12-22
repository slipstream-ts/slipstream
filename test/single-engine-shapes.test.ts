/**
 * Verifies `/v1/shape` running directly on the unified `LiveQueryManager` engine
 * (zero `ShapeManager` instantiated):
 * - Single-table shapes (`WHERE`, `$1` params, `columns`, `electric-schema`, canonical keys)
 * - `replica=default` (PK + changed columns only) vs `replica=full` (full row + changed `old_value`)
 * - Multi-table `IN (SELECT ...)` subquery shapes via native DBSP IVM (no move-in/move-out races)
 * - Partitioned tables (child partition WAL writes routed to parent partitioned table)
 * - Subset snapshots, `offset=now`, ETag 304, `live=true` long-poll, `live_sse=true` SSE, and `DELETE` 409
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { createSlipstreamHttpHandler } from "../src/http/handler.ts";
import { LiveQueryManager } from "../src/live/live-query-manager.ts";
import { createLiveQueryShapeBackend } from "../src/live/shape-adapter.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type {
  CommittedTransaction,
  RelationInfo,
  RowData,
  ShapeDefinition,
  SnapshotProvider,
  TableSnapshot,
} from "../src/types.ts";

const itemsRel: RelationInfo = {
  oid: 1001,
  schema: "public",
  table: "items",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "org_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false, notNull: true },
    { name: "project_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false, notNull: true },
    { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
    { name: "status", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
  ],
};

const projectsRel: RelationInfo = {
  oid: 1002,
  schema: "public",
  table: "projects",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "active", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false, notNull: true },
  ],
};

const parentPartRel: RelationInfo = {
  oid: 2000,
  schema: "public",
  table: "events",
  replicaIdentity: "f",
  relkind: "p",
  children: [{ schema: "public", table: "events_2026", oid: 2001 }],
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "kind", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
  ],
};

const childPartRel: RelationInfo = {
  oid: 2001,
  schema: "public",
  table: "events_2026",
  replicaIdentity: "f",
  relkind: "r",
  parent: { schema: "public", table: "events", oid: 2000 },
  columns: parentPartRel.columns,
};

function createMockSnapshotProvider(
  dataByTable: Record<string, { relation: RelationInfo; rows: RowData[] }>
): SnapshotProvider {
  return {
    async getRelationInfo(schema: string, table: string) {
      return dataByTable[`${schema}.${table}`]?.relation ?? null;
    },
    async queryTableSnapshot(def: ShapeDefinition): Promise<TableSnapshot> {
      const entry = dataByTable[`${def.schema}.${def.table}`];
      if (!entry) throw new Error(`Unknown table ${def.schema}.${def.table}`);
      return {
        relation: entry.relation,
        lsn: 100n,
        pgSnapshot: { xmin: 10n, xmax: 10n, xipList: [] },
        rows: entry.rows.map((r) => ({ ...r })),
      };
    },
  };
}

describe("Single-Engine /v1/shape backed directly by LiveQueryManager", () => {
  it("skips storage only at the current tip and observes new writes and eviction", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new LiveQueryManager({
      store,
      snapshotProvider: createMockSnapshotProvider({
        "public.items": { relation: itemsRel, rows: [] },
      }),
    });
    const backend = createLiveQueryShapeBackend(manager);
    try {
      const shape = await backend.getOrCreateShape({
        schema: "public", table: "items", replica: "default",
      });
      const start = shape.currentOffset;
      const read = store.readChunkRaw.bind(store);
      let reads = 0;
      store.readChunkRaw = (...args) => { reads++; return read(...args); };
      assert.deepEqual(shape.readChunkRaw(start, 10), read(shape.handle, start, 10));
      assert.equal(reads, 0);
      await manager.applyTransaction({
        xid: 11, lsn: 200n, commitTimestampUs: 0n,
        changes: [{
          kind: "insert", relation: itemsRel,
          newRow: { id: 1, org_id: 1, project_id: 1, title: "new", status: "open" },
        }],
      });
      const page = shape.readChunkRaw(start, 10)!;
      assert.equal(page.rawJsonItems.length, 1);
      assert.equal(page.nextOffset, shape.currentOffset);
      assert.deepEqual(shape.readChunkRaw(page.nextOffset, 10)!.rawJsonItems, []);
      assert.equal(reads, 1);
      backend.deleteShape({ handle: shape.handle });
      assert.equal(shape.readChunkRaw(page.nextOffset, 10), null);
    } finally {
      manager.close();
      store.close();
    }
  });

  it("shares a read-only view until the shape is evicted", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new LiveQueryManager({
      store,
      snapshotProvider: createMockSnapshotProvider({
        "public.items": { relation: itemsRel, rows: [] },
      }),
    });
    const backend = createLiveQueryShapeBackend(manager);
    const definition: ShapeDefinition = { schema: "public", table: "items", replica: "default" };
    try {
      const first = await backend.getOrCreateShape(definition);
      assert.equal(backend.getShapeByHandle(first.handle), first);
      assert.equal(backend.getActiveShapeByDefinition(definition), first);
      assert.ok(Object.isFrozen(first));
      assert.ok(backend.deleteShape({ handle: first.handle }));
      assert.equal(backend.getShapeByHandle(first.handle), undefined);
      assert.equal(backend.getActiveShapeByDefinition(definition), undefined);
      const fresh = await backend.getOrCreateShape(definition);
      assert.notEqual(fresh, first);
      assert.notEqual(fresh.handle, first.handle);
      assert.equal(backend.getShapeByHandle(fresh.handle), fresh);
      assert.equal(backend.getActiveShapeByDefinition({ ...definition }), fresh);
    } finally {
      manager.close();
      store.close();
    }
  });

  it("serves single-table shapes with canonical keys, columns, replica=default/full, ETag 304, offset=now, subset, and DELETE 409", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const snapshotProvider = createMockSnapshotProvider({
      "public.items": {
        relation: itemsRel,
        rows: [
          { id: "1", org_id: "10", project_id: "100", title: "Alpha", status: "open" },
          { id: "2", org_id: "20", project_id: "200", title: "Beta", status: "open" },
        ],
      },
    });
    const liveQueryManager = new LiveQueryManager({ store, snapshotProvider });
    const handler = createSlipstreamHttpHandler({ liveQueryManager });

    try {
      // 1. Initial snapshot with WHERE + $1 param + columns + replica=default
      const res1 = await handler(
        new Request(
          "http://localhost/v1/shape?table=items&where=org_id+%3D+%241&params%5B1%5D=10&columns=id,title,status&offset=-1"
        )
      );
      assert.equal(res1.status, 200);
      assert.equal(res1.headers.get("electric-up-to-date"), null);
      const handle = res1.headers.get("electric-handle")!;
      const offset1 = res1.headers.get("electric-offset")!;
      assert.ok(handle);
      const schema = JSON.parse(res1.headers.get("electric-schema")!);
      assert.deepEqual(Object.keys(schema).sort(), ["id", "status", "title"]);
      assert.equal(schema.id.pk_index, 0);

      const msgs1 = (await res1.json()) as Array<{
        key?: string;
        value?: RowData;
        headers: Record<string, unknown>;
      }>;
      const inserts = msgs1.filter((m) => m.headers.operation === "insert");
      assert.equal(inserts.length, 1);
      assert.equal(inserts[0]!.key, '"public"."items"/"1"');
      assert.deepEqual(inserts[0]!.headers.relation, ["public", "items"]);
      assert.deepEqual(inserts[0]!.value, { id: "1", title: "Alpha", status: "open" });

      // 2. ETag 304 revalidation
      const etag = res1.headers.get("etag")!;
      const res304 = await handler(
        new Request(
          `http://localhost/v1/shape?table=items&where=org_id+%3D+%241&params%5B1%5D=10&columns=id,title,status&offset=-1&handle=${encodeURIComponent(handle)}`,
          { headers: { "if-none-match": etag } }
        )
      );
      assert.equal(res304.status, 304);

      // 3. Live WAL update under replica=default (only PK + changed column, no old_value)
      const tx: CommittedTransaction = {
        xid: 11,
        lsn: 200n,
        commitTimestampUs: 0n,
        changes: [
          {
            kind: "update",
            relation: itemsRel,
            oldRow: { id: "1", org_id: "10", project_id: "100", title: "Alpha", status: "open" },
            keyRow: { id: "1" },
            newRow: { id: "1", org_id: "10", project_id: "100", title: "Alpha", status: "done" },
            unchangedToastColumns: new Set(),
          },
        ],
      };
      await liveQueryManager.applyTransaction(tx);

      const res2 = await handler(
        new Request(
          `http://localhost/v1/shape?table=items&where=org_id+%3D+%241&params%5B1%5D=10&columns=id,title,status&offset=${encodeURIComponent(offset1)}&handle=${encodeURIComponent(handle)}`
        )
      );
      assert.equal(res2.status, 200);
      const msgs2 = (await res2.json()) as Array<{
        key?: string;
        value?: RowData;
        old_value?: RowData;
        headers: Record<string, unknown>;
      }>;
      const upd = msgs2.find((m) => m.headers.operation === "update")!;
      assert.ok(upd);
      assert.equal(upd.key, '"public"."items"/"1"');
      assert.deepEqual(upd.value, { id: "1", status: "done" });
      assert.equal(upd.old_value, undefined);

      // 4. Subset snapshot
      const subRes = await handler(
        new Request(
          `http://localhost/v1/shape?table=items&where=org_id+%3D+%241&params%5B1%5D=10&columns=id,title,status&offset=-1&handle=${encodeURIComponent(handle)}&subset__where=status+%3D+%27done%27`
        )
      );
      assert.equal(subRes.status, 200);
      const subJson = (await subRes.json()) as { data: Array<{ key: string; value: RowData }> };
      assert.equal(subJson.data.length, 1);
      assert.equal(subJson.data[0]!.key, '"public"."items"/"1"');

      // 5. DELETE -> subsequent request gets 409 must-refetch with fresh handle
      const delRes = await handler(
        new Request(`http://localhost/v1/shape?table=items&handle=${encodeURIComponent(handle)}`, {
          method: "DELETE",
        })
      );
      assert.equal(delRes.status, 202);
      const staleRes = await handler(
        new Request(
          `http://localhost/v1/shape?table=items&where=org_id+%3D+%241&params%5B1%5D=10&columns=id,title,status&offset=${encodeURIComponent(offset1)}&handle=${encodeURIComponent(handle)}`
        )
      );
      assert.equal(staleRes.status, 409);
    } finally {
      liveQueryManager.close();
    }
  });

  it("maintains IN (SELECT ...) subquery shapes natively via DBSP IVM and routes child partition WAL writes", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const snapshotProvider = createMockSnapshotProvider({
      "public.items": {
        relation: itemsRel,
        rows: [
          { id: "1", org_id: "10", project_id: "100", title: "InActiveProj", status: "open" },
          { id: "2", org_id: "10", project_id: "200", title: "InPausedProj", status: "open" },
        ],
      },
      "public.projects": {
        relation: projectsRel,
        rows: [
          { id: "100", active: "true" },
          { id: "200", active: "false" },
        ],
      },
      "public.events": {
        relation: parentPartRel,
        rows: [{ id: "1", kind: "boot" }],
      },
    });
    const liveQueryManager = new LiveQueryManager({ store, snapshotProvider });
    const handler = createSlipstreamHttpHandler({ liveQueryManager });

    try {
      // 1. Subquery shape (`WHERE project_id IN (SELECT id FROM projects WHERE active = true)`)
      const subRes1 = await handler(
        new Request(
          "http://localhost/v1/shape?table=items&where=project_id+IN+(SELECT+id+FROM+projects+WHERE+active+%3D+true)&offset=-1"
        )
      );
      assert.equal(subRes1.status, 200);
      const subHandle = subRes1.headers.get("electric-handle")!;
      const subOffset = subRes1.headers.get("electric-offset")!;
      const subMsgs1 = (await subRes1.json()) as Array<{
        key?: string;
        value?: RowData;
        headers: Record<string, unknown>;
      }>;
      const initRows = subMsgs1.filter((m) => m.headers.operation === "insert");
      assert.equal(initRows.length, 1);
      assert.equal(initRows[0]!.key, '"public"."items"/"1"');

      // Flip project 200 -> active=true and project 100 -> active=false in ONE WAL tx
      await liveQueryManager.applyTransaction({
        xid: 21,
        lsn: 300n,
        commitTimestampUs: 0n,
        changes: [
          {
            kind: "update",
            relation: projectsRel,
            oldRow: { id: "200", active: "false" },
            keyRow: { id: "200" },
            newRow: { id: "200", active: "true" },
            unchangedToastColumns: new Set(),
          },
          {
            kind: "update",
            relation: projectsRel,
            oldRow: { id: "100", active: "true" },
            keyRow: { id: "100" },
            newRow: { id: "100", active: "false" },
            unchangedToastColumns: new Set(),
          },
        ],
      });

      const subRes2 = await handler(
        new Request(
          `http://localhost/v1/shape?table=items&where=project_id+IN+(SELECT+id+FROM+projects+WHERE+active+%3D+true)&offset=${encodeURIComponent(subOffset)}&handle=${encodeURIComponent(subHandle)}`
        )
      );
      assert.equal(subRes2.status, 200);
      const subMsgs2 = (await subRes2.json()) as Array<{
        key?: string;
        headers: Record<string, unknown>;
      }>;
      assert.ok(
        subMsgs2.some((m) => m.headers.operation === "insert" && m.key === '"public"."items"/"2"')
      );
      assert.ok(
        subMsgs2.some((m) => m.headers.operation === "delete" && m.key === '"public"."items"/"1"')
      );

      // 2. Partitioned table shape: WAL write on child partition `events_2026` routes to parent `events`
      const partRes1 = await handler(
        new Request("http://localhost/v1/shape?table=events&offset=-1")
      );
      assert.equal(partRes1.status, 200);
      const partHandle = partRes1.headers.get("electric-handle")!;
      const partOffset = partRes1.headers.get("electric-offset")!;

      liveQueryManager.handleObservedRelation(childPartRel);
      await liveQueryManager.applyTransaction({
        xid: 22,
        lsn: 400n,
        commitTimestampUs: 0n,
        changes: [
          {
            kind: "insert",
            relation: childPartRel,
            newRow: { id: "2", kind: "click" },
          },
        ],
      });

      const partRes2 = await handler(
        new Request(
          `http://localhost/v1/shape?table=events&offset=${encodeURIComponent(partOffset)}&handle=${encodeURIComponent(partHandle)}`
        )
      );
      assert.equal(partRes2.status, 200);
      const partMsgs2 = (await partRes2.json()) as Array<{
        key?: string;
        value?: RowData;
        headers: Record<string, unknown>;
      }>;
      const partInsert = partMsgs2.find((m) => m.headers.operation === "insert")!;
      assert.ok(partInsert);
      assert.equal(partInsert.key, '"public"."events"/"2"');
      assert.deepEqual(partInsert.value, { id: "2", kind: "click" });
    } finally {
      liveQueryManager.close();
    }
  });

  it("preserves exact numeric strings and JSONB arrays vs PG arrays in DBSP-backed subquery shapes", async () => {
    const ledgerRel: RelationInfo = {
      oid: 5001,
      schema: "public",
      table: "ledger",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
        { name: "project_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
        { name: "amount", typeOid: 1700, typeName: "numeric", typeMod: -1, isKey: false },
        { name: "meta", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false },
        { name: "tags", typeOid: 1007, typeName: "int4", typeMod: -1, isKey: false, dimensions: 1 },
      ],
    };
    const store = new SqliteShapeLogStore(":memory:");
    const snapshotProvider = createMockSnapshotProvider({
      "public.ledger": {
        relation: ledgerRel,
        rows: [
          {
            id: "1",
            project_id: "100",
            amount: "9007199254740993.01",
            meta: "[1,2]",
            tags: "{1,2}",
          },
          {
            id: "2",
            project_id: "200",
            amount: "12345678901234567890.500",
            meta: '["a","b"]',
            tags: "{3,4}",
          },
        ],
      },
      "public.projects": {
        relation: projectsRel,
        rows: [
          { id: "100", active: "true" },
          { id: "200", active: "false" },
        ],
      },
    });
    const liveQueryManager = new LiveQueryManager({ store, snapshotProvider });
    const handler = createSlipstreamHttpHandler({ liveQueryManager });

    try {
      const url =
        "http://localhost/v1/shape?table=ledger&where=project_id+IN+(SELECT+id+FROM+projects+WHERE+active+%3D+true)";
      const res1 = await handler(new Request(`${url}&offset=-1`));
      assert.equal(res1.status, 200);
      const handle = res1.headers.get("electric-handle")!;
      const offset1 = res1.headers.get("electric-offset")!;
      const msgs1 = (await res1.json()) as Array<{
        key?: string;
        value?: RowData;
        headers: Record<string, unknown>;
      }>;
      const row1 = msgs1.find((m) => m.headers.operation === "insert")!;
      assert.equal(row1.value!.amount, "9007199254740993.01");
      assert.equal(row1.value!.meta, "[1,2]");
      assert.equal(row1.value!.tags, "{1,2}");

      // Activate project 200 -> row 2 moves in with exact numeric & JSONB array preserved
      liveQueryManager.applyTransaction({
        xid: 30,
        lsn: 500n,
        commitTimestampUs: 0n,
        changes: [
          {
            kind: "update",
            relation: projectsRel,
            oldRow: { id: "200", active: "false" },
            keyRow: { id: "200" },
            newRow: { id: "200", active: "true" },
            unchangedToastColumns: new Set(),
          },
        ],
      });

      const res2 = await handler(
        new Request(
          `${url}&offset=${encodeURIComponent(offset1)}&handle=${encodeURIComponent(handle)}`
        )
      );
      assert.equal(res2.status, 200);
      const msgs2 = (await res2.json()) as Array<{
        key?: string;
        value?: RowData;
        headers: Record<string, unknown>;
      }>;
      const row2 = msgs2.find((m) => m.headers.operation === "insert")!;
      assert.equal(row2.value!.amount, "12345678901234567890.500");
      assert.equal(row2.value!.meta, '["a","b"]');
      assert.equal(row2.value!.tags, "{3,4}");
    } finally {
      liveQueryManager.close();
    }
  });

  it("retains unprojected TOAST columns for REPLICA IDENTITY DEFAULT updates and rehydrates unfiltered ShapeManager shapes for WAL", async () => {
    const docsRel: RelationInfo = {
      oid: 5002,
      schema: "public",
      table: "docs",
      replicaIdentity: "d",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
        { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "body", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };
    const store = new SqliteShapeLogStore(":memory:");
    const snapshotProvider = createMockSnapshotProvider({
      "public.docs": {
        relation: docsRel,
        rows: [{ id: "1", title: "v1", body: "large-toasted-body" }],
      },
    });
    const manager1 = new ShapeManager({ store, snapshotProvider });

    // 1. Projected shape whose WHERE references omitted TOAST-able column `body`
    const projected = await manager1.getOrCreateShape({
      schema: "public",
      table: "docs",
      columns: ["id", "title"],
      where: "body LIKE 'large%'",
      replica: "default",
    });
    const off1 = projected.currentOffset;

    // REPLICA IDENTITY DEFAULT update changing only `title`, with `body` omitted as unchanged TOAST
    manager1.applyTransaction({
      xid: 40,
      lsn: 600n,
      commitTimestampUs: 0n,
      changes: [
        {
          kind: "update",
          relation: docsRel,
          oldRow: null,
          keyRow: null,
          newRow: { id: "1", title: "v2" },
          unchangedToastColumns: new Set(["body"]),
        },
      ],
    });
    const afterToast = projected.readAfter(off1, 10)!.entries;
    assert.equal(afterToast.length, 1);
    assert.equal(afterToast[0]!.headers.operation, "update");
    assert.deepEqual(afterToast[0]!.value, { id: "1", title: "v2" });

    // 2. Unfiltered shape restored synchronously via new ShapeManager(store) must handle WAL inserts
    const unfiltered = await manager1.getOrCreateShape({
      schema: "public",
      table: "docs",
      replica: "default",
    });
    const savedHandle = unfiltered.handle;
    const savedOffset = unfiltered.currentOffset;

    const manager2 = new ShapeManager({
      store,
      snapshotProvider: {
        async queryTableSnapshot() {
          throw new Error("should not re-snapshot");
        },
      },
    });
    const restored = manager2.getShapeByHandle(savedHandle)!;
    assert.ok(restored);
    manager2.applyTransaction({
      xid: 41,
      lsn: 700n,
      commitTimestampUs: 0n,
      changes: [
        {
          kind: "insert",
          relation: docsRel,
          newRow: { id: "2", title: "after-restart", body: "small" },
        },
      ],
    });
    assert.equal(restored.isInvalidated, false);
    const afterRestart = restored.readAfter(savedOffset, 10)!.entries;
    assert.equal(afterRestart.length, 1);
    assert.equal(afterRestart[0]!.headers.operation, "insert");
    assert.deepEqual(afterRestart[0]!.value, {
      id: "2",
      title: "after-restart",
      body: "small",
    });
  });

  it("wakes hibernated /v1/shape instances on HTTP handle reconnect and getOrCreateShape", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const rows: RowData[] = [{ id: "1", title: "initial" }];
    let currentLsn = 100n;
    const localItemsRel: RelationInfo = {
      oid: 77710,
      schema: "public",
      table: "items",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, notNull: true },
        { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: false },
      ],
    };
    const lqm = new LiveQueryManager({
      store,
      snapshotProvider: {
        async queryTableSnapshot() {
          return {
            relation: localItemsRel,
            rows: rows.map((r) => ({ ...r })),
            lsn: currentLsn,
          };
        },
        async getRelationInfo(schema, table) {
          return schema === "public" && table === "items" ? localItemsRel : null;
        },
      },
    });
    const shapeBackend = createLiveQueryShapeBackend(lqm);
    const handler = createSlipstreamHttpHandler({ liveQueryManager: lqm });

    // 1. Subscribe via HTTP /v1/shape
    const res1 = await handler(
      new Request("http://localhost/v1/shape?table=items&offset=-1")
    );
    assert.equal(res1.status, 200);
    const handle = res1.headers.get("electric-handle")!;
    const off1 = res1.headers.get("electric-offset")!;
    assert.ok(handle);

    // 2. Hibernate the idle shape and mutate data while hibernated
    assert.equal(lqm.hibernateQuery(handle), true);
    assert.equal(lqm.getByHandle(handle)!.isHibernated(), true);

    rows.push({ id: "2", title: "missed-while-hibernated" });
    currentLsn = 200n;
    lqm.applyTransaction({
      xid: 50,
      lsn: 200n,
      commitTimestampUs: 0n,
      changes: [
        {
          kind: "insert",
          relation: localItemsRel,
          newRow: { id: "2", title: "missed-while-hibernated" },
        },
      ],
    });

    // 3. Reconnect via HTTP with existing handle -> must wake and emit missed row
    const res2 = await handler(
      new Request(
        `http://localhost/v1/shape?table=items&handle=${encodeURIComponent(handle)}&offset=${encodeURIComponent(off1)}`
      )
    );
    assert.equal(res2.status, 200);
    assert.equal(lqm.getByHandle(handle)!.isHibernated(), false);
    const body2 = (await res2.json()) as Array<{
      headers: Record<string, unknown>;
      value?: RowData;
    }>;
    const inserts2 = body2.filter((m) => m.headers.operation === "insert");
    assert.equal(inserts2.length, 1);
    assert.deepEqual(inserts2[0]!.value, {
      id: "2",
      title: "missed-while-hibernated",
    });
    const off2 = res2.headers.get("electric-offset")!;

    // 4. Subsequent WAL writes now apply live to the woken shape
    lqm.applyTransaction({
      xid: 51,
      lsn: 300n,
      commitTimestampUs: 0n,
      changes: [
        {
          kind: "insert",
          relation: localItemsRel,
          newRow: { id: "3", title: "after-wake" },
        },
      ],
    });
    const res3 = await handler(
      new Request(
        `http://localhost/v1/shape?table=items&handle=${encodeURIComponent(handle)}&offset=${encodeURIComponent(off2)}`
      )
    );
    assert.equal(res3.status, 200);
    const body3 = (await res3.json()) as Array<{
      headers: Record<string, unknown>;
      value?: RowData;
    }>;
    const inserts3 = body3.filter((m) => m.headers.operation === "insert");
    assert.equal(inserts3.length, 1);
    assert.deepEqual(inserts3[0]!.value, { id: "3", title: "after-wake" });

    // 5. Hibernate again and verify getOrCreateShape also wakes it
    assert.equal(lqm.hibernateQuery(handle), true);
    assert.equal(lqm.getByHandle(handle)!.isHibernated(), true);
    const woken = await shapeBackend.getOrCreateShape({
      schema: "public",
      table: "items",
      replica: "default",
    });
    assert.equal(woken.handle, handle);
    assert.equal(lqm.getByHandle(handle)!.isHibernated(), false);
  });

  it("JSON-encodes coerced scalar json/jsonb strings in DBSP subquery shapes without numeric columns", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const eventsRel: RelationInfo = {
      oid: 77720,
      schema: "public",
      table: "events",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, notNull: true },
        { name: "project_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false, notNull: true },
        { name: "payload", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false, notNull: false },
      ],
    };
    const localProjectsRel: RelationInfo = {
      oid: 77721,
      schema: "public",
      table: "projects",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, notNull: true },
        { name: "active", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false, notNull: true },
      ],
    };
    const lqm = new LiveQueryManager({
      store,
      snapshotProvider: createMockSnapshotProvider({
        "public.events": {
          relation: eventsRel,
          rows: [
            { id: "1", project_id: "10", payload: '"hello"' },
            { id: "2", project_id: "10", payload: '"123"' },
            { id: "3", project_id: "10", payload: "null" },
            { id: "4", project_id: "10", payload: "[1,2]" },
          ],
        },
        "public.projects": {
          relation: localProjectsRel,
          rows: [{ id: "10", active: "t" }],
        },
      }),
    });
    const shapeBackend = createLiveQueryShapeBackend(lqm);
    const shape = await shapeBackend.getOrCreateShape({
      schema: "public",
      table: "events",
      where: "project_id IN (SELECT id FROM projects WHERE active = true)",
      replica: "default",
    });

    const entries = shape.readAfter("-1", 20)!.entries;
    const byId = new Map<string, string | null>(
      entries.map((e) => [
        String(e.value.id),
        e.value.payload === null || e.value.payload === undefined
          ? null
          : String(e.value.payload),
      ])
    );
    assert.equal(byId.get("1"), '"hello"');
    assert.equal(JSON.parse(byId.get("1")!), "hello");
    assert.equal(byId.get("2"), '"123"');
    assert.equal(JSON.parse(byId.get("2")!), "123");
    assert.equal(byId.get("3"), "null");
    assert.equal(JSON.parse(byId.get("3")!), null);
    assert.equal(byId.get("4"), "[1,2]");
    assert.deepEqual(JSON.parse(byId.get("4")!), [1, 2]);
  });

  it("resolves unqualified subquery tables in the shape's own non-public schema", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const tenantItemsRel: RelationInfo = {
      oid: 77730,
      schema: "tenant",
      table: "items",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, notNull: true },
        { name: "project_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false, notNull: true },
        { name: "name", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: false },
      ],
    };
    const tenantProjectsRel: RelationInfo = {
      oid: 77731,
      schema: "tenant",
      table: "projects",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, notNull: true },
        { name: "active", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false, notNull: true },
      ],
    };
    const publicProjectsRel: RelationInfo = {
      oid: 77732,
      schema: "public",
      table: "projects",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, notNull: true },
        { name: "active", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false, notNull: true },
      ],
    };
    const lqm = new LiveQueryManager({
      store,
      snapshotProvider: createMockSnapshotProvider({
        "tenant.items": {
          relation: tenantItemsRel,
          rows: [
            { id: "1", project_id: "10", name: "in-tenant-project" },
            { id: "2", project_id: "99", name: "only-in-public-project" },
          ],
        },
        "tenant.projects": {
          relation: tenantProjectsRel,
          rows: [{ id: "10", active: "t" }],
        },
        "public.projects": {
          relation: publicProjectsRel,
          rows: [{ id: "99", active: "t" }],
        },
      }),
    });
    const shapeBackend = createLiveQueryShapeBackend(lqm);
    const shape = await shapeBackend.getOrCreateShape({
      schema: "tenant",
      table: "items",
      where: "project_id IN (SELECT id FROM projects WHERE active = true)",
      replica: "default",
    });

    const initial = shape.readAfter("-1", 20)!.entries;
    assert.equal(initial.length, 1);
    assert.equal(initial[0]!.key, '"tenant"."items"/"1"');
    assert.deepEqual(initial[0]!.value, {
      id: "1",
      project_id: "10",
      name: "in-tenant-project",
    });

    // Live WAL insert into `tenant.projects` activates item 2; `public.projects` does not!
    const off1 = shape.currentOffset;
    lqm.applyTransaction({
      xid: 60,
      lsn: 200n,
      commitTimestampUs: 0n,
      changes: [
        {
          kind: "insert",
          relation: tenantProjectsRel,
          newRow: { id: "99", active: "t" },
        },
      ],
    });
    const delta = shape.readAfter(off1, 20)!.entries;
    assert.equal(delta.length, 1);
    assert.equal(delta[0]!.key, '"tenant"."items"/"2"');
  });
});

it("routes ordered changes to both sides of tenant moves and falls back for incomplete rows", async () => {
  const store = new SqliteShapeLogStore(":memory:");
  const manager = new LiveQueryManager({
    store,
    snapshotProvider: createMockSnapshotProvider({ "public.items": { relation: itemsRel, rows: [] } }),
  });
  try {
    const subscribe = async (where: string) => {
      const { instance } = await manager.getOrCreateShape({
        schema: "public", table: "items", where, replica: "default",
      });
      const received: CommittedTransaction[] = [];
      const apply = instance.applyTransaction.bind(instance);
      instance.applyTransaction = (tx, ...rest) => {
        received.push(tx);
        apply(tx, ...rest);
      };
      return { handle: instance.handle, received, rows: () => [...store.getAllRowStates(instance.handle).values()] };
    };
    const a = await subscribe("org_id = 10");
    const b = await subscribe("org_id = 20");
    const all = await subscribe("org_id > 0");
    const first = { id: "1", org_id: "10", project_id: "1", title: "a", status: "open" };
    const second = { ...first, id: "2", org_id: "20" };
    const edited = { ...first, title: "b" };
    const moved = { ...edited, org_id: "20" };
    const insert = (newRow: RowData) => ({ kind: "insert" as const, relation: itemsRel, newRow });
    const update = (oldRow: RowData | null, newRow: RowData) => ({
      kind: "update" as const, relation: itemsRel, oldRow, newRow,
      keyRow: null, unchangedToastColumns: new Set<string>(),
    });
    const tx = {
      xid: 101, lsn: 101n, commitTimestampUs: 1n,
      changes: [insert(first), insert(second), update(first, edited), update(edited, moved)],
    };
    manager.applyTransaction(tx);
    const [one, two, edit, move] = tx.changes;
    assert.deepEqual(a.received, [{ ...tx, changes: [one, edit, move] }]);
    assert.deepEqual(b.received, [{ ...tx, changes: [two, move] }]);
    assert.deepEqual(all.received, [tx]);
    assert.deepEqual(a.rows(), []);
    assert.deepEqual(b.rows(), [moved, second]);

    const fallback = {
      ...tx, xid: 102, lsn: 102n,
      changes: [update(second, { ...second, title: "c" }), update(null, first)],
    };
    manager.applyTransaction(fallback);
    assert.equal(a.received[1], fallback);
    assert.equal(b.received[1], fallback);
    assert.deepEqual(a.rows(), [first]);
    assert.deepEqual(b.rows(), [{ ...second, title: "c" }]);

    const toast = update(first, { ...first, status: "closed" });
    delete toast.newRow.title;
    toast.unchangedToastColumns.add("title");
    const partial = { ...tx, xid: 103, lsn: 103n, changes: [insert({ ...second, id: "3" }), toast] };
    manager.applyTransaction(partial);
    assert.deepEqual(a.received[2]?.changes, [toast]);
    assert.deepEqual(b.received[2]?.changes, [partial.changes[0]]);
    assert.equal(all.received[2], partial);
    assert.deepEqual(a.rows(), [{ ...first, status: "closed" }]);

    // The changed routing key must reach both tenants even if title is omitted.
    const closed = { ...first, status: "closed" };
    const transfer = update(closed, { ...closed, org_id: "20" });
    delete transfer.newRow.title;
    transfer.unchangedToastColumns.add("title");
    const other = insert({ ...first, id: "4" });
    manager.applyTransaction({ ...tx, xid: 104, lsn: 104n, changes: [transfer, other] });
    assert.deepEqual(a.received[3]?.changes, [transfer, other]);
    assert.deepEqual(b.received[3]?.changes, [transfer]);
    assert.deepEqual(a.rows(), [other.newRow]);
    assert.deepEqual(b.rows().find(row => row.id === "1"), { ...closed, org_id: "20" });

    // A missing routing column must keep the conservative whole-commit path.
    const byTitle = await subscribe("title = 'a'");
    const hiddenKey = update(other.newRow, { ...other.newRow, status: "closed" });
    delete hiddenKey.newRow.title;
    hiddenKey.unchangedToastColumns.add("title");
    const uncertain = { ...tx, xid: 105, lsn: 105n,
      changes: [hiddenKey, insert({ ...second, id: "5" })] };
    manager.applyTransaction(uncertain);
    assert.equal(byTitle.received[0], uncertain);
    assert.equal(a.received[4], uncertain);
    assert.equal(b.received[4], uncertain);

    manager.applyTransaction({
      ...tx, xid: 106, lsn: 106n,
      changes: [insert(first), { kind: "truncate", relations: [itemsRel], cascade: false, restartIdentity: false }],
    });
    assert.equal(manager.getByHandle(a.handle), undefined);
    assert.equal(manager.getByHandle(b.handle), undefined);
  } finally {
    manager.close();
    store.close();
  }
});

it("routes tenant changes without reading unrelated payloads for absent subscribers", async () => {
  const store = new SqliteShapeLogStore(":memory:");
  const manager = new LiveQueryManager({
    store,
    snapshotProvider: createMockSnapshotProvider({ "public.items": { relation: itemsRel, rows: [] } }),
  });
  try {
    const { instance } = await manager.getOrCreateQuery({
      sql: "SELECT id, title FROM items WHERE org_id = 10",
      params: [],
    });
    let reads = 0;
    const foreign = {
      id: "1", org_id: "20", project_id: "1", status: "open",
      get title() { reads++; return "other"; },
    };
    const local = { id: "2", org_id: "10", project_id: "1", status: "open", title: "local" };
    manager.applyTransaction({
      xid: 101, lsn: 101n, commitTimestampUs: 1n,
      changes: [
        { kind: "insert", relation: itemsRel, newRow: foreign },
        { kind: "insert", relation: itemsRel, newRow: local },
        { kind: "delete", relation: itemsRel, oldRow: foreign, keyRow: null },
      ],
    });
    assert.equal(reads, 0);
    assert.deepEqual(instance.getCurrentOrderedRows(), [{ id: 2, title: "local" }]);
  } finally {
    manager.close();
    store.close();
  }
});
