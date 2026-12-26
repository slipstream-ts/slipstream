import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { PgOutputTransactionAssembler } from "../src/pg/ingestor.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import {
  isChangeMessage,
  type RelationInfo,
  type RowData,
} from "../src/types.ts";

const columns = [
  { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
  { name: "region", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 1, notNull: true },
  { name: "payload", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
];

describe("Detached & Vanished Partition Eviction (#4583)", () => {
  it("evicts detached child partitions on relcache Relation refresh, invalidates stale root shapes, and stops routing detached DML to root", async () => {
    let usAttached = true;
    const usRows: RowData[] = [{ id: "1", region: "us", payload: "us-1" }];
    const euRows: RowData[] = [{ id: "2", region: "eu", payload: "eu-1" }];

    const getRootRel = (): RelationInfo => ({
      oid: 50000,
      schema: "public",
      table: "events",
      replicaIdentity: "f",
      relkind: "p",
      children: usAttached
        ? [
            { schema: "public", table: "events_us", oid: 50001 },
            { schema: "public", table: "events_eu", oid: 50002 },
          ]
        : [{ schema: "public", table: "events_eu", oid: 50002 }],
      columns,
    });

    const getUsRel = (): RelationInfo => ({
      oid: 50001,
      schema: "public",
      table: "events_us",
      replicaIdentity: "f",
      relkind: "r",
      ...(usAttached
        ? { parent: { schema: "public", table: "events", oid: 50000 } }
        : {}),
      columns,
    });

    const getEuRel = (): RelationInfo => ({
      oid: 50002,
      schema: "public",
      table: "events_eu",
      replicaIdentity: "f",
      relkind: "r",
      parent: { schema: "public", table: "events", oid: 50000 },
      columns,
    });

    const manager = new ShapeManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider: {
        async queryTableSnapshot(def) {
          if (def.table === "events") {
            return {
              relation: getRootRel(),
              lsn: 100n,
              rows: usAttached ? [...usRows, ...euRows] : [...euRows],
            };
          }
          if (def.table === "events_us") {
            return { relation: getUsRel(), lsn: 100n, rows: [...usRows] };
          }
          return { relation: getEuRel(), lsn: 100n, rows: [...euRows] };
        },
        async getRelationInfoByOid(oid) {
          if (oid === 50000) return getRootRel();
          if (oid === 50001) return getUsRel();
          if (oid === 50002) return getEuRel();
          return null;
        },
      },
    });

    const rootShape1 = await manager.getOrCreateShape({
      schema: "public",
      table: "events",
      replica: "default",
    });
    const directUsShape = await manager.getOrCreateShape({
      schema: "public",
      table: "events_us",
      replica: "default",
    });

    assert.deepEqual(
      manager.partitions.getAncestors("public.events_us"),
      ["public.events"]
    );

    // 1. Simulate `ALTER TABLE events DETACH PARTITION events_us` followed by a pgoutput Relation frame for `events_us`
    usAttached = false;
    await manager.handleObservedRelation({
      oid: 50001,
      schema: "public",
      table: "events_us",
      replicaIdentity: "f",
      columns,
    });

    // Mapping for `events_us -> events` was evicted, `rootShape1` was invalidated (409), while `directUsShape` remains active!
    assert.deepEqual(
      manager.partitions.getAncestors("public.events_us"),
      []
    );
    assert.equal(rootShape1.isInvalidated, true);
    assert.equal(directUsShape.isInvalidated, false);

    // 2. Client refetches `events` after 409 -> gets only `eu` rows, and future writes to detached `events_us` do NOT leak into `rootShape2`!
    const rootShape2 = await manager.getOrCreateShape({
      schema: "public",
      table: "events",
      replica: "default",
    });
    const root2InitialOffset = rootShape2.currentOffset;
    const usInitialOffset = directUsShape.currentOffset;

    await manager.applyTransaction({
      xid: 601,
      lsn: 150n,
      commitTimestampUs: 1000n,
      changes: [
        {
          kind: "insert",
          relation: {
            oid: 50001,
            schema: "public",
            table: "events_us",
            replicaIdentity: "f",
            columns,
          },
          newRow: { id: "3", region: "us", payload: "standalone-us" },
        },
        {
          kind: "insert",
          relation: {
            oid: 50002,
            schema: "public",
            table: "events_eu",
            replicaIdentity: "f",
            columns,
          },
          newRow: { id: "4", region: "eu", payload: "attached-eu" },
        },
      ],
    });

    const root2Changes = rootShape2
      .readChunk(root2InitialOffset, 100)!
      .entries.filter(isChangeMessage);
    assert.deepEqual(
      root2Changes.map((m) => m.value.id),
      ["4"]
    );

    const directUsChanges = directUsShape
      .readChunk(usInitialOffset, 100)!
      .entries.filter(isChangeMessage);
    assert.deepEqual(
      directUsChanges.map((m) => m.value.id),
      ["3"]
    );

    // 2b. Reattaching the previously detached child (`ALTER TABLE events ATTACH PARTITION events_us`)
    // restores `events_us -> events` routing on the next Relation frame because detached OIDs remain eligible for reinspection.
    usAttached = true;
    await manager.handleObservedRelation({
      oid: 50001,
      schema: "public",
      table: "events_us",
      replicaIdentity: "f",
      columns,
    });
    assert.deepEqual(
      manager.partitions.getAncestors("public.events_us"),
      ["public.events"]
    );

    const root2OffsetBeforeReattachWrite = rootShape2.currentOffset;
    await manager.applyTransaction({
      xid: 602,
      lsn: 160n,
      commitTimestampUs: 2000n,
      changes: [
        {
          kind: "insert",
          relation: {
            oid: 50001,
            schema: "public",
            table: "events_us",
            replicaIdentity: "f",
            columns,
          },
          newRow: { id: "5", region: "us", payload: "reattached-us" },
        },
      ],
    });
    const root2ReattachedChanges = rootShape2
      .readChunk(root2OffsetBeforeReattachWrite, 100)!
      .entries.filter(isChangeMessage);
    assert.deepEqual(
      root2ReattachedChanges.map((m) => m.value.id),
      ["5"]
    );

    // 2c. Detachment discovered via snapshot registration (creating a direct child shape before any WAL Relation frame)
    // also invalidates existing root shapes.
    usAttached = false;
    const directUsFiltered = await manager.getOrCreateShape({
      schema: "public",
      table: "events_us",
      where: "id = 1",
      replica: "default",
    });
    assert.equal(directUsFiltered.isInvalidated, false);
    assert.equal(rootShape2.isInvalidated, true);
    assert.deepEqual(
      manager.partitions.getAncestors("public.events_us"),
      []
    );

    // 3. Vanished partition (dropped before getRelationInfoByOid runs -> returns null) also evicts cleanly
    let euDropped = false;
    const managerDrop = new ShapeManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider: {
        async queryTableSnapshot() {
          return { relation: getRootRel(), lsn: 200n, rows: [...euRows] };
        },
        async getRelationInfoByOid(oid) {
          if (oid === 50002 && euDropped) return null;
          if (oid === 50002) return getEuRel();
          return getRootRel();
        },
      },
    });
    const rootBeforeDrop = await managerDrop.getOrCreateShape({
      schema: "public",
      table: "events",
      replica: "default",
    });
    assert.deepEqual(
      managerDrop.partitions.getAncestors("public.events_eu"),
      ["public.events"]
    );

    euDropped = true;
    await managerDrop.handleObservedRelation({
      oid: 50002,
      schema: "public",
      table: "events_eu",
      replicaIdentity: "f",
      columns,
    });
    assert.deepEqual(
      managerDrop.partitions.getAncestors("public.events_eu"),
      []
    );
    assert.equal(rootBeforeDrop.isInvalidated, true);

    // 4. PublicationManager removal hook (`invalidateShapesForRelations`) also evicts dropped partitions
    // and invalidates root shapes even before any WAL Relation frame arrives.
    usAttached = true;
    const managerPubDrop = new ShapeManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider: {
        async queryTableSnapshot() {
          return { relation: getRootRel(), lsn: 300n, rows: [...usRows, ...euRows] };
        },
      },
    });
    const rootBeforePubDrop = await managerPubDrop.getOrCreateShape({
      schema: "public",
      table: "events",
      replica: "default",
    });
    assert.deepEqual(
      managerPubDrop.partitions.getAncestors("public.events_us"),
      ["public.events"]
    );
    managerPubDrop.invalidateShapesForRelations([
      { oid: 50001, schema: "public", table: "events_us" },
    ]);
    assert.deepEqual(
      managerPubDrop.partitions.getAncestors("public.events_us"),
      []
    );
    assert.equal(rootBeforePubDrop.isInvalidated, true);
  });

  it("preserves WAL column decoding layout and subsequent onSchemaChange invalidation when catalog reinspection sees newer post-DDL columns during replication lag", async () => {
    const preDdlColumns = [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
      { name: "removed", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: false },
      { name: "payload", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
    ];
    const postDdlColumns = [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
      { name: "payload", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
    ];

    let catalogDroppedColumn = false;

    const getRootRel = (): RelationInfo => ({
      oid: 60000,
      schema: "public",
      table: "events",
      replicaIdentity: "f",
      relkind: "p",
      children: [{ schema: "public", table: "events_us", oid: 60001 }],
      columns: catalogDroppedColumn ? postDdlColumns : preDdlColumns,
    });

    const getUsRel = (): RelationInfo => ({
      oid: 60001,
      schema: "public",
      table: "events_us",
      replicaIdentity: "f",
      relkind: "r",
      parent: { schema: "public", table: "events", oid: 60000 },
      columns: catalogDroppedColumn ? postDdlColumns : preDdlColumns,
    });

    const manager = new ShapeManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider: {
        async queryTableSnapshot(def) {
          if (def.table === "events") {
            return { relation: getRootRel(), lsn: 100n, rows: [] };
          }
          return { relation: getUsRel(), lsn: 100n, rows: [] };
        },
        async getRelationInfoByOid(oid) {
          if (oid === 60000) return getRootRel();
          if (oid === 60001) return getUsRel();
          return null;
        },
      },
    });

    const assembler = new PgOutputTransactionAssembler({
      onRelation: (rel) => manager.handleObservedRelation(rel),
      onTransaction: async (tx) => {
        await manager.applyTransaction(tx);
      },
      onSchemaChange: (evt) => manager.handleSchemaChange(evt),
    });

    const rootShape = await manager.getOrCreateShape({
      schema: "public",
      table: "events",
      replica: "default",
    });
    const directUsShape = await manager.getOrCreateShape({
      schema: "public",
      table: "events_us",
      replica: "default",
    });
    manager.attachAssembler(assembler);

    const rootOffset0 = rootShape.currentOffset;
    const usOffset0 = directUsShape.currentOffset;

    // Catalog moves ahead (`ALTER TABLE events DROP COLUMN removed`) while WAL is still replaying pre-DDL frames.
    catalogDroppedColumn = true;

    // 1. Pre-DDL 3-column Relation frame arrives in WAL, triggering `handleObservedRelation` against the 2-column catalog.
    await assembler.pushMessage({
      tag: "relation",
      relationOid: 60001,
      namespace: "public",
      relationName: "events_us",
      replicaIdentity: "f",
      columns: [
        { flags: 1, name: "id", typeOid: 23, typeMod: -1 },
        { flags: 1, name: "removed", typeOid: 25, typeMod: -1 },
        { flags: 1, name: "payload", typeOid: 25, typeMod: -1 },
      ],
    });

    // Neither shape should be invalidated yet (this WAL frame matches pre-DDL schema),
    // and the subsequent pre-DDL 3-column tuple must decode `payload` from column 2 (not `removed` from column 1!).
    assert.equal(rootShape.isInvalidated, false);
    assert.equal(directUsShape.isInvalidated, false);

    await assembler.pushMessage({
      tag: "begin",
      finalLsn: 150n,
      commitTimestampUs: 1000n,
      xid: 701,
    });
    await assembler.pushMessage({
      tag: "insert",
      relationOid: 60001,
      newTuple: [
        { kind: "text", value: "10" },
        { kind: "text", value: "dropped-middle-value" },
        { kind: "text", value: "actual-payload" },
      ],
    });
    await assembler.pushMessage({
      tag: "commit",
      flags: 0,
      commitLsn: 150n,
      endLsn: 158n,
      commitTimestampUs: 1000n,
    });

    const usChanges = directUsShape
      .readChunk(usOffset0, 100)!
      .entries.filter(isChangeMessage);
    assert.equal(usChanges.length, 1);
    assert.deepEqual(usChanges[0]!.value, {
      id: "10",
      removed: "dropped-middle-value",
      payload: "actual-payload",
    });

    const rootChanges = rootShape
      .readChunk(rootOffset0, 100)!
      .entries.filter(isChangeMessage);
    assert.equal(rootChanges.length, 1);
    assert.deepEqual(rootChanges[0]!.value, {
      id: "10",
      removed: "dropped-middle-value",
      payload: "actual-payload",
    });

    // 2. When replication crosses the DDL boundary and receives the post-DDL 2-column Relation frame,
    // `onSchemaChange` must fire and invalidate both `directUsShape` and `rootShape`.
    await assembler.pushMessage({
      tag: "relation",
      relationOid: 60001,
      namespace: "public",
      relationName: "events_us",
      replicaIdentity: "f",
      columns: [
        { flags: 1, name: "id", typeOid: 23, typeMod: -1 },
        { flags: 1, name: "payload", typeOid: 25, typeMod: -1 },
      ],
    });

    assert.equal(directUsShape.isInvalidated, true);
    assert.equal(rootShape.isInvalidated, true);

    // 3. Same guarantee when only `rootShape` exists (child OID 60001 was never snapshot-seeded before its first WAL Relation frame).
    catalogDroppedColumn = false;
    const managerRootOnly = new ShapeManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider: {
        async queryTableSnapshot() {
          return { relation: getRootRel(), lsn: 200n, rows: [] };
        },
        async getRelationInfoByOid(oid) {
          if (oid === 60000) return getRootRel();
          if (oid === 60001) return getUsRel();
          return null;
        },
      },
    });
    const assemblerRootOnly = new PgOutputTransactionAssembler({
      onRelation: (rel) => managerRootOnly.handleObservedRelation(rel),
      onTransaction: async (tx) => {
        await managerRootOnly.applyTransaction(tx);
      },
      onSchemaChange: (evt) => managerRootOnly.handleSchemaChange(evt),
    });
    const rootOnlyShape = await managerRootOnly.getOrCreateShape({
      schema: "public",
      table: "events",
      replica: "default",
    });
    managerRootOnly.attachAssembler(assemblerRootOnly);
    const rootOnlyOffset0 = rootOnlyShape.currentOffset;

    catalogDroppedColumn = true;
    await assemblerRootOnly.pushMessage({
      tag: "relation",
      relationOid: 60001,
      namespace: "public",
      relationName: "events_us",
      replicaIdentity: "f",
      columns: [
        { flags: 1, name: "id", typeOid: 23, typeMod: -1 },
        { flags: 1, name: "removed", typeOid: 25, typeMod: -1 },
        { flags: 1, name: "payload", typeOid: 25, typeMod: -1 },
      ],
    });
    await assemblerRootOnly.pushMessage({
      tag: "begin",
      finalLsn: 250n,
      commitTimestampUs: 2000n,
      xid: 702,
    });
    await assemblerRootOnly.pushMessage({
      tag: "insert",
      relationOid: 60001,
      newTuple: [
        { kind: "text", value: "20" },
        { kind: "text", value: "unseeded-dropped-col" },
        { kind: "text", value: "unseeded-real-payload" },
      ],
    });
    await assemblerRootOnly.pushMessage({
      tag: "commit",
      flags: 0,
      commitLsn: 250n,
      endLsn: 258n,
      commitTimestampUs: 2000n,
    });

    const rootOnlyChanges = rootOnlyShape
      .readChunk(rootOnlyOffset0, 100)!
      .entries.filter(isChangeMessage);
    assert.equal(rootOnlyChanges.length, 1);
    assert.equal(rootOnlyChanges[0]!.key, '"public"."events"/"20"');
    assert.deepEqual(rootOnlyChanges[0]!.value, {
      id: "20",
      removed: "unseeded-dropped-col",
      payload: "unseeded-real-payload",
    });

    await assemblerRootOnly.pushMessage({
      tag: "relation",
      relationOid: 60001,
      namespace: "public",
      relationName: "events_us",
      replicaIdentity: "f",
      columns: [
        { flags: 1, name: "id", typeOid: 23, typeMod: -1 },
        { flags: 1, name: "payload", typeOid: 25, typeMod: -1 },
      ],
    });
    assert.equal(rootOnlyShape.isInvalidated, true);
  });
});

describe("Partitions of partitions", () => {
  const ref = (oid: number, table: string) => ({ oid, schema: "public", table });
  const [top, middle, leaf] = [ref(60000, "t_top"), ref(60001, "t_middle"), ref(60002, "t_leaf")];
  const base = { replicaIdentity: "f" as const, columns };

  async function world() {
    const state = { moved: false, fail: false };
    const catalog = (oid: number): RelationInfo | null => {
      if (oid === top.oid) return { ...top, ...base, relkind: "p", children: [middle, leaf] };
      if (oid === middle.oid) {
        return { ...middle, ...base, relkind: "p", parent: top, ancestors: [top], children: state.moved ? [] : [leaf] };
      }
      if (oid === leaf.oid) {
        return { ...leaf, ...base, relkind: "r", parent: top, ancestors: state.moved ? [top] : [middle, top] };
      }
      return null;
    };
    const manager = new ShapeManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider: {
        async queryTableSnapshot(def) {
          const oid = [top, middle, leaf].find((r) => r.table === def.table)!.oid;
          return { relation: catalog(oid)!, lsn: 100n, rows: [] };
        },
        async getRelationInfo(_schema, table) {
          return catalog([top, middle, leaf].find((r) => r.table === table)!.oid);
        },
        async getRelationInfoByOid(oid) {
          if (state.fail) throw new Error("connection lost");
          return catalog(oid);
        },
      },
    });
    const shape = (r: typeof top) => manager.getOrCreateShape({ schema: "public", table: r.table, replica: "default" });
    return { state, manager, shape, before: catalog(leaf.oid)! };
  }

  it("a leaf that moves up starts only the level it left over", async () => {
    const { state, manager, shape, before } = await world();
    const [onTop, onMiddle, onLeaf] = [await shape(top), await shape(middle), await shape(leaf)];
    state.moved = true;
    // The assembler sends the hierarchy it knew with the frame.
    await manager.handleObservedRelation(before);
    assert.deepEqual(
      [onTop.isInvalidated, onMiddle.isInvalidated, onLeaf.isInvalidated],
      [false, true, false]
    );
    assert.deepEqual(manager.partitions.getAncestors("public.t_leaf"), ["public.t_top"]);
    assert.deepEqual(manager.partitions.getAncestors("public.t_middle"), ["public.t_top"]);
  });

  it("a frame with an old hierarchy does not bring back a level the leaf left", async () => {
    const { state, manager, shape, before } = await world();
    await shape(top);
    await shape(leaf);
    state.moved = true;
    const fresh = await shape(middle);
    await manager.handleObservedRelation(before);
    assert.equal(fresh.isInvalidated, false);
    state.fail = true;
    await manager.handleObservedRelation(before);
    assert.equal(manager.partitions.getAncestors("public.t_leaf").includes("public.t_middle"), false);
  });
});
