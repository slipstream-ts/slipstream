import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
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
      store: new MemoryShapeLogStore(),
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

    assert.equal(
      manager.partitions.getRootForPartition("public.events_us"),
      "public.events"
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
    assert.equal(
      manager.partitions.getRootForPartition("public.events_us"),
      undefined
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
    assert.equal(
      manager.partitions.getRootForPartition("public.events_us"),
      "public.events"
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
    assert.equal(
      manager.partitions.getRootForPartition("public.events_us"),
      undefined
    );

    // 3. Vanished partition (dropped before getRelationInfoByOid runs -> returns null) also evicts cleanly
    let euDropped = false;
    const managerDrop = new ShapeManager({
      store: new MemoryShapeLogStore(),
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
    assert.equal(
      managerDrop.partitions.getRootForPartition("public.events_eu"),
      "public.events"
    );

    euDropped = true;
    await managerDrop.handleObservedRelation({
      oid: 50002,
      schema: "public",
      table: "events_eu",
      replicaIdentity: "f",
      columns,
    });
    assert.equal(
      managerDrop.partitions.getRootForPartition("public.events_eu"),
      undefined
    );
    assert.equal(rootBeforeDrop.isInvalidated, true);

    // 4. PublicationManager removal hook (`invalidateShapesForRelations`) also evicts dropped partitions
    // and invalidates root shapes even before any WAL Relation frame arrives.
    usAttached = true;
    const managerPubDrop = new ShapeManager({
      store: new MemoryShapeLogStore(),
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
    assert.equal(
      managerPubDrop.partitions.getRootForPartition("public.events_us"),
      "public.events"
    );
    managerPubDrop.invalidateShapesForRelations([
      { oid: 50001, schema: "public", table: "events_us" },
    ]);
    assert.equal(
      managerPubDrop.partitions.getRootForPartition("public.events_us"),
      undefined
    );
    assert.equal(rootBeforePubDrop.isInvalidated, true);
  });
});
