import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
import {
  isChangeMessage,
  isEventMessage,
  type RelationInfo,
  type RowData,
} from "../src/types.ts";

const invitesRel: RelationInfo = {
  oid: 8201,
  schema: "public",
  table: "invites",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "room_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
    { name: "active", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false, notNull: true },
  ],
};

const messagesRel: RelationInfo = {
  oid: 8202,
  schema: "public",
  table: "messages",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "room_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
    { name: "body", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
  ],
};

describe("Subquery Async Move-In vs Concurrent Move-Out Revocation Race (#4861)", () => {
  it("never delivers or re-enables revoked dependency rows when move-out occurs while queryMoveInCandidates is in flight", async () => {
    const invitesRows: RowData[] = [{ id: "i_keep", room_id: "r_keep", active: "true" }];
    const messagesRows: RowData[] = [
      { id: "m_keep", room_id: "r_keep", body: "Allowed baseline" },
      { id: "m_secret_hist", room_id: "r_secret", body: "Historical secret" },
      { id: "m_other_new", room_id: "r_other", body: "Slow move-in room" },
    ];

    let releaseSlowQuery!: () => void;
    const slowQueryGate = new Promise<void>((resolve) => {
      releaseSlowQuery = resolve;
    });
    let notifyQueryStarted!: () => void;
    const queryStarted = new Promise<void>((resolve) => {
      notifyQueryStarted = resolve;
    });

    const manager = new ShapeManager({
      store: new MemoryShapeLogStore(),
      snapshotProvider: {
        async queryTableSnapshot(def) {
          if (def.table === "invites") {
            return {
              relation: invitesRel,
              lsn: 100n,
              rows: invitesRows.filter((r) => r.active === "true"),
            };
          }
          return {
            relation: messagesRel,
            lsn: 100n,
            rows: [...messagesRows],
          };
        },
        async queryRows(_schema, _table, _whereSql) {
          // Simulate remote Postgres returning the pre-revocation snapshot after a network delay
          const snapshotBeforeDelay = [...messagesRows];
          notifyQueryStarted();
          await slowQueryGate;
          return {
            relation: messagesRel,
            lsn: 110n,
            pgSnapshot: { xmin: 10n, xmax: 20n, xipList: [] },
            rows: snapshotBeforeDelay,
          };
        },
      },
    });

    const shape = await manager.getOrCreateShape({
      schema: "public",
      table: "messages",
      where: "room_id IN (SELECT room_id FROM invites WHERE active = true)",
      replica: "default",
    });

    const initialIds = shape
      .readChunk("-1", 100)!
      .entries.filter(isChangeMessage)
      .map((m) => m.value.id);
    assert.deepEqual(initialIds, ["m_keep"]);
    const offsetAfterInit = shape.currentOffset;

    // 1. Tx 1: Grant invite to `r_secret` — starts slow async `queryMoveInCandidates`
    const secretInvite = { id: "i_secret", room_id: "r_secret", active: "true" };
    invitesRows.push(secretInvite);
    const tx1Promise = Promise.resolve(
      manager.applyTransaction({
        xid: 401,
        lsn: 120n,
        commitTimestampUs: 1000n,
        changes: [{ kind: "insert", relation: invitesRel, newRow: secretInvite }],
      })
    );

    await queryStarted;

    // 2. Tx 2 (while Tx 1's move-in query is STILL in flight!):
    //    - Revoke `r_secret` AND revoke `r_keep`!
    invitesRows.length = 0;
    const tx2Promise = Promise.resolve(
      manager.applyTransaction({
        xid: 402,
        lsn: 130n,
        commitTimestampUs: 2000n,
        changes: [
          {
            kind: "delete",
            relation: invitesRel,
            oldRow: secretInvite,
            keyRow: secretInvite,
          },
          {
            kind: "delete",
            relation: invitesRel,
            oldRow: { id: "i_keep", room_id: "r_keep", active: "true" },
            keyRow: { id: "i_keep", room_id: "r_keep", active: "true" },
          },
        ],
      })
    );

    // 3. Tx 3 (STILL while Tx 1's move-in query is in flight!):
    //    Insert new WAL messages into BOTH revoked rooms (`r_keep` and `r_secret`).
    //    Because revocations prune `subqueryValues` synchronously, neither may leak!
    await manager.applyTransaction({
      xid: 403,
      lsn: 140n,
      commitTimestampUs: 3000n,
      changes: [
        {
          kind: "insert",
          relation: messagesRel,
          newRow: {
            id: "m_keep_after_revoke",
            room_id: "r_keep",
            body: "Must not leak while move-in is queued",
          },
        },
        {
          kind: "insert",
          relation: messagesRel,
          newRow: {
            id: "m_secret_during_flight",
            room_id: "r_secret",
            body: "Must not leak during flight",
          },
        },
      ],
    });

    // 4. Release Tx 1's slow move-in query (returning historical rows including `m_secret_hist`)
    releaseSlowQuery();
    await Promise.all([tx1Promise, tx2Promise]);

    // 5. Tx 4 (AFTER late move-in resolved): insert another message into `r_secret`.
    //    Previously, the late move-in overwrote `subqueryValues` back to `{'v:r_secret'}` and leaked this too!
    await manager.applyTransaction({
      xid: 404,
      lsn: 150n,
      commitTimestampUs: 4000n,
      changes: [
        {
          kind: "insert",
          relation: messagesRel,
          newRow: {
            id: "m_secret_after_late_movein",
            room_id: "r_secret",
            body: "Must not leak after late move-in resolves",
          },
        },
      ],
    });

    const postInitEntries = shape.readChunk(offsetAfterInit, 100)!.entries;
    const leakedInserts = postInitEntries.filter(
      (m) => isChangeMessage(m) && m.headers.operation === "insert"
    );
    assert.deepEqual(
      leakedInserts,
      [],
      `Expected zero leaked inserts for revoked rooms, got: ${JSON.stringify(leakedInserts)}`
    );

    // Move-out event for `r_keep` was still delivered cleanly
    assert.equal(
      postInitEntries.some(
        (m) => isEventMessage(m) && m.headers.event === "move-out"
      ),
      true
    );
  });

  it("propagates nested revocations (messages -> rooms -> orgs) immediately without waiting for an in-flight move-in query and avoids redundant projection rescans", async () => {
    const orgsRel: RelationInfo = {
      oid: 8301,
      schema: "public",
      table: "orgs",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "active", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false, notNull: true },
      ],
    };
    const roomsRel: RelationInfo = {
      oid: 8302,
      schema: "public",
      table: "rooms",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "org_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
      ],
    };

    const orgsRows: RowData[] = [{ id: "org_keep", active: "true" }];
    const roomsRows: RowData[] = [
      { id: "room_keep", org_id: "org_keep" },
      { id: "room_slow", org_id: "org_slow" },
    ];
    const messagesRows: RowData[] = [
      { id: "m_keep", room_id: "room_keep", body: "Initial message" },
    ];

    let releaseRoomsSlowQuery!: () => void;
    const roomsSlowQueryGate = new Promise<void>((resolve) => {
      releaseRoomsSlowQuery = resolve;
    });
    let notifyRoomsQueryStarted!: () => void;
    const roomsQueryStarted = new Promise<void>((resolve) => {
      notifyRoomsQueryStarted = resolve;
    });

    const store = new MemoryShapeLogStore();
    const manager = new ShapeManager({
      store,
      snapshotProvider: {
        async queryTableSnapshot(def) {
          if (def.table === "orgs") {
            return {
              relation: orgsRel,
              lsn: 100n,
              rows: orgsRows.filter((o) => o.active === "true"),
            };
          }
          if (def.table === "rooms") {
            return { relation: roomsRel, lsn: 100n, rows: [...roomsRows] };
          }
          return { relation: messagesRel, lsn: 100n, rows: [...messagesRows] };
        },
        async queryRows(_schema, table) {
          if (table === "rooms") {
            const snap = [...roomsRows];
            notifyRoomsQueryStarted();
            await roomsSlowQueryGate;
            return {
              relation: roomsRel,
              lsn: 110n,
              pgSnapshot: { xmin: 10n, xmax: 20n, xipList: [] },
              rows: snap,
            };
          }
          return {
            relation: messagesRel,
            lsn: 110n,
            pgSnapshot: { xmin: 10n, xmax: 20n, xipList: [] },
            rows: [...messagesRows],
          };
        },
      },
    });

    const messagesShape = await manager.getOrCreateShape({
      schema: "public",
      table: "messages",
      where:
        "room_id IN (SELECT id FROM rooms WHERE org_id IN (SELECT id FROM orgs WHERE active = true))",
      replica: "default",
    });
    const orgsShape = manager.getActiveShapeByDefinition({
      schema: "public",
      table: "orgs",
      where: "active = true",
      replica: "full",
    })!;
    assert.ok(orgsShape);

    // Spy on `orgsShape.computeProjectedValueSet` to ensure move-in consults cached projections
    // rather than performing extra pre-query / post-query full-shape scans
    let orgsProjectionScans = 0;
    const origCompute = orgsShape.computeProjectedValueSet.bind(orgsShape);
    orgsShape.computeProjectedValueSet = (cols: string[]) => {
      orgsProjectionScans++;
      return origCompute(cols);
    };

    const offsetAfterInit = messagesShape.currentOffset;

    // 1. Add `org_slow` -> starts delayed `rooms` move-in query
    const orgSlow = { id: "org_slow", active: "true" };
    orgsRows.push(orgSlow);
    const tx1 = Promise.resolve(
      manager.applyTransaction({
        xid: 501,
        lsn: 120n,
        commitTimestampUs: 1000n,
        changes: [{ kind: "insert", relation: orgsRel, newRow: orgSlow }],
      })
    );
    await roomsQueryStarted;

    // 2. While `rooms` move-in query is still suspended, revoke `org_keep`!
    //    `rooms` must immediately evict `room_keep` and notify `messages` without waiting for `tx1`.
    orgsRows.splice(0, 1);
    await manager.applyTransaction({
      xid: 502,
      lsn: 130n,
      commitTimestampUs: 2000n,
      changes: [
        {
          kind: "delete",
          relation: orgsRel,
          oldRow: { id: "org_keep", active: "true" },
          keyRow: { id: "org_keep", active: "true" },
        },
      ],
    });

    // 3. Before releasing `rooms` move-in query, insert a message into `room_keep` (whose org was revoked).
    //    Because nested move-out propagated immediately, `messages` must reject it!
    await manager.applyTransaction({
      xid: 503,
      lsn: 140n,
      commitTimestampUs: 3000n,
      changes: [
        {
          kind: "insert",
          relation: messagesRel,
          newRow: {
            id: "m_nested_revoked_leak",
            room_id: "room_keep",
            body: "Must not leak through nested room while move-in is queued",
          },
        },
      ],
    });

    releaseRoomsSlowQuery();
    await tx1;

    const entries = messagesShape.readChunk(offsetAfterInit, 100)!.entries;
    const insertedIds = entries
      .filter(isChangeMessage)
      .filter((m) => m.headers.operation === "insert")
      .map((m) => m.value.id);
    assert.deepEqual(insertedIds, []);
    assert.equal(
      entries.some((m) => isEventMessage(m) && m.headers.event === "move-out"),
      true
    );
    // With incremental O(delta) projection subscribers (#2), notifyProjectionSubscribers does 0 full-table rescans!
    assert.equal(orgsProjectionScans, 0);
  });
});

describe("Primary key change already seen by a move-in query (#151)", () => {
  const childRow = (id: string, roomId: string): RowData => ({ id, room_id: roomId, body: "hello" });

  async function setup(initialMessages: RowData[]) {
    const invitesRows: RowData[] = [{ id: "i_keep", room_id: "r_keep", active: "true" }];
    const manager = new ShapeManager({
      store: new MemoryShapeLogStore(),
      snapshotProvider: {
        async queryTableSnapshot(def) {
          if (def.table === "invites") {
            return { relation: invitesRel, lsn: 100n, rows: [...invitesRows] };
          }
          return { relation: messagesRel, lsn: 100n, rows: [...initialMessages] };
        },
        async queryRows() {
          // The move-in query runs after the next commit (xid 21) changed the message's
          // primary key from m1 to m1001, so it already returns the row under m1001.
          return {
            relation: messagesRel,
            lsn: 125n,
            pgSnapshot: { xmin: 10n, xmax: 30n, xipList: [] },
            rows: [childRow("m1001", "r_new")],
          };
        },
      },
    });
    const shape = await manager.getOrCreateShape({
      schema: "public",
      table: "messages",
      where: "room_id IN (SELECT room_id FROM invites WHERE active = true)",
      replica: "full",
    });
    return { manager, shape, offset0: shape.currentOffset };
  }

  function grantRoom(xid: number, lsn: bigint) {
    return {
      xid,
      lsn,
      commitTimestampUs: 1000n,
      changes: [
        {
          kind: "insert" as const,
          relation: invitesRel,
          newRow: { id: "i_new", room_id: "r_new", active: "true" },
        },
      ],
    };
  }

  function changeKey(oldRow: RowData, newRow: RowData) {
    return {
      xid: 21,
      lsn: 130n,
      commitTimestampUs: 2000n,
      changes: [
        {
          kind: "update" as const,
          relation: messagesRel,
          oldRow,
          keyRow: null,
          newRow,
          unchangedToastColumns: new Set<string>(),
        },
      ],
    };
  }

  it("sends the row once when the move-in already returned it under its new key", async () => {
    const { manager, shape, offset0 } = await setup([]);
    await manager.applyTransaction(grantRoom(20, 120n));
    await manager.applyTransaction(changeKey(childRow("m1", "r_new"), childRow("m1001", "r_new")));

    const ops = shape
      .readChunk(offset0, 100)!
      .entries.filter(isChangeMessage)
      .map((m) => `${m.headers.operation}:${m.key}`);
    assert.deepEqual(ops, ['insert:"public"."messages"/"m1001"']);
  });

  it("still removes the old key the client holds, without pointing it at the new key", async () => {
    const { manager, shape, offset0 } = await setup([childRow("m1", "r_keep")]);
    await manager.applyTransaction(grantRoom(20, 120n));
    await manager.applyTransaction(changeKey(childRow("m1", "r_keep"), childRow("m1001", "r_new")));

    const changes = shape.readChunk(offset0, 100)!.entries.filter(isChangeMessage);
    assert.deepEqual(
      changes.map((m) => `${m.headers.operation}:${m.key}`),
      ['insert:"public"."messages"/"m1001"', 'delete:"public"."messages"/"m1"']
    );
    assert.equal(changes[1]!.headers.key_change_to, undefined);

    // A later change to the row is not skipped: the move-in no longer covers it.
    await manager.applyTransaction({
      xid: 40,
      lsn: 140n,
      commitTimestampUs: 3000n,
      changes: [
        {
          kind: "update",
          relation: messagesRel,
          oldRow: childRow("m1001", "r_new"),
          keyRow: null,
          newRow: { ...childRow("m1001", "r_new"), body: "edited" },
          unchangedToastColumns: new Set(),
        },
      ],
    });
    const last = shape.readChunk(offset0, 100)!.entries.filter(isChangeMessage).at(-1)!;
    assert.equal(last.headers.operation, "update");
    assert.equal((last.value as { body?: string }).body, "edited");
  });
});
