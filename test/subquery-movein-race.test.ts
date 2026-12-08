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
});
