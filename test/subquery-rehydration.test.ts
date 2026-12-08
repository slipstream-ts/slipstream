import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { makeSubqueryValueHash } from "../src/engine/subquery-tags.ts";
import {
  PublicationManager,
  type PublishedRelation,
} from "../src/pg/publication-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import {
  isChangeMessage,
  isEventMessage,
  type RelationInfo,
  type RowData,
} from "../src/types.ts";

const teamsRel: RelationInfo = {
  oid: 8101,
  schema: "public",
  table: "teams",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "active", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false, notNull: true },
  ],
};

const membersRel: RelationInfo = {
  oid: 8102,
  schema: "public",
  table: "members",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "team_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
    { name: "username", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
  ],
};

describe("Subquery Dependency & Publication Rehydration Across SQLite Restarts (#4493)", () => {
  it("restores subquery value sets, live move-in/move-out listeners, MD5 tag continuity, and PublicationManager refs after restart", async () => {
    const tmpDir = fs.mkdtempSync(
      path.join(os.tmpdir(), "electric-subquery-restart-")
    );
    const sqlitePath = path.join(tmpDir, "shapes.sqlite");

    const dbState: { teams: RowData[]; members: RowData[] } = {
      teams: [
        { id: "t1", active: "true" },
        { id: "t2", active: "false" },
      ],
      members: [
        { id: "m1", team_id: "t1", username: "alice" },
        { id: "m2", team_id: "t2", username: "bob" },
      ],
    };

    const makeSnapshotProvider = () => ({
      async queryTableSnapshot(def: { table: string }) {
        if (def.table === "teams") {
          return {
            relation: teamsRel,
            lsn: 100n,
            rows: dbState.teams.filter((t) => t.active === "true"),
          };
        }
        return {
          relation: membersRel,
          lsn: 100n,
          rows: [...dbState.members],
        };
      },
      async queryRows(_schema: string, table: string) {
        return {
          relation: table === "teams" ? teamsRel : membersRel,
          lsn: 200n,
          pgSnapshot: { xmin: 10n, xmax: 20n, xipList: [] },
          rows: table === "teams" ? [...dbState.teams] : [...dbState.members],
        };
      },
    });

    try {
      // 1. Boot initial server, create subquery shape, and record pre-restart handles
      const store1 = new SqliteShapeLogStore(sqlitePath);
      const manager1 = new ShapeManager({
        store: store1,
        snapshotProvider: makeSnapshotProvider(),
        stackId: "restart-stack",
      });

      const subDef = {
        schema: "public",
        table: "members",
        where: "team_id IN (SELECT id FROM teams WHERE active = true)",
        replica: "default" as const,
      };
      const outerBefore = await manager1.getOrCreateShape(subDef);
      const depBefore = manager1.getActiveShapeByDefinition({
        schema: "public",
        table: "teams",
        where: "active = true",
        replica: "full",
      })!;
      assert.ok(depBefore);

      const outerHandle = outerBefore.handle;
      const depHandle = depBefore.handle;
      const preRestartOffset = outerBefore.currentOffset;
      store1.setLastAppliedLsn(100n);
      store1.close();

      // 2. Simulate zero-downtime restart on the same SQLite database file
      const restoredPubEntries: Array<{
        handle: string;
        relations: PublishedRelation[];
      }> = [];
      const mockPubManager = {
        async restoreShapes(
          entries: Array<{ handle: string; relations: PublishedRelation[] }>
        ) {
          restoredPubEntries.push(...entries);
        },
        async addShape() {},
        async removeShape() {},
      } as unknown as PublicationManager;

      const store2 = new SqliteShapeLogStore(sqlitePath);
      try {
        const manager2 = new ShapeManager({
          store: store2,
          snapshotProvider: makeSnapshotProvider(),
          publicationManager: mockPubManager,
          stackId: "restart-stack",
        });

        // Verify PublicationManager received restored handles for both dependency and outer shapes
        assert.deepEqual(
          restoredPubEntries.map((e) => e.handle).sort(),
          [depHandle, outerHandle].sort()
        );

        const outerAfter = manager2.getShapeByHandle(outerHandle);
        assert.ok(outerAfter, "Expected outer subquery shape to rehydrate");

        // 2a. Live WAL INSERT on outer table (`members`) matches rehydrated `t1` in subquery value set!
        const m3 = { id: "m3", team_id: "t1", username: "charlie" };
        dbState.members.push(m3);
        await manager2.applyTransaction({
          xid: 301,
          lsn: 120n,
          commitTimestampUs: 1000n,
          changes: [{ kind: "insert", relation: membersRel, newRow: m3 }],
        });

        const afterInsertChunk = outerAfter.readChunk(preRestartOffset, 100)!;
        const insertedIds = afterInsertChunk.entries
          .filter(isChangeMessage)
          .map((m) => m.value.id);
        assert.deepEqual(insertedIds, ["m3"]);
        const offsetAfterInsert = outerAfter.currentOffset;

        // 2b. Live WAL UPDATE on inner dependency (`teams`: activate `t2`) triggers `move-in` for `m2` (`bob`)!
        dbState.teams[1] = { id: "t2", active: "true" };
        await manager2.applyTransaction({
          xid: 302,
          lsn: 130n,
          commitTimestampUs: 2000n,
          changes: [
            {
              kind: "update",
              relation: teamsRel,
              oldRow: { id: "t2", active: "false" },
              newRow: { id: "t2", active: "true" },
              keyRow: null,
              unchangedToastColumns: new Set(),
            },
          ],
        });

        const moveInMsgs = outerAfter
          .readChunk(offsetAfterInsert, 100)!
          .entries.filter(
            (m): m is Extract<typeof m, { value: Record<string, unknown> }> =>
              isChangeMessage(m) && m.headers.operation === "insert"
          );
        assert.deepEqual(
          moveInMsgs.map((m) => m.value.id),
          ["m2"]
        );
        const offsetAfterMoveIn = outerAfter.currentOffset;

        // 2c. Live WAL UPDATE on inner dependency (`teams`: deactivate `t1`) triggers `move-out`
        // whose MD5 tag hash uses the preserved pre-restart `depHandle`!
        dbState.teams[0] = { id: "t1", active: "false" };
        await manager2.applyTransaction({
          xid: 303,
          lsn: 140n,
          commitTimestampUs: 3000n,
          changes: [
            {
              kind: "update",
              relation: teamsRel,
              oldRow: { id: "t1", active: "true" },
              newRow: { id: "t1", active: "false" },
              keyRow: null,
              unchangedToastColumns: new Set(),
            },
          ],
        });

        const moveOutEvt = outerAfter
          .readChunk(offsetAfterMoveIn, 100)!
          .entries.find(isEventMessage);
        assert.ok(moveOutEvt && moveOutEvt.headers.event === "move-out");
        const expectedHash = makeSubqueryValueHash(
          "restart-stack",
          depHandle,
          "v:t1"
        );
        assert.equal(moveOutEvt.headers.patterns[0]?.value, expectedHash);
      } finally {
        store2.close();
      }

      // 3. Corrupt/orphaned recovery (#4493): if inner dependency shape is missing from SQLite,
      // rehydration evicts the orphaned outer shape so the next request cleanly re-snapshots both!
      const store3 = new SqliteShapeLogStore(sqlitePath);
      store3.deleteShape(depHandle);
      store3.close();

      const store4 = new SqliteShapeLogStore(sqlitePath);
      try {
        const manager4 = new ShapeManager({
          store: store4,
          snapshotProvider: makeSnapshotProvider(),
          stackId: "restart-stack",
        });
        assert.equal(manager4.getShapeByHandle(outerHandle), undefined);

        // Fresh request rebuilds both dependency and outer shape cleanly without 500 loops
        const rebuilt = await manager4.getOrCreateShape(subDef);
        assert.notEqual(rebuilt.handle, outerHandle);
        const rebuiltRows = rebuilt
          .readChunk("-1", 100)!
          .entries.filter(isChangeMessage)
          .map((m) => m.value.id);
        assert.deepEqual(rebuiltRows, ["m2"]);
      } finally {
        store4.close();
      }
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("coalesces bulk restoreShapes() into a single scheduled flush & single PG connection with default zero debounce", async () => {
    let connectionAttempts = 0;
    let flushPasses = 0;

    const pm = new PublicationManager({
      publicationName: "electric_publication_default",
      databaseUrl: "postgresql://postgres:password@127.0.0.1:5432/electric",
      updateDebounceTimeoutMs: 0,
      onConfigureCast() {
        flushPasses++;
      },
      pgStreamFactory() {
        connectionAttempts++;
        throw new Error("simulated connection close");
      },
    });

    const entries = Array.from({ length: 25 }, (_, i) => ({
      handle: `restored-handle-${i}`,
      relations: [{ oid: 9000 + (i % 5), schema: "public", table: `t_${i % 5}` }],
    }));

    await assert.rejects(
      () => pm.restoreShapes(entries),
      /simulated connection close/
    );

    assert.equal(flushPasses, 1);
    assert.equal(connectionAttempts, 1);
    await pm.close();
  });
});
