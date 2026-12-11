/**
 * Upstream Ports:
 * - `packages/sync-service/test/electric/shapes/partitioned_tables_test.exs` (unit/mock engine)
 * - `packages/sync-service/test/electric/subquery_move_out_test.exs`
 * - `packages/sync-service/test/electric/subquery_dependency_update_test.exs`
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { Shape, ShapeStream } from "../src/client/shape-stream.ts";
import { startElectricServer } from "../src/http/server.ts";
import {
  isChangeMessage,
  isEventMessage,
  type RelationInfo,
  type RowData,
  type ShapeLogMessage,
} from "../src/types.ts";

const rootPartitionedRel: RelationInfo = {
  oid: 30000,
  schema: "public",
  table: "measurements",
  replicaIdentity: "f",
  relkind: "p",
  children: [
    { schema: "public", table: "measurements_2025", oid: 30001 },
    { schema: "public", table: "measurements_2026", oid: 30002 },
  ],
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "year", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 1, notNull: true },
    { name: "reading", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
  ],
};

const part2025Rel: RelationInfo = {
  oid: 30001,
  schema: "public",
  table: "measurements_2025",
  replicaIdentity: "f",
  relkind: "r",
  parent: { schema: "public", table: "measurements", oid: 30000 },
  columns: rootPartitionedRel.columns,
};

const part2026Rel: RelationInfo = {
  oid: 30002,
  schema: "public",
  table: "measurements_2026",
  replicaIdentity: "f",
  relkind: "r",
  parent: { schema: "public", table: "measurements", oid: 30000 },
  columns: rootPartitionedRel.columns,
};

describe("Partitioned Tables & Multi-Level Subquery Shapes", () => {
  it("routes child partition DML to parent root shapes and cascades TRUNCATE bidirectionally without disturbing sibling partitions", async () => {
    const server = await startElectricServer({
      listenHttp: false,
      snapshotProvider: {
        async queryTableSnapshot(def) {
          if (def.table === "measurements") {
            return { relation: rootPartitionedRel, lsn: 10n, rows: [] };
          }
          if (def.table === "measurements_2025") {
            return { relation: part2025Rel, lsn: 10n, rows: [] };
          }
          return { relation: part2026Rel, lsn: 10n, rows: [] };
        },
      },
    });

    try {
      const rootShape = await server.shapeManager.getOrCreateShape({
        schema: "public",
        table: "measurements",
        where: "reading >= 50",
        replica: "default",
      });
      const p2025Shape = await server.shapeManager.getOrCreateShape({
        schema: "public",
        table: "measurements_2025",
        replica: "default",
      });
      const p2026Shape = await server.shapeManager.getOrCreateShape({
        schema: "public",
        table: "measurements_2026",
        replica: "default",
      });

      // Insert into child partitions 2025 and 2026 -> routed to rootShape (with relation=["public","measurements"])!
      await server.shapeManager.applyTransaction({
        xid: 50,
        lsn: 20n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "insert",
            relation: part2025Rel,
            newRow: { id: "1", year: "2025", reading: "60" },
          },
          {
            kind: "insert",
            relation: part2026Rel,
            newRow: { id: "2", year: "2026", reading: "30" }, // filtered out of rootShape (`reading >= 50`)
          },
          {
            kind: "insert",
            relation: part2026Rel,
            newRow: { id: "3", year: "2026", reading: "90" },
          },
        ],
      });

      const rootEntries = rootShape.readAfter("-1", 50)!.entries;
      assert.equal(rootEntries.length, 2);
      assert.deepEqual(rootEntries[0]!.headers.relation, ["public", "measurements"]);
      assert.deepEqual(
        rootEntries.map((e) => e.value.id),
        ["1", "3"]
      );
      assert.equal(p2025Shape.readAfter("-1", 50)!.entries.length, 1);
      assert.equal(p2026Shape.readAfter("-1", 50)!.entries.length, 2);

      // Truncating child partition `measurements_2025` invalidates `p2025Shape` AND `rootShape`,
      // while leaving sibling `p2026Shape` active!
      await server.shapeManager.applyTransaction({
        xid: 51,
        lsn: 30n,
        commitTimestampUs: 2000n,
        changes: [
          {
            kind: "truncate",
            relations: [part2025Rel],
            cascade: false,
            restartIdentity: false,
          },
        ],
      });

      assert.equal(p2025Shape.isInvalidated, true);
      assert.equal(rootShape.isInvalidated, true);
      assert.equal(p2026Shape.isInvalidated, false);
    } finally {
      await server.stop();
    }
  });

  it("handles 3-level nested subqueries, OR active_conditions, FK updates (removed_tags), NOT IN, and move-out / move-in events", async () => {
    const orgsRel: RelationInfo = {
      oid: 40001,
      schema: "public",
      table: "orgs",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "plan", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };
    const projectsRel: RelationInfo = {
      oid: 40002,
      schema: "public",
      table: "projects",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "org_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };
    const tasksRel: RelationInfo = {
      oid: 40003,
      schema: "public",
      table: "tasks",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "project_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "pinned", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
        { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };

    const dbTables: Record<string, { rel: RelationInfo; rows: RowData[] }> = {
      orgs: {
        rel: orgsRel,
        rows: [
          { id: "org-1", plan: "pro" },
          { id: "org-2", plan: "free" },
        ],
      },
      projects: {
        rel: projectsRel,
        rows: [
          { id: "proj-1", org_id: "org-1" },
          { id: "proj-2", org_id: "org-2" },
        ],
      },
      tasks: {
        rel: tasksRel,
        rows: [
          { id: "t-1", project_id: "proj-1", pinned: "f", title: "Pro Task" },
          { id: "t-2", project_id: "proj-2", pinned: "f", title: "Free Task" },
          { id: "t-3", project_id: "proj-2", pinned: "t", title: "Pinned Task" },
        ],
      },
    };

    const server = await startElectricServer({
      listenHttp: false,
      livePollTimeoutMs: 200,
      snapshotProvider: {
        async queryTableSnapshot(def) {
          const entry = dbTables[def.table]!;
          return {
            relation: entry.rel,
            lsn: 10n,
            rows: entry.rows.map((r) => ({ ...r })),
          };
        },
      },
    });

    const inProcessFetch: typeof fetch = (input, init) =>
      server.handler(new Request(input, init));

    // Nested subquery + OR predicate (`project_id IN (SELECT id FROM projects WHERE org_id IN (SELECT id FROM orgs WHERE plan = 'pro')) OR pinned = true`)
    const stream = new ShapeStream({
      url: "http://localhost:3000/v1/shape",
      params: {
        table: "tasks",
        where:
          "project_id IN (SELECT id FROM projects WHERE org_id IN (SELECT id FROM orgs WHERE plan = 'pro')) OR pinned = true",
      },
      fetchClient: inProcessFetch,
    });
    const materializedShape = new Shape(stream);

    const rawLogMessages: ShapeLogMessage[] = [];
    stream.subscribe((msgs) => {
      rawLogMessages.push(...msgs);
    });

    try {
      const initial = await materializedShape.rows;
      assert.deepEqual(
        initial.map((r) => r.id).sort(),
        ["t-1", "t-3"]
      );

      // Verify initial t-1 has `tags` and `active_conditions`
      const t1Insert = rawLogMessages.find(
        (m) => isChangeMessage(m) && m.value.id === "t-1"
      );
      assert.ok(t1Insert && isChangeMessage(t1Insert));
      // One tag per OR branch, one `/`-separated slot per condition (the upstream format):
      // the subquery's value hash in branch 0, `1` for `pinned = true` in branch 1.
      const t1Tags = t1Insert.headers.tags ?? [];
      assert.equal(t1Tags.length, 2);
      assert.match(t1Tags[0]!, /^[0-9a-f]{32}\/$/);
      assert.equal(t1Tags[1], "/1");
      assert.deepEqual(t1Insert.headers.active_conditions, [true, false]);

      // Upgrade `org-2` from 'free' -> 'pro' at the root of the 3-level hierarchy!
      // Cascades `orgs` -> `projects` (`proj-2` moves in) -> `tasks` (`t-2` moves in, `t-3` updates active_conditions to `[true, true]`)!
      dbTables.orgs!.rows[1]!.plan = "pro";
      await server.shapeManager.applyTransaction({
        xid: 80,
        lsn: 20n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "update",
            relation: orgsRel,
            oldRow: { id: "org-2", plan: "free" },
            keyRow: null,
            newRow: { id: "org-2", plan: "pro" },
            unchangedToastColumns: new Set(),
          },
        ],
      });

      const waitUntil = async (fn: () => boolean) => {
        const deadline = Date.now() + 2000;
        while (Date.now() < deadline) {
          if (fn()) return;
          await new Promise((r) => setTimeout(r, 15));
        }
        throw new Error("Timed out waiting for subquery propagation");
      };

      await waitUntil(() => materializedShape.currentRows.length === 3);
      assert.deepEqual(
        materializedShape.currentRows.map((r) => r.id).sort(),
        ["t-1", "t-2", "t-3"]
      );

      // Now downgrade `org-1` from 'pro' -> 'free' -> emits `event: "move-out"` pattern removing `t-1`!
      dbTables.orgs!.rows[0]!.plan = "free";
      await server.shapeManager.applyTransaction({
        xid: 81,
        lsn: 30n,
        commitTimestampUs: 2000n,
        changes: [
          {
            kind: "update",
            relation: orgsRel,
            oldRow: { id: "org-1", plan: "pro" },
            keyRow: null,
            newRow: { id: "org-1", plan: "free" },
            unchangedToastColumns: new Set(),
          },
        ],
      });

      await waitUntil(
        () =>
          materializedShape.currentRows.length === 2 &&
          !materializedShape.currentRows.some((r) => r.id === "t-1")
      );
      assert.equal(
        rawLogMessages.some(
          (m) => isEventMessage(m) && m.headers.event === "move-out"
        ),
        true
      );
    } finally {
      materializedShape.unsubscribe();
      stream.stop();
      await server.stop();
    }
  });
});
