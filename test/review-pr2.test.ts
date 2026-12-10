/**
 * Regression tests from the review of PR #2 (incremental subquery projections).
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { startElectricServer } from "../src/http/server.ts";
import { compileWhereClause } from "../src/where/evaluator.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
import type { RelationInfo, RowData } from "../src/types.ts";

const projectsRel: RelationInfo = {
  oid: 41000,
  schema: "public",
  table: "projects",
  replicaIdentity: "f",
  relkind: "r",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "active", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
  ],
};

const tasksRel: RelationInfo = {
  oid: 41001,
  schema: "public",
  table: "tasks",
  replicaIdentity: "f",
  relkind: "r",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "project_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
  ],
};

const OUTER_WHERE = "project_id IN (SELECT id FROM projects WHERE active = true)";

/**
 * A tiny in-memory "Postgres": the snapshot provider reads these maps, and the test
 * applies the matching WAL transactions. `gateTasksSnapshot` holds the outer table's
 * snapshot query open so a dependency change can commit while it is in flight.
 */
function makeHarness() {
  const projects = new Map<string, RowData>();
  const tasks = new Map<string, RowData>();
  let lsn = 100n;
  let gate: Promise<void> | null = null;
  let gateReadsFirst = false;
  let onTasksSnapshotStarted: (() => void) | null = null;

  const activeIds = () =>
    new Set(
      [...projects.values()].filter((p) => p.active === "t").map((p) => p.id)
    );

  return {
    projects,
    tasks,
    nextLsn: () => (lsn += 10n),
    /**
     * Holds the next `tasks` query until the returned release function is called.
     * By default the query reads its rows when it is released; with `readsFirst` it
     * reads them when it starts and only delivers them late.
     */
    gateTasksSnapshot(readsFirst = false): { started: Promise<void>; release: () => void } {
      let release!: () => void;
      gateReadsFirst = readsFirst;
      gate = new Promise<void>((r) => (release = r));
      const started = new Promise<void>((r) => (onTasksSnapshotStarted = r));
      return { started, release };
    },
    snapshotProvider: {
      async queryTableSnapshot(def: { table: string }) {
        if (def.table === "projects") {
          return {
            relation: projectsRel,
            lsn,
            rows: [...projects.values()].map((r) => ({ ...r })),
          };
        }
        // Like Postgres, the outer query sees the dependency table as of the moment
        // the snapshot is taken.
        const read = () => {
          const ids = activeIds();
          return {
            relation: tasksRel,
            lsn,
            rows: [...tasks.values()]
              .filter((t) => ids.has(t.project_id))
              .map((r) => ({ ...r })),
          };
        };
        if (gate) {
          const g = gate;
          gate = null;
          const early = gateReadsFirst ? read() : null;
          onTasksSnapshotStarted?.();
          await g;
          return early ?? read();
        }
        return read();
      },
    },
  };
}

function shapeRowIds(server: Awaited<ReturnType<typeof startElectricServer>>, handle: string): string[] {
  return [...server.store.getAllRowStates(handle).values()]
    .map((r) => String(r.id))
    .sort();
}

describe("PR #2 review: subquery dependency changes during the outer snapshot", () => {
  it("moves in rows for a dependency value added while the outer shape was being snapshotted", async () => {
    const h = makeHarness();
    h.projects.set("1", { id: "1", active: "t" });
    h.tasks.set("10", { id: "10", project_id: "1" });
    h.tasks.set("20", { id: "20", project_id: "2" });

    const server = await startElectricServer({
      listenHttp: false,
      store: new MemoryShapeLogStore(),
      snapshotProvider: h.snapshotProvider,
    });
    try {
      // The dependency shape exists first, as it would for a second outer shape.
      await server.shapeManager.getOrCreateShape({
        schema: "public",
        table: "projects",
        where: "active = true",
        replica: "full",
      });

      const gate = h.gateTasksSnapshot();
      const creating = server.shapeManager.getOrCreateShape({
        schema: "public",
        table: "tasks",
        where: OUTER_WHERE,
        replica: "full",
      });
      await gate.started;

      // Project 2 becomes active while the outer snapshot query is still running.
      h.projects.set("2", { id: "2", active: "t" });
      await server.shapeManager.applyTransaction({
        xid: 501,
        lsn: h.nextLsn(),
        commitTimestampUs: 0n,
        changes: [
          { kind: "insert", relation: projectsRel, newRow: { id: "2", active: "t" } },
        ],
      });

      gate.release();
      const outer = await creating;

      assert.deepEqual(
        shapeRowIds(server, outer.handle),
        ["10", "20"],
        "task 20 belongs to the now-active project 2 and must be in the shape"
      );
      assert.ok(
        outer.getSubqueryValuesMap().get(0)?.has("v:2"),
        "the outer shape must know project 2 is in the dependency set"
      );

      // A later task for project 2 must also be accepted.
      h.tasks.set("21", { id: "21", project_id: "2" });
      await server.shapeManager.applyTransaction({
        xid: 502,
        lsn: h.nextLsn(),
        commitTimestampUs: 0n,
        changes: [
          { kind: "insert", relation: tasksRel, newRow: { id: "21", project_id: "2" } },
        ],
      });
      assert.deepEqual(shapeRowIds(server, outer.handle), ["10", "20", "21"]);
    } finally {
      await server.stop();
    }
  });

  it("moves out rows for a dependency value removed while the outer shape was being snapshotted", async () => {
    const h = makeHarness();
    h.projects.set("1", { id: "1", active: "t" });
    h.projects.set("2", { id: "2", active: "t" });
    h.tasks.set("10", { id: "10", project_id: "1" });
    h.tasks.set("20", { id: "20", project_id: "2" });

    const server = await startElectricServer({
      listenHttp: false,
      store: new MemoryShapeLogStore(),
      snapshotProvider: h.snapshotProvider,
    });
    try {
      await server.shapeManager.getOrCreateShape({
        schema: "public",
        table: "projects",
        where: "active = true",
        replica: "full",
      });

      // The outer snapshot is taken while project 2 is still active...
      const realSnapshot = h.snapshotProvider.queryTableSnapshot;
      let release!: () => void;
      const hold = new Promise<void>((r) => (release = r));
      let started!: () => void;
      const startedP = new Promise<void>((r) => (started = r));
      h.snapshotProvider.queryTableSnapshot = async (def: { table: string }) => {
        const snap = await realSnapshot(def);
        if (def.table === "tasks") {
          h.snapshotProvider.queryTableSnapshot = realSnapshot;
          started();
          await hold; // ...but its rows arrive after the revocation below was applied.
        }
        return snap;
      };

      const creating = server.shapeManager.getOrCreateShape({
        schema: "public",
        table: "tasks",
        where: OUTER_WHERE,
        replica: "full",
      });
      await startedP;

      // Project 2 is deactivated (access revoked) while the snapshot is in flight.
      h.projects.set("2", { id: "2", active: "f" });
      await server.shapeManager.applyTransaction({
        xid: 601,
        lsn: h.nextLsn(),
        commitTimestampUs: 0n,
        changes: [
          {
            kind: "update",
            relation: projectsRel,
            oldRow: { id: "2", active: "t" },
            keyRow: null,
            newRow: { id: "2", active: "f" },
            unchangedToastColumns: new Set<string>(),
          },
        ],
      });

      release();
      const outer = await creating;

      assert.deepEqual(
        shapeRowIds(server, outer.handle),
        ["10"],
        "task 20 belongs to the deactivated project 2 and must not stay in the shape"
      );
      assert.equal(
        outer.getSubqueryValuesMap().get(0)?.has("v:2"),
        false,
        "the outer shape must know project 2 left the dependency set"
      );
    } finally {
      await server.stop();
    }
  });
});

describe("PR #2 review: outer-table changes buffered during the outer snapshot", () => {
  // Found by Codex on PR #40: the dependency catch-up wrote its move-out / move-in at the
  // newest processed LSN before the buffered WAL was replayed, so the shape's offset was
  // already past the buffered commits and the replay skipped them as duplicates.
  for (const kind of ["removed", "added"] as const) {
    it(`keeps an outer-table change that committed before a dependency value was ${kind}`, async () => {
      const h = makeHarness();
      h.projects.set("1", { id: "1", active: "t" });
      h.projects.set("2", { id: "2", active: kind === "removed" ? "t" : "f" });
      h.tasks.set("10", { id: "10", project_id: "1" });
      h.tasks.set("20", { id: "20", project_id: "2" });

      const server = await startElectricServer({
        listenHttp: false,
        store: new MemoryShapeLogStore(),
        snapshotProvider: h.snapshotProvider,
      });
      try {
        await server.shapeManager.getOrCreateShape({
          schema: "public",
          table: "projects",
          where: "active = true",
          replica: "full",
        });

        // The outer snapshot reads its rows now (LSN 100) and delivers them late.
        const gate = h.gateTasksSnapshot(true);
        const creating = server.shapeManager.getOrCreateShape({
          schema: "public",
          table: "tasks",
          where: OUTER_WHERE,
          replica: "full",
        });
        await gate.started;

        // LSN 110: a new task in project 1, which stays active throughout.
        h.tasks.set("11", { id: "11", project_id: "1" });
        await server.shapeManager.applyTransaction({
          xid: 701,
          lsn: h.nextLsn(),
          commitTimestampUs: 0n,
          changes: [
            { kind: "insert", relation: tasksRel, newRow: { id: "11", project_id: "1" } },
          ],
        });

        // LSN 120: project 2 leaves or joins the dependency set.
        const before = kind === "removed" ? "t" : "f";
        const after = kind === "removed" ? "f" : "t";
        h.projects.set("2", { id: "2", active: after });
        await server.shapeManager.applyTransaction({
          xid: 702,
          lsn: h.nextLsn(),
          commitTimestampUs: 0n,
          changes: [
            {
              kind: "update",
              relation: projectsRel,
              oldRow: { id: "2", active: before },
              keyRow: null,
              newRow: { id: "2", active: after },
              unchangedToastColumns: new Set<string>(),
            },
          ],
        });

        gate.release();
        const outer = await creating;

        assert.deepEqual(
          shapeRowIds(server, outer.handle),
          kind === "removed" ? ["10", "11"] : ["10", "11", "20"],
          "task 11 committed while the snapshot was in flight and must be in the shape"
        );

        // The log stays in commit order: later commits are still applied.
        h.tasks.set("12", { id: "12", project_id: "1" });
        await server.shapeManager.applyTransaction({
          xid: 703,
          lsn: h.nextLsn(),
          commitTimestampUs: 0n,
          changes: [
            { kind: "insert", relation: tasksRel, newRow: { id: "12", project_id: "1" } },
          ],
        });
        assert.ok(shapeRowIds(server, outer.handle).includes("12"));
      } finally {
        await server.stop();
      }
    });
  }

  it("keeps an outer-table change that commits together with a dependency change while the catch-up is in flight", async () => {
    const h = makeHarness();
    h.projects.set("1", { id: "1", active: "t" });
    h.projects.set("3", { id: "3", active: "t" });
    h.tasks.set("10", { id: "10", project_id: "1" });
    h.tasks.set("20", { id: "20", project_id: "2" });
    h.tasks.set("30", { id: "30", project_id: "3" });

    const server = await startElectricServer({
      listenHttp: false,
      store: new MemoryShapeLogStore(),
      snapshotProvider: h.snapshotProvider,
    });
    try {
      await server.shapeManager.getOrCreateShape({
        schema: "public",
        table: "projects",
        where: "active = true",
        replica: "full",
      });

      const snapshotGate = h.gateTasksSnapshot();
      const creating = server.shapeManager.getOrCreateShape({
        schema: "public",
        table: "tasks",
        where: OUTER_WHERE,
        replica: "full",
      });
      await snapshotGate.started;

      // 1. Project 2 becomes active during the outer snapshot -> a catch-up move-in.
      h.projects.set("2", { id: "2", active: "t" });
      await server.shapeManager.applyTransaction({
        xid: 711,
        lsn: h.nextLsn(),
        commitTimestampUs: 0n,
        changes: [
          { kind: "insert", relation: projectsRel, newRow: { id: "2", active: "t" } },
        ],
      });

      // 2. The catch-up's move-in query is slow to return.
      const moveInGate = h.gateTasksSnapshot(true);
      snapshotGate.release();
      await moveInGate.started;

      // 3. One commit adds task 11 to project 1 and deactivates project 3. The
      //    deactivation reaches the new shape at once as a move-out at this commit's LSN.
      h.tasks.set("11", { id: "11", project_id: "1" });
      h.projects.set("3", { id: "3", active: "f" });
      const committed = server.shapeManager.applyTransaction({
        xid: 712,
        lsn: h.nextLsn(),
        commitTimestampUs: 0n,
        changes: [
          { kind: "insert", relation: tasksRel, newRow: { id: "11", project_id: "1" } },
          {
            kind: "update",
            relation: projectsRel,
            oldRow: { id: "3", active: "t" },
            keyRow: null,
            newRow: { id: "3", active: "f" },
            unchangedToastColumns: new Set<string>(),
          },
        ],
      });

      moveInGate.release();
      await committed;
      const outer = await creating;

      assert.deepEqual(
        shapeRowIds(server, outer.handle),
        ["10", "11", "20"],
        "task 11 must not be dropped as a duplicate of the move-out written at its LSN"
      );
    } finally {
      await server.stop();
    }
  });
});

describe("PR #2 review: catch-up racing a later revocation", () => {
  it("does not let a slow catch-up move-in overtake a revocation that commits while it is in flight", async () => {
    const h = makeHarness();
    h.projects.set("1", { id: "1", active: "t" });
    h.tasks.set("10", { id: "10", project_id: "1" });
    h.tasks.set("20", { id: "20", project_id: "2" });

    const server = await startElectricServer({
      listenHttp: false,
      store: new MemoryShapeLogStore(),
      snapshotProvider: h.snapshotProvider,
    });
    try {
      await server.shapeManager.getOrCreateShape({
        schema: "public",
        table: "projects",
        where: "active = true",
        replica: "full",
      });

      const snapshotGate = h.gateTasksSnapshot();
      const creating = server.shapeManager.getOrCreateShape({
        schema: "public",
        table: "tasks",
        where: OUTER_WHERE,
        replica: "full",
      });
      await snapshotGate.started;

      // 1. Project 2 becomes active during the outer snapshot -> a catch-up move-in.
      h.projects.set("2", { id: "2", active: "t" });
      await server.shapeManager.applyTransaction({
        xid: 801,
        lsn: h.nextLsn(),
        commitTimestampUs: 0n,
        changes: [
          { kind: "insert", relation: projectsRel, newRow: { id: "2", active: "t" } },
        ],
      });

      // 2. The catch-up's move-in query reads task 20 but is slow to return.
      const moveInGate = h.gateTasksSnapshot(true);
      snapshotGate.release();
      await moveInGate.started;

      // 3. Project 2 is deactivated again while that query is in flight.
      h.projects.set("2", { id: "2", active: "f" });
      const revoked = server.shapeManager.applyTransaction({
        xid: 802,
        lsn: h.nextLsn(),
        commitTimestampUs: 0n,
        changes: [
          {
            kind: "update",
            relation: projectsRel,
            oldRow: { id: "2", active: "t" },
            keyRow: null,
            newRow: { id: "2", active: "f" },
            unchangedToastColumns: new Set<string>(),
          },
        ],
      });

      moveInGate.release();
      await revoked;
      const outer = await creating;

      assert.deepEqual(
        shapeRowIds(server, outer.handle),
        ["10"],
        "task 20 must not survive the revocation of project 2"
      );
      assert.equal(outer.getSubqueryValuesMap().get(0)?.has("v:2"), false);
    } finally {
      await server.stop();
    }
  });
});

describe("PR #2 review: dependency shape invalidated during the outer snapshot", () => {
  it("rebuilds the outer shape on a fresh dependency instead of binding it to a dead one", async () => {
    const h = makeHarness();
    h.projects.set("1", { id: "1", active: "t" });
    h.tasks.set("10", { id: "10", project_id: "1" });

    const server = await startElectricServer({
      listenHttp: false,
      store: new MemoryShapeLogStore(),
      snapshotProvider: h.snapshotProvider,
    });
    try {
      const deadDep = await server.shapeManager.getOrCreateShape({
        schema: "public",
        table: "projects",
        where: "active = true",
        replica: "full",
      });

      // The outer snapshot reads task 10 (project 1 is active) and is slow to return.
      const gate = h.gateTasksSnapshot(true);
      const creating = server.shapeManager.getOrCreateShape({
        schema: "public",
        table: "tasks",
        where: OUTER_WHERE,
        replica: "full",
      });
      await gate.started;

      // TRUNCATE projects: the dependency shape is invalidated. The outer shape is not
      // registered as its dependent yet, so the invalidation cannot cascade to it.
      h.projects.clear();
      await server.shapeManager.applyTransaction({
        xid: 901,
        lsn: h.nextLsn(),
        commitTimestampUs: 0n,
        changes: [
          { kind: "truncate", relations: [projectsRel], cascade: false, restartIdentity: false },
        ],
      });
      assert.equal(deadDep.isInvalidated, true);

      gate.release();
      const outer = await creating;

      assert.equal(outer.isInvalidated, false);
      assert.deepEqual(
        shapeRowIds(server, outer.handle),
        [],
        "no project is active after the TRUNCATE, so the shape must be empty"
      );

      // The shape must follow the new dependency shape from here on.
      h.projects.set("1", { id: "1", active: "t" });
      await server.shapeManager.applyTransaction({
        xid: 902,
        lsn: h.nextLsn(),
        commitTimestampUs: 0n,
        changes: [
          { kind: "insert", relation: projectsRel, newRow: { id: "1", active: "t" } },
        ],
      });
      assert.deepEqual(shapeRowIds(server, outer.handle), ["10"]);
    } finally {
      await server.stop();
    }
  });
});

describe("PR #2 review: projection subscriber contract", () => {
  // PR #2 made notifyProjectionSubscribers hand `onChange` the subscriber's live value
  // set (main handed out a copy per notification). #31 keeps that reference as
  // `latestLiveSet` and re-checks it after a move-in query. Subscribers of one
  // dependency shape are notified one after another, so shape B can be told about a
  // revocation late, while shape A's handler for the same commit awaits Postgres. Only
  // the live set lets B's in-flight move-in see the revocation in that window.
  it("lets an in-flight move-in see a revocation its own notification has not delivered yet", async () => {
    const notesRel: RelationInfo = {
      ...tasksRel,
      oid: 41002,
      table: "notes",
    };
    const projects = new Map<string, RowData>([["1", { id: "1", active: "t" }]]);
    const rowsByTable: Record<string, RowData[]> = {
      tasks: [
        { id: "10", project_id: "1" },
        { id: "30", project_id: "3" },
      ],
      notes: [
        { id: "100", project_id: "1" },
        { id: "200", project_id: "2" },
      ],
    };
    let lsn = 100n;
    const gates = new Map<string, { started: () => void; hold: Promise<void> }>();
    const gateNext = (table: string) => {
      let release!: () => void;
      let started!: () => void;
      const hold = new Promise<void>((r) => (release = r));
      const startedP = new Promise<void>((r) => (started = r));
      gates.set(table, { started, hold });
      return { started: startedP, release };
    };

    const server = await startElectricServer({
      listenHttp: false,
      store: new MemoryShapeLogStore(),
      snapshotProvider: {
        async queryTableSnapshot(def: { table: string }) {
          if (def.table === "projects") {
            return { relation: projectsRel, lsn, rows: [...projects.values()].map((r) => ({ ...r })) };
          }
          // Reads at query start, like a Postgres snapshot; a gate only delays delivery.
          const active = new Set(
            [...projects.values()].filter((p) => p.active === "t").map((p) => p.id)
          );
          const rows = rowsByTable[def.table]!
            .filter((r) => active.has(r.project_id))
            .map((r) => ({ ...r }));
          const gate = gates.get(def.table);
          if (gate) {
            gates.delete(def.table);
            gate.started();
            await gate.hold;
          }
          return { relation: def.table === "tasks" ? tasksRel : notesRel, lsn, rows };
        },
      },
    });
    try {
      const where = "project_id IN (SELECT id FROM projects WHERE active = true)";
      // Shape A subscribes to the dependency first, so it is notified first.
      await server.shapeManager.getOrCreateShape({ schema: "public", table: "tasks", where, replica: "full" });
      const shapeB = await server.shapeManager.getOrCreateShape({ schema: "public", table: "notes", where, replica: "full" });

      // 1. Project 2 becomes active. B's move-in query reads note 200 and is slow.
      const bMoveIn = gateNext("notes");
      projects.set("2", { id: "2", active: "t" });
      const tx1 = server.shapeManager.applyTransaction({
        xid: 1001,
        lsn: (lsn += 10n),
        commitTimestampUs: 0n,
        changes: [{ kind: "insert", relation: projectsRel, newRow: { id: "2", active: "t" } }],
      });
      await bMoveIn.started;

      // 2. One commit revokes project 2 and activates project 3. A is notified first
      //    and its handler awaits a slow move-in query for project 3, so B's
      //    notification of the revocation is still waiting behind it.
      const aMoveIn = gateNext("tasks");
      projects.set("2", { id: "2", active: "f" });
      projects.set("3", { id: "3", active: "t" });
      const tx2 = server.shapeManager.applyTransaction({
        xid: 1002,
        lsn: (lsn += 10n),
        commitTimestampUs: 0n,
        changes: [
          {
            kind: "update",
            relation: projectsRel,
            oldRow: { id: "2", active: "t" },
            keyRow: null,
            newRow: { id: "2", active: "f" },
            unchangedToastColumns: new Set<string>(),
          },
          { kind: "insert", relation: projectsRel, newRow: { id: "3", active: "t" } },
        ],
      });
      await aMoveIn.started;

      // 3. B's move-in query returns note 200 while project 2 is already revoked.
      bMoveIn.release();
      await tx1;
      assert.deepEqual(
        shapeRowIds(server, shapeB.handle),
        ["100"],
        "note 200 belongs to the revoked project 2 and must not be delivered"
      );

      aMoveIn.release();
      await tx2;
      assert.deepEqual(shapeRowIds(server, shapeB.handle), ["100"]);
      assert.equal(shapeB.getSubqueryValuesMap().get(0)?.has("v:2"), false);
    } finally {
      await server.stop();
    }
  });
});

describe("PR #2 red-team: typed static IN (...) precompilation & O(delta) cancellation", () => {
  it("preserves PostgreSQL typed equality for date/timestamptz, interval, jsonb, and numeric static IN lists", () => {
    const typedRel: RelationInfo = {
      oid: 42001,
      schema: "public",
      table: "typed_items",
      replicaIdentity: "d",
      columns: [
        { name: "d", typeOid: 1082, typeName: "date", typeMod: -1, isKey: true, pkIndex: 0 },
        { name: "iv", typeOid: 1186, typeName: "interval", typeMod: -1, isKey: false },
        { name: "j", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false },
        { name: "n", typeOid: 1700, typeName: "numeric", typeMod: -1, isKey: false },
        { name: "t", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };

    const dateTsFilter = compileWhereClause("d IN ('2026-01-01 00:00:00+00'::timestamptz)");
    assert.equal(dateTsFilter.evaluate({ d: "2026-01-01" }, typedRel), true);
    assert.equal(dateTsFilter.evaluate({ d: "2026-01-02" }, typedRel), false);

    const intervalFilter = compileWhereClause("iv IN ('P1D', 'PT48H')");
    assert.equal(intervalFilter.evaluate({ iv: "PT24H" }, typedRel), true);
    assert.equal(intervalFilter.evaluate({ iv: "PT12H" }, typedRel), false);

    const jsonbFilter = compileWhereClause(`j IN ('{"k": 1.00}', '{"k": 2}')`);
    assert.equal(jsonbFilter.evaluate({ j: '{"k": 1}' }, typedRel), true);

    const numFilter = compileWhereClause("n IN ('1.50', '2.00')");
    assert.equal(numFilter.evaluate({ n: "1.5" }, typedRel), true);

    const textFilter = compileWhereClause("t IN ('alpha', 'beta')");
    assert.equal(textFilter.evaluate({ t: "alpha" }, typedRel), true);
    assert.equal(textFilter.evaluate({ t: "ALPHA" }, typedRel), false);
  });
});
