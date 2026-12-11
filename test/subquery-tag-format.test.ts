/**
 * Row tags in the format the upstream server writes and the TanStack client reads (#156):
 * one tag per OR branch, one `/`-separated slot per condition (`1` for a plain condition,
 * empty when the branch does not have the condition), `active_conditions` per condition,
 * and move-out patterns whose `pos` is the condition's slot. Shapes stored with the old
 * format are dropped at startup, so their clients get a 409 with a new handle.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { MoveTagTracker } from "../src/client/move-tags.ts";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import {
  SUBQUERY_TAG_FORMAT,
  buildMoveOutPatterns,
  compileSubqueryPlan,
  computeRowSubqueryMetadata,
  makeSubqueryValueHash,
} from "../src/engine/subquery-tags.ts";
import { startElectricServer } from "../src/http/server.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { RelationInfo, RowData } from "../src/types.ts";
import { parseWhereClause } from "../src/where/parser.ts";
import { namespaceSubqueryScalar } from "../src/where/evaluator.ts";

const STACK = "tag-format-stack";

const childrenRel: RelationInfo = {
  oid: 9201,
  schema: "public",
  table: "children",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "parent_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "owner_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "n", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false, notNull: true },
  ],
};

const parentsRel: RelationInfo = {
  oid: 9202,
  schema: "public",
  table: "parents",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "active", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false, notNull: true },
  ],
};

const IN_PARENTS = "parent_id IN (SELECT id FROM parents WHERE active)";
const IN_OWNERS = "owner_id IN (SELECT id FROM owners WHERE pro)";

function setup(where: string, values: Record<number, string[]>) {
  const ast = parseWhereClause(where);
  const plan = compileSubqueryPlan(ast, STACK);
  const subqueryValues = new Map(
    Object.entries(values).map(([i, vals]) => [Number(i), new Set(vals.map((v) => namespaceSubqueryScalar(v)))])
  );
  const depHandles = new Map([
    [0, "dep-parents"],
    [1, "dep-owners"],
  ]);
  const meta = (row: RowData) =>
    computeRowSubqueryMetadata({ plan, row, relation: childrenRel, subqueryValues, depHandles });
  const hash = (dep: number, value: string) =>
    makeSubqueryValueHash(STACK, depHandles.get(dep)!, namespaceSubqueryScalar(value));
  return { plan, meta, hash };
}

describe("subquery row tags in the upstream format (#156)", () => {
  it("joins the slots of an AND with a slash, one tag, every condition active", () => {
    const { meta, hash } = setup(`${IN_PARENTS} AND ${IN_OWNERS}`, { 0: ["1"], 1: ["2"] });
    const m = meta({ id: "1", parent_id: "1", owner_id: "2", n: "5" });
    assert.deepEqual(m.tags, [`${hash(0, "1")}/${hash(1, "2")}`]);
    assert.deepEqual(m.activeConditions, [true, true]);
  });

  it("sends a tag for every OR branch, with `1` for a plain condition, whether or not it holds", () => {
    const { meta, hash } = setup(`${IN_PARENTS} OR n > 40`, { 0: ["1"] });
    // Only the plain branch holds: the subquery branch still gets its tag.
    const onlyPlain = meta({ id: "1", parent_id: "9", owner_id: "2", n: "50" });
    assert.deepEqual(onlyPlain.tags, [`${hash(0, "9")}/`, "/1"]);
    assert.deepEqual(onlyPlain.activeConditions, [false, true]);
    // Only the subquery branch holds.
    const onlySub = meta({ id: "2", parent_id: "1", owner_id: "2", n: "5" });
    assert.deepEqual(onlySub.tags, [`${hash(0, "1")}/`, "/1"]);
    assert.deepEqual(onlySub.activeConditions, [true, false]);
  });

  it("hashes the NULL sentinel for a NULL value, so a branch never looks empty", () => {
    const { meta } = setup(`${IN_PARENTS} OR n > 40`, { 0: ["1"] });
    const m = meta({ id: "1", parent_id: null, owner_id: "2", n: "50" });
    assert.deepEqual(
      m.tags,
      [`${makeSubqueryValueHash(STACK, "dep-parents", "NULL")}/`, "/1"]
    );
  });

  it("tags NOT IN conditions with their value hash too", () => {
    const { meta, hash } = setup(`${IN_PARENTS} AND owner_id NOT IN (SELECT id FROM owners WHERE pro)`, {
      0: ["1"],
      1: ["7"],
    });
    const m = meta({ id: "1", parent_id: "1", owner_id: "2", n: "5" });
    assert.deepEqual(m.tags, [`${hash(0, "1")}/${hash(1, "2")}`]);
    assert.deepEqual(m.activeConditions, [true, true]);
  });

  it("gives move-out patterns the condition's slot as `pos`", () => {
    const { plan, hash } = setup(`n > 10 AND ${IN_OWNERS} OR ${IN_PARENTS}`, { 0: ["1"], 1: ["2"] });
    // Conditions in plan order: n > 10 (0), owners (1), parents (2).
    const owners = buildMoveOutPatterns({
      plan,
      dependencyIndex: 0,
      depHandle: "dep-owners",
      removedNamespacedValues: [namespaceSubqueryScalar("2")],
    });
    assert.deepEqual(owners, [{ pos: 1, value: makeSubqueryValueHash(STACK, "dep-owners", "v:2") }]);
    const parents = buildMoveOutPatterns({
      plan,
      dependencyIndex: 1,
      depHandle: "dep-parents",
      removedNamespacedValues: [namespaceSubqueryScalar("1")],
    });
    assert.deepEqual(parents, [{ pos: 2, value: makeSubqueryValueHash(STACK, "dep-parents", "v:1") }]);
    void hash;
  });

  it("keeps a row by its other OR branch after a move-out, by the TanStack rules", () => {
    const { plan, meta, hash } = setup(`${IN_PARENTS} OR n > 40`, { 0: ["1"] });
    const tracker = new MoveTagTracker();
    const both = meta({ id: "1", parent_id: "1", owner_id: "2", n: "50" });
    const subOnly = meta({ id: "2", parent_id: "1", owner_id: "2", n: "5" });
    tracker.apply("a", both.tags, undefined, both.activeConditions);
    tracker.apply("b", subOnly.tags, undefined, subOnly.activeConditions);
    const patterns = buildMoveOutPatterns({
      plan,
      dependencyIndex: 0,
      depHandle: "dep-parents",
      removedNamespacedValues: [namespaceSubqueryScalar("1")],
    });
    assert.deepEqual(patterns, [{ pos: 0, value: hash(0, "1") }]);
    assert.deepEqual(tracker.moveOut(patterns), ["b"], "only the row that held by the subquery alone goes");
    // The parent matches again: a move-in event makes the condition active again.
    tracker.moveIn(patterns);
    assert.deepEqual(tracker.moveOut(patterns), [], "row a still holds by n > 40");
  });
});

describe("MoveTagTracker", () => {
  const active = [true, true];
  it("keeps a slot value the new tag shares with the removed one", () => {
    const tracker = new MoveTagTracker();
    tracker.apply("r", ["p1/o1"], undefined, active);
    tracker.apply("r", ["p1/o2"], ["p1/o1"], active);
    assert.deepEqual(tracker.moveOut([{ pos: 0, value: "p1" }]), ["r"]);
  });

  it("keeps a slot value another tag of the row still has", () => {
    const tracker = new MoveTagTracker();
    // (a AND b) OR (a AND c)
    tracker.apply("r", ["a/b/", "a//c"], undefined, [true, true, true]);
    tracker.apply("r", undefined, ["a/b/"], undefined);
    assert.deepEqual(tracker.moveOut([{ pos: 0, value: "a" }]), ["r"]);
  });
});

describe("shapes stored with the old tag format", () => {
  const children: RowData[] = [
    { id: "1", parent_id: "1", owner_id: "1", n: "5" },
    { id: "2", parent_id: "2", owner_id: "1", n: "50" },
  ];
  const parents: RowData[] = [
    { id: "1", active: "t" },
    { id: "2", active: "f" },
  ];
  const snapshotProvider = {
    async queryTableSnapshot(def: { table: string }) {
      return def.table === "parents"
        ? { relation: parentsRel, lsn: 100n, rows: parents.filter((p) => p.active === "t") }
        : { relation: childrenRel, lsn: 100n, rows: [...children] };
    },
  };
  const subDef = {
    schema: "public",
    table: "children",
    where: "parent_id IN (SELECT id FROM parents WHERE active = true) OR n > 40",
    replica: "default" as const,
  };
  const plainDef = { schema: "public", table: "children", where: "n > 40", replica: "default" as const };

  async function storeWithShapes(sqlitePath: string) {
    const store = new SqliteShapeLogStore(sqlitePath);
    const manager = new ShapeManager({ store, snapshotProvider, stackId: STACK });
    const sub = await manager.getOrCreateShape(subDef);
    const plain = await manager.getOrCreateShape(plainDef);
    assert.equal(store.getSubqueryTagFormat(), SUBQUERY_TAG_FORMAT);
    store.setLastAppliedLsn(100n);
    return { store, subHandle: sub.handle, plainHandle: plain.handle };
  }

  it("keeps subquery shapes written in the current format across a restart", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "electric-tag-format-"));
    const sqlitePath = path.join(dir, "shapes.sqlite");
    try {
      const first = await storeWithShapes(sqlitePath);
      first.store.close();
      const store = new SqliteShapeLogStore(sqlitePath);
      const manager = new ShapeManager({ store, snapshotProvider, stackId: STACK });
      assert.ok(manager.getShapeByHandle(first.subHandle));
      assert.ok(manager.getShapeByHandle(first.plainHandle));
      store.close();
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("drops subquery shapes from a store without the current format, and their clients get a 409 with a new handle", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "electric-tag-format-"));
    const sqlitePath = path.join(dir, "shapes.sqlite");
    try {
      const first = await storeWithShapes(sqlitePath);
      // A store written by a server from before the format was recorded.
      (first.store as unknown as { db: { exec(sql: string): void } }).db.exec(
        "DELETE FROM replication_meta WHERE key = 'subquery_tag_format'"
      );
      first.store.close();

      const store = new SqliteShapeLogStore(sqlitePath);
      const errors: string[] = [];
      const server = await startElectricServer({
        listenHttp: false,
        store,
        snapshotProvider,
        stackId: STACK,
        onShapeError: (_handle: string, err: Error) => errors.push(err.message),
      } as Parameters<typeof startElectricServer>[0]);
      try {
        assert.equal(server.shapeManager.getShapeByHandle(first.subHandle), undefined);
        assert.ok(server.shapeManager.getShapeByHandle(first.plainHandle), "shapes without a subquery are kept");
        assert.equal(store.getSubqueryTagFormat(), SUBQUERY_TAG_FORMAT);

        const qs = new URLSearchParams({ table: "children", where: subDef.where, offset: "0_0", handle: first.subHandle });
        const res = await server.handler(new Request(`http://localhost/v1/shape?${qs}`));
        assert.equal(res.status, 409);
        const newHandle = res.headers.get("electric-handle");
        assert.ok(newHandle, "the 409 names a handle");
        assert.notEqual(newHandle, first.subHandle, "never the handle the client already holds (#157)");

        const fresh = await server.handler(
          new Request(`http://localhost/v1/shape?${new URLSearchParams({ table: "children", where: subDef.where, offset: "-1", handle: newHandle })}`)
        );
        assert.equal(fresh.status, 200);
        const body = (await fresh.json()) as Array<{ headers: { tags?: string[] } }>;
        const tags = body.flatMap((m) => m.headers.tags ?? []);
        assert.ok(tags.length > 0 && tags.every((t) => t.includes("/")), `new tags: ${JSON.stringify(tags)}`);
      } finally {
        await server.stop();
      }
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("a NOT IN condition that stops holding for a row kept by another OR branch", () => {
  it("sends the row's new active_conditions, so a later move-out of the other branch removes it", async () => {
    const text = (name: string, isKey = false) => ({
      name,
      typeOid: 25,
      typeName: "text",
      typeMod: -1,
      isKey,
      ...(isKey ? { pkIndex: 0, notNull: true } : {}),
    });
    const rel = (oid: number, table: string, cols: string[]): RelationInfo => ({
      oid,
      schema: "public",
      table,
      replicaIdentity: "f",
      columns: [text("id", true), ...cols.map((c) => text(c))],
    });
    const parents = rel(9301, "parents", ["active"]);
    const owners = rel(9302, "owners", ["blocked"]);
    const items = rel(9303, "items", ["parent_id", "owner_id"]);
    const db: Record<string, { rel: RelationInfo; rows: RowData[] }> = {
      parents: { rel: parents, rows: [{ id: "p1", active: "t" }] },
      owners: { rel: owners, rows: [{ id: "o1", blocked: "f" }] },
      items: {
        rel: items,
        rows: [
          { id: "i-1", parent_id: "p1", owner_id: "o1" },
          { id: "i-2", parent_id: "p1", owner_id: "o2" },
        ],
      },
    };
    const server = await startElectricServer({
      listenHttp: false,
      livePollTimeoutMs: 200,
      snapshotProvider: {
        async queryTableSnapshot(def) {
          const entry = db[def.table]!;
          return { relation: entry.rel, lsn: 10n, rows: entry.rows.map((r) => ({ ...r })) };
        },
      },
    });
    const { Shape, ShapeStream } = await import("../src/client/shape-stream.ts");
    const stream = new ShapeStream({
      url: "http://localhost:3000/v1/shape",
      params: {
        table: "items",
        where:
          "parent_id IN (SELECT id FROM parents WHERE active = 't') OR owner_id NOT IN (SELECT id FROM owners WHERE blocked = 't')",
      },
      fetchClient: (input, init) => server.handler(new Request(input, init)),
    });
    const shape = new Shape(stream);
    const ids = () => shape.currentRows.map((r) => r.id).sort();
    const waitUntil = async (what: string, fn: () => boolean) => {
      const deadline = Date.now() + 2000;
      while (Date.now() < deadline) {
        if (fn()) return;
        await new Promise((r) => setTimeout(r, 15));
      }
      assert.fail(`timed out waiting for ${what}; client rows: ${JSON.stringify(shape.currentRows)}`);
    };
    const update = (lsn: bigint, relation: RelationInfo, oldRow: RowData, newRow: RowData) =>
      server.shapeManager.applyTransaction({
        xid: Number(lsn),
        lsn,
        commitTimestampUs: lsn * 1000n,
        changes: [
          { kind: "update", relation, oldRow, keyRow: null, newRow, unchangedToastColumns: new Set() },
        ],
      });

    try {
      await shape.rows;
      assert.deepEqual(ids(), ["i-1", "i-2"]);

      // o1 is blocked: i-1 now holds only by its parent.
      db.owners!.rows[0]!.blocked = "t";
      await update(20n, owners, { id: "o1", blocked: "f" }, { id: "o1", blocked: "t" });
      await new Promise((r) => setTimeout(r, 100));
      assert.deepEqual(ids(), ["i-1", "i-2"]);

      // p1 switches off: i-1 matches neither branch and must go; i-2 (owner o2) stays.
      db.parents!.rows[0]!.active = "f";
      await update(30n, parents, { id: "p1", active: "t" }, { id: "p1", active: "f" });
      await waitUntil("i-1 to leave", () => !ids().includes("i-1"));
      assert.deepEqual(ids(), ["i-2"]);
    } finally {
      shape.unsubscribe();
      stream.stop();
      await server.stop();
    }
  });
});
