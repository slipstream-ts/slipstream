/**
 * Kinds of table a shape must either follow exactly or refuse (#112): generated columns,
 * tables that inherit from others, tables without a key, and tables Postgres cannot publish.
 *
 * The black-box version of these checks runs the real server against Postgres
 * (test/security/table-kinds.security.ts). These tests pin the engine behaviour with an
 * in-memory store, plus the catalog reads against a live Postgres when one is available.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { ShapeValidationError } from "../src/engine/key.ts";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { PostgresSnapshotProvider, PostgresWireClient } from "../src/pg/wire.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import {
  isChangeMessage,
  type ChangeMessage,
  type CommittedTransaction,
  type RelationColumn,
  type RelationInfo,
  type RowData,
  type SnapshotProvider,
  type WalChange,
} from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const int4 = (name: string, extra: Partial<RelationColumn> = {}): RelationColumn => ({
  name,
  typeOid: 23,
  typeName: "int4",
  typeMod: -1,
  isKey: false,
  ...extra,
});
const text = (name: string, extra: Partial<RelationColumn> = {}): RelationColumn => ({
  name,
  typeOid: 25,
  typeName: "text",
  typeMod: -1,
  isKey: false,
  ...extra,
});

function providerFor(
  relations: Record<string, RelationInfo>,
  rows: Record<string, RowData[]>
): SnapshotProvider {
  return {
    async queryTableSnapshot(def) {
      const relation = relations[def.table];
      if (!relation) throw new Error(`relation "${def.table}" does not exist`);
      return { relation, lsn: 100n, rows: [...(rows[def.table] ?? [])] };
    },
    async getRelationInfo(_schema, table) {
      return relations[table] ?? null;
    },
    async getRelationInfoByOid(oid) {
      return Object.values(relations).find((r) => r.oid === oid) ?? null;
    },
  };
}

/** Replays a shape's log the way a client does: the rows it ends up with, by key. */
function clientRows(messages: ChangeMessage[]): Map<string, RowData> {
  const rows = new Map<string, RowData>();
  for (const msg of messages) {
    if (msg.headers.operation === "delete") rows.delete(msg.key);
    else rows.set(msg.key, { ...(rows.get(msg.key) ?? {}), ...msg.value });
  }
  return rows;
}

function changesOf(shape: {
  readChunk(offset: string, limit: number): { entries: unknown[]; hasMore: boolean; nextOffset: string } | null;
}): ChangeMessage[] {
  const out: ChangeMessage[] = [];
  let offset = "-1";
  for (let i = 0; i < 1000; i++) {
    const chunk = shape.readChunk(offset, 1000);
    if (!chunk) break;
    for (const e of chunk.entries) if (isChangeMessage(e as never)) out.push(e as ChangeMessage);
    if (!chunk.hasMore || chunk.nextOffset === offset) break;
    offset = chunk.nextOffset;
  }
  return out;
}

let lsn = 200n;
function tx(changes: WalChange[]): CommittedTransaction {
  lsn += 10n;
  return { xid: Number(lsn), lsn, commitTimestampUs: 1n, changes };
}

describe("a table that other tables inherit from (#112)", () => {
  const parent: RelationInfo = {
    oid: 61000,
    schema: "public",
    table: "parent",
    replicaIdentity: "f",
    relkind: "r",
    children: [{ schema: "public", table: "kid", oid: 61001 }],
    columns: [int4("id", { isKey: true, pkIndex: 0, notNull: true }), text("val")],
  };
  // A child does not inherit the parent's primary key, and adds a column of its own.
  const kid: RelationInfo = {
    oid: 61001,
    schema: "public",
    table: "kid",
    replicaIdentity: "f",
    relkind: "r",
    parent: { schema: "public", table: "parent", oid: 61000 },
    columns: [int4("id"), text("val"), text("extra")],
  };

  it("a child's rows reach the parent's shape with the parent's columns and key", async () => {
    const manager = new ShapeManager({
      store: new MemoryShapeLogStore(),
      snapshotProvider: providerFor({ parent, kid }, { parent: [{ id: "1", val: "a" }] }),
    });
    const shape = await manager.getOrCreateShape({ schema: "public", table: "parent", replica: "default" });
    const kidShape = await manager.getOrCreateShape({ schema: "public", table: "kid", replica: "default" });

    await manager.applyTransaction(
      tx([{ kind: "insert", relation: kid, newRow: { id: "3", val: "c", extra: "child only" } }])
    );
    await manager.applyTransaction(
      tx([
        {
          kind: "update",
          relation: kid,
          oldRow: { id: "3", val: "c", extra: "child only" },
          keyRow: null,
          newRow: { id: "3", val: "c!", extra: "changed too" },
          unchangedToastColumns: new Set(),
        },
      ])
    );

    const rows = clientRows(changesOf(shape));
    assert.deepEqual(
      [...rows.entries()].sort(),
      [
        ['"public"."parent"/"1"', { id: "1", val: "a" }],
        ['"public"."parent"/"3"', { id: "3", val: "c!" }],
      ]
    );
    for (const msg of changesOf(shape)) assert.ok(!("extra" in msg.value), JSON.stringify(msg));

    // A shape on the child itself still has the child's own columns.
    const kidRows = [...clientRows(changesOf(kidShape)).values()];
    assert.deepEqual(kidRows, [{ id: "3", val: "c!", extra: "changed too" }]);

    await manager.applyTransaction(
      tx([{ kind: "delete", relation: kid, oldRow: { id: "3", val: "c!", extra: "changed too" }, keyRow: null }])
    );
    assert.deepEqual([...clientRows(changesOf(shape)).keys()], ['"public"."parent"/"1"']);
  });
});

describe("a table without a key (#112)", () => {
  const nokey: RelationInfo = {
    oid: 62000,
    schema: "public",
    table: "nokey",
    replicaIdentity: "f",
    relkind: "r",
    columns: [int4("a"), text("b")],
  };
  const row = (a: string, b: string): RowData => ({ a, b });
  const ins = (r: RowData): WalChange => ({ kind: "insert", relation: nokey, newRow: r });
  const del = (r: RowData): WalChange => ({ kind: "delete", relation: nokey, oldRow: r, keyRow: null });
  const upd = (from: RowData, to: RowData): WalChange => ({
    kind: "update",
    relation: nokey,
    oldRow: from,
    keyRow: null,
    newRow: to,
    unchangedToastColumns: new Set(),
  });

  async function start(initial: RowData[], where?: string) {
    const manager = new ShapeManager({
      store: new MemoryShapeLogStore(),
      snapshotProvider: providerFor({ nokey }, { nokey: initial }),
    });
    const shape = await manager.getOrCreateShape({
      schema: "public",
      table: "nokey",
      replica: "default",
      ...(where ? { where } : {}),
    });
    const values = () =>
      [...clientRows(changesOf(shape)).values()].map((r) => `${r.a}:${r.b}`).sort();
    return { manager, shape, values };
  }

  it("keeps a row while Postgres still has a copy of it", async () => {
    const { manager, values } = await start([row("1", "x"), row("1", "x"), row("2", "y")]);
    assert.deepEqual(values(), ["1:x", "2:y"]);

    await manager.applyTransaction(tx([del(row("1", "x"))]));
    assert.deepEqual(values(), ["1:x", "2:y"], "one copy of (1, x) is left");

    await manager.applyTransaction(tx([del(row("1", "x"))]));
    assert.deepEqual(values(), ["2:y"], "no copy left");

    // A second copy inserted, then both updated one by one, then one deleted.
    await manager.applyTransaction(tx([ins(row("2", "y"))]));
    await manager.applyTransaction(tx([upd(row("2", "y"), row("2", "z")), upd(row("2", "y"), row("2", "z"))]));
    assert.deepEqual(values(), ["2:z"]);
    await manager.applyTransaction(tx([del(row("2", "z"))]));
    assert.deepEqual(values(), ["2:z"]);
    await manager.applyTransaction(tx([del(row("2", "z"))]));
    assert.deepEqual(values(), []);
  });

  it("one copy updated away leaves the other, inside and outside a filter", async () => {
    const { manager, values } = await start([row("1", "x"), row("1", "x")], "b <> 'out'");
    await manager.applyTransaction(tx([upd(row("1", "x"), row("1", "out"))]));
    assert.deepEqual(values(), ["1:x"]);
    await manager.applyTransaction(tx([upd(row("1", "x"), row("1", "out"))]));
    assert.deepEqual(values(), []);
    await manager.applyTransaction(tx([upd(row("1", "out"), row("1", "back"))]));
    assert.deepEqual(values(), ["1:back"]);
  });

  it("no bookkeeping field reaches a client", async () => {
    const { manager, shape } = await start([row("1", "x"), row("1", "x")]);
    await manager.applyTransaction(tx([del(row("1", "x"))]));
    await manager.applyTransaction(tx([del(row("1", "x"))]));
    for (const msg of changesOf(shape)) {
      for (const k of Object.keys(msg.value)) assert.ok(k === "a" || k === "b", `unexpected field ${JSON.stringify(k)}`);
    }
  });

  it("a commit delivered again after a restart is not counted twice", async () => {
    const { shape, values } = await start([row("1", "x"), row("1", "x"), row("1", "x")]);
    const once = tx([del(row("1", "x"))]);
    shape.applyChanges(once, once.changes);
    // The same commit again: nothing went to the log, so only the row state can tell.
    shape.applyChanges(once, once.changes);
    const twice = tx([del(row("1", "x"))]);
    shape.applyChanges(twice, twice.changes);
    assert.deepEqual(values(), ["1:x"], "three copies, two deletes: one copy left");
  });
});

describe("generated columns (#112)", () => {
  const gen: RelationInfo = {
    oid: 63000,
    schema: "public",
    table: "gen",
    replicaIdentity: "f",
    relkind: "r",
    columns: [int4("id", { isKey: true, pkIndex: 0, notNull: true }), int4("a"), int4("g", { isGenerated: true })],
  };
  const manager = () =>
    new ShapeManager({
      store: new MemoryShapeLogStore(),
      snapshotProvider: providerFor({ gen }, { gen: [{ id: "1", a: "10", g: "20" }] }),
    });

  it("refuses a shape that returns a generated column Postgres does not replicate", async () => {
    await assert.rejects(
      manager().getOrCreateShape({ schema: "public", table: "gen", replica: "default", where: "id > 0" }),
      (err: unknown) => {
        assert.ok(err instanceof ShapeValidationError);
        assert.equal(err.field, "columns");
        assert.match(err.message, /"g" is generated/);
        assert.match(err.message, /columns=id,a/);
        return true;
      }
    );
  });

  it("refuses a where clause on a generated column, even when the column is not returned", async () => {
    await assert.rejects(
      manager().getOrCreateShape({ schema: "public", table: "gen", replica: "default", columns: ["id", "a"], where: "g > 30" }),
      (err: unknown) => err instanceof ShapeValidationError && err.field === "where"
    );
  });

  it("serves a shape that leaves the generated column out", async () => {
    const shape = await manager().getOrCreateShape({
      schema: "public",
      table: "gen",
      replica: "default",
      columns: ["id", "a"],
      where: "a > 0",
    });
    assert.deepEqual([...clientRows(changesOf(shape)).values()], [{ id: "1", a: "10" }]);
  });
});

describe("a subquery over a table with generated columns (#112)", () => {
  const teams: RelationInfo = {
    oid: 64000,
    schema: "public",
    table: "teams",
    replicaIdentity: "f",
    relkind: "r",
    columns: [int4("id", { isKey: true, pkIndex: 0, notNull: true }), int4("size"), int4("double_size", { isGenerated: true })],
  };
  const members: RelationInfo = {
    oid: 64001,
    schema: "public",
    table: "members",
    replicaIdentity: "f",
    relkind: "r",
    columns: [int4("id", { isKey: true, pkIndex: 0, notNull: true }), int4("team_id")],
  };
  const provider = () =>
    providerFor(
      { teams, members },
      { teams: [{ id: "1", size: "3", double_size: "6" }], members: [{ id: "10", team_id: "1" }, { id: "11", team_id: "2" }] }
    );
  const def = { schema: "public", table: "members", where: "team_id IN (SELECT id FROM teams WHERE size > 0)", replica: "default" as const };

  it("is served, and its dependency shape leaves the unused generated column out", async () => {
    const manager = new ShapeManager({ store: new MemoryShapeLogStore(), snapshotProvider: provider() });
    const shape = await manager.getOrCreateShape(def);
    assert.deepEqual([...clientRows(changesOf(shape)).values()], [{ id: "10", team_id: "1" }]);
    const dep = manager.getActiveShapeByDefinition({
      schema: "public",
      table: "teams",
      where: "size > 0",
      replica: "full",
      columns: ["id", "size"],
    });
    assert.ok(dep, "the dependency shape lists its columns");
  });

  it("keeps the shape across a restart", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "electric-table-kinds-"));
    const file = path.join(dir, "shapes.sqlite");
    try {
      const store1 = new SqliteShapeLogStore(file);
      const manager1 = new ShapeManager({ store: store1, snapshotProvider: provider(), stackId: "tk" });
      const before = await manager1.getOrCreateShape(def);
      store1.setLastAppliedLsn(100n);
      store1.close();

      const store2 = new SqliteShapeLogStore(file);
      try {
        const manager2 = new ShapeManager({ store: store2, snapshotProvider: provider(), stackId: "tk" });
        assert.ok(manager2.getShapeByHandle(before.handle), "the outer shape was rehydrated, not dropped");
      } finally {
        store2.close();
      }
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("catalog reads against Postgres (#112)", { skip: !(await probeLivePostgres()) }, () => {
  const T = `tk112_${process.pid}`;
  let admin: PostgresWireClient;
  let provider: PostgresSnapshotProvider;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL);
    await admin.connect();
    provider = new PostgresSnapshotProvider(LIVE_PG_URL);
    await admin.query(`CREATE TABLE ${T}_gen (id int PRIMARY KEY, a int, g int GENERATED ALWAYS AS (a * 2) STORED)`);
    await admin.query(`CREATE TABLE ${T}_inh (id int PRIMARY KEY, val text)`);
    await admin.query(`CREATE TABLE ${T}_kid (extra text) INHERITS (${T}_inh)`);
    await admin.query(`CREATE UNLOGGED TABLE ${T}_unl (id int PRIMARY KEY)`);
  });

  after(async () => {
    await admin.query(`DROP TABLE IF EXISTS ${T}_gen, ${T}_inh CASCADE`).catch(() => {});
    await admin.query(`DROP TABLE IF EXISTS ${T}_unl`).catch(() => {});
    await admin.close().catch(() => {});
    await provider.close?.();
  });

  it("marks generated columns", async () => {
    const rel = await provider.getRelationInfo("public", `${T}_gen`);
    assert.deepEqual(
      rel!.columns.map((c) => [c.name, c.isGenerated === true]),
      [["id", false], ["a", false], ["g", true]]
    );
  });

  it("lists the tables that inherit from a plain table", async () => {
    const rel = await provider.getRelationInfo("public", `${T}_inh`);
    assert.deepEqual(rel!.children?.map((c) => c.table), [`${T}_kid`]);
    const kid = await provider.getRelationInfo("public", `${T}_kid`);
    assert.equal(kid!.parent?.table, `${T}_inh`);
    const plain = await provider.getRelationInfo("public", `${T}_gen`);
    assert.equal(plain!.children, undefined);
  });

  it("marks tables Postgres cannot publish", async () => {
    assert.equal((await provider.getRelationInfo("public", `${T}_unl`))!.notSyncable, "unlogged");
    assert.equal((await provider.getRelationInfo("pg_catalog", "pg_authid"))!.notSyncable, "system");
    assert.equal((await provider.getRelationInfo("public", `${T}_gen`))!.notSyncable, undefined);
  });

  it("knows whether the publication sends generated columns", async () => {
    const ver = Number((await admin.query("SHOW server_version_num"))[0]!.rows[0]!.server_version_num);
    const name = `${T}_pub`;
    await admin.query(
      ver >= 180000 ? `CREATE PUBLICATION ${name} WITH (publish_generated_columns = stored)` : `CREATE PUBLICATION ${name}`
    );
    try {
      assert.equal(await provider.publicationPublishesGeneratedColumns(name), ver >= 180000);
    } finally {
      await admin.query(`DROP PUBLICATION ${name}`);
    }
  });
});
