/**
 * Review of PR #24 (ALTER TABLE ... RENAME handling): a table that is dropped or
 * renamed away and then created again under the same name is a different table
 * with a new OID. Shapes built on the old table must be invalidated, as upstream
 * Electric does, instead of receiving the new table's changes on top of old rows.
 */
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { PgOutputTransactionAssembler } from "../src/pg/ingestor.ts";
import type { PgOutputMessage } from "../src/pg/pgoutput.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { RelationInfo, SnapshotProvider } from "../src/types.ts";

const OLD_OID = 3001;
const NEW_OID = 4002;

const itemsRel: RelationInfo = {
  oid: OLD_OID,
  schema: "public",
  table: "items",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "label", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

const relationMsg = (oid: number, name: string): PgOutputMessage => ({
  tag: "relation",
  relationOid: oid,
  namespace: "public",
  relationName: name,
  replicaIdentity: "f",
  columns: [
    { flags: 1, name: "id", typeOid: 23, typeMod: -1 },
    { flags: 1, name: "label", typeOid: 25, typeMod: -1 },
  ],
});

async function insertTx(
  assembler: PgOutputTransactionAssembler,
  oid: number,
  lsn: bigint,
  id: string
): Promise<void> {
  await assembler.pushMessage({ tag: "begin", finalLsn: lsn, commitTimestampUs: 0n, xid: Number(lsn) });
  await assembler.pushMessage({
    tag: "insert",
    relationOid: oid,
    newTuple: [
      { kind: "text", value: id },
      { kind: "text", value: `row ${id}` },
    ],
  });
  await assembler.pushMessage({
    tag: "commit",
    flags: 0,
    commitLsn: lsn,
    endLsn: lsn + 8n,
    commitTimestampUs: 0n,
  });
}

function setup() {
  // `catalog.oid` is what Postgres currently has under the name "items".
  const catalog = { oid: OLD_OID };
  const provider: SnapshotProvider = {
    async queryTableSnapshot() {
      return {
        relation: { ...itemsRel, oid: catalog.oid },
        lsn: 10n,
        rows: catalog.oid === OLD_OID ? [{ id: "1", label: "old table row" }] : [],
      };
    },
  };
  const manager = new ShapeManager({ store: new SqliteShapeLogStore(":memory:"), snapshotProvider: provider });
  // Wired the same way as the replication loop in src/http/server.ts.
  const assembler = new PgOutputTransactionAssembler({
    onRelation: (rel) => manager.handleObservedRelation(rel),
    onTransaction: async (tx) => {
      await manager.applyTransaction(tx);
    },
    onSchemaChange: (evt) => manager.handleSchemaChange(evt),
  });
  return { manager, assembler, catalog };
}

describe("A table recreated under the same name invalidates shapes on the old table", () => {
  it("DROP TABLE + CREATE TABLE (new OID, same name)", async () => {
    const { manager, assembler, catalog } = setup();
    const shape = await manager.getOrCreateShape({ schema: "public", table: "items", replica: "default" });
    manager.attachAssembler(assembler);

    // Sanity: changes for the original table reach the shape.
    await assembler.pushMessage(relationMsg(OLD_OID, "items"));
    await insertTx(assembler, OLD_OID, 100n, "2");
    assert.equal(shape.isInvalidated, false);
    assert.equal(shape.readAfter("-1", 100)!.entries.length, 2);

    // The first change of the recreated table announces a new OID for "items".
    catalog.oid = NEW_OID;
    await assembler.pushMessage(relationMsg(NEW_OID, "items"));
    await insertTx(assembler, NEW_OID, 200n, "1");

    assert.equal(
      shape.isInvalidated,
      true,
      "the shape still holds the dropped table's rows and now also takes the new table's changes"
    );
    assert.equal(assembler.getRelationByName("public", "items")!.oid, NEW_OID);
  });

  it("ALTER TABLE items RENAME TO items_old + CREATE TABLE items", async () => {
    const { manager, assembler, catalog } = setup();
    const shape = await manager.getOrCreateShape({ schema: "public", table: "items", replica: "default" });
    manager.attachAssembler(assembler);
    await assembler.pushMessage(relationMsg(OLD_OID, "items"));

    // Only the new table is written to, so no Relation message carries the rename.
    catalog.oid = NEW_OID;
    await assembler.pushMessage(relationMsg(NEW_OID, "items"));
    await insertTx(assembler, NEW_OID, 200n, "7");
    assert.equal(shape.isInvalidated, true);

    // A later write to the renamed table must not invalidate the new "items" shape.
    const fresh = await manager.getOrCreateShape({ schema: "public", table: "items", replica: "default" });
    assert.notEqual(fresh.handle, shape.handle);
    await assembler.pushMessage(relationMsg(OLD_OID, "items_old"));
    await insertTx(assembler, OLD_OID, 300n, "8");
    assert.equal(fresh.isInvalidated, false, "the rename of the old table hit the new table's shape");
  });

  it("re-sending the same relation does not invalidate anything", async () => {
    const { manager, assembler } = setup();
    const shape = await manager.getOrCreateShape({ schema: "public", table: "items", replica: "default" });
    manager.attachAssembler(assembler);
    await assembler.pushMessage(relationMsg(OLD_OID, "items"));
    await assembler.pushMessage(relationMsg(OLD_OID, "items"));
    await insertTx(assembler, OLD_OID, 100n, "2");
    assert.equal(shape.isInvalidated, false);
  });
});
