/**
 * Under REPLICA IDENTITY FULL pgoutput flags every column as part of the key. For a table
 * the catalog says has no primary key, taking those flags makes the whole row a unique key:
 * duplicate rows collapse into one, and `SchemaWatcher` takes the changed columns for a
 * schema change and drops everything built on the table.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { PgOutputTransactionAssembler } from "../src/pg/ingestor.ts";
import type { PgOutputMessage } from "../src/pg/pgoutput.ts";
import { compareWithCatalog } from "../src/pg/schema-watcher.ts";
import type { RelationInfo } from "../src/types.ts";

/** public.t (a int, b int), replica identity full, every column flagged. */
const relationMessage: PgOutputMessage = {
  tag: "relation",
  relationOid: 7,
  namespace: "public",
  relationName: "t",
  replicaIdentity: "f",
  columns: ["a", "b"].map((name) => ({ flags: 1, name, typeOid: 23, typeMod: -1 })),
};

function catalogRelation(keys: string[]): RelationInfo {
  return {
    oid: 7,
    schema: "public",
    table: "t",
    replicaIdentity: "f",
    columns: ["a", "b"].map((name) => ({
      name,
      typeOid: 23,
      typeName: "int4",
      typeMod: -1,
      isKey: keys.includes(name),
      dimensions: 0,
      isBuiltinType: true,
    })),
  };
}

async function keysAfterRelationMessage(known: RelationInfo) {
  let schemaChanges = 0;
  const assembler = new PgOutputTransactionAssembler({
    onSchemaChange: async () => {
      schemaChanges++;
    },
  });
  assembler.seedRelation(known);
  await assembler.pushMessage(relationMessage);
  const now = assembler.getRelation(7)!;
  const { oid, schema, table, columns } = known;
  assert.equal(compareWithCatalog(now, { oid, schema, table, columns }), null, "still as in the catalog");
  const keys = now.columns.filter((c) => c.isKey).map((c) => c.name);
  return { keys, schemaChanges };
}

describe("key columns after a Relation message (REPLICA IDENTITY FULL)", () => {
  it("a table without a primary key stays without one", async () => {
    assert.deepEqual(await keysAfterRelationMessage(catalogRelation([])), { keys: [], schemaChanges: 0 });
  });

  it("a table with a primary key keeps it", async () => {
    assert.deepEqual(await keysAfterRelationMessage(catalogRelation(["a"])), { keys: ["a"], schemaChanges: 0 });
    assert.deepEqual(await keysAfterRelationMessage(catalogRelation(["a", "b"])), { keys: ["a", "b"], schemaChanges: 0 });
  });
});
