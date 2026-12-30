import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  PgOutputTransactionAssembler,
  type SchemaChangeEvent,
} from "../src/pg/ingestor.ts";
import {
  decodePgOutputMessage,
  encodePgOutputMessage,
  type PgOutputMessage,
} from "../src/pg/pgoutput.ts";

describe("pgoutput binary codec & transaction assembler", () => {
  it("keeps a leading U+FEFF in values, keys and names, as a snapshot does", () => {
    const text = (value: string) => ({ kind: "text" as const, value });
    const messages: PgOutputMessage[] = [
      {
        tag: "relation",
        relationOid: 1,
        namespace: "\uFEFFs",
        relationName: "\uFEFFt",
        replicaIdentity: "f",
        columns: [{ flags: 1, name: "\uFEFFid", typeOid: 25, typeMod: -1 }],
      },
      { tag: "insert", relationOid: 1, newTuple: [text("\uFEFFk")] },
      {
        tag: "update",
        relationOid: 1,
        oldTupleType: "O",
        oldTuple: [text("\uFEFFk")],
        newTuple: [text("\uFEFF")],
      },
      { tag: "delete", relationOid: 1, oldTupleType: "O", oldTuple: [text("\uFEFF\uFEFFk")] },
    ];
    for (const msg of messages) {
      assert.deepEqual(decodePgOutputMessage(encodePgOutputMessage(msg)), msg);
    }
  });

  it("round-trips every pgoutput message type byte-for-byte", () => {
    const messages: PgOutputMessage[] = [
      {
        tag: "begin",
        finalLsn: 0x16b3748n,
        commitTimestampUs: 786_543_210_000_000n,
        xid: 501,
      },
      {
        tag: "origin",
        originLsn: 0x1234n,
        name: "replica_eu",
      },
      {
        tag: "type",
        typeOid: 50001,
        namespace: "public",
        name: "task_status",
      },
      {
        tag: "relation",
        relationOid: 16384,
        namespace: "public",
        relationName: "tasks",
        replicaIdentity: "f",
        columns: [
          { flags: 1, name: "id", typeOid: 2950, typeMod: -1 },
          { flags: 0, name: "title", typeOid: 1043, typeMod: 104 }, // varchar(100)
          { flags: 0, name: "done", typeOid: 16, typeMod: -1 },
          { flags: 0, name: "status", typeOid: 50001, typeMod: -1 },
          { flags: 0, name: "tags", typeOid: 1009, typeMod: -1 }, // text[]
          { flags: 0, name: "blob", typeOid: 17, typeMod: -1 }, // bytea
        ],
      },
      {
        tag: "insert",
        relationOid: 16384,
        newTuple: [
          { kind: "text", value: "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11" },
          { kind: "text", value: "Ship slipstream-ts" },
          { kind: "text", value: "f" },
          { kind: "text", value: "in_progress" },
          { kind: "text", value: "{sync,postgres}" },
          { kind: "binary", bytes: new Uint8Array([0xde, 0xad, 0xbe, 0xef]) },
        ],
      },
      {
        tag: "update",
        relationOid: 16384,
        oldTupleType: "O",
        oldTuple: [
          { kind: "text", value: "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11" },
          { kind: "text", value: "Ship slipstream-ts" },
          { kind: "text", value: "f" },
          { kind: "text", value: "in_progress" },
          { kind: "text", value: "{sync,postgres}" },
          { kind: "null" },
        ],
        newTuple: [
          { kind: "text", value: "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11" },
          { kind: "unchanged" }, // TOASTed unchanged column!
          { kind: "text", value: "t" },
          { kind: "text", value: "completed" },
          { kind: "unchanged" },
          { kind: "null" },
        ],
      },
      {
        tag: "delete",
        relationOid: 16384,
        oldTupleType: "K",
        oldTuple: [
          { kind: "text", value: "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11" },
          { kind: "null" },
          { kind: "null" },
          { kind: "null" },
          { kind: "null" },
          { kind: "null" },
        ],
      },
      {
        tag: "truncate",
        options: 3,
        cascade: true,
        restartIdentity: true,
        relationOids: [16384],
      },
      {
        tag: "message",
        transactional: true,
        lsn: 0x16b3740n,
        prefix: "electric",
        content: new Uint8Array([1, 2, 3]),
      },
      {
        tag: "commit",
        flags: 0,
        commitLsn: 0x16b3748n,
        endLsn: 0x16b3750n,
        commitTimestampUs: 786_543_210_000_000n,
      },
    ];

    for (const msg of messages) {
      const encoded = encodePgOutputMessage(msg);
      const decoded = decodePgOutputMessage(encoded);
      assert.deepEqual(decoded, msg);
    }
  });

  it("assembles transactions, resolves custom types, reconstructs TOAST columns, and detects schema DDL changes", async () => {
    const schemaEvents: SchemaChangeEvent[] = [];
    const assembler = new PgOutputTransactionAssembler({
      onSchemaChange: (evt) => {
        schemaEvents.push(evt);
      },
    });

    await assembler.pushBinaryFrame(
      encodePgOutputMessage({
        tag: "type",
        typeOid: 60000,
        namespace: "public",
        name: "priority_enum",
      })
    );

    await assembler.pushBinaryFrame(
      encodePgOutputMessage({
        tag: "relation",
        relationOid: 20001,
        namespace: "public",
        relationName: "issues",
        replicaIdentity: "f",
        columns: [
          { flags: 1, name: "id", typeOid: 23, typeMod: -1 },
          { flags: 0, name: "body", typeOid: 25, typeMod: -1 },
          { flags: 0, name: "priority", typeOid: 60000, typeMod: -1 },
          { flags: 0, name: "active", typeOid: 16, typeMod: -1 },
        ],
      })
    );

    await assembler.pushBinaryFrame(
      encodePgOutputMessage({
        tag: "begin",
        finalLsn: 500n,
        commitTimestampUs: 1000n,
        xid: 77,
      })
    );

    await assembler.pushBinaryFrame(
      encodePgOutputMessage({
        tag: "update",
        relationOid: 20001,
        oldTupleType: "O",
        oldTuple: [
          { kind: "text", value: "10" },
          { kind: "text", value: "Huge TOASTed markdown document" },
          { kind: "text", value: "low" },
          { kind: "text", value: "f" },
        ],
        newTuple: [
          { kind: "text", value: "10" },
          { kind: "unchanged" },
          { kind: "text", value: "high" },
          { kind: "text", value: "t" },
        ],
      })
    );

    const committed = await assembler.pushBinaryFrame(
      encodePgOutputMessage({
        tag: "commit",
        flags: 0,
        commitLsn: 500n,
        endLsn: 508n,
        commitTimestampUs: 1000n,
      })
    );

    assert.ok(committed);
    assert.equal(committed.xid, 77);
    assert.equal(committed.lsn, 508n);
    assert.equal(committed.changes.length, 1);
    const upd = committed.changes[0]!;
    assert.equal(upd.kind, "update");
    assert.equal(upd.relation.columns[2]!.typeName, "priority_enum");
    // Unchanged TOAST column `body` recovered from oldTuple, boolean normalized to 'true'
    assert.equal(upd.newRow.body, "Huge TOASTed markdown document");
    assert.equal(upd.newRow.priority, "high");
    assert.equal(upd.newRow.active, "true");

    // Emit updated Relation with an added column (`ALTER TABLE issues ADD COLUMN assignee text`)
    await assembler.pushBinaryFrame(
      encodePgOutputMessage({
        tag: "relation",
        relationOid: 20001,
        namespace: "public",
        relationName: "issues",
        replicaIdentity: "f",
        columns: [
          { flags: 1, name: "id", typeOid: 23, typeMod: -1 },
          { flags: 0, name: "body", typeOid: 25, typeMod: -1 },
          { flags: 0, name: "priority", typeOid: 60000, typeMod: -1 },
          { flags: 0, name: "active", typeOid: 16, typeMod: -1 },
          { flags: 0, name: "assignee", typeOid: 25, typeMod: -1 },
        ],
      })
    );
    assert.equal(schemaEvents.length, 1);
    assert.equal(schemaEvents[0]!.current.columns.length, 5);
  });
});
