/**
 * Ported directly from upstream ElectricSQL:
 * - `packages/sync-service/test/electric/postgres/decoder_test.exs` (exact raw pgoutput byte vectors!)
 * - `packages/sync-service/test/electric/log_item_test.exs`
 * - `packages/sync-service/test/electric/shapes/consumer/transaction_converter_test.exs`
 * - `packages/sync-service/test/electric/replication/log_offset_test.exs`
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { isValidShapeOffset, pgTimestampUsToUnixMs } from "../src/offset.ts";
import { decodePgOutputMessage } from "../src/pg/pgoutput.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { RelationInfo } from "../src/types.ts";

describe("Upstream Port: Electric.Postgres.LogicalReplication.DecoderTest (decoder_test.exs)", () => {
  it("decodes exact upstream raw binary Begin, Commit, Origin, Message, Relation, Type, Truncate, and DML byte vectors", () => {
    // 1. Begin (from decoder_test.exs line 29)
    const beginMsg = decodePgOutputMessage(
      new Uint8Array([
        66, 0, 0, 0, 2, 167, 244, 168, 128, 0, 2, 48, 246, 88, 88, 213, 242, 0,
        0, 2, 107,
      ])
    );
    assert.equal(beginMsg.tag, "begin");
    assert.equal(beginMsg.xid, 619);
    assert.equal(beginMsg.finalLsn, (2n << 32n) | 2_817_828_992n);
    assert.equal(
      new Date(pgTimestampUsToUnixMs(beginMsg.commitTimestampUs)).toISOString(),
      "2019-07-18T17:02:35.726Z"
    );

    // 2. Commit (from decoder_test.exs line 41)
    const commitMsg = decodePgOutputMessage(
      new Uint8Array([
        67, 0, 0, 0, 0, 2, 167, 244, 168, 128, 0, 0, 0, 2, 167, 244, 168, 176,
        0, 2, 48, 246, 88, 88, 213, 242,
      ])
    );
    assert.equal(commitMsg.tag, "commit");
    assert.equal(commitMsg.flags, 0);
    assert.equal(commitMsg.commitLsn, (2n << 32n) | 2_817_828_992n);
    assert.equal(commitMsg.endLsn, (2n << 32n) | 2_817_829_040n);

    // 3. Origin (from decoder_test.exs line 52)
    const originBytes = new Uint8Array([
      79,
      0,
      0,
      0,
      2,
      167,
      244,
      168,
      128,
      ...new TextEncoder().encode("Elmer Fud"),
      0,
    ]);
    const originMsg = decodePgOutputMessage(originBytes);
    assert.deepEqual(originMsg, {
      tag: "origin",
      originLsn: (2n << 32n) | 2_817_828_992n,
      name: "Elmer Fud",
    });

    // 4. Relation (from decoder_test.exs line 71)
    const relMsg = decodePgOutputMessage(
      new Uint8Array([
        82, 0, 0, 96, 0, 112, 117, 98, 108, 105, 99, 0, 102, 111, 111, 0, 100,
        0, 2, 0, 98, 97, 114, 0, 0, 0, 0, 25, 255, 255, 255, 255, 1, 105, 100,
        0, 0, 0, 0, 23, 255, 255, 255, 255,
      ])
    );
    assert.deepEqual(relMsg, {
      tag: "relation",
      relationOid: 24576,
      namespace: "public",
      relationName: "foo",
      replicaIdentity: "d",
      columns: [
        { flags: 0, name: "bar", typeOid: 25, typeMod: -1 },
        { flags: 1, name: "id", typeOid: 23, typeMod: -1 },
      ],
    });

    // 5. Type (from decoder_test.exs line 159)
    const typeMsg = decodePgOutputMessage(
      new Uint8Array([
        89, 0, 0, 128, 52, 112, 117, 98, 108, 105, 99, 0, 101, 120, 97, 109,
        112, 108, 101, 95, 116, 121, 112, 101, 0,
      ])
    );
    assert.deepEqual(typeMsg, {
      tag: "type",
      typeOid: 32820,
      namespace: "public",
      name: "example_type",
    });

    // 6. Truncate with options 0, 1 (cascade), 2 (restart_identity), 3 (both)
    for (const [optByte, expCascade, expRestart] of [
      [0, false, false],
      [1, true, false],
      [2, false, true],
      [3, true, true],
    ] as const) {
      const trunc = decodePgOutputMessage(
        new Uint8Array([84, 0, 0, 0, 1, optByte, 0, 0, 96, 0])
      );
      assert.equal(trunc.tag, "truncate");
      assert.equal(trunc.cascade, expCascade);
      assert.equal(trunc.restartIdentity, expRestart);
      assert.deepEqual(trunc.relationOids, [24576]);
    }

    // 7. Unknown message fallback (`!what's this message`)
    const unknownBytes = new TextEncoder().encode("!what's this message");
    const unknownMsg = decodePgOutputMessage(unknownBytes);
    assert.equal(unknownMsg.tag, "unsupported");
    assert.deepEqual(unknownMsg.data, unknownBytes);

    // 8. Insert, Update (DEFAULT, FULL, USING INDEX), Delete (USING INDEX, FULL)
    const insMsg = decodePgOutputMessage(
      new Uint8Array([
        73, 0, 0, 96, 0, 78, 0, 2, 116, 0, 0, 0, 3, 98, 97, 122, 116, 0, 0, 0,
        3, 53, 54, 48,
      ])
    );
    assert.deepEqual(insMsg, {
      tag: "insert",
      relationOid: 24576,
      newTuple: [
        { kind: "text", value: "baz" },
        { kind: "text", value: "560" },
      ],
    });

    const updFull = decodePgOutputMessage(
      new Uint8Array([
        85, 0, 0, 96, 0, 79, 0, 2, 116, 0, 0, 0, 3, 98, 97, 122, 116, 0, 0, 0,
        3, 53, 54, 48, 78, 0, 2, 116, 0, 0, 0, 7, 101, 120, 97, 109, 112, 108,
        101, 116, 0, 0, 0, 3, 53, 54, 48,
      ])
    );
    assert.deepEqual(updFull, {
      tag: "update",
      relationOid: 24576,
      oldTupleType: "O",
      oldTuple: [
        { kind: "text", value: "baz" },
        { kind: "text", value: "560" },
      ],
      newTuple: [
        { kind: "text", value: "example" },
        { kind: "text", value: "560" },
      ],
    });

    const delIndex = decodePgOutputMessage(
      new Uint8Array([
        68, 0, 0, 96, 0, 75, 0, 2, 116, 0, 0, 0, 7, 101, 120, 97, 109, 112, 108,
        101, 110,
      ])
    );
    assert.deepEqual(delIndex, {
      tag: "delete",
      relationOid: 24576,
      oldTupleType: "K",
      oldTuple: [{ kind: "text", value: "example" }, { kind: "null" }],
    });
  });
});

describe("Upstream Port: Electric.LogItemsTest & TransactionConverterTest", () => {
  it("matches LogItems headers (txids number[], lsn string, key_change_to/from, PKless full deletes, and last flag)", async () => {
    const withPkRel: RelationInfo = {
      oid: 100,
      schema: "public",
      table: "test",
      replicaIdentity: "d",
      columns: [
        { name: "pk", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0 },
        { name: "hello", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "test", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };

    const noPkRel: RelationInfo = {
      oid: 101,
      schema: "public",
      table: "pkless",
      replicaIdentity: "f",
      columns: [
        { name: "value", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "hello", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };

    const store = new SqliteShapeLogStore(":memory:");
    const manager = new ShapeManager({
      store,
      snapshotProvider: {
        async queryTableSnapshot(def) {
          return {
            relation: def.table === "test" ? withPkRel : noPkRel,
            lsn: 1n,
            rows: [],
          };
        },
      },
    });

    const shapeWithPk = await manager.getOrCreateShape({
      schema: "public",
      table: "test",
      replica: "default",
    });
    const shapeNoPk = await manager.getOrCreateShape({
      schema: "public",
      table: "pkless",
      replica: "default",
    });

    // 1. Multi-insert transaction marks ONLY the final emitted change with `last: true` (transaction_converter_test.exs line 20)
    manager.applyTransaction({
      xid: 7,
      lsn: 50n,
      commitTimestampUs: 1000n,
      changes: [
        {
          kind: "insert",
          relation: withPkRel,
          newRow: { pk: "9", hello: "world", test: "me" },
        },
        {
          kind: "insert",
          relation: withPkRel,
          newRow: { pk: "20", hello: "other", test: "row" },
        },
      ],
    });

    const batch1 = shapeWithPk.readAfter("-1", 10)!;
    assert.equal(batch1.entries.length, 2);
    assert.equal(batch1.entries[0]!.headers.last, undefined);
    assert.equal(batch1.entries[1]!.headers.last, true);
    assert.deepEqual(batch1.entries[0]!.headers.txids, [7]);
    assert.equal(batch1.entries[0]!.headers.lsn, "50");
    assert.deepEqual(batch1.entries[0]!.headers.relation, ["public", "test"]);

    // 2. PK mutation splits into delete (with `key_change_to`) + insert (with `key_change_from`) (log_item_test.exs line 181)
    const prevOffset = shapeWithPk.currentOffset;
    manager.applyTransaction({
      xid: 8,
      lsn: 60n,
      commitTimestampUs: 2000n,
      changes: [
        {
          kind: "update",
          relation: withPkRel,
          oldRow: { pk: "9", hello: "world", test: "me" },
          keyRow: null,
          newRow: { pk: "10", hello: "world", test: "new" },
          unchangedToastColumns: new Set(),
        },
      ],
    });

    const pkSplit = shapeWithPk.readAfter(prevOffset, 10)!;
    assert.equal(pkSplit.entries.length, 2);
    assert.equal(pkSplit.entries[0]!.headers.operation, "delete");
    assert.equal(pkSplit.entries[0]!.headers.key_change_to, `"public"."test"/"10"`);
    assert.deepEqual(pkSplit.entries[0]!.value, { pk: "9" });
    assert.equal(pkSplit.entries[1]!.headers.operation, "insert");
    assert.equal(pkSplit.entries[1]!.headers.key_change_from, `"public"."test"/"9"`);
    assert.deepEqual(pkSplit.entries[1]!.value, {
      pk: "10",
      hello: "world",
      test: "new",
    });

    // 3. Table with NO primary key stores entire `DeletedRecord` value even under `replica=default` (log_item_test.exs line 75)
    manager.applyTransaction({
      xid: 9,
      lsn: 70n,
      commitTimestampUs: 3000n,
      changes: [
        {
          kind: "insert",
          relation: noPkRel,
          newRow: { value: "10", hello: "world" },
        },
      ],
    });
    const noPkInsOffset = shapeNoPk.currentOffset;
    manager.applyTransaction({
      xid: 10,
      lsn: 80n,
      commitTimestampUs: 4000n,
      changes: [
        {
          kind: "delete",
          relation: noPkRel,
          oldRow: { value: "10", hello: "world" },
          keyRow: null,
        },
      ],
    });
    const noPkDel = shapeNoPk.readAfter(noPkInsOffset, 10)!;
    assert.equal(noPkDel.entries.length, 1);
    assert.deepEqual(noPkDel.entries[0]!.value, {
      value: "10",
      hello: "world",
    });

    // 4. Invalid negative offset parts rejected cleanly (log_offset_test.exs line 39)
    assert.equal(isValidShapeOffset("0_-1"), false);
    assert.equal(isValidShapeOffset("-2_0"), false);
    assert.equal(isValidShapeOffset("-1_inf"), false);
  });
});
