/**
 * A sync shape whose WHERE has a subquery runs through the live SQL circuit, which holds
 * typed values (exact numerics, floats, JSON documents with exact numbers). What reaches
 * the client must still be the text Postgres prints for each value: `1.50` stays `1.50`,
 * a row key is built from that text, and a long number inside a JSON document keeps
 * every digit and stays a number.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { createElectricHttpHandler } from "../src/http/handler.ts";
import { LiveQueryManager } from "../src/live/live-query-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type {
  RelationInfo,
  RowData,
  ShapeDefinition,
  SnapshotProvider,
  TableSnapshot,
} from "../src/types.ts";

const tagsRel: RelationInfo = {
  oid: 3002,
  schema: "public",
  table: "tags",
  replicaIdentity: "f",
  columns: [
    { name: "v", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
  ],
};

/** numeric primary key, numeric, numeric[] and float8 columns. */
const pricesRel: RelationInfo = {
  oid: 3001,
  schema: "public",
  table: "prices",
  replicaIdentity: "f",
  columns: [
    { name: "pk", typeOid: 1700, typeName: "numeric", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "v", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "n", typeOid: 1700, typeName: "numeric", typeMod: -1, isKey: false },
    { name: "na", typeOid: 1231, typeName: "numeric", typeMod: -1, isKey: false, dimensions: 1 },
    { name: "f", typeOid: 701, typeName: "float8", typeMod: -1, isKey: false },
  ],
};

/** No numeric column: floats and JSON documents only. */
const docsRel: RelationInfo = {
  oid: 3003,
  schema: "public",
  table: "docs",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "v", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "f", typeOid: 701, typeName: "float8", typeMod: -1, isKey: false },
    { name: "r", typeOid: 700, typeName: "float4", typeMod: -1, isKey: false },
    { name: "fa", typeOid: 1022, typeName: "float8", typeMod: -1, isKey: false, dimensions: 1 },
    { name: "big", typeOid: 20, typeName: "int8", typeMod: -1, isKey: false },
    { name: "jb", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false, dimensions: 0 },
    { name: "ja", typeOid: 3807, typeName: "jsonb", typeMod: -1, isKey: false, dimensions: 1 },
  ],
};

function provider(
  data: Record<string, { relation: RelationInfo; rows: RowData[] }>
): SnapshotProvider {
  return {
    async getRelationInfo(schema: string, table: string) {
      return data[`${schema}.${table}`]?.relation ?? null;
    },
    async queryTableSnapshot(def: ShapeDefinition): Promise<TableSnapshot> {
      const entry = data[`${def.schema}.${def.table}`];
      if (!entry) throw new Error(`Unknown table ${def.schema}.${def.table}`);
      return {
        relation: entry.relation,
        lsn: 100n,
        pgSnapshot: { xmin: 10n, xmax: 10n, xipList: [] },
        rows: entry.rows.map((r) => ({ ...r })),
      };
    },
  };
}

type Message = { key?: string; value?: RowData; headers: Record<string, unknown> };

/** Reads a shape from `offset` and returns its change messages with the next position. */
async function read(
  handler: (req: Request) => Promise<Response>,
  table: string,
  where: string,
  position?: { handle: string; offset: string }
): Promise<{ changes: Message[]; handle: string; offset: string }> {
  const params = new URLSearchParams({ table, where, offset: position?.offset ?? "-1" });
  if (position) params.set("handle", position.handle);
  const res = await handler(new Request(`http://localhost/v1/shape?${params}`));
  const text = await res.text();
  assert.equal(res.status, 200, text);
  const messages = JSON.parse(text) as Message[];
  return {
    changes: messages.filter((m) => m.key !== undefined),
    handle: res.headers.get("electric-handle")!,
    offset: res.headers.get("electric-offset")!,
  };
}

function byKey(changes: Message[]): Map<string, Message> {
  return new Map(changes.map((m) => [m.key!, m]));
}

describe("sync shapes on the live SQL circuit send the text Postgres prints", () => {
  const where = "v IN (SELECT v FROM tags)";

  it("keeps numeric scale in values and row keys, through updates, deletes and move-outs", async () => {
    const rows: RowData[] = [
      { pk: "1.50", v: "a", n: "1.50", na: "{1.50,2.0}", f: "1e+20" },
      { pk: "2.0", v: "b", n: "0.000", na: "{}", f: "0.1" },
      { pk: "12345678901234567890.10", v: "c", n: "1000000000000000000000000000000", na: null, f: "-0" },
      { pk: "0.0000000001", v: "d", n: "NaN", na: "{NaN}", f: "1e-07" },
    ];
    const store = new SqliteShapeLogStore(":memory:");
    const liveQueryManager = new LiveQueryManager({
      store,
      snapshotProvider: provider({
        "public.prices": { relation: pricesRel, rows },
        "public.tags": {
          relation: tagsRel,
          rows: [{ v: "a" }, { v: "b" }, { v: "c" }, { v: "d" }],
        },
      }),
    });
    const handler = createElectricHttpHandler({ liveQueryManager });
    try {
      const first = await read(handler, "prices", where);
      const initial = byKey(first.changes);
      assert.equal(initial.size, rows.length);
      for (const row of rows) {
        const message = initial.get(`"public"."prices"/"${row.pk}"`);
        assert.ok(message, `no row under the key for pk ${row.pk}`);
        assert.equal(message.headers.operation, "insert");
        assert.deepEqual(message.value, row);
      }

      await liveQueryManager.applyTransaction({
        xid: 21,
        lsn: 300n,
        commitTimestampUs: 0n,
        changes: [
          {
            kind: "update",
            relation: pricesRel,
            oldRow: { ...rows[0]! },
            keyRow: { pk: "1.50" },
            newRow: { ...rows[0]!, n: "1.60" },
            unchangedToastColumns: new Set(),
          },
          // Deleted in the table: the delete names the key the insert used.
          { kind: "delete", relation: pricesRel, oldRow: { ...rows[2]! }, keyRow: { pk: rows[2]!.pk } },
          // Leaves through the subquery.
          { kind: "delete", relation: tagsRel, oldRow: { v: "d" }, keyRow: { v: "d" } },
        ],
      });

      const second = await read(handler, "prices", where, first);
      const changed = byKey(second.changes);
      assert.deepEqual([...changed.keys()].sort(), [
        '"public"."prices"/"0.0000000001"',
        '"public"."prices"/"1.50"',
        '"public"."prices"/"12345678901234567890.10"',
      ]);
      const update = changed.get('"public"."prices"/"1.50"')!;
      assert.equal(update.headers.operation, "update");
      assert.deepEqual(update.value, { pk: "1.50", n: "1.60" });
      for (const pk of ["12345678901234567890.10", "0.0000000001"]) {
        const gone = changed.get(`"public"."prices"/"${pk}"`)!;
        assert.equal(gone.headers.operation, "delete");
        assert.deepEqual(gone.value, { pk });
      }
    } finally {
      liveQueryManager.close();
      store.close();
    }
  });

  it("prints floats as Postgres does and keeps long numbers in JSON documents exact", async () => {
    const rows: RowData[] = [
      {
        id: "1", v: "a", f: "9.007199254740992e+15", r: "0.1", fa: "{Infinity,-Infinity,-0,1e-07}",
        big: "9223372036854775807",
        jb: '{"a": 9007199254740993, "b": [1.5, 12345678901234567890.123]}',
        ja: '{"{\\"x\\": 9007199254740993}",1,"null"}',
      },
      {
        id: "2", v: "b", f: "1.2345678901234568e+20", r: "3.4028235e+38", fa: "{}",
        big: "-9223372036854775808",
        jb: `1${"0".repeat(400)}`,
        ja: null,
      },
    ];
    const store = new SqliteShapeLogStore(":memory:");
    const liveQueryManager = new LiveQueryManager({
      store,
      snapshotProvider: provider({
        "public.docs": { relation: docsRel, rows },
        "public.tags": { relation: tagsRel, rows: [{ v: "a" }, { v: "b" }] },
      }),
    });
    const handler = createElectricHttpHandler({ liveQueryManager });
    try {
      const first = await read(handler, "docs", where);
      const initial = byKey(first.changes);
      const one = initial.get('"public"."docs"/"1"')!.value!;
      const two = initial.get('"public"."docs"/"2"')!.value!;
      for (const [got, want] of [[one, rows[0]!], [two, rows[1]!]] as const) {
        for (const column of ["id", "v", "f", "r", "fa", "big"]) {
          assert.equal(got[column], want[column], column);
        }
      }
      // Documents are written without Postgres' spaces, as before; their numbers are whole.
      assert.equal(one.jb, '{"a":9007199254740993,"b":[1.5,12345678901234567890.123]}');
      assert.equal(one.ja, '{"{\\"x\\":9007199254740993}",1,"null"}');
      assert.equal(two.jb, `1${"0".repeat(400)}`);
      assert.equal(two.ja, null);

      await liveQueryManager.applyTransaction({
        xid: 31,
        lsn: 300n,
        commitTimestampUs: 0n,
        changes: [
          {
            kind: "update",
            relation: docsRel,
            oldRow: { ...rows[0]! },
            keyRow: { id: "1" },
            newRow: { ...rows[0]!, f: "3.3333333333333334e-08", jb: '{"a": 9007199254740995}' },
            unchangedToastColumns: new Set(),
          },
        ],
      });
      const second = await read(handler, "docs", where, first);
      assert.equal(second.changes.length, 1);
      assert.equal(second.changes[0]!.headers.operation, "update");
      assert.deepEqual(second.changes[0]!.value, {
        id: "1",
        f: "3.3333333333333334e-08",
        jb: '{"a":9007199254740995}',
      });
    } finally {
      liveQueryManager.close();
      store.close();
    }
  });

  it("sends an update when a value is only written another way", async () => {
    // 1.50 and 1.5 compare equal and are different text: the client must get the new text.
    const rows: RowData[] = [
      { pk: "1", v: "a", n: "1.50", na: "{1.50}", f: "0" },
      { pk: "2", v: "b", n: "7", na: null, f: "1" },
    ];
    const store = new SqliteShapeLogStore(":memory:");
    const liveQueryManager = new LiveQueryManager({
      store,
      snapshotProvider: provider({
        "public.prices": { relation: pricesRel, rows },
        "public.tags": { relation: tagsRel, rows: [{ v: "a" }, { v: "b" }] },
      }),
    });
    const handler = createElectricHttpHandler({ liveQueryManager });
    try {
      const first = await read(handler, "prices", where);
      assert.equal(first.changes.length, 2);
      await liveQueryManager.applyTransaction({
        xid: 41,
        lsn: 300n,
        commitTimestampUs: 0n,
        changes: [
          {
            kind: "update",
            relation: pricesRel,
            oldRow: { ...rows[0]! },
            keyRow: { pk: "1" },
            newRow: { ...rows[0]!, n: "1.5", na: "{1.500}", f: "-0" },
            unchangedToastColumns: new Set(),
          },
        ],
      });
      const second = await read(handler, "prices", where, first);
      assert.equal(second.changes.length, 1);
      assert.equal(second.changes[0]!.key, '"public"."prices"/"1"');
      assert.equal(second.changes[0]!.headers.operation, "update");
      assert.deepEqual(second.changes[0]!.value, { pk: "1", n: "1.5", na: "{1.500}", f: "-0" });
    } finally {
      liveQueryManager.close();
      store.close();
    }
  });
});
