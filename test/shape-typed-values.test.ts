/**
 * A sync shape whose WHERE has a subquery runs through the live SQL circuit, which holds
 * typed values (exact numerics, floats, JSON documents with exact numbers). What reaches
 * the client must still be the text Postgres prints for each value: `1.50` stays `1.50`,
 * a row key is built from that text, and a long number inside a JSON document keeps
 * every digit and stays a number.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { createSlipstreamHttpHandler } from "../src/http/handler.ts";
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

/** uuid, time, bytea and array columns, which the engine holds as the text Postgres prints. */
const thingsRel: RelationInfo = {
  oid: 3004,
  schema: "public",
  table: "things",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "u", typeOid: 2950, typeName: "uuid", typeMod: -1, isKey: false },
    { name: "tm", typeOid: 1083, typeName: "time", typeMod: -1, isKey: false },
    { name: "by", typeOid: 17, typeName: "bytea", typeMod: -1, isKey: false },
    { name: "ta", typeOid: 1009, typeName: "text", typeMod: -1, isKey: false, dimensions: 1 },
    { name: "ia", typeOid: 1007, typeName: "int4", typeMod: -1, isKey: false, dimensions: 1 },
  ],
};

/** json, jsonb and array columns, whose text the engine does not write as Postgres does. */
const notesRel: RelationInfo = {
  oid: 3006,
  schema: "public",
  table: "notes",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "v", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "j", typeOid: 114, typeName: "json", typeMod: -1, isKey: false, dimensions: 0 },
    { name: "jb", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false, dimensions: 0 },
    { name: "ia", typeOid: 1007, typeName: "int4", typeMod: -1, isKey: false, dimensions: 1 },
    { name: "ba", typeOid: 1000, typeName: "bool", typeMod: -1, isKey: false, dimensions: 1 },
    { name: "ja", typeOid: 3807, typeName: "jsonb", typeMod: -1, isKey: false, dimensions: 1 },
    { name: "k", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
  ],
};

/** The same columns in a table without a primary key: every column is part of the row's key. */
const looseRel: RelationInfo = {
  oid: 3007,
  schema: "public",
  table: "loose",
  replicaIdentity: "f",
  columns: [
    { name: "v", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "j", typeOid: 114, typeName: "json", typeMod: -1, isKey: false, dimensions: 0 },
    { name: "k", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
  ],
};

const itemsRel: RelationInfo = {
  oid: 3005,
  schema: "public",
  table: "items",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "ref", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
  ],
};

/** A table read through a column list: `b` and `secret` stay outside it. */
function membersRel(replicaIdentity: "d" | "f"): RelationInfo {
  return {
    oid: replicaIdentity === "f" ? 3007 : 3006,
    schema: "public",
    table: "members",
    replicaIdentity,
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
      { name: "a", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      { name: "b", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      { name: "secret", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    ],
  };
}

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
  position?: { handle: string; offset: string },
  whereParams: Record<string, string> = {},
  extra: Record<string, string> = {}
): Promise<{ changes: Message[]; handle: string; offset: string; text: string }> {
  const params = new URLSearchParams({ table, where, offset: position?.offset ?? "-1", ...extra });
  if (position) params.set("handle", position.handle);
  for (const [number, value] of Object.entries(whereParams)) params.set(`params[${number}]`, value);
  const res = await handler(new Request(`http://localhost/v1/shape?${params}`));
  const text = await res.text();
  assert.equal(res.status, 200, text);
  const messages = JSON.parse(text) as Message[];
  return {
    text,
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
    const handler = createSlipstreamHttpHandler({ liveQueryManager });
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
    const handler = createSlipstreamHttpHandler({ liveQueryManager });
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
      // Documents arrive as Postgres wrote them, spaces included; their numbers are whole.
      assert.equal(one.jb, rows[0]!.jb);
      assert.equal(one.ja, rows[0]!.ja);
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
        jb: '{"a": 9007199254740995}',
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
    const handler = createSlipstreamHttpHandler({ liveQueryManager });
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

  it("sends JSON documents and arrays as Postgres wrote them, with or without a subquery", async () => {
    // Issue 314: the same rows arrived in another form once the shape had a subquery:
    // `{"b": 2,  "a": 1}` as `{"a":1,"b":2}`, `{{1,2},{3,4}}` as `{"{1,2}","{3,4}"}`,
    // `{t,f,NULL}` as `{true,false,NULL}`.
    const rows: RowData[] = [
      {
        id: "1", v: "a", j: '{"b": 2,  "a": 1}', jb: '{"a": 1.50, "b": 2}',
        ia: "{{1,2},{3,4}}", ba: "{t,f,NULL}", ja: '{"{\\"a\\": 1}"}', k: "0",
      },
      { id: "2", v: "b", j: '[1, 2.50, "x"]', jb: '"s"', ia: "[2:3]={1,2}", ba: "{}", ja: "{}", k: "0" },
      { id: "3", v: "c", j: "9007199254740993", jb: "null", ia: null, ba: null, ja: null, k: "0" },
      { id: "4", v: "d", j: ' {"dup": 1, "dup": 2} ', jb: '{"big": 12345678901234567890}', ia: "{}", ba: "{t}", ja: null, k: "0" },
    ];
    const store = new SqliteShapeLogStore(":memory:");
    const liveQueryManager = new LiveQueryManager({
      store,
      snapshotProvider: provider({
        "public.notes": { relation: notesRel, rows },
        "public.tags": { relation: tagsRel, rows: [{ v: "a" }, { v: "b" }, { v: "c" }] },
      }),
    });
    const handler = createSlipstreamHttpHandler({ liveQueryManager });
    const key = (id: string): string => `"public"."notes"/"${id}"`;
    try {
      const first = await read(handler, "notes", where);
      const initial = byKey(first.changes);
      assert.deepEqual([...initial.keys()].sort(), [key("1"), key("2"), key("3")]);
      for (const row of rows.slice(0, 3)) {
        assert.deepEqual(initial.get(key(row.id as string))!.value, row);
      }

      await liveQueryManager.applyTransaction({
        xid: 51,
        lsn: 300n,
        commitTimestampUs: 0n,
        changes: [
          // Another column changes: the documents are not sent again.
          {
            kind: "update", relation: notesRel, oldRow: { ...rows[0]! }, keyRow: { id: "1" },
            newRow: { ...rows[0]!, k: "1" }, unchangedToastColumns: new Set(),
          },
          // A document changes: its new text arrives as written.
          {
            kind: "update", relation: notesRel, oldRow: { ...rows[1]! }, keyRow: { id: "2" },
            newRow: { ...rows[1]!, j: '{"n":   1.0}', jb: '{"x": [1.10, 2]}' }, unchangedToastColumns: new Set(),
          },
          // Leaves through the subquery, and row 4 enters through it.
          { kind: "delete", relation: tagsRel, oldRow: { v: "c" }, keyRow: { v: "c" } },
          { kind: "insert", relation: tagsRel, newRow: { v: "d" } },
        ],
      });
      const second = await read(handler, "notes", where, first);
      const changed = byKey(second.changes);
      assert.deepEqual([...changed.keys()].sort(), [key("1"), key("2"), key("3"), key("4")]);
      assert.deepEqual(changed.get(key("1"))!.value, { id: "1", k: "1" });
      assert.deepEqual(changed.get(key("2"))!.value, { id: "2", j: '{"n":   1.0}', jb: '{"x": [1.10, 2]}' });
      assert.equal(changed.get(key("3"))!.headers.operation, "delete");
      assert.deepEqual(changed.get(key("3"))!.value, { id: "3" });
      assert.equal(changed.get(key("4"))!.headers.operation, "insert");
      assert.deepEqual(changed.get(key("4"))!.value, rows[3]);

      // A client that starts now is given the same text.
      const held = new Map<string, RowData>();
      let page = await read(handler, "notes", where);
      while (page.changes.length > 0) {
        for (const m of page.changes) {
          if (m.headers.operation === "delete") held.delete(m.key!);
          else held.set(m.key!, { ...(held.get(m.key!) ?? {}), ...m.value! });
        }
        page = await read(handler, "notes", where, page);
      }
      assert.deepEqual(held.get(key("1")), { ...rows[0]!, k: "1" });
      assert.deepEqual(held.get(key("2")), { ...rows[1]!, j: '{"n":   1.0}', jb: '{"x": [1.10, 2]}' });
      assert.deepEqual(held.get(key("4")), rows[3]);
      assert.equal(held.has(key("3")), false);
    } finally {
      liveQueryManager.close();
      store.close();
    }
  });

  it("sends an update when a document or an array is only written another way", async () => {
    // The engine reads `{"a": 1}` and `{"a":1}`, or `{1,2}` and `[2:3]={1,2}`, as one value,
    // so its own row does not change. The text the client holds does.
    const rows: RowData[] = [
      { id: "1", v: "a", j: '{"a": 1}', jb: '{"n": 1.50}', ia: "{1,2}", ba: "{t}", ja: null, k: "0" },
      { id: "2", v: "b", j: "[1]", jb: "1.0", ia: "{}", ba: null, ja: null, k: "0" },
      { id: "3", v: "z", j: '{"a": 1}', jb: "1", ia: "{1}", ba: null, ja: null, k: "0" },
    ];
    const store = new SqliteShapeLogStore(":memory:");
    const liveQueryManager = new LiveQueryManager({
      store,
      snapshotProvider: provider({
        "public.notes": { relation: notesRel, rows },
        "public.tags": { relation: tagsRel, rows: [{ v: "a" }, { v: "b" }] },
      }),
    });
    const handler = createSlipstreamHttpHandler({ liveQueryManager });
    const update = (old: RowData, next: RowData) => ({
      kind: "update" as const, relation: notesRel, oldRow: { ...old }, keyRow: { id: old.id },
      newRow: { ...next }, unchangedToastColumns: new Set<string>(),
    });
    try {
      const first = await read(handler, "notes", where);
      assert.equal(first.changes.length, 2);
      const one = { ...rows[0]!, j: '{"a":1}', jb: '{"n": 1.5}', ia: "[2:3]={1,2}" };
      const twoMid = { ...rows[1]!, jb: "1.00" };
      const two = { ...rows[1]!, jb: "1.000" };
      await liveQueryManager.applyTransaction({
        xid: 61,
        lsn: 300n,
        commitTimestampUs: 0n,
        changes: [
          update(rows[0]!, one),
          // Twice in one transaction: one update, with the last text.
          update(rows[1]!, twoMid),
          update(twoMid, two),
          // Not in the shape: nothing is sent for it.
          update(rows[2]!, { ...rows[2]!, j: '{"a":1}' }),
        ],
      });
      const second = await read(handler, "notes", where, first);
      assert.deepEqual(
        second.changes.map((m) => [m.key, m.headers.operation, m.value]).sort(),
        [
          ['"public"."notes"/"1"', "update", { id: "1", j: '{"a":1}', jb: '{"n": 1.5}', ia: "[2:3]={1,2}" }],
          ['"public"."notes"/"2"', "update", { id: "2", jb: "1.000" }],
        ]
      );

      // Rewritten and deleted in one transaction: the delete alone.
      await liveQueryManager.applyTransaction({
        xid: 62,
        lsn: 400n,
        commitTimestampUs: 0n,
        changes: [
          update(one, { ...one, ia: "[5:6]={1,2}" }),
          { kind: "delete", relation: notesRel, oldRow: { ...one, ia: "[5:6]={1,2}" }, keyRow: { id: "1" } },
        ],
      });
      const third = await read(handler, "notes", where, second);
      assert.deepEqual(
        third.changes.map((m) => [m.key, m.headers.operation, m.value]),
        [['"public"."notes"/"1"', "delete", { id: "1" }]]
      );
    } finally {
      liveQueryManager.close();
      store.close();
    }
  });

  it("names a row of a table without a key the same way when it arrives and when it leaves", async () => {
    // Every column is part of such a row's key. A document was written with its members in
    // sorted order in the first rows and in the order given in later changes, so the delete
    // named a key the client did not hold.
    const rows: RowData[] = [
      { v: "a", j: '{"b": 2,  "a": {"z": 1, "y": [{"q": 1, "p": 2}]}}', k: "0" },
      { v: "b", j: "[1, 2.50]", k: "0" },
    ];
    const store = new SqliteShapeLogStore(":memory:");
    const liveQueryManager = new LiveQueryManager({
      store,
      snapshotProvider: provider({
        "public.loose": { relation: looseRel, rows },
        "public.tags": { relation: tagsRel, rows: [{ v: "a" }, { v: "b" }] },
      }),
    });
    const handler = createSlipstreamHttpHandler({ liveQueryManager });
    try {
      const first = await read(handler, "loose", where);
      assert.equal(first.changes.length, 2);
      const held = new Set(first.changes.map((m) => m.key!));
      await liveQueryManager.applyTransaction({
        xid: 71,
        lsn: 300n,
        commitTimestampUs: 0n,
        changes: [
          {
            kind: "update", relation: looseRel, oldRow: { ...rows[0]! }, keyRow: { ...rows[0]! },
            newRow: { ...rows[0]!, k: "1" }, unchangedToastColumns: new Set(),
          },
          { kind: "delete", relation: looseRel, oldRow: { ...rows[1]! }, keyRow: { ...rows[1]! } },
        ],
      });
      const second = await read(handler, "loose", where, first);
      for (const m of second.changes) {
        if (m.headers.operation === "delete") {
          assert.ok(held.delete(m.key!), `a delete names a key that was never sent: ${m.key}`);
        } else {
          held.add(m.key!);
        }
      }
      assert.equal(held.size, 1);
      await liveQueryManager.applyTransaction({
        xid: 72,
        lsn: 400n,
        commitTimestampUs: 0n,
        changes: [
          { kind: "delete", relation: looseRel, oldRow: { ...rows[0]!, k: "1" }, keyRow: { ...rows[0]!, k: "1" } },
        ],
      });
      const last = await read(handler, "loose", where, second);
      assert.equal(last.changes.length, 1);
      assert.equal(last.changes[0]!.headers.operation, "delete");
      assert.ok(held.delete(last.changes[0]!.key!), `a delete names a key that was never sent: ${last.changes[0]!.key}`);
      assert.equal(held.size, 0);
    } finally {
      liveQueryManager.close();
      store.close();
    }
  });

  it("reads a value in a subquery condition as the column's type, however it is written", async () => {
    // Issue 310: inside a subquery these were compared as text, so a uuid in upper case, a
    // time written 16:05 or an array written with blanks selected no row.
    const UUID = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
    const things: RowData[] = [
      { id: "1", u: UUID, tm: "16:05:00", by: "\\x41", ta: "{a,b}", ia: "{1,2}" },
      { id: "2", u: "b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", tm: "00:30:00", by: "\\x4142", ta: "{c}", ia: "{3}" },
      { id: "3", u: null, tm: null, by: null, ta: null, ia: null },
    ];
    const items: RowData[] = [
      { id: "10", ref: "1" },
      { id: "20", ref: "2" },
      { id: "30", ref: "3" },
    ];
    const conditions: Array<[condition: string, params?: Record<string, string>]> = [
      [`u = '${UUID.toUpperCase()}'`],
      [`u = '{${UUID.replaceAll("-", "")}}'`],
      ["u = $1", { 1: UUID.toUpperCase() }],
      [`u IN ('${UUID.toUpperCase()}')`],
      [`u = ANY ('{${UUID.toUpperCase()}}')`],
      ["tm = '16:05'"],
      ["tm = '04:05 PM'"],
      ["tm = $1", { 1: "160500" }],
      ["tm <> '0:30' AND tm > '00:30:00'"],
      ["by = 'A'"],
      ["by = '\\x41'"],
      [`ta = '{ a , "b" }'`],
      ["ta @> '{b}' AND ta && '{a,z}'"],
      ["ia = '{ 1, 2 }'"],
      ["ia = $1", { 1: "{1 , 2}" }],
      ["NOT (ia <> '{ 1, 2 }')"],
    ];
    const store = new SqliteShapeLogStore(":memory:");
    const liveQueryManager = new LiveQueryManager({
      store,
      snapshotProvider: provider({
        "public.things": { relation: thingsRel, rows: things },
        "public.items": { relation: itemsRel, rows: items },
      }),
    });
    const handler = createSlipstreamHttpHandler({ liveQueryManager });
    try {
      const positions = new Map<string, { handle: string; offset: string }>();
      for (const [condition, params] of conditions) {
        const where = `ref IN (SELECT id FROM things WHERE ${condition})`;
        const first = await read(handler, "items", where, undefined, params);
        assert.deepEqual(first.changes.map((m) => m.key), ['"public"."items"/"10"'], condition);
        positions.set(condition, first);
      }

      // Row 2 takes the values of row 1, written another way; row 1 gets other values.
      await liveQueryManager.applyTransaction({
        xid: 51,
        lsn: 300n,
        commitTimestampUs: 0n,
        changes: [
          {
            kind: "update",
            relation: thingsRel,
            oldRow: { ...things[1]! },
            keyRow: { id: "2" },
            newRow: { id: "2", u: UUID, tm: "16:05:00", by: "\\x41", ta: "{a,b}", ia: "{1,2}" },
            unchangedToastColumns: new Set(),
          },
          {
            kind: "update",
            relation: thingsRel,
            oldRow: { ...things[0]! },
            keyRow: { id: "1" },
            newRow: { id: "1", u: "c0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", tm: "00:30:00", by: "\\x", ta: "{}", ia: "{2,1}" },
            unchangedToastColumns: new Set(),
          },
        ],
      });
      for (const [condition, params] of conditions) {
        const where = `ref IN (SELECT id FROM things WHERE ${condition})`;
        const next = await read(handler, "items", where, positions.get(condition), params);
        const operations = next.changes.map((m) => `${m.headers.operation} ${m.key}`).sort();
        assert.deepEqual(operations, ['delete "public"."items"/"10"', 'insert "public"."items"/"20"'], condition);
      }

      // A value the engine cannot read as the column's type is refused when the shape is made.
      for (const condition of ["tm = '16:05+023'", "u = 'nope'", "ia = '[0:1]={1,2}'", "ta = '{a,}'", "by = '\\x4'"]) {
        const params = new URLSearchParams({ table: "items", offset: "-1", where: `ref IN (SELECT id FROM things WHERE ${condition})` });
        const res = await handler(new Request(`http://localhost/v1/shape?${params}`));
        assert.equal(res.status, 400, `${condition}: ${await res.text()}`);
      }
    } finally {
      liveQueryManager.close();
      store.close();
    }
  });
});

describe("a shape with a subquery and a column list", () => {
  const where = "id IN (SELECT id FROM items)";
  const cases: Array<{ replica: "default" | "full"; identity: "d" | "f" }> = [
    { replica: "default", identity: "d" },
    { replica: "default", identity: "f" },
    { replica: "full", identity: "d" },
    { replica: "full", identity: "f" },
  ];

  for (const { replica, identity } of cases) {
    it(`sends nothing when only columns outside the list change (replica=${replica}, replica identity ${identity === "f" ? "full" : "default"})`, async () => {
      const rel = membersRel(identity);
      const rows: RowData[] = [
        { id: "1", a: "a1", b: "hidden-b1", secret: "hidden-s1" },
        { id: "2", a: "a2", b: "hidden-b2", secret: "hidden-s2" },
        { id: "3", a: "a3", b: "hidden-b3", secret: "hidden-s3" },
      ];
      const store = new SqliteShapeLogStore(":memory:");
      const liveQueryManager = new LiveQueryManager({
        store,
        snapshotProvider: provider({
          "public.members": { relation: rel, rows },
          "public.items": { relation: itemsRel, rows: [{ id: "1", ref: null }, { id: "2", ref: null }, { id: "3", ref: null }] },
        }),
      });
      const handler = createSlipstreamHttpHandler({ liveQueryManager });
      const extra = { columns: "id,a", ...(replica === "full" ? { replica: "full" } : {}) };
      const bodies: string[] = [];
      const follow = async (position?: { handle: string; offset: string }) => {
        const got = await read(handler, "members", where, position, {}, extra);
        bodies.push(got.text);
        return got;
      };
      const current = rows.map((r) => ({ ...r }));
      let lsn = 300n;
      const update = (id: string, set: RowData) => {
        const index = current.findIndex((r) => r.id === id);
        const before = current[index]!;
        const after = { ...before, ...set };
        current[index] = after;
        return {
          kind: "update" as const,
          relation: rel,
          oldRow: identity === "f" ? { ...before } : null,
          keyRow: identity === "f" ? null : { id },
          newRow: { ...after },
          unchangedToastColumns: new Set<string>(),
        };
      };
      const commit = async (changes: Array<ReturnType<typeof update> | { kind: "delete"; relation: RelationInfo; oldRow: RowData | null; keyRow: RowData | null }>) => {
        lsn += 100n;
        await liveQueryManager.applyTransaction({ xid: Number(lsn), lsn, commitTimestampUs: 0n, changes });
      };
      try {
        const first = await follow();
        assert.deepEqual(
          first.changes.map((m) => m.value),
          [{ id: "1", a: "a1" }, { id: "2", a: "a2" }, { id: "3", a: "a3" }]
        );

        // Only columns outside the list change: the client holds the row as it is.
        await commit([update("1", { secret: "hidden-s1-new" })]);
        await commit([update("2", { b: "hidden-b2-new", secret: null })]);
        const second = await follow(first);
        assert.deepEqual(second.changes, []);
        assert.equal(second.offset, first.offset);

        // One transaction with a change outside the list, one inside it and one outside again:
        // one message, numbered as the only one of its transaction.
        await commit([
          update("1", { b: "hidden-b1-new" }),
          update("3", { a: "a3 again", secret: "hidden-s3-new" }),
          update("2", { b: "hidden-b2-newer" }),
        ]);
        const third = await follow(second);
        assert.equal(third.changes.length, 1);
        const sent = third.changes[0]! as Message & { old_value?: RowData; offset?: string };
        assert.equal(sent.key, '"public"."members"/"3"');
        assert.equal(sent.headers.operation, "update");
        assert.equal(sent.headers.last, true);
        assert.equal(sent.offset, `${lsn}_0`);
        assert.deepEqual(sent.value, { id: "3", a: "a3 again" });
        assert.deepEqual(sent.old_value, replica === "full" ? { a: "a3" } : undefined);

        // The rows whose updates were left out are still followed: a later change and a delete arrive.
        await commit([update("1", { a: "a1 again", secret: "hidden-s1-last" })]);
        await commit([
          {
            kind: "delete",
            relation: rel,
            oldRow: identity === "f" ? { ...current[1]! } : null,
            keyRow: identity === "f" ? null : { id: "2" },
          },
        ]);
        const fourth = await follow(third);
        assert.deepEqual(
          fourth.changes.map((m) => [m.headers.operation, m.key, m.value]),
          [
            ["update", '"public"."members"/"1"', { id: "1", a: "a1 again" }],
            ["delete", '"public"."members"/"2"', replica === "full" ? { id: "2", a: "a2" } : { id: "2" }],
          ]
        );

        assert.equal(bodies.join("\n").includes("hidden-"), false, "a value outside the list was sent");
      } finally {
        liveQueryManager.close();
        store.close();
      }
    });
  }
});
