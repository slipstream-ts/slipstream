/**
 * Writes that arrive while a shape's snapshot loads must reach it whenever the shape's own
 * filter, the one that decides about every later write, matches them.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { createSlipstreamHttpHandler } from "../src/http/handler.ts";
import { LiveQueryManager } from "../src/live/live-query-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { CommittedTransaction, RelationInfo, RowData, WalChange } from "../src/types.ts";

const C = { name: "C", byteOrder: true, asciiCase: true, deterministic: true };
const notes: RelationInfo = {
  oid: 7001,
  schema: "public",
  table: "notes",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "t", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: false, collation: C },
  ],
};

/** What WAL changes carry: a relation message holds no collations. */
const inWal = (relation: RelationInfo): RelationInfo => ({
  ...relation,
  columns: relation.columns.map(({ collation: _, ...column }) => column),
});

const commit = (lsn: bigint, change: WalChange): CommittedTransaction => ({
  xid: Number(lsn),
  lsn,
  commitTimestampUs: 0n,
  changes: [change],
});

/** The ids a client holds after `during` arrived while the snapshot loaded, and `after` later. */
async function idsAfter(options: {
  where: string;
  relation?: RelationInfo;
  rows?: RowData[];
  during: (relation: RelationInfo) => WalChange[];
  after?: RowData;
}): Promise<unknown[]> {
  const relation = options.relation ?? notes;
  let release = () => {};
  const held = new Promise<void>((resolve) => (release = resolve));
  let started = () => {};
  const reading = new Promise<void>((resolve) => (started = resolve));
  const manager = new LiveQueryManager({
    store: new SqliteShapeLogStore(":memory:"),
    snapshotProvider: {
      getRelationInfo: async () => relation,
      async queryTableSnapshot() {
        started();
        await held;
        const pgSnapshot = { xmin: 10n, xmax: 10n, xipList: [] };
        return { relation, lsn: 100n, pgSnapshot, rows: options.rows ?? [] };
      },
    },
  });
  const handler = createSlipstreamHttpHandler({ liveQueryManager: manager });
  const url = `http://localhost/v1/shape?table=notes&replica=full&where=${encodeURIComponent(options.where)}`;
  try {
    const first = handler(new Request(`${url}&offset=-1`));
    await reading;
    let lsn = 200n;
    for (const change of options.during(inWal(relation))) manager.applyTransaction(commit(lsn++, change));
    release();
    const answer = await first;
    assert.equal(answer.status, 200, await answer.clone().text());
    const handle = answer.headers.get("electric-handle");
    if (options.after) {
      manager.applyTransaction(commit(300n, { kind: "insert", relation: inWal(relation), newRow: options.after }));
    }
    const rows = new Map<string, unknown>();
    let offset = "-1";
    for (let i = 0; i < 5; i++) {
      const answer = await handler(new Request(`${url}&offset=${offset}&handle=${handle}`));
      assert.equal(answer.status, 200);
      type Message = { key?: string; value?: RowData; headers: { operation?: string } };
      for (const m of (await answer.json()) as Message[]) {
        if (m.headers.operation === "delete") rows.delete(m.key!);
        else if (m.headers.operation) rows.set(m.key!, m.value!.id);
      }
      const next = answer.headers.get("electric-offset")!;
      if (next === offset) break;
      offset = next;
    }
    return [...rows.values()];
  } finally {
    manager.close();
  }
}

const insert = (newRow: RowData) => (relation: RelationInfo): WalChange[] => [{ kind: "insert", relation, newRow }];

describe("a row written while a shape loads", () => {
  it("is folded as the column's collation says", async () => {
    // Under C, lower() leaves É alone.
    const during = insert({ id: "1", t: "É" });
    assert.deepEqual(await idsAfter({ where: "lower(t) = 'É'", during, after: { id: "2", t: "É" } }), ["1", "2"]);
  });

  for (const [where, t] of [
    ["t ILIKE 'É%'", "És"],
    ["upper(t) = 'é'", "é"],
    ["t > '\uFFFD'", "\u{1F600}"],
    ["t < '\uFFFD'", "\uFB01"],
  ] as const) {
    it(`is kept for ${where}`, async () => {
      assert.deepEqual(await idsAfter({ where, during: insert({ id: "1", t }), after: { id: "2", t } }), ["1", "2"]);
    });
  }

  it("is left out when the filter does not match it", async () => {
    const during = insert({ id: "1", t: "b" });
    assert.deepEqual(await idsAfter({ where: "lower(t) = 'a'", during, after: { id: "2", t: "A" } }), ["2"]);
  });

  it("does not outlive its delete on a table without a primary key", async () => {
    // Such a shape goes through the SQL evaluator, which folds É whatever the collation.
    const keyless = {
      ...notes,
      columns: notes.columns.map(({ pkIndex: _, ...column }) => ({ ...column, isKey: false })),
    };
    const during = (relation: RelationInfo): WalChange[] => [
      {
        kind: "update", relation, keyRow: null, unchangedToastColumns: new Set(),
        oldRow: { id: "1", t: "é" }, newRow: { id: "1", t: "É" },
      },
      { kind: "delete", relation, keyRow: null, oldRow: { id: "1", t: "É" } },
    ];
    const rows = [{ id: "1", t: "é" }];
    assert.deepEqual(await idsAfter({ where: "lower(t) = 'é'", relation: keyless, rows, during }), []);
  });

  it("does not fail the shape when it cannot match and the filter cannot read it", async () => {
    const where = "t::uuid IS NOT NULL AND id = 1";
    const rows = [{ id: "1", t: "6f9619ff-8b86-4011-b42d-00c04fc964ff" }];
    assert.deepEqual(await idsAfter({ where, rows, during: insert({ id: "2", t: "nope" }) }), ["1"]);
  });
});
