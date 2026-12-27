/**
 * Writes that arrive while a shape's snapshot loads are kept or skipped by the shape's own
 * filter, the one that decides about every later write.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { createSlipstreamHttpHandler } from "../src/http/handler.ts";
import { LiveQueryManager } from "../src/live/live-query-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { CommittedTransaction, RelationInfo, RowData } from "../src/types.ts";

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

const insert = (lsn: bigint, newRow: RowData): CommittedTransaction => ({
  xid: Number(lsn),
  lsn,
  commitTimestampUs: 0n,
  changes: [{ kind: "insert", relation: notes, newRow }],
});

/** The ids a client holds after one row arrived during the snapshot and one after it. */
async function idsAfter(where: string, during: RowData, after: RowData): Promise<unknown[]> {
  let release = () => {};
  const held = new Promise<void>((resolve) => (release = resolve));
  let started = () => {};
  const reading = new Promise<void>((resolve) => (started = resolve));
  const manager = new LiveQueryManager({
    store: new SqliteShapeLogStore(":memory:"),
    snapshotProvider: {
      async getRelationInfo() {
        return notes;
      },
      async queryTableSnapshot() {
        started();
        await held;
        return { relation: notes, lsn: 100n, pgSnapshot: { xmin: 10n, xmax: 10n, xipList: [] }, rows: [] };
      },
    },
  });
  const handler = createSlipstreamHttpHandler({ liveQueryManager: manager });
  const url = `http://localhost/v1/shape?table=notes&where=${encodeURIComponent(where)}`;
  try {
    const first = handler(new Request(`${url}&offset=-1`));
    await reading;
    manager.applyTransaction(insert(200n, during));
    release();
    const handle = (await first).headers.get("electric-handle");
    manager.applyTransaction(insert(300n, after));
    const ids: unknown[] = [];
    let offset = "-1";
    for (let i = 0; i < 5; i++) {
      const answer = await handler(new Request(`${url}&offset=${offset}&handle=${handle}`));
      assert.equal(answer.status, 200);
      for (const m of (await answer.json()) as Array<{ value?: RowData }>) if (m.value) ids.push(m.value.id);
      const next = answer.headers.get("electric-offset")!;
      if (next === offset) break;
      offset = next;
    }
    return ids;
  } finally {
    manager.close();
  }
}

describe("a row written while a shape loads", () => {
  it("is folded as the column's collation says", async () => {
    // Under C, lower() leaves É alone.
    assert.deepEqual(await idsAfter("lower(t) = 'É'", { id: "1", t: "É" }, { id: "2", t: "É" }), ["1", "2"]);
  });

  it("is left out when the filter does not match it", async () => {
    assert.deepEqual(await idsAfter("lower(t) = 'a'", { id: "1", t: "b" }, { id: "2", t: "A" }), ["2"]);
  });
});
