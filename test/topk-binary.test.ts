import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { it } from "node:test";
import { RowLayout } from "../src/live/sql-evaluator.ts";
import {
  encodeSortKeyHex,
  encodeTopKKey,
  SqliteIvmStateStore,
} from "../src/live/sqlite-ivm-store.ts";

const layout = new RowLayout([]);

it("keeps sort order and work charges across ties, escapes and UTF-16 boundaries", () => {
  const node = { ParamRef: { number: 1 } };
  const ties = ["", "\0", "\0\0", "a", "aa", "a\0", "\x7f", "\x80", "\u07ff",
    "\u0800", "\ud800", "😀", "\udfff", "\ue000", "\uffff"];
  for (const sortby_dir of ["SORTBY_ASC", "SORTBY_DESC"] as const) {
    const specs = [{ node, sortby_dir }];
    const records = [null, -1, 0, 1, 1.5].flatMap((score) => {
      const ctx = { layout, params: [], precomputedNodeValues: new Map([[node, score]]) };
      return ties.map((tie) => {
        const old = encodeSortKeyHex(specs, [], ctx, tie);
        const { key, logicalLength } = encodeTopKKey(specs, [], ctx, tie);
        assert.equal(logicalLength, old.length);
        return { key, old };
      });
    });
    assert.deepEqual(
      records.sort((a, b) => Buffer.compare(a.key, b.key)).map((r) => r.old),
      records.map((r) => r.old).sort()
    );
  }
});

it("orders binary keys after reopening SQLite and retracts a tied row", () => {
  const dir = mkdtempSync(join(tmpdir(), "topk-keys-"));
  const file = join(dir, "state.sqlite");
  let log = new SqliteShapeLogStore(file);
  let store = new SqliteIvmStateStore(log.getSharedSqliteHandle());
  const change = (tie: string, delta: number) => {
    const { key } = encodeTopKKey([], [], { layout, params: [] }, tie);
    store.addTopKEntryEncoded("h", 1, "", key, JSON.stringify(tie), JSON.stringify([tie]), delta);
  };
  const read = () => [...store.readTopKSlice("h", 1, "", 0, null).values()].map((r) => r.tuple[0]);
  try {
    const ties = ["\ue000", "😀", "a\0", "a", "b", "a\0z"];
    for (const tie of ties) change(tie, 1);
    log.close();
    log = new SqliteShapeLogStore(file);
    store = new SqliteIvmStateStore(log.getSharedSqliteHandle());
    assert.deepEqual(read(), [...ties].sort());
    change("a\0", -1);
    assert.deepEqual(read(), ties.filter((t) => t !== "a\0").sort());
  } finally {
    log.close();
    rmSync(dir, { recursive: true, force: true });
  }
});
