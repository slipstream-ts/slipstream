/**
 * Review of PR #24: log compaction must not change what a resuming client reads.
 */
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import type { ShapeLogOffset } from "../src/offset.ts";
import type { ShapeLogStore, StoredLogEntry } from "../src/storage/interface.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { ShapeLogMessage } from "../src/types.ts";

const HANDLE = "review-pr24";

export function initStore(store: ShapeLogStore, chunkBytesThreshold?: number): void {
  store.initShape({
    handle: HANDLE,
    shapeKey: "public.items",
    definition: { schema: "public", table: "items", replica: "default" },
    schema: { id: { type: "int4" }, v: { type: "text" } },
    snapshotLsn: 10n,
    chunkBytesThreshold,
    latestOffset: "0_0",
    minValidOffset: "-1",
    createdAtMs: 1,
  });
}

function change(
  tx: bigint,
  op: number,
  id: string,
  operation: "insert" | "update" | "delete",
  value: Record<string, string>
): StoredLogEntry {
  const offset = `${tx}_${op}` as ShapeLogOffset;
  const key = `"public"."items"/"${id}"`;
  return {
    txOffset: tx,
    opOffset: op,
    offset,
    key,
    operation,
    message: { key, value, headers: { operation, relation: ["public", "items"] }, offset },
  };
}

function snapshotEnd(op: number): StoredLogEntry {
  const offset = `0_${op}` as ShapeLogOffset;
  return {
    txOffset: 0n,
    opOffset: op,
    offset,
    key: "__control:snapshot-end",
    operation: "control",
    message: {
      headers: { control: "snapshot-end", xmin: "1", xmax: "2", xip_list: [] },
      offset,
    } as ShapeLogMessage,
  };
}

/** Reads the whole log from `offset` in pages of `pageSize`, like an HTTP client would. */
function readAll(store: ShapeLogStore, offset: string, pageSize: number): string[] {
  const out: string[] = [];
  let cursor = offset;
  for (let guard = 0; guard < 10_000; guard++) {
    const res = store.readChunk(HANDLE, cursor, pageSize);
    for (const m of res.entries) {
      const headers = m.headers as { operation?: string; control?: string };
      const key = "key" in m ? ` ${m.key}` : "";
      out.push(`${(m as { offset?: string }).offset} ${headers.operation ?? headers.control}${key}`);
    }
    if (!res.hasMore) return out;
    cursor = res.nextOffset;
  }
  throw new Error("readAll did not terminate");
}

const stores: Array<[string, () => ShapeLogStore]> = [
  ["SqliteShapeLogStore (:memory:)", () => new SqliteShapeLogStore(":memory:")],
  ["SqliteShapeLogStore", () => new SqliteShapeLogStore(":memory:")],
];

describe("Compaction keeps entries that share an offset in their original order", () => {
  // The initial `snapshot-end` control is stored on the last snapshot row's offset.
  // Readers resume strictly after the last offset they were given, so whichever of
  // the two comes second is skipped when a page ends between them. That must stay
  // the control message, never the row.
  for (const [name, make] of stores) {
    for (const keepTailCount of [0, 3]) {
      it(`${name}: last snapshot row is still served after compact (keepTailCount=${keepTailCount})`, () => {
        const store = make();
        try {
          initStore(store);
          store.appendBatch(
            HANDLE,
            [
              change(0n, 0, "1", "insert", { id: "1", v: "a" }),
              change(0n, 1, "2", "insert", { id: "2", v: "b" }),
            ],
            [],
            "0_1"
          );
          store.appendBatch(HANDLE, [snapshotEnd(1)], [], "0_1", {
            forceChunkCheckpoint: true,
            snapshotEndOffset: "0_1",
          });
          store.appendBatch(
            HANDLE,
            [change(100n, 0, "1", "update", { id: "1", v: "a2" })],
            [],
            "100_0"
          );
          store.appendBatch(
            HANDLE,
            [change(101n, 0, "1", "update", { id: "1", v: "a3" })],
            [],
            "101_0"
          );

          const row2 = `0_1 insert "public"."items"/"2"`;
          for (const pageSize of [1, 2, 3, 100]) {
            assert.ok(
              readAll(store, "-1", pageSize).includes(row2),
              `before compact, page size ${pageSize}`
            );
          }

          // keepTailCount=3 puts the cut between the row and its control message.
          store.compact(HANDLE, { keepTailCount });

          const full = readAll(store, "-1", 100);
          assert.ok(
            full.indexOf(row2) < full.indexOf("0_1 snapshot-end"),
            `snapshot-end must stay after the last snapshot row, got ${JSON.stringify(full)}`
          );
          for (const pageSize of [1, 2, 3, 100]) {
            assert.ok(
              readAll(store, "-1", pageSize).includes(row2),
              `after compact, page size ${pageSize}: row 2 was dropped`
            );
          }
        } finally {
          store.close?.();
        }
      });
    }
  }
});

describe("Tombstone purge never moves minValidOffset backwards", () => {
  for (const [name, make] of stores) {
    it(`${name}: a later purge with a larger keepTailCount keeps the earlier cut-off`, () => {
      const store = make();
      try {
        initStore(store);
        store.appendBatch(
          HANDLE,
          [
            change(100n, 0, "1", "insert", { id: "1", v: "a" }),
            change(101n, 0, "2", "insert", { id: "2", v: "b" }),
            change(102n, 0, "3", "insert", { id: "3", v: "c" }),
            change(103n, 0, "1", "delete", { id: "1" }),
          ],
          [],
          "103_0"
        );
        // Purges the insert and delete of row 1: a client that stopped before
        // 103_0 still holds row 1 and can no longer learn that it was deleted.
        store.compact(HANDLE, { purgeTombstones: true });
        assert.equal(store.getShapeMeta(HANDLE)!.minValidOffset, "103_0");
        assert.deepEqual(readAll(store, "-1", 100), [
          `101_0 insert "public"."items"/"2"`,
          `102_0 insert "public"."items"/"3"`,
        ]);

        store.appendBatch(
          HANDLE,
          [
            change(104n, 0, "4", "insert", { id: "4", v: "d" }),
            change(105n, 0, "5", "insert", { id: "5", v: "e" }),
          ],
          [],
          "105_0"
        );
        // The head is now [101_0, 102_0], which ends before the earlier cut-off.
        store.compact(HANDLE, { purgeTombstones: true, keepTailCount: 2 });
        assert.equal(
          store.getShapeMeta(HANDLE)!.minValidOffset,
          "103_0",
          "minValidOffset moved backwards, so a client at 102_0 would keep row 1 forever"
        );

        // A purge that reaches further still advances it.
        store.compact(HANDLE, { purgeTombstones: true, keepTailCount: 1 });
        assert.equal(store.getShapeMeta(HANDLE)!.minValidOffset, "104_0");
      } finally {
        store.close?.();
      }
    });
  }
});

it("updates a survivor in place without rewriting equal-offset peers or the tail", () => {
  const store = new SqliteShapeLogStore(":memory:");
  try {
    initStore(store);
    store.appendBatch(HANDLE, [
      change(0n, 0, "1", "update", { id: "1", v: "old" }),
      change(0n, 1, "1", "update", { v: "new" }),
      change(0n, 1, "2", "insert", { id: "2" }),
      snapshotEnd(1),
    ], [], "0_1", { snapshotEndOffset: "0_1" });
    const { db } = store.getSharedSqliteHandle();
    const positions = db.prepare("SELECT seq, row_key FROM shape_log ORDER BY seq");
    const before = positions.all();
    for (const keepTailCount of [1, 0]) {
      store.compact(HANDLE, { keepTailCount });
      assert.deepEqual(positions.all(), before.slice(1));
      const [first] = store.readChunk(HANDLE, "-1", 100).entries;
      assert.ok(first && "value" in first);
      assert.deepEqual(first.value, { id: "1", v: "new" });
      assert.equal(first.headers.operation, "update");
    }
  } finally {
    store.close();
  }
});

for (const offset of ["-1", "0_0"]) {
  it(`keeps reads from ${offset} independent across mutation, rollback and compaction`, () => {
    const store = new SqliteShapeLogStore(":memory:");
    try {
      initStore(store);
      const read = (limit = 8) => store.readChunkRaw(HANDLE, offset, limit);
      store.appendBatch(HANDLE, [change(1n, 0, "1", "insert", { id: "1", v: "a" })], [], "1_0");
      const original = read();
      const expected = structuredClone(original);
      original.rawJsonItems.length = 0;
      read().rawJsonItems.push("mutated");
      assert.deepEqual(read(), expected);
      const update = change(2n, 0, "1", "delete", { id: "1" });
      assert.throws(() => store.transaction(() => {
        store.appendBatch(HANDLE, [update], [], "2_0");
        assert.equal(read().rawJsonItems.length, 2);
        throw new Error("undo");
      }), /undo/);
      assert.deepEqual(read(), expected);
      store.appendBatch(HANDLE, [update], [], "2_0");
      assert.equal(read().rawJsonItems.length, 2);
      assert.equal(read(1).hasMore, true);
      assert.equal(read().rawJsonItems.length, 2);
      store.compact(HANDLE, { keepTailCount: 0 });
      // The insert is gone; a first read also skips the delete that is left.
      assert.equal(read().rawJsonItems.length, offset === "-1" ? 0 : 1);
      store.deleteShape(HANDLE);
      initStore(store);
      assert.deepEqual(read().rawJsonItems, []);
    } finally {
      store.close();
    }
  });
}

it("keeps concurrent initial pages separate by handle and limit", () => {
  const store = new SqliteShapeLogStore();
  try {
    for (const handle of ["first", "second"]) {
      store.initShape({
        handle, shapeKey: handle, definition: { schema: "public", table: "items", replica: "default" },
        schema: {}, snapshotLsn: 10n, latestOffset: "0_0", minValidOffset: "-1", createdAtMs: 1,
      });
      store.appendBatch(handle, [1, 2].map(i =>
        change(1n, i, String(i), "insert", { id: String(i), v: handle })
      ), [], "1_2");
    }
    for (const handle of ["first", "second", "first"]) {
      for (const limit of [1, 1, 2, 2]) {
        const page = store.readChunkRaw(handle, "-1", limit);
        assert.equal(page.rawJsonItems.length, limit);
        assert.equal(page.hasMore, limit === 1);
        for (const raw of page.rawJsonItems) assert.equal(JSON.parse(raw).value.v, handle);
        page.rawJsonItems[0] = "mutated";
        page.hasMore = !page.hasMore;
      }
    }
  } finally {
    store.close();
  }
});

it("keeps larger shared incremental pages independent across clients and writes", () => {
  const store = new SqliteShapeLogStore(":memory:");
  try {
    initStore(store);
    const rows = Array.from({ length: 128 }, (_, i) =>
      change(1n, i, String(i), "insert", { id: String(i), v: "é".repeat(128) })
    );
    store.appendBatch(HANDLE, rows, [], "1_127");
    const read = () => store.readChunkRaw(HANDLE, "0_0", 256);
    const expected = rows.map(row => JSON.stringify(row.message));
    read().rawJsonItems.pop();
    read().rawJsonItems.reverse();
    assert.deepEqual(read().rawJsonItems, expected);
    const next = change(2n, 0, "1", "update", { v: "after" });
    store.appendBatch(HANDLE, [next], [], "2_0");
    assert.deepEqual(read().rawJsonItems, [...expected, JSON.stringify(next.message)]);
  } finally {
    store.close();
  }
});

it("leaves checkpoints and resumable pages alone when the head needs no folding", () => {
  const store = new SqliteShapeLogStore(":memory:");
  try {
    initStore(store, 120);
    const entries = Array.from({ length: 10 }, (_, n) =>
      change(BigInt(n + 1), 0, String(n), "insert", { id: String(n) }));
    store.appendBatch(HANDLE, entries, [], "10_0");
    store.appendBatch(HANDLE, [change(11n, 0, "1", "update", { v: "tail" })], [], "11_0");
    const pages = () => ["-1", ...entries.map(e => e.offset)].map(offset =>
      store.readChunkRaw(HANDLE, offset, 100));
    const expected = pages();
    const { db } = store.getSharedSqliteHandle();
    const changes = () => db.prepare("SELECT total_changes() AS n").get();
    const before = changes();
    assert.deepEqual(store.compact(HANDLE, { keepTailCount: 1 }), {
      removedEntries: 0, remainingEntries: 11,
    });
    assert.deepEqual(changes(), before);
    assert.deepEqual(pages(), expected);
    // Purging still advances the watermark even without a deletion to remove.
    store.compact(HANDLE, { keepTailCount: 1, purgeTombstones: true });
    assert.equal(store.getShapeMeta(HANDLE)?.minValidOffset, "10_0");
  } finally {
    store.close();
  }
});

it("folds sparse escaped keys and rebuilds chunks by UTF-8 bytes", () => {
  const store = new SqliteShapeLogStore(":memory:");
  try {
    initStore(store, 4096);
    const key = '彩"\\🌊';
    const rows = Array.from({ length: 32 }, (_, i) => {
      const id = i === 0 ? key : String(i);
      return change(1n, i, id, "insert", { id, v: "界".repeat(40) });
    });
    store.appendBatch(HANDLE, rows, [], "1_31");
    store.appendBatch(HANDLE, [
      change(2n, 0, key, "update", { id: key, v: "old" }),
      change(2n, 1, key, "update", { v: "🌊" }),
    ], [], "2_1");
    assert.deepEqual(store.compact(HANDLE), { removedEntries: 1, remainingEntries: 33 });
    const last = store.readChunk(HANDLE, "1_31", 1).entries[0]!;
    assert.deepEqual("value" in last && last.value, { id: key, v: "🌊" });
    const first = store.readChunkRaw(HANDLE, "-1", 100);
    const bytes = first.rawJsonItems.reduce((n, json) => n + Buffer.byteLength(json) + 1, 0);
    assert.ok(first.hasMore && bytes >= 4096);
    assert.ok(bytes - Buffer.byteLength(first.rawJsonItems.at(-1)!) - 1 < 4096);
  } finally {
    store.close();
  }
});

it("keeps a constantly changing row to its last delete, insert and merged update", () => {
  const store = new SqliteShapeLogStore(":memory:");
  try {
    initStore(store);
    const { db } = store.getSharedSqliteHandle();
    const log = db.prepare("SELECT operation, offset_str FROM shape_log ORDER BY seq");
    for (let round = 0; round < 20; round++) {
      const tx = BigInt(round + 1);
      store.appendBatch(HANDLE, [
        change(tx, 0, "1", "insert", { id: "1", v: `new${round}`, w: "w" }),
        change(tx, 1, "1", "update", { v: `a${round}` }),
        change(tx, 2, "1", "update", { v: `b${round}` }),
        ...(round < 19 ? [change(tx, 3, "1", "delete", { id: "1" })] : []),
      ], [], round < 19 ? `${tx}_3` : `${tx}_2`);
      store.compact(HANDLE);
      if (round < 19) {
        assert.deepEqual(log.all().map((r) => r.operation), ["delete"]);
      }
    }
    assert.deepEqual(log.all().map((r) => ({ ...r })), [
      { operation: "delete", offset_str: "19_3" },
      { operation: "insert", offset_str: "20_0" },
      { operation: "update", offset_str: "20_2" },
    ]);
    // A purge makes earlier offsets refetch, so it still leaves a single insert.
    store.compact(HANDLE, { purgeTombstones: true });
    assert.deepEqual(log.all().map((r) => r.operation), ["insert"]);
    const [row] = store.readChunk(HANDLE, "-1", 10).entries;
    assert.deepEqual(row && "value" in row && row.value, { id: "1", v: "b19", w: "w" });
  } finally {
    store.close();
  }
});
