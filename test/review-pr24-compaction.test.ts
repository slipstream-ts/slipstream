/**
 * Review of PR #24: log compaction must not change what a resuming client reads.
 */
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import type { ShapeLogOffset } from "../src/offset.ts";
import type { ShapeLogStore, StoredLogEntry } from "../src/storage/interface.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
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
  ["MemoryShapeLogStore", () => new MemoryShapeLogStore()],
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
