/**
 * Unit tests ported from upstream ElectricSQL:
 * - `packages/sync-service/test/electric/postgres/xid_test.exs`
 * - `packages/sync-service/test/electric/shape_cache/log_chunker_test.exs`
 * - `packages/sync-service/test/electric/replication/log_offset_test.exs` (`0_inf` virtual offsets)
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  DEFAULT_CHUNK_BYTES_THRESHOLD,
  fitIntoChunk,
} from "../src/engine/log-chunker.ts";
import {
  compareOffsets,
  formatOffset,
  incrementOffset,
  isValidShapeOffset,
  LAST_SNAPSHOT_OFFSET,
  parseConcreteOffset,
} from "../src/offset.ts";
import {
  compareSnapshots,
  compareXid,
  formatPgSnapshotWire,
  isAfterSnapshot,
  isVisibleInSnapshot,
  isXidEq,
  isXidLt,
  parsePgSnapshot,
  toXid8,
} from "../src/pg/xid.ts";

describe("Upstream Port: Electric.Postgres.Xid & Snapshot Visibility", () => {
  it("parses pg_current_snapshot() strings and serializes wire format", () => {
    const emptyXip = parsePgSnapshot("742:742:");
    assert.deepEqual(emptyXip, { xmin: 742n, xmax: 742n, xipList: [] });
    assert.deepEqual(formatPgSnapshotWire(emptyXip), {
      xmin: "742",
      xmax: "742",
      xip_list: [],
    });

    const withActive = parsePgSnapshot("100:108:102,105,107");
    assert.deepEqual(withActive, {
      xmin: 100n,
      xmax: 108n,
      xipList: [102n, 105n, 107n],
    });
    assert.deepEqual(formatPgSnapshotWire(withActive), {
      xmin: "100",
      xmax: "108",
      xip_list: ["102", "105", "107"],
    });
  });

  it("evaluates xmin/xmax/xip_list transaction visibility and post-snapshot ordering", () => {
    const snap = parsePgSnapshot("100:108:102,105");

    // Committed before xmin -> visible
    assert.equal(isVisibleInSnapshot(99, snap), true);
    // Committed between [xmin, xmax) and NOT in xip_list -> visible
    assert.equal(isVisibleInSnapshot(100, snap), true);
    assert.equal(isVisibleInSnapshot(101, snap), true);
    assert.equal(isVisibleInSnapshot(103, snap), true);
    assert.equal(isVisibleInSnapshot(107, snap), true);

    // Parallel active in xip_list -> NOT visible in snapshot!
    assert.equal(isVisibleInSnapshot(102, snap), false);
    assert.equal(isVisibleInSnapshot(105, snap), false);
    assert.equal(isAfterSnapshot(102, snap), false);

    // >= xmax -> NOT visible in snapshot AND strictly after snapshot
    assert.equal(isVisibleInSnapshot(108, snap), false);
    assert.equal(isVisibleInSnapshot(120, snap), false);
    assert.equal(isAfterSnapshot(108, snap), true);
    assert.equal(isAfterSnapshot(120, snap), true);
  });

  it("uses snapshot visibility across real wraparound until the WAL insertion bound", () => {
    const snap = { ...parsePgSnapshot("4294967293:4294967301:4294967294"), walInsertLsn: 20n };
    assert.equal(isVisibleInSnapshot(0xfffffffe, snap, 15n), false); // in progress
    assert.equal(isVisibleInSnapshot(3, snap, 20n), true); // visible after wrap
    assert.equal(isVisibleInSnapshot(5, snap, 20n), false); // xmax
    assert.equal(isVisibleInSnapshot(3, snap, 21n), false); // later reuse
  });

  it("handles 32-bit XID modular wraparound arithmetic and 64-bit epoch reconstruction", () => {
    // 32-bit wraparound: 0xFFFFFFFE < 5 in modulo 2^32 signed half-space
    assert.equal(isXidLt(0xfffffffen, 5n), true);
    assert.equal(compareXid(0xfffffffen, 5n), -1);
    assert.equal(compareXid(5n, 0xfffffffen), 1);
    assert.equal(isXidEq(42n, 42n), true);

    // Epoch promotion via reference xid8 (epoch 3)
    const refXid8 = (3n << 32n) | 100n;
    const promoted = toXid8(105, refXid8);
    assert.equal(promoted, (3n << 32n) | 105n);

    // Wraparound across epoch boundary: ref is (3 << 32) | 0xFFFFFFFE, raw xid is 4 -> epoch 4!
    const boundaryRef = (3n << 32n) | 0xfffffffen;
    assert.equal(toXid8(4, boundaryRef), (4n << 32n) | 4n);

    const s1 = parsePgSnapshot("100:105:102");
    const s2 = parsePgSnapshot("102:108:104");
    assert.equal(compareSnapshots(s1, s2), -1);
    assert.equal(compareSnapshots(s2, s1), 1);
    assert.equal(compareSnapshots(s1, s1), 0);
  });
});

describe("Upstream Port: Electric.ShapeCache.LogChunker & Virtual Snapshot Offsets", () => {
  it("accumulates byte sizes up to threshold and resets to 0 when threshold is reached", () => {
    assert.equal(DEFAULT_CHUNK_BYTES_THRESHOLD, 10 * 1024 * 1024);

    // 0-byte entry never triggers a split
    assert.deepEqual(fitIntoChunk(0, 500, 1000), {
      exceeded: false,
      chunkBytesSize: 500,
    });

    // Below threshold -> accumulates
    assert.deepEqual(fitIntoChunk(499, 500, 1000), {
      exceeded: false,
      chunkBytesSize: 999,
    });

    // Exact threshold -> closes chunk and resets to 0
    assert.deepEqual(fitIntoChunk(500, 500, 1000), {
      exceeded: true,
      chunkBytesSize: 0,
    });

    // Above threshold -> closes chunk and resets to 0
    assert.deepEqual(fitIntoChunk(1500, 200, 1000), {
      exceeded: true,
      chunkBytesSize: 0,
    });
  });

  it("supports <tx>_inf virtual snapshot offsets in strict log ordering", () => {
    assert.equal(LAST_SNAPSHOT_OFFSET, "0_inf");
    assert.equal(isValidShapeOffset("0_inf"), true);
    assert.equal(isValidShapeOffset("123_inf"), true);

    const parsed = parseConcreteOffset("0_inf");
    assert.deepEqual(parsed, {
      txOffset: 0n,
      opOffset: Number.POSITIVE_INFINITY,
    });
    assert.equal(formatOffset(0n, Number.POSITIVE_INFINITY), "0_inf");

    assert.ok(compareOffsets("-1", "0_0") < 0);
    assert.ok(compareOffsets("0_0", "0_999999") < 0);
    assert.ok(compareOffsets("0_999999", "0_inf") < 0);
    assert.ok(compareOffsets("0_inf", "1_0") < 0);
    assert.equal(incrementOffset("0_inf"), "1_0");
  });
});
