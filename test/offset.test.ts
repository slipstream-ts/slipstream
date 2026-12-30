import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  compareNumericOffsets,
  compareOffsets,
  formatLsn,
  formatOffset,
  incrementOffset,
  isValidShapeOffset,
  parseConcreteOffset,
  parseLsn,
  pgTimestampUsToUnixMs,
  unixMsToPgTimestampUs,
} from "../src/offset.ts";

describe("Offsets and LSN utilities", () => {
  it("validates shape offsets accurately", () => {
    assert.equal(isValidShapeOffset("-1"), true);
    assert.equal(isValidShapeOffset("now"), true);
    assert.equal(isValidShapeOffset("0_0"), true);
    assert.equal(isValidShapeOffset("18446744073709551615_42"), true);
    assert.equal(isValidShapeOffset(""), false);
    assert.equal(isValidShapeOffset("0"), false);
    assert.equal(isValidShapeOffset("-2"), false);
    assert.equal(isValidShapeOffset("12_-1"), false);
    assert.equal(isValidShapeOffset("abc_0"), false);
  });

  it("parses and compares offsets in strict log order", () => {
    assert.deepEqual(parseConcreteOffset("23803720_3"), {
      txOffset: 23803720n,
      opOffset: 3,
    });
    assert.equal(parseConcreteOffset("-1"), null);
    assert.equal(formatOffset(999n, 7), "999_7");

    const unordered = ["100_2", "0_0", "-1", "20_0", "100_0", "0_5", "9_99"];
    unordered.sort(compareOffsets);
    assert.deepEqual(unordered, [
      "-1",
      "0_0",
      "0_5",
      "9_99",
      "20_0",
      "100_0",
      "100_2",
    ]);
  });

  it("round-trips 64-bit PostgreSQL LSNs in X/Y hex and decimal formats", () => {
    const lsn = 0x00000002_16b37480n;
    const formatted = formatLsn(lsn);
    assert.equal(formatted, "2/16B37480");
    assert.equal(parseLsn(formatted), lsn);
    assert.equal(parseLsn(lsn.toString(10)), lsn);
    assert.equal(formatLsn(0n), "0/0");
  });

  it("rejects offsets and LSNs with a missing or oversized part", () => {
    for (const offset of ["_1", "1_", "_", "1__2", "1_9007199254740992"]) {
      assert.equal(parseConcreteOffset(offset), null, offset);
    }
    assert.equal(parseLsn("FFFFFFFF/FFFFFFFF"), 0xffffffff_ffffffffn);
    for (const lsn of ["", "/1", "1/", "1/2/3", "100000000/0", "0/100000000"]) {
      assert.throws(() => parseLsn(lsn), Error, lsn);
    }
  });

  it("moves an offset to the next position in log order", () => {
    assert.equal(incrementOffset("5_3"), "5_4");
    assert.equal(incrementOffset("5_3", 4), "5_7");
    assert.equal(incrementOffset("0_inf"), "1_0");
    assert.equal(incrementOffset("41_inf"), "42_0");
    assert.equal(incrementOffset("41_inf", 3), "42_2");
    assert.equal(incrementOffset("-1"), "0_0");
    assert.equal(compareOffsets("5_inf", "5_9"), 1);
    assert.equal(compareOffsets("5_1", "5_1"), 0);
    assert.equal(compareNumericOffsets(5n, 2, 5n, 1), 1);
    assert.equal(compareNumericOffsets(5n, 1, 5n, 2), -1);
    assert.equal(compareNumericOffsets(5n, 1, 5n, 1), 0);
  });

  it("converts between Unix ms and PostgreSQL 2000-01-01 timestamps", () => {
    const unixMs = 1_764_828_000_000;
    const pgUs = unixMsToPgTimestampUs(unixMs);
    assert.equal(pgTimestampUsToUnixMs(pgUs), unixMs);
  });
});
