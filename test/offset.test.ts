import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  compareOffsets,
  formatLsn,
  formatOffset,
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

  it("converts between Unix ms and PostgreSQL 2000-01-01 timestamps", () => {
    const unixMs = 1_764_828_000_000;
    const pgUs = unixMsToPgTimestampUs(unixMs);
    assert.equal(pgTimestampUsToUnixMs(pgUs), unixMs);
  });
});
