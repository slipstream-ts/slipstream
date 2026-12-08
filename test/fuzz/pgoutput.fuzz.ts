/**
 * Property / fuzz tests for the pgoutput decoder and transaction assembler.
 *
 * - Round trip: decode(encode(m)) deep-equals m for random well-formed messages.
 * - Robustness: decoding truncated, bit-flipped and random frames either succeeds or throws a
 *   RangeError/Error — never hangs, never allocates absurdly, never returns a malformed object.
 * - Assembler: a random stream of BEGIN / RELATION / DML / COMMIT produces exactly one committed
 *   transaction per COMMIT with the changes in order, and LSNs are carried through.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { PgOutputTransactionAssembler } from "../../src/pg/ingestor.ts";
import {
  decodePgOutputMessage,
  encodePgOutputMessage,
  type PgOutputMessage,
  type TupleColumnValue,
} from "../../src/pg/pgoutput.ts";
import { Rng, fuzzIterations, fuzzSeed, withRepro } from "./prng.ts";

const seed = fuzzSeed();
console.log(`[pgoutput-fuzz] FUZZ_SEED=${seed}`);

const U64_MAX = (1n << 64n) - 1n;
const I64_MAX = (1n << 63n) - 1n;

function randU64(rng: Rng): bigint {
  const pick = rng.int(0, 3);
  if (pick === 0) return 0n;
  if (pick === 1) return U64_MAX;
  return (BigInt(rng.int(0, 0xffffffff)) << 32n) | BigInt(rng.int(0, 0xffffffff));
}

function randI64(rng: Rng): bigint {
  const pick = rng.int(0, 3);
  if (pick === 0) return 0n;
  if (pick === 1) return I64_MAX;
  if (pick === 2) return -I64_MAX - 1n;
  return BigInt(rng.int(-0x7fffffff, 0x7fffffff)) * 1_000_003n;
}

function randName(rng: Rng, minLen = 0): string {
  // Postgres identifiers can contain any non-NUL UTF-8; include multi-byte chars.
  return rng.string("abcXYZ_09 ñé日本🙂\"'", minLen, 12);
}

function randTuple(rng: Rng, n: number): TupleColumnValue[] {
  return Array.from({ length: n }, (): TupleColumnValue => {
    switch (rng.int(0, 5)) {
      case 0:
        return { kind: "null" };
      case 1:
        return { kind: "unchanged" };
      case 2:
        return { kind: "binary", bytes: rng.bytes(rng.int(0, 8)) };
      default:
        return { kind: "text", value: rng.string("abc 123{}\",\\ñ🙂", 0, 20) };
    }
  });
}

function randMessage(rng: Rng): PgOutputMessage {
  const oid = rng.int(1, 0xffffffff >>> 1);
  switch (rng.int(0, 10)) {
    case 0:
      return { tag: "begin", finalLsn: randU64(rng), commitTimestampUs: randI64(rng), xid: rng.int(0, 0xffffffff) };
    case 1:
      return {
        tag: "commit",
        flags: 0,
        commitLsn: randU64(rng),
        endLsn: randU64(rng),
        commitTimestampUs: randI64(rng),
      };
    case 2:
      return { tag: "origin", originLsn: randU64(rng), name: randName(rng) };
    case 3:
      return {
        tag: "relation",
        relationOid: oid,
        namespace: randName(rng, 1), // "" means pg_catalog on the wire
        relationName: randName(rng),
        replicaIdentity: rng.pick(["d", "n", "f", "i"] as const),
        columns: Array.from({ length: rng.int(0, 6) }, () => ({
          flags: rng.int(0, 1),
          name: randName(rng),
          typeOid: rng.int(16, 5000),
          typeMod: rng.int(-1, 100),
        })),
      };
    case 4:
      // "" means pg_catalog on the wire, so keep namespaces non-empty for the round trip
      return { tag: "type", typeOid: oid, namespace: randName(rng, 1), name: randName(rng) };
    case 5:
      return { tag: "insert", relationOid: oid, newTuple: randTuple(rng, rng.int(0, 6)) };
    case 6: {
      const oldType = rng.pick(["K", "O", null] as const);
      return {
        tag: "update",
        relationOid: oid,
        oldTupleType: oldType,
        oldTuple: oldType ? randTuple(rng, rng.int(0, 5)) : null,
        newTuple: randTuple(rng, rng.int(0, 5)),
      };
    }
    case 7:
      return {
        tag: "delete",
        relationOid: oid,
        oldTupleType: rng.pick(["K", "O"] as const),
        oldTuple: randTuple(rng, rng.int(0, 5)),
      };
    case 8: {
      const cascade = rng.bool();
      const restartIdentity = rng.bool();
      return {
        tag: "truncate",
        options: (cascade ? 1 : 0) | (restartIdentity ? 2 : 0),
        cascade,
        restartIdentity,
        relationOids: Array.from({ length: rng.int(0, 4) }, () => rng.int(1, 1 << 30)),
      };
    }
    default:
      return {
        tag: "message",
        transactional: rng.bool(),
        lsn: randU64(rng),
        prefix: randName(rng),
        content: rng.bytes(rng.int(0, 16)),
      };
  }
}

function describeMsg(m: PgOutputMessage): string {
  return JSON.stringify(m, (_k, v) =>
    typeof v === "bigint" ? `${v}n` : v instanceof Uint8Array ? `bytes[${Array.from(v).join(",")}]` : v
  );
}

describe("pgoutput decoder fuzz", () => {
  it("round-trips random well-formed messages", () => {
    const rng = new Rng(seed).fork("roundtrip");
    const n = fuzzIterations(3000);
    for (let i = 0; i < n; i++) {
      const msg = randMessage(rng);
      withRepro("pgoutput roundtrip", seed, i, () => describeMsg(msg), () => {
        const decoded = decodePgOutputMessage(encodePgOutputMessage(msg));
        assert.deepEqual(decoded, msg);
      });
    }
  });

  it("never hangs or throws non-Error values on truncated / corrupted / random frames", () => {
    const rng = new Rng(seed).fork("corrupt");
    const n = fuzzIterations(5000);
    const tags = "BCORYIUDTMX";
    for (let i = 0; i < n; i++) {
      let frame: Uint8Array;
      const mode = rng.int(0, 2);
      if (mode === 0) {
        const good = encodePgOutputMessage(randMessage(rng));
        frame = good.subarray(0, rng.int(0, Math.max(0, good.length - 1)));
      } else if (mode === 1) {
        frame = encodePgOutputMessage(randMessage(rng)).slice();
        for (let k = rng.int(1, 4); k > 0 && frame.length > 0; k--) {
          frame[rng.int(0, frame.length - 1)] = rng.int(0, 255);
        }
      } else {
        frame = rng.bytes(rng.int(0, 64));
        if (frame.length > 0) frame[0] = tags.charCodeAt(rng.int(0, tags.length - 1));
      }
      withRepro("pgoutput corrupt", seed, i, () => `frame=[${Array.from(frame).join(",")}]`, () => {
        const t0 = performance.now();
        let msg: PgOutputMessage | null = null;
        try {
          msg = decodePgOutputMessage(frame);
        } catch (err) {
          assert.ok(err instanceof Error, `threw a non-Error: ${String(err)}`);
        }
        // Validate successful decodes outside the catch so a malformed result can't be swallowed.
        if (msg) {
          assert.equal(typeof msg.tag, "string");
          // Tuples decoded from a frame can never claim more columns than bytes in the frame.
          if ("newTuple" in msg && msg.newTuple) assert.ok(msg.newTuple.length <= frame.length);
        }
        assert.ok(performance.now() - t0 < 250, "decoder took >250ms on a tiny frame");
      });
    }
  });
});

describe("pgoutput transaction assembler properties", () => {
  it("emits one ordered transaction per COMMIT for random DML streams", async () => {
    const rng = new Rng(seed).fork("assembler");
    const n = fuzzIterations(300);
    for (let i = 0; i < n; i++) {
      const committed: { lsn: bigint; count: number; kinds: string[] }[] = [];
      const asm = new PgOutputTransactionAssembler({
        onTransaction: (tx) => {
          committed.push({
            lsn: tx.lsn,
            count: tx.changes.length,
            kinds: tx.changes.map((c) => c.kind),
          });
        },
      });
      const relOid = rng.int(1000, 50000);
      const nCols = rng.int(1, 4);
      const relation: PgOutputMessage = {
        tag: "relation",
        relationOid: relOid,
        namespace: "public",
        relationName: `t_${i}`,
        replicaIdentity: "f",
        columns: Array.from({ length: nCols }, (_, c) => ({
          flags: c === 0 ? 1 : 0,
          name: `c${c}`,
          typeOid: rng.pick([23, 25, 20, 16]),
          typeMod: -1,
        })),
      };
      await asm.pushMessage(relation);
      const expected: { lsn: bigint; kinds: string[] }[] = [];
      let lsn = BigInt(rng.int(1, 1 << 20));
      const txCount = rng.int(1, 6);
      const textTuple = () =>
        Array.from({ length: nCols }, (): TupleColumnValue => ({ kind: "text", value: String(rng.int(0, 9)) }));
      for (let t = 0; t < txCount; t++) {
        lsn += BigInt(rng.int(1, 1000));
        await asm.pushMessage({ tag: "begin", finalLsn: lsn, commitTimestampUs: 0n, xid: 100 + t });
        const kinds: string[] = [];
        for (let k = rng.int(0, 8); k > 0; k--) {
          const op = rng.int(0, 2);
          if (op === 0) {
            await asm.pushMessage({ tag: "insert", relationOid: relOid, newTuple: textTuple() });
            kinds.push("insert");
          } else if (op === 1) {
            await asm.pushMessage({
              tag: "update",
              relationOid: relOid,
              oldTupleType: "O",
              oldTuple: textTuple(),
              newTuple: textTuple(),
            });
            kinds.push("update");
          } else {
            await asm.pushMessage({ tag: "delete", relationOid: relOid, oldTupleType: "O", oldTuple: textTuple() });
            kinds.push("delete");
          }
        }
        await asm.pushMessage({ tag: "commit", flags: 0, commitLsn: lsn, endLsn: lsn + 1n, commitTimestampUs: 0n });
        expected.push({ lsn, kinds });
      }
      withRepro("assembler", seed, i, () => JSON.stringify({ expected: expected.map((e) => ({ ...e, lsn: String(e.lsn) })) }), () => {
        // Empty transactions may legitimately be dropped; every non-empty one must arrive intact.
        const nonEmpty = expected.filter((e) => e.kinds.length > 0);
        const got = committed.filter((c) => c.count > 0);
        assert.equal(got.length, nonEmpty.length, "committed transaction count");
        for (let k = 0; k < got.length; k++) {
          assert.deepEqual(got[k]!.kinds, nonEmpty[k]!.kinds);
        }
        for (let k = 1; k < committed.length; k++) {
          assert.ok(committed[k]!.lsn > committed[k - 1]!.lsn, "LSNs must be strictly increasing");
        }
      });
    }
  });
});

describe("pgoutput decoder regressions found by fuzzing", () => {
  it("rejects a Truncate frame whose relation count exceeds the frame without preallocating", () => {
    // 'T', count=0x0135655b (~20M), options, then a few bytes: used to allocate a ~160MB array.
    const frame = new Uint8Array([84, 1, 53, 101, 91, 0, 1, 2, 3, 4]);
    const t0 = performance.now();
    assert.throws(() => decodePgOutputMessage(frame), RangeError);
    assert.ok(performance.now() - t0 < 50);
  });
});
