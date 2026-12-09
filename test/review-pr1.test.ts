/**
 * Guard for PR #1's synchronous DML fast path.
 *
 * `PgOutputTransactionAssembler.pushBinaryFrame` now handles Begin / Insert / Update /
 * Delete / Truncate / Type frames in `applySyncMessage`, a second copy of the logic in
 * `pushMessage`. Production (`startLogicalReplication`) only ever takes the fast path,
 * while other suites drive `pushMessage`, so nothing else checks that the two copies
 * agree. This test feeds the same generated message stream through both and requires
 * identical transactions and identical errors.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { PgOutputTransactionAssembler } from "../src/pg/ingestor.ts";
import { PublicationManager } from "../src/pg/publication-manager.ts";
import {
  decodePgOutputMessage,
  encodePgOutputMessage,
  type PgOutputMessage,
  type TupleColumnValue,
} from "../src/pg/pgoutput.ts";

let seed = 1;
function rnd() { seed = (seed * 1664525 + 1013904223) >>> 0; return seed / 2 ** 32; }
function pick<T>(a: T[]): T { return a[Math.floor(rnd() * a.length)]!; }

const types = [
  { oid: 23, vals: ["1", "-5", "2147483647"] },
  { oid: 25, vals: ["", "héllo 🎉", "a\"b", "NULL", "\\x00"] },
  { oid: 16, vals: ["t", "f"] },
  { oid: 17, vals: ["\\x", "\\xdeadbeef"] },
  { oid: 1007, vals: ["{}", "{1,2,NULL}", "{{1,2},{3,4}}"] },
  { oid: 1009, vals: ["{a,\"b c\",NULL}", "{\"\"}"] },
  { oid: 3802, vals: ["{\"a\": 1}", "null", "[1, 2]"] },
  { oid: 1700, vals: ["1.50", "NaN"] },
  { oid: 701, vals: ["1.5", "Infinity", "NaN"] },
  { oid: 1184, vals: ["2024-01-01 00:00:00+00"] },
  { oid: 99999, vals: ["custom", "x"] },
];

function mkRel(oid: number, ncols: number, ri: "d" | "f" | "n" | "i"): PgOutputMessage {
  const columns = [];
  for (let i = 0; i < ncols; i++) {
    const t = pick(types);
    columns.push({ flags: ri === "f" ? 1 : i === 0 ? 1 : 0, name: `c${i}`, typeOid: t.oid, typeMod: -1 });
  }
  return { tag: "relation", relationOid: oid, namespace: "public", relationName: `t${oid}`, replicaIdentity: ri, columns };
}
function tuple(rel: any, allowU: boolean, len?: number): TupleColumnValue[] {
  const n = len ?? rel.columns.length;
  const out: TupleColumnValue[] = [];
  for (let i = 0; i < n; i++) {
    const c = rel.columns[i % rel.columns.length];
    const r = rnd();
    if (r < 0.15) out.push({ kind: "null" });
    else if (r < 0.3 && allowU) out.push({ kind: "unchanged" });
    else if (r < 0.4) out.push({ kind: "binary", bytes: new Uint8Array([1, 2, 255, 0, 16]) });
    else out.push({ kind: "text", value: pick(types.find((t) => t.oid === c.typeOid)!.vals) });
  }
  return out;
}
function norm(x: any): any {
  if (x === undefined) return undefined;
  return JSON.parse(JSON.stringify(x, (_k, v) => typeof v === "bigint" ? `${v}n` : v instanceof Set ? { __set: [...v].sort() } : v));
}

describe("PR #1 review: pgoutput fast path matches pushMessage", () => {
  it("produces identical transactions and errors for the same message stream", async () => {
    let committedTxs = 0;
    let errors = 0;
    for (let iter = 0; iter < 600; iter++) {
      const a = new PgOutputTransactionAssembler();
      const b = new PgOutputTransactionAssembler();
      const msgs: PgOutputMessage[] = [];
      const rels: any[] = [];
      if (rnd() < 0.3) msgs.push({ tag: "type", typeOid: 99999, namespace: "public", name: pick(["mood", "_mood"]) });
      for (let r = 0; r < 2; r++) { const rel = mkRel(1000 + r, 1 + Math.floor(rnd() * 5), pick(["d", "f", "n", "i"])); rels.push(rel); msgs.push(rel); }
      const ntx = 1 + Math.floor(rnd() * 3);
      for (let t = 0; t < ntx; t++) {
        if (rnd() < 0.95) msgs.push({ tag: "begin", finalLsn: BigInt(100 + t), commitTimestampUs: 5n, xid: 7 + t });
        const nops = Math.floor(rnd() * 6);
        for (let o = 0; o < nops; o++) {
          const rel = pick(rels);
          const r = rnd();
          const len = rnd() < 0.1 ? rel.columns.length + (rnd() < 0.5 ? 1 : -1) : undefined;
          if (r < 0.3) msgs.push({ tag: "insert", relationOid: rel.relationOid, newTuple: tuple(rel, rnd() < 0.2, len) });
          else if (r < 0.6) { const ot = pick(["K", "O", null] as const); msgs.push({ tag: "update", relationOid: rel.relationOid, oldTupleType: ot, oldTuple: ot ? tuple(rel, rnd() < 0.2, len) : null, newTuple: tuple(rel, true, len) }); }
          else if (r < 0.85) msgs.push({ tag: "delete", relationOid: rel.relationOid, oldTupleType: pick(["K", "O"] as const), oldTuple: tuple(rel, rnd() < 0.2, len) });
          else if (r < 0.9) msgs.push({ tag: "truncate", options: 0, cascade: rnd() < 0.5, restartIdentity: rnd() < 0.5, relationOids: [rel.relationOid] });
          else if (r < 0.93) msgs.push({ tag: "origin", originLsn: 1n, name: "o" });
          else if (r < 0.96) msgs.push({ tag: "message", transactional: true, lsn: 3n, prefix: "p", content: new Uint8Array([1]) });
          else if (r < 0.98) msgs.push(mkRel(rel.relationOid, rel.columns.length, pick(["d", "f"])));
          else msgs.push({ tag: "insert", relationOid: 4242, newTuple: [] });
        }
        msgs.push({ tag: "commit", flags: 0, commitLsn: BigInt(100 + t), endLsn: BigInt(rnd() < 0.1 ? 0 : 101 + t), commitTimestampUs: 5n });
      }
      for (const m of msgs) {
        let ra: any, rb: any, ea: any, eb: any;
        try { ra = await a.pushBinaryFrame(encodePgOutputMessage(m)); } catch (e) { ea = (e as Error).message; }
        try { rb = await b.pushMessage(m); } catch (e) { eb = (e as Error).message; }
        assert.deepEqual(ea, eb, `error mismatch iter ${iter}`);
            if (ea !== undefined) errors++;
            if (ra) committedTxs++;
        assert.deepEqual(norm(ra), norm(rb), `result mismatch iter ${iter} ${JSON.stringify(norm(m))}`);
      }
    }
    // The corpus must actually exercise commits and the error paths.
    assert.ok(committedTxs > 500, `only ${committedTxs} transactions committed`);
    assert.ok(errors > 5, `only ${errors} error cases`);
  });

  it("returns synchronously for DML frames and freezes shared EMPTY_UNCHANGED_SET", async () => {
    const assembler = new PgOutputTransactionAssembler();
    await assembler.pushBinaryFrame(
      encodePgOutputMessage({
        tag: "relation",
        relationOid: 7001,
        namespace: "public",
        relationName: "items",
        replicaIdentity: "d",
        columns: [{ flags: 1, name: "id", typeOid: 23, typeMod: -1 }],
      })
    );
    const beginRes = assembler.pushBinaryFrame(
      encodePgOutputMessage({ tag: "begin", finalLsn: 10n, commitTimestampUs: 1n, xid: 1 })
    );
    assert.equal(beginRes, null);
    const updateRes = assembler.pushBinaryFrame(
      encodePgOutputMessage({
        tag: "update",
        relationOid: 7001,
        oldTupleType: null,
        oldTuple: null,
        newTuple: [{ kind: "text", value: "1" }],
      })
    );
    assert.equal(updateRes, null);
    const committed = await assembler.pushBinaryFrame(
      encodePgOutputMessage({
        tag: "commit",
        flags: 0,
        commitLsn: 10n,
        endLsn: 11n,
        commitTimestampUs: 1n,
      })
    );
    assert.ok(committed);
    const updateChange = committed.changes[0]!;
    assert.equal(updateChange.kind, "update");
    assert.equal(updateChange.unchangedToastColumns.size, 0);
    assert.throws(() => updateChange.unchangedToastColumns.add("id"), TypeError);
    assert.throws(() => updateChange.unchangedToastColumns.delete("id"), TypeError);
    assert.throws(() => updateChange.unchangedToastColumns.clear(), TypeError);
  });

  it("batches pg_class catalog checks into a single IN (...) query and rejects invalid OIDs", async () => {
    const executedSql: string[] = [];
    const pub = new PublicationManager({
      databaseUrl: "postgres://localhost:5432/fake",
      publicationName: "electric_pub",
      updateDebounceTimeoutMs: 5,
      overrideAddTableToPublication: async () => {},
    });
    (
      pub as unknown as {
        withClient: <T>(fn: (client: unknown) => Promise<T>) => Promise<T>;
      }
    ).withClient = async (fn) =>
      fn({
        async query(sql: string) {
          executedSql.push(sql);
          if (sql.includes("FROM pg_publication p")) {
            return [{ rows: [{ can_alter_publication: "t", publishes_all_operations: "t", publishes_generated_columns: "f" }] }];
          }
          if (sql.includes("FROM pg_publication_rel")) {
            return [{ rows: [] }];
          }
          if (sql.includes("JOIN pg_namespace pn")) {
            return [{
              rows: [
                { oid: "1001", schema: "public", table: "t1", replident: "d" },
                { oid: "1002", schema: "public", table: "t2", replident: "f" },
                { oid: "1003", schema: "public", table: "t3", replident: "d" },
              ],
            }];
          }
          return [{ rows: [] }];
        },
      });

    try {
      await Promise.all([
        pub.addShape("s1", { oid: 1001, schema: "public", table: "t1" }),
        pub.addShape("s2", { oid: 1002, schema: "public", table: "t2" }),
        pub.addShape("s3", { oid: 1003, schema: "public", table: "t3" }),
      ]);
      const catalogChecks = executedSql.filter((s) => s.includes("WHERE pc.oid IN"));
      assert.equal(catalogChecks.length, 1);
      assert.match(catalogChecks[0]!, /WHERE pc\.oid IN \(1001, 1002, 1003\)/);
      assert.equal(executedSql.filter((s) => s.includes("WHERE pc.oid =")).length, 0);
      assert.equal(executedSql.filter((s) => s.includes("SELECT relreplident FROM pg_class")).length, 0);

      await assert.rejects(
        () => pub.addShape("bad", { oid: Number.NaN, schema: "public", table: "bad_t" }),
        /Invalid PostgreSQL relation OID/
      );
    } finally {
      await pub.close();
    }
  });

  it("rejects oversized TupleData and Relation column counts before preallocating", () => {
    // 'I', oid=1 (4B), 'N', numCols=30000 (0x7530) with 0 column bytes remaining
    const badInsert = new Uint8Array([0x49, 0, 0, 0, 1, 0x4e, 0x75, 0x30]);
    assert.throws(() => decodePgOutputMessage(badInsert), RangeError);

    // 'R', oid=1, ns="p\0", name="t\0", repl='d', numCols=30000 with 0 column bytes remaining
    const badRel = new Uint8Array([0x52, 0, 0, 0, 1, 0x70, 0, 0x74, 0, 0x64, 0x75, 0x30]);
    assert.throws(() => decodePgOutputMessage(badRel), RangeError);
  });
});
