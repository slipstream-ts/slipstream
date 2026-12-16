/**
 * Unit tests for the checks that notice a database with another history than the one
 * the server applied (issue #139): cluster identity, log end, timeline switch point,
 * and the replay check of the last applied commit. The end-to-end restores run in
 * test/database-restore.test.ts.
 */
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import {
  checkDatabaseHistory,
  HistoryDivergedError,
  parseTimelineHistory,
  planReplayCheck,
  ReplayRelationGuard,
  ReplayVerifier,
  type SystemIdentification,
} from "../src/pg/database-history.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import { PgOutputTransactionAssembler, type SchemaChangeEvent } from "../src/pg/ingestor.ts";
import type { AppliedCommit } from "../src/storage/interface.ts";
import type { CommittedTransaction, RelationInfo } from "../src/types.ts";

const current = (over: Partial<SystemIdentification> = {}): SystemIdentification => ({
  systemId: "7400000000000000001",
  timeline: 1,
  xlogPos: 0x5000n,
  ...over,
});

const noSwitchPoint = async () => {
  throw new Error("timeline history must not be read");
};

describe("checkDatabaseHistory", () => {
  it("accepts the same cluster, timeline and a log end at or past the saved position", async () => {
    for (const xlogPos of [0x4000n, 0x5000n]) {
      const res = await checkDatabaseHistory({
        current: current({ xlogPos }),
        stored: { systemId: "7400000000000000001", timeline: 1 },
        storedLsn: 0x4000n,
        readSwitchPoint: noSwitchPoint,
      });
      assert.deepEqual(res, { kind: "same" });
    }
  });

  it("has nothing to compare before anything was applied", async () => {
    const res = await checkDatabaseHistory({
      current: current({ systemId: "other", xlogPos: 1n }),
      stored: { systemId: "7400000000000000001", timeline: 1 },
      storedLsn: 0n,
      readSwitchPoint: noSwitchPoint,
    });
    assert.equal(res.kind, "same");
  });

  it("notices another cluster", async () => {
    const res = await checkDatabaseHistory({
      current: current({ systemId: "7499999999999999999" }),
      stored: { systemId: "7400000000000000001", timeline: 1 },
      storedLsn: 0x4000n,
      readSwitchPoint: noSwitchPoint,
    });
    assert.equal(res.kind, "changed");
    assert.match((res as { reason: string }).reason, /another Postgres cluster/);
  });

  it("notices a log that ends before the saved position, also without a saved identity", async () => {
    for (const stored of [{ systemId: "7400000000000000001", timeline: 1 }, null]) {
      const res = await checkDatabaseHistory({
        current: current({ xlogPos: 0x3fffn }),
        stored,
        storedLsn: 0x4000n,
        readSwitchPoint: noSwitchPoint,
      });
      assert.equal(res.kind, "changed");
      assert.match((res as { reason: string }).reason, /restored to an earlier state/);
    }
  });

  it("keeps the history when the new timeline left the old one at or after the saved position", async () => {
    for (const switchPoint of [0x4000n, 0x4800n]) {
      const asked: number[] = [];
      const res = await checkDatabaseHistory({
        current: current({ timeline: 3 }),
        stored: { systemId: "7400000000000000001", timeline: 2 },
        storedLsn: 0x4000n,
        readSwitchPoint: async (tli) => {
          asked.push(tli);
          return switchPoint;
        },
      });
      assert.deepEqual(res, { kind: "same" });
      assert.deepEqual(asked, [2]);
    }
  });

  it("notices a timeline that left the old one before the saved position, or does not descend from it", async () => {
    for (const switchPoint of [0x3fffn, null]) {
      const res = await checkDatabaseHistory({
        current: current({ timeline: 2 }),
        stored: { systemId: "7400000000000000001", timeline: 1 },
        storedLsn: 0x4000n,
        readSwitchPoint: async () => switchPoint,
      });
      assert.equal(res.kind, "changed");
      assert.match((res as { reason: string }).reason, /timeline 1 to 2/);
    }
  });
});

describe("parseTimelineHistory", () => {
  const file = "1\t0/3000148\tno recovery target specified\n\n2\t0/5000060\tat restore point \"x\"\n";

  it("finds where each ancestor timeline ended", () => {
    assert.equal(parseTimelineHistory(file, 1), 0x3000148n);
    assert.equal(parseTimelineHistory(file, 2), 0x5000060n);
    assert.equal(parseTimelineHistory(file, 3), null);
  });

  it("reads a hex bytea too", () => {
    const hex = `\\x${Buffer.from(file).toString("hex")}`;
    assert.equal(parseTimelineHistory(hex, 2), 0x5000060n);
  });
});

const lastCommit: AppliedCommit = {
  lsn: 0x2000n,
  commitRecordLsn: 0x1fd0n,
  xid: 750,
  commitTimestampUs: 800_000_000_000_000n,
};

const tx = (over: Partial<CommittedTransaction>): CommittedTransaction => ({
  xid: lastCommit.xid,
  lsn: lastCommit.lsn,
  commitRecordLsn: lastCommit.commitRecordLsn,
  commitTimestampUs: lastCommit.commitTimestampUs,
  changes: [],
  ...over,
});

describe("planReplayCheck", () => {
  it("starts at the saved position when the slot already confirmed the last commit", () => {
    for (const confirmed of [0x2000n, 0x2100n]) {
      const plan = planReplayCheck({ storedLsn: 0x2000n, lastCommit, slotConfirmedLsn: confirmed });
      assert.equal(plan.startLsn, 0x2000n);
      assert.equal(plan.verifier, null);
    }
  });

  it("starts at the saved position without a recorded commit or slot position", () => {
    assert.equal(planReplayCheck({ storedLsn: 0x2000n, lastCommit: null, slotConfirmedLsn: 0x10n }).verifier, null);
    assert.equal(planReplayCheck({ storedLsn: 0x2000n, lastCommit, slotConfirmedLsn: null }).verifier, null);
  });

  it("starts at the slot and expects no commit up to the saved position when the slot vouches only for the last commit", () => {
    const plan = planReplayCheck({ storedLsn: 0x3000n, lastCommit, slotConfirmedLsn: 0x2400n });
    assert.equal(plan.startLsn, 0x2400n);
    assert.ok(plan.verifier?.isVerified);
    assert.throws(() => plan.verifier!.onCommit(tx({ lsn: 0x2800n, xid: 760 })), HistoryDivergedError);
    const ok = planReplayCheck({ storedLsn: 0x3000n, lastCommit, slotConfirmedLsn: 0x2400n }).verifier!;
    assert.equal(ok.onCommit(tx({ lsn: 0x3100n, xid: 760 })), "apply");
  });

  it("asks for the last commit again when the slot is behind it", () => {
    const plan = planReplayCheck({ storedLsn: 0x2000n, lastCommit, slotConfirmedLsn: 0x1000n });
    assert.equal(plan.startLsn, lastCommit.commitRecordLsn);
    assert.ok(plan.verifier);
  });
});

describe("ReplayVerifier", () => {
  it("skips the resent last commit and applies what follows", () => {
    const v = new ReplayVerifier(lastCommit, 0x2000n);
    assert.equal(v.onCommit(tx({ lsn: 0x1f00n, xid: 749 })), "skip");
    v.onStreamPosition(0x1fffn);
    assert.equal(v.onCommit(tx({})), "skip");
    assert.ok(v.isVerified);
    v.onStreamPosition(0x9000n);
    assert.equal(v.onCommit(tx({ lsn: 0x2100n, xid: 751 })), "apply");
  });

  it("refuses another transaction at the last commit's position", () => {
    for (const other of [{ xid: 751 }, { commitTimestampUs: 1n }, { commitRecordLsn: 0x1fe0n }]) {
      const v = new ReplayVerifier(lastCommit, 0x2000n);
      assert.throws(() => v.onCommit(tx(other)), HistoryDivergedError);
    }
  });

  it("refuses a stream that moves past the last commit without it", () => {
    const v = new ReplayVerifier(lastCommit, 0x2000n);
    assert.throws(() => v.onCommit(tx({ lsn: 0x2010n, xid: 760 })), HistoryDivergedError);
    const k = new ReplayVerifier(lastCommit, 0x2000n);
    assert.throws(() => k.onStreamPosition(0x2000n), HistoryDivergedError);
  });

  it("refuses a commit between the last commit and a saved position past it", () => {
    const v = new ReplayVerifier(lastCommit, 0x3000n);
    assert.equal(v.onCommit(tx({})), "skip");
    assert.throws(() => v.onCommit(tx({ lsn: 0x2800n, xid: 751 })), HistoryDivergedError);
  });
});

describe("stores keep the commit and identity with the position", () => {
  const dir = mkdtempSync(path.join(tmpdir(), "dbhist-"));
  const stores = [
    ["sqlite-memory", () => new SqliteShapeLogStore(":memory:")],
    ["sqlite", () => new SqliteShapeLogStore(path.join(dir, `s-${Math.random()}.sqlite`))],
  ] as const;

  for (const [name, make] of stores) {
    it(`${name}: saves, keeps and rewinds`, () => {
      const store = make();
      assert.equal(store.getLastAppliedCommit(), null);
      assert.equal(store.getDatabaseIdentity(), null);
      store.setLastAppliedLsn(0x2000n, lastCommit);
      assert.deepEqual(store.getLastAppliedCommit(), lastCommit);
      // A lower position is ignored, with its commit.
      store.setLastAppliedLsn(0x1000n, { ...lastCommit, lsn: 0x1000n, xid: 1 });
      assert.equal(store.getLastAppliedLsn(), 0x2000n);
      assert.deepEqual(store.getLastAppliedCommit(), lastCommit);
      // A position without a commit keeps the last commit.
      store.setLastAppliedLsn(0x2100n);
      assert.deepEqual(store.getLastAppliedCommit(), lastCommit);
      store.setDatabaseIdentity({ systemId: "74", timeline: 2 });
      assert.deepEqual(store.getDatabaseIdentity(), { systemId: "74", timeline: 2 });
      store.rewindLastAppliedLsn(0x500n);
      assert.equal(store.getLastAppliedLsn(), 0x500n);
      assert.equal(store.getLastAppliedCommit(), null);
    });
  }

  it("sqlite: survives a reopen", () => {
    const file = path.join(dir, "reopen.sqlite");
    const a = new SqliteShapeLogStore(file);
    a.setLastAppliedLsn(0x2000n, lastCommit);
    a.setDatabaseIdentity({ systemId: "74", timeline: 1 });
    a.close?.();
    const b = new SqliteShapeLogStore(file);
    assert.equal(b.getLastAppliedLsn(), 0x2000n);
    assert.deepEqual(b.getLastAppliedCommit(), lastCommit);
    assert.deepEqual(b.getDatabaseIdentity(), { systemId: "74", timeline: 1 });
    b.close?.();
    rmSync(dir, { recursive: true, force: true });
  });
});

describe("ReplayRelationGuard", () => {
  const rel = (oid: number, cols: string[]): RelationInfo => ({
    oid,
    schema: "public",
    table: "t",
    replicaIdentity: "d",
    columns: cols.map((name) => ({ name, typeOid: 23, typeName: "int4", typeMod: -1, isKey: name === "id" })),
  });
  const current = rel(10, ["id", "n", "extra"]);
  const old = rel(10, ["id", "n"]);

  it("holds back a replayed commit's older relation and its return to the current form", () => {
    let replaying = true;
    const g = new ReplayRelationGuard(() => replaying);
    assert.equal(g.onSchemaChange({ previous: current, current: old }), null);
    assert.deepEqual(g.onRelation(old), { observe: false, schemaChange: null });
    replaying = false;
    assert.equal(g.onSchemaChange({ previous: old, current }), null);
    assert.deepEqual(g.onRelation(current), { observe: true, schemaChange: null });
    // Later changes are reported as usual.
    const next = rel(10, ["id"]);
    const evt = { previous: current, current: next };
    assert.equal(g.onSchemaChange(evt), evt);
    assert.deepEqual(g.onRelation(next), { observe: true, schemaChange: null });
  });

  it("reports a change against the relation from before the replay", () => {
    let replaying = true;
    const g = new ReplayRelationGuard(() => replaying);
    g.onSchemaChange({ previous: current, current: old });
    g.onRelation(old);
    replaying = false;
    const renamed = rel(10, ["id", "m"]);
    g.onSchemaChange({ previous: old, current: renamed });
    assert.deepEqual(g.onRelation(renamed), { observe: true, schemaChange: { previous: current, current: renamed } });
  });

  it("reports the replayed form when the next relation message repeats it", () => {
    let replaying = true;
    const g = new ReplayRelationGuard(() => replaying);
    g.onSchemaChange({ previous: current, current: old });
    replaying = false;
    assert.deepEqual(g.onRelation(old), { observe: true, schemaChange: { previous: current, current: old } });
  });

  it("passes relations through when nothing changed during the replay", () => {
    let replaying = true;
    const g = new ReplayRelationGuard(() => replaying);
    assert.deepEqual(g.onRelation(current), { observe: true, schemaChange: null });
    replaying = false;
    const evt = { previous: current, current: old };
    assert.equal(g.onSchemaChange(evt), evt);
  });
});

describe("ReplayRelationGuard with the assembler", () => {
  const relMsg = (oid: number, cols: string[]) => ({
    tag: "relation" as const,
    relationOid: oid,
    namespace: "public",
    relationName: "t",
    replicaIdentity: "d" as const,
    columns: cols.map((name) => ({ flags: name === "id" ? 1 : 0, name, typeOid: 23, typeMod: -1 })),
  });

  async function run(seedOid: number, seedCols: string[], replayed: ReturnType<typeof relMsg>, after: ReturnType<typeof relMsg>) {
    let replaying = true;
    const guard = new ReplayRelationGuard(() => replaying);
    const reported: SchemaChangeEvent[] = [];
    const asm = new PgOutputTransactionAssembler({
      onSchemaChange: (evt) => {
        const r = guard.onSchemaChange(evt);
        if (r) reported.push(r);
      },
      onRelation: (rel) => {
        const { schemaChange } = guard.onRelation(rel);
        if (schemaChange) reported.push(schemaChange);
      },
    });
    asm.seedRelation({
      oid: seedOid,
      schema: "public",
      table: "t",
      replicaIdentity: "d",
      columns: seedCols.map((name) => ({ name, typeOid: 23, typeName: "int4", typeMod: -1, isKey: name === "id" })),
    });
    await asm.pushMessage(replayed);
    replaying = false;
    await asm.pushMessage(after);
    return reported;
  }

  it("a table recreated after the last applied commit comes back without a schema change", async () => {
    assert.deepEqual(await run(20, ["id", "n"], relMsg(10, ["id", "n"]), relMsg(20, ["id", "n"])), []);
  });

  it("an ALTER TABLE after the last applied commit comes back without a schema change", async () => {
    assert.deepEqual(await run(10, ["id", "n", "x"], relMsg(10, ["id", "n"]), relMsg(10, ["id", "n", "x"])), []);
  });

  it("a real change after the replay is still reported against the baseline", async () => {
    const reported = await run(20, ["id", "n"], relMsg(10, ["id", "n"]), relMsg(30, ["id", "n"]));
    assert.equal(reported.length, 1);
    assert.equal(reported[0]!.previous.oid, 20);
    assert.equal(reported[0]!.current.oid, 30);
  });
});
