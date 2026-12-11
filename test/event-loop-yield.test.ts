/**
 * Regression tests for issue #79: bulk work must not hold the event loop.
 *
 * While Postgres has WAL frames queued, the replication loop never waits for I/O, so
 * every request (health checks included) used to wait until the whole burst had been
 * applied. Streamed snapshot batches had the same problem. These tests drive the
 * pgoutput assembler and the snapshot worker the way the server does and check that
 * the event loop gets a turn during the work, and that commits are still applied
 * whole and in order.
 *
 * The end-to-end measurement is the performance gate (`test/perf`, "... does not make
 * other requests wait").
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { DEFAULT_TURN_BUDGET_MS, nextEventLoopTurn, TurnBudget } from "../src/event-loop.ts";
import { PgOutputTransactionAssembler } from "../src/pg/ingestor.ts";
import { encodePgOutputMessage, type PgOutputMessage } from "../src/pg/pgoutput.ts";
import { WorkerSnapshotProvider } from "../src/pg/snapshot-worker.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import type { CommittedTransaction } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

function busyWait(ms: number): void {
  const until = performance.now() + ms;
  while (performance.now() < until) {
    // Spin: stands in for synchronous SQLite and shape work.
  }
}

/**
 * Records every event loop turn (a setImmediate chain) until stopped, and the longest
 * time between two turns: how long a request arriving at the worst moment would wait.
 */
function watchTurns(): { stop(): { turns: number; worstGapMs: number } } {
  let running = true;
  let turns = 0;
  let last = performance.now();
  let worstGapMs = 0;
  const tick = () => {
    const now = performance.now();
    worstGapMs = Math.max(worstGapMs, now - last);
    last = now;
    turns++;
    if (running) setImmediate(tick);
  };
  setImmediate(tick);
  return {
    stop() {
      running = false;
      const now = performance.now();
      worstGapMs = Math.max(worstGapMs, now - last);
      return { turns, worstGapMs };
    },
  };
}

const RELATION_OID = 79_001;

function frame(msg: PgOutputMessage): Uint8Array {
  return encodePgOutputMessage(msg);
}

function relationFrame(): Uint8Array {
  return frame({
    tag: "relation",
    relationOid: RELATION_OID,
    namespace: "public",
    relationName: "burst",
    replicaIdentity: "d",
    columns: [{ flags: 1, name: "id", typeOid: 23, typeMod: -1 }],
  });
}

/** `txs` committed transactions of `rowsPerTx` inserts each, as WAL frames. */
function walBurst(txs: number, rowsPerTx: number, firstId = 1): Uint8Array[] {
  const frames: Uint8Array[] = [];
  let id = firstId;
  for (let t = 0; t < txs; t++) {
    const lsn = BigInt(1_000 + t * 10);
    frames.push(frame({ tag: "begin", finalLsn: lsn, commitTimestampUs: 1n, xid: 100 + t }));
    for (let r = 0; r < rowsPerTx; r++) {
      frames.push(
        frame({
          tag: "insert",
          relationOid: RELATION_OID,
          newTuple: [{ kind: "text", value: String(id++) }],
        })
      );
    }
    frames.push(frame({ tag: "commit", flags: 0, commitLsn: lsn, endLsn: lsn + 1n, commitTimestampUs: 1n }));
  }
  return frames;
}

/** Feeds frames the way the replication loop does when they are all queued already. */
async function replay(assembler: PgOutputTransactionAssembler, frames: Uint8Array[]): Promise<void> {
  for (const f of frames) {
    await assembler.pushBinaryFrame(f);
  }
}

describe("TurnBudget", () => {
  it("is due once a run has kept the event loop for the whole budget", () => {
    const turns = new TurnBudget(5);
    assert.equal(turns.due(), false, "the first call starts a run");
    busyWait(6);
    assert.equal(turns.due(), true);
  });

  it("starts a new run after the event loop has had a turn on its own", async () => {
    const turns = new TurnBudget(5);
    turns.due();
    busyWait(6);
    // The caller waited for I/O here instead of asking to yield.
    await nextEventLoopTurn();
    assert.equal(turns.due(), false);
  });

  it("starts a new run after yielding", async () => {
    const turns = new TurnBudget(5);
    turns.due();
    busyWait(6);
    assert.equal(turns.due(), true);
    await turns.yield();
    assert.equal(turns.due(), false);
  });

  it("never yields with a budget of 0", () => {
    const turns = new TurnBudget(0);
    turns.due();
    busyWait(3);
    assert.equal(turns.due(), false);
  });

  it("defaults to a budget well under the 150 ms stall target", () => {
    assert.ok(DEFAULT_TURN_BUDGET_MS > 0 && DEFAULT_TURN_BUDGET_MS <= 20);
  });
});

describe("WAL burst through the pgoutput assembler (#79)", () => {
  const TXS = 300;
  const APPLY_MS = 1;

  async function runBurst(turnBudgetMs?: number) {
    const applied: CommittedTransaction[] = [];
    const assembler = new PgOutputTransactionAssembler({
      turnBudgetMs,
      onTransaction: (tx) => {
        busyWait(APPLY_MS);
        applied.push(tx);
      },
    });
    await assembler.pushBinaryFrame(relationFrame());
    const frames = walBurst(TXS, 5);
    // Start the burst on a fresh event loop turn, as frames arriving from the socket do.
    await nextEventLoopTurn();
    let appliedAtFirstTurn = -1;
    setImmediate(() => {
      appliedAtFirstTurn = applied.length;
    });
    const watcher = watchTurns();
    await replay(assembler, frames);
    const { worstGapMs } = watcher.stop();
    return { applied, appliedAtFirstTurn, worstGapMs };
  }

  it("without a turn budget, a queued burst keeps the event loop until it is all applied", async () => {
    const { appliedAtFirstTurn, worstGapMs } = await runBurst(0);
    // This is the bug the budget fixes; it proves the test can see it.
    assert.equal(appliedAtFirstTurn, -1, "no other work ran during the burst");
    assert.ok(worstGapMs >= TXS * APPLY_MS * 0.9, `worst gap ${worstGapMs.toFixed(1)} ms`);
  });

  it("gives the event loop a turn during the burst", async () => {
    const { appliedAtFirstTurn, worstGapMs } = await runBurst();
    assert.ok(
      appliedAtFirstTurn >= 0 && appliedAtFirstTurn < TXS,
      `other work first ran after ${appliedAtFirstTurn} of ${TXS} transactions`
    );
    // Budget (10 ms) plus at most one transaction, against about 300 ms without the
    // budget. The limit is the gate's 150 ms target, generous for a busy CI machine.
    assert.ok(worstGapMs < 150, `worst gap ${worstGapMs.toFixed(1)} ms`);
  });

  it("still applies every transaction whole, once, in commit order", async () => {
    const { applied } = await runBurst();
    assert.equal(applied.length, TXS);
    let nextId = 1;
    for (let t = 0; t < TXS; t++) {
      const tx = applied[t]!;
      assert.equal(tx.xid, 100 + t);
      assert.equal(tx.lsn, BigInt(1_000 + t * 10) + 1n);
      assert.equal(tx.changes.length, 5);
      for (const change of tx.changes) {
        assert.equal(change.kind, "insert");
        assert.equal(Number(change.kind === "insert" ? change.newRow.id : NaN), nextId++);
      }
    }
  });

  it("yields between the changes of one large transaction before any of it is applied", async () => {
    const ROWS = 20_000;
    const applied: CommittedTransaction[] = [];
    let assembling = true;
    // A 1 ms budget, so decoding alone (no apply work) is enough to use it up.
    const assembler = new PgOutputTransactionAssembler({
      turnBudgetMs: 1,
      onTransaction: (tx) => {
        assembling = false;
        applied.push(tx);
      },
    });
    await assembler.pushBinaryFrame(relationFrame());
    const frames = walBurst(1, ROWS);
    await nextEventLoopTurn();
    const seenDuringAssembly: number[] = [];
    const observe = () => {
      if (!assembling) return;
      seenDuringAssembly.push(applied.length);
      setImmediate(observe);
    };
    setImmediate(observe);
    await replay(assembler, frames);
    assert.ok(seenDuringAssembly.length > 0, "the event loop had no turn while the transaction was assembled");
    assert.ok(
      seenDuringAssembly.every((n) => n === 0),
      "nothing of the transaction may be applied before its commit"
    );
    assert.equal(applied.length, 1);
    assert.equal(applied[0]!.changes.length, ROWS);
  });

  it("does not add async hops to the frames of a small transaction", () => {
    const assembler = new PgOutputTransactionAssembler({ turnBudgetMs: 1 });
    assert.ok(assembler.pushBinaryFrame(relationFrame()) instanceof Promise);
    const frames = walBurst(1, 3);
    busyWait(2);
    // begin + 3 inserts: changes.length never reaches the 1,024 check, so these stay
    // synchronous even with the budget used up.
    for (const f of frames.slice(0, -1)) {
      assert.equal(assembler.pushBinaryFrame(f), null);
    }
  });
});

const pgAvailable = await probeLivePostgres();

describe("streamed snapshot batches (#79)", { skip: !pgAvailable }, () => {
  it("are handed over in slices of at most 500 rows, in order, with event loop turns between", async () => {
    const table = `yield_snapshot_${Date.now().toString(36)}`;
    const ROWS = 3_000;
    const admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    const provider = new WorkerSnapshotProvider({ databaseUrl: LIVE_PG_URL, poolSize: 1 });
    try {
      await admin.query(`
        CREATE TABLE public.${table} (id INT PRIMARY KEY, label TEXT NOT NULL);
        INSERT INTO public.${table} SELECT g, 'row-' || g FROM generate_series(1, ${ROWS}) g;
      `);
      const sizes: number[] = [];
      const ids: number[] = [];
      const watcher = watchTurns();
      await provider.queryTableSnapshotStream(
        { schema: "public", table, replica: "default" },
        (rows) => {
          sizes.push(rows.length);
          for (const row of rows) ids.push(Number(row.id));
          // Stands in for storing the slice (synchronous SQLite writes).
          busyWait(6);
        },
        2_000
      );
      const { turns, worstGapMs } = watcher.stop();
      assert.deepEqual(sizes, [500, 500, 500, 500, 500, 500]);
      assert.deepEqual(ids, Array.from({ length: ROWS }, (_, i) => i + 1));
      assert.ok(turns > 1, "the event loop had no turn during the stream");
      // Budget (10 ms) plus one 6 ms slice, against 24 ms or more per 2,000-row batch
      // without slicing. Generous for a busy CI machine.
      assert.ok(worstGapMs < 150, `worst gap ${worstGapMs.toFixed(1)} ms`);
    } finally {
      await provider.close();
      await admin.query(`DROP TABLE IF EXISTS public.${table}`).catch(() => {});
      await admin.close();
    }
  });
});
