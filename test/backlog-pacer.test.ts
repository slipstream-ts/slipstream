/**
 * Tests for issue #96: while the replication loop works through a WAL backlog, live
 * readers are answered once per window instead of once per transaction.
 *
 * Since #79 the replication loop gives the event loop a turn every 10 ms during a burst.
 * Without pacing, every waiting long-poll or event stream was then answered on every
 * turn, came straight back and was answered again, which with many clients made a burst
 * drain about 1.7x more slowly. `BacklogPacer` holds those readers until the window ends
 * or the backlog is gone. The end-to-end numbers are in the performance gate
 * (`test/perf`, the burst tests of sustained.perf.ts and live-sustained.perf.ts), which
 * also checks every client's answer against Postgres after the burst.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { BacklogPacer, DEFAULT_BACKLOG_HOLD_MS, nextEventLoopTurn } from "../src/event-loop.ts";
import { PgOutputTransactionAssembler } from "../src/pg/ingestor.ts";
import { encodePgOutputMessage, type PgOutputMessage } from "../src/pg/pgoutput.ts";
import type { CommittedTransaction } from "../src/types.ts";

function busyWait(ms: number): void {
  const until = performance.now() + ms;
  while (performance.now() < until) {
    // Spin: stands in for synchronous SQLite and live-query work.
  }
}

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

const RELATION_OID = 96_001;

function frame(msg: PgOutputMessage): Uint8Array {
  return encodePgOutputMessage(msg);
}

function relationFrame(): Uint8Array {
  return frame({
    tag: "relation",
    relationOid: RELATION_OID,
    namespace: "public",
    relationName: "paced",
    replicaIdentity: "d",
    columns: [{ flags: 1, name: "id", typeOid: 23, typeMod: -1 }],
  });
}

function walBurst(txs: number, rowsPerTx: number, firstTx = 0): Uint8Array[] {
  const frames: Uint8Array[] = [];
  let id = firstTx * rowsPerTx + 1;
  for (let t = firstTx; t < firstTx + txs; t++) {
    const lsn = BigInt(1_000 + t * 10);
    frames.push(frame({ tag: "begin", finalLsn: lsn, commitTimestampUs: 1n, xid: 100 + t }));
    for (let r = 0; r < rowsPerTx; r++) {
      frames.push(
        frame({ tag: "insert", relationOid: RELATION_OID, newTuple: [{ kind: "text", value: String(id++) }] })
      );
    }
    frames.push(frame({ tag: "commit", flags: 0, commitLsn: lsn, endLsn: lsn + 1n, commitTimestampUs: 1n }));
  }
  return frames;
}

describe("BacklogPacer", () => {
  it("does not hold readers when there is no backlog", () => {
    const pacer = new BacklogPacer(20);
    assert.equal(pacer.active, false);
    assert.equal(pacer.hold(), null);
  });

  it("holds every reader of a window on one promise that resolves after the window", async () => {
    const pacer = new BacklogPacer(20);
    pacer.noteBacklog();
    const first = pacer.hold();
    assert.ok(first);
    assert.equal(pacer.hold(), first, "readers in the same window share one wait");
    const started = performance.now();
    pacer.noteBacklog();
    await first;
    const waited = performance.now() - started;
    assert.ok(waited >= 15 && waited < 200, `held for ${waited.toFixed(1)} ms`);
    pacer.noteBacklog();
    const next = pacer.hold();
    assert.ok(next && next !== first, "the next reader opens a new window");
    pacer.noteCaughtUp();
    await next;
  });

  it("lets held readers go as soon as the backlog is gone", async () => {
    const pacer = new BacklogPacer(10_000);
    pacer.noteBacklog();
    const held = pacer.hold();
    assert.ok(held);
    const started = performance.now();
    setTimeout(() => pacer.noteCaughtUp(), 5);
    await held;
    assert.ok(performance.now() - started < 1_000);
    assert.equal(pacer.hold(), null);
  });

  it("stops holding when no backlog has been reported for two windows", async () => {
    const pacer = new BacklogPacer(10);
    pacer.noteBacklog();
    const held = pacer.hold();
    assert.ok(held);
    await sleep(30);
    assert.equal(pacer.hold(), null);
    await held;
  });

  it("never holds with a window of 0", () => {
    const pacer = new BacklogPacer(0);
    pacer.noteBacklog();
    assert.equal(pacer.hold(), null);
  });

  it("holds for less than the 100 ms that #96 allows a held answer", () => {
    assert.ok(DEFAULT_BACKLOG_HOLD_MS > 0 && DEFAULT_BACKLOG_HOLD_MS <= 100);
  });
});

describe("live readers during a WAL burst through the pgoutput assembler (#96)", () => {
  const TXS = 500;
  const APPLY_MS = 1;

  /**
   * Replays a queued burst while one simulated client keeps asking for more: it is
   * answered, comes straight back, and is held by the assembler's pacer if there is a
   * backlog. Returns how often it was answered and the longest time between answers.
   */
  async function burstWithClient(backlogHoldMs?: number) {
    const applied: CommittedTransaction[] = [];
    const assembler = new PgOutputTransactionAssembler({
      backlogHoldMs,
      onTransaction: (tx) => {
        busyWait(APPLY_MS);
        applied.push(tx);
      },
    });
    await assembler.pushBinaryFrame(relationFrame());
    const frames = walBurst(TXS, 3);
    await nextEventLoopTurn();

    let done = false;
    let answers = 0;
    let worstWaitMs = 0;
    const seen: number[] = [];
    const client = (async () => {
      while (!done) {
        const asked = performance.now();
        const held = assembler.backlog.hold();
        if (held) await held;
        else await nextEventLoopTurn();
        worstWaitMs = Math.max(worstWaitMs, performance.now() - asked);
        if (done) break;
        answers++;
        seen.push(applied.length);
      }
    })();

    const started = performance.now();
    for (const f of frames) {
      await assembler.pushBinaryFrame(f);
    }
    const burstMs = performance.now() - started;
    // The replication loop now waits for input: the backlog is gone.
    await nextEventLoopTurn();
    const heldAfterBurst = assembler.backlog.hold();
    done = true;
    await client;
    return { applied, answers, worstWaitMs, seen, burstMs, heldAfterBurst };
  }

  it("answers a waiting client once per window instead of on every turn", async () => {
    const unpaced = await burstWithClient(0);
    const paced = await burstWithClient(DEFAULT_BACKLOG_HOLD_MS);
    assert.equal(paced.applied.length, TXS);
    // About one answer per 10 ms turn without pacing, one per backlog window with it.
    assert.ok(
      paced.answers * 2 <= unpaced.answers,
      `answered ${paced.answers} times with pacing and ${unpaced.answers} times without`
    );
    assert.ok(
      paced.answers <= paced.burstMs / DEFAULT_BACKLOG_HOLD_MS + 5,
      `answered ${paced.answers} times in a ${paced.burstMs.toFixed(0)} ms burst`
    );
    // Held answers still come within the window plus a turn; the gate's limit is 150 ms.
    assert.ok(paced.worstWaitMs < 150, `a held answer waited ${paced.worstWaitMs.toFixed(1)} ms`);
  });

  it("only lets the client look between whole transactions, in commit order", async () => {
    const { applied, seen } = await burstWithClient();
    for (let i = 1; i < seen.length; i++) assert.ok(seen[i]! >= seen[i - 1]!);
    applied.forEach((tx, t) => {
      assert.equal(tx.xid, 100 + t);
      assert.equal(tx.changes.length, 3);
    });
  });

  it("stops holding as soon as the replication loop has caught up", async () => {
    const { heldAfterBurst } = await burstWithClient();
    assert.equal(heldAfterBurst, null);
  });

  it("does not hold readers for transactions that arrive one at a time", async () => {
    const assembler = new PgOutputTransactionAssembler({
      onTransaction: () => busyWait(APPLY_MS),
    });
    await assembler.pushBinaryFrame(relationFrame());
    for (let t = 0; t < 20; t++) {
      for (const f of walBurst(1, 3, t)) await assembler.pushBinaryFrame(f);
      // The next commit has not arrived yet: the loop waits for input.
      await sleep(2);
      assert.equal(assembler.backlog.hold(), null, `held after transaction ${t}`);
    }
  });
});
