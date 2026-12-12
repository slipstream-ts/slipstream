import { strict as assert } from "node:assert";
import { it } from "node:test";
import {
  getLiveClientCounts,
  serveLiveSsePlan,
  syncPlanToWebResponse,
} from "../src/http/sync-protocol.ts";

function queuedChanges(signal: AbortSignal) {
  let reads = 0;
  let holds = 0;
  const plan = serveLiveSsePlan({
    signal,
    source: {
      handle: "handle",
      isInvalidated: false,
      nextHandleAfterInvalidation: null,
      getLatestOffset: () => "999_0",
      getSchemaJson: () => "{}",
      getGlobalLastSeenLsnString: () => "999",
      beginActiveStream() { holds++; },
      endActiveStream() { holds--; },
      readChunkRaw() {
        reads++;
        return {
          rawJsonItems: ['{"text":"é"}'],
          hasMore: true,
          nextOffset: `${reads}_0`,
          hitChunkBoundary: false,
        };
      },
      async waitForChanges() { throw new Error("still draining"); },
    },
    afterOffset: "0_0",
    limit: 1,
    heartbeatIntervalMs: 10000,
    sseTimeoutMs: 30000,
    isDraining: () => false,
    sendCacheHeaders: false,
  });
  return { plan, reads: () => reads, holds: () => holds };
}

it("uses the same staggered SSE lifetime for the deadline and cache header", async () => {
  const signal = new AbortController().signal;
  for (const [random, configured, expected, cursor] of [
    [0, undefined, 60_000],
    [0.999, undefined, 45_000],
    [0.999, 60_000, 60_000],
    [0.999, 7_000, 7_000],
    [0.999, undefined, 60_000, "123"],
    [0.999, 7_000, 7_000, "123"],
  ] as const) {
    let remaining = 0;
    const original = Math.random;
    let plan;
    try {
      Math.random = () => random;
      plan = serveLiveSsePlan({
        signal,
        source: {
          handle: "handle",
          isInvalidated: false,
          nextHandleAfterInvalidation: null,
          getLatestOffset: () => "0_0",
          getSchemaJson: () => "{}",
          getGlobalLastSeenLsnString: () => "0",
          readChunkRaw: () => ({ rawJsonItems: [], nextOffset: "0_0", hasMore: false, hitChunkBoundary: false }),
          async waitForChanges(_, ms) {
            remaining = ms;
            return "aborted";
          },
        },
        afterOffset: "0_0",
        limit: 1,
        cursor,
        heartbeatIntervalMs: 90_000,
        sseTimeoutMs: configured,
        isDraining: () => false,
        sendCacheHeaders: true,
      });
    } finally {
      Math.random = original;
    }
    assert.equal(plan.headers["cache-control"], `public, max-age=${expected / 1000 - 1}`);
    assert.ok(plan.body.kind === "sse");
    const started = Date.now();
    await plan.body.send(async () => true, signal);
    assert.ok(remaining <= expected && remaining >= expected - (Date.now() - started));
  }
});

it("pauses before reading another chunk and stops on a failed socket write", async () => {
  const before = getLiveClientCounts().sse;
  const { plan, reads, holds } = queuedChanges(new AbortController().signal);
  const body = plan.body;
  assert.ok(body.kind === "sse");
  let disconnected!: (ok: boolean) => void;
  const socket = new Promise<boolean>((resolve) => { disconnected = resolve; });
  let frame = "";
  const sent = body.send((data) => {
    frame = data;
    return socket;
  }, body.signal);
  await new Promise<void>((r) => setImmediate(r));
  assert.equal(reads(), 1);
  assert.equal(holds(), 1);
  assert.equal(frame, 'data: {"text":"é"}\n\n');
  disconnected(false);
  await sent;
  assert.equal(reads(), 1);
  assert.equal(holds(), 0);
  assert.equal(getLiveClientCounts().sse, before);
});

for (const action of ["cancel", "abort"]) {
  it(`releases paused Web SSE on ${action} without reading another chunk`, async () => {
    const before = getLiveClientCounts().sse;
    const controller = new AbortController();
    const { plan, reads, holds } = queuedChanges(controller.signal);
    const response = syncPlanToWebResponse(plan);
    for (let i = 0; i < 8 && reads() < 4; i++) {
      await new Promise<void>((r) => setImmediate(r));
    }
    assert.equal(holds(), 1);
    if (action === "cancel") await response.body!.cancel();
    else controller.abort();
    await new Promise<void>((r) => setImmediate(r));
    assert.equal(reads(), 4);
    assert.equal(holds(), 0);
    assert.equal(getLiveClientCounts().sse, before);
  });
}
