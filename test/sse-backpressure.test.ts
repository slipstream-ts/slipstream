import { strict as assert } from "node:assert";
import { it } from "node:test";
import {
  getLiveClientCounts,
  serveLiveSsePlan,
  syncPlanToWebResponse,
} from "../src/http/sync-protocol.ts";

function queuedChanges(signal: AbortSignal, finalRows?: string[], lsn = "999", includeOffsetInUpToDate = true) {
  let reads = 0;
  let holds = 0;
  let loaded = 0;
  const plan = serveLiveSsePlan({
    signal,
    source: {
      handle: "handle",
      isInvalidated: false,
      nextHandleAfterInvalidation: null,
      getLatestOffset: () => "999_0",
      getSchemaJson: () => "{}",
      getGlobalLastSeenLsnString: () => lsn,
      getAppliedLsnString: () => lsn,
      beginActiveStream() { holds++; },
      endActiveStream() { holds--; },
      readChunkRaw(_cursor, limit) {
        reads++;
        const rawJsonItems = finalRows?.slice(loaded, loaded + limit) ?? ['{"text":"é"}'];
        loaded += rawJsonItems.length;
        return {
          rawJsonItems,
          hasMore: !finalRows || loaded < finalRows.length,
          nextOffset: `${reads}_0`,
          hitChunkBoundary: false,
        };
      },
      async waitForChanges() { throw new Error("still draining"); },
    },
    includeOffsetInUpToDate,
    afterOffset: "0_0",
    limit: finalRows?.length ?? 1,
    heartbeatIntervalMs: 10000,
    sseTimeoutMs: 30000,
    isDraining: () => false,
    sendCacheHeaders: false,
  });
  return { plan, loaded: () => loaded, reads: () => reads, holds: () => holds };
}

it("writes the final row group and its up-to-date event together without merging events", async () => {
  for (const size of [1, 256, 257, 1025]) {
    const rows = Array.from({ length: size }, (_, i) => JSON.stringify({ i, text: "é" }));
    const { plan, holds, loaded } = queuedChanges(new AbortController().signal, rows);
    const { body } = plan;
    assert.ok(body.kind === "sse");
    const writes: string[] = [];
    await body.send(async (data) => {
      writes.push(data);
      assert.equal(loaded(), Math.min(size, writes.length * 256));
      return writes.length < Math.ceil(size / 256);
    }, body.signal);
    assert.equal(writes.length, Math.ceil(size / 256));
    assert.equal(
      writes.join(""),
      rows.map((row) => `data: ${row}\n\n`).join("") +
        `data: {"headers":{"control":"up-to-date","global_last_seen_lsn":"999"},"offset":"${writes.length}_0"}\n\n`
    );
    assert.equal(holds(), 0);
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

it("reuses adjacent identical frames but rechecks rows, offset mode and LSN", async () => {
  let assemblies = 0;
  class Page extends Array<string> {
    override join(separator?: string) {
      assemblies++;
      return super.join(separator);
    }
  }
  const rows = new Page('{"key":"first"}', '{"key":"second"}');
  async function deliver(lsn: string, includeOffset = true) {
    const { plan } = queuedChanges(new AbortController().signal, rows, lsn, includeOffset);
    const body = plan.body;
    assert.ok(body.kind === "sse");
    let frame = "";
    await body.send(async data => { frame = data; return false; }, body.signal);
    return frame;
  }
  const first = await deliver("123");
  assert.equal(await deliver("123"), first);
  const before = assemblies;
  assert.equal(await deliver("123"), first);
  assert.equal(assemblies, before);
  assert.match(await deliver("124"), /"global_last_seen_lsn":"124"/);
  assert.doesNotMatch(await deliver("124", false), /"offset"/);
  rows[1] = '{"key":"changed"}';
  assert.match(await deliver("124", false), /"key":"changed"/);
  rows[1] = JSON.stringify({ text: "x".repeat(65537) });
  // Too large for one write: sent in pieces, never as one assembled or cached frame.
  assert.equal(await deliver("124"), 'data: {"key":"first"}\n\n');
  const large = assemblies;
  assert.equal(await deliver("124"), 'data: {"key":"first"}\n\n');
  assert.equal(assemblies, large);
});
