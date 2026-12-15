import assert from "node:assert/strict";
import { test } from "node:test";
import { transactionProgress } from "../src/http/tx-progress.ts";
import { serveLiveLongPollPlan, type SyncStreamSource } from "../src/http/sync-protocol.ts";

test("share one sample and withhold it while replication is behind", async () => {
  let applied = 10n;
  let reads = 0;
  let requests = 0;
  const progress = transactionProgress(async () => {
    reads++;
    return { lsn: 20n, pgSnapshot: { xmin: 3n, xmax: 9n, xipList: [3n, 7n] } };
  }, () => applied, () => requests++);
  assert.equal(reads, 0);
  for (let i = 0; i < 100; i++) assert.equal(progress(), undefined);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(reads, 1);
  assert.equal(requests, 1);
  assert.equal(progress(), undefined);
  applied = 20n;
  const sample = progress()!;
  assert.deepEqual(JSON.parse(sample.json).headers, {
    control: "snapshot-end", xmin: "3", xmax: "9", xip_list: ["3", "7"],
  });
  assert.equal(progress(), sample);
});

test("send evidence after the final page only and suppress duplicate evidence", async () => {
  const source: SyncStreamSource = {
    handle: "test", isInvalidated: false, nextHandleAfterInvalidation: null,
    getLatestOffset: () => "20_1", getSchemaJson: () => "{}",
    getGlobalLastSeenLsnString: () => "20",
    readChunkRaw: offset => ({
      rawJsonItems: ["row"], hasMore: offset === "10_0",
      nextOffset: offset === "10_0" ? "20_0" : "20_1",
    }),
    waitForChanges: async () => "timeout",
  };
  const poll = async (afterOffset: string, cursor?: string) => {
    const plan = await serveLiveLongPollPlan({
      method: "GET", source, signal: new AbortController().signal, afterOffset, cursor,
      limit: 1, timeoutMs: 1000, isDraining: false, sendCacheHeaders: false,
      progress: () => ({ id: "version", json: "evidence" }),
    });
    assert.equal(plan.body.kind, "raw-json-array");
    return { rows: plan.body.rawItems, cursor: plan.headers["electric-cursor"] };
  };
  assert.deepEqual((await poll("10_0")).rows, ["row"]);
  const final = await poll("20_0");
  assert.deepEqual(final.rows, ["row", "evidence"]);
  assert.deepEqual((await poll("20_0", final.cursor)).rows, ["row"]);
});
