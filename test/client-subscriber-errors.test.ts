import assert from "node:assert/strict";
import { it } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { LiveQueryStream, type LiveQueryStreamOptions } from "../src/client/index.ts";

/** Polls, so that a busy machine only makes the test slower. */
async function until(done: () => boolean) {
  const deadline = performance.now() + 4_000;
  while (!done() && performance.now() < deadline) await sleep(2);
}

const upToDate = { headers: { control: "up-to-date" } };

/** Answers with one new row per request, `batches` in all, then waits. */
function startStream(batches: number, options: Partial<LiveQueryStreamOptions> = {}) {
  let sent = 0;
  return new LiveQueryStream({
    url: "http://client.test/v1/query",
    sql: "select id from items",
    liveSse: false,
    fetchClient: async (_url, init) => {
      if (sent === batches) {
        return new Promise((_, reject) =>
          init!.signal!.addEventListener("abort", () => reject(init!.signal!.reason)));
      }
      sent++;
      return Response.json([
        { key: `k${sent}`, value: { id: sent }, headers: { operation: "insert" }, offset: `${sent}_0` },
        upToDate,
      ], { headers: { "electric-handle": "h", "electric-offset": `${sent}_0` } });
    },
    ...options,
  });
}

it("a subscriber that throws does not cost the others a batch", async () => {
  const errors: Error[] = [];
  const failure = new Error("subscriber failed");
  const stream = startStream(3, { onError(error) { errors.push(error); } });
  let states = 0;
  const seen: number[] = [];
  let calls = 0;
  stream.onStateChange(() => { states = stream.rows.length; });
  stream.subscribe(() => {
    if (++calls === 2) {
      // The state listeners must see this batch too, before the failure is handled.
      queueMicrotask(() => seen.push(states * 100));
      throw failure;
    }
  });
  stream.subscribe((rows) => { seen.push(rows.length); });
  await until(() => seen.length >= 4);
  stream.close();
  assert.deepEqual(seen, [1, 2, 200, 3]);
  assert.deepEqual(errors, [failure]);
});

it("a rejected async subscriber goes to onError, not to unhandledRejection", async () => {
  const unhandled: unknown[] = [];
  const onUnhandled = (error: unknown) => { unhandled.push(error); };
  process.on("unhandledRejection", onUnhandled);
  try {
    const errors: string[] = [];
    const stream = startStream(2, {
      async onError(error) {
        errors.push(error.message);
        throw new Error("the handler fails as well");
      },
    });
    const seen: number[] = [];
    stream.subscribe(async (rows) => { throw new Error(`failed at ${rows.length}`); });
    stream.subscribe((rows) => { seen.push(rows.length); });
    await until(() => seen.length >= 2 && errors.length >= 2);
    await sleep(5);
    assert.equal(stream.error, null);
    stream.close();
    assert.deepEqual(errors, ["failed at 1", "failed at 2"]);
    assert.deepEqual(seen, [1, 2]);
    assert.deepEqual(unhandled, []);
  } finally {
    process.off("unhandledRejection", onUnhandled);
  }
});

it("a rejected async subscriber is logged when there is no onError", async (t) => {
  const log = t.mock.method(console, "error", () => {});
  const stream = startStream(1);
  stream.subscribe(async () => { throw new Error("lost"); });
  await until(() => log.mock.callCount() > 0);
  stream.close();
  assert.equal(log.mock.callCount(), 1);
  assert.match(String(log.mock.calls[0]!.arguments[1]), /lost/);
});
