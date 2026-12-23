import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { LiveQueryStream, type LiveQueryStreamOptions } from "../src/client/index.ts";

const encoder = new TextEncoder();
const upToDate = { headers: { control: "up-to-date", global_last_seen_lsn: "1" } };
const row = (id: number, offset: string) => ({
  key: `"t"/"${id}"`, value: { id: String(id) }, headers: { operation: "insert" }, offset,
});
const headers = (offset: string) => ({ "electric-handle": "h", "electric-offset": offset });
const page = (messages: unknown[], offset: string) => Response.json(messages, { headers: headers(offset) });
const sse = (body: ReadableStream<Uint8Array> | string) =>
  new Response(body, { headers: { ...headers("1_0"), "content-type": "text/event-stream" } });

/** A body that ends only when the client cancels it, or that breaks after `breakAfterMs`. */
function openBody(first?: string, breakAfterMs?: number): ReadableStream<Uint8Array> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  return new ReadableStream({
    start(controller) {
      if (first) controller.enqueue(encoder.encode(first));
      if (breakAfterMs !== undefined) {
        timer = setTimeout(() => controller.error(new TypeError("connection reset")), breakAfterMs);
      }
    },
    cancel() { clearTimeout(timer); },
  });
}

function start(answer: (url: URL, signal: AbortSignal) => Response | Promise<Response>, options: Partial<LiveQueryStreamOptions> = {}) {
  const requests: URL[] = [];
  const stream = new LiveQueryStream({
    url: "http://client.test/v1/query",
    sql: "select id from t",
    fetchClient: async (input, init) => {
      // One turn of the event loop, so that a request storm cannot starve the test itself.
      await new Promise((resolve) => setImmediate(resolve));
      const url = new URL(String(input));
      requests.push(url);
      return answer(url, init!.signal!);
    },
    ...options,
  });
  return { stream, requests };
}
const live = (url: URL) => url.searchParams.has("live");
const isSse = (url: URL) => url.searchParams.has("live_sse");
const first = () => page([row(1, "1_0"), upToDate], "1_0");

describe("requests that bring nothing new", () => {
  const cases: Record<string, [(url: URL) => Response, Partial<LiveQueryStreamOptions>?]> = {
    "a stream that is closed right after up-to-date": [(url) =>
      live(url) ? sse(`data: ${JSON.stringify(upToDate)}\n\n`) : first()],
    "a long poll that is answered at once": [first, { liveSse: false }],
    "a first page that never moves on": [() => page([], "1_0")],
    "204 on live requests": [(url) => (live(url) ? new Response(null, { status: 204 }) : first())],
  };
  for (const [name, [answer, options]] of Object.entries(cases)) {
    it(`waits longer and longer between requests: ${name}`, async () => {
      const { stream, requests } = start(answer, options);
      await sleep(700);
      stream.close();
      assert.ok(requests.length >= 6, `the first repeats are not delayed (${requests.length})`);
      assert.ok(requests.length <= 14, `${requests.length} requests in 700 ms`);
    });
  }

  it("keeps the retry delay growing when every stream breaks before a batch", async () => {
    const { stream, requests } = start((url) => (live(url) ? sse(openBody(": keep-alive\n\n", 1)) : first()));
    await sleep(1_500);
    stream.close();
    // Waits of 50-100, 100-200, 200-400, 400-800 ... ms. Without growth: about 20.
    assert.ok(requests.length <= 8, `${requests.length} requests in 1.5 s`);
  });

  it("does not slow down pages that move the offset, or live answers with rows", async () => {
    const last = 40;
    const { stream, requests } = start((url, signal) => {
      const at = url.searchParams.get("offset")!;
      const next = at === "-1" ? 1 : Number(at.split("_")[0]) + 1;
      if (next > last) {
        return new Promise<Response>((_, reject) => signal.addEventListener("abort", () => reject(signal.reason)));
      }
      const messages = next < last / 2 ? [row(next, `${next}_0`)] : [row(next, `${next}_0`), upToDate];
      return page(messages, `${next}_0`);
    }, { liveSse: false });
    const startedAt = Date.now();
    while (stream.rows.length < last && Date.now() - startedAt < 5_000) await sleep(2);
    const took = Date.now() - startedAt;
    stream.close();
    assert.equal(stream.rows.length, last);
    assert.ok(requests.length <= last + 1, "no page is asked for twice");
    assert.ok(took < 1_000, `took ${took} ms`);
  });

  it("asks again at once after a long poll or stream that ran its time", async () => {
    await Promise.all([false, true].map(async (liveSse) => {
      const ended: number[] = [];
      const gaps: number[] = [];
      const { stream } = start(async (url) => {
        if (!live(url)) return first();
        if (ended.length) gaps.push(performance.now() - ended.at(-1)!);
        await sleep(520);
        ended.push(performance.now());
        return isSse(url) ? sse(`data: ${JSON.stringify(upToDate)}\n\n`) : first();
      }, { liveSse });
      await sleep(520 * 8);
      stream.close();
      assert.ok(gaps.length >= 6);
      assert.ok(Math.max(...gaps) < 90, `gaps ${gaps.map(Math.round)}`);
    }));
  });
});

describe("a proxy that holds back event streams", () => {
  it("switches to long polling, and tries a stream again after a while", async (t) => {
    const realNow = Date.now;
    let skewMs = 0;
    t.mock.method(Date, "now", () => realNow() + skewMs);
    let sent = 1;
    const { stream, requests } = start(async (url, signal) => {
      if (!live(url)) return first();
      if (isSse(url)) {
        return new Promise<Response>((_, reject) => signal.addEventListener("abort", () => reject(signal.reason)));
      }
      await sleep(20);
      sent++;
      return page([row(sent, `${sent}_0`), upToDate], `${sent}_0`);
    }, { liveRequestTimeoutMs: 100 });
    try {
      await sleep(500);
      assert.equal(requests.filter(isSse).length, 1);
      assert.ok(stream.rows.length >= 3, "rows arrive by long polling");
      skewMs = 5 * 60_000 + 1_000;
      await sleep(250);
      assert.equal(requests.filter(isSse).length, 2);
      // Still silent: the next pause is longer.
      skewMs *= 2;
      await sleep(250);
      assert.equal(requests.filter(isSse).length, 2);
    } finally {
      stream.close();
    }
  });

  it("does the same when only the body is held back", async () => {
    const { stream, requests } = start(async (url) => {
      if (!live(url)) return first();
      if (isSse(url)) return sse(openBody());
      await sleep(20);
      return page([row(2, "2_0"), upToDate], "2_0");
    }, { liveRequestTimeoutMs: 100 });
    await sleep(400);
    stream.close();
    assert.equal(requests.filter(isSse).length, 1);
    assert.equal(stream.rows.length, 2);
  });

  it("keeps using streams when one that delivered bytes goes silent", async () => {
    const { stream, requests } = start((url) =>
      live(url) ? sse(openBody(": keep-alive\n\n")) : first(), { liveRequestTimeoutMs: 100 });
    await sleep(450);
    stream.close();
    assert.ok(requests.filter(isSse).length >= 3);
    assert.equal(requests.filter((url) => live(url) && !isSse(url)).length, 0);
  });
});
