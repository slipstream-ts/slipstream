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
/** Polls, so that a busy machine only makes the test slower. The limit fits Bun's 5 s default. */
async function until(done: () => boolean, what: string) {
  const deadline = performance.now() + 4_000;
  while (!done()) {
    assert.ok(performance.now() < deadline, `timed out waiting for ${what}`);
    await sleep(2);
  }
}
const live = (url: URL) => url.searchParams.has("live");
const isSse = (url: URL) => url.searchParams.has("live_sse");
const first = () => page([row(1, "1_0"), upToDate], "1_0");

describe("requests that bring nothing new", () => {
  const cases: Record<string, [(url: URL) => Response, Partial<LiveQueryStreamOptions>?]> = {
    "a stream that is closed right after up-to-date": [(url) =>
      live(url) ? sse(`data: ${JSON.stringify(upToDate)}\n\n`) : first()],
    "a cached stream that repeats a row": [(url) =>
      live(url) ? sse(`data: ${JSON.stringify(row(1, "1_0"))}\n\ndata: ${JSON.stringify(upToDate)}\n\n`) : first()],
    "a long poll that is answered at once": [first, { liveSse: false }],
    "a first page that never moves on": [() => page([], "1_0")],
    "204 on live requests": [(url) => (live(url) ? new Response(null, { status: 204 }) : first())],
  };
  for (const [name, [answer, options]] of Object.entries(cases)) {
    it(`waits longer and longer between requests: ${name}`, async () => {
      const { stream, requests } = start(answer, options);
      await until(() => requests.length >= 6, "the first repeats");
      await sleep(500);
      stream.close();
      assert.ok(requests.length <= 14, `${requests.length} requests`);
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
    // With a wait after every fifth page this would take over 20 s.
    await until(() => stream.rows.length >= last, "all pages").finally(() => stream.close());
    assert.equal(stream.rows.length, last);
    assert.ok(requests.length <= last + 1, "no page is asked for twice");
  });

  for (const liveSse of [false, true]) {
    it(`asks again at once after a ${liveSse ? "stream" : "long poll"} that ran its time`, async (t) => {
      const realNow = Date.now;
      let skewMs = 0;
      t.mock.method(Date, "now", () => realNow() + skewMs);
      const { stream, requests } = start((url) => {
        if (!live(url)) return first();
        // The answer ends the 20 s that the server held the request.
        skewMs += 20_000;
        return isSse(url) ? sse(`data: ${JSON.stringify(upToDate)}\n\n`) : first();
      }, { liveSse });
      // With a growing wait after the fifth this would take over 40 s.
      await until(() => requests.length >= 25, "25 requests").finally(() => stream.close());
    });
  }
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
      await until(() => stream.rows.length >= 5, "rows by long polling");
      assert.equal(requests.filter(isSse).length, 1);
      skewMs = 5 * 60_000 + 1_000;
      await until(() => requests.filter(isSse).length === 2, "another try of SSE");
      let rows = stream.rows.length;
      await until(() => stream.rows.length >= rows + 3, "long polling after it");
      // Still silent: the next pause is longer.
      skewMs *= 2;
      rows = stream.rows.length;
      await until(() => stream.rows.length >= rows + 5, "more long polls");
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
    await until(() => stream.rows.length === 2, "a row by long polling").finally(() => stream.close());
    assert.equal(requests.filter(isSse).length, 1);
  });

  for (const slow of ["error handler", "header provider"]) it(`does not take a slow ${slow} for a silent stream`, async () => {
    let failed = false;
    let slept = false;
    const { stream, requests } = start((url) => {
      if (!live(url)) return first();
      if (failed) return sse(openBody(": keep-alive\n\n"));
      failed = true;
      return new Response("busy", { status: 503 });
    }, {
      liveRequestTimeoutMs: 100,
      onError: () => (slow === "error handler" ? sleep(250) : undefined),
      headers: {
        "x-token": async () => {
          if (failed && !slept && slow === "header provider") {
            slept = true;
            await sleep(250);
          }
          return "t";
        },
      },
    });
    await until(() => requests.filter(live).length >= 3, "more live requests").finally(() => stream.close());
    assert.equal(requests.filter((url) => live(url) && !isSse(url)).length, 0);
  });

  it("keeps using streams when one that delivered bytes goes silent", async () => {
    const { stream, requests } = start((url) =>
      live(url) ? sse(openBody(": keep-alive\n\n")) : first(), { liveRequestTimeoutMs: 100 });
    await until(() => requests.filter(isSse).length >= 3, "three streams").finally(() => stream.close());
    assert.equal(requests.filter((url) => live(url) && !isSse(url)).length, 0);
  });
});
