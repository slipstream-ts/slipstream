import assert from "node:assert/strict";
import { getEventListeners } from "node:events";
import { it } from "node:test";
import { Shape, ShapeStream } from "../src/client/index.ts";

const options = {
  url: "http://electric.local/v1/shape",
  params: { table: "items" },
};
const insert = {
  key: "k", offset: "1_0", value: { id: "1" }, headers: { operation: "insert" },
};
const upToDate = { headers: { control: "up-to-date" } };

it("delivers a committed page to later observers when a subscriber rejects", { timeout: 3000 }, async () => {
  const failure = new Error("subscriber failed");
  const offsets: string[] = [];
  const errors: Error[] = [];
  const stream = new ShapeStream({
    ...options,
    subscribe: false,
    fetchClient: async (url) => {
      const offset = new URL(String(url)).searchParams.get("offset")!;
      offsets.push(offset);
      return Response.json(offset === "-1" ? [insert] : [upToDate], {
        headers: { "electric-handle": "h", "electric-offset": "1_0" },
      });
    },
    onError(error) { errors.push(error); },
  });
  stream.subscribe(async (messages) => {
    if ("key" in messages[0]!) throw failure;
  });
  const shape = new Shape(stream);
  const timer = setTimeout(() => stream.stop(), 2500);
  try {
    assert.deepEqual(await shape.rows, [{ id: "1" }]);
    assert.deepEqual(errors, [failure]);
    assert.deepEqual(offsets, ["-1", "1_0"]);
  } finally {
    clearTimeout(timer);
    shape.unsubscribe();
    stream.stop();
  }
});

it("cancels the SSE body and finishes delivery before reporting observer failure", { timeout: 3000 }, async () => {
  const failure = new Error("observer failed");
  let report!: (error: Error) => void;
  const reported = new Promise<Error>((resolve) => { report = resolve; });
  let cancelled = false;
  const stream = new ShapeStream({
    ...options,
    fetchClient: async (url) => {
      if (!new URL(String(url)).searchParams.has("live_sse")) {
        return Response.json([upToDate], {
          headers: { "electric-handle": "h", "electric-offset": "0_0" },
        });
      }
      return new Response(new ReadableStream({
        start(controller) {
          const data = JSON.stringify([insert, upToDate]);
          controller.enqueue(new TextEncoder().encode(`data: ${data}\n\n`));
        },
        cancel() { cancelled = true; },
      }), { headers: { "content-type": "text/event-stream" } });
    },
    onError(error) {
      report(error);
      return { retry: false };
    },
  });
  stream.subscribe((messages) => {
    if ("key" in messages[0]!) throw failure;
  });
  const shape = new Shape(stream);
  try {
    assert.equal(await reported, failure);
    assert.equal(cancelled, true);
    assert.equal(stream.lastOffset, "1_0");
    assert.deepEqual(shape.currentRows, [{ id: "1" }]);
  } finally {
    shape.unsubscribe();
    stream.stop();
  }
});

it("settles pending rows on stop, abort and construction with an aborted signal", async () => {
  for (const mode of ["stop", "abort", "pre-aborted"]) {
    const controller = new AbortController();
    if (mode === "pre-aborted") controller.abort();
    const stream = new ShapeStream({ ...options, autoStart: false, signal: controller.signal });
    const shape = new Shape(stream);
    const pending = shape.rows;
    if (mode === "stop") stream.stop();
    else controller.abort();
    assert.equal(shape.isLoading, false);
    await assert.rejects(pending, /closed before initial sync/);
    shape.unsubscribe();
  }
});

it("detaches the external abort listener and skips visibility on pre-abort", () => {
  const controller = new AbortController();
  const { signal } = controller;
  const stream = new ShapeStream({ ...options, signal });
  assert.equal(getEventListeners(signal, "abort").length, 1);
  stream.stop();
  assert.equal(getEventListeners(signal, "abort").length, 0);
  controller.abort();
  new ShapeStream({
    ...options, signal, backgroundPauseDelayMs: 0,
    visibilityTarget: {
      addEventListener() { assert.fail("pre-aborted stream registered visibility listener"); },
      removeEventListener() {},
    },
  }).stop();
});

it("aborts a pending read even when the underlying body never acknowledges cancellation", { timeout: 3000 }, async () => {
  const { consumeSseStreamAtomic, createLiveRequestWatchdog, readResponseTextWithWatchdog } =
    await import("../src/client/transport.ts");
  for (const sse of [true, false]) {
    const parent = new AbortController();
    const watchdog = createLiveRequestWatchdog(parent.signal, false);
    let cancelled = 0;
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode(`data: ${JSON.stringify(insert)}\n\n`));
      },
      cancel() {
        cancelled++;
        return new Promise<void>(() => {});
      },
    });
    try {
      const reading = sse
        ? consumeSseStreamAtomic({
            body, watchdog, initialOffset: "0_0", responseHeaderOffset: null,
            onMustRefetch: () => assert.fail("unexpected reset"),
            onUpToDateBatch: () => assert.fail("incomplete batch committed"),
          })
        : readResponseTextWithWatchdog(new Response(body), watchdog);
      // Let the first chunk arrive before interrupting the second read.
      await new Promise<void>(resolve => setTimeout(resolve, 0));
      parent.abort(new Error("parent aborted"));
      if (sse) {
        assert.deepEqual(await reading, { outcome: "aborted", hadUnflushedMessages: true });
      } else {
        await assert.rejects(reading, /parent aborted/);
      }
      assert.equal(cancelled, 1);
      assert.equal(body.locked, false);
      assert.equal(getEventListeners(watchdog.signal, "abort").length, 0);
    } finally {
      watchdog.stop();
    }
  }
});

it("cancels unread bodies on invalid schema without waiting for the source", { timeout: 3000 }, async () => {
  for (const method of ["GET", "POST", "sync"] as const) {
    let cancelled = false;
    let report!: (error: Error) => void;
    const failed = new Promise<Error>(resolve => { report = resolve; });
    const stream = new ShapeStream({
      ...options, autoStart: false,
      fetchClient: async () => new Response(new ReadableStream({
        cancel() {
          cancelled = true;
          return new Promise<void>(() => {});
        },
      }), { headers: { ...subsetHeaders, "electric-schema": "{" } }),
      onError(error) { report(error); return { retry: false }; },
    });
    try {
      if (method === "sync") {
        stream.subscribe(() => assert.fail("unexpected page"));
        stream.resume();
        assert.ok((await failed) instanceof SyntaxError);
      } else {
        await assert.rejects(stream.requestSnapshot({ method, limit: 1 }), SyntaxError);
      }
      assert.equal(cancelled, true, method);
    } finally {
      stream.stop();
    }
  }
});

it("rejects invalid subset metadata before committing any snapshot state", async () => {
  for (const batched of [false, true]) {
    const badList = { xmin: "1", xmax: "2", xip_list: null, snapshot_mark: 1, database_lsn: "5" };
    for (const metadata of [undefined, null, {}, badList]) {
      const payload = JSON.stringify({ metadata, data: [insert] });
      const stream = new ShapeStream({
        ...options, autoStart: false, offset: "now",
        fetchClient: async () => new Response(
          batched ? payload.replace('"data":[', '"data":[\n').replace(/\]\}$/, '\n]}') : payload,
          { headers: {
            "electric-schema": "{}", "electric-handle": "new", "electric-offset": "1_0",
            ...(batched ? { "slipstream-json-batches": "lines-v1" } : {}),
          } }
        ),
      });
      let calls = 0;
      stream.subscribe(() => { calls++; });
      try {
        await assert.rejects(stream.requestSnapshot({ limit: 1 }));
        assert.equal(stream.lastOffset, "now");
        assert.equal(stream.shapeHandle, undefined);
        assert.equal(stream.currentSchema, undefined);
        assert.equal(stream.isUpToDate, false);
        assert.equal(calls, 0);
      } finally {
        stream.stop();
      }
    }
  }
});

const subsetBody = {
  metadata: { snapshot_mark: 1, database_lsn: "1", xmin: "1", xmax: "2", xip_list: [] },
  data: [insert],
};
const subsetHeaders = { "electric-handle": "items", "electric-offset": "1_0" };

it("requires a usable handle and offset before publishing a subset", { timeout: 2000 }, async () => {
  for (const headers of [
    { "electric-handle": "items" },
    { "electric-offset": "1_0" },
    { ...subsetHeaders, "electric-offset": "now" },
  ]) {
    let cancelled = false;
    const stream = new ShapeStream({
      ...options, offset: "now", autoStart: false,
      fetchClient: async () => new Response(new ReadableStream({
        start(c) { c.enqueue(new TextEncoder().encode(JSON.stringify(subsetBody))); },
        cancel() { cancelled = true; },
      }), { headers: new Headers(Object.entries(headers)) }),
    });
    let published = false;
    stream.subscribe(() => { published = true; });
    try {
      await assert.rejects(stream.requestSnapshot({ limit: 1 }), /electric-handle.*electric-offset/);
      assert.equal(cancelled, true);
      assert.equal(published, false);
      assert.equal(stream.shapeHandle, undefined);
      assert.equal(stream.lastOffset, "now");
      assert.equal(stream.isUpToDate, false);
    } finally {
      stream.stop();
    }
  }
});

it("retries a transient subset failure even when cancellation stalls", { timeout: 2000 }, async () => {
  let calls = 0;
  let cancelled = false;
  const stream = new ShapeStream({
    ...options, autoStart: false,
    fetchClient: async () => ++calls === 1
      ? new Response(new ReadableStream({
          cancel() { cancelled = true; return new Promise<void>(() => {}); },
        }), { status: 503 })
      : Response.json(subsetBody, { headers: subsetHeaders }),
  });
  try {
    assert.deepEqual(await stream.requestSnapshot({ limit: 1 }), subsetBody);
    assert.equal(cancelled, true);
    assert.equal(calls, 2);
  } finally {
    stream.stop();
  }
});
