// Issue 302: after a shape is replaced on the server (409), the packaged client must not ask for the
// old first page again with the address of a first visit, because any cache that stored that page
// answers it and the client loops. These tests put a URL-keyed cache in front of a fake server.
import assert from "node:assert/strict";
import { afterEach, beforeEach, it, mock } from "node:test";
import { setImmediate as yieldToLoop } from "node:timers/promises";
import {
  LiveQuery,
  MAX_RESETS_WITHOUT_PROGRESS,
  Shape,
  ShapeResetLoopError,
  ShapeStream,
  clearShapeCaches,
} from "../src/client/index.ts";

type Stored = { status: number; headers: Record<string, string>; body: string };

/** A fake server with one shape per path, and a cache in front of it that stores first pages and 409s. */
function cachedServer(opts: { cacheKey?: (url: URL) => string } = {}) {
  const state = { handle: "OLD", rows: [{ id: "1" }, { id: "2" }] };
  const cache = new Map<string, Stored>();
  const log: { url: URL; fromCache: boolean; status: number }[] = [];
  const keyOf = opts.cacheKey ?? ((url: URL) => url.toString());

  const origin = (url: URL, init?: RequestInit): Stored => {
    const offset = url.searchParams.get("offset")!;
    const handle = url.searchParams.get("handle");
    const headers: Record<string, string> = { "content-type": "application/json" };
    if (offset === "-1") {
      // A first page without up-to-date, so the client must ask again with the handle.
      const body =
        init?.method === "POST"
          ? JSON.stringify(state.rows.map((value, i) => insert(value, `0_${i}`)))
          : JSON.stringify(state.rows.map((value, i) => insert(value, `0_${i}`)));
      return {
        status: 200,
        headers: {
          ...headers,
          "electric-handle": state.handle,
          "electric-offset": `0_${state.rows.length - 1}`,
          "cache-control": "public, max-age=604800, s-maxage=3600",
        },
        body,
      };
    }
    if (handle !== state.handle) {
      return {
        status: 409,
        headers: {
          ...headers,
          "electric-handle": state.handle,
          "cache-control": "public, max-age=60, must-revalidate",
        },
        body: JSON.stringify([{ headers: { control: "must-refetch" } }]),
      };
    }
    return {
      status: 200,
      headers: {
        ...headers,
        "electric-handle": state.handle,
        "electric-offset": offset,
        "electric-up-to-date": "",
        "cache-control": "no-store",
      },
      body: JSON.stringify([{ headers: { control: "up-to-date" } }]),
    };
  };

  const fetchClient = (async (input: string | URL | Request, init?: RequestInit) => {
    const url = new URL(String(input));
    const key = keyOf(url);
    let stored = cache.get(key);
    const fromCache = stored !== undefined;
    if (!stored) {
      stored = origin(url, init);
      if (/public/.test(stored.headers["cache-control"] ?? "")) cache.set(key, stored);
    }
    log.push({ url, fromCache, status: stored.status });
    return new Response(stored.body, { status: stored.status, headers: stored.headers });
  }) as typeof fetch;

  return {
    state,
    cache,
    log,
    fetchClient,
    replace(rows: { id: string }[]) {
      state.handle = state.handle === "OLD" ? "NEW" : `${state.handle}+`;
      state.rows = rows;
    },
  };
}

function insert(value: { id: string }, offset: string) {
  return { key: `"public"."items"/"${value.id}"`, offset, value, headers: { operation: "insert" } };
}

const shapeOptions = (fetchClient: typeof fetch) => ({
  url: "http://electric.local/v1/shape",
  params: { table: "items" },
  subscribe: false,
  fetchClient,
});

async function syncShape(fetchClient: typeof fetch) {
  const stream = new ShapeStream(shapeOptions(fetchClient));
  const shape = new Shape<{ id: string }>(stream);
  try {
    return await shape.rows;
  } finally {
    shape.unsubscribe();
    stream.stop();
  }
}

// Bun can share the expired-handle registry across test files. Start each fake CDN cold.
beforeEach(clearShapeCaches);
afterEach(clearShapeCaches);

it("a returning client gets past a cached first page of a replaced shape", { timeout: 5000 }, async () => {
  const server = cachedServer();
  assert.deepEqual(await syncShape(server.fetchClient), [{ id: "1" }, { id: "2" }]);

  // The first visit's registry is gone (a new page load); the browser cache still holds the old page.
  clearShapeCaches();
  server.replace([{ id: "9" }]);
  server.log.length = 0;

  assert.deepEqual(await syncShape(server.fetchClient), [{ id: "9" }]);
  const addresses = server.log.map((r) => `${r.status} ${r.fromCache ? "cache" : "server"} ${r.url.search}`);
  assert.equal(server.log.length, 4, addresses.join("\n"));
  // The request after the 409 differs from a first visit, so the cache cannot answer it.
  assert.equal(server.log[2]!.url.searchParams.get("offset"), "-1");
  assert.equal(server.log[2]!.url.searchParams.get("expired_handle"), "OLD");
  assert.equal(server.log[2]!.url.searchParams.get("handle"), "NEW");
  assert.equal(server.log[2]!.fromCache, false);
});

it("a client syncing while the shape is replaced starts over once", { timeout: 5000 }, async () => {
  const server = cachedServer();
  // Another client stored the old first page in the shared cache.
  await syncShape(server.fetchClient);
  clearShapeCaches();
  server.replace([{ id: "7" }, { id: "8" }]);
  server.log.length = 0;

  const rows = await syncShape(server.fetchClient);
  assert.deepEqual(rows.map((r) => r.id).sort(), ["7", "8"]);
  assert.ok(server.log.length <= 5, `${server.log.length} requests`);
});

it("LiveQuery gets past a cached first page of a replaced query", { timeout: 5000 }, async () => {
  const server = cachedServer();
  const run = async () => {
    const query = new LiveQuery<{ id: string }>({
      url: "http://electric.local/v1/query",
      sql: "SELECT id FROM items",
      subscribe: false,
      fetchClient: server.fetchClient,
    });
    try {
      return await query.waitForUpToDate();
    } finally {
      query.close();
    }
  };
  assert.deepEqual(await run(), [{ id: "1" }, { id: "2" }]);
  clearShapeCaches();
  server.replace([{ id: "5" }]);
  server.log.length = 0;
  assert.deepEqual(await run(), [{ id: "5" }]);
  assert.ok(server.log.length <= 5, `${server.log.length} requests`);
});

it("gets past a cache that leaves expired_handle and cache-buster out of its key", { timeout: 5000 }, async () => {
  const server = cachedServer({
    cacheKey: (url) => {
      const keyed = new URL(url);
      keyed.searchParams.delete("expired_handle");
      keyed.searchParams.delete("cache-buster");
      return keyed.toString();
    },
  });
  await syncShape(server.fetchClient);
  clearShapeCaches();
  server.replace([{ id: "4" }]);
  server.log.length = 0;
  assert.deepEqual(await syncShape(server.fetchClient), [{ id: "4" }]);
  assert.ok(server.log.length <= 5, `${server.log.length} requests`);
});

it("stops with ShapeResetLoopError when a cache ignores the query string", { timeout: 10000 }, async () => {
  // A cache that keys first pages by path and table only answers every first page with the old shape.
  const server = cachedServer({
    cacheKey: (url) =>
      url.searchParams.get("offset") === "-1" ? `${url.pathname}?table=items` : url.toString(),
  });
  await syncShape(server.fetchClient);
  clearShapeCaches();
  server.replace([{ id: "3" }]);
  server.log.length = 0;

  mock.timers.enable({ apis: ["setTimeout"] });
  const errors: Error[] = [];
  const stream = new ShapeStream({
    ...shapeOptions(server.fetchClient),
    subscribe: true,
    onError(error) {
      errors.push(error);
    },
  });
  const shape = new Shape(stream);
  try {
    for (let i = 0; i < 2000 && !stream.error; i++) {
      await yieldToLoop();
      mock.timers.tick(1_000);
    }
    assert.ok(stream.error instanceof ShapeResetLoopError, String(stream.error));
    if (process.env.SHOW_LOG) console.log(server.log.map((r) => `${r.status} ${r.fromCache ? "cache " : "server"} ${r.url.search}`).join("\n"), "\n", stream.error.message);
    assert.equal(errors.length, 1);
    assert.equal(shape.isError, true);
    // Bounded: each reset is at most a stale answer, a cache-busted retry and a 409.
    assert.ok(server.log.length <= 4 * (MAX_RESETS_WITHOUT_PROGRESS + 2), `${server.log.length} requests`);
    const count = server.log.length;
    for (let i = 0; i < 50; i++) {
      await yieldToLoop();
      mock.timers.tick(1_000);
    }
    assert.equal(server.log.length, count, "kept requesting after the error");
    assert.doesNotMatch(stream.error.message, /secret/);
  } finally {
    mock.timers.reset();
    shape.unsubscribe();
    stream.stop();
  }
});

it("an onError handler can keep a reset loop going, with a delay between rounds", { timeout: 10000 }, async () => {
  const server = cachedServer({
    cacheKey: (url) =>
      url.searchParams.get("offset") === "-1" ? `${url.pathname}?table=items` : url.toString(),
  });
  await syncShape(server.fetchClient);
  clearShapeCaches();
  server.replace([{ id: "3" }]);
  server.log.length = 0;

  mock.timers.enable({ apis: ["setTimeout"] });
  let reported = 0;
  const stream = new ShapeStream({
    ...shapeOptions(server.fetchClient),
    subscribe: true,
    onError() {
      reported++;
      return { retry: true };
    },
  });
  const unsubscribe = stream.subscribe(() => {});
  try {
    // Without time passing the client may only make a few requests.
    for (let i = 0; i < 200; i++) await yieldToLoop();
    assert.ok(server.log.length < 10, `${server.log.length} requests without time passing`);
    for (let i = 0; i < 4000 && reported < 2; i++) {
      await yieldToLoop();
      mock.timers.tick(1_000);
    }
    assert.equal(reported, 2, `${server.log.length} requests`);
    assert.equal(stream.isError, true);
  } finally {
    mock.timers.reset();
    unsubscribe();
    stream.stop();
  }
});
