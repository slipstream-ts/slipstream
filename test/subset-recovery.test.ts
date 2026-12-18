import assert from "node:assert/strict";
import { it } from "node:test";
import { Shape, ShapeStream } from "../src/client/index.ts";

const options = {
  url: "http://electric.local/v1/shape",
  params: { table: "items" },
  offset: "now" as const,
  autoStart: false,
};
function snapshot(version: number, handle = "items") {
  return Response.json({
    metadata: { snapshot_mark: version, database_lsn: "1", xmin: "1", xmax: "2", xip_list: [] },
    data: [{ key: "k", value: { version }, headers: { operation: "insert" } }],
  }, { headers: { "electric-handle": handle, "electric-offset": version + "_0" } });
}

it("orders publishing requests and preserves the first cursor", async () => {
  const urls: URL[] = [];
  let release!: () => void;
  const wait = new Promise<void>(resolve => { release = resolve; });
  const stream = new ShapeStream({
    ...options,
    fetchClient: async input => {
      const n = urls.push(new URL(String(input)));
      if (n === 1) await wait;
      return snapshot(n);
    },
  });
  const shape = new Shape(stream);
  try {
    const first = stream.requestSnapshot({ limit: 1 });
    const second = stream.requestSnapshot({ limit: 2 });
    await new Promise(resolve => setTimeout(resolve, 0));
    release();
    await Promise.all([first, second]);
    assert.deepEqual(shape.currentRows, [{ version: 2 }]);
    assert.equal(urls[1]!.searchParams.get("handle"), "items");
    assert.equal(urls[1]!.searchParams.get("offset"), "1_0");
    assert.equal(stream.lastOffset, "1_0");
  } finally {
    shape.unsubscribe();
    stream.stop();
  }
});

it("releases the queue on failure and permits a subscriber to request another subset", { timeout: 2000 }, async () => {
  let calls = 0;
  const stream = new ShapeStream({
    ...options,
    fetchClient: async () => ++calls === 1 ? new Response("", { status: 400 }) : snapshot(calls),
  });
  stream.subscribe(async ([row]) => {
    if (row && "value" in row && row.value.version === 2) await stream.requestSnapshot({ limit: 3 });
  });
  const shape = new Shape(stream);
  try {
    const failed = stream.requestSnapshot({ limit: 1 });
    const next = stream.requestSnapshot({ limit: 2 });
    await assert.rejects(failed, /400/);
    await next;
    assert.deepEqual(shape.currentRows, [{ version: 3 }]);
  } finally {
    shape.unsubscribe();
    stream.stop();
  }
});

it("retries a rotated handle without reusing its old cursor or dropping POST parameters", async () => {
  for (const method of ["GET", "POST"] as const) {
    const requests: URL[] = [];
    const bodies: unknown[] = [];
    const stream = new ShapeStream({
      ...options, handle: "old", offset: "98_0",
      fetchClient: async (input, init) => {
        bodies.push(init?.body);
        if (requests.push(new URL(String(input))) === 1) {
          return new Response("[]", { status: 409, headers: { "electric-handle": "new" } });
        }
        return snapshot(2, "new");
      },
    });
    let resets = 0;
    const events: string[] = [];
    stream.onReset(() => { resets++; });
    stream.subscribe(messages => {
      for (const m of messages) events.push("control" in m.headers ? m.headers.control : "row");
    });
    try {
      await stream.requestSnapshot({ method, limit: 1 });
      assert.equal(requests.length, 2);
      const retry = requests[1]!.searchParams;
      assert.equal(retry.get("offset"), "-1");
      assert.equal(retry.get("handle"), "new");
      assert.ok(retry.has("cache-buster"));
      assert.equal(bodies[1], bodies[0]);
      assert.equal(resets, 1);
      assert.deepEqual(events, ["must-refetch", "row", "snapshot-end", "subset-end"]);
      assert.equal(stream.shapeHandle, "new");
      assert.equal(stream.lastOffset, "-1");
    } finally {
      stream.stop();
    }
  }
});

it("bounds 409 retries and leaves live state untouched on failure or a read-only fetch", async () => {
  let calls = 0;
  const stream = new ShapeStream({
    ...options, handle: "old", offset: "8_0",
    fetchClient: async () => ++calls === 2 ? snapshot(2, "new") : new Response("[]", { status: 409 }),
  });
  try {
    const result = await stream.fetchSnapshot({ limit: 1 });
    assert.equal(result.data.length, 1);
    await assert.rejects(stream.requestSnapshot({ limit: 1 }), { status: 409 });
    assert.ok(calls <= 7);
    assert.equal(stream.shapeHandle, "old");
    assert.equal(stream.lastOffset, "8_0");
  } finally {
    stream.stop();
  }
});

it("keeps a now stream on demand after a headerless 409 and clears its prior rows", async () => {
  const requests: URL[] = [];
  const stream = new ShapeStream({
    ...options,
    fetchClient: async input => {
      const n = requests.push(new URL(String(input)));
      if (n === 1) return snapshot(1, "old");
      if (n === 2) return new Response("[]", { status: 409 });
      return Response.json({
        metadata: { snapshot_mark: 2, database_lsn: "2", xmin: "1", xmax: "2", xip_list: [] },
        data: [],
      }, { headers: { "electric-handle": "new", "electric-offset": "2_0" } });
    },
  });
  const shape = new Shape(stream);
  try {
    await stream.requestSnapshot({ limit: 1 });
    assert.equal(shape.currentRows.length, 1);
    await stream.requestSnapshot({ limit: 1 });
    assert.equal(requests[2]!.searchParams.has("handle"), false);
    assert.deepEqual(shape.currentRows, []);
    assert.equal(stream.shapeHandle, "new");
    assert.equal(stream.lastOffset, "2_0");
    assert.equal(stream.isUpToDate, true);
  } finally {
    shape.unsubscribe();
    stream.stop();
  }
});

it("rejects a stale success after rotation before resetting or publishing", async () => {
  let calls = 0;
  const stream = new ShapeStream({
    ...options, handle: "old", offset: "8_0",
    fetchClient: async () => ++calls === 1
      ? new Response("[]", { status: 409, headers: { "electric-handle": "new" } })
      : snapshot(1, "old"),
  });
  let events = 0;
  stream.onReset(() => { events++; });
  stream.subscribe(() => { events++; });
  try {
    await assert.rejects(stream.requestSnapshot({ limit: 1 }), /different handle/);
    assert.equal(events, 0);
    assert.equal(stream.shapeHandle, "old");
    assert.equal(stream.lastOffset, "8_0");
  } finally {
    stream.stop();
  }
});
