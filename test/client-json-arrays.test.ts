import assert from "node:assert/strict";
import { it } from "node:test";
import { LargeBatch } from "../src/client/json-arrays.ts";
import { ShapeStream } from "../src/client/shape-stream.ts";
import { readJsonBatches } from "../src/client/transport.ts";

const schema = { parts: { type: "jsonb" }, note: { type: "text" }, id: { type: "int4" } };
const parts = Array.from({ length: 90 }, (_, i) => ({
  i, text: "🦊\n\\\",[]{}".padEnd(15000, "x"), nested: [null, true, { a: "]" }],
}));
const raw = JSON.stringify(parts);
const update = {
  key: "k", headers: { operation: "update", txids: [1, 2] },
  value: { id: "7", parts: raw, note: "[not JSON]" },
  old_value: { parts: "[1]" },
};
const metadata = { xmin: "1", xmax: "2", xip_list: [], snapshot_mark: 7, database_lsn: "5" };
const headers = {
  "electric-schema": JSON.stringify(schema), "electric-offset": "50_0",
  "electric-handle": "new", "slipstream-json-batches": "lines-v1",
};
const options = {
  url: "http://localhost/v1/shape", params: { table: "items" }, offset: "now" as const,
  autoStart: false,
};

it("decodes a large update in bounded groups, including old_value and adjacent messages", async () => {
  const control = { headers: { control: "up-to-date" } };
  const wire = '[\n{"key":"first"}\n,' + [update, control].map(v => JSON.stringify(v)).join(",") + '\n]';
  const bytes = new TextEncoder().encode(wire);
  let offset = 0;
  const body = new ReadableStream<Uint8Array>({
    pull(c) {
      if (offset >= bytes.length) return c.close();
      c.enqueue(bytes.subarray(offset, offset + 8191));
      offset += 8191;
    },
  });
  const parse = JSON.parse;
  let largest = 0;
  try {
    JSON.parse = (s, reviver) => {
      largest = Math.max(largest, s.length);
      return parse(s, reviver);
    };
    const { data } = await readJsonBatches(body, rows => rows, new AbortController().signal, undefined, schema);
    assert.deepEqual(data, [{ key: "first" }, {
      ...update, value: { ...update.value, parts }, old_value: { parts: [1] },
    }, control]);
    assert.ok(largest < 512 * 1024, String(largest));
  } finally {
    JSON.parse = parse;
  }
});

it("preserves nested escapes, unusual keys, SQL nulls and unrelated strings at every split", () => {
  const key = 'a"\\\u0001';
  const value = { [key]: [1, false, null, 'x\\"', { a: ["🦊", ",]"] }], parts: null, note: "[1]" };
  const row = { value: { ...value, [key]: JSON.stringify(value[key]) }, headers: { tags: ["[0]"] } };
  const wire = JSON.stringify(row);
  for (let i = 0; i <= wire.length; i++) {
    const batch = new LargeBatch({ ...schema, [key]: { type: "jsonb" } });
    batch.push(wire.slice(0, i));
    batch.push(wire.slice(i));
    assert.deepEqual(batch.finish(), [{ ...row, value }], "split " + i);
  }
});

it("keeps default and custom JSONB decoding distinct on subset snapshots", async () => {
  for (const custom of [false, true]) {
    const wire = '{"metadata":' + JSON.stringify(metadata) + ',"data":[\n' + JSON.stringify(update) + '\n]}';
    const parser = custom ? { jsonb: (s: string) => s.length } : undefined;
    const stream = new ShapeStream({
      ...options, parser,
      fetchClient: async () => new Response(wire, { headers }),
    });
    // MessageParser copies its options at construction.
    if (parser) Reflect.deleteProperty(parser, "jsonb");
    try {
      const { data } = await stream.requestSnapshot({ limit: 1 });
      assert.deepEqual(data[0]!.value, { id: 7, parts: custom ? raw.length : parts, note: "[not JSON]" });
    } finally {
      stream.stop();
    }
  }
});

it("never publishes or advances after malformed arrays or truncated pages", async () => {
  for (const bad of [raw.slice(0, -1), raw.slice(0, -1) + ",]", "[" + " ".repeat(raw.length) + ",1]", raw]) {
    const msg = { ...update, value: { parts: bad } };
    const wire = '{"metadata":' + JSON.stringify(metadata) + ',"data":[\n' + JSON.stringify(msg) +
      (bad === raw ? "\n]" : "\n]}");
    const stream = new ShapeStream({ ...options, fetchClient: async () => new Response(wire, { headers }) });
    let calls = 0;
    stream.subscribe(() => { calls++; });
    try {
      await assert.rejects(stream.requestSnapshot({ limit: 1 }));
      assert.equal(calls, 0);
      assert.equal(stream.lastOffset, "now");
      assert.equal(stream.shapeHandle, undefined);
    } finally {
      stream.stop();
    }
  }
});

it("decodes old and new values on an open long poll with only the initial schema", { timeout: 5000 }, async () => {
  const control = { headers: { control: "up-to-date" } };
  const requests: string[] = [];
  const stream = new ShapeStream({
    ...options, autoStart: true, offset: "-1", liveSse: false,
    fetchClient: async (url) => {
      const params = new URL(String(url)).searchParams;
      requests.push(params.get("offset")!);
      if (requests.length === 1) {
        return Response.json([control], { headers: {
          "electric-handle": "new", "electric-offset": "1_0", "electric-schema": headers["electric-schema"],
        } });
      }
      const responseHeaders = new Headers(headers);
      responseHeaders.delete("electric-schema");
      return new Response('[\n' + JSON.stringify(update) + ',' + JSON.stringify(control) + '\n]', {
        headers: responseHeaders,
      });
    },
  });
  try {
    const result = await new Promise<unknown>((resolve, reject) => {
      stream.subscribe(messages => {
        const msg = messages.find(m => "value" in m);
        if (msg) {
          stream.stop();
          resolve(msg);
        }
      });
      stream.onErrorStateChange(err => { if (err) reject(err); });
    });
    assert.deepEqual(requests, ["-1", "1_0"]);
    assert.deepEqual(result, { ...update, value: { id: 7, parts, note: "[not JSON]" }, old_value: { parts: [1] } });
    assert.equal(stream.lastOffset, "50_0");
  } finally {
    stream.stop();
  }
});

it("uses the last occurrence of duplicate columns and value objects like JSON.parse", () => {
  for (const [wire, parts] of [
    ['{"value":{"parts":"[1]","parts":null}}', null],
    ['{"value":{"parts":"[1]","parts":"[2]"}}', [2]],
    ['{"value":{"parts":"[1]"},"value":{"parts":null}}', null],
  ] as const) {
    const batch = new LargeBatch(schema);
    batch.push(wire);
    assert.deepEqual(batch.finish(), [{ value: { parts } }]);
  }
});
