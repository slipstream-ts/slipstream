import assert from "node:assert/strict";
import { it } from "node:test";
import { createLiveRequestWatchdog, readJsonBatches } from "../src/client/transport.ts";
import { ShapeStream } from "../src/client/shape-stream.ts";
import { LiveQueryStream } from "../src/client/live-query-stream.ts";
import { startElectricServer } from "../src/http/server.ts";
import { JSON_BATCH_HEADER } from "../src/http/headers.ts";
import { parsePgSnapshot } from "../src/pg/xid.ts";
import type { RelationInfo } from "../src/types.ts";

const relation: RelationInfo = {
  oid: 301, schema: "public", table: "messages", replicaIdentity: "f",
  columns: [
    { name: "id", typeName: "int4", typeOid: 23, typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "body", typeName: "text", typeOid: 25, typeMod: -1, isKey: false },
  ],
};
const sql = "SELECT id, body FROM messages";
const rows = Array.from({ length: 10 }, (_, i) => ({
  id: String(i), body: ("🦊\n,]" + i).padEnd(120000, "x"),
}));

it("streams shape and query pages and direct SQL rows over native gzip", { timeout: 15000 }, async () => {
  const server = await startElectricServer({
    port: 0, hostname: "127.0.0.1",
    snapshotProvider: {
      async queryTableSnapshot() {
        return { rows, relation, lsn: 42n, pgSnapshot: parsePgSnapshot("100:105:102") };
      },
    },
  });
  const url = server.url + "/v1/query";
  let batches = 0;
  const fetchClient: typeof fetch = async (input, init) => {
    const res = await fetch(input, init);
    if (res.headers.has(JSON_BATCH_HEADER)) {
      assert.equal(res.headers.get("content-encoding"), "gzip");
      batches++;
    }
    return res;
  };
  const common = { fetchClient, subscribe: false, headers: { "accept-encoding": "gzip" } };
  const shape = new ShapeStream({ ...common, url: server.url + "/v1/shape", params: { table: "messages" } });
  const query = new LiveQueryStream({ ...common, url, sql, autoStart: false });
  try {
    const res = await fetchClient(url + "?format=rows&sql=" + encodeURIComponent(sql), { headers: common.headers });
    assert.equal(res.status, 200);
    assert.equal(res.headers.get("cache-control"), "no-store");
    const snapshot = await res.json();
    assert.equal(snapshot.rows.length, rows.length);
    assert.ok(snapshot.handle && snapshot.offset);
    assert.equal(res.headers.has(JSON_BATCH_HEADER), false);
    assert.equal(res.headers.get("content-encoding"), "gzip");
    const calls: number[] = [];
    query.subscribe(result => { calls.push(result.length); });
    query.resume();
    const received = await query.waitForUpToDate();
    assert.equal(batches, 1);
    assert.equal(received.length, rows.length);
    for (const row of received) assert.equal(row.body, rows[Number(row.id)]!.body);
    assert.deepEqual(calls.filter(n => n > 0).slice(0, 1), [rows.length]);
    let inserts = 0;
    await new Promise<void>((resolve) => {
      shape.subscribe(messages => {
        for (const message of messages) {
          if ("value" in message) inserts++;
          if ("control" in message.headers && message.headers.control === "up-to-date") resolve();
        }
      });
    });
    assert.equal(inserts, rows.length);
    assert.equal(batches, 2);
  } finally {
    shape.stop();
    query.close();
    await server.stop();
  }
});

it("keeps a large WAL transaction intact on catch-up and long poll", async () => {
  const server = await startElectricServer({
    listenHttp: false,
    snapshotProvider: {
      async queryTableSnapshot() {
        return { rows: [], relation, lsn: 42n, pgSnapshot: parsePgSnapshot("100:105:102") };
      },
    },
  });
  try {
    const url = new URL("http://localhost/v1/query");
    url.search = new URLSearchParams({ sql, offset: "-1" }).toString();
    const initial = await server.handler(new Request(url));
    await initial.json();
    url.searchParams.set("handle", initial.headers.get("electric-handle")!);
    url.searchParams.set("offset", initial.headers.get("electric-offset")!);
    server.liveQueryManager.applyTransaction({
      xid: 110, lsn: 75n, commitTimestampUs: 1n,
      changes: rows.map(newRow => ({ kind: "insert", relation, newRow })),
    });
    for (const live of [false, true]) {
      url.searchParams.set("live", String(live));
      const response = await server.handler(new Request(url));
      assert.equal(response.headers.get(JSON_BATCH_HEADER), "lines-v1");
      const messages = await response.json();
      assert.equal(messages.length, rows.length + 1);
      assert.equal(messages.at(-1).headers.control, "up-to-date");
      const ids = messages.slice(0, -1).map((m: { value: { id: string } }) => Number(m.value.id));
      assert.deepEqual(ids.sort((a: number, b: number) => a - b), rows.map(r => Number(r.id)));
    }
  } finally {
    await server.stop();
  }
});

it("cancels an unfinished page on abort, even when the source never acknowledges it", async () => {
  const watchdog = createLiveRequestWatchdog(new AbortController().signal, false);
  let cancelled = false;
  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(new TextEncoder().encode('[\n{"id":1}\n'));
    },
    cancel() {
      cancelled = true;
      return new Promise<void>(() => {});
    },
  });
  try {
    const pending = readJsonBatches(body, rows => {
      queueMicrotask(() => watchdog.abort());
      return rows;
    }, watchdog.signal, watchdog);
    await assert.rejects(pending, { name: "AbortError" });
    assert.equal(cancelled, true);
    assert.equal(body.locked, false);
  } finally {
    watchdog.stop();
  }
});

it("tracks wire batches even when a transform drops the first group", async () => {
  const body = new Response('[\n1\n,2\n]').body!;
  const page = await readJsonBatches<number>(body, rows => rows.filter(n => n > 1), new AbortController().signal);
  assert.deepEqual(page.data, [2]);
});

it("rejects rows outside a subset's data array before parsing them", async () => {
  const body = new Response('{"metadata":{},"data":[],"other":[\n1\n]}').body!;
  await assert.rejects(
    readJsonBatches(body, () => assert.fail("unexpected rows"), new AbortController().signal),
    /Invalid snapshot header/
  );
});
