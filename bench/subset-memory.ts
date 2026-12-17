// node bench/subset-memory.ts [MiB] [identity|gzip] [subset|query|rows|shape]
// Separate Node processes so each side has its own peak RSS. The provider
// starts with materialized text rows, as it would after a Postgres query.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { LiveQueryStream } from "../src/client/live-query-stream.ts";
import { ShapeStream } from "../src/client/shape-stream.ts";
import { startElectricServer } from "../src/http/server.ts";
import { parsePgSnapshot } from "../src/pg/xid.ts";

const count = 715;
const size = Math.floor(Number(process.argv[2] ?? 339) * 1024 ** 2 / count);
const encoding = process.argv[3] ?? "identity";
const mode = process.argv[4] ?? "subset";
assert.ok(["subset", "shape", "query", "rows"].includes(mode));
const url = process.argv[5];
const peakMiB = () => Math.round(process.resourceUsage().maxRSS / 1024);
if (url) {
  const sql = "SELECT id, body FROM messages";
  const headers = { "accept-encoding": encoding };
  let encoded = false;
  const fetchClient: typeof fetch = async (input, init) => {
    const response = await fetch(input, init);
    if ((response.headers.get("content-encoding") ?? "identity") === encoding) encoded = true;
    return response;
  };
  const start = performance.now();
  let values: { id?: unknown; body?: unknown }[];
  if (mode === "rows") {
    const response = await fetchClient(url + "?format=rows&sql=" + encodeURIComponent(sql), { headers });
    assert.equal(response.status, 200);
    values = (await response.json()).rows;
  } else if (mode === "query") {
    const query = new LiveQueryStream({ url, sql, headers, fetchClient, subscribe: false });
    values = await query.waitForUpToDate();
    query.close();
  } else {
    const stream = new ShapeStream({
      url, headers, fetchClient, subscribe: false,
      params: { table: "messages", log: mode === "subset" ? "changes_only" : "full" },
    });
    if (mode === "subset") {
      const { data, metadata } = await stream.fetchSnapshot({ orderBy: "id", limit: count });
      values = data.map((message, i) => {
        assert.equal(Number(message.value.id), i);
        assert.equal(message.headers.snapshot_mark, metadata.snapshot_mark);
        return message.value;
      });
    } else {
      values = [];
      await new Promise<void>(resolve => {
        stream.subscribe(messages => {
          for (const message of messages) {
            if ("value" in message) values.push(message.value);
            if ("control" in message.headers && message.headers.control === "up-to-date") resolve();
          }
        });
      });
    }
    stream.stop();
  }
  const elapsedMs = Math.round(performance.now() - start);
  const clientMiB = peakMiB();
  assert.ok(encoded);
  assert.equal(values.length, count);
  values.sort((a, b) => Number(a.id) - Number(b.id));
  for (const [i, row] of values.entries()) {
    assert.equal(Number(row.id), i);
    assert.equal(row.body, String(i).padEnd(size, "x"));
  }
  console.log(JSON.stringify({ elapsedMs, clientMiB }));
} else {
  const relation = {
    oid: 2030, schema: "public", table: "messages", replicaIdentity: "f" as const,
    columns: [
      { name: "id", typeName: "int4", typeOid: 23, typeMod: -1, isKey: true, pkIndex: 0 },
      { name: "body", typeName: "text", typeOid: 25, typeMod: -1, isKey: false },
    ],
  };
  const meta = { relation, lsn: 42n, pgSnapshot: parsePgSnapshot("100:105:102") };
  const rows = Array.from({ length: count }, (_, id) => ({
    id: String(id), body: Buffer.from(String(id).padEnd(size, "x")).toString(),
  }));
  const server = await startElectricServer({
    port: 0, hostname: "127.0.0.1",
    // Exercise a single large page even for normally paginated streams.
    chunkBytesThreshold: 1024 ** 3, defaultPageSize: 1000,
    snapshotProvider: {
      async queryTableSnapshot() { return { ...meta, rows: mode === "subset" ? [] : rows }; },
      async querySubsetSnapshot() { return { ...meta, rows }; },
    },
  });
  try {
    const { stdout } = await promisify(execFile)(process.execPath, [
      process.argv[1]!, process.argv[2] ?? "339", encoding, mode,
      server.url + (mode === "rows" || mode === "query" ? "/v1/query" : "/v1/shape"),
    ], { timeout: 60_000 });
    console.log({ ...JSON.parse(stdout), serverMiB: peakMiB(), count, encoding, mode });
  } finally {
    await server.stop();
  }
}
