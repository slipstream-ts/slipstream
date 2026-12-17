// node bench/subset-memory.ts [MiB] [identity|gzip]
// Separate Node processes so each side has its own peak RSS. The provider
// starts with materialized text rows, as it would after a Postgres query.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { ShapeStream } from "../src/client/shape-stream.ts";
import { startElectricServer } from "../src/http/server.ts";
import { parsePgSnapshot } from "../src/pg/xid.ts";

const count = 715;
const size = Math.floor(Number(process.argv[2] ?? 339) * 1024 ** 2 / count);
const encoding = process.argv[3] ?? "identity";
const url = process.argv[4];
const peakMiB = () => Math.round(process.resourceUsage().maxRSS / 1024);
if (url) {
  const stream = new ShapeStream({
    url, subscribe: false, params: { table: "messages", log: "changes_only" },
    headers: { "accept-encoding": encoding },
    fetchClient: async (input, init) => {
      const response = await fetch(input, init);
      assert.equal(response.headers.get("content-encoding") ?? "identity", encoding);
      return response;
    },
  });
  const start = performance.now();
  const { data, metadata } = await stream.fetchSnapshot({ orderBy: "id", limit: count });
  const elapsedMs = Math.round(performance.now() - start);
  const clientMiB = peakMiB();
  assert.equal(data.length, count);
  for (const [i, message] of data.entries()) {
    assert.equal(Number(message.value.id), i);
    assert.equal(message.headers.snapshot_mark, metadata.snapshot_mark);
    assert.equal(message.value.body, String(i).padEnd(size, "x"));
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
    snapshotProvider: {
      async queryTableSnapshot() { return { ...meta, rows: [] }; },
      async querySubsetSnapshot() { return { ...meta, rows }; },
    },
  });
  try {
    const { stdout } = await promisify(execFile)(process.execPath, [
      process.argv[1]!, process.argv[2] ?? "339", encoding, server.url + "/v1/shape",
    ]);
    console.log({ ...JSON.parse(stdout), serverMiB: peakMiB(), count, encoding });
  } finally {
    await server.stop();
  }
}
