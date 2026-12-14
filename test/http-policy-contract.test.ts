import assert from "node:assert/strict";
import { it } from "node:test";
import { startElectricServer } from "../src/http/server.ts";
import { readWebRequestTextBounded, PayloadTooLargeError } from "../src/http/sync-protocol.ts";
import { buildOrderedParamList } from "../src/pg/wire.ts";

it("counts request bytes before decoding a split UTF-8 value", async () => {
  const bytes = new TextEncoder().encode("café");
  const request = () => new Request("http://localhost/", {
    method: "POST",
    body: new ReadableStream({
      start(c) {
        c.enqueue(bytes.slice(0, 4));
        c.enqueue(bytes.slice(4));
        c.close();
      },
    }),
    duplex: "half",
  } as RequestInit);
  assert.equal(await readWebRequestTextBounded(request(), 5), "café");
  await assert.rejects(readWebRequestTextBounded(request(), 4), PayloadTooLargeError);
});

it("retains both supported spellings of ordinary positional arguments", () => {
  assert.deepEqual(buildOrderedParamList({ "1": "A", "$2": "B" }), ["A", "B"]);
});

it("keeps a header-authorized live query private", async () => {
  const secret = "local-test-only";
  const server = await startElectricServer({
    port: 0, hostname: "127.0.0.1", secret,
    authorizeQuery: () => ({ cache: "public" }),
    snapshotProvider: {
      async queryTableSnapshot() {
        return {
          relation: {
            oid: 1, schema: "public", table: "items", replicaIdentity: "f",
            columns: [{ name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 }],
          },
          lsn: 1n, rows: [{ id: "1" }],
        };
      },
    },
  });
  try {
    const url = new URL("/v1/query", server.url);
    url.searchParams.set("sql", "SELECT id FROM items");
    url.searchParams.set("offset", "-1");
    const res = await fetch(url, { headers: { authorization: `Bearer ${secret}` } });
    assert.equal(res.status, 200, await res.text());
    assert.doesNotMatch(res.headers.get("cache-control") ?? "", /\bpublic\b/i);
    assert.match(res.headers.get("cache-control") ?? "", /private|no-store/i);
  } finally {
    await server.stop();
  }
});
