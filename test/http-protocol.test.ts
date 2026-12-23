import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { getLiveClientCounts } from "../src/http/sync-protocol.ts";
import {
  CHUNK_LAST_OFFSET_HEADER,
  CHUNK_UP_TO_DATE_HEADER,
  LIVE_CACHE_BUSTER_HEADER,
  SHAPE_HANDLE_HEADER,
  SHAPE_SCHEMA_HEADER,
} from "../src/http/headers.ts";
import {
  startServer,
  type RunningSlipstreamServer,
} from "../src/http/server.ts";
import {
  isChangeMessage,
  isControlMessage,
  type RelationInfo,
  type ShapeLogMessage,
} from "../src/types.ts";

const todosRel: RelationInfo = {
  oid: 4001,
  schema: "public",
  table: "todos",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "title", typeOid: 1043, typeName: "varchar", typeMod: 124, isKey: false },
    { name: "done", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
  ],
};

describe("Electric v1 HTTP Protocol Conformance (/v1/shape)", () => {
  let server: RunningSlipstreamServer;
  const doFetch = (input: string | URL | Request, init?: RequestInit) =>
    server.handler(new Request(input, init));

  before(async () => {
    server = await startServer({
      listenHttp: false,
      secret: "test_secret_123",
      livePollTimeoutMs: 150,
      sseHeartbeatIntervalMs: 15,
      snapshotProvider: {
        async queryTableSnapshot() {
          return {
            relation: todosRel,
            lsn: 100n,
            rows: [
              { id: "1", title: "First", done: "false" },
              { id: "2", title: "Second", done: "true" },
              { id: "3", title: "Third", done: "false" },
            ],
          };
        },
      },
    });
  });

  after(async () => {
    await server.stop();
  });

  const authHeaders = { authorization: "Bearer test_secret_123" };

  it("enforces secret auth, CORS preflight, /v1/health, and 400 parameter validations", async () => {
    const health = await doFetch(`${server.url}/v1/health`);
    assert.equal(health.status, 200);
    assert.deepEqual(await health.json(), { status: "active" });

    const preflight = await doFetch(`${server.url}/v1/shape`, {
      method: "OPTIONS",
      headers: { origin: "https://app.example.com", "access-control-request-method": "GET" },
    });
    assert.equal(preflight.status, 204);
    assert.equal(preflight.headers.get("access-control-allow-origin"), null);
    assert.ok(
      preflight.headers
        .get("access-control-expose-headers")
        ?.includes("electric-handle")
    );

    const unauth = await doFetch(`${server.url}/v1/shape?table=todos&offset=-1`);
    assert.equal(unauth.status, 401);

    const noTable = await doFetch(`${server.url}/v1/shape?offset=-1`, {
      headers: authHeaders,
    });
    assert.equal(noTable.status, 400);

    const noOffset = await doFetch(`${server.url}/v1/shape?table=todos`, {
      headers: authHeaders,
    });
    assert.equal(noOffset.status, 400);

    const noHandle = await doFetch(`${server.url}/v1/shape?table=todos&offset=0_0`, {
      headers: authHeaders,
    });
    assert.equal(noHandle.status, 400);

    const liveOnMinusOne = await doFetch(
      `${server.url}/v1/shape?table=todos&offset=-1&live=true`,
      { headers: authHeaders }
    );
    assert.equal(liveOnMinusOne.status, 400);

    const badWhere = await doFetch(
      `${server.url}/v1/shape?table=todos&offset=-1&where=${encodeURIComponent("done = AND")}`,
      { headers: authHeaders }
    );
    assert.equal(badWhere.status, 400);
  });

  it("paginates snapshots, emits electric-schema & Cache-Control, and supports ETag 304", async () => {
    // Page 1 (limit=2): NOT yet up-to-date!
    const page1 = await doFetch(
      `${server.url}/v1/shape?table=todos&offset=-1&max_shape_page_size=2`,
      { headers: authHeaders }
    );
    assert.equal(page1.status, 200);
    const handle = page1.headers.get(SHAPE_HANDLE_HEADER)!;
    const offset1 = page1.headers.get(CHUNK_LAST_OFFSET_HEADER)!;
    const schemaJson = JSON.parse(page1.headers.get(SHAPE_SCHEMA_HEADER)!);
    const etag1 = page1.headers.get("etag")!;

    assert.ok(handle);
    assert.equal(offset1, "0_1");
    assert.equal(page1.headers.has(CHUNK_UP_TO_DATE_HEADER), false);
    assert.deepEqual(schemaJson.id, {
      type: "int4",
      pk_index: 0,
      not_null: true,
    });
    assert.equal(schemaJson.title.max_length, 120);

    const msgs1 = (await page1.json()) as ShapeLogMessage[];
    assert.equal(msgs1.length, 2);

    // ETag conditional GET -> 304 Not Modified
    const cachedRes = await doFetch(
      `${server.url}/v1/shape?table=todos&offset=-1&max_shape_page_size=2`,
      {
        headers: { ...authHeaders, "if-none-match": etag1 },
      }
    );
    assert.equal(cachedRes.status, 304);

    // Page 2: catches up and emits `up-to-date`!
    const page2 = await doFetch(
      `${server.url}/v1/shape?table=todos&handle=${handle}&offset=${offset1}&max_shape_page_size=2`,
      { headers: authHeaders }
    );
    assert.equal(page2.status, 200);
    assert.equal(page2.headers.has(CHUNK_UP_TO_DATE_HEADER), true);
    const msgs2 = (await page2.json()) as ShapeLogMessage[];
    assert.equal(msgs2.length, 2);
    assert.equal(isControlMessage(msgs2[1]!), true);
  });

  it("supports offset=now, POST subset queries, live=true wakeup & cursor rotation, SSE, and DELETE 409 resets", async () => {
    // 1. `offset=now` skips history
    const nowRes = await doFetch(
      `${server.url}/v1/shape?table=todos&offset=now&secret=test_secret_123`
    );
    assert.equal(nowRes.status, 200);
    const handle = nowRes.headers.get(SHAPE_HANDLE_HEADER)!;
    const tipOffset = nowRes.headers.get(CHUNK_LAST_OFFSET_HEADER)!;
    const nowBody = (await nowRes.json()) as ShapeLogMessage[];
    assert.equal(nowBody.length, 1);
    assert.ok(isControlMessage(nowBody[0]!));

    // 2. `live=true` timeout rotates `electric-cursor`
    const liveTimeoutRes = await doFetch(
      `${server.url}/v1/shape?table=todos&handle=${handle}&offset=${tipOffset}&live=true&cursor=123`,
      { headers: authHeaders }
    );
    assert.equal(liveTimeoutRes.status, 200);
    const nextCursor = liveTimeoutRes.headers.get(LIVE_CACHE_BUSTER_HEADER);
    assert.ok(nextCursor && nextCursor !== "123");

    // 3. `live=true` wakes up immediately when a WAL commit lands!
    const livePromise = doFetch(
      `${server.url}/v1/shape?table=todos&handle=${handle}&offset=${tipOffset}&live=true`,
      { headers: authHeaders }
    );

    await new Promise((r) => setTimeout(r, 25));
    server.shapeManager.applyTransaction({
      xid: 88,
      lsn: 300n,
      commitTimestampUs: 5000n,
      changes: [
        {
          kind: "insert",
          relation: todosRel,
          newRow: { id: "4", title: "Live Task", done: "false" },
        },
      ],
    });

    const liveRes = await livePromise;
    assert.equal(liveRes.status, 200);
    assert.equal(liveRes.headers.has(SHAPE_SCHEMA_HEADER), false);
    const liveMsgs = (await liveRes.json()) as ShapeLogMessage[];
    assert.equal(liveMsgs.length, 2);
    assert.ok(isChangeMessage(liveMsgs[0]!) && liveMsgs[0]!.value.id === "4");
    const afterLiveOffset = liveRes.headers.get(CHUNK_LAST_OFFSET_HEADER)!;

    // 4. `POST /v1/shape` structured subset snapshot (`id = ANY($1)`)
    const postRes = await doFetch(`${server.url}/v1/shape?table=todos&offset=-1`, {
      method: "POST",
      headers: { ...authHeaders, "content-type": "application/json" },
      body: JSON.stringify({
        where: "id = ANY($1)",
        params: { 1: [2, 3] },
      }),
    });
    assert.equal(postRes.status, 200);
    assert.equal(postRes.headers.get("electric-snapshot"), "true");
    const postPayload = (await postRes.json()) as {
      metadata: { snapshot_mark: number; xmin: string; xmax: string };
      data: Array<{ value: { id: string } }>;
    };
    assert.equal(typeof postPayload.metadata.snapshot_mark, "number");
    assert.deepEqual(
      postPayload.data.map((r) => r.value.id),
      ["2", "3"]
    );

    // 5. SSE (`live=true&live_sse=true`) streams keep-alives & live commits
    const sseAbort = new AbortController();
    const sseRes = await doFetch(
      `${server.url}/v1/shape?table=todos&handle=${handle}&offset=${afterLiveOffset}&live=true&live_sse=true`,
      { headers: authHeaders, signal: sseAbort.signal }
    );
    assert.equal(sseRes.status, 200);
    assert.ok(sseRes.headers.get("content-type")?.includes("text/event-stream"));

    const reader = sseRes.body!.getReader();
    const decoder = new TextDecoder();

    setTimeout(() => {
      server.shapeManager.applyTransaction({
        xid: 89,
        lsn: 310n,
        commitTimestampUs: 6000n,
        changes: [
          {
            kind: "insert",
            relation: todosRel,
            newRow: { id: "5", title: "SSE Task", done: "true" },
          },
        ],
      });
    }, 30);

    let sseText = "";
    while (!sseText.includes("SSE Task")) {
      const { done, value } = await reader.read();
      if (done) break;
      sseText += decoder.decode(value, { stream: true });
    }
    assert.ok(sseText.includes(": keep-alive"));
    assert.ok(sseText.includes('"SSE Task"'));
    sseAbort.abort();
    reader.releaseLock();

    // 6. `DELETE /v1/shape` invalidates handle -> next poll gets `409 Conflict` + fresh `electric-handle`!
    const delRes = await doFetch(
      `${server.url}/v1/shape?handle=${handle}`,
      { method: "DELETE", headers: authHeaders }
    );
    assert.equal(delRes.status, 202);

    const conflictRes = await doFetch(
      `${server.url}/v1/shape?table=todos&handle=${handle}&offset=${afterLiveOffset}`,
      { headers: authHeaders }
    );
    assert.equal(conflictRes.status, 409);
    const replacementHandle = conflictRes.headers.get(SHAPE_HANDLE_HEADER);
    assert.ok(replacementHandle && replacementHandle !== handle);
    const conflictBody = (await conflictRes.json()) as ShapeLogMessage[];
    assert.deepEqual(conflictBody, [{ headers: { control: "must-refetch" } }]);
  });
});

it("negotiates gzip independently for clients waking on the same live page", async () => {
  const server = await startServer({
    hostname: "127.0.0.1",
    port: 0,
    snapshotProvider: {
      async queryTableSnapshot() {
        return { relation: todosRel, lsn: 1n, rows: [] };
      },
    },
  });
  try {
    const url = new URL("/v1/shape?table=todos&offset=now", server.url);
    const initial = await fetch(url);
    await initial.text();
    url.searchParams.set("handle", initial.headers.get(SHAPE_HANDLE_HEADER)!);
    url.searchParams.set("offset", initial.headers.get(CHUNK_LAST_OFFSET_HEADER)!);
    url.searchParams.set("live", "true");
    const encodings = ["gzip", "identity", "gzip"];
    const before = getLiveClientCounts().longPoll;
    const responses = encodings.map(encoding =>
      fetch(url, { headers: { "accept-encoding": encoding } })
    );
    const deadline = Date.now() + 5000;
    while (getLiveClientCounts().longPoll < before + responses.length) {
      assert.ok(Date.now() < deadline, "clients did not enter long poll");
      await new Promise(resolve => setTimeout(resolve, 5));
    }
    const title = "é".repeat(1500);
    server.shapeManager.applyTransaction({
      xid: 2, lsn: 2n, commitTimestampUs: 5000n,
      changes: [{ kind: "insert", relation: todosRel, newRow: { id: "1", title, done: "false" } }],
    });
    const bodies = await Promise.all(responses.map(async (pending, i) => {
      const response = await pending;
      assert.equal(response.status, 200);
      assert.equal(response.headers.get("content-encoding"), encodings[i] === "gzip" ? "gzip" : null);
      assert.match(response.headers.get("vary") ?? "", /accept-encoding/i);
      return response.text();
    }));
    assert.equal(new Set(bodies).size, 1);
    assert.equal(JSON.parse(bodies[0]!)[0].value.title, title);
  } finally {
    await server.stop();
  }
});
