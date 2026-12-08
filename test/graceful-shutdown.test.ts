import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { startElectricServer } from "../src/http/server.ts";
import type { RelationInfo, SnapshotProvider } from "../src/types.ts";

const rel: RelationInfo = {
  oid: 5001,
  schema: "public",
  table: "todos",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

const provider: SnapshotProvider = {
  async queryTableSnapshot() {
    return { relation: rel, lsn: 10n, rows: [{ id: "1", title: "a" }] };
  },
};

describe("graceful shutdown", () => {
  it("answers pending long-polls and ends SSE streams at the client's offset on stop()", async () => {
    const server = await startElectricServer({
      port: 0,
      snapshotProvider: provider,
      livePollTimeoutMs: 60_000,
      sseTimeoutMs: 60_000,
      sseHeartbeatIntervalMs: 30_000,
    });
    const base = `${server.url}/v1/shape?table=todos`;

    const first = await fetch(`${base}&offset=-1`);
    assert.equal(first.status, 200);
    await first.json();
    const handle = first.headers.get("electric-handle")!;
    const offset = first.headers.get("electric-offset")!;

    const longPoll = fetch(`${base}&live=true&handle=${handle}&offset=${offset}`);
    const sse = fetch(
      `${base}&live=true&live_sse=true&handle=${handle}&offset=${offset}`
    );
    const sseRes = await sse;
    assert.equal(sseRes.status, 200);
    const sseText = sseRes.text();
    await new Promise((r) => setTimeout(r, 100));

    const startedAt = Date.now();
    const stopped = server.stop();

    const pollRes = await longPoll;
    assert.equal(pollRes.status, 200);
    assert.equal(pollRes.headers.get("electric-offset"), offset);
    assert.equal(pollRes.headers.get("electric-handle"), handle);
    const body = (await pollRes.json()) as Array<{ headers: { control?: string } }>;
    assert.equal(body.at(-1)?.headers.control, "up-to-date");

    const events = await sseText;
    assert.match(events, /"control":"up-to-date"/);
    // Draining must not send an eager keep-alive (heartbeat is 30 s here).
    assert.doesNotMatch(events, /: keep-alive/);

    await stopped;
    assert.ok(Date.now() - startedAt < 2_000, "stop() should not wait for live timeouts");

    // Calling stop() again is a no-op.
    await server.stop();
  });

  it("delivers a transaction applied between the drain wake-up and the SSE close", async () => {
    const server = await startElectricServer({
      listenHttp: false,
      snapshotProvider: provider,
      sseTimeoutMs: 60_000,
      sseHeartbeatIntervalMs: 30_000,
    });
    const base = "http://localhost/v1/shape?table=todos";
    const first = await server.handler(new Request(`${base}&offset=-1`));
    await first.json();
    const handle = first.headers.get("electric-handle")!;
    const offset = first.headers.get("electric-offset")!;

    const sseRes = await server.handler(
      new Request(`${base}&live=true&live_sse=true&handle=${handle}&offset=${offset}`)
    );
    const sseText = sseRes.text();
    await new Promise((r) => setTimeout(r, 50));

    // Wake the SSE waiter for the drain, then apply a transaction before it resumes.
    server.shapeManager.drainLiveRequests();
    server.shapeManager.applyTransaction({
      xid: 7,
      lsn: 20n,
      commitTimestampUs: 1n,
      changes: [{ kind: "insert", relation: rel, newRow: { id: "2", title: "late" } }],
    });

    const events = await sseText;
    // The closing up-to-date advertises LSN 20, so the insert must be in the stream:
    // the client resumes from that LSN and would never see it otherwise.
    assert.match(events, /"title":"late"/);
    assert.match(events, /"control":"up-to-date"/);
    assert.ok(
      events.indexOf('"title":"late"') < events.lastIndexOf('"control":"up-to-date"'),
      "the insert must come before the closing up-to-date"
    );
    await server.stop();
  });

  it("drains in-memory-only servers too (listenHttp: false)", async () => {
    const server = await startElectricServer({
      listenHttp: false,
      snapshotProvider: provider,
      livePollTimeoutMs: 60_000,
    });
    const base = "http://localhost/v1/shape?table=todos";
    const first = await server.handler(new Request(`${base}&offset=-1`));
    await first.json();
    const handle = first.headers.get("electric-handle")!;
    const offset = first.headers.get("electric-offset")!;
    const poll = server.handler(
      new Request(`${base}&live=true&handle=${handle}&offset=${offset}`)
    );
    await new Promise((r) => setTimeout(r, 50));
    await server.stop();
    const res = await poll;
    assert.equal(res.status, 200);
    await res.arrayBuffer();
  });
});
