import assert from "node:assert/strict";
import { it } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import zlib from "node:zlib";
import { startElectricServer } from "../src/http/server.ts";

it("bounds simultaneous snapshot compression without blocking health or live requests", async () => {
  const gzip = zlib.gzip;
  const pending: Array<() => void> = [];
  let hold = true;
  let started = 0;
  let sawCancelledRequest!: () => void;
  const received = new Promise<void>((resolve) => { sawCancelledRequest = resolve; });
  zlib.gzip = new Proxy(gzip, {
    apply(target, self, args) {
      started++;
      const run = () => Reflect.apply(target, self, args);
      if (hold) pending.push(run);
      else run();
    },
  });
  const server = await startElectricServer({
    port: 0,
    authorizeRequest: (request) => {
      if (request.headers.has("x-cancel")) sawCancelledRequest();
      return null;
    },
    snapshotProvider: {
      async queryTableSnapshot() {
        return {
          relation: {
            oid: 101, schema: "public", table: "items", replicaIdentity: "f",
            columns: [{ name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: true }],
          },
          lsn: 1n,
          rows: Array.from({ length: 20 }, (_, i) => ({ id: String(i) })),
        };
      },
    },
  }).finally(() => { zlib.gzip = gzip; });
  const url = server.url + "/v1/shape?table=items";
  const controller = new AbortController();
  const release = () => {
    hold = false;
    for (const run of pending.splice(0)) run();
  };
  try {
    const initial = await fetch(url + "&offset=-1", { headers: { "accept-encoding": "identity" } });
    const handle = initial.headers.get("electric-handle");
    const offset = initial.headers.get("electric-offset");
    const expected = await initial.json();
    const requests = Array.from({ length: 40 }, async () => {
      const result = await fetch(url + "&offset=-1", { headers: { "accept-encoding": "gzip" } });
      assert.deepEqual(await result.json(), expected);
    });
    for (let i = 0; i < 200 && pending.length < 32; i++) await sleep(5);
    const cancel = new AbortController();
    const abandoned = fetch(url + "&offset=-1", {
      signal: cancel.signal,
      headers: { "accept-encoding": "gzip", "x-cancel": "1" },
    });
    await received;
    cancel.abort();
    await assert.rejects(abandoned, { name: "AbortError" });

    const health = await fetch(server.url + "/v1/health");
    await health.text();
    assert.equal(health.status, 200);
    const live = await fetch(url + `&handle=${handle}&offset=${offset}&live=true&live_sse=true`, {
      signal: AbortSignal.any([controller.signal, AbortSignal.timeout(2000)]),
    });
    assert.match(live.headers.get("content-type") ?? "", /text\/event-stream/);
    assert.equal(pending.length, 32);
    controller.abort();
    release();
    await Promise.all(requests);
    assert.equal(started, 40);
  } finally {
    controller.abort();
    release();
    await server.stop();
  }
});
