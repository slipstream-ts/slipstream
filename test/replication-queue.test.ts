import assert from "node:assert/strict";
import { it } from "node:test";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { MockPostgresTcpServer } from "./mock-pg-server.ts";

function gate() {
  let resolve!: () => void;
  const promise = new Promise<void>(r => { resolve = r; });
  return { resolve, promise };
}

it("pauses queued replication during a blocked commit and drains in order", async () => {
  const pg = new MockPostgresTcpServer();
  const socket = pg.connectInMemoryStream();
  const client = PostgresWireClient.fromUrl(pg.connectionUrl, true, () => socket);
  const stop = new AbortController();
  const ready = gate();
  const blocked = gate();
  const release = gate();
  const drained = gate();
  const seen: number[] = [];
  await client.connect();
  const loop = client.startLogicalReplication({
    slotName: "queue_test", publicationName: "pub", signal: stop.signal,
    onAssemblerReady: () => ready.resolve(),
    async onTransaction(tx) {
      seen.push(tx.xid);
      if (tx.xid === 1) {
        blocked.resolve();
        await release.promise;
      }
      if (tx.xid === 194) drained.resolve();
    },
  });
  try {
    await ready.promise;
    pg.broadcastPgOutputTransaction(1, 4097n, []);
    await blocked.promise;
    let received = 0;
    socket.on("data", (bytes: Uint8Array) => { received += bytes.byteLength; });
    const content = new Uint8Array(65536);
    for (let i = 2; i <= 194; i++) {
      pg.broadcastPgOutputTransaction(i, 4096n + BigInt(i), [
        { tag: "message", transactional: true, prefix: "test", lsn: 0n, content },
      ]);
    }
    await new Promise<void>(resolve => setImmediate(resolve));
    assert.ok(received > 0 && received < 5 * 1024 * 1024, String(received));
    assert.ok(socket.isPaused());
    release.resolve();
    await drained.promise;
    assert.equal(socket.isPaused(), false);
    assert.deepEqual(seen, Array.from({ length: 194 }, (_, i) => i + 1));
  } finally {
    release.resolve();
    stop.abort();
    await loop.catch((err) => { if (!socket.destroyed) throw err; });
    await client.close();
    await pg.stop();
  }
});
