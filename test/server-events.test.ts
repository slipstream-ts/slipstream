import assert from "node:assert/strict";
import { it } from "node:test";
import { setImmediate } from "node:timers/promises";
import { defineConfig, startServer, type SlipstreamEvent } from "../src/index.ts";
import { createEventReporter } from "../src/server-events.ts";
import { readSlotLag } from "../src/pg/replication-slot.ts";

it("reports outages once and lag only across the high and recovery thresholds", async () => {
  const events: SlipstreamEvent[] = [];
  const reporter = createEventReporter(e => events.push(e));
  reporter.reconnected(); // initial connection
  reporter.disconnected();
  reporter.disconnected();
  reporter.reconnected();
  reporter.reconnected();
  for (const mib of [0, 63, 64, 100, 63, 17, 16, 0]) reporter.lag(mib * 1024 ** 2);
  await setImmediate();
  assert.deepEqual(events.map(e => e.type), [
    "replication_disconnected", "replication_reconnected", "replication_lag", "replication_lag",
  ]);
  assert.ok(events.some(e => e.type === "replication_reconnected" && e.downtimeMs >= 0));
  assert.deepEqual(events.filter(e => e.type === "replication_lag").map(e => [e.level, e.lagBytes]),
    [["high", 64 * 1024 ** 2], ["normal", 16 * 1024 ** 2]]);
});

it("does not treat an absent or unconfirmed slot as caught up", async () => {
  assert.equal(await readSlotLag(async () => [], "test"), undefined);
  for (const lag_bytes of [null, "0", "67108864"]) {
    const bytes = await readSlotLag(async () => [{ rows: [{ lag_bytes }], fields: [], commandTag: "SELECT" }], "test");
    assert.equal(bytes, lag_bytes === null ? undefined : Number(lag_bytes));
  }
});

for (const target of ["shape", "query"] as const) {
  it(`reports a failed initial ${target} snapshot without leaking inputs or flooding retries`, async () => {
    const events: SlipstreamEvent[] = [];
    const server = await startServer({
      port: 0, hostname: "127.0.0.1", secret: "api-secret",
      auth: defineConfig({ onEvent: (event) => events.push(event) }),
      snapshotProvider: {
        async queryTableSnapshot() {
          throw Object.assign(new Error("private database detail"), { errcode: 13 });
        },
      },
    });
    try {
      const path = target === "shape" ? "shape?table=private_table" : "query?sql=SELECT%20*%20FROM%20private_table";
      for (let i = 0; i < 3; i++) {
        const res = await fetch(server.url + "/v1/" + path + "&offset=-1", {
          headers: { authorization: "Bearer api-secret" },
        });
        assert.equal(res.status, 503, await res.text());
      }
      await setImmediate();
      assert.deepEqual(events.map(({ timestamp, ...data }) => data), [
        { type: "snapshot_failed", target, reason: "storage" },
        { type: "storage_error", source: "request" },
      ]);
    } finally {
      await server.stop();
    }
  });
}
