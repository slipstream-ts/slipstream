import type { StoredLogEntry } from "../src/storage/interface.ts";
import { mkdtempSync, readFileSync, rmSync, existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import assert from "node:assert/strict";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";

// node bench/compact.ts [row count] [payload bytes] [updated rows per round] [rounds]
const [count = 4000, bytes = 16384, changed = 40, rounds = 12] = process.argv.slice(2).map(Number);
assert.ok([count, bytes, changed, rounds].every(n => Number.isSafeInteger(n) && n > 0));
assert.ok(changed <= count);
const dir = mkdtempSync(join(tmpdir(), "compact-"));
const store = new SqliteShapeLogStore(join(dir, "log.db"));
const handle = "items";
try {
  store.initShape({
    handle, shapeKey: handle,
    definition: { schema: "public", table: handle, replica: "default" },
    schema: { id: { type: "int4" }, v: { type: "text" } },
    snapshotLsn: 10n, latestOffset: "0_0", minValidOffset: "-1", createdAtMs: 1,
  });
  const payload = "a".repeat(bytes);
  const samples = [];
  for (let tx = 0; tx <= rounds + 1; tx++) {
    const size = tx ? changed : count;
    const operation = tx ? "update" : "insert";
    for (let start = 0; start < size; start += 128) {
      const entries = Array.from({ length: Math.min(128, size - start) }, (_, i): StoredLogEntry => {
        const op = start + i;
        const id = String((op + tx * changed) % count);
        const key = '"public"."items"/"' + id + '"';
        const offset = `${tx}_${op}` as const;
        const value = { id, v: tx + payload };
        return {
          txOffset: BigInt(tx), opOffset: op, offset, key, operation,
          message: { key, value, headers: { operation, relation: ["public", handle] }, offset },
        };
      });
      store.appendBatch(handle, entries, [], entries.at(-1)!.offset);
    }
    if (!tx) continue;
    const start = performance.now();
    const stats = store.compact(handle);
    const ms = performance.now() - start;
    assert.equal(stats.removedEntries, changed);
    assert.equal(stats.remainingEntries, count);
    if (tx > 1) samples.push(ms);
  }
  samples.sort((a, b) => a - b);
  const peak = "/sys/fs/cgroup/memory.peak";
  console.log(JSON.stringify({
    count, bytes, changed, rounds,
    median: samples[Math.floor(rounds / 2)],
    p99: rounds >= 100 ? samples[Math.ceil(0.99 * rounds) - 1] : undefined,
    max: samples.at(-1),
    peakMiB: existsSync(peak) ? Number(readFileSync(peak, "utf8")) / 2**20 : undefined,
  }));
} finally {
  store.close();
  rmSync(dir, { recursive: true, force: true });
}
