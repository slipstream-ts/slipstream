/**
 * A fixed piece of work of the kind the server does (JSON, strings, maps, SQLite).
 * The CPU time it takes on this machine is the yardstick for every time-based metric:
 * see `calibrate()` in baseline.ts. Run as a child process; prints one JSON line.
 * `wallMs` is the same work by the clock: far above `cpuMs` when the machine has more
 * to run than it has cores.
 */

import { DatabaseSync } from "node:sqlite";

const start = process.cpuUsage();
const startedAt = performance.now();
let sink = 0;

const rows = Array.from({ length: 2_000 }, (_, i) => ({ id: i, tenant: i % 50, payload: "x".repeat(96), nested: { a: i, b: [i, i + 1] } }));
for (let round = 0; round < 60; round++) {
  const text = JSON.stringify(rows);
  sink += (JSON.parse(text) as unknown[]).length;
}

const counts = new Map<string, number>();
for (let i = 0; i < 400_000; i++) {
  const key = `k${i % 5_000}`;
  counts.set(key, (counts.get(key) ?? 0) + i);
}
sink += counts.size;

const db = new DatabaseSync(":memory:");
db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
const insert = db.prepare("INSERT INTO t VALUES (?, ?)");
db.exec("BEGIN");
for (let i = 0; i < 60_000; i++) insert.run(i, `value-${i}`);
db.exec("COMMIT");
db.close();

const used = process.cpuUsage(start);
console.log(JSON.stringify({ cpuMs: (used.user + used.system) / 1000, wallMs: performance.now() - startedAt, sink }));
