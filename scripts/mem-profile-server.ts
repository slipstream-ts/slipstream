/**
 * Child process for scripts/mem-profile.ts: runs an electric-ts server and
 * answers memory probes over IPC. Not a production entrypoint.
 */
import { writeHeapSnapshot } from "node:v8";
import { startElectricServer } from "../src/http/server.ts";

const server = await startElectricServer({
  port: 0,
  hostname: "127.0.0.1",
  databaseUrl: process.env.DATABASE_URL!,
  sqlitePath: process.env.SQLITE_PATH!,
  secret: undefined,
  slotName: process.env.SLOT ?? "electric_ts_memprof_slot",
  publicationName: process.env.PUBLICATION ?? "electric_ts_memprof_pub",
  createSlotIfMissing: true,
  ...(process.env.MEMPROF_AUTOCOMPACT ? { autoCompactThreshold: Number(process.env.MEMPROF_AUTOCOMPACT) } : {}),
  ...(process.env.MEMPROF_NO_WORKERS ? { useSnapshotWorkerPool: false } : {}),
});

process.on("message", (msg: { type: string; path?: string }) => {
  if (msg.type === "mem") {
    globalThis.gc?.();
    const m = process.memoryUsage();
    process.send!({ type: "mem", ...m });
  } else if (msg.type === "heap") {
    globalThis.gc?.();
    process.send!({ type: "heap", file: writeHeapSnapshot(msg.path) });
  } else if (msg.type === "stop") {
    void server.stop().then(() => process.exit(0));
  }
});

// MEMPROF_HEAP_AT_MB=N: write one heap snapshot the first time the JS heap passes N MB.
const heapAt = Number(process.env.MEMPROF_HEAP_AT_MB ?? 0);
if (heapAt > 0) {
  const timer = setInterval(() => {
    if (process.memoryUsage().heapUsed > heapAt * 1024 * 1024) {
      clearInterval(timer);
      console.error(`heap snapshot: ${writeHeapSnapshot(process.env.MEMPROF_HEAP_FILE)}`);
    }
  }, 20);
  timer.unref();
}

if (process.env.MEMPROF_EXIT_AFTER_MS) {
  setTimeout(() => process.exit(0), Number(process.env.MEMPROF_EXIT_AFTER_MS)).unref();
}

process.send!({ type: "ready", url: server.url });
