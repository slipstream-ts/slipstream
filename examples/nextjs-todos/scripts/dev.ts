#!/usr/bin/env node
/**
 * One-command local dev runner (`npm run dev`):
 * 1. Boots database (real `DATABASE_URL` / local Postgres `:5432`, or embedded SQLite-backed Postgres wire server)
 * 2. Seeds `public.todos` with sample tasks
 * 3. Starts `slipstream-ts` sync server on `http://127.0.0.1:3001`
 * 4. Launches `next dev` on `http://localhost:3000`
 */

import { spawn } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { findAvailablePort, startLocalSyncStack } from "./sync-stack.ts";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const EXAMPLE_ROOT = path.resolve(__dirname, "..");

async function main() {
  const stack = await startLocalSyncStack();
  const nextPort = process.env.PORT
    ? Number(process.env.PORT)
    : await findAvailablePort(3000, stack.slipstream.port);

  console.log("");
  console.log("  ⚡ slipstream-ts + Next.js + shadcn/ui Todos");
  console.log(
    `  ├─ Database : ${stack.databaseUrl} (${
      stack.mode === "postgres"
        ? "live PostgreSQL logical replication"
        : "embedded zero-setup SQLite + PG wire"
    })`
  );
  console.log(`  ├─ Sync API : ${stack.slipstreamUrl}/v1/shape?table=todos`);
  console.log(`  └─ Web App  : http://localhost:${nextPort}`);
  console.log("");

  if (process.argv.includes("--slipstream-only")) {
    const shutdown = async () => {
      await stack.stop();
      process.exit(0);
    };
    process.on("SIGINT", () => void shutdown());
    process.on("SIGTERM", () => void shutdown());
    return;
  }

  const nextBin = path.join(
    EXAMPLE_ROOT,
    "node_modules",
    ".bin",
    process.platform === "win32" ? "next.cmd" : "next"
  );

  const child = spawn(nextBin, ["dev", "--port", String(nextPort)], {
    cwd: EXAMPLE_ROOT,
    stdio: "inherit",
    env: {
      ...process.env,
      DATABASE_URL: stack.databaseUrl,
      SLIPSTREAM_URL: stack.slipstreamUrl,
      NEXT_PUBLIC_SLIPSTREAM_URL: stack.slipstreamUrl,
    },
  });

  let shuttingDown = false;
  const shutdown = async (code = 0) => {
    if (shuttingDown) return;
    shuttingDown = true;
    if (!child.killed) {
      child.kill("SIGINT");
    }
    await stack.stop();
    process.exit(code);
  };

  child.on("exit", (code) => {
    void shutdown(code ?? 0);
  });
  process.on("SIGINT", () => void shutdown(0));
  process.on("SIGTERM", () => void shutdown(0));
}

void main();
