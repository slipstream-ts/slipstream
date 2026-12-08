#!/usr/bin/env node
/**
 * CLI entry point for running `electric-ts` as a standalone Node.js 24+ sync service.
 */

import { accessSync, constants, mkdirSync, realpathSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { startElectricServer } from "./http/server.ts";

function isWritableDir(dir: string): boolean {
  try {
    accessSync(dir, constants.W_OK);
    return true;
  } catch {
    return false;
  }
}

function resolveSqlitePath(): string {
  if (process.env.SQLITE_PATH) {
    return process.env.SQLITE_PATH;
  }
  const storageDir =
    process.env.ELECTRIC_STORAGE_DIR ??
    process.env.RAILWAY_VOLUME_MOUNT_PATH ??
    (isWritableDir("/data") ? "/data" : "./data");
  mkdirSync(storageDir, { recursive: true, mode: 0o700 });
  return path.join(storageDir, "shapes.sqlite");
}

async function main(): Promise<void> {
  if (process.argv.includes("--help") || process.argv.includes("-h")) {
    console.log(
      `Usage: electric-ts\n\nEnvironment:\n  DATABASE_URL             PostgreSQL connection URL (required)\n  ELECTRIC_SECRET          Bearer/query secret (required unless ELECTRIC_INSECURE=true)\n  ELECTRIC_INSECURE=true   Disable secret check for local dev\n  ELECTRIC_STORAGE_DIR     Directory for shapes.sqlite (default: /data or ./data)\n  PORT                     HTTP port (default: 3000)`
    );
    process.exit(0);
  }

  try {
    process.loadEnvFile?.();
  } catch {
    // No .env file present
  }

  const databaseUrl = process.env.DATABASE_URL;
  if (!databaseUrl) {
    console.error(
      "Error: DATABASE_URL environment variable is required (e.g. postgres://postgres:password@localhost:5432/mydb)"
    );
    process.exit(1);
  }

  const insecure =
    process.env.ELECTRIC_INSECURE === "true" ||
    process.env.ELECTRIC_INSECURE === "1";
  const rawSecret = process.env.ELECTRIC_SECRET?.trim() || undefined;
  const secret = insecure ? undefined : rawSecret;
  if (insecure) {
    console.warn(
      JSON.stringify({
        level: "warn",
        msg: "ELECTRIC_INSECURE is enabled; authentication is disabled",
      })
    );
  }
  if (!secret && !insecure) {
    console.error(
      "Error: ELECTRIC_SECRET is required in production (or set ELECTRIC_INSECURE=true for local development)."
    );
    process.exit(1);
  }

  const rawPort = (process.env.ELECTRIC_PORT ?? process.env.PORT ?? "").trim();
  const port = rawPort === "" ? 3000 : Number(rawPort);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    console.error(`Error: Invalid PORT value "${rawPort}" (expected integer 1-65535).`);
    process.exit(1);
  }
  const hostname = process.env.HOST ?? "0.0.0.0";
  const sqlitePath = resolveSqlitePath();

  const streamId = process.env.ELECTRIC_REPLICATION_STREAM_ID ?? "default";
  const slotName =
    process.env.ELECTRIC_REPLICATION_SLOT ?? `electric_ts_slot_${streamId}`;
  const publicationName =
    process.env.ELECTRIC_PUBLICATION_NAME ??
    `electric_ts_publication_${streamId}`;

  const shutdownTimeoutMs = Math.max(
    1_000,
    Number(process.env.ELECTRIC_SHUTDOWN_TIMEOUT_MS ?? "20000") || 20_000
  );
  const configuredDrainMs = process.env.ELECTRIC_DRAIN_TIMEOUT_MS
    ? Number(process.env.ELECTRIC_DRAIN_TIMEOUT_MS)
    : 5_000;
  // Always reserve budget after HTTP drain for replication CopyDone + SQLite WAL checkpoint.
  const drainTimeoutMs = Math.min(
    Number.isFinite(configuredDrainMs) && configuredDrainMs >= 0
      ? configuredDrainMs
      : 5_000,
    Math.max(500, shutdownTimeoutMs - 3_000)
  );
  const preDrainDelayMs = process.env.ELECTRIC_PRE_DRAIN_DELAY_MS
    ? Math.max(0, Number(process.env.ELECTRIC_PRE_DRAIN_DELAY_MS) || 0)
    : undefined;

  const server = await startElectricServer({
    port,
    hostname,
    databaseUrl,
    sqlitePath,
    sqliteLockTimeoutMs: process.env.ELECTRIC_SQLITE_LOCK_TIMEOUT_MS
      ? Number(process.env.ELECTRIC_SQLITE_LOCK_TIMEOUT_MS)
      : undefined,
    drainTimeoutMs,
    preDrainDelayMs,
    secret,
    slotName,
    publicationName,
    createSlotIfMissing: true,
  });

  console.log(
    JSON.stringify({
      level: "info",
      msg: "electric-ts sync service listening",
      url: server.url,
      sqlitePath,
      slotName,
      publicationName,
    })
  );

  // Graceful shutdown on SIGTERM / SIGINT: drain HTTP clients, save and acknowledge the
  // last replicated transaction, release the replication slot, checkpoint SQLite.
  // A second signal, or ELECTRIC_SHUTDOWN_TIMEOUT_MS (default 20s), forces exit.
  let shuttingDown = false;
  const shutdown = async (signal: string) => {
    if (shuttingDown) {
      console.log(
        JSON.stringify({ level: "warn", msg: "forced exit on second signal", signal })
      );
      process.exit(1);
    }
    shuttingDown = true;
    const startedAt = Date.now();
    console.log(
      JSON.stringify({ level: "info", msg: "shutting down electric-ts", signal })
    );
    const forceTimer = setTimeout(() => {
      console.log(
        JSON.stringify({
          level: "error",
          msg: "graceful shutdown timed out, forcing exit",
          timeoutMs: shutdownTimeoutMs,
        })
      );
      process.exit(1);
    }, shutdownTimeoutMs);
    forceTimer.unref();
    try {
      await server.stop();
    } catch (err) {
      console.log(
        JSON.stringify({
          level: "error",
          msg: "error during shutdown",
          error: err instanceof Error ? err.message : String(err),
        })
      );
      process.exit(1);
    }
    console.log(
      JSON.stringify({
        level: "info",
        msg: "electric-ts stopped",
        durationMs: Date.now() - startedAt,
      })
    );
    process.exit(0);
  };

  process.on("SIGINT", () => void shutdown("SIGINT"));
  process.on("SIGTERM", () => void shutdown("SIGTERM"));
}

const runMain = () => {
  main().catch((err) => {
    console.error(
      JSON.stringify({
        level: "error",
        msg: err instanceof Error ? err.message : String(err),
      })
    );
    process.exit(1);
  });
};

const invokedPath = process.argv[1];
if (invokedPath) {
  try {
    if (import.meta.url === pathToFileURL(realpathSync(invokedPath)).href) {
      runMain();
    }
  } catch {
    if (import.meta.url === pathToFileURL(invokedPath).href) {
      runMain();
    }
  }
}
