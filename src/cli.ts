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
  mkdirSync(storageDir, { recursive: true });
  return path.join(storageDir, "shapes.sqlite");
}

async function main(): Promise<void> {
  if (process.argv.includes("--help") || process.argv.includes("-h")) {
    console.log(
      `Usage: electric-ts\n\nEnvironment:\n  DATABASE_URL             PostgreSQL connection URL (required)\n  ELECTRIC_SECRET          Bearer/query secret (required unless ELECTRIC_INSECURE=true)\n  ELECTRIC_INSECURE=true   Disable secret check for local dev\n  ELECTRIC_DASHBOARD       Built-in /dashboard (default: on when ELECTRIC_SECRET is set)\n  ELECTRIC_STORAGE_DIR     Directory for shapes.sqlite (default: /data or ./data)\n  PORT                     HTTP port (default: 3000)`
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
  const secret = insecure ? undefined : process.env.ELECTRIC_SECRET;
  if (!secret && !insecure) {
    console.error(
      "Error: ELECTRIC_SECRET is required in production (or set ELECTRIC_INSECURE=true for local development)."
    );
    process.exit(1);
  }

  const port = Number(process.env.ELECTRIC_PORT ?? process.env.PORT ?? "3000");
  const hostname = process.env.HOST ?? "0.0.0.0";
  const sqlitePath = resolveSqlitePath();

  const streamId = process.env.ELECTRIC_REPLICATION_STREAM_ID ?? "default";
  const slotName =
    process.env.ELECTRIC_REPLICATION_SLOT ?? `electric_ts_slot_${streamId}`;
  const publicationName =
    process.env.ELECTRIC_PUBLICATION_NAME ??
    `electric_ts_publication_${streamId}`;

  const server = await startElectricServer({
    port,
    hostname,
    databaseUrl,
    sqlitePath,
    secret,
    slotName,
    publicationName,
    createSlotIfMissing: true,
    dashboard: parseDashboardEnv(process.env.ELECTRIC_DASHBOARD),
  });

  console.log(
    JSON.stringify({
      level: "info",
      msg: "electric-ts sync service listening",
      url: server.url,
      sqlitePath,
      slotName,
      publicationName,
      dashboard: server.dashboard ? `${server.url}${server.dashboard.basePath}` : "disabled",
    })
  );

  let shuttingDown = false;
  const shutdown = async () => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(
      JSON.stringify({ level: "info", msg: "shutting down electric-ts" })
    );
    await server.stop();
    process.exit(0);
  };

  process.on("SIGINT", () => void shutdown());
  process.on("SIGTERM", () => void shutdown());
}

function parseDashboardEnv(value: string | undefined): boolean | undefined {
  if (value === undefined || value === "") return undefined;
  return value === "true" || value === "1";
}

const invokedPath = process.argv[1];
if (invokedPath) {
  try {
    if (import.meta.url === pathToFileURL(realpathSync(invokedPath)).href) {
      void main();
    }
  } catch {
    if (import.meta.url === pathToFileURL(invokedPath).href) {
      void main();
    }
  }
}
