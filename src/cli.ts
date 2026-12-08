#!/usr/bin/env node
/**
 * CLI entry point for running `electric-ts` as a standalone Node.js 24+ sync service.
 */

import { accessSync, constants, mkdirSync, realpathSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import {
  discoverAuthFilePath,
  loadElectricAuthFile,
} from "./http/auth.ts";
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

function parseAuthCliArg(argv: string[]): string | undefined {
  for (let i = 2; i < argv.length; i++) {
    const arg = argv[i]!;
    if (arg === "--auth" && i + 1 < argv.length) {
      return argv[i + 1]!;
    }
    if (arg.startsWith("--auth=")) {
      return arg.slice("--auth=".length);
    }
  }
  return undefined;
}

async function main(): Promise<void> {
  if (process.argv.includes("--help") || process.argv.includes("-h")) {
    console.log(
      `Usage: electric-ts [--auth <file>]\n\nOptions:\n  --auth <file>            Path to auth/scoping module (auto-discovers electric.auth.ts)\n\nEnvironment:\n  DATABASE_URL             PostgreSQL connection URL (required)\n  ELECTRIC_AUTH            Optional path to auth module (or auto-discovers electric.auth.ts)\n  ELECTRIC_CORS_ORIGIN     Allowed CORS origin(s), comma-separated (default: *)\n  ELECTRIC_SECRET          Bearer/query secret (required unless ELECTRIC_AUTH or ELECTRIC_INSECURE=true)\n  ELECTRIC_INSECURE=true   Disable secret check for local dev\n  ELECTRIC_STORAGE_DIR     Directory for shapes.sqlite (default: /data or ./data)\n  PORT                     HTTP port (default: 3000)`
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

  const rawAuthEnv = process.env.ELECTRIC_AUTH?.trim();
  const authDisabled =
    rawAuthEnv === "false" || rawAuthEnv === "0" || rawAuthEnv === "none";
  const explicitAuthArg =
    parseAuthCliArg(process.argv) ?? (authDisabled ? undefined : rawAuthEnv);
  const authFilePath = authDisabled
    ? null
    : discoverAuthFilePath(explicitAuthArg);
  const loadedAuth = authFilePath
    ? await loadElectricAuthFile(authFilePath)
    : undefined;

  const insecure =
    process.env.ELECTRIC_INSECURE === "true" ||
    process.env.ELECTRIC_INSECURE === "1";
  const secret = insecure ? undefined : process.env.ELECTRIC_SECRET;
  if (!secret && !insecure && !loadedAuth?.shape) {
    console.error(
      "Error: Provide an `electric.auth.ts` file (`ELECTRIC_AUTH`), set `ELECTRIC_SECRET`, or set `ELECTRIC_INSECURE=true` for local development."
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
    auth: loadedAuth,
    corsOrigin: process.env.ELECTRIC_CORS_ORIGIN,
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
      ...(authFilePath ? { authFile: authFilePath } : {}),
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
