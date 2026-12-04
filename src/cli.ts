#!/usr/bin/env node
/**
 * CLI entry point for running `electric-ts` as a standalone Node.js sync service.
 *
 * Compatible with standard ElectricSQL environment variables:
 * - `DATABASE_URL` (required)
 * - `ELECTRIC_PORT` or `PORT` (default: `3000`)
 * - `ELECTRIC_STORAGE_DIR` or `SQLITE_PATH` (default: `./electric-shapes.sqlite`)
 * - `ELECTRIC_SECRET` (optional bearer/query secret unless `ELECTRIC_INSECURE=true`)
 * - `ELECTRIC_REPLICATION_STREAM_ID` (default: `default`)
 * - `ELECTRIC_REPLICATION_SLOT` (default: `electric_ts_slot_<stream_id>`)
 * - `ELECTRIC_PUBLICATION_NAME` (default: `electric_ts_publication_<stream_id>`)
 */

import path from "node:path";
import { mkdirSync } from "node:fs";
import { startElectricServer } from "./http/server.ts";

async function main(): Promise<void> {
  const databaseUrl = process.env.DATABASE_URL;
  if (!databaseUrl) {
    console.error(
      "Error: DATABASE_URL environment variable is required (e.g. postgres://postgres:password@localhost:5432/mydb)"
    );
    process.exit(1);
  }

  const port = Number(process.env.ELECTRIC_PORT ?? process.env.PORT ?? "3000");
  const hostname = process.env.HOST ?? "0.0.0.0";
  const insecure =
    process.env.ELECTRIC_INSECURE === "true" ||
    process.env.ELECTRIC_INSECURE === "1";
  const secret = insecure ? undefined : process.env.ELECTRIC_SECRET;

  let sqlitePath = process.env.SQLITE_PATH;
  if (!sqlitePath) {
    if (process.env.ELECTRIC_STORAGE_DIR) {
      mkdirSync(process.env.ELECTRIC_STORAGE_DIR, { recursive: true });
      sqlitePath = path.join(
        process.env.ELECTRIC_STORAGE_DIR,
        "shapes.sqlite"
      );
    } else {
      sqlitePath = ":memory:";
    }
  }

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

  const shutdown = async () => {
    console.log(JSON.stringify({ level: "info", msg: "shutting down electric-ts" }));
    await server.stop();
    process.exit(0);
  };

  process.on("SIGINT", () => void shutdown());
  process.on("SIGTERM", () => void shutdown());
}

if (import.meta.url === `file://${process.argv[1]}`) {
  void main();
}
