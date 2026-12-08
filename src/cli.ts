#!/usr/bin/env node
/**
 * CLI entry point for running `electric-ts` as a standalone Node.js 24+ sync service.
 */

import {
  accessSync,
  constants,
  existsSync,
  mkdirSync,
  readFileSync,
  realpathSync,
} from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import {
  startElectricServer,
  type ElectricTlsConfig,
} from "./http/server.ts";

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

function readCliFlagValue(argv: readonly string[], flag: string): string | undefined {
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]!;
    if (arg === flag) {
      return argv[i + 1];
    }
    if (arg.startsWith(`${flag}=`)) {
      return arg.slice(flag.length + 1);
    }
  }
  return undefined;
}

export function resolveTlsConfig(options: {
  argv?: readonly string[];
  env?: NodeJS.ProcessEnv;
  cwd?: string;
} = {}): ElectricTlsConfig | undefined {
  const argv = options.argv ?? process.argv.slice(2);
  const env = options.env ?? process.env;
  const cwd = options.cwd ?? process.cwd();

  const certPathArg =
    readCliFlagValue(argv, "--tls-cert") ?? env.ELECTRIC_TLS_CERT?.trim();
  const keyPathArg =
    readCliFlagValue(argv, "--tls-key") ?? env.ELECTRIC_TLS_KEY?.trim();

  if (certPathArg || keyPathArg) {
    if (!certPathArg || !keyPathArg) {
      throw new Error(
        "Both ELECTRIC_TLS_CERT (--tls-cert) and ELECTRIC_TLS_KEY (--tls-key) must be provided together."
      );
    }
    return {
      cert: readFileSync(path.resolve(cwd, certPathArg)),
      key: readFileSync(path.resolve(cwd, keyPathArg)),
    };
  }

  const httpsRequested =
    argv.includes("--https") ||
    env.ELECTRIC_HTTPS === "true" ||
    env.ELECTRIC_HTTPS === "1";

  if (!httpsRequested) {
    return undefined;
  }

  const searchDirs = [".", ".certs", "certs"];
  const mkcertStems = [
    "localhost",
    "localhost+1",
    "localhost+2",
    "localhost+3",
  ];

  for (const dir of searchDirs) {
    for (const stem of mkcertStems) {
      const certCandidate = path.resolve(cwd, dir, `${stem}.pem`);
      const keyCandidate = path.resolve(cwd, dir, `${stem}-key.pem`);
      if (existsSync(certCandidate) && existsSync(keyCandidate)) {
        return {
          cert: readFileSync(certCandidate),
          key: readFileSync(keyCandidate),
        };
      }
    }
  }

  throw new Error(
    "HTTPS requested (--https / ELECTRIC_HTTPS=true), but no TLS certificate was found. " +
      "Run `mkcert -install && mkcert localhost` in your project directory, or set ELECTRIC_TLS_CERT and ELECTRIC_TLS_KEY."
  );
}

async function main(): Promise<void> {
  if (process.argv.includes("--help") || process.argv.includes("-h")) {
    console.log(
      `Usage: electric-ts [--https] [--tls-cert <path> --tls-key <path>]\n\nEnvironment:\n  DATABASE_URL             PostgreSQL connection URL (required)\n  ELECTRIC_SECRET          Bearer/query secret (required unless ELECTRIC_INSECURE=true)\n  ELECTRIC_INSECURE=true   Disable secret check for local dev\n  ELECTRIC_HTTPS=true      Enable HTTPS + HTTP/2 (auto-detects local mkcert certs)\n  ELECTRIC_TLS_CERT        Path to TLS certificate PEM file\n  ELECTRIC_TLS_KEY         Path to TLS private key PEM file\n  ELECTRIC_HTTP2=false     Disable HTTP/2 listener support (enabled by default)\n  ELECTRIC_STORAGE_DIR     Directory for shapes.sqlite (default: /data or ./data)\n  PORT                     HTTP/HTTPS port (default: 3000)`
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
  const http2Enabled =
    process.env.ELECTRIC_HTTP2 !== "false" &&
    process.env.ELECTRIC_HTTP2 !== "0";

  let tls: ElectricTlsConfig | undefined;
  try {
    tls = resolveTlsConfig();
  } catch (err) {
    console.error(
      `Error: ${err instanceof Error ? err.message : String(err)}`
    );
    process.exit(1);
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
    tls,
    http2: http2Enabled,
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
      protocols: http2Enabled
        ? tls
          ? ["h2", "http/1.1"]
          : ["h2c", "http/1.1"]
        : ["http/1.1"],
      sqlitePath,
      slotName,
      publicationName,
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
