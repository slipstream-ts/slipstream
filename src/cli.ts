#!/usr/bin/env node
/**
 * CLI entry point for running `electric-ts` as a standalone sync service.
 *
 * Node.js 24+ is the default runtime (`npm start`). Bun 1.4+ is opt-in (`npm run start:bun`)
 * and runs this same file and the same server code.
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
import { detectRuntime } from "./runtime.ts";
import { pathToFileURL } from "node:url";
import {
  discoverAuthFilePath,
  loadElectricAuthFile,
} from "./http/auth.ts";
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
  mkdirSync(storageDir, { recursive: true, mode: 0o700 });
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
      `Usage: electric-ts [--auth <file>] [--https] [--tls-cert <path> --tls-key <path>]\n\nOptions:\n  --auth <file>            Path to auth/scoping module (auto-discovers electric.auth.ts)\n  --https                  Enable HTTPS + HTTP/2 (auto-detects local mkcert certs)\n  --tls-cert <path>        Path to TLS certificate PEM file\n  --tls-key <path>         Path to TLS private key PEM file\n\nEnvironment:\n  DATABASE_URL             PostgreSQL connection URL (required)\n  ELECTRIC_AUTH            Optional path to auth module (or auto-discovers electric.auth.ts)\n  ELECTRIC_CORS_ORIGIN     Allowed CORS origin(s), comma-separated (default: *)\n  ELECTRIC_SECRET          Bearer/query secret (required unless the auth module has a shape hook, or ELECTRIC_INSECURE=true)\n  ELECTRIC_INSECURE=true   Disable secret check for local dev\n  ELECTRIC_HTTPS=true      Enable HTTPS + HTTP/2 (auto-detects local mkcert certs)\n  ELECTRIC_TLS_CERT        Path to TLS certificate PEM file\n  ELECTRIC_TLS_KEY         Path to TLS private key PEM file\n  ELECTRIC_HTTP2=false     Disable HTTP/2 listener support (enabled by default)\n  ELECTRIC_DASHBOARD       Built-in /dashboard (default: on when ELECTRIC_SECRET is set)\n  ELECTRIC_STORAGE_DIR     Directory for shapes.sqlite (default: /data or ./data)\n  PORT                     HTTP/HTTPS port (default: 3000)`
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
  // Only a `shape` hook authorizes /v1/shape. An auth file with just `onRequest`
  // or `onDelete` (a custom route, or a misspelled `shape` key next to one of them)
  // must not waive the secret, or every shape is served to anyone.
  if (!secret && !insecure && !loadedAuth?.shape) {
    console.error(
      loadedAuth
        ? `Error: ${authFilePath} has no \`shape\` hook, so nothing would authorize /v1/shape. Add one, set \`ELECTRIC_SECRET\`, or set \`ELECTRIC_INSECURE=true\` for local development.`
        : "Error: Provide an `electric.auth.ts` file (`ELECTRIC_AUTH`), set `ELECTRIC_SECRET`, or set `ELECTRIC_INSECURE=true` for local development."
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
    sqliteLockTimeoutMs: process.env.ELECTRIC_SQLITE_LOCK_TIMEOUT_MS
      ? Number(process.env.ELECTRIC_SQLITE_LOCK_TIMEOUT_MS)
      : undefined,
    secret,
    auth: loadedAuth,
    corsOrigin: process.env.ELECTRIC_CORS_ORIGIN,
    slotName,
    publicationName,
    createSlotIfMissing: true,
    dashboard: parseDashboardEnv(process.env.ELECTRIC_DASHBOARD),
  });

  const runtime = detectRuntime();
  console.log(
    JSON.stringify({
      level: "info",
      msg: "electric-ts sync service listening",
      runtime: runtime.name,
      runtimeVersion: runtime.version,
      url: server.url,
      protocols: http2Enabled
        ? tls
          ? ["h2", "http/1.1"]
          : ["h2c", "http/1.1"]
        : ["http/1.1"],
      sqlitePath,
      slotName,
      publicationName,
      ...(authFilePath ? { authFile: authFilePath } : {}),
      dashboard: server.dashboard ? `${server.url}${server.dashboard.basePath}` : "disabled",
    })
  );

  // Graceful shutdown on SIGTERM / SIGINT: drain HTTP clients, save and acknowledge the
  // last replicated transaction, release the replication slot, checkpoint SQLite.
  // A second signal, or ELECTRIC_SHUTDOWN_TIMEOUT_MS (default 20s), forces exit.
  const shutdownTimeoutMs = Number(
    process.env.ELECTRIC_SHUTDOWN_TIMEOUT_MS ?? "20000"
  );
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

function parseDashboardEnv(value: string | undefined): boolean | undefined {
  if (value === undefined || value === "") return undefined;
  return value === "true" || value === "1";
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
