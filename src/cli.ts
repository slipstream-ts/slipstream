#!/usr/bin/env node
/**
 * CLI entry point for running `Slipstream` as a standalone Node.js 24+ sync service.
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
import { ensureLiftoffOnly } from "./liftoff.ts";
import type { SlipstreamTlsConfig } from "./http/server.ts";
import {
  StartupSettingError,
  readEnvNumber,
  resolveReplicationNames,
  readShutdownTimeoutMs,
} from "./settings.ts";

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
    process.env.SLIPSTREAM_STORAGE_DIR ??
    process.env.RAILWAY_VOLUME_MOUNT_PATH ??
    (isWritableDir("/data") ? "/data" : "./data");
  mkdirSync(storageDir, { recursive: true, mode: 0o700 });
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

/**
 * Strict boolean env parsing for security switches. A typo such as SLIPSTREAM_HTTPS=ture
 * used to read as "off" and start a plain-HTTP listener, so unknown values stop startup.
 */
export function parseBooleanEnv(name: string, raw: string | undefined): boolean {
  if (raw === undefined) return false;
  const value = raw.trim().toLowerCase();
  if (["true", "1", "yes", "on"].includes(value)) return true;
  if (["", "false", "0", "no", "off"].includes(value)) return false;
  throw new Error(`Invalid ${name} value "${raw}"; use true or false`);
}

export function resolveTlsConfig(options: {
  argv?: readonly string[];
  env?: NodeJS.ProcessEnv;
  cwd?: string;
} = {}): SlipstreamTlsConfig | undefined {
  const argv = options.argv ?? process.argv.slice(2);
  const env = options.env ?? process.env;
  const cwd = options.cwd ?? process.cwd();

  const certPathArg =
    readCliFlagValue(argv, "--tls-cert") ?? env.SLIPSTREAM_TLS_CERT?.trim();
  const keyPathArg =
    readCliFlagValue(argv, "--tls-key") ?? env.SLIPSTREAM_TLS_KEY?.trim();

  if (certPathArg || keyPathArg) {
    if (!certPathArg || !keyPathArg) {
      throw new Error(
        "Both SLIPSTREAM_TLS_CERT (--tls-cert) and SLIPSTREAM_TLS_KEY (--tls-key) must be provided together."
      );
    }
    return {
      cert: readFileSync(path.resolve(cwd, certPathArg)),
      key: readFileSync(path.resolve(cwd, keyPathArg)),
    };
  }

  const httpsRequested =
    argv.includes("--https") || parseBooleanEnv("SLIPSTREAM_HTTPS", env.SLIPSTREAM_HTTPS);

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
    "HTTPS requested (--https / SLIPSTREAM_HTTPS=true), but no TLS certificate was found. " +
      "Run `mkcert -install && mkcert localhost` in your project directory, or set SLIPSTREAM_TLS_CERT and SLIPSTREAM_TLS_KEY."
  );
}

/**
 * Reads `SLIPSTREAM_DASHBOARD`. Unset or blank means "use the default"; any value that is not a
 * recognised on or off word is refused, so a typo can never leave the dashboard silently on.
 */
export function parseDashboardSwitch(raw: string | undefined): boolean | undefined {
  const value = raw?.trim().toLowerCase();
  if (!value) return undefined;
  if (["true", "1", "yes", "on"].includes(value)) return true;
  if (["false", "0", "no", "off"].includes(value)) return false;
  throw new Error(
    `Invalid SLIPSTREAM_DASHBOARD value ${JSON.stringify(raw)} (expected on/off, true/false, yes/no or 1/0).`
  );
}

async function main(): Promise<void> {
  if (process.argv.includes("--help") || process.argv.includes("-h")) {
    console.log(
      `Usage: slipstream-ts [--config <file>] [--https] [--tls-cert <path> --tls-key <path>]\n\nOptions:\n  --config <file>          Path to server configuration file (auto-discovers slipstream.config.ts)\n  --https                  Enable HTTPS + HTTP/2 (auto-detects local mkcert certs)\n  --tls-cert <path>        Path to TLS certificate PEM file\n  --tls-key <path>         Path to TLS private key PEM file\n\nEnvironment:\n  DATABASE_URL             PostgreSQL connection URL (required)\n  SLIPSTREAM_CONFIG          Optional path to server configuration file (or auto-discovers slipstream.config.ts)\n  SLIPSTREAM_CORS_ORIGIN     Allowed CORS origin(s), comma-separated (default: *)\n  SLIPSTREAM_SECRET          Bearer/query secret (required unless a sync policy is configured or SLIPSTREAM_INSECURE=true)\n  SLIPSTREAM_DASHBOARD       on/off (also true/false, yes/no, 1/0): built-in /dashboard status UI (default: on when a secret is set)\n  SLIPSTREAM_DASHBOARD_SECRET  Secret for the dashboard API (default: dashboardPassword or SLIPSTREAM_SECRET; without either the API answers 401)\n  SLIPSTREAM_INSECURE=true   Disable secret check for local dev\n  SLIPSTREAM_HTTPS=true      Enable HTTPS + HTTP/2 (auto-detects local mkcert certs)\n  SLIPSTREAM_TLS_CERT        Path to TLS certificate PEM file\n  SLIPSTREAM_TLS_KEY         Path to TLS private key PEM file\n  SLIPSTREAM_HTTP2=false     Disable HTTP/2 listener support (enabled by default)\n  SLIPSTREAM_STORAGE_DIR     Directory for shapes.sqlite (default: /data or ./data)\n  PORT                     HTTP/HTTPS port (default: 3000)`
    );
    process.exit(0);
  }

  // Everything this process writes (the shape log, its WAL and SHM files, anything added
  // later) holds synced rows, so other local accounts get no access to it, whatever the
  // mode of a storage directory the operator created. Postgres refuses a data directory
  // that others can read for the same reason. The stores also create their files 0600
  // for library users who don't go through this CLI (src/storage/private-file.ts).
  process.umask(0o077);

  try {
    process.loadEnvFile?.();
  } catch {
    // No .env file present
  }

  // Re-executes this process with `--liftoff-only` unless it already has it (issue #71).
  ensureLiftoffOnly();

  // Loaded only after the re-exec above, so that the server's module graph loads once.
  const { discoverConfigFilePath, loadSlipstreamConfigFile } = await import("./http/auth.ts");
  const { startServer } = await import("./http/server.ts");

  const databaseUrl = process.env.DATABASE_URL;
  if (!databaseUrl) {
    console.error(
      "Error: DATABASE_URL environment variable is required (e.g. postgres://postgres:password@localhost:5432/mydb)"
    );
    process.exit(1);
  }

  const rawConfigEnv = process.env.SLIPSTREAM_CONFIG?.trim();
  const configDisabled =
    rawConfigEnv === "false" || rawConfigEnv === "0" || rawConfigEnv === "none";
  const explicitConfigArg = readCliFlagValue(process.argv.slice(2), "--config");
  const configFilePath = configDisabled && !explicitConfigArg
    ? null
    : discoverConfigFilePath(explicitConfigArg ?? rawConfigEnv);
  const loadedAuth = configFilePath
    ? await loadSlipstreamConfigFile(configFilePath)
    : undefined;

  const insecure =
    process.env.SLIPSTREAM_INSECURE === "true" ||
    process.env.SLIPSTREAM_INSECURE === "1";
  const rawSecret = process.env.SLIPSTREAM_SECRET?.trim() || undefined;
  const secret = insecure ? undefined : rawSecret;
  if (insecure) {
    console.warn(
      JSON.stringify({
        level: "warn",
        msg: "SLIPSTREAM_INSECURE is enabled; authentication is disabled",
      })
    );
  }
  if (!secret && !insecure && !loadedAuth?.shape && !loadedAuth?.query) {
    console.error(
      "Error: Define a sync policy in `slipstream.config.ts` (`SLIPSTREAM_CONFIG`), set `SLIPSTREAM_SECRET`, or set `SLIPSTREAM_INSECURE=true` for local development."
    );
    process.exit(1);
  }

  const rawPort = (process.env.SLIPSTREAM_PORT ?? process.env.PORT ?? "").trim();
  const port = rawPort === "" ? 3000 : Number(rawPort);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    console.error(`Error: Invalid PORT value "${rawPort}" (expected integer 1-65535).`);
    process.exit(1);
  }
  const hostname = process.env.HOST ?? "0.0.0.0";
  const sqlitePath = resolveSqlitePath();
  const http2Enabled =
    process.env.SLIPSTREAM_HTTP2 !== "false" &&
    process.env.SLIPSTREAM_HTTP2 !== "0";

  let tls: SlipstreamTlsConfig | undefined;
  try {
    tls = resolveTlsConfig();
  } catch (err) {
    console.error(
      `Error: ${err instanceof Error ? err.message : String(err)}`
    );
    process.exit(1);
  }

  const { slotName, publicationName } = resolveReplicationNames();
  const shutdownTimeoutMs = readShutdownTimeoutMs();
  const preDrainDelayMs = readEnvNumber("SLIPSTREAM_PRE_DRAIN_DELAY_MS");
  const sqliteLockTimeoutMs = readEnvNumber("SLIPSTREAM_SQLITE_LOCK_TIMEOUT_MS");
  const publicationLockTimeoutMs = readEnvNumber("SLIPSTREAM_PUBLICATION_LOCK_TIMEOUT_MS");
  // Always reserve budget after HTTP drain for replication CopyDone + SQLite WAL checkpoint.
  const drainTimeoutMs = Math.min(
    readEnvNumber("SLIPSTREAM_DRAIN_TIMEOUT_MS") ?? 5_000,
    Math.max(500, shutdownTimeoutMs - 3_000)
  );

  let dashboardSwitch: boolean | undefined;
  try {
    dashboardSwitch = parseDashboardSwitch(process.env.SLIPSTREAM_DASHBOARD);
  } catch (err) {
    console.error(`Error: ${err instanceof Error ? err.message : String(err)}`);
    process.exit(1);
  }
  const dashboardSecret = process.env.SLIPSTREAM_DASHBOARD_SECRET?.trim() || loadedAuth?.dashboardPassword;
  // On by default when there is a secret to guard its API with.
  const dashboardEnabled =
    dashboardSwitch !== undefined ? dashboardSwitch : Boolean(secret || dashboardSecret);
  const dashboard = dashboardEnabled
    ? {
        ...(dashboardSecret ? { secret: dashboardSecret } : {}),
        // SLIPSTREAM_INSECURE already opens every endpoint; the dashboard follows it.
        ...(insecure ? { allowUnauthenticated: true } : {}),
      }
    : false;
  if (dashboardEnabled && !insecure && !secret && !dashboardSecret) {
    console.warn(
      JSON.stringify({
        level: "warn",
        msg: "SLIPSTREAM_DASHBOARD is on but no secret is set, so the dashboard API answers 401 to every request. Set SLIPSTREAM_DASHBOARD_SECRET to use it with a policy file.",
      })
    );
  }

  const server = await startServer({
    port,
    hostname,
    tls,
    http2: http2Enabled,
    databaseUrl,
    sqlitePath,
    sqliteLockTimeoutMs,
    publicationLockTimeoutMs,
    drainTimeoutMs,
    preDrainDelayMs,
    secret,
    dashboard,
    auth: loadedAuth,
    allowUnauthenticatedSync: insecure,
    corsOrigin: process.env.SLIPSTREAM_CORS_ORIGIN,
    slotName,
    publicationName,
    createSlotIfMissing: true,
  });

  console.log(
    JSON.stringify({
      level: "info",
      msg: "Slipstream sync service listening",
      url: server.url,
      ...(dashboardEnabled ? { dashboard: `${server.url}/dashboard` } : {}),
      protocols: http2Enabled
        ? tls
          ? ["h2", "http/1.1"]
          : ["h2c", "http/1.1"]
        : ["http/1.1"],
      sqlitePath,
      slotName,
      publicationName,
      ...(configFilePath ? { configFile: configFilePath } : {}),
    })
  );

  // Graceful shutdown on SIGTERM / SIGINT: drain HTTP clients, save and acknowledge the
  // last replicated transaction, release the replication slot, checkpoint SQLite.
  // A second signal, or SLIPSTREAM_SHUTDOWN_TIMEOUT_MS (default 20s), forces exit.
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
      JSON.stringify({ level: "info", msg: "shutting down Slipstream", signal })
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
        msg: "Slipstream stopped",
        durationMs: Date.now() - startedAt,
      })
    );
    process.exit(0);
  };

  process.on("SIGINT", () => void shutdown("SIGINT"));
  process.on("SIGTERM", () => void shutdown("SIGTERM"));
}

const runMain = () => {
  // A log collector can disconnect while the server is running. Only the CLI
  // owns these streams. Embedded servers leave the application's handlers alone.
  const onLogError = (error: NodeJS.ErrnoException) => {
    if (error.code !== "EPIPE") throw error;
  };
  process.stdout.on("error", onLogError);
  process.stderr.on("error", onLogError);

  main().catch((err) => {
    if (err instanceof StartupSettingError) {
      console.error(`Error: ${err.message}`);
      process.exit(1);
    }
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
