#!/usr/bin/env node
/**
 * Prepares a local PostgreSQL server (and optionally the upstream client suite)
 * for the `electric-ts` tests. Safe to run more than once.
 *
 *   npm run test:setup                  # database + test role
 *   npm run test:setup -- --upstream    # also fetch the upstream client suite
 *
 * Uses `DATABASE_URL` (default `postgresql://postgres:password@127.0.0.1:5432/electric`).
 * The user in that URL must be able to create databases and roles.
 */

import { spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { DEFAULT_TEST_DATABASE_URL } from "../test/live-pg.ts";
import {
  UPSTREAM_CLIENT_DIR,
  UPSTREAM_CLIENT_TAG,
  UPSTREAM_REPO_DIR,
  UPSTREAM_REPO_URL,
} from "./upstream-config.ts";

const TEST_ROLE = "unprivileged";
const TEST_ROLE_PASSWORD = "password";

function quoteIdent(name: string): string {
  return `"${name.replace(/"/g, '""')}"`;
}

function quoteLiteral(value: string): string {
  return `'${value.replace(/'/g, "''")}'`;
}

function fail(message: string): never {
  console.error(`\n✖ ${message}\n`);
  process.exit(1);
}

async function withClient<T>(
  url: string,
  fn: (client: PostgresWireClient) => Promise<T>
): Promise<T> {
  const client = PostgresWireClient.fromUrl(url, false);
  try {
    await client.connect();
  } catch (err) {
    const where = new URL(url);
    fail(
      `Could not connect to PostgreSQL at ${where.hostname}:${where.port || 5432} ` +
        `as "${decodeURIComponent(where.username || "postgres")}": ${(err as Error).message}\n` +
        `  Start Postgres with wal_level=logical, or set DATABASE_URL to a server you can reach.`
    );
  }
  try {
    return await fn(client);
  } finally {
    await client.close().catch(() => {});
  }
}

async function setupDatabase(databaseUrl: string): Promise<void> {
  const target = new URL(databaseUrl);
  const dbName = decodeURIComponent(target.pathname.replace(/^\//, "")) || "postgres";
  const maintenance = new URL(databaseUrl);
  maintenance.pathname = "/postgres";

  await withClient(maintenance.toString(), async (client) => {
    const walLevel = (await client.query("SHOW wal_level"))[0]?.rows[0]?.wal_level;
    if (walLevel === "logical") {
      console.log("✔ wal_level is logical");
    } else {
      console.warn(
        `⚠ wal_level is "${walLevel}", but logical replication needs "logical".\n` +
          `  Run: ALTER SYSTEM SET wal_level = logical;  then restart PostgreSQL.`
      );
    }

    const dbExists = await client.query(
      `SELECT 1 FROM pg_database WHERE datname = ${quoteLiteral(dbName)}`
    );
    if (dbExists[0]?.rows.length) {
      console.log(`✔ database "${dbName}" exists`);
    } else {
      await client.query(`CREATE DATABASE ${quoteIdent(dbName)}`);
      console.log(`✔ created database "${dbName}"`);
    }

    const roleExists = await client.query(
      `SELECT 1 FROM pg_roles WHERE rolname = ${quoteLiteral(TEST_ROLE)}`
    );
    if (roleExists[0]?.rows.length) {
      await client.query(
        `ALTER ROLE ${quoteIdent(TEST_ROLE)} LOGIN PASSWORD ${quoteLiteral(TEST_ROLE_PASSWORD)}`
      );
      console.log(`✔ role "${TEST_ROLE}" exists`);
    } else {
      await client.query(
        `CREATE ROLE ${quoteIdent(TEST_ROLE)} LOGIN PASSWORD ${quoteLiteral(TEST_ROLE_PASSWORD)}`
      );
      console.log(`✔ created role "${TEST_ROLE}" (used to test permission errors)`);
    }
  });

  if (dbName !== "electric") {
    console.warn(
      `⚠ The upstream client suite connects to a database named "electric", ` +
        `but DATABASE_URL uses "${dbName}". Use "electric" to run npm run test:upstream.`
    );
  }
}

function run(cmd: string, args: string[], cwd?: string): void {
  console.log(`$ ${cmd} ${args.join(" ")}`);
  const res = spawnSync(cmd, args, { cwd, stdio: "inherit" });
  if (res.error) fail(`Could not run ${cmd}: ${res.error.message}`);
  if (res.status !== 0) fail(`${cmd} exited with code ${res.status}`);
}

function setupUpstream(): void {
  if (fs.existsSync(path.join(UPSTREAM_CLIENT_DIR, "package.json"))) {
    console.log(`✔ upstream checkout found at ${UPSTREAM_REPO_DIR}`);
  } else {
    run("git", [
      "-c",
      "advice.detachedHead=false",
      "clone",
      "--depth",
      "1",
      "--branch",
      UPSTREAM_CLIENT_TAG,
      UPSTREAM_REPO_URL,
      UPSTREAM_REPO_DIR,
    ]);
  }

  if (fs.existsSync(path.join(UPSTREAM_CLIENT_DIR, "node_modules", "vitest"))) {
    console.log("✔ upstream dependencies installed");
    return;
  }
  // The upstream monorepo pins pnpm through `packageManager`; corepack ships with Node.
  const env = { ...process.env, COREPACK_ENABLE_DOWNLOAD_PROMPT: "0" };
  console.log("$ corepack pnpm install --filter @electric-sql/client... --ignore-scripts");
  const res = spawnSync(
    "corepack",
    ["pnpm", "install", "--filter", "@electric-sql/client...", "--ignore-scripts"],
    { cwd: UPSTREAM_REPO_DIR, stdio: "inherit", env }
  );
  if (res.error || res.status !== 0) {
    fail(
      "Installing upstream dependencies failed. Install pnpm (or enable corepack) and run:\n" +
        `  cd ${UPSTREAM_REPO_DIR} && pnpm install --filter @electric-sql/client... --ignore-scripts`
    );
  }
}

async function main(): Promise<void> {
  const databaseUrl = process.env.DATABASE_URL ?? DEFAULT_TEST_DATABASE_URL;
  await setupDatabase(databaseUrl);
  if (process.argv.includes("--upstream")) setupUpstream();
  console.log("\nTest environment ready. Run: npm test");
}

void main();
