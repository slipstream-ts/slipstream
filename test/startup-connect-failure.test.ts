/**
 * The CLI must not exit when its first Postgres connection fails.
 *
 * Found by the cloud smoke test (issue #4): with a role lacking REPLICATION (or a wrong
 * password, or Postgres not reachable yet) the replication retry loop only slept on
 * unref'd timers before the HTTP server was listening, so Node ran out of work and the
 * process exited with code 0. Restart policies treat that as a clean stop.
 *
 * (Postgres being unreachable altogether fails earlier, with exit code 1, which is fine.)
 */

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { replicationErrorHint } from "../src/http/server.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const CLI = path.join(path.dirname(fileURLToPath(import.meta.url)), "../src/cli.ts");
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.once("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const port = (srv.address() as net.AddressInfo).port;
      srv.close(() => resolve(port));
    });
  });
}

const pgAvailable = await probeLivePostgres();

describe("startup when replication is refused", () => {
  it("keeps running, retries, and serves a 503 health check", { skip: !pgAvailable, timeout: 60_000 }, async () => {
    const tag = Date.now().toString(36);
    const role = `ets_norepl_${tag}`;
    const publication = `ets_norepl_pub_${tag}`;
    const admin = PostgresWireClient.fromUrl(LIVE_PG_URL);
    await admin.connect();
    const dbName = (await admin.query("SELECT current_database() AS d"))[0]!.rows[0]!.d as string;
    // A provider-style role: can log in and create a publication, but has no REPLICATION.
    await admin.query(`CREATE ROLE ${role} LOGIN PASSWORD 'password' NOREPLICATION`);
    await admin.query(`GRANT CREATE ON DATABASE "${dbName}" TO ${role}`);
    const url = new URL(LIVE_PG_URL);
    url.username = role;
    url.password = "password";
    const dir = mkdtempSync(path.join(tmpdir(), "ets-startup-fail-"));
    const httpPort = await freePort();
    const logs: string[] = [];
    // The test polls plain http://, so never inherit HTTPS settings from the runner.
    const inherited = { ...process.env };
    delete inherited.SLIPSTREAM_TLS_CERT;
    delete inherited.SLIPSTREAM_TLS_KEY;
    const proc = spawn(process.execPath, [CLI], {
      env: {
        ...inherited,
        SLIPSTREAM_HTTPS: "false",
        DATABASE_URL: url.toString(),
        SLIPSTREAM_PUBLICATION_NAME: publication,
        SLIPSTREAM_REPLICATION_SLOT: `ets_norepl_slot_${tag}`,
        SLIPSTREAM_INSECURE: "true",
        HOST: "127.0.0.1",
        PORT: String(httpPort),
        SLIPSTREAM_PORT: String(httpPort),
        SLIPSTREAM_STORAGE_DIR: dir,
        SQLITE_PATH: path.join(dir, "shapes.sqlite"),
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    proc.stdout!.on("data", (d) => logs.push(String(d)));
    proc.stderr!.on("data", (d) => logs.push(String(d)));
    const exited = new Promise<number | null>((r) => proc.once("exit", (code) => r(code)));
    try {
      // Before the fix the process was gone within a second.
      const early = await Promise.race([exited.then(() => "exited"), sleep(2_000).then(() => "running")]);
      assert.equal(early, "running", `CLI exited early:\n${logs.join("")}`);

      // After the initial connect timeout (5 s) it listens and reports not ready.
      let status = 0;
      let body = "";
      for (let i = 0; i < 100 && status === 0; i++) {
        try {
          const res = await fetch(`http://127.0.0.1:${httpPort}/v1/health`);
          status = res.status;
          body = await res.text();
        } catch {
          await sleep(100);
        }
      }
      assert.equal(status, 503, body);
      assert.match(logs.join(""), /REPLICATION attribute/);
      assert.equal(proc.exitCode, null);
    } finally {
      proc.kill("SIGTERM");
      const code = await exited;
      rmSync(dir, { recursive: true, force: true });
      await admin.query(`DROP PUBLICATION IF EXISTS ${publication}`).catch(() => {});
      await admin.query(`REVOKE CREATE ON DATABASE "${dbName}" FROM ${role}`).catch(() => {});
      await admin.query(`DROP ROLE IF EXISTS ${role}`).catch(() => {});
      await admin.close();
      assert.equal(code, 0);
    }
  });

  it("startServer({ listenHttp: false }) returns instead of exiting early", { skip: !pgAvailable, timeout: 60_000 }, async () => {
    // The embedded path waited on an unref'd timer, so with replication refused the
    // process ran out of work and exited (code 13, top-level await never settled).
    const tag = Date.now().toString(36);
    const role = `ets_norepl_embed_${tag}`;
    const admin = PostgresWireClient.fromUrl(LIVE_PG_URL);
    await admin.connect();
    const dbName = (await admin.query("SELECT current_database() AS d"))[0]!.rows[0]!.d as string;
    await admin.query(`CREATE ROLE ${role} LOGIN PASSWORD 'password' NOREPLICATION`);
    await admin.query(`GRANT CREATE ON DATABASE "${dbName}" TO ${role}`);
    const url = new URL(LIVE_PG_URL);
    url.username = role;
    url.password = "password";
    const dir = mkdtempSync(path.join(tmpdir(), "ets-embed-fail-"));
    const script = `
      const { startServer } = await import(process.argv[process.argv.length - 1]);
      const server = await startServer({
        databaseUrl: process.env.DATABASE_URL,
        sqlitePath: process.env.SQLITE_PATH,
        listenHttp: false,
        initialConnectTimeoutMs: 1000,
      });
      console.log("STARTED");
      await server.stop();
    `;
    const serverModule = path.join(path.dirname(CLI), "http/server.ts");
    const logs: string[] = [];
    const proc = spawn(process.execPath, ["--input-type=module", "-e", script, serverModule], {
      env: {
        ...process.env,
        DATABASE_URL: url.toString(),
        SLIPSTREAM_PUBLICATION_NAME: `ets_embed_pub_${tag}`,
        SLIPSTREAM_REPLICATION_SLOT: `ets_embed_slot_${tag}`,
        SQLITE_PATH: path.join(dir, "shapes.sqlite"),
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    proc.stdout!.on("data", (d) => logs.push(String(d)));
    proc.stderr!.on("data", (d) => logs.push(String(d)));
    const code = await new Promise<number | null>((r) => proc.once("exit", (c) => r(c)));
    try {
      assert.match(logs.join(""), /STARTED/, `exited with ${code} before startServer returned:\n${logs.join("")}`);
    } finally {
      rmSync(dir, { recursive: true, force: true });
      await admin.query(`DROP PUBLICATION IF EXISTS ets_embed_pub_${tag}`).catch(() => {});
      await admin.query(`REVOKE CREATE ON DATABASE "${dbName}" FROM ${role}`).catch(() => {});
      await admin.query(`DROP ROLE IF EXISTS ${role}`).catch(() => {});
      await admin.close();
    }
  });

  it("explains permission and configuration errors that retrying won't fix", () => {
    assert.match(
      replicationErrorHint(new Error("Postgres connection error (42501): permission denied to start WAL sender")) ?? "",
      /REPLICATION attribute/
    );
    assert.match(
      replicationErrorHint(new Error("Postgres connection error (28P01): password authentication failed for user \"x\"")) ?? "",
      /credentials/
    );
    assert.match(
      replicationErrorHint(new Error("Postgres query error (55000): logical decoding requires wal_level >= logical")) ?? "",
      /wal_level = logical/
    );
    assert.match(
      replicationErrorHint(new Error("Hostname/IP does not match certificate's altnames")) ?? "",
      /sslrootcert/
    );
    assert.match(
      replicationErrorHint(new Error("PostgreSQL connection failed: unable to get local issuer certificate")) ?? "",
      /sslrootcert/
    );
    assert.equal(replicationErrorHint(new Error("connect ECONNREFUSED 127.0.0.1:5432")), undefined);
  });
});
