/**
 * Starts throwaway Postgres servers for the test runner, one per worker, so that test files
 * running at the same time cannot see each other's replication slots, WAL or settings.
 *
 * Uses the Postgres programs installed on this machine, or Docker when
 * `SLIPSTREAM_TEST_PG_IMAGE` names an image (CI sets `postgres:17`). Data lives in memory where
 * there is room, and is deleted when the run ends.
 */

import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { PostgresWireClient } from "../src/pg/wire.ts";

/** Tests only need a server that behaves like Postgres, not data that survives a power cut. */
const SETTINGS = {
  wal_level: "logical",
  fsync: "off",
  max_replication_slots: "50",
  max_wal_senders: "50",
  shared_buffers: "64MB",
  max_wal_size: "256MB",
};
const SETTING_ARGS = Object.entries(SETTINGS).flatMap(([name, value]) => ["-c", `${name}=${value}`]);
const START_TIMEOUT_MS = 60_000;
/** Below this much free memory-backed space, the data goes to the normal temporary directory. */
const MIN_SHM_BYTES = 4 * 1024 ** 3;

export interface TestPostgres {
  /** One connection URL per server. */
  urls: string[];
  stop(): void;
}

/** The directory holding `initdb` and `postgres`, or undefined when Postgres is not installed. */
export function findPostgresBin(): string | undefined {
  const candidates = [process.env.SLIPSTREAM_TEST_PG_BIN];
  try {
    candidates.push(
      execFileSync("pg_config", ["--bindir"], { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] }).trim()
    );
  } catch {
    // pg_config is often not installed next to the server.
  }
  for (const [root, suffix] of [
    ["/usr/lib/postgresql", "bin"],
    ["/opt/homebrew/opt", "bin"],
    ["/usr/local/opt", "bin"],
    ["/Applications/Postgres.app/Contents/Versions", "bin"],
  ] as const) {
    if (!fs.existsSync(root)) continue;
    const versions = fs
      .readdirSync(root)
      .filter((name) => root === "/usr/lib/postgresql" || /^(postgresql|latest|\d)/.test(name))
      .sort((a, b) => b.localeCompare(a, undefined, { numeric: true }));
    candidates.push(...versions.map((version) => path.join(root, version, suffix)));
  }
  return candidates.find(
    (dir) => dir && fs.existsSync(path.join(dir, "initdb")) && fs.existsSync(path.join(dir, "postgres"))
  );
}

async function freePort(): Promise<number> {
  const server = net.createServer().listen(0, "127.0.0.1");
  await once(server, "listening");
  const { port } = server.address() as net.AddressInfo;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

function urlFor(port: number): string {
  return `postgresql://postgres:password@127.0.0.1:${port}/electric`;
}

/** Waits for the server, then adds the database and role that `npm run test:setup` adds. */
async function prepare(port: number, failure: () => string | undefined): Promise<void> {
  const maintenance = urlFor(port).replace(/electric$/, "postgres");
  const deadline = Date.now() + START_TIMEOUT_MS;
  for (;;) {
    const failed = failure();
    if (failed !== undefined) throw new Error(`Test Postgres did not start:\n${failed}`);
    const client = PostgresWireClient.fromUrl(maintenance, false);
    try {
      await client.connect();
      await client.query("CREATE DATABASE electric");
      await client.query("CREATE ROLE unprivileged LOGIN PASSWORD 'password'");
      return;
    } catch (err) {
      if (Date.now() > deadline) throw err;
      await new Promise((resolve) => setTimeout(resolve, 50));
    } finally {
      await client.close().catch(() => {});
    }
  }
}

/** Postgres refuses to run as root, so a root shell (common in containers) runs it as `postgres`. */
function serverAccount(): { uid?: number; gid?: number } {
  if (process.getuid?.() !== 0) return {};
  const id = (flag: string) => Number(execFileSync("id", [flag, "postgres"], { encoding: "utf8" }));
  return { uid: id("-u"), gid: id("-g") };
}

function dataRoot(): string {
  try {
    const { bavail, bsize } = fs.statfsSync("/dev/shm");
    if (bavail * bsize >= MIN_SHM_BYTES) return "/dev/shm";
  } catch {
    // Not Linux.
  }
  return os.tmpdir();
}

/** Offers TLS like a hosted Postgres does, so that tests of TLS outages run too. */
function tlsArgs(cert: string, key: string): string[] {
  return ["-c", "ssl=on", "-c", `ssl_cert_file=${cert}`, "-c", `ssl_key_file=${key}`];
}

/** Makes a self-signed certificate, or returns no arguments when openssl is missing. */
function localTls(root: string, account: { uid?: number; gid?: number }): string[] {
  const [cert, key] = [path.join(root, "server.crt"), path.join(root, "server.key")];
  try {
    execFileSync(
      "openssl",
      ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-days", "2", "-subj", "/CN=localhost", "-keyout", key, "-out", cert],
      { ...account, cwd: root, stdio: "ignore" }
    );
    fs.chmodSync(key, 0o600);
  } catch {
    return [];
  }
  return tlsArgs(cert, key);
}

/** The self-signed certificate that the Debian-based official images ship with. */
const DOCKER_TLS = tlsArgs("/etc/ssl/certs/ssl-cert-snakeoil.pem", "/etc/ssl/private/ssl-cert-snakeoil.key");

async function startLocal(bin: string, count: number): Promise<TestPostgres> {
  const account = serverAccount();
  const root = fs.mkdtempSync(path.join(dataRoot(), "slipstream-test-pg-"));
  const servers: ChildProcess[] = [];
  let stopped = false;
  const stop = () => {
    if (stopped) return;
    stopped = true;
    for (const server of servers) server.kill("SIGQUIT"); // immediate shutdown
    // The servers may still write for a moment after the signal.
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 });
  };
  try {
    if (account.uid !== undefined) fs.chownSync(root, account.uid, account.gid!);
    const template = path.join(root, "template");
    const password = path.join(root, "password");
    fs.writeFileSync(password, "password\n", { mode: 0o644 });
    execFileSync(
      path.join(bin, "initdb"),
      ["-D", template, "-U", "postgres", `--pwfile=${password}`, "-A", "scram-sha-256", "-E", "UTF8", "--locale=C", "--no-sync"],
      { ...account, cwd: root, stdio: ["ignore", "ignore", "pipe"] }
    );
    const tls = localTls(root, account);
    const urls = await Promise.all(
      Array.from({ length: count }, async (_, index) => {
        const data = path.join(root, String(index + 1));
        execFileSync("cp", ["-R", template, data], { ...account, cwd: root });
        const port = await freePort();
        let output = "";
        const server = spawn(
          path.join(bin, "postgres"),
          ["-D", data, "-p", String(port), "-c", "listen_addresses=127.0.0.1", "-c", "unix_socket_directories=", ...SETTING_ARGS, ...tls],
          { ...account, cwd: root, stdio: ["ignore", "ignore", "pipe"] }
        );
        servers.push(server);
        server.stderr!.on("data", (chunk) => (output = (output + chunk).slice(-4_000)));
        await prepare(port, () => (server.exitCode !== null ? output : undefined));
        return urlFor(port);
      })
    );
    return { urls, stop };
  } catch (err) {
    stop();
    throw err;
  }
}

async function startDocker(image: string, count: number): Promise<TestPostgres> {
  const names: string[] = [];
  const stop = () => {
    const started = names.splice(0);
    if (started.length) execFileSync("docker", ["rm", "-f", ...started], { stdio: "ignore" });
  };
  try {
    const urls = await Promise.all(
      Array.from({ length: count }, async (_, index) => {
        const name = `slipstream-test-pg-${process.pid}-${randomBytes(3).toString("hex")}-${index + 1}`;
        const port = await freePort();
        names.push(name);
        execFileSync(
          "docker",
          [
            "run", "-d", "--name", name, "-e", "POSTGRES_PASSWORD=password",
            "--tmpfs", "/var/lib/postgresql/data", "-p", `127.0.0.1:${port}:5432`, image, ...SETTING_ARGS, ...DOCKER_TLS,
          ],
          { stdio: ["ignore", "ignore", "inherit"] }
        );
        await prepare(port, () => {
          const running = execFileSync("docker", ["inspect", "-f", "{{.State.Running}}", name], { encoding: "utf8" });
          return running.trim() === "true" ? undefined : `container ${name} exited`;
        });
        return urlFor(port);
      })
    );
    return { urls, stop };
  } catch (err) {
    stop();
    throw err;
  }
}

export async function startTestPostgres(count: number): Promise<TestPostgres> {
  const image = process.env.SLIPSTREAM_TEST_PG_IMAGE;
  if (image) return startDocker(image, count);
  const bin = findPostgresBin();
  if (bin) return startLocal(bin, count);
  throw new Error(
    "Postgres is not installed here. Install PostgreSQL 16+ (it does not need to be running), " +
      "point SLIPSTREAM_TEST_PG_BIN at its bin directory, or set SLIPSTREAM_TEST_PG_IMAGE=postgres:17 to use Docker."
  );
}
