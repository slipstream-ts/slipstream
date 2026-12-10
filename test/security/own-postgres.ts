/**
 * A Postgres that a test starts, stops, crashes and restores itself.
 *
 * The shared test database cannot be shut down or put back to an earlier state: every
 * other suite uses it. The scenarios that need that (a restart of the customer's
 * Postgres, a crash, a restore from a backup) get an instance of their own, created
 * with `initdb` and controlled with `pg_ctl`:
 *
 * - from the Postgres binaries on this machine, when they are installed (as the
 *   `postgres` user when the tests run as root, because Postgres refuses to run as root);
 * - otherwise inside a `postgres` container, when a container runtime answers.
 *
 * `OwnPostgres.start()` returns the reason as a string when neither works, and the
 * suites skip. `SECURITY_NO_OWN_POSTGRES=1` forces that.
 */

import { execFile, execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, readdirSync, rmSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { PostgresWireClient } from "../../src/pg/wire.ts";
import { sleep, uniqueTag } from "./harness.ts";

const IMAGE = process.env.SECURITY_OWN_POSTGRES_IMAGE ?? "postgres:17";

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const probe = net.createServer();
    probe.once("error", reject);
    probe.listen(0, "127.0.0.1", () => {
      const { port } = probe.address() as net.AddressInfo;
      probe.close(() => resolve(port));
    });
  });
}

function localBinDir(): string | undefined {
  for (const dir of (process.env.PATH ?? "").split(path.delimiter)) {
    if (dir && existsSync(path.join(dir, "initdb")) && existsSync(path.join(dir, "pg_ctl"))) return dir;
  }
  const base = "/usr/lib/postgresql";
  if (!existsSync(base)) return undefined;
  const versions = readdirSync(base)
    .filter((v) => existsSync(path.join(base, v, "bin", "initdb")))
    .sort((a, b) => Number(b) - Number(a));
  return versions.length ? path.join(base, versions[0]!, "bin") : undefined;
}

export class OwnPostgres {
  /** How the instance runs, for the test output. */
  readonly kind: "local binaries" | "container";
  /** Connection string for the server under test and for the test's own sessions. */
  readonly url: string;
  /** Prefix that turns a shell command into one run as the instance's `postgres` user. */
  private readonly argv: string[];
  /** Directory with `initdb` and `pg_ctl`, with a trailing slash, or "" when they are on the PATH. */
  private readonly bin: string;
  /** Where the instance lives, as the instance sees it. */
  private readonly root: string;
  /** Port and addresses the instance listens on, as the instance sees them. */
  private readonly listen: string;
  private readonly settings: string[];
  private readonly cleanup: () => void;

  private constructor(init: {
    kind: OwnPostgres["kind"];
    url: string;
    argv: string[];
    bin: string;
    root: string;
    listen: string;
    settings: string[];
    cleanup: () => void;
  }) {
    this.kind = init.kind;
    this.url = init.url;
    this.argv = init.argv;
    this.bin = init.bin;
    this.root = init.root;
    this.listen = init.listen;
    this.settings = init.settings;
    this.cleanup = init.cleanup;
  }

  /** Starts an instance with `wal_level = logical` and a database named `electric`. */
  static async start(settings: string[] = []): Promise<OwnPostgres | string> {
    if (process.env.SECURITY_NO_OWN_POSTGRES === "1") return "SECURITY_NO_OWN_POSTGRES=1";
    const reasons: string[] = [];
    for (const attempt of [OwnPostgres.local, OwnPostgres.container]) {
      let own: OwnPostgres | undefined;
      try {
        const made = await attempt(settings);
        if (typeof made === "string") {
          reasons.push(made);
          continue;
        }
        own = made;
        own.sh(`${own.bin}initdb -D ${own.root}/data -A trust -U postgres --no-sync >/dev/null`);
        own.sh(`printf 'host all all all trust\\nhost replication all all trust\\n' >> ${own.root}/data/pg_hba.conf`);
        own.startPg();
        own.sh(`${own.bin}createdb -h ${own.root} -p ${own.listen.split(" ")[0]} -U postgres electric`);
        return own;
      } catch (err) {
        reasons.push(String((err as Error)?.message ?? err).replace(/\s+/g, " ").slice(0, 300));
        own?.cleanup();
      }
    }
    return `no Postgres of its own could be started (${reasons.join("; ")})`;
  }

  private static async local(settings: string[]): Promise<OwnPostgres | string> {
    const dir = localBinDir();
    if (!dir) return "no initdb and pg_ctl on this machine";
    const root = mkdtempSync(path.join(os.tmpdir(), "own-pg-"));
    const isRoot = process.getuid?.() === 0;
    if (isRoot) execFileSync("chown", ["postgres", root]);
    const port = await freePort();
    return new OwnPostgres({
      kind: "local binaries",
      url: `postgresql://postgres:password@127.0.0.1:${port}/electric`,
      argv: isRoot ? ["runuser", "-u", "postgres", "--", "sh", "-c"] : ["sh", "-c"],
      bin: `${dir}/`,
      root,
      listen: `${port} 127.0.0.1`,
      settings,
      cleanup: () => rmSync(root, { recursive: true, force: true }),
    });
  }

  private static async container(settings: string[]): Promise<OwnPostgres | string> {
    try {
      execFileSync("docker", ["version", "--format", "{{.Server.Version}}"], { stdio: "pipe", timeout: 15_000 });
    } catch {
      return "no container runtime answers";
    }
    const name = `own-pg-${uniqueTag().toLowerCase()}`;
    const port = await freePort();
    // The container only sleeps: Postgres inside it is started and stopped by the test. It removes itself after 20 minutes.
    execFileSync("docker", ["run", "-d", "--rm", "--init", "--name", name, "-p", `127.0.0.1:${port}:5432`, "--entrypoint", "sleep", IMAGE, "1200"], {
      stdio: "pipe",
      timeout: 120_000,
    });
    const cleanup = (): void => {
      try {
        execFileSync("docker", ["rm", "-f", name], { stdio: "pipe", timeout: 60_000 });
      } catch {
        // already gone
      }
    };
    try {
      execFileSync("docker", ["exec", name, "sh", "-c", "mkdir -p /own && chown postgres /own"], { stdio: "pipe" });
    } catch (err) {
      cleanup();
      throw err;
    }
    return new OwnPostgres({
      kind: "container",
      url: `postgresql://postgres:password@127.0.0.1:${port}/electric`,
      argv: ["docker", "exec", "-u", "postgres", name, "sh", "-c"],
      bin: "",
      root: "/own",
      listen: "5432 *",
      settings,
      cleanup,
    });
  }

  /** Runs a shell command as the instance's `postgres` user and returns its output. */
  sh(command: string): string {
    return execFileSync(this.argv[0]!, [...this.argv.slice(1), command], { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"], timeout: 120_000 });
  }

  /** A new session on the instance. Retries while Postgres is starting or recovering. */
  async connect(): Promise<PostgresWireClient> {
    let last: unknown;
    for (let i = 0; i < 150; i++) {
      const client = PostgresWireClient.fromUrl(this.url, false);
      try {
        await client.connect();
        return client;
      } catch (err) {
        last = err;
        await client.close().catch(() => {});
        await sleep(100);
      }
    }
    throw new Error(`the test's own Postgres does not accept connections: ${String(last)}`);
  }

  startPg(): void {
    const [port, addresses] = this.listen.split(" ");
    const options = [`-p ${port}`, `-c listen_addresses='${addresses}'`, "-c wal_level=logical", `-c unix_socket_directories=${this.root}`, "-c fsync=off", ...this.settings.map((s) => `-c ${s}`)];
    this.sh(`${this.bin}pg_ctl -D ${this.root}/data -o "${options.join(" ")}" -l ${this.root}/log -w -t 60 start >/dev/null`);
  }

  running(): boolean {
    try {
      this.sh(`${this.bin}pg_ctl -D ${this.root}/data status >/dev/null`);
      return true;
    } catch {
      return false;
    }
  }

  /**
   * Asks Postgres to shut down and waits. "fast" is what a restart, a package upgrade or
   * a provider's maintenance does; "immediate" is a crash (no checkpoint, recovery at
   * the next start). Returns the seconds it took, or undefined when Postgres was still
   * running after `limitSeconds`: the request then stays pending.
   */
  stopPg(mode: "fast" | "immediate", limitSeconds = 60): Promise<number | undefined> {
    const started = Date.now();
    return new Promise((resolve) => {
      execFile(
        this.argv[0]!,
        [...this.argv.slice(1), `${this.bin}pg_ctl -D ${this.root}/data -m ${mode} -t ${limitSeconds} -w stop`],
        { timeout: (limitSeconds + 30) * 1000 },
        (err) => resolve(err ? undefined : (Date.now() - started) / 1000)
      );
    });
  }

  /** Waits until a pending shutdown has finished. */
  async down(limitMs = 90_000): Promise<boolean> {
    for (const deadline = Date.now() + limitMs; Date.now() < deadline; await sleep(100)) {
      if (!this.running()) return true;
    }
    return false;
  }

  /** Keeps a copy of the data directory. Postgres must be stopped: this is a cold backup, or a volume snapshot. */
  backup(): void {
    this.sh(`rm -rf ${this.root}/backup && cp -a ${this.root}/data ${this.root}/backup`);
  }

  /** Puts the data directory back to the copy `backup()` took. Postgres must be stopped. */
  restore(): void {
    this.sh(`rm -rf ${this.root}/data && cp -a ${this.root}/backup ${this.root}/data`);
  }

  /** The last lines of the instance's own log. */
  log(lines = 30): string {
    try {
      return this.sh(`tail -n ${lines} ${this.root}/log`);
    } catch {
      return "";
    }
  }

  async destroy(): Promise<void> {
    if (this.running()) await this.stopPg("immediate", 20);
    this.cleanup();
  }
}
