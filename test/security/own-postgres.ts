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

/** The standby's port. Only its socket in the instance's own directory uses it. */
const STANDBY_PORT = 6001;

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

  /** `extra` settings apply to this start only, after the instance's own (the last one wins). */
  startPg(extra: string[] = []): void {
    const [port, addresses] = this.listen.split(" ");
    const options = [`-p ${port}`, `-c listen_addresses='${addresses}'`, "-c wal_level=logical", `-c unix_socket_directories=${this.root}`, "-c fsync=off", ...[...this.settings, ...extra].map((s) => `-c ${s}`)];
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

  /**
   * Starts a streaming standby of this instance, from a new base backup when there is
   * none yet. It listens on a socket only; nothing but `failover()` makes it reachable.
   */
  standbyStart(): void {
    const dir = `${this.root}/standby`;
    const port = this.listen.split(" ")[0];
    this.sh(`[ -d ${dir} ] || ${this.bin}pg_basebackup -h ${this.root} -p ${port} -U postgres -D ${dir} -R -X stream >/dev/null`);
    const options = [`-p ${STANDBY_PORT}`, "-c listen_addresses=''", "-c wal_level=logical", `-c unix_socket_directories=${this.root}`, "-c fsync=off", ...this.settings.map((s) => `-c ${s}`)];
    this.sh(`${this.bin}pg_ctl -D ${dir} -o "${options.join(" ")}" -l ${this.root}/standby.log -w -t 60 start >/dev/null`);
  }

  /** Stops the standby. What the primary writes from now on never reaches it. */
  standbyStop(): void {
    this.sh(`${this.bin}pg_ctl -D ${this.root}/standby -m fast -w -t 30 stop >/dev/null`);
  }

  /** True once the standby has replayed the primary's log up to `lsn`. */
  standbyHas(lsn: string): boolean {
    const sql = `SELECT pg_last_wal_replay_lsn() >= '${lsn}'`;
    return this.sh(`${this.bin}psql -h ${this.root} -p ${STANDBY_PORT} -U postgres -d postgres -qAt -c "${sql}"`).trim() === "t";
  }

  /**
   * The primary is lost for good and the standby takes over its address, as a managed
   * database or a virtual IP does it. The primary must be stopped. The promoted standby
   * is on a new timeline, has no replication slots, and lacks every commit it had not
   * received.
   */
  failover(): void {
    const standby = `${this.root}/standby`;
    try {
      this.sh(`${this.bin}pg_ctl -D ${standby} status >/dev/null`);
    } catch {
      this.standbyStart();
    }
    this.sh(`${this.bin}pg_ctl -D ${standby} -w -t 60 promote >/dev/null`);
    this.sh(`${this.bin}pg_ctl -D ${standby} -m fast -w -t 30 stop >/dev/null`);
    this.sh(`rm -rf ${this.root}/data && mv ${standby} ${this.root}/data`);
    this.startPg();
  }

  /** An online base backup, as a nightly backup job takes it. Postgres must be running. */
  baseBackup(): void {
    const port = this.listen.split(" ")[0];
    this.sh(`rm -rf ${this.root}/base && ${this.bin}pg_basebackup -h ${this.root} -p ${port} -U postgres -D ${this.root}/base -X stream -c fast >/dev/null`);
  }

  /**
   * Point-in-time recovery: the data directory is replaced by the base backup and the
   * log written since is replayed up to the restore point `name` (made earlier with
   * `pg_create_restore_point`). Postgres must be stopped. What it comes back as is on
   * a new timeline, has no replication slots, and lacks every commit after the point.
   */
  async recoverTo(name: string): Promise<void> {
    const port = this.listen.split(" ")[0];
    this.sh(`rm -rf ${this.root}/walarchive && cp -a ${this.root}/data/pg_wal ${this.root}/walarchive && rm -rf ${this.root}/data && cp -a ${this.root}/base ${this.root}/data && touch ${this.root}/data/recovery.signal`);
    this.startPg([`restore_command='cp ${this.root}/walarchive/%f %p'`, `recovery_target_name='${name}'`, "recovery_target_action=promote"]);
    for (const deadline = Date.now() + 60_000; ; await sleep(100)) {
      let recovering = "t";
      try {
        recovering = this.sh(`${this.bin}psql -h ${this.root} -p ${port} -U postgres -d postgres -qAt -c "SELECT pg_is_in_recovery()"`).trim();
      } catch {
        // not accepting connections yet
      }
      if (recovering === "f") return;
      if (Date.now() > deadline) throw new Error(`recovery to ${name} did not finish within 60 s: ${this.log(5)}`);
    }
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
    try {
      this.sh(`[ ! -d ${this.root}/standby ] || ${this.bin}pg_ctl -D ${this.root}/standby -m immediate -w -t 20 stop >/dev/null 2>&1 || true`);
    } catch {
      // The instance is going away with its directory or container.
    }
    if (this.running()) await this.stopPg("immediate", 20);
    this.cleanup();
  }
}
