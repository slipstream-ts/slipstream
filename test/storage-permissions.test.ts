/**
 * Issue #87: data at rest is private to the server's account, and every response
 * carries `X-Content-Type-Options: nosniff`.
 *
 * - The SQLite stores create their database file 0600 before SQLite opens it, so the
 *   `-wal` and `-shm` files SQLite creates next to it are 0600 too, even when the process
 *   umask is the usual 022 and the directory is 0755 (made by the operator, or a volume).
 * - Files left readable by an earlier version are tightened on open.
 * - The CLI also sets umask 077 (checked end to end against live Postgres).
 * - nosniff is checked on the Node server (HTTP/1.1, every route and error, including
 *   the fast paths) and on the web `handler` that library users mount themselves.
 */

import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import http from "node:http";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { startElectricServer } from "../src/http/server.ts";
import { SqliteIvmStateStore } from "../src/live/sqlite-ivm-store.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { preparePrivateDatabaseFile } from "../src/storage/private-file.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { RelationInfo, SnapshotProvider } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const posix = process.platform !== "win32";
const CLI = path.join(path.dirname(fileURLToPath(import.meta.url)), "../src/cli.ts");

/** A directory other accounts can enter and list, as an operator's `mkdir` makes it. */
function openDir(): string {
  const dir = fs.mkdtempSync(path.join(tmpdir(), "ets-perm-"));
  fs.chmodSync(dir, 0o755);
  return dir;
}

function modes(dir: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const name of fs.readdirSync(dir).sort()) {
    out[name] = "0" + (fs.statSync(path.join(dir, name)).mode & 0o777).toString(8);
  }
  return out;
}

function exposed(dir: string): string[] {
  return Object.entries(modes(dir))
    .filter(([, mode]) => (parseInt(mode, 8) & 0o077) !== 0)
    .map(([name, mode]) => `${name} ${mode}`);
}

const rel: RelationInfo = {
  oid: 8701,
  schema: "public",
  table: "items",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

const provider: SnapshotProvider = {
  async queryTableSnapshot() {
    return { relation: rel, lsn: 10n, rows: [{ id: "1", title: "SECRETROW" }] };
  },
};

describe("storage files are private (#87)", { skip: !posix }, () => {
  let savedUmask = 0;
  const dirs: string[] = [];
  before(() => {
    // The usual default. Without the fix SQLite would create 0644 files under it.
    savedUmask = process.umask(0o022);
  });
  after(() => {
    process.umask(savedUmask);
    for (const dir of dirs) fs.rmSync(dir, { recursive: true, force: true });
  });
  const tmp = () => {
    const dir = openDir();
    dirs.push(dir);
    return dir;
  };

  it("the shape log and its WAL and SHM files are created 0600 in a 0755 directory", () => {
    const dir = tmp();
    const store = new SqliteShapeLogStore(path.join(dir, "shapes.sqlite"));
    try {
      store.setLastAppliedLsn(42n); // a write, so the WAL file exists
      const files = modes(dir);
      assert.ok("shapes.sqlite" in files && "shapes.sqlite-wal" in files, JSON.stringify(files));
      assert.deepEqual(exposed(dir), []);
    } finally {
      store.close();
    }
  });

  it("the live-query state store is created 0600 too", () => {
    const dir = tmp();
    const store = new SqliteIvmStateStore(path.join(dir, "ivm.sqlite"));
    try {
      assert.ok("ivm.sqlite" in modes(dir));
      assert.deepEqual(exposed(dir), []);
    } finally {
      store.close();
    }
  });

  it("files an earlier version left readable (0644) are tightened on open, data intact", () => {
    const dir = tmp();
    const file = path.join(dir, "shapes.sqlite");
    const first = new SqliteShapeLogStore(file);
    first.setLastAppliedLsn(7n);
    first.close();
    // What a release without the fix left behind, plus a stale WAL file.
    fs.chmodSync(file, 0o644);
    fs.writeFileSync(`${file}-wal`, "");
    fs.chmodSync(`${file}-wal`, 0o644);

    const reopened = new SqliteShapeLogStore(file);
    try {
      assert.equal(reopened.getLastAppliedLsn(), 7n);
      reopened.setLastAppliedLsn(8n);
      assert.deepEqual(exposed(dir), []);
    } finally {
      reopened.close();
    }
  });

  it("does not grant new owner permissions when tightening existing files", () => {
    const file = path.join(tmp(), "existing.sqlite");
    fs.writeFileSync(file, "existing");
    fs.chmodSync(file, 0o444);
    preparePrivateDatabaseFile(file);
    assert.equal(fs.statSync(file).mode & 0o777, 0o400);
    fs.chmodSync(file, 0o600);
    assert.equal(fs.readFileSync(file, "utf8"), "existing");
  });

  it("leaves in-memory databases and file: URIs alone and never creates files for them", () => {
    const dir = tmp();
    const cwd = process.cwd();
    process.chdir(dir);
    try {
      preparePrivateDatabaseFile(":memory:");
      preparePrivateDatabaseFile("");
      preparePrivateDatabaseFile("file:x.sqlite?mode=memory");
      assert.deepEqual(fs.readdirSync(dir), []);
    } finally {
      process.chdir(cwd);
    }
  });

  it("startElectricServer with sqlitePath keeps the files private (library users, no CLI)", async () => {
    const dir = tmp();
    const server = await startElectricServer({
      port: 0,
      snapshotProvider: provider,
      sqlitePath: path.join(dir, "shapes.sqlite"),
    });
    try {
      const res = await fetch(`${server.url}/v1/shape?table=items&offset=-1`);
      assert.equal(res.status, 200);
      assert.match(await res.text(), /SECRETROW/);
    } finally {
      await server.stop();
    }
    assert.ok(Object.keys(modes(dir)).length > 0);
    assert.deepEqual(exposed(dir), []);
  });
});

/** Raw HTTP/1.1 request, so nothing in between adds or drops headers. */
function rawRequest(
  port: number,
  method: string,
  pathname: string,
  headers: Record<string, string> = {}
): Promise<{ status: number; headers: http.IncomingHttpHeaders }> {
  return new Promise((resolve, reject) => {
    const req = http.request({ host: "127.0.0.1", port, method, path: pathname, headers }, (res) => {
      res.resume();
      res.once("end", () => resolve({ status: res.statusCode ?? 0, headers: res.headers }));
    });
    req.once("error", reject);
    req.end();
  });
}

describe("every response carries X-Content-Type-Options: nosniff (#87)", () => {
  const secret = "nosniff_secret";
  let server: Awaited<ReturnType<typeof startElectricServer>>;
  let port: number;

  before(async () => {
    server = await startElectricServer({ port: 0, secret, snapshotProvider: provider });
    port = Number(new URL(server.url).port);
  });
  after(async () => {
    await server?.stop();
  });

  const cases: Array<[string, string, string, Record<string, string>?]> = [
    ["health", "GET", "/v1/health"],
    ["shape 200", "GET", `/v1/shape?table=items&offset=-1&secret=${secret}`],
    ["shape 401", "GET", "/v1/shape?table=items&offset=-1"],
    ["shape 400 (reflected table name)", "GET", `/v1/shape?table=%3Cscript%3E&offset=-1&secret=${secret}`],
    ["shape 400 (bad offset)", "GET", `/v1/shape?table=items&offset=nope&secret=${secret}`],
    ["live query 401", "GET", "/v1/query?sql=select%201&offset=-1"],
    ["live query with secret", "GET", `/v1/query?sql=select%201&offset=-1&secret=${secret}`],
    ["unknown path", "GET", `/nope?secret=${secret}`],
    ["CORS preflight", "OPTIONS", "/v1/shape", { origin: "https://app.example", "access-control-request-method": "GET" }],
    ["unsupported method", "PATCH", `/v1/shape?table=items&secret=${secret}`],
  ];

  it("on the Node server, for every route and status", async () => {
    const missing: string[] = [];
    for (const [name, method, pathname, headers] of cases) {
      const res = await rawRequest(port, method, pathname, headers);
      if (res.headers["x-content-type-options"] !== "nosniff") missing.push(`${name} (${res.status})`);
    }
    assert.deepEqual(missing, []);
  });

  it("on the web handler that library users mount themselves", async () => {
    const missing: string[] = [];
    for (const [name, method, pathname, headers] of cases) {
      if (pathname.startsWith("/v1/health") || method === "OPTIONS" || pathname.startsWith("/nope")) continue;
      const res = await server.handler(new Request(`http://localhost${pathname}`, { method, headers }));
      await res.body?.cancel();
      if (res.headers.get("x-content-type-options") !== "nosniff") missing.push(`${name} (${res.status})`);
    }
    assert.deepEqual(missing, []);
  });
});

async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.once("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const p = (srv.address() as net.AddressInfo).port;
      srv.close(() => resolve(p));
    });
  });
}

const pgAvailable = posix && (await probeLivePostgres());

describe("the CLI keeps its storage private in an operator-made 0755 directory (live Postgres, #87)", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36);
  const table = `ets_perm_${tag}`;
  const slot = `ets_perm_slot_${tag}`;
  const publication = `ets_perm_pub_${tag}`;
  let admin: PostgresWireClient;
  let dir: string;
  let child: ChildProcess | undefined;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, v text); INSERT INTO "${table}" VALUES (1, 'DISKROW')`);
    dir = openDir();
  });

  after(async () => {
    if (child && child.exitCode === null) {
      const exited = new Promise((r) => child!.once("exit", r));
      child.kill("SIGTERM");
      await Promise.race([exited, new Promise((r) => setTimeout(r, 5000))]);
      if (child.exitCode === null) child.kill("SIGKILL");
    }
    if (admin) {
      await admin.query(`SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '${slot}' AND NOT active`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${publication}"`).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
    if (dir) fs.rmSync(dir, { recursive: true, force: true });
  });

  it("shapes.sqlite, its WAL and SHM are 0600 after a sync and a change", async () => {
    const port = await freePort();
    const logs: string[] = [];
    child = spawn(process.execPath, [CLI], {
      env: {
        ...process.env,
        DATABASE_URL: LIVE_PG_URL,
        ELECTRIC_INSECURE: "true",
        HOST: "127.0.0.1",
        PORT: String(port),
        ELECTRIC_STORAGE_DIR: dir,
        SQLITE_PATH: "",
        ELECTRIC_REPLICATION_SLOT: slot,
        ELECTRIC_PUBLICATION_NAME: publication,
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    child.stdout!.on("data", (d) => logs.push(String(d)));
    child.stderr!.on("data", (d) => logs.push(String(d)));

    const deadline = Date.now() + 20_000;
    let status = 0;
    while (Date.now() < deadline) {
      try {
        const res = await fetch(`http://127.0.0.1:${port}/v1/shape?table=${table}&offset=-1`);
        status = res.status;
        const body = await res.text();
        if (status === 200 && body.includes("DISKROW")) break;
      } catch {
        // not listening yet
      }
      await new Promise((r) => setTimeout(r, 200));
    }
    assert.equal(status, 200, logs.join(""));
    await admin.query(`UPDATE "${table}" SET v = 'DISKROW2' WHERE id = 1`);
    await new Promise((r) => setTimeout(r, 500));

    const files = modes(dir);
    assert.ok("shapes.sqlite" in files && "shapes.sqlite-wal" in files, JSON.stringify(files));
    assert.deepEqual(exposed(dir), [], `${JSON.stringify(files)}\n${logs.join("")}`);
    assert.equal(fs.statSync(dir).mode & 0o777, 0o755, "the operator's directory mode is left alone");
  });
});
