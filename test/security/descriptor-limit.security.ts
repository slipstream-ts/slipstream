/**
 * The server at its limit of open file descriptors.
 *
 * Every connection is a file descriptor, and so is every database connection and every
 * storage file. Many hosts allow a process 1,024 of them; a burst of clients, or anyone who
 * opens connections and sends nothing, uses them up. A server in that state cannot accept
 * more clients, which nothing can help, but it must not do worse than that:
 *
 * 1. It keeps running, and clients that are connected are still answered.
 * 2. Work that needs a new database connection is refused with 503 and a Retry-After, not
 *    with an error page, a hung request or a crash.
 * 3. Replication goes on: rows written at the limit reach clients, also after the
 *    replication connection was lost at the limit.
 * 4. Once the connections are gone the server is whole again at once: healthy, no
 *    descriptor left open, clients continue where they were without starting over.
 * 5. The log gets a few lines, not one per refused connection.
 *
 * The limit is set on the running server with `prlimit` (Linux); skipped without it.
 */

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { openAdmin, qs, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { ShapeMirror, type Row } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

function prlimitAvailable(): boolean {
  try {
    execFileSync("prlimit", ["--version"], { stdio: "ignore" });
    return fs.existsSync(`/proc/${process.pid}/fd`);
  } catch {
    return false;
  }
}

const skip = !pgAvailable ? "no Postgres" : !prlimitAvailable() ? "needs prlimit and /proc (Linux)" : false;

/** Descriptors left to the server above what it holds when the limit is set. */
const HEADROOM = 40;
/** Connections opened against it: several times what it can take. */
const FLOOD = 300;
const MAX_LOG_LINES = 30;

interface Answer {
  status: number;
  headers: string;
  body: string;
}

/** A connection that stays open and is used for one request after another. */
class KeptConnection {
  private readonly socket: net.Socket;

  private constructor(socket: net.Socket) {
    this.socket = socket;
  }

  static open(port: number): Promise<KeptConnection> {
    return new Promise((resolve, reject) => {
      const socket = net.connect(port, "127.0.0.1");
      socket.once("error", reject);
      socket.once("connect", () => {
        socket.off("error", reject);
        socket.on("error", () => {});
        resolve(new KeptConnection(socket));
      });
    });
  }

  ask(target: string, timeoutMs = 15_000): Promise<Answer> {
    return new Promise((resolve) => {
      let raw = "";
      const finish = () => {
        clearTimeout(timer);
        this.socket.off("data", onData);
        this.socket.off("close", finish);
        const split = raw.indexOf("\r\n\r\n");
        const headers = split < 0 ? raw : raw.slice(0, split);
        resolve({ status: Number(/^HTTP\/1\.1 (\d+)/.exec(raw)?.[1] ?? 0), headers: headers.toLowerCase(), body: split < 0 ? "" : raw.slice(split + 4) });
      };
      const onData = (chunk: Buffer) => {
        raw += chunk.toString("latin1");
        const split = raw.indexOf("\r\n\r\n");
        if (split < 0) return;
        const length = /\r\ncontent-length: (\d+)/i.exec(raw.slice(0, split + 2));
        if (length ? raw.length - split - 4 >= Number(length[1]) : raw.endsWith("\r\n0\r\n\r\n")) finish();
      };
      const timer = setTimeout(finish, timeoutMs);
      this.socket.on("data", onData);
      this.socket.once("close", finish);
      this.socket.write(`GET ${target} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n`);
    });
  }

  close(): void {
    this.socket.destroy();
  }
}

describe("the server at its limit of open file descriptors", { skip }, () => {
  const tag = uniqueTag();
  const t = `dl_t_${tag}`;
  const u = `dl_u_${tag}`;
  const w = `dl_w_${tag}`;
  let admin: PostgresWireClient;
  let server: TargetServer;
  let follower: ShapeMirror;
  let kept: KeptConnection[] = [];
  let flood: net.Socket[] = [];
  let baseline = 0;
  let limit = 0;
  let linesBefore = 0;

  const descriptors = (): number => {
    try {
      return fs.readdirSync(`/proc/${server.pid}/fd`).length;
    } catch {
      return -1;
    }
  };
  const logLines = (): number => server.logs().split("\n").length;
  const held = (mirror: ShapeMirror): string =>
    [...mirror.rows.values()]
      .map((row) => `${(row as Row).id}:${(row as Row).v}`)
      .sort()
      .join(" ");
  const truth = async (table: string): Promise<string> =>
    ((await rowsOf(admin, `SELECT id, v FROM "${table}"`)) as Row[])
      .map((row) => `${row.id}:${row.v}`)
      .sort()
      .join(" ");

  async function openFlood(): Promise<void> {
    for (let i = 0; i < FLOOD; i++) {
      const socket = net.connect(server.port, "127.0.0.1");
      socket.on("error", () => {});
      flood.push(socket);
      if (i % 50 === 49) await sleep(100);
    }
    await sleep(800);
  }

  async function releaseFlood(): Promise<void> {
    for (const socket of flood) socket.destroy();
    flood = [];
  }

  /** Milliseconds until the server answers its health check on a new connection, or -1. */
  async function healthyWithin(ms: number): Promise<number> {
    const startedAt = Date.now();
    while (Date.now() - startedAt < ms) {
      if (server.alive() && (await server.health(2_000).catch(() => ({ ok: false }))).ok) return Date.now() - startedAt;
      await sleep(100);
    }
    return -1;
  }

  before(async () => {
    admin = await openAdmin();
    for (const table of [t, u, w]) {
      await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, v text)`);
      await admin.query(`INSERT INTO "${table}" SELECT g, 'v' || g FROM generate_series(1, 50) g`);
    }
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });
    follower = new ShapeMirror(() => server.port, { table: t });
    await follower.catchUp();
    for (let i = 0; i < 4; i++) kept.push(await KeptConnection.open(server.port));
    assert.equal((await kept[0]!.ask("/v1/health")).status, 200);
    baseline = descriptors();
    limit = baseline + HEADROOM;
    execFileSync("prlimit", ["--pid", String(server.pid), `--nofile=${limit}:${limit}`]);
    linesBefore = logLines();
    await openFlood();
  });

  after(async () => {
    await releaseFlood();
    for (const connection of kept) connection.close();
    if (!admin) return;
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    for (const table of [t, u, w]) await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
    await admin.close();
  });

  it("the flood takes every descriptor, and the server keeps running", () => {
    assert.ok(server.alive(), `the server ended:\n${server.logs().slice(-1_000)}`);
    assert.ok(descriptors() >= limit - 3, `${descriptors()} descriptors open with a limit of ${limit}: the flood did not reach the limit`);
  });

  it("a client that is connected is still answered: health and a shape that exists", async () => {
    const health = await kept[0]!.ask("/v1/health");
    assert.equal(health.status, 200, health.body.slice(0, 200));
    const shape = await kept[1]!.ask(`/v1/shape?${qs({ table: t, offset: "-1" })}`);
    assert.equal(shape.status, 200, shape.body.slice(0, 200));
    assert.ok(shape.body.includes('"v50"'), "the shape's rows are not in the answer");
  });

  it("rows written at the limit reach a connected client", async () => {
    await admin.query(`INSERT INTO "${t}" VALUES (1001, 'written at the limit'); UPDATE "${t}" SET v = 'changed at the limit' WHERE id = 1; DELETE FROM "${t}" WHERE id = 2`);
    // The first answer is the first sync; what was written since is read from where it ends.
    const first = await kept[1]!.ask(`/v1/shape?${qs({ table: t, offset: "-1" })}`);
    const handle = /\r\nelectric-handle: ([^\r]+)/.exec(first.headers)?.[1] ?? "";
    const offset = /\r\nelectric-offset: ([^\r]+)/.exec(first.headers)?.[1] ?? "";
    assert.ok(handle && offset, `no handle and offset in the first answer: ${first.headers.slice(0, 300)}`);
    let body = "";
    for (const deadline = Date.now() + 10_000; Date.now() < deadline; await sleep(200)) {
      body = (await kept[1]!.ask(`/v1/shape?${qs({ table: t, offset, handle })}`)).body;
      if (body.includes("written at the limit") && body.includes("changed at the limit")) return;
    }
    assert.fail(`the writes did not arrive in 10 s; the answer ends: ${body.slice(-300)}`);
  });

  it("a new shape and a new live query are served, or refused with 503 and Retry-After", async (ctx) => {
    const answers = [
      ["a new shape", await kept[2]!.ask(`/v1/shape?${qs({ table: u, offset: "-1" })}`)],
      ["a new live query", await kept[3]!.ask(`/v1/query?${qs({ sql: `SELECT id, v FROM "${w}" WHERE id < 5`, offset: "-1" })}`)],
    ] as const;
    for (const [what, answer] of answers) {
      ctx.diagnostic(`${what} at the limit: ${answer.status}`);
      assert.ok(answer.status === 200 || answer.status === 503, `${what}: status ${answer.status}, ${answer.body.slice(0, 200)}`);
      if (answer.status === 503) assert.match(answer.headers, /\r\nretry-after: \d+/, `${what}: 503 without Retry-After`);
      assert.doesNotMatch(answer.body, /EMFILE|ENFILE|at \w+ \(|node:internal/, `${what}: the answer shows the server's inside`);
    }
    assert.ok(server.alive(), `the server ended:\n${server.logs().slice(-1_000)}`);
  });

  it("losing the replication connection at the limit does not end the server", async () => {
    const terminated = await rowsOf(admin, `SELECT pg_terminate_backend(active_pid) AS done FROM pg_replication_slots WHERE slot_name LIKE '%${server.streamId}' AND active_pid IS NOT NULL`);
    assert.equal(terminated.length, 1, "the server's replication connection was not found");
    await admin.query(`INSERT INTO "${t}" VALUES (1002, 'written while replication was down'); DELETE FROM "${t}" WHERE id = 3`);
    await sleep(4_000);
    assert.ok(server.alive(), `the server ended:\n${server.logs().slice(-1_000)}`);
    assert.equal((await kept[0]!.ask("/v1/health")).status > 0, true, "a connected client gets no answer to a health check");
  });

  it("once the connections are gone the server is healthy at once and no descriptor is left open", async () => {
    await releaseFlood();
    const ms = await healthyWithin(15_000);
    assert.ok(ms >= 0, `not healthy 15 s after the connections were closed:\n${server.logs().slice(-1_000)}`);
    let open = descriptors();
    for (const deadline = Date.now() + 5_000; Date.now() < deadline && open > baseline + 6; await sleep(200)) open = descriptors();
    assert.ok(open <= baseline + 6, `${open} descriptors open, ${baseline} before the flood`);
  });

  it("the follower continues without starting over and holds what Postgres holds", async () => {
    await admin.query(`INSERT INTO "${t}" VALUES (1003, 'written afterwards')`);
    for (const deadline = Date.now() + 15_000; Date.now() < deadline; await sleep(200)) {
      await follower.catchUp();
      if (held(follower) === (await truth(t))) break;
    }
    assert.equal(held(follower), await truth(t));
    assert.equal(follower.refetches, 0, "the follower was made to start over");
    assert.deepEqual(follower.repeatedInserts, []);
  });

  it("new shapes and live queries work again within seconds", async (ctx) => {
    // At the limit the server cannot read how much memory is free and takes that for none.
    // It reads again every second, so for that long it may still answer 503 (never a 5xx
    // of another kind, and never with its inside showing).
    const started = Date.now();
    const shape = new ShapeMirror(() => server.port, { table: u });
    for (;;) {
      await shape.catchUp();
      if (!shape.refused) break;
      assert.match(shape.refused, /^503 /, `a new shape was refused with something other than 503: ${shape.refused}`);
      assert.doesNotMatch(shape.refused, /EMFILE|ENFILE|node:internal/);
      assert.ok(Date.now() - started < 5_000, `new shapes are still refused 5 s after the connections were closed: ${shape.refused}`);
      await sleep(200);
    }
    ctx.diagnostic(`a new shape was accepted ${Date.now() - started} ms after the server was healthy`);
    assert.equal(held(shape), await truth(u));
    const live = new ShapeMirror(() => server.port, { sql: `SELECT id, v FROM "${w}" WHERE id < 5` }, "/v1/query");
    await live.catchUp();
    assert.equal(live.rows.size, 4, live.refused);
  });

  it("three more floods leave no descriptor behind and the log short", async () => {
    for (let round = 0; round < 3; round++) {
      await openFlood();
      assert.ok(server.alive(), `the server ended in round ${round + 1}:\n${server.logs().slice(-1_000)}`);
      await releaseFlood();
      assert.ok((await healthyWithin(15_000)) >= 0, `not healthy after round ${round + 1}`);
    }
    let open = descriptors();
    for (const deadline = Date.now() + 5_000; Date.now() < deadline && open > baseline + 6; await sleep(200)) open = descriptors();
    assert.ok(open <= baseline + 6, `${open} descriptors open, ${baseline} before the floods`);
    const lines = logLines() - linesBefore;
    assert.ok(lines <= MAX_LOG_LINES, `${lines} log lines for ${4 * FLOOD} refused connections:\n${server.logs().split("\n").slice(linesBefore, linesBefore + 6).join("\n")}`);
  });
});
