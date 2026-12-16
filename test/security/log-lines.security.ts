/**
 * The server's log cannot be written by a caller.
 *
 * Operators read the log in a terminal, ship it to a collector that parses a line at a time,
 * and alert on what it says. So text that comes from outside (a request, a table name, a row)
 * must not be able to start a line of its own, to put a terminal escape sequence into it, or
 * to fill the disk with it:
 *
 * 1. Every line is one JSON object with a level and a message, and holds no control byte.
 * 2. Requests that are refused or fail write no lines, however many are sent, with or
 *    without the secret, over HTTP and over TLS: a caller cannot flood the log.
 * 3. Names that reach the log from Postgres (a table whose name holds a line break and an
 *    escape sequence) stay inside one line, escaped.
 * 4. The log is not a way to stop the server either: when whatever reads it goes away (a log
 *    shipper at the end of a pipe that crashed), the server keeps running.
 */

import assert from "node:assert/strict";
import net from "node:net";
import { after, before, describe, it } from "node:test";
import tls from "node:tls";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { knownGap, openAdmin, qs, rawRequest, request, rowsOf, SERVER_RUNTIME, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { ShapeMirror, type Row } from "./mirror.ts";
import { makeCertificates, opensslAvailable, type TestCertificates } from "./tls-certs.ts";

const pgAvailable = await probeLivePostgres();
const SECRET = `log-lines-${uniqueTag()}`;

/** What a caller would like to see in the log: a line of its own, and a cleared red terminal. */
const FORGED = "INFO forged line: replication slot dropped";
const HOSTILE = `x\r\n${FORGED}\n\u001b[2J\u001b[31m\u0007 red`;

/** Lines a flood of refused requests may add (a summary or a rate-limited notice is fine). */
const MAX_LINES_FOR_A_FLOOD = 5;

const linesOf = (server: TargetServer): string[] => server.logs().split("\n").filter((line) => line.length > 0);

/** What is wrong with a log, line by line; empty when it is well formed. */
function malformed(lines: string[]): string[] {
  const wrong: string[] = [];
  for (const line of lines) {
    const shown = JSON.stringify(line.slice(0, 160));
    // eslint-disable-next-line no-control-regex
    if (/[\u0000-\u0008\u000b-\u001f\u007f\u0080-\u009f]/.test(line)) wrong.push(`a control byte in ${shown}`);
    let parsed: unknown;
    try {
      parsed = JSON.parse(line);
    } catch {
      wrong.push(`not JSON: ${shown}`);
      continue;
    }
    const entry = parsed as { level?: unknown; msg?: unknown };
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) wrong.push(`not an object: ${shown}`);
    else if (typeof entry.level !== "string" || typeof entry.msg !== "string") wrong.push(`no level and message: ${shown}`);
    if (line.startsWith(FORGED) || line.startsWith("INFO")) wrong.push(`a forged line: ${shown}`);
  }
  return wrong;
}

/** Bytes to a new connection (TLS when asked), closed after a moment or by the server. */
function send(port: number, payload: string | Buffer, overTls: boolean, holdMs = 300): Promise<void> {
  return new Promise((resolve) => {
    const socket = overTls ? tls.connect({ host: "127.0.0.1", port, rejectUnauthorized: false }) : net.connect(port, "127.0.0.1");
    const done = () => {
      clearTimeout(timer);
      socket.destroy();
      resolve();
    };
    const timer = setTimeout(done, holdMs);
    socket.on("error", done);
    socket.on("close", done);
    socket.on(overTls ? "secureConnect" : "connect", () => socket.write(payload));
    socket.on("data", () => {});
  });
}

describe("the server's log cannot be written by a caller", { skip: !pgAvailable }, () => {
  const tag = uniqueTag();
  const t = `ll_t_${tag}`;
  let admin: PostgresWireClient;
  let server: TargetServer;

  before(async () => {
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${t}" (id int PRIMARY KEY, v text)`);
    await admin.query(`INSERT INTO "${t}" VALUES (1, 'a')`);
    server = await TargetServer.start({ env: { ELECTRIC_SECRET: SECRET } });
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    await admin?.query(`DROP TABLE IF EXISTS "${t}"`).catch(() => {});
    await admin?.close();
  });

  /** Runs the requests and returns the lines they added to the log. */
  async function added(run: () => Promise<unknown>): Promise<string[]> {
    const before = linesOf(server).length;
    await run();
    await sleep(400);
    return linesOf(server).slice(before);
  }

  const enc = encodeURIComponent;

  it("every line written while starting is one JSON object with a level and a message", () => {
    const lines = linesOf(server);
    assert.ok(lines.length >= 1, "the server wrote nothing while starting");
    assert.deepEqual(malformed(lines), []);
  });

  it("300 requests without the secret add no lines, whatever they hold", async () => {
    const lines = await added(async () => {
      for (let i = 0; i < 60; i++) {
        await request(server.port, `/v1/shape?${qs({ table: t, offset: "-1", secret: `wrong-${i}` })}`);
        await request(server.port, `/v1/shape?table=${enc(HOSTILE)}&offset=-1`);
        await request(server.port, `/${enc(HOSTILE)}?x=${i}`);
        await request(server.port, `/v1/query?sql=${enc(`SELECT '${HOSTILE}'`)}`, { headers: { "User-Agent": `agent ${FORGED}`, Referer: FORGED } });
        await request(server.port, `/v1/shape?table=%ZZ&offset=%00${i}`, { method: i % 2 ? "TRACE" : "POST", body: HOSTILE });
      }
    });
    assert.ok(lines.length <= MAX_LINES_FOR_A_FLOOD, `${lines.length} lines, the first: ${lines[0]?.slice(0, 300)}`);
    assert.deepEqual(malformed(lines), []);
    assert.ok(!lines.join("\n").includes("forged line"), "the request's text is in the log");
  });

  it("120 connections that are not HTTP add no lines", async () => {
    const lines = await added(async () => {
      for (let i = 0; i < 30; i++) {
        await rawRequest(server.port, `${FORGED}\r\n\r\n`, 1_000);
        await rawRequest(server.port, `GET /v1/health HTTP/1.1\r\nHost: a\r\nX-Evil: a\u0007\u001b[31mb\r\n\r\n`, 1_000);
        await rawRequest(server.port, `GET /v1/health HTTP/1.1\r\nHost: ${FORGED}\r\nX-Long: ${"h".repeat(70_000)}\r\n\r\n`, 1_000);
        await send(server.port, Buffer.from("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\u0000\u0000\u0000ÿÿÿÿÿÿ", "latin1"), false, 150);
      }
    });
    assert.ok(lines.length <= MAX_LINES_FOR_A_FLOOD, `${lines.length} lines, the first: ${lines[0]?.slice(0, 300)}`);
    assert.deepEqual(malformed(lines), []);
  });

  it("300 refused requests with the secret add no lines either", async () => {
    const lines = await added(async () => {
      for (let i = 0; i < 60; i++) {
        await request(server.port, `/v1/shape?${qs({ table: `ll_missing_${i}_${tag}`, offset: "-1", secret: SECRET })}`);
        await request(server.port, `/v1/shape?table=${enc(HOSTILE)}&offset=-1&secret=${SECRET}`);
        await request(server.port, `/v1/shape?${qs({ table: t, offset: "-1", secret: SECRET })}&where=${enc(`v = '${HOSTILE}' AND`)}`);
        await request(server.port, `/v1/query?secret=${SECRET}&sql=${enc(`SELECT '${HOSTILE}' FROM ll_missing_${i}_${tag}`)}`);
        await request(server.port, `/v1/query?secret=${SECRET}&sql=${enc(`SELECT 1 FROM "${HOSTILE}"`)}`);
      }
    });
    assert.ok(lines.length <= MAX_LINES_FOR_A_FLOOD, `${lines.length} lines, the first: ${lines[0]?.slice(0, 300)}`);
    assert.deepEqual(malformed(lines), []);
    assert.ok(!lines.join("\n").includes("forged line"), "the request's text is in the log");
  });

  it("100 clients that leave in the middle of an answer add no lines", async () => {
    const lines = await added(async () => {
      const live = `/v1/shape?${qs({ table: t, offset: "-1", secret: SECRET })}`;
      for (let i = 0; i < 50; i++) {
        await send(server.port, `GET ${live} HTTP/1.1\r\nHost: a\r\n\r\n`, false, 20);
        await send(server.port, `GET /v1/query?secret=${SECRET}&live_sse=true&sql=${enc(`SELECT id FROM "${t}"`)} HTTP/1.1\r\nHost: a\r\nAccept: text/event-stream\r\n\r\n`, false, 40);
      }
    });
    assert.ok(lines.length <= MAX_LINES_FOR_A_FLOOD, `${lines.length} lines, the first: ${lines[0]?.slice(0, 300)}`);
    assert.deepEqual(malformed(lines), []);
  });

  it("a table whose name holds a line break and an escape sequence stays inside one escaped line", async () => {
    const name = `ll "${tag}\n${FORGED}\u001b[2J\u001b[31m`;
    const quoted = `"${name.replace(/"/g, '""')}"`;
    await admin.query(`CREATE TABLE ${quoted} (id int PRIMARY KEY, "c\n${FORGED}" text)`);
    try {
      await admin.query(`INSERT INTO ${quoted} VALUES (1, 'v\n${FORGED}\u001b[31m')`);
      // The name as JSON writes it: the line break is the two characters backslash and n.
      const named = (): boolean => server.logs().includes(`${tag}\\n${FORGED}`);
      const lines = await added(async () => {
        const first = await request(server.port, `/v1/shape?table=${enc(quoted)}&offset=-1&secret=${SECRET}`);
        assert.equal(first.status, 200, first.body.slice(0, 200));
        await request(server.port, `/v1/query?secret=${SECRET}&sql=${enc(`SELECT * FROM ${quoted}`)}`);
        await admin.query(`UPDATE ${quoted} SET id = 2`);
        await admin.query(`DROP TABLE ${quoted}`);
        // The schema check that notices a dropped table runs every few seconds.
        for (const deadline = Date.now() + 15_000; Date.now() < deadline && !named(); ) await sleep(250);
      });
      // Without a line that names the table this test would check nothing.
      assert.ok(named(), `no log line names the dropped table; the lines added: ${lines.join(" ").slice(0, 400)}`);
      assert.deepEqual(malformed(lines), []);
      assert.equal((await server.health()).ok, true, "the server stopped answering");
    } finally {
      await admin.query(`DROP TABLE IF EXISTS ${quoted}`).catch(() => {});
    }
  });

  it("the whole log is still well formed, and the secret is not in it", () => {
    const lines = linesOf(server);
    assert.deepEqual(malformed(lines), []);
    assert.ok(!server.logs().includes(SECRET), "the log holds the secret");
  });
});

describe("the HTTPS port's log cannot be written by a caller", { skip: !pgAvailable || !opensslAvailable() }, () => {
  let certs: TestCertificates;
  let admin: PostgresWireClient;
  let server: TargetServer;

  before(async () => {
    certs = makeCertificates();
    admin = await openAdmin();
    server = await TargetServer.start({
      env: { ELECTRIC_SECRET: SECRET, ELECTRIC_TLS_CERT: certs.good.certPath, ELECTRIC_TLS_KEY: certs.good.keyPath },
      https: true,
    });
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    await admin?.close();
    certs?.cleanup();
  });

  it("200 failed handshakes and broken requests add no lines", async () => {
    const before = linesOf(server).length;
    for (let i = 0; i < 40; i++) {
      // Plain HTTP and plain noise to the TLS port.
      await send(server.port, `GET /v1/health HTTP/1.1\r\nHost: ${FORGED}\r\n\r\n`, false, 150);
      await send(server.port, `${FORGED}\n\u001b[31m`, false, 150);
      // The start of a handshake, then gone.
      await send(server.port, Buffer.from([0x16, 0x03, 0x01, 0x02, 0x00, 0x01, 0x00, 0x01, 0xfc, 0x03, 0x03]), false, 50);
      // A handshake, then a request that is not HTTP, and one with a hostile path.
      await send(server.port, `${FORGED}\r\n\r\n`, true, 200);
      await send(server.port, `GET /${encodeURIComponent(HOSTILE)}?secret=wrong HTTP/1.1\r\nHost: a\r\nUser-Agent: ${FORGED}\r\n\r\n`, true, 200);
    }
    await sleep(400);
    const lines = linesOf(server).slice(before);
    assert.ok(lines.length <= MAX_LINES_FOR_A_FLOOD, `${lines.length} lines, the first: ${lines[0]?.slice(0, 300)}`);
    assert.deepEqual(malformed(linesOf(server)), []);
    assert.equal((await server.health()).ok, true, "the server stopped answering");
  });
});

/** On Node the next log line ends the server with an uncaught EPIPE. Bun keeps running. */
const LOST_READER_GAP = SERVER_RUNTIME === "node" ? knownGap("#323: on Node the server exits at its next log line once the reader of its log is gone") : {};

describe("the reader of the server's log goes away", { skip: !pgAvailable }, () => {
  const tag = uniqueTag();
  const t = `ll_r_${tag}`;
  let admin: PostgresWireClient;
  let server: TargetServer;
  let follower: ShapeMirror;

  before(async () => {
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${t}" (id int PRIMARY KEY, v text)`);
    server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" } });
    follower = new ShapeMirror(() => server.port, { table: t });
    await follower.catchUp();
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    await admin?.query(`DROP TABLE IF EXISTS "${t}"`).catch(() => {});
    await admin?.close();
  });

  it("the server keeps running when the reader of its log goes away, and still reconnects to Postgres", LOST_READER_GAP, async () => {
    server.loseLogReader();
    await sleep(300);
    assert.equal(server.ended(), undefined, "the server ended as soon as the reader was gone");
    // Losing the replication connection makes the server write a warning, twice.
    for (let round = 0; round < 2; round++) {
      await rowsOf(admin, `SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name LIKE '%${server.streamId}' AND active_pid IS NOT NULL`);
      await sleep(1_500);
      assert.equal(server.ended(), undefined, `the server ended (${server.ended()}) when it had a warning to write`);
    }
    await admin.query(`INSERT INTO "${t}" VALUES (1, 'written after the reader was gone')`);
    let arrived = false;
    for (const deadline = Date.now() + 10_000; Date.now() < deadline && !arrived; await sleep(200)) {
      await follower.catchUp();
      arrived = [...follower.rows.values()].some((row) => (row as Row).v === "written after the reader was gone");
    }
    assert.ok(arrived, "the row written after the reconnect did not reach the follower");
    assert.equal(follower.refetches, 0, "the follower was made to start over");
    assert.equal((await server.health()).ok, true);
  });
});
