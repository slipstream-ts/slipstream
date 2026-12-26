/**
 * The packaged client (`src/client`) holds what Postgres holds.
 *
 * The other files in this directory read the protocol with a small reader of their own.
 * Applications use the client that ships in this package: `Shape`, `ShapeStream` and
 * `LiveQuery`. This file runs those against a real server and a real Postgres and compares
 * what they hold with what Postgres answers, after every step of:
 *
 * - random transactions (inserts, updates, deletes, key changes, rollbacks, bursts),
 * - writes while the server is stopped, and a crash,
 * - a network that fails a third of the requests in seven different ways (refused, 502,
 *   503, 429, a 200 that is not an answer, an answer cut in its first piece, and an answer
 *   or event stream cut later),
 * - a shape deleted on the server, and a truncated table,
 * - pause and resume.
 *
 * It also checks that a client never gives up on a failure that passes, and that a stopped
 * client sends nothing more.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { LiveQuery, Shape, ShapeStream, type ShapeStreamParams } from "../../src/client/index.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { brief, openAdmin, qs, request, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";
import type { Row } from "./mirror.ts";
import { differenceOf, generator, statement, type Names } from "./walk.ts";

const pgAvailable = await probeLivePostgres();

const SEED = Number(process.env.PACKAGED_CLIENT_SEED ?? 11);
const STEPS = Number(process.env.PACKAGED_CLIENT_STEPS ?? 30);
/** How long a client may take to show a step; its retry pause grows to 15 s after repeated failures. */
const PATIENCE_MS = 25_000;

interface Held {
  label: string;
  rows: () => Row[];
  error: () => Error | null;
  fatal: () => boolean;
  pause: () => void;
  resume: () => void;
  stop: () => void;
  truth: string;
}

/** Postgres' text for a value the client parsed (the comparison reads Postgres' answers as text). */
function asPostgresText(rows: readonly object[]): Row[] {
  return rows.map((row) => Object.fromEntries(Object.entries(row).map(([k, v]) => [k, v === true ? "t" : v === false ? "f" : v])) as Row);
}

/** The ways a request can fail between a client and the server. */
const FAULTS = ["refused", "bad gateway", "unavailable", "cut", "cut later", "not an answer", "too many"] as const;

describe("the packaged client holds what Postgres holds", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let server: TargetServer;
  let n: Names;
  let rand: () => number;
  const clients: Held[] = [];
  const net = { faultRate: 0, requests: 0, faults: new Map<string, number>() };
  const faultRand = generator(SEED + 1);
  let turn: Promise<unknown> = Promise.resolve();

  /** One query at a time: the admin connection does not queue them itself. */
  function ask(sql: string): Promise<Row[]> {
    const mine = turn.then(() => rowsOf(admin, sql) as Promise<Row[]>);
    turn = mine.catch(() => {});
    return mine;
  }

  /** Every client request goes through here: to whichever port the server has now, and sometimes wrong. */
  const fetchClient: typeof fetch = async (input, init) => {
    net.requests += 1;
    const url = new URL(typeof input === "string" ? input : input instanceof URL ? input.href : input.url);
    url.port = String(server.port);
    if (net.faultRate && faultRand() < net.faultRate) {
      const atOnce = FAULTS.filter((kind) => kind !== "cut later");
      const fault = atOnce[Math.floor(faultRand() * atOnce.length)]!;
      net.faults.set(fault, (net.faults.get(fault) ?? 0) + 1);
      if (fault === "refused") throw new TypeError("fetch failed");
      if (fault === "bad gateway") return new Response("<html><body>502 Bad Gateway</body></html>", { status: 502, headers: { "content-type": "text/html" } });
      if (fault === "unavailable") return new Response("upstream connect error", { status: 503, headers: { "retry-after": "0" } });
      if (fault === "too many") return new Response("slow down", { status: 429 });
      if (fault === "not an answer") return new Response("<html><body>Sign in to the network</body></html>", { status: 200, headers: { "content-type": "text/html" } });
      // "cut": the real answer, ended by an error somewhere in its first piece.
      const real = await fetch(url, init);
      if (!real.body) return real;
      const reader = real.body.getReader();
      const keep = faultRand();
      const body = new ReadableStream<Uint8Array>({
        async pull(controller) {
          const first = await reader.read().catch(() => ({ done: true, value: undefined }) as const);
          if (!first.done && first.value) controller.enqueue(first.value.slice(0, Math.floor(first.value.length * keep)));
          void reader.cancel().catch(() => {});
          controller.error(new TypeError("terminated"));
        },
      });
      return new Response(body, { status: real.status, headers: real.headers });
    }
    const real = await fetch(url, init);
    if (!net.faultRate || !real.body) return real;
    // While the network is failing, an answer that started well can still end early: after
    // any piece of it, and in the middle of that piece. This is what reaches a long-lived
    // stream of server-sent events.
    const reader = real.body.getReader();
    const body = new ReadableStream<Uint8Array>({
      async pull(controller) {
        const piece = await reader.read().catch(() => ({ done: true, value: undefined }) as const);
        if (piece.done || !piece.value) return controller.close();
        if (faultRand() < 0.12) {
          net.faults.set("cut later", (net.faults.get("cut later") ?? 0) + 1);
          controller.enqueue(piece.value.slice(0, Math.floor(piece.value.length * faultRand())));
          void reader.cancel().catch(() => {});
          return controller.error(new TypeError("terminated"));
        }
        controller.enqueue(piece.value);
      },
      cancel: () => void reader.cancel().catch(() => {}),
    });
    return new Response(body, { status: real.status, headers: real.headers });
  };

  function shape(label: string, params: ShapeStreamParams, truth: string, liveSse = false): void {
    const stream = new ShapeStream({ url: "http://127.0.0.1:1/v1/shape", params, liveSse, fetchClient });
    const held = new Shape(stream);
    clients.push({
      label: `shape, ${liveSse ? "server-sent events" : "long-poll"}: ${label}`,
      rows: () => asPostgresText(held.currentRows),
      error: () => held.error,
      fatal: () => held.isError && !stream.isUpToDate && stream.error !== null && (stream as unknown as { engine: { stoppedOnFatalError?: boolean } }).engine.stoppedOnFatalError === true,
      pause: () => stream.pause(),
      resume: () => stream.resume(),
      stop: () => stream.stop(),
      truth,
    });
  }

  function live(label: string, sql: string, liveSse = true): void {
    const query = new LiveQuery({ url: "http://127.0.0.1:1/v1/query", sql, liveSse, fetchClient });
    clients.push({
      label: `live query, ${liveSse ? "server-sent events" : "long-poll"}: ${label}`,
      rows: () => asPostgresText(query.rows),
      error: () => query.error,
      fatal: () => (query.stream as unknown as { engine: { stoppedOnFatalError?: boolean } }).engine.stoppedOnFatalError === true,
      pause: () => query.pause(),
      resume: () => query.resume(),
      stop: () => query.close(),
      truth: sql,
    });
  }

  /** Waits until every client holds what Postgres holds; returns what the others disagree about. */
  async function settle(which: Held[] = clients): Promise<string[]> {
    let pending = which;
    const last = new Map<Held, string>();
    for (const deadline = Date.now() + PATIENCE_MS; ; await sleep(50)) {
      const outcomes = await Promise.all(pending.map(async (c) => [c, differenceOf(c.rows(), await ask(c.truth))] as const));
      pending = outcomes.filter(([, d]) => d !== undefined).map(([c]) => c);
      for (const [c, d] of outcomes) if (d) last.set(c, d);
      if (!pending.length || Date.now() > deadline) break;
    }
    return pending.map((c) => `${c.label}: ${last.get(c)}${c.error() ? ` (the client's error: ${brief(String(c.error()!.message), 140)})` : ""}`);
  }

  async function transaction(): Promise<string> {
    const statements = Array.from({ length: 1 + Math.floor(rand() * 4) }, () => statement(rand, n));
    const rollback = rand() < 0.08;
    await ask("BEGIN");
    for (const sql of statements) await ask(sql);
    await ask(rollback ? "ROLLBACK" : "COMMIT");
    return `BEGIN; ${statements.join("; ")}; ${rollback ? "ROLLBACK" : "COMMIT"}`;
  }

  /** Runs steps of writes, comparing after each; returns the steps after which a client was wrong. */
  async function steps(count: number, name: string): Promise<string[]> {
    const wrong: string[] = [];
    for (let step = 1; step <= count; step++) {
      const written: string[] = [];
      for (let k = step % 6 === 0 ? 6 : 1; k > 0; k--) written.push(await transaction());
      const left = await settle();
      if (left.length) {
        wrong.push(`${name}, step ${step}: ${left.join(" | ")}. Written in that step: ${brief(written.join(" "), 400)}`);
        if (wrong.length >= 3) break;
      }
    }
    return wrong;
  }

  before(async () => {
    admin = await openAdmin();
    const tag = `${uniqueTag()}_pc`;
    n = { o: `walk_o_${tag}`, p: `walk_p_${tag}`, c: `walk_c_${tag}` };
    rand = generator(SEED);
    await admin.query(`CREATE TABLE "${n.o}" (id int PRIMARY KEY, plan text NOT NULL)`);
    await admin.query(`CREATE TABLE "${n.p}" (id int PRIMARY KEY, org_id int, active boolean NOT NULL, team int NOT NULL)`);
    await admin.query(`CREATE TABLE "${n.c}" (id int PRIMARY KEY, parent_id int, owner_id int, n int NOT NULL, label text NOT NULL DEFAULT 'l0')`);
    await admin.query(`INSERT INTO "${n.o}" SELECT g, CASE WHEN g % 2 = 0 THEN 'pro' ELSE 'free' END FROM generate_series(1, 4) g`);
    await admin.query(`INSERT INTO "${n.p}" SELECT g, CASE WHEN g % 5 = 0 THEN NULL ELSE 1 + g % 5 END, g % 3 <> 0, g % 3 FROM generate_series(1, 10) g`);
    await admin.query(`INSERT INTO "${n.c}" SELECT g, CASE WHEN g % 9 = 0 THEN NULL ELSE 1 + g % 14 END, 1 + g % 12, (g * 37) % 101, 'l' || (g % 5) FROM generate_series(1, 60) g`);
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });

    shape("a whole table", { table: n.c }, `SELECT * FROM "${n.c}"`);
    shape("a whole table", { table: n.p }, `SELECT * FROM "${n.p}"`, true);
    shape("a filter", { table: n.c, where: "n > 50" }, `SELECT * FROM "${n.c}" WHERE n > 50`, true);
    shape("a filter and a column list", { table: n.c, where: "label = 'l1'", columns: ["id", "label", "n"] }, `SELECT id, label, n FROM "${n.c}" WHERE label = 'l1'`);
    shape("a filter with a parameter", { table: n.c, where: "n > $1", params: { 1: 40 } }, `SELECT * FROM "${n.c}" WHERE n > 40`);
    shape("full rows on every change", { table: n.c, where: "owner_id < 6", replica: "full" }, `SELECT * FROM "${n.c}" WHERE owner_id < 6`, true);
    shape("a filter on another table", { table: n.c, where: `parent_id IN (SELECT id FROM "${n.p}" WHERE active)` }, `SELECT * FROM "${n.c}" WHERE parent_id IN (SELECT id FROM "${n.p}" WHERE active)`);
    shape("a filter on another table", { table: n.c, where: `parent_id IN (SELECT id FROM "${n.p}" WHERE team = 1)` }, `SELECT * FROM "${n.c}" WHERE parent_id IN (SELECT id FROM "${n.p}" WHERE team = 1)`, true);
    live("a filter", `SELECT id, n, label FROM "${n.c}" WHERE n < 30`);
    live("a join", `SELECT c.id, c.n, p.team FROM "${n.c}" c JOIN "${n.p}" p ON p.id = c.parent_id WHERE p.active`);
    live("a join", `SELECT c.id, c.label, p.org_id FROM "${n.c}" c JOIN "${n.p}" p ON p.id = c.parent_id WHERE c.n > 20`, false);
    live("grouped counts", `SELECT parent_id, count(*) AS k, sum(n) AS s FROM "${n.c}" GROUP BY parent_id`);
    live("the top rows", `SELECT id, n FROM "${n.c}" ORDER BY n DESC, id LIMIT 7`);
  });

  after(async () => {
    for (const c of clients) c.stop();
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    if (n) await admin?.query(`DROP TABLE IF EXISTS "${n.c}", "${n.p}", "${n.o}"`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  it("after the first sync", async () => {
    assert.deepEqual(await settle(), []);
  });

  it(`after each of ${STEPS} steps of random transactions`, async () => {
    assert.deepEqual(await steps(STEPS, "random writes"), []);
  });

  it("after writes made while the server was stopped", async () => {
    const down = server;
    await down.end("SIGTERM");
    const written = [await transaction(), await transaction(), await transaction()];
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" }, resume: down });
    assert.deepEqual(await settle(), [], `written while stopped: ${brief(written.join(" "), 400)}`);
    assert.deepEqual(await steps(5, "after the restart"), []);
  });

  it("after a crash of the server between writes", async () => {
    const written = [await transaction()];
    const down = server;
    await down.end("SIGKILL");
    written.push(await transaction(), await transaction());
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" }, resume: down });
    assert.deepEqual(await settle(), [], `written around the crash: ${brief(written.join(" "), 400)}`);
    assert.deepEqual(await steps(5, "after the crash"), []);
  });

  it("through a network that fails a third of the requests", async (t) => {
    net.faultRate = 0.33;
    net.faults.clear();
    let wrong: string[] = [];
    let ran = 0;
    // Until every kind of failure has happened a few times, for as long as the clients stay right.
    const enough = (): boolean => ran >= Math.max(10, Math.floor(STEPS / 3)) && FAULTS.every((fault) => (net.faults.get(fault) ?? 0) >= 3);
    try {
      for (; !wrong.length && !enough() && ran < 300; ran += 5) wrong = await steps(5, `failing network, after ${ran} steps`);
    } finally {
      net.faultRate = 0;
    }
    t.diagnostic(`${ran} steps, failures injected: ${[...net.faults].map(([fault, count]) => `${count} ${fault}`).join(", ")}`);
    assert.deepEqual(wrong, []);
    assert.ok(enough(), `the run did not exercise every kind of failure: ${JSON.stringify([...net.faults])}`);
    assert.deepEqual(await steps(3, "after the network recovered"), []);
  });

  it("after a shape is deleted on the server", async () => {
    const res = await request(server.port, `/v1/shape?${qs({ table: n.c })}`, { method: "DELETE" });
    assert.ok(res.status < 300, `DELETE /v1/shape answered ${res.status} ${brief(res.body, 120)}`);
    const written = [await transaction(), await transaction()];
    assert.deepEqual(await settle(), [], `written after the delete: ${brief(written.join(" "), 300)}`);
    assert.deepEqual(await steps(4, "after the delete"), []);
  });

  it("after the table is truncated and filled again", async () => {
    await ask(`TRUNCATE "${n.c}"`);
    assert.deepEqual(await settle(), [], "after TRUNCATE");
    await ask(`INSERT INTO "${n.c}" SELECT g, 1 + g % 14, 1 + g % 12, (g * 53) % 101, 'l' || (g % 5) FROM generate_series(1, 40) g`);
    assert.deepEqual(await settle(), [], "after the refill");
    assert.deepEqual(await steps(4, "after the truncate"), []);
  });

  it("after a pause with writes, and a resume", async () => {
    for (const c of clients) c.pause();
    await sleep(300);
    const before = net.requests;
    const written = [await transaction(), await transaction(), await transaction()];
    await sleep(1_200);
    assert.equal(net.requests - before, 0, "a paused client sent requests");
    for (const c of clients) c.resume();
    assert.deepEqual(await settle(), [], `written during the pause: ${brief(written.join(" "), 300)}`);
  });

  it("no client gave up along the way", () => {
    const gaveUp = clients.filter((c) => c.fatal()).map((c) => `${c.label}: ${brief(String(c.error()?.message), 160)}`);
    assert.deepEqual(gaveUp, []);
  });

  it("a client that starts at the end holds the same", async () => {
    const from = clients.length;
    shape("a whole table", { table: n.c }, `SELECT * FROM "${n.c}"`, true);
    shape("a filter on another table", { table: n.c, where: `parent_id IN (SELECT id FROM "${n.p}" WHERE active)` }, `SELECT * FROM "${n.c}" WHERE parent_id IN (SELECT id FROM "${n.p}" WHERE active)`);
    live("a join", `SELECT c.id, c.n, p.team FROM "${n.c}" c JOIN "${n.p}" p ON p.id = c.parent_id WHERE p.active`);
    assert.deepEqual(await settle(clients.slice(from)), []);
  });

  it("a stopped client sends nothing more", async () => {
    for (const c of clients) c.stop();
    await sleep(300);
    const before = net.requests;
    await transaction();
    await sleep(1_500);
    assert.equal(net.requests - before, 0, "requests after stop()");
  });
});
