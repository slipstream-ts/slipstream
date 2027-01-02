/**
 * What the server answers must not depend on how busy the machine is.
 *
 * A small server shares its CPU: with Postgres on the same machine, with a backup that
 * runs at night, with the other tenants of a shared core. The server process then runs
 * only part of the time. Its answers may take longer. But a request that is fine on an
 * idle machine must not be refused as the client's mistake on a busy one: a client takes
 * a 4xx as final and stops, so a busy minute would end live queries until the page is
 * loaded again. "Come back later" (503 with `Retry-After`) is an honest answer; 400 is not.
 *
 * To make the machine busy in the same way on every run, the server process is stopped
 * and continued in a cycle (SIGSTOP, SIGCONT) so that it runs one part in twelve. Nothing
 * else changes: same server, same table, same requests as the idle control before it.
 *
 * Known gaps are marked with their issue and fail under SECURITY_STRICT=1.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { TargetServer, knownGap, openAdmin, qs, request, rowsOf, sleep, uniqueTag, type HttpResult } from "./harness.ts";
import { ShapeMirror, canonicalRow } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();
const linux = process.platform === "linux";

/** Rows of the table: an ordered live query over them is evaluated well inside the default time limit on an idle machine. */
const ROWS = 6_000;
/** The server runs RUN_MS out of every RUN_MS + STOPPED_MS. */
const RUN_MS = 10;
const STOPPED_MS = 110;
const QUERIES = 3;
/** Rows changed by the one transaction the followers get while the machine is busy. */
const CHANGED = 2_000;

const TIME_LIMIT_GAP =
  "the evaluation time limit counts time during which the server process did not run, so on a busy machine a query the idle server accepts is refused with 400, which a client takes as final (#373)";

/** The process and every process below it, so that a server that started a child is stopped as a whole. */
function processTree(pid: number): number[] {
  const out = [pid];
  try {
    for (const task of fs.readdirSync(`/proc/${pid}/task`)) {
      const children = fs.readFileSync(`/proc/${pid}/task/${task}/children`, "utf8").trim();
      for (const child of children ? children.split(/\s+/) : []) out.push(...processTree(Number(child)));
    }
  } catch {
    // the process is gone
  }
  return out;
}

describe("a busy machine", { skip: !pgAvailable ? "Postgres is not available" : !linux ? "stopping and continuing a process by signal is tested on Linux only" : false }, () => {
  let admin: PostgresWireClient;
  let server: TargetServer;
  const table = `sec_busy_${uniqueTag()}`;
  let cycling: Promise<void> | undefined;
  let busy = false;
  /** The texts sent while the machine was busy, asked again afterwards. */
  const askedWhileBusy: string[] = [];

  function signal(name: "SIGSTOP" | "SIGCONT"): void {
    if (!server?.pid) return;
    for (const pid of processTree(server.pid)) {
      try {
        process.kill(pid, name);
      } catch {
        // gone
      }
    }
  }

  function makeBusy(): void {
    busy = true;
    cycling = (async () => {
      while (busy) {
        signal("SIGSTOP");
        await sleep(STOPPED_MS);
        signal("SIGCONT");
        await sleep(RUN_MS);
      }
    })();
  }

  async function makeIdle(): Promise<void> {
    busy = false;
    await cycling;
    cycling = undefined;
    signal("SIGCONT");
  }

  const ordered = (n: number): string => `select id, grp, v, label, ${n} as asked from ${table} order by label`;
  const ask = (sql: string): Promise<HttpResult> =>
    request(server.port, `/v1/query?${qs({ offset: "-1", sql, sort_keys: "1" })}`, { timeoutMs: 60_000 });
  const postgresRows = async (): Promise<string[]> =>
    (await rowsOf(admin, `select id, grp, v, label from ${table}`)).map((row) => canonicalRow(row)).sort();
  const held = (mirror: ShapeMirror): string[] => [...mirror.rows.values()].map((row) => canonicalRow(row)).sort();

  before(async () => {
    admin = await openAdmin();
    await admin.query(`
      CREATE TABLE ${table} (id int PRIMARY KEY, grp int NOT NULL, v int NOT NULL, label text NOT NULL);
      INSERT INTO ${table} SELECT g, g % 100, 0, 'label number ' || lpad(g::text, 7, '0') FROM generate_series(1, ${ROWS}) g;
    `);
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" }, nodeArgs: ["--liftoff-only"] });
    const warm = await request(server.port, `/v1/query?${qs({ offset: "-1", sql: "select 1 as x" })}`);
    assert.equal(warm.status, 200, warm.body);
  });

  after(async () => {
    await makeIdle().catch(() => {});
    await server?.stop();
    await admin?.query(`DROP TABLE IF EXISTS ${table} CASCADE`).catch(() => {});
    await admin?.close();
  });

  it(`control: on the idle machine an ordered live query over ${ROWS.toLocaleString("en-US")} rows is accepted`, async () => {
    for (let n = 1; n <= QUERIES; n++) {
      const res = await ask(ordered(n));
      assert.equal(res.status, 200, `query ${n}: ${res.status} ${res.body.slice(0, 200)}`);
    }
  });

  it("while the server runs one part in twelve, the same query is accepted or the client is told to come back", knownGap(TIME_LIMIT_GAP), async (t) => {
    const refused: string[] = [];
    const took: number[] = [];
    makeBusy();
    try {
      for (let n = 1; n <= QUERIES; n++) {
        const sql = ordered(100 + n);
        askedWhileBusy.push(sql);
        const started = performance.now();
        const res = await ask(sql);
        took.push(Math.round(performance.now() - started));
        const comeBack = res.status === 503 && "retry-after" in res.headers;
        if (res.status !== 200 && !comeBack) refused.push(`query ${n}: ${res.status} ${res.body.slice(0, 160)}`);
      }
    } finally {
      await makeIdle();
    }
    t.diagnostic(`answers took ${took.join(", ")} ms`);
    assert.deepEqual(refused, []);
  });

  it("the queries asked while the machine was busy are accepted once it is idle again", async () => {
    for (const sql of askedWhileBusy.length ? askedWhileBusy : [ordered(200)]) {
      const res = await ask(sql);
      assert.equal(res.status, 200, `${res.status} ${res.body.slice(0, 200)}`);
    }
  });

  it(`while the server runs one part in twelve, a new shape gets all ${ROWS.toLocaleString("en-US")} rows`, async () => {
    const mirror = new ShapeMirror(() => server.port, { table });
    makeBusy();
    try {
      await mirror.catchUp();
    } finally {
      await makeIdle();
    }
    assert.equal(mirror.refused, undefined);
    assert.deepEqual(held(mirror), await postgresRows());
  });

  it(`followers of a shape and of a live query get a transaction that changes ${CHANGED.toLocaleString("en-US")} rows while the server runs one part in twelve`, async (t) => {
    const followers = [
      new ShapeMirror(() => server.port, { table }),
      new ShapeMirror(() => server.port, { sql: `select id, grp, v, label from ${table} order by label`, sort_keys: "1" }, "/v1/query"),
    ];
    for (const follower of followers) {
      await follower.catchUp();
      assert.equal(follower.refused, undefined);
    }
    makeBusy();
    try {
      await admin.query(`UPDATE ${table} SET v = v + 1 WHERE id <= ${CHANGED}`);
      const expected = await postgresRows();
      const started = Date.now();
      const deadline = started + 60_000;
      for (const follower of followers) {
        for (;;) {
          await follower.catchUp();
          // No answer within the client's patience is slowness, which is allowed here; any answer but 200 is not.
          const silent = follower.refused?.startsWith("0 ") ?? false;
          if ((follower.refused !== undefined && !silent) || Date.now() > deadline) break;
          if (!silent && [...follower.rows.values()].filter((row) => String(row.v) === "1").length === CHANGED) break;
          await sleep(200);
        }
      }
      t.diagnostic(`both followers held the transaction after ${Date.now() - started} ms`);
      for (const [i, follower] of followers.entries()) {
        const who = i === 0 ? "the shape's follower" : "the live query's follower";
        assert.equal(follower.refused, undefined, who);
        assert.equal(follower.refetches, 0, `${who} was made to start over`);
        assert.deepEqual(held(follower), expected, who);
      }
    } finally {
      await makeIdle();
    }
  });
});
