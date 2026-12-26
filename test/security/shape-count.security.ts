/**
 * A client that creates shapes without end.
 *
 * Every distinct filter is a shape of its own, and a shape is kept in memory and on disk
 * and loaded again at startup. If nothing limits their number, one client that is allowed
 * to ask for shapes decides how much memory the server needs, now and at every later
 * start.
 *
 * The server here gets a small heap (128 MB) and a limit of 2,000 shapes, and one client
 * sends 30,000 shape requests, each with another filter, as fast as 16 connections carry
 * them. The filters are plain `column = constant`, the cheapest kind for the server, so
 * what is measured is the number alone.
 *
 * What must hold:
 *
 *   - Ordinary use is not affected: the first 500 shapes are all created.
 *   - The server is still running at the end and says it is healthy.
 *   - The limit is kept: later requests were refused (4xx or 503), or the oldest shapes
 *     were removed and their clients are told to start over (409).
 *   - A client of another table that keeps following still gets its changes.
 *   - The server starts again on the same storage, and a new client gets what Postgres
 *     holds.
 *
 * The limit is `limits.maxQueries` in `slipstream.config.ts`: a shape is kept by the same
 * engine as a live query and counts as one.
 *
 * A second, smaller scenario measures the other cost of many shapes. A filter that is a
 * plain `column = constant` is found through an index when a row changes. Any other
 * filter is evaluated for every changed row, so thousands of them on one table make
 * every transaction on it slower, and the clients of every other table wait behind it.
 * That scenario asserts only that everybody ends up with the right rows; the time is
 * printed, not judged.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { SERVER_RUNTIME, StartupFailure, TargetServer, brief, openAdmin, qs, request, rowsOf, sleep, uniqueTag } from "./harness.ts";
import { ShapeMirror, canonicalRow } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

const LIMIT = 2_000;
const HEAP_MB = 128;
const REQUESTS = 30_000;
const STORM_BUDGET_MS = 120_000;
const CONNECTIONS = 16;
const ORDINARY = 500;


interface Created {
  status: number;
  handle: string;
  offset: string;
}

const skipShapeCount = !pgAvailable ? "no Postgres" : SERVER_RUNTIME !== "node" ? "the small heap this test gives the server is a Node setting" : false;

describe("a client cannot create shapes without end", { skip: skipShapeCount }, () => {
  const tag = uniqueTag();
  const busy = `shapes_${tag}`;
  const other = `beside_${tag}`;
  const env = { SLIPSTREAM_INSECURE: "true", NODE_OPTIONS: `--max-old-space-size=${HEAP_MB}` };
  const settings = { limits: { maxQueries: LIMIT } };

  let admin: PostgresWireClient;
  let server: TargetServer;
  let again: TargetServer | undefined;
  let follower: ShapeMirror;
  let setupError: string | undefined;

  const created: Created[] = [];
  const statuses = new Map<number, number>();
  let sent = 0;
  let stormMs = 0;
  let aliveAfterStorm = false;
  let healthAfterStorm = "";
  let oldest: number[] = [];
  let followerAfterStorm: string | undefined;
  let followerStartedOver = 0;
  let restart = "";
  let newClientAfterRestart: string | undefined;

  const truthOf = async (table: string): Promise<string[]> =>
    (await rowsOf(admin, `SELECT id, n, name FROM "${table}" ORDER BY id`)).map(canonicalRow).sort();
  const difference = async (mirror: ShapeMirror, table: string, patienceMs: number): Promise<string | undefined> => {
    let last: string | undefined;
    for (const deadline = Date.now() + patienceMs; ; await sleep(250)) {
      try {
        await mirror.catchUp();
        const truth = await truthOf(table);
        const held = [...mirror.rows.values()].map(canonicalRow).sort();
        last = mirror.refused
          ? `refused: ${mirror.refused}`
          : held.length !== truth.length
            ? `${held.length} rows, Postgres holds ${truth.length}`
            : held.find((row, i) => row !== truth[i]);
      } catch (err) {
        last = `no answer: ${brief(String((err as Error).message))}`;
      }
      if (last === undefined || Date.now() > deadline) return last;
    }
  };

  before(async () => {
    try {
      admin = await openAdmin();
      for (const table of [busy, other]) {
        await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, n int NOT NULL, name text NOT NULL)`);
        await admin.query(`INSERT INTO "${table}" SELECT g, g, 'row ' || g FROM generate_series(1, 200) g`);
      }
      server = await TargetServer.start({ env, settings });
      follower = new ShapeMirror(() => server.port, { table: other });
      const start = await difference(follower, other, 10_000);
      if (start) throw new Error(`the follower's first sync differs: ${start}`);

      // The client of the other table keeps following, as a real client does. A shape nobody
      // asked for in a minute may be removed to make room, so a follower that went silent for
      // the length of the storm would lose its shape whenever the storm outlasts that minute:
      // the outcome would depend on the speed of the machine, not on the server.
      let storming = true;
      const following = (async (): Promise<void> => {
        while (storming) {
          await follower.catchUp().catch(() => {});
          await sleep(500);
        }
      })();

      // The storm: one client, another filter in every request.
      const started = Date.now();
      const worker = async (): Promise<void> => {
        while (sent < REQUESTS && Date.now() - started < STORM_BUDGET_MS && server.alive()) {
          const i = sent++;
          const res = await request(server.port, `/v1/shape?${qs({ table: busy, where: `n = ${i + 1}`, offset: "-1" })}`, { timeoutMs: 30_000 }).catch(() => undefined);
          const status = res?.status ?? 0;
          statuses.set(status, (statuses.get(status) ?? 0) + 1);
          created[i] = { status, handle: String(res?.headers["electric-handle"] ?? ""), offset: String(res?.headers["electric-offset"] ?? "") };
        }
      };
      await Promise.all(Array.from({ length: CONNECTIONS }, worker));
      stormMs = Date.now() - started;
      storming = false;
      await following;
      followerStartedOver = follower.refetches;

      aliveAfterStorm = server.alive();
      const health = await server.health(5_000).catch(() => undefined);
      healthAfterStorm = health ? (health.ok ? "ok" : `not ok: ${brief(JSON.stringify(health))}`) : "no answer";

      // What became of the oldest shapes: still served (200), or removed (409)?
      if (aliveAfterStorm) {
        for (const shape of created.slice(0, 100)) {
          if (shape.status !== 200) continue;
          const res = await request(server.port, `/v1/shape?${qs({ table: busy, where: `n = ${created.indexOf(shape) + 1}`, handle: shape.handle, offset: shape.offset })}`).catch(() => undefined);
          oldest.push(res?.status ?? 0);
        }
      }

      // A client of the other table.
      await admin.query(`UPDATE "${other}" SET name = name || ' changed' WHERE id % 10 = 0`);
      await admin.query(`INSERT INTO "${other}" VALUES (1001, 1001, 'new')`);
      followerAfterStorm = aliveAfterStorm ? await difference(follower, other, 10_000) : "the server is not running";

      // A restart on the same storage.
      if (aliveAfterStorm) await server.end("SIGTERM");
      try {
        again = await TargetServer.start({ env, settings, resume: server, startTimeoutMs: 60_000 });
        restart = "healthy";
        newClientAfterRestart = await difference(new ShapeMirror(() => again!.port, { table: other }), other, 10_000);
      } catch (err) {
        const logs = err instanceof StartupFailure ? err.logs : "";
        restart = /heap out of memory|heap limit/i.test(logs)
          ? "the server ran out of memory during startup"
          : `the server did not start: ${brief(String((err as Error).message))}`;
        newClientAfterRestart = "the server is not running";
      }
    } catch (err) {
      setupError = String((err as Error).stack ?? err);
    }
  });

  after(async () => {
    await again?.stop().catch(() => {});
    if (!again) await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    for (const table of [busy, other]) await admin?.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  const tally = (): string => [...statuses].map(([status, n]) => `${n} x ${status === 0 ? "no answer" : status}`).join(", ");

  it(`ordinary use is not affected: the first ${ORDINARY} shapes are created`, () => {
    assert.equal(setupError, undefined);
    const first = created.slice(0, ORDINARY).filter((shape) => shape?.status !== 200);
    assert.equal(first.length, 0, `${first.length} of the first ${ORDINARY} were not created, for example status ${first[0]?.status}`);
  });

  it(`the server is still running after ${REQUESTS.toLocaleString("en-US")} requests for new shapes`, (t) => {
    assert.equal(setupError, undefined);
    t.diagnostic(`${sent} requests in ${Math.round(stormMs / 1000)} s: ${tally()}`);
    assert.ok(aliveAfterStorm, `the server died after ${sent} requests (${Math.round(stormMs / 1000)} s): ${tally()}`);
  });

  it("it says it is healthy afterwards", () => {
    assert.equal(setupError, undefined);
    assert.equal(healthAfterStorm, "ok");
  });

  it(`the limit of ${LIMIT.toLocaleString("en-US")} shapes is kept: new shapes are refused, or the oldest are removed`, () => {
    assert.equal(setupError, undefined);
    const refused = [...statuses].filter(([status]) => (status >= 400 && status < 500) || status === 503).reduce((sum, [, n]) => sum + n, 0);
    const removed = oldest.filter((status) => status === 409).length;
    assert.ok(aliveAfterStorm, "the server died, so nothing was limited");
    assert.ok(refused > 0 || removed > 0, `no request was refused (${tally()}) and all of the ${oldest.length} oldest shapes are still served`);
    const errors = [...statuses].filter(([status]) => status >= 500 && status !== 503);
    assert.deepEqual(errors, [], "some requests were answered with a server error");
  });

  it("a client of another table that keeps following still gets its changes, and is not made to start over", () => {
    assert.equal(setupError, undefined);
    assert.equal(followerAfterStorm, undefined);
    assert.equal(followerStartedOver, 0, "the follower's shape was removed while it was following");
  });

  it("the server starts again on the same storage", () => {
    assert.equal(setupError, undefined);
    assert.equal(restart, "healthy");
  });

  it("after the restart a new client gets what Postgres holds", () => {
    assert.equal(setupError, undefined);
    assert.equal(newClientAfterRestart, undefined);
  });
});

const UNROUTED = 4_000;

describe("thousands of shapes whose filter no index can route", { skip: !pgAvailable }, () => {
  const tag = uniqueTag();
  const busy = `unrouted_${tag}`;
  const other = `waiting_${tag}`;
  let admin: PostgresWireClient;
  let server: TargetServer;

  before(async () => {
    admin = await openAdmin();
    for (const table of [busy, other]) {
      await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, n int NOT NULL, name text NOT NULL)`);
      await admin.query(`INSERT INTO "${table}" SELECT g, g, 'row ' || g FROM generate_series(1, 1000) g`);
    }
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    for (const table of [busy, other]) await admin?.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  it(`a 500-row transaction with ${UNROUTED.toLocaleString("en-US")} such shapes on its table: everyone gets the right rows (time printed)`, async (t) => {
    const followers = new Map([busy, other].map((table) => [table, new ShapeMirror(() => server.port, { table })]));
    const settle = async (table: string, mark: string, rows: number): Promise<number> => {
      const follower = followers.get(table)!;
      const started = performance.now();
      for (const deadline = Date.now() + 120_000; ; await sleep(20)) {
        await follower.catchUp();
        const changed = [...follower.rows.values()].filter((row) => String(row.name).endsWith(`${mark}!`)).length;
        if (changed === rows) return performance.now() - started;
        assert.ok(Date.now() < deadline, `${table}: ${changed} of ${rows} changed rows arrived in two minutes`);
      }
    };
    const round = async (mark: string): Promise<{ own: number; beside: number }> => {
      // Both followers are caught up; the other table's write is committed right after the big one.
      await admin.query(`UPDATE "${busy}" SET name = 'row ' || id || '${mark}!' WHERE id <= 500`);
      await admin.query(`UPDATE "${other}" SET name = 'row ' || id || '${mark}!' WHERE id = 1`);
      const beside = await settle(other, mark, 1);
      const own = await settle(busy, mark, 500);
      return { own: own + beside, beside };
    };
    for (const follower of followers.values()) await follower.catchUp();
    const before = await round("a");

    let next = 0;
    const wrong: string[] = [];
    await Promise.all(
      Array.from({ length: CONNECTIONS }, async () => {
        while (next < UNROUTED) {
          const i = next++;
          const res = await request(server.port, `/v1/shape?${qs({ table: busy, where: `n = ${i + 1} OR n = ${-i - 1}`, offset: "-1" })}`, { timeoutMs: 60_000 });
          if (res.status !== 200) wrong.push(`${res.status} ${brief(res.body)}`);
        }
      }),
    );
    assert.deepEqual(wrong.slice(0, 3), [], "some of the shapes were not created");
    const after = await round("b");

    t.diagnostic(
      `500-row transaction reaches its table's follower: ${Math.round(before.own)} ms with no other shapes, ${Math.round(after.own)} ms with ${UNROUTED}; ` +
        `a one-row write on another table committed right after it: ${Math.round(before.beside)} ms, then ${Math.round(after.beside)} ms`,
    );
    for (const table of [busy, other]) {
      const truth = (await rowsOf(admin, `SELECT id, n, name FROM "${table}" ORDER BY id`)).map(canonicalRow).sort();
      assert.deepEqual([...followers.get(table)!.rows.values()].map(canonicalRow).sort(), truth, `${table}: the follower differs from Postgres`);
    }
    assert.ok((await server.health(5_000)).ok, "the server is not healthy afterwards");
  });
});
