/**
 * A deploy of this version onto the storage of the release before it.
 *
 * "Zero-downtime deploys" is one of the project's promises: the shape state on disk is kept
 * across restarts so that clients resume where they were and are not all made to start over.
 * Every other restart test here stops and starts the same code. This file starts an older
 * release, lets clients follow shapes and live queries on it, stops it (cleanly, and by a
 * kill), writes rows while nothing runs, and starts the present code on the same storage
 * directory and replication slot. A third round is a rolling deploy: the present code starts
 * while the older release still serves, and takes over when that one stops. A fourth takes the
 * deploy back: the older release starts again on the storage the present code used. Then, per
 * shape and live query:
 *
 * - the present server starts at all,
 * - a client that followed before holds what Postgres holds, with the rows written while
 *   the server was down,
 * - it was not made to start over, and no row it held was sent to it again,
 * - the same for a client that was already behind when the older server stopped,
 * - a new client gets what Postgres holds,
 * - changes made after the upgrade arrive.
 *
 * A change that alters what is stored may have to make clients start over on purpose. Then
 * list the definitions it affects in `STARTS_OVER_ON_UPGRADE` below, in the same pull request,
 * so that the cost of deploying it is a visible line in the diff.
 *
 * Needs a checkout of the release to upgrade from: `SECURITY_UPGRADE_FROM=<path to its root>`,
 * with its dependencies installed. `SECURITY_UPGRADE_FROM_RUNTIME=bun` (or `node`) runs that
 * older server on another runtime than the present one, for a deploy that changes the runtime
 * (the path may then be this checkout itself). Without the variable the file is skipped. CI checks out
 * the commit named in `extended-tests.yml`.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { openAdmin, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { ShapeMirror, type Row } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();
const FROM = process.env.SECURITY_UPGRADE_FROM;
/** The runtime of the older server, when the deploy also changes the runtime: `node` or `bun`. */
const FROM_RUNTIME = process.env.SECURITY_UPGRADE_FROM_RUNTIME;
const skip = !pgAvailable ? "no Postgres" : !FROM ? "set SECURITY_UPGRADE_FROM to a checkout of the release to upgrade from" : false;

/** Names of definitions (see `definitions`) that a deploy is meant to make start over. */
const STARTS_OVER_ON_UPGRADE: string[] = [];

const WAIT_MS = 10_000;

type Admin = Awaited<ReturnType<typeof openAdmin>>;

interface Definition {
  name: string;
  route: "/v1/shape" | "/v1/query";
  params: Record<string, string>;
  truth: string;
  columns: string[];
}

function definitions(t: string, o: string, k: string): Definition[] {
  const shape = (name: string, params: Record<string, string>, truth: string, columns = ["id", "v", "n"]): Definition => ({
    name,
    route: "/v1/shape",
    params: { table: t, ...params },
    truth,
    columns,
  });
  const live = (name: string, sql: string, columns: string[], truth = sql): Definition => ({ name, route: "/v1/query", params: { sql }, truth, columns });
  return [
    shape("a shape", {}, `SELECT id, v, n FROM "${t}"`),
    shape("a shape with a filter", { where: "n > 5" }, `SELECT id, v, n FROM "${t}" WHERE n > 5`),
    shape("a shape with a column list", { columns: "id,n" }, `SELECT id, n FROM "${t}"`, ["id", "n"]),
    shape("a shape with full rows on change", { replica: "full", where: "n < 20" }, `SELECT id, v, n FROM "${t}" WHERE n < 20`),
    { name: "a shape on a table without a primary key", route: "/v1/shape", params: { table: k }, truth: `SELECT a, b, c::text AS c FROM "${k}"`, columns: ["a", "b", "c"] },
    shape("a shape with a subquery", { where: `id IN (SELECT id FROM "${o}")` }, `SELECT id, v, n FROM "${t}" WHERE id IN (SELECT id FROM "${o}")`),
    live("a live join", `SELECT t.id, t.v FROM "${t}" t JOIN "${o}" o ON o.id = t.id`, ["id", "v"]),
    live("a live count", `SELECT count(*) AS c, sum(n) AS s FROM "${t}" WHERE n > 3`, ["c", "s"]),
    live("a live query with ORDER BY and LIMIT", `SELECT id, n FROM "${t}" ORDER BY n DESC, id LIMIT 5`, ["id", "n"], `SELECT id, n FROM (SELECT id, n FROM "${t}" ORDER BY n DESC, id LIMIT 5) q`),
  ];
}

const canon = (rows: Row[], columns: string[]): string =>
  rows
    .map((row) => columns.map((c) => String(row[c])).join(":"))
    .sort()
    .join(" ");

/** How long the present code may take to serve after the older server stopped beside it. */
const TAKEOVER_LIMIT_MS = 10_000;

/**
 * `SIGTERM` and `SIGKILL`: the older server is ended that way, rows change while nothing
 * runs, the present code starts. `rolling`: the present code starts while the older server
 * still serves (as on a shared volume), then the older one is stopped with writes on its heels.
 * `rollback`: the deploy is taken back: the present code serves the clients for a while on the
 * older server's storage, is stopped, and the older release starts again on what it left.
 */
function scenario(title: string, how: "SIGTERM" | "SIGKILL" | "rolling" | "rollback"): void {
  describe(title, { skip }, () => {
    const tag = uniqueTag();
    const t = `up_t_${tag}`;
    const o = `up_o_${tag}`;
    const k = `up_k_${tag}`;
    const defs = definitions(t, o, k);
    const followers = new Map<string, ShapeMirror>();
    /** Clients that synced once on the older release and did not ask again before it stopped. */
    const behind = new Map<string, ShapeMirror>();
    /** What each follower held, and how often it had started over, when the old server stopped. */
    const atStop = new Map<string, { refetches: number; repeats: number }>();
    let admin: Admin;
    let server: TargetServer;
    /** The older server, once another one serves: the storage directory is its own. */
    let older: TargetServer | undefined;
    let startFailure: string | undefined;

    /** Waits until the mirror holds what the query answers; returns the difference, or undefined. */
    async function difference(mirror: ShapeMirror, def: Definition): Promise<string | undefined> {
      const want = canon((await rowsOf(admin, def.truth)) as Row[], def.columns);
      const deadline = Date.now() + WAIT_MS;
      for (;;) {
        let got: string;
        try {
          await mirror.catchUp();
          got = mirror.refused ? `refused: ${mirror.refused}` : canon([...mirror.rows.values()], def.columns);
        } catch (err) {
          got = `error: ${String((err as Error).message).slice(0, 160)}`;
        }
        if (got === want) return undefined;
        if (Date.now() > deadline) return `Postgres has [${want.slice(0, 300)}], the client [${got.slice(0, 300)}]`;
        await sleep(150);
      }
    }

    async function write(step: number): Promise<void> {
      await admin.query(`INSERT INTO "${t}" VALUES (${100 + step}, 'new ${step}', ${40 + step})`);
      await admin.query(`UPDATE "${t}" SET v = 'changed ${step}', n = n + 1 WHERE id IN (2, 7)`);
      await admin.query(`DELETE FROM "${t}" WHERE id = ${10 + step}`);
      await admin.query(`INSERT INTO "${o}" VALUES (${20 + step})`);
      await admin.query(`DELETE FROM "${o}" WHERE id = ${step === 1 ? 4 : step === 2 ? 6 : 21}`);
      await admin.query(`INSERT INTO "${k}" VALUES (${100 + step}, 'new ${step}', 7.25)`);
      await admin.query(`UPDATE "${k}" SET b = 'changed ${step}' WHERE a = 2`);
      await admin.query(`DELETE FROM "${k}" WHERE a = ${4 + step}`);
    }

    before(async () => {
      assert.ok(fs.existsSync(path.join(FROM!, "src/cli.ts")), `SECURITY_UPGRADE_FROM (${FROM}) is not a checkout of this repository`);
      admin = await openAdmin();
      await admin.query(`CREATE TABLE "${t}" (id int PRIMARY KEY, v text, n int)`);
      await admin.query(`INSERT INTO "${t}" SELECT g, 'v' || g, g FROM generate_series(1, 30) g`);
      await admin.query(`CREATE TABLE "${o}" (id int PRIMARY KEY)`);
      await admin.query(`INSERT INTO "${o}" VALUES (2), (4), (6)`);
      await admin.query(`CREATE TABLE "${k}" (a int, b text, c numeric(10,2))`);
      await admin.query(`ALTER TABLE "${k}" REPLICA IDENTITY FULL`);
      // Rows 9 to 12 hold a number that ends in a zero and are never written again: on main
      // a later write to such a row of a table without a key is lost (issue 318).
      await admin.query(`INSERT INTO "${k}" SELECT g, 'k' || g, CASE WHEN g >= 9 THEN g + 0.5 ELSE g + 0.25 END FROM generate_series(1, 12) g`);

      // The older release: clients follow, rows change, the clients catch up.
      server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" }, root: FROM, runtime: FROM_RUNTIME });
      for (const def of defs) {
        const mirror = new ShapeMirror(() => server.port, def.params, def.route);
        followers.set(def.name, mirror);
        assert.equal(await difference(mirror, def), undefined, `on the older release, at first sync, ${def.name}`);
        const late = new ShapeMirror(() => server.port, def.params, def.route);
        behind.set(def.name, late);
        assert.equal(await difference(late, def), undefined, `on the older release, at first sync, a second client of ${def.name}`);
      }
      await write(1);
      for (const def of defs) {
        const mirror = followers.get(def.name)!;
        assert.equal(await difference(mirror, def), undefined, `on the older release, after writes, ${def.name}`);
        atStop.set(def.name, { refetches: mirror.refetches, repeats: mirror.repeatedInserts.length });
      }

      older = server;
      try {
        if (how === "rolling") {
          // The present code starts beside the older server and waits; the older one is
          // stopped, with writes on its heels, and the present code takes over.
          const next = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true", ...older.namesToKeep() }, beside: older, startTimeoutMs: 3_000, keepUnhealthy: true });
          server = next;
          await older.end("SIGTERM");
          await write(2);
          const deadline = Date.now() + TAKEOVER_LIMIT_MS;
          while (!(await next.health(1_000).catch(() => ({ ok: false }))).ok) {
            if (!next.alive()) throw new Error(`the present server ended while taking over:\n${next.logs().slice(-1_200)}`);
            if (Date.now() > deadline) throw new Error(`the present server was not ready ${TAKEOVER_LIMIT_MS / 1000} s after the older one stopped:\n${next.logs().slice(-1_200)}`);
            await sleep(100);
          }
        } else {
          // Stop it, change rows while nothing runs, start the present code on what it left.
          await older.end(how === "rollback" ? "SIGTERM" : how);
          await write(2);
          server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true", ...older.namesToKeep() }, resume: older });
          if (how === "rollback") {
            // The present code serves every client, then the deploy is taken back.
            for (const def of defs) {
              const diff = await difference(followers.get(def.name)!, def);
              if (diff) throw new Error(`on the present code, before the rollback, ${def.name}: ${diff}`);
            }
            await server.end("SIGTERM");
            await write(4);
            server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" }, resume: older, root: FROM, runtime: FROM_RUNTIME });
          }
        }
      } catch (err) {
        startFailure = String((err as Error).message).slice(0, 1_500);
      }
    });

    after(async () => {
      if (!admin) return;
      await server?.stop().catch(() => {});
      if (older && older !== server) await older.stop().catch(() => {});
      await (older ?? server)?.dropReplicationObjects(admin).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS "${t}"`);
      await admin.query(`DROP TABLE IF EXISTS "${o}"`);
      await admin.query(`DROP TABLE IF EXISTS "${k}"`);
      await admin.close();
    });

    it(how === "rollback" ? "the present server starts on the older release's storage, and the older release on what the present one left" : "the present server starts on the older release's storage", () => {
      assert.equal(startFailure, undefined);
    });

    for (const def of defs) {
      it(`${def.name}: a client that followed before holds what Postgres holds`, async (ctx) => {
        if (startFailure) return ctx.skip("the server did not start");
        assert.equal(await difference(followers.get(def.name)!, def), undefined);
      });

      it(`${def.name}: that client was not made to start over, and got no row twice`, (ctx) => {
        if (startFailure) return ctx.skip("the server did not start");
        const mirror = followers.get(def.name)!;
        const was = atStop.get(def.name)!;
        const startedOver = mirror.refetches - was.refetches;
        if (STARTS_OVER_ON_UPGRADE.includes(def.name)) {
          assert.ok(startedOver > 0, "listed in STARTS_OVER_ON_UPGRADE, and the client was not made to start over: take it off the list");
          return;
        }
        assert.equal(startedOver, 0, "the deploy made this client start over; if that is meant, list the definition in STARTS_OVER_ON_UPGRADE");
        assert.deepEqual(mirror.repeatedInserts.slice(was.repeats), [], "rows the client held were sent to it again as inserts");
      });

      it(`${def.name}: a client that was behind when the older server stopped catches up without starting over`, async (ctx) => {
        if (startFailure) return ctx.skip("the server did not start");
        const mirror = behind.get(def.name)!;
        const before = mirror.refetches;
        assert.equal(await difference(mirror, def), undefined);
        if (STARTS_OVER_ON_UPGRADE.includes(def.name)) return;
        assert.equal(mirror.refetches - before, 0, "the deploy made this client start over; if that is meant, list the definition in STARTS_OVER_ON_UPGRADE");
        assert.deepEqual(mirror.repeatedInserts, [], "rows the client held were sent to it again as inserts");
      });

      it(`${def.name}: a new client gets what Postgres holds`, async (ctx) => {
        if (startFailure) return ctx.skip("the server did not start");
        assert.equal(await difference(new ShapeMirror(() => server.port, def.params, def.route), def), undefined);
      });
    }

    it("changes made after the upgrade reach every client", async (ctx) => {
      if (startFailure) return ctx.skip("the server did not start");
      await write(3);
      const problems: string[] = [];
      for (const def of defs) {
        const diff = await difference(followers.get(def.name)!, def);
        if (diff) problems.push(`${def.name}: ${diff}`);
      }
      assert.deepEqual(problems, []);
    });
  });
}

scenario("a deploy onto the storage of the release before it, after a clean stop", "SIGTERM");
scenario("a deploy onto the storage of the release before it, after the older server was killed", "SIGKILL");
scenario("a rolling deploy: the present code starts beside the release before it, which is then stopped", "rolling");
scenario("a deploy that is taken back: the release before it starts again on the storage the present code used", "rollback");
