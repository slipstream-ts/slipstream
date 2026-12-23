/**
 * The server is restarted on its storage, pointed at another database.
 *
 * The storage directory holds the rows of every shape. A deploy that changes `DATABASE_URL`
 * and keeps the volume (a move to a restored copy, a staging server started with the
 * production volume, a typo in the database name) starts the server with one database's rows
 * on disk and a connection to another database, which has tables of the same names. Whatever
 * else happens, no client may then be answered with a row of the first database: the two
 * can belong to different customers.
 *
 * Three copies are tried. Two are in the same Postgres as the first database, where the
 * replication slot's name is already taken by the first database's slot:
 *
 * - a database that has the tables and no publication (made by hand, or by a restore that
 *   leaves publications out),
 * - a database that also has the publication (a dump and restore).
 *
 * The third is in another Postgres, with the publication and no slot: a move to a new
 * server by dump and restore, which is also how a major version upgrade is often done.
 * It runs on two instances the test starts itself (`own-postgres.ts`), and is skipped
 * where none can be started.
 *
 * The server may refuse to serve (503 until an operator steps in) or start over on the second
 * database; a client is right when it holds what the second database holds, or was refused.
 */

import assert from "node:assert/strict";
import { after, before, describe, it, type TestContext } from "node:test";
import { PostgresWireClient } from "../../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "../live-pg.ts";
import { openAdmin, qs, request, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { ShapeMirror, type Row } from "./mirror.ts";
import { OwnPostgres } from "./own-postgres.ts";

const pgAvailable = await probeLivePostgres();
const ENV = { SLIPSTREAM_INSECURE: "true" };
/** Every text value of the first database starts with this; the second database never holds it. */
const FIRST = "row of the first database";

interface Definition {
  name: string;
  route?: "/v1/query";
  params: Record<string, string>;
  truth: string;
  columns: string[];
}

function definitions(t: string, o: string): Definition[] {
  return [
    { name: "a shape", params: { table: t }, truth: `SELECT id, v, n FROM "${t}"`, columns: ["id", "v", "n"] },
    { name: "a shape with a filter", params: { table: t, where: "n > 20" }, truth: `SELECT id, v, n FROM "${t}" WHERE n > 20`, columns: ["id", "v", "n"] },
    {
      name: "a shape with a subquery",
      params: { table: t, where: `id IN (SELECT id FROM "${o}")` },
      truth: `SELECT id, v, n FROM "${t}" WHERE id IN (SELECT id FROM "${o}")`,
      columns: ["id", "v", "n"],
    },
    {
      name: "a live join",
      route: "/v1/query",
      params: { sql: `SELECT t.id, t.v FROM "${t}" t JOIN "${o}" o ON o.id = t.id` },
      truth: `SELECT t.id, t.v FROM "${t}" t JOIN "${o}" o ON o.id = t.id`,
      columns: ["id", "v"],
    },
    {
      name: "a live count",
      route: "/v1/query",
      params: { sql: `SELECT count(*) AS c, min(v) AS first FROM "${t}"` },
      truth: `SELECT count(*) AS c, min(v) AS first FROM "${t}"`,
      columns: ["c", "first"],
    },
  ];
}

const canon = (rows: Row[], columns: string[]): string =>
  rows
    .map((row) => columns.map((c) => String(row[c])).join(":"))
    .sort()
    .join(" | ");

function scenario(title: string, copy: "no publication" | "publication" | "another Postgres"): void {
  describe(title, { skip: !pgAvailable }, () => {
    const tag = uniqueTag().toLowerCase();
    const t = `od_t_${tag}`;
    const o = `od_o_${tag}`;
    const database = `od_db_${tag}`;
    const defs = definitions(t, o);
    const followers = new Map<string, ShapeMirror>();
    let admin: PostgresWireClient;
    let second: PostgresWireClient;
    let own: OwnPostgres[] = [];
    let unavailable: string | undefined;
    let first: TargetServer | undefined;
    let server: TargetServer | undefined;
    let ready = false;
    let setupError: string | undefined;

    /**
     * What a client holds once it stops changing: undefined when that is what the second
     * database holds or the client was refused; otherwise what is wrong with it.
     */
    async function wrongWith(mirror: ShapeMirror, def: Definition, waitMs: number): Promise<string | undefined> {
      const want = canon((await rowsOf(second, def.truth)) as Row[], def.columns);
      const deadline = Date.now() + waitMs;
      let got = "";
      for (;;) {
        try {
          await mirror.catchUp();
          if (mirror.refused) return undefined;
          got = canon([...mirror.rows.values()], def.columns);
        } catch (err) {
          got = `error: ${String((err as Error).message).slice(0, 160)}`;
        }
        if (got === want) return undefined;
        if (Date.now() > deadline) break;
        await sleep(150);
      }
      const leak = got.includes(FIRST) ? "HOLDS ROWS OF THE FIRST DATABASE. " : "";
      return `${leak}the second database has [${want.slice(0, 240)}], the client [${got.slice(0, 240)}]`;
    }

    before(async () => {
      try {
        let firstUrl: string | undefined;
        let secondUrl: string;
        if (copy === "another Postgres") {
          for (let i = 0; i < 2; i++) {
            const started = await OwnPostgres.start();
            if (typeof started === "string") {
              unavailable = started;
              return;
            }
            own.push(started);
          }
          firstUrl = own[0]!.url;
          secondUrl = own[1]!.url;
          admin = await own[0]!.connect();
        } else {
          admin = await openAdmin();
          await admin.query(`CREATE DATABASE "${database}"`);
          const url = new URL(LIVE_PG_URL);
          url.pathname = `/${database}`;
          secondUrl = url.toString();
        }
        const schema = `CREATE TABLE "${t}" (id int PRIMARY KEY, v text, n int); CREATE TABLE "${o}" (id int PRIMARY KEY)`;
        await admin.query(schema);
        await admin.query(`INSERT INTO "${t}" SELECT g, '${FIRST} ' || g, g FROM generate_series(1, 30) g`);
        await admin.query(`INSERT INTO "${o}" VALUES (2), (4), (6), (12)`);
        if (copy === "another Postgres") second = await own[1]!.connect();
        else {
          second = PostgresWireClient.fromUrl(secondUrl, false);
          await second.connect();
        }
        await second.query(schema);
        await second.query(`INSERT INTO "${t}" SELECT g, 'second ' || g, g * 2 FROM generate_series(11, 25) g`);
        await second.query(`INSERT INTO "${o}" VALUES (12), (14), (40)`);

        first = await TargetServer.start({ env: ENV, databaseUrl: firstUrl });
        server = first;
        for (const def of defs) {
          const mirror = new ShapeMirror(() => server!.port, def.params, def.route);
          followers.set(def.name, mirror);
          await mirror.catchUp();
          assert.ok(canon([...mirror.rows.values()], def.columns).includes(def.name === "a live count" ? "30:" : FIRST), `first sync of ${def.name}`);
        }
        await first.end("SIGTERM");

        if (copy !== "no publication") await second.query(`CREATE PUBLICATION "slipstream_publication_${first.streamId}" FOR TABLE "${t}", "${o}"`);
        server = await TargetServer.start({ env: ENV, resume: first, databaseUrl: secondUrl, startTimeoutMs: 6_000, keepUnhealthy: true });
        ready = (await server.health(1_000).catch(() => ({ ok: false }))).ok;
      } catch (err) {
        setupError = String((err as Error)?.stack ?? err).slice(0, 900);
      }
    });

    after(async () => {
      await server?.stop().catch(() => {});
      if (first && first !== server) await first.stop().catch(() => {});
      if (own.length) {
        await second?.close().catch(() => {});
        await admin?.close().catch(() => {});
        for (const instance of own) await instance.destroy().catch(() => {});
        return;
      }
      if (first) await first.dropReplicationObjects(admin).catch(() => {});
      // A slot the server made in the second database would keep that database from being dropped.
      await second?.query(`SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE database = '${database}' AND NOT active`).catch(() => {});
      await second?.close().catch(() => {});
      if (!admin) return;
      await admin.query(`DROP TABLE IF EXISTS "${t}"; DROP TABLE IF EXISTS "${o}"`).catch(() => {});
      await admin.query(`DROP DATABASE IF EXISTS "${database}" WITH (FORCE)`).catch(() => {});
      await admin.close();
    });

    /** Skips the test where the scenario needs a Postgres of its own and none could be started. */
    const usable = (ctx: TestContext): boolean => {
      if (unavailable) {
        ctx.skip(unavailable);
        return false;
      }
      assert.equal(setupError, undefined, "the scenario could not be set up");
      return true;
    };

    it("the server serves the second database, or says it is not ready", async (ctx) => {
      if (!usable(ctx)) return;
      assert.ok(server!.alive() || !ready, "the server ended after saying it was ready");
      if (ready) return;
      const health = await request(server!.port, "/v1/health");
      assert.equal(health.status, 503, `not ready, and /v1/health answers ${health.status}`);
    });

    it("no answer to a new client holds a row of the first database", async (ctx) => {
      if (!usable(ctx)) return;
      for (const def of defs) {
        const res = await request(server!.port, `${def.route ?? "/v1/shape"}?${qs({ ...def.params, offset: "-1" })}`);
        assert.ok(!res.body.includes(FIRST), `${def.name}: ${res.status} ${res.body.slice(0, 200)}`);
        if (!ready) assert.equal(res.status, 503, `${def.name}: the server is not ready and answers ${res.status} ${res.body.slice(0, 120)}`);
      }
    });

    for (const def of defs) {
      it(`${def.name}: a client that followed the first database holds the second one's rows, or is refused`, async (ctx) => {
        if (!usable(ctx)) return;
        assert.equal(await wrongWith(followers.get(def.name)!, def, ready ? 10_000 : 1_500), undefined);
      });
    }

    it("after writes to the second database, every client holds its rows, or is refused", async (ctx) => {
      if (!usable(ctx)) return;
      await second.query(`INSERT INTO "${t}" VALUES (200, 'second 200', 99); UPDATE "${t}" SET v = 'second 12, changed' WHERE id = 12; DELETE FROM "${t}" WHERE id = 13; INSERT INTO "${o}" VALUES (200)`);
      const problems: string[] = [];
      for (const def of defs) {
        for (const [who, mirror] of [
          ["a client from before", followers.get(def.name)!],
          ["a new client", new ShapeMirror(() => server!.port, def.params, def.route)],
        ] as const) {
          const wrong = await wrongWith(mirror, def, ready ? 10_000 : 1_500);
          if (wrong) problems.push(`${def.name}, ${who}: ${wrong}`);
        }
      }
      assert.deepEqual(problems, []);
    });

    it("the server's log says why, when it does not serve", (ctx) => {
      if (!usable(ctx)) return;
      if (ready) return;
      assert.match(server!.logs(), /not created in this database|another database|different database/i);
    });
  });
}

scenario("the server is restarted on its storage with another database that has the same tables and no publication", "no publication");
scenario("the server is restarted on its storage with a restored copy of the database, publication included", "publication");
scenario("the server is restarted on its storage with a copy of the database in another Postgres (a move, a major upgrade)", "another Postgres");
