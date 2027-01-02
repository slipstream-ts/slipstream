/**
 * The client of one release against the server of another.
 *
 * A browser tab that is open during a deploy keeps running the client it loaded: for hours
 * or days, the previous release's client talks to the present server. And a web application
 * that ships the client is often deployed before or after the sync server, so for a while the
 * present client talks to the previous release's server. A change to what the server sends or
 * to what the client asks for has to keep both pairs working, or it breaks every open tab on
 * the day it is deployed.
 *
 * Both pairs follow shapes and live queries over long polling and server-sent events through
 * writes and a restart of the server, and have to hold what Postgres holds (an ordered live
 * query in its order), without an error.
 *
 * Needs a checkout of the previous release: `SECURITY_UPGRADE_FROM=<path to its root>`, with
 * its dependencies installed; skipped without it (see `upgrade.security.ts`, which shares
 * the variable and the CI job). A release from before the client existed is skipped too.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { after, before, describe, it, type TestContext } from "node:test";
import { pathToFileURL } from "node:url";
import * as presentClient from "../../src/client/index.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { openAdmin, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";
import type { Row } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();
const FROM = process.env.SECURITY_UPGRADE_FROM;
const skip = !pgAvailable ? "no Postgres" : !FROM ? "set SECURITY_UPGRADE_FROM to a checkout of the previous release" : false;

const WAIT_MS = 15_000;

/**
 * Ordered live queries whose order the previous release's client is allowed to lose against
 * the present server (it still has to hold the right rows). Empty unless a change to what the
 * server sends for ordering was decided on purpose: the pull request that makes it names the
 * query here ("a live query with ORDER BY and LIMIT") and says so in its description, because
 * every tab that is open during the deploy shows that query out of order until it is reloaded.
 */
const PREVIOUS_CLIENT_LOSES_ORDER: string[] = [];

/** The part of the client's interface this file uses, in the present release and the previous one. */
interface ClientModule {
  ShapeStream?: new (options: { url: string; params: Record<string, string>; liveSse?: boolean }) => { stop(): void; error: Error | null };
  Shape?: new (stream: unknown) => { currentRows: readonly object[]; error: Error | null };
  LiveQuery?: new (options: { url: string; sql: string; liveSse?: boolean }) => { rows: readonly object[]; error: Error | null; close(): void };
}

interface Following {
  label: string;
  rows: () => readonly object[];
  error: () => Error | null;
  stop: () => void;
  truth: string;
  columns: string[];
  /** The rows are compared in the order the client holds them. */
  ordered: boolean;
}

const text = (value: unknown): string => (value === true ? "t" : value === false ? "f" : value === null || value === undefined ? "NULL" : String(value));

function canon(rows: readonly object[], columns: string[], ordered: boolean): string {
  const lines = rows.map((row) => columns.map((c) => text((row as Row)[c])).join(":"));
  return (ordered ? lines : lines.sort()).join(" | ");
}

function pair(title: string, which: "previous client, present server" | "present client, previous server"): void {
  describe(title, { skip }, () => {
    const tag = uniqueTag();
    const t = `cv_t_${tag}`;
    const o = `cv_o_${tag}`;
    const following: Following[] = [];
    let admin: PostgresWireClient;
    let server: TargetServer | undefined;
    let noClient: string | undefined;
    let setupError: string | undefined;
    const serverRoot = which === "present client, previous server" ? FROM : undefined;

    function follow(client: ClientModule, origin: () => string): void {
      const shape = (label: string, params: Record<string, string>, truth: string, columns: string[], liveSse: boolean): void => {
        const stream = new client.ShapeStream!({ url: `${origin()}/v1/shape`, params, liveSse });
        const held = new client.Shape!(stream);
        following.push({ label: `${label}, ${liveSse ? "server-sent events" : "long polling"}`, rows: () => held.currentRows, error: () => held.error, stop: () => stream.stop(), truth, columns, ordered: false });
      };
      const live = (label: string, sql: string, columns: string[], liveSse: boolean, ordered = false): void => {
        const query = new client.LiveQuery!({ url: `${origin()}/v1/query`, sql, liveSse });
        const inOrder = ordered && !(which === "previous client, present server" && PREVIOUS_CLIENT_LOSES_ORDER.includes(label));
        following.push({ label: `${label}, ${liveSse ? "server-sent events" : "long polling"}`, rows: () => query.rows, error: () => query.error, stop: () => query.close(), truth: sql, columns, ordered: inOrder });
      };
      for (const liveSse of [false, true]) {
        shape("a shape", { table: t }, `SELECT id, v, n, ok FROM "${t}"`, ["id", "v", "n", "ok"], liveSse);
        shape("a shape with a filter and a column list", { table: t, where: "n > 10", columns: "id,n" }, `SELECT id, n FROM "${t}" WHERE n > 10`, ["id", "n"], liveSse);
        shape("a shape with a subquery", { table: t, where: `id IN (SELECT id FROM "${o}")` }, `SELECT id, v, n, ok FROM "${t}" WHERE id IN (SELECT id FROM "${o}")`, ["id", "v", "n", "ok"], liveSse);
        if (!client.LiveQuery) continue;
        live("a live join", `SELECT t.id, t.v, o.w FROM "${t}" t JOIN "${o}" o ON o.id = t.id`, ["id", "v", "w"], liveSse);
        live("a live count by group", `SELECT ok, count(*) AS c, sum(n) AS s FROM "${t}" GROUP BY ok`, ["ok", "c", "s"], liveSse);
        live("a live query with ORDER BY and LIMIT", `SELECT id, n FROM "${t}" ORDER BY n DESC, id LIMIT 6`, ["id", "n"], liveSse, true);
      }
    }

    /** Waits until every client holds what Postgres holds; returns those that do not. */
    async function settle(): Promise<string[]> {
      let wrong: string[] = [];
      for (const deadline = Date.now() + WAIT_MS; ; await sleep(100)) {
        wrong = [];
        for (const f of following) {
          const want = canon((await rowsOf(admin, f.truth)) as Row[], f.columns, f.ordered);
          const got = canon(f.rows(), f.columns, f.ordered);
          if (got !== want) wrong.push(`${f.label}: Postgres has [${want.slice(0, 200)}], the client [${got.slice(0, 200)}]${f.error() ? `, its error: ${String(f.error()!.message).slice(0, 160)}` : ""}`);
        }
        if (!wrong.length || Date.now() > deadline) return wrong;
      }
    }

    async function write(step: number): Promise<void> {
      await admin.query(`INSERT INTO "${t}" VALUES (${100 + step}, 'new ${step}', ${60 + step}, true), (${200 + step}, NULL, ${step}, false)`);
      await admin.query(`UPDATE "${t}" SET v = 'changed ${step}', n = n + 40, ok = NOT ok WHERE id IN (${step}, ${step + 10})`);
      await admin.query(`DELETE FROM "${t}" WHERE id = ${20 + step}`);
      await admin.query(`INSERT INTO "${o}" VALUES (${100 + step}, 'w ${step}'); DELETE FROM "${o}" WHERE id = ${step * 2}`);
    }

    before(async () => {
      try {
        const entry = path.join(FROM!, "src/client/index.ts");
        assert.ok(fs.existsSync(path.join(FROM!, "src/cli.ts")), `SECURITY_UPGRADE_FROM (${FROM}) is not a checkout of this repository`);
        let client: ClientModule = presentClient as unknown as ClientModule;
        if (which === "previous client, present server") {
          if (!fs.existsSync(entry)) {
            noClient = "the previous release has no packaged client";
            return;
          }
          client = (await import(pathToFileURL(entry).href)) as ClientModule;
          if (!client.ShapeStream || !client.Shape) {
            noClient = "the previous release's client has no ShapeStream and Shape";
            return;
          }
        }
        admin = await openAdmin();
        await admin.query(`CREATE TABLE "${t}" (id int PRIMARY KEY, v text, n int, ok boolean); CREATE TABLE "${o}" (id int PRIMARY KEY, w text)`);
        await admin.query(`INSERT INTO "${t}" SELECT g, 'v' || g, g, g % 3 = 0 FROM generate_series(1, 30) g`);
        await admin.query(`INSERT INTO "${o}" SELECT g * 2, 'w' || g FROM generate_series(1, 6) g`);
        server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" }, root: serverRoot });
        follow(client, () => `http://127.0.0.1:${server!.port}`);
      } catch (err) {
        setupError = String((err as Error)?.stack ?? err).slice(0, 900);
      }
    });

    after(async () => {
      for (const f of following) {
        try {
          f.stop();
        } catch {
          // A client that failed to start has nothing to stop.
        }
      }
      if (!admin) return;
      await server?.stop().catch(() => {});
      await server?.dropReplicationObjects(admin).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS "${t}"; DROP TABLE IF EXISTS "${o}"`).catch(() => {});
      await admin.close();
    });

    const usable = (ctx: TestContext): boolean => {
      if (noClient) {
        ctx.skip(noClient);
        return false;
      }
      assert.equal(setupError, undefined, "the scenario could not be set up");
      return true;
    };

    it("every client holds what Postgres holds after the first sync", async (ctx) => {
      if (!usable(ctx)) return;
      assert.deepEqual(await settle(), []);
    });

    it("after inserts, updates and deletes", async (ctx) => {
      if (!usable(ctx)) return;
      await write(1);
      assert.deepEqual(await settle(), []);
      await write(2);
      assert.deepEqual(await settle(), []);
    });

    it("after the server was stopped, rows changed, and it started again", async (ctx) => {
      if (!usable(ctx)) return;
      const stopped = server!;
      await stopped.end("SIGTERM");
      await write(3);
      server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" }, resume: stopped, root: serverRoot });
      assert.deepEqual(await settle(), []);
      await write(4);
      assert.deepEqual(await settle(), []);
    });

    it("no client reported an error", (ctx) => {
      if (!usable(ctx)) return;
      assert.deepEqual(
        following.filter((f) => f.error()).map((f) => `${f.label}: ${String(f.error()!.message).slice(0, 200)}`),
        []
      );
    });
  });
}

pair("an open tab keeps the previous release's client: it follows the present server", "previous client, present server");
pair("the application ships the present client first: it follows the previous release's server", "present client, previous server");
