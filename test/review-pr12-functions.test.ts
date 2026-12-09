/**
 * With an auth hook, end users write the `where` clause, so a `where` must not be
 * able to call arbitrary Postgres functions. On the PR #12 branch any `ident(args)`
 * parsed, which let a signed-in user read other tables (`query_to_xml`), change
 * settings on a pooled connection (`set_config`) or crash the server with a function
 * the in-memory evaluator does not know. The parser's function allowlist closes
 * that; these tests pin it through the hook against live Postgres.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { defineAuth } from "../src/http/auth.ts";
import {
  startElectricServer,
  type RunningElectricServer,
} from "../src/http/server.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { isChangeMessage, type ShapeLogMessage } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();

describe(
  "Auth hook against live Postgres: a client where cannot call arbitrary functions",
  { skip: !pgAvailable },
  () => {
    const tag = `${Date.now().toString(36)}${Math.floor(Math.random() * 1e4)}`;
    const schema = `rv12i_${tag}`;
    const slotName = `rv12i_slot_${tag}`;
    const publicationName = `rv12i_pub_${tag}`;
    let admin: PostgresWireClient;
    let server: RunningElectricServer;

    before(async () => {
      admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
      await admin.connect();
      await admin.query(`CREATE SCHEMA "${schema}"`);
      await admin.query(`
        CREATE TABLE "${schema}".todos (id INT PRIMARY KEY, user_id TEXT, title TEXT, done BOOL);
        INSERT INTO "${schema}".todos VALUES
          (1, 'user_alice', 'a1', false), (2, 'user_bob', 'b1', false);
        CREATE TABLE "${schema}".secrets (id INT PRIMARY KEY, token TEXT);
        INSERT INTO "${schema}".secrets VALUES (1, 'sk_live_abc');
      `);
      server = await startElectricServer({
        port: 0,
        hostname: "127.0.0.1",
        databaseUrl: LIVE_PG_URL,
        slotName,
        publicationName,
        auth: defineAuth(async ({ request }) => {
          const user = request.headers
            .get("authorization")
            ?.replace(/^Bearer\s+/i, "");
          if (!user) return Response.json({ error: "Missing token" }, { status: 401 });
          return { andWhere: { sql: "user_id = $1", params: [user] } };
        }),
      });
    });

    after(async () => {
      await server?.stop();
      if (admin) {
        await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
        await admin
          .query(`SELECT pg_drop_replication_slot('${slotName}')`)
          .catch(() => {});
        await admin
          .query(`DROP PUBLICATION IF EXISTS "${publicationName}"`)
          .catch(() => {});
        await admin.close().catch(() => {});
      }
    });

    const asAlice = { headers: { authorization: "Bearer user_alice" } };
    const liveUrl = (qs: Record<string, string>) => {
      const u = new URL(`${server.url}/v1/shape`);
      u.searchParams.set("table", `${schema}.todos`);
      u.searchParams.set("offset", "-1");
      for (const [k, v] of Object.entries(qs)) u.searchParams.set(k, v);
      return u;
    };

    it("answers 400 to functions that read data, change session settings or are unknown to the evaluator", async () => {
      const attacks = [
        // Runs a query of the caller's choice; its cast error would carry the secret.
        `query_to_xml('select token from "${schema}".secrets',true,true,'')::text::int4 = 1`,
        // Would poison the pooled snapshot connection for the next request.
        `set_config('statement_timeout','1',false) = '1'`,
        // Postgres accepts it, the in-memory evaluator does not: this used to kill
        // the process from the snapshot callback.
        `current_setting('server_version') LIKE '1%'`,
      ];
      for (const where of attacks) {
        const requests: Record<string, string>[] = [
          { where },
          { subset__where: where, subset__order_by: "id" },
        ];
        for (const qs of requests) {
          const res = await fetch(liveUrl(qs), asAlice);
          const text = await res.text();
          assert.equal(res.status, 400, `${JSON.stringify(qs)} -> ${text}`);
          assert.ok(!text.includes("sk_live_abc"), text);
        }
      }

      // The server is still up and its snapshot connections still work.
      for (let i = 0; i < 3; i++) {
        const res = await fetch(liveUrl({ where: `id < ${10 + i}` }), asAlice);
        assert.equal(res.status, 200);
        const msgs = (await res.json()) as ShapeLogMessage[];
        assert.deepEqual(
          msgs.filter(isChangeMessage).map((m) => m.value.id),
          ["1"]
        );
      }
    });
  }
);
