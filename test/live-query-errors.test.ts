/**
 * A live query that holds a value Postgres cannot read is the request's fault, not the
 * server's (issue #313). `/v1/query` answered 500 where `/v1/shape` answers 400, and the
 * packaged client retries a 5xx for good, each time at the cost of a round of Postgres
 * queries. Now:
 *
 * - Postgres errors of class 22 (data exception, 2201B invalid regex included), 21, 42, 54
 *   and 0A are answered with 400 and the SQLSTATE, with `no-store`.
 * - The engine's own errors for the same kind of value (a jsonb cast, an invalid pattern
 *   from a row, `@>` on a value that is not jsonb) are 400 too.
 * - A query that was accepted and then meets a row it cannot read is dropped: its followers
 *   get 409 `must-refetch`, and the refetch (like any new client) gets the 400 Postgres
 *   gives for the same statement. Nothing answers 500, so nothing retries for good.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import {
  LiveQueryStream,
  PostgresWireClient,
  startElectricServer,
  type RunningElectricServer,
} from "../src/index.ts";
import { requestFaultSqlState, isTransientDatabaseError } from "../src/http/sync-protocol.ts";
import { PostgresQueryError } from "../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

describe("requestFaultSqlState", () => {
  it("names data, cardinality, syntax, limit and unsupported-feature errors, nothing else", () => {
    const pg = (code: string) => new PostgresQueryError({ C: code, M: "x" });
    for (const code of ["22P02", "22008", "2201B", "22012", "21000", "42883", "54000", "54001", "0A000"]) {
      assert.equal(requestFaultSqlState(pg(code)), code, code);
      assert.equal(isTransientDatabaseError(pg(code)), false, code);
    }
    for (const code of ["08006", "57P01", "53300", "40001", "XX000", "P0001", "23505"]) {
      assert.equal(requestFaultSqlState(pg(code)), undefined, code);
    }
    // After crossing the snapshot worker, only the message is left.
    assert.equal(
      requestFaultSqlState(new Error('Postgres query error (22P02): invalid input syntax for type uuid: ""')),
      "22P02"
    );
    assert.equal(requestFaultSqlState(new Error("invalid input syntax for type uuid")), undefined);
    assert.equal(requestFaultSqlState("22P02"), undefined);
  });
});

const pgAvailable = await probeLivePostgres();

describe("live Postgres: /v1/query answers values it cannot read with 400 (#313)", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36);
  const table = `lqe_items_${tag}`;
  const mood = `lqe_mood_${tag}`;
  const slotName = `lqe_slot_${tag}`;
  const pubName = `lqe_pub_${tag}`;
  let admin: PostgresWireClient;
  let server: RunningElectricServer;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(
      `CREATE TYPE "${mood}" AS ENUM ('happy', 'sad');
       CREATE TABLE "${table}" (
         id int PRIMARY KEY, u uuid, i int, d date, tx text, pat text,
         m "${mood}", ir int4range, j jsonb
       );
       INSERT INTO "${table}" VALUES
         (1, gen_random_uuid(), 1, '2024-01-01', '5', 'a', 'happy', '[1,5)', '{"a":1}')`
    );
    server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName: pubName,
    });
  });

  after(async () => {
    await server?.stop();
    if (admin) {
      await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
      await admin.query(`DROP TYPE IF EXISTS "${mood}"`).catch(() => {});
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  const queryUrl = (sql: string, params: string[] = [], extra: Record<string, string> = {}): string => {
    const url = new URL(`${server.url}/v1/query`);
    url.searchParams.set("sql", sql);
    url.searchParams.set("offset", "-1");
    params.forEach((p, k) => url.searchParams.set(`params[${k + 1}]`, p));
    for (const [k, v] of Object.entries(extra)) url.searchParams.set(k, v);
    return url.toString();
  };

  it("answers a value of the wrong form, a bad cast or pattern with 400 and the SQLSTATE", async () => {
    const cases: Array<[string, string[], string | undefined]> = [
      [`u = $1`, [""], "22P02"],
      [`u = 'not-a-uuid'`, [], "22P02"],
      [`i = 'x'`, [], "22P02"],
      [`d = '2024-02-30'`, [], "22008"],
      [`m = 'nope'`, [], "22P02"],
      [`m IN ('happy', 'nope')`, [], "22P02"],
      [`ir = '[5,1)'`, [], "22000"],
      // The engine reads the constant before Postgres does.
      [`j @> '{bad'`, [], undefined],
      [`tx ~ '('`, [], "2201B"],
      [`regexp_replace(tx, '(', '') = ''`, [], undefined],
      [`(SELECT x FROM (VALUES (1), (2)) v(x)) = 1`, [], undefined],
      // Postgres accepts range containment; the engine models `@>` for jsonb and arrays only.
      [`ir @> 3`, [], undefined],
    ];
    for (const [where, params, code] of cases) {
      const res = await fetch(queryUrl(`SELECT id FROM "${table}" WHERE ${where}`, params));
      const body = await res.text();
      assert.equal(res.status, 400, `${where}: ${body}`);
      assert.equal(res.headers.get("cache-control"), "no-store", where);
      if (code) assert.equal((JSON.parse(body) as { code?: string }).code, code, `${where}: ${body}`);
    }

    // The server keeps answering well-formed queries.
    const ok = await fetch(queryUrl(`SELECT id FROM "${table}" WHERE i = $1`, ["1"]));
    assert.equal(ok.status, 200, await ok.text());
  });

  it("drops an accepted query when a row arrives it cannot read: 409 to followers, then 400", async () => {
    for (const [where, badRow] of [
      // Postgres meets the value on the refetch.
      [`tx::int = 5`, `(id, tx) VALUES (2, 'abc')`],
      // The engine compiles the row's pattern first.
      [`'abc' ~ pat`, `(id, pat) VALUES (3, '(')`],
    ] as const) {
      const sql = `SELECT id FROM "${table}" WHERE ${where}`;
      const first = await fetch(queryUrl(sql));
      assert.equal(first.status, 200, `${where}: ${await first.text()}`);
      const handle = first.headers.get("electric-handle")!;
      const offset = first.headers.get("electric-offset")!;

      const live = fetch(queryUrl(sql, [], { offset, handle, live: "true" }));
      await new Promise((r) => setTimeout(r, 200));
      await admin.query(`INSERT INTO "${table}" ${badRow}`);
      const follower = await live;
      const followerBody = await follower.text();
      assert.equal(follower.status, 409, `${where}: ${followerBody}`);
      assert.match(followerBody, /must-refetch/);

      const refetch = await fetch(queryUrl(sql));
      const refetchBody = await refetch.text();
      assert.equal(refetch.status, 400, `${where}: ${refetchBody}`);
      assert.equal(refetch.headers.get("cache-control"), "no-store");

      await admin.query(`DELETE FROM "${table}" WHERE id > 1`);
    }
  });

  it("the packaged client makes one request for an empty id and stops", async () => {
    let requests = 0;
    const errors: unknown[] = [];
    const stream = new LiveQueryStream({
      url: `${server.url}/v1/query`,
      sql: `SELECT id FROM "${table}" WHERE u = $1`,
      params: [""],
      fetchClient: (input, init) => {
        requests++;
        return fetch(input, init);
      },
      onError: (err) => {
        errors.push(err);
      },
    });
    await new Promise((r) => setTimeout(r, 3000));
    stream.close();
    assert.equal(requests, 1);
    assert.equal(errors.length, 1);
  });
});
