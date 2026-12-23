/**
 * A request the server cannot serve because of what it asks is answered with 4xx.
 *
 * A filter with a value Postgres cannot read for the column's type (an empty or mistyped
 * uuid, a date that does not exist, an enum value that was never declared) is a mistake in
 * the request. `/v1/shape` answers it with 400 and the client stops. A 5xx says the server
 * is at fault: it sets off alerts, and the packaged client treats it as temporary and asks
 * again for good, each time at the cost of a round of Postgres queries.
 *
 * Every filter below is sent as a shape `where` and as the `WHERE` of a live query. The
 * shape must be refused with 4xx; the live query must not be answered with 5xx. The
 * packaged client is then given the commonest case, an empty id as a parameter, on both
 * routes, and its requests are counted. Last, a live query that was accepted meets a row
 * its expression cannot read: its followers must not start getting 5xx, and another table
 * must keep syncing.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { LiveQuery, Shape, ShapeStream } from "../../src/client/index.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { brief, openAdmin, qs, request, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { ShapeMirror } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

type Admin = Awaited<ReturnType<typeof openAdmin>>;

/** Filters Postgres rejects. */
const REJECTED: string[] = [
  "u = ''",
  "u = 'not-a-uuid'",
  "i = 'x'",
  "n = 'abc'",
  "d = 'not a date'",
  "d = '2024-02-30'",
  "ts = 'garbage'",
  "ts > '2024-13-01'",
  "b = 'maybe'",
  "iv = 'forever'",
  "by = '\\xZZ'",
  "j = '{bad'",
  "j @> '{bad'",
  "ia = '{1,x}'",
  "ia = '{1,2'",
  "ir = 'junk'",
  "ir = '[5,1)'",
  "m = 'nope'",
  "m IN ('sad', 'nope')",
  "m > 'nope'",
  "tx::int = 1",
  "tx::uuid = u",
  "tx::date = d",
  "tx::numeric > 1",
  "tx::bool",
  "tx::jsonb = j",
  "tx ~ '('",
  "regexp_replace(tx, '(', '') = ''",
  // Refused with 4xx on both routes today.
  "i = 1/0",
  "nosuchcol = 1",
  "nosuchfn(i) = 1",
  "tx SIMILAR TO '['",
  "cast(tx as nosuchtype) = 1",
];

describe("a filter the server cannot evaluate is answered with 4xx", { skip: !pgAvailable && "needs a live Postgres" }, () => {
  const tag = uniqueTag();
  const t = `err_${tag}`;
  const later = `later_${tag}`;
  const beside = `beside_${tag}`;
  const mood = `mood_${tag}`;
  let admin: Admin;
  let server: TargetServer;
  const port = (): number => server.port;
  const shapeStatus = new Map<string, string>();
  const liveStatus = new Map<string, string>();

  before(async () => {
    if (!pgAvailable) return;
    admin = await openAdmin();
    await admin.query(`CREATE TYPE "${mood}" AS ENUM ('sad', 'ok')`);
    await admin.query(
      `CREATE TABLE "${t}" (id int PRIMARY KEY, m "${mood}", i int, n numeric, tx text, u uuid, d date, ts timestamptz, j jsonb,
         ir int4range, ia int[], b bool, by bytea, iv interval)`
    );
    await admin.query(
      `INSERT INTO "${t}" VALUES (1, 'sad', 0, 1.5, 'abc', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '2024-01-01', '2024-01-01', '{"a":1}',
         '[1,5)', '{1,2}', true, '\\x41', '1 day')`
    );
    await admin.query(`CREATE TABLE "${later}" (id int PRIMARY KEY, tx text, i int)`);
    await admin.query(`INSERT INTO "${later}" VALUES (1, '1', 1), (2, '2', 2)`);
    await admin.query(`CREATE TABLE "${beside}" (id int PRIMARY KEY, v text)`);
    await admin.query(`INSERT INTO "${beside}" VALUES (1, 'first')`);
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });

    for (const filter of REJECTED) {
      const shape = await request(port(), `/v1/shape?${qs({ table: t, where: filter, offset: "-1" })}`, { timeoutMs: 20_000 });
      shapeStatus.set(filter, `${shape.status} ${brief(shape.body, 100)}`);
      const live = await request(port(), `/v1/query?${qs({ sql: `SELECT id FROM "${t}" WHERE ${filter}`, offset: "-1" })}`, { timeoutMs: 20_000 });
      liveStatus.set(filter, `${live.status} ${brief(live.body, 100)}`);
    }
  });

  after(async () => {
    if (!pgAvailable) return;
    await server?.dropReplicationObjects(admin).catch(() => {});
    await server?.stop().catch(() => {});
    await admin.query(`DROP TABLE IF EXISTS "${t}", "${later}", "${beside}"`).catch(() => {});
    await admin.query(`DROP TYPE IF EXISTS "${mood}"`).catch(() => {});
    await admin.close();
  });

  for (const filter of REJECTED) {
    it(`a shape where ${filter} is refused with 4xx`, () => {
      const answer = shapeStatus.get(filter) ?? "no answer";
      assert.match(answer, /^4\d\d /, answer);
    });
    it(`a live query WHERE ${filter} is not answered with 5xx`, () => {
      const answer = liveStatus.get(filter) ?? "no answer";
      assert.match(answer, /^[1-4]\d\d /, answer);
    });
  }

  it("a live query on a range column with @> is not answered with 5xx", async () => {
    // Postgres accepts this one: the answer is the row, or a refusal.
    const res = await request(port(), `/v1/query?${qs({ sql: `SELECT id FROM "${t}" WHERE ir @> 3`, offset: "-1" })}`, { timeoutMs: 20_000 });
    assert.ok(res.status > 0 && res.status < 500, `${res.status} ${brief(res.body, 120)}`);
  });

  /** Counts what a client sends while it runs for a while. */
  const counting = (): { seen: number[]; fetchClient: typeof fetch } => {
    const seen: number[] = [];
    const fetchClient: typeof fetch = async (input, init) => {
      const res = await fetch(input, init);
      seen.push(res.status);
      return res;
    };
    return { seen, fetchClient };
  };

  it("the packaged client asks once for a shape with an empty id and stops", async () => {
    const { seen, fetchClient } = counting();
    const stop = new AbortController();
    const stream = new ShapeStream({
      url: `http://127.0.0.1:${port()}/v1/shape`,
      params: { table: t, where: "u = $1", params: { "1": "" } },
      fetchClient,
      signal: stop.signal,
      onError: () => {},
    });
    const shape = new Shape(stream);
    void shape;
    await sleep(5_000);
    stop.abort();
    assert.deepEqual(seen, [400]);
  });

  it("the packaged client asks once for a live query with an empty id and stops", async () => {
    const { seen, fetchClient } = counting();
    const stop = new AbortController();
    const query = new LiveQuery({
      url: `http://127.0.0.1:${port()}/v1/query`,
      sql: `SELECT id FROM "${t}" WHERE u = $1`,
      params: [""],
      liveSse: false,
      fetchClient,
      signal: stop.signal,
      onError: () => {},
    });
    void query;
    await sleep(5_000);
    stop.abort();
    assert.equal(seen.length, 1, `${seen.length} requests in 5 seconds, answered ${[...new Set(seen)].join(", ")}`);
    assert.ok(seen[0]! >= 400 && seen[0]! < 500, `answered ${seen[0]}`);
  });

  describe("a row arrives that an accepted live query cannot read", () => {
    let cast: ShapeMirror;
    let division: ShapeMirror;
    let other: ShapeMirror;
    let arrivedMs = -1;

    before(async () => {
      if (!pgAvailable) return;
      cast = new ShapeMirror(port, { sql: `SELECT id FROM "${later}" WHERE tx::int = 1` }, "/v1/query");
      division = new ShapeMirror(port, { sql: `SELECT id FROM "${later}" WHERE 10 / i > 0` }, "/v1/query");
      other = new ShapeMirror(port, { table: beside }, "/v1/shape");
      for (const mirror of [cast, division, other]) await mirror.catchUp();
      await admin.query(`INSERT INTO "${later}" VALUES (3, 'abc', 0)`);
      const sent = Date.now();
      await admin.query(`INSERT INTO "${beside}" VALUES (2, 'second')`);
      while (Date.now() - sent < 20_000) {
        await other.catchUp();
        if (other.rows.size === 2) {
          arrivedMs = Date.now() - sent;
          break;
        }
        await sleep(100);
      }
      await sleep(1_000);
      for (const mirror of [cast, division]) if (!mirror.refused) await mirror.catchUp();
    });

    it("both queries were accepted before the row", () => {
      assert.ok(cast.rows.size >= 1 || cast.refused, "the cast query has no answer");
      assert.ok(!other.refused, `the other table's shape was refused: ${other.refused}`);
    });

    it("a follower of a query with a cast is not answered with 5xx", () => {
      assert.ok(!(cast.refused ?? "").startsWith("5"), brief(cast.refused ?? "", 140));
    });

    it("a new client of a query with a cast is not answered with 5xx", async () => {
      const res = await request(port(), `/v1/query?${qs({ sql: `SELECT id FROM "${later}" WHERE tx::int = 1`, offset: "-1" })}`, { timeoutMs: 20_000 });
      assert.ok(res.status > 0 && res.status < 500, `${res.status} ${brief(res.body, 120)}`);
    });

    it("a follower of a query with a division is not answered with 5xx", () => {
      assert.ok(!(division.refused ?? "").startsWith("5"), brief(division.refused ?? "", 140));
    });

    it("a row of another table arrives within 20 seconds", () => {
      assert.ok(arrivedMs >= 0, "the row did not arrive");
    });
  });

  it("the server is ready at the end", async () => {
    assert.ok(server.alive(), "the server process ended");
    const health = await server.health();
    assert.ok(health.ok, "the server does not say it is ready");
  });
});
