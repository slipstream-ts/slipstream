/**
 * A condition means the same inside a subquery as at the top of a filter.
 *
 * `where=user_id = 'A0EEBC99-...'` on a uuid column matches the row whatever the case of
 * the letters, because Postgres reads the text as a uuid. The same holds for every typed
 * column: '16:05' is the time 16:05:00, '24 hours' is the interval '1 day', '{"b":2,"a":1}'
 * is the document {"a": 1, "b": 2}, '{ 1, 2 }' is the array {1,2}. A filter is usually
 * written with values that come from a client, in whatever valid form the client has.
 *
 * At the top level of a shape's filter these conditions select the rows Postgres selects.
 * This file checks that they select the same rows one level down, in the shape most
 * access rules have: `id IN (SELECT id FROM memberships WHERE <condition>)`. Every
 * condition is read both ways, at first sync, after writes that move rows in and out, and
 * by a new client, and compared with Postgres. A filter the server refuses with a 400
 * from the start is fine; a shape that quietly holds other rows, or none, is not.
 *
 * Each condition is also read a third way: at the top level of a filter that has a subquery
 * somewhere else, `(<condition>) AND id IN (SELECT id FROM other)`. Adding an access rule
 * to a filter must not change what the rest of the filter matches. And a fourth way: as the
 * WHERE of a live query, `SELECT id FROM t WHERE <condition>`.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { brief, knownGap, openAdmin, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { ShapeMirror } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

const ISSUE = "#310";
const GAP = `in a filter with a subquery and in a live query, a typed value written in another valid form is compared as text (${ISSUE}, #108)`;

type Admin = Awaited<ReturnType<typeof openAdmin>>;

const UPPER = "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11";

/** Conditions on the typed table. `true` marks those that select other rows inside or beside a subquery and in a live query today. */
const CONDITIONS: Array<[condition: string, gapInside?: boolean]> = [
  [`u = '${UPPER}'`, true],
  ["u = $1", true],
  ["u = '{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}'", true],
  ["u = 'a0eebc999c0b4ef8bb6d6bb9bd380a11'", true],
  ["u = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'"],
  [`u <> '${UPPER}'`, true],
  ["n = 1"],
  ["n = 1.0"],
  ["n = '1e0'"],
  ["n <> 1.000"],
  ["n IN (1, 3)"],
  ["nm = 1.5"],
  ["nm = '1.50'"],
  ["nm <> 1.5"],
  ["f = 0.3"],
  ["f = 0.30000000000000004"],
  ["f = 'NaN'"],
  ["f <> 'NaN'"],
  ["r = 0.1"],
  ["r = 0.1::real", true],
  ["r = 1.5"],
  ["iv = '24 hours'", true],
  ["iv = '1 day'", true],
  ["iv = '1:30'", true],
  ["iv = '01:30:00'", true],
  ["iv = '5400 seconds'", true],
  ["iv = interval '1 day'", true],
  ["iv <> '24 hours'", true],
  ["ts = '2023-12-31 19:00:00-05'"],
  ["ts = '2024-01-01'"],
  ["ts = '2024-01-01T00:00:00Z'"],
  ["ts <> '2023-12-31 19:00:00-05'"],
  ["tn = '2024-01-01'"],
  ["tn = '2024-01-01T00:00:00'"],
  ["tn = '2024-01-01 00:00:00.000'"],
  ["d = '2024-01-01'"],
  ["d = '20240101'"],
  ["d <> '20240101'"],
  ["tm = '16:05:00'"],
  ["tm = '04:05 PM'", true],
  ["tm = '16:05'", true],
  ["tm = '160500'", true],
  ["tz = '16:05:00+00'"],
  ["tz = '16:05+00'", true],
  ["b = 't'"],
  ["b = 'yes'"],
  ["b IS TRUE"],
  ["b <> 't'"],
  ["NOT b"],
  ["by = '\\x41'"],
  ["by = 'A'", true],
  ["by <> 'A'", true],
  [`j = '{"a": 1, "b": 2}'`, true],
  [`j = '{"b":2,"a":1}'`, true],
  [`j = '[1,2]'`, true],
  [`j <> '{"b":2,"a":1}'`, true],
  ["i = '007'"],
  ["i = 7.0"],
  ["i = ' 7 '"],
  ["i <> '007'"],
  ["bi = 9007199254740993"],
  ["bi = 9007199254740992"],
  ["bi <> 9007199254740992"],
  ["a = '{a,b}'", true],
  [`a = '{"a","b"}'`, true],
  ["a = ARRAY['a','b']"],
  ["a = '{ a , b }'", true],
  ["ia = '{1,2}'", true],
  ["ia = '{ 1, 2 }'", true],
  ["ia = ARRAY[1,2]"],
  ["ia <> '{ 1, 2 }'", true],
  ["vc = 'a'"],
  ["vc = 'a  '"],
  ["vc <> 'a'"],
  // Ranges and lists: the order of a typed value is not the order of its text.
  ["iv > '1 hour'"],
  ["iv >= '24 hours'", true],
  ["iv < '1 day'", true],
  ["iv BETWEEN '1 hour' AND '2 hours'", true],
  ["iv IN ('24 hours', '1:30')", true],
  ["iv IS DISTINCT FROM '24:00:00'", true],
  ["tm > '16:05'", true],
  ["tm >= '16:05'"],
  ["tm < '02:00'"],
  ["tm BETWEEN '01:00' AND '16:05'", true],
  [`u < 'B0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A12'`, true],
  [`u >= '${UPPER}'`],
  [`u IN ('${UPPER}')`, true],
  ["by > ''"],
  ["by >= 'A'"],
  ["by < '\\x42'"],
  ["ia > '{1}'", true],
  ["ia < '{10}'"],
  ["ia >= ARRAY[1,2]"],
  ["a > '{a}'", true],
  ["a < ARRAY['b']"],
  ["n > 1"],
  ["n >= 1.0"],
  ["n BETWEEN 1 AND 2.5"],
  ["n < '10'"],
  ["f > 0.3"],
  ["f >= 'NaN'"],
  ["f < 'Infinity'"],
  ["ts > '2024-01-01'"],
  ["ts >= '2023-12-31 19:00:00-05'"],
  ["ts < 'infinity'"],
  ["tn < '2024-06-01T12:00:00'"],
  ["d > '2024-01-01'"],
  ["d BETWEEN '2024-01-01' AND '2024-06-01'"],
  ["b > false"],
  ["i < 8"],
  ["i < 7.5"],
  ["bi > 9007199254740992"],
  ["bi >= 9007199254740993"],
  ["tz > '16:05:00+00'"],
  // An enum is ordered as it was declared ('sad', 'ok', 'happy'); a bit string is written B'...'.
  ["m = 'sad'"],
  ["m <> 'sad'"],
  ["m IN ('sad', 'ok')"],
  ["m > 'sad'", true],
  ["m < 'happy'", true],
  ["m >= 'ok'", true],
  ["m BETWEEN 'sad' AND 'ok'", true],
  ["bt = B'1010'", true],
  ["bt = '1010'"],
  ["bt <> B'1010'", true],
  ["bt > B'0001'", true],
  ["vb = B'101'", true],
  ["vb = '101'"],
];

interface Check {
  label: string;
  where: string;
  table: "typed" | "outer";
  place: "top" | "inside" | "beside" | "live";
  gap: boolean;
}

const CHECKS: Check[] = CONDITIONS.flatMap(([condition, gapInside]): Check[] => [
  { label: `at the top level: ${condition}`, where: condition, table: "typed", place: "top", gap: false },
  { label: `inside a subquery: ${condition}`, where: `id IN (SELECT id FROM {t} WHERE ${condition})`, table: "outer", place: "inside", gap: gapInside === true },
  // The same top-level condition in a filter that also has a subquery: the whole filter is then read by the other evaluator.
  { label: `beside a subquery: ${condition}`, where: `(${condition}) AND id IN (SELECT id FROM {o})`, table: "typed", place: "beside", gap: gapInside === true },
  // And as the WHERE of a live query, which the same evaluator reads.
  { label: `in a live query: ${condition}`, where: condition, table: "typed", place: "live", gap: gapInside === true },
]);

describe("a condition selects the same rows inside or beside a subquery as at the top level", { skip: !pgAvailable && "needs a live Postgres" }, () => {
  const tag = uniqueTag();
  const t = `typed_${tag}`;
  const o = `outer_${tag}`;
  const mood = `mood_${tag}`;
  let admin: Admin;
  let server: TargetServer;
  const port = (): number => server.port;
  const problems = new Map<string, string[]>(CHECKS.map((check) => [check.label, []]));
  const refusedAtStart = new Set<string>();
  const ran = new Set<string>();

  /** One row of the typed table, in one of two sets of values. */
  const row = (id: number, second: boolean): string =>
    second
      ? `(${id}, 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12', 2.50, 'NaN', '90 minutes', '2024-06-01 12:00:00+00', '2024-06-01 12:00:00', '2024-06-01', '01:00:00',
           false, '\\x4242', '[1, 2]', 8, 5, '{c}', '{3}', 'a  ', 1.5, '01:00:00+02', 2, 'happy', B'0001', B'1')`
      : `(${id}, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 1.00, 0.1::float8 + 0.2::float8, '1 day', '2024-01-01 00:00:00+00', '2024-01-01 00:00:00', '2024-01-01', '16:05:00',
           true, '\\x41', '{"a": 1, "b": 2}', 7, 9007199254740993, '{a,b}', '{1,2}', 'a', 0.1, '16:05:00+00', 1.5, 'sad', B'1010', B'101')`;
  const COLUMNS = "u, n, f, iv, ts, tn, d, tm, b, by, j, i, bi, a, ia, vc, r, tz, nm, m, bt, vb";

  const paramsOf = (check: Check): Record<string, string> => ({
    ...(check.place === "live"
      ? { sql: `SELECT id FROM "${t}" WHERE ${check.where}` }
      : { table: check.table === "typed" ? t : o, where: check.where.replaceAll("{t}", `"${t}"`).replaceAll("{o}", `"${o}"`) }),
    ...(check.where.includes("$1") ? { "params[1]": UPPER } : {}),
  });
  const routeOf = (check: Check): string => (check.place === "live" ? "/v1/query" : "/v1/shape");
  const truthOf = (check: Check): string =>
    `SELECT id::text AS id FROM "${check.table === "typed" ? t : o}" WHERE ${check.where.replaceAll("{t}", `"${t}"`).replaceAll("{o}", `"${o}"`).replaceAll("$1", `'${UPPER}'`)}`;

  async function compare(check: Check, mirror: ShapeMirror, stage: string, waitMs = 0): Promise<void> {
    if (refusedAtStart.has(check.label)) return;
    const want = (await rowsOf(admin, truthOf(check)))
      .map((r) => Number(r.id))
      .sort((a, b) => a - b)
      .join(" ");
    let got = "";
    const deadline = Date.now() + waitMs;
    for (;;) {
      await mirror.catchUp();
      if (mirror.refused) break;
      got = [...mirror.rows.values()]
        .map((r) => Number(r.id))
        .sort((a, b) => a - b)
        .join(" ");
      if (got === want || Date.now() > deadline) break;
      await sleep(200);
    }
    ran.add(check.label);
    if (mirror.refused) {
      // A refusal from the start is an answer; a refusal later, for a filter that was accepted, is not.
      if (stage === "at first sync" && mirror.refused.startsWith("400")) refusedAtStart.add(check.label);
      else problems.get(check.label)!.push(`${stage}: refused with ${brief(mirror.refused, 120)}`);
    } else if (got !== want) problems.get(check.label)!.push(`${stage}: Postgres has [${want}], the client [${got}]`);
  }

  before(async () => {
    if (!pgAvailable) return;
    admin = await openAdmin();
    await admin.query(`CREATE TYPE "${mood}" AS ENUM ('sad', 'ok', 'happy')`);
    await admin.query(
      `CREATE TABLE "${t}" (id int PRIMARY KEY, u uuid, n numeric, f float8, iv interval, ts timestamptz, tn timestamp, d date, tm time,
         b bool, by bytea, j jsonb, i int, bi bigint, a text[], ia int[], vc varchar(5), r real, tz timetz, nm numeric(10,2),
         m "${mood}", bt bit(4), vb varbit)`
    );
    await admin.query(`CREATE TABLE "${o}" (id int PRIMARY KEY)`);
    await admin.query(`INSERT INTO "${o}" SELECT g FROM generate_series(1, 6) g`);
    await admin.query(`INSERT INTO "${t}" VALUES ${row(1, false)}, ${row(2, true)}`);
    await admin.query(`INSERT INTO "${t}" (id) VALUES (3)`);
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });

    const followers = CHECKS.map((check) => new ShapeMirror(port, paramsOf(check), routeOf(check)));
    for (const [k, check] of CHECKS.entries()) await compare(check, followers[k]!, "at first sync");

    // Two rows arrive, the empty row takes the first set of values, and the first row takes the second set.
    await admin.query(`INSERT INTO "${t}" VALUES ${row(4, false)}, ${row(5, true)}`);
    await admin.query(`UPDATE "${t}" SET (${COLUMNS}) = (SELECT ${COLUMNS} FROM "${t}" WHERE id = 4) WHERE id = 3`);
    await admin.query(`UPDATE "${t}" SET (${COLUMNS}) = (SELECT ${COLUMNS} FROM "${t}" WHERE id = 2) WHERE id = 1`);
    // The checks that are right show when the writes have arrived; after that a follower gets a moment each.
    for (const [k, check] of CHECKS.entries()) if (!check.gap) await compare(check, followers[k]!, "after the writes", 15_000);
    for (const [k, check] of CHECKS.entries()) if (check.gap) await compare(check, followers[k]!, "after the writes", 1_000);
    for (const check of CHECKS) await compare(check, new ShapeMirror(port, paramsOf(check), routeOf(check)), "for a new client");
  });

  after(async () => {
    if (!pgAvailable) return;
    await server?.dropReplicationObjects(admin).catch(() => {});
    await server?.stop().catch(() => {});
    await admin.query(`DROP TABLE IF EXISTS "${t}", "${o}"`).catch(() => {});
    await admin.query(`DROP TYPE IF EXISTS "${mood}"`).catch(() => {});
    await admin.close();
  });

  for (const check of CHECKS) {
    it(`${check.label} selects the rows Postgres selects, or is refused`, check.gap ? knownGap(GAP) : {}, () => {
      assert.ok(ran.has(check.label), "the comparison did not run");
      const found = problems.get(check.label)!;
      assert.equal(found.length, 0, found.join("; "));
    });
  }

  it("no condition is refused at the top level", () => {
    const refused = CHECKS.filter((check) => check.place === "top" && refusedAtStart.has(check.label)).map((check) => check.where);
    assert.deepEqual(refused, []);
  });

  it("the server is ready at the end", async () => {
    assert.ok(server.alive(), "the server process ended");
    const health = await server.health();
    assert.ok(health.ok, "the server does not say it is ready");
  });
});
