/**
 * Conditions on numbers that a double cannot hold.
 *
 * `numeric` ids and amounts past 16 digits, and `bigint` arithmetic past 2^53, are exact
 * in Postgres. A server that reads them as doubles answers `n = 9007199254740993` with no
 * row and `n = 9007199254740992.0` with two: a filter then selects other rows than the
 * one who wrote it meant, with no error.
 *
 * One table holds near-miss values (`9007199254740993` and `...992`, `0.1` and
 * `0.10000000000000000001`, `1e30` and `1e30 + 1`). Each condition below is read in the
 * four places a condition can stand:
 *
 * - top: the `where` of a plain shape,
 * - inside: inside a shape's subquery, `id IN (SELECT id FROM t WHERE <condition>)`,
 * - beside: at the top level of a `where` that has a subquery elsewhere,
 * - live: the WHERE of a `/v1/query` live query,
 *
 * and the ids held are compared with Postgres at the first sync, after writes that move
 * rows across the conditions, and for a new client. A condition the server refuses with a
 * 400 from the start is a safe answer and passes.
 *
 * Known gaps are marked with their issue and fail under SECURITY_STRICT=1.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { knownGap, openAdmin, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { ShapeMirror } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

const ISSUE = "(#108)";
const GAP = `outside the top level of a plain shape a numeric, and bigint arithmetic, is computed as a double, so a condition past 16 digits selects other rows than Postgres ${ISSUE}`;

type Admin = Awaited<ReturnType<typeof openAdmin>>;
type Place = "top" | "inside" | "beside" | "live";
const PLACES: Place[] = ["top", "inside", "beside", "live"];

/** The rows' numeric values. Row 2 becomes row 1's value and row 4 leaves 0.1 in the writes. */
const VALUES = [
  "9007199254740993",
  "9007199254740992",
  "0.10000000000000000001",
  "0.1",
  "1e30",
  "1000000000000000000000000000001",
  "123456789.123456789123456789",
  "5",
  "-9007199254740993",
  "0",
  "NULL",
];

/** `i`, `b`, `l`: the condition differs from Postgres today inside a subquery, beside one, in a live query. */
const CONDITIONS: Array<[condition: string, differs?: string]> = [
  ["n = 9007199254740993", "ibl"],
  ["n > 9007199254740992", "ibl"],
  ["n <> 9007199254740992", "ibl"],
  ["n IN (9007199254740993, 7)", "ibl"],
  ["n NOT IN (9007199254740992)", "ibl"],
  ["n = 0.1", "ibl"],
  ["n > 0.1", "ibl"],
  ["n >= 0.10000000000000000001", "ibl"],
  ["n = 0.10000000000000000001", "ibl"],
  ["n < 1000000000000000000000000000001", "ibl"],
  ["n = 1e30", "ibl"],
  ["n > 1e30", "ibl"],
  ["n BETWEEN 9007199254740993 AND 9007199254740993", "ibl"],
  ["n + 1 = 9007199254740994", "ibl"],
  ["n - 9007199254740992 = 1", "ibl"],
  ["n * 2 = 18014398509481986", "ibl"],
  ["n / 3 > 3002399751580330", "ibl"],
  ["abs(n) = 9007199254740993", "ibl"],
  ["n % 2 = 1", "ibl"],
  ["-n = 9007199254740993", "ibl"],
  ["n = bi", "ibl"],
  ["n > bi", "i"],
  ["bi = 9007199254740993"],
  ["bi > 9007199254740992"],
  ["bi + 1 = 9007199254740994", "ibl"],
  ["n = 123456789.123456789123456789", "bl"],
  ["n > 123456789.12345678"],
  ["n::text = '9007199254740993'", "ibl"],
  ["n IS DISTINCT FROM 9007199254740992", "ibl"],
  ["least(n, 9007199254740993) = 9007199254740993", "ibl"],
  ["coalesce(n, 9007199254740993) = 9007199254740993", "ibl"],
  ["n = 9007199254740993::numeric", "i"],
  ["n = '9007199254740993'", "ibl"],
  ["bi::numeric = n"],
  ["n > f"],
  ["n = ANY(ARRAY[9007199254740993]::numeric[])", "ibl"],
  ["n = 9007199254740992.0", "ibl"],
  ["n = 5"],
  ["n < 0"],
  ["n IS NULL"],
];

interface Check {
  label: string;
  condition: string;
  place: Place;
  gap: boolean;
}

const CHECKS: Check[] = CONDITIONS.flatMap(([condition, differs]) =>
  PLACES.map((place) => ({
    label: `${place}: ${condition}`,
    condition,
    place,
    gap: place !== "top" && (differs ?? "").includes(place[0]!),
  }))
);

describe("conditions on numbers a double cannot hold, in the four places a condition can stand", { skip: pgAvailable ? false : "needs a live Postgres" }, () => {
  const tag = uniqueTag();
  const t = `xn_${tag}`;
  const o = `xno_${tag}`;
  let admin: Admin;
  let server: TargetServer;
  const port = (): number => server.port;
  const problems = new Map<string, string[]>(CHECKS.map((check) => [check.label, []]));
  const refusedAtStart = new Set<string>();
  const ran = new Set<string>();

  const mirrorOf = (check: Check): ShapeMirror => {
    if (check.place === "live") return new ShapeMirror(port, { sql: `SELECT id FROM "${t}" WHERE ${check.condition}` }, "/v1/query");
    const where =
      check.place === "top"
        ? check.condition
        : check.place === "inside"
          ? `id IN (SELECT id FROM "${t}" WHERE ${check.condition})`
          : `(${check.condition}) AND id IN (SELECT id FROM "${o}")`;
    return new ShapeMirror(port, { table: t, where }, "/v1/shape");
  };

  async function compare(check: Check, mirror: ShapeMirror, stage: string, waitMs = 0): Promise<void> {
    if (refusedAtStart.has(check.label)) return;
    const want = (await rowsOf(admin, `SELECT id FROM "${t}" WHERE ${check.condition}`))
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
      else problems.get(check.label)!.push(`${stage}: refused with ${mirror.refused.slice(0, 120)}`);
    } else if (got !== want) problems.get(check.label)!.push(`${stage}: Postgres has [${want}], the client [${got}]`);
  }

  before(async () => {
    if (!pgAvailable) return;
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${o}" (id int PRIMARY KEY)`);
    await admin.query(`INSERT INTO "${o}" SELECT g FROM generate_series(1, 100) g`);
    await admin.query(`CREATE TABLE "${t}" (id int PRIMARY KEY, n numeric, bi bigint, f float8, note text)`);
    // bi holds the same big integers as n on rows 1, 2 and 9, and the row number elsewhere.
    const rows = VALUES.map((v, i) => `(${i + 1}, ${v}, ${i < 2 || i === 8 ? v : i + 1}, ${i + 1}.5, 'first')`);
    await admin.query(`INSERT INTO "${t}" VALUES ${rows.join(", ")}`);
    server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" } });

    const followers = CHECKS.map(mirrorOf);
    for (const [k, check] of CHECKS.entries()) await compare(check, followers[k]!, "at first sync");

    // Rows 2, 4 and 9 move by one, a row arrives with a near miss, every row is touched.
    await admin.query(`UPDATE "${t}" SET n = n + 1, bi = bi + 1 WHERE id IN (2, 4, 9)`);
    await admin.query(`INSERT INTO "${t}" VALUES (12, 9007199254740994, 9007199254740994, 12.5, 'late')`);
    await admin.query(`UPDATE "${t}" SET note = 'second'`);
    // The checks that are right show when the writes have arrived; after that a follower gets a moment each.
    for (const [k, check] of CHECKS.entries()) if (!check.gap) await compare(check, followers[k]!, "after the writes", 15_000);
    for (const [k, check] of CHECKS.entries()) if (check.gap) await compare(check, followers[k]!, "after the writes", 300);
    for (const check of CHECKS) await compare(check, mirrorOf(check), "for a new client");
  });

  after(async () => {
    if (!pgAvailable) return;
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    await admin?.query(`DROP TABLE IF EXISTS "${t}", "${o}"`).catch(() => {});
    await admin?.close();
  });

  for (const check of CHECKS) {
    it(`${check.label} selects the rows Postgres selects, or is refused`, check.gap ? knownGap(GAP) : {}, () => {
      assert.ok(ran.has(check.label), "the comparison did not run");
      const found = problems.get(check.label)!;
      assert.equal(found.length, 0, found.join("; "));
    });
  }

  it("no condition is refused at the top level", () => {
    const refused = CHECKS.filter((check) => check.place === "top" && refusedAtStart.has(check.label)).map((check) => check.condition);
    assert.deepEqual(refused, []);
  });

  it("the server is ready at the end", async () => {
    assert.ok(server.alive(), "the server process ended");
    assert.ok((await server.health()).ok, "the server does not say it is ready");
  });
});
