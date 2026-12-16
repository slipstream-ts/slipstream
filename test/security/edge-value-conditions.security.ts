/**
 * Conditions on values at the edges of their types.
 *
 * Part one, numbers a double cannot hold. `numeric` ids and amounts past 16 digits, and
 * `bigint` arithmetic past 2^53, are exact in Postgres. A server that reads them as
 * doubles answers `n = 9007199254740993` with no row and `n = 9007199254740992.0` with
 * two. The table holds near misses (`9007199254740993` and `...992`, `0.1` and
 * `0.10000000000000000001`, `1e30` and `1e30 + 1`).
 *
 * Part two, dates and times at the ends of their ranges: the last microsecond, `infinity`,
 * years before Christ and years with more than four digits. A server that compares the
 * text of such values puts `4713-11-24 BC` after `2024-01-01`.
 *
 * In both parts a filter then selects other rows than the one who wrote it meant, with no
 * error. Each condition is read in the four places a condition can stand:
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
 * The constants of part two are ones the server reads. A constant before Christ or past
 * the year 9999 in the "beside" place stops replication for every table (#321), which
 * would fail every other case here for that reason; those are in
 * `replication-survives-filters.security.ts`.
 *
 * Known gaps are marked with their issue and fail under SECURITY_STRICT=1.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { knownGap, openAdmin, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { ShapeMirror } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

const NUMBER_GAP =
  "outside the top level of a plain shape a numeric, and bigint arithmetic, is computed as a double, so a condition past 16 digits selects other rows than Postgres (#108)";
const DATE_GAP =
  "outside the top level of a plain shape dates, timestamps and intervals are compared as text, so years before Christ, years past 9999 and intervals select other rows than Postgres (#310)";

type Admin = Awaited<ReturnType<typeof openAdmin>>;
type Place = "top" | "inside" | "beside" | "live";
const PLACES: Place[] = ["top", "inside", "beside", "live"];

/** The rows' numeric values. Row 2 becomes row 1's value and row 4 leaves 0.1 in the writes. */
const NUMBERS = [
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
const NUMBER_CONDITIONS: Array<[condition: string, differs?: string]> = [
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

interface Part {
  title: string;
  /** Columns after `id int PRIMARY KEY`. */
  columns: string;
  /** One row's values per entry, after the id and before the note. */
  rows: string[];
  conditions: Array<[condition: string, differs?: string]>;
  /** Writes that move rows across the conditions; `{t}` is the table. */
  writes: string[];
  gap: string;
}

function suite(part: Part): void {
  const CHECKS: Check[] = part.conditions.flatMap(([condition, differs]) =>
    PLACES.map((place) => ({
      label: `${place}: ${condition}`,
      condition,
      place,
      gap: place !== "top" && (differs ?? "").includes(place[0]!),
    }))
  );

  describe(part.title, { skip: pgAvailable ? false : "needs a live Postgres" }, () => {
    const tag = uniqueTag();
    const t = `ev_${tag}`;
    const o = `evo_${tag}`;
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
      // Comparing a timestamptz with a timestamp or a date depends on the session's time zone; the server's is UTC.
      await admin.query("SET TimeZone = 'UTC'");
      await admin.query(`CREATE TABLE "${o}" (id int PRIMARY KEY)`);
      await admin.query(`INSERT INTO "${o}" SELECT g FROM generate_series(1, 100) g`);
      await admin.query(`CREATE TABLE "${t}" (id int PRIMARY KEY, ${part.columns}, note text)`);
      await admin.query(`INSERT INTO "${t}" VALUES ${part.rows.map((values, i) => `(${i + 1}, ${values}, 'first')`).join(", ")}`);
      server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" } });

      const followers = CHECKS.map(mirrorOf);
      for (const [k, check] of CHECKS.entries()) await compare(check, followers[k]!, "at first sync");

      for (const write of part.writes) await admin.query(write.replaceAll("{t}", `"${t}"`));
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
      it(`${check.label} selects the rows Postgres selects, or is refused`, check.gap ? knownGap(part.gap) : {}, () => {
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
}

suite({
  title: "conditions on numbers a double cannot hold, in the four places a condition can stand",
  columns: "n numeric, bi bigint, f float8",
  // bi holds the same big integers as n on rows 1, 2 and 9, and the row number elsewhere.
  rows: NUMBERS.map((v, i) => `${v}, ${i < 2 || i === 8 ? v : i + 1}, ${i + 1}.5`),
  conditions: NUMBER_CONDITIONS,
  // Rows 2, 4 and 9 move by one, a row arrives with a near miss, every row is touched.
  writes: [
    `UPDATE {t} SET n = n + 1, bi = bi + 1 WHERE id IN (2, 4, 9)`,
    `INSERT INTO {t} VALUES (12, 9007199254740994, 9007199254740994, 12.5, 'late')`,
    `UPDATE {t} SET note = 'second'`,
  ],
  gap: NUMBER_GAP,
});

/** timestamptz, timestamp, time, interval and date values of one row. */
const MOMENTS = [
  `'2024-01-01 00:00:00.000001+00', '2024-01-01 00:00:00.000001', '00:00:00.000001', '00:00:00.000001', '2024-01-01'`,
  `'2024-01-01 00:00:00.000002+00', '2024-01-01 00:00:00.000002', '00:00:00.000002', '00:00:00.000002', '2024-01-02'`,
  `'2024-01-01 00:00:00+00', '2024-01-01 00:00:00', '00:00:00', '00:00:00', '0001-01-01'`,
  `'infinity', 'infinity', '24:00:00', '178000000 years', 'infinity'`,
  `'-infinity', '-infinity', '23:59:59.999999', '-178000000 years', '-infinity'`,
  `'294276-12-31 23:59:59.999999+00', '294276-12-31 23:59:59.999999', '12:00', '1 mon', '5874897-12-31'`,
  `'4713-11-24 00:00:00+00 BC', '4713-11-24 00:00:00 BC', '12:00:00.5', '30 days', '4713-11-24 BC'`,
  `'0044-03-15 12:00:00+00 BC', '0044-03-15 12:00:00 BC', '06:00', '1 day', '0044-03-15 BC'`,
  `'1969-12-31 23:59:59.999999+00', '1969-12-31 23:59:59.999999', '00:00:01', '-00:00:00.000001', '1969-12-31'`,
  `'275760-09-13 00:00:00.000001+00', '275760-09-13 00:00:00.000001', '01:00', '1 year', '275760-09-14'`,
  `NULL, NULL, NULL, NULL, NULL`,
];

const MOMENT_CONDITIONS: Array<[condition: string, differs?: string]> = [
  ["ts = '2024-01-01 00:00:00.000001+00'"],
  ["ts > '2024-01-01 00:00:00.000001+00'", "ibl"],
  ["ts <> '2024-01-01 00:00:00.000002+00'"],
  ["ts >= '2024-01-01 00:00:00.000002+00'", "ibl"],
  ["ts < '2024-01-01 00:00:00.000001+00'", "ibl"],
  ["ts BETWEEN '2024-01-01 00:00:00.000001+00' AND '2024-01-01 00:00:00.000001+00'"],
  ["ts IN ('2024-01-01 00:00:00.000002+00')"],
  ["tn = '2024-01-01 00:00:00.000001'"],
  ["tn > '2024-01-01 00:00:00.000001'", "ibl"],
  ["tm = '00:00:00.000001'"],
  ["tm > '00:00:00.000001'"],
  ["tm < '00:00:00.000002'"],
  ["tm = '24:00:00'"],
  ["tm > '23:59:59.999999'"],
  ["iv = '00:00:00.000001'", "ibl"],
  ["iv > '00:00:00.000001'", "ibl"],
  ["iv < '00:00:00.000002'", "ibl"],
  ["iv = '1 mon'", "ibl"],
  ["iv > '178000000 years'", "ibl"],
  ["ts = 'infinity'"],
  ["ts < 'infinity'"],
  ["ts > '-infinity'"],
  ["ts < '0001-01-01 00:00:00+00'", "ibl"],
  ["ts < '1970-01-01 00:00:00+00'", "ibl"],
  ["ts >= '1969-12-31 23:59:59.999999+00'", "ibl"],
  ["ts > '3000-01-01 00:00:00+00'", "ibl"],
  ["tn = 'infinity'"],
  ["tn < '0001-01-01 00:00:00'", "ibl"],
  ["tn > '9999-12-31 23:59:59'", "ibl"],
  ["d = 'infinity'"],
  ["d < 'infinity'"],
  ["d < '0001-01-01'", "ibl"],
  ["d = '0001-01-01'"],
  ["d < '1970-01-01'", "ibl"],
  ["d > '9999-12-31'", "ibl"],
  ["ts = tn", "ibl"],
  ["ts > tn", "ibl"],
  ["ts::date = d"],
  ["tn::date = d"],
  ["d < ts", "ibl"],
  ["d = '2024-01-01'"],
  ["ts > d", "ibl"],
];

suite({
  title: "conditions on dates and times at the ends of their ranges, in the four places a condition can stand",
  columns: "ts timestamptz, tn timestamp, tm time, iv interval, d date",
  rows: MOMENTS,
  conditions: MOMENT_CONDITIONS,
  // Row 2 takes row 1's values, row 9 moves before Christ, a row arrives in a year with five digits, every row is touched.
  writes: [
    `UPDATE {t} SET (ts, tn, tm, iv, d) = (SELECT ts, tn, tm, iv, d FROM {t} WHERE id = 1) WHERE id = 2`,
    `UPDATE {t} SET ts = '0001-12-31 23:59:59+00 BC', tn = '0001-12-31 23:59:59 BC', d = '0001-12-31 BC', iv = '-1 day' WHERE id = 9`,
    `INSERT INTO {t} VALUES (12, '10000-01-01 00:00:00+00', '10000-01-01 00:00:00', '23:59:59', '1 mon 1 day', '10000-01-01', 'late')`,
    `UPDATE {t} SET note = 'second'`,
  ],
  gap: DATE_GAP,
});
