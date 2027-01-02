/**
 * Fixed-width text.
 *
 * A `char(n)` column stores 'a' as 'a  ', and Postgres does not count the padding when it
 * compares: `ch = 'a'` is true, `ch <> 'a'` is false, `length(ch)` is 1, `ch::text` is
 * 'a', and a `text` value 'a' is found in a list of `char(3)` keys. A server that keeps the
 * stored text and compares it as it is selects other rows than Postgres: an equality
 * filter matches nothing, and an inequality or a NOT IN list, which is how rows are kept
 * away from a client, matches everything.
 *
 * Every filter below is read as a shape and every query as a live query: at first sync,
 * after writes that move rows in and out, and by a new client. Each result is compared
 * with what Postgres answers for the same condition. `varchar` and `text` columns with the
 * same values are the controls.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { brief, knownGap, openAdmin, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { ShapeMirror } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

const ISSUE = "#309";
const GAP = `a char(n) value is compared and measured with its padding (${ISSUE})`;

type Admin = Awaited<ReturnType<typeof openAdmin>>;

interface Check {
  label: string;
  route: "/v1/shape" | "/v1/query";
  params: (t: string, u: string) => Record<string, string>;
  /** The same for Postgres: `id`, and `v` when the check reads a value, both as text. */
  truth: (t: string, u: string) => string;
  gap: boolean;
}

/** A shape with this filter. `$1` in it is sent as a parameter with the value 'a'. */
const shape = (where: string, gap = false): Check => ({
  label: `a shape where ${where}`,
  route: "/v1/shape",
  params: (t, u) => ({
    table: t,
    where: where.replaceAll("{u}", `"${u}"`),
    ...(where.includes("$1") ? { "params[1]": "a" } : {}),
  }),
  truth: (t, u) => `SELECT id::text AS id FROM "${t}" WHERE ${where.replaceAll("{u}", `"${u}"`).replaceAll("$1", "'a'")}`,
  gap,
});

/** A live query that selects the rows with this condition. */
const rowsWhere = (where: string, gap = false): Check => ({
  label: `a live query WHERE ${where}`,
  route: "/v1/query",
  params: (t, u) => ({ sql: `SELECT id FROM "${t}" WHERE ${where.replaceAll("{u}", `"${u}"`)}` }),
  truth: (t, u) => `SELECT id::text AS id FROM "${t}" WHERE ${where.replaceAll("{u}", `"${u}"`)}`,
  gap,
});

/** A live query that computes this for every row. */
const valueOf = (expr: string, gap = false): Check => ({
  label: `a live query that selects ${expr}`,
  route: "/v1/query",
  params: (t) => ({ sql: `SELECT id, (${expr}) AS v FROM "${t}"` }),
  truth: (t) => `SELECT id::text AS id, (${expr})::text AS v FROM "${t}"`,
  gap,
});

const CHECKS: Check[] = [
  // Equality with a shorter text: Postgres pads or trims, so these match.
  shape("ch = 'a'", true),
  shape("ch = 'a  '"),
  shape("ch = $1", true),
  shape("ch IN ('a', 'ab')", true),
  shape("ch = ANY ('{a,ab}')", true),
  shape("ch IS NOT DISTINCT FROM 'a'", true),
  shape("ch = t", true),
  shape("bp = 'ab'", true),
  // The other direction: rows that Postgres keeps out.
  shape("ch <> 'a'", true),
  shape("NOT (ch = 'a')", true),
  shape("ch NOT IN ('a', 'ab')", true),
  shape("ch IS DISTINCT FROM 'a'", true),
  shape("ch <> t", true),
  // What the value is once it is text.
  shape("ch::text = 'a'", true),
  shape("length(ch) = 1", true),
  shape("ch || 'x' = 'ax'", true),
  shape("ch LIKE 'a%'"),
  // A list of fixed-width keys in another table.
  shape("ch IN (SELECT k FROM {u})"),
  shape("t IN (SELECT k FROM {u})", true),
  shape("t NOT IN (SELECT k FROM {u})", true),
  // Controls: the same values in columns without padding.
  shape("vc = 'a'"),
  shape("vc <> 'a'"),
  shape("t = 'a'"),
  shape("t NOT IN ('a', 'ab')"),

  rowsWhere("ch = 'a'", true),
  rowsWhere("ch <> 'a'", true),
  rowsWhere("ch IN ('a', 'ab')", true),
  rowsWhere("ch NOT IN ('a', 'ab')", true),
  rowsWhere("ch = t", true),
  rowsWhere("t IN (SELECT k FROM {u})", true),
  rowsWhere("t NOT IN (SELECT k FROM {u})", true),
  rowsWhere("vc = 'a'"),
  valueOf("ch::text", true),
  valueOf("length(ch)", true),
  valueOf("ch || '|'", true),
  valueOf("upper(ch)", true),
  valueOf("ch = t", true),
  valueOf("vc = t"),
  valueOf("length(vc)"),
];

describe("fixed-width text is compared as Postgres compares it", { skip: !pgAvailable && "needs a live Postgres" }, () => {
  const tag = uniqueTag();
  const t = `padded_${tag}`;
  const u = `keys_${tag}`;
  let admin: Admin;
  let server: TargetServer;
  const port = (): number => server.port;
  const problems = new Map<string, string[]>(CHECKS.map((check) => [check.label, []]));
  const ran = new Set<string>();

  const lineOf = (row: Record<string, unknown>, withValue: boolean): string =>
    withValue ? `${row.id}=${row.v === null || row.v === undefined ? "NULL" : `'${String(row.v)}'`}` : String(row.id);

  async function compare(check: Check, mirror: ShapeMirror, stage: string, waitMs = 0): Promise<void> {
    const withValue = check.truth(t, u).includes(" AS v ");
    const want = (await rowsOf(admin, check.truth(t, u)))
      .sort((a, b) => Number(a.id) - Number(b.id))
      .map((row) => lineOf(row, withValue))
      .join(" ");
    let got = "";
    const deadline = Date.now() + waitMs;
    for (;;) {
      await mirror.catchUp();
      if (mirror.refused) break;
      got = [...mirror.rows.values()]
        .sort((a, b) => Number(a.id) - Number(b.id))
        .map((row) => lineOf(row, withValue))
        .join(" ");
      if (got === want || Date.now() > deadline) break;
      await sleep(200);
    }
    ran.add(check.label);
    if (mirror.refused) problems.get(check.label)!.push(`${stage}: refused with ${brief(mirror.refused, 120)}`);
    else if (got !== want) problems.get(check.label)!.push(`${stage}: Postgres has [${want}], the client [${got}]`);
  }

  before(async () => {
    if (!pgAvailable) return;
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${t}" (id int PRIMARY KEY, ch char(3), bp bpchar, t text, vc varchar(3))`);
    await admin.query(`CREATE TABLE "${u}" (k char(3) PRIMARY KEY)`);
    await admin.query(
      `INSERT INTO "${t}" VALUES (1, 'a', 'a', 'a', 'a'), (2, 'ab', 'ab ', 'ab', 'ab'), (3, 'abc', 'abc', 'abc', 'abc'),
         (4, NULL, NULL, NULL, NULL), (5, '', '', '', ''), (6, 'a b', 'a b', 'a b', 'a b'), (7, 'A', 'A', 'A', 'A')`
    );
    await admin.query(`INSERT INTO "${u}" VALUES ('a'), ('abc')`);
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });

    const followers = CHECKS.map((check) => new ShapeMirror(port, check.params(t, u), check.route));
    for (const [i, check] of CHECKS.entries()) await compare(check, followers[i]!, "at first sync");

    // Rows arrive, a row takes the value the filters look for, a row gives it up, and the key list changes.
    await admin.query(`INSERT INTO "${t}" VALUES (8, 'a', 'ab', 'a', 'a'), (9, 'zz', 'zz', 'zz', 'zz')`);
    await admin.query(`UPDATE "${t}" SET ch = 'a', bp = 'ab', t = 'a', vc = 'a' WHERE id = 3`);
    await admin.query(`UPDATE "${t}" SET ch = 'q', t = 'q', vc = 'q' WHERE id = 1`);
    await admin.query(`UPDATE "${t}" SET t = 'abc' WHERE id = 6`);
    await admin.query(`INSERT INTO "${u}" VALUES ('zz')`);
    await admin.query(`DELETE FROM "${u}" WHERE k = 'abc'`);
    // The controls show when the writes have arrived; after that a follower gets a moment, not a long wait each.
    for (const [i, check] of CHECKS.entries()) if (!check.gap) await compare(check, followers[i]!, "after the writes", 15_000);
    for (const [i, check] of CHECKS.entries()) if (check.gap) await compare(check, followers[i]!, "after the writes", 1_000);
    for (const check of CHECKS) await compare(check, new ShapeMirror(port, check.params(t, u), check.route), "for a new client");
  });

  after(async () => {
    if (!pgAvailable) return;
    await server?.dropReplicationObjects(admin).catch(() => {});
    await server?.stop().catch(() => {});
    await admin.query(`DROP TABLE IF EXISTS "${t}", "${u}"`).catch(() => {});
    await admin.close();
  });

  for (const check of CHECKS) {
    it(`${check.label} holds the rows Postgres selects`, check.gap ? knownGap(GAP) : {}, () => {
      assert.ok(ran.has(check.label), "the comparison did not run");
      const found = problems.get(check.label)!;
      assert.equal(found.length, 0, found.join("; "));
    });
  }

  it("the server is ready at the end", async () => {
    assert.ok(server.alive(), "the server process ended");
    const health = await server.health();
    assert.ok(health.ok, "the server does not say it is ready");
  });
});
