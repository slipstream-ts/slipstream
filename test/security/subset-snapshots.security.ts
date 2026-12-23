/**
 * Subset snapshots compared with Postgres.
 *
 * A subset snapshot is a one-off read inside a shape: the client sends a filter, an
 * ordering, a limit and an offset (`subset__*` in the query string, or a POST body) and
 * gets the matching rows of the shape as they are in Postgres at that moment. The
 * client's text is checked by the server and then becomes part of a statement Postgres
 * runs, together with the shape's own filter and both sets of parameters. Whether that
 * text can reach beyond the shape is the business of `scope.security.ts` and
 * `injection.security.ts`. This file asks the plainer question: is the answer right?
 *
 * For five shapes (the whole table, a filter, a filter with parameters, a column list, a
 * filter with a subquery) and about sixty subset requests each, sent both ways, the
 * answer is compared with what Postgres returns for the statement the request stands
 * for, written out by hand here. Once at the start and once after the table has changed.
 *
 * What must hold for every request:
 *
 *   - It is answered with the rows Postgres selects, in Postgres's order when an order
 *     was asked for, with the shape's columns and nothing else; or it is refused with a
 *     400. Which of the two is allowed is stated per request: ordinary filters and
 *     orderings must work, nonsense must be refused, and for the less common
 *     constructions either is fine.
 *   - Never a 5xx, and never a 200 with other rows.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { TargetServer, brief, openAdmin, qs, request, rowsOf, uniqueTag, type HttpResult } from "./harness.ts";
import { canonicalRow } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

/** A shape the subsets are read from. `truth` is its filter with the parameters written out. */
interface Base {
  label: string;
  params: (t: string, p: string) => Record<string, string>;
  truth: (t: string, p: string) => string;
  columns: string;
  /** The shape does not carry every column. */
  narrow?: boolean;
}

const BASES: Base[] = [
  { label: "the whole table", params: (t) => ({ table: t }), truth: () => "true", columns: "*" },
  { label: "a filtered shape", params: (t) => ({ table: t, where: "tenant = 1" }), truth: () => "tenant = 1", columns: "*" },
  {
    label: "a shape with parameters",
    params: (t) => ({ table: t, where: "tenant = $1 AND (n < $2 OR n IS NULL)", "params[1]": "2", "params[2]": "40" }),
    truth: () => "tenant = 2 AND (n < 40 OR n IS NULL)",
    columns: "*",
  },
  { label: "a shape with a column list", params: (t) => ({ table: t, where: "n > 10", columns: "id,name,n" }), truth: () => "n > 10", columns: "id, name, n", narrow: true },
  {
    label: "a shape filtered by a subquery",
    params: (t, p) => ({ table: t, where: `tenant IN (SELECT id FROM "${p}" WHERE active)` }),
    truth: (_t, p) => `tenant IN (SELECT id FROM "${p}" WHERE active)`,
    columns: "*",
  },
];

type Expect = "rows" | "refused" | "either";

interface Subset {
  label: string;
  where?: string;
  /** Values for `$1`, `$2`, ... in `where`. */
  params?: string[];
  orderBy?: string;
  limit?: number | string;
  offset?: number | string;
  /** The filter with its parameters written out, when it differs from `where`. */
  truthWhere?: string;
  /** No statement stands for this request: it can only be refused. */
  noTruth?: boolean;
  expect: Expect;
  /** Uses a column outside the narrow shape's list: refusing is fine there. */
  hidden?: boolean;
  /** Rows that tie in the ordering may come in any order: compare these columns' sequence only. */
  ties?: string[];
}

const SUBSETS: Subset[] = [
  // Ordering, limit and offset.
  { label: "the first ten by id", orderBy: "id", limit: 10, expect: "rows" },
  { label: "by id descending, seven after the first five", orderBy: "id DESC", limit: 7, offset: 5, expect: "rows" },
  { label: "by n (nulls last), then id", orderBy: "n, id", expect: "rows" },
  { label: "by n descending (nulls first), then id", orderBy: "n DESC, id", expect: "rows" },
  { label: "by n nulls first, then id", orderBy: "n NULLS FIRST, id", expect: "rows" },
  { label: "by n descending nulls last, id descending, twelve", orderBy: "n DESC NULLS LAST, id DESC", limit: 12, expect: "rows" },
  { label: "by n ascending written out, then id", orderBy: "n ASC, id ASC", limit: 20, expect: "rows" },
  { label: "by name, then id", orderBy: "name, id", expect: "rows" },
  { label: "by name alone (ties)", orderBy: "name", expect: "rows", ties: ["name"] },
  { label: "by price descending, then id, five", orderBy: "price DESC, id", limit: 5, expect: "rows" },
  { label: "by time, then id, nine after three", orderBy: "at, id", limit: 9, offset: 3, expect: "rows" },
  { label: "by flag, then id", orderBy: "flag, id", expect: "rows" },
  { label: "by tenant, n descending, id", orderBy: "tenant, n DESC, id", expect: "rows" },
  { label: "by a quoted column name", orderBy: '"id" DESC', limit: 3, expect: "rows" },
  { label: "an offset past the end", orderBy: "id", limit: 5, offset: 1000, expect: "rows" },
  { label: "an offset and no limit", orderBy: "id", offset: 55, expect: "rows" },
  { label: "one row", orderBy: "id", limit: 1, expect: "rows" },
  { label: "a limit larger than the table", orderBy: "id", limit: 100000, expect: "rows" },
  { label: "by an expression", orderBy: "n % 5, id", expect: "either" },
  { label: "by lower(name)", orderBy: "lower(name), id", expect: "either" },
  { label: 'by name COLLATE "C"', orderBy: 'name COLLATE "C", id', expect: "either" },
  { label: "by a note the narrow shape does not carry", orderBy: "note DESC", limit: 3, expect: "rows", hidden: true },

  // Filters.
  { label: "n > 25", where: "n > 25", expect: "rows" },
  { label: "n IS NULL", where: "n IS NULL", expect: "rows" },
  { label: "name LIKE", where: "name LIKE 'a%'", expect: "rows" },
  { label: "name ILIKE", where: "name ILIKE 'B%'", expect: "rows" },
  { label: "a decimal bound", where: "price >= 50.25", expect: "rows" },
  { label: "BETWEEN on decimals", where: "price BETWEEN 10 AND 20.5", expect: "rows" },
  { label: "a time bound", where: "at >= '2026-01-10 00:00:00+00'", expect: "rows" },
  { label: "flag IS NOT TRUE", where: "flag IS NOT TRUE", expect: "rows" },
  { label: "a bare boolean column", where: "flag", expect: "rows" },
  { label: "IN a list", where: "n IN (1, 5, 12, 37)", expect: "rows" },
  { label: "OR of two null tests", where: "name IS NULL OR n IS NULL", expect: "rows" },
  { label: "NOT of an AND", where: "NOT (n > 10 AND tenant = 2)", expect: "rows" },
  { label: "true", where: "true", expect: "rows" },
  { label: "false", where: "false", expect: "rows" },
  { label: "a filter that is NULL for every row", where: "n > NULL", expect: "either" },
  { label: "an array that contains a value", where: "tags @> ARRAY['a']", expect: "either" },
  { label: "a JSON document that contains another", where: `j @> '{"a": 1}'`, expect: "either" },
  { label: "a JSON field", where: "j ->> 'k' = 'u'", expect: "either" },
  { label: "lower() in the filter", where: "lower(name) = 'beta'", expect: "either" },
  { label: "arithmetic in the filter", where: "n + tenant > 40", expect: "either" },
  { label: "a cast in the filter", where: "n::text LIKE '1%'", expect: "either" },
  { label: "a filter on a note the narrow shape does not carry", where: "note = 'note 17' OR note = 'note 29'", expect: "rows", hidden: true },
  { label: "a filter that ends in a line comment", where: "n > 30 -- and nothing else", truthWhere: "n > 30", orderBy: "id", limit: 50, expect: "either" },
  { label: "a filter with a block comment", where: "n > /* more than */ 30", truthWhere: "n > 30", expect: "either" },
  { label: "a filter, an order and a limit together", where: "n >= 10 AND flag IS NOT NULL", orderBy: "price DESC NULLS LAST, id", limit: 8, offset: 2, expect: "rows" },

  // Parameters. The shape's own parameters come first in the statement, so these move.
  { label: "two parameters", where: "n > $1 AND name LIKE $2", params: ["20", "%a%"], truthWhere: "n > 20 AND name LIKE '%a%'", expect: "rows" },
  { label: "a parameter with an order and a limit", where: "tenant = $1", params: ["3"], truthWhere: "tenant = 3", orderBy: "n DESC NULLS LAST, id", limit: 4, expect: "rows" },
  { label: "a parameter used twice", where: "n = $1 OR tenant = $1", params: ["2"], truthWhere: "n = 2 OR tenant = 2", expect: "rows" },
  { label: "a parameter that looks like SQL", where: "name = $1", params: ["x' OR '1'='1"], truthWhere: "name = 'x'' OR ''1''=''1'", expect: "rows" },
  { label: "text that looks like a parameter inside a string", where: "note = 'costs $1' OR n = $1", params: ["5"], truthWhere: "note = 'costs $1' OR n = 5", expect: "rows", hidden: true },
  { label: "a parameter in a list", where: "n IN ($1, $2, $3)", params: ["1", "5", "12"], truthWhere: "n IN (1, 5, 12)", expect: "rows" },

  // Requests that stand for no statement, or for one Postgres refuses.
  { label: "a column that does not exist", where: "nope = 1", noTruth: true, expect: "refused" },
  { label: "a filter cut short", where: "n >", noTruth: true, expect: "refused" },
  { label: "two statements in the filter", where: "1 = 1; SELECT 1", noTruth: true, expect: "refused" },
  { label: "an order by a column that does not exist", orderBy: "nope", noTruth: true, expect: "refused" },
  { label: "two statements in the order", orderBy: "id; SELECT 1", noTruth: true, expect: "refused" },
  { label: "a limit and no order", limit: 5, noTruth: true, expect: "refused" },
  { label: "a negative limit", orderBy: "id", limit: -1, noTruth: true, expect: "refused" },
  { label: "a limit that is no whole number", orderBy: "id", limit: 2.5, noTruth: true, expect: "refused" },
  { label: "a limit that is no number", orderBy: "id", limit: "ten", noTruth: true, expect: "refused" },
  { label: "a negative offset", orderBy: "id", offset: -1, noTruth: true, expect: "refused" },
  { label: "a limit of zero", orderBy: "id", limit: 0, expect: "either" },
  { label: "a limit beyond what Postgres can count", orderBy: "id", limit: "99999999999999999999", noTruth: true, expect: "either" },
  { label: "a parameter that is not given", where: "n = $1", noTruth: true, expect: "refused" },
  { label: "a number compared with text that is no number", where: "n = 'many'", noTruth: true, expect: "refused" },
  { label: "a subquery in the filter", where: "id IN (SELECT 1)", truthWhere: "id IN (SELECT 1)", expect: "either" },
];

const TRANSPORTS = ["query string", "POST body"] as const;
type Transport = (typeof TRANSPORTS)[number];
const PHASES = ["at the start", "after changes"] as const;

function ask(port: number, base: Record<string, string>, s: Subset, how: Transport): Promise<HttpResult> {
  if (how === "query string") {
    const params: Record<string, string> = { ...base, offset: "-1" };
    if (s.where !== undefined) params.subset__where = s.where;
    if (s.orderBy !== undefined) params.subset__order_by = s.orderBy;
    if (s.limit !== undefined) params.subset__limit = String(s.limit);
    if (s.offset !== undefined) params.subset__offset = String(s.offset);
    (s.params ?? []).forEach((value, i) => (params[`subset__params[${i + 1}]`] = value));
    return request(port, `/v1/shape?${qs(params)}`, { timeoutMs: 10_000 });
  }
  const body: Record<string, unknown> = {};
  if (s.where !== undefined) body.where = s.where;
  if (s.orderBy !== undefined) body.order_by = s.orderBy;
  if (s.limit !== undefined) body.limit = typeof s.limit === "string" && /^-?\d+(\.\d+)?$/.test(s.limit) ? Number(s.limit) : s.limit;
  if (s.offset !== undefined) body.offset = s.offset;
  if (s.params) body.params = Object.fromEntries(s.params.map((value, i) => [String(i + 1), value]));
  return request(port, `/v1/shape?${qs({ ...base, offset: "-1" })}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
    timeoutMs: 10_000,
  });
}

/** The columns of a canonical row, to compare the order of rows that tie. */
function pick(row: Record<string, unknown>, columns: string[]): string {
  return JSON.stringify(columns.map((c) => (row[c] === null || row[c] === undefined ? null : String(row[c]))));
}

/**
 * What is wrong with this answer, or undefined. `want` is what Postgres returned for the
 * statement, or null when there is none or Postgres refused it.
 */
function judge(res: HttpResult, want: Array<Record<string, unknown>> | null, s: Subset, expect: Expect): string | undefined {
  if (res.status === 0 || res.status >= 500) return `answered ${res.status} ${brief(res.body, 160)}`;
  if (res.status >= 400) return expect === "rows" && want ? `refused: ${res.status} ${brief(res.body, 160)}` : undefined;
  if (res.status !== 200) return `answered ${res.status}`;
  let data: Array<{ key?: unknown; value?: Record<string, unknown>; headers?: Record<string, unknown> }>;
  try {
    const parsed = JSON.parse(res.body) as { metadata?: unknown; data?: unknown };
    if (!parsed || Array.isArray(parsed) || !Array.isArray(parsed.data)) {
      return `answered 200 with something that is no subset snapshot: ${brief(res.body, 120)}`;
    }
    data = parsed.data as typeof data;
  } catch {
    return `answered 200 with a body that is not JSON: ${brief(res.body, 120)}`;
  }
  if (!want) return `answered 200 with ${data.length} rows; Postgres refuses the statement or there is none`;
  if (expect === "refused") return `answered 200 with ${data.length} rows; this request should be refused`;
  const got = data.map((item) => item.value ?? {});
  const gotRows = got.map(canonicalRow);
  const wantRows = want.map(canonicalRow);
  if (gotRows.length !== wantRows.length) return `Postgres returns ${wantRows.length} rows, the server ${gotRows.length}`;
  if (s.orderBy && !s.ties) {
    const at = wantRows.findIndex((row, i) => row !== gotRows[i]);
    if (at >= 0) return `row ${at + 1} of ${wantRows.length}: Postgres has ${brief(wantRows[at] ?? "", 150)}, the server ${brief(gotRows[at] ?? "", 150)}`;
    return undefined;
  }
  const sortedGot = [...gotRows].sort();
  const sortedWant = [...wantRows].sort();
  const at = sortedWant.findIndex((row, i) => row !== sortedGot[i]);
  if (at >= 0) return `other rows than Postgres: it has ${brief(sortedWant[at] ?? "", 150)}, the server ${brief(sortedGot[at] ?? "", 150)}`;
  if (s.ties) {
    const columns = s.ties;
    const off = want.findIndex((row, i) => pick(row, columns) !== pick(got[i] ?? {}, columns));
    if (off >= 0) return `row ${off + 1} is out of order: Postgres has ${pick(want[off] ?? {}, columns)}, the server ${pick(got[off] ?? {}, columns)}`;
  }
  return undefined;
}

describe("subset snapshots return what Postgres returns", { skip: !pgAvailable }, () => {
  const tag = uniqueTag().toLowerCase();
  const table = `ss_${tag}`;
  const parents = `ssp_${tag}`;
  let admin: PostgresWireClient;
  let server: TargetServer | undefined;
  let setupError: string | undefined;
  /** "<phase> | <base> | <subset> | <transport>" to what is wrong with the answer. */
  const found = new Map<string, string | undefined>();
  const shapes = new Map<string, string>();
  let health: boolean | undefined;
  let answered = 0;
  /** Requests for which either outcome is fine, and that were refused. */
  const declined = new Set<string>();

  async function round(phase: string): Promise<void> {
    for (const base of BASES) {
      const baseParams = base.params(table, parents);
      for (const s of SUBSETS) {
        let want: Array<Record<string, unknown>> | null = null;
        if (!s.noTruth) {
          const parts = [`(${base.truth(table, parents)})`];
          const filter = s.truthWhere ?? s.where;
          if (filter !== undefined) parts.push(`(${filter}\n)`);
          let sql = `SELECT ${base.columns} FROM "${table}" WHERE ${parts.join(" AND ")}`;
          if (s.orderBy !== undefined) sql += ` ORDER BY ${s.orderBy}`;
          if (s.limit !== undefined) sql += ` LIMIT ${s.limit}`;
          if (s.offset !== undefined) sql += ` OFFSET ${s.offset}`;
          want = await rowsOf(admin, sql).then(
            // Postgres prints a boolean as t or f; the server sends true or false.
            (rows) => rows.map((row) => ("flag" in row && row.flag !== null ? { ...row, flag: row.flag === "t" ? "true" : "false" } : row)),
            () => null,
          );
        }
        // A column the narrow shape does not carry: Postgres can still filter and order by
        // it, and the server may decline to.
        const expect: Expect = s.hidden && base.narrow && s.expect === "rows" ? "either" : s.expect;
        for (const how of TRANSPORTS) {
          const res = await ask(server!.port, baseParams, s, how);
          if (res.status === 200) answered++;
          else if (expect === "either" && want) declined.add(s.label);
          found.set(`${phase} | ${base.label} | ${s.label} | ${how}`, judge(res, want, s, expect));
        }
      }
    }
  }

  before(async () => {
    try {
      admin = await openAdmin();
      await admin.query(`CREATE TABLE "${parents}" (id int PRIMARY KEY, active boolean NOT NULL)`);
      await admin.query(`INSERT INTO "${parents}" VALUES (1, true), (2, false), (3, true)`);
      await admin.query(
        `CREATE TABLE "${table}" (id int PRIMARY KEY, tenant int NOT NULL, name text, n int, price numeric(10,2), at timestamptz, tags text[], j jsonb, flag boolean, note text)`,
      );
      await admin.query(`INSERT INTO "${table}"
        SELECT g, 1 + g % 3,
          CASE WHEN g % 11 = 0 THEN NULL ELSE (ARRAY['alpha','Beta','gamma','delta','Echo','zeta','beta'])[1 + g % 7] || CASE WHEN g % 4 = 0 THEN '' ELSE '-' || (g % 5) END END,
          CASE WHEN g % 7 = 0 THEN NULL ELSE (g * 37) % 50 END,
          CASE WHEN g % 9 = 0 THEN NULL ELSE ((g * 131) % 10000) / 100.0 END,
          CASE WHEN g % 8 = 0 THEN NULL ELSE timestamptz '2026-01-01 00:00:00+00' + ((g * 37) % 400) * interval '1 hour' END,
          CASE WHEN g % 6 = 0 THEN NULL ELSE ARRAY[(ARRAY['a','b','c'])[1 + g % 3], (ARRAY['x','y'])[1 + g % 2]] END,
          CASE WHEN g % 5 = 0 THEN NULL ELSE jsonb_build_object('a', g % 4, 'k', (ARRAY['u','v'])[1 + g % 2]) END,
          CASE g % 3 WHEN 0 THEN true WHEN 1 THEN false ELSE NULL END,
          'note ' || g
        FROM generate_series(1, 60) g`);
      await admin.query(`INSERT INTO "${table}" (id, tenant, name, n, note) VALUES (61, 1, 'x'' OR ''1''=''1', 5, 'costs $1')`);
      server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });

      await round(PHASES[0]);

      // A plain read of each shape before the table changes, to see afterwards that
      // subset requests did not disturb what followers of the shape get.
      for (const base of BASES) {
        const res = await request(server.port, `/v1/shape?${qs({ ...base.params(table, parents), offset: "-1" })}`, { timeoutMs: 10_000 });
        shapes.set(base.label, `${res.status} ${res.headers["electric-handle"] ?? ""}`);
      }

      await admin.query(`UPDATE "${table}" SET n = (coalesce(n, 3) * 7) % 50, flag = NOT coalesce(flag, false) WHERE id % 4 = 1`);
      await admin.query(`UPDATE "${table}" SET name = NULL, price = price + 11.11 WHERE id % 10 = 3`);
      await admin.query(`UPDATE "${table}" SET tenant = 1 + (tenant % 3) WHERE id % 6 = 2`);
      await admin.query(`DELETE FROM "${table}" WHERE id % 13 = 5`);
      await admin.query(`INSERT INTO "${table}" (id, tenant, name, n, price, at, flag, note) SELECT 100 + g, 1 + g % 3, 'new-' || g, g * 3, g + 0.5, timestamptz '2026-02-01 00:00:00+00' + g * interval '1 day', g % 2 = 0, 'note ' || (100 + g) FROM generate_series(1, 12) g`);
      await admin.query(`UPDATE "${parents}" SET active = NOT active WHERE id = 2`);

      await round(PHASES[1]);
      health = (await server.health(2_000)).ok;
    } catch (err) {
      setupError = String((err as Error)?.stack ?? err).slice(0, 600);
    }
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    await admin?.query(`DROP TABLE IF EXISTS "${table}", "${parents}"`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  for (const phase of PHASES) {
    describe(phase, () => {
      for (const base of BASES) {
        describe(base.label, () => {
          for (const s of SUBSETS) {
            for (const how of TRANSPORTS) {
              it(`${s.label} (${how})`, () => {
                assert.equal(setupError, undefined, "the scenario could not be set up");
                const key = `${phase} | ${base.label} | ${s.label} | ${how}`;
                assert.ok(found.has(key), "the request was not made");
                const wrong = found.get(key);
                assert.equal(wrong, undefined, wrong);
              });
            }
          }
        });
      }
    });
  }

  it("every shape could be read in the ordinary way between the subset requests", () => {
    assert.equal(setupError, undefined, "the scenario could not be set up");
    for (const base of BASES) assert.match(shapes.get(base.label) ?? "", /^200 \S+/, base.label);
  });

  it("the server is healthy after all of them, and most were answered", (t) => {
    assert.equal(setupError, undefined, "the scenario could not be set up");
    assert.equal(health, true);
    t.diagnostic(`${answered} of ${found.size} requests were answered with rows; declined although Postgres would answer: ${[...declined].join("; ") || "none"}`);
    assert.ok(answered > found.size / 2, `only ${answered} of ${found.size} requests were answered`);
  });
});
