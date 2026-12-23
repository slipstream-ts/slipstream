/**
 * char(n) / bpchar values are compared as Postgres compares them (issue 309).
 *
 * Postgres pads 'a' to 'a  ' in a char(3) column and ignores the padding when it compares,
 * hashes or converts the value to text; only LIKE, regular expressions, octet_length() and
 * concat()/format() see it. Every shape filter and live query below is compared with what
 * Postgres answers: at first sync, after writes that move rows in and out, and for a new client.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import {
  PostgresWireClient,
  startServer,
  type RunningSlipstreamServer,
} from "../src/index.ts";
import { compileWhereClause } from "../src/where/evaluator.ts";
import { runWithEvalLimits } from "../src/live/eval-limits.ts";
import type { RelationInfo } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();

describe("char(n) in shape filters, without Postgres", () => {
  const rel: RelationInfo = {
    oid: 1,
    schema: "public",
    table: "t",
    replicaIdentity: "f",
    defaultCollation: { name: "C", byteOrder: true, asciiCase: true, deterministic: true },
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
      { name: "ch", typeOid: 1042, typeName: "bpchar", typeMod: 7, isKey: false },
      { name: "t", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      { name: "vc", typeOid: 1043, typeName: "varchar", typeMod: 7, isKey: false },
    ],
  };
  const row = { id: "1", ch: "a  ", t: "a ", vc: "a " };
  const holds = (where: string, params?: Record<string, string>): boolean =>
    compileWhereClause(where, params).evaluate(row, rel);

  it("ignores the padding next to a constant, a parameter, varchar and another char(n)", () => {
    assert.equal(holds("ch = 'a'"), true);
    assert.equal(holds("ch = 'a  '"), true);
    assert.equal(holds("ch = 'a '"), true);
    assert.equal(holds("ch = $1", { "1": "a" }), true);
    assert.equal(holds("ch <> 'a'"), false);
    assert.equal(holds("ch IN ('a', 'b')"), true);
    assert.equal(holds("ch NOT IN ('a', 'b')"), false);
    assert.equal(holds("ch = ANY('{a,b}')"), true);
    assert.equal(holds("ch IS DISTINCT FROM 'a'"), false);
    assert.equal(holds("ch = vc"), true);
    assert.equal(holds("ch = 'a'::char(3)"), true);
    assert.equal(holds("ch BETWEEN 'a' AND 'a '"), true);
    // ARRAY[ch, 'a  '] is a char(n)[]: the quoted element compares without its padding.
    assert.equal(holds("ARRAY[ch, 'a  '] = ARRAY[ch, ch]"), true);
    assert.equal(holds("ARRAY['a  ', ch] = ARRAY[ch, ch]"), true);
    assert.equal(holds("ARRAY[t, ch] = ARRAY[t, t]"), false); // text[]: 'a' <> 'a '
  });

  it("compares as text next to text: only the char(n) side loses its padding", () => {
    assert.equal(holds("ch = t"), false); // 'a' = 'a '
    assert.equal(holds("ch = 'a'::text"), true);
    assert.equal(holds("ch = 'a '::text"), false);
    assert.equal(holds("ch = ANY(ARRAY['a ', 'b'])"), false); // ARRAY['a ', 'b'] is text[]
    assert.equal(holds("ch::text = 'a'"), true);
    assert.equal(holds("length(ch) = 1"), true);
    assert.equal(holds("ch || '|' = 'a|'"), true);
  });

  it("LIKE and concat() see the padding", () => {
    assert.equal(holds("ch LIKE 'a'"), false);
    assert.equal(holds("ch LIKE 'a  '"), true);
    assert.equal(holds("concat(ch, '|') = 'a  |'"), true);
    // GREATEST and LEAST give the padded text of the argument they pick.
    assert.equal(holds("greatest(ch, ch) LIKE 'a'"), false);
    assert.equal(holds("least(ch, 'zz') LIKE 'a  '"), true);
    assert.equal(holds("concat(least(ch, 'b'::text), '|') = 'a  |'"), true);
    assert.equal(holds("concat(greatest(ch, 'zz'), '|') = 'zz|'"), true);
  });

  it("ANY over COALESCE, || and GREATEST of varchar[] compares as char(n) next to char(n)", () => {
    const arel: RelationInfo = {
      ...rel,
      columns: [
        ...rel.columns,
        { name: "vcs", typeOid: 1015, typeName: "varchar", typeMod: 7, isKey: false, dimensions: 1 },
      ],
    };
    const arow = { ...row, vcs: '{"a ",zz}' };
    const aholds = (where: string): boolean => compileWhereClause(where).evaluate(arow, arel);
    assert.equal(aholds("ch = ANY(vcs)"), true);
    assert.equal(aholds("ch = ANY(coalesce(vcs, vcs))"), true);
    assert.equal(aholds("ch = ANY(vcs || vcs)"), true);
    assert.equal(aholds("ch = ANY(greatest(vcs, vcs))"), true);
    assert.equal(aholds("ch = ANY(least(vcs, vcs))"), true);
    assert.equal(aholds("ch::text = ANY(vcs || vcs)"), false); // text 'a' = varchar 'a '
    // So does a cast to varchar[] inside them.
    assert.equal(aholds(`ch = ANY(coalesce('{"a  "}'::varchar[], '{z}'::varchar[]))`), true);
    assert.equal(aholds(`ch = ANY('{"a  "}'::varchar[] || '{z}'::varchar[])`), true);
    assert.equal(aholds(`ch = ANY(coalesce('{"a  "}'::text[], '{z}'))`), false); // text[]
    // ARRAY[ch] keeps its elements' padding as text inside them too.
    assert.equal(holds(`coalesce(ARRAY[ch], ARRAY[ch])::text = '{"a  "}'`), true);
    assert.equal(holds(`greatest(ARRAY[ch], ARRAY[ch])::text = '{"a  "}'`), true);
    assert.equal(holds(`least(ARRAY[ch], ARRAY[ch])::text = '{"a  "}'`), true);
    // ARRAY[ch] compared with an array literal compares its elements as char(n).
    assert.equal(holds(`ARRAY[ch] = '{"a "}'`), true);
    assert.equal(holds(`ARRAY[ch] @> '{"a "}'`), true);
    assert.equal(holds(`ARRAY[ch] <@ '{"a ",b}'`), true);
    assert.equal(holds(`ARRAY[ch] && '{"a "}'`), true);
    assert.equal(holds(`ARRAY[ch] IN ('{"a "}', '{z}')`), true);
    assert.equal(holds(`ARRAY[vc] = '{"a"}'`), false); // varchar[]: 'a ' <> 'a'
    // A char(n)[] picked by COALESCE / GREATEST is read without its elements' padding.
    assert.equal(holds(`coalesce(NULL::bpchar[], '{"a  "}')::text[] = ARRAY[ch::text]`), true);
    assert.equal(holds(`greatest('{"a  "}'::bpchar[], '{"a "}'::bpchar[])::text[] = ARRAY[ch::text]`), true);
    // So is ARRAY[ch] || vc, a char(n)[]: its varchar element compares without its spaces,
    // and printed it keeps them.
    assert.equal(holds(`(ARRAY[ch] || vc)::text[] = ARRAY[ch::text, ch::text]`), true);
    assert.equal(holds(`(ARRAY[ch] || vc)::text = '{"a  ","a "}'`), true);
    // A char(n)[] built by || compares an array literal's elements as char(n) too.
    assert.equal(holds(`(ARRAY[ch] || ARRAY[ch]) = '{"a ","a "}'`), true);
    assert.equal(holds(`(ARRAY[ch] || ARRAY[ch]) @> '{"a "}'`), true);
    assert.equal(holds(`(ARRAY[ch] || ARRAY[ch]) IN ('{"a ","a "}', '{z}')`), true);
    // An array literal picked by COALESCE next to a bpchar[] prints its elements' spaces.
    assert.equal(holds(`coalesce(NULL::bpchar[], '{"a  "}')::text = '{"a  "}'`), true);
    assert.equal(holds(`greatest(NULL::bpchar[], '{"a  "}')::text = '{"a  "}'`), true);
    // GREATEST parses an array literal before trimming it, so the picked argument is the same.
    assert.equal(holds(`greatest(ARRAY[ch, 'z'], '{"a  ",b}')::text = '{"a  ",z}'`), true);
    assert.equal(holds(`least(ARRAY[ch, 'b'], '{"a  ",z}')::text = '{"a  ",b}'`), true);
    // NULLIF parses an array literal before trimming its elements.
    const crel: RelationInfo = {
      ...rel,
      columns: [...rel.columns, { name: "chs", typeOid: 1014, typeName: "bpchar", typeMod: 7, isKey: false, dimensions: 1 }],
    };
    const cholds = (where: string): boolean => compileWhereClause(where).evaluate({ ...row, chs: '{"a  "}' }, crel);
    assert.equal(cholds(`nullif(chs, '{"a  "}') IS NULL`), true);
    assert.equal(cholds(`nullif(chs, '{"a"}') IS NULL`), true);
  });

  it("BETWEEN SYMMETRIC is the forward test or the reversed one", () => {
    // vc = 'a ': vc >= ch (as char(n)) and vc <= 'a'::text fails; reversed both hold.
    assert.equal(holds("vc BETWEEN SYMMETRIC ch AND 'a'::text"), true);
    assert.equal(holds("vc NOT BETWEEN SYMMETRIC ch AND 'a'::text"), false);
  });

  it("a cast to char(n) cuts the value to n characters", () => {
    assert.equal(holds("'abc'::char(2) = 'ab'"), true);
    assert.equal(holds("'abc'::char = 'a'"), true);
    assert.equal(holds("'abc'::bpchar = 'abc  '"), true);
  });

  it("refuses or charges the padding a cast to char(n) builds", () => {
    // Postgres refuses char(n) over 10485760; a padded value over the value limit is refused.
    assert.throws(() => compileWhereClause("ch::char(10485761) = 'a'"), /cannot exceed 10485760/);
    assert.throws(() => compileWhereClause("concat(ch::char(2000000), '|') LIKE 'a%'"), /cast to char\(n\)/);
    // Inside an evaluation slice the padding counts against the byte limits.
    const tight = { maxEvalMs: 0, maxValueBytes: 8, maxBuiltBytes: 8 };
    for (const where of ["concat(ch::char(32), '|') LIKE 'a%'", "ARRAY[ch]::char(32)[]::text LIKE '%a%'"]) {
      const filter = compileWhereClause(where);
      assert.equal(filter.evaluate(row, rel), true);
      assert.throws(() => runWithEvalLimits(tight, () => filter.evaluate(row, rel)), /cast to char\(n\)/);
    }
  });
});

describe("char(n) against Postgres", { skip: !pgAvailable && "needs a live Postgres" }, () => {
  const tag = `${process.pid}_${Date.now().toString(36)}`;
  const S = `padded_${tag}`;
  let admin: PostgresWireClient;
  let server: RunningSlipstreamServer;

  type Row = Record<string, unknown>;

  async function pgRows(sql: string): Promise<Row[]> {
    const res = await admin.query(sql);
    return (res[0]?.rows ?? []) as Row[];
  }

  /** A client that keeps the rows of a shape or a live query. */
  class Client {
    readonly rows = new Map<string, Row>();
    private handle: string | undefined;
    private offset = "-1";
    private readonly path: string;
    private readonly params: Record<string, string>;
    constructor(path: string, params: Record<string, string>) {
      this.path = path;
      this.params = params;
    }

    lines(withValue: boolean): string {
      return [...this.rows.values()]
        .map((r) => (withValue ? `${r.id}=${r.v === null || r.v === undefined ? "NULL" : `'${String(r.v)}'`}` : String(r.id)))
        .sort()
        .join(" ");
    }

    private async request(live: boolean): Promise<boolean> {
      const q = new URLSearchParams({
        ...this.params,
        offset: this.offset,
        ...(this.handle ? { handle: this.handle } : {}),
        ...(live ? { live: "true" } : {}),
      });
      const res = await fetch(`http://127.0.0.1:${server.port}${this.path}?${q}`);
      const body = await res.text();
      assert.equal(res.status, 200, `${JSON.stringify(this.params)}: ${body}`);
      this.handle = res.headers.get("electric-handle") ?? this.handle;
      this.offset = res.headers.get("electric-offset") ?? this.offset;
      let upToDate = false;
      for (const m of JSON.parse(body) as Array<{ key: string; value?: Row; headers: Record<string, string> }>) {
        const op = m.headers.operation;
        if (op === "insert") this.rows.set(m.key, { ...m.value });
        else if (op === "update") this.rows.set(m.key, { ...this.rows.get(m.key), ...m.value });
        else if (op === "delete") this.rows.delete(m.key);
        if (m.headers.control === "up-to-date") upToDate = true;
      }
      return upToDate;
    }

    async sync(): Promise<void> {
      while (!(await this.request(false)));
    }

    async catchUp(want: string, withValue: boolean): Promise<void> {
      const deadline = Date.now() + 8000;
      while (this.lines(withValue) !== want && Date.now() < deadline) await this.request(true);
    }
  }

  interface Check {
    label: string;
    path: string;
    params: Record<string, string>;
    truth: string;
    withValue: boolean;
  }

  const q = (sql: string): string =>
    sql.replaceAll("{t}", `"${S}".t`).replaceAll("{u}", `"${S}".u`).replaceAll("{g}", `"${S}".g`);
  const shape = (where: string, params?: Record<string, string>): Check => ({
    label: `shape where ${where}`,
    path: "/v1/shape",
    params: { table: `${S}.t`, where: q(where), ...(params ? Object.fromEntries(Object.entries(params).map(([k, v]) => [`params[${k}]`, v])) : {}) },
    truth: `SELECT id::text AS id FROM {t} WHERE ${where.replace(/\$(\d)/g, (_m, n: string) => `'${params![n]}'`)}`,
    withValue: false,
  });
  const rowsWhere = (where: string): Check => ({
    label: `live query WHERE ${where}`,
    path: "/v1/query",
    params: { sql: q(`SELECT id FROM {t} WHERE ${where}`) },
    truth: `SELECT id::text AS id FROM {t} WHERE ${where}`,
    withValue: false,
  });
  // A cast to text drops char(n) padding, so bare char(n) outputs are read with
  // format('%s'), which prints the value as Postgres sends it.
  const valueOf = (expr: string, padded = false): Check => ({
    label: `live query of ${expr}`,
    path: "/v1/query",
    params: { sql: q(`SELECT id, ${expr} AS v FROM {t}`) },
    truth: padded
      ? `SELECT id::text AS id, CASE WHEN ${expr} IS NOT NULL THEN format('%s', ${expr}) END AS v FROM {t}`
      : `SELECT id::text AS id, (${expr})::text AS v FROM {t}`,
    withValue: true,
  });

  const query = (sql: string): Check => ({
    label: `live query ${sql}`,
    path: "/v1/query",
    params: { sql: q(sql) },
    truth: `SELECT id::text AS id FROM (${sql}) s`,
    withValue: false,
  });

  const valueQuery = (sql: string, padded = false): Check => ({
    label: `live query ${sql}`,
    path: "/v1/query",
    params: { sql: q(sql) },
    truth: padded
      ? `SELECT id::text AS id, CASE WHEN v IS NOT NULL THEN format('%s', v) END AS v FROM (${sql}) s`
      : `SELECT id::text AS id, v::text AS v FROM (${sql}) s`,
    withValue: true,
  });

  const CHECKS: Check[] = [
    valueQuery("SELECT id, (ARRAY[ch, nm] @> ARRAY['z '::name])::text AS v FROM {t} CROSS JOIN (VALUES ('z '::name)) s(nm)"),
    shape("greatest(ARRAY[ch], ARRAY['z '::name]) @> ARRAY['z '::name]"),
    shape("least(ARRAY[ch], '{\"0 \"}'::name[]) @> ARRAY['0 '::name]"),
    shape("ARRAY[ch, NULLIF('z '::name, 'x')] @> ARRAY['z '::name]"),
    rowsWhere("ARRAY[ch, NULLIF('z '::name, 'x')] @> ARRAY['z '::name]"),
    valueOf("(lag(ch, 1, 'z '::name) OVER (PARTITION BY id) = 'z '::name)::text"),
    valueOf("lead(ch, 1, 'z '::name) OVER (ORDER BY id)"),
    valueOf(`(to_json(CASE WHEN id = 10 THEN ROW(ch) ELSE ROW(t) END)::text LIKE '%"a  "%')::text`),
    valueOf(`(to_json(COALESCE(ROW(ch), ROW(t)))::text LIKE '%"a  "%')::text`),
    shape("ARRAY[ch, 'z '::name] @> ARRAY['z '::name]"),
    rowsWhere("ARRAY[ch, 'z '::name] @> ARRAY['z '::name]"),
    valueOf("coalesce(ch, 'x'::name)", true),
    valueQuery("SELECT id, ch AS v FROM {t} UNION ALL SELECT 99 AS id, 'x'::name AS v", true),
    shape("coalesce(ch, 'x'::name) LIKE 'a'"),
    // bpchar and varchar convert to name but not back: these arrays are name[], whose name
    // elements keep their spaces.
    shape("ARRAY[vc, 'z '::name] @> ARRAY['z '::name]"),
    shape("(chs || 'z '::name) @> ARRAY['z '::name]"),
    shape("coalesce(chs, ARRAY['z '::name]) @> ARRAY['z '::name]"),
    valueOf("(ARRAY[ch, 'z '::name] @> ARRAY['z '::name])::text"),
    valueOf("(ARRAY['z '::name, ch] @> ARRAY['z '::name])::text"),
    // (A NULL array || an element is NULL in the engine but {"z "} in Postgres: rows without chs left out.)
    valueQuery("SELECT id, ((chs || 'z '::name) @> ARRAY['z '::name])::text AS v FROM {t} WHERE chs IS NOT NULL"),
    valueOf("(coalesce(chs, ARRAY['z '::name]) @> ARRAY['z '::name])::text"),
    valueOf("ARRAY[ch, 'z '::name]::text"),
    // NULLIF of a name is a name, so the array is still name[] in live queries too.
    valueOf("(ARRAY[ch, nullif('z '::name, 'x')] @> ARRAY['z '::name])::text"),
    // A name group key stays name after GROUP BY, and char(n) USING name merges as name.
    valueQuery("SELECT min(id) AS id, (ARRAY[ch, 'z '::name] @> ARRAY['z '::name])::text AS v FROM {t} GROUP BY ch"),
    valueQuery("SELECT min(id) AS id, (ARRAY[ch, nm] @> ARRAY[nm])::text AS v FROM (SELECT id, ch, 'z '::name AS nm FROM {t}) s GROUP BY ch, nm"),
    valueQuery("SELECT r.id, (v = 'z '::name)::text AS v FROM (SELECT ch AS v FROM {t} WHERE id = 10) l RIGHT JOIN (SELECT id, 'z '::name AS v FROM {t}) r USING (v)"),
    valueQuery("SELECT r.id, (v = 'a'::name)::text AS v FROM (SELECT ch AS v FROM {t} WHERE id = 10) l FULL JOIN (SELECT id, ch::name AS v FROM {t}) r USING (v)"),
    valueQuery("SELECT r.id, v AS v FROM (SELECT ch AS v FROM {t} WHERE id = 10) l FULL JOIN (SELECT id, ch::name AS v FROM {t}) r USING (v)", true),
    // lag/lead of char(n) with a name default return a name: the default keeps its space and a
    // returned char(n) value loses its padding.
    valueQuery("SELECT id, (lag(ch, 1, 'z '::name) OVER (ORDER BY id) = 'z '::name)::text AS v FROM {t}"),
    valueQuery("SELECT id, lag(ch, 1, 'z '::name) OVER (ORDER BY id) AS v FROM {t}", true),
    query("SELECT id FROM (SELECT id, lead(ch, 1, 'z '::name) OVER (ORDER BY id) AS l FROM {t}) s WHERE l = 'z '::name"),
    valueOf("CASE 'a  ' WHEN ch THEN 'yes' ELSE 'no' END"),
    valueOf("ARRAY['a'::char(3)]::char(3)", true),
    shape(`chs::char(3) = '{"a'`),
    valueOf("(ROW(ROW(ch), id) = ROW(ROW(ch), id))::text"),
    query(`SELECT id FROM {t} WHERE '{"a  ",zz}' IN (SELECT chs FROM {t})`),
    query("SELECT l.id FROM {t} l JOIN {t} r ON ROW(ROW(l.ch), l.id) = ROW(ROW(r.ch), r.id)"),
    valueQuery("SELECT r.id, x AS v FROM (SELECT vc AS x FROM {t} WHERE id = 10) l RIGHT JOIN (SELECT id, ch AS x FROM {t}) r USING (x)"),
    // A text argument (concat_ws separator, format string) loses the padding.
    valueOf("concat_ws('|'::char(3), 'x', ch)"),
    // Scalar and ARRAY subqueries keep char(n) padding in what they return.
    valueOf("(SELECT k FROM {u} WHERE k = 'a')", true),
    valueOf("(SELECT u.k FROM {u} WHERE u.k = t.ch)", true),
    rowsWhere("(SELECT k FROM {u} WHERE k = 'a') = ch"),
    rowsWhere("(SELECT k FROM {u} WHERE k = 'a') = 'a  '"),
    rowsWhere("ch = ANY (ARRAY(SELECT k FROM {u}))"),
    {
      label: "live query of ARRAY(SELECT k ...)",
      path: "/v1/query",
      params: { sql: q("SELECT id, ARRAY(SELECT k FROM {u} WHERE k = 'a') AS v FROM {t}") },
      truth: "SELECT id::text AS id, array_to_string(ARRAY(SELECT k FROM {u} WHERE k = 'a'), ',', '') AS v FROM {t}",
      withValue: true,
    },
    // char(n) values are equal without their padding in set operations and GROUP BY.
    valueQuery("SELECT count(*) AS id, 'x' AS v FROM (SELECT 'a'::char(2) AS c FROM {t} WHERE id = 10 UNION SELECT 'a'::char(3) FROM {t} WHERE id = 10) s"),
    valueQuery("SELECT count(*) AS id, 'x' AS v FROM (SELECT 'a'::char(2) AS c FROM {t} WHERE id = 10 INTERSECT SELECT 'a'::char(3) FROM {t} WHERE id = 10) s"),
    valueQuery("SELECT count(*) AS id, 'x' AS v FROM (SELECT 'a'::char(2) AS c FROM {t} WHERE id = 10 EXCEPT SELECT 'a'::char(3) FROM {t} WHERE id = 10) s"),
    valueQuery("SELECT count(*) AS id, 'x' AS v FROM (SELECT ch AS c FROM {t} UNION SELECT bp FROM {t}) s"),
    valueQuery("SELECT count(*) AS id, ch AS v FROM {t} GROUP BY ch HAVING ch = 'a  '", true),
    valueQuery("SELECT count(*) AS id, ch AS v FROM {t} GROUP BY ch HAVING ch LIKE 'a%'", true),
    // SELECT DISTINCT compares char(n) outputs without their padding.
    valueQuery(
      "SELECT count(*) AS id, 'x' AS v FROM (SELECT DISTINCT c FROM (SELECT 'a'::char(2) AS c FROM {t} WHERE id = 10 UNION ALL SELECT 'a'::char(3) FROM {t} WHERE id = 10) s0) s1"
    ),
    // min/max and lag/first_value return the char(n) value with its padding.
    valueQuery("SELECT min(id) AS id, max(ch) AS v FROM {t} WHERE id = 1", true),
    valueQuery("SELECT min(id) AS id, min(ch) AS v FROM {t} WHERE id IN (1, 10)", true),
    valueQuery("SELECT min(id) AS id, ch AS v FROM {t} WHERE id = 1 GROUP BY ch HAVING max(ch) = 'a  '", true),
    valueQuery("SELECT id, first_value(ch) OVER (ORDER BY id) AS v FROM {t}", true),
    valueQuery("SELECT id, lag(ch) OVER (ORDER BY id) AS v FROM {t}", true),
    valueQuery("SELECT id, lead(ch, 1, 'zz') OVER (ORDER BY id) AS v FROM {t}", true),
    query("SELECT id FROM (SELECT id, lag(ch) OVER (ORDER BY id) AS l FROM {t}) s WHERE l = 'a'"),
    // ARRAY[ch] is a char(n)[] and keeps the padding of its elements.
    {
      label: "live query of ARRAY[ch]",
      path: "/v1/query",
      params: { sql: q("SELECT id, ARRAY[ch] AS v FROM {t} WHERE ch IS NOT NULL") },
      truth: "SELECT id::text AS id, array_to_string(ARRAY[ch], ',') AS v FROM {t} WHERE ch IS NOT NULL",
      withValue: true,
    },
    {
      label: "live query of ARRAY[vc, ch]",
      path: "/v1/query",
      params: { sql: q("SELECT id, ARRAY[vc, ch] AS v FROM {t} WHERE ch IS NOT NULL") },
      truth: "SELECT id::text AS id, array_to_string(ARRAY[vc, ch], ',') AS v FROM {t} WHERE ch IS NOT NULL",
      withValue: true,
    },
    valueOf("to_json(ARRAY[ch]) ->> 0"),
    rowsWhere("'a ' = ANY (ARRAY[ch])"),
    // ORDER BY a char(n) output ignores its padding, so a later key decides.
    {
      label: "live query ORDER BY a padded output",
      path: "/v1/query",
      params: {
        sql: q(
          "SELECT c, id FROM (SELECT 'a'::char(2) AS c, 2 AS id FROM {t} WHERE id = 10 UNION ALL SELECT 'a'::char(3), 1 FROM {t} WHERE id = 10) s ORDER BY c, id LIMIT 1"
        ),
      },
      truth:
        "SELECT id::text AS id FROM (SELECT c, id FROM (SELECT 'a'::char(2) AS c, 2 AS id FROM {t} WHERE id = 10 UNION ALL SELECT 'a'::char(3), 1 FROM {t} WHERE id = 10) s ORDER BY c, id LIMIT 1) x",
      withValue: false,
    },
    // Subscripts of a char(n)[] select padded elements; to_json keeps them.
    valueOf("chs[1]", true),
    rowsWhere("chs[1] LIKE 'a'"),
    rowsWhere("chs[1] = 'a'"),
    valueOf("to_json(chs) ->> 0"),
    valueOf("to_json(chs[1:1]) ->> 0"),
    // Under a text-typed first branch a char(n) value is converted and loses its padding.
    valueQuery("SELECT count(*) AS id, 'x' AS v FROM (SELECT 'a'::text AS c FROM {t} WHERE id = 10 UNION SELECT 'a'::char(3) FROM {t} WHERE id = 10) s"),
    valueQuery("SELECT count(*) AS id, 'x' AS v FROM (SELECT 'a'::text AS c FROM {t} WHERE id = 10 INTERSECT SELECT 'a'::char(3) FROM {t} WHERE id = 10) s"),
    valueQuery("SELECT count(*) AS id, 'x' AS v FROM (SELECT t AS c FROM {t} EXCEPT SELECT ch FROM {t}) s"),
    valueQuery("SELECT min(id) AS id, max(c) AS v FROM (SELECT 'b'::text AS c, 1 AS id FROM {t} WHERE id = 10 UNION SELECT 'a'::char(3), 2 FROM {t} WHERE id = 10) s WHERE c = 'a'"),
    // LIKE against a subquery sees the tested value's padding.
    rowsWhere("ch LIKE ANY (SELECT 'a  '::text FROM {u})"),
    rowsWhere("ch LIKE ALL (SELECT 'a  '::text FROM {u})"),
    // Containment and overlap of char(n)[] ignore element padding.
    rowsWhere(`chs @> '{"a  "}'::char(3)[]`),
    rowsWhere(`chs <@ '{"a  ", "zz"}'::char(3)[]`),
    rowsWhere(`chs && '{"a  "}'::char(3)[]`),
    rowsWhere(`chs @> '{"a "}'`),
    // Collection aggregates of char(n)[] keep the padding.
    valueQuery("SELECT min(id) AS id, json_agg(chs ORDER BY id) -> 0 ->> 0 AS v FROM {t} WHERE ch IS NOT NULL"),
    // GREATEST and LEAST in char(n) give the padded text of the argument they pick.
    // (Shapes refuse GREATEST on text outside the C collation; see the tests without Postgres.)
    rowsWhere("greatest(ch, ch) LIKE 'a'"),
    rowsWhere("concat(least(ch, 'b'::text), '|') = 'a  |'"),
    valueOf("greatest(ch, ch)", true),
    // BETWEEN SYMMETRIC is the forward test or the reversed one; each half has its own type.
    rowsWhere("vc BETWEEN SYMMETRIC ch AND 'a'::text"),
    rowsWhere("vc NOT BETWEEN SYMMETRIC ch AND 'a'::text"),
    rowsWhere("id NOT BETWEEN SYMMETRIC NULL::int AND 5"),
    query("SELECT id FROM {t} JOIN (SELECT k AS ch FROM {u}) s USING (ch) WHERE ch = 'a'"),
    // A FULL JOIN USING merges rows of different field types: each side keeps its own padding rule.
    valueQuery("SELECT coalesce(a.id, b.id + 100) AS id, (r = ROW(2, 'a '::text))::text AS v FROM (SELECT id, ROW(1, ch) AS r FROM {t} WHERE id = 10) a FULL JOIN (SELECT id, ROW(2, t) AS r FROM {t} WHERE id = 10) b USING (r)"),
    valueQuery("SELECT coalesce(a.id, b.id + 100) AS id, (r = ROW(1, 'a'::char(3)))::text AS v FROM (SELECT id, ROW(1, ch) AS r FROM {t} WHERE id = 10) a FULL JOIN (SELECT id, ROW(2, t) AS r FROM {t} WHERE id = 10) b USING (r)"),
    valueQuery("SELECT coalesce(a.id, b.id + 100) AS id, (r = ROW(1, 'a '::text))::text AS v FROM (SELECT id, ROW(1, t) AS r FROM {t} WHERE id = 10) a FULL JOIN (SELECT id, ROW(2, ch) AS r FROM {t} WHERE id = 10) b USING (r)"),
    query("SELECT id FROM {t} JOIN (SELECT k AS ch FROM {u}) s USING (ch) WHERE ch LIKE 'a  '"),
    {
      label: "live query of a char(n) USING column",
      path: "/v1/query",
      params: { sql: q("SELECT id, ch AS v FROM {t} JOIN (SELECT k AS ch FROM {u}) s USING (ch)") },
      truth: "SELECT id::text AS id, format('%s', ch) AS v FROM {t} JOIN (SELECT k AS ch FROM {u}) s USING (ch)",
      withValue: true,
    },
    {
      // varchar USING char(n) is varchar: the char(n) side's value loses its padding.
      label: "live query of a varchar USING column filled from char(n)",
      path: "/v1/query",
      params: { sql: q("SELECT r.k AS id, x AS v FROM (SELECT vc AS x FROM {t} WHERE id = 3) l RIGHT JOIN (SELECT k, k AS x FROM {u}) r USING (x)") },
      truth: "SELECT format('%s', r.k) AS id, x::text AS v FROM (SELECT vc AS x FROM {t} WHERE id = 3) l RIGHT JOIN (SELECT k, k AS x FROM {u}) r USING (x)",
      withValue: true,
    },
    // A char(n) column of a LATERAL subquery is compared without its padding.
    query("SELECT t.id FROM {t} CROSS JOIN LATERAL (SELECT u.k FROM {u} WHERE u.k = t.ch) s WHERE s.k = 'a'"),
    query("SELECT t.id FROM {t} CROSS JOIN LATERAL (SELECT u.k FROM {u} WHERE u.k = t.ch) s WHERE s.k LIKE 'a  '"),
    // unnest(char(n)[]) gives padded char(n) values.
    query("SELECT t.id FROM {t} CROSS JOIN LATERAL unnest(t.chs) AS u(c) WHERE u.c LIKE 'a  '"),
    query("SELECT t.id FROM {t} CROSS JOIN LATERAL unnest(t.chs) AS u(c) WHERE u.c = 'a'"),
    {
      label: "live query of unnest(chs)",
      path: "/v1/query",
      params: { sql: q("SELECT t.id, u.c AS v FROM {t} CROSS JOIN LATERAL unnest(t.chs) AS u(c) WHERE u.c <> 'zz'") },
      truth: "SELECT t.id::text AS id, format('%s', u.c) AS v FROM {t} CROSS JOIN LATERAL unnest(t.chs) AS u(c) WHERE u.c <> 'zz'",
      withValue: true,
    },
    // Computed char(n)[] values keep their elements' padding; varchar[] first drops it.
    {
      label: "live query of coalesce(chs, chs)",
      path: "/v1/query",
      params: { sql: q("SELECT id, coalesce(chs, chs) AS v FROM {t}") },
      truth: "SELECT id::text AS id, array_to_string(coalesce(chs, chs), ',', '') AS v FROM {t}",
      withValue: true,
    },
    {
      label: "live query of chs || chs",
      path: "/v1/query",
      params: { sql: q("SELECT id, chs || chs AS v FROM {t}") },
      truth: "SELECT id::text AS id, array_to_string(chs || chs, ',', '') AS v FROM {t}",
      withValue: true,
    },
    {
      label: "live query of chs || vcs",
      path: "/v1/query",
      params: { sql: q("SELECT id, chs || vcs AS v FROM {t}") },
      truth: "SELECT id::text AS id, array_to_string(chs || vcs, ',', '') AS v FROM {t}",
      withValue: true,
    },
    {
      label: "live query of vcs || chs",
      path: "/v1/query",
      params: { sql: q("SELECT id, vcs || chs AS v FROM {t}") },
      truth: "SELECT id::text AS id, array_to_string(vcs || chs, ',', '') AS v FROM {t}",
      withValue: true,
    },
    {
      label: "live query of CASE chs",
      path: "/v1/query",
      params: { sql: q("SELECT id, CASE WHEN id > 2 THEN chs ELSE NULL END AS v FROM {t}") },
      truth: "SELECT id::text AS id, array_to_string(CASE WHEN id > 2 THEN chs ELSE NULL END, ',', '') AS v FROM {t}",
      withValue: true,
    },
    // A computed varchar column of a derived table or CTE keeps its type: next to char(n) it
    // compares as char(n).
    query("SELECT id FROM (SELECT id, ch, coalesce(vc, vc) AS v FROM {t}) s WHERE ch = v"),
    query("WITH s AS (SELECT id, ch, coalesce(vc, vc) AS v FROM {t}) SELECT id FROM s WHERE ch = v"),
    query("SELECT id FROM (SELECT id, ch, coalesce(vc, vc) AS v FROM {t}) s WHERE v = ch"),
    query("SELECT id FROM (SELECT id, ch, coalesce(t, t) AS v FROM {t}) s WHERE ch = v"),
    // A row constructor keeps the padding of its char(n) fields; comparing rows ignores it.
    // (/v1/query sends a row as a list of its fields, on main too, so the truth joins them.)
    {
      label: "live query of ROW(ch)",
      path: "/v1/query",
      params: { sql: q("SELECT id, ROW(ch) AS v FROM {t}") },
      truth: "SELECT id::text AS id, concat(ch) AS v FROM {t}",
      withValue: true,
    },
    {
      label: "live query of ROW(ch, vc, id)",
      path: "/v1/query",
      params: { sql: q("SELECT id, ROW(ch, vc, id) AS v FROM {t}") },
      truth: "SELECT id::text AS id, concat(ch, ',', vc, ',', id) AS v FROM {t}",
      withValue: true,
    },
    rowsWhere("ROW(ch) = ROW('a')"),
    rowsWhere("ROW(ch, 1) = ROW('a  '::varchar, 1)"),
    // array_position next to char(n)[] compares the search value as bpchar.
    valueOf("array_position(chs, 'a  ')"),
    valueOf("array_position(chs, 'a')"),
    rowsWhere("array_position(chs, 'a  ') = 1"),
    // Next to name the common type is name: char(n) values lose their padding converting to
    // it, a name keeps its spaces. Next to varchar (common type varchar), the char(n) side
    // still loses its padding.
    valueOf("array_position(ARRAY[ch], 'a '::name)"),
    valueOf("array_position(ARRAY[ch], 'a'::name)"),
    valueOf("array_position(chs, 'a '::name)"),
    valueOf("array_position(ARRAY['a'::name], ch)"),
    valueOf("array_position(ARRAY['a '::name], ch)"),
    // (Rows with NULLs are left out: array_position(ARRAY[NULL], NULL) is 1 in Postgres but
    // NULL in /v1/query, on main too.)
    valueQuery("SELECT id, array_position(ARRAY[vc], ch)::text AS v FROM {t} WHERE ch IS NOT NULL"),
    valueOf("array_position(ARRAY['a'::varchar], ch)"),
    valueQuery("SELECT id, array_position(ARRAY[ch], vc)::text AS v FROM {t} WHERE vc IS NOT NULL"),
    valueOf(`array_position('{"a "}', ch::name)`),
    // An array's text keeps the padding of its char(n) elements. (/v1/query does not print
    // arrays cast to text in Postgres's format at all, on main too, so only shapes are checked.)
    shape(`chs::text = '{"a  ","zz "}'`),
    // concat() prints an array argument as Postgres does, its char(n) elements padded.
    shape(`concat(ARRAY[ch]) LIKE '%  %'`),
    shape(`concat(ARRAY[ch], 'x') = '{"a  "}x'`),
    shape(`concat(chs) = '{"a  ","zz "}'`),
    // Through COALESCE and NULLIF too: the array they return keeps its padded elements.
    shape(`coalesce(chs, chs)::text = '{"a  ","zz "}'`),
    shape(`nullif(chs, '{q}')::text = '{"a  ","zz "}'`),
    shape(`coalesce(NULL, chs)::text LIKE '%"a  "%'`),
    shape(`chs::varchar LIKE '{"a  ",%'`),
    // Whole char(n)[] comparisons compare the elements as bpchar.
    shape("chs = ARRAY[ch, 'zz']"),
    rowsWhere("chs = ARRAY[ch, 'zz']"),
    shape("chs IS NOT DISTINCT FROM ARRAY[ch, 'zz']"),
    rowsWhere("chs IS NOT DISTINCT FROM ARRAY[ch, 'zz']"),
    shape(`chs = '{"a  ", "zz"}'`),
    // An array cast to char(n)[] compares as char(n)[] too.
    shape(`chs = '{"a  ", "zz"}'::char(3)[]`),
    shape(`chs IS NOT DISTINCT FROM '{"a  ", "zz"}'::char(3)[]`),
    shape(`chs @> '{"a  "}'::char(3)[]`),
    shape(`chs = '{"a", "zz"}'::bpchar[]`),
    shape(`vcs = '{"a ", "zz"}'::varchar[]`),
    rowsWhere(`chs = '{"a  ", "zz"}'::char(3)[]`),
    rowsWhere(`chs = '{"a  ", "zz"}'`),
    shape(`chs @> '{"a "}'`),
    {
      label: "live query of chs",
      path: "/v1/query",
      params: { sql: q("SELECT id, chs AS v FROM {t}") },
      truth: "SELECT id::text AS id, array_to_string(chs, ',', '') AS v FROM {t}",
      withValue: true,
    },
    // Subquery membership compares each field pair in its resolved type.
    shape("vc IN (SELECT k FROM {u})"),
    rowsWhere("vc IN (SELECT k FROM {u})"),
    rowsWhere("'a '::text IN (SELECT k FROM {u})"),
    rowsWhere("'a ' IN (SELECT k FROM {u})"),
    rowsWhere("ch IN (SELECT x.vc FROM {t} x)"),
    rowsWhere("ch NOT IN (SELECT x.vc FROM {t} x WHERE x.vc IS NOT NULL)"),
    rowsWhere("(vc, 1) IN (SELECT k, 1 FROM {u})"),
    rowsWhere("vc = ANY (SELECT k FROM {u})"),
    // Pattern operators take text patterns: an untyped array keeps its spaces.
    rowsWhere(`ch LIKE ANY ('{"a  "}')`),
    rowsWhere(`ch LIKE ANY ('{"a"}')`),
    rowsWhere(`ch NOT LIKE ALL ('{"a  "}')`),
    rowsWhere("ch LIKE ANY (chs)"),
    // Computed char(n) outputs are sent padded, and read without padding further on.
    valueOf("coalesce(ch, ch)", true),
    valueOf("greatest(ch, bp)", true),
    valueOf("CASE WHEN id > 0 THEN ch END", true),
    valueOf("nullif(ch, 'b')", true),
    valueOf("'a'::char(3)", true),
    query("SELECT id FROM (SELECT id, coalesce(ch, ch) AS c FROM {t}) s WHERE c = 'a'"),
    query("SELECT id FROM (SELECT id, coalesce(ch, ch) AS c FROM {t}) s WHERE c LIKE 'a  '"),
    // Collection aggregates keep the padding.
    {
      label: "live query of array_agg(ch)",
      path: "/v1/query",
      params: { sql: q("SELECT min(id) AS id, array_agg(ch ORDER BY id) AS v FROM {t} WHERE ch IS NOT NULL") },
      // The client prints an array as its elements joined with commas.
      truth: "SELECT min(id)::text AS id, array_to_string(array_agg(ch ORDER BY id), ',') AS v FROM {t} WHERE ch IS NOT NULL",
      withValue: true,
    },
    valueQuery("SELECT min(id) AS id, json_agg(ch ORDER BY id) ->> 0 AS v FROM {t}"),
    // A row collected by an aggregate keeps its char(n) field's padding.
    // (/v1/query writes a row in JSON as {"elements": [...]}, on main too, so only the padding
    // of the field is checked.)
    valueQuery(`SELECT id, (json_agg(CASE WHEN id = 1 THEN ROW(ch) ELSE ROW(t) END)::text LIKE '%"a  "%')::text AS v FROM {t} GROUP BY id`),
    valueQuery(`SELECT id, (jsonb_agg(coalesce(ROW(ch), ROW(t)))::text LIKE '%"a  "%')::text AS v FROM {t} GROUP BY id`),
    valueQuery(`SELECT id, (to_json(array_agg(CASE WHEN id = 1 THEN ROW(ch) ELSE ROW(t) END))::text LIKE '%"a  "%')::text AS v FROM {t} GROUP BY id`),
    valueQuery(`SELECT id, (to_json((array_agg(CASE WHEN id = 1 THEN ROW(ch) ELSE ROW(t) END))[1])::text LIKE '%"a  "%')::text AS v FROM {t} GROUP BY id`),
    valueQuery("SELECT id, (array_agg(CASE WHEN id = 1 THEN ROW(ch) ELSE ROW(t) END) = ARRAY[ROW('a'::char(1))])::text AS v FROM {t} WHERE id = 1 GROUP BY id"),
    valueQuery(`SELECT min(id) AS id, (json_agg(ROW(ch) ORDER BY id)::text LIKE '%"a  "%')::text AS v FROM {t} WHERE id = 1`),
    valueQuery(`SELECT min(id) AS id, (jsonb_agg(ROW(ch, id) ORDER BY id)::text LIKE '%"a  "%')::text AS v FROM {t} WHERE id = 1`),
    {
      label: "live query of GROUP BY chs",
      path: "/v1/query",
      params: { sql: q("SELECT min(id) AS id, chs AS v FROM {t} WHERE chs IS NOT NULL GROUP BY chs") },
      truth: "SELECT min(id)::text AS id, array_to_string(chs, ',', '') AS v FROM {t} WHERE chs IS NOT NULL GROUP BY chs",
      withValue: true,
    },
    {
      label: "live query of GROUP BY chs with an aggregate list",
      path: "/v1/query",
      params: { sql: q("SELECT min(id) AS id, chs AS v, array_agg(id) AS ids FROM {t} WHERE chs IS NOT NULL GROUP BY chs") },
      truth: "SELECT min(id)::text AS id, array_to_string(chs, ',', '') AS v FROM {t} WHERE chs IS NOT NULL GROUP BY chs",
      withValue: true,
    },
    {
      label: "live query of max(chs)",
      path: "/v1/query",
      params: { sql: q("SELECT min(id) AS id, max(chs) AS v FROM {t} WHERE id = 1") },
      truth: "SELECT 1::text AS id, array_to_string(max(chs), ',', '') AS v FROM {t} WHERE id = 1",
      withValue: true,
    },
    {
      label: "live query of min(chs)",
      path: "/v1/query",
      params: { sql: q("SELECT min(id) AS id, min(chs) AS v FROM {t} WHERE id IN (1, 10)") },
      truth: "SELECT 1::text AS id, array_to_string(min(chs), ',', '') AS v FROM {t} WHERE id IN (1, 10)",
      withValue: true,
    },
    {
      label: "live query of first_value(chs)",
      path: "/v1/query",
      params: { sql: q("SELECT id, first_value(chs) OVER (ORDER BY id) AS v FROM {t} WHERE id = 1") },
      truth: "SELECT id::text AS id, array_to_string(chs, ',', '') AS v FROM {t} WHERE id = 1",
      withValue: true,
    },
    {
      label: "live query of a scalar subquery of chs",
      path: "/v1/query",
      params: { sql: q("SELECT id, (SELECT t2.chs FROM {t} t2 WHERE t2.id = 1) AS v FROM {t} WHERE id = 2") },
      truth: "SELECT 2::text AS id, array_to_string(chs, ',', '') AS v FROM {t} WHERE id = 1",
      withValue: true,
    },
    // A window value function returns its argument's type: first_value(vc) is varchar.
    valueQuery("SELECT id, (ch = first_value(vc) OVER (PARTITION BY id))::text AS v FROM {t}"),
    valueQuery("SELECT id, (first_value(vc) OVER (PARTITION BY id) = ch)::text AS v FROM {t}"),
    valueQuery("SELECT id, (ch = lag(vc) OVER (ORDER BY id))::text AS v FROM {t}"),
    valueQuery("SELECT id, (ch = first_value(t) OVER (PARTITION BY id))::text AS v FROM {t}"),
    // A char(n)[] window result compares without its padding, in either order.
    valueQuery("SELECT id, (chs = first_value(chs) OVER (PARTITION BY id))::text AS v FROM {t}"),
    valueQuery("SELECT id, (first_value(chs) OVER (PARTITION BY id) = chs)::text AS v FROM {t}"),
    valueQuery("SELECT id, (chs = lag(chs, 0) OVER (ORDER BY id))::text AS v FROM {t}"),
    valueQuery("SELECT min(id) AS id, (max(chs) = '{a,zz}')::text AS v FROM {t} WHERE id = 1"),
    // Join keys of char(n)[] against a cast to char(n)[] compare the trimmed elements.
    query("SELECT l.id * 100 + r.id AS id FROM {t} l JOIN {t} r ON l.chs = r.vcs::char(3)[]"),
    query("SELECT l.id * 100 + r.id AS id FROM {t} l JOIN {t} r ON l.vcs::char(3)[] = r.chs"),
    query("SELECT l.id * 100 + r.id AS id FROM {t} l JOIN {t} r ON l.vcs = r.chs::varchar(3)[]"),
    // Set operations compare char(n)[] values without their elements' padding.
    query("SELECT 1 AS id, ARRAY['a'::char(2)] AS v UNION SELECT 1, ARRAY['a'::char(3)]"),
    query("SELECT 1 AS id, ARRAY['a'::char(2)] AS v INTERSECT SELECT 1, ARRAY['a'::char(3)]"),
    query("SELECT 1 AS id, ARRAY['a'::char(2)] AS v EXCEPT SELECT 1, ARRAY['a'::char(3)]"),
    query("SELECT id, chs FROM {t} UNION SELECT id, ARRAY[ch, 'zz']::char(4)[] FROM {t}"),
    // A row picked by a window value function keeps its char(n) fields' padding.
    valueQuery(`SELECT id, (to_json(first_value(ROW(ch)) OVER (PARTITION BY id))::text LIKE '%"a  "%')::text AS v FROM {t}`),
    ...["first_value", "last_value", "nth_value", "lag", "lead"].flatMap((fn) => {
      const offset = fn === "nth_value" ? ", 1" : fn === "lag" || fn === "lead" ? ", 0" : "";
      const picked = `${fn}(CASE WHEN id = 1 THEN ROW(ch) ELSE ROW(t) END${offset}) OVER (PARTITION BY id)`;
      return [
        valueQuery(`SELECT id, (to_json(${picked})::text LIKE '%"a  "%')::text AS v FROM {t}`),
        valueQuery(`SELECT id, (${picked} = ROW('a'::char(1)))::text AS v FROM {t} WHERE id = 1`),
      ];
    }),
    valueQuery(`SELECT id, (to_json(lag(ROW(ch), 1, ROW(t)) OVER (ORDER BY id))::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT id, (to_json(lead(ROW(t), 1, ROW(ch)) OVER (PARTITION BY id))::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery("SELECT id, (lag(ROW(ch), 0, ROW(t)) OVER (ORDER BY id) = ROW(ch))::text AS v FROM {t} WHERE ch IS NOT NULL"),
    // Aggregates of CASE picking records of different field types keep the picked one's padding.
    valueQuery(`SELECT min(id) AS id, (json_agg(CASE WHEN id % 2 = 0 THEN ROW(ch) ELSE ROW(t) END)::text LIKE '%  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT min(id) AS id, (jsonb_agg(COALESCE(CASE WHEN id % 2 = 0 THEN ROW(ch) END, ROW(t)))::text LIKE '%  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT min(id) AS id, ((array_agg(CASE WHEN id % 2 = 0 THEN ROW(ch) ELSE ROW(t) END))::text LIKE '%a  %')::text AS v FROM {t}`),
    valueQuery(`SELECT id, ((CASE WHEN id % 2 = 0 THEN ROW(ch) ELSE ROW(t) END)::text LIKE '%  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT id, ((lag(ROW(ch), 1, ROW(t)) OVER (ORDER BY id))::text LIKE '%  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT id, (to_json(first_value(CASE WHEN id % 2 = 0 THEN ROW(ch) ELSE ROW(t) END) OVER (PARTITION BY id))::text LIKE '%  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT id, (to_json(last_value(COALESCE(CASE WHEN id % 2 = 0 THEN ROW(ch) END, ROW(t))) OVER (PARTITION BY id))::text LIKE '%  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT id, (to_json(nth_value(CASE WHEN id % 2 = 0 THEN ROW(ch) ELSE ROW(t) END, 1) OVER (PARTITION BY id))::text LIKE '%  "%')::text AS v FROM {t}`),
    valueQuery("SELECT id, (first_value(CASE WHEN id > 0 THEN ROW(ch) ELSE ROW(t) END) OVER (PARTITION BY id) = ROW(ch))::text AS v FROM {t} WHERE ch IS NOT NULL"),
    valueQuery("SELECT min(id) AS id, (array_agg(CASE WHEN id > 0 THEN ROW(ch) ELSE ROW(t) END) = ARRAY[ROW(min(ch))])::text AS v FROM {t} WHERE ch = 'a'"),
    valueQuery(`SELECT id, (to_json(lag(ROW(ch), 0) OVER (ORDER BY id))::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery("SELECT id, (first_value(ROW(ch)) OVER (PARTITION BY id) = ROW(ch))::text AS v FROM {t} WHERE ch IS NOT NULL"),
    {
      label: "live query of first_value(ROW(ch))",
      path: "/v1/query",
      params: { sql: q("SELECT id, first_value(ROW(ch)) OVER (PARTITION BY id) AS v FROM {t}") },
      truth: "SELECT id::text AS id, concat(ch) AS v FROM {t}",
      withValue: true,
    },
    // A row from a scalar subquery compares its char(n) fields without their padding.
    {
      label: "live query of (SELECT ROW(ch))",
      path: "/v1/query",
      params: { sql: q("SELECT id, (SELECT ROW(u.ch) FROM {t} u WHERE u.id = t.id) AS v FROM {t} t") },
      truth: "SELECT id::text AS id, concat(ch) AS v FROM {t}",
      withValue: true,
    },
    valueQuery("SELECT id, ((SELECT ROW(u.ch) FROM {t} u WHERE u.id = t.id) = ROW(t.ch))::text AS v FROM {t} t WHERE ch IS NOT NULL"),
    valueQuery("SELECT id, ((SELECT ROW(u.ch) FROM {t} u WHERE u.id = t.id) = ROW('a'::char(2)))::text AS v FROM {t} t WHERE ch IS NOT NULL"),
    valueQuery("SELECT id, ((SELECT ROW(u.ch) FROM {t} u WHERE u.id = t.id) IS NOT DISTINCT FROM ROW(t.ch))::text AS v FROM {t} t WHERE ch IS NOT NULL"),
    valueQuery("SELECT id, (ROW(t.ch) = (SELECT u.ch FROM {t} u WHERE u.id = t.id))::text AS v FROM {t} t WHERE ch IS NOT NULL"),
    // An untyped literal in the first branch takes the char(n) type of the other branch.
    valueQuery("SELECT id, 'left' AS v FROM {t} UNION ALL SELECT id + 100, 'a  '::bpchar FROM {t}", true),
    valueQuery("SELECT id, 'left' AS v FROM {t} UNION SELECT id + 100, ch FROM {t}", true),
    valueQuery("SELECT id, NULL AS v FROM {t} UNION ALL SELECT id + 100, ch FROM {t}", true),
    // NULLIF returns its first argument in the type its `=` compares in: text next to text,
    // bpchar next to bpchar.
    valueQuery("SELECT id, (NULLIF(ch, 'z'::text) = vc)::text AS v FROM {t}"),
    valueQuery("SELECT id, (NULLIF(ch, 'z'::text) = 'a'::text)::text AS v FROM {t}"),
    valueQuery("SELECT id, (NULLIF(vc, ch) = 'a'::char(2))::text AS v FROM {t}"),
    valueQuery("SELECT id, NULLIF(ch, 'z'::text) AS v FROM {t}", true),
    valueQuery("SELECT id, NULLIF(vc, ch) AS v FROM {t}", true),
    shape("NULLIF(ch, 'z'::text) = vc"),
    shape("NULLIF(ch, 'z'::text) = 'a'::text"),
    shape("NULLIF(vc, ch) = 'a'"),
    shape("NULLIF(vc, ch) = 'a'::char(2)"),
    // min/max of varchar are min/max(text): text, compared with its trailing spaces.
    valueQuery("SELECT id, ('a'::bpchar = min(vc))::text AS v FROM {t} GROUP BY id"),
    valueQuery("SELECT id, ('a'::bpchar = max(vc))::text AS v FROM {t} GROUP BY id"),
    valueQuery("SELECT id, (ch = max(vc) OVER (PARTITION BY id))::text AS v FROM {t}"),
    // A row inside ARRAY[...] keeps the padding of its char(n) fields.
    valueQuery(`SELECT id, (to_json(ARRAY[ROW(ch)])::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT id, (json_agg(ARRAY[ROW(ch)])::text LIKE '%"a  "%')::text AS v FROM {t} GROUP BY id`),
    valueQuery(`SELECT id, (jsonb_agg(ARRAY[ROW(ch)])::text LIKE '%"a  "%')::text AS v FROM {t} GROUP BY id`),
    valueQuery(`SELECT id, (to_json(array_agg(ARRAY[ROW(ch)]))::text LIKE '%"a  "%')::text AS v FROM {t} GROUP BY id`),
    // ARRAY[ch] is a char(n)[]: cast to text it prints its elements with their padding.
    shape(`ARRAY[ch]::text = '{"a  "}'`),
    shape(`coalesce(ARRAY[ch], ARRAY[ch])::text = '{"a  "}'`),
    // ARRAY[ch] next to an array literal is a char(n)[] comparison.
    shape(`ARRAY[ch] = '{"a  "}'`),
    shape(`ARRAY[ch] @> '{"a  "}'`),
    shape(`ARRAY[ch] IN ('{"a  "}', '{z}')`),
    shape(`coalesce(NULL::bpchar[], '{"a  "}')::text[] = ARRAY[ch::text]`),
    shape(`(ARRAY[ch] || vc)::text[] = ARRAY[ch::text, ch::text]`),
    shape(`(ARRAY[ch] || ARRAY[ch]) = '{"a  ","a  "}'`),
    shape(`(ARRAY[ch] || ARRAY[ch]) @> '{"a  "}'`),
    shape(`(ARRAY[ch] || ARRAY[ch]) IN ('{"a  ","a  "}', '{z}')`),
    shape(`coalesce(NULL::bpchar[], '{"a  "}')::text = '{"a  "}'`),
    shape(`greatest(NULL::bpchar[], '{"a  "}')::text = '{"a  "}'`),
    shape(`nullif(chs, '{"a  "}') IS NULL`),
    shape(`nullif(chs, '{"a"}') IS NULL`),
    // BETWEEN array literals next to a char(n)[] compares their elements without the padding.
    shape(`chs BETWEEN '{"a  ",zz}' AND '{"a  ",zz}'`),
    shape(`chs BETWEEN SYMMETRIC '{"a  ",zz}' AND '{"a ",zz}'`),
    // A char(n)[] or a row with char(n) fields cast to text prints the padding.
    valueQuery("SELECT id, (chs::text LIKE '%  %')::text AS v FROM {t}"),
    // A cast of a char(n)[] or a row to bpchar / char(n) prints it, the elements keeping their padding.
    valueQuery("SELECT id, (chs::bpchar LIKE '%  %')::text AS v FROM {t}"),
    valueQuery(`SELECT id, (chs::char(20) LIKE '%a  "%')::text AS v FROM {t}`),
    valueQuery("SELECT id, (ROW(ch)::bpchar LIKE '%  %')::text AS v FROM {t}"),
    valueQuery("SELECT id, (concat(ARRAY[ch]) LIKE '%  %')::text AS v FROM {t}"),
    // ARRAY(SELECT chs) is a char(n)[][] too, compared without its elements' padding.
    valueQuery("SELECT id, (ARRAY(SELECT u.chs FROM {t} u WHERE u.id = t.id AND u.chs IS NOT NULL) = ARRAY[t.chs])::text AS v FROM {t} t WHERE t.chs IS NOT NULL"),
    // An array literal picked by COALESCE / GREATEST / CASE next to a bpchar[] is parsed, then trimmed.
    valueQuery(`SELECT id, (coalesce(NULL::bpchar[], '{"a  "}')::text[] = ARRAY[ch::text])::text AS v FROM {t}`),
    valueQuery(`SELECT id, (greatest(NULL::bpchar[], '{"a  "}')::text[] = ARRAY[ch::text])::text AS v FROM {t}`),
    valueQuery(`SELECT id, (CASE WHEN id > 0 THEN '{"a  "}' ELSE NULL::bpchar[] END::text[] = ARRAY[ch::text])::text AS v FROM {t}`),
    // GREATEST / LEAST print the padding of the array literal they pick.
    valueQuery(`SELECT id, (greatest(NULL::bpchar[], '{"a  "}')::text LIKE '%a  %')::text AS v FROM {t}`),
    valueQuery(`SELECT id, (least(NULL::bpchar[], '{"a  "}')::text LIKE '%a  %')::text AS v FROM {t}`),
    valueQuery(`SELECT id, (to_json(greatest(NULL::bpchar[], '{"a  "}'))::text LIKE '%"a  "%')::text AS v FROM {t}`),
    // ARRAY[chs] is a char(n)[][]: its elements keep their padding in outputs.
    valueQuery("SELECT id, (ARRAY[chs])[1][1] AS v FROM {t}", true),
    valueQuery(`SELECT id, (to_json(ARRAY[chs])::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery("SELECT id, (ARRAY[chs]::text LIKE '%  %')::text AS v FROM {t}"),
    valueQuery("SELECT id, (v::text LIKE '%a  %')::text AS v FROM (SELECT id, ROW(ch) AS v FROM {t}) s"),
    // ARRAY[ch] || vc is a char(n)[]: its varchar element loses its padding.
    valueQuery("SELECT id, ((ARRAY[ch] || vc)[2]::text = ch::text)::text AS v FROM {t}"),
    // UNION ALL of rows with other field types keeps each branch's fields as compared.
    valueQuery(`SELECT id, (to_json(v)::text LIKE '%"a  "%')::text AS v FROM (SELECT id, ROW(ch) AS v FROM {t} UNION ALL SELECT id + 100, ROW(t) FROM {t}) s`),
    valueQuery(`SELECT id, (to_json(v)::text LIKE '%"a  "%')::text AS v FROM (SELECT id, CASE WHEN id = 1 THEN ROW(ch) ELSE ROW(t) END AS v FROM {t}) s`),
    valueQuery(`SELECT id, (to_json(v)::text LIKE '%"a  "%')::text AS v FROM (VALUES (1, ROW('a'::char(3))), (2, ROW('a'::text))) s(id, v) CROSS JOIN (SELECT min(id) AS dummy FROM {t}) t`),
    valueQuery("SELECT s.n AS id, (v = ROW(t.t))::text AS v FROM (SELECT 0 AS n, ROW(ch) AS v FROM {t} WHERE false UNION ALL SELECT id, ROW(t) FROM {t}) s JOIN {t} t ON t.id = s.n WHERE t.t IS NOT NULL"),
    valueQuery("SELECT s.n AS id, (v = ROW(t.ch))::text AS v FROM (SELECT 0 AS n, ROW(t) AS v FROM {t} WHERE false UNION ALL SELECT id, ROW(ch) FROM {t}) s JOIN {t} t ON t.id = s.n WHERE t.ch IS NOT NULL"),
    valueQuery("SELECT s.n AS id, (v = ROW(t.ch))::text AS v FROM (SELECT id AS n, ROW(ch) AS v FROM {t} UNION ALL SELECT 0, ROW(t) FROM {t} WHERE false) s JOIN {t} t ON t.id = s.n WHERE t.ch IS NOT NULL"),
    shape(`ARRAY[ch, 'b']::text = '{"a  ",b}'`),
    shape(`ARRAY['x', ch]::text = '{x,"a  "}'`),
    shape(`ARRAY[ch]::bpchar[]::text = '{"a  "}'`),
    shape(`ARRAY[ARRAY[ch]]::text = '{{"a  "}}'`),
    valueQuery(`SELECT id, (to_json(first_value(ARRAY[ROW(ch)]) OVER (PARTITION BY id))::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT id, (to_json(lag(ARRAY[ROW(ch)], 0) OVER (ORDER BY id))::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery("SELECT id, (first_value(ARRAY[ROW(ch)]) OVER (PARTITION BY id) = ARRAY[ROW(ch)])::text AS v FROM {t} WHERE ch IS NOT NULL"),
    valueQuery("SELECT id, (first_value(ARRAY[ROW(ch)]) OVER (PARTITION BY id) = ARRAY[ROW('a'::char(2))])::text AS v FROM {t} WHERE ch IS NOT NULL"),
    // A recursive CTE keeps the char(n) type of its anchor's columns.
    query("WITH RECURSIVE r(id, c) AS (SELECT id, ch FROM {t} UNION ALL SELECT id + 100, c FROM r WHERE id < 100) SELECT id FROM r WHERE c = 'a'"),
    valueQuery("WITH RECURSIVE r(id, c) AS (SELECT id, ch FROM {t} UNION ALL SELECT id + 100, c FROM r WHERE id < 100) SELECT id, c AS v FROM r", true),
    // A USING column of char(n)[] keeps that type.
    valueQuery("SELECT l.id * 100 + r.id AS id, (l.chs = chs)::text AS v FROM {t} l JOIN {t} r USING (chs)"),
    valueQuery("SELECT l.id * 100 + r.id AS id, (chs = '{a,zz}')::text AS v FROM {t} l JOIN {t} r USING (chs)"),
    // DISTINCT compares char(n)[] values without their elements' padding.
    query("SELECT DISTINCT 1 AS id, ARRAY[CASE WHEN id = 1 THEN 'a'::char(2) ELSE 'a'::char(3) END] AS v FROM {t} WHERE id IN (1, 2)"),
    query("SELECT DISTINCT ON (v) 1 AS id, ARRAY[CASE WHEN id = 1 THEN 'a'::char(2) ELSE 'a'::char(3) END] AS v FROM {t} WHERE id IN (1, 2) ORDER BY v"),
    query("SELECT DISTINCT ON (v) 1 AS id, ARRAY[CASE WHEN id = 1 THEN 'a'::char(2) ELSE 'a'::char(3) END] AS v FROM {t} WHERE id IN (1, 2) ORDER BY 2"),
    // DISTINCT compares the char(n) fields of a row without their padding.
    query("SELECT DISTINCT 1 AS id, ROW(CASE WHEN id = 1 THEN 'a'::char(2) ELSE 'a'::char(3) END) AS v FROM {t} WHERE id IN (1, 2)"),
    query("SELECT DISTINCT 1 AS id, ROW(ROW(CASE WHEN id = 1 THEN 'a'::char(2) ELSE 'a'::char(3) END)) AS v FROM {t} WHERE id IN (1, 2)"),
    // A group of equal bpchar keys is sent as one of its rows still there prints it.
    valueQuery("SELECT count(*) AS id, b AS v FROM {g} GROUP BY b", true),
    // So is a DISTINCT value, after the row that printed it is deleted.
    valueQuery("SELECT DISTINCT 1 AS id, b AS v FROM {g}", true),
    valueQuery("SELECT 1 AS id, concat(v) AS v FROM (SELECT DISTINCT b AS v FROM {g}) s", true),
    // A subscript of ARRAY[ROW(..)] keeps the row's char(n) padding, and compares without it.
    valueQuery(`SELECT id, (to_json((ARRAY[ROW(ch)])[1])::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT id, (to_json(r)::text LIKE '%"a  "%')::text AS v FROM (SELECT id, (ARRAY[ROW(ch)])[1] AS r FROM {t}) s`),
    valueQuery(`SELECT id, (to_json(r)::text LIKE '%"a  "%')::text AS v FROM (SELECT id, (ARRAY[ROW(ch), ROW(ch)])[1:1] AS r FROM {t}) s`),
    valueQuery("SELECT id, ((ARRAY[ROW(ch)])[1] = ROW('a'::char(2)))::text AS v FROM {t} WHERE ch IS NOT NULL"),
    // min/max of ARRAY[ROW(..)] return the winning value with its padding, compared without it.
    valueQuery(`SELECT id, (to_json(min(ARRAY[ROW(ch)]))::text LIKE '%"a  "%')::text AS v FROM {t} GROUP BY id`),
    valueQuery(`SELECT id, (to_json(max(ARRAY[ROW(ch)]))::text LIKE '%"a  "%')::text AS v FROM {t} GROUP BY id`),
    valueQuery(`SELECT id, (to_json(m)::text LIKE '%"a  "%')::text AS v FROM (SELECT id, min(ARRAY[ROW(ch)]) AS m FROM {t} GROUP BY id) s`),
    valueQuery("SELECT id, (max(ARRAY[ROW(ch)]) = ARRAY[ROW('a'::char(2))])::text AS v FROM {t} WHERE ch IS NOT NULL GROUP BY id"),
    valueQuery(`SELECT id, (to_json(min(ARRAY[ROW(ch)]) OVER (PARTITION BY id))::text LIKE '%"a  "%')::text AS v FROM {t}`),
    // A row column of a derived table compares its char(n) fields without their padding.
    valueQuery("SELECT id, (rv = ROW(ch))::text AS v FROM (SELECT id, ch, ROW(ch) AS rv FROM {t}) s WHERE ch IS NOT NULL"),
    valueQuery("SELECT id, (rv = ROW('a'::char(2)))::text AS v FROM (SELECT id, ch, ROW(ch) AS rv FROM {t}) s WHERE ch IS NOT NULL"),
    valueQuery("SELECT id, (ra = ARRAY[ROW(ch)])::text AS v FROM (SELECT id, ch, ARRAY[ROW(ch)] AS ra FROM {t}) s WHERE ch IS NOT NULL"),
    // CASE and COALESCE of rows keep the fields' padding in what they send.
    valueQuery(`SELECT id, (to_json(CASE WHEN true THEN ROW(ch) END)::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT id, (to_json(COALESCE(ROW(ch), ROW(ch)))::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT id, (to_json(rv)::text LIKE '%"a  "%')::text AS v FROM (SELECT id, ROW(ch) AS rv FROM {t}) s`),
    valueQuery(`SELECT id, (to_json(ra)::text LIKE '%"a  "%')::text AS v FROM (SELECT id, ARRAY[ROW(ch)] AS ra FROM {t}) s`),
    valueQuery("SELECT s.id, (s.rv = ROW(t.ch))::text AS v FROM (SELECT id, ROW(ch) AS rv FROM {t}) s JOIN {t} t ON t.id = s.id WHERE t.ch IS NOT NULL"),
    valueQuery("SELECT id, (CASE WHEN true THEN ROW(ch) END = ROW('a'::char(2)))::text AS v FROM {t} WHERE ch IS NOT NULL"),
    // A recursive UNION drops a repeated char(n) value whatever its padding.
    query("WITH RECURSIVE r(c) AS (SELECT 'a  '::bpchar FROM {t} WHERE id = 1 UNION SELECT c::text::bpchar FROM r) SELECT 1 AS id, c AS v FROM r"),
    // GREATEST / LEAST of char(n)[] and varchar[] is a char(n)[], compared without padding.
    valueQuery(`SELECT id, (greatest(chs, '{"a  ",b}'::varchar[]) = chs)::text AS v FROM {t} WHERE id IN (1, 10)`),
    valueQuery(`SELECT id, (least(chs, '{"a  ",b}'::varchar[]) = chs)::text AS v FROM {t} WHERE id IN (1, 10)`),
    valueQuery(`SELECT id, (greatest(chs, vcs) = chs)::text AS v FROM {t}`),
    // Aggregates of CASE rows keep the fields' padding.
    valueQuery(`SELECT min(id) AS id, (json_agg(CASE WHEN true THEN ROW(ch) END)::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT min(id) AS id, (to_json(array_agg(CASE WHEN true THEN ROW(ch) END))::text LIKE '%"a  "%')::text AS v FROM {t}`),
    // ANY over an array expression of varchar[] compares as char(n) next to a char(n) value.
    shape("ch = ANY(coalesce(vcs, vcs))"),
    rowsWhere("ch = ANY(coalesce(vcs, vcs))"),
    shape("ch = ANY(vcs || vcs)"),
    rowsWhere("ch = ANY(vcs || vcs)"),
    rowsWhere("ch = ANY(greatest(vcs, vcs))"),
    // A row a window function picks, read from a derived table, compares without field padding.
    valueQuery("SELECT id, (v = ROW(ch))::text AS v FROM (SELECT id, ch, first_value(ROW(ch)) OVER (PARTITION BY id) AS v FROM {t}) s WHERE ch IS NOT NULL"),
    valueQuery("SELECT id, (v = ROW('a'::char(1)))::text AS v FROM (SELECT id, ch, lag(ROW(ch), 0) OVER (ORDER BY id) AS v FROM {t}) s WHERE ch IS NOT NULL"),
    valueQuery(`SELECT id, (to_json(v)::text LIKE '%"a  "%')::text AS v FROM (SELECT id, first_value(ROW(ch)) OVER (PARTITION BY id) AS v FROM {t}) s`),
    valueQuery("SELECT id, (a = ARRAY[ROW('a'::char(1))])::text AS v FROM (SELECT id, array_agg(ROW(ch)) AS a FROM {t} WHERE id = 1 GROUP BY id) s"),
    valueQuery("SELECT id, (array_agg(ROW(ch)) = ARRAY[ROW('a'::char(1))])::text AS v FROM {t} WHERE id = 1 GROUP BY id"),
    valueQuery("SELECT id, ((array_agg(ROW(ch)))[1] = ROW('a'::char(1)))::text AS v FROM {t} WHERE id = 1 GROUP BY id"),
    // Shape filters: || of char(n)[] keeps the elements' padding in its text.
    shape(`(chs || chs)::text = '{"a  ","zz ","a  ","zz "}'`),
    shape(`(chs || ch)::text = '{"a  ","zz ","a  "}'`),
    shape(`(ch || chs)::text = '{"a  ","a  ","zz "}'`),
    // ARRAY[...] of rows picked by CASE / COALESCE keeps the fields' padding.
    valueQuery(`SELECT id, (to_json(ARRAY[CASE WHEN true THEN ROW(ch) END])::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT id, (to_json(ARRAY[COALESCE(ROW(ch), ROW(ch))])::text LIKE '%"a  "%')::text AS v FROM {t}`),
    // A ROW(...) group key is sent with its fields' padding and compared without it.
    // (Selecting a ROW(...) group key itself is refused, so the key is a derived table's row column.)
    valueQuery(`SELECT count(*) AS id, (to_json(r)::text LIKE '%"a  "%')::text AS v FROM (SELECT ROW(ch) AS r FROM {t} WHERE ch IS NOT NULL) s GROUP BY r`),
    valueQuery("SELECT count(*) AS id, (r = ROW('a'::char(1)))::text AS v FROM (SELECT ROW(ch) AS r FROM {t} WHERE ch IS NOT NULL) s GROUP BY r"),
    query("SELECT count(*)::int AS id FROM (SELECT ROW(CASE WHEN id = 1 THEN 'a'::char(2) ELSE 'a'::char(3) END) AS r FROM {t} WHERE id IN (1, 2)) s GROUP BY r"),
    // CASE resolving to char(n)[] compares the elements it picks without padding.
    valueQuery("SELECT id, ((CASE WHEN true THEN vcs ELSE chs END)[1] = chs[1]::text)::text AS v FROM {t}"),
    // Windowed array_agg of rows compares their fields without padding and sends them padded.
    valueQuery("SELECT id, (array_agg(ROW(ch)) OVER (PARTITION BY id) = ARRAY[ROW(ch)])::text AS v FROM {t} WHERE ch IS NOT NULL"),
    valueQuery(`SELECT id, (to_json(array_agg(ROW(ch)) OVER (PARTITION BY id))::text LIKE '%"a  "%')::text AS v FROM {t}`),
    // ARRAY[ch, vc] is a char(n)[]: the varchar element loses its padding when compared.
    valueQuery("SELECT id, ((ARRAY[ch, vc])[2]::text = ch::text)::text AS v FROM {t}"),
    valueQuery("SELECT id, ((ARRAY[ch, vc])[2] = 'a'::text)::text AS v FROM {t}"),
    valueOf("(ARRAY[ch, vc])[2]", true),
    // A ROW(...) cell of VALUES keeps its fields' padding and compares without it.
    valueQuery(`SELECT t.id, (to_json(s.v)::text LIKE '%"a  "%')::text AS v FROM {t} t CROSS JOIN LATERAL (VALUES (ROW(t.ch))) AS s(v)`),
    valueQuery("SELECT t.id, (s.v = ROW('a'::char(1)))::text AS v FROM {t} t CROSS JOIN LATERAL (VALUES (ROW(t.ch))) AS s(v) WHERE t.ch IS NOT NULL"),
    // DISTINCT ON and ORDER BY an output row read its char(n) fields without padding.
    query("SELECT DISTINCT ON (v) 1 AS id, ROW(CASE WHEN id = 1 THEN 'a'::char(2) ELSE 'a'::char(3) END) AS v FROM {t} WHERE id IN (1, 2) ORDER BY v"),
    query("SELECT DISTINCT ON (v) 1 AS id, ROW(CASE WHEN id = 1 THEN 'a'::char(2) ELSE 'a'::char(3) END) AS v FROM {t} WHERE id IN (1, 2) ORDER BY 2"),
    // So are the char(n) fields of the rows of an array.
    query("SELECT DISTINCT 1 AS id, ARRAY[ROW(CASE WHEN id = 1 THEN 'a'::char(2) ELSE 'a'::char(3) END)] AS v FROM {t} WHERE id IN (1, 2)"),
    query("SELECT count(*)::int AS id, 'x' AS v FROM (SELECT DISTINCT ARRAY[ROW(CASE WHEN id = 1 THEN 'a'::char(2) ELSE 'a'::char(3) END)] FROM {t} WHERE id IN (1, 2)) s"),
    query("SELECT count(*)::int AS id, 'x' AS v FROM (SELECT DISTINCT ROW(ARRAY[ROW(CASE WHEN id = 1 THEN 'a'::char(2) ELSE 'a'::char(3) END)]) FROM {t} WHERE id IN (1, 2)) s"),
    // A cast to char(n)[] pads or cuts each element to n; to bpchar[] it keeps them as they are.
    ...["bpchar[]", "char(3)[]", "char(4)[]", "char(2)[]", "character[]"].flatMap((ty) => [
      {
        label: `live query of chs::${ty}`,
        path: "/v1/query",
        params: { sql: q(`SELECT id, chs::${ty} AS v FROM {t} WHERE id = 1`) },
        truth: `SELECT id::text AS id, array_to_string(chs::${ty}, ',', '') AS v FROM {t} WHERE id = 1`,
        withValue: true,
      },
      {
        label: `live query of vcs::${ty}`,
        path: "/v1/query",
        params: { sql: q(`SELECT id, vcs::${ty} AS v FROM {t} WHERE id = 1`) },
        truth: `SELECT id::text AS id, array_to_string(vcs::${ty}, ',', '') AS v FROM {t} WHERE id = 1`,
        withValue: true,
      },
    ]),
    rowsWhere("vcs::char(1)[] = '{a,z}'"),
    rowsWhere("chs::char(1)[] = ARRAY['a', 'z']::char(1)[]"),
    // A cast to char(n)[] keeps (or cuts and pads) the elements it prints.
    shape(`chs::bpchar[]::text = '{"a  ","zz "}'`),
    shape(`chs::char(4)[]::text = '{"a   ","zz  "}'`),
    shape(`vcs::char(1)[]::text = '{a,z}'`),
    shape("vcs::char(1)[] = '{a,z}'"),
    // Set operations compare the char(n) fields of rows without their padding.
    query("SELECT 1 AS id, ROW('a'::char(2)) AS v UNION SELECT 1, ROW('a'::char(3))"),
    query("SELECT 1 AS id, ROW('a'::char(2)) AS v INTERSECT SELECT 1, ROW('a'::char(3))"),
    query("SELECT 1 AS id, ROW('a'::char(2)) AS v EXCEPT SELECT 1, ROW('a'::char(3))"),
    query("SELECT id, ROW(ch) AS v FROM {t} UNION SELECT id, ROW(ch::char(5)) FROM {t}"),
    // array_agg(ch) is a char(n)[]: its elements compare without their padding.
    valueQuery("SELECT min(id) AS id, (ch = ANY(array_agg(ch)))::text AS v FROM {t} WHERE ch IS NOT NULL GROUP BY ch"),
    valueQuery("SELECT min(id) AS id, (array_agg(ch) = ARRAY[ch])::text AS v FROM {t} WHERE ch IS NOT NULL GROUP BY ch"),
    valueQuery("SELECT min(id) AS id, (vc = ANY(array_agg(ch)))::text AS v FROM {t} WHERE vc IS NOT NULL GROUP BY vc, ch"),
    valueQuery("SELECT min(id) AS id, (ch = ANY(array_agg(vc)))::text AS v FROM {t} WHERE vc IS NOT NULL GROUP BY vc, ch"),
    // A text array cast to bpchar[] keeps its elements' spaces; to char(n)[] it pads them.
    shape(`'{"a  "}'::bpchar[]::text = '{"a  "}'`),
    shape(`'{"a  "}'::char(4)[]::text = '{"a   "}'`),
    // ARRAY[vc] is a varchar[] and ARRAY[ch] a char(n)[]: next to the other they compare as char(n).
    shape("ch = ANY(ARRAY[vc])"),
    shape("vc = ANY(ARRAY[ch])"),
    shape("ch <> ALL(ARRAY[vc])"),
    shape("vc = ANY(ARRAY[ch, 'zz'])"),
    shape("ch = ANY(ARRAY[NULL, vc])"),
    rowsWhere("ch = ANY(ARRAY[vc])"),
    rowsWhere("vc = ANY(ARRAY[ch])"),
    // ARRAY[ch, 'a  '] is a char(n)[]: the quoted element loses its padding like the column.
    shape("ARRAY[ch, 'a  '] = ARRAY[ch, ch]"),
    shape("ARRAY['a  ', ch] = ARRAY[ch, ch]"),
    // An element of ARRAY(SELECT ch ...) compares without its padding, and is sent with it.
    valueQuery("SELECT id, ((ARRAY(SELECT ch FROM {t} t2 WHERE t2.id = t.id))[1]::text = ch::text)::text AS v FROM {t} t WHERE ch IS NOT NULL"),
    valueQuery("SELECT id, ((ARRAY(SELECT k FROM {u} WHERE k = 'a'))[1]::text = 'a')::text AS v FROM {t}"),
    valueQuery("SELECT id, ((ARRAY(SELECT k FROM {u} WHERE k = 'a'))[1:1]::text[] = ARRAY['a'])::text AS v FROM {t}"),
    valueQuery("SELECT id, (ARRAY(SELECT k FROM {u} WHERE k = 'a'))[1] AS v FROM {t}", true),
    valueQuery("SELECT id, concat((ARRAY(SELECT k FROM {u} WHERE k = 'a'))[1], '|') AS v FROM {t}"),
    // The rows of ARRAY(SELECT ROW(ch) ...) compare without their fields' padding, and are sent with it.
    valueQuery("SELECT id, (ARRAY(SELECT ROW(ch) FROM {t} t2 WHERE t2.id = t.id) = ARRAY[ROW(ch)])::text AS v FROM {t} t WHERE ch IS NOT NULL"),
    valueQuery("SELECT id, (ARRAY(SELECT ROW(k) FROM {u} WHERE k = 'a') = ARRAY[ROW('a'::char(3))])::text AS v FROM {t}"),
    valueQuery(`SELECT id, (to_json(ARRAY(SELECT ROW(k) FROM {u} WHERE k = 'a'))::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT id, (to_json(ARRAY(SELECT ROW(ch) FROM {t} t2 WHERE t2.id = t.id))::text LIKE '%"a  "%')::text AS v FROM {t} t`),
    // GREATEST / LEAST of rows send the winner with its fields' padding, and compare without it.
    valueQuery(`SELECT id, (to_json(greatest(ROW(ch), ROW(ch)))::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT id, (to_json(least(ROW(ch), ROW(ch)))::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery("SELECT id, (greatest(ROW(ch), ROW(ch)) = ROW('a'::char(2)))::text AS v FROM {t} WHERE ch IS NOT NULL"),
    // Rows of different field types: the pick keeps its own fields (a text field keeps its spaces).
    valueQuery("SELECT id, (v = ROW(2, t))::text AS v FROM (SELECT id, t, greatest(ROW(1, ch), ROW(2, t)) AS v FROM {t} WHERE t IS NOT NULL) s"),
    // Branches returning rows of different field types: the returned branch keeps its padding.
    valueOf(`(to_json(CASE WHEN id > 0 THEN ROW(ch) ELSE ROW(t) END)::text LIKE '%"a  "%')::text`),
    valueOf(`(to_json(coalesce(CASE WHEN id < 0 THEN ROW(t) END, ROW(ch)))::text LIKE '%"a  "%')::text`),
    valueOf(`(to_json(greatest(ROW(1, ch), ROW(0, t)))::text LIKE '%"a  "%')::text`),
    valueQuery("SELECT id, (v = ROW(1, t))::text AS v FROM (SELECT id, t, least(ROW(2, ch), ROW(1, t)) AS v FROM {t} WHERE t IS NOT NULL) s"),
    valueQuery("SELECT id, (v = ROW(2, ch))::text AS v FROM (SELECT id, ch, greatest(ROW(2, ch), ROW(1, t)) AS v FROM {t} WHERE ch IS NOT NULL) s"),
    // NULLIF of rows sends its first argument with its fields' padding, and compares without it.
    valueQuery(`SELECT id, (to_json(NULLIF(ROW(ch), ROW('z'::char(3))))::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT id, (to_json(ARRAY[NULLIF(ROW(ch), ROW('z'::char(3)))])::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery("SELECT id, (NULLIF(ROW(ch), ROW('z'::char(3))) = ROW('a'::char(2)))::text AS v FROM {t} WHERE ch IS NOT NULL"),
    // A derived-table column holding a scalar subquery's row compares without its fields' padding.
    valueQuery("SELECT id, (v = ROW(ch))::text AS v FROM (SELECT id, ch, (SELECT ROW(ch)) AS v FROM {t}) s WHERE ch IS NOT NULL"),
    valueQuery(`SELECT id, (to_json(v)::text LIKE '%"a  "%')::text AS v FROM (SELECT id, (SELECT ROW(ch)) AS v FROM {t}) s`),
    // A char(n)[] tested against a subquery's bpchar[] compares without the elements' padding.
    valueQuery("SELECT id, (chs IN (SELECT ARRAY['a ', 'zz']::bpchar[]))::text AS v FROM {t}"),
    valueQuery("SELECT id, (chs = ANY(SELECT ARRAY['a ', 'zz']::bpchar[]))::text AS v FROM {t}"),
    // Grouped IN items next to a char(n)[] compare as bpchar[]: the literals' elements lose their padding.
    valueQuery(`SELECT id, (chs IN ('{"a  ",zz}', '{q}'))::text AS v FROM {t}`),
    valueQuery(`SELECT id, (chs NOT IN ('{"a ","zz"}', '{q}'))::text AS v FROM {t}`),
    valueQuery(`SELECT id, (chs IN ('{"a  ",zz}'::char(3)[], '{q}'))::text AS v FROM {t}`),
    valueQuery(`SELECT id, (ARRAY[ch, 'zz'] IN ('{"a  ","zz "}', '{q}'))::text AS v FROM {t}`),
    valueQuery(`SELECT id, (vcs IN (ARRAY['a ', 'zz']::varchar[], '{q}'::varchar[]))::text AS v FROM {t}`),
    // Cast to name[], the char(n) elements lose their padding and the name[] items keep theirs.
    // (A bare char(n)[] has no = with name[] in Postgres.)
    valueQuery(`SELECT id, (chs::name[] IN ('{a,zz}'::name[], '{q}'::name[]))::text AS v FROM {t}`),
    valueQuery(`SELECT id, (chs::name[] IN ('{"a ",zz}'::name[], '{q}'::name[]))::text AS v FROM {t}`),
    shape(`chs IN ('{"a  ",zz}', '{q}')`),
    shape(`chs NOT IN ('{"a ","zz"}', '{q}')`),
    // A recursive CTE's row column keeps the anchor's row padding: compared without it, sent with it.
    valueQuery("WITH RECURSIVE r(x) AS (SELECT ROW(ch) FROM {t} WHERE id = 10 UNION ALL SELECT x FROM r WHERE false) SELECT t.id, (r.x = ROW(t.ch))::text AS v FROM r CROSS JOIN {t} t WHERE t.ch IS NOT NULL"),
    valueQuery(`WITH RECURSIVE r(x) AS (SELECT ROW(ch) FROM {t} WHERE id = 10 UNION ALL SELECT x FROM r WHERE false) SELECT t.id, (to_json(r.x)::text LIKE '%"a  "%')::text AS v FROM r CROSS JOIN {t} t`),
    // CASE picking rows of other field types (text next to char(n)) keeps the text field as it is.
    valueQuery("SELECT id, (v = ROW(t))::text AS v FROM (SELECT id, t, CASE WHEN true THEN ROW(t) ELSE ROW(ch) END AS v FROM {t}) s WHERE t IS NOT NULL"),
    valueQuery("SELECT id, (v = ROW(ch))::text AS v FROM (SELECT id, ch, CASE WHEN false THEN ROW(t) ELSE ROW(ch) END AS v FROM {t}) s WHERE ch IS NOT NULL"),
    // So do VALUES cells: a ROW(t) cell next to a ROW(ch) cell keeps its text field as is.
    valueQuery("SELECT t.id, (s.v = ROW(t.t))::text AS v FROM {t} t CROSS JOIN LATERAL (VALUES (1, ROW(t.t)), (2, ROW(t.ch))) s(n, v) WHERE s.n = 1 AND t.t IS NOT NULL"),
    valueQuery("SELECT t.id, (s.v = ROW(t.ch))::text AS v FROM {t} t CROSS JOIN LATERAL (VALUES (1, ROW(t.t)), (2, ROW(t.ch))) s(n, v) WHERE s.n = 2 AND t.ch IS NOT NULL"),
    // A NULL left column of a set operation takes the right branch's row padding.
    valueQuery("SELECT s.n AS id, (s.v = ROW('a'::char(3)))::text AS v FROM (SELECT 0 AS n, NULL AS v UNION ALL SELECT id, ROW(ch) FROM {t} WHERE ch IS NOT NULL) s"),
    valueQuery(`SELECT s.n AS id, (to_json(s.v)::text LIKE '%"a  "%')::text AS v FROM (SELECT 0 AS n, NULL AS v UNION ALL SELECT id, ROW(ch) FROM {t}) s`),
    // A subscript known only at run time picks a ROW(t) item with its text field as is.
    valueQuery("SELECT id, (v = ROW(t))::text AS v FROM (SELECT id, t, (ARRAY[ROW(ch), ROW(t)])[id - id + 2] AS v FROM {t}) s WHERE t IS NOT NULL"),
    valueQuery("SELECT id, (v = ROW(ch))::text AS v FROM (SELECT id, ch, (ARRAY[ROW(ch), ROW(t)])[id - id + 1] AS v FROM {t}) s WHERE ch IS NOT NULL"),
    // ROW(t) appended to or prepended before ARRAY[ROW(ch)] keeps its text field as is.
    valueQuery("SELECT id, (v[2] = ROW(t))::text AS v FROM (SELECT id, t, ARRAY[ROW(ch)] || ROW(t) AS v FROM {t}) s WHERE t IS NOT NULL"),
    valueQuery("SELECT id, (v[1] = ROW(ch))::text AS v FROM (SELECT id, ch, ARRAY[ROW(ch)] || ROW(t) AS v FROM {t}) s WHERE ch IS NOT NULL"),
    valueQuery("SELECT id, (v[1] = ROW(t))::text AS v FROM (SELECT id, t, ROW(t) || ARRAY[ROW(ch)] AS v FROM {t}) s WHERE t IS NOT NULL"),
    valueQuery(`SELECT id, (to_json(v)::text LIKE '%"a  "%')::text AS v FROM (SELECT id, ARRAY[ROW(ch)] || ROW(t) AS v FROM {t}) s`),
    // A USING column of rows reads its char(n) fields without the padding.
    valueQuery("SELECT t.id, (v = ROW(t.ch))::text AS v FROM (SELECT ROW(ch) AS v FROM {t} WHERE id = 10) a JOIN (SELECT ROW(ch) AS v FROM {t} WHERE id = 10) b USING (v) CROSS JOIN {t} t WHERE t.ch IS NOT NULL"),
    valueQuery("SELECT a.n AS id, 'hit' AS v FROM (SELECT id AS n, ROW(ch) AS v FROM {t}) a JOIN (SELECT ROW(ch::char(2)) AS v FROM {t} WHERE id = 10) b USING (v)"),
    // lag/lead returning a default row of other field types keeps that row's text field as is.
    valueQuery("SELECT id, (lag(ROW(ch), 1, ROW(t)) OVER (PARTITION BY id) = ROW(t))::text AS v FROM {t} WHERE t IS NOT NULL"),
    // The row lag/lead picks keeps its own padding in outputs when value and default differ in type.
    valueQuery(`SELECT id, (to_json(lag(ROW(ch), 1, ROW(t)) OVER (ORDER BY id))::text LIKE '%  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT id, (to_json(lead(ROW(ch), 1, ROW(t)) OVER (ORDER BY id))::text LIKE '%  "%')::text AS v FROM {t}`),
    valueQuery("SELECT id, CASE WHEN rn > 1 AND v IS NOT NULL THEN (v = ROW('a'::char(3)))::text END AS v FROM (SELECT id, row_number() OVER (ORDER BY id) AS rn, lag(ROW(ch), 1, ROW(t)) OVER (ORDER BY id) AS v FROM {t}) s"),
    valueQuery("SELECT id, (lead(ROW(ch), 1, ROW(t)) OVER (PARTITION BY id) = ROW(t))::text AS v FROM {t} WHERE t IS NOT NULL"),
    // A scalar subquery over VALUES (ROW(ch)) compares the row without the padding.
    valueQuery("SELECT id, ((VALUES (ROW(ch))) = ROW(ch))::text AS v FROM {t} WHERE ch IS NOT NULL"),
    valueQuery("SELECT id, ((VALUES (ROW(ch))) = ROW('a'::char(3)))::text AS v FROM {t} WHERE ch IS NOT NULL"),
    // Subscripts of a two-dimensional ARRAY[...] of rows keep their fields' padding.
    valueQuery(`SELECT id, (to_json(v)::text LIKE '%"a  "%')::text AS v FROM (SELECT id, (ARRAY[ARRAY[ROW(ch)]])[1][1] AS v FROM {t}) s`),
    valueQuery(`SELECT id, (to_json(v)::text LIKE '%"a  "%')::text AS v FROM (SELECT id, (ARRAY[ARRAY[ROW(ch)]])[1:1][1:1] AS v FROM {t}) s`),
    valueQuery(`SELECT id, (to_json(v)::text LIKE '%"a  "%')::text AS v FROM (SELECT id, (ARRAY[ARRAY[ROW(ch)]])[1][1:1] AS v FROM {t}) s`),
    valueQuery("SELECT id, ((ARRAY[ARRAY[ROW(ch)]])[1][1] = ROW('a'::char(3)))::text AS v FROM {t} WHERE ch IS NOT NULL"),
    // So do arrays of rows joined with ||.
    valueQuery(`SELECT id, (to_json(ARRAY[ROW(ch)] || ARRAY[ROW(ch)])::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery(`SELECT id, (to_json(ARRAY[ROW(ch)] || ROW(ch))::text LIKE '%"a  "%')::text AS v FROM {t}`),
    valueQuery("SELECT id, ((ARRAY[ROW(ch)] || ARRAY[ROW(ch)]) = ARRAY[ROW('a'::char(2)), ROW('a'::char(2))])::text AS v FROM {t} WHERE ch IS NOT NULL"),
    // ARRAY(SELECT vc ...) is a varchar[]: its elements compare with char(n) as char(n).
    rowsWhere("ch = ANY(ARRAY(SELECT vc FROM {t} WHERE id = 10))"),
    rowsWhere("ch <> ALL(ARRAY(SELECT vc FROM {t} WHERE id = 10))"),
    // ROW(ch) group keys group char(n) values without their padding.
    valueQuery("SELECT min(id) AS id, count(*)::text AS v FROM {t} GROUP BY ROW(ch)"),
    // unnest(varchar[]) gives varchar values, which compare with char(n) as char(n).
    valueQuery("SELECT t.id, (t.ch = u.c)::text AS v FROM {t} t CROSS JOIN LATERAL unnest(t.vcs) AS u(c)"),
    valueQuery("SELECT t.id, (u.c = t.ch)::text AS v FROM {t} t CROSS JOIN LATERAL unnest(t.vcs) AS u(c)"),
    // A varchar USING column compares with char(n) as char(n).
    valueQuery("SELECT id, (l.ch = vc)::text AS v FROM {t} l JOIN {t} r USING (id, vc)"),
    valueQuery("SELECT id, (vc = l.ch)::text AS v FROM {t} l JOIN {t} r USING (id, vc)"),
    rowsWhere("id IN (SELECT id FROM {t} l JOIN {t} r USING (id, vc) WHERE l.ch = vc)"),
    // A VALUES column takes the first typed cell's type; char(n) cells keep their padding.
    valueQuery("SELECT id, x AS v FROM {t}, LATERAL (VALUES ('a  '::bpchar)) s(x) WHERE id = 1", true),
    valueQuery("SELECT 1 AS id, x AS v FROM (VALUES ('a  '::bpchar)) s(x)", true),
    valueQuery("SELECT id, x AS v FROM {t}, LATERAL (VALUES (t.ch)) s(x)", true),
    valueQuery("SELECT id, (x = t.vc)::text AS v FROM {t}, LATERAL (VALUES (t.ch)) s(x)"),
    valueQuery("SELECT id, (x = 'a')::text AS v FROM {t}, LATERAL (VALUES ('a  '::bpchar), ('b'::varchar)) s(x) WHERE id = 1"),
    valueQuery("SELECT id, (x = 'x')::text AS v FROM {t}, LATERAL (VALUES ('x  '), ('a  '::char(3))) s(x) WHERE id = 1"),
    valueQuery("SELECT id, x AS v FROM {t}, LATERAL (VALUES ('x  '), ('a  '::char(3))) s(x) WHERE id = 1", true),
    valueQuery("SELECT id, x AS v FROM {t}, LATERAL (VALUES (NULL), ('a  '::bpchar)) s(x) WHERE id = 1", true),
    {
      label: "live query of a char(n)[] VALUES cell",
      path: "/v1/query",
      params: { sql: q("SELECT id, x AS v FROM {t}, LATERAL (VALUES (t.chs)) s(x) WHERE id = 1") },
      truth: "SELECT id::text AS id, array_to_string(chs, ',', '') AS v FROM {t} WHERE id = 1",
      withValue: true,
    },
    rowsWhere("ch IN (VALUES ('a  '::bpchar), ('abc'::bpchar))"),
    rowsWhere("vc IN (SELECT x FROM (VALUES ('a  '::bpchar)) s(x))"),
    rowsWhere("t IN (SELECT x FROM (VALUES ('a  '::bpchar)) s(x))"),
    // varchar first: the char(n) cell is converted to varchar and loses its padding.
    valueQuery("SELECT id, x AS v FROM {t}, LATERAL (VALUES ('b'::varchar), ('a  '::bpchar)) s(x) WHERE id = 1", true),
    valueQuery("SELECT id, (x = 'a ')::text AS v FROM {t}, LATERAL (VALUES ('b'::varchar), ('a  '::bpchar)) s(x) WHERE id = 1"),
    // NULLIF(varchar, 'b') is text (varchar = unknown resolves to texteq), so it compares
    // with char(n) as text.
    rowsWhere("ch = nullif(vc, 'b')"),
    rowsWhere("nullif(vc, 'b') = ch"),
    rowsWhere("ch = nullif(ch, 'b')"),
    shape("ch = nullif(vc, 'b')"),
    shape("ch = nullif(ch, 'b')"),
    {
      // (/v1/query sends a row as its list of fields, on main too.)
      label: "live query of array_agg(ROW(ch))",
      path: "/v1/query",
      params: { sql: q("SELECT min(id) AS id, (array_agg(ROW(ch)))[1] AS v FROM {t} WHERE id = 1") },
      truth: "SELECT id::text AS id, concat(ch) AS v FROM {t} WHERE id = 1",
      withValue: true,
    },
    {
      label: "live query of array_agg(ROW(ch)) with GROUP BY",
      path: "/v1/query",
      params: { sql: q("SELECT id, (array_agg(ROW(ch)))[1] AS v FROM {t} WHERE id = 1 GROUP BY id") },
      truth: "SELECT id::text AS id, concat(ch) AS v FROM {t} WHERE id = 1",
      withValue: true,
    },
    {
      label: "live query of array_agg(DISTINCT ROW(ch))",
      path: "/v1/query",
      params: { sql: q("SELECT min(id) AS id, (array_agg(DISTINCT ROW(ch)))[1] AS v FROM {t} WHERE id = 1") },
      truth: "SELECT id::text AS id, concat(ch) AS v FROM {t} WHERE id = 1",
      withValue: true,
    },
    // char(n)[] membership in a subquery compares the elements as char(n).
    query("SELECT t.id FROM {t} WHERE chs IN (SELECT t2.chs FROM {t} t2 WHERE t2.id = 1)"),
    query("SELECT t.id FROM {t} WHERE chs = ANY (SELECT t2.chs FROM {t} t2 WHERE t2.id = 10)"),
    query("SELECT t.id FROM {t} WHERE chs NOT IN (SELECT t2.chs FROM {t} t2 WHERE t2.id = 1 AND t2.chs IS NOT NULL)"),
    // GROUP BY keys keep their varchar type for HAVING.
    valueQuery("SELECT min(id) AS id, count(*)::text AS v FROM {t} GROUP BY ch, vc HAVING ch = vc"),
    valueQuery("SELECT min(id) AS id, count(*)::text AS v FROM {t} GROUP BY ch, vc HAVING vc = ch"),
    valueQuery("SELECT min(id) AS id, count(*)::text AS v FROM {t} GROUP BY ch, t HAVING ch = t"),
    valueQuery("SELECT min(id) AS id, count(*)::text AS v FROM {t} GROUP BY ch, vc HAVING ch = vc OR count(*) > 100"),
    valueQuery("SELECT min(id) AS id, count(*)::text AS v FROM {t} GROUP BY ch, vc HAVING vc = ch OR count(*) > 100"),
    valueQuery("SELECT min(id) AS id, string_agg(ch, ',' ORDER BY id) AS v FROM {t}"),
    // char(n)[] and varchar[] columns: elements of a char(n)[] lose their padding.
    shape("ch = ANY (chs)"),
    rowsWhere("ch = ANY (chs)"),
    shape("vc = ANY (chs)"),
    rowsWhere("vc = ANY (chs)"),
    shape("ch = ANY (vcs)"),
    rowsWhere("ch = ANY (vcs)"),
    shape("ch <> ALL (chs)"),
    rowsWhere("ch <> ALL (chs)"),
    shape("'a'::text = ANY (chs)"),
    rowsWhere("'a'::text = ANY (chs)"),
    shape("'a '::text = ANY (chs)"),
    rowsWhere("'a '::text = ANY (chs)"),
    shape("'a ' = ANY (chs)"),
    rowsWhere("'a ' = ANY (chs)"),
    // The first typed argument gives the common type of COALESCE / GREATEST / CASE.
    shape("ch = coalesce(vc, vc)"),
    rowsWhere("ch = coalesce(vc, vc)"),
    rowsWhere("ch = greatest(vc, vc)"),
    shape("coalesce(vc, ch) = 'a '"),
    rowsWhere("coalesce(vc, ch) = 'a '"),
    shape("coalesce(t, ch) = 'a '"),
    rowsWhere("coalesce(t, ch) = 'a '"),
    shape("coalesce(ch, t) = 'a '"),
    rowsWhere("coalesce(ch, t) = 'a '"),
    rowsWhere("(CASE WHEN id > 0 THEN vc ELSE ch END) = 'a'"),
    rowsWhere("(CASE WHEN id > 0 THEN ch ELSE vc END) = 'a '"),
    // Joins of a char(n) key with a varchar one compare as bpchar.
    // The same varchar join key, indexed once trimmed (next to char(n)) and once as it is.
    query("SELECT t.id FROM {u} JOIN {t} ON u.k = t.vc"),
    query("SELECT t.id FROM {u} JOIN {t} ON u.k::text = t.vc"),
    query("SELECT t.id FROM {u} JOIN {t} ON u.k::text = t.vc WHERE t.id > 0"),
    query("SELECT t.id FROM {t} JOIN {u} ON u.k = t.vc"),
    query("SELECT t.id FROM {t} JOIN {u} ON t.vc = u.k"),
    query("SELECT t.id FROM {t} WHERE EXISTS (SELECT 1 FROM {u} WHERE u.k = t.vc AND u.k = 'a ')"),
    // The optimized correlated subquery keeps the inner varchar column's type too.
    query("SELECT t.id FROM {t} WHERE EXISTS (SELECT 1 FROM {t} t2 WHERE t2.id = t.id AND t2.ch = t2.vc)"),
    query("SELECT t.id FROM {t} WHERE EXISTS (SELECT 1 FROM {t} t2 WHERE t2.id = t.id AND t2.vc = t2.ch)"),
    // Row-valued join keys compare field by field, each field as Postgres resolves it.
    query("SELECT l.id * 100 + r.id AS id FROM {t} l JOIN {t} r ON ROW(l.ch) = ROW(r.vc)"),
    query("SELECT l.id * 100 + r.id AS id FROM {t} l JOIN {t} r ON ROW(l.vc, l.id) = ROW(r.ch, r.id)"),
    query("SELECT l.id * 100 + r.id AS id FROM {t} l JOIN {t} r ON ROW(l.t) = ROW(r.ch)"),
    // JSON keeps the padding (read back as text, since json output differs on main).
    valueOf("json_build_array(to_json(ch)) ->> 0"),
    valueOf("jsonb_build_array(to_jsonb(ch)) ->> 0"),
    valueOf("json_build_object('k', ch) ->> 'k'"),
    valueOf("jsonb_build_array(ch, bp) ->> 0"),

    shape("ch = 'a'"),
    shape("ch = 'a  '"),
    shape("ch = 'a '"),
    shape("ch = $1", { "1": "a " }),
    shape("ch <> 'a'"),
    shape("NOT (ch = 'a')"),
    shape("ch IN ('a', 'ab')"),
    shape("ch IN ('a ', t)"),
    shape("ch NOT IN ('a', 'ab')"),
    shape("ch = ANY ('{a,ab}')"),
    shape("ch = ANY (ARRAY['a ', 'ab'])"),
    shape("ch IS DISTINCT FROM 'a'"),
    shape("ch = t"),
    shape("ch <> t"),
    shape("ch = vc"),
    shape("ch = bp"),
    shape("bp = 'ab'"),
    shape("bp = 'ab   '"),
    shape("ch = 'a '::text"),
    shape("ch = 'a'::varchar"),
    shape("ch::text = 'a'"),
    shape("ch::varchar = 'a'"),
    shape("length(ch) = 1"),
    shape("ch || 'x' = 'ax'"),
    shape("upper(ch) = 'A'"),
    shape("ch IN ('a ', 'z'::text)"),
    rowsWhere("ch IN ('a ', 'z'::text)"),
    shape("ch IN ('a '::text)"),
    rowsWhere("ch IN ('a '::text)"),
    shape("ch IN ('a '::text, 'z'::text)"),
    rowsWhere("ch IN ('a '::text, 'z'::text)"),
    shape("ch NOT IN ('a ', 'z'::text)"),
    rowsWhere("ch NOT IN ('a ', 'z'::text)"),
    // A subquery that reads only its own columns is grouped with the other items without
    // columns; one that reads this query's columns is compared on its own.
    rowsWhere("ch IN ('a  '::text, (SELECT vc FROM {t} WHERE id = 3))"),
    rowsWhere("ch IN ('a  '::text, (SELECT u.vc FROM {t} u WHERE u.id = 3))"),
    rowsWhere("ch IN ('a  '::text, (SELECT u.vc FROM {t} u WHERE u.id = t.id + 100))"),
    rowsWhere("ch NOT IN ('a  '::text, (SELECT vc FROM {t} WHERE id = 3))"),
    valueQuery("SELECT id, (ch IN ('a  '::text, (SELECT vc FROM {t} WHERE id = 3)))::text AS v FROM {t}"),
    valueQuery("SELECT id, (ch IN ('a  '::text, (SELECT u.vc FROM {t} u WHERE u.id = 3)))::text AS v FROM {t} t"),
    valueQuery("SELECT id, (ch IN ('a  '::text, (SELECT u.vc FROM {t} u WHERE u.id = t.id)))::text AS v FROM {t} t"),
    // Limited to values whose order is the same in every collation (see the note below).
    rowsWhere("vc IN ('a', 'a ') AND vc BETWEEN 'a '::text AND ch"),
    shape("(ch, id) = ('a  ', 1)"),
    rowsWhere("(ch, id) = ('a  ', 1)"),
    shape("(ch, id) = ('a ', 1)"),
    rowsWhere("(ch, id) = ('a ', 1)"),
    shape("(ch, id) IN (('a ', 1))"),
    shape("(ch, id) IN (('a ', 1), ('ab', 2))"),
    rowsWhere("(ch, id) IN (('a ', 1), ('ab', 2))"),
    shape("(vc, id) IN (('a'::char(3), 10), ('zz', 2))"),
    rowsWhere("(vc, id) IN (('a'::char(3), 10), ('zz', 2))"),
    shape("vc IN ('a'::char(3), 'z')"),
    rowsWhere("vc IN ('a'::char(3), 'z')"),
    shape("vc IN ('a'::char(3))"),
    rowsWhere("vc IN ('a'::char(3))"),
    rowsWhere("(ch, id) IN (('a ', 1))"),
    shape("(ch, id) IS NOT DISTINCT FROM ('a ', 1)"),
    rowsWhere("(ch, id) IS NOT DISTINCT FROM ('a ', 1)"),
    shape("(ch, id) = ('a '::text, 1)"),
    rowsWhere("(ch, id) = ('a '::text, 1)"),
    shape("coalesce(ch, ch) LIKE 'a'"),
    rowsWhere("coalesce(ch, ch) LIKE 'a'"),
    rowsWhere("(CASE WHEN id > 0 THEN ch END) LIKE 'a'"),
    shape("concat(coalesce(ch, bp), '|') = 'a  |'"),
    rowsWhere("concat(coalesce(ch, bp), '|') = 'a  |'"),
    shape("concat('a '::bpchar, '|') = 'a |'"),
    rowsWhere("concat('a '::bpchar, '|') = 'a |'"),
    shape("ch LIKE 'a%'"),
    shape("ch LIKE 'a'"),
    shape("ch LIKE 'a  '"),
    shape("bp LIKE 'ab '"),
    shape("concat(ch, '|') = 'a  |'"),
    shape("coalesce(ch, 'zz ') = 'zz'"),
    shape("nullif(ch, 'a ') IS NULL"),
    shape("t::char(2) = 'ab'"),
    shape("t::bpchar = 'a  '"),
    shape("ch IN (SELECT k FROM {u})"),
    shape("t IN (SELECT k FROM {u})"),
    shape("t NOT IN (SELECT k FROM {u})"),
    shape("ch = 'a' AND id IN (SELECT id FROM {t})"),
    shape("ch <> t AND id IN (SELECT id FROM {t})"),
    shape("vc = 'a'"),
    shape("t NOT IN ('a', 'ab')"),

    rowsWhere("ch = 'a'"),
    rowsWhere("ch = 'a '"),
    rowsWhere("ch <> 'a'"),
    rowsWhere("ch IN ('a', 'ab')"),
    rowsWhere("ch NOT IN ('a', 'ab')"),
    rowsWhere("ch = ANY ('{a,ab}')"),
    rowsWhere("ch = ANY (ARRAY['a ', 'ab'])"),
    rowsWhere("ch IS DISTINCT FROM 'a '"),
    rowsWhere("ch = t"),
    rowsWhere("ch = vc"),
    rowsWhere("ch = bp"),
    rowsWhere("bp = 'ab'"),
    // Ordering bounds that are equal once trimmed, so the result does not depend on the
    // database collation (text ordering follows code points here, see issue 108).
    rowsWhere("ch BETWEEN 'a  ' AND 'a'"),
    rowsWhere("CASE ch WHEN 'a ' THEN true ELSE false END"),
    rowsWhere("coalesce(ch, 'zz ') = 'zz'"),
    rowsWhere("ch LIKE 'a  '"),
    rowsWhere("ch ~ '^a  $'"),
    rowsWhere("t IN (SELECT k FROM {u})"),
    rowsWhere("t NOT IN (SELECT k FROM {u})"),
    rowsWhere("ch IN (SELECT k FROM {u})"),
    rowsWhere("EXISTS (SELECT 1 FROM {u} WHERE k = t)"),
    rowsWhere("EXISTS (SELECT 1 FROM {u} WHERE k = 'a ' AND k = ch)"),
    rowsWhere("EXISTS (SELECT 1 FROM {u} WHERE k = vc)"),
    rowsWhere("EXISTS (SELECT 1 FROM {u} WHERE k = bp)"),
    valueOf("ch", true),
    valueOf("bp", true),
    valueOf("ch::text"),
    valueOf("bp::text"),
    valueOf("length(ch)"),
    valueOf("octet_length(ch)"),
    valueOf("ch || '|'"),
    valueOf("upper(ch)"),
    valueOf("concat(ch, '|')"),
    valueOf("ch = t"),
    valueOf("ch = 'a '"),
    valueOf("'abcd'::char(2) || '|'"),
    valueOf("t::char(2)::text"),
    valueOf("(SELECT k FROM {u} WHERE k = t.t)::text"),
    valueOf("(SELECT count(*) FROM {u} WHERE k = t.t)"),
  ];

  const truthOf = async (c: Check): Promise<string> =>
    (await pgRows(q(c.truth)))
      .map((r) => (c.withValue ? `${r.id}=${r.v === null ? "NULL" : `'${String(r.v)}'`}` : String(r.id)))
      .sort()
      .join(" ");

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(`
      CREATE SCHEMA "${S}";
      CREATE TABLE "${S}".t (id int PRIMARY KEY, ch char(3), bp bpchar, t text, vc varchar(3));
      CREATE TABLE "${S}".u (k char(3) PRIMARY KEY);
      INSERT INTO "${S}".t VALUES (1, 'a', 'a', 'a', 'a'), (2, 'ab', 'ab ', 'ab', 'ab'), (3, 'abc', 'abc', 'abc', 'abc'),
        (4, NULL, NULL, NULL, NULL), (5, '', '', '', ''), (6, 'a b', 'a b', 'a b', 'a b'), (7, 'A', 'A', 'A', 'A'),
        (10, 'a', 'a  ', 'a ', 'a ');
      ALTER TABLE "${S}".t ADD COLUMN chs char(3)[], ADD COLUMN vcs varchar(3)[];
      UPDATE "${S}".t SET chs = ARRAY[ch, 'zz']::char(3)[], vcs = ARRAY[vc, 'zz']::varchar(3)[];
      INSERT INTO "${S}".u VALUES ('a'), ('abc');
      CREATE TABLE "${S}".g (id int PRIMARY KEY, b bpchar);
      INSERT INTO "${S}".g VALUES (1, 'a '), (2, 'a  '), (3, 'b  '), (4, 'b ');
    `);
    server = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName: `ets_slot_${tag}`,
      publicationName: `ets_pub_${tag}`,
      livePollTimeoutMs: 300,
    });
  });

  after(async () => {
    await server?.stop();
    if (admin) {
      await admin.query(`DROP SCHEMA IF EXISTS "${S}" CASCADE`).catch(() => {});
      await admin.query(`SELECT pg_drop_replication_slot('ets_slot_${tag}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "ets_pub_${tag}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  // Over 200 checks, each synced three times: longer than the 5 s Bun gives a test by default.
  it("every shape and live query holds the rows Postgres selects, before and after writes and for a new client", { timeout: 120_000 }, async () => {
    const problems: string[] = [];
    const clients = CHECKS.map((c) => new Client(c.path, c.params));
    for (const [i, c] of CHECKS.entries()) {
      await clients[i]!.sync();
      const want = await truthOf(c);
      const got = clients[i]!.lines(c.withValue);
      if (got !== want) problems.push(`${c.label}, first sync: Postgres [${want}], client [${got}]`);
    }
    await admin.query(`
      INSERT INTO "${S}".t VALUES (8, 'a', 'ab', 'a', 'a'), (9, 'zz', 'zz', 'zz', 'zz');
      UPDATE "${S}".t SET ch = 'a', bp = 'ab', t = 'a', vc = 'a' WHERE id = 3;
      UPDATE "${S}".t SET ch = 'q', t = 'q', vc = 'q' WHERE id = 1;
      UPDATE "${S}".t SET t = 'abc' WHERE id = 6;
      INSERT INTO "${S}".u VALUES ('zz'), ('a b');
      DELETE FROM "${S}".u WHERE k = 'abc';
      DELETE FROM "${S}".g WHERE id IN (1, 4);
    `);
    for (const [i, c] of CHECKS.entries()) {
      const want = await truthOf(c);
      await clients[i]!.catchUp(want, c.withValue);
      const got = clients[i]!.lines(c.withValue);
      if (got !== want) problems.push(`${c.label}, after writes: Postgres [${want}], client [${got}]`);
    }
    for (const c of CHECKS) {
      const fresh = new Client(c.path, c.params);
      await fresh.sync();
      const want = await truthOf(c);
      const got = fresh.lines(c.withValue);
      if (got !== want) problems.push(`${c.label}, new client: Postgres [${want}], client [${got}]`);
    }
    assert.deepEqual(problems, []);
  });
});
