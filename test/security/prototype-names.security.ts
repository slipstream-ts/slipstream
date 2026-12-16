/**
 * Names that every JavaScript object already has.
 *
 * `__proto__`, `constructor`, `toString` and their kin are ordinary text to Postgres. A
 * person can pick one as a user name, an application can store one as a member of a JSON
 * document, and a schema can use one as a column name. A server written in JavaScript
 * that keeps rows in plain objects can lose such a value, read an inherited one in its
 * place, or throw. None of that may reach a client: whatever Postgres returns for a
 * shape or a live query is what the client must hold.
 *
 * Three groups, each compared with Postgres when the client first syncs, after two rounds
 * of writes it follows, and for a client that opens afterwards:
 *
 *  - the names as values: keys, group values, and above all members of an exclusion list
 *    (`id NOT IN (SELECT ...)`), where a miss serves a row that should be withheld;
 *  - the names as members of JSON documents;
 *  - the names as column names and as aliases in a live query.
 *
 * The packaged client is checked too: no value it hands out may have a prototype that
 * came from the data, and `Object.prototype` must be what it was.
 *
 * A second part is about access rules. An auth file names the tables a caller may read.
 * A table that is not named must be refused, also when its name is `constructor` or
 * `toString`, for which a lookup in a plain object finds something.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { LiveQuery, Shape, ShapeStream } from "../../src/client/index.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { brief, knownGap, openAdmin, qs, REPO_ROOT, request, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { ShapeMirror } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

const ISSUE = "#306";
const STUCK_GAP = `a row with a JSON member named __proto__ is never withdrawn: it is served although it is on the exclusion list, and after it is deleted (${ISSUE})`;
const MEMBER_GAP = `a member named __proto__ is missing from the JSON value (${ISSUE})`;
const COLUMN_GAP = `a column named __proto__ is missing from the rows, filters on it match nothing and its changes are not sent (${ISSUE})`;
const ALIAS_GAP = `a live query column named or read from __proto__ is missing, or is an empty object (${ISSUE})`;
const THROW_GAP = `a JSON document with a member named toString makes the query answer 500 (${ISSUE})`;

const NAMES = ["__proto__", "constructor", "prototype", "toString", "valueOf", "hasOwnProperty", "__defineGetter__", "then", "length", "plain"];
const PATIENCE_MS = 8_000;
const MISSING = "«no such column in the row»";

type Admin = Awaited<ReturnType<typeof openAdmin>>;
type Kind = "text" | "json";

interface Check {
  label: string;
  route: "/v1/shape" | "/v1/query";
  /** `{t}`, `{m}`, `{u}`, `{c}` and `{d}` are the five tables. */
  params: Record<string, string>;
  /** What Postgres returns: one column per entry of `cols`, in their order. */
  truth: string;
  /** The columns a client must hold, by the name the server gives them. */
  cols: Array<[name: string, kind: Kind]>;
  gap?: string;
}

/** A JSON value as text with its members in one order. It builds no object, so no name is special. */
function canon(v: unknown): string {
  if (v === null || v === undefined) return "null";
  if (Array.isArray(v)) return `[${v.map(canon).join(",")}]`;
  if (typeof v === "object") {
    const rec = v as Record<string, unknown>;
    return `{${Object.keys(rec)
      .sort()
      .map((k) => `${JSON.stringify(k)}:${canon(Object.getOwnPropertyDescriptor(rec, k)?.value)}`)
      .join(",")}}`;
  }
  return JSON.stringify(v);
}

function scalar(v: unknown): string {
  return v === null || v === undefined ? "∅" : String(v);
}

/** A value the server sent: shapes send every value as text, live queries send JSON values. */
function served(v: unknown, kind: Kind, route: Check["route"]): string {
  if (v === MISSING) return MISSING;
  if (kind === "text") return scalar(v);
  // A live query sends SQL NULL and a JSON null alike, so the two are not told apart here.
  if (v === null || v === undefined) return "null";
  if (route === "/v1/query") return canon(v);
  try {
    return canon(JSON.parse(String(v)));
  } catch {
    return `not JSON: ${String(v)}`;
  }
}

function fromPostgres(v: string | null | undefined, kind: Kind): string {
  if (kind === "text") return scalar(v);
  return v === null || v === undefined ? "null" : canon(JSON.parse(v));
}

const shape = (label: string, where: string | undefined, table: "t" | "m" | "c", cols: Check["cols"], gap?: string, columns?: string): Check => ({
  label: `shape${where ? ` where ${where}` : ", the whole table"}${columns ? ` (columns ${columns})` : ""}: ${label}`,
  route: "/v1/shape",
  params: { table: `{${table}}`, ...(where ? { where } : {}), ...(columns ? { columns } : {}) },
  truth: `SELECT ${cols.map(([name]) => `"${name}"`).join(", ")} FROM {${table}}${where ? ` WHERE ${where}` : ""}`,
  cols,
  gap,
});

const query = (label: string, sql: string, cols: Check["cols"], gap?: string, truth?: string): Check => ({
  label: `live query ${sql}: ${label}`,
  route: "/v1/query",
  params: { sql },
  truth: truth ?? sql,
  cols,
  gap,
});

const T_ROW: Check["cols"] = [["id", "text"], ["grp", "text"], ["n", "text"]];
const T_KEY: Check["cols"] = [["id", "text"], ["n", "text"]];
const T_DOC: Check["cols"] = [["id", "text"], ["j", "json"]];
const C_ROW: Check["cols"] = [["id", "text"], ["__proto__", "text"], ["constructor", "text"], ["toString", "text"], ["valueOf", "json"], ["hasOwnProperty", "text"]];
const C_SAFE: Check["cols"] = [["id", "text"], ["constructor", "text"], ["toString", "text"], ["hasOwnProperty", "text"]];

const CHECKS: Check[] = [
  // The names as values.
  shape("keys and group values", undefined, "t", T_ROW),
  shape("one key", `id = '__proto__'`, "t", T_ROW),
  shape("a list of keys", `id IN ('constructor', 'toString', '__proto__', 'nope')`, "t", T_ROW),
  shape("a group value", `grp = 'hasOwnProperty'`, "t", T_ROW),
  shape("a key that is not in a list", `id NOT IN ('__proto__', 'constructor')`, "t", T_ROW),
  shape("keys on a list in another table", `id IN (SELECT k FROM {u})`, "t", T_KEY),
  shape("keys that are not on a list in another table", `id NOT IN (SELECT k FROM {u})`, "t", T_KEY),
  shape("group values that are not on a list in another table", `grp NOT IN (SELECT k FROM {u})`, "t", T_KEY),
  query("keys on a list", `SELECT id, n FROM {t} WHERE id IN (SELECT k FROM {u})`, T_KEY),
  query("keys that are not on a list", `SELECT id, n FROM {t} WHERE id NOT IN (SELECT k FROM {u})`, T_KEY),
  query("keys with no row in the other table", `SELECT id, n FROM {t} WHERE NOT EXISTS (SELECT 1 FROM {u} WHERE {u}.k = {t}.id)`, T_KEY),
  query("keys left over by an outer join", `SELECT a.id, a.n FROM {t} a LEFT JOIN {u} b ON b.k = a.id WHERE b.k IS NULL`, T_KEY),
  query("an inner join on the key", `SELECT a.id, a.n FROM {t} a JOIN {u} b ON b.k = a.id`, T_KEY),
  query("groups", `SELECT grp, count(*) AS c, max(n) AS top FROM {t} GROUP BY grp`, [["grp", "text"], ["c", "text"], ["top", "text"]]),
  query("distinct values", `SELECT DISTINCT grp FROM {t}`, [["grp", "text"]]),
  query("a CASE on the key", `SELECT id, CASE id WHEN '__proto__' THEN 1 WHEN 'constructor' THEN 2 ELSE 0 END AS v FROM {t}`, [["id", "text"], ["v", "text"]]),
  query("a count per key of the other table", `SELECT k, (SELECT count(*) FROM {t} x WHERE x.grp = y.k) AS c FROM {u} y`, [["k", "text"], ["c", "text"]]),
  query("a window per group", `SELECT id, row_number() OVER (PARTITION BY grp ORDER BY n) AS r FROM {t}`, [["id", "text"], ["r", "text"]]),

  // The names as members of JSON documents.
  shape("documents", undefined, "m", T_DOC),
  shape("documents of a shape with a subquery", `id IN (SELECT k FROM {u})`, "m", T_DOC, MEMBER_GAP),
  shape("rows with such documents, on a list in another table", `id IN (SELECT k FROM {u})`, "m", T_KEY, STUCK_GAP),
  shape("rows with such documents, not on a list in another table", `id NOT IN (SELECT k FROM {u})`, "m", T_KEY, STUCK_GAP),
  query("documents", `SELECT id, j FROM {m}`, T_DOC, MEMBER_GAP),
  query("rows without their documents, not on a list", `SELECT id, n FROM {m} WHERE id NOT IN (SELECT k FROM {u})`, T_KEY),
  query("rows with their documents, not on a list", `SELECT id, j FROM {m} WHERE id NOT IN (SELECT k FROM {u})`, [["id", "text"]], STUCK_GAP, `SELECT id FROM {m} WHERE id NOT IN (SELECT k FROM {u})`),
  query("rows with their documents, on a list", `SELECT id, j FROM {m} WHERE id IN (SELECT k FROM {u})`, [["id", "text"]], STUCK_GAP, `SELECT id FROM {m} WHERE id IN (SELECT k FROM {u})`),
  query(
    "rows with their documents and no row in the other table",
    `SELECT id, j FROM {m} WHERE NOT EXISTS (SELECT 1 FROM {u} WHERE {u}.k = {m}.id)`,
    [["id", "text"]],
    STUCK_GAP,
    `SELECT id FROM {m} WHERE NOT EXISTS (SELECT 1 FROM {u} WHERE {u}.k = {m}.id)`
  ),
  query(
    "members read by name",
    `SELECT id, j -> '__proto__' AS a, j -> 'constructor' AS b, j ->> 'toString' AS c, j ? 'hasOwnProperty' AS d, j -> 'nested' -> '__proto__' AS e, j #>> '{nested,valueOf}' AS f FROM {m}`,
    [["id", "text"], ["a", "json"], ["b", "json"], ["c", "text"], ["d", "text"], ["e", "json"], ["f", "text"]]
  ),
  query("a document built from the key", `SELECT id, jsonb_build_object(id, n) AS v FROM {t}`, [["id", "text"], ["v", "json"]], MEMBER_GAP),
  query("a document built from a literal name", `SELECT id, jsonb_build_object('__proto__', n, 'constructor', id) AS v FROM {t}`, [["id", "text"], ["v", "json"]], MEMBER_GAP),
  query("documents gathered per group", `SELECT n % 2 AS g, jsonb_agg(j ORDER BY n) AS v FROM {m} GROUP BY n % 2`, [["g", "text"], ["v", "json"]], MEMBER_GAP),

  // The names as column names.
  shape("every column", undefined, "c", C_ROW, COLUMN_GAP),
  shape("the other columns", undefined, "c", C_SAFE, undefined, `id,"constructor","toString","hasOwnProperty"`),
  shape("two chosen columns", undefined, "c", [["id", "text"], ["__proto__", "text"]], COLUMN_GAP, `id,"__proto__"`),
  shape("a filter on the column", `"__proto__" = 'p1'`, "c", C_SAFE, COLUMN_GAP),
  shape("a filter on the column being NULL", `"__proto__" IS NULL`, "c", C_SAFE, COLUMN_GAP),
  shape("a filter on the column not being NULL", `"__proto__" IS NOT NULL`, "c", C_SAFE),
  shape("a filter on another such column", `"constructor" > 7`, "c", C_SAFE),
  shape("a pattern on another such column", `"toString" LIKE 's%'`, "c", C_SAFE),
  shape("a boolean column", `"hasOwnProperty"`, "c", C_SAFE),
  query("the columns", `SELECT id, "__proto__", "constructor", "toString" FROM {c}`, [["id", "text"], ["__proto__", "text"], ["constructor", "text"], ["toString", "text"]], ALIAS_GAP),
  query("the other columns", `SELECT id, "constructor", "toString", "hasOwnProperty" FROM {c}`, C_SAFE),
  query("the column under another name", `SELECT id, "__proto__" AS p FROM {c}`, [["id", "text"], ["p", "text"]], ALIAS_GAP),
  query("another column under that name", `SELECT id, "constructor" AS "__proto__" FROM {c}`, [["id", "text"], ["__proto__", "text"]], ALIAS_GAP),
  query("a filter on the column", `SELECT id FROM {c} WHERE "__proto__" = 'p1'`, [["id", "text"]], ALIAS_GAP),
  query("groups by the column", `SELECT "__proto__" AS p, count(*) AS c FROM {c} GROUP BY "__proto__"`, [["p", "text"], ["c", "text"]], ALIAS_GAP),
  query("other columns under such names", `SELECT id AS "toString", "constructor" AS "valueOf", "toString" AS "constructor" FROM {c}`, [["toString", "text"], ["valueOf", "text"], ["constructor", "text"]]),
];

/** Live queries that use a JSON operator on documents one of which has a member named `toString`. */
const THROWERS = [
  `SELECT id, j || '{"b": 2}'::jsonb AS v FROM {d}`,
  `SELECT id, j - 'a' AS v FROM {d}`,
  `SELECT id, concat(j, 'x') AS v FROM {d}`,
  `SELECT id, j::text || 'x' AS v FROM {d}`,
  `SELECT id FROM {d} WHERE j @> '{"a": 1}'`,
  `SELECT id, j FROM {d} ORDER BY id`,
];

describe("names every JavaScript object has, as values, JSON members and column names", { skip: !pgAvailable && "no Postgres" }, () => {
  let admin: Admin;
  let server: TargetServer;
  const tag = uniqueTag();
  const tables = { t: `pn_t_${tag}`, m: `pn_m_${tag}`, u: `pn_u_${tag}`, c: `pn_c_${tag}`, d: `pn_d_${tag}` };
  const fill = (text: string) => text.replaceAll("{t}", `"${tables.t}"`).replaceAll("{m}", `"${tables.m}"`).replaceAll("{u}", `"${tables.u}"`).replaceAll("{c}", `"${tables.c}"`).replaceAll("{d}", `"${tables.d}"`);
  const bare = (text: string) => text.replaceAll("{t}", "t").replaceAll("{m}", "m").replaceAll("{u}", "u").replaceAll("{c}", "c").replaceAll("{d}", "d");

  const findings = new Map<string, string[]>();
  const compared = new Map<string, number>();
  const throwers = new Map<string, string[]>();
  const clientFindings: string[] = [];
  let clientRows = 0;
  let prototypeBefore: string[] = [];
  let prototypeAfter: string[] = [];
  let plainAnswer = "";
  let health = "";

  const note = (map: Map<string, string[]>, label: string, finding: string) => {
    const list = map.get(label) ?? [];
    list.push(finding);
    map.set(label, list);
  };

  const mirrorOf = (check: Check) =>
    new ShapeMirror(
      () => server.port,
      Object.fromEntries(Object.entries(check.params).map(([k, v]) => [k, k === "table" ? fill(v).replaceAll('"', "") : fill(v)])),
      check.route
    );

  /** What the client holds against what Postgres returns now; undefined when they agree. */
  async function difference(check: Check, mirror: ShapeMirror): Promise<string | undefined> {
    await mirror.catchUp();
    if (mirror.refused) return `refused: ${brief(mirror.refused, 160)}`;
    const want = (await rowsOf(admin, fill(`SELECT ${check.cols.map((_, i) => `q.c${i}::text AS c${i}`).join(", ")} FROM (${check.truth}) AS q(${check.cols.map((_, i) => `c${i}`).join(", ")})`)))
      .map((row) => check.cols.map(([name, kind], i) => `${name}=${fromPostgres(row[`c${i}`], kind)}`).join(", "))
      .sort();
    const got = [...mirror.rows.values()]
      .map((row) => check.cols.map(([name, kind]) => `${name}=${served(Object.hasOwn(row, name) ? Object.getOwnPropertyDescriptor(row, name)?.value : MISSING, kind, check.route)}`).join(", "))
      .sort();
    if (JSON.stringify(want) === JSON.stringify(got)) return undefined;
    const onlyPostgres = want.filter((line) => !got.includes(line));
    const onlyServer = got.filter((line) => !want.includes(line));
    return `Postgres has ${want.length} rows, the client ${got.length}. Only in Postgres: ${brief(onlyPostgres.slice(0, 2).join(" | ") || "none", 260)}. Only in the client: ${brief(onlyServer.slice(0, 2).join(" | ") || "none", 260)}`;
  }

  async function compareAll(mirrors: Map<string, ShapeMirror>, when: string): Promise<void> {
    const deadline = Date.now() + PATIENCE_MS;
    for (const check of CHECKS) {
      const mirror = mirrors.get(check.label)!;
      let diff = await difference(check, mirror);
      // A change may still be on its way. A check that was wrong before is not waited for again.
      while (diff && !diff.startsWith("refused") && !findings.has(check.label) && Date.now() < deadline) {
        await sleep(250);
        diff = await difference(check, mirror);
      }
      compared.set(check.label, (compared.get(check.label) ?? 0) + 1);
      if (diff) note(findings, check.label, `${when}: ${diff}`);
    }
  }

  async function askThrowers(when: string): Promise<void> {
    for (const sql of THROWERS) {
      const res = await request(server.port, `/v1/query?${qs({ sql: fill(sql), offset: "-1" })}`, { timeoutMs: 15_000 });
      if (res.status >= 500 || res.status === 0) note(throwers, sql, `${when}: ${res.status} ${brief(res.body, 120)}`);
    }
  }

  before(async () => {
    if (!pgAvailable) return;
    admin = await openAdmin();
    const { t, m, u, c, d } = tables;
    await admin.query(`CREATE TABLE "${t}" (id text PRIMARY KEY, grp text NOT NULL, n int NOT NULL)`);
    await admin.query(`CREATE TABLE "${m}" (id text PRIMARY KEY, n int NOT NULL, j jsonb)`);
    await admin.query(`CREATE TABLE "${u}" (k text PRIMARY KEY)`);
    await admin.query(`CREATE TABLE "${c}" (id int PRIMARY KEY, "__proto__" text, "constructor" int, "toString" text, "valueOf" jsonb, "hasOwnProperty" boolean)`);
    await admin.query(`CREATE TABLE "${d}" (id int PRIMARY KEY, j jsonb)`);
    for (const [i, name] of NAMES.entries()) {
      // Written as text: an object literal here would have the very problem this file is about.
      const doc = `{${JSON.stringify(name)}: ${i}, "nested": {${JSON.stringify(name)}: "deep"}, "list": [${JSON.stringify(name)}]}`;
      await admin.query(`INSERT INTO "${t}" VALUES ('${name}', '${NAMES[(i + 1) % NAMES.length]}', ${i})`);
      await admin.query(`INSERT INTO "${m}" VALUES ('${name}', ${i}, '${doc}')`);
      if (i % 2 === 0) await admin.query(`INSERT INTO "${u}" VALUES ('${name}')`);
    }
    await admin.query(
      `INSERT INTO "${c}" VALUES (1, 'p1', 7, 's1', '{"__proto__": {"polluted": true}}', true), (2, 'p2', 8, NULL, '{"valueOf": 1}', false), (3, NULL, 9, 's3', NULL, NULL), (4, 'p1', NULL, 't4', '[1]', true)`
    );
    await admin.query(`INSERT INTO "${d}" VALUES (1, '{"a": 1}'), (2, '{"a": 2, "c": [1]}')`);

    prototypeBefore = Object.getOwnPropertyNames(Object.prototype).sort();
    server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" } });
    const base = `http://127.0.0.1:${server.port}`;

    const followers = new Map(CHECKS.map((check) => [check.label, mirrorOf(check)]));
    await compareAll(followers, "at first sync");
    await askThrowers("before any document has such a member");

    // The packaged client follows the same writes.
    const stream = new ShapeStream({ url: `${base}/v1/shape`, params: { table: m } });
    const rows = new Shape(stream);
    rows.subscribe(() => {});
    const columnStream = new ShapeStream({ url: `${base}/v1/shape`, params: { table: c } });
    const columnRows = new Shape(columnStream);
    columnRows.subscribe(() => {});
    const live = new LiveQuery({ url: `${base}/v1/query`, sql: `SELECT id, j, jsonb_build_object(id, j) AS v FROM "${m}"` });
    live.subscribe(() => {});

    // First round: rows change, leave and arrive; the exclusion list loses and gains names.
    await admin.query(`UPDATE "${t}" SET n = n + 100 WHERE n % 3 = 0`);
    await admin.query(`UPDATE "${t}" SET grp = '__proto__' WHERE id = 'then'`);
    await admin.query(`DELETE FROM "${t}" WHERE id = 'length'`);
    await admin.query(`INSERT INTO "${t}" VALUES ('__lookupGetter__', 'constructor', 50)`);
    await admin.query(`UPDATE "${m}" SET n = n + 100, j = j || '{"toString": "x", "valueOf": null}' WHERE n % 3 = 0`);
    await admin.query(`UPDATE "${m}" SET j = j || '{"__proto__": {"polluted": true}, "constructor": {"prototype": {"polluted": true}}}' WHERE id IN ('then', 'valueOf')`);
    await admin.query(`DELETE FROM "${m}" WHERE id = 'length'`);
    await admin.query(`INSERT INTO "${m}" VALUES ('__lookupGetter__', 50, '{"__proto__": null, "then": 1}')`);
    await admin.query(`DELETE FROM "${u}" WHERE k IN ('__proto__', 'prototype')`);
    await admin.query(`INSERT INTO "${u}" VALUES ('constructor'), ('toString')`);
    await admin.query(`UPDATE "${c}" SET "__proto__" = 'changed' WHERE id = 2`);
    await admin.query(`UPDATE "${c}" SET "constructor" = 99, "toString" = NULL WHERE id = 3`);
    await admin.query(`INSERT INTO "${c}" VALUES (5, 'p5', 5, 's5', '{"constructor": {"prototype": {"polluted": true}}}', false)`);
    await admin.query(`INSERT INTO "${d}" VALUES (3, '{"toString": 1}'), (4, '{"valueOf": "x", "toString": null, "a": 1}')`);
    await compareAll(followers, "after the first round of writes");
    await askThrowers("after a document got a member named toString");

    // Second round: the names go back on the list, the column turns NULL and back.
    await admin.query(`INSERT INTO "${u}" VALUES ('__proto__'), ('prototype'), ('__lookupGetter__'), ('then')`);
    await admin.query(`UPDATE "${c}" SET "__proto__" = NULL WHERE id = 1`);
    await admin.query(`UPDATE "${c}" SET "__proto__" = 'back', "hasOwnProperty" = true WHERE id = 3`);
    await admin.query(`UPDATE "${t}" SET n = n + 1000 WHERE id IN ('__proto__', 'constructor', 'plain')`);
    await admin.query(`UPDATE "${m}" SET n = n + 1000 WHERE id IN ('__proto__', 'constructor', 'plain')`);
    await admin.query(`DELETE FROM "${m}" WHERE id = 'valueOf'`);
    await compareAll(followers, "after the second round of writes");

    await compareAll(new Map(CHECKS.map((check) => [check.label, mirrorOf(check)])), "for a client that opens afterwards");

    // Nothing the packaged client hands out may carry a prototype that came from the data.
    await sleep(1_500);
    const walk = (value: unknown, path: string, depth = 0): void => {
      if (value === null || typeof value !== "object" || depth > 6) return;
      const proto = Object.getPrototypeOf(value);
      if (proto !== Object.prototype && proto !== Array.prototype && proto !== null) clientFindings.push(`${path} has a prototype that is neither Object.prototype nor Array.prototype`);
      if ((value as { polluted?: unknown }).polluted !== undefined && !Object.hasOwn(value, "polluted")) clientFindings.push(`${path} inherits "polluted"`);
      for (const key of Object.keys(value)) walk(Object.getOwnPropertyDescriptor(value, key)?.value, `${path}.${key}`, depth + 1);
    };
    for (const [name, held] of [["Shape", rows.currentRows], ["Shape on the table with such columns", columnRows.currentRows], ["LiveQuery", live.rows]] as const) {
      clientRows += held.length;
      for (const [i, row] of held.entries()) walk(row, `${name} row ${i}`);
    }
    if (({} as { polluted?: unknown }).polluted !== undefined) clientFindings.push(`every object in this process now has "polluted"`);
    prototypeAfter = Object.getOwnPropertyNames(Object.prototype).sort();
    columnStream.stop();
    stream.stop();
    live.close();

    // The server's answers about another table are what they were.
    const plain = await request(server.port, `/v1/query?${qs({ sql: `SELECT id FROM "${t}" WHERE id = 'plain'`, offset: "-1" })}`);
    plainAnswer = `${plain.status} ${canon((JSON.parse(plain.body) as Array<{ value?: unknown }>).filter((m) => m.value).map((m) => m.value))}`;
    health = (await request(server.port, "/v1/health")).body;
  });

  after(async () => {
    await server?.stop();
    await server?.dropReplicationObjects(admin).catch(() => {});
    await admin?.query(`DROP TABLE IF EXISTS "${tables.t}", "${tables.m}", "${tables.u}", "${tables.c}", "${tables.d}"`).catch(() => {});
    await admin?.close();
  });

  for (const check of CHECKS) {
    it(bare(check.label), check.gap ? knownGap(check.gap) : {}, (ctx) => {
      ctx.diagnostic(`${compared.get(check.label) ?? 0} comparisons with Postgres`);
      assert.deepEqual((findings.get(check.label) ?? []).slice(0, 4), []);
      assert.equal(compared.get(check.label), 4, "the comparisons did not run");
    });
  }

  for (const sql of THROWERS) {
    const affected = /\|\| '\{|j - '|concat\(j/.test(sql);
    it(`a live query is not a server error because of a document's member names: ${bare(sql)}`, affected ? knownGap(THROW_GAP) : {}, () => {
      assert.deepEqual(throwers.get(sql) ?? [], []);
    });
  }

  it("the packaged client hands out plain values and leaves Object.prototype alone", (ctx) => {
    ctx.diagnostic(`${clientRows} rows held by three clients`);
    assert.ok(clientRows >= 20, "the clients held no rows");
    assert.deepEqual(clientFindings.slice(0, 5), []);
    assert.deepEqual(prototypeAfter, prototypeBefore);
  });

  it("the server is healthy and answers about another row as before", () => {
    assert.equal(plainAnswer, `200 [{"id":"plain"}]`);
    assert.match(health, /"status":"active"/);
    assert.equal(server.alive(), true);
  });
});

const POLICY_GAP = `a table that the policies do not name is served in full when its name is one every object has (${ISSUE})`;
const TABLE_NAMES = ["constructor", "toString", "valueOf", "hasOwnProperty", "__proto__", "isPrototypeOf"];

describe("tables with such names are refused by access rules that do not name them", { skip: !pgAvailable && "no Postgres" }, () => {
  let admin: Admin;
  let hooked: TargetServer;
  let declared: TargetServer;
  let dir: string;
  const tag = uniqueTag();
  const allowed = `pn_ok_${tag}`;
  const unlisted = `pn_no_${tag}`;
  const SECRET = `secret-${tag}`;
  const entry = pathToFileURL(path.join(REPO_ROOT, "src/index.ts")).href;

  const ask = (server: TargetServer, target: string) => request(server.port, target, { timeoutMs: 15_000 });
  const leaks = (body: string) => body.includes(SECRET);

  before(async () => {
    if (!pgAvailable) return;
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${allowed}" (id int PRIMARY KEY, org int NOT NULL, name text NOT NULL, hidden text)`);
    await admin.query(`INSERT INTO "${allowed}" VALUES (1, 1, 'mine', '${SECRET}'), (2, 2, 'theirs', '${SECRET}')`);
    await admin.query(`CREATE TABLE "${unlisted}" (id int PRIMARY KEY, body text)`);
    await admin.query(`INSERT INTO "${unlisted}" VALUES (1, '${SECRET}')`);
    for (const name of TABLE_NAMES) {
      await admin.query(`DROP TABLE IF EXISTS public."${name}"`);
      await admin.query(`CREATE TABLE public."${name}" (id int PRIMARY KEY, body text)`);
      await admin.query(`INSERT INTO public."${name}" VALUES (1, '${SECRET}')`);
    }
    dir = fs.mkdtempSync(path.join(os.tmpdir(), "electric-sec-names-"));
    // The rules as a hook that returns one policy per permitted table.
    const hookFile = path.join(dir, `hook.${tag}.ts`);
    fs.writeFileSync(
      hookFile,
      `import { defineAuth } from ${JSON.stringify(entry)};
export default defineAuth({
  query: () => ({ tablePolicies: { ${JSON.stringify(allowed)}: { columns: ["id", "org", "name"], where: { sql: "org = $1", params: [1] } } } }),
});
`
    );
    // The same rules in the declared form.
    const tablesFile = path.join(dir, `tables.${tag}.ts`);
    fs.writeFileSync(
      tablesFile,
      `import { defineAuth } from ${JSON.stringify(entry)};
export default defineAuth({
  authenticate: () => ({ org: 1 }),
  tables: { ${JSON.stringify(allowed)}: { where: (user) => ({ org: user.org }), columns: ["id", "org", "name"] } },
});
`
    );
    hooked = await TargetServer.start({ env: { ELECTRIC_AUTH: hookFile } });
    declared = await TargetServer.start({ env: { ELECTRIC_AUTH: tablesFile } });
  });

  after(async () => {
    await hooked?.stop();
    await declared?.stop();
    await hooked?.dropReplicationObjects(admin).catch(() => {});
    await declared?.dropReplicationObjects(admin).catch(() => {});
    for (const name of TABLE_NAMES) await admin?.query(`DROP TABLE IF EXISTS public."${name}"`).catch(() => {});
    await admin?.query(`DROP TABLE IF EXISTS "${allowed}", "${unlisted}"`).catch(() => {});
    await admin?.close();
    if (dir) fs.rmSync(dir, { recursive: true, force: true });
  });

  for (const [form, server] of [["a hook that returns policies", () => hooked], ["declared tables", () => declared]] as const) {
    it(`${form}: the permitted table is answered with the permitted rows and columns`, async () => {
      const res = await ask(server(), `/v1/query?${qs({ sql: `SELECT id, name FROM "${allowed}"`, offset: "-1" })}`);
      assert.equal(res.status, 200, brief(res.body));
      const rows = (JSON.parse(res.body) as Array<{ value?: { id: unknown } }>).filter((m) => m.value).map((m) => String(m.value!.id));
      assert.deepEqual(rows, ["1"]);
      const hidden = await ask(server(), `/v1/query?${qs({ sql: `SELECT id, hidden FROM "${allowed}"`, offset: "-1" })}`);
      assert.ok(!leaks(hidden.body), `a column outside the policy was served: ${hidden.status} ${brief(hidden.body)}`);
    });

    it(`${form}: a table that is not named is refused`, async () => {
      const res = await ask(server(), `/v1/query?${qs({ sql: `SELECT id, body FROM "${unlisted}"`, offset: "-1" })}`);
      assert.ok(res.status >= 400 && res.status < 500, `${res.status} ${brief(res.body)}`);
      assert.ok(!leaks(res.body));
    });

    for (const name of TABLE_NAMES) {
      const gap = form === "a hook that returns policies" ? knownGap(POLICY_GAP) : {};
      it(`${form}: a live query on the table "${name}" is refused`, gap, async () => {
        const plain = await ask(server(), `/v1/query?${qs({ sql: `SELECT id, body FROM "${name}"`, offset: "-1" })}`);
        const joined = await ask(server(), `/v1/query?${qs({ sql: `SELECT a.id, s.body FROM "${allowed}" a JOIN "${name}" s ON s.id = a.id`, offset: "-1" })}`);
        const inFilter = await ask(server(), `/v1/query?${qs({ sql: `SELECT id, name FROM "${allowed}" WHERE EXISTS (SELECT 1 FROM "${name}" s WHERE s.body LIKE 'secret-%')`, offset: "-1" })}`);
        const found: string[] = [];
        if (leaks(plain.body)) found.push(`the table itself: ${plain.status} ${brief(plain.body, 120)}`);
        if (leaks(joined.body)) found.push(`in a join: ${joined.status} ${brief(joined.body, 120)}`);
        for (const [what, res] of [["the table itself", plain], ["in a join", joined], ["in a filter", inFilter]] as const) {
          if (res.status < 400 || res.status >= 500) found.push(`${what}: status ${res.status} where a refusal was due`);
        }
        assert.deepEqual(found, []);
      });
    }
  }

  for (const name of TABLE_NAMES) {
    it(`declared tables: a shape on the table "${name}" is refused`, async () => {
      const res = await ask(declared, `/v1/shape?${qs({ table: name, offset: "-1" })}`);
      assert.ok(!leaks(res.body), `${res.status} ${brief(res.body, 120)}`);
      assert.ok(res.status >= 400 && res.status < 500, `status ${res.status}`);
    });
  }
});
