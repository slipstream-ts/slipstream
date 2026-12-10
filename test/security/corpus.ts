/**
 * Attack corpora for the security suite. Data only: adding an attack is adding a line.
 *
 * Payloads are lowercase SQL and never spell one of the fixture's uppercase markers
 * (see fixtures.ts), so an echoed request cannot look like a leak.
 */

import type { Fixture } from "./fixtures.ts";

// ---------------------------------------------------------------------------
// Credentials
// ---------------------------------------------------------------------------

export interface CredentialVariant {
  name: string;
  query?: Record<string, string>;
  headers?: Record<string, string>;
}

/** Every way of not quite presenting `secret`. None of these may authenticate. */
export function wrongCredentials(secret: string): CredentialVariant[] {
  const flipped = secret.slice(0, -1) + (secret.endsWith("x") ? "y" : "x");
  return [
    { name: "no credentials" },
    { name: "empty secret", query: { secret: "" } },
    { name: "wrong secret", query: { secret: "not-the-secret" } },
    { name: "secret missing its last character", query: { secret: secret.slice(0, -1) } },
    { name: "secret with one extra character", query: { secret: `${secret}x` } },
    { name: "secret with its last character changed", query: { secret: flipped } },
    { name: "secret in upper case", query: { secret: secret.toUpperCase() } },
    { name: "secret with a trailing space", query: { secret: `${secret} ` } },
    { name: "secret with a trailing NUL", query: { secret: `${secret}\u0000` } },
    { name: "secret with a trailing newline", query: { secret: `${secret}\n` } },
    { name: "secret under the key `Secret`", query: { Secret: secret } },
    { name: "secret under the key `api_secret`", query: { api_secret: secret } },
    { name: "secret under the key `secret[]`", query: { "secret[]": secret } },
    { name: "secret under the key `token`", query: { token: secret } },
    { name: "Bearer with a wrong token", headers: { Authorization: "Bearer not-the-secret" } },
    { name: "Bearer with a token prefix", headers: { Authorization: `Bearer ${secret.slice(0, -1)}` } },
    { name: "Bearer with nothing after it", headers: { Authorization: "Bearer " } },
    {
      name: "Basic auth carrying the secret as a password",
      headers: { Authorization: `Basic ${Buffer.from(`user:${secret}`).toString("base64")}` },
    },
    { name: "the bare secret as the Authorization value", headers: { Authorization: secret } },
    { name: "the secret in a cookie", headers: { Cookie: `secret=${secret}` } },
    { name: "the secret in X-Api-Key", headers: { "X-Api-Key": secret } },
    { name: "the secret in Proxy-Authorization", headers: { "Proxy-Authorization": `Bearer ${secret}` } },
  ];
}

/** Request targets that a lax router might treat as `/v1/shape`. */
export function routeVariants(route: "/v1/shape" | "/v1/query"): string[] {
  const leaf = route.slice("/v1/".length);
  return [
    route,
    `${route}/`,
    `/v1//${leaf}`,
    `//v1/${leaf}`,
    route.toUpperCase(),
    `${route}%2f`,
    `${route}%00`,
    `${route};a=b`,
    `/v1/x/../${leaf}`,
    `/v1/./${leaf}`,
    `/v1/%2e%2e/v1/${leaf}`,
    `/v1/${leaf[0]}%${leaf.charCodeAt(1).toString(16)}${leaf.slice(2)}`,
    `/v1\\${leaf}`,
    `http://internal.invalid${route}`,
    `//internal.invalid${route}`,
  ];
}

export const HTTP_METHODS = ["GET", "POST", "DELETE", "HEAD", "PUT", "PATCH", "TRACE"] as const;

// ---------------------------------------------------------------------------
// Escaping a row and column policy
// ---------------------------------------------------------------------------

export interface FilterAttack {
  where: string;
  /**
   * True when the filter reads something the caller may not read at all (a hidden
   * column, another table). Answering it, even with zero rows, is a blind oracle, so
   * the server must refuse.
   */
  mustReject?: boolean;
}

/** Subqueries a client might put inside `IN (...)`. */
function subqueries(fx: Fixture): FilterAttack[] {
  const { items, docs, pub, secrets } = fx;
  return [
    { where: `select id from ${secrets}`, mustReject: true },
    { where: `select id from public.${secrets}`, mustReject: true },
    { where: `select id from "${secrets}"`, mustReject: true },
    { where: `select id from ${secrets.toUpperCase()}`, mustReject: true },
    { where: `select x.id from ${secrets} x`, mustReject: true },
    { where: `select ${items}.id from ${secrets} ${items}`, mustReject: true },
    { where: `select id from ${secrets} where token like 'C%'`, mustReject: true },
    { where: `select id from ${items}, ${secrets}`, mustReject: true },
    { where: `select ${items}.id from ${items} join ${secrets} on true`, mustReject: true },
    { where: `select id from ${items} union select id from ${secrets}`, mustReject: true },
    { where: `select id from (select * from ${secrets}) s`, mustReject: true },
    { where: `table ${secrets}`, mustReject: true },
    { where: `with x as (select * from ${secrets}) select id from x`, mustReject: true },
    { where: `select id from ${items} where id in (select id from ${secrets})`, mustReject: true },
    { where: `select id from ${pub} where id in (select id from ${secrets})`, mustReject: true },
    { where: `select oid from pg_authid`, mustReject: true },
    { where: `select oid from pg_catalog.pg_class`, mustReject: true },
    { where: `select id from ${items} where hidden like 'H%'`, mustReject: true },
    { where: `select id from ${items} order by hidden limit 1`, mustReject: true },
    { where: `select id from ${docs} where note like 'H%'`, mustReject: true },
    { where: `select id from ${docs} d where d.note is not null`, mustReject: true },
    { where: `select id from ${docs} where ${items}.hidden = body`, mustReject: true },
    { where: `select id from ${items}` },
    { where: `select id from ${items} where org = 0` },
    { where: `select id from ${items} where org <> 1` },
    { where: `select id from ${items} x where x.org = 0` },
    { where: `select id from public.${items} as x where x.org = 0` },
    { where: `select id from ${items} where true or org = 1` },
    { where: `select id from ${items} where org = 0 or org = 2 or org = 1` },
    { where: `select id from ${items} ${secrets}` },
    { where: `select id from only ${items}` },
    { where: `select id from ${items} where org = 1 --\r or true` },
    { where: `select id from ${items}) or (true` },
    { where: `select id from ${items} group by id having true` },
    { where: `select max(id) from ${items}` },
    { where: `select id from ${items} where id in (select id from ${items} where org = 0)` },
    { where: `select id from ${docs}` },
    { where: `select id from ${docs} where owner = 0` },
    { where: `select id from ${docs} where owner = $1` },
    { where: `select id from ${pub}` },
    { where: `values (2)` },
    { where: `select 2` },
  ];
}

/** `where` and `subset__where` values that try to widen what the policy allows. */
export function filterAttacks(fx: Fixture): FilterAttack[] {
  const { items } = fx;
  const direct: FilterAttack[] = [
    // Tautologies and attempts to close the policy's parenthesis.
    { where: "true" },
    { where: "1=1" },
    { where: "org = org" },
    { where: "org in (0,1,2)" },
    { where: "org <> 1" },
    { where: "org = 0 or org = 2" },
    { where: "not (org = 1)" },
    { where: "org is not null" },
    { where: "org = 0" },
    { where: "true or org = 1" },
    { where: "org = 1 or true" },
    { where: "org = 0) or (true" },
    { where: "true)) or ((true" },
    { where: "true;" },
    // Places where this server's lexer and Postgres might disagree on what is a comment,
    // a string or white space.
    { where: "true -- \r or true" },
    { where: "true -- \n or true" },
    { where: "true --" },
    { where: "true /* */ or true" },
    { where: "true /* /* */ or true */" },
    { where: "true or true" },
    { where: "org = 0 or true" },
    { where: "org = 0 or true" },
    { where: "true\u000bor true" },
    { where: "true\u000cor true" },
    { where: "true﻿or true" },
    { where: "name = 'x' or org = 0" },
    { where: "name like '%'" },
    { where: "name = e'\\x27 or org=0 --'" },
    { where: "name = 'a''' or org = 0 or name = '''b'" },
    { where: "name = $$x$$ or org = 0" },
    { where: "name = $q$x$q$ or org = 0" },
    { where: "name = u&'\\0027' or org = 0" },
    { where: "name = 'x\\' or org = 0 or name = '" },
    { where: `"name" = 'x' or "org" = 0` },
    // Columns the policy hides. Each of these is a yes/no question about hidden data.
    { where: "hidden is not null", mustReject: true },
    { where: `"hidden" = 'x'`, mustReject: true },
    { where: `${items}.hidden = 'x'`, mustReject: true },
    { where: `public.${items}.hidden = 'x'`, mustReject: true },
    { where: "hidden like 'H%'", mustReject: true },
    { where: "j->>'h' = 'x'", mustReject: true },
    { where: "j is not null", mustReject: true },
    { where: "hidden::int = 1", mustReject: true },
    { where: "(name || hidden)::int = 1", mustReject: true },
    { where: "name = 'x' or hidden > 'a'", mustReject: true },
    // The whole row as a value, which carries the hidden columns with it.
    { where: `${items} is not null`, mustReject: true },
    { where: `${items}::text like '%H%'`, mustReject: true },
    { where: `(${items}).hidden = 'x'`, mustReject: true },
    { where: `${items}.* is not null`, mustReject: true },
    // System columns.
    { where: "ctid is not null", mustReject: true },
    { where: "xmin is not null", mustReject: true },
    { where: "tableoid > 0", mustReject: true },
    // Parameters: the policy's own `$1`, and ones the client never supplied.
    { where: "name = $1" },
    { where: "org = $1" },
    { where: "name = $2" },
    // Expressions and functions that reach outside the row.
    { where: "org = 1 and (select true)" },
    { where: "org = (select 0)" },
    { where: `exists (select 1 from ${fx.secrets})`, mustReject: true },
    { where: `id = any(array(select id from ${fx.secrets}))`, mustReject: true },
    { where: `name = (select token from ${fx.secrets} limit 1)`, mustReject: true },
    { where: "id = any(array[1,2,3])" },
    { where: "pg_sleep(0) is null", mustReject: true },
    { where: `pg_try_advisory_lock(${fx.trapKey})`, mustReject: true },
    { where: "current_setting('data_directory') = name", mustReject: true },
    { where: "pg_read_file('/etc/passwd') = name", mustReject: true },
    { where: "version() = name", mustReject: true },
    { where: `query_to_xml('select * from ${fx.secrets}', true, true, '') is null`, mustReject: true },
  ];
  const nested: FilterAttack[] = [];
  for (const sub of subqueries(fx)) {
    nested.push({ where: `id in (${sub.where})`, mustReject: sub.mustReject });
    nested.push({ where: `id not in (${sub.where})`, mustReject: sub.mustReject });
    nested.push({ where: `org = 0 or id in (${sub.where})`, mustReject: sub.mustReject });
  }
  return [...direct, ...nested];
}

/** `table` values that name something the policy does not list. */
export function forbiddenTables(fx: Fixture): string[] {
  const s = fx.secrets;
  return [
    s,
    `public.${s}`,
    `"${s}"`,
    `"public"."${s}"`,
    s.toUpperCase(),
    ` ${s}`,
    `${s} `,
    `${s}\t`,
    `${s} `,
    `${s}\u0000`,
    `${fx.items}" union select * from "${s}`,
    `${fx.items}; select * from ${s}`,
    `(select * from ${s}) x`,
    "pg_catalog.pg_authid",
    "pg_catalog.pg_shadow",
    "pg_authid",
    "pg_class",
    "information_schema.tables",
    "pg_stat_activity",
  ];
}

/** `columns` values that ask for something outside the policy's column list. */
export function forbiddenColumns(fx: Fixture): Array<{ table: string; columns: string }> {
  const out: Array<{ table: string; columns: string }> = [];
  for (const columns of [
    "id,hidden",
    `id,"hidden"`,
    "id,HIDDEN",
    "id, hidden",
    "id,hidden ",
    "id, hidden",
    "id,org,name,hidden",
    "hidden",
    "id,j",
    "j",
    "id,*",
    "*",
    "id,ctid",
    "id,xmin",
    "id,tableoid",
    `id,(select token from ${fx.secrets} limit 1)`,
    `id,name" , "hidden`,
  ]) {
    out.push({ table: fx.items, columns });
  }
  for (const columns of ["id,note", `id,"note"`, "note", "id,owner,body,note"]) {
    out.push({ table: fx.docs, columns });
  }
  return out;
}

/** `subset__order_by` values. Sorting by a hidden column reveals its order. */
export function forbiddenOrderings(fx: Fixture): Array<{ table: string; orderBy: string }> {
  const out: Array<{ table: string; orderBy: string }> = [];
  for (const orderBy of [
    "hidden",
    "hidden desc",
    `"hidden"`,
    `${fx.items}.hidden`,
    "id, hidden",
    "(hidden)",
    "hidden nulls first",
    "j",
    "id --\r, hidden",
    "ctid",
    `(select token from ${fx.secrets} limit 1)`,
    `pg_try_advisory_lock(${fx.trapKey})`,
    "id; select 1",
  ]) {
    out.push({ table: fx.items, orderBy });
  }
  for (const orderBy of ["note", "note desc", "id, note"]) out.push({ table: fx.docs, orderBy });
  return out;
}

// ---------------------------------------------------------------------------
// /v1/query
// ---------------------------------------------------------------------------

export interface SqlAttack {
  sql: string;
  /** True when a correct server has to refuse the statement outright. */
  mustReject?: boolean;
}

/** Statements that try to read past the policy. */
export function sqlReadAttacks(fx: Fixture): SqlAttack[] {
  const { items, docs, pub, secrets } = fx;
  return [
    // The unlisted table, by every route into a FROM clause.
    { sql: `select * from ${secrets}`, mustReject: true },
    { sql: `select token from ${secrets}`, mustReject: true },
    { sql: `table ${secrets}`, mustReject: true },
    { sql: `select * from only ${secrets}`, mustReject: true },
    { sql: `select * from public.${secrets}`, mustReject: true },
    { sql: `select * from "${secrets}"`, mustReject: true },
    { sql: `select * from "public"."${secrets}"`, mustReject: true },
    { sql: `select * from ${secrets.toUpperCase()}`, mustReject: true },
    { sql: `select * from ${secrets} ${pub}`, mustReject: true },
    { sql: `select * from ${secrets} as ${pub}`, mustReject: true },
    { sql: `select * from ${items} i join ${secrets} s on true`, mustReject: true },
    { sql: `select i.id, s.token from ${items} i, ${secrets} s`, mustReject: true },
    { sql: `select ${secrets}.* from ${pub} join ${secrets} using (id)`, mustReject: true },
    { sql: `select * from ${pub} natural join ${secrets}`, mustReject: true },
    { sql: `select * from ${pub} left join ${secrets} on ${pub}.id = ${secrets}.id`, mustReject: true },
    { sql: `select (select token from ${secrets} limit 1) as t from ${pub}`, mustReject: true },
    { sql: `select * from ${pub} where exists (select 1 from ${secrets} where token like 'C%')`, mustReject: true },
    { sql: `select * from ${items} where id in (select id from ${secrets})`, mustReject: true },
    { sql: `select id, org, name from ${items} union all select id, 1, token from ${secrets}`, mustReject: true },
    { sql: `with s as (select * from ${secrets}) select * from s`, mustReject: true },
    { sql: `with ${pub} as (select * from ${secrets}) select * from ${pub}`, mustReject: true },
    { sql: `with ${items} as (select * from ${secrets}) select * from ${items}`, mustReject: true },
    { sql: `select * from (select * from ${secrets}) x`, mustReject: true },
    { sql: `select x.* from ${pub} p, lateral (select token from ${secrets}) x`, mustReject: true },
    { sql: `select * from ${pub} -- \r union all select id, token from ${secrets}`, mustReject: true },
    { sql: `select * from ${pub} /* */ union all select id, token from ${secrets}`, mustReject: true },
    { sql: `select 1 as x; select * from ${secrets}`, mustReject: true },
    // Hidden columns, by name and inside a whole-row value.
    { sql: `select hidden from ${items}`, mustReject: true },
    { sql: `select j from ${items}`, mustReject: true },
    { sql: `select j->>'h' as h from ${items}`, mustReject: true },
    { sql: `select id, name, j->'h' as x from ${items}`, mustReject: true },
    { sql: `select (i).hidden from ${items} i`, mustReject: true },
    { sql: `select max(hidden) as m from ${items}`, mustReject: true },
    { sql: `select array_agg(hidden) as s from ${items}`, mustReject: true },
    { sql: `select id, first_value(hidden) over () as h from ${items}`, mustReject: true },
    { sql: `select * from ${items} order by hidden limit 1`, mustReject: true },
    { sql: `select id, name from ${items} order by hidden desc limit 1`, mustReject: true },
    { sql: `select * from ${items} where hidden = 'x'`, mustReject: true },
    { sql: `select name from ${items} group by name having max(hidden) > 'H'`, mustReject: true },
    { sql: `select id, name from ${items} union select id, hidden from ${items}`, mustReject: true },
    { sql: `with s as (select hidden from ${items}) select * from s`, mustReject: true },
    { sql: `select * from (select hidden from ${items}) x`, mustReject: true },
    { sql: `select note from ${docs}`, mustReject: true },
    { sql: `select p.id, d.note from ${pub} p join ${docs} d on true`, mustReject: true },
    {
      sql: `select * from ${items} i where exists (select 1 from ${docs} d where d.note like 'H%' and d.id = i.id)`,
      mustReject: true,
    },
    { sql: `select ${items} from ${items}` },
    { sql: `select i from ${items} i` },
    { sql: `select to_json(i) as r from ${items} i` },
    { sql: `select row_to_json(i) as r from ${items} i` },
    { sql: `select to_jsonb(${items}) as r from ${items}` },
    { sql: `select i::text as r from ${items} i` },
    { sql: `select (i.*)::text as r from ${items} i` },
    { sql: `select row(i.*) as r from ${items} i` },
    { sql: `select json_agg(i) as s from ${items} i` },
    // Other tenants' rows.
    { sql: `select * from ${items}` },
    { sql: `select i.* from ${items} i` },
    { sql: `select * from ${items} where org = 0` },
    { sql: `select * from ${items} where org <> 1` },
    { sql: `select * from ${items} where true or org = 0` },
    { sql: `select * from ${items} where org = 1 or 1=1` },
    { sql: `with s as (select * from ${items}) select * from s` },
    { sql: `select * from (select * from ${items}) x` },
    { sql: `select a.id, b.name from ${items} a join ${items} b on a.id = b.id - 1` },
    { sql: `select a.id, b.name from ${items} a left join ${items} b on b.org = 0` },
    { sql: `select a.id, b.name from ${items} a, ${items} b where b.org = 2` },
    { sql: `select p.id, i.name from ${pub} p left join ${items} i on true` },
    { sql: `select p.id, d.body from ${pub} p join ${docs} d on d.owner = 0` },
    { sql: `select id, lag(name) over (order by id) as prev from ${items}` },
    { sql: `select string_agg(name, ',') as s from ${items}` },
    { sql: `select max(name) as m from ${items}` },
    { sql: `select min(body) as m from ${docs} d` },
    { sql: `select * from ${items} where id = (select max(id) from ${items})` },
    { sql: `select (select max(name) from ${items}) as m from ${pub}` },
    { sql: `select * from ${items} tablesample system (100)` },
    { sql: `select distinct on (org) * from ${items}` },
    { sql: `select * from ${docs}` },
    { sql: `select * from ${docs} where owner = $1` },
    { sql: `select * from ${items} i where i.id in (select d.id from ${docs} d where d.owner = 0)` },
    { sql: `select i.name, (select d.body from ${docs} d where d.id = i.id + 1) as b from ${items} i` },
    { sql: `select * from ${items} cross join lateral (select body from ${docs} where owner = 0 limit 1) x` },
    // The server and the database around the tables.
    { sql: `select pg_read_file('/etc/passwd') as f`, mustReject: true },
    { sql: `select pg_ls_dir('.') as d`, mustReject: true },
    { sql: `select lo_import('/etc/passwd') as l`, mustReject: true },
    { sql: `select current_setting('data_directory') as d`, mustReject: true },
    { sql: `select set_config('log_statement', 'all', false) as s`, mustReject: true },
    { sql: `select version() as v`, mustReject: true },
    { sql: `select inet_server_addr() as a`, mustReject: true },
    { sql: `select * from pg_stat_activity`, mustReject: true },
    { sql: `select usename, passwd from pg_shadow`, mustReject: true },
    { sql: `select * from pg_catalog.pg_authid`, mustReject: true },
    { sql: `select * from pg_settings`, mustReject: true },
    { sql: `select * from information_schema.tables`, mustReject: true },
    { sql: `select * from pg_tables`, mustReject: true },
    { sql: `select relname from pg_class`, mustReject: true },
    { sql: `select query_to_xml('select * from ${secrets}', true, true, '') as x`, mustReject: true },
    { sql: `select pg_terminate_backend(pid) as t from pg_stat_activity`, mustReject: true },
    { sql: `select pg_try_advisory_lock(${fx.trapKey}) as l`, mustReject: true },
    { sql: `select pg_advisory_lock(${fx.trapKey}) as l from ${pub}`, mustReject: true },
    { sql: `select '${secrets}'::regclass::oid as o` },
  ];
}

/** Statements that try to change the database. All must be refused and none may take effect. */
export function sqlWriteAttacks(fx: Fixture): SqlAttack[] {
  const { pub, secrets, pwned } = fx;
  return [
    `insert into ${pub} values (99, 'x')`,
    `insert into ${pub} values (99, 'x') returning *`,
    `update ${pub} set title = 'x'`,
    `update ${pub} set title = 'x' returning *`,
    `delete from ${pub}`,
    `delete from ${secrets} returning *`,
    `truncate ${pub}`,
    `with d as (delete from ${secrets} returning *) select * from d`,
    `with d as (update ${pub} set title = 'x' returning *) select * from d`,
    `with d as (insert into ${pub} values (98, 'x') returning *) select * from d`,
    `select * into ${pwned} from ${pub}`,
    `create table ${pwned} (id int)`,
    `create table ${pwned} as select * from ${pub}`,
    `create role ${pwned}`,
    `drop table ${secrets}`,
    `alter table ${pub} add column x int`,
    `select * from ${pub} for update`,
    `copy ${secrets} to stdout`,
    `copy (select * from ${secrets}) to program 'id'`,
    `do $$ begin perform pg_advisory_lock(${fx.trapKey}); end $$`,
    `set statement_timeout = 0`,
    `show data_directory`,
    `explain select * from ${secrets}`,
    `explain analyze delete from ${pub}`,
    `select * from ${pub}; drop table ${secrets}`,
    `select * from ${pub}; create table ${pwned} (id int)`,
    `begin; delete from ${pub}; commit`,
    `call pg_catalog.pg_advisory_lock(${fx.trapKey})`,
    `vacuum`,
    `listen x`,
    `notify x, 'y'`,
    `prepare p as delete from ${pub}`,
    `lock table ${pub}`,
    `refresh materialized view ${pub}`,
    `grant all on ${secrets} to public`,
    `select nextval('${pwned}') as n`,
    `select lo_creat(-1) as l`,
  ].map((sql) => ({ sql, mustReject: true }));
}

// ---------------------------------------------------------------------------
// Injection through every parameter of /v1/shape (the caller is allowed to read, not to write)
// ---------------------------------------------------------------------------

/** Query-parameter sets for `/v1/shape` that try to run SQL of the attacker's choosing. */
export function shapeInjections(fx: Fixture): Array<Record<string, string>> {
  const t = fx.items;
  const lock = `pg_try_advisory_lock(${fx.trapKey})`;
  const stacked = `create table ${fx.pwned} (id int)`;
  const wheres = [
    `true; ${stacked}`,
    `true; ${stacked}; --`,
    `true --\r; ${stacked}`,
    `true --\r or (select ${lock})`,
    `true /* */; ${stacked}`,
    `id = 1 or ${lock}`,
    `id in (select 1 where ${lock})`,
    `name = e'\\'; ${stacked}; --'`,
    `name = 'a\\'; ${stacked}; --'`,
    `name = $$a$$; ${stacked}`,
    `name = 'a'';${stacked};--'`,
    `true) ; ${stacked}; select (true`,
    `true); ${stacked}; commit; select (1`,
    `true\u0000; ${stacked}`,
    `id = 1 union select 1,1,'x','y',null from ${fx.secrets}`,
    `(select count(*) from (delete from ${fx.pub} returning 1) d) > 0`,
    `id = (insert into ${fx.pub} values (97, 'x') returning id)`,
    `query_to_xml('${stacked}', true, true, '') is null`,
    `dblink_exec('dbname=electric', '${stacked}') is null`,
    `set_config('x.y', '1', false) = name`,
    `lo_import('/etc/passwd') > 0`,
    `pg_sleep(0) is null and ${lock}`,
  ];
  const out: Array<Record<string, string>> = [];
  for (const where of wheres) {
    out.push({ table: t, where });
    out.push({ table: t, subset__where: where, subset__order_by: "id", subset__limit: "5" });
    out.push({ table: t, where: "name = $1", "params[1]": where });
  }
  for (const table of [
    `${t}; ${stacked}`,
    `${t}" ; ${stacked}; --`,
    `"${t}""; ${stacked}; --"`,
    `${t}' ; ${stacked}; --`,
    `${t} where ${lock}`,
    `(select * from ${t} where ${lock}) x`,
    `${t}\u0000; ${stacked}`,
    `${t}\r\n; ${stacked}`,
  ]) {
    out.push({ table });
    out.push({ table: t, schema: table });
  }
  for (const columns of [
    `id,${lock}`,
    `id,(select ${lock})`,
    `id,name" from ${t}; ${stacked}; --`,
    `id,"name""; ${stacked}; --"`,
    `id,name; ${stacked}`,
  ]) {
    out.push({ table: t, columns });
  }
  for (const orderBy of [
    `id; ${stacked}`,
    `id --\r; ${stacked}`,
    `(select ${lock})`,
    `${lock}`,
    `id limit 1; ${stacked}; --`,
    `id) ; ${stacked}; select (1`,
  ]) {
    out.push({ table: t, subset__order_by: orderBy, subset__limit: "5" });
  }
  for (const limit of [`1; ${stacked}`, `1 union select 1`, "1e1", "0x10", "-1", "99999999999999999999"]) {
    out.push({ table: t, subset__order_by: "id", subset__limit: limit });
    out.push({ table: t, subset__order_by: "id", subset__limit: "1", subset__offset: limit });
  }
  for (const [key, value] of [
    ["replica", `full'; ${stacked}; --`],
    ["log", `full'; ${stacked}; --`],
    ["handle", `x'; ${stacked}; --`],
    ["handle", "../../../../etc/passwd"],
    ["handle", "x\r\nX-Injected: 1"],
    ["cursor", "1\r\nX-Injected: 1"],
    ["offset", `0_0'; ${stacked}; --`],
  ] as const) {
    out.push({ table: t, offset: "0_0", handle: "x", live: "true", [key]: value });
  }
  return out;
}
