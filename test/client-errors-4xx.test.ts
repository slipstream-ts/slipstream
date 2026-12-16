/**
 * Requests that are the client's fault must be answered with a 4xx, never a 5xx (issue #72).
 *
 * A 503 tells clients and CDNs to retry, so a bad request turned into a retry loop; a 500
 * makes 5xx alerting noisy and returned internal error text. Three sources:
 *
 * 1. Postgres answers some malformed input with SQLSTATE 08P01 (protocol violation), which
 *    was treated as "database unavailable": a NUL byte in `table` or `schema`, or a
 *    parameter the where clause never uses (a bind with more values than the statement has).
 * 2. `TRACE` (a method the Fetch `Request` constructor refuses) on `/v1/query` threw before
 *    authentication.
 * 3. Very deeply nested live SQL (a long `UNION ALL` chain, chained CTEs, a long `+` chain)
 *    overflowed the stack in the recursive walks over the parse tree.
 */

import assert from "node:assert/strict";
import http from "node:http";
import { after, before, describe, it } from "node:test";
import {
  defineAuth,
  PostgresWireClient,
  startElectricServer,
  type RelationInfo,
  type RunningElectricServer,
  type SnapshotProvider,
} from "../src/index.ts";
import { parseTableIdentifier, ShapeValidationError } from "../src/engine/key.ts";
import {
  ensurePgParserLoaded,
  LiveSqlValidationError,
  MAX_LIVE_SQL_NESTING_DEPTH,
  parseLiveSelectSync,
} from "../src/live/pg-ast.ts";
import { parseWhereClause } from "../src/where/parser.ts";
import { validateParamsUsed } from "../src/where/subset.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

// ---------------------------------------------------------------------------
// Statements, by how they nest.
// ---------------------------------------------------------------------------

const unionChain = (n: number): string =>
  Array.from({ length: n }, () => "select 1 as x").join(" union all ");
const cteChain = (n: number): string =>
  `with ${Array.from({ length: n }, (_, i) => `c${i} as (select ${i === 0 ? "1 as x" : `x from c${i - 1}`})`).join(", ")} select x from c${n - 1}`;
const sumChain = (n: number): string =>
  `select ${Array.from({ length: n }, () => "1").join(" + ")} as x`;
const nestedSubqueries = (n: number): string =>
  `select * from ${"(select * from ".repeat(n)}(select 1 as x) s${Array.from({ length: n }, (_, i) => `) s${i}`).join("")}`;

/** Each overflowed the stack before the limit existed. */
const TOO_DEEP: Array<[string, string]> = [
  ["5,000 UNION ALL branches", unionChain(5000)],
  ["2,000 chained CTEs", cteChain(2000)],
  ["a 3,000-term sum", sumChain(3000)],
  ["1,000 nested subqueries", nestedSubqueries(1000)],
];

/** Deep, but well inside the limit. */
const DEEP_BUT_ALLOWED: Array<[string, string]> = [
  ["400 UNION ALL branches", unionChain(400)],
  ["80 chained CTEs", cteChain(80)],
  ["a 200-term sum", sumChain(200)],
  ["80 nested subqueries", nestedSubqueries(80)],
  [
    "a recursive CTE",
    "with recursive t(n) as (select 1 union all select n + 1 from t where n < 5) select n from t",
  ],
];

function rawRequest(
  port: number,
  method: string,
  path: string,
  headers: Record<string, string> = {}
): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const req = http.request(
      { host: "127.0.0.1", port, method, path, headers },
      (res) => {
        let body = "";
        res.setEncoding("utf8");
        res.on("data", (c: string) => (body += c));
        res.on("end", () => resolve({ status: res.statusCode ?? 0, body }));
      }
    );
    req.on("error", reject);
    req.end();
  });
}

function postQuery(
  server: RunningElectricServer,
  sql: string,
  headers: Record<string, string> = {}
): Promise<Response> {
  return fetch(`${server.url}/v1/query?offset=-1`, {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify({ sql }),
  });
}

// ---------------------------------------------------------------------------
// Unit level
// ---------------------------------------------------------------------------

describe("client mistakes are rejected before they reach Postgres", () => {
  it("rejects a NUL byte in the table or schema name", () => {
    for (const [table, schema, field] of [
      ["items\0", undefined, "table"],
      ["public.items\0", undefined, "table"],
      ['"it\0ems"', undefined, "table"],
      ["items", "public\0", "schema"],
    ] as const) {
      assert.throws(
        () => parseTableIdentifier(table, schema),
        (err: unknown) => err instanceof ShapeValidationError && err.field === field,
        JSON.stringify([table, schema])
      );
    }
    assert.deepEqual(parseTableIdentifier("items"), { schema: "public", table: "items" });
  });

  it("rejects parameters the where clause does not use", () => {
    const check = (where: string, params: Record<string, unknown> | undefined) =>
      validateParamsUsed(parseWhereClause(where), params, "params");
    const unused = (n: number) => (err: unknown) =>
      err instanceof ShapeValidationError &&
      err.field === "params" &&
      err.reasons.some((r) => r.includes(`$${n} is not used`));

    // Every parameter used: fine, including inside a subquery and used twice.
    check("id = $1", { "1": 1 });
    check("id = $1 or id = $1", { "1": 1 });
    check("id = $1 and id in (select id from t where org = $2)", { "1": 1, "2": 2 });
    check("id = 1", undefined);
    check("id = 1", {});

    assert.throws(() => check("id = 1", { "1": 1 }), unused(1));
    assert.throws(() => check("id = $1", { "1": 1, "2": "zzz" }), unused(2));
    assert.throws(() => check("id = $1 or id = $3", { "1": 1, "2": 2, "3": 3 }), unused(2));
  });

  it("refuses live SQL nested deeper than the limit, and accepts deep SQL within it", async () => {
    await ensurePgParserLoaded();
    for (const [name, sql] of TOO_DEEP) {
      assert.throws(
        () => parseLiveSelectSync(sql),
        (err: unknown) =>
          err instanceof LiveSqlValidationError &&
          err.statusCode === 400 &&
          err.message.includes(String(MAX_LIVE_SQL_NESTING_DEPTH)),
        name
      );
    }
    for (const [name, sql] of DEEP_BUT_ALLOWED) {
      assert.doesNotThrow(() => parseLiveSelectSync(sql), name);
    }
  });

  it("resolves CTE references by scope when measuring nesting", async () => {
    await ensurePgParserLoaded();
    // A chain of CTEs read from inside a subquery and from inside another CTE's scope.
    assert.throws(
      () => parseLiveSelectSync(`select * from (${cteChain(300)}) s`),
      LiveSqlValidationError
    );
    assert.throws(
      () =>
        parseLiveSelectSync(
          `with ${Array.from({ length: 300 }, (_, i) => `c${i} as (select ${i === 0 ? "1 as x" : `x from c${i - 1}`})`).join(", ")} select * from (with d as (select 1 as y) select x from c299, d) s`
        ),
      LiveSqlValidationError
    );
    // Many independent scopes that each define and read their own `t`. Linking every `t`
    // to every definition made this quadratic (about 6 s for 10,000 scopes); resolving
    // each reference to its own scope keeps it linear. The statement-size limits (#70)
    // refuse 10,000 scopes before they are parsed, so compare 1,500 with 3,000 instead:
    // doubling the scopes should about double the time, not quadruple it.
    const wide = (n: number) =>
      `select 1 as s where ${Array.from({ length: n }, (_, i) => `exists (with t as (select ${i} as x) select x from t)`).join(" and ")}`;
    const fastest = (sql: string) => {
      let best = Infinity;
      for (let run = 0; run < 3; run++) {
        const started = performance.now();
        assert.doesNotThrow(() => parseLiveSelectSync(sql));
        best = Math.min(best, performance.now() - started);
      }
      return best;
    };
    const small = fastest(wide(1_500));
    const large = fastest(wide(3_000));
    assert.ok(
      large < small * 3 + 20,
      `3,000 sibling CTE scopes took ${large.toFixed(0)} ms, 1,500 took ${small.toFixed(0)} ms`
    );
  });
});

// ---------------------------------------------------------------------------
// HTTP, with an in-memory snapshot provider
// ---------------------------------------------------------------------------

describe("HTTP answers client mistakes with a 4xx", () => {
  const relation: RelationInfo = {
    oid: 7101,
    schema: "public",
    table: "items",
    replicaIdentity: "f",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
      { name: "org", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    ],
  };
  const snapshotProvider: SnapshotProvider = {
    getRelationInfo: async (_schema, table) => (table === "items" ? relation : null),
    queryTableSnapshot: async () => ({
      relation,
      lsn: 1n,
      rows: [
        { id: 1, org: 1 },
        { id: 2, org: 2 },
      ],
    }),
  };

  let withSecret: RunningElectricServer;
  let withPolicy: RunningElectricServer;

  before(async () => {
    withSecret = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      secret: "s3cret",
    });
    withPolicy = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      auth: defineAuth({
        authenticate: (request: Request) =>
          request.headers.get("x-user") ? { org: 1 } : null,
        tables: {
          items: { where: (user: { org: number }) => ({ org: user.org }) },
        },
      }),
    });
  });

  after(async () => {
    await withSecret?.stop();
    await withPolicy?.stop();
  });

  it("answers TRACE with 405 on every endpoint, before authentication", async () => {
    for (const server of [withSecret, withPolicy]) {
      for (const path of [
        "/v1/query?offset=-1&sql=select%201",
        "/v1/shape?offset=-1&table=items",
        "/v1/health",
      ]) {
        const res = await rawRequest(server.port, "TRACE", path);
        assert.equal(res.status, 405, `${path}: ${res.body}`);
        assert.match(res.body, /Method TRACE not allowed/);
      }
    }
    // Other methods keep their existing answers.
    const put = await rawRequest(withSecret.port, "PUT", "/v1/query?offset=-1&sql=select%201");
    assert.ok(put.status >= 400 && put.status < 500, `PUT: ${put.status}`);
  });

  it("answers deeply nested live SQL with 400, with and without a table policy", async () => {
    for (const [name, sql] of TOO_DEEP) {
      const bySecret = await postQuery(withSecret, sql, { authorization: "Bearer s3cret" });
      assert.equal(bySecret.status, 400, `${name} (secret): ${await bySecret.text()}`);
      const byPolicy = await postQuery(withPolicy, sql, { "x-user": "1" });
      assert.equal(byPolicy.status, 400, `${name} (policy): ${await byPolicy.text()}`);
    }
    const ok = await postQuery(withSecret, unionChain(400), { authorization: "Bearer s3cret" });
    assert.equal(ok.status, 200, await ok.text());
  });

  it("answers an unused parameter with 400", async () => {
    const res = await fetch(
      `${withSecret.url}/v1/shape?table=items&offset=-1&where=id%3D%241&params%5B1%5D=1&params%5B2%5D=zzz&secret=s3cret`
    );
    assert.equal(res.status, 400);
    const body = (await res.json()) as { errors?: Record<string, string[]> };
    assert.match(body.errors?.params?.[0] ?? "", /\$2 is not used/);
  });
});

// ---------------------------------------------------------------------------
// HTTP against a real Postgres: these inputs used to come back from Postgres as 08P01
// ---------------------------------------------------------------------------

const pgAvailable = await probeLivePostgres();

describe("live Postgres: malformed shape requests get 400, not 503", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36);
  const table = `c4xx_items_${tag}`;
  const slotName = `c4xx_slot_${tag}`;
  const pubName = `c4xx_pub_${tag}`;
  let admin: PostgresWireClient;
  let server: RunningElectricServer;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(
      `CREATE TABLE "${table}" (id int PRIMARY KEY, owner int NOT NULL);
       INSERT INTO "${table}" VALUES (1, 1), (2, 2)`
    );
    server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName: pubName,
      // A policy that adds its own parameter: a client's unused parameter used to shift it.
      auth: defineAuth({
        authenticate: (request: Request) => {
          const user = request.headers.get("x-user");
          return user && /^[0-9]+$/.test(user) ? { owner: Number(user) } : null;
        },
        tables: {
          [table]: {
            where: (user: { owner: number }) => ({ sql: "owner = $1", params: [user.owner] }),
          },
        },
      }),
    });
  });

  after(async () => {
    await server?.stop();
    if (admin) {
      await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  const get = async (query: string): Promise<{ status: number; body: string }> => {
    const res = await fetch(`${server.url}/v1/shape?offset=-1&${query}`, {
      headers: { "x-user": "1" },
    });
    return { status: res.status, body: await res.text() };
  };

  it("answers each malformed request with 400 and keeps serving", async () => {
    const enc = encodeURIComponent;
    const cases: Array<[string, string, RegExp]> = [
      ["NUL in table", `table=${enc(table + "\0")}`, /"table".*NUL/],
      ["NUL in schema", `table=${table}&schema=${enc("public\0")}`, /"schema".*NUL/],
      [
        "unused parameter",
        `table=${table}&where=${enc("id = $1")}&params[1]=1&params[2]=zzz`,
        /"params".*\$2 is not used/,
      ],
      [
        "parameter with a where clause that uses none",
        `table=${table}&where=${enc("id = 1")}&params[1]=1`,
        /"params".*\$1 is not used/,
      ],
      [
        "unused subset parameter",
        `table=${table}&subset__where=${enc("id = $1")}&subset__params[1]=1&subset__params[2]=zzz`,
        /"subset.params".*\$2 is not used/,
      ],
    ];
    for (const [name, query, pattern] of cases) {
      const res = await get(query);
      assert.equal(res.status, 400, `${name}: ${res.body}`);
      assert.match(res.body, pattern, name);
    }

    // The same server still answers a well-formed, scoped request.
    const ok = await get(`table=${table}&where=${enc("id > $1")}&params[1]=0`);
    assert.equal(ok.status, 200, ok.body);
    const rows = (JSON.parse(ok.body) as Array<{ value?: { id: string } }>)
      .filter((m) => m.value)
      .map((m) => m.value!.id);
    assert.deepEqual(rows, ["1"]);
  });
});
