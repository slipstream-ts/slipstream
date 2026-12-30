/**
 * Security regression tests for the in-process auth hook (`slipstream.config.ts`).
 *
 * Every test here is an attack by an authenticated, low-privilege end user of an
 * app that scopes rows with `andWhere`, or a hook mistake that must fail closed.
 */

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { defineConfig, type SlipstreamAuthConfig } from "../src/http/auth.ts";
import {
  startServer,
  type RunningSlipstreamServer,
} from "../src/http/server.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { SqlSyntaxError, tokenizeWhereClause } from "../src/where/lexer.ts";
import { parseWhereClause } from "../src/where/parser.ts";
import { parseOrderBySql } from "../src/where/subset.ts";
import {
  isChangeMessage,
  type RelationInfo,
  type ShapeLogMessage,
} from "../src/types.ts";
import { logAuthHookError } from "../src/http/sync-protocol.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const todosRel: RelationInfo = {
  oid: 9201,
  schema: "public",
  table: "todos",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "user_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "done", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
  ],
};

const seedRows = [
  { id: "1", user_id: "user_alice", title: "Alice open", done: "false" },
  { id: "2", user_id: "user_alice", title: "Alice done", done: "true" },
  { id: "3", user_id: "user_bob", title: "Bob open", done: "false" },
  { id: "4", user_id: "user_bob", title: "Bob done", done: "true" },
];

/** The README's recommended hook: the bearer token is the user id. */
const scopeByUser = defineConfig(async ({ request, shape }) => {
  const user = request.headers.get("authorization")?.replace(/^Bearer\s+/i, "");
  if (!user) return Response.json({ error: "Missing token" }, { status: 401 });
  if (shape.table !== "todos") {
    return Response.json({ error: "Forbidden table" }, { status: 403 });
  }
  return { andWhere: { sql: "user_id = $1", params: [user] } };
});

async function startMockServer(
  auth: SlipstreamAuthConfig,
  extra: Record<string, unknown> = {}
): Promise<RunningSlipstreamServer> {
  return startServer({
    listenHttp: false,
    auth,
    snapshotProvider: {
      async queryTableSnapshot() {
        return { relation: todosRel, lsn: 900n, rows: seedRows };
      },
    },
    ...extra,
  });
}

function shapeUrl(base: string, qs: Record<string, string>): string {
  const u = new URL(`${base}/v1/shape`);
  u.searchParams.set("table", "todos");
  u.searchParams.set("offset", "-1");
  for (const [k, v] of Object.entries(qs)) u.searchParams.set(k, v);
  return u.toString();
}

async function changeRows(res: Response): Promise<Record<string, unknown>[]> {
  const msgs = (await res.json()) as ShapeLogMessage[];
  return msgs.filter(isChangeMessage).map((m) => m.value);
}

describe("WHERE lexer agrees with Postgres on where a `--` comment ends", () => {
  it("ends a `--` comment at a carriage return, as Postgres does", () => {
    // Postgres ends a `--` comment at \n or \r. If this lexer only ends it at \n,
    // everything after the \r is invisible here but is live SQL in Postgres.
    const tokens = tokenizeWhereClause("a = 1 --x\r OR b = 2");
    assert.deepEqual(
      tokens.filter((t) => t.type === "IDENT").map((t) => t.value),
      ["a", "b"],
      "text after the carriage return must be tokenized, not treated as comment"
    );
    assert.throws(
      () => parseWhereClause("true --\r) OR (true"),
      SqlSyntaxError,
      "an unbalanced paren hidden behind `--\\r` must be a syntax error"
    );
    assert.throws(
      () => parseOrderBySql("id --\r, (SELECT 1)"),
      /ORDER BY|syntax error/,
      "ORDER BY must not hide an expression behind `--\\r`"
    );
  });
});

const pgAvailable = await probeLivePostgres();

describe(
  "Auth hook against live Postgres: no SQL reaches Postgres that the parser did not see",
  { skip: !pgAvailable },
  () => {
    const tag = `${Date.now().toString(36)}${Math.floor(Math.random() * 1e4)}`;
    const schema = `rv12_${tag}`;
    const slotName = `rv12_slot_${tag}`;
    const publicationName = `rv12_pub_${tag}`;
    let admin: PostgresWireClient;
    let server: RunningSlipstreamServer;

    before(async () => {
      admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
      await admin.connect();
      await admin.query(`CREATE SCHEMA "${schema}"`);
      await admin.query(`
        CREATE TABLE "${schema}".todos (id INT PRIMARY KEY, user_id TEXT, title TEXT, done BOOL);
        INSERT INTO "${schema}".todos VALUES
          (1, 'user_alice', 'a1', false), (2, 'user_alice', 'a2', true),
          (3, 'user_bob', 'b1', false), (4, 'user_bob', 'b2', true);
        CREATE TABLE "${schema}".secrets (id INT PRIMARY KEY, token TEXT);
        INSERT INTO "${schema}".secrets VALUES (1, 'sk_live_abc');
      `);
      server = await startServer({
        port: 0,
        hostname: "127.0.0.1",
        databaseUrl: LIVE_PG_URL,
        slotName,
        publicationName,
        auth: scopeByUser,
      });
    });

    after(async () => {
      await server?.stop();
      if (admin) {
        await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
        await admin
          .query(`SELECT pg_drop_replication_slot('${slotName}')`)
          .catch(() => {});
        await admin
          .query(`DROP PUBLICATION IF EXISTS "${publicationName}"`)
          .catch(() => {});
        await admin.close().catch(() => {});
      }
    });

    const asAlice = { headers: { authorization: "Bearer user_alice" } };
    const liveUrl = (qs: Record<string, string>) => {
      const u = new URL(`${server.url}/v1/shape`);
      u.searchParams.set("table", `${schema}.todos`);
      u.searchParams.set("offset", "-1");
      for (const [k, v] of Object.entries(qs)) u.searchParams.set(k, v);
      return u;
    };

    it("a subset where cannot break out of the hook's scope with `--\\r`", async () => {
      // Without the lexer fix this returns all four rows, Bob's included:
      //   WHERE ((user_id = $1)) AND (true --<CR>) OR (true)
      const res = await fetch(
        liveUrl({ subset__where: "true --\r) OR (true", subset__order_by: "id" }),
        asAlice
      );
      const text = await res.text();
      assert.ok(!text.includes("user_bob"), `Bob's rows were served to Alice: ${text}`);
      assert.equal(res.status, 400);

      const post = await fetch(liveUrl({}), {
        method: "POST",
        headers: { ...asAlice.headers, "content-type": "application/json" },
        body: JSON.stringify({ where: "true --\r) OR (true", order_by: "id" }),
      });
      const postText = await post.text();
      assert.ok(!postText.includes("user_bob"), `POST body subset leaked: ${postText}`);
      assert.equal(post.status, 400);
    });

    it("a client where cannot smuggle SQL to Postgres behind `--\\r`", async () => {
      // Without the fix Postgres runs the scalar subquery and its error message,
      // which contains the secret, is returned in the 400 body.
      const res = await fetch(
        liveUrl({
          where: `true --\r) AND (CAST((SELECT token FROM "${schema}".secrets LIMIT 1) AS int) = 1`,
        }),
        asAlice
      );
      const text = await res.text();
      assert.ok(!text.includes("sk_live_abc"), `secret leaked through the error: ${text}`);
      assert.equal(res.status, 400);
      assert.match(text, /syntax error/);
    });

    it("a subset order_by cannot smuggle SQL to Postgres behind `--\\r`", async () => {
      const res = await fetch(
        liveUrl({
          subset__order_by: `id --\r, CAST((SELECT token FROM "${schema}".secrets LIMIT 1) AS int)`,
        }),
        asAlice
      );
      const text = await res.text();
      assert.ok(!text.includes("sk_live_abc"), `secret leaked through the error: ${text}`);
      assert.equal(res.status, 400);
    });

    it("a client where cannot read another table through a subquery", async () => {
      // The hook answers 403 for `secrets`. Without the fix this request returns
      // Alice's row 1 when the guess about the token is right and no rows when it
      // is wrong, so the token can be read one character at a time.
      const res = await fetch(
        liveUrl({
          where: `id IN (SELECT id FROM "${schema}".secrets WHERE token LIKE 'sk_live_a%')`,
        }),
        asAlice
      );
      const text = await res.text();
      assert.equal(res.status, 400, text);
      assert.match(text, /subquer/i);
    });

    it("normal scoped requests still work", async () => {
      const res = await fetch(liveUrl({ where: "done = false -- open only" }), asAlice);
      assert.equal(res.status, 200);
      const rows = await changeRows(res);
      assert.deepEqual(
        rows.map((r) => r.id),
        ["1"]
      );
    });
  }
);

describe("Auth hook: client-supplied filters cannot widen the hook's scope", () => {
  it("rejects a client where that reads the hook's own andWhere parameters", async () => {
    const server = await startMockServer(
      defineConfig(async () => ({
        // An internal tenant key the user is not supposed to learn.
        andWhere: { sql: "user_id = $1", params: ["user_alice"] },
      }))
    );
    try {
      // The client sends no params, so `$1` here can only bind to the hook's value.
      // `$1 = 'user_alice'` returning rows and `$1 = 'x'` returning none is an oracle.
      const res = await server.handler(
        new Request(shapeUrl(server.url, { where: "$1 = 'user_alice'" }))
      );
      assert.equal(
        res.status,
        400,
        "a client where must not reference parameters the client did not supply"
      );
      // The legitimate combination still works and stays scoped.
      const ok = await server.handler(
        new Request(
          shapeUrl(server.url, { where: "done = $1", "params[1]": "false" })
        )
      );
      assert.equal(ok.status, 200);
      assert.deepEqual(
        (await changeRows(ok)).map((r) => r.id),
        ["1"]
      );
    } finally {
      await server.stop();
    }
  });

  it("rejects subqueries in a client where, which would read tables the hook never authorized", async () => {
    const server = await startMockServer(scopeByUser);
    try {
      const res = await server.handler(
        new Request(
          shapeUrl(server.url, {
            where: "id IN (SELECT todo_id FROM secrets WHERE token LIKE 'sk_%')",
          }),
          { headers: { authorization: "Bearer user_alice" } }
        )
      );
      assert.equal(res.status, 400);
      const body = (await res.json()) as { errors?: Record<string, string[]> };
      assert.match(JSON.stringify(body), /subquer/i);
    } finally {
      await server.stop();
    }
  });

  it("still allows subqueries the hook itself writes", async () => {
    const server = await startMockServer(
      defineConfig(async () => ({
        where: "user_id = $1 AND id IN (SELECT id FROM todos WHERE done = false)",
        params: ["user_alice"],
      }))
    );
    try {
      const res = await server.handler(
        new Request(shapeUrl(server.url, { where: "ignored = 1" }))
      );
      // The mock snapshot provider cannot resolve the dependency rows, but the
      // request must get past validation instead of being rejected as a client subquery.
      assert.notEqual(res.status, 400);
    } finally {
      await server.stop();
    }
  });

  it("does not let a client filter or sort on columns the hook hid", async () => {
    const server = await startMockServer(
      defineConfig(async () => ({
        andWhere: { sql: "user_id = $1", params: ["user_alice"] },
        columns: ["id", "title"],
      }))
    );
    try {
      // `done` is hidden, yet filtering on it reveals its value row by row.
      const res = await server.handler(
        new Request(shapeUrl(server.url, { where: "done = true" }))
      );
      assert.equal(res.status, 400, "client where on a hidden column must be rejected");

      const subset = await server.handler(
        new Request(
          shapeUrl(server.url, {
            subset__where: "done = true",
            subset__order_by: "id",
          })
        )
      );
      assert.equal(subset.status, 400, "subset where on a hidden column must be rejected");

      const order = await server.handler(
        new Request(shapeUrl(server.url, { subset__order_by: "done" }))
      );
      assert.equal(order.status, 400, "subset order_by on a hidden column must be rejected");

      // Visible columns stay usable.
      const ok = await server.handler(
        new Request(shapeUrl(server.url, { where: "title LIKE 'Alice o%'" }))
      );
      assert.equal(ok.status, 200);
      assert.deepEqual(await changeRows(ok), [{ id: "1", title: "Alice open" }]);
    } finally {
      await server.stop();
    }
  });
});

describe("Auth hook: unexpected return values fail closed", () => {
  const cases: Array<[string, unknown]> = [
    // e.g. `import { Response } from "undici"` or node-fetch: not `instanceof` the global Response.
    [
      "a Response from another fetch implementation",
      { status: 401, statusText: "Unauthorized", headers: new Map(), body: null },
    ],
    ["a misspelled transform key", { andwhere: { sql: "user_id = $1", params: ["user_alice"] } }],
    ["a string", "forbidden"],
    ["a number", 403],
  ];
  for (const [label, value] of cases) {
    it(`does not serve the unscoped shape when the hook returns ${label}`, async () => {
      const server = await startMockServer(
        (async () => value) as unknown as SlipstreamAuthConfig
      );
      const origError = console.error;
      console.error = () => {};
      try {
        const res = await server.handler(
          new Request(shapeUrl(server.url, {}))
        );
        const text = await res.text();
        assert.ok(
          res.status >= 400,
          `expected an error, got ${res.status} with body ${text.slice(0, 200)}`
        );
        assert.ok(!text.includes("user_bob"), "must not serve other users' rows");
      } finally {
        console.error = origError;
        await server.stop();
      }
    });
  }

  it("still allows `true`, `undefined`, `null` and an empty transform", async () => {
    for (const value of [true, undefined, null, {}]) {
      const server = await startMockServer(
        (async () => value) as unknown as SlipstreamAuthConfig
      );
      try {
        const res = await server.handler(new Request(shapeUrl(server.url, {})));
        assert.equal(res.status, 200, `value ${String(value)} should allow`);
      } finally {
        await server.stop();
      }
    }
  });

  it("does not send a hook's exception message to the client", async () => {
    const server = await startMockServer(
      defineConfig(async () => {
        throw new Error(
          "connect ECONNREFUSED 10.0.3.7:5432 (session db, password=hunter2)"
        );
      })
    );
    const errors: unknown[] = [];
    const origError = console.error;
    console.error = (...args: unknown[]) => errors.push(args);
    try {
      const res = await server.handler(new Request(shapeUrl(server.url, {})));
      assert.equal(res.status, 500);
      const text = await res.text();
      assert.ok(!text.includes("hunter2"), `leaked: ${text}`);
      assert.ok(!text.includes("10.0.3.7"), `leaked: ${text}`);
      const log = JSON.stringify(errors);
      assert.ok(!log.includes("hunter2"), `leaked to the log: ${log}`);
      assert.ok(log.includes("auth shape hook threw an exception"), log);
    } finally {
      console.error = origError;
      await server.stop();
    }
  });

  it("logs which hook failed with the error's type and code, never its message", async () => {
    const boom = () => {
      throw Object.assign(new TypeError("token=hunter2 refused"), { code: "ECONNREFUSED" });
    };
    const server = await startMockServer(
      defineConfig({
        async onRequest(request) {
          if (new URL(request.url).searchParams.has("boom")) boom();
        },
        shape: boom,
        query: boom,
        onDelete: boom,
        onDeleteQuery: boom,
      })
    );
    const sql = encodeURIComponent("SELECT id FROM todos");
    const cases: Array<[string, string, string]> = [
      ["onRequest", "GET", "/v1/health?boom=1"],
      ["shape", "GET", "/v1/shape?table=todos&offset=-1"],
      ["query", "GET", `/v1/query?sql=${sql}&offset=-1`],
      ["onDelete", "DELETE", "/v1/shape?table=todos"],
      ["onDeleteQuery", "DELETE", "/v1/query?handle=missing"],
    ];
    const origError = console.error;
    try {
      for (const [hook, method, path] of cases) {
        const lines: string[] = [];
        console.error = (...args: unknown[]) => lines.push(args.join(" "));
        const res = await server.handler(new Request(server.url + path, { method }));
        assert.equal(res.status, 500, hook);
        assert.ok(!(await res.text()).includes("hunter2"), hook);
        assert.deepEqual(
          lines.map((line) => JSON.parse(line)),
          [
            {
              level: "error",
              msg: `auth ${hook} hook threw an exception`,
              errorType: "TypeError",
              errorCode: "ECONNREFUSED",
            },
          ]
        );
      }
    } finally {
      console.error = origError;
      await server.stop();
    }
  });

  it("drops an error name or code that is not a plain identifier", () => {
    const lines: string[] = [];
    const origError = console.error;
    console.error = (...args: unknown[]) => lines.push(args.join(" "));
    try {
      const named = new Error("x");
      named.name = "secret hunter2";
      logAuthHookError("shape", Object.assign(named, { code: "hunter2 leaked" }));
      logAuthHookError("shape", "hunter2");
      logAuthHookError("shape", undefined);
      logAuthHookError(
        "shape",
        Object.defineProperty({}, "code", {
          get() {
            throw new Error("hunter2");
          },
        })
      );
    } finally {
      console.error = origError;
    }
    assert.ok(!lines.join().includes("hunter2"), lines.join());
    assert.deepEqual(
      lines.map((line) => (JSON.parse(line) as { errorType: string }).errorType),
      ["Error", "string", "undefined", "object"]
    );
  });

  it("does not send an onRequest or onDelete exception message to the client", async () => {
    const server = await startMockServer(
      defineConfig({
        async onRequest(request) {
          if (new URL(request.url).searchParams.has("boom")) {
            throw new Error("jwks fetch failed for https://internal.example/keys");
          }
        },
        async shape() {
          return true;
        },
        async onDelete() {
          throw new Error("audit db down at 10.0.3.9");
        },
      })
    );
    const origError = console.error;
    console.error = () => {};
    try {
      const viaOnRequest = await server.handler(
        new Request(shapeUrl(server.url, { boom: "1" }))
      );
      assert.equal(viaOnRequest.status, 500);
      const onRequestText = await viaOnRequest.text();
      assert.ok(!onRequestText.includes("internal.example"), `leaked: ${onRequestText}`);

      const viaOnDelete = await server.handler(
        new Request(`${server.url}/v1/shape?table=todos`, { method: "DELETE" })
      );
      assert.equal(viaOnDelete.status, 500);
      const onDeleteText = await viaOnDelete.text();
      assert.ok(!onDeleteText.includes("10.0.3.9"), `leaked: ${onDeleteText}`);
    } finally {
      console.error = origError;
      await server.stop();
    }
  });

  it("does not let the request through when onRequest returns a foreign Response", async () => {
    // A hook that does all of its auth in `onRequest` and answers 401 with a
    // Response class that is not the global one.
    const server = await startMockServer({
      onRequest: (async () => ({
        status: 401,
        headers: new Map(),
        body: null,
      })) as unknown as NonNullable<
        Exclude<SlipstreamAuthConfig, (...args: never[]) => unknown>["onRequest"]
      >,
    });
    const origError = console.error;
    console.error = () => {};
    try {
      const res = await server.handler(new Request(shapeUrl(server.url, {})));
      const text = await res.text();
      assert.ok(res.status >= 400, `expected a denial, got ${res.status}: ${text.slice(0, 120)}`);
      assert.ok(!text.includes("user_bob"));
    } finally {
      console.error = origError;
      await server.stop();
    }
  });
});

describe("Auth hook: CORS and startup", () => {
  it("keeps `Vary: Origin` on real HTTP responses when origins are restricted", async () => {
    const server = await startMockServer(defineConfig(async () => ({ cache: "public" })), {
      listenHttp: true,
      port: 0,
      hostname: "127.0.0.1",
      cors: { origins: ["https://app.example.com"] },
    });
    try {
      const res = await fetch(shapeUrl(server.url, {}), {
        headers: { origin: "https://app.example.com" },
      });
      assert.equal(res.status, 200);
      await res.arrayBuffer();
      assert.equal(
        res.headers.get("access-control-allow-origin"),
        "https://app.example.com"
      );
      const vary = (res.headers.get("vary") ?? "").toLowerCase();
      assert.ok(
        vary.includes("origin"),
        `a response whose CORS headers depend on Origin must say so, got Vary: ${vary}`
      );
      assert.ok(vary.includes("accept-encoding"));
    } finally {
      await server.stop();
    }
  });

  it("the CLI still requires SLIPSTREAM_SECRET when the config file has no `shape` hook", () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "electric-auth-cli-"));
    const configFile = path.join(tmpDir, "slipstream.config.ts");
    // Only a custom route: nothing in this file authorizes /v1/shape.
    writeFileSync(
      configFile,
      `export default {
  async onRequest(request: Request) {
    if (new URL(request.url).pathname === "/v1/whoami") return Response.json({ ok: true });
  },
};
`,
      "utf8"
    );
    try {
      const env: NodeJS.ProcessEnv = {
        ...process.env,
        // Unroutable on purpose: the process must exit before it tries to connect.
        DATABASE_URL: "postgresql://nobody:nothing@127.0.0.1:1/none",
        SLIPSTREAM_STORAGE_DIR: tmpDir,
        PORT: "3429",
      };
      delete env.SLIPSTREAM_SECRET;
      delete env.SLIPSTREAM_INSECURE;
      delete env.SLIPSTREAM_CONFIG;
      const cli = path.resolve(import.meta.dirname, "../src/cli.ts");
      const run = spawnSync(process.execPath, [cli, "--config", configFile], {
        env,
        cwd: tmpDir,
        encoding: "utf8",
        timeout: 8000,
      });
      assert.equal(
        run.status,
        1,
        `expected exit 1, got status=${run.status} signal=${run.signal}\nstdout: ${run.stdout}\nstderr: ${run.stderr}`
      );
      assert.match(run.stderr, /SLIPSTREAM_SECRET/);
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("allows both onRequest and shape hooks to read POST JSON body across node:http and Web handler", async () => {
    const seen: string[] = [];
    const server = await startMockServer(
      defineConfig({
        async onRequest(request) {
          if (request.method === "POST") {
            const body = (await request.json()) as { order_by?: string };
            seen.push(`onRequest:${body.order_by}`);
          }
          return null;
        },
        async shape({ request }) {
          if (request.method === "POST") {
            const body = (await request.json()) as { limit?: number };
            seen.push(`shape:${body.limit}`);
          }
          return { andWhere: { sql: "user_id = $1", params: ["user_alice"] } };
        },
      }),
      { listenHttp: true, port: 0, hostname: "127.0.0.1" }
    );
    try {
      const httpRes = await fetch(`${server.url}/v1/shape?table=todos`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ order_by: "id", limit: 1 }),
      });
      assert.equal(httpRes.status, 200);
      assert.equal(((await httpRes.json()) as { data: unknown[] }).data.length, 1);

      const webRes = await server.handler(
        new Request(`${server.url}/v1/shape?table=todos`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ order_by: "id", limit: 1 }),
        })
      );
      assert.equal(webRes.status, 200);
      assert.equal(((await webRes.json()) as { data: unknown[] }).data.length, 1);

      assert.deepEqual(seen, [
        "onRequest:id",
        "shape:1",
        "onRequest:id",
        "shape:1",
      ]);
    } finally {
      await server.stop();
    }
  });

  it("preserves multiple Set-Cookie headers on custom auth Responses under closed, wildcard and restricted CORS", async () => {
    for (const origins of [[], ["*"], ["https://app.example.com"]]) {
      const server = await startMockServer(
        defineConfig(async () => {
          const headers = new Headers({ "content-type": "application/json" });
          headers.set("access-control-allow-origin", "*");
          headers.append("set-cookie", "s1=a; Path=/; HttpOnly");
          headers.append("set-cookie", "s2=b; Path=/; HttpOnly");
          return new Response(JSON.stringify({ error: "reauth" }), {
            status: 401,
            headers,
          });
        }),
        { listenHttp: true, port: 0, hostname: "127.0.0.1", cors: { origins } }
      );
      try {
        const res = await fetch(shapeUrl(server.url, {}), {
          headers: { origin: "https://app.example.com" },
        });
        assert.equal(res.status, 401);
        assert.deepEqual(res.headers.getSetCookie(), [
          "s1=a; Path=/; HttpOnly",
          "s2=b; Path=/; HttpOnly",
        ]);
        assert.equal(
          res.headers.get("access-control-allow-origin"),
          origins[0] ?? null
        );
      } finally {
        await server.stop();
      }
    }
  });

  it("allows an onDelete hook to authorize DELETE requests without a shape hook when SLIPSTREAM_SECRET protects reads", async () => {
    const server = await startMockServer(
      defineConfig({
        async onDelete({ request }) {
          return request.headers.get("x-delete-admin") === "yes";
        },
      }),
      { secret: "read-secret-123" }
    );
    try {
      // Reads still require SLIPSTREAM_SECRET because there is no `shape` hook
      const unauthRead = await server.handler(
        new Request(shapeUrl(server.url, {}))
      );
      assert.equal(unauthRead.status, 401);

      const authRead = await server.handler(
        new Request(shapeUrl(server.url, { secret: "read-secret-123" }))
      );
      assert.equal(authRead.status, 200);
      const handle = authRead.headers.get("electric-handle")!;

      // Unauthenticated DELETE without admin header is denied by `onDelete` (403, not 401)
      const deniedDel = await server.handler(
        new Request(shapeUrl(server.url, { handle }), { method: "DELETE" })
      );
      assert.equal(deniedDel.status, 403);

      // Admin-authorized DELETE succeeds via `onDelete` without needing SLIPSTREAM_SECRET
      const okDel = await server.handler(
        new Request(shapeUrl(server.url, { handle }), {
          method: "DELETE",
          headers: { "x-delete-admin": "yes" },
        })
      );
      assert.equal(okDel.status, 202);
    } finally {
      await server.stop();
    }
  });

  it("preserves aliased subquery shapes across a SQLite server restart without 409 must-refetch", async () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "electric-alias-rehydrate-"));
    const sqlitePath = path.join(tmpDir, "shapes.sqlite");
    const projectsRel: RelationInfo = {
      oid: 9901,
      schema: "public",
      table: "projects",
      replicaIdentity: "d",
      columns: [
        { name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "org_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };
    const itemsRel: RelationInfo = {
      oid: 9902,
      schema: "public",
      table: "items",
      replicaIdentity: "d",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "project_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };
    const makeServer = () =>
      startServer({
        listenHttp: false,
        sqlitePath,
        auth: defineConfig(async () => ({
          where: "project_id IN (SELECT p.id FROM projects AS p WHERE p.org_id = $1)",
          params: ["org_1"],
        })),
        snapshotProvider: {
          async queryTableSnapshot(def) {
            if (def.table === "projects") {
              return { relation: projectsRel, lsn: 500n, rows: [{ id: "p1", org_id: "org_1" }] };
            }
            return { relation: itemsRel, lsn: 500n, rows: [{ id: "1", project_id: "p1" }] };
          },
        },
      });

    try {
      const s1 = await makeServer();
      const r1 = await s1.handler(
        new Request("http://localhost:3000/v1/shape?table=items&offset=-1")
      );
      assert.equal(r1.status, 200);
      const handle = r1.headers.get("electric-handle")!;
      const offset = r1.headers.get("electric-offset")!;
      await r1.text();
      await s1.stop();

      const s2 = await makeServer();
      try {
        const r2 = await s2.handler(
          new Request(
            `http://localhost:3000/v1/shape?table=items&handle=${encodeURIComponent(handle)}&offset=${encodeURIComponent(offset)}`
          )
        );
        assert.equal(r2.status, 200, "rehydrated aliased subquery shape must resume with 200, not 409");
      } finally {
        await s2.stop();
      }
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("validates auth/configFile before opening SQLite or background resources in startServer", async () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "electric-auth-startup-"));
    const sqlitePath = path.join(tmpDir, "should-not-exist.sqlite");
    try {
      await assert.rejects(
        () =>
          startServer({
            listenHttp: false,
            sqlitePath,
            configFile: path.join(tmpDir, "missing.config.ts"),
            snapshotProvider: {
              async queryTableSnapshot() {
                return { relation: todosRel, lsn: 1n, rows: [] };
              },
            },
          }),
        /not found/i
      );
      assert.equal(
        existsSync(sqlitePath),
        false,
        "SQLite file must not be created when configFile validation fails"
      );
      // After the failed startup, starting with the same sqlitePath succeeds immediately with no leaked lock
      const okServer = await startServer({
        listenHttp: false,
        sqlitePath,
        sqliteLockTimeoutMs: 50,
        snapshotProvider: {
          async queryTableSnapshot() {
            return { relation: todosRel, lsn: 1n, rows: [] };
          },
        },
      });
      await okServer.stop();
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});
