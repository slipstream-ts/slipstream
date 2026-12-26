import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { pathToFileURL } from "node:url";
import { SHAPE_HANDLE_HEADER } from "../src/http/headers.ts";
import {
  applyAuthTransformToDefinition,
  compileWhereRecordToSql,
  defineConfig,
  discoverConfigFilePath,
  normalizeSlipstreamAuth,
  shiftSqlPositionalParams,
  type SlipstreamShapeAuthTransform,
} from "../src/http/auth.ts";
import { compileWhereClause } from "../src/where/evaluator.ts";
import { startServer } from "../src/http/server.ts";
import { PostgresSnapshotProvider, PostgresWireClient } from "../src/pg/wire.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import {
  isChangeMessage,
  type RelationInfo,
  type ShapeLogMessage,
} from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const todosRel: RelationInfo = {
  oid: 9101,
  schema: "public",
  table: "todos",
  replicaIdentity: "d",
  columns: [
    {
      name: "id",
      typeOid: 23,
      typeName: "int4",
      typeMod: -1,
      isKey: true,
      pkIndex: 0,
      notNull: true,
    },
    {
      name: "user_id",
      typeOid: 25,
      typeName: "text",
      typeMod: -1,
      isKey: false,
    },
    {
      name: "title",
      typeOid: 25,
      typeName: "text",
      typeMod: -1,
      isKey: false,
    },
    {
      name: "done",
      typeOid: 16,
      typeName: "bool",
      typeMod: -1,
      isKey: false,
    },
  ],
};

const seedRows = [
  { id: "1", user_id: "user_alice", title: "Alice open", done: "false" },
  { id: "2", user_id: "user_alice", title: "costs $1", done: "true" },
  { id: "3", user_id: "user_bob", title: "Bob open", done: "false" },
  { id: "4", user_id: "user_bob", title: "costs $1", done: "true" },
];

describe("In-Process Auth & Row Scoping (`slipstream.config.ts`)", () => {
  it("shifts SQL positional parameters without touching string literals", () => {
    const shifted = shiftSqlPositionalParams(
      `user_id = $1 AND note != 'keep $1 literal' AND org_id = $2`,
      3
    );
    assert.equal(
      shifted,
      `user_id = $4 AND note != 'keep $1 literal' AND org_id = $5`
    );
  });

  it("authenticates Clerk-style tokens, scopes rows with andWhere, prevents handle hijacking, and guards DELETE", async () => {
    const mockTokens = new Map<string, { userId: string }>([
      ["clerk_tok_alice", { userId: "user_alice" }],
      ["clerk_tok_bob", { userId: "user_bob" }],
    ]);

    const server = await startServer({
      listenHttp: false,
      secret: "backend_admin_secret",
      auth: defineConfig({
        async onRequest(request) {
          const url = new URL(request.url);
          if (url.pathname === "/v1/whoami") {
            return Response.json({ ok: true });
          }
        },
        async shape({ request, shape }) {
          const bearer = request.headers
            .get("authorization")
            ?.replace(/^Bearer\s+/i, "");
          if (!bearer) {
            return Response.json({ error: "Missing token" }, { status: 401 });
          }
          const session = mockTokens.get(bearer);
          if (!session) {
            return Response.json({ error: "Invalid token" }, { status: 401 });
          }

          if (shape.table !== "todos") {
            return Response.json({ error: "Forbidden table" }, { status: 403 });
          }

          return {
            andWhere: {
              sql: "user_id = $1",
              params: [session.userId],
            },
            headers: {
              "x-authenticated-user": session.userId,
            },
          };
        },
      }),
      snapshotProvider: {
        async queryTableSnapshot() {
          return {
            relation: todosRel,
            lsn: 500n,
            rows: seedRows,
          };
        },
      },
    });

    const doFetch = (input: string, init?: RequestInit) =>
      server.handler(new Request(input, init));

    try {
      // 1. Custom `onRequest` route works
      const whoami = await doFetch(`${server.url}/v1/whoami`);
      assert.equal(whoami.status, 200);
      assert.equal(whoami.headers.get("access-control-allow-origin"), null);
      assert.deepEqual(await whoami.json(), { ok: true });

      // 2. Missing / invalid Clerk token returns 401 without a cross-origin grant
      const unauth = await doFetch(`${server.url}/v1/shape?table=todos&offset=-1`);
      assert.equal(unauth.status, 401);
      assert.equal(unauth.headers.get("access-control-allow-origin"), null);

      const badTok = await doFetch(`${server.url}/v1/shape?table=todos&offset=-1`, {
        headers: { authorization: "Bearer invalid_jwt" },
      });
      assert.equal(badTok.status, 401);

      // 3. Disallowed table returns 403
      const forbidden = await doFetch(
        `${server.url}/v1/shape?table=secrets&offset=-1`,
        { headers: { authorization: "Bearer clerk_tok_alice" } }
      );
      assert.equal(forbidden.status, 403);

      // 4. Alice fetches `table=todos&offset=-1` -> sees ONLY Alice's 2 rows + private Cache-Control
      const aliceSnap = await doFetch(
        `${server.url}/v1/shape?table=todos&offset=-1`,
        { headers: { authorization: "Bearer clerk_tok_alice" } }
      );
      assert.equal(aliceSnap.status, 200);
      assert.equal(
        aliceSnap.headers.get("x-authenticated-user"),
        "user_alice"
      );
      assert.ok(
        aliceSnap.headers.get("cache-control")?.includes("private"),
        "Auth responses should default to private Cache-Control to prevent cross-tenant CDN leaks"
      );
      const aliceHandle = aliceSnap.headers.get(SHAPE_HANDLE_HEADER);
      assert.ok(aliceHandle);
      const aliceMsgs = (await aliceSnap.json()) as ShapeLogMessage[];
      const aliceRows = aliceMsgs.filter(isChangeMessage).map((m) => m.value);
      assert.equal(aliceRows.length, 2);
      assert.ok(aliceRows.every((r) => r.user_id === "user_alice"));

      // 5. Client OR filter + $1 parameter combined safely with auth's `andWhere`
      const clientWhere = encodeURIComponent(`done = $1 OR title = 'costs $1'`);
      const aliceFiltered = await doFetch(
        `${server.url}/v1/shape?table=todos&offset=-1&where=${clientWhere}&params[1]=false`,
        { headers: { authorization: "Bearer clerk_tok_alice" } }
      );
      assert.equal(aliceFiltered.status, 200);
      const filteredMsgs = (await aliceFiltered.json()) as ShapeLogMessage[];
      const filteredIds = filteredMsgs
        .filter(isChangeMessage)
        .map((m) => m.value.id)
        .sort();
      // Matches id="1" (`done = false`) AND id="2" (`title = 'costs $1'`) ONLY for Alice (not Bob's id=3,4!)
      assert.deepEqual(filteredIds, ["1", "2"]);

      // 5b. Unbalanced parens or `--` comments in client `where` cannot break out of `andWhere`
      for (const breakout of ["true) OR (true", "true) OR true --"]) {
        const attempt = await doFetch(
          `${server.url}/v1/shape?table=todos&offset=-1&where=${encodeURIComponent(breakout)}`,
          { headers: { authorization: "Bearer clerk_tok_alice" } }
        );
        assert.equal(attempt.status, 400);
      }

      // 6. Bob attempting to read Alice's handle gets 409 must-refetch with Bob's own handle
      const hijackAttempt = await doFetch(
        `${server.url}/v1/shape?table=todos&offset=0_0&handle=${encodeURIComponent(aliceHandle)}`,
        { headers: { authorization: "Bearer clerk_tok_bob" } }
      );
      assert.equal(hijackAttempt.status, 409);
      const bobHandle = hijackAttempt.headers.get(SHAPE_HANDLE_HEADER);
      assert.ok(bobHandle && bobHandle !== aliceHandle);

      // 7. Client DELETE without SLIPSTREAM_SECRET is blocked (403), while backend admin secret succeeds (202)
      const clientDelete = await doFetch(
        `${server.url}/v1/shape?handle=${encodeURIComponent(aliceHandle)}`,
        {
          method: "DELETE",
          headers: { authorization: "Bearer clerk_tok_alice" },
        }
      );
      assert.equal(clientDelete.status, 403);

      const adminDelete = await doFetch(
        `${server.url}/v1/shape?handle=${encodeURIComponent(aliceHandle)}&secret=backend_admin_secret`,
        { method: "DELETE" }
      );
      assert.equal(adminDelete.status, 202);
    } finally {
      await server.stop();
    }
  });

  it("auto-discovers and dynamically loads an external `slipstream.config.ts` module", async () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "electric-auth-test-"));
    const indexImportHref = pathToFileURL(
      path.resolve(import.meta.dirname, "../src/index.ts")
    ).href;
    const configFilePath = path.join(tmpDir, "slipstream.config.ts");
    const namedConfigPath = path.join(tmpDir, "named.config.ts");

    writeFileSync(
      configFilePath,
      `import { defineConfig } from ${JSON.stringify(indexImportHref)};
export default defineConfig(async ({ request }) => {
  const userId = request.headers.get("x-user-id");
  if (!userId) {
    return new Response(JSON.stringify({ error: "No x-user-id" }), {
      status: 401,
      headers: { "content-type": "application/json" },
    });
  }
  return {
    where: "user_id = $1",
    params: [userId],
    columns: ["id", "title"],
  };
});
`,
      "utf8"
    );

    writeFileSync(
      namedConfigPath,
      `export function authenticate(request) {
  const userId = request.headers.get("x-user-id");
  return userId ? { userId } : null;
}
export const cors = { origins: ["https://app.example.com"] };
export const tables = {
  todos: {
    where: (user) => ({ user_id: user.userId }),
    columns: ["id", "title", "done"],
  },
};
`,
      "utf8"
    );

    try {
      const discovered = discoverConfigFilePath(undefined, tmpDir);
      assert.equal(discovered, configFilePath);

      const server = await startServer({
        listenHttp: false,
        configFile: discovered!,
        snapshotProvider: {
          async queryTableSnapshot() {
            return {
              relation: todosRel,
              lsn: 600n,
              rows: seedRows,
            };
          },
        },
      });

      try {
        const unauth = await server.handler(
          new Request(`${server.url}/v1/shape?table=todos&offset=-1`)
        );
        assert.equal(unauth.status, 401);

        const bobRes = await server.handler(
          new Request(`${server.url}/v1/shape?table=todos&offset=-1`, {
            headers: { "x-user-id": "user_bob" },
          })
        );
        assert.equal(bobRes.status, 200);
        const msgs = (await bobRes.json()) as ShapeLogMessage[];
        const rows = msgs.filter(isChangeMessage).map((m) => m.value);
        assert.deepEqual(rows, [
          { id: "3", title: "Bob open" },
          { id: "4", title: "costs $1" },
        ]);
      } finally {
        await server.stop();
      }

      // Named exports (`export const authenticate` + `export const tables`) also load cleanly
      const policyServer = await startServer({
        listenHttp: false,
        configFile: namedConfigPath,
        snapshotProvider: {
          async queryTableSnapshot() {
            return { relation: todosRel, lsn: 601n, rows: seedRows };
          },
        },
      });

      try {
        const aliceRes = await policyServer.handler(
          new Request(
            `${policyServer.url}/v1/shape?table=todos&offset=-1&where=${encodeURIComponent("done = false")}`,
            { headers: { "x-user-id": "user_alice", origin: "https://app.example.com" } }
          )
        );
        assert.equal(aliceRes.status, 200);
        assert.equal(aliceRes.headers.get("access-control-allow-origin"), "https://app.example.com");
        assert.equal(aliceRes.headers.get("access-control-allow-credentials"), null);
        const rows = ((await aliceRes.json()) as ShapeLogMessage[])
          .filter(isChangeMessage)
          .map((m) => m.value);
        assert.deepEqual(rows, [
          { id: "1", title: "Alice open", done: "false" },
        ]);
      } finally {
        await policyServer.stop();
      }
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("allows credentials only for explicitly trusted origins", async () => {
    const server = await startServer({
      listenHttp: false,
      auth: defineConfig({
        cors: { origins: ["https://app.example.com", "http://localhost:3000"], credentials: true },
        shape: () => ({}),
      }),
      snapshotProvider: {
        async queryTableSnapshot() {
          return {
            relation: todosRel,
            lsn: 700n,
            rows: seedRows,
          };
        },
      },
    });

    try {
      const allowed = await server.handler(
        new Request(`${server.url}/v1/shape?table=todos&offset=-1`, {
          headers: { origin: "https://app.example.com" },
        })
      );
      assert.equal(allowed.status, 200);
      assert.equal(
        allowed.headers.get("access-control-allow-origin"),
        "https://app.example.com"
      );
      assert.equal(
        allowed.headers.get("access-control-allow-credentials"),
        "true"
      );
      assert.ok(allowed.headers.get("vary")?.includes("Origin"));

      const disallowed = await server.handler(
        new Request(`${server.url}/v1/shape?table=todos&offset=-1`, {
          headers: { origin: "https://evil.example.com" },
        })
      );
      assert.equal(disallowed.headers.get("access-control-allow-origin"), null);
      assert.equal(
        disallowed.headers.get("access-control-allow-credentials"),
        null
      );
      assert.ok(disallowed.headers.get("vary")?.includes("Origin"));
    } finally {
      await server.stop();
    }
  });

  it("allows opting into public CDN Cache-Control per shape with `cache: 'public'`", async () => {
    const server = await startServer({
      listenHttp: false,
      auth: defineConfig(async ({ shape }) => {
        if (shape.table === "todos") {
          return { cache: "public" };
        }
        return {};
      }),
      snapshotProvider: {
        async queryTableSnapshot() {
          return {
            relation: todosRel,
            lsn: 800n,
            rows: seedRows,
          };
        },
      },
    });

    try {
      const res = await server.handler(
        new Request(`${server.url}/v1/shape?table=todos&offset=-1`)
      );
      assert.equal(res.status, 200);
      assert.ok(
        res.headers.get("cache-control")?.includes("public"),
        `Expected public Cache-Control, got: ${res.headers.get("cache-control")}`
      );
    } finally {
      await server.stop();
    }
  });

  it("enforces declarative RLS-style `tables` policies with unified `where`, recursive subquery scoping, `columns`, `public`, and O(1) WAL equality preservation", async () => {
    // 0. 1-element array in `where` object shorthand compiles to `"org_id" = $1` so ShapeManager
    //    indexes it for O(1) WAL hash-bucket routing (`extractStaticEqualities()`), while 2+ uses `ANY($1)`
    const singleOrgPred = compileWhereRecordToSql({ org_id: ["org_1"] });
    assert.ok(singleOrgPred);
    assert.equal(singleOrgPred.sql, `"org_id" = $1`);
    assert.deepEqual(singleOrgPred.params, { "1": "org_1" });
    assert.equal(
      compileWhereClause(singleOrgPred.sql, singleOrgPred.params)
        .extractStaticEqualities()
        .get("org_id"),
      "org_1"
    );

    const multiOrgPred = compileWhereRecordToSql({ org_id: ["org_1", "org_2"] });
    assert.ok(multiOrgPred);
    assert.equal(multiOrgPred.sql, `"org_id" = ANY($1)`);
    assert.deepEqual(multiOrgPred.params, { "1": ["org_1", "org_2"] });
    const projectTodosRel: RelationInfo = {
      oid: 9201,
      schema: "public",
      table: "todos",
      replicaIdentity: "d",
      columns: [
        {
          name: "id",
          typeOid: 23,
          typeName: "int4",
          typeMod: -1,
          isKey: true,
          pkIndex: 0,
          notNull: true,
        },
        { name: "user_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "org_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "project_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "done", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
        { name: "deleted_at", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "secret_note", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };

    const projectsRel: RelationInfo = {
      oid: 9202,
      schema: "public",
      table: "projects",
      replicaIdentity: "d",
      columns: [
        {
          name: "id",
          typeOid: 25,
          typeName: "text",
          typeMod: -1,
          isKey: true,
          pkIndex: 0,
          notNull: true,
        },
        { name: "org_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "name", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "is_active", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
        { name: "secret_budget", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
      ],
    };

    const featuredProjectsRel: RelationInfo = {
      oid: 9203,
      schema: "public",
      table: "featured_projects",
      replicaIdentity: "d",
      columns: [
        {
          name: "id",
          typeOid: 23,
          typeName: "int4",
          typeMod: -1,
          isKey: true,
          pkIndex: 0,
          notNull: true,
        },
        { name: "active", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
        { name: "project_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };

    const billingInvoicesRel: RelationInfo = {
      oid: 9204,
      schema: "billing",
      table: "invoices",
      replicaIdentity: "d",
      columns: [
        {
          name: "id",
          typeOid: 23,
          typeName: "int4",
          typeMod: -1,
          isKey: true,
          pkIndex: 0,
          notNull: true,
        },
        { name: "org_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "amount_cents", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
        { name: "status", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };

    const announcementsRel: RelationInfo = {
      oid: 9205,
      schema: "public",
      table: "announcements",
      replicaIdentity: "d",
      columns: [
        {
          name: "id",
          typeOid: 23,
          typeName: "int4",
          typeMod: -1,
          isKey: true,
          pkIndex: 0,
          notNull: true,
        },
        { name: "headline", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "project_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };

    const todoRows = [
      {
        id: "1",
        user_id: "user_alice",
        org_id: "org_1",
        project_id: "p1",
        title: "Ship policies",
        done: "false",
        deleted_at: null,
        secret_note: "sk_live_alice_1",
      },
      {
        id: "2",
        user_id: "user_alice",
        org_id: "org_1",
        project_id: "p2",
        title: "Write docs",
        done: "true",
        deleted_at: null,
        secret_note: "sk_live_alice_2",
      },
      {
        id: "3",
        user_id: "user_alice",
        org_id: "org_1",
        project_id: "p1",
        title: "Soft deleted",
        done: "false",
        deleted_at: "2026-12-01",
        secret_note: "sk_live_deleted",
      },
      {
        id: "4",
        user_id: "user_bob",
        org_id: "org_2",
        project_id: "p1",
        title: "Bob task",
        done: "false",
        deleted_at: null,
        secret_note: "sk_live_bob",
      },
    ];

    const sessions = new Map([
      [
        "tok_alice",
        {
          userId: "user_alice",
          orgIds: ["org_1"] as readonly string[],
          isAdmin: false,
          brokenClaim: undefined as string | undefined,
        },
      ],
      [
        "tok_bob_no_orgs",
        {
          userId: "user_bob",
          orgIds: [] as readonly string[],
          isAdmin: false,
          brokenClaim: undefined as string | undefined,
        },
      ],
      [
        "tok_admin",
        {
          userId: "user_admin",
          orgIds: ["org_1", "org_2"] as readonly string[],
          isAdmin: true,
          brokenClaim: "ok",
        },
      ],
    ]);

    let snapshotQueryCount = 0;

    const server = await startServer({
      listenHttp: false,
      auth: defineConfig({
        async authenticate(request) {
          const tok = request.headers
            .get("authorization")
            ?.replace(/^Bearer\s+/i, "");
          if (!tok) return null;
          return sessions.get(tok) ?? null;
        },

        tables: {
          todos: {
            where: (user) => ({
              user_id: user.userId,
              org_id: user.orgIds,
              deleted_at: null,
            }),
            columns: ["id", "project_id", "title", "done"],
            headers: (user) => ({ "x-policy-user": user.userId }),
          },

          projects: {
            // Server-authored `IN (SELECT ...)` subquery + row filter
            where: (user) => ({
              sql: "org_id = ANY($1) OR id IN (SELECT project_id FROM featured_projects WHERE active = true)",
              params: [user.orgIds],
            }),
            columns: ["id", "org_id", "name", "is_active"],
          },

          active_projects: {
            // Non-public table with row policy used to test end-to-end RLS subquery filtering & Cache-Control downgrade
            where: "is_active = true",
            columns: ["id", "name"],
          },

          "billing.invoices": {
            allow: (user) => user.isAdmin,
            where: (user) => ({ org_id: user.orgIds }),
            columns: ["id", "org_id", "amount_cents", "status"],
          },

          broken_claims: {
            // Returning `{ col: undefined }` must fail closed (403) rather than exposing all rows
            where: (user) => ({ org_id: user.brokenClaim as unknown as string }),
          },

          announcements: {
            public: true,
          },
        },
      }),
      snapshotProvider: {
        async queryTableSnapshot(def) {
          snapshotQueryCount++;
          if (def.schema === "public" && def.table === "todos") {
            return { relation: projectTodosRel, lsn: 900n, rows: todoRows };
          }
          if (
            def.schema === "public" &&
            (def.table === "projects" || def.table === "active_projects")
          ) {
            return {
              relation: { ...projectsRel, table: def.table },
              lsn: 900n,
              rows: [
                { id: "p1", org_id: "org_1", name: "Core", is_active: "true", secret_budget: "50000" },
                { id: "p2", org_id: "org_1", name: "Archived", is_active: "false", secret_budget: "99999" },
                { id: "p_guest", org_id: "org_99", name: "Guest Shared", is_active: "true", secret_budget: "10000" },
                { id: "p_other", org_id: "org_2", name: "Other Org", is_active: "true", secret_budget: "75000" },
              ],
            };
          }
          if (def.schema === "public" && def.table === "featured_projects") {
            return {
              relation: featuredProjectsRel,
              lsn: 900n,
              rows: [
                { id: "1", active: "true", project_id: "p_guest" },
                { id: "2", active: "false", project_id: "p_other" },
              ],
            };
          }
          if (def.schema === "billing" && def.table === "invoices") {
            return {
              relation: billingInvoicesRel,
              lsn: 900n,
              rows: [
                { id: "10", org_id: "org_1", amount_cents: "5000", status: "paid" },
                { id: "11", org_id: "org_2", amount_cents: "9000", status: "open" },
              ],
            };
          }
          if (def.schema === "public" && def.table === "announcements") {
            return {
              relation: announcementsRel,
              lsn: 900n,
              rows: [
                { id: "1", headline: "Welcome to slipstream-ts", project_id: "p1" },
                { id: "2", headline: "Draft announcement", project_id: "p2" },
              ],
            };
          }
          throw new Error(`Unexpected snapshot query for ${def.schema}.${def.table}`);
        },
      },
    });

    const doFetch = (urlPath: string, init?: RequestInit) =>
      server.handler(new Request(`${server.url}${urlPath}`, init));

    try {
      // 1. Static `public: true` table works without token and emits `Cache-Control: public`
      const pubRes = await doFetch("/v1/shape?table=announcements&offset=-1");
      assert.equal(pubRes.status, 200);
      assert.ok(pubRes.headers.get("cache-control")?.includes("public"));
      const pubRows = ((await pubRes.json()) as ShapeLogMessage[])
        .filter(isChangeMessage)
        .map((m) => m.value);
      assert.deepEqual(pubRows, [
        { id: "1", headline: "Welcome to slipstream-ts", project_id: "p1" },
        { id: "2", headline: "Draft announcement", project_id: "p2" },
      ]);

      // 2. Non-public table without token returns 401
      const unauth = await doFetch("/v1/shape?table=todos&offset=-1");
      assert.equal(unauth.status, 401);
      assert.equal(unauth.headers.get("access-control-allow-origin"), null);

      // 3. Unlisted table AND same-named table in another schema (`other.todos`) fail closed with 403
      const beforeForbiddenCount = snapshotQueryCount;
      for (const tbl of ["secrets", "other.todos", "invoices"]) {
        const res = await doFetch(`/v1/shape?table=${encodeURIComponent(tbl)}&offset=-1`, {
          headers: { authorization: "Bearer tok_alice" },
        });
        assert.equal(res.status, 403, `Expected 403 for table=${tbl}`);
      }
      assert.equal(
        snapshotQueryCount,
        beforeForbiddenCount,
        "Forbidden tables must not touch SnapshotProvider"
      );

      // 4. Alice reads `todos`: `filter` enforces `user_id = 'user_alice'`, `org_id = ANY(['org_1'])`,
      //    `deleted_at IS NULL`, and `columns` hides `user_id`, `org_id`, `deleted_at`, and `secret_note`
      const aliceTodosRes = await doFetch("/v1/shape?table=todos&offset=-1", {
        headers: { authorization: "Bearer tok_alice" },
      });
      assert.equal(aliceTodosRes.status, 200);
      assert.equal(aliceTodosRes.headers.get("x-policy-user"), "user_alice");
      assert.ok(aliceTodosRes.headers.get("cache-control")?.includes("private"));
      const aliceTodos = ((await aliceTodosRes.json()) as ShapeLogMessage[])
        .filter(isChangeMessage)
        .map((m) => m.value);
      assert.deepEqual(aliceTodos, [
        { id: "1", project_id: "p1", title: "Ship policies", done: "false" },
        { id: "2", project_id: "p2", title: "Write docs", done: "true" },
      ]);

      // 5. Client requesting a narrower `columns=id,title` intersects cleanly instead of returning all 4 columns
      const narrowRes = await doFetch(
        "/v1/shape?table=todos&offset=-1&columns=id,title",
        { headers: { authorization: "Bearer tok_alice" } }
      );
      assert.equal(narrowRes.status, 200);
      const narrowRows = ((await narrowRes.json()) as ShapeLogMessage[])
        .filter(isChangeMessage)
        .map((m) => m.value);
      assert.deepEqual(narrowRows, [
        { id: "1", title: "Ship policies" },
        { id: "2", title: "Write docs" },
      ]);

      // 6. Client allowed `where` on `clientWhere: ["done", "project_id"]` merges with server `filter`
      const filteredRes = await doFetch(
        `/v1/shape?table=todos&offset=-1&where=${encodeURIComponent("done = $1 AND project_id = $2")}&params[1]=false&params[2]=p1`,
        { headers: { authorization: "Bearer tok_alice" } }
      );
      assert.equal(filteredRes.status, 200);
      const filteredRows = ((await filteredRes.json()) as ShapeLogMessage[])
        .filter(isChangeMessage)
        .map((m) => m.value);
      assert.deepEqual(filteredRows, [
        { id: "1", project_id: "p1", title: "Ship policies", done: "false" },
      ]);

      // 7. Empty array in `filter` (`orgIds: []`) matches 0 rows cleanly
      const bobEmptyRes = await doFetch("/v1/shape?table=todos&offset=-1", {
        headers: { authorization: "Bearer tok_bob_no_orgs" },
      });
      assert.equal(bobEmptyRes.status, 200);
      const bobRows = ((await bobEmptyRes.json()) as ShapeLogMessage[]).filter(
        isChangeMessage
      );
      assert.equal(bobRows.length, 0);

      // 8. Undefined value in `filter` fails closed with 403
      const brokenRes = await doFetch("/v1/shape?table=broken_claims&offset=-1", {
        headers: { authorization: "Bearer tok_alice" },
      });
      assert.equal(brokenRes.status, 403);

      // 9. AST Security Guards: none of these probes may touch SnapshotProvider!
      const beforeProbeCount = snapshotQueryCount;

      // 9a. Requesting hidden column in `columns` -> 400
      const badColRes = await doFetch(
        "/v1/shape?table=todos&offset=-1&columns=id,secret_note",
        { headers: { authorization: "Bearer tok_alice" } }
      );
      assert.equal(badColRes.status, 400);

      // 9b. Filtering or casting hidden column (`secret_note` / `user_id`) -> 400
      const hiddenWhereProbe = await doFetch(
        `/v1/shape?table=todos&offset=-1&where=${encodeURIComponent("secret_note::int4 = 1")}`,
        { headers: { authorization: "Bearer tok_alice" } }
      );
      assert.equal(hiddenWhereProbe.status, 400);

      const hiddenUserWhereProbe = await doFetch(
        `/v1/shape?table=todos&offset=-1&where=${encodeURIComponent("user_id = 'user_alice'")}`,
        { headers: { authorization: "Bearer tok_alice" } }
      );
      assert.equal(hiddenUserWhereProbe.status, 400);

      // 9d. Cross-table `IN (SELECT ...)` subquery touching an unlisted table (`secrets`)
      //     or `allow: false` table (`billing.invoices` for non-admin Alice) -> 403 Forbidden!
      const subqueryUnlisted = await doFetch(
        `/v1/shape?table=todos&offset=-1&where=${encodeURIComponent("project_id IN (SELECT id FROM secrets)")}`,
        { headers: { authorization: "Bearer tok_alice" } }
      );
      assert.equal(subqueryUnlisted.status, 403);

      const subqueryDisallowedRole = await doFetch(
        `/v1/shape?table=todos&offset=-1&where=${encodeURIComponent("project_id IN (SELECT status FROM billing.invoices)")}`,
        { headers: { authorization: "Bearer tok_alice" } }
      );
      assert.equal(subqueryDisallowedRole.status, 403);

      // 9e. Subquery projecting or filtering a hidden column (`secret_budget`) or correlated outer table (`todos.secret_note`) -> 400!
      for (const badSubWhere of [
        "project_id IN (SELECT secret_budget::text FROM projects)",
        "project_id IN (SELECT id FROM active_projects WHERE secret_budget > 0)",
        "project_id IN (SELECT todos.secret_note FROM active_projects)",
        "project_id IN (SELECT id FROM active_projects WHERE todos.secret_note = 'sk')",
      ]) {
        const res = await doFetch(
          `/v1/shape?table=todos&offset=-1&where=${encodeURIComponent(badSubWhere)}`,
          { headers: { authorization: "Bearer tok_alice" } }
        );
        assert.equal(res.status, 400, `Expected 400 for subquery: ${badSubWhere}`);
      }

      // 9f. Unbound `$1` / `$2` parameter probe attempting to read server `where` params -> 400
      const unboundParamProbe = await doFetch(
        `/v1/shape?table=todos&offset=-1&where=${encodeURIComponent("project_id = $1")}`,
        { headers: { authorization: "Bearer tok_alice" } }
      );
      assert.equal(unboundParamProbe.status, 400);

      assert.equal(
        snapshotQueryCount,
        beforeProbeCount,
        "Rejected AST & subquery probes must not execute any SnapshotProvider queries"
      );

      // 9g. Allowed RLS-scoped client subquery: `todos` filtered by `project_id IN (SELECT id FROM active_projects)`
      //     automatically injects `active_projects`'s policy (`is_active = true`), excluding `p2` ("Archived")!
      const rlsSubqueryRes = await doFetch(
        `/v1/shape?table=todos&offset=-1&where=${encodeURIComponent("project_id IN (SELECT id FROM active_projects WHERE name != 'None')")}`,
        { headers: { authorization: "Bearer tok_alice" } }
      );
      assert.equal(rlsSubqueryRes.status, 200);
      const rlsSubqueryRows = ((await rlsSubqueryRes.json()) as ShapeLogMessage[])
        .filter(isChangeMessage)
        .map((m) => m.value.id);
      // Alice owns todo 1 (project p1, is_active=true) and todo 2 (project p2, is_active=false); only todo 1 matches!
      assert.deepEqual(rlsSubqueryRows, ["1"]);

      // 9h. Public outer table (`announcements`) with a subquery referencing a private table (`active_projects`):
      //     - Anonymous caller -> 401 Unauthorized
      //     - Authenticated Alice -> 200 OK, AND `Cache-Control` downgrades from `public` to `private`!
      const anonPubSubquery = await doFetch(
        `/v1/shape?table=announcements&offset=-1&where=${encodeURIComponent("project_id IN (SELECT id FROM active_projects)")}`
      );
      assert.equal(anonPubSubquery.status, 401);

      const authedPubSubquery = await doFetch(
        `/v1/shape?table=announcements&offset=-1&where=${encodeURIComponent("project_id IN (SELECT id FROM active_projects)")}`,
        { headers: { authorization: "Bearer tok_alice" } }
      );
      assert.equal(authedPubSubquery.status, 200);
      assert.ok(
        authedPubSubquery.headers.get("cache-control")?.includes("private"),
        "Public outer table filtered by private subquery must downgrade Cache-Control to private"
      );
      const authedAnnouncements = (
        (await authedPubSubquery.json()) as ShapeLogMessage[]
      )
        .filter(isChangeMessage)
        .map((m) => m.value.id);
      assert.deepEqual(authedAnnouncements, ["1"]);

      // 9f. Hidden column probes via GET `subset__where`, `subset__order_by`, and POST structured subset -> 400
      const subsetHiddenWhere = await doFetch(
        `/v1/shape?table=todos&offset=-1&subset__where=${encodeURIComponent("secret_note LIKE 'sk_%'")}`,
        { headers: { authorization: "Bearer tok_alice" } }
      );
      assert.equal(subsetHiddenWhere.status, 400);

      const subsetHiddenOrder = await doFetch(
        "/v1/shape?table=todos&offset=-1&subset__order_by=secret_note%20DESC",
        { headers: { authorization: "Bearer tok_alice" } }
      );
      assert.equal(subsetHiddenOrder.status, 400);

      const postHiddenExpr = await doFetch("/v1/shape?table=todos", {
        method: "POST",
        headers: {
          authorization: "Bearer tok_alice",
          "content-type": "application/json",
        },
        body: JSON.stringify({
          where_expr: {
            type: "func",
            name: "eq",
            args: [
              { type: "ref", column: "secret_note" },
              { type: "val", paramIndex: 1 },
            ],
          },
          params: { "1": "sk_live_alice_1" },
        }),
      });
      assert.equal(postHiddenExpr.status, 400);

      const postHiddenOrderByExpr = await doFetch("/v1/shape?table=todos", {
        method: "POST",
        headers: {
          authorization: "Bearer tok_alice",
          "content-type": "application/json",
        },
        body: JSON.stringify({
          order_by_expr: [{ column: "secret_note", direction: "desc" }],
        }),
      });
      assert.equal(postHiddenOrderByExpr.status, 400);

      // 10. Server-side `IN (SELECT ...)` subquery on `projects` works + on-demand `subset__where` works!
      const aliceProjectsRes = await doFetch("/v1/shape?table=projects&offset=-1", {
        headers: { authorization: "Bearer tok_alice" },
      });
      assert.equal(aliceProjectsRes.status, 200);
      const aliceProjects = ((await aliceProjectsRes.json()) as ShapeLogMessage[])
        .filter(isChangeMessage)
        .map((m) => m.value.id)
        .sort();
      assert.deepEqual(aliceProjects, ["p1", "p2", "p_guest"]);

      const aliceProjectSubsetRes = await doFetch(
        `/v1/shape?table=projects&offset=-1&subset__where=${encodeURIComponent("name = 'Guest Shared'")}`,
        { headers: { authorization: "Bearer tok_alice" } }
      );
      assert.equal(aliceProjectSubsetRes.status, 200);
      const subsetPayload = (await aliceProjectSubsetRes.json()) as {
        data: Array<{ value: Record<string, unknown> }>;
      };
      assert.deepEqual(
        subsetPayload.data.map((d) => d.value.id),
        ["p_guest"]
      );

      // 11. `allow: (user) => user.isAdmin` + schema-qualified `"billing.invoices"`
      const aliceBilling = await doFetch(
        "/v1/shape?table=billing.invoices&offset=-1",
        { headers: { authorization: "Bearer tok_alice" } }
      );
      assert.equal(aliceBilling.status, 403);

      const adminBilling = await doFetch(
        `/v1/shape?schema=billing&table=invoices&offset=-1&where=${encodeURIComponent("status = $1")}&params[1]=paid`,
        { headers: { authorization: "Bearer tok_admin" } }
      );
      assert.equal(adminBilling.status, 200);
      const adminInvoices = ((await adminBilling.json()) as ShapeLogMessage[])
        .filter(isChangeMessage)
        .map((m) => m.value.id);
      assert.deepEqual(adminInvoices, ["10"]);
    } finally {
      await server.stop();
    }
  });

  it("fails closed on invalid auth configurations, unrecognized hook return values, and POST body reads", async () => {
    // Unknown policy key (`clientwhere` typo) throws at startup
    assert.throws(
      () =>
        normalizeSlipstreamAuth({
          tables: {
            todos: {
              public: true,
              clientwhere: false,
            } as unknown as { public: true },
          },
        }),
      /unknown option "clientwhere"/
    );

    // Duplicate table policy (`todos` and `public.todos`) throws at startup
    assert.throws(
      () =>
        normalizeSlipstreamAuth({
          tables: {
            todos: { public: true },
            "public.todos": { public: true },
          },
        }),
      /Duplicate table policy/
    );

    // Low-level hook: misspelled key `{ andwhere: ... }` denies with 500 instead of failing open,
    // thrown error hides internal message, and POST body remains readable via `request.json()`
    const server = await startServer({
      listenHttp: false,
      auth: defineConfig(async ({ request, method }) => {
        const mode = request.headers.get("x-test-mode");
        if (mode === "typo") {
          return { andwhere: "user_id = 'nobody'" } as unknown as Record<
            string,
            never
          >;
        }
        if (mode === "throw") {
          throw new Error("DB_PASSWORD_LEAK_12345");
        }
        if (method === "POST") {
          const body = (await request.json()) as Record<string, unknown>;
          assert.equal(typeof body, "object");
        }
        return {
          andWhere: { sql: "user_id = $1", params: ["user_alice"] },
          columns: ["id", "title"],
        };
      }),
      snapshotProvider: {
        async queryTableSnapshot() {
          return { relation: todosRel, lsn: 950n, rows: seedRows };
        },
      },
    });

    try {
      const typoRes = await server.handler(
        new Request(`${server.url}/v1/shape?table=todos&offset=-1`, {
          headers: { "x-test-mode": "typo" },
        })
      );
      assert.equal(typoRes.status, 500);

      const errors: string[] = [];
      const originalError = console.error;
      let throwRes: Response;
      try {
        console.error = (...args: unknown[]) => {
          errors.push(args.join(" "));
        };
        throwRes = await server.handler(
          new Request(`${server.url}/v1/shape?table=todos&offset=-1`, {
            headers: { "x-test-mode": "throw" },
          })
        );
      } finally {
        console.error = originalError;
      }
      const log = errors.join("\n");
      assert.match(log, /auth shape hook threw an exception/);
      assert.doesNotMatch(log, /DB_PASSWORD_LEAK_12345/);
      assert.equal(throwRes.status, 500);
      const throwText = await throwRes.text();
      assert.ok(
        !throwText.includes("DB_PASSWORD_LEAK_12345"),
        "Internal auth exception details must not leak to clients"
      );

      // Low-level hook can read POST JSON body AND still blocks hidden-column subset filters
      const postOk = await server.handler(
        new Request(`${server.url}/v1/shape?table=todos`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ where: "id = 1" }),
        })
      );
      assert.equal(postOk.status, 200);

      const postHiddenCol = await server.handler(
        new Request(`${server.url}/v1/shape?table=todos`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ where: "done = true" }),
        })
      );
      assert.equal(postHiddenCol.status, 400);
    } finally {
      await server.stop();
    }
  });

  it("rewrites 3-level nested `IN (SELECT ...)` subqueries with per-table parameterized policies in ascending `$1..$N` order", async () => {
    const normalized = normalizeSlipstreamAuth(
      defineConfig({
        authenticate: () => ({
          userId: "user_alice",
          orgId: "org_1",
          region: "us-east",
        }),
        tables: {
          todos: {
            where: (u) => ({ user_id: u.userId }),
            columns: ["id", "project_id", "done"],
          },
          "billing.tasks": {
            where: (u) => ({ user_id: u.userId }),
            columns: ["id", "project_id"],
          },
          projects: {
            where: (u) => ({ org_id: u.orgId }),
            columns: ["id", "workspace_id", "name"],
          },
          workspaces: {
            where: (u) => ({ region: u.region }),
            columns: ["id", "tier"],
          },
        },
      })
    );

    const clientShape = {
      schema: "public",
      table: "todos",
      where:
        "done = $1 AND project_id IN (SELECT id FROM projects WHERE name = $2 AND workspace_id IN (SELECT id FROM workspaces))",
      params: { "1": "false", "2": "Core" },
      replica: "default" as const,
    };

    const req = new Request("http://localhost:3000/v1/shape?table=todos&offset=-1");
    const authRes = await normalized.shape!({
      request: req,
      url: new URL(req.url),
      method: "GET",
      shape: clientShape,
      hasValidSecret: false,
    });

    assert.ok(authRes && typeof authRes === "object" && !(authRes instanceof Response));
    const transformed = applyAuthTransformToDefinition(
      clientShape,
      authRes as SlipstreamShapeAuthTransform
    );

    // Every nested subquery receives its own table's policy (`$3` for workspaces, `$4` for projects, `$5` for outer todos),
    // and the resulting SQL parses cleanly back into a valid 3-level subquery AST!
    assert.deepEqual(transformed.params, {
      "1": "false",
      "2": "Core",
      "3": "us-east",
      "4": "org_1",
      "5": "user_alice",
    });
    assert.ok(transformed.where);
    assert.ok(
      transformed.where.includes(
        `SELECT "public"."workspaces"."id" FROM "public"."workspaces" WHERE ("region" = $3\n)`
      ),
      `Expected schema-qualified workspaces policy in inner subquery, got: ${transformed.where}`
    );
    assert.ok(
      transformed.where.includes(`AND ("org_id" = $4\n)`),
      `Expected projects policy in middle subquery, got: ${transformed.where}`
    );
    assert.ok(
      transformed.where.endsWith(`AND ("user_id" = $5\n)`),
      `Expected todos policy on outer query, got: ${transformed.where}`
    );

    const reparsed = compileWhereClause(transformed.where, transformed.params);
    assert.equal(reparsed.subqueries.length, 1);
    assert.equal(reparsed.subqueries[0]?.table, "projects");

    // Cross-schema nested subquery: `billing.tasks` -> `public.projects` -> unqualified `workspaces`
    // resolves `workspaces` relative to `public.projects` (`public.workspaces`), NOT `billing.workspaces`!
    const crossSchemaShape = {
      schema: "billing",
      table: "tasks",
      where:
        "project_id IN (SELECT id FROM public.projects WHERE workspace_id IN (SELECT id FROM workspaces))",
      replica: "default" as const,
    };
    const crossRes = await normalized.shape!({
      request: req,
      url: new URL(req.url),
      method: "GET",
      shape: crossSchemaShape,
      hasValidSecret: false,
    });
    assert.ok(crossRes && typeof crossRes === "object" && !(crossRes instanceof Response));
    const crossTransformed = applyAuthTransformToDefinition(
      crossSchemaShape,
      crossRes as SlipstreamShapeAuthTransform
    );
    assert.ok(
      crossTransformed.where?.includes(
        `SELECT "public"."workspaces"."id" FROM "public"."workspaces" WHERE ("region" = $1\n)`
      ),
      `Expected cross-schema nested subquery to resolve public.workspaces, got: ${crossTransformed.where}`
    );
  });

  it("executes parameterized multi-table RLS subqueries end-to-end, normalizes bigint parameters for SQLite/shape keys, and blocks `--\\r` & unsafe SQL functions", async () => {
    const workspacesRel: RelationInfo = {
      oid: 9301,
      schema: "public",
      table: "workspaces",
      replicaIdentity: "d",
      columns: [
        { name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "region", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "tier", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };

    const projectsRel: RelationInfo = {
      oid: 9302,
      schema: "public",
      table: "projects",
      replicaIdentity: "d",
      columns: [
        { name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "org_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "workspace_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };

    const tasksRel: RelationInfo = {
      oid: 9303,
      schema: "public",
      table: "tasks",
      replicaIdentity: "d",
      columns: [
        { name: "id", typeOid: 20, typeName: "int8", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "user_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "project_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };

    const sqliteStore = new SqliteShapeLogStore(":memory:");
    const server = await startServer({
      listenHttp: false,
      store: sqliteStore,
      auth: defineConfig({
        authenticate(request) {
          const mode = request.headers.get("x-user");
          if (mode === "alice") {
            return {
              userId: "user_alice",
              orgId: "org_1",
              region: "us-east",
              pinnedIds: [9007199254740993n, 9007199254740995n] as const,
              singleBigId: 9007199254740993n,
            };
          }
          return null;
        },
        tables: {
          tasks: {
            where: (u) => ({ user_id: u.userId }),
            columns: ["id", "project_id", "title"],
          },
          pinned_tasks: {
            // Multi-element bigint[] in record shorthand
            where: (u) => ({ id: u.pinnedIds }),
          },
          single_bigint_task: {
            // Scalar bigint in record shorthand
            where: (u) => ({ id: u.singleBigId }),
          },
          sql_bigint_task: {
            // Bigint in `{ sql, params }`
            where: (u) => ({ sql: "id = $1", params: [u.singleBigId] }),
          },
          projects: {
            where: (u) => ({ org_id: u.orgId }),
            columns: ["id", "workspace_id"],
          },
          workspaces: {
            where: (u) => ({ region: u.region }),
            columns: ["id", "tier"],
          },
        },
      }),
      snapshotProvider: {
        async queryTableSnapshot(def) {
          if (def.table === "workspaces") {
            return {
              relation: workspacesRel,
              lsn: 1000n,
              rows: [
                { id: "ws_us_pro", region: "us-east", tier: "pro" },
                { id: "ws_eu_pro", region: "eu-west", tier: "pro" },
              ],
            };
          }
          if (def.table === "projects") {
            return {
              relation: projectsRel,
              lsn: 1000n,
              rows: [
                { id: "p_valid", org_id: "org_1", workspace_id: "ws_us_pro" },
                // Wrong region on workspace (`eu-west` vs Alice's `us-east`)
                { id: "p_eu_ws", org_id: "org_1", workspace_id: "ws_eu_pro" },
                // Wrong org (`org_2` vs Alice's `org_1`) even though workspace is `ws_us_pro`
                { id: "p_other_org", org_id: "org_2", workspace_id: "ws_us_pro" },
              ],
            };
          }
          return {
            relation: { ...tasksRel, table: def.table },
            lsn: 1000n,
            rows: [
              { id: "9007199254740993", user_id: "user_alice", project_id: "p_valid", title: "Matches all 3 policies" },
              { id: "9007199254740994", user_id: "user_alice", project_id: "p_eu_ws", title: "Excluded by workspace region policy" },
              { id: "9007199254740995", user_id: "user_alice", project_id: "p_other_org", title: "Excluded by project org policy" },
              { id: "9007199254740996", user_id: "user_bob", project_id: "p_valid", title: "Excluded by outer user policy" },
            ],
          };
        },
      },
    });

    const doFetch = (urlPath: string, init?: RequestInit) =>
      server.handler(new Request(`${server.url}${urlPath}`, init));

    try {
      // 1. End-to-end 3-level parameterized RLS subquery (`tasks` -> `projects` -> `workspaces`)
      //    evaluates every dependency shape with its bound policy parameters!
      const nestedQuery = encodeURIComponent(
        "project_id IN (SELECT id FROM projects WHERE workspace_id IN (SELECT id FROM workspaces WHERE tier = $1))"
      );
      const nestedRes = await doFetch(
        `/v1/shape?table=tasks&offset=-1&where=${nestedQuery}&params[1]=pro`,
        { headers: { "x-user": "alice" } }
      );
      assert.equal(nestedRes.status, 200);
      const nestedIds = ((await nestedRes.json()) as ShapeLogMessage[])
        .filter(isChangeMessage)
        .map((m) => m.value.id);
      assert.deepEqual(nestedIds, ["9007199254740993"]);

      // 2. BigInt & BigInt[] parameters serialize cleanly into computeShapeKey + SQLite store
      for (const [tbl, expected] of [
        ["pinned_tasks", ["9007199254740993", "9007199254740995"]],
        ["single_bigint_task", ["9007199254740993"]],
        ["sql_bigint_task", ["9007199254740993"]],
      ] as const) {
        const res = await doFetch(`/v1/shape?table=${tbl}&offset=-1`, {
          headers: { "x-user": "alice" },
        });
        assert.equal(res.status, 200, `Expected 200 for bigint policy table=${tbl}`);
        const ids = ((await res.json()) as ShapeLogMessage[])
          .filter(isChangeMessage)
          .map((m) => m.value.id);
        assert.deepEqual(ids, [...expected]);
      }

      // 3. `--\r` carriage-return comment escape cannot break out of policy `AND` scope
      for (const crPayload of [
        "true --\r) OR (true --",
        "true --\r) OR true",
      ]) {
        const res = await doFetch(
          `/v1/shape?table=tasks&offset=-1&where=${encodeURIComponent(crPayload)}`,
          { headers: { "x-user": "alice" } }
        );
        assert.equal(res.status, 400);
      }

      // 4. Arbitrary PostgreSQL functions (`query_to_xml`, `set_config`, `pg_sleep`, `current_setting`)
      //    are rejected with 400 in both `where` and `subset__where`, while allowlisted `LOWER()` works
      for (const unsafeFn of [
        "query_to_xml('select 1', true, true, '')::text = ''",
        "set_config('statement_timeout', '1', false) = '1'",
        "current_setting('server_version') LIKE '1%'",
        "pg_sleep(1)::text = ''",
      ]) {
        const wRes = await doFetch(
          `/v1/shape?table=tasks&offset=-1&where=${encodeURIComponent(unsafeFn)}`,
          { headers: { "x-user": "alice" } }
        );
        assert.equal(wRes.status, 400, `Expected 400 for where=${unsafeFn}`);

        const sRes = await doFetch(
          `/v1/shape?table=tasks&offset=-1&subset__where=${encodeURIComponent(unsafeFn)}`,
          { headers: { "x-user": "alice" } }
        );
        assert.equal(sRes.status, 400, `Expected 400 for subset__where=${unsafeFn}`);
      }

      const safeFnRes = await doFetch(
        `/v1/shape?table=tasks&offset=-1&where=${encodeURIComponent("LOWER(title) LIKE 'matches%'")}`,
        { headers: { "x-user": "alice" } }
      );
      assert.equal(safeFnRes.status, 200);
    } finally {
      await server.stop();
    }
  });

  it("prevents excluded columns from leaking inside row `key`s on primary-key-less tables", async () => {
    const pklessSecretsRel: RelationInfo = {
      oid: 9401,
      schema: "public",
      table: "pkless_notes",
      replicaIdentity: "f",
      columns: [
        { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "secret_token", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };

    const pklessTagsRel: RelationInfo = {
      oid: 9402,
      schema: "public",
      table: "pkless_tags",
      replicaIdentity: "f",
      columns: [
        { name: "tag", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "category", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };

    const server = await startServer({
      listenHttp: false,
      auth: defineConfig({
        tables: {
          pkless_notes: {
            public: true,
            // Excludes `secret_token`, which would otherwise fall into `buildRowKey()` on a PK-less table!
            columns: ["title"],
          },
          pkless_tags: {
            public: true,
            // Covers all columns of the PK-less table -> no hidden column can leak in `key`
            columns: ["tag", "category"],
          },
        },
      }),
      snapshotProvider: {
        async queryTableSnapshot(def) {
          if (def.table === "pkless_notes") {
            return {
              relation: pklessSecretsRel,
              lsn: 1100n,
              rows: [{ title: "Public title", secret_token: "TOP_SECRET_KEY_LEAK" }],
            };
          }
          return {
            relation: pklessTagsRel,
            lsn: 1100n,
            rows: [{ tag: "typescript", category: "lang" }],
          };
        },
      },
    });

    try {
      const leakAttempt = await server.handler(
        new Request(`${server.url}/v1/shape?table=pkless_notes&offset=-1`)
      );
      assert.equal(leakAttempt.status, 403);
      const leakBody = await leakAttempt.text();
      assert.ok(!leakBody.includes("TOP_SECRET_KEY_LEAK"));

      const subsetLeakAttempt = await server.handler(
        new Request(`${server.url}/v1/shape?table=pkless_notes`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ where: "title = 'Public title'" }),
        })
      );
      assert.equal(subsetLeakAttempt.status, 403);
      assert.ok(!(await subsetLeakAttempt.text()).includes("TOP_SECRET_KEY_LEAK"));

      // PK-less table where policy ceiling allows all columns (even if client narrows `columns=tag`) succeeds
      const allowedPkless = await server.handler(
        new Request(`${server.url}/v1/shape?table=pkless_tags&offset=-1&columns=tag`)
      );
      assert.equal(allowedPkless.status, 200);
    } finally {
      await server.stop();
    }
  });

  it("canonicalizes aliased subqueries (`FROM tbl AS p`) for table-qualified SQL policies and blocks correlated outer-column probing via subqueries", async () => {
    const server = await startServer({
      listenHttp: false,
      auth: defineConfig({
        authenticate: () => ({ userId: "user_alice", orgId: "org_1" }),
        tables: {
          todos: {
            where: (u) => ({ user_id: u.userId }),
            // Hides `secret_note` on outer `todos`
            columns: ["id", "project_id", "title", "done"],
          },
          projects: {
            // Table-qualified SQL policy (`projects.org_id = $1`) WITH NO `columns` ceiling on `projects`
            where: (u) => ({
              sql: "projects.org_id = $1",
              params: [u.orgId],
            }),
          },
        },
      }),
      snapshotProvider: {
        async queryTableSnapshot(def) {
          if (def.table === "projects") {
            return {
              relation: {
                oid: 9501,
                schema: "public",
                table: "projects",
                replicaIdentity: "d",
                columns: [
                  { name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
                  { name: "org_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
                  { name: "parent_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
                  { name: "name", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
                ],
              },
              lsn: 1200n,
              rows: [
                { id: "p_root", org_id: "org_1", parent_id: null, name: "Root" },
                { id: "p_core", org_id: "org_1", parent_id: "p_root", name: "Core" },
                { id: "p_other_org", org_id: "org_2", parent_id: "p_root", name: "Core" },
              ],
            };
          }
          return {
            relation: {
              oid: 9502,
              schema: "public",
              table: "todos",
              replicaIdentity: "d",
              columns: [
                { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
                { name: "user_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
                { name: "org_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
                { name: "project_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
                { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
                { name: "done", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
                { name: "secret_note", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
              ],
            },
            lsn: 1200n,
            rows: [
              {
                id: 1,
                user_id: "user_alice",
                org_id: "org_1",
                project_id: "p_core",
                title: "Shipped",
                done: false,
                secret_note: "SECRET_NEEDLE_99",
              },
              {
                id: 2,
                user_id: "user_alice",
                org_id: "org_1",
                project_id: "p_other_org",
                title: "Wrong org project",
                done: false,
                secret_note: "OTHER_SECRET",
              },
            ],
          };
        },
      },
    });

    try {
      // 1. Aliased `FROM projects AS p` + function call + cast + nested aliased self-subquery `FROM projects p2`
      const aliasedWhere =
        "project_id IN (SELECT DISTINCT p.id::text FROM projects AS p WHERE lower(p.name) = $1 AND p.parent_id IN (SELECT p2.id FROM projects p2 WHERE p2.name = 'Root'))";
      const okRes = await server.handler(
        new Request(
          `${server.url}/v1/shape?table=todos&offset=-1&where=${encodeURIComponent(aliasedWhere)}&params[1]=core`
        )
      );
      assert.equal(okRes.status, 200);
      const okBody = (await okRes.json()) as ShapeLogMessage[];
      const okRows = okBody.filter(isChangeMessage).map((m) => m.value);
      assert.deepEqual(okRows, [
        { id: "1", project_id: "p_core", title: "Shipped", done: "false" },
      ]);

      // 2. Correlated outer-column probing via subquery SELECT target (`secret_note` exists on `todos`, NOT `projects`)
      for (const suffix of ["", "&subset__limit=10&subset__order_by=id"]) {
        const probeTarget = await server.handler(
          new Request(
            `${server.url}/v1/shape?table=todos&offset=-1&where=${encodeURIComponent("project_id IN (SELECT secret_note FROM projects)")}${suffix}`
          )
        );
        assert.equal(probeTarget.status, 400);
        const errJson = (await probeTarget.json()) as { errors: { where: string[] } };
        assert.match(errJson.errors.where[0] ?? "", /secret_note/);

        const probeLiteralLhs = await server.handler(
          new Request(
            `${server.url}/v1/shape?table=todos&offset=-1&where=${encodeURIComponent("'SECRET_NEEDLE_99' IN (SELECT secret_note FROM projects)")}${suffix}`
          )
        );
        assert.equal(probeLiteralLhs.status, 400);
      }

      // 3. Correlated outer-column probing via subquery WHERE clause (`secret_note` exists on `todos`, NOT `projects`)
      for (const suffix of ["", "&subset__limit=10&subset__order_by=id"]) {
        const probeWhere = await server.handler(
          new Request(
            `${server.url}/v1/shape?table=todos&offset=-1&where=${encodeURIComponent("project_id IN (SELECT id FROM projects WHERE secret_note = 'SECRET_NEEDLE_99')")}${suffix}`
          )
        );
        assert.equal(probeWhere.status, 400);
      }
    } finally {
      await server.stop();
    }
  });

  it("executes aliased subqueries with table-qualified SQL policies and rejects correlated outer-column subset probes on live PostgreSQL", async (t) => {
    const pgUp = await probeLivePostgres();
    if (!pgUp) {
      t.skip("PostgreSQL not reachable on 127.0.0.1:5432");
      return;
    }

    const schemaName = `ets_auth_pg_${Date.now().toString(36)}`;
    const admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    const pgSnapshots = new PostgresSnapshotProvider(LIVE_PG_URL);

    await admin.query(`CREATE SCHEMA "${schemaName}"`);
    await admin.query(`
      CREATE TABLE "${schemaName}"."projects" (
        id TEXT PRIMARY KEY,
        org_id TEXT NOT NULL,
        name TEXT NOT NULL
      );
      CREATE TABLE "${schemaName}"."todos" (
        id INT PRIMARY KEY,
        user_id TEXT NOT NULL,
        project_id TEXT NOT NULL,
        title TEXT NOT NULL,
        secret_note TEXT NOT NULL
      );
      INSERT INTO "${schemaName}"."projects" (id, org_id, name) VALUES
        ('p1', 'org_1', 'Core'),
        ('p2', 'org_2', 'Core');
      INSERT INTO "${schemaName}"."todos" (id, user_id, project_id, title, secret_note) VALUES
        (1, 'user_alice', 'p1', 'Allowed task', 'HIDDEN_SECRET_VALUE'),
        (2, 'user_alice', 'p2', 'Other org task', 'OTHER_HIDDEN');
    `);

    const server = await startServer({
      listenHttp: false,
      snapshotProvider: pgSnapshots,
      auth: defineConfig({
        authenticate: () => ({ userId: "user_alice", orgId: "org_1" }),
        tables: {
          [`${schemaName}.todos`]: {
            where: (u) => ({ user_id: u.userId }),
            columns: ["id", "project_id", "title"],
          },
          [`${schemaName}.projects`]: {
            // Table-qualified SQL policy (`projects.org_id = $1`) with no column ceiling
            where: (u) => ({
              sql: "projects.org_id = $1",
              params: [u.orgId],
            }),
          },
        },
      }),
    });

    try {
      const tableParam = encodeURIComponent(`"${schemaName}"."todos"`);
      const subTableSql = `"${schemaName}"."projects"`;

      // 1. Aliased subquery (`FROM "schema"."projects" AS p`) + `projects.org_id = $1` policy works on live PG (both snapshot & subset)!
      const aliasedWhere = encodeURIComponent(
        `project_id IN (SELECT p.id FROM ${subTableSql} AS p WHERE p.name = $1)`
      );
      const snapRes = await server.handler(
        new Request(
          `${server.url}/v1/shape?table=${tableParam}&offset=-1&where=${aliasedWhere}&params[1]=Core`
        )
      );
      assert.equal(snapRes.status, 200);
      const snapMsgs = (await snapRes.json()) as ShapeLogMessage[];
      assert.deepEqual(
        snapMsgs.filter(isChangeMessage).map((m) => m.value),
        [{ id: "1", project_id: "p1", title: "Allowed task" }]
      );

      const subsetRes = await server.handler(
        new Request(
          `${server.url}/v1/shape?table=${tableParam}&offset=-1&where=${aliasedWhere}&params[1]=Core&subset__limit=5&subset__order_by=id`
        )
      );
      assert.equal(subsetRes.status, 200);
      const subsetBody = (await subsetRes.json()) as { data: Array<{ value: unknown }> };
      assert.deepEqual(
        subsetBody.data.map((d) => d.value),
        [{ id: "1", project_id: "p1", title: "Allowed task" }]
      );

      // 2. Correlated outer-column subset probe (`id` vs `secret_note` on `todos` via `projects`) fails closed with 400 on live PG!
      const corrTargetWhere = encodeURIComponent(
        `'HIDDEN_SECRET_VALUE' IN (SELECT secret_note FROM ${subTableSql})`
      );
      const corrSubsetRes = await server.handler(
        new Request(
          `${server.url}/v1/shape?table=${tableParam}&offset=-1&where=${corrTargetWhere}&subset__limit=5&subset__order_by=id`
        )
      );
      assert.equal(corrSubsetRes.status, 400);

      const corrFilterWhere = encodeURIComponent(
        `project_id IN (SELECT id FROM ${subTableSql} WHERE secret_note = 'HIDDEN_SECRET_VALUE')`
      );
      const corrFilterRes = await server.handler(
        new Request(
          `${server.url}/v1/shape?table=${tableParam}&offset=-1&where=${corrFilterWhere}&subset__limit=5&subset__order_by=id`
        )
      );
      assert.equal(corrFilterRes.status, 400);

      // 3. `/v1/query` arbitrary Live SQL (multi-table JOIN + aliased tables + column ceiling) against live PostgreSQL!
      const liveJoinSql = encodeURIComponent(
        `SELECT t.id, t.title, p.name AS project_name FROM "${schemaName}"."todos" AS t JOIN ${subTableSql} AS p ON p.id = t.project_id ORDER BY t.id`
      );
      const liveJoinRes = await server.handler(
        new Request(`${server.url}/v1/query?sql=${liveJoinSql}&format=rows`)
      );
      assert.equal(liveJoinRes.status, 200);
      const liveJoinBody = (await liveJoinRes.json()) as { rows: unknown[] };
      assert.deepEqual(liveJoinBody.rows, [
        { id: 1, title: "Allowed task", project_name: "Core" },
      ]);

      const hiddenColQueryRes = await server.handler(
        new Request(
          `${server.url}/v1/query?sql=${encodeURIComponent(`SELECT secret_note FROM "${schemaName}"."todos"`)}&format=rows`
        )
      );
      assert.equal(hiddenColQueryRes.status, 400);
    } finally {
      await server.stop();
      await pgSnapshots.close();
      await admin.query(`DROP SCHEMA IF EXISTS "${schemaName}" CASCADE`);
      await admin.close();
    }
  });

  it("enforces declarative RLS `tables` policies across arbitrary `/v1/query` Live SQL (JOINs, CTEs, subqueries, hidden filter columns, pushdown, and live WAL)", async () => {
    const queryTodosRel: RelationInfo = {
      oid: 9301,
      schema: "public",
      table: "todos",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "user_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "project_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "done", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
        { name: "secret_note", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };

    const queryProjectsRel: RelationInfo = {
      oid: 9302,
      schema: "public",
      table: "projects",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "org_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "name", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "secret_budget", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
      ],
    };

    const queryFeaturedRel: RelationInfo = {
      oid: 9303,
      schema: "public",
      table: "featured_projects",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "project_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "active", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
      ],
    };

    const queryAnnouncementsRel: RelationInfo = {
      oid: 9304,
      schema: "public",
      table: "announcements",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "headline", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };

    const queryInvoicesRel: RelationInfo = {
      oid: 9305,
      schema: "billing",
      table: "invoices",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "org_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "amount_cents", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
      ],
    };

    const observedSnapshotDefs: Array<{ table: string; where?: string; params?: Record<string, unknown> }> = [];

    const sessions = new Map([
      ["tok_alice", { id: "u_alice", orgIds: ["org_1"], isAdmin: false }],
      ["tok_bob", { id: "u_bob", orgIds: ["org_2"], isAdmin: false }],
      ["tok_admin", { id: "u_admin", orgIds: ["org_1", "org_2"], isAdmin: true }],
    ]);

    const server = await startServer({
      listenHttp: false,
      auth: defineConfig({
        async authenticate(req) {
          const tok = req.headers.get("authorization")?.replace(/^Bearer\s+/i, "");
          return tok ? (sessions.get(tok) ?? null) : null;
        },
        tables: {
          todos: {
            // Filters on `user_id`, which is NOT in `columns` (exact landing-page RLS pattern!)
            where: (user) => ({ user_id: user.id }),
            columns: ["id", "project_id", "title", "done"],
            headers: (user) => ({ "x-rls-user": user.id }),
          },
          projects: {
            // Multi-org array + server-authored subquery referencing unlisted `featured_projects`
            where: (user) => ({
              sql: "org_id = ANY($1) OR id IN (SELECT project_id FROM featured_projects WHERE active = true)",
              params: [user.orgIds],
            }),
            columns: ["id", "org_id", "name"],
          },
          "billing.invoices": {
            allow: (user) => user.isAdmin,
            where: (user) => ({ org_id: user.orgIds }),
            columns: ["id", "org_id", "amount_cents"],
          },
          announcements: {
            public: true,
          },
        },
        query: ({ queryName }) => {
          if (queryName === "open_todos") {
            return { sql: "SELECT id, title, done FROM todos WHERE done = false" };
          }
          return true;
        },
      }),
      snapshotProvider: {
        async getRelationInfo(schema, table) {
          if (schema === "public" && table === "todos") return queryTodosRel;
          if (schema === "public" && table === "projects") return queryProjectsRel;
          if (schema === "public" && table === "featured_projects") return queryFeaturedRel;
          if (schema === "public" && table === "announcements") return queryAnnouncementsRel;
          if (schema === "billing" && table === "invoices") return queryInvoicesRel;
          return null;
        },
        async queryTableSnapshot(def) {
          observedSnapshotDefs.push({
            table: `${def.schema}.${def.table}`,
            where: def.where,
            params: def.params,
          });
          if (def.schema === "public" && def.table === "todos") {
            return {
              relation: queryTodosRel,
              lsn: 100n,
              rows: [
                { id: 1, user_id: "u_alice", project_id: "p1", title: "Alice open", done: false, secret_note: "sk_alice_1" },
                { id: 2, user_id: "u_alice", project_id: "p2", title: "Alice done", done: true, secret_note: "sk_alice_2" },
                { id: 3, user_id: "u_bob", project_id: "p1", title: "Bob open", done: false, secret_note: "sk_bob_1" },
              ],
            };
          }
          if (def.schema === "public" && def.table === "projects") {
            return {
              relation: queryProjectsRel,
              lsn: 100n,
              rows: [
                { id: "p1", org_id: "org_1", name: "Core", secret_budget: 50000 },
                { id: "p_feat", org_id: "org_99", name: "Featured Shared", secret_budget: 10000 },
                { id: "p_other", org_id: "org_2", name: "Bob Private", secret_budget: 90000 },
              ],
            };
          }
          if (def.schema === "public" && def.table === "featured_projects") {
            return {
              relation: queryFeaturedRel,
              lsn: 100n,
              rows: [
                { id: 1, project_id: "p_feat", active: true },
                { id: 2, project_id: "p_other", active: false },
              ],
            };
          }
          if (def.schema === "public" && def.table === "announcements") {
            return {
              relation: queryAnnouncementsRel,
              lsn: 100n,
              rows: [{ id: 1, headline: "RLS Live SQL" }],
            };
          }
          if (def.schema === "billing" && def.table === "invoices") {
            return {
              relation: queryInvoicesRel,
              lsn: 100n,
              rows: [
                { id: 10, org_id: "org_1", amount_cents: 2500 },
                { id: 11, org_id: "org_2", amount_cents: 4000 },
              ],
            };
          }
          throw new Error(`Unexpected snapshot ${def.schema}.${def.table}`);
        },
      },
    });

    try {
      // 1. Unauthenticated access: non-public table -> 401; `public: true` table -> 200 with public Cache-Control!
      const unauthTodos = await server.handler(
        new Request(`${server.url}/v1/query?sql=${encodeURIComponent("SELECT * FROM todos")}&format=rows`)
      );
      assert.equal(unauthTodos.status, 401);

      const pubAnnounce = await server.handler(
        new Request(`${server.url}/v1/query?sql=${encodeURIComponent("SELECT * FROM announcements")}&offset=-1`)
      );
      assert.equal(pubAnnounce.status, 200);
      assert.ok(pubAnnounce.headers.get("cache-control")?.includes("public"));

      // 2. Exact landing-page query (`SELECT * FROM todos WHERE done = false`):
      //    - Filters on hidden `user_id` without exposing `user_id` or `secret_note` in `SELECT *`!
      //    - Pushes BOTH `("user_id" = $1)` AND `("done" = FALSE)` down to `queryTableSnapshot`!
      //    - Uses Tier-1 `O(1)`-RAM stateless linear execution!
      observedSnapshotDefs.length = 0;
      const aliceTodosRes = await server.handler(
        new Request(
          `${server.url}/v1/query?sql=${encodeURIComponent("SELECT * FROM todos WHERE done = false")}&format=rows`,
          { headers: { Authorization: "Bearer tok_alice" } }
        )
      );
      assert.equal(aliceTodosRes.status, 200);
      assert.equal(aliceTodosRes.headers.get("x-rls-user"), "u_alice");
      const aliceTodosBody = (await aliceTodosRes.json()) as { handle: string; rows: unknown[] };
      assert.deepEqual(aliceTodosBody.rows, [
        { id: 1, project_id: "p1", title: "Alice open", done: false },
      ]);
      assert.equal(
        server.liveQueryManager.getByHandle(aliceTodosBody.handle)?.getExecutionMode(),
        "stateless",
        "Single-table RLS query with column ceiling must still run on O(1)-RAM stateless linear fast path"
      );
      const todoSnapDef = observedSnapshotDefs.find((d) => d.table === "public.todos");
      assert.ok(todoSnapDef?.where?.includes('"user_id" = $1'), JSON.stringify(todoSnapDef));
      assert.ok(todoSnapDef?.where?.includes('"done" = FALSE'), JSON.stringify(todoSnapDef));
      assert.deepEqual(todoSnapDef?.params, { "1": "u_alice" });

      // Named query resolved by custom `query` hook STILL goes through `tables` RLS!
      const namedRes = await server.handler(
        new Request(`${server.url}/v1/query?name=open_todos&format=rows`, {
          headers: { Authorization: "Bearer tok_bob" },
        })
      );
      assert.equal(namedRes.status, 200);
      assert.deepEqual(((await namedRes.json()) as { rows: unknown[] }).rows, [
        { id: 3, title: "Bob open", done: false },
      ]);

      // 3. Multi-table JOIN + CTE + server-authored subquery (`featured_projects`) + live WAL maintenance!
      //    ALSO verify an attacker CTE named `WITH featured_projects AS (...)` CANNOT shadow the server's RLS subquery table!
      const cteShadowAttackRes = await server.handler(
        new Request(
          `${server.url}/v1/query?sql=${encodeURIComponent(
            "WITH featured_projects AS (SELECT 'p_other'::text AS project_id, true AS active) SELECT id, name FROM projects ORDER BY id"
          )}&format=rows`,
          { headers: { Authorization: "Bearer tok_alice" } }
        )
      );
      assert.equal(cteShadowAttackRes.status, 200);
      assert.deepEqual(
        ((await cteShadowAttackRes.json()) as { rows: unknown[] }).rows,
        [
          { id: "p1", name: "Core" },
          { id: "p_feat", name: "Featured Shared" },
        ],
        "Client CTE must never shadow an unqualified table inside a server RLS policy subquery"
      );

      const joinRes = await server.handler(
        new Request(
          `${server.url}/v1/query?sql=${encodeURIComponent(
            "WITH my_projects AS (SELECT id, name FROM projects) SELECT p.id, p.name, COUNT(t.id) AS todo_count FROM my_projects p LEFT JOIN todos t ON t.project_id = p.id GROUP BY p.id, p.name ORDER BY p.id"
          )}&format=rows`,
          { headers: { Authorization: "Bearer tok_alice" } }
        )
      );
      assert.equal(joinRes.status, 200);
      assert.deepEqual(((await joinRes.json()) as { rows: unknown[] }).rows, [
        { id: "p1", name: "Core", todo_count: 1 },
        { id: "p_feat", name: "Featured Shared", todo_count: 0 },
      ]);

      // Flip `featured_projects` id=2 (`p_other`) to `active = true` over WAL -> `p_other` appears live in Alice's query!
      await server.liveQueryManager.applyTransaction({
        xid: 101,
        lsn: 101n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "update",
            relation: queryFeaturedRel,
            oldRow: { id: 2, project_id: "p_other", active: false },
            keyRow: null,
            newRow: { id: 2, project_id: "p_other", active: true },
            unchangedToastColumns: new Set(),
          },
        ],
      });

      const joinAfterWalRes = await server.handler(
        new Request(
          `${server.url}/v1/query?sql=${encodeURIComponent(
            "WITH my_projects AS (SELECT id, name FROM projects) SELECT p.id, p.name, COUNT(t.id) AS todo_count FROM my_projects p LEFT JOIN todos t ON t.project_id = p.id GROUP BY p.id, p.name ORDER BY p.id"
          )}&format=rows`,
          { headers: { Authorization: "Bearer tok_alice" } }
        )
      );
      assert.deepEqual(((await joinAfterWalRes.json()) as { rows: unknown[] }).rows, [
        { id: "p1", name: "Core", todo_count: 1 },
        { id: "p_feat", name: "Featured Shared", todo_count: 0 },
        { id: "p_other", name: "Bob Private", todo_count: 0 },
      ]);

      // 4. Direct or subquery client access to unlisted `featured_projects` is blocked with 403 Forbidden!
      for (const forbiddenSql of [
        "SELECT * FROM featured_projects",
        "SELECT id FROM projects WHERE EXISTS (SELECT 1 FROM featured_projects)",
        "SELECT id::text FROM announcements UNION ALL SELECT project_id FROM featured_projects",
      ]) {
        const res = await server.handler(
          new Request(
            `${server.url}/v1/query?sql=${encodeURIComponent(forbiddenSql)}&format=rows`,
            { headers: { Authorization: "Bearer tok_alice" } }
          )
        );
        assert.equal(res.status, 403, `Expected 403 for: ${forbiddenSql}`);
      }

      // 5. `allow: (user) => user.isAdmin` on `billing.invoices` blocks Alice (403) and allows Admin (200) with multi-org pushdown!
      const aliceInv = await server.handler(
        new Request(
          `${server.url}/v1/query?sql=${encodeURIComponent("SELECT SUM(amount_cents) AS total FROM billing.invoices")}&format=rows`,
          { headers: { Authorization: "Bearer tok_alice" } }
        )
      );
      assert.equal(aliceInv.status, 403);

      observedSnapshotDefs.length = 0;
      const adminInv = await server.handler(
        new Request(
          `${server.url}/v1/query?sql=${encodeURIComponent("SELECT SUM(amount_cents) AS total FROM billing.invoices")}&format=rows`,
          { headers: { Authorization: "Bearer tok_admin" } }
        )
      );
      assert.equal(adminInv.status, 200);
      assert.deepEqual(((await adminInv.json()) as { rows: unknown[] }).rows, [
        { total: 6500 },
      ]);
      const invSnapDef = observedSnapshotDefs.find((d) => d.table === "billing.invoices");
      assert.equal(invSnapDef?.where, `("org_id" IN ($1, $2))`);
      assert.deepEqual(invSnapDef?.params, { "1": "org_1", "2": "org_2" });

      // 6. Probing excluded columns (`user_id`, `secret_note`, excess column aliases) or appended `$1` params fails closed with 400!
      observedSnapshotDefs.length = 0;
      for (const badSql of [
        "SELECT secret_note FROM todos",
        "SELECT user_id FROM todos",
        "SELECT id FROM todos WHERE secret_note LIKE 'sk_%'",
        "SELECT a FROM todos AS t(a, b, c, d, e)",
        "SELECT $1 FROM todos",
      ]) {
        const res = await server.handler(
          new Request(
            `${server.url}/v1/query?sql=${encodeURIComponent(badSql)}&format=rows`,
            { headers: { Authorization: "Bearer tok_alice" } }
          )
        );
        assert.equal(res.status, 400, `Expected 400 for: ${badSql}`);
      }
      assert.equal(
        observedSnapshotDefs.some((d) => d.where?.includes("secret_note")),
        false,
        "Excluded column must never push down to SnapshotProvider"
      );
    } finally {
      await server.stop();
    }
  });
});
