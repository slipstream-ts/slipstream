import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { pathToFileURL } from "node:url";
import { SHAPE_HANDLE_HEADER } from "../src/http/headers.ts";
import {
  defineAuth,
  discoverAuthFilePath,
  shiftSqlPositionalParams,
} from "../src/http/auth.ts";
import { startElectricServer } from "../src/http/server.ts";
import {
  isChangeMessage,
  type RelationInfo,
  type ShapeLogMessage,
} from "../src/types.ts";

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

describe("In-Process Auth & Row Scoping (`electric.auth.ts`)", () => {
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

    const server = await startElectricServer({
      listenHttp: false,
      secret: "backend_admin_secret",
      auth: defineAuth({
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
      assert.equal(whoami.headers.get("access-control-allow-origin"), "*");
      assert.deepEqual(await whoami.json(), { ok: true });

      // 2. Missing / invalid Clerk token returns 401 with CORS headers intact
      const unauth = await doFetch(`${server.url}/v1/shape?table=todos&offset=-1`);
      assert.equal(unauth.status, 401);
      assert.equal(unauth.headers.get("access-control-allow-origin"), "*");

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

      // 7. Client DELETE without ELECTRIC_SECRET is blocked (403), while backend admin secret succeeds (202)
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

  it("auto-discovers and dynamically loads an external `electric.auth.ts` module", async () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "electric-auth-test-"));
    const indexImportHref = pathToFileURL(
      path.resolve(import.meta.dirname, "../src/index.ts")
    ).href;
    const authFilePath = path.join(tmpDir, "electric.auth.ts");

    writeFileSync(
      authFilePath,
      `import { defineAuth } from ${JSON.stringify(indexImportHref)};
export default defineAuth(async ({ request }) => {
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

    try {
      const discovered = discoverAuthFilePath(undefined, tmpDir);
      assert.equal(discovered, authFilePath);

      const server = await startElectricServer({
        listenHttp: false,
        authFile: discovered!,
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
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("restricts CORS origins and enables credentials when corsOrigin is configured", async () => {
    const server = await startElectricServer({
      listenHttp: false,
      corsOrigin: "https://app.example.com, http://localhost:3000",
      auth: defineAuth(async () => ({})),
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
    const server = await startElectricServer({
      listenHttp: false,
      auth: defineAuth(async ({ shape }) => {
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
});
