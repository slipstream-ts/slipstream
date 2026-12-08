import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { defineAuth } from "../src/http/auth.ts";
import { startElectricServer } from "../src/http/server.ts";
import {
  isChangeMessage,
  type RelationInfo,
  type ShapeLogMessage,
} from "../src/types.ts";

/**
 * The auth file and CORS allowlist are covered through the Web `Request` handler in
 * `auth.test.ts`. These tests run the same features through the `node:http` server,
 * which answers preflights, health checks and body limits itself and sends shape
 * responses without building a Web `Response`.
 */

const todosRel: RelationInfo = {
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
  ],
};

// Enough rows that the JSON body passes the 1 KB gzip threshold.
const seedRows = Array.from({ length: 60 }, (_, i) => ({
  id: String(i + 1),
  user_id: i % 2 === 0 ? "user_alice" : "user_bob",
  title: `todo number ${i + 1} with some padding text`,
}));

const ALLOWED_ORIGIN = "https://app.example.com";

async function startServer() {
  const tokens = new Map([
    ["tok_alice", "user_alice"],
    ["tok_bob", "user_bob"],
  ]);
  return startElectricServer({
    port: 0,
    corsOrigin: `${ALLOWED_ORIGIN}, http://localhost:3000`,
    auth: defineAuth({
      async shape({ request }) {
        const bearer = request.headers
          .get("authorization")
          ?.replace(/^Bearer\s+/i, "");
        const userId = bearer ? tokens.get(bearer) : undefined;
        if (!userId) {
          return Response.json({ error: "Invalid token" }, { status: 401 });
        }
        return {
          andWhere: { sql: "user_id = $1", params: [userId] },
          headers: { "X-Authenticated-User": userId },
        };
      },
    }),
    snapshotProvider: {
      async queryTableSnapshot() {
        return { relation: todosRel, lsn: 900n, rows: seedRows };
      },
    },
  });
}

describe("auth file and CORS allowlist over node:http", () => {
  it("scopes rows, adds auth headers, and keeps both Vary values on gzipped responses", async () => {
    const server = await startServer();
    try {
      const res = await fetch(`${server.url}/v1/shape?table=todos&offset=-1`, {
        headers: {
          origin: ALLOWED_ORIGIN,
          authorization: "Bearer tok_alice",
          "accept-encoding": "gzip",
        },
      });
      assert.equal(res.status, 200);
      assert.equal(res.headers.get("access-control-allow-origin"), ALLOWED_ORIGIN);
      assert.equal(res.headers.get("access-control-allow-credentials"), "true");
      assert.equal(res.headers.get("x-authenticated-user"), "user_alice");
      const vary = (res.headers.get("vary") ?? "").toLowerCase();
      assert.ok(vary.includes("origin"), `Vary should list Origin, got "${vary}"`);
      assert.ok(
        vary.includes("accept-encoding"),
        `Vary should list Accept-Encoding, got "${vary}"`
      );
      // An auth file makes responses private unless a shape opts into public caching.
      assert.match(res.headers.get("cache-control") ?? "", /private/);

      const messages = (await res.json()) as ShapeLogMessage[];
      const rows = messages.filter(isChangeMessage);
      assert.equal(rows.length, 30);
      assert.ok(rows.every((m) => m.value.user_id === "user_alice"));
    } finally {
      await server.stop();
    }
  });

  it("does not echo origins that are not on the allowlist", async () => {
    const server = await startServer();
    try {
      const res = await fetch(`${server.url}/v1/shape?table=todos&offset=-1`, {
        headers: {
          origin: "https://evil.example.com",
          authorization: "Bearer tok_bob",
        },
      });
      assert.equal(res.status, 200);
      assert.equal(res.headers.get("access-control-allow-origin"), null);
      assert.equal(res.headers.get("access-control-allow-credentials"), null);
      assert.ok((res.headers.get("vary") ?? "").toLowerCase().includes("origin"));
      await res.arrayBuffer();
    } finally {
      await server.stop();
    }
  });

  it("answers preflights and health checks with per-origin CORS headers", async () => {
    const server = await startServer();
    try {
      const preflight = await fetch(`${server.url}/v1/shape?table=todos`, {
        method: "OPTIONS",
        headers: { origin: ALLOWED_ORIGIN },
      });
      assert.equal(preflight.status, 204);
      assert.equal(
        preflight.headers.get("access-control-allow-origin"),
        ALLOWED_ORIGIN
      );
      assert.ok((preflight.headers.get("vary") ?? "").includes("Origin"));

      const blocked = await fetch(`${server.url}/v1/shape?table=todos`, {
        method: "OPTIONS",
        headers: { origin: "https://evil.example.com" },
      });
      assert.equal(blocked.status, 204);
      assert.equal(blocked.headers.get("access-control-allow-origin"), null);

      const health = await fetch(`${server.url}/v1/health`, {
        headers: { origin: ALLOWED_ORIGIN },
      });
      assert.equal(health.status, 200);
      assert.equal(health.headers.get("access-control-allow-origin"), ALLOWED_ORIGIN);
      await health.arrayBuffer();
    } finally {
      await server.stop();
    }
  });

  it("returns the auth hook's own response, with CORS headers, when it rejects", async () => {
    const server = await startServer();
    try {
      const res = await fetch(`${server.url}/v1/shape?table=todos&offset=-1`, {
        headers: { origin: ALLOWED_ORIGIN, authorization: "Bearer nope" },
      });
      assert.equal(res.status, 401);
      assert.deepEqual(await res.json(), { error: "Invalid token" });
      assert.equal(res.headers.get("access-control-allow-origin"), ALLOWED_ORIGIN);
    } finally {
      await server.stop();
    }
  });

  it("passes POST subset requests through the auth hook", async () => {
    const server = await startServer();
    try {
      const res = await fetch(`${server.url}/v1/shape?table=todos&offset=-1`, {
        method: "POST",
        headers: {
          origin: ALLOWED_ORIGIN,
          authorization: "Bearer tok_bob",
          "content-type": "application/json",
        },
        body: JSON.stringify({ where: "id = ANY($1)", params: { 1: [1, 2, 3, 4] } }),
      });
      assert.equal(res.status, 200);
      assert.equal(res.headers.get("x-authenticated-user"), "user_bob");
      const payload = (await res.json()) as {
        data: Array<{ value: { id: string; user_id: string } }>;
      };
      // Rows 2 and 4 belong to bob; 1 and 3 are alice's and must be filtered out.
      assert.deepEqual(
        payload.data.map((m) => m.value.id).sort(),
        ["2", "4"]
      );
    } finally {
      await server.stop();
    }
  });

  it("rejects an oversized body with 413 and per-origin CORS headers", async () => {
    const server = await startServer();
    try {
      const res = await fetch(`${server.url}/v1/shape?table=todos&offset=-1`, {
        method: "POST",
        headers: {
          origin: ALLOWED_ORIGIN,
          authorization: "Bearer tok_bob",
          "content-type": "application/json",
        },
        body: JSON.stringify({ where: "title = $1", params: { 1: "x".repeat(1_100_000) } }),
      });
      assert.equal(res.status, 413);
      assert.equal(res.headers.get("access-control-allow-origin"), ALLOWED_ORIGIN);
      await res.arrayBuffer().catch(() => {});
    } finally {
      await server.stop();
    }
  });
});
