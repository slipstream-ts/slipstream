import assert from "node:assert/strict";
import http2 from "node:http2";
import { describe, it } from "node:test";
import zlib from "node:zlib";
import { defineAuth } from "../src/http/auth.ts";
import {
  CHUNK_LAST_OFFSET_HEADER,
  SHAPE_HANDLE_HEADER,
} from "../src/http/headers.ts";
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

function h2Request(
  session: http2.ClientHttp2Session,
  headers: http2.OutgoingHttpHeaders,
  body?: string
): Promise<{ status: number; headers: http2.IncomingHttpHeaders; body: Buffer }> {
  return new Promise((resolve, reject) => {
    const req = session.request(headers);
    let resHeaders: http2.IncomingHttpHeaders = {};
    const chunks: Buffer[] = [];
    req.on("response", (h) => {
      resHeaders = h;
    });
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () =>
      resolve({
        status: Number(resHeaders[":status"] ?? 0),
        headers: resHeaders,
        body: Buffer.concat(chunks),
      })
    );
    req.on("error", reject);
    // The server may answer and reset the stream before the whole body is sent.
    req.on("close", () => {
      if (resHeaders[":status"] !== undefined) {
        resolve({
          status: Number(resHeaders[":status"]),
          headers: resHeaders,
          body: Buffer.concat(chunks),
        });
      }
    });
    req.end(body);
  });
}

/**
 * The same features over HTTP/2 (cleartext prior knowledge on the same port), which
 * shares the request pipeline but has no `Host` or connection headers.
 */
describe("auth file, CORS allowlist, body limit and drain over HTTP/2", () => {
  it("scopes rows and keeps per-origin CORS and both Vary values on gzipped responses", async () => {
    const server = await startServer();
    const session = http2.connect(server.url);
    try {
      const res = await h2Request(session, {
        ":method": "GET",
        ":path": "/v1/shape?table=todos&offset=-1",
        origin: ALLOWED_ORIGIN,
        authorization: "Bearer tok_alice",
        "accept-encoding": "gzip",
      });
      assert.equal(res.status, 200);
      assert.equal(res.headers["access-control-allow-origin"], ALLOWED_ORIGIN);
      assert.equal(res.headers["x-authenticated-user"], "user_alice");
      assert.equal(res.headers["content-encoding"], "gzip");
      const vary = String(res.headers["vary"] ?? "").toLowerCase();
      assert.ok(vary.includes("origin") && vary.includes("accept-encoding"), vary);
      assert.equal(res.headers["connection"], undefined);

      const messages = JSON.parse(
        zlib.gunzipSync(res.body).toString("utf8")
      ) as ShapeLogMessage[];
      const rows = messages.filter(isChangeMessage);
      assert.equal(rows.length, 30);
      assert.ok(rows.every((m) => m.value.user_id === "user_alice"));

      const rejected = await h2Request(session, {
        ":method": "GET",
        ":path": "/v1/shape?table=todos&offset=-1",
        origin: ALLOWED_ORIGIN,
        authorization: "Bearer nope",
      });
      assert.equal(rejected.status, 401);
      assert.deepEqual(JSON.parse(rejected.body.toString("utf8")), {
        error: "Invalid token",
      });
      assert.equal(rejected.headers["access-control-allow-origin"], ALLOWED_ORIGIN);
    } finally {
      session.close();
      await server.stop();
    }
  });

  it("answers an oversized body with 413 and keeps the session usable", async () => {
    const server = await startServer();
    const session = http2.connect(server.url);
    try {
      const res = await h2Request(
        session,
        {
          ":method": "POST",
          ":path": "/v1/shape?table=todos&offset=-1",
          origin: ALLOWED_ORIGIN,
          authorization: "Bearer tok_bob",
          "content-type": "application/json",
        },
        JSON.stringify({ where: "title = $1", params: { 1: "x".repeat(1_100_000) } })
      );
      assert.equal(res.status, 413);
      assert.equal(res.headers["access-control-allow-origin"], ALLOWED_ORIGIN);

      const health = await h2Request(session, {
        ":method": "GET",
        ":path": "/v1/health",
      });
      assert.equal(health.status, 200);
    } finally {
      session.close();
      await server.stop();
    }
  });

  it("serves the dashboard and its API over HTTP/2", async () => {
    const server = await startElectricServer({
      port: 0,
      secret: "s3cret",
      snapshotProvider: {
        async queryTableSnapshot() {
          return { relation: todosRel, lsn: 900n, rows: seedRows };
        },
      },
    });
    const session = http2.connect(server.url);
    try {
      const page = await h2Request(session, { ":method": "GET", ":path": "/dashboard" });
      assert.equal(page.status, 200);
      assert.match(String(page.headers["content-type"]), /text\/html/);

      const denied = await h2Request(session, {
        ":method": "GET",
        ":path": "/dashboard/api/stats",
      });
      assert.equal(denied.status, 401);

      const stats = await h2Request(session, {
        ":method": "GET",
        ":path": "/dashboard/api/stats",
        authorization: "Bearer s3cret",
      });
      assert.equal(stats.status, 200);
      assert.equal(typeof JSON.parse(stats.body.toString("utf8")), "object");
    } finally {
      session.close();
      await server.stop();
    }
  });

  it("answers a pending long-poll and tells the session to go away on stop()", async () => {
    const server = await startServer();
    const session = http2.connect(server.url);
    let goaway = false;
    session.on("goaway", () => {
      goaway = true;
    });
    const closed = new Promise<void>((resolve) => session.once("close", resolve));
    try {
      const auth = { origin: ALLOWED_ORIGIN, authorization: "Bearer tok_alice" };
      const initial = await h2Request(session, {
        ":method": "GET",
        ":path": "/v1/shape?table=todos&offset=-1",
        ...auth,
      });
      assert.equal(initial.status, 200);
      const handle = String(initial.headers[SHAPE_HANDLE_HEADER]);
      const offset = String(initial.headers[CHUNK_LAST_OFFSET_HEADER]);

      const live = h2Request(session, {
        ":method": "GET",
        ":path": `/v1/shape?table=todos&handle=${encodeURIComponent(handle)}&offset=${encodeURIComponent(offset)}&live=true`,
        ...auth,
      });
      await new Promise((r) => setTimeout(r, 50));

      const stopped = server.stop();
      const liveRes = await live;
      // Answered at the client's current offset instead of being cut off.
      assert.equal(liveRes.status, 200);
      assert.equal(liveRes.headers["connection"], undefined);
      await stopped;
      await closed;
      assert.ok(goaway, "the session should receive GOAWAY while draining");
    } finally {
      if (!session.destroyed) session.destroy();
      await server.stop();
    }
  });
});
