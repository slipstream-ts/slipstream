/**
 * Auth hook (`slipstream.config.ts`) checks that only exist on the integration branch,
 * where the hook runs inside one request handler shared by the Web `Request`
 * handler, HTTP/1.1 and HTTP/2:
 *
 * - the hook can read a POST body on every transport,
 * - the hardening from `review-pr12.test.ts` also holds over HTTP/2 and for POST
 *   subset requests.
 */

import assert from "node:assert/strict";
import http2 from "node:http2";
import { describe, it } from "node:test";
import { defineConfig, type SlipstreamAuthConfig } from "../src/http/auth.ts";
import {
  startServer as startSlipstreamServer,
  type RunningSlipstreamServer,
} from "../src/http/server.ts";
import {
  isChangeMessage,
  type RelationInfo,
  type ShapeLogMessage,
} from "../src/types.ts";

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

const SHAPE_PATH = "/v1/shape?table=todos&offset=-1";

async function startServer(
  auth: SlipstreamAuthConfig,
  listenHttp: boolean
): Promise<RunningSlipstreamServer> {
  return startSlipstreamServer({
    listenHttp,
    port: 0,
    hostname: "127.0.0.1",
    auth,
    snapshotProvider: {
      async queryTableSnapshot() {
        return { relation: todosRel, lsn: 900n, rows: seedRows };
      },
    },
  });
}

interface SimpleResponse {
  status: number;
  text: string;
}

function h2Request(
  session: http2.ClientHttp2Session,
  method: string,
  path: string,
  body?: string
): Promise<SimpleResponse> {
  return new Promise((resolve, reject) => {
    const req = session.request({
      ":method": method,
      ":path": path,
      ...(body === undefined ? {} : { "content-type": "application/json" }),
    });
    let status = 0;
    const chunks: Buffer[] = [];
    req.on("response", (h) => {
      status = Number(h[":status"] ?? 0);
    });
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () =>
      resolve({ status, text: Buffer.concat(chunks).toString("utf8") })
    );
    req.on("error", reject);
    req.end(body);
  });
}

type Transport = "web handler" | "HTTP/1.1" | "HTTP/2";
const TRANSPORTS: Transport[] = ["web handler", "HTTP/1.1", "HTTP/2"];

/** Sends the same request through one of the three transports. */
async function withTransport(
  transport: Transport,
  auth: SlipstreamAuthConfig,
  fn: (
    send: (method: string, path: string, body?: string) => Promise<SimpleResponse>
  ) => Promise<void>
): Promise<void> {
  const server = await startServer(auth, transport !== "web handler");
  const session =
    transport === "HTTP/2" ? http2.connect(server.url) : undefined;
  try {
    await fn(async (method, path, body) => {
      if (session) return h2Request(session, method, path, body);
      const init: RequestInit = {
        method,
        ...(body === undefined
          ? {}
          : { body, headers: { "content-type": "application/json" } }),
      };
      const url = `${server.url}${path}`;
      const res =
        transport === "web handler"
          ? await server.handler(new Request(url, init))
          : await fetch(url, init);
      return { status: res.status, text: await res.text() };
    });
  } finally {
    session?.close();
    await server.stop();
  }
}

function withSilencedErrorLog<T>(fn: () => Promise<T>): Promise<T> {
  const original = console.error;
  console.error = () => {};
  return fn().finally(() => {
    console.error = original;
  });
}

describe("Auth hook: a POST body can be read by the hook", () => {
  for (const transport of TRANSPORTS) {
    it(`gives the shape hook a readable body over the ${transport}`, async () => {
      const bodies: unknown[] = [];
      const auth = defineConfig(async ({ request, method }) => {
        // e.g. a hook that inspects the subset the client asks for.
        if (method === "POST") bodies.push(await request.json());
        return { andWhere: { sql: "user_id = $1", params: ["user_alice"] } };
      });
      await withTransport(transport, auth, async (send) => {
        const subset = { where: "done = false", order_by: "id" };
        const res = await send("POST", SHAPE_PATH, JSON.stringify(subset));
        assert.equal(res.status, 200, res.text);
        assert.deepEqual(bodies, [subset]);
        const data = (JSON.parse(res.text) as { data: ShapeLogMessage[] }).data;
        assert.deepEqual(
          data.filter(isChangeMessage).map((m) => m.value.id),
          ["1"]
        );
      });
    });
  }

  it("lets an onRequest hook look at the request without consuming the handler's body", async () => {
    let seenMethod = "";
    const auth = defineConfig({
      onRequest(request) {
        seenMethod = request.method;
        return undefined;
      },
      shape: async () => ({
        andWhere: { sql: "user_id = $1", params: ["user_alice"] },
      }),
    });
    await withTransport("web handler", auth, async (send) => {
      const res = await send(
        "POST",
        SHAPE_PATH,
        JSON.stringify({ where: "done = true", order_by: "id" })
      );
      assert.equal(res.status, 200, res.text);
      assert.equal(seenMethod, "POST");
      const data = (JSON.parse(res.text) as { data: ShapeLogMessage[] }).data;
      assert.deepEqual(
        data.filter(isChangeMessage).map((m) => m.value.id),
        ["2"]
      );
    });
  });
});

describe("Auth hook hardening holds on every transport and for POST subsets", () => {
  const scoped = defineConfig(async () => ({
    andWhere: { sql: "user_id = $1", params: ["user_alice"] },
    columns: ["id", "title"],
  }));

  for (const transport of TRANSPORTS) {
    it(`rejects client subqueries, hook-parameter probes and hidden columns over the ${transport}`, async () => {
      await withTransport(transport, scoped, async (send) => {
        const q = (qs: Record<string, string>) =>
          `${SHAPE_PATH}&${new URLSearchParams(qs).toString()}`;

        const subquery = await send(
          "GET",
          q({ where: "id IN (SELECT id FROM secrets)" })
        );
        assert.equal(subquery.status, 400, subquery.text);
        assert.match(subquery.text, /subquer/i);

        const hookParam = await send("GET", q({ where: "$1 = 'user_alice'" }));
        assert.equal(hookParam.status, 400, hookParam.text);

        const hiddenWhere = await send("GET", q({ where: "done = true" }));
        assert.equal(hiddenWhere.status, 400, hiddenWhere.text);

        // The same filters in a POST body (a subset request) are no way around it.
        const postHiddenWhere = await send(
          "POST",
          SHAPE_PATH,
          JSON.stringify({ where: "done = true", order_by: "id" })
        );
        assert.equal(postHiddenWhere.status, 400, postHiddenWhere.text);
        assert.ok(!postHiddenWhere.text.includes("Alice"), postHiddenWhere.text);

        const postHiddenOrder = await send(
          "POST",
          SHAPE_PATH,
          JSON.stringify({ order_by: "done" })
        );
        assert.equal(postHiddenOrder.status, 400, postHiddenOrder.text);

        const postSubquery = await send(
          "POST",
          SHAPE_PATH,
          JSON.stringify({
            where: "id IN (SELECT id FROM secrets)",
            order_by: "id",
          })
        );
        assert.equal(postSubquery.status, 400, postSubquery.text);

        // What the hook allows still works.
        const ok = await send(
          "POST",
          SHAPE_PATH,
          JSON.stringify({ where: "title LIKE 'Alice o%'", order_by: "id" })
        );
        assert.equal(ok.status, 200, ok.text);
        const data = (JSON.parse(ok.text) as { data: ShapeLogMessage[] }).data;
        assert.deepEqual(
          data.filter(isChangeMessage).map((m) => m.value),
          [{ id: "1", title: "Alice open" }]
        );
      });
    });

    it(`fails closed on a bad hook result or a hook error over the ${transport}`, async () => {
      await withSilencedErrorLog(async () => {
        const misspelled = defineConfig(
          (async () => ({ andwhere: "user_id = 'user_alice'" })) as never
        );
        await withTransport(transport, misspelled, async (send) => {
          for (const [method, body] of [
            ["GET", undefined],
            ["POST", JSON.stringify({ order_by: "id" })],
          ] as const) {
            const res = await send(method, SHAPE_PATH, body);
            assert.equal(res.status, 500, `${method}: ${res.text}`);
            assert.ok(!res.text.includes("user_bob"), `${method}: ${res.text}`);
          }
        });

        const throwing = defineConfig(async () => {
          throw new Error("connect ECONNREFUSED 10.0.3.7:5432 password=hunter2");
        });
        await withTransport(transport, throwing, async (send) => {
          for (const [method, body] of [
            ["GET", undefined],
            ["POST", JSON.stringify({ order_by: "id" })],
          ] as const) {
            const res = await send(method, SHAPE_PATH, body);
            assert.equal(res.status, 500, `${method}: ${res.text}`);
            assert.ok(!res.text.includes("hunter2"), `${method}: ${res.text}`);
            assert.ok(!res.text.includes("10.0.3.7"), `${method}: ${res.text}`);
          }
        });
      });
    });
  }
});
