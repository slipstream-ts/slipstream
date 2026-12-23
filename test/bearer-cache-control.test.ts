import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { defineConfig } from "../src/http/auth.ts";
import {
  startServer,
  type RunningSlipstreamServer,
} from "../src/http/server.ts";
import type { RelationInfo } from "../src/types.ts";

// Issue #73: a shape response authorised only by `Authorization: Bearer <secret>`
// must not be marked cacheable by shared caches. The URL carries no credential and
// the response does not vary on Authorization, so a CDN keyed on the URL would replay
// it to a later caller that sent no secret at all.

const SECRET = "bearer_cache_secret";

const itemsRel: RelationInfo = {
  oid: 9731,
  schema: "public",
  table: "items",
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
    { name: "name", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

const snapshotProvider = {
  async queryTableSnapshot() {
    return {
      relation: itemsRel,
      lsn: 100n,
      rows: [{ id: "1", name: "one" }],
    };
  },
};

/** True when RFC 9111 lets a shared cache store the response and reuse it for a request without Authorization. */
function sharedCacheMayReplay(res: Response): boolean {
  const cacheControl = res.headers.get("cache-control") ?? "";
  const vary = res.headers.get("vary") ?? "";
  if (/\bauthorization\b|\*/i.test(vary)) return false;
  if (/\b(private|no-store)\b/i.test(cacheControl)) return false;
  return /\bpublic\b|s-maxage/i.test(cacheControl);
}

function describeHeaders(res: Response): string {
  return `cache-control: ${res.headers.get("cache-control")}; vary: ${res.headers.get("vary")}`;
}

const bearer = { authorization: `Bearer ${SECRET}` };

describe("Cache-Control for secret-authorised shape responses (#73)", () => {
  describe("SLIPSTREAM_SECRET only", () => {
    let server: RunningSlipstreamServer;
    before(async () => {
      server = await startServer({
        port: 0,
        secret: SECRET,
        snapshotProvider,
      });
    });
    after(async () => {
      await server.stop();
    });

    it("answers private when the secret came only in the Authorization header", async () => {
      const initial = await fetch(
        `${server.url}/v1/shape?table=items&offset=-1`,
        { headers: bearer }
      );
      assert.equal(initial.status, 200, await initial.clone().text());
      await initial.arrayBuffer();
      assert.equal(
        sharedCacheMayReplay(initial),
        false,
        `offset=-1: ${describeHeaders(initial)}`
      );
      assert.match(initial.headers.get("cache-control") ?? "", /\bprivate\b/);

      const handle = initial.headers.get("electric-handle")!;
      const offset = initial.headers.get("electric-offset")!;
      assert.ok(handle && offset);

      const next = await fetch(
        `${server.url}/v1/shape?table=items&handle=${encodeURIComponent(handle)}&offset=${encodeURIComponent(offset)}`,
        { headers: bearer }
      );
      assert.equal(next.status, 200, await next.clone().text());
      await next.arrayBuffer();
      assert.equal(
        sharedCacheMayReplay(next),
        false,
        `follow-up chunk: ${describeHeaders(next)}`
      );

      // A stale handle answers 409 must-refetch; that response must stay private too.
      const stale = await fetch(
        `${server.url}/v1/shape?table=items&handle=not-a-handle&offset=0_0`,
        { headers: bearer }
      );
      assert.equal(stale.status, 409, await stale.clone().text());
      await stale.arrayBuffer();
      assert.equal(
        sharedCacheMayReplay(stale),
        false,
        `409 must-refetch: ${describeHeaders(stale)}`
      );
    });

    it("answers private when a wrong ?secret= is paired with a valid bearer", async () => {
      const res = await fetch(
        `${server.url}/v1/shape?table=items&offset=-1&secret=wrong`,
        { headers: bearer }
      );
      assert.equal(res.status, 200, await res.clone().text());
      await res.arrayBuffer();
      assert.equal(sharedCacheMayReplay(res), false, describeHeaders(res));
    });

    it("keeps CDN-friendly public headers when the secret is in the URL", async () => {
      for (const headers of [{}, bearer]) {
        const res = await fetch(
          `${server.url}/v1/shape?table=items&offset=-1&secret=${SECRET}`,
          { headers }
        );
        assert.equal(res.status, 200, await res.clone().text());
        await res.arrayBuffer();
        assert.match(
          res.headers.get("cache-control") ?? "",
          /^public, max-age=604800, s-maxage=3600/,
          `query secret keeps upstream cache headers (${JSON.stringify(headers)})`
        );
      }
    });

    it("still rejects a request with no secret", async () => {
      const res = await fetch(`${server.url}/v1/shape?table=items&offset=-1`);
      assert.equal(res.status, 401);
      await res.arrayBuffer();
    });
  });

  describe("SLIPSTREAM_SECRET with an auth hook that asks for public caching", () => {
    let server: RunningSlipstreamServer;
    before(async () => {
      server = await startServer({
        port: 0,
        secret: SECRET,
        snapshotProvider,
        auth: { shape: () => ({ cache: "public" }) },
        authorizeQuery: () => ({ cache: "public" }),
      });
    });
    after(async () => {
      await server.stop();
    });

    it("does not let the hook make a bearer-authorised response public", async () => {
      const res = await fetch(`${server.url}/v1/shape?table=items&offset=-1`, {
        headers: bearer,
      });
      assert.equal(res.status, 200, await res.clone().text());
      await res.arrayBuffer();
      assert.equal(sharedCacheMayReplay(res), false, describeHeaders(res));
    });

    it("keeps a bearer-only SQL response private while preserving public reads", async () => {
      const url = new URL("/v1/query", server.url);
      url.searchParams.set("sql", "SELECT id FROM items");
      url.searchParams.set("offset", "-1");
      for (const log of ["full", "changes_only"]) {
        url.searchParams.set("log", log);
        for (const [headers, secret, expected] of [
          [bearer, "", /\bprivate\b/],
          [bearer, "wrong", /\bprivate\b/],
          [bearer, SECRET, /^public\b/],
          [{}, "", /^public\b/],
        ] as const) {
          if (secret) url.searchParams.set("secret", secret);
          else url.searchParams.delete("secret");
          const res = await fetch(url, { headers });
          assert.equal(res.status, 200, await res.text());
          assert.match(res.headers.get("cache-control") ?? "", expected, describeHeaders(res));
        }
      }
    });

    it("still honours the hook's choice for callers without the secret", async () => {
      const res = await fetch(`${server.url}/v1/shape?table=items&offset=-1`);
      assert.equal(res.status, 200, await res.clone().text());
      await res.arrayBuffer();
      assert.match(res.headers.get("cache-control") ?? "", /^public\b/);
    });
  });

  describe("SLIPSTREAM_SECRET with a policy that marks the table public", () => {
    let server: RunningSlipstreamServer;
    before(async () => {
      server = await startServer({
        port: 0,
        secret: SECRET,
        snapshotProvider,
        auth: defineConfig({
          async authenticate() {
            return null;
          },
          tables: { items: { public: true } },
        }),
      });
    });
    after(async () => {
      await server.stop();
    });

    it("answers private for a bearer-authorised request", async () => {
      const res = await fetch(`${server.url}/v1/shape?table=items&offset=-1`, {
        headers: bearer,
      });
      assert.equal(res.status, 200, await res.clone().text());
      await res.arrayBuffer();
      assert.equal(sharedCacheMayReplay(res), false, describeHeaders(res));
    });

    it("keeps public caching for anonymous reads of the public table", async () => {
      const res = await fetch(`${server.url}/v1/shape?table=items&offset=-1`);
      assert.equal(res.status, 200, await res.clone().text());
      await res.arrayBuffer();
      assert.match(res.headers.get("cache-control") ?? "", /^public\b/);
    });
  });
});

describe("Cache-Control with an authorizeRequest hook", () => {
  const authorizeRequest = (req: Request) =>
    req.headers.get("authorization") ? null : new Response("no", { status: 401 });

  async function shapeResponses(sendCacheHeaders?: boolean): Promise<Response[]> {
    const server = await startServer({
      listenHttp: false,
      port: 0,
      snapshotProvider,
      authorizeRequest,
      sendCacheHeaders,
    });
    const get = (query: string, headers: Record<string, string> = bearer) =>
      server.handler(new Request(`http://localhost/v1/shape?table=items&${query}`, { headers }));
    try {
      assert.equal((await get("offset=-1", {})).status, 401);
      const initial = await get("offset=-1");
      assert.equal(initial.status, 200);
      const handle = initial.headers.get("electric-handle")!;
      const next = await get(`handle=${handle}&offset=${initial.headers.get("electric-offset")}`);
      assert.equal(next.status, 200);
      const stale = await get("handle=not-a-handle&offset=0_0");
      assert.equal(stale.status, 409);
      return [initial, next, stale];
    } finally {
      await server.stop();
    }
  }

  it("answers private by default", async () => {
    for (const res of await shapeResponses()) {
      assert.equal(sharedCacheMayReplay(res), false, `${res.status}: ${describeHeaders(res)}`);
      assert.match(res.headers.get("cache-control") ?? "", /\bprivate\b|\bno-store\b/);
    }
  });

  it("keeps public headers when sendCacheHeaders is set", async () => {
    const [initial] = await shapeResponses(true);
    assert.match(initial!.headers.get("cache-control") ?? "", /^public, max-age=604800/);
  });
});
