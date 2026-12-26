import type { DocGroup } from "./types";

export const AUTH_GROUP: DocGroup = {
  id: "auth",
  code: "02",
  title: "Auth & Row Scoping",
  pages: [
    {
      slug: "integrated-auth",
      groupId: "auth",
      title: "Integrated Auth (slipstream.config.ts)",
      shortTitle: "Integrated Auth",
      badge: { text: "Recommended", variant: "recommended" },
      description:
        "Authenticate requests and enforce multi-tenant row-level policies directly inside Slipstream.",
      blocks: [
        {
          type: "paragraph",
          text: "With Integrated Auth, your client makes requests directly to your Slipstream server — no separate API proxy needed. You add a `slipstream.config.ts` file in your project root, verify who the user is on each request, and declare which tables and rows they're allowed to sync.",
        },
        {
          type: "heading",
          id: "table-policies",
          level: 2,
          text: "Define table policies",
        },
        {
          type: "paragraph",
          text: "Policies declared in `tables` are enforced automatically on every table a query touches — including `JOIN`s and subqueries — and any table not listed returns `403`.",
        },
        {
          type: "code",
          language: "ts",
          filename: "slipstream.config.ts",
          code: `import { defineConfig } from "slipstream-ts/server";

export default defineConfig({
  cors: { origins: ["https://app.example.com"] },
  // Verify identity once per request (returning null/false -> 401 Unauthorized)
  async authenticate(request) {
    const user = await verifySession(request);
    return user ? { id: user.id, orgIds: user.orgIds } : null;
  },

  // Fail-closed table map ("todos" -> "public"."todos", or "schema.table").
  // Any table not listed here is automatically 403 Forbidden.
  tables: {
    todos: {
      // Object shorthand:
      // - scalar / 1-item array -> \`= $N\` (O(1) WAL hash routing)
      // - multi-item array -> \`= ANY($N)\`
      // - null -> \`IS NULL\`
      where: (user) => ({ user_id: user.id, deleted_at: null }),

      // Optional allowed columns (also blocks filtering/sorting on hidden columns)
      columns: ["id", "project_id", "title", "done"],
    },

    projects: {
      // Full SQL \`{ sql, params }\` when you need OR, >, etc.
      where: (user) => ({
        sql: "org_id = ANY($1) OR is_public = true",
        params: [user.orgIds],
      }),
      columns: ["id", "org_id", "name"],
    },

    announcements: {
      public: true, // Skips \`authenticate\` and defaults to \`Cache-Control: public\`
    },
  },
});`,
        },
        {
          type: "heading",
          id: "policy-options",
          level: 3,
          text: "Table policy options",
        },
        {
          type: "table",
          headers: ["Option", "Type", "Behavior"],
          rows: [
            [
              "`where`",
              "`record | string | { sql, params } | (user, ctx) => ...`",
              "Row-level predicate `AND`ed onto every scan of this table (`undefined` values fail closed with `403`).",
            ],
            [
              "`columns`",
              "`string[]`",
              "Allowed columns for projections, `WHERE`, subqueries, and `ORDER BY`.",
            ],
            [
              "`public`",
              "`boolean`",
              "Allows unauthenticated reads and defaults to `Cache-Control: public`. Downgrades to `private` if joined/filtered against a private table.",
            ],
            [
              "`allow`",
              "`boolean | (user, ctx) => boolean | Response`",
              "Extra role/entitlement gate (e.g. `allow: (u) => u.role === 'admin'`).",
            ],
            [
              "`cache`",
              "`\"private\" | \"public\"`",
              "Overrides `Cache-Control` visibility (`private` by default on authenticated tables).",
            ],
            [
              "`replica`",
              "`\"default\" | \"full\"`",
              "Overrides the replica mode for this table.",
            ],
            [
              "`headers`",
              "`Record<string, string> | (user, ctx) => ...`",
              "Attaches extra response headers.",
            ],
          ],
        },
        {
          type: "heading",
          id: "config-and-defaults",
          level: 2,
          text: "Security defaults",
        },
        {
          type: "list",
          items: [
            "**Private caching**: Authenticated responses default to `Cache-Control: private` so CDNs never mix tenant data.",
            "**Token refresh & handle isolation**: `401`/`403` responses preserve CORS headers for client token refresh, and cross-user `handle` reuse is rejected.",
          ],
        },
        {
          type: "paragraph",
          text: "See [Configuration](/docs/configuration) for browser origins, dashboard access, live query limits and event webhooks.",
        },
        {
          type: "heading",
          id: "escape-hatches",
          level: 2,
          text: "Escape hatches (onRequest, shape)",
        },
        {
          type: "paragraph",
          text: "Declarative `tables` covers most apps, but `defineConfig` also exposes low-level hooks when you need custom routes or dynamic query/shape rewriting.",
        },
        {
          type: "heading",
          id: "on-request",
          level: 3,
          text: "Custom routes (onRequest)",
        },
        {
          type: "paragraph",
          text: "`onRequest(request)` runs before `/v1/health`, `/v1/query`, and `/v1/shape`. Return a `Response` to short-circuit the request (useful for `/v1/whoami` or webhooks), or return `undefined` to continue normal routing.",
        },
        {
          type: "code",
          language: "ts",
          filename: "slipstream.config.ts",
          code: `import { defineConfig } from "slipstream-ts/server";

export default defineConfig({
  async onRequest(request) {
    const url = new URL(request.url);
    if (url.pathname === "/v1/whoami") {
      return Response.json({ ok: true });
    }
  },

  async authenticate(request) {
    const user = await verifySession(request);
    return user ? { id: user.id } : null;
  },

  tables: {
    todos: { where: (u) => ({ user_id: u.id }) },
  },
});`,
        },
        {
          type: "paragraph",
          text: "Clients cannot call `DELETE /v1/shape` without `SLIPSTREAM_SECRET` unless `onDelete` returns `true`. If a hook throws, the client gets a generic `500` and the log names the hook with the error's type and code. The message is left out because it can hold credentials or request data.",
        },
        {
          type: "heading",
          id: "low-level-shape-hook",
          level: 3,
          text: "Low-level shape(ctx) transform hook",
          suffixLink: {
            prefix: "(only for ",
            label: "Shape Sync",
            suffix: ")",
            href: "/docs/shape-sync",
          },
        },
        {
          type: "paragraph",
          text: "If you need completely custom routing or dynamic schema/table rewriting instead of `authenticate` + `tables`, pass a `shape(ctx)` function. It receives `{ request, url, method, shape, subset, hasValidSecret }` and can return:",
        },
        {
          type: "list",
          items: [
            "`Response` — immediately return an error or custom response (e.g. `401` / `403`).",
            "`false` or `null` — reject with `403 Forbidden`.",
            "`SlipstreamShapeAuthTransform` — rewrite `schema`, `table`, `where`, `params`, `andWhere`, `columns`, `replica`, `cache`, or `headers`.",
          ],
        },
        {
          type: "code",
          language: "ts",
          filename: "slipstream.config.ts",
          code: `import { defineConfig } from "slipstream-ts/server";

export default defineConfig({
  async shape({ request, shape }) {
    const tenantId = await verifyTenantHeader(request);
    if (!tenantId) {
      return new Response("Unauthorized", { status: 401 });
    }

    if (shape.table !== "events") {
      return new Response("Forbidden", { status: 403 });
    }

    return {
      // Safely ANDed onto any client \`where\` with automatic $1..$n parameter shifting
      andWhere: {
        sql: "tenant_id = $1",
        params: [tenantId],
      },
      cache: "private",
    };
  },
});`,
        },
      ],
    },
    {
      slug: "proxy-auth",
      groupId: "auth",
      title: "Proxy Auth (SLIPSTREAM_SECRET)",
      shortTitle: "Proxy Auth",
      badge: { text: "Legacy", variant: "muted" },
      description:
        "The traditional ElectricSQL proxy pattern: lock Slipstream behind SLIPSTREAM_SECRET and forward authenticated requests from your own API server.",
      blocks: [
        {
          type: "callout",
          variant: "warning",
          title: "Prefer Integrated Auth for new apps",
          text: "For most applications, use [Integrated Auth](/docs/integrated-auth) (`slipstream.config.ts`) instead — it eliminates the extra network hop, avoids serverless/edge streaming limits on long-lived SSE connections, and works over native HTTP/2 without a local reverse proxy. Use **Proxy Auth** when migrating an existing ElectricSQL proxy setup or when your backend already owns all upstream HTTP traffic.",
        },
        {
          type: "heading",
          id: "configure-secret",
          level: 2,
          text: "1. Lock Slipstream with SLIPSTREAM_SECRET",
        },
        {
          type: "paragraph",
          text: "Set a strong `SLIPSTREAM_SECRET` on Slipstream and your proxy. You can still use [Configuration](/docs/configuration) for dashboard access and query limits. Every request to `/v1/query` and `/v1/shape` will then require `Authorization: Bearer <secret>` or `?secret=<secret>`:",
        },
        {
          type: "code",
          language: "bash",
          filename: "terminal",
          code: `DATABASE_URL="postgres://user:pass@host/db?sslmode=require" \\
SLIPSTREAM_SECRET="$(openssl rand -hex 32)" \\
SLIPSTREAM_CONFIG="false" \\
npx slipstream-ts`,
        },
        {
          type: "heading",
          id: "proxy-route",
          level: 2,
          text: "2. Authenticate & forward from your API route",
        },
        {
          type: "paragraph",
          text: "Verify the user's session in your backend route, inject your tenant `where` filter (or server-chosen SQL), attach `SLIPSTREAM_SECRET`, and stream the upstream response body straight through without buffering:",
        },
        {
          type: "code",
          language: "ts",
          filename: "app/api/todos/route.ts",
          code: `import { NextRequest } from "next/server";

export async function GET(request: NextRequest) {
  const user = await getCurrentUser(request);
  if (!user) {
    return new Response("Unauthorized", { status: 401 });
  }

  // Forward Electric protocol params (offset, handle, live, live_sse, cursor)
  const originUrl = new URL("/v1/shape", process.env.SLIPSTREAM_URL!);
  request.nextUrl.searchParams.forEach((value, key) => {
    if (["offset", "handle", "live", "live_sse", "cursor"].includes(key)) {
      originUrl.searchParams.set(key, value);
    }
  });

  // Server-enforced table and row scope
  originUrl.searchParams.set("table", "todos");
  originUrl.searchParams.set("where", "user_id = $1");
  originUrl.searchParams.set("params[1]", user.id);

  const upstream = await fetch(originUrl, {
    headers: {
      Authorization: \`Bearer \${process.env.SLIPSTREAM_SECRET!}\`,
    },
  });

  const headers = new Headers(upstream.headers);
  headers.delete("content-encoding");
  headers.delete("content-length");
  headers.set("cache-control", "private, no-store");

  return new Response(upstream.body, {
    status: upstream.status,
    statusText: upstream.statusText,
    headers,
  });
}`,
        },
        {
          type: "callout",
          variant: "note",
          title: "Local dev HTTP/1.1 caveat",
          text: "If you proxy through `next dev` locally, remember that `next dev` only speaks HTTP/1.1 — opening 6+ live shapes will stall the browser unless you put Caddy in front of it. See [Local Dev & HTTP/2](/docs/local-http2).",
        },
      ],
    },
  ],
};
