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
          text: "Configuration & security defaults",
        },
        {
          type: "list",
          items: [
            "**File discovery**: Auto-loads `slipstream.config.ts` (or `.mts` / `.js` / `.mjs`) from the working directory. Override with `--config <path>` or `SLIPSTREAM_CONFIG=<path>`, or disable with `SLIPSTREAM_CONFIG=false`.",
            "By default, browsers can read responses only from the same origin. For a separate frontend, add its exact origin (scheme, host and port, without a trailing slash) to `cors.origins`. Leave the array empty for a same-origin proxy. Set `cors.credentials` to `true` for cookies. An explicit `[\"*\"]` allows all origins and cannot be combined with credentials. CORS does not authorize sync requests.",
            "**Private caching**: Authenticated responses default to `Cache-Control: private` so CDNs never mix tenant data.",
            "**Token refresh & handle isolation**: `401`/`403` responses preserve CORS headers for client token refresh, and cross-user `handle` reuse is rejected.",
          ],
        },
        {
          type: "heading",
          id: "dashboard-and-events",
          level: 2,
          text: "Browser access, dashboard, limits and event webhooks",
        },
        {
          type: "paragraph",
          text: "Add only the options you need to `defineConfig`. Keep your existing sync authorization. The example uses `SLIPSTREAM_SECRET` for sync and requires a separate `DASHBOARD_PASSWORD` environment variable.",
        },
        {
          type: "code",
          language: "ts",
          filename: "slipstream.config.ts",
          code: `import { defineConfig } from "slipstream-ts/server";

export default defineConfig({
  // Keep your existing authenticate and tables options here.
  cors: { origins: ["https://app.example.com"], credentials: false },
  dashboard: { enabled: true, password: process.env.DASHBOARD_PASSWORD },
  limits: { queriesPerIdentity: 512, maxEvaluationMs: 500 },
  async onEvent(event) {
    const url = process.env.OPERATIONS_WEBHOOK;
    if (!url) return;
    const response = await fetch(url, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(event),
      signal: AbortSignal.timeout(5_000),
    });
    if (!response.ok) throw new Error("Webhook delivery failed");
  },
});`,
        },
        {
          type: "paragraph",
          text: "The server exports `SlipstreamEvent` from `slipstream-ts/server`. Check `event.type` to narrow the TypeScript type. Every event has an ISO `timestamp`. Payloads omit raw errors, credentials, SQL and row data.",
        },
        {
          type: "table",
          headers: ["Event", "When it fires", "Details"],
          rows: [
            ["`memory_pressure`, `disk_pressure`", "A pressure level changes.", "`previousLevel`, `level` (normal, high or critical), `queryCount`, `rssBytes`, `heapUsedBytes` and `memorySource` (cgroup, host, macos, runtime or heap). `availableMemoryBytes` and `availableDiskBytes` come from the admission checks when known. macOS pressure levels have no byte estimate."],
            ["`replication_disconnected`", "An established replication stream drops.", "One alert per outage. Initial startup and intentional shutdown are excluded."],
            ["`replication_reconnected`", "Replication resumes after an outage.", "`downtimeMs`. After a storage failure, recovery waits for a successful commit."],
            ["`replication_lag`", "Unconfirmed WAL reaches 64 MiB or falls back to 16 MiB.", "`level` (high or normal) and `lagBytes`."],
            ["`storage_error`", "SQLite reports a full disk or an I/O error.", "`source` (request, replication or maintenance). Repeated errors within 10 seconds of each other share one alert."],
            ["`snapshot_failed`", "An initial snapshot fails during loading or WAL replay.", "`target` (shape or query) and `reason` (storage, wal_buffer or snapshot). At most one alert per 10 seconds."],
          ],
        },
        {
          type: "paragraph",
          text: "With `onEvent` enabled, the server checks the active replication slot on the schema check connection (every five seconds by default). `lagBytes` measures the gap between the current PostgreSQL WAL position and the slot’s confirmed flush position. Disabling schema checks also disables lag sampling.",
        },
        {
          type: "paragraph",
          text: "Use the data for your own metrics, logs or alerts. The server never waits for the returned promise. Keep synchronous work short. Delivery is best effort with no retries. If eight calls are still pending, further notifications are dropped until a call finishes.",
        },
        {
          type: "paragraph",
          text: "The dashboard is off by default. Set `dashboard.enabled` to `true` and supply `dashboard.password` through your secret manager. Use a nonempty printable ASCII password without surrounding spaces. The sync secret never enables the dashboard. Set `dashboard.path` to change the default `/dashboard` route.",
        },
        {
          type: "paragraph",
          text: "Optional `limits` settings override the corresponding live-query environment defaults. Use `maxQueries` for the total cap and `queriesPerIdentity` for callers identified by an auth hook. Shared-secret callers count only toward the total. Use `idleMs`, `expireMs` and `queryGraceMs` for query lifetime, and `maxEvaluationMs`, `maxValueBytes` and `maxBuiltBytes` for evaluation budgets. Values must be nonnegative whole numbers.",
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
          text: "Run Slipstream without a `slipstream.config.ts` file (or set `SLIPSTREAM_CONFIG=false`) and provide a strong `SLIPSTREAM_SECRET`. Every request to `/v1/query` and `/v1/shape` will then require `Authorization: Bearer <secret>` or `?secret=<secret>`:",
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
