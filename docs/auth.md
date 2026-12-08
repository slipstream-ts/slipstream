# Auth and row scoping

A shape request says which table and which rows the client wants. Left open, anyone who can reach the server can read any table the database user can read. So every deployment needs to decide who may request what. There are two ways to do that.

| | Shared secret + your own proxy | `electric.auth.ts` |
| :--- | :--- | :--- |
| Who the browser talks to | Your backend, which forwards to `electric-ts` | `electric-ts` directly |
| Where the rules live | In your backend route | In a file next to `electric-ts` |
| Same as upstream Electric | Yes | No, this is specific to `electric-ts` |
| Extra service to run | Your backend (which you probably have) | None |

`ELECTRIC_INSECURE=true` is the third option. It removes the secret check, so with no auth file there are no checks at all. It exists for local development. An auth file, if one is present, still applies.

## Option 1: shared secret and a proxy

Set `ELECTRIC_SECRET`. Every request to `/v1/shape` must then carry it, as `Authorization: Bearer <secret>` or as `?secret=<secret>`. Requests without it get `401`.

The secret must never reach the browser. Instead, the browser calls a route in your backend. That route checks the user's session, decides the table and `WHERE` clause itself, adds the secret, and forwards the request to `electric-ts`:

```ts
// Example: a Next.js route handler at /api/todos
export async function GET(request: Request) {
  const user = await getUserFromSession(request);
  if (!user) return new Response("Unauthorized", { status: 401 });

  const incoming = new URL(request.url);
  const upstream = new URL(`${process.env.ELECTRIC_URL}/v1/shape`);

  // Pass through only the protocol parameters the client is allowed to set.
  for (const key of ["offset", "handle", "live", "live_sse", "cursor", "log"]) {
    const value = incoming.searchParams.get(key);
    if (value !== null) upstream.searchParams.set(key, value);
  }

  // The server decides what is synced.
  upstream.searchParams.set("table", "todos");
  upstream.searchParams.set("where", "user_id = $1");
  upstream.searchParams.set("params[1]", user.id);

  const response = await fetch(upstream, {
    headers: { Authorization: `Bearer ${process.env.ELECTRIC_SECRET}` },
  });

  // fetch() has already decompressed the body, so these headers no longer apply.
  const headers = new Headers(response.headers);
  headers.delete("content-encoding");
  headers.delete("content-length");

  // This response is specific to one user, but every user asks for the same URL.
  // Without this line a shared cache could hand one user's rows to another.
  headers.set("cache-control", "private, no-store");
  headers.set("vary", "Cookie, Authorization");

  return new Response(response.body, { status: response.status, headers });
}
```

The client then uses `/api/todos` as its shape URL. This is the same pattern upstream Electric documents in its [auth guide](https://electric.ax/docs/sync/guides/auth), and proxies written for upstream work here unchanged.

### Caching behind a proxy

With a shared secret and no auth file, `electric-ts` marks shape responses as publicly cacheable (`Cache-Control: public, ...`), the same as upstream. It has no way to know that your proxy added a per-user filter. The browser's URL (`/api/todos?offset=-1`) is identical for every user, so if the proxy passes that header through, a CDN or any other shared cache in front of it can store the first user's response and serve it to the next one without ever running your session check.

So the rule for a proxy route is:

- **The rows depend on who is asking** (the route adds a `WHERE` clause, parameters or columns from the session): replace `Cache-Control` with `private, no-store`, as the example does. `Vary: Cookie, Authorization` is a second line of defence for caches that ignore `private`.
- **The rows are the same for everyone who may call the route** (a public catalogue, for example): you can pass the upstream `Cache-Control` through and let a CDN cache it.

`private, no-store` also turns off the browser's own HTTP cache for these requests. That costs nothing in correctness: the client keeps its place with `offset` and `handle`, not with the HTTP cache.

## Option 2: `electric.auth.ts`

Put a file called `electric.auth.ts` in the directory you start `electric-ts` from. It is loaded on boot and called for every shape request, before the request reaches the engine. Browsers can then send their own session token straight to `electric-ts`, and there is no proxy to deploy.

- The file is found automatically (`electric.auth.ts`, `.mts`, `.js` or `.mjs`). To use another path, set `ELECTRIC_AUTH=./path/to/auth.ts` or pass `--auth ./path/to/auth.ts`. `ELECTRIC_AUTH=false` ignores a file that is present.
- With an auth file loaded, `ELECTRIC_SECRET` becomes optional.
- The file runs in the `electric-ts` process, so it can import any package you install in the checkout (`npm install jose`, `@clerk/backend`, and so on).

### A minimal example

```ts
// electric.auth.ts
import { jwtVerify } from "jose";
import { defineAuth } from "./src/index.ts";

const key = new TextEncoder().encode(process.env.JWT_SECRET);

export default defineAuth(async ({ request, shape }) => {
  const token = request.headers.get("authorization")?.replace(/^Bearer\s+/i, "");
  if (!token) return Response.json({ error: "Missing token" }, { status: 401 });

  const userId = await jwtVerify(token, key)
    .then(({ payload }) => payload.sub)
    .catch(() => null);
  if (!userId) return Response.json({ error: "Invalid token" }, { status: 401 });

  if (shape.table === "todos") {
    return {
      // The client's own WHERE clause, if any, is kept and ANDed with this one.
      // Parameter numbers are shifted for you.
      andWhere: { sql: "user_id = $1", params: [userId] },
      // Optional: limit the visible columns. The list must include the primary key.
      columns: ["id", "user_id", "title", "done"],
    };
  }

  // Any table not listed above is refused.
  return false;
});
```

On the client, point the shape at `electric-ts` and send the token:

```ts
import { ShapeStream } from "@electric-sql/client";

const stream = new ShapeStream({
  url: "https://sync.example.com/v1/shape",
  params: { table: "todos", where: "done = $1", params: { 1: "false" } },
  headers: {
    // A function is resolved before each request, so the token stays fresh.
    Authorization: async () => `Bearer ${await getSessionToken()}`,
  },
});
```

### What the function receives

`{ request, url, method, shape, subset, hasValidSecret }`:

- `request` is a standard `Request`, so SDK helpers that take one work as they are.
- `shape` is what the client asked for: `schema`, `table`, `where`, `params`, `columns`, `replica`.
- `subset` is set for subset snapshot requests (TanStack DB's on-demand mode).
- `hasValidSecret` is `true` when `ELECTRIC_SECRET` is set and the request carried it. Use it to let your own backend bypass the per-user rules.

### What the function can return

| Return value | Effect |
| :--- | :--- |
| `true`, or nothing | Allow the shape exactly as requested. |
| `false` | `403 Forbidden`. |
| A `Response` | Sent as is, for example a `401` or `429`. CORS headers are added if you did not set them. |
| An object | Allow, with changes. See below. |

The object may contain:

- `andWhere: { sql, params }`: add a condition on top of the client's `where`. Use this for tenant and ownership rules.
- `where` and `params`: replace the client's `where` completely.
- `schema`, `table`, `columns`, `replica`: override those parts of the shape.
- `cache: "public"`: send CDN-friendly `Cache-Control` headers for this shape. Only do this for data that every user may see.
- `headers`: extra response headers.

**Default to refusing.** Return `false` at the end of the function, as in the example. A function that falls through and returns nothing allows the request unchanged.

### Safe defaults when an auth file is loaded

- Shape responses are sent with `Cache-Control: private`, so a shared cache cannot hand one user's rows to another.
- `401` and `403` responses keep their CORS headers, so the browser client can see them and refresh its token.
- A client cannot use another user's shape `handle` to read that user's shape. The handle is checked against the shape the auth function resolved for this request.
- `DELETE /v1/shape` from clients is refused unless the request carries `ELECTRIC_SECRET` or you allow it in `onDelete`.

### Extra hooks

Pass an object instead of a function to add custom routes or control shape deletion:

```ts
export default defineAuth({
  // Runs before shape handling. Return a Response to handle the request yourself.
  // It does not see CORS preflight (OPTIONS) or dashboard requests.
  async onRequest(request) {
    if (new URL(request.url).pathname === "/v1/whoami") {
      return Response.json({ ok: true });
    }
  },

  // The same function as above.
  async shape({ request, shape }) {
    return false;
  },

  // Return true to allow DELETE /v1/shape.
  async onDelete({ request, handle, shape, hasValidSecret }) {
    return hasValidSecret;
  },
});
```

## CORS

By default any origin may read responses (`Access-Control-Allow-Origin: *`), which is safe when access depends on a bearer token or secret. If you authenticate with cookies, set `ELECTRIC_CORS_ORIGIN` to your site's origin (comma-separated for several). The server then echoes the matching origin and allows credentials.

## The dashboard

`/dashboard` and its API are protected by `ELECTRIC_SECRET` only. The auth file does not apply to them. Without a secret the dashboard is off, unless you force it on with `ELECTRIC_DASHBOARD=true` for local development.
