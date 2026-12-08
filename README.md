# electric-ts

Zero-dependency **TypeScript + Node.js 24** implementation of the **ElectricSQL v1** Postgres-to-Shape sync engine (`100%` passing against all 699 `@electric-sql/client` tests).

Connects directly to PostgreSQL logical replication (`wal_level = logical`) over TCP/TLS and streams real-time `/v1/shape` logs over **native HTTP/2 (`h2` + `h2c`) and HTTP/1.1** backed by built-in `node:sqlite` — no Elixir, no Docker, and no Nginx required.

---

## Local Quick Start

Requires **Node.js 24+** (or Bun) and PostgreSQL with `wal_level = logical`. Node 24 is required because `electric-ts` runs its `.ts` files directly and uses built-in `node:sqlite`; Node 22 and older will not work. With nvm, run `nvm use` (the version is pinned in `.nvmrc`).

```bash
DATABASE_URL="postgres://postgres:password@localhost:5432/mydb" \
ELECTRIC_INSECURE="true" \
npm start
```

### Local Development & HTTP/2 (Avoiding the Browser 6-Shape Limit)

Over plain `http://` (HTTP/1.1), browsers cap concurrent connections to **6 per origin** across all open tabs. Because every live shape holds open a long-poll or SSE connection, subscribing to 7+ shapes (or opening 2–3 tabs) stalls requests.

`electric-ts` runs **native HTTP/2** out of the box (`h2` over TLS and `h2c` over cleartext), which multiplexes hundreds of shape streams onto a single TCP connection—but **browsers only enable HTTP/2 over `https://`**:

1. **Connecting directly to `electric-ts` (e.g. with `electric.auth.ts` in-process auth — no Caddy needed):**
   Generate a locally trusted certificate once with [`mkcert`](https://github.com/FiloSottile/mkcert) and start `electric-ts` with `--https` (`ELECTRIC_HTTPS=true` auto-discovers `localhost*.pem` in `.` or `.certs/`):
   ```bash
   mkcert -install && mkcert localhost
   DATABASE_URL="postgres://postgres:password@localhost:5432/mydb" \
   ELECTRIC_HTTPS="true" \
   npm start
   ```

2. **Proxying shapes through Next.js or another HTTP/1.1 dev server (without `electric.auth.ts`):**
   If you proxy `/api/shape` through a framework dev server that only speaks HTTP/1.1 in local dev—such as **`next dev`** (even `next dev --experimental-https` still uses HTTP/1.1)—6 open shapes on `localhost:3000` will freeze page loads, Server Actions, and hot reload. Run [**Caddy**](https://caddyserver.com/) in front of your dev server so the browser talks HTTP/2 (`https://`) to Caddy while Caddy forwards HTTP/1.1 + HMR WebSockets to your app:
   ```bash
   caddy reverse-proxy --from https://localhost:3001 --to http://localhost:3000
   ```
   *(Only needed for local HTTP/1.1 dev servers—in production, Railway, Fly.io, Render, Vercel, and Cloudflare terminate TLS + HTTP/2 automatically at the edge.)*

---

## Demo

A live todo list that syncs across every open window, using the official `@electric-sql/client` against `electric-ts` and your own Postgres. One command, same requirements as above:

```bash
npm run demo            # then open http://localhost:4000/split
```

![Two browser clients and a psql pane staying in sync](examples/todo/docs/demo.gif)

It creates an `electric_demo` database, starts the sync service, and serves the app. Reads stream through `electric-ts`; writes are plain SQL behind a small API; rows changed straight from `psql` show up too. The code and a walkthrough are in [`examples/todo`](examples/todo), including how to point TanStack DB at the same endpoints.

---

## Running on Bun (opt-in)

Node.js 24+ is the default runtime: `npm start`, the deploy configs and the docs all use it. **Bun 1.4+** is supported as an opt-in. It runs the same entry point and the same server code through Bun's Node compatibility layer (`node:http`, `node:sqlite`), so every feature behaves the same on both runtimes, and CI runs the full test suite on both.

```bash
DATABASE_URL="postgres://postgres:password@localhost:5432/mydb" \
ELECTRIC_INSECURE="true" \
npm run start:bun       # same as: bun src/cli.ts
```

`npm run test:bun` runs the test suite on Bun, and `npm run test:upstream:bun` runs the upstream client suite against a server on Bun (Vitest itself still runs on Node).

The startup log line reports which runtime is active (`"runtime":"bun","runtimeVersion":"1.4.5"`). Bun older than 1.4 has no built-in `node:sqlite` and stops at startup with `No such built-in module: node:sqlite`.

To deploy on Bun instead of Node:

| Target | How to opt in |
| :--- | :--- |
| Fly.io | `npm run deploy:fly -- --runtime bun` (builds `deploy/fly.bun.Dockerfile` instead of `deploy/fly.Dockerfile`) |
| Railway | In `railway.json`, set `"startCommand": "bun src/cli.ts"`. Pin the version with the service variable `RAILPACK_BUN_VERSION`. |
| Render | In `render.yaml`, set `startCommand: bun src/cli.ts` and add a `BUN_VERSION` env var (Render only installs Bun when it is set). |
| Linux VPS | Install Bun, then change `ExecStart` in `electric-ts.service` to `/usr/bin/env bun src/cli.ts`. |

---

## Deploy (Always-On Single Replica)

PostgreSQL replication slots allow one active listener at a time, so deploy as **1 always-on instance** with a small persistent disk (`/data`):

```bash
npm run deploy          # Interactive deployer (Railway, Fly.io, Render, or VPS)
```

### 1. Railway (~$1.50–$3/mo usage, covered by $5 Hobby credit)
Runs `node src/cli.ts` natively via `railway.json` (zero Docker):
```bash
npx @railway/cli init --name electric-ts
DATABASE_URL="postgres://user:pass@host/db?sslmode=require" npm run deploy:railway
```

### 2. Fly.io (~$4.14/mo — 512 MB Machine + 3 GB NVMe)
Configured in `fly.toml` (`auto_stop_machines = "off"`, `min_machines_running = 1`):
```bash
DATABASE_URL="postgres://user:pass@host/db?sslmode=require" npm run deploy:fly
```

### 3. Render (~$7.75/mo — Starter Always-On + 3 GB Disk)
1. Push this repo to GitHub.
2. Go to **Render Dashboard → Blueprints → New Blueprint Instance** and select the repo (`render.yaml` auto-configures the `/data` disk and `ELECTRIC_SECRET`; just paste `DATABASE_URL`).

### 4. Linux VPS — Hetzner / DigitalOcean (~$4–$6/mo)
```bash
sudo git clone https://github.com/<you>/electric-ts.git /opt/electric-ts
sudo mkdir -p /var/lib/electric-ts
sudo tee /etc/electric-ts.env >/dev/null <<EOF
DATABASE_URL="postgres://user:pass@host/db?sslmode=require"
ELECTRIC_SECRET="$(openssl rand -hex 32)"
EOF
sudo cp /opt/electric-ts/deploy/electric-ts.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now electric-ts
```

---

## In-Process Auth & Row Scoping (`electric.auth.ts`)

Normally with ElectricSQL, you have to deploy a separate backend API proxy to verify user tokens and inject row-level `where` filters before forwarding requests to Electric.

With `electric-ts`, you can skip the extra server and drop an optional **`electric.auth.ts`** (or `.mts` / `.js` / `.mjs`) in your project root:
- **Auto-discovered on boot** (or specify a path via `ELECTRIC_AUTH=./path/to/auth.ts` or `electric-ts --auth ./path/to/auth.ts`; set `ELECTRIC_AUTH=false` to disable).
- **`ELECTRIC_SECRET` becomes optional** when the auth file has a `shape` hook (an auth file with only `onRequest` / `onDelete` still needs it), so browsers can send `Authorization: Bearer <token>` directly to `/v1/shape`.
- **Safe multi-tenant defaults**: `Cache-Control` defaults to `private` (preventing cross-user CDN cache leaks), `401`/`403` responses keep CORS headers intact so client token refresh works, cross-user `handle` hijacking is rejected, and client `DELETE /v1/shape` calls are blocked unless `ELECTRIC_SECRET` or `onDelete` allows them.

### 1. Server: `electric.auth.ts` (e.g. with Clerk)

Install any auth SDK you want (`npm install @clerk/backend`, `jose`, `better-auth`, etc.) and export `defineAuth(...)`:

```ts
// electric.auth.ts
import { verifyToken } from "@clerk/backend";
import { defineAuth } from "./src/index.ts";

export default defineAuth(async ({ request, shape }) => {
  const token = request.headers.get("authorization")?.replace(/^Bearer\s+/i, "");
  if (!token) return Response.json({ error: "Missing token" }, { status: 401 });

  const session = await verifyToken(token, {
    secretKey: process.env.CLERK_SECRET_KEY!,
  }).catch(() => null);
  if (!session?.sub) return Response.json({ error: "Invalid token" }, { status: 401 });

  // Check the schema too: `table=other_schema.todos` also has `shape.table === "todos"`.
  if (shape.schema === "public" && shape.table === "todos") {
    return {
      // Appends `(client_where) AND (user_id = $N)` and shifts $1..$n automatically
      andWhere: { sql: "user_id = $1", params: [session.sub] },
      // Optional: restrict visible columns (PK columns are always preserved)
      columns: ["id", "user_id", "title", "done"],
    };
  }

  return Response.json({ error: "Forbidden table" }, { status: 403 });
});
```

### 2. Client: Connect `@electric-sql/client` Directly

Point `ShapeStream` (or `useShape`) straight at your `electric-ts` URL with a dynamic `Authorization` header:

```ts
import { ShapeStream } from "@electric-sql/client";

const stream = new ShapeStream({
  url: "https://your-electric-ts.up.railway.app/v1/shape",
  params: {
    table: "todos",
    where: "done = $1",   // Optional client filter — safely ANDed with auth's `andWhere`
    params: { "1": "false" },
  },
  headers: {
    Authorization: async () => `Bearer ${await window.Clerk.session.getToken()}`,
  },
});
```

### 3. Auth Return Values & Lifecycle Hooks

Your `shape(ctx)` function receives `{ request, url, method, shape, subset, hasValidSecret }` and can return:
- **`Response`** — custom HTTP response (e.g. `401` / `403` / `429`), with CORS headers added automatically if omitted.
- **`false`** — shorthand for `403 Forbidden`.
- **`void` / `true`** — allow the client's requested shape unchanged.
- **`{ schema?, table?, where?, params?, andWhere?, columns?, replica?, cache?, headers? }`** — rewrite or scope the shape before `ShapeManager` resolves it:
  - Use **`andWhere: { sql, params }`** to enforce a tenant filter while still letting the client pass its own `where` filter.
  - Use **`where` + `params`** to ignore and replace any client-supplied `where` clause completely.
  - Use **`cache: "public"`** for public/shared tables to emit upstream Electric's CDN-friendly `Cache-Control: public, max-age=..., stale-while-revalidate=...` headers (defaults to `"private"`).

Anything else your function returns (a string, a misspelled key such as `andwhere`, a `Response` from another fetch implementation) denies the request with a `500` rather than serving the shape unscoped, and so does a thrown error; the detail goes to the server log, not to the client.

While a `shape` hook is active, what the client itself may send is limited (requests carrying `ELECTRIC_SECRET` are exempt):
- A client `where` may not contain a subquery, because that would read a table your hook never saw. Write the subquery in the hook's `where` / `andWhere`, or return `{ where: shape.where, params: shape.params }` to pass a client's one through on purpose.
- A client `where` may only use the parameters the client sent, never the ones `andWhere` binds.
- If you return `columns`, a client `where`, subset `where` and subset `order_by` may only reference those columns and the primary key.

Need custom HTTP routes (e.g. webhooks) or custom `DELETE /v1/shape` auth? Pass a config object to `defineAuth`:

```ts
export default defineAuth({
  async onRequest(request) {
    if (new URL(request.url).pathname === "/v1/whoami") {
      return Response.json({ ok: true });
    }
  },
  async shape({ request, shape }) {
    // ...authorize & scope GET / POST /v1/shape
  },
  async onDelete({ request, handle, shape, hasValidSecret }) {
    return hasValidSecret; // Return true to allow DELETE /v1/shape, false for 403
  },
});
```

---

## Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | *(required)* | Direct PostgreSQL URL (`?sslmode=require` supported for Neon/Supabase/RDS) |
| `ELECTRIC_AUTH` | `electric.auth.ts` | Optional path to in-process auth/scoping module |
| `ELECTRIC_CORS_ORIGIN` | `*` | Allowed browser origin(s), comma-separated (enables `Access-Control-Allow-Credentials: true` for cookie auth) |
| `ELECTRIC_SECRET` | *(required unless the auth file has a `shape` hook)* | Auth secret (`?secret=` or `Authorization: Bearer`) |
| `ELECTRIC_INSECURE` | `false` | Set `true` to allow unauthenticated local dev |
| `ELECTRIC_STORAGE_DIR` | `/data` or `./data` | Directory for persistent `shapes.sqlite` |
| `PORT` | `3000` | HTTP/HTTPS listen port |
| `ELECTRIC_HTTPS` | `false` | Set `true` (or pass `--https`) to serve HTTPS + ALPN HTTP/2 (`h2`), auto-discovering local `mkcert` certs |
| `ELECTRIC_TLS_CERT` | *(unset)* | Explicit path to TLS certificate PEM file (enables HTTPS + HTTP/2) |
| `ELECTRIC_TLS_KEY` | *(unset)* | Explicit path to TLS private key PEM file |
| `ELECTRIC_HTTP2` | `true` | Enable native HTTP/2 (`h2` over TLS and `h2c` cleartext alongside HTTP/1.1); set `false` for HTTP/1.1-only |
| `ELECTRIC_REPLICATION_SLOT` | `electric_ts_slot_default` | PostgreSQL logical replication slot name |
| `ELECTRIC_PUBLICATION_NAME` | `electric_ts_publication_default` | PostgreSQL publication name |
| `ELECTRIC_SNAPSHOT_WORKERS` | one per CPU, max 4 | Snapshot worker threads (`0` = main thread). Idle workers stop after 30 s |
| `ELECTRIC_SQLITE_CACHE_MB` | auto: 5% of RAM, 8–128 | SQLite page cache size |
| `ELECTRIC_SQLITE_MMAP_MB` | auto: 15% of RAM, 32–512 | SQLite memory-mapped I/O window (`0` disables) |
| `ELECTRIC_SQLITE_AUTO_VACUUM_MIGRATE_MAX_MB` | `256` | A SQLite file created by an older version is rebuilt once at startup (`VACUUM`) so space freed by deleted shapes can be returned to the OS. Files larger than this are left as they are, with a warning. The rebuild blocks startup and needs about twice the file's size in free disk; `0` never rebuilds |
| `ELECTRIC_DASHBOARD` | on when `ELECTRIC_SECRET` is set | `false` turns the built-in `/dashboard` off; `true` serves it even without a secret (local dev only) |

Recommended Postgres settings (including `max_slot_wal_keep_size`) and tuning for 256–512 MB machines are in [docs/deploy-tuning.md](docs/deploy-tuning.md).

---

## Dashboard

Open `http://<host>:3000/dashboard` and enter `ELECTRIC_SECRET` (or open `/dashboard?secret=...` once; the page moves it into tab storage and strips it from the URL). It shows replication status, LSN and WAL ingest rate, slot lag and retained WAL, publication tables and their replica identity, memory, event-loop lag, live long-poll/SSE clients, SQLite file and WAL size, and every shape with row/log/chunk counts plus Compact and Delete actions. No external assets; data comes from `GET /dashboard/api/stats` and `GET /dashboard/api/postgres`, which need the secret as a Bearer header.

---

## Tests

Requires **Node.js 24+**. Most tests run without a database, but the live Postgres suites need PostgreSQL 16+ with `wal_level = logical`.

```bash
npm install
npm run typecheck     # Strict tsc --noEmit

# One-time setup: creates the database in DATABASE_URL and the `unprivileged`
# role the permission tests use, and checks wal_level. Safe to re-run.
npm run test:setup

npm test              # Node 24 test suite
npm run test:bun      # Bun test suite
```

The tests connect with `DATABASE_URL`, which defaults to `postgresql://postgres:password@127.0.0.1:5432/electric`. The user in it must be able to create databases and roles, and use replication.

If Postgres is not reachable, the live suites are **skipped** and a warning is printed, so a green run without a database does not cover replication. Set `ELECTRIC_TEST_REQUIRE_PG=1` (for example in CI) to make the run fail instead.

### Upstream client suite

`npm run test:upstream` runs the unmodified upstream `@electric-sql/client` v1.5.28 Vitest suite (699 tests) against a live `electric-ts` server:

```bash
npm run test:setup -- --upstream   # clones electric-sql/electric at the matching tag and installs it (needs git; uses corepack pnpm)
npm run test:upstream
```

The checkout goes to `/tmp/electric-upstream` (set `UPSTREAM_REPO_DIR` to change it). Upstream's test helpers always connect to Postgres at `localhost:54321` as `postgres` / `password`, database `electric`. The runner forwards port 54321 to the host and port in `DATABASE_URL`, so any port works, but the database name must be `electric`.

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | `postgresql://postgres:password@127.0.0.1:5432/electric` | Postgres used by the live tests and `test:setup` |
| `ELECTRIC_TEST_REQUIRE_PG` | unset | `1` makes the live suites fail instead of skip when Postgres is unreachable |
| `ELECTRIC_TEST_UNPRIV_DATABASE_URL` | `DATABASE_URL` with `unprivileged:password` | Non-superuser connection for the permission-error tests |
| `UPSTREAM_REPO_DIR` | `/tmp/electric-upstream` | Where `test:setup -- --upstream` clones the upstream repo |
