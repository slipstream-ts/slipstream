# electric-ts

Zero-dependency **TypeScript + Node.js 24** implementation of the **ElectricSQL v1** Postgres-to-Shape sync engine (`100%` passing against all 699 `@electric-sql/client` tests).

Connects directly to PostgreSQL logical replication (`wal_level = logical`) over TCP/TLS and streams real-time `/v1/shape` logs backed by built-in `node:sqlite` — no Elixir, no Docker, and no Nginx required.

---

## Local Quick Start

Requires **Node.js 24+** (or Bun) and PostgreSQL with `wal_level = logical`. Node 24 is required because `electric-ts` runs its `.ts` files directly and uses built-in `node:sqlite`; Node 22 and older will not work. With nvm, run `nvm use` (the version is pinned in `.nvmrc`).

```bash
DATABASE_URL="postgres://postgres:password@localhost:5432/mydb" \
ELECTRIC_INSECURE="true" \
npm start
```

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
- **`ELECTRIC_SECRET` becomes optional** when an auth file is loaded so browsers can send `Authorization: Bearer <token>` directly to `/v1/shape`.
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

  if (shape.table === "todos") {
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
| `ELECTRIC_SECRET` | *(required if no auth file)* | Auth secret (`?secret=` or `Authorization: Bearer`) |
| `ELECTRIC_INSECURE` | `false` | Set `true` to allow unauthenticated local dev |
| `ELECTRIC_STORAGE_DIR` | `/data` or `./data` | Directory for persistent `shapes.sqlite` |
| `PORT` | `3000` | HTTP listen port |
| `ELECTRIC_REPLICATION_SLOT` | `electric_ts_slot_default` | PostgreSQL logical replication slot name |
| `ELECTRIC_PUBLICATION_NAME` | `electric_ts_publication_default` | PostgreSQL publication name |
| `ELECTRIC_SNAPSHOT_WORKERS` | one per CPU, max 4 | Snapshot worker threads (`0` = main thread). Idle workers stop after 30 s |
| `ELECTRIC_SQLITE_CACHE_MB` | auto: 5% of RAM, 8–128 | SQLite page cache size |
| `ELECTRIC_SQLITE_MMAP_MB` | auto: 15% of RAM, 32–512 | SQLite memory-mapped I/O window (`0` disables) |

Recommended Postgres settings (including `max_slot_wal_keep_size`) and tuning for 256–512 MB machines are in [docs/deploy-tuning.md](docs/deploy-tuning.md).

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
