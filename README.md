# Slipstream

**TypeScript + Node.js 24** implementation of the **ElectricSQL v1** Postgres-to-Shape sync engine (`100%` passing against all 699 `@electric-sql/client` tests).

Connects directly to PostgreSQL logical replication (`wal_level = logical`) over TCP/TLS and streams real-time `/v1/shape` logs over **native HTTP/2 (`h2` + `h2c`) and HTTP/1.1** backed by built-in `node:sqlite` — no Elixir, no Docker, and no Nginx required.

---

## Install

Slipstream is in alpha.

```sh
npm install slipstream-ts
```

Use the browser client in your app. Import React hooks only in React projects and the server only in Node.js or Bun.

```ts
import { ShapeStream } from "slipstream-ts"

const stream = new ShapeStream({
  url: "http://localhost:3000/v1/shape",
  params: { table: "todos" },
})
stream.subscribe(messages => console.log(messages))
```

If the app runs on another origin, add its URL to `cors.origins` in [`slipstream.config.ts`](https://slipstream-ts.com/docs/configuration). A same-origin proxy needs no CORS configuration.

- React 18+ apps can import `useShape` and `useLiveQuery` from `slipstream-ts/react`.
- Servers can import `startServer` and `defineConfig` from `slipstream-ts/server`.
- Run `npx slipstream-ts --help` for CLI options. Use `SLIPSTREAM_*` environment variables and `slipstream.config.ts` for access policies, dashboard settings and event hooks.

### Lower peak memory for large sync responses

`ShapeStream` and `LiveQueryStream` parse large HTTP pages in batches as they arrive. This works automatically for initial sync, catch-up, long polling, and shape subsets. Subscribers still receive complete pages. Small responses keep the fast buffered path, and live SSE already streams events.

In a [synthetic benchmark](bench/subset-memory.ts) of 715 messages with 339 MiB of text, **peak memory fell 65% on the server and 59% on the bundled client** for a subset snapshot. We also tested regular sync with a single 32 MiB page.

| Median peak RSS | Before | With batching |
| --- | ---: | ---: |
| Shape subset, server | 1,704 MiB | 599 MiB |
| Shape subset, client | 1,534 MiB | 630 MiB |
| Shape sync, client | 299 MiB | 253 MiB |
| Live SQL sync, client | 300 MiB | 253 MiB |

Five runs per version against [the previous implementation](https://github.com/slipstream-ts/slipstream/commit/eaeedbf), Node 24.22.3 on macOS ARM64, separate processes, uncompressed HTTP. Run `node bench/subset-memory.ts 339 identity subset` or `node bench/subset-memory.ts 32 identity query`. The fixture starts with rows in memory and excludes Postgres, Electron rendering, and TanStack DB.

The requested rows must still fit in memory. A single row can exceed the batch target. The direct `/v1/query?format=rows` endpoint streams large JSON responses after materializing the result. Callers using `response.json()` still buffer that whole document.

## Automatic memory and disk management

A filtered list and a live join can have very different memory costs. Slipstream checks the memory and disk space available to the server, so you can start without choosing a global subscription limit.

- **Memory gets tight.** Slipstream hibernates idle subscriptions, least recently used first. Their handles survive, though waking one can require a new snapshot.
- **Disk space runs low.** Slipstream compacts idle logs first. If space stays critical, it can remove up to eight handles idle for at least an hour per pressure episode.
- **Either resource becomes critical.** Existing subscriptions can keep syncing. Requests that would create a new subscription get `503 Retry-After: 1`. Admission resumes automatically as resources recover.

We verified memory detection and recovery on **Railway (0.5 GB)**, **Render (512 MiB)**, and **Fly.io (512 MiB Machine)**. In **Docker (256 MiB)**, we also verified that new subscriptions received a 503 while existing reads returned 200, then new subscriptions succeeded after recovery.

A single large snapshot or a sudden spike can still exhaust memory. See [Memory & Disk Pressure](https://slipstream-ts.com/docs/memory-disk-pressure) for the test results and [deployment tuning](docs/deploy-tuning.md#live-query-limits) for thresholds and optional limits.

## Local Quick Start

Requires **Node.js 24+** (or Bun) and PostgreSQL with `wal_level = logical`. Node 24 is required because the server uses built-in `node:sqlite`; Node 22 and older will not work. With nvm, run `nvm use` (the version is pinned in `.nvmrc`).

```bash
DATABASE_URL="postgres://postgres:password@localhost:5432/mydb" \
HOST=127.0.0.1 SLIPSTREAM_INSECURE="true" \
npx slipstream-ts
```

From a source checkout, run `npm ci` and use `npm start` in place of the npx command. Use insecure mode only for local development.

### Local Development & HTTP/2 (Avoiding the Browser 6-Shape Limit)

Over plain `http://` (HTTP/1.1), browsers cap concurrent connections to **6 per origin** across all open tabs. Because every live shape holds open a long-poll or SSE connection, subscribing to 7+ shapes (or opening 2–3 tabs) stalls requests.

Slipstream runs **native HTTP/2** out of the box (`h2` over TLS and `h2c` over cleartext), which multiplexes hundreds of shape streams onto a single TCP connection—but **browsers only enable HTTP/2 over `https://`**:

1. **Connecting directly to Slipstream (e.g. with `slipstream.config.ts` in-process auth — no Caddy needed):**
   Generate a locally trusted certificate once with [`mkcert`](https://github.com/FiloSottile/mkcert) and start Slipstream with `--https` (`SLIPSTREAM_HTTPS=true` auto-discovers `localhost*.pem` in `.` or `.certs/`):
   ```bash
   mkcert -install && mkcert localhost
   DATABASE_URL="postgres://postgres:password@localhost:5432/mydb" \
   SLIPSTREAM_HTTPS="true" \
   npm start
   ```

2. **Proxying shapes through Next.js or another HTTP/1.1 dev server (without `slipstream.config.ts`):**
   If you proxy `/api/shape` through a framework dev server that only speaks HTTP/1.1 in local dev—such as **`next dev`** (even `next dev --experimental-https` still uses HTTP/1.1)—6 open shapes on `localhost:3000` will freeze page loads, Server Actions, and hot reload. Run [**Caddy**](https://caddyserver.com/) in front of your dev server so the browser talks HTTP/2 (`https://`) to Caddy while Caddy forwards HTTP/1.1 + HMR WebSockets to your app:
   ```bash
   caddy reverse-proxy --from https://localhost:3001 --to http://localhost:3000
   ```
   *(Only needed for local HTTP/1.1 dev servers—in production, Railway, Fly.io, Render, Vercel, and Cloudflare terminate TLS + HTTP/2 automatically at the edge.)*

---

## Deploy (Always-On Single Replica)

PostgreSQL replication slots allow one active listener at a time, so deploy as **1 always-on instance** with a small persistent disk (`/data`) — ideally **colocated in the same region as your Postgres database** for lowest WAL replication latency.

The database role in `DATABASE_URL` needs `REPLICATION`, `SELECT` on the synced tables, and must bypass row-level security on them (superuser, `BYPASSRLS`, or table owner without `FORCE ROW LEVEL SECURITY`): Postgres does not apply row-level security to logical replication, so a table whose policies apply to the role is refused. See [The database role](docs/deploy-tuning.md#the-database-role).

```bash
npm run deploy          # Interactive deployer (Railway, Fly.io, Render, or VPS)
                        # Auto-detects DB region from DATABASE_URL and recommends the closest provider region
```

You can also pass `--db-region <region>` (e.g. `us-east-1`, `eu-central-1`) or `--region <code>` (e.g. `iad`, `fra`, `frankfurt`, `us-east4-eqdc4a`) non-interactively.

### 1. Railway (~$1.50–$3/mo usage, covered by $5 Hobby credit)
Runs `node src/cli.ts` natively via `railway.json` (zero Docker):
```bash
npx @railway/cli init --name slipstream-ts
DATABASE_URL="postgres://user:pass@host/db?sslmode=require" npm run deploy:railway
```

### 2. Fly.io (~$4.14/mo — 512 MB Machine + 3 GB NVMe)
Configured in `fly.toml` (`auto_stop_machines = "off"`, `min_machines_running = 1`):
```bash
DATABASE_URL="postgres://user:pass@host/db?sslmode=require" npm run deploy:fly
```

### 3. Render (~$7.75/mo — Starter Always-On + 3 GB Disk)
1. Push this repo to GitHub.
2. Go to **Render Dashboard → Blueprints → New Blueprint Instance** and select the repo (`render.yaml` auto-configures the `/data` disk and `SLIPSTREAM_SECRET`; just paste `DATABASE_URL`).

### 4. Linux VPS — Hetzner / DigitalOcean (~$4–$6/mo)
```bash
sudo git clone https://github.com/slipstream-ts/slipstream.git /opt/slipstream-ts
sudo mkdir -p /var/lib/slipstream-ts
sudo tee /etc/slipstream-ts.env >/dev/null <<EOF
DATABASE_URL="postgres://user:pass@host/db?sslmode=require"
SLIPSTREAM_SECRET="$(openssl rand -hex 32)"
EOF
sudo cp /opt/slipstream-ts/deploy/slipstream-ts.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now slipstream-ts
```

---

## In-Process Auth & Row Scoping (`slipstream.config.ts`)

Normally with ElectricSQL, you have to deploy a separate backend API proxy to verify user tokens and inject row-level `where` filters before forwarding requests to Electric.

With Slipstream, you can skip the extra server and drop an optional **`slipstream.config.ts`** (or `.mts` / `.js` / `.mjs`) in your project root:
- **Auto-discovered on boot** (or specify a path via `SLIPSTREAM_CONFIG=./path/to/config.ts` or `slipstream-ts --config ./path/to/config.ts`; set `SLIPSTREAM_CONFIG=false` to disable).
- **`SLIPSTREAM_SECRET` becomes optional** when the config defines a shape or query policy so browsers can send `Authorization: Bearer <token>` directly to `/v1/shape`.
- **Safe multi-tenant defaults**: `Cache-Control` defaults to `private` (preventing cross-user CDN cache leaks), `401`/`403` responses keep CORS headers intact so client token refresh works, cross-user `handle` hijacking is rejected, and client `DELETE /v1/shape` calls are blocked unless `SLIPSTREAM_SECRET` or `onDelete` allows them.

### 1. Server: Declarative Table Policies in `slipstream.config.ts`

Install any auth SDK you want (`npm install @clerk/backend`, `jose`, `better-auth`, etc.) and declare fail-closed per-table policies with `defineConfig({ authenticate, tables })`:

```ts
// slipstream.config.ts
import { verifyToken } from "@clerk/backend";
import { defineConfig } from "slipstream-ts/server";

export default defineConfig({
  cors: { origins: ["https://app.example.com"] },
  // 1. Verify identity once per request (returning null/false -> 401 Unauthorized)
  async authenticate(request) {
    const token = request.headers.get("authorization")?.replace(/^Bearer\s+/i, "");
    if (!token) return null;

    const s = await verifyToken(token, {
      secretKey: process.env.CLERK_SECRET_KEY!,
    }).catch(() => null);
    return s?.sub ? { userId: s.sub, orgIds: s.orgs ?? [] } : null;
  },

  // 2. Fail-closed table map ("todos" -> "public"."todos", or "schema.table").
  //    Any table not listed here is automatically 403 Forbidden (both directly and in subqueries).
  tables: {
    todos: {
      // Object shorthand: scalars/1-item arrays -> `= $N` (O(1) WAL hash routing),
      // multi-item arrays -> `= ANY($N)`, null -> `IS NULL`
      where: (user) => ({ user_id: user.userId, deleted_at: null }),

      // Optional column ceiling: intersects narrower client `columns` AND blocks client
      // `where`, subqueries, or `subset__*` from probing or sorting on unexposed columns
      columns: ["id", "project_id", "title", "done"],
    },

    projects: {
      // Or pass full SQL `{ sql, params }` (or a static SQL string) when you need `OR`, `>`, etc.
      where: (user) => ({
        sql: "org_id = ANY($1) OR is_public = true",
        params: [user.orgIds],
      }),
      columns: ["id", "org_id", "name"],
    },

    announcements: {
      public: true, // Skips `authenticate` and defaults `Cache-Control: public`
    },
  },
});
```

#### Browser access, dashboard, limits and event webhooks

Add only the options you need to `defineConfig`. Keep your existing sync authorization. The example uses `SLIPSTREAM_SECRET` for sync and requires a separate `DASHBOARD_PASSWORD` environment variable.

```ts
import { defineConfig } from "slipstream-ts/server";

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
});
```

The server exports `SlipstreamEvent` from `slipstream-ts/server`. Check `event.type` to narrow the TypeScript type. Every event has an ISO `timestamp`. Payloads omit raw errors, credentials, SQL and row data.

| Event | When it fires | Details |
| --- | --- | --- |
| `memory_pressure`, `disk_pressure` | A pressure level changes. | `previousLevel`, `level` (normal, high or critical), `queryCount`, `rssBytes`, `heapUsedBytes` and `memorySource` (cgroup, host, macos, runtime or heap). `availableMemoryBytes` and `availableDiskBytes` come from the admission checks when known. macOS pressure levels have no byte estimate. |
| `replication_disconnected` | An established replication stream drops. | One alert per outage. Initial startup and intentional shutdown are excluded. |
| `replication_reconnected` | Replication resumes after an outage. | `downtimeMs`. After a storage failure, recovery waits for a successful commit. |
| `replication_lag` | Unconfirmed WAL reaches 64 MiB or falls back to 16 MiB. | `level` (high or normal) and `lagBytes`. |
| `storage_error` | SQLite reports a full disk or an I/O error. | `source` (request, replication or maintenance). Repeated errors within 10 seconds of each other share one alert. |
| `snapshot_failed` | An initial snapshot fails during loading or WAL replay. | `target` (shape or query) and `reason` (storage, wal_buffer or snapshot). At most one alert per 10 seconds. |

With `onEvent` enabled, the server checks the active replication slot on the schema check connection (every five seconds by default). `lagBytes` measures the gap between the current PostgreSQL WAL position and the slot’s confirmed flush position. Disabling schema checks also disables lag sampling.

Use the data for your own metrics, logs or alerts. The server never waits for the returned promise. Keep synchronous work short. Delivery is best effort with no retries. If eight calls are still pending, further notifications are dropped until a call finishes.

By default, browsers can read responses only from the same origin. For a separate frontend, add its exact origin (scheme, host and port, without a trailing slash) to `cors.origins`. Leave the array empty for a same-origin proxy. Set `cors.credentials` to `true` for cookies. An explicit `["*"]` allows all origins and cannot be combined with credentials. CORS does not authorize sync requests.

The dashboard is off by default. Set `dashboard.enabled` to `true` and supply `dashboard.password` through your secret manager. Use a nonempty printable ASCII password without surrounding spaces. The sync secret never enables the dashboard. Set `dashboard.path` to change the default `/dashboard` route.

Optional `limits` settings override the corresponding live-query environment defaults. Use `maxQueries` for the total cap and `queriesPerIdentity` for callers identified by an auth hook. Shared-secret callers count only toward the total. Use `idleMs`, `expireMs` and `queryGraceMs` for query lifetime, and `maxEvaluationMs`, `maxValueBytes` and `maxBuiltBytes` for evaluation budgets. Values must be nonnegative whole numbers.

### 2. Client: Connect `@electric-sql/client` Directly (Including Cross-Table Subqueries!)

Point `ShapeStream` (or `useShape`) straight at your Slipstream URL. Client `where` clauses — including nested `IN (SELECT ...)` subqueries — automatically inherit every referenced table's policy, just like Postgres RLS:

```ts
import { ShapeStream } from "@electric-sql/client";

const stream = new ShapeStream({
  url: "https://your-slipstream.up.railway.app/v1/shape",
  params: {
    table: "todos",
    // `todos` policy scopes `todos`, and `projects` policy automatically scopes `SELECT id FROM projects`!
    where: "done = $1 AND project_id IN (SELECT id FROM projects WHERE name = $2)",
    params: { "1": "false", "2": "Core" },
  },
  headers: {
    Authorization: async () => `Bearer ${await window.Clerk.session.getToken()}`,
  },
});
```

> **Performance tip — avoid shape proliferation:** Every distinct `(table, where, params)` tuple creates its own server-side shape (with its own initial Postgres snapshot and SQLite log). Scope shapes at coarse, stable boundaries (e.g. per user, org, workspace, or project) and do ephemeral UI filtering like live search-box typing in memory on the client (or via one-off `subset__*` queries) rather than creating a new shape on every keystroke.

### 3. Table Policy Options & Low-Level Hook Escape Hatch

Each entry in `tables` supports:
- **`public: true`** — allows unauthenticated reads (defaults `Cache-Control: public` when static; automatically downgrades to `private` if filtered via a subquery on a private table).
- **`allow: boolean | (user, ctx) => boolean | Response`** — extra role/entitlement gate (e.g. `allow: (u) => u.isAdmin`).
- **`where: record | sql | { sql, params } | (user, ctx) => ...`** — row-level policy `AND`ed onto every direct request or `IN (SELECT ...)` subquery touching that table (`undefined` values fail closed with `403`).
- **`columns: string[]`** — column allowlist ceiling for projection, `where`, subquery `SELECT`/`WHERE`, `subset__where`, and `subset__order_by`.
- **`cache: "private" | "public"`**, **`replica: "default" | "full"`**, **`headers: record | (user, ctx) => record`**.

Need custom HTTP routes (e.g. webhooks), `DELETE /v1/shape` authorization, or a dynamic low-level `shape(ctx)` hook?

```ts
export default defineConfig({
  async onRequest(request) {
    if (new URL(request.url).pathname === "/v1/whoami") {
      return Response.json({ ok: true });
    }
  },
  async onDelete({ hasValidSecret }) {
    return hasValidSecret; // Return true to allow DELETE /v1/shape, false for 403
  },
  // You can combine `onRequest` / `onDelete` with `authenticate` + `tables`,
  // or pass a low-level `shape({ request, shape, subset })` transform hook instead.
  authenticate: async (request) => /* ... */,
  tables: { /* ... */ },
});
```

If a hook throws, the client gets a generic 500 and the log names the hook with the error's type and code. The message is left out because it can hold credentials or request data. Catch the error in your hook to log more.

---

## PostgreSQL schema migrations

Run migrations in Postgres. With a normal database connection, the server checks subscribed tables at startup and every five seconds by default. Replication can also reveal a change on the next write. A failed catalog check is retried, so detection can take longer than one interval.

A dropped, renamed or recreated table, a change to column names, types, primary-key membership or nullability, or a change to enum labels causes affected shapes and live queries to refetch. An open SSE stream receives `must-refetch`. A request using a stale handle gets HTTP 409. The bundled client starts a fresh snapshot. Update queries and projections that reference removed or renamed columns before dropping the old columns.

A rewrite that leaves the watched metadata unchanged can go unnoticed. Examples include replacing the last column with an identical definition, reordering the same primary-key columns and using `ALTER COLUMN ... TYPE ... USING` to rewrite values without changing the type. Plan an explicit refresh of affected subscriptions for these migrations.

Set `SLIPSTREAM_SCHEMA_CHECK_INTERVAL_MS` to change the interval. Zero disables the catalog watcher, including the startup check. When embedding with a custom `pgStreamFactory`, set a positive `schemaCheckIntervalMs` to enable it.

## Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | *(required)* | Direct PostgreSQL URL. TLS follows libpq: `sslmode=require` (encrypt only), `verify-ca`, `verify-full`, plus `sslrootcert=/path/ca.pem` for a provider CA bundle (RDS, Supabase), `sslrootcert=system` for the OS trust store (implies `verify-full`, like libpq) and `sslcert`/`sslkey` for client certificates. `PGSSLMODE`/`PGSSLROOTCERT` work as fallbacks. Without `sslmode` the default is plaintext, but TLS settings switch it on: `sslrootcert=/path` alone means `verify-ca`, and `sslcert`/`sslkey` or a protocol version alone mean `prefer`. `ssl_min_protocol_version`, `ssl_max_protocol_version`, `require_auth` (`password`, `md5`, `scram-sha-256`, `none`, or `!method`) and `channel_binding` (`require` allows only SCRAM-SHA-256-PLUS over TLS, as in Neon's URLs) are enforced. An unknown or empty `sslmode`, or an option the client can't honour (`gssencmode=require`, `sslcrl`, `sslnegotiation=direct`), stops startup with an error instead of being ignored. The role needs the `REPLICATION` attribute. Check a new database with `node scripts/cloud-smoke.ts` (see the script header) |
| `SLIPSTREAM_CONFIG` | `slipstream.config.ts` | Optional path to in-process server configuration file |
| `SLIPSTREAM_SECRET` | *(required without a sync policy)* | Auth secret (`?secret=` or `Authorization: Bearer`). Responses authorised only by the `Authorization` header are sent `Cache-Control: private`, so a CDN keyed on the URL never replays them to callers without the secret; put the secret in the URL (`?secret=`, added by a trusted proxy) to keep CDN caching |
| `SLIPSTREAM_INSECURE` | `false` | Set `true` to allow unauthenticated local dev |
| `SLIPSTREAM_STORAGE_DIR` | `/data` or `./data` | Directory for persistent `shapes.sqlite` |
| `PORT` | `3000` | HTTP/HTTPS listen port |
| `SLIPSTREAM_HTTPS` | `false` | Set `true` (or pass `--https`) to serve HTTPS + ALPN HTTP/2 (`h2`), auto-discovering local `mkcert` certs. Accepts true/false, 1/0, yes/no, on/off; any other value stops startup |
| `SLIPSTREAM_TLS_CERT` | *(unset)* | Explicit path to TLS certificate PEM file (enables HTTPS + HTTP/2) |
| `SLIPSTREAM_TLS_KEY` | *(unset)* | Explicit path to TLS private key PEM file |
| `SLIPSTREAM_HTTP2` | `true` | Enable native HTTP/2 (`h2` over TLS and `h2c` cleartext alongside HTTP/1.1); set `false` for HTTP/1.1-only |
| `SLIPSTREAM_SHUTDOWN_TIMEOUT_MS` | `20000` | Grace period before forced exit. Zero keeps the default. Positive values below 1000 use 1000 ms. |
| `SLIPSTREAM_REPLICATION_STREAM_ID` | `default` | Suffix for derived replication names. Use lowercase letters, digits and underscores. Both default prefixes fit up to 40 bytes. |
| `SLIPSTREAM_REPLICATION_SLOT` | `slipstream_slot_default` | PostgreSQL logical replication slot name, up to 63 lowercase letters, digits or underscores |
| `SLIPSTREAM_PUBLICATION_NAME` | `slipstream_publication_default` | PostgreSQL publication name, up to 63 bytes |
| `SLIPSTREAM_SCHEMA_CHECK_INTERVAL_MS` | `5000` | How often to compare the catalog with the tables shapes and live queries were built on, to catch a dropped table, a schema change, or a partition attached with rows, detached or dropped, none of which Postgres announces on the replication stream, and row-level security that starts to apply to the server's role. The same check verifies the server's publication (dropped or renamed, `publish` narrowed, a table taken out or given a row filter or column list, replica identity no longer `FULL`), repairs it, and makes clients of the tables concerned refetch; a publication that had to be created again also restarts replication from a fresh slot (also checked at startup; `0` disables). Uses one extra Postgres connection |
| `SLIPSTREAM_SNAPSHOT_BATCH_SIZE` | `2000` | Rows per snapshot cursor fetch. Try `250` for wide rows on small machines. Smaller batches require more Postgres round trips. |
| `SLIPSTREAM_SNAPSHOT_WORKERS` | one per CPU, max 4 | Snapshot worker threads (`0` = main thread). Together they run up to 4 snapshot queries at once, each on its own Postgres connection (one per worker with more than 4 workers). Idle workers stop after 30 s |
| `SLIPSTREAM_SQLITE_CACHE_MB` | `64` | SQLite page cache size |
| `SLIPSTREAM_SQLITE_MMAP_MB` | `256` | SQLite memory-mapped I/O window (`0` disables) |
| `SLIPSTREAM_LIFTOFF_ONLY` | `true` | The CLI re-executes Node with `--liftoff-only` so the SQL parser's WebAssembly is never optimised (that briefly needs ~550 MB). Set `false` to keep V8's default; see `docs/deploy-tuning.md` |
| `SLIPSTREAM_LIVE_IDLE_MS` | off | Hibernate inactive queries after this many milliseconds. Keeps handles and offsets. Waking may require a new snapshot. |
| `SLIPSTREAM_LIVE_EXPIRE_MS` | off | Delete abandoned handles after this many milliseconds. Returning clients must refetch. Set above the longest expected reconnect gap. |
| `SLIPSTREAM_LIVE_MAX_QUERIES` | automatic | Memory and disk pressure govern new subscriptions. Set a positive value for an additional count cap. See [live query limits](docs/deploy-tuning.md#live-query-limits) |
| `SLIPSTREAM_LIVE_MAX_QUERIES_PER_IDENTITY` | `512` | Most live queries kept for one user that your auth hook names (`0` = no limit). Does not apply to `SLIPSTREAM_SECRET` or `SLIPSTREAM_INSECURE` callers |
| `SLIPSTREAM_LIVE_QUERY_GRACE_MS` | `60000` | A shape or live query a client asked for within this long is in use and is never deleted to make room |
| `SLIPSTREAM_LIVE_MAX_EVAL_MS` | `500` | Time budget in milliseconds for one synchronous evaluation step. The evaluator checks periodically and returns 400 when over budget (`0` disables) |
| `SLIPSTREAM_LIVE_MAX_VALUE_BYTES` | `1048576` | Estimated size limit for one value built by a live SQL expression (`repeat`, `lpad`, `\|\|`, `string_agg`, ...) |
| `SLIPSTREAM_LIVE_MAX_BUILT_BYTES` | `67108864` | Total estimated size of values built during one live SQL evaluation step |
| `SLIPSTREAM_LIVE_MAX_SQL_BYTES` | `262144` | Maximum SQL statement length in UTF-8 bytes |

The evaluation limits use whole numbers. Set either value limit to `0` to disable it. Value sizes are estimates based on JavaScript string lengths and collection contents. They do not cap process memory.

Live SQL regex operators and `regexp_replace` use a non-backtracking matcher. Patterns with backreferences or lookaround return HTTP 400. Capture references in replacement text are supported.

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

If Postgres is not reachable, the live suites are **skipped** and a warning is printed, so a green run without a database does not cover replication. Set `SLIPSTREAM_TEST_REQUIRE_PG=1` (for example in CI) to make the run fail instead.

### Upstream client suite

`npm run test:upstream` runs the unmodified upstream `@electric-sql/client` v1.5.28 Vitest suite (699 tests) against a live Slipstream server:

```bash
npm run test:setup -- --upstream   # clones electric-sql/electric at the matching tag and installs it (needs git and npm)
npm run test:upstream
```

Setup uses upstream’s pinned pnpm through Corepack or `npm exec`. The runner checks that upstream’s SSE cancellation patch was applied. If an earlier installation skipped it, set `UPSTREAM_REPO_DIR` to a fresh directory for both commands.

The checkout goes to `/tmp/electric-upstream` (set `UPSTREAM_REPO_DIR` to change it). Upstream's test helpers always connect to Postgres at `localhost:54321` as `postgres` / `password`, database `electric`. The runner forwards port 54321 to the host and port in `DATABASE_URL`, so any port works, but the database name must be `electric`.

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | `postgresql://postgres:password@127.0.0.1:5432/electric` | Postgres used by the live tests and `test:setup` |
| `SLIPSTREAM_TEST_REQUIRE_PG` | unset | `1` makes the live suites fail instead of skip when Postgres is unreachable |
| `SLIPSTREAM_TEST_UNPRIV_DATABASE_URL` | `DATABASE_URL` with `unprivileged:password` | Non-superuser connection for the permission-error tests |
| `UPSTREAM_REPO_DIR` | `/tmp/electric-upstream` | Where `test:setup -- --upstream` clones the upstream repo |
