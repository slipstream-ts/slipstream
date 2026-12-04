# electric-ts

A zero-runtime-dependency **Node.js + TypeScript** re-implementation of **ElectricSQL's v1 HTTP Shape Sync Engine** (`packages/sync-service` + `@electric-sql/client`).

Runs natively on **Node.js 24+** (using Node's built-in TypeScript stripping, `node:sqlite`, `node:net`, `node:http`, and `node:crypto`) as well as **Bun**, with zero external runtime packages.

---

## Features

* **Direct PostgreSQL v3 Wire, TLS (`sslmode=require`) & `pgoutput` Logical Replication (`src/pg/`)**
  * Speaks PostgreSQL's binary v3 wire protocol directly over TCP & TLS (`SSLRequest` + `node:tls` socket upgrade supporting `sslmode=disable|allow|prefer|require|no-verify|verify-ca|verify-full` for Neon, Supabase, RDS, and Railway Postgres; `StartupMessage`; `Trust` / `Cleartext` / `MD5` / `SCRAM-SHA-256` auth; Simple & Extended Query pipelining; bounded `Execute(maxRows)` portal batch streaming; `CREATE_REPLICATION_SLOT ... NOEXPORT_SNAPSHOT`; and `START_REPLICATION` in `CopyBoth` mode).
  * **Multi-Threaded Snapshot Worker Pool (`src/pg/snapshot-worker.ts`)**: Offloads large `REPEATABLE READ` table snapshots onto background `node:worker_threads` workers and streams rows in bounded portal batches so live WAL ingestion and SSE / long-poll fan-out on the main thread never stall.
  * Full binary `pgoutput` encoder & decoder (`Begin`, `Commit`, `Origin`, `Relation`, `Type`, `Insert`, `Update`, `Delete`, `Truncate`, `Message`, unchanged `TOAST` column reconstruction, and `StandbyStatusUpdate` LSN acknowledgements).
  * **Automatic `PublicationManager` (`src/pg/publication-manager.ts`)**: Automatically creates and updates PostgreSQL `PUBLICATION`s (`ALTER PUBLICATION ... ADD/DROP TABLE`), acquires `LOCK TABLE ... IN SHARE MODE` to close visibility gaps, upgrades subscribed tables to `REPLICA IDENTITY FULL`, and reference-counts shared relations across shapes.
* **Snapshot Visibility (`xmin`/`xmax`/`xip_list`) & Byte-Size Log Chunking (`src/pg/xid.ts`, `src/engine/log-chunker.ts`)**
  * Captures `pg_current_snapshot()` alongside `pg_current_wal_lsn()`, emits `snapshot-end` control messages, filters parallel in-flight (`xip_list`) vs. already-visible commits using 32-bit wraparound-safe XID arithmetic, and splits shape logs along configurable byte-size thresholds (`ELECTRIC_SHAPE_CHUNK_BYTES_THRESHOLD`).
* **PostgreSQL-Faithful SQL `WHERE` Compiler, Subqueries & Partitioned Tables (`src/where/`, `src/engine/`)**
  * Lexer + recursive-descent AST parser + 3-valued (`TRUE` / `FALSE` / `NULL`) SQL evaluator (`AND`, `OR`, `NOT`, `IS [NOT] NULL`, `IS [NOT] DISTINCT FROM`, `IN`, `BETWEEN`, `LIKE` / `ILIKE`, `= ANY($1)`, `@>`, `<@`, `&&`, `::` casts, `ARRAY[...]`, `COALESCE`, `GREATEST`, `LEAST`, `NULLIF`, `CONCAT`, `LOWER`, `UPPER`).
  * **Multi-Level Subquery Shapes (`src/engine/subquery-tags.ts`)**: Supports `WHERE col IN (SELECT ...)` and `NOT IN (SELECT ...)`, composite tuples `(a, b) IN (SELECT x, y FROM ...)`, multi-level nested dependency chains, DNF `active_conditions`, MD5 value-hashed `tags` / `removed_tags`, live move-in snapshots, and `event: "move-out"` pattern messages.
  * **Partitioned PostgreSQL Tables (`src/engine/partitions.ts`)**: Routes child partition DML (including dynamically attached partitions discovered mid-stream) to parent root shapes and cascades `TRUNCATE` bidirectionally without disturbing sibling partition shapes.
  * **O(1) Equality Router**: Conjunctive equality indexing (`WHERE tenant_id = $1`) + reverse row-membership tracking across thousands of active Shapes.
* **Structured Subset Snapshots (`src/where/subset.ts`, `src/http/handler.ts`)**
  * Supports on-demand subset snapshots via `GET` (`subset__where`, `subset__params`, `subset__order_by`, `subset__limit`, `subset__offset`, `subset__where_expr`, `subset__order_by_expr`) and `POST /v1/shape` JSON bodies, compiling structured expression ASTs and returning `{ metadata, data }` with `electric-snapshot: true`.
* **Durable SQLite Shape Log, Zero-Copy JSON Streaming & Fault Isolation (`src/storage/`, `src/engine/`)**
  * Persists Shape metadata, append-only logs, chunk checkpoints, row states, and `last_applied_lsn` in `node:sqlite` (`WAL` mode) so existing client `handle`s and `offset`s survive server restarts without `409 must-refetch` storms.
  * **Zero-Copy Pre-Serialized JSON Chunk Streaming (`readChunkRaw`)**: Serves cached/SQLite shape log slices directly as UTF-8 JSON chunks without `JSON.parse` / `JSON.stringify` round-trips per HTTP request.
  * **Per-Shape Fault Isolation**: Isolates unexpected per-shape errors to a targeted `409 must-refetch` invalidation without interrupting the WAL replication loop or sibling shapes.
* **Full `/v1/shape` HTTP API + TypeScript Client (`src/http/`, `src/client/`)**
  * `GET /v1/shape`, `POST /v1/shape`, `DELETE /v1/shape`, `GET /v1/health`, `log=full|changes_only`, `offset=-1|now|<lsn>_<op>`, `live=true` long-polling with rotating `electric-cursor`, `live_sse=true` Server-Sent Events, `columns` projection, `replica=default|full`, `ETag` / `304 Not Modified`, `Cache-Control`, and `ELECTRIC_SECRET` auth.
  * Verified **699 / 699 (100%)** passing against the unmodified upstream `@electric-sql/client` v1.5.28 Vitest suite on live PostgreSQL 17.

---

## Quick Start

Requires PostgreSQL configured with `wal_level = logical`:

```bash
# Run with Node.js 24+ (zero install / zero build step required)
DATABASE_URL="postgres://postgres:password@localhost:5432/mydb?sslmode=prefer" \
ELECTRIC_STORAGE_DIR="./data" \
ELECTRIC_INSECURE="true" \
node src/cli.ts
```

---

## Always-On Single-Replica Cloud Deployment

PostgreSQL logical replication slots require a **single, always-on 24/7 process** (never scale-to-zero or multi-replica) backed by a small persistent disk (`/data`) so clients keep their `handle` and `offset` cursors across restarts without `409 must-refetch` storms.

All four supported targets share the exact same `src/cli.ts` entrypoint and lock replicas to `1` with auto-stop disabled. You can run the interactive deployer (`scripts/deploy.ts`) or each provider's commands directly:

```bash
npm run deploy            # Interactive target picker (prompts for DATABASE_URL & generates ELECTRIC_SECRET)
npm run deploy:railway    # Railway one-liner
npm run deploy:fly        # Fly.io one-liner
npm run deploy:render     # Render Blueprint guide
npm run deploy:vps        # Linux VPS systemd guide
```

### 1. Railway (`railway.json` — Zero Docker, Native Node 24)
```bash
# First-time setup (creates project + service, attaches /data volume in dashboard or CLI, sets vars, deploys):
npx @railway/cli init --name electric-ts
DATABASE_URL="postgres://user:pass@host/db?sslmode=require" npm run deploy:railway
# Generate public HTTPS domain:
npx @railway/cli domain
```
*(In the Railway dashboard, ensure a Volume is mounted at `/data` on the `electric-ts` service so `/data/shapes.sqlite` persists across redeploys.)*

### 2. Fly.io (`fly.toml` — Always-On 512 MB Machine + 3 GB NVMe)
```bash
# Provisions the app, 3 GB `/data` volume, secrets, and a single non-autostopping machine (`--ha=false`):
DATABASE_URL="postgres://user:pass@host/db?sslmode=require" npm run deploy:fly

# Or directly with `flyctl`:
fly apps create electric-ts
fly volumes create electric_data --size 3 --yes
fly secrets set DATABASE_URL="postgres://..." ELECTRIC_SECRET="$(openssl rand -hex 32)"
fly deploy --ha=false
```

### 3. Render (`render.yaml` — Always-On Starter Blueprint + 3 GB Disk)
1. Push this repo to GitHub and open **Render Dashboard → Blueprints → New Blueprint Instance**.
2. Select your repo — Render reads `render.yaml` (`plan: starter` always-on, `numInstances: 1`, 3 GB `/data` disk, auto-generated `ELECTRIC_SECRET`) and prompts only for `DATABASE_URL`.

### 4. Bare Linux VPS — Hetzner / DigitalOcean / Lightsail (`deploy/electric-ts.service`)
```bash
# On any Ubuntu/Debian VM with Node.js 24+ installed:
sudo git clone https://github.com/<you>/electric-ts.git /opt/electric-ts
sudo mkdir -p /var/lib/electric-ts
sudo tee /etc/electric-ts.env >/dev/null <<EOF
DATABASE_URL="postgres://user:pass@host/db?sslmode=require"
ELECTRIC_SECRET="$(openssl rand -hex 32)"
EOF
sudo chmod 600 /etc/electric-ts.env
sudo cp /opt/electric-ts/deploy/electric-ts.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now electric-ts
```

### 5. Putting Cloudflare CDN in Front of Any Host Above (Replaces Nginx / Varnish — $0/mo)
1. In Cloudflare DNS, add a `CNAME` record (e.g. `sync.yourdomain.com` → your Railway / Fly / Render hostname, or an `A` record to your VPS IP) with **Proxy status: Proxied (orange cloud ON)**.
2. Set Cloudflare **SSL/TLS → Full (strict)**.
3. Done — Cloudflare automatically terminates TLS, multiplexes browser shapes over **HTTP/2 & HTTP/3**, and caches `/v1/shape` snapshot chunks globally at the edge using `electric-ts`'s built-in `Cache-Control` and `ETag` headers.

---

## Resource Footprint & Monthly Hosting Cost

Measured in live production (`electric-ts` on Node 24 replicating over TLS from Neon Postgres 17):

* **Idle / Steady-State RAM**: **~105 MB RSS** (`0.10 GB`)
* **Active Load RAM** *(hundreds of shapes + worker snapshot pool)*: **~200 – 380 MB** (512 MB ceiling is plenty for typical SaaS apps; 1 GB for very large shape sets)
* **Steady-State CPU**: **~0.0003 – 0.01 vCPU** (< 1% of 1 shared vCPU)
* **Persistent Disk (`/data/shapes.sqlite`)**: **~85 MB baseline**, typically **0.5 – 3 GB** in production because automatic log compaction (`autoCompactThreshold`) collapses historical `insert` + `update` chains per row key.

### Estimated Monthly Cost (24/7 Always-On + 3 GB Persistent Disk + Free Cloudflare CDN)

| Provider | Config File | Instance Spec | Compute Cost | 3 GB Disk | **Total / Month** |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Railway** | `railway.json` | Usage-based (~105–250 MB RAM, <0.01 vCPU) | ~$1.15 – $2.60/mo *(usage)* | ~$0.15 – $0.45/mo | **~$1.50 – $3.00/mo** *(covered inside the $5/mo Hobby credit)* |
| **Fly.io** | `fly.toml` | `shared-cpu-1x`, 512 MB RAM (`min_machines_running = 1`) | $3.69/mo | $0.45/mo ($0.15/GB) | **~$4.14/mo** *(~$2.64/mo on 256 MB)* |
| **Hetzner / DO VPS** | `deploy/electric-ts.service` | CX22 / Basic Droplet (2–4 GB RAM, 20–40 GB NVMe) | $4.00 – $6.00/mo | Included | **~$4.00 – $6.00/mo** |
| **Render** | `render.yaml` | `starter` Always-On (0.5 CPU, 512 MB RAM) | $7.00/mo flat | $0.75/mo ($0.25/GB) | **~$7.75/mo** |
| **Cloudflare CDN** *(in front of any above)* | DNS Proxy (Orange Cloud) | Edge TLS + HTTP/2/3 + Global Chunk Caching | **$0/mo** (Free plan) | — | **$0/mo** |

### Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | *(required)* | PostgreSQL connection string (`postgres://...`) |
| `ELECTRIC_PORT` / `PORT` | `3000` | HTTP listen port |
| `HOST` | `0.0.0.0` | HTTP bind address |
| `ELECTRIC_STORAGE_DIR` | *(in-memory)* | Directory for persistent SQLite shape storage (`shapes.sqlite`) |
| `SQLITE_PATH` | `:memory:` | Explicit SQLite file path (overrides `ELECTRIC_STORAGE_DIR`) |
| `ELECTRIC_SECRET` | *(none)* | Shared secret verified via `?secret=` or `Authorization: Bearer` |
| `ELECTRIC_INSECURE` | `false` | Set `true` to disable `ELECTRIC_SECRET` enforcement |
| `ELECTRIC_REPLICATION_STREAM_ID` | `default` | Namespace suffix for default slot & publication names |
| `ELECTRIC_REPLICATION_SLOT` | `electric_ts_slot_<stream_id>` | PostgreSQL logical replication slot name |
| `ELECTRIC_PUBLICATION_NAME` | `electric_ts_publication_<stream_id>` | PostgreSQL publication name |
| `ELECTRIC_SHAPE_CHUNK_BYTES_THRESHOLD` | `10485760` (10 MB) | Byte threshold per shape log chunk |
| `ELECTRIC_CACHE_MAX_AGE` | `60` | Non-live `Cache-Control` `max-age` (seconds) |
| `ELECTRIC_CACHE_STALE_AGE` | `300` | Non-live `Cache-Control` `stale-while-revalidate` (seconds) |

---

## Running Tests & Typecheck

```bash
npm test              # Runs all 59 tests on stock Node.js 24+ (node --test)
npm run test:bun      # Runs all 59 tests on Bun
npm run test:upstream # Runs all 699 upstream @electric-sql/client Vitest tests against live Postgres
npm run typecheck     # Strict tsc --noEmit check
```
