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

## Demo

A live todo list that syncs across every open window, using the official `@electric-sql/client` against `electric-ts` and your own Postgres. One command, same requirements as above:

```bash
npm run demo            # then open http://localhost:4000/split
```

![Two browser clients and a psql pane staying in sync](examples/todo/docs/demo.gif)

It creates an `electric_demo` database, starts the sync service, and serves the app. Reads stream through `electric-ts`; writes are plain SQL behind a small API; rows changed straight from `psql` show up too. The code and a walkthrough are in [`examples/todo`](examples/todo), including how to point TanStack DB at the same endpoints.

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

## Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | *(required)* | Direct PostgreSQL URL (`?sslmode=require` supported for Neon/Supabase/RDS) |
| `ELECTRIC_SECRET` | *(required in prod)* | Auth secret (`?secret=` or `Authorization: Bearer`) |
| `ELECTRIC_INSECURE` | `false` | Set `true` to allow unauthenticated local dev |
| `ELECTRIC_STORAGE_DIR` | `/data` or `./data` | Directory for persistent `shapes.sqlite` |
| `PORT` | `3000` | HTTP listen port |
| `ELECTRIC_REPLICATION_SLOT` | `electric_ts_slot_default` | PostgreSQL logical replication slot name |
| `ELECTRIC_PUBLICATION_NAME` | `electric_ts_publication_default` | PostgreSQL publication name |

---

## Tests

Requires **Node.js 24+**. Most tests run without a database, but the live Postgres suites need PostgreSQL 16+ with `wal_level = logical`.

```bash
npm install
npm run typecheck     # Strict tsc --noEmit

# One-time setup: creates the database in DATABASE_URL and the `unprivileged`
# role the permission tests use, and checks wal_level. Safe to re-run.
npm run test:setup

npm test              # Node 24 test suite (59 tests)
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
