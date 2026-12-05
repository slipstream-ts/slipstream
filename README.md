# electric-ts

Zero-dependency **TypeScript + Bun** (and Node.js 24+) implementation of the **ElectricSQL v1** Postgres-to-Shape sync engine (`100%` passing against all 699 `@electric-sql/client` tests).

Connects directly to PostgreSQL logical replication (`wal_level = logical`) over TCP/TLS and streams real-time `/v1/shape` logs via native `Bun.serve` + `bun:sqlite` (falling back to `node:http` + `node:sqlite` on Node 24+) — no Elixir, no Docker, and no Nginx required.

---

## Local Quick Start

Requires **Bun 1.2+** (or Node.js 24+) and PostgreSQL with `wal_level = logical`:

```bash
DATABASE_URL="postgres://postgres:password@localhost:5432/mydb" \
ELECTRIC_INSECURE="true" \
bun start
```

---

## Deploy (Always-On Single Replica)

PostgreSQL replication slots allow one active listener at a time, so deploy as **1 always-on instance** with a small persistent disk (`/data`):

```bash
bun run deploy          # Interactive deployer (Railway, Fly.io, Render, or VPS)
```

### 1. Railway (~$1.50–$3/mo usage, covered by $5 Hobby credit)
Runs `bun src/cli.ts` natively via `railway.json` (zero Docker):
```bash
npx @railway/cli init --name electric-ts
DATABASE_URL="postgres://user:pass@host/db?sslmode=require" bun run deploy:railway
```

### 2. Fly.io (~$4.14/mo — 512 MB Machine + 3 GB NVMe)
Configured in `fly.toml` (`auto_stop_machines = "off"`, `min_machines_running = 1`, `oven/bun:1-slim`):
```bash
DATABASE_URL="postgres://user:pass@host/db?sslmode=require" bun run deploy:fly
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

```bash
bun test              # Bun test suite (default)
npm run test:node     # Node 24 test suite
npm run typecheck     # Strict tsc --noEmit
```
