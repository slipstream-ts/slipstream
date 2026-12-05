# electric-ts

Zero-dependency **TypeScript + Node.js 24** implementation of the **ElectricSQL v1** Postgres-to-Shape sync engine (`100%` passing against all 699 `@electric-sql/client` tests).

Connects directly to PostgreSQL logical replication (`wal_level = logical`) over TCP/TLS and streams real-time `/v1/shape` logs backed by built-in `node:sqlite` — no Elixir, no Docker, and no Nginx required.

---

## Local Quick Start

Requires **Node.js 24+** (or Bun) and PostgreSQL with `wal_level = logical`:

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

## In-Process Auth & Row Scoping (`electric.proxy.ts`)

Instead of deploying a separate backend proxy in front of Electric, drop an optional `electric.proxy.ts` in the project root (or set `ELECTRIC_PROXY=./path/to/proxy.ts`). `electric-ts` auto-loads it on startup and runs every `/v1/shape` request through it:

```ts
// electric.proxy.ts — e.g. `npm install @clerk/backend`
import { verifyToken } from "@clerk/backend";
import { defineProxy } from "./src/index.ts";

export default defineProxy(async ({ request, shape }) => {
  const token = request.headers.get("authorization")?.replace(/^Bearer\s+/i, "");
  if (!token) return Response.json({ error: "Missing token" }, { status: 401 });

  const session = await verifyToken(token, {
    secretKey: process.env.CLERK_SECRET_KEY!,
  }).catch(() => null);
  if (!session?.sub) return Response.json({ error: "Invalid token" }, { status: 401 });

  if (shape.table === "todos") {
    // Appends `(client_where) AND (user_id = $N)` with automatic $1..$n renumbering
    return { andWhere: { sql: "user_id = $1", params: [session.sub] } };
  }
  return Response.json({ error: "Forbidden table" }, { status: 403 });
});
```

---

## Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | *(required)* | Direct PostgreSQL URL (`?sslmode=require` supported for Neon/Supabase/RDS) |
| `ELECTRIC_PROXY` | `electric.proxy.ts` | Optional path to in-process auth/scoping proxy module |
| `ELECTRIC_SECRET` | *(required if no proxy)* | Auth secret (`?secret=` or `Authorization: Bearer`) |
| `ELECTRIC_INSECURE` | `false` | Set `true` to allow unauthenticated local dev |
| `ELECTRIC_STORAGE_DIR` | `/data` or `./data` | Directory for persistent `shapes.sqlite` |
| `PORT` | `3000` | HTTP listen port |
| `ELECTRIC_REPLICATION_SLOT` | `electric_ts_slot_default` | PostgreSQL logical replication slot name |
| `ELECTRIC_PUBLICATION_NAME` | `electric_ts_publication_default` | PostgreSQL publication name |

---

## Tests

```bash
npm test              # Node 24 test suite (59 tests)
npm run test:bun      # Bun test suite
npm run typecheck     # Strict tsc --noEmit
```
