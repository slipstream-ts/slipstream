import { CONFIGURATION_PAGE } from "./configuration";
import type { DocGroup } from "./types";

export const GETTING_STARTED_GROUP: DocGroup = {
  id: "getting-started",
  code: "01",
  title: "Getting Started",
  pages: [
    {
      slug: "quickstart",
      groupId: "getting-started",
      title: "Quickstart",
      shortTitle: "Quickstart",
      description:
        "What you need to run Slipstream and the steps to go from local Postgres to live synced data in production.",
      blocks: [
        {
          type: "heading",
          id: "prerequisites",
          level: 2,
          text: "Prerequisites",
        },
        {
          type: "list",
          items: [
            "**Node.js 24+** (or Bun) — required for native TypeScript execution and built-in `node:sqlite`. With `nvm`, run `nvm use`.",
            "**PostgreSQL 14+** with `wal_level = logical` enabled and a direct (non-pooled) connection string.",
          ],
        },
        {
          type: "heading",
          id: "next-steps",
          level: 2,
          text: "Next steps",
        },
        {
          type: "paragraph",
          text: "Before deploying, check [Configuration](/docs/configuration) to decide which browser origins can connect and whether to enable the dashboard.",
        },
        {
          type: "roadmap",
          steps: [
            {
              step: "01",
              options: [
                {
                  title: "Postgres Setup",
                  description: "Enable wal_level = logical on your database",
                  href: "/docs/postgres-setup",
                },
              ],
            },
            {
              step: "02",
              options: [
                {
                  title: "Deployment",
                  description: "Run npm run deploy or start locally",
                  href: "/docs/deployment",
                },
              ],
            },
            {
              step: "03",
              options: [
                {
                  title: "Integrated Auth",
                  pill: { text: "Recommended", variant: "recommended" },
                  description: "Verify sessions & scope tables in slipstream.config.ts",
                  href: "/docs/integrated-auth",
                },
                {
                  title: "Proxy Auth",
                  pill: { text: "Legacy", variant: "muted" },
                  description: "",
                  href: "/docs/proxy-auth",
                },
              ],
            },
            {
              step: "04",
              options: [
                {
                  title: "Query Sync",
                  pill: { text: "Recommended", variant: "recommended" },
                  description: "Stream live SQL into TanStack DB with optimistic writes",
                  href: "/docs/query-sync",
                },
                {
                  title: "Shape Sync",
                  pill: { text: "Legacy", variant: "muted" },
                  description: "",
                  href: "/docs/shape-sync",
                },
              ],
            },
          ],
        },
      ],
    },
    {
      slug: "postgres-setup",
      groupId: "getting-started",
      title: "Postgres Setup",
      shortTitle: "Postgres Setup",
      description:
        "Configure logical replication, TLS, and permissions on Neon, Supabase, AWS RDS, or self-hosted PostgreSQL.",
      blocks: [
        {
          type: "heading",
          id: "required-settings",
          level: 2,
          text: "Required PostgreSQL configuration",
        },
        {
          type: "list",
          items: [
            "**`wal_level = logical`** — Required for `pgoutput` logical replication.",
            "**Direct (non-pooled) connection string** — Replication connections cannot go through transaction poolers like PgBouncer. Always use the direct Postgres host.",
            "**Role permissions** — The database user needs `REPLICATION` privilege, `SELECT` on synced tables, and permission to create/update the publication and set `REPLICA IDENTITY FULL` on subscribed tables.",
            "**Row-level security** — Postgres does not apply it to logical replication, so Slipstream refuses a table whose policies apply to this role. Use a superuser, a role with `BYPASSRLS`, or the table owner without `FORCE ROW LEVEL SECURITY`, then limit rows per user with [table policies](/docs/integrated-auth#table-policies). See [the database role](https://github.com/slipstream-ts/slipstream/blob/main/docs/deploy-tuning.md#the-database-role).",
          ],
        },
        {
          type: "heading",
          id: "cloud-providers",
          level: 2,
          text: "Hosted Postgres providers",
        },
        {
          type: "table",
          headers: ["Provider", "Logical Replication", "Connection Notes"],
          rows: [
            [
              "**Neon**",
              "Enable **Logical Replication** in Project Settings → Logical Replication.",
              "Use the **direct** (non-`-pooler`) hostname with `?sslmode=require`.",
            ],
            [
              "**Supabase**",
              "Enabled by default (`wal_level = logical`).",
              "Use the **Direct connection** (`db.<ref>.supabase.co:5432`) or Session pooler if IPv4 is required, with `?sslmode=require`.",
            ],
            [
              "**AWS RDS / Aurora**",
              "Set `rds.logical_replication = 1` in your DB parameter group and reboot.",
              "Connect with `?sslmode=require`. Grant `rds_replication` role to the sync user.",
            ],
            [
              "**Self-hosted Postgres**",
              "Set `wal_level = logical` in `postgresql.conf` and restart.",
              "Ensure `max_replication_slots >= 4` and `max_wal_senders >= 4`.",
            ],
          ],
        },
        {
          type: "heading",
          id: "dedicated-role",
          level: 2,
          text: "Creating a dedicated sync role (self-hosted)",
        },
        {
          type: "code",
          language: "sql",
          filename: "setup-role.sql",
          code: `CREATE ROLE slipstream_sync WITH LOGIN REPLICATION PASSWORD 'strong-password';
GRANT USAGE ON SCHEMA public TO slipstream_sync;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO slipstream_sync;`,
        },
        {
          type: "callout",
          variant: "note",
          title: "REPLICA IDENTITY FULL",
          text: "`PublicationManager` automatically upgrades subscribed tables to `REPLICA IDENTITY FULL` (under `LOCK TABLE ... IN SHARE MODE`) so `UPDATE` and `DELETE` events include old column values required for `WHERE` filter transitions. If your role does not own the table, run `ALTER TABLE your_table REPLICA IDENTITY FULL;` during migrations.",
        },
      ],
    },
    CONFIGURATION_PAGE,
    {
      slug: "deployment",
      groupId: "getting-started",
      title: "Deployment",
      shortTitle: "Deployment",
      description:
        "Run Slipstream locally or deploy as an always-on single replica with persistent disk on Railway, Fly.io, Render, or a Linux VPS.",
      blocks: [
        {
          type: "heading",
          id: "local-dev",
          level: 2,
          text: "Local development",
        },
        {
          type: "paragraph",
          text: "Start Slipstream locally in one command against any Postgres database with `wal_level = logical`:",
        },
        {
          type: "code",
          language: "bash",
          filename: "terminal",
          code: `DATABASE_URL="postgres://postgres:password@localhost:5432/mydb" \\
HOST=127.0.0.1 SLIPSTREAM_INSECURE="true" \\
npx slipstream-ts`,
        },
        {
          type: "callout",
          variant: "tip",
          title: "Subscribing to 6+ streams locally?",
          text: "Browsers cap plain HTTP/1.1 connections at 6 per origin. Follow [Local Dev & HTTP/2](/docs/local-http2) to enable local HTTPS + HTTP/2 in two commands.",
        },
        {
          type: "callout",
          variant: "tip",
          title: "Install a fixed version in production",
          text: "`npx slipstream-ts` is meant for trying Slipstream and for local development: it can pick a newer version when it restarts, and it may need the npm registry to start. On a server, run `npm install --save-exact slipstream-ts`, commit the lockfile and set the start script to `slipstream-ts`.",
        },
        {
          type: "callout",
          variant: "warning",
          title: "Production: always deploy 1 always-on replica with persistent storage",
          text: "PostgreSQL logical replication slots allow one active consumer at a time. Run **1 always-on instance** (no scale-to-zero, no multi-replica horizontal scaling on the same slot) with a small persistent volume mounted at `/data` for `shapes.sqlite`, colocated in the **same region as your Postgres database**.",
        },
        {
          type: "heading",
          id: "interactive-deployer",
          level: 2,
          text: "Interactive CLI deployer",
        },
        {
          type: "paragraph",
          text: "Include [slipstream.config.ts](/docs/configuration) in the deployed working directory if you use it. Set secrets in your hosting provider. The built-in deploy script inspects your `DATABASE_URL` (for Neon, Supabase, RDS, etc.) to detect your database region and recommends the closest provider region:",
        },
        {
          type: "code",
          language: "bash",
          filename: "terminal",
          code: `npm run deploy
# Or pass region flags non-interactively:
npm run deploy -- --db-region us-east-1 --region iad`,
        },
        {
          type: "heading",
          id: "railway",
          level: 2,
          text: "1. Railway (~$1.50–$3/mo)",
        },
        {
          type: "paragraph",
          text: "Runs `node src/cli.ts` natively via `railway.json` (zero Docker) and automatically uses `RAILWAY_VOLUME_MOUNT_PATH` when a volume is attached:",
        },
        {
          type: "code",
          language: "bash",
          filename: "terminal",
          code: `npx @railway/cli init --name slipstream-ts
DATABASE_URL="postgres://user:pass@host/db?sslmode=require" npm run deploy:railway`,
        },
        {
          type: "heading",
          id: "fly",
          level: 2,
          text: "2. Fly.io (~$4.14/mo — 512 MB Machine + 3 GB NVMe)",
        },
        {
          type: "paragraph",
          text: "Pre-configured in `fly.toml` with `auto_stop_machines = \"off\"` and `min_machines_running = 1`:",
        },
        {
          type: "code",
          language: "bash",
          filename: "terminal",
          code: `DATABASE_URL="postgres://user:pass@host/db?sslmode=require" npm run deploy:fly`,
        },
        {
          type: "heading",
          id: "render",
          level: 2,
          text: "3. Render (~$7.75/mo — Starter Always-On + 3 GB Disk)",
        },
        {
          type: "list",
          ordered: true,
          items: [
            "Push your repository (including `slipstream.config.ts` if used) to GitHub.",
            "Open **Render Dashboard → Blueprints → New Blueprint Instance** and select the repo.",
            "`render.yaml` automatically provisions the `/data` persistent disk and generates `SLIPSTREAM_SECRET` — just paste `DATABASE_URL`.",
          ],
        },
        {
          type: "heading",
          id: "linux-vps",
          level: 2,
          text: "4. Linux VPS — Hetzner / DigitalOcean (~$4–$6/mo)",
        },
        {
          type: "paragraph",
          text: "Install Node.js 24+ and run Slipstream as a `systemd` unit using the included `deploy/slipstream-ts.service`:",
        },
        {
          type: "code",
          language: "bash",
          filename: "terminal",
          code: `sudo git clone https://github.com/slipstream-ts/slipstream.git /opt/slipstream-ts
sudo mkdir -p /var/lib/slipstream-ts
sudo tee /etc/slipstream-ts.env >/dev/null <<EOF
DATABASE_URL="postgres://user:pass@host/db?sslmode=require"
SLIPSTREAM_SECRET="$(openssl rand -hex 32)"
EOF
sudo cp /opt/slipstream-ts/deploy/slipstream-ts.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now slipstream-ts`,
        },
      ],
    },
    {
      slug: "local-http2",
      groupId: "getting-started",
      title: "Local Dev & HTTP/2",
      shortTitle: "Local Dev & HTTP/2",
      description:
        "Avoid the browser 6-connection HTTP/1.1 cap in local development using built-in HTTPS + HTTP/2 or Caddy.",
      blocks: [
        {
          type: "heading",
          id: "why-http2-matters",
          level: 2,
          text: "Why browsers stall after 6 shapes on http://",
        },
        {
          type: "paragraph",
          text: "Over plain `http://` (HTTP/1.1), browsers enforce a hard cap of **6 concurrent TCP connections per origin** shared across all open tabs. Because every live shape holds open a long-poll or SSE connection, subscribing to 7+ shapes — or opening 2–3 tabs — stalls new shape requests, API calls, and hot reload.",
        },
        {
          type: "paragraph",
          text: "Slipstream runs **native HTTP/2** out of the box (`h2` over TLS and `h2c` over cleartext), multiplexing hundreds of shape streams onto a single TCP connection. However, **browsers only enable HTTP/2 over `https://`**.",
        },
        {
          type: "heading",
          id: "direct-https-mkcert",
          level: 2,
          text: "Option 1: Built-in HTTPS with mkcert (recommended)",
        },
        {
          type: "paragraph",
          text: "If your browser connects directly to Slipstream (for example with `slipstream.config.ts` in-process auth), generate a locally trusted certificate once with [mkcert](https://github.com/FiloSottile/mkcert) and start Slipstream with `--https` or `SLIPSTREAM_HTTPS=true`:",
        },
        {
          type: "code",
          language: "bash",
          filename: "terminal",
          code: `# One-time local CA + localhost cert
mkcert -install && mkcert localhost

# Auto-discovers localhost*.pem in ".", ".certs/", or "certs/"
DATABASE_URL="postgres://postgres:password@localhost:5432/mydb" \\
SLIPSTREAM_HTTPS="true" \\
npm start`,
        },
        {
          type: "paragraph",
          text: "You can also pass explicit certificate paths via `--tls-cert` / `--tls-key` or `SLIPSTREAM_TLS_CERT` / `SLIPSTREAM_TLS_KEY`. When TLS is enabled, Slipstream negotiates ALPN `h2` automatically with `http/1.1` fallback.",
        },
        {
          type: "heading",
          id: "proxying-through-next-dev",
          level: 2,
          text: "Option 2: Proxying through your dev server (Caddy)",
        },
        {
          type: "paragraph",
          text: "If you use [Proxy Auth](/docs/proxy-auth) and forward `/api/shape` or `/api/query` through a local dev server that only speaks HTTP/1.1 — such as **`next dev`** (even `next dev --experimental-https` still serves HTTP/1.1) — 6 open streams on `localhost:3000` will freeze page loads, Server Actions, and HMR.",
        },
        {
          type: "paragraph",
          text: "To fix this, run **your dev server itself behind [Caddy](https://caddyserver.com/)** so the browser talks HTTP/2 (`https://`) to Caddy while Caddy forwards HTTP/1.1 + HMR WebSockets to your app:",
        },
        {
          type: "code",
          language: "bash",
          filename: "terminal",
          code: `caddy reverse-proxy --from https://localhost:3001 --to http://localhost:3000`,
        },
        {
          type: "heading",
          id: "caddy-prompt",
          level: 3,
          text: "Copyable prompt to set up Caddy in your repo",
        },
        {
          type: "paragraph",
          text: "Paste this into your coding agent to wire Caddy into your local dev workflow automatically:",
        },
        {
          type: "code",
          language: "text",
          filename: "prompt",
          code: `Set up Caddy in front of our local dev server so the browser connects over HTTPS + HTTP/2 (avoiding the browser 6-connection HTTP/1.1 limit for live Slipstream streams):
1. Check if \`caddy\` is installed (if not, tell me how to install it, e.g. \`brew install caddy\`).
2. Add a local \`Caddyfile\` (or dev script) that proxies \`https://localhost:3001\` -> our dev server port (e.g. \`http://localhost:3000\`), preserving WebSockets for HMR and flushing SSE/streaming responses immediately (\`flush_interval -1\`).
3. Add a \`dev:h2\` npm script that starts both the dev server and Caddy together, and update any local callback/origin URLs (auth, CORS, env) if needed to allow \`https://localhost:3001\`.`,
        },
        {
          type: "callout",
          variant: "note",
          title: "Production needs none of this",
          text: "Railway, Fly.io, Render, Vercel, and Cloudflare terminate TLS + HTTP/2 automatically at the edge. Local HTTPS/Caddy is only needed during local browser development.",
        },
      ],
    },
  ],
};
