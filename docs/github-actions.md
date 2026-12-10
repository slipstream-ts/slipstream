# Deploying with GitHub Actions (`WattsBros/electric-ts`)

You do **not** need to clone or fork `WattsBros/electric-ts` to deploy your sync service.

Instead, keep your optional `electric.auth.ts` inside your own application repository (e.g. a Next.js, TanStack Start, Vite, or monorepo project), add `"electric-ts"` to `dependencies` if you want type-checked auth helpers and lockfile-pinned releases, and let the official composite GitHub Action deploy a single always-on `electric-ts` instance whenever `electric.auth.ts` or `package.json` changes.

---

## 1-Command Workflow Scaffold

From your app repository root, generate `.github/workflows/deploy-electric.yml`:

```bash
npx electric-ts init --target fly       # Fly.io (~$4.14/mo — 512 MB + 3 GB NVMe)
npx electric-ts init --target railway   # Railway (~$1.50–$3/mo usage)
npx electric-ts init --target render    # Render Starter + 3 GB disk
npx electric-ts init --target vps       # Linux VPS over SSH + systemd (~$4/mo)
```

---

## How Monorepo & `electric.auth.ts` Staging Works

When `uses: WattsBros/electric-ts@main` (or `WattsBros/electric-ts/deploy@main`) runs inside your application repo:

1. **Zero monorepo bloat (`bundle-mode: minimal`, default):** Rather than uploading hundreds of megabytes of frontend code or installing `next` / `react` on a 512 MB sync VM, the Action automatically extracts:
   - `electric-ts` (pinned to the version in your `package.json`, or `electric-version`)
   - Your `electric.auth.{ts,mts,js,mjs}` (plus any local helper files it imports)
   - Only the npm packages actually imported by your `electric.auth.*` (e.g. `@clerk/backend`, `jose`, `better-auth`)
   *(Set `bundle-mode: full` if you prefer to install all runtime `dependencies` from your `package.json` verbatim.)*
2. **Single-replica replication slot guardrails:** PostgreSQL logical replication slots allow one active listener at a time, and SQLite shape state lives on a single persistent `/data` volume. The Action automatically enforces single-instance settings (`--ha=false --strategy immediate` on Fly.io, `numReplicas: 1` on Railway, `systemctl restart` on VPS).
3. **Post-deploy health verification:** Polls `GET /v1/health` after rollout so broken deploys surface immediately in GitHub Actions.

---

## Example Workflows

### Fly.io

First create your Fly app once (`fly apps create my-app-sync && fly secrets set --app my-app-sync DATABASE_URL="postgres://..." ELECTRIC_SECRET="$(openssl rand -hex 32)"`), then add `FLY_API_TOKEN` (`fly tokens create deploy -a my-app-sync`) to GitHub Secrets:

```yaml
name: Deploy Electric Sync
on:
  push:
    branches: [main]
    paths:
      - "electric.auth.*"
      - "package.json"
      - "package-lock.json"
  workflow_dispatch:

concurrency:
  group: electric-ts-deploy
  cancel-in-progress: false

jobs:
  deploy:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: WattsBros/electric-ts@main
        with:
          target: fly
          token: ${{ secrets.FLY_API_TOKEN }}
          fly-app: my-app-sync
          fly-region: iad
```

### Railway

Create a Railway service with a `/data` volume and `DATABASE_URL` / `ELECTRIC_SECRET` variables, then add a Railway Project Token as `RAILWAY_TOKEN` in GitHub Secrets:

```yaml
      - uses: WattsBros/electric-ts@main
        with:
          target: railway
          token: ${{ secrets.RAILWAY_TOKEN }}
          railway-service: electric-ts
```

### Linux VPS (Hetzner / DigitalOcean / Lightsail — `systemd`)

Requires Node.js 24+ (or Bun 1.4+ with `runtime: bun`) on `/usr/bin` and `/etc/electric-ts.env` containing `DATABASE_URL` (or pass `database-url` / `electric-secret` inputs):

```yaml
      - uses: WattsBros/electric-ts@main
        with:
          target: vps
          vps-host: ${{ secrets.VPS_HOST }}
          vps-user: root
          token: ${{ secrets.VPS_SSH_KEY }}
          healthcheck-url: https://sync.example.com/v1/health
```

### Render

Trigger a Render Deploy Hook (or pass `token: ${{ secrets.RENDER_API_KEY }}` + `render-service-id: srv-...` to poll until `live`):

```yaml
      - uses: WattsBros/electric-ts@main
        with:
          target: render
          render-deploy-hook: ${{ secrets.RENDER_DEPLOY_HOOK }}
```

---

## Action Inputs

| Input | Default | Description |
| :--- | :--- | :--- |
| `target` | *(required)* | `fly`, `railway`, `render`, or `vps` |
| `token` | `""` | Unified secret alias (`FLY_API_TOKEN`, `RAILWAY_TOKEN`, `RENDER_API_KEY`, or `VPS_SSH_KEY`) |
| `runtime` | `"node"` | `"node"` (Node.js 24+) or `"bun"` (Bun 1.4+) |
| `working-directory` | `"."` | Directory containing `package.json` and/or `electric.auth.ts` |
| `auth-file` | `""` | Explicit path to auth module (auto-discovers `electric.auth.{ts,mts,js,mjs}`) |
| `bundle-mode` | `"minimal"` | `"minimal"` (only `electric-ts` + auth imports) or `"full"` (all `dependencies`) |
| `electric-version` | `"latest"` | Fallback `electric-ts` version if not listed in `package.json` |
| `database-url` | `""` | Optional `DATABASE_URL` to set/update on target |
| `electric-secret` | `""` | Optional `ELECTRIC_SECRET` to set/update on target |
| `healthcheck-url` | `""` | URL to verify `GET /v1/health` after deploy (auto-derived on Fly.io) |
| `skip-healthcheck` | `"false"` | Set `"true"` to skip post-deploy `/v1/health` verification |
| `fly-app` | `"electric-ts"` | Fly.io app name |
| `fly-region` | `"iad"` | Fly.io 3-letter region code |
| `fly-vm-memory` | `"512mb"` | Fly.io VM RAM allocation |
| `fly-volume-size` | `"3"` | Fly.io `/data` volume size in GB |
| `railway-service` | `""` | Railway service name or ID |
| `railway-environment` | `""` | Railway environment name or ID |
| `render-deploy-hook` | `""` | Render Deploy Hook URL |
| `render-service-id` | `""` | Render Service ID (`srv-...`) when using Render REST API |
| `vps-host` | `""` | Linux VPS hostname or IP |
| `vps-user` | `"root"` | SSH user |
| `vps-port` | `"22"` | SSH port |
| `vps-known-hosts` | `""` | Optional `known_hosts` entry for strict SSH host verification |
| `vps-dir` | `"/opt/electric-ts"` | Remote install directory on VPS |
| `vps-service-name` | `"electric-ts"` | `systemd` service unit name |

## Action Outputs

| Output | Description |
| :--- | :--- |
| `deployed-target` | Target platform deployed (`fly`, `railway`, `render`, or `vps`) |
| `service-url` | Resolved base service URL when derivable (e.g. `https://<app>.fly.dev`) |
| `healthcheck-status` | `"passed"` or `"skipped"` |
