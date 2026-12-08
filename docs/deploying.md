# Deploying

## The shape of a deployment

`electric-ts` is one long-running process that sits between your Postgres and your clients.

```
  Postgres  ──logical replication──▶  electric-ts  ──HTTP /v1/shape──▶  clients
 (yours, anywhere)                    (1 instance + a small disk)       (browsers, apps, servers)
```

Four rules follow from how it works:

1. **Run exactly one instance.** It reads from one Postgres replication slot, and a slot has one consumer. A second instance pointed at the same slot cannot read from it while the first one holds it. There is no horizontal scaling and no standby. See [Limitations](limitations.md#single-replica).
2. **Keep it running.** While it is down, Postgres keeps the WAL the slot has not yet consumed. Platforms that scale to zero or sleep on idle are the wrong fit. Set `max_slot_wal_keep_size` in Postgres so a long outage cannot fill the database disk ([why and how](deploy-tuning.md#why-set-max_slot_wal_keep_size)).
3. **Give it a persistent disk.** Shape logs live in one SQLite file. The file is a cache, not a source of truth: if you lose it nothing is lost for good, but every client has to refetch every shape. With the file intact, a restart is invisible to clients apart from a few seconds of retries.
4. **Connect to Postgres directly.** Logical replication does not work through a transaction-mode connection pooler. Use the direct connection string your provider gives you, and put the instance in the same region as the database.

A machine with 1 shared vCPU, 512 MB of RAM and a few GB of disk is a reasonable start. [Postgres settings and small machines](deploy-tuning.md) has the knobs for 256–512 MB.

## Postgres role

For a first deployment you can connect as a superuser or the database owner. For anything long-lived, use a dedicated role. There are two ways to set it up.

### `electric-ts` manages the publication

The role needs `REPLICATION`, `CREATE` on the database (to create the publication), and ownership of the synced tables (Postgres requires ownership to add a table to a publication and to set its replica identity).

```sql
CREATE ROLE electric_user WITH LOGIN PASSWORD 'choose-a-password' REPLICATION;
GRANT CONNECT, CREATE ON DATABASE mydb TO electric_user;
GRANT USAGE ON SCHEMA public TO electric_user;

-- For each table you want to sync:
ALTER TABLE public.todos OWNER TO electric_user;
```

### You manage the publication

If you would rather not hand over table ownership, create the publication yourself and give the role read access only:

```sql
CREATE ROLE electric_user WITH LOGIN PASSWORD 'choose-a-password' REPLICATION;
GRANT CONNECT ON DATABASE mydb TO electric_user;
GRANT USAGE ON SCHEMA public TO electric_user;
GRANT SELECT ON public.todos TO electric_user;

-- As the table owner or a superuser:
CREATE PUBLICATION electric_ts_publication_default;
ALTER PUBLICATION electric_ts_publication_default ADD TABLE public.todos;
ALTER TABLE public.todos REPLICA IDENTITY FULL;
```

`electric-ts` notices that it cannot alter the publication and uses it as it is. A shape request for a table that is not in the publication fails with a `400` that names the table. Repeat the last two statements for every table you add later.

Either way, be aware that synced tables are set to `REPLICA IDENTITY FULL`. That makes Postgres write the full old row to the WAL on every update and delete, which increases WAL volume for wide tables.

## Linux VPS

This is the most direct way to run it: one small VM (Hetzner, DigitalOcean, Lightsail, or a box you own), systemd, and nothing else. The steps assume Ubuntu or Debian.

### 1. Install Node.js 24

```bash
curl -fsSL https://deb.nodesource.com/setup_24.x | sudo -E bash -
sudo apt-get install -y nodejs git
node --version   # v24.x
```

Node has to be on the system path (`/usr/bin/node`). A Node installed with nvm in your home directory is not visible to systemd.

### 2. Get the code and create the data directory

```bash
sudo git clone https://github.com/WattsBros/electric-ts.git /opt/electric-ts
sudo mkdir -p /var/lib/electric-ts
```

There is no `npm install` step. The server has no runtime dependencies.

### 3. Write the environment file

```bash
sudo tee /etc/electric-ts.env >/dev/null <<EOF
DATABASE_URL="postgres://electric_user:password@db.example.com:5432/mydb?sslmode=require"
ELECTRIC_SECRET="$(openssl rand -hex 32)"
EOF
sudo chmod 600 /etc/electric-ts.env
```

Keep a copy of the secret: your backend needs it to call `electric-ts`, and you need it to open the dashboard. Any variable from [Configuration](configuration.md) can go in this file.

### 4. Install and start the service

```bash
sudo cp /opt/electric-ts/deploy/electric-ts.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now electric-ts
```

The unit stores data in `/var/lib/electric-ts`, listens on port 3000, and restarts the process if it exits.

As shipped, the unit runs as root. To run it as its own user instead, add a drop-in before starting it:

```bash
sudo useradd --system --home /var/lib/electric-ts --shell /usr/sbin/nologin electric-ts
sudo chown -R electric-ts: /var/lib/electric-ts
sudo mkdir -p /etc/systemd/system/electric-ts.service.d
printf '[Service]\nUser=electric-ts\nGroup=electric-ts\n' \
  | sudo tee /etc/systemd/system/electric-ts.service.d/user.conf
sudo systemctl daemon-reload && sudo systemctl restart electric-ts
```

### 5. Check that it works

```bash
systemctl status electric-ts
journalctl -u electric-ts -f              # logs, one JSON object per line
curl http://localhost:3000/v1/health      # {"status":"active"}
```

`/v1/health` returns `200` with `{"status":"active"}` when replication is connected, and `503` while starting or shutting down.

### 6. Add HTTPS

Browsers need HTTPS, and they only use HTTP/2 over HTTPS. HTTP/2 matters here because over HTTP/1.1 a browser opens at most six connections per origin, and every live shape holds one.

The simplest route is [Caddy](https://caddyserver.com/) on the same machine, which gets and renews a certificate for you. Point a DNS record at the server, then:

```bash
sudo apt-get install -y caddy
sudo tee /etc/caddy/Caddyfile >/dev/null <<'EOF'
sync.example.com {
    reverse_proxy 127.0.0.1:3000
}
EOF
sudo systemctl reload caddy
```

Then make `electric-ts` listen on localhost only by adding `HOST=127.0.0.1` to `/etc/electric-ts.env` and restarting it. Open ports 80 and 443 in your firewall, and keep 3000 closed.

Two alternatives:

- Put a CDN or load balancer that terminates TLS in front (Cloudflare, for example), and restrict port 3000 to it.
- Let `electric-ts` terminate TLS itself with `ELECTRIC_TLS_CERT` and `ELECTRIC_TLS_KEY`. It then serves HTTP/2 directly, but renewing the certificate and reloading are up to you.

### 7. Upgrades and restarts

```bash
cd /opt/electric-ts && sudo git pull
sudo systemctl restart electric-ts
```

On `SIGTERM` the server stops accepting new requests, answers waiting long-polls, ends SSE streams at each client's current position, saves its place in the replication stream, and closes SQLite cleanly. The new process waits for the old one to release the SQLite file before it starts. Clients see a second or two of failed requests, retry on their own, and continue from the offset they had. Changes committed to Postgres in the meantime are delivered after the restart.

Restarting does not cause a refetch. Losing or deleting `/var/lib/electric-ts/shapes.sqlite` does: clients get a `409` for their old shape handles and load each shape again from a fresh snapshot.

### 8. What to watch

- **The replication slot.** If `electric-ts` is down or stuck, the slot holds WAL on the database server. Alert on the slot being inactive and on retained WAL. The query is in [Watching the slot](deploy-tuning.md#watching-the-slot).
- **`/v1/health`**, from whatever uptime checker you use.
- **The dashboard** at `/dashboard`, for replication lag, memory, event-loop lag and the list of shapes. The same numbers are available as JSON, with the secret as a Bearer token: `GET /dashboard/api/stats` for the process and its shapes, and `GET /dashboard/api/postgres` for slot lag and publication health.
- **Disk.** The SQLite file grows with the number of shapes and how much history they hold. Set `ELECTRIC_SHAPE_TTL_SECONDS` or `ELECTRIC_MAX_SHAPES` if clients can create many distinct shapes.

### Removing it

Stop the service, then drop the slot and publication in Postgres so they stop holding WAL:

```sql
SELECT pg_drop_replication_slot('electric_ts_slot_default');
DROP PUBLICATION IF EXISTS electric_ts_publication_default;
```

## Platform configs

The repository also has configs for three hosting platforms. Each one sets up a single always-on instance with a health check on `/v1/health` and expects a persistent disk at `/data`. `npm run deploy` asks which one you want and runs the steps.

### Railway

`railway.json` runs `node src/cli.ts` directly, without Docker.

```bash
npx @railway/cli login
npx @railway/cli init --name electric-ts
DATABASE_URL="postgres://user:pass@host/db?sslmode=require" npm run deploy:railway
```

The script attaches a `/data` volume, generates `ELECTRIC_SECRET` if there is none, sets the variables and deploys.

### Fly.io

`fly.toml` defines a 512 MB machine with a 3 GB volume, with `auto_stop_machines = "off"` and `min_machines_running = 1` so it never sleeps. Fly builds from `deploy/fly.Dockerfile`.

```bash
DATABASE_URL="postgres://user:pass@host/db?sslmode=require" npm run deploy:fly
```

Set `primary_region` in `fly.toml` to the region of your database first. The script creates a Fly app named `electric-ts` and deploys with `--ha=false`, which keeps it to one machine. Fly app names are global, so if that name is taken, change `app` in `fly.toml` and run the steps by hand:

```bash
fly apps create my-sync
fly secrets set DATABASE_URL="postgres://..." ELECTRIC_SECRET="$(openssl rand -hex 32)"
fly deploy --ha=false
```

### Render

`render.yaml` is a Blueprint for a Starter instance with a 3 GB disk. Push the repository to your own GitHub account, then in the Render dashboard choose **Blueprints → New Blueprint Instance**, select the repository and enter `DATABASE_URL` when asked. Render generates `ELECTRIC_SECRET`.

On every platform, check that the service is set to one instance and is not allowed to sleep.

## Running on Bun (opt-in)

Node.js 24+ is the default runtime: `npm start`, the deploy configs and these docs all use it. Bun 1.4+ is supported as an opt-in. It runs the same entry point and the same server code through Bun's Node compatibility layer (`node:http`, `node:sqlite`), and CI runs the test suite on both runtimes.

```bash
DATABASE_URL="postgres://postgres:password@localhost:5432/mydb" \
ELECTRIC_INSECURE=true \
npm run start:bun       # same as: bun src/cli.ts
```

The startup log line reports which runtime is active (`"runtime":"bun"`). Bun older than 1.4 has no built-in `node:sqlite` and stops at startup with `No such built-in module: node:sqlite`.

To deploy on Bun instead of Node:

| Target | How to opt in |
| :--- | :--- |
| Linux VPS | Install Bun, then change `ExecStart` in `electric-ts.service` to `/usr/bin/env bun src/cli.ts`. |
| Fly.io | `npm run deploy:fly -- --runtime bun`, which builds `deploy/fly.bun.Dockerfile` instead of `deploy/fly.Dockerfile`. |
| Railway | In `railway.json`, set `"startCommand": "bun src/cli.ts"`. Pin the version with the service variable `RAILPACK_BUN_VERSION`. |
| Render | In `render.yaml`, set `startCommand: bun src/cli.ts` and add a `BUN_VERSION` environment variable. Render only installs Bun when it is set. |

The Railway and Render steps follow those platforms' documentation and have not been deployed. Both Fly images build and run.

## Caching and CDNs

Shape responses carry the same `Cache-Control`, `ETag` and cursor headers as upstream Electric, so a CDN in front of `electric-ts` can cache initial syncs and collapse many identical live requests into one, in the same way it does for upstream.

This applies to shapes that are the same for every caller. If you use a shared secret behind your own proxy and the proxy scopes rows to the signed-in user, the proxy must replace the `Cache-Control` header with `private, no-store`, because the public URL is the same for every user. See [caching behind a proxy](auth.md#caching-behind-a-proxy).

When an [auth file](auth.md) is loaded, responses are `private` by default, since they may differ per user. Opt individual public shapes back in with `cache: "public"`.
