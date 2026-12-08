# Configuration

`electric-ts` is configured with environment variables. On start it also loads a `.env` file from the working directory if one exists. A few options have command-line flags as well; run `node src/cli.ts --help` to see them.

Where a variable has the same name as in upstream Electric, it means the same thing. Differences are called out below and summarised in [Comparison with upstream Electric](comparison.md#configuration).

## Required

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | none, required | Postgres connection string, `postgres://user:password@host:5432/dbname`. Must be a direct connection, not a pooler such as PgBouncer in transaction mode, because logical replication does not work through one. |

You also need one of `ELECTRIC_SECRET`, an auth file, or `ELECTRIC_INSECURE=true`. The server refuses to start without one of them.

### TLS to Postgres

TLS is controlled by `sslmode` in the URL, and **it is off unless you ask for it**:

| `sslmode` | Behaviour |
| :--- | :--- |
| not set, or `disable` | No TLS. |
| `require` (or `no-verify`) | TLS, without verifying the server certificate. This matches libpq's `require`. |
| `verify-ca`, `verify-full` | TLS, and the certificate must chain to a CA that Node trusts. For a private CA, point Node's standard `NODE_EXTRA_CA_CERTS` variable at the CA file. |

Most hosted Postgres needs at least `?sslmode=require`.

Password authentication supports `scram-sha-256`, `md5` and cleartext.

## Authentication

| Variable | Default | Description |
| :--- | :--- | :--- |
| `ELECTRIC_SECRET` | none | Shared secret. Requests must send it as `Authorization: Bearer <secret>` or `?secret=<secret>`. Also unlocks the dashboard. |
| `ELECTRIC_AUTH` | `electric.auth.ts` if that file exists | Path to an [auth file](auth.md). `electric.auth.ts`, `.mts`, `.js` and `.mjs` in the working directory are found automatically. Set to `false` to ignore a file that is there. Flag: `--auth <file>`. |
| `ELECTRIC_INSECURE` | `false` | `true` lets the server start without a secret and ignores `ELECTRIC_SECRET` if it is set. Local development only. An auth file is still loaded and enforced. |
| `ELECTRIC_CORS_ORIGIN` | `*` | Comma-separated list of allowed browser origins. With a list, the matching origin is echoed back and credentials (cookies) are allowed. With `*`, any origin may read responses, which is fine when access is controlled by a secret or bearer token. |

## HTTP server

| Variable | Default | Description |
| :--- | :--- | :--- |
| `PORT` | `3000` | Port to listen on. `ELECTRIC_PORT` is accepted too and wins if both are set. |
| `HOST` | `0.0.0.0` | Address to bind. Set `127.0.0.1` when a reverse proxy on the same machine is the only client. |
| `ELECTRIC_HTTP2` | `true` | Serve HTTP/2 next to HTTP/1.1: `h2` when TLS is on, cleartext `h2c` (prior knowledge) otherwise. `false` serves HTTP/1.1 only. |
| `ELECTRIC_HTTPS` | `false` | `true` serves HTTPS using a local [`mkcert`](https://github.com/FiloSottile/mkcert) certificate found in `.`, `.certs/` or `certs/` (`localhost.pem` and `localhost-key.pem`). Meant for local development. Flag: `--https`. See [Local HTTPS and HTTP/2](local-https.md). |
| `ELECTRIC_TLS_CERT`, `ELECTRIC_TLS_KEY` | none | Paths to a PEM certificate and key. Setting both serves HTTPS. Flags: `--tls-cert`, `--tls-key`. |
| `ELECTRIC_SHUTDOWN_TIMEOUT_MS` | `20000` | How long a graceful shutdown (SIGTERM or SIGINT) may take before the process exits anyway. |

## Storage

| Variable | Default | Description |
| :--- | :--- | :--- |
| `ELECTRIC_STORAGE_DIR` | `/data` if it is writable, otherwise `./data` | Directory for `shapes.sqlite`. Must survive restarts, or every client refetches every shape after each deploy. On Railway, `RAILWAY_VOLUME_MOUNT_PATH` is used when this is not set. |
| `SQLITE_PATH` | `<storage dir>/shapes.sqlite` | Full path to the SQLite file. Overrides `ELECTRIC_STORAGE_DIR`. |
| `ELECTRIC_SQLITE_LOCK_TIMEOUT_MS` | `60000` | How long a starting process waits for another process to release the SQLite file. This is what makes a restart on one machine safe: the new process waits for the old one to finish shutting down. |
| `ELECTRIC_SQLITE_CACHE_MB` | 5% of RAM, between 8 and 128 | SQLite page cache. |
| `ELECTRIC_SQLITE_MMAP_MB` | 15% of RAM, between 32 and 512 | SQLite memory-mapped I/O window. `0` disables it. |
| `ELECTRIC_SQLITE_WAL_AUTOCHECKPOINT` | `1000` | SQLite WAL auto-checkpoint interval, in pages. |
| `ELECTRIC_SQLITE_JOURNAL_SIZE_LIMIT` | `33554432` | Size in bytes that the SQLite WAL file is truncated back to after a checkpoint. |

`ELECTRIC_SQLITE_CACHE_KB` and `ELECTRIC_SQLITE_MMAP_BYTES` set the same two limits in different units. Prefer the `_MB` names; they win if both are set.

## Replication

| Variable | Default | Description |
| :--- | :--- | :--- |
| `ELECTRIC_REPLICATION_STREAM_ID` | `default` | Suffix for the slot and publication names. Change it to run a second, independent `electric-ts` against the same database. |
| `ELECTRIC_REPLICATION_SLOT` | `electric_ts_slot_<stream id>` | Replication slot name. Created if missing. |
| `ELECTRIC_PUBLICATION_NAME` | `electric_ts_publication_<stream id>` | Publication name. Created if missing. Tables are added as shapes are requested. |

The names differ from upstream Electric's (`electric_slot_default`, `electric_publication_default`) on purpose, so both can run against one database while you migrate.

## Shapes and caching

| Variable | Default | Description |
| :--- | :--- | :--- |
| `ELECTRIC_SHAPE_TTL_SECONDS` | unset (never) | Delete shapes that no client has requested for this long. |
| `ELECTRIC_MAX_SHAPES` | unset (unlimited) | Keep at most this many shapes, evicting the least recently used. |
| `ELECTRIC_SHAPE_CHUNK_BYTES_THRESHOLD` | `10485760` | Target size of one response chunk of the shape log. |
| `ELECTRIC_CACHE_MAX_AGE` | `60` | `max-age`, in seconds, on cacheable shape responses. |
| `ELECTRIC_CACHE_STALE_AGE` | `300` | `stale-while-revalidate`, in seconds, on cacheable shape responses. |
| `ELECTRIC_SNAPSHOT_WORKERS` | one per CPU, at most 4 | Worker threads that run initial snapshot queries. Each idle worker stops after 30 seconds. `0` runs snapshots on the main thread, which saves memory but stalls live updates during a large snapshot. |

A client whose shape was evicted or deleted gets a `409` and refetches it, which the client libraries handle on their own. Without a TTL or a maximum, shapes are kept until you delete them, so set one of the two if clients can create shapes with arbitrary `WHERE` clauses.

When an [auth file](auth.md) is loaded, shape responses default to `Cache-Control: private` so that a CDN cannot serve one user's rows to another.

## Dashboard

| Variable | Default | Description |
| :--- | :--- | :--- |
| `ELECTRIC_DASHBOARD` | on when `ELECTRIC_SECRET` is set | `false` turns `/dashboard` off. `true` serves it without a secret, which is for local development only. |

The dashboard page itself is static. Its data comes from `GET /dashboard/api/stats` and `GET /dashboard/api/postgres`, which require the secret as a Bearer token and return JSON you can also scrape.

## Process-level settings

These are not `electric-ts` variables, but they matter on small machines. See [Postgres settings and small machines](deploy-tuning.md#small-machines-256512-mb).

| Variable | Suggested | Description |
| :--- | :--- | :--- |
| `NODE_OPTIONS` | `--max-old-space-size=256` on a 512 MB machine | Makes V8 collect garbage before the container limit is reached. |
| `MALLOC_ARENA_MAX` | `2` | Fewer glibc malloc arenas, which lowers resident memory. |

## Using it as a library

The CLI is a thin wrapper around `startElectricServer`. If you would rather embed the engine in your own Node process, import it from the source tree:

```ts
import { mkdirSync } from "node:fs";
import { startElectricServer } from "./src/index.ts";

mkdirSync("./data", { recursive: true }); // the library does not create it

const server = await startElectricServer({
  databaseUrl: process.env.DATABASE_URL,
  sqlitePath: "./data/shapes.sqlite",
  secret: process.env.ELECTRIC_SECRET,
  port: 3000,
  hostname: "0.0.0.0",
});

process.on("SIGTERM", () => server.stop());
```

The options object (`ElectricServerConfig` in `src/http/server.ts`) has more knobs than the environment exposes, such as long-poll and SSE timeouts and compaction thresholds. Note that defaults differ between the two entry points: the library binds to `127.0.0.1` and uses an in-memory SQLite database unless you pass `hostname` and `sqlitePath`. The package is not published to npm, so this means importing from a checkout of this repository.
