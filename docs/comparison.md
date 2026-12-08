# Comparison with upstream Electric

[Electric](https://github.com/electric-sql/electric) is the original sync engine, written in Elixir by the Electric team. `electric-ts` is an independent reimplementation of the same HTTP protocol in TypeScript. The two are interchangeable from a client's point of view, and different in how you run them and in how much they cover.

The upstream column below describes Electric's sync service as documented at the release that ships `@electric-sql/client` 1.5.28 (September 2026). Upstream moves, so check its own docs for the current state.

## Summary

| | Upstream Electric | electric-ts |
| :--- | :--- | :--- |
| **Client protocol** | The reference implementation | Same HTTP API. Passes upstream's TypeScript client test suite (699 tests). |
| **Language and runtime** | Elixir on the BEAM, shipped as a Docker image | TypeScript on Node.js 24, run from source with no build step |
| **Runtime dependencies** | Erlang/OTP and Elixir libraries, inside the image | None. `package.json` has no `dependencies`. |
| **How you run it** | A container, on any platform that runs containers | `node src/cli.ts`, under systemd or any Node host |
| **Shape storage** | Its own file-based log storage | One SQLite file, through Node's built-in `node:sqlite` |
| **Concurrency** | Many lightweight processes across all cores | One event loop, plus worker threads for snapshot queries |
| **Instances per database** | One sync service per database | One process per replication slot |
| **Auth** | Shared secret. Per-user rules live in a proxy you write. | Shared secret and proxy, or an in-process `electric.auth.ts` |
| **Built-in UI** | None. Exports telemetry to your tools. | Dashboard at `/dashboard` |
| **Metrics and tracing** | OpenTelemetry, Prometheus, StatsD | None yet. JSON stats endpoint and JSON logs. |
| **Postgres versions** | 14 and newer | Tested on 16 and 17 |
| **`WHERE` clauses** | Wider: more operators, typed comparison for dates, times, intervals and UUIDs | Narrower. See below. |
| **Clients** | TypeScript and Elixir, plus community clients | Uses upstream's clients. Verified with the TypeScript one. |
| **Track record** | Years in production, including Electric Cloud | New. v0.1.0. |
| **License** | Apache 2.0 | Apache 2.0 |

## What is the same

- **The model.** Shapes are a table plus a filter. Sync is one way, from Postgres to clients. Writes go through your own API. Both read Postgres through one logical replication slot and a publication.
- **The HTTP API.** Same endpoints, parameters, headers, offsets, handles, control messages and status codes. Long-polling, SSE, `changes_only` logs, subset snapshots, `replica=full`, column selection, partitioned tables, and subqueries with incremental move-in and move-out are all implemented. See [Compatibility](compatibility.md#http-api).
- **Failure behaviour clients see.** Schema changes, truncates, deleted shapes and a lost replication slot all end in a `409` and a clean refetch.
- **Caching.** The same cache headers and cursor scheme, so a CDN works the same way.
- **Postgres setup.** `wal_level = logical`, a direct connection, a role with `REPLICATION`, and `REPLICA IDENTITY FULL` on synced tables.

## What electric-ts adds

- **`electric.auth.ts`.** Verify the user's token and scope each shape inside the sync process, so browsers can connect without a separate proxy. See [Auth](auth.md).
- **A dashboard.** Replication state and lag, slot and publication health, memory, clients and shapes, with compact and delete actions.
- **TLS and HTTP/2 termination in the process,** including a one-flag local HTTPS mode for development. See [Local HTTPS and HTTP/2](local-https.md).
- **Shape TTL.** `ELECTRIC_SHAPE_TTL_SECONDS` removes shapes that nobody has requested for a while, next to the LRU cap (`ELECTRIC_MAX_SHAPES`) that upstream also has.
- **Automatic log compaction.** Once a shape's log has grown past a threshold, older entries that later changes to the same row have superseded are removed, which bounds disk use for long-lived shapes. Upstream's documentation at that release lists compaction as planned.
- **A small footprint.** No container runtime, and a restart with existing shapes is answering requests again in about a quarter of a second on our test machine. See the measurements in the [README](../README.md#how-it-performs).

## What upstream has that electric-ts does not

- **Production history.** This is the big one. Upstream has been run at scale by many teams, and its edge cases have been found and fixed over years.
- **Multi-core throughput.** The BEAM spreads shape processing across cores. `electric-ts` applies the replication stream on one thread, so its ceiling for write-heavy workloads with many shapes is lower. We have not measured the two side by side.
- **Typed `WHERE` evaluation for more types.** Upstream compares dates, times, timestamps, intervals and UUIDs as typed values and supports more operators (`^`, bitwise operators, `BETWEEN SYMMETRIC`, and others). `electric-ts` compares those types as text and does not support those operators. Details in [Limitations](limitations.md#where-clauses).
- **Observability integrations.** OpenTelemetry traces, Prometheus and StatsD metrics, Sentry.
- **More connection options.** A separate pooled URL for queries (`ELECTRIC_POOLED_DATABASE_URL`), IPv6 switches, a CA certificate file setting, TCP keepalive tuning, connection pool sizing.
- **More operational controls.** Request concurrency limits, shape hibernation and suspension settings, log levels, an explicit manual-publication mode.
- **Postgres 14 and 15.** They may work with `electric-ts`, but they are not tested.
- **Guides for many platforms** (AWS with Terraform and Pulumi, GCP, Kubernetes probes, sharding) and a team that maintains them.

## Configuration

Variables that mean the same in both:

| Variable | Note |
| :--- | :--- |
| `DATABASE_URL` | In `electric-ts`, TLS is off unless the URL has `sslmode`. |
| `ELECTRIC_SECRET`, `ELECTRIC_INSECURE` | |
| `ELECTRIC_PORT` | `electric-ts` also reads `PORT`. |
| `ELECTRIC_STORAGE_DIR` | Upstream defaults to `./persistent`. `electric-ts` defaults to `/data` if writable, else `./data`. |
| `ELECTRIC_REPLICATION_STREAM_ID` | The slot and publication are named `electric_ts_slot_<id>` and `electric_ts_publication_<id>`, not `electric_slot_<id>` and `electric_publication_<id>`. |
| `ELECTRIC_MAX_SHAPES` | |
| `ELECTRIC_SHAPE_CHUNK_BYTES_THRESHOLD` | |
| `ELECTRIC_CACHE_MAX_AGE`, `ELECTRIC_CACHE_STALE_AGE` | |

Upstream variables that `electric-ts` ignores:

| Upstream variable | In electric-ts |
| :--- | :--- |
| `ELECTRIC_POOLED_DATABASE_URL`, `ELECTRIC_DB_POOL_SIZE` | No equivalent. All connections use `DATABASE_URL`, and there are only a handful. |
| `ELECTRIC_DATABASE_CA_CERTIFICATE_FILE` | Use `sslmode=verify-full` and Node's `NODE_EXTRA_CA_CERTS`. |
| `ELECTRIC_DATABASE_USE_IPV6`, `ELECTRIC_LISTEN_ON_IPV6`, TCP keepalive and timeout settings | No equivalent. |
| `ELECTRIC_MANUAL_TABLE_PUBLISHING` | Not needed. `electric-ts` manages the publication when its role is allowed to, and otherwise uses the publication as it finds it. See [Deploying](deploying.md#you-manage-the-publication). |
| `CLEANUP_REPLICATION_SLOTS_ON_SHUTDOWN`, temporary slot settings | No equivalent. The slot is permanent. |
| `ELECTRIC_OTLP_ENDPOINT`, `ELECTRIC_PROMETHEUS_PORT`, `ELECTRIC_STATSD_HOST`, `SENTRY_DSN` and the other telemetry settings | No equivalent. |
| `ELECTRIC_LOG_LEVEL` and other logging settings | No equivalent. |
| `ELECTRIC_STORAGE`, `ELECTRIC_PERSISTENT_STATE`, `ELECTRIC_SHAPE_DB_*` | No equivalent. Storage is always SQLite. See the `ELECTRIC_SQLITE_*` settings. |
| `ELECTRIC_MAX_CONCURRENT_REQUESTS`, `ELECTRIC_SHAPE_HIBERNATE_AFTER`, `ELECTRIC_SHAPE_SUSPEND_*`, `ELECTRIC_CONSUMER_PARTITIONS` | No equivalent. |

The full list of what `electric-ts` does read is in [Configuration](configuration.md).

## Which one should you run?

Run **upstream Electric** if you need a proven system, typed `WHERE` filters on dates and times, heavy write throughput across many shapes, or your existing telemetry stack. It is also the right default if you already run containers and are comfortable doing so.

Run **electric-ts** if you want the smallest thing that speaks the protocol: a single Node process on a small machine, readable in a language your team already writes, with auth and a dashboard built in. It suits side projects, internal tools and small production apps whose shapes filter on ids, tenants, booleans and numbers, and whose owners are willing to run young software.

You do not have to decide for good. Both read from your Postgres without changing your schema, and clients only know a URL. [Moving between them](compatibility.md#moving-from-electric-cloud-or-self-hosted-electric) is a URL change and one refetch.
