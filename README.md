# electric-ts

A Postgres sync engine in one Node.js process.

`electric-ts` is a TypeScript reimplementation of the [ElectricSQL](https://github.com/electric-sql/electric) v1 sync service. It reads changes from your Postgres over logical replication and serves them to clients over the same HTTP API as Electric (`GET /v1/shape`), so the official [`@electric-sql/client`](https://www.npmjs.com/package/@electric-sql/client) and [TanStack DB](https://tanstack.com/db) work against it unchanged.

- **Bring your own Postgres.** Point it at a database you already run: self-hosted, RDS, Neon, Supabase, Crunchy. It needs `wal_level = logical` and nothing else installed in the database.
- **One process, no dependencies.** `node src/cli.ts`. No build step, no Docker, no Elixir runtime, and `package.json` has zero runtime dependencies. Shape logs are stored in SQLite through Node's built-in `node:sqlite`.
- **Protocol-compatible.** Passes all 699 tests of the unmodified upstream `@electric-sql/client` 1.5.28 test suite.
- **Small.** Runs on a 512 MB machine. See [what we measured](#how-it-performs).

> **Status: early (v0.1.0).** The protocol surface is well covered by tests, but this code has not run in production for long and has not yet been smoke-tested against every hosted Postgres. Read [Limitations](docs/limitations.md) before you depend on it. `electric-ts` is an independent project and is not affiliated with or endorsed by Electric DB Inc. or Databricks.

## What it does, and what it does not

You define a **shape**: one table, an optional `WHERE` filter and an optional column list. A client that subscribes to a shape gets:

1. a snapshot of the rows that match right now, then
2. a log of every insert, update and delete to those rows, delivered live over long-polling or SSE, and
3. the ability to disconnect and resume from its last offset without starting over.

That makes it "realtime plus a resumable change log" for a subset of your database. It is worth being precise about what that is not:

- **Sync is one way, from Postgres to clients.** Writes go through your own API to Postgres, and come back to every client through the shape. There is no client-to-server write path and no conflict resolution here.
- **A shape is a partial, read-only view,** not a full mirror of your database on the device. What the client keeps between sessions is up to the client library.
- **One table per shape.** You can filter by another table with a subquery (`WHERE project_id IN (SELECT ...)`), but related rows come from a second shape and are joined in the client.

## Why it exists

On August 11, 2026, Electric [announced it is joining Databricks](https://electric.ax/blog/2026/08/11/electric-joining-databricks) and that Electric Cloud is winding down: cloud users need to self-host or move to another provider. The sync engine itself stays open source.

Self-hosting upstream Electric means running an Elixir service in a container. `electric-ts` is another way to self-host the same protocol:

- it runs anywhere Node 24 runs, including a $5 VPS, with a systemd unit and nothing else,
- it is about 22,000 lines of TypeScript that you can read and debug with the tools you already use,
- it has an [in-process auth hook](docs/auth.md) and a [built-in dashboard](#dashboard), so a small deployment does not need a separate proxy service in front of it.

There is no lock-in in either direction. Your data stays in your Postgres, and the clients are the upstream open-source ones, so you can move between `electric-ts` and upstream Electric by changing a URL.

If you are choosing between this and a hosted platform such as Supabase, Firebase or Convex: those bundle sync or realtime with their own database, auth and hosting. `electric-ts` is only the sync layer, and it sits on top of the Postgres you already have. It is a good fit when you want live queries in the client without moving your data or your backend, and a poor fit when you want a complete backend in a box.

## Quickstart

You need [Node.js 24+](https://nodejs.org) and a Postgres with `wal_level = logical`.

```bash
git clone https://github.com/WattsBros/electric-ts.git
cd electric-ts

DATABASE_URL="postgres://postgres:password@localhost:5432/mydb" \
ELECTRIC_INSECURE=true \
npm start
```

`ELECTRIC_INSECURE=true` turns the secret check off, which is only for local development. Then, with a table called `todos` in that database:

```bash
curl -i "http://localhost:3000/v1/shape?table=todos&offset=-1"
```

The full walkthrough, including how to enable logical replication and a first client, is in [docs/quickstart.md](docs/quickstart.md).

## Demo app

<!-- demo-app:start -->
A live todo list that syncs across every open window, using the official `@electric-sql/client` against `electric-ts` and your own Postgres. It is one command, with the same requirements as the Quickstart:

```bash
npm run demo            # then open http://localhost:4000/split
```

![Two browser clients and a psql pane staying in sync](examples/todo/docs/demo.gif)

It connects to `postgres://postgres:password@127.0.0.1:5432/electric_demo` unless you set `DATABASE_URL`, creates the database and a `todos` table if they are missing, starts the sync service, and serves the app. Reads stream through `electric-ts`; writes are plain SQL behind a small API; rows changed straight from `psql` show up too. The code and a walkthrough are in [`examples/todo`](examples/todo), including how to point TanStack DB at the same endpoints.
<!-- demo-app:end -->

## Use it from your app

With the official client:

```ts
import { ShapeStream, Shape } from "@electric-sql/client";

const stream = new ShapeStream({
  url: "http://localhost:3000/v1/shape",
  params: { table: "todos", where: "done = $1", params: { 1: "false" } },
});
const shape = new Shape(stream);

shape.subscribe(({ rows }) => console.log(rows));
```

With TanStack DB:

```ts
import { createCollection } from "@tanstack/react-db";
import { electricCollectionOptions } from "@tanstack/electric-db-collection";

export const todos = createCollection(
  electricCollectionOptions({
    id: "todos",
    shapeOptions: { url: "http://localhost:3000/v1/shape", params: { table: "todos" } },
    getKey: (row) => row.id,
  })
);
```

Writes are ordinary requests to your own backend. See [docs/quickstart.md](docs/quickstart.md#5-writes) for the pattern that makes optimistic updates line up with the sync stream.

## Compatibility

| | Version | How it is checked |
| :--- | :--- | :--- |
| `@electric-sql/client` | 1.5.28 | The unmodified upstream Vitest suite (699 tests) runs against a live `electric-ts` server: `npm run test:upstream`. |
| `@tanstack/electric-db-collection` | 1.0.0-rc.1.7 | Checked by hand: eager and on-demand sync modes, live queries, and `awaitTxId`. Not yet part of CI. |
| Postgres | 16 and 17 | Local runs use 16, CI uses 17. Hosted providers are not yet smoke-tested ([#4](https://github.com/WattsBros/electric-ts/issues/4)). |
| Runtime | Node.js 24+ | Default and CI target. Bun 1.4+ is an opt-in: see [Running on Bun](docs/deploying.md#running-on-bun-opt-in). |

Details, including the HTTP API surface and how to move over from Electric Cloud or a self-hosted Electric, are in [docs/compatibility.md](docs/compatibility.md).

## Auth

Three modes, pick one:

- **`ELECTRIC_SECRET`**: a shared secret, sent as `Authorization: Bearer ...` or `?secret=...`. Keep it on your server and proxy shape requests through your backend, exactly as with upstream Electric.
- **`electric.auth.ts`**: a file in the project root that verifies the user's token and scopes each shape (for example, adds `user_id = $1`). Browsers can then talk to `electric-ts` directly, with no proxy.
- **`ELECTRIC_INSECURE=true`**: no secret is required. Local development only.

See [docs/auth.md](docs/auth.md).

## Dashboard

When `ELECTRIC_SECRET` is set, `/dashboard` shows replication status and lag, the replication slot and publication, memory and event-loop lag, connected clients, SQLite size, and every shape with its row and log counts.

![The electric-ts dashboard](docs/dashboard/dashboard-light.png)

## Configuration

Everything is configured with environment variables (a `.env` file in the working directory is loaded automatically). The ones most deployments set:

| Variable | Default | |
| :--- | :--- | :--- |
| `DATABASE_URL` | required | Direct (not pooled) Postgres connection string. `?sslmode=require` is supported. |
| `ELECTRIC_SECRET` | required unless an auth file or `ELECTRIC_INSECURE` is used | Shared secret for the HTTP API and the dashboard. |
| `ELECTRIC_STORAGE_DIR` | `/data` if writable, else `./data` | Where `shapes.sqlite` lives. Put it on a persistent disk. |
| `PORT` | `3000` | HTTP port. |

The full list is in [docs/configuration.md](docs/configuration.md).

## Deploying

Run **exactly one** always-on instance with a persistent disk. A Postgres replication slot has one consumer, so `electric-ts` does not scale horizontally and must not scale to zero.

On a Linux VPS:

```bash
sudo git clone https://github.com/WattsBros/electric-ts.git /opt/electric-ts
sudo mkdir -p /var/lib/electric-ts
printf 'DATABASE_URL="postgres://user:pass@host:5432/db?sslmode=require"\nELECTRIC_SECRET="%s"\n' "$(openssl rand -hex 32)" \
  | sudo tee /etc/electric-ts.env >/dev/null
sudo chmod 600 /etc/electric-ts.env
sudo cp /opt/electric-ts/deploy/electric-ts.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now electric-ts
```

[docs/deploying.md](docs/deploying.md) covers the VPS setup step by step (Node install, TLS, upgrades, what to monitor) and has configs for Railway, Fly.io and Render. [docs/deploy-tuning.md](docs/deploy-tuning.md) covers Postgres settings and 256–512 MB machines.

## Limitations

The short version. The full list, with workarounds, is in [docs/limitations.md](docs/limitations.md).

- **Single replica.** One instance per replication slot. No horizontal scaling and no hot standby.
- **One-way sync.** Postgres to clients only. Writes go through your API.
- **One table per shape.** Subqueries can filter by other tables. Joins across tables are not supported.
- **Text ordering needs the `"C"` collation.** A `WHERE` clause that orders text (`<`, `>`, `BETWEEN`) on a column with any other collation is rejected with a `400`, because `electric-ts` cannot reproduce that ordering. Equality, `LIKE` and `IN` on text are fine.
- **Date, time, interval, uuid, enum and jsonb values are compared as text** in `WHERE` clauses. Write literals in Postgres's canonical output form (`'2026-01-01'`, not `'Jan 1 2026'`), and avoid JSONB operators.
- **Fewer SQL functions and operators** than upstream Electric in `WHERE` clauses.
- **No metrics or tracing export** (Prometheus, OpenTelemetry) yet. There is a dashboard and a JSON stats endpoint.

## How it compares with upstream Electric

| | Upstream Electric | electric-ts |
| :--- | :--- | :--- |
| Client protocol | The reference | Same HTTP API. Passes the upstream client test suite. |
| Runtime | Elixir service in a Docker image | Node.js 24, run from source |
| Runtime dependencies | The BEAM and its libraries | None |
| Shape log storage | Custom file storage | SQLite (`node:sqlite`) |
| Auth | Shared secret, plus a proxy you write | Shared secret, or an in-process `electric.auth.ts` |
| Observability | OpenTelemetry, Prometheus, StatsD | Built-in dashboard and JSON stats |
| `WHERE` support | Wider set of types and operators | Narrower. See [limitations](docs/limitations.md#where-clauses) |
| Maturity | In production for years | New |

Upstream Electric is the more complete and more proven system. Choose `electric-ts` when its smaller operational footprint matters more to you than that. The detailed comparison is in [docs/comparison.md](docs/comparison.md).

## How it performs

One data point, so that "small" has a number attached. On a 4-core cloud VM, with Postgres on the same machine, `npm run load` (400 HTTP clients on 200 filtered shapes over a 20,000-row table, 100 transactions per second of 3 rows each, for 60 seconds) gave:

| | |
| :--- | ---: |
| Initial sync of all 400 clients | 1.1 s |
| Commit-to-client latency, p50 / p95 / p99 | 2 / 3 / 8 ms |
| Server memory (RSS), peak | 460 MB |
| Clients converged to exactly what Postgres holds | yes |

An idle server with a handful of shapes uses about 120 MB. We have not benchmarked `electric-ts` head to head against upstream Electric, so we make no claim about which is faster. The benchmark and load tools are described in [bench/README.md](bench/README.md).

## Documentation

- [Quickstart](docs/quickstart.md)
- [Configuration](docs/configuration.md)
- [Auth and row scoping](docs/auth.md)
- [Deploying](docs/deploying.md), and [Postgres settings and small machines](docs/deploy-tuning.md)
- [Local HTTPS and HTTP/2](docs/local-https.md)
- [Compatibility](docs/compatibility.md)
- [Comparison with upstream Electric](docs/comparison.md)
- [Limitations](docs/limitations.md)
- [Development and testing](docs/development.md)

For how shapes, offsets and the client libraries work in general, the upstream Electric guides on [shapes](https://electric.ax/docs/sync/guides/shapes) and the [HTTP API](https://electric.ax/docs/sync/api/http) apply here too.

## Development

```bash
npm install            # dev dependencies only: TypeScript and Node types
npm run typecheck
npm run test:setup     # one-time: creates the test database and role
npm test
```

See [docs/development.md](docs/development.md) for the fuzz, fault-injection, upstream and benchmark suites, and [AGENTS.md](AGENTS.md) for the invariants to keep in mind when changing the engine.

## License

[Apache 2.0](LICENSE).

ElectricSQL is a project of Electric DB Inc. `electric-ts` is an independent reimplementation of its HTTP sync protocol. Several test files are ports of upstream Electric's tests, which are also Apache 2.0 licensed.
