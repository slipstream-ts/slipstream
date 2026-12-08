# Development and testing

The server has no runtime dependencies and no build step. Node runs the `.ts` files in `src/` directly. The only packages `npm install` adds are TypeScript and Node's type definitions, for type checking.

Before changing the engine, read [AGENTS.md](../AGENTS.md). It lists the protocol details and invariants that are easy to break, and the rules for working alongside other contributors and their agents.

## Layout

| Path | What is in it |
| :--- | :--- |
| `src/cli.ts` | Command-line entry point: reads the environment and starts the server. |
| `src/http/` | HTTP server (HTTP/1.1 and HTTP/2), the `/v1/shape` handler, auth, the dashboard. |
| `src/engine/` | Shapes: the shape manager, per-shape state, row keys, partitions, subquery tags. |
| `src/pg/` | Postgres: the wire protocol client, logical replication and `pgoutput` decoding, publication management, snapshot workers. |
| `src/where/` | The `WHERE` clause lexer, parser, type rules and evaluator. |
| `src/storage/` | Shape log storage: SQLite and an in-memory store. |
| `src/client/` | A small `ShapeStream` client used by tests and tools. Applications should use `@electric-sql/client`. |
| `test/` | Unit and live-Postgres tests, plus `fuzz/` and `fault/`. |
| `bench/`, `scripts/` | Benchmarks, load tests, memory profiling, deploy and test setup scripts. |
| `deploy/` | The systemd unit and the Fly.io Dockerfile. |

## Running the tests

You need Node.js 24 or newer. Most tests run without a database. The live suites need Postgres 16 or newer with `wal_level = logical`.

```bash
npm install
npm run typecheck       # strict tsc --noEmit

# One-time: creates the database in DATABASE_URL and the `unprivileged` role
# that the permission tests use, and checks wal_level. Safe to run again.
npm run test:setup

npm test                # Node test runner
npm run test:bun        # the same suite on Bun
```

The tests connect with `DATABASE_URL`, which defaults to `postgresql://postgres:password@127.0.0.1:5432/electric`. That user must be able to create databases and roles and to use replication.

**If Postgres is not reachable, the live suites are skipped** with a warning, so a green run without a database says nothing about replication. Set `ELECTRIC_TEST_REQUIRE_PG=1` to make the run fail instead.

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | `postgresql://postgres:password@127.0.0.1:5432/electric` | Postgres used by the live tests and `test:setup`. |
| `ELECTRIC_TEST_REQUIRE_PG` | unset | `1` makes the live suites fail instead of skip when Postgres is unreachable. |
| `ELECTRIC_TEST_UNPRIV_DATABASE_URL` | `DATABASE_URL` with `unprivileged:password` | Non-superuser connection for the permission tests. |
| `UPSTREAM_REPO_DIR` | `/tmp/electric-upstream` | Where `test:setup -- --upstream` puts the upstream checkout. |

## Upstream client suite

`npm run test:upstream` runs the unmodified upstream `@electric-sql/client` 1.5.28 Vitest suite (699 tests) against a live `electric-ts` server.

```bash
npm run test:setup -- --upstream   # clones electric-sql/electric at the matching tag and installs it (needs git; uses corepack pnpm)
npm run test:upstream
```

Upstream's test helpers always connect to Postgres at `localhost:54321` as `postgres` / `password`, database `electric`. The runner forwards port 54321 to the host and port in `DATABASE_URL`, so any port works, but the database name must be `electric`.

Run this suite whenever you touch the HTTP handler, offsets, or anything a client can observe.

## Fuzz and fault-injection tests

```bash
npm run test:fuzz       # WHERE evaluator against Postgres as the oracle, parser and pgoutput fuzzing
npm run test:fault      # network cuts, walsender kills, SIGKILL and SIGTERM restarts
```

Both need a live Postgres. Every fuzz run prints its seed, and `FUZZ_SEED=<n>` reproduces a failure. See [test/fuzz/README.md](../test/fuzz/README.md) and [test/fault/README.md](../test/fault/README.md).

## Benchmarks and load tests

```bash
node bench/run.ts --quick                              # micro and end-to-end benchmarks
npm run bench:ab -- --base origin/main --head HEAD     # before/after on the same machine
npm run load -- --duration 60 --check                  # 400 clients, 200 shapes, 100 tx/s
```

See [bench/README.md](../bench/README.md). To profile memory on a small machine, see [Postgres settings and small machines](deploy-tuning.md#small-machines-256512-mb).

## Continuous integration

Two GitHub Actions workflows run on a self-hosted runner with Postgres 17:

- **CI**, on every pull request and on `main`: type check, the Node suite and the Bun suite, against a Postgres 17 container.
- **Extended tests and benchmarks**: a short fuzz and fault run plus an A/B benchmark on pull requests, and a longer fuzz, fault and soak run every night.

## Pull requests

- Work on a branch and open a pull request against `main`. Do not push to `main`.
- Say in the description which suites you ran, and include before and after numbers for anything that touches a hot path.
- Keep `dependencies` in `package.json` empty.
