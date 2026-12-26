# Contributing

Open a pull request against `main`. A maintainer approves the CI run for pull requests from forks, and the main test job must pass before merging.

To run the server from a checkout:

```bash
npm ci
DATABASE_URL="postgres://postgres:password@localhost:5432/mydb" \
HOST=127.0.0.1 SLIPSTREAM_INSECURE=true \
npm start
```

## Tests

Requires **Node.js 24+**. Most tests run without a database, but the live Postgres suites need PostgreSQL 16+ with `wal_level = logical`.

```bash
npm install
npm run typecheck     # Strict tsc --noEmit

# One-time setup: creates the database in DATABASE_URL and the `unprivileged`
# role the permission tests use, and checks wal_level. Safe to re-run.
npm run test:setup

npm test              # Node 24 test suite
npm run test:bun      # Bun test suite
```

The tests connect with `DATABASE_URL`, which defaults to `postgresql://postgres:password@127.0.0.1:5432/electric`. The user in it must be able to create databases and roles, and use replication.

If Postgres is not reachable, the live suites are **skipped** and a warning is printed, so a green run without a database does not cover replication. Set `SLIPSTREAM_TEST_REQUIRE_PG=1` (for example in CI) to make the run fail instead.

### Upstream client suite

`npm run test:upstream` runs the unmodified upstream `@electric-sql/client` v1.5.28 Vitest suite (699 tests) against a live Slipstream server:

```bash
npm run test:setup -- --upstream   # clones electric-sql/electric at the matching tag and installs it (needs git and npm)
npm run test:upstream
```

Setup uses upstream’s pinned pnpm through Corepack or `npm exec`. The runner checks that upstream’s SSE cancellation patch was applied. If an earlier installation skipped it, set `UPSTREAM_REPO_DIR` to a fresh directory for both commands.

The checkout goes to `/tmp/electric-upstream` (set `UPSTREAM_REPO_DIR` to change it). Upstream's test helpers always connect to Postgres at `localhost:54321` as `postgres` / `password`, database `electric`. The runner forwards port 54321 to the host and port in `DATABASE_URL`, so any port works, but the database name must be `electric`.

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | `postgresql://postgres:password@127.0.0.1:5432/electric` | Postgres used by the live tests and `test:setup` |
| `SLIPSTREAM_TEST_REQUIRE_PG` | unset | `1` makes the live suites fail instead of skip when Postgres is unreachable |
| `SLIPSTREAM_TEST_UNPRIV_DATABASE_URL` | `DATABASE_URL` with `unprivileged:password` | Non-superuser connection for the permission-error tests |
| `UPSTREAM_REPO_DIR` | `/tmp/electric-upstream` | Where `test:setup -- --upstream` clones the upstream repo |

## Releases

Publishing a GitHub release publishes the same version to npm, through [`publish.yml`](.github/workflows/publish.yml):

1. Merge a pull request that changes `version` in `package.json` and `package-lock.json`.
2. [Create a release](https://github.com/slipstream-ts/slipstream/releases/new) on `main` with the tag `v` plus that version, such as `v0.2.0`, and write the release notes.
3. The workflow checks the tag, runs CI and publishes. npm's `latest` tag moves to the new version. If a job fails for a temporary reason, re-run it from the Actions tab.

npm needs a one-time setup by a package owner, **right before the first release that uses the workflow**: npm drops it if nothing is published through it within 2 days. In the package's settings on npmjs.com, add a trusted publisher for GitHub Actions with the organization `slipstream-ts`, the repository `slipstream` and the workflow filename `publish.yml`, and allow direct publishing with `npm publish`.
