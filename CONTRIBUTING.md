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

Requires **Node.js 24+** and PostgreSQL 16+ installed. Postgres does not have to be running: each run starts throwaway servers of its own, one per test worker, and deletes them at the end.

```bash
npm install
npm run typecheck     # Strict tsc --noEmit
npm run test:fast     # The quick test files, in seconds
npm run smoke         # Real server and client end to end, in about 2 seconds
npm run mutate        # Plants small bugs in your changed lines and lists those no quick test notices
npm test              # Every test on Node 24
npm run test:bun      # Every test on Bun
npm run check         # All of the above except test:fast, as CI does
```

Pass words to run only the files whose name contains one, and `--repeat` to look for flaky tests: `npm test -- where auth --repeat=20`. If Postgres is installed in an unusual place, set `SLIPSTREAM_TEST_PG_BIN` to the directory with `initdb`. To use Docker, set `SLIPSTREAM_TEST_PG_IMAGE=postgres:17`.

### Against a server of your own

`npm run test:shared` runs the Node suite against one running server with `wal_level = logical`. It connects with `DATABASE_URL`, which defaults to `postgresql://postgres:password@127.0.0.1:5432/electric`. The user in it must be able to create databases and roles, and use replication. Run `npm run test:setup` once first: it creates the database and the `unprivileged` role the permission tests use, and checks `wal_level`.

If that server is not reachable, the live suites are **skipped** and a warning is printed, so a green run without a database does not cover replication. Set `SLIPSTREAM_TEST_REQUIRE_PG=1` to make the run fail instead.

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
| `DATABASE_URL` | `postgresql://postgres:password@127.0.0.1:5432/electric` | Postgres used by `test:shared`, `test:upstream` and `test:setup` |
| `SLIPSTREAM_TEST_REQUIRE_PG` | unset | `1` makes the live suites fail instead of skip when Postgres is unreachable |
| `SLIPSTREAM_TEST_UNPRIV_DATABASE_URL` | `DATABASE_URL` with `unprivileged:password` | Non-superuser connection for the permission-error tests |
| `SLIPSTREAM_TEST_PG_BIN` | found automatically | Directory of the Postgres programs used for throwaway servers |
| `SLIPSTREAM_TEST_PG_IMAGE` | unset | Docker image to use for throwaway servers instead |
| `UPSTREAM_REPO_DIR` | `/tmp/electric-upstream` | Where `test:setup -- --upstream` clones the upstream repo |

## Releases

Merging a new `version` in `package.json` to `main` publishes it to npm and creates the matching GitHub release, through [`publish.yml`](.github/workflows/publish.yml). To change the version in `package.json` and `package-lock.json`, run this on a branch:

```bash
npm version minor --no-git-tag-version
```

npm never lets a version be published twice, so a bad release needs another version. If the workflow fails for a temporary reason, re-run it from the Actions tab.

npm needs a one-time setup by a package owner, **shortly before the first release that uses the workflow**: npm drops it if nothing is published through it within 2 days. In the package's settings on npmjs.com, add a trusted publisher for GitHub Actions with the organization `slipstream-ts`, the repository `slipstream` and the workflow filename `publish.yml`, and allow direct publishing with `npm publish`.
