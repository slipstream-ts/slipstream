/**
 * Where the upstream `@electric-sql/client` test suite lives, and which release
 * `electric-ts` is verified against. Shared by `setup-test-env.ts` and
 * `run-upstream-vitest.ts`.
 */

import path from "node:path";

export const UPSTREAM_REPO_URL = "https://github.com/electric-sql/electric";
export const UPSTREAM_CLIENT_TAG = "@electric-sql/client@1.5.28";

/** Root of the cloned upstream monorepo. */
export const UPSTREAM_REPO_DIR =
  process.env.UPSTREAM_REPO_DIR ?? "/tmp/electric-upstream";

/** The `packages/typescript-client` package inside the upstream checkout. */
export const UPSTREAM_CLIENT_DIR =
  process.env.UPSTREAM_CLIENT_DIR ??
  path.join(UPSTREAM_REPO_DIR, "packages", "typescript-client");

/**
 * Upstream's `test/support/test-helpers.ts` hard-codes Postgres on
 * `localhost:54321`. The runner bridges this port to `DATABASE_URL`.
 */
export const UPSTREAM_PG_PORT = 54321;
