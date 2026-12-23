/**
 * Where the upstream `@electric-sql/client` test suite lives, and which release
 * `slipstream-ts` is verified against. Shared by `setup-test-env.ts` and
 * `run-upstream-vitest.ts`.
 */

import { spawnSync } from "node:child_process";
import fs from "node:fs";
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

/** Upstream patches SSE cancellation in both builds. pnpm 11 ignores the
 * package.json patch declaration, even when Vitest itself installs fine. */
export function checkUpstreamSsePatch(clientDir = UPSTREAM_CLIENT_DIR): void {
  const patch = path.resolve(clientDir, "../../patches/@microsoft__fetch-event-source.patch");
  if (!fs.existsSync(patch)) return; // Allow other upstream layouts/releases.
  const dep = path.join(clientDir, "node_modules/@microsoft/fetch-event-source");
  if (fs.existsSync(dep)) {
    const cwd = fs.realpathSync(dep);
    // A nested git apply silently skips paths outside the checkout subdirectory.
    // Check the installed files as a standalone directory without changing them.
    const result = spawnSync("git", ["apply", "--reverse", "--check", patch], {
      cwd,
      env: { ...process.env, GIT_CEILING_DIRECTORIES: path.dirname(cwd) },
    });
    if (result.error) throw result.error;
    if (result.status === 0) return;
  }
  throw new Error(
    "Cannot verify the upstream fetch-event-source patch required for SSE refresh. " +
    "Use a fresh UPSTREAM_REPO_DIR and run npm run test:setup -- --upstream with the pinned pnpm."
  );
}
