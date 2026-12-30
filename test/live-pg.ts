/**
 * Shared helpers for the test suites that need a real PostgreSQL server.
 *
 * - `LIVE_PG_URL` is `DATABASE_URL`, or the default local test database.
 * - `LIVE_PG_UNPRIV_URL` is the same server and database as a non-superuser
 *   (`unprivileged` / `password`, created by `npm run test:setup`).
 * - `probeLivePostgres()` checks that the server is reachable. When it is not,
 *   it prints a clear warning and the live suites are skipped, or it throws
 *   when `SLIPSTREAM_TEST_REQUIRE_PG=1` so that CI cannot pass by skipping them.
 */

import net from "node:net";
import { parsePostgresUrl } from "../src/pg/wire.ts";

export const DEFAULT_TEST_DATABASE_URL =
  "postgresql://postgres:password@127.0.0.1:5432/electric";

export const LIVE_PG_URL = process.env.DATABASE_URL ?? DEFAULT_TEST_DATABASE_URL;

function withCredentials(urlStr: string, user: string, password: string): string {
  const url = new URL(urlStr);
  url.username = user;
  url.password = password;
  return url.toString();
}

export const LIVE_PG_UNPRIV_URL =
  process.env.SLIPSTREAM_TEST_UNPRIV_DATABASE_URL ??
  withCredentials(LIVE_PG_URL, "unprivileged", "password");

function isTruthy(value: string | undefined): boolean {
  return value === "1" || value?.toLowerCase() === "true";
}

function checkReachable(host: string, port: number): Promise<boolean> {
  return new Promise<boolean>((resolve) => {
    const sock = net.createConnection({ host, port });
    const done = (ok: boolean) => {
      sock.destroy();
      resolve(ok);
    };
    // Generous: a busy machine running the whole suite can starve a test process for
    // over half a second, and a refused connection still answers at once.
    sock.setTimeout(5_000, () => done(false));
    sock.once("connect", () => done(true));
    sock.once("error", () => done(false));
  });
}

let probe: Promise<boolean> | undefined;

/**
 * Resolves to `true` when the live Postgres server is reachable. The check runs
 * once per process, so the skip warning is printed at most once.
 */
export function probeLivePostgres(): Promise<boolean> {
  probe ??= (async () => {
    const { host, port } = parsePostgresUrl(LIVE_PG_URL);
    const ok = await checkReachable(host, port);
    if (ok) return true;

    const unreachable = `PostgreSQL is not reachable at ${host}:${port}`;
    const howToFix =
      `Start Postgres with wal_level=logical, set DATABASE_URL if it is not ` +
      `${DEFAULT_TEST_DATABASE_URL}, and run \`npm run test:setup\`. ` +
      `See "Tests" in CONTRIBUTING.md.`;
    if (isTruthy(process.env.SLIPSTREAM_TEST_REQUIRE_PG)) {
      throw new Error(
        `${unreachable}, and SLIPSTREAM_TEST_REQUIRE_PG is set, so the live ` +
          `Postgres tests cannot be skipped. ${howToFix}`
      );
    }
    const message = `${unreachable}, so the live Postgres test suites were SKIPPED. ${howToFix}`;
    console.warn(`\n⚠️  ${message}\n`);
    return false;
  })();
  return probe;
}
