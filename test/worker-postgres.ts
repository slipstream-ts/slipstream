/**
 * Loaded before each test file by `node scripts/test.ts --bun`. Gives every parallel Bun
 * worker its own Postgres server, by setting `DATABASE_URL` before `live-pg.ts` reads it.
 */

const urls = process.env.SLIPSTREAM_TEST_PG_URLS?.split(",");
if (urls) {
  const worker = Number(process.env.BUN_TEST_WORKER_ID ?? 1);
  const url = urls[worker - 1];
  if (!url) throw new Error(`No test Postgres for Bun worker ${process.env.BUN_TEST_WORKER_ID}`);
  process.env.DATABASE_URL = url;
}
