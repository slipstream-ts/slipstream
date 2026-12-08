#!/usr/bin/env node
/**
 * Creates the `todos` table and seeds default sample tasks into `DATABASE_URL`.
 */

import { ensureAndSeedTodos, getPool } from "../src/lib/db.ts";

async function main() {
  const forceReset = process.argv.includes("--reset");
  const todos = await ensureAndSeedTodos(forceReset);
  console.log(
    `✔ Seeded public.todos (${todos.length} tasks ready in ${process.env.DATABASE_URL ?? "default DATABASE_URL"})`
  );
  await getPool().end();
}

void main();
