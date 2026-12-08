#!/usr/bin/env node
/**
 * Creates the `todos` table and seeds default sample tasks via Prisma.
 */

import { closePrisma } from "../src/lib/prisma.ts";
import { ensureAndSeedTodos } from "../src/lib/seed.ts";

async function main() {
  const forceReset = process.argv.includes("--reset");
  const todos = await ensureAndSeedTodos(forceReset);
  console.log(
    `✔ Seeded public.todos via Prisma (${todos.length} tasks ready in ${process.env.DATABASE_URL ?? "default DATABASE_URL"})`
  );
  await closePrisma();
}

void main();
