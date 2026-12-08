import type { Todo } from "../generated/prisma/client.ts";
import { getPrisma } from "./prisma.ts";
import { INITIAL_SEED_TODOS, TODOS_SCHEMA_SETUP_SQL } from "./seed-data.ts";

/**
 * Read-only initial query for Next.js SSR (`src/app/page.tsx`).
 * Never mutates or reseeds the database so an intentionally emptied list stays empty across page loads.
 */
export async function listInitialTodos(): Promise<Todo[]> {
  const prisma = getPrisma();
  try {
    return await prisma.todo.findMany({
      orderBy: { created_at: "desc" },
    });
  } catch {
    return [];
  }
}

/**
 * Schema initialization and startup/CLI seeding (`scripts/sync-stack.ts`, `scripts/seed.ts`).
 */
export async function ensureAndSeedTodos(forceReset = false): Promise<Todo[]> {
  const prisma = getPrisma();

  for (const stmt of TODOS_SCHEMA_SETUP_SQL) {
    await prisma.$executeRawUnsafe(stmt);
  }

  if (forceReset) {
    await prisma.todo.deleteMany();
  }

  const count = await prisma.todo.count();
  if (count === 0) {
    const now = Date.now();
    for (const item of INITIAL_SEED_TODOS) {
      await prisma.todo.create({
        data: {
          id: item.id,
          title: item.title,
          completed: item.completed,
          priority: item.priority,
          tag: item.tag,
          created_at: new Date(now - item.minutesAgo * 60_000),
        },
      });
    }
  }

  return prisma.todo.findMany({
    orderBy: { created_at: "desc" },
  });
}
