import type { Todo } from "../generated/prisma/client.ts";
import { getPrisma } from "./prisma.ts";
import { INITIAL_SEED_TODOS, TODOS_SCHEMA_SETUP_SQL } from "./seed-data.ts";

/**
 * Ensures the `todos` schema (including `list_id` column and index) exists.
 */
export async function ensureTodosSchema(): Promise<void> {
  const prisma = getPrisma();
  for (const stmt of TODOS_SCHEMA_SETUP_SQL) {
    await prisma.$executeRawUnsafe(stmt);
  }
}

/**
 * Read-only initial query for Next.js SSR (`src/app/page.tsx`).
 * Never mutates or reseeds the database so an intentionally emptied list stays empty across page loads.
 */
export async function listInitialTodos(listId: string): Promise<Todo[]> {
  const prisma = getPrisma();
  try {
    return await prisma.todo.findMany({
      where: { list_id: listId },
      orderBy: { created_at: "desc" },
    });
  } catch {
    return [];
  }
}

/**
 * Idempotently seeds starter todos for a single private list.
 */
export async function seedListTodos(listId: string): Promise<Todo[]> {
  const prisma = getPrisma();
  const count = await prisma.todo.count({ where: { list_id: listId } });
  if (count === 0) {
    const now = Date.now();
    for (const item of INITIAL_SEED_TODOS) {
      await prisma.todo.create({
        data: {
          id: `${listId}-${item.id}`,
          list_id: listId,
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
    where: { list_id: listId },
    orderBy: { created_at: "desc" },
  });
}

/**
 * Schema initialization and startup/CLI seeding (`scripts/sync-stack.ts`, `scripts/seed.ts`).
 */
export async function ensureAndSeedTodos(
  forceReset = false,
  listId = "default"
): Promise<Todo[]> {
  await ensureTodosSchema();
  const prisma = getPrisma();

  if (forceReset) {
    await prisma.todo.deleteMany({ where: { list_id: listId } });
  }

  return seedListTodos(listId);
}
