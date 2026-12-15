"use server";

import type {
  Prisma,
  Todo,
  TodoPriority,
  TodoTag,
} from "../../generated/prisma/client.ts";
import { getPrisma } from "../../lib/prisma.ts";
import { INITIAL_SEED_TODOS } from "../../lib/seed-data.ts";

async function getCurrentTxid(tx: Prisma.TransactionClient): Promise<number> {
  const rows = await tx.$queryRaw<Array<{ txid: string }>>`
    SELECT (pg_current_xact_id()::xid::text) AS txid
  `;
  return Number(rows[0]!.txid);
}

export async function createTodoAction(input: {
  id: string;
  title: string;
  completed?: boolean;
  priority?: TodoPriority;
  tag?: TodoTag;
  created_at?: Date | string;
}): Promise<{ txid: number; todo: Todo }> {
  const prisma = getPrisma();
  return prisma.$transaction(async (tx) => {
    const txid = await getCurrentTxid(tx);
    const todo = await tx.todo.create({
      data: {
        id: input.id,
        title: input.title.trim(),
        completed: input.completed ?? false,
        priority: input.priority ?? "medium",
        tag: input.tag ?? "Engine",
        created_at: input.created_at ? new Date(input.created_at) : new Date(),
      },
    });
    return { txid, todo };
  });
}

export async function updateTodoAction(
  id: string,
  changes: {
    title?: string;
    completed?: boolean;
    priority?: TodoPriority;
    tag?: TodoTag;
  }
): Promise<{ txid: number; todo: Todo }> {
  const prisma = getPrisma();
  return prisma.$transaction(async (tx) => {
    const txid = await getCurrentTxid(tx);
    const todo = await tx.todo.update({
      where: { id },
      data: {
        ...(changes.title !== undefined ? { title: changes.title.trim() } : {}),
        ...(changes.completed !== undefined
          ? { completed: changes.completed }
          : {}),
        ...(changes.priority !== undefined
          ? { priority: changes.priority }
          : {}),
        ...(changes.tag !== undefined ? { tag: changes.tag } : {}),
      },
    });
    return { txid, todo };
  });
}

export async function deleteTodosAction(
  ids: string[]
): Promise<{ txid: number }> {
  const prisma = getPrisma();
  return prisma.$transaction(async (tx) => {
    const txid = await getCurrentTxid(tx);
    await tx.todo.deleteMany({
      where: { id: { in: ids } },
    });
    return { txid };
  });
}

export async function resetTodosSeedAction(): Promise<{
  txid: number;
  todos: Todo[];
}> {
  const prisma = getPrisma();
  return prisma.$transaction(async (tx) => {
    const txid = await getCurrentTxid(tx);
    await tx.todo.deleteMany();
    const now = Date.now();
    const todos: Todo[] = [];
    for (const item of INITIAL_SEED_TODOS) {
      const created = await tx.todo.create({
        data: {
          id: item.id,
          title: item.title,
          completed: item.completed,
          priority: item.priority,
          tag: item.tag,
          created_at: new Date(now - item.minutesAgo * 60_000),
        },
      });
      todos.push(created);
    }
    return { txid, todos };
  });
}
