"use server";

import { randomUUID } from "node:crypto";
import { cookies, headers } from "next/headers.js";
import type {
  Prisma,
  Todo,
  TodoPriority,
  TodoTag,
} from "../../generated/prisma/client.ts";
import { LIST_COOKIE_NAME, verifyListToken } from "../../lib/list-auth.ts";
import { getPrisma } from "../../lib/prisma.ts";
import {
  checkRateLimit,
  MAX_DELETE_BATCH,
  MAX_TITLE_LENGTH,
  MAX_TODOS_PER_LIST,
  RESET_LIMIT_PER_LIST,
  WRITE_LIMIT_PER_IP,
  WRITE_LIMIT_PER_LIST,
} from "../../lib/rate-limit.ts";
import { INITIAL_SEED_TODOS } from "../../lib/seed-data.ts";

const VALID_PRIORITIES = new Set<string>(["low", "medium", "high"]);
const VALID_TAGS = new Set<string>(["Engine", "Infra", "Design", "Docs"]);

async function getCurrentTxid(tx: Prisma.TransactionClient): Promise<number> {
  const rows = await tx.$queryRaw<Array<{ txid: string }>>`
    SELECT (pg_current_xact_id()::xid::text) AS txid
  `;
  return Number(rows[0]!.txid);
}

async function resolveAuthorizedList(
  explicitToken?: string
): Promise<{ listId: string; token: string }> {
  let rawToken: string | undefined = explicitToken;
  if (!rawToken) {
    try {
      const cookieStore = await cookies();
      rawToken = cookieStore.get(LIST_COOKIE_NAME)?.value;
    } catch {
      // Called outside Next.js request context (e.g. Node E2E test) without explicit token
    }
  }
  const verified = verifyListToken(rawToken);
  if (!verified) {
    throw new Error("Unauthorized: missing or invalid list session");
  }
  return verified;
}

async function enforceWriteRateLimit(
  listId: string,
  isReset = false
): Promise<void> {
  let clientIp = "local";
  try {
    const hdrs = await headers();
    const fwd = hdrs.get("x-forwarded-for");
    clientIp =
      fwd?.split(",")[0]?.trim() || hdrs.get("x-real-ip")?.trim() || "local";
  } catch {
    // Called outside Next.js request context
  }

  const listCheck = checkRateLimit(
    `write:list:${listId}`,
    WRITE_LIMIT_PER_LIST.limit,
    WRITE_LIMIT_PER_LIST.windowMs
  );
  if (!listCheck.allowed) {
    throw new Error(
      `Too many requests — please wait ${listCheck.retryAfterSec}s and try again.`
    );
  }

  const ipCheck = checkRateLimit(
    `write:ip:${clientIp}`,
    WRITE_LIMIT_PER_IP.limit,
    WRITE_LIMIT_PER_IP.windowMs
  );
  if (!ipCheck.allowed) {
    throw new Error(
      `Too many requests — please wait ${ipCheck.retryAfterSec}s and try again.`
    );
  }

  if (isReset) {
    const resetCheck = checkRateLimit(
      `reset:list:${listId}`,
      RESET_LIMIT_PER_LIST.limit,
      RESET_LIMIT_PER_LIST.windowMs
    );
    if (!resetCheck.allowed) {
      throw new Error(
        `Too many resets — please wait ${resetCheck.retryAfterSec}s and try again.`
      );
    }
  }
}

function validateTitle(raw: unknown): string {
  if (typeof raw !== "string") {
    throw new Error("Task title must be text.");
  }
  if (raw.includes("\0")) {
    throw new Error("Task title contains invalid characters.");
  }
  const trimmed = raw.trim();
  if (trimmed.length === 0) {
    throw new Error("Task title cannot be empty.");
  }
  if (trimmed.length > MAX_TITLE_LENGTH) {
    throw new Error(
      `Task title must be ${MAX_TITLE_LENGTH} characters or fewer.`
    );
  }
  return trimmed;
}

function validatePriority(raw: unknown): TodoPriority {
  if (typeof raw !== "string" || !VALID_PRIORITIES.has(raw)) {
    throw new Error("Invalid priority.");
  }
  return raw as TodoPriority;
}

function validateTag(raw: unknown): TodoTag {
  if (typeof raw !== "string" || !VALID_TAGS.has(raw)) {
    throw new Error("Invalid category tag.");
  }
  return raw as TodoTag;
}

export async function createTodoAction(
  input: {
    id: string;
    title: string;
    completed?: boolean;
    priority?: TodoPriority;
    tag?: TodoTag;
    created_at?: Date | string;
  },
  listToken?: string
): Promise<{ txid: number; todo: Todo }> {
  const auth = await resolveAuthorizedList(listToken);
  await enforceWriteRateLimit(auth.listId);

  const title = validateTitle(input.title);
  const priority =
    input.priority !== undefined ? validatePriority(input.priority) : "medium";
  const tag = input.tag !== undefined ? validateTag(input.tag) : "Engine";
  if (typeof input.id !== "string" || input.id.trim().length === 0 || input.id.length > 100) {
    throw new Error("Invalid task id.");
  }

  const prisma = getPrisma();
  return prisma.$transaction(async (tx) => {
    const existingCount = await tx.todo.count({
      where: { list_id: auth.listId },
    });
    if (existingCount >= MAX_TODOS_PER_LIST) {
      throw new Error(
        `This demo list is full (${MAX_TODOS_PER_LIST} tasks max). Delete a task or start a new list.`
      );
    }

    const txid = await getCurrentTxid(tx);
    const todo = await tx.todo.create({
      data: {
        id: input.id,
        list_id: auth.listId,
        title,
        completed: Boolean(input.completed ?? false),
        priority,
        tag,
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
  },
  listToken?: string
): Promise<{ txid: number; todo: Todo }> {
  const auth = await resolveAuthorizedList(listToken);
  await enforceWriteRateLimit(auth.listId);

  const data: {
    title?: string;
    completed?: boolean;
    priority?: TodoPriority;
    tag?: TodoTag;
  } = {};
  if (changes.title !== undefined) data.title = validateTitle(changes.title);
  if (changes.completed !== undefined) data.completed = Boolean(changes.completed);
  if (changes.priority !== undefined) {
    data.priority = validatePriority(changes.priority);
  }
  if (changes.tag !== undefined) data.tag = validateTag(changes.tag);

  const prisma = getPrisma();
  return prisma.$transaction(async (tx) => {
    const existing = await tx.todo.findFirst({
      where: { id, list_id: auth.listId },
    });
    if (!existing) {
      throw new Error("Todo not found.");
    }

    const txid = await getCurrentTxid(tx);
    const todo = await tx.todo.update({
      where: { id: existing.id },
      data,
    });
    return { txid, todo };
  });
}

export async function deleteTodosAction(
  ids: string[],
  listToken?: string
): Promise<{ txid: number }> {
  const auth = await resolveAuthorizedList(listToken);
  await enforceWriteRateLimit(auth.listId);

  if (!Array.isArray(ids) || ids.length > MAX_DELETE_BATCH) {
    throw new Error(`Cannot delete more than ${MAX_DELETE_BATCH} tasks at once.`);
  }

  const prisma = getPrisma();
  return prisma.$transaction(async (tx) => {
    const txid = await getCurrentTxid(tx);
    await tx.todo.deleteMany({
      where: {
        id: { in: ids },
        list_id: auth.listId,
      },
    });
    return { txid };
  });
}

export async function resetTodosSeedAction(
  listToken?: string
): Promise<{
  txid: number;
  todos: Todo[];
}> {
  const auth = await resolveAuthorizedList(listToken);
  await enforceWriteRateLimit(auth.listId, true);

  const prisma = getPrisma();
  return prisma.$transaction(async (tx) => {
    const txid = await getCurrentTxid(tx);
    await tx.todo.deleteMany({
      where: { list_id: auth.listId },
    });
    const now = Date.now();
    const todos: Todo[] = [];
    for (const item of INITIAL_SEED_TODOS) {
      const created = await tx.todo.create({
        data: {
          id: randomUUID(),
          list_id: auth.listId,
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
