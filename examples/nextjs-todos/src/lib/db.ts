import { randomUUID } from "node:crypto";
import pg from "pg";
import { INITIAL_SEED_TODOS, TODOS_TABLE_SQL } from "./seed-data.ts";
import type { Todo, TodoPriority, TodoTag } from "./types.ts";

const { Pool } = pg;

declare global {
  // Preserve a single pg Pool across Next.js HMR reloads in dev
  var __electricTodosPool: pg.Pool | undefined;
  var __electricTodosPoolUrl: string | undefined;
}

export function getDatabaseUrl(): string {
  return (
    process.env.DATABASE_URL ??
    "postgresql://postgres:password@127.0.0.1:5432/electric"
  );
}

export function getPool(): pg.Pool {
  const connectionString = getDatabaseUrl();
  if (
    !globalThis.__electricTodosPool ||
    globalThis.__electricTodosPoolUrl !== connectionString
  ) {
    globalThis.__electricTodosPool?.end().catch(() => {});
    globalThis.__electricTodosPool = new Pool({
      connectionString,
      max: 5,
    });
    globalThis.__electricTodosPoolUrl = connectionString;
  }
  return globalThis.__electricTodosPool;
}

export async function closePool(): Promise<void> {
  const pool = globalThis.__electricTodosPool;
  globalThis.__electricTodosPool = undefined;
  globalThis.__electricTodosPoolUrl = undefined;
  if (pool) {
    await pool.end().catch(() => {});
  }
}

function normalizeBoolean(value: unknown): boolean {
  return value === true || value === "true" || value === "t" || value === 1 || value === "1";
}

export function normalizeTodoRow(raw: Record<string, unknown>): Todo {
  const priority = raw.priority;
  const tag = raw.tag;
  return {
    id: String(raw.id),
    title: String(raw.title ?? ""),
    completed: normalizeBoolean(raw.completed),
    priority:
      priority === "low" || priority === "medium" || priority === "high"
        ? priority
        : "medium",
    tag:
      tag === "Engine" || tag === "Infra" || tag === "Design" || tag === "Docs"
        ? tag
        : "Engine",
    created_at:
      raw.created_at instanceof Date
        ? raw.created_at.toISOString()
        : String(raw.created_at ?? new Date().toISOString()),
  };
}

export async function ensureAndSeedTodos(forceReset = false): Promise<Todo[]> {
  const pool = getPool();
  await pool.query(TODOS_TABLE_SQL);

  if (forceReset) {
    await pool.query("DELETE FROM public.todos");
  }

  const existing = await pool.query("SELECT COUNT(*) AS count FROM public.todos");
  const count = Number(existing.rows[0]?.count ?? 0);

  if (count === 0) {
    const now = Date.now();
    for (const item of INITIAL_SEED_TODOS) {
      const createdAt = new Date(now - item.minutesAgo * 60_000).toISOString();
      await pool.query(
        "INSERT INTO public.todos (id, title, completed, priority, tag, created_at) VALUES ($1, $2, $3, $4, $5, $6)",
        [item.id, item.title, item.completed, item.priority, item.tag, createdAt]
      );
    }
  }

  return listTodos();
}

export async function listTodos(): Promise<Todo[]> {
  const pool = getPool();
  await pool.query(TODOS_TABLE_SQL);
  const res = await pool.query(
    "SELECT id, title, completed, priority, tag, created_at FROM public.todos ORDER BY created_at DESC"
  );
  return res.rows.map((r) => normalizeTodoRow(r));
}

export async function createTodo(input: {
  title: string;
  priority?: TodoPriority;
  tag?: TodoTag;
}): Promise<Todo> {
  const pool = getPool();
  const id = randomUUID();
  const title = input.title.trim();
  const priority: TodoPriority = input.priority ?? "medium";
  const tag: TodoTag = input.tag ?? "Engine";
  const createdAt = new Date().toISOString();

  await pool.query(
    "INSERT INTO public.todos (id, title, completed, priority, tag, created_at) VALUES ($1, $2, $3, $4, $5, $6)",
    [id, title, false, priority, tag, createdAt]
  );

  return {
    id,
    title,
    completed: false,
    priority,
    tag,
    created_at: createdAt,
  };
}

export async function updateTodo(
  id: string,
  patch: {
    title?: string;
    completed?: boolean;
    priority?: TodoPriority;
    tag?: TodoTag;
  }
): Promise<void> {
  const pool = getPool();
  if (patch.completed !== undefined && patch.title === undefined && patch.priority === undefined && patch.tag === undefined) {
    await pool.query(
      "UPDATE public.todos SET completed = $1 WHERE id = $2",
      [patch.completed, id]
    );
    return;
  }
  if (patch.title !== undefined && patch.completed === undefined && patch.priority === undefined && patch.tag === undefined) {
    await pool.query(
      "UPDATE public.todos SET title = $1 WHERE id = $2",
      [patch.title.trim(), id]
    );
    return;
  }
  if (patch.priority !== undefined && patch.completed === undefined && patch.title === undefined && patch.tag === undefined) {
    await pool.query(
      "UPDATE public.todos SET priority = $1 WHERE id = $2",
      [patch.priority, id]
    );
    return;
  }
  if (patch.tag !== undefined && patch.completed === undefined && patch.title === undefined && patch.priority === undefined) {
    await pool.query(
      "UPDATE public.todos SET tag = $1 WHERE id = $2",
      [patch.tag, id]
    );
    return;
  }

  const current = await pool.query(
    "SELECT id, title, completed, priority, tag, created_at FROM public.todos WHERE id = $1",
    [id]
  );
  if (current.rows.length === 0) return;
  const row = normalizeTodoRow(current.rows[0]);
  await pool.query(
    "UPDATE public.todos SET title = $1, completed = $2, priority = $3, tag = $4 WHERE id = $5",
    [
      patch.title !== undefined ? patch.title.trim() : row.title,
      patch.completed !== undefined ? patch.completed : row.completed,
      patch.priority ?? row.priority,
      patch.tag ?? row.tag,
      id,
    ]
  );
}

export async function deleteTodo(id: string): Promise<void> {
  const pool = getPool();
  await pool.query("DELETE FROM public.todos WHERE id = $1", [id]);
}

export async function clearCompletedTodos(): Promise<void> {
  const pool = getPool();
  await pool.query("DELETE FROM public.todos WHERE completed = TRUE");
}
