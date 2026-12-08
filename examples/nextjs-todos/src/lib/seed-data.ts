import type { TodoPriority, TodoTag } from "./types.ts";

export const TODOS_TABLE_SQL = `
CREATE TABLE IF NOT EXISTS public.todos (
  id TEXT PRIMARY KEY,
  title TEXT NOT NULL,
  completed BOOLEAN NOT NULL DEFAULT FALSE,
  priority TEXT NOT NULL DEFAULT 'medium',
  tag TEXT NOT NULL DEFAULT 'Engine',
  created_at TEXT NOT NULL
);
`;

export interface SeedTodoItem {
  id: string;
  title: string;
  completed: boolean;
  priority: TodoPriority;
  tag: TodoTag;
  minutesAgo: number;
}

export const INITIAL_SEED_TODOS: SeedTodoItem[] = [
  {
    id: "todo-1",
    title: "Verify Postgres v3 logical replication stream",
    completed: true,
    priority: "high",
    tag: "Engine",
    minutesAgo: 95,
  },
  {
    id: "todo-2",
    title: "Persist SQLite shape state across deploys",
    completed: true,
    priority: "high",
    tag: "Infra",
    minutesAgo: 62,
  },
  {
    id: "todo-3",
    title: "Ship Next.js + shadcn/ui real-time Todos",
    completed: false,
    priority: "high",
    tag: "Design",
    minutesAgo: 28,
  },
  {
    id: "todo-4",
    title: "Benchmark SSE fan-out on a 512 MB machine",
    completed: false,
    priority: "medium",
    tag: "Infra",
    minutesAgo: 14,
  },
  {
    id: "todo-5",
    title: "Document row-level auth with shape proxies",
    completed: false,
    priority: "low",
    tag: "Docs",
    minutesAgo: 4,
  },
];
