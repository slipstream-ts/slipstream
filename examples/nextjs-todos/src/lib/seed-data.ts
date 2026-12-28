import type { TodoPriority, TodoTag } from "../generated/prisma/enums.ts";

export const TODOS_SCHEMA_SETUP_SQL = [
  `DO $$ BEGIN CREATE TYPE "TodoPriority" AS ENUM ('low', 'medium', 'high'); EXCEPTION WHEN duplicate_object THEN NULL; END $$`,
  `DO $$ BEGIN CREATE TYPE "TodoTag" AS ENUM ('Engine', 'Infra', 'Design', 'Docs'); EXCEPTION WHEN duplicate_object THEN NULL; END $$`,
  `CREATE TABLE IF NOT EXISTS "public"."todos" (
    "id" TEXT NOT NULL PRIMARY KEY,
    "list_id" TEXT NOT NULL DEFAULT 'default',
    "title" TEXT NOT NULL,
    "completed" BOOLEAN NOT NULL DEFAULT FALSE,
    "priority" "TodoPriority" NOT NULL DEFAULT 'medium',
    "tag" "TodoTag" NOT NULL DEFAULT 'Engine',
    "created_at" TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP
  )`,
  `ALTER TABLE "public"."todos" ADD COLUMN IF NOT EXISTS "list_id" TEXT NOT NULL DEFAULT 'default'`,
  `CREATE INDEX IF NOT EXISTS "todos_list_id_created_at_idx" ON "public"."todos" ("list_id", "created_at" DESC)`,
];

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
