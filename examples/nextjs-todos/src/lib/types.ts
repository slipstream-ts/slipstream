import type { Row } from "@electric-sql/client";

export type TodoPriority = "low" | "medium" | "high";
export type TodoTag = "Engine" | "Infra" | "Design" | "Docs";

export interface Todo extends Row {
  id: string;
  title: string;
  completed: boolean;
  priority: TodoPriority;
  tag: TodoTag;
  created_at: string;
}
