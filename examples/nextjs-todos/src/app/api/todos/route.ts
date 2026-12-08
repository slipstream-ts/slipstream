import { NextResponse } from "next/server";
import {
  clearCompletedTodos,
  createTodo,
  ensureAndSeedTodos,
} from "@/lib/db";
import type { TodoPriority, TodoTag } from "@/lib/types";

export async function GET() {
  const todos = await ensureAndSeedTodos(false);
  return NextResponse.json({ todos });
}

export async function POST(request: Request) {
  const body = (await request.json()) as {
    title?: string;
    priority?: TodoPriority;
    tag?: TodoTag;
  };
  const title = body.title?.trim();
  if (!title) {
    return NextResponse.json(
      { error: "Title is required" },
      { status: 400 }
    );
  }

  const todo = await createTodo({
    title,
    priority: body.priority,
    tag: body.tag,
  });
  return NextResponse.json({ todo }, { status: 201 });
}

export async function DELETE() {
  await clearCompletedTodos();
  return NextResponse.json({ ok: true });
}
