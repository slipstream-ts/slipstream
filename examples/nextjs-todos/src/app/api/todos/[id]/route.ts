import { NextResponse } from "next/server";
import { deleteTodo, updateTodo } from "@/lib/db";
import type { TodoPriority, TodoTag } from "@/lib/types";

export async function PATCH(
  request: Request,
  context: { params: Promise<{ id: string }> }
) {
  const { id } = await context.params;
  const body = (await request.json()) as {
    title?: string;
    completed?: boolean;
    priority?: TodoPriority;
    tag?: TodoTag;
  };

  await updateTodo(id, body);
  return NextResponse.json({ ok: true });
}

export async function DELETE(
  _request: Request,
  context: { params: Promise<{ id: string }> }
) {
  const { id } = await context.params;
  await deleteTodo(id);
  return NextResponse.json({ ok: true });
}
