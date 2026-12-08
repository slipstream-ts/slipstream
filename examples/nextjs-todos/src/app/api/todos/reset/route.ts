import { NextResponse } from "next/server";
import { ensureAndSeedTodos } from "@/lib/db";

export async function POST() {
  const todos = await ensureAndSeedTodos(true);
  return NextResponse.json({ todos });
}
