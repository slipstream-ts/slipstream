import { cookies } from "next/headers";
import { NextResponse } from "next/server";
import {
  createListToken,
  getListCookieOptions,
  LIST_COOKIE_NAME,
  verifyListToken,
} from "@/lib/list-auth";
import { ensureTodosSchema, seedListTodos } from "@/lib/seed";

export const runtime = "nodejs";
export const dynamic = "force-dynamic";

export async function GET(request: Request) {
  const url = new URL(request.url);
  const invite = url.searchParams.get("invite");

  if (invite !== null) {
    const verifiedInvite = verifyListToken(invite);
    if (verifiedInvite) {
      const res = NextResponse.redirect(new URL("/", request.url));
      res.cookies.set(
        LIST_COOKIE_NAME,
        verifiedInvite.token,
        getListCookieOptions()
      );
      return res;
    }
    // Invalid invite link: fall back to a fresh private list
  }

  if (url.searchParams.get("init") === "1" || invite !== null) {
    const cookieStore = await cookies();
    const existing = verifyListToken(cookieStore.get(LIST_COOKIE_NAME)?.value);
    if (existing && invite === null) {
      return NextResponse.redirect(new URL("/", request.url));
    }

    const { listId, token } = createListToken();
    await ensureTodosSchema();
    await seedListTodos(listId);

    const res = NextResponse.redirect(new URL("/", request.url));
    res.cookies.set(LIST_COOKIE_NAME, token, getListCookieOptions());
    return res;
  }

  return NextResponse.redirect(new URL("/", request.url));
}

export async function POST() {
  const { listId, token } = createListToken();
  await ensureTodosSchema();
  await seedListTodos(listId);

  const res = NextResponse.json({ listId }, { status: 201 });
  res.cookies.set(LIST_COOKIE_NAME, token, getListCookieOptions());
  return res;
}
