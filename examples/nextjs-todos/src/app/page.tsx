import { cookies } from "next/headers";
import { redirect } from "next/navigation";
import { TodosApp } from "@/components/todos-app";
import { LIST_COOKIE_NAME, verifyListToken } from "@/lib/list-auth";
import { listInitialTodos } from "@/lib/seed";

export const dynamic = "force-dynamic";

export default async function HomePage() {
  const cookieStore = await cookies();
  const verified = verifyListToken(cookieStore.get(LIST_COOKIE_NAME)?.value);
  if (!verified) {
    redirect("/api/list?init=1");
  }

  const initialTodos = await listInitialTodos(verified.listId);
  const slipstreamUrl = process.env.SLIPSTREAM_URL;
  if (!slipstreamUrl) {
    throw new Error("Set SLIPSTREAM_URL to the public sync server URL");
  }

  return (
    <TodosApp
      initialTodos={initialTodos}
      listId={verified.listId}
      listToken={verified.token}
      slipstreamUrl={new URL(slipstreamUrl).origin}
    />
  );
}
