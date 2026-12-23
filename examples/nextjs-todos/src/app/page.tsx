import { TodosApp } from "@/components/todos-app";
import { listInitialTodos } from "@/lib/seed";

export const dynamic = "force-dynamic";

export default async function HomePage() {
  const initialTodos = await listInitialTodos();
  const slipstreamUrl = process.env.SLIPSTREAM_URL;
  if (!slipstreamUrl) throw new Error("Set SLIPSTREAM_URL to the public sync server URL");

  return (
    <TodosApp
      initialTodos={initialTodos}
      slipstreamUrl={new URL(slipstreamUrl).origin}
    />
  );
}
