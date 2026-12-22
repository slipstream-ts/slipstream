import { TodosApp } from "@/components/todos-app";
import { listInitialTodos } from "@/lib/seed";

export const dynamic = "force-dynamic";

export default async function HomePage() {
  const initialTodos = await listInitialTodos();
  const directSlipstreamShapeUrl = process.env.NEXT_PUBLIC_SLIPSTREAM_URL
    ? `${process.env.NEXT_PUBLIC_SLIPSTREAM_URL.replace(/\/$/, "")}/v1/shape`
    : undefined;

  return (
    <TodosApp
      initialTodos={initialTodos}
      slipstreamUrl={directSlipstreamShapeUrl}
    />
  );
}
