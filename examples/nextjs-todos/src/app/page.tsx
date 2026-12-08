import { TodosApp } from "@/components/todos-app";
import { ensureAndSeedTodos } from "@/lib/seed";

export const dynamic = "force-dynamic";

export default async function HomePage() {
  const initialTodos = await ensureAndSeedTodos(false);
  const directElectricShapeUrl = process.env.NEXT_PUBLIC_ELECTRIC_URL
    ? `${process.env.NEXT_PUBLIC_ELECTRIC_URL.replace(/\/$/, "")}/v1/shape`
    : undefined;

  return (
    <TodosApp
      initialTodos={initialTodos}
      electricUrl={directElectricShapeUrl}
    />
  );
}
