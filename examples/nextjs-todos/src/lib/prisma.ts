import { PrismaPg } from "@prisma/adapter-pg";
import pg from "pg";
import { PrismaClient } from "../generated/prisma/client.ts";

const { Pool } = pg;

declare global {
  var __electricTodosPool: pg.Pool | undefined;
  var __electricTodosPrisma: PrismaClient | undefined;
  var __electricTodosDatabaseUrl: string | undefined;
}

export function getDatabaseUrl(): string {
  return (
    process.env.DATABASE_URL ??
    "postgresql://postgres:password@127.0.0.1:5432/electric"
  );
}

export function getPrisma(): PrismaClient {
  const connectionString = getDatabaseUrl();
  if (
    !globalThis.__electricTodosPrisma ||
    globalThis.__electricTodosDatabaseUrl !== connectionString
  ) {
    globalThis.__electricTodosPool?.end().catch(() => {});
    const pool = new Pool({
      connectionString,
      max: 5,
    });
    const adapter = new PrismaPg(pool);
    globalThis.__electricTodosPool = pool;
    globalThis.__electricTodosPrisma = new PrismaClient({ adapter });
    globalThis.__electricTodosDatabaseUrl = connectionString;
  }
  return globalThis.__electricTodosPrisma;
}

export async function closePrisma(): Promise<void> {
  const prisma = globalThis.__electricTodosPrisma;
  const pool = globalThis.__electricTodosPool;
  globalThis.__electricTodosPrisma = undefined;
  globalThis.__electricTodosPool = undefined;
  globalThis.__electricTodosDatabaseUrl = undefined;
  if (prisma) {
    await prisma.$disconnect().catch(() => {});
  }
  if (pool) {
    await pool.end().catch(() => {});
  }
}
