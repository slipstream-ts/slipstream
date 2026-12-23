import { PrismaPg } from "@prisma/adapter-pg";
import pg from "pg";
import { PrismaClient } from "../generated/prisma/client.ts";

const { Pool } = pg;

declare global {
  var __slipstreamTodosPool: pg.Pool | undefined;
  var __slipstreamTodosPrisma: PrismaClient | undefined;
  var __slipstreamTodosDatabaseUrl: string | undefined;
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
    !globalThis.__slipstreamTodosPrisma ||
    globalThis.__slipstreamTodosDatabaseUrl !== connectionString
  ) {
    globalThis.__slipstreamTodosPool?.end().catch(() => {});
    const pool = new Pool({
      connectionString,
      max: 5,
    });
    const adapter = new PrismaPg(pool);
    globalThis.__slipstreamTodosPool = pool;
    globalThis.__slipstreamTodosPrisma = new PrismaClient({ adapter });
    globalThis.__slipstreamTodosDatabaseUrl = connectionString;
  }
  return globalThis.__slipstreamTodosPrisma;
}

export async function closePrisma(): Promise<void> {
  const prisma = globalThis.__slipstreamTodosPrisma;
  const pool = globalThis.__slipstreamTodosPool;
  globalThis.__slipstreamTodosPrisma = undefined;
  globalThis.__slipstreamTodosPool = undefined;
  globalThis.__slipstreamTodosDatabaseUrl = undefined;
  if (prisma) {
    await prisma.$disconnect().catch(() => {});
  }
  if (pool) {
    await pool.end().catch(() => {});
  }
}
