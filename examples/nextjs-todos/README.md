# Next.js + shadcn/ui + TanStack DB + Prisma Todos (`electric-ts`)

A minimal, single-page **Next.js 15 + shadcn/ui** Todos app powered by:
- **Prisma 7** (`prisma/schema.prisma` + `@prisma/adapter-pg`) as the single source of truth for schema, types (`Todo`, `TodoPriority`, `TodoTag`), seeding, and mutations
- **Next.js Server Actions** (`src/app/actions/todos.ts`) running Prisma `$transaction` mutations and returning `{ txid }` (`pg_current_xact_id()`)
- **TanStack DB** (`@tanstack/react-db` + `@tanstack/electric-db-collection`) sharing Prisma's generated `Todo` type directly (`electricCollectionOptions<Todo>`) with optimistic mutations reconciled via `collection.utils.awaitTxId(txid)`
- **`electric-ts`** streaming real-time Postgres logical replication over SSE (`/v1/shape?table=todos`)

## Quick Start

Requires **Node.js 24+**.

```bash
cd examples/nextjs-todos
npm install
npm run dev
```

Open **[http://localhost:3000](http://localhost:3000)** (if port `3000` is occupied, `npm run dev` automatically selects the next available port and prints it).

### What `npm run dev` does automatically
1. **Database**: Connects to `DATABASE_URL` if set (or local PostgreSQL on `127.0.0.1:5432` with `wal_level = logical`). If no local Postgres server is running, it starts a zero-setup local Postgres v3 wire server backed by `node:sqlite` (`./data/todos-pg.sqlite`) so Prisma and `electric-ts` work immediately without Docker.
2. **Prisma Seed**: Ensures `public.todos` exists and seeds 5 sample tasks via Prisma (`npm run seed -- --reset` resets the seed anytime, or click **Reset** in the header).
3. **Sync Server**: Starts `electric-ts` locally (`http://127.0.0.1:3001/v1/shape?table=todos`).
4. **Web UI**: Launches Next.js.

## Verification

```bash
npm run db:generate # Generate Prisma Client & browser types
npm run typecheck   # tsc --noEmit
npm test            # End-to-end Prisma + Server Actions + TanStack DB + electric-ts test
npm run build       # Production Next.js build check
```
