# Next.js + shadcn/ui + TanStack DB + Prisma Todos (Slipstream)

A minimal, single-page **Next.js 15 + shadcn/ui** Todos app powered by:
- **Prisma 7** (`prisma/schema.prisma` + `@prisma/adapter-pg`) as the single source of truth for schema, types (`Todo`, `TodoPriority`, `TodoTag`), seeding, and mutations
- **Next.js Server Actions** (`src/app/actions/todos.ts`) running Prisma `$transaction` mutations and returning `{ txid }` (`pg_current_xact_id()`)
- **TanStack DB** (`@tanstack/react-db` + `@tanstack/electric-db-collection`) sharing Prisma's generated `Todo` type directly (`electricCollectionOptions<Todo>`) with optimistic mutations reconciled via `collection.utils.awaitTxId(txid)`
- **Slipstream** streaming a live SQL result directly to the browser over SSE (`/v1/query`)

## Quick Start

Requires **Node.js 24+**.

```bash
cd examples/nextjs-todos
npm install
npm run dev
```

Open **[http://localhost:3000](http://localhost:3000)** (if port `3000` is occupied, `npm run dev` automatically selects the next available port and prints it).

### What `npm run dev` does automatically
1. **Database**: Connects to `DATABASE_URL` if set (or local PostgreSQL on `127.0.0.1:5432` with `wal_level = logical`). If no local Postgres server is running, it starts a zero-setup local Postgres v3 wire server backed by `node:sqlite` (`./data/todos-pg.sqlite`) so Prisma and Slipstream work immediately without Docker.
2. **Prisma Seed**: Ensures `public.todos` exists and seeds 5 sample tasks via Prisma (`npm run seed -- --reset` resets the seed anytime, or click **Reset** in the header).
3. **Sync Server**: Starts Slipstream locally (`http://127.0.0.1:3001/v1/query`).
4. **Web UI**: Launches Next.js.

## How sync works

The browser sends this query from [the collection](src/lib/collections.ts) directly to Slipstream.

```sql
SELECT id, title, completed, priority, tag, created_at FROM todos
```

[slipstream.config.ts](slipstream.config.ts) makes these six columns public. Visitors can run other supported read queries against them. Use only public sample data. Writes go through Next.js Server Actions, and each optimistic mutation waits for its Postgres transaction ID on the stream.

For a hosted demo, deploy the config with the Slipstream server, set `cors.origins` to your frontend origin and set `SLIPSTREAM_URL` in Next.js to the public Slipstream origin. Both services need `DATABASE_URL`. Only the sync server needs the optional `DASHBOARD_PASSWORD`. Local development automatically allows the selected localhost port.

## Verification

```bash
npm run db:generate # Generate Prisma Client & browser types
npm run typecheck   # tsc --noEmit
npm test            # End-to-end Prisma + Server Actions + TanStack DB + Slipstream test
npm run build       # Production Next.js build check
```
