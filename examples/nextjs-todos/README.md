# Next.js + shadcn/ui + TanStack DB + Prisma Todos (Slipstream)

A minimal, single-page **Next.js 15 + shadcn/ui** Todos app powered by:
- **Prisma 7** (`prisma/schema.prisma` + `@prisma/adapter-pg`) as the single source of truth for schema, types (`Todo`, `TodoPriority`, `TodoTag`), seeding, and mutations
- **Next.js Server Actions** (`src/app/actions/todos.ts`) running Prisma `$transaction` mutations with session auth, length caps, and rate limits, returning `{ txid }` (`pg_current_xact_id()`)
- **TanStack DB** (`@tanstack/react-db` + `@tanstack/electric-db-collection`) sharing Prisma's generated `Todo` type directly (`electricCollectionOptions<Todo>`) with optimistic mutations reconciled via `collection.utils.awaitTxId(txid)`
- **Slipstream** streaming a live, row-scoped SQL result directly to the browser over SSE (`/v1/query`)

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
2. **Prisma Schema**: Ensures `public.todos` exists (including `list_id` and its index) and seeds starter tasks per private visitor list.
3. **Sync Server**: Starts Slipstream locally (`http://127.0.0.1:3001/v1/query`).
4. **Web UI**: Launches Next.js.

## Private Lists, Invite Links & Auth

Each visitor automatically gets a **private list** backed by an HMAC-SHA256 signed capability token stored in an `HttpOnly` cookie (`slipstream_todos_list`):

- **Row-level isolation**: [slipstream.config.ts](slipstream.config.ts) verifies the `Authorization: Bearer <token>` header in-process and enforces `WHERE list_id = user.listId` on every `/v1/query` and `/v1/shape` request (unauthenticated or forged tokens receive `401`).
- **Shareable invite links**: Click **Share** in the header to copy `/api/list?invite=<token>` and open it in another browser or device to watch real-time collaborative sync.
- **Scoped mutations & safety limits**: Server Actions verify the token and enforce `list_id` ownership on every insert, update, delete, and **Reset** (so Reset only clears your list), cap titles at `200` characters (`100` todos per list), and apply per-list/per-IP sliding-window rate limits.
- **Production config**: Both the Next.js app and the Slipstream server derive the signing key from `DEMO_LIST_SECRET` (optional; falls back to an HMAC derived from `DATABASE_URL`). Set `cors.origins` to your frontend origin and `SLIPSTREAM_URL` in Next.js to the public Slipstream origin.

## Verification

```bash
npm run db:generate # Generate Prisma Client & browser types
npm run typecheck   # tsc --noEmit
npm test            # End-to-end auth, isolation, rate-limit, Prisma & TanStack DB tests
npm run build       # Production Next.js build check
```
