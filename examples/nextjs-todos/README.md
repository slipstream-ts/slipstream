# Next.js + shadcn/ui Real-Time Todos (`electric-ts`)

A minimal, single-page **Next.js 15 + shadcn/ui** Todos app synced live via **`electric-ts`** and **`@electric-sql/client`**.

## Quick Start

Requires **Node.js 24+**.

```bash
cd examples/nextjs-todos
npm install
npm run dev
```

Open **[http://localhost:3000](http://localhost:3000)** (try opening two browser tabs side-by-side and checking off or adding tasks).

### What `npm run dev` does automatically
1. **Database**: Connects to `DATABASE_URL` if set (or local PostgreSQL on `127.0.0.1:5432` with `wal_level = logical`). If no local Postgres server is running, it automatically starts a zero-setup local Postgres v3 wire server backed by `node:sqlite` (`./data/todos-pg.sqlite`) so the app works immediately without Docker.
2. **Seed**: Creates `public.todos` and seeds 5 sample tasks if the table is empty (`npm run seed -- --reset` resets the seed anytime, or click **Reset** in the header).
3. **Sync Server**: Starts `electric-ts` locally on `http://127.0.0.1:3001` (`/v1/shape?table=todos`).
4. **Web UI**: Starts Next.js on `http://localhost:3000`.

## Running with Your Own PostgreSQL

Point `DATABASE_URL` at any PostgreSQL 16+ instance with `wal_level = logical` (local Postgres, Neon, Supabase, Railway, etc.):

```bash
DATABASE_URL="postgresql://postgres:password@127.0.0.1:5432/electric" npm run dev
```

## Verification

```bash
npm run typecheck   # tsc --noEmit
npm test            # End-to-end snapshot + live SSE INSERT/UPDATE/DELETE test
npm run build       # Production Next.js build check
```
