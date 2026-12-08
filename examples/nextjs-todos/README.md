# Next.js + shadcn/ui Real-Time Todos (`electric-ts`)

Minimal, single-page Next.js + shadcn/ui real-time Todos app backed by `electric-ts` and `@electric-sql/client`.

## Quick Start

```bash
cd examples/nextjs-todos
npm install
npm run dev
```

`npm run dev` automatically:
1. Connects to `DATABASE_URL` if set (or local Postgres on `127.0.0.1:5432`), or spins up a zero-setup local Postgres v3 wire + `pgoutput` database backed by `node:sqlite` if Postgres isn't running locally.
2. Creates and seeds the `todos` table with sample tasks.
3. Starts the local `electric-ts` sync engine on `http://127.0.0.1:3001`.
4. Launches the Next.js app on `http://localhost:3000`.
