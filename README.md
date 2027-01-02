<picture>
  <source media="(prefers-color-scheme: dark)" srcset=".github/logo-dark.svg">
  <img src=".github/logo-light.svg" width="80" height="80" alt="Slipstream logo">
</picture>

# Slipstream

Real-time Postgres sync for TypeScript. Write a SQL query and your app stays up to date as the data changes.

**[Documentation](https://slipstream-ts.com/docs)** · [Quickstart](https://slipstream-ts.com/docs/quickstart) · [npm](https://www.npmjs.com/package/slipstream-ts)

Built by [Alec Watts](https://github.com/alec-watts).

> Slipstream is in early development. Until 1.0, a minor release such as 0.2.0 can include breaking changes.

- **Live SQL.** Joins, aggregates, ordering and limits, updated as rows change.
- **One small server.** Runs on Node.js or Bun next to your existing Postgres. State is kept in SQLite, so clients pick up where they left off after a deploy.
- **Auth built in.** Decide which rows and columns each user can sync in one TypeScript file.
- **Works with Electric clients.** Passes all 699 tests of `@electric-sql/client` v1.5.28.

## Quick start

You need Node.js 24+ and Postgres with [`wal_level = logical`](https://slipstream-ts.com/docs/postgres-setup).

Start the server:

```bash
DATABASE_URL="postgres://postgres:password@localhost:5432/mydb" \
HOST=127.0.0.1 SLIPSTREAM_INSECURE=true \
npx slipstream-ts
```

This turns off auth, so use it only on your own machine. Then, in your app:

```bash
npm install slipstream-ts
```

```tsx
import { useLiveQuery } from "slipstream-ts/react";

export function Todos() {
  const { rows } = useLiveQuery<{ id: number; title: string }>({
    url: "http://localhost:3000/v1/query",
    sql: "SELECT id, title FROM todos WHERE done = false ORDER BY id",
  });

  return <ul>{rows.map((todo) => <li key={todo.id}>{todo.title}</li>)}</ul>;
}
```

If your app runs on a different port or domain, [allow its origin](https://slipstream-ts.com/docs/configuration#cors) first.

## Learn more

- [Deploy](https://slipstream-ts.com/docs/deployment) to Railway, Fly.io, Render or your own server
- [Set up auth](https://slipstream-ts.com/docs/integrated-auth) and choose what each user can see
- [Sync queries](https://slipstream-ts.com/docs/query-sync) with TanStack DB and optimistic updates
- [Configure](https://slipstream-ts.com/docs/configuration) origins, the dashboard, limits and webhooks
- [Look up](https://slipstream-ts.com/docs/env-and-cli) CLI flags and environment variables

## Contributing

See [CONTRIBUTING.md](https://github.com/slipstream-ts/slipstream/blob/main/CONTRIBUTING.md) for running the server and tests from source.

## License

[Apache 2.0](https://github.com/slipstream-ts/slipstream/blob/main/LICENSE)
