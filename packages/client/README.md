# `@wattsbros/electric-client`

Zero-dependency universal browser, edge, and React 18/19 client SDK for real-time Postgres `/v1/shape` and `/v1/query` (Live SQL) streaming.

- **0 runtime dependencies** — pure Web `fetch`, `ReadableStream`, `TextDecoder`, and `AbortController`
- **Universal runtime support** — Next.js, Vite, Remix, Astro, React Native / Expo, Cloudflare Workers, Deno, Bun, and Node.js
- **Built-in React 18/19 hooks** (`@wattsbros/electric-client/react`) — ref-counted shared stream deduplication, atomic `up-to-date` SSE transaction batching, selector memoization, and bounded-lease preloading

## Install

```bash
npm install @wattsbros/electric-client
```

## React (`useLiveQuery` & `useShape`)

```tsx
import { useLiveQuery, useShape } from "@wattsbros/electric-client/react";

export function TeamTotals({ orgId }: { orgId: string }) {
  const { rows, isLoading, error } = useLiveQuery<{ id: string; total: number }>({
    url: "/api/electric/v1/query",
    sql: `
      SELECT u.id, COALESCE(SUM(o.amount), 0) AS total
      FROM users u
      LEFT JOIN orders o ON o.user_id = u.id
      WHERE u.org_id = $1
      GROUP BY u.id
    `,
    params: [orgId],
    liveSse: true,
  });

  if (isLoading) return <p>Loading…</p>;
  if (error) return <p>Sync error: {error.message}</p>;

  return (
    <ul>
      {rows.map((row) => (
        <li key={row.id}>
          {row.id}: {row.total}
        </li>
      ))}
    </ul>
  );
}
```

## Vanilla TypeScript / Framework-Agnostic (`ShapeStream`, `Shape`, `LiveQueryStream`, `LiveQuery`)

```ts
import {
  LiveQuery,
  LiveQueryStream,
  Shape,
  ShapeStream,
} from "@wattsbros/electric-client";

const stream = new ShapeStream({
  url: "http://localhost:3000/v1/shape",
  params: { table: "todos" },
  liveSse: true,
});

const shape = new Shape<{ id: string; title: string }>(stream);
shape.subscribe(({ rows }) => {
  console.log("Synced todos:", rows);
});
```

## License

Apache-2.0
