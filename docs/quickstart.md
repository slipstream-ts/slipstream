# Quickstart

This takes you from nothing to a browser or Node client that stays in sync with a Postgres table. It should take about ten minutes.

## 1. Prerequisites

**Node.js 24 or newer.** `electric-ts` runs its TypeScript source directly and uses the built-in `node:sqlite` module. Both are stable in Node 24, which is the version it is developed and tested on. Older versions are not supported. With nvm, `nvm use` in the repository picks the right version from `.nvmrc`.

**A Postgres database with logical replication enabled.** Any Postgres 16 or 17 that you can connect to directly (not through a connection pooler) will do.

If you do not have one handy, this starts a throwaway Postgres 17 in Docker:

```bash
docker run -d --name electric-pg \
  -e POSTGRES_PASSWORD=password -e POSTGRES_DB=mydb \
  -p 127.0.0.1:5432:5432 \
  postgres:17 -c wal_level=logical
```

For an existing database, check the setting:

```sql
SHOW wal_level;   -- must print: logical
```

If it prints `replica`, set `wal_level = logical` in `postgresql.conf` (or `ALTER SYSTEM SET wal_level = logical;`) and restart Postgres. On managed Postgres this is a provider setting, for example `rds.logical_replication = 1` on Amazon RDS or the logical replication toggle on Neon.

The database user in `DATABASE_URL` needs the `REPLICATION` attribute and must own the tables you want to sync (or be a superuser). [Deploying](deploying.md#postgres-role) has a least-privilege setup. For local development the default `postgres` superuser is fine.

Create a table to sync:

```sql
CREATE TABLE todos (
  id    serial PRIMARY KEY,
  title text NOT NULL,
  done  boolean NOT NULL DEFAULT false
);

INSERT INTO todos (title) VALUES ('Read the README'), ('Sync a shape');
```

## 2. Start electric-ts

```bash
git clone https://github.com/WattsBros/electric-ts.git
cd electric-ts

DATABASE_URL="postgres://postgres:password@localhost:5432/mydb" \
ELECTRIC_INSECURE=true \
npm start
```

There is nothing to install or build. After a warning that authentication is off, you should see a line like this:

```json
{"level":"info","msg":"electric-ts sync service listening","url":"http://0.0.0.0:3000","protocols":["h2c","http/1.1"],"sqlitePath":"data/shapes.sqlite","slotName":"electric_ts_slot_default","publicationName":"electric_ts_publication_default","dashboard":"disabled"}
```

`ELECTRIC_INSECURE=true` lets anyone who can reach the port read any table. Use it only on your own machine. Instead of passing variables on the command line you can put them in a `.env` file in the repository root, which is loaded on start.

On first start `electric-ts` creates two things in your database: a replication slot (`electric_ts_slot_default`) and an empty publication (`electric_ts_publication_default`). When a client first asks for a table, `electric-ts` adds that table to the publication and sets it to `REPLICA IDENTITY FULL`. If you stop using `electric-ts`, [drop the slot](deploy-tuning.md#removing-a-deployment) so it does not hold on to WAL.

## 3. Fetch a shape

A shape is a table plus an optional filter. Ask for the whole `todos` table from the beginning (`offset=-1`):

```bash
curl -i "http://localhost:3000/v1/shape?table=todos&offset=-1"
```

```http
HTTP/1.1 200 OK
electric-handle: 1796705708816-a5ea2bf5-ab5
electric-offset: 0_1
electric-schema: {"id":{"type":"int4","pk_index":0,"not_null":true},"title":{"type":"text","not_null":true},"done":{"type":"bool","not_null":true}}

[{"key":"\"public\".\"todos\"/\"1\"","value":{"id":"1","title":"Read the README","done":"false"},"headers":{"operation":"insert","relation":["public","todos"]},"offset":"0_0"},
 {"key":"\"public\".\"todos\"/\"2\"","value":{"id":"2","title":"Sync a shape","done":"false"},"headers":{"operation":"insert","relation":["public","todos"]},"offset":"0_1"},
 {"headers":{"control":"snapshot-end","xmin":"738","xmax":"738","xip_list":[]},"offset":"0_1"}]
```

The response is the shape log so far. The `electric-handle` and `electric-offset` headers say where you are in it. To wait for the next change, send them back with `live=true`:

```bash
curl "http://localhost:3000/v1/shape?table=todos&handle=<electric-handle>&offset=<electric-offset>&live=true"
```

That request hangs for up to 20 seconds. In another terminal run `UPDATE todos SET done = true WHERE id = 1;` and it returns at once with the change.

Add a filter with `where`:

```bash
curl -G "http://localhost:3000/v1/shape" \
  --data-urlencode "table=todos" \
  --data-urlencode "offset=-1" \
  --data-urlencode "where=done = false"
```

You will not write this loop by hand. The client libraries do it for you.

## 4. Connect a client

### `@electric-sql/client`

```bash
npm install @electric-sql/client
```

```ts
import { ShapeStream, Shape } from "@electric-sql/client";

const stream = new ShapeStream({
  url: "http://localhost:3000/v1/shape",
  params: {
    table: "todos",
    where: "done = $1",
    params: { 1: "false" },
  },
});

const shape = new Shape(stream);

// Resolves once the initial snapshot has loaded.
console.log(await shape.rows);

// Called every time the rows change.
shape.subscribe(({ rows }) => console.log("todos:", rows));
```

When a row stops matching the filter (someone sets `done = true`), it is removed from the shape, and when it matches again it comes back.

In React, [`@electric-sql/react`](https://www.npmjs.com/package/@electric-sql/react) wraps the same thing in a `useShape` hook.

### TanStack DB

```bash
npm install @tanstack/react-db @tanstack/electric-db-collection
```

```ts
import { createCollection } from "@tanstack/react-db";
import { electricCollectionOptions } from "@tanstack/electric-db-collection";

export const todos = createCollection(
  electricCollectionOptions({
    id: "todos",
    shapeOptions: {
      url: "http://localhost:3000/v1/shape",
      params: { table: "todos" },
    },
    getKey: (row) => row.id,
  })
);
```

```tsx
import { useLiveQuery, eq } from "@tanstack/react-db";

function OpenTodos() {
  const { data } = useLiveQuery((q) =>
    q.from({ todo: todos }).where(({ todo }) => eq(todo.done, false))
  );
  return <ul>{data.map((t) => <li key={t.id}>{t.title}</li>)}</ul>;
}
```

`syncMode: "on-demand"` works too. It uses the subset snapshot part of the protocol, which `electric-ts` implements.

## 5. Writes

`electric-ts` only syncs data out of Postgres. To change data, call your own backend, write to Postgres there, and let the change flow back to every client through the shape.

For optimistic updates you want to know when your own write has arrived in the stream. Return the Postgres transaction id from your API and wait for it on the client:

```ts
// Server: get the txid inside the same transaction as the write.
const [{ txid }] = await sql.begin(async (tx) => {
  await tx`INSERT INTO todos (title) VALUES (${title})`;
  return tx`SELECT pg_current_xact_id()::xid::text AS txid`;
});
return { txid: Number(txid) };
```

```ts
// Client: TanStack DB collection option.
onInsert: async ({ transaction, collection }) => {
  const { txid } = await api.createTodo(transaction.mutations[0].modified);
  await collection.utils.awaitTxId(txid);
},
```

The upstream guide on [writes](https://electric.ax/docs/sync/guides/writes) describes this and other patterns. They apply unchanged.

## 6. Next steps

- Turn on authentication before anything leaves your machine: [Auth and row scoping](auth.md).
- Put it on a server: [Deploying](deploying.md).
- Opening more than six shapes in a browser over plain `http://`? Read [Local HTTPS and HTTP/2](local-https.md).
- Check what is not supported: [Limitations](limitations.md).
