# Live todos: an electric-ts demo

A todo list that stays in sync across every open window, backed by nothing but your own Postgres.

![Two browser clients and a psql pane staying in sync](docs/demo.gif)

- **Reads** stream from Postgres through `electric-ts` into the official [`@electric-sql/client`](https://www.npmjs.com/package/@electric-sql/client).
- **Writes** are plain SQL behind a four-route REST API. There is no write path to learn.
- **Anything that writes to the table shows up**, not only this app: the split view has a pane that runs SQL straight against Postgres, and you can do the same from `psql`.
- No build step and no framework. The browser loads ES modules directly, and the server is one TypeScript file that Node runs as is.

## Run it

You need Node.js 24+ and a Postgres with `wal_level = logical`. From the repo root:

```bash
npm run demo
```

Then open <http://localhost:4000>, and <http://localhost:4000/split> for two clients and a psql pane side by side.

<img src="docs/todos.png" alt="The todo list in a single window" width="620" />

That one command installs the demo's two dependencies, creates an `electric_demo` database with a `todos` table, starts `electric-ts` from this checkout, and serves the app. It connects to `postgres://postgres:password@127.0.0.1:5432/electric_demo` unless you set `DATABASE_URL`.

No Postgres handy? This starts a throwaway one with the right setting:

```bash
docker run --rm -p 5432:5432 -e POSTGRES_PASSWORD=password postgres:17 -c wal_level=logical
```

### Things to try

1. Open the app in two windows and add, tick, rename (double-click) and delete todos. To try it from your phone, start with `DEMO_HOST=0.0.0.0 npm run demo` and open your machine's LAN address.
2. In the split view, press the statements in the psql pane. Rows written behind the app's back land in both clients.
3. Do it for real: `psql "$DATABASE_URL" -c "UPDATE todos SET completed = true"`.
4. Watch the "Last write synced in N ms" line. It times the whole loop: click, API, Postgres commit, WAL, electric-ts, and back to the tab that made the change.
5. Stop the demo with Ctrl+C and start it again while a tab is open. The tab shows `reconnecting`, then picks up a fresh copy on its own.

## How it works

```
            GET /api/shape  (long-poll)                 logical replication
 browser ─────────────────────────────▶ demo server ──▶ electric-ts ◀──────────── Postgres
    │                                   (server.ts)                                  ▲
    └── POST / PATCH / DELETE /api/todos ──────────────── plain SQL ────────────────┘
```

| File | What it is |
| :--- | :--- |
| [`server.ts`](server.ts) | "Your backend": the write API, the shape proxy, and static files. It also starts `electric-ts` as a child process so one command is enough. |
| [`public/app.js`](public/app.js) | The client. A `ShapeStream` keeps a `Map` of rows current; writes are optimistic and confirmed by transaction id. |
| [`public/split.js`](public/split.js) | The split view: two clients in iframes plus the psql pane. |
| [`check.ts`](check.ts) | Headless end-to-end check (`npm run demo:check`). |

**The shape proxy.** The browser never talks to `electric-ts` directly. It asks the demo server for `/api/shape`, and the server forwards the request with the table fixed to `todos` and the sync service's secret attached. This is where a real app decides what each user may see, by adding a `where` clause from the session. It is about 40 lines (`proxyShape` in `server.ts`).

**Writes and the txid handshake.** Each write runs in a transaction and returns `pg_current_xact_id()`. The client shows the change at once, then keeps that optimistic version until a sync message carrying the same transaction id arrives, so the list never flickers back to the old state between "the API said OK" and "the row came through the stream".

**Consistent renders.** A new client first receives a snapshot and then replays what has happened since. The demo only redraws at `up-to-date` messages, so it never shows a half-applied history.

## Using TanStack DB instead

The two endpoints are exactly what [TanStack DB](https://tanstack.com/db)'s Electric collection expects: a shape URL, and writes that return a txid. Checked against this demo with `@tanstack/db` and `@tanstack/electric-db-collection` 1.0.0-rc.1.7:

```ts
import { createCollection } from "@tanstack/db";
import { electricCollectionOptions } from "@tanstack/electric-db-collection";

const todos = createCollection(
  electricCollectionOptions({
    id: "todos",
    shapeOptions: { url: `${location.origin}/api/shape` },
    getKey: (todo) => todo.id,
    onInsert: async ({ transaction, collection }) => {
      const { id, title, created_by } = transaction.mutations[0].modified;
      const { txid } = await post("/api/todos", { id, title, created_by });
      await collection.utils.awaitTxId(txid);
    },
    onUpdate: async ({ transaction, collection }) => {
      const { key, changes } = transaction.mutations[0];
      const { txid } = await patch(`/api/todos/${key}`, changes);
      await collection.utils.awaitTxId(txid);
    },
    onDelete: async ({ transaction, collection }) => {
      const { txid } = await del(`/api/todos/${transaction.mutations[0].key}`);
      await collection.utils.awaitTxId(txid);
    },
  })
);

todos.insert({ id: crypto.randomUUID(), title: "From TanStack DB", completed: false, created_by: "me" });
```

(`post`, `patch` and `del` are small `fetch` wrappers that return the JSON body.)

## Configuration

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | `postgres://postgres:password@127.0.0.1:5432/electric_demo` | Postgres to use. The database is created if it does not exist. The user needs to be able to create tables and use replication. |
| `PORT` | `4000` | Port for the app |
| `DEMO_HOST` | `127.0.0.1` | Interface the app listens on. The demo API has no login, so it is local-only unless you set `0.0.0.0`. |
| `ELECTRIC_PORT` | `4001` | Port for the `electric-ts` child process (bound to 127.0.0.1) |
| `ELECTRIC_URL` | unset | Use a sync service you already run instead of starting one. Set `ELECTRIC_SECRET` too if it needs one. |
| `DEMO_VERBOSE` | unset | `1` prints the sync service's log lines |

## What it leaves behind

The demo is built to be thrown away. Sync state lives in a temp directory that is removed on exit, and the replication slot (`electric_ts_demo_slot`) and publication are dropped when you stop it, so a stopped demo never makes Postgres hold on to WAL. If the process is killed hard, the next `npm run demo` cleans up the leftover slot.

What stays is the `electric_demo` database and its `todos` table (which `electric-ts` switches to `REPLICA IDENTITY FULL`). Remove it with `DROP DATABASE electric_demo;`.

## Checking it

```bash
npm run demo:check
```

Starts the demo on spare ports, connects two clients, and asserts that API inserts, updates and deletes, and SQL run directly against Postgres all reach both. It also checks that the shape proxy ignores a client-supplied table.
