import type { DocGroup } from "./types";

export const CLIENTS_GROUP: DocGroup = {
  id: "fetching-data",
  code: "03",
  title: "Client Data Fetching",
  pages: [
    {
      slug: "query-sync",
      groupId: "fetching-data",
      title: "Query Sync",
      shortTitle: "Query Sync",
      badge: { text: "Recommended", variant: "recommended" },
      description:
        "Stream arbitrary live SQL (JOINs, GROUP BY, ORDER BY, LIMIT) into TanStack DB collections with optimistic mutations.",
      blocks: [
        {
          type: "paragraph",
          text: "Point **TanStack DB** (`@tanstack/react-db` + `@tanstack/electric-db-collection`) at `/v1/query` to stream arbitrary live SQL (`JOIN`, `GROUP BY`, `ORDER BY`, `LIMIT`) directly into reactive client collections. Slipstream maintains your query incrementally on the server and pushes minimal diffs over HTTP/2.",
        },
        {
          type: "heading",
          id: "install",
          level: 2,
          text: "1. Install TanStack DB",
        },
        {
          type: "code",
          language: "bash",
          filename: "terminal",
          code: `npm install @tanstack/react-db @tanstack/electric-db-collection`,
        },
        {
          type: "heading",
          id: "define-collection",
          level: 2,
          text: "2. Create a collection & render in React",
        },
        {
          type: "paragraph",
          text: "Point `shapeOptions.url` at `/v1/query` and pass your SQL query in `params.sql`. Any table you reference automatically enforces its row-level policy and allowed columns from [electric.auth.ts](/docs/integrated-auth#table-policies):",
        },
        {
          type: "code",
          language: "ts",
          filename: "todos.tsx",
          code: `import { createCollection, useLiveQuery } from "@tanstack/react-db";
import { electricCollectionOptions } from "@tanstack/electric-db-collection";

type Todo = { id: string; title: string; done: boolean };

export const todosCollection = createCollection(
  electricCollectionOptions<Todo>({
    id: "todos",
    getKey: (todo) => todo.id,
    shapeOptions: {
      url: "https://sync.myapp.com/v1/query",
      params: {
        sql: "SELECT id, title, done FROM todos WHERE done = false",
      },
      headers: {
        Authorization: async () => \`Bearer \${await getAccessToken()}\`,
      },
    },
  })
);

export function Todos() {
  const { data } = useLiveQuery((q) => q.from({ todo: todosCollection }));

  return (
    <ul>
      {data.map((todo) => (
        <li key={todo.id}>
          {todo.done ? "[x]" : "[ ]"} {todo.title}
        </li>
      ))}
    </ul>
  );
}`,
        },
        {
          type: "heading",
          id: "optimistic-mutations",
          level: 2,
          text: "3. Optimistic inserts, updates & deletes",
        },
        {
          type: "paragraph",
          text: "Add `onInsert`, `onUpdate`, and `onDelete` handlers to the collection so mutations apply instantly in the UI and reconcile automatically once Postgres commits:",
        },
        {
          type: "code",
          language: "ts",
          filename: "todos.tsx",
          addedLines: [15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26],
          code: `export const todosCollection = createCollection(
  electricCollectionOptions<Todo>({
    id: "todos",
    getKey: (todo) => todo.id,
    shapeOptions: {
      url: "https://sync.myapp.com/v1/query",
      params: {
        sql: "SELECT id, title, done FROM todos WHERE done = false",
      },
      headers: {
        Authorization: async () => \`Bearer \${await getAccessToken()}\`,
      },
    },
    onInsert: async ({ transaction, collection }) => {
      const { txid, collectionChanged } = await post("/api/todos", transaction.mutations);
      if (collectionChanged !== false) await collection.utils.awaitTxId(txid);
    },
    onUpdate: async ({ transaction, collection }) => {
      const { txid, collectionChanged } = await patch("/api/todos", transaction.mutations);
      if (collectionChanged !== false) await collection.utils.awaitTxId(txid);
    },
    onDelete: async ({ transaction, collection }) => {
      const { txid, collectionChanged } = await del("/api/todos", transaction.mutations);
      if (collectionChanged !== false) await collection.utils.awaitTxId(txid);
    },
  })
);

export function Todos() {
  const { data } = useLiveQuery((q) => q.from({ todo: todosCollection }));

  const updateTodo = (id: string) => {
    todosCollection.update(id, (draft) => {
      draft.done = !draft.done;
    });
  };

  return (
    <ul>
      {data.map((todo) => (
        <li key={todo.id}>
          <button onClick={() => updateTodo(todo.id)}>
            {todo.done ? "[x]" : "[ ]"} {todo.title}
          </button>
        </li>
      ))}
    </ul>
  );
}`,
        },
        {
          type: "paragraph",
          text: "Return the transaction ID after commit. Set `collectionChanged: false` only when the entire transaction leaves this collection unchanged. An insert outside the filter or a normalized edit that changes nothing produces no event. A row leaving the filter produces a delete, so wait for that event. A timeout alone is no reason to repeat a write.",
        },
        {
          type: "code",
          language: "ts",
          filename: "app/api/todos/route.ts",
          code: `export async function POST(req: Request) {
  const mutations = await req.json();

  // Write all inserted rows and capture the Postgres txid in the same transaction
  const receipt = await db.transaction(async (tx) => {
    const inserted = await tx.insert(todos)
      .values(mutations.map((m) => m.modified))
      .returning({ done: todos.done });

    // Query the transaction ID from Postgres
    const [{ txid }] = await tx.execute(
      sql\`SELECT pg_current_xact_id()::xid::text AS txid\`
    );
    // This collection contains only rows where done = false.
    return { txid: Number(txid), collectionChanged: inserted.some(row => row.done === false) };
  });

  return Response.json(receipt);
}

// For edits, compare the visible result before and after the write inside the transaction.`,
        },
        {
          type: "heading",
          id: "parameterized-and-named-queries",
          level: 2,
          text: "Parameterized & named queries",
        },
        {
          type: "paragraph",
          text: "Pass positional `$1..$N` parameters via `params[\"1\"]`, `params[\"2\"]`, etc., or define named queries in `electric.auth.ts` so the browser only sends `params: { name: \"project-summary\", \"1\": projectId }` without raw SQL on the client (see [Escape Hatches](/docs/integrated-auth#escape-hatches)).",
        },
        {
          type: "heading",
          id: "supported-sql",
          level: 2,
          text: "Supported live SQL features",
        },
        {
          type: "list",
          items: [
            "**`SELECT` projections & expressions**: column aliases, `COALESCE`, `CASE`, arithmetic, string/boolean expressions.",
            "**`JOIN`s**: `INNER JOIN` and `LEFT JOIN` with incremental equijoin maintenance.",
            "**`GROUP BY` & aggregates**: O(1) algebraic `COUNT`, `SUM`, `AVG` and O(log U) B-tree `MIN` / `MAX`.",
            "**`WHERE`, `EXISTS`, `IN`**: pushed down to base-table scans with automatic RLS injection from `electric.auth.ts`.",
            "**`ORDER BY` & `LIMIT`**: maintained incrementally as rows enter or leave the top-N window.",
          ],
        },
        {
          type: "callout",
          variant: "note",
          title: "Need a lightweight hook without TanStack DB?",
          text: "Use `useLiveQuery` from `slipstream-ts/react` for a read-only query. The built-in React hooks and `slipstream-ts` streams fetch a JSON snapshot, then use Server-Sent Events (SSE) by default for both queries and shapes. Set `liveSse: false` for long polling. TanStack DB uses its own Electric client and transport defaults.",
        },
      ],
    },
    {
      slug: "shape-sync",
      groupId: "fetching-data",
      title: "Shape Sync (ElectricSQL v1)",
      shortTitle: "Shape Sync",
      badge: { text: "Legacy", variant: "muted" },
      description:
        "Single-table ElectricSQL v1 shape syncing into TanStack DB for drop-in Electric compatibility.",
      blocks: [
        {
          type: "callout",
          variant: "warning",
          title: "Prefer Query Sync for new apps",
          text: "For most applications, use [Query Sync](/docs/query-sync) (`/v1/query`) instead — it lets you join, aggregate, sort, and limit directly in SQL. Use **Shape Sync (`/v1/shape`)** when migrating an existing ElectricSQL v1 app or when you specifically want raw single-table syncing with zero server-side IVM join/aggregate state.",
        },
        {
          type: "heading",
          id: "tanstack-db-shape",
          level: 2,
          text: "1. Create a collection & render in React",
        },
        {
          type: "paragraph",
          text: "Point `shapeOptions.url` at `/v1/shape` with a single `table` (and optional `where` / `columns`):",
        },
        {
          type: "code",
          language: "ts",
          filename: "todos.tsx",
          code: `import { createCollection, useLiveQuery } from "@tanstack/react-db";
import { electricCollectionOptions } from "@tanstack/electric-db-collection";

type Todo = { id: string; title: string; done: boolean };

export const todosCollection = createCollection(
  electricCollectionOptions<Todo>({
    id: "todos",
    getKey: (todo) => todo.id,
    shapeOptions: {
      url: "https://sync.myapp.com/v1/shape",
      params: {
        table: "todos",
        where: "done = false",
        columns: ["id", "title", "done"],
      },
      headers: {
        Authorization: async () => \`Bearer \${await getAccessToken()}\`,
      },
    },
  })
);

export function Todos() {
  const { data } = useLiveQuery((q) => q.from({ todo: todosCollection }));

  return (
    <ul>
      {data.map((todo) => (
        <li key={todo.id}>
          {todo.done ? "[x]" : "[ ]"} {todo.title}
        </li>
      ))}
    </ul>
  );
}`,
        },
        {
          type: "heading",
          id: "shape-optimistic-mutations",
          level: 2,
          text: "2. Optimistic inserts, updates & deletes",
        },
        {
          type: "paragraph",
          text: "Add `onInsert`, `onUpdate`, and `onDelete` handlers to the collection so mutations apply instantly in the UI and reconcile automatically once Postgres commits:",
        },
        {
          type: "code",
          language: "ts",
          filename: "todos.tsx",
          addedLines: [17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28],
          code: `export const todosCollection = createCollection(
  electricCollectionOptions<Todo>({
    id: "todos",
    getKey: (todo) => todo.id,
    shapeOptions: {
      url: "https://sync.myapp.com/v1/shape",
      params: {
        table: "todos",
        where: "done = false",
        columns: ["id", "title", "done"],
      },
      headers: {
        Authorization: async () => \`Bearer \${await getAccessToken()}\`,
      },
    },
    onInsert: async ({ transaction, collection }) => {
      const { txid, collectionChanged } = await post("/api/todos", transaction.mutations);
      if (collectionChanged !== false) await collection.utils.awaitTxId(txid);
    },
    onUpdate: async ({ transaction, collection }) => {
      const { txid, collectionChanged } = await patch("/api/todos", transaction.mutations);
      if (collectionChanged !== false) await collection.utils.awaitTxId(txid);
    },
    onDelete: async ({ transaction, collection }) => {
      const { txid, collectionChanged } = await del("/api/todos", transaction.mutations);
      if (collectionChanged !== false) await collection.utils.awaitTxId(txid);
    },
  })
);

export function Todos() {
  const { data } = useLiveQuery((q) => q.from({ todo: todosCollection }));

  const updateTodo = (id: string) => {
    todosCollection.update(id, (draft) => {
      draft.done = !draft.done;
    });
  };

  return (
    <ul>
      {data.map((todo) => (
        <li key={todo.id}>
          <button onClick={() => updateTodo(todo.id)}>
            {todo.done ? "[x]" : "[ ]"} {todo.title}
          </button>
        </li>
      ))}
    </ul>
  );
}`,
        },
        {
          type: "paragraph",
          text: "Return the transaction ID after commit. Set `collectionChanged: false` only when the entire transaction leaves this collection unchanged. An insert outside the filter or a normalized edit that changes nothing produces no event. A row leaving the filter produces a delete, so wait for that event. A timeout alone is no reason to repeat a write.",
        },
        {
          type: "code",
          language: "ts",
          filename: "app/api/todos/route.ts",
          code: `export async function POST(req: Request) {
  const mutations = await req.json();

  // Write all inserted rows and capture the Postgres txid in the same transaction
  const receipt = await db.transaction(async (tx) => {
    const inserted = await tx.insert(todos)
      .values(mutations.map((m) => m.modified))
      .returning({ done: todos.done });

    // Query the transaction ID from Postgres
    const [{ txid }] = await tx.execute(
      sql\`SELECT pg_current_xact_id()::xid::text AS txid\`
    );
    // This collection contains only rows where done = false.
    return { txid: Number(txid), collectionChanged: inserted.some(row => row.done === false) };
  });

  return Response.json(receipt);
}

// For edits, compare the visible result before and after the write inside the transaction.`,
        },
        {
          type: "heading",
          id: "client-side-joins",
          level: 2,
          text: "Client-side joins in TanStack DB",
        },
        {
          type: "paragraph",
          text: "Because `/v1/shape` syncs one table per collection, you sync each table into its own collection and join them in the browser with `useLiveQuery`:",
        },
        {
          type: "code",
          language: "ts",
          filename: "TodosView.tsx",
          code: `import { eq, useLiveQuery } from "@tanstack/react-db";
import { todosCollection } from "./collections/todos";
import { projectsCollection } from "./collections/projects";

export function TodosView() {
  const { data } = useLiveQuery((q) =>
    q
      .from({ todo: todosCollection })
      .join({ project: projectsCollection }, ({ todo, project }) =>
        eq(todo.project_id, project.id)
      )
  );

  return (
    <ul>
      {data.map(({ todo, project }) => (
        <li key={todo.id}>
          {todo.title} — {project?.name}
        </li>
      ))}
    </ul>
  );
}`,
        },
        {
          type: "heading",
          id: "electric-sql-compat",
          level: 2,
          text: "Drop-in ElectricSQL v1 compatibility",
        },
        {
          type: "paragraph",
          text: "Slipstream passes 100% (699/699) of the upstream `@electric-sql/client` v1 test suite. Existing apps using `@electric-sql/client` (`ShapeStream`, `Shape`) or `@electric-sql/react` (`useShape`) only need to swap the `url` to point at Slipstream.",
        },
      ],
    },
  ],
};
