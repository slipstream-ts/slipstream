import type { DocGroup } from "./types";

export const DESIGN_PHILOSOPHY_GROUP: DocGroup = {
  id: "design-philosophy",
  code: "05",
  title: "Design Philosophy",
  pages: [
    {
      slug: "zero-downtime",
      groupId: "design-philosophy",
      title: "Zero-Downtime Deploys & Persistence",
      shortTitle: "Zero-Downtime Deploys",
      description:
        "How electric-ts preserves sync state across restarts, handles Postgres schema changes, and drains live connections during deploys.",
      blocks: [
        {
          type: "heading",
          id: "sqlite-persistence",
          level: 2,
          text: "Persistent SQLite shape state",
        },
        {
          type: "paragraph",
          text: "`electric-ts` persists every shape handle, definition, offset, and log chunk in `shapes.sqlite` via Node's built-in `node:sqlite`. On startup, it resolves the database path in this order:",
        },
        {
          type: "list",
          ordered: true,
          items: [
            "`SQLITE_PATH` (explicit file path, if set)",
            "`ELECTRIC_STORAGE_DIR/shapes.sqlite`",
            "`RAILWAY_VOLUME_MOUNT_PATH/shapes.sqlite`",
            "`/data/shapes.sqlite` (if `/data` is writable) or `./data/shapes.sqlite`",
          ],
        },
        {
          type: "paragraph",
          text: "When the schema is unchanged and the saved state is valid, clients reconnect with the same shape handle and resume from their last offset.",
        },
        {
          type: "heading",
          id: "schema-changes",
          level: 2,
          text: "Postgres schema changes during a deploy",
        },
        {
          type: "paragraph",
          text: "You can run migrations while `electric-ts` is serving clients. For example, if you add a `status` column with a default to `orders`, the bundled client automatically fetches a fresh snapshot for shapes and live SQL queries that depend on `orders`. Subscriptions to unrelated tables keep their handles and continue syncing.",
        },
        {
          type: "paragraph",
          text: "By default, the server checks the Postgres catalog at startup and every five seconds. This catches changes made while the server was offline or while a table had no writes, including added or removed columns, type changes, changes to primary-key membership or nullability, and renamed enum labels. Set `ELECTRIC_SCHEMA_CHECK_INTERVAL_MS` to adjust the interval. Setting it to `0` disables both checks.",
        },
        {
          type: "paragraph",
          text: "If you use a custom client, watch for a `must-refetch` message on an open SSE stream or HTTP `409` when resuming with a stale handle. Discard the affected subscription’s local state and request a fresh snapshot with `offset=-1`.",
        },
        {
          type: "callout",
          variant: "tip",
          title: "Roll out breaking changes in stages",
          text: "To rename a column, add the new column first, keep both columns in sync, and migrate readers and writers before dropping the old one. A refetch cannot repair a query that still names a removed column. If a migration rewrites values without changing the watched schema, plan an explicit refresh of affected subscriptions.",
        },
        {
          type: "heading",
          id: "graceful-shutdown",
          level: 2,
          text: "Graceful SIGTERM / SIGINT draining",
        },
        {
          type: "paragraph",
          text: "When your platform sends `SIGTERM` during a rolling deploy, `electric-ts` executes a clean drain sequence (bounded by `ELECTRIC_SHUTDOWN_TIMEOUT_MS`, default `20000` ms):",
        },
        {
          type: "list",
          ordered: true,
          items: [
            "Marks `/v1/health` as `draining` and returns `503` for new shape requests.",
            "Sends HTTP/2 `GOAWAY` frames on active `h2`/`h2c` sessions.",
            "Wakes pending long-poll requests and closes active SSE streams cleanly at each client's current offset.",
            "Waits for in-flight HTTP responses to finish (`drainTimeoutMs`, default `5000` ms).",
            "Flushes and acknowledges the last replicated Postgres WAL transaction, releases the replication slot, and checkpoints + closes `shapes.sqlite`.",
          ],
        },
        {
          type: "callout",
          variant: "tip",
          title: "Avoid lock contention during overlapping deploys",
          text: "If a new container starts slightly before the old one exits, `ELECTRIC_SQLITE_LOCK_TIMEOUT_MS` (default `60000` ms) lets the new instance wait cleanly for the old process to release `shapes.sqlite`.",
        },
        {
          type: "heading",
          id: "fault-isolation",
          level: 2,
          text: "Per-shape fault isolation",
        },
        {
          type: "paragraph",
          text: "If a single shape fails while applying a replicated transaction, `electric-ts` invalidates that shape and asks its clients to refetch. The replication loop continues processing changes for other shapes.",
        },
      ],
    },
    {
      slug: "design-philosophy",
      groupId: "design-philosophy",
      title: "Design Philosophy & Architecture",
      shortTitle: "Overview & Architecture",
      description:
        "Why electric-ts is built as a zero-dependency single-process TypeScript engine, and how its architecture works under the hood.",
      blocks: [
        {
          type: "paragraph",
          text: "`electric-ts` is a zero-runtime-dependency TypeScript implementation of the **ElectricSQL v1** HTTP Shape Sync Engine. It passes **100% (699/699)** of the unmodified upstream `@electric-sql/client` Vitest suite, so any Electric client or TanStack DB collection works out of the box.",
        },
        {
          type: "heading",
          id: "how-it-works",
          level: 2,
          text: "How it works",
        },
        {
          type: "paragraph",
          text: "Instead of deploying an Elixir service, Docker container, and separate API auth proxy, `electric-ts` runs as one small Node.js 24+ (or Bun) process:",
        },
        {
          type: "list",
          ordered: true,
          items: [
            "**Raw Postgres Wire & Logical Replication**: Connects directly to PostgreSQL over TCP/TLS (`sslmode=require` supported) using the v3 wire protocol and `pgoutput` logical replication (`wal_level = logical`).",
            "**Non-Blocking Initial Snapshots**: When a client requests a new shape, initial snapshots run in bounded batches on worker threads (`WorkerSnapshotProvider`) so heavy first-time table loads never block live WAL ingestion or SSE heartbeats.",
            "**Persistent `node:sqlite` Shape Logs**: Shape metadata, handles, offsets, and compacted logs are stored in built-in `node:sqlite` (`shapes.sqlite`). Deploys and restarts resume cleanly without triggering `409 must-refetch` storms.",
            "**In-Process Auth (`electric.auth.ts`)**: Optionally verifies Clerk, Better Auth, JWT, or session cookies right inside `electric-ts` and enforces fail-closed per-table row policies and allowed columns.",
            "**Native HTTP/2 & HTTP/1.1**: Serves `/v1/shape` over native `h2` (TLS), `h2c`, and HTTP/1.1, multiplexing hundreds of live long-poll or SSE streams onto a single connection.",
          ],
        },
        {
          type: "heading",
          id: "design-principles",
          level: 2,
          text: "Design principles",
        },
        {
          type: "table",
          headers: ["Principle", "What it means in practice"],
          rows: [
            [
              "**Zero runtime dependencies**",
              "`package.json` has an empty `dependencies` block. Node 24+ runs `.ts` files directly with built-in `node:sqlite`, `node:http2`, and `node:tls` — no build step and no Docker required.",
            ],
            [
              "**Tiny single-node footprint**",
              "Designed for performance parity on a small single-node VPS or 512 MB container (~$1.50–$5/mo on Railway, Fly.io, Render, or Hetzner).",
            ],
            [
              "**Per-shape fault isolation**",
              "If a single shape encounters a schema mismatch or error during `applyTransaction`, only that shape resets (`409 must-refetch`) while the WAL replication loop and all other shapes stay online.",
            ],
            [
              "**Upstream protocol compatibility**",
              "Drop-in compatible with `@electric-sql/client`, `@electric-sql/react`, and `@tanstack/electric-db-collection`.",
            ],
          ],
        },
      ],
    },
    {
      slug: "performance",
      groupId: "design-philosophy",
      title: "Performance & Scaling",
      shortTitle: "Performance & Scaling",
      description:
        "How electric-ts stays fast on small machines — IVM optimizations, O(1) WAL routing, worker snapshots, and avoiding query proliferation.",
      blocks: [
        {
          type: "heading",
          id: "avoid-proliferation",
          level: 2,
          text: "Avoid query & shape proliferation",
        },
        {
          type: "paragraph",
          text: "Every distinct `(sql, params)` query or `(table, where, params)` shape creates its own server-side instance with its own initial Postgres snapshot and SQLite log. Scope subscriptions at coarse, stable boundaries so memory, disk, and snapshot load stay tiny.",
        },
        {
          type: "list",
          items: [
            "**Good boundaries**: per `user_id`, `org_id`, `workspace_id`, or `project_id`.",
            "**Avoid ephemeral subscriptions**: do not create a new query or shape on every search-box keystroke. Sync the workspace collection into TanStack DB once and filter/sort ephemeral UI state in memory with `useLiveQuery`.",
          ],
        },
        {
          type: "heading",
          id: "live-query-ivm-optimizations",
          level: 2,
          text: "How the Live SQL IVM engine stays fast on 512 MB RAM",
        },
        {
          type: "list",
          items: [
            "**Stateless fast-path**: Single-table `SELECT` queries without joins or aggregates bypass heavy IVM state completely and route WAL changes directly.",
            "**SQLite-backed DBSP state & hibernation**: Stateful `JOIN` and `GROUP BY` operator tables live in SQLite rather than V8 heap, and idle queries hibernate and evict automatically when clients disconnect.",
            "**O(1) algebraic aggregates & B-tree MIN/MAX**: `COUNT`, `SUM`, and `AVG` update in O(1); `MIN` and `MAX` maintain an O(log U) B-tree index.",
            "**Predicate pushdown & equality routing**: `WHERE` filters (including RLS policies from `electric.auth.ts`) push down to base-table scans and index equality predicates for O(1) WAL routing.",
          ],
        },
        {
          type: "heading",
          id: "worker-snapshots",
          level: 2,
          text: "Non-blocking worker snapshots & compaction",
        },
        {
          type: "paragraph",
          text: "Initial Postgres snapshot queries stream in bounded batches (2,000 rows by default) with cooperative yielding and worker threads (`WorkerSnapshotProvider`) so heavy first-time loads never stall live WAL updates or SSE heartbeats. Older duplicate row operations in `shapes.sqlite` are compacted automatically so disk usage stays bounded.",
        },
      ],
    },
  ],
};
