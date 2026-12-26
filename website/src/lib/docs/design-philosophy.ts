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
        "How Slipstream preserves sync state across restarts, handles Postgres schema changes, and drains live connections during deploys.",
      blocks: [
        {
          type: "heading",
          id: "sqlite-persistence",
          level: 2,
          text: "Persistent SQLite shape state",
        },
        {
          type: "paragraph",
          text: "Slipstream persists every shape handle, definition, offset, and log chunk in `shapes.sqlite` via Node's built-in `node:sqlite`. On startup, it resolves the database path in this order:",
        },
        {
          type: "list",
          ordered: true,
          items: [
            "`SQLITE_PATH` (explicit file path, if set)",
            "`SLIPSTREAM_STORAGE_DIR/shapes.sqlite`",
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
          text: "You can run migrations while Slipstream is serving clients. For example, if you add a `status` column with a default to `orders`, the bundled client automatically fetches a fresh snapshot for shapes and live SQL queries that depend on `orders`. Subscriptions to unrelated tables keep their handles and continue syncing.",
        },
        {
          type: "paragraph",
          text: "By default, the server checks the Postgres catalog at startup and every five seconds. This catches changes made while the server was offline or while a table had no writes, including added or removed columns, type changes, changes to primary-key membership or nullability, and renamed enum labels. Set `SLIPSTREAM_SCHEMA_CHECK_INTERVAL_MS` to adjust the interval. Setting it to `0` disables both checks.",
        },
        {
          type: "paragraph",
          text: "If you use a custom client, watch for a `must-refetch` message on an open SSE stream or HTTP `409` when resuming with a stale handle. Discard the affected subscription’s local state and request a fresh snapshot with `offset=-1`.",
        },
        {
          type: "callout",
          variant: "tip",
          title: "Roll out breaking changes in stages",
          text: "To rename a column, add the new column first, keep both columns in sync, and migrate readers and writers before dropping the old one. A refetch cannot repair a query that still names a removed column. If a migration rewrites values without changing the watched schema, plan an explicit refresh of affected subscriptions. Examples are replacing the last column with an identical definition, reordering the same primary-key columns, and `ALTER COLUMN ... TYPE ... USING` that keeps the type.",
        },
        {
          type: "heading",
          id: "graceful-shutdown",
          level: 2,
          text: "Graceful SIGTERM / SIGINT draining",
        },
        {
          type: "paragraph",
          text: "When your platform sends `SIGTERM` during a rolling deploy, Slipstream executes a clean drain sequence (bounded by `SLIPSTREAM_SHUTDOWN_TIMEOUT_MS`, default `20000` ms):",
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
          text: "If a new container starts slightly before the old one exits, `SLIPSTREAM_SQLITE_LOCK_TIMEOUT_MS` (default `60000` ms) lets the new instance wait cleanly for the old process to release `shapes.sqlite`.",
        },
        {
          type: "heading",
          id: "fault-isolation",
          level: 2,
          text: "Per-shape fault isolation",
        },
        {
          type: "paragraph",
          text: "If a single shape fails while applying a replicated transaction, Slipstream invalidates that shape and asks its clients to refetch. The replication loop continues processing changes for other shapes.",
        },
      ],
    },
    {
      slug: "design-philosophy",
      groupId: "design-philosophy",
      title: "Design Philosophy & Architecture",
      shortTitle: "Overview & Architecture",
      description:
        "Why Slipstream is built as a single-process TypeScript engine, and how its architecture works under the hood.",
      blocks: [
        {
          type: "paragraph",
          text: "Slipstream is a TypeScript implementation of the **ElectricSQL v1** HTTP Shape Sync Engine. It passes **100% (699/699)** of the unmodified upstream `@electric-sql/client` Vitest suite, so any Electric client or TanStack DB collection works out of the box.",
        },
        {
          type: "heading",
          id: "how-it-works",
          level: 2,
          text: "How it works",
        },
        {
          type: "paragraph",
          text: "Instead of deploying an Elixir service, Docker container, and separate API auth proxy, Slipstream runs as one small Node.js 24+ (or Bun) process:",
        },
        {
          type: "list",
          ordered: true,
          items: [
            "**Raw Postgres Wire & Logical Replication**: Connects directly to PostgreSQL over TCP/TLS (`sslmode=require` supported) using the v3 wire protocol and `pgoutput` logical replication (`wal_level = logical`).",
            "**Non-Blocking Initial Snapshots**: When a client requests a new shape, initial snapshots run in bounded batches on worker threads (`WorkerSnapshotProvider`) so heavy first-time table loads never block live WAL ingestion or SSE heartbeats.",
            "**Persistent `node:sqlite` Shape Logs**: Shape metadata, handles, offsets, and compacted logs are stored in built-in `node:sqlite` (`shapes.sqlite`). Deploys and restarts resume cleanly without triggering `409 must-refetch` storms.",
            "**In-Process Auth (`slipstream.config.ts`)**: Optionally verifies Clerk, Better Auth, JWT, or session cookies right inside Slipstream and enforces fail-closed per-table row policies and allowed columns.",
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
              "**No application build required**",
              "The npm package ships JavaScript and TypeScript declarations. Node 24+ runs `.ts` files directly with built-in `node:sqlite`, `node:http2`, and `node:tls` — no build step and no Docker required.",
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
        "How Slipstream stays fast on small machines — IVM optimizations, O(1) WAL routing, worker snapshots, and avoiding query proliferation.",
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
            "**Predicate pushdown & equality routing**: `WHERE` filters (including RLS policies from `slipstream.config.ts`) push down to base-table scans and index equality predicates for O(1) WAL routing.",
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
          text: "Initial Postgres snapshot queries stream in bounded batches (2,000 rows by default) with cooperative yielding and worker threads (`WorkerSnapshotProvider`) so heavy first-time loads never stall live WAL updates or SSE heartbeats. Slipstream also compacts older duplicate row operations in `shapes.sqlite` to make space for new changes. See [Memory & Disk Pressure](/docs/memory-disk-pressure).",
        },
        {
          type: "heading",
          id: "large-responses",
          level: 2,
          text: "Lower peak memory for large responses",
        },
        {
          type: "paragraph",
          text: "`ShapeStream` and `LiveQueryStream` parse large HTTP pages in batches as they arrive, and subscribers still receive complete pages. In a [synthetic benchmark](https://github.com/slipstream-ts/slipstream/blob/main/bench/subset-memory.ts) of 715 messages with 339 MiB of text, peak memory for a subset snapshot fell 65% on the server and 59% on the bundled client.",
        },
        {
          type: "table",
          headers: ["Median peak RSS", "Before", "With batching"],
          rows: [
            ["Shape subset, server (339 MiB)", "1,704 MiB", "599 MiB"],
            ["Shape subset, client (339 MiB)", "1,534 MiB", "630 MiB"],
            ["Shape sync, client (32 MiB)", "299 MiB", "253 MiB"],
            ["Live SQL sync, client (32 MiB)", "300 MiB", "253 MiB"],
          ],
        },
        {
          type: "paragraph",
          text: "Five runs per version on Node 24.22.3, macOS ARM64, over uncompressed HTTP with rows already in memory. The requested rows must still fit in memory, and a single row can exceed the batch target. Callers of `/v1/query?format=rows` that use `response.json()` still buffer the whole document.",
        },
      ],
    },
    {
      slug: "memory-disk-pressure",
      groupId: "design-philosophy",
      title: "Memory & Disk Pressure",
      shortTitle: "Memory & Disk Pressure",
      description:
        "How Slipstream keeps existing subscriptions syncing when a small server runs low on memory or disk space.",
      blocks: [
        {
          type: "paragraph",
          text: "A thousand clients watching the same list can share one subscription. A handful of distinct live joins can each need their own state. That makes subscription count a poor guide to how much work a server can take on. By default, Slipstream checks the resources available to the running process. You can deploy without choosing a global query limit.",
        },
        {
          type: "heading",
          id: "client-behavior",
          level: 2,
          text: "What clients experience",
        },
        {
          type: "paragraph",
          text: "Imagine a team watching a live orders dashboard when a burst of new reports fills memory. The dashboard can keep receiving updates. Another user opening the same subscription can reuse it. A report that needs a new subscription may have to wait.",
        },
        {
          type: "table",
          headers: ["Server state", "What Slipstream does"],
          rows: [
            ["High memory pressure", "Hibernate idle subscriptions, least recently used first. Keep their handles and offsets. Waking one can require a fresh snapshot."],
            ["Low disk space", "Compact idle logs so SQLite can reuse pages. If disk space stays critical, remove up to eight handles idle for at least an hour per episode. Returning clients must refetch those subscriptions."],
            ["Critical memory or disk pressure", "Return `503` with `Retry-After: 1` for new subscriptions. Existing subscriptions and wakes can continue."],
            ["Recovery", "Resume admitting new subscriptions once memory returns to normal and disk space clears the critical threshold. No restart required."],
          ],
        },
        {
          type: "heading",
          id: "resource-checks",
          level: 2,
          text: "How Slipstream measures pressure",
        },
        {
          type: "paragraph",
          text: "On Linux, Slipstream checks available system memory and the limits and usage of the container and its visible parent groups. It uses the strongest pressure signal and estimates how much clean file cache the kernel can reclaim. On macOS, it reads the system pressure level. Node also checks V8 heap usage.",
        },
        {
          type: "paragraph",
          text: "Slipstream checks once a second and rechecks memory every 16 new subscriptions during bursts. Linux memory notifications can trigger an earlier check. Cleanup runs at most once per second.",
        },
        {
          type: "list",
          items: [
            "**Memory.** On a 512 MiB Linux container, high pressure starts at about 179 MiB available and critical pressure at 128 MiB. Those reserves scale with memory (35% and 25%), capped at 512 MiB and 384 MiB. V8 heap usage can also trigger high pressure at 70% and critical pressure at 80%.",
            "**Disk.** Compaction starts when free space falls to 5% of the volume, capped at 512 MiB. Half that reserve is critical. SQLite can reuse freed pages even if the database file stays the same size.",
          ],
        },
        {
          type: "heading",
          id: "verified-deployments",
          level: 2,
          text: "Where we tested it",
        },
        {
          type: "paragraph",
          text: "We ran the Node 24 memory sampler on three cloud services, allocated memory in 16 MiB steps, then released it. These are the first readings we observed at each level, rounded to the nearest MiB.",
        },
        {
          type: "table",
          headers: ["Service and size", "High", "Critical", "Recovered"],
          rows: [
            ["Railway · 0.5 GB", "156 MiB", "109 MiB", "381 MiB"],
            ["Render · 512 MiB", "173 MiB", "125 MiB", "478 MiB"],
            ["Fly.io · 512 MiB", "145 MiB", "115 MiB", "352 MiB"],
          ],
        },
        {
          type: "paragraph",
          text: "On Render, the host reported about 31 GiB of RAM. Slipstream picked up the 512 MiB service limit. On Railway, it distinguished the 500 MB hard limit from the lower threshold where Linux starts throttling.",
        },
        {
          type: "paragraph",
          text: "On Fly.io, the 512 MiB Machine exposed about 461 MiB of usable RAM to Linux. There was no separate container memory cap. Slipstream used the memory available inside the VM, so the critical threshold was about 115 MiB.",
        },
        {
          type: "paragraph",
          text: "In a 256 MiB Docker container we tested the server end to end. Under pressure, new subscriptions received `503` while existing reads returned `200`. After release, new subscriptions returned `200` again. A separate 50,000-request run reopened all 8,159 retained subscriptions after a restart.",
        },
        {
          type: "callout",
          variant: "note",
          title: "Leave room for work already in progress",
          text: "These checks control when new subscriptions start. A large snapshot, a sudden burst of writes, or a memory limit hidden by the host can still exhaust the process’s resources.",
        },
      ],
    },
  ],
};
