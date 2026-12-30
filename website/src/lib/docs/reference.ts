import type { DocGroup } from "./types";

export const REFERENCE_GROUP: DocGroup = {
  id: "reference",
  code: "04",
  title: "Reference",
  pages: [
    {
      slug: "env-and-cli",
      groupId: "reference",
      title: "CLI Flags & Environment Variables",
      shortTitle: "CLI & Env Vars",
      description:
        "Complete reference for Slipstream CLI flags and environment variables.",
      blocks: [
        {
          type: "heading",
          id: "cli-usage",
          level: 2,
          text: "CLI usage",
        },
        {
          type: "code",
          language: "bash",
          filename: "terminal",
          code: `slipstream-ts [--config <file>] [--https] [--tls-cert <path> --tls-key <path>]`,
        },
        {
          type: "table",
          headers: ["Flag", "Description"],
          rows: [
            [
              "`--config <file>`",
              "Path to the [server configuration file](/docs/configuration) (auto-discovers `slipstream.config.ts` if omitted).",
            ],
            [
              "`--https`",
              "Enable HTTPS + ALPN HTTP/2 (`h2`), auto-discovering local `mkcert` certs (`localhost*.pem`).",
            ],
            [
              "`--tls-cert <path>`",
              "Explicit path to TLS certificate PEM file (must be paired with `--tls-key`).",
            ],
            [
              "`--tls-key <path>`",
              "Explicit path to TLS private key PEM file.",
            ],
            ["`--help`, `-h`", "Print CLI usage and environment variable summary."],
          ],
        },
        {
          type: "heading",
          id: "environment-variables",
          level: 2,
          text: "Environment variables",
        },
        {
          type: "paragraph",
          text: "Slipstream automatically loads a `.env` file in the current working directory via `process.loadEnvFile()` if present.",
        },
        {
          type: "table",
          headers: ["Variable", "Default", "Description"],
          rows: [
            [
              "`DATABASE_URL`",
              "*(required)*",
              "Direct PostgreSQL connection URL (`?sslmode=require` supported for Neon, Supabase, RDS).",
            ],
            [
              "`SLIPSTREAM_CONFIG`",
              "`slipstream.config.ts`",
              "Path to server configuration file. Set `false`, `0`, or `none` to disable auto-discovery.",
            ],
            [
              "`SLIPSTREAM_SECRET`",
              "*(required without a sync policy)*",
              "Shared secret checked via `?secret=` or `Authorization: Bearer`. Also authorizes `DELETE /v1/shape`. Responses authorized only by the header are sent `Cache-Control: private`. To keep CDN caching, have a trusted proxy add `?secret=` instead.",
            ],
            [
              "`SLIPSTREAM_INSECURE`",
              "`false`",
              "Set `true` or `1` to disable authentication for local development.",
            ],
            [
              "`PORT` / `SLIPSTREAM_PORT`",
              "`3000`",
              "HTTP/HTTPS listen port (`SLIPSTREAM_PORT` takes precedence over `PORT`).",
            ],
            [
              "`HOST`",
              "`0.0.0.0`",
              "Network interface to bind.",
            ],
            [
              "`SLIPSTREAM_STORAGE_DIR`",
              "`/data` or `./data`",
              "Directory where `shapes.sqlite` is stored.",
            ],
            [
              "`SQLITE_PATH`",
              "*(unset)*",
              "Explicit full path to the SQLite file (overrides `SLIPSTREAM_STORAGE_DIR`).",
            ],
            [
              "`SLIPSTREAM_SQLITE_LOCK_TIMEOUT_MS`",
              "`60000`",
              "Time in ms to wait at startup for another process to release `shapes.sqlite`.",
            ],
            [
              "`SLIPSTREAM_HTTPS`",
              "`false`",
              "Set `true` to enable HTTPS + ALPN HTTP/2 using auto-discovered `mkcert` certs.",
            ],
            [
              "`SLIPSTREAM_TLS_CERT`",
              "*(unset)*",
              "Explicit path to TLS certificate PEM file.",
            ],
            [
              "`SLIPSTREAM_TLS_KEY`",
              "*(unset)*",
              "Explicit path to TLS private key PEM file.",
            ],
            [
              "`SLIPSTREAM_HTTP2`",
              "`true`",
              "Enable native HTTP/2 (`h2` + `h2c`). Set `false` for HTTP/1.1-only.",
            ],
            [
              "`SLIPSTREAM_REPLICATION_STREAM_ID`",
              "`default`",
              "Suffix used to derive default slot and publication names.",
            ],
            [
              "`SLIPSTREAM_REPLICATION_SLOT`",
              "`slipstream_slot_<id>`",
              "PostgreSQL logical replication slot name.",
            ],
            [
              "`SLIPSTREAM_PUBLICATION_NAME`",
              "`slipstream_publication_<id>`",
              "PostgreSQL publication name.",
            ],
            [
              "`SLIPSTREAM_SHUTDOWN_TIMEOUT_MS`",
              "`20000`",
              "Maximum ms to wait for graceful shutdown on `SIGTERM`/`SIGINT` before forcing exit.",
            ],
          ],
        },
        {
          type: "heading",
          id: "tuning-variables",
          level: 2,
          text: "Tuning and limits",
        },
        {
          type: "paragraph",
          text: "The defaults suit most servers. See the [tuning guide](https://github.com/slipstream-ts/slipstream/blob/main/docs/deploy-tuning.md) for 256–512 MB machines and recommended Postgres settings.",
        },
        {
          type: "table",
          headers: ["Variable", "Default", "Description"],
          rows: [
            [
              "`SLIPSTREAM_SCHEMA_CHECK_INTERVAL_MS`",
              "`5000`",
              "How often to check subscribed tables, row-level security and the publication for changes, also at startup. Affected clients refetch. `0` disables the check. Uses one extra Postgres connection. See [schema changes](/docs/zero-downtime#schema-changes).",
            ],
            [
              "`SLIPSTREAM_SNAPSHOT_BATCH_SIZE`",
              "`2000`",
              "Rows per snapshot cursor fetch. Try `250` for wide rows on small machines. Smaller batches require more Postgres round trips.",
            ],
            [
              "`SLIPSTREAM_COMMIT_VISIBILITY_WAIT_MS`",
              "`5000`",
              "How long a new shape or live query waits for a commit that has been replicated but is not visible to queries yet (synchronous replication), before answering `503` with `Retry-After`.",
            ],
            [
              "`SLIPSTREAM_SNAPSHOT_WORKERS`",
              "one per CPU, max 4",
              "Snapshot worker threads (`0` = main thread). Together they run up to 4 snapshot queries at once, each on its own Postgres connection (one per worker with more than 4 workers). Idle workers stop after 30 s.",
            ],
            [
              "`SLIPSTREAM_SQLITE_CACHE_MB`",
              "`64`",
              "SQLite page cache size.",
            ],
            [
              "`SLIPSTREAM_SQLITE_MMAP_MB`",
              "`256`",
              "SQLite memory-mapped I/O window (`0` disables).",
            ],
            [
              "`SLIPSTREAM_LIFTOFF_ONLY`",
              "`true`",
              "The CLI re-executes Node with `--liftoff-only` so the SQL parser's WebAssembly is never optimised (that briefly needs ~550 MB). Set `false` to keep V8's default.",
            ],
            [
              "`SLIPSTREAM_LIVE_MAX_QUERIES`",
              "automatic",
              "Memory and disk pressure govern new subscriptions. Set a positive value for an additional count cap.",
            ],
            [
              "`SLIPSTREAM_LIVE_MAX_QUERIES_PER_IDENTITY`",
              "`512`",
              "Most live queries kept for one user that your auth hook names (`0` = no limit). Does not apply to `SLIPSTREAM_SECRET` or `SLIPSTREAM_INSECURE` callers.",
            ],
            [
              "`SLIPSTREAM_LIVE_QUERY_GRACE_MS`",
              "`60000`",
              "A shape or live query a client asked for within this long is in use and is never deleted to make room.",
            ],
            [
              "`SLIPSTREAM_LIVE_IDLE_MS`",
              "off",
              "Hibernate inactive queries after this many milliseconds. Keeps handles and offsets. Waking may require a new snapshot.",
            ],
            [
              "`SLIPSTREAM_AUTO_COMPACT_THRESHOLD`",
              "`5000`",
              "Log entries at which the history of a shape or live query is compacted (`0` = never). A history that is still too long for its rows after compaction, because deleted rows stay in it, is started over: clients get `409` with a new handle and read the rows again.",
            ],
            [
              "`SLIPSTREAM_LIVE_EXPIRE_MS`",
              "off",
              "Delete abandoned handles after this many milliseconds. Returning clients must refetch. Set above the longest expected reconnect gap.",
            ],
            [
              "`SLIPSTREAM_LIVE_MAX_EVAL_MS`",
              "`500`",
              "CPU time in milliseconds that one synchronous evaluation step may use. The evaluator checks periodically and returns 400 when over budget (`0` disables). Time spent waiting for a CPU on a busy machine does not count.",
            ],
            [
              "`SLIPSTREAM_LIVE_MAX_VALUE_BYTES`",
              "`1048576`",
              "Estimated size limit for one value built by a live SQL expression (`repeat`, `lpad`, `||`, `string_agg`, ...).",
            ],
            [
              "`SLIPSTREAM_LIVE_MAX_BUILT_BYTES`",
              "`67108864`",
              "Total estimated size of values built during one live SQL evaluation step.",
            ],
            [
              "`SLIPSTREAM_LIVE_MAX_SQL_BYTES`",
              "`262144`",
              "Maximum SQL statement length in UTF-8 bytes.",
            ],
          ],
        },
        {
          type: "paragraph",
          text: "The evaluation limits use whole numbers. Set either value limit to `0` to disable it. Value sizes are estimates based on JavaScript string lengths and collection contents. They do not cap process memory.",
        },
      ],
    },
    {
      slug: "http-api",
      groupId: "reference",
      title: "HTTP API",
      shortTitle: "HTTP API",
      description:
        "Endpoints, query parameters, response headers, and status codes served by Slipstream.",
      blocks: [
        {
          type: "heading",
          id: "live-query-endpoint",
          level: 2,
          text: "GET / POST /v1/query",
        },
        {
          type: "paragraph",
          text: "Streams the initial snapshot and incremental live diffs for an arbitrary SQL `SELECT` query (`JOIN`, `GROUP BY`, `ORDER BY`, `LIMIT`, `EXISTS`). Wire-compatible with Electric's ShapeLog HTTP protocol so TanStack DB (`@tanstack/electric-db-collection`) and `slipstream-ts` work directly.",
        },
        {
          type: "table",
          headers: ["Parameter (Query or JSON body)", "Required", "Description"],
          rows: [
            [
              "`sql`",
              "Yes (unless `name` is used)",
              "SQL `SELECT` statement to maintain incrementally.",
            ],
            [
              "`name`",
              "No",
              "Named query identifier resolved by your `query` hook in `slipstream.config.ts`.",
            ],
            [
              "`offset`",
              "Yes",
              "`-1` for initial snapshot, or the last `electric-offset` value returned by the server.",
            ],
            [
              "`handle`",
              "After first response",
              "Query handle from the `electric-handle` response header.",
            ],
            [
              "`params[1]` / `params`",
              "No",
              "Positional `$1..$N` parameter values.",
            ],
            [
              "`live` / `live_sse`",
              "No",
              "Set `live=true` for long-polling or `live=true&live_sse=true` for Server-Sent Events.",
            ],
          ],
        },
        {
          type: "paragraph",
          text: "Older clients, named queries and servers with an authorization hook receive absolute positions in `headers.op_position`. The updated client automatically requests `sort_keys=1`. For direct SQL without a query authorization hook, each ordered row then carries `headers.sort_key`, a string that orders the way the query does. To show the result in order, sort rows by `sort_key` with plain string comparison (code units, not locale-aware), then by message `key`. Every `insert` carries one; an `update` carries one too, and a row moves when its `sort_key` changes. A row that is added, moved or removed is one message, however many rows the result has. `LiveQueryStream`, `LiveQuery` and `useLiveQuery` in `slipstream-ts` do this for you.",
        },
        {
          type: "heading",
          id: "get-shape",
          level: 2,
          text: "GET /v1/shape",
        },
        {
          type: "paragraph",
          text: "Streams the initial snapshot and live change log for a PostgreSQL shape. Compatible with ElectricSQL v1 clients.",
        },
        {
          type: "table",
          headers: ["Query Parameter", "Required", "Description"],
          rows: [
            ["`table`", "Yes", "Table name (`todos` or `schema.table`)."],
            [
              "`offset`",
              "Yes",
              "`-1` for initial snapshot, or the last `electric-offset` value returned by the server (e.g. `0_0`).",
            ],
            [
              "`handle`",
              "After first response",
              "Shape handle from the `electric-handle` response header.",
            ],
            [
              "`where`",
              "No",
              "SQL `WHERE` predicate (supports positional `$1..$n` params and `IN (SELECT ...)` subqueries).",
            ],
            [
              "`params[1]`, `params[2]`, ...",
              "No",
              "Positional parameter values for `where`.",
            ],
            [
              "`columns`",
              "No",
              "Comma-separated list of columns to project.",
            ],
            [
              "`live`",
              "No",
              "Set `true` to long-poll for new changes once up to date.",
            ],
            [
              "`live_sse`",
              "No",
              "Set `true` (with `live=true`) to stream updates over Server-Sent Events (`text/event-stream`).",
            ],
            [
              "`replica`",
              "No",
              "`default` (primary keys + changed columns) or `full` (full row on updates/deletes).",
            ],
            [
              "`subset__*`",
              "No",
              "One-off filtered/ordered subset snapshot params (`subset__where`, `subset__order_by`, `subset__limit`, `subset__offset`, `subset__params[...]`).",
            ],
          ],
        },
        {
          type: "heading",
          id: "response-headers",
          level: 3,
          text: "Key response headers",
        },
        {
          type: "table",
          headers: ["Header", "Description"],
          rows: [
            ["`electric-handle`", "Unique server handle for the shape instance."],
            [
              "`electric-offset`",
              "Log offset of the last message in this response (`<tx>_<op>`).",
            ],
            [
              "`electric-schema`",
              "JSON schema map of synced columns and Postgres types.",
            ],
            [
              "`electric-up-to-date`",
              "Present when the client has caught up to the live log (omitted on `offset=-1` initial snapshot responses).",
            ],
            [
              "`electric-cursor`",
              "Cache-busting cursor for long-poll requests.",
            ],
          ],
        },
        {
          type: "heading",
          id: "status-codes",
          level: 3,
          text: "Common status codes",
        },
        {
          type: "list",
          items: [
            "`200 OK` — Snapshot or change log batch (JSON array or SSE stream).",
            "`204 No Content` — Long-poll timed out with no new changes.",
            "`400 Bad Request` — Invalid query parameter, SQL syntax error, or unknown table/column.",
            "`401 Unauthorized` / `403 Forbidden` — Rejected by `SLIPSTREAM_SECRET` or `slipstream.config.ts`.",
            "`409 Conflict` — Shape handle rotated or reset (`must-refetch`); `@electric-sql/client` automatically clears local state and resyncs.",
            "`503 Service Unavailable` — Server is shutting down / draining.",
          ],
        },
        {
          type: "heading",
          id: "delete-shape",
          level: 2,
          text: "DELETE /v1/shape",
        },
        {
          type: "paragraph",
          text: "Deletes a shape and its stored SQLite log by `handle` or `(table, where, params)`. Requires `SLIPSTREAM_SECRET` or explicit approval from `onDelete` in `slipstream.config.ts`.",
        },
        {
          type: "heading",
          id: "get-health",
          level: 2,
          text: "GET /v1/health",
        },
        {
          type: "paragraph",
          text: "Health check endpoint for load balancers and orchestrators. Returns `200` with `{\"status\":\"active\"}` when ready, or `503` while starting/draining.",
        },
        {
          type: "code",
          language: "json",
          filename: "GET /v1/health",
          code: `{
  "status": "active"
}`,
        },
      ],
    },
    {
      slug: "programmatic-api",
      groupId: "reference",
      title: "Programmatic API",
      shortTitle: "Programmatic API",
      description:
        "Embed Slipstream directly in a custom Node.js 24+ or Bun server using startServer and defineConfig.",
      blocks: [
        {
          type: "paragraph",
          text: "Instead of running the CLI, you can import `startServer` and `defineConfig` directly from `slipstream-ts/server` to embed the sync engine inside your own Node 24+ or Bun process.",
        },
        {
          type: "heading",
          id: "start-server",
          level: 2,
          text: "startServer(config)",
        },
        {
          type: "code",
          language: "ts",
          filename: "server.ts",
          code: `import { startServer, defineConfig } from "slipstream-ts/server";

const auth = defineConfig({
  async authenticate(request) {
    const user = await verifySession(request);
    return user ? { id: user.id } : null;
  },
  tables: {
    todos: {
      where: (u) => ({ user_id: u.id }),
      columns: ["id", "title", "done"],
    },
  },
});

const server = await startServer({
  port: 3000,
  hostname: "0.0.0.0",
  http2: true,
  databaseUrl: process.env.DATABASE_URL!,
  sqlitePath: "./data/shapes.sqlite",
  cors: { origins: ["https://app.example.com", "http://localhost:3000"] },
  auth,
  createSlotIfMissing: true,
  onShapeError(handle, error) {
    console.error("Isolated shape error:", handle, error.message);
  },
});

console.log("Listening at", server.url);

process.on("SIGTERM", async () => {
  await server.stop();
  process.exit(0);
});`,
        },
        {
          type: "heading",
          id: "server-config-options",
          level: 2,
          text: "Key SlipstreamServerConfig options",
        },
        {
          type: "table",
          headers: ["Option", "Default", "Description"],
          rows: [
            ["`port`", "`3000`", "TCP listen port (`0` for ephemeral port in tests)."],
            ["`hostname`", "`0.0.0.0`", "Bind address."],
            ["`http2`", "`true`", "Enable native HTTP/2 (`h2` over TLS, `h2c` cleartext)."],
            ["`tls`", "`undefined`", "`{ cert, key }` buffers/strings to enable HTTPS + ALPN `h2`."],
            ["`databaseUrl`", "*(required)*", "Direct PostgreSQL URL."],
            ["`sqlitePath`", "In-memory if omitted", "Path to persistent `shapes.sqlite` file."],
            ["`auth` / `configFile`", "`undefined`", "Inline `defineConfig(...)` object or path to server configuration file."],
            ["`secret`", "`undefined`", "Shared secret for `?secret=` / `Bearer` and `DELETE`."],
            ["`cors`", "Same origin", "List exact origins in `origins`. Set `credentials: true` for cookies."],
            ["`dashboard`", "Off", "Set `enabled: true` and supply a dedicated `password`. Optional `path` defaults to `/dashboard`."],
            ["`limits`", "Live query defaults", "Configure query counts, lifetime and evaluation budgets in [server settings](/docs/configuration#limits)."],
            ["`useSnapshotWorkerPool`", "`true`", "Run initial Postgres snapshots on worker threads."],
            ["`snapshotBatchSize`", "`2000`", "Rows per snapshot batch."],
            ["`livePollTimeoutMs`", "`20000`", "Long-poll timeout before returning `204`."],
            ["`sseHeartbeatIntervalMs`", "`15000`", "Interval for SSE `: keep-alive` comments."],
            ["`drainTimeoutMs`", "`5000`", "Graceful HTTP drain window inside `server.stop()`."],
          ],
        },
      ],
    },
  ],
};
