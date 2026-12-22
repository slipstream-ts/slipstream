import type { DocPage } from "./types";

export const CONFIGURATION_PAGE: DocPage = {
  slug: "configuration",
  groupId: "getting-started",
  title: "Configuration",
  description:
    "Choose how browsers connect, enable the dashboard and set live query limits in slipstream.config.ts.",
  blocks: [
    {
      type: "heading",
      id: "setup",
      level: 2,
      text: "Do I need a config file?",
    },
    {
      type: "paragraph",
      text: "If your app proxies sync requests on the same origin, you can start with just `DATABASE_URL` and `SLIPSTREAM_SECRET` on the server. The dashboard is off and Slipstream sends no cross-origin permissions by default.",
    },
    {
      type: "paragraph",
      text: "For example, to add a dashboard to that setup, install `slipstream-ts` in your server project, set a separate `DASHBOARD_PASSWORD` in your hosting provider and create this file next to the package manifest.",
    },
    {
      type: "code",
      language: "ts",
      filename: "slipstream.config.ts",
      code: `import { defineConfig } from "slipstream-ts/server";

export default defineConfig({
  dashboard: {
    enabled: true,
    password: process.env.DASHBOARD_PASSWORD,
  },
});`,
    },
    {
      type: "paragraph",
      text: "Run `npx slipstream-ts` from that directory. The CLI looks for `slipstream.config.ts`, then `.mts`, `.js` and `.mjs`. Restart after edits. Use `--config ./path/to/file.ts` to override `SLIPSTREAM_CONFIG`, or set `SLIPSTREAM_CONFIG=false` to skip discovery. See [CLI and environment variables](/docs/env-and-cli) for connection and storage settings.",
    },
    {
      type: "paragraph",
      text: "Keep one `defineConfig` call. Add the options below alongside any existing hooks. If you embed Slipstream, pass the file path as `configFile` or the object as `auth` to [startServer](/docs/programmatic-api).",
    },
    {
      type: "heading",
      id: "cors",
      level: 2,
      text: "Which sites can read sync responses?",
    },
    {
      type: "table",
      headers: ["Browser setup", "Option inside `defineConfig`"],
      rows: [
        ["Same-origin proxy", "Omit `cors` or use `cors: { origins: [] }`."],
        ["Separate frontend", '`cors: { origins: ["https://app.example.com", "http://localhost:3000"] }`'],
        ["Cross-origin cookies", '`cors: { origins: ["https://app.example.com"], credentials: true }`'],
        ["Any origin, without credentials", '`cors: { origins: ["*"] }`'],
      ],
    },
    {
      type: "paragraph",
      text: "Use the exact scheme, host and port with no path or trailing slash. The wildcard must be the only entry and cannot be combined with `credentials: true`. For cookies, the client must also include credentials.",
    },
    {
      type: "callout",
      variant: "warning",
      title: "Keep the sync secret on the server",
      text: "CORS controls what a browser can read. Sync requests still need authorization. Use [Integrated Auth](/docs/integrated-auth) for direct browser connections or let a [server-side proxy](/docs/proxy-auth) attach the secret.",
    },
    {
      type: "heading",
      id: "dashboard",
      level: 2,
      text: "Dashboard access",
    },
    {
      type: "paragraph",
      text: "With the example above, open `/dashboard` on the Slipstream server and sign in with the dedicated password. To change the URL, add `path: \"/ops\"` inside `dashboard`. Enabling the dashboard requires a nonempty printable ASCII password without surrounding spaces. Slipstream reads `DASHBOARD_PASSWORD` only because the example explicitly references it.",
    },
    {
      type: "heading",
      id: "limits",
      level: 2,
      text: "Live query limits",
    },
    {
      type: "paragraph",
      text: "For example, `limits: { maxQueries: 1000, maxEvaluationMs: 250 }` caps the number of retained live queries and budgets 250 ms per evaluation. Each field overrides its corresponding environment default. Use nonnegative whole numbers.",
    },
    {
      type: "table",
      headers: ["Field inside `limits`", "Default", "What it controls"],
      rows: [
        ["`maxQueries`", "Automatic", "Total retained live queries."],
        ["`queriesPerIdentity`", "512", "Queries per identity supplied by auth. Shared-secret callers count only toward the total."],
        ["`queryGraceMs`", "60,000 ms", "How long a query counts as in use after the last request."],
        ["`idleMs`", "Off", "When an idle query hibernates to free memory."],
        ["`expireMs`", "Off", "When an abandoned query and its stored log are deleted."],
        ["`maxEvaluationMs`", "500 ms", "Time budget per evaluation."],
        ["`maxValueBytes`", "1 MiB", "Approximate size of one computed value."],
        ["`maxBuiltBytes`", "64 MiB", "Total size of values built during an evaluation."],
      ],
    },
    {
      type: "heading",
      id: "events",
      level: 2,
      text: "Event webhooks",
    },
    {
      type: "paragraph",
      text: "Add `onEvent` to forward operational events. This example reads the destination from `OPERATIONS_WEBHOOK`.",
    },
    {
      type: "code",
      language: "ts",
      filename: "slipstream.config.ts",
      code: `import { defineConfig } from "slipstream-ts/server";

export default defineConfig({
  async onEvent(event) {
    const url = process.env.OPERATIONS_WEBHOOK;
    if (!url) return;
    const response = await fetch(url, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(event),
      signal: AbortSignal.timeout(5_000),
    });
    if (!response.ok) throw new Error("Webhook delivery failed");
  },
});`,
    },
    {
      type: "paragraph",
      text: "The server exports `SlipstreamEvent` from `slipstream-ts/server`. Check `event.type` to narrow the TypeScript type. Every event has an ISO `timestamp`. Payloads omit raw errors, credentials, SQL and row data.",
    },
    {
      type: "table",
      headers: ["Event", "When it fires", "Details"],
      rows: [
        ["`memory_pressure`, `disk_pressure`", "A pressure level changes.", "`previousLevel`, `level` (normal, high or critical), `queryCount`, `rssBytes`, `heapUsedBytes` and `memorySource` (cgroup, host, macos, runtime or heap). `availableMemoryBytes` and `availableDiskBytes` come from the admission checks when known. macOS pressure levels have no byte estimate."],
        ["`replication_disconnected`", "An established replication stream drops.", "One alert per outage. Initial startup and intentional shutdown are excluded."],
        ["`replication_reconnected`", "Replication resumes after an outage.", "`downtimeMs`. After a storage failure, recovery waits for a successful commit."],
        ["`replication_lag`", "Unconfirmed WAL reaches 64 MiB or falls back to 16 MiB.", "`level` (high or normal) and `lagBytes`."],
        ["`storage_error`", "SQLite reports a full disk or an I/O error.", "`source` (request, replication or maintenance). Repeated errors within 10 seconds of each other share one alert."],
        ["`snapshot_failed`", "An initial snapshot fails during loading or WAL replay.", "`target` (shape or query) and `reason` (storage, wal_buffer or snapshot). At most one alert per 10 seconds."],
      ],
    },
    {
      type: "paragraph",
      text: "With `onEvent` enabled, the server checks the active replication slot on the schema check connection (every five seconds by default). `lagBytes` measures the gap between the current PostgreSQL WAL position and the slot’s confirmed flush position. Disabling schema checks also disables lag sampling.",
    },
    {
      type: "paragraph",
      text: "Use the data for your own metrics, logs or alerts. The server never waits for the returned promise. Keep synchronous work short. Delivery is best effort with no retries. If eight calls are still pending, further notifications are dropped until a call finishes.",
    },
    {
      type: "heading",
      id: "migration",
      level: 2,
      text: "Upgrading from alpha.3",
    },
    {
      type: "list",
      items: [
        "Move `corsOrigin` or `SLIPSTREAM_CORS_ORIGIN` to `cors.origins` as an array. To keep wildcard access, explicitly set `origins: [\"*\"]`.",
        "Replace `SLIPSTREAM_DASHBOARD` with `dashboard.enabled`. Move `dashboardPassword` or `dashboard.secret` to `dashboard.password`. To reuse an existing dedicated secret, assign `process.env.SLIPSTREAM_DASHBOARD_SECRET` explicitly.",
      ],
    },
  ],
};
