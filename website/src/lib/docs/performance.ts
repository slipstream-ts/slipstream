import type { DocPage } from "./types";

export const PERFORMANCE_PAGE: DocPage = {
  slug: "performance",
  groupId: "design-philosophy",
  title: "Performance, Capacity & Benchmarks",
  shortTitle: "Performance",
  badge: {
    text: "512 MB Verified",
    variant: "recommended",
  },
  description:
    "How much volume, throughput, and concurrency electric-ts handles on a single 512 MB / 1 vCPU server — head-to-head against upstream Elixir Electric and across the Postgres sync ecosystem.",
  blocks: [
    {
      type: "paragraph",
      text: "`electric-ts` is engineered to deliver real-time PostgreSQL sync on **the smallest, cheapest single-node box possible** — a single 512 MiB / 1 vCPU container (~$5–6/mo on Hetzner, Fly.io, Railway, or Render) with zero external sidecars. All benchmark figures below were measured on real 2-VM cloud hardware (Postgres 17 + open-loop load generator on a separate VM over a private VPC) against identical `512 MiB` RAM (no swap) / `1.0 vCPU` Docker limits.",
    },
    {
      type: "metrics",
      items: [
        {
          label: "Sync Latency (100 tx/s)",
          value: "3 ms / 33 ms",
          detail: "Commit-to-client **p50 / p99** across 200 shapes & 400 clients (`0.00 MB` WAL lag, `0` errors).",
          highlight: true,
        },
        {
          label: "Active Shapes (512 MiB)",
          value: "5,000+",
          detail: "Materialized shapes at `2 ms` p50 / `7 ms` p99 using **`199 MiB` peak RAM** (~40 KB/shape total RSS).",
          highlight: true,
        },
        {
          label: "Live SSE Connections",
          value: "2,500+",
          detail: "Concurrent `live_sse=true` streams at **`12 ms` p50 / `53 ms` p99** (`288 MiB` peak, `0` errors).",
          highlight: true,
        },
        {
          label: "Sustained Write Ceiling",
          value: "200 tx/s",
          detail: "**600 row mutations/s** (~51.8M rows/day) under 56 ms p99 on 1 vCPU — **4×** upstream Elixir Electric.",
        },
        {
          label: "Bulk Transaction Drain",
          value: "25,000 rows/s",
          detail: "Single **50,000-row** transaction drained to 100 live clients in **`2.0 s`** with `0` anomalies.",
        },
        {
          label: "Rolling Deploy & Crash",
          value: "0 refetches",
          detail: "`SIGTERM` (~1.9 s) & `SIGKILL` (~2.7 s) recovery under live load with **`0` `409` storms** and `0` lost rows.",
        },
      ],
    },
    {
      type: "heading",
      id: "real-world-capacity",
      level: 2,
      text: "What one $5/mo box actually handles",
    },
    {
      type: "paragraph",
      text: "Raw benchmark numbers only matter when translated into real production workloads. Because `electric-ts` speaks standard cacheable HTTP for `/v1/shape`, placing a free CDN (such as Cloudflare Free at `$0/mo`) in front of a single tiny VPS multiplies read fan-out by 10×–50× for shared shapes while keeping your origin CPU and RAM flat.",
    },
    {
      type: "table",
      headers: ["Deployment tier", "Monthly cost", "Active shapes", "Direct concurrent clients", "With CDN collapsing (shared shapes)", "Sustained write volume"],
      rows: [
        [
          "**Tiny single VPS / container** (`512 MiB RAM · 1 vCPU`)",
          "~$5–6/mo",
          "**5,000+** workspaces",
          "**2,500+** SSE or H1",
          "**25,000–100,000+** viewers",
          "Up to **200 tx/s** (~17M tx/day · ~51M rows/day)",
        ],
        [
          "**Small production node** (`2 GiB RAM · 2 vCPU`)",
          "~$10–12/mo",
          "**20,000+** workspaces",
          "**5,000–10,000+** SSE or H1",
          "**100,000+** viewers",
          "**400+ tx/s** + heavy Live SQL `JOIN`/`GROUP BY`",
        ],
        [
          "**Zero-cost read scaling** (Any VPS + Cloudflare Free)",
          "+$0/mo",
          "Unchanged",
          "Origin sees ~1 poll/shape",
          ">90% origin reduction on shared shapes",
          "Origin CPU dedicated strictly to WAL ingestion",
        ],
      ],
    },
    {
      type: "callout",
      variant: "warning",
      title: "CDN cache-bypass gotcha with Authorization headers",
      text: "Standard CDNs (Cloudflare, Railway, Render) automatically `BYPASS` cache whenever a request carries an `Authorization` or `Cookie` header. If you want CDN request collapsing on shared shapes, serve public/shared shapes without per-user `Authorization` headers (or use short-lived signed shape tokens / CDN-aware cache keys). Authenticated private shapes with `Authorization` are automatically marked `Cache-Control: private` so user data never leaks across tenants.",
    },
    {
      type: "heading",
      id: "vs-elixir-electric",
      level: 2,
      text: "Head-to-head vs. upstream Elixir Electric (512 MiB / 1 vCPU)",
    },
    {
      type: "paragraph",
      text: "We benchmarked `electric-ts` directly against official `electricsql/electric:latest` on a 2-VM Hetzner Cloud lab (`cpx31` running Postgres 17 + open-loop load generator → `cpx11` SUT over private VPC `10.10.0.x`). Both servers ran inside identical `--memory=512m --memory-swap=512m --cpus=1.0` Docker cgroups with on-disk NVMe volumes.",
    },
    {
      type: "callout",
      variant: "note",
      title: "Strict isolation & fair Elixir configuration",
      text: "Every matrix phase ran **one container completely alone** on the SUT (idle container removed, `/data` wiped, Postgres replication slot dropped and recreated between phases). We also raised Elixir Electric's `ELECTRIC_MAX_CONCURRENT_REQUESTS` from its default `{\"initial\":300}` to `{\"initial\":2000,\"existing\":20000}` so initial sync bursts never triggered artificial `503` admission rejections.",
    },
    {
      type: "bars",
      title: "512 MiB / 1 vCPU Capacity Ceilings — Higher Is Better",
      subtitle: "Automated cliff tests (`SLO: sync p99 <= 500 ms, 0 protocol anomalies, 0 OOM restarts`). electric-ts passed the highest configured step on shapes, H1 clients, and SSE clients without hitting its ceiling.",
      items: [
        {
          label: "Active materialized shapes",
          metricNote: "(25 tx/s · 200 live followers)",
          tsValueLabel: "5,000+ (199 MiB)",
          tsPct: 100,
          otherLabel: "Elixir Electric",
          otherValueLabel: "1,000 (OOM @ 2.5k)",
          otherPct: 20,
          ratioBadge: "≥ 5.0× SHAPES",
        },
        {
          label: "Concurrent SSE clients",
          metricNote: "(100 shapes · 25 tx/s · live_sse=true)",
          tsValueLabel: "2,500+ (53 ms p99)",
          tsPct: 100,
          otherLabel: "Elixir Electric",
          otherValueLabel: "500 (OOM @ 1k)",
          otherPct: 20,
          ratioBadge: "≥ 5.0× SSE",
        },
        {
          label: "Concurrent HTTP/1.1 clients",
          metricNote: "(100 shapes · 25 tx/s · long-poll)",
          tsValueLabel: "2,500+ (130 ms p99)",
          tsPct: 100,
          otherLabel: "Elixir Electric",
          otherValueLabel: "500 (17s p99 @ 1k)",
          otherPct: 20,
          ratioBadge: "≥ 5.0× H1",
        },
        {
          label: "Sustained write throughput",
          metricNote: "(200 shapes · 400 clients · 3 rows/tx)",
          tsValueLabel: "200 tx/s (56 ms p99)",
          tsPct: 100,
          otherLabel: "Elixir Electric",
          otherValueLabel: "50 tx/s (fail @ 100)",
          otherPct: 25,
          ratioBadge: "4.0× WRITES",
        },
      ],
    },
    {
      type: "table",
      headers: ["Isolated 512 MiB / 1 vCPU phase", "electric-ts", "Elixir Electric (`latest`)", "Peak RAM (`ts` vs `elixir`)", "Advantage"],
      rows: [
        [
          "**Fair Parity Load** (`200 shapes · 400 h1 · 100 tx/s · 45s`)",
          "init `2,623 ms` · **`3 ms` p50 / `33 ms` p99** · `0.00 MB` WAL · `0` errs",
          "init `4,699 ms` · `21.2 s` p50 / `42.9 s` p99 · `1.59 MB` WAL · `300` net errs",
          "**145 MiB** vs 291 MiB",
          "**2× less RAM**, 1.8× faster sync",
        ],
        [
          "**Write Throughput Cliff** (`200 shapes · 400 h1 · 50→400 tx/s`)",
          "Max **`200 tx/s`** (`56 ms` p99); hit 1-vCPU latency wall @ `400 tx/s` (`0` errs)",
          "Max **`50 tx/s`** (`79 ms` p99); collapsed @ `100 tx/s` (`48.6 s` p99, `232` refetches)",
          "**236 MiB** vs 331 MiB",
          "**4.0×** write ceiling",
        ],
        [
          "**Shapes Density Cliff** (`500→5,000` materialized shapes · `25 tx/s`)",
          "**Passed all `5,000`** (`2 ms` p50 / `7 ms` p99 @ 5k, `0` errs)",
          "Max **`1,000`** (`13 ms` p99); crashed & restarted @ `2,500`",
          "**199 MiB** vs 502 MiB (1 restart)",
          "**≥ 5.0×** shapes",
        ],
        [
          "**Client Fan-Out (`h1`)** (`250→2,500` clients · `100` shapes · `25 tx/s`)",
          "**Passed all `2,500`** (`28 ms` p50 / `130 ms` p99 @ 2.5k, `0` errs)",
          "Max **`500`** (`46 ms` p99); failed @ `1,000` (`9.4 s` p50 / `17.0 s` p99)",
          "**252 MiB** vs 399 MiB",
          "**≥ 5.0×** clients",
        ],
        [
          "**Client Fan-Out (`sse`)** (`250→2,500` SSE · `100` shapes · `25 tx/s`)",
          "**Passed all `2,500`** (**`12 ms` p50 / `53 ms` p99** @ 2.5k, `0` errs)",
          "Max **`500`** (`19 ms` p99); crashed & restarted @ `1,000` (`8k` net errs, `890` dupes)",
          "**288 MiB** vs 506 MiB (1 restart)",
          "**≥ 5.0×** SSE (2.5× faster than H1)",
        ],
        [
          "**Non-Equality Range `WHERE`** (`tenant >= N AND tenant < N+1` · `100 tx/s`)",
          "**`5 ms` p50 / `41 ms` p99** · `0.00 MB` WAL · `0` errs",
          "`23.5 s` p50 / `47.8 s` p99 · `1.34 MB` WAL · `227` net errs",
          "**154 MiB** vs 303 MiB",
          "Only `+8 ms` p99 vs equality",
        ],
      ],
    },
    {
      type: "paragraph",
      text: "**Why `electric-ts` wins on small hardware:** Upstream Elixir Electric manages per-shape storage files, ETS/CubDB metadata, and a BEAM GenServer tree per shape. On a constrained 512 MiB / 1 vCPU VPS, that per-shape machinery saturates RAM and disk I/O first. `electric-ts` uses one unified embedded SQLite WAL file (`shapes.sqlite`), pre-serialized log chunks, and lightweight per-shape state — leaving almost all of the 512 MiB box available for live shapes and clients. Conversely, on large multi-core servers (8–16+ vCPUs), Elixir's BEAM runtime scales across CPU cores natively without running multiple processes.",
    },
    {
      type: "heading",
      id: "ecosystem-comparison",
      level: 2,
      text: "How electric-ts compares to other sync & realtime platforms",
    },
    {
      type: "paragraph",
      text: "Different Postgres sync engines make very different trade-offs between hosting footprint, query expressiveness, offline support, and read fan-out. Rather than inventing apples-to-oranges numbers for systems with different architectures, the matrix below compares each platform honestly on architecture, minimum self-hosted footprint, and where it fits best.",
    },
    {
      type: "table",
      headers: ["Platform", "Bring your own Postgres?", "Sync / query model", "Minimum self-hosted footprint", "CDN request collapsing", "Best fit"],
      rows: [
        [
          "**electric-ts**",
          "Yes (any Postgres 14+)",
          "Electric v1 Shapes + **Arbitrary Live SQL** (`JOIN`, `GROUP BY`, `ORDER BY`, `LIMIT`)",
          "**1 Node/Bun process** + embedded SQLite (`~100–250 MiB`, ~$5/mo)",
          "**Yes** (standard HTTP shape logs + `electric-cursor`)",
          "Teams wanting fast Postgres sync + Live SQL + built-in auth on the cheapest possible single box",
        ],
        [
          "**ElectricSQL (Elixir)**",
          "Yes (any Postgres 14+)",
          "Electric v1 Shapes (table + `WHERE` / subqueries)",
          "Elixir/BEAM Docker container + per-shape disk storage (`1–2+ GiB` recommended)",
          "**Yes** (standard HTTP shape logs)",
          "Large multi-core BEAM deployments needing upstream Elixir ecosystem support",
        ],
        [
          "**Rocicorp Zero** (`zero-cache`)",
          "Yes (Postgres)",
          "Client-side ZQL queries backed by a **full-DB server-side SQLite WAL2 replica**",
          "Replication manager + view-syncer(s); disk & RAM scale with full replicated DB working set",
          "No (stateful WebSockets)",
          "Rich local-first apps needing ad-hoc relational queries over a whole synced dataset",
        ],
        [
          "**PowerSync**",
          "Yes (Postgres / MongoDB)",
          "Sync Rules → client-side SQLite buckets (strong offline mobile SDKs)",
          "Sync service + separate bucket storage DB (MongoDB or Postgres; multi-service stack)",
          "No (bucket sync protocol)",
          "Offline-first mobile apps (Flutter, React Native, Swift, Kotlin) with local SQLite writes",
        ],
        [
          "**Supabase Realtime** (Postgres Changes)",
          "Supabase Postgres (or self-hosted stack)",
          "Per-event WAL → single-threaded in-DB `WALRUS` RLS checks per subscriber",
          "Part of Supabase stack (managed plans cap 100–2,500+ msg/s; Broadcast recommended >~3k subs)",
          "No (WebSockets)",
          "Apps already on Supabase needing lightweight notifications or Broadcast channels",
        ],
        [
          "**Convex / InstantDB / Firebase**",
          "No (proprietary hosted DB)",
          "Reactive server queries / document subscriptions",
          "Managed cloud only (zero ops, usage-based billing)",
          "Managed edge",
          "Greenfield apps happy to move their primary database off PostgreSQL",
        ],
      ],
    },
    {
      type: "heading",
      id: "reliability-under-faults",
      level: 2,
      text: "Production reliability & failure-mode results (512 MiB)",
    },
    {
      type: "paragraph",
      text: "Throughput numbers only count if the engine stays consistent when containers restart, Postgres bounces, payloads hit TOAST, or schemas change mid-stream. We run a 5-scenario fault-injection suite plus bulk-backfill and thundering-herd evals against the same 512 MiB / 1 vCPU container:",
    },
    {
      type: "table",
      headers: ["Fault / edge-case eval", "Workload", "Result", "Peak RAM", "Verified behavior"],
      rows: [
        [
          "**Rolling deploys (`SIGTERM`)**",
          "2× Docker stop/start under `40 tx/s` (`200` h1+sse + `20` Live SQL)",
          "**PASS**",
          "`95.2 MiB`",
          "`200/200` shapes + `20/20` Live SQL converged in `12 ms`; **`0` `409` refetches**, `0` lost rows, `1.89 s` p50 reconnect gap",
        ],
        [
          "**Hard crashes (`SIGKILL`)**",
          "2× sudden `SIGKILL` under `40 tx/s` (`200` h1+sse + `10` Live SQL)",
          "**PASS**",
          "`94.4 MiB`",
          "`200/200` shapes + `10/10` Live SQL converged in `15 ms`; **`0` `409` refetches**, intact SQLite WAL",
        ],
        [
          "**Postgres restart mid-stream**",
          "Bounce Postgres 17 while `100` h1+sse + `10` Live SQL clients stay live",
          "**PASS**",
          "`100.5 MiB`",
          "`electric-ts` stayed up (`0` restarts), auto-reconnected replication slot (`0.00 MB` WAL lag), converged in `7 ms` with **`0` errors**",
        ],
        [
          "**TOASTed JSONB payloads**",
          "`5.3–9.5 KB` `STORAGE EXTERNAL` JSONB · `371` partial `UPDATE`s (`'u'` TOAST) + `202` full + `78` deletes",
          "**PASS**",
          "`109.7 MiB`",
          "`60/60` clients matched canonical JSONB byte-for-byte in `63 ms`; **`0` anomalies**",
        ],
        [
          "**Live `ALTER TABLE` + `JOIN` Live SQL**",
          "Live `ADD COLUMN` + rolling restart + `20` `LEFT JOIN`/`GROUP BY` Live SQL clients",
          "**PASS**",
          "`94.6 MiB`",
          "Unrelated table: **`0` `409`s** (fault isolated); DDL table cleanly resynced w/ new column; `20/20` `JOIN` Live SQL converged with `0` `409`s",
        ],
        [
          "**50,000-row single transaction**",
          "`10,000` + `50,000`-row single-tx backfills streamed to `100` live clients",
          "**PASS**",
          "`< 240 MiB`",
          "`10k` drained in `637 ms`; `50k` drained in **`2,004 ms`** (~25k rows/s), `0` anomalies",
        ],
        [
          "**Thundering herd**",
          "`200` simultaneous cold clients (shared wave + 100-shape unique wave) during live writes",
          "**PASS**",
          "`< 240 MiB`",
          "Shared wave `877 ms` · unique wave `1,037 ms`; live p99 stayed `154 ms` (`5.7×` during storm)",
        ],
      ],
    },
    {
      type: "callout",
      variant: "tip",
      title: "Running on 512 MiB containers? Use --liftoff-only on Node 24",
      text: "When Node 24's V8 background compiler tiers up the `libpg-query` SQL parser WebAssembly module (`base_yyparse`), it can momentarily spike ~550 MiB of native compiler zone memory. Passing `node --liftoff-only src/cli.ts` (included by default in `deploy/fly.Dockerfile`) keeps WebAssembly on V8's fast baseline compiler and holds total container RSS flat at **~95–110 MiB**.",
    },
    {
      type: "heading",
      id: "reproduce-benchmarks",
      level: 2,
      text: "Reproduce these benchmarks yourself",
    },
    {
      type: "paragraph",
      text: "Every script in the repository's `bench/` directory uses open-loop arrival-rate scheduling (eliminating Coordinated Omission), tracks Postgres WAL lag via `pg_replication_slots`, and verifies 100% row-level convergence against Postgres after writes stop.",
    },
    {
      type: "code",
      language: "bash",
      filename: "terminal",
      code: `# 1. Local 512 MiB Docker head-to-head shootout vs. upstream Elixir Electric
docker compose -f bench/docker-compose.parity.yml up -d --build
DATABASE_URL="postgresql://postgres:password@127.0.0.1:5432/electric" \\
  npm run bench:parity -- --mode load --shapes 200 --clients 400 --rate 100 --duration 45

# 2. Automated find-the-cliff capacity runner (write | shapes | clients)
npm run bench:cliff -- --axis write
npm run bench:cliff -- --axis shapes --steps 500,1000,2500,5000 --rate 25
npm run bench:cliff -- --axis clients --transport sse --steps 250,500,1000,2500 --rate 25

# 3. 5-scenario production reliability & chaos suite
npm run bench:reliability -- --eval all

# 4. Ephemeral 2-VM Hetzner Cloud lab (~$0.05/run, auto-destroys both VMs)
HCLOUD_TOKEN=... npm run bench:hetzner -- --mode matrix --location ash
HCLOUD_TOKEN=... npm run bench:hetzner -- --mode reliability --location ash`,
    },
    {
      type: "heading",
      id: "avoid-proliferation",
      level: 2,
      text: "Production sizing & tuning tips",
    },
    {
      type: "paragraph",
      text: "Every distinct `(sql, params)` query or `(table, where, params)` shape creates its own server-side instance with its own initial Postgres snapshot and SQLite log. Scope subscriptions at coarse, stable boundaries so memory, disk, and snapshot load stay tiny:",
    },
    {
      type: "list",
      items: [
        "**Good boundaries**: per `user_id`, `org_id`, `workspace_id`, or `project_id`.",
        "**Avoid ephemeral subscriptions**: do not create a new query or shape on every search-box keystroke. Sync the workspace collection into TanStack DB once and filter/sort ephemeral UI state in memory with `useLiveQuery`.",
        "**Prefer `live_sse=true` for high-fan-out direct clients**: At 2,500 concurrent clients, SSE delivered **2.5× lower p99 latency** (`53 ms` vs `130 ms`) than HTTP/1.1 long-polling with zero extra re-poll overhead.",
        "**Prefer HTTP/1.1 or HTTP/2 long-poll behind a CDN**: Standard GET long-polls collapse across thousands of viewers at Cloudflare/Fastly/Varnish edge nodes; SSE streams bypass edge caching.",
      ],
    },
    {
      type: "heading",
      id: "live-query-ivm-optimizations",
      level: 2,
      text: "How the unified engine stays fast on 512 MiB RAM",
    },
    {
      type: "list",
      items: [
        "**Stateless fast-path**: Single-table shapes and `SELECT` queries without joins or aggregates bypass stateful IVM tables completely and route WAL changes directly.",
        "**Unified embedded SQLite WAL (`shapes.sqlite`)**: One SQLite database holds shape logs, handles, and DBSP operator state instead of thousands of per-shape files — enabling ~40 KB/shape total RSS and instant restarts.",
        "**O(1) algebraic aggregates & B-tree MIN/MAX**: `COUNT`, `SUM`, and `AVG` update in O(1); `MIN` and `MAX` maintain an O(log U) B-tree index; idle stateful queries hibernate and evict automatically when clients disconnect.",
        "**Non-blocking worker snapshots & compaction**: Initial Postgres snapshots stream in bounded 2,000-row batches on worker threads (`WorkerSnapshotProvider`) so heavy first-time loads never stall live WAL updates or SSE heartbeats, while background compaction bounds SQLite disk growth.",
      ],
    },
  ],
};
