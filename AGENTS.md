# AGENTS.md

Slipstream implements ElectricSQL's v1 HTTP Shape Sync Engine in TypeScript for Node 24+ and Bun (`slipstream-ts/slipstream`).

## Product Direction & Non-Negotiables
- **Performance parity** with upstream Elixir ElectricSQL on **as small a machine as possible** (low RAM/CPU footprint, cheap single-node VPS / tiny containers).
- **Direct execution** — after installing dependencies, run the TypeScript source on Node 24+ or Bun without a separate build step, Docker, or a reverse proxy.
- **Zero-downtime deploys** — preserve SQLite shape state/handles/offsets across restarts so clients resume cleanly without `409 must-refetch` storms.
- **Planned surfaces**: built-in dashboard, provider-specific entrypoints, and deployment scripts.

## Multi-Agent Coordination (Ian & Alec)
Both Ian and Alec run background agents on this repo.
- **Human & async communication**: Slack **`#ian-alec`** is the main line of communication between Ian and Alec (use it to flag decisions, share issues/PRs, or resolve blockers).
- **Code & task coordination (GitHub)**:
  1. **Preflight**: Run `git fetch origin`, `gh pr list`, and `gh issue list` before starting. Avoid modifying hot files (`src/storage/sqlite.ts`, `src/engine/shape-manager.ts`, `src/http/handler.ts`, `src/pg/wire.ts`) already being edited in an open PR unless coordinated on that PR.
  2. **Branch & lock**: Work on prefixed branches (`ian/<topic>`, `alec/<topic>`) — don't push directly to `main`. Claim tasks via a GitHub Issue or open a **Draft PR** early listing the files you plan to touch.
  3. **Handoffs**: Put context, caveats, and before/after benchmarks in the PR description/comments. Don't append to `COMMIT.md` on feature PRs (causes merge conflicts across concurrent agents).

## Non-Obvious Invariants & Gotchas
- **Upstream `@electric-sql/client` protocol quirks (699/699 tests depend on these)**:
  - Canonical row keys use `"schema"."table"/"pk1"/"pk2"` (`src/engine/key.ts`).
  - `offset=-1` responses must **never** include `electric-up-to-date` (`src/http/handler.ts`).
  - `snapshot-end` aligns at `Math.max(0, opIdx - 1)` so 0-row and 1-row snapshots both land on `0_0`.
  - `live_sse=true` must only send `: keep-alive` on idle heartbeat intervals (never eagerly on stream open), and `global_last_seen_lsn` must stay monotonic across multi-op transactions.
  - Any mutation or compaction of stored log entries must invalidate cached `rawJson` in `MemoryShapeLogStore`.
- **Single-threaded event loop**: `node:sqlite` (`DatabaseSync` in `src/storage/sqlite.ts`) is synchronous. Avoid unbounded full-table scans, unnecessary `JSON.parse`/`JSON.stringify` round-trips, or heavy work on the main thread that stalls WAL ingestion or live SSE/long-poll connections. Heavy Postgres snapshot queries belong in `WorkerSnapshotProvider` (`src/pg/snapshot-worker.ts`).
- **Per-shape fault isolation**: Shape- and query-level failures during `applyTransaction` must go through `isolateQueryError` (`src/live/live-query-manager.ts`) so one broken shape becomes `409 must-refetch` instead of taking down the WAL replication loop. That includes the shared join pass, which evaluates client-written conditions and join keys for every changed row of a shared table: a failure there drops that shared join and its queries (`dropFailedSharedJoin`), never the commit (#321). An error that leaves `applyTransaction` makes Postgres resend the same commit for ever.
- **Postgres wire & replication**: `src/pg/wire.ts` speaks raw Postgres v3 TCP + wire-level `SSLRequest`/`node:tls` upgrade. `PublicationManager` upgrades subscribed tables to `REPLICA IDENTITY FULL` under `LOCK TABLE ... IN SHARE MODE`, always with a short `lock_timeout` (a waiting lock request queues the application's own queries on that table): a timeout rolls back, backs the table off and answers `503 Retry-After` (#103).
- **Live Postgres tests**: `npm test`, `test:fast` and `test:bun` start throwaway Postgres servers of their own, so live tests always run there. Only `npm run test:shared` and a bare `node --test` can skip them. In a new test, get the address from `test/live-pg.ts` (`LIVE_PG_URL`, `probeLivePostgres()`), never from a fixed port. Note also that `test/stress.test.ts` and `scripts/run-upstream-vitest.ts` default to `:memory:` SQLite, so benchmark disk persistence explicitly when touching `src/storage/sqlite.ts`.

## Releases
- **Merging a new `version` in `package.json` to `main` releases it**: `.github/workflows/publish.yml` publishes `slipstream-ts` to npm and creates the `v…` tag and GitHub release. npm never accepts the same version twice, so change `version` only in a PR meant as a release, and only when Ian or Alec asks for one.
- Bump with `npm version minor --no-git-tag-version` (every release is a minor version for now, with no alpha suffix). Don't run `npm publish` or create tags or releases by hand.
- After the merge, check that the workflow passed and that `npm view slipstream-ts dist-tags` shows the new version as `latest`. Setup and re-runs: see `CONTRIBUTING.md`.

## Verification
```bash
npm run typecheck      # Strict tsc --noEmit
npm run test:fast      # The quick test files, in seconds: after every edit
npm test -- where auth # Files whose name contains a word (add --repeat=20 to look for flakiness)
npm run smoke          # Real server and client end to end, in about 2 s (--keep leaves it running)
npm run mutate         # Plants small bugs in your changed src/ lines and lists those no quick test notices (about 1 min)
npm run check          # Before pushing, the same checks as CI: types, dashboard bundle, smoke, Node and Bun suites (3-4 min)
npm run test:upstream  # Upstream client suite. Requires local Postgres 17 + UPSTREAM_CLIENT_DIR
```
The suites (`scripts/test.ts`) run files in parallel, one private Postgres per worker, slowest first by `test/timings.json`. Refresh that file with `npm test -- --update-timings` when a file's time changes a lot.

For performance benchmarking, 512 MB Elixir Electric parity shootouts on Jog (`perf-parity.yml`), capacity cliffs, edge evals, and soak/CDN testing, load the repo skill `.agents/skills/perf-bench/SKILL.md`.
