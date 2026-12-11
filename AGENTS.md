# AGENTS.md

`electric-ts` is a zero-runtime-dependency TypeScript/Node 24+ (and Bun) re-implementation of ElectricSQL's v1 HTTP Shape Sync Engine (`WattsBros/electric-ts`).

## Product Direction & Non-Negotiables
- **Performance parity** with upstream Elixir ElectricSQL on **as small a machine as possible** (low RAM/CPU footprint, cheap single-node VPS / tiny containers).
- **Pure Node direct run** — zero external runtime dependencies (`package.json` `dependencies` stays empty), no build step, and no required Docker or reverse-proxy sidecar to run.
- **Zero-downtime deploys** — preserve SQLite shape state/handles/offsets across restarts so clients resume cleanly without `409 must-refetch` storms.
- **Planned surfaces**: built-in dashboard, provider-specific entrypoints, and deployment scripts.

## Multi-Agent Coordination (Ian & Alec)
Both Ian and Alec run background agents on this repo.
- **Human & async communication**: Slack **`#ian-alec`** is the main line of communication between Ian and Alec (use it to flag decisions, share issues/PRs, or resolve blockers).
- **Code & task coordination (GitHub)**:
  1. **Preflight**: Run `git fetch origin`, `gh pr list`, and `gh issue list` before starting. Avoid modifying hot files (`src/storage/sqlite.ts`, `src/engine/shape-manager.ts`, `src/http/handler.ts`, `src/pg/wire.ts`) already being edited in an open PR unless coordinated on that PR.
  2. **Branch & lock**: Work on prefixed branches (`ian/<topic>`, `alec/<topic>`) — don't push directly to `main`. Claim tasks via a GitHub Issue or open a **Draft PR** early listing the files you plan to touch.
  3. **Handoffs**: Put context, caveats, and before/after benchmarks in the PR description/comments. Don't append to `COMMIT.md` on feature PRs (causes merge conflicts across concurrent agents).

## Merging
A PR merges without human review when **all** of these hold:
1. **Required checks are green** on the latest commit: the `CI` workflow's `Typecheck & Test (Node 24 + Bun + Postgres 17)` and `Performance gate (stored baselines)` jobs. Never skip a test or loosen a limit to get green; a test that only fails sometimes gets an issue, not a skip.
2. **The branch is up to date with `main`** (rebased or merged) and the checks ran on that commit, so two green PRs can't combine into a red `main`.
3. **No unresolved review findings** marked blocking.

A human (Ian or Alec) reviews before merge when the PR:
- changes `test/perf/baselines.json` (it accepts a higher cost: say which metric moved and why in the PR),
- adds or removes a `knownGap(...)`, or changes a limit in `test/perf/`,
- changes this file's invariants, `.github/workflows/`, or a hot file listed above.

Until branch protection is on, these rules are enforced by agents following this file: don't merge a PR, yours or anyone's, that fails them.

## Non-Obvious Invariants & Gotchas
- **Upstream `@electric-sql/client` protocol quirks (699/699 tests depend on these)**:
  - Canonical row keys use `"schema"."table"/"pk1"/"pk2"` (`src/engine/key.ts`).
  - `offset=-1` responses must **never** include `electric-up-to-date` (`src/http/handler.ts`).
  - `snapshot-end` aligns at `Math.max(0, opIdx - 1)` so 0-row and 1-row snapshots both land on `0_0`.
  - `live_sse=true` must only send `: keep-alive` on idle heartbeat intervals (never eagerly on stream open), and `global_last_seen_lsn` must stay monotonic across multi-op transactions.
  - Any mutation or compaction of stored log entries must invalidate cached `rawJson` in `MemoryShapeLogStore`.
- **Single-threaded event loop**: `node:sqlite` (`DatabaseSync` in `src/storage/sqlite.ts`) is synchronous. Avoid unbounded full-table scans, unnecessary `JSON.parse`/`JSON.stringify` round-trips, or heavy work on the main thread that stalls WAL ingestion or live SSE/long-poll connections. Heavy Postgres snapshot queries belong in `WorkerSnapshotProvider` (`src/pg/snapshot-worker.ts`).
- **Per-shape fault isolation**: Shape-level failures during `applyTransaction` must go through `isolateShapeError` (`src/engine/shape-manager.ts`) so one broken shape becomes `409 must-refetch` instead of taking down the WAL replication loop.
- **Postgres wire & replication**: `src/pg/wire.ts` speaks raw Postgres v3 TCP + wire-level `SSLRequest`/`node:tls` upgrade. `PublicationManager` upgrades subscribed tables to `REPLICA IDENTITY FULL` under `LOCK TABLE ... IN SHARE MODE`.
- **Silent test skips**: Live Postgres tests (`test/live-postgres.test.ts` and section 4 of `test/production-hardening.test.ts`) automatically skip when Postgres isn't reachable on `127.0.0.1:5432` — check test output so you know whether live PG actually ran, or set `ELECTRIC_TEST_REQUIRE_PG=1` to make them fail instead. CI sets it and fails on any skipped test. Note also that `test/stress.test.ts` and `scripts/run-upstream-vitest.ts` default to `:memory:` SQLite, so benchmark disk persistence explicitly when touching `src/storage/sqlite.ts`.

## Verification
```bash
npm run typecheck      # Strict tsc --noEmit
npm test               # Node 24 native runner (node --test)
npm run test:bun       # Run when changing runtime/SQLite/socket/TLS code
npm run test:perf      # Perf gate (~5 min, live PG): blocks cost regressions vs test/perf/baselines.json
npm run test:upstream  # Requires local Postgres 17 + UPSTREAM_CLIENT_DIR
```
If a change makes something more expensive on purpose, run `npm run perf:update` and commit `test/perf/baselines.json`; see `test/perf/README.md`.
For performance benchmarking, 512 MB Elixir Electric parity shootouts on Jog (`perf-parity.yml`), capacity cliffs, edge evals, and soak/CDN testing, load the repo skill `.agents/skills/perf-bench/SKILL.md`.
