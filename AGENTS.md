# AGENTS.md

`electric-ts` is a zero-runtime-dependency TypeScript/Node 24+ (and Bun) re-implementation of ElectricSQL's v1 HTTP Shape Sync Engine (`WattsBros/electric-ts`).

## Product Direction & Non-Negotiables
- **Performance parity** with upstream Elixir ElectricSQL on **as small a machine as possible** (low RAM/CPU footprint, cheap single-node VPS / tiny containers).
- **Pure Node direct run** — zero external runtime dependencies (`package.json` `dependencies` stays empty), no build step, and no required Docker or reverse-proxy sidecar to run.
- **Zero-downtime deploys** — preserve SQLite shape state/handles/offsets across restarts so clients resume cleanly without `409 must-refetch` storms.
- **Planned surfaces**: built-in dashboard, provider-specific entrypoints, and deployment scripts.

## Multi-Agent Coordination (Ian & Alec)
Both Ian and Alec run background agents on this repo. Use GitHub as the shared coordination bus:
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
- **Runtimes**: Node 24+ is the default everywhere (`npm start`, deploy configs, shebangs, docs). Bun 1.4+ is opt-in (`npm run start:bun`, `npm run deploy:fly -- --runtime bun`) and runs the same code through its Node compatibility layer, so changes must pass both `npm test` and `npm run test:bun`. Avoid Bun-only code paths (`Bun.serve`, `bun:sqlite`): on Bun 1.4 they measured no latency or throughput gain over the shared `node:http` + `node:sqlite` path, and a second HTTP or storage path has to re-implement every server feature. Don't add `engines.bun` or a Bun lockfile to `package.json`: Railway's builder treats either as "this is a Bun project" and switches the default deploy away from Node.
- **Per-shape fault isolation**: Shape-level failures during `applyTransaction` must go through `isolateShapeError` (`src/engine/shape-manager.ts`) so one broken shape becomes `409 must-refetch` instead of taking down the WAL replication loop.
- **Postgres wire & replication**: `src/pg/wire.ts` speaks raw Postgres v3 TCP + wire-level `SSLRequest`/`node:tls` upgrade. `PublicationManager` upgrades subscribed tables to `REPLICA IDENTITY FULL` under `LOCK TABLE ... IN SHARE MODE`.
- **Silent test skips**: Live Postgres tests (`test/live-postgres.test.ts` and section 4 of `test/production-hardening.test.ts`) automatically skip when Postgres isn't reachable on `127.0.0.1:5432` — check test output so you know whether live PG actually ran. Note also that `test/stress.test.ts` and `scripts/run-upstream-vitest.ts` default to `:memory:` SQLite, so benchmark disk persistence explicitly when touching `src/storage/sqlite.ts`.

## Verification
```bash
npm run typecheck      # Strict tsc --noEmit
npm test               # Node 24 native runner (node --test)
npm run test:bun       # Run when changing runtime/SQLite/socket/TLS code
npm run test:upstream  # Requires local Postgres 17 + UPSTREAM_CLIENT_DIR
npm run test:upstream:bun  # Same suite against a server running on Bun
```
