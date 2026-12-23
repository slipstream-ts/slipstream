---
name: perf-bench
description: Run, interpret, and hill-climb slipstream-ts performance, 512MB Elixir Electric parity shootouts, capacity cliff tests, edge-case evals, and multi-day soak/CDN tests across Jog, Railway/Fly, and Hetzner. Use when benchmarking PRs, investigating throughput/latency/memory bottlenecks, comparing against upstream Elixir Electric, or verifying CDN request collapsing.
---

# `slipstream-ts` Performance Benchmarking & Hill-Climbing

## Where to Run What

| Goal | Where to Run | Command |
| :--- | :--- | :--- |
| **Daily microbench / PR A/B** | Local or Jog CI (`extended-tests.yml`) | `npm run bench:ab -- --base origin/main --head HEAD` |
| **512 MB / 1 vCPU Elixir Electric parity & cliff** | **Jog (`jog-max`)** — default, <\$0.01/run, zero ops | `gh workflow run perf-parity.yml --ref main -f mode=load -f runner=jog-max` |
| **Multi-day saturation soak & live CDN collapse** | **1 always-on Railway (or Fly) box** + **Cloudflare Free** | `DATABASE_URL=... npm run load -- --target-url https://... --duration 86400 --check` |
| **5k–25k concurrent socket fan-out** | **2-VM split** (LoadGen VM ≠ SUT VM via `bench/hetzner-lab.ts` or Fly 6PN) | `HCLOUD_TOKEN=... npm run bench:hetzner -- --mode cliff --axis clients` |

Do **not** run compute benchmarks on Cloudflare Workers/Containers/Durable Objects (ephemeral disk, scale-to-zero billing, opaque throttling). Put **Cloudflare Free CDN** *in front* of an always-on persistent-disk host (Railway, Fly, or VPS) only for `edge.cdn_collapse`.

---

## Core Suites (`bench/`)

### 1. Trigger 512 MB Elixir Parity or Cliff on Jog (No Local Docker/PG Needed)
```bash
# Head-to-head load shootout (slipstream-ts :3001 vs electricsql/electric:latest :3002, both capped 512m / 1 vCPU)
gh workflow run perf-parity.yml --ref main -f mode=load -f runner=jog-max -f shapes=200 -f clients=400 -f rate=100 -f duration=45

# Automated "Find-the-Cliff" ceiling (ramps until SLO breaks: write, shapes, or clients)
gh workflow run perf-parity.yml --ref main -f mode=cliff -f axis=write -f runner=jog-max

# Production edge evals (bulk-tx, herd, restart, cdn)
gh workflow run perf-parity.yml --ref main -f mode=edge -f runner=jog-max
```

### 2. Run Locally or Against Any Remote Host (`--target-url`)
All suites accept `--target-url <url>`, `--slot <name>`, `--transport h1|h2|sse`, and repeatable `--header "Key: Val"`:
```bash
# Open-loop load / soak test (eliminates Coordinated Omission + polls PG WAL lag)
npm run load -- --target-url https://your-host.example --slot slipstream_slot_default --transport h2 --duration 300 --check

# Step-ramp capacity cliff finder (emits single scalar ceiling for hill-climbing)
npm run bench:cliff -- --axis write --max-p99-ms 500 --max-rss-mb 420
npm run bench:cliff -- --axis shapes --max-rss-mb 420
npm run bench:cliff -- --axis clients --transport sse --max-rss-mb 420

# Edge-case evals
npm run bench:edge -- --eval bulk-tx --sizes 10000,50000          # single-tx backfill OOM & WAL drain
npm run bench:edge -- --eval herd --clients 200                   # cold-start storm during live writes
npm run bench:edge -- --eval restart --clients 100                # SIGTERM & SIGKILL (0 409s goal)
npm run bench:edge -- --eval cdn --target-url https://cf.example  # request collapsing + auth-bypass check
```

---

## Non-Obvious Measurement Rules

1. **Always separate PG write latency from sync latency (open-loop):** `bench/load.ts` uses an open-loop multi-connection `PgWriterPool` (`bench/eval-lib.ts`) recording `commitMs` locally so cross-VM clock skew and Coordinated Omission never distort `syncLatencyMs` (`clientRecvMs - commitMs`).
2. **Watch Postgres WAL lag slope, not just client p99:** If `pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)` grows steadily (`walLagGrowthMbPerMin > 0`), the engine is past its saturation knee even if client p99 looks okay temporarily.
3. **Judge memory leaks on Linux `RssAnon`, OOMs on cgroup peak:** Total RSS grows legitimately with SQLite `mmap`; use `RssAnon` slope for leak detection and hard `--memory=512m --memory-swap=512m` for OOM ceilings.
4. **CDN + Auth gotcha:** Sending `Authorization: Bearer ...` directly to `/v1/shape` causes Cloudflare, Railway, and Render to `BYPASS` cache (0% collapsing). Always verify shared-shape CDN offloading with `bench:edge -- --eval cdn` (which tests clean vs. `Authorization` passes and forwards `electric-cursor`).

---

## Hill-Climbing Loop

1. Capture baseline (`bench:ab` for micro/SQLite changes, or `perf-parity.yml` on `jog-max` for E2E/Elixir parity).
2. Change **one** subsystem at a time; keep all `AGENTS.md` protocol invariants intact.
3. Verify `npm run typecheck`, `npm test`, and `npm run test:bun`.
4. Re-measure with `bench:ab` (or `perf-parity.yml`) — keep only if median improves beyond noise (`compare.ts`) **and** all SLO gates pass (100% convergence, 0 anomalies, non-growing WAL lag, flat `RssAnon`).
5. Paste the before/after Markdown table in the PR description.
