# Benchmarks

```bash
npm run bench                         # all scenarios, 5 samples each, markdown table
npm run bench -- --quick              # smaller workloads, 3 samples (~30s)
npm run bench -- --filter 'wal|http'  # regex on scenario names
npm run bench -- --out bench-results/x.json --label my-change
npm run bench -- --list

# Before/after for a PR, on the same machine, interleaved A/B/B/A to cancel drift:
npm run bench:ab -- --base origin/main --head HEAD --filter wal
npm run bench:compare -- bench-results/base.json bench-results/head.json
```

How numbers stay comparable:

- **Fresh process per sample** (`worker.ts`), plus one discarded warm-up sample per scenario.
- **Same bench code, different `src/`**: `--src <checkout>/src` (and `ab.ts`, which makes git
  worktrees) run this checkout's scenarios against any revision, so a scenario change never
  shows up as a "regression".
- **Noise-aware comparison**: a metric only counts as changed when the median moves by more
  than max(5%, 3 × the robust noise of both runs) and the sample ranges don't overlap.
- **Environment fingerprint** in every JSON report (runtime, CPU, cores, RAM, git SHA, Postgres
  version); `compare.ts` warns when two reports come from different machines.

| Scenario | PG | Measures |
| --- | --- | --- |
| `where.eval` | | WHERE compile and evaluate throughput |
| `pgoutput.decode` | | pgoutput frame decode, msgs/s and MB/s |
| `wal.fanout_sqlite` | | WAL ingest into on-disk SQLite, 1000 tenant shapes, 20 per tx (#5 workload) |
| `wal.broadcast_sqlite` | | WAL ingest, every tx hits 200 unfiltered shapes |
| `http.initial_sync` | | 20k-row shape over the HTTP handler, cold (snapshot) and warm (from log) |
| `mem.many_shapes` | | RSS / heap per shape, shape creation rate (#6) |
| `pg.e2e_latency` | ✓ | Postgres commit to 20 live long-poll clients: p50/p95/p99 ms, server RSS |
| `pg.initial_snapshot` | ✓ | First sync of a 100k-row table through a real server process |

Long-running load / soak tests with many shapes and clients live in `load.ts` (see below).

## Load and soak (`load.ts`, needs Postgres)

```bash
npm run load                                    # 60s: 200 shapes, 400 clients, 100 tx/s × 3 rows
npm run load -- --duration 1800 --check         # 30-minute soak; exit 1 on leaks / errors
npm run load -- --shapes 2000 --clients 1000 --rate 300 --transport sse --out bench-results/load.json
npm run load -- --target-url http://10.0.0.2:3000 --slot slipstream_slot_default --transport h2
```

Runs against either a locally spawned `slipstream-ts` child process or any external `--target-url`
(separate 512 MB VM, upstream Elixir Electric, or a CDN URL). Uses an **open-loop multi-connection
writer pool** (eliminates Coordinated Omission), separates Postgres commit time from commit-to-client
sync latency, samples Postgres `pg_replication_slots` WAL lag every second, supports `h1`, `h2`,
and `sse` transports (forwarding `electric-cursor` for CDN collapsing) plus custom `--header` auth
headers, and checks convergence against Postgres.

`--check` fails on: writer errors or throughput shortfall, any client not converging, any protocol
anomaly, sync p99 above `--max-p99-ms`, WAL lag above `--max-wal-lag-mb` or growing faster than
`--max-wal-lag-growth-mb-per-min`, peak RSS above `--max-rss-mb`, or anonymous memory (`RssAnon`)
growing faster than `--max-rss-growth-mb-per-min` over the second half of runs ≥ 2 minutes.

## Find-the-Cliff capacity ceilings (`cliff.ts`, needs Postgres)

Ramps one axis step-by-step until an SLO breaks, outputting a single scalar ceiling for hill-climbing:

```bash
npm run bench:cliff -- --axis write                     # max sustainable tx/s & rows/s
npm run bench:cliff -- --axis shapes --max-rss-mb 420   # max active shapes inside 512 MB cap
npm run bench:cliff -- --axis clients --transport sse   # max concurrent live clients
npm run bench:cliff -- --axis write --target-url http://127.0.0.1:3002 --label elixir
```

## Head-to-head 512 MB Parity Shootout vs. Elixir Electric (`parity.ts`)

Runs the identical workload against `slipstream-ts` and `electricsql/electric:latest` under identical
`512 MB / 1 vCPU` (swap disabled) Docker cgroup caps:

```bash
docker compose -f bench/docker-compose.parity.yml up -d --build
DATABASE_URL="postgresql://postgres:password@127.0.0.1:5432/electric" \
  npm run bench:parity -- --mode load --out bench-results/parity.json
DATABASE_URL="postgresql://postgres:password@127.0.0.1:5432/electric" \
  npm run bench:parity -- --mode cliff --axis write --out bench-results/parity-cliff.json
docker compose -f bench/docker-compose.parity.yml down -v
```

## Ephemeral 2-VM Hetzner Performance Lab (`hetzner-lab.ts`)

Spins up two Hetzner VMs in a private VPC (`10.10.0.0/16`) — a tiny SUT VM running 512 MB / 1 vCPU
`slipstream-ts` + `electricsql/electric:latest` containers and a beefy 8-vCPU LoadGen/Postgres 17 VM —
runs the suite, downloads results to `bench-results/hetzner`, and auto-destroys both VMs in `finally`:

```bash
npm run bench:hetzner -- --dry-run                                        # preview specs & cost ($0)
HCLOUD_TOKEN=... npm run bench:hetzner -- --mode parity --location fsn1   # ~$0.04/hr (~$0.05/run)
HCLOUD_TOKEN=... npm run bench:hetzner -- --mode all --branch main        # parity + cliff + edge
```

## Production Edge-Case & CDN Collapse Evals (`edge-evals.ts`, needs Postgres)

```bash
npm run bench:edge -- --eval bulk-tx --sizes 10000,50000    # single-tx backfill OOM & WAL drain
npm run bench:edge -- --eval herd --clients 200             # simultaneous cold-start storm
npm run bench:edge -- --eval restart --clients 100          # SIGTERM & SIGKILL (0 409s goal)
npm run bench:edge -- --eval cdn --clients 200              # request collapsing + auth-bypass audit
npm run bench:edge -- --eval cdn --target-url https://your-cf-domain.example --clients 200
```

### Long-running SSE churn

Use a disposable Postgres database with logical replication and the same DATABASE_URL as the other live benchmarks. Run from the repository root. The CLI runs in a separate process with its own on-disk SQLite, slot and publication. The generator shares the host. Use a dedicated machine for a soak and apply resource limits to the server separately when drawing capacity conclusions.

```sh
npm run --silent bench:churn -- --seconds 86400 > churn.jsonl
npm run --silent bench:churn -- --seconds 259200 --restart 21600 > churn-72h.jsonl
# Quick local smoke, with a shorter grace window and deliberately small quota
SLIPSTREAM_LIVE_QUERY_GRACE_MS=2000 npm run --silent bench:churn -- --seconds 60 --restart 25 --interval 500 --wave 4 --cap 40
```

One persistent SSE follower and eight new filtered shapes every five seconds by default. One committed update per wave changes both fixture rows. The generator waits for all followers to converge before disconnecting the new clients. The default cap is 512 queries with a five-second grace period. Every six hours the server restarts on the same port and database. Use `--src /path/to/checkout/src` to exercise a different build. Stop with SIGINT or SIGTERM to finish the current wave and clean up.

Each JSON line records a wave. Check for a plateau in Linux anonymous RSS (null on macOS), SQLite plus WAL and SHM bytes, Postgres slot lag, new-client admission time and delivery after the write acknowledgement. Compare within each restart interval. Admission includes reboot time on restart waves. Persistent retries are cumulative, fresh errors apply to that wave. The 10 ms polling interval limits timing precision. A 30-second admission or delivery timeout, invalid active slot, unexpected handle replacement, refetch or row anomaly fails the run. Review resource trends and retry counts separately. This closed-loop fixture measures retention and recovery. Use bench:load for open-loop throughput.

## Current-row sharing experiment

`node --liftoff-only bench/overlap.ts 50 1024 1000 6` (or `bun bench/overlap.ts 50 1024 1000 6`)
creates a disposable SQLite store. Arguments are the percentage of each result common to
all shapes, ASCII body bytes, rows per shape, and number of distinct shape filters.
The rest of each result is private. A mock snapshot and one update per row populate the
real engine. Use 0 and 100 for disjoint and fully overlapping results.

After shutdown, the benchmark replaces only current rows with exact shared payloads
and per-handle memberships in the disposable file. It verifies every reconstructed row.
`baseline` and `shared` are whole database bytes after vacuum and WAL truncation.
Positive `savedPercent` means less disk space. The two read timings cover one shuffled
pass over all memberships returning serialized JSON, median of five warm passes.
The baseline runs first. This experiment excludes the cost of keeping the alternative
layout current under writes, reference cleanup, and changes in WAL size. It does not
modify a running server or accept an existing database path.
