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
npm run load -- --shapes 2000 --clients 1000 --rate 300 --out bench-results/load.json
```

Runs electric-ts as a child process with a 20k-row table, attaches `--clients` HTTP clients to
`WHERE tenant = k` shapes (several clients per shape), and commits `--rate` tx/s of upserts and
deletes. Reports initial-sync time, delivered changes/s, commit-to-client latency percentiles,
server RSS over time, protocol anomalies (duplicates, orphan updates/deletes, refetches) and
whether every client converged to exactly what Postgres holds.

`--check` fails on: any client not converging, any anomaly, p99 above `--max-p99-ms` (2000), or
anonymous memory (`RssAnon`, which excludes SQLite's growing mmap of its database file) growing
faster than `--max-rss-growth-mb-per-min` (10) over the second half of runs ≥ 2 minutes.
