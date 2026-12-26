# SSE capacity measurements

Run [SSE capacity](../.github/workflows/capacity.yml) from GitHub Actions or use
`gh workflow run capacity.yml --ref main` after merge. It runs Mondays at 06:23 UTC.
Use the **explore** checkbox or add `-f explore=true` to extend both ramps until a check fails or the final step passes. This can exhaust the test container.
Each Jog Max job starts a fresh Docker Compose project. The production Node image uses
SQLite on a Docker volume, one CPU, no extra swap, and either 512 or 256 MiB.
[The overlay](../bench/docker-compose.capacity.yml) uses [small-machine tuning](deploy-tuning.md)
with 256 or 160 MiB of V8 old space respectively. Postgres 17 and the Node load generator
share the runner outside those limits. This measures local HTTP without auth, TLS or a CDN.

| Ramp | Weekly steps | Extra exploration steps | Held constant |
| --- | --- | --- | --- |
| SSE subscriptions (512 MiB) | 100, 250, 500, 1,000, 2,500 | 5,000 | 50 target tx/s |
| SSE subscriptions (256 MiB) | 100, 250, 500 | 1,000, 2,500, 5,000 | 50 target tx/s |
| Target tx/s | 50, 100, 200, 400, 800, 1,600 | 2,400, 3,200 | 200 SSE subscriptions |

Each step seeds a new 10,000-row table on the same server and assigns subscriptions
round-robin to 100 tenant equality filters. After initial sync, open-loop writers run
for 30 seconds. Each transaction attempts three random statements (90% upserts, 10%
deletes, 20,000 possible IDs). Deletes can miss and updates can change tenant.
Report committed transactions per second. Multiplying by three gives statements,
not unique changed rows. A browser can hold many subscriptions.

A passing step requires all of the following.

- At least 95% of target throughput with no failed or dropped writes.
- Live non-delete latency samples and p99 at most 500 ms. Sync latency starts at the
  writer's commit acknowledgement, falling back to scheduled time when delivery wins
  the race. Scheduled latency includes writer queuing and Postgres.
- Every follower matches Postgres within the 60 s convergence window. No duplicate
  inserts, orphan changes, refetches, silent handle changes, network or HTTP errors.
- At least 24 one-second observations, all with the requested number of SSE readers
  and finite lag from the active parity slot. WAL lag peak at most 64 MiB and
  second-half slope at most 1 MiB/min. Inspect the timeline for sustained growth
  before citing a result. Sampling cannot detect every brief disconnect.

The first failed step stops that ramp and fails the weekly check. In exploration mode a later SLO miss is an expected result. Either mode fails if no step passes, a step crashes,
or Docker reports incorrect limits, a stopped server, OOM or restart. Download the
per-job artifact for the resolved stack, limits, server version, state, summary,
`capacity.json` (decision and thresholds) and `step-*.json` (raw load reports).
Raw load SLOs omit the additional capacity checks. The load report environment
describes the runner. Remote RSS is unavailable. When the runner exposes the kernel high-water
mark, the summary and `peak-bytes.txt` report peak memory charged to the server
container across the entire ramp. This includes file cache and startup. It cannot
identify which step peaked or how much anonymous memory was retained.

## Landing page review

Use successful jobs from repeated runs with the same server revision and configuration.
Check the first failing step for runner saturation and the passing timelines for
backlog. Choose a step reproduced across runs. Keep each axis separate and cite
the actual tx/s, p99 and subscription count from the same step. A highest passing
step is a tested point. It cannot establish a hard limit, long-term stability or
a user count.

For a website PR, retain a reviewed public excerpt of the measurements alongside
the methodology, date, revision and run IDs before private Actions artifacts expire.
Link the landing page to that evidence. Suggested format:

> In a 30-second test, a [memory] / 1 vCPU sync server kept [subscriptions] SSE
> subscriptions in sync across 100 tenant filters at [actual] committed tx/s.
> p99 sync latency was [latency] ms. Postgres ran separately.

No workflow publishes numbers to the website.

## Jog measurements · 2026-12-11

The [first run](https://github.com/slipstream-ts/slipstream/actions/runs/48897713708) (a28135f),
[extended run](https://github.com/slipstream-ts/slipstream/actions/runs/48898362681) (99a4f7b)
and [weekly rehearsal](https://github.com/slipstream-ts/slipstream/actions/runs/48898760577) (42b6975)
used server code from 1bb59e6. The runner and database shared the host with the capped
container. The table retains selected 30-second steps from the workload above.
All rows shown converged with zero recorded anomalies. The measurements describe
two separate workloads. The subscription ramp held writes at 50 target tx/s and the
write ramp held subscriptions at 200.

| Run | MiB | SSE | Target tx/s | Actual tx/s | Sync p50 / p99 ms | Scheduled p99 ms | WAL peak MiB / slope MiB/min | Result |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| first | 512 | 200 | 1600 | 1599.9 | 15 / 202 | 219 | 0.0885 / 0.0974 | Pass |
| first | 512 | 2500 | 50 | 49.99 | 3 / 15 | 18 | 0.0008 / 0.0022 | Pass |
| first | 256 | 200 | 1600 | 1599.54 | 37 / 190 | 202.5 | 0.0848 / 0.0658 | Pass |
| first | 256 | 500 | 50 | 50.0 | 1 / 10 | 55 | 0.0008 / 0 | Pass |
| second | 512 | 200 | 1600 | 1599.81 | 30 / 474 | 610.5 | 0.5289 / 0.015 | Pass |
| second | 512 | 200 | 2400 | 2399.47 | 2005 / 3547 | 3552.81 | 4.9092 / 10.7326 | Fail |
| second | 512 | 2500 | 50 | 50.0 | 2 / 9 | 14 | 0.0008 / -0.0011 | Pass |
| second | 256 | 200 | 1600 | 1599.28 | 13 / 62 | 65.62 | 0.0194 / 0.0173 | Pass |
| second | 256 | 200 | 2400 | 2399.39 | 634 / 2122 | 2124.86 | 2.9475 / 9.2147 | Fail |
| second | 256 | 500 | 50 | 50 | 1 / 3 | 5 | 0 / 0 | Pass |
| second | 256 | 1000 | 50 | 50 | 2 / 19 | 75 | 0.0008 / -0.0011 | Pass |
| weekly | 512 | 200 | 1600 | 1599.91 | 30 / 95 | 104.25 | 0.0508 / 0.0077 | Pass |
| weekly | 512 | 2500 | 50 | 50 | 3 / 12 | 15 | 0 / 0 | Pass |
| weekly | 256 | 200 | 1600 | 1599.9 | 26 / 118 | 124.25 | 0.0627 / 0.0805 | Pass |
| weekly | 256 | 500 | 50 | 49.99 | 1 / 6 | 9 | 0 / 0 | Pass |

Both exploratory runs ended in failed subscription jobs. At 512 MiB the server
was OOM-killed during initial sync at 5,000 both times. At 256 MiB the first run
timed out at 1,000 with the server still running. The second passed 1,000 and
was OOM-killed at 2,500. These steps have no steady-state measurements.
At 2,400 target tx/s both servers exceeded the latency and WAL slope thresholds.

The strongest candidate for a reviewed landing-page example is the weekly
512 MiB subscription step. All three trials passed 2,500 subscriptions with
9–15 ms sync p99 at about 50 committed tx/s. Keep the 1,600 tx/s workload
separate. Its 512 MiB sync p99 ranged from 95 to 474 ms.
