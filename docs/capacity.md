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
describes the runner. Remote RSS is unavailable.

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
