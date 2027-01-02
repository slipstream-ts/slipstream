# Performance gate

Tests that fail a pull request when the server gets more expensive. They complement the
benchmarks in `bench/`: a benchmark tells you how fast something is on one machine, the
gate tells you that a cost went up, on any machine, with a number a reviewer can read.

```sh
npm run test:perf        # about 4 minutes, needs Postgres (see test/live-pg.ts)
npm run perf:update      # accept the current costs: rewrites baselines.json (3 passes)
PERF_STRICT=1 npm run test:perf   # known gaps fail instead of being reported as todo
```

Like the security suite, each file starts the real server (`src/cli.ts`) as a child
process and drives it over HTTP. Nothing is imported from `src/` except the Postgres
client used for setup, so the gate survives internal rewrites.

## What is measured

`PerfTarget.measure()` runs a workload against the server and reports what it cost:

| Cost | How | Kind |
| --- | --- | --- |
| Statements sent to Postgres | A counting proxy (`pg-proxy.ts`) sits between the server and Postgres. | Exact. The same on every machine; any increase fails. |
| CPU time of the server | `/proc/<pid>/stat`, all threads. Does not grow while the server waits. | Budget, after machine calibration. |
| Memory | Resident set: peak during the workload and growth once it has gone quiet. | Budget; a fixed ceiling for memory per shape, which moves too much with garbage-collection timing for a baseline. |
| Disk | Growth of the storage directory. | Budget. |
| Stall | Slowest `/v1/health` answer while the workload runs: how long everyone else waited. | Fixed limit. |

| File | Covers |
| --- | --- |
| `shapes.perf.ts` | First sync of 20,000 rows, repeat sync, 50 filtered shapes, 2,000 transactions through the WAL, 200 live clients, 1,000 parked long-polls. |
| `live-query.perf.ts` | `/v1/query`: first answer for a filter, a join and an aggregate, repeats, and keeping all three current through 1,000 changes. Also 450 clients each following a live query of their own while 150 more arrive: the limit of 512 per caller identity must not cost the first 450 their queries. |
| `sustained.perf.ts` | The chaos soak's workload, measured twice: once with 120 long-polling clients and once with 120 clients on streaming (`live_sse`) responses, which are served by different code. 43 shapes on one table, a writer that inserts, moves and updates rows. CPU per transaction at 100 writes a second (1000 divided by it is what one core carries), delivery lag, a throughput floor for a burst (500 transactions a second end to end), and what a crash and a deploy cost under load: statements, time to healthy, time until every client is current, and no client told to refetch. |
| `live-sustained.perf.ts` | The same load against `/v1/query`: 43 live queries (40 filters, a join, two aggregates) followed by 120 clients, half long-polling and half streaming, while a writer inserts, moves, updates and deletes rows and now and then moves a whole group in or out of the join. Each client keeps the answer it was sent, the way an application does, and after every phase each answer is compared with what Postgres returns for the query. Phases: 100 transactions a second (CPU per transaction, lag, no statements), a burst of 1,500, a deploy and a crash under load (statements, time until every client is current, no client starting over), and a crash while a 5,000-row transaction is being applied. |
| `https.perf.ts` | The server's own HTTPS port, which no other file touches. A new connection with a full TLS handshake (server CPU, and that a returning client can resume its session on TLS 1.2 and 1.3), a 20,000-row read over plain HTTP, TLS and HTTP/2 (ratio limits, no baseline), 100 transactions a second with 120 long-polls multiplexed on one HTTP/2 connection as a browser tab does, a deploy and a crash under that load, and the same load with 120 clients on HTTP/1.1 over TLS. The client transports are in `transports.ts`. |
| `large-tx.perf.ts` | One very large transaction (a backfill, a migration) on a table with one small shape: 300,000 rows that no shape wants (CPU per row, no statements, nothing on disk, and how much memory it takes), 100,000 rows that the shape wants (CPU and disk per row, and how long other requests wait), and a transaction of 1.5 million rows against a server with a 256 MiB heap, which must neither end the process nor end it again after each restart. |
| `wal-retention.perf.ts` | What the replication slot makes Postgres keep, in bytes of WAL behind the slot's confirmed position: after a change to a synced table (confirmed at once), after 45 MB of WAL from a table nobody syncs while the synced table is idle (must be confirmed within one status report, also after a restart), and a 90 MB backlog written while the server was down (time until the next change arrives). |
| `pg-connections.perf.ts` | How many connections the server holds to Postgres, counted by the proxy: 300 new shapes at once, 300 new live queries at once (clients told to retry do so), 300 clients waiting on long-polls and then all answered by one write. Never more than a handful (5 measured, limit 12), every client is served, and none is left open afterwards. |
| `many-tables.perf.ts` | 150 tables on one server, and tables that come and go. The first shape on every table at once (statements per table no more than for one table alone, a handful of connections), one transaction across all tables reaching every client without a statement, a restart that does not depend on the number of tables. The publication follows the shapes: a table leaves it with its last shape (Postgres then sends nothing for it), comes back whole, and a table whose last shape is deleted while a new one is created keeps sending changes. |
| `subquery.perf.ts` | Shapes that filter by a subquery on a second table (`parent IN (SELECT id FROM parents WHERE owner = 7 AND active)`), the one kind of shape whose upkeep reads from Postgres again. 2,000 parents, 50 owners, 50 shapes: what creating them costs, that writes to the children, parent changes no filter looks at and parents that stop matching cost Postgres nothing, that a parent that starts to match costs one read for the one shape it belongs to, and that one transaction changing every parent costs a read per shape, not per parent. Ends by comparing what a new client receives with Postgres. |
| `history-growth.perf.ts` | What a new client downloads after a lot has happened to a small table. 20 rows that stay while 40,000 rows come and go (a queue): a shape on the table, a shape with a filter and a live query. 500 rows updated 40,000 times: a live query on one table, one with GROUP BY and one with a join. Counts the row messages a new client reads; the limit is half of the changes written. |
| `scaling.perf.ts` | Ratios between two sizes of the same workload: rows in a first sync, length of the log behind a catch-up read, shapes that do not match a change, table size under a live query. No baseline needed. Also 1,000 shapes on one table (cost per shape stays flat, a restart costs the same 10 statements and no client starts over) and churn: 60,000 updates to the same 200 rows must not keep growing the disk or what a new client downloads (log compaction under load). |
| `ordered-query.perf.ts` | Keeping a live query with `ORDER BY` up to date, as an application's lists are. One changed row among 40,000, with and without `ORDER BY` (CPU per change and how long other requests wait), one row added to a newest-first list of 2,000 rows (messages a follower receives for it), and a top-10 query over 40,000 rows, which must stay as cheap as it is. |
| `client.perf.ts` | The packaged client (`src/client`), measured as CPU time of the application's own process: reading 40,000 rows into `Shape` and into `LiveQuery`, and showing one changed row to a subscriber while holding them. The second grows with the rows held (`Shape` hands every subscriber a fresh copy of all rows); the baseline keeps either from getting worse. Fails only when a cost doubles, as garbage collection is part of it. |

## Baselines

`baselines.json` stores the accepted value of every metric. `gate()` compares a fresh
measurement with it:

- **exact** metrics fail on any increase. A decrease passes and prints a reminder to
  lock it in.
- **budget** metrics fail when they exceed the baseline by more than their tolerance
  (100% for CPU: the gate catches a cost that doubled, not one that moved 10%; use
  `npm run bench:ab` for small differences).

When a change makes something more expensive on purpose, run `npm run perf:update` and
commit `baselines.json`. The diff shows exactly which costs moved, which is the point:
the cost is accepted by a person in review, not by accident.

## Comparing times between machines

A laptop, the CI runner and a cloud container do not agree on what a millisecond buys.
`calibrate()` runs a fixed piece of work (`calibrate.ts`: JSON, maps, SQLite inserts)
and compares its CPU time with the reference stored under `_calibration`. Every time
metric is scaled by that ratio before it is compared, so a machine half as fast reports
the same numbers. All times in `baselines.json` are milliseconds on the reference
machine.

This removes most of the difference between machines, not all of it, which is why time
budgets are wide and the hard gates are the counts and the scaling ratios.

A shared runner can also slow down in the middle of a run, when other jobs land on the
same host. A CPU time or a duration that is over its limit is therefore looked at once
more: the calibration workload runs again, this time by the clock, and if the machine is
slower now than when the file started, the value is judged at the current speed, down to
half the speed it started with. The test output says when that happened. The workload
does not depend on the server, so a real regression fails either way. The longest wait
of a single request (the stall limits) is not looked at again.

Costs that depend on timing even with the same code (CPU per transaction during a burst,
CPU of a restart while a writer keeps going) have a fixed ceiling or a budget of three
times the baseline instead of two.

## Known gaps

A cost that is known to be too high is wrapped in `knownGap("reason")`, as in the
security suite: it runs on every build, is reported as `todo`, and `PERF_STRICT=1` makes
it fail. One measure inside a case can be marked on its own with the `gap` option of
`gate` and `limit` (the case is then reported as `todo` only while that measure is over
its limit); the CPU costs of subquery shapes since the single-engine rewrite are marked
that way (#164), and so is the memory of a filtered shape (#173).

Open gaps as of December 16: the five stall checks (a burst of writes in `shapes.perf.ts`,
`sustained.perf.ts` and `live-sustained.perf.ts`, a 20,000-row first sync, live-query
upkeep; #79, for the first sync also #85). On current main they measure 25 to 170 ms
against a limit of 150 ms, where they were 300 ms to 3 s, so they pass on most runs; the
markers stay until they pass with room to spare. `large-tx.perf.ts` has three for #98:
every change of a transaction is kept in memory until its commit arrives, so 300,000 rows
that no shape wants cost about 300 MiB, 100,000 wanted rows hold other requests for over a
second, and a transaction that does not fit in memory ends the server again after every
restart. `subquery.perf.ts` has the CPU and statement costs of #164. `history-growth.perf.ts`
has four for #155: the `delete` message of a row that left is kept for good, so a new
client of a 20-row table that 40,000 rows passed through reads 44,000 messages, and a
live query with a join, whose rows are keyed by their content, keeps one for every update.
`ordered-query.perf.ts` has three for #304: a live query with `ORDER BY` and no small
`LIMIT` is rebuilt and compared in full for every change (about 260 ms of CPU for one
changed row among 40,000, with nothing else answered meanwhile), and every row whose
position shifted is sent again, so one row added to a newest-first list of 2,000 rows
reaches each follower as 2,003 messages.

Fixed since, and their markers removed: #90 (followed live queries deleted past the
limit), #95 (a crash losing a transaction for live queries), #100 (WAL kept while synced
tables are idle), #138 and #153 (subquery catalog lookups and history), #163 (bursts of
new shapes answered with 400).

## The periodic catalog check

The server looks at its tables and its publication every few seconds (two statements),
to notice what Postgres does not announce. How many of those fall into a measurement
depends on how long it took, so `pg-proxy.ts` counts them apart (`catalogChecks`) and
`statements` is what the workload itself cost. `shapes.perf.ts` holds the check to its
own limit: an idle server sends nothing else, and at most 40 catalog statements a minute
(20 today).

## Adding a metric

```ts
const { cost } = await target.measure(() => doTheWorkload());
gate(t, "area.workload.statements", cost.statements, { unit: "statements", kind: "exact" });
gate(t, "area.workload.cpu_ms_per_1k_rows", (cost.cpuMs / rows) * 1000, { unit: "ms", kind: "budget", tolerance: 1, machine: true });
```

Keep the workload large enough to use at least 200 ms of server CPU (the clock ticks
every 10 ms), then run `npm run perf:update`.

## Environment

| Variable | Effect |
| --- | --- |
| `PERF_UPDATE=1` | Store this run's values as the baselines. `min` keeps the lower of stored and measured. |
| `PERF_STRICT=1` | Known gaps fail. |
| `PERF_REPORT=file` | Append a Markdown table of every metric (CI job summary). |
