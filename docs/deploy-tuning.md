# Postgres settings and small-machine tuning

slipstream-ts runs as one always-on process with one logical replication slot. This page covers the
Postgres settings that slot needs, and the knobs that keep the process inside a 256–512 MB machine.

## Postgres settings

| Setting | Recommended | Why |
| :--- | :--- | :--- |
| `wal_level` | `logical` | Required for logical replication. Needs a restart. |
| `max_replication_slots` | at least 1 per slipstream-ts deployment, plus whatever else replicates | slipstream-ts holds exactly one slot (`SLIPSTREAM_REPLICATION_SLOT`). |
| `max_wal_senders` | at least `max_replication_slots` | Each active slot streams through one WAL sender. |
| `max_slot_wal_keep_size` (Postgres 13+) | a size your WAL disk can afford, e.g. `5GB` | Caps how much WAL the slot can pin. See below. |

On managed Postgres these are usually parameter-group or dashboard settings (for example
`rds.logical_replication = 1` on Amazon RDS, or the logical replication toggle on Neon). Check your
provider's docs for which ones you can change and whether a restart is needed.

### The database role

The role in `DATABASE_URL` needs:

- `LOGIN` and `REPLICATION`.
- `SELECT` on every table you sync. Column grants are not enough: a shape or live query on a
  table the role cannot read in full is refused with a 400, even with `columns=` or a `SELECT` that
  names only granted columns.
- Either the right to create the publication (`CREATE` on the database) and own the synced tables,
  or a publication you create for it, named by `SLIPSTREAM_PUBLICATION_NAME` (default
  `slipstream_publication_default`), that lists the tables to sync.
- **To bypass row-level security on the tables it syncs.** Postgres applies row-level security to
  queries but not to logical replication, so a policy cannot limit what the replication stream
  carries. slipstream-ts therefore reads tables with `row_security = off` (as `pg_dump` does): if a
  policy applies to the role on a table, that table is refused with a 400 that says so, instead of a
  first sync filtered by the policy followed by every later change unfiltered. A role bypasses
  row-level security when it is a superuser, has `BYPASSRLS`, or owns the table and the table does
  not `FORCE ROW LEVEL SECURITY`. On Supabase, where every table has row-level security and
  policies for the application's roles, give the sync role `BYPASSRLS`
  (`ALTER ROLE sync_role BYPASSRLS`, as a role allowed to grant it).

Row-level security that starts to apply after shapes were built on a table (`ENABLE ROW LEVEL
SECURITY`, `FORCE ROW LEVEL SECURITY`, or `BYPASSRLS` taken from the role) is found by the schema
check (`SLIPSTREAM_SCHEMA_CHECK_INTERVAL_MS`, every 5 s by default, and at startup). The shapes and
live queries on that table are dropped, so clients get `409 must-refetch` and then the refusal.
Changes written between the switch and the next check still reach clients. With the check
disabled (`0`) the switch goes unnoticed.

Scope rows per client with `slipstream.config.ts` policies (see the README), not with row-level
security on the sync role.

### Why set `max_slot_wal_keep_size`

A replication slot stops Postgres from deleting WAL that the slot's consumer has not confirmed. If
slipstream-ts is down, stuck, or deleted without dropping its slot, WAL keeps piling up until the
database disk fills, and then **writes on the primary fail**. The default (`-1`) means there is no
limit.

With `max_slot_wal_keep_size` set, Postgres invalidates the slot instead once it pins more than that
much WAL. The database stays healthy, at the cost of slipstream-ts losing its place in the stream.

Pick a value that is comfortably larger than the WAL your database writes during the longest outage
you want to ride out, and comfortably smaller than your free WAL disk space. As a rough guide:

```sql
-- WAL written per hour right now (run twice, an hour apart, and subtract)
SELECT pg_current_wal_lsn();
SELECT pg_size_pretty(pg_wal_lsn_diff('<second lsn>', '<first lsn>'));
```

```sql
ALTER SYSTEM SET max_slot_wal_keep_size = '5GB';
SELECT pg_reload_conf();   -- no restart needed
```

### Watching the slot

```sql
SELECT slot_name,
       active,
       wal_status,          -- reserved / extended / unreserved / lost
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal,
       safe_wal_size        -- bytes left before invalidation (NULL when unlimited)
FROM pg_replication_slots
WHERE slot_name LIKE 'slipstream_%';
```

Alert when `active` is false for more than a few minutes, or when `wal_status` is `unreserved`.

### If the slot is invalidated (`wal_status = 'lost'`)

slipstream-ts checks the slot every time it connects for replication, before it starts streaming. It
recovers on its own when the slot can no longer continue the stored shape logs:

- the slot was invalidated (`wal_status = 'lost'`),
- the slot was dropped, or
- the slot was dropped and recreated, so it starts after the last change slipstream-ts applied.

In each case slipstream-ts drops every stored shape, creates a fresh slot if needed, and carries on.
Clients get `409 must-refetch` on their old handles and load a new snapshot. The log shows one
warning: `replication slot cannot resume stored shapes; dropped them so clients refetch`.

You don't need to stop the server or delete `shapes.sqlite`. Expect a burst of snapshot queries
while clients refetch, and fix whatever let the slot fall behind (a long outage, or a
`max_slot_wal_keep_size` that is too small for your write rate).

If you start the server from code with `createSlotIfMissing: false`, a missing slot is an error and
slipstream-ts keeps retrying until you create it. The CLI always creates the slot.

### When Postgres stops answering

A database that closes its connections is noticed at once. One that goes quiet without
closing them (a NAT gateway or load balancer that dropped an idle connection, a frozen
host, a fail-over that left the old address unanswered) is noticed by three timeouts:

| Setting | Default | What it does |
| :--- | :--- | :--- |
| `SLIPSTREAM_PG_CONNECT_TIMEOUT_MS` | `10000` | A new connection must finish TCP connect, TLS and authentication within this time. |
| `SLIPSTREAM_PG_RESPONSE_TIMEOUT_MS` | `10000` | When a query has received nothing for this long, Slipstream tries a fresh connection. If Postgres answers it (even with an error such as "too many clients"), the query is only slow and keeps waiting, with a new check every 10 s. If nothing answers, the query's connection is closed. |
| `SLIPSTREAM_REPLICATION_IDLE_TIMEOUT_MS` | `60000` | When the replication stream goes quiet, Slipstream asks the walsender to reply. If nothing at all arrives for this long, the stream is closed and reconnected. |

While the database is silent:

- `/v1/health` answers `503` once the replication stream has timed out, so at most about
  65 s after the last byte from Postgres with the defaults, and `200` again when the stream is back.
- Requests that need the database (a new shape, a new live query, a subset snapshot) are
  answered with `503` and `retry-after: 1` within about 20 s, instead of waiting for ever.
  Clients of existing shapes are still served from the stored log.
- The log has `Postgres stopped answering on the replication connection, closing it`, then
  `replication stream failed, reconnecting` for each attempt.
- At startup, the process exits with an error after the connect deadline.

Reconnecting resumes from the last transaction that was stored, the same way as after a
closed connection: nothing is lost or delivered twice, and clients do not refetch.

The replication connection sets its own `wal_sender_timeout` to
`SLIPSTREAM_REPLICATION_IDLE_TIMEOUT_MS`, so both ends give up on each other after the same
time, whatever the server default is. A walsender that replays one very large transaction
on tables Slipstream does not publish can be silent for most of that timeout and still
be healthy. If streams keep timing out with nothing applied in between, the timeout
doubles for each further attempt (up to 16 times the setting) and returns to normal once
a stream applies a transaction again. Raise the setting if you see that in the log
(`nextIdleTimeoutMs` grows).

Database sockets also use TCP keepalive (first probe after 30 s idle), which lets the
kernel close a connection whose peer vanished while it was idle and keeps NAT mappings
of idle pooled connections alive.

### When Postgres refuses the replication connection

Postgres can answer queries and still turn the replication connection away. Two causes
are common:

- `DATABASE_URL` points at a connection pooler (PgBouncer, or the pooled URL a hosted
  Postgres hands out). Slipstream needs the direct connection URL of the database.
- Every walsender is in use (`max_wal_senders`; replicas and other replication clients
  count).

Slipstream keeps running and keeps trying, with a pause that grows to 10 s. Meanwhile
`/v1/health` answers 503 and clients are told to retry. The log has one `error` line
with a `hint` that names the cause and the change, repeated every five minutes while it
lasts, next to a `warn` line per attempt. Syncing starts by itself once the connection
is accepted; no restart is needed.

### Restoring the database, failover, point-in-time recovery

slipstream-ts also notices when the database no longer has the history it applied, whether it was
running at the time or was started afterwards:

- the database was restored from a backup or a volume snapshot (its log ends before the position
  slipstream-ts reached, or the last commit slipstream-ts applied is not in it any more, also when
  the restored database has already written past the old position),
- point-in-time recovery or a promoted replica moved it to a new timeline that left the old one
  before that position (a replica that had every commit keeps the stored shapes),
- `DATABASE_URL` now points at another Postgres cluster.

It then does the same as for a lost slot: drops every shape and live query, starts from a fresh
slot, and clients refetch. The log shows `database no longer has the history the server applied
(restored, rolled back or replaced); dropped shapes and live queries so clients refetch` with the
reason. A plain Postgres crash and restart is not a restore: slipstream-ts checks that Postgres
resends its last commit unchanged and carries on without a refetch.

You don't need to delete `shapes.sqlite` after a restore. If you restore to a different cluster
on purpose and want a clean start anyway, stopping the server and deleting the storage directory
still works.

### Removing a deployment

When you retire an instance, drop its slot and publication so they stop pinning WAL:

```sql
SELECT pg_drop_replication_slot('slipstream_slot_default');
DROP PUBLICATION IF EXISTS slipstream_publication_default;
```

### Table locks for the first shape on a table

The first shape on a table adds the table to the publication and, unless it already has it, sets
`REPLICA IDENTITY FULL`. Both need table locks, and `REPLICA IDENTITY` needs `ACCESS EXCLUSIVE`.
If another session has the table open (a `pg_dump`, a long report, a session idle in a transaction),
the request has to wait, and Postgres makes every later query on that table wait behind it,
including your application's.

So slipstream-ts waits at most `SLIPSTREAM_PUBLICATION_LOCK_TIMEOUT_MS` (default `1000`) for those locks.
If that is not enough, nothing is changed, the client gets `503` with `Retry-After`, and the table is
not tried again for 2 s, then 4, 8 and so on up to 30 s, so a long backup does not keep stalling
your queries. Shapes on other tables are not held up. The server logs a warning naming the table
each time. `0` turns the timeout off (wait as long as it takes).

To take this off the request path, set `REPLICA IDENTITY FULL` yourself in a migration: the first
shape then only needs a lock that conflicts with open writes, not with readers. If you also add the
table to the publication yourself, the first shape takes no table lock at all.

## Small machines (256–512 MB)

Measured with `scripts/mem-profile.ts` (200k-row table, one full-table shape plus 2,000 filtered
shapes, then a 20k-row `UPDATE` in one transaction), slipstream-ts fits in a 512 MB machine with the
defaults, and the settings below take another ~100–200 MB off. See the PR that added this page for
the numbers.

| Variable | Default | Small-machine value | Effect |
| :--- | :--- | :--- | :--- |
| `SLIPSTREAM_SNAPSHOT_BATCH_SIZE` | `2000` | Try `250` for wide rows | Rows per fetch for streaming table snapshots, with or without workers. Smaller batches reduce peak memory at the cost of more database round trips. Benchmark with your row widths and network latency. This controls row count, not bytes or concurrent snapshots. |
| `SLIPSTREAM_SNAPSHOT_WORKERS` | one per CPU, max 4 | `1` | Each snapshot worker is a separate V8 isolate (tens of MB). Idle workers stop after 30 s either way. With 1 worker it still runs up to 4 snapshot queries at once, each on its own Postgres connection, so a large first sync does not hold up new shapes on small tables. `0` runs snapshot queries on the main thread and saves the most memory, but a large initial snapshot then stalls WAL apply and live requests while it streams, so keep it for the tightest boxes. |
| `SLIPSTREAM_SQLITE_CACHE_MB` | `64` | `8`–`16` | SQLite page cache. Shape reads are mostly sequential, so a small cache costs little. |
| `SLIPSTREAM_SQLITE_MMAP_MB` | `256` | leave, or `0` | Mapped file pages show up in RSS but the kernel can drop them. Set `0` if your platform counts page cache against the memory limit and kills the process. |
| `SLIPSTREAM_LIVE_MAX_QUERIES` | automatic | leave unset | Optionally bounds how many shapes and live queries are kept and loaded at startup; see [Live query limits](#live-query-limits). |
| `MALLOC_ARENA_MAX` | glibc default | `2` | Fewer malloc arenas for SQLite and worker threads; about 50 MB less RSS in the profile. |
| `NODE_OPTIONS` | – | `--max-old-space-size=160` on 256 MB, `--max-old-space-size=256` on 512 MB | Makes V8 collect garbage before the container limit is hit instead of growing the heap. |

### The SQL parser and `--liftoff-only`

`/v1/query` and auth policies parse SQL with `libpg-query`, a WebAssembly build of Postgres's
parser. After a few parses, V8 re-compiles it with its optimising compiler, and optimising the
grammar function alone takes about 550 MB for a few hundred milliseconds: without a fix, the first
live query after every start peaks at about 600 MB of anonymous RSS. `node --liftoff-only` keeps
WebAssembly on V8's baseline compiler, which removes the spike (about 60 MB at peak instead) and
costs about 10 µs per parsed query. JavaScript is not affected.

The CLI (`node src/cli.ts`, `npm start`, the `slipstream-ts` bin and every deploy template here)
adds the flag itself: when Node was started without it, the CLI re-executes itself with it
(`process.execve`, same PID, about 100 ms more startup). Pass `--liftoff-only` on the command line
to skip that step. The flag is not accepted in `NODE_OPTIONS`. Set `SLIPSTREAM_LIFTOFF_ONLY=false`
to keep V8's default tiering on machines with memory to spare. If you embed `startServer`
in your own process, start Node with `--liftoff-only` yourself. Bun does not have the spike.

The same re-execution turns on Node's compile cache in `compile-cache` inside the storage directory
(3.3 MB per Node version). A start from source otherwise loads Node's TypeScript compiler: with a warm
cache idle RSS was 100 MB instead of 120 MB. The first start on an empty directory saves nothing.
Node runs what it reads there, so the cache is used only when no other account can write to that
directory or replace it. Otherwise the server starts without one. Set `NODE_COMPILE_CACHE` to use
another directory, or `NODE_DISABLE_COMPILE_CACHE=1` to turn it off.

To profile your own workload:

```bash
DATABASE_URL=postgres://... SQLITE_PATH=/tmp/memprof/shapes.sqlite \
  node scripts/mem-profile.ts --rows 200000 --shapes 2000 --burst 20000
```

It creates and drops a `memprof_items` table and its own replication slot
(`slipstream_memprof_slot`), so point it at a scratch database.

## Live query limits

Each distinct `/v1/shape` or `/v1/query` subscription (table/filter/columns or SQL plus parameters,
after auth rewrites) is kept in memory and in SQLite so that clients can follow it. No global count limit is required.
The server checks resources once a second and checks memory every 16 new queries during bursts.
Existing subscriptions and wakes can continue when new requests get `503 Retry-After: 1`.
After a memory refusal, admission resumes when memory returns to the normal range.
Disk refusals end once free space rises above the critical threshold.

- Below 35% available memory (reserve capped at 512 MiB), or above 70% V8 heap use,
  the server hibernates idle queries in least-recently-used order. A wake can require
  a new snapshot. Linux checks host availability and visible memory cgroup
  limits, including parents. It estimates reclaimable cache by subtracting dirty
  and writeback bytes from inactive file bytes. Reaching cgroup v2 `memory.high`
  also triggers hibernation. Where supported, `memory.events` prompts an early
  check. The timer still detects recovery and limits without early notifications.
  macOS samples the system pressure level asynchronously (warning or critical).
  Runtime memory estimates provide a fallback when native readings are unavailable.
  The heap thresholds apply to Node only. Hidden parent limits and sudden spikes
  can still lead to an out-of-memory kill.
- Below 5% free disk (reserve capped at 512 MiB), the server tries ordinary log
  compaction on idle handles. At half that reserve it can remove up to eight handles
  idle for at least an hour per pressure episode. SQLite can reuse pages even when
  the file stays the same size. Cleanup does at most one operation per second.
- At 25% available memory (capped at 384 MiB), 80% V8 heap use or half the disk reserve, the server refuses new subscriptions.
  This cannot bound an individual snapshot or writes to existing queries. If memory
  is critical during restore, startup retries and then fails to avoid serving stale
  results or deleting handles based on a transient reading. Restored handles get up
  to 10 seconds to reconnect before the usual count-based eviction rules apply.
  The first request restores the full grace period.

The following count limits apply independently.

| Variable | Default | Applies to |
| :--- | :--- | :--- |
| `SLIPSTREAM_LIVE_MAX_QUERIES` | automatic | Optional cap across all shapes and live queries on the server. |
| `SLIPSTREAM_LIVE_MAX_QUERIES_PER_IDENTITY` | `512` | The queries of one caller identity: the `principalId` your auth hook returns, or a fingerprint of its policies, cookie or `Authorization` header. Callers of the shared `SLIPSTREAM_SECRET` are one identity that speaks for all of your users, and so is everyone on an `SLIPSTREAM_INSECURE` server, so only the total applies to them. |
| `SLIPSTREAM_LIVE_QUERY_GRACE_MS` | `60000` | How long after a client's last request its shape or query still counts as in use. |

`0` turns a count limit off. Resource checks stay enabled. When a new shape or query would go over a limit, the server deletes the least
recently used query that is not in use. A query is in use while a long-poll or SSE stream is open
on it and for `SLIPSTREAM_LIVE_QUERY_GRACE_MS` after its last request, so a client that follows a
query keeps it between two long-polls. A client that comes back to a deleted query gets
`409 must-refetch` and starts over. If every query is in use, the new one is refused with
`503` and `Retry-After: 1`, which costs nobody else anything; the official client retries.

Both events are logged (at most once per 10 seconds each) with the limit that was hit, for example
`{"level":"warn","msg":"live query limit reached: every query is in use, so a new one was refused with 503","limit":"SLIPSTREAM_LIVE_MAX_QUERIES",...}`.
If you see the warning in normal traffic, raise the limit. Each kept query costs memory and disk
in proportion to its result and its operator state.
Lower `SLIPSTREAM_LIVE_QUERY_GRACE_MS` if clients often run many one-off queries (`format=rows`)
and are refused while those still count as in use.

