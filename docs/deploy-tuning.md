# Postgres settings and small-machine tuning

electric-ts runs as one always-on process with one logical replication slot. This page covers the
Postgres settings that slot needs, and the knobs that keep the process inside a 256–512 MB machine.

## Postgres settings

| Setting | Recommended | Why |
| :--- | :--- | :--- |
| `wal_level` | `logical` | Required for logical replication. Needs a restart. |
| `max_replication_slots` | at least 1 per electric-ts deployment, plus whatever else replicates | electric-ts holds exactly one slot (`ELECTRIC_REPLICATION_SLOT`). |
| `max_wal_senders` | at least `max_replication_slots` | Each active slot streams through one WAL sender. |
| `max_slot_wal_keep_size` (Postgres 13+) | a size your WAL disk can afford, e.g. `5GB` | Caps how much WAL the slot can pin. See below. |

On managed Postgres these are usually parameter-group or dashboard settings (for example
`rds.logical_replication = 1` on Amazon RDS, or the logical replication toggle on Neon). Check your
provider's docs for which ones you can change and whether a restart is needed.

### Why set `max_slot_wal_keep_size`

A replication slot stops Postgres from deleting WAL that the slot's consumer has not confirmed. If
electric-ts is down, stuck, or deleted without dropping its slot, WAL keeps piling up until the
database disk fills, and then **writes on the primary fail**. The default (`-1`) means there is no
limit.

With `max_slot_wal_keep_size` set, Postgres invalidates the slot instead once it pins more than that
much WAL. The database stays healthy, at the cost of electric-ts losing its place in the stream.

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
WHERE slot_name LIKE 'electric_ts_%';
```

Alert when `active` is false for more than a few minutes, or when `wal_status` is `unreserved`.

### If the slot is invalidated (`wal_status = 'lost'`)

electric-ts checks the slot every time it connects for replication, before it starts streaming. It
recovers on its own when the slot can no longer continue the stored shape logs:

- the slot was invalidated (`wal_status = 'lost'`),
- the slot was dropped, or
- the slot was dropped and recreated, so it starts after the last change electric-ts applied.

In each case electric-ts drops every stored shape, creates a fresh slot if needed, and carries on.
Clients get `409 must-refetch` on their old handles and load a new snapshot. The log shows one
warning: `replication slot cannot resume stored shapes; dropped them so clients refetch`.

You don't need to stop the server or delete `shapes.sqlite`. Expect a burst of snapshot queries
while clients refetch, and fix whatever let the slot fall behind (a long outage, or a
`max_slot_wal_keep_size` that is too small for your write rate).

If you start the server from code with `createSlotIfMissing: false`, a missing slot is an error and
electric-ts keeps retrying until you create it. The CLI always creates the slot.

### When Postgres stops answering

A database that closes its connections is noticed at once. One that goes quiet without
closing them (a NAT gateway or load balancer that dropped an idle connection, a frozen
host, a fail-over that left the old address unanswered) is noticed by three timeouts:

| Setting | Default | What it does |
| :--- | :--- | :--- |
| `ELECTRIC_PG_CONNECT_TIMEOUT_MS` | `10000` | A new connection must finish TCP connect, TLS and authentication within this time. |
| `ELECTRIC_PG_RESPONSE_TIMEOUT_MS` | `10000` | When a query has received nothing for this long, electric-ts tries a fresh connection. If Postgres answers it (even with an error such as "too many clients"), the query is only slow and keeps waiting, with a new check every 10 s. If nothing answers, the query's connection is closed. |
| `ELECTRIC_REPLICATION_IDLE_TIMEOUT_MS` | `60000` | When the replication stream goes quiet, electric-ts asks the walsender to reply. If nothing at all arrives for this long, the stream is closed and reconnected. |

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
`ELECTRIC_REPLICATION_IDLE_TIMEOUT_MS`, so both ends give up on each other after the same
time, whatever the server default is. A walsender that replays one very large transaction
on tables electric-ts does not publish can be silent for most of that timeout and still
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
  Postgres hands out). electric-ts needs the direct connection URL of the database.
- Every walsender is in use (`max_wal_senders`; replicas and other replication clients
  count).

electric-ts keeps running and keeps trying, with a pause that grows to 10 s. Meanwhile
`/v1/health` answers 503 and clients are told to retry. The log has one `error` line
with a `hint` that names the cause and the change, repeated every five minutes while it
lasts, next to a `warn` line per attempt. Syncing starts by itself once the connection
is accepted; no restart is needed.

### Restoring the database, failover, point-in-time recovery

electric-ts also notices when the database no longer has the history it applied, whether it was
running at the time or was started afterwards:

- the database was restored from a backup or a volume snapshot (its log ends before the position
  electric-ts reached, or the last commit electric-ts applied is not in it any more, also when
  the restored database has already written past the old position),
- point-in-time recovery or a promoted replica moved it to a new timeline that left the old one
  before that position (a replica that had every commit keeps the stored shapes),
- `DATABASE_URL` now points at another Postgres cluster.

It then does the same as for a lost slot: drops every shape and live query, starts from a fresh
slot, and clients refetch. The log shows `database no longer has the history the server applied
(restored, rolled back or replaced); dropped shapes and live queries so clients refetch` with the
reason. A plain Postgres crash and restart is not a restore: electric-ts checks that Postgres
resends its last commit unchanged and carries on without a refetch.

You don't need to delete `shapes.sqlite` after a restore. If you restore to a different cluster
on purpose and want a clean start anyway, stopping the server and deleting the storage directory
still works.

### Removing a deployment

When you retire an instance, drop its slot and publication so they stop pinning WAL:

```sql
SELECT pg_drop_replication_slot('electric_ts_slot_default');
DROP PUBLICATION IF EXISTS electric_ts_publication_default;
```

### Table locks for the first shape on a table

The first shape on a table adds the table to the publication and, unless it already has it, sets
`REPLICA IDENTITY FULL`. Both need table locks, and `REPLICA IDENTITY` needs `ACCESS EXCLUSIVE`.
If another session has the table open (a `pg_dump`, a long report, a session idle in a transaction),
the request has to wait, and Postgres makes every later query on that table wait behind it,
including your application's.

So electric-ts waits at most `ELECTRIC_PUBLICATION_LOCK_TIMEOUT_MS` (default `1000`) for those locks.
If that is not enough, nothing is changed, the client gets `503` with `Retry-After`, and the table is
not tried again for 2 s, then 4, 8 and so on up to 30 s, so a long backup does not keep stalling
your queries. Shapes on other tables are not held up. The server logs a warning naming the table
each time. `0` turns the timeout off (wait as long as it takes).

To take this off the request path, set `REPLICA IDENTITY FULL` yourself in a migration: the first
shape then only needs a lock that conflicts with open writes, not with readers. If you also add the
table to the publication yourself, the first shape takes no table lock at all.

## Small machines (256–512 MB)

Measured with `scripts/mem-profile.ts` (200k-row table, one full-table shape plus 2,000 filtered
shapes, then a 20k-row `UPDATE` in one transaction), electric-ts fits in a 512 MB machine with the
defaults, and the settings below take another ~100–200 MB off. See the PR that added this page for
the numbers.

| Variable | Default | Small-machine value | Effect |
| :--- | :--- | :--- | :--- |
| `ELECTRIC_SNAPSHOT_BATCH_SIZE` | `2000` | Try `250` for wide rows | Rows per fetch for streaming table snapshots, with or without workers. Smaller batches reduce peak memory at the cost of more database round trips. Benchmark with your row widths and network latency. This controls row count, not bytes or concurrent snapshots. |
| `ELECTRIC_SNAPSHOT_WORKERS` | one per CPU, max 4 | `1` | Each snapshot worker is a separate V8 isolate (tens of MB). Idle workers stop after 30 s either way. `0` runs snapshot queries on the main thread and saves the most memory, but a large initial snapshot then stalls WAL apply and live requests while it streams, so keep it for the tightest boxes. |
| `ELECTRIC_SQLITE_CACHE_MB` | `64` | `8`–`16` | SQLite page cache. Shape reads are mostly sequential, so a small cache costs little. |
| `ELECTRIC_SQLITE_MMAP_MB` | `256` | leave, or `0` | Mapped file pages show up in RSS but the kernel can drop them. Set `0` if your platform counts page cache against the memory limit and kills the process. |
| `ELECTRIC_LIVE_MAX_QUERIES` | `4096` | lower, for example `1000`, if the default does not fit | Bounds how many shapes and live queries are kept and loaded at startup; see [Live query limits](#live-query-limits). |
| `MALLOC_ARENA_MAX` | glibc default | `2` | Fewer malloc arenas for SQLite and worker threads; about 50 MB less RSS in the profile. |
| `NODE_OPTIONS` | – | `--max-old-space-size=160` on 256 MB, `--max-old-space-size=256` on 512 MB | Makes V8 collect garbage before the container limit is hit instead of growing the heap. |

### The SQL parser and `--liftoff-only`

`/v1/query` and auth policies parse SQL with `libpg-query`, a WebAssembly build of Postgres's
parser. After a few parses, V8 re-compiles it with its optimising compiler, and optimising the
grammar function alone takes about 550 MB for a few hundred milliseconds: without a fix, the first
live query after every start peaks at about 600 MB of anonymous RSS. `node --liftoff-only` keeps
WebAssembly on V8's baseline compiler, which removes the spike (about 60 MB at peak instead) and
costs about 10 µs per parsed query. JavaScript is not affected.

The CLI (`node src/cli.ts`, `npm start`, the `electric-ts` bin and every deploy template here)
adds the flag itself: when Node was started without it, the CLI re-executes itself with it
(`process.execve`, same PID, about 100 ms more startup). Pass `--liftoff-only` on the command line
to skip that step. The flag is not accepted in `NODE_OPTIONS`. Set `ELECTRIC_LIFTOFF_ONLY=false`
to keep V8's default tiering on machines with memory to spare. If you embed `startElectricServer`
in your own process, start Node with `--liftoff-only` yourself. Bun does not have the spike.

To profile your own workload:

```bash
DATABASE_URL=postgres://... SQLITE_PATH=/tmp/memprof/shapes.sqlite \
  node scripts/mem-profile.ts --rows 200000 --shapes 2000 --burst 20000
```

It creates and drops a `memprof_items` table and its own replication slot
(`electric_ts_memprof_slot`), so point it at a scratch database.

## Live query limits

Each distinct `/v1/shape` or `/v1/query` subscription (table/filter/columns or SQL plus parameters,
after auth rewrites) is kept in memory and in SQLite so that clients can follow it. Two limits
bound how many are kept:

| Variable | Default | Applies to |
| :--- | :--- | :--- |
| `ELECTRIC_LIVE_MAX_QUERIES` | `4096` | All shapes and live queries on the server. |
| `ELECTRIC_LIVE_MAX_QUERIES_PER_IDENTITY` | `512` | The queries of one caller identity: the `principalId` your auth hook returns, or a fingerprint of its policies, cookie or `Authorization` header. Callers of the shared `ELECTRIC_SECRET` are one identity that speaks for all of your users, and so is everyone on an `ELECTRIC_INSECURE` server, so only the total applies to them. |
| `ELECTRIC_LIVE_QUERY_GRACE_MS` | `60000` | How long after a client's last request its shape or query still counts as in use. |

`0` turns a limit off. When a new shape or query would go over a limit, the server deletes the least
recently used query that is not in use. A query is in use while a long-poll or SSE stream is open
on it and for `ELECTRIC_LIVE_QUERY_GRACE_MS` after its last request, so a client that follows a
query keeps it between two long-polls. A client that comes back to a deleted query gets
`409 must-refetch` and starts over. If every query is in use, the new one is refused with
`503` and `Retry-After: 1`, which costs nobody else anything; the official client retries.

Both events are logged (at most once per 10 seconds each) with the limit that was hit, for example
`{"level":"warn","msg":"live query limit reached: every query is in use, so a new one was refused with 503","limit":"ELECTRIC_LIVE_MAX_QUERIES",...}`.
If you see the warning in normal traffic, raise the limit. Each kept query costs memory and disk
in proportion to its result and its operator state.
Lower `ELECTRIC_LIVE_QUERY_GRACE_MS` if clients often run many one-off queries (`format=rows`)
and are refused while those still count as in use.

