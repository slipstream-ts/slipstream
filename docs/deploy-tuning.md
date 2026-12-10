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

### Removing a deployment

When you retire an instance, drop its slot and publication so they stop pinning WAL:

```sql
SELECT pg_drop_replication_slot('electric_ts_slot_default');
DROP PUBLICATION IF EXISTS electric_ts_publication_default;
```

## Small machines (256–512 MB)

Measured with `scripts/mem-profile.ts` (200k-row table, one full-table shape plus 2,000 filtered
shapes, then a 20k-row `UPDATE` in one transaction), electric-ts fits in a 512 MB machine with the
defaults, and the settings below take another ~100–200 MB off. See the PR that added this page for
the numbers.

| Variable | Default | Small-machine value | Effect |
| :--- | :--- | :--- | :--- |
| `ELECTRIC_SNAPSHOT_WORKERS` | one per CPU, max 4 | `1` | Each snapshot worker is a separate V8 isolate (tens of MB). Idle workers stop after 30 s either way. `0` runs snapshot queries on the main thread and saves the most memory, but a large initial snapshot then stalls WAL apply and live requests while it streams, so keep it for the tightest boxes. |
| `ELECTRIC_SQLITE_CACHE_MB` | `64` | `8`–`16` | SQLite page cache. Shape reads are mostly sequential, so a small cache costs little. |
| `ELECTRIC_SQLITE_MMAP_MB` | `256` | leave, or `0` | Mapped file pages show up in RSS but the kernel can drop them. Set `0` if your platform counts page cache against the memory limit and kills the process. |
| `MALLOC_ARENA_MAX` | glibc default | `2` | Fewer malloc arenas for SQLite and worker threads; about 50 MB less RSS in the profile. |
| `NODE_OPTIONS` | – | `--max-old-space-size=160` on 256 MB, `--max-old-space-size=256` on 512 MB | Makes V8 collect garbage before the container limit is hit instead of growing the heap. |

## Large transactions (backfills, migrations, bulk deletes)

Postgres sends a transaction to electric-ts only after it has committed, all of it at once, and
sends it again after a restart until electric-ts confirms it. What electric-ts does with it:

1. **Rows nothing reads are dropped as they arrive.** A row counts as read when a shape or a live
   query would do something with it: the same routing that applies a commit decides. A bulk write
   to a table nobody syncs, or to the part of a table outside every shape's filter, costs CPU to
   skip (about 3 ms per 1,000 rows) and no memory.
2. **Rows shapes read are kept in memory up to `ELECTRIC_MAX_TX_MEMORY_MB`**, then written to a
   spill file next to `shapes.sqlite` (the system's temporary directory when the store is in
   memory). At the commit they are read back and applied in pieces of 1,000 inside one SQLite
   transaction, so clients see the commit whole or not at all, as before, and a crash in the middle
   leaves nothing of it behind.
3. **When the spill file cannot take them** (disk full, `ELECTRIC_MAX_TX_SPILL_MB` reached or set
   to `0`), the shapes that wanted the rows are dropped: their clients get `409 must-refetch` and
   load the shape again from Postgres. Other shapes are not affected.
4. **Live queries (`/v1/query`) are not spilled.** A live query is maintained from the complete
   change set of a transaction. When a transaction has more rows for live queries than
   `ELECTRIC_MAX_TX_MEMORY_MB`, the queries that read those rows are dropped the same way (`409`,
   the client gets a fresh answer) and the rest carry on.

In every case the process keeps running and the replication position moves past the transaction,
so Postgres does not send it again. The server logs one line when it starts to spill and one with
the counts when the transaction is applied.

| Variable | Default | Effect |
| :--- | :--- | :--- |
| `ELECTRIC_MAX_TX_MEMORY_MB` | heap limit / 16, between `8` and `64` | Estimated memory for one transaction's kept changes, counted once for shapes and once for live queries. Lower it on very small machines; raise it if live queries are dropped on bulk writes and you have the memory. |
| `ELECTRIC_MAX_TX_SPILL_MB` | `4096` | Largest spill file. The file holds the rows as JSON (211 bytes for a row of 190 bytes on the wire), exists only while the transaction is being received and applied, and is removed afterwards (also after a crash). `0` turns spilling off. |

Measured with a 256 MiB heap (`--max-old-space-size=256`), rows of about 200 bytes:

| One transaction of | Before | Now |
| :--- | :--- | :--- |
| 300,000 rows no shape reads | 251 MiB more memory while it arrives | 5 MiB |
| 1,500,000 rows no shape reads | the process ends with a heap out-of-memory error, again after every restart | applied, nothing ends |
| 1,000,000 rows one shape reads | the process ends the same way | delivered in 28 to 34 s; peak 414 MiB of anonymous memory with the defaults, 371 MiB with the small-machine settings above; 203 MB spill file |

What is left: while a large transaction that shapes read is applied to SQLite, the server answers
nothing else (about 17 ms per 1,000 rows, so 17 s for a million). Keep health-check timeouts
above that if you run bulk writes on synced rows, or a supervisor may restart the server in the
middle; the transaction is then sent again from the start.

A shape or live query that is created while a transaction is arriving waits for that transaction
(shapes) or answers `503` so the client retries (live queries) when the transaction has already
dropped rows on its table. This lasts as long as the transaction takes to arrive.

To profile your own workload:

```bash
DATABASE_URL=postgres://... SQLITE_PATH=/tmp/memprof/shapes.sqlite \
  node scripts/mem-profile.ts --rows 200000 --shapes 2000 --burst 20000
```

It creates and drops a `memprof_items` table and its own replication slot
(`electric_ts_memprof_slot`), so point it at a scratch database.
