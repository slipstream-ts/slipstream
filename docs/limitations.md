# Limitations

This page lists what `electric-ts` does not do, or does differently from what you might expect. Some of these are properties of the Electric sync model and apply to upstream Electric as well; those are marked. The rest are specific to this implementation.

If something here blocks you, [open an issue](https://github.com/WattsBros/electric-ts/issues).

## What kind of sync this is

**One-way: Postgres to clients.** (Same as upstream.) `electric-ts` never writes to your tables. Clients change data by calling your API, your API writes to Postgres, and the change reaches every subscribed client through the shape log. There is no offline write queue, no merge logic and no conflict resolution in this project. Client libraries such as TanStack DB add optimistic updates on top, but the server side of a write is always yours.

**Realtime plus a resumable change log, not a database mirror.** (Same as upstream.) A client gets a snapshot of the rows in a shape and then the changes to them, and can resume from its last offset after a disconnect. It does not get a queryable replica of your database. Whether synced data survives a page reload or an app restart depends on the client library you use, not on the server.

**Partial by design.** (Same as upstream.) You sync shapes, which are filtered slices of single tables. A new client loads the whole current content of each shape it subscribes to, so a shape over a very large unfiltered table means a large first load.

## Single replica

`electric-ts` runs as exactly one process per replication slot.

- **No horizontal scaling.** You scale by giving the one instance more CPU and memory. A CDN in front can absorb read load for cacheable shapes.
- **No hot standby.** If the instance stops, clients keep the data they have and retry until it is back. After a restart they resume from where they were, and nothing is lost, because Postgres retains the WAL the slot has not consumed.
- **One database per instance.** To sync several databases, or to split one database's tables across instances, run one instance per stream with different `ELECTRIC_REPLICATION_STREAM_ID` values and different storage directories.
- **One main thread.** WAL processing, SQLite writes and HTTP responses share one event loop. Initial snapshot queries run on worker threads. A very large transaction, or a shape with a very expensive `WHERE` clause, delays everything else while it is processed.

Upstream Electric is also a single instance per database for writes to its shape log. The practical difference is maturity: upstream has years of production tuning behind it.

## Shapes

- **One table per shape.** (Same as upstream.) There are no joins and no nested includes. To sync related data, subscribe to one shape per table and join in the client. A shape can be filtered by another table with `IN (SELECT ...)`, described below.
- **Shape definitions are immutable.** (Same as upstream.) To change a filter, subscribe to a new shape.
- **Schema changes force a refetch.** (Same as upstream.) After `ALTER TABLE` on a synced table, or a `TRUNCATE`, clients of its shapes get a `409` and load the shape again.
- **Dropped tables are not detected right away.** (Same as upstream.) Postgres does not put `DROP TABLE` on the replication stream, so a shape on a dropped table keeps answering with its old rows until `electric-ts` next updates its publication or restarts. Delete the shapes yourself (`DELETE /v1/shape?table=...`, or the dashboard) before you drop or recreate a table.
- **Shapes are kept forever by default.** Every distinct combination of table, `WHERE`, parameters and columns is its own shape with its own log on disk. Set `ELECTRIC_SHAPE_TTL_SECONDS` or `ELECTRIC_MAX_SHAPES` if clients can create many.

## WHERE clauses

Postgres runs the `WHERE` clause once, when the initial snapshot is taken. After that `electric-ts` has to decide for itself whether each changed row belongs in the shape, and it does so with its own SQL evaluator, written in TypeScript. (Snapshot rows pass through the same evaluator, so a shape is consistent with itself.) The evaluator supports a subset of SQL, and for some types it does not behave exactly like Postgres. This is the area with the most differences from upstream Electric.

### Text ordering requires the "C" collation

`electric-ts` can only order text by byte value. If a clause uses `<`, `<=`, `>`, `>=` or `BETWEEN` on a text column whose collation orders differently, the shape request is rejected with a `400` and a message that names the collation. It is rejected instead of being evaluated, because a wrong answer would silently put rows in or out of the shape.

Accepted collations for ordering are `"C"`, `"POSIX"` and the built-in provider locales of Postgres 17 (`C`, `C.UTF-8`, `PG_UNICODE_FAST`). Everything else is rejected, including `en_US.UTF-8` (the default in the official Postgres Docker image), ICU collations, and `C.UTF-8` from the operating system's locale provider.

Equality (`=`, `<>`, `IN`), `LIKE` and `ILIKE` on text are not affected, except on nondeterministic collations, where equality is rejected too.

If you need range filters on a text column, declare that column with the "C" collation:

```sql
ALTER TABLE items ALTER COLUMN sku TYPE text COLLATE "C";
```

This also changes how Postgres itself sorts and compares that column, so check that nothing else relies on the old order. Filtering on a numeric, boolean or timestamp column instead avoids the question.

### Dates, times, intervals, UUIDs, enums and JSON are compared as text

Columns of type `date`, `time`, `timestamp`, `timestamptz`, `interval`, `uuid`, enum types and `jsonb` are compared as the text Postgres prints for them, not as typed values. The request is accepted, but a literal in any other spelling does not match:

| Clause | Postgres | electric-ts |
| :--- | :--- | :--- |
| `created_on = '2026-01-01'` | match | match |
| `created_on = 'Jan 1 2026'` | match | no match |
| `created_at > '2025-06-01'` | match | match |
| `created_at = '2026-01-01T10:00:00'` | match | no match (`T` instead of a space) |
| `updated_at = '2026-01-01 05:00-05'` (timestamptz stored as 10:00 UTC) | match | no match |
| `starts = '10:00'` (time) | match | no match (Postgres prints `10:00:00`) |
| `duration = '24 hours'` (interval stored as `1 day`) | match | no match |
| `mood > 'sad'` (enum) | by declaration order | by label, alphabetically |
| `doc @> '{"k":1}'` (jsonb) | match | no match |

What to do today:

- Write date and timestamp literals in ISO form with a space, zero-padded: `'2026-01-01'`, `'2026-01-01 10:00:00'`. Ordering comparisons on `date` and `timestamp` then behave correctly, because that form sorts the same as text.
- For `timestamptz`, write literals in the same time zone the server session prints (UTC unless you changed it), for example `'2026-01-01 10:00:00+00'`.
- Use equality only on `uuid` (lowercase) and enum columns.
- Do not filter on `interval`, `time` or `jsonb` columns.

A missing parameter is also not reported: `where=title = $1` with no `params` returns an empty shape instead of an error. And a clause that names a column that does not exist is rejected, but the message blames the table.

### Supported syntax

Checked against Postgres on the same data:

| | |
| :--- | :--- |
| Comparison | `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=` |
| Logic | `AND`, `OR`, `NOT`, parentheses |
| Arithmetic | `+`, `-`, `*`, `/`, `%`, unary minus, with Postgres's integer, `numeric` and float rules |
| Text | `\|\|`, `LIKE`, `ILIKE`, `NOT LIKE`, `NOT ILIKE` |
| Null and boolean tests | `IS [NOT] NULL`, `IS [NOT] TRUE`, `IS [NOT] FALSE`, `IS [NOT] UNKNOWN`, `IS [NOT] DISTINCT FROM` |
| Membership and range | `[NOT] IN (...)`, `[NOT] BETWEEN ... AND ...`, row values such as `(a, b) = (1, 'x')` |
| Arrays | `=`, `@>`, `<@`, `&&`, `\|\|`, `= ANY(array)`, `> ALL(array)`, `ARRAY[...]` and `'{...}'` literals |
| Casts | `value::type` |
| Parameters | `$1`, `$2`, ... |
| Functions | `coalesce`, `nullif`, `greatest`, `least`, `lower`, `upper`, `length`, `char_length`, `character_length`, `trim`, `btrim`, `abs`, `concat` |
| Subqueries | `[NOT] IN (SELECT col FROM other_table WHERE ...)`, including nested ones and row values |

Anything else is rejected with a `400`. In particular these are **not** supported, although upstream Electric supports some of them: `^`, the bitwise operators (`&`, `|`, `#`, `~`), `|/`, `@`, the operator spellings `~~` and `~~*`, regular expressions (`~`, `SIMILAR TO`), `CASE`, `CAST(x AS type)`, array subscripts, JSON access operators (`->`, `->>`), `EXISTS (...)`, `= ANY (SELECT ...)`, and every function not in the list above, including `now()` and other functions whose result changes over time.

`BETWEEN SYMMETRIC` is not supported either, but it is not always rejected: with quoted bounds (`BETWEEN SYMMETRIC 'z' AND 'a'`) it is currently accepted and evaluated as a plain `BETWEEN`. Do not use it.

### Subqueries

`IN (SELECT ...)` lets a shape depend on another table, for example "tasks in projects I am a member of". When the inner table changes, rows move in and out of the shape without a refetch. The inner query must be a plain `SELECT` of columns from one table with an optional `WHERE`. Correlated subqueries, joins inside the subquery, aggregates and `EXISTS` are not supported.

## Postgres

- **`wal_level = logical` and a direct connection are required.** (Same as upstream.) A transaction-mode pooler does not work.
- **Synced tables are set to `REPLICA IDENTITY FULL`.** (Same as upstream.) This increases WAL volume for updates and deletes on wide tables.
- **TLS to Postgres is off unless the URL has `sslmode`.** Add `?sslmode=require` for hosted databases. See [Configuration](configuration.md#tls-to-postgres).
- **Tested on Postgres 16 and 17, on local and CI servers.** Hosted Postgres (Neon, Supabase, RDS, Cloud SQL and others) should work, since the wire protocol and replication are standard, but an end-to-end test against them has not been done yet ([#4](https://github.com/WattsBros/electric-ts/issues/4)). Upstream supports Postgres 14 and newer.
- **No separate pooled connection for queries.** Upstream's `ELECTRIC_POOLED_DATABASE_URL` has no equivalent. `electric-ts` opens a small number of direct connections: one for replication, one for publication management, one per snapshot worker (at most four by default), and short-lived ones for the dashboard's Postgres checks.
- **An unused slot holds WAL.** (Same as upstream.) If you stop running `electric-ts`, drop its replication slot. Set `max_slot_wal_keep_size` as a safety net. See [Postgres settings](deploy-tuning.md).

## Operations

- **No metrics or tracing export.** There is no Prometheus endpoint, OpenTelemetry, StatsD or Sentry integration. You get the dashboard, `GET /dashboard/api/stats` as JSON, `/v1/health`, and JSON logs on stdout.
- **No log level setting.** Logs are warnings, errors and a few lifecycle messages.
- **Not published to npm, and no versioned releases yet.** You run it from a git checkout, and `git pull` is the upgrade path. Pin a commit if you need reproducible deploys.
- **No official Docker image.** It is not needed to run the server. `deploy/fly.Dockerfile` is a small example if your platform wants one.
- **Node.js 24 or newer only.** Older Node versions are not tested or supported. Bun 1.4 passes the test suite, but Node is the supported runtime.

## Clients

- The TypeScript client `@electric-sql/client` 1.5.28 is the one verified by the full upstream test suite. Newer client versions may use protocol features that are not implemented here yet.
- TanStack DB's Electric collection (1.0.0-rc.1.7) was checked by hand, not in CI.
- Other clients that speak the Electric HTTP API (the Elixir client, community clients) should work but have not been tried.

## Maturity

This is a young codebase. It has a broad test suite (unit, live-Postgres, fuzzing against Postgres as an oracle, fault injection with crashes and network cuts, and the upstream client suite), and that is not the same as years in production. Expect rough edges, read the [open issues](https://github.com/WattsBros/electric-ts/issues), and test your own shapes and failure cases before you rely on it.
