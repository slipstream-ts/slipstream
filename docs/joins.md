# Live join shapes (experimental)

`GET /v1/join` serves the result of a SQL join as a shape and keeps it live. The client is the
ordinary Electric client: same offsets, handles, long-poll, SSE and `409 must-refetch`.

```bash
ELECTRIC_EXPERIMENTAL_JOINS=true DATABASE_URL=... npm start
```

```ts
import { ShapeStream, Shape } from "@electric-sql/client"

const stream = new ShapeStream({
  url: "http://localhost:3000/v1/join",
  params: {
    query: `SELECT t.id, t.title, u.name AS owner
            FROM todos t LEFT JOIN users u ON u.id = t.user_id
            WHERE NOT t.done AND t.list_id = $1`,
    params: { 1: "42" },
  },
})
const shape = new Shape(stream)
shape.subscribe(({ rows }) => render(rows)) // one row per todo, owner filled in by the server
```

This is a first slice. It is off by default, it does not touch `/v1/shape`, and the section
[What is left](#what-is-left) lists what a full "any SQL, live" engine still needs.

## Contents

- [What Electric and Neon published](#what-electric-and-neon-published)
- [What this adds](#what-this-adds)
- [Using it](#using-it)
- [How it works](#how-it-works)
- [Why the result is correct](#why-the-result-is-correct)
- [Consistency](#consistency)
- [Security](#security)
- [Limits](#limits)
- [Tests](#tests)
- [Relation to other work in this repo](#relation-to-other-work-in-this-repo)
- [What is left](#what-is-left)

## What Electric and Neon published

Researched on 2026-12-08. Three things were published around the acquisition, and they are not the
same thing.

1. **Electric Circuits**, research preview, 2026-07-17
   ([blog](https://electric.ax/blog/2026/07/17/electric-circuits),
   [repo](https://github.com/electric-sql/electric-circuits), read at commit `b784aaf`). A Rust
   engine that maintains queries incrementally (DBSP, Z-sets) from logical replication and serves
   them over the Electric protocol (`GET /v1/shape`). Its docs say plainly: "There are no general
   joins". The one cross-table form is `col [NOT] IN (SELECT ...)`, which can be nested. It also
   adds live aggregates and ordered subset queries. The idea worth keeping: the engine holds only
   keys and counts, rows stay in Postgres, and when a row's membership flips the engine makes one
   pooled query back to Postgres for the row.
2. **Electric joins Databricks and Neon**, 2026-08-11
   ([Neon](https://neon.com/blog/electric-joins-neon),
   [Electric](https://electric.ax/blog/2026/08/11/electric-joining-databricks)).
3. **Neon Realtime**, public beta, 2026-10-15
   ([announcement](https://neon.com/blog/neon-now-has-realtime),
   [how it works](https://neon.com/docs/realtime/how-it-works),
   [migrating from Electric](https://neon.com/docs/realtime/migrate-from/electric),
   [background](https://neon.com/blog/electrifying-neon-building-the-realtime-backend)). Any
   read-only deterministic SQL as a live query, joins and aggregates included, with "sealed"
   queries (`realtime.seal()`) for production. It runs inside Neon's Postgres.

Older context: the include-tree discussion
([electric#1608](https://github.com/electric-sql/electric/discussions/1608)) and the client-side
joins in TanStack DB.

What is unclear or unpublished:

- Neon Realtime's maintenance algorithm is not described beyond "incremental". Its wire protocol
  is explicitly unstable ("use the SDK rather than the raw API"), so there is no protocol to be
  compatible with yet.
- Upstream Electric defines no wire protocol for joins. The only cross-table protocol it defines
  is subqueries in a shape's `where`, with `tags` and `move-out` events. electric-ts already
  implements that (dependency shapes plus move-in queries in `src/engine/shape-manager.ts`), which
  is the Circuits membership model in all but name.
- So "the approach they published before the acquisition" is Circuits, and Circuits does not do
  joins. Server-side joins only arrived with Neon Realtime, as a hosted product.

## What this adds

The piece neither upstream Electric nor electric-ts had: the server evaluates the join, and the
client receives joined rows as one shape. The trade-off chosen for this repo:

- **Zero dependencies.** No SQL parser or IVM library is pulled in. The supported SQL is the
  repo's existing `WHERE` grammar plus `SELECT ... FROM ... JOIN ... ON`.
- **Rows stay in Postgres, and Postgres evaluates every condition.** The server never decides
  whether two rows join. It only works out which root rows to ask Postgres about again. The
  result therefore cannot disagree with Postgres about types, collations, NULL handling or
  operator semantics, which is where a reimplemented evaluator goes wrong (see issue #17).
- **Protocol reuse.** The result lives in an ordinary `ShapeInstance` over a virtual relation, so
  the log, chunking, caching headers, long-poll, SSE and replica modes are the code that already
  passes the upstream client suite.

The cost is one or two small queries per batch of changes instead of pure in-memory maintenance.
That is the same choice Circuits makes for membership flips. Correctness came first here, as
asked; the query-back path is also where the performance work would go.

## Using it

Enable with `ELECTRIC_EXPERIMENTAL_JOINS=true` or `startElectricServer({ experimentalJoins: true })`.
Options (`experimentalJoins: { ... }`): `maxShapes` (1000), `maxRowsPerShape` (1,000,000),
`maxAffectedRoots` (50,000), `maxConnections` (2), `statementTimeoutMs` (120000), `authorize`,
`sqlitePath`.

Join shapes are stored in a SQLite file of their own next to the main one (`shapes.sqlite` gives
`shapes.joins.sqlite`), or in memory when the main store is in memory. `sqlitePath` overrides
the location, and `:memory:` turns storing off.

Request: `GET /v1/join?query=<SQL>&offset=-1`, then the usual `handle`, `offset`, `live`,
`live_sse`, `cursor`, `replica` parameters. Query parameters go in `params[1]=...` like shape
`where` parameters (or `params={"1": ...}`). A parameter name must be the parameter's number.
Anything else is a `400`, so every part of the server sees the same values for a request. `DELETE /v1/join?query=...` or `?handle=...` drops a shape. With an
authorizer, a delete by handle is checked against the query that created the shape.

Supported SQL:

```
SELECT <column | alias.column | * | alias.*> [AS name], ...
FROM table [AS] alias
  [INNER] JOIN table [AS] alias ON <condition>
  LEFT [OUTER] JOIN table [AS] alias ON <condition>
  ...
[WHERE <condition>]
```

- Up to 8 tables. Self-joins are fine. Any condition works in `ON`, not only equality.
- Conditions use the shape `where` grammar without subqueries: comparison, `AND`/`OR`/`NOT`,
  `IS [NOT] NULL`, `IN (...)`, `BETWEEN`, `LIKE`/`ILIKE`, arithmetic, `$n` parameters, casts to
  an allowlisted set of plain types, and an allowlisted set of functions (`lower`, `upper`,
  `coalesce`, `length`, ...). Anything else is a `400` that names the problem.
- Literals keep their Postgres type and value: `2.0` and `1e3` stay `numeric`, so `id / 2.0` is
  not integer division, and a decimal reaches Postgres digit for digit as written.
- String forms the parser would read differently from Postgres are refused rather than passed on
  changed: in `E'...'` the escapes `\b`, `\f`, octal, `\x` and `\u`/`\U` (the others work), and
  `B'...'`, `X'...'`, `N'...'`. Write the characters themselves or send a parameter.
- Mixed operators that Postgres would group differently from the condition parser need
  parentheses. The parser reads comparisons, `IN`, `BETWEEN`, `LIKE`, `IS DISTINCT FROM`, `@>`,
  `<@` and `&&` strictly left to right; Postgres ranks them, so it reads `a = b IN (c)` as
  `a = (b IN (c))`. Where the two readings agree (`a IN (1, 2) = b`, `a = b IS NULL`) the
  condition is taken as written. Where they do not, or where Postgres would reject the chain
  (`a = b = c`), the answer is a `400` that names the two operators. The same holds for `||`
  after `@>`, `<@` or `&&`.
- A column or output named `__proto__` cannot be used.
- Every table needs a primary key and must not be partitioned. Array-typed keys work.
- A table that other tables inherit from (`CREATE TABLE child () INHERITS (parent)`) is refused:
  Postgres returns the children's rows for it, but their changes arrive under the children's
  names. A child table can be joined on its own.
- Generated columns can be selected and used in `WHERE` or in another table's `ON`. They cannot
  be part of a primary key or appear in the `ON` condition of their own table, because logical
  replication does not carry their values. A table whose generated column the query reads is
  re-queried on every update.
- Not supported yet: `RIGHT`/`FULL`/`CROSS`/`NATURAL` joins, `USING`, expressions in the select
  list, `DISTINCT`, `GROUP BY`, aggregates, `ORDER BY`, `LIMIT`, set operations, subqueries.

Rows and keys:

- A result row is identified by the primary keys of all joined tables. Key columns the query did
  not select are added to the output, named `alias.column` (for example `u.id`).
- Two output columns may not share a name; rename one with `AS`.
- Keys look like `"public"."join_<hash>"/"10"/"1"`. In a `LEFT JOIN`, a row without a partner has
  `NULL` in that position. When its partner appears, the client sees a delete of the old row and
  an insert of the new one, because the identity changed.
- Identical queries with identical parameters share one shape. Different `replica` modes are
  different shapes, as with ordinary shapes.

## How it works

Files: `src/join/sql.ts` (parser), `plan.ts` (statements), `runner.ts` (Postgres reads),
`join-shape.ts` (one shape), `join-manager.ts` (registry and WAL routing), `http.ts` (endpoint).

**Planning.** The query is parsed into an AST, bound against the catalog, and rebuilt from the
AST. User text is never sent to Postgres: identifiers are re-quoted, functions and cast types are
checked against allowlists, and values travel as bind parameters. Tables get internal aliases
`t0..tN`. `t0`, the `FROM` table, is the *root*.

**First snapshot.** The tables join the publication (with `REPLICA IDENTITY FULL`), WAL routing
to the shape starts, and then the full query runs in a `REPEATABLE READ READ ONLY` transaction
whose `pg_current_snapshot()` is recorded. Rows stream into the shape log in batches.
Transactions that arrive meanwhile are buffered; afterwards those the snapshot already contains
are dropped and the rest are applied.

**Maintenance.** For each committed transaction, synchronously and without touching Postgres:

- a change to the root table marks the root row's primary key (old and new, so a key move marks
  both);
- a change to any other table records the old and new values of the columns that table's own
  `ON` condition reads;
- an update that changes no column the query reads is ignored.

An asynchronous loop per shape then takes everything marked so far and, in one
`REPEATABLE READ READ ONLY` transaction:

1. **Probes** for each changed non-root table: the join is cut off after that table, the table is
   replaced by a `VALUES` list of the recorded row versions, and Postgres returns the distinct
   root keys those versions join to.
2. **Re-queries** the full join restricted to the affected root keys.
3. **Diffs** the fresh rows against the rows stored for those roots and appends inserts, updates
   and deletes to the shape log, labelled with the newest transaction in the batch.

WAL ingestion never waits for these queries. Under load, many transactions collapse into one
pass, so the work is bounded by the number of distinct affected roots, not by the write rate.

**When too much changes at once.** The marks and the affected root keys are held in memory, and
they can be far larger than the shape: with `a JOIN b ON TRUE WHERE a.enabled`, one insert into
`b` is joined to every row of `a`, of which the `WHERE` clause may keep one. So a pass follows at
most `maxAffectedRoots` changed rows and affected root rows one by one. Past that it stops
reading, forgets which rows changed, and compares the shape with one run of its full query, the
same way a stored shape is reconciled at start. That costs one full query, and memory stays
bounded by the size of the shape instead of the size of the tables behind it. The same applies
to a single transaction that changes more rows than that, and to what commits during a long
first snapshot.

**Restarts.** A join shape is stored with the query and parameters that made it. At start, each
stored shape is planned again from the catalog and reconciled: the full query runs once in a
`REPEATABLE READ READ ONLY` transaction, the result is compared with the stored rows, and only the
difference is appended to the log. Then maintenance continues as after a first snapshot. Clients
keep their handle and offset and receive what changed while the server was away.

Reconciling does not depend on how the previous process ended. Work it had noted but not applied
is covered by the query, so a killed process and a clean stop are handled the same way, and
nothing has to be written atomically with the main store's replication position. The price is
one full query per stored shape at start. Shapes are reconciled one at a time in the background.
A request for a shape waits for its turn, and new shapes are not held up.

A stored shape is given up (clients get `409` and sync again) when its query can no longer be
planned, when its output columns or the layout of a joined table changed while the server was
stopped, when the result outgrew `maxRowsPerShape`, or when Postgres stays unreachable through
the retries. The tables of all stored shapes are put back into the publication before its first
update, so no joined table drops out of it during start.

**Failure handling.** `TRUNCATE` on a joined table, a changed or renamed table (noticed from the
relation descriptions in the replication stream), an update without its old row, a result that
outgrows `maxRowsPerShape`, or a query Postgres rejects all retire the shape: clients get
`409 must-refetch` and the next request builds it again. Connection errors are retried with
backoff. A failing join shape never stops the replication loop or other shapes.

## Why the result is correct

Claim: after a pass, the stored rows of every affected root equal what the join returns for that
root in the pass's snapshot. That holds because step 2 asks Postgres for exactly those roots and
step 3 replaces whatever was stored for them.

So the argument is about step 1 not missing a root. Take a root `r` whose joined rows differ
between two database states, and the last transaction that changed them. Order the tables as in
the query. Among the row changes responsible, take one in the earliest table `Ti`:

- `i = 0`: the root row itself changed, and it was marked directly.
- `i > 0`: tables before `Ti` contributed the same rows for `r` before and after (by choice of
  `Ti`). A row of `Ti` belongs to `r` only through `Ti`'s `ON` condition against those earlier
  rows. The probe evaluates exactly that condition, for both the old and the new version of the
  changed row, against the unchanged prefix. If either version joins to `r`, the probe returns
  `r`. If neither does, the change did not alter `r`'s rows, contradicting the choice.

Cutting the probe off after `Ti` matters: tables joined later cannot change which roots a row
belongs to, and including them would let a missing row further down hide a root (the anti-join
case, `LEFT JOIN ... WHERE x.id IS NULL`). Re-querying by root rather than by row key is what
makes null-extension and anti-joins come out right: a root's rows are replaced as a set.

The probe is deliberately a superset (it ignores `WHERE` and later tables). Extra roots cost a
little work and produce no log entries.

**The pass's snapshot has to include what it is run for.** Postgres sends a commit over logical
replication once its WAL record is flushed, and the transaction becomes visible to queries a
moment later (longer when the commit waits for a synchronous standby). A query started in that
moment returns the rows as they were, finds no difference and would leave the shape stale until
the next change to the same rows. So the manager keeps the ids of delivered transactions that no
join query has been seen to include, and every pass, first snapshot and restart reconcile checks
its snapshot against them before it runs anything. If one is missing, nothing is read and the
query is tried again a few milliseconds later. A transaction that is visible in one snapshot is
visible in all later ones, so the list empties itself, and when no join query has run for 4096
transactions the manager asks Postgres for a snapshot just to empty it.

**The position a shape reports has to be one its log is complete to.** A response that says
up-to-date carries `global_last_seen_lsn`, and a client on a live stream continues from that
position. The WAL position Postgres reports along with a snapshot is not safe to use for it: in
the moment described above, a commit's record lies before that position while the snapshot does
not include the commit yet. Its changes are logged afterwards under the commit's own position,
which a client that was told the later one would never read. Commits are delivered in the order
of their positions, so after a first snapshot a shape reports the position of the last commit
that had been delivered, or the one just before the first delivered commit its snapshot did not
include. From then on it reports the commits it has applied or seen go by.

A restart is the one place where that is not enough. The difference found by reconciling has no
position of its own and must land past everything clients were told by the earlier process,
which is not stored. It is logged just past the WAL position of the reconcile query. A commit
that was written before that position and is missing from the query's snapshot is waited for
(the query is run again once the commit is visible) if it has been delivered by then. If it is
delivered later still, its changes are logged just past whatever has been reported, never at or
before it. That last rule is applied to every change, so no entry can end up behind a position
a client was given.

## Consistency

- **Convergent.** When writes stop, the shape equals the query result.
- **Settled LSN.** When a response says up-to-date with `global_last_seen_lsn = L`, the rows
  include every transaction committed at or before `L`, and every later entry of the log lies
  past `L`. They may also include later ones, since a re-query sees the database as it is when
  it runs. The first half has one exception, right after a restart in which reconciling found a
  difference: a commit written before the reconcile query, invisible to it and delivered only
  after it finished, is applied a moment later (see "How it works"). Rows of one root are always mutually
  consistent (one snapshot); rows of different roots can briefly reflect different moments.
- **`txids`.** Changes carry the xid of the newest transaction in the batch that triggered them.
  A client waiting for a specific earlier xid (`awaitTxId`) may not see it when transactions were
  batched. Wait on the LSN instead, or see "What is left".
- **Restarts.** With a store on disk, shapes keep their handles and offsets (see "How it
  works"). The changes found by reconciling are appended as one batch without `txids`, since
  they belong to no single transaction. Right after a restart a shape serves its stored log
  only once it is reconciled, so a response never claims up-to-date with rows from before the
  restart.

## Security

- `/v1/join` is a separate path. A proxy that forwards `/v1/shape` with a fixed table cannot be
  pushed into serving joins by extra parameters, and `/v1/shape` behaviour is unchanged.
- The secret is checked before the query is parsed or any database work happens.
- If the server has `authorizeRequest` (which sees one table at a time), join requests are
  refused with `403` unless `experimentalJoins.authorize` is provided. That hook receives the
  request and `{ sql, params }`.
- The endpoint reads with the server's database role, like `/v1/shape`. Without an authorizer or
  a proxy, anyone holding the secret can read any table that role can read. There is no row-level
  security awareness. For production, allow a fixed list of queries in the authorizer or in your
  proxy (the idea behind Neon's sealed queries).
- Resource limits: 16 KB of SQL, 8 tables, `maxShapes`, `maxRowsPerShape`, `maxAffectedRoots`,
  a statement timeout, and a small dedicated connection pool, so join queries cannot starve
  snapshots. The row limit is enforced while results are read, for the first snapshot and for
  every re-query, so an oversized result is abandoned instead of buffered. What one pass keeps
  about a change is capped as well (see "When too much changes at once").
- A `DELETE` deletes the shape of the query the authorizer was asked about and no other. With
  a query, a `handle` sent along has to be that shape's handle, or the request is refused with
  `400`, also when two deletes race. With a handle alone, the authorizer is asked about the
  query that created the shape.
- Stopping the server ends join queries that are still running.

## Limits

- SQL subset as listed above.
- Every joined table is switched to `REPLICA IDENTITY FULL` (as for ordinary shapes here), which
  enlarges its WAL records.
- The result's row keys are held in memory, and so is the log when the store is in memory. A
  very large join costs RAM; narrow it with `WHERE`.
- The first snapshot runs on the main thread's connection, in batches. A huge first snapshot
  competes with WAL ingestion for the event loop.
- A dropped table is only noticed when another change triggers a re-query that fails.
- A changed primary key on a joined table is not noticed while the server runs (with
  `REPLICA IDENTITY FULL` the replication stream does not say which columns form the key). It
  is noticed when a shape is created or reconciled.
- A table that gains its first inheriting child while a shape on it is live is noticed like a
  changed primary key: when the shape is next created or reconciled.
- Probes compare row versions under the collation of the column they came from, which matters
  for case-insensitive (nondeterministic) collations and for `<` or `>` in an `ON` condition.
  The collation is read when the shape is planned. Changing a joined column's collation while a
  shape on it is live is noticed like a changed primary key.
- No eviction: shapes live until deleted or invalidated. What is remembered about request
  texts that lead to a shape is capped (2048 texts, 4 MB), so differently spelled requests for
  one shape cannot grow the server.
- Start-up cost grows with the stored join shapes: each is reconciled with one full query, and
  its stored rows are held in memory while that runs.
- A commit that is delivered but stays invisible across a server restart (a synchronous standby
  that is down for that long) is not covered: the new process was never sent it, and the
  reconcile query cannot see it yet.
- The same wait is not applied to a table's very first use. A transaction that committed just
  before the table was added to the publication is not sent at all, so if it is still invisible
  when the first snapshot runs, it is missed. Adding a table takes a lock and several round
  trips, which in practice is far longer than that moment.
- A change that reaches more than `maxAffectedRoots` root rows costs one full query for each
  shape it reaches. On a large shape with frequent wide changes, that is the cost to watch.
- Tables are told apart by schema and name inside join shapes. The ordinary shape engine keys
  tables as `schema.table`, so two tables whose quoted names differ only in where a dot sits are
  not reliably told apart there.
- The join store uses the same SQLite settings as the main store (`synchronous = NORMAL`), so a
  power loss can lose its last writes. A killed process cannot.

## Tests

- `test/join-sql.test.ts`: parser and planner, including the exact SQL generated.
- `test/join-shape.test.ts`: the maintenance loop with a scripted runner (changes during the
  first snapshot, retries, limits while reading, interrupted snapshot, continuing a stored
  shape, the fallback to a full query when a probe, a transaction or the backlog of a first
  snapshot goes past `maxAffectedRoots`, and the positions reported and used around a commit
  that a full query does not include yet).
- `test/join-live.test.ts`: end to end on Postgres with the bundled client: inner, left,
  anti-join, three tables, composite keys, self-join, parameters, SSE, replica modes, errors,
  `TRUNCATE`, schema change, delete, auth (including delete by handle and two racing deletes
  with different handles), decimal literals, string escapes, operator grouping, table names
  with dots, generated columns, array keys, a case-insensitive join column, the row limit and
  shutdown with a query in flight. A second server with `maxAffectedRoots: 5` is checked
  against Postgres through changes that reach hundreds of rows.
- `test/join-oracle.test.ts`: random transactions (including primary key moves and rollbacks)
  against 12 join shapes over five tables, with Postgres as the oracle after each batch. Both the
  stored rows and a from-scratch replay of the HTTP log must equal the query result.
  A third client keeps its offset from round to round. Every 15 rounds the server is stopped and
  started again on the same stores, with writes while it is down and sometimes with work still
  pending, and all three views must still equal Postgres under the same handles.
  On even seeds the server runs with `maxAffectedRoots: 4`, so ordinary passes and full-query
  fallbacks alternate. `JOIN_FUZZ_SEED`, `JOIN_FUZZ_ROUNDS`, `JOIN_FUZZ_RESTART_EVERY` and
  `JOIN_FUZZ_MAX_AFFECTED` control it; it prints the seed on failure.
- `test/join-visibility.test.ts`: holds a commit in the state where it has been delivered but is
  not visible yet (by naming a synchronous standby that does not exist) and checks that a pass
  and a first snapshot wait for it. It changes a server-wide Postgres setting for under a
  second, so it only runs with `JOIN_TEST_SYNC_STANDBY=1`.
- `test/join-restart.test.ts`: restarts in detail: only the difference is appended, a live
  client stays on its shape without a `must-refetch`, nothing is appended when nothing changed,
  work pending at the stop is caught up, and a shape whose columns changed while stopped is
  given up without touching the others.
- `test/join-crash.test.ts`: the CLI as a real process with its stores on disk, killed with
  `SIGKILL` while writes are in flight and later stopped with `SIGTERM`. A client continues from
  its offset both times and never sees anything but `200`.

The official `@electric-sql/client@1.5.28` was run by hand against `/v1/join` (typed columns,
parameters, live updates) and needs no changes.

## Relation to other work in this repo

- **PR #33 (`alec/arbitrary-live-sql`)** claims a general "live SQL" engine at `/v1/query` built
  on `libpg-query` and `@tanstack/db-ivm`. This PR overlaps in goal, not in files or routes: it
  lives in `src/join/` and `/v1/join`, and it keeps the zero-dependency rule. They can coexist, or
  this can serve as the dependency-free baseline and the oracle harness for #33. Ian and Alec
  should decide which direction is the product.
- **Hot files.** None of `shape-manager.ts`, `handler.ts`, `sqlite.ts`, `wire.ts` is edited. The
  HTTP handler is reused through a facade (`JoinShapeManager.asShapeManager()`).
  `src/http/server.ts` gets small additive hunks and `src/client/shape-stream.ts` gains an
  optional `query` parameter.
- **PR #10 (node:http fast path) and the integration branch (#28).** #10 replaces the
  Request/Response flow. The port is mechanical: build a second core handler with the same facade
  and route `/v1/join` to it after the checks in `src/join/http.ts`.
- **PR #20 (slot loss).** A slot reset must also reach join shapes. Now that they are
  reconciled from Postgres, they do not need to be dropped: reconciling them again where #20
  resets ordinary shapes is enough.
- **PR #15 (graceful shutdown).** On main, `ShapeManager` does not put the tables of its
  restored shapes back into the publication, so the next publication update drops them. That
  is true for any new shape after a restart, and reconciling stored join shapes is such an
  update at start. #15 fixes it for ordinary shapes. Join shapes re-claim their own tables. #15
  also takes an exclusive lock on the SQLite file, and the join store gets that for free because
  it is the same store class.
- **PR #26/#27 (fuzz suite).** The oracle test here is a plain `*.test.ts` because main has no
  `test:fuzz` script yet. Once #26 lands it can move to `test/fuzz/` and take `FUZZ_SEED`.

## What is left

Roughly in order of value:

1. **Aggregates** (`count`, `sum`, `min`, `max`, `avg` with `GROUP BY`). Same machinery with the
   group key as the row identity: probe for affected groups, re-query those groups.
2. **Cheaper starts.** Every stored shape is reconciled with a full query at start. Recording a
   settled position per shape, in the same SQLite transaction as its rows, would let a shape
   that is known to be current skip the query and replay the WAL instead.
3. **Key-scoped re-query for all-inner joins.** When every join is `INNER`, a changed row can be
   re-queried by its own key instead of by root, which shrinks the work for wide fan-outs.
4. **Snapshots off the main thread** through the snapshot worker pool, and eviction (TTL/LRU,
   see PR #22).
5. **Exact transaction ids.** Record every xid in a batch, or emit a `snapshot-end`-style marker
   with the re-query's snapshot so clients can do visibility checks themselves.
6. **`RIGHT`/`FULL` joins**, which need a root per preserved side; **subqueries inside joins**,
   by combining with the existing dependency-shape machinery; **select-list expressions**.
7. **Sealed queries**: register named queries ahead of time and serve only those in production.
8. **Include trees** (nested results instead of flat rows), if the client side wants them.
