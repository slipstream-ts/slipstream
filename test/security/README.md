# Security suite

Black-box security tests. Each file starts the real server (`src/cli.ts`) as a child
process and attacks it over TCP, the way a stranger on the network would. The tests
import nothing from `src/` except the Postgres client they use to set up and inspect the
database, so they keep working when the server's internals are rewritten.

```sh
npm run test:security                  # about 6 minutes, needs Postgres (see test/live-pg.ts) and the openssl command
SECURITY_STRICT=1 npm run test:security   # known gaps fail instead of being reported as todo
SECURITY_SERVER_RUNTIME=bun npm run test:security   # attack the server running under Bun
SECURITY_FUZZ_SCALE=20 npm run test:security        # 20x the seeded fuzz cases (nightly)
FUZZ_SEED=123 npm run test:security    # replay a fuzz failure
```

## What each file proves

| File | Claim | How |
| --- | --- | --- |
| `auth.security.ts` | Nobody gets data without the secret, and the server will not start unprotected. | 2 routes x 15 path spellings x 7 methods x 22 wrong credentials, plus smuggled and repeated credentials on raw sockets and HTTP/2. |
| `scope.security.ts` | With a `tables` policy, a signed-in caller sees only its own rows and listed columns, on `/v1/shape` and `/v1/query`. | About 2,900 filters, subqueries, orderings, casts and SQL statements that try to read another tenant's rows, a hidden column or an unlisted table. |
| `live-scope.security.ts` | The policy also holds for changes that arrive later over long-poll, SSE and live queries. | Another tenant writes; a row moves in, moves out, changes only a hidden column, is deleted. The follower must see exactly its own changes. |
| `injection.security.ts` | A caller who holds the secret can read, but can never write to or run code in Postgres. | Stacked statements and traps in every parameter, plus seeded fuzzing; the database is fingerprinted before and after. |
| `resource.security.ts` | One request cannot take the server down. | Each "bomb" goes to a fresh server while a second connection polls `/v1/health`; the test measures answer time, how long others waited, memory and disk. |
| `tls.security.ts` | `sslmode` protects the connection to Postgres the way libpq does, and the server copes when the database goes away. | A stand-in for Postgres (`pg-tls-proxy.ts`) presents every kind of certificate, strips TLS, injects plaintext, swaps itself for an impostor, refuses, resets or freezes connections. It counts every session of the process, so one unencrypted connection among many fails the test. |
| `browser.security.ts` | A web page on another origin cannot use a visitor's browser to read data. | Every route and kind of answer (data, refusals, validation errors, preflights, unknown paths) against 14 look-alike origins, with the default CORS setting, with `ELECTRIC_CORS_ORIGIN`, and with a policy file. Also: every body is declared as JSON, so markup reflected from a request cannot run. |
| `disk.security.ts` | Another account on the same machine cannot read the data at rest. | Reads the storage directory after a sync: no credential is ever written, and the files must be private even in a directory the operator created. |
| `listener.security.ts` | The server's own HTTPS port cannot be talked down to something weaker. | Handshakes with old protocol versions and with suites that have no encryption or no authentication, plain HTTP sent to the TLS port, the secret on HTTP/1.1 and HTTP/2, 1,000 connections that never start a handshake, and every wrong TLS setting, which must stop startup instead of falling back to plain HTTP. |
| `schema-change.security.ts` | After a schema change a client holds what Postgres holds, or is told to start over. Data that was dropped is not served, and a filter or column list is never applied to a column that merely took over a name. | 21 kinds of change (columns added, dropped, renamed, retyped; names swapped under `columns` and `where`; migrations in one transaction; a moved primary key; truncate, rename, drop and recreate of the table), each made while the server runs and while it is down, on `/v1/shape` and `/v1/query`. A follower and a newly arriving client are compared with Postgres value by value. A change Postgres does not announce (a dropped table, a change with no write after it) may take up to 8 s to be noticed while the server runs, and no time at all after a restart. |
| `table-locks.security.ts` | The server does not block the application's own queries. | Another session keeps a table open (a read in an open transaction, as `pg_dump` does, or an uncommitted write) while a client asks for the first shape on it. The application's own `SELECT` and `INSERT` on that table are timed, and so is a first shape on an unrelated table. |
| `live-sql-values.security.ts` | Every value `/v1/query` gives is the value Postgres gives, or the query is refused. | 264 queries, one expression each (decimal, integer, bigint and float arithmetic, text functions, dates and times, NULL logic, aggregates, what Postgres rejects, text order in a database with an `en-US` collation, and case mapping and patterns on text beyond ASCII), compared with Postgres after the first answer and again after inserts and updates. Numbers are compared by exact decimal value. |
| `table-kinds.security.ts` | For every kind of table a client of a shape or a live query ends up with what Postgres has, or is declined with a 4xx; and a shape never makes the application's own statements fail. | Shapes on a partitioned table and one of its partitions (rows moved between partitions, partitions created, attached, detached, dropped, truncated), a table other tables inherit from, a generated column, a table without a key, the same name in two schemas, names that need quoting, keys of several columns and keys that change. Each step is compared with Postgres for a client that followed and for a new one. Ten things that are not tables that can be synced (views, sequences, unlogged tables, `pg_authid`, ...) on both routes. The application's `UPDATE` and `DELETE` on child tables after a shape on the parent. `mirror.ts` is the client that keeps a copy of a shape. |
| `db-roles.security.ts` | What the server's database role may not read never reaches a client, the least a role needs is enough, and a role that cannot do the job stops the server at startup. | The server runs as four kinds of role: no superuser but owner of its tables; read-only with a publication the operator prepared; `BYPASSRLS`; and roles that lack something. Tables with row-level security (a policy, no policy, `FORCE` on the owner, enabled while clients follow), a table and a column without `SELECT`. A second connection as the same role is the oracle: a client must hold exactly what `SELECT` returns for that role, first and after writes to hidden rows, on both routes. The role's password must be in no log line and no response. |
| `replication-objects.security.ts` | When someone drops or alters the server's publication while it runs, clients are put right within seconds or the server says it is unhealthy. Never stale rows behind a healthy face. | Seven scenarios, each on a server of its own: publication dropped, renamed, a table taken out, limited to inserts, a row filter added, the replica identity set back, and a control. Shapes, a filtered shape, a live query, another table and a new client are compared with Postgres after the application keeps writing; `/v1/health` and the number of reconnects are checked too. A last suite loses the replication slot itself, while the server is stopped and under the running server (a failover to a replica without the slot), with shapes and live queries following: all pass. |
| `text-filters.security.ts` | A shape filter on text beyond ASCII selects the rows Postgres selects, whenever the row was written. | 59 filters (`upper`, `lower`, `ILIKE`, `LIKE` with `_`, `length`, equality) over 29 texts (ß, İ, Greek with a final sigma, ligatures, emoji, combining and full-width characters), each compared with Postgres after the first sync, after the same texts arrived as replicated inserts and updates, and for a new client afterwards. |
| `large-values.security.ts` | A value too large for its row (128 kB text, 64 kB binary, 100 kB JSON, one of 4 MB) stays whole in every client through every kind of change. | 17 steps on one table (a small column changes, rows move in and out of filters, the key changes, the large value changes, shrinks, becomes NULL and comes back, two updates in one transaction, a restart), each followed by a comparison with Postgres for 8 shapes and 4 live queries, including filters on the large column; then new clients. Postgres does not resend an untouched large value, so the server has to keep it. |
| `snapshot-boundary.security.ts` | A client's copy begins exactly where the changes continue: every transaction is in the first read or delivered after it, never both and never neither. | Clients (a shape, a filtered shape with a column list, a shape filtered by a subquery, a live query, a live count) are created just after a commit, during an open transaction that then commits or rolls back, inside savepoints, between two transactions that commit out of order, during a 2,000-row transaction, at the same instant as a COMMIT (twelve times), under a writer that commits without pause, and while a commit waits for a synchronous standby. Two more scenarios let a subquery start to select rows during an open transaction and during such a waiting commit. Followers and new clients are compared with Postgres, and no client may be sent an insert for a row it holds. A second suite does the same across a log compaction. The synchronous-standby case sets `synchronous_standby_names` on the test cluster for about a second (superuser only; `SECURITY_NO_CLUSTER_SETTINGS=1` leaves it out). |
| `concurrent-writers.security.ts` | With several sessions writing at once, every client still arrives at exactly what Postgres holds. | Six sessions run a seeded mix against a parent and a child table (parents switch on and off and change team; children are inserted, updated, moved and deleted, singly and in bulk, in transactions that commit or roll back) while clients follow and new ones are created half way. Ten definitions are compared with Postgres after each of three rounds: shapes with a subquery, plain and filtered shapes, live queries with a join, a GROUP BY over a join, a top-N, a count and an IN subquery. `CONCURRENT_SEED` picks another set of statements. |
| `storage-failures.security.ts` | Whatever happens to the server's own storage, a client is never left with rows that differ from Postgres without being told to start over, and a client that has to wait is told so in a way it retries. | The volume stops taking writes while transactions arrive, in two ways: it fills up (a 24 MB tmpfs; needs the right to mount, `SECURITY_NO_MOUNT=1` skips it) and writes fail with an I/O error (a file size limit on the server process). Then the volume gets room again and the server is restarted. Between two starts the storage is replaced by an older copy, emptied, loses the unsynced tail of its write-ahead file, or is damaged (cut in half, other bytes, unreadable blocks); and one 4 kB block is made unreadable at six places. Two shapes and two live queries, followers and new clients, are compared with Postgres each time. |
| `session-settings.security.ts` | Settings an operator attached to the server's role or database for the application's sake do not change what clients get: a timeout does not make a table impossible to sync, a table name without a schema means one table, and a filter selects what Postgres selects for the same text under that role (or is refused). | Eleven roles with settings that only change how a session behaves (idle timeouts, serializable by default, `standard_conforming_strings = off`, output formats, planner knobs), a role that is read-only by default, a 150 ms `statement_timeout` (and `transaction_timeout` on Postgres 17) with a 200,000-row table, three search paths with same-named tables in two schemas, and 17 date, time and interval filters under seven DateStyle, TimeZone and IntervalStyle settings. Every role is a superuser. |
| `row-keys.security.ts` | Two different rows of a table never become one row for a client, whatever their primary keys look like. | Text keys (one column and two) whose parts look alike once joined with a slash or a double quote, with empty parts, spaces, escapes, line breaks, case and composed letters; and one table per key type (15 types) with values a JavaScript value can lose: integers past 2^53, decimals past 17 digits, microseconds, arrays that differ only in quoting, bytea, jsonb. A shape and a live query on each, through updates, deletes, a key that changes hands in one transaction, and a restart. |
| `write-statements.security.ts` | Whatever statement wrote a row, and whatever the database wrote along with it, clients hold what Postgres holds. | One server follows four tables (parents, children with `ON UPDATE CASCADE ON DELETE CASCADE`, notes with `ON DELETE SET NULL`, an audit table filled by triggers and a rule) through 30 kinds of write, one per step: COPY, MERGE, `ON CONFLICT`, cascaded deletes and key changes, a BEFORE trigger that changes the row, a rule, a deferred trigger that writes at commit, savepoints, 200 sub-transactions, a row written several times in one transaction, two rows swapping keys, a writing CTE, updates that change nothing, a transaction that fails, a session killed mid-transaction, logical messages, writes with triggers off and in replica mode (an orphan row), two-phase commit (prepared, then committed or rolled back by another session; needs `max_prepared_transactions`, which the CI job sets, and is skipped otherwise), TRUNCATE with a refill in the same transaction, with `RESTART IDENTITY` and with `CASCADE`, and a mix of these while the server is stopped. Ten shapes (filtered, with a column list, with a subquery) and five live queries (joins, GROUP BY, top ten), followers and new clients, are compared with Postgres after every step. |
| `postgres-operations.security.ts` | The server is a good guest in the customer's Postgres when that is operated on: it does not hold up a shutdown, and after a crash, a restore or a failover clients hold what the database holds now or are told to start over. | Runs against a Postgres the suite starts itself (`own-postgres.ts`: local binaries, else a container; skipped where neither works, `SECURITY_NO_OWN_POSTGRES=1` forces that). A fast shutdown is timed with the server attached in four states (after a synced commit, after commits on another table, with nothing written since the last start, after both). Postgres is ended without a checkpoint under a busy writer and recovers, then again while the server is stopped: it sends transactions a second time, and no client may get a row twice. The data directory is put back to an earlier copy, under the running server and while it is stopped, followed by new writes. The primary is lost and a streaming standby is promoted and takes over its address: once with every commit, twice after missing the last ones (server running, server stopped), each followed by writes on the new primary. Three shapes and two live queries, followers and new clients, are compared with Postgres. |
| `role-login-loss.security.ts` | When the server's database login stops working (password changed, role locked, password expired, no connections left, REPLICATION taken away), clients are told to retry, the operator is told why, and the server recovers by itself once the login works. | Six scenarios side by side, each with its own role (no superuser) and server. The login is broken, every connection of the role is closed, the application keeps writing, and four seconds later the answers, the health check and the log are examined. Then the login is repaired and followers and new clients of a plain shape, a subquery shape and a live query are compared with Postgres. |

## How leaks are detected

Fixture rows carry upper-case markers (`ROWORG2N7`, `HIDDENCOL7`, `CANARY7`). Attack
payloads are lower-case and never spell a marker, so a marker in any response byte is a
leak, whatever shape the response has. `findLeak` in `fixtures.ts` is the oracle. Each
file starts with a control test that proves the oracle fires on a real leak, so a suite
that goes green because the fixture broke is caught.

Side effects are detected by fingerprinting the database (row digests, a trap table, a
trap role, an advisory lock) before and after the attacks.

## The TLS matrix

`tls.security.ts` reaches the real Postgres through `pg-tls-proxy.ts`, which answers the
TLS request itself and forwards the session. Certificates come from `tls-certs.ts`: made
with `openssl` when the tests start and deleted afterwards, nothing is checked in.

The oracle is libpq. `libpq()` in the test file encodes what `psql` does for each
`sslmode` against each kind of server (checked against `psql` 16 through the same
stand-in), and the scorecard prints the matrix with the cells that differ. Most tests
give the server the test authority through `NODE_EXTRA_CA_CERTS`, which needs no support
in the server, so the matrix also gates builds without `sslrootcert`.

The last group covers outages: the stand-in refuses, resets, fails the handshake, or
stops carrying bytes without closing anything (`freeze()`), and the tests check what
`/v1/health`, new shapes and new live queries answer.

## Known gaps

A test wrapped in `knownGap("reason")` documents a weakness that is not fixed yet. It
runs on every build and is reported as `todo` with its reason, so the gap stays visible
and the test starts passing the moment the fix lands. `SECURITY_STRICT=1` turns every
known gap into a failure; use it to check a fix and then remove the `knownGap` wrapper.

Open gaps as of December 2026: one `/v1/query` request can hang or exhaust the server
(#70), the first live query after a start needs about 650 MB for a moment (#71), client
mistakes answered with 5xx (#72), bearer-authorised responses marked publicly cacheable
(#73), `verify-ca`, `verify-full` with an IP address, `sslrootcert`, client certificates
and `PGSSL*` (fixed by PR #69), a mistyped `sslmode` connecting in plaintext and ignored
security options (#81), outages answered with 400 or 500 (#82; a failed login or a database out of connections is answered the same way, with the role's name), a frozen database never
being noticed (#83), storage files readable by other local accounts and no `nosniff`
header (#87), responses buffered whole for clients that do not read them (#89), a
mistyped `ELECTRIC_HTTPS` starting the server without TLS (#93), a dropped table still
being served and schema changes without a later write going unnoticed (#102), table
locks taken without a timeout, so a first shape can block the application's own queries
on that table (#103). 62 of the live SQL value cases differ from Postgres (#108): decimals are
computed as doubles, a division with a decimal operand is done as integer division, date
and interval arithmetic gives NULL, some casts and `COLLATE` are ignored, and text is
ordered by code point whatever the database's collation. A shape on a parent table makes
the application's `UPDATE` and `DELETE` fail on inherited children and on partitions
created later that have no key (#110). Partitions attached, detached or dropped under a
shape on the parent go unnoticed (#111). Generated columns go stale, an inherited child's
row carries the child's columns, a table without a key loses a row that still exists, and
`/v1/query` answers 500 for a table that cannot be published (#112). Row-level security that applies to the server's role is honoured by the first sync and ignored for later changes, so hidden rows reach clients, and `/v1/query` answers 500 when Postgres denies the role a table or column (#114). A publication that is dropped or altered while the server runs goes unnoticed: shapes and live queries go stale and `/v1/health` keeps answering 200 (#117). A live query on a partitioned table, or on a table others inherit from, never sees a change made in the child tables (#118). In a database with a libc locale, shape filters with `upper()`, `lower()` or `ILIKE` select other rows than Postgres for ß, İ, a final Σ and ligatures, and a row can enter a shape through an update that Postgres' own filter rejects (#119); live queries map case the same way, break words in `initcap()` at accented letters and do not match an emoji with one `_` (also #119). `/v1/query` answers 500 where `/v1/shape` answers 400 for a table the server's role cannot make syncable: not in the operator's publication, or without `REPLICA IDENTITY FULL` (#121). A commit that has been replicated but is not visible yet (every commit while it waits for a synchronous standby) never reaches a shape or live query created at that moment, nor a subquery shape that starts to select the row at that moment: the row is missing from followers and new clients until it is changed again (#126). After a log compaction a client that was following is sent rows it holds as inserts (#127). While the storage volume is full or its writes fail, `/v1/shape` answers 400, which ends a client's stream for good (#130), and live queries stay short of the commits that could not be stored (#95, the same cause as the crash loss). A damaged storage file ends the server at every start, or leaves new clients of one shape with a 500 for good and nothing in the log (#131). A statement timeout on the server's role makes any table whose first read takes longer impossible to sync, answered 503 on every attempt with nothing in the log (#132). A subquery in a shape's `where` reads the table the role's search path finds first and then follows `public`'s table (#133). Dates in a filter are read day-first and times in UTC whatever the role or database is set to, so `02/01/2026` selects other rows than in psql on a stock database (#134, a decision more than a bug). A live query on a table with a `numeric` primary key drops a row when two keys are the same double (#108, right on the branch of #122). A fast shutdown of Postgres does not finish while the server is attached and any WAL lies behind its last synced commit, because the server never confirms that WAL (#100, right on the branch of #101). A database put back to an earlier state (a backup, a volume snapshot) is not noticed: clients keep rows that no longer exist, changes made after the restore are skipped, and nobody is told to refetch; after a failover to a replica that was behind, clients refetch once and then every change on the new primary is skipped (#139, right on the branch of #140).

When you fix one, delete the wrapper in the same pull request. When you find a new
weakness, add the attack to `corpus.ts` (or a bomb to `resource.security.ts`) first, see
it fail, then fix it.

## Adding an attack

Attacks are data. Add a line to the right list in `corpus.ts` and every test that uses
the list picks it up. Keep payloads lower-case. If the server must reject the request
(rather than answer it without leaking), set `mustReject`.

## Environment

| Variable | Effect |
| --- | --- |
| `SECURITY_STRICT=1` | Known gaps fail. |
| `SECURITY_SERVER_RUNTIME=bun` | Run the server under Bun. |
| `SECURITY_FUZZ_SCALE=n` | Multiply the number of fuzz cases. |
| `FUZZ_SEED=n` | Seed for the fuzz cases (printed on every run). |
| `SECURITY_CHILD_LOG=file` | Append the server's output to a file. |
| `SECURITY_REPORT=file` | Append the resource scorecard and the TLS matrix as Markdown (CI job summary). |
| `SECURITY_SERVER_HEAP_MB=n` | Heap ceiling for servers that receive a resource bomb (default 1024). |
| `SECURITY_FROZEN_DB_BUDGET_S=n` | Seconds the server has to notice a database that went quiet (default 75). |
