# Compatibility

`electric-ts` implements the HTTP API of the ElectricSQL v1 sync service. Anything that talks to Electric over `GET /v1/shape` should be able to talk to `electric-ts` by changing the URL. This page says what has been checked, and how.

## Clients

| Client | Version checked | Status |
| :--- | :--- | :--- |
| [`@electric-sql/client`](https://www.npmjs.com/package/@electric-sql/client) | 1.5.28 | All 699 tests of the unmodified upstream test suite pass against a live `electric-ts` server. |
| [`@electric-sql/react`](https://www.npmjs.com/package/@electric-sql/react) (`useShape`) | 1.0.57 | A thin wrapper over the client above. Not tested separately. |
| [`@tanstack/electric-db-collection`](https://www.npmjs.com/package/@tanstack/electric-db-collection) with TanStack DB | 1.0.0-rc.1.7 | Checked by hand: eager sync, `on-demand` sync, live queries with filters, and `awaitTxId`. Not in CI yet. |
| Other Electric clients (Elixir, community clients) | | Not tried. |

`@electric-sql/client` 1.5.28 is the newest version on npm at the time of writing (December 2026).

### How the client suite is run

`npm run test:setup -- --upstream` clones the upstream repository at the tag `@electric-sql/client@1.5.28`. `npm run test:upstream` then starts an `electric-ts` server against your local Postgres and runs upstream's own Vitest suite against it. The tests are not modified. Details are in [Development and testing](development.md#upstream-client-suite).

This suite covers the client-visible protocol: initial sync, pagination, long-polling, SSE, offsets and handles, `409` handling, caching headers, `WHERE` clauses and parameters, column selection, `replica=full`, subset snapshots, subqueries with move-in and move-out, and error responses.

It does not prove that the server is equivalent to upstream in every other respect. Upstream's server-side test suite is written in Elixir and cannot be run against `electric-ts`. Parts of it have been ported by hand into `test/upstream-*.test.ts`.

## HTTP API

### Endpoints

| Method and path | Purpose |
| :--- | :--- |
| `GET /v1/shape` | Sync a shape: initial snapshot, catch-up, and live updates. |
| `POST /v1/shape` | The same, with subset snapshot parameters in a JSON body. |
| `DELETE /v1/shape` | Delete a shape (by `table` and definition, or by `handle`). Clients of it get a `409` and refetch. |
| `OPTIONS /v1/shape` | CORS preflight. |
| `GET /v1/health` | `200 {"status":"active"}` when replication is connected. `503` with `starting` or `draining` otherwise. |

Not part of the Electric API, and specific to `electric-ts`: `/dashboard` and `/dashboard/api/*`.

### Query parameters

| Parameter | |
| :--- | :--- |
| `table` | Table name, optionally schema-qualified (`myschema.items`). Required. Partitioned tables and individual partitions both work. |
| `offset` | `-1` for the start of the shape, an offset from a previous response, or `now` to skip history. Required. |
| `handle` | The shape handle from a previous response. Required unless `offset` is `-1` or `now`. |
| `where`, `params` | Filter and its positional parameters (`params[1]=...`, or `params` as a JSON object). |
| `columns` | Comma-separated column list. It must include every primary key column, or the request is rejected with a `400`. |
| `replica` | `default` (changed columns only on update) or `full` (whole row, plus `old_value`). |
| `live` | `true` to wait for new changes (long-polling, up to 20 seconds). |
| `live_sse` | With `live=true`, stream changes as Server-Sent Events. `experimental_live_sse` is accepted as an alias. |
| `cursor` | Cache-busting cursor for live requests, echoed from `electric-cursor`. |
| `log` | `full` (default) or `changes_only`. |
| `subset__where`, `subset__params`, `subset__order_by`, `subset__limit`, `subset__offset` | Subset snapshots, used by TanStack DB's on-demand mode. |
| `secret` | The shared secret, as an alternative to the `Authorization` header. |

Parameters the server does not know are ignored. That includes Electric Cloud's `source_id`.

### Response headers

`electric-handle`, `electric-offset`, `electric-schema`, `electric-up-to-date`, `electric-cursor`, `electric-snapshot` and `electric-has-data`, plus `etag` and `cache-control` with the same structure as upstream. `If-None-Match` revalidation returns `304`. Responses of 1 KB or more are gzip-compressed when the client accepts it.

### Status codes

| Status | Meaning |
| :--- | :--- |
| `200` | Shape log data. |
| `304` | Not modified (ETag matched). |
| `400` | Invalid request, for example an unknown table or an unsupported `WHERE` clause. The body says which field and why. |
| `401`, `403` | Missing or wrong secret, or refused by the auth file. |
| `409` | The shape handle is no longer valid. The client must refetch from `offset=-1` with the handle in the response. The official clients do this on their own. |
| `503` | The server is shutting down. Clients retry. |

## Where behaviour differs

The protocol is the same, but the set of `WHERE` clauses the server accepts is narrower than upstream's, and some column types are compared differently. If your shapes filter on text ranges, dates, UUIDs, enums or JSON, read [Limitations: WHERE clauses](limitations.md#where-clauses) before switching.

## Moving from Electric Cloud or self-hosted Electric

`electric-ts` uses its own replication slot and publication names (`electric_ts_slot_default`, `electric_ts_publication_default`), so it can run against the same database as an existing Electric while you try it.

1. **Check Postgres.** If Electric already works against your database, the requirements are met: `wal_level = logical` and a role with `REPLICATION`. Make sure there is a free replication slot (`max_replication_slots`).
2. **Start `electric-ts`** with the same direct `DATABASE_URL` and an `ELECTRIC_SECRET` of your choosing. See [Deploying](deploying.md).
3. **Point your proxy at it.** In the backend route that forwards shape requests, change the Electric URL to your `electric-ts` URL and send your new secret. If you were on Electric Cloud, you can drop the `source_id` parameter; it is ignored if you leave it.
4. **Let clients refetch.** Shape handles are not shared between servers. On their first request to the new server, existing clients get a `409` and reload each shape once. There is nothing to change in client code.
5. **Check your shapes.** Request each of your shape definitions once and look for `400` responses. Compare the row counts for shapes that filter on dates, UUIDs or enums.
6. **Clean up the old one.** After you turn the old Electric off, drop its replication slot and publication (by default `electric_slot_default` and `electric_publication_default`), or the slot will hold WAL until the database disk fills:

   ```sql
   SELECT pg_drop_replication_slot('electric_slot_default');
   DROP PUBLICATION IF EXISTS electric_publication_default;
   ```

Going the other way is the same procedure in reverse.
