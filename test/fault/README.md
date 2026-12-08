# Fault-injection tests

Need a live Postgres (`npm run test:setup`). Each test creates its own table, slot and
publication and drops them afterwards.

```bash
npm run test:fault                    # ~45s
FAULT_ROUNDS=12 npm run test:fault    # more crashes / disconnects per test (nightly CI)
FAULT_STRICT=1 npm run test:fault     # turn tracked `todo` tests into hard failures
FAULT_CHILD_LOG=/tmp/e.log npm run test:fault   # keep the child server's full output
```

| Test | Fault | Asserts |
| --- | --- | --- |
| `replication-disconnect` | Chaos TCP proxy between electric-ts and Postgres: reset all connections, refuse connections for ~1s (PG down), `pg_terminate_backend` on the walsender | Live followers (full table + 2 filtered shapes) converge to Postgres; no duplicate inserts, no orphan updates/deletes, no must-refetch |
| `crash-restart` | `SIGKILL` the server (separate process, real HTTP) N times while a writer commits; kill during a 60k-row initial snapshot; `SIGTERM` with open long-polls | Same convergence checks, shape handles survive crashes, interrupted snapshots are served correctly, graceful shutdown < 10s |

## Chaos soak

`chaos-soak.ts` is a script, not a test file: it runs for as long as you ask, with many shapes
and clients, a steady writer, and a random fault every few seconds (SIGKILL, SIGTERM, walsender
kill, every Postgres connection reset, Postgres unreachable for a while, the process frozen with
SIGSTOP). Every `--checkpoint` seconds the writer pauses and every client must match Postgres
exactly.

```bash
node test/fault/chaos-soak.ts --duration 600                       # default mix, 120 clients
node test/fault/chaos-soak.ts --duration 600 --strict-ops --env ELECTRIC_AUTO_COMPACT_THRESHOLD=0
node test/fault/chaos-soak.ts --fresh-shapes 10                    # new shapes created during faults
node test/fault/chaos-soak.ts --subquery --allow-refetch           # a subquery shape, tenants switching on and off
node test/fault/chaos-soak.ts --allow-refetch --env ELECTRIC_MAX_SHAPES=60 --env ELECTRIC_SHAPE_TTL_SECONDS=15
node test/fault/chaos-soak.ts --seed 7 --faults kill,term --fault-every 3 --out /tmp/chaos.json
node test/fault/chaos-soak.ts --repo ../other-checkout             # same test, another revision's server
```

It exits 1 when a checkpoint does not converge, an offset goes backwards (a replayed commit), a
handle changes without a 409, or a client is told to refetch (unless `--allow-refetch`).
`--strict-ops` also fails on any duplicate insert or any update/delete for a row the client
never had. That only makes sense with compaction off (`ELECTRIC_AUTO_COMPACT_THRESHOLD=0`) and
without `--subquery`: a compacted log legitimately gives a new client the tombstone of a row it
never saw and a lagging client one merged insert for a row it holds, and subquery shapes decide
membership with tags.

`harness.ts` has the reusable pieces: `ChaosProxy`, `ShapeFollower` (a never-give-up HTTP
client that counts protocol anomalies), `RandomWriter`, `ChildServer`.

Files are named `*.fault.ts` so the default `npm test` / `bun test` runs stay fast.
