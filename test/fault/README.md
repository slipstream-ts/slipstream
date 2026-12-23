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
| `replication-disconnect` | Chaos TCP proxy between slipstream-ts and Postgres: reset all connections, refuse connections for ~1s (PG down), `pg_terminate_backend` on the walsender | Live followers (full table + 2 filtered shapes) converge to Postgres; no duplicate inserts, no orphan updates/deletes, no must-refetch |
| `crash-restart` | `SIGKILL` the server (separate process, real HTTP) N times while a writer commits; kill during a 60k-row initial snapshot; `SIGTERM` with open long-polls | Same convergence checks, shape handles survive crashes, interrupted snapshots are served correctly, graceful shutdown < 10s |

`harness.ts` has the reusable pieces: `ChaosProxy`, `ShapeFollower` (a never-give-up HTTP
client that counts protocol anomalies), `RandomWriter`, `ChildServer`.

Files are named `*.fault.ts` so the default `npm test` / `bun test` runs stay fast.
