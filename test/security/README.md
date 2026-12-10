# Security suite

Black-box security tests. Each file starts the real server (`src/cli.ts`) as a child
process and attacks it over TCP, the way a stranger on the network would. The tests
import nothing from `src/` except the Postgres client they use to set up and inspect the
database, so they keep working when the server's internals are rewritten.

```sh
npm run test:security                  # about 3 minutes, needs Postgres (see test/live-pg.ts)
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

## How leaks are detected

Fixture rows carry upper-case markers (`ROWORG2N7`, `HIDDENCOL7`, `CANARY7`). Attack
payloads are lower-case and never spell a marker, so a marker in any response byte is a
leak, whatever shape the response has. `findLeak` in `fixtures.ts` is the oracle. Each
file starts with a control test that proves the oracle fires on a real leak, so a suite
that goes green because the fixture broke is caught.

Side effects are detected by fingerprinting the database (row digests, a trap table, a
trap role, an advisory lock) before and after the attacks.

## Known gaps

A test wrapped in `knownGap("reason")` documents a weakness that is not fixed yet. It
runs on every build and is reported as `todo` with its reason, so the gap stays visible
and the test starts passing the moment the fix lands. `SECURITY_STRICT=1` turns every
known gap into a failure; use it to check a fix and then remove the `knownGap` wrapper.

Open gaps as of December 2026: one `/v1/query` request can hang or exhaust the server
(#70), the first live query after a start needs about 650 MB for a moment (#71), client
mistakes answered with 5xx (#72), bearer-authorised responses marked publicly cacheable
(#73).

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
| `SECURITY_REPORT=file` | Append the resource scorecard as Markdown (CI job summary). |
| `SECURITY_SERVER_HEAP_MB=n` | Heap ceiling for servers that receive a resource bomb (default 1024). |
