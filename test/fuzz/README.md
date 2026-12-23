# Fuzz & property tests

```bash
npm run test:fuzz                          # quick run (~2s), random seed
FUZZ_SEED=123 npm run test:fuzz            # reproduce a failure (every suite prints its seed)
FUZZ_SCALE=20 npm run test:fuzz            # 20x more cases (nightly CI)
FUZZ_WHERE_ALL=1 npm run test:fuzz         # also exercise known, tracked divergences
FUZZ_WHERE_ENABLE=unicodeText npm run test:fuzz   # re-enable one known divergence
FUZZ_TEXT_COLLATION=en-US-x-icu npm run test:fuzz # linguistic collation: clauses that depend on it must be rejected
```

| Suite | Needs PG | What it checks |
| --- | --- | --- |
| `where-differential.fuzz.ts` | yes | Random rows + random WHERE clauses; Postgres (`SELECT id ... WHERE`) is the oracle and the evaluator must select exactly the same rows. Covers numbers, text, booleans, date/time types, interval, uuid, an enum, bytea, jsonb (equality and `@>`/`<@`) and arrays of them. |
| `where-parser.fuzz.ts` | no | Mutated/garbage clauses compile or throw `SqlSyntaxError` (never a 500/crash; this is how the `left()` server crash was found); 3-valued-logic laws (double negation, commutativity, De Morgan, `IS TRUE/FALSE/UNKNOWN` partition). |
| `pgoutput.fuzz.ts` | no | Encode/decode round trip, truncated/bit-flipped/random frames never hang or over-allocate, assembler emits one ordered transaction per COMMIT. |

Files are named `*.fuzz.ts` so the default `npm test` / `bun test` runs stay fast.

## Known divergences (tracked, excluded by default)

`KNOWN_DIVERGENCES` in `where-differential.fuzz.ts` and `KNOWN_ERROR_KINDS` in
`where-parser.fuzz.ts` list the generator features that currently disagree with Postgres.
When you fix one, delete its entry so the fuzzer guards the fix.

Both lists are empty: the number and collation divergences from issue #17 are fixed, and so
are the date/time, interval, uuid, enum and bytea ones (constants written as `'2026-1-1'`,
`'24 hours'` or an upper-case uuid, enum order, BC and infinite dates).

The differential suite prepares each clause the way shape creation does: type checks first
(`typeProblems`, a 400), then `resolveWhereConstants`, which asks Postgres for the canonical
text of every constant compared with a date/time, interval, uuid, enum, bytea or jsonb value. A
clause Postgres runs but slipstream-ts refuses is a failure unless its reason is listed in
`KNOWN_UNSUPPORTED` (today: `@>`, `<@`, `&&` on `interval[]`). The offline suites can't ask
Postgres, so they skip clauses with a constant only Postgres can read.

The oracle connection applies the same session settings as the snapshot and replication
connections (`applyDisplaySettings`: ISO dates, UTC, `iso_8601` intervals), because the
evaluator reads column values in exactly that form.

The evaluator types each expression like Postgres does (int / numeric / float / text), does
exact `numeric` and `int8` math, and rejects shapes (400) whose result depends on a non-"C"
text collation. Under `FUZZ_TEXT_COLLATION=en-US-x-icu` the differential suite skips (and
counts as `collationRejected`) the clauses a real server would refuse, and checks the rest.
