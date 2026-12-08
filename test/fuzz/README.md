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
| `where-differential.fuzz.ts` | yes | Random rows + random WHERE clauses; Postgres (`SELECT id ... WHERE`) is the oracle and the evaluator must select exactly the same rows. |
| `where-parser.fuzz.ts` | no | Mutated/garbage clauses compile or throw `SqlSyntaxError` (never a 500/crash; this is how the `left()` server crash was found); 3-valued-logic laws (double negation, commutativity, De Morgan, `IS TRUE/FALSE/UNKNOWN` partition). |
| `pgoutput.fuzz.ts` | no | Encode/decode round trip, truncated/bit-flipped/random frames never hang or over-allocate, assembler emits one ordered transaction per COMMIT. |

Files are named `*.fuzz.ts` so the default `npm test` / `bun test` runs stay fast.

## Known divergences (tracked, excluded by default)

`KNOWN_DIVERGENCES` in `where-differential.fuzz.ts` and `KNOWN_ERROR_KINDS` in
`where-parser.fuzz.ts` list the generator features that currently disagree with Postgres.
When you fix one, delete its entry so the fuzzer guards the fix.

Both lists are empty: the number and collation divergences from issue #17 are fixed. The
evaluator now types each expression like Postgres does (int / numeric / float / text), does
exact `numeric` and `int8` math, and rejects shapes (400) whose result depends on a non-"C"
text collation. Under `FUZZ_TEXT_COLLATION=en-US-x-icu` the differential suite skips (and
counts as `collationRejected`) the clauses a real server would refuse, and checks the rest.
