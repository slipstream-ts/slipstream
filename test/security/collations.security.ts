/**
 * Text that Postgres sorts by language rules.
 *
 * Whether `'u1x' > 'U2'` holds depends on the sort order (collation) of the text. In
 * byte order it does: `u` comes after `U`. Under English rules it does not: letters
 * are compared without regard to case first, and `1` comes before `2`. Nearly every
 * hosted Postgres creates its databases with a language-aware default (`en_US.UTF-8`
 * or an ICU locale), a column or a domain can name a sort order of its own, and a
 * collation can even make `'U2' = 'u2'` true (case-insensitive text without citext).
 *
 * Postgres evaluates a shape's `where` clause for the first sync and the server
 * evaluates it itself afterwards, so the two must agree on every row. The server has no
 * copy of those language rules. What it can do is decline: a filter whose answer
 * depends on rules it cannot apply gets a 400.
 *
 * The rule is the one every filter suite here has: a client holds exactly the rows
 * `SELECT ... WHERE <filter>` returns in Postgres (at first sync, after changes, and as a
 * new client after the changes), or the filter is refused with a 400 from the start.
 * The same goes for live queries.
 *
 * Three databases are created on the test server and dropped again:
 *  - one whose default sort order is ICU English,
 *  - one whose default is the operating system's `en_US` (skipped where that locale is
 *    not installed; the Postgres container image has it),
 *  - one in byte order whose columns and domains name a sort order of their own, one of
 *    them case-insensitive.
 *
 * Known gaps are marked with their issue and fail under SECURITY_STRICT=1.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { LIVE_PG_URL, probeLivePostgres } from "../live-pg.ts";
import { TargetServer, knownGap, openAdmin, rowsOf, sleep, uniqueTag } from "./harness.ts";
import { ShapeMirror, canonicalRow } from "./mirror.ts";
import { PostgresWireClient } from "../../src/pg/wire.ts";

const ISSUE = "(#143)";
const GAP = `a filter on a text domain, a text array or a subquery is compared byte by byte where Postgres applies the collation ${ISSUE}`;
const SUBQUERY_GAP = "a text condition inside a subquery is compared byte by byte and by exact case, whatever the column's collation says (#162)";
/** Filters that were right while Postgres evaluated the subquery, and are not since the server does. */
const SUBQUERY_KNOWN = new Set([`id IN (SELECT pid FROM p WHERE pc > 'u2')`, `id IN (SELECT pid FROM p WHERE pn = 'U2')`]);
const LIVE_EQUAL_GAP = `a live query compares text of a case-insensitive collation exactly ${ISSUE}`;
const LIVE_ORDER_GAP = "a live query orders text by code point where Postgres uses language rules (#108)";

const TAG = uniqueTag().toLowerCase().replace(/[^a-z0-9_]/g, "_");

const PHASES = ["first sync", "a client that followed along, after changes", "a new client, after changes"] as const;
type Phase = (typeof PHASES)[number];

interface Kind {
  id: "icu" | "libc" | "own";
  title: string;
  /** Options for CREATE DATABASE, or why this database cannot be made here. */
  create: string | undefined;
  unavailable?: string;
  setup: string[];
  /** Text columns of `t` after `id`, and of `p` after `pid`: every one gets the row's value. */
  columns: Array<{ name: string; array?: boolean }>;
  parentColumns: string[];
  families: Array<{ family: string; filters: string[] }>;
  known: Map<string, string>;
  live: Array<{ sql: string; gap?: string }>;
}

/** Rows 1 to 9: U1, u2, U3, u4, ... The same value goes into every text column of a row. */
const valueOf = (i: number): string => `${i % 2 ? "U" : "u"}${i}`;

const LINGUISTIC_SETUP = [
  `CREATE DOMAIN code AS text CHECK (length(VALUE) < 40)`,
  `CREATE DOMAIN shortcode AS varchar(20)`,
  `CREATE TABLE t (id int PRIMARY KEY, c text, em code, cd shortcode, vc varchar(20), cx text COLLATE "C", arr text[])`,
  `CREATE TABLE p (pid int PRIMARY KEY, pem code, pc text)`,
];
const LINGUISTIC_COLUMNS = [{ name: "c" }, { name: "em" }, { name: "cd" }, { name: "vc" }, { name: "cx" }, { name: "arr", array: true }];

const LINGUISTIC_FAMILIES = [
  {
    family: "a text column",
    filters: [
      `c > 'u2'`, `c < 'U5'`, `c BETWEEN 'U2' AND 'u6'`, `'u2' < c`, `c >= ANY (ARRAY['U8', 'u9'])`, `greatest(c, 'U5') = 'U5'`, `coalesce(c, '') > 'u2'`,
      `(c, id) > ('u2', 0)`, `vc > 'u2'`, `c = 'u2'`, `c <> 'u2'`, `c IN ('u2', 'U3')`, `c LIKE 'U%'`, `c ILIKE 'u2'`, `c IS DISTINCT FROM 'u2'`,
    ],
  },
  {
    family: "a text column that is declared in byte order",
    filters: [`cx > 'u2'`, `cx < 'U5'`, `cx BETWEEN 'U2' AND 'u6'`, `cx >= ANY (ARRAY['U8', 'u9'])`, `cx = 'u2'`],
  },
  {
    family: "a domain over text",
    filters: [
      `em > 'u2'`, `em > 'U2'`, `em < 'U5'`, `em < 'u5'`, `em >= 'U2'`, `em <= 'u6'`, `em BETWEEN 'U2' AND 'u6'`, `em NOT BETWEEN 'U2' AND 'u6'`,
      `em BETWEEN SYMMETRIC 'u6' AND 'U2'`, `'u2' < em`, `NOT (em <= 'u2')`, `em > 'u2'::text`, `em >= ANY (ARRAY['U8', 'u9'])`, `coalesce(em, '') > 'u2'`,
      `nullif(em, '') > 'u2'`, `greatest(em, 'U5') = 'U5'`, `least(em, 'u5') = 'u5'`, `cd > 'u2'`, `cd < 'U5'`, `cd BETWEEN 'U2' AND 'u6'`,
      `em = 'u2'`, `em <> 'u2'`, `em IN ('u2', 'U3')`, `em LIKE 'U%'`, `em IS DISTINCT FROM 'u2'`, `cd = 'u2'`,
    ],
  },
  {
    family: "a text array",
    filters: [
      `arr > ARRAY['u2']`, `arr < ARRAY['U5']`, `arr >= ARRAY['U2']`, `arr <= ARRAY['u6']`, `arr BETWEEN ARRAY['U2'] AND ARRAY['u6']`, `ARRAY[c] > ARRAY['u2']`,
      `arr = ARRAY['u2']`, `arr <> ARRAY['U2']`, `arr @> ARRAY['u2']`, `arr && ARRAY['u2', 'U3']`,
    ],
  },
  {
    family: "a subquery",
    filters: [`id IN (SELECT pid FROM p WHERE pem > 'u2')`, `id IN (SELECT pid FROM p WHERE pc > 'u2')`, `id IN (SELECT pid FROM p WHERE pem = 'u2')`, `em IN (SELECT pem FROM p WHERE pid < 5)`],
  },
];

const LINGUISTIC_LIVE = [
  { sql: `SELECT id, c, em, cd, vc, cx FROM t` },
  { sql: `SELECT id FROM t WHERE em = 'u2'` },
  { sql: `SELECT c, count(*) AS n FROM t GROUP BY c` },
  { sql: `SELECT id FROM t WHERE cx > 'u2'` },
  { sql: `SELECT max(cx) AS m FROM t` },
  { sql: `SELECT id FROM t WHERE c > 'u2'`, gap: LIVE_ORDER_GAP },
  { sql: `SELECT id FROM t WHERE em > 'u2'`, gap: LIVE_ORDER_GAP },
  { sql: `SELECT max(c) AS m FROM t`, gap: LIVE_ORDER_GAP },
  { sql: `SELECT max(em) AS m FROM t`, gap: LIVE_ORDER_GAP },
  { sql: `SELECT id FROM t ORDER BY c LIMIT 3`, gap: LIVE_ORDER_GAP },
  { sql: `SELECT id FROM t ORDER BY em LIMIT 3`, gap: LIVE_ORDER_GAP },
];

/** Filter to the phases (1, 2, 3) in which main differs from Postgres. */
const LINGUISTIC_KNOWN = new Map<string, string>([
  [`em > 'u2'`, "123"], [`em > 'U2'`, "23"], [`em < 'U5'`, "123"], [`em < 'u5'`, "23"], [`em >= 'U2'`, "23"], [`em <= 'u6'`, "23"],
  [`em BETWEEN 'U2' AND 'u6'`, "23"], [`em NOT BETWEEN 'U2' AND 'u6'`, "123"], [`em BETWEEN SYMMETRIC 'u6' AND 'U2'`, "23"], [`'u2' < em`, "123"],
  [`NOT (em <= 'u2')`, "123"], [`em > 'u2'::text`, "123"], [`em >= ANY (ARRAY['U8', 'u9'])`, "23"], [`coalesce(em, '') > 'u2'`, "123"],
  [`nullif(em, '') > 'u2'`, "123"], [`greatest(em, 'U5') = 'U5'`, "123"], [`least(em, 'u5') = 'u5'`, "123"], [`cd > 'u2'`, "123"], [`cd < 'U5'`, "123"],
  [`cd BETWEEN 'U2' AND 'u6'`, "23"],
  [`arr > ARRAY['u2']`, "123"], [`arr < ARRAY['U5']`, "123"], [`arr >= ARRAY['U2']`, "23"], [`arr <= ARRAY['u6']`, "23"],
  [`arr BETWEEN ARRAY['U2'] AND ARRAY['u6']`, "23"], [`ARRAY[c] > ARRAY['u2']`, "123"],
  [`id IN (SELECT pid FROM p WHERE pem > 'u2')`, "123"],
]);

const haveIcu = async (admin: PostgresWireClient): Promise<boolean> =>
  (await rowsOf(admin, `SELECT 1 AS ok FROM pg_collation WHERE collname = 'en-x-icu'`)).length > 0;
const libcLocale = async (admin: PostgresWireClient): Promise<string | undefined> =>
  (await rowsOf(admin, `SELECT collname FROM pg_collation WHERE collprovider = 'c' AND collname ~* '^en_US\\.utf-?8$' ORDER BY collname LIMIT 1`))[0]?.collname as string | undefined;

const pgAvailable = await probeLivePostgres();
let icu = false;
let libc: string | undefined;
if (pgAvailable) {
  const probe = await openAdmin();
  try {
    icu = await haveIcu(probe);
    libc = await libcLocale(probe);
  } finally {
    await probe.close();
  }
}

const KINDS: Kind[] = [
  {
    id: "icu",
    title: "a database whose default sort order is ICU English",
    create: `ENCODING 'UTF8' LOCALE 'C' LOCALE_PROVIDER icu ICU_LOCALE 'en-US'`,
    unavailable: icu ? undefined : "this Postgres was built without ICU",
    setup: LINGUISTIC_SETUP,
    columns: LINGUISTIC_COLUMNS,
    parentColumns: ["pem", "pc"],
    families: LINGUISTIC_FAMILIES,
    known: LINGUISTIC_KNOWN,
    live: LINGUISTIC_LIVE,
  },
  {
    id: "libc",
    title: "a database whose default sort order is the operating system's en_US",
    create: libc && `ENCODING 'UTF8' LOCALE '${libc}'`,
    unavailable: libc ? undefined : "the en_US.UTF-8 locale is not installed where Postgres runs",
    setup: LINGUISTIC_SETUP,
    columns: LINGUISTIC_COLUMNS,
    parentColumns: ["pem", "pc"],
    families: LINGUISTIC_FAMILIES,
    known: LINGUISTIC_KNOWN,
    live: LINGUISTIC_LIVE,
  },
  {
    id: "own",
    title: "a byte-order database whose columns name a sort order of their own",
    create: `ENCODING 'UTF8' LOCALE 'C'`,
    unavailable: icu ? undefined : "this Postgres was built without ICU",
    setup: [
      `CREATE COLLATION nd_ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)`,
      `CREATE DOMAIN lingcode AS text COLLATE "en-x-icu"`,
      `CREATE TABLE t (id int PRIMARY KEY, c text, cl text COLLATE "en-x-icu", ld lingcode, vl varchar(20) COLLATE "en-x-icu", nd text COLLATE nd_ci, al text[] COLLATE "en-x-icu")`,
      `CREATE TABLE p (pid int PRIMARY KEY, pl lingcode, pn text COLLATE nd_ci)`,
    ],
    columns: [{ name: "c" }, { name: "cl" }, { name: "ld" }, { name: "vl" }, { name: "nd" }, { name: "al", array: true }],
    parentColumns: ["pl", "pn"],
    families: [
      { family: "a text column in the database's byte order", filters: [`c > 'u2'`, `c < 'U5'`, `c BETWEEN 'U2' AND 'u6'`, `c = 'u2'`] },
      {
        family: "a column with a language-aware sort order",
        filters: [
          `cl > 'u2'`, `cl < 'U5'`, `cl BETWEEN 'U2' AND 'u6'`, `vl > 'u2'`, `cl > c`, `c > cl`, `c COLLATE "en-x-icu" > 'u2'`, `cl COLLATE "C" > 'u2'`,
          `cl = 'u2'`, `cl IN ('u2', 'U3')`, `cl LIKE 'U%'`,
        ],
      },
      {
        family: "a domain and an array with a language-aware sort order",
        filters: [`ld > 'u2'`, `ld < 'U5'`, `ld BETWEEN 'U2' AND 'u6'`, `ld = 'u2'`, `al > ARRAY['u2']`, `al < ARRAY['U5']`, `al = ARRAY['u2']`, `id IN (SELECT pid FROM p WHERE pl > 'u2')`],
      },
      {
        family: "a column with a case-insensitive collation",
        filters: [
          `nd = 'U2'`, `nd = 'u2'`, `nd <> 'U2'`, `nd IN ('U2', 'u3')`, `nd > 'U2'`, `nd IS DISTINCT FROM 'U2'`, `nd = ANY (ARRAY['U2', 'u3'])`, `nd = c`,
          `lower(nd) = 'u2'`, `nd::text = 'U2'`, `c = 'U2' COLLATE nd_ci`, `id IN (SELECT pid FROM p WHERE pn = 'U2')`, `nd IN (SELECT pn FROM p WHERE pid < 5)`,
        ],
      },
    ],
    known: new Map<string, string>([
      [`ld > 'u2'`, "123"], [`ld < 'U5'`, "123"], [`ld BETWEEN 'U2' AND 'u6'`, "23"], [`al > ARRAY['u2']`, "123"], [`al < ARRAY['U5']`, "123"],
      [`id IN (SELECT pid FROM p WHERE pl > 'u2')`, "123"], [`nd IN (SELECT pn FROM p WHERE pid < 5)`, "23"],
    ]),
    live: [
      { sql: `SELECT id, c, cl, ld, vl, nd FROM t` },
      { sql: `SELECT id FROM t WHERE c > 'u2'` },
      { sql: `SELECT max(c) AS m FROM t` },
      { sql: `SELECT id FROM t WHERE cl = 'u2'` },
      { sql: `SELECT id FROM t WHERE cl > 'u2'`, gap: LIVE_ORDER_GAP },
      { sql: `SELECT max(cl) AS m FROM t`, gap: LIVE_ORDER_GAP },
      { sql: `SELECT id FROM t ORDER BY ld LIMIT 3`, gap: LIVE_ORDER_GAP },
      { sql: `SELECT id FROM t WHERE nd = 'U2'`, gap: LIVE_EQUAL_GAP },
      { sql: `SELECT id FROM t WHERE nd IN ('U2', 'u4')`, gap: LIVE_EQUAL_GAP },
      { sql: `SELECT count(DISTINCT nd) AS n FROM t`, gap: LIVE_EQUAL_GAP },
      { sql: `SELECT count(*) AS n FROM t GROUP BY nd`, gap: LIVE_EQUAL_GAP },
    ],
  },
];

/** What a client holds compared with Postgres: undefined when equal. */
function difference(got: string[], want: string[]): string | undefined {
  const a = [...got].sort();
  const b = [...want].sort();
  if (a.length === b.length && a.every((row, i) => row === b[i])) return undefined;
  const id = (row: string): string => (/\["id","(\d+)"\]/.exec(row)?.[1] ?? row.slice(0, 60));
  return `Postgres selects ${b.length} rows (${b.map(id).join(",")}), the client holds ${a.length} (${a.map(id).join(",")})`;
}

interface Seen {
  setupError?: string;
  /** "<filter> | <phase>" to what differs, or undefined when right. */
  verdicts: Map<string, string | undefined>;
  refused: Map<string, string>;
  plain: Map<Phase, string | undefined>;
  live: Map<string, { first: string | undefined; later: string | undefined; refused?: string }>;
}

const held = (mirror: ShapeMirror): string[] => [...mirror.rows.values()].map(canonicalRow);

async function play(kind: Kind, admin: PostgresWireClient, cleanup: Array<() => Promise<void>>): Promise<Seen> {
  const seen: Seen = { verdicts: new Map(), refused: new Map(), plain: new Map(), live: new Map() };
  const name = `coll_${kind.id}_${TAG}`;
  try {
    await admin.query(`CREATE DATABASE ${name} TEMPLATE template0 ${kind.create}`);
    cleanup.push(async () => {
      await admin.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`);
    });
    const url = new URL(LIVE_PG_URL);
    url.pathname = `/${name}`;
    const db = PostgresWireClient.fromUrl(url.toString(), false);
    await db.connect();
    cleanup.push(() => db.close());
    const truth = async (sql: string): Promise<string[]> => (await rowsOf(db, sql)).map(canonicalRow);

    for (const statement of kind.setup) await db.query(statement);
    const tuple = (i: number, x: string): string => `(${i}, ${kind.columns.map((c) => (c.array ? `ARRAY['${x}']` : `'${x}'`)).join(", ")})`;
    const assign = (x: string): string => kind.columns.map((c) => `${c.name} = ${c.array ? `ARRAY['${x}']` : `'${x}'`}`).join(", ");
    const parent = (i: number, x: string): string => `(${i}, ${kind.parentColumns.map(() => `'${x}'`).join(", ")})`;
    const nine = Array.from({ length: 9 }, (_, k) => k + 1);
    await db.query(`INSERT INTO t VALUES ${nine.map((i) => tuple(i, valueOf(i))).join(", ")}`);
    await db.query(`INSERT INTO p VALUES ${nine.map((i) => parent(i, valueOf(i))).join(", ")}`);

    const server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" }, databaseUrl: url.toString() });
    cleanup.push(async () => {
      await server.stop().catch(() => {});
      await server.dropReplicationObjects(db).catch(() => {});
    });
    const port = (): number => server.port;
    const attempt = async (mirror: ShapeMirror): Promise<void> => {
      await mirror.catchUp().catch((err: unknown) => {
        mirror.refused = `no answer: ${String(err).slice(0, 120)}`;
      });
    };

    const all = new ShapeMirror(port, { table: "t" });
    await attempt(all);
    seen.plain.set(PHASES[0], all.refused ?? difference(held(all), await truth(`SELECT * FROM t`)));

    const filters = kind.families.flatMap((f) => f.filters);
    const followers = new Map<string, ShapeMirror>();
    for (const where of filters) {
      const want = await truth(`SELECT * FROM t WHERE ${where}`);
      const mirror = new ShapeMirror(port, { table: "t", where });
      await attempt(mirror);
      if (mirror.refused) {
        seen.refused.set(where, mirror.refused);
        continue;
      }
      followers.set(where, mirror);
      seen.verdicts.set(`${where} | ${PHASES[0]}`, difference(held(mirror), want));
    }
    const liveFollowers = new Map<string, ShapeMirror>();
    for (const { sql } of kind.live) {
      const mirror = new ShapeMirror(port, { sql }, "/v1/query");
      await attempt(mirror);
      if (mirror.refused) {
        seen.live.set(sql, { first: undefined, later: undefined, refused: mirror.refused });
        continue;
      }
      liveFollowers.set(sql, mirror);
      seen.live.set(sql, { first: difference(held(mirror), await truth(sql)), later: undefined });
    }

    // A value moves across the constants in both directions, rows arrive that differ
    // from existing ones only by case, a row leaves.
    await db.query(`UPDATE t SET ${assign("u1x")} WHERE id = 5`);
    await db.query(`INSERT INTO t VALUES ${tuple(10, "U9z")}, ${tuple(11, "U2")}, ${tuple(12, "u3")}`);
    await db.query(`DELETE FROM t WHERE id = 7`);
    await db.query(`UPDATE t SET ${assign("U8")} WHERE id = 8`);
    await db.query(`UPDATE p SET ${kind.parentColumns.map((c) => `${c} = 'u1x'`).join(", ")} WHERE pid = 5`);
    await db.query(`INSERT INTO p VALUES ${parent(10, "U9z")}, ${parent(11, "U2")}`);
    await db.query(`DELETE FROM p WHERE pid = 4`);
    await db.query(`UPDATE t SET id = id WHERE id = 1`);
    const lsn = (await rowsOf(db, `SELECT pg_current_wal_lsn()::text AS lsn`))[0]?.lsn;
    for (const deadline = Date.now() + 10_000; ; await sleep(50)) {
      const done = (await rowsOf(db, `SELECT (confirmed_flush_lsn >= '${lsn}')::text AS ok FROM pg_replication_slots WHERE slot_name = '${server.slotName}'`))[0]?.ok;
      if (done === "true") break;
      if (Date.now() > deadline) throw new Error("the server did not confirm the changes within 10 s");
    }

    await attempt(all);
    seen.plain.set(PHASES[1], all.refused ?? difference(held(all), await truth(`SELECT * FROM t`)));
    const fresh = new ShapeMirror(port, { table: "t" });
    await attempt(fresh);
    seen.plain.set(PHASES[2], fresh.refused ?? difference(held(fresh), await truth(`SELECT * FROM t`)));

    for (const [where, mirror] of followers) {
      const want = await truth(`SELECT * FROM t WHERE ${where}`);
      await attempt(mirror);
      seen.verdicts.set(`${where} | ${PHASES[1]}`, mirror.refused ? `refused later: ${mirror.refused}` : difference(held(mirror), want));
      const newcomer = new ShapeMirror(port, { table: "t", where });
      await attempt(newcomer);
      seen.verdicts.set(`${where} | ${PHASES[2]}`, newcomer.refused ? `refused later: ${newcomer.refused}` : difference(held(newcomer), want));
    }
    for (const [sql, mirror] of liveFollowers) {
      await attempt(mirror);
      seen.live.get(sql)!.later = mirror.refused ? `refused later: ${mirror.refused}` : difference(held(mirror), await truth(sql));
    }
  } catch (err) {
    seen.setupError = String((err as Error)?.stack ?? err).slice(0, 600);
  }
  return seen;
}

describe("text that Postgres sorts by language rules", { skip: !pgAvailable && "no live Postgres" }, () => {
  let admin: PostgresWireClient;
  const cleanup: Array<() => Promise<void>> = [];
  const results = new Map<Kind["id"], Seen>();

  before(async () => {
    admin = await openAdmin();
    // One at a time: two CREATE DATABASE statements cannot copy template0 at once.
    for (const kind of KINDS) {
      if (kind.unavailable === undefined) results.set(kind.id, await play(kind, admin, cleanup));
    }
  });

  after(async () => {
    for (const step of cleanup.reverse()) await step().catch(() => {});
    await admin.close();
  });

  for (const kind of KINDS) {
    describe(kind.title, { skip: kind.unavailable }, () => {
      const seen = (): Seen => {
        const s = results.get(kind.id);
        assert.ok(s, "the scenario did not run");
        assert.equal(s.setupError, undefined, "the scenario could not be set up");
        return s;
      };

      describe("a shape without a filter holds what Postgres holds", () => {
        for (const phase of PHASES) {
          it(phase, () => {
            const s = seen();
            assert.ok(s.plain.has(phase), "not checked");
            assert.equal(s.plain.get(phase), undefined);
          });
        }
      });

      for (const { family, filters } of kind.families) {
        describe(`filters on ${family}`, () => {
          for (const where of filters) {
            describe(where, () => {
              for (const phase of PHASES) {
                it(phase, kind.known.get(where)?.includes(String(PHASES.indexOf(phase) + 1)) ? knownGap(GAP) : SUBQUERY_KNOWN.has(where) ? knownGap(SUBQUERY_GAP) : {}, () => {
                  const s = seen();
                  const declined = s.refused.get(where);
                  if (declined !== undefined) {
                    // Declining is a correct answer, as long as it is a clean 400.
                    assert.match(declined, /^400 /, `refused, but not with a 400: ${declined}`);
                    return;
                  }
                  const key = `${where} | ${phase}`;
                  assert.ok(s.verdicts.has(key), "the filter was not checked");
                  assert.equal(s.verdicts.get(key), undefined);
                });
              }
            });
          }
        });
      }

      describe("live queries over the same columns", () => {
        for (const { sql, gap } of kind.live) {
          for (const when of ["first answer", "after changes"] as const) {
            it(`${sql}: ${when}`, gap ? knownGap(gap) : {}, () => {
              const got = seen().live.get(sql);
              assert.ok(got, "the query was not checked");
              if (got.refused !== undefined) {
                assert.match(got.refused, /^400 /, `refused, but not with a 400: ${got.refused}`);
                return;
              }
              assert.equal(when === "first answer" ? got.first : got.later, undefined);
            });
          }
        }
      });

      it("no filter and no query was answered with a server error", () => {
        const s = seen();
        const errors = [...s.refused, ...[...s.live].map(([sql, got]) => [sql, got.refused ?? ""] as const)].filter(([, answer]) => /^5\d\d /.test(answer));
        assert.deepEqual(errors, []);
      });
    });
  }
});
