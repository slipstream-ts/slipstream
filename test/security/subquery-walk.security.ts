/**
 * Filters with subqueries, walked at random.
 *
 * A shape whose filter looks into another table is the hardest thing this server
 * keeps right: a write to that other table moves rows in and out of the shape without
 * touching them. The other suites check one subquery form and a fixed list of writes.
 * This one takes every form the server accepts (IN, NOT IN, a subquery inside a
 * subquery, two subqueries joined by AND and by OR, a pair of columns, a subquery that
 * returns NULLs and repeats, one on the shape's own table, one with a parameter) and
 * drives them with seeded random transactions over three tables: organisations,
 * parents and children. Each transaction has one to four statements, anywhere in the
 * three tables: flips, re-parenting, deletes, inserts, primary key changes, bulk
 * updates, and now and then a rollback. Every sixth step is six transactions back to
 * back, so that the server is still working out which rows moved in when the next
 * commit arrives. Halfway through each walk the server is stopped and started again
 * while a step is written.
 *
 * After every step a client that follows each shape must hold exactly the rows
 * Postgres returns for the same filter, and at every checkpoint so must a client that
 * starts from nothing. The walk is a pure function of its seed:
 *
 *   SUBQUERY_WALK_SEEDS=7 SUBQUERY_WALK_STEPS=400 node --test test/security/subquery-walk.security.ts
 *
 * replays seed 7 for 400 steps. A failure names the step and prints what it wrote.
 *
 * The walks found one thing, which has its own scenario at the end of the file: a row
 * whose primary key changes in the commit after it moved in is sent twice as an insert.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { TargetServer, brief, knownGap, openAdmin, rowsOf, sleep, uniqueTag, type ShapeMessage } from "./harness.ts";
import { ShapeMirror, canonicalRow, type Row } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

const SEEDS = (process.env.SUBQUERY_WALK_SEEDS ?? "1,2,3").split(",").map((s) => Number(s.trim())).filter((n) => Number.isInteger(n) && n > 0);
const STEPS = Math.max(20, Number(process.env.SUBQUERY_WALK_STEPS ?? 100) || 100);
/** A client that starts from nothing is compared every so many transactions. */
const CHECKPOINT = 20;
/** Every so many steps the step is a burst of this many transactions. */
const BURST_EVERY = 6;
const BURST = 6;
/** How long a following client may take to show a transaction. */
const PATIENCE_MS = 8_000;

const TWICE_GAP = knownGap("a row whose primary key changes in the commit after it moved in is sent twice as an insert (#151)");

interface Names {
  o: string;
  p: string;
  c: string;
}

interface Def {
  label: string;
  /** The request's parameters, or the SQL of a live query. */
  params: (n: Names) => Record<string, string>;
  route?: "/v1/query";
  /** What Postgres says the client should hold. */
  truth: (n: Names) => string;
}

/** A shape on the children with this filter (`{o}`, `{p}`, `{c}` stand for the tables). */
function children(label: string, where: string, params: Record<string, string> = {}): Def {
  const fill = (n: Names, text: string): string => text.replaceAll("{o}", `"${n.o}"`).replaceAll("{p}", `"${n.p}"`).replaceAll("{c}", `"${n.c}"`);
  return {
    label,
    params: (n) => ({ table: n.c, where: fill(n, where), ...params }),
    truth: (n) => {
      let sql = fill(n, where);
      for (const [key, value] of Object.entries(params)) sql = sql.replaceAll(`$${/\[(\d+)\]/.exec(key)![1]}`, value);
      return `SELECT * FROM "${n.c}" WHERE ${sql}`;
    },
  };
}

const DEFS: Def[] = [
  children("IN", `parent_id IN (SELECT id FROM {p} WHERE active)`),
  children("NOT IN", `parent_id NOT IN (SELECT id FROM {p} WHERE active)`),
  children("NOT ( IN )", `NOT (parent_id IN (SELECT id FROM {p} WHERE team = 1))`),
  children("IN, and a plain condition", `parent_id IN (SELECT id FROM {p} WHERE active) AND n > 30`),
  children("IN, or a plain condition", `parent_id IN (SELECT id FROM {p} WHERE active) OR n > 70`),
  children("two subqueries joined by AND", `parent_id IN (SELECT id FROM {p} WHERE active) AND owner_id IN (SELECT id FROM {p} WHERE team = 1)`),
  children("two subqueries joined by OR", `parent_id IN (SELECT id FROM {p} WHERE active) OR owner_id IN (SELECT id FROM {p} WHERE team = 1)`),
  children("a subquery inside a subquery", `parent_id IN (SELECT id FROM {p} WHERE org_id IN (SELECT id FROM {o} WHERE plan = 'pro'))`),
  children("a subquery inside a subquery, and a condition beside it", `parent_id IN (SELECT id FROM {p} WHERE org_id IN (SELECT id FROM {o} WHERE plan = 'pro') AND active)`),
  children("NOT IN inside IN", `parent_id IN (SELECT id FROM {p} WHERE org_id NOT IN (SELECT id FROM {o} WHERE plan = 'pro'))`),
  children("a subquery that returns NULLs and repeats", `parent_id IN (SELECT org_id FROM {p} WHERE active)`),
  children("NOT IN a subquery that can return NULL", `parent_id NOT IN (SELECT org_id FROM {p} WHERE team = 2)`),
  children("a pair of columns", `(parent_id, owner_id) IN (SELECT id, org_id FROM {p})`),
  children("a subquery on the shape's own table", `id IN (SELECT parent_id FROM {c} WHERE n > 60)`),
  children("a subquery with a parameter", `parent_id IN (SELECT id FROM {p} WHERE team = $1)`, { "params[1]": "1" }),
  {
    label: "a shape on the parents, filtered by their organisation",
    params: (n) => ({ table: n.p, where: `org_id IN (SELECT id FROM "${n.o}" WHERE plan = 'pro')`, columns: "id,org_id,team" }),
    truth: (n) => `SELECT id, org_id, team FROM "${n.p}" WHERE org_id IN (SELECT id FROM "${n.o}" WHERE plan = 'pro')`,
  },
  ...(
    [
      ["live query: IN", (n: Names) => `SELECT id, parent_id, n FROM "${n.c}" WHERE parent_id IN (SELECT id FROM "${n.p}" WHERE active)`],
      ["live query: a subquery inside a subquery", (n: Names) => `SELECT id, n FROM "${n.c}" WHERE parent_id IN (SELECT id FROM "${n.p}" WHERE org_id IN (SELECT id FROM "${n.o}" WHERE plan = 'pro'))`],
      ["live query: a count per parent of a pro organisation", (n: Names) => `SELECT parent_id, count(*) AS cnt FROM "${n.c}" WHERE parent_id IN (SELECT id FROM "${n.p}" WHERE org_id IN (SELECT id FROM "${n.o}" WHERE plan = 'pro')) GROUP BY parent_id`],
    ] as Array<[string, (n: Names) => string]>
  ).map(([label, sql]): Def => ({ label, route: "/v1/query", params: (n) => ({ sql: sql(n) }), truth: sql })),
];

function generator(seed: number): () => number {
  let x = (seed * 2654435761) >>> 0 || 1;
  return () => {
    x ^= x << 13;
    x >>>= 0;
    x ^= x >>> 17;
    x ^= x << 5;
    x >>>= 0;
    return x / 4294967296;
  };
}

const ORG_IDS = 6;
const PARENT_IDS = 14;
const CHILD_IDS = 90;

/** One random statement. Never fails, whatever the tables hold. */
function statement(rand: () => number, n: Names): string {
  const int = (max: number): number => 1 + Math.floor(rand() * max);
  const org = (): string => (rand() < 0.15 ? "NULL" : String(int(ORG_IDS)));
  const parent = (): string => (rand() < 0.1 ? "NULL" : String(int(PARENT_IDS + 2)));
  const pick = rand();
  // Organisations.
  if (pick < 0.05) return `UPDATE "${n.o}" SET plan = CASE WHEN plan = 'pro' THEN 'free' ELSE 'pro' END WHERE id = ${int(ORG_IDS)}`;
  if (pick < 0.08) return `DELETE FROM "${n.o}" WHERE id = ${int(ORG_IDS)}`;
  if (pick < 0.12) return `INSERT INTO "${n.o}" VALUES (${int(ORG_IDS)}, '${rand() < 0.5 ? "pro" : "free"}') ON CONFLICT (id) DO NOTHING`;
  if (pick < 0.14) {
    const to = int(ORG_IDS);
    return `UPDATE "${n.o}" SET id = ${to} WHERE id = ${int(ORG_IDS)} AND NOT EXISTS (SELECT 1 FROM "${n.o}" WHERE id = ${to})`;
  }
  // Parents.
  if (pick < 0.24) return `UPDATE "${n.p}" SET active = NOT active WHERE id = ${int(PARENT_IDS)}`;
  if (pick < 0.3) return `UPDATE "${n.p}" SET team = ${Math.floor(rand() * 3)} WHERE id = ${int(PARENT_IDS)}`;
  if (pick < 0.37) return `UPDATE "${n.p}" SET org_id = ${org()} WHERE id = ${int(PARENT_IDS)}`;
  if (pick < 0.41) return `DELETE FROM "${n.p}" WHERE id = ${int(PARENT_IDS)}`;
  if (pick < 0.47) return `INSERT INTO "${n.p}" VALUES (${int(PARENT_IDS)}, ${org()}, ${rand() < 0.6}, ${Math.floor(rand() * 3)}) ON CONFLICT (id) DO NOTHING`;
  if (pick < 0.5) {
    const to = int(PARENT_IDS);
    return `UPDATE "${n.p}" SET id = ${to} WHERE id = ${int(PARENT_IDS)} AND NOT EXISTS (SELECT 1 FROM "${n.p}" WHERE id = ${to})`;
  }
  if (pick < 0.53) return `UPDATE "${n.p}" SET active = NOT active WHERE team = ${Math.floor(rand() * 3)}`;
  if (pick < 0.55) return `UPDATE "${n.p}" SET active = active, team = team WHERE id = ${int(PARENT_IDS)}`;
  // Children.
  if (pick < 0.65) return `UPDATE "${n.c}" SET parent_id = ${parent()} WHERE id = ${int(CHILD_IDS)}`;
  if (pick < 0.71) return `UPDATE "${n.c}" SET owner_id = ${parent()} WHERE id = ${int(CHILD_IDS)}`;
  if (pick < 0.79) return `UPDATE "${n.c}" SET n = ${Math.floor(rand() * 101)} WHERE id = ${int(CHILD_IDS)}`;
  if (pick < 0.86) return `INSERT INTO "${n.c}" VALUES (${int(CHILD_IDS)}, ${parent()}, ${parent()}, ${Math.floor(rand() * 101)}) ON CONFLICT (id) DO NOTHING`;
  if (pick < 0.91) return `DELETE FROM "${n.c}" WHERE id = ${int(CHILD_IDS)}`;
  if (pick < 0.94) {
    const to = int(CHILD_IDS);
    return `UPDATE "${n.c}" SET id = ${to} WHERE id = ${int(CHILD_IDS)} AND NOT EXISTS (SELECT 1 FROM "${n.c}" WHERE id = ${to})`;
  }
  if (pick < 0.97) return `UPDATE "${n.c}" SET parent_id = ${parent()} WHERE id % 10 = ${Math.floor(rand() * 10)}`;
  return `UPDATE "${n.c}" SET n = n + 1 WHERE parent_id = ${int(PARENT_IDS)}`;
}

/** What the held rows and Postgres disagree about, or undefined. */
function differenceOf(have: Iterable<Row>, truth: Row[]): string | undefined {
  const want = new Map<string, number>();
  for (const row of truth) want.set(canonicalRow(row), (want.get(canonicalRow(row)) ?? 0) + 1);
  const extra: string[] = [];
  for (const row of have) {
    const text = canonicalRow(row);
    const left = want.get(text) ?? 0;
    if (left === 0) extra.push(text);
    else if (left === 1) want.delete(text);
    else want.set(text, left - 1);
  }
  const lacking = [...want.keys()];
  if (!extra.length && !lacking.length) return undefined;
  const parts: string[] = [];
  if (lacking.length) parts.push(`${lacking.length} rows of Postgres are not held, for example ${brief(lacking[0]!, 120)}`);
  if (extra.length) parts.push(`${extra.length} held rows are not in Postgres, for example ${brief(extra[0]!, 120)}`);
  return parts.join("; ");
}

interface Followed {
  def: Def;
  mirror: ShapeMirror;
  /** Transactions after which the following client was wrong. */
  wrong: string[];
  /** Checkpoints at which a client that started from nothing was wrong. */
  wrongFromNothing: string[];
  repeatedInserts: number;
  /** Steps in which the following client was sent an insert for a row it held. */
  repeatedAt: string[];
  refetches: number;
  refetchesAcrossRestart: number;
}

describe("filters with subqueries keep to what Postgres returns through random transactions", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let server: TargetServer;
  let setupError: string | undefined;
  const walks = new Map<number, Followed[]>();
  const reached = new Map<number, number>();
  const made: Names[] = [];

  /** Per client, the last messages it was sent for each key, so that a failure can show them. */
  const trails = new WeakMap<ShapeMirror, Map<string, string[]>>();
  const mirrorOf = (def: Def, n: Names): ShapeMirror => {
    const mirror = new ShapeMirror(() => server.port, def.params(n), def.route);
    const trail = new Map<string, string[]>();
    trails.set(mirror, trail);
    const apply = mirror.apply.bind(mirror);
    mirror.apply = (messages: ShapeMessage[]): boolean => {
      for (const m of messages) {
        if (!m.key || typeof m.headers.operation !== "string") continue;
        const { operation, ...rest } = m.headers;
        const kept = [...(trail.get(m.key) ?? []), `${operation} ${JSON.stringify(m.value)} ${JSON.stringify(rest)}`].slice(-4);
        trail.set(m.key, kept);
      }
      return apply(messages);
    };
    return mirror;
  };
  /** One query at a time: the admin connection does not queue them itself. */
  let turn: Promise<unknown> = Promise.resolve();
  const ask = (sql: string): Promise<Row[]> => {
    const mine = turn.then(() => rowsOf(admin, sql) as Promise<Row[]>);
    turn = mine.catch(() => {});
    return mine;
  };
  const held = async (mirror: ShapeMirror, def: Def, n: Names): Promise<string | undefined> => {
    try {
      await mirror.catchUp();
    } catch (err) {
      return `the request failed: ${brief(String((err as Error).message), 120)}`;
    }
    if (mirror.refused) return `refused: ${brief(mirror.refused, 160)}`;
    return differenceOf(mirror.rows.values(), await ask(def.truth(n)));
  };

  const walk = async (seed: number): Promise<void> => {
    const tag = `${uniqueTag()}_${seed}`;
    const n: Names = { o: `walk_o_${tag}`, p: `walk_p_${tag}`, c: `walk_c_${tag}` };
    made.push(n);
    const rand = generator(seed);
    await admin.query(`CREATE TABLE "${n.o}" (id int PRIMARY KEY, plan text NOT NULL)`);
    await admin.query(`CREATE TABLE "${n.p}" (id int PRIMARY KEY, org_id int, active boolean NOT NULL, team int NOT NULL)`);
    await admin.query(`CREATE TABLE "${n.c}" (id int PRIMARY KEY, parent_id int, owner_id int, n int NOT NULL)`);
    await admin.query(`INSERT INTO "${n.o}" SELECT g, CASE WHEN g % 2 = 0 THEN 'pro' ELSE 'free' END FROM generate_series(1, 4) g`);
    await admin.query(`INSERT INTO "${n.p}" SELECT g, CASE WHEN g % 5 = 0 THEN NULL ELSE 1 + g % 5 END, g % 3 <> 0, g % 3 FROM generate_series(1, 10) g`);
    await admin.query(`INSERT INTO "${n.c}" SELECT g, CASE WHEN g % 9 = 0 THEN NULL ELSE 1 + g % 14 END, 1 + g % 12, (g * 37) % 101 FROM generate_series(1, 60) g`);

    const followed: Followed[] = DEFS.map((def) => ({ def, mirror: mirrorOf(def, n), wrong: [], wrongFromNothing: [], repeatedInserts: 0, repeatedAt: [], refetches: 0, refetchesAcrossRestart: 0 }));
    walks.set(seed, followed);
    const retire = (f: Followed): void => {
      f.repeatedInserts += f.mirror.repeatedInserts.length;
      f.refetches += f.mirror.refetches;
    };

    /** Waits until every following client holds what Postgres holds; the ones that never do are noted and replaced. */
    const compare = async (where: string, statements: string[]): Promise<void> => {
      let pending = followed;
      const last = new Map<Followed, string>();
      const repeatedBefore = new Map(followed.map((f) => [f, f.mirror.repeatedInserts.length]));
      for (const deadline = Date.now() + PATIENCE_MS; ; await sleep(40)) {
        const outcomes = await Promise.all(pending.map(async (f) => [f, await held(f.mirror, f.def, n)] as const));
        pending = outcomes.filter(([, d]) => d !== undefined).map(([f]) => f);
        for (const [f, d] of outcomes) if (d) last.set(f, d);
        if (!pending.length || Date.now() > deadline) break;
      }
      for (const f of followed) {
        const again = f.mirror.repeatedInserts.slice(repeatedBefore.get(f));
        if (again.length && f.repeatedAt.length < 5) f.repeatedAt.push(`${where}: ${again.length} inserts for rows already held, for example ${again[0]}, whose last messages were: ${(trails.get(f.mirror)?.get(again[0]!) ?? []).join(" | ")}. Written in that step: ${statements.join(" ")}`);
      }
      for (const f of pending) {
        const fresh = mirrorOf(f.def, n);
        const fromNothing = await held(fresh, f.def, n);
        if (f.wrong.length < 5) f.wrong.push(`${where}: ${last.get(f)} (a client starting from nothing at that moment: ${fromNothing ?? "right"}). Written in that step: ${statements.join(" ")}`);
        retire(f);
        f.mirror = fresh;
      }
    };

    await compare("the first sync", []);
    const half = Math.floor(STEPS / 2);
    for (let step = 1; step <= STEPS; step++) {
      const down = step === half ? server : undefined;
      const refetchesBefore = followed.map((f) => f.mirror.refetches);
      if (down) await down.end("SIGTERM");
      // Every BURST_EVERY-th step is several transactions back to back, so that the server is still
      // working out who moved in when the next commit arrives.
      const transactions = step % BURST_EVERY === 0 ? BURST : 1;
      const written: string[] = [];
      for (let k = 0; k < transactions; k++) {
        const statements = Array.from({ length: 1 + Math.floor(rand() * 4) }, () => statement(rand, n));
        const rollback = rand() < 0.08;
        await ask("BEGIN");
        try {
          for (const sql of statements) await ask(sql);
        } catch (err) {
          await ask("ROLLBACK").catch(() => {});
          throw new Error(`seed ${seed}, step ${step}: Postgres refused a statement of the walk: ${String((err as Error).message)}`);
        }
        await ask(rollback ? "ROLLBACK" : "COMMIT");
        written.push(`BEGIN; ${statements.join("; ")}; ${rollback ? "ROLLBACK" : "COMMIT"}`);
      }
      if (down) server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" }, resume: down });
      await compare(`step ${step}${transactions > 1 ? ` (${transactions} transactions back to back)` : ""}${down ? " (written while the server was stopped)" : ""}`, written);
      if (down) followed.forEach((f, i) => void (f.refetchesAcrossRestart = Math.max(0, f.mirror.refetches - refetchesBefore[i]!)));
      if (step % CHECKPOINT === 0 || step === STEPS) {
        await Promise.all(
          followed.map(async (f) => {
            const d = await held(mirrorOf(f.def, n), f.def, n);
            if (d && f.wrongFromNothing.length < 5) f.wrongFromNothing.push(`after step ${step}: ${d}`);
          })
        );
      }
      reached.set(seed, step);
    }
    for (const f of followed) retire(f);
  };

  before(async () => {
    try {
      admin = await openAdmin();
      server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" } });
      for (const seed of SEEDS) await walk(seed);
    } catch (err) {
      setupError = String((err as Error).stack ?? err);
    }
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    for (const n of made) await admin?.query(`DROP TABLE IF EXISTS "${n.c}", "${n.p}", "${n.o}"`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  for (const seed of SEEDS) {
    for (const def of DEFS) {
      const mine = (): Followed => {
        assert.equal(setupError, undefined);
        const f = walks.get(seed)?.find((x) => x.def === def);
        assert.ok(f, "this walk did not start");
        assert.equal(reached.get(seed), STEPS, "the walk did not reach its end");
        return f;
      };
      it(`seed ${seed}, ${def.label}: a client that follows holds what Postgres returns after each of ${STEPS} steps`, (ctx) => {
        const f = mine();
        ctx.diagnostic(`${f.refetches} refetches, ${f.repeatedInserts} inserts for rows already held`);
        assert.deepEqual(f.wrong, []);
      });
      it(`seed ${seed}, ${def.label}: a client that starts from nothing reads what Postgres returns at every checkpoint`, () => {
        assert.deepEqual(mine().wrongFromNothing, []);
      });
      it(`seed ${seed}, ${def.label}: a client that follows is never sent an insert for a row it already holds`, TWICE_GAP, () => {
        assert.deepEqual(mine().repeatedAt, []);
      });
      it(`seed ${seed}, ${def.label}: the restart halfway does not make its client start over`, () => {
        assert.equal(mine().refetchesAcrossRestart, 0);
      });
    }
  }
});

describe("a child's primary key changes in the commit after its parent starts to match", { skip: !pgAvailable }, () => {
  const ROUNDS = 20;
  const tag = uniqueTag();
  const p = `keymove_p_${tag}`;
  const c = `keymove_c_${tag}`;
  let admin: PostgresWireClient;
  let server: TargetServer;
  let setupError: string | undefined;
  let difference: string | undefined;
  const twice: string[] = [];

  before(async () => {
    try {
      admin = await openAdmin();
      await admin.query(`CREATE TABLE "${p}" (id int PRIMARY KEY, active boolean NOT NULL)`);
      await admin.query(`CREATE TABLE "${c}" (id int PRIMARY KEY, parent_id int, n int NOT NULL)`);
      await admin.query(`INSERT INTO "${p}" SELECT g, false FROM generate_series(1, ${ROUNDS}) g`);
      await admin.query(`INSERT INTO "${c}" SELECT g, g, g FROM generate_series(1, ${ROUNDS}) g`);
      server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" } });
      const where = `parent_id IN (SELECT id FROM "${p}" WHERE active)`;
      const mirror = new ShapeMirror(() => server.port, { table: c, where });
      await mirror.catchUp();
      for (let i = 1; i <= ROUNDS; i++) {
        const before = mirror.repeatedInserts.length;
        // Both commits in one round trip, so that the second is there when the server asks Postgres who moved in.
        await admin.query(`BEGIN; UPDATE "${p}" SET active = true WHERE id = ${i}; COMMIT; BEGIN; UPDATE "${c}" SET id = ${1000 + i} WHERE id = ${i}; COMMIT`);
        for (const deadline = Date.now() + PATIENCE_MS; Date.now() < deadline; await sleep(25)) {
          await mirror.catchUp();
          if (mirror.rows.size === i && [...mirror.rows.values()].some((row) => String(row.id) === String(1000 + i))) break;
        }
        // The second copy, when there is one, comes with the replicated change, a moment after the move-in.
        await sleep(80);
        await mirror.catchUp();
        if (mirror.repeatedInserts.length > before) twice.push(`round ${i}: ${mirror.repeatedInserts[before]}`);
      }
      difference = mirror.refused ?? differenceOf(mirror.rows.values(), (await rowsOf(admin, `SELECT * FROM "${c}" WHERE ${where}`)) as Row[]);
    } catch (err) {
      setupError = String((err as Error).stack ?? err);
    }
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    await admin?.query(`DROP TABLE IF EXISTS "${c}", "${p}"`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  it(`after ${ROUNDS} rounds the client holds the rows Postgres returns`, () => {
    assert.equal(setupError, undefined);
    assert.equal(difference, undefined);
  });

  it("each child is sent once", TWICE_GAP, () => {
    assert.equal(setupError, undefined);
    assert.deepEqual(twice, []);
  });
});
