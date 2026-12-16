/**
 * Shapes and live queries that read the same tables do not change each other's answers.
 *
 * The server keeps one copy of a joined table for every query that joins it, and fills
 * that copy through the conditions of the queries that asked first. That saves memory and
 * it is where one query can spoil another: a copy filled for `t.i > 3` must not answer a
 * query that wants every row of `t`, and the answer must not depend on who asked first.
 *
 * Part one. Fifteen definitions over the same two tables (joins with and without a
 * condition on the joined table, with the condition in the ON clause, on another join key,
 * as a count; shapes with the tables as outer and as inner table of a subquery) are asked
 * for on a fresh server in four orders: as listed, reversed and two shuffles. In every
 * order every one of them must hold what Postgres answers at the first sync, after writes
 * that move rows across the conditions, change join keys and delete rows of both tables,
 * and for a new client.
 *
 * Part two. One more definition is added whose condition fails on a row written later
 * (a division that meets a zero). Whatever the server does with that one, the others, which
 * read the same tables, must keep the right answers.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { knownGap, openAdmin, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { ShapeMirror, type Row } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

const NEIGHBOUR_GAP =
  "a definition whose filter fails on a later row stops replication, so every other definition on the same tables goes stale (#321)";

type Admin = Awaited<ReturnType<typeof openAdmin>>;

/** `{o}` and `{t}` are the two tables. A shape names its table and filter, and the query that says what it must hold. */
interface Definition {
  name: string;
  live?: string;
  shape?: { table: "o" | "t"; where: string };
}

const DEFINITIONS: Definition[] = [
  { name: "join, joined table filtered: t.i > 3", live: `SELECT o.id FROM {o} o JOIN {t} t ON o.id = t.id WHERE t.i > 3` },
  { name: "join, no filter", live: `SELECT o.id FROM {o} o JOIN {t} t ON o.id = t.id` },
  { name: "join, joined table filtered: t.i <= 3", live: `SELECT o.id FROM {o} o JOIN {t} t ON o.id = t.id WHERE t.i <= 3` },
  { name: "left join, filter in the join condition", live: `SELECT o.id, t.i FROM {o} o LEFT JOIN {t} t ON o.id = t.id AND t.i > 3` },
  { name: "join on another key: o.id = t.i", live: `SELECT o.id, t.id AS tid FROM {o} o JOIN {t} t ON o.id = t.i` },
  { name: "count over the filtered join", live: `SELECT count(*) AS n FROM {o} o JOIN {t} t ON o.id = t.id WHERE t.i > 3` },
  { name: "join, joined table filtered on another column", live: `SELECT o.id FROM {o} o JOIN {t} t ON o.id = t.id WHERE t.g = 'a'` },
  { name: "join the other way round, filtered", live: `SELECT t.id FROM {t} t JOIN {o} o ON o.id = t.id WHERE o.k > 2` },
  { name: "shape on o: id IN (filtered t)", shape: { table: "o", where: `id IN (SELECT id FROM {t} WHERE i > 3)` } },
  { name: "shape on o: id IN (all of t)", shape: { table: "o", where: `id IN (SELECT id FROM {t})` } },
  { name: "shape on o: id IN (another column of t)", shape: { table: "o", where: `id IN (SELECT i FROM {t})` } },
  { name: "shape on t: filter beside a subquery on o", shape: { table: "t", where: `(i > 3) AND id IN (SELECT id FROM {o})` } },
  { name: "shape on t: subquery on o", shape: { table: "t", where: `id IN (SELECT id FROM {o})` } },
  { name: "shape on t: filter beside a filtered subquery", shape: { table: "t", where: `(g = 'a') AND id IN (SELECT id FROM {o} WHERE k > 2)` } },
  { name: "shape on o: id NOT IN (filtered t)", shape: { table: "o", where: `id NOT IN (SELECT id FROM {t} WHERE i > 3)` } },
];

/** Fails for the row that the writes below give `i = 7`. */
const FAILING: Definition[] = [
  { name: "a live query whose filter fails", live: `SELECT o.id FROM {o} o JOIN {t} t ON o.id = t.id WHERE 10 / (t.i - 7) > 0` },
  { name: "a shape whose filter fails", shape: { table: "t", where: `(10 / (i - 7) > 0) AND id IN (SELECT id FROM {o})` } },
];

const WRITES = [
  `UPDATE {t} SET i = 7 WHERE id = 1`,
  `UPDATE {t} SET i = 2 WHERE id = 2`,
  `INSERT INTO {t} VALUES (6, 6, 'a'), (7, 1, 'b')`,
  `DELETE FROM {t} WHERE id = 5`,
  `UPDATE {t} SET g = 'b' WHERE id = 1`,
  `UPDATE {t} SET g = 'a' WHERE id = 4`,
  `UPDATE {o} SET k = 9 WHERE id = 1`,
  `DELETE FROM {o} WHERE id = 4`,
  `INSERT INTO {o} VALUES (20, 20)`,
  `UPDATE {t} SET id = 8 WHERE id = 3`,
  `UPDATE {t} SET i = 3 WHERE id = 7`,
];

function shuffled<T>(list: T[], seed: number): T[] {
  const out = [...list];
  let state = seed;
  for (let i = out.length - 1; i > 0; i--) {
    state = (state * 1103515245 + 12345) & 0x7fffffff;
    const j = state % (i + 1);
    [out[i], out[j]] = [out[j]!, out[i]!];
  }
  return out;
}

/**
 * Asks for the definitions in the given order on a fresh server, writes, and records per
 * definition what differed from Postgres.
 */
function scenario(title: string, order: Definition[], checked: Definition[], waitMs: number, gap: string | undefined): void {
  describe(title, () => {
    const tag = uniqueTag();
    const o = `sh_o_${tag}`;
    const t = `sh_t_${tag}`;
    let admin: Admin;
    let server: TargetServer | undefined;
    const differences = new Map<string, string[]>();
    const fill = (sql: string): string => sql.replaceAll("{o}", `"${o}"`).replaceAll("{t}", `"${t}"`);

    const truthOf = (d: Definition): string =>
      fill(d.live ?? `SELECT id FROM ${d.shape!.table === "o" ? "{o}" : "{t}"} WHERE ${d.shape!.where}`);
    const mirrorOf = (d: Definition): ShapeMirror =>
      d.live
        ? new ShapeMirror(() => server!.port, { sql: fill(d.live) }, "/v1/query")
        : new ShapeMirror(() => server!.port, { table: d.shape!.table === "o" ? o : t, where: fill(d.shape!.where) }, "/v1/shape");

    /** The difference between what Postgres answers and what the client holds, or undefined. */
    async function difference(d: Definition, mirror: ShapeMirror): Promise<string | undefined> {
      try {
        await mirror.catchUp();
      } catch (err) {
        return `the read failed: ${(err as Error).message.slice(0, 120)}`;
      }
      if (mirror.refused) return `refused: ${mirror.refused.slice(0, 120)}`;
      const want = (await rowsOf(admin, truthOf(d))) as Row[];
      const columns = want.length > 0 ? Object.keys(want[0]!) : ["id"];
      const canon = (rows: Row[]): string =>
        rows
          .map((row) => columns.map((c) => String(row[c])).join(","))
          .sort()
          .join(" ");
      const a = canon(want);
      const b = canon([...mirror.rows.values()]);
      return a === b ? undefined : `Postgres has [${a}], the client [${b}]`;
    }

    async function settled(d: Definition, mirror: ShapeMirror, limitMs: number): Promise<string | undefined> {
      const deadline = Date.now() + limitMs;
      for (;;) {
        const diff = await difference(d, mirror);
        if (!diff || Date.now() > deadline) return diff;
        await sleep(100);
      }
    }

    before(async () => {
      admin = await openAdmin();
      await admin.query(`CREATE TABLE "${o}" (id int PRIMARY KEY, k int)`);
      await admin.query(`INSERT INTO "${o}" SELECT g, g FROM generate_series(1, 8) g`);
      await admin.query(`CREATE TABLE "${t}" (id int PRIMARY KEY, i int, g text)`);
      await admin.query(`INSERT INTO "${t}" VALUES (1, 1, 'a'), (2, 5, 'a'), (3, 3, 'b'), (4, 4, 'b'), (5, 9, 'a'), (20, 2, 'a')`);
      server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" } });

      const note = (d: Definition, phase: string, diff: string | undefined): void => {
        if (diff) differences.set(d.name, [...(differences.get(d.name) ?? []), `${phase}: ${diff}`]);
      };
      const followers = new Map<string, ShapeMirror>();
      for (const d of order) {
        const mirror = mirrorOf(d);
        followers.set(d.name, mirror);
        const diff = await difference(d, mirror);
        if (checked.includes(d)) note(d, "at first sync", diff);
      }
      for (const write of WRITES) await admin.query(fill(write));
      // The first definition waits for replication; after that the others have it too.
      let limit = waitMs;
      for (const d of order) {
        if (!checked.includes(d)) continue;
        const diff = await settled(d, followers.get(d.name)!, limit);
        note(d, "after the writes", diff);
        limit = diff ? Math.min(limit, 300) : limit;
        note(d, "for a new client", await difference(d, mirrorOf(d)));
      }
    });

    after(async () => {
      await server?.stop().catch(() => {});
      await server?.dropReplicationObjects(admin).catch(() => {});
      for (const name of [o, t]) await admin.query(`DROP TABLE IF EXISTS "${name}"`);
      await admin.close();
    });

    if (gap) {
      // With replication stopped, which of the others still look right depends on which were
      // started over from Postgres, so they are judged together.
      it("every other definition holds what Postgres answers", knownGap(gap), () => {
        const wrong = checked.filter((d) => differences.has(d.name)).map((d) => `${d.name}: ${differences.get(d.name)![0]}`);
        assert.deepEqual(wrong, []);
      });
      return;
    }
    for (const d of checked) {
      it(`${d.name}: holds what Postgres answers`, () => {
        assert.deepEqual(differences.get(d.name) ?? [], []);
      });
    }
  });
}

describe("definitions that share tables, asked for in different orders", { skip: !pgAvailable && "no Postgres" }, () => {
  scenario("in the order listed", DEFINITIONS, DEFINITIONS, 10_000, undefined);
  scenario("in reverse order", [...DEFINITIONS].reverse(), DEFINITIONS, 10_000, undefined);
  scenario("shuffled (1)", shuffled(DEFINITIONS, 1), DEFINITIONS, 10_000, undefined);
  scenario("shuffled (2)", shuffled(DEFINITIONS, 2), DEFINITIONS, 10_000, undefined);
});

describe("definitions that share tables with one whose filter fails on a later row", { skip: !pgAvailable && "no Postgres" }, () => {
  for (const failing of FAILING) {
    scenario(`beside ${failing.name}, asked for first`, [failing, ...DEFINITIONS], DEFINITIONS, 2_000, NEIGHBOUR_GAP);
    scenario(`beside ${failing.name}, asked for last`, [...DEFINITIONS, failing], DEFINITIONS, 2_000, NEIGHBOUR_GAP);
  }
});
