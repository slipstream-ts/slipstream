/**
 * Several writers at once.
 *
 * The other suites change one thing at a time and compare. An application does not:
 * sessions write at the same moment, their transactions overlap and commit in any
 * order, some roll back, and a row's parent changes while the row itself is being
 * written. That is where a sync engine goes wrong in ways no single-step test shows: a
 * subquery shape reads the rows of a parent that has just become active while another
 * session updates those rows, a join sees one side of a change before the other, a
 * top-N list loses a row and has to find its replacement.
 *
 * So six sessions run a seeded mix of statements against a parent and a child table
 * (parents switch on and off and change team; children are inserted, updated, moved to
 * another parent and deleted, singly and in bulk, in transactions that commit or roll
 * back), while clients follow along and new clients are created half way. When the
 * writers stop, every client must arrive at exactly what Postgres holds: shapes with a
 * subquery, plain and filtered shapes, and live queries with a join, a GROUP BY over a
 * join, a top-N, a count and an IN subquery. Three rounds, each on top of the last.
 *
 * The statements are the same on every run (`CONCURRENT_SEED` picks another set); how
 * the sessions interleave is not, which is the point.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { LIVE_PG_URL, probeLivePostgres } from "../live-pg.ts";
import { TargetServer, openAdmin, rowsOf, sleep, uniqueTag } from "./harness.ts";
import { ShapeMirror, canonicalRow } from "./mirror.ts";
import { PostgresWireClient } from "../../src/pg/wire.ts";

const pgAvailable = await probeLivePostgres();

const SEED = Number(process.env.CONCURRENT_SEED ?? 1);
const WRITERS = 6;
const STATEMENTS = 40;
const ROUNDS = 3;
const PARENTS = 12;

/** xorshift32: the same statements on every run. */
function generator(seed: number): () => number {
  let x = seed >>> 0 || 1;
  return () => {
    x ^= x << 13;
    x >>>= 0;
    x ^= x >>> 17;
    x ^= x << 5;
    x >>>= 0;
    return x / 4294967296;
  };
}

interface Client {
  label: string;
  route?: "/v1/query";
  params: (p: string, c: string) => Record<string, string>;
  truth: (p: string, c: string) => string;
}
const shape = (label: string, params: Client["params"], truth: Client["truth"]): Client => ({ label, params, truth });
const live = (label: string, sql: Client["truth"]): Client => ({
  label: `live query: ${label}`,
  route: "/v1/query",
  params: (p, c) => ({ sql: sql(p, c) }),
  truth: sql,
});

const CLIENTS: Client[] = [
  shape(
    "shape: children of active parents (subquery)",
    (p, c) => ({ table: c, where: `parent_id IN (SELECT id FROM "${p}" WHERE active)` }),
    (p, c) => `SELECT * FROM "${c}" WHERE parent_id IN (SELECT id FROM "${p}" WHERE active)`
  ),
  shape(
    "shape: children of the parents in team 1 (subquery)",
    (p, c) => ({ table: c, where: `parent_id IN (SELECT id FROM "${p}" WHERE team = 1)` }),
    (p, c) => `SELECT * FROM "${c}" WHERE parent_id IN (SELECT id FROM "${p}" WHERE team = 1)`
  ),
  shape(
    "shape: children with n > 50",
    (_p, c) => ({ table: c, where: "n > 50" }),
    (_p, c) => `SELECT * FROM "${c}" WHERE n > 50`
  ),
  shape(
    "shape: active parents",
    (p) => ({ table: p, where: "active" }),
    (p) => `SELECT id, active::text AS active, team FROM "${p}" WHERE active`
  ),
  shape(
    "shape: all children",
    (_p, c) => ({ table: c }),
    (_p, c) => `SELECT * FROM "${c}"`
  ),
  live("children joined to their active parents", (p, c) => `SELECT c.id, c.body, c.n, p.team FROM "${c}" c JOIN "${p}" p ON p.id = c.parent_id WHERE p.active`),
  live("count and sum per team over the join", (p, c) => `SELECT p.team, count(*) AS cnt, sum(c.n) AS total FROM "${c}" c JOIN "${p}" p ON p.id = c.parent_id GROUP BY p.team`),
  live("the ten largest", (_p, c) => `SELECT id, n FROM "${c}" ORDER BY n DESC, id LIMIT 10`),
  live("a filtered count", (_p, c) => `SELECT count(*) AS cnt FROM "${c}" WHERE n > 50`),
  live("children of active parents (IN subquery)", (p, c) => `SELECT id, n FROM "${c}" WHERE parent_id IN (SELECT id FROM "${p}" WHERE active)`),
];

const WHO = ["clients that followed along", "clients created while the writers ran", "new clients afterwards"] as const;

describe("several writers at once: every client arrives at what Postgres holds", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let server: TargetServer;
  const tag = uniqueTag().toLowerCase();
  const parents = `cwp_${tag}`;
  const children = `cwc_${tag}`;
  /** Per round, kind of client and definition: what still differs after the wait, or undefined. */
  const verdicts = new Map<string, string | undefined>();
  const rounds: Array<{ statements: number; failed: string[] }> = [];
  const firstSync = new Map<string, string | undefined>();
  let startedOver: string[] = [];

  const mirrorOf = (c: Client): ShapeMirror => new ShapeMirror(() => server.port, c.params(parents, children), c.route);

  /** What Postgres holds for a client's definition. One query at a time: the connection is shared. */
  const truthOf = async (c: Client): Promise<string[]> => (await rowsOf(admin, c.truth(parents, children))).map(canonicalRow);

  async function difference(mirror: ShapeMirror, want: string[]): Promise<string | undefined> {
    await mirror.catchUp();
    if (mirror.refused) return `refused with ${mirror.refused}`;
    const got = [...mirror.rows.values()].map(canonicalRow);
    const wanted = new Set(want);
    const held = new Set(got);
    const missing = want.filter((row) => !held.has(row));
    const extra = got.filter((row) => !wanted.has(row));
    if (!missing.length && !extra.length && want.length === got.length) return undefined;
    return `Postgres has ${want.length} rows, the client ${got.length}; not held by the client: ${missing.slice(0, 2).join(" ") || "none"}; held but not in Postgres: ${
      extra.slice(0, 2).join(" ") || "none"
    }`;
  }

  before(async () => {
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${parents}" (id int PRIMARY KEY, active boolean NOT NULL, team int NOT NULL)`);
    await admin.query(`CREATE TABLE "${children}" (id int PRIMARY KEY, parent_id int NOT NULL, body text, n int NOT NULL)`);
    await admin.query(`INSERT INTO "${parents}" SELECT g, g % 2 = 0, g % 3 FROM generate_series(1, ${PARENTS}) g`);
    await admin.query(`INSERT INTO "${children}" SELECT g, 1 + g % ${PARENTS}, 'child ' || g, g % 100 FROM generate_series(1, 200) g`);
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });

    const followers = new Map(CLIENTS.map((c) => [c, mirrorOf(c)]));
    for (const [c, m] of followers) firstSync.set(c.label, await difference(m, await truthOf(c)));

    let nextId = 1_000;
    for (let round = 0; round < ROUNDS; round++) {
      let stop = false;
      const failed: string[] = [];
      let statements = 0;
      const writers = Array.from({ length: WRITERS }, async (_, w) => {
        const random = generator(SEED * 1_000 + round * 10 + w + 1);
        const parent = (): number => 1 + Math.floor(random() * PARENTS);
        const anyChild = `(SELECT id FROM "${children}" ORDER BY random() LIMIT 1)`;
        const one = (): string => {
          const k = random();
          if (k < 0.15) return `UPDATE "${parents}" SET active = NOT active WHERE id = ${parent()}`;
          if (k < 0.22) return `UPDATE "${parents}" SET team = ${Math.floor(random() * 3)} WHERE id = ${parent()}`;
          if (k < 0.4) return `INSERT INTO "${children}" VALUES (${nextId++}, ${parent()}, 'new', ${Math.floor(random() * 100)})`;
          if (k < 0.6) return `UPDATE "${children}" SET n = ${Math.floor(random() * 100)} WHERE id = ${anyChild}`;
          if (k < 0.75) return `UPDATE "${children}" SET parent_id = ${parent()} WHERE id = ${anyChild}`;
          if (k < 0.88) return `DELETE FROM "${children}" WHERE id = ${anyChild}`;
          if (k < 0.94) return `UPDATE "${children}" SET body = body || '!' WHERE parent_id = ${parent()}`;
          return `DELETE FROM "${children}" WHERE parent_id = ${parent()} AND n < 10`;
        };
        const session = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
        await session.connect();
        try {
          for (let i = 0; i < STATEMENTS; i++) {
            const k = random();
            const sql = k < 0.6 ? one() : k < 0.9 ? `BEGIN; ${one()}; ${one()}; ${one()}; COMMIT` : `BEGIN; ${one()}; ${one()}; ROLLBACK`;
            try {
              await session.query(sql);
              statements++;
            } catch (err) {
              // Two sessions that lock the same rows in opposite order: Postgres ends one of them.
              if (!/40P01|40001/.test(String(err))) failed.push(String(err).slice(0, 200));
              await session.query("ROLLBACK").catch(() => {});
            }
          }
        } finally {
          await session.close().catch(() => {});
        }
      });
      const polling = [...followers.values()].map(async (m) => {
        while (!stop) {
          await m.catchUp().catch(() => {});
          await sleep(20);
        }
      });
      const midway = new Map<Client, ShapeMirror[]>(CLIENTS.map((c) => [c, []]));
      const creating = (async () => {
        for (let i = 0; i < 3 && !stop; i++) {
          await sleep(100);
          for (const c of CLIENTS) {
            const m = mirrorOf(c);
            midway.get(c)!.push(m);
            await m.catchUp().catch(() => {});
          }
        }
      })();
      await Promise.all(writers);
      stop = true;
      await Promise.all(polling);
      await creating;
      rounds.push({ statements, failed });

      // The rows a subquery newly selects are read after the change that selected them, so give the server time.
      const key = (who: string, c: Client): string => `round ${round + 1} | ${who} | ${c.label}`;
      for (const deadline = Date.now() + 15_000; ; await sleep(250)) {
        let differing = 0;
        for (const c of CLIENTS) {
          const truth = await truthOf(c);
          const results: Array<[string, Array<string | undefined>]> = [
            [WHO[0], [await difference(followers.get(c)!, truth)]],
            [WHO[1], await Promise.all(midway.get(c)!.map((m) => difference(m, truth)))],
            [WHO[2], [await difference(mirrorOf(c), truth)]],
          ];
          for (const [who, found] of results) {
            const first = found.find((d) => d !== undefined);
            verdicts.set(key(who, c), first);
            if (first) differing++;
          }
        }
        if (differing === 0 || Date.now() > deadline) break;
      }
    }
    startedOver = [...followers].filter(([, m]) => m.refetches > 0).map(([c, m]) => `${c.label}: ${m.refetches}`);
  });

  after(async () => {
    await server?.stop().catch(() => {});
    if (admin) {
      await server?.dropReplicationObjects(admin).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS "${children}", "${parents}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  it("every client's first sync is what Postgres holds", () => {
    assert.deepEqual(
      [...firstSync].filter(([, d]) => d !== undefined),
      []
    );
  });

  for (let round = 0; round < ROUNDS; round++) {
    describe(`round ${round + 1}`, () => {
      it("the writers' statements ran, apart from deadlocks Postgres resolved", () => {
        assert.deepEqual(rounds[round]?.failed, []);
        assert.ok((rounds[round]?.statements ?? 0) > (WRITERS * STATEMENTS) / 2, `only ${rounds[round]?.statements} statements ran`);
      });
      for (const who of WHO) {
        describe(who, () => {
          for (const c of CLIENTS) {
            it(c.label, () => {
              const key = `round ${round + 1} | ${who} | ${c.label}`;
              assert.ok(verdicts.has(key), "the client was not checked");
              assert.equal(verdicts.get(key), undefined);
            });
          }
        });
      }
    });
  }

  it("no client was made to start over, and the server is still running", () => {
    assert.deepEqual(startedOver, []);
    assert.ok(server.alive(), `the server ended: ${server.logs().slice(-400)}`);
  });
});
