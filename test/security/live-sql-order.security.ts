/**
 * The order of the rows of a live query with ORDER BY.
 *
 * Every other file compares what a client holds with what Postgres returns as a set of
 * rows. An application that shows a sorted list, a leaderboard or the newest ten entries
 * depends on the order too: `LiveQuery.rows` must be Postgres' rows in Postgres' order,
 * for a client that followed every change and for one that opens the query later.
 *
 * Each query here names a total order (its last sort column is unique), so there is one
 * right answer. A seeded walk moves rows up and down, adds them at the top, in the middle
 * and at the bottom, creates and breaks ties, turns sort values NULL and back, and restarts
 * the server. After every step each client's sequence is compared with Postgres'.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { LiveQuery } from "../../src/client/index.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { brief, knownGap, openAdmin, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const SEED = Number(process.env.LIVE_ORDER_SEED ?? 20261216);
const STEPS = Number(process.env.LIVE_ORDER_STEPS ?? 36);
const PATIENCE_MS = 10_000;

type Admin = Awaited<ReturnType<typeof openAdmin>>;

interface Form {
  label: string;
  /** `{t}` is the table, `{p}` the second table. The column `k` identifies a row of the answer. */
  sql: string;
  /** Why the query does not hold today, with its issue. */
  gap?: string;
}

const FORMS: Form[] = [
  { label: "highest score first", sql: `SELECT id AS k, score FROM {t} ORDER BY score DESC, id` },
  { label: "the five lowest scores", sql: `SELECT id AS k, score FROM {t} ORDER BY score, id LIMIT 5` },
  { label: "places three to six", sql: `SELECT id AS k, score FROM {t} ORDER BY score DESC, id LIMIT 4 OFFSET 2` },
  { label: "newest first", sql: `SELECT id AS k, at FROM {t} ORDER BY at DESC, id DESC` },
  { label: "the ten newest", sql: `SELECT id AS k, at FROM {t} ORDER BY at DESC, id DESC LIMIT 10` },
  { label: "a numeric column, NULLs first", sql: `SELECT id AS k, amount FROM {t} ORDER BY amount NULLS FIRST, id` },
  { label: "a numeric column descending, NULLs last", sql: `SELECT id AS k, amount FROM {t} ORDER BY amount DESC NULLS LAST, id` },
  { label: "a numeric column, NULLs where Postgres puts them", sql: `SELECT id AS k, amount FROM {t} ORDER BY amount, id` },
  {
    label: "text in byte order",
    sql: `SELECT id AS k, tag FROM {t} ORDER BY tag COLLATE "C", id`,
    gap: "an expression with a COLLATE clause gives NULL, so the rows come in the order of the next sort column (#108)",
  },
  {
    label: "the three first by text in byte order",
    sql: `SELECT id AS k, tag FROM {t} ORDER BY tag COLLATE "C", id LIMIT 3`,
    gap: "an expression with a COLLATE clause gives NULL, so LIMIT keeps other rows than Postgres (#108)",
  },
  { label: "two sort columns in opposite directions", sql: `SELECT id AS k, grp, score FROM {t} ORDER BY grp, score DESC, id` },
  { label: "an expression", sql: `SELECT id AS k, score FROM {t} ORDER BY score % 7, id` },
  { label: "a filter, then an order", sql: `SELECT id AS k, score FROM {t} WHERE grp = 1 ORDER BY score, id` },
  { label: "the key alone, descending", sql: `SELECT id AS k FROM {t} ORDER BY id DESC` },
  { label: "a sort column that is not selected", sql: `SELECT id AS k FROM {t} ORDER BY score DESC, id` },
  { label: "groups by their size", sql: `SELECT grp AS k, count(*) AS members FROM {t} GROUP BY grp ORDER BY members DESC, grp` },
  { label: "a join ordered by the other table", sql: `SELECT c.id AS k, p.rank FROM {t} c JOIN {p} p ON p.id = c.grp ORDER BY p.rank DESC, c.id` },
];

interface Held {
  label: string;
  form: Form;
  sql: string;
  query: LiveQuery;
}

describe("a live query with ORDER BY holds Postgres' rows in Postgres' order", { skip: !pgAvailable }, () => {
  let admin: Admin;
  let server: TargetServer;
  const env = { SLIPSTREAM_INSECURE: "true" };
  const t = `ord_${uniqueTag()}`;
  const p = `ordp_${uniqueTag()}`;
  const followers: Held[] = [];
  /** What went wrong, per form label: filled by the walk in `before`. */
  const findings = new Map<string, string[]>();
  const refused = new Map<string, string>();
  const checked = new Map<string, number>();
  const log: string[] = [];

  const url = () => `http://127.0.0.1:${server.port}/v1/query`;
  const sqlOf = (form: Form) => form.sql.replaceAll("{t}", `"${t}"`).replaceAll("{p}", `"${p}"`);

  function open(form: Form, label: string, liveSse: boolean): Held {
    const sql = sqlOf(form);
    // The port is read for every request: the server comes back on the same one after a restart.
    const query = new LiveQuery({ url: url(), sql, liveSse });
    query.subscribe(() => {});
    return { label, form, sql, query };
  }

  const sequence = (held: Held) => (held.query.rows as Array<{ k: unknown }>).map((row) => String(row.k)).join(" ");

  /** Waits until every client shows Postgres' sequence; records those that never do. */
  async function compare(which: Held[], when: string): Promise<void> {
    // A query that was wrong once is not waited for again: one finding is enough, and the walk goes on.
    let pending = which.filter((held) => !refused.has(held.form.label) && !findings.has(held.form.label));
    const last = new Map<Held, { want: string; got: string }>();
    for (const deadline = Date.now() + PATIENCE_MS; pending.length; await sleep(40)) {
      const truths = new Map<string, string>();
      for (const held of pending) {
        if (!truths.has(held.sql)) truths.set(held.sql, (await rowsOf(admin, held.sql)).map((row) => String(row.k)).join(" "));
      }
      const still: Held[] = [];
      for (const held of pending) {
        const want = truths.get(held.sql)!;
        const got = sequence(held);
        if (held.query.error && /\b400\b/.test(String(held.query.error.message)) && !checked.get(held.form.label)) {
          refused.set(held.form.label, brief(String(held.query.error.message), 200));
          continue;
        }
        if (want !== got) {
          still.push(held);
          last.set(held, { want, got });
        }
      }
      pending = still;
      if (Date.now() > deadline) break;
    }
    for (const held of which) checked.set(held.form.label, (checked.get(held.form.label) ?? 0) + 1);
    for (const held of pending) {
      const { want, got } = last.get(held)!;
      const sameSet = want.split(" ").sort().join(" ") === got.split(" ").sort().join(" ");
      const note = `${held.label}, ${when}: ${sameSet ? "the right rows in another order" : "other rows"}. Postgres: ${brief(want, 160)}. Client: ${brief(got, 160)}${held.query.error ? ` (client error: ${brief(String(held.query.error.message), 120)})` : ""}`;
      findings.set(held.form.label, [...(findings.get(held.form.label) ?? []), note]);
    }
  }

  before(async () => {
    admin = await openAdmin();
    server = await TargetServer.start({ env });
    await admin.query(`CREATE TABLE "${p}" (id int PRIMARY KEY, rank int NOT NULL)`);
    await admin.query(`INSERT INTO "${p}" SELECT g, (g * 7) % 5 FROM generate_series(0, 4) g`);
    await admin.query(
      `CREATE TABLE "${t}" (id int PRIMARY KEY, score int NOT NULL, amount numeric, at timestamptz NOT NULL, tag text NOT NULL, grp int NOT NULL)`
    );
    await admin.query(
      `INSERT INTO "${t}" SELECT g, (g * 37) % 50, CASE WHEN g % 6 = 0 THEN NULL ELSE ((g * 13) % 40) / 4.0 END, timestamptz '2026-01-01 00:00:00+00' + g * interval '1 minute', chr(65 + (g * 11) % 26) || chr(97 + g % 26) || g, g % 5 FROM generate_series(1, 30) g`
    );

    for (const form of FORMS) {
      followers.push(open(form, `${form.label} (a client following by server-sent events)`, true));
      followers.push(open(form, `${form.label} (a client following by long polls)`, false));
    }
    await compare(followers, "at the first sync");

    let state = SEED;
    const random = (below: number) => {
      state = (state * 1103515245 + 12345) & 0x7fffffff;
      return state % below;
    };
    let next = 100;
    let minute = 100;
    const anyId = async () => {
      const ids = await rowsOf(admin, `SELECT id FROM "${t}" ORDER BY id`);
      return ids.length ? Number(ids[random(ids.length)]!.id) : 0;
    };
    const step = async (): Promise<string> => {
      const id = await anyId();
      switch (random(13)) {
        case 0:
          return `INSERT INTO "${t}" VALUES (${++next}, 1000, 99.5, timestamptz '2026-01-01 00:00:00+00' + ${++minute} * interval '1 minute', 'zz${next}', ${random(5)})`;
        case 1:
          return `INSERT INTO "${t}" VALUES (${++next}, -5, 0.25, timestamptz '2025-01-01 00:00:00+00' - ${++minute} * interval '1 minute', 'AA${next}', ${random(5)})`;
        case 2:
          return `INSERT INTO "${t}" VALUES (${++next}, ${random(50)}, ${random(40) / 4}, timestamptz '2026-01-01 00:10:00+00' + ${random(900)} * interval '1 second', 'M${random(9)}x${next}', ${random(5)})`;
        case 3:
          return `UPDATE "${t}" SET score = ${random(60) - 5} WHERE id = ${id}`;
        case 4:
          return `UPDATE "${t}" SET tag = tag || '!' WHERE id = ${id}`;
        case 5:
          return `DELETE FROM "${t}" WHERE id = ${id}`;
        case 6: {
          const other = await anyId();
          return `BEGIN; UPDATE "${t}" SET score = (SELECT score FROM "${t}" WHERE id = ${other}) WHERE id = ${id}; UPDATE "${t}" SET at = (SELECT at FROM "${t}" WHERE id = ${id}) WHERE id = ${other}; COMMIT`;
        }
        case 7:
          return `UPDATE "${t}" SET score = score + ${random(2) ? 3 : -3} WHERE id % 3 = ${random(3)}`;
        case 8:
          return `UPDATE "${t}" SET amount = ${random(2) ? "NULL" : random(40) / 4} WHERE id = ${id}`;
        case 9:
          return `UPDATE "${t}" SET grp = ${random(5)}, at = at + interval '${random(400) - 200} minutes' WHERE id = ${id}`;
        case 10:
          return `BEGIN; INSERT INTO "${t}" VALUES (${++next}, ${random(50)}, NULL, now(), 'tx${next}', ${random(5)}); DELETE FROM "${t}" WHERE id = ${id}; COMMIT`;
        case 11:
          return `UPDATE "${p}" SET rank = ${random(9)} WHERE id = ${random(5)}`;
        default:
          return `UPDATE "${t}" SET score = ${random(50)}, amount = ${random(40) / 4}, tag = 'r${random(99)}q' || id WHERE id IN (${id}, ${await anyId()}, ${await anyId()})`;
      }
    };

    for (let k = 1; k <= STEPS; k++) {
      const sql = await step();
      log.push(sql);
      await admin.query(sql);
      await compare(followers, `after step ${k} (${brief(sql.replaceAll(t, "t").replaceAll(p, "p"), 110)})`);

      if (k === Math.floor(STEPS / 3) || k === STEPS) {
        // Clients that open the query now read its history, not its changes as they happen.
        const late = FORMS.filter((form) => !refused.has(form.label)).map((form) => open(form, `${form.label} (a new client after step ${k})`, true));
        await compare(late, `after step ${k}`);
        for (const held of late) held.query.close();
      }
      if (k === Math.floor((2 * STEPS) / 3)) {
        const down = server;
        await down.end("SIGTERM");
        const while1 = await step();
        const while2 = await step();
        await admin.query(while1);
        await admin.query(while2);
        server = await TargetServer.start({ env, resume: down });
        await compare(followers, `after a restart of the server with two writes while it was down (step ${k})`);
      }
    }
  });

  after(async () => {
    for (const held of followers) held.query.close();
    await server?.stop();
    await server?.dropReplicationObjects(admin).catch(() => {});
    await admin?.query(`DROP TABLE IF EXISTS "${t}", "${p}"`).catch(() => {});
    await admin?.close();
  });

  for (const form of FORMS) {
    it(`${form.label}: ${form.sql.replace(/^SELECT .* FROM /, "... FROM ").replaceAll("{t}", "t").replaceAll("{p}", "p")}`, form.gap ? knownGap(form.gap) : {}, (ctx) => {
      if (refused.has(form.label)) {
        // A query the server does not keep live is refused at once: that is a limit, not a wrong answer.
        ctx.skip(`refused by the server: ${refused.get(form.label)}`);
        return;
      }
      ctx.diagnostic(`${checked.get(form.label) ?? 0} comparisons with Postgres`);
      assert.deepEqual((findings.get(form.label) ?? []).slice(0, 4), [], `seed ${SEED}`);
      assert.ok((checked.get(form.label) ?? 0) > STEPS, "the walk did not run");
    });
  }

  it("the walk refused no more than a few of the queries", (ctx) => {
    ctx.diagnostic(`refused: ${[...refused.keys()].join("; ") || "none"}`);
    assert.ok(refused.size <= 2, [...refused].map(([label, why]) => `${label}: ${why}`).join("\n"));
  });
});
