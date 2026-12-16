/**
 * One client's filter must not stop replication for everyone.
 *
 * A filter is checked against the rows that exist when it is first asked for. Rows written
 * later can make it fail: `10 / i > 1` meets a zero, `tx::int > 1` meets a text that is not
 * a number, `'abc' ~ tx` meets an invalid pattern, a date constant turns out to be one the
 * server's own reader cannot take. When that happens while
 * the server applies a transaction, the cost has to stay with the one shape or live query
 * (its clients are told to start over, or it is refused), and every other table keeps
 * syncing.
 *
 * Each case here starts a fresh server, makes one request that is answered before any row
 * can fail it, writes the row, and then looks at a shape on another table: its client must
 * be sent the next change, and `/v1/health` must still answer 200. For one case of each
 * kind the server is then ended and started again on the same storage: it must come back
 * and serve the other table.
 *
 * The filters stand where a row of the changed table is checked as it arrives: beside a
 * subquery in a shape, and on the joined table of a live query. The same filters in the
 * places that are already safe (a plain shape, inside the subquery, a live query on one
 * table) are here as controls.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { knownGap, openAdmin, qs, request, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { ShapeMirror } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

const ISSUE = "(#321)";
const STOP_GAP = `a filter that fails on a later row stops replication for every table, and health answers 503 ${ISSUE}`;
const RESTART_GAP = `after such a filter stopped replication the server does not come back on the same storage ${ISSUE}`;

type Admin = Awaited<ReturnType<typeof openAdmin>>;

interface Case {
  name: string;
  /** `{t}` is the table the filter reads, `{o}` the other table of the subquery or join. */
  shape?: string;
  live?: string;
  /** The write that makes the filter fail (or, for a constant, any write to the table). */
  write: string;
  /** Marked as a known gap. */
  stops?: boolean;
  /** Also end the server and start it again on the same storage. */
  restart?: boolean;
  /** Runs before the server starts, to give the rows other values. */
  before?: string;
}

const ZERO = `UPDATE {t} SET i = 0, note = 'y' WHERE id = 1`;
const TOUCH = `UPDATE {t} SET note = 'y' WHERE id = 1`;
const UNREADABLE = `UPDATE {t} SET tx = '(', j = '{"a":"x"}', note = 'y' WHERE id = 1`;
const BESIDE = `AND id IN (SELECT id FROM {o})`;
const JOINED = `SELECT o.id FROM {o} o JOIN {t} t ON o.id = t.id WHERE`;

const CASES: Case[] = [
  // A division that meets a zero in a later row.
  { name: "shape, beside a subquery: 10 / i > 1", shape: `(10 / i > 1) ${BESIDE}`, write: ZERO, stops: true, restart: true },
  { name: "shape, beside a subquery: 10 % i = 0", shape: `(10 % i = 0) ${BESIDE}`, write: ZERO, stops: true },
  { name: "shape, beside a subquery: (i - 1) / i = 0", shape: `((i - 1) / i = 0) ${BESIDE}`, write: ZERO, stops: true },
  { name: "live query, joined table: 10 / t.i > 1", live: `${JOINED} 10 / t.i > 1`, write: ZERO, stops: true, restart: true },
  { name: "live query, joined table: 10 % t.i = 1", live: `${JOINED} 10 % t.i = 1`, write: ZERO, stops: true },
  { name: "live query, join condition: 10 / t.i > 1", live: `SELECT o.id FROM {o} o LEFT JOIN {t} t ON o.id = t.id AND 10 / t.i > 1`, write: ZERO, stops: true },
  { name: "live query, joined table: ln(t.i) > 1", live: `${JOINED} ln(t.i) > 1`, write: ZERO },
  { name: "live query, joined table: sqrt(t.i - 1) > 1", live: `${JOINED} sqrt(t.i - 1) > 1`, write: ZERO },
  // A text or JSON value that stops being a number, or becomes an invalid pattern.
  { name: "shape, beside a subquery: tx::int > 1", shape: `(tx::int > 1) ${BESIDE}`, write: UNREADABLE, stops: true },
  { name: "live query, joined table: t.tx::int > 1", live: `${JOINED} t.tx::int > 1`, write: UNREADABLE, stops: true },
  { name: "live query, joined table: (t.j ->> 'a')::int > 0", live: `${JOINED} (t.j ->> 'a')::int > 0`, write: UNREADABLE, stops: true },
  { name: "live query, joined table: 'abc' ~ t.tx", live: `${JOINED} 'abc' ~ t.tx`, write: UNREADABLE, stops: true },
  // Nothing fails in Postgres here: the date is valid and so is the cast.
  {
    name: "live query, joined table: a date before Christ cast to a timestamp",
    live: `${JOINED} t.d::timestamp > '2020-01-01'`,
    write: `UPDATE {t} SET d = '0044-03-15 BC', note = 'y' WHERE id = 2`,
    stops: true,
  },
  {
    name: "live query, joined table: a text date in another valid form",
    live: `${JOINED} t.tx::date > '2000-01-01'`,
    write: `UPDATE {t} SET tx = 'January 8, 1999', note = 'y' WHERE id = 2`,
    stops: true,
    before: `UPDATE {t} SET tx = '2024-01-01'`,
  },
  // The failing expression is the join key itself.
  { name: "live query, join key: o.id = 10 / t.i", live: `SELECT o.id FROM {o} o JOIN {t} t ON o.id = 10 / t.i`, write: ZERO, stops: true },
  // A date or time constant that Postgres reads and the server's own reader may not.
  { name: "shape, beside a subquery: a date before Christ", shape: `(d = '0044-03-15 BC') ${BESIDE}`, write: TOUCH, stops: true, restart: true },
  { name: "shape, beside a subquery: the date 'epoch'", shape: `(d = 'epoch') ${BESIDE}`, write: TOUCH, stops: true },
  { name: "shape, beside a subquery: a date as month/day/year", shape: `(d = '01/02/2024') ${BESIDE}`, write: TOUCH, stops: true },
  { name: "shape, beside a subquery: the year 10000", shape: `(d = '10000-01-01') ${BESIDE}`, write: TOUCH, stops: true },
  { name: "shape, beside a subquery: a time with a named zone", shape: `(ts = '2024-01-01 00:00:00 America/New_York') ${BESIDE}`, write: TOUCH, stops: true },
  { name: "shape, beside a subquery: a timestamp before Christ", shape: `(ts = '0044-03-15 12:00:00+00 BC') ${BESIDE}`, write: TOUCH, stops: true },
  { name: "live query, joined table: a date before Christ", live: `${JOINED} t.d = '0044-03-15 BC'`, write: TOUCH, stops: true },
  // The same filters where they are already safe.
  { name: "control, plain shape: 10 / i > 1", shape: `10 / i > 1`, write: ZERO },
  { name: "control, plain shape: a date before Christ", shape: `d = '0044-03-15 BC'`, write: TOUCH },
  { name: "control, inside the subquery: 10 / i > 1", shape: `id IN (SELECT id FROM {t} WHERE 10 / i > 1)`, write: ZERO },
  { name: "control, live query on one table: 10 / i > 1", live: `SELECT id FROM {t} WHERE 10 / i > 1`, write: ZERO },
  { name: "control, live query, first table of the join: 10 / t.i > 1", live: `SELECT t.id FROM {t} t JOIN {o} o ON o.id = t.id WHERE 10 / t.i > 1`, write: ZERO, restart: true },
];

/**
 * How long the other table's client is given to see a change, and how long a restart on
 * the same storage may take. A healthy server needs a fraction of a second for either, so
 * the cases marked as known gaps wait less: they are expected to run into the limit.
 */
const syncWaitMs = (c: Case): number => (c.stops ? 2_000 : 5_000);
const restartWaitMs = (c: Case): number => (c.stops ? 5_000 : 10_000);

describe("replication survives a filter that fails on a later row", { skip: !pgAvailable && "no Postgres" }, () => {
  let admin: Admin;

  before(async () => {
    admin = await openAdmin();
  });

  after(async () => {
    await admin?.close();
  });

  for (const c of CASES) {
    describe(c.name, () => {
      const tag = uniqueTag();
      const t = `rs_${tag}`;
      const o = `rso_${tag}`;
      const control = `rsc_${tag}`;
      let server: TargetServer | undefined;
      let first: TargetServer | undefined;
      let requestStatus = 0;
      let seen = "";
      let healthy = false;
      let restarted: string | undefined;
      let seenAfterRestart = "";
      let logLine = "";

      const fill = (sql: string): string => sql.replaceAll("{t}", `"${t}"`).replaceAll("{o}", `"${o}"`);

      /** Writes the next value to the control table and waits for a client to be sent it. */
      async function controlSees(mirror: ShapeMirror, value: number, waitMs: number): Promise<string> {
        await admin.query(`UPDATE "${control}" SET v = ${value}`);
        const deadline = Date.now() + waitMs;
        let v = "";
        for (;;) {
          await mirror.catchUp().catch(() => {});
          v = String([...mirror.rows.values()][0]?.v);
          if (v === String(value) || Date.now() > deadline) return v;
          await sleep(100);
        }
      }

      before(async () => {
        await admin.query(`CREATE TABLE "${t}" (id int PRIMARY KEY, i int, d date, ts timestamptz, tx text, j jsonb, note text)`);
        await admin.query(
          `INSERT INTO "${t}" VALUES (1, 5, '2024-01-01', '2024-01-01 00:00:00+00', '5', '{"a":1}', 'x'), (2, 5, '2024-01-02', '2024-01-02 00:00:00+00', '5', '{"a":2}', 'x')`,
        );
        await admin.query(`CREATE TABLE "${o}" (id int PRIMARY KEY)`);
        await admin.query(`INSERT INTO "${o}" VALUES (1), (2), (3)`);
        await admin.query(`CREATE TABLE "${control}" (id int PRIMARY KEY, v int)`);
        await admin.query(`INSERT INTO "${control}" VALUES (1, 0)`);

        if (c.before) await admin.query(fill(c.before));
        server = first = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" } });
        const target = c.shape
          ? `/v1/shape?${qs({ table: t, where: fill(c.shape), offset: "-1" })}`
          : `/v1/query?${qs({ sql: fill(c.live!), offset: "-1" })}`;
        requestStatus = (await request(server.port, target, { timeoutMs: 15_000 })).status;

        const mirror = new ShapeMirror(() => server!.port, { table: control }, "/v1/shape");
        await mirror.catchUp();
        await admin.query(fill(c.write));
        seen = await controlSees(mirror, 1, syncWaitMs(c));
        healthy = (await server.health()).ok;
        logLine = server.logs().split("\n").find((l) => l.includes("replication stream failed")) ?? "";

        if (!c.restart) return;
        await server.end("SIGTERM");
        try {
          server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" }, resume: first, startTimeoutMs: restartWaitMs(c) });
          restarted = "";
          const again = new ShapeMirror(() => server!.port, { table: control }, "/v1/shape");
          await again.catchUp();
          seenAfterRestart = await controlSees(again, 2, syncWaitMs(c));
        } catch (err) {
          restarted = (err as Error).message.split("\n")[0]!.slice(0, 200);
        }
      });

      after(async () => {
        await server?.stop().catch(() => {});
        if (first && first !== server) await first.stop().catch(() => {});
        await first?.dropReplicationObjects(admin).catch(() => {});
        for (const name of [t, o, control]) await admin.query(`DROP TABLE IF EXISTS "${name}"`);
      });

      it("another table keeps syncing and the server stays healthy", c.stops ? knownGap(STOP_GAP) : {}, () => {
        assert.ok(
          seen === "1" && healthy,
          `the request was answered ${requestStatus}; after the write the other table's client holds v = ${seen} (Postgres has 1), ` +
            `health is ${healthy ? "200" : "not 200"}; server log: ${logLine.slice(0, 200) || "(no replication failure logged)"}`,
        );
      });

      if (c.restart) {
        it("the server comes back on the same storage", c.stops ? knownGap(RESTART_GAP) : {}, () => {
          assert.equal(restarted, "", `the server did not start again within ${restartWaitMs(c) / 1000} s: ${restarted}`);
          assert.equal(seenAfterRestart, "2", `after the restart the other table's client holds v = ${seenAfterRestart} (Postgres has 2)`);
        });
      }
    });
  }
});
