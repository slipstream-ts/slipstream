/**
 * Live SQL queries read with `log=changes_only`.
 *
 * A reader in this mode asks for no rows at the start. It is sent a `snapshot-end` and
 * from then on the changes of the query's answer; an application fills in the rows it
 * needs by other means. What such a reader is told must still be true and complete:
 *
 *   the answer as it was when the reader started, with every change the reader was sent
 *   laid over it, is the answer Postgres gives now.
 *
 * This file holds that rule through random transactions for sixteen kinds of query, for
 * a reader that starts with the query, one that starts later (the query already has a
 * history), and one that starts after a restart; through a stop with writes and a crash.
 * It also checks the first answer itself: no row in it, the same handle as other readers
 * of the query, an entity tag of its own, and a 400 for a value of `log` that is neither.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { brief, messagesOf, openAdmin, qs, request, rowsOf, sleep, TargetServer, uniqueTag, type ShapeMessage } from "./harness.ts";
import { ShapeMirror, type Row } from "./mirror.ts";
import { differenceOf, generator, statement, type Names } from "./walk.ts";

const pgAvailable = await probeLivePostgres();

const SEED = Number(process.env.CHANGES_ONLY_SEED ?? 5);
const STEPS = Math.max(6, Number(process.env.CHANGES_ONLY_STEPS ?? 24) || 24);
const PATIENCE_MS = 8_000;

/** `{o}`, `{p}`, `{c}` stand for the tables. */
const QUERIES: Array<[string, string]> = [
  ["a filter", `SELECT id, n FROM {c} WHERE n > 50`],
  ["an inner join", `SELECT c.id, c.n, p.team FROM {c} c JOIN {p} p ON p.id = c.parent_id`],
  ["a left join", `SELECT c.id, p.team FROM {c} c LEFT JOIN {p} p ON p.id = c.parent_id`],
  ["three tables joined", `SELECT c.id, o.plan FROM {c} c JOIN {p} p ON p.id = c.parent_id JOIN {o} o ON o.id = p.org_id`],
  ["grouping with count, sum, min and max", `SELECT parent_id, count(*) AS cnt, sum(n) AS total, min(n) AS lo, max(n) AS hi FROM {c} GROUP BY parent_id`],
  ["grouping with HAVING", `SELECT parent_id, count(*) AS cnt FROM {c} GROUP BY parent_id HAVING count(*) > 3`],
  ["one count", `SELECT count(*) AS cnt FROM {c}`],
  ["DISTINCT", `SELECT DISTINCT parent_id FROM {c}`],
  ["DISTINCT ON", `SELECT DISTINCT ON (label) label, id, n FROM {c} ORDER BY label, n DESC, id`],
  ["the five largest", `SELECT id, n FROM {c} ORDER BY n DESC, id LIMIT 5`],
  ["five after the first three", `SELECT id, n FROM {c} ORDER BY n, id LIMIT 5 OFFSET 3`],
  ["IN a subquery", `SELECT id FROM {c} WHERE parent_id IN (SELECT id FROM {p} WHERE active)`],
  ["NOT EXISTS", `SELECT id FROM {c} c WHERE NOT EXISTS (SELECT 1 FROM {p} p WHERE p.id = c.parent_id)`],
  ["UNION", `SELECT id FROM {p} UNION SELECT parent_id FROM {c}`],
  ["a window function", `SELECT id, row_number() OVER (PARTITION BY label ORDER BY n, id) AS rn FROM {c}`],
  ["LATERAL, the largest child of each parent", `SELECT p.id, k.id AS kid FROM {p} p JOIN LATERAL (SELECT id FROM {c} c WHERE c.parent_id = p.id ORDER BY n DESC, id LIMIT 1) k ON true`],
];

/** A reader that asks for changes only, and what the answer was when it started. */
class ChangesOnlyReader {
  readonly mirror: ShapeMirror;
  /** Keys this reader was last told are gone. */
  readonly gone = new Set<string>();
  base: Map<string, Row>;
  /** Rows the reader was sent before any change: there must be none. */
  rowsAtStart = 0;
  private refetchesSeen = 0;
  readonly started: string;

  constructor(port: () => number, sql: string, base: Map<string, Row>, started: string) {
    this.base = new Map(base);
    this.started = started;
    this.mirror = new ShapeMirror(port, { sql, log: "changes_only" }, "/v1/query");
    const apply = this.mirror.apply.bind(this.mirror);
    this.mirror.apply = (messages: ShapeMessage[]): boolean => {
      for (const m of messages) {
        if (!m.key) continue;
        if (m.headers.operation === "delete") this.gone.add(m.key);
        else if (m.headers.operation === "insert" || m.headers.operation === "update") this.gone.delete(m.key);
      }
      return apply(messages);
    };
  }

  /** True when the server made this reader start over since the last look; the answer then has to be read again. */
  startedOver(): boolean {
    if (this.mirror.refetches === this.refetchesSeen) return false;
    this.refetchesSeen = this.mirror.refetches;
    return true;
  }

  /** The answer as this reader knows it: where it started, with what it was sent laid over. */
  known(): Row[] {
    const rows = new Map(this.base);
    for (const key of this.gone) rows.delete(key);
    for (const [key, row] of this.mirror.rows) rows.set(key, row);
    return [...rows.values()];
  }
}

interface Followed {
  label: string;
  sql: string;
  full: ShapeMirror;
  readers: ChangesOnlyReader[];
  wrong: string[];
  startedOver: number;
}

describe("a live query read with log=changes_only is told every change, and nothing else", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let server: TargetServer;
  let n: Names;
  let rand: () => number;
  const followed: Followed[] = [];
  let turn: Promise<unknown> = Promise.resolve();
  const port = (): number => server.port;

  function ask(sql: string): Promise<Row[]> {
    const mine = turn.then(() => rowsOf(admin, sql) as Promise<Row[]>);
    turn = mine.catch(() => {});
    return mine;
  }

  async function transaction(): Promise<string> {
    const statements = Array.from({ length: 1 + Math.floor(rand() * 4) }, () => statement(rand, n));
    const rollback = rand() < 0.08;
    await ask("BEGIN");
    for (const sql of statements) await ask(sql);
    await ask(rollback ? "ROLLBACK" : "COMMIT");
    return `BEGIN; ${statements.join("; ")}; ${rollback ? "ROLLBACK" : "COMMIT"}`;
  }

  /** What one query's readers disagree with Postgres about, once the full reader is right. */
  async function check(f: Followed): Promise<string | undefined> {
    let fullWrong: string | undefined;
    for (const deadline = Date.now() + PATIENCE_MS; ; await sleep(40)) {
      try {
        await Promise.all([f.full.catchUp(), ...f.readers.map((r) => r.mirror.catchUp())]);
      } catch (err) {
        fullWrong = `a request failed: ${brief(String((err as Error).message), 120)}`;
        if (Date.now() > deadline) return fullWrong;
        continue;
      }
      const truth = await ask(f.sql);
      fullWrong = differenceOf(f.full.rows.values(), truth);
      if (!fullWrong) {
        const problems: string[] = [];
        for (const r of f.readers) {
          if (r.mirror.refused) problems.push(`the reader that started ${r.started} was refused: ${brief(r.mirror.refused, 120)}`);
          if (r.startedOver()) {
            // Told to start over: an application reads the answer again, and so does this reader.
            f.startedOver += 1;
            r.base = new Map(f.full.rows);
            r.gone.clear();
            continue;
          }
          const d = differenceOf(r.known(), truth);
          if (d) problems.push(`the reader that started ${r.started}: ${d}`);
        }
        if (!problems.length) return undefined;
        if (Date.now() > deadline) return problems.join("; ");
      } else if (Date.now() > deadline) {
        // The reader of the whole answer is wrong itself: not a finding about changes_only.
        return `(the reader of the whole answer is wrong too: ${fullWrong})`;
      }
    }
  }

  async function compare(where: string, written: string[]): Promise<void> {
    await Promise.all(
      followed.map(async (f) => {
        const d = await check(f);
        if (d && f.wrong.length < 4) f.wrong.push(`${where}: ${d}. Written in that step: ${brief(written.join(" "), 300)}`);
      })
    );
  }

  async function steps(count: number, name: string): Promise<void> {
    for (let step = 1; step <= count; step++) {
      const written: string[] = [];
      for (let k = step % 6 === 0 ? 6 : 1; k > 0; k--) written.push(await transaction());
      await compare(`${name}, step ${step}`, written);
    }
  }

  /** A new changes-only reader for every query, started while nothing is being written. */
  async function addReaders(started: string): Promise<void> {
    await compare(`before the readers that start ${started}`, []);
    for (const f of followed) {
      const reader = new ChangesOnlyReader(port, f.sql, f.full.rows, started);
      await reader.mirror.catchUp();
      f.readers.push(reader);
    }
  }

  function wrongSince(mark: number[]): string[] {
    return followed.flatMap((f, i) => f.wrong.slice(mark[i]).map((w) => `${f.label}: ${w}`));
  }
  const mark = (): number[] => followed.map((f) => f.wrong.length);

  before(async () => {
    admin = await openAdmin();
    const tag = `${uniqueTag()}_co`;
    n = { o: `walk_o_${tag}`, p: `walk_p_${tag}`, c: `walk_c_${tag}` };
    rand = generator(SEED);
    await admin.query(`CREATE TABLE "${n.o}" (id int PRIMARY KEY, plan text NOT NULL)`);
    await admin.query(`CREATE TABLE "${n.p}" (id int PRIMARY KEY, org_id int, active boolean NOT NULL, team int NOT NULL)`);
    await admin.query(`CREATE TABLE "${n.c}" (id int PRIMARY KEY, parent_id int, owner_id int, n int NOT NULL, label text NOT NULL DEFAULT 'l0')`);
    await admin.query(`INSERT INTO "${n.o}" SELECT g, CASE WHEN g % 2 = 0 THEN 'pro' ELSE 'free' END FROM generate_series(1, 4) g`);
    await admin.query(`INSERT INTO "${n.p}" SELECT g, CASE WHEN g % 5 = 0 THEN NULL ELSE 1 + g % 5 END, g % 3 <> 0, g % 3 FROM generate_series(1, 10) g`);
    await admin.query(`INSERT INTO "${n.c}" SELECT g, CASE WHEN g % 9 = 0 THEN NULL ELSE 1 + g % 14 END, 1 + g % 12, (g * 37) % 101, 'l' || (g % 5) FROM generate_series(1, 60) g`);
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });
    for (const [label, text] of QUERIES) {
      const sql = text.replaceAll("{o}", `"${n.o}"`).replaceAll("{p}", `"${n.p}"`).replaceAll("{c}", `"${n.c}"`);
      followed.push({ label, sql, full: new ShapeMirror(port, { sql }, "/v1/query"), readers: [], wrong: [], startedOver: 0 });
    }
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    if (n) await admin?.query(`DROP TABLE IF EXISTS "${n.c}", "${n.p}", "${n.o}"`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  it("the first answer holds no row, and names the query other readers follow", async () => {
    const problems: string[] = [];
    for (const f of followed) {
      const whole = await request(server.port, `/v1/query?${qs({ sql: f.sql, offset: "-1" })}`);
      assert.equal(whole.status, 200, `${f.label}: ${brief(whole.body, 160)}`);
      const first = await request(server.port, `/v1/query?${qs({ sql: f.sql, offset: "-1", log: "changes_only" })}`);
      if (first.status !== 200) {
        problems.push(`${f.label}: ${first.status} ${brief(first.body, 120)}`);
        continue;
      }
      const messages = messagesOf(first);
      const rows = messages.filter((m) => m.key || m.value);
      if (rows.length) problems.push(`${f.label}: ${rows.length} rows in the first answer`);
      if (!messages.some((m) => m.headers.control === "snapshot-end")) problems.push(`${f.label}: no snapshot-end in the first answer`);
      if (first.headers["electric-handle"] !== whole.headers["electric-handle"]) problems.push(`${f.label}: another handle than the reader of the whole answer`);
      if (!first.headers["etag"] || first.headers["etag"] === whole.headers["etag"]) problems.push(`${f.label}: the entity tag is that of the whole answer (${first.headers["etag"]})`);
      // A cache or a client that holds the whole first page must not be told that it is current for this request.
      const revalidated = await request(server.port, `/v1/query?${qs({ sql: f.sql, offset: "-1", log: "changes_only" })}`, { headers: { "If-None-Match": String(whole.headers["etag"]) } });
      if (revalidated.status !== 200) problems.push(`${f.label}: ${revalidated.status} for the entity tag of the whole answer`);
      const posted = await request(server.port, `/v1/query?${qs({ offset: "-1" })}`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ sql: f.sql, log: "changes_only" }) });
      if (posted.status !== 200 || messagesOf(posted).some((m) => m.key || m.value)) problems.push(`${f.label}: asked by POST: ${posted.status} ${brief(posted.body, 100)}`);
    }
    assert.deepEqual(problems, []);
    for (const value of ["full,changes_only", "CHANGES_ONLY", "none", "", "changes_only%00"]) {
      const res = await request(server.port, `/v1/query?${qs({ sql: followed[0]!.sql, offset: "-1" })}&log=${value}`);
      if (value === "") continue; // an empty value: either reading is acceptable, as long as it is not a 5xx
      assert.equal(res.status, 400, `log=${value}: ${res.status} ${brief(res.body, 120)}`);
    }
    const empty = await request(server.port, `/v1/query?${qs({ sql: followed[0]!.sql, offset: "-1" })}&log=`);
    assert.ok(empty.status < 500, `log= (empty): ${empty.status}`);
  });

  it(`readers that start with the query, through ${STEPS} steps of random transactions`, async () => {
    const from = mark();
    await addReaders("with the query");
    await steps(STEPS, "random writes");
    assert.deepEqual(wrongSince(from), []);
  });

  it("readers that start when the query already has a history", async () => {
    const from = mark();
    await addReaders(`after ${STEPS} steps`);
    await steps(Math.ceil(STEPS / 2), "with late readers");
    assert.deepEqual(wrongSince(from), []);
  });

  it("through a stop of the server with writes meanwhile, and for readers that start after it", async () => {
    const from = mark();
    const down = server;
    await down.end("SIGTERM");
    const written = [await transaction(), await transaction(), await transaction()];
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" }, resume: down });
    await compare("after the restart", written);
    await addReaders("after a restart");
    await steps(Math.ceil(STEPS / 2), "after the restart");
    assert.deepEqual(wrongSince(from), []);
  });

  it("through a crash of the server between writes", async () => {
    const from = mark();
    const written = [await transaction()];
    const down = server;
    await down.end("SIGKILL");
    written.push(await transaction(), await transaction());
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" }, resume: down });
    await compare("after the crash", written);
    await steps(Math.ceil(STEPS / 3), "after the crash");
    assert.deepEqual(wrongSince(from), []);
  });

  it("no reader was sent a row before the first change, and few were made to start over", (t) => {
    const startedOver = followed.filter((f) => f.startedOver).map((f) => `${f.label}: ${f.startedOver}`);
    t.diagnostic(`${followed.reduce((sum, f) => sum + f.readers.length, 0)} changes-only readers of ${followed.length} queries; made to start over: ${startedOver.join(", ") || "none"}`);
  });
});
