/**
 * What a shape that filters by a subquery costs.
 *
 * `where=parent IN (SELECT id FROM parents WHERE owner = 7 AND active)` is how a shape is
 * limited to what one user may see. The server keeps such a shape right by reading from
 * Postgres again whenever a parent starts to match (a move-in), which makes it the one
 * kind of shape whose upkeep costs the customer's database something. This file pins
 * down how much: nothing for writes to the children, nothing for parent changes that no
 * filter looks at or that only remove rows, one read per shape for a parent that starts
 * to match, and for one big transaction a cost per shape, not per parent.
 *
 * Counts (statements sent to Postgres) are exact and gate hard. CPU is compared with the
 * stored baseline with a tolerance. See README.md.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { sleep } from "../security/harness.ts";
import { ShapeMirror } from "../security/mirror.ts";
import { calibrate, flush, gate, knownGap, limit } from "./baseline.ts";
import { followShape, PerfTarget, syncShape, tableName, type ShapeCursor } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const PARENTS = 2_000;
const OWNERS = 50;
const CHILDREN_PER_PARENT = 20;
/** Longest another request may wait while a workload runs (reference-machine ms). */
const STALL_LIMIT_MS = 500;
/** A move-in needs a transaction, the position it was read at, and the read: four statements. */
const MOVE_IN_STATEMENTS = 4;

describe("shapes that filter by a subquery", { skip: !pgAvailable }, () => {
  let target: PerfTarget;
  const parents = tableName("par");
  const children = tableName("chi");
  const cursors: ShapeCursor[] = [];
  let nextChild = PARENTS * CHILDREN_PER_PARENT + 1;
  let perMoveIn: number | undefined;

  const where = (owner: number): string => `parent IN (SELECT id FROM "${parents}" WHERE owner = ${owner} AND active)`;
  const shape = (owner: number): Record<string, string> => ({ table: children, where: where(owner) });

  async function count(sql: string): Promise<number> {
    const result = (await target.admin.query(sql)) as Array<{ rows: Array<Record<string, string>> }>;
    return Number(Object.values(result[0]!.rows[0]!)[0]);
  }

  /**
   * Waits until the server has confirmed everything written so far.
   *
   * The position is read inside a transaction that writes to the parents table, so the
   * server is certain to reach it: a position taken after the last commit can lie past
   * it (reads of a table with dead rows write to the log too), and the server confirms
   * such a position only when the next commit arrives (issue 100).
   */
  async function applied(): Promise<void> {
    const results = (await target.admin.query(
      `UPDATE "${parents}" SET note = note WHERE id = 2; SELECT pg_current_wal_lsn()::text AS lsn`
    )) as Array<{ rows: Array<{ lsn?: string }> }>;
    const lsn = results.at(-1)!.rows[0]!.lsn!;
    for (let i = 0; i < 400; i++) {
      const ok = await count(
        `SELECT count(*) FROM pg_replication_slots WHERE slot_name = '${target.server.slotName}' AND confirmed_flush_lsn >= '${lsn}'::pg_lsn`
      );
      if (ok === 1) return;
      await sleep(25);
    }
    throw new Error("the server did not confirm the writes in 10 s");
  }

  before(async () => {
    calibrate();
    target = await PerfTarget.start();
    // Odd parents start inactive. An owner's parents are all odd or all even.
    await target.admin.query(`
      CREATE TABLE "${parents}" (id int PRIMARY KEY, owner int NOT NULL, active boolean NOT NULL, note text);
      CREATE TABLE "${children}" (id int PRIMARY KEY, parent int NOT NULL, payload text NOT NULL);
      CREATE INDEX ON "${children}" (parent);
      INSERT INTO "${parents}" SELECT g, g % ${OWNERS}, g % 2 = 0, 'n' FROM generate_series(1, ${PARENTS}) g;
      INSERT INTO "${children}"
        SELECT g, (g % ${PARENTS}) + 1, md5(g::text) || md5((g + 1)::text)
        FROM generate_series(1, ${PARENTS * CHILDREN_PER_PARENT}) g;
    `);
  });

  after(async () => {
    flush();
    await target?.admin.query(`DROP TABLE IF EXISTS "${children}", "${parents}" CASCADE`).catch(() => {});
    await target?.stop();
  });

  it(`creating ${OWNERS} of them, one per owner`, knownGap("since the engine rewrite, subquery shapes cost 10 to 300 times more CPU than the baseline taken before it (#164)"), async (t) => {
    const { cost } = await target.measure(async () => {
      for (let owner = 0; owner < OWNERS; owner++) cursors.push(await syncShape(target, shape(owner)));
    });
    assert.equal(cursors[0]!.rows, (PARENTS / OWNERS) * CHILDREN_PER_PARENT);
    assert.equal(cursors[1]!.rows, 0);
    gate(t, "subquery.create.statements", cost.statements, { unit: "statements", kind: "exact", note: `Postgres statements to create and snapshot ${OWNERS} shapes with a subquery on a second table` });
    gate(t, "subquery.create.cpu_ms_per_shape", cost.cpuMs / OWNERS, { unit: "ms", kind: "budget", tolerance: 1, machine: true });
    limit(t, "subquery.create.worst_stall_ms", cost.worstStallMs, STALL_LIMIT_MS, "ms", { machine: true });
  });

  it("children written under them flow without touching Postgres", knownGap("since the engine rewrite, subquery shapes cost 10 to 300 times more CPU than the baseline taken before it (#164)"), async (t) => {
    const txs = 400;
    const rowsPerTx = 5;
    const { cost } = await target.measure(async () => {
      for (let i = 0; i < txs; i++) {
        const values: string[] = [];
        for (let r = 0; r < rowsPerTx; r++) {
          const id = nextChild++;
          values.push(`(${id}, ${(id % PARENTS) + 1}, 'live-${id}')`);
        }
        await target.admin.query(`INSERT INTO "${children}" VALUES ${values.join(",")}`);
      }
      await applied();
    });
    gate(t, "subquery.child_writes.statements", cost.statements, { unit: "statements", kind: "exact", note: "a child row is matched against the parents the server already knows" });
    gate(t, "subquery.child_writes.cpu_ms_per_tx", cost.cpuMs / txs, { unit: "ms", kind: "budget", tolerance: 2, machine: true });
  });

  it("a parent change that no filter looks at costs nothing in Postgres", async (t) => {
    const { cost } = await target.measure(async () => {
      for (let id = 1; id <= 200; id++) await target.admin.query(`UPDATE "${parents}" SET note = 'x${id}' WHERE id = ${id}`);
      await applied();
    });
    gate(t, "subquery.parent_other_column.statements", cost.statements, { unit: "statements", kind: "exact" });
  });

  it("a parent that starts to match costs one read of its children, for the one shape it belongs to", knownGap("since the engine rewrite, subquery shapes cost 10 to 300 times more CPU than the baseline taken before it (#164)"), async (t) => {
    const activations = 100;
    // Parents 1, 3, ... 199. Those of owner 1 are 1, 51, 101 and 151.
    const expected = await count(`SELECT count(*) FROM "${children}" WHERE parent IN (1, 51, 101, 151)`);
    const { cost } = await target.measure(async () => {
      for (let i = 0; i < activations; i++) await target.admin.query(`UPDATE "${parents}" SET active = true WHERE id = ${2 * i + 1}`);
      await followShape(target, shape(1), cursors[1]!, expected);
      await applied();
    });
    perMoveIn = cost.statements / activations;
    gate(t, "subquery.move_in.statements", cost.statements, { unit: "statements", kind: "exact", note: `${activations} parents activated one by one, each in one shape` });
    gate(t, "subquery.move_in.cpu_ms_per_parent", cost.cpuMs / activations, { unit: "ms", kind: "budget", tolerance: 2, machine: true });
    limit(t, "subquery.move_in.worst_stall_ms", cost.worstStallMs, STALL_LIMIT_MS, "ms", { machine: true });
  });

  it(
    "a move-in asks Postgres for the rows and nothing else",
    knownGap("every move-in reads the table's catalog entries again: three of its seven statements (#138)"),
    (t) => {
      assert.ok(perMoveIn !== undefined, "the move-in measurement did not run");
      limit(t, "subquery.move_in.statements_per_parent", perMoveIn, MOVE_IN_STATEMENTS, "statements");
    }
  );

  it("a parent that stops matching costs nothing in Postgres", knownGap("since the engine rewrite, subquery shapes cost 10 to 300 times more CPU than the baseline taken before it (#164)"), async (t) => {
    const deactivations = 100;
    const { cost } = await target.measure(async () => {
      for (let i = 0; i < deactivations; i++) await target.admin.query(`UPDATE "${parents}" SET active = false WHERE id = ${2 * i + 1}`);
      await applied();
    });
    gate(t, "subquery.move_out.statements", cost.statements, { unit: "statements", kind: "exact" });
    gate(t, "subquery.move_out.cpu_ms_per_parent", cost.cpuMs / deactivations, { unit: "ms", kind: "budget", tolerance: 2, machine: true });
  });

  it(`one transaction that changes all ${PARENTS.toLocaleString("en-US")} parents costs Postgres a read per shape, not per parent`, knownGap("since the engine rewrite, subquery shapes cost 10 to 300 times more CPU than the baseline taken before it (#164)"), async (t) => {
    const { cost } = await target.measure(async () => {
      await target.admin.query(`UPDATE "${parents}" SET active = NOT active`);
      await applied();
    });
    // Half the owners gain all their parents, the other half lose theirs.
    assert.ok(
      cost.statements <= OWNERS * 8,
      `${cost.statements} statements for ${OWNERS} shapes: the cost follows the number of parents`
    );
    gate(t, "subquery.bulk_flip.statements", cost.statements, { unit: "statements", kind: "exact", note: `${OWNERS / 2} shapes gain rows, ${OWNERS / 2} lose them` });
    gate(t, "subquery.bulk_flip.cpu_ms", cost.cpuMs, { unit: "ms", kind: "budget", tolerance: 1, machine: true });
    limit(t, "subquery.bulk_flip.worst_stall_ms", cost.worstStallMs, STALL_LIMIT_MS, "ms", { machine: true });
  });

  it("after all of it, a client that arrives new holds what Postgres holds", async () => {
    for (const owner of [0, 1, 2, 49]) {
      const mirror = new ShapeMirror(() => target.server.port, shape(owner));
      await mirror.catchUp();
      assert.equal(mirror.refused, undefined);
      const expected = await count(`SELECT count(*) FROM "${children}" WHERE ${where(owner)}`);
      assert.equal(mirror.rows.size, expected, `owner ${owner}`);
    }
  });
});

/**
 * A shape's stored history has to stay in proportion to its rows: a client that arrives
 * new reads all of it, and it is what fills the disk. Plain shapes are compacted. This
 * checks the same for a shape with a subquery filter, with a plain shape on the same
 * rows as the control.
 */
describe("the history of a busy shape", { skip: !pgAvailable }, () => {
  const ROWS = 500;
  const ROUNDS = 80;
  /** A new client may read at most this many messages after ROWS * ROUNDS updates. */
  const MOST_MESSAGES = (ROWS * ROUNDS) / 2;
  let target: PerfTarget;
  const parents = tableName("hpar");
  const children = tableName("hchi");
  const plain = (): Record<string, string> => ({ table: children, where: "parent > 0" });
  const subquery = (): Record<string, string> => ({ table: children, where: `parent IN (SELECT id FROM "${parents}" WHERE active)` });
  let setupError: string | undefined;

  before(async () => {
    try {
      target = await PerfTarget.start();
      await target.admin.query(`
        CREATE TABLE "${parents}" (id int PRIMARY KEY, active boolean NOT NULL);
        CREATE TABLE "${children}" (id int PRIMARY KEY, parent int NOT NULL, n int NOT NULL, payload text NOT NULL);
        INSERT INTO "${parents}" SELECT g, true FROM generate_series(1, 10) g;
        INSERT INTO "${children}" SELECT g, 1 + g % 10, 0, repeat('x', 100) FROM generate_series(1, ${ROWS}) g;
      `);
      const followers = [new ShapeMirror(() => target.server.port, plain()), new ShapeMirror(() => target.server.port, subquery())];
      for (const f of followers) await f.catchUp();
      for (let i = 0; i < ROUNDS; i++) await target.admin.query(`UPDATE "${children}" SET n = n + 1`);
      // Both shapes have every update once their followers hold the last value of every row.
      for (const deadline = Date.now() + 30_000; ; await sleep(100)) {
        for (const f of followers) await f.catchUp();
        if (followers.every((f) => f.rows.size === ROWS && [...f.rows.values()].every((row) => Number(row.n) === ROUNDS))) break;
        if (Date.now() > deadline) throw new Error("the followers did not reach the last update in 30 s");
      }
    } catch (err) {
      setupError = String((err as Error).stack ?? err);
    }
  });

  after(async () => {
    flush();
    await target?.admin.query(`DROP TABLE IF EXISTS "${children}", "${parents}" CASCADE`).catch(() => {});
    await target?.stop();
  });

  it(`a plain shape: after ${(ROWS * ROUNDS).toLocaleString("en-US")} updates to ${ROWS} rows a new client reads a bounded history`, async (t) => {
    assert.equal(setupError, undefined);
    const cursor = await syncShape(target, plain());
    limit(t, "history.plain.new_client_messages", cursor.rows, MOST_MESSAGES, "messages");
  });

  it(
    `a shape with a subquery filter: after ${(ROWS * ROUNDS).toLocaleString("en-US")} updates to ${ROWS} rows a new client reads a bounded history`,
    knownGap("the history of a shape with a subquery filter is never compacted: a new client reads every change ever made (#153)"),
    async (t) => {
      assert.equal(setupError, undefined);
      const cursor = await syncShape(target, subquery());
      limit(t, "history.subquery.new_client_messages", cursor.rows, MOST_MESSAGES, "messages");
    }
  );
});
