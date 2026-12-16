/**
 * Many tables on one server, and tables that come and go.
 *
 * The other files put their load on one table. A real application has a schema: a hundred
 * tables or more, each with a few shapes, all on one replication stream and one
 * publication. This file checks that the server's cost per table stays what it is for one
 * table, and that the publication follows the shapes in both directions:
 *
 * - a table joins the publication with its first shape and leaves it with its last, so
 *   Postgres stops decoding and sending changes nobody is syncing;
 * - a table whose last shape is deleted while a new one is being created must end up
 *   published. The other outcome is the worst kind of failure: a shape that syncs once
 *   and then never changes again, with nothing to tell the client.
 *
 * What the server leaves behind: `REPLICA IDENTITY FULL` stays on a table after
 * its last shape is gone (the test records it, it does not fail on it).
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { openAdmin, request, rowsOf, sleep } from "../security/harness.ts";
import { calibrate, flush, knownGap, limit } from "./baseline.ts";
import { BURST_GAP, followShape, PerfTarget, syncShape, tableName, TOO_MANY_AT_ONCE, type LogCursor } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const TABLES = 150;
/** Tables whose only shape is deleted while another is created (the race). */
const RACED = 40;
/** Tables that keep their first shape to the end. */
const KEPT = 80;
/** Statements for the first shape on one table, alone (see shapes.perf.ts). */
const FIRST_SHAPE_ALONE = 31;

describe("many tables on one server", { skip: !pgAvailable }, () => {
  let target: PerfTarget;
  const prefix = tableName("mt");
  const tables = Array.from({ length: TABLES }, (_, i) => `${prefix}_${i}`);
  /** What a client of each table asks for now, and where it is in the log. */
  const clients: { params: Record<string, string>; cursor: LogCursor }[] = [];
  /** Tables whose first shape was refused with a 400 in the burst (#163). */
  const refusedForGood = new Set<string>();

  async function published(): Promise<number> {
    const rows = await rowsOf(
      target.admin,
      `SELECT count(*)::int AS n FROM pg_publication_tables WHERE pubname LIKE 'electric_ts%' AND tablename LIKE '${prefix}\\_%'`
    );
    return Number(rows[0]!.n);
  }

  async function publishedBecomes(count: number, withinMs: number): Promise<number> {
    let seen = await published();
    for (const deadline = Date.now() + withinMs; seen !== count && Date.now() < deadline; ) {
      await sleep(100);
      seen = await published();
    }
    return seen;
  }

  function deleteShape(table: string, handle: string) {
    return request(target.port, `/v1/shape?${new URLSearchParams({ table, handle })}`, { method: "DELETE", timeoutMs: 30_000 });
  }

  /** Whether the next change reaches the client within 10 s. */
  function arrives(client: { params: Record<string, string>; cursor: LogCursor }): Promise<string> {
    const followed = followShape(target, client.params, client.cursor, 1).then(
      () => "",
      (err) => `${client.params.table}: ${String(err).slice(0, 160)}`
    );
    return Promise.race([followed, sleep(10_000).then(() => `${client.params.table}: no change in 10 s`)]);
  }

  /** One transaction that changes a row in each of the tables. */
  function changeAll(names: string[], val: string): Promise<unknown> {
    return target.admin.query(`BEGIN; ${names.map((n) => `UPDATE "${n}" SET val = '${val}' WHERE id = 1;`).join(" ")} COMMIT;`);
  }

  before(async () => {
    calibrate();
    target = await PerfTarget.start();
    for (let i = 0; i < TABLES; i += 25) {
      await target.admin.query(
        tables
          .slice(i, i + 25)
          .map((n) => `CREATE TABLE "${n}" (id int PRIMARY KEY, val text); INSERT INTO "${n}" VALUES (1, 'a');`)
          .join("\n")
      );
    }
    await target.settle();
    target.proxy.takePeakOpen();
  });

  after(async () => {
    await target?.stop();
    const admin = await openAdmin();
    for (let i = 0; i < TABLES; i += 50) {
      await admin
        .query(
          tables
            .slice(i, i + 50)
            .map((n) => `DROP TABLE IF EXISTS "${n}";`)
            .join(" ")
        )
        .catch(() => {});
    }
    await admin.close().catch(() => {});
    flush();
  });

  it(`the first shape on each of ${TABLES} tables, all at once`, async (t) => {
    const { cost } = await target.measure(async () => {
      // A client that is refused with the 400 of #163 asks again, so that the measures below
      // and the cases after this one are of all the tables. The refusals have a case of their own.
      const cursors = await Promise.all(
        tables.map(async (table) => {
          for (const deadline = Date.now() + 60_000; ; await sleep(500)) {
            try {
              return await syncShape(target, { table });
            } catch (err) {
              if (!TOO_MANY_AT_ONCE.test(String((err as Error).message)) || Date.now() > deadline) throw err;
              refusedForGood.add(table);
            }
          }
        })
      );
      cursors.forEach((cursor, i) => clients.push({ params: { table: tables[i]! }, cursor }));
    });
    assert.equal(await published(), TABLES, "every table with a shape is in the publication");
    assert.deepEqual([...new Set(clients.map((c) => c.cursor.rows))], [1], "every client has its table's row");
    // Asked for together, the tables may share work. They must never cost more than alone.
    limit(t, "many_tables.first_shapes.statements_per_table", cost.statements / TABLES, FIRST_SHAPE_ALONE, "statements");
    limit(t, "many_tables.first_shapes.peak_open", target.proxy.takePeakOpen(), 12, "connections");
    limit(t, "many_tables.first_shapes.ms", cost.wallMs, 10_000, "ms", { machine: true });
  });

  it(`none of those ${TABLES} clients is answered with an error it will not retry`, knownGap(BURST_GAP), () => {
    assert.equal(refusedForGood.size, 0, `${refusedForGood.size} of ${TABLES} clients got a 400 for the first shape of their table`);
  });

  it("one transaction across every table reaches every client, without a statement", async (t) => {
    const waiting = Promise.all(clients.map(arrives));
    const { cost } = await target.measure(async () => {
      await changeAll(tables, "b");
      assert.deepEqual((await waiting).filter(Boolean).slice(0, 3), []);
    });
    limit(t, "many_tables.one_transaction.statements", cost.statements, 0, "statements");
    limit(t, "many_tables.one_transaction.ms", cost.wallMs, 5_000, "ms", { machine: true });
  });

  it("a table whose last shape is deleted while a new one is created keeps sending changes", async () => {
    const raced = tables.slice(0, RACED);
    // For half of them the new shape is another definition, for half the same one again.
    const outcomes = await Promise.all(
      raced.map(async (table, i) => {
        const params: Record<string, string> = i % 2 === 0 ? { table, where: "id > 0" } : { table };
        const [deleted, cursor] = await Promise.all([deleteShape(table, clients[i]!.cursor.handle), syncShape(target, params)]);
        assert.ok(deleted.status >= 200 && deleted.status < 300, `DELETE ${table}: ${deleted.status} ${deleted.body.slice(0, 160)}`);
        return { params, cursor };
      })
    );
    outcomes.forEach((client, i) => {
      clients[i] = client;
    });
    // Whatever the server still had to do to the publication, it has done by now.
    await sleep(1_000);
    assert.equal(await published(), TABLES, "no table with a live shape may leave the publication");
    const waiting = Promise.all(clients.slice(0, RACED).map(arrives));
    await changeAll(raced, "c");
    assert.deepEqual((await waiting).filter(Boolean), [], "shapes that synced once and then went silent");
  });

  it("a table leaves the publication with its last shape, and Postgres stops sending its changes", async (t) => {
    const gone = tables.slice(KEPT);
    const answers = await Promise.all(gone.map((table, i) => deleteShape(table, clients[KEPT + i]!.cursor.handle)));
    assert.deepEqual([...new Set(answers.map((a) => a.status))], [202]);
    assert.equal(await publishedBecomes(KEPT, 5_000), KEPT, "tables left in the publication 5 s after their last shape was deleted");

    // 1,400 updates of 400 bytes to tables nobody syncs: about 1.2 MB if they were still sent.
    const { cost } = await target.measure(async () => {
      for (let round = 0; round < 20; round++) await changeAll(gone, `${round}${"x".repeat(400)}`);
      await sleep(500);
    });
    limit(t, "many_tables.unpublished.bytes_from_pg", cost.bytesFromPg, 32_768, "bytes");
    limit(t, "many_tables.unpublished.statements", cost.statements, 0, "statements");

    const identity = await rowsOf(
      target.admin,
      `SELECT count(*)::int AS n FROM pg_class WHERE relname LIKE '${prefix}\\_%' AND relkind = 'r' AND relreplident = 'f'`
    );
    t.diagnostic(`REPLICA IDENTITY FULL is still set on ${identity[0]!.n} of ${TABLES} tables (${TABLES - KEPT} have no shape)`);
  });

  it("a table that comes back is whole: what changed meanwhile, and what changes next", async () => {
    const table = tables[KEPT]!;
    await target.admin.query(`INSERT INTO "${table}" VALUES (2, 'written while nobody synced')`);
    const client = { params: { table }, cursor: await syncShape(target, { table }) };
    assert.equal(client.cursor.rows, 2, "the new shape has the row written while the table was out of the publication");
    assert.equal(await publishedBecomes(KEPT + 1, 5_000), KEPT + 1);
    const waiting = arrives(client);
    await target.admin.query(`UPDATE "${table}" SET val = 'back' WHERE id = 2`);
    assert.equal(await waiting, "");
    clients[KEPT] = client;
  });

  // Last in the file: it restarts the server.
  it(`a restart with ${KEPT + 1} tables: quick, few statements, every client goes on where it was`, async (t) => {
    const statementsBefore = target.proxy.counts().statements;
    const { startMs } = await target.restart("SIGTERM");
    const statements = target.proxy.counts().statements - statementsBefore;
    assert.equal(await published(), KEPT + 1, "the publication is what it was");
    const live = clients.slice(0, KEPT + 1);
    const waiting = Promise.all(live.map(arrives));
    await changeAll(tables.slice(0, KEPT + 1), "after");
    assert.deepEqual((await waiting).filter(Boolean).slice(0, 3), [], "clients that had to start again or heard nothing");
    t.diagnostic(`healthy after ${Math.round(startMs)} ms, ${statements} Postgres statements`);
    limit(t, "many_tables.restart.statements_per_table", statements / (KEPT + 1), 3, "statements");
    limit(t, "many_tables.restart.ms", startMs, 5_000, "ms", { machine: true });
  });
});
