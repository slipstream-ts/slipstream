/**
 * What the server's replication slot makes Postgres keep.
 *
 * A replication slot tells Postgres "do not remove write-ahead log (WAL) past this point,
 * I still need it". Postgres moves that point only when the client confirms a position,
 * and the WAL in question is the whole database's: every table, synced or not. So a sync
 * server attached to a few quiet tables of a busy database has to keep confirming, or
 * the database's disk fills with WAL nobody will read. With `max_slot_wal_keep_size` set
 * (managed providers set it) Postgres drops the slot instead, and every client of every
 * shape starts over.
 *
 * The cost measured here is Postgres's, not the server's: bytes of WAL between the
 * slot's confirmed position and the current end of the log.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { openAdmin, rowsOf, sleep } from "../security/harness.ts";
import { calibrate, flush, knownGap, limit } from "./baseline.ts";
import { followShape, PerfTarget, syncShape, tableName, type LogCursor } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const NEVER_CONFIRMED = "the slot is confirmed only up to the last transaction that touched a synced table; WAL written by the rest of the database is never confirmed, so Postgres keeps all of it (#100)";

/** One WAL segment. Postgres removes WAL a segment at a time, so less than this is "current". */
const SEGMENT = 16 * 1024 * 1024;

describe("the replication slot: what Postgres has to keep", { skip: !pgAvailable }, () => {
  let target: PerfTarget;
  const synced = tableName("walsynced");
  const other = tableName("walother");
  const shape = { table: synced };
  let cursor: LogCursor;
  let nextId = 100;
  let nextOther = 0;

  /** Bytes of WAL between the slot's confirmed position and the end of the log. */
  async function unconfirmedBytes(): Promise<number> {
    const rows = await rowsOf(
      target.admin,
      `SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) AS behind
         FROM pg_replication_slots WHERE slot_name = '${target.server.slotName}'`
    );
    assert.equal(rows.length, 1, "the server's replication slot is gone");
    return Number(rows[0]!.behind);
  }

  /** Polls until the unconfirmed WAL is at most `max` bytes or `withinMs` has passed. Returns the last reading. */
  async function confirmedWithin(max: number, withinMs: number): Promise<number> {
    const deadline = Date.now() + withinMs;
    let behind = await unconfirmedBytes();
    while (behind > max && Date.now() < deadline) {
      await sleep(250);
      behind = await unconfirmedBytes();
    }
    return behind;
  }

  async function currentLsn(): Promise<string> {
    return (await rowsOf(target.admin, `SELECT pg_current_wal_lsn() AS lsn`))[0]!.lsn!;
  }

  /** True once the slot is confirmed beyond `lsn`. Unlike a byte count, background WAL cannot disturb it. */
  async function confirmedPast(lsn: string, withinMs: number): Promise<boolean> {
    for (const deadline = Date.now() + withinMs; ; ) {
      const rows = await rowsOf(
        target.admin,
        `SELECT confirmed_flush_lsn > '${lsn}'::pg_lsn AS past FROM pg_replication_slots WHERE slot_name = '${target.server.slotName}'`
      );
      if (rows[0]?.past === "t") return true;
      if (Date.now() >= deadline) return false;
      await sleep(100);
    }
  }

  /** About 45 MB of WAL in a table that is in no publication: 60,000 rows written, then removed. */
  async function writeElsewhere(): Promise<void> {
    const from = nextOther;
    nextOther += 60_000;
    await target.admin.query(`INSERT INTO "${other}" SELECT g, repeat('x', 500) FROM generate_series(${from + 1}, ${from + 60_000}) g`);
    await target.admin.query(`DELETE FROM "${other}"`);
  }

  async function changeSyncedRow(): Promise<void> {
    await target.admin.query(`INSERT INTO "${synced}" VALUES (${++nextId}, 'row ${nextId}')`);
    await followShape(target, shape, cursor, 1);
  }

  before(async () => {
    calibrate();
    target = await PerfTarget.start();
    await target.admin.query(
      `CREATE TABLE "${synced}" (id bigint PRIMARY KEY, val text);
       INSERT INTO "${synced}" SELECT g, 'seed' || g FROM generate_series(1, 50) g;
       CREATE TABLE "${other}" (id bigint PRIMARY KEY, val text)`
    );
    cursor = await syncShape(target, shape);
  });

  after(async () => {
    await target?.stop();
    const admin = await openAdmin();
    await admin.query(`DROP TABLE IF EXISTS "${synced}"; DROP TABLE IF EXISTS "${other}"`).catch(() => {});
    await admin.close().catch(() => {});
    flush();
  });

  it("a change to a synced table is confirmed as soon as it is stored", async (t) => {
    const before = await currentLsn();
    await changeSyncedRow();
    assert.ok(await confirmedPast(before, 5_000), "the slot was not confirmed past a change that the client already has");
    limit(t, "wal.synced_change.unconfirmed_bytes", await unconfirmedBytes(), SEGMENT, "bytes");
  });

  it("WAL written by tables nobody syncs is confirmed too, so Postgres can remove it", knownGap(NEVER_CONFIRMED), async (t) => {
    await writeElsewhere();
    const written = await unconfirmedBytes();
    assert.ok(written > 2 * SEGMENT, `the workload wrote only ${written} bytes of WAL`);
    // The server reports its position to Postgres every 10 seconds, so one report is due.
    const behind = await confirmedWithin(SEGMENT, 15_000);
    limit(t, "wal.idle_synced_tables.unconfirmed_bytes", behind, SEGMENT, "bytes");
  });

  it("a backlog written while the server was down is worked through quickly", async (t) => {
    // A deploy or a crash during a batch job: 90 MB of WAL for other tables and one change
    // to the synced table wait for the new process. Postgres sends none of the 90 MB (the
    // tables are not published), but has to read through it before it reaches the change.
    const started = { at: 0, lsn: "" };
    await target.restart("SIGTERM", async () => {
      await writeElsewhere();
      await writeElsewhere();
      started.lsn = await currentLsn();
      await target.admin.query(`INSERT INTO "${synced}" VALUES (${++nextId}, 'written while down')`);
      started.at = performance.now();
    });
    await followShape(target, shape, cursor, 1);
    limit(t, "wal.backlog_while_down.ms_to_first_change", performance.now() - started.at, 5_000, "ms", { machine: true });
    // The change was the last thing in the log, so confirming it confirms the backlog.
    assert.ok(await confirmedPast(started.lsn, 5_000), "the slot was not confirmed past the backlog and the change after it");
    limit(t, "wal.backlog_while_down.unconfirmed_bytes", await unconfirmedBytes(), SEGMENT, "bytes");
  });

  it("a restart does not leave earlier WAL unconfirmed", knownGap(NEVER_CONFIRMED), async (t) => {
    // The same quiet synced table and busy database, with a deploy in between: the new
    // process starts from its stored position and has nothing newer to confirm.
    await writeElsewhere();
    await target.restart("SIGTERM");
    const behind = await confirmedWithin(SEGMENT, 15_000);
    limit(t, "wal.idle_synced_tables.after_restart.unconfirmed_bytes", behind, SEGMENT, "bytes");
    // Whatever was confirmed, the shape still works.
    await changeSyncedRow();
  });
});
