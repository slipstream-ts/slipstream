/**
 * What `ensureSlotCanResume` plans when the slot moved on while this instance held no
 * stored shapes (for example another instance of the same deployment used it).
 *
 * Nothing stored is lost, but a first snapshot can be in flight with no stored handle
 * yet: it was taken before WAL this instance now skips, so the reset must still run
 * (once the slot is held) to make it be retaken. It must not log a reset that dropped
 * nothing, because the handover is normal (#147 tests read that line as a failure).
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { ensureSlotCanResume } from "../src/http/server.ts";
import type { LiveQueryManager } from "../src/live/live-query-manager.ts";
import { formatLsn, parseLsn } from "../src/offset.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import type { ShapeLogStore } from "../src/storage/interface.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();

describe("resume plan when the slot moved on and nothing is stored", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36);
  const slotName = `ets_resume_plan_${tag}`;
  const table = `resume_plan_${tag}`;
  let admin: PostgresWireClient;
  let repl: PostgresWireClient;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    repl = PostgresWireClient.fromUrl(LIVE_PG_URL, true);
    await repl.connect();
  });

  after(async () => {
    await repl.close().catch(() => {});
    await admin
      .query(`SELECT pg_drop_replication_slot('${slotName}')`)
      .catch(() => {});
    await admin.query(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
    await admin.close().catch(() => {});
  });

  it("still resets (to retake snapshots in flight) but logs nothing", async () => {
    const created = await admin.query(
      `SELECT lsn::text AS lsn FROM pg_create_logical_replication_slot('${slotName}', 'pgoutput')`
    );
    const storedStart = parseLsn(created[0]!.rows[0]!.lsn!);
    // Another instance streams from the slot and confirms past this instance's position.
    await admin.query(`CREATE TABLE ${table} (id int PRIMARY KEY);
      INSERT INTO ${table} SELECT generate_series(1, 20)`);
    const advanced = await admin.query(
      `SELECT end_lsn::text AS lsn FROM pg_replication_slot_advance('${slotName}', pg_current_wal_lsn())`
    );
    const confirmed = parseLsn(advanced[0]!.rows[0]!.lsn!);
    assert.ok(confirmed > storedStart, "the slot should have moved past the stored position");

    let storedLsn = storedStart;
    const store = {
      getLastAppliedLsn: () => storedLsn,
      setLastAppliedLsn: (lsn: bigint) => {
        if (lsn > storedLsn) storedLsn = lsn;
      },
      rewindLastAppliedLsn: (lsn: bigint) => {
        storedLsn = lsn;
      },
      listHandles: () => [],
      getDatabaseIdentity: () => null,
      setDatabaseIdentity: () => {},
      getLastAppliedCommit: () => null,
    } as unknown as ShapeLogStore;
    const resets: Array<bigint | undefined> = [];
    const liveQueryManager = {
      resetAllQueries: (lsn?: bigint) => {
        resets.push(lsn);
        return 0;
      },
    } as unknown as LiveQueryManager;

    const logLines: string[] = [];
    const origError = console.error;
    console.error = (...args: unknown[]) => {
      logLines.push(args.map(String).join(" "));
    };
    try {
      const plan = await ensureSlotCanResume(
        repl,
        { slotName, createSlotIfMissing: true, store, liveQueryManager },
        null
      );
      assert.equal(formatLsn(plan.startLsn), formatLsn(confirmed));
      // Nothing may change before the slot is held.
      assert.deepEqual(resets, []);
      assert.equal(storedLsn, storedStart);
      assert.ok(plan.reset, "a reset must run once the slot is held");

      plan.reset();
      assert.deepEqual(resets, [confirmed]);
      assert.equal(storedLsn, confirmed);
    } finally {
      console.error = origError;
    }
    assert.deepEqual(
      logLines.filter((l) => l.includes("cannot resume stored shapes")),
      [],
      "a reset that dropped nothing must not be logged"
    );
  });
});
