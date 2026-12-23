/**
 * TRUNCATE is not MVCC-safe: a table truncated between taking a snapshot and reading the
 * table looks empty in it, though the snapshot says the TRUNCATE is still to come. Every
 * table read has to return rows that belong to the snapshot it reports.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { PostgresQueryError, PostgresSnapshotProvider, PostgresWireClient } from "../src/pg/wire.ts";
import type { PgSnapshot } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

type Read = (p: PostgresSnapshotProvider, schema: string, table: string) => Promise<{
  rows: number;
  pgSnapshot: PgSnapshot;
}>;

const reads: Record<string, Read> = {
  queryTableSnapshot: async (p, schema, table) => {
    const s = await p.queryTableSnapshot({ schema, table, replica: "default" });
    return { rows: s.rows.length, pgSnapshot: s.pgSnapshot! };
  },
  queryTableSnapshotStream: async (p, schema, table) => {
    let rows = 0;
    const s = await p.queryTableSnapshotStream({ schema, table, replica: "default" }, (batch) => {
      rows += batch.length;
    });
    return { rows, pgSnapshot: s.pgSnapshot! };
  },
  querySubsetSnapshot: async (p, schema, table) => {
    const s = await p.querySubsetSnapshot({ schema, table, replica: "default" }, {});
    return { rows: s.rows.length, pgSnapshot: s.pgSnapshot! };
  },
  queryRows: async (p, schema, table) => {
    const s = await p.queryRows(schema, table);
    return { rows: s.rows.length, pgSnapshot: s.pgSnapshot! };
  },
};

describe("table snapshots and concurrent TRUNCATE", { skip: !pgAvailable }, () => {
  const tag = `ets_trunc_${process.pid}_${Date.now().toString(36)}`;
  // Needs quoting, so an identifier that is not quoted safely fails here.
  const plain = `We"ird; T`;
  const q = (name: string) => `"${name.replace(/"/g, '""')}"`;
  let admin: PostgresWireClient;
  let other: PostgresWireClient;
  const providers: PostgresSnapshotProvider[] = [];

  /** Runs `duringRead` once, right after the snapshot is taken and before the table is read. */
  function provider(role: string | null, duringRead?: () => Promise<unknown>) {
    const url = new URL(LIVE_PG_URL);
    if (role) {
      url.username = role;
      url.password = "password";
    }
    const p = new PostgresSnapshotProvider(url.toString());
    providers.push(p);
    const internals = p as unknown as { captureSnapshotContext(c: PostgresWireClient): Promise<unknown> };
    const capture = internals.captureSnapshotContext.bind(p);
    internals.captureSnapshotContext = async (client) => {
      const context = await capture(client);
      const run = duringRead;
      duringRead = undefined;
      // With the table locked the statement can only finish after the read.
      if (run) await Promise.race([run(), sleep(250)]);
      return context;
    };
    return p;
  }

  async function fill(table: string) {
    await admin.query(`TRUNCATE ${q(tag)}.${q(table)}`);
    await admin.query(`INSERT INTO ${q(tag)}.${q(table)} VALUES (1, 1), (2, 1)`);
  }

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    other = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await other.connect();
    await admin.query(`
      CREATE SCHEMA ${q(tag)};
      CREATE TABLE ${q(tag)}.${q(plain)} (id int PRIMARY KEY, k int);
      CREATE TABLE ${q(tag)}.parts (id int, k int) PARTITION BY LIST (k);
      CREATE TABLE ${q(tag)}.parts_1 PARTITION OF ${q(tag)}.parts FOR VALUES IN (1);
      CREATE ROLE ${tag}_t LOGIN PASSWORD 'password';
      CREATE ROLE ${tag}_c LOGIN PASSWORD 'password';
      GRANT USAGE ON SCHEMA ${q(tag)} TO ${tag}_t, ${tag}_c;
      GRANT SELECT ON ALL TABLES IN SCHEMA ${q(tag)} TO ${tag}_t;
      GRANT SELECT (id, k) ON ${q(tag)}.${q(plain)}, ${q(tag)}.parts TO ${tag}_c;
      ALTER ROLE ${tag}_t SET default_transaction_read_only = on`);
  });

  after(async () => {
    for (const p of providers) await p.close();
    await admin.query(`DROP SCHEMA IF EXISTS ${q(tag)} CASCADE`);
    await admin.query(`DROP ROLE IF EXISTS ${tag}_t`);
    await admin.query(`DROP ROLE IF EXISTS ${tag}_c`);
    await admin.close();
    await other.close();
  });

  for (const [who, suffix] of [
    ["a role that may read the table", "_t"],
    // LOCK TABLE is refused to this one.
    ["a role that may read only its columns", "_c"],
  ]) {
    for (const [name, read] of Object.entries(reads)) {
      for (const table of [plain, "parts"]) {
        it(`${name} of ${table === plain ? "a table" : "a partitioned table"}, ${who}`, async () => {
          await fill(table);
          let truncated: Promise<bigint> | undefined;
          const p = provider(tag + suffix, () => {
            truncated = (async () => {
              await other.query("BEGIN");
              const res = await other.query("SELECT pg_current_xact_id()::text AS xid");
              await other.query(`TRUNCATE ${q(tag)}.${q(table)}`);
              await other.query("COMMIT");
              return BigInt(res[0]!.rows[0]!.xid!);
            })();
            return truncated;
          });
          const { rows, pgSnapshot } = await read(p, tag, table);
          const xid = await truncated!;
          const seen = xid < pgSnapshot.xmax && !pgSnapshot.xipList.includes(xid);
          assert.equal(rows, seen ? 0 : 2, `TRUNCATE ${seen ? "is" : "is not"} in the snapshot`);
        });
      }
    }
  }

  it("gives up on a locked table with a retryable error and a clean connection", async () => {
    await fill(plain);
    // Held only briefly: it has a transaction id, and creating a replication slot (which other
    // test files do) waits for every such transaction in the cluster.
    const p = provider(null);
    (p as unknown as { snapshotLockTimeoutMs: number }).snapshotLockTimeoutMs = 200;
    await other.query(`BEGIN; LOCK TABLE ${q(tag)}.${q(plain)} IN ACCESS EXCLUSIVE MODE`);
    const outcome = p.queryTableSnapshot({ schema: tag, table: plain, replica: "default" }).then(
      () => "read the table",
      (err) => (err instanceof PostgresQueryError ? err.code : String(err))
    );
    const first = await Promise.race([outcome, sleep(2_000).then(() => "still waiting")]);
    await other.query("ROLLBACK");
    await outcome;
    assert.equal(first, "55P03");
    // The pool hands out the same connection again.
    assert.equal((await reads.queryRows!(p, tag, plain)).rows, 2);
  });
});
