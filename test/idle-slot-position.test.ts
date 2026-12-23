/**
 * Issue #100: while the synced tables are idle, the replication slot must still move.
 *
 * Postgres (15+) sends nothing but keepalives for WAL that changes no published table.
 * The server used to report only commit positions as flushed, so Postgres kept all of
 * that WAL until the disk was full or `max_slot_wal_keep_size` invalidated the slot.
 *
 * The first part drives `startLogicalReplication` against the mock walsender to pin
 * the rules: a keepalive's position is saved and then confirmed, but only with no
 * transaction open, never before the save, and never when the save fails. The second
 * part runs the real server against a real Postgres: other tables write WAL, the slot
 * must keep up, and a restart must resume the same shapes (the slot's confirmed
 * position must never be ahead of the stored one, or the restart takes the slot for a
 * recreated one and every client gets a 409).
 */
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { formatLsn, parseLsn } from "../src/offset.ts";
import {
  startServer,
  type RunningSlipstreamServer,
} from "../src/http/server.ts";
import type { PgOutputMessage } from "../src/pg/pgoutput.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import type { CommittedTransaction, RelationInfo } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";
import { MockPostgresTcpServer } from "./mock-pg-server.ts";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function waitFor(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 3000,
  what = "condition"
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await sleep(10);
  }
  throw new Error(`Timed out waiting for ${what}`);
}

const itemsRel: RelationInfo = {
  oid: 26000,
  schema: "public",
  table: "items",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
  ],
};

const relationMsg: PgOutputMessage = {
  tag: "relation",
  relationOid: itemsRel.oid,
  namespace: "public",
  relationName: "items",
  replicaIdentity: "d",
  columns: [{ flags: 1, name: "id", typeOid: 23, typeMod: -1 }],
};

const insertMsg = (id: number): PgOutputMessage => ({
  tag: "insert",
  relationOid: itemsRel.oid,
  newTuple: [{ kind: "text", value: String(id) }],
});

interface Harness {
  pg: MockPostgresTcpServer;
  events: string[];
  saved: bigint[];
  maxFlushAcked: () => bigint;
  stop: () => Promise<void>;
}

async function startStream(opts: {
  startLsn?: bigint;
  idle?: boolean;
  intervalMs?: number;
  statusIntervalMs?: number;
  failSave?: () => boolean;
  applyDelayMs?: number;
}): Promise<Harness> {
  const pg = new MockPostgresTcpServer({ initialLsn: opts.startLsn ?? 0x1000n });
  const events: string[] = [];
  const saved: bigint[] = [];
  const controller = new AbortController();
  const client = PostgresWireClient.fromUrl(pg.connectionUrl, true, () =>
    pg.connectInMemoryStream()
  );
  await client.connect();
  const done = client
    .startLogicalReplication({
      slotName: "idle_slot",
      publicationName: "idle_pub",
      startLsn: opts.startLsn ?? 0x1000n,
      createSlotIfMissing: true,
      signal: controller.signal,
      statusIntervalMs: opts.statusIntervalMs ?? 60_000,
      idlePositionIntervalMs: opts.intervalMs ?? 0,
      onTransaction: async (tx: CommittedTransaction) => {
        events.push(`apply-start ${formatLsn(tx.lsn)}`);
        if (opts.applyDelayMs) await sleep(opts.applyDelayMs);
        events.push(`apply-end ${formatLsn(tx.lsn)}`);
      },
      ...(opts.idle === false
        ? {}
        : {
            onIdlePosition: (lsn: bigint) => {
              if (opts.failSave?.()) {
                events.push(`save-failed ${formatLsn(lsn)}`);
                throw new Error("disk full");
              }
              saved.push(lsn);
              events.push(`save ${formatLsn(lsn)}`);
            },
          }),
    })
    .catch(() => {});
  await waitFor(() => pg.activeReplicationClientCount === 1, 3000, "stream");
  // Record every flush position as it is acknowledged, in the same event list.
  let seenAcks = 0;
  const ackWatcher = setInterval(() => {
    while (seenAcks < pg.statusAcks.length) {
      const ack = pg.statusAcks[seenAcks++]!;
      events.push(`ack ${formatLsn(ack.flushLsn)}`);
    }
  }, 1);
  return {
    pg,
    events,
    saved,
    maxFlushAcked: () =>
      pg.statusAcks.reduce((m, a) => (a.flushLsn > m ? a.flushLsn : m), 0n),
    stop: async () => {
      clearInterval(ackWatcher);
      controller.abort();
      await Promise.race([done, sleep(1000)]);
      await client.close().catch(() => {});
      await pg.stop();
    },
  };
}

describe("idle position: keepalives move the slot only when it is safe", () => {
  it("saves a keepalive's position, then reports it as flushed", async () => {
    const h = await startStream({});
    try {
      h.pg.sendKeepalive(false, 0x5000n);
      await waitFor(() => h.maxFlushAcked() === 0x5000n, 3000, "flush ack");
      assert.deepEqual(h.saved, [0x5000n]);
      const saveAt = h.events.indexOf("save 0/5000");
      const ackAt = h.events.findIndex((e) => e === "ack 0/5000");
      assert.ok(saveAt >= 0 && saveAt < ackAt, h.events.join(", "));
    } finally {
      await h.stop();
    }
  });

  it("never confirms past a transaction that has begun but not committed", async () => {
    const h = await startStream({});
    try {
      h.pg.sendPgOutputMessages(0x6000n, [
        { tag: "begin", finalLsn: 0x6000n, commitTimestampUs: 0n, xid: 900 },
        relationMsg,
        insertMsg(1),
      ]);
      // Keepalives while the transaction is open, one of them asking for a reply.
      h.pg.sendKeepalive(false, 0x5800n);
      h.pg.sendKeepalive(true, 0x5900n);
      await waitFor(() => h.pg.statusAcks.length >= 1, 3000, "reply");
      await sleep(50);
      assert.deepEqual(h.saved, []);
      assert.ok(h.maxFlushAcked() <= 0x1000n, `flushed ${formatLsn(h.maxFlushAcked())}`);

      h.pg.sendPgOutputMessages(0x6000n, [
        { tag: "commit", flags: 0, commitLsn: 0x6000n, endLsn: 0x6000n, commitTimestampUs: 0n },
      ]);
      await waitFor(() => h.maxFlushAcked() === 0x6000n, 3000, "commit ack");
      // Now idle again: the next keepalive moves it on.
      h.pg.sendKeepalive(false, 0x7000n);
      await waitFor(() => h.maxFlushAcked() === 0x7000n, 3000, "idle ack");
      assert.deepEqual(h.saved, [0x7000n]);
    } finally {
      await h.stop();
    }
  });

  it("handles a keepalive only after the commit before it is applied", async () => {
    const h = await startStream({ applyDelayMs: 150 });
    try {
      h.pg.broadcastPgOutputTransaction(901, 0x6000n, [relationMsg, insertMsg(2)]);
      h.pg.sendKeepalive(false, 0x6800n);
      await waitFor(() => h.maxFlushAcked() === 0x6800n, 3000, "idle ack");
      const applied = h.events.indexOf("apply-end 0/6000");
      const saved = h.events.indexOf("save 0/6800");
      assert.ok(applied >= 0 && applied < saved, h.events.join(", "));
      for (const e of h.events.slice(0, applied)) {
        assert.ok(!e.startsWith("ack 0/6") && !e.startsWith("save"), h.events.join(", "));
      }
    } finally {
      await h.stop();
    }
  });

  it("keeps the old position when the save fails, and carries on", async () => {
    let fail = true;
    const h = await startStream({ failSave: () => fail });
    try {
      h.pg.sendKeepalive(true, 0x5000n);
      await waitFor(() => h.events.includes("save-failed 0/5000"), 3000, "failed save");
      await waitFor(() => h.pg.statusAcks.length >= 1, 3000, "reply");
      assert.ok(h.maxFlushAcked() <= 0x1000n);
      fail = false;
      h.pg.sendKeepalive(false, 0x5100n);
      await waitFor(() => h.maxFlushAcked() === 0x5100n, 3000, "ack after recovery");
    } finally {
      await h.stop();
    }
  });

  it("saves at most once per interval, unless Postgres asks for a reply", async () => {
    const h = await startStream({ intervalMs: 60_000 });
    try {
      h.pg.sendKeepalive(false, 0x5000n);
      await waitFor(() => h.maxFlushAcked() === 0x5000n, 3000, "first ack");
      for (let i = 1; i <= 20; i++) h.pg.sendKeepalive(false, 0x5000n + BigInt(i));
      await sleep(100);
      assert.deepEqual(h.saved, [0x5000n]);
      h.pg.sendKeepalive(true, 0x6000n);
      await waitFor(() => h.maxFlushAcked() === 0x6000n, 3000, "forced ack");
      assert.deepEqual(h.saved, [0x5000n, 0x6000n]);
    } finally {
      await h.stop();
    }
  });

  it("asks Postgres for a keepalive on each status update", async () => {
    const h = await startStream({ statusIntervalMs: 50 });
    try {
      await waitFor(
        () => h.pg.statusAcks.filter((a) => a.replyRequested).length >= 2,
        3000,
        "status updates asking for a reply"
      );
    } finally {
      await h.stop();
    }
  });

  it("without onIdlePosition, only commits are confirmed (as before)", async () => {
    const h = await startStream({ idle: false });
    try {
      h.pg.sendKeepalive(true, 0x5000n);
      await waitFor(() => h.pg.statusAcks.length >= 1, 3000, "reply");
      assert.equal(h.maxFlushAcked(), 0x1000n);
      assert.equal(h.pg.statusAcks.at(-1)!.writeLsn, 0x5000n);
    } finally {
      await h.stop();
    }
  });
});

describe("confirming commits", () => {
  const lsnOf = (i: number) => 0x10000n + BigInt(i) * 0x100n;
  const burst = (h: Harness, from: number, to: number) => {
    for (let i = from; i <= to; i++) {
      h.pg.broadcastPgOutputTransaction(1000 + i, lsnOf(i), [relationMsg, insertMsg(i)]);
    }
  };
  /** No position may be confirmed before the transaction that ends there is applied. */
  const assertNeverAhead = (h: Harness) => {
    let applied = 0x1000n;
    for (const e of h.events) {
      const lsn = parseLsn(e.split(" ")[1]!);
      if (e.startsWith("apply-end")) applied = lsn;
      if (e.startsWith("ack")) assert.ok(lsn <= applied, `${e} while at ${formatLsn(applied)}`);
    }
  };

  it("covers a burst with few status updates, and confirms its end at once", async () => {
    const h = await startStream({ idle: false });
    try {
      burst(h, 1, 2000);
      await waitFor(() => h.maxFlushAcked() === lsnOf(2000), 5000, "last commit");
      assert.ok(h.pg.statusAcks.length < 200, `${h.pg.statusAcks.length} status updates`);
      await sleep(10);
      assertNeverAhead(h);
      burst(h, 2001, 2001);
      const at = performance.now();
      await waitFor(() => h.maxFlushAcked() === lsnOf(2001), 3000, "a single commit");
      assert.ok(performance.now() - at < 90, "a commit on its own must not wait");
    } finally {
      await h.stop();
    }
  });

  it("keeps confirming during a long burst, and answers keepalives in it", async () => {
    const h = await startStream({ idle: false, applyDelayMs: 10 });
    try {
      burst(h, 1, 30);
      h.pg.sendKeepalive(true, lsnOf(30));
      burst(h, 31, 60);
      await waitFor(() => h.maxFlushAcked() === lsnOf(60), 5000, "last commit");
      const acked = h.pg.statusAcks.map((a) => a.flushLsn);
      // The first commit is always confirmed at once, so it does not count.
      assert.ok(acked.some((lsn) => lsn > lsnOf(1) && lsn < lsnOf(30)), "nothing before the end");
      assert.ok(acked.includes(lsnOf(30)), "the keepalive was not answered in turn");
      await sleep(10);
      assertNeverAhead(h);
    } finally {
      await h.stop();
    }
  });

  it("confirms a commit while the next transaction is still arriving", async () => {
    const h = await startStream({ idle: false });
    try {
      burst(h, 1, 3);
      h.pg.sendPgOutputMessages(lsnOf(4), [
        { tag: "begin", finalLsn: lsnOf(4), commitTimestampUs: 0n, xid: 2000 },
        insertMsg(4),
      ]);
      await waitFor(() => h.maxFlushAcked() === lsnOf(3), 1000, "the finished commits");
    } finally {
      await h.stop();
    }
  });

  it("confirms what was applied when it is stopped in a burst", async () => {
    const h = await startStream({ idle: false, applyDelayMs: 5 });
    burst(h, 1, 200);
    await waitFor(() => h.events.includes(`apply-end ${formatLsn(lsnOf(3))}`), 3000, "a start");
    // Stopping confirms at least everything applied by then. What Postgres had already
    // sent is applied too, but can no longer be confirmed: the next start gets it again.
    const applied = h.events.filter((e) => e.startsWith("apply-end")).at(-1)!.split(" ")[1]!;
    await h.stop();
    assert.ok(h.maxFlushAcked() >= parseLsn(applied), formatLsn(h.maxFlushAcked()));
    assertNeverAhead(h);
  });
});

const pgAvailable = await probeLivePostgres();

describe("idle position on a real Postgres", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36);
  const synced = `idle_synced_${tag}`;
  const other = `idle_other_${tag}`;
  const slotName = `ets_idle_${tag}`;
  const pubName = `ets_idle_${tag}`;
  let admin: PostgresWireClient;
  let dir: string;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    dir = mkdtempSync(path.join(tmpdir(), "idle-slot-"));
    await admin.query(`CREATE TABLE ${synced} (id INT PRIMARY KEY, v TEXT)`);
    await admin.query(`CREATE TABLE ${other} (id SERIAL PRIMARY KEY, pad TEXT)`);
    await admin.query(`INSERT INTO ${synced} VALUES (1, 'a')`);
  });

  after(async () => {
    await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
    await admin.query(`DROP PUBLICATION IF EXISTS ${pubName}`).catch(() => {});
    await admin.query(`DROP TABLE IF EXISTS ${synced}, ${other}`).catch(() => {});
    await admin.close().catch(() => {});
    rmSync(dir, { recursive: true, force: true });
  });

  async function slotLagBytes(): Promise<bigint> {
    const rows = (
      await admin.query(
        `SELECT pg_current_wal_lsn()::text AS cur, confirmed_flush_lsn::text AS conf
         FROM pg_replication_slots WHERE slot_name = '${slotName}'`
      )
    )[0]!.rows as Array<{ cur: string; conf: string | null }>;
    const row = rows[0]!;
    return parseLsn(row.cur) - parseLsn(row.conf ?? "0/0");
  }

  async function currentWal(): Promise<bigint> {
    const rows = (await admin.query(`SELECT pg_current_wal_lsn()::text AS cur`))[0]!
      .rows as Array<{ cur: string }>;
    return parseLsn(rows[0]!.cur);
  }

  async function confirmedFlush(): Promise<bigint> {
    const rows = (
      await admin.query(
        `SELECT confirmed_flush_lsn::text AS conf FROM pg_replication_slots WHERE slot_name = '${slotName}'`
      )
    )[0]!.rows as Array<{ conf: string }>;
    return parseLsn(rows[0]!.conf);
  }

  it(
    "releases WAL written by other tables while the synced table is idle, and resumes the same shape after a restart",
    { timeout: 120_000 },
    async () => {
      const sqlitePath = path.join(dir, "store.sqlite");
      const start = () =>
        startServer({
          port: 0,
          hostname: "127.0.0.1",
          databaseUrl: LIVE_PG_URL,
          sqlitePath,
          slotName,
          publicationName: pubName,
          livePollTimeoutMs: 500,
        });
      let server: RunningSlipstreamServer = await start();
      try {
        const shapeUrl = (params: string) =>
          `${server.url.replace(/\/$/, "")}/v1/shape?table=${synced}&${params}`;
        const first = await fetch(shapeUrl("offset=-1"));
        assert.equal(first.status, 200);
        await first.arrayBuffer();
        const handle = first.headers.get("electric-handle")!;
        let offset = first.headers.get("electric-offset")!;
        while (true) {
          const res = await fetch(shapeUrl(`offset=${offset}&handle=${handle}`));
          assert.equal(res.status, 200);
          await res.arrayBuffer();
          offset = res.headers.get("electric-offset")!;
          if (res.headers.get("electric-up-to-date") !== null) break;
        }

        // About 40 MB of WAL on a table nobody syncs. Measured from Postgres' own
        // position, not the slot's lag: the server may confirm part of it while the
        // writes are still going on.
        const walBefore = await currentWal();
        for (let i = 0; i < 20; i++) {
          await admin.query(
            `INSERT INTO ${other} (pad) SELECT repeat('x', 900) FROM generate_series(1, 10000)`
          );
        }
        const written = (await currentWal()) - walBefore;
        assert.ok(written > 20n * 1024n * 1024n, `only ${written} bytes of WAL written`);

        // The status update asks for a keepalive every 10 s, so this settles within one.
        await waitFor(
          async () => (await slotLagBytes()) < 1024n * 1024n,
          30_000,
          "the slot to confirm the other table's WAL"
        );

        // The stored position must be at least the confirmed one before a restart.
        const confirmed = await confirmedFlush();
        await server.stop();
        await sleep(200);
        server = await start();

        const resumed = await fetch(shapeUrl(`offset=${offset}&handle=${handle}`));
        assert.equal(resumed.status, 200, `resumed shape: ${await resumed.clone().text()}`);
        await resumed.arrayBuffer();
        assert.ok((await confirmedFlush()) >= confirmed);

        // Changes to the synced table still arrive on the old handle.
        await admin.query(`INSERT INTO ${synced} VALUES (2, 'b')`);
        let gotRow = false;
        const deadline = Date.now() + 10_000;
        while (!gotRow && Date.now() < deadline) {
          const res = await fetch(shapeUrl(`offset=${offset}&handle=${handle}&live=true`));
          assert.equal(res.status, 200, await res.clone().text());
          const body = (await res.json()) as Array<{ value?: { id: number | string } }>;
          offset = res.headers.get("electric-offset") ?? offset;
          gotRow = body.some((m) => m.value && String(m.value.id) === "2");
        }
        assert.ok(gotRow, "row inserted after the restart reached the shape");
      } finally {
        await server.stop().catch(() => {});
      }
    }
  );
});
