/**
 * Fault tests: the replication slot can't resume the stored shapes.
 *
 * Each test builds a shape on a real Postgres, stops the server, breaks the slot
 * while it is down, writes a row the old shape would never see, and restarts on the
 * same SQLite file. The old handle must get `409 must-refetch` and a fresh request
 * must see every row.
 *
 * The invalidated-slot test changes `max_slot_wal_keep_size` with ALTER SYSTEM, so it
 * only runs with ELECTRIC_TEST_ALTER_SYSTEM=1 (it restores the setting afterwards).
 */
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import {
  startElectricServer,
  type RunningElectricServer,
} from "../src/http/server.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";

const PG_URL =
  process.env.DATABASE_URL ??
  "postgresql://postgres:password@127.0.0.1:5432/electric";

const pgAvailable = await new Promise<boolean>((resolve) => {
  const sock = net.createConnection({ host: "127.0.0.1", port: 5432 });
  const done = (ok: boolean) => {
    sock.destroy();
    resolve(ok);
  };
  sock.setTimeout(600, () => done(false));
  sock.once("connect", () => done(true));
  sock.once("error", () => done(false));
});

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe("replication slot that can't resume stored shapes", { skip: !pgAvailable }, () => {
  const runTag = Date.now().toString(36);
  let admin: PostgresWireClient;
  let dir: string;

  before(async () => {
    admin = PostgresWireClient.fromUrl(PG_URL, false);
    await admin.connect();
    dir = mkdtempSync(path.join(tmpdir(), "slotloss-"));
  });

  after(async () => {
    await admin.close().catch(() => {});
    rmSync(dir, { recursive: true, force: true });
  });

  async function scenario(
    name: string,
    breakSlot: (slotName: string) => Promise<void>,
    { applyWal = true }: { applyWal?: boolean } = {}
  ): Promise<void> {
    const slotName = `ets_slotloss_${name}_${runTag}`;
    const pubName = `ets_slotloss_${name}_${runTag}`;
    const sqlitePath = path.join(dir, `${name}.sqlite`);
    const table = `slotloss_${name}_${runTag}`;
    await admin.query(
      `CREATE TABLE ${table} (id INT PRIMARY KEY, label TEXT NOT NULL)`
    );
    const where = `label = '${name}'`;
    const start = () =>
      startElectricServer({
        port: 0,
        hostname: "127.0.0.1",
        databaseUrl: PG_URL,
        sqlitePath,
        slotName,
        publicationName: pubName,
        livePollTimeoutMs: 500,
      });

    let server: RunningElectricServer | null = await start();
    try {
      const base = () => server!.url.replace(/\/$/, "");
      const shapeUrl = (params: string) =>
        `${base()}/v1/shape?table=${table}&where=${encodeURIComponent(where)}&${params}`;

      async function readAll(): Promise<{
        handle: string;
        offset: string;
        ids: string[];
      }> {
        let offset = "-1";
        let handle = "";
        const ids = new Set<string>();
        for (;;) {
          const res = await fetch(
            shapeUrl(`offset=${offset}${handle ? `&handle=${handle}` : ""}`)
          );
          assert.equal(res.status, 200, await res.clone().text());
          for (const m of (await res.json()) as Array<{
            value?: { id: string };
            headers: { operation?: string };
          }>) {
            if (m.headers.operation === "delete") ids.delete(m.value!.id);
            else if (m.value) ids.add(String(m.value.id));
          }
          handle = res.headers.get("electric-handle")!;
          offset = res.headers.get("electric-offset")!;
          if (res.headers.get("electric-up-to-date") !== null) {
            return { handle, offset, ids: [...ids].sort() };
          }
        }
      }

      await admin.query(`INSERT INTO ${table} VALUES (1, '${name}')`);
      const first = await readAll();
      assert.deepEqual(first.ids, ["1"]);

      // Apply one WAL transaction so the store has a non-zero applied LSN.
      let { handle, offset } = first;
      if (applyWal) await admin.query(`INSERT INTO ${table} VALUES (2, '${name}')`);
      const deadline = Date.now() + 10_000;
      let sawRow2 = !applyWal;
      while (!sawRow2 && Date.now() < deadline) {
        const res = await fetch(
          shapeUrl(`handle=${handle}&offset=${offset}&live=true`)
        );
        const body = (await res.json()) as Array<{ value?: { id: string } }>;
        sawRow2 = body.some((m) => String(m.value?.id) === "2");
        offset = res.headers.get("electric-offset")!;
      }
      assert.ok(sawRow2, "row 2 never arrived over replication");

      await server.stop();
      server = null;
      await waitForSlotInactive(slotName);

      await breakSlot(slotName);
      // Written while the slot can't deliver it to the old shape.
      await admin.query(`INSERT INTO ${table} VALUES (3, '${name}')`);

      server = await start();
      // Wait until replication is back, i.e. the slot check has run.
      const healthDeadline = Date.now() + 10_000;
      while (Date.now() < healthDeadline) {
        const res = await fetch(`${base()}/v1/health`);
        await res.arrayBuffer();
        if (res.ok) break;
        await sleep(50);
      }

      const stale = await fetch(shapeUrl(`handle=${handle}&offset=${offset}`));
      assert.equal(stale.status, 409, "old handle should be told to refetch");
      await stale.arrayBuffer();

      const fresh = await readAll();
      assert.notEqual(fresh.handle, handle);
      assert.deepEqual(fresh.ids, applyWal ? ["1", "2", "3"] : ["1", "3"]);

      // Replication works again on the new slot.
      await admin.query(`INSERT INTO ${table} VALUES (4, '${name}')`);
      const liveDeadline = Date.now() + 10_000;
      let ids = fresh.ids;
      while (!ids.includes("4") && Date.now() < liveDeadline) {
        await sleep(100);
        ids = (await readAll()).ids;
      }
      assert.ok(ids.includes("4"), "changes after recovery never arrived");
    } finally {
      await server?.stop();
      await waitForSlotInactive(slotName).catch(() => {});
      await admin
        .query(`SELECT pg_drop_replication_slot('${slotName}')`)
        .catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
    }
  }

  async function waitForSlotInactive(slotName: string): Promise<void> {
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline) {
      const res = await admin.query(
        `SELECT active FROM pg_replication_slots WHERE slot_name = '${slotName}'`
      );
      const row = res[0]?.rows[0];
      if (!row || row.active === "f") return;
      await sleep(50);
    }
    throw new Error(`slot ${slotName} still active`);
  }

  it("recreates a dropped slot and makes clients refetch", async () => {
    await scenario("dropped", async (slotName) => {
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`);
    });
  });

  it("detects a recreated slot when only a snapshot was stored", async () => {
    await scenario(
      "snaponly",
      async (slotName) => {
        await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`);
        await admin.query(
          `SELECT pg_create_logical_replication_slot('${slotName}', 'pgoutput')`
        );
      },
      { applyWal: false }
    );
  });

  it("detects a slot recreated by someone else and makes clients refetch", async () => {
    await scenario("recreated", async (slotName) => {
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`);
      // Something else advances WAL, then the slot comes back at the new position.
      await admin.query(`SELECT pg_switch_wal()`);
      await admin.query(
        `SELECT pg_create_logical_replication_slot('${slotName}', 'pgoutput')`
      );
    });
  });

  it(
    "drops shapes when max_slot_wal_keep_size invalidated the slot",
    {
      skip:
        process.env.ELECTRIC_TEST_ALTER_SYSTEM !== "1"
          ? "needs ELECTRIC_TEST_ALTER_SYSTEM=1 (changes server-wide settings, so CI runs it alone)"
          : false,
    },
    async () => {
      const prev = (await admin.query(`SHOW max_slot_wal_keep_size`))[0]!.rows[0]!
        .max_slot_wal_keep_size!;
      try {
        await admin.query(`ALTER SYSTEM SET max_slot_wal_keep_size = '1MB'`);
        await admin.query(`SELECT pg_reload_conf()`);
        await scenario("lost", async (slotName) => {
          // Push WAL past the limit and checkpoint until Postgres invalidates the slot.
          for (let i = 0; i < 40; i++) {
            await admin.query(
              `CREATE TEMP TABLE IF NOT EXISTS wal_filler (b TEXT);
               INSERT INTO wal_filler SELECT repeat(md5(g::text), 64) FROM generate_series(1, 2000) g;
               SELECT pg_switch_wal();
               CHECKPOINT;`
            );
            const res = await admin.query(
              `SELECT wal_status FROM pg_replication_slots WHERE slot_name = '${slotName}'`
            );
            if (res[0]?.rows[0]?.wal_status === "lost") return;
          }
          throw new Error("slot was never invalidated");
        });
      } finally {
        await admin.query(
          `ALTER SYSTEM SET max_slot_wal_keep_size = '${prev}'`
        );
        await admin.query(`SELECT pg_reload_conf()`);
      }
    }
  );
});
