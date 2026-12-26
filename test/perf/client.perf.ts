/**
 * What the packaged client (`src/client`) costs the application that runs it.
 *
 * Every other file here measures the server. This one measures the CPU time of this
 * process while `Shape` and `LiveQuery` hold 40,000 rows: reading them the first time,
 * and showing one changed row to a subscriber. Both are work on the application's main
 * thread, so they are what a user feels as a slow first paint or a dropped frame.
 *
 * The server runs without the statement-counting proxy of the other files, which would
 * add its own work to this process.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { clearShapeCaches, LiveQuery, Shape, ShapeStream } from "../../src/client/index.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { openAdmin, sleep, TargetServer } from "../security/harness.ts";
import { calibrate, flush, gate } from "./baseline.ts";
import { least, tableName } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const ROWS = 40_000;
/** Updates per batch; the quietest of `BATCHES` batches counts, as garbage collection lands in some. */
const UPDATES = 15;
const BATCHES = 4;
/** These are times of this process, garbage collection included: only a cost that doubled fails. */
const TOLERANCE = 1;

type Admin = Awaited<ReturnType<typeof openAdmin>>;

/** Something that holds rows and tells a subscriber when they changed. */
interface Held {
  count(): number;
  /** The `v` column of the row with id 1, as the application would read it. */
  first(): number | undefined;
  stop(): void;
}

function cpuMs(since: NodeJS.CpuUsage): number {
  const used = process.cpuUsage(since);
  return (used.user + used.system) / 1000;
}

describe("client costs", { skip: !pgAvailable }, () => {
  let server: TargetServer;
  let admin: Admin;
  const table = tableName("client_rows");
  /** Resolved by every notification from the client under test. */
  let notified: (() => void) | undefined;
  const notification = (ms: number) =>
    new Promise<void>((resolve) => {
      notified = resolve;
      setTimeout(resolve, ms).unref();
    });

  const shape = (): Held => {
    const stream = new ShapeStream({ url: `http://127.0.0.1:${server.port}/v1/shape`, params: { table } });
    const held = new Shape(stream);
    let first: number | undefined;
    held.subscribe(({ value }) => {
      first = (value.get(`"public"."${table}"/"1"`) as { v?: number } | undefined)?.v;
      notified?.();
    });
    return { count: () => held.currentValue.size, first: () => first, stop: () => stream.stop() };
  };

  const query = (): Held => {
    const held = new LiveQuery({ url: `http://127.0.0.1:${server.port}/v1/query`, sql: `SELECT id, grp, v, label FROM "${table}"` });
    let first: number | undefined;
    held.subscribe(() => {
      first = (held.rows as { id: number; v: number }[]).find((row) => row.id === 1)?.v;
      notified?.();
    });
    return { count: () => held.rows.length, first: () => first, stop: () => held.close() };
  };

  /** CPU of this process until the client holds every row. */
  async function firstSync(open: () => Held): Promise<{ held: Held; cpu: number }> {
    clearShapeCaches();
    const since = process.cpuUsage();
    const held = open();
    const deadline = Date.now() + 60_000;
    while (held.count() < ROWS) {
      assert.ok(Date.now() < deadline, `the client held ${held.count()} of ${ROWS} rows after 60 s`);
      await notification(1_000);
    }
    return { held, cpu: cpuMs(since) };
  }

  /** CPU of this process per single-row update, from the write until the subscriber has seen it. */
  async function updates(held: Held, base: number): Promise<number> {
    await sleep(100);
    const since = process.cpuUsage();
    for (let k = base + 1; k <= base + UPDATES; k++) {
      await admin.query(`UPDATE "${table}" SET v = ${k} WHERE id = 1`);
      const deadline = Date.now() + 20_000;
      while (held.first() !== k) {
        assert.ok(Date.now() < deadline, `update ${k} was not shown to the subscriber within 20 s`);
        await notification(1_000);
      }
    }
    return cpuMs(since) / UPDATES;
  }

  async function measure(t: Parameters<typeof gate>[0], name: string, open: () => Held, base: number): Promise<void> {
    const syncs: number[] = [];
    let kept: Held | undefined;
    for (let run = 0; run < 4; run++) {
      const { held, cpu } = await firstSync(open);
      syncs.push(cpu);
      if (run < 3) held.stop();
      else kept = held;
    }
    const batches: number[] = [];
    for (let batch = 0; batch < BATCHES; batch++) batches.push(await updates(kept!, base + batch * UPDATES));
    const perUpdate = least(batches);
    kept!.stop();
    gate(t, `client.${name}.first_sync.cpu_ms_per_1000_rows`, least(syncs) / (ROWS / 1000), {
      unit: "ms",
      kind: "budget",
      machine: true,
      tolerance: TOLERANCE,
      note: `CPU of the application's process to read ${ROWS.toLocaleString("en-US")} rows into the client, per 1,000 rows`,
    });
    gate(t, `client.${name}.update.cpu_ms`, perUpdate, {
      unit: "ms",
      kind: "budget",
      machine: true,
      tolerance: TOLERANCE,
      note: `CPU of the application's process to show one changed row to one subscriber while the client holds ${ROWS.toLocaleString("en-US")} rows`,
    });
  }

  before(async () => {
    calibrate();
    admin = await openAdmin();
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });
    await admin.query(`
      CREATE TABLE "${table}" (id int PRIMARY KEY, grp int NOT NULL, v int NOT NULL, label text NOT NULL);
      INSERT INTO "${table}" SELECT g, g % 100, 0, 'label number ' || g FROM generate_series(1, ${ROWS}) g;
    `);
  });

  after(async () => {
    flush();
    await server?.stop();
    await server?.dropReplicationObjects(admin).catch(() => {});
    await admin?.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
    await admin?.close();
  });

  it(`Shape: reading ${ROWS.toLocaleString("en-US")} rows, and one changed row while holding them`, async (t) => {
    await measure(t, "shape", shape, 0);
  });

  it(`LiveQuery: reading ${ROWS.toLocaleString("en-US")} rows, and one changed row while holding them`, async (t) => {
    await measure(t, "query", query, 1_000);
  });
});
