/**
 * A long first sync must delay only what really has to wait for a connection.
 *
 * Requests used to be tied to a worker (with one Postgres connection) as soon as they
 * arrived, so a new shape on a one-row table could sit behind the whole first sync of a
 * large table: always with one worker, and by bad luck with several.
 */
import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { Worker } from "node:worker_threads";
import {
  snapshotConnectionsPerWorker,
  WorkerSnapshotProvider,
} from "../src/pg/snapshot-worker.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import type { ShapeDefinition } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

it("bounds the pool's Postgres connections", () => {
  const total = (workers: number) => workers * snapshotConnectionsPerWorker(workers);
  assert.deepEqual([1, 2, 3, 4, 8].map(total), [4, 4, 3, 4, 8]);
});

it("can be imported in an application's own worker", async () => {
  const url = JSON.stringify(new URL("../src/pg/snapshot-worker.ts", import.meta.url).href);
  const worker = new Worker(
    `import(${url}).then((m) => require("node:worker_threads").parentPort.postMessage([typeof m.WorkerSnapshotProvider, require("node:worker_threads").parentPort.listenerCount("message")]));`,
    { eval: true }
  );
  try {
    const answer = await new Promise((resolve, reject) => {
      worker.once("message", resolve);
      worker.once("error", reject);
    });
    assert.deepEqual(answer, ["function", 0], "leaves the messages of that worker alone");
  } finally {
    await worker.terminate();
  }
});

describe("snapshot worker queue", { skip: !(await probeLivePostgres()) }, () => {
  const schema = `snapq_${Date.now().toString(36)}_${process.pid}`;
  const shape = (table: string): ShapeDefinition => ({ schema, table, replica: "default" });
  let admin: PostgresWireClient;
  // A role of its own, to tell the pool's connections from those of other tests.
  const poolUrl = new URL(LIVE_PG_URL);
  poolUrl.username = schema;
  poolUrl.password = "pool";

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL);
    await admin.connect();
    await admin.query(`CREATE SCHEMA "${schema}";
      CREATE TABLE "${schema}".big AS SELECT g AS id FROM generate_series(1, 20000) g;
      ALTER TABLE "${schema}".big ADD PRIMARY KEY (id);
      CREATE TABLE "${schema}".tiny (id int PRIMARY KEY);
      INSERT INTO "${schema}".tiny VALUES (1);
      CREATE ROLE "${schema}" LOGIN PASSWORD 'pool';
      GRANT USAGE ON SCHEMA "${schema}" TO "${schema}";
      GRANT SELECT ON ALL TABLES IN SCHEMA "${schema}" TO "${schema}";`);
  });
  after(async () => {
    await admin.query(`DROP SCHEMA "${schema}" CASCADE; DROP ROLE "${schema}"`);
    await admin.close();
  });

  /** Starts `n` first syncs whose consumer stalls on the first batch until `release()`. */
  async function stalledSyncs(provider: WorkerSnapshotProvider, n: number) {
    let release!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const counts = new Array<number>(n).fill(0);
    const started: Promise<void>[] = [];
    const done: Promise<unknown>[] = [];
    for (let i = 0; i < n; i++) {
      started.push(
        new Promise((resolve, reject) => {
          const sync = provider.queryTableSnapshotStream(
            shape("big"),
            (rows) => {
              counts[i]! += rows.length;
              resolve();
              return gate;
            },
            1000
          );
          sync.catch(reject);
          done.push(sync);
        })
      );
    }
    await Promise.all(started);
    return { release, counts, done };
  }

  async function within<T>(ms: number, what: string, work: Promise<T>): Promise<T> {
    let timer!: ReturnType<typeof setTimeout>;
    const late = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error(`${what} waited for the large first sync`)), ms);
    });
    return Promise.race([work, late]).finally(() => clearTimeout(timer));
  }

  async function runTinyRequests(provider: WorkerSnapshotProvider): Promise<void> {
    await within(5_000, "a request on a one-row table", Promise.all(
      Array.from({ length: 12 }, async () => {
        assert.equal((await provider.getRelationInfo(schema, "tiny"))?.table, "tiny");
        assert.equal((await provider.queryTableSnapshot(shape("tiny"))).rows.length, 1);
      })
    ));
  }

  for (const [workers, syncs] of [[1, 1], [1, 2], [2, 3], [4, 3]] as const) {
    it(`${workers} worker(s): one-row shapes finish while ${syncs} large first sync(s) run`, async () => {
      // Backends of the pool before this one can outlive its workers for a moment.
      await within(5_000, "the end of the last pool", (async () => {
        const count = `SELECT count(*) AS n FROM pg_stat_activity WHERE usename = '${schema}'`;
        while (Number((await admin.query(count))[0]!.rows[0]!.n) > 0) {
          await new Promise((resolve) => setTimeout(resolve, 20));
        }
      })());
      const provider = new WorkerSnapshotProvider({ databaseUrl: poolUrl.href, poolSize: workers });
      try {
        const big = await stalledSyncs(provider, syncs);
        try {
          let running = true;
          const tiny = runTinyRequests(provider).finally(() => (running = false));
          let most = 0;
          do {
            const [res] = await admin.query(
              `SELECT count(*) AS n FROM pg_stat_activity WHERE usename = '${schema}'`
            );
            most = Math.max(most, Number(res!.rows[0]!.n));
          } while (running);
          await tiny;
          assert.ok(most > syncs && most <= 4, `${most} connections`);
        } finally {
          big.release();
        }
        await Promise.all(big.done);
        assert.deepEqual(big.counts, big.counts.map(() => 20_000));
      } finally {
        await provider.close();
      }
    });
  }

  it("starts queued requests once a sync ends, and rejects them when closed", async () => {
    const provider = new WorkerSnapshotProvider({ databaseUrl: poolUrl.href, poolSize: 1 });
    try {
      const first = await stalledSyncs(provider, 4);
      let answered = false;
      const unsendable = assert.rejects(
        provider.queryRows(schema, "tiny", "id = $1", [() => 1] as unknown as string[]),
        /clone/i
      );
      const queued = provider.queryTableSnapshot(shape("tiny")).finally(() => (answered = true));
      await new Promise((resolve) => setTimeout(resolve, 200));
      assert.equal(answered, false, "all connections are taken, so it must wait");
      first.release();
      assert.equal((await queued).rows.length, 1);
      await unsendable;
      await Promise.all(first.done);

      const second = await stalledSyncs(provider, 4);
      const running = Promise.allSettled(second.done);
      const rejected = assert.rejects(provider.getRelationInfo(schema, "tiny"), /closed/);
      await provider.close();
      await rejected;
      second.release();
      assert.ok((await running).every((r) => r.status === "rejected"));
    } finally {
      await provider.close();
    }
  });
});
