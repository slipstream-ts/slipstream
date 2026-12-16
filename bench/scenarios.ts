/**
 * Benchmark scenarios. Each `run()` executes ONE sample in a fresh process and returns metrics.
 * Scenarios only use electric-ts's public exports (src/index.ts) so they can be pointed at
 * older/newer checkouts with --src for A/B comparisons.
 *
 * Add a scenario: append to SCENARIOS, keep it deterministic (no Math.random without a seed),
 * report rates (higher=better) or latencies/sizes (lower=better), and honour ctx.quick.
 */

import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import type { RelationInfo, WalChange, CommittedTransaction, SnapshotProvider, RowData } from "../src/types.ts";
import { loadElectric, percentile, type SampleMetrics } from "./lib.ts";
import { spawnServer, pgUrl, pgQuery, LiveFollowerPool } from "./pg-support.ts";

export interface ScenarioContext {
  srcDir: string;
  quick: boolean;
  electric: Awaited<ReturnType<typeof loadElectric>>;
}

export interface Scenario {
  name: string;
  description: string;
  needsPg: boolean;
  run(ctx: ScenarioContext): Promise<SampleMetrics>;
}

const rate = (count: number, ms: number) => (count / ms) * 1000;

function rel(oid: number, table: string, extra: RelationInfo["columns"] = []): RelationInfo {
  return {
    oid,
    schema: "public",
    table,
    replicaIdentity: "d",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
      { name: "tenant", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      { name: "payload", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ...extra,
    ],
  };
}

function tmpStorePath(): { file: string; cleanup: () => void } {
  const dir = mkdtempSync(path.join(tmpdir(), "electric-bench-"));
  return { file: path.join(dir, "shapes.sqlite"), cleanup: () => rmSync(dir, { recursive: true, force: true }) };
}

function staticProvider(rels: RelationInfo[], rowsFor: (table: string) => RowData[] = () => []): SnapshotProvider {
  return {
    async queryTableSnapshot(def) {
      const relation = rels.find((r) => r.table === def.table)!;
      return { relation, lsn: 1n, rows: rowsFor(def.table) };
    },
  };
}

const PAYLOAD = "x".repeat(200);

let payloadSeq = 0;

/** Every update carries a fresh payload so it really appends a log entry (no-op updates don't). */
function updateChange(relation: RelationInfo, id: number, tenant: string): WalChange {
  return {
    kind: "update",
    relation,
    oldRow: null,
    keyRow: null,
    newRow: { id: String(id), tenant, payload: `${++payloadSeq}:${PAYLOAD}` },
    unchangedToastColumns: new Set(),
  };
}

/**
 * WAL ingest through ShapeManager into an on-disk SQLite store. Same workload as
 * scripts/bench.ts from the #5 batching work, so numbers are comparable across branches.
 */
async function walIngest(
  ctx: ScenarioContext,
  opts: { shapes: number; txs: number; fanout: number; rowsPerShape: number; broadcast: boolean; full?: boolean }
): Promise<SampleMetrics> {
  const { ShapeManager, SqliteShapeLogStore } = ctx.electric;
  const items = rel(9001, "items");
  const { file, cleanup } = tmpStorePath();
  const store = new SqliteShapeLogStore(file);
  const manager = new ShapeManager({ store, snapshotProvider: staticProvider([items]), autoCompactThreshold: 0 });
  let lsn = 1000n;
  const previous = new Map<number, RowData>();
  const makeTx = (i: number): CommittedTransaction => {
    const changes: WalChange[] = [];
    if (opts.broadcast) {
      changes.push(updateChange(items, Math.abs(i) % 500, "t0"));
    } else {
      for (let f = 0; f < opts.fanout; f++) {
        const tenant = (Math.abs(i) * opts.fanout + f) % opts.shapes;
        for (let r = 0; r < opts.rowsPerShape; r++) {
          const id = tenant * 1000 + r;
          const change = updateChange(items, id, `t${tenant}`);
          if (opts.full && change.kind === "update") {
            const oldRow = previous.get(id);
            previous.set(id, change.newRow);
            changes.push(oldRow ? { ...change, oldRow } : { kind: "insert", relation: items, newRow: change.newRow });
          } else {
            changes.push(change);
          }
        }
      }
    }
    lsn += 10n;
    return { xid: Number(lsn), lsn, commitTimestampUs: lsn, changes };
  };
  const shapes: { handle: string }[] = [];
  try {
    for (let s = 0; s < opts.shapes; s++) {
      shapes.push(await manager.getOrCreateShape(
        opts.broadcast
          ? { schema: "public", table: "items", columns: s % 2 ? ["id", "payload"] : ["id", "tenant", "payload"], where: `id >= ${-s - 1}`, replica: "default" }
          : { schema: "public", table: "items", where: `tenant = 't${s}'`, replica: "default" }
      ));
    }
    for (let i = 0; i < Math.min(50, opts.txs); i++) await manager.applyTransaction(makeTx(-1 - i));
    const entries = () => shapes.reduce((n, sh) => n + store.getEntryCount(sh.handle), 0);
    const entriesBefore = entries();
    const t0 = performance.now();
    for (let i = 0; i < opts.txs; i++) await manager.applyTransaction(makeTx(i));
    const ms = performance.now() - t0;
    const writesPerTx = opts.broadcast ? opts.shapes : opts.fanout * opts.rowsPerShape;
    // Guard against measuring no-op updates: every routed change must append a log entry.
    const appended = entries() - entriesBefore;
    if (appended !== opts.txs * writesPerTx) {
      throw new Error(`only ${appended} log entries appended for ${opts.txs * writesPerTx} expected writes`);
    }
    return {
      tx_per_sec: { value: rate(opts.txs, ms), unit: "tx/s", better: "higher" },
      shape_writes_per_sec: { value: rate(opts.txs * writesPerTx, ms), unit: "writes/s", better: "higher" },
    };
  } finally {
    store.close?.();
    cleanup();
  }
}

export const SCENARIOS: Scenario[] = [
  {
    name: "where.eval",
    description: "compile + evaluate typical shape WHERE clauses against text-format rows",
    needsPg: false,
    async run(ctx) {
      const { compileWhereClause } = ctx.electric;
      const relation = rel(1, "items", [
        { name: "amount", typeOid: 701, typeName: "float8", typeMod: -1, isKey: false },
        { name: "status", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ]);
      const clauses: [string, Record<string, string>][] = [
        ["tenant = $1", { 1: "t3" }],
        ["tenant = $1 AND (amount > 100 OR status IN ('open', 'pending'))", { 1: "t3" }],
        ["lower(status) LIKE 'op%' AND id BETWEEN 10 AND 5000", {}],
        ["NOT (status IS NULL) AND amount * 2 >= 50.5", {}],
      ];
      const rows: RowData[] = Array.from({ length: 2000 }, (_, i) => ({
        id: String(i),
        tenant: `t${i % 10}`,
        payload: "p",
        amount: String((i * 37) % 500),
        status: ["open", "pending", "closed", null][i % 4] ?? null,
      }));
      const rounds = ctx.quick ? 20 : 100;
      const t0c = performance.now();
      const compiled = [];
      for (let k = 0; k < 2000; k++) for (const [sql, p] of clauses) compiled.push(compileWhereClause(sql, p));
      const compileMs = performance.now() - t0c;
      const filters = clauses.map(([sql, p]) => compileWhereClause(sql, p));
      let matches = 0;
      const t0 = performance.now();
      for (let r = 0; r < rounds; r++) for (const f of filters) for (const row of rows) if (f.evaluate(row, relation)) matches++;
      const ms = performance.now() - t0;
      if (matches === 0) throw new Error("no matches; scenario is broken");
      return {
        evals_per_sec: { value: rate(rounds * filters.length * rows.length, ms), unit: "evals/s", better: "higher" },
        compiles_per_sec: { value: rate(compiled.length, compileMs), unit: "compiles/s", better: "higher" },
      };
    },
  },
  {
    name: "pgoutput.decode",
    description: "decode a realistic stream of BEGIN/INSERT/UPDATE/COMMIT pgoutput frames",
    needsPg: false,
    async run(ctx) {
      const { encodePgOutputMessage, decodePgOutputMessage } = ctx.electric;
      const frames: Uint8Array[] = [];
      let bytes = 0;
      for (let t = 0; t < 2000; t++) {
        frames.push(encodePgOutputMessage({ tag: "begin", finalLsn: BigInt(t * 100), commitTimestampUs: 0n, xid: t }));
        for (let k = 0; k < 10; k++) {
          const tuple = [
            { kind: "text" as const, value: String(t * 10 + k) },
            { kind: "text" as const, value: `tenant-${k}` },
            { kind: "text" as const, value: PAYLOAD },
          ];
          frames.push(
            k % 2
              ? encodePgOutputMessage({ tag: "insert", relationOid: 16384, newTuple: tuple })
              : encodePgOutputMessage({ tag: "update", relationOid: 16384, oldTupleType: "O", oldTuple: tuple, newTuple: tuple })
          );
        }
        frames.push(encodePgOutputMessage({ tag: "commit", flags: 0, commitLsn: BigInt(t * 100), endLsn: BigInt(t * 100 + 1), commitTimestampUs: 0n }));
      }
      for (const f of frames) bytes += f.byteLength;
      const rounds = ctx.quick ? 3 : 10;
      for (const f of frames) decodePgOutputMessage(f); // warm-up
      const t0 = performance.now();
      for (let r = 0; r < rounds; r++) for (const f of frames) decodePgOutputMessage(f);
      const ms = performance.now() - t0;
      return {
        msgs_per_sec: { value: rate(rounds * frames.length, ms), unit: "msgs/s", better: "higher" },
        mb_per_sec: { value: rate((rounds * bytes) / 1e6, ms), unit: "MB/s", better: "higher" },
      };
    },
  },
  {
    name: "wal.fanout_sqlite",
    description: "1000 tenant shapes on disk; each tx updates 1 row in 20 tenants (issue #5 workload)",
    needsPg: false,
    run: (ctx) => walIngest(ctx, { shapes: 1000, txs: ctx.quick ? 400 : 2000, fanout: 20, rowsPerShape: 1, broadcast: false }),
  },
  {
    name: "wal.tenant_batch_sqlite",
    description: "1000 tenant shapes on disk, one FULL update per tenant in each commit",
    needsPg: false,
    run: (ctx) => walIngest(ctx, { shapes: 1000, txs: ctx.quick ? 5 : 20, fanout: 1000, rowsPerShape: 1, broadcast: false, full: true }),
  },
  {
    name: "wal.membership_and",
    description: "Move one parent in and out of an IN shape with an additional child predicate",
    needsPg: false,
    async run(ctx) {
      const { LiveQueryManager, SqliteShapeLogStore } = ctx.electric;
      const relation = (oid: number, table: string, column: string): RelationInfo => ({
        oid, table, schema: "public", replicaIdentity: "f",
        columns: [
          { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
          { name: column, typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
        ],
      });
      const parents = relation(1, "parents", "owner");
      const children = relation(2, "children", "parent_id");
      const count = ctx.quick ? 20_000 : 50_000;
      const { file, cleanup } = tmpStorePath();
      const store = new SqliteShapeLogStore(file);
      const manager = new LiveQueryManager({
        store,
        snapshotProvider: staticProvider([parents, children], table => table === "parents"
          ? [{ id: "1", owner: "2" }, { id: "2", owner: "1" }]
          : Array.from({ length: count }, (_, i) => ({ id: String(i), parent_id: String(1 + Math.floor(i / 20)) }))),
      });
      try {
        const { instance } = await manager.getOrCreateShape({
          schema: "public", table: "children", replica: "default",
          where: "parent_id IN (SELECT id FROM parents WHERE owner = 1) AND id >= 5",
        });
        const row = (i: number) => ({ id: "1", owner: String(2 - i % 2) });
        const times: number[] = [];
        for (let i = 0; i < 12; i++) {
          const start = performance.now();
          manager.applyTransaction({
            xid: 10 + i, lsn: BigInt(10 + i), commitTimestampUs: 1n,
            changes: [{
              kind: "update", relation: parents, keyRow: null, unchangedToastColumns: new Set(),
              oldRow: row(i), newRow: row(i + 1),
            }],
          });
          if (i >= 2) times.push(performance.now() - start);
          const rows = store.getAllRowStates(instance.handle);
          const min = i % 2 ? 20 : 5;
          const ids = new Set([...rows.values()].map(r => Number(r.id)));
          if (ids.size !== 40 - min || [...ids].some(id => !Number.isInteger(id) || id < min || id >= 40)) {
            throw new Error("unexpected child membership after parent update");
          }
        }
        return { apply_ms: { value: percentile(times, 50), unit: "ms", better: "lower" } };
      } finally {
        manager.close();
        store.close();
        cleanup();
      }
    },
  },
  {
    name: "wal.broadcast_sqlite",
    description: "200 unfiltered shapes on disk; every single-row tx is written to all of them",
    needsPg: false,
    run: (ctx) => walIngest(ctx, { shapes: 200, txs: ctx.quick ? 100 : 500, fanout: 1, rowsPerShape: 1, broadcast: true }),
  },
  {
    name: "http.initial_sync",
    description: "page a 20k-row shape from SQLite through the HTTP handler until up-to-date",
    needsPg: false,
    async run(ctx) {
      const items = rel(9100, "items");
      const nRows = ctx.quick ? 5000 : 20000;
      const rows = Array.from({ length: nRows }, (_, i) => ({ id: String(i), tenant: `t${i % 50}`, payload: PAYLOAD }));
      const { file, cleanup } = tmpStorePath();
      const server = await ctx.electric.startElectricServer({
        listenHttp: false,
        sqlitePath: file,
        snapshotProvider: staticProvider([items], () => rows),
      });
      try {
        const sync = async () => {
          let offset = "-1";
          let handle: string | null = null;
          let received = 0;
          let requests = 0;
          let bytes = 0;
          for (;;) {
            const qs = new URLSearchParams({ table: "items", offset });
            if (handle) qs.set("handle", handle);
            const res = await server.handler(new Request(`${server.url}/v1/shape?${qs}`));
            const text = await res.text();
            bytes += text.length;
            requests++;
            const body = JSON.parse(text) as { headers: { control?: string; operation?: string } }[];
            handle = res.headers.get("electric-handle");
            offset = res.headers.get("electric-offset") ?? offset;
            received += body.filter((m) => m.headers.operation).length;
            if (body.some((m) => m.headers.control === "up-to-date")) break;
            if (requests > 10_000) throw new Error("initial sync did not terminate");
          }
          return { received, requests, bytes };
        };
        const tCold = performance.now();
        const cold = await sync(); // creates the shape + snapshot
        const coldMs = performance.now() - tCold;
        if (cold.received !== nRows) throw new Error(`expected ${nRows} rows, got ${cold.received}`);
        const tWarm = performance.now();
        const warm = await sync(); // served from the stored log
        const warmMs = performance.now() - tWarm;
        return {
          cold_rows_per_sec: { value: rate(nRows, coldMs), unit: "rows/s", better: "higher" },
          warm_rows_per_sec: { value: rate(nRows, warmMs), unit: "rows/s", better: "higher" },
          warm_requests: { value: warm.requests, unit: "requests", better: "lower" },
          bytes_per_row: { value: warm.bytes / nRows, unit: "B/row", better: "lower" },
        };
      } finally {
        await server.stop();
        cleanup();
      }
    },
  },
  {
    name: "mem.many_shapes",
    description: "RSS / heap after creating 2000 shapes (50 rows each) on an on-disk store",
    needsPg: false,
    async run(ctx) {
      const { ShapeManager, SqliteShapeLogStore } = ctx.electric;
      const items = rel(9200, "items");
      const rows = Array.from({ length: 50 }, (_, i) => ({ id: String(i), tenant: "t", payload: PAYLOAD }));
      const { file, cleanup } = tmpStorePath();
      const store = new SqliteShapeLogStore(file);
      const manager = new ShapeManager({ store, snapshotProvider: staticProvider([items], () => rows) });
      const gc = (globalThis as { gc?: () => void }).gc;
      gc?.();
      const before = process.memoryUsage();
      const n = ctx.quick ? 500 : 2000;
      try {
        const t0 = performance.now();
        for (let s = 0; s < n; s++) {
          await manager.getOrCreateShape({ schema: "public", table: "items", where: `tenant = 't' AND id >= ${-s - 1}`, replica: "default" });
        }
        const ms = performance.now() - t0;
        gc?.();
        const after = process.memoryUsage();
        return {
          shapes_per_sec: { value: rate(n, ms), unit: "shapes/s", better: "higher" },
          rss_kb_per_shape: { value: (after.rss - before.rss) / 1024 / n, unit: "KB/shape", better: "lower" },
          heap_kb_per_shape: { value: (after.heapUsed - before.heapUsed) / 1024 / n, unit: "KB/shape", better: "lower" },
        };
      } finally {
        store.close?.();
        cleanup();
      }
    },
  },
  {
    name: "pg.e2e_latency",
    description: "Postgres commit -> 20 live long-poll clients; delivery latency at ~50 tx/s",
    needsPg: true,
    async run(ctx) {
      const table = `bench_lat_${process.pid}`;
      await pgQuery(`DROP TABLE IF EXISTS ${table}; CREATE TABLE ${table} (id int PRIMARY KEY, t_ms float8, payload text)`);
      const server = await spawnServer(ctx.srcDir);
      const pool = new LiveFollowerPool(server.url, table, 20, (row) => Number(row.t_ms));
      try {
        await pool.start();
        const n = ctx.quick ? 60 : 300;
        for (let i = 1; i <= n; i++) {
          await pgQuery(`INSERT INTO ${table} VALUES (${i}, ${Date.now()}, 'p')`);
          await new Promise((r) => setTimeout(r, 20));
        }
        await pool.waitForRows(n, 30_000);
        const lat = pool.latencies;
        return {
          p50_ms: { value: percentile(lat, 50), unit: "ms", better: "lower" },
          p95_ms: { value: percentile(lat, 95), unit: "ms", better: "lower" },
          p99_ms: { value: percentile(lat, 99), unit: "ms", better: "lower" },
          server_rss_mb: { value: (await server.rssKb()) / 1024, unit: "MB", better: "lower" },
        };
      } finally {
        await pool.stop();
        await server.stop();
        await pgQuery(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
      }
    },
  },
  {
    name: "pg.initial_snapshot",
    description: "first client syncing a 100k-row Postgres table through a real server process",
    needsPg: true,
    async run(ctx) {
      const table = `bench_snap_${process.pid}`;
      const n = ctx.quick ? 20_000 : 100_000;
      await pgQuery(
        `DROP TABLE IF EXISTS ${table}; CREATE TABLE ${table} (id int PRIMARY KEY, tenant text, payload text); INSERT INTO ${table} SELECT g, 't' || (g % 100), repeat('x', 200) FROM generate_series(1, ${n}) g`
      );
      const server = await spawnServer(ctx.srcDir);
      try {
        const t0 = performance.now();
        let offset = "-1";
        let handle: string | null = null;
        let received = 0;
        for (;;) {
          const qs = new URLSearchParams({ table, offset });
          if (handle) qs.set("handle", handle);
          const res = await fetch(`${server.url}/v1/shape?${qs}`, { headers: { "accept-encoding": "gzip" } });
          const body = (await res.json()) as { headers: { control?: string; operation?: string } }[];
          handle = res.headers.get("electric-handle");
          offset = res.headers.get("electric-offset") ?? offset;
          received += body.filter((m) => m.headers.operation).length;
          if (body.some((m) => m.headers.control === "up-to-date")) break;
        }
        const ms = performance.now() - t0;
        if (received !== n) throw new Error(`expected ${n} rows, got ${received}`);
        return {
          rows_per_sec: { value: rate(n, ms), unit: "rows/s", better: "higher" },
          total_ms: { value: ms, unit: "ms", better: "lower" },
          server_rss_mb: { value: (await server.rssKb()) / 1024, unit: "MB", better: "lower" },
        };
      } finally {
        await server.stop();
        await pgQuery(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
      }
    },
  },
];

export { pgUrl };
