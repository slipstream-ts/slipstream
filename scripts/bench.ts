/**
 * WAL ingest benchmark for the on-disk SQLite shape log store.
 *
 *   node scripts/bench.ts [--shapes 1000] [--txs 2000] [--fanout 20] [--rows 1]
 *
 * Creates `--shapes` shapes on one table (each filtered on its own tenant), then
 * replays `--txs` synthetic WAL transactions through `ShapeManager.applyTransaction`.
 * Each transaction updates `--rows` rows in each of `--fanout` tenants, so it
 * touches `--fanout` shapes. Reports transactions/sec and shape writes/sec.
 *
 * A second "broadcast" scenario puts `--broadcast` unfiltered shapes on another
 * table so every single-row transaction is written to every one of them.
 */

import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { parseArgs } from "node:util";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type {
  CommittedTransaction,
  RelationInfo,
  SnapshotProvider,
  WalChange,
} from "../src/types.ts";

const { values: args } = parseArgs({
  options: {
    shapes: { type: "string", default: "1000" },
    txs: { type: "string", default: "2000" },
    fanout: { type: "string", default: "20" },
    rows: { type: "string", default: "1" },
    broadcast: { type: "string", default: "200" },
    "broadcast-txs": { type: "string", default: "500" },
    json: { type: "boolean", default: false },
  },
});

const SHAPES = Number(args.shapes);
const TXS = Number(args.txs);
const FANOUT = Number(args.fanout);
const ROWS = Number(args.rows);
const BROADCAST = Number(args.broadcast);
const BROADCAST_TXS = Number(args["broadcast-txs"]);

function rel(oid: number, table: string): RelationInfo {
  return {
    oid,
    schema: "public",
    table,
    replicaIdentity: "d",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
      { name: "tenant", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      { name: "payload", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    ],
  };
}

const itemsRel = rel(9001, "items");
const eventsRel = rel(9002, "events");

const provider: SnapshotProvider = {
  async queryTableSnapshot(def) {
    return {
      relation: def.table === "items" ? itemsRel : eventsRel,
      lsn: 1n,
      rows: [],
    };
  },
};

const payload = "x".repeat(200);

async function runScenario(
  name: string,
  setup: (m: ShapeManager) => Promise<void>,
  makeTx: (i: number) => CommittedTransaction,
  txCount: number,
  shapeWritesPerTx: number
) {
  const dir = mkdtempSync(path.join(tmpdir(), "slipstream-ts-bench-"));
  const store = new SqliteShapeLogStore(path.join(dir, "shapes.db"));
  const manager = new ShapeManager({
    store,
    snapshotProvider: provider,
    autoCompactThreshold: 0,
  });
  try {
    await setup(manager);
    // Warm up statement caches and the page cache.
    for (let i = 0; i < Math.min(50, txCount); i++) {
      await manager.applyTransaction(makeTx(-1 - i));
    }
    const start = performance.now();
    for (let i = 0; i < txCount; i++) {
      await manager.applyTransaction(makeTx(i));
    }
    const elapsedMs = performance.now() - start;
    return {
      scenario: name,
      txs: txCount,
      ms: Math.round(elapsedMs),
      txPerSec: Math.round((txCount / elapsedMs) * 1000),
      shapeWritesPerSec: Math.round(
        ((txCount * shapeWritesPerTx) / elapsedMs) * 1000
      ),
      msPerTx: +(elapsedMs / txCount).toFixed(3),
    };
  } finally {
    store.close();
    rmSync(dir, { recursive: true, force: true });
  }
}

let lsn = 1000n;
const nextLsn = () => (lsn += 10n);

// Every update carries a fresh payload so each touched shape appends a log entry.
function update(
  relation: RelationInfo,
  id: number,
  tenant: string,
  version: bigint
): WalChange {
  return {
    kind: "update",
    relation,
    oldRow: null,
    keyRow: null,
    newRow: { id: String(id), tenant, payload: `${version}:${payload}` },
    unchangedToastColumns: new Set(),
  };
}

const results = [];

results.push(
  await runScenario(
    `fanout: ${SHAPES} filtered shapes, ${FANOUT} shapes x ${ROWS} rows per tx`,
    async (m) => {
      for (let s = 0; s < SHAPES; s++) {
        await m.getOrCreateShape({
          schema: "public",
          table: "items",
          where: `tenant = 't${s}'`,
          replica: "default",
        });
      }
    },
    (i) => {
      const changes: WalChange[] = [];
      const l = nextLsn();
      for (let f = 0; f < FANOUT; f++) {
        const tenant = (Math.abs(i) * FANOUT + f) % SHAPES;
        for (let r = 0; r < ROWS; r++) {
          changes.push(update(itemsRel, tenant * 1000 + r, `t${tenant}`, l));
        }
      }
      return { xid: Number(l), lsn: l, commitTimestampUs: l, changes };
    },
    TXS,
    FANOUT
  )
);

results.push(
  await runScenario(
    `broadcast: ${BROADCAST} unfiltered shapes, 1 row per tx`,
    async (m) => {
      for (let s = 0; s < BROADCAST; s++) {
        await m.getOrCreateShape({
          schema: "public",
          table: "events",
          columns: s % 2 === 0 ? ["id", "tenant", "payload"] : ["id", "payload"],
          where: `id >= ${-s - 1}`,
          replica: "default",
        });
      }
    },
    (i) => {
      const l = nextLsn();
      return {
        xid: Number(l),
        lsn: l,
        commitTimestampUs: l,
        changes: [update(eventsRel, Math.abs(i) % 500, "t0", l)],
      };
    },
    BROADCAST_TXS,
    BROADCAST
  )
);

if (args.json) {
  console.log(JSON.stringify(results, null, 2));
} else {
  console.table(results);
}
