/**
 * The WAL intake (#98): what is kept of a transaction while it arrives, and what
 * clients see of it afterwards.
 *
 * The claim under test is equivalence. A server that lets unwanted changes go as
 * they arrive, keeps the wanted ones within a memory budget, spills the rest to a
 * file and applies them in small pieces must leave every shape and every live
 * query in exactly the state of a server that holds the whole transaction in
 * memory and applies it in one go. The differential tests drive both with the same
 * random pgoutput stream and compare the stored logs, row states, offsets and query
 * answers after every commit.
 *
 * The remaining tests cover what cannot be equivalent: changes that fit neither in
 * memory nor on disk (the shapes and queries that wanted them are dropped, nothing
 * else is), and shapes or queries that start to exist while a transaction is
 * arriving.
 */
import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import type { ShapeInstance } from "../src/engine/shape-instance.ts";
import {
  WalIntake,
  defaultTxMemoryBytes,
  estimateChangeBytes,
  removeStaleSpillFiles,
  type WalIntakeEvent,
} from "../src/engine/wal-intake.ts";
import { LiveQueryManager } from "../src/live/live-query-manager.ts";
import {
  PgOutputTransactionAssembler,
  type TransactionChangeSink,
} from "../src/pg/ingestor.ts";
import {
  encodePgOutputMessage,
  type PgOutputMessage,
  type TupleColumnValue,
} from "../src/pg/pgoutput.ts";
import type { ShapeLogStore } from "../src/storage/interface.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type {
  RelationInfo,
  RowData,
  ShapeDefinition,
  SnapshotProvider,
  WalChange,
} from "../src/types.ts";
import { Rng } from "./fuzz/prng.ts";

const SEED = Number(process.env.FUZZ_SEED ?? 98);
const SCALE = Math.max(1, Number(process.env.FUZZ_SCALE ?? 1));

function rel(oid: number, table: string, cols: Array<[string, string, number]>): RelationInfo {
  return {
    oid,
    schema: "public",
    table,
    replicaIdentity: "f",
    columns: cols.map(([name, typeName, typeOid], idx) => ({
      name,
      typeOid,
      typeName,
      typeMod: -1,
      isKey: idx === 0,
      ...(idx === 0 ? { pkIndex: 0 } : {}),
    })),
  };
}

const itemsRel = rel(9101, "items", [
  ["id", "int4", 23],
  ["tenant", "text", 25],
  ["n", "int4", 23],
  ["val", "text", 25],
]);
const otherRel = rel(9102, "other", [
  ["id", "int4", 23],
  ["label", "text", 25],
]);
/** A table no shape and no query reads. */
const ghostRel = rel(9103, "ghost", [
  ["id", "int4", 23],
  ["blob", "text", 25],
]);
const RELATIONS = [itemsRel, otherRel, ghostRel];
const byTable = new Map(RELATIONS.map((r) => [r.table, r]));

const SHAPE_DEFS: ShapeDefinition[] = [
  { schema: "public", table: "items", replica: "default" },
  { schema: "public", table: "items", where: "tenant = 'a'", replica: "default" },
  { schema: "public", table: "items", where: "tenant = 'b'", replica: "full" },
  { schema: "public", table: "items", where: "n > 50", replica: "default" },
  { schema: "public", table: "items", where: "tenant = 'a' AND n < 20", replica: "default" },
  { schema: "public", table: "items", where: "val LIKE 'x%'", columns: ["id", "val"], replica: "default" },
  { schema: "public", table: "items", where: "tenant IN ('c', 'd') OR n = 7", replica: "full" },
  { schema: "public", table: "other", replica: "default" },
  { schema: "public", table: "other", where: "label = 'keep'", replica: "default" },
];

function emptySnapshots(withCatalog: boolean): SnapshotProvider {
  const provider: SnapshotProvider = {
    async queryTableSnapshot(def) {
      return { relation: byTable.get(def.table)!, lsn: 10n, rows: [] };
    },
  };
  if (withCatalog) {
    provider.getRelationInfo = async (_schema, table) => byTable.get(table) ?? null;
  }
  return provider;
}

// ---------------------------------------------------------------------------
// A random pgoutput stream over the three tables, with a model of their rows so
// that updates and deletes carry the true old row (replica identity FULL).
// ---------------------------------------------------------------------------

function tuple(relation: RelationInfo, row: Record<string, string | null>): TupleColumnValue[] {
  return relation.columns.map((col) => {
    const value = row[col.name];
    return value === null || value === undefined
      ? { kind: "null" as const }
      : { kind: "text" as const, value };
  });
}

class Workload {
  private readonly rows = new Map<string, Map<number, Record<string, string | null>>>(
    RELATIONS.map((r) => [r.table, new Map()])
  );
  private nextId = 1;
  private lsn = 100n;
  private xid = 500;
  private readonly rng: Rng;

  constructor(seed: number) {
    this.rng = new Rng(seed);
  }

  private randomRow(relation: RelationInfo, id: number): Record<string, string | null> {
    const rng = this.rng;
    if (relation === itemsRel) {
      return {
        id: String(id),
        tenant: rng.pick(["a", "a", "b", "c", "d", "e", "z"]),
        n: rng.bool(0.1) ? null : String(rng.int(0, 100)),
        val: rng.pick(["x1", "xyz", "y", "plain", ""]) + (rng.bool(0.2) ? "é\"\\\n" : ""),
      };
    }
    if (relation === otherRel) {
      return { id: String(id), label: rng.pick(["keep", "drop", "keep", null]) };
    }
    return { id: String(id), blob: "g".repeat(rng.int(0, 40)) };
  }

  /** One transaction: Begin, `size` row changes (now and then a TRUNCATE), Commit. */
  transaction(size: number, tables?: RelationInfo[]): PgOutputMessage[] {
    const rng = this.rng;
    this.lsn += 10n;
    this.xid += 1;
    const out: PgOutputMessage[] = [
      { tag: "begin", finalLsn: this.lsn, commitTimestampUs: this.lsn, xid: this.xid },
    ];
    for (let i = 0; i < size; i++) {
      const relation =
        tables !== undefined
          ? rng.pick(tables)
          : rng.pick([itemsRel, itemsRel, itemsRel, itemsRel, otherRel, ghostRel]);
      const table = this.rows.get(relation.table)!;
      const roll = rng.next();
      if (roll < 0.012 && tables === undefined) {
        table.clear();
        out.push({
          tag: "truncate",
          relationOids: [relation.oid],
          cascade: false,
          restartIdentity: false,
        } as PgOutputMessage);
        continue;
      }
      const existing = [...table.keys()];
      if (roll < 0.45 || existing.length === 0) {
        const id = this.nextId++;
        const row = this.randomRow(relation, id);
        table.set(id, row);
        out.push({ tag: "insert", relationOid: relation.oid, newTuple: tuple(relation, row) });
      } else if (roll < 0.82) {
        // Recently written rows are changed again more often, so one transaction
        // often inserts, updates and deletes the same row.
        const id = rng.bool(0.6)
          ? existing[existing.length - 1 - rng.int(0, Math.min(5, existing.length - 1))]!
          : rng.pick(existing);
        const oldRow = table.get(id)!;
        const newRow = { ...this.randomRow(relation, id) };
        if (rng.bool(0.3)) {
          // Keep some columns, so a row can stay in a shape while it changes.
          newRow[relation.columns[1]!.name] = oldRow[relation.columns[1]!.name]!;
        }
        table.set(id, newRow);
        out.push({
          tag: "update",
          relationOid: relation.oid,
          oldTupleType: "O",
          oldTuple: tuple(relation, oldRow),
          newTuple: tuple(relation, newRow),
        });
      } else {
        const id = rng.pick(existing);
        const oldRow = table.get(id)!;
        table.delete(id);
        out.push({
          tag: "delete",
          relationOid: relation.oid,
          oldTupleType: "O",
          oldTuple: tuple(relation, oldRow),
        });
      }
    }
    out.push({
      tag: "commit",
      flags: 0,
      commitLsn: this.lsn,
      endLsn: this.lsn,
      commitTimestampUs: this.lsn,
    });
    return out;
  }

  get lastLsn(): bigint {
    return this.lsn;
  }

  rowCount(table: string): number {
    return this.rows.get(table)!.size;
  }
}

// ---------------------------------------------------------------------------
// The two servers under comparison
// ---------------------------------------------------------------------------

interface ShapeArm {
  store: ShapeLogStore;
  manager: ShapeManager;
  shapes: ShapeInstance[];
  assembler: PgOutputTransactionAssembler;
  intake: WalIntake | null;
  events: WalIntakeEvent[];
  totals: { dropped: number; spilled: number; received: number };
  close(): void;
}

interface IntakeConfig {
  maxMemoryBytes: number;
  maxSpillBytes?: number;
  chunkChanges: number;
  applyChunkChanges: number;
}

async function shapeArm(opts: {
  dir: string;
  name: string;
  sqlite: boolean;
  withCatalog?: boolean;
  /** Absent: the whole transaction in memory, applied in one piece (as before #98). */
  intake?: IntakeConfig;
  defs?: ShapeDefinition[];
}): Promise<ShapeArm> {
  const store: ShapeLogStore = opts.sqlite
    ? new SqliteShapeLogStore(path.join(opts.dir, `${opts.name}.sqlite`))
    : new MemoryShapeLogStore();
  const manager = new ShapeManager({
    store,
    snapshotProvider: emptySnapshots(opts.withCatalog ?? true),
    autoCompactThreshold: 0,
    applyChunkChanges: opts.intake ? opts.intake.applyChunkChanges : 1_000_000_000,
  });
  const shapes: ShapeInstance[] = [];
  for (const def of opts.defs ?? SHAPE_DEFS) {
    shapes.push(await manager.getOrCreateShape(def));
  }
  const events: WalIntakeEvent[] = [];
  const totals = { dropped: 0, spilled: 0, received: 0 };
  let intake: WalIntake | null = null;
  let assembler: PgOutputTransactionAssembler;
  if (opts.intake) {
    const spillDirectory = path.join(opts.dir, `${opts.name}-spill`);
    intake = new WalIntake({
      shapes: manager,
      maxMemoryBytes: opts.intake.maxMemoryBytes,
      maxSpillBytes: opts.intake.maxSpillBytes,
      chunkChanges: opts.intake.chunkChanges,
      spillDirectory,
      onEvent: (event) => events.push(event),
    });
    const theIntake = intake;
    assembler = new PgOutputTransactionAssembler({
      onBegin: (xid) => theIntake.begin(xid),
      onTransaction: async (tx) => {
        assert.equal(tx.changes.length, 0, "the assembler must not keep changes it handed to a sink");
        await theIntake.commit(tx);
        const stats = theIntake.lastStats!;
        totals.dropped += stats.dropped;
        totals.spilled += stats.shapeChangesSpilled;
        totals.received += stats.received;
      },
    });
  } else {
    assembler = new PgOutputTransactionAssembler({
      onTransaction: (tx) => manager.applyTransaction(tx),
    });
  }
  for (const relation of RELATIONS) assembler.seedRelation(relation);
  return {
    store,
    manager,
    shapes,
    assembler,
    intake,
    events,
    totals,
    close: () => store.close?.(),
  };
}

async function feed(arm: { assembler: PgOutputTransactionAssembler }, messages: PgOutputMessage[]): Promise<void> {
  for (const message of messages) {
    await arm.assembler.pushBinaryFrame(encodePgOutputMessage(message));
  }
}

/**
 * Everything a client could ever be served from a shape, and its row states.
 *
 * `ShapeInstance.lastSeenLsn` is left out on purpose: it moves when a transaction
 * is routed to the shape, also when none of its changes passes the filter, and a
 * change that is let go at the intake is not routed. Clients are never sent it on
 * its own: responses carry the larger of it and the manager's position, which
 * moves with every commit (checked separately below).
 */
function dumpShape(store: ShapeLogStore, shape: ShapeInstance): unknown {
  if (shape.isInvalidated) return "invalidated";
  return {
    offset: shape.currentOffset,
    entries: store.readAfter(shape.handle, "-1", 1_000_000_000).entries,
    rows: [...store.getAllRowStates(shape.handle)].sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0)),
  };
}

function withDir<T>(fn: (dir: string) => Promise<T>): Promise<T> {
  const dir = mkdtempSync(path.join(tmpdir(), "electric-ts-intake-"));
  return fn(dir).finally(() => rmSync(dir, { recursive: true, force: true }));
}

describe("WAL intake for shapes: same result as holding the whole transaction", () => {
  // With a shape that reads the whole table every change on it is kept, and the
  // per-shape decisions are never the reason a change is let go. So some runs
  // leave the unfiltered shapes out.
  const ALL = SHAPE_DEFS.map((_, i) => i);
  const FILTERED = [1, 2, 3, 4, 5, 6, 8];
  const NOT_INDEXED = [3, 5, 6];
  const INDEXED = [1, 2, 8];
  const configs: Array<{ name: string; sqlite: boolean; withCatalog: boolean; shapes: number[]; intake: IntakeConfig }> = [
    {
      name: "everything in memory, applied one change per piece (memory store)",
      sqlite: false,
      withCatalog: true,
      shapes: ALL,
      intake: { maxMemoryBytes: 1 << 30, chunkChanges: 1000, applyChunkChanges: 1 },
    },
    {
      name: "filters the router cannot index: everything in memory, three changes per piece (SQLite)",
      sqlite: true,
      withCatalog: false,
      shapes: NOT_INDEXED,
      intake: { maxMemoryBytes: 1 << 30, chunkChanges: 1000, applyChunkChanges: 3 },
    },
    {
      name: "filtered shapes only: all but the first change spilled, read back two at a time (SQLite)",
      sqlite: true,
      withCatalog: true,
      shapes: FILTERED,
      intake: { maxMemoryBytes: 1, chunkChanges: 2, applyChunkChanges: 1000 },
    },
    {
      name: "about half spilled, read back seven at a time (SQLite)",
      sqlite: true,
      withCatalog: true,
      shapes: ALL,
      intake: { maxMemoryBytes: 4_000, chunkChanges: 7, applyChunkChanges: 5 },
    },
    {
      name: "equality filters only: all but the first change spilled, one per piece (memory store)",
      sqlite: false,
      withCatalog: false,
      shapes: INDEXED,
      intake: { maxMemoryBytes: 1, chunkChanges: 1, applyChunkChanges: 1 },
    },
  ];

  for (const [index, config] of configs.entries()) {
    it(config.name, async () => {
      await withDir(async (dir) => {
        const defs = config.shapes.map((i) => SHAPE_DEFS[i]!);
        const reference = await shapeArm({ dir, name: "ref", sqlite: config.sqlite, withCatalog: config.withCatalog, defs });
        const subject = await shapeArm({ dir, name: "sub", sqlite: config.sqlite, withCatalog: config.withCatalog, defs, intake: config.intake });
        try {
          const workload = new Workload(SEED + index);
          const sizes = new Rng(SEED * 7 + index);
          const transactions = 70 * SCALE;
          let compared = 0;
          for (let t = 0; t < transactions; t++) {
            const size = sizes.bool(0.15) ? sizes.int(60, 160) : sizes.int(0, 25);
            const messages = workload.transaction(size);
            await feed(reference, messages);
            await feed(subject, messages);
            for (let s = 0; s < defs.length; s++) {
              const expected = dumpShape(reference.store, reference.shapes[s]!);
              assert.deepEqual(
                dumpShape(subject.store, subject.shapes[s]!),
                expected,
                `seed ${SEED + index}, transaction ${t} (${size} changes), shape ${JSON.stringify(defs[s])}`
              );
              if (expected === "invalidated") {
                // A TRUNCATE replaces the shapes on its table (409). The table is
                // empty right after it, which is what the new snapshot returns.
                reference.shapes[s] = await reference.manager.getOrCreateShape(defs[s]!);
                subject.shapes[s] = await subject.manager.getOrCreateShape(defs[s]!);
              } else {
                compared++;
              }
            }
            assert.equal(subject.store.getLastAppliedLsn(), workload.lastLsn);
            assert.equal(reference.store.getLastAppliedLsn(), workload.lastLsn);
            assert.equal(
              subject.manager.getGlobalLastSeenLsnString(0n),
              reference.manager.getGlobalLastSeenLsnString(0n),
              "the position clients are told (global_last_seen_lsn)"
            );
          }
          // The run must have exercised what it claims to.
          assert.ok(compared > transactions * defs.length * 0.75, `only ${compared} live shape states were compared`);
          assert.ok(subject.totals.dropped > transactions, `only ${subject.totals.dropped} changes were let go`);
          assert.ok(subject.totals.dropped < subject.totals.received);
          if (config.intake.maxMemoryBytes < 1_000_000) {
            assert.ok(subject.totals.spilled > transactions, `only ${subject.totals.spilled} changes were spilled`);
            assert.ok(subject.events.some((e) => e.kind === "spill-started"));
          } else {
            assert.equal(subject.totals.spilled, 0);
          }
          assert.equal(subject.events.filter((e) => e.kind === "shapes-lost").length, 0);
          assert.deepEqual(readdirSync(dir).filter((n) => n.endsWith("-spill")).flatMap((n) => readdirSync(path.join(dir, n))), [], "no spill file is left behind");
        } finally {
          reference.close();
          subject.close();
        }
      });
    });
  }

  it("skips the rows of a table nobody reads before decoding them", async () => {
    await withDir(async (dir) => {
      const arm = await shapeArm({ dir, name: "skip", sqlite: false, intake: { maxMemoryBytes: 1 << 30, chunkChanges: 1000, applyChunkChanges: 1000 } });
      const seen: string[] = [];
      const inner = arm.intake!;
      const assembler = new PgOutputTransactionAssembler({
        onBegin: (xid) => {
          const sink = inner.begin(xid);
          const spy: TransactionChangeSink = {
            wantsRelation: (r) => sink.wantsRelation!(r),
            push: (change, wireBytes) => {
              seen.push(change.kind === "truncate" ? "truncate" : change.relation.table);
              assert.ok(wireBytes > 0, "a change decoded from a frame carries its wire size");
              sink.push(change, wireBytes);
            },
          };
          return spy;
        },
        onTransaction: (tx) => inner.commit(tx),
      });
      for (const relation of RELATIONS) assembler.seedRelation(relation);
      const workload = new Workload(SEED);
      await feed({ assembler }, workload.transaction(300));
      assert.ok(seen.length > 100);
      assert.equal(seen.includes("ghost"), false, "ghost rows reached the decoder");
      assert.ok(inner.lastStats!.dropped >= 300 - seen.length);
      assert.equal(inner.lastStats!.received, 300);
      arm.close();
    });
  });
});

describe("WAL intake for shapes: changes that fit neither in memory nor on disk", () => {
  const DEFS: ShapeDefinition[] = [
    { schema: "public", table: "items", replica: "default" },
    { schema: "public", table: "items", where: "tenant = 'a'", replica: "default" },
    { schema: "public", table: "items", where: "tenant = 'b'", replica: "default" },
    { schema: "public", table: "items", where: "n > 1000", replica: "default" },
    { schema: "public", table: "other", replica: "default" },
  ];

  function bulk(lsn: bigint, xid: number, count: number, firstId: number): PgOutputMessage[] {
    const out: PgOutputMessage[] = [{ tag: "begin", finalLsn: lsn, commitTimestampUs: lsn, xid }];
    // Two rows every shape can keep, then many for tenant 'a' only.
    out.push({ tag: "insert", relationOid: otherRel.oid, newTuple: tuple(otherRel, { id: String(firstId), label: "keep" }) });
    out.push({ tag: "insert", relationOid: itemsRel.oid, newTuple: tuple(itemsRel, { id: String(firstId), tenant: "b", n: "1", val: "first" }) });
    for (let i = 1; i <= count; i++) {
      out.push({
        tag: "insert",
        relationOid: itemsRel.oid,
        newTuple: tuple(itemsRel, { id: String(firstId + i), tenant: "a", n: String(i % 50), val: "bulk" }),
      });
    }
    out.push({ tag: "insert", relationOid: otherRel.oid, newTuple: tuple(otherRel, { id: String(firstId + 1), label: "late" }) });
    out.push({ tag: "commit", flags: 0, commitLsn: lsn, endLsn: lsn, commitTimestampUs: lsn });
    return out;
  }

  for (const variant of [
    { name: "spilling turned off", maxSpillBytes: 0, maxMemoryBytes: 2_000 },
    { name: "spill file reaches its cap", maxSpillBytes: 3_000, maxMemoryBytes: 2_000 },
  ]) {
    it(`${variant.name}: only the shapes that wanted the lost changes are dropped`, async () => {
      await withDir(async (dir) => {
        const reference = await shapeArm({ dir, name: "ref", sqlite: true, defs: DEFS });
        const subject = await shapeArm({
          dir,
          name: "sub",
          sqlite: true,
          defs: DEFS,
          intake: { ...variant, chunkChanges: 5, applyChunkChanges: 4 },
        });
        try {
          const big = bulk(200n, 900, 400, 1);
          await feed(reference, big);
          await feed(subject, big);

          const [all, tenantA, tenantB, highN, other] = subject.shapes as [ShapeInstance, ShapeInstance, ShapeInstance, ShapeInstance, ShapeInstance];
          assert.equal(all.isInvalidated, true, "the unfiltered shape wanted the lost rows");
          assert.equal(tenantA.isInvalidated, true, "the tenant 'a' shape wanted the lost rows");
          assert.ok(all.nextHandleAfterInvalidation, "a dropped shape tells its clients where to go (409)");
          assert.equal(tenantB.isInvalidated, false);
          assert.equal(highN.isInvalidated, false);
          // `other` got one row before memory ran out and one after: it wanted a
          // change that could not be kept, so it is dropped too.
          assert.equal(other.isInvalidated, true);
          for (const idx of [2, 3]) {
            assert.deepEqual(dumpShape(subject.store, subject.shapes[idx]!), dumpShape(reference.store, reference.shapes[idx]!));
          }
          assert.equal(subject.store.getLastAppliedLsn(), 200n, "the position moves past the transaction, so Postgres does not send it again");
          const lost = subject.events.filter((e) => e.kind === "shapes-lost");
          assert.equal(lost.length, 1);
          assert.equal(subject.intake!.lastStats!.shapesLost, 3);

          // Later transactions reach the shapes that are left, and new shapes work.
          const again = await subject.manager.getOrCreateShape(DEFS[1]!);
          assert.notEqual(again.handle, tenantA.handle);
          const small: PgOutputMessage[] = [
            { tag: "begin", finalLsn: 300n, commitTimestampUs: 300n, xid: 901 },
            { tag: "insert", relationOid: itemsRel.oid, newTuple: tuple(itemsRel, { id: "5000", tenant: "b", n: "2000", val: "after" }) },
            { tag: "insert", relationOid: itemsRel.oid, newTuple: tuple(itemsRel, { id: "5001", tenant: "a", n: "1", val: "after" }) },
            { tag: "commit", flags: 0, commitLsn: 300n, endLsn: 300n, commitTimestampUs: 300n },
          ];
          await feed(reference, small);
          await feed(subject, small);
          for (const idx of [2, 3]) {
            assert.deepEqual(dumpShape(subject.store, subject.shapes[idx]!), dumpShape(reference.store, reference.shapes[idx]!));
          }
          assert.equal(subject.store.readAfter(again.handle, "-1", 100).entries.length, 1);
          const spillDir = path.join(dir, "sub-spill");
          assert.deepEqual(existsSync(spillDir) ? readdirSync(spillDir) : [], []);
        } finally {
          reference.close();
          subject.close();
        }
      });
    });
  }

  it("a TRUNCATE in a transaction whose changes were lost still empties the shapes that are left", async () => {
    await withDir(async (dir) => {
      const subject = await shapeArm({ dir, name: "sub", sqlite: true, defs: DEFS, intake: { maxMemoryBytes: 2_000, maxSpillBytes: 0, chunkChanges: 5, applyChunkChanges: 4 } });
      try {
        await feed(subject, [
          { tag: "begin", finalLsn: 150n, commitTimestampUs: 150n, xid: 800 },
          { tag: "insert", relationOid: itemsRel.oid, newTuple: tuple(itemsRel, { id: "1", tenant: "b", n: "5", val: "b row" }) },
          { tag: "commit", flags: 0, commitLsn: 150n, endLsn: 150n, commitTimestampUs: 150n },
        ]);
        const tenantB = subject.shapes[2]!;
        assert.equal(subject.store.getAllRowStates(tenantB.handle).size, 1);
        const messages = bulk(200n, 900, 200, 10);
        messages.splice(messages.length - 1, 0, {
          tag: "truncate",
          relationOids: [itemsRel.oid],
          cascade: false,
          restartIdentity: false,
        } as PgOutputMessage);
        await feed(subject, messages);
        // A truncated shape is replaced (409), as it is for a transaction of any size.
        assert.equal(tenantB.isInvalidated, true);
        assert.equal(subject.store.getLastAppliedLsn(), 200n);
      } finally {
        subject.close();
      }
    });
  });

  it("a TRUNCATE that was already in the spill file is still applied when the file is given up", async () => {
    await withDir(async (dir) => {
      const subject = await shapeArm({ dir, name: "sub", sqlite: true, defs: DEFS, intake: { maxMemoryBytes: 2_000, maxSpillBytes: 3_000, chunkChanges: 5, applyChunkChanges: 4 } });
      try {
        await feed(subject, [
          { tag: "begin", finalLsn: 150n, commitTimestampUs: 150n, xid: 800 },
          { tag: "insert", relationOid: otherRel.oid, newTuple: tuple(otherRel, { id: "1", label: "old" }) },
          { tag: "commit", flags: 0, commitLsn: 150n, endLsn: 150n, commitTimestampUs: 150n },
        ]);
        const [, , tenantB, , other] = subject.shapes as [ShapeInstance, ShapeInstance, ShapeInstance, ShapeInstance, ShapeInstance];
        assert.equal(subject.store.getAllRowStates(other.handle).size, 1);

        // Inserts on `items` fill the memory budget and start the spill file, the
        // TRUNCATE of `other` goes into the file, and more inserts on `items` take
        // the file past its cap. No other change of this transaction is on `other`.
        const insert = (id: number): PgOutputMessage => ({
          tag: "insert",
          relationOid: itemsRel.oid,
          newTuple: tuple(itemsRel, { id: String(id), tenant: "a", n: "1", val: "bulk" }),
        });
        const messages: PgOutputMessage[] = [{ tag: "begin", finalLsn: 200n, commitTimestampUs: 200n, xid: 900 }];
        let truncateAt = -1;
        for (let i = 0; i < 400; i++) {
          messages.push(insert(100 + i));
        }
        // Find where the spill starts by feeding a copy of the head of the transaction.
        const probe = await shapeArm({ dir, name: "probe", sqlite: true, defs: DEFS, intake: { maxMemoryBytes: 2_000, maxSpillBytes: 3_000, chunkChanges: 5, applyChunkChanges: 4 } });
        try {
          for (let i = 0; i < messages.length; i++) {
            await feed(probe, [messages[i]!]);
            if (probe.events.some((e) => e.kind === "spill-started")) {
              truncateAt = i + 1;
              break;
            }
          }
        } finally {
          probe.intake!.discard();
          probe.close();
        }
        assert.ok(truncateAt > 0, "the probe never started to spill");
        messages.splice(truncateAt, 0, {
          tag: "truncate",
          relationOids: [otherRel.oid],
          cascade: false,
          restartIdentity: false,
        } as PgOutputMessage);
        messages.push({ tag: "commit", flags: 0, commitLsn: 200n, endLsn: 200n, commitTimestampUs: 200n });
        await feed(subject, messages);

        const kinds = subject.events.map((e) => e.kind);
        assert.ok(kinds.indexOf("spill-started") >= 0 && kinds.indexOf("shapes-lost") > kinds.indexOf("spill-started"), `expected a spill that was given up, got ${kinds.join(", ")}`);
        assert.equal(other.isInvalidated, true, "the shape on the truncated table must not keep its old rows");
        assert.equal(tenantB.isInvalidated, false, "a shape that wanted nothing of the transaction is left alone");
        assert.equal(subject.store.getLastAppliedLsn(), 200n);
      } finally {
        subject.close();
      }
    });
  });
});

describe("WAL intake for shapes: a shape created while a transaction is arriving", () => {
  it("waits for the commit when the transaction has already let changes on its table go", async () => {
    await withDir(async (dir) => {
      const subject = await shapeArm({
        dir,
        name: "sub",
        sqlite: false,
        withCatalog: true,
        defs: [{ schema: "public", table: "items", where: "tenant = 'a'", replica: "default" }],
        intake: { maxMemoryBytes: 1 << 30, chunkChanges: 100, applyChunkChanges: 100 },
      });
      const order: string[] = [];
      // First half of a transaction: a row for tenant 'z', which nothing reads yet.
      await feed(subject, [
        { tag: "begin", finalLsn: 200n, commitTimestampUs: 200n, xid: 700 },
        { tag: "insert", relationOid: itemsRel.oid, newTuple: tuple(itemsRel, { id: "1", tenant: "z", n: "1", val: "early" }) },
      ]);
      // A shape on another table is not held up. (Its tables are known because the
      // catalog was read for its filter; a shape whose tables are not known in
      // advance waits whenever the transaction has let anything go.)
      const otherShape = await subject.manager.getOrCreateShape({ schema: "public", table: "other", where: "label = 'keep'", replica: "default" });
      assert.equal(otherShape.isInitialized, true);

      const creating = subject.manager
        .getOrCreateShape({ schema: "public", table: "items", where: "tenant = 'z'", replica: "default" })
        .then((shape) => {
          order.push("created");
          return shape;
        });
      await new Promise((resolve) => setTimeout(resolve, 30));
      assert.equal(order.length, 0, "the shape must not exist before the transaction is applied");

      await feed(subject, [
        { tag: "insert", relationOid: itemsRel.oid, newTuple: tuple(itemsRel, { id: "2", tenant: "z", n: "2", val: "late" }) },
        { tag: "commit", flags: 0, commitLsn: 200n, endLsn: 200n, commitTimestampUs: 200n },
      ]);
      order.push("committed");
      const zShape = await creating;
      assert.deepEqual(order, ["committed", "created"]);
      // Its snapshot is taken after the commit, so it has both rows or neither from
      // the log, never the second one alone.
      const entries = subject.store.readAfter(zShape.handle, "-1", 100).entries;
      assert.equal(entries.length, 0, "the half-seen transaction must not be replayed onto the new shape");

      // The next transaction reaches it like any other shape.
      await feed(subject, [
        { tag: "begin", finalLsn: 300n, commitTimestampUs: 300n, xid: 701 },
        { tag: "insert", relationOid: itemsRel.oid, newTuple: tuple(itemsRel, { id: "3", tenant: "z", n: "3", val: "next" }) },
        { tag: "commit", flags: 0, commitLsn: 300n, endLsn: 300n, commitTimestampUs: 300n },
      ]);
      assert.equal(subject.store.readAfter(zShape.handle, "-1", 100).entries.length, 1);
      subject.close();
    });
  });

  it("is released when the stream ends before the commit", async () => {
    await withDir(async (dir) => {
      const subject = await shapeArm({
        dir,
        name: "sub",
        sqlite: false,
        withCatalog: false,
        defs: [{ schema: "public", table: "items", where: "tenant = 'a'", replica: "default" }],
        intake: { maxMemoryBytes: 1 << 30, chunkChanges: 100, applyChunkChanges: 100 },
      });
      await feed(subject, [
        { tag: "begin", finalLsn: 200n, commitTimestampUs: 200n, xid: 700 },
        { tag: "insert", relationOid: itemsRel.oid, newTuple: tuple(itemsRel, { id: "1", tenant: "z", n: "1", val: "early" }) },
      ]);
      let created = false;
      const creating = subject.manager
        .getOrCreateShape({ schema: "public", table: "items", where: "tenant = 'z'", replica: "default" })
        .then((shape) => {
          created = true;
          return shape;
        });
      await new Promise((resolve) => setTimeout(resolve, 20));
      assert.equal(created, false);
      subject.intake!.discard();
      const shape = await creating;
      assert.equal(shape.isInitialized, true);
      subject.close();
    });
  });

  it("takes its snapshot again when a spilled transaction commits during the snapshot and the snapshot does not have it", async () => {
    await withDir(async (dir) => {
      let snapshots = 0;
      let releaseFirst!: () => void;
      const firstHeld = new Promise<void>((resolve) => (releaseFirst = resolve));
      const provider: SnapshotProvider = {
        async getRelationInfo(_schema, table) {
          return byTable.get(table) ?? null;
        },
        async queryTableSnapshot(def) {
          snapshots++;
          if (def.where === "tenant = 'late'" && snapshots === 2) {
            // Taken before the big transaction (lsn 200) was visible.
            await firstHeld;
            return { relation: itemsRel, lsn: 150n, rows: [] };
          }
          if (def.where === "tenant = 'late'") {
            return {
              relation: itemsRel,
              lsn: 250n,
              rows: [{ id: "7", tenant: "late", n: "1", val: "from snapshot" }],
            };
          }
          return { relation: byTable.get(def.table)!, lsn: 10n, rows: [] };
        },
      };
      const store = new SqliteShapeLogStore(path.join(dir, "retry.sqlite"));
      const manager = new ShapeManager({ store, snapshotProvider: provider, autoCompactThreshold: 0, applyChunkChanges: 3 });
      await manager.getOrCreateShape({ schema: "public", table: "items", replica: "default" });
      const intake = new WalIntake({ shapes: manager, maxMemoryBytes: 1, chunkChanges: 2, spillDirectory: path.join(dir, "spill") });
      const assembler = new PgOutputTransactionAssembler({
        onBegin: (xid) => intake.begin(xid),
        onTransaction: (tx) => intake.commit(tx),
      });
      for (const relation of RELATIONS) assembler.seedRelation(relation);

      const creating = manager.getOrCreateShape({ schema: "public", table: "items", where: "tenant = 'late'", replica: "default" });
      await new Promise((resolve) => setTimeout(resolve, 20));
      assert.equal(snapshots, 2, "the new shape's snapshot is in flight");

      const messages: PgOutputMessage[] = [{ tag: "begin", finalLsn: 200n, commitTimestampUs: 200n, xid: 710 }];
      for (let i = 1; i <= 20; i++) {
        messages.push({ tag: "insert", relationOid: itemsRel.oid, newTuple: tuple(itemsRel, { id: String(i), tenant: i === 7 ? "late" : "a", n: "1", val: "v" }) });
      }
      messages.push({ tag: "commit", flags: 0, commitLsn: 200n, endLsn: 200n, commitTimestampUs: 200n });
      await feed({ assembler }, messages);
      assert.ok(intake.lastStats!.shapeChangesSpilled > 0);

      releaseFirst();
      const shape = await creating;
      assert.equal(snapshots, 3, "the snapshot that missed the spilled transaction was taken again");
      assert.deepEqual([...store.getAllRowStates(shape.handle).values()].map((r) => r.val), ["from snapshot"]);
      store.close();
    });
  });
});

describe("WAL intake for shapes: a spilled transaction is still one store transaction", () => {
  const spilled: IntakeConfig = { maxMemoryBytes: 1, chunkChanges: 3, applyChunkChanges: 2 };

  it("opens one write transaction however many pieces the changes come in", async () => {
    await withDir(async (dir) => {
      const subject = await shapeArm({ dir, name: "sub", sqlite: true, intake: spilled });
      try {
        const stmts = (subject.store as unknown as { stmts: Record<string, { run: () => unknown }> }).stmts;
        let begins = 0;
        const origBegin = stmts.beginImmediate!.run.bind(stmts.beginImmediate);
        stmts.beginImmediate!.run = () => {
          begins++;
          return origBegin();
        };
        await feed(subject, new Workload(SEED + 60).transaction(120, [itemsRel, otherRel]));
        assert.ok(subject.intake!.lastStats!.shapeChangesSpilled > 50);
        assert.equal(begins, 1, "the pieces of one commit must share one write transaction");
      } finally {
        subject.close();
      }
    });
  });

  it("stores nothing of it when the commit fails part-way, and takes the resend", async () => {
    await withDir(async (dir) => {
      const dbFile = path.join(dir, "sub.sqlite");
      const subject = await shapeArm({ dir, name: "sub", sqlite: true, intake: spilled });
      const workload = new Workload(SEED + 61);
      const first = workload.transaction(30, [itemsRel, otherRel]);
      await feed(subject, first);
      const positionBefore = subject.store.getLastAppliedLsn();
      const entriesBefore = subject.shapes.map((shape) => subject.store.getEntryCount(shape.handle));

      // The last write of the commit (the replication position) fails once, after
      // every piece has been written inside the store transaction.
      const store = subject.store;
      const realSet = store.setLastAppliedLsn.bind(store);
      let failures = 0;
      store.setLastAppliedLsn = (lsn: bigint) => {
        if (failures === 0) {
          failures++;
          throw new Error("disk says no");
        }
        realSet(lsn);
      };
      const second = workload.transaction(90, [itemsRel]);
      await assert.rejects(feed(subject, second), /disk says no/);
      // What the replication loop does when the stream fails.
      subject.intake!.discard();

      assert.equal(store.getLastAppliedLsn(), positionBefore, "the position did not move");
      for (const [idx, shape] of subject.shapes.entries()) {
        if (SHAPE_DEFS[idx]!.table === "other") {
          // Not touched by the failed commit: as before.
          assert.equal(shape.isInvalidated, false);
          assert.equal(store.getEntryCount(shape.handle), entriesBefore[idx]);
        }
      }
      // The touched shapes changed in memory and are replaced (409), as on a
      // failed commit of any size. Nothing of the commit is on disk: a second
      // process opening the file sees the position and logs from before it.
      assert.ok(subject.shapes.some((shape) => shape.isInvalidated));
      subject.close();
      const reopened = new SqliteShapeLogStore(dbFile);
      assert.equal(reopened.getLastAppliedLsn(), positionBefore);
      const manager = new ShapeManager({ store: reopened, snapshotProvider: emptySnapshots(true), autoCompactThreshold: 0, applyChunkChanges: 2 });
      const intake = new WalIntake({ shapes: manager, maxMemoryBytes: 1, chunkChanges: 3, spillDirectory: path.join(dir, "spill2") });
      const assembler = new PgOutputTransactionAssembler({ onBegin: (xid) => intake.begin(xid), onTransaction: (tx) => intake.commit(tx) });
      for (const relation of RELATIONS) assembler.seedRelation(relation);
      // The replaced shapes are gone from the file; a client asks for one again.
      assert.deepEqual(reopened.listHandles().length, SHAPE_DEFS.filter((d) => d.table === "other").length);
      const items = await manager.getOrCreateShape(SHAPE_DEFS[0]!);
      // Postgres sends the commit again; this time it is stored.
      await feed({ assembler }, second);
      assert.ok(reopened.getEntryCount(items.handle) > 0);
      assert.equal(reopened.getLastAppliedLsn(), workload.lastLsn);
      assert.ok(intake.lastStats!.shapeChangesSpilled > 0);
      reopened.close();
    });
  });
});

describe("WAL intake: bookkeeping", () => {
  it("forgets a transaction whose commit never came, and its spill file", async () => {
    await withDir(async (dir) => {
      const subject = await shapeArm({ dir, name: "sub", sqlite: true, intake: { maxMemoryBytes: 1, chunkChanges: 2, applyChunkChanges: 2 } });
      const reference = await shapeArm({ dir, name: "ref", sqlite: true });
      try {
        const workload = new Workload(SEED + 50);
        const first = workload.transaction(40);
        // The connection drops before the commit ...
        await feed(subject, first.slice(0, 30));
        subject.intake!.discard();
        assert.deepEqual(readdirSync(path.join(dir, "sub-spill")), []);
        // ... and Postgres sends the transaction again from the start.
        await feed(subject, first);
        await feed(reference, first);
        for (let s = 0; s < SHAPE_DEFS.length; s++) {
          assert.deepEqual(dumpShape(subject.store, subject.shapes[s]!), dumpShape(reference.store, reference.shapes[s]!));
        }
        // A second Begin without a commit in between does the same.
        const second = workload.transaction(25);
        await feed(subject, second.slice(0, 10));
        await feed(subject, second);
        await feed(reference, second);
        for (let s = 0; s < SHAPE_DEFS.length; s++) {
          assert.deepEqual(dumpShape(subject.store, subject.shapes[s]!), dumpShape(reference.store, reference.shapes[s]!));
        }
      } finally {
        subject.close();
        reference.close();
      }
    });
  });

  it("removes spill files a previous process left behind, and nothing else", async () => {
    await withDir(async (dir) => {
      const fs = await import("node:fs");
      fs.writeFileSync(path.join(dir, "electric-tx-123-abc.spill"), "x");
      fs.writeFileSync(path.join(dir, "shapes.sqlite"), "x");
      fs.writeFileSync(path.join(dir, "electric-tx-notes.txt"), "x");
      assert.equal(removeStaleSpillFiles(dir), 1);
      assert.deepEqual(readdirSync(dir).sort(), ["electric-tx-notes.txt", "shapes.sqlite"]);
      assert.equal(removeStaleSpillFiles(path.join(dir, "missing")), 0);
    });
  });

  it("sizes the default memory budget from the heap limit", () => {
    const MiB = 1024 * 1024;
    assert.equal(defaultTxMemoryBytes(64 * MiB), 8 * MiB);
    assert.equal(defaultTxMemoryBytes(256 * MiB), 16 * MiB);
    assert.equal(defaultTxMemoryBytes(4096 * MiB), 64 * MiB);
    assert.equal(defaultTxMemoryBytes(0), 32 * MiB);
    const insert: WalChange = { kind: "insert", relation: itemsRel, newRow: { id: "1", tenant: "a", n: "1", val: "x".repeat(100) } };
    assert.ok(estimateChangeBytes(insert, 150) >= 150);
    assert.ok(estimateChangeBytes(insert, 0) >= 100);
  });
});

// ---------------------------------------------------------------------------
// Live queries
// ---------------------------------------------------------------------------

const postsRel = rel(9201, "posts", [
  ["id", "int4", 23],
  ["org_id", "int4", 23],
  ["title", "text", 25],
  ["views", "int4", 23],
]);
const commentsRel = rel(9202, "comments", [
  ["id", "int4", 23],
  ["post_id", "int4", 23],
  ["points", "int4", 23],
]);
const auditRel = rel(9203, "audit", [
  ["id", "int4", 23],
  ["note", "text", 25],
]);
const LIVE_RELATIONS = [postsRel, commentsRel, auditRel];
const liveByTable = new Map(LIVE_RELATIONS.map((r) => [r.table, r]));

const QUERIES: Array<{ sql: string; params?: unknown[] }> = [
  { sql: "SELECT id, title, views FROM posts WHERE org_id = $1", params: [1] },
  { sql: "SELECT id, title, views FROM posts WHERE org_id = $1", params: [2] },
  { sql: "SELECT id, title FROM posts WHERE views >= $1", params: [50] },
  { sql: "SELECT org_id, count(*) AS n, sum(views) AS total FROM posts GROUP BY org_id" },
  {
    sql: "SELECT c.id, c.points, p.title FROM comments c JOIN posts p ON p.id = c.post_id WHERE p.org_id = $1",
    params: [1],
  },
  { sql: "SELECT id, points FROM comments WHERE post_id = $1", params: [3] },
];

function liveSnapshots(): SnapshotProvider {
  return {
    async getRelationInfo(_schema, table) {
      return liveByTable.get(table) ?? null;
    },
    async queryTableSnapshot(def) {
      return { relation: liveByTable.get(def.table)!, lsn: 10n, rows: [] };
    },
  };
}

class LiveWorkload {
  private readonly posts = new Map<number, Record<string, string | null>>();
  private readonly comments = new Map<number, Record<string, string | null>>();
  private nextId = 1;
  private lsn = 100n;
  private xid = 100;
  private readonly rng: Rng;

  constructor(seed: number) {
    this.rng = new Rng(seed);
  }

  transaction(size: number, only?: "audit"): PgOutputMessage[] {
    const rng = this.rng;
    this.lsn += 10n;
    this.xid++;
    const out: PgOutputMessage[] = [{ tag: "begin", finalLsn: this.lsn, commitTimestampUs: this.lsn, xid: this.xid }];
    for (let i = 0; i < size; i++) {
      const roll = rng.next();
      if (only === "audit" || roll < 0.15) {
        out.push({ tag: "insert", relationOid: auditRel.oid, newTuple: tuple(auditRel, { id: String(this.nextId++), note: "n".repeat(rng.int(1, 30)) }) });
        continue;
      }
      const onPosts = roll < 0.65 || this.posts.size === 0;
      const table = onPosts ? this.posts : this.comments;
      const relation = onPosts ? postsRel : commentsRel;
      const make = (id: number): Record<string, string | null> =>
        onPosts
          ? { id: String(id), org_id: String(rng.int(1, 5)), title: rng.pick(["a", "b", "c"]) + id, views: String(rng.int(0, 100)) }
          : { id: String(id), post_id: String(rng.pick([...this.posts.keys(), 3])), points: String(rng.int(0, 9)) };
      const existing = [...table.keys()];
      const op = rng.next();
      if (op < 0.5 || existing.length === 0) {
        const id = this.nextId++;
        const row = make(id);
        table.set(id, row);
        out.push({ tag: "insert", relationOid: relation.oid, newTuple: tuple(relation, row) });
      } else if (op < 0.85) {
        const id = rng.pick(existing);
        const oldRow = table.get(id)!;
        const newRow = make(id);
        table.set(id, newRow);
        out.push({ tag: "update", relationOid: relation.oid, oldTupleType: "O", oldTuple: tuple(relation, oldRow), newTuple: tuple(relation, newRow) });
      } else {
        const id = rng.pick(existing);
        const oldRow = table.get(id)!;
        table.delete(id);
        out.push({ tag: "delete", relationOid: relation.oid, oldTupleType: "O", oldTuple: tuple(relation, oldRow) });
      }
    }
    out.push({ tag: "commit", flags: 0, commitLsn: this.lsn, endLsn: this.lsn, commitTimestampUs: this.lsn });
    return out;
  }
}

/** A shape consumer that reads nothing: the live tests look at live queries only. */
const noShapes = {
  beginTransactionIntake() {},
  endTransactionIntake() {},
  wantsRelation: () => false,
  wantsChange: () => false,
  applyTransaction() {},
};

async function liveArm(maxMemoryBytes: number | null) {
  const store = new MemoryShapeLogStore();
  const manager = new LiveQueryManager({ store, snapshotProvider: liveSnapshots() });
  const instances = [];
  for (const query of QUERIES) {
    instances.push((await manager.getOrCreateQuery(query)).instance);
  }
  const events: WalIntakeEvent[] = [];
  let intake: WalIntake | null = null;
  let assembler: PgOutputTransactionAssembler;
  if (maxMemoryBytes !== null) {
    intake = new WalIntake({ shapes: noShapes, liveQueries: manager, maxMemoryBytes, onEvent: (e) => events.push(e) });
    const theIntake = intake;
    assembler = new PgOutputTransactionAssembler({
      onBegin: (xid) => theIntake.begin(xid),
      onTransaction: (tx) => theIntake.commit(tx),
    });
  } else {
    assembler = new PgOutputTransactionAssembler({ onTransaction: (tx) => manager.applyTransaction(tx) });
  }
  for (const relation of LIVE_RELATIONS) assembler.seedRelation(relation);
  return { store, manager, instances, assembler, intake, events };
}

function answer(instance: { isInvalidated(): boolean; getCurrentOrderedRows(): RowData[] }): unknown {
  if (instance.isInvalidated()) return "invalidated";
  return instance
    .getCurrentOrderedRows()
    .map((row) => JSON.stringify(row))
    .sort();
}

describe("WAL intake for live queries", () => {
  it("gives every query the same answer as applying the whole transaction", async () => {
    const reference = await liveArm(null);
    const subject = await liveArm(1 << 30);
    const workload = new LiveWorkload(SEED + 200);
    const sizes = new Rng(SEED + 201);
    let dropped = 0;
    let kept = 0;
    for (let t = 0; t < 80 * SCALE; t++) {
      const size = sizes.int(0, 30);
      const messages = workload.transaction(size);
      await feed(reference, messages);
      await feed(subject, messages);
      dropped += subject.intake!.lastStats!.dropped;
      kept += subject.intake!.lastStats!.liveChanges;
      for (let q = 0; q < QUERIES.length; q++) {
        assert.deepEqual(
          answer(subject.instances[q]!),
          answer(reference.instances[q]!),
          `seed ${SEED + 200}, transaction ${t}, query ${QUERIES[q]!.sql}`
        );
      }
    }
    for (const instance of reference.instances) assert.equal(instance.isInvalidated(), false);
    assert.ok(dropped > 80, `only ${dropped} changes were let go`);
    assert.ok(kept > 400, `only ${kept} changes were kept`);
    assert.ok(reference.instances.some((i) => i.getCurrentOrderedRows().length > 3));
  });

  it("drops only the queries that wanted a transaction too large for memory", async () => {
    const reference = await liveArm(null);
    const subject = await liveArm(3_000);

    // A large transaction on a table no query reads costs nothing and loses nothing.
    const audit = new LiveWorkload(SEED + 300).transaction(400, "audit");
    await feed(reference, audit);
    await feed(subject, audit);
    assert.equal(subject.intake!.lastStats!.dropped, 400);
    assert.equal(subject.events.length, 0);
    for (const instance of subject.instances) assert.equal(instance.isInvalidated(), false);

    // 200 posts for org 2, and one comment on post 3.
    const big: PgOutputMessage[] = [{ tag: "begin", finalLsn: 5000n, commitTimestampUs: 5000n, xid: 9000 }];
    big.push({ tag: "insert", relationOid: commentsRel.oid, newTuple: tuple(commentsRel, { id: "1", post_id: "3", points: "4" }) });
    for (let i = 1; i <= 200; i++) {
      big.push({ tag: "insert", relationOid: postsRel.oid, newTuple: tuple(postsRel, { id: String(1000 + i), org_id: "2", title: "bulk" + i, views: "1" }) });
    }
    big.push({ tag: "commit", flags: 0, commitLsn: 5000n, endLsn: 5000n, commitTimestampUs: 5000n });
    await feed(reference, big);
    await feed(subject, big);

    assert.equal(subject.intake!.lastStats!.liveQueriesLost, true);
    assert.equal(subject.events.filter((e) => e.kind === "live-queries-lost").length, 1);
    const state = subject.instances.map((i) => i.isInvalidated());
    // org 1 filter: its partition was not touched.
    assert.equal(state[0], false, "the org 1 query did not want any of the rows");
    assert.equal(state[1], true, "the org 2 query wanted the bulk rows");
    assert.equal(state[2], true, "the views filter reads every post");
    assert.equal(state[3], true, "the aggregate reads every post");
    assert.deepEqual(answer(subject.instances[0]!), answer(reference.instances[0]!));

    // What is left keeps working, and a dropped query can be asked for again.
    const after: PgOutputMessage[] = [
      { tag: "begin", finalLsn: 6000n, commitTimestampUs: 6000n, xid: 9001 },
      { tag: "insert", relationOid: postsRel.oid, newTuple: tuple(postsRel, { id: "7", org_id: "1", title: "after", views: "9" }) },
      { tag: "commit", flags: 0, commitLsn: 6000n, endLsn: 6000n, commitTimestampUs: 6000n },
    ];
    await feed(reference, after);
    await feed(subject, after);
    assert.deepEqual(answer(subject.instances[0]!), answer(reference.instances[0]!));
    assert.equal((answer(subject.instances[0]!) as string[]).length, 1);
    const again = await subject.manager.getOrCreateQuery(QUERIES[1]!);
    assert.equal(again.instance.isInvalidated(), false);
    assert.notEqual(again.instance.handle, subject.instances[1]!.handle);
  });
});
