/**
 * WAL intake (#98): a transaction's changes are routed while they arrive, so that
 * changes nothing reads are never held, and a transaction that needs more memory
 * than the budget costs the shapes and queries that read it instead of the process.
 *
 * Each test drives the real `PgOutputTransactionAssembler` with encoded pgoutput
 * frames. Most of them run two engines side by side on the same stream: a
 * reference that is handed each whole transaction at its commit, as before, and
 * a subject that receives it through the intake.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import v8 from "node:v8";
import {
  WalIntake,
  defaultTxMemoryBytes,
  processHeapLimitBytes,
} from "../src/engine/wal-intake.ts";
import {
  LiveQueryManager,
  SnapshotWalBufferOverflowError,
} from "../src/live/live-query-manager.ts";
import type { LiveQueryInstance } from "../src/live/live-query-instance.ts";
import {
  PgOutputTransactionAssembler,
  type TransactionChangeSink,
} from "../src/pg/ingestor.ts";
import {
  encodePgOutputMessage,
  type PgOutputMessage,
  type TupleColumnValue,
} from "../src/pg/pgoutput.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type {
  RelationInfo,
  RowData,
  ShapeDefinition,
  SnapshotProvider,
} from "../src/types.ts";
import { Rng } from "./fuzz/prng.ts";

const SEED = Number(process.env.FUZZ_SEED ?? 98);
const SCALE = Math.max(1, Number(process.env.FUZZ_SCALE ?? 1));

type Row = Record<string, string | null>;

function rel(
  oid: number,
  table: string,
  cols: Array<[string, string, number]>,
  extra: Partial<RelationInfo> = {}
): RelationInfo {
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
      notNull: true,
      ...(idx === 0 ? { pkIndex: 0 } : {}),
    })),
    ...extra,
  };
}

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
/** A table no shape and no query reads. */
const auditRel = rel(9203, "audit", [
  ["id", "int4", 23],
  ["note", "text", 25],
]);
const EVENT_COLS: Array<[string, string, number]> = [
  ["id", "int4", 23],
  ["kind", "text", 25],
];
/** A partitioned table; its rows arrive as changes to the partition. */
const eventsRel = rel(9204, "events", EVENT_COLS, {
  relkind: "p",
  children: [{ schema: "public", table: "events_2026", oid: 9205 }],
});
const eventsPartRel = rel(9205, "events_2026", EVENT_COLS, {
  relkind: "r",
  parent: { schema: "public", table: "events", oid: 9204 },
});
const RELATIONS = [postsRel, commentsRel, auditRel, eventsRel, eventsPartRel];

interface Reader {
  name: string;
  shape?: ShapeDefinition;
  sql?: string;
  params?: unknown[];
}

const READERS: Reader[] = [
  { name: "shape posts", shape: { schema: "public", table: "posts", replica: "default" } },
  { name: "shape posts org 1", shape: { schema: "public", table: "posts", where: "org_id = 1", replica: "default" } },
  { name: "shape posts org 2 full", shape: { schema: "public", table: "posts", where: "org_id = 2", replica: "full" } },
  { name: "shape posts views > 50", shape: { schema: "public", table: "posts", where: "views > 50", replica: "default" } },
  { name: "shape posts title", shape: { schema: "public", table: "posts", where: "title LIKE 'a%'", columns: ["id", "title"], replica: "default" } },
  { name: "shape posts org $1 = 3", shape: { schema: "public", table: "posts", where: "org_id = $1", params: { "1": "3" }, replica: "default" } },
  { name: "shape comments", shape: { schema: "public", table: "comments", replica: "default" } },
  { name: "shape events", shape: { schema: "public", table: "events", replica: "default" } },
  { name: "shape events kind x", shape: { schema: "public", table: "events", where: "kind = 'x'", replica: "full" } },
  {
    name: "shape posts with good comments",
    shape: { schema: "public", table: "posts", where: "id IN (SELECT post_id FROM comments WHERE points > 6)", replica: "default" },
  },
  { name: "query posts org 1", sql: "SELECT id, title, views FROM posts WHERE org_id = $1", params: [1] },
  { name: "query posts org 2", sql: "SELECT id, title, views FROM posts WHERE org_id = $1", params: [2] },
  { name: "query posts views", sql: "SELECT id, title FROM posts WHERE views >= $1", params: [50] },
  { name: "query posts per org", sql: "SELECT org_id, count(*) AS n, sum(views) AS total FROM posts GROUP BY org_id" },
  {
    name: "query join org 1",
    sql: "SELECT c.id, c.points, p.title FROM comments c JOIN posts p ON p.id = c.post_id WHERE p.org_id = $1",
    params: [1],
  },
  { name: "query comments of post 3", sql: "SELECT id, points FROM comments WHERE post_id = $1", params: [3] },
  { name: "query events per kind", sql: "SELECT kind, count(*) AS n FROM events GROUP BY kind" },
];

function tuple(relation: RelationInfo, row: Row): TupleColumnValue[] {
  return relation.columns.map((col) => {
    const value = row[col.name];
    return value === null || value === undefined
      ? { kind: "null" as const }
      : { kind: "text" as const, value };
  });
}

/**
 * The rows of every table as Postgres has them, and a random stream of
 * transactions over them. Updates and deletes carry the true old row (replica
 * identity FULL). Snapshots are served from the same rows.
 */
class Database {
  readonly rows = new Map<string, Map<number, Row>>(
    [postsRel, commentsRel, auditRel, eventsRel].map((r) => [r.table, new Map()])
  );
  private nextId = 1;
  lsn = 100n;
  xid = 100;
  private readonly rng: Rng;
  /** Set to hold every snapshot until released. */
  gate: Promise<void> | null = null;
  /** Leaves the partitions of `events` out of the catalog answers. */
  hidePartitions = false;
  /** The position a snapshot reports, when it is not the latest commit. */
  snapshotLsn: bigint | null = null;

  constructor(seed: number) {
    this.rng = new Rng(seed);
  }

  begin(): PgOutputMessage {
    this.lsn += 10n;
    this.xid++;
    return { tag: "begin", finalLsn: this.lsn, commitTimestampUs: this.lsn, xid: this.xid };
  }

  commit(): PgOutputMessage {
    return { tag: "commit", flags: 0, commitLsn: this.lsn, endLsn: this.lsn, commitTimestampUs: this.lsn };
  }

  insert(table: "posts" | "comments" | "audit" | "events", values: Partial<Row> = {}): PgOutputMessage {
    const id = this.nextId++;
    const row = { ...this.make(table, id), ...values } as Row;
    this.rows.get(table)!.set(id, row);
    const relation = this.wireRelation(table);
    return { tag: "insert", relationOid: relation.oid, newTuple: tuple(relation, row) };
  }

  truncate(table: "posts" | "comments"): PgOutputMessage {
    this.rows.get(table)!.clear();
    return {
      tag: "truncate",
      relationOids: [this.wireRelation(table).oid],
      options: 0,
      cascade: false,
      restartIdentity: false,
    };
  }

  private wireRelation(table: string): RelationInfo {
    return table === "posts" ? postsRel : table === "comments" ? commentsRel : table === "audit" ? auditRel : eventsPartRel;
  }

  private make(table: string, id: number): Row {
    const rng = this.rng;
    if (table === "posts") {
      return { id: String(id), org_id: String(rng.int(1, 5)), title: rng.pick(["a", "b", "c"]) + id, views: String(rng.int(0, 100)) };
    }
    if (table === "comments") {
      const posts = [...this.rows.get("posts")!.keys()];
      return { id: String(id), post_id: String(rng.pick([...posts, 3])), points: String(rng.int(0, 9)) };
    }
    if (table === "events") return { id: String(id), kind: rng.pick(["x", "y", "z"]) };
    return { id: String(id), note: "n".repeat(rng.int(1, 30)) };
  }

  /** One random change. */
  change(): PgOutputMessage {
    const rng = this.rng;
    const roll = rng.next();
    const table = roll < 0.12 ? "audit" : roll < 0.55 ? "posts" : roll < 0.8 ? "comments" : "events";
    const rows = this.rows.get(table)!;
    const existing = [...rows.keys()];
    const op = rng.next();
    if (table === "audit" || op < 0.5 || existing.length === 0) return this.insert(table);
    const relation = this.wireRelation(table);
    const id = rng.pick(existing);
    const oldRow = rows.get(id)!;
    if (op < 0.85) {
      const newRow = this.make(table, id);
      rows.set(id, newRow);
      return { tag: "update", relationOid: relation.oid, oldTupleType: "O", oldTuple: tuple(relation, oldRow), newTuple: tuple(relation, newRow) };
    }
    rows.delete(id);
    return { tag: "delete", relationOid: relation.oid, oldTupleType: "O", oldTuple: tuple(relation, oldRow) };
  }

  transaction(size: number): PgOutputMessage[] {
    const out = [this.begin()];
    for (let i = 0; i < size; i++) out.push(this.change());
    out.push(this.commit());
    return out;
  }

  snapshots(): SnapshotProvider {
    const typed = (table: string): RowData[] => {
      const relation = RELATIONS.find((r) => r.table === table)!;
      return [...this.rows.get(table)!.values()].map((row) => {
        const out: RowData = {};
        for (const col of relation.columns) {
          const value = row[col.name];
          out[col.name] = value === null || value === undefined ? null : col.typeName === "int4" ? Number(value) : value;
        }
        return out;
      });
    };
    const catalog = (table: string): RelationInfo | null => {
      const relation = RELATIONS.find((r) => r.table === table) ?? null;
      if (relation === eventsRel && this.hidePartitions) {
        return { ...relation, relkind: "r", children: undefined };
      }
      return relation;
    };
    return {
      getRelationInfo: async (_schema, table) => catalog(table),
      queryTableSnapshot: async (def) => {
        if (this.gate) await this.gate;
        // Read after the wait: a snapshot has what was committed when it ran.
        return {
          relation: catalog(def.table)!,
          lsn: this.snapshotLsn ?? this.lsn,
          rows: typed(def.table),
        };
      },
    };
  }
}

interface Arm {
  store: SqliteShapeLogStore;
  manager: LiveQueryManager;
  assembler: PgOutputTransactionAssembler;
  intake: WalIntake | null;
  readers: Map<string, LiveQueryInstance>;
  /** Changes the assembler decoded and handed to the intake. */
  decoded: { count: number };
  close(): void;
}

async function open(reader: Reader, manager: LiveQueryManager): Promise<LiveQueryInstance> {
  const result = reader.shape
    ? await manager.getOrCreateShape(reader.shape)
    : await manager.getOrCreateQuery({ sql: reader.sql!, params: reader.params });
  return result.instance;
}

async function arm(
  db: Database,
  maxMemoryBytes: number | null,
  readers: Reader[] = READERS,
  managerOptions: Partial<ConstructorParameters<typeof LiveQueryManager>[0]> = {}
): Promise<Arm> {
  const store = new SqliteShapeLogStore(":memory:");
  const manager = new LiveQueryManager({ store, snapshotProvider: db.snapshots(), ...managerOptions });
  const opened = new Map<string, LiveQueryInstance>();
  for (const reader of readers) opened.set(reader.name, await open(reader, manager));
  const decoded = { count: 0 };
  let intake: WalIntake | null = null;
  let assembler: PgOutputTransactionAssembler;
  if (maxMemoryBytes !== null) {
    const theIntake = (intake = new WalIntake({ consumer: manager, maxMemoryBytes }));
    assembler = new PgOutputTransactionAssembler({
      turnBudgetMs: 0,
      onBegin: (xid) => {
        const sink = theIntake.begin(xid);
        const counting: TransactionChangeSink = {
          wantsRelation: (relation) => sink.wantsRelation!(relation),
          push: (change, wireBytes) => {
            decoded.count++;
            sink.push(change, wireBytes);
          },
          maxValueBytes: sink.maxValueBytes,
          unreadable: (relation, value) => sink.unreadable!(relation, value),
        };
        return counting;
      },
      onTransaction: (tx) => theIntake.commit(tx),
    });
  } else {
    assembler = new PgOutputTransactionAssembler({
      turnBudgetMs: 0,
      onTransaction: (tx) => manager.applyTransaction(tx),
    });
  }
  manager.attachAssembler(assembler);
  for (const relation of RELATIONS) assembler.seedRelation(relation);
  return {
    store,
    manager,
    assembler,
    intake,
    readers: opened,
    decoded,
    close: () => {
      manager.close();
      store.close();
    },
  };
}

async function feed(target: Arm, messages: PgOutputMessage[]): Promise<void> {
  for (const message of messages) {
    await target.assembler.pushBinaryFrame(encodePgOutputMessage(message));
  }
}

/** Everything a client could be served from a reader: its rows and its whole log. */
function dump(target: Arm, name: string): unknown {
  const instance = target.readers.get(name)!;
  if (instance.isInvalidated()) return "dropped";
  return {
    rows: instance
      .getCurrentOrderedRows()
      .map((row) => JSON.stringify(row))
      .sort(),
    log: target.store.readAfter(instance.handle, "-1", 1_000_000_000).entries,
  };
}

/** The rows alone, with every value as text: a snapshot and the WAL type them differently. */
function rowsOf(target: Arm, name: string): string[] {
  return target.readers
    .get(name)!
    .getCurrentOrderedRows()
    .map((row) =>
      JSON.stringify(
        Object.fromEntries(
          Object.entries(row).map(([key, value]) => [key, value === null ? null : String(value)])
        )
      )
    )
    .sort();
}

function assertSame(subject: Arm, reference: Arm, names: Iterable<string>, context: string): void {
  for (const name of names) {
    assert.deepEqual(dump(subject, name), dump(reference, name), `${context}, ${name}`);
  }
}

const NAMES = READERS.map((r) => r.name);

describe("WAL intake: same result as holding the whole transaction", () => {
  it("gives every shape and query the same rows and the same log", async () => {
    const db = new Database(SEED);
    const reference = await arm(db, null);
    const subject = await arm(db, 1 << 30);
    try {
      const sizes = new Rng(SEED + 1);
      let unwanted = 0;
      let applied = 0;
      for (let t = 0; t < 120 * SCALE; t++) {
        const size = t % 40 === 39 ? 400 : sizes.int(0, 30);
        const messages = db.transaction(size);
        await feed(reference, messages);
        await feed(subject, messages);
        const stats = subject.intake!.lastStats!;
        assert.equal(stats.received, size);
        assert.equal(stats.overflowed, false);
        unwanted += stats.unwanted;
        applied += stats.applied;
        assertSame(subject, reference, NAMES, `seed ${SEED}, transaction ${t}`);
        assert.equal(subject.store.getLastAppliedLsn(), reference.store.getLastAppliedLsn());
      }
      for (const name of NAMES) assert.notEqual(dump(reference, name), "dropped", name);
      assert.ok(unwanted > 100, `only ${unwanted} changes were let go`);
      assert.ok(applied > 1000, `only ${applied} changes were applied`);
      assert.ok(reference.readers.get("shape posts")!.getCurrentOrderedRows().length > 10);
      assert.ok(reference.readers.get("shape events")!.getCurrentOrderedRows().length > 5);
    } finally {
      reference.close();
      subject.close();
    }
  });

  it("keeps only the changes that fall into a filtered reader's partition", async () => {
    const db = new Database(SEED + 10);
    const only = READERS.filter((r) => ["shape posts org 1", "query posts org 2", "shape events kind x"].includes(r.name));
    const names = only.map((r) => r.name);
    const reference = await arm(db, null, only);
    const subject = await arm(db, 1 << 30, only);
    try {
      const messages = [db.begin()];
      for (let i = 0; i < 3000; i++) {
        messages.push(db.insert("posts", { org_id: String(1 + (i % 300)) }));
        messages.push(db.insert("comments"));
      }
      messages.push(db.commit());
      await feed(reference, messages);
      await feed(subject, messages);
      const stats = subject.intake!.lastStats!;
      assert.equal(stats.received, 6000);
      // 10 posts each for org 1 and org 2; no comment row was even decoded.
      assert.equal(stats.applied, 20);
      assert.equal(subject.decoded.count, 3000);
      assertSame(subject, reference, names, "partitioned readers");
      assert.equal(subject.readers.get("shape posts org 1")!.getCurrentOrderedRows().length, 10);
    } finally {
      reference.close();
      subject.close();
    }
  });
});

describe("WAL intake: a transaction nothing reads", () => {
  it("holds nothing of it and does not decode its rows", async () => {
    const db = new Database(SEED + 20);
    const subject = await arm(
      db,
      64 * 1024,
      READERS.filter((r) => r.name === "shape comments" || r.name === "query comments of post 3")
    );
    try {
      const messages = [db.begin()];
      for (let i = 0; i < 50_000; i++) messages.push(db.insert(i % 2 ? "audit" : "posts"));
      messages.push(db.commit());
      const before = subject.store.getLastAppliedLsn();
      await feed(subject, messages);
      const stats = subject.intake!.lastStats!;
      assert.equal(stats.received, 50_000);
      assert.equal(stats.unwanted, 50_000);
      assert.equal(stats.applied, 0);
      assert.equal(stats.keptBytes, 0);
      assert.equal(stats.overflowed, false);
      assert.equal(subject.decoded.count, 0);
      // The position still moves past it, so Postgres does not send it again.
      assert.ok(subject.store.getLastAppliedLsn() > before);
      assert.equal(subject.store.getLastAppliedLsn(), db.lsn);
      for (const instance of subject.readers.values()) assert.equal(instance.isInvalidated(), false);
    } finally {
      subject.close();
    }
  });
});

describe("WAL intake: more wanted changes than fit in memory", () => {
  it("drops the readers that wanted them, keeps the others exact, and moves on", async () => {
    const db = new Database(SEED + 30);
    const reference = await arm(db, null);
    const subject = await arm(db, 20_000);
    try {
      for (let t = 0; t < 10; t++) {
        const messages = db.transaction(20);
        await feed(reference, messages);
        await feed(subject, messages);
      }
      assertSame(subject, reference, NAMES, "before the large transaction");

      // 2,000 posts for org 1 and org 4: far more than 20 kB.
      const large = [db.begin(), db.insert("comments", { post_id: "999999", points: "1" })];
      for (let i = 0; i < 2000; i++) large.push(db.insert("posts", { org_id: i % 2 ? "1" : "4", views: "10", title: "b" + i }));
      large.push(db.commit());
      await feed(reference, large);
      await feed(subject, large);

      const stats = subject.intake!.lastStats!;
      assert.equal(stats.overflowed, true);
      assert.ok(stats.keptBytes <= 20_000, `held ${stats.keptBytes} bytes`);
      assert.ok(stats.wantedButLost >= 2000);
      assert.equal(subject.store.getLastAppliedLsn(), db.lsn);

      // Readers of posts that are not limited to another org, and readers of
      // comments (one of their changes was among those given up).
      const gone = [
        "shape posts",
        "shape posts org 1",
        "shape posts views > 50",
        "shape posts title",
        "shape comments",
        "shape posts with good comments",
        "query posts org 1",
        "query posts views",
        "query posts per org",
        "query join org 1",
      ];
      // Limited to an org or a post the transaction did not touch, or on another table.
      const kept = NAMES.filter((n) => !gone.includes(n));
      assert.deepEqual(kept.sort(), [
        "query comments of post 3",
        "query events per kind",
        "query posts org 2",
        "shape events",
        "shape events kind x",
        "shape posts org $1 = 3",
        "shape posts org 2 full",
      ]);
      for (const name of gone) {
        const instance = subject.readers.get(name)!;
        assert.equal(instance.isInvalidated(), true, name);
        assert.equal(subject.manager.getByHandle(instance.handle), undefined, name);
        assert.equal(subject.store.getShapeMeta(instance.handle), null, name);
      }
      assert.equal(stats.queriesDropped, gone.length);
      assertSame(subject, reference, kept, "after the large transaction");
      for (const name of gone) assert.notEqual(dump(reference, name), "dropped", name);

      // A client that asks again gets a new copy that contains the transaction.
      for (const name of gone) {
        const reader = READERS.find((r) => r.name === name)!;
        const fresh = await open(reader, subject.manager);
        subject.readers.set(name, fresh);
        assert.deepEqual(rowsOf(subject, name), rowsOf(reference, name), `${name} loaded again`);
      }
      for (let t = 0; t < 20; t++) {
        const messages = db.transaction(15);
        await feed(reference, messages);
        await feed(subject, messages);
        assert.equal(subject.intake!.lastStats!.overflowed, false);
        assertSame(subject, reference, kept, `transaction ${t} after`);
        for (const name of gone) {
          assert.deepEqual(rowsOf(subject, name), rowsOf(reference, name), `${name}, transaction ${t} after`);
        }
      }
    } finally {
      reference.close();
      subject.close();
    }
  });

  for (const where of ["before", "after"] as const) {
    it(`still applies a TRUNCATE that came ${where} the budget ran out`, async () => {
      const db = new Database(SEED + 40);
      const names = ["shape comments", "query comments of post 3", "shape posts org 2 full", "query events per kind"];
      const only = READERS.filter((r) => names.includes(r.name) || r.name === "shape posts");
      const reference = await arm(db, null, only);
      const subject = await arm(db, 100_000, only);
      try {
        const warm = [db.begin()];
        for (let i = 0; i < 30; i++) warm.push(db.insert("comments", { post_id: "3" }), db.insert("posts"), db.insert("events"));
        warm.push(db.commit());
        await feed(reference, warm);
        await feed(subject, warm);
        assert.equal(subject.intake!.lastStats!.overflowed, false);
        assert.equal(subject.readers.get("query comments of post 3")!.getCurrentOrderedRows().length, 30);

        const large = [db.begin()];
        if (where === "before") large.push(db.truncate("comments"));
        for (let i = 0; i < 2000; i++) large.push(db.insert("posts", { org_id: "1" }));
        if (where === "after") large.push(db.truncate("comments"));
        large.push(db.commit());
        await feed(reference, large);
        await feed(subject, large);

        assert.equal(subject.intake!.lastStats!.overflowed, true);
        assert.equal(dump(subject, "shape posts"), "dropped");
        // Whatever a TRUNCATE does to a reader, it does the same in both.
        assertSame(subject, reference, names, `truncate ${where}`);
        assert.equal(dump(reference, "shape comments"), "dropped");
        assert.deepEqual((dump(subject, "query comments of post 3") as { rows: string[] }).rows, []);
      } finally {
        reference.close();
        subject.close();
      }
    });
  }

  it("marks a hibernated reader to be rebuilt instead of dropping it", async () => {
    const db = new Database(SEED + 50);
    const only = READERS.filter((r) => r.name === "shape posts" || r.name === "shape comments");
    const subject = await arm(db, 20_000, only, { maxActiveQueries: 1 });
    try {
      const posts = subject.readers.get("shape posts")!;
      assert.equal(posts.isHibernated(), true, "the older shape was put to sleep");
      assert.equal(posts.isDirtyWhileHibernated(), false);

      const large = [db.begin()];
      for (let i = 0; i < 2000; i++) large.push(db.insert("posts"));
      large.push(db.commit());
      await feed(subject, large);
      assert.equal(subject.intake!.lastStats!.overflowed, true);
      assert.equal(subject.intake!.lastStats!.queriesDropped, 0);
      assert.equal(posts.isInvalidated(), false);
      assert.equal(posts.isDirtyWhileHibernated(), true);

      // Same handle when it wakes, with the transaction's rows.
      const woken = await open(only.find((r) => r.name === "shape posts")!, subject.manager);
      assert.equal(woken, posts);
      assert.equal(woken.isHibernated(), false);
      assert.equal(woken.getCurrentOrderedRows().length, 2000);
    } finally {
      subject.close();
    }
  });

  it("drops the readers of a partitioned table whose partition was only recognised later", async () => {
    const db = new Database(SEED + 60);
    db.hidePartitions = true;
    const only = READERS.filter((r) => r.name === "shape events" || r.name === "shape comments");
    const subject = await arm(db, 1 << 30, only);
    try {
      const frames = [db.begin(), db.insert("events"), db.insert("comments")];
      await feed(subject, frames);
      // Nothing was known to read the partition, so its row was let go...
      assert.equal(subject.decoded.count, 1);
      // ...and then the catalog says it belongs to `events`.
      await subject.manager.handleObservedRelation(eventsPartRel);
      await feed(subject, [db.insert("events"), db.commit()]);
      assert.equal(dump(subject, "shape events"), "dropped");
      assert.equal((dump(subject, "shape comments") as { rows: string[] }).rows.length, 1);
    } finally {
      subject.close();
    }
  });
});

describe("WAL intake: a value too large to read (#308)", () => {
  const names = ["shape posts", "shape posts org 1", "query posts per org", "shape comments", "query comments of post 3", "shape events"];
  const only = READERS.filter((r) => names.includes(r.name));
  const BUDGET = 100_000;
  const big = "x".repeat(BUDGET + 1);

  it("skips the change, drops every reader of its table and leaves the rest of the transaction exact", async () => {
    const db = new Database(SEED + 80);
    const reference = await arm(db, null, only);
    const subject = await arm(db, BUDGET, only);
    try {
      const warm = db.transaction(20);
      await feed(reference, warm);
      await feed(subject, warm);
      const frames = [
        db.begin(),
        db.insert("comments"),
        // Org 2: not a row the `org_id = 1` shape would take, but nobody can tell.
        db.insert("posts", { org_id: "2", title: big }),
        db.insert("comments"),
        db.insert("events"),
        db.commit(),
      ];
      await feed(reference, frames);
      const before = subject.decoded.count;
      await feed(subject, frames);
      // The three other changes were decoded; the large one never was.
      assert.equal(subject.decoded.count - before, 3);

      const stats = subject.intake!.lastStats!;
      assert.equal(stats.unreadable, 1);
      assert.deepEqual(stats.unreadableValues, [{ table: "public.posts", column: "title", bytes: BUDGET + 1 }]);
      assert.equal(stats.overflowed, false);
      assert.equal(stats.applied, 3);
      assert.equal(stats.queriesDropped, 3);

      for (const name of ["shape posts", "shape posts org 1", "query posts per org"]) {
        assert.equal(dump(subject, name), "dropped", name);
      }
      const others = ["shape comments", "query comments of post 3", "shape events"];
      assertSame(subject, reference, others, "readers of other tables");

      // The position is past the transaction and later ones flow.
      assert.equal(subject.manager.getGlobalLastSeenLsn(), reference.manager.getGlobalLastSeenLsn());
      for (const reader of only.filter((r) => !others.includes(r.name))) {
        subject.readers.set(reader.name, await open(reader, subject.manager));
      }
      assert.deepEqual(rowsOf(subject, "shape posts"), rowsOf(reference, "shape posts"));

      // Deleting the row is a change that carries the same value (the table sends
      // whole old rows), so it goes the same way.
      const posts = db.rows.get("posts")!;
      const [id, row] = [...posts].find(([, candidate]) => candidate.title === big)!;
      posts.delete(id);
      const removal: PgOutputMessage[] = [
        db.begin(),
        { tag: "delete", relationOid: postsRel.oid, oldTupleType: "O", oldTuple: tuple(postsRel, row) },
        db.commit(),
      ];
      await feed(reference, removal);
      await feed(subject, removal);
      assert.equal(subject.intake!.lastStats!.unreadable, 1);
      assert.equal(subject.readers.get("shape posts")!.isInvalidated(), true);
      for (const reader of only.filter((r) => !others.includes(r.name))) {
        subject.readers.set(reader.name, await open(reader, subject.manager));
      }

      for (let t = 0; t < 10; t++) {
        const later = db.transaction(15);
        await feed(reference, later);
        await feed(subject, later);
        assert.equal(subject.intake!.lastStats!.unreadable, 0);
        assertSame(subject, reference, others, `transaction ${t} after`);
        for (const name of ["shape posts", "shape posts org 1", "query posts per org"]) {
          assert.deepEqual(rowsOf(subject, name), rowsOf(reference, name), `${name}, transaction ${t} after`);
        }
      }
    } finally {
      reference.close();
      subject.close();
    }
  });

  it("gives up the readers of the partitioned parent for a value in a partition", async () => {
    const db = new Database(SEED + 81);
    const subject = await arm(db, BUDGET, only);
    try {
      await feed(subject, [db.begin(), db.insert("events", { kind: big }), db.insert("comments"), db.commit()]);
      assert.equal(subject.intake!.lastStats!.unreadableValues[0]!.table, "public.events_2026");
      assert.equal(dump(subject, "shape events"), "dropped");
      assert.equal(dump(subject, "shape posts") === "dropped", false);
      assert.equal((dump(subject, "shape comments") as { rows: string[] }).rows.length, 1);
    } finally {
      subject.close();
    }
  });

  it("refuses a reader that is created on the table before the commit", async () => {
    const db = new Database(SEED + 82);
    const subject = await arm(db, BUDGET, only.filter((r) => r.name === "shape posts org 1"));
    const postsShape = READERS.find((r) => r.name === "shape posts")!;
    try {
      await feed(subject, [db.begin(), db.insert("posts", { title: big })]);
      await assert.rejects(open(postsShape, subject.manager), SnapshotWalBufferOverflowError);
      await feed(subject, [db.commit()]);
      const created = await open(postsShape, subject.manager);
      assert.equal(created.getCurrentOrderedRows().length, 1);
    } finally {
      subject.close();
    }
  });

  it("does not hold a table nothing reads against anyone", async () => {
    const db = new Database(SEED + 83);
    const subject = await arm(db, BUDGET, only);
    try {
      await feed(subject, [db.begin(), db.insert("audit", { note: big }), db.insert("posts"), db.commit()]);
      const stats = subject.intake!.lastStats!;
      assert.equal(stats.unreadable, 0);
      assert.equal(stats.queriesDropped, 0);
      assert.equal((dump(subject, "shape posts") as { rows: string[] }).rows.length, 1);
    } finally {
      subject.close();
    }
  });

  it("ends the stream with an error that names the table when nothing can step over the change", async () => {
    const seen: PgOutputMessage[] = [];
    const assembler = new PgOutputTransactionAssembler({
      turnBudgetMs: 0,
      onBegin: () => ({ push: () => void seen.push({ tag: "origin" } as unknown as PgOutputMessage), maxValueBytes: 1000 }),
      onTransaction: () => {},
    });
    for (const relation of RELATIONS) assembler.seedRelation(relation);
    const db = new Database(SEED + 84);
    await assembler.pushBinaryFrame(encodePgOutputMessage(db.begin()));
    await assembler.pushBinaryFrame(encodePgOutputMessage(db.insert("posts")));
    assert.equal(seen.length, 1);
    assert.throws(
      () => assembler.pushBinaryFrame(encodePgOutputMessage(db.insert("posts", { title: "y".repeat(1001) }))),
      /A value of 1001 bytes in "public"\."posts" \(column "title"\) is larger than this server can read/
    );
  });
});

describe("WAL intake: a reader created while a transaction is arriving", () => {
  const comments = READERS.filter((r) => r.name === "shape comments");
  const postsShape = READERS.find((r) => r.name === "shape posts")!;

  it("is refused until the commit when the transaction already let changes on its table go", async () => {
    const db = new Database(SEED + 70);
    const subject = await arm(db, 1 << 30, comments);
    try {
      await feed(subject, [db.begin(), db.insert("posts"), db.insert("posts")]);
      await assert.rejects(open(postsShape, subject.manager), (err) => {
        assert.ok(err instanceof SnapshotWalBufferOverflowError);
        assert.equal(err.statusCode, 503);
        return true;
      });
      await feed(subject, [db.insert("posts"), db.commit()]);
      const created = await open(postsShape, subject.manager);
      assert.equal(created.getCurrentOrderedRows().length, 3);
      await feed(subject, db.transaction(0));
      await feed(subject, [db.begin(), db.insert("posts"), db.commit()]);
      assert.equal(created.getCurrentOrderedRows().length, 4);
    } finally {
      subject.close();
    }
  });

  it("is accepted again when the stream ends before the commit", async () => {
    const db = new Database(SEED + 71);
    const subject = await arm(db, 1 << 30, comments);
    try {
      await feed(subject, [db.begin(), db.insert("posts")]);
      await assert.rejects(open(postsShape, subject.manager), SnapshotWalBufferOverflowError);
      subject.intake!.discard();
      assert.equal(subject.intake!.hasOpenTransaction(), false);
      const created = await open(postsShape, subject.manager);
      assert.equal(created.isInvalidated(), false);
    } finally {
      subject.close();
    }
  });

  it("gets the whole transaction when nothing on its table was let go", async () => {
    const db = new Database(SEED + 72);
    const reference = await arm(db, null, [postsShape]);
    const subject = await arm(db, 1 << 30, [postsShape]);
    const late = READERS.find((r) => r.name === "query posts per org")!;
    try {
      const first = [db.begin(), db.insert("posts"), db.insert("posts")];
      await feed(reference, first);
      await feed(subject, first);
      // The snapshot is taken while the commit is not visible to queries yet (#126).
      const rows = db.rows.get("posts")!;
      const hidden = new Map(rows);
      rows.clear();
      db.snapshotLsn = db.lsn - 5n;
      reference.readers.set(late.name, await open(late, reference.manager));
      subject.readers.set(late.name, await open(late, subject.manager));
      db.snapshotLsn = null;
      for (const [id, row] of hidden) rows.set(id, row);
      const rest = [db.insert("posts"), db.commit()];
      await feed(reference, rest);
      await feed(subject, rest);
      assertSame(subject, reference, [postsShape.name, late.name], "created mid-transaction");
      const total = (subject.readers.get(late.name)!.getCurrentOrderedRows() as Array<{ n: number }>).reduce((sum, row) => sum + Number(row.n), 0);
      assert.equal(total, 3);
    } finally {
      reference.close();
      subject.close();
    }
  });

  it("is dropped with the others when the transaction it joined is then given up", async () => {
    const db = new Database(SEED + 74);
    const subject = await arm(db, 100_000, [postsShape]);
    const late = READERS.find((r) => r.name === "shape posts org 2 full")!;
    try {
      // Kept for the unfiltered shape; the filtered one does not exist yet.
      await feed(subject, [db.begin(), db.insert("posts", { org_id: "2" })]);
      // Its snapshot is taken while the commit is not visible to queries yet (#126),
      // so it depends on the transaction's changes, the first of which arrived
      // before it existed.
      const rows = db.rows.get("posts")!;
      const hidden = new Map(rows);
      rows.clear();
      db.snapshotLsn = db.lsn - 5n;
      const created = await open(late, subject.manager);
      db.snapshotLsn = null;
      for (const [id, row] of hidden) rows.set(id, row);
      assert.equal(created.getCurrentOrderedRows().length, 0);
      const rest: PgOutputMessage[] = [];
      for (let i = 0; i < 2000; i++) rest.push(db.insert("posts", { org_id: "1" }));
      rest.push(db.commit());
      await feed(subject, rest);
      assert.equal(subject.intake!.lastStats!.overflowed, true);
      // None of the later rows are in its partition, but it cannot be told from a
      // reader that has the first one, so it goes too.
      assert.equal(created.isInvalidated(), true);
      const again = await open(late, subject.manager);
      assert.equal(again.getCurrentOrderedRows().length, 1);
    } finally {
      subject.close();
    }
  });

  it("fails a snapshot in flight when the transaction on its table is given up", async () => {
    const db = new Database(SEED + 73);
    const subject = await arm(db, 20_000, comments);
    try {
      let release!: () => void;
      db.gate = new Promise<void>((resolve) => (release = resolve));
      const creating = open(postsShape, subject.manager);
      const outcome = creating.then(
        () => "created",
        (err: unknown) => err
      );
      // Let the creation reach its snapshot before the transaction starts.
      await new Promise((resolve) => setTimeout(resolve, 20));
      const large = [db.begin()];
      for (let i = 0; i < 2000; i++) large.push(db.insert("posts"));
      large.push(db.commit());
      await feed(subject, large);
      assert.equal(subject.intake!.lastStats!.overflowed, true);
      db.gate = null;
      release();
      const result = await outcome;
      assert.ok(result instanceof SnapshotWalBufferOverflowError, String(result));
      // The retry starts after the transaction and has its rows.
      const created = await open(postsShape, subject.manager);
      assert.equal(created.getCurrentOrderedRows().length, 2000);
    } finally {
      subject.close();
    }
  });
});

describe("WAL intake: a commit that fails to store", () => {
  it("leaves nothing of it behind and takes the resend", async () => {
    const db = new Database(SEED + 80);
    const reference = await arm(db, null);
    const subject = await arm(db, 1 << 30);
    try {
      const warm = db.transaction(30);
      await feed(reference, warm);
      await feed(subject, warm);

      const messages = db.transaction(60);
      await feed(reference, messages);

      const realTransaction = subject.store.transaction.bind(subject.store);
      let failures = 1;
      subject.store.transaction = ((fn: () => unknown) =>
        realTransaction(() => {
          const result = fn();
          if (failures > 0) {
            failures--;
            throw Object.assign(new Error("database or disk is full"), { errcode: 13 });
          }
          return result;
        })) as typeof subject.store.transaction;
      const before = subject.store.getLastAppliedLsn();
      await assert.rejects(feed(subject, messages), /disk is full/);
      assert.equal(subject.store.getLastAppliedLsn(), before);
      assert.equal(subject.intake!.hasOpenTransaction(), false);

      // Postgres sends the transaction again from its start.
      await feed(subject, messages);
      assert.equal(subject.store.getLastAppliedLsn(), db.lsn);
      assertSame(subject, reference, NAMES, "after the resend");
      const next = db.transaction(20);
      await feed(reference, next);
      await feed(subject, next);
      assertSame(subject, reference, NAMES, "after the next transaction");
    } finally {
      reference.close();
      subject.close();
    }
  });
});

describe("WAL intake: bookkeeping", () => {
  it("forgets a transaction whose commit never came", async () => {
    const db = new Database(SEED + 90);
    const reference = await arm(db, null);
    const subject = await arm(db, 1 << 30);
    try {
      // The connection drops in the middle of a transaction...
      const lost = db.transaction(40);
      await feed(subject, lost.slice(0, 25));
      assert.equal(subject.intake!.hasOpenTransaction(), true);
      subject.intake!.discard();
      // ...and the new connection delivers it whole.
      await feed(reference, lost);
      await feed(subject, lost);
      assert.equal(subject.intake!.lastStats!.received, 40);
      assertSame(subject, reference, NAMES, "after the reconnect");
    } finally {
      reference.close();
      subject.close();
    }
  });

  it("applies a commit that did not come through begin as it is", async () => {
    const db = new Database(SEED + 91);
    const subject = await arm(db, 1 << 30, READERS.filter((r) => r.name === "shape comments"));
    try {
      subject.intake!.commit({
        xid: 7,
        lsn: 500n,
        commitTimestampUs: 0n,
        changes: [{ kind: "insert", relation: commentsRel, newRow: { id: "1", post_id: "3", points: "4" } }],
      });
      assert.equal(subject.readers.get("shape comments")!.getCurrentOrderedRows().length, 1);
      assert.equal(subject.store.getLastAppliedLsn(), 500n);
    } finally {
      subject.close();
    }
  });

  it("lets other work run during a long transaction that is not being kept", async () => {
    const db = new Database(SEED + 92);
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new LiveQueryManager({ store, snapshotProvider: db.snapshots() });
    const intake = new WalIntake({ consumer: manager });
    const assembler = new PgOutputTransactionAssembler({
      turnBudgetMs: 1,
      onBegin: (xid) => intake.begin(xid),
      onTransaction: (tx) => intake.commit(tx),
    });
    try {
      for (const relation of RELATIONS) assembler.seedRelation(relation);
      await assembler.pushBinaryFrame(encodePgOutputMessage(db.begin()));
      const frame = encodePgOutputMessage(db.insert("audit"));
      let yields = 0;
      const until = Date.now() + 5_000;
      for (let i = 0; i < 2_000_000 && yields === 0 && Date.now() < until; i++) {
        const result = assembler.pushBinaryFrame(frame);
        if (result instanceof Promise) {
          yields++;
          await result;
        }
      }
      assert.equal(yields, 1, "the assembler never gave the event loop a turn");
      await assembler.pushBinaryFrame(encodePgOutputMessage(db.commit()));
      assert.equal(intake.lastStats!.applied, 0);
    } finally {
      manager.close();
      store.close();
    }
  });

  it("sizes the default memory budget from the heap limit", () => {
    const MiB = 1024 * 1024;
    assert.equal(defaultTxMemoryBytes(32 * MiB), 8 * MiB);
    assert.equal(defaultTxMemoryBytes(96 * MiB), 12 * MiB);
    assert.equal(defaultTxMemoryBytes(256 * MiB), 32 * MiB);
    assert.equal(defaultTxMemoryBytes(2048 * MiB), 256 * MiB);
    assert.equal(defaultTxMemoryBytes(16384 * MiB), 512 * MiB);
    assert.equal(defaultTxMemoryBytes(0), 64 * MiB);
    assert.equal(defaultTxMemoryBytes(Number.NaN), 64 * MiB);
    // Not V8's `heap_size_limit` itself: that counts a young-generation reserve
    // that long-lived data cannot use.
    const limit = v8.getHeapStatistics().heap_size_limit;
    assert.ok(processHeapLimitBytes() >= 16 * MiB);
    // Bun reports no usable heap limit; half of the machine's memory stands in.
    if (typeof process.versions.bun !== "string") {
      assert.ok(processHeapLimitBytes() <= limit);
      if (limit > 400 * MiB) {
        assert.ok(processHeapLimitBytes() <= limit - 192 * MiB);
      }
    }
  });
});
