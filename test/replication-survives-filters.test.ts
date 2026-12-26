/**
 * Issue 321: one accepted request must never stop replication for everyone.
 *
 * A filter that Postgres can evaluate for the rows it has today can fail for a row
 * written later (`10 / i > 1` meets `i = 0`), and the live engine cannot read every
 * date constant Postgres accepts. When such a filter sits on a table that several
 * queries share (a subquery shape, a live query join), the failure used to leave the
 * replication loop: Postgres resent the same commit for ever, every table stopped
 * getting changes, and a restart on the same storage did not recover.
 *
 * The rule checked here is AGENTS.md's per-shape fault isolation: the failing
 * evaluation drops only the shapes and live queries that depend on it.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it, before, after } from "node:test";
import { startServer, type RunningSlipstreamServer } from "../src/http/server.ts";
import type { LiveQueryManager } from "../src/live/live-query-manager.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import type {
  CommittedTransaction,
  RelationInfo,
  RowData,
  ShapeDefinition,
  SnapshotProvider,
  TableSnapshot,
} from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

function column(
  name: string,
  typeName: string,
  typeOid: number,
  pkIndex?: number
): RelationInfo["columns"][number] {
  return pkIndex === undefined
    ? { name, typeOid, typeName, typeMod: -1, isKey: false, notNull: false }
    : { name, typeOid, typeName, typeMod: -1, isKey: true, pkIndex, notNull: true };
}

const tRel: RelationInfo = {
  oid: 5001,
  schema: "public",
  table: "t",
  replicaIdentity: "f",
  columns: [
    column("id", "int4", 23, 0),
    column("i", "int4", 23),
    column("d", "date", 1082),
    column("ts", "timestamp", 1114),
    column("tz", "timestamptz", 1184),
    column("note", "text", 25),
    column("tx", "text", 25),
    column("j", "jsonb", 3802),
  ],
};

const oRel: RelationInfo = {
  oid: 5002,
  schema: "public",
  table: "o",
  replicaIdentity: "f",
  columns: [column("id", "int4", 23, 0)],
};

const controlRel: RelationInfo = {
  oid: 5003,
  schema: "public",
  table: "c",
  replicaIdentity: "f",
  columns: [column("id", "int4", 23, 0), column("v", "int4", 23)],
};

/**
 * A table of plain integers. A subquery shape on it uses the index that shapes share, also
 * where a table with a JSON column (`t`) keeps its own copy of the rows for their text.
 */
const pRel: RelationInfo = {
  oid: 5004,
  schema: "public",
  table: "p",
  replicaIdentity: "f",
  columns: [column("id", "int4", 23, 0), column("i", "int4", 23)],
};

const tRow = (id: number, i: number, over: RowData = {}): RowData => ({
  id: String(id),
  i: String(i),
  d: "2024-01-01",
  ts: "2024-01-01 00:00:00",
  tz: "2024-01-01 00:00:00+00",
  note: "x",
  tx: "5",
  j: '{"a": 5}',
  ...over,
});

function mockSnapshotProvider(
  tables: Record<string, { relation: RelationInfo; rows: RowData[] }>
): SnapshotProvider {
  return {
    async getRelationInfo(schema: string, table: string) {
      return tables[`${schema}.${table}`]?.relation ?? null;
    },
    async queryTableSnapshot(def: ShapeDefinition): Promise<TableSnapshot> {
      const entry = tables[`${def.schema}.${def.table}`];
      if (!entry) throw new Error(`Unknown table ${def.schema}.${def.table}`);
      return {
        relation: entry.relation,
        lsn: 100n,
        pgSnapshot: { xmin: 10n, xmax: 10n, xipList: [] },
        rows: entry.rows.map((r) => ({ ...r })),
      };
    },
  };
}

interface Engine {
  manager: LiveQueryManager;
  handler: (req: Request) => Promise<Response>;
  errors: Array<{ handle: string; message: string }>;
  close(): Promise<void>;
}

/** The whole request path and the engine, with canned tables in place of Postgres. */
async function startEngine(): Promise<Engine> {
  const errors: Engine["errors"] = [];
  const server = await startServer({
    listenHttp: false,
    snapshotProvider: mockSnapshotProvider({
      "public.t": { relation: tRel, rows: [tRow(1, 5), tRow(2, 5)] },
      "public.o": { relation: oRel, rows: [{ id: "1" }, { id: "2" }, { id: "3" }] },
      "public.c": { relation: controlRel, rows: [{ id: "1", v: "0" }] },
      "public.p": { relation: pRel, rows: [{ id: "1", i: "5" }, { id: "2", i: "5" }] },
    }),
    onQueryError: (handle: string, err: Error) => errors.push({ handle, message: err.message }),
  });
  return {
    manager: server.liveQueryManager,
    handler: server.handler,
    errors,
    close: () => server.stop(),
  };
}

interface Answer {
  status: number;
  text: string;
  handle: string | null;
  offset: string | null;
}

async function ask(handler: Engine["handler"], pathAndQuery: string): Promise<Answer> {
  const res = await handler(new Request(`http://localhost${pathAndQuery}`));
  return {
    status: res.status,
    text: await res.text(),
    handle: res.headers.get("electric-handle"),
    offset: res.headers.get("electric-offset"),
  };
}

const shapePath = (table: string, where?: string) =>
  `/v1/shape?table=${encodeURIComponent(table)}` +
  (where === undefined ? "" : `&where=${encodeURIComponent(where)}`);
const queryPath = (sql: string) => `/v1/query?sql=${encodeURIComponent(sql)}`;
const follow = (base: string, from: Answer) =>
  `${base}&offset=${encodeURIComponent(from.offset!)}&handle=${encodeURIComponent(from.handle!)}`;

let nextXid = 1000;
function tx(changes: CommittedTransaction["changes"]): CommittedTransaction {
  const xid = nextXid++;
  return { xid, lsn: BigInt(xid) * 10n, commitTimestampUs: 0n, changes };
}

const zeroRow = (id: number): CommittedTransaction["changes"][number] => ({
  kind: "insert",
  relation: tRel,
  newRow: tRow(id, 0),
});
/** Row 1 changes so that `over` holds; every other column keeps its value. */
const changeRow1 = (over: RowData): CommittedTransaction["changes"][number] => ({
  kind: "update",
  relation: tRel,
  oldRow: tRow(1, 5),
  keyRow: { id: "1" },
  newRow: tRow(1, 5, over),
  unchangedToastColumns: new Set(),
});
const pInsert = (id: number): CommittedTransaction["changes"][number] => ({
  kind: "insert",
  relation: pRel,
  newRow: { id: String(id), i: "0" },
});
const controlInsert = (id: number): CommittedTransaction["changes"][number] => ({
  kind: "insert",
  relation: controlRel,
  newRow: { id: String(id), v: String(id) },
});

const DIVISION_SHAPE = "(10 / i > 1) AND id IN (SELECT id FROM o)";
// The table with the condition is the joined one: that is the side every query on it shares.
const DIVISION_JOIN = "SELECT o.id FROM o JOIN t ON o.id = t.id WHERE 10 / t.i > 1";

describe("issue 321: a filter that fails for one row (engine)", () => {
  it("drops only the subquery shape whose filter fails", async () => {
    const engine = await startEngine();
    try {
      const failing = await ask(engine.handler, `${shapePath("t", DIVISION_SHAPE)}&offset=-1`);
      assert.equal(failing.status, 200, failing.text);
      const healthy = await ask(
        engine.handler,
        `${shapePath("t", "(i < 100) AND id IN (SELECT id FROM o)")}&offset=-1`
      );
      assert.equal(healthy.status, 200, healthy.text);
      const control = await ask(engine.handler, `${shapePath("c")}&offset=-1`);
      assert.equal(control.status, 200, control.text);

      // One commit carries the row the filter cannot be evaluated for and a change of
      // another table. On main this call rejected with "division by zero".
      await engine.manager.applyTransaction(tx([zeroRow(3), controlInsert(2)]));

      const controlNext = await ask(engine.handler, follow(shapePath("c"), control));
      assert.equal(controlNext.status, 200, controlNext.text);
      assert.match(controlNext.text, /"v":"2"/);

      const healthyNext = await ask(
        engine.handler,
        follow(shapePath("t", "(i < 100) AND id IN (SELECT id FROM o)"), healthy)
      );
      assert.equal(healthyNext.status, 200, healthyNext.text);
      assert.match(healthyNext.text, /"id":"3"/);

      const failingNext = await ask(engine.handler, follow(shapePath("t", DIVISION_SHAPE), failing));
      assert.equal(failingNext.status, 409, failingNext.text);
      assert.match(failingNext.text, /must-refetch/);
      assert.deepEqual(
        engine.errors.map((e) => e.message),
        ["division by zero"]
      );

      // Later commits for the same table are applied as usual.
      await engine.manager.applyTransaction(tx([zeroRow(4), controlInsert(3)]));
      const controlLater = await ask(engine.handler, follow(shapePath("c"), controlNext));
      assert.match(controlLater.text, /"v":"3"/);
    } finally {
      await engine.close();
    }
  });

  it("drops only the live query join whose filter fails", async () => {
    const engine = await startEngine();
    try {
      const failing = await ask(engine.handler, `${queryPath(DIVISION_JOIN)}&offset=-1`);
      assert.equal(failing.status, 200, failing.text);
      const healthySql = "SELECT o.id FROM o JOIN t ON o.id = t.id WHERE t.i < 100";
      const healthy = await ask(engine.handler, `${queryPath(healthySql)}&offset=-1`);
      assert.equal(healthy.status, 200, healthy.text);
      const control = await ask(engine.handler, `${shapePath("c")}&offset=-1`);

      await engine.manager.applyTransaction(tx([zeroRow(3), controlInsert(2)]));

      const controlNext = await ask(engine.handler, follow(shapePath("c"), control));
      assert.equal(controlNext.status, 200, controlNext.text);
      assert.match(controlNext.text, /"v":"2"/);
      const healthyNext = await ask(engine.handler, follow(queryPath(healthySql), healthy));
      assert.equal(healthyNext.status, 200, healthyNext.text);
      assert.match(healthyNext.text, /"id":"?3/);
      const failingNext = await ask(engine.handler, follow(queryPath(DIVISION_JOIN), failing));
      assert.ok(
        failingNext.status === 409 || failingNext.status === 400,
        `${failingNext.status} ${failingNext.text}`
      );
      assert.ok(engine.errors.some((e) => e.message === "division by zero"));
    } finally {
      await engine.close();
    }
  });

  const laterFailures: Array<[string, string, RowData, RegExp]> = [
    [
      "a text column cast to a number in a shape filter",
      shapePath("t", "(tx::int > 1) AND id IN (SELECT id FROM o)"),
      { tx: "(" },
      /invalid input syntax for type integer/,
    ],
    [
      "a text column cast to a number in a join",
      queryPath("SELECT o.id FROM o JOIN t ON o.id = t.id WHERE t.tx::int > 1"),
      { tx: "five" },
      /invalid input syntax for type integer/,
    ],
    [
      "a JSON field cast to a number",
      queryPath("SELECT o.id FROM o JOIN t ON o.id = t.id WHERE (t.j ->> 'a')::int > 0"),
      { j: '{"a": "x"}' },
      /invalid input syntax for type integer/,
    ],
    [
      "a column used as a pattern",
      queryPath("SELECT o.id FROM o JOIN t ON o.id = t.id WHERE 'abc' ~ t.tx"),
      { tx: "(" },
      /regular expression/i,
    ],
    [
      "a join key that divides by zero",
      queryPath("SELECT o.id FROM o JOIN t ON o.id = 10 / t.i"),
      { i: "0" },
      /division by zero/,
    ],
    [
      "a modulo by zero in the ON clause",
      queryPath("SELECT o.id FROM o LEFT JOIN t ON o.id = t.id AND 10 % t.i = 0"),
      { i: "0" },
      /division by zero/,
    ],
  ];
  for (const [name, base, over, message] of laterFailures) {
    it(`keeps every other table going when a row breaks ${name}`, async () => {
      const engine = await startEngine();
      try {
        const failing = await ask(engine.handler, `${base}&offset=-1`);
        assert.equal(failing.status, 200, failing.text);
        const control = await ask(engine.handler, `${shapePath("c")}&offset=-1`);

        await engine.manager.applyTransaction(tx([changeRow1(over), controlInsert(2)]));

        const controlNext = await ask(engine.handler, follow(shapePath("c"), control));
        assert.equal(controlNext.status, 200, controlNext.text);
        assert.match(controlNext.text, /"v":"2"/);
        const failingNext = await ask(engine.handler, follow(base, failing));
        assert.ok(
          failingNext.status === 409 || failingNext.status === 400,
          `${failingNext.status} ${failingNext.text}`
        );
        assert.equal(engine.errors.length, 1, JSON.stringify(engine.errors));
        assert.match(engine.errors[0]!.message, message);
        // The next commit of that table is applied too.
        await engine.manager.applyTransaction(tx([changeRow1(over), controlInsert(3)]));
      } finally {
        await engine.close();
      }
    });
  }

  it("contains any error from the check of a row, not only the known ones", async () => {
    const engine = await startEngine();
    try {
      const sql = "SELECT o.id FROM o JOIN t ON o.id = t.id WHERE t.i + 2147483642 > 0";
      const first = await ask(engine.handler, `${queryPath(sql)}&offset=-1`);
      assert.equal(first.status, 200, first.text);
      const control = await ask(engine.handler, `${shapePath("c")}&offset=-1`);

      // An evaluator that follows Postgres raises "integer out of range" here once
      // `i` is 6 (the rows start with 5). An engine may compute a value instead, so the
      // error is also put in by hand: whatever the check of a row throws must stay with
      // its own queries.
      const shared = (
        engine.manager as unknown as {
          activeSharedJoins: Map<string, { tableKey: string; rowGate: unknown }>;
        }
      ).activeSharedJoins;
      const onT = [...shared.values()].filter((e) => e.tableKey === "public.t");
      assert.ok(onT.length > 0, "the joined table is expected to be a shared join");
      for (const entry of onT) {
        entry.rowGate = () => {
          throw new RangeError("integer out of range");
        };
      }

      await engine.manager.applyTransaction(tx([changeRow1({ i: "6" }), controlInsert(2)]));

      const controlNext = await ask(engine.handler, follow(shapePath("c"), control));
      assert.equal(controlNext.status, 200, controlNext.text);
      assert.match(controlNext.text, /"v":"2"/);
      assert.deepEqual(
        engine.errors.map((e) => e.message),
        ["integer out of range"]
      );
      assert.equal(shared.size, 0);
      // The old handle is gone: its follower is told to start over or gets a new answer.
      const next = await ask(engine.handler, follow(queryPath(sql), first));
      assert.ok(next.status === 409 || next.handle !== first.handle, `${next.status} ${next.text}`);
    } finally {
      await engine.close();
    }
  });

  it("gives up the shared joins of a commit that fails for an unknown reason, so the resent commit applies", async () => {
    const engine = await startEngine();
    try {
      const shape = await ask(
        engine.handler,
        `${shapePath("p", "(i < 100) AND id IN (SELECT id FROM o)")}&offset=-1`
      );
      assert.equal(shape.status, 200, shape.text);
      const control = await ask(engine.handler, `${shapePath("c")}&offset=-1`);

      // Stand-in for a fault nobody has found yet: a step of the shared join pass
      // outside the guarded evaluation throws something that is not a storage error.
      const ivmStore = (engine.manager as unknown as { ivmStore: Record<string, unknown> }).ivmStore;
      const original = ivmStore.getSharedKeySubscribers;
      assert.equal(typeof original, "function");
      ivmStore.getSharedKeySubscribers = () => {
        throw new Error("unexpected engine fault");
      };
      const commit = tx([pInsert(3), controlInsert(2)]);
      try {
        await assert.rejects(
          async () => engine.manager.applyTransaction(commit),
          /unexpected engine fault/
        );
        // Postgres sends the same commit again after the stream reconnects. The fault
        // is still there, and nothing reaches it any more.
        await engine.manager.applyTransaction(commit);
      } finally {
        ivmStore.getSharedKeySubscribers = original;
      }

      // The shape on the shared join starts over. The other table lost nothing.
      const shapeNext = await ask(
        engine.handler,
        follow(shapePath("p", "(i < 100) AND id IN (SELECT id FROM o)"), shape)
      );
      assert.equal(shapeNext.status, 409, shapeNext.text);
      const controlNext = await ask(engine.handler, follow(shapePath("c"), control));
      assert.equal(controlNext.status, 200, controlNext.text);
      assert.match(controlNext.text, /"v":"2"/);

      // Replication goes on for the table of the shared join as well.
      const again = await ask(
        engine.handler,
        `${shapePath("p", "(i < 100) AND id IN (SELECT id FROM o)")}&offset=-1`
      );
      assert.equal(again.status, 200, again.text);
      await engine.manager.applyTransaction(tx([pInsert(4), controlInsert(7)]));
      const controlLater = await ask(engine.handler, follow(shapePath("c"), controlNext));
      assert.match(controlLater.text, /"v":"7"/);
    } finally {
      await engine.close();
    }
  });
});

describe("issue 321: date constants the engine cannot read (engine)", () => {
  const SUB = "id IN (SELECT id FROM o)";

  it("answers 400 at request time and registers nothing", async () => {
    const engine = await startEngine();
    try {
      for (const where of [
        `d = '0044-03-15 BC' AND ${SUB}`,
        `d < '10000-01-01' AND ${SUB}`,
        `d = '0044-03-15 BC'::date AND ${SUB}`,
      ]) {
        const res = await ask(engine.handler, `${shapePath("t", where)}&offset=-1`);
        assert.equal(res.status, 400, `${where}: ${res.text}`);
        assert.match(res.text, /cannot read the date constant/, where);
      }
      for (const sql of [
        "SELECT t.id FROM t JOIN o ON o.id = t.id WHERE t.d = '0044-03-15 BC'",
        "SELECT t.id FROM t JOIN o ON o.id = t.id AND t.ts > '2024-01-01 Europe/Paris'",
        "SELECT t.id FROM t LEFT JOIN o ON o.id = t.id WHERE t.tz IN ('2024-01-01', 'epoch')",
      ]) {
        const res = await ask(engine.handler, `${queryPath(sql)}&offset=-1`);
        assert.equal(res.status, 400, `${sql}: ${res.text}`);
        assert.match(res.text, /cannot read the (date|timestamp|timestamptz) constant/, sql);
      }
      // Nothing was registered: a change of the table is applied without anyone to fail.
      await engine.manager.applyTransaction(tx([zeroRow(3)]));
      assert.deepEqual(engine.errors, []);
    } finally {
      await engine.close();
    }
  });

  it("serves the forms it reads and keeps following them", async () => {
    const engine = await startEngine();
    try {
      for (const where of [
        `d = '2024-01-01' AND ${SUB}`,
        `ts >= '2024-01-01 10:20:30.5' AND ${SUB}`,
        `d < 'infinity' AND ${SUB}`,
        `note = 'epoch' AND ${SUB}`,
      ]) {
        const res = await ask(engine.handler, `${shapePath("t", where)}&offset=-1`);
        assert.equal(res.status, 200, `${where}: ${res.text}`);
        await engine.manager.applyTransaction(tx([zeroRow(nextXid)]));
        const next = await ask(engine.handler, follow(shapePath("t", where), res));
        assert.equal(next.status, 200, `${where}: ${next.text}`);
      }
      const join = "SELECT t.id FROM t JOIN o ON o.id = t.id WHERE t.tz > '2024-01-01 00:00:00+02'";
      const res = await ask(engine.handler, `${queryPath(join)}&offset=-1`);
      assert.equal(res.status, 200, res.text);
      assert.deepEqual(engine.errors, []);
    } finally {
      await engine.close();
    }
  });
});

const hasLivePg = await probeLivePostgres();

describe("issue 321: replication keeps running (live PostgreSQL)", { skip: !hasLivePg }, () => {
  const tag = `${process.pid}_${Date.now().toString(36)}`;
  const schema = `rsf_${tag}`;
  const S = `"${schema}"`;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "electric-rsf-"));
  const options = {
    port: 0,
    hostname: "127.0.0.1",
    databaseUrl: LIVE_PG_URL,
    slotName: `rsf_slot_${tag}`,
    publicationName: `rsf_pub_${tag}`,
    livePollTimeoutMs: 300,
    sqlitePath: path.join(dir, "shapes.db"),
  };
  let admin: PostgresWireClient;
  let server: RunningSlipstreamServer;
  let replicationFailures = 0;
  const originalConsoleError = console.error;

  const get = async (pathAndQuery: string): Promise<Answer> => {
    const res = await fetch(`http://127.0.0.1:${server.port}${pathAndQuery}`);
    return {
      status: res.status,
      text: await res.text(),
      handle: res.headers.get("electric-handle"),
      offset: res.headers.get("electric-offset"),
    };
  };
  const table = (name: string) => `${S}.${name}`;
  const controlPath = () => shapePath(table("c"));

  /** Follows the control shape until it carries `v`, or fails after `timeoutMs`. */
  async function controlSees(from: Answer, v: number, timeoutMs = 15_000): Promise<Answer> {
    let at = from;
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const res = await get(`${follow(controlPath(), at)}&live=true`);
      assert.equal(res.status, 200, res.text);
      at = { ...res, handle: res.handle ?? at.handle };
      if (res.text.includes(`"v":"${v}"`)) return at;
    }
    assert.fail(`the control table's change to v=${v} did not arrive within ${timeoutMs} ms`);
  }

  async function healthy(timeoutMs = 15_000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    let last = 0;
    while (Date.now() < deadline) {
      last = (await get("/v1/health")).status;
      if (last === 200) return;
      await new Promise((r) => setTimeout(r, 100));
    }
    assert.fail(`health answered ${last} for ${timeoutMs} ms`);
  }

  /** Follows a shape or query until it stops answering 200 (at most a few seconds). */
  async function followUntilDropped(base: string, from: Answer): Promise<Answer> {
    let at = from;
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline) {
      const res = await get(`${follow(base, at)}&live=true`);
      if (res.status !== 200) return res;
      at = { ...res, handle: res.handle ?? at.handle };
    }
    assert.fail("the failing shape was still served after 10 s");
  }

  before(async () => {
    console.error = (...args: unknown[]) => {
      if (String(args[0]).includes("replication stream failed")) replicationFailures++;
      originalConsoleError(...args);
    };
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(`
      CREATE SCHEMA ${S};
      CREATE TABLE ${S}.t (id int primary key, i int, d date, ts timestamp, tz timestamptz, note text);
      INSERT INTO ${S}.t VALUES (1, 5, '2024-01-01', '2024-01-01 00:00:00', '2024-01-01 00:00:00+00', 'x'), (2, 5, '2024-01-02', '2024-01-02 00:00:00', '2024-01-02 00:00:00+00', 'x');
      CREATE TABLE ${S}.u (id int primary key, i int);
      INSERT INTO ${S}.u VALUES (1, 5), (2, 5);
      CREATE TABLE ${S}.w (id int primary key, i int);
      INSERT INTO ${S}.w VALUES (1, 5), (2, 5);
      ${[0, 1, 2, 3, 4]
        .map(
          (n) => `CREATE TABLE ${S}.m${n} (id int primary key, i int, tx text, j jsonb);
            INSERT INTO ${S}.m${n} VALUES (1, 5, '5', '{"a": 5}'), (2, 5, '5', '{"a": 5}');`
        )
        .join("\n")}
      CREATE TABLE ${S}.o (id int primary key);
      INSERT INTO ${S}.o VALUES (1), (2), (3);
      CREATE TABLE ${S}.c (id int primary key, v int);
      INSERT INTO ${S}.c VALUES (1, 0);
    `);
    server = await startServer(options);
  });

  after(async () => {
    console.error = originalConsoleError;
    await server?.stop().catch(() => {});
    if (admin) {
      await admin.query(`DROP SCHEMA ${S} CASCADE`).catch(() => {});
      await admin
        .query(`SELECT pg_drop_replication_slot('${options.slotName}')`)
        .catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${options.publicationName}"`).catch(() => {});
      await admin.close();
    }
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it("a shape whose filter divides by zero is dropped and every other table keeps its changes", async () => {
    const where = `(10 / i > 1) AND id IN (SELECT id FROM ${S}.o)`;
    const base = shapePath(table("t"), where);
    const first = await get(`${base}&offset=-1`);
    assert.equal(first.status, 200, first.text);
    const control = await get(`${controlPath()}&offset=-1`);
    assert.equal(control.status, 200, control.text);

    await admin.query(`UPDATE ${S}.t SET i = 0 WHERE id = 1`);
    await admin.query(`UPDATE ${S}.c SET v = 1`);

    await controlSees(control, 1);
    assert.equal((await get("/v1/health")).status, 200);
    const dropped = await followUntilDropped(base, first);
    assert.equal(dropped.status, 409, dropped.text);
    // Postgres itself now fails the filter, and says so.
    const again = await get(`${base}&offset=-1`);
    assert.equal(again.status, 400, again.text);
    assert.match(again.text, /division by zero/);
    assert.equal(replicationFailures, 0);
  });

  it("a live query join whose filter divides by zero is dropped the same way", async () => {
    const sql = `SELECT o.id FROM ${S}.o o JOIN ${S}.u u ON o.id = u.id WHERE 10 / u.i > 1`;
    const base = queryPath(sql);
    const first = await get(`${base}&offset=-1`);
    assert.equal(first.status, 200, first.text);
    const control = await get(`${controlPath()}&offset=-1`);

    await admin.query(`UPDATE ${S}.u SET i = 0 WHERE id = 1`);
    await admin.query(`UPDATE ${S}.c SET v = 2`);

    await controlSees(control, 2);
    assert.equal((await get("/v1/health")).status, 200);
    const dropped = await followUntilDropped(base, first);
    assert.ok(dropped.status === 409 || dropped.status === 400, `${dropped.status} ${dropped.text}`);
    assert.equal(replicationFailures, 0);
  });

  it("a value that stops being a number, a broken pattern and a failing join key are contained too", async () => {
    const cases: Array<[string, string]> = [
      [
        shapePath(table("m0"), `(tx::int > 1) AND id IN (SELECT id FROM ${S}.o)`),
        `UPDATE ${S}.m0 SET tx = '(' WHERE id = 1`,
      ],
      [
        queryPath(`SELECT o.id FROM ${S}.o o JOIN ${S}.m1 t ON o.id = t.id WHERE t.tx::int > 1`),
        `UPDATE ${S}.m1 SET tx = 'five' WHERE id = 1`,
      ],
      [
        queryPath(
          `SELECT o.id FROM ${S}.o o JOIN ${S}.m2 t ON o.id = t.id WHERE (t.j ->> 'a')::int > 0`
        ),
        `UPDATE ${S}.m2 SET j = '{"a": "x"}' WHERE id = 1`,
      ],
      [
        queryPath(`SELECT o.id FROM ${S}.o o JOIN ${S}.m3 t ON o.id = t.id WHERE 'abc' ~ t.tx`),
        `UPDATE ${S}.m3 SET tx = '(' WHERE id = 1`,
      ],
      [
        queryPath(`SELECT o.id FROM ${S}.o o JOIN ${S}.m4 t ON o.id = 10 / t.i`),
        `UPDATE ${S}.m4 SET i = 0 WHERE id = 1`,
      ],
    ];
    let v = 100;
    for (const [base, write] of cases) {
      const first = await get(`${base}&offset=-1`);
      if (first.status === 400) continue; // refused at request time: nothing to contain
      assert.equal(first.status, 200, `${base}: ${first.text}`);
      const control = await get(`${controlPath()}&offset=-1`);
      await admin.query(write);
      await admin.query(`UPDATE ${S}.c SET v = ${++v}`);
      await controlSees(control, v);
      const dropped = await followUntilDropped(base, first);
      // 409 for a shape. A live query is asked again at once and Postgres now fails it:
      // 400 with the reason, or 500 where main does not yet map that error (issue 313).
      assert.ok(
        dropped.status === 409 ||
          dropped.status === 400 ||
          (dropped.status === 500 && /Postgres query error \(22/.test(dropped.text)),
        `${base}: ${dropped.status} ${dropped.text}`
      );
      assert.equal((await get("/v1/health")).status, 200);
      assert.equal(replicationFailures, 0, base);
    }
  });

  it("refuses date and timestamp constants it cannot read at request time", async () => {
    const sub = `id IN (SELECT id FROM ${S}.o)`;
    const refused = [
      `d = '0044-03-15 BC' AND ${sub}`,
      `d > 'epoch' AND ${sub}`,
      `d = '01/02/2024' AND ${sub}`,
      `d < '10000-01-01' AND ${sub}`,
      `tz > '2024-01-01 00:00:00 Europe/Paris' AND ${sub}`,
      `d IN ('2024-01-01', 'epoch') AND ${sub}`,
      `d BETWEEN '2024-01-01' AND 'Jan 2 2024' AND ${sub}`,
      `'Jan 2 2024' = d AND ${sub}`,
      `d = '0044-03-15 BC'::date AND ${sub}`,
      `d IS DISTINCT FROM 'epoch' AND ${sub}`,
      `ts < '2024-01-01 10:00:00 PM' AND ${sub}`,
    ];
    for (const where of refused) {
      const res = await get(`${shapePath(table("t"), where)}&offset=-1`);
      assert.equal(res.status, 400, `${where}: ${res.text}`);
      assert.match(res.text, /cannot read the (date|timestamp|timestamptz) constant/, where);
    }
    const param = await get(
      `${shapePath(table("t"), `d = $1 AND ${sub}`)}&params%5B1%5D=${encodeURIComponent("01/02/2024")}&offset=-1`
    );
    assert.equal(param.status, 400, param.text);
    const join = await get(
      `${queryPath(`SELECT t.id FROM ${S}.t t JOIN ${S}.o o ON o.id = t.id WHERE t.d = '0044-03-15 BC'`)}&offset=-1`
    );
    assert.equal(join.status, 400, join.text);

    // The forms the engine reads are served, and so is the same constant in a filter
    // without a subquery, which Postgres reads for the server.
    const served = [
      `d = '2024-01-01' AND ${sub}`,
      `tz > '2024-01-01 00:00:00+02' AND ${sub}`,
      `ts >= '2024-01-01 10:20:30.5' AND ${sub}`,
      `d < 'infinity' AND ${sub}`,
      `note = 'epoch' AND ${sub}`,
      `d = '0044-03-15 BC'`,
      `d > 'epoch'`,
    ];
    const following: Array<[string, Answer]> = [];
    for (const where of served) {
      const base = shapePath(table("t"), where);
      const res = await get(`${base}&offset=-1`);
      assert.equal(res.status, 200, `${where}: ${res.text}`);
      following.push([base, res]);
    }
    const control = await get(`${controlPath()}&offset=-1`);
    await admin.query(`UPDATE ${S}.t SET d = '2024-02-02', note = 'y' WHERE id = 2`);
    await admin.query(`UPDATE ${S}.c SET v = 3`);
    await controlSees(control, 3);
    for (const [base, res] of following) {
      const next = await get(follow(base, res));
      assert.equal(next.status, 200, `${base}: ${next.text}`);
    }
    assert.equal((await get("/v1/health")).status, 200);
    assert.equal(replicationFailures, 0);
  });

  it("recovers on restart when the failing row was written while the server was down", async () => {
    const where = `(10 / i > 1) AND id IN (SELECT id FROM ${S}.o)`;
    const base = shapePath(table("w"), where);
    const first = await get(`${base}&offset=-1`);
    assert.equal(first.status, 200, first.text);
    const control = await get(`${controlPath()}&offset=-1`);

    await server.stop();
    await admin.query(`UPDATE ${S}.w SET i = 0 WHERE id = 1`);
    await admin.query(`UPDATE ${S}.c SET v = 4`);
    server = await startServer(options);

    await healthy();
    // The control shape was restored with its handle and gets the change it missed.
    await controlSees(control, 4);
    const dropped = await followUntilDropped(base, first);
    assert.equal(dropped.status, 409, dropped.text);
    assert.equal((await get("/v1/health")).status, 200);
    assert.equal(replicationFailures, 0);
  });
});
