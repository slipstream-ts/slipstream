/**
 * Issue 318: on a table without a primary key, a shape names a row by all of its column
 * values. The insert used to print a value from Postgres's text (`19.90`) and the delete
 * from the engine's number (`19.9`), so the delete named a row nobody held and the row
 * stayed in every client for good. Values were also sent in the engine's form (`real`,
 * `float8`, json, arrays) instead of Postgres's text, unlike on a table with a key.
 */
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import {
  startElectricServer,
  type RunningElectricServer,
} from "../src/http/server.ts";
import { computeElectricShapeRowKey } from "../src/live/shape-adapter.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import type { RelationColumn, RelationInfo } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const col = (name: string, typeName: string, dimensions = 0): RelationColumn => ({
  name,
  typeOid: 0,
  typeName,
  typeMod: -1,
  isKey: false,
  pkIndex: -1,
  notNull: false,
  ...(dimensions ? { dimensions } : {}),
});

const rel: RelationInfo = {
  oid: 1,
  schema: "public",
  table: "prices",
  replicaIdentity: "f",
  columns: [
    col("n", "int4"),
    col("c", "numeric"),
    col("r", "float4"),
    col("j", "json"),
    col("a", "int4", 1),
  ],
};

const pgAvailable = await probeLivePostgres();
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

type Msg = {
  key?: string;
  value?: Record<string, unknown>;
  headers: { operation?: string; control?: string };
};

/** Follows a shape the way a client does and holds its rows by key. */
class Follower {
  rows = new Map<string, Record<string, unknown>>();
  handle = "";
  offset = "-1";
  private readonly base: () => string;
  private readonly params: string;
  constructor(base: () => string, params: string) {
    this.base = base;
    this.params = params;
  }
  async catchUp(): Promise<void> {
    for (;;) {
      const q = this.handle ? `&handle=${this.handle}` : "";
      const res = await fetch(`${this.base()}/v1/shape?${this.params}&offset=${this.offset}${q}`);
      assert.equal(res.status, 200, await res.clone().text());
      const msgs = (await res.json()) as Msg[];
      this.handle = res.headers.get("electric-handle")!;
      this.offset = res.headers.get("electric-offset")!;
      for (const m of msgs) {
        if (!m.key) continue;
        const op = m.headers.operation;
        if (op === "insert") {
          assert.ok(!this.rows.has(m.key), `insert of a row already held: ${m.key}`);
          this.rows.set(m.key, { ...m.value });
        } else if (op === "update") {
          assert.ok(this.rows.has(m.key), `update of a row not held: ${m.key}`);
          this.rows.set(m.key, { ...this.rows.get(m.key), ...m.value });
        } else if (op === "delete") {
          assert.ok(this.rows.has(m.key), `delete of a row not held: ${m.key}`);
          this.rows.delete(m.key);
        }
      }
      if (res.headers.get("electric-up-to-date") !== null) return;
    }
  }
  /** Rows by `n`, values as sent. */
  view(): string[] {
    return [...this.rows.values()]
      .map((r) => JSON.stringify(Object.keys(r).sort().map((k) => [k, r[k]])))
      .sort();
  }
}

describe("issue 318 against Postgres", { skip: pgAvailable ? false : "needs Postgres" }, () => {
  const tag = `${process.pid}_${Date.now().toString(36)}`;
  const table = `keyless318_${tag}`;
  const other = `keyless318o_${tag}`;
  const slotName = `slot318_${tag}`;
  const pubName = `pub318_${tag}`;
  let admin: PostgresWireClient;
  let dir: string;
  let server: RunningElectricServer;
  const base = () => server.url.replace(/\/$/, "");
  const start = () =>
    startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      sqlitePath: path.join(dir, "shapes.db"),
      slotName,
      publicationName: pubName,
      livePollTimeoutMs: 300,
    });
  const COLS = "n, c, r, f, j, b, a";

  /** The rows Postgres has, as a client of the shape should hold them. */
  async function wanted(where = ""): Promise<string[]> {
    const res = await admin.query(
      `SELECT n::text, c::text, r::text, f::text, j::text, b::text, a::text FROM "${table}" ${where}`
    );
    return res[0]!.rows
      .map((r) => {
        const row = r as Record<string, unknown>;
        return JSON.stringify(Object.keys(row).sort().map((k) => [k, row[k] ?? null]));
      })
      .sort();
  }

  /**
   * Every row a client holds is named by the key of its values as sent (Postgres's text): the
   * key any release prints from the rows the shape stores, so a deploy can be taken back.
   */
  function assertKeysFromText(f: Follower): void {
    const liveRel: RelationInfo = {
      ...rel,
      table,
      columns: [col("n", "int4"), col("c", "numeric"), col("r", "float4"), col("f", "float8"), col("j", "json"), col("b", "bool", 1), col("a", "int4", 1)],
    };
    for (const [key, row] of f.rows) assert.equal(key, computeElectricShapeRowKey(liveRel, row));
  }

  async function settle(f: Follower, want: string[]): Promise<void> {
    const deadline = Date.now() + 5000;
    for (;;) {
      await f.catchUp();
      if (JSON.stringify(f.view()) === JSON.stringify(want) || Date.now() > deadline) break;
      await sleep(100);
    }
    assert.deepEqual(f.view(), want);
  }

  before(async () => {
    if (!pgAvailable) return;
    dir = mkdtempSync(path.join(tmpdir(), "keyless318-"));
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL);
    await admin.connect();
    await admin.query(`CREATE TABLE "${other}" (id int PRIMARY KEY)`);
    await admin.query(`INSERT INTO "${other}" SELECT g FROM generate_series(1, 100) g`);
    await admin.query(
      `CREATE TABLE "${table}" (n int, c numeric(10,2), r real, f float8, j json, b bool[], a int[])`
    );
    await admin.query(`INSERT INTO "${table}" (${COLS}) VALUES
      (1, 19.90, 0.1, 1.2345678901234568e+20, '{"b": 2,  "a": 1}', '{t,f,NULL}', '{{1,2},{3,4}}'),
      (2, 100, 1e10, 0.1, '[1, 2.50]', '{}', '{}'),
      (3, -0.01, -0, 1e300, '"s"', NULL, '{1,NULL}'),
      (4, 4.50, 0.5, 2, '{"z": 1, "y": [1.50]}', '{t}', '{5}')`);
    server = await start();
  });

  after(async () => {
    if (!pgAvailable) return;
    await server?.stop().catch(() => {});
    await admin.query(`DROP TABLE IF EXISTS "${table}", "${other}"`).catch(() => {});
    await admin.query(`SELECT pg_drop_replication_slot('${slotName}') FROM pg_replication_slots WHERE slot_name = '${slotName}'`).catch(() => {});
    await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
    await admin.close();
    rmSync(dir, { recursive: true, force: true });
  });

  it("deleted and updated rows leave the shape, and values are Postgres's text", async () => {
    const plain = new Follower(base, `table=${table}`);
    const withSubquery = new Follower(
      base,
      `table=${table}&where=${encodeURIComponent(`n IN (SELECT id FROM "${other}")`)}`
    );
    const firstWant = await wanted();
    await settle(plain, firstWant);
    await settle(withSubquery, firstWant);

    await admin.query(`INSERT INTO "${table}" (${COLS}) VALUES
      (5, 0.00, 0.25, 3, '{"q": 1,  "p": 2}', '{f}', '{{7}}'),
      (6, 7.10, 1, 4, '[]', '{t,t}', '{8}'),
      (7, 4.50, 2, 5, '"s"', '{f}', '{9}'),
      (8, 3.30, 3, 6, 'null', '{t}', '{10}')`);
    await settle(plain, await wanted());
    await settle(withSubquery, await wanted());

    await admin.query(`DELETE FROM "${table}" WHERE n IN (1, 2, 5, 7)`);
    await admin.query(`UPDATE "${table}" SET r = 4 WHERE n = 8`);
    await admin.query(`UPDATE "${table}" SET n = 30 WHERE n = 3`);
    await admin.query(`UPDATE "${table}" SET c = 8.20, j = '{"k": 1, "e": 2}' WHERE n = 6`);
    const want = await wanted();
    await settle(plain, want);
    // n = 30 is outside the subquery's range: the row moves out.
    await settle(withSubquery, await wanted(`WHERE n IN (SELECT id FROM "${other}")`));

    // A new client is sent only the rows Postgres has.
    const fresh = new Follower(base, `table=${table}`);
    await settle(fresh, want);
    for (const f of [plain, withSubquery, fresh]) assertKeysFromText(f);
  });

  it("keeps Postgres's text while one of two equal rows is left", async () => {
    const t = `${table}_copies`;
    const ids = `${table}_ids`;
    await admin.query(`CREATE TABLE "${t}" (n int, c numeric(10,2), j json)`);
    await admin.query(`CREATE TABLE "${ids}" (id int PRIMARY KEY)`);
    try {
      await admin.query(`INSERT INTO "${t}" VALUES (1, 4.50, '{"b": 1, "a": 2}'), (1, 4.50, '{"b": 1, "a": 2}'), (2, 1.10, '[]')`);
      const where = encodeURIComponent(`n IN (SELECT id FROM "${ids}")`);
      const follower = new Follower(base, `table=${t}&where=${where}`);
      await follower.catchUp();
      assert.deepEqual(follower.view(), []);
      // One copy goes; the other moves into the shape later and is sent as Postgres wrote it.
      await admin.query(`DELETE FROM "${t}" WHERE ctid = (SELECT min(ctid) FROM "${t}" WHERE n = 1)`);
      await admin.query(`INSERT INTO "${ids}" VALUES (1)`);
      await settle(follower, [JSON.stringify([["c", "4.50"], ["j", '{"b": 1, "a": 2}'], ["n", "1"]])]);
    } finally {
      await admin.query(`DROP TABLE IF EXISTS "${t}", "${ids}"`);
    }
  });

  it("keeps a large json string as Postgres wrote it when another column changes", async () => {
    const t = `${table}_toast`;
    await admin.query(`CREATE TABLE "${t}" (n int, c numeric(10,2), j json, jb jsonb)`);
    try {
      // Stored out of line and not compressed, so an update of c sends j and jb as unchanged TOAST.
      await admin.query(`ALTER TABLE "${t}" ALTER COLUMN j SET STORAGE EXTERNAL, ALTER COLUMN jb SET STORAGE EXTERNAL`);
      await admin.query(`INSERT INTO "${t}" SELECT 1, 1.50, to_json(s), to_jsonb(s)
        FROM (SELECT string_agg(md5(g::text), '') AS s FROM generate_series(1, 300) g) x`);
      const want = async () => {
        const res = await admin.query(`SELECT n::text, c::text, j::text, jb::text FROM "${t}"`);
        return res[0]!.rows
          .map((r) => {
            const row = r as Record<string, unknown>;
            return JSON.stringify(Object.keys(row).sort().map((k) => [k, row[k] ?? null]));
          })
          .sort();
      };
      const plain = new Follower(base, `table=${t}`);
      const withSubquery = new Follower(
        base,
        `table=${t}&where=${encodeURIComponent(`n IN (SELECT id FROM "${other}")`)}`
      );
      await settle(plain, await want());
      await settle(withSubquery, await want());
      await admin.query(`UPDATE "${t}" SET c = 2.50`);
      await admin.query(`UPDATE "${t}" SET c = 3.00`);
      await settle(plain, await want());
      await settle(withSubquery, await want());
      await admin.query(`DELETE FROM "${t}"`);
      await settle(plain, []);
      await settle(withSubquery, []);
    } finally {
      await admin.query(`DROP TABLE IF EXISTS "${t}"`);
    }
  });

  it("keeps each text of rows the engine finds equal under its own key", async () => {
    const t = `${table}_texts`;
    const ids = `${table}_textids`;
    await admin.query(`CREATE TABLE "${t}" (n int, j json)`);
    await admin.query(`CREATE TABLE "${ids}" (id int PRIMARY KEY)`);
    try {
      await admin.query(`INSERT INTO "${ids}" VALUES (1)`);
      await admin.query(`INSERT INTO "${t}" VALUES (1, '{"a":1}')`);
      const rowsOf = async () => {
        const res = await admin.query(`SELECT n::text, j::text FROM "${t}"`);
        return res[0]!.rows
          .map((r) => {
            const row = r as Record<string, unknown>;
            return JSON.stringify(Object.keys(row).sort().map((k) => [k, row[k] ?? null]));
          })
          .sort();
      };
      const plain = new Follower(base, `table=${t}`);
      const withSubquery = new Follower(
        base,
        `table=${t}&where=${encodeURIComponent(`n IN (SELECT id FROM "${ids}")`)}`
      );
      const both = async () => {
        const want = await rowsOf();
        await settle(plain, want);
        await settle(withSubquery, want);
      };
      await both();
      // Equal for the engine, not for Postgres: two rows, each as Postgres wrote it.
      await admin.query(`INSERT INTO "${t}" VALUES (1, '{ "a" : 1 }')`);
      await both();
      // The first one goes: the client drops that one, not the other.
      await admin.query(`DELETE FROM "${t}" WHERE j::text = '{"a":1}'`);
      await both();
      // Both leave the subquery shape and come back.
      await admin.query(`INSERT INTO "${t}" VALUES (1, '{"a": 1}')`);
      await both();
      await admin.query(`DELETE FROM "${ids}"`);
      await settle(withSubquery, []);
      await admin.query(`INSERT INTO "${ids}" VALUES (1)`);
      await both();
      await admin.query(`DELETE FROM "${t}"`);
      await both();
      for (const f of [plain, withSubquery]) assert.deepEqual(f.view(), []);
    } finally {
      await admin.query(`DROP TABLE IF EXISTS "${t}", "${ids}"`);
    }
  });

  it("does not resurrect a row deleted while outside a subquery shape", async () => {
    const t = `${table}_gone`;
    const ids = `${table}_goneids`;
    await admin.query(`CREATE TABLE "${t}" (n int, c numeric(10,2))`);
    await admin.query(`CREATE TABLE "${ids}" (id int PRIMARY KEY)`);
    try {
      await admin.query(`INSERT INTO "${ids}" VALUES (1)`);
      await admin.query(`INSERT INTO "${t}" VALUES (1, 4.50)`);
      const where = encodeURIComponent(`n IN (SELECT id FROM "${ids}")`);
      const follower = new Follower(base, `table=${t}&where=${where}`);
      const plain = new Follower(base, `table=${t}`);
      const row = [JSON.stringify([["c", "4.50"], ["n", "1"]])];
      await settle(follower, row);
      await settle(plain, row);
      // The row leaves the shape but stays in the table, then its last copy goes from the
      // table: nothing comes out of the shape for that.
      await admin.query(`DELETE FROM "${ids}" WHERE id = 1`);
      await settle(follower, []);
      await admin.query(`DELETE FROM "${t}"`);
      await settle(plain, []);
      await admin.query(`INSERT INTO "${ids}" VALUES (1)`);
      await admin.query(`INSERT INTO "${t}" VALUES (1, 5.60)`);
      await settle(follower, [JSON.stringify([["c", "5.60"], ["n", "1"]])]);
    } finally {
      await admin.query(`DROP TABLE IF EXISTS "${t}", "${ids}"`);
    }
  });

  it("a subset snapshot names rows with the keys of the shape log", async () => {
    const plain = new Follower(base, `table=${table}`);
    await plain.catchUp();
    const res = await fetch(
      `${base()}/v1/shape?table=${table}&handle=${plain.handle}&offset=${plain.offset}&subset__where=${encodeURIComponent("n = 6")}`
    );
    assert.equal(res.status, 200, await res.clone().text());
    const body = (await res.json()) as { data?: Msg[] } | Msg[];
    const data = Array.isArray(body) ? body : (body.data ?? []);
    assert.equal(data.length, 1);
    assert.ok(plain.rows.has(data[0]!.key!), `subset key ${data[0]!.key} is not a log key`);
    assert.deepEqual(data[0]!.value, plain.rows.get(data[0]!.key!));
  });

  it("uses the original decimal scale for deletes and scale-only updates", async () => {
    const t = table + "_scale";
    await admin.query(`CREATE TABLE "${t}" (n numeric)`);
    try {
      await admin.query(`INSERT INTO "${t}" VALUES (19.90)`);
      const f = new Follower(base, `table=${t}`);
      const row = (n: string) => JSON.stringify([["n", n]]);
      const where = encodeURIComponent(`n IN (SELECT n FROM "${t}")`);
      const self = new Follower(base, `table=${t}&where=${where}`);
      await settle(self, [row("19.90")]);
      await settle(f, [row("19.90")]);
      await admin.query(`DELETE FROM "${t}"`);
      await settle(f, []);
      await admin.query(`INSERT INTO "${t}" VALUES (1.50)`);
      await settle(f, [row("1.50")]);
      await admin.query(`UPDATE "${t}" SET n = 1.500`);
      await settle(f, [row("1.500")]);
      await settle(self, [row("1.500")]);
      await admin.query(`INSERT INTO "${t}" VALUES (1.50), (1.500)`);
      await settle(f, [row("1.50"), row("1.500")]);
      await admin.query(`DELETE FROM "${t}" WHERE n::text = '1.500'`);
      await settle(f, [row("1.50")]);
      await admin.query(`DELETE FROM "${t}"`);
      await settle(f, []);
      await admin.query(`INSERT INTO "${t}" VALUES (2.00)`);
      await settle(f, [row("2.00")]);
    } finally {
      await admin.query(`DROP TABLE "${t}"`);
    }
  });

  it("retains one key until the last identical copy leaves", async () => {
    const t = table + "_same";
    await admin.query(`CREATE TABLE "${t}" (id int, j json)`);
    try {
      await admin.query(`INSERT INTO "${t}" VALUES (1, '{"a": 1}'), (1, '{"a": 1}')`);
      const plain = new Follower(base, `table=${t}`);
      const where = encodeURIComponent(`id IN (SELECT id FROM "${t}" WHERE id = 1)`);
      const self = new Follower(base, `table=${t}&where=${where}`);
      const both = async (values: string[]) => {
        const rows = values.map(j => JSON.stringify([["id", "1"], ["j", j]])).sort();
        await settle(plain, rows);
        await settle(self, rows);
      };
      await both(['{"a": 1}']);
      await admin.query(`UPDATE "${t}" SET j = '{"a":1}' WHERE ctid = (SELECT min(ctid) FROM "${t}")`);
      await both(['{"a": 1}', '{"a":1}']);
      await admin.query(`DELETE FROM "${t}" WHERE j::text = '{"a": 1}'`);
      await both(['{"a":1}']);
      await admin.query(`UPDATE "${t}" SET j = '{"__proto__":1}'`);
      await both(['{"__proto__":1}']);
      await admin.query(`DELETE FROM "${t}"`);
      await both([]);
    } finally {
      await admin.query(`DROP TABLE "${t}"`);
    }
  });

  it("keeps working after a restart", async () => {
    const plain = new Follower(base, `table=${table}`);
    await plain.catchUp();
    await server.stop();
    server = await start();
    await admin.query(`DELETE FROM "${table}" WHERE n = 6`);
    await admin.query(`INSERT INTO "${table}" (${COLS}) VALUES (9, 9.90, 0.3, 5, '{"b": 1, "a": 2}', '{f}', '{9}')`);
    await settle(plain, await wanted());
  });
});
