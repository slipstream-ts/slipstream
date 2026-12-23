/**
 * Names that are ordinary text to Postgres but special to a JavaScript object (issue 306):
 * `__proto__` as a JSON member, a column or an alias, and `toString`, `constructor` and
 * friends as JSON members, columns and table names.
 *
 * `obj["__proto__"] = v` on an ordinary object creates no member, so such a member used to
 * vanish when a value was stored and read back. For subquery shapes and live queries that
 * meant the retraction of a row no longer equalled what was stored: a row on a block list
 * (`NOT IN (SELECT ...)`) was served, and a row whose access was revoked stayed.
 *
 * Runs against a real Postgres (skipped, like the other live suites, when none is reachable).
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { startServer, type RunningSlipstreamServer } from "../src/index.ts";
import {
  CHUNK_LAST_OFFSET_HEADER,
  CHUNK_UP_TO_DATE_HEADER,
  SHAPE_HANDLE_HEADER,
} from "../src/http/headers.ts";
import { getOwn, hasOwn, setOwn } from "../src/own-keys.ts";
import { MessageParser } from "../src/pg/oids.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import type { RelationInfo, RowData, SnapshotProvider } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

type Row = Record<string, unknown>;

/** Follows one shape or live query over HTTP and keeps its rows by key, like a client. */
class Follower {
  readonly rows = new Map<string, Row>();
  private handle: string | undefined;
  private offset = "-1";
  lastStatus = 0;

  private readonly baseUrl: string;
  private readonly path: "/v1/shape" | "/v1/query";
  private readonly params: Record<string, string>;

  constructor(baseUrl: string, path: "/v1/shape" | "/v1/query", params: Record<string, string>) {
    this.baseUrl = baseUrl;
    this.path = path;
    this.params = params;
  }

  /** One request. Resolves to true when the answer says the client is up to date. */
  async step(live: boolean): Promise<boolean> {
    const query: Record<string, string> = { ...this.params, offset: this.offset };
    if (this.handle) query.handle = this.handle;
    if (live) query.live = "true";
    const url = new URL(this.baseUrl + this.path);
    url.search = new URLSearchParams(query).toString();
    const res = await fetch(url);
    this.lastStatus = res.status;
    const text = await res.text();
    if (res.status === 409) {
      this.rows.clear();
      this.handle = undefined;
      this.offset = "-1";
      return false;
    }
    assert.ok(
      res.status === 200 || res.status === 204,
      `${this.path} ${JSON.stringify(this.params)} answered ${res.status}: ${text.slice(0, 300)}`
    );
    this.handle = res.headers.get(SHAPE_HANDLE_HEADER) ?? this.handle;
    this.offset = res.headers.get(CHUNK_LAST_OFFSET_HEADER) ?? this.offset;
    if (text.length > 0) {
      for (const msg of JSON.parse(text) as Array<{
        key?: string;
        value?: Row;
        headers?: { operation?: string; control?: string };
      }>) {
        const op = msg.headers?.operation;
        if (msg.headers?.control === "must-refetch") {
          this.rows.clear();
          this.handle = undefined;
          this.offset = "-1";
          return false;
        }
        if (!op || !msg.key) continue;
        if (op === "delete") {
          this.rows.delete(msg.key);
        } else if (op === "insert") {
          this.rows.set(msg.key, { ...msg.value });
        } else if (op === "update") {
          this.rows.set(msg.key, { ...this.rows.get(msg.key), ...msg.value });
        }
      }
    }
    return res.headers.has(CHUNK_UP_TO_DATE_HEADER);
  }

  /** Reads until up to date, without waiting for new changes. */
  async sync(): Promise<this> {
    for (let i = 0; i < 50; i++) {
      if (await this.step(false)) return this;
    }
    throw new Error("never up to date");
  }

  /** Follows live changes until `done()` holds. */
  async until(done: () => boolean, what: string, timeoutMs = 10_000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (!done()) {
      if (Date.now() > deadline) {
        throw new Error(`timed out waiting for: ${what}; rows: ${JSON.stringify([...this.rows.values()])}`);
      }
      await this.step(true);
    }
  }

  values(column: string): unknown[] {
    return [...this.rows.values()].map((r) => r[column]).sort();
  }
}

/** A shape sends json as text; a live query sends it as a JSON value. */
function asDoc(v: unknown): Row {
  return (typeof v === "string" ? JSON.parse(v) : v) as Row;
}

describe("own-keys helpers", () => {
  it("setOwn stores __proto__ as a member and keeps the prototype", () => {
    const obj: Record<string, unknown> = {};
    setOwn(obj, "__proto__", { polluted: true });
    setOwn(obj, "a", 1);
    assert.equal(Object.getPrototypeOf(obj), Object.prototype);
    assert.deepEqual(Object.keys(obj), ["__proto__", "a"]);
    assert.deepEqual(obj["__proto__"], { polluted: true });
    assert.equal((obj as { polluted?: unknown }).polluted, undefined);
    assert.equal(JSON.stringify(obj), '{"__proto__":{"polluted":true},"a":1}');
    setOwn(obj, "__proto__", 2);
    assert.equal(obj["__proto__"], 2);
    assert.equal(({} as { polluted?: unknown }).polluted, undefined);
  });

  it("getOwn and hasOwn ignore inherited members", () => {
    const obj: Record<string, unknown> = { a: 1 };
    for (const name of ["toString", "constructor", "__proto__", "valueOf", "hasOwnProperty"]) {
      assert.equal(getOwn(obj, name), undefined, name);
      assert.equal(hasOwn(obj, name), false, name);
    }
    const parsed = JSON.parse('{"toString": 1, "__proto__": 2}') as Record<string, unknown>;
    assert.equal(getOwn(parsed, "toString"), 1);
    assert.equal(getOwn(parsed, "__proto__"), 2);
  });

  it("the client's MessageParser keeps a column named __proto__", () => {
    const parser = new MessageParser();
    const out = parser.parse<Array<{ value: Row }>>(
      '[{"value":{"id":"1","__proto__":"p","constructor":"7"}}]',
      { id: { type: "int4" }, __proto__: { type: "text" }, constructor: { type: "int4" } } as never
    );
    const row = out[0]!.value;
    assert.ok(hasOwn(row, "__proto__"));
    assert.equal(row["__proto__"], "p");
    assert.equal(row.constructor, 7);
    assert.equal(Object.getPrototypeOf(row), Object.prototype);
  });
});

describe("/v1/query tablePolicies only match tables they name", () => {
  const itemsRel: RelationInfo = {
    oid: 7001,
    schema: "public",
    table: "items",
    replicaIdentity: "f",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
      { name: "secret", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    ],
  };
  const builtinNames = ["constructor", "toString", "__proto__", "hasOwnProperty", "valueOf"];
  const snapshotProvider: SnapshotProvider = {
    getRelationInfo: async (_schema, table) =>
      table === "items" || builtinNames.includes(table) ? { ...itemsRel, table } : null,
    queryTableSnapshot: async (def) => ({
      relation: { ...itemsRel, table: def.table },
      lsn: 10n,
      rows: [{ id: 1, secret: "HIDDEN-ROW" }] as RowData[],
    }),
  };

  it("a table named like an Object.prototype member is refused, not served unfiltered", async () => {
    const server = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      auth: {
        query: () => ({ tablePolicies: { items: { where: "id = 2" } } }),
      },
    });
    try {
      for (const name of builtinNames) {
        const sql = `SELECT * FROM "${name}"`;
        const res = await fetch(
          `${server.url}/v1/query?sql=${encodeURIComponent(sql)}&offset=-1`
        );
        const body = await res.text();
        assert.ok(!body.includes("HIDDEN-ROW"), `${name}: ${res.status} ${body}`);
        assert.equal(res.status, 400, `${name}: ${body}`);
      }
      const ok = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent("SELECT * FROM items")}&offset=-1`
      );
      assert.equal(ok.status, 200);
      assert.ok(!(await ok.text()).includes("HIDDEN-ROW"));
    } finally {
      await server.stop();
    }
  });
});

const pgAvailable = await probeLivePostgres();

describe("prototype names against Postgres (issue 306)", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36);
  const S = `proto_${tag}`;
  const slotName = `proto_slot_${tag}`;
  const pubName = `proto_pub_${tag}`;
  let admin: PostgresWireClient;
  let server: RunningSlipstreamServer;
  const sql = async (text: string) => {
    await admin.query(text);
  };
  const shape = (params: Record<string, string>) =>
    new Follower(server.url, "/v1/shape", params);
  const query = (text: string) => new Follower(server.url, "/v1/query", { sql: text });

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await sql(`
      CREATE SCHEMA ${S};
      CREATE TABLE ${S}.m (id text PRIMARY KEY, n int NOT NULL, j jsonb);
      CREATE TABLE ${S}.u (k text PRIMARY KEY);
      INSERT INTO ${S}.m VALUES
        ('a', 1, '{"x": 1}'), ('b', 2, '{"x": 2}'), ('c', 3, '{"__proto__": 0, "x": 3}');
      INSERT INTO ${S}.u VALUES ('a'), ('c');
      CREATE TABLE ${S}.c (id int PRIMARY KEY, "__proto__" text, "constructor" int, "toString" text);
      INSERT INTO ${S}.c VALUES (1, 'p1', 7, 't1'), (2, NULL, 8, NULL);
      CREATE TABLE ${S}.d (id int PRIMARY KEY, j jsonb);
      INSERT INTO ${S}.d VALUES (1, '{"a": 1}');
    `);
    server = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName: pubName,
      livePollTimeoutMs: 300,
    });
  });

  after(async () => {
    await server?.stop();
    if (admin) {
      await admin.query(`DROP SCHEMA IF EXISTS ${S} CASCADE`).catch(() => {});
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  it("a shape with NOT IN (SELECT ...) withholds a blocked row whose JSON has a __proto__ member", async () => {
    const where = `id NOT IN (SELECT k FROM ${S}.u)`;
    const f = await shape({ table: `${S}.m`, where }).sync();
    assert.deepEqual(f.values("id"), ["b"]);

    // A new row with such a member appears, then leaves when it is put on the list.
    await sql(`INSERT INTO ${S}.m VALUES ('e', 5, '{"__proto__": {"y": 1}, "z": 1}')`);
    await f.until(() => f.values("id").includes("e"), "row e appears");
    await sql(`INSERT INTO ${S}.u VALUES ('e')`);
    await f.until(() => !f.values("id").includes("e"), "row e leaves");
    assert.deepEqual(f.values("id"), ["b"]);
    assert.deepEqual((await shape({ table: `${S}.m`, where }).sync()).values("id"), ["b"]);
  });

  it("a shape with IN (SELECT ...) drops a row whose access is revoked", async () => {
    const where = `id IN (SELECT k FROM ${S}.u)`;
    await sql(`INSERT INTO ${S}.m VALUES ('g', 7, '{"x": 7, "__proto__": null}'); INSERT INTO ${S}.u VALUES ('g')`);
    const f = await shape({ table: `${S}.m`, where }).sync();
    assert.ok(f.values("id").includes("c") && f.values("id").includes("g"));
    const c = [...f.rows.values()].find((r) => r.id === "c")!;
    assert.deepEqual(asDoc(c.j), JSON.parse('{"x": 3, "__proto__": 0}'));
    assert.ok(hasOwn(asDoc(c.j), "__proto__"));

    await sql(`UPDATE ${S}.m SET n = n + 100 WHERE id = 'g'; DELETE FROM ${S}.u WHERE k = 'g'`);
    await f.until(() => !f.values("id").includes("g"), "row g leaves");
    const fresh = await shape({ table: `${S}.m`, where }).sync();
    assert.ok(!fresh.values("id").includes("g"));
  });

  it("live queries with NOT IN and NOT EXISTS withhold the blocked row", async () => {
    for (const text of [
      `SELECT id, j FROM ${S}.m WHERE id NOT IN (SELECT k FROM ${S}.u)`,
      `SELECT id, j FROM ${S}.m WHERE NOT EXISTS (SELECT 1 FROM ${S}.u WHERE u.k = m.id)`,
    ]) {
      const f = await query(text).sync();
      const expected = (await admin.query(text))[0]!.rows.map((r) => r.id).sort();
      assert.ok(!expected.includes("c"));
      assert.deepEqual(f.values("id"), expected, text);
    }
  });

  it("a live query with IN (SELECT ...) drops a revoked row once, and keeps the member", async () => {
    await sql(`INSERT INTO ${S}.m VALUES ('h', 8, '{"__proto__": 1, "w": 2}'); INSERT INTO ${S}.u VALUES ('h')`);
    const text = `SELECT id, j FROM ${S}.m WHERE id IN (SELECT k FROM ${S}.u)`;
    const f = await query(text).sync();
    const h = [...f.rows.values()].filter((r) => r.id === "h");
    assert.equal(h.length, 1);
    assert.ok(hasOwn(asDoc(h[0]!.j), "__proto__"));

    await sql(`UPDATE ${S}.m SET n = n + 100 WHERE id = 'h'; DELETE FROM ${S}.u WHERE k = 'h'`);
    await f.until(() => !f.values("id").includes("h"), "row h leaves");
    assert.ok(!(await query(text).sync()).values("id").includes("h"));
  });

  it("JSON functions keep members named __proto__", async () => {
    const f = await query(
      `SELECT id, jsonb_build_object('__proto__', n, 'constructor', id) AS o, ` +
        `jsonb_build_object(id, n) AS k FROM ${S}.m WHERE id = 'c'`
    ).sync();
    const row = [...f.rows.values()][0]!;
    assert.deepEqual(Object.keys(asDoc(row.o)).sort(), ["__proto__", "constructor"]);
    assert.equal(asDoc(row.o)["__proto__"], 3);

    const g = await query(`SELECT jsonb_build_object(k, 0) AS o FROM (SELECT '__proto__'::text AS k) s`).sync();
    assert.deepEqual(asDoc([...g.rows.values()][0]!.o), JSON.parse('{"__proto__": 0}'));

    // Text of a JSON object holding an int8 (a bigint in the engine) is exact and does not throw.
    // The right side is text: beside a quoted literal alone, `||` is the jsonb operator and
    // Postgres refuses 'x' as a document.
    const big = await query(
      `SELECT concat(jsonb_build_object('id', b)) AS v, jsonb_build_object('id', b) || 'x'::text AS w ` +
        `FROM (SELECT 9007199254740993::int8 AS b) s`
    ).sync();
    const bigRow = [...big.rows.values()][0]!;
    assert.match(String(bigRow.v), /"id": ?9007199254740993\b/);
    assert.match(String(bigRow.w), /"id": ?9007199254740993\b/);

    const agg = await query(`SELECT jsonb_agg(j ORDER BY n) AS a FROM ${S}.m WHERE id = 'c'`).sync();
    const docs = [...agg.rows.values()][0]!.a as Row[];
    assert.ok(hasOwn(docs[0]!, "__proto__"), JSON.stringify(docs));

    await sql(`INSERT INTO ${S}.m VALUES ('n', 9, '{"nested": {"__proto__": null, "q": 1}}')`);
    const nested = await query(
      `SELECT id, j FROM ${S}.m WHERE id IN ('n') AND id NOT IN (SELECT k FROM ${S}.u)`
    ).sync();
    const inner = asDoc([...nested.rows.values()][0]!.j).nested as Row;
    assert.ok(hasOwn(inner, "__proto__"), JSON.stringify(inner));
    assert.equal(inner["__proto__"], null);
  });

  it("a document with a toString member does not break JSON expressions", async () => {
    const texts = [
      `SELECT id, j || '{"b": 2}'::jsonb AS v FROM ${S}.d`,
      `SELECT id, j - 'a' AS v FROM ${S}.d`,
      `SELECT id, concat(j, 'x') AS v FROM ${S}.d`,
      `SELECT id, concat_ws('-', j, 'x') AS v FROM ${S}.d`,
      `SELECT id, j::text AS v FROM ${S}.d`,
      `SELECT id, j->>'a' AS v FROM ${S}.d WHERE j::text LIKE '%a%'`,
      `SELECT id, j->'toString' AS v FROM ${S}.d`,
    ];
    const followers = [];
    for (const text of texts) followers.push(await query(text).sync());
    const merged = [...followers[0]!.rows.values()][0]!;
    assert.deepEqual(merged.v, { a: 1, b: 2 });

    await sql(`INSERT INTO ${S}.d VALUES (2, '{"toString": 1, "valueOf": 2}')`);
    for (let i = 0; i < texts.length; i++) {
      const f = followers[i]!;
      await f.until(() => f.rows.size === 2, `${texts[i]} sees row 2`);
      const fresh = await query(texts[i]!).sync();
      assert.equal(fresh.lastStatus, 200, texts[i]);
    }
    const row2 = [...followers[0]!.rows.values()].find((r) => r.id === 2)!;
    assert.deepEqual(row2.v, { toString: 1, valueOf: 2, b: 2 });
    const viaArrow = [...followers[6]!.rows.values()].find((r) => r.id === 2)!;
    assert.equal(viaArrow.v, 1);
    const viaArrowNone = [...followers[6]!.rows.values()].find((r) => r.id === 1)!;
    assert.equal(viaArrowNone.v, null);
  });

  it("a column named __proto__ is kept in shapes, filters and changes", async () => {
    const f = await shape({ table: `${S}.c` }).sync();
    for (const row of f.rows.values()) {
      assert.ok(hasOwn(row, "__proto__"), JSON.stringify(row));
      assert.ok(hasOwn(row, "toString"), JSON.stringify(row));
    }
    assert.deepEqual(
      [...f.rows.values()].map((r) => r["__proto__"]).sort(),
      ["p1", null].sort()
    );

    const projected = await shape({ table: `${S}.c`, columns: `id,"__proto__"` }).sync();
    for (const row of projected.rows.values()) {
      assert.deepEqual(Object.keys(row).sort(), ["__proto__", "id"]);
    }

    const eq = await shape({ table: `${S}.c`, where: `"__proto__" = 'p1'` }).sync();
    assert.deepEqual(eq.values("id"), ["1"]);
    const isNull = await shape({ table: `${S}.c`, where: `"__proto__" IS NULL` }).sync();
    assert.deepEqual(isNull.values("id"), ["2"]);
    const byToString = await shape({ table: `${S}.c`, where: `"toString" = 't1'` }).sync();
    assert.deepEqual(byToString.values("id"), ["1"]);

    await sql(`UPDATE ${S}.c SET "__proto__" = 'x' WHERE id = 1`);
    await f.until(
      () => [...f.rows.values()].some((r) => r["__proto__"] === "x"),
      "update of the __proto__ column arrives"
    );
    await sql(`UPDATE ${S}.c SET "__proto__" = 'p1' WHERE id = 1`);
    await f.until(
      () => [...f.rows.values()].some((r) => r["__proto__"] === "p1"),
      "second update arrives"
    );
  });

  it("live queries read and name columns __proto__", async () => {
    const cases: Array<[string, (rows: Row[]) => void]> = [
      [`SELECT id, "__proto__" FROM ${S}.c`, (rows) => {
        assert.deepEqual(rows.map((r) => r["__proto__"]).sort(), ["p1", null].sort());
      }],
      [`SELECT id, "__proto__" AS p FROM ${S}.c`, (rows) => {
        assert.deepEqual(rows.map((r) => r.p).sort(), ["p1", null].sort());
      }],
      [`SELECT id, "constructor" AS "__proto__" FROM ${S}.c`, (rows) => {
        assert.deepEqual(rows.map((r) => r["__proto__"]).sort(), [7, 8]);
      }],
      [`SELECT id FROM ${S}.c WHERE "__proto__" = 'p1'`, (rows) => {
        assert.deepEqual(rows.map((r) => r.id), [1]);
      }],
      [`SELECT "__proto__", count(*) AS n FROM ${S}.c GROUP BY "__proto__"`, (rows) => {
        assert.equal(rows.length, 2);
      }],
      [`SELECT id, "toString" FROM ${S}.c WHERE "toString" IS NULL`, (rows) => {
        assert.deepEqual(rows.map((r) => r.id), [2]);
        assert.equal(rows[0]!.toString, null);
      }],
    ];
    for (const [text, check] of cases) {
      const f = await query(text).sync();
      check([...f.rows.values()]);
    }
  });
});
