/**
 * `/` in live SQL goes by the SQL types of its operands, as in Postgres: `7 / 2` is 3, while
 * `f / 2` is 3.5 for a `float8` column that holds 7. The engine used to go by the values, so a
 * float, real or numeric that happened to be a whole number was divided as an integer.
 */

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import {
  LiveQueryManager,
  PostgresWireClient,
  SqliteShapeLogStore,
  startServer,
  type RelationInfo,
  type RowData,
  type RunningSlipstreamServer,
  type SnapshotProvider,
} from "../src/index.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();

const column = (name: string, typeOid: number, typeName: string, isKey = false) => ({
  name,
  typeOid,
  typeName,
  typeMod: -1,
  isKey,
});
const relation: RelationInfo = {
  oid: 7101,
  schema: "public",
  table: "t",
  replicaIdentity: "f",
  columns: [
    column("id", 23, "int4", true),
    column("g", 23, "int4"),
    column("f", 701, "float8"),
    column("r", 700, "float4"),
    column("n", 1700, "numeric"),
    column("i", 23, "int4"),
    column("b", 20, "int8"),
  ],
};
const tableRows: RowData[] = [
  { id: 1, g: 1, f: 1, r: 1, n: "1", i: 1, b: 1n },
  { id: 2, g: 1, f: 1.5, r: 1.5, n: "1.5", i: 2, b: 2n },
  { id: 3, g: 2, f: 3, r: 3, n: "3", i: 3, b: 3n },
  { id: 4, g: 2, f: 7, r: 7, n: "7", i: 7, b: 7n },
];
const snapshotProvider: SnapshotProvider = {
  getRelationInfo: async (_schema, table) => (table === "t" ? relation : null),
  queryTableSnapshot: async () => ({ relation, rows: tableRows, lsn: 50n }),
};

/** Values as numbers of 6 digits: how many digits a numeric is printed with is not the point. */
function comparable(rows: readonly RowData[]): string[] {
  return rows
    .map((row) =>
      Object.values(row)
        .map((v) => (v === null || v === "" || Number.isNaN(Number(v)) ? String(v) : String(Number(Number(v).toPrecision(6)))))
        .join("|")
    )
    .sort();
}

async function answer(server: RunningSlipstreamServer, sql: string, params?: unknown[]): Promise<RowData[]> {
  const res = await fetch(new URL("/v1/query?format=rows", server.url), {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ sql, ...(params ? { params } : {}) }),
  });
  const body = await res.json();
  assert.equal(res.status, 200, `${sql}: ${JSON.stringify(body)}`);
  return (Array.isArray(body) ? body : (body as { rows: RowData[] }).rows) as RowData[];
}

describe("live SQL divides by type, not by value", () => {
  let server: RunningSlipstreamServer;
  before(async () => {
    server = await startServer({ port: 0, snapshotProvider });
  });
  after(async () => {
    await server.stop();
  });

  /** The value of an expression for the rows 1 to 4 (read from PostgreSQL 17). */
  const cases: Array<[string, number[]]> = [
    ["1 / (4 - f)", [0.333333, 0.4, 1, -0.333333]],
    ["1 / (4 - f * f)", [0.333333, 0.571429, -0.2, -0.0222222]],
    ["0.5::float8 / (4 - f)", [0.166667, 0.2, 0.5, -0.166667]],
    ["r / 2", [0.5, 0.75, 1.5, 3.5]],
    ["n / 2", [0.5, 0.75, 1.5, 3.5]],
    ["n % 2 / 4", [0.25, 0.375, 0.25, 0.25]],
    ["i / 2", [0, 1, 1, 3]],
    ["-i / 2", [0, -1, -1, -3]],
    ["b / 2", [0, 1, 1, 3]],
    ["i / 2.0", [0.5, 1, 1.5, 3.5]],
    ["i::float8 / 2", [0.5, 1, 1.5, 3.5]],
    ["f::int / 2", [0, 1, 1, 3]],
    ["(i / 2)::float8 / 2", [0, 0.5, 0.5, 1.5]],
    ["abs(f) / 2", [0.5, 0.75, 1.5, 3.5]],
    ["ceil(i) / 2", [0.5, 1, 1.5, 3.5]],
    ["CASE WHEN i > 1 THEN i ELSE 1.0 END / 2", [0.5, 1, 1.5, 3.5]],
    ["coalesce(i, f) / 2", [0.5, 1, 1.5, 3.5]],
    ["coalesce(i, 0) / 2", [0, 1, 1, 3]],
    ["(ARRAY[i, 1.5])[1] / 2", [0.5, 1, 1.5, 3.5]],
    ["(SELECT x.f FROM t x WHERE x.id = t.id) / 2", [0.5, 0.75, 1.5, 3.5]],
    ["(SELECT max(x.i) FROM t x) / 2", [3, 3, 3, 3]],
    ["sum(f) OVER (ORDER BY id) / 2", [0.5, 1.25, 2.75, 6.25]],
    ["row_number() OVER (ORDER BY id) / 2", [0, 1, 1, 2]],
  ];
  it("gives Postgres's value for each kind of operand", async () => {
    for (const [expr, expected] of cases) {
      const rows = await answer(server, `SELECT id, ${expr} AS z FROM t`);
      assert.deepEqual(comparable(rows), expected.map((z, i) => `${i + 1}|${z}`), expr);
    }
  });

  it("divides a float by a parameter, and does not guess the type of one", async () => {
    const rows = async (sql: string) => comparable(await answer(server, sql, ["2"]));
    assert.deepEqual(await rows("SELECT id, f / $1 AS z FROM t WHERE id = 4"), ["4|3.5"]);
    // The first use makes $1 a float8 in Postgres, so the second one divides floats too.
    assert.deepEqual(await rows("SELECT $1::float8 AS z, id FROM t WHERE i / $1 = 3.5"), ["2|4"]);
  });

  /** Answers read from PostgreSQL 17, which this engine also gave when it went by the values. */
  const same: Array<[string, string[]]> = [
    ["SELECT id FROM t WHERE -2147483649 / 2 = -1073741824 AND id = 1", ["1"]],
    ["SELECT id FROM t WHERE -2147483648 / 3 = -715827882 AND id = 1", ["1"]],
    // ON sees the two sides of its join, not the other FROM items.
    ["SELECT b.y FROM (SELECT 9.0 AS x) u, (SELECT 7 AS x) a JOIN (SELECT 3 AS y) b ON x / 2 = y", ["3"]],
    // NULLIF(int4, int8) is an int4, so its sum is an int8.
    ["SELECT sum(nullif(i, 0::bigint)) / 2 AS z FROM t WHERE id = 4", ["3"]],
    ["SELECT count(*) AS c FROM t WHERE 1 / 2 = 0", ["4"]],
    // Integer constants that are not decimal.
    ["SELECT id FROM t WHERE 0x80000001 / 2 = 1073741824 AND id = 1", ["1"]],
    // A NULL or quoted constant takes the type of the other arm.
    ["SELECT id FROM (SELECT id, f AS x, f / 2 AS h FROM t UNION ALL SELECT 0, NULL, NULL) q WHERE x / 2 = h AND id = 4", ["4"]],
    ["SELECT id FROM (SELECT id, f AS x, f / 2 AS h FROM t UNION ALL SELECT 0, '1', '1') q WHERE x / 2 = h AND id = 4", ["4"]],
    ["SELECT id FROM t WHERE (coalesce(ARRAY[i], ARRAY[f]))[1] / 2 = f / 2 AND id = 4", ["4"]],
    // Names that differ only by case.
    [`SELECT (SELECT "X".v / 2 FROM (SELECT 7.0 AS v) x) AS z FROM (SELECT 7 AS v) "X"`, ["3"]],
    [`WITH "X" AS (SELECT 7 AS v), x AS (SELECT 7.0 AS v) SELECT v / 2 AS z FROM "X"`, ["3"]],
    ["SELECT id FROM t WHERE (ARRAY[f / 2, 2.5]::int[])[2] = 3 AND id = 4", ["4"]],
    ["SELECT id FROM t WHERE (ARRAY[(f - 2) / 2, 0]::int[])[1] = 2 AND id = 4", ["4"]],
    ["SELECT id FROM t WHERE (ARRAY[(f - 2) / 2, NULL]::int[])[1] = 2 AND id = 4", ["4"]],
    // With two arguments these give a numeric for integers too.
    ["SELECT id FROM t WHERE (round(5, 0) * 0.5)::int = 3 AND (trunc(5, 0) * 0.5)::int = 3 AND id = 4", ["4"]],
    ["SELECT id FROM t WHERE round(log(10, 100000) * 0.5) = 3 AND id = 4", ["4"]],
    // Halves of a float8 are rounded to the even integer, those of a numeric away from zero.
    ["SELECT id FROM t WHERE 1 / (3 - ((f - 2) / 2)::int) > 0 AND id = 4", ["4"]],
    ["SELECT ((f - 2) / 2)::int AS a, round((f - 2) / 2) AS b, ((f - 2) / 2)::int8 AS c FROM t WHERE id = 4", ["2|2|2"]],
    ["SELECT ((2 - f) / 2)::int AS a, (5.0 / 2)::int AS b, (-5.0 / 2)::int AS c, round(-5.0 / 2) AS d FROM t WHERE id = 4", ["-2|3|-3|-3"]],
  ];
  it("leaves the divisions that were right as they were", async () => {
    for (const [sql, expected] of same) assert.deepEqual(comparable(await answer(server, sql)), expected, sql);
  });

  it("keeps an exact quotient of bigints exact", async () => {
    const sql = "SELECT sum(b * 9007199254740993) / 7::bigint = 9007199254740993 AS z FROM t WHERE id = 4";
    assert.deepEqual((await answer(server, sql)).map((r) => String(r.z)), ["true"]);
  });

  it("does not take a type of another schema for the built-in one of that name", async () => {
    const custom = { ...relation, columns: relation.columns.map((c) => (c.name === "f" ? { ...c, isBuiltinType: false } : c)) };
    const manager = new LiveQueryManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider: { getRelationInfo: async () => custom, queryTableSnapshot: async () => ({ relation: custom, rows: tableRows, lsn: 50n }) },
    });
    try {
      const { instance } = await manager.getOrCreateQuery({ sql: "SELECT id, f / 2 AS z FROM t WHERE id = 4" });
      assert.deepEqual(comparable(instance.getCurrentOrderedRows()), ["4|3"]);
    } finally {
      manager.close();
    }
  });

  it("does no work for the columns of a CTE that nothing reads", async () => {
    const levels = Array.from({ length: 40 }, (_, i) => `c${i + 1} AS (SELECT *, * FROM c${i})`);
    const sql = `WITH c0 AS (SELECT 1 AS a), ${levels.join(", ")} SELECT id, f / 2 AS z FROM t WHERE id = 4`;
    assert.deepEqual(comparable(await answer(server, sql)), ["4|3.5"]);
  });

  it("does not convert a parameter it cannot read as a number", async () => {
    const rows = await answer(server, "SELECT id, coalesce($1, 'x') AS x, f / 2 AS z FROM t WHERE id = 4", [{ toString: "foo" }]);
    assert.equal(Number(rows[0]!.z), 3.5);
  });

  it("still refuses to divide by zero", async () => {
    for (const expr of ["i / 0", "f / 0", "n / (id - id)"]) {
      const url = new URL("/v1/query", server.url);
      url.search = new URLSearchParams({ sql: `SELECT id, ${expr} AS z FROM t`, offset: "-1" }).toString();
      const res = await fetch(url);
      assert.equal(res.status, 400, expr);
      assert.match(await res.text(), /division by zero/);
    }
  });
});

describe("answers stored before division went by type", () => {
  for (const [kind, sql, wrong, right] of [
    ["stateless", "SELECT id, f / 2 AS z FROM t", { id: 4, z: 3 }, { id: 4, z: 3.5 }],
    ["stateful", "SELECT g, max(f) / 2 AS z FROM t GROUP BY g", { g: 2, z: 3 }, { g: 2, z: 3.5 }],
    // State of the oldest versions has no signature at all.
    ["unsigned", "SELECT f / 2 AS z, count(*) AS c FROM t GROUP BY f / 2", { z: 3, c: 1 }, { z: 3.5, c: 1 }],
  ] as const) {
    it(`are rebuilt at restart, under the same handle (${kind} query)`, async () => {
      const dir = mkdtempSync(path.join(tmpdir(), "slipstream-division-"));
      const dbPath = path.join(dir, "shapes.db");
      const open = () => {
        const store = new SqliteShapeLogStore(dbPath);
        const manager = new LiveQueryManager({ store, snapshotProvider });
        return { store, manager, close: () => (manager.close(), store.close()) };
      };
      try {
        const old = open();
        const { instance } = await old.manager.getOrCreateQuery({ sql });
        const handle = instance.handle;
        const ivm = old.manager.getIvmStore();
        const state = ivm.getQueryState(handle)!;
        assert.match(state.planSignature ?? "", /number-kinds-1$/);
        const { planSignature, ...unsigned } = state;
        const before = kind === "unsigned" ? "" : planSignature!.replace(/;?number-kinds-1$/, "");
        ivm.saveQueryState({ ...unsigned, ...(before ? { planSignature: before } : {}) });
        old.close();

        const upgraded = open();
        try {
          let snapshots = 0;
          const query = snapshotProvider.queryTableSnapshot;
          snapshotProvider.queryTableSnapshot = (...args) => (snapshots++, query(...args));
          try {
            await upgraded.manager.ensureRehydrated();
          } finally {
            snapshotProvider.queryTableSnapshot = query;
          }
          assert.equal(snapshots, 1, "the stored answer is read from Postgres again");
          const restored = upgraded.manager.getByHandle(handle)!;
          const rows = restored.getCurrentOrderedRows();
          assert.ok(rows.some((r) => JSON.stringify(r) === JSON.stringify(right)), JSON.stringify(rows));
          assert.ok(!rows.some((r) => JSON.stringify(r) === JSON.stringify(wrong)));
          assert.match(upgraded.manager.getIvmStore().getQueryState(handle)?.planSignature ?? "", /number-kinds-1$/);
        } finally {
          upgraded.close();
        }

        // Saved by this version, the state is used as it is.
        const again = open();
        try {
          const query = snapshotProvider.queryTableSnapshot;
          snapshotProvider.queryTableSnapshot = () => assert.fail("no snapshot is needed");
          try {
            await again.manager.ensureRehydrated();
          } finally {
            snapshotProvider.queryTableSnapshot = query;
          }
          assert.ok(again.manager.getByHandle(handle));
        } finally {
          again.close();
        }
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });
  }
});

describe("division next to a live Postgres", { skip: !pgAvailable && "Postgres is not reachable" }, () => {
  const tag = `div_${process.pid}_${Date.now().toString(36)}`;
  const T = `"${tag}".t`;
  let admin: PostgresWireClient;
  let server: RunningSlipstreamServer;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(`
      CREATE SCHEMA "${tag}";
      CREATE TABLE ${T} (id int PRIMARY KEY, g int, f float8, r real, n numeric, i int, b bigint, s smallint);
      INSERT INTO ${T} VALUES (1, 1, 1, 1, 1, 1, 1, 1), (2, 1, 1.5, 1.5, 1.5, 2, 2, 2), (3, 2, 3, 3, 3, 3, 3, 3);
    `);
    server = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName: `ets_slot_${tag}`,
      publicationName: `ets_pub_${tag}`,
    });
  });
  after(async () => {
    await server?.stop();
    if (!admin) return;
    await admin.query(`DROP SCHEMA IF EXISTS "${tag}" CASCADE`).catch(() => {});
    await admin.query(`SELECT pg_drop_replication_slot('ets_slot_${tag}')`).catch(() => {});
    await admin.query(`DROP PUBLICATION IF EXISTS "ets_pub_${tag}"`).catch(() => {});
    await admin.close().catch(() => {});
  });

  const postgres = async (sql: string): Promise<string[]> =>
    comparable(
      ((await admin.query(`SELECT to_json(q)::text AS row FROM (${sql}) q`))[0]?.rows ?? []).map(
        (r) => JSON.parse(String(Object.values(r)[0])) as RowData
      )
    );
  const CHANGES = [
    `INSERT INTO ${T} VALUES (4, 2, 7, 7, 7, 7, 7, 7)`,
    `UPDATE ${T} SET f = 5, r = 5, n = 5, i = 5, b = 5, s = 5 WHERE id = 1`,
    `DELETE FROM ${T} WHERE id = 3`,
  ];
  const eventually = async (read: () => Promise<string[]>, expected: string[], what: string) => {
    const deadline = Date.now() + 8000;
    let got = await read();
    while (JSON.stringify(got) !== JSON.stringify(expected) && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 25));
      got = await read();
    }
    assert.deepEqual(got, expected, what);
  };

  it("queries match at the first answer and after every change", async () => {
    const queries = [
      `SELECT id, 1 / (4.5 - f) AS a, f / 2 AS f, r / 2 AS r, n / 2 AS n, i / 2 AS i, b / 2 AS b, s / 2 AS s FROM ${T}`,
      `SELECT id FROM ${T} WHERE f / 2 = 2.5 OR i / 2 = 1`,
      `SELECT g, sum(f) / 2 AS f, sum(r) / 2 AS r, sum(n) / 2 AS n, sum(i) / 2 AS i, sum(b) / 2 AS b, avg(f) / 2 AS af, avg(i) / 2 AS ai, max(f) / 2 AS m, count(*) / 2 AS c, sum(i / 2) AS si, sum(f / 2) AS sf FROM ${T} GROUP BY g`,
      `SELECT f / 2 AS z, count(*) AS c FROM ${T} GROUP BY f / 2`,
      `SELECT g FROM ${T} GROUP BY g HAVING sum(f) / 4 > 1.2`,
      `SELECT id, x / 2 AS z FROM (SELECT id, 4 - f AS x FROM ${T}) q`,
      `SELECT id, x / 2 AS z FROM (SELECT id, i AS x FROM ${T} UNION ALL SELECT id + 10, f FROM ${T}) q`,
      `WITH c(id, x) AS (SELECT id, n FROM ${T}) SELECT id, x / 2 AS z FROM c`,
      `WITH RECURSIVE c(k, x) AS (SELECT id, f FROM ${T} WHERE id = 1 UNION ALL SELECT k + 1, x / 2 FROM c WHERE k < 3) SELECT k, x FROM c`,
      `SELECT a.id, a.i / b.f AS x, a.i / b.i AS y FROM ${T} a JOIN ${T} b ON b.g = a.g AND b.f / 2 >= a.f / 2`,
      `SELECT a.id, c.x / 2 AS z FROM ${T} a LEFT JOIN (SELECT id, f AS x FROM ${T}) c USING (id)`,
      `SELECT a.id, l.x / 2 AS z FROM ${T} a, LATERAL (SELECT a.f + 1 AS x) l`,
      `SELECT id, (SELECT sum(x.i) / t.f FROM ${T} x WHERE x.g = t.g) AS z FROM ${T} t`,
      `SELECT id FROM ${T} WHERE f / 2 IN (SELECT n / 2 FROM ${T} WHERE id < 4)`,
      `SELECT id, lag(f) OVER (ORDER BY id) / 2 AS p, sum(i) OVER () / 2 AS s FROM ${T}`,
    ];
    for (const sql of queries) {
      assert.deepEqual(comparable(await answer(server, sql)), await postgres(sql), sql);
    }
    for (const change of CHANGES) {
      await admin.query(change);
      for (const sql of queries) {
        await eventually(async () => comparable(await answer(server, sql)), await postgres(sql), `${sql} after ${change}`);
      }
    }
  });

  it("shape filters match too, with and without a subquery", async () => {
    await admin.query(`TRUNCATE ${T}; INSERT INTO ${T} VALUES (1, 1, 1, 1, 1, 1, 1, 1), (2, 1, 1.5, 1.5, 1.5, 2, 2, 2), (3, 2, 3, 3, 3, 3, 3, 3)`);
    const filters = [
      `f / 2 = 2.5 OR f / 2 = 0.5`,
      `n / 2 > 1.4 AND i / 2 < 3`,
      `1 / (4.5 - r) > 0.3`,
      `id IN (SELECT id FROM ${T} WHERE f / 2 > 1.4)`,
      `f / 2 > 1.4 AND id IN (SELECT id FROM ${T} WHERE i / 2 >= 1)`,
    ];
    const read = async (where: string): Promise<string[]> => {
      const ids = new Map<string, number>();
      let offset = "-1";
      let handle = "";
      for (;;) {
        const url = new URL("/v1/shape", server.url);
        url.search = new URLSearchParams({ table: `${tag}.t`, where, offset, ...(handle ? { handle } : {}) }).toString();
        const res = await fetch(url);
        const body = (await res.json()) as Array<{ key: string; value?: RowData; headers: Record<string, string> }>;
        assert.equal(res.status, 200, `${where}: ${JSON.stringify(body)}`);
        handle = res.headers.get("electric-handle")!;
        offset = res.headers.get("electric-offset")!;
        for (const m of body) {
          if (m.headers.operation === "delete") ids.delete(m.key);
          else if (m.headers.operation === "insert") ids.set(m.key, Number(m.value!.id));
        }
        if (body.some((m) => m.headers.control === "up-to-date")) return [...ids.values()].sort().map(String);
      }
    };
    for (const change of ["SELECT 1", ...CHANGES]) {
      await admin.query(change);
      for (const where of filters) {
        await eventually(() => read(where), await postgres(`SELECT id FROM ${T} WHERE ${where}`), `${where} after ${change}`);
      }
    }
  });
});
