/**
 * Live SQL (`/v1/query`) maps case the way the database does (issue #119): upper(), lower(),
 * initcap(), ILIKE, and LIKE's `_` on characters beyond ASCII.
 *
 * For each database locale, every query is answered by the live query and by Postgres itself,
 * first from the initial rows and again after the same texts arrive through replication. A
 * query the engine can't answer the way Postgres does must be refused with a 400.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import {
  LiveQueryManager,
  PostgresWireClient,
  SqliteShapeLogStore,
  startElectricServer,
  type RelationInfo,
  type RowData,
  type RunningElectricServer,
  type SnapshotProvider,
} from "../src/index.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();

const TEXTS = [
  "straße", "STRASSE", "😀 emoji", "İstanbul", "istanbul", "ISTANBUL", "ıstanbul", "ﬁ", "FI", "école", "école",
  "ÉCOLE", "ΣΊΣΥΦΟΣ", "σίσυφος", "ǆ", "ǅ", "ŉ", "A😀B", "日本語", "ｆｕｌｌ", "ǰ", "ß", "o'neil mc-donald", "éa ça_va",
  "K", "ᾳ", "x²y", "x١a",
];

const quoted = (text: string): string => `'${text.replaceAll("'", "''")}'`;
const value = (expr: string) => `SELECT id, ${expr} AS v FROM t`;
const filter = (where: string) => `SELECT id, s FROM t WHERE ${where}`;

const CASE_MAPPING = [
  value("upper(s)"),
  value("lower(s)"),
  value("upper(lower(s))"),
  value("upper(s) = lower(s)"),
  value("upper(c)"),
  value(`lower(s COLLATE "C")`),
  value("upper(s || '!')"),
  value("s ILIKE 'istanbul'"),
  value("s ILIKE 'σίσυφος'"),
  value("s ILIKE '_stanbul'"),
  value("s ILIKE 'k'"),
  value("s NOT ILIKE '%ß%'"),
  value("c ILIKE 'İSTANBUL'"),
  value("s LIKE '_ emoji'"),
  value("s LIKE 'A_B'"),
  value("s LIKE '___'"),
  value("s ~~* 'ISTANBUL'"),
  value("s ILIKE ANY (ARRAY['istanbul', 'ß'])"),
  filter("upper(s) = 'STRASSE'"),
  filter("upper(s) = 'STRAßE'"),
  filter("lower(s) = 'istanbul'"),
  filter("lower(s) = 'σίσυφοσ'"),
  filter("s ILIKE 'İSTANBUL'"),
  filter("s LIKE '_ emoji'"),
  // A subquery's result keeps its column's collation ("C" here).
  value("upper((SELECT c FROM t t2 WHERE t2.id = t.id))"),
  "SELECT upper((SELECT c FROM t WHERE id = 9)) AS v",
  // ANY and ALL compare under the subquery column's collation when the left side has none.
  "SELECT 'ÉCOLE' ILIKE ANY (SELECT c FROM t WHERE c <> 'ÉCOLE') AS v",
  value("'école' ILIKE ANY (SELECT c FROM t t2 WHERE t2.id = t.id)"),
  "SELECT 'é' < ALL (SELECT c FROM t) AS v",
  // A grouped column or an aggregate keeps the collation of its input ("C" here).
  "SELECT c, upper(c) AS v FROM t GROUP BY c",
  "SELECT id, upper(c) AS v, lower(c) AS w FROM t GROUP BY id, c",
  "SELECT id, upper(max(c)) AS v FROM t GROUP BY id",
  "SELECT c, count(*) AS n FROM t GROUP BY c HAVING upper(c) = c",
  "SELECT c, count(*) AS n FROM t GROUP BY c HAVING max(c) ILIKE 'ÉCOLE'",
  // A derived table's computed column keeps the collation of the expression ("C" here).
  "SELECT id, upper(x) AS v FROM (SELECT id, c || '' AS x FROM t) d",
  "WITH d AS (SELECT id, lower(c) AS x FROM t) SELECT id, upper(x) AS v, x ILIKE 'ÉCOLE' AS w FROM d",
  "SELECT id, upper(x) AS v FROM (SELECT id, c || s AS x FROM t) d",
  "SELECT id, upper(x) AS v FROM (SELECT id, s || '' AS x FROM t) d",
  // An aggregate's FILTER does not give its result a collation.
  "SELECT id, upper(string_agg(s, '') FILTER (WHERE c <> '')) AS v FROM t GROUP BY id",
  // A set operation's column takes the collation of the branch that has one ("C" here).
  "SELECT upper(x) AS v FROM (SELECT 'x'::text AS x UNION SELECT c FROM t) d",
  "SELECT upper(x) AS v FROM (SELECT c AS x FROM t UNION SELECT s FROM t) d",
  // An explicit COLLATE in one branch decides over another branch's column collation (u is ICU).
  `SELECT upper(x) AS v FROM (SELECT u AS x FROM t UNION SELECT s COLLATE "C" FROM t) d`,
  `SELECT x FROM (SELECT c COLLATE "C" AS x FROM t UNION ALL SELECT u FROM t) d ORDER BY x LIMIT 3`,
  // COLLATE "default" is explicit too: the database default decides over c's "C".
  `SELECT upper(x) AS v FROM (SELECT s COLLATE "default" AS x FROM t UNION ALL SELECT c FROM t) d`,
  // A recursive CTE's columns keep the non-recursive term's collation, inside and outside the recursion.
  "WITH RECURSIVE r(id, x, n) AS (SELECT id, c, 1 FROM t UNION ALL SELECT id, lower(x), n + 1 FROM r WHERE n < 2) SELECT id, n, upper(x) AS v FROM r",
  // VALUES columns and set-returning functions keep their expressions' collation.
  `SELECT upper(x) AS v FROM (VALUES ('école' COLLATE "C"), ('straße')) v(x)`,
  "SELECT id, (SELECT upper(x) FROM unnest(ARRAY[t.c]) AS u(x)) AS v FROM t",
  // A USING column keeps its input's collation ("C" here), also under RIGHT and FULL joins.
  "SELECT t.id, upper(c) AS v FROM t JOIN t t2 USING (c)",
  "SELECT t2.id, upper(c) AS v FROM t RIGHT JOIN t t2 USING (c)",
  "SELECT t.id, upper(c) AS v FROM t FULL JOIN t t2 USING (c)",
  "SELECT t.id, c ILIKE 'ÉCOLE' AS v FROM t NATURAL JOIN (SELECT id, c FROM t) t2",
  // A window over an aggregate keeps the aggregate's collation.
  "SELECT upper(first_value(string_agg(c, ',' ORDER BY id)) OVER ()) AS v FROM t",
  "SELECT id, upper(first_value(max(c)) OVER (ORDER BY id)) AS v FROM t GROUP BY id",
  // A number has no collation: length(c) does not give concat() c's "C".
  value("upper(concat(length(c), s))"),
  value("lower(concat(c = 'x', s, octet_length(c)))"),
  // No table: the database default still decides.
  "SELECT upper('straße') AS v, lower('ΣΑΣ') AS w, upper('ﬁ') AS x",
];
const INITCAP = [value("initcap(s)"), value("initcap(c)"), value(`initcap(s COLLATE "C")`)];

interface Suite {
  databaseOptions: string;
  answered: string[];
  refused: Array<[sql: string, message: RegExp]>;
}

const SUITES: Record<string, Suite> = {
  "a libc C.UTF-8 database (one character to one)": {
    databaseOptions: `ENCODING 'UTF8' LOCALE 'C.UTF-8'`,
    answered: [...CASE_MAPPING, ...INITCAP],
    refused: [],
  },
  "a C database (ASCII only)": {
    databaseOptions: `ENCODING 'UTF8' LOCALE 'C'`,
    answered: [...CASE_MAPPING, ...INITCAP],
    refused: [],
  },
  "a builtin C.UTF-8 database (Postgres 17 and later)": {
    databaseOptions: `ENCODING 'UTF8' LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8' LOCALE 'C'`,
    answered: [...CASE_MAPPING, ...INITCAP],
    refused: [],
  },
  "an ICU en-US database (full Unicode rules)": {
    databaseOptions: `ENCODING 'UTF8' LOCALE_PROVIDER icu ICU_LOCALE 'en-US' LOCALE 'C'`,
    // initcap() of a "C" column or under COLLATE "C" does not use ICU.
    answered: [...CASE_MAPPING, INITCAP[1]!, INITCAP[2]!],
    refused: [[INITCAP[0]!, /initcap\(\) under collation .{1,3}en-US/]],
  },
};

const canonicalRow = (row: Record<string, unknown>) =>
  Object.keys(row)
    .sort()
    .map((k) => {
      const v = row[k];
      const text = v === null || v === undefined ? "null" : String(v);
      return `${k}=${text === "true" ? "t" : text === "false" ? "f" : text}`;
    })
    .join("|");

interface LiveAnswer {
  status: number;
  body: string;
  handle: string;
  offset: string;
  rows: Map<string, Record<string, unknown>>;
}

async function pull(baseUrl: string, sql: string, answer: LiveAnswer): Promise<void> {
  for (let i = 0; i < 50; i++) {
    const params = new URLSearchParams({ sql, offset: answer.offset });
    if (answer.handle) params.set("handle", answer.handle);
    const res = await fetch(`${baseUrl}/v1/query?${params}`);
    answer.status = res.status;
    answer.body = await res.text();
    if (res.status !== 200) return;
    answer.handle = res.headers.get("electric-handle") ?? answer.handle;
    answer.offset = res.headers.get("electric-offset") ?? answer.offset;
    for (const message of JSON.parse(answer.body) as Array<{
      key?: string;
      value?: Record<string, unknown>;
      headers?: { operation?: string };
    }>) {
      const operation = message.headers?.operation;
      if (!operation || message.key === undefined) continue;
      if (operation === "delete") answer.rows.delete(message.key);
      else answer.rows.set(message.key, { ...(answer.rows.get(message.key) ?? {}), ...message.value });
    }
    if (res.headers.has("electric-up-to-date")) return;
  }
}

for (const [title, suite] of Object.entries(SUITES)) {
  describe(`live SQL maps case as Postgres does in ${title}`, { skip: !pgAvailable }, () => {
    const tag = `${Date.now().toString(36)}${Math.floor(Math.random() * 1e6).toString(36)}`;
    const database = `ets_lcm_${tag}`;
    let owner: PostgresWireClient | undefined;
    let admin: PostgresWireClient | undefined;
    let electric: RunningElectricServer | undefined;
    let unavailable: string | undefined;
    const answers = new Map<string, LiveAnswer>();
    const problems = new Map<string, string[]>();

    const truth = async (sql: string) =>
      ((await admin!.query(sql))[0]?.rows ?? []).map((r) => canonicalRow(r as Record<string, unknown>)).sort();
    const live = (sql: string) => [...answers.get(sql)!.rows.values()].map(canonicalRow).sort();

    async function pullAll(sqls: string[]): Promise<void> {
      for (let i = 0; i < sqls.length; i += 12) {
        await Promise.all(sqls.slice(i, i + 12).map((sql) => pull(electric!.url, sql, answers.get(sql)!)));
      }
    }

    async function compare(phase: string, sqls: string[]): Promise<string[]> {
      const differing: string[] = [];
      for (const sql of sqls) {
        if (answers.get(sql)!.status !== 200) continue;
        const want = await truth(sql);
        const got = live(sql);
        const missing = want.filter((r) => !got.includes(r));
        const extra = got.filter((r) => !want.includes(r));
        if (missing.length || extra.length) {
          differing.push(sql);
          problems.set(`${phase}\n${sql}`, [`Postgres only: ${missing.join("  ")}`, `live only:     ${extra.join("  ")}`]);
        } else {
          problems.delete(`${phase}\n${sql}`);
        }
      }
      return differing;
    }

    before(async () => {
      owner = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
      await owner.connect();
      try {
        await owner.query(`CREATE DATABASE "${database}" TEMPLATE template0 ${suite.databaseOptions}`);
      } catch (err) {
        // A server without ICU or without the C.UTF-8 locale has no such database to compare with.
        unavailable = `this server can't create the database: ${String(err).slice(0, 200)}`;
        return;
      }
      const url = new URL(LIVE_PG_URL);
      url.pathname = `/${database}`;
      admin = PostgresWireClient.fromUrl(url.toString(), false);
      await admin.connect();
      await admin.query(`CREATE TABLE t (id int PRIMARY KEY, s text, c text COLLATE "C", u text COLLATE "und-x-icu")`);
      await admin.query(`INSERT INTO t VALUES ${TEXTS.map((text, k) => `(${k}, ${quoted(text)}, ${quoted(text)})`).join(", ")}`);
      await admin.query(`UPDATE t SET u = s`);

      electric = await startElectricServer({
        port: 0,
        hostname: "127.0.0.1",
        databaseUrl: url.toString(),
        slotName: `ets_lcm_slot_${tag}`,
        publicationName: `ets_lcm_pub_${tag}`,
        livePollTimeoutMs: 300,
      });

      const all = [...suite.answered, ...suite.refused.map(([sql]) => sql)];
      for (const sql of all) answers.set(sql, { status: 0, body: "", handle: "", offset: "-1", rows: new Map() });
      await pullAll(all);
      for (const sql of suite.answered) {
        const answer = answers.get(sql)!;
        if (answer.status !== 200) problems.set(sql, [`first answer: ${answer.status} ${answer.body.slice(0, 200)}`]);
      }
      await compare("first answer", suite.answered);

      // The same texts as new rows, and every old row takes its neighbour's text: each text now
      // reaches each query through replication, as an insert and as an update.
      await admin.query(
        `BEGIN; INSERT INTO t VALUES ${TEXTS.map((text, k) => `(${1000 + k}, ${quoted(text)}, ${quoted(text)})`).join(", ")}; ` +
          TEXTS.map((_, k) => {
            const next = quoted(TEXTS[(k + 1) % TEXTS.length]!);
            return `UPDATE t SET s = ${next}, c = ${next} WHERE id = ${k};`;
          }).join(" ") +
          " COMMIT;"
      );
      let differing = suite.answered.filter((sql) => answers.get(sql)!.status === 200);
      for (const deadline = Date.now() + 20_000; differing.length > 0 && Date.now() < deadline; ) {
        await new Promise((r) => setTimeout(r, 150));
        await pullAll(differing);
        differing = await compare("after changes", differing);
      }
    });

    after(async () => {
      await electric?.stop().catch(() => {});
      await admin?.close().catch(() => {});
      await owner?.query(`DROP DATABASE IF EXISTS "${database}" WITH (FORCE)`).catch(() => {});
      await owner?.close().catch(() => {});
    });

    it(`answers ${suite.answered.length} queries exactly as Postgres does, before and after changes`, (t) => {
      if (unavailable) return t.skip(unavailable);
      const report = [...problems].map(([sql, lines]) => `${sql}\n    ${lines.join("\n    ")}`);
      assert.deepEqual(report, [], `${report.length} queries differ from Postgres`);
    });

    it(`refuses ${suite.refused.length} queries it can't answer as Postgres would with a 400`, (t) => {
      if (unavailable) return t.skip(unavailable);
      const wrong = suite.refused
        .filter(([sql, message]) => answers.get(sql)!.status !== 400 || !message.test(answers.get(sql)!.body))
        .map(([sql]) => `${sql}\n    ${answers.get(sql)!.status} ${answers.get(sql)!.body.slice(0, 200)}`);
      assert.deepEqual(wrong, []);
    });
  });
}

describe("live queries kept on disk from before the case-mapping change", () => {
  const rel: RelationInfo = {
    oid: 9701,
    schema: "public",
    table: "words",
    replicaIdentity: "f",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
      { name: "s", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    ],
    defaultCollation: { name: "C.UTF-8", byteOrder: true, asciiCase: false, caseRules: "simple", deterministic: true },
  };
  const rows: RowData[] = [
    { id: 1, s: "straße" },
    { id: 2, s: "STRASSE" },
  ];

  for (const [mode, sql] of [
    ["stateless", "SELECT id, s FROM words WHERE upper(s) = 'STRASSE'"],
    ["dbsp", "SELECT count(*) AS n FROM words WHERE upper(s) = 'STRASSE'"],
  ] as const) {
    it(`rebuilds a ${mode} query's rows from a snapshot once, keeping its handle`, async () => {
      const dbPath = path.join(fs.mkdtempSync(path.join(os.tmpdir(), "electric-ts-case-upgrade-")), "shapes.db");
      let snapshots = 0;
      const snapshotProvider: SnapshotProvider = {
        async getRelationInfo(_schema, table) {
          return table === "words" ? rel : null;
        },
        async queryTableSnapshot() {
          snapshots++;
          return { relation: rel, lsn: 20n, rows };
        },
      };

      let handle = "";
      const store1 = new SqliteShapeLogStore(dbPath);
      const manager1 = new LiveQueryManager({ store: store1, snapshotProvider });
      try {
        const { instance } = await manager1.getOrCreateQuery({ sql });
        handle = instance.handle;
        const ivm = manager1.getIvmStore();
        const persisted = ivm.getQueryState(handle)!;
        assert.equal(persisted.executionMode, mode);
        // State as the previous release stored it: a stateless query had no plan signature, a
        // circuit had the v6 one.
        ivm.saveQueryState({
          handle: persisted.handle,
          queryKey: persisted.queryKey,
          executionMode: persisted.executionMode,
          lastAppliedLsn: persisted.lastAppliedLsn,
          fences: persisted.fences,
          ...(mode === "dbsp" ? { planSignature: persisted.planSignature!.replace(/^v\d+:/, "v6:") } : {}),
        });
      } finally {
        manager1.close();
        store1.close();
      }

      const restart = async (): Promise<number> => {
        const before = snapshots;
        const store = new SqliteShapeLogStore(dbPath);
        const manager = new LiveQueryManager({ store, snapshotProvider });
        try {
          await manager.ensureRehydrated();
          assert.ok(manager.getByHandle(handle), "the query keeps its handle");
        } finally {
          manager.close();
          store.close();
        }
        return snapshots - before;
      };
      assert.equal(await restart(), 1, "state from before the change is rebuilt from a snapshot");
      assert.equal(await restart(), 0, "current state is reattached without a snapshot");
    });
  }

  it("fetches table metadata saved without case rules again before rebuilding", async () => {
    const icu = {
      name: "en-US-x-icu",
      byteOrder: false,
      asciiCase: false,
      caseRules: "full" as const,
      deterministic: true,
    };
    const current: RelationInfo = { ...rel, defaultCollation: icu, catalogVersion: 3 };
    // What the previous release saved: no case rules, catalog version 2.
    const { caseRules: _dropped, ...withoutRules } = icu;
    const old: RelationInfo = { ...rel, defaultCollation: withoutRules, catalogVersion: 2 };
    const dbPath = path.join(fs.mkdtempSync(path.join(os.tmpdir(), "electric-ts-case-catalog-")), "shapes.db");
    let served = old;
    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_schema, table) {
        return table === "words" ? served : null;
      },
      async queryTableSnapshot() {
        return { relation: served, lsn: 20n, rows };
      },
    };
    const sql = "SELECT id, upper(s) AS u FROM words";

    let handle = "";
    const store1 = new SqliteShapeLogStore(dbPath);
    const manager1 = new LiveQueryManager({ store: store1, snapshotProvider });
    try {
      const { instance } = await manager1.getOrCreateQuery({ sql });
      handle = instance.handle;
    } finally {
      manager1.close();
      store1.close();
    }

    served = current;
    const store2 = new SqliteShapeLogStore(dbPath);
    const manager2 = new LiveQueryManager({ store: store2, snapshotProvider });
    try {
      await manager2.ensureRehydrated();
      const restored = manager2.getByHandle(handle);
      assert.ok(restored, "the query keeps its handle");
      assert.deepEqual(
        restored.getCurrentOrderedRows().map((r) => r.u).sort(),
        ["STRASSE", "STRASSE"]
      );
      const fences = manager2.getIvmStore().getQueryState(handle)?.fences ?? [];
      assert.deepEqual(
        fences.map((f) => f.relation.catalogVersion),
        [3],
        "the refreshed metadata is what is saved"
      );
    } finally {
      manager2.close();
      store2.close();
    }
  });
});

describe("restoring queries while Postgres is unreachable", () => {
  it("keeps a query whose table metadata must be fetched again, and restores it later", async () => {
    const rel: RelationInfo = {
      oid: 9702,
      schema: "public",
      table: "words",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
        { name: "s", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
      defaultCollation: { name: "en-US-x-icu", byteOrder: false, asciiCase: false, caseRules: "full", deterministic: true },
      catalogVersion: 3,
    };
    const { caseRules: _dropped, ...withoutRules } = rel.defaultCollation!;
    const old: RelationInfo = { ...rel, defaultCollation: withoutRules, catalogVersion: 2 };
    const rows: RowData[] = [{ id: 1, s: "straße" }];
    let served = old;
    let reachable = true;
    const down = () => new Error("PostgreSQL stream ended by server");
    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_schema, table) {
        if (!reachable) throw down();
        return table === "words" ? served : null;
      },
      async queryTableSnapshot() {
        if (!reachable) throw down();
        return { relation: served, lsn: 20n, rows };
      },
    };
    const dbPath = path.join(fs.mkdtempSync(path.join(os.tmpdir(), "electric-ts-case-outage-")), "shapes.db");
    const sql = "SELECT id, upper(s) AS u FROM words";
    let handle = "";
    const store1 = new SqliteShapeLogStore(dbPath);
    const manager1 = new LiveQueryManager({ store: store1, snapshotProvider });
    try {
      handle = (await manager1.getOrCreateQuery({ sql })).instance.handle;
    } finally {
      manager1.close();
      store1.close();
    }

    served = rel;
    reachable = false;
    const store2 = new SqliteShapeLogStore(dbPath);
    const manager2 = new LiveQueryManager({ store: store2, snapshotProvider });
    try {
      await assert.rejects(manager2.ensureRehydrated(), /stream ended by server/);
      assert.ok(store2.getShapeMeta(handle), "the stored query is not deleted");
      assert.ok(manager2.getIvmStore().getQueryState(handle), "nor is its saved state");
      reachable = true;
      await manager2.ensureRehydrated();
      const restored = manager2.getByHandle(handle);
      assert.ok(restored, "the query keeps its handle");
      assert.deepEqual(restored.getCurrentOrderedRows().map((r) => r.u), ["STRASSE"]);
    } finally {
      manager2.close();
      store2.close();
    }
  });
});

describe("a query that reads no table", () => {
  it("fails, rather than guessing case rules, while the database's collation can't be read", async () => {
    const dbPath = path.join(fs.mkdtempSync(path.join(os.tmpdir(), "electric-ts-case-tableless-")), "shapes.db");
    let reachable = false;
    const snapshotProvider: SnapshotProvider = {
      async queryTableSnapshot() {
        throw new Error("no table is read");
      },
      async getDatabaseDefaultCollation() {
        if (!reachable) throw new Error("connection reset");
        return { name: "en-US-x-icu", byteOrder: false, asciiCase: false, caseRules: "full", deterministic: true };
      },
    };
    const store = new SqliteShapeLogStore(dbPath);
    const manager = new LiveQueryManager({ store, snapshotProvider });
    try {
      const sql = "SELECT upper('straße') AS v";
      await assert.rejects(manager.getOrCreateQuery({ sql }), /connection reset/);
      reachable = true;
      const { instance } = await manager.getOrCreateQuery({ sql });
      assert.deepEqual(instance.getCurrentOrderedRows().map((r) => r.v), ["STRASSE"]);
    } finally {
      manager.close();
      store.close();
    }
  });

  it("keeps a stored query when the collation lookup fails during a restart", async () => {
    const dbPath = path.join(fs.mkdtempSync(path.join(os.tmpdir(), "electric-ts-case-tableless-restart-")), "shapes.db");
    let reachable = true;
    const snapshotProvider: SnapshotProvider = {
      async queryTableSnapshot() {
        throw new Error("no table is read");
      },
      async getDatabaseDefaultCollation() {
        if (!reachable) throw new Error("connection reset");
        return { name: "en-US-x-icu", byteOrder: false, asciiCase: false, caseRules: "full", deterministic: true };
      },
    };
    const sql = "SELECT upper('straße') AS v";
    let handle = "";
    const store1 = new SqliteShapeLogStore(dbPath);
    const manager1 = new LiveQueryManager({ store: store1, snapshotProvider });
    try {
      handle = (await manager1.getOrCreateQuery({ sql })).instance.handle;
    } finally {
      manager1.close();
      store1.close();
    }

    reachable = false;
    const store2 = new SqliteShapeLogStore(dbPath);
    const manager2 = new LiveQueryManager({ store: store2, snapshotProvider });
    try {
      await assert.rejects(manager2.ensureRehydrated(), /connection reset/);
      assert.ok(store2.getShapeMeta(handle), "the stored query is not deleted");
      reachable = true;
      await manager2.ensureRehydrated();
      const restored = manager2.getByHandle(handle);
      assert.ok(restored, "the query keeps its handle once the lookup works");
      assert.deepEqual(restored.getCurrentOrderedRows().map((r) => r.v), ["STRASSE"]);
    } finally {
      manager2.close();
      store2.close();
    }
  });
});
