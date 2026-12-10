/**
 * Large values, through every kind of change.
 *
 * Postgres stores a value of more than about 2 kB outside the row (TOAST), and when an
 * UPDATE does not touch such a column, logical replication does not send its value
 * again: the new row arrives with a marker in its place. The server has to put the
 * value back from the old row, and gets that old row only because the table's replica
 * identity is FULL. A mistake here is silent and serious: a client's copy of a document,
 * an image or a JSON blob becomes NULL or stays stale, a row that moves into a filtered
 * shape arrives without its large columns, or a filter on the large column is judged on
 * nothing.
 *
 * So one table with incompressible 128 kB text, 64 kB binary and 100 kB JSON columns is
 * put through the changes an application makes (a small column changes, a row moves in
 * and out of filters, the key changes, the large value itself changes, shrinks, becomes
 * NULL, two updates in one transaction, a restart in between), and after each step every
 * client must hold exactly what Postgres holds, byte for byte: plain and filtered shapes,
 * shapes with a column list, shapes that filter on the large column, and live queries
 * that read, measure and filter it.
 *
 * Refusing a definition with a 4xx is a correct answer; serving something else is not.
 */

import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { TargetServer, openAdmin, rowsOf, sleep, uniqueTag } from "./harness.ts";
import { ShapeMirror, type Row } from "./mirror.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";

const pgAvailable = await probeLivePostgres();

/** 128,000 characters that do not compress, so Postgres stores them out of line. */
const BIG = `(SELECT string_agg(md5(random()::text), '') FROM generate_series(1, 4000))`;
const BIN = `decode(${BIG}, 'hex')`;
const DOC = `jsonb_build_object('title', 'doc', 'body', (SELECT string_agg(md5(random()::text), '') FROM generate_series(1, 3000)))`;

interface Client {
  label: string;
  route?: "/v1/query";
  params: (table: string, prefix: string) => Record<string, string>;
  truth: (table: string, prefix: string) => string;
}

const shape = (label: string, params: Record<string, string>, truth: (t: string) => string): Client => ({
  label,
  params: (table) => ({ table, ...params }),
  truth,
});
const live = (label: string, sql: (t: string, prefix: string) => string): Client => ({
  label: `live query: ${label}`,
  route: "/v1/query",
  params: (table, prefix) => ({ sql: sql(table, prefix) }),
  truth: sql,
});

const CLIENTS: Client[] = [
  shape("the whole table", {}, (t) => `SELECT * FROM "${t}"`),
  shape("filtered by a small column (grp = 1)", { where: "grp = 1" }, (t) => `SELECT * FROM "${t}" WHERE grp = 1`),
  shape("filtered by a pattern on a small column", { where: "small LIKE 'keep%'" }, (t) => `SELECT * FROM "${t}" WHERE small LIKE 'keep%'`),
  shape("only the small columns", { columns: "id,small" }, (t) => `SELECT id, small FROM "${t}"`),
  shape("only the key and the large text, filtered (grp = 2)", { columns: "id,big", where: "grp = 2" }, (t) => `SELECT id, big FROM "${t}" WHERE grp = 2`),
  shape("filtered by the large column's length", { where: "length(big) > 100000" }, (t) => `SELECT * FROM "${t}" WHERE length(big) > 100000`),
  shape("filtered by the large column being set", { where: "bin IS NOT NULL AND grp = 1" }, (t) => `SELECT * FROM "${t}" WHERE bin IS NOT NULL AND grp = 1`),
  {
    label: "filtered by a pattern on the large column",
    params: (table, prefix) => ({ table, where: `big LIKE '${prefix}%'` }),
    truth: (t, prefix) => `SELECT * FROM "${t}" WHERE big LIKE '${prefix}%'`,
  },
  live("the large column's length", (t) => `SELECT id, length(big) AS n, small FROM "${t}"`),
  live("the large column itself, filtered", (t) => `SELECT id, big FROM "${t}" WHERE grp = 1`),
  live("sums over the large column per group", (t) => `SELECT grp, count(*) AS c, sum(length(big)) AS total FROM "${t}" GROUP BY grp`),
  live("filtered by a pattern on the large column", (t, prefix) => `SELECT id, small FROM "${t}" WHERE big LIKE '${prefix}%'`),
];

interface Step {
  label: string;
  sql?: (t: string) => string;
  restart?: boolean;
  /** New clients instead of the ones that followed along. */
  fresh?: boolean;
}

const STEPS: Step[] = [
  { label: "first sync" },
  { label: "a small column changes, the large ones are not touched", sql: (t) => `UPDATE "${t}" SET small = small || '!' WHERE id = 1` },
  { label: "a row moves into a filter, its large columns not touched", sql: (t) => `UPDATE "${t}" SET grp = 1 WHERE id = 4` },
  { label: "a row moves out of a filter", sql: (t) => `UPDATE "${t}" SET grp = 2 WHERE id = 1` },
  { label: "a large value is replaced by another", sql: (t) => `UPDATE "${t}" SET big = ${BIG}, doc = ${DOC} WHERE id = 2` },
  { label: "the primary key changes, the large columns not touched", sql: (t) => `UPDATE "${t}" SET id = 100 WHERE id = 3` },
  { label: "a row moves into a pattern filter by its small column", sql: (t) => `UPDATE "${t}" SET small = 'keep me' WHERE id = 5` },
  { label: "a large value becomes NULL, then a small column changes", sql: (t) => `UPDATE "${t}" SET bin = NULL, doc = NULL WHERE id = 6; UPDATE "${t}" SET small = 'x' WHERE id = 6` },
  {
    label: "two updates of one row in one transaction",
    sql: (t) => `BEGIN; UPDATE "${t}" SET grp = 3 - grp WHERE id = 5; UPDATE "${t}" SET small = 'keep z' WHERE id = 5; COMMIT`,
  },
  { label: "an update that changes nothing", sql: (t) => `UPDATE "${t}" SET small = small WHERE id = 4` },
  { label: "a large value shrinks to 20 characters", sql: (t) => `UPDATE "${t}" SET big = left(big, 20) WHERE id = 100` },
  { label: "a NULL becomes a large value again", sql: (t) => `UPDATE "${t}" SET bin = ${BIN} WHERE id = 6` },
  { label: "a row with large values is deleted", sql: (t) => `DELETE FROM "${t}" WHERE id = 2` },
  { label: "a row with large values is inserted", sql: (t) => `INSERT INTO "${t}" SELECT 7, 1, 'seven', ${BIG}, ${BIN}, ${DOC}` },
  { label: "a 4 MB value is inserted", sql: (t) => `INSERT INTO "${t}" SELECT 8, 2, 'huge', repeat('0123456789abcdef', 250000), NULL, NULL` },
  { label: "a small column changes next to the 4 MB value", sql: (t) => `UPDATE "${t}" SET small = 'keep huge', grp = 1 WHERE id = 8` },
  { label: "after a restart, rows move in and out with their large columns not touched", restart: true, sql: (t) => `UPDATE "${t}" SET grp = 3 - grp WHERE id IN (4, 6)` },
  { label: "new clients after all of it", fresh: true },
];

/** A value as it is compared: long ones by length and hash, so a failure stays readable. */
function brief(v: unknown): string | null {
  if (v === null || v === undefined) return null;
  const s = typeof v === "object" ? JSON.stringify(v) : String(v);
  return s.length > 64 ? `${s.length} characters, md5 ${createHash("md5").update(s).digest("hex").slice(0, 12)}` : s;
}

const canon = (row: Row): string =>
  JSON.stringify(
    Object.keys(row)
      .sort()
      .map((k) => [k, brief(row[k])])
  );

describe("large values stay whole through every kind of change", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let server: TargetServer;
  const table = `lv_${uniqueTag().toLowerCase()}`;
  let prefix = "";
  /** Per step and client: undefined when right or refused with a 4xx, else what differs. */
  const verdicts = new Map<string, string | undefined>();
  const failedStatements = new Map<string, string>();
  let startedOver: string[] = [];
  let stored: Record<string, string | null>[] = [];

  const mirrors = (): Map<Client, ShapeMirror> => new Map(CLIENTS.map((c) => [c, new ShapeMirror(() => server.port, c.params(table, prefix), c.route)]));

  /** Waits until the server has stored everything committed so far. */
  async function applied(): Promise<void> {
    const lsn = (await rowsOf(admin, `SELECT pg_current_wal_lsn() AS lsn`))[0]!.lsn!;
    for (const deadline = Date.now() + 20_000; Date.now() < deadline; ) {
      const rows = await rowsOf(admin, `SELECT confirmed_flush_lsn >= '${lsn}'::pg_lsn AS past FROM pg_replication_slots WHERE slot_name = '${server.slotName}'`);
      if (rows[0]?.past === "t") return sleep(300);
      await sleep(50);
    }
    throw new Error("the server did not apply the changes within 20 s");
  }

  async function judge(step: Step, set: Map<Client, ShapeMirror>): Promise<void> {
    await Promise.all([...set.values()].map((m) => m.catchUp()));
    for (const [c, m] of set) {
      const key = `${step.label} | ${c.label}`;
      if (m.refused) {
        verdicts.set(key, /^4\d\d /.test(m.refused) ? undefined : `refused with ${m.refused}`);
        continue;
      }
      const want = (await rowsOf(admin, c.truth(table, prefix))).map(canon).sort();
      const got = [...m.rows.values()].map(canon).sort();
      const missing = want.filter((row) => !got.includes(row));
      const extra = got.filter((row) => !want.includes(row));
      verdicts.set(
        key,
        missing.length || extra.length
          ? `Postgres has ${want.length} rows, the client ${got.length}; not held by the client: ${missing.slice(0, 2).join(" ") || "none"}; held but not in Postgres: ${
              extra.slice(0, 2).join(" ") || "none"
            }`
          : undefined
      );
    }
  }

  before(async () => {
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, grp int, small text, big text, bin bytea, doc jsonb)`);
    // Random text does not compress, so `big` stays out of line; the column default would compress a repeated value inline.
    await admin.query(`INSERT INTO "${table}" SELECT g, 1 + g % 2, 'row ' || g, ${BIG}, ${BIN}, ${DOC} FROM generate_series(1, 6) g`);
    stored = await rowsOf(admin, `SELECT length(big) AS characters, pg_column_size(big) AS stored FROM "${table}" WHERE id = 1`);
    prefix = (await rowsOf(admin, `SELECT left(big, 12) AS p FROM "${table}" WHERE id = 1`))[0]!.p!;
    server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" } });

    const followers = mirrors();
    for (const step of STEPS) {
      if (step.restart) {
        await server.end("SIGTERM");
        server = await TargetServer.start({ resume: server, env: { ELECTRIC_INSECURE: "true" } });
      }
      if (step.sql) {
        try {
          await admin.query(step.sql(table));
        } catch (err) {
          failedStatements.set(step.label, String(err).slice(0, 300));
          await admin.query("ROLLBACK").catch(() => {});
        }
        await applied();
      }
      await judge(step, step.fresh ? mirrors() : followers);
    }
    startedOver = [...followers].filter(([, m]) => m.refetches > 0).map(([c, m]) => `${c.label}: ${m.refetches}`);
  });

  after(async () => {
    await server?.stop().catch(() => {});
    if (admin) {
      await server?.dropReplicationObjects(admin).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  it("the test's large values are stored out of line by Postgres", () => {
    assert.equal(stored[0]?.characters, "128000");
    assert.ok(Number(stored[0]?.stored) >= 100_000, `stored in ${stored[0]?.stored} bytes: the value was compressed`);
  });

  for (const step of STEPS) {
    describe(step.label, () => {
      if (step.sql) {
        it("the application's statement works", () => {
          assert.equal(failedStatements.get(step.label), undefined);
        });
      }
      for (const c of CLIENTS) {
        it(c.label, () => {
          const key = `${step.label} | ${c.label}`;
          assert.ok(verdicts.has(key), "the client was not checked");
          assert.equal(verdicts.get(key), undefined);
        });
      }
    });
  }

  it("no client was made to start over, and the server is still running", () => {
    assert.deepEqual(startedOver, []);
    assert.ok(server.alive(), `the server ended: ${server.logs().slice(-400)}`);
  });
});
