/**
 * Live queries (`/v1/query`) on partitioned tables and on tables others inherit from (#118).
 *
 * Postgres replicates a row under the table it is stored in: a partition, or the child
 * table it was inserted into. A live query names the parent, so the server has to copy
 * each such change onto the parent before it decides which live queries it touches.
 * Before the fix every live query on a parent kept its first answer forever.
 *
 * Tables that inherit from a parent without being partitions are refused (400) on
 * /v1/query, so only partitions are covered here.
 *
 * Also: column names that differ only by case (`"Id"` and `id`) are different columns in
 * Postgres, and a live query that uses both must be served, not refused as ambiguous.
 *
 * Runs the real server against a live Postgres. The black-box version is
 * test/security/table-kinds.security.ts (in the security suite).
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import {
  LiveQueryStream,
  PostgresWireClient,
  Shape,
  ShapeStream,
  startServer,
  type RowData,
  type RunningSlipstreamServer,
} from "../src/index.ts";
import { PublicationManager } from "../src/pg/publication-manager.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();

function sorted(rows: RowData[]): string {
  return JSON.stringify(
    rows
      .map((r) =>
        JSON.stringify(
          Object.keys(r)
            .sort()
            .map((k) => [k, r[k] === null || r[k] === undefined ? null : String(r[k])])
        )
      )
      .sort()
  );
}

describe("live queries on partitioned and inherited tables (#118)", { skip: !pgAvailable }, () => {
  const tag = `${Date.now().toString(36)}_${Math.floor(Math.random() * 1e6).toString(36)}`;
  const schema = `ets_lqp_${tag}`;
  const slotName = `ets_lqp_slot_${tag}`;
  const pubName = `ets_lqp_pub_${tag}`;
  const t = (name: string) => `"${schema}".${name}`;
  let admin: PostgresWireClient;
  let electric: RunningSlipstreamServer;
  const streams: LiveQueryStream[] = [];

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(`
      CREATE SCHEMA "${schema}";
      CREATE TABLE ${t("events")} (id int, region text, val text, PRIMARY KEY (id, region)) PARTITION BY LIST (region);
      CREATE TABLE ${t("events_eu")} PARTITION OF ${t("events")} FOR VALUES IN ('eu');
      CREATE TABLE ${t("events_us")} PARTITION OF ${t("events")} FOR VALUES IN ('us');
      CREATE TABLE ${t("events_rest")} PARTITION OF ${t("events")} DEFAULT;
      INSERT INTO ${t("events")} VALUES (1, 'eu', 'a'), (2, 'us', 'b');

      CREATE TABLE ${t("regions")} (region text PRIMARY KEY, label text);
      INSERT INTO ${t("regions")} VALUES ('eu', 'Europe'), ('us', 'America'), ('as', 'Asia');


      CREATE TABLE ${t("cased")} ("Id" text, id text PRIMARY KEY);
      INSERT INTO ${t("cased")} VALUES ('UPPER-1', 'lower'), ('UPPER-2', 'other');
      CREATE TABLE ${t("cased_b")} (id text PRIMARY KEY, note text);
      INSERT INTO ${t("cased_b")} VALUES ('lower', 'n1'), ('other', 'n2'), ('UPPER-1', 'not a match');
    `);
    electric = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName: pubName,
      livePollTimeoutMs: 500,
      sseHeartbeatIntervalMs: 300,
    });
  });

  after(async () => {
    for (const s of streams) s.close();
    await electric?.stop();
    if (admin) {
      await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  async function truth(sql: string): Promise<RowData[]> {
    const res = await admin.query(sql);
    return (res[0]?.rows ?? []) as RowData[];
  }

  async function follow(sql: string): Promise<LiveQueryStream> {
    const stream = new LiveQueryStream({ url: `${electric.url}/v1/query`, sql, liveSse: true });
    streams.push(stream);
    await stream.waitForUpToDate();
    return stream;
  }

  /** Waits until the client holds what Postgres answers now, and until a new client does. */
  async function settles(stream: LiveQueryStream, sql: string, what: string): Promise<void> {
    const want = sorted(await truth(sql));
    // The schema check runs every 5 s; some of these changes are only seen by it.
    const deadline = Date.now() + 15000;
    while (sorted(stream.rows) !== want && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 25));
    }
    assert.equal(sorted(stream.rows), want, `${what}: a client that followed`);
    const fresh = new LiveQueryStream({ url: `${electric.url}/v1/query`, sql });
    try {
      assert.equal(sorted(await fresh.waitForUpToDate()), want, `${what}: a new client`);
    } finally {
      fresh.close();
    }
  }

  it("follows writes through the parent and straight into partitions", { timeout: 60_000 }, async () => {
    const queries = [
      `SELECT id, region, val FROM ${t("events")}`,
      `SELECT id, val FROM ${t("events")} WHERE region = 'eu'`,
      `SELECT region, count(*) AS n FROM ${t("events")} GROUP BY region`,
      `SELECT e.id, r.label FROM ${t("events")} e JOIN ${t("regions")} r ON r.region = e.region`,
      `SELECT id, val FROM ${t("events_eu")}`,
    ];
    const followed = await Promise.all(queries.map((q) => follow(q)));
    const check = async (what: string) => {
      for (let i = 0; i < queries.length; i++) await settles(followed[i]!, queries[i]!, `${what} (${queries[i]})`);
    };

    await admin.query(`INSERT INTO ${t("events")} VALUES (3, 'eu', 'c')`);
    await admin.query(`INSERT INTO ${t("events_us")} VALUES (4, 'us', 'd')`);
    await check("inserts");

    await admin.query(`UPDATE ${t("events")} SET val = 'a2' WHERE id = 1`);
    await admin.query(`DELETE FROM ${t("events")} WHERE id = 2`);
    await check("update and delete");

    await admin.query(`UPDATE ${t("events")} SET region = 'us' WHERE id = 3`);
    await check("a row moved to another partition");

    await admin.query(`INSERT INTO ${t("events")} VALUES (5, 'zz', 'default partition')`);
    await check("a row in the default partition");

    await admin.query(`
      CREATE TABLE ${t("events_as")} (id int, region text, val text, PRIMARY KEY (id, region));
      ALTER TABLE ${t("events")} DETACH PARTITION ${t("events_rest")};
      ALTER TABLE ${t("events")} ATTACH PARTITION ${t("events_as")} FOR VALUES IN ('as');
      ALTER TABLE ${t("events")} ATTACH PARTITION ${t("events_rest")} DEFAULT;
    `);
    await admin.query(`INSERT INTO ${t("events")} VALUES (6, 'as', 'new partition')`);
    await check("a write to a partition attached empty");

    await admin.query(`UPDATE ${t("regions")} SET label = 'Asia-Pacific' WHERE region = 'as'`);
    await check("a write to the other side of the join");
  });

  it("stops following a partition once it is detached", { timeout: 60_000 }, async () => {
    const sql = `SELECT id, region, val FROM ${t("events")}`;
    const stream = await follow(sql);
    await admin.query(`
      CREATE TABLE ${t("events_xx")} PARTITION OF ${t("events")} FOR VALUES IN ('xx');
      ALTER TABLE ${t("events")} DETACH PARTITION ${t("events_xx")};
    `);
    await admin.query(`INSERT INTO ${t("events_xx")} VALUES (70, 'xx', 'on its own')`);
    await admin.query(`INSERT INTO ${t("events")} VALUES (71, 'eu', 'kept')`);
    await settles(stream, sql, "a write to the detached table");
    assert.ok(!stream.rows.some((r) => String(r.id) === "70"), "the detached table's row must not appear");

    // Attached again: its changes reach the parent again (its own Relation frame was seen
    // while it stood alone, which must not stop it being looked at once more).
    await admin.query(`ALTER TABLE ${t("events")} ATTACH PARTITION ${t("events_xx")} FOR VALUES IN ('xx')`);
    await admin.query(`INSERT INTO ${t("events_xx")} VALUES (72, 'xx', 'back again')`);
    await settles(stream, sql, "a write to the table attached again");
    assert.ok(stream.rows.some((r) => String(r.id) === "72"), "the reattached table's row must appear");
  });

  it("takes a detached partition's rows out of the parent", { timeout: 60_000 }, async () => {
    const sql = `SELECT id, region, val FROM ${t("events")}`;
    await admin.query(`CREATE TABLE ${t("events_yy")} PARTITION OF ${t("events")} FOR VALUES IN ('yy')`);
    const stream = await follow(sql);
    await admin.query(`INSERT INTO ${t("events_yy")} VALUES (80, 'yy', 'leaves with its table')`);
    await settles(stream, sql, "a write to the partition");
    assert.ok(stream.rows.some((r) => String(r.id) === "80"), "the partition's row must appear");

    await admin.query(`ALTER TABLE ${t("events")} DETACH PARTITION ${t("events_yy")}`);
    // Any write to the detached table sends its new definition; nothing else is needed.
    await admin.query(`INSERT INTO ${t("events_yy")} VALUES (81, 'yy', 'on its own')`);
    await settles(stream, sql, "a write to the detached table");
    assert.ok(!stream.rows.some((r) => String(r.id) === "80"), "the detached table's old row must go");
  });

  it("refetches older queries when a newer one is the first to see a new partition", { timeout: 60_000 }, async () => {
    const older = `SELECT id, region, val FROM ${t("events")}`;
    const stream = await follow(older);
    // Attached with rows and never written to since: no Relation frame announces it.
    await admin.query(`
      CREATE TABLE ${t("events_kr")} (id int, region text, val text, PRIMARY KEY (id, region));
      INSERT INTO ${t("events_kr")} VALUES (95, 'kr', 'was there before');
      ALTER TABLE ${t("events")} ATTACH PARTITION ${t("events_kr")} FOR VALUES IN ('kr');
    `);
    // A different query on the parent reads the catalog and learns of the partition.
    const newer = `SELECT id FROM ${t("events")} WHERE region = 'kr'`;
    await follow(newer);
    await admin.query(`INSERT INTO ${t("events_kr")} VALUES (96, 'kr', 'written after')`);
    await settles(stream, older, "the older query after the newer one saw the partition");
    assert.ok(stream.rows.some((r) => String(r.id) === "95"), "the partition's earlier row must appear");
  });

  it("follows deletes in a table attached later that has no full replica identity", { timeout: 60_000 }, async () => {
    const sql = `SELECT val, count(*) AS n FROM ${t("events")} GROUP BY val`;
    const stream = await follow(sql);
    await admin.query(`
      CREATE TABLE ${t("events_jp")} (id int, region text, val text, PRIMARY KEY (id, region));
      INSERT INTO ${t("events_jp")} VALUES (90, 'jp', 'shared'), (91, 'jp', 'shared');
      ALTER TABLE ${t("events")} ATTACH PARTITION ${t("events_jp")} FOR VALUES IN ('jp');
    `);
    await admin.query(`INSERT INTO ${t("events_jp")} VALUES (92, 'jp', 'shared')`);
    await settles(stream, sql, "a write to a table attached with rows");
    await admin.query(`DELETE FROM ${t("events_jp")} WHERE id = 90`);
    await admin.query(`UPDATE ${t("events_jp")} SET val = 'moved' WHERE id = 91`);
    await settles(stream, sql, "a delete and an update in that table");
  });

  it("follows updates and deletes in a partition attached empty", { timeout: 60_000 }, async () => {
    const sql = `SELECT val, count(*) AS n FROM ${t("events")} GROUP BY val`;
    const stream = await follow(sql);
    const oldHandle = stream.handle;
    await admin.query(`
      CREATE TABLE ${t("events_br")} (id int, region text, val text, PRIMARY KEY (id, region));
      ALTER TABLE ${t("events")} ATTACH PARTITION ${t("events_br")} FOR VALUES IN ('br');
    `);
    // Wait for the schema watcher to force a new registration before writing.
    const deadline = Date.now() + 15000;
    while ((!stream.handle || stream.handle === oldHandle) && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 25));
    }
    assert.ok(stream.handle && stream.handle !== oldHandle, "empty attach must refresh the query");
    await admin.query(`INSERT INTO ${t("events_br")} VALUES (100, 'br', 'twin'), (101, 'br', 'twin')`);
    await settles(stream, sql, "inserts into a partition attached empty");
    await admin.query(`DELETE FROM ${t("events_br")} WHERE id = 100`);
    await admin.query(`UPDATE ${t("events_br")} SET val = 'single' WHERE id = 101`);
    await settles(stream, sql, "a delete and an update in that partition");
  });

  it("starts over when a partition is truncated", { timeout: 60_000 }, async () => {
    const sql = `SELECT id, region, val FROM ${t("events")}`;
    const stream = await follow(sql);
    await admin.query(`TRUNCATE ${t("events_us")}`);
    await settles(stream, sql, "a truncated partition");
    await admin.query(`INSERT INTO ${t("events_us")} VALUES (80, 'us', 'after truncate')`);
    await settles(stream, sql, "a write after the truncate");
  });

  it("refetches both ancestors after truncating a leaf without losing its sibling", { timeout: 60_000 }, async () => {
    await admin.query(`
      CREATE TABLE ${t("tree")} (id int PRIMARY KEY) PARTITION BY RANGE (id);
      CREATE TABLE ${t("branch")} PARTITION OF ${t("tree")} FOR VALUES FROM (0) TO (100) PARTITION BY RANGE (id);
      CREATE TABLE ${t("leaf")} PARTITION OF ${t("branch")} FOR VALUES FROM (0) TO (50);
      CREATE TABLE ${t("sibling")} PARTITION OF ${t("branch")} FOR VALUES FROM (50) TO (100);
      INSERT INTO ${t("tree")} VALUES (1), (51);
    `);
    const branch = `SELECT id FROM ${t("branch")}`;
    const root = `SELECT id FROM ${t("tree")}`;
    const sibling = await follow(`SELECT id FROM ${t("sibling")}`);
    const original = sibling.handle;
    const middle = await follow(branch);
    const top = await follow(root);
    await admin.query(`TRUNCATE ${t("leaf")}`);
    await settles(top, root, "root after leaf truncate");
    await settles(middle, branch, "intermediate parent after leaf truncate");
    assert.equal(sibling.handle, original);
    assert.equal(sorted(sibling.rows), sorted([{ id: 51 }]));
  });

  it("follows every level of a partition tree, whichever is queried first", { timeout: 60_000 }, async () => {
    for (const order of ["top last", "top first"]) {
      const n = (name: string) => t(`${name}_${order.replace(" ", "_")}`);
      await admin.query(`
        CREATE TABLE ${n("deep")} (id int PRIMARY KEY, val text) PARTITION BY RANGE (id);
        CREATE TABLE ${n("deep_a")} PARTITION OF ${n("deep")} FOR VALUES FROM (0) TO (100) PARTITION BY RANGE (id);
        CREATE TABLE ${n("deep_a1")} PARTITION OF ${n("deep_a")} FOR VALUES FROM (0) TO (50) PARTITION BY RANGE (id);
        CREATE TABLE ${n("deep_a1x")} PARTITION OF ${n("deep_a1")} FOR VALUES FROM (0) TO (50);
        CREATE TABLE ${n("deep_a2")} PARTITION OF ${n("deep_a")} FOR VALUES FROM (50) TO (100);
        INSERT INTO ${n("deep")} VALUES (1, 'a'), (51, 'b');
      `);
      const levels = ["deep_a1x", "deep_a1", "deep_a", "deep"].map((name) => `SELECT id, val FROM ${n(name)}`);
      if (order === "top first") levels.reverse();
      const streams: LiveQueryStream[] = [];
      for (const sql of levels) streams.push(await follow(sql));
      const handles = streams.map((s) => s.handle);
      const check = async (what: string) => {
        for (const [i, sql] of levels.entries()) await settles(streams[i]!, sql, `${order}, ${what} (${sql})`);
      };
      await check("before any write");
      await admin.query(`INSERT INTO ${n("deep")} VALUES (2, 'c'), (52, 'd')`);
      await check("an insert");
      await admin.query(`UPDATE ${n("deep_a1x")} SET val = 'e' WHERE id = 1`);
      await admin.query(`DELETE FROM ${n("deep_a")} WHERE id = 2`);
      await check("an update and a delete");
      assert.deepEqual(streams.map((s) => s.handle), handles, "a query was started over");
    }
  });

  it("refetches the levels a leaf leaves when it moves up in the tree", { timeout: 60_000 }, async () => {
    await admin.query(`
      CREATE TABLE ${t("mv")} (id int PRIMARY KEY) PARTITION BY RANGE (id);
      CREATE TABLE ${t("mv_a")} PARTITION OF ${t("mv")} FOR VALUES FROM (0) TO (100) PARTITION BY RANGE (id);
      CREATE TABLE ${t("mv_leaf")} PARTITION OF ${t("mv_a")} FOR VALUES FROM (0) TO (50);
      INSERT INTO ${t("mv")} VALUES (1);
    `);
    const [middleSql, topSql] = [`SELECT id FROM ${t("mv_a")}`, `SELECT id FROM ${t("mv")}`];
    const middle = await follow(middleSql);
    const top = await follow(topSql);
    const first = middle.handle;
    await admin.query(`
      BEGIN;
      ALTER TABLE ${t("mv_a")} DETACH PARTITION ${t("mv_leaf")};
      UPDATE ${t("mv_leaf")} SET id = 101;
      ALTER TABLE ${t("mv")} ATTACH PARTITION ${t("mv_leaf")} FOR VALUES FROM (100) TO (200);
      COMMIT;
      INSERT INTO ${t("mv")} VALUES (102);
    `);
    await settles(middle, middleSql, "the level it left");
    await settles(top, topSql, "the level it is in now");
    await admin.query(`INSERT INTO ${t("mv")} VALUES (103)`);
    await settles(top, topSql, "a write after the move");
    await settles(middle, middleSql, "the level it left, after another write");
    assert.notEqual(middle.handle, first);
  });

  it("follows a table that is queried itself and then attached empty, at every level", { timeout: 60_000 }, async () => {
    await admin.query(`
      CREATE TABLE ${t("ae")} (id int PRIMARY KEY) PARTITION BY RANGE (id);
      CREATE TABLE ${t("ae_a")} PARTITION OF ${t("ae")} FOR VALUES FROM (0) TO (100) PARTITION BY RANGE (id);
      CREATE TABLE ${t("ae_leaf")} (id int PRIMARY KEY);
    `);
    const tables = ["ae_leaf", "ae_a", "ae"];
    const followed = tables.map(
      (table) => new ShapeStream({ url: `${electric.url}/v1/shape`, params: { table: `${schema}.${table}` } })
    );
    const shapes = followed.map((stream) => new Shape(stream));
    try {
      for (const shape of shapes) assert.deepEqual(await shape.rows, []);
      const handles = followed.map((stream) => stream.shapeHandle);
      await admin.query(`ALTER TABLE ${t("ae_a")} ATTACH PARTITION ${t("ae_leaf")} FOR VALUES FROM (0) TO (50)`);
      // The schema check, every 5 s, accepts it while it is empty.
      await new Promise((r) => setTimeout(r, 6500));
      await admin.query(`INSERT INTO ${t("ae")} VALUES (2)`);
      const ids = () => shapes.map((shape) => shape.currentRows.map((r) => r.id));
      const deadline = Date.now() + 8000;
      while (ids().some((rows) => rows.length === 0) && Date.now() < deadline) await new Promise((r) => setTimeout(r, 25));
      assert.deepEqual(ids(), tables.map(() => [2]));
      assert.deepEqual(followed.map((stream) => stream.shapeHandle), handles, "a shape was started over");
    } finally {
      for (const stream of followed) stream.stop();
    }
  });

  it("tells columns that differ only by case apart", { timeout: 60_000 }, async () => {
    const queries = [
      `SELECT "Id", id FROM ${t("cased")} WHERE id = 'lower'`,
      `SELECT "Id" FROM ${t("cased")} WHERE "Id" = 'UPPER-2'`,
      `SELECT c."Id", c.id FROM ${t("cased")} c`,
      `SELECT "Id", id, note FROM ${t("cased")} JOIN ${t("cased_b")} USING (id)`,
      `SELECT * FROM ${t("cased")} JOIN ${t("cased_b")} USING (id)`,
      `SELECT * FROM ${t("cased")} NATURAL JOIN ${t("cased_b")}`,
    ];
    const followed = await Promise.all(queries.map((q) => follow(q)));
    for (let i = 0; i < queries.length; i++) await settles(followed[i]!, queries[i]!, `first answer (${queries[i]})`);
    await admin.query(`UPDATE ${t("cased")} SET "Id" = 'UPPER-1b' WHERE id = 'lower'`);
    await admin.query(`UPDATE ${t("cased")} SET "Id" = 'UPPER-2b' WHERE id = 'other'`);
    await admin.query(`INSERT INTO ${t("cased")} VALUES ('UPPER-2', 'third')`);
    await admin.query(`DELETE FROM ${t("cased")} WHERE id = 'lower'`);
    for (let i = 0; i < queries.length; i++) await settles(followed[i]!, queries[i]!, `after updates (${queries[i]})`);
  });
});

for (const reason of ["the operator manages the publication", "the server's role may not change the publication"]) {
describe(`live queries on a partitioned table when ${reason}`, { skip: !pgAvailable }, () => {
  const manualPublishing = reason.startsWith("the operator");
  const role = `ets_lqm_role_${Math.floor(Math.random() * 1e9).toString(36)}`;
  const serverUrl = new URL(LIVE_PG_URL);
  if (!manualPublishing) serverUrl.username = role;
  const tag = `${Date.now().toString(36)}_${Math.floor(Math.random() * 1e6).toString(36)}`;
  const schema = `ets_lqm_${tag}`;
  const slotName = `ets_lqm_slot_${tag}`;
  const pubName = `ets_lqm_pub_${tag}`;
  const t = (name: string) => `"${schema}".${name}`;
  let admin: PostgresWireClient;
  let electric: RunningSlipstreamServer;
  let manual: PublicationManager;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    // The operator publishes the parent only, so its partitions are published through it
    // and are not listed in the publication themselves.
    await admin.query(`
      CREATE SCHEMA "${schema}";
      CREATE TABLE ${t("events")} (id int, region text, val text, PRIMARY KEY (id, region)) PARTITION BY LIST (region);
      CREATE TABLE ${t("events_eu")} PARTITION OF ${t("events")} FOR VALUES IN ('eu');
      CREATE TABLE ${t("events_us")} PARTITION OF ${t("events")} FOR VALUES IN ('us');
      ALTER TABLE ${t("events")} REPLICA IDENTITY FULL;
      ALTER TABLE ${t("events_eu")} REPLICA IDENTITY FULL;
      ALTER TABLE ${t("events_us")} REPLICA IDENTITY FULL;
      INSERT INTO ${t("events")} VALUES (1, 'eu', 'a'), (2, 'us', 'b');
      CREATE PUBLICATION "${pubName}" FOR TABLE ${t("events")};
    `);
    if (!manualPublishing) {
      await admin.query(`CREATE ROLE "${role}" LOGIN REPLICATION PASSWORD '${decodeURIComponent(serverUrl.password).replaceAll("'", "''")}'`);
      await admin.query(`GRANT USAGE ON SCHEMA "${schema}" TO "${role}"; GRANT SELECT ON ALL TABLES IN SCHEMA "${schema}" TO "${role}"`);
    }
    manual = new PublicationManager({
      databaseUrl: serverUrl.href,
      publicationName: pubName,
      manualTablePublishing: manualPublishing,
    });
    electric = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: serverUrl.href,
      slotName,
      publicationName: pubName,
      publicationManager: manual,
      livePollTimeoutMs: 500,
      sseHeartbeatIntervalMs: 300,
    });
  });

  after(async () => {
    await electric?.stop();
    await manual?.close().catch(() => {});
    if (admin) {
      await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
      await admin.query(`DROP ROLE IF EXISTS "${role}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  it("serves the parent and follows its partitions", { timeout: 60_000 }, async () => {
    const sql = `SELECT id, region, val FROM ${t("events")}`;
    const stream = new LiveQueryStream({ url: `${electric.url}/v1/query`, sql, liveSse: true });
    try {
      // Before the fix the partitions were refused as missing from the publication, and the
      // client kept retrying.
      await Promise.race([
        stream.waitForUpToDate(),
        new Promise((_, reject) =>
          setTimeout(() => reject(new Error("the live query was not served")), 10000)
        ),
      ]);
      const first = await fetch(`${electric.url}/v1/query?${new URLSearchParams({ sql, offset: "-1" })}`);
      const handle = first.headers.get("electric-handle");
      await first.body?.cancel();
      await admin.query(`INSERT INTO ${t("events_us")} VALUES (3, 'us', 'c')`);
      await admin.query(`DELETE FROM ${t("events")} WHERE id = 1`);
      const res = await admin.query(sql);
      const want = sorted((res[0]?.rows ?? []) as RowData[]);
      const deadline = Date.now() + 10000;
      while (sorted(stream.rows) !== want && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 25));
      }
      assert.equal(sorted(stream.rows), want);
      // A query on a partition itself is refused, and must not end the one on its parent.
      const direct = new URLSearchParams({ sql: `SELECT id FROM ${t("events_eu")}`, offset: "-1" });
      const refused = await fetch(`${electric.url}/v1/query?${direct}`);
      assert.equal(refused.status, 400, await refused.text());
      const parent = new URLSearchParams({ sql, offset: "-1" });
      const served = await fetch(`${electric.url}/v1/query?${parent}`);
      assert.equal(served.status, 200);
      assert.equal(served.headers.get("electric-handle"), handle);
      // Postgres would leave out the old rows of this partition, and counts would be wrong.
      await admin.query(`CREATE TABLE ${t("events_asia")} PARTITION OF ${t("events")} FOR VALUES IN ('asia')`);
      if (!manualPublishing) await admin.query(`GRANT SELECT ON ${t("events_asia")} TO "${role}"`);
      const count = new URLSearchParams({ sql: `SELECT val, count(*) AS n FROM ${t("events")} GROUP BY val`, offset: "-1" });
      const incomplete = await fetch(`${electric.url}/v1/query?${count}`);
      assert.equal(incomplete.status, 400);
      assert.match(await incomplete.text(), /events_asia.*replica identity/);
      await admin.query(`ALTER TABLE ${t("events_asia")} REPLICA IDENTITY FULL`);
      const complete = await fetch(`${electric.url}/v1/query?${count}`);
      assert.equal(complete.status, 200, await complete.text());
    } finally {
      stream.close();
    }
  });
});
}
