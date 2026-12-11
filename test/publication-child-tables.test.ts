/**
 * Issue #110: the first shape on a parent table made the application's own UPDATE and
 * DELETE fail on its child tables (Postgres 55000: "cannot update table ... because it
 * does not have a replica identity and publishes updates").
 *
 * - `ALTER PUBLICATION ... ADD TABLE parent` without ONLY also adds every table that
 *   inherits from it, with whatever replica identity it has (the default, which for an
 *   inherited child is nothing: INHERITS copies no primary key).
 * - Postgres publishes every partition of a published partitioned table, including
 *   partitions created later, and a new partition of a table without a primary key has
 *   no replica identity.
 *
 * The PublicationManager now publishes only the tables registered with it (ONLY), refuses
 * a partitioned table without a primary key, and refuses a table that others inherit from
 * unless those tables are registered in the same pass (they are then published with
 * REPLICA IDENTITY FULL). A parent that gains an unregistered child is given up on the next
 * pass. Refusals are `unsupported_table`, a 400 on /v1/shape and /v1/query.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import {
  DbConfigurationError,
  PublicationManager,
  type PublishedRelation,
} from "../src/pg/publication-manager.ts";
import {
  startElectricServer,
  type RunningElectricServer,
} from "../src/http/server.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function refusal(p: Promise<unknown>): Promise<DbConfigurationError> {
  const err = await p.then(
    () => assert.fail("expected the table to be refused"),
    (e: unknown) => e
  );
  assert.ok(err instanceof DbConfigurationError, `unexpected error: ${String(err)}`);
  assert.equal(err.type, "unsupported_table");
  return err;
}

describe("PublicationManager: child tables (#110)", { skip: !pgAvailable }, () => {
  const tag = `${Date.now().toString(36)}_${process.pid}`;
  const schema = `childtables_${tag}`;
  const publicationName = `childtables_pub_${tag}`;
  let admin: PostgresWireClient;
  const managers: PublicationManager[] = [];
  const alterSql: string[] = [];

  function manager(onRemove?: (rels: PublishedRelation[]) => void): PublicationManager {
    const pm = new PublicationManager({
      databaseUrl: LIVE_PG_URL,
      publicationName,
      onRemoveShapesForRelations: onRemove,
      onAlterPublication: (sql) => alterSql.push(sql),
    });
    managers.push(pm);
    return pm;
  }

  async function rel(table: string): Promise<PublishedRelation> {
    const res = await admin.query(`SELECT '"${schema}"."${table}"'::regclass::oid AS oid`);
    return { oid: Number(res[0]!.rows[0]!.oid), schema, table };
  }

  async function published(): Promise<string[]> {
    const res = await admin.query(
      `SELECT c.relname FROM pg_publication_rel pr
         JOIN pg_publication p ON p.oid = pr.prpubid
         JOIN pg_class c ON c.oid = pr.prrelid
        WHERE p.pubname = '${publicationName}' ORDER BY 1`
    );
    return res[0]!.rows.map((r) => r.relname!);
  }

  async function replident(table: string): Promise<string> {
    const res = await admin.query(
      `SELECT relreplident FROM pg_class WHERE oid = '"${schema}"."${table}"'::regclass`
    );
    return res[0]!.rows[0]!.relreplident!;
  }

  /** The application's own statements: none may fail with 55000. */
  async function appWrites(sql: string[]): Promise<void> {
    for (const s of sql) await admin.query(s);
  }

  async function eventually(check: () => Promise<boolean>, ms: number, what: string): Promise<void> {
    const deadline = Date.now() + ms;
    while (!(await check())) {
      if (Date.now() > deadline) assert.fail(`timed out waiting for: ${what}`);
      await sleep(50);
    }
  }

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(`CREATE SCHEMA "${schema}"`);
    await admin.query(`CREATE PUBLICATION "${publicationName}"`);
    await admin.query(`SET search_path = "${schema}"`);
  });

  after(async () => {
    for (const pm of managers) await pm.close().catch(() => {});
    await admin.query(`DROP PUBLICATION IF EXISTS "${publicationName}"`).catch(() => {});
    await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
    await admin.close().catch(() => {});
  });

  it("adds and drops tables with ONLY", async () => {
    await admin.query(`CREATE TABLE plain (id int PRIMARY KEY, val text)`);
    const pm = manager();
    const plain = await rel("plain");
    await pm.addShape("plain-1", plain);
    await pm.removeShape("plain-1");
    const ours = alterSql.filter((s) => s.includes(`"${schema}"."plain"`));
    assert.deepEqual(
      ours.map((s) => s.replace(/^ALTER PUBLICATION "[^"]+" /, "")),
      [`ADD TABLE ONLY "${schema}"."plain"`, `DROP TABLE ONLY "${schema}"."plain"`]
    );
    await pm.close();
  });

  it("refuses a parent whose children are not registered, and publishes neither", async () => {
    await admin.query(`CREATE TABLE inh (id int PRIMARY KEY, val text)`);
    await admin.query(`CREATE TABLE inh_kid (extra text) INHERITS (inh)`);
    await admin.query(`INSERT INTO inh_kid VALUES (1, 'a', 'x'), (2, 'b', 'y')`);
    const pm = manager();
    const err = await refusal(pm.addShape("inh-1", await rel("inh")));
    assert.match(err.message, /inherit from it/);
    assert.match(err.message, /inh_kid/);
    assert.deepEqual(await published(), []);
    await appWrites([
      `UPDATE inh_kid SET val = 'changed' WHERE id = 1`,
      `UPDATE inh SET val = 'changed too' WHERE id = 1`,
      `DELETE FROM inh_kid WHERE id = 2`,
    ]);
    await pm.close();
  });

  it("publishes a parent registered together with its children, each with REPLICA IDENTITY FULL", async () => {
    await admin.query(`CREATE TABLE fam (id int PRIMARY KEY, val text)`);
    await admin.query(`CREATE TABLE fam_kid (extra text) INHERITS (fam)`);
    await admin.query(`CREATE TABLE fam_grandkid (more text) INHERITS (fam_kid)`);
    await admin.query(`INSERT INTO fam_grandkid VALUES (1, 'a', 'x', 'y')`);
    const removed: PublishedRelation[][] = [];
    const pm = manager((rels) => removed.push(rels));
    // What ShapeManager does for a parent and its descendants: one registration each, at once.
    const [fam, kid, grandkid] = [await rel("fam"), await rel("fam_kid"), await rel("fam_grandkid")];
    await Promise.all([
      pm.addShape("fam-1", fam),
      pm.addShape("fam-1:part:kid", kid),
      pm.addShape("fam-1:part:grandkid", grandkid),
    ]);
    assert.deepEqual(await published(), ["fam", "fam_grandkid", "fam_kid"]);
    for (const t of ["fam", "fam_kid", "fam_grandkid"]) assert.equal(await replident(t), "f", t);
    await appWrites([
      `UPDATE fam SET val = 'b'`,
      `UPDATE fam_grandkid SET more = 'z'`,
      `DELETE FROM fam_kid`,
    ]);
    assert.equal(removed.length, 0);

    // Another registration of the parent alone (a live query, say) does not get the
    // children's rows: it is refused, and the shape that brought them keeps its tables.
    const lone = await refusal(pm.addShape("lq-fam", fam));
    assert.match(lone.message, /inherit from it/);
    assert.deepEqual(await published(), ["fam", "fam_grandkid", "fam_kid"]);
    assert.equal(removed.length, 0);
    await pm.addShape("fam-1", fam); // still registered and served

    // A child created later is not published (ONLY), so the application can write to it.
    // The parent's shapes would miss its rows, so the next pass gives the parent up.
    await admin.query(`CREATE TABLE fam_late (extra text) INHERITS (fam)`);
    await admin.query(`INSERT INTO fam_late VALUES (5, 'late', 'x'); UPDATE fam_late SET val = 'later'; DELETE FROM fam_late`);
    await admin.query(`CREATE TABLE other_table (id int PRIMARY KEY)`);
    await pm.addShape("other-1", await rel("other_table")); // any later pass
    assert.deepEqual(removed.map((rels) => rels.map((r) => r.table)), [["fam"]]);
    await eventually(async () => !(await published()).includes("fam"), 5_000, "fam to leave the publication");
    // A new shape on the parent without the late child is refused.
    await refusal(pm.addShape("fam-2", await rel("fam")));
    await pm.close();
  });

  it("keeps a healthy parent when a registration without its children arrives mid-pass", async () => {
    await admin.query(`CREATE TABLE mid (id int PRIMARY KEY, val text)`);
    await admin.query(`CREATE TABLE mid_kid (extra text) INHERITS (mid)`);
    await admin.query(`CREATE TABLE mid_other (id int PRIMARY KEY)`);
    const removed: PublishedRelation[][] = [];
    const pm = manager((rels) => removed.push(rels));
    const [mid, kid, other] = [await rel("mid"), await rel("mid_kid"), await rel("mid_other")];
    await Promise.all([pm.addShape("mid-1", mid), pm.addShape("mid-1:part:kid", kid)]);
    assert.deepEqual(await published(), ["mid", "mid_kid"]);

    // Hold the next pass at its catalog query, as a slow database would.
    let release!: () => void;
    const held = new Promise<void>((r) => (release = r));
    let reached!: () => void;
    const atQuery = new Promise<void>((r) => (reached = r));
    const pmAny = pm as unknown as { execSql: (c: unknown, sql: string) => Promise<unknown> };
    const execSql = pmAny.execSql.bind(pm);
    let pausedOnce = false;
    pmAny.execSql = async (c, sql) => {
      if (!pausedOnce && sql.includes("inherited_by")) {
        pausedOnce = true;
        reached();
        await held;
      }
      return execSql(c, sql);
    };

    const unrelated = pm.addShape("mid-other-1", other);
    await atQuery;
    // A live query on the parent alone arrives while that pass waits.
    const lone = refusal(pm.addShape("lq-mid", mid));
    release();
    await unrelated;
    const err = await lone;
    assert.match(err.message, /inherit from it/);
    // The shape that brought the child keeps its tables.
    assert.equal(removed.length, 0);
    assert.deepEqual(await published(), ["mid", "mid_kid", "mid_other"]);
    await pm.addShape("mid-1", mid);
    await pm.close();
  });

  it("gives up a parent when one of its children cannot be published", async () => {
    await admin.query(`CREATE TABLE pair (id int PRIMARY KEY, val text)`);
    await admin.query(`CREATE TABLE pair_kid (extra text) INHERITS (pair)`);
    const pm = manager();
    const [pair, kid] = [await rel("pair"), await rel("pair_kid")];
    // Another session holds the child, so it cannot be prepared within the lock timeout.
    const other = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await other.connect();
    await other.query(`BEGIN; SELECT count(*) FROM "${schema}".pair_kid`);
    try {
      const results = await Promise.allSettled([
        pm.addShape("pair-1", pair),
        pm.addShape("pair-1:part:kid", kid),
      ]);
      assert.equal(results[0]!.status, "rejected");
      assert.equal(results[1]!.status, "rejected");
      const err = (results[0] as PromiseRejectedResult).reason;
      assert.ok(err instanceof DbConfigurationError);
      // The parent takes the child's own error: a lock to wait for, not a refusal.
      assert.equal(err.type, "table_lock_timeout");
      // The parent was published before the child failed; the next pass takes it out.
      await eventually(async () => (await published()).length === 0, 5_000, "the parent to leave the publication");
    } finally {
      await other.query("ROLLBACK").catch(() => {});
      await other.close().catch(() => {});
    }
    await pm.close();
  });

  it("removes children that an older server published without ONLY, and serves nothing it cannot keep", async () => {
    await admin.query(`CREATE TABLE legacy (id int PRIMARY KEY, val text)`);
    await admin.query(`CREATE TABLE legacy_kid (extra text) INHERITS (legacy)`);
    await admin.query(`INSERT INTO legacy_kid VALUES (1, 'a', 'x')`);
    // What the server did before the fix: the child is published with no replica identity.
    await admin.query(`ALTER PUBLICATION "${publicationName}" ADD TABLE legacy`);
    await admin.query(`ALTER TABLE legacy REPLICA IDENTITY FULL`);
    await assert.rejects(admin.query(`UPDATE legacy_kid SET val = 'b'`), /replica identity/);

    const pm = manager();
    await pm.restoreShapes([{ handle: "legacy-1", relations: [await rel("legacy")] }]).catch(() => {});
    await eventually(async () => (await published()).length === 0, 5_000, "the publication to be emptied");
    await appWrites([`UPDATE legacy_kid SET val = 'b'`, `DELETE FROM legacy WHERE id = 1`]);
    await pm.close();
  });

  it("refuses a partitioned table without a primary key", async () => {
    await admin.query(`CREATE TABLE ev (id int, region text, val text) PARTITION BY LIST (region)`);
    await admin.query(`CREATE TABLE ev_eu PARTITION OF ev FOR VALUES IN ('eu')`);
    await admin.query(`INSERT INTO ev VALUES (1, 'eu', 'a')`);
    const pm = manager();
    const [ev, evEu] = [await rel("ev"), await rel("ev_eu")];
    const err = await refusal(Promise.all([pm.addShape("ev-1", ev), pm.addShape("ev-1:part:eu", evEu)]));
    // As ShapeManager does when a shape cannot be created: release its other registrations.
    await pm.removeShape("ev-1:part:eu").catch(() => {});
    assert.match(err.message, /partitioned and has no primary key/);
    await eventually(async () => (await published()).length === 0, 5_000, "the publication to be emptied");
    await admin.query(`CREATE TABLE ev_us PARTITION OF ev FOR VALUES IN ('us')`);
    await appWrites([
      `INSERT INTO ev VALUES (2, 'us', 'c'), (3, 'us', 'd')`,
      `UPDATE ev SET val = 'e' WHERE id = 2`,
      `DELETE FROM ev WHERE id = 3`,
    ]);

    // One partition on its own is fine: it gets REPLICA IDENTITY FULL, and later
    // partitions are not published.
    await pm.addShape("ev-eu-1", await rel("ev_eu"));
    assert.deepEqual(await published(), ["ev_eu"]);
    assert.equal(await replident("ev_eu"), "f");
    await admin.query(`CREATE TABLE ev_ap PARTITION OF ev FOR VALUES IN ('ap')`);
    await appWrites([`INSERT INTO ev VALUES (4, 'ap', 'f')`, `UPDATE ev SET val = 'g'`, `DELETE FROM ev`]);
    await pm.close();
  });

  it("serves a partitioned table with a primary key; a later partition takes every statement", async () => {
    await admin.query(`CREATE TABLE pk (id int, region text, val text, PRIMARY KEY (id, region)) PARTITION BY LIST (region)`);
    await admin.query(`CREATE TABLE pk_eu PARTITION OF pk FOR VALUES IN ('eu')`);
    const pm = manager();
    const [pkRel, pkEu] = [await rel("pk"), await rel("pk_eu")];
    await Promise.all([pm.addShape("pk-1", pkRel), pm.addShape("pk-1:part:eu", pkEu)]);
    assert.deepEqual(await published(), ["pk", "pk_eu"]);
    await admin.query(`CREATE TABLE pk_us PARTITION OF pk FOR VALUES IN ('us')`);
    await appWrites([
      `INSERT INTO pk VALUES (2, 'us', 'c')`,
      `UPDATE pk SET val = 'd' WHERE id = 2`,
      `DELETE FROM pk WHERE id = 2`,
    ]);
    await pm.close();
  });
});

describe("HTTP: tables the server will not publish are a 400 (#110)", { skip: !pgAvailable }, () => {
  const tag = `${Date.now().toString(36)}_${process.pid}`;
  const parent = `childtables_http_${tag}`;
  const parted = `childtables_part_${tag}`;
  const slotName = `childtables_slot_${tag}`;
  const publicationName = `childtables_httppub_${tag}`;
  let admin: PostgresWireClient;
  let electric: RunningElectricServer;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(`CREATE TABLE "${parent}" (id int PRIMARY KEY, val text)`);
    await admin.query(`CREATE TABLE "${parent}_kid" (extra text) INHERITS ("${parent}")`);
    await admin.query(`INSERT INTO "${parent}_kid" VALUES (1, 'a', 'x')`);
    await admin.query(`CREATE TABLE "${parted}" (id int, region text) PARTITION BY LIST (region)`);
    await admin.query(`CREATE TABLE "${parted}_eu" PARTITION OF "${parted}" FOR VALUES IN ('eu')`);
    electric = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName,
      livePollTimeoutMs: 300,
    });
  });

  after(async () => {
    await electric?.stop().catch(() => {});
    if (admin) {
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '${slotName}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${publicationName}"`).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS "${parent}" CASCADE`).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS "${parted}" CASCADE`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  async function publishedTables(): Promise<Array<{ table: string; replident: string }>> {
    const res = await admin.query(
      `SELECT c.relname AS table, c.relreplident AS replident
         FROM pg_publication_tables p
         JOIN pg_class c ON c.relname = p.tablename
         JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = p.schemaname
        WHERE p.pubname = '${publicationName}' ORDER BY 1`
    );
    return res[0]!.rows.map((r) => ({ table: r.table!, replident: r.replident! }));
  }

  it("answers /v1/shape and /v1/query with 400 for a partitioned table without a key, and the application keeps writing", async () => {
    const shape = await fetch(`http://127.0.0.1:${electric.port}/v1/shape?table=${parted}&offset=-1`);
    const shapeBody = await shape.text();
    assert.equal(shape.status, 400, shapeBody);
    assert.match(shapeBody, /no primary key/);

    const query = await fetch(
      `http://127.0.0.1:${electric.port}/v1/query?sql=${encodeURIComponent(`SELECT * FROM "${parted}"`)}&offset=-1`
    );
    assert.equal(query.status, 400, await query.text());

    await admin.query(`CREATE TABLE "${parted}_us" PARTITION OF "${parted}" FOR VALUES IN ('us')`);
    await admin.query(`INSERT INTO "${parted}" VALUES (1, 'us'); UPDATE "${parted}" SET id = 2; DELETE FROM "${parted}"`);
    const ours = (await publishedTables()).filter((t) => t.table.startsWith(parted));
    assert.deepEqual(ours, []);
  });

  it("serves or refuses a table that others inherit from, never publishing a child without a replica identity", async () => {
    // Refused until ShapeManager registers inherited children with their parent (issue
    // 112); then served, with every child published under REPLICA IDENTITY FULL.
    const shape = await fetch(`http://127.0.0.1:${electric.port}/v1/shape?table=${parent}&offset=-1`);
    const shapeBody = await shape.text();
    assert.ok(shape.status === 200 || shape.status === 400, `${shape.status} ${shapeBody}`);
    if (shape.status === 400) assert.match(shapeBody, /inherit from it/);

    // The same for a live query: refused unless its own registration brings the children.
    const query = await fetch(
      `http://127.0.0.1:${electric.port}/v1/query?sql=${encodeURIComponent(`SELECT * FROM "${parent}"`)}&offset=-1`
    );
    const queryBody = await query.text();
    assert.ok(query.status === 200 || query.status === 400, `${query.status} ${queryBody}`);
    if (query.status === 400) assert.match(queryBody, /inherit from it/);

    await admin.query(`UPDATE "${parent}_kid" SET val = 'b'; UPDATE "${parent}" SET val = 'c'; DELETE FROM "${parent}_kid"`);
    const ours = (await publishedTables()).filter((t) => t.table.startsWith(parent));
    assert.deepEqual(
      ours,
      shape.status === 200 || query.status === 200
        ? [
            { table: parent, replident: "f" },
            { table: `${parent}_kid`, replident: "f" },
          ]
        : []
    );
  });
});
