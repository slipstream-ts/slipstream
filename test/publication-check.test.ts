/**
 * The publication changed under the running server (#117). Postgres announces none of
 * these on the replication stream: the publication dropped or renamed, a table taken out
 * of it, a row filter or column list put on a table, `publish` narrowed, or a table's
 * replica identity reset. Each one makes Postgres send less than the server expects.
 *
 * `PublicationManager.verifyPublication()` finds and repairs them; the server runs it on
 * every schema check and drops what was built on the tables concerned. A publication that
 * was missing also needs a fresh replication slot: Postgres 17 and older cannot decode a
 * change written while it was missing, so the stream would fail on it forever (even after
 * a restart), retried 5 times a second.
 */

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { startElectricServer, type RunningElectricServer } from "../src/http/server.ts";
import { isPublicationMissingError } from "../src/pg/replication-control.ts";
import {
  describePublicationProblems,
  inspectPublication,
  PublicationManager,
  publicationCheckQuery,
  type PublishedRelation,
} from "../src/pg/publication-manager.ts";
import { PostgresWireClient, type PgQueryResult } from "../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function result(rows: Array<Record<string, string | null>>, tag = "SELECT"): PgQueryResult {
  return { fields: [], rows, commandTag: `${tag} ${rows.length}` } as unknown as PgQueryResult;
}

const T: PublishedRelation = { oid: 501, schema: "public", table: "t" };
const U: PublishedRelation = { oid: 502, schema: "public", table: "u" };

describe("inspectPublication", () => {
  const pubOk = result([{ all_tables: "f", all_operations: "t" }]);
  const row = (rel: PublishedRelation, member: string, filtered: string, replident: string) => ({
    oid: String(rel.oid),
    schema: rel.schema,
    table: rel.table,
    member,
    filtered,
    replident,
  });

  it("finds nothing wrong with a publication that carries every table as set up", () => {
    const found = inspectPublication([pubOk, result([row(T, "t", "f", "f"), row(U, "t", "f", "f")])], [T, U]);
    assert.deepEqual(found, { missing: false, missingOperations: false, allTables: false, relations: [] });
    assert.deepEqual(describePublicationProblems(found, "pub"), []);
  });

  it("reports a missing publication, narrowed operations, and each table problem", () => {
    assert.equal(inspectPublication([result([])], [T]).missing, true);
    assert.deepEqual(describePublicationProblems(inspectPublication([result([])], [T]), "pub"), [
      'publication "pub" does not exist (dropped or renamed)',
    ]);

    const found = inspectPublication(
      [result([{ all_tables: "f", all_operations: "f" }]), result([row(T, "f", "f", "d"), row(U, "t", "t", "f")])],
      [T, U]
    );
    assert.equal(found.missingOperations, true);
    assert.deepEqual(
      found.relations.map((r) => [r.rel.table, r.problems, r.replicaIdentity]),
      [
        ["t", ["not_member", "replica_identity"], "d"],
        ["u", ["filtered"], "f"],
      ]
    );
    assert.equal(describePublicationProblems(found, "pub").length, 4);
  });

  it("leaves out tables that are gone or renamed (the schema check drops those)", () => {
    const renamed = { ...row(U, "f", "f", "d"), table: "u2" };
    const found = inspectPublication([pubOk, result([renamed])], [T, U]);
    assert.deepEqual(found.relations, []);
  });

  it("does not ask for membership or filters in a FOR ALL TABLES publication, only replica identity", () => {
    const found = inspectPublication(
      [result([{ all_tables: "t", all_operations: "t" }]), result([row(T, "f", "f", "f"), row(U, "f", "f", "n")])],
      [T, U]
    );
    assert.deepEqual(
      found.relations.map((r) => [r.rel.table, r.problems]),
      [["u", ["replica_identity"]]]
    );
  });

  it("ignores results of other statements, and quotes the publication name", () => {
    const set = { fields: [], rows: [], commandTag: "SET" } as unknown as PgQueryResult;
    assert.equal(inspectPublication([set, pubOk], []).missing, false);
    const sql = publicationCheckQuery(`we'ird"pub`, [1, 2, 2]);
    assert.match(sql, /pubname = 'we''ird"pub'/);
    assert.match(sql, /IN \(1, 2\)/);
    assert.doesNotMatch(publicationCheckQuery("p", []), /pg_class/);
    assert.throws(() => publicationCheckQuery("p", [-1]), /Invalid PostgreSQL relation OID/);
  });
});

describe("isPublicationMissingError", () => {
  it("matches pgoutput's error for our publication only", () => {
    const msg = (name: string) => `ERROR 42704: publication "${name}" does not exist`;
    assert.equal(isPublicationMissingError(msg("electric_publication"), "electric_publication"), true);
    assert.equal(isPublicationMissingError(msg("other"), "electric_publication"), false);
    assert.equal(isPublicationMissingError(msg('a""b'), 'a"b'), true);
    assert.equal(isPublicationMissingError("replication slot is active", "p"), false);
  });
});

describe("PublicationManager.verifyPublication", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36) + Math.floor(Math.random() * 1e4).toString(36);
  const schema = `ets_pubchk_${tag}`;
  const pubName = `ets_pubchk_pub_${tag}`;
  let admin: PostgresWireClient;
  let manager: PublicationManager;
  let rels: { a: PublishedRelation; b: PublishedRelation };
  const q = (sql: string) => admin.query(sql);
  const one = async (sql: string) => (await q(sql))[0]?.rows[0] ?? {};

  const state = async () => {
    const pub = await one(
      `SELECT pubinsert, pubupdate, pubdelete, pubtruncate FROM pg_publication WHERE pubname = '${pubName}'`
    );
    const members = (await q(
      `SELECT c.relname, (to_jsonb(r) ->> 'prqual') IS NOT NULL AS filtered
       FROM pg_publication_rel r JOIN pg_class c ON c.oid = r.prrelid
       JOIN pg_publication p ON p.oid = r.prpubid WHERE p.pubname = '${pubName}' ORDER BY 1`
    ))[0]!.rows.map((r) => `${r.relname}${r.filtered === "t" ? " (filtered)" : ""}`);
    const ident = (await q(
      `SELECT relname, relreplident FROM pg_class WHERE relnamespace = '"${schema}"'::regnamespace AND relkind = 'r' ORDER BY 1`
    ))[0]!.rows.map((r) => `${r.relname}:${r.relreplident}`);
    return { pub, members, ident };
  };

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await q(`CREATE SCHEMA "${schema}"`);
    await q(`CREATE TABLE "${schema}".a (id int PRIMARY KEY, g text)`);
    await q(`CREATE TABLE "${schema}".b (id int PRIMARY KEY, g text)`);
    const oid = async (t: string) => Number((await one(`SELECT '"${schema}".${t}'::regclass::oid::int8 AS oid`)).oid);
    rels = {
      a: { oid: await oid("a"), schema, table: "a" },
      b: { oid: await oid("b"), schema, table: "b" },
    };
    manager = new PublicationManager({ databaseUrl: LIVE_PG_URL, publicationName: pubName });
    await manager.ensurePublicationExists();
    await manager.addShape("h-a", rels.a);
    await manager.addShape("h-b", rels.b);
  });

  after(async () => {
    await manager?.close().catch(() => {});
    await q(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
    await q(`DROP PUBLICATION IF EXISTS "${pubName}_old"`).catch(() => {});
    await q(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  it("finds nothing wrong right after the tables were added", async () => {
    const repair = await manager.verifyPublication();
    assert.deepEqual(repair, { missing: false, recreated: false, problems: [], unrepaired: [], stale: [] });
    assert.deepEqual((await state()).members, ["a", "b"]);
    assert.deepEqual((await state()).ident, ["a:f", "b:f"]);
  });

  it("sets REPLICA IDENTITY FULL again on a table reset to the default", async () => {
    await q(`ALTER TABLE "${schema}".a REPLICA IDENTITY DEFAULT`);
    const repair = await manager.verifyPublication();
    assert.equal(repair.problems.length, 1);
    assert.match(repair.problems[0]!, /no longer has REPLICA IDENTITY FULL/);
    assert.deepEqual(repair.unrepaired, []);
    assert.deepEqual(repair.stale.map((r) => r.table), ["a"]);
    assert.deepEqual((await state()).ident, ["a:f", "b:f"]);
  });

  it("puts back a table taken out of the publication", async () => {
    await q(`ALTER PUBLICATION "${pubName}" DROP TABLE "${schema}".b`);
    const repair = await manager.verifyPublication();
    assert.deepEqual(repair.stale.map((r) => r.table), ["b"]);
    assert.deepEqual(repair.unrepaired, []);
    assert.deepEqual((await state()).members, ["a", "b"]);
  });

  it("replaces a table that got a row filter with the whole table", async () => {
    await q(`ALTER PUBLICATION "${pubName}" SET TABLE "${schema}".a WHERE (g = 'in'), "${schema}".b`);
    assert.deepEqual((await state()).members, ["a (filtered)", "b"]);
    const repair = await manager.verifyPublication();
    assert.deepEqual(repair.stale.map((r) => r.table), ["a"]);
    assert.deepEqual(repair.unrepaired, []);
    assert.deepEqual((await state()).members, ["a", "b"]);
  });

  it("publishes every operation again, and names every table as stale", async () => {
    await q(`ALTER PUBLICATION "${pubName}" SET (publish = 'insert')`);
    const repair = await manager.verifyPublication();
    assert.match(repair.problems.join(), /no longer publishes all of INSERT, UPDATE, DELETE and TRUNCATE/);
    assert.deepEqual(repair.stale.map((r) => r.table).sort(), ["a", "b"]);
    assert.deepEqual((await state()).pub, { pubinsert: "t", pubupdate: "t", pubdelete: "t", pubtruncate: "t" });
  });

  it("creates a dropped or renamed publication again, with its tables", async () => {
    await q(`ALTER PUBLICATION "${pubName}" RENAME TO "${pubName}_old"`);
    let repair = await manager.verifyPublication();
    assert.equal(repair.missing, true);
    assert.equal(repair.recreated, true);
    assert.deepEqual(repair.stale.map((r) => r.table).sort(), ["a", "b"]);
    assert.deepEqual((await state()).members, ["a", "b"]);

    await q(`DROP PUBLICATION "${pubName}"`);
    await q(`ALTER TABLE "${schema}".b REPLICA IDENTITY DEFAULT`);
    repair = await manager.verifyPublication();
    assert.equal(repair.recreated, true);
    assert.deepEqual(repair.unrepaired, []);
    assert.deepEqual(await state().then((s) => [s.members, s.ident]), [["a", "b"], ["a:f", "b:f"]]);
    assert.deepEqual((await manager.verifyPublication()).problems, []);
  });

  it("only reports, and repairs nothing, when table publishing is manual", async () => {
    const manual = new PublicationManager({
      databaseUrl: LIVE_PG_URL,
      publicationName: pubName,
      manualTablePublishing: true,
    });
    try {
      await manual.addShape("m-a", rels.a);
      await q(`ALTER PUBLICATION "${pubName}" SET (publish = 'insert, update')`);
      const repair = await manual.verifyPublication();
      assert.equal(repair.problems.length, 1);
      assert.equal(repair.unrepaired.length, 1);
      assert.match(repair.unrepaired[0]!, /ELECTRIC_MANUAL_TABLE_PUBLISHING/);
      assert.deepEqual(repair.stale.map((r) => r.table), ["a"]);
      assert.equal((await state()).pub.pubdelete, "f");
    } finally {
      await manual.close();
      await q(`ALTER PUBLICATION "${pubName}" SET (publish = 'insert, update, delete, truncate')`);
    }
  });

  it("runs one at a time with flushes that change the publication", async () => {
    await q(`ALTER TABLE "${schema}".a REPLICA IDENTITY DEFAULT`);
    const [repair] = await Promise.all([
      manager.verifyPublication(),
      manager.removeShape("h-b"),
      manager.addShape("h-b2", rels.b),
    ]);
    assert.deepEqual(repair.unrepaired, []);
    assert.deepEqual((await state()).members, ["a", "b"]);
    assert.deepEqual((await manager.verifyPublication()).problems, []);
  });
});

interface Follow {
  path: string;
  handle: string;
  offset: string;
}

async function get(base: string, p: string): Promise<{ status: number; handle: string; offset: string; body: unknown }> {
  const res = await fetch(base + p);
  const text = await res.text();
  return {
    status: res.status,
    handle: res.headers.get("electric-handle") ?? "",
    offset: res.headers.get("electric-offset") ?? "",
    body: text ? JSON.parse(text) : null,
  };
}

async function follow(base: string, p: string): Promise<Follow> {
  let res = await get(base, `${p}&offset=-1`);
  assert.equal(res.status, 200, `${p}: ${JSON.stringify(res.body)}`);
  let state = { path: p, handle: res.handle, offset: res.offset };
  for (let i = 0; i < 20; i++) {
    res = await get(base, `${p}&handle=${encodeURIComponent(state.handle)}&offset=${state.offset}`);
    assert.equal(res.status, 200, `${p}: ${res.status} ${JSON.stringify(res.body)}`);
    state = { ...state, offset: res.offset };
    if ((res.body as Array<{ headers?: { control?: string } }>).some((m) => m.headers?.control === "up-to-date")) {
      return state;
    }
  }
  throw new Error(`${p} never got up to date`);
}

/** Polls until the client is told to start over (409), or fails after `ms`. */
async function until409(base: string, f: Follow, ms: number): Promise<void> {
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    if ((await get(base, `${f.path}&handle=${encodeURIComponent(f.handle)}&offset=${f.offset}`)).status === 409) return;
    await sleep(100);
  }
  assert.fail(`${f.path} was not told to start over within ${ms} ms`);
}

/** The ids a new client holds once it is up to date. */
async function idsOf(base: string, p: string): Promise<number[]> {
  const ids = new Set<number>();
  let res = await get(base, `${p}&offset=-1`);
  for (let i = 0; i < 20; i++) {
    assert.equal(res.status, 200, JSON.stringify(res.body));
    const messages = res.body as Array<{ value?: { id?: string }; headers?: { operation?: string; control?: string } }>;
    for (const m of messages) {
      if (m.value?.id === undefined) continue;
      if (m.headers?.operation === "delete") ids.delete(Number(m.value.id));
      else ids.add(Number(m.value.id));
    }
    if (i > 0 && messages.some((m) => m.headers?.control === "up-to-date")) {
      return [...ids].sort((x, y) => x - y);
    }
    res = await get(base, `${p}&handle=${encodeURIComponent(res.handle)}&offset=${res.offset}`);
  }
  throw new Error(`${p} never got up to date`);
}

/** Collects the server's structured log lines while it runs. */
function captureLogs(): { lines: string[]; restore: () => void } {
  const original = console.error;
  const lines: string[] = [];
  console.error = (...args: unknown[]) => {
    lines.push(args.map(String).join(" "));
    original(...args);
  };
  return { lines, restore: () => (console.error = original) };
}

describe("The publication changed under the running server (#117)", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36) + Math.floor(Math.random() * 1e4).toString(36);
  const schema = `ets_pubsrv_${tag}`;
  const slotName = `ets_pubsrv_slot_${tag}`;
  const pubName = `ets_pubsrv_pub_${tag}`;
  const dir = mkdtempSync(path.join(tmpdir(), "ets-pubsrv-"));
  let admin: PostgresWireClient;
  let server: RunningElectricServer | undefined;
  const q = (sql: string) => admin.query(sql);
  const shape = (table: string) => `/v1/shape?table=${schema}.${table}`;

  const start = async (schemaCheckIntervalMs: number) => {
    server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName: pubName,
      sqlitePath: path.join(dir, "shapes.sqlite"),
      ivmSqlitePath: path.join(dir, "ivm.sqlite"),
      livePollTimeoutMs: 300,
      schemaCheckIntervalMs,
    });
    return server.url;
  };

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await q(`CREATE SCHEMA "${schema}"`);
    await q(`CREATE TABLE "${schema}".t (id int PRIMARY KEY, g text)`);
    await q(`INSERT INTO "${schema}".t VALUES (1, 'a'), (2, 'b')`);
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await q(`SELECT pg_drop_replication_slot('${slotName}') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '${slotName}')`).catch(() => {});
    await q(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
    await q(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
    await admin?.close().catch(() => {});
    rmSync(dir, { recursive: true, force: true });
  });

  it("puts the table back, tells clients to start over, and serves every change after", async () => {
    const base = await start(100);
    const before = await follow(base, shape("t"));
    await q(`ALTER PUBLICATION "${pubName}" DROP TABLE "${schema}".t`);
    await q(`UPDATE "${schema}".t SET g = 'b2' WHERE id = 2`);
    await q(`INSERT INTO "${schema}".t VALUES (3, 'c')`);
    await until409(base, before, 5_000);
    const deadline = Date.now() + 5_000;
    let ids: number[] = [];
    while (Date.now() < deadline) {
      ids = await idsOf(base, shape("t"));
      if (ids.length === 3) break;
      await sleep(100);
    }
    assert.deepEqual(ids, [1, 2, 3]);
    await q(`DELETE FROM "${schema}".t WHERE id = 3`);
    const after = await follow(base, shape("t"));
    await sleep(500);
    assert.deepEqual(await idsOf(base, shape("t")), [1, 2]);
    assert.equal((await get(base, `${after.path}&handle=${encodeURIComponent(after.handle)}&offset=${after.offset}`)).status, 200);
  });

  it("recreates a dropped publication and starts over from a fresh slot", async () => {
    const base = server!.url;
    const before = await follow(base, shape("t"));
    const logs = captureLogs();
    try {
      await q(`DROP PUBLICATION "${pubName}"`);
      await q(`INSERT INTO "${schema}".t VALUES (4, 'd')`);
      await until409(base, before, 6_000);
      const deadline = Date.now() + 6_000;
      let ids: number[] = [];
      while (Date.now() < deadline) {
        ids = await idsOf(base, shape("t")).catch(() => []);
        if (ids.includes(4)) break;
        await sleep(100);
      }
      assert.deepEqual(ids, [1, 2, 4]);
      await q(`INSERT INTO "${schema}".t VALUES (5, 'e')`);
      const now = await follow(base, shape("t"));
      await sleep(300);
      assert.deepEqual(await idsOf(base, shape("t")), [1, 2, 4, 5]);
      assert.equal((await get(base, `${now.path}&handle=${encodeURIComponent(now.handle)}&offset=${now.offset}`)).status, 200);
      assert.ok(logs.lines.some((l) => l.includes("has been created again")), "the reset names the recreated publication");
    } finally {
      logs.restore();
    }
  });

  it("recovers at startup when the publication was dropped while the server was down", async () => {
    const before = await follow(server!.url, shape("t"));
    await server!.stop();
    server = undefined;
    await q(`DROP PUBLICATION "${pubName}"`);
    await q(`INSERT INTO "${schema}".t VALUES (6, 'f')`);
    await q(`DELETE FROM "${schema}".t WHERE id = 1`);
    // Without the periodic check: the startup decision alone must do it.
    const base = await start(0);
    await until409(base, before, 6_000);
    const deadline = Date.now() + 6_000;
    let ids: number[] = [];
    while (Date.now() < deadline) {
      ids = await idsOf(base, shape("t")).catch(() => []);
      if (ids.includes(6) && !ids.includes(1)) break;
      await sleep(100);
    }
    assert.deepEqual(ids, [2, 4, 5, 6]);
  });

  it("does not retry a stream that fails right after it starts 5 times a second", async () => {
    await server?.stop();
    server = undefined;
    const missing = `${pubName}_never`;
    const logs = captureLogs();
    const quietSlot = `${slotName}_q`;
    let s: RunningElectricServer | undefined;
    try {
      // Nothing manages this publication and it does not exist: once a change is
      // written, Postgres fails the stream on it at every attempt.
      s = await startElectricServer({
        port: 0,
        hostname: "127.0.0.1",
        databaseUrl: LIVE_PG_URL,
        slotName: quietSlot,
        publicationName: missing,
        managePublications: false,
        sqlitePath: path.join(dir, "quiet.sqlite"),
        ivmSqlitePath: path.join(dir, "quiet-ivm.sqlite"),
        schemaCheckIntervalMs: 0,
      });
      await q(`INSERT INTO "${schema}".t VALUES (7, 'g')`);
      await sleep(4_000);
      const failures = logs.lines.filter((l) => l.includes("replication stream failed")).length;
      assert.ok(failures >= 2, `the stream should fail (${failures} failures)`);
      assert.ok(failures <= 6, `${failures} reconnects in 4 s`);
    } finally {
      logs.restore();
      await s?.stop().catch(() => {});
      await q(`SELECT pg_drop_replication_slot('${quietSlot}') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '${quietSlot}')`).catch(() => {});
    }
  });
});
