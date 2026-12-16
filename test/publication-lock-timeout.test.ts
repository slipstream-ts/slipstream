/**
 * Issue #103: the first shape on a table changes that table in Postgres (adds it to the
 * publication, sets REPLICA IDENTITY FULL). Those statements need table locks. Without
 * a lock timeout the server waited for as long as another session kept the table open,
 * and Postgres queued the application's own queries on that table behind the waiting
 * request. The PublicationManager now gives up after `lockTimeoutMs`, leaves Postgres
 * and its own bookkeeping as they were, answers `table_lock_timeout` (HTTP 503 with
 * Retry-After), and does not ask for that table's lock again until a backoff ends.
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

describe("PublicationManager: table lock timeout (#103)", { skip: !pgAvailable }, () => {
  const tag = `${Date.now().toString(36)}_${process.pid}`;
  const schema = `locktimeout_${tag}`;
  const publicationName = `locktimeout_pub_${tag}`;
  let admin: PostgresWireClient;
  const sessions: PostgresWireClient[] = [];
  const managers: PublicationManager[] = [];
  let tableCount = 0;

  async function connect(): Promise<PostgresWireClient> {
    const client = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await client.connect();
    sessions.push(client);
    return client;
  }

  async function newTable(): Promise<PublishedRelation> {
    const table = `t${++tableCount}`;
    await admin.query(
      `CREATE TABLE "${schema}"."${table}" (id int PRIMARY KEY, val text);
       INSERT INTO "${schema}"."${table}" SELECT g, 'v' || g FROM generate_series(1, 100) g`
    );
    const res = await admin.query(
      `SELECT '"${schema}"."${table}"'::regclass::oid AS oid`
    );
    return { oid: Number(res[0]!.rows[0]!.oid), schema, table };
  }

  function manager(opts: { lockTimeoutMs?: number; lockBackoffMs?: number; onRemove?: (rels: PublishedRelation[]) => void } = {}): PublicationManager {
    const pm = new PublicationManager({
      databaseUrl: LIVE_PG_URL,
      publicationName,
      lockTimeoutMs: opts.lockTimeoutMs ?? 300,
      lockBackoffMs: opts.lockBackoffMs ?? 400,
      onRemoveShapesForRelations: opts.onRemove,
    });
    managers.push(pm);
    return pm;
  }

  async function state(rel: PublishedRelation): Promise<{ published: boolean; replident: string }> {
    const res = await admin.query(
      `SELECT EXISTS (SELECT 1 FROM pg_publication_rel pr JOIN pg_publication p ON p.oid = pr.prpubid
                       WHERE p.pubname = '${publicationName}' AND pr.prrelid = ${rel.oid}) AS published,
              (SELECT relreplident FROM pg_class WHERE oid = ${rel.oid}) AS replident`
    );
    const row = res[0]!.rows[0]!;
    return { published: row.published === "t", replident: row.replident ?? "" };
  }

  async function waitingLocks(rel: PublishedRelation): Promise<number> {
    const res = await admin.query(
      `SELECT count(*) AS n FROM pg_locks WHERE relation = ${rel.oid} AND NOT granted`
    );
    return Number(res[0]!.rows[0]!.n);
  }

  /** Another session reads the table and keeps its transaction open (what pg_dump does). */
  async function holdRead(rel: PublishedRelation): Promise<() => Promise<void>> {
    const other = await connect();
    await other.query(`BEGIN; SELECT count(*) FROM "${rel.schema}"."${rel.table}"`);
    return async () => {
      await other.query("ROLLBACK");
    };
  }

  async function rejection(p: Promise<unknown>): Promise<DbConfigurationError> {
    const err = await p.then(
      () => assert.fail("expected the publication change to be refused"),
      (e: unknown) => e
    );
    assert.ok(err instanceof DbConfigurationError, `unexpected error: ${String(err)}`);
    assert.equal(err.type, "table_lock_timeout");
    assert.ok((err.retryAfterMs ?? 0) > 0, "no retry delay given");
    return err;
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
  });

  after(async () => {
    for (const pm of managers) await pm.close().catch(() => {});
    for (const s of sessions) await s.close().catch(() => {});
    await admin.query(`DROP PUBLICATION IF EXISTS "${publicationName}"`).catch(() => {});
    await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
    await admin.close().catch(() => {});
  });

  it("gives up after the lock timeout and leaves the table exactly as it was", async () => {
    const rel = await newTable();
    const pm = manager();
    const release = await holdRead(rel);
    try {
      const started = performance.now();
      await rejection(pm.addShape("h1", rel));
      const ms = performance.now() - started;
      assert.ok(ms < 2_000, `waited ${Math.round(ms)} ms`);
      assert.deepEqual(await state(rel), { published: false, replident: "d" });
      assert.equal(await waitingLocks(rel), 0, "a lock request was left waiting");
    } finally {
      await release();
    }
  });

  it("does not ask for the lock again during the backoff, and succeeds once the table is free", async () => {
    const rel = await newTable();
    const pm = manager({ lockBackoffMs: 1_500 });
    const release = await holdRead(rel);
    try {
      await rejection(pm.addShape("h1", rel));
      // Within the backoff: refused at once, without a statement that would queue the
      // application's queries behind it again.
      const started = performance.now();
      const err = await rejection(pm.addShape("h2", rel));
      assert.ok(performance.now() - started < 250, "a request during the backoff waited for a lock");
      assert.ok(err.retryAfterMs! <= 1_500);
    } finally {
      await release();
    }
    await sleep(1_600);
    await pm.addShape("h3", rel);
    assert.deepEqual(await state(rel), { published: true, replident: "f" });
  });

  it("a session with an uncommitted write also times out cleanly", async () => {
    const rel = await newTable();
    const pm = manager();
    const other = await connect();
    await other.query(`BEGIN; UPDATE "${rel.schema}"."${rel.table}" SET val = 'held' WHERE id = 1`);
    try {
      await rejection(pm.addShape("h1", rel));
      assert.deepEqual(await state(rel), { published: false, replident: "d" });
    } finally {
      await other.query("ROLLBACK");
    }
  });

  it("a table that is already REPLICA IDENTITY FULL only needs a lock writers hold, not readers", async () => {
    const rel = await newTable();
    await admin.query(`ALTER TABLE "${rel.schema}"."${rel.table}" REPLICA IDENTITY FULL`);
    const pm = manager();
    const release = await holdRead(rel);
    try {
      await pm.addShape("h1", rel);
      assert.deepEqual(await state(rel), { published: true, replident: "f" });
    } finally {
      await release();
    }
  });

  it("another table is served while one is held", async () => {
    const held = await newTable();
    const free = await newTable();
    const pm = manager({ lockBackoffMs: 5_000 });
    const release = await holdRead(held);
    try {
      const blocked = rejection(pm.addShape("held-1", held));
      const freeShape = pm.addShape("free-1", free);
      await blocked;
      await freeShape;
      assert.equal((await state(free)).published, true);
      // While `held` backs off, more work on other tables does not wait for it at all.
      const more = await newTable();
      const started = performance.now();
      await pm.addShape("more-1", more);
      const again = rejection(pm.addShape("held-2", held));
      await again;
      assert.ok(performance.now() - started < 1_000, "work on a free table waited for the held one");
    } finally {
      await release();
    }
  });

  it("shapes queued behind a pass that times out are refused, never told the table is ready", async () => {
    const rel = await newTable();
    const pm = manager({ lockTimeoutMs: 600 });
    const release = await holdRead(rel);
    try {
      const first = pm.addShape("h1", rel);
      // Let the first pass reach Postgres, then queue a second shape on the same table.
      await eventually(async () => (await waitingLocks(rel)) > 0, 2_000, "the server's lock request");
      const second = pm.addShape("h2", rel);
      await rejection(first);
      await rejection(second);
      assert.equal((await state(rel)).published, false);
    } finally {
      await release();
    }
  });

  it("a shape on two tables, one held: the free table does not stay in the publication for nobody", async () => {
    const free = await newTable();
    const held = await newTable();
    const pm = manager({ lockBackoffMs: 5_000 });
    const release = await holdRead(held);
    try {
      await rejection(pm.addShape("multi", [free, held]));
      // What the shape managers do after a failed creation.
      await pm.removeShape("multi");
      await eventually(async () => !(await state(free)).published, 5_000, "the free table to leave the publication");
      assert.equal((await state(held)).published, false);
    } finally {
      await release();
    }
  });

  it("a table that times out after it was published invalidates its shapes, as any failed change does", async () => {
    const rel = await newTable();
    const removed: string[] = [];
    const pm = manager({ onRemove: (rels) => removed.push(...rels.map((r) => r.table)) });
    await pm.addShape("h1", rel);
    // Someone resets the replica identity; the next pass must set it again and is held off.
    await admin.query(`ALTER TABLE "${rel.schema}"."${rel.table}" REPLICA IDENTITY DEFAULT`);
    const release = await holdRead(rel);
    try {
      const other = await newTable();
      await pm.addShape("h2", other);
      assert.deepEqual(removed, [rel.table]);
      assert.equal(await waitingLocks(rel), 0);
    } finally {
      await release();
    }
  });

  it("removing the last shape while the table is locked: the drop is retried on its own", async () => {
    const rel = await newTable();
    const pm = manager({ lockBackoffMs: 300 });
    await pm.addShape("h1", rel);
    assert.equal((await state(rel)).published, true);
    // SHARE conflicts with the SHARE UPDATE EXCLUSIVE lock ALTER PUBLICATION ... DROP needs.
    const other = await connect();
    await other.query(`BEGIN; LOCK TABLE "${rel.schema}"."${rel.table}" IN SHARE MODE`);
    try {
      await pm.removeShape("h1");
      assert.equal((await state(rel)).published, true, "dropped despite the lock");
      assert.equal(await waitingLocks(rel), 0);
    } finally {
      await other.query("ROLLBACK");
    }
    await eventually(async () => !(await state(rel)).published, 5_000, "the postponed drop");
  });

  it("lockTimeoutMs 0 waits for the lock, as before", async () => {
    const rel = await newTable();
    const pm = manager({ lockTimeoutMs: 0 });
    const release = await holdRead(rel);
    let settled = false;
    const p = pm.addShape("h1", rel).finally(() => {
      settled = true;
    });
    await sleep(800);
    assert.equal(settled, false);
    await release();
    await p;
    assert.deepEqual(await state(rel), { published: true, replident: "f" });
  });
});

describe("HTTP: a held table is a 503 with Retry-After (#103)", { skip: !pgAvailable }, () => {
  const tag = `${Date.now().toString(36)}_${process.pid}`;
  const table = `locktimeout_http_${tag}`;
  const slotName = `locktimeout_slot_${tag}`;
  const publicationName = `locktimeout_httppub_${tag}`;
  let admin: PostgresWireClient;
  let other: PostgresWireClient;
  let electric: RunningElectricServer;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    other = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await other.connect();
    await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, val text); INSERT INTO "${table}" VALUES (1, 'a')`);
    electric = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName,
      publicationLockTimeoutMs: 300,
      livePollTimeoutMs: 300,
    });
  });

  after(async () => {
    await other?.query("ROLLBACK").catch(() => {});
    await electric?.stop().catch(() => {});
    await other?.close().catch(() => {});
    if (admin) {
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '${slotName}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${publicationName}"`).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  it("answers /v1/shape and /v1/query with 503 and Retry-After, then serves once the table is free", async () => {
    await other.query(`BEGIN; SELECT count(*) FROM "${table}"`);
    const shape = await fetch(`http://127.0.0.1:${electric.port}/v1/shape?table=${table}&offset=-1`);
    assert.equal(shape.status, 503, await shape.text());
    assert.ok(Number(shape.headers.get("retry-after")) >= 1);
    assert.equal(shape.headers.get("cache-control"), "no-store");

    const query = await fetch(
      `http://127.0.0.1:${electric.port}/v1/query?sql=${encodeURIComponent(`SELECT id, val FROM "${table}"`)}&offset=-1`
    );
    assert.equal(query.status, 503, await query.text());
    assert.ok(Number(query.headers.get("retry-after")) >= 1);

    await other.query("ROLLBACK");
    const deadline = Date.now() + 40_000;
    let status = 0;
    while (Date.now() < deadline) {
      const res = await fetch(`http://127.0.0.1:${electric.port}/v1/shape?table=${table}&offset=-1`);
      status = res.status;
      await res.arrayBuffer();
      if (status !== 503) break;
      await sleep(Number(res.headers.get("retry-after") ?? 1) * 1000);
    }
    assert.equal(status, 200);
  });
});
