/**
 * When a client is told to start over, it must be sent to another handle.
 *
 * A `409` tells a client that the log it follows is gone and that it has to sync the
 * shape again. `@electric-sql/client` (1.5.28) remembers the handle it was told to
 * drop. If the next answer carries that handle again it takes it for a stale answer
 * from a cache, retries three times with a cache buster and then ends the stream with
 * `FetchError: CDN continues serving stale cached responses`. Upstream never reuses a
 * handle, so the client is right to do so; a server that answers `409` and keeps the
 * handle stops that client for good.
 *
 * First part, over HTTP like the rest of this directory: every way a client can get a
 * `409` from a running server (TRUNCATE, `DELETE /v1/shape`, a changed table, TRUNCATE
 * of the table a subquery reads) names another handle, and a client that starts over
 * holds the rows Postgres returns.
 *
 * Second part, in process: compaction with `purgeTombstones` is the one path that
 * answers `409` and keeps the handle. No request can start it today, so this part
 * calls `compactAll` directly, the only place in this directory that does not go
 * through the command line. It is here because the fixes for the histories that grow
 * without bound need this path, and the path does not work: after a purge a new
 * client cannot get up to date either.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { startElectricServer } from "../../src/http/server.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import type { RelationInfo } from "../../src/types.ts";
import { TargetServer, knownGap, messagesOf, openAdmin, qs, request, rowsOf, sleep, uniqueTag } from "./harness.ts";
import { ShapeMirror } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

describe("every 409 a running server sends names another handle", { skip: !pgAvailable }, () => {
  const tag = uniqueTag();
  const t = `refetch_${tag}`;
  const p = `refetch_p_${tag}`;
  let admin: PostgresWireClient;
  let server: TargetServer;
  const plain = (): Record<string, string> => ({ table: t });
  const subquery = (): Record<string, string> => ({ table: t, where: `parent_id IN (SELECT id FROM "${p}" WHERE active)` });
  const fill = `INSERT INTO "${t}" SELECT g, 1 + g % 2, g FROM generate_series(1, 10) g`;

  before(async () => {
    admin = await openAdmin();
    await admin.query(`
      CREATE TABLE "${p}" (id int PRIMARY KEY, active boolean NOT NULL);
      CREATE TABLE "${t}" (id int PRIMARY KEY, parent_id int, n int NOT NULL);
      INSERT INTO "${p}" VALUES (1, true), (2, false);
      ${fill};
    `);
    server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" } });
  });

  after(async () => {
    await server?.stop();
    if (admin) {
      await server?.dropReplicationObjects(admin).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS "${t}", "${p}" CASCADE`).catch(() => {});
      await admin.close();
    }
  });

  /** Reads a shape from nothing and returns where the client stands. */
  const sync = async (params: Record<string, string>): Promise<{ handle: string; offset: string }> => {
    let offset = "-1";
    let handle = "";
    for (let i = 0; i < 100; i++) {
      const res = await request(server.port, `/v1/shape?${qs({ ...params, offset, ...(handle ? { handle } : {}) })}`);
      assert.equal(res.status, 200, `a new client is answered ${res.status}: ${res.body.slice(0, 200)}`);
      handle = res.headers["electric-handle"] ?? handle;
      offset = res.headers["electric-offset"] ?? offset;
      if ("electric-up-to-date" in res.headers) return { handle, offset };
    }
    throw new Error("a new client was not up to date after 100 requests");
  };

  const CASES: Array<{ label: string; params: () => Record<string, string>; act: () => Promise<void> }> = [
    {
      label: "TRUNCATE",
      params: plain,
      act: async () => {
        await admin.query(`TRUNCATE "${t}"`);
        await admin.query(fill);
      },
    },
    { label: "DELETE /v1/shape", params: plain, act: async () => void (await request(server.port, `/v1/shape?${qs(plain())}`, { method: "DELETE" })) },
    {
      label: "a column is added to the table",
      params: plain,
      act: async () => {
        await admin.query(`ALTER TABLE "${t}" ADD COLUMN extra text`);
        await admin.query(`UPDATE "${t}" SET n = n + 1 WHERE id = 1`);
      },
    },
    {
      label: "TRUNCATE of the table a subquery reads",
      params: subquery,
      act: async () => {
        await admin.query(`TRUNCATE "${p}"`);
        await admin.query(`INSERT INTO "${p}" VALUES (1, true), (2, false)`);
      },
    },
  ];

  for (const c of CASES) {
    it(`${c.label}: the 409 names another handle, and a client that starts over holds the rows Postgres returns`, async () => {
      const held = await sync(c.params());
      await c.act();
      let status = 0;
      let named: string | undefined;
      for (const deadline = Date.now() + 8_000; Date.now() < deadline; await sleep(100)) {
        const res = await request(server.port, `/v1/shape?${qs({ ...c.params(), offset: held.offset, handle: held.handle })}`);
        status = res.status;
        named = res.headers["electric-handle"];
        if (status === 409) break;
      }
      assert.equal(status, 409, "the client that held the shape was not told to start over");
      assert.notEqual(named, held.handle, "the 409 names the handle the client was told to drop");
      const again = await sync(c.params());
      assert.notEqual(again.handle, held.handle, "a new sync is answered with the handle the client was told to drop");
      const mirror = new ShapeMirror(() => server.port, c.params());
      await mirror.catchUp();
      const where = c.params().where;
      const truth = await rowsOf(admin, `SELECT id FROM "${t}"${where ? ` WHERE ${where}` : ""} ORDER BY id`);
      assert.deepEqual([...mirror.rows.values()].map((row) => Number(row.id)).sort((a, b) => a - b), truth.map((row) => Number(row.id)));
    });
  }
});

describe("after compaction with purgeTombstones (in process)", () => {
  const PURGE_GAP = "after a purge a new client's first page ends at an offset the server refuses, and the 409 keeps the handle (#157)";
  const relation: RelationInfo = {
    oid: 7778,
    schema: "public",
    table: "purged_items",
    replicaIdentity: "d",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
      { name: "v", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    ],
  };
  let server: Awaited<ReturnType<typeof startElectricServer>>;
  let held = { handle: "", offset: "" };
  /** The table as a query would find it now: a server that starts the shape over reads it again. */
  const table = new Map<string, string>([["1", "a"], ["2", "b"], ["3", "c"]]);

  const get = async (query: Record<string, string>): Promise<{ status: number; handle: string | null; offset: string | null; upToDate: boolean; ids: string[] }> => {
    const res = await server.handler(new Request(`http://in-process/v1/shape?${qs({ table: "purged_items", ...query })}`));
    const body = await res.text();
    const messages = res.status === 200 ? messagesOf({ status: 200, headers: {}, body } as Parameters<typeof messagesOf>[0]) : [];
    return {
      status: res.status,
      handle: res.headers.get("electric-handle"),
      offset: res.headers.get("electric-offset"),
      upToDate: res.headers.has("electric-up-to-date"),
      ids: messages.filter((m) => m.value).map((m) => `${String(m.headers.operation)} ${String(m.value!.id)}`),
    };
  };

  before(async () => {
    server = await startElectricServer({
      listenHttp: false,
      livePollTimeoutMs: 300,
      snapshotProvider: {
        async queryTableSnapshot() {
          return { relation, lsn: 1n, rows: [...table].map(([id, v]) => ({ id, v })) };
        },
      },
    } as Parameters<typeof startElectricServer>[0]);
    const first = await get({ offset: "-1" });
    held = { handle: first.handle ?? "", offset: first.offset ?? "" };
    let lsn = 100n;
    const commit = (changes: Parameters<typeof server.shapeManager.applyTransaction>[0]["changes"]): void => {
      lsn += 10n;
      server.shapeManager.applyTransaction({ xid: Number(lsn), lsn, commitTimestampUs: lsn * 100n, changes });
    };
    table.delete("1");
    commit([{ kind: "delete", relation, oldRow: null, keyRow: { id: "1" } }]);
    table.delete("2");
    commit([{ kind: "delete", relation, oldRow: null, keyRow: { id: "2" } }]);
    table.set("4", "d");
    commit([{ kind: "insert", relation, newRow: { id: "4", v: "d" } }]);
    server.shapeManager.compactAll({ keepTailCount: 0, purgeTombstones: true });
  });

  after(async () => {
    await server?.stop();
  });

  it("a new client gets up to date and holds the rows that are left", knownGap(PURGE_GAP), async () => {
    const rows = new Set<string>();
    let offset = "-1";
    let handle = "";
    const answers: string[] = [];
    for (let i = 0; i < 6; i++) {
      const res = await get({ offset, ...(handle ? { handle } : {}) });
      answers.push(`offset=${offset} -> ${res.status}`);
      assert.equal(res.status, 200, `the requests of a new client were answered: ${answers.join(", ")}`);
      for (const change of res.ids) {
        const [operation, id] = change.split(" ") as [string, string];
        if (operation === "delete") rows.delete(id);
        else rows.add(id);
      }
      offset = res.offset ?? offset;
      handle = res.handle ?? handle;
      if (res.upToDate) break;
    }
    assert.deepEqual([...rows].sort(), ["3", "4"]);
  });

  it("a client behind the purge is told to start over under another handle", knownGap(PURGE_GAP), async () => {
    const res = await get({ offset: held.offset, handle: held.handle });
    assert.equal(res.status, 409);
    assert.notEqual(res.handle, held.handle, "the 409 names the handle the client was told to drop");
  });
});
