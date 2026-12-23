/**
 * The position an SSE `up-to-date` names must not pass a commit the client has not been
 * sent. SSE clients resume at `${global_last_seen_lsn}_0`. A new shape's snapshot is taken
 * at the current WAL position, ahead of commits the replication stream still has to
 * deliver; naming that position made clients of every other shape skip those commits.
 */

import assert from "node:assert/strict";
import { copyFileSync, existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { startServer, type RunningSlipstreamServer } from "../src/http/server.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { RelationInfo } from "../src/types.ts";

const relation = (table: string, oid: number): RelationInfo => ({
  oid,
  schema: "public",
  table,
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
});
const items = relation("items", 7101);
const other = relation("other", 7102);

const APPLIED = 200n;
const PENDING = 500n;
const SNAPSHOT = 900n;

const endpoints = {
  shape: "/v1/shape?table=items",
  query: `/v1/query?sql=${encodeURIComponent("SELECT id, title FROM items")}`,
};

function start(sqlitePath: string, sseTimeoutMs: number) {
  return startServer({
    listenHttp: false,
    port: 0,
    sqlitePath,
    sseTimeoutMs,
    livePollTimeoutMs: 20,
    snapshotProvider: {
      async queryTableSnapshot(def: { table: string }) {
        return def.table === "items"
          ? { relation: items, lsn: 100n, rows: [{ id: "1", title: "row-1" }] }
          : { relation: other, lsn: SNAPSHOT, rows: [] };
      },
    },
  });
}

function commit(server: RunningSlipstreamServer, lsn: bigint, id: string) {
  return server.liveQueryManager.applyTransaction({
    xid: Number(lsn),
    lsn,
    commitTimestampUs: lsn,
    changes: [{ kind: "insert", relation: items, newRow: { id, title: `row-${id}` } }],
  });
}

const get = (server: RunningSlipstreamServer, pathAndQuery: string) =>
  server.handler(new Request(`http://localhost${pathAndQuery}`));

/** Every `global_last_seen_lsn` in an SSE body, in order. */
const sentLsns = (body: string) =>
  [...body.matchAll(/"global_last_seen_lsn":"(\d+)"/g)].map((m) => BigInt(m[1]!));

for (const [kind, endpoint] of Object.entries(endpoints)) {
  describe(`SSE up-to-date position on /v1/${kind}`, () => {
    /**
     * A client at commit 200 while commit 500 is still on its way from Postgres and
     * another shape has just been snapshotted at 900.
     */
    async function withBehindStream(
      fn: (ctx: { server: RunningSlipstreamServer; at: string; sqlitePath: string }) => Promise<void>,
      sseTimeoutMs = 60
    ) {
      const dir = mkdtempSync(path.join(tmpdir(), "slipstream-sse-lsn-"));
      const sqlitePath = path.join(dir, "shapes.sqlite");
      const server = await start(sqlitePath, sseTimeoutMs);
      try {
        const initial = await get(server, `${endpoint}&offset=-1`);
        assert.equal(initial.status, 200);
        const handle = initial.headers.get("electric-handle")!;
        commit(server, APPLIED, "2");
        assert.equal((await get(server, "/v1/shape?table=other&offset=-1")).status, 200);
        assert.equal(server.liveQueryManager.getGlobalLastSeenLsn(), SNAPSHOT);
        await fn({ server, sqlitePath, at: `${endpoint}&handle=${handle}` });
      } finally {
        await server.stop();
        rmSync(dir, { recursive: true, force: true });
      }
    }

    it("lets a client resume before a pending commit when the stream times out", async () => {
      await withBehindStream(async ({ server, at }) => {
        const body = await (await get(server, `${at}&offset=100_0&live=true&live_sse=true`)).text();
        assert.match(body, /row-2/);
        const lsns = sentLsns(body);
        assert.equal(lsns.length, 2, "one frame with the row, one at the deadline");
        assert.ok(lsns[0]! <= lsns[1]!);
        assert.ok(lsns[1]! >= APPLIED && lsns[1]! < PENDING, `sent ${lsns[1]}`);

        commit(server, PENDING, "3");
        const resumed = await (await get(server, `${at}&offset=${lsns[1]}_0`)).text();
        assert.match(resumed, /row-3/);
        assert.doesNotMatch(resumed, /row-2/);
      });
    });

    it("does so when the server drains, across a restart and a crash", async () => {
      await withBehindStream(async ({ server, at, sqlitePath }) => {
        const response = await get(server, `${at}&offset=100_0&live=true&live_sse=true`);
        const reader = response.body!.getReader();
        const first = new TextDecoder().decode((await reader.read()).value);
        assert.match(first, /row-2/);

        // What a killed process leaves on disk at the moment the client has the position.
        const crashed = `${sqlitePath}.crashed`;
        for (const suffix of ["", "-wal"]) {
          if (existsSync(sqlitePath + suffix)) copyFileSync(sqlitePath + suffix, crashed + suffix);
        }
        const image = new SqliteShapeLogStore(crashed);
        assert.ok(image.getLastAppliedLsn() >= sentLsns(first).at(-1)!);
        image.close();

        server.liveQueryManager.drainLiveRequests();
        let rest = "";
        for (let r = await reader.read(); !r.done; r = await reader.read()) {
          rest += new TextDecoder().decode(r.value);
        }
        const last = sentLsns(rest).at(-1)!;
        assert.ok(last >= sentLsns(first).at(-1)! && last < PENDING, `sent ${last}`);

        await server.stop();
        for (const file of [sqlitePath, crashed]) {
          const next = await start(file, 60);
          try {
            commit(next, PENDING, "3");
            const resumed = await get(next, `${at}&offset=${last}_0`);
            assert.equal(resumed.status, 200);
            assert.match(await resumed.text(), /row-3/);
          } finally {
            await next.stop();
          }
        }
      }, 30_000);
    });

    it("never names a position behind the one the client resumed from", async () => {
      await withBehindStream(async ({ server, at }) => {
        for (const [offset, least] of [
          ["200_0", 200n],
          ["200_1", 201n],
          ["700_0", 700n],
          ["700_3", 701n],
        ] as const) {
          const body = await (await get(server, `${at}&offset=${offset}&live=true&live_sse=true`)).text();
          assert.deepEqual(sentLsns(body), [least], `from ${offset}`);
        }
      });
    });

    it("sends a pending commit to a client that switches from catch-up or long-polling", async () => {
      await withBehindStream(async ({ server, at }) => {
        // These answers may carry the snapshot's LSN; clients follow `electric-offset`.
        const catchUp = await get(server, `${at}&offset=100_0`);
        const afterCatchUp = catchUp.headers.get("electric-offset")!;
        const poll = await get(server, `${at}&offset=${afterCatchUp}&live=true`);
        const afterPoll = poll.headers.get("electric-offset") ?? afterCatchUp;
        for (const offset of [afterCatchUp, afterPoll]) {
          assert.ok(BigInt(offset.split("_")[0]!) <= APPLIED, offset);
        }
        commit(server, PENDING, "3");
        for (const offset of [afterCatchUp, afterPoll]) {
          const body = await (await get(server, `${at}&offset=${offset}&live=true&live_sse=true`)).text();
          assert.match(body, /row-3/);
        }
      });
    });
  });
}
