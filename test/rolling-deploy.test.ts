/**
 * Graceful Rolling-Deploy Handover & Client Reconnect Suite (#7).
 *
 * Verifies end-to-end zero-409 deploys across:
 * 1. Multi-version rolling handovers (`v1 -> v2 -> v3`) with on-disk SQLite, active `55006`
 *    replication slot release (`CopyDone`), continuous WAL writes, and live `ShapeStream`/`Shape`
 *    clients (both long-poll and `liveSse: true`, plus filtered `WHERE` shapes).
 * 2. `@electric-sql/client` SSE `onopen` safety (`electric-offset` header equals `parsedReq.offset`,
 *    never jumping ahead of unread SSE body events if the stream drops before `up-to-date`).
 * 3. Browser CORS `Access-Control-Expose-Headers: ..., retry-after`, handler-level `503 Retry-After: 1`
 *    during drain (preventing `<1000ms` short-SSE permanent fallback to long-polling), and pre-slot
 *    readiness gating (`isReady`) while a retiring instance still holds the replication slot.
 * 4. Optional load-balancer `preDrainDelayMs` cutover grace (`/v1/health` reports `503 draining`
 *    while `/v1/shape` keeps serving traffic until proxies shift).
 * 5. Monotonic `global_last_seen_lsn` across restarts when snapshot LSNs exceed `last_applied_lsn`.
 * 6. Live Postgres 17 rolling CLI deploy (`v1 -> v2` overlapping on SQLite `EXCLUSIVE` file lock +
 *    replication slot) with concurrent long-poll, `live_sse=true`, and subquery followers.
 */

import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import http from "node:http";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import {
  Shape,
  ShapeStream,
  parseRetryAfterMs,
} from "../src/client/shape-stream.ts";
import { EXPOSED_ELECTRIC_HEADERS } from "../src/http/headers.ts";
import { startElectricServer, type RunningElectricServer } from "../src/http/server.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import type { RelationInfo, RowData } from "../src/types.ts";
import { ShapeFollower } from "./fault/harness.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";
import { MockPostgresTcpServer } from "./mock-pg-server.ts";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

interface KeepAliveResult {
  status: number;
  headers: Record<string, string | undefined>;
}
interface KeepAliveError extends Error {
  code?: string;
  reusedSocket: boolean;
  gotResponse: boolean;
}

/** GET over a keep-alive agent; failures report whether the socket was reused and whether a response had started. */
function keepAliveGet(agent: http.Agent, url: string): Promise<KeepAliveResult> {
  return new Promise((resolve, reject) => {
    let gotResponse = false;
    let settled = false;
    const req = http.get(url, { agent });
    const fail = (err: Error) => {
      if (settled) return;
      settled = true;
      reject(
        Object.assign(err, { reusedSocket: req.reusedSocket, gotResponse })
      );
    };
    req.on("error", fail);
    req.on("response", (res) => {
      gotResponse = true;
      res.on("error", fail);
      res.on("close", () => {
        if (!res.complete) {
          fail(Object.assign(new Error("response aborted"), { code: "ECONNRESET" }));
        }
      });
      res.on("end", () => {
        if (settled) return;
        settled = true;
        const headers: Record<string, string | undefined> = {};
        for (const [k, v] of Object.entries(res.headers)) {
          headers[k] = Array.isArray(v) ? v.join(", ") : v;
        }
        resolve({ status: res.statusCode ?? 0, headers });
      });
      res.resume();
    });
  });
}

/** Reads one HTTP/1.1 response (headers + Content-Length body) off a raw socket. */
function readRawResponse(sock: net.Socket): Promise<string> {
  return new Promise((resolve, reject) => {
    let buf = "";
    const onData = (d: Buffer) => {
      buf += d.toString("latin1");
      const headEnd = buf.indexOf("\r\n\r\n");
      if (headEnd < 0) return;
      const len = Number(/content-length: *(\d+)/i.exec(buf.slice(0, headEnd))?.[1] ?? 0);
      if (buf.length >= headEnd + 4 + len) {
        cleanup();
        resolve(buf);
      }
    };
    const onError = (err: Error) => {
      cleanup();
      reject(err);
    };
    const onClose = () => {
      cleanup();
      reject(Object.assign(new Error(`closed after ${JSON.stringify(buf)}`), { code: "ECLOSED" }));
    };
    const cleanup = () => {
      sock.off("data", onData);
      sock.off("error", onError);
      sock.off("close", onClose);
    };
    sock.on("data", onData);
    sock.on("error", onError);
    sock.on("close", onClose);
  });
}

const RAW_HEALTH_REQUEST = "GET /v1/health HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n";

/** Blocks the event loop so I/O piles up in the kernel without being polled. */
function busyWait(ms: number) {
  const until = Date.now() + ms;
  while (Date.now() < until) {
    // spin
  }
}

const todosRel: RelationInfo = {
  oid: 41001,
  schema: "public",
  table: "todos",
  replicaIdentity: "d",
  columns: [
    {
      name: "id",
      typeOid: 23,
      typeName: "int4",
      typeMod: -1,
      isKey: true,
      pkIndex: 0,
      notNull: true,
    },
    {
      name: "title",
      typeOid: 25,
      typeName: "text",
      typeMod: -1,
      isKey: false,
      notNull: true,
    },
    {
      name: "done",
      typeOid: 16,
      typeName: "bool",
      typeMod: -1,
      isKey: false,
      notNull: true,
    },
  ],
};

async function waitFor(
  label: string,
  predicate: () => boolean,
  timeoutMs = 8_000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await sleep(15);
  }
  throw new Error(`Timed out waiting for: ${label}`);
}

describe("Graceful rolling deploys & seamless client reconnects (#7)", () => {
  it("exposes retry-after via CORS Access-Control-Expose-Headers and parses delta-seconds & HTTP-date", () => {
    assert.ok(
      EXPOSED_ELECTRIC_HEADERS.split(",")
        .map((h) => h.trim().toLowerCase())
        .includes("retry-after"),
      `Expected retry-after in EXPOSED_ELECTRIC_HEADERS: ${EXPOSED_ELECTRIC_HEADERS}`
    );
    assert.equal(parseRetryAfterMs("1"), 1000);
    assert.equal(parseRetryAfterMs("0.25"), 250);
    const futureHttpDate = new Date(Date.now() + 2_500).toUTCString();
    const parsedDateMs = parseRetryAfterMs(futureHttpDate);
    assert.ok(parsedDateMs >= 1_000 && parsedDateMs <= 3_500);
    assert.equal(parseRetryAfterMs(null), 0);
    assert.equal(parseRetryAfterMs("invalid"), 0);
  });

  it("keeps SSE initial electric-offset header at parsedReq.offset so early stream drops never skip unread changes", async () => {
    const rows: RowData[] = [{ id: "1", title: "seed", done: "f" }];
    const server = await startElectricServer({
      listenHttp: false,
      snapshotProvider: {
        async queryTableSnapshot() {
          return { relation: todosRel, lsn: 100n, rows: [...rows] };
        },
      },
      sseTimeoutMs: 60_000,
      sseHeartbeatIntervalMs: 30_000,
    });

    try {
      const initRes = await server.handler(
        new Request("http://localhost/v1/shape?table=todos&offset=-1")
      );
      assert.equal(initRes.status, 200);
      await initRes.json();
      const handle = initRes.headers.get("electric-handle")!;
      const offset0 = initRes.headers.get("electric-offset")!;
      assert.equal(offset0, "0_0");

      // Commit row 2 BEFORE the client opens its SSE stream at `offset=0_0`.
      await server.shapeManager.applyTransaction({
        xid: 11,
        lsn: 200n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "insert",
            relation: todosRel,
            newRow: { id: "2", title: "pending-before-sse-open", done: "t" },
          },
        ],
      });

      const sseAbort = new AbortController();
      const sseRes = await server.handler(
        new Request(
          `http://localhost/v1/shape?table=todos&handle=${handle}&offset=${offset0}&live=true&live_sse=true`,
          { signal: sseAbort.signal }
        )
      );
      assert.equal(sseRes.status, 200);
      // CRITICAL for `@electric-sql/client` `onopen`: header offset MUST stay `0_0` (not `200_0`),
      // because the client updates its cursor from `electric-offset` before reading any SSE events!
      assert.equal(sseRes.headers.get("electric-offset"), offset0);

      // Simulate connection drop right after `onopen` before the client processes the SSE body.
      sseAbort.abort();
      await sseRes.body?.cancel().catch(() => {});

      // Client reconnects using the offset from `onopen` (`0_0`) and MUST still receive row 2!
      const catchupRes = await server.handler(
        new Request(
          `http://localhost/v1/shape?table=todos&handle=${handle}&offset=${sseRes.headers.get("electric-offset")}`
        )
      );
      assert.equal(catchupRes.status, 200);
      const batch = (await catchupRes.json()) as Array<{
        value?: { id?: string; title?: string };
      }>;
      assert.equal(
        batch.some((m) => m.value?.id === "2"),
        true,
        "Reconnect from SSE onopen header offset must not skip unread row 2"
      );
    } finally {
      await server.stop();
    }
  });

  it("answers 503 Retry-After: 1 from handler during drain and while waiting on initial replication slot takeover", async () => {
    const pg = new MockPostgresTcpServer({
      authMode: "trust",
      initialLsn: 0x3000n,
      enforceSingleActiveSlot: true,
    });
    pg.registerTable(todosRel, [{ id: "1", title: "one", done: "f" }]);

    const dir = mkdtempSync(path.join(tmpdir(), "ets-slot-gate-"));
    const sqliteA = path.join(dir, "a.sqlite");
    const sqliteB = path.join(dir, "b.sqlite");
    let serverA: RunningElectricServer | undefined;
    let serverB: RunningElectricServer | undefined;

    try {
      serverA = await startElectricServer({
        listenHttp: false,
        databaseUrl: pg.connectionUrl,
        pgStreamFactory: () => pg.connectInMemoryStream(),
        sqlitePath: sqliteA,
        slotName: "shared_slot",
      });
      await waitFor(
        "serverA connected to slot",
        () => pg.activeReplicationClientCount === 1
      );

      // Start serverB while serverA still holds `shared_slot` (`55006 slot is active`),
      // with a short `initialConnectTimeoutMs` so we can probe serverB before takeover.
      serverB = await startElectricServer({
        listenHttp: false,
        databaseUrl: pg.connectionUrl,
        pgStreamFactory: () => pg.connectInMemoryStream(),
        sqlitePath: sqliteB,
        slotName: "shared_slot",
        initialConnectTimeoutMs: 50,
      });

      const healthWhileStarting = await serverB.handler(
        new Request("http://localhost/v1/health")
      );
      assert.equal(healthWhileStarting.status, 503);
      assert.deepEqual(await healthWhileStarting.json(), { status: "starting" });

      const shapeWhileStarting = await serverB.handler(
        new Request("http://localhost/v1/shape?table=todos&offset=-1")
      );
      assert.equal(shapeWhileStarting.status, 503);
      assert.equal(shapeWhileStarting.headers.get("retry-after"), "1");
      assert.equal(
        shapeWhileStarting.headers
          .get("access-control-expose-headers")
          ?.includes("retry-after"),
        true
      );

      const queryWhileStarting = await serverB.handler(
        new Request(
          `http://localhost/v1/query?sql=${encodeURIComponent("SELECT id, title FROM todos")}&offset=-1`
        )
      );
      assert.equal(queryWhileStarting.status, 503);
      assert.equal(queryWhileStarting.headers.get("retry-after"), "1");
      assert.equal(
        queryWhileStarting.headers
          .get("access-control-expose-headers")
          ?.includes("retry-after"),
        true
      );

      // Now gracefully stop serverA: it sends CopyDone, releases `shared_slot`,
      // and serverB's 250ms `slotBusy` loop immediately takes over and becomes ready!
      await serverA.stop();
      await waitFor(
        "serverB takes over replication slot",
        () => pg.activeReplicationClientCount === 1
      );

      const healthActive = await serverB.handler(
        new Request("http://localhost/v1/health")
      );
      assert.equal(healthActive.status, 200);
      assert.deepEqual(await healthActive.json(), { status: "active" });

      const shapeReady = await serverB.handler(
        new Request("http://localhost/v1/shape?table=todos&offset=-1")
      );
      assert.equal(shapeReady.status, 200);
      await shapeReady.arrayBuffer();

      const queryReady = await serverB.handler(
        new Request(
          `http://localhost/v1/query?sql=${encodeURIComponent("SELECT id, title FROM todos")}&offset=-1`
        )
      );
      assert.equal(queryReady.status, 200);
      await queryReady.arrayBuffer();

      // Once serverB starts draining, handler itself returns 503 Retry-After: 1 on both /v1/shape and /v1/query
      // (preventing 0ms tight loops and <1000ms short-SSE fallback).
      serverB.shapeManager.drainLiveRequests();
      serverB.liveQueryManager.drainLiveRequests();
      const healthDraining = await serverB.handler(
        new Request("http://localhost/v1/health")
      );
      assert.equal(healthDraining.status, 503);
      assert.deepEqual(await healthDraining.json(), { status: "draining" });

      const sseWhileDraining = await serverB.handler(
        new Request(
          "http://localhost/v1/shape?table=todos&offset=-1"
        )
      );
      assert.equal(sseWhileDraining.status, 503);
      assert.equal(sseWhileDraining.headers.get("retry-after"), "1");

      const queryWhileDraining = await serverB.handler(
        new Request(
          `http://localhost/v1/query?sql=${encodeURIComponent("SELECT id, title FROM todos")}&offset=-1`
        )
      );
      assert.equal(queryWhileDraining.status, 503);
      assert.equal(queryWhileDraining.headers.get("retry-after"), "1");
    } finally {
      await serverA?.stop().catch(() => {});
      await serverB?.stop().catch(() => {});
      await pg.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("supports preDrainDelayMs load-balancer cutover grace and preserves monotonic global_last_seen_lsn across restarts", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "ets-predrain-"));
    const sqlitePath = path.join(dir, "shapes.sqlite");
    let currentLsn = 200n;

    const makeProvider = () => ({
      async queryTableSnapshot(def: { table: string }) {
        return {
          relation: { ...todosRel, table: def.table, oid: def.table === "todos" ? 41001 : 41002 },
          lsn: currentLsn,
          rows: [{ id: "1", title: def.table, done: "f" }],
        };
      },
    });

    const s1 = await startElectricServer({
      port: 0,
      sqlitePath,
      snapshotProvider: makeProvider(),
      preDrainDelayMs: 120,
      livePollTimeoutMs: 10_000,
    });

    try {
      // Snapshot `todos` at LSN 200, then another table `other_todos` at LSN 900.
      const rA = await fetch(`${s1.url}/v1/shape?table=todos&offset=-1`);
      await rA.json();
      const handleA = rA.headers.get("electric-handle")!;
      const offsetA = rA.headers.get("electric-offset")!;

      currentLsn = 900n;
      const rB = await fetch(`${s1.url}/v1/shape?table=other_todos&offset=-1`);
      await rB.json();

      // Begin stop with `preDrainDelayMs = 120`: `/v1/health` flips to 503 draining immediately,
      // while `/v1/shape` still serves 200 during the LB cutover grace window.
      const stopping = s1.stop();
      await sleep(20);

      const healthDuringGrace = await fetch(`${s1.url}/v1/health`);
      assert.equal(healthDuringGrace.status, 503);
      assert.deepEqual(await healthDuringGrace.json(), { status: "draining" });

      const shapeDuringGrace = await fetch(
        `${s1.url}/v1/shape?table=todos&handle=${handleA}&offset=${offsetA}`
      );
      assert.equal(shapeDuringGrace.status, 200);
      const graceMsgs = (await shapeDuringGrace.json()) as Array<{
        headers?: { control?: string; global_last_seen_lsn?: string };
      }>;
      assert.equal(graceMsgs.at(-1)?.headers?.global_last_seen_lsn, "900");

      await stopping;

      // Restart `s2` on the same SQLite file: `todos` (snapshotted at LSN 200) must NOT regress
      // `global_last_seen_lsn` below 900!
      const s2 = await startElectricServer({
        port: 0,
        sqlitePath,
        snapshotProvider: makeProvider(),
      });
      try {
        const afterRestart = await fetch(
          `${s2.url}/v1/shape?table=todos&handle=${handleA}&offset=${offsetA}`
        );
        assert.equal(afterRestart.status, 200);
        assert.equal(afterRestart.headers.get("electric-handle"), handleA);
        const msgs2 = (await afterRestart.json()) as Array<{
          headers?: { control?: string; global_last_seen_lsn?: string };
        }>;
        assert.equal(msgs2.at(-1)?.headers?.global_last_seen_lsn, "900");
      } finally {
        await s2.stop();
      }
    } finally {
      await s1.stop().catch(() => {});
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("deduplicates WAL inserts/updates already visible in an async subquery move-in pgSnapshot", async () => {
    const orgsRel: RelationInfo = {
      oid: 42001,
      schema: "public",
      table: "orgs",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "active", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false, notNull: true },
      ],
    };
    const projsRel: RelationInfo = {
      oid: 42002,
      schema: "public",
      table: "projects",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "org_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false, notNull: true },
        { name: "name", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
      ],
    };

    const server = await startElectricServer({
      listenHttp: false,
      snapshotProvider: {
        async queryTableSnapshot(def) {
          if (def.table === "orgs") {
            return {
              relation: orgsRel,
              lsn: 100n,
              pgSnapshot: { xmin: 10n, xmax: 20n, xipList: [] },
              rows: [{ id: "1", active: "t" }, { id: "2", active: "f" }],
            };
          }
          return {
            relation: projsRel,
            lsn: 100n,
            pgSnapshot: { xmin: 10n, xmax: 20n, xipList: [] },
            rows: [{ id: "1", org_id: "1", name: "p1" }],
          };
        },
        async queryRows() {
          // Simulates async move-in query executing at xmax=55 after xid=51 already committed row 26!
          return {
            relation: projsRel,
            lsn: 215n,
            rows: [{ id: "26", org_id: "2", name: "p26" }],
            pgSnapshot: { xmin: 20n, xmax: 55n, xipList: [] },
          };
        },
      },
    });

    try {
      const subqShape = await server.shapeManager.getOrCreateShape({
        schema: "public",
        table: "projects",
        where: "org_id IN (SELECT id FROM orgs WHERE active = true)",
        replica: "full",
      });
      const offset0 = subqShape.currentOffset;

      // 1. Flip org 2 active (xid=50): triggers async move-in query at pgSnapshot xmax=55 (returning row 26).
      await server.shapeManager.applyTransaction({
        xid: 50,
        lsn: 200n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "update",
            relation: orgsRel,
            oldRow: { id: "2", active: "f" },
            keyRow: null,
            newRow: { id: "2", active: "t" },
            unchangedToastColumns: new Set(),
          },
        ],
      });

      // 2. WAL later delivers xid=51 (the INSERT of row 26 that was already visible in move-in xmax=55),
      // followed by xid=56 (a post-move-in UPDATE of row 26 that is >= xmax=55).
      await server.shapeManager.applyTransaction({
        xid: 51,
        lsn: 210n,
        commitTimestampUs: 2000n,
        changes: [
          {
            kind: "insert",
            relation: projsRel,
            newRow: { id: "26", org_id: "2", name: "p26" },
          },
        ],
      });
      await server.shapeManager.applyTransaction({
        xid: 56,
        lsn: 220n,
        commitTimestampUs: 3000n,
        changes: [
          {
            kind: "update",
            relation: projsRel,
            oldRow: { id: "26", org_id: "2", name: "p26" },
            keyRow: null,
            newRow: { id: "26", org_id: "2", name: "p26-v2" },
            unchangedToastColumns: new Set(),
          },
        ],
      });

      const chunk = subqShape.readChunk(offset0, 100)!;
      const opsFor26 = chunk.entries
        .filter((m): m is import("../src/types.ts").ChangeMessage => "key" in m && m.key.endsWith('/"26"'))
        .map((m) => `${m.headers.operation}:${(m.value as { name?: string }).name}`);
      // Exactly ONE insert (from move-in) + ONE update (post-snapshot xid=56), zero duplicate insert from xid=51!
      assert.deepEqual(opsFor26, ["insert:p26", "update:p26-v2"]);
    } finally {
      await server.stop();
    }
  });

  it("keeps move-in coverage across a restart so lagging WAL never re-inserts rows a move-in already sent", async () => {
    const orgsRel: RelationInfo = {
      oid: 43001,
      schema: "public",
      table: "orgs",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "active", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false, notNull: true },
      ],
    };
    const projsRel: RelationInfo = {
      oid: 43002,
      schema: "public",
      table: "projects",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "org_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false, notNull: true },
        { name: "name", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
      ],
    };
    const snapshotProvider = {
      async queryTableSnapshot(def: { table: string }) {
        if (def.table === "orgs") {
          return {
            relation: orgsRel,
            lsn: 100n,
            pgSnapshot: { xmin: 10n, xmax: 20n, xipList: [] },
            rows: [{ id: "1", active: "t" }, { id: "2", active: "f" }],
          };
        }
        return {
          relation: projsRel,
          lsn: 100n,
          pgSnapshot: { xmin: 10n, xmax: 20n, xipList: [] },
          rows: [{ id: "1", org_id: "1", name: "p1" }],
        };
      },
      async queryRows() {
        // The move-in query runs while replication lags: xid 51 (the insert of row 26) has
        // committed and is visible here, but its WAL has not reached the server yet.
        return {
          relation: projsRel,
          lsn: 215n,
          rows: [{ id: "26", org_id: "2", name: "p26" }],
          pgSnapshot: { xmin: 20n, xmax: 55n, xipList: [] },
        };
      },
    };
    const shapeDef = {
      schema: "public",
      table: "projects",
      where: "org_id IN (SELECT id FROM orgs WHERE active = true)",
      replica: "full" as const,
    };
    const dir = mkdtempSync(path.join(tmpdir(), "ets-movein-restart-"));
    const sqlitePath = path.join(dir, "shapes.db");
    let server: RunningElectricServer | undefined;

    try {
      // v1: org 2 turns active (xid 50), the move-in sends row 26, then v1 stops before
      // the lagging WAL for xid 51 arrives.
      server = await startElectricServer({ listenHttp: false, sqlitePath, snapshotProvider });
      const v1Shape = await server.shapeManager.getOrCreateShape(shapeDef);
      const handle = v1Shape.handle;
      const offset0 = v1Shape.currentOffset;
      await server.shapeManager.applyTransaction({
        xid: 50,
        lsn: 200n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "update",
            relation: orgsRel,
            oldRow: { id: "2", active: "f" },
            keyRow: null,
            newRow: { id: "2", active: "t" },
            unchangedToastColumns: new Set(),
          },
        ],
      });
      await server.stop();
      server = undefined;

      // v2 takes over the same SQLite file and receives the WAL v1 never saw.
      server = await startElectricServer({ listenHttp: false, sqlitePath, snapshotProvider });
      const v2Shape = await server.shapeManager.getOrCreateShape(shapeDef);
      assert.equal(v2Shape.handle, handle, "v2 resumes the same shape");
      await server.shapeManager.applyTransaction({
        xid: 51,
        lsn: 210n,
        commitTimestampUs: 2000n,
        changes: [
          {
            kind: "insert",
            relation: projsRel,
            newRow: { id: "26", org_id: "2", name: "p26" },
          },
        ],
      });
      // xid 56 started after the move-in snapshot (xmax 55): it is a real change, and it
      // shows every transaction the snapshot saw has arrived, so the coverage is dropped.
      await server.shapeManager.applyTransaction({
        xid: 56,
        lsn: 220n,
        commitTimestampUs: 3000n,
        changes: [
          {
            kind: "update",
            relation: projsRel,
            oldRow: { id: "26", org_id: "2", name: "p26" },
            keyRow: null,
            newRow: { id: "26", org_id: "2", name: "p26-v2" },
            unchangedToastColumns: new Set(),
          },
        ],
      });

      const chunk = v2Shape.readChunk(offset0, 100)!;
      const opsFor26 = chunk.entries
        .filter((m): m is import("../src/types.ts").ChangeMessage => "key" in m && m.key.endsWith('/"26"'))
        .map((m) => `${m.headers.operation}:${(m.value as { name?: string }).name}`);
      assert.deepEqual(opsFor26, ["insert:p26", "update:p26-v2"]);
      assert.deepEqual(server.store.getMoveInCoverage?.(handle), []);
    } finally {
      await server?.stop().catch(() => {});
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("performs zero-409 multi-version rolling deploys (v1 -> v2 -> v3) across shared SQLite and single active slot with live long-poll, SSE, and filtered Shape clients", async () => {
    const pg = new MockPostgresTcpServer({
      authMode: "trust",
      initialLsn: 0x4000n,
      enforceSingleActiveSlot: true,
    });
    const tableState: RowData[] = [
      { id: "1", title: "todo-1", done: "f" },
      { id: "2", title: "todo-2", done: "t" },
    ];
    pg.registerTable(todosRel, tableState);

    const dir = mkdtempSync(path.join(tmpdir(), "ets-rolling-v123-"));
    const sqlitePath = path.join(dir, "shapes.sqlite");

    // Reserve an ephemeral port so v1 -> v2 -> v3 bind the exact same URL just like a real deploy.
    const port = await new Promise<number>((resolve, reject) => {
      const probe = net.createServer();
      probe.once("error", reject);
      probe.listen(0, "127.0.0.1", () => {
        const p = (probe.address() as net.AddressInfo).port;
        probe.close(() => resolve(p));
      });
    });

    const startInstance = () =>
      startElectricServer({
        port,
        hostname: "127.0.0.1",
        databaseUrl: pg.connectionUrl,
        pgStreamFactory: () => pg.connectInMemoryStream(),
        sqlitePath,
        slotName: "rolling_slot",
        livePollTimeoutMs: 5_000,
        sseTimeoutMs: 20_000,
        sseHeartbeatIntervalMs: 10_000,
      });

    let activeServer: RunningElectricServer | undefined = await startInstance();

    let resets = 0;
    const shapeUrl = `http://127.0.0.1:${port}/v1/shape`;

    const pollStream = new ShapeStream({
      url: shapeUrl,
      params: { table: "todos" },
    });
    pollStream.onReset(() => resets++);
    const pollShape = new Shape<{ id: number; title: string; done: boolean }>(
      pollStream
    );

    const sseStream = new ShapeStream({
      url: shapeUrl,
      params: { table: "todos" },
      liveSse: true,
    });
    sseStream.onReset(() => resets++);
    const sseShape = new Shape<{ id: number; title: string; done: boolean }>(
      sseStream
    );

    const doneOnlyStream = new ShapeStream({
      url: shapeUrl,
      params: { table: "todos", where: "done = true" },
      liveSse: true,
    });
    doneOnlyStream.onReset(() => resets++);
    const doneOnlyShape = new Shape<{ id: number; title: string; done: boolean }>(
      doneOnlyStream
    );

    try {
      await Promise.all([pollShape.rows, sseShape.rows, doneOnlyShape.rows]);
      const origPollHandle = pollStream.shapeHandle;
      const origSseHandle = sseStream.shapeHandle;
      const origDoneHandle = doneOnlyStream.shapeHandle;
      assert.ok(origPollHandle);
      assert.equal(origPollHandle, origSseHandle);
      assert.ok(origDoneHandle);

      const relFrame = {
        tag: "relation" as const,
        relationOid: todosRel.oid,
        namespace: "public",
        relationName: "todos",
        replicaIdentity: "d" as const,
        columns: [
          { flags: 1, name: "id", typeOid: 23, typeMod: -1 },
          { flags: 0, name: "title", typeOid: 25, typeMod: -1 },
          { flags: 0, name: "done", typeOid: 16, typeMod: -1 },
        ],
      };

      let nextLsn = 0x4100n;
      let nextXid = 500;
      let sentRelationOnCurrentConn = false;

      const emitInsert = (id: number, done: boolean) => {
        const idStr = String(id);
        const titleStr = `todo-${id}`;
        const doneStr = done ? "t" : "f";
        const row: RowData = {
          id: idStr,
          title: titleStr,
          done: doneStr,
        };
        tableState.push(row);
        pg.setTableRows("public", "todos", tableState);
        const msgs = sentRelationOnCurrentConn
          ? []
          : ((sentRelationOnCurrentConn = true), [relFrame]);
        nextLsn += 0x40n;
        pg.broadcastPgOutputTransaction(nextXid++, nextLsn, [
          ...msgs,
          {
            tag: "insert",
            relationOid: todosRel.oid,
            newTuple: [
              { kind: "text", value: idStr },
              { kind: "text", value: titleStr },
              { kind: "text", value: doneStr },
            ],
          },
        ]);
      };

      // Phase 1 (v1 live writes): rows 3..6
      for (let id = 3; id <= 6; id++) {
        emitInsert(id, id % 2 === 0);
      }
      await waitFor(
        "v1 live rows 1..6 synced across long-poll & SSE",
        () =>
          pollShape.currentRows.length === 6 &&
          sseShape.currentRows.length === 6 &&
          doneOnlyShape.currentRows.length === 3
      );

      // Rolling Deploy 1: v1 -> v2
      await activeServer.stop();
      assert.equal(pg.activeReplicationClientCount, 0, "v1 released slot via CopyDone");
      sentRelationOnCurrentConn = false;

      // Subset fetch right across the brief restart gap retries cleanly when v2 comes up!
      const bootV2 = (async () => {
        await sleep(60);
        activeServer = await startInstance();
      })();
      const subsetAcrossDeploy = await pollStream.fetchSnapshot({
        orderBy: "id ASC",
        limit: 10,
      });
      await bootV2;
      assert.equal(subsetAcrossDeploy.data.length, 6);

      // Phase 2 (v2 live writes): rows 7..12
      for (let id = 7; id <= 12; id++) {
        emitInsert(id, id % 2 === 0);
      }
      await waitFor(
        "v2 live rows 1..12 synced after first rolling deploy",
        () =>
          pollShape.currentRows.length === 12 &&
          sseShape.currentRows.length === 12 &&
          doneOnlyShape.currentRows.length === 6
      );

      // Rolling Deploy 2: v2 -> v3
      await activeServer!.stop();
      assert.equal(pg.activeReplicationClientCount, 0, "v2 released slot via CopyDone");
      sentRelationOnCurrentConn = false;
      await sleep(40);
      activeServer = await startInstance();

      // Phase 3 (v3 live writes): rows 13..18
      for (let id = 13; id <= 18; id++) {
        emitInsert(id, id % 2 === 0);
      }
      await waitFor(
        "v3 live rows 1..18 synced after second rolling deploy",
        () =>
          pollShape.currentRows.length === 18 &&
          sseShape.currentRows.length === 18 &&
          doneOnlyShape.currentRows.length === 9
      );

      assert.equal(resets, 0, "zero 409 must-refetch resets across v1 -> v2 -> v3 deploys");
      assert.equal(pollStream.shapeHandle, origPollHandle);
      assert.equal(sseStream.shapeHandle, origSseHandle);
      assert.equal(doneOnlyStream.shapeHandle, origDoneHandle);

      const pollIds = pollShape.currentRows.map((r) => r.id).sort((a, b) => a - b);
      const sseIds = sseShape.currentRows.map((r) => r.id).sort((a, b) => a - b);
      const doneIds = doneOnlyShape.currentRows.map((r) => r.id).sort((a, b) => a - b);
      assert.deepEqual(
        pollIds,
        Array.from({ length: 18 }, (_, i) => i + 1)
      );
      assert.deepEqual(sseIds, pollIds);
      assert.deepEqual(doneIds, [2, 4, 6, 8, 10, 12, 14, 16, 18]);
    } finally {
      pollShape.unsubscribe();
      sseShape.unsubscribe();
      doneOnlyShape.unsubscribe();
      pollStream.stop();
      sseStream.stop();
      doneOnlyStream.stop();
      await activeServer?.stop().catch(() => {});
      await pg.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("tight keep-alive loops never lose a request the server accepted across repeated graceful stop() cycles", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "ets-keepalive-drain-"));
    const sqlitePath = path.join(dir, "shapes.db");
    const pg = new MockPostgresTcpServer({
      authMode: "trust",
      initialLsn: 0x5000n,
      enforceSingleActiveSlot: true,
    });

    const rows: RowData[] = [{ id: "1", title: "init", done: "f" }];
    pg.registerTable(todosRel, rows);

    const port = await new Promise<number>((resolve, reject) => {
      const probe = net.createServer();
      probe.once("error", reject);
      probe.listen(0, "127.0.0.1", () => {
        const p = (probe.address() as net.AddressInfo).port;
        probe.close(() => resolve(p));
      });
    });

    const startInstance = () =>
      startElectricServer({
        port,
        hostname: "127.0.0.1",
        databaseUrl: pg.connectionUrl,
        pgStreamFactory: () => pg.connectInMemoryStream(),
        sqlitePath,
        slotName: "keepalive_slot",
        livePollTimeoutMs: 2_000,
      });

    let activeServer: RunningElectricServer | undefined = await startInstance();
    const base = `http://127.0.0.1:${port}/v1/shape?table=todos`;

    let writing = true;
    let following = true;
    let stopInProgress = false;
    const unexpectedErrors: string[] = [];
    let idleRaceRetries = 0;
    // `node:http` (not `fetch`) so each failure says whether it hit a reused pooled socket.
    const agent = new http.Agent({ keepAlive: true });

    try {
      // Prime initial snapshot
      const initRes = await fetch(`${base}&offset=-1`);
      assert.equal(initRes.status, 200);
      const initHandle = initRes.headers.get("electric-handle")!;
      const initOffset = initRes.headers.get("electric-offset")!;
      await initRes.arrayBuffer();

      const relFrame = {
        tag: "relation" as const,
        relationOid: todosRel.oid,
        namespace: "public",
        relationName: "todos",
        replicaIdentity: "d" as const,
        columns: [
          { flags: 1, name: "id", typeOid: 23, typeMod: -1 },
          { flags: 0, name: "title", typeOid: 25, typeMod: -1 },
          { flags: 0, name: "done", typeOid: 16, typeMod: -1 },
        ],
      };

      let nextId = 2;
      let nextLsn = 0x5000n;
      let nextXid = 900;
      let sentRel = false;

      // Continuous 2ms writer so keep-alive long-polls return 200 immediately and pipeline
      const writer = (async () => {
        while (writing) {
          if (pg.activeReplicationClientCount > 0) {
            const idStr = String(nextId++);
            const row: RowData = { id: idStr, title: "live", done: "f" };
            rows.push(row);
            pg.setTableRows("public", "todos", rows);
            const prefix = sentRel ? [] : ((sentRel = true), [relFrame]);
            nextLsn += 0x20n;
            pg.broadcastPgOutputTransaction(nextXid++, nextLsn, [
              ...prefix,
              {
                tag: "insert",
                relationOid: todosRel.oid,
                newTuple: [
                  { kind: "text", value: idStr },
                  { kind: "text", value: "live" },
                  { kind: "text", value: "f" },
                ],
              },
            ]);
          }
          await sleep(2);
        }
      })();

      // 4 concurrent tight keep-alive followers (zero sleep on 200 OK)
      const followers = Array.from({ length: 4 }, () =>
        (async () => {
          let handle = initHandle;
          let offset = initOffset;
          while (following) {
            const issuedDuringStop = stopInProgress;
            let res: KeepAliveResult;
            try {
              res = await keepAliveGet(
                agent,
                `${base}&live=true&handle=${handle}&offset=${offset}`
              );
            } catch (err) {
              const e = err as KeepAliveError;
              if (e.code === "ECONNREFUSED") {
                await sleep(25);
                continue;
              }
              // HTTP/1.1 lets a server close an idle keep-alive connection at any time, so a
              // client can send its next request on a pooled socket at the same moment the
              // draining server closes it. RFC 9112 section 9.3.1 has the client retry; Node
              // documents `reusedSocket` + ECONNRESET for exactly this. Only that case is
              // allowed: the request went out after stop() began (so it was never in flight
              // when draining started), on a reused socket, and no response byte came back.
              if (
                e.code === "ECONNRESET" &&
                e.reusedSocket &&
                !e.gotResponse &&
                issuedDuringStop
              ) {
                idleRaceRetries++;
                continue;
              }
              unexpectedErrors.push(
                `${e.code ?? e.message} reused=${e.reusedSocket} gotResponse=${e.gotResponse} duringStop=${issuedDuringStop}`
              );
              await sleep(25);
              continue;
            }
            if (res.status === 200) {
              handle = res.headers["electric-handle"] ?? handle;
              offset = res.headers["electric-offset"] ?? offset;
            } else {
              const retryHeader = Number(res.headers["retry-after"] ?? "0");
              // Honor the server's Retry-After signal (capped for fast test runtime)
              await sleep(retryHeader > 0 ? 220 : 25);
            }
          }
        })()
      );

      for (let cycle = 0; cycle < 6; cycle++) {
        await sleep(35);
        stopInProgress = true;
        await activeServer!.stop();
        stopInProgress = false;
        activeServer = undefined;
        sentRel = false;
        await sleep(15);
        activeServer = await startInstance();
      }

      await sleep(40);
      writing = false;
      following = false;
      await writer;
      await activeServer.stop();
      activeServer = undefined;
      await Promise.all(followers);

      assert.deepEqual(
        unexpectedErrors,
        [],
        "graceful stop() must answer or cleanly refuse every request; only the idle keep-alive close race may reset one"
      );
      if (idleRaceRetries > 0) {
        console.log(`keep-alive idle-close races retried: ${idleRaceRetries}`);
      }
    } finally {
      writing = false;
      following = false;
      agent.destroy();
      await activeServer?.stop().catch(() => {});
      await pg.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("answers a request already sent on an idle keep-alive socket with 503 instead of resetting it during stop()", async () => {
    const pg = new MockPostgresTcpServer({ authMode: "trust", initialLsn: 0x5000n });
    const dir = mkdtempSync(path.join(tmpdir(), "ets-unread-idle-"));
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: pg.connectionUrl,
      pgStreamFactory: () => pg.connectInMemoryStream(),
      sqlitePath: path.join(dir, "shapes.db"),
      slotName: "unread_idle_slot",
      // No drain grace: stop() goes straight to closing idle sockets.
      drainTimeoutMs: 0,
    });
    const sock = net.connect(server.port, "127.0.0.1");
    try {
      await new Promise<void>((r) => sock.once("connect", () => r()));
      sock.write(RAW_HEALTH_REQUEST);
      assert.match(await readRawResponse(sock), /keep-alive/i);

      // The socket is now an idle pooled keep-alive connection. From the check phase (so the
      // next phase is timers, not poll), send the next request and start stop(), then block
      // the loop: the request sits unread in the kernel when stop() closes idle sockets.
      const second = readRawResponse(sock);
      const stopping = await new Promise<Promise<void>>((resolve) => {
        setImmediate(() => {
          sock.write(RAW_HEALTH_REQUEST);
          const p = server.stop();
          let chain: Promise<unknown> = Promise.resolve();
          for (let i = 0; i < 30; i++) chain = chain.then(() => {});
          void chain.then(() => busyWait(5));
          resolve(p);
        });
      });
      const response = await second;
      await stopping;
      assert.match(response, /^HTTP\/1\.1 503 /);
      assert.match(response, /connection: close/i);
    } finally {
      sock.destroy();
      await server.stop().catch(() => {});
      await pg.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("answers a connection still in the accept queue when stop() closes the listener with 503 instead of resetting it", async () => {
    const pg = new MockPostgresTcpServer({ authMode: "trust", initialLsn: 0x5000n });
    const dir = mkdtempSync(path.join(tmpdir(), "ets-accept-queue-"));
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: pg.connectionUrl,
      pgStreamFactory: () => pg.connectInMemoryStream(),
      sqlitePath: path.join(dir, "shapes.db"),
      slotName: "accept_queue_slot",
    });
    let sock: net.Socket | undefined;
    try {
      // Serve one request so stop() takes its 200 ms keep-alive grace before closing the listener.
      const warm = await fetch(`http://127.0.0.1:${server.port}/v1/health`);
      await warm.arrayBuffer();

      // This timer is due at the same time as stop()'s 200 ms grace timer and was scheduled
      // first, so it runs just before stop() closes the listener, in the same timers phase.
      // The kernel completes the handshake, but nothing accepts the connection before the close.
      let response!: Promise<string>;
      setTimeout(() => {
        sock = net.connect(server.port, "127.0.0.1", () => sock!.write(RAW_HEALTH_REQUEST));
        response = readRawResponse(sock);
        busyWait(5);
      }, 200);
      await server.stop();
      const text = await response;
      assert.match(text, /^HTTP\/1\.1 503 /);
      assert.match(text, /connection: close/i);
    } finally {
      sock?.destroy();
      await server.stop().catch(() => {});
      await pg.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

const pgAvailable = await probeLivePostgres();
const CLI_PATH = path.join(
  path.dirname(fileURLToPath(import.meta.url)),
  "../src/cli.ts"
);

describe(
  "Overlapping CLI rolling deploy with live Postgres 17 (SSE + long-poll + subquery)",
  { skip: !pgAvailable },
  () => {
    const tag = `${Date.now().toString(36)}${process.pid}`;
    const schema = `ets_rolldeploy_${tag}`;
    const slot = `ets_rollslot_${tag}`;
    const pub = `ets_rollpub_${tag}`;
    let admin: PostgresWireClient;
    let dir: string;
    let port1: number;
    let port2: number;
    const procs = new Set<ChildProcess>();

    async function reservePort(): Promise<number> {
      return new Promise((resolve, reject) => {
        const srv = net.createServer();
        srv.once("error", reject);
        srv.listen(0, "127.0.0.1", () => {
          const p = (srv.address() as net.AddressInfo).port;
          srv.close(() => resolve(p));
        });
      });
    }

    function spawnCli(port: number): {
      proc: ChildProcess;
      exited: Promise<number | null>;
      logs: string[];
    } {
      const logs: string[] = [];
      const proc = spawn(process.execPath, [CLI_PATH], {
        env: {
          ...process.env,
          DATABASE_URL: LIVE_PG_URL,
          ELECTRIC_INSECURE: "true",
          HOST: "127.0.0.1",
          PORT: String(port),
          SQLITE_PATH: path.join(dir, "shapes.sqlite"),
          ELECTRIC_REPLICATION_SLOT: slot,
          ELECTRIC_PUBLICATION_NAME: pub,
          ELECTRIC_SQLITE_LOCK_TIMEOUT_MS: "30000",
        },
        stdio: ["ignore", "pipe", "pipe"],
      });
      proc.stdout!.on("data", (d) => logs.push(String(d)));
      proc.stderr!.on("data", (d) => logs.push(String(d)));
      procs.add(proc);
      const exited = new Promise<number | null>((resolve) =>
        proc.once("exit", (code) => {
          procs.delete(proc);
          resolve(code);
        })
      );
      return { proc, exited, logs };
    }

    async function waitHealthyPort(p: number, timeoutMs = 20_000): Promise<void> {
      const deadline = Date.now() + timeoutMs;
      while (Date.now() < deadline) {
        try {
          const res = await fetch(`http://127.0.0.1:${p}/v1/health`);
          await res.arrayBuffer();
          if (res.status === 200) return;
        } catch {
          // starting
        }
        await sleep(40);
      }
      throw new Error(`CLI on port ${p} did not become healthy`);
    }

    before(async () => {
      admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
      await admin.connect();
      await admin.query(`CREATE SCHEMA "${schema}"`);
      await admin.query(
        `CREATE TABLE "${schema}"."orgs" (id int PRIMARY KEY, active boolean NOT NULL)`
      );
      await admin.query(
        `CREATE TABLE "${schema}"."projects" (id int PRIMARY KEY, org_id int NOT NULL, name text NOT NULL)`
      );
      await admin.query(
        `INSERT INTO "${schema}"."orgs" VALUES (1, true), (2, false), (3, true)`
      );
      await admin.query(
        `INSERT INTO "${schema}"."projects" VALUES (1, 1, 'p1'), (2, 2, 'p2'), (3, 3, 'p3')`
      );
      dir = mkdtempSync(path.join(tmpdir(), "ets-live-rolldeploy-"));
      port1 = await reservePort();
      port2 = await reservePort();
    });

    after(async () => {
      for (const p of procs) p.kill("SIGKILL");
      await sleep(300);
      await admin
        .query(
          `SELECT pg_drop_replication_slot('${slot}') FROM pg_replication_slots WHERE slot_name = '${slot}'`
        )
        .catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${pub}"`).catch(() => {});
      await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
      await admin.close();
      rmSync(dir, { recursive: true, force: true });
    });

    it("hands over SQLite EXCLUSIVE lock and replication slot across overlapping v1 (SIGTERM) -> v2 startup while proxy switches ports with zero 409s", async () => {
      // Tiny in-process reverse proxy simulating Fly / Railway / Nginx load-balancer cutover from port1 -> port2.
      let backendPort = port1;
      const proxySockets = new Set<net.Socket>();
      const proxyServer = net.createServer((clientSock) => {
        const upstream = net.connect(backendPort, "127.0.0.1");
        proxySockets.add(clientSock);
        proxySockets.add(upstream);
        clientSock.on("close", () => proxySockets.delete(clientSock));
        upstream.on("close", () => proxySockets.delete(upstream));
        clientSock.pipe(upstream);
        upstream.pipe(clientSock);
        clientSock.on("error", () => upstream.destroy());
        upstream.on("error", () => clientSock.destroy());
      });
      await new Promise<void>((resolve) =>
        proxyServer.listen(0, "127.0.0.1", () => resolve())
      );
      const proxyPort = (proxyServer.address() as net.AddressInfo).port;
      const proxyUrl = `http://127.0.0.1:${proxyPort}`;

      const v1 = spawnCli(port1);
      try {
        await waitHealthyPort(port1);

        const pollFollower = new ShapeFollower(
          proxyUrl,
          `"${schema}"."projects"`
        ).start();
        const subqFollower = new ShapeFollower(
          proxyUrl,
          `"${schema}"."projects"`,
          {
            where: `org_id IN (SELECT id FROM "${schema}"."orgs" WHERE active = true)`,
          }
        ).start();
        let sseResets = 0;
        const sseStream = new ShapeStream({
          url: `${proxyUrl}/v1/shape`,
          params: { schema, table: "projects" },
          liveSse: true,
        });
        sseStream.onReset(() => sseResets++);
        const sseShape = new Shape<{ id: number; org_id: number; name: string }>(
          sseStream
        );

        try {
          await sseShape.rows;
          await waitFor(
            "initial sync on v1",
            () =>
              pollFollower.lastUpToDateAt > 0 && subqFollower.lastUpToDateAt > 0
          );
          const origSseHandle = sseStream.shapeHandle;

          // Continuous background writes across the overlapping v1 -> v2 handover!
          let nextProjId = 4;
          const TOTAL_PROJS = 60;
          const writer = (async () => {
            while (nextProjId <= TOTAL_PROJS) {
              const orgId = (nextProjId % 3) + 1;
              await admin.query(
                `INSERT INTO "${schema}"."projects" VALUES (${nextProjId}, ${orgId}, 'p${nextProjId}')`
              );
              if (nextProjId === 25) {
                // Flip org 2 active mid-deploy so subquery move-in is also exercised!
                await admin.query(
                  `UPDATE "${schema}"."orgs" SET active = true WHERE id = 2`
                );
              }
              nextProjId++;
              await sleep(10);
            }
          })();

          await sleep(150);

          // Spawn v2 IMMEDIATELY while sending SIGTERM to v1: v2 blocks on SQLite EXCLUSIVE lock
          // until v1 drains clients, sends CopyDone, checkpoints WAL, and closes SQLite!
          const v2 = spawnCli(port2);
          v1.proc.kill("SIGTERM");
          const v1Exit = await v1.exited;
          assert.equal(v1Exit, 0, v1.logs.join(""));

          await waitHealthyPort(port2);
          backendPort = port2;

          await writer;

          await waitFor(
            "all 3 followers converge on v2",
            () =>
              pollFollower.rows.size === TOTAL_PROJS &&
              sseShape.currentRows.length === TOTAL_PROJS &&
              subqFollower.rows.size === TOTAL_PROJS,
            20_000
          );

          assert.equal(pollFollower.stats.mustRefetch, 0, "zero 409s on long-poll follower");
          assert.equal(pollFollower.stats.duplicateInserts, 0);
          assert.equal(pollFollower.stats.silentHandleChanges, 0);
          assert.equal(subqFollower.stats.mustRefetch, 0, "zero 409s on subquery follower");
          assert.equal(subqFollower.stats.duplicateInserts, 0);
          assert.equal(subqFollower.stats.silentHandleChanges, 0);
          assert.equal(sseResets, 0, "zero 409s on SSE ShapeStream client");
          assert.equal(sseStream.shapeHandle, origSseHandle);

          v2.proc.kill("SIGTERM");
          assert.equal(await v2.exited, 0, v2.logs.join(""));
        } finally {
          sseShape.unsubscribe();
          sseStream.stop();
          await Promise.all([pollFollower.stop(), subqFollower.stop()]);
        }
      } finally {
        for (const s of proxySockets) s.destroy();
        proxySockets.clear();
        await new Promise<void>((resolve) => proxyServer.close(() => resolve()));
      }
    });
  }
);
