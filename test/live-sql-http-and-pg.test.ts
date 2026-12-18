/**
 * HTTP / Long-Poll / SSE Protocol, Built-In `authorizeQuery` Auth Architecture,
 * Disk SQLite Zero-Downtime Restart Rehydration, and Live PostgreSQL 17 Logical
 * Replication E2E Tests for Arbitrary Live SQL (`/v1/query`).
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import {
  CHUNK_LAST_OFFSET_HEADER,
  CHUNK_UP_TO_DATE_HEADER,
  defineAuth,
  LiveQueryStream,
  PostgresWireClient,
  SHAPE_HANDLE_HEADER,
  SqliteShapeLogStore,
  startElectricServer,
  type CommittedTransaction,
  type RelationInfo,
  type RowData,
  type RunningElectricServer,
  type SnapshotProvider,
} from "../src/index.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

async function waitFor(fn: () => boolean, timeoutMs = 4000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (fn()) return;
    await new Promise((r) => setTimeout(r, 20));
  }
  throw new Error("Timed out waiting for live query condition");
}

function createInMemoryTables() {
  const usersRel: RelationInfo = {
    oid: 5001,
    schema: "public",
    table: "users",
    replicaIdentity: "f",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
      { name: "org_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
      { name: "name", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    ],
  };

  const tasksRel: RelationInfo = {
    oid: 5002,
    schema: "public",
    table: "tasks",
    replicaIdentity: "f",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
      { name: "user_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
      { name: "points", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
      { name: "done", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
    ],
  };

  const state = {
    lsn: 50n,
    users: [
      { id: 1, org_id: 100, name: "Alice" },
      { id: 2, org_id: 100, name: "Bob" },
      { id: 3, org_id: 200, name: "Cara" },
    ] as RowData[],
    tasks: [
      { id: 10, user_id: 1, points: 5, done: true },
      { id: 11, user_id: 1, points: 8, done: false },
      { id: 12, user_id: 3, points: 13, done: true },
    ] as RowData[],
  };

  const snapshotProvider: SnapshotProvider = {
    getRelationInfo: async (_schema, table) =>
      table === "users" ? usersRel : table === "tasks" ? tasksRel : null,
    queryTableSnapshot: async (def) => {
      if (def.table === "users") {
        return { relation: usersRel, lsn: state.lsn, rows: [...state.users] };
      }
      if (def.table === "tasks") {
        return { relation: tasksRel, lsn: state.lsn, rows: [...state.tasks] };
      }
      throw new Error(`Relation "${def.schema}.${def.table}" does not exist`);
    },
  };

  return { usersRel, tasksRel, state, snapshotProvider };
}

describe("Live SQL HTTP Protocol, Built-In Auth, SSE, & SQLite Persistence", () => {
  it("includes transaction visibility on a cold full SQL read", async () => {
    const { snapshotProvider } = createInMemoryTables();
    const query = snapshotProvider.queryTableSnapshot;
    const server = await startElectricServer({ port: 0, snapshotProvider: {
      ...snapshotProvider,
      queryTableSnapshot: async def => ({
        ...await query(def), pgSnapshot: { xmin: 17n, xmax: 23n, xipList: [17n, 21n] },
      }),
    } });
    try {
      const url = new URL("/v1/query", server.url);
      url.search = new URLSearchParams({ sql: "SELECT id, name FROM users", offset: "-1" }).toString();
      const messages = await (await fetch(url)).json();
      assert.equal(messages.filter((m: { value?: unknown }) => m.value).length, 3);
      assert.deepEqual(messages.at(-1).headers, {
        control: "snapshot-end", xmin: "17", xmax: "23", xip_list: ["17", "21"], database_lsn: "50",
      });
    } finally {
      await server.stop();
    }
  });

  it("resumes SQL SSE after all rows of a transaction when the client uses LSN_0", async () => {
    const { usersRel, snapshotProvider } = createInMemoryTables();
    const server = await startElectricServer({ port: 0, snapshotProvider });
    const abort = new AbortController();
    try {
      const url = new URL("/v1/query", server.url);
      url.search = new URLSearchParams({ sql: "SELECT id, name FROM users", offset: "-1" }).toString();
      const initial = await fetch(url);
      await initial.text();
      url.searchParams.set("handle", initial.headers.get(SHAPE_HANDLE_HEADER)!);
      url.searchParams.set("offset", initial.headers.get(CHUNK_LAST_OFFSET_HEADER)!);
      const insert = (lsn: bigint, ...ids: number[]) => server.liveQueryManager.applyTransaction({
        xid: Number(lsn), lsn, commitTimestampUs: 3000n,
        changes: ids.map(id => ({ kind: "insert", relation: usersRel, newRow: { id, org_id: 100, name: "user" + id } })),
      });
      insert(75n, 4, 5, 6);
      const stream = await fetch(url + "&live=true&live_sse=true", {
        signal: AbortSignal.any([abort.signal, AbortSignal.timeout(5000)]),
      });
      assert.equal(stream.status, 200);
      const reader = stream.body!.pipeThrough(new TextDecoderStream()).getReader();
      let frame = "";
      while (!frame.includes('"up-to-date"') || !frame.endsWith("\n\n")) {
        const part = await reader.read();
        assert.ok(!part.done);
        frame += part.value;
      }
      abort.abort();
      const events = frame.trim().split("\n\n").map(line => JSON.parse(line.slice(6)));
      assert.equal(events.length, 4);
      url.searchParams.set("offset", events.at(-1).headers.global_last_seen_lsn + "_0");
      insert(90n, 7);
      const next = await (await fetch(url)).json();
      assert.deepEqual(next.flatMap((m: { value?: { name: string } }) =>
        m.value ? [m.value.name] : []
      ), ["user7"]);
    } finally {
      abort.abort();
      await server.stop();
    }
  });

  it("reads pre-upgrade SQL snapshots without inventing transaction visibility", async () => {
    const { snapshotProvider } = createInMemoryTables();
    const store = new SqliteShapeLogStore(":memory:");
    const server = await startElectricServer({ port: 0, store, snapshotProvider });
    try {
      const sql = "SELECT id FROM users";
      const { instance } = await server.liveQueryManager.getOrCreateQuery({ sql, params: [] });
      const { db } = store.getSharedSqliteHandle();
      const legacy = JSON.stringify({
        headers: { control: "snapshot-end", database_lsn: "50" }, offset: "0_2",
      });
      db.prepare("UPDATE shape_log SET message_json = ? WHERE handle = ? AND operation = 'control'")
        .run(legacy, instance.handle);
      const url = new URL("/v1/query", server.url);
      url.search = new URLSearchParams({ sql, handle: instance.handle, offset: "0_1" }).toString();
      const response = await fetch(url);
      assert.equal(response.headers.get(SHAPE_HANDLE_HEADER), instance.handle);
      assert.equal(response.headers.get(CHUNK_LAST_OFFSET_HEADER), "0_inf");
      const messages = await response.json();
      assert.deepEqual(messages.find((m: { headers: { control?: string } }) =>
        m.headers.control === "snapshot-end").headers, {
        control: "snapshot-end", database_lsn: "50", xmin: "0", xmax: "0", xip_list: [],
      });
      assert.equal(store.readChunkRaw(instance.handle, "0_1", 10)?.rawJsonItems.at(-1), legacy);
    } finally {
      await server.stop();
    }
  });

  it("rejects unsupported SQL subsets instead of returning unrelated rows", async () => {
    const { snapshotProvider } = createInMemoryTables();
    const server = await startElectricServer({ port: 0, snapshotProvider });
    try {
      const url = new URL("/v1/query", server.url);
      url.search = new URLSearchParams({ sql: "SELECT id FROM users", offset: "-1" }).toString();
      const get = await fetch(url + "&subset__where=id%3D1");
      const post = await fetch(url, { method: "POST", body: JSON.stringify({ where: "id=1" }) });
      for (const response of [get, post]) {
        assert.equal(response.status, 400);
        assert.match((await response.json()).message, /subset/i);
      }
      assert.equal(server.store.listHandles().length, 0);
    } finally {
      await server.stop();
    }
  });

  it("changes_only skips the SQL snapshot without skipping later commits", async () => {
    const { usersRel, snapshotProvider } = createInMemoryTables();
    const server = await startElectricServer({ port: 0, snapshotProvider });
    try {
      const sql = "SELECT id, name FROM users";
      const url = new URL(server.url + "/v1/query");
      url.search = new URLSearchParams({ sql, offset: "-1", log: "changes_only" }).toString();
      const initial = await fetch(url);
      const messages = await initial.json();
      assert.equal(messages.length, 1);
      assert.equal(messages[0].headers.control, "snapshot-end");
      assert.ok(Array.isArray(messages[0].headers.xip_list));
      assert.equal(initial.headers.has(CHUNK_UP_TO_DATE_HEADER), false);
      const offset = initial.headers.get(CHUNK_LAST_OFFSET_HEADER)!;
      const handle = initial.headers.get(SHAPE_HANDLE_HEADER)!;
      const etag = initial.headers.get("etag")!;
      assert.equal(offset, "0_inf");
      assert.equal((await fetch(url, { headers: { "If-None-Match": etag } })).status, 304);
      server.liveQueryManager.applyTransaction({
        xid: 30, lsn: 75n, commitTimestampUs: 3000n,
        changes: [{ kind: "insert", relation: usersRel, newRow: { id: 4, org_id: 100, name: "Dan" } }],
      });
      const post = await fetch(server.url + "/v1/query", {
        method: "POST", body: JSON.stringify({ sql, offset: "-1", log: "changes_only" }),
      });
      assert.equal(post.headers.get(CHUNK_LAST_OFFSET_HEADER), offset);
      assert.deepEqual(await post.json(), messages);
      url.searchParams.set("log", "full");
      const full = await fetch(url, { headers: { "If-None-Match": etag } });
      assert.equal(full.status, 200);
      assert.equal((await full.json()).filter((m: { value?: unknown }) => m.value).length, 3);
      url.searchParams.set("log", "invalid");
      assert.equal((await fetch(url)).status, 400);
      url.searchParams.set("log", "changes_only");
      url.searchParams.set("handle", handle);
      url.searchParams.set("offset", offset);
      const next = await (await fetch(url)).json();
      assert.equal(next[0].value.name, "Dan");
      assert.equal(next.at(-1).headers.control, "up-to-date");
    } finally {
      await server.stop();
    }
  });

  it("preserves POST bodies for both auth hooks and response headers on native and Web requests", async () => {
    const { snapshotProvider } = createInMemoryTables();
    const bodies: string[] = [];
    const sql = "SELECT id, name FROM users ORDER BY id ASC";
    const origin = "https://example.test";
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      corsOrigin: origin,
      auth: {
        onRequest: async (request) => {
          bodies.push(await request.text());
        },
      },
      authorizeQuery: async ({ request }) => {
        bodies.push(await request.text());
        return { sql, headers: { "X-Query": "users", Vary: "Origin" } };
      },
    });
    try {
      const url = server.url + "/v1/query?offset=-1";
      const body = JSON.stringify({ sql });
      const init = { method: "POST", headers: { origin, "content-type": "application/json" }, body };
      const native = await fetch(url, init);
      const web = await server.handler(new Request(url, init));
      for (const response of [native, web]) {
        assert.equal(response.status, 200);
        assert.equal(response.headers.get("x-query"), "users");
        assert.equal(response.headers.get("access-control-allow-origin"), origin);
        assert.match(response.headers.get("vary") ?? "", /Origin/i);
        assert.match(response.headers.get("vary") ?? "", /Authorization/i);
      }
      assert.deepEqual(await native.json(), await web.json());
      assert.deepEqual(bodies, [body, body, body, body]);
    } finally {
      await server.stop();
    }
  });

  it("enforces Electric HTTP offset=-1 / up-to-date invariants, rejects volatile/DDL SQL, and streams live long-poll & SSE updates", async () => {
    const { tasksRel, state, snapshotProvider } = createInMemoryTables();
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      livePollTimeoutMs: 400,
      sseHeartbeatIntervalMs: 250,
    });

    try {
      const baseUrl = `${server.url}/v1/query`;

      // 1. Reject non-SELECT and volatile SQL with 400
      for (const badSql of [
        "DELETE FROM users",
        "SELECT * FROM users FOR UPDATE",
        "SELECT id, random() FROM users",
        "SELECT id FROM users WHERE xmin = '1'",
      ]) {
        const badRes = await fetch(
          `${baseUrl}?sql=${encodeURIComponent(badSql)}&offset=-1`
        );
        assert.equal(badRes.status, 400);
      }

      // 2. Verify `offset=-1` NEVER includes `electric-up-to-date` header (AGENTS.md invariant!)
      const sql = `
        SELECT u.id, u.name, COALESCE(SUM(t.points), 0) AS done_points
        FROM users u
        LEFT JOIN tasks t ON t.user_id = u.id AND t.done = true
        GROUP BY u.id, u.name
        ORDER BY done_points DESC, u.id ASC
      `;
      const initRes = await fetch(
        `${baseUrl}?sql=${encodeURIComponent(sql)}&offset=-1`
      );
      assert.equal(initRes.status, 200);
      assert.equal(
        initRes.headers.has(CHUNK_UP_TO_DATE_HEADER),
        false,
        "offset=-1 must never emit electric-up-to-date header"
      );
      const handle = initRes.headers.get(SHAPE_HANDLE_HEADER);
      const nextOffset = initRes.headers.get(CHUNK_LAST_OFFSET_HEADER);
      assert.ok(handle?.startsWith("lq-"));
      assert.equal(nextOffset, "0_inf");
      // A join has no single snapshot that could confirm an earlier write.
      const { xmin, xmax, xip_list } = (await initRes.json()).at(-1).headers;
      assert.deepEqual([xmin, xmax, xip_list], ["0", "0", []]);

      // Second non-live catch-up request MUST emit `electric-up-to-date`
      const catchupRes = await fetch(
        `${baseUrl}?sql=${encodeURIComponent(sql)}&offset=${nextOffset}&handle=${handle}`
      );
      assert.equal(catchupRes.status, 200);
      assert.equal(catchupRes.headers.has(CHUNK_UP_TO_DATE_HEADER), true);

      // 3. Subscribe two concurrent `LiveQueryStream` clients (one long-poll, one `liveSse: true` SSE!)
      const pollStream = new LiveQueryStream<{
        id: number;
        name: string;
        done_points: number;
      }>({
        url: baseUrl,
        sql,
        liveSse: false,
      });

      const sseStream = new LiveQueryStream<{
        id: number;
        name: string;
        done_points: number;
      }>({
        url: baseUrl,
        sql,
        liveSse: true,
      });

      try {
        await pollStream.waitForUpToDate();
        await sseStream.waitForUpToDate();

        const expectedInitial = [
          { id: 3, name: "Cara", done_points: 13 },
          { id: 1, name: "Alice", done_points: 5 },
          { id: 2, name: "Bob", done_points: 0 },
        ];
        assert.deepEqual(pollStream.rows, expectedInitial);
        assert.deepEqual(sseStream.rows, expectedInitial);
        // Both clients share the exact same deduplicated IVM circuit handle!
        assert.equal(pollStream.handle, sseStream.handle);

        // Push a WAL transaction marking task 11 (`points=8` for Alice) done + inserting task 13 (`points=20` for Bob)!
        state.lsn = 60n;
        const tx: CommittedTransaction = {
          xid: 20,
          lsn: 60n,
          commitTimestampUs: BigInt(Date.now()) * 1000n,
          changes: [
            {
              kind: "update",
              relation: tasksRel,
              oldRow: { id: 11, user_id: 1, points: 8, done: false },
              keyRow: { id: 11, user_id: 1, points: 8, done: false },
              newRow: { id: 11, user_id: 1, points: 8, done: true },
              unchangedToastColumns: new Set(),
            },
            {
              kind: "insert",
              relation: tasksRel,
              newRow: { id: 13, user_id: 2, points: 20, done: true },
            },
          ],
        };
        await server.liveQueryManager.applyTransaction(tx);

        const expectedUpdated = [
          { id: 2, name: "Bob", done_points: 20 },
          { id: 1, name: "Alice", done_points: 13 },
          { id: 3, name: "Cara", done_points: 13 },
        ];

        await waitFor(
          () =>
            JSON.stringify(pollStream.rows) === JSON.stringify(expectedUpdated) &&
            JSON.stringify(sseStream.rows) === JSON.stringify(expectedUpdated)
        );
        assert.deepEqual(pollStream.rows, expectedUpdated);
        assert.deepEqual(sseStream.rows, expectedUpdated);
      } finally {
        pollStream.close();
        sseStream.close();
      }
    } finally {
      await server.stop();
    }
  });

  it("integrates directly with built-in authorizeQuery auth (Bearer tokens, named queries, andWhere tenant scoping, and injection breakout resistance)", async () => {
    const { snapshotProvider } = createInMemoryTables();
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      secret: "admin-secret",
      authorizeQuery: async ({ request, queryName, sql, hasValidSecret }) => {
        if (hasValidSecret) return true;

        const token = request.headers
          .get("authorization")
          ?.replace(/^Bearer\s+/i, "");
        if (!token) {
          return Response.json({ error: "Missing bearer token" }, { status: 401 });
        }
        const orgId = token === "tok-org-100" ? 100 : token === "tok-org-200" ? 200 : null;
        if (!orgId) {
          return false; // 403 Forbidden
        }

        // Named query mode: client doesn't send raw SQL at all!
        if (queryName === "orgSummary") {
          return {
            sql: `
              SELECT u.id, u.name, (SELECT COUNT(*) FROM tasks t WHERE t.user_id = u.id) AS task_count
              FROM users u
              WHERE u.org_id = $1
              ORDER BY u.id ASC
            `,
            params: [orgId],
            headers: { "x-tenant-org": String(orgId) },
          };
        }

        // Arbitrary client SQL mode with mandatory `andWhere` tenant isolation!
        if (sql) {
          return {
            andWhere: {
              sql: "org_id = $1",
              params: [orgId],
            },
          };
        }

        return false;
      },
    });

    try {
      const baseUrl = `${server.url}/v1/query`;

      // 1. Missing token -> 401 with CORS headers intact!
      const unauthRes = await fetch(`${baseUrl}?name=orgSummary&format=rows`);
      assert.equal(unauthRes.status, 401);
      assert.equal(unauthRes.headers.get("access-control-allow-origin"), "*");

      // 2. Bad token -> 403
      const forbiddenRes = await fetch(`${baseUrl}?name=orgSummary&format=rows`, {
        headers: { Authorization: "Bearer bad-token" },
      });
      assert.equal(forbiddenRes.status, 403);

      // 3. Named query (`?name=orgSummary`) scoped to org 100 vs org 200
      const org100Stream = new LiveQueryStream({
        url: baseUrl,
        name: "orgSummary",
        subscribe: false,
        headers: { Authorization: async () => "Bearer tok-org-100" },
      });
      const rows100 = await org100Stream.waitForUpToDate();
      org100Stream.close();
      assert.deepEqual(rows100, [
        { id: 1, name: "Alice", task_count: 2 },
        { id: 2, name: "Bob", task_count: 0 },
      ]);

      // 4. Client SQL with `$1` param + `andWhere` tenant injection (`$1` shifts automatically to `$2`!)
      const clientSql = `
        SELECT u.id, u.org_id, u.name
        FROM users u
        WHERE u.id >= $1 -- trailing SQL comment trying to swallow andWhere!
      `;
      const scopedRes = await fetch(
        `${baseUrl}?sql=${encodeURIComponent(clientSql)}&params=${encodeURIComponent("[1]")}&offset=-1`,
        { headers: { Authorization: "Bearer tok-org-200" } }
      );
      assert.equal(scopedRes.status, 200);
      assert.match(scopedRes.headers.get("cache-control") ?? "", /private/);
      const scopedMsgs = (await scopedRes.json()) as Array<{
        value?: RowData;
        headers: { operation?: string };
      }>;
      const insertedRows = scopedMsgs
        .filter((m) => m.headers.operation === "insert")
        .map((m) => m.value);
      // Only Cara (org_id = 200) is visible — comment breakout did NOT bypass `org_id = $2`!
      assert.deepEqual(insertedRows, [{ id: 3, org_id: 200, name: "Cara" }]);

      // 5. Client DELETE without secret or `authorizeDeleteQuery` is blocked (403)
      const delBlocked = await fetch(
        `${baseUrl}?handle=${org100Stream.handle}`,
        {
          method: "DELETE",
          headers: { Authorization: "Bearer tok-org-100" },
        }
      );
      assert.equal(delBlocked.status, 403);
    } finally {
      await server.stop();
    }
  });

  it("persists live SQL queries in disk SQLite (`SqliteShapeLogStore`) and rehydrates cleanly across restarts without 409 storms", async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "ets-live-sql-"));
    const sqlitePath = path.join(tmpDir, "shapes.sqlite");
    const { state, snapshotProvider } = createInMemoryTables();

    const sql = `
      SELECT u.org_id, COUNT(t.id) AS task_cnt, COALESCE(SUM(t.points), 0) AS total_pts
      FROM users u
      LEFT JOIN tasks t ON t.user_id = u.id
      GROUP BY u.org_id
      ORDER BY u.org_id ASC
    `;

    let savedHandle = "";
    let savedOffset = "";

    // Boot #1: create subscription and persist initial state to disk SQLite
    const server1 = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      sqlitePath,
      snapshotProvider,
    });
    try {
      const res1 = await fetch(
        `${server1.url}/v1/query?sql=${encodeURIComponent(sql)}&offset=-1`
      );
      assert.equal(res1.status, 200);
      savedHandle = res1.headers.get(SHAPE_HANDLE_HEADER)!;
      savedOffset = res1.headers.get(CHUNK_LAST_OFFSET_HEADER)!;
      assert.ok(savedHandle.startsWith("lq-"));
    } finally {
      await server1.stop();
    }

    // Mutate underlying DB state while server is down (simulate deploy window)
    state.lsn = 90n;
    state.tasks.push({ id: 99, user_id: 2, points: 50, done: true });

    // Boot #2: restart on the SAME `sqlitePath` and resume client from `(savedHandle, savedOffset)`!
    const store2 = new SqliteShapeLogStore(sqlitePath);
    const server2 = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      store: store2,
      snapshotProvider,
    });
    try {
      const resumeRes = await fetch(
        `${server2.url}/v1/query?sql=${encodeURIComponent(sql)}&handle=${savedHandle}&offset=${savedOffset}`
      );
      // Zero 409 storm — client resumes cleanly on the exact same handle and receives the catch-up update!
      assert.equal(resumeRes.status, 200);
      assert.equal(resumeRes.headers.get(SHAPE_HANDLE_HEADER), savedHandle);

      const fullStream = new LiveQueryStream({
        url: `${server2.url}/v1/query`,
        sql,
        subscribe: false,
      });
      const converged = await fullStream.waitForUpToDate();
      fullStream.close();
      assert.deepEqual(converged, [
        { org_id: 100, task_cnt: 3, total_pts: 63 },
        { org_id: 200, task_cnt: 1, total_pts: 13 },
      ]);
    } finally {
      await server2.stop();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("supports public & tenant-scoped ETag / If-None-Match 304 Not Modified revalidation and Vary: Authorization isolation", async () => {
    const { usersRel, state, snapshotProvider } = createInMemoryTables();

    // 1. Public server (no `authorizeQuery` or `secret`): long-lived public `Cache-Control` + `ETag` + `304 Not Modified`
    const publicServer = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
    });
    try {
      const pubUrl = `${publicServer.url}/v1/query`;
      const sql = "SELECT id, name FROM users ORDER BY id ASC";

      const res1 = await fetch(
        `${pubUrl}?sql=${encodeURIComponent(sql)}&offset=-1`
      );
      assert.equal(res1.status, 200);
      assert.match(
        res1.headers.get("cache-control") ?? "",
        /public,\s*max-age=604800/
      );
      const pubHandle = res1.headers.get(SHAPE_HANDLE_HEADER)!;
      const pubOffset = res1.headers.get(CHUNK_LAST_OFFSET_HEADER)!;
      const pubEtag = res1.headers.get("etag")!;
      assert.equal(pubEtag, `"${pubHandle}:-1:${pubOffset}"`);
      assert.match(
        res1.headers.get("access-control-expose-headers") ?? "",
        /\betag\b/i
      );

      // Revalidation with exact ETag, weak `W/` ETag, and comma-separated ETag list -> `304 Not Modified`
      for (const inm of [pubEtag, `W/${pubEtag}`, `"other-tag", ${pubEtag}`]) {
        const res304 = await fetch(
          `${pubUrl}?sql=${encodeURIComponent(sql)}&offset=-1`,
          { headers: { "If-None-Match": inm } }
        );
        assert.equal(res304.status, 304);
        assert.equal(await res304.text(), "");
        assert.equal(res304.headers.get(SHAPE_HANDLE_HEADER), pubHandle);
        assert.equal(res304.headers.get(CHUNK_LAST_OFFSET_HEADER), pubOffset);
        assert.equal(res304.headers.get("etag"), pubEtag);
        assert.equal(
          res304.headers.has(CHUNK_UP_TO_DATE_HEADER),
          false,
          "offset=-1 304 must never include electric-up-to-date"
        );
      }

      // Non-live catch-up offset also supports ETag / 304 until WAL advances `nextOffset`
      const catchup1 = await fetch(
        `${pubUrl}?sql=${encodeURIComponent(sql)}&offset=${pubOffset}&handle=${pubHandle}`
      );
      assert.equal(catchup1.status, 200);
      const catchupEtag = catchup1.headers.get("etag")!;
      assert.ok(catchupEtag.includes(pubHandle));

      const catchup304 = await fetch(
        `${pubUrl}?sql=${encodeURIComponent(sql)}&offset=${pubOffset}&handle=${pubHandle}`,
        { headers: { "If-None-Match": catchupEtag } }
      );
      assert.equal(catchup304.status, 304);
      assert.equal(catchup304.headers.has(CHUNK_UP_TO_DATE_HEADER), true);

      // Applying a WAL insert advances `nextOffset`, so old `catchupEtag` now returns `200` with delta!
      state.lsn = 75n;
      await publicServer.liveQueryManager.applyTransaction({
        xid: 30,
        lsn: 75n,
        commitTimestampUs: 3000n,
        changes: [
          {
            kind: "insert",
            relation: usersRel,
            newRow: { id: 4, org_id: 100, name: "Dan" },
          },
        ],
      });
      const catchupAfterWal = await fetch(
        `${pubUrl}?sql=${encodeURIComponent(sql)}&offset=${pubOffset}&handle=${pubHandle}`,
        { headers: { "If-None-Match": catchupEtag } }
      );
      assert.equal(catchupAfterWal.status, 200);
      assert.notEqual(catchupAfterWal.headers.get("etag"), catchupEtag);

      // `offset=now` emits monotonic distinct ETags
      const now1 = await fetch(
        `${pubUrl}?sql=${encodeURIComponent(sql)}&offset=now`
      );
      const now2 = await fetch(
        `${pubUrl}?sql=${encodeURIComponent(sql)}&offset=now`
      );
      assert.ok(now1.headers.get("etag")?.includes(":now:"));
      assert.notEqual(now1.headers.get("etag"), now2.headers.get("etag"));
    } finally {
      await publicServer.stop();
    }

    // 2. Authenticated server (`authorizeQuery`): private `Cache-Control`, `Vary: Authorization`,
    // and handle-scoped ETags that NEVER match across tenants or unauthenticated callers!
    const authServer = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      authorizeQuery: ({ request, queryName }) => {
        const token = request.headers
          .get("authorization")
          ?.replace(/^Bearer\s+/i, "");
        if (!token) {
          return Response.json({ error: "Missing token" }, { status: 401 });
        }
        const orgId =
          token === "tok-org-100" ? 100 : token === "tok-org-200" ? 200 : null;
        if (!orgId) return false;

        if (queryName === "orgUsers") {
          return {
            sql: "SELECT id, org_id, name FROM users WHERE org_id = $1 ORDER BY id ASC",
            params: [orgId],
            headers: {
              Vary: "Origin",
              "x-tenant-org": String(orgId),
            },
          };
        }
        return {
          andWhere: { sql: "org_id = $1", params: [orgId] },
        };
      },
    });

    try {
      const authUrl = `${authServer.url}/v1/query?name=orgUsers&offset=-1`;

      // User A (org 100) initial GET
      const org100Res = await fetch(authUrl, {
        headers: { Authorization: "Bearer tok-org-100" },
      });
      assert.equal(org100Res.status, 200);
      assert.equal(
        org100Res.headers.get("cache-control"),
        "max-age=0, private, must-revalidate"
      );
      const varyVal = org100Res.headers.get("vary") ?? "";
      assert.match(varyVal, /\bOrigin\b/i);
      assert.match(varyVal, /\bAuthorization\b/i);

      const org100Handle = org100Res.headers.get(SHAPE_HANDLE_HEADER)!;
      const org100Etag = org100Res.headers.get("etag")!;
      assert.ok(org100Etag.includes(org100Handle));

      // Same User A sending `If-None-Match` -> `304 Not Modified` with custom auth headers & `Vary` intact
      const org100Reval = await fetch(authUrl, {
        headers: {
          Authorization: "Bearer tok-org-100",
          "If-None-Match": org100Etag,
        },
      });
      assert.equal(org100Reval.status, 304);
      assert.equal(await org100Reval.text(), "");
      assert.equal(org100Reval.headers.get(SHAPE_HANDLE_HEADER), org100Handle);
      assert.equal(org100Reval.headers.get("x-tenant-org"), "100");
      assert.match(org100Reval.headers.get("vary") ?? "", /\bAuthorization\b/i);

      // User B (org 200) on the EXACT SAME URL sending User A's `If-None-Match` -> `200 OK` with Org 200's rows!
      const org200Res = await fetch(authUrl, {
        headers: {
          Authorization: "Bearer tok-org-200",
          "If-None-Match": org100Etag,
        },
      });
      assert.equal(org200Res.status, 200);
      const org200Handle = org200Res.headers.get(SHAPE_HANDLE_HEADER)!;
      assert.notEqual(org200Handle, org100Handle);
      assert.notEqual(org200Res.headers.get("etag"), org100Etag);
      const org200Msgs = (await org200Res.json()) as Array<{
        value?: RowData;
        headers: { operation?: string };
      }>;
      const org200Names = org200Msgs
        .filter((m) => m.headers.operation === "insert")
        .map((m) => m.value?.name);
      assert.deepEqual(org200Names, ["Cara"]);

      // Unauthenticated or invalid token sending User A's `If-None-Match` -> `401` / `403` (never `304`!)
      const unauthWithEtag = await fetch(authUrl, {
        headers: { "If-None-Match": org100Etag },
      });
      assert.equal(unauthWithEtag.status, 401);
      assert.match(
        unauthWithEtag.headers.get("vary") ?? "",
        /\bAuthorization\b/i
      );

      const forbiddenWithEtag = await fetch(authUrl, {
        headers: {
          Authorization: "Bearer invalid-tok",
          "If-None-Match": org100Etag,
        },
      });
      assert.equal(forbiddenWithEtag.status, 403);
      assert.match(
        forbiddenWithEtag.headers.get("vary") ?? "",
        /\bAuthorization\b/i
      );
    } finally {
      await authServer.stop();
    }
  });

  it("drains active /v1/query long-poll & SSE requests cleanly on stop() and isolates shape/query resets", async () => {
    const { snapshotProvider } = createInMemoryTables();
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      livePollTimeoutMs: 30_000,
      sseHeartbeatIntervalMs: 30_000,
      sseTimeoutMs: 60_000,
      drainTimeoutMs: 2_000,
    });

    let stopped = false;
    try {
      // 1. Create both a `/v1/shape` and a `/v1/query` sharing the same `ShapeLogStore`
      const shapeRes = await fetch(`${server.url}/v1/shape?table=users&offset=-1`);
      assert.equal(shapeRes.status, 200);
      const shapeHandle = shapeRes.headers.get(SHAPE_HANDLE_HEADER)!;

      const sql = "SELECT id, name FROM users ORDER BY id ASC";
      const initRes = await fetch(`${server.url}/v1/query`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ sql, offset: "-1" }),
      });
      assert.equal(initRes.status, 200);
      const queryHandle = initRes.headers.get(SHAPE_HANDLE_HEADER)!;
      const queryOffset = initRes.headers.get(CHUNK_LAST_OFFSET_HEADER)!;

      // `shapeManager.resetAllShapes()` must NOT delete `lq-*` live query handles
      server.shapeManager.resetAllShapes(100n);
      assert.equal(server.store.getShapeMeta(shapeHandle), null);
      assert.notEqual(server.store.getShapeMeta(queryHandle), null);

      // `liveQueryManager.resetAllQueries()` invalidates `/v1/query` -> old handle gets `409 must-refetch`
      server.liveQueryManager.resetAllQueries(200n);
      assert.equal(server.store.getShapeMeta(queryHandle), null);
      const staleRes = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent(sql)}&offset=${queryOffset}&handle=${queryHandle}`
      );
      assert.equal(staleRes.status, 409);

      // Re-initialize fresh handle and open BOTH a pending long-poll and an active SSE stream
      const freshRes = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent(sql)}&offset=-1`
      );
      assert.equal(freshRes.status, 200);
      const freshHandle = freshRes.headers.get(SHAPE_HANDLE_HEADER)!;
      const freshOffset = freshRes.headers.get(CHUNK_LAST_OFFSET_HEADER)!;

      const longPollPromise = fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent(sql)}&offset=${freshOffset}&handle=${freshHandle}&live=true`
      );
      const sseRes = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent(sql)}&offset=${freshOffset}&handle=${freshHandle}&live=true&live_sse=true`
      );
      assert.equal(sseRes.status, 200);
      const sseTextPromise = sseRes.text();

      await new Promise((r) => setTimeout(r, 40));

      const t0 = Date.now();
      await server.stop();
      stopped = true;
      const stopElapsedMs = Date.now() - t0;
      assert.ok(
        stopElapsedMs < 2_500,
        `expected graceful stop() to drain /v1/query rapidly, took ${stopElapsedMs}ms`
      );

      const lpRes = await longPollPromise;
      assert.equal(lpRes.status, 200);
      const lpMsgs = (await lpRes.json()) as Array<{ headers: { control?: string } }>;
      assert.equal(lpMsgs.at(-1)?.headers.control, "up-to-date");

      const sseBody = await sseTextPromise;
      assert.match(sseBody, /"control":"up-to-date"/);
      assert.doesNotMatch(sseBody, /: keep-alive/);
    } finally {
      if (!stopped) {
        await server.stop();
      }
    }
  });

  it("preserves JSON string scalars & JSON null across wire serialization and bounds SSE backlog backpressure", async () => {
    const docsRel: RelationInfo = {
      oid: 5099,
      schema: "public",
      table: "docs",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
        { name: "payload", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false },
      ],
    };
    const initialDocs: RowData[] = [
      { id: 1, payload: '"hello"' },
      { id: 2, payload: '"123"' },
      { id: 3, payload: "null" },
      { id: 4, payload: null },
      { id: 5, payload: '{"ok":true}' },
    ];
    const snapshotProvider: SnapshotProvider = {
      getRelationInfo: async (_s, t) => (t === "docs" ? docsRel : null),
      queryTableSnapshot: async () => ({
        relation: docsRel,
        lsn: 10n,
        rows: [...initialDocs],
      }),
    };

    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
    });

    try {
      // 1. Stateless linear query (no ORDER BY) AND DBSP query (with ORDER BY)
      for (const sql of [
        "SELECT id, payload FROM docs",
        "SELECT id, payload, '\"quoted\"'::jsonb AS lit FROM docs ORDER BY id ASC",
      ]) {
        const directRes = await fetch(
          `${server.url}/v1/query?sql=${encodeURIComponent(sql)}&format=rows`
        );
        assert.equal(directRes.status, 200);
        const directBody = (await directRes.json()) as { rows: RowData[] };
        const sortedDirect = [...directBody.rows].sort(
          (a, b) => Number(a.id) - Number(b.id)
        );
        assert.equal(sortedDirect[0]?.payload, "hello");
        assert.equal(sortedDirect[1]?.payload, "123");
        assert.equal(sortedDirect[2]?.payload, null);
        assert.equal(sortedDirect[3]?.payload, null);
        assert.deepEqual(sortedDirect[4]?.payload, { ok: true });

        const stream = new LiveQueryStream({
          url: `${server.url}/v1/query`,
          sql,
          subscribe: false,
        });
        try {
          const rows = [...(await stream.waitForUpToDate())].sort(
            (a, b) => Number(a.id) - Number(b.id)
          );
          assert.equal(rows[0]?.payload, "hello");
          assert.equal(typeof rows[1]?.payload, "string");
          assert.equal(rows[1]?.payload, "123");
          assert.equal(rows[2]?.payload, null);
          assert.equal(rows[3]?.payload, null);
          assert.deepEqual(rows[4]?.payload, { ok: true });
          if (sql.includes("lit")) {
            assert.equal(rows[0]?.lit, "quoted");
          }
        } finally {
          stream.close();
        }
      }

      // 2. Demand-driven SSE backpressure: generate a 3,500-row backlog and verify
      // `serveLiveQuerySse` pauses `readChunkRaw` while the ReadableStream consumer is paused!
      const sql = "SELECT id, payload FROM docs";
      const initRes = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent(sql)}&offset=-1`
      );
      const handle = initRes.headers.get(SHAPE_HANDLE_HEADER)!;
      const startOffset = initRes.headers.get(CHUNK_LAST_OFFSET_HEADER)!;

      const bulkChanges = Array.from({ length: 3500 }, (_, idx) => ({
        kind: "insert" as const,
        relation: docsRel,
        newRow: { id: 100 + idx, payload: '"item"' },
      }));
      await server.liveQueryManager.applyTransaction({
        xid: 1,
        lsn: 20n,
        commitTimestampUs: 1000n,
        changes: bulkChanges,
      });

      const inst = server.liveQueryManager.getByHandle(handle)!;
      const origReadChunkRaw = inst.readChunkRaw.bind(inst);
      let rowsScannedBySse = 0;
      inst.readChunkRaw = (afterOffset: string, limit: number) => {
        const res = origReadChunkRaw(afterOffset, limit);
        rowsScannedBySse += res?.rawJsonItems.length ?? 0;
        return res;
      };

      const sseReq = new Request(
        `${server.url}/v1/query?sql=${encodeURIComponent(sql)}&offset=${startOffset}&handle=${handle}&live=true&live_sse=true`
      );
      const sseWebRes = await server.handler(sseReq);
      assert.equal(sseWebRes.status, 200);
      await new Promise((r) => setTimeout(r, 40));

      // Without pulling from `sseWebRes.body`, highWaterMark (4 chunks * 256 items = 1024)
      // must stop `drainPending` well before scanning all 3,500 backlog rows!
      assert.ok(
        rowsScannedBySse <= 2048,
        `expected SSE backpressure to bound scanned backlog <= 2048 rows before pull, got ${rowsScannedBySse}`
      );

      // Now consume the stream and verify all 3,500 rows + `up-to-date` arrive cleanly, then cancel
      const reader = sseWebRes.body!.getReader();
      const decoder = new TextDecoder();
      let combined = "";
      while (!combined.includes('"control":"up-to-date"')) {
        const { done, value } = await reader.read();
        if (done) break;
        combined += decoder.decode(value, { stream: true });
      }
      assert.equal(rowsScannedBySse, 3500);
      await reader.cancel();
    } finally {
      await server.stop();
    }
  });

  it("integrates with defineAuth (tables, shape, query, onRequest, corsOrigin) and fails closed symmetrically across /v1/shape and /v1/query", async () => {
    const { snapshotProvider } = createInMemoryTables();

    // 1a. `defineAuth({ tables })` enforces table allowlist + RLS symmetrically across `/v1/shape` and `/v1/query`
    const tablePolicyServer = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      auth: defineAuth({
        tables: {
          users: { public: true, where: { org_id: 100 } },
        },
      }),
    });
    try {
      const shapeRes = await fetch(
        `${tablePolicyServer.url}/v1/shape?table=users&offset=-1`
      );
      assert.equal(shapeRes.status, 200);

      const allowedQueryRes = await fetch(
        `${tablePolicyServer.url}/v1/query?sql=${encodeURIComponent("SELECT * FROM users ORDER BY id")}&format=rows`
      );
      assert.equal(allowedQueryRes.status, 200);
      const allowedRows = (await allowedQueryRes.json()) as {
        rows: Array<{ id: number; org_id: number; name: string }>;
      };
      assert.deepEqual(allowedRows.rows, [
        { id: 1, org_id: 100, name: "Alice" },
        { id: 2, org_id: 100, name: "Bob" },
      ]);

      const unlistedQueryRes = await fetch(
        `${tablePolicyServer.url}/v1/query?sql=${encodeURIComponent("SELECT * FROM tasks")}&format=rows`
      );
      assert.equal(unlistedQueryRes.status, 403);
    } finally {
      await tablePolicyServer.stop();
    }

    // 1b. Low-level `defineAuth({ shape })` without `tables` or `query` must fail closed (403) on `/v1/query`
    const shapeOnlyServer = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      auth: defineAuth({
        shape: () => true,
      }),
    });
    try {
      const shapeRes = await fetch(
        `${shapeOnlyServer.url}/v1/shape?table=users&offset=-1`
      );
      assert.equal(shapeRes.status, 200);

      const bypassAttempt = await fetch(
        `${shapeOnlyServer.url}/v1/query?sql=${encodeURIComponent("SELECT * FROM users")}&format=rows`
      );
      assert.equal(bypassAttempt.status, 403);
    } finally {
      await shapeOnlyServer.stop();
    }

    // 2. `defineAuth({ query })` without `tables`/`shape` must fail closed (403) on `/v1/shape`
    const queryOnlyServer = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      corsOrigin: "https://app.example.com",
      auth: defineAuth({
        async onRequest(req) {
          if (req.headers.get("x-block") === "1") {
            return Response.json({ blocked: true }, { status: 429 });
          }
          if (req.method === "POST") {
            // Inspecting POST body in `onRequest` must not consume `/v1/query`'s body
            await req.json();
          }
          return undefined;
        },
        async query({ request, method }) {
          if (method === "POST") {
            const body = (await request.json()) as Record<string, unknown>;
            if (body.mode === "misspelled") {
              return { andwhere: "org_id = 100" } as never;
            }
            if (body.mode === "throw") {
              throw new Error("secret_db_password=supersecret");
            }
          }
          return {
            andWhere: { sql: "org_id = $1", params: [100] },
          };
        },
      }),
    });

    const origConsoleError = console.error;
    console.error = () => {};
    try {
      const shapeBypass = await fetch(
        `${queryOnlyServer.url}/v1/shape?table=users&offset=-1`
      );
      assert.equal(shapeBypass.status, 403);

      const blockedRes = await fetch(
        `${queryOnlyServer.url}/v1/query?sql=SELECT%201&format=rows`,
        {
          headers: {
            "x-block": "1",
            Origin: "https://app.example.com",
          },
        }
      );
      assert.equal(blockedRes.status, 429);
      assert.equal(
        blockedRes.headers.get("access-control-allow-origin"),
        "https://app.example.com"
      );
      assert.equal(
        blockedRes.headers.get("access-control-allow-credentials"),
        "true"
      );

      const postOk = await fetch(`${queryOnlyServer.url}/v1/query`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Origin: "https://app.example.com",
        },
        body: JSON.stringify({
          sql: "SELECT id, org_id, name FROM users ORDER BY id ASC",
          format: "rows",
        }),
      });
      assert.equal(postOk.status, 200);
      assert.equal(
        postOk.headers.get("access-control-allow-origin"),
        "https://app.example.com"
      );
      const payload = (await postOk.json()) as { rows: RowData[] };
      assert.deepEqual(payload.rows, [
        { id: 1, org_id: 100, name: "Alice" },
        { id: 2, org_id: 100, name: "Bob" },
      ]);

      // Unallowed CORS origin gets no `Access-Control-Allow-Origin`
      const disallowedCors = await fetch(
        `${queryOnlyServer.url}/v1/query?sql=${encodeURIComponent("SELECT id, org_id FROM users")}&format=rows`,
        { headers: { Origin: "https://evil.example.com" } }
      );
      assert.equal(disallowedCors.status, 200);
      assert.equal(
        disallowedCors.headers.get("access-control-allow-origin"),
        null
      );

      // Misspelled transform key (`andwhere`) fails closed with 500
      const misspelledRes = await fetch(`${queryOnlyServer.url}/v1/query`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          sql: "SELECT id FROM users",
          format: "rows",
          mode: "misspelled",
        }),
      });
      assert.equal(misspelledRes.status, 500);

      // Thrown hook exception fails closed with 500 without leaking raw message
      const thrownRes = await fetch(`${queryOnlyServer.url}/v1/query`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          sql: "SELECT id FROM users",
          format: "rows",
          mode: "throw",
        }),
      });
      assert.equal(thrownRes.status, 500);
      const thrownText = await thrownRes.text();
      assert.ok(!thrownText.includes("supersecret"), thrownText);
    } finally {
      console.error = origConsoleError;
      await queryOnlyServer.stop();
    }
  });

  it("applies andWhere security-barrier predicates on every base table before client projections, CTEs, subqueries, or column aliases", async () => {
    const { snapshotProvider } = createInMemoryTables();

    const authServer = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      auth: defineAuth({
        shape: () => false,
        query: () => ({
          andWhere: { sql: "org_id = $1", params: [100] },
        }),
      }),
    });

    try {
      // 1. Legitimate query WITHOUT projecting `org_id` succeeds and returns only org 100 (`Alice`, `Bob`, never `Cara`)
      const cleanRes = await fetch(
        `${authServer.url}/v1/query?sql=${encodeURIComponent("SELECT id, name FROM users ORDER BY id ASC")}&format=rows`
      );
      assert.equal(cleanRes.status, 200);
      assert.deepEqual(((await cleanRes.json()) as { rows: RowData[] }).rows, [
        { id: 1, name: "Alice" },
        { id: 2, name: "Bob" },
      ]);

      // 2. Forged alias projection (`SELECT id, 100 AS org_id, name FROM users WHERE org_id = 200`) MUST NOT bypass tenant filter!
      const forgedProjRes = await fetch(
        `${authServer.url}/v1/query?sql=${encodeURIComponent("SELECT id, 100 AS org_id, name FROM users WHERE org_id = 200")}&format=rows`
      );
      assert.equal(forgedProjRes.status, 200);
      assert.deepEqual(
        ((await forgedProjRes.json()) as { rows: RowData[] }).rows,
        []
      );

      // 3. Forged column-alias list (`FROM users AS u(org_id, real_org, name)`) MUST NOT remap physical `org_id` (`id=1..3 != 100`) inside barrier!
      const forgedColAliasRes = await fetch(
        `${authServer.url}/v1/query?sql=${encodeURIComponent("SELECT u.org_id, u.real_org, u.name FROM users AS u(org_id, real_org, name) WHERE u.real_org = 200")}&format=rows`
      );
      assert.equal(forgedColAliasRes.status, 200);
      assert.deepEqual(
        ((await forgedColAliasRes.json()) as { rows: RowData[] }).rows,
        []
      );

      // 4. CTE + scalar subquery cross-tenant exfiltration probes return 0 leaked org-200 rows
      const cteProbeRes = await fetch(
        `${authServer.url}/v1/query?sql=${encodeURIComponent("WITH leak AS (SELECT * FROM users WHERE org_id = 200) SELECT 100 AS org_id, name FROM leak")}&format=rows`
      );
      assert.equal(cteProbeRes.status, 200);
      assert.deepEqual(
        ((await cteProbeRes.json()) as { rows: RowData[] }).rows,
        []
      );

      const sublinkProbeRes = await fetch(
        `${authServer.url}/v1/query?sql=${encodeURIComponent("SELECT id, (SELECT name FROM users WHERE org_id = 200 LIMIT 1) AS leaked FROM users WHERE id = 1")}&format=rows`
      );
      assert.equal(sublinkProbeRes.status, 200);
      assert.deepEqual(
        ((await sublinkProbeRes.json()) as { rows: RowData[] }).rows,
        [{ id: 1, leaked: null }]
      );

      // 5. Client `$2` parameter probe beyond client `params.length` is rejected with 400
      const paramProbeRes = await fetch(`${authServer.url}/v1/query`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          sql: "SELECT id, $2 AS leaked_hook_param FROM users WHERE id = $1",
          params: [1],
          format: "rows",
        }),
      });
      assert.equal(paramProbeRes.status, 400);

      // 6. 0-table scalar query under non-empty `andWhere` is rejected with 400
      const zeroTableRes = await fetch(
        `${authServer.url}/v1/query?sql=${encodeURIComponent("SELECT 100 AS org_id")}&format=rows`
      );
      assert.equal(zeroTableRes.status, 400);
    } finally {
      await authServer.stop();
    }
  });

  it("rejects Cartesian join work-budget blowups fast with HTTP 400 before materializing cross products", async () => {
    const { snapshotProvider } = createInMemoryTables();
    const budgetServer = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
    });

    try {
      const startMs = performance.now();
      const crossRes = await fetch(
        `${budgetServer.url}/v1/query?sql=${encodeURIComponent("SELECT * FROM generate_series(1, 100000) a(x) CROSS JOIN generate_series(1, 100000) b(y)")}&format=rows`
      );
      const elapsedMs = performance.now() - startMs;
      assert.equal(crossRes.status, 400);
      assert.ok(elapsedMs < 2000, `Expected fast rejection, took ${elapsedMs}ms`);
      const crossText = await crossRes.text();
      // Under load the evaluation time limit (#70) can trip before the tuple budget does.
      assert.match(crossText, /work budget|ELECTRIC_LIVE_MAX_EVAL_MS/i);

      const lateralStartMs = performance.now();
      const lateralRes = await fetch(
        `${budgetServer.url}/v1/query?sql=${encodeURIComponent("SELECT * FROM generate_series(1, 50000) a(x), LATERAL generate_series(1, 50000) b(y)")}&format=rows`
      );
      const lateralElapsedMs = performance.now() - lateralStartMs;
      assert.equal(lateralRes.status, 400);
      assert.ok(
        lateralElapsedMs < 2000,
        `Expected fast LATERAL rejection, took ${lateralElapsedMs}ms`
      );
    } finally {
      await budgetServer.stop();
    }
  });

  it("deduplicates SQL comment/whitespace variants and enforces per-principal & global persistent live-query quotas with idle LRU eviction", async () => {
    const { snapshotProvider } = createInMemoryTables();
    const quotaServer = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      maxPersistedQueriesPerPrincipal: 2,
      maxPersistedQueries: 4,
      // This test covers LRU order and tenant isolation, so a query is idle as soon as no request
      // is parked on it. The grace window that keeps followed queries is covered in
      // test/live-query-limits.test.ts.
      queryInUseGraceMs: 0,
      livePollTimeoutMs: 2_000,
      auth: defineAuth({
        shape: () => false,
        query: ({ request }) => {
          const auth = request.headers.get("authorization");
          if (auth === "Bearer org-100") {
            return { andWhere: { sql: "org_id = $1", params: [100] } };
          }
          if (auth === "Bearer org-200") {
            return { andWhere: { sql: "org_id = $1", params: [200] } };
          }
          return false;
        },
      }),
    });

    try {
      // 1. Inert SQL comment & whitespace variants coalesce onto 1 single handle!
      const c1 = await fetch(
        `${quotaServer.url}/v1/query?sql=${encodeURIComponent("SELECT id FROM users /* nonce 1 */")}&format=rows`,
        { headers: { Authorization: "Bearer org-100" } }
      );
      const c2 = await fetch(
        `${quotaServer.url}/v1/query?sql=${encodeURIComponent("SELECT   id   FROM users /* nonce 2 */ -- trailing")}&format=rows`,
        { headers: { Authorization: "Bearer org-100" } }
      );
      assert.equal(c1.status, 200);
      assert.equal(c2.status, 200);
      const h1 = ((await c1.json()) as { handle: string }).handle;
      const h2 = ((await c2.json()) as { handle: string }).handle;
      assert.equal(h1, h2);
      assert.equal(quotaServer.liveQueryManager.listAllHandles().length, 1);

      // 2. Tenant org-200 creates an idle handle; org-100 spamming 5 distinct queries
      // hard-evicts ONLY org-100's oldest idle handles (`<= 2` handles) without touching org-200!
      const org200Res = await fetch(
        `${quotaServer.url}/v1/query?sql=${encodeURIComponent("SELECT id, name FROM users")}&format=rows`,
        { headers: { Authorization: "Bearer org-200" } }
      );
      assert.equal(org200Res.status, 200);
      const org200Handle = ((await org200Res.json()) as { handle: string }).handle;

      let latestOrg100Entries: Array<{ handle: string; offset: string; seq: number }> = [];
      for (let i = 1; i <= 5; i++) {
        const r = await fetch(
          `${quotaServer.url}/v1/query?sql=${encodeURIComponent(`SELECT id, ${i} AS seq FROM users`)}&format=rows`,
          { headers: { Authorization: "Bearer org-100" } }
        );
        assert.equal(r.status, 200);
        const body = (await r.json()) as { handle: string; offset: string };
        latestOrg100Entries.push({ handle: body.handle, offset: body.offset, seq: i });
      }
      latestOrg100Entries = latestOrg100Entries.slice(-2);

      // Total persisted handles in memory AND store is strictly 3 (1 for org-200 + 2 for org-100)!
      const allHandles = quotaServer.liveQueryManager.listAllHandles();
      assert.equal(allHandles.length, 3);
      assert.equal(quotaServer.store.listHandles().length, 3);
      assert.equal(allHandles.includes(org200Handle), true);
      for (const e of latestOrg100Entries) {
        assert.equal(allHandles.includes(e.handle), true);
      }

      // 3. When org-100 holds live long-polls open on both of its 2 quota slots,
      // a 3rd distinct query from org-100 is rejected with HTTP 503 Retry-After: 1!
      const ac = new AbortController();
      const livePolls = latestOrg100Entries.map((e) =>
        fetch(
          `${quotaServer.url}/v1/query?sql=${encodeURIComponent(
            `SELECT id, ${e.seq} AS seq FROM users`
          )}&handle=${encodeURIComponent(e.handle)}&offset=${encodeURIComponent(e.offset)}&live=true`,
          {
            headers: { Authorization: "Bearer org-100" },
            signal: ac.signal,
          }
        ).catch(() => null)
      );

      // Give both long-polls a brief moment to register active waiters
      await waitFor(
        () =>
          latestOrg100Entries.every(
            (e) =>
              (quotaServer.liveQueryManager.getByHandle(e.handle)?.getActiveWaiterCount() ??
                0) > 0
          ),
        2_000
      );

      const overQuotaRes = await fetch(
        `${quotaServer.url}/v1/query?sql=${encodeURIComponent("SELECT id, 999 AS seq FROM users")}&format=rows`,
        { headers: { Authorization: "Bearer org-100" } }
      );
      assert.equal(overQuotaRes.status, 503);
      assert.equal(overQuotaRes.headers.get("retry-after"), "1");

      // Meanwhile org-200 is completely unaffected and can still create its 2nd query!
      const org200Second = await fetch(
        `${quotaServer.url}/v1/query?sql=${encodeURIComponent("SELECT id, 2 AS seq FROM users")}&format=rows`,
        { headers: { Authorization: "Bearer org-200" } }
      );
      assert.equal(org200Second.status, 200);

      ac.abort();
      await Promise.allSettled(livePolls);
    } finally {
      await quotaServer.stop();
    }

    // 4. A server without auth pins every caller to `"anon"`, so rotating unverified
    // `Authorization` headers cannot mint principal buckets. That one identity is the whole
    // deployment, so only the total limit applies to it, not the per-identity one (#90).
    const openQuotaServer = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      maxPersistedQueriesPerPrincipal: 2,
      maxPersistedQueries: 4,
      queryInUseGraceMs: 0,
      livePollTimeoutMs: 5_000,
    });
    try {
      for (let i = 1; i <= 6; i++) {
        const r = await fetch(
          `${openQuotaServer.url}/v1/query?sql=${encodeURIComponent(`SELECT id, ${i} AS seq FROM users`)}&format=rows`,
          { headers: { Authorization: `Bearer forged-${i}` } }
        );
        assert.equal(r.status, 200);
      }
      assert.equal(
        openQuotaServer.liveQueryManager.listAllHandles().length,
        4,
        "Callers of a server without auth are limited by maxPersistedQueries only, whatever Authorization header they send"
      );
    } finally {
      await openQuotaServer.stop();
    }
  });
});

// ============================================================================
// Live PostgreSQL 17 Logical Replication E2E Suite (Runs in CI with postgres:17)
// ============================================================================

const pgAvailable = await probeLivePostgres();

describe(
  "Live PostgreSQL Logical Replication E2E: Arbitrary Live SQL & IVM",
  { skip: !pgAvailable },
  () => {
    const runTag = `${Date.now().toString(36)}_lq`;
    const schemaName = `ets_lq_${runTag}`;
    const slotName = `ets_lq_slot_${runTag}`;
    const pubName = `ets_lq_pub_${runTag}`;
    let admin: PostgresWireClient;
    let electric: RunningElectricServer;

    before(async () => {
      admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
      await admin.connect();
      await admin.query(`CREATE SCHEMA IF NOT EXISTS "${schemaName}"`);
      await admin.query(`
        CREATE TABLE "${schemaName}".channels (
          id INT PRIMARY KEY,
          name TEXT NOT NULL
        );
        CREATE TABLE "${schemaName}".messages (
          id INT PRIMARY KEY,
          channel_id INT NOT NULL,
          author TEXT NOT NULL,
          score INT NOT NULL
        );
        INSERT INTO "${schemaName}".channels VALUES (1, 'general'), (2, 'eng'), (3, 'random');
        INSERT INTO "${schemaName}".messages VALUES
          (10, 1, 'alice', 5),
          (11, 2, 'bob', 20),
          (12, 2, 'cara', 15);
      `);

      electric = await startElectricServer({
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
      await electric?.stop();
      if (admin) {
        await admin
          .query(`DROP SCHEMA IF EXISTS "${schemaName}" CASCADE`)
          .catch(() => {});
        await admin
          .query(`SELECT pg_drop_replication_slot('${slotName}')`)
          .catch(() => {});
        await admin
          .query(`DROP PUBLICATION IF EXISTS "${pubName}"`)
          .catch(() => {});
        await admin.close().catch(() => {});
      }
    });

    it("streams multi-table JOIN + correlated subquery + GROUP BY + ORDER BY LIMIT live over real Postgres WAL", async () => {
      const sql = `
        SELECT
          c.id,
          c.name,
          COUNT(m.id) AS msg_count,
          COALESCE(SUM(m.score), 0) AS total_score,
          (SELECT m2.author FROM "${schemaName}".messages m2 WHERE m2.channel_id = c.id ORDER BY m2.score DESC, m2.id ASC LIMIT 1) AS top_author
        FROM "${schemaName}".channels c
        LEFT JOIN "${schemaName}".messages m ON m.channel_id = c.id
        GROUP BY c.id, c.name
        ORDER BY total_score DESC, c.id ASC
        LIMIT 2
      `;

      const stream = new LiveQueryStream({
        url: `${electric.url}/v1/query`,
        sql,
        liveSse: true,
      });

      try {
        await stream.waitForUpToDate();
        assert.deepEqual(stream.rows, [
          { id: 2, name: "eng", msg_count: 2, total_score: 35, top_author: "bob" },
          { id: 1, name: "general", msg_count: 1, total_score: 5, top_author: "alice" },
        ]);

        // Write to real Postgres: insert high-scoring message in `random` (id=3) -> pushes `general` out of LIMIT 2!
        await admin.query(`
          INSERT INTO "${schemaName}".messages VALUES (13, 3, 'dan', 100);
          UPDATE "${schemaName}".messages SET score = 50 WHERE id = 12;
        `);

        const expectedAfter = [
          { id: 3, name: "random", msg_count: 1, total_score: 100, top_author: "dan" },
          { id: 2, name: "eng", msg_count: 2, total_score: 70, top_author: "cara" },
        ];

        await waitFor(
          () => JSON.stringify(stream.rows) === JSON.stringify(expectedAfter),
          6000
        );
        assert.deepEqual(stream.rows, expectedAfter);
      } finally {
        stream.close();
      }
    });
  }
);
