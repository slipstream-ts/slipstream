/**
 * Live query limits (#90): a query that a client follows is never deleted to make room for
 * another, a full server refuses the newcomer with 503 instead, a shared secret is one identity
 * that only the total limit applies to, and both limits can be set from the environment.
 *
 * Runs without Postgres (in-memory snapshot provider).
 */
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import assert from "node:assert/strict";
import { describe, it, mock } from "node:test";
import {
  CHUNK_LAST_OFFSET_HEADER,
  defineAuth,
  SHAPE_HANDLE_HEADER,
  startElectricServer,
  type RelationInfo,
  type RowData,
  type RunningElectricServer,
  type SnapshotProvider,
} from "../src/index.ts";

const usersRel: RelationInfo = {
  oid: 6001,
  schema: "public",
  table: "users",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
    { name: "name", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

const users: RowData[] = [
  { id: 1, name: "Alice" },
  { id: 2, name: "Bob" },
];

let snapshotCount = 0;
const snapshotProvider: SnapshotProvider = {
  getRelationInfo: async (_schema, table) => (table === "users" ? usersRel : null),
  queryTableSnapshot: async (def) => {
    if (def.table !== "users") {
      throw new Error(`Relation "${def.schema}.${def.table}" does not exist`);
    }
    snapshotCount++;
    return { relation: usersRel, lsn: 50n, rows: [...users] };
  },
};

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function queryUrl(server: RunningElectricServer, sql: string, extra = ""): string {
  return `${server.url}/v1/query?sql=${encodeURIComponent(sql)}${extra}`;
}

/** Creates a live query and returns its handle and offset after the initial snapshot. */
async function subscribe(
  server: RunningElectricServer,
  sql: string,
  headers: Record<string, string> = {}
): Promise<{ handle: string; offset: string }> {
  const res = await fetch(queryUrl(server, sql, "&offset=-1"), { headers });
  assert.equal(res.status, 200, `subscribe ${sql}: ${await res.clone().text()}`);
  await res.arrayBuffer();
  return {
    handle: res.headers.get(SHAPE_HANDLE_HEADER)!,
    offset: res.headers.get(CHUNK_LAST_OFFSET_HEADER)!,
  };
}

/**
 * Follows a live query the way a client does: one long-poll after another, with a short pause
 * between them (the moment a query used to count as idle). Records every status it sees.
 */
function follow(
  server: RunningElectricServer,
  sql: string,
  start: { handle: string; offset: string },
  pauseMs: number,
  signal: AbortSignal
): { statuses: number[]; done: Promise<void> } {
  const statuses: number[] = [];
  const done = (async () => {
    let { handle, offset } = start;
    while (!signal.aborted) {
      let res: Response;
      try {
        res = await fetch(
          queryUrl(
            server,
            sql,
            `&handle=${encodeURIComponent(handle)}&offset=${encodeURIComponent(offset)}&live=true`
          ),
          { signal }
        );
      } catch {
        return;
      }
      statuses.push(res.status);
      await res.arrayBuffer().catch(() => undefined);
      if (res.status === 200) {
        handle = res.headers.get(SHAPE_HANDLE_HEADER) ?? handle;
        offset = res.headers.get(CHUNK_LAST_OFFSET_HEADER) ?? offset;
      } else if (res.status === 409) {
        return;
      }
      await sleep(pauseMs);
    }
  })();
  return { statuses, done };
}

describe("live query limits (#90)", () => {
  it("never deletes a followed query to make room; refuses the newcomer with 503 instead", async () => {
    const warn = mock.method(console, "warn", () => {});
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      maxPersistedQueries: 3,
      livePollTimeoutMs: 100,
      queryInUseGraceMs: 600,
    });
    const ac = new AbortController();
    try {
      const followedSql = [1, 2, 3].map((i) => `SELECT id, ${i} AS followed FROM users`);
      const followers = [];
      for (const sql of followedSql) {
        const start = await subscribe(server, sql);
        // 40 ms between long-polls: under the old rule a newcomer in that gap deleted the query.
        followers.push({ sql, start, run: follow(server, sql, start, 40, ac.signal) });
      }
      const followedHandles = followers.map((f) => f.start.handle).sort();

      // Newcomers keep arriving for a second, landing in the gaps between long-polls.
      const newcomerStatuses: number[] = [];
      let retryAfter: string | null = null;
      let message = "";
      const snapshotsBefore = snapshotCount;
      const until = Date.now() + 1_000;
      for (let i = 0; Date.now() < until; i++) {
        const res = await fetch(queryUrl(server, `SELECT id, ${100 + i} AS newcomer FROM users`, "&offset=-1"));
        newcomerStatuses.push(res.status);
        if (res.status === 503) {
          retryAfter = res.headers.get("retry-after");
          message = ((await res.json()) as { message: string }).message;
        } else {
          await res.arrayBuffer();
        }
        await sleep(7);
      }

      assert.ok(newcomerStatuses.length > 50, `only ${newcomerStatuses.length} newcomer requests`);
      assert.deepEqual(
        [...new Set(newcomerStatuses)],
        [503],
        "every newcomer is refused while all queries are followed"
      );
      assert.equal(retryAfter, "1");
      assert.match(message, /all 3 live queries are in use/);
      assert.match(message, /ELECTRIC_LIVE_MAX_QUERIES/);
      assert.equal(snapshotCount, snapshotsBefore, "a refused newcomer costs Postgres nothing");
      for (const f of followers) {
        assert.ok(f.run.statuses.length >= 5, `${f.sql} long-polled ${f.run.statuses.length} times`);
        assert.deepEqual([...new Set(f.run.statuses)], [200], `${f.sql} saw ${f.run.statuses}`);
      }
      assert.deepEqual(server.liveQueryManager.listAllHandles().sort(), followedHandles);

      // Hitting the limit is logged, at most once per 10 s.
      const refusals = warn.mock.calls
        .map((c) => String(c.arguments[0]))
        .filter((line) => line.includes("live query limit reached"));
      assert.equal(refusals.length, 1, refusals.join("\n"));
      assert.equal(JSON.parse(refusals[0] ?? "{}").limit, "ELECTRIC_LIVE_MAX_QUERIES");

      // The first client stops following. Once the grace window has passed its query is the one
      // that makes room, and the client gets 409 must-refetch when it comes back.
      const [first, ...rest] = followers;
      assert.ok(first);
      const stop = new AbortController();
      const restRuns = rest.map((f) =>
        follow(server, f.sql, f.start, 40, stop.signal)
      );
      ac.abort();
      await Promise.all(followers.map((f) => f.run.done));
      await sleep(800);
      const late = await subscribe(server, "SELECT id, 999 AS late FROM users");
      const handles = server.liveQueryManager.listAllHandles();
      assert.equal(handles.includes(first.start.handle), false);
      assert.equal(handles.includes(late.handle), true);
      for (const f of rest) assert.equal(handles.includes(f.start.handle), true);

      const back = await fetch(
        queryUrl(
          server,
          first.sql,
          `&handle=${encodeURIComponent(first.start.handle)}&offset=${encodeURIComponent(first.start.offset)}&live=true`
        )
      );
      await back.arrayBuffer();
      // Its replacement needs room too, and every other query is in use.
      assert.equal(back.status, 503);

      stop.abort();
      await Promise.all(restRuns.map((r) => r.done));
      for (const r of restRuns) {
        assert.deepEqual([...new Set(r.statuses)], [200]);
      }
    } finally {
      ac.abort();
      warn.mock.restore();
      await server.stop();
    }
  });

  it("with queryInUseGraceMs 0, only a parked request protects a query (the old rule)", async () => {
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      maxPersistedQueries: 2,
      queryInUseGraceMs: 0,
    });
    const log = mock.method(console, "log", () => {});
    try {
      const a = await subscribe(server, "SELECT id, 1 AS a FROM users");
      await subscribe(server, "SELECT id, 2 AS b FROM users");
      await subscribe(server, "SELECT id, 3 AS c FROM users");
      const handles = server.liveQueryManager.listAllHandles();
      assert.equal(handles.length, 2);
      assert.equal(handles.includes(a.handle), false, "the least recently used query made room");
      const evictions = log.mock.calls
        .map((c) => String(c.arguments[0]))
        .filter((line) => line.includes("live query limit reached"));
      assert.equal(evictions.length, 1);
    } finally {
      log.mock.restore();
      await server.stop();
    }
  });

  it("a shared secret is one identity, so only the total limit applies to it", async () => {
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      secret: "s3cret",
      maxPersistedQueriesPerPrincipal: 2,
      maxPersistedQueries: 5,
    });
    try {
      const auth = { Authorization: "Bearer s3cret" };
      for (let i = 1; i <= 5; i++) {
        await subscribe(server, `SELECT id, ${i} AS n FROM users`, auth);
      }
      assert.equal(server.liveQueryManager.listAllHandles().length, 5);
      const res = await fetch(queryUrl(server, "SELECT id, 6 AS n FROM users", "&offset=-1"), {
        headers: auth,
      });
      assert.equal(res.status, 503);
      assert.match(((await res.json()) as { message: string }).message, /all 5 live queries/);
    } finally {
      await server.stop();
    }
  });

  it("still limits each identity an auth hook names, and a shared secret alongside the hook is not capped per identity", async () => {
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      secret: "s3cret",
      maxPersistedQueriesPerPrincipal: 2,
      maxPersistedQueries: 10,
      auth: defineAuth({
        shape: () => false,
        query: ({ request, hasValidSecret }) => {
          if (hasValidSecret) return true;
          const user = request.headers.get("x-user");
          return user ? { principalId: user } : false;
        },
      }),
    });
    try {
      const alice = { "x-user": "alice" };
      await subscribe(server, "SELECT id, 1 AS n FROM users", alice);
      await subscribe(server, "SELECT id, 2 AS n FROM users", alice);
      const third = await fetch(queryUrl(server, "SELECT id, 3 AS n FROM users", "&offset=-1"), {
        headers: alice,
      });
      assert.equal(third.status, 503);
      assert.match(
        ((await third.json()) as { message: string }).message,
        /this caller already has 2 live queries in use.*ELECTRIC_LIVE_MAX_QUERIES_PER_IDENTITY/
      );

      // An auth hook whose user is literally named "__secret__" is still its own identity.
      const lookalike = { "x-user": "__secret__" };
      await subscribe(server, "SELECT id, 4 AS n FROM users", lookalike);
      await subscribe(server, "SELECT id, 5 AS n FROM users", lookalike);
      const lookalikeThird = await fetch(
        queryUrl(server, "SELECT id, 6 AS n FROM users", "&offset=-1"),
        { headers: lookalike }
      );
      assert.equal(lookalikeThird.status, 503);

      const backend = { Authorization: "Bearer s3cret" };
      for (let i = 10; i < 14; i++) {
        await subscribe(server, `SELECT id, ${i} AS n FROM users`, backend);
      }
      assert.equal(server.liveQueryManager.listAllHandles().length, 8);
    } finally {
      await server.stop();
    }
  });

  it("reads the limits from ELECTRIC_LIVE_MAX_QUERIES, _PER_IDENTITY and ELECTRIC_LIVE_QUERY_GRACE_MS", async () => {
    const saved = {
      total: process.env.ELECTRIC_LIVE_MAX_QUERIES,
      perIdentity: process.env.ELECTRIC_LIVE_MAX_QUERIES_PER_IDENTITY,
      grace: process.env.ELECTRIC_LIVE_QUERY_GRACE_MS,
    };
    const restore = () => {
      for (const [name, value] of [
        ["ELECTRIC_LIVE_MAX_QUERIES", saved.total],
        ["ELECTRIC_LIVE_MAX_QUERIES_PER_IDENTITY", saved.perIdentity],
        ["ELECTRIC_LIVE_QUERY_GRACE_MS", saved.grace],
      ] as const) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
    };
    try {
      process.env.ELECTRIC_LIVE_MAX_QUERIES = "2";
      process.env.ELECTRIC_LIVE_QUERY_GRACE_MS = "60000";
      const server = await startElectricServer({
        port: 0,
        hostname: "127.0.0.1",
        snapshotProvider,
      });
      try {
        await subscribe(server, "SELECT id, 1 AS n FROM users");
        await subscribe(server, "SELECT id, 2 AS n FROM users");
        const res = await fetch(queryUrl(server, "SELECT id, 3 AS n FROM users", "&offset=-1"));
        assert.equal(res.status, 503);
        await res.arrayBuffer();
      } finally {
        await server.stop();
      }

      // A value passed in code wins over the environment.
      const configured = await startElectricServer({
        port: 0,
        hostname: "127.0.0.1",
        snapshotProvider,
        maxPersistedQueries: 3,
      });
      try {
        for (let i = 1; i <= 3; i++) {
          await subscribe(configured, `SELECT id, ${i} AS n FROM users`);
        }
      } finally {
        await configured.stop();
      }

      for (const [name, bad] of [
        ["ELECTRIC_LIVE_MAX_QUERIES", "lots"],
        ["ELECTRIC_LIVE_MAX_QUERIES_PER_IDENTITY", "-1"],
        ["ELECTRIC_LIVE_QUERY_GRACE_MS", "1.5"],
      ] as const) {
        restore();
        process.env[name] = bad;
        await assert.rejects(
          startElectricServer({ port: 0, hostname: "127.0.0.1", snapshotProvider }),
          new RegExp(name)
        );
      }
    } finally {
      restore();
    }
  });
});

describe("automatic query admission", () => {
  const start = () => startElectricServer({ port: 0, hostname: "127.0.0.1", snapshotProvider });
  const sql = "SELECT id FROM users";

  for (const resource of ["memory", "disk"]) {
    it(`protects existing handles and resumes both routes after critical ${resource} pressure`, async () => {
      const server = await start();
      const manager = server.liveQueryManager;
      try {
        const existing = await subscribe(server, sql);
        const shape = server.url + "/v1/shape?table=users&offset=-1";
        const first = await fetch(shape);
        await first.arrayBuffer();
        const handle = first.headers.get(SHAPE_HANDLE_HEADER);
        assert.ok(handle);
        const requests = [shape + "&where=id%3D1", queryUrl(server, "SELECT name FROM users", "&offset=-1")];
        for (const url of requests) {
          manager["checkPressure"](resource === "memory" ? "critical" : "normal",
            resource === "disk" ? "critical" : "normal");
          const res = await fetch(url);
          assert.equal(res.status, 503, await res.text());
          assert.equal(res.headers.get("retry-after"), "1");
        }
        assert.equal((await subscribe(server, sql)).handle, existing.handle);
        const again = await fetch(shape);
        await again.arrayBuffer();
        assert.equal(again.headers.get(SHAPE_HANDLE_HEADER), handle);
        if (resource === "memory") {
          manager["checkPressure"]("high", "normal");
          const retry = await fetch(requests[0]!);
          assert.equal(retry.status, 503, await retry.text());
        }
        manager["checkPressure"]("normal", "normal");
        for (const url of requests) {
          const res = await fetch(url);
          assert.equal(res.status, 200, await res.text());
        }
      } finally {
        await server.stop();
      }
    });
  }

  it("hibernates in LRU order, skips readers and wakes the same handle", async () => {
    const server = await start();
    const manager = server.liveQueryManager;
    try {
      const { handle } = await subscribe(server, sql);
      const second = await subscribe(server, "SELECT name FROM users");
      const reader = await subscribe(server, "SELECT * FROM users");
      const busy = manager.getByHandle(reader.handle)!;
      busy.beginActiveStream();
      busy.touch(1);
      manager.getByHandle(handle)!.touch(3);
      manager.getByHandle(second.handle)!.touch(2);
      manager["checkPressure"]("high", "normal");
      assert.deepEqual(manager.listHibernatedHandles(), [second.handle]);
      manager["checkPressure"]("high", "normal");
      assert.equal(manager.listHibernatedHandles().length, 2);
      assert.equal(busy.isHibernated(), false);
      busy.endActiveStream();
      assert.equal((await subscribe(server, sql)).handle, handle);
      assert.equal(manager.getByHandle(handle)!.isHibernated(), false);
    } finally {
      await server.stop();
    }
  });

  it("keeps a handle registered if SQLite cannot delete it", async () => {
    const server = await start();
    const manager = server.liveQueryManager;
    try {
      const { handle } = await subscribe(server, sql);
      const inst = manager.getByHandle(handle)!;
      inst.touch(1);
      manager["checkPressure"]("normal", "high");
      const failure = mock.method(manager["store"], "deleteShape", () => {
        throw new Error("disk full");
      });
      manager["checkPressure"]("normal", "critical");
      failure.mock.restore();
      assert.equal(manager.getByHandle(handle), inst);
      assert.equal(inst.isInvalidated(), false);
      assert.equal((await subscribe(server, sql)).handle, handle);
    } finally {
      await server.stop();
    }
  });

  it("shortens grace only until the first request after a restart", async () => {
    const dir = mkdtempSync(join(tmpdir(), "query-reconnect-"));
    const open = () => startElectricServer({
      port: 0, hostname: "127.0.0.1", snapshotProvider, sqlitePath: join(dir, "queries.sqlite"),
    });
    let server = await open();
    try {
      const { handle } = await subscribe(server, sql);
      await server.stop();
      server = await open();
      const manager = server.liveQueryManager;
      const inst = manager.getByHandle(handle)!;
      const idleAfter = (ms: number) =>
        manager["isInstanceIdleForEviction"](inst, inst.getLastAccessedAtMs() + ms);
      assert.equal(idleAfter(9_999), false);
      assert.equal(idleAfter(10_000), true);
      assert.equal((await subscribe(server, sql)).handle, handle);
      assert.equal(idleAfter(10_000), false);
      assert.equal(idleAfter(60_000), true);
    } finally {
      await server.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("moves past a failed compaction to reclaim other idle handles", async () => {
    const server = await start();
    const manager = server.liveQueryManager;
    try {
      const first = await subscribe(server, sql);
      const next = await subscribe(server, "SELECT name FROM users");
      const oldest = manager.getByHandle(first.handle)!;
      oldest.touch(1);
      manager.getByHandle(next.handle)!.touch(2);
      mock.method(oldest, "getLogEntryCount", () => 5000);
      const compact = mock.method(oldest, "compact", () => {
        throw new Error("disk full");
      });
      for (let i = 0; i < 40; i++) manager["checkPressure"]("high", "critical");
      assert.equal(compact.mock.callCount(), 1);
      assert.equal(manager.getByHandle(first.handle), oldest);
      assert.equal(manager.getByHandle(next.handle), undefined);
    } finally {
      await server.stop();
    }
  });

  it("tries compaction first and bounds disk eviction even if space never returns", async () => {
    const server = await start();
    const manager = server.liveQueryManager;
    try {
      for (let i = 0; i < 10; i++) {
        const { handle } = await subscribe(server, `SELECT id, ${i} AS n FROM users`);
        manager.getByHandle(handle)!.touch(i);
      }
      const recent = await subscribe(server, sql);
      const oldest = manager.getByHandle(manager.listAllHandles()[0]!)!;
      mock.method(oldest, "getLogEntryCount", () => 5000);
      const compact = mock.method(oldest, "compact");
      manager["checkPressure"]("normal", "critical");
      assert.equal(compact.mock.callCount(), 1);
      assert.equal(manager.listAllHandles().length, 11);
      for (let i = 0; i < 40; i++) manager["checkPressure"]("normal", "critical");
      assert.equal(manager.listAllHandles().length, 3);
      assert.ok(manager.getByHandle(recent.handle));
      assert.equal(manager.getByHandle(oldest.handle), undefined);
    } finally {
      await server.stop();
    }
  });
});
