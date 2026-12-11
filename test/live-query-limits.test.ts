/**
 * Live query limits (#90): a query that a client follows is never deleted to make room for
 * another, a full server refuses the newcomer with 503 instead, a shared secret is one identity
 * that only the total limit applies to, and both limits can be set from the environment.
 * Shape limits (#148): the default is sized to memory, and a restart loads only the newest
 * stored queries up to the limit.
 *
 * Runs without Postgres (in-memory snapshot provider).
 */
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, it, mock } from "node:test";
import {
  defaultMaxPersistedQueries,
  LiveQueryManager,
} from "../src/live/live-query-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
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

describe("shape limits (#148)", () => {
  const MiB = 1024 * 1024;

  it("sizes the default limit to the memory the process may use, and never below 4096", () => {
    // Small heap: the floor.
    assert.equal(defaultMaxPersistedQueries({ heapLimitBytes: 128 * MiB, machineBytes: 16_384 * MiB }), 4096);
    // The heap bounds it on a big machine: 4 GB / 64 KiB.
    assert.equal(defaultMaxPersistedQueries({ heapLimitBytes: 4096 * MiB, machineBytes: 16_384 * MiB }), 65_536);
    // A small container bounds it even with a big heap limit: 2 GB / 128 KiB.
    assert.equal(defaultMaxPersistedQueries({ heapLimitBytes: 4096 * MiB, machineBytes: 2048 * MiB }), 16_384);
    // Bun reports no usable heap limit: the machine alone.
    assert.equal(defaultMaxPersistedQueries({ machineBytes: 8192 * MiB }), 65_536);
    assert.equal(defaultMaxPersistedQueries({}), 4096);
    // This process: a whole number, at least the floor.
    const here = defaultMaxPersistedQueries();
    assert.ok(Number.isSafeInteger(here) && here >= 4096, String(here));
  });

  it("the default applies when nothing sets the limit", async () => {
    const saved = [process.env.ELECTRIC_LIVE_MAX_QUERIES, process.env.ELECTRIC_MAX_SHAPES];
    delete process.env.ELECTRIC_LIVE_MAX_QUERIES;
    delete process.env.ELECTRIC_MAX_SHAPES;
    const manager = new LiveQueryManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider,
    });
    try {
      assert.equal(
        (manager as unknown as { maxPersistedQueries: number }).maxPersistedQueries,
        defaultMaxPersistedQueries()
      );
    } finally {
      manager.close();
      if (saved[0] !== undefined) process.env.ELECTRIC_LIVE_MAX_QUERIES = saved[0];
      if (saved[1] !== undefined) process.env.ELECTRIC_MAX_SHAPES = saved[1];
    }
  });

  it("reads upstream's ELECTRIC_MAX_SHAPES; ELECTRIC_LIVE_MAX_QUERIES wins when both are set", async () => {
    const saved = [process.env.ELECTRIC_LIVE_MAX_QUERIES, process.env.ELECTRIC_MAX_SHAPES];
    const restore = () => {
      for (const [name, value] of [
        ["ELECTRIC_LIVE_MAX_QUERIES", saved[0]],
        ["ELECTRIC_MAX_SHAPES", saved[1]],
      ] as const) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
    };
    try {
      delete process.env.ELECTRIC_LIVE_MAX_QUERIES;
      process.env.ELECTRIC_MAX_SHAPES = "2";
      const server = await startElectricServer({ port: 0, hostname: "127.0.0.1", snapshotProvider });
      try {
        await subscribe(server, "SELECT id, 1 AS n FROM users");
        await subscribe(server, "SELECT id, 2 AS n FROM users");
        const res = await fetch(queryUrl(server, "SELECT id, 3 AS n FROM users", "&offset=-1"));
        assert.equal(res.status, 503);
        await res.arrayBuffer();
      } finally {
        await server.stop();
      }

      process.env.ELECTRIC_LIVE_MAX_QUERIES = "3";
      const both = await startElectricServer({ port: 0, hostname: "127.0.0.1", snapshotProvider });
      try {
        for (let i = 1; i <= 3; i++) await subscribe(both, `SELECT id, ${i} AS n FROM users`);
      } finally {
        await both.stop();
      }

      delete process.env.ELECTRIC_LIVE_MAX_QUERIES;
      process.env.ELECTRIC_MAX_SHAPES = "many";
      await assert.rejects(
        startElectricServer({ port: 0, hostname: "127.0.0.1", snapshotProvider }),
        /ELECTRIC_MAX_SHAPES/
      );
    } finally {
      restore();
    }
  });

  it("a restart loads only the newest stored queries up to the limit and deletes the rest", async () => {
    const dir = mkdtempSync(join(tmpdir(), "shape-limit-restart-"));
    const dbPath = join(dir, "shapes.sqlite");
    const warn = mock.method(console, "warn", () => {});
    try {
      const created: string[] = [];
      const store1 = new SqliteShapeLogStore(dbPath);
      const first = new LiveQueryManager({
        store: store1,
        snapshotProvider,
        maxPersistedQueries: 0,
      });
      try {
        for (let i = 1; i <= 5; i++) {
          const { instance } = await first.getOrCreateQuery({ sql: `SELECT id, ${i} AS n FROM users` });
          created.push(instance.handle);
          await sleep(5); // distinct creation times
        }
      } finally {
        first.close();
        store1.close();
      }

      const store2 = new SqliteShapeLogStore(dbPath);
      const second = new LiveQueryManager({
        store: store2,
        snapshotProvider,
        rehydrateMode: "resnapshot",
        maxPersistedQueries: 3,
      });
      try {
        await second.ensureRehydrated();
        const newest = created.slice(2);
        assert.deepEqual([...second.listAllHandles()].sort(), [...newest].sort());
        assert.deepEqual([...store2.listHandles()].sort(), [...newest].sort());
        for (const old of created.slice(0, 2)) assert.equal(second.getByHandle(old), undefined);

        const line = warn.mock.calls
          .map((c) => String(c.arguments[0]))
          .find((l) => l.includes("more stored shapes and live queries than the limit"));
        assert.ok(line, "the pruning is logged");
        const parsed = JSON.parse(line!);
        assert.equal(parsed.stored, 5);
        assert.equal(parsed.deleted, 2);
        assert.equal(parsed.maxPersistedQueries, 3);
      } finally {
        second.close();
        store2.close();
      }
    } finally {
      warn.mock.restore();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("after a restart, a restored query nobody asks for again makes room once the short reconnect window ends", async () => {
    const dir = mkdtempSync(join(tmpdir(), "shape-limit-reconnect-"));
    const dbPath = join(dir, "shapes.sqlite");
    try {
      const created: string[] = [];
      const store1 = new SqliteShapeLogStore(dbPath);
      const first = new LiveQueryManager({ store: store1, snapshotProvider, maxPersistedQueries: 0 });
      try {
        for (let i = 1; i <= 3; i++) {
          const { instance } = await first.getOrCreateQuery({ sql: `SELECT id, ${i} AS n FROM users` });
          created.push(instance.handle);
          await sleep(5);
        }
      } finally {
        first.close();
        store1.close();
      }

      const store2 = new SqliteShapeLogStore(dbPath);
      const second = new LiveQueryManager({
        store: store2,
        snapshotProvider,
        rehydrateMode: "resnapshot",
        maxPersistedQueries: 3,
        queryInUseGraceMs: 60_000,
        restoredQueryReconnectMs: 300,
      });
      try {
        await second.ensureRehydrated();
        assert.equal(second.listAllHandles().length, 3);

        // Within the reconnect window every restored query is held: a newcomer gets 503.
        await assert.rejects(
          second.getOrCreateQuery({ sql: "SELECT id, 10 AS n FROM users" }),
          (err: Error & { statusCode?: number }) => err.statusCode === 503
        );

        // A client comes back to the newest one; from then on it has the whole grace window.
        const followed = second.getByHandle(created[2]!)!;
        followed.readChunk("-1", 10);

        await sleep(400);
        // The two nobody came back for are now free; the oldest goes first.
        const { instance: n1 } = await second.getOrCreateQuery({ sql: "SELECT id, 11 AS n FROM users" });
        assert.equal(second.getByHandle(created[0]!), undefined);
        const { instance: n2 } = await second.getOrCreateQuery({ sql: "SELECT id, 12 AS n FROM users" });
        assert.equal(second.getByHandle(created[1]!), undefined);
        assert.ok(second.getByHandle(created[2]!), "the query a client came back to is kept");
        // Now everything is in use again (two new ones, one followed): the next is refused.
        await assert.rejects(
          second.getOrCreateQuery({ sql: "SELECT id, 13 AS n FROM users" }),
          (err: Error & { statusCode?: number }) => err.statusCode === 503
        );
        assert.ok(n1.handle && n2.handle);
      } finally {
        second.close();
        store2.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
