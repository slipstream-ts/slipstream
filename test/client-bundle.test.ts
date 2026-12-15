/**
 * Browser-Safe `slipstream-ts` & `slipstream-ts/react` Verification Suite:
 * 1. Transitive import graph audit ensuring zero `node:*`, `Buffer`, `process`, or server-only npm imports
 * 2. `LiveQuery` / `LiveQueryStream` reactive store (`electric-schema` parsing, `POST`, async auth, `ORDER BY`)
 * 3. `useLiveQuery` & `useShape` React 18/19 hooks (`useSyncExternalStore`, `enabled`, param switching, StrictMode remount)
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import {
  CHUNK_LAST_OFFSET_HEADER,
  CHUNK_UP_TO_DATE_HEADER,
  EXPIRED_HANDLE_QUERY_PARAM,
  LiveQuery,
  LiveQueryStream,
  SHAPE_HANDLE_HEADER,
  Shape,
  ShapeStream,
  advanceOffsetMonotonic,
  clearShapeCaches,
  computeRetryDelayMs,
  createElectricReactHooks,
  createLiveQuery,
  preloadLiveQuery,
  preloadShape,
  type DocumentVisibilityTarget,
  type MinimalReactRuntime,
  type ShapeLogMessage,
} from "../src/client/index.ts";
import {
  SqliteShapeLogStore,
  startElectricServer,
  type CommittedTransaction,
  type RelationInfo,
  type RowData,
  type SnapshotProvider,
} from "../src/index.ts";

const THIS_DIR = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(THIS_DIR, "..");

const itemsRel: RelationInfo = {
  oid: 9401,
  schema: "public",
  table: "items",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
    { name: "org_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "label", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "cents", typeOid: 20, typeName: "int8", typeMod: -1, isKey: false },
  ],
};

/**
 * Minimal deterministic React 18/19 hook host (`useRef`, `useEffect`, `useSyncExternalStore`)
 * with StrictMode simulated unmount/remount support and no external dependencies.
 */
function createTestHookRenderer<Props, Result>(
  hookFn: (props: Props) => Result
): {
  render(props: Props): Result;
  rerender(): Result;
  simulateStrictModeRemount(): Result;
  unmount(): void;
  waitFor(predicate: (res: Result) => boolean, timeoutMs?: number): Promise<Result>;
  getLatest(): Result;
} {
  const refs: Array<{ current: unknown }> = [];
  let storeUnsub: (() => void) | null = null;
  let activeSubscribeFn: ((cb: () => void) => () => void) | null = null;
  let pendingSubscribeFn: ((cb: () => void) => () => void) | null = null;
  let pendingGetSnapshotFn: (() => unknown) | null = null;
  let lastCommittedSnapshot: unknown = Symbol("init");
  let unmounted = false;

  let currentProps!: Props;
  let latestResult!: Result;
  let refCursor = 0;
  const changeListeners = new Set<() => void>();

  const runtime: MinimalReactRuntime = {
    useRef<T>(initialValue: T) {
      const idx = refCursor++;
      if (!refs[idx]) {
        refs[idx] = { current: initialValue };
      }
      return refs[idx] as { current: T };
    },
    useSyncExternalStore<Snapshot>(
      subscribe: (onStoreChange: () => void) => () => void,
      getSnapshot: () => Snapshot,
      getServerSnapshot?: () => Snapshot
    ): Snapshot {
      if (getServerSnapshot) {
        const ssrA = getServerSnapshot();
        const ssrB = getServerSnapshot();
        assert.equal(ssrA, ssrB);
      }
      pendingSubscribeFn = subscribe;
      pendingGetSnapshotFn = getSnapshot;
      const snapA = getSnapshot();
      const snapB = getSnapshot();
      assert.equal(snapA, snapB);
      lastCommittedSnapshot = snapA;
      return snapA;
    },
  };

  (hookFn as unknown as { __bindRuntime?: (rt: MinimalReactRuntime) => void }).__bindRuntime?.(
    runtime
  );

  function commitSubscription(): void {
    if (unmounted || !pendingSubscribeFn) return;
    if (pendingSubscribeFn !== activeSubscribeFn) {
      storeUnsub?.();
      activeSubscribeFn = pendingSubscribeFn;
      const getSnap = pendingGetSnapshotFn;
      storeUnsub = activeSubscribeFn(() => {
        if (unmounted) return;
        // Match React 18/19 `useSyncExternalStore`: skip re-rendering when `Object.is(prev, getSnapshot())`!
        if (getSnap && Object.is(lastCommittedSnapshot, getSnap())) {
          return;
        }
        executeRender(currentProps);
        for (const l of changeListeners) l();
      });
    }
  }

  function executeRender(props: Props): Result {
    unmounted = false;
    currentProps = props;
    refCursor = 0;
    pendingSubscribeFn = null;
    latestResult = hookFn(props);
    commitSubscription();
    return latestResult;
  }

  return {
    render(props: Props) {
      return executeRender(props);
    },
    rerender() {
      return executeRender(currentProps);
    },
    simulateStrictModeRemount() {
      // React 18/19 StrictMode unsubscribes & synchronously re-subscribes in commit phase
      storeUnsub?.();
      storeUnsub = null;
      activeSubscribeFn = null;
      return executeRender(currentProps);
    },
    unmount() {
      unmounted = true;
      storeUnsub?.();
      storeUnsub = null;
      activeSubscribeFn = null;
      pendingSubscribeFn = null;
    },
    getLatest() {
      return latestResult;
    },
    async waitFor(predicate, timeoutMs = 3_000) {
      if (predicate(latestResult)) return latestResult;
      return new Promise<Result>((resolve, reject) => {
        const timer = setTimeout(() => {
          changeListeners.delete(check);
          reject(new Error("Timed out waiting for hook state condition"));
        }, timeoutMs);
        const check = () => {
          if (predicate(latestResult)) {
            clearTimeout(timer);
            changeListeners.delete(check);
            resolve(latestResult);
          }
        };
        changeListeners.add(check);
      });
    },
  };
}

describe("Browser-Safe `slipstream-ts` & `slipstream-ts/react` Entrypoints", () => {
  it("contains zero `node:*`, `Buffer`, `process`, or server-only npm imports in the entire transitive client module graph", () => {
    const pkgJson = JSON.parse(
      fs.readFileSync(path.join(REPO_ROOT, "package.json"), "utf8")
    ) as {
      exports?: Record<string, unknown>;
      peerDependenciesMeta?: Record<string, { optional?: boolean }>;
    };

    for (const [key, entry] of Object.entries({
      ".": "client/index", "./react": "client/react", "./server": "index",
      "./tanstack": "client/tanstack",
    })) {
      assert.deepEqual(pkgJson.exports?.[key], {
        types: `./dist/${entry}.d.ts`,
        default: `./dist/${entry}.js`,
      });
    }
    assert.equal(pkgJson.peerDependenciesMeta?.react?.optional, true);
    assert.equal(pkgJson.peerDependenciesMeta?.["@tanstack/db"]?.optional, true);
    assert.equal(pkgJson.peerDependenciesMeta?.["@tanstack/electric-db-collection"]?.optional, true);

    const entryFiles = [
      path.join(REPO_ROOT, "src/client/index.ts"),
      path.join(REPO_ROOT, "src/client/react.ts"),
    ];
    const visited = new Set<string>();
    const queue = [...entryFiles];

    // Match static `import ... from "..."` / `export ... from "..."` and dynamic `import("...")`
    const importSpecRegex =
      /(?:from\s+|import\s*\(\s*)["']([^"']+)["']/g;

    while (queue.length > 0) {
      const filePath = queue.shift()!;
      if (visited.has(filePath)) continue;
      visited.add(filePath);

      const rawSource = fs.readFileSync(filePath, "utf8");
      // Strip comments before checking runtime globals
      const codeOnly = rawSource
        .replace(/\/\*[\s\S]*?\*\//g, "")
        .replace(/\/\/.*$/gm, "");
      const relFile = path.relative(REPO_ROOT, filePath);

      assert.equal(
        /\bBuffer\b/.test(codeOnly),
        false,
        `Browser bundle file ${relFile} must not reference Node Buffer`
      );
      assert.equal(
        /\bprocess\./.test(codeOnly),
        false,
        `Browser bundle file ${relFile} must not reference Node process.*`
      );

      for (const match of codeOnly.matchAll(importSpecRegex)) {
        const spec = match[1]!;
        assert.equal(
          spec.startsWith("node:"),
          false,
          `Browser bundle file ${relFile} must not import "${spec}"`
        );
        assert.notEqual(
          spec,
          "libpg-query",
          `Browser bundle file ${relFile} must not import server WASM parser`
        );
        assert.notEqual(
          spec,
          "@tanstack/db-ivm",
          `Browser bundle file ${relFile} must not import server IVM engine`
        );

        if (spec.startsWith(".")) {
          const resolved = path.resolve(path.dirname(filePath), spec);
          assert.equal(
            fs.existsSync(resolved),
            true,
            `Resolved relative import ${resolved} from ${relFile} must exist`
          );
          queue.push(resolved);
        } else {
          // The only allowed external bare specifier is optional peer `"react"` inside `src/client/react.ts`
          assert.equal(
            spec === "react" && relFile.replace(/\\/g, "/") === "src/client/react.ts",
            true,
            `Unexpected external bare import "${spec}" in ${relFile}`
          );
        }
      }
    }

    assert.equal(visited.size >= 6, true);
  });

  it("removes consecutive matching tags and rows while retaining partial matches", async () => {
    const stream = new ShapeStream({
      url: "http://electric.local/v1/shape",
      params: { table: "items" },
      autoStart: false,
    });
    let emit!: Parameters<ShapeStream["subscribe"]>[0];
    stream.subscribe = (callback) => {
      emit = callback;
      return () => {};
    };
    const shape = new Shape(stream);
    try {
      await emit([
        { key: "a", offset: "1_0", value: { id: 1 }, headers: { operation: "insert", tags: ["x|1", "y|2"] } },
        { key: "b", offset: "1_1", value: { id: 2 }, headers: { operation: "insert", tags: ["x|3"] } },
        { key: "c", offset: "1_2", value: { id: 3 }, headers: { operation: "insert", tags: ["x|4", "z|1"] } },
        { key: "d", offset: "1_3", value: { id: 4 }, headers: { operation: "insert" } },
        { headers: { event: "move-out", patterns: [{ pos: 0, value: "x" }, { pos: 1, value: "2" }] } },
        { headers: { control: "up-to-date" } },
      ]);
      assert.deepEqual(shape.currentRows, [{ id: 3 }, { id: 4 }]);
      await emit([{ headers: { event: "move-out", patterns: [{ pos: 1, value: "1" }] } }]);
      assert.deepEqual(shape.currentRows, [{ id: 4 }]);
    } finally {
      shape.unsubscribe();
    }
  });

  it("preserves insertion order and mixed ranks for stores and direct stream subscribers", async () => {
    const makeQuery = (ranked = false) => new LiveQueryStream<{ id: number }>({
      url: "http://electric.local/v1/query",
      sql: "SELECT id FROM items",
      subscribe: false,
      fetchClient: async () => Response.json([
        ...[3, 1, 2].map((id) => ({
          key: String(id),
          value: { id },
          headers: { operation: "insert", op_position: ranked && id === 2 ? 0 : undefined },
        })),
        { headers: { control: "up-to-date" } },
      ]),
    });
    const store = new LiveQuery(makeQuery());
    await store.waitForUpToDate();
    assert.deepEqual(store.rows.map((r) => r.id), [3, 1, 2]);
    store.close();

    const stream = makeQuery(true);
    const seen: number[][] = [];
    stream.subscribe((rows) => { seen.push(rows.map((r) => r.id)); });
    await stream.waitForUpToDate();
    assert.deepEqual(seen, [[2, 1, 3]]);
    stream.close();
  });

  it("streams LiveQuery store updates over POST & SSE with custom column parsers, async auth headers, and ORDER BY ranks", async () => {
    const rows: RowData[] = [
      { id: 1, org_id: 10, label: "Starter", cents: "9223372036854775000" },
      { id: 2, org_id: 10, label: "Enterprise", cents: "9223372036854775100" },
    ];

    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        return t === "items" ? itemsRel : null;
      },
      async queryTableSnapshot() {
        return { relation: itemsRel, lsn: 10n, rows };
      },
    };

    const store = new SqliteShapeLogStore(":memory:");
    let tokenCalls = 0;
    const server = await startElectricServer({
      port: 0,
      store,
      snapshotProvider,
      sseTimeoutMs: 1_500,
      livePollTimeoutMs: 1_500,
      authorizeRequest: () => null,
      authorizeQuery: ({ request }) => {
        const auth = request.headers.get("authorization");
        if (auth !== "Bearer dynamic-client-jwt") {
          return new Response("Invalid token", { status: 401 });
        }
        return true;
      },
    });

    let liveQuery: LiveQuery<{
      id: number;
      label: string;
      cents: bigint;
    }> | null = null;

    try {
      const requests: Array<{ url: URL; init?: RequestInit }> = [];
      liveQuery = createLiveQuery<{
        id: number;
        label: string;
        cents: bigint;
      }>({
        url: `${server.url}/v1/query`,
        sql: `SELECT id, label, cents FROM items WHERE org_id = $1 ORDER BY id DESC`,
        params: [10],
        method: "POST",
        fetchClient: (input, init) => {
          requests.push({ url: new URL(String(input)), init });
          return fetch(input, init);
        },
        headers: {
          Authorization: async () => {
            tokenCalls++;
            return "Bearer dynamic-client-jwt";
          },
        },
      });

      assert.equal(liveQuery.getSnapshot(), liveQuery.getSnapshot());

      const initial = await liveQuery.waitForUpToDate();
      assert.equal(tokenCalls >= 1, true);
      assert.equal(liveQuery.isLoading, false);
      assert.equal(liveQuery.isUpToDate, true);
      assert.deepEqual(initial, [
        { id: 2, label: "Enterprise", cents: 9223372036854775100n },
        { id: 1, label: "Starter", cents: 9223372036854775000n },
      ]);

      // Push live WAL insert id=3 -> ranks FIRST under `ORDER BY id DESC`
      const lq = liveQuery;
      const updatedPromise = new Promise<void>((resolve) => {
        const unsub = lq.subscribe((snap) => {
          if (snap.rows.length === 3) {
            unsub();
            resolve();
          }
        });
      });

      const tx: CommittedTransaction = {
        xid: 15,
        lsn: 15n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "insert",
            relation: itemsRel,
            newRow: {
              id: 3,
              org_id: 10,
              label: "Ultra",
              cents: "9223372036854775200",
            },
          },
        ],
      };
      await server.liveQueryManager.applyTransaction(tx);
      await updatedPromise;

      assert.equal(requests[0]?.url.searchParams.has("live_sse"), false);
      const live = requests.find(({ url }) => url.searchParams.has("live"));
      assert.equal(live?.url.searchParams.get("live_sse"), "true");
      for (const { url, init } of requests) {
        assert.equal(init?.method, "POST");
        assert.equal(url.searchParams.has("sql"), false);
        assert.equal(url.searchParams.has("params"), false);
        const body = JSON.parse(String(init?.body));
        assert.match(body.sql, /SELECT id, label, cents/);
        assert.deepEqual(body.params, [10]);
      }

      assert.deepEqual(liveQuery.rows, [
        { id: 3, label: "Ultra", cents: 9223372036854775200n },
        { id: 2, label: "Enterprise", cents: 9223372036854775100n },
        { id: 1, label: "Starter", cents: 9223372036854775000n },
      ]);

      assert.equal(liveQuery instanceof LiveQuery, true);
    } finally {
      liveQuery?.close();
      await server.stop();
    }
  });

  it("drives React 18/19 `useLiveQuery` & `useShape` hooks across `enabled`, param switches, StrictMode remounts, and live WAL pushes", async () => {
    const rows: RowData[] = [
      { id: 1, org_id: 10, label: "Ten-A", cents: "100" },
      { id: 2, org_id: 20, label: "Twenty-A", cents: "250" },
    ];

    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        return t === "items" ? itemsRel : null;
      },
      async queryTableSnapshot() {
        return { relation: itemsRel, lsn: 10n, rows };
      },
    };

    const store = new SqliteShapeLogStore(":memory:");
    const server = await startElectricServer({
      port: 0,
      store,
      snapshotProvider,
      sseTimeoutMs: 1_500,
      livePollTimeoutMs: 1_500,
    });

    let cleanupLive: (() => void) | null = null;
    let cleanupShape: (() => void) | null = null;

    try {
      // Bind `useLiveQuery` to our deterministic React 18/19 hook test host
      let boundHooks!: ReturnType<typeof createElectricReactHooks>;
      const runLiveHook = (props: { orgId: number; enabled: boolean }) =>
        boundHooks.useLiveQuery<{ id: number; label: string }>({
          url: `${server.url}/v1/query`,
          sql: `SELECT id, label FROM items WHERE org_id = $1 ORDER BY id ASC`,
          params: [props.orgId],
          enabled: props.enabled,
          liveSse: true,
        });
      (
        runLiveHook as unknown as {
          __bindRuntime: (rt: MinimalReactRuntime) => void;
        }
      ).__bindRuntime = (rt) => {
        boundHooks = createElectricReactHooks(rt);
      };

      const liveRenderer = createTestHookRenderer(runLiveHook);
      cleanupLive = () => liveRenderer.unmount();

      // 1. `enabled: false` does not fetch and reports `isLoading: false`
      const disabledSnap = liveRenderer.render({ orgId: 10, enabled: false });
      assert.equal(disabledSnap.isLoading, false);
      assert.deepEqual(disabledSnap.rows, []);

      // 2. Flip `enabled: true` for `orgId: 10`
      liveRenderer.render({ orgId: 10, enabled: true });
      const org10Snap = await liveRenderer.waitFor((s) => s.isUpToDate);
      assert.deepEqual(org10Snap.rows, [{ id: 1, label: "Ten-A" }]);

      // 3. Simulate React 18/19 StrictMode unmount + remount cycle
      liveRenderer.simulateStrictModeRemount();
      const afterStrictSnap = await liveRenderer.waitFor((s) => s.isUpToDate);
      assert.deepEqual(afterStrictSnap.rows, [{ id: 1, label: "Ten-A" }]);

      // 4. Switch query parameter `orgId: 10 -> 20` dynamically
      liveRenderer.render({ orgId: 20, enabled: true });
      const org20Snap = await liveRenderer.waitFor(
        (s) => s.isUpToDate && s.rows[0]?.id === 2
      );
      assert.deepEqual(org20Snap.rows, [{ id: 2, label: "Twenty-A" }]);

      // 5. Live WAL insert into `org_id = 20` updates `useLiveQuery` automatically
      await server.liveQueryManager.applyTransaction({
        xid: 25,
        lsn: 25n,
        commitTimestampUs: 2000n,
        changes: [
          {
            kind: "insert",
            relation: itemsRel,
            newRow: { id: 3, org_id: 20, label: "Twenty-B", cents: "500" },
          },
        ],
      });

      const updatedOrg20 = await liveRenderer.waitFor(
        (s) => s.rows.length === 2
      );
      assert.deepEqual(updatedOrg20.rows, [
        { id: 2, label: "Twenty-A" },
        { id: 3, label: "Twenty-B" },
      ]);

      liveRenderer.unmount();

      // 6. Verify `useShape` hook against `/v1/shape` as well
      let shapeHooks!: ReturnType<typeof createElectricReactHooks>;
      const runShapeHook = (props: { enabled: boolean }) =>
        shapeHooks.useShape<{ id: number; label: string }>({
          url: `${server.url}/v1/shape`,
          params: { table: "items", where: "org_id = 10" },
          enabled: props.enabled,
        });
      (
        runShapeHook as unknown as {
          __bindRuntime: (rt: MinimalReactRuntime) => void;
        }
      ).__bindRuntime = (rt) => {
        shapeHooks = createElectricReactHooks(rt);
      };

      const shapeRenderer = createTestHookRenderer(runShapeHook);
      cleanupShape = () => shapeRenderer.unmount();
      shapeRenderer.render({ enabled: true });
      const shapeSnap = await shapeRenderer.waitFor((s) => s.isUpToDate);
      assert.equal(shapeSnap.rows.length, 1);
      assert.equal(shapeSnap.data.length, 1);
      assert.equal(shapeSnap.rows[0]?.label, "Ten-A");
      assert.equal(typeof shapeSnap.lastSyncedAt, "number");
      assert.equal(shapeSnap.rows, shapeSnap.data);
      const first = shapeSnap.rows[0];
      server.shapeManager.applyTransaction({
        xid: 26,
        lsn: 26n,
        commitTimestampUs: 3000n,
        changes: [{
          kind: "insert",
          relation: itemsRel,
          newRow: { id: 4, org_id: 10, label: "Ten-B", cents: "800" },
        }],
      });
      const next = await shapeRenderer.waitFor((s) => s.rows.length === 2);
      // First map access after a later update must still reflect the old snapshot.
      assert.deepEqual([...shapeSnap.value.values()], [first]);
      assert.equal(shapeSnap.value, shapeSnap.value);
      next.rows.reverse();
      assert.equal(next.value.get('"public"."items"/"1"'), first);
      assert.equal(next.value.get('"public"."items"/"4"')?.label, "Ten-B");
      shapeSnap.value.clear();
      assert.equal(next.value.size, 2);
      shapeRenderer.unmount();
      cleanupShape = null;
    } finally {
      cleanupLive?.();
      cleanupShape?.();
      // Allow microtask-coalesced `useSyncExternalStore` teardown to abort active fetch/SSE streams
      await Promise.resolve();
      clearShapeCaches();
      await server.stop();
    }
  });

  it("validates JSON bodies before committing offset/handle (#4844), honors Retry-After positive jitter (#4823), stops on fatal 400s, and recovers 401 via onError (#4845)", async () => {
    clearShapeCaches();
    // 1. Positive jitter on `Retry-After` (#4823): never retries before server minimum, caps jitter at min(10%, 5s)
    assert.equal(
      computeRetryDelayMs({
        attemptBackoffMs: 100,
        retryAfterMs: 60_000,
        random: () => 0,
      }),
      60_000
    );
    assert.equal(
      computeRetryDelayMs({
        attemptBackoffMs: 100,
        retryAfterMs: 60_000,
        random: () => 0.5,
      }),
      62_500
    );
    assert.equal(
      computeRetryDelayMs({
        attemptBackoffMs: 100,
        retryAfterMs: 60_000,
        random: () => 1,
      }),
      65_000
    );

    // 2. Malformed JSON response body on 200 OK must NOT advance `offset` or `handle` (#4844)
    const seenOffsets: string[] = [];
    let callIdx = 0;
    const stream = new LiveQueryStream<{ id: number }>({
      url: "http://electric.local/v1/query",
      sql: "SELECT id FROM items",
      subscribe: false,
      fetchClient: async (input) => {
        const u = new URL(String(input));
        seenOffsets.push(u.searchParams.get("offset") ?? "");
        callIdx++;
        if (callIdx === 1) {
          return new Response("{truncated-json", {
            status: 200,
            headers: {
              [SHAPE_HANDLE_HEADER]: "lq-corrupt",
              [CHUNK_LAST_OFFSET_HEADER]: "0_5",
              [CHUNK_UP_TO_DATE_HEADER]: "",
            },
          });
        }
        return new Response(
          JSON.stringify([
            {
              key: "k1",
              value: { id: 42 },
              headers: { operation: "insert" },
              offset: "0_0",
            },
            { headers: { control: "up-to-date" } },
          ]),
          {
            status: 200,
            headers: {
              "content-type": "application/json",
              [SHAPE_HANDLE_HEADER]: "lq-good",
              [CHUNK_LAST_OFFSET_HEADER]: "0_0",
              [CHUNK_UP_TO_DATE_HEADER]: "",
            },
          }
        );
      },
    });
    const rows = await stream.waitForUpToDate();
    assert.deepEqual(seenOffsets, ["-1", "-1"]);
    assert.equal(stream.handle, "lq-good");
    assert.deepEqual(rows, [{ id: 42 }]);
    stream.close();

    // 3. Fatal 400 stops retrying immediately, rejects `waitForUpToDate()`, and sets `isError: true, isLoading: false`
    let fatalCalls = 0;
    const fatalQuery = createLiveQuery({
      url: "http://electric.local/v1/query",
      sql: "SELECT invalid",
      fetchClient: async () => {
        fatalCalls++;
        return new Response(JSON.stringify({ message: "syntax error" }), {
          status: 400,
        });
      },
    });
    await assert.rejects(
      () => fatalQuery.waitForUpToDate(),
      /LiveQuery HTTP 400/
    );
    assert.equal(fatalCalls, 1);
    assert.equal(fatalQuery.isError, true);
    assert.equal(fatalQuery.isLoading, false);
    fatalQuery.close();

    // Mixed-case `"Authorization"` replaced cleanly by lowercase `"authorization"` in `onError` recovery!
    let authAttempt = 0;
    const recoveredQuery = createLiveQuery<{ id: number }>({
      url: "http://electric.local/v1/query",
      sql: "SELECT id FROM items",
      subscribe: false,
      headers: { Authorization: "Bearer expired" },
      onError: (err) => {
        if (err.message.includes("401")) {
          return { headers: { authorization: "Bearer refreshed" } };
        }
      },
      fetchClient: async (_input, init) => {
        authAttempt++;
        const hdrs = new Headers(init?.headers);
        if (hdrs.get("authorization") !== "Bearer refreshed") {
          return new Response("Unauthorized", { status: 401 });
        }
        return new Response(
          JSON.stringify([
            {
              key: "k1",
              value: { id: 7 },
              headers: { operation: "insert" },
              offset: "0_0",
            },
            { headers: { control: "up-to-date" } },
          ]),
          {
            status: 200,
            headers: {
              [SHAPE_HANDLE_HEADER]: "lq-auth",
              [CHUNK_LAST_OFFSET_HEADER]: "0_0",
              [CHUNK_UP_TO_DATE_HEADER]: "",
            },
          }
        );
      },
    });
    assert.deepEqual(await recoveredQuery.waitForUpToDate(), [{ id: 7 }]);
    assert.equal(authAttempt, 2);
    recoveredQuery.close();
  });

  it("falls back after an empty SSE stream and accepts JSON on the next SSE request", async () => {
    const requests: Array<[string | null, boolean]> = [];
    let finish!: () => void;
    const done = new Promise<void>((resolve) => { finish = resolve; });
    const stream = new ShapeStream({
      url: "http://electric.local/v1/shape",
      params: { table: "items" },
      fetchClient: async (input) => {
        const params = new URL(String(input)).searchParams;
        requests.push([params.get("offset"), params.has("live_sse")]);
        if (requests.length === 2) {
          return new Response("", { headers: { "content-type": "text/event-stream" } });
        }
        if (requests.length > 4) {
          stream.stop();
          finish();
        }
        return Response.json([{ headers: { control: "up-to-date" } }], {
          headers: {
            [SHAPE_HANDLE_HEADER]: "shape-fallback",
            [CHUNK_LAST_OFFSET_HEADER]: requests.length + "_0",
          },
        });
      },
    });
    stream.subscribe(() => {
      if (stream.lastOffset === "4_0") {
        stream.stop();
        finish();
      }
    });
    await done;
    assert.deepEqual(requests, [
      ["-1", false],
      ["1_0", true],
      ["1_0", false],
      ["3_0", true],
    ]);
  });

  it("shares hook keys for implicit and explicit SSE and separates long polling", async () => {
    const { computeShapeHookKey, computeLiveQueryHookKey } = await import(
      "../src/client/hooks-factory.ts"
    );
    const shape = { url: "/v1/shape", params: { table: "items" } };
    const query = { url: "/v1/query", sql: "SELECT id FROM items" };
    for (const key of [
      (liveSse?: boolean) => computeShapeHookKey({ ...shape, liveSse }),
      (liveSse?: boolean) => computeLiveQueryHookKey({ ...query, liveSse }),
    ]) {
      assert.equal(key(), key(true));
      assert.notEqual(key(), key(false));
    }
  });

  it("decodes single and multiline SSE events together across chunk boundaries", async () => {
    const { consumeSseStreamAtomic, createLiveRequestWatchdog } = await import(
      "../src/client/transport.ts"
    );
    const encoder = new TextEncoder();
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        for (const chunk of [
          'data:{"key":"a","value":{},"headers":{"operation":"insert"}}\r',
          '\n\r\n: comment\nid: 1\ndata: {"key":"b",\ndata:"value":{},',
          '\ndata: "headers":{"operation":"insert"}}\n\n',
          'data: {"headers":{"control":"up-to-date"}}\r\r',
          'data: {"headers":{"control":"up-to-date"}}\n\n',
        ]) controller.enqueue(encoder.encode(chunk));
        controller.close();
      },
    });
    const watchdog = createLiveRequestWatchdog(new AbortController().signal, false);
    const batches: ShapeLogMessage[][] = [];
    try {
      await consumeSseStreamAtomic({
        body,
        watchdog,
        initialOffset: "0_0",
        responseHeaderOffset: null,
        onMustRefetch: () => assert.fail("unexpected reset"),
        onUpToDateBatch(messages) {
          batches.push(messages);
        },
      });
      assert.deepEqual(
        batches.map((batch) => batch.map((msg) => "key" in msg ? msg.key : "control")),
        [["a", "b", "control"], ["control"]]
      );
    } finally {
      watchdog.stop();
    }
  });

  it("advances concrete offsets past sentinels while preserving equal or invalid candidates", () => {
    assert.equal(advanceOffsetMonotonic("now", "0_0"), "0_0");
    assert.equal(advanceOffsetMonotonic("-1", "now"), "-1");
    assert.equal(advanceOffsetMonotonic("001_02", "1_2"), "001_02");
    assert.equal(advanceOffsetMonotonic("1_2", "1_inf"), "1_inf");
    assert.equal(advanceOffsetMonotonic("1_inf", "1_9007199254740992"), "1_inf");
    assert.equal(advanceOffsetMonotonic("9007199254740992_inf", "9007199254740993_0"), "9007199254740993_0");
  });

  it("commits SSE batches atomically on up-to-date (#4836), preserves monotonic multi-op offsets (#4807), and recovers silent SSE streams via watchdog (#4840)", async () => {
    clearShapeCaches();
    assert.equal(advanceOffsetMonotonic("100_2", "100_0"), "100_2");
    assert.equal(advanceOffsetMonotonic("100_2", "150_0"), "150_0");

    const encoder = new TextEncoder();
    const requestLog: Array<{ offset: string; sse: boolean }> = [];
    let liveCall = 0;

    let pushThirdSse!: (chunk: string) => void;
    let closeThirdSse!: () => void;
    let thirdSseOpened!: () => void;
    const thirdSseReady = new Promise<void>((r) => {
      thirdSseOpened = r;
    });

    const snapshotsObserved: Array<Array<{ id: number }>> = [];

    const lq = createLiveQuery<{ id: number }>({
      url: "http://electric.local/v1/query",
      sql: "SELECT id FROM items",
      liveRequestTimeoutMs: 90,
      fetchClient: async (input) => {
        const u = new URL(String(input));
        const offset = u.searchParams.get("offset") ?? "-1";
        const isSse = u.searchParams.get("live_sse") === "true";
        requestLog.push({ offset, sse: isSse });

        if (offset === "-1") {
          return new Response(
            JSON.stringify([
              {
                key: "k1",
                value: { id: 1 },
                headers: { operation: "insert" },
                offset: "0_0",
              },
              { headers: { control: "up-to-date" } },
            ]),
            {
              status: 200,
              headers: {
                [SHAPE_HANDLE_HEADER]: "lq-sse",
                [CHUNK_LAST_OFFSET_HEADER]: "0_0",
                [CHUNK_UP_TO_DATE_HEADER]: "",
              },
            }
          );
        }

        liveCall++;
        if (liveCall === 1) {
          // SSE #1: Ends early with an unflushed event BEFORE `up-to-date` (#4836)
          // Header claims `50_0`, which MUST NOT be committed because `up-to-date` never arrived!
          const body = new ReadableStream<Uint8Array>({
            start(ctrl) {
              ctrl.enqueue(
                encoder.encode(
                  `data: ${JSON.stringify({ key: "k2", value: { id: 2 }, headers: { operation: "insert" }, offset: "50_0" })}\r\n\r\n`
                )
              );
              ctrl.close();
            },
          });
          return new Response(body, {
            status: 200,
            headers: {
              [SHAPE_HANDLE_HEADER]: "lq-sse",
              [CHUNK_LAST_OFFSET_HEADER]: "50_0",
            },
          });
        }

        if (liveCall === 2) {
          // Long-poll catch-up from `0_0` (NOT `50_0`!) delivering `k2` + `up-to-date`
          assert.equal(isSse, false);
          assert.equal(offset, "0_0");
          return new Response(
            JSON.stringify([
              {
                key: "k2",
                value: { id: 2 },
                headers: { operation: "insert" },
                offset: "50_0",
              },
              { headers: { control: "up-to-date" } },
            ]),
            {
              status: 200,
              headers: {
                [SHAPE_HANDLE_HEADER]: "lq-sse",
                [CHUNK_LAST_OFFSET_HEADER]: "50_0",
                [CHUNK_UP_TO_DATE_HEADER]: "",
              },
            }
          );
        }

        if (liveCall === 3) {
          // SSE #2: Sends `: keep-alive` + atomic multi-op tx (`delete k1` at `100_0` + `insert k3` at `100_2` + `up-to-date` with `lsn=100`),
          // then goes completely silent so the 90ms watchdog restarts into SSE #3!
          assert.equal(isSse, true);
          assert.equal(offset, "50_0");
          const body = new ReadableStream<Uint8Array>({
            start(ctrl) {
              pushThirdSse = (txt) => ctrl.enqueue(encoder.encode(txt));
              closeThirdSse = () => {
                try {
                  ctrl.close();
                } catch {}
              };
              thirdSseOpened();
            },
          });
          return new Response(body, {
            status: 200,
            headers: {
              [SHAPE_HANDLE_HEADER]: "lq-sse",
              [CHUNK_LAST_OFFSET_HEADER]: "50_0",
            },
          });
        }

        // SSE #3 after watchdog restart: must resume at `100_2` (NEVER regressed to `100_0`!)
        assert.equal(isSse, true);
        assert.equal(offset, "100_2");
        const body = new ReadableStream<Uint8Array>({
          start(ctrl) {
            ctrl.enqueue(
              encoder.encode(
                `data: ${JSON.stringify({ key: "k4", value: { id: 4 }, headers: { operation: "insert" }, offset: "200_0" })}\n\n` +
                  `data: ${JSON.stringify({ headers: { control: "up-to-date", global_last_seen_lsn: "200" } })}\n\n`
              )
            );
          },
        });
        return new Response(body, {
          status: 200,
          headers: {
            [SHAPE_HANDLE_HEADER]: "lq-sse",
            [CHUNK_LAST_OFFSET_HEADER]: "100_2",
          },
        });
      },
    });

    lq.subscribe((snap) => {
      if (snap.isUpToDate) {
        snapshotsObserved.push(snap.rows.map((r) => ({ ...r })));
      }
    });

    await thirdSseReady;
    assert.deepEqual(requestLog.slice(0, 4).map((r) => r.sse), [false, true, false, true]);
    // Keep SSE #2 alive past 90ms using `: keep-alive` comments (#4840), then emit a 2-op tx with `\r\n` endings
    await new Promise((r) => setTimeout(r, 50));
    pushThirdSse(": keep-alive\r\n\r\n");
    await new Promise((r) => setTimeout(r, 50));
    pushThirdSse(
      `data: ${JSON.stringify({ key: "k1", value: { id: 1 }, headers: { operation: "delete" }, offset: "100_0" })}\r\n\r\n` +
        `data: ${JSON.stringify({ key: "k3", value: { id: 3 }, headers: { operation: "insert" }, offset: "100_2" })}\r\n\r\n` +
        `data: ${JSON.stringify({ headers: { control: "up-to-date", global_last_seen_lsn: "100" } })}\r\n\r\n`
    );

    // Wait for 90ms silence watchdog to abort SSE #2 and reconnect SSE #3 at `100_2`, delivering `id: 4`!
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error("Timed out waiting for watchdog SSE reconnect")),
        2_000
      );
      const unsub = lq.subscribe((snap) => {
        if (snap.rows.some((r) => r.id === 4)) {
          clearTimeout(timer);
          unsub();
          resolve();
        }
      });
    });

    closeThirdSse();
    assert.equal(lq.offset, "200_0");
    assert.deepEqual(lq.rows, [{ id: 2 }, { id: 3 }, { id: 4 }]);
    // Verify `delete k1` + `insert k3` applied atomically (never emitted a 1-row `[ { id: 2 } ]` torn state after `[ { id: 1 }, { id: 2 } ]`)!
    const idxAfterCatchup = snapshotsObserved.findIndex(
      (rows) => rows.length === 2 && rows[0]?.id === 1 && rows[1]?.id === 2
    );
    assert.ok(idxAfterCatchup !== -1);
    assert.deepEqual(snapshotsObserved[idxAfterCatchup + 1], [
      { id: 2 },
      { id: 3 },
    ]);
    lq.close();
  });

  it("releases reset listeners and serves fresh rows after the initial shape snapshot", async () => {
    const stream = new ShapeStream({
      url: "http://electric.local/v1/shape",
      params: { table: "items" },
      autoStart: false,
    });
    let emit!: Parameters<ShapeStream["subscribe"]>[0];
    stream.subscribe = (callback) => {
      emit = callback;
      return () => {};
    };
    const resets = new Set<() => void>();
    stream.onReset = (callback) => {
      resets.add(callback);
      return () => resets.delete(callback);
    };
    const shape = new Shape(stream);
    const initial = shape.rows;
    assert.equal(resets.size, 1);
    await emit([
      { key: "k", offset: "1_0", value: { id: 1 }, headers: { operation: "insert" } },
      { headers: { control: "up-to-date" } },
    ]);
    await emit([
      { key: "k", offset: "1_0", value: { id: 1 }, headers: { operation: "delete" } },
      { headers: { control: "up-to-date" } },
    ]);
    assert.deepEqual(await initial, [{ id: 1 }]);
    assert.deepEqual(await shape.rows, []);
    shape.unsubscribe();
    assert.equal(resets.size, 0);

    const pending = new Shape(stream);
    const waiting = pending.rows;
    pending.unsubscribe();
    await assert.rejects(waiting, /unsubscribed/);
    assert.equal(resets.size, 0);
    stream.stop();
  });

  it("busts stale CDN 409 caches with expired_handle + cache-buster (#4799/#4827/#4869) and supports relative URLs, subset offset preservation (#4867), & visibility pause/resume (#3762/#4871)", async () => {
    clearShapeCaches();

    // Simulate denied `localStorage` (`SecurityError` on getItem/setItem, #4827)
    const origDesc = Object.getOwnPropertyDescriptor(globalThis, "localStorage");
    const origLocDesc = Object.getOwnPropertyDescriptor(globalThis, "location");
    Object.defineProperty(globalThis, "localStorage", {
      configurable: true,
      get() {
        throw new Error("SecurityError: localStorage denied");
      },
    });
    Object.defineProperty(globalThis, "location", {
      configurable: true,
      value: { origin: "http://cdn.electric.local" },
    });

    const visibilityListeners = new Set<() => void>();
    const fakeDoc: DocumentVisibilityTarget & { visibilityState: string } = {
      visibilityState: "visible",
      addEventListener(_t, fn) {
        visibilityListeners.add(fn);
      },
      removeEventListener(_t, fn) {
        visibilityListeners.delete(fn);
      },
    };

    try {
      const requestedUrls: string[] = [];
      let phase = 0;
      let activeConcurrentFetches = 0;
      let maxConcurrentFetches = 0;

      const shapeStream = new ShapeStream({
        url: "/v1/shape", // Relative browser URL (#3694)!
        params: { table: "items" },
        backgroundPauseDelayMs: 40,
        visibilityTarget: fakeDoc,
        fetchClient: async (input, init) => {
          activeConcurrentFetches++;
          if (activeConcurrentFetches > maxConcurrentFetches) {
            maxConcurrentFetches = activeConcurrentFetches;
          }
          const u = new URL(String(input));
          requestedUrls.push(u.pathname + u.search);
          try {
            if (u.searchParams.get("subset__limit") === "1") {
              return new Response(
                JSON.stringify({
                  metadata: {
                    xmin: "1",
                    xmax: "2",
                    xip_list: [],
                    snapshot_mark: 1,
                    database_lsn: "5",
                  },
                  data: [
                    {
                      key: "sub1",
                      value: { id: 99 },
                      headers: { operation: "insert" },
                      offset: "0_0",
                    },
                  ],
                }),
                {
                  status: 200,
                  headers: {
                    [SHAPE_HANDLE_HEADER]: "h-fresh",
                    [CHUNK_LAST_OFFSET_HEADER]: "0_0",
                  },
                }
              );
            }

            phase++;
            if (phase === 1) {
              return new Response(
                JSON.stringify([
                  {
                    key: "k1",
                    value: { id: 1 },
                    headers: { operation: "insert" },
                    offset: "0_0",
                  },
                  { headers: { control: "up-to-date" } },
                ]),
                {
                  status: 200,
                  headers: {
                    [SHAPE_HANDLE_HEADER]: "h-stale",
                    [CHUNK_LAST_OFFSET_HEADER]: "10_0",
                    [CHUNK_UP_TO_DATE_HEADER]: "",
                  },
                }
              );
            }
            if (phase === 2) {
              // Live poll returns 409 without a replacement handle header
              return new Response(
                JSON.stringify([{ headers: { control: "must-refetch" } }]),
                { status: 409 }
              );
            }
            if (phase === 3) {
              // Must carry `expired_handle=h-stale`! Simulate a broken CDN still returning `h-stale`!
              assert.equal(
                u.searchParams.get(EXPIRED_HANDLE_QUERY_PARAM),
                "h-stale"
              );
              return new Response(JSON.stringify([]), {
                status: 200,
                headers: {
                  [SHAPE_HANDLE_HEADER]: "h-stale",
                  [CHUNK_LAST_OFFSET_HEADER]: "0_0",
                },
              });
            }
            if (phase === 4) {
              // Client detects stale handle echo and attaches one-shot `cache-buster`!
              assert.ok(u.searchParams.has("cache-buster"));
              return new Response(
                JSON.stringify([
                  {
                    key: "k2",
                    value: { id: 2 },
                    headers: { operation: "insert" },
                    offset: "25_3",
                  },
                  { headers: { control: "up-to-date" } },
                ]),
                {
                  status: 200,
                  headers: {
                    [SHAPE_HANDLE_HEADER]: "h-fresh",
                    [CHUNK_LAST_OFFSET_HEADER]: "25_3",
                    [CHUNK_UP_TO_DATE_HEADER]: "",
                  },
                }
              );
            }

            // Steady-state live long-poll: hold until aborted
            await new Promise<void>((resolve) => {
              init?.signal?.addEventListener("abort", () => resolve(), {
                once: true,
              });
            });
            return new Response(JSON.stringify([]), { status: 204 });
          } finally {
            activeConcurrentFetches--;
          }
        },
      });

      const shape = new Shape<{ id: number }>(shapeStream);
      await new Promise<void>((resolve) => {
        const unsub = shape.subscribe(({ rows }) => {
          if (rows.some((r) => r.id === 2)) {
            unsub();
            resolve();
          }
        });
      });

      assert.equal(shapeStream.shapeHandle, "h-fresh");
      assert.equal(shapeStream.lastOffset, "25_3");

      // `requestSnapshot` on a running stream preserves concrete offset `25_3` (#4819, #4867)
      await shapeStream.requestSnapshot({ limit: 1, orderBy: "id ASC" });
      assert.equal(shapeStream.lastOffset, "25_3");

      // Rapid synchronous pause/resume stress (#4862, #4871): never spawns >1 concurrent loop!
      for (let i = 0; i < 15; i++) {
        shapeStream.pause();
        shapeStream.resume();
      }
      await new Promise((r) => setTimeout(r, 20));
      assert.equal(maxConcurrentFetches, 1);

      // Background tab visibility delayed pause (#3762)
      fakeDoc.visibilityState = "hidden";
      for (const fn of visibilityListeners) fn();
      assert.equal(shapeStream.isPaused, false); // Not paused yet before 40ms delay
      await new Promise((r) => setTimeout(r, 60));
      assert.equal(shapeStream.isPaused, true);

      fakeDoc.visibilityState = "visible";
      for (const fn of visibilityListeners) fn();
      assert.equal(shapeStream.isPaused, false);

      // Explicit `pause()` and `autoStart: false` MUST NOT be overridden by hidden -> visible transitions
      shapeStream.pause();
      assert.equal(shapeStream.isPaused, true);
      let idleStreamCalls = 0;
      const idleQueryStream = new LiveQueryStream({
        url: "/v1/query",
        sql: "SELECT 1",
        autoStart: false,
        backgroundPauseDelayMs: 0,
        visibilityTarget: fakeDoc,
        fetchClient: async () => {
          idleStreamCalls++;
          return new Response("[]", { status: 200 });
        },
      });
      fakeDoc.visibilityState = "hidden";
      for (const fn of visibilityListeners) fn();
      await new Promise((r) => setTimeout(r, 60));
      fakeDoc.visibilityState = "visible";
      for (const fn of visibilityListeners) fn();
      await new Promise((r) => setTimeout(r, 30));
      assert.equal(shapeStream.isPaused, true);
      assert.equal(idleQueryStream.isPaused, true);
      assert.match(requestedUrls[1]!, /live_sse=true/);
      assert.equal(idleStreamCalls, 0);
      idleQueryStream.close();

      shape.unsubscribe();
      shapeStream.stop();
      assert.equal(visibilityListeners.size, 0);
    } finally {
      if (origDesc) {
        Object.defineProperty(globalThis, "localStorage", origDesc);
      } else {
        delete (globalThis as Record<string, unknown>).localStorage;
      }
      if (origLocDesc) {
        Object.defineProperty(globalThis, "location", origLocDesc);
      } else {
        delete (globalThis as Record<string, unknown>).location;
      }
      clearShapeCaches();
    }
  });

  it("deduplicates shared React hook streams across sibling components, skips selector re-renders, and preloads with zero loading flash", async () => {
    clearShapeCaches();
    const rows: RowData[] = [
      { id: 1, org_id: 10, label: "Alpha", cents: "100" },
      { id: 2, org_id: 10, label: "Beta", cents: "200" },
    ];
    let snapshotCalls = 0;
    const store = new SqliteShapeLogStore(":memory:");
    const server = await startElectricServer({
      port: 0,
      store,
      sseTimeoutMs: 1_500,
      livePollTimeoutMs: 1_500,
      snapshotProvider: {
        async getRelationInfo(_s, t) {
          return t === "items" ? itemsRel : null;
        },
        async queryTableSnapshot() {
          snapshotCalls++;
          return { relation: itemsRel, lsn: 10n, rows };
        },
      },
    });

    try {
      const sql = `SELECT id, label FROM items WHERE org_id = $1 ORDER BY id ASC`;
      const queryUrl = `${server.url}/v1/query`;

      // 1. `preloadLiveQuery` warms the shared store ahead of mount
      const preloaded = await preloadLiveQuery<{ id: number; label: string }>(
        { url: queryUrl, sql, params: [10], liveSse: true },
        { leaseMs: 5_000 }
      );
      assert.equal(preloaded.isUpToDate, true);
      assert.equal(snapshotCalls, 1);

      // 2. Mount Component A (full rows) and Component B (`selector: s => s.rows.length`)
      let hooksA!: ReturnType<typeof createElectricReactHooks>;
      let rendersA = 0;
      const compA = () => {
        rendersA++;
        return hooksA.useLiveQuery<{ id: number; label: string }>({
          url: queryUrl,
          sql,
          params: [10],
          liveSse: true,
        });
      };
      (
        compA as unknown as { __bindRuntime: (rt: MinimalReactRuntime) => void }
      ).__bindRuntime = (rt) => {
        hooksA = createElectricReactHooks(rt);
      };

      let hooksB!: ReturnType<typeof createElectricReactHooks>;
      let rendersB = 0;
      const compB = () => {
        rendersB++;
        return hooksB.useLiveQuery<{ id: number; label: string }, number>({
          url: queryUrl,
          sql,
          params: [10],
          liveSse: true,
          selector: (s) => s.rows.length,
        });
      };
      (
        compB as unknown as { __bindRuntime: (rt: MinimalReactRuntime) => void }
      ).__bindRuntime = (rt) => {
        hooksB = createElectricReactHooks(rt);
      };

      const rendererA = createTestHookRenderer(compA);
      const rendererB = createTestHookRenderer(compB);

      // Because `preloadLiveQuery` warmed the registry, the VERY FIRST synchronous render is already `isUpToDate: true`!
      const firstA = rendererA.render(undefined);
      const firstB = rendererB.render(undefined);
      assert.equal(firstA.isLoading, false);
      assert.equal(firstA.isUpToDate, true);
      assert.equal(firstA.rows.length, 2);
      assert.equal(firstB, 2);
      assert.equal(snapshotCalls, 1);

      // Note: React's `useSyncExternalStore` comparator skips calling `onStoreChange` re-render if `getSnapshot()` is `Object.is` identical!
      // Let's update `createTestHookRenderer` behavior check: update a label WITHOUT changing `rows.length`!
      const rendersBBeforeUpdate = rendersB;
      await server.liveQueryManager.applyTransaction({
        xid: 30,
        lsn: 30n,
        commitTimestampUs: 3000n,
        changes: [
          {
            kind: "update",
            relation: itemsRel,
            oldRow: { id: 1, org_id: 10, label: "Alpha", cents: "100" },
            keyRow: null,
            newRow: { id: 1, org_id: 10, label: "Alpha-Renamed", cents: "100" },
            unchangedToastColumns: new Set(),
          },
        ],
      });

      const updatedA = await rendererA.waitFor(
        (s) => s.rows[0]?.label === "Alpha-Renamed"
      );
      assert.equal(updatedA.rows[0]?.label, "Alpha-Renamed");
      assert.equal(rendererB.getLatest(), 2);
      // Component B selected `s => s.rows.length` (still 2) -> ZERO re-renders!
      assert.equal(rendersB, rendersBBeforeUpdate);

      // Unmounting Component A leaves Component B's shared stream alive!
      rendererA.unmount();
      await Promise.resolve();

      await server.liveQueryManager.applyTransaction({
        xid: 31,
        lsn: 31n,
        commitTimestampUs: 3100n,
        changes: [
          {
            kind: "insert",
            relation: itemsRel,
            newRow: { id: 3, org_id: 10, label: "Gamma", cents: "300" },
          },
        ],
      });
      const updatedB = await rendererB.waitFor((count) => count === 3);
      assert.equal(updatedB, 3);

      rendererB.unmount();
      await Promise.resolve();
    } finally {
      clearShapeCaches();
      await server.stop();
    }
  });

  it("isolates shared stores across dynamic auth providers & custom parsers, avoids inline-closure re-render loops, and expires stalled preloads within leaseMs", async () => {
    clearShapeCaches();
    const rows: RowData[] = [
      { id: "1", org_id: "10", label: "Alice-Row", cents: "9223372036854775100" },
      { id: "2", org_id: "20", label: "Bob-Row", cents: "9223372036854775200" },
    ];
    let queryRequests = 0;
    const store = new SqliteShapeLogStore(":memory:");
    const server = await startElectricServer({
      port: 0,
      store,
      sseTimeoutMs: 1_500,
      livePollTimeoutMs: 1_500,
      authorizeRequest: () => null,
      authorizeQuery: ({ request }) => {
        queryRequests++;
        const auth = request.headers.get("authorization");
        if (auth === "Bearer alice") {
          return { andWhere: { sql: "org_id = $1", params: [10] } };
        }
        if (auth === "Bearer bob") {
          return { andWhere: { sql: "org_id = $1", params: [20] } };
        }
        return new Response("Unauthorized", { status: 401 });
      },
      snapshotProvider: {
        async getRelationInfo(_s, t) {
          return t === "items" ? itemsRel : null;
        },
        async queryTableSnapshot() {
          return { relation: itemsRel, lsn: 10n, rows };
        },
      },
    });

    try {
      const queryUrl = `${server.url}/v1/query`;
      const sql = `SELECT id, org_id, label, cents FROM items ORDER BY id ASC`;

      // 1. Distinct dynamic authorization callbacks (`() => "Bearer alice"` vs `() => "Bearer bob"`)
      // MUST NOT share cached rows even when `url` and `sql` are identical!
      const alicePreload = await preloadLiveQuery<{ id: number; label: string }>(
        {
          url: queryUrl,
          sql,
          subscribe: false,
          headers: { Authorization: () => "Bearer alice" },
        },
        { leaseMs: 200 }
      );
      const bobPreload = await preloadLiveQuery<{ id: number; label: string }>(
        {
          url: queryUrl,
          sql,
          subscribe: false,
          headers: { Authorization: () => "Bearer bob" },
        },
        { leaseMs: 200 }
      );
      assert.deepEqual(
        alicePreload.rows.map((r) => r.label),
        ["Alice-Row"]
      );
      assert.deepEqual(
        bobPreload.rows.map((r) => r.label),
        ["Bob-Row"]
      );
      assert.equal(queryRequests >= 2, true);

      // 2. Explicit `authScope` shares one preloaded store across inline closures for the same user,
      // and immediately switches stores when `authScope` changes to another user!
      await preloadLiveQuery(
        {
          url: queryUrl,
          sql,
          headers: { Authorization: () => "Bearer alice" },
        },
        { authScope: "user:alice", leaseMs: 5_000 }
      );
      const requestsBeforeScopedMount = queryRequests;

      let scopedHooks!: ReturnType<typeof createElectricReactHooks>;
      const runScopedComp = (props: { user: "alice" | "bob" }) =>
        scopedHooks.useLiveQuery<{ id: number; label: string }>({
          url: queryUrl,
          sql,
          authScope: `user:${props.user}`,
          headers: { Authorization: () => `Bearer ${props.user}` },
        });
      (
        runScopedComp as unknown as {
          __bindRuntime: (rt: MinimalReactRuntime) => void;
        }
      ).__bindRuntime = (rt) => {
        scopedHooks = createElectricReactHooks(rt);
      };
      const scopedRenderer = createTestHookRenderer(runScopedComp);
      const syncFirstAlice = scopedRenderer.render({ user: "alice" });
      assert.equal(syncFirstAlice.isUpToDate, true);
      assert.deepEqual(
        syncFirstAlice.rows.map((r) => r.label),
        ["Alice-Row"]
      );
      assert.equal(queryRequests, requestsBeforeScopedMount);

      scopedRenderer.render({ user: "bob" });
      const switchedBob = await scopedRenderer.waitFor(
        (s) => s.isUpToDate && s.rows[0]?.label === "Bob-Row"
      );
      assert.deepEqual(
        switchedBob.rows.map((r) => r.label),
        ["Bob-Row"]
      );
      scopedRenderer.unmount();

      // 3. Un-memoized inline `headers` & `parser` closures in a mounted hook must NOT cause
      // infinite re-render / re-fetch loops when `onStoreChange` triggers re-render!
      let inlineHooks!: ReturnType<typeof createElectricReactHooks>;
      let inlineRenders = 0;
      const runInlineComp = () => {
        inlineRenders++;
        return inlineHooks.useLiveQuery<{ id: number; cents: string }>({
          url: queryUrl,
          sql,
          subscribe: false,
          headers: { Authorization: () => "Bearer alice" },
          parser: { int8: (v) => `cents:${v}` },
        });
      };
      (
        runInlineComp as unknown as {
          __bindRuntime: (rt: MinimalReactRuntime) => void;
        }
      ).__bindRuntime = (rt) => {
        inlineHooks = createElectricReactHooks(rt);
      };
      const inlineRenderer = createTestHookRenderer(runInlineComp);
      inlineRenderer.render(undefined);
      const inlineSynced = await inlineRenderer.waitFor((s) => s.isUpToDate);
      assert.equal(inlineSynced.rows[0]?.cents, "cents:9223372036854775100");
      const rendersAtSync = inlineRenders;
      await new Promise((r) => setTimeout(r, 40));
      assert.equal(inlineRenders, rendersAtSync);
      inlineRenderer.unmount();

      // 4. Custom `parser` options MUST isolate materialized stores across consumers!
      const customParsed = await preloadLiveQuery<{ label: string; cents: string | bigint }>(
        {
          url: queryUrl,
          sql,
          subscribe: false,
          headers: { Authorization: "Bearer alice" },
          parser: {
            text: (v) => `custom-${v}`,
            int8: (v) => `int8-${v}`,
          },
        },
        { leaseMs: 200 }
      );
      const defaultParsed = await preloadLiveQuery<{ label: string; cents: string | bigint }>(
        {
          url: queryUrl,
          sql,
          subscribe: false,
          headers: { Authorization: "Bearer alice" },
        },
        { leaseMs: 200 }
      );
      assert.equal(customParsed.rows[0]?.label, "custom-Alice-Row");
      assert.equal(customParsed.rows[0]?.cents, "int8-9223372036854775100");
      assert.equal(defaultParsed.rows[0]?.label, "Alice-Row");
      assert.equal(defaultParsed.rows[0]?.cents, 9223372036854775100n);

      const shapeCustomParsed = await preloadShape<{ id: string | number }>(
        {
          url: `${server.url}/v1/shape`,
          params: { table: "items", where: "org_id = 10" },
          subscribe: false,
          parser: { int4: (v) => `shape-${v}` },
        },
        { leaseMs: 200 }
      );
      const shapeDefaultParsed = await preloadShape<{ id: string | number }>(
        {
          url: `${server.url}/v1/shape`,
          params: { table: "items", where: "org_id = 10" },
          subscribe: false,
        },
        { leaseMs: 200 }
      );
      assert.equal(shapeCustomParsed.rows[0]?.id, "shape-1");
      assert.equal(shapeDefaultParsed.rows[0]?.id, 1);

      // 5. Abandoned `preloadLiveQuery` & `preloadShape` expire within `leaseMs` BEFORE reaching `up-to-date`,
      // aborting stalled requests and stopping retry loops immediately!
      let retry503Calls = 0;
      await assert.rejects(
        () =>
          preloadLiveQuery(
            {
              url: "http://electric.local/v1/query",
              sql: "SELECT 1",
              fetchClient: async () => {
                retry503Calls++;
                return new Response("Unavailable", {
                  status: 503,
                  headers: { "Retry-After": "1" },
                });
              },
            },
            { leaseMs: 60 }
          ),
        /Preload lease expired after 60ms/
      );
      const callsAtExpiry = retry503Calls;
      await new Promise((r) => setTimeout(r, 120));
      assert.equal(retry503Calls, callsAtExpiry);

      let stalledSignalAborted = false;
      await assert.rejects(
        () =>
          preloadShape(
            {
              url: "http://electric.local/v1/shape",
              params: { table: "items" },
              fetchClient: async (_input, init) => {
                await new Promise<void>((resolve) => {
                  init?.signal?.addEventListener(
                    "abort",
                    () => {
                      stalledSignalAborted = true;
                      resolve();
                    },
                    { once: true }
                  );
                });
                throw new DOMException("Aborted", "AbortError");
              },
            },
            { leaseMs: 60 }
          ),
        /Preload lease expired after 60ms/
      );
      assert.equal(stalledSignalAborted, true);

      // 6. Distinct custom `fetchClient` wrappers MUST isolate shared stores even when `headers` is omitted!
      const aliceFetcher: typeof fetch = (input, init) => {
        const hdrs = new Headers(init?.headers);
        hdrs.set("authorization", "Bearer alice");
        return fetch(input, { ...init, headers: hdrs });
      };
      const bobFetcher: typeof fetch = (input, init) => {
        const hdrs = new Headers(init?.headers);
        hdrs.set("authorization", "Bearer bob");
        return fetch(input, { ...init, headers: hdrs });
      };
      const viaAliceFetch = await preloadLiveQuery<{ label: string }>(
        { url: queryUrl, sql, subscribe: false, fetchClient: aliceFetcher },
        { leaseMs: 200 }
      );
      const viaBobFetch = await preloadLiveQuery<{ label: string }>(
        { url: queryUrl, sql, subscribe: false, fetchClient: bobFetcher },
        { leaseMs: 200 }
      );
      assert.deepEqual(
        viaAliceFetch.rows.map((r) => r.label),
        ["Alice-Row"]
      );
      assert.deepEqual(
        viaBobFetch.rows.map((r) => r.label),
        ["Bob-Row"]
      );

      // 7. Consumer `AbortSignal` cancels ONLY that consumer without killing a shared stream held by
      // sibling consumers, and evicts the store once the last consumer aborts so a 3rd preload fetches fresh!
      let sharedInitialFetchCount = 0;
      let releaseInitialGate!: () => void;
      const initialGate = new Promise<void>((r) => {
        releaseInitialGate = r;
      });
      const sharedSignalFetcher: typeof fetch = async (input, init) => {
        const u = new URL(String(input));
        if ((u.searchParams.get("offset") ?? "-1") === "-1") {
          sharedInitialFetchCount++;
          await initialGate;
          return new Response(
            JSON.stringify([
              {
                key: "k1",
                value: { id: sharedInitialFetchCount },
                headers: { operation: "insert" },
                offset: "0_0",
              },
              { headers: { control: "up-to-date" } },
            ]),
            {
              status: 200,
              headers: {
                [SHAPE_HANDLE_HEADER]: `h-sig-${sharedInitialFetchCount}`,
                [CHUNK_LAST_OFFSET_HEADER]: "0_0",
                [CHUNK_UP_TO_DATE_HEADER]: "",
              },
            }
          );
        }
        await new Promise<void>((resolve) => {
          init?.signal?.addEventListener("abort", () => resolve(), {
            once: true,
          });
        });
        throw new DOMException("Aborted", "AbortError");
      };

      const ac1 = new AbortController();
      const ac2 = new AbortController();
      const p1 = preloadLiveQuery<{ id: number }>(
        {
          url: "http://electric.local/v1/query",
          sql: "SELECT id FROM shared_sig",
          fetchClient: sharedSignalFetcher,
          signal: ac1.signal,
        },
        { leaseMs: 5_000 }
      );
      const p2 = preloadLiveQuery<{ id: number }>(
        {
          url: "http://electric.local/v1/query",
          sql: "SELECT id FROM shared_sig",
          fetchClient: sharedSignalFetcher,
          signal: ac2.signal,
        },
        { leaseMs: 5_000 }
      );

      // Abort caller 1 BEFORE initial sync completes -> caller 1 rejects, caller 2 STILL resolves on the shared request!
      ac1.abort();
      await assert.rejects(() => p1, /aborted|AbortError/i);
      releaseInitialGate();
      const snap2 = await p2;
      assert.deepEqual(snap2.rows, [{ id: 1 }]);
      assert.equal(sharedInitialFetchCount, 1);

      // Now abort caller 2 (the last remaining holder) -> disposes & evicts the store so caller 3 fetches fresh!
      ac2.abort();
      const snap3 = await preloadLiveQuery<{ id: number }>(
        {
          url: "http://electric.local/v1/query",
          sql: "SELECT id FROM shared_sig",
          subscribe: false,
          fetchClient: sharedSignalFetcher,
        },
        { leaseMs: 200 }
      );
      assert.equal(sharedInitialFetchCount, 2);
      assert.deepEqual(snap3.rows, [{ id: 2 }]);

      // 8. Incremental long-poll body reading rearms `liveRequestTimeoutMs` on each incoming byte chunk
      // so slow downloads (8 chunks x 12ms = 96ms > 45ms timeout) complete without spurious reconnects!
      const enc = new TextEncoder();
      const makeSlowChunkedFetcher = (handleName: string) => {
        let livePollAttempts = 0;
        const fetcher: typeof fetch = async (input, init) => {
          const u = new URL(String(input));
          assert.equal(u.searchParams.has("live_sse"), false);
          const offset = u.searchParams.get("offset") ?? "-1";
          if (offset === "-1") {
            return new Response(
              JSON.stringify([
                {
                  key: "k1",
                  value: { id: 1 },
                  headers: { operation: "insert" },
                  offset: "0_0",
                },
                { headers: { control: "up-to-date" } },
              ]),
              {
                status: 200,
                headers: {
                  [SHAPE_HANDLE_HEADER]: handleName,
                  [CHUNK_LAST_OFFSET_HEADER]: "0_0",
                  [CHUNK_UP_TO_DATE_HEADER]: "",
                },
              }
            );
          }

          livePollAttempts++;
          if (livePollAttempts === 1) {
            const fullJson = JSON.stringify([
              {
                key: "k2",
                value: { id: 2, pad: "x".repeat(128) },
                headers: { operation: "insert" },
                offset: "10_0",
              },
              { headers: { control: "up-to-date" } },
            ]);
            const sliceSize = Math.ceil(fullJson.length / 8);
            const parts: string[] = [];
            for (let i = 0; i < fullJson.length; i += sliceSize) {
              parts.push(fullJson.slice(i, i + sliceSize));
            }
            const body = new ReadableStream<Uint8Array>({
              async start(ctrl) {
                for (const part of parts) {
                  await new Promise((r) => setTimeout(r, 12));
                  if (init?.signal?.aborted) return;
                  ctrl.enqueue(enc.encode(part));
                }
                ctrl.close();
              },
            });
            return new Response(body, {
              status: 200,
              headers: {
                [SHAPE_HANDLE_HEADER]: handleName,
                [CHUNK_LAST_OFFSET_HEADER]: "10_0",
                [CHUNK_UP_TO_DATE_HEADER]: "",
              },
            });
          }

          await new Promise<void>((resolve) => {
            init?.signal?.addEventListener("abort", () => resolve(), {
              once: true,
            });
          });
          throw new DOMException("Aborted", "AbortError");
        };
        return { fetcher, getLivePollAttempts: () => livePollAttempts };
      };

      const slowLq = makeSlowChunkedFetcher("h-slow-lq");
      const lqSlow = createLiveQuery<{ id: number }>({
        url: "http://electric.local/v1/query",
        sql: "SELECT id FROM slow_poll",
        liveSse: false,
        liveRequestTimeoutMs: 45,
        fetchClient: slowLq.fetcher,
      });
      await new Promise<void>((resolve, reject) => {
        const t = setTimeout(
          () => reject(new Error("Timed out waiting for slow long-poll LiveQuery")),
          2_000
        );
        const unsub = lqSlow.subscribe((snap) => {
          if (snap.rows.some((r) => r.id === 2)) {
            clearTimeout(t);
            unsub();
            resolve();
          }
        });
      });
      // livePollAttempts === 1 for the 96ms chunked download + at most 1 steady-state follow-up poll
      assert.equal(slowLq.getLivePollAttempts() <= 2, true);
      lqSlow.close();

      const slowShape = makeSlowChunkedFetcher("h-slow-shape");
      const shapeSlowStream = new ShapeStream({
        url: "http://electric.local/v1/shape",
        params: { table: "items" },
        liveSse: false,
        liveRequestTimeoutMs: 45,
        fetchClient: slowShape.fetcher,
      });
      const shapeSlow = new Shape<{ id: number }>(shapeSlowStream);
      await new Promise<void>((resolve, reject) => {
        const t = setTimeout(
          () => reject(new Error("Timed out waiting for slow long-poll Shape")),
          2_000
        );
        const unsub = shapeSlow.subscribe(({ rows: r }) => {
          if (r.some((row) => row.id === 2)) {
            clearTimeout(t);
            unsub();
            resolve();
          }
        });
      });
      assert.equal(slowShape.getLivePollAttempts() <= 2, true);
      shapeSlow.unsubscribe();
      shapeSlowStream.stop();
    } finally {
      clearShapeCaches();
      await server.stop();
    }
  });

  it("redacts secrets & URL credentials and SHA-256 hashes persisted localStorage shape-cache keys on 409 recovery", async () => {
    const { sha256HexSync, computeCanonicalShapeCacheKey } = await import(
      "../src/client/transport.ts"
    );
    // Verify FIPS 180-4 SHA-256 test vectors
    assert.equal(
      sha256HexSync(""),
      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    assert.equal(
      sha256HexSync("abc"),
      "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );

    // Sensitive query params (`secret`, `token`, `api_key`) and URL `user:pass@` credentials
    // are stripped before hashing AND never appear in the resulting `sha256:` key!
    const key1 = computeCanonicalShapeCacheKey(
      new URL(
        "https://admin:topsecretpw@electric.local/v1/shape?table=items&where=org_id%3D42&secret=my-electric-secret-1&token=jwt-abc"
      )
    );
    const key2 = computeCanonicalShapeCacheKey(
      new URL(
        "https://electric.local/v1/shape?table=items&where=org_id%3D42&secret=rotated-secret-2&api_key=key-xyz"
      )
    );
    assert.match(key1, /^sha256:[0-9a-f]{64}$/);
    assert.equal(key1, key2);
    assert.equal(key1.includes("my-electric-secret"), false);
    assert.equal(key1.includes("topsecretpw"), false);
    assert.equal(key1.includes("org_id"), false);

    // End-to-end 409 `must-refetch` with `ShapeStream({ secret: "s3cr3t-electric-key" })`
    // persists ONLY hashed `sha256:` keys in `localStorage` and still matches across rotated secrets!
    const backing = new Map<string, string>();
    const origStorage = (globalThis as { localStorage?: unknown }).localStorage;
    (globalThis as { localStorage?: unknown }).localStorage = {
      getItem: (k: string) => backing.get(k) ?? null,
      setItem: (k: string, v: string) => {
        backing.set(k, v);
      },
      removeItem: (k: string) => {
        backing.delete(k);
      },
    };

    try {
      clearShapeCaches();
      let step = 0;
      const seenUrls: string[] = [];
      const stream = new ShapeStream({
        url: "http://electric.local/v1/shape?token=ephemeral-bearer-123",
        secret: "s3cr3t-electric-key",
        params: { table: "items" },
        liveSse: false,
        subscribe: false,
        fetchClient: async (input) => {
          const u = typeof input === "string" ? input : input.toString();
          seenUrls.push(u);
          step++;
          if (step === 1) {
            return new Response(
              JSON.stringify([
                {
                  key: '"public"."items"/"1"',
                  value: { id: 1 },
                  headers: { operation: "insert" },
                },
              ]),
              {
                status: 200,
                headers: {
                  [SHAPE_HANDLE_HEADER]: "h-stale-secret-test",
                  [CHUNK_LAST_OFFSET_HEADER]: "0_0",
                },
              }
            );
          }
          if (step === 2) {
            // 409 without replacement handle header -> forces `?expired_handle=h-stale-secret-test` on refetch!
            return new Response(
              JSON.stringify([{ headers: { control: "must-refetch" } }]),
              { status: 409 }
            );
          }
          return new Response(
            JSON.stringify([{ headers: { control: "up-to-date" } }]),
            {
              status: 200,
              headers: {
                [SHAPE_HANDLE_HEADER]: "h-fresh-secret-test",
                [CHUNK_LAST_OFFSET_HEADER]: "0_0",
                [CHUNK_UP_TO_DATE_HEADER]: "",
              },
            }
          );
        },
      });

      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(
          () => reject(new Error("Timed out waiting for 409 recovery")),
          2_000
        );
        const unsub = stream.subscribe(() => {
          if (stream.isUpToDate) {
            clearTimeout(timer);
            unsub();
            resolve();
          }
        });
      });
      stream.stop();

      // Recovery request still attaches `expired_handle=h-stale-secret-test` AND `secret=s3cr3t-electric-key` on the wire
      assert.equal(
        seenUrls.some(
          (u) =>
            u.includes("expired_handle=h-stale-secret-test") &&
            u.includes("secret=s3cr3t-electric-key")
        ),
        true
      );

      // Inspect persisted `localStorage` payload: ZERO secrets, tokens, or table names in plaintext!
      const persistedRaw = backing.get("electric_expired_handles_v1") ?? "";
      assert.ok(persistedRaw.length > 0);
      assert.equal(persistedRaw.includes("s3cr3t-electric-key"), false);
      assert.equal(persistedRaw.includes("ephemeral-bearer-123"), false);
      assert.equal(persistedRaw.includes("items"), false);
      const persistedObj = JSON.parse(persistedRaw) as Record<string, string>;
      for (const k of Object.keys(persistedObj)) {
        assert.match(k, /^sha256:[0-9a-f]{64}$/);
      }
      assert.equal(Object.values(persistedObj)[0], "h-stale-secret-test");
    } finally {
      clearShapeCaches();
      (globalThis as { localStorage?: unknown }).localStorage = origStorage;
    }
  });
});
