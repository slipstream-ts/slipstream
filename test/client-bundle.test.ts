/**
 * Browser-Safe `electric-ts/client` & `electric-ts/react` Verification Suite:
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
  LiveQuery,
  createElectricReactHooks,
  createLiveQuery,
  type MinimalReactRuntime,
} from "../src/client/index.ts";
import {
  MemoryShapeLogStore,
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
      const snapA = getSnapshot();
      const snapB = getSnapshot();
      assert.equal(snapA, snapB);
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
      storeUnsub = activeSubscribeFn(() => {
        if (unmounted) return;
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

describe("Browser-Safe `electric-ts/client` & `electric-ts/react` Entrypoints", () => {
  it("contains zero `node:*`, `Buffer`, `process`, or server-only npm imports in the entire transitive client module graph", () => {
    const pkgJson = JSON.parse(
      fs.readFileSync(path.join(REPO_ROOT, "package.json"), "utf8")
    ) as {
      exports?: Record<string, string>;
      peerDependenciesMeta?: Record<string, { optional?: boolean }>;
    };

    assert.equal(pkgJson.exports?.["./client"], "./src/client/index.ts");
    assert.equal(pkgJson.exports?.["./react"], "./src/client/react.ts");
    assert.equal(pkgJson.peerDependenciesMeta?.react?.optional, true);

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

    const store = new MemoryShapeLogStore();
    let tokenCalls = 0;
    const server = await startElectricServer({
      port: 0,
      store,
      snapshotProvider,
      sseTimeoutMs: 1_500,
      livePollTimeoutMs: 1_500,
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
      liveQuery = createLiveQuery<{
        id: number;
        label: string;
        cents: bigint;
      }>({
        url: `${server.url}/v1/query`,
        sql: `SELECT id, label, cents FROM items WHERE org_id = $1 ORDER BY id DESC`,
        params: [10],
        method: "POST",
        liveSse: true,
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

    const store = new MemoryShapeLogStore();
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
      assert.equal(shapeSnap.rows[0]?.label, "Ten-A");
      shapeRenderer.unmount();
      cleanupShape = null;
    } finally {
      cleanupLive?.();
      cleanupShape?.();
      // Allow microtask-coalesced `useSyncExternalStore` teardown to abort active fetch/SSE streams
      await Promise.resolve();
      await server.stop();
    }
  });
});
