/**
 * Framework-agnostic React 18 / 19 Hook Factory (`createElectricReactHooks`) for
 * `useLiveQuery` (`/v1/query`), `useShape` (`/v1/shape`), `preloadLiveQuery`, and `preloadShape`.
 *
 * Architecture:
 * - **Cross-component stream deduplication**: Multiple components mounting the same query/shape
 *   key share 1 ref-counted `LiveQuery` / `ShapeStream` connection and 1 materialized row store,
 *   while dynamic inline closures (`headers: { Authorization: () => token }`, `onError`) always
 *   read through the latest active subscriber ref without causing stream restarts on re-render.
 * - **Zero-leak unmount & StrictMode coalescing**: Microtask-coalesced ref-counted teardown reuses
 *   in-flight streams across React 18/19 `<StrictMode>` double-mounts, and aborts + evicts the
 *   registry entry immediately when the last subscriber unmounts.
 * - **Zero-dependency `selector` & `isEqual` memoization**: Skips React re-renders when derived
 *   selections (e.g. `s => s.rows.length`) are unchanged, without requiring external npm packages.
 * - **Bounded-lease preloading (`preloadLiveQuery` / `preloadShape`)**: Warms shared stores in
 *   route loaders or hover handlers (`0ms` first render on mount) and auto-disposes unused preloads
 *   after `leaseMs` (`default: 10_000ms`) so hover-prefetches never leak background connections.
 */

import type { RowData, ShapeSchema } from "../types.ts";
import {
  LiveQuery,
  type HeaderValueProvider,
  type LiveQuerySnapshot,
  type LiveQueryStreamOptions,
} from "./live-query-stream.ts";
import {
  Shape,
  ShapeStream,
  type ShapeHeaderValueProvider,
  type ShapeStreamOptions,
} from "./shape-stream.ts";
import { onClearShapeCaches } from "./transport.ts";

export interface MinimalReactRuntime {
  useSyncExternalStore<Snapshot>(
    subscribe: (onStoreChange: () => void) => () => void,
    getSnapshot: () => Snapshot,
    getServerSnapshot?: () => Snapshot
  ): Snapshot;
  useRef<T>(initialValue: T): { current: T };
}

export interface UseLiveQueryOptions<
  T extends RowData = RowData,
  Selection = LiveQuerySnapshot<T>,
> extends LiveQueryStreamOptions {
  /** Set to `false` to pause/skip fetching until parameters are ready (default: `true`). */
  enabled?: boolean;
  /**
   * Optional explicit auth/tenant cache scope (e.g. `userId` or `sessionId`).
   * Allows sibling components with inline dynamic `headers` functions under the same `authScope`
   * to share one store while guaranteeing different users never share cached rows.
   */
  authScope?: string;
  /** Optional selector projecting a derived value so React only re-renders when the selection changes. */
  selector?: (snapshot: LiveQuerySnapshot<T>) => Selection;
  /** Custom equality comparator for `selector` outputs (defaults to `Object.is`). */
  isEqual?: (prev: Selection, next: Selection) => boolean;
}

export interface ShapeSnapshot<T extends RowData = RowData> {
  readonly rows: T[];
  /** Alias matching `@electric-sql/react` `UseShapeResult.data`. */
  readonly data: T[];
  readonly value: Map<string, T>;
  readonly isLoading: boolean;
  readonly isUpToDate: boolean;
  readonly isError: boolean;
  readonly error: Error | null;
  readonly lastSyncedAt: number | undefined;
  readonly handle: string | undefined;
  readonly offset: string;
  readonly schema: ShapeSchema | undefined;
}

export interface UseShapeOptions<
  T extends RowData = RowData,
  Selection = ShapeSnapshot<T>,
> extends ShapeStreamOptions {
  /** Set to `false` to pause/skip fetching until parameters are ready (default: `true`). */
  enabled?: boolean;
  /**
   * Optional explicit auth/tenant cache scope (e.g. `userId` or `sessionId`).
   * Allows sibling components with inline dynamic `headers` functions under the same `authScope`
   * to share one store while guaranteeing different users never share cached rows.
   */
  authScope?: string;
  /** Optional selector projecting a derived value so React only re-renders when the selection changes. */
  selector?: (snapshot: ShapeSnapshot<T>) => Selection;
  /** Custom equality comparator for `selector` outputs (defaults to `Object.is`). */
  isEqual?: (prev: Selection, next: Selection) => boolean;
}

export interface PreloadOptions {
  /** How long (ms) an unmounted preloaded store stays warm (and max sync wait if unmounted) before auto-closing (`default: 10_000`). */
  leaseMs?: number;
  /** Optional explicit auth/tenant cache scope matching `useLiveQuery` / `useShape` `authScope`. */
  authScope?: string;
}

const DEFAULT_PRELOAD_LEASE_MS = 10_000;

interface StabilizedFunctionSlot {
  fn: (...args: never[]) => unknown;
  source: string;
  token: string;
  sawStableRef: boolean;
}

interface HookFunctionStabilizer {
  readonly slots: Map<string, StabilizedFunctionSlot>;
  readonly isSoleOwnerOfCurrentStore: () => boolean;
}

let nextFunctionIdentityId = 1;
const functionIdentityMap = new WeakMap<
  (...args: never[]) => unknown,
  number
>();

function getFunctionIdentityToken(fn: (...args: never[]) => unknown): string {
  let id = functionIdentityMap.get(fn);
  if (id === undefined) {
    id = nextFunctionIdentityId++;
    functionIdentityMap.set(fn, id);
  }
  return `__fn_${id}__`;
}

function resolveFunctionToken(
  slotName: string,
  fn: (...args: never[]) => unknown,
  stabilizer?: HookFunctionStabilizer
): string {
  if (!stabilizer) {
    return getFunctionIdentityToken(fn);
  }
  const prev = stabilizer.slots.get(slotName);
  if (prev) {
    if (Object.is(prev.fn, fn)) {
      prev.sawStableRef = true;
      return prev.token;
    }
    const nextSource = Function.prototype.toString.call(fn);
    // Keep private inline JSX closures (`headers: { Authorization: () => getJwt() }`,
    // `parser: { int8: v => BigInt(v) }`) stable across re-renders of a single unshared
    // hook instance while still re-keying whenever `useCallback` dependencies change
    // (`sawStableRef === true`), a known function ref is swapped in, or the source differs.
    if (
      !prev.sawStableRef &&
      !functionIdentityMap.has(fn) &&
      prev.source === nextSource &&
      stabilizer.isSoleOwnerOfCurrentStore()
    ) {
      prev.fn = fn;
      return prev.token;
    }
  }
  const token = getFunctionIdentityToken(fn);
  stabilizer.slots.set(slotName, {
    fn,
    source: Function.prototype.toString.call(fn),
    token,
    sawStableRef: false,
  });
  return token;
}

function stableSerializeKey(value: unknown): string {
  return JSON.stringify(value, (_k, v) => {
    if (typeof v === "bigint") return { __bigint__: v.toString(10) };
    if (typeof v === "function") {
      return getFunctionIdentityToken(v as (...args: never[]) => unknown);
    }
    if (v && typeof v === "object" && !Array.isArray(v)) {
      const sorted: Record<string, unknown> = {};
      for (const key of Object.keys(v as Record<string, unknown>).sort()) {
        sorted[key] = (v as Record<string, unknown>)[key];
      }
      return sorted;
    }
    return v;
  });
}

function fingerprintHeaders(
  headers: Record<string, HeaderValueProvider | ShapeHeaderValueProvider> | undefined,
  authScope: string | undefined,
  stabilizer?: HookFunctionStabilizer
): Record<string, string> | null {
  if (!headers) return null;
  const out: Record<string, string> = {};
  for (const key of Object.keys(headers).sort()) {
    const val = headers[key];
    const lower = key.toLowerCase();
    if (typeof val === "function") {
      // When `authScope` is explicitly supplied, group dynamic header closures under `authScope`;
      // otherwise isolate by function identity so distinct auth callbacks never share cached rows.
      out[lower] =
        authScope !== undefined
          ? `__scoped_fn:${authScope}__`
          : resolveFunctionToken(
              `header:${lower}`,
              val as (...args: never[]) => unknown,
              stabilizer
            );
    } else {
      out[lower] = String(val);
    }
  }
  return out;
}

function fingerprintParser(
  parser: LiveQueryStreamOptions["parser"],
  stabilizer?: HookFunctionStabilizer
): Record<string, string> | null {
  if (!parser) return null;
  const keys = Object.keys(parser).sort();
  if (keys.length === 0) return null;
  const out: Record<string, string> = {};
  for (const k of keys) {
    const fn = parser[k];
    if (typeof fn === "function") {
      out[k] = resolveFunctionToken(
        `parser:${k}`,
        fn as (...args: never[]) => unknown,
        stabilizer
      );
    }
  }
  return out;
}

function fingerprintFetchClient(
  fetchClient: typeof fetch | undefined,
  stabilizer?: HookFunctionStabilizer
): string | null {
  if (typeof fetchClient !== "function") return null;
  return resolveFunctionToken(
    "fetchClient",
    fetchClient as unknown as (...args: never[]) => unknown,
    stabilizer
  );
}

function toAbortError(signal: AbortSignal): Error {
  if (signal.reason instanceof Error) return signal.reason;
  return new DOMException(
    signal.reason !== undefined
      ? String(signal.reason)
      : "The operation was aborted.",
    "AbortError"
  );
}

export function computeLiveQueryHookKey(
  options: LiveQueryStreamOptions & { enabled?: boolean; authScope?: string },
  stabilizer?: HookFunctionStabilizer
): string {
  if (options.enabled === false) return "__disabled__";
  return stableSerializeKey({
    url: options.url,
    sql: options.sql ?? null,
    name: options.name ?? null,
    params: options.params ?? null,
    offset: options.offset ?? "-1",
    handle: options.handle ?? null,
    method: options.method ?? "GET",
    liveSse: Boolean(options.liveSse),
    subscribe: options.subscribe ?? true,
    liveRequestTimeoutMs: options.liveRequestTimeoutMs ?? null,
    backgroundPauseDelayMs: options.backgroundPauseDelayMs ?? false,
    secret: options.secret ?? null,
    authScope: options.authScope ?? null,
    headers: fingerprintHeaders(options.headers, options.authScope, stabilizer),
    parser: fingerprintParser(options.parser, stabilizer),
    fetchClient: fingerprintFetchClient(options.fetchClient, stabilizer),
  });
}

export function computeShapeHookKey(
  options: ShapeStreamOptions & { enabled?: boolean; authScope?: string },
  stabilizer?: HookFunctionStabilizer
): string {
  if (options.enabled === false) return "__disabled__";
  return stableSerializeKey({
    url: options.url,
    params: options.params,
    offset: options.offset ?? "-1",
    handle: options.handle ?? null,
    liveSse: Boolean(options.liveSse),
    subscribe: options.subscribe ?? true,
    subsetMethod: options.subsetMethod ?? "GET",
    liveRequestTimeoutMs: options.liveRequestTimeoutMs ?? null,
    backgroundPauseDelayMs: options.backgroundPauseDelayMs ?? false,
    secret: options.secret ?? null,
    authScope: options.authScope ?? null,
    headers: fingerprintHeaders(options.headers, options.authScope, stabilizer),
    parser: fingerprintParser(options.parser, stabilizer),
    fetchClient: fingerprintFetchClient(options.fetchClient, stabilizer),
  });
}

const EMPTY_ROWS: RowData[] = [];
Object.freeze(EMPTY_ROWS);

const DISABLED_LIVE_SNAPSHOT: LiveQuerySnapshot<RowData> = Object.freeze({
  rows: EMPTY_ROWS as RowData[],
  isLoading: false,
  isUpToDate: false,
  isError: false,
  error: null,
  lastSyncedAt: undefined,
  handle: undefined,
  offset: "-1",
  schema: undefined,
});

const INITIAL_LOADING_LIVE_SNAPSHOT: LiveQuerySnapshot<RowData> = Object.freeze({
  rows: EMPTY_ROWS as RowData[],
  isLoading: true,
  isUpToDate: false,
  isError: false,
  error: null,
  lastSyncedAt: undefined,
  handle: undefined,
  offset: "-1",
  schema: undefined,
});

const EMPTY_MAP: Map<string, RowData> = new Map();

const DISABLED_SHAPE_SNAPSHOT: ShapeSnapshot<RowData> = Object.freeze({
  rows: EMPTY_ROWS as RowData[],
  data: EMPTY_ROWS as RowData[],
  value: EMPTY_MAP,
  isLoading: false,
  isUpToDate: false,
  isError: false,
  error: null,
  lastSyncedAt: undefined,
  handle: undefined,
  offset: "-1",
  schema: undefined,
});

const INITIAL_LOADING_SHAPE_SNAPSHOT: ShapeSnapshot<RowData> = Object.freeze({
  rows: EMPTY_ROWS as RowData[],
  data: EMPTY_ROWS as RowData[],
  value: EMPTY_MAP,
  isLoading: true,
  isUpToDate: false,
  isError: false,
  error: null,
  lastSyncedAt: undefined,
  handle: undefined,
  offset: "-1",
  schema: undefined,
});

const NOOP_UNSUBSCRIBE = () => {};
const NOOP_SUBSCRIBE = () => NOOP_UNSUBSCRIBE;

interface SharedManagedStore<Snapshot, Opts> {
  readonly key: string;
  activeRefCount(): number;
  subscribeWithOptions(
    onStoreChange: () => void,
    getOpts: () => Opts
  ): () => void;
  getSnapshot(): Snapshot;
  getServerSnapshot(): Snapshot;
  preload(opts: Opts, leaseMs: number): Promise<Snapshot>;
  disposeIfIdle(): void;
}

const sharedLiveQueryRegistry = new Map<
  string,
  SharedManagedStore<LiveQuerySnapshot<RowData>, LiveQueryStreamOptions>
>();

const sharedShapeRegistry = new Map<
  string,
  SharedManagedStore<ShapeSnapshot<RowData>, ShapeStreamOptions>
>();

onClearShapeCaches(() => {
  for (const store of [...sharedLiveQueryRegistry.values()]) {
    store.disposeIfIdle();
  }
  for (const store of [...sharedShapeRegistry.values()]) {
    store.disposeIfIdle();
  }
});

function buildDynamicProxyHeaders(
  getLatestHeaders: () =>
    | Record<string, HeaderValueProvider | ShapeHeaderValueProvider>
    | undefined
): Record<string, HeaderValueProvider> | undefined {
  const initial = getLatestHeaders();
  if (!initial) return undefined;
  const proxied: Record<string, HeaderValueProvider> = {};
  for (const headerName of Object.keys(initial)) {
    proxied[headerName] = async () => {
      const current = getLatestHeaders() ?? initial;
      const provider = current[headerName] ?? initial[headerName];
      if (provider === undefined) return "";
      return typeof provider === "function" ? await provider() : provider;
    };
  }
  return proxied;
}

function getOrCreateSharedLiveQueryStore(
  key: string,
  seedOptions: LiveQueryStreamOptions
): SharedManagedStore<LiveQuerySnapshot<RowData>, LiveQueryStreamOptions> {
  const existing = sharedLiveQueryRegistry.get(key);
  if (existing) return existing;

  const listeners = new Set<() => void>();
  const activeListeners = new Set<() => void>();
  const optionGetters: Array<() => LiveQueryStreamOptions> = [];
  let fallbackOptions: LiveQueryStreamOptions = seedOptions;
  let liveQuery: LiveQuery<RowData> | null = null;
  let unsubInner: (() => void) | null = null;
  let teardownScheduled = false;
  let preloadHolds = 0;
  const preloadTimers = new Set<ReturnType<typeof setTimeout>>();
  const preloadAborters = new Set<(err: Error) => void>();

  const getActiveOptions = (): LiveQueryStreamOptions => {
    const latestGetter = optionGetters[optionGetters.length - 1];
    return latestGetter ? latestGetter() : fallbackOptions;
  };

  const teardownNow = () => {
    for (const abortFn of [...preloadAborters]) {
      abortFn(new Error("Preloaded LiveQuery store was disposed"));
    }
    preloadAborters.clear();
    for (const t of preloadTimers) clearTimeout(t);
    preloadTimers.clear();
    preloadHolds = 0;
    if (liveQuery) {
      unsubInner?.();
      unsubInner = null;
      liveQuery.close();
      liveQuery = null;
    }
    if (sharedLiveQueryRegistry.get(key) === store) {
      sharedLiveQueryRegistry.delete(key);
    }
  };

  const scheduleTeardownIfIdle = () => {
    if (teardownScheduled) return;
    teardownScheduled = true;
    queueMicrotask(() => {
      teardownScheduled = false;
      if (activeListeners.size === 0 && preloadHolds === 0) {
        teardownNow();
      }
    });
  };

  const ensureActive = () => {
    if (liveQuery) return;
    const baseOpts = getActiveOptions();
    const proxiedHeaders = buildDynamicProxyHeaders(
      () => getActiveOptions().headers
    );
    const seedFetcher = baseOpts.fetchClient;
    liveQuery = new LiveQuery<RowData>({
      ...baseOpts,
      // Never bind a single consumer's `AbortSignal` to the shared stream lifecycle!
      signal: undefined,
      autoStart: true,
      ...(proxiedHeaders ? { headers: proxiedHeaders } : {}),
      ...(seedFetcher
        ? {
            fetchClient: ((input, init) =>
              (getActiveOptions().fetchClient ?? seedFetcher)(
                input,
                init
              )) as typeof fetch,
          }
        : {}),
      async onError(err) {
        let lastDirective;
        const seen = new Set<LiveQueryStreamOptions["onError"]>();
        for (const getter of optionGetters) {
          const fn = getter().onError;
          if (fn && !seen.has(fn)) {
            seen.add(fn);
            const res = await fn(err);
            if (res !== undefined) lastDirective = res;
          }
        }
        if (seen.size === 0 && fallbackOptions.onError) {
          lastDirective = await fallbackOptions.onError(err);
        }
        return lastDirective;
      },
    });
    unsubInner = liveQuery.subscribeStore(() => {
      for (const l of listeners) l();
    });
  };

  const store: SharedManagedStore<
    LiveQuerySnapshot<RowData>,
    LiveQueryStreamOptions
  > = {
    key,
    activeRefCount() {
      return activeListeners.size + preloadHolds;
    },
    subscribeWithOptions(onStoreChange, getOpts) {
      const initialOpts = getOpts();
      const subSignal = initialOpts.signal;
      listeners.add(onStoreChange);

      if (subSignal?.aborted) {
        return () => {
          listeners.delete(onStoreChange);
          if (activeListeners.size === 0 && preloadHolds === 0) {
            scheduleTeardownIfIdle();
          }
        };
      }

      fallbackOptions = initialOpts;
      activeListeners.add(onStoreChange);
      optionGetters.push(getOpts);
      ensureActive();

      const onSubAbort = () => {
        activeListeners.delete(onStoreChange);
        const idx = optionGetters.indexOf(getOpts);
        if (idx !== -1) optionGetters.splice(idx, 1);
        if (activeListeners.size === 0 && preloadHolds === 0) {
          teardownNow();
        }
      };
      subSignal?.addEventListener("abort", onSubAbort, { once: true });

      return () => {
        subSignal?.removeEventListener("abort", onSubAbort);
        listeners.delete(onStoreChange);
        activeListeners.delete(onStoreChange);
        const idx = optionGetters.indexOf(getOpts);
        if (idx !== -1) optionGetters.splice(idx, 1);
        if (activeListeners.size === 0 && preloadHolds === 0) {
          scheduleTeardownIfIdle();
        }
      };
    },
    getSnapshot() {
      if (!liveQuery) {
        return INITIAL_LOADING_LIVE_SNAPSHOT;
      }
      return liveQuery.getSnapshot();
    },
    getServerSnapshot() {
      return INITIAL_LOADING_LIVE_SNAPSHOT;
    },
    async preload(opts, leaseMs) {
      const callerSignal = opts.signal;
      if (callerSignal?.aborted) {
        if (activeListeners.size === 0 && preloadHolds === 0) {
          teardownNow();
        }
        throw toAbortError(callerSignal);
      }

      fallbackOptions = opts;
      preloadHolds++;
      let holdReleased = false;
      let leaseTimer: ReturnType<typeof setTimeout> | null = null;
      let rejectPreloadWait: ((err: Error) => void) | null = null;

      const clearLeaseTimer = () => {
        if (leaseTimer !== null) {
          clearTimeout(leaseTimer);
          preloadTimers.delete(leaseTimer);
          leaseTimer = null;
        }
      };

      const armTimer = (ms: number, onFire: () => void) => {
        clearLeaseTimer();
        leaseTimer = setTimeout(() => {
          if (leaseTimer !== null) {
            preloadTimers.delete(leaseTimer);
            leaseTimer = null;
          }
          onFire();
        }, ms);
        if (
          typeof leaseTimer === "object" &&
          leaseTimer !== null &&
          "unref" in leaseTimer
        ) {
          (leaseTimer as { unref?: () => void }).unref?.();
        }
        preloadTimers.add(leaseTimer);
      };

      const onCallerAbort = () => {
        clearLeaseTimer();
        preloadAborters.delete(onCancel);
        if (callerSignal) {
          rejectPreloadWait?.(toAbortError(callerSignal));
        }
        releaseHold(true);
      };

      const releaseHold = (immediateTeardown: boolean) => {
        if (holdReleased) return;
        holdReleased = true;
        callerSignal?.removeEventListener("abort", onCallerAbort);
        preloadHolds = Math.max(0, preloadHolds - 1);
        if (activeListeners.size === 0 && preloadHolds === 0) {
          if (immediateTeardown) {
            teardownNow();
          } else {
            scheduleTeardownIfIdle();
          }
        }
      };

      const leaseAbortPromise = new Promise<never>((_res, rej) => {
        rejectPreloadWait = rej;
      });
      leaseAbortPromise.catch(() => {});

      const onCancel = (err: Error) => {
        rejectPreloadWait?.(err);
      };
      preloadAborters.add(onCancel);
      callerSignal?.addEventListener("abort", onCallerAbort, { once: true });

      if (leaseMs > 0) {
        armTimer(leaseMs, () => {
          preloadAborters.delete(onCancel);
          rejectPreloadWait?.(
            new Error(
              `Preload lease expired after ${leaseMs}ms before reaching up-to-date`
            )
          );
          releaseHold(true);
        });
      }

      ensureActive();
      try {
        await Promise.race([liveQuery!.waitForUpToDate(), leaseAbortPromise]);
        if (callerSignal?.aborted) {
          throw toAbortError(callerSignal);
        }
        if (leaseMs > 0) {
          armTimer(leaseMs, () => {
            releaseHold(true);
          });
        } else {
          clearLeaseTimer();
          releaseHold(false);
        }
        return liveQuery
          ? liveQuery.getSnapshot()
          : INITIAL_LOADING_LIVE_SNAPSHOT;
      } catch (err) {
        clearLeaseTimer();
        releaseHold(true);
        throw err;
      } finally {
        preloadAborters.delete(onCancel);
      }
    },
    disposeIfIdle() {
      if (activeListeners.size === 0) {
        teardownNow();
      }
    },
  };

  sharedLiveQueryRegistry.set(key, store);
  return store;
}

function getOrCreateSharedShapeStore(
  key: string,
  seedOptions: ShapeStreamOptions
): SharedManagedStore<ShapeSnapshot<RowData>, ShapeStreamOptions> {
  const existing = sharedShapeRegistry.get(key);
  if (existing) return existing;

  const listeners = new Set<() => void>();
  const activeListeners = new Set<() => void>();
  const optionGetters: Array<() => ShapeStreamOptions> = [];
  let fallbackOptions: ShapeStreamOptions = seedOptions;
  let stream: ShapeStream | null = null;
  let shape: Shape<RowData> | null = null;
  let unsubState: (() => void) | null = null;
  let teardownScheduled = false;
  let preloadHolds = 0;
  const preloadTimers = new Set<ReturnType<typeof setTimeout>>();
  const preloadAborters = new Set<(err: Error) => void>();
  let cached: ShapeSnapshot<RowData> = INITIAL_LOADING_SHAPE_SNAPSHOT;

  const getActiveOptions = (): ShapeStreamOptions => {
    const latestGetter = optionGetters[optionGetters.length - 1];
    return latestGetter ? latestGetter() : fallbackOptions;
  };

  const recomputeAndNotify = () => {
    if (stream && shape) {
      const rows = shape.currentRows;
      cached = {
        rows,
        data: rows,
        value: shape.currentValue,
        isLoading: shape.isLoading,
        isUpToDate: stream.isUpToDate,
        isError: shape.isError,
        error: shape.error,
        lastSyncedAt: shape.lastSyncedAt,
        handle: stream.shapeHandle,
        offset: stream.lastOffset,
        schema: stream.currentSchema,
      };
    }
    for (const l of listeners) l();
  };

  const teardownNow = () => {
    for (const abortFn of [...preloadAborters]) {
      abortFn(new Error("Preloaded Shape store was disposed"));
    }
    preloadAborters.clear();
    for (const t of preloadTimers) clearTimeout(t);
    preloadTimers.clear();
    preloadHolds = 0;
    if (stream) {
      unsubState?.();
      unsubState = null;
      shape?.unsubscribe();
      stream.stop();
      shape = null;
      stream = null;
    }
    if (sharedShapeRegistry.get(key) === store) {
      sharedShapeRegistry.delete(key);
    }
  };

  const scheduleTeardownIfIdle = () => {
    if (teardownScheduled) return;
    teardownScheduled = true;
    queueMicrotask(() => {
      teardownScheduled = false;
      if (activeListeners.size === 0 && preloadHolds === 0) {
        teardownNow();
      }
    });
  };

  const ensureActive = () => {
    if (stream) return;
    const baseOpts = getActiveOptions();
    const proxiedHeaders = buildDynamicProxyHeaders(
      () => getActiveOptions().headers
    );
    const seedFetcher = baseOpts.fetchClient;
    cached = {
      rows: EMPTY_ROWS as RowData[],
      data: EMPTY_ROWS as RowData[],
      value: EMPTY_MAP,
      isLoading: true,
      isUpToDate: false,
      isError: false,
      error: null,
      lastSyncedAt: undefined,
      handle: baseOpts.handle,
      offset: baseOpts.offset ?? "-1",
      schema: undefined,
    };
    stream = new ShapeStream({
      ...baseOpts,
      // Never bind a single consumer's `AbortSignal` to the shared stream lifecycle!
      signal: undefined,
      autoStart: true,
      ...(proxiedHeaders ? { headers: proxiedHeaders } : {}),
      ...(seedFetcher
        ? {
            fetchClient: ((input, init) =>
              (getActiveOptions().fetchClient ?? seedFetcher)(
                input,
                init
              )) as typeof fetch,
          }
        : {}),
      async onError(err) {
        let lastDirective;
        const seen = new Set<ShapeStreamOptions["onError"]>();
        for (const getter of optionGetters) {
          const fn = getter().onError;
          if (fn && !seen.has(fn)) {
            seen.add(fn);
            const res = await fn(err);
            if (res !== undefined) lastDirective = res;
          }
        }
        if (seen.size === 0 && fallbackOptions.onError) {
          lastDirective = await fallbackOptions.onError(err);
        }
        return lastDirective;
      },
    });
    shape = new Shape<RowData>(stream);
    unsubState = shape.onStateChange(() => {
      recomputeAndNotify();
    });
  };

  const store: SharedManagedStore<ShapeSnapshot<RowData>, ShapeStreamOptions> = {
    key,
    activeRefCount() {
      return activeListeners.size + preloadHolds;
    },
    subscribeWithOptions(onStoreChange, getOpts) {
      const initialOpts = getOpts();
      const subSignal = initialOpts.signal;
      listeners.add(onStoreChange);

      if (subSignal?.aborted) {
        return () => {
          listeners.delete(onStoreChange);
          if (activeListeners.size === 0 && preloadHolds === 0) {
            scheduleTeardownIfIdle();
          }
        };
      }

      fallbackOptions = initialOpts;
      activeListeners.add(onStoreChange);
      optionGetters.push(getOpts);
      ensureActive();

      const onSubAbort = () => {
        activeListeners.delete(onStoreChange);
        const idx = optionGetters.indexOf(getOpts);
        if (idx !== -1) optionGetters.splice(idx, 1);
        if (activeListeners.size === 0 && preloadHolds === 0) {
          teardownNow();
        }
      };
      subSignal?.addEventListener("abort", onSubAbort, { once: true });

      return () => {
        subSignal?.removeEventListener("abort", onSubAbort);
        listeners.delete(onStoreChange);
        activeListeners.delete(onStoreChange);
        const idx = optionGetters.indexOf(getOpts);
        if (idx !== -1) optionGetters.splice(idx, 1);
        if (activeListeners.size === 0 && preloadHolds === 0) {
          scheduleTeardownIfIdle();
        }
      };
    },
    getSnapshot() {
      return cached;
    },
    getServerSnapshot() {
      return INITIAL_LOADING_SHAPE_SNAPSHOT;
    },
    async preload(opts, leaseMs) {
      const callerSignal = opts.signal;
      if (callerSignal?.aborted) {
        if (activeListeners.size === 0 && preloadHolds === 0) {
          teardownNow();
        }
        throw toAbortError(callerSignal);
      }

      fallbackOptions = opts;
      preloadHolds++;
      let holdReleased = false;
      let leaseTimer: ReturnType<typeof setTimeout> | null = null;
      let rejectPreloadWait: ((err: Error) => void) | null = null;

      const clearLeaseTimer = () => {
        if (leaseTimer !== null) {
          clearTimeout(leaseTimer);
          preloadTimers.delete(leaseTimer);
          leaseTimer = null;
        }
      };

      const armTimer = (ms: number, onFire: () => void) => {
        clearLeaseTimer();
        leaseTimer = setTimeout(() => {
          if (leaseTimer !== null) {
            preloadTimers.delete(leaseTimer);
            leaseTimer = null;
          }
          onFire();
        }, ms);
        if (
          typeof leaseTimer === "object" &&
          leaseTimer !== null &&
          "unref" in leaseTimer
        ) {
          (leaseTimer as { unref?: () => void }).unref?.();
        }
        preloadTimers.add(leaseTimer);
      };

      const onCallerAbort = () => {
        clearLeaseTimer();
        preloadAborters.delete(onCancel);
        if (callerSignal) {
          rejectPreloadWait?.(toAbortError(callerSignal));
        }
        releaseHold(true);
      };

      const releaseHold = (immediateTeardown: boolean) => {
        if (holdReleased) return;
        holdReleased = true;
        callerSignal?.removeEventListener("abort", onCallerAbort);
        preloadHolds = Math.max(0, preloadHolds - 1);
        if (activeListeners.size === 0 && preloadHolds === 0) {
          if (immediateTeardown) {
            teardownNow();
          } else {
            scheduleTeardownIfIdle();
          }
        }
      };

      const leaseAbortPromise = new Promise<never>((_res, rej) => {
        rejectPreloadWait = rej;
      });
      leaseAbortPromise.catch(() => {});

      const onCancel = (err: Error) => {
        rejectPreloadWait?.(err);
      };
      preloadAborters.add(onCancel);
      callerSignal?.addEventListener("abort", onCallerAbort, { once: true });

      if (leaseMs > 0) {
        armTimer(leaseMs, () => {
          preloadAborters.delete(onCancel);
          rejectPreloadWait?.(
            new Error(
              `Preload lease expired after ${leaseMs}ms before reaching up-to-date`
            )
          );
          releaseHold(true);
        });
      }

      ensureActive();
      try {
        await Promise.race([shape!.rows, leaseAbortPromise]);
        if (callerSignal?.aborted) {
          throw toAbortError(callerSignal);
        }
        if (leaseMs > 0) {
          armTimer(leaseMs, () => {
            releaseHold(true);
          });
        } else {
          clearLeaseTimer();
          releaseHold(false);
        }
        return cached;
      } catch (err) {
        clearLeaseTimer();
        releaseHold(true);
        throw err;
      } finally {
        preloadAborters.delete(onCancel);
      }
    },
    disposeIfIdle() {
      if (activeListeners.size === 0) {
        teardownNow();
      }
    },
  };

  sharedShapeRegistry.set(key, store);
  return store;
}

/**
 * Warms a shared `LiveQuery` store ahead of component mount (e.g. in a route loader or hover handler)
 * and resolves once its initial snapshot reaches `up-to-date`.
 */
export async function preloadLiveQuery<T extends RowData = RowData>(
  options: LiveQueryStreamOptions,
  preloadOptions?: PreloadOptions
): Promise<LiveQuerySnapshot<T>> {
  const key = computeLiveQueryHookKey({
    ...options,
    authScope: preloadOptions?.authScope,
  });
  const store = getOrCreateSharedLiveQueryStore(key, options);
  const leaseMs = preloadOptions?.leaseMs ?? DEFAULT_PRELOAD_LEASE_MS;
  return (await store.preload(options, leaseMs)) as LiveQuerySnapshot<T>;
}

/**
 * Warms a shared `Shape` store ahead of component mount and resolves once its initial snapshot reaches `up-to-date`.
 */
export async function preloadShape<T extends RowData = RowData>(
  options: ShapeStreamOptions,
  preloadOptions?: PreloadOptions
): Promise<ShapeSnapshot<T>> {
  const key = computeShapeHookKey({
    ...options,
    authScope: preloadOptions?.authScope,
  });
  const store = getOrCreateSharedShapeStore(key, options);
  const leaseMs = preloadOptions?.leaseMs ?? DEFAULT_PRELOAD_LEASE_MS;
  return (await store.preload(options, leaseMs)) as ShapeSnapshot<T>;
}

interface HookBindingSlot<Snapshot, Selection> {
  key: string;
  subscribe: (onStoreChange: () => void) => () => void;
  getSnapshot: () => Selection;
  getServerSnapshot: () => Selection;
  memoState: {
    hasValue: boolean;
    rawSnap: Snapshot | null;
    selected: Selection;
  };
  ssrMemoState: {
    hasValue: boolean;
    rawSnap: Snapshot | null;
    selected: Selection;
  };
}

function projectSnapshotWithMemo<Snapshot, Selection>(
  raw: Snapshot,
  memo: { hasValue: boolean; rawSnap: Snapshot | null; selected: Selection },
  selector?: (snap: Snapshot) => Selection,
  isEqual?: (prev: Selection, next: Selection) => boolean
): Selection {
  if (!selector) {
    return raw as unknown as Selection;
  }
  if (memo.hasValue && Object.is(memo.rawSnap, raw)) {
    return memo.selected;
  }
  const nextSelected = selector(raw);
  const eq = isEqual ?? Object.is;
  if (memo.hasValue && eq(memo.selected, nextSelected)) {
    memo.rawSnap = raw;
    return memo.selected;
  }
  memo.hasValue = true;
  memo.rawSnap = raw;
  memo.selected = nextSelected;
  return nextSelected;
}

export interface ElectricReactHooks {
  useLiveQuery<
    T extends RowData = RowData,
    Selection = LiveQuerySnapshot<T>,
  >(
    options: UseLiveQueryOptions<T, Selection>
  ): Selection;
  useShape<T extends RowData = RowData, Selection = ShapeSnapshot<T>>(
    options: UseShapeOptions<T, Selection>
  ): Selection;
  preloadLiveQuery: typeof preloadLiveQuery;
  preloadShape: typeof preloadShape;
}

export function createElectricReactHooks(
  react: MinimalReactRuntime
): ElectricReactHooks {
  function useLiveQuery<
    T extends RowData = RowData,
    Selection = LiveQuerySnapshot<T>,
  >(options: UseLiveQueryOptions<T, Selection>): Selection {
    const slotRef = react.useRef<HookBindingSlot<
      LiveQuerySnapshot<T>,
      Selection
    > | null>(null);
    const fnSlotsRef = react.useRef<Map<string, StabilizedFunctionSlot> | null>(
      null
    );
    if (!fnSlotsRef.current) {
      fnSlotsRef.current = new Map();
    }
    const stabilizer: HookFunctionStabilizer = {
      slots: fnSlotsRef.current,
      isSoleOwnerOfCurrentStore: () => {
        const curKey = slotRef.current?.key;
        if (!curKey || curKey === "__disabled__") return true;
        const shared = sharedLiveQueryRegistry.get(curKey);
        return !shared || shared.activeRefCount() <= 1;
      },
    };

    const key = computeLiveQueryHookKey(options, stabilizer);
    const latestOptionsRef =
      react.useRef<UseLiveQueryOptions<T, Selection>>(options);
    // Invalidate memoized selector output if `selector` function identity changes without `rawSnap` changing
    const prevSelector = latestOptionsRef.current.selector;
    const prevSignal = latestOptionsRef.current.signal;
    latestOptionsRef.current = options;

    if (slotRef.current && prevSelector !== options.selector) {
      slotRef.current.memoState.hasValue = false;
      slotRef.current.ssrMemoState.hasValue = false;
    }
    if (slotRef.current && prevSignal !== options.signal) {
      slotRef.current = null;
    }

    if (!slotRef.current || slotRef.current.key !== key) {
      const memoState = {
        hasValue: false,
        rawSnap: null as LiveQuerySnapshot<T> | null,
        selected: undefined as unknown as Selection,
      };
      const ssrMemoState = {
        hasValue: false,
        rawSnap: null as LiveQuerySnapshot<T> | null,
        selected: undefined as unknown as Selection,
      };

      if (options.enabled === false) {
        const disabledSnap = DISABLED_LIVE_SNAPSHOT as LiveQuerySnapshot<T>;
        slotRef.current = {
          key,
          subscribe: NOOP_SUBSCRIBE,
          getSnapshot: () =>
            projectSnapshotWithMemo(
              disabledSnap,
              memoState,
              latestOptionsRef.current.selector,
              latestOptionsRef.current.isEqual
            ),
          getServerSnapshot: () =>
            projectSnapshotWithMemo(
              disabledSnap,
              ssrMemoState,
              latestOptionsRef.current.selector,
              latestOptionsRef.current.isEqual
            ),
          memoState,
          ssrMemoState,
        };
      } else {
        slotRef.current = {
          key,
          subscribe: (onStoreChange) => {
            const shared = getOrCreateSharedLiveQueryStore(
              key,
              latestOptionsRef.current
            );
            return shared.subscribeWithOptions(
              onStoreChange,
              () => latestOptionsRef.current
            );
          },
          getSnapshot: () => {
            const shared = sharedLiveQueryRegistry.get(key);
            const raw = (
              shared ? shared.getSnapshot() : INITIAL_LOADING_LIVE_SNAPSHOT
            ) as LiveQuerySnapshot<T>;
            return projectSnapshotWithMemo(
              raw,
              memoState,
              latestOptionsRef.current.selector,
              latestOptionsRef.current.isEqual
            );
          },
          getServerSnapshot: () =>
            projectSnapshotWithMemo(
              INITIAL_LOADING_LIVE_SNAPSHOT as LiveQuerySnapshot<T>,
              ssrMemoState,
              latestOptionsRef.current.selector,
              latestOptionsRef.current.isEqual
            ),
          memoState,
          ssrMemoState,
        };
      }
    }

    const slot = slotRef.current;
    return react.useSyncExternalStore(
      slot.subscribe,
      slot.getSnapshot,
      slot.getServerSnapshot
    );
  }

  function useShape<
    T extends RowData = RowData,
    Selection = ShapeSnapshot<T>,
  >(options: UseShapeOptions<T, Selection>): Selection {
    const slotRef = react.useRef<HookBindingSlot<
      ShapeSnapshot<T>,
      Selection
    > | null>(null);
    const fnSlotsRef = react.useRef<Map<string, StabilizedFunctionSlot> | null>(
      null
    );
    if (!fnSlotsRef.current) {
      fnSlotsRef.current = new Map();
    }
    const stabilizer: HookFunctionStabilizer = {
      slots: fnSlotsRef.current,
      isSoleOwnerOfCurrentStore: () => {
        const curKey = slotRef.current?.key;
        if (!curKey || curKey === "__disabled__") return true;
        const shared = sharedShapeRegistry.get(curKey);
        return !shared || shared.activeRefCount() <= 1;
      },
    };

    const key = computeShapeHookKey(options, stabilizer);
    const latestOptionsRef =
      react.useRef<UseShapeOptions<T, Selection>>(options);
    const prevSelector = latestOptionsRef.current.selector;
    const prevSignal = latestOptionsRef.current.signal;
    latestOptionsRef.current = options;

    if (slotRef.current && prevSelector !== options.selector) {
      slotRef.current.memoState.hasValue = false;
      slotRef.current.ssrMemoState.hasValue = false;
    }
    if (slotRef.current && prevSignal !== options.signal) {
      slotRef.current = null;
    }

    if (!slotRef.current || slotRef.current.key !== key) {
      const memoState = {
        hasValue: false,
        rawSnap: null as ShapeSnapshot<T> | null,
        selected: undefined as unknown as Selection,
      };
      const ssrMemoState = {
        hasValue: false,
        rawSnap: null as ShapeSnapshot<T> | null,
        selected: undefined as unknown as Selection,
      };

      if (options.enabled === false) {
        const disabledSnap = DISABLED_SHAPE_SNAPSHOT as ShapeSnapshot<T>;
        slotRef.current = {
          key,
          subscribe: NOOP_SUBSCRIBE,
          getSnapshot: () =>
            projectSnapshotWithMemo(
              disabledSnap,
              memoState,
              latestOptionsRef.current.selector,
              latestOptionsRef.current.isEqual
            ),
          getServerSnapshot: () =>
            projectSnapshotWithMemo(
              disabledSnap,
              ssrMemoState,
              latestOptionsRef.current.selector,
              latestOptionsRef.current.isEqual
            ),
          memoState,
          ssrMemoState,
        };
      } else {
        slotRef.current = {
          key,
          subscribe: (onStoreChange) => {
            const shared = getOrCreateSharedShapeStore(
              key,
              latestOptionsRef.current
            );
            return shared.subscribeWithOptions(
              onStoreChange,
              () => latestOptionsRef.current
            );
          },
          getSnapshot: () => {
            const shared = sharedShapeRegistry.get(key);
            const raw = (
              shared ? shared.getSnapshot() : INITIAL_LOADING_SHAPE_SNAPSHOT
            ) as ShapeSnapshot<T>;
            return projectSnapshotWithMemo(
              raw,
              memoState,
              latestOptionsRef.current.selector,
              latestOptionsRef.current.isEqual
            );
          },
          getServerSnapshot: () =>
            projectSnapshotWithMemo(
              INITIAL_LOADING_SHAPE_SNAPSHOT as ShapeSnapshot<T>,
              ssrMemoState,
              latestOptionsRef.current.selector,
              latestOptionsRef.current.isEqual
            ),
          memoState,
          ssrMemoState,
        };
      }
    }

    const slot = slotRef.current;
    return react.useSyncExternalStore(
      slot.subscribe,
      slot.getSnapshot,
      slot.getServerSnapshot
    );
  }

  return {
    useLiveQuery,
    useShape,
    preloadLiveQuery,
    preloadShape,
  };
}
