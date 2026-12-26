/**
 * Framework-agnostic React 18 / 19 Hook Factory (`createSlipstreamReactHooks`) for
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
 * - **`selector` & `isEqual` memoization**: Skips React re-renders when derived
 *   selections (e.g. `s => s.rows.length`) are unchanged.
 * - **Bounded-lease preloading (`preloadLiveQuery` / `preloadShape`)**: Warms shared stores in
 *   route loaders or hover handlers (`0ms` first render on mount) and auto-disposes unused preloads
 *   after `leaseMs` (`default: 10_000ms`) so hover-prefetches never leak background connections.
 */

import type { RowData, ShapeSchema } from "../types.ts";
import { setOwn } from "../own-keys.ts";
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
import { onClearShapeCaches, type ClientErrorHandler } from "./transport.ts";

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
  /** Optional explicit auth/tenant cache scope (e.g. `userId` or `sessionId`). */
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
  /** Optional explicit auth/tenant cache scope (e.g. `userId` or `sessionId`). */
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
        setOwn(sorted, key, (v as Record<string, unknown>)[key]);
      }
      return sorted;
    }
    return v;
  });
}

function fingerprintHeaders(
  headers:
    | Record<string, HeaderValueProvider | ShapeHeaderValueProvider>
    | undefined,
  authScope: string | undefined,
  stabilizer?: HookFunctionStabilizer
): Record<string, string> | null {
  if (!headers) return null;
  const out: Record<string, string> = {};
  for (const key of Object.keys(headers).sort()) {
    const val = headers[key];
    const lower = key.toLowerCase();
    if (typeof val === "function") {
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
    liveSse: options.liveSse ?? true,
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
    liveSse: options.liveSse ?? true,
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
const EMPTY_MAP: Map<string, RowData> = new Map();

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

interface CommonTransportOptions {
  headers?: Record<string, HeaderValueProvider | ShapeHeaderValueProvider>;
  fetchClient?: typeof fetch;
  signal?: AbortSignal;
  onError?: ClientErrorHandler;
}

interface ActiveDriverInstance<Snapshot> {
  getSnapshot(): Snapshot;
  waitForReady(): Promise<unknown>;
  dispose(): void;
}

interface SharedStoreDriver<Snapshot, Opts extends CommonTransportOptions> {
  readonly label: string;
  readonly initialLoadingSnapshot: Snapshot;
  createInstance(
    effectiveOptions: Opts,
    notifyChange: () => void
  ): ActiveDriverInstance<Snapshot>;
}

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

function createSharedStoreRegistry<
  Snapshot,
  Opts extends CommonTransportOptions,
>(driver: SharedStoreDriver<Snapshot, Opts>) {
  const registry = new Map<string, SharedManagedStore<Snapshot, Opts>>();

  onClearShapeCaches(() => {
    for (const store of [...registry.values()]) {
      store.disposeIfIdle();
    }
  });

  function getOrCreate(
    key: string,
    seedOptions: Opts
  ): SharedManagedStore<Snapshot, Opts> {
    const existing = registry.get(key);
    if (existing) return existing;

    const listeners = new Set<() => void>();
    const activeListeners = new Set<() => void>();
    const optionGetters: Array<() => Opts> = [];
    let fallbackOptions: Opts = seedOptions;
    let instance: ActiveDriverInstance<Snapshot> | null = null;
    let teardownScheduled = false;
    let preloadHolds = 0;
    const preloadTimers = new Set<ReturnType<typeof setTimeout>>();
    const preloadAborters = new Set<(err: Error) => void>();

    const getActiveOptions = (): Opts => {
      const latestGetter = optionGetters[optionGetters.length - 1];
      return latestGetter ? latestGetter() : fallbackOptions;
    };

    const teardownNow = () => {
      for (const abortFn of [...preloadAborters]) {
        abortFn(new Error(`Preloaded ${driver.label} store was disposed`));
      }
      preloadAborters.clear();
      for (const t of preloadTimers) clearTimeout(t);
      preloadTimers.clear();
      preloadHolds = 0;
      if (instance) {
        instance.dispose();
        instance = null;
      }
      if (registry.get(key) === store) {
        registry.delete(key);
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
      if (instance) return;
      const baseOpts = getActiveOptions();
      const proxiedHeaders = buildDynamicProxyHeaders(
        () => getActiveOptions().headers
      );
      const seedFetcher = baseOpts.fetchClient;
      const effectiveOpts: Opts = {
        ...baseOpts,
        signal: undefined,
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
          const seen = new Set<ClientErrorHandler>();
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
      };
      instance = driver.createInstance(effectiveOpts, () => {
        for (const l of listeners) l();
      });
    };

    const store: SharedManagedStore<Snapshot, Opts> = {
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
        return instance
          ? instance.getSnapshot()
          : driver.initialLoadingSnapshot;
      },
      getServerSnapshot() {
        return driver.initialLoadingSnapshot;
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
          await Promise.race([instance!.waitForReady(), leaseAbortPromise]);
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
          return instance
            ? instance.getSnapshot()
            : driver.initialLoadingSnapshot;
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

    registry.set(key, store);
    return store;
  }

  return { registry, getOrCreate };
}

const liveQueryStores = createSharedStoreRegistry<
  LiveQuerySnapshot<RowData>,
  LiveQueryStreamOptions
>({
  label: "LiveQuery",
  initialLoadingSnapshot: INITIAL_LOADING_LIVE_SNAPSHOT,
  createInstance(opts, notifyChange) {
    const lq = new LiveQuery<RowData>({ ...opts, autoStart: true });
    const unsub = lq.subscribeStore(notifyChange);
    return {
      getSnapshot: () => lq.getSnapshot(),
      waitForReady: () => lq.waitForUpToDate(),
      dispose: () => {
        unsub();
        lq.close();
      },
    };
  },
});

type ShapeTable = Pick<ShapeSnapshot<RowData>, "rows" | "value">;

// Capture both arrays now so a delayed read cannot see a newer stream state.
// Keep the exposed rows array independent: callers can sort it in place.
function shapeTable(keys: string[], values: RowData[]): ShapeTable {
  let rows: RowData[] | undefined;
  let index: Map<string, RowData> | undefined;
  return {
    get rows() {
      return rows ??= values.slice();
    },
    get value() {
      if (!index) {
        index = new Map();
        for (let i = 0; i < keys.length; i++) index.set(keys[i]!, values[i]!);
      }
      return index;
    },
  };
}

function shapeSnapshot(
  table: ShapeTable,
  state: Omit<ShapeSnapshot<RowData>, "rows" | "data" | "value">
): ShapeSnapshot<RowData> {
  return {
    ...state,
    get rows() {
      return table.rows;
    },
    get data() {
      return table.rows;
    },
    get value() {
      return table.value;
    },
  };
}

const shapeStores = createSharedStoreRegistry<
  ShapeSnapshot<RowData>,
  ShapeStreamOptions
>({
  label: "Shape",
  initialLoadingSnapshot: INITIAL_LOADING_SHAPE_SNAPSHOT,
  createInstance(opts, notifyChange) {
    const stream = new ShapeStream({ ...opts, autoStart: true });
    const shape = new Shape<RowData>(stream);
    let cached: ShapeSnapshot<RowData> = {
      rows: EMPTY_ROWS as RowData[],
      data: EMPTY_ROWS as RowData[],
      value: EMPTY_MAP,
      isLoading: true,
      isUpToDate: false,
      isError: false,
      error: null,
      lastSyncedAt: undefined,
      handle: opts.handle,
      offset: opts.offset ?? "-1",
      schema: undefined,
    };
    let table = shapeTable([], []);
    let tableVersion = shape.dataVersion;
    const unsub = shape.onStateChange(() => {
      // The same arrays while the rows are the same, so that nothing that depends on them runs again.
      if (shape.dataVersion !== tableVersion) {
        tableVersion = shape.dataVersion;
        table = shapeTable(shape.currentKeys, shape.currentRows);
      }
      cached = shapeSnapshot(table, {
        isLoading: shape.isLoading,
        isUpToDate: stream.isUpToDate,
        isError: shape.isError,
        error: shape.error,
        lastSyncedAt: shape.lastSyncedAt,
        handle: stream.shapeHandle,
        offset: stream.lastOffset,
        schema: stream.currentSchema,
      });
      notifyChange();
    });
    return {
      getSnapshot: () => cached,
      waitForReady: () => shape.rows,
      dispose: () => {
        unsub();
        shape.unsubscribe();
        stream.stop();
      },
    };
  },
});

export async function preloadLiveQuery<T extends RowData = RowData>(
  options: LiveQueryStreamOptions,
  preloadOptions?: PreloadOptions
): Promise<LiveQuerySnapshot<T>> {
  const key = computeLiveQueryHookKey({
    ...options,
    authScope: preloadOptions?.authScope,
  });
  const store = liveQueryStores.getOrCreate(key, options);
  const leaseMs = preloadOptions?.leaseMs ?? DEFAULT_PRELOAD_LEASE_MS;
  return (await store.preload(options, leaseMs)) as LiveQuerySnapshot<T>;
}

export async function preloadShape<T extends RowData = RowData>(
  options: ShapeStreamOptions,
  preloadOptions?: PreloadOptions
): Promise<ShapeSnapshot<T>> {
  const key = computeShapeHookKey({
    ...options,
    authScope: preloadOptions?.authScope,
  });
  const store = shapeStores.getOrCreate(key, options);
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

interface HookOptionsEnvelope<Snapshot, Selection>
  extends CommonTransportOptions {
  enabled?: boolean;
  authScope?: string;
  selector?: (snapshot: Snapshot) => Selection;
  isEqual?: (prev: Selection, next: Selection) => boolean;
}

function runManagedStoreHook<
  BaseSnapshot,
  Snapshot,
  Selection,
  BaseOpts extends CommonTransportOptions,
  FullOpts extends BaseOpts & HookOptionsEnvelope<Snapshot, Selection>,
>(
  react: MinimalReactRuntime,
  options: FullOpts,
  stores: ReturnType<typeof createSharedStoreRegistry<BaseSnapshot, BaseOpts>>,
  computeKey: (opts: FullOpts, stabilizer: HookFunctionStabilizer) => string,
  disabledSnapshot: BaseSnapshot,
  initialLoadingSnapshot: BaseSnapshot
): Selection {
  const slotRef = react.useRef<HookBindingSlot<Snapshot, Selection> | null>(
    null
  );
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
      const shared = stores.registry.get(curKey);
      return !shared || shared.activeRefCount() <= 1;
    },
  };

  const key = computeKey(options, stabilizer);
  const latestOptionsRef = react.useRef<FullOpts>(options);
  const prevSelector = latestOptionsRef.current.selector;
  const prevSignal = latestOptionsRef.current.signal;
  latestOptionsRef.current = options;

  if (slotRef.current && prevSelector !== options.selector) {
    // Run the new selector, but keep the last result for `isEqual` to compare with: an inline
    // selector is a new function on every render.
    for (const memo of [slotRef.current.memoState, slotRef.current.ssrMemoState]) {
      memo.rawSnap = null;
      if (!options.selector) {
        memo.hasValue = false;
        memo.selected = undefined as unknown as Selection;
      }
    }
  }
  if (slotRef.current && prevSignal !== options.signal) {
    slotRef.current = null;
  }

  if (!slotRef.current || slotRef.current.key !== key) {
    const memoState = {
      hasValue: false,
      rawSnap: null as Snapshot | null,
      selected: undefined as unknown as Selection,
    };
    const ssrMemoState = {
      hasValue: false,
      rawSnap: null as Snapshot | null,
      selected: undefined as unknown as Selection,
    };
    const loadingSnap = initialLoadingSnapshot as unknown as Snapshot;

    if (options.enabled === false) {
      const disabledSnap = disabledSnapshot as unknown as Snapshot;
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
          const shared = stores.getOrCreate(key, latestOptionsRef.current);
          return shared.subscribeWithOptions(
            onStoreChange,
            () => latestOptionsRef.current
          );
        },
        getSnapshot: () => {
          const shared = stores.registry.get(key);
          const raw = (
            shared ? shared.getSnapshot() : initialLoadingSnapshot
          ) as unknown as Snapshot;
          return projectSnapshotWithMemo(
            raw,
            memoState,
            latestOptionsRef.current.selector,
            latestOptionsRef.current.isEqual
          );
        },
        getServerSnapshot: () =>
          projectSnapshotWithMemo(
            loadingSnap,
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

export interface SlipstreamReactHooks {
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

export function createSlipstreamReactHooks(
  react: MinimalReactRuntime
): SlipstreamReactHooks {
  return {
    useLiveQuery<
      T extends RowData = RowData,
      Selection = LiveQuerySnapshot<T>,
    >(options: UseLiveQueryOptions<T, Selection>): Selection {
      return runManagedStoreHook(
        react,
        options,
        liveQueryStores,
        computeLiveQueryHookKey,
        DISABLED_LIVE_SNAPSHOT,
        INITIAL_LOADING_LIVE_SNAPSHOT
      );
    },
    useShape<T extends RowData = RowData, Selection = ShapeSnapshot<T>>(
      options: UseShapeOptions<T, Selection>
    ): Selection {
      return runManagedStoreHook(
        react,
        options,
        shapeStores,
        computeShapeHookKey,
        DISABLED_SHAPE_SNAPSHOT,
        INITIAL_LOADING_SHAPE_SNAPSHOT
      );
    },
    preloadLiveQuery,
    preloadShape,
  };
}
