/**
 * Framework-agnostic React 18 / 19 Hook Factory (`createElectricReactHooks`) for
 * `useLiveQuery` (`/v1/query`) and `useShape` (`/v1/shape`).
 *
 * Architecture:
 * - Pure render phase (zero network `fetch` during SSR or render — starts strictly inside `subscribeStore`)
 * - Referentially stable `subscribeStore` & `getSnapshot` per query key (zero extra re-subscribes)
 * - Microtask-coalesced ref-counted teardown so React 18/19 `<StrictMode>` double-mount reuses
 *   the in-flight stream without duplicate HTTP requests, while real unmounts & param switches
 *   abort the underlying `AbortController` immediately at the end of the commit microtask.
 */

import type { RowData, ShapeSchema } from "../types.ts";
import {
  LiveQuery,
  type LiveQuerySnapshot,
  type LiveQueryStreamOptions,
} from "./live-query-stream.ts";
import {
  Shape,
  ShapeStream,
  type ShapeStreamOptions,
} from "./shape-stream.ts";

export interface MinimalReactRuntime {
  useSyncExternalStore<Snapshot>(
    subscribe: (onStoreChange: () => void) => () => void,
    getSnapshot: () => Snapshot,
    getServerSnapshot?: () => Snapshot
  ): Snapshot;
  useRef<T>(initialValue: T): { current: T };
}

export interface UseLiveQueryOptions extends LiveQueryStreamOptions {
  /** Set to `false` to pause/skip fetching until parameters are ready (default: `true`). */
  enabled?: boolean;
}

export interface ShapeSnapshot<T extends RowData = RowData> {
  readonly rows: T[];
  readonly value: Map<string, T>;
  readonly isLoading: boolean;
  readonly isUpToDate: boolean;
  readonly error: Error | null;
  readonly handle: string | undefined;
  readonly offset: string;
  readonly schema: ShapeSchema | undefined;
}

export interface UseShapeOptions extends ShapeStreamOptions {
  /** Set to `false` to pause/skip fetching until parameters are ready (default: `true`). */
  enabled?: boolean;
}

function stableSerializeKey(value: unknown): string {
  return JSON.stringify(value, (_k, v) => {
    if (typeof v === "bigint") return { __bigint__: v.toString(10) };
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

function computeLiveQueryHookKey(options: UseLiveQueryOptions): string {
  if (options.enabled === false) return "__disabled__";
  return stableSerializeKey({
    url: options.url,
    sql: options.sql ?? null,
    name: options.name ?? null,
    params: options.params ?? null,
    method: options.method ?? "GET",
    liveSse: Boolean(options.liveSse),
    subscribe: options.subscribe ?? true,
    secret: options.secret ?? null,
  });
}

function computeShapeHookKey(options: UseShapeOptions): string {
  if (options.enabled === false) return "__disabled__";
  return stableSerializeKey({
    url: options.url,
    params: options.params,
    liveSse: Boolean(options.liveSse),
    subscribe: options.subscribe ?? true,
    subsetMethod: options.subsetMethod ?? "GET",
    secret: options.secret ?? null,
  });
}

const DISABLED_LIVE_SNAPSHOT: LiveQuerySnapshot<RowData> = Object.freeze({
  rows: [],
  isLoading: false,
  isUpToDate: false,
  error: null,
  handle: undefined,
  offset: "-1",
  schema: undefined,
});

const INITIAL_LOADING_LIVE_SNAPSHOT: LiveQuerySnapshot<RowData> = Object.freeze({
  rows: [],
  isLoading: true,
  isUpToDate: false,
  error: null,
  handle: undefined,
  offset: "-1",
  schema: undefined,
});

const EMPTY_MAP: Map<string, RowData> = new Map();

const DISABLED_SHAPE_SNAPSHOT: ShapeSnapshot<RowData> = Object.freeze({
  rows: [],
  value: EMPTY_MAP,
  isLoading: false,
  isUpToDate: false,
  error: null,
  handle: undefined,
  offset: "-1",
  schema: undefined,
});

const INITIAL_LOADING_SHAPE_SNAPSHOT: ShapeSnapshot<RowData> = Object.freeze({
  rows: [],
  value: EMPTY_MAP,
  isLoading: true,
  isUpToDate: false,
  error: null,
  handle: undefined,
  offset: "-1",
  schema: undefined,
});

const NOOP_UNSUBSCRIBE = () => {};
const NOOP_SUBSCRIBE = () => NOOP_UNSUBSCRIBE;

interface ManagedExternalStore<Snapshot> {
  readonly key: string;
  readonly subscribeStore: (onStoreChange: () => void) => () => void;
  readonly getSnapshot: () => Snapshot;
  readonly getServerSnapshot: () => Snapshot;
}

function createDisabledStore<Snapshot>(
  disabledSnapshot: Snapshot
): ManagedExternalStore<Snapshot> {
  return {
    key: "__disabled__",
    subscribeStore: NOOP_SUBSCRIBE,
    getSnapshot: () => disabledSnapshot,
    getServerSnapshot: () => disabledSnapshot,
  };
}

function createManagedLiveQueryStore<T extends RowData>(
  key: string,
  getLatestOptions: () => UseLiveQueryOptions
): ManagedExternalStore<LiveQuerySnapshot<T>> {
  const listeners = new Set<() => void>();
  let liveQuery: LiveQuery<T> | null = null;
  let unsubInner: (() => void) | null = null;
  let teardownScheduled = false;

  const ensureActive = () => {
    if (liveQuery) return;
    liveQuery = new LiveQuery<T>(getLatestOptions());
    unsubInner = liveQuery.subscribeStore(() => {
      for (const l of listeners) l();
    });
  };

  const scheduleTeardownIfIdle = () => {
    if (teardownScheduled) return;
    teardownScheduled = true;
    queueMicrotask(() => {
      teardownScheduled = false;
      if (listeners.size === 0 && liveQuery) {
        unsubInner?.();
        unsubInner = null;
        liveQuery.close();
        liveQuery = null;
      }
    });
  };

  const subscribeStore = (onStoreChange: () => void): (() => void) => {
    listeners.add(onStoreChange);
    ensureActive();
    return () => {
      listeners.delete(onStoreChange);
      if (listeners.size === 0) {
        scheduleTeardownIfIdle();
      }
    };
  };

  const getSnapshot = (): LiveQuerySnapshot<T> => {
    if (!liveQuery) {
      return INITIAL_LOADING_LIVE_SNAPSHOT as LiveQuerySnapshot<T>;
    }
    return liveQuery.getSnapshot();
  };

  const getServerSnapshot = (): LiveQuerySnapshot<T> => {
    return INITIAL_LOADING_LIVE_SNAPSHOT as LiveQuerySnapshot<T>;
  };

  return {
    key,
    subscribeStore,
    getSnapshot,
    getServerSnapshot,
  };
}

function createManagedShapeStore<T extends RowData>(
  key: string,
  getLatestOptions: () => UseShapeOptions
): ManagedExternalStore<ShapeSnapshot<T>> {
  const listeners = new Set<() => void>();
  let stream: ShapeStream | null = null;
  let shape: Shape<T> | null = null;
  let lastError: Error | null = null;
  let teardownScheduled = false;
  let cached: ShapeSnapshot<T> =
    INITIAL_LOADING_SHAPE_SNAPSHOT as ShapeSnapshot<T>;

  const recomputeAndNotify = () => {
    if (stream && shape) {
      cached = {
        rows: shape.currentRows,
        value: shape.currentValue,
        isLoading: !stream.isUpToDate && lastError === null,
        isUpToDate: stream.isUpToDate,
        error: lastError,
        handle: stream.shapeHandle,
        offset: stream.lastOffset,
        schema: stream.currentSchema,
      };
    }
    for (const l of listeners) l();
  };

  const ensureActive = () => {
    if (stream) return;
    const opts = getLatestOptions();
    lastError = null;
    cached = {
      rows: [],
      value: EMPTY_MAP as Map<string, T>,
      isLoading: true,
      isUpToDate: false,
      error: null,
      handle: opts.handle,
      offset: opts.offset ?? "-1",
      schema: undefined,
    };
    stream = new ShapeStream({
      ...opts,
      onError(err) {
        lastError = err;
        recomputeAndNotify();
        getLatestOptions().onError?.(err);
      },
    });
    shape = new Shape<T>(stream);
    shape.subscribe(() => {
      lastError = null;
      recomputeAndNotify();
    });
  };

  const scheduleTeardownIfIdle = () => {
    if (teardownScheduled) return;
    teardownScheduled = true;
    queueMicrotask(() => {
      teardownScheduled = false;
      if (listeners.size === 0 && stream) {
        shape?.unsubscribe();
        stream.stop();
        shape = null;
        stream = null;
      }
    });
  };

  const subscribeStore = (onStoreChange: () => void): (() => void) => {
    listeners.add(onStoreChange);
    ensureActive();
    return () => {
      listeners.delete(onStoreChange);
      if (listeners.size === 0) {
        scheduleTeardownIfIdle();
      }
    };
  };

  const getSnapshot = (): ShapeSnapshot<T> => cached;
  const getServerSnapshot = (): ShapeSnapshot<T> =>
    INITIAL_LOADING_SHAPE_SNAPSHOT as ShapeSnapshot<T>;

  return {
    key,
    subscribeStore,
    getSnapshot,
    getServerSnapshot,
  };
}

export function createElectricReactHooks(react: MinimalReactRuntime): {
  useLiveQuery<T extends RowData = RowData>(
    options: UseLiveQueryOptions
  ): LiveQuerySnapshot<T>;
  useShape<T extends RowData = RowData>(
    options: UseShapeOptions
  ): ShapeSnapshot<T>;
} {
  function useLiveQuery<T extends RowData = RowData>(
    options: UseLiveQueryOptions
  ): LiveQuerySnapshot<T> {
    const key = computeLiveQueryHookKey(options);
    const latestOptionsRef = react.useRef<UseLiveQueryOptions>(options);
    latestOptionsRef.current = options;

    const storeRef = react.useRef<ManagedExternalStore<
      LiveQuerySnapshot<T>
    > | null>(null);

    if (!storeRef.current || storeRef.current.key !== key) {
      storeRef.current =
        options.enabled === false
          ? createDisabledStore(DISABLED_LIVE_SNAPSHOT as LiveQuerySnapshot<T>)
          : createManagedLiveQueryStore<T>(key, () => latestOptionsRef.current);
    }

    const store = storeRef.current;
    return react.useSyncExternalStore(
      store.subscribeStore,
      store.getSnapshot,
      store.getServerSnapshot
    );
  }

  function useShape<T extends RowData = RowData>(
    options: UseShapeOptions
  ): ShapeSnapshot<T> {
    const key = computeShapeHookKey(options);
    const latestOptionsRef = react.useRef<UseShapeOptions>(options);
    latestOptionsRef.current = options;

    const storeRef = react.useRef<ManagedExternalStore<
      ShapeSnapshot<T>
    > | null>(null);

    if (!storeRef.current || storeRef.current.key !== key) {
      storeRef.current =
        options.enabled === false
          ? createDisabledStore(DISABLED_SHAPE_SNAPSHOT as ShapeSnapshot<T>)
          : createManagedShapeStore<T>(key, () => latestOptionsRef.current);
    }

    const store = storeRef.current;
    return react.useSyncExternalStore(
      store.subscribeStore,
      store.getSnapshot,
      store.getServerSnapshot
    );
  }

  return { useLiveQuery, useShape };
}
