import { compareOffsets, parseConcreteOffset } from "../offset.ts";
import { eq, queryOnce, type Collection, type Ref, type WritableDeep } from "@tanstack/db";

type Key = string | number;
type KeyColumn<T> = Extract<keyof T, string>;

// Scope in-flight reads to the collection instance (including its auth context).
// Only share the read. Every caller still applies its own edit after loading.
const pendingReads = new WeakMap<object, Map<string, Promise<unknown>>>();

function shareRead(collection: object, id: string, load: () => Promise<unknown>) {
  let pending = pendingReads.get(collection);
  if (!pending) pendingReads.set(collection, pending = new Map());
  const existing = pending.get(id);
  if (existing) return existing;
  const request = Promise.resolve().then(load).finally(() => pending.delete(id));
  pending.set(id, request);
  return request;
}

/**
 * Read by collection key. On-demand collections need a predicate to fetch rows.
 * For a non-id key pass the matching output column as the third argument.
 */
export async function getWhenReady<T extends object, K extends Key>(
  collection: Collection<T, K, any, any, any>,
  key: NoInfer<K>,
  keyColumn: KeyColumn<T> = "id" as KeyColumn<T>
) {
  if (!collection.has(key)) {
    if (collection.config.syncMode === "on-demand") {
      await shareRead(collection, JSON.stringify([keyColumn, key]), () =>
        queryOnce(q => q.from({ item: collection })
          .where(({ item }) => eq((item as Ref<Record<string, Key>>)[keyColumn]!, key)))
      );
    } else {
      await collection.preload();
    }
  }
  return collection.get(key);
}

/**
 * Apply the edit synchronously for a warm row. A cold edit waits for a read
 * first, then uses TanStack's ordinary optimistic transaction and rollback.
 */
export async function updateWhenReady<T extends object, K extends Key, Input extends object>(
  collection: Collection<T, K, any, any, Input>,
  key: NoInfer<K>,
  update: (draft: WritableDeep<Input>) => void,
  keyColumn?: KeyColumn<T>
) {
  if (!collection.has(key)) await getWhenReady(collection, key, keyColumn);
  if (!collection.has(key)) {
    throw new Error(`No visible row for key "${key}" in collection "${collection.id}"`);
  }
  return collection.update(key, update);
}

type Dynamic<T> = T | (() => T | Promise<T>);
interface ConfirmationOptions {
  url: string;
  params?: Record<string, Dynamic<string | readonly string[] | Record<string, string>> | undefined>;
  headers?: Record<string, Dynamic<string> | undefined>;
  fetchClient?: typeof fetch;
}
interface Confirmable {
  readonly status: string;
  on(event: "status:ready", listener: () => void): unknown;
  config: { sync: { exportSyncMeta?: () => unknown } };
  utils: { awaitTxId: (id: number, timeout?: number) => Promise<boolean> };
}

function resumePoint(collection: Confirmable) {
  const meta = collection.config.sync.exportSyncMeta?.() as {
    version?: number; resume?: { kind: string; handle: string; offset: string };
  } | undefined;
  const point = meta?.resume;
  return collection.status === "ready" && meta?.version === 1 && point?.kind === "resume" &&
    point.handle && parseConcreteOffset(point.offset) ? point : undefined;
}

async function requestConfirmation(
  options: ConfirmationOptions, handle: string, txid: number, signal: AbortSignal
) {
  const url = new URL(options.url, globalThis.location?.href);
  for (const [key, option] of Object.entries(options.params ?? {})) {
    const value = typeof option === "function" ? await option() : option;
    if (value === undefined) continue;
    if (typeof value === "string") url.searchParams.set(key, value);
    else if (key === "columns" && Array.isArray(value)) {
      url.searchParams.set(key, value.map(c => '"' + c.replaceAll('"', '""') + '"').join(","));
    } else {
      for (const [k, v] of Object.entries(value)) {
        url.searchParams.set(key + "[" + (Array.isArray(value) ? Number(k) + 1 : k) + "]", v);
      }
    }
  }
  url.searchParams.set("handle", handle);
  url.searchParams.set("offset", "now");
  url.searchParams.set("confirm_txid", String(txid));
  const headers = new Headers();
  for (const [name, option] of Object.entries(options.headers ?? {})) {
    if (option !== undefined) headers.set(name, typeof option === "function" ? await option() : option);
  }
  const response = await (options.fetchClient ?? fetch)(url.toString(), { headers, signal, cache: "no-store" });
  if (!response.ok) return;
  const proof = await response.json();
  if (proof?.handle === handle && proof.txid === txid && typeof proof.offset === "string" &&
      parseConcreteOffset(proof.offset)) return proof.offset as string;
}

const installed = new WeakSet<object>();

/**
 * Install once on an Electric collection, using its own shapeOptions. Pass only
 * committed txids. The normal adapter remains authoritative for visible rows,
 * stream failures, cleanup and the overall timeout.
 */
export function withWriteConfirmation<C extends Confirmable>(collection: C, options: ConfirmationOptions): C {
  if (installed.has(collection)) return collection;
  let bound = collection.utils.awaitTxId;
  const confirm = async (txid: number, timeout = 15_000) => {
    const native = bound;
    if (timeout <= 250 || !Number.isInteger(txid) || txid <= 0 || txid > 0xffffffff) {
      return native(txid, timeout);
    }
    const deadline = Date.now() + timeout;
    try {
      return await native(txid, 250);
    } catch (err) {
      if (!(err instanceof Error && err.name === "TimeoutWaitingForTxIdError")) throw err;
      const point = resumePoint(collection);
      if (deadline <= Date.now()) throw err;
      if (!point) return native(txid, deadline - Date.now());
      const controller = new AbortController();
      let target: string | undefined;
      let unavailable = false;
      void requestConfirmation(options, point.handle, txid, controller.signal)
        .catch(() => undefined)
        .then(offset => { target = offset; unavailable = !offset; });
      try {
        // Short native waits avoid leaving a pending adapter waiter when the
        // barrier wins. Only the slow path inspects resume metadata.
        while (Date.now() < deadline) {
          const remaining = deadline - Date.now();
          if (unavailable) return native(txid, remaining);
          try {
            return await native(txid, Math.min(100, remaining));
          } catch (error) {
            if (!(error instanceof Error && error.name === "TimeoutWaitingForTxIdError")) throw error;
          }
          if (!target) continue;
          const now = resumePoint(collection);
          if (now?.handle !== point.handle || bound !== native) throw err;
          if (compareOffsets(now.offset, target) >= 0 && Date.now() <= deadline) return true;
        }
        throw err;
      } finally {
        controller.abort();
      }
    }
  };
  // The adapter binds fresh utilities on sync startup.
  const install = () => {
    if (collection.utils.awaitTxId === confirm) return;
    bound = collection.utils.awaitTxId;
    collection.utils.awaitTxId = confirm;
  };
  collection.on("status:ready", install);
  install();
  installed.add(collection);
  return collection;
}
