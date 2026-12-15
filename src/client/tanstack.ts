import { eq, queryOnce, type Collection, type Ref, type WritableDeep } from "@tanstack/db";

type Key = string | number;
type KeyColumn<T> = Extract<keyof T, string>;

// Scope in-flight reads to the collection instance (including its auth context).
// Only share the read. Every caller still applies its own edit after loading.
const pendingReads = new WeakMap<object, Map<string, Promise<void>>>();

async function shareRead(collection: object, id: string, load: () => Promise<unknown>) {
  let pending = pendingReads.get(collection);
  if (!pending) pendingReads.set(collection, pending = new Map());
  const existing = pending.get(id);
  if (existing) return existing;
  const request = Promise.resolve().then(load).then(() => {});
  pending.set(id, request);
  try {
    await request;
  } finally {
    pending.delete(id);
  }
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

/** A successful, committed API response scoped to the subscribing collection. */
export interface CollectionWrite {
  txid: number;
  /** False only when the server knows the whole transaction leaves this result unchanged. */
  collectionChanged?: boolean;
}

/**
 * Keep optimistic state until the stream confirms a visible change. A server
 * can explicitly acknowledge a committed no-op or a filtered-out insert.
 * Never infer a successful commit from a timeout or a missing local row.
 */
export async function awaitCollectionWrite(
  collection: { utils: { awaitTxId(txid: number, timeout?: number): Promise<boolean> } },
  receipt: CollectionWrite,
  timeout?: number
): Promise<void> {
  if (!Number.isSafeInteger(receipt.txid) || receipt.txid <= 0) {
    throw new TypeError("Expected a committed Postgres transaction ID");
  }
  if (receipt.collectionChanged === false) return;
  if (!await collection.utils.awaitTxId(receipt.txid, timeout)) {
    throw new Error("Collection did not confirm the transaction");
  }
}
