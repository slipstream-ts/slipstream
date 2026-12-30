/**
 * Multi-threaded PostgreSQL Snapshot Worker Pool (`node:worker_threads`).
 *
 * Offloads heavy `REPEATABLE READ` initial table snapshots (streamed in bounded
 * portal batches), structured subset queries, and catalog queries onto background
 * V8 worker threads so the main thread stays dedicated to low-latency WAL ingestion
 * and live SSE / long-poll fan-out.
 */

import os from "node:os";
import { isMainThread, parentPort, Worker, workerData } from "node:worker_threads";
import type {
  PgCanonicalizeRequest,
  PgCanonicalizeResult,
  PgSnapshot,
  RelationInfo,
  RowData,
  ShapeDefinition,
  SnapshotProvider,
  SubsetParams,
  SubsetSnapshotResult,
  TableSnapshot,
} from "../types.ts";
import {
  CommitNotVisibleError,
  type CommitVisibilityGate,
  type SnapshotVisibilityRequirement,
} from "./commit-visibility.ts";
import { PostgresSnapshotProvider } from "./wire.ts";
import { TurnBudget } from "../event-loop.ts";

type WorkerRpcRequest =
  | {
      id: number;
      databaseUrl: string;
      action: "queryTableSnapshot";
      def: ShapeDefinition;
      visibility?: SnapshotVisibilityRequirement;
    }
  | {
      id: number;
      databaseUrl: string;
      action: "queryTableSnapshotStream";
      def: ShapeDefinition;
      batchSize: number;
      knownRelation?: RelationInfo;
      visibility?: SnapshotVisibilityRequirement;
    }
  | {
      id: number;
      databaseUrl: string;
      action: "querySubsetSnapshot";
      def: ShapeDefinition;
      subset: SubsetParams;
      knownRelation?: RelationInfo;
      visibility?: SnapshotVisibilityRequirement;
    }
  | {
      id: number;
      databaseUrl: string;
      action: "queryRows";
      schema: string;
      table: string;
      where?: string;
      params?: unknown[];
      visibility?: SnapshotVisibilityRequirement;
    }
  | {
      id: number;
      databaseUrl: string;
      action: "getRelationInfo";
      schema: string;
      table: string;
    }
  | {
      id: number;
      databaseUrl: string;
      action: "getRelationInfoByOid";
      oid: number;
    };

type WorkerControlMessage =
  | { id: number; action: "streamAck" }
  | { id: number; action: "streamAbort" };

/** Worker thread settings, passed as `workerData`. */
interface SnapshotWorkerData {
  /** Tells this pool's threads from an application's own worker that imports this module. */
  slipstreamSnapshotWorker: true;
  /** Most Postgres connections (and so requests at once) for this worker. */
  connections: number;
}

type WorkerInboundMessage = WorkerRpcRequest | WorkerControlMessage;

const MAX_INFLIGHT_STREAM_BATCHES = 2;
/**
 * A streamed snapshot batch is handed to the consumer (which stores it synchronously)
 * in slices of at most this many rows, so one slice stays well inside a turn budget.
 */
const SNAPSHOT_DELIVERY_SLICE_ROWS = 500;

function sliceRows(rows: RowData[], size: number): RowData[][] {
  const slices: RowData[][] = [];
  for (let at = 0; at < rows.length; at += size) {
    slices.push(rows.slice(at, at + size));
  }
  return slices;
}

class StreamAbortedByMainError extends Error {
  constructor() {
    super("Snapshot stream aborted by main thread");
    this.name = "StreamAbortedByMainError";
  }
}

type SnapshotMetaPayload = {
  relation: RelationInfo;
  lsn: bigint;
  pgSnapshot?: PgSnapshot;
};

type WorkerRpcResponse =
  | { id: number; type: "meta"; meta: SnapshotMetaPayload }
  | { id: number; type: "batch"; rows: RowData[] }
  | { id: number; type: "done"; result: unknown }
  | {
      id: number;
      type: "error";
      name: string;
      message: string;
      code?: string;
    };

// ============================================================================
// Worker Thread Entrypoint
// ============================================================================
const threadSettings = workerData as SnapshotWorkerData | null | undefined;
if (!isMainThread && parentPort && threadSettings?.slipstreamSnapshotWorker) {
  const providersByUrl = new Map<string, PostgresSnapshotProvider>();
  const port = parentPort;
  const { connections } = threadSettings;

  interface StreamCreditState {
    credits: number;
    aborted: boolean;
    wake: (() => void) | null;
  }
  const streamCredits = new Map<number, StreamCreditState>();

  const getProvider = (url: string): PostgresSnapshotProvider => {
    let p = providersByUrl.get(url);
    if (!p) {
      // The coordinator never sends more requests at once than this, so none of them waits
      // for a connection here, behind one it did not choose.
      p = new PostgresSnapshotProvider(url, undefined, connections);
      providersByUrl.set(url, p);
    }
    return p;
  };

  port.on("message", async (msg: WorkerInboundMessage) => {
    if (msg.action === "streamAck") {
      const st = streamCredits.get(msg.id);
      if (st) {
        st.credits++;
        const w = st.wake;
        st.wake = null;
        w?.();
      }
      return;
    }
    if (msg.action === "streamAbort") {
      const st = streamCredits.get(msg.id);
      if (st) {
        st.aborted = true;
        const w = st.wake;
        st.wake = null;
        w?.();
      }
      return;
    }

    const req = msg;
    try {
      const provider = getProvider(req.databaseUrl);
      switch (req.action) {
        case "queryTableSnapshot": {
          const result = await provider.queryTableSnapshot(
            req.def,
            req.visibility
          );
          port.postMessage({
            id: req.id,
            type: "done",
            result,
          } satisfies WorkerRpcResponse);
          break;
        }
        case "queryTableSnapshotStream": {
          let sentMeta = false;
          const creditState: StreamCreditState = {
            credits: MAX_INFLIGHT_STREAM_BATCHES,
            aborted: false,
            wake: null,
          };
          streamCredits.set(req.id, creditState);
          try {
            const meta = await provider.queryTableSnapshotStream(
              req.def,
              async (rows, batchMeta) => {
                while (creditState.credits <= 0 && !creditState.aborted) {
                  await new Promise<void>((resolve) => {
                    creditState.wake = resolve;
                  });
                }
                if (creditState.aborted) {
                  throw new StreamAbortedByMainError();
                }
                creditState.credits--;
                if (!sentMeta) {
                  sentMeta = true;
                  port.postMessage({
                    id: req.id,
                    type: "meta",
                    meta: batchMeta,
                  } satisfies WorkerRpcResponse);
                }
                port.postMessage({
                  id: req.id,
                  type: "batch",
                  rows,
                } satisfies WorkerRpcResponse);
              },
              req.batchSize,
              req.knownRelation,
              req.visibility
            );
            port.postMessage({
              id: req.id,
              type: "done",
              result: meta,
            } satisfies WorkerRpcResponse);
          } finally {
            streamCredits.delete(req.id);
          }
          break;
        }
        case "querySubsetSnapshot": {
          const result = await provider.querySubsetSnapshot(
            req.def,
            req.subset,
            req.knownRelation,
            req.visibility
          );
          port.postMessage({
            id: req.id,
            type: "done",
            result,
          } satisfies WorkerRpcResponse);
          break;
        }
        case "queryRows": {
          const result = await provider.queryRows(
            req.schema,
            req.table,
            req.where,
            req.params,
            req.visibility
          );
          port.postMessage({
            id: req.id,
            type: "done",
            result,
          } satisfies WorkerRpcResponse);
          break;
        }
        case "getRelationInfo": {
          const result = await provider.getRelationInfo(req.schema, req.table);
          port.postMessage({
            id: req.id,
            type: "done",
            result,
          } satisfies WorkerRpcResponse);
          break;
        }
        case "getRelationInfoByOid": {
          const result = await provider.getRelationInfoByOid(req.oid);
          port.postMessage({
            id: req.id,
            type: "done",
            result,
          } satisfies WorkerRpcResponse);
          break;
        }
      }
    } catch (err) {
      const e = err instanceof Error ? err : new Error(String(err));
      port.postMessage({
        id: req.id,
        type: "error",
        name: e.name,
        message: e.message,
        code: (e as { code?: string }).code,
      } satisfies WorkerRpcResponse);
    }
  });
}

// ============================================================================
// Main Thread Pool Coordinator
// ============================================================================

interface PendingCall {
  isStream: boolean;
  meta?: SnapshotMetaPayload;
  onBatch?: (rows: RowData[], meta: SnapshotMetaPayload) => void | Promise<void>;
  batchChain: Promise<void>;
  aborted?: boolean;
  batchError?: Error;
  resolve: (val: unknown) => void;
  reject: (err: Error) => void;
  /** The gate its snapshot was asked to satisfy, see `commit-visibility.ts`. */
  gate?: CommitVisibilityGate;
  /** Wait limit of the visibility requirement sent with the request, if any. */
  visibilityWaitMs?: number;
}

interface QueuedCall {
  req: WorkerRpcRequest;
  call: PendingCall;
}

/**
 * Least number of requests (each on its own Postgres connection) the pool can run at once,
 * however few workers it has. A pool of one worker, the default on one CPU, would otherwise
 * run one at a time, and a new shape on a tiny table would wait for the whole first sync of
 * a large one.
 */
const MIN_CONCURRENT_REQUESTS = 4;

/** How much a table stream counts against a worker's load, next to 1 for a short request. */
const STREAM_LOAD = 4;

/**
 * Requests, and Postgres connections, each worker may have at once. In total the pool uses
 * at most `max(MIN_CONCURRENT_REQUESTS, workers)` connections.
 */
export function snapshotConnectionsPerWorker(workers: number): number {
  return Math.max(1, Math.floor(MIN_CONCURRENT_REQUESTS / workers));
}

interface PoolSlot {
  worker: Worker;
  inflight: Map<number, PendingCall>;
  idleTimer?: ReturnType<typeof setTimeout>;
}

/** Default worker count: one per core, at most 4. */
export function defaultSnapshotWorkerCount(): number {
  return Math.min(4, Math.max(1, os.availableParallelism?.() ?? 2));
}

export interface WorkerSnapshotProviderOptions {
  databaseUrl: string;
  poolSize?: number;
  /**
   * Stop a worker after it has been idle this long (default 30 s; 0 keeps workers
   * forever). Each worker is a separate V8 isolate holding tens of MB, which matters
   * on small machines; a new one starts in a few ms when the next snapshot arrives.
   */
  idleTimeoutMs?: number;
  /**
   * How long a snapshot waits for a replicated commit that queries cannot see yet
   * (default 5 s), see `commit-visibility.ts`.
   */
  commitVisibilityWaitMs?: number;
}

export class WorkerSnapshotProvider implements SnapshotProvider {
  private readonly databaseUrl: string;
  private readonly maxWorkers: number;
  private readonly idleTimeoutMs: number;
  private readonly connectionsPerWorker: number;
  private readonly slots: PoolSlot[] = [];
  /**
   * Requests waiting for a free connection, oldest first. They are not tied to a worker
   * until one can start them, so a long first sync delays only what really has to wait.
   */
  private readonly queue: QueuedCall[] = [];
  private readonly fallback: PostgresSnapshotProvider;
  private nextReqId = 1;
  private workerUnsupported = false;
  private closed = false;
  /**
   * Worker messages that arrive while one is being handled are delivered in the same
   * event loop turn, so a streamed snapshot would otherwise store batch after batch
   * without letting any request in. Batches give way once a run uses this budget.
   */
  private readonly turns = new TurnBudget();

  constructor(options: WorkerSnapshotProviderOptions) {
    this.databaseUrl = options.databaseUrl;
    this.maxWorkers = Math.max(1, options.poolSize ?? defaultSnapshotWorkerCount());
    this.connectionsPerWorker = snapshotConnectionsPerWorker(this.maxWorkers);
    this.idleTimeoutMs = options.idleTimeoutMs ?? 30_000;
    this.fallback = new PostgresSnapshotProvider(options.databaseUrl, undefined, 4, {
      commitVisibilityWaitMs: options.commitVisibilityWaitMs,
    });
  }

  /**
   * One gate for all threads: it lives with the main-thread provider. Each request to
   * a worker carries what its snapshot must show, read when the request is sent.
   */
  get commitVisibility(): CommitVisibilityGate {
    return this.fallback.commitVisibility;
  }

  /** Tells the provider that replication delivered the commit of `xid`. */
  noteReplicatedCommit(xid: number): void {
    this.fallback.commitVisibility.noteCommit(xid);
  }

  forgetReplicatedCommits(): void {
    this.fallback.forgetReplicatedCommits();
  }

  async queryTableSnapshot(def: ShapeDefinition): Promise<TableSnapshot> {
    if (this.workerUnsupported || this.closed) {
      return this.fallback.queryTableSnapshot(def);
    }
    const rows: RowData[] = [];
    const meta = await this.queryTableSnapshotStream(def, (batch) => {
      for (const r of batch) rows.push(r);
    });
    return { ...meta, rows };
  }

  async queryTableSnapshotStream(
    def: ShapeDefinition,
    onRowsBatch: (
      rows: RowData[],
      meta: SnapshotMetaPayload
    ) => void | Promise<void>,
    batchSize = 2000,
    knownRelation?: RelationInfo
  ): Promise<SnapshotMetaPayload> {
    if (this.workerUnsupported || this.closed) {
      return this.fallback.queryTableSnapshotStream(
        def,
        onRowsBatch,
        batchSize,
        knownRelation
      );
    }
    return this.dispatch<SnapshotMetaPayload>(
      {
        id: this.nextReqId++,
        databaseUrl: this.databaseUrl,
        action: "queryTableSnapshotStream",
        def,
        batchSize,
        knownRelation,
      },
      onRowsBatch
    );
  }

  async querySubsetSnapshot(
    def: ShapeDefinition,
    subset: SubsetParams,
    knownRelation?: RelationInfo
  ): Promise<SubsetSnapshotResult> {
    if (this.workerUnsupported || this.closed) {
      return this.fallback.querySubsetSnapshot(def, subset, knownRelation);
    }
    return this.dispatch<SubsetSnapshotResult>({
      id: this.nextReqId++,
      databaseUrl: this.databaseUrl,
      action: "querySubsetSnapshot",
      def,
      subset,
      knownRelation,
    });
  }

  async queryRows(
    schema: string,
    table: string,
    where?: string,
    params?: unknown[]
  ): Promise<{
    relation: RelationInfo;
    lsn: bigint;
    pgSnapshot: PgSnapshot;
    rows: RowData[];
  }> {
    if (this.workerUnsupported || this.closed) {
      return this.fallback.queryRows(schema, table, where, params);
    }
    return this.dispatch({
      id: this.nextReqId++,
      databaseUrl: this.databaseUrl,
      action: "queryRows",
      schema,
      table,
      where,
      params,
    });
  }

  getRestoreHorizon() {
    return this.fallback.getRestoreHorizon();
  }

  async getRelationInfo(
    schema: string,
    table: string
  ): Promise<RelationInfo | null> {
    if (this.workerUnsupported || this.closed) {
      return this.fallback.getRelationInfo(schema, table);
    }
    return this.dispatch<RelationInfo | null>({
      id: this.nextReqId++,
      databaseUrl: this.databaseUrl,
      action: "getRelationInfo",
      schema,
      table,
    });
  }

  /** A few tiny queries per shape creation: not worth a worker round trip. */
  canonicalizeValues(
    requests: readonly PgCanonicalizeRequest[]
  ): Promise<PgCanonicalizeResult[]> {
    return this.fallback.canonicalizeValues(requests);
  }

  async getRelationInfoByOid(oid: number): Promise<RelationInfo | null> {
    if (this.workerUnsupported || this.closed) {
      return this.fallback.getRelationInfoByOid(oid);
    }
    return this.dispatch<RelationInfo | null>({
      id: this.nextReqId++,
      databaseUrl: this.databaseUrl,
      action: "getRelationInfoByOid",
      oid,
    });
  }

  async close(): Promise<void> {
    this.closed = true;
    for (const s of this.slots) {
      if (s.idleTimer) clearTimeout(s.idleTimer);
    }
    for (const { call } of this.queue.splice(0)) {
      call.reject(new Error("Snapshot worker pool closed"));
    }
    const terminations = this.slots.map((s) => s.worker.terminate());
    this.slots.length = 0;
    await Promise.allSettled([
      ...terminations,
      this.fallback.close(),
    ]);
  }

  private scheduleIdleStop(slot: PoolSlot): void {
    if (this.idleTimeoutMs <= 0 || this.closed) return;
    if (slot.idleTimer) clearTimeout(slot.idleTimer);
    slot.idleTimer = setTimeout(() => {
      slot.idleTimer = undefined;
      if (slot.inflight.size > 0) return;
      const idx = this.slots.indexOf(slot);
      if (idx !== -1) this.slots.splice(idx, 1);
      void slot.worker.terminate();
    }, this.idleTimeoutMs);
    slot.idleTimer.unref();
  }

  /**
   * A worker that can start a request now: an idle one, a new one, or the least loaded one
   * with a free connection. `null` when all are full, `undefined` without worker support.
   */
  private acquireSlot(): PoolSlot | null | undefined {
    if (this.workerUnsupported) return undefined;
    // Reuse an idle worker first
    for (const s of this.slots) {
      if (s.inflight.size === 0) {
        return s;
      }
    }
    // Spawn a new worker up to `maxWorkers`
    if (this.slots.length < this.maxWorkers) {
      try {
        const worker = new Worker(new URL(import.meta.url), {
          workerData: {
            slipstreamSnapshotWorker: true,
            connections: this.connectionsPerWorker,
          } satisfies SnapshotWorkerData,
        });
        worker.unref();
        const slot: PoolSlot = {
          worker,
          inflight: new Map(),
        };

        worker.on("message", (msg: WorkerRpcResponse) => {
          const pending = slot.inflight.get(msg.id);
          if (!pending) return;

          if (msg.type === "meta") {
            pending.meta = msg.meta;
            if (msg.meta.pgSnapshot) {
              pending.gate?.confirm(msg.meta.pgSnapshot);
            }
            return;
          }

          if (msg.type === "batch") {
            if (pending.aborted) return;
            if (pending.onBatch && pending.meta) {
              const fn = pending.onBatch;
              const batchMeta = pending.meta;
              pending.batchChain = pending.batchChain.then(async () => {
                if (pending.aborted) return;
                try {
                  // Hand the batch over in slices and give way between them once a
                  // run has used its turn budget. Rows are independent, and the
                  // consumer already waits between batches whenever the worker is
                  // slower than it, so a slice boundary is no new interleaving point.
                  const rows: RowData[] = msg.rows;
                  const slices =
                    rows.length <= SNAPSHOT_DELIVERY_SLICE_ROWS
                      ? [rows]
                      : sliceRows(rows, SNAPSHOT_DELIVERY_SLICE_ROWS);
                  for (const slice of slices) {
                    await this.turns.yieldIfDue();
                    if (pending.aborted) return;
                    await fn(slice, batchMeta);
                  }
                  if (
                    !this.closed &&
                    slot.inflight.has(msg.id) &&
                    !pending.aborted
                  ) {
                    worker.postMessage({
                      id: msg.id,
                      action: "streamAck",
                    } satisfies WorkerControlMessage);
                  }
                } catch (err) {
                  pending.aborted = true;
                  pending.batchError =
                    err instanceof Error ? err : new Error(String(err));
                  if (!this.closed && slot.inflight.has(msg.id)) {
                    worker.postMessage({
                      id: msg.id,
                      action: "streamAbort",
                    } satisfies WorkerControlMessage);
                  }
                  throw pending.batchError;
                }
              });
              // The rejection is reported when the worker finishes; until then
              // keep a failed batch from surfacing as an unhandled rejection.
              pending.batchChain.catch(() => {});
            } else if (!this.closed && slot.inflight.has(msg.id)) {
              worker.postMessage({
                id: msg.id,
                action: "streamAck",
              } satisfies WorkerControlMessage);
            }
            return;
          }

          slot.inflight.delete(msg.id);
          if (slot.inflight.size === 0) {
            worker.unref();
            this.scheduleIdleStop(slot);
          }
          const commitNotVisible =
            msg.type === "error" && msg.name === "CommitNotVisibleError";
          if (commitNotVisible) {
            // Before the next queued request reads its wait limit. Only a wait of the
            // full limit starts the shortened waits.
            pending.gate?.noteTimeout(pending.visibilityWaitMs ?? 0);
          }
          this.startQueued();

          if (msg.type === "error") {
            let err: Error;
            if (commitNotVisible) {
              err = new CommitNotVisibleError(msg.message);
            } else {
              err = new Error(msg.message);
              err.name = msg.name;
            }
            pending.batchChain.then(
              () => pending.reject(pending.batchError ?? err),
              (chainErr) =>
                pending.reject(
                  pending.batchError ??
                    (chainErr instanceof Error ? chainErr : err)
                )
            );
          } else {
            const snapshotOfResult = (
              msg.result as { pgSnapshot?: PgSnapshot } | null | undefined
            )?.pgSnapshot;
            if (snapshotOfResult) {
              pending.gate?.confirm(snapshotOfResult);
            }
            pending.batchChain
              .then(() => {
                if (pending.batchError) {
                  pending.reject(pending.batchError);
                } else {
                  pending.resolve(msg.result);
                }
              })
              .catch((err) =>
                pending.reject(
                  pending.batchError ??
                    (err instanceof Error ? err : new Error(String(err)))
                )
              );
          }
        });

        worker.on("error", (err) => {
          const idx = this.slots.indexOf(slot);
          if (idx !== -1) this.slots.splice(idx, 1);
          for (const p of slot.inflight.values()) {
            p.reject(err instanceof Error ? err : new Error(String(err)));
          }
          slot.inflight.clear();
          this.startQueued();
        });

        worker.on("exit", (code) => {
          const idx = this.slots.indexOf(slot);
          if (idx !== -1) this.slots.splice(idx, 1);
          if (code !== 0) {
            const err = new Error(`Snapshot worker exited with code ${code}`);
            for (const p of slot.inflight.values()) {
              p.reject(err);
            }
            slot.inflight.clear();
          }
          this.startQueued();
        });

        this.slots.push(slot);
        return slot;
      } catch {
        this.workerUnsupported = true;
        return undefined;
      }
    }

    let best: PoolSlot | null = null;
    let bestLoad = Infinity;
    for (const s of this.slots) {
      if (s.inflight.size >= this.connectionsPerWorker) continue;
      let load = 0;
      for (const call of s.inflight.values()) load += call.isStream ? STREAM_LOAD : 1;
      if (load < bestLoad) {
        best = s;
        bestLoad = load;
      }
    }
    return best;
  }

  private dispatch<T>(
    req: WorkerRpcRequest,
    onBatch?: (rows: RowData[], meta: SnapshotMetaPayload) => void | Promise<void>
  ): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      this.queue.push({
        req,
        call: {
          isStream: req.action === "queryTableSnapshotStream",
          onBatch,
          batchChain: Promise.resolve(),
          resolve: resolve as (v: unknown) => void,
          reject,
        },
      });
      this.startQueued();
    });
  }

  /** Hands queued requests to workers, oldest first, while one can start them. */
  private startQueued(): void {
    while (this.queue.length > 0 && !this.closed) {
      const slot = this.acquireSlot();
      if (slot === null) return;
      const { req, call } = this.queue.shift()!;
      if (slot === undefined) {
        this.runWithoutWorker(req, call.onBatch).then(call.resolve, call.reject);
        continue;
      }
      if (slot.idleTimer) {
        clearTimeout(slot.idleTimer);
        slot.idleTimer = undefined;
      }
      slot.worker.ref();
      // Read as late as possible: commits noted after this point are in the caller's
      // buffer, and the worker takes the snapshot only after it receives the message.
      call.gate = this.fallback.commitVisibility;
      const visibility =
        req.action === "getRelationInfo" || req.action === "getRelationInfoByOid"
          ? undefined
          : call.gate.requirement(req.action === "queryRows");
      call.visibilityWaitMs = visibility?.maxWaitMs;
      slot.inflight.set(req.id, call);
      try {
        slot.worker.postMessage(visibility ? { ...req, visibility } : req);
      } catch (err) {
        // A parameter that cannot be sent to a worker fails its own request only.
        slot.inflight.delete(req.id);
        if (slot.inflight.size === 0) {
          slot.worker.unref();
          this.scheduleIdleStop(slot);
        }
        call.reject(err instanceof Error ? err : new Error(String(err)));
      }
    }
  }

  /** Runs a request on the main thread, for a runtime that cannot start workers. */
  private runWithoutWorker(
    req: WorkerRpcRequest,
    onBatch: PendingCall["onBatch"]
  ): Promise<unknown> {
    switch (req.action) {
      case "queryTableSnapshot":
        return this.fallback.queryTableSnapshot(req.def);
      case "queryTableSnapshotStream":
        return this.fallback.queryTableSnapshotStream(
          req.def,
          onBatch!,
          req.batchSize,
          req.knownRelation
        );
      case "querySubsetSnapshot":
        return this.fallback.querySubsetSnapshot(req.def, req.subset, req.knownRelation);
      case "queryRows":
        return this.fallback.queryRows(req.schema, req.table, req.where, req.params);
      case "getRelationInfo":
        return this.fallback.getRelationInfo(req.schema, req.table);
      case "getRelationInfoByOid":
        return this.fallback.getRelationInfoByOid(req.oid);
    }
  }
}
