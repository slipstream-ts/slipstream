/**
 * PostgreSQL logical replication reconnect loop & slot-continuity checker.
 *
 * Extracted from `src/http/server.ts` so HTTP server setup and Postgres
 * replication orchestration live in their respective layers.
 */

import type { ShapeManager } from "../engine/shape-manager.ts";
import type { LiveQueryManager } from "../live/live-query-manager.ts";
import type { ShapeLogStore } from "../storage/interface.ts";
import {
  checkReplicationSlot,
  describeSlotCheck,
  recreateReplicationSlot,
} from "./replication-slot.ts";
import { PostgresWireClient, type PgTransportStream } from "./wire.ts";

export interface ReplicationLoopOptions {
  databaseUrl: string;
  pgStreamFactory?: () => PgTransportStream | Promise<PgTransportStream>;
  slotName: string;
  publicationName: string;
  createSlotIfMissing: boolean;
  store: ShapeLogStore;
  shapeManager: ShapeManager;
  liveQueryManager: LiveQueryManager;
  signal: AbortSignal;
  onConnected: () => void;
  onDisconnected: () => void;
}

export async function runReplicationWithReconnect(
  opts: ReplicationLoopOptions
): Promise<void> {
  let backoffMs = 200;

  while (!opts.signal.aborted) {
    const client = PostgresWireClient.fromUrl(
      opts.databaseUrl,
      true,
      opts.pgStreamFactory
    );
    try {
      await client.connect();
      await ensureSlotCanResume(client, opts);
      const resumeLsn = opts.store.getLastAppliedLsn();
      await client.startLogicalReplication({
        slotName: opts.slotName,
        publicationName: opts.publicationName,
        startLsn: resumeLsn,
        createSlotIfMissing: opts.createSlotIfMissing,
        signal: opts.signal,
        seedRelations: [
          ...opts.shapeManager.getKnownRelations(),
          ...opts.liveQueryManager.getKnownRelations(),
        ],
        onAssemblerReady: (assembler) => {
          opts.shapeManager.attachAssembler(assembler);
          opts.liveQueryManager.attachAssembler(assembler);
          // Mark `/v1/health` active and `initialSlotReady` ONLY after `START_REPLICATION`
          // receives `CopyBothResponse ('W')`, never before a `55006 slot is active` rejection!
          backoffMs = 200;
          opts.onConnected();
        },
        onRelation: async (rel) => {
          await opts.shapeManager.handleObservedRelation(rel);
          opts.liveQueryManager.handleObservedRelation(rel);
        },
        onTransaction: async (tx) => {
          await opts.shapeManager.applyTransaction(tx);
          await opts.liveQueryManager.applyTransaction(tx);
        },
        onSchemaChange: (evt) => {
          opts.shapeManager.handleSchemaChange(evt);
          opts.liveQueryManager.handleSchemaChange(evt);
        },
      });
    } catch (err) {
      opts.onDisconnected();
      if (opts.signal.aborted) break;
      // During a rolling deploy the previous instance may still hold the replication
      // slot ("replication slot ... is active", SQLSTATE 55006). It releases the slot
      // as soon as it stops, so retry at a short fixed interval to take over quickly.
      const slotBusy =
        err instanceof Error &&
        (err.message.includes("55006") || /slot .* is active/i.test(err.message));
      const retryInMs = slotBusy ? 250 : backoffMs;
      console.error(
        JSON.stringify({
          level: "warn",
          msg: "replication stream failed, reconnecting",
          error: err instanceof Error ? err.message : String(err),
          retryInMs,
        })
      );
      await sleepWithAbort(retryInMs, opts.signal);
      if (!slotBusy) backoffMs = Math.min(backoffMs * 2, 10_000);
    } finally {
      await client.close().catch(() => {});
    }
  }
}

/**
 * Makes sure the slot still holds every change after the store's last applied LSN.
 * If it doesn't (lost, dropped or recreated slot), every shape is dropped so clients
 * refetch, and replication continues from a fresh slot instead of going silently
 * stale or retrying a dead slot forever.
 */
async function ensureSlotCanResume(
  client: PostgresWireClient,
  opts: {
    slotName: string;
    createSlotIfMissing: boolean;
    store: ShapeLogStore;
    shapeManager: ShapeManager;
    liveQueryManager: LiveQueryManager;
  }
): Promise<void> {
  const storedLsn = opts.store.getLastAppliedLsn();
  const check = await checkReplicationSlot(client, opts.slotName, storedLsn);
  const hasShapes = opts.store.listHandles().length > 0;

  if (check.kind === "ok") {
    if (storedLsn > 0n) return;
    const baseline = check.confirmedFlushLsn ?? 0n;
    if (!hasShapes) {
      if (baseline > 0n) opts.store.setLastAppliedLsn(baseline);
      return;
    }
    const dropped =
      opts.shapeManager.resetAllShapes(baseline) +
      opts.liveQueryManager.resetAllQueries(baseline);
    opts.store.setLastAppliedLsn(baseline);
    logSlotReset(
      `replication slot "${opts.slotName}" exists but the store has no recorded position to resume from`,
      dropped
    );
    return;
  }

  if (check.kind === "missing" && !opts.createSlotIfMissing) {
    throw new Error(describeSlotCheck(check, opts.slotName));
  }
  if (check.kind === "missing" && !hasShapes && storedLsn === 0n) {
    opts.store.setLastAppliedLsn(
      await recreateReplicationSlot(client, opts.slotName)
    );
    return;
  }

  const consistentPoint =
    check.kind === "gap"
      ? check.confirmedFlushLsn
      : await recreateReplicationSlot(client, opts.slotName);
  const dropped =
    opts.shapeManager.resetAllShapes(consistentPoint) +
    opts.liveQueryManager.resetAllQueries(consistentPoint);
  opts.store.setLastAppliedLsn(consistentPoint);
  logSlotReset(describeSlotCheck(check, opts.slotName), dropped);
}

function logSlotReset(reason: string, droppedShapes: number): void {
  console.error(
    JSON.stringify({
      level: "warn",
      msg: "replication slot cannot resume stored shapes; dropped them so clients refetch",
      reason,
      droppedShapes,
    })
  );
}

export function sleepWithAbort(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted || ms <= 0) return Promise.resolve();
  return new Promise((resolve) => {
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    if (typeof timer === "object" && "unref" in timer) {
      timer.unref();
    }
    signal.addEventListener("abort", onAbort, { once: true });
  });
}
