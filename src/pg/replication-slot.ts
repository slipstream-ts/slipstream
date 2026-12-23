/**
 * Replication slot health checks run before every `START_REPLICATION`.
 *
 * Shape logs in SQLite are only valid if the slot still holds every change after the
 * last LSN we applied. Three things break that, and Postgres reports none of them on
 * `START_REPLICATION` (it silently starts from the slot's own position, or fails with
 * an error the reconnect loop would retry forever):
 *
 * - the slot was invalidated because it pinned more WAL than `max_slot_wal_keep_size`
 *   (`wal_status = 'lost'`),
 * - the slot was dropped, so it has to be created again at the current WAL position,
 * - the slot was dropped and recreated by someone else, so its confirmed position is
 *   ahead of anything we applied.
 *
 * In all three cases the caller must throw the shapes away (clients get `409
 * must-refetch`) and continue from a fresh slot.
 */

import { formatLsn, parseLsn } from "../offset.ts";
import type { PostgresWireClient } from "./wire.ts";

export type SlotCheck =
  | { kind: "ok"; confirmedFlushLsn: bigint | null }
  | { kind: "missing" }
  | { kind: "lost"; walStatus: string }
  | { kind: "gap"; confirmedFlushLsn: bigint; storedLsn: bigint };

interface SlotRow {
  walStatus: string | null;
  confirmedFlushLsn: bigint | null;
}

function quoteLiteral(value: string): string {
  return `'${value.replace(/'/g, "''")}'`;
}

function quoteIdent(name: string): string {
  return `"${name.replace(/"/g, '""')}"`;
}

/** Match the dashboard's confirmed flush lag. A missing or inactive slot
 * has no current sample and must not be reported as recovered. */
export async function readSlotLag(
  read: PostgresWireClient["query"],
  slotName: string
): Promise<number | undefined> {
  const [result] = await read(
    `SELECT pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_current_wal_lsn(), confirmed_flush_lsn)::text AS lag_bytes
     FROM pg_catalog.pg_replication_slots WHERE active AND slot_name = ${quoteLiteral(slotName)}`
  );
  const value = result?.rows[0]?.lag_bytes;
  if (value == null) return;
  const bytes = Number(value);
  return Number.isFinite(bytes) && bytes >= 0 ? bytes : undefined;
}

async function readSlot(
  client: PostgresWireClient,
  slotName: string
): Promise<SlotRow | null> {
  const results = await client.query(
    `SELECT wal_status, confirmed_flush_lsn::text AS confirmed_flush_lsn
     FROM pg_replication_slots WHERE slot_name = ${quoteLiteral(slotName)}`
  );
  const row = results[results.length - 1]?.rows[0] as
    | { wal_status: string | null; confirmed_flush_lsn: string | null }
    | undefined;
  if (!row) return null;
  return {
    walStatus: row.wal_status,
    confirmedFlushLsn: row.confirmed_flush_lsn
      ? parseLsn(row.confirmed_flush_lsn)
      : null,
  };
}

/**
 * Compares the slot with the last LSN the store applied. `storedLsn = 0n` means
 * nothing was applied yet, so only a missing or lost slot counts as a problem.
 */
export async function checkReplicationSlot(
  client: PostgresWireClient,
  slotName: string,
  storedLsn: bigint
): Promise<SlotCheck> {
  const slot = await readSlot(client, slotName);
  if (!slot) return { kind: "missing" };
  if (slot.walStatus === "lost") {
    return { kind: "lost", walStatus: slot.walStatus };
  }
  if (
    storedLsn > 0n &&
    slot.confirmedFlushLsn !== null &&
    slot.confirmedFlushLsn > storedLsn
  ) {
    return {
      kind: "gap",
      confirmedFlushLsn: slot.confirmedFlushLsn,
      storedLsn,
    };
  }
  return { kind: "ok", confirmedFlushLsn: slot.confirmedFlushLsn };
}

/**
 * Drops `slotName` if it exists and creates it again. Returns the new slot's
 * consistent point: the first LSN it will stream.
 */
export async function recreateReplicationSlot(
  client: PostgresWireClient,
  slotName: string
): Promise<bigint> {
  const quotedSlot = quoteIdent(slotName);
  if (await readSlot(client, slotName)) {
    await client.query(`DROP_REPLICATION_SLOT ${quotedSlot}`);
  }
  const results = await client.query(
    `CREATE_REPLICATION_SLOT ${quotedSlot} LOGICAL pgoutput NOEXPORT_SNAPSHOT`
  );
  const row = results[results.length - 1]?.rows[0] as
    | { consistent_point?: string }
    | undefined;
  if (row?.consistent_point) return parseLsn(row.consistent_point);
  const created = await readSlot(client, slotName);
  return created?.confirmedFlushLsn ?? 0n;
}

export function describeSlotCheck(check: SlotCheck, slotName: string): string {
  switch (check.kind) {
    case "ok":
      return `replication slot "${slotName}" is healthy`;
    case "missing":
      return `replication slot "${slotName}" does not exist`;
    case "lost":
      return `replication slot "${slotName}" was invalidated (wal_status=${check.walStatus}), likely by max_slot_wal_keep_size`;
    case "gap":
      return `replication slot "${slotName}" starts at ${formatLsn(check.confirmedFlushLsn)}, after the last applied LSN ${formatLsn(check.storedLsn)}; it was probably dropped and recreated`;
  }
}
